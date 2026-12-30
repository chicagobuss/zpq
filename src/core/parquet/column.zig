//! ColumnChunkReader: walk a column chunk's pages, decode values.
//!
//! Brings together page.zig + the encoding decoders. The contract:
//! caller picks the right T based on the column's logical type
//! (i32/i64/f32/f64 for primitives, []const u8 for BYTE_ARRAY),
//! constructs a reader over the column chunk's bytes, and pulls
//! decoded values into a buffer of T.
//!
//! Page dispatch (DATA_PAGE and DATA_PAGE_V2 both handled):
//!   - First page (if present) of type DICTIONARY_PAGE: decoded via
//!     PLAIN into an arena-allocated dictionary slice. Cached.
//!   - Data page: switch on the header's encoding:
//!       PLAIN                       → Plain.Decoder(T) (FLBA via type_length)
//!       PLAIN_DICTIONARY            → RleDict.Decoder(T) (legacy alias for
//!       RLE_DICTIONARY                 RLE_DICTIONARY), using the cached dict
//!       DELTA_BINARY_PACKED         → i32/i64 only
//!       DELTA_LENGTH_BYTE_ARRAY     → []const u8
//!       DELTA_BYTE_ARRAY            → []const u8
//!       RLE                         → BOOLEAN values only (4-byte len prefix)
//!       BYTE_STREAM_SPLIT           → per-tile unsplit (numeric + FLBA)
//!       ALP                         → f32/f64 only
//!       (others, e.g. BIT_PACKED)   → error.UnsupportedEncoding
//!
//! Nullable columns: definition/repetition levels are threaded through
//! decodeWithLevels / decodeWithRepLevels. The bare decode() entry asserts
//! max_def == 0 (REQUIRED columns only) so callers can't silently alias nulls.

const std = @import("std");
const hw = @import("../hw.zig");
const builtin = @import("builtin");
const nowNs = @import("../../clock.zig").monoNs;
const schema = @import("../schema.zig");
const page_mod = @import("page.zig");
const plain = @import("encoding/plain.zig");
const rle_dict = @import("encoding/rle_dict.zig");
const dbp = @import("encoding/delta_binary_packed.zig");
const dba = @import("encoding/delta_byte_array.zig");
const alp = @import("encoding/alp.zig");
const bss = @import("encoding/byte_stream_split.zig");
const hybrid_rle = @import("encoding/hybrid_rle.zig");

pub const Error = error{
    UnsupportedEncoding,
    UnsupportedPageType,
    NestedNotSupported,
    DictionaryMissing,
    UnexpectedPage,
    DefLevelsMismatch,
    LevelsArgMissing,
    OutOfMemory,
    /// Safe builds: two readers took turns on one `DecodeScratch` (see `DecodeScratch.hold`).
    DecodeScratchInterleaved,
    /// A data page claims more values than are left of the chunk's `value_budget`.
    PageValueCountExceedsChunk,
    /// A dictionary page claims more entries than its bytes can hold.
    DictionaryLargerThanPage,
    /// A second dictionary page in a chunk, or one after a data page: the format allows one, first. Codes already
    /// checked against the first dictionary would index the second.
    UnexpectedDictionaryPage,
    /// A repetition or definition level past the schema's maximum (see `hybrid_rle.decodeLevels`).
    LevelOutOfRange,
    /// A chunk's decoded values expand past `DecodeOptions.expand_limit`, the query's budget.
    DecodeExceededBudget,
    /// An INT32 value outside its column's 8- or 16-bit integer annotation (`IntRange`).
    IntOutOfRange,
} || page_mod.Error;

/// Choose the right decoder shape for T at comptime.
///   - i32/i64/f32/f64 → Plain.Decoder(T)
///   - []const u8      → Plain.ByteArrayDecoder
///   - bool            → Plain.BooleanDecoder (note: takes num_values)
fn PlainDecoderFor(comptime T: type) type {
    return switch (T) {
        i32, i64, f32, f64 => plain.Decoder(T),
        []const u8 => plain.ByteArrayDecoder,
        bool => plain.BooleanDecoder,
        else => @compileError("unsupported column type: " ++ @typeName(T)),
    };
}

/// The value decoder for the page being read, or none between pages. Variants whose encoding can't carry a T are
/// `void`, so they cost nothing and can never be installed.
fn ActiveDecoder(comptime T: type) type {
    const bytes = T == []const u8;
    return union(enum) {
        idle,
        skipped,
        plain: PlainDecoderFor(T),
        /// BOOLEAN never gets dictionary encoding: the type's cardinality makes it pointless.
        rle_dict: if (T == bool) void else rle_dict.Decoder(T),
        delta_int: if (T == i32 or T == i64) dbp.Decoder(T) else void,
        delta_len_ba: if (bytes) dba.DeltaLengthByteArrayDecoder else void,
        delta_ba: if (bytes) dba.DeltaByteArrayDecoder else void,
        /// PLAIN or BYTE_STREAM_SPLIT FIXED_LEN_BYTE_ARRAY: fixed-width slices, no length prefix.
        flba: if (bytes) plain.FixedLenByteArrayDecoder else void,
        /// RLE-encoded BOOLEAN values: a bit-width-1 hybrid stream, distinct from PLAIN's bit-packed booleans.
        bool_rle: if (T == bool) hybrid_rle.BooleanRleDecoder else void,
        alp: if (T == f32 or T == f64) alp.Decoder(T) else void,
        byte_stream_split: if (T == bool) void else bss.Decoder,
    };
}

/// A flat slice counts from the first row the reader still owes, including the tail of an open page.
const Selection = struct {
    keep: []const u64,
    len: usize,
    left: usize,

    fn canPass(s: Selection, remaining: usize, rows: usize) bool {
        const from = s.left - remaining;
        // A page that crosses the slice boundary can hold rows the next slice needs.
        if (rows > s.len - from) return false;
        const end = from + rows;
        var at = from;
        while (at < end) {
            const bits = s.keep[at / 64] >> @intCast(at % 64);
            if (bits != 0 and at + @ctz(bits) < end) return false;
            at += 64 - at % 64;
        }
        return true;
    }
};

/// Bits needed to encode 0..max inclusive. Used for def/rep-level
/// RLE/bit-packed-hybrid decoding (parquet uses ceil(log2(max+1))).
fn bitWidthFor(max: u32) u8 {
    if (max == 0) return 0;
    return @intCast(32 - @clz(max));
}

fn levelsInto(bytes: []const u8, max_level: anytype, out: []u32) Error!void {
    hybrid_rle.decodeLevels(bytes, @intCast(max_level), out) catch |err| return levelError(err);
}

fn levelError(err: hybrid_rle.LevelError) Error {
    return switch (err) {
        error.CorruptLevels => error.UnexpectedPage,
        error.LevelCountMismatch => error.DefLevelsMismatch,
        error.LevelOutOfRange => error.LevelOutOfRange,
    };
}

pub const DecodeScratch = page_mod.DecodeScratch;

/// A value decoder's failure as the reader reports it: the page is malformed, unless the decoder ran out of memory
/// (a budget's refusal, whose caller may decode on less), which stays what it is.
fn pageError(err: anyerror) Error {
    return if (err == error.OutOfMemory) error.OutOfMemory else error.UnexpectedPage;
}

/// Decode configuration: plain values, free to copy and share between threads. Per-worker state (`DecodeScratch`)
/// is a separate reader argument.
pub const DecodeOptions = struct {
    /// Skip materialising definition levels for pages whose level stream
    /// proves every value present. Kept on each reader so concurrent queries
    /// can choose independently without process-global mutable state.
    fast_levels: bool = false,
    /// null: a flat page at max_def 1 decodes its levels to validity bits, and a deeper flat page stays encoded when
    /// run-dominated. true/false force the encoded stream/the expanded levels for every flat page, to compare against.
    level_runs: ?bool = null,
    /// Let an aggregate scan work on dictionary-encoded columns as codes (filters once per dictionary entry,
    /// histogram aggregates, level-only counts) instead of materialising values. Off only to compare against.
    encoded: bool = true,
    /// Keep codes however near-unique the dictionary: a key folded by a retained domain translates its codes, so
    /// they never cost per-entry work.
    any_dictionary: bool = false,
    /// The most bytes one chunk's pages may inflate to (`PageReader.byte_limit`); set per chunk from its footer.
    page_bytes_limit: usize = std.math.maxInt(usize),
    /// The most bytes one page's DELTA_BYTE_ARRAY values may expand to: the query's memory budget, which a page past
    /// it could only overrun (a few bytes of prefix lengths can ask for a terabyte).
    expand_limit: usize = std.math.maxInt(usize),
    /// Per chunk (`chunkOptions`): the range an INT32 column's narrow integer annotation allows.
    int_range: ?IntRange = null,
    /// Keep repeated list rep/def levels encoded instead of expanding to `[]u32`.
    list_runs: bool = false,
};

/// `o` for the chunk `cm` describes: its pages bounded by `inflateLimit`, and its values by an INT32 column's narrow
/// integer type (`IntRange`).
pub fn chunkOptions(o: DecodeOptions, meta: *const schema.FileMetaData, cm: schema.ColumnMetaData) DecodeOptions {
    var x = o;
    x.page_bytes_limit = @min(o.page_bytes_limit, inflateLimit(cm));
    if (cm.type == .INT32) if (meta.storedSchema(cm.leaf)) |se| {
        x.int_range = IntRange.of(se.element);
    };
    return x;
}

/// The most the pages of chunk `cm` may inflate to: twice what the footer says it holds, plus slack for writers that
/// count loosely. When a compressed chunk claims no more uncompressed bytes than compressed ones (incompressible data,
/// or hyparquet-writer <= 0.16.13 which writes the compressed size into both fields), that number cannot bound
/// inflation; fall back to a finite bound from compressed size and value count.
pub fn inflateLimit(cm: schema.ColumnMetaData) usize {
    const total = std.math.cast(usize, cm.total_uncompressed_size) orelse return std.math.maxInt(usize);
    if (cm.codec != .UNCOMPRESSED and cm.total_uncompressed_size <= cm.total_compressed_size) {
        const compressed = std.math.lossyCast(usize, cm.total_compressed_size);
        const values = std.math.lossyCast(usize, @max(cm.num_values, 0));
        return @max(compressed *| 64, values *| 32) +| (1 << 20);
    }
    return total *| 2 +| (1 << 20);
}

/// The values an INT32 column's 8- or 16-bit integer annotation (INT_8/16, UINT_8/16, or the INTEGER logical type)
/// allows. A wider physical value is no value of the column: zero-extended it read as 16777423 in a UINT_8 column,
/// and truncated, as some readers do, as a number no writer wrote.
pub const IntRange = struct {
    min: i32,
    max: i32,

    pub fn of(se: schema.SchemaElement) ?IntRange {
        const bits: u5, const signed: bool = if (se.logical_type) |lt| switch (lt) {
            .INTEGER => |it| switch (it.bitWidth) {
                8, 16 => .{ @intCast(it.bitWidth), it.isSigned },
                else => return null,
            },
            else => return null,
        } else if (se.converted_type) |ct| switch (ct) {
            .INT_8 => .{ 8, true },
            .INT_16 => .{ 16, true },
            .UINT_8 => .{ 8, false },
            .UINT_16 => .{ 16, false },
            else => return null,
        } else return null;
        const top = @as(i32, 1) << if (signed) bits - 1 else bits;
        return if (signed) .{ .min = -top, .max = top - 1 } else .{ .min = 0, .max = top - 1 };
    }
};

/// Hardwood's definition-level test, ported: a page has no nulls iff its
/// def-level stream is a single RLE run at max_def long enough to cover
/// the page. Decided from the run header in O(1), against the O(n) cost
/// of expanding the stream into a u32 per value and then counting it.
///
/// Conservative by construction — anything that is not obviously one
/// long enough max_def run (bit-packed opener, short run, mixed runs)
/// returns false and takes the ordinary path. A false negative costs the
/// fast path; there is no input for which a false positive is possible,
/// because "opens with an RLE run of value v and length >= n" is exactly
/// the statement "the first n levels all equal v".
fn defStreamAllPresent(def_bytes: []const u8, bit_width: u8, max_def: u32, num_values: usize) bool {
    const run = hybrid_rle.HybridRleDecoder.peekFirstRun(def_bytes, bit_width) orelse return false;
    return run.value == max_def and run.count >= num_values;
}

/// Present values spread to their slots, back to front so a packed value is read before its slot or any below it is
/// written: the `num_present` values sit at the front of `values`, and a slot whose level is below `max_def` takes
/// `default`. No branch on the level, since a column with real nulls mispredicts any; reading `values[read]` at a null
/// slot is harmless (read <= i there) and discarded.
fn scatterByLevels(
    comptime T: type,
    values: []T,
    levels: []const u32,
    max_def: u32,
    num_present: usize,
    default: T,
) void {
    var read: usize = num_present;
    var i: usize = values.len;
    while (i > 0) {
        i -= 1;
        const present = levels[i] == max_def;
        read -= @intFromBool(present);
        const v = values[@min(read, values.len - 1)];
        values[i] = if (present) v else default;
    }
}

/// `scatterByLevels` driven by validity bits (`hybrid_rle.defToBitmap`), slot i at bit `off + i`. A bitmap word of 64
/// present slots is one copy and one of 64 nulls one fill, so per-slot work is left to mixed words only. Those take
/// the target's step, fixed at compile time since zpq has no runtime dispatch: AVX2 fills a 256-bit register of slots
/// per step (`Avx2Expand`), and aarch64 a pair of NEON registers of 4- or 8-byte slots (`NeonExpand`; 16-byte slices
/// keep the loop, a NEON step for them measured slower on Apple M5 at 50% nulls). Every other target (the baseline
/// `-compat` build) loops per slot.
fn ValidityExpand(comptime T: type) type {
    return struct {
        const Step = if (has_avx2 and (@sizeOf(T) == 4 or @sizeOf(T) == 8 or @sizeOf(T) == 16))
            Avx2Expand(T)
        else if (has_neon and (@sizeOf(T) == 4 or @sizeOf(T) == 8))
            NeonExpand(T)
        else
            void;

        const Span = struct { bits: u64, all: u64, take: usize };

        /// The bitmap word holding slot `i`, shifted down to it, and `take`, the slots up to its end or `len`.
        inline fn span(words: []const u64, off: usize, i: usize, len: usize) Span {
            const bit = off + i;
            const take = @min(64 - bit % 64, len - i);
            const all: u64 = if (take == 64) ~@as(u64, 0) else (@as(u64, 1) << @intCast(take)) - 1;
            return .{ .bits = (words[bit / 64] >> @intCast(bit % 64)) & all, .all = all, .take = take };
        }

        /// `dest`'s slots from the present values `src` (as many as the bits set), front to back.
        fn from(dest: []T, src: []align(1) const T, words: []const u64, off: usize, default: T) void {
            var read: usize = 0;
            var i: usize = 0;
            while (i < dest.len) {
                const s = span(words, off, i, dest.len);
                const d = dest[i..][0..s.take];
                if (s.bits == s.all) {
                    @memcpy(d, src[read..][0..s.take]);
                    read += s.take;
                } else if (s.bits == 0) {
                    @memset(d, default);
                } else {
                    var j: usize = 0;
                    if (Step != void) {
                        while (j + Step.E <= s.take and read + Step.E <= src.len) : (j += Step.E) {
                            const m = (s.bits >> @intCast(j)) & Step.mask;
                            Step.store(d.ptr + j, src.ptr + read, m, default);
                            read += @popCount(m);
                        }
                    }
                    while (j < s.take) : (j += 1) {
                        const present = (s.bits >> @intCast(j)) & 1 != 0;
                        // Past the last present value `read` is src.len; a mixed word has one, so src.len >= 1.
                        const v = src[@min(read, src.len - 1)];
                        d[j] = if (present) v else default;
                        read += @intFromBool(present);
                    }
                }
                i += s.take;
            }
        }

        /// In place: the `num_present` values sit at the front of `values`. Spans walk down from the top, so a value
        /// is read before any slot at or below its position is written.
        fn inPlace(values: []T, words: []const u64, off: usize, num_present: usize, default: T) void {
            var read: usize = num_present;
            var i: usize = values.len;
            while (i > 0) {
                // The span ending at slot i: down to its word's start or slot 0.
                const end_bit = off + i;
                const lo = (end_bit - 1) / 64 * 64 -| off;
                const s = span(words, off, lo, i);
                const d = values[lo..i];
                if (s.bits == s.all) {
                    read -= s.take;
                    std.mem.copyBackwards(T, d, values[read..][0..s.take]);
                } else if (s.bits == 0) {
                    @memset(d, default);
                } else {
                    var j: usize = s.take;
                    if (Step != void) {
                        // The ragged top first, so the register steps end on the span's first slot.
                        while (j % Step.E != 0) {
                            j -= 1;
                            const present = (s.bits >> @intCast(j)) & 1 != 0;
                            read -= @intFromBool(present);
                            const v = values[read];
                            d[j] = if (present) v else default;
                        }
                        while (j > 0) {
                            j -= Step.E;
                            const m = (s.bits >> @intCast(j)) & Step.mask;
                            read -= @popCount(m);
                            // read + E <= lo + j + E: the load stays in `values` and precedes the store.
                            Step.store(d.ptr + j, values.ptr + read, m, default);
                        }
                    }
                    while (j > 0) {
                        j -= 1;
                        const present = (s.bits >> @intCast(j)) & 1 != 0;
                        read -= @intFromBool(present);
                        // read <= lo + j: in `values` whether or not the slot is present.
                        const v = values[read];
                        d[j] = if (present) v else default;
                    }
                }
                i = lo;
            }
        }
    };
}

const has_avx2 = builtin.target.cpu.arch == .x86_64 and std.Target.x86.featureSetHas(builtin.target.cpu.features, .avx2);
/// Advanced SIMD is part of every ARMv8-A core, so every aarch64 build takes the NEON step.
const has_neon = builtin.target.cpu.arch == .aarch64 and std.Target.aarch64.featureSetHas(builtin.target.cpu.features, .neon);

/// One AVX2 expand step: the `E` slots of a 256-bit register at `dst` from the next `popcount(m)` values at `src`,
/// through `vpermd` with dword indices from a comptime table of every mask. A null slot's indices carry the sign bit,
/// which `vpermd` ignores and the select turns into `default`. Kept on vectors: routing lanes through byte arrays made
/// LLVM emit a scalar shift chain per lane (measured at 15 ns a value).
fn Avx2Expand(comptime T: type) type {
    return struct {
        const E = 32 / @sizeOf(T);
        const mask: u64 = (1 << E) - 1;
        const Dwords = @Vector(8, u32);
        const table: [1 << E]Dwords = blk: {
            @setEvalBranchQuota(100_000);
            const D = @sizeOf(T) / 4;
            var t: [1 << E]Dwords = undefined;
            for (0..1 << E) |m| {
                var lanes: [8]u32 = @splat(1 << 31);
                var next: u32 = 0;
                for (0..E) |e| if ((m >> e) & 1 != 0) {
                    for (0..D) |k| lanes[e * D + k] = next * D + k;
                    next += 1;
                };
                t[m] = lanes;
            }
            break :blk t;
        };

        /// `src` has `E` values readable.
        inline fn store(dst: [*]T, src: [*]align(1) const T, m: u64, default: T) void {
            const idx = table[@intCast(m)];
            const raw: Dwords = @as(*align(1) const Dwords, @ptrCast(src)).*;
            const moved = asm ("vpermd %[s], %[i], %[d]"
                : [d] "=x" (-> Dwords),
                : [s] "x" (raw),
                  [i] "x" (idx),
            );
            const fill: [E]T = @splat(default);
            const dv: Dwords = @as(*align(1) const Dwords, @ptrCast(&fill)).*;
            const null_slot = @as(@Vector(8, i32), @bitCast(idx)) < @as(@Vector(8, i32), @splat(0));
            @as(*align(1) Dwords, @ptrCast(dst)).* = @select(u32, null_slot, dv, moved);
        }
    };
}

/// One NEON expand step: the `E` slots of two 128-bit registers at `dst` from the next `popcount(m)` values at `src`.
/// NEON has no expand instruction, so `tbx` gathers the 32 source bytes by byte indices from a comptime table of every
/// mask (8 KB for 4-byte values, 512 B for 8-byte). A null slot's indices are 0xFF, out of range, where `tbx` keeps
/// the destination byte: the destination starts as the default fill, so no select follows.
fn NeonExpand(comptime T: type) type {
    return struct {
        const E = 32 / @sizeOf(T);
        const mask: u64 = (1 << E) - 1;
        const Bytes = @Vector(16, u8);
        const Pair = [2]Bytes;
        const table: [1 << E]Pair = blk: {
            @setEvalBranchQuota(200_000);
            const S = @sizeOf(T);
            var t: [1 << E]Pair = undefined;
            for (0..1 << E) |m| {
                var b: [32]u8 = @splat(0xFF);
                var next: u8 = 0;
                for (0..E) |e| if ((m >> e) & 1 != 0) {
                    for (0..S) |k| b[e * S + k] = next * S + k;
                    next += 1;
                };
                t[m] = .{ b[0..16].*, b[16..32].* };
            }
            break :blk t;
        };

        /// `src` has `E` values readable; both source registers are loaded before the store, which may overlap them.
        inline fn store(dst: [*]T, src: [*]align(1) const T, m: u64, default: T) void {
            const idx = &table[@intCast(m)];
            const fill: [E]T = @splat(default);
            const f: *align(1) const Pair = @ptrCast(&fill);
            const s: Pair = @as(*align(1) const Pair, @ptrCast(src)).*;
            const d: *align(1) Pair = @ptrCast(dst);
            d.* = .{ tbx2(f[0], s, idx[0]), tbx2(f[1], s, idx[1]) };
        }

        /// The two-register table form names consecutive registers, hence the fixed pair.
        inline fn tbx2(acc: Bytes, t: Pair, i: Bytes) Bytes {
            var d = acc;
            asm ("tbx %[d].16b, {v28.16b, v29.16b}, %[i].16b"
                : [d] "+w" (d),
                : [t0] "{v28}" (t[0]),
                  [t1] "{v29}" (t[1]),
                  [i] "w" (i),
            );
            return d;
        }
    };
}

/// A chunk's dictionary codes pay while its entries are at most one in this many rows: past that, codes buy nothing
/// over values, and the per-entry work rivals the per-row. The reader keeps no codes past it unless a consumer asks.
pub const dictionary_rows_per_entry: usize = 8;

pub fn ColumnChunkReader(comptime T: type) type {
    return struct {
        const Self = @This();
        pub const Value = T;

        pages: page_mod.PageReader,
        arena: std.mem.Allocator,
        /// A probe's retained dictionary; its other allocations can then be released per page.
        dictionary_arena: ?std.mem.Allocator = null,
        levels: schema.Levels,
        options: DecodeOptions,
        /// The calling worker's reusable page buffers, or null to decode into `arena`. See `DecodeScratch` for the
        /// lifetime rules; the reader holds it only through `scratch_ticket`'s turn.
        scratch: ?*DecodeScratch,
        has_nulls: bool = false,

        /// For FIXED_LEN_BYTE_ARRAY columns: the fixed value width in bytes
        /// (0 for every other type). When > 0, PLAIN / dictionary `[]const u8`
        /// pages are decoded as fixed-width slices (no per-value length prefix)
        /// rather than as length-prefixed BYTE_ARRAY. Set by the caller after
        /// init (defaults to 0 so existing callers are unaffected).
        type_length: usize = 0,

        /// Cached dictionary, if the chunk has one. Populated on the
        /// first DICTIONARY_PAGE we encounter.
        dictionary: ?[]const T = null,
        /// Raw PLAIN dictionary bytes for fixed-width `[]const u8` (same lifetime as `dictionary`).
        dictionary_raw: []const u8 = &.{},
        /// A data page of this chunk has been installed: a dictionary page may no longer follow.
        data_page_seen: bool = false,
        /// Where the dictionary page is, if data pages were passed over before anybody needed it.
        dictionary_at: ?struct { pos: usize, ordinal: u32 } = null,

        active: ActiveDecoder(T) = .idle,
        selection: ?Selection = null,

        /// Decoded definition / repetition levels for the current
        /// data page, when `levels.max_def > 0` / `levels.max_rep > 0`.
        /// Length equals the page's `num_values` (i.e. number of
        /// LEAVES in the page, which for nested columns can be > the
        /// number of logical rows). `current_def_pos` tracks how many
        /// entries the caller has already consumed across decode()
        /// calls within this page.
        current_def_levels: ?[]u32 = null,
        /// Flat fast-level readers retain the validated encoded stream, expanding only a caller's row window.
        current_def_stream: ?hybrid_rle.HybridRleDecoder = null,
        /// A flat max_def-1 page's levels as validity bits (`hybrid_rle.defToBitmap`), bit i for leaf i.
        current_def_bits: ?[]const u64 = null,
        /// The page's nulls, with `current_def_stream` or `current_def_bits`.
        current_def_nulls: usize = 0,
        current_rep_levels: ?[]u32 = null,
        current_rep_bytes: []const u8 = &.{},
        current_page_v2_rows: ?usize = null,
        current_def_pos: usize = 0,
        current_page_num_values: usize = 0,

        /// `--fast-levels`: the current page's def-level stream was
        /// proven all-present in O(1), so it was never expanded and
        /// `current_def_levels` stays null even though max_def > 0.
        /// `decodePageSlice` stamps max_def into the caller's buffer
        /// instead of copying and counting a materialised array.
        current_def_all_present: bool = false,

        /// This reader's claim on `scratch`.
        scratch_ticket: DecodeScratch.Ticket = DecodeScratch.no_ticket,

        /// Values the chunk has left for pages not yet installed: set by the caller to the chunk's num_values,
        /// charged by each data page's header count before its level buffers are sized from it. RLE runs and bit
        /// width 0 let a few bytes claim any count, so the page's own size can't bound it. Unlimited by default.
        value_budget: usize = std.math.maxInt(usize),
        /// What the chunk's DELTA_BYTE_ARRAY pages have expanded to so far, against `DecodeOptions.expand_limit`:
        /// the pages together, since each held to the budget alone took it many times over in a row group read whole.
        expanded: usize = 0,
        /// The installed DELTA_BYTE_ARRAY page's expansion, not yet charged to `expanded`: a count(col) that reads
        /// only its levels never builds the values, and must not be refused for them.
        pending_expansion: usize = 0,
        pub fn init(
            chunk_bytes: []const u8,
            codec: schema.CompressionCodec,
            levels: schema.Levels,
            arena: std.mem.Allocator,
        ) Self {
            return initWithOptions(chunk_bytes, codec, levels, arena, .{}, null);
        }

        pub fn initWithOptions(
            chunk_bytes: []const u8,
            codec: schema.CompressionCodec,
            levels: schema.Levels,
            arena: std.mem.Allocator,
            options: DecodeOptions,
            scratch: ?*DecodeScratch,
        ) Self {
            var pages = page_mod.PageReader.init(chunk_bytes, codec, arena);
            pages.byte_limit = options.page_bytes_limit;
            // Byte-array values are slices into the page bytes, so those pages must outlive the reader.
            if (T != []const u8) pages.scratch = scratch;
            return .{
                .pages = pages,
                .arena = arena,
                .levels = levels,
                .options = options,
                .scratch = scratch,
            };
        }

        /// Compressed data pages replace `scratch.page` and stay valid only until the next page. The dictionary
        /// page stays in `scratch.dict`. A caller that compares or hashes a page before `nextPage` never holds
        /// the chunk's pages at once. Uncompressed pages remain views of the chunk. No scratch, no change.
        pub fn recycleDataPages(self: *Self) void {
            self.pages.scratch = self.scratch;
        }

        /// Decode up to `dest.len` values into `dest`. Returns the
        /// number written. Zero means the chunk is fully consumed.
        ///
        /// **REQUIRED columns only**: the column's `levels.max_def`
        /// must be 0. For OPTIONAL columns (max_def > 0) the caller
        /// MUST use `decodeWithLevels` instead — that path threads
        /// definition levels through and correctly leaves null slots
        /// at their default values rather than silently aliasing them
        /// to whatever the next non-null wire byte happens to be.
        pub fn decode(self: *Self, dest: []T) Error!usize {
            if (self.levels.max_def != 0) return error.LevelsArgMissing;
            return self.decodeInner(dest, null, null);
        }

        /// Decode up to `values.len` values into `values`, alongside
        /// definition levels into `def_levels`. Required for columns
        /// with `levels.max_def > 0` (i.e. OPTIONAL leaves). Slots
        /// where `def_levels[i] < max_def` are nulls; the corresponding
        /// `values[i]` is left at the type's default (0 / false / "").
        ///
        /// `values.len` must equal `def_levels.len`.
        ///
        /// REP-AWARE callers should use `decodeWithRepLevels` instead;
        /// this entry point asserts max_rep == 0.
        pub fn decodeWithLevels(
            self: *Self,
            values: []T,
            def_levels: []u32,
        ) Error!usize {
            if (values.len != def_levels.len) return error.DefLevelsMismatch;
            if (self.levels.max_rep != 0) return error.LevelsArgMissing;
            return self.decodeInner(values, def_levels, null);
        }

        /// Full-nested decode entry. `values`, `def_levels`, and
        /// `rep_levels` must all have the same length (== leaf count
        /// the caller wants). `rep_levels[i] == 0` marks the start of
        /// a new logical row; non-zero values mean continuation at
        /// some depth (max == levels.max_rep).
        pub fn decodeWithRepLevels(
            self: *Self,
            values: []T,
            def_levels: []u32,
            rep_levels: []u32,
        ) Error!usize {
            if (values.len != def_levels.len or values.len != rep_levels.len) {
                return error.DefLevelsMismatch;
            }
            return self.decodeInner(values, def_levels, rep_levels);
        }

        /// Decode without a definition-level buffer at all, for as long
        /// as every page proves itself null-free.
        ///
        /// Returns the number of values written. A short return means
        /// the next page is NOT provably all-present (or the chunk ran
        /// out). That page is installed but entirely unconsumed —
        /// `current_def_pos` is still 0 — so the caller can allocate a
        /// level buffer, back-fill max_def over what was already
        /// written, and resume through `decodeWithLevels` with no gap
        /// and no re-read.
        ///
        /// Only meaningful under `fast_levels`; with it off, no page is
        /// ever marked all-present and this returns 0 immediately.
        pub fn decodeAllPresent(self: *Self, values: []T) Error!usize {
            try self.holdScratch();
            var written: usize = 0;
            while (written < values.len) {
                const remaining_in_page = if (self.hasActivePage())
                    self.current_page_num_values - self.current_def_pos
                else
                    0;

                if (remaining_in_page > 0) {
                    if (!self.current_def_all_present) return written;
                    const want = @min(values.len - written, remaining_in_page);
                    try self.decodePageSlicePresent(values[written .. written + want]);
                    written += want;
                    self.current_def_pos += want;
                    continue;
                }

                self.resetPageState();
                if (!try self.advancePage()) break;
            }
            return written;
        }

        /// A whole chunk's leaves and their level layout, as `readAll` returns them.
        pub const Leaves = struct {
            values: []T,
            /// Null when max_def == 0, or when fast levels proved every leaf present: either way no leaf is null.
            def_levels: ?[]u32 = null,
            /// Null when max_rep == 0.
            rep_levels: ?[]u32 = null,
            has_nulls: bool = false,
        };

        pub fn readAll(self: *Self, num_leaves: usize) (Error || error{ShortDecode})!Leaves {
            // Pages may claim no more values between them than the chunk holds.
            self.value_budget = num_leaves;
            const levels = self.levels;
            const values = try self.arena.alloc(T, num_leaves);
            if (levels.max_rep > 0) {
                const def_levels = try self.arena.alloc(u32, num_leaves);
                const rep_levels = try self.arena.alloc(u32, num_leaves);
                var written: usize = 0;
                while (written < num_leaves) {
                    const n = try self.decodeWithRepLevels(
                        values[written..],
                        def_levels[written..],
                        rep_levels[written..],
                    );
                    if (n == 0) break;
                    written += n;
                }
                if (written != num_leaves) return error.ShortDecode;
                return .{
                    .values = values,
                    .def_levels = def_levels,
                    .rep_levels = rep_levels,
                    .has_nulls = self.has_nulls,
                };
            }
            if (levels.max_def > 0) {
                var written: usize = 0;

                // `--fast-levels`: try to get through the whole chunk without
                // ever allocating the level array. A null `def_levels` then
                // carries the same meaning it always has — every leaf is
                // present — so nothing downstream needs to know this happened.
                //
                // Restricted to max_def == 1, the top-level OPTIONAL leaf that
                // arrow/spark/pandas emit for every nullable flat column. At
                // max_def >= 2 (an optional leaf under an optional group) a null
                // def_levels would have to be re-synthesised as "max_def
                // everywhere" by anything re-encoding the column, and
                // encoder.zig's fallback writes level 1, not level max_def. Not
                // worth widening for: the deeper shapes are rare, and they still
                // get the per-page half of this in `decodePageSlice`.
                if (self.options.fast_levels and levels.max_def == 1) {
                    written = try self.decodeAllPresent(values);
                    if (written == num_leaves) return .{ .values = values, .has_nulls = self.has_nulls };
                }

                // Either fast levels are off, or a page with nulls stopped the
                // pass above. Everything already written came from all-present
                // pages, so its levels are max_def by construction.
                const def_levels = try self.arena.alloc(u32, num_leaves);
                @memset(def_levels[0..written], @intCast(levels.max_def));
                while (written < num_leaves) {
                    const n = try self.decodeWithLevels(values[written..], def_levels[written..]);
                    if (n == 0) break;
                    written += n;
                }
                if (written != num_leaves) return error.ShortDecode;
                return .{ .values = values, .def_levels = def_levels, .has_nulls = self.has_nulls };
            }
            var written: usize = 0;
            while (written < num_leaves) {
                const n = try self.decode(values[written..]);
                if (n == 0) break;
                written += n;
            }
            if (written != num_leaves) return error.ShortDecode;
            return .{ .values = values };
        }

        /// A whole chunk as dictionary codes, as `readAllCodes` returns it.
        pub const CodeLeaves = struct {
            /// `codes[i]` indexes `dict` for leaf i; 0 at null leaves (the def levels govern).
            codes: []u32,
            /// Chunk-lifetime dictionary, copied out of any per-worker scratch.
            dict: []const T,
            def_levels: ?[]u32 = null,
            has_nulls: bool = false,
        };

        pub const CodedOrValues = union(enum) { codes: CodeLeaves, values: Leaves };

        /// Drain the chunk as dictionary codes, never resolving a value. A chunk that is not
        /// dictionary-encoded throughout (a PLAIN fallback page after the dictionary outgrew its page) switches to
        /// values in place: the codes so far are gathered and the remaining pages decode as `readAll` would, so the
        /// fallback costs one gather, not a second decode. Null when there is no coded form at all (BOOLEAN, nested,
        /// a chunk opening with a non-dictionary page); the reader is then untouched past its first page and the
        /// caller decodes with a fresh one.
        pub fn readAllCodes(self: *Self, num_leaves: usize) (Error || error{ShortDecode})!?CodedOrValues {
            if (T == bool) {
                return null;
            } else {
                return self.readAllCodesImpl(num_leaves);
            }
        }

        fn keepCodes(self: *const Self, entries: usize, leaves: usize) bool {
            return entries != 0 and (self.options.any_dictionary or entries <= leaves / dictionary_rows_per_entry);
        }

        fn readAllCodesImpl(self: *Self, num_leaves: usize) (Error || error{ShortDecode})!?CodedOrValues {
            if (self.levels.max_rep > 0) return null;
            // All-present pages are proven from the level stream's opening run (never a false positive) and their
            // levels never expanded; the level array is only built once a page actually has nulls.
            self.options.fast_levels = true;
            self.value_budget = num_leaves;
            try self.holdScratch();
            const max_def: u32 = @intCast(self.levels.max_def);
            var codes: []u32 = &.{};
            var def_out: ?[]u32 = null;
            var dict_ptr: ?[*]const T = null;
            var written: usize = 0;
            while (written < num_leaves) {
                const remaining_in_page = if (self.hasActivePage())
                    self.current_page_num_values - self.current_def_pos
                else
                    0;
                if (remaining_in_page > 0) {
                    if (self.active != .rle_dict) {
                        return .{ .values = try self.finishAsValues(codes, def_out, written, num_leaves) };
                    }
                    const d = self.dictionary orelse return null;
                    if (dict_ptr) |p| {
                        if (p != d.ptr)
                            return .{ .values = try self.finishAsValues(codes, def_out, written, num_leaves) };
                    } else if (!self.keepCodes(d.len, num_leaves)) {
                        // Near-unique dictionary: codes buy nothing over values, and per-entry work rivals per-row.
                        return .{ .values = try self.finishAsValues(codes, def_out, written, num_leaves) };
                    } else {
                        dict_ptr = d.ptr;
                        codes = try self.arena.alloc(u32, num_leaves);
                    }
                    const want = @min(num_leaves - written, remaining_in_page);
                    const out = codes[written..][0..want];
                    const page_has_levels = !self.current_def_all_present and self.hasDefLevels();
                    if (max_def > 0 and def_out == null and page_has_levels) {
                        def_out = try self.arena.alloc(u32, num_leaves);
                        @memset(def_out.?[0..written], max_def);
                    }
                    if (!try self.readPageCodes(out, if (def_out) |dl| dl[written..][0..want] else null))
                        return error.UnexpectedPage;
                    written += want;
                    continue;
                }
                self.resetPageState();
                if (!try self.advancePage()) break;
            }
            if (written != num_leaves) return error.ShortDecode;
            if (num_leaves == 0) return null;
            const dict = self.dictionary orelse return null;
            const owned: []const T = if (T == []const u8) dict else try self.arena.dupe(T, dict);
            return .{ .codes = .{ .codes = codes, .dict = owned, .def_levels = def_out, .has_nulls = self.has_nulls } };
        }

        /// Read codes from the active page only. A non-dictionary page declines without consuming a leaf;
        /// the sliced caller can gather earlier codes and continue through its ordinary value reader.
        pub fn readPageCodes(self: *Self, out: []u32, def_out: ?[]u32) Error!bool {
            if (T == bool) return false;
            if (self.active != .rle_dict or self.dictionary == null) return false;
            std.debug.assert(out.len <= self.pageValuesLeft());
            const max_def: u32 = @intCast(self.levels.max_def);
            std.debug.assert(def_out != null or self.pageAllPresent());
            if (def_out) |d| std.debug.assert(d.len == out.len);
            const idx = &self.active.rle_dict.indices;
            if (def_out == null or self.pageAllPresent()) {
                if (def_out) |dl| @memset(dl, max_def);
                const got = idx.decode(out) catch return error.UnexpectedPage;
                if (got != out.len) return error.UnexpectedPage;
                try self.checkCodes(out);
            } else {
                const src = def_out.?;
                try self.readDefLevels(src);
                var num_present: usize = 0;
                if (self.current_def_bits) |bits| {
                    num_present = hybrid_rle.countBits(bits, self.current_def_pos, out.len);
                } else for (src) |dv| {
                    num_present += @intFromBool(dv == max_def);
                }
                if (num_present > 0) {
                    const got = idx.decode(out[0..num_present]) catch return error.UnexpectedPage;
                    if (got != num_present) return error.UnexpectedPage;
                    try self.checkCodes(out[0..num_present]);
                }
                // A null leaf's code is 0 (the levels say it is null; 0 is also a real index).
                if (num_present != out.len) {
                    self.has_nulls = true;
                    if (self.current_def_bits) |bits|
                        ValidityExpand(u32).inPlace(out, bits, self.current_def_pos, num_present, 0)
                    else
                        scatterByLevels(u32, out, src, max_def, num_present, 0);
                }
            }
            self.current_def_pos += out.len;
            return true;
        }

        /// Whether no leaf of the active page is null, so that nobody needs its levels.
        pub fn pageAllPresent(self: *const Self) bool {
            return self.current_def_all_present or !self.hasDefLevels();
        }

        pub const HistLeaves = struct {
            /// Present leaves per dictionary entry.
            hist: []u64,
            dict: []const T,
            num_present: usize,
            /// With `track_first`: each entry's first leaf, or `no_leaf` for an entry no leaf holds.
            first: ?[]const u32 = null,
            /// With `track_first`: the entries that some leaf holds, by where the first of those is.
            in_order: []const u32 = &.{},
        };

        pub const no_leaf = std.math.maxInt(u32);

        /// Fold the chunk straight into a histogram of dictionary codes, never writing a code or
        /// a value per row. An RLE run of the index stream costs O(1) (`hist[v] += run length`); bit-packed indices
        /// pass through a 256-entry staging buffer. Null rows are counted out from the levels. Null when the chunk is
        /// not dictionary-encoded throughout, or the dictionary is near-unique; the caller then decodes afresh.
        pub const HistOrValues = union(enum) { hist: HistLeaves, values: Leaves };

        /// Leaves of a histogram that aren't all of the chunk.
        pub const HistPart = struct {
            /// How many leaves there still are, with these.
            left: usize,
            /// The `hist` of the leaves before these, or empty if these are the first. Its memory is used again, and
            /// `dict` stays empty, since it is the same as then.
            before: []u64 = &.{},
        };

        /// `track_first` also notes each entry's first leaf (a GROUP BY key's group position), and then declines a
        /// chunk with a null leaf, whose group would need a position too.
        pub fn readAllHistogram(
            self: *Self,
            num_leaves: usize,
            track_first: bool,
            part: ?HistPart,
        ) (Error || error{ShortDecode})!?HistOrValues {
            if (T == bool) {
                return null;
            } else {
                return self.readAllHistogramImpl(num_leaves, track_first, part);
            }
        }

        fn readAllHistogramImpl(
            self: *Self,
            num_leaves: usize,
            track_first: bool,
            part: ?HistPart,
        ) (Error || error{ShortDecode})!?HistOrValues {
            if (self.levels.max_rep > 0) return null;
            if (track_first and num_leaves > no_leaf) return null;
            const all = if (part) |p| p.left else num_leaves;
            const before: []u64 = if (part) |p| p.before else &.{};
            self.options.fast_levels = true;
            self.value_budget = all;
            try self.holdScratch();
            const max_def: u32 = @intCast(self.levels.max_def);
            var hist: []u64 = &.{};
            var n_dict: usize = 0;
            // Interleaved counter tables per entry: a run of rows on one entry would otherwise serialize on one
            // counter's store-to-load chain. Four only where they fit what the chunk's decode is charged (a
            // dictionary of at most num_leaves / 8 entries, against 8 bytes a leaf) and a worker's L2: past it,
            // the extra misses of a larger table cost more than the chain (a 100k-entry key, 3.2 MB in four).
            // Tables under 256 KiB fit every L2 zpq runs on (hw's smallest default) and skip asking: the first
            // ask discovers the topology, ~1 ms the scan's other workers wait out.
            var lanes: usize = 1;
            var first_leaf: ?[]u32 = null;
            var in_order: []u32 = &.{};
            // Entries with no first leaf yet; once none is left, the rest of the chunk only counts.
            var unfound: usize = 0;
            var dict_ptr: ?[*]const T = null;
            var written: usize = 0;
            var present_total: usize = 0;
            var buf: [256]u32 = undefined;
            while (written < num_leaves) {
                const remaining_in_page = if (self.hasActivePage())
                    self.current_page_num_values - self.current_def_pos
                else
                    0;
                if (remaining_in_page > 0) {
                    const first = dict_ptr == null;
                    const usable = self.active == .rle_dict and self.dictionary != null and
                        (before.len > 0 or self.keepCodes(self.dictionary.?.len, all));
                    if (first and !usable) {
                        if (part != null) return null;
                        // Nothing folded yet: decode this chunk as values in place instead of starting over.
                        return .{ .values = try self.finishAsValues(&.{}, null, 0, num_leaves) };
                    }
                    if (self.active != .rle_dict) return null;
                    const d = self.dictionary orelse return null;
                    if (dict_ptr) |p| {
                        if (p != d.ptr) return null;
                    } else {
                        dict_ptr = d.ptr;
                        n_dict = d.len;
                        const tables = n_dict * 4 * @sizeOf(u64);
                        if (n_dict <= num_leaves / 8 and tables <= hw.l2BytesPerWorkerOrDefault())
                            lanes = 4;
                        if (before.len > 0 and before.len != n_dict) return error.UnexpectedPage;
                        hist = if (lanes == 1 and before.len > 0) before else try self.arena.alloc(u64, n_dict * lanes);
                        @memset(hist, 0);
                        if (track_first) {
                            first_leaf = try self.arena.alloc(u32, d.len);
                            @memset(first_leaf.?, no_leaf);
                            in_order = try self.arena.alloc(u32, d.len);
                            unfound = d.len;
                        }
                    }
                    const want = @min(num_leaves - written, remaining_in_page);
                    var present = want;
                    if (max_def > 0 and !self.current_def_all_present and self.hasDefLevels()) {
                        present = try self.countDefPresent(want);
                    }
                    if (track_first and present != want) return null;
                    const idx = &self.active.rle_dict.indices;
                    // Bounded by the buffer allocated, not by whatever dictionary is installed now.
                    if (n_dict == 0 or d.len != n_dict) return error.UnexpectedPage;
                    var left = present;
                    while (left > 0) {
                        // Leaves and present leaves coincide when first leaves are tracked (no nulls), and a tracked
                        // chunk has at most `no_leaf` of them. Untracked, the position can pass u32 and is not used.
                        const leaf = written + (present - left);
                        if (idx.takeRleRun(left) catch return error.UnexpectedPage) |run| {
                            if (run.value >= n_dict) return error.UnexpectedPage;
                            if (unfound > 0 and first_leaf.?[run.value] == no_leaf) {
                                first_leaf.?[run.value] = @intCast(leaf);
                                in_order[n_dict - unfound] = run.value;
                                unfound -= 1;
                            }
                            hist[run.value * lanes] += run.count;
                            left -= run.count;
                            continue;
                        }
                        const take = @min(left, buf.len, idx.packedLeft());
                        const got = idx.decode(buf[0..take]) catch return error.UnexpectedPage;
                        if (got == 0) return error.UnexpectedPage;
                        const oob = switch (lanes) {
                            inline 1, 4 => |l| countCodes(l, hist, n_dict, buf[0..got]),
                            else => unreachable,
                        };
                        if (oob) return error.UnexpectedPage;
                        if (unfound > 0) for (buf[0..got], 0..) |k, j| {
                            if (first_leaf.?[k] == no_leaf) {
                                first_leaf.?[k] = @intCast(leaf + j);
                                in_order[n_dict - unfound] = k;
                                unfound -= 1;
                            }
                        };
                        left -= got;
                    }
                    present_total += present;
                    written += want;
                    self.current_def_pos += want;
                    continue;
                }
                self.resetPageState();
                if (!try self.advancePage()) break;
            }
            if (written != num_leaves) return error.ShortDecode;
            if (num_leaves == 0) return null;
            // In place: entry i's total lands in slot i, a lane of an entry no later than i, already summed.
            if (lanes > 1) for (0..n_dict) |i| {
                var t: u64 = 0;
                for (hist[i * lanes ..][0..lanes]) |c| t += c;
                hist[i] = t;
            };
            hist = hist[0..n_dict];
            const dict = self.dictionary orelse return null;
            const owned: []const T = if (before.len > 0) &.{} else if (T == []const u8) dict else try self.arena.dupe(T, dict);
            const found = in_order[0..if (track_first) n_dict - unfound else 0];
            return .{ .hist = .{
                .hist = hist,
                .dict = owned,
                .num_present = present_total,
                .first = first_leaf,
                .in_order = found,
            } };
        }

        /// Whether none of the chunk's rows is null. The levels of every page say so, and no value is looked at.
        pub fn hasNoNull(self: *Self, num_leaves: usize) (Error || error{ShortDecode})!bool {
            if (self.levels.max_def == 0) return true;
            if (self.levels.max_rep > 0) return false;
            self.options.fast_levels = true;
            self.value_budget = num_leaves;
            try self.holdScratch();
            var seen: usize = 0;
            while (seen < num_leaves) {
                const left = if (self.hasActivePage()) self.current_page_num_values - self.current_def_pos else 0;
                if (left == 0) {
                    self.resetPageState();
                    if (!try self.advancePage()) return error.ShortDecode;
                    continue;
                }
                const some = @min(num_leaves - seen, left);
                if (!self.current_def_all_present and self.hasDefLevels() and try self.countDefPresent(some) != some) return false;
                seen += some;
                self.current_def_pos += some;
            }
            return true;
        }

        /// Count `codes` into `hist`'s `lanes` interleaved tables, row j into lane j % lanes. True if a code is past
        /// the dictionary (it is counted, clamped, and the caller fails the chunk).
        fn countCodes(comptime lanes: usize, hist: []u64, n_dict: usize, codes: []const u32) bool {
            var oob: u32 = 0;
            var j: usize = 0;
            while (j + lanes <= codes.len) : (j += lanes) inline for (0..lanes) |l| {
                const k = codes[j + l];
                oob |= @intFromBool(k >= n_dict);
                hist[@as(usize, @min(k, n_dict - 1)) * lanes + l] += 1;
            };
            for (codes[j..]) |k| {
                oob |= @intFromBool(k >= n_dict);
                hist[@as(usize, @min(k, n_dict - 1)) * lanes] += 1;
            }
            return oob != 0;
        }

        /// The next `def_out.len` leaves' definition levels, and no value of them, for a reader taken a slice at a
        /// time: a count(col) then reads the same pages whichever way its budget cuts the row group. Returns the leaves
        /// read, fewer only at the chunk's end.
        pub fn readLevels(self: *Self, def_out: []u32) Error!usize {
            std.debug.assert(self.levels.max_rep == 0 and self.levels.max_def > 0);
            self.options.fast_levels = true;
            if (T == []const u8) self.pages.scratch = self.scratch;
            try self.holdScratch();
            const max_def: u32 = @intCast(self.levels.max_def);
            var written: usize = 0;
            while (written < def_out.len) {
                const left = self.pageValuesLeft();
                if (left > 0) {
                    const want = @min(def_out.len - written, left);
                    const dst = def_out[written..][0..want];
                    if (self.current_def_all_present or !self.hasDefLevels())
                        @memset(dst, max_def)
                    else
                        try self.readDefLevels(dst);
                    written += want;
                    self.current_def_pos += want;
                    continue;
                }
                self.resetPageState();
                if (!try self.advancePage()) break;
            }
            return written;
        }

        /// Go on past the next `n` leaves of the active page, for whom nobody will ask. False, and nothing has changed, if
        /// the page has them in a form where that takes decoding them. What is the matter with one of them, a code that
        /// the dictionary doesn't have for example, isn't noticed.
        pub fn passLeaves(self: *Self, n: usize) Error!bool {
            std.debug.assert(n <= self.pageValuesLeft() and self.levels.max_rep == 0);
            if (T == bool) return false;
            const fixed = comptime (T == i32 or T == i64 or T == f32 or T == f64);
            switch (self.active) {
                .rle_dict => {},
                .plain => if (!fixed) return false,
                .alp => if (T != f32 and T != f64) unreachable,
                .byte_stream_split => {},
                else => return false,
            }
            try self.holdScratch();
            if (self.pending_expansion > 0) try self.chargeExpansion();
            const all = self.current_def_all_present or !self.hasDefLevels();
            const present = if (all) n else try self.countDefPresent(n);
            const passed = switch (self.active) {
                .rle_dict => |*d| d.indices.skip(present) catch |err| return pageError(err),
                .plain => |*d| if (comptime fixed) d.skip(present) else unreachable,
                .alp => |*d| if (T == f32 or T == f64) d.skip(present) else unreachable,
                .byte_stream_split => |*d| blk: {
                    const take = @min(present, d.total - d.pos);
                    d.pos += take;
                    break :blk take;
                },
                else => unreachable,
            };
            if (passed != present) return error.UnexpectedPage;
            self.current_def_pos += n;
            return true;
        }

        /// Indices come from the file: one past the dictionary would be an out-of-bounds read downstream.
        fn checkCodes(self: *Self, out: []const u32) Error!void {
            const dict = self.dictionary.?;
            if (out.len == 0) return;
            if (dict.len >= (@as(u64, 1) << @intCast(self.active.rle_dict.indices.bit_width))) return;
            const V = @Vector(8, u32);
            var acc: V = @splat(0);
            var i: usize = 0;
            while (i + 8 <= out.len) : (i += 8) acc = @max(acc, @as(V, out[i..][0..8].*));
            var mx: u32 = @reduce(.Max, acc);
            while (i < out.len) : (i += 1) mx = @max(mx, out[i]);
            if (mx >= dict.len) return error.UnexpectedPage;
        }

        /// Dictionary fallback mid-chunk: gather the leaves decoded as codes so far, then decode the rest as values.
        fn finishAsValues(
            self: *Self,
            codes: []const u32,
            def_out: ?[]u32,
            written: usize,
            num_leaves: usize,
        ) (Error || error{ShortDecode})!Leaves {
            const values = try self.arena.alloc(T, num_leaves);
            if (written > 0) {
                const dict = self.dictionary orelse return error.DictionaryMissing;
                for (values[0..written], codes[0..written]) |*v, k| {
                    if (k >= dict.len) return error.UnexpectedPage;
                    v.* = dict[k];
                }
            }
            const max_def: u32 = @intCast(self.levels.max_def);
            var w = written;
            // While no page has had a null, pages proven all-present still decode without levels, as `readAll` does
            // them: at max_def 1 only, where a missing level array means level 1 everywhere to every reader. Fixed
            // width only: byte-array chunks read this way peaked 23% higher (a long-string count DISTINCT, a LIKE
            // scan) for no time saved, cause not yet found.
            if (T != []const u8 and max_def == 1 and def_out == null and self.options.fast_levels) {
                w += try self.decodeAllPresent(values[w..]);
                if (w == num_leaves) return .{ .values = values, .has_nulls = self.has_nulls };
            }
            // Values decode needs expanded levels from here on.
            self.options.fast_levels = false;
            var def_buf = def_out;
            if (max_def > 0 and def_buf == null) {
                def_buf = try self.arena.alloc(u32, num_leaves);
                @memset(def_buf.?[0..w], max_def);
            }
            if (def_buf) |dl| {
                for (values[0..written], dl[0..written]) |*v, dv| {
                    if (dv < max_def) v.* = defaultValue();
                }
                while (w < num_leaves) {
                    const n = try self.decodeWithLevels(values[w..], dl[w..]);
                    if (n == 0) break;
                    w += n;
                }
                if (w != num_leaves) return error.ShortDecode;
                return .{ .values = values, .def_levels = dl, .has_nulls = self.has_nulls };
            }
            while (w < num_leaves) {
                const n = try self.decode(values[w..]);
                if (n == 0) break;
                w += n;
            }
            if (w != num_leaves) return error.ShortDecode;
            return .{ .values = values };
        }

        fn decodeInner(self: *Self, values: []T, def_levels_opt: ?[]u32, rep_levels_opt: ?[]u32) Error!usize {
            try self.holdScratch();
            var written: usize = 0;
            while (written < values.len) {
                // If we have an active page, drain it first.
                const remaining_in_page = if (self.hasActivePage())
                    self.current_page_num_values - self.current_def_pos
                else
                    0;

                if (remaining_in_page > 0) {
                    const want = @min(values.len - written, remaining_in_page);
                    const v_slice = values[written .. written + want];
                    if (def_levels_opt) |dl| {
                        const rl_slice: ?[]u32 = if (rep_levels_opt) |rl|
                            rl[written .. written + want]
                        else
                            null;
                        try self.decodePageSlice(v_slice, dl[written .. written + want], rl_slice);
                    } else {
                        try self.decodePageSlicePresent(v_slice);
                    }
                    written += want;
                    self.current_def_pos += want;
                    continue;
                }

                // Page exhausted (or none active); advance.
                self.resetPageState();
                if (!try self.advancePage()) break;
            }
            return written;
        }

        /// Entry check for every public decode / seek path; a no-op without a scratch or outside safe builds.
        fn holdScratch(self: *Self) Error!void {
            if (self.scratch) |s| try s.hold(&self.scratch_ticket);
        }

        fn chargePage(self: *Self, num_values: usize) Error!void {
            if (num_values > self.value_budget) return error.PageValueCountExceedsChunk;
            self.value_budget -= num_values;
        }

        fn hasActivePage(self: *const Self) bool {
            return self.active != .idle;
        }

        /// Values the active page has left; 0 when no page is active or it is drained.
        pub fn pageValuesLeft(self: *const Self) usize {
            if (!self.hasActivePage()) return 0;
            return self.current_page_num_values - self.current_def_pos;
        }

        /// The next `n` values where the page has them, until the next page is read. Null, and nothing is read, unless
        /// they are plain numbers of the page at hand and none of them can be NULL.
        pub fn lend(self: *Self, n: usize) Error!?[]const T {
            switch (T) {
                i32, i64, f32, f64 => {},
                else => return null,
            }
            if (self.active != .plain or n > self.pageValuesLeft() or !self.pageAllPresent()) return null;
            const own = self.active.plain.lend(n) orelse return null;
            if (T == i32) try self.checkIntRange(own);
            self.current_def_pos += n;
            return own;
        }

        /// The next `n` values as raw little-endian bytes where the page lies, or null if not plain/FLBA.
        pub fn lendRawBytes(self: *Self, n: usize) ?[]const u8 {
            return switch (T) {
                f32, f64 => if (self.active == .plain) self.active.plain.lendBytes(n) else null,
                []const u8 => if (self.active == .flba) self.active.flba.lendBytes(n) else null,
                else => null,
            };
        }

        /// Decode `n` raw little-endian element bytes into `dest`, or skip past them when `dest` is null.
        pub fn decodeRawBytes(self: *Self, dest: ?[]u8, n: usize) Error!void {
            if (n == 0) return;
            if (self.lendRawBytes(n)) |raw| {
                if (dest) |d| @memcpy(d, raw);
                return;
            }
            if (comptime T != bool) if (self.active == .byte_stream_split) {
                const d = &self.active.byte_stream_split;
                if (dest) |out| try d.decodeBytes(out, n) else try d.skip(n);
                return;
            };
            if (comptime T != bool) if (self.active == .rle_dict) {
                if (self.pending_expansion > 0) try self.chargeExpansion();
                const d = &self.active.rle_dict;
                if (dest) |out| {
                    if (comptime (T == f32 or T == f64) and builtin.target.cpu.arch.endian() == .little) {
                        const W = @sizeOf(T);
                        if (out.len != n * W) return error.UnexpectedPage;
                        const raw = std.mem.sliceAsBytes(d.dictionary);
                        const got = d.decodeFixed(W, raw, out) catch |e| return pageError(e);
                        if (got != n) return error.UnexpectedPage;
                        return;
                    } else if (comptime T == []const u8) switch (self.type_length) {
                        inline 2, 4, 8 => |W| {
                            if (out.len != n * W or self.dictionary_raw.len != d.dictionary.len * W)
                                return error.UnexpectedPage;
                            if ((d.decodeFixed(W, self.dictionary_raw, out) catch |e| return pageError(e)) != n)
                                return error.UnexpectedPage;
                            return;
                        },
                        else => {},
                    };
                } else {
                    if ((d.indices.skip(n) catch |e| return pageError(e)) != n) return error.UnexpectedPage;
                    return;
                }
            };
            var buf: [256]T = undefined;
            var off: usize = 0;
            var left = n;
            while (left > 0) {
                const take = @min(left, buf.len);
                if (try self.decodePackedFromCurrentPage(buf[0..take]) != take) return error.UnexpectedPage;
                if (dest) |d| {
                    if (comptime (T == f32 or T == f64)) {
                        for (buf[0..take]) |v| {
                            std.mem.writeInt(
                                @Int(.unsigned, @bitSizeOf(T)),
                                d[off..][0..@sizeOf(T)],
                                @bitCast(v),
                                .little,
                            );
                            off += @sizeOf(T);
                        }
                    } else if (comptime T == []const u8) {
                        for (buf[0..take]) |s| {
                            if (s.len != self.type_length) return error.UnexpectedPage;
                            @memcpy(d[off..][0..s.len], s);
                            off += s.len;
                        }
                    } else unreachable;
                }
                left -= take;
            }
        }

        /// Leave the current page and install the next data page: false at the chunk's end. With `pageValuesLeft`,
        /// lets a caller decode a page at a time and free what the drained page allocated before reading the next.
        pub fn nextPage(self: *Self) Error!bool {
            try self.holdScratch();
            self.resetPageState();
            return self.advancePage();
        }

        /// Take in the dictionary page if it is what comes next, and leave the data pages for later. Null if it isn't.
        pub fn takeDictionary(self: *Self) Error!?[]const T {
            try self.holdScratch();
            self.resetPageState();
            const p = (try self.pages.peek()) orelse return null;
            if (p.header.type != .DICTIONARY_PAGE) return null;
            try self.installDictionary((try self.pages.next()).?);
            return self.dictionary;
        }

        /// The chunk's dictionary, when it opens with one and every data page after it is dictionary-encoded; null
        /// otherwise (a PLAIN page after the dictionary outgrew its page holds values the dictionary lacks). Reads
        /// every page header first, and the dictionary page only once they all qualify; never a data page's body.
        /// For a fresh reader.
        pub fn dictionaryOfEveryPage(self: *Self) Error!?[]const T {
            return self.coveredDictionary(null);
        }

        // When a caller needs codes or nothing, decline mixed pages and costly dictionaries by header alone.
        pub fn coveredDictionary(self: *Self, code_rows: ?usize) Error!?[]const T {
            try self.holdScratch();
            // Where the dictionary is, and its number among the chunk's pages: the rewind restores both.
            var dict_at: ?struct { pos: usize, ordinal: u32 } = null;
            while (try self.pages.peek()) |p| {
                switch (p.header.type) {
                    .DICTIONARY_PAGE => {
                        if (dict_at != null) return error.UnexpectedDictionaryPage;
                        if (code_rows) |n| {
                            const dh = p.header.dictionary_page_header orelse return error.UnexpectedPage;
                            if (!self.keepCodes(@intCast(dh.num_values), n)) return null;
                        }
                        dict_at = .{ .pos = self.pages.pos, .ordinal = self.pages.ordinal };
                    },
                    .INDEX_PAGE => {},
                    .DATA_PAGE, .DATA_PAGE_V2 => {
                        if (dict_at == null) return null;
                        const encoding = if (p.header.data_page_header) |h|
                            h.encoding
                        else if (p.header.data_page_header_v2) |h| h.encoding else return error.UnexpectedPage;
                        if (encoding != .RLE_DICTIONARY and encoding != .PLAIN_DICTIONARY) return null;
                    },
                }
                self.pages.pass(p);
            }
            const at = dict_at orelse return null;
            self.pages.pos = at.pos;
            self.pages.ordinal = at.ordinal;
            try self.installDictionary((try self.pages.next()).?);
            return self.dictionary;
        }

        /// With the current page drained, pass over the next data page of this flat chunk by its header alone, never
        /// decompressing it, when it holds at most `max_rows` rows. A dictionary page in the way waits for the first
        /// page that is read.
        /// The rows passed over, or null when the next page must be installed to be read (it holds more rows, or the
        /// chunk is done).
        pub fn passPageWithin(self: *Self, max_rows: usize) Error!?usize {
            std.debug.assert((self.levels.max_rep == 0 or self.options.list_runs) and self.pageValuesLeft() == 0);
            try self.holdScratch();
            self.resetPageState();
            while (try self.pages.peek()) |p| switch (p.header.type) {
                .DICTIONARY_PAGE => {
                    if (self.dictionary != null or self.dictionary_at != null or self.data_page_seen)
                        return error.UnexpectedDictionaryPage;
                    self.dictionary_at = .{ .pos = self.pages.pos, .ordinal = self.pages.ordinal };
                    self.pages.pass(p);
                },
                .INDEX_PAGE => self.pages.pass(p),
                .DATA_PAGE, .DATA_PAGE_V2 => {
                    const is_list = self.levels.max_rep > 0;
                    const rows: usize, const vals: usize, const stand_in: bool =
                        if (p.header.data_page_header) |h| blk: {
                        if (is_list) return null;
                        break :blk .{ @intCast(h.num_values), @intCast(h.num_values), false };
                    } else if (p.header.data_page_header_v2) |h| .{
                        @intCast(if (is_list) h.num_rows else h.num_values),
                        @intCast(h.num_values),
                        is_list and h.encoding == .BIT_PACKED and p.header.compressed_page_size == 0,
                    } else return error.UnexpectedPage;
                    if (rows > max_rows) return null;
                    if (self.selection) |s| if (!is_list and !s.canPass(self.value_budget, rows)) return null;
                    if (!stand_in) try self.chargePage(vals);
                    self.data_page_seen = true;
                    self.pages.pass(p);
                    return rows;
                },
            };
            return null;
        }

        /// Pass over what is left of the page at hand. None of it is decoded.
        pub fn leavePage(self: *Self) void {
            self.resetPageState();
        }

        fn resetPageState(self: *Self) void {
            self.active = .idle;
            self.pending_expansion = 0;
            self.current_def_levels = null;
            self.current_def_stream = null;
            self.current_def_bits = null;
            self.current_def_nulls = 0;
            self.current_rep_levels = null;
            self.current_def_all_present = false;
            self.current_def_pos = 0;
            self.current_page_num_values = 0;
        }

        /// Whether this page's def levels can be skipped entirely.
        ///
        /// Restricted to `max_rep == 0` on purpose. A repeated column's
        /// caller wants rep levels regardless, so skipping the def array
        /// saves half the level traffic at best — and every zpq query
        /// surface rejects nested columns before decode, so the case has
        /// no reachable consumer to justify the extra path. Flat columns
        /// are where the levels are pure overhead.
        fn canSkipDefLevels(self: *const Self, def_bytes: []const u8, bit_width: u8, num_values: usize) bool {
            if (!self.options.fast_levels) return false;
            if (self.levels.max_rep != 0 and !self.options.list_runs) return false;
            return defStreamAllPresent(def_bytes, bit_width, @intCast(self.levels.max_def), num_values);
        }

        fn tryDecodeBssMasked(self: *Self, values: []T, bits: ?[]const u64, num_present: usize) Error!bool {
            if (comptime (T == bool or T == []const u8)) return false;
            if (self.active != .byte_stream_split or self.levels.max_rep != 0 or values.len == 0) return false;
            const sel = self.selection orelse return false;
            const rem = self.value_budget + self.pageValuesLeft();
            if (sel.left < rem) return false;
            const off = sel.left - rem;
            if (off >= sel.len or values.len > sel.len - off) return false;
            if (hybrid_rle.countBits(sel.keep, off, values.len) * 8 >= values.len) return false;
            const d = &self.active.byte_stream_split;
            if (num_present > d.total - d.pos) return error.UnexpectedPage;
            @memset(values, defaultValue());
            const base = d.pos;
            var p: usize = 0;
            var i: usize = 0;
            while (i < values.len) {
                const chunk = @min(64, values.len - i);
                const km = bss.readWord(sel.keep, off + i, chunk);
                const vm = if (bits) |bm| bss.readWord(bm, self.current_def_pos + i, chunk) else ~@as(u64, 0);
                var m = km & vm;
                while (m != 0) : (m &= m - 1) {
                    const b: usize = @ctz(m);
                    const before = if (bits != null) @popCount(vm & ((@as(u64, 1) << @intCast(b)) - 1)) else b;
                    values[i + b] = d.readValue(T, base + p + before);
                }
                p += if (bits != null) @popCount(vm) else chunk;
                i += chunk;
            }
            std.debug.assert(p == num_present);
            d.pos = base + num_present;
            if (T == i32) try self.checkIntRange(values);
            return true;
        }

        /// REQUIRED-column path: ask the active per-page decoder for
        /// `dest.len` values directly.
        fn decodePageSlicePresent(self: *Self, dest: []T) Error!void {
            if (try self.tryDecodeBssMasked(dest, null, dest.len)) return;
            const got = try self.decodePackedFromCurrentPage(dest);
            if (got != dest.len) return error.UnexpectedPage;
        }

        /// OPTIONAL-column path: copy def-level slice (and rep-level
        /// slice when caller provided one) into the caller's buffers,
        /// count num_present, ask the per-page decoder for that many
        /// packed values into the front of `values`, then scatter
        /// them into the correct slots walking backwards (so we never
        /// overwrite a packed value before reading it). Null slots
        /// default-initialise to zero / false / empty-slice.
        fn decodePageSlice(self: *Self, values: []T, def_levels_out: []u32, rep_levels_out: ?[]u32) Error!void {
            // All-present page under --fast-levels: the levels were
            // never expanded, so there is nothing to copy or count.
            // Stamp the caller's slice and go straight to the packed
            // values, exactly as the REQUIRED path does.
            if (self.current_def_all_present) {
                @memset(def_levels_out, @intCast(self.levels.max_def));
                if (rep_levels_out) |rl_out| @memset(rl_out, 0);
                return self.decodePageSlicePresent(values);
            }
            if (self.current_def_bits) |bits| return self.decodeBitsSlice(values, def_levels_out, rep_levels_out, bits);

            try self.readDefLevels(def_levels_out);
            const src = def_levels_out;

            if (rep_levels_out) |rl_out| {
                if (self.current_rep_levels) |rl| {
                    const rl_src = rl[self.current_def_pos .. self.current_def_pos + values.len];
                    @memcpy(rl_out, rl_src);
                } else {
                    @memset(rl_out, 0);
                }
            }

            const max_def: u32 = @intCast(self.levels.max_def);
            var num_present: usize = 0;
            for (src) |d| {
                if (d == max_def) num_present += 1;
            }

            // Fast path: no nulls in this batch. The packed decoder
            // writes directly into `values` (no scatter needed). Real
            // data hits this constantly — declared-OPTIONAL columns
            // often have null_count == 0 in practice, and parquet
            // doesn't tell us upfront so we fall back to checking
            // num_present after the scan. Profile (2026-05-07) showed
            // `decodePageSlice` at 28% of decode CPU; the scatter loop
            // was a big chunk of that.
            if (num_present == values.len) return self.decodePageSlicePresent(values);

            self.has_nulls = true;

            if (num_present > 0) {
                const got = try self.decodePackedFromCurrentPage(values[0..num_present]);
                if (got != num_present) return error.UnexpectedPage;
            }
            scatterByLevels(T, values, src, max_def, num_present, defaultValue());
        }

        /// `decodePageSlice` on a validity-bit page. A slice without nulls decodes directly without scattering.
        /// PLAIN fixed-width values expand straight from the page bytes; every other decoder fills the front of
        /// `values`, which then spreads in place.
        fn decodeBitsSlice(
            self: *Self,
            values: []T,
            def_levels_out: []u32,
            rep_levels_out: ?[]u32,
            bits: []const u64,
        ) Error!void {
            const off = self.current_def_pos;
            hybrid_rle.bitsToLevels(def_levels_out, bits, off);
            if (rep_levels_out) |rl_out| @memset(rl_out, 0);
            const num_present = hybrid_rle.countBits(bits, off, values.len);
            if (num_present == values.len) return self.decodePageSlicePresent(values);
            self.has_nulls = true;
            if (try self.tryDecodeBssMasked(values, bits, num_present)) return;
            const Expand = ValidityExpand(T);
            if (comptime plain_is_le_bytes) {
                // A short payload goes through the packed decoder, so a narrow integer out of range in the bytes
                // there is reported before the missing values are.
                if (self.active == .plain and
                    num_present * @sizeOf(T) <= self.active.plain.bytes.len - self.active.plain.pos)
                {
                    const dec = &self.active.plain;
                    const need = num_present * @sizeOf(T);
                    const src = std.mem.bytesAsSlice(T, dec.bytes[dec.pos..][0..need]);
                    Expand.from(values, src, bits, off, defaultValue());
                    dec.pos += need;
                    // A null slot is 0, which every narrow integer annotation allows.
                    if (T == i32) try self.checkIntRange(values);
                    return;
                }
            }
            if (num_present > 0) {
                const got = try self.decodePackedFromCurrentPage(values[0..num_present]);
                if (got != num_present) return error.UnexpectedPage;
            }
            Expand.inPlace(values, bits, off, num_present, defaultValue());
        }

        /// PLAIN fixed-width values are their little-endian bytes, so a little-endian target can read them in place.
        const plain_is_le_bytes = (T == i32 or T == i64 or T == f32 or T == f64) and
            builtin.target.cpu.arch.endian() == .little;

        fn decodePackedFromCurrentPage(self: *Self, dest: []T) Error!usize {
            if (self.pending_expansion > 0) try self.chargeExpansion();
            const got = switch (self.active) {
                .idle => 0,
                .skipped => blk: {
                    @memset(dest, defaultValue());
                    break :blk dest.len;
                },
                .byte_stream_split => |*d| if (comptime T == bool) unreachable else if (comptime T == []const u8)
                    try d.decodeSlices(self.arena, dest)
                else
                    d.decodeValues(T, dest),
                inline else => |*d| if (@TypeOf(d.*) == void)
                    unreachable
                else
                    d.decode(dest) catch |e| return pageError(e),
            };
            // A dictionary's codes index entries checked when it was installed.
            if (T == i32 and self.active != .rle_dict) try self.checkIntRange(dest[0..got]);
            return got;
        }

        /// The caller gave the pages decoded so far back (their arena reset): what they expanded to is no longer
        /// held, and is not counted against the next.
        pub fn releaseExpansion(self: *Self) void {
            self.expanded = 0;
        }

        fn chargeExpansion(self: *Self) Error!void {
            self.expanded +|= self.pending_expansion;
            self.pending_expansion = 0;
            if (self.expanded > self.options.expand_limit) return error.DecodeExceededBudget;
        }

        /// `error.IntOutOfRange` for a value past the column's 8- or 16-bit integer annotation (`IntRange`).
        fn checkIntRange(self: *const Self, values: []const i32) Error!void {
            const r = self.options.int_range orelse return;
            const L = 16;
            const V = @Vector(L, i32);
            var lo: V = @splat(r.min);
            var hi: V = @splat(r.max);
            var i: usize = 0;
            while (i + L <= values.len) : (i += L) {
                const v: V = values[i..][0..L].*;
                lo = @min(lo, v);
                hi = @max(hi, v);
            }
            var min = @reduce(.Min, lo);
            var max = @reduce(.Max, hi);
            for (values[i..]) |v| {
                min = @min(min, v);
                max = @max(max, v);
            }
            if (min < r.min or max > r.max) return error.IntOutOfRange;
        }

        /// BYTE_STREAM_SPLIT: transpose the byte-planes back to PLAIN layout
        /// and install the PLAIN (or FLBA) decoder over the result. Width is
        /// the value's fixed byte size — `@sizeOf(T)` for the numeric types,
        /// `type_length` for FIXED_LEN_BYTE_ARRAY (covers float16 / flba /
        /// decimal-FLBA). BOOLEAN and length-prefixed BYTE_ARRAY have no fixed
        /// width and so cannot be BSS-encoded.
        fn installByteStreamSplit(self: *Self, values_bytes: []const u8) Error!void {
            const width: usize = switch (T) {
                i32, i64, f32, f64 => @sizeOf(T),
                []const u8 => self.type_length,
                else => 0,
            };
            if (width == 0) return error.UnsupportedEncoding;
            if (comptime T == bool) unreachable;
            self.active = .{ .byte_stream_split = try bss.Decoder.init(values_bytes, width) };
        }

        /// PLAIN values, shared by the V1 and V2 installers so the two can't disagree on a type's layout.
        /// FIXED_LEN_BYTE_ARRAY (`type_length > 0`) has no per-value length prefix, so it must not go through the
        /// length-prefixed BYTE_ARRAY decoder. `bool_count` bounds the bit-packed BOOLEAN stream.
        fn installPlain(self: *Self, values_bytes: []const u8, bool_count: usize) void {
            if (T == []const u8 and self.type_length > 0) {
                self.active = .{ .flba = plain.FixedLenByteArrayDecoder.init(values_bytes, self.type_length) };
                return;
            }
            self.active = .{ .plain = switch (T) {
                i32, i64, f32, f64 => plain.Decoder(T).init(values_bytes),
                []const u8 => plain.ByteArrayDecoder.init(values_bytes),
                bool => plain.BooleanDecoder.init(values_bytes, bool_count),
                else => unreachable,
            } };
        }

        /// RLE-encoded BOOLEAN values. The values region opens with a 4-byte
        /// little-endian length prefix (the RLE stream's byte length), in both
        /// V1 and V2 data pages, followed by the bit-width-1 hybrid stream.
        fn installRleBoolean(self: *Self, values_bytes: []const u8) Error!void {
            if (T != bool) return error.UnsupportedEncoding;
            if (values_bytes.len < 4) return error.UnexpectedPage;
            const rle_len: usize = std.mem.readInt(u32, values_bytes[0..4], .little);
            if (rle_len > values_bytes.len - 4) return error.UnexpectedPage;
            self.active = .{ .bool_rle = hybrid_rle.BooleanRleDecoder.init(values_bytes[4 .. 4 + rle_len]) };
        }

        fn defaultValue() T {
            return switch (T) {
                i32, i64 => 0,
                f32, f64 => 0.0,
                bool => false,
                []const u8 => "",
                else => @compileError("no default for " ++ @typeName(T)),
            };
        }

        /// Pull the next page; if it's a dictionary page, cache it and
        /// loop to the next page. Returns true iff a data-page decoder
        /// was set up for use; false if the chunk is exhausted.
        pub fn advancePage(self: *Self) Error!bool {
            try self.holdScratch();
            if (self.selection != null) {
                if (try self.passPageWithin(std.math.maxInt(usize))) |rows| {
                    // Keep the slice aligned. Rows nobody uses read as NULL or the required type's default.
                    self.current_page_num_values = rows;
                    self.active = .skipped;
                    if (self.levels.max_def > 0) {
                        const levels = try self.levelBuffer(.def, rows);
                        @memset(levels, 0);
                        self.current_def_levels = levels;
                    }
                    return true;
                }
            }
            if (self.dictionary_at) |at| {
                const here = .{ self.pages.pos, self.pages.ordinal };
                self.pages.pos = at.pos;
                self.pages.ordinal = at.ordinal;
                // It did come before every data page.
                self.data_page_seen = false;
                try self.installDictionary((try self.pages.next()).?);
                self.data_page_seen = true;
                self.pages.pos, self.pages.ordinal = here;
                self.dictionary_at = null;
            }
            while (true) {
                const pg = (try self.pages.next()) orelse return false;
                switch (pg.header.type) {
                    .DICTIONARY_PAGE => {
                        try self.installDictionary(pg);
                        // Loop to the next page (likely the data page).
                    },
                    .DATA_PAGE => {
                        try self.installDataPageDecoder(pg);
                        return true;
                    },
                    .DATA_PAGE_V2 => {
                        try self.installDataPageV2Decoder(pg);
                        return true;
                    },
                    .INDEX_PAGE => continue, // skip; not used by decode
                }
            }
        }

        /// Page-lifetime level buffer: `decodePageSlice` copies levels out before the next page is installed.
        fn levelBuffer(self: *Self, comptime which: enum { def, rep }, n: usize) Error![]u32 {
            const s = self.scratch orelse return self.arena.alloc(u32, n);
            return s.ensure(u32, @alignOf(u32), if (which == .def) &s.def_levels else &s.rep_levels, n);
        }

        /// Page-lifetime validity words, in the def-level buffer a bitmap page has no other use for. That buffer is
        /// u32-aligned, so a spare u32 lets the words start on 8 bytes.
        fn bitsBuffer(self: *Self, words: usize) Error![]u64 {
            if (self.scratch == null) return self.arena.alloc(u64, words);
            const raw = try self.levelBuffer(.def, 2 * words + 1);
            const at = std.mem.alignForward(usize, @intFromPtr(raw.ptr), @alignOf(u64));
            return @as([*]u64, @ptrFromInt(at))[0..words];
        }

        /// Chunk-lifetime dictionary buffer. Scratch only for fixed-width T, whose decoded values are copies;
        /// byte-array dictionary entries are handed out as-is and must live in the arena.
        fn dictBuffer(self: *Self, n: usize) Error![]T {
            switch (T) {
                i32, i64, f32, f64 => if (self.scratch) |s| {
                    const bytes = try s.ensure(u8, DecodeScratch.dict_align, &s.dict, n * @sizeOf(T));
                    return @as([*]T, @ptrCast(bytes.ptr))[0..n];
                },
                else => {},
            }
            return (self.dictionary_arena orelse self.arena).alloc(T, n);
        }

        fn installDictionary(self: *Self, pg: page_mod.Page) Error!void {
            if (self.dictionary != null or self.data_page_seen) return error.UnexpectedDictionaryPage;
            const dh = pg.header.dictionary_page_header orelse return error.UnexpectedPage;
            if (dh.encoding != .PLAIN and dh.encoding != .PLAIN_DICTIONARY) return error.UnsupportedEncoding;
            const num: usize = @intCast(dh.num_values);
            // BOOLEAN never gets dictionary encoding in practice — the
            // type's tiny cardinality makes it pointless. Reject early.
            if (T == bool) return error.UnsupportedEncoding;
            // Dictionary entries are PLAIN, so each takes at least its fixed width (a BYTE_ARRAY its 4-byte length).
            // Checked before the count sizes an allocation.
            const min_entry: usize = switch (T) {
                i32, f32 => 4,
                i64, f64 => 8,
                []const u8 => if (self.type_length > 0) self.type_length else 4,
                else => unreachable,
            };
            if (num > pg.bytes.len / min_entry) return error.DictionaryLargerThanPage;
            const buf = try self.dictBuffer(num);
            switch (T) {
                i32, i64, f32, f64 => {
                    var d = plain.Decoder(T).init(pg.bytes);
                    const n = d.decode(buf) catch return error.UnexpectedPage;
                    if (n != num) return error.UnexpectedPage;
                    if (T == i32) try self.checkIntRange(buf);
                },
                []const u8 => {
                    if (self.type_length > 0) {
                        var d = plain.FixedLenByteArrayDecoder.init(pg.bytes, self.type_length);
                        const n = d.decode(buf) catch return error.UnexpectedPage;
                        if (n != num) return error.UnexpectedPage;
                        self.dictionary_raw = pg.bytes[0 .. num * self.type_length];
                    } else {
                        var d = plain.ByteArrayDecoder.init(pg.bytes);
                        const n = d.decode(buf) catch return error.UnexpectedPage;
                        if (n != num) return error.UnexpectedPage;
                    }
                },
                else => unreachable,
            }
            self.dictionary = buf;
        }

        fn installDataPageDecoder(self: *Self, pg: page_mod.Page) Error!void {
            self.data_page_seen = true;
            const dph = pg.header.data_page_header orelse return error.UnexpectedPage;
            try page_mod.checkV1LevelEncodings(dph, self.levels);

            const num_values: usize = @intCast(dph.num_values);
            try self.beginPage(num_values);

            // V1 data-page payload layout:
            //   [u32 LE: rep_levels_byte_length][rep level bytes]   (if max_rep > 0)
            //   [u32 LE: def_levels_byte_length][def level bytes]   (if max_def > 0)
            //   [encoded values]
            var values_bytes = pg.bytes;
            if (self.levels.max_rep > 0) {
                if (values_bytes.len < 4) return error.UnexpectedPage;
                const rep_len: usize = std.mem.readInt(u32, values_bytes[0..4], .little);
                if (rep_len > values_bytes.len - 4) return error.UnexpectedPage;

                try self.installRepLevels(values_bytes[4 .. 4 + rep_len], num_values);
                values_bytes = values_bytes[4 + rep_len ..];
            }
            if (self.levels.max_def > 0) {
                if (values_bytes.len < 4) return error.UnexpectedPage;
                const def_len: usize = std.mem.readInt(u32, values_bytes[0..4], .little);
                if (def_len > values_bytes.len - 4) return error.UnexpectedPage;

                try self.installDefLevels(values_bytes[4 .. 4 + def_len], num_values);
                values_bytes = values_bytes[4 + def_len ..];
            }

            try self.installValues(dph.encoding, values_bytes, num_values);
        }

        /// V2 data page installer. Two structural differences from V1:
        ///   - Level lengths come from the V2 thrift header, not from
        ///     `<u32 LE>` prefixes inside the page bytes.
        ///   - Levels are RLE-encoded but stored raw (no hybrid varint
        ///     header byte; the page bytes ARE the rle stream).
        ///   - The page reader has already merged rep + def + values
        ///     into `pg.bytes` with values decompressed (see page.zig
        ///     V2 path), so this installer can slice straight by the
        ///     header lengths.
        fn installDataPageV2Decoder(self: *Self, pg: page_mod.Page) Error!void {
            self.data_page_seen = true;
            const dph = pg.header.data_page_header_v2 orelse return error.UnexpectedPage;

            const num_values: usize = @intCast(dph.num_values);
            try self.beginPage(num_values);
            if (dph.num_rows < 0) return error.UnexpectedPage;
            self.current_page_v2_rows = @intCast(dph.num_rows);

            const rep_len: usize = @intCast(dph.repetition_levels_byte_length);
            const def_len: usize = @intCast(dph.definition_levels_byte_length);
            if (rep_len + def_len > pg.bytes.len) return error.UnexpectedPage;

            var cursor: usize = 0;
            if (self.levels.max_rep > 0) {
                if (rep_len == 0) return error.UnexpectedPage;
                try self.installRepLevels(pg.bytes[cursor..][0..rep_len], num_values);
                cursor += rep_len;
            } else if (rep_len != 0) {
                // Source claims rep levels but schema says max_rep == 0.
                // Skip and hope; downstream level-aware decode won't ask for them.
                cursor += rep_len;
            }

            if (self.levels.max_def > 0) {
                if (def_len == 0) return error.UnexpectedPage;
                // V2 headers also carry `num_nulls`, which would answer the all-present check without reading a
                // byte — but that is the writer's claim, in the same class as the statistics this engine makes you
                // opt into with --trust-stats. The run check reads the levels themselves, so a writer that lies
                // cannot turn it into an incorrect answer.
                try self.installDefLevels(pg.bytes[cursor..][0..def_len], num_values);
                cursor += def_len;
            } else if (def_len != 0) {
                cursor += def_len;
            }
            // V2 with nullable cols: the values hold only the non-null entries, which bounds a PLAIN BOOLEAN stream.
            // Counted from the levels, not the header's `num_nulls`, which writers have miscounted: a lying count is
            // ignored, as other readers ignore it, and a corrupt level run is caught by the run check
            // (`hybrid_rle.decodeLevels`). The other decoders are streams that consume only what's asked for.
            try self.installValues(dph.encoding, pg.bytes[cursor..], num_values - self.pageNulls());
        }

        /// Page state shared by both data-page versions, set before either parses its levels.
        fn beginPage(self: *Self, num_values: usize) Error!void {
            try self.chargePage(num_values);
            self.pending_expansion = 0;
            self.current_def_levels = null;
            self.current_def_stream = null;
            self.current_def_bits = null;
            self.current_def_nulls = 0;
            self.current_rep_levels = null;
            self.current_rep_bytes = &.{};
            self.current_page_v2_rows = null;
            self.current_def_all_present = false;
            self.current_def_pos = 0;
            self.current_page_num_values = num_values;
        }

        /// Whether a delta byte-array page's values fit the column: a FIXED_LEN_BYTE_ARRAY value is `type_length`
        /// bytes however it is encoded, and these encodings carry a length per value (`prefixes` empty for
        /// DELTA_LENGTH_BYTE_ARRAY). Every consumer of the column trusts the width.
        fn fixedLengths(self: *const Self, prefixes: []const i32, lengths: []const i32) bool {
            if (self.type_length == 0) return true;
            const width: i64 = @intCast(self.type_length);
            for (lengths, 0..) |l, i| {
                const p: i64 = if (prefixes.len == 0) 0 else prefixes[i];
                if (p + l != width) return false;
            }
            return true;
        }

        /// The installed page's levels below max_def.
        fn pageNulls(self: *const Self) usize {
            if (self.current_def_stream != null or self.current_def_bits != null) return self.current_def_nulls;
            const levels = self.current_def_levels orelse return 0;
            const max_def: u32 = @intCast(self.levels.max_def);
            const L = 16;
            const V = @Vector(L, u32);
            const top: V = @splat(max_def);
            var n: usize = 0;
            var i: usize = 0;
            while (i + L <= levels.len) : (i += L) n += std.simd.countTrues(@as(V, levels[i..][0..L].*) < top);
            for (levels[i..]) |d| n += @intFromBool(d < max_def);
            return n;
        }

        fn installRepLevels(self: *Self, rep_bytes: []const u8, num_values: usize) Error!void {
            if (self.options.list_runs) {
                self.current_rep_bytes = rep_bytes;
                return;
            }
            const buf = try self.levelBuffer(.rep, num_values);
            try levelsInto(rep_bytes, self.levels.max_rep, buf);
            self.current_rep_levels = buf;
        }

        fn hasDefLevels(self: *const Self) bool {
            return self.current_def_levels != null or self.current_def_stream != null or self.current_def_bits != null;
        }

        pub fn readDefLevels(self: *Self, out: []u32) Error!void {
            if (self.current_def_bits) |bits| {
                hybrid_rle.bitsToLevels(out, bits, self.current_def_pos);
            } else if (self.current_def_stream) |*stream| {
                const got = stream.decode(out) catch return error.UnexpectedPage;
                if (got != out.len) return error.DefLevelsMismatch;
            } else {
                @memcpy(out, self.current_def_levels.?[self.current_def_pos..][0..out.len]);
            }
        }

        fn countDefPresent(self: *Self, n: usize) Error!usize {
            const max_def: u32 = @intCast(self.levels.max_def);
            if (self.current_def_bits) |bits| return hybrid_rle.countBits(bits, self.current_def_pos, n);
            if (self.current_def_stream) |*stream| {
                return stream.countPresentLevels(max_def, n) catch |err| return levelError(err);
            }
            var count: usize = 0;
            for (self.current_def_levels.?[self.current_def_pos..][0..n]) |v| count += @intFromBool(v == max_def);
            return count;
        }

        fn installDefLevels(self: *Self, def_bytes: []const u8, num_values: usize) Error!void {
            const bit_width = bitWidthFor(@intCast(self.levels.max_def));
            if (self.canSkipDefLevels(def_bytes, bit_width, num_values)) {
                self.current_def_all_present = true;
                return;
            }
            if (self.levels.max_def == 1 and self.levels.max_rep == 0 and self.options.level_runs == null) {
                const bits = try self.bitsBuffer(hybrid_rle.bitmapWords(num_values));
                const present = hybrid_rle.defToBitmap(def_bytes, num_values, bits) catch |err| return levelError(err);
                self.current_def_nulls = num_values - present;
                if (present == num_values and self.options.fast_levels) {
                    self.current_def_all_present = true;
                } else {
                    self.current_def_bits = bits;
                }
                return;
            }
            if (self.options.list_runs or (self.options.fast_levels and self.levels.max_rep == 0 and
                (self.options.level_runs orelse
                    hybrid_rle.HybridRleDecoder.preferLevelRuns(def_bytes, bit_width, num_values))))
            {
                const stream = hybrid_rle.HybridRleDecoder.init(def_bytes, bit_width);
                var validation = stream;
                const present = validation.countPresentLevels(@intCast(self.levels.max_def), num_values) catch |err|
                    return levelError(err);
                self.current_def_nulls = num_values - present;
                if (present == num_values) {
                    self.current_def_all_present = true;
                } else {
                    self.current_def_stream = stream;
                }
                return;
            }
            const buf = try self.levelBuffer(.def, num_values);
            try levelsInto(def_bytes, self.levels.max_def, buf);
            self.current_def_levels = buf;
        }

        /// Install the page's value decoder once the version-specific framing has been stripped. `present_count`
        /// is the number of values physically present: V1 pages count nulls in it, V2 pages don't. Only the bit-packed
        /// PLAIN BOOLEAN stream needs it, and ALP to check its own count; the delta byte-array decoders are sized by
        /// the page's level count.
        fn installValues(
            self: *Self,
            encoding: schema.Encoding,
            values_bytes: []const u8,
            present_count: usize,
        ) Error!void {
            self.active = .idle;
            const num_values = self.current_page_num_values;
            switch (encoding) {
                .PLAIN => self.installPlain(values_bytes, present_count),
                .PLAIN_DICTIONARY, .RLE_DICTIONARY => {
                    if (T == bool) return error.UnsupportedEncoding;
                    const dict = self.dictionary orelse return error.DictionaryMissing;
                    const d = rle_dict.Decoder(T).init(values_bytes, dict);
                    self.active = .{ .rle_dict = d catch return error.UnexpectedPage };
                },
                .DELTA_BINARY_PACKED => {
                    if (T != i32 and T != i64) return error.UnsupportedEncoding;
                    const d = dbp.Decoder(T).init(values_bytes);
                    self.active = .{ .delta_int = d catch return error.UnexpectedPage };
                },
                .DELTA_LENGTH_BYTE_ARRAY => {
                    if (T != []const u8) return error.UnsupportedEncoding;
                    const d = dba.DeltaLengthByteArrayDecoder.init(values_bytes, self.arena, num_values) catch |e|
                        return pageError(e);
                    if (!self.fixedLengths(&.{}, d.lengths)) return error.UnexpectedPage;
                    self.active = .{ .delta_len_ba = d };
                },
                .DELTA_BYTE_ARRAY => {
                    if (T != []const u8) return error.UnsupportedEncoding;
                    // Charged when its values are decoded (`chargeExpansion`), which levels alone never are.
                    const unbounded = std.math.maxInt(usize);
                    const d = dba.DeltaByteArrayDecoder.init(values_bytes, self.arena, num_values, unbounded) catch |e|
                        return pageError(e);
                    self.pending_expansion = d.expanded;
                    if (!self.fixedLengths(d.prefix_lengths, d.suffixes.lengths)) return error.UnexpectedPage;
                    self.active = .{ .delta_ba = d };
                },
                .RLE => try self.installRleBoolean(values_bytes),
                .BYTE_STREAM_SPLIT => try self.installByteStreamSplit(values_bytes),
                .ALP => {
                    if (T != f32 and T != f64) return error.UnsupportedEncoding;
                    const d = alp.Decoder(T).init(values_bytes, present_count);
                    self.active = .{ .alp = d catch |err| return switch (err) {
                        error.UnsupportedEncoding => error.UnsupportedEncoding,
                        else => error.UnexpectedPage,
                    } };
                },
                else => return error.UnsupportedEncoding,
            }
        }
    };
}

// ============================================================
// Tests
// ============================================================

const testing = std.testing;
const metadata = @import("metadata.zig");
const readFileSlice = @import("test_fixtures.zig").readFileSlice;
const thrift = @import("../thrift.zig");

test "ColumnChunkReader decodes BYTE_STREAM_SPLIT per tile, masked, skipped, and checked" {
    var arena_inst = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_inst.deinit();
    const a = arena_inst.allocator();

    const buildPage = struct {
        fn mk(
            alloc: std.mem.Allocator,
            dst: *std.ArrayList(u8),
            comptime T: type,
            width: usize,
            vals: []const []const u8,
            defs: ?[]const u32,
            max_def: u32,
        ) !void {
            var present: usize = 0;
            if (defs) |dl| {
                for (dl) |dv| present += @intFromBool(dv == max_def);
            } else present = vals.len;
            const enc = try alloc.alloc(u8, present * width);
            var p: usize = 0;
            for (vals, 0..) |raw, i| {
                if (defs) |dl| if (dl[i] != max_def) continue;
                for (0..width) |j| enc[j * present + p] = raw[j];
                p += 1;
            }
            var body: std.ArrayList(u8) = .empty;
            if (defs) |dl| {
                const bw: u8 = @intCast(32 - @clz(max_def));
                const def_enc = try hybrid_rle.encode(alloc, dl, bw);
                var len_le: [4]u8 = undefined;
                std.mem.writeInt(u32, &len_le, @intCast(def_enc.len), .little);
                try body.appendSlice(alloc, &len_le);
                try body.appendSlice(alloc, def_enc);
            }
            try body.appendSlice(alloc, enc);
            const hdr: schema.PageHeader = .{
                .type = .DATA_PAGE,
                .uncompressed_page_size = @intCast(body.items.len),
                .compressed_page_size = @intCast(body.items.len),
                .crc = null,
                .dictionary_page_header = null,
                .data_page_header_v2 = null,
                .data_page_header = .{
                    .num_values = @intCast(vals.len),
                    .encoding = .BYTE_STREAM_SPLIT,
                    .definition_level_encoding = .RLE,
                    .repetition_level_encoding = .RLE,
                },
            };
            var hdr_w: thrift.Writer = .init(alloc);
            try hdr.write(&hdr_w);
            try dst.appendSlice(alloc, hdr_w.bytes());
            try dst.appendSlice(alloc, body.items);
            _ = T;
        }
    }.mk;

    const total: usize = 150;
    const raw_i32 = try a.alloc([]const u8, total);
    const raw_i64 = try a.alloc([]const u8, total);
    const raw_f32 = try a.alloc([]const u8, total);
    const raw_f64 = try a.alloc([]const u8, total);
    const raw_flba5 = try a.alloc([]const u8, total);
    const defs1 = try a.alloc(u32, total);
    const defs2 = try a.alloc(u32, total);
    for (0..total) |i| {
        const b32 = try a.dupe(u8, &std.mem.toBytes(@as(i32, @intCast(i % 200))));
        const b64 = try a.dupe(u8, &std.mem.toBytes(@as(i64, @intCast(i)) * -10007));
        const bf32 = try a.dupe(u8, &std.mem.toBytes(@as(f32, @floatFromInt(i)) * 0.125));
        const bf64 = try a.dupe(u8, &std.mem.toBytes(@as(f64, @floatFromInt(i)) * -2.5));
        const bf5 = try a.alloc(u8, 5);
        for (bf5, 0..) |*x, j| x.* = @truncate(i *% 17 +% j *% 31 +% 9);
        raw_i32[i] = b32;
        raw_i64[i] = b64;
        raw_f32[i] = bf32;
        raw_f64[i] = bf64;
        raw_flba5[i] = bf5;
        defs1[i] = if (i % 7 == 0) 0 else 1;
        defs2[i] = if (i % 11 == 0) 0 else if (i % 5 == 0) 1 else 2;
    }

    var keep_sparse: [3]u64 = @splat(0);
    for ([_]usize{ 0, 5, 19, 63, 64, 127, 140 }) |idx| keep_sparse[idx / 64] |= @as(u64, 1) << @intCast(idx % 64);
    const keep_empty: [3]u64 = @splat(0);
    const keep_all: [3]u64 = @splat(~@as(u64, 0));

    // i32 with IntRange UINT_8, REQUIRED across two pages + sparse, empty, and full masks.
    var c_i32: std.ArrayList(u8) = .empty;
    try buildPage(a, &c_i32, i32, 4, raw_i32[0..73], null, 0);
    try buildPage(a, &c_i32, i32, 4, raw_i32[73..], null, 0);
    const uint8_range: IntRange = .{ .min = 0, .max = 255 };
    for ([_][]const u64{ &keep_sparse, &keep_empty, &keep_all }) |mask| {
        var r = ColumnChunkReader(i32).initWithOptions(
            c_i32.items,
            .UNCOMPRESSED,
            .{ .max_def = 0, .max_rep = 0 },
            a,
            .{ .int_range = uint8_range },
            null,
        );
        r.value_budget = total;
        r.selection = .{ .keep = mask, .len = total, .left = total };
        const out = try a.alloc(i32, total);
        try testing.expectEqual(total, try r.decode(out));
        for (out, 0..) |v, i| if ((mask[i / 64] >> @intCast(i % 64)) & 1 != 0) {
            try testing.expectEqual(@as(i32, @intCast(i % 200)), v);
        };
    }

    // f64 OPTIONAL (bitmap max_def=1) and f32 OPTIONAL (max_def=2) with sparse mask + truncated BSS error on kept=0.
    var c_f64: std.ArrayList(u8) = .empty;
    try buildPage(a, &c_f64, f64, 8, raw_f64[0..64], defs1[0..64], 1);
    try buildPage(a, &c_f64, f64, 8, raw_f64[64..], defs1[64..], 1);
    var rf64 = ColumnChunkReader(f64).initWithOptions(
        c_f64.items,
        .UNCOMPRESSED,
        .{ .max_def = 1, .max_rep = 0 },
        a,
        .{ .fast_levels = true },
        null,
    );
    rf64.value_budget = total;
    rf64.selection = .{ .keep = &keep_sparse, .len = total, .left = total };
    const out64 = try a.alloc(f64, total);
    const dl64 = try a.alloc(u32, total);
    try testing.expectEqual(total, try rf64.decodeWithLevels(out64, dl64));
    for (out64, dl64, 0..) |v, dv, i| {
        try testing.expectEqual(defs1[i], dv);
        if ((keep_sparse[i / 64] >> @intCast(i % 64)) & 1 != 0 and dv == 1) {
            try testing.expectEqual(@as(f64, @floatFromInt(i)) * -2.5, v);
        }
    }

    var c_f32: std.ArrayList(u8) = .empty;
    try buildPage(a, &c_f32, f32, 4, raw_f32[0..80], defs2[0..80], 2);
    try buildPage(a, &c_f32, f32, 4, raw_f32[80..], defs2[80..], 2);
    var rf32 = ColumnChunkReader(f32).initWithOptions(
        c_f32.items,
        .UNCOMPRESSED,
        .{ .max_def = 2, .max_rep = 0 },
        a,
        .{},
        null,
    );
    rf32.value_budget = total;
    rf32.selection = .{ .keep = &keep_sparse, .len = total, .left = total };
    const out32 = try a.alloc(f32, total);
    const dl32 = try a.alloc(u32, total);
    try testing.expectEqual(total, try rf32.decodeWithLevels(out32, dl32));
    for (out32, dl32, 0..) |v, dv, i| {
        try testing.expectEqual(defs2[i], dv);
        if ((keep_sparse[i / 64] >> @intCast(i % 64)) & 1 != 0 and dv == 2) {
            try testing.expectEqual(@as(f32, @floatFromInt(i)) * 0.125, v);
        }
    }

    // Truncated BSS page still returns UnexpectedPage even when kept == 0.
    var short_chunk: std.ArrayList(u8) = .empty;
    const short_hdr: schema.PageHeader = .{
        .type = .DATA_PAGE,
        .uncompressed_page_size = 64,
        .compressed_page_size = 64,
        .crc = null,
        .dictionary_page_header = null,
        .data_page_header_v2 = null,
        .data_page_header = .{
            .num_values = 16,
            .encoding = .BYTE_STREAM_SPLIT,
            .definition_level_encoding = .RLE,
            .repetition_level_encoding = .RLE,
        },
    };
    var short_hw: thrift.Writer = .init(a);
    try short_hdr.write(&short_hw);
    try short_chunk.appendSlice(a, short_hw.bytes());
    try short_chunk.appendNTimes(a, 0, 64);
    var rtrunc = ColumnChunkReader(f64).init(short_chunk.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, a);
    rtrunc.value_budget = 16;
    try testing.expect(try rtrunc.nextPage());
    rtrunc.selection = .{ .keep = &keep_empty, .len = 16, .left = 16 };
    try testing.expectError(error.UnexpectedPage, rtrunc.decode(out64[0..16]));

    // FLBA width 5 OPTIONAL (falls through to dense per-tile SIMD) + width 2 decodeRawBytes + passLeaves.
    var c_flba: std.ArrayList(u8) = .empty;
    try buildPage(a, &c_flba, []const u8, 5, raw_flba5, defs1, 1);
    var rflba = ColumnChunkReader([]const u8).initWithOptions(
        c_flba.items,
        .UNCOMPRESSED,
        .{ .max_def = 1, .max_rep = 0 },
        a,
        .{ .fast_levels = true },
        null,
    );
    rflba.type_length = 5;
    rflba.value_budget = total;
    rflba.selection = .{ .keep = &keep_sparse, .len = total, .left = total };
    const outs = try a.alloc([]const u8, total);
    const dls = try a.alloc(u32, total);
    try testing.expectEqual(total, try rflba.decodeWithLevels(outs, dls));
    for (outs, dls, 0..) |sl, dv, i| {
        try testing.expectEqual(defs1[i], dv);
        if (dv == 1) try testing.expectEqualSlices(u8, raw_flba5[i], sl);
    }

    // FLBA width 2 (FLOAT16 lists) via decodeRawBytes.
    const raw_f16 = try a.alloc([]const u8, 12);
    for (raw_f16, 0..) |*slot, i| slot.* = try a.dupe(u8, &std.mem.toBytes(@as(u16, @intCast(0x3c00 + i * 7))));
    var c_f16: std.ArrayList(u8) = .empty;
    try buildPage(a, &c_f16, []const u8, 2, raw_f16, null, 0);
    var rf16 = ColumnChunkReader([]const u8).init(c_f16.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, a);
    rf16.type_length = 2;
    rf16.value_budget = 12;
    try testing.expect(try rf16.nextPage());
    try rf16.decodeRawBytes(null, 4);
    const dst_f16 = try a.alloc(u8, 5 * 2);
    try rf16.decodeRawBytes(dst_f16, 5);
    for (0..5) |i| try testing.expectEqualSlices(u8, raw_f16[4 + i], dst_f16[i * 2 ..][0..2]);

    var c_i64: std.ArrayList(u8) = .empty;
    try buildPage(a, &c_i64, i64, 8, raw_i64, null, 0);
    var ri64 = ColumnChunkReader(i64).init(c_i64.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, a);
    ri64.value_budget = total;
    try testing.expect(try ri64.nextPage());
    try testing.expect(try ri64.passLeaves(40));
    const one64 = try a.alloc(i64, 1);
    try testing.expectEqual(@as(usize, 1), try ri64.decode(one64));
    try testing.expectEqual(@as(i64, 40) * -10007, one64[0]);

    var c_raw: std.ArrayList(u8) = .empty;
    try buildPage(a, &c_raw, f64, 8, raw_f64[0..12], null, 0);
    var rraw = ColumnChunkReader(f64).init(c_raw.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, a);
    rraw.value_budget = 12;
    try testing.expect(try rraw.nextPage());
    try rraw.decodeRawBytes(null, 5);
    const dst_raw = try a.alloc(u8, 3 * 8);
    try rraw.decodeRawBytes(dst_raw, 3);
    for (0..3) |i| try testing.expectEqualSlices(u8, raw_f64[5 + i], dst_raw[i * 8 ..][0..8]);
}

test "decodeRawBytes skips unwanted rle_dict codes including out-of-range ones and still rejects wanted ones" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // bit_width = 3 with 4 entries (0..3) so code 5 is representable and out of range.
    const makeChunk = struct {
        fn build(al: std.mem.Allocator, dict_bytes: []const u8, body: []const u8, n: i32) ![]u8 {
            var out: std.ArrayList(u8) = .empty;
            const dh: schema.PageHeader = .{
                .type = .DICTIONARY_PAGE,
                .uncompressed_page_size = @intCast(dict_bytes.len),
                .compressed_page_size = @intCast(dict_bytes.len),
                .crc = null,
                .data_page_header = null,
                .data_page_header_v2 = null,
                .dictionary_page_header = .{ .num_values = 4, .encoding = .PLAIN, .is_sorted = null },
            };
            var w1 = thrift.Writer.init(al);
            try dh.write(&w1);
            try out.appendSlice(al, w1.bytes());
            try out.appendSlice(al, dict_bytes);
            const ph: schema.PageHeader = .{
                .type = .DATA_PAGE,
                .uncompressed_page_size = @intCast(body.len),
                .compressed_page_size = @intCast(body.len),
                .crc = null,
                .dictionary_page_header = null,
                .data_page_header_v2 = null,
                .data_page_header = .{
                    .num_values = n,
                    .encoding = .RLE_DICTIONARY,
                    .definition_level_encoding = .RLE,
                    .repetition_level_encoding = .RLE,
                },
            };
            var w2 = thrift.Writer.init(al);
            try ph.write(&w2);
            try out.appendSlice(al, w2.bytes());
            try out.appendSlice(al, body);
            return out.items;
        }
    }.build;
    const seq = [_]u24{ 0, 5, 2, 1, 3, 5, 0, 2 };
    var packed_val: u24 = 0;
    for (seq, 0..) |v, i| packed_val |= v << @intCast(i * 3);
    const body = [_]u8{
        3,
        0x03,
        @truncate(packed_val),
        @truncate(packed_val >> 8),
        @truncate(packed_val >> 16),
        0x08,
        5,
        0x08,
        2,
    };
    inline for (.{
        .{ .T = []const u8, .W = @as(usize, 2) },
        .{ .T = f32, .W = @as(usize, 4) },
        .{ .T = f64, .W = @as(usize, 8) },
    }) |case| {
        const W = case.W;
        const dict_raw = try a.alloc(u8, 4 * W);
        for (0..4) |k| {
            const val: u64 = 0x3c00 + k * 17;
            @memcpy(dict_raw[k * W ..][0..W], std.mem.asBytes(&val)[0..W]);
        }
        const chunk = try makeChunk(a, dict_raw, &body, 16);
        var r = ColumnChunkReader(case.T).init(chunk, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, a);
        if (case.T == []const u8) r.type_length = W;
        r.value_budget = 16;
        try testing.expect(try r.nextPage());
        var got: [W]u8 = undefined;
        // Bit-packed group: skip 0,5 (out-of-range), read 2,1,3, skip 5 (out-of-range), read 0,2.
        try r.decodeRawBytes(null, 2);
        for ([_]usize{ 2, 1, 3 }) |e| {
            try r.decodeRawBytes(&got, 1);
            try testing.expectEqualSlices(u8, dict_raw[e * W ..][0..W], &got);
        }
        try r.decodeRawBytes(null, 1);
        for ([_]usize{ 0, 2 }) |e| {
            try r.decodeRawBytes(&got, 1);
            try testing.expectEqualSlices(u8, dict_raw[e * W ..][0..W], &got);
        }
        // RLE runs: skip four 5s (out-of-range), read four 2s.
        try r.decodeRawBytes(null, 4);
        var rle_got: [4 * W]u8 = undefined;
        try r.decodeRawBytes(&rle_got, 4);
        for (0..4) |i| try testing.expectEqualSlices(u8, dict_raw[2 * W ..][0..W], rle_got[i * W ..][0..W]);
        // Wanted out-of-range code is still rejected.
        var bad = ColumnChunkReader(case.T).init(chunk, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, a);
        if (case.T == []const u8) bad.type_length = W;
        bad.value_budget = 16;
        try testing.expect(try bad.nextPage());
        try bad.decodeRawBytes(null, 1);
        try testing.expectError(error.UnexpectedPage, bad.decodeRawBytes(&got, 1));
    }
}

test "chunk-start seek installs a dictionary only when one actually leads the chunk" {
    // Installing a leading data page as a dictionary would silently corrupt every value, so assert on the reader's
    // dictionary state directly. Both parquet-testing shapes reach the omitted-offset path: alltypes_plain bool_col
    // leads with a DATA_PAGE, alltypes_tiny_pages string_col with a DICTIONARY_PAGE.
    const Case = struct {
        path: []const u8,
        column: []const u8,
        expect_dictionary: bool,
    };
    const cases = [_]Case{
        .{ .path = "data/parquet-testing/data/alltypes_plain.parquet", .column = "bool_col", .expect_dictionary = false },
        .{ .path = "data/parquet-testing/data/alltypes_tiny_pages.parquet", .column = "string_col", .expect_dictionary = true },
    };

    for (cases) |case| {
        const file_bytes = readFileSlice(case.path, testing.allocator) catch |err| {
            if (err == error.FileNotFound) {
                std.debug.print("skipping: {s} not present\n", .{case.path});
                return error.SkipZigTest;
            }
            return err;
        };
        defer testing.allocator.free(file_bytes);

        var meta = try metadata.open(testing.allocator, file_bytes);
        defer meta.deinit(testing.allocator);

        const col_idx = try metadata.resolveColumn(&meta, case.column);
        const col = meta.row_groups.items[0].columns.items[col_idx].meta_data.?;

        // Fail loudly if a parquet-testing bump adds the offset, rather than quietly stop covering the
        // omitted-offset shape.
        try testing.expect(col.dictionary_page_offset == null);

        const chunk_start: i64 = col.data_page_offset;
        const chunk = file_bytes[@intCast(chunk_start)..][0..@intCast(col.total_compressed_size)];

        var arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena.deinit();

        const levels = meta.storedLevels(.of(try metadata.resolveColumn(&meta, case.column))).?;

        if (case.expect_dictionary) {
            var reader = ColumnChunkReader([]const u8).init(chunk, col.codec, levels, arena.allocator());
            try testing.expect(try reader.takeDictionary() != null);
            try testing.expect(reader.dictionary != null);
        } else {
            var reader = ColumnChunkReader(bool).init(chunk, col.codec, levels, arena.allocator());
            try testing.expect(try reader.takeDictionary() == null);
            // The leading page was data, so nothing may have been
            // installed as a dictionary.
            try testing.expect(reader.dictionary == null);
        }
    }
}

/// One uncompressed PLAIN FIXED_LEN_BYTE_ARRAY data page (V1 or V2) holding `values`; a null entry is a null slot.
/// With `nullable`, def levels are one bit-packed run at bit width 1 (RLE/bit-packed hybrid), which both page
/// versions share; V1 prefixes them with their u32 length, V2 reports the length in the header.
fn flbaPageForTest(
    arena: std.mem.Allocator,
    v2: bool,
    width: usize,
    nullable: bool,
    values: []const ?[]const u8,
) ![]u8 {
    std.debug.assert(values.len <= 8); // a single bit-packed group of def levels
    var levels_buf: [2]u8 = undefined;
    var levels_bytes: []const u8 = &.{};
    var num_nulls: i32 = 0;
    if (nullable) {
        var bits: u8 = 0;
        for (values, 0..) |v, i| {
            if (v != null) bits |= @as(u8, 1) << @intCast(i) else num_nulls += 1;
        }
        levels_buf = .{ (1 << 1) | 1, bits }; // one bit-packed group of 8, then the bits LSB-first
        levels_bytes = &levels_buf;
    }

    var body: std.ArrayList(u8) = .empty;
    if (nullable and !v2) {
        var len: [4]u8 = undefined;
        std.mem.writeInt(u32, &len, @intCast(levels_bytes.len), .little);
        try body.appendSlice(arena, &len);
    }
    try body.appendSlice(arena, levels_bytes);
    for (values) |v| if (v) |bytes| {
        std.debug.assert(bytes.len == width);
        try body.appendSlice(arena, bytes);
    };

    const n: i32 = @intCast(values.len);
    const header = schema.PageHeader{
        .type = if (v2) .DATA_PAGE_V2 else .DATA_PAGE,
        .uncompressed_page_size = @intCast(body.items.len),
        .compressed_page_size = @intCast(body.items.len),
        .crc = null,
        .data_page_header = if (v2) null else .{
            .num_values = n,
            .encoding = .PLAIN,
            .definition_level_encoding = .RLE,
            .repetition_level_encoding = .RLE,
        },
        .dictionary_page_header = null,
        .data_page_header_v2 = if (!v2) null else .{
            .num_values = n,
            .num_nulls = num_nulls,
            .num_rows = n,
            .encoding = .PLAIN,
            .definition_levels_byte_length = @intCast(levels_bytes.len),
            .repetition_levels_byte_length = 0,
            .is_compressed = false,
        },
    };
    var w = thrift.Writer.init(arena);
    try header.write(&w);
    var chunk: std.ArrayList(u8) = .empty;
    try chunk.appendSlice(arena, w.bytes());
    try chunk.appendSlice(arena, body.items);
    return chunk.items;
}

/// Append one uncompressed page of `body` to `chunk`: a PLAIN dictionary page of `n` INT32 entries, or a V1 data page
/// of `n` RLE_DICTIONARY indices.
fn appendPageForTest(arena: std.mem.Allocator, chunk: *std.ArrayList(u8), dictionary: bool, n: i32, body: []const u8) !void {
    const header = schema.PageHeader{
        .type = if (dictionary) .DICTIONARY_PAGE else .DATA_PAGE,
        .uncompressed_page_size = @intCast(body.len),
        .compressed_page_size = @intCast(body.len),
        .crc = null,
        .data_page_header = if (dictionary) null else .{
            .num_values = n,
            .encoding = .RLE_DICTIONARY,
            .definition_level_encoding = .RLE,
            .repetition_level_encoding = .RLE,
        },
        .dictionary_page_header = if (!dictionary) null else .{ .num_values = n, .encoding = .PLAIN, .is_sorted = null },
        .data_page_header_v2 = null,
    };
    var w = thrift.Writer.init(arena);
    try header.write(&w);
    try chunk.appendSlice(arena, w.bytes());
    try chunk.appendSlice(arena, body);
}

test "a second dictionary page, after data or after the first, is a corrupt chunk" {
    var arena_inst = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_inst.deinit();
    const arena = arena_inst.allocator();
    const dict3 = std.mem.toBytes([3]i32{ 10, 20, 30 });
    const dict1 = std.mem.toBytes([1]i32{40});
    // Four indices at bit width 2: one RLE run of 4 x index 2 (the last entry of the first dictionary).
    const data = [_]u8{ 2, 4 << 1, 2 };
    const empty = [_]u8{};

    for ([_]bool{ false, true }) |back_to_back| for ([_]bool{ false, true }) |second_empty| {
        var chunk: std.ArrayList(u8) = .empty;
        try appendPageForTest(arena, &chunk, true, 3, &dict3);
        if (!back_to_back) try appendPageForTest(arena, &chunk, false, 4, &data);
        // The replacement is smaller, or holds no entry at all, so the first dictionary's codes overrun it.
        if (second_empty) try appendPageForTest(arena, &chunk, true, 0, &empty) else try appendPageForTest(arena, &chunk, true, 1, &dict1);
        try appendPageForTest(arena, &chunk, false, 4, &data);
        const n: usize = if (back_to_back) 4 else 8;

        var values_reader = ColumnChunkReader(i32).init(chunk.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, arena);
        var out: [8]i32 = undefined;
        try testing.expectError(error.UnexpectedDictionaryPage, values_reader.decode(out[0..n]));

        var hist_reader = ColumnChunkReader(i32).init(chunk.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, arena);
        try testing.expectError(error.UnexpectedDictionaryPage, hist_reader.readAllHistogram(n * 8, false, null));
    };
}

test "a decode error names its own page after pages passed by header or a covered dictionary" {
    var arena_inst = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_inst.deinit();
    const arena = arena_inst.allocator();
    const dict = std.mem.toBytes([3]i32{ 10, 20, 30 });
    // Four indices at bit width 2, one RLE run: of index 2, or of index 3, past the dictionary's end.
    const good = [_]u8{ 2, 4 << 1, 2 };
    const bad = [_]u8{ 2, 4 << 1, 3 };
    // Pages 0 (the dictionary) to 4; page 3 is damaged.
    var chunk: std.ArrayList(u8) = .empty;
    try appendPageForTest(arena, &chunk, true, 3, &dict);
    for ([_][]const u8{ &good, &good, &bad, &good }) |body| try appendPageForTest(arena, &chunk, false, 4, body);
    const flat: schema.Levels = .{ .max_def = 0, .max_rep = 0 };
    var out: [12]i32 = undefined;

    // Pages 1 and 2 passed by their headers, as a slice reader's skip passes them.
    var skipped = ColumnChunkReader(i32).init(chunk.items, .UNCOMPRESSED, flat, arena);
    try testing.expectEqual(@as(?usize, 4), try skipped.passPageWithin(8));
    try testing.expectEqual(@as(?usize, 4), try skipped.passPageWithin(4));
    if (skipped.decode(out[0..4])) |_| return error.TestUnexpectedResult else |_| {}
    try testing.expectEqual(@as(?u32, 3), page_mod.last_page);

    // Every page passed to check the dictionary covers them, then read from the dictionary again.
    var covered = ColumnChunkReader(i32).init(chunk.items, .UNCOMPRESSED, flat, arena);
    try testing.expect(try covered.coveredDictionary(null) != null);
    if (covered.decode(out[0..12])) |_| return error.TestUnexpectedResult else |_| {}
    try testing.expectEqual(@as(?u32, 3), page_mod.last_page);
}

test "a code past the dictionary's end is reported for a leaf that is read, not for one passed over in its page" {
    var arena_inst = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_inst.deinit();
    const arena = arena_inst.allocator();
    const dict = std.mem.toBytes([3]i32{ 10, 20, 30 });
    const flat: schema.Levels = .{ .max_def = 0, .max_rep = 0 };
    const Reader = ColumnChunkReader(i32);
    var out: [16]i32 = undefined;
    var codes: [16]u32 = undefined;

    // Sixteen indices at bit width 2 in two bit-packed groups, all of them 1 but one, which is 3.
    for (0..16) |bad| {
        const bits = 0x55555555 | @as(u32, 3) << @intCast(2 * bad);
        const body = [_]u8{ 2, 2 << 1 | 1 } ++ std.mem.toBytes(std.mem.nativeToLittle(u32, bits));
        var chunk: std.ArrayList(u8) = .empty;
        try appendPageForTest(arena, &chunk, true, 3, &dict);
        try appendPageForTest(arena, &chunk, false, 16, &body);
        // In two steps, so that the second begins within a group that the first has unpacked.
        for (0..17) |first| for (first..17) |from| for ([_]bool{ false, true }) |coded| {
            var r: Reader = .init(chunk.items, .UNCOMPRESSED, flat, arena);
            try testing.expect(try r.nextPage());
            try testing.expect(try r.passLeaves(first));
            try testing.expect(try r.passLeaves(from - first));
            const n = 16 - from;
            if (n == 0) continue;
            const got: anyerror!void = if (coded) blk: {
                break :blk if (r.readPageCodes(codes[0..n], null)) |yes| try testing.expect(yes) else |err| err;
            } else if (r.decode(out[0..n])) |some| try testing.expectEqual(n, some) else |err| err;
            if (bad >= from) {
                if (got) |_| return error.TestUnexpectedResult else |_| {}
            } else {
                try got;
                if (coded) for (codes[0..n]) |c| try testing.expectEqual(@as(u32, 1), c);
                if (!coded) for (out[0..n]) |v| try testing.expectEqual(@as(i32, 20), v);
            }
        };
    }

    // The second group lacks a byte: whoever goes into it is told, passing over it or reading it.
    const short = [_]u8{ 2, 2 << 1 | 1, 0x55, 0x55, 0x55 };
    var chunk: std.ArrayList(u8) = .empty;
    try appendPageForTest(arena, &chunk, true, 3, &dict);
    try appendPageForTest(arena, &chunk, false, 16, &short);
    for (0..17) |from| {
        var r: Reader = .init(chunk.items, .UNCOMPRESSED, flat, arena);
        try testing.expect(try r.nextPage());
        const passed = r.passLeaves(from);
        if (from == 16) {
            if (passed) |_| return error.TestUnexpectedResult else |_| {}
            continue;
        }
        _ = passed catch continue;
        if (r.decode(out[0 .. 16 - from])) |_| return error.TestUnexpectedResult else |_| {}
    }
}

/// Each present value's bits, after passing over `from` rows of the chunk; a NULL is null.
fn bitsForTest(
    comptime T: type,
    arena: std.mem.Allocator,
    file: []const u8,
    cm: schema.ColumnMetaData,
    from: usize,
) ![]?u64 {
    const chunk = file[@intCast(cm.data_page_offset)..][0..@intCast(cm.total_compressed_size)];
    const n = @as(usize, @intCast(cm.num_values)) - from;
    var r = ColumnChunkReader(T).init(chunk, cm.codec, .{ .max_def = 1, .max_rep = 0 }, arena);
    try testing.expect(try r.nextPage());
    var left = from;
    while (left > 0) {
        if (r.pageValuesLeft() == 0) try testing.expect(try r.nextPage());
        const some = @min(left, r.pageValuesLeft());
        try testing.expect(try r.passLeaves(some));
        left -= some;
    }
    const values = try arena.alloc(T, n);
    const defs = try arena.alloc(u32, n);
    try testing.expectEqual(n, try r.decodeWithLevels(values, defs));
    const out = try arena.alloc(?u64, n);
    for (out, values, defs) |*o, v, d| o.* = if (d == 0) null else @as(@Int(.unsigned, @bitSizeOf(T)), @bitCast(v));
    return out;
}

test "ALP: every column of parquet-testing's file has the bits of its PLAIN column, from any row on" {
    const file = try readFileSlice("ci/fixtures/parquet/alp_extended.zstd.parquet", testing.allocator);
    defer testing.allocator.free(file);
    var meta = try metadata.open(testing.allocator, file);
    defer meta.deinit(testing.allocator);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var compared: usize = 0;
    inline for (.{ f32, f64 }, .{ "float", "double" }) |T, name| for (meta.row_groups.items) |rg| {
        const plain_column = rg.columns.items[try metadata.resolveColumn(&meta, name ++ "_plain")].meta_data.?;
        inline for (.{ "32", "1024", "4096" }) |size| {
            const cm = rg.columns.items[try metadata.resolveColumn(&meta, name ++ "_alp_" ++ size)].meta_data.?;
            for ([_]usize{ 0, 1, 7, 8, 31, 1023, 1024 }) |from| {
                if (from >= cm.num_values) continue;
                _ = arena_state.reset(.retain_capacity);
                const want = try bitsForTest(T, arena, file, plain_column, from);
                try testing.expectEqualSlices(?u64, want, try bitsForTest(T, arena, file, cm, from));
                compared += want.len;
            }
        }
    };
    try testing.expect(compared > 6 * 9032);
}

test "PLAIN FIXED_LEN_BYTE_ARRAY decodes the same from V1 and V2 data pages" {
    // FLBA has no per-value length prefix. A V2 page routed through the length-prefixed BYTE_ARRAY decoder reads
    // the first value's bytes as a length: a short decode at best, silently wrong slices at worst. Covers the
    // float16 (2), UUID / fixed binary (16) and an odd width, each REQUIRED and OPTIONAL with real nulls.
    var arena_inst = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_inst.deinit();
    const arena = arena_inst.allocator();

    const Case = struct { width: usize, values: []const ?[]const u8 };
    const cases = [_]Case{
        .{ .width = 2, .values = &.{ "\x00\x3c", null, "\x00\xc0", "\x00\x38", null } },
        .{ .width = 16, .values = &.{ "0123456789abcdef", "\x10\x11\x12\x13\x14\x15\x16\x17\x18\x19\x1a\x1b\x1c\x1d\x1e\x1f", null, "\xff\xfe\xfd\xfc\xfb\xfa\xf9\xf8\xf7\xf6\xf5\xf4\xf3\xf2\xf1\xf0" } },
        .{ .width = 3, .values = &.{ null, "abc", "def", null, "ghi", "jkl" } },
    };

    for (cases) |case| for ([_]bool{ false, true }) |nullable| for ([_]bool{ false, true }) |v2| {
        var present: std.ArrayList(?[]const u8) = .empty;
        for (case.values) |v| if (nullable or v != null) try present.append(arena, v);
        const want = present.items;

        const chunk = try flbaPageForTest(arena, v2, case.width, nullable, want);
        const levels: schema.Levels = .{ .max_def = if (nullable) 1 else 0, .max_rep = 0 };
        var reader = ColumnChunkReader([]const u8).init(chunk, .UNCOMPRESSED, levels, arena);
        reader.type_length = case.width;

        const got = try arena.alloc([]const u8, want.len);
        const defs = try arena.alloc(u32, want.len);
        const n = if (nullable) try reader.decodeWithLevels(got, defs) else try reader.decode(got);
        try testing.expectEqual(want.len, n);
        for (want, got, 0..) |w, g, i| {
            if (w) |bytes| {
                try testing.expectEqualSlices(u8, bytes, g);
                if (nullable) try testing.expectEqual(@as(u32, 1), defs[i]);
            } else {
                try testing.expectEqual(@as(u32, 0), defs[i]);
                try testing.expectEqual(@as(usize, 0), g.len);
            }
        }
    };
}

test "a level-length prefix near 2^32 is a corrupt page, not an overflow" {
    var arena_inst = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_inst.deinit();
    const arena = arena_inst.allocator();
    const values = [_]?[]const u8{ "ab", null, "cd" };
    for ([_]u32{ 0xFFFF_FFFC, 0xFFFF_FFFF }) |claim| {
        const chunk = try flbaPageForTest(arena, false, 2, true, &values);
        // The V1 body starts with the def levels' u32 length (2), then their bytes (a bit-packed run header, 0x03).
        const at = std.mem.indexOf(u8, chunk, &.{ 2, 0, 0, 0, 3 }) orelse return error.TestUnexpectedResult;
        std.mem.writeInt(u32, chunk[at..][0..4], claim, .little);
        var reader = ColumnChunkReader([]const u8).init(chunk, .UNCOMPRESSED, .{ .max_def = 1, .max_rep = 0 }, arena);
        reader.type_length = 2;
        var got: [3][]const u8 = undefined;
        var defs: [3]u32 = undefined;
        try testing.expectError(error.UnexpectedPage, reader.decodeWithLevels(&got, &defs));
    }
}

test "a reader whose scratch another reader took over fails instead of decoding overwritten buffers" {
    // The scratch's level buffer is shared, so reader A resuming after B installed a page would read B's levels as
    // its own. Safe builds must catch the interleave at A's next entry; handing the scratch to a fresh reader after
    // one is abandoned mid-chunk is the normal sequential pattern and must keep working.
    if (!std.debug.runtime_safety) return error.SkipZigTest;
    var arena_inst = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_inst.deinit();
    const arena = arena_inst.allocator();
    var scratch = DecodeScratch.init(testing.allocator);
    defer scratch.deinit();

    const levels: schema.Levels = .{ .max_def = 1, .max_rep = 0 };
    const chunk_a = try flbaPageForTest(arena, false, 3, true, &.{ "aaa", null, "bbb", "ccc" });
    const chunk_b = try flbaPageForTest(arena, true, 3, true, &.{ null, null, "zzz", null });

    var values: [4][]const u8 = undefined;
    var defs: [4]u32 = undefined;

    var a = ColumnChunkReader([]const u8).initWithOptions(chunk_a, .UNCOMPRESSED, levels, arena, .{}, &scratch);
    a.type_length = 3;
    try testing.expectEqual(@as(usize, 2), try a.decodeWithLevels(values[0..2], defs[0..2]));

    var b = ColumnChunkReader([]const u8).initWithOptions(chunk_b, .UNCOMPRESSED, levels, arena, .{}, &scratch);
    b.type_length = 3;
    try testing.expectEqual(@as(usize, 4), try b.decodeWithLevels(&values, &defs));
    try testing.expectEqualSlices(u32, &.{ 0, 0, 1, 0 }, &defs);

    try testing.expectError(error.DecodeScratchInterleaved, a.decodeWithLevels(values[2..4], defs[2..4]));
    try testing.expectError(error.DecodeScratchInterleaved, a.advancePage());

    // B is abandoned here; a fresh reader takes the scratch and decodes A's chunk from the start.
    var c = ColumnChunkReader([]const u8).initWithOptions(chunk_a, .UNCOMPRESSED, levels, arena, .{}, &scratch);
    c.type_length = 3;
    try testing.expectEqual(@as(usize, 4), try c.decodeWithLevels(&values, &defs));
    try testing.expectEqualSlices(u32, &.{ 1, 0, 1, 1 }, &defs);
    try testing.expectEqualStrings("ccc", values[3]);
}

test "malformed-file fixtures decode or fail cleanly instead of trapping" {
    // Each used to reach a safety trap (undefined behaviour in ReleaseFast). See THIRD_PARTY_NOTICES.md for sources.
    var arena_inst = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_inst.deinit();
    const arena = arena_inst.allocator();

    { // A bit-packed level run near the end of a page, asked for in one call, overran the 1024-byte unpack pad.
        // pyarrow reads all 21186 values as 0.
        const bytes = try readFileSlice("ci/fixtures/parquet/ARROW-GH-43605.parquet", arena);
        var meta = try metadata.open(arena, bytes);
        const cm = meta.row_groups.items[0].columns.items[0].meta_data.?;
        const start: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
        const chunk = bytes[start..][0..@intCast(cm.total_compressed_size)];
        const got = try decodeChunkForTest(i32, arena, chunk, cm.codec, meta.storedLevels(cm.leaf).?, @intCast(cm.num_values), null);
        try testing.expectEqual(@as(usize, 21186), got.values.len);
        for (got.values, got.defs) |v, d| {
            try testing.expectEqual(@as(i32, 0), v);
            try testing.expectEqual(@as(u32, 1), d);
        }
    }
    { // A dictionary page header with a negative value count was cast straight to usize.
        const bytes = try readFileSlice("ci/fixtures/parquet/ARROW-RS-GH-6229-DICTHEADER.parquet", arena);
        var meta = try metadata.open(arena, bytes);
        const cm = meta.row_groups.items[0].columns.items[1].meta_data.?;
        const start: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
        const chunk = bytes[start..][0..@intCast(cm.total_compressed_size)];
        var reader = ColumnChunkReader([]const u8).init(chunk, cm.codec, meta.storedLevels(cm.leaf).?, arena);
        var values: [25][]const u8 = undefined;
        var defs: [25]u32 = undefined;
        try testing.expectError(error.BadPageCount, reader.decodeWithLevels(&values, &defs));
    }
}

test "a file whose schema root carries a physical type decodes its columns" {
    // segmentio/parquet-go types the root as well as giving it children; see tools/zpq-gen typed_root.
    var arena_inst = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_inst.deinit();
    const arena = arena_inst.allocator();

    const bytes = try readFileSlice("ci/fixtures/parquet/typed_root.parquet", arena);
    var meta = try metadata.open(arena, bytes);
    try testing.expect(meta.schema.items[0].type != null);
    const cols = meta.row_groups.items[0].columns.items;
    const want = [_][3]i64{ .{ 1000, 2000, 3000 }, .{ 1999, 2999, 3999 } };
    for (want, cols[0..2]) |w, col| {
        const cm = col.meta_data.?;
        const start: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
        const chunk = bytes[start..][0..@intCast(cm.total_compressed_size)];
        const got = try decodeChunkForTest(i64, arena, chunk, cm.codec, meta.storedLevels(cm.leaf).?, @intCast(cm.num_values), null);
        try testing.expectEqualSlices(i64, &w, got.values);
    }
}

fn DecodedChunkForTest(comptime T: type) type {
    return struct { values: []T, defs: []u32 };
}

/// Whole chunk through one reader: values plus def levels (empty when the column is REQUIRED).
fn decodeChunkForTest(
    comptime T: type,
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_values: usize,
    scratch: ?*DecodeScratch,
) !DecodedChunkForTest(T) {
    var reader = ColumnChunkReader(T).initWithOptions(chunk, codec, levels, arena, .{}, scratch);
    const values = try arena.alloc(T, num_values);
    const defs = try arena.alloc(u32, if (levels.max_def > 0) num_values else 0);
    var written: usize = 0;
    while (written < num_values) {
        const n = if (levels.max_def > 0)
            try reader.decodeWithLevels(values[written..], defs[written..])
        else
            try reader.decode(values[written..]);
        if (n == 0) break;
        written += n;
    }
    try testing.expectEqual(num_values, written);
    return .{ .values = values, .defs = defs };
}

test "scratch-backed decode matches arena decode across chunks sharing one scratch" {
    // One scratch serves every chunk of every file in turn, the way a scan worker reuses it, so a page, level or
    // dictionary buffer that leaks state from the previous chunk shows up as a value mismatch. tiny_pages covers
    // many pages plus dictionaries per chunk, datapage_v2 the V2 in-place decompress, nulls_snappy def levels.
    const paths = [_][]const u8{
        "data/parquet-testing/data/alltypes_tiny_pages.parquet",
        "data/parquet-testing/data/datapage_v2.snappy.parquet",
        "data/parquet-testing/data/alltypes_plain.snappy.parquet",
        "data/parquet-testing/data/nulls.snappy.parquet",
    };
    var scratch = DecodeScratch.init(testing.allocator);
    defer scratch.deinit();
    var checked: usize = 0;

    for (paths) |path| {
        const file_bytes = readFileSlice(path, testing.allocator) catch |err| {
            if (err == error.FileNotFound) {
                std.debug.print("skipping: {s} not present\n", .{path});
                return error.SkipZigTest;
            }
            return err;
        };
        defer testing.allocator.free(file_bytes);
        var meta = try metadata.open(testing.allocator, file_bytes);
        defer meta.deinit(testing.allocator);

        for (meta.row_groups.items) |rg| for (rg.columns.items) |cc| {
            const cm = cc.meta_data orelse continue;
            const levels = meta.storedLevels(cm.leaf).?;
            if (levels.max_rep > 0) continue;
            const start: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
            const chunk = file_bytes[start..][0..@intCast(cm.total_compressed_size)];
            const n: usize = @intCast(cm.num_values);

            var arena = std.heap.ArenaAllocator.init(testing.allocator);
            defer arena.deinit();
            const a = arena.allocator();
            switch (cm.type) {
                inline .INT32, .INT64, .FLOAT, .DOUBLE, .BOOLEAN, .BYTE_ARRAY => |pt| {
                    const T = switch (pt) {
                        .INT32 => i32,
                        .INT64 => i64,
                        .FLOAT => f32,
                        .DOUBLE => f64,
                        .BOOLEAN => bool,
                        .BYTE_ARRAY => []const u8,
                        else => unreachable,
                    };
                    const want = try decodeChunkForTest(T, a, chunk, cm.codec, levels, n, null);
                    const got = try decodeChunkForTest(T, a, chunk, cm.codec, levels, n, &scratch);
                    try testing.expectEqualSlices(u32, want.defs, got.defs);
                    if (T == []const u8) {
                        for (want.values, got.values) |w, g| try testing.expectEqualStrings(w, g);
                    } else {
                        try testing.expectEqualSlices(T, want.values, got.values);
                    }
                    checked += 1;
                },
                else => {},
            }
        };
    }
    try testing.expect(checked >= 20);
}

test "decode int8 column from the bench fixture" {
    const fixture_path = "data/benchmark_100mb.parquet";
    const file_bytes = readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) {
            std.debug.print("skipping: {s} not present\n", .{fixture_path});
            return error.SkipZigTest;
        }
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var meta = try metadata.open(testing.allocator, file_bytes);
    defer meta.deinit(testing.allocator);

    const rg0 = &meta.row_groups.items[0];
    // col[0] is "int8", logical INT32. Find by name to be robust.
    const col_idx = try metadata.resolveColumn(&meta, "int8");
    const col = rg0.columns.items[col_idx].meta_data.?;

    const chunk_start: usize = if (col.dictionary_page_offset) |dp|
        @intCast(dp)
    else
        @intCast(col.data_page_offset);
    const chunk_len: usize = @intCast(col.total_compressed_size);
    const chunk = file_bytes[chunk_start .. chunk_start + chunk_len];

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();

    const levels = meta.storedLevels(.of(try metadata.resolveColumn(&meta, "int8"))).?;
    var reader = ColumnChunkReader(i32).init(chunk, col.codec, levels, arena.allocator());

    // Decode all values from this row group's column chunk. Polars
    // writes every leaf as OPTIONAL even when there are no nulls, so
    // we go through decodeWithLevels and verify every def_level == 1.
    const expected: usize = @intCast(col.num_values);
    const out = try arena.allocator().alloc(i32, expected);
    const def_levels = try arena.allocator().alloc(u32, expected);

    const t0 = nowNs();
    var written: usize = 0;
    while (written < expected) {
        const n = try reader.decodeWithLevels(out[written..], def_levels[written..]);
        if (n == 0) break;
        written += n;
    }
    const elapsed_us = @divTrunc(nowNs() - t0, std.time.ns_per_us);
    for (def_levels) |d| try testing.expectEqual(@as(u32, 1), d);

    try testing.expectEqual(expected, written);

    // int8 column has values in [-128, 127] cast to i32.
    var min_v: i32 = std.math.maxInt(i32);
    var max_v: i32 = std.math.minInt(i32);
    var sum: i64 = 0;
    for (out) |v| {
        if (v < min_v) min_v = v;
        if (v > max_v) max_v = v;
        sum += v;
    }
    try testing.expect(min_v >= -128);
    try testing.expect(max_v <= 127);

    const mb_per_s: i64 = @intCast(@divTrunc(@as(i128, col.total_uncompressed_size) * 1_000_000, @max(elapsed_us, 1) * 1024 * 1024));
    std.debug.print(
        "[column] int8: {d} values decoded in {d} us; min={d} max={d} sum={d}; ~{d} MB/s (uncompressed)\n",
        .{ written, elapsed_us, min_v, max_v, sum, mb_per_s },
    );
}

test "decode bool column from the bench fixture" {
    const fixture_path = "data/benchmark_100mb.parquet";
    const file_bytes = readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var meta = try metadata.open(testing.allocator, file_bytes);
    defer meta.deinit(testing.allocator);

    const rg0 = &meta.row_groups.items[0];
    const col_idx = try metadata.resolveColumn(&meta, "bool");
    const col = rg0.columns.items[col_idx].meta_data.?;

    const chunk_start: usize = if (col.dictionary_page_offset) |dp| @intCast(dp) else @intCast(col.data_page_offset);
    const chunk_len: usize = @intCast(col.total_compressed_size);
    const chunk = file_bytes[chunk_start .. chunk_start + chunk_len];

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();

    const levels = meta.storedLevels(.of(try metadata.resolveColumn(&meta, "bool"))).?;
    var reader = ColumnChunkReader(bool).init(chunk, col.codec, levels, arena.allocator());

    const expected: usize = @intCast(col.num_values);
    const out = try arena.allocator().alloc(bool, expected);
    const def_levels = try arena.allocator().alloc(u32, expected);

    const t0 = nowNs();
    var written: usize = 0;
    while (written < expected) {
        const n = try reader.decodeWithLevels(out[written..], def_levels[written..]);
        if (n == 0) break;
        written += n;
    }
    const elapsed_us = @divTrunc(nowNs() - t0, std.time.ns_per_us);

    try testing.expectEqual(expected, written);
    for (def_levels) |d| try testing.expectEqual(@as(u32, 1), d);

    var trues: usize = 0;
    for (out) |b| {
        if (b) trues += 1;
    }
    std.debug.print(
        "[column] bool: {d} values decoded in {d} us; {d} true / {d} false\n",
        .{ written, elapsed_us, trues, written - trues },
    );
}

test "decode string_dict_low column from the bench fixture" {
    const fixture_path = "data/benchmark_100mb.parquet";
    const file_bytes = readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var meta = try metadata.open(testing.allocator, file_bytes);
    defer meta.deinit(testing.allocator);

    const rg0 = &meta.row_groups.items[0];
    const col_idx = try metadata.resolveColumn(&meta, "string_dict_low");
    const col = rg0.columns.items[col_idx].meta_data.?;

    const chunk_start: usize = if (col.dictionary_page_offset) |dp| @intCast(dp) else @intCast(col.data_page_offset);
    const chunk_len: usize = @intCast(col.total_compressed_size);
    const chunk = file_bytes[chunk_start .. chunk_start + chunk_len];

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();

    const levels = meta.storedLevels(.of(try metadata.resolveColumn(&meta, "string_dict_low"))).?;
    var reader = ColumnChunkReader([]const u8).init(chunk, col.codec, levels, arena.allocator());

    const expected: usize = @intCast(col.num_values);
    const out = try arena.allocator().alloc([]const u8, expected);
    const def_levels = try arena.allocator().alloc(u32, expected);

    const t0 = nowNs();
    var written: usize = 0;
    while (written < expected) {
        const n = try reader.decodeWithLevels(out[written..], def_levels[written..]);
        if (n == 0) break;
        written += n;
    }
    const elapsed_us = @divTrunc(nowNs() - t0, std.time.ns_per_us);

    try testing.expectEqual(expected, written);
    for (def_levels) |d| try testing.expectEqual(@as(u32, 1), d);
    // Spot-check first value is non-empty.
    try testing.expect(out[0].len > 0);

    std.debug.print(
        "[column] string_dict_low: {d} values decoded in {d} us; first=\"{s}\"\n",
        .{ written, elapsed_us, out[0] },
    );
}

test "decode int32_nullable column (with actual nulls) from the bench fixture" {
    // The bench fixture has a column with real nulls. A nullable
    // decoder must consume definition levels before reading PLAIN
    // values; otherwise it short-decodes or aliases null slots to
    // garbage. Verify nulls stay at
    // default (0) and decoded values at their real positions.
    const fixture_path = "data/benchmark_100mb.parquet";
    const file_bytes = readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var meta = try metadata.open(testing.allocator, file_bytes);
    defer meta.deinit(testing.allocator);

    const col_idx = try metadata.resolveColumn(&meta, "int32_nullable");
    const rg0 = &meta.row_groups.items[0];
    const col = rg0.columns.items[col_idx].meta_data.?;

    const chunk_start: usize = if (col.dictionary_page_offset) |dp| @intCast(dp) else @intCast(col.data_page_offset);
    const chunk_len: usize = @intCast(col.total_compressed_size);
    const chunk = file_bytes[chunk_start .. chunk_start + chunk_len];

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();

    const levels = meta.storedLevels(.of(try metadata.resolveColumn(&meta, "int32_nullable"))).?;
    try testing.expectEqual(@as(i32, 1), levels.max_def);

    var reader = ColumnChunkReader(i32).init(chunk, col.codec, levels, arena.allocator());

    const expected: usize = @intCast(col.num_values);
    const out = try arena.allocator().alloc(i32, expected);
    const def_levels = try arena.allocator().alloc(u32, expected);

    var written: usize = 0;
    while (written < expected) {
        const n = try reader.decodeWithLevels(out[written..], def_levels[written..]);
        if (n == 0) break;
        written += n;
    }
    try testing.expectEqual(expected, written);

    var nulls: usize = 0;
    var present: usize = 0;
    for (def_levels) |d| {
        if (d == 0) nulls += 1 else present += 1;
    }
    try testing.expectEqual(expected, nulls + present);
    try testing.expect(nulls > 0); // file is known to have actual nulls
    try testing.expect(present > 0);

    // Sanity: every null slot's value should be the default (0).
    // Every non-null slot's value should be in the int32 range
    // (always — int32 trivially. The relevant invariant is that we
    // didn't read uninitialized bytes — defaults are deterministic).
    var sum_present: i64 = 0;
    for (out, def_levels) |v, d| {
        if (d == 0) {
            try testing.expectEqual(@as(i32, 0), v);
        } else {
            sum_present += v;
        }
    }
    std.debug.print(
        "[column] int32_nullable: {d} values, {d} null, {d} present, sum_present={d}\n",
        .{ written, nulls, present, sum_present },
    );
}

test "decode string_nullable column (with actual nulls) from the bench fixture" {
    // Polars writes string_nullable as RLE_DICTIONARY-encoded with
    // real nulls. Exercises the dict-encoding null-spread path,
    // distinct from int32_nullable's PLAIN path.
    const fixture_path = "data/benchmark_100mb.parquet";
    const file_bytes = readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var meta = try metadata.open(testing.allocator, file_bytes);
    defer meta.deinit(testing.allocator);

    const col_idx = try metadata.resolveColumn(&meta, "string_nullable");
    const rg0 = &meta.row_groups.items[0];
    const col = rg0.columns.items[col_idx].meta_data.?;

    const chunk_start: usize = if (col.dictionary_page_offset) |dp| @intCast(dp) else @intCast(col.data_page_offset);
    const chunk_len: usize = @intCast(col.total_compressed_size);
    const chunk = file_bytes[chunk_start .. chunk_start + chunk_len];

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();

    const levels = meta.storedLevels(.of(try metadata.resolveColumn(&meta, "string_nullable"))).?;
    try testing.expectEqual(@as(i32, 1), levels.max_def);

    var reader = ColumnChunkReader([]const u8).init(chunk, col.codec, levels, arena.allocator());

    const expected: usize = @intCast(col.num_values);
    const out = try arena.allocator().alloc([]const u8, expected);
    const def_levels = try arena.allocator().alloc(u32, expected);

    var written: usize = 0;
    while (written < expected) {
        const n = try reader.decodeWithLevels(out[written..], def_levels[written..]);
        if (n == 0) break;
        written += n;
    }
    try testing.expectEqual(expected, written);

    var nulls: usize = 0;
    var present: usize = 0;
    for (def_levels) |d| {
        if (d == 0) nulls += 1 else present += 1;
    }
    try testing.expect(nulls > 0);
    try testing.expect(present > 0);

    // Each null slot should be the empty default; each non-null
    // should be a non-empty (or at least valid) string.
    for (out, def_levels) |s, d| {
        if (d == 0) {
            try testing.expectEqual(@as(usize, 0), s.len);
        }
    }
    std.debug.print(
        "[column] string_nullable: {d} values, {d} null, {d} present\n",
        .{ written, nulls, present },
    );
}

// ----- Legacy LZ4 (codec 5) corpus files -----

/// Open a parquet-testing fixture (bytes + footer), or skip the test when the corpus is absent.
fn openLz4Fixture(arena: std.mem.Allocator, path: []const u8) !struct { bytes: []const u8, meta: schema.FileMetaData } {
    const bytes = readFileSlice(path, arena) catch |err| {
        if (err == error.FileNotFound) {
            std.debug.print("skipping: {s} not present\n", .{path});
            return error.SkipZigTest;
        }
        return err;
    };
    return .{ .bytes = bytes, .meta = try metadata.open(arena, bytes) };
}

/// Decode column `col` of row group 0, asserting it really is stored with the deprecated LZ4 codec.
fn lz4FixtureChunk(
    comptime T: type,
    arena: std.mem.Allocator,
    f: anytype,
    col: usize,
) !DecodedChunkForTest(T) {
    const cm = f.meta.row_groups.items[0].columns.items[col].meta_data.?;
    try testing.expectEqual(schema.CompressionCodec.LZ4, cm.codec);
    const start: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
    const chunk = f.bytes[start..][0..@intCast(cm.total_compressed_size)];
    const levels = f.meta.storedLevels(cm.leaf).?;
    return decodeChunkForTest(T, arena, chunk, cm.codec, levels, @intCast(cm.num_values), null);
}

test "legacy LZ4 (codec 5) corpus files decode to pyarrow's values" {
    // parquet-mr's Hadoop framing and old parquet-cpp's bare block hold the same table; expected values are
    // pyarrow 25's reading of each file.
    const paths = [_][]const u8{
        "data/parquet-testing/data/hadoop_lz4_compressed.parquet",
        "data/parquet-testing/data/non_hadoop_lz4_compressed.parquet",
    };
    for (paths) |path| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const a = arena_state.allocator();
        const f = try openLz4Fixture(a, path);

        const c0 = try lz4FixtureChunk(i64, a, f, 0);
        try testing.expectEqualSlices(i64, &.{ 1593604800, 1593604800, 1593604801, 1593604801 }, c0.values);
        const c1 = try lz4FixtureChunk([]const u8, a, f, 1);
        for ([_][]const u8{ "abc", "def", "abc", "def" }, c1.values) |w, g| try testing.expectEqualStrings(w, g);
        const v11 = try lz4FixtureChunk(f64, a, f, 2);
        try testing.expectEqualSlices(f64, &.{ 42.0, 7.7, 42.125, 7.7 }, v11.values);
        try testing.expectEqualSlices(u32, &.{ 1, 1, 1, 1 }, v11.defs);
    }
}

test "legacy LZ4 (codec 5): a multi-chunk Hadoop page decodes to pyarrow's values" {
    // One 400000-byte page split into three Hadoop chunks.
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const f = try openLz4Fixture(a, "data/parquet-testing/data/hadoop_lz4_compressed_larger.parquet");
    const col = try lz4FixtureChunk([]const u8, a, f, 0);
    try testing.expectEqual(@as(usize, 10000), col.values.len);
    try testing.expectEqualStrings("c7ce6bef-d5b0-4863-b199-8ea8c7fb117b", col.values[0]);
    try testing.expectEqualStrings("e8fb9197-cb9f-4118-b67f-fbfa65f61843", col.values[1]);
    try testing.expectEqualStrings("85440778-460a-41ac-aa2e-ac3ee41696bf", col.values[9999]);
    // sha256 over every value, each followed by '\n', as pyarrow reads them.
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    for (col.values) |v| {
        h.update(v);
        h.update("\n");
    }
    var digest: [32]u8 = undefined;
    h.final(&digest);
    var want: [32]u8 = undefined;
    _ = try std.fmt.hexToBytes(&want, "b5e0165eb228bae9d5102e1fefa9d135f58f09b82c3bfe5afb7f7e196aca5c2a");
    try testing.expectEqualSlices(u8, &want, &digest);
}

// ----- File-read helper -----

/// Fuzz target: arbitrary bytes as a column chunk of a chosen type, codec and level shape, decoded as values, as a
/// code histogram or as codes; every outcome but an error is the reader's to answer for.
fn fuzzInflateLimit(input_len: usize) usize {
    return (input_len * 64) * 2 + (1 << 20);
}

fn fuzzChunk(_: void, smith: *std.testing.Smith) anyerror!void {
    const Kind = enum(u3) { i32, i64, f64, bytes, flba, boolean };
    const Mode = enum(u2) { values, histogram, codes };
    const kind = smith.value(Kind);
    const mode = smith.value(Mode);
    const codec: schema.CompressionCodec = switch (smith.value(u2)) {
        0 => .UNCOMPRESSED,
        1 => .SNAPPY,
        2 => .ZSTD,
        3 => .GZIP,
    };
    const levels: schema.Levels = .{ .max_def = smith.valueRangeAtMost(u8, 0, 2), .max_rep = 0 };
    const want: usize = smith.valueRangeAtMost(u16, 0, 512);
    var buf: [16 * 1024]u8 = undefined;
    const n = smith.slice(&buf);
    var arena_state = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    switch (kind) {
        inline else => |k| {
            const T = switch (k) {
                .i32 => i32,
                .i64 => i64,
                .f64 => f64,
                .bytes, .flba => []const u8,
                .boolean => bool,
            };
            // Bounded as production bounds a chunk (`chunkOptions`): what `inflateLimit` allows a footer claiming the
            // input inflates 64-fold. A page header's size claim alone otherwise sized an allocation, and fuzz
            // instances ran out of memory in the allocator instead of exercising decode.
            const limit = fuzzInflateLimit(n);
            const options: DecodeOptions = .{ .page_bytes_limit = limit, .expand_limit = limit };
            var reader = ColumnChunkReader(T).initWithOptions(buf[0..n], codec, levels, arena, options, null);
            if (k == .flba) reader.type_length = smith.valueRangeAtMost(u8, 1, 32);
            switch (mode) {
                .values => {
                    const out = try arena.alloc(T, want);
                    if (levels.max_def > 0) {
                        const defs = try arena.alloc(u32, want);
                        _ = reader.decodeWithLevels(out, defs) catch return;
                    } else _ = reader.decode(out) catch return;
                },
                .histogram => if (T != bool) {
                    _ = reader.readAllHistogram(want, smith.value(bool), null) catch return;
                },
                .codes => if (T != bool) {
                    _ = reader.readAllCodes(want) catch return;
                },
            }
        },
    }
}

test "regression: the fuzz target bounds a page's claimed size, as production does, before allocating it" {
    var arena_inst = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_inst.deinit();
    const arena = arena_inst.allocator();
    // A page whose header claims 2^31-1 inflated bytes behind a few bytes of body.
    const body = [_]u8{ 0xff, 0xff, 0xff, 0xff, 0x07, 0, 0, 0 };
    const header = schema.PageHeader{
        .type = .DATA_PAGE,
        .uncompressed_page_size = std.math.maxInt(i32),
        .compressed_page_size = body.len,
        .crc = null,
        .data_page_header = .{ .num_values = 4, .encoding = .PLAIN, .definition_level_encoding = .RLE, .repetition_level_encoding = .RLE },
        .dictionary_page_header = null,
        .data_page_header_v2 = null,
    };
    var w = thrift.Writer.init(arena);
    try header.write(&w);
    const chunk = try std.mem.concat(arena, u8, &.{ w.bytes(), &body });
    const limit = fuzzInflateLimit(chunk.len);
    for ([_]schema.CompressionCodec{ .SNAPPY, .ZSTD, .GZIP }) |codec| {
        var reader = ColumnChunkReader(i64).initWithOptions(chunk, codec, .{ .max_def = 0, .max_rep = 0 }, arena, .{ .page_bytes_limit = limit }, null);
        var out: [4]i64 = undefined;
        try testing.expectError(error.PageLargerThanChunk, reader.decode(&out));
    }
}

test "inflateLimit falls back only when a compressed chunk's uncompressed size does not exceed compressed" {
    const base: schema.ColumnMetaData = .{
        .type = .INT64,
        .encodings = .empty,
        .path_in_schema = .empty,
        .codec = .SNAPPY,
        .num_values = 100_000,
        .total_uncompressed_size = 800_000,
        .total_compressed_size = 50_000,
        .data_page_offset = 4,
        .index_page_offset = null,
        .dictionary_page_offset = null,
    };
    // Normal compressed chunk: unchanged (2 * uncompressed + 1 MiB).
    try testing.expectEqual(@as(usize, 800_000 * 2 + (1 << 20)), inflateLimit(base));

    // Uncompressed chunk stays on the original rule even when total_uncompressed_size <= total_compressed_size.
    var uncomp = base;
    uncomp.codec = .UNCOMPRESSED;
    uncomp.total_uncompressed_size = 50_000;
    try testing.expectEqual(@as(usize, 50_000 * 2 + (1 << 20)), inflateLimit(uncomp));

    // A negative total_compressed_size must not disable the bound when total_uncompressed_size is valid.
    var neg_comp = base;
    neg_comp.total_uncompressed_size = 50_000;
    neg_comp.total_compressed_size = -1;
    try testing.expectEqual(@as(usize, 50_000 * 2 + (1 << 20)), inflateLimit(neg_comp));

    // Compressed chunk with total_uncompressed_size == total_compressed_size (hyparquet <= 0.16.13) or smaller
    // (incompressible data) uses the finite fallback from compressed size and value count.
    var equal = base;
    equal.total_uncompressed_size = 50_000;
    try testing.expectEqual(@as(usize, @max(50_000 * 64, 100_000 * 32) + (1 << 20)), inflateLimit(equal));

    var incomp = base;
    incomp.total_uncompressed_size = 40_000;
    try testing.expectEqual(inflateLimit(equal), inflateLimit(incomp));

    // A page bomb whose footer sets total_uncompressed_size <= total_compressed_size is still refused.
    var bomb = base;
    bomb.codec = .ZSTD;
    bomb.num_values = 1;
    bomb.total_compressed_size = 32_810;
    bomb.total_uncompressed_size = 32_810;
    try testing.expect(inflateLimit(bomb) < (1 << 30));

    var arena_inst = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_inst.deinit();
    const arena = arena_inst.allocator();
    const body = [_]u8{ 0xff, 0xff, 0xff, 0xff, 0x07, 0, 0, 0 };
    const header = schema.PageHeader{
        .type = .DATA_PAGE,
        .uncompressed_page_size = 1 << 30,
        .compressed_page_size = body.len,
        .crc = null,
        .data_page_header = .{
            .num_values = 1,
            .encoding = .PLAIN,
            .definition_level_encoding = .RLE,
            .repetition_level_encoding = .RLE,
        },
        .dictionary_page_header = null,
        .data_page_header_v2 = null,
    };
    var w = thrift.Writer.init(arena);
    try header.write(&w);
    const chunk = try std.mem.concat(arena, u8, &.{ w.bytes(), &body });
    var reader = ColumnChunkReader(i32).initWithOptions(
        chunk,
        .ZSTD,
        .{ .max_def = 0, .max_rep = 0 },
        arena,
        .{ .page_bytes_limit = inflateLimit(bomb) },
        null,
    );
    var out: [1]i32 = undefined;
    try testing.expectError(error.PageLargerThanChunk, reader.decode(&out));
}

/// A V1 page of three DOUBLEs in ALP, one of them an exception.
fn alpPageForTest(arena: std.mem.Allocator) ![]u8 {
    const body = try alp.pageForTest(f64, arena, 3, &.{
        .{ .exponent = 2, .width = 7, .packed_values = &.{ 125, 0, 1 }, .positions = &.{1}, .exceptions = &.{0.1} },
    });
    const header = schema.PageHeader{
        .type = .DATA_PAGE,
        .uncompressed_page_size = @intCast(body.len),
        .compressed_page_size = @intCast(body.len),
        .crc = null,
        .data_page_header = .{
            .num_values = 3,
            .encoding = .ALP,
            .definition_level_encoding = .RLE,
            .repetition_level_encoding = .RLE,
        },
        .dictionary_page_header = null,
        .data_page_header_v2 = null,
    };
    var w = thrift.Writer.init(arena);
    try header.write(&w);
    return std.mem.concat(arena, u8, &.{ w.bytes(), body });
}

test "fuzz: column chunk bytes decode or fail with an error, never panic" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    // Seeds: a dictionary-encoded chunk and PLAIN fixed-width pages, V1 and V2, with and without nulls.
    var dict_chunk: std.ArrayList(u8) = .empty;
    try appendPageForTest(arena, &dict_chunk, true, 3, &std.mem.toBytes([3]i32{ 10, 20, 30 }));
    try appendPageForTest(arena, &dict_chunk, false, 4, &.{ 2, 4 << 1, 2 });
    const values = [_]?[]const u8{ "ab", null, "cd" };
    const seeds = [_][]const u8{
        dict_chunk.items,
        try flbaPageForTest(arena, false, 2, true, &values),
        try flbaPageForTest(arena, true, 2, true, &values),
        try flbaPageForTest(arena, false, 2, false, &.{ "ab", "cd" }),
        try alpPageForTest(arena),
    };
    try std.testing.fuzz({}, fuzzChunk, .{ .corpus = &seeds });
}

test "readAllHistogram notes each entry's first leaf over RLE and bit-packed runs, and declines nulls when it does" {
    var arena_inst = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_inst.deinit();
    const arena = arena_inst.allocator();
    const dict = std.mem.toBytes([6]i32{ 60, 10, 50, 20, 40, 30 });
    var prng = std.Random.DefaultPrng.init(0x4157);
    const r = prng.random();
    // Three pages: a long run of one entry, random codes (bit-packed), then a run of a late newcomer.
    var codes: [3][]u32 = undefined;
    for (&codes, [_]usize{ 700, 333, 90 }, 0..) |*page, n, pi| {
        page.* = try arena.alloc(u32, n);
        for (page.*) |*c| c.* = switch (pi) {
            0 => 2,
            1 => r.uintLessThan(u32, 4),
            else => 5,
        };
    }
    var chunk: std.ArrayList(u8) = .empty;
    try appendPageForTest(arena, &chunk, true, 6, &dict);
    for (codes) |page| {
        var body: std.ArrayList(u8) = .empty;
        try body.append(arena, 3);
        try body.appendSlice(arena, try hybrid_rle.encode(arena, page, 3));
        try appendPageForTest(arena, &chunk, false, @intCast(page.len), body.items);
    }
    const n_leaves = 700 + 333 + 90;
    var want_hist: [6]u64 = @splat(0);
    var want_first: [6]u32 = @splat(ColumnChunkReader(i32).no_leaf);
    var leaf: u32 = 0;
    for (codes) |page| for (page) |c| {
        want_hist[c] += 1;
        if (want_first[c] == ColumnChunkReader(i32).no_leaf) want_first[c] = leaf;
        leaf += 1;
    };
    for ([_]bool{ false, true }) |track| {
        var reader = ColumnChunkReader(i32).init(chunk.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, arena);
        const got = (try reader.readAllHistogram(n_leaves, track, null)).?.hist;
        try testing.expectEqualSlices(u64, &want_hist, got.hist);
        if (track) {
            try testing.expectEqualSlices(u32, &want_first, got.first.?);
        } else try testing.expect(got.first == null);
    }

    // In parts, whose ends are in a run, in packed codes, and in the last page. A page can have more than its part.
    var parts = ColumnChunkReader(i32).init(chunk.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, arena);
    var before: []u64 = &.{};
    var at: usize = 0;
    var sum: [6]u64 = @splat(0);
    for ([_]usize{ 100, 803, 1040, n_leaves }) |to| {
        const got = (try parts.readAllHistogram(to - at, false, .{ .left = n_leaves - at, .before = before })).?.hist;
        try testing.expectEqual(to - at, got.num_present);
        try testing.expectEqual(@as(usize, if (at == 0) 6 else 0), got.dict.len);
        for (&sum, got.hist) |*all, n| all.* += n;
        before, at = .{ got.hist, to };
    }
    try testing.expectEqualSlices(u64, &want_hist, &sum);

    // An OPTIONAL column with one null leaf: counted out without first leaves, declined with them.
    const levels = [_]u32{ 1, 1, 0, 1 } ++ @as([60]u32, @splat(1));
    const present = [_]u32{ 1, 3, 1 } ++ @as([60]u32, @splat(0));
    var body: std.ArrayList(u8) = .empty;
    const def_bytes = try hybrid_rle.encode(arena, &levels, 1);
    try body.appendSlice(arena, &std.mem.toBytes(@as(u32, @intCast(def_bytes.len))));
    try body.appendSlice(arena, def_bytes);
    try body.append(arena, 3);
    try body.appendSlice(arena, try hybrid_rle.encode(arena, &present, 3));
    var nulls: std.ArrayList(u8) = .empty;
    try appendPageForTest(arena, &nulls, true, 6, &dict);
    try appendPageForTest(arena, &nulls, false, levels.len, body.items);
    for ([_]bool{ false, true }) |track| {
        var reader = ColumnChunkReader(i32).init(nulls.items, .UNCOMPRESSED, .{ .max_def = 1, .max_rep = 0 }, arena);
        const got = try reader.readAllHistogram(levels.len, track, null);
        if (track) {
            try testing.expect(got == null);
        } else {
            try testing.expectEqual(@as(usize, levels.len - 1), got.?.hist.num_present);
        }
    }
}

test "readAllHistogram with first leaves unwinds cleanly on every allocation failure" {
    const dict = std.mem.toBytes([4]i32{ 1, 2, 3, 4 });
    var scratch_arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer scratch_arena.deinit();
    const sa = scratch_arena.allocator();
    var chunk: std.ArrayList(u8) = .empty;
    try appendPageForTest(sa, &chunk, true, 4, &dict);
    // At least 8 leaves an entry, or the chunk decodes as values.
    const codes = @as([9]u32, @splat(3)) ++ [_]u32{ 0, 1, 2 } ++ @as([52]u32, @splat(1));
    var body: std.ArrayList(u8) = .empty;
    try body.append(sa, 2);
    try body.appendSlice(sa, try hybrid_rle.encode(sa, &codes, 2));
    try appendPageForTest(sa, &chunk, false, codes.len, body.items);
    try std.testing.checkAllAllocationFailures(testing.allocator, struct {
        fn run(gpa: std.mem.Allocator, bytes: []const u8) !void {
            var arena = std.heap.ArenaAllocator.init(gpa);
            defer arena.deinit();
            const flat: schema.Levels = .{ .max_def = 0, .max_rep = 0 };
            var reader = ColumnChunkReader(i32).init(bytes, .UNCOMPRESSED, flat, arena.allocator());
            const got = (try reader.readAllHistogram(64, true, null)).?.hist;
            try testing.expectEqualSlices(u32, &.{ 9, 10, 11, 0 }, got.first.?);
        }
    }.run, .{chunk.items});
}

test "readAllCodes falling back to values skips levels on all-present pages until a page has a null" {
    var arena_inst = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_inst.deinit();
    const arena = arena_inst.allocator();
    // 40 entries for 64 leaves: near-unique, so the codes read gives way to values from the first page.
    var dict_vals: [40]i64 = undefined;
    for (&dict_vals, 0..) |*d, i| d.* = @as(i64, @intCast(i)) * 11 - 7;
    const dict = std.mem.asBytes(&dict_vals);
    const page_len = 16;
    const Page = struct { levels: [page_len]u32, codes: []const u32 };
    const all: [page_len]u32 = @splat(1);
    var with_null = all;
    with_null[5] = 0;
    const pages = [_]Page{
        .{ .levels = all, .codes = &.{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 } },
        .{ .levels = all, .codes = &.{ 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31 } },
        .{ .levels = with_null, .codes = &.{ 32, 33, 34, 35, 36, 37, 38, 39, 0, 1, 2, 3, 4, 5, 6 } },
        .{ .levels = all, .codes = &.{ 39, 38, 37, 36, 35, 34, 33, 32, 31, 30, 29, 28, 27, 26, 25, 24 } },
    };
    for ([_]usize{ 2, 4 }) |n_pages| {
        var chunk: std.ArrayList(u8) = .empty;
        try appendPageForTest(arena, &chunk, true, dict_vals.len, dict);
        var want_values: std.ArrayList(i64) = .empty;
        var want_levels: std.ArrayList(u32) = .empty;
        for (pages[0..n_pages]) |page| {
            var body: std.ArrayList(u8) = .empty;
            const def_bytes = try hybrid_rle.encode(arena, &page.levels, 1);
            try body.appendSlice(arena, &std.mem.toBytes(@as(u32, @intCast(def_bytes.len))));
            try body.appendSlice(arena, def_bytes);
            try body.append(arena, 6);
            try body.appendSlice(arena, try hybrid_rle.encode(arena, page.codes, 6));
            try appendPageForTest(arena, &chunk, false, page_len, body.items);
            var next: usize = 0;
            for (page.levels) |l| {
                try want_levels.append(arena, l);
                if (l == 1) {
                    try want_values.append(arena, dict_vals[page.codes[next]]);
                    next += 1;
                } else try want_values.append(arena, 0);
            }
        }
        const n = n_pages * page_len;
        const levels: schema.Levels = .{ .max_def = 1, .max_rep = 0 };
        var reader = ColumnChunkReader(i64).init(chunk.items, .UNCOMPRESSED, levels, arena);
        const got = (try reader.readAllCodes(n)).?.values;
        var sliced = ColumnChunkReader(i64).initWithOptions(chunk.items, .UNCOMPRESSED, levels, arena, .{ .any_dictionary = true, .fast_levels = true }, null);
        sliced.value_budget = n;
        var done: usize = 0;
        while (done < n) {
            if (sliced.pageValuesLeft() == 0) try testing.expect(try sliced.nextPage());
            const take = @min(7, sliced.pageValuesLeft());
            var codes: [7]u32 = undefined;
            var defs: [7]u32 = undefined;
            try testing.expect(try sliced.readPageCodes(codes[0..take], defs[0..take]));
            for (0..take) |i| {
                try testing.expectEqual(want_levels.items[done + i], defs[i]);
                if (defs[i] != 0)
                    try testing.expectEqual(want_values.items[done + i], sliced.dictionary.?[codes[i]]);
            }
            done += take;
        }

        try testing.expectEqualSlices(i64, want_values.items, got.values);
        if (n_pages == 2) {
            // Every page all-present: no level array at all, meaning level 1 everywhere.
            try testing.expect(got.def_levels == null);
        } else {
            try testing.expectEqualSlices(u32, want_levels.items, got.def_levels.?);
            try testing.expect(got.has_nulls);
        }
    }
}

test "regression: a histogram past 2^32 leaves counts untracked and is declined tracked" {
    var arena_inst = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_inst.deinit();
    const arena = arena_inst.allocator();
    var chunk: std.ArrayList(u8) = .empty;
    const dict = std.mem.toBytes([1]i32{7});
    try appendPageForTest(arena, &chunk, true, 1, &dict);
    // Bit width 0, then one RLE run of 2^30 (header 2^31 as a varint; a width-0 run has no value byte).
    const body = [_]u8{ 0, 0x80, 0x80, 0x80, 0x80, 0x08 };
    for (0..5) |_| try appendPageForTest(arena, &chunk, false, 1 << 30, &body);
    const n: usize = 5 << 30;
    const flat: schema.Levels = .{ .max_def = 0, .max_rep = 0 };
    var untracked = ColumnChunkReader(i32).init(chunk.items, .UNCOMPRESSED, flat, arena);
    try testing.expectEqual(@as(u64, n), (try untracked.readAllHistogram(n, false, null)).?.hist.hist[0]);
    var tracked = ColumnChunkReader(i32).init(chunk.items, .UNCOMPRESSED, flat, arena);
    try testing.expect(try tracked.readAllHistogram(n, true, null) == null);
}

test "flat levels validate eagerly and are read by the consumer window, as bits, runs or levels" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var levels: [1543]u32 = undefined;
    for (&levels, 0..) |*v, i| v.* = if (i < 700) 1 else if (i < 1300) 0 else @intCast(i % 2);
    const encoded = try hybrid_rle.encode(a, &levels, 1);
    const Path = enum { bits, runs, levels };
    for ([_]bool{ false, true }) |fast| for ([_]?bool{ null, true, false }) |level_runs| {
        var reader = ColumnChunkReader(i32).initWithOptions(
            &.{},
            .UNCOMPRESSED,
            .{ .max_def = 1, .max_rep = 0 },
            a,
            .{ .fast_levels = fast, .level_runs = level_runs },
            null,
        );
        try reader.installDefLevels(encoded, levels.len);
        const want: Path = if (level_runs == null) .bits else if (level_runs.? and fast) .runs else .levels;
        try testing.expectEqual(want == .bits, reader.current_def_bits != null);
        try testing.expectEqual(want == .runs, reader.current_def_stream != null);
        try testing.expectEqual(want == .levels, reader.current_def_levels != null);
        var nulls: usize = 0;
        for (levels) |v| nulls += @intFromBool(v == 0);
        try testing.expectEqual(nulls, reader.pageNulls());
        var buf: [63]u32 = undefined;
        var off: usize = 0;
        while (off < levels.len) {
            const n = @min(buf.len, levels.len - off);
            if ((off / buf.len) % 2 == 0) {
                try reader.readDefLevels(buf[0..n]);
                try testing.expectEqualSlices(u32, levels[off..][0..n], buf[0..n]);
            } else {
                var present: usize = 0;
                for (levels[off..][0..n]) |v| present += v;
                try testing.expectEqual(present, try reader.countDefPresent(n));
            }
            off += n;
            reader.current_def_pos = off;
        }
        reader.resetPageState();
        try testing.expect(!reader.hasDefLevels());
    };
    // The first level is outside max_def, but the truncated next RLE run wins before any value is decoded.
    for ([_]bool{ false, true }) |fast| {
        var reader = ColumnChunkReader(i32).initWithOptions(
            &.{},
            .UNCOMPRESSED,
            .{ .max_def = 2, .max_rep = 0 },
            a,
            .{ .fast_levels = fast },
            null,
        );
        try testing.expectError(error.UnexpectedPage, reader.installDefLevels(&.{ 2, 3, 2 }, 2));
        try testing.expectError(error.DefLevelsMismatch, reader.installDefLevels(&.{ 2, 3 }, 2));
        try testing.expectError(error.LevelOutOfRange, reader.installDefLevels(&.{ 4, 3 }, 2));
    }
}

fn appendSnappyPage(
    arena: std.mem.Allocator,
    chunk: *std.ArrayList(u8),
    header: schema.PageHeader,
    raw: []const u8,
) !void {
    const compressed = try @import("compression.zig").compress(arena, raw, .SNAPPY);
    var h = header;
    h.uncompressed_page_size = @intCast(raw.len);
    h.compressed_page_size = @intCast(compressed.len);
    var w = thrift.Writer.init(arena);
    try h.write(&w);
    try chunk.appendSlice(arena, w.bytes());
    try chunk.appendSlice(arena, compressed);
}

fn plainByteBody(arena: std.mem.Allocator, values: []const []const u8) ![]u8 {
    var body: std.ArrayList(u8) = .empty;
    var len: [4]u8 = undefined;
    for (values) |v| {
        std.mem.writeInt(u32, &len, @intCast(v.len), .little);
        try body.appendSlice(arena, &len);
        try body.appendSlice(arena, v);
    }
    return body.items;
}

// Page-at-a-time byte arrays: a reused scratch page, a dictionary that outlives the plain page that follows it,
// and the same values a reader that keeps every page would return. Covers an empty string, a null, PLAIN after a
// dictionary page, and a V2 page.
test "recycled BYTE_ARRAY pages reuse one buffer and match a retained decode" {
    var arena_inst = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_inst.deinit();
    const arena = arena_inst.allocator();

    var chunk: std.ArrayList(u8) = .empty;
    const dict_raw = try plainByteBody(arena, &.{ "da", "" });
    try appendSnappyPage(arena, &chunk, .{
        .type = .DICTIONARY_PAGE,
        .uncompressed_page_size = 0,
        .compressed_page_size = 0,
        .crc = null,
        .data_page_header = null,
        .dictionary_page_header = .{ .num_values = 2, .encoding = .PLAIN, .is_sorted = null },
        .data_page_header_v2 = null,
    }, dict_raw);
    // Two RLE-dictionary rows, both the empty entry, then a PLAIN page. Bit width 1, one RLE run of 2 × index 1.
    try appendSnappyPage(arena, &chunk, .{
        .type = .DATA_PAGE,
        .uncompressed_page_size = 0,
        .compressed_page_size = 0,
        .crc = null,
        .data_page_header = .{
            .num_values = 2,
            .encoding = .RLE_DICTIONARY,
            .definition_level_encoding = .RLE,
            .repetition_level_encoding = .RLE,
        },
        .dictionary_page_header = null,
        .data_page_header_v2 = null,
    }, &.{ 1, 2 << 1, 1 });
    const plain_raw = try plainByteBody(arena, &.{ "plain", "" });
    const plain_header = schema.PageHeader{
        .type = .DATA_PAGE,
        .uncompressed_page_size = 0,
        .compressed_page_size = 0,
        .crc = null,
        .data_page_header = .{
            .num_values = 2,
            .encoding = .PLAIN,
            .definition_level_encoding = .RLE,
            .repetition_level_encoding = .RLE,
        },
        .dictionary_page_header = null,
        .data_page_header_v2 = null,
    };
    try appendSnappyPage(arena, &chunk, plain_header, plain_raw);
    // Smaller than the previous page, so it must reuse that buffer rather than keep both.
    var tail_header = plain_header;
    tail_header.data_page_header = .{
        .num_values = 1,
        .encoding = .PLAIN,
        .definition_level_encoding = .RLE,
        .repetition_level_encoding = .RLE,
    };
    const tail_raw = try plainByteBody(arena, &.{"z"});
    try appendSnappyPage(arena, &chunk, tail_header, tail_raw);

    const levels: schema.Levels = .{ .max_def = 0, .max_rep = 0 };
    var kept = ColumnChunkReader([]const u8).init(chunk.items, .SNAPPY, levels, arena);
    var whole: [5][]const u8 = undefined;
    try testing.expectEqual(@as(usize, 5), try kept.decode(&whole));

    var scratch = DecodeScratch.init(testing.allocator);
    defer scratch.deinit();
    var streamed = ColumnChunkReader([]const u8).initWithOptions(chunk.items, .SNAPPY, levels, arena, .{}, &scratch);
    streamed.recycleDataPages();
    var copied: [5][]const u8 = undefined;
    var at: usize = 0;
    var prev: ?[*]u8 = null;
    var reused = false;
    while (try streamed.nextPage()) {
        const n = streamed.pageValuesLeft();
        var page: [2][]const u8 = undefined;
        try testing.expectEqual(n, try streamed.decode(page[0..n]));
        for (page[0..n]) |s| {
            copied[at] = try arena.dupe(u8, s);
            at += 1;
        }
        try testing.expect(scratch.page.len > 0);
        try testing.expect(scratch.page.len < plain_raw.len + tail_raw.len + dict_raw.len);
        if (prev) |p| reused = reused or p == scratch.page.ptr;
        prev = scratch.page.ptr;
    }
    try testing.expect(reused);
    try testing.expectEqual(@as(usize, 5), at);
    try testing.expect(scratch.dict.ptr != scratch.page.ptr);
    try testing.expectEqualStrings("da", streamed.dictionary.?[0]);
    try testing.expectEqual(@as(usize, 0), streamed.dictionary.?[1].len);
    for (whole, copied) |w, c| try testing.expectEqualStrings(w, c);

    // V2, optional: a present string, a null, and an empty string. Def levels are one bit-packed group.
    const present = [_]u8{ (1 << 1) | 1, 0b101 };
    var v2_body: std.ArrayList(u8) = .empty;
    try v2_body.appendSlice(arena, &present);
    try v2_body.appendSlice(arena, try plainByteBody(arena, &.{ "a", "" }));
    const v2 = schema.PageHeader{
        .type = .DATA_PAGE_V2,
        .uncompressed_page_size = @intCast(v2_body.items.len),
        .compressed_page_size = @intCast(v2_body.items.len),
        .crc = null,
        .data_page_header = null,
        .dictionary_page_header = null,
        .data_page_header_v2 = .{
            .num_values = 3,
            .num_nulls = 1,
            .num_rows = 3,
            .encoding = .PLAIN,
            .definition_levels_byte_length = present.len,
            .repetition_levels_byte_length = 0,
            .is_compressed = false,
        },
    };
    var vw = thrift.Writer.init(arena);
    try v2.write(&vw);
    const v2_chunk = try std.mem.concat(arena, u8, &.{ vw.bytes(), v2_body.items });
    var v2_reader = ColumnChunkReader([]const u8).init(
        v2_chunk,
        .UNCOMPRESSED,
        .{ .max_def = 1, .max_rep = 0 },
        arena,
    );
    var v2_vals: [3][]const u8 = undefined;
    var v2_def: [3]u32 = undefined;
    try testing.expect(try v2_reader.nextPage());
    try testing.expectEqual(@as(usize, 3), try v2_reader.decodeWithLevels(&v2_vals, &v2_def));
    try testing.expectEqualStrings("a", v2_vals[0]);
    try testing.expect(v2_def[1] < 1);
    try testing.expectEqual(@as(usize, 0), v2_vals[2].len);
    try testing.expect(v2_def[2] >= 1);
}

test "validity expand takes the target's step: AVX2, NEON for 4- and 8-byte slots, else the per-slot loop" {
    inline for (.{ i32, f32, u32, i64, f64, []const u8, bool }) |T| {
        const S = @sizeOf(T);
        const want: type = if (has_avx2 and (S == 4 or S == 8 or S == 16))
            Avx2Expand(T)
        else if (builtin.target.cpu.arch == .aarch64 and (S == 4 or S == 8))
            NeonExpand(T)
        else
            void;
        try testing.expect(ValidityExpand(T).Step == want);
    }
}

test "validity-bit expand matches the level scatter for every value width, at any bit offset" {
    var prng = std.Random.DefaultPrng.init(7);
    const rnd = prng.random();
    const strs = [_][]const u8{ "a", "bb", "ccc", "dddd" };
    inline for (.{ i32, i64, f64, u32, bool, []const u8 }) |T| {
        for (0..400) |iter| {
            const n = rnd.uintLessThan(usize, 700);
            const off = rnd.uintLessThan(usize, 130);
            const levels = try testing.allocator.alloc(u32, n);
            defer testing.allocator.free(levels);
            const words = try testing.allocator.alloc(u64, hybrid_rle.bitmapWords(off + n));
            defer testing.allocator.free(words);
            // Bits outside the slots are noise the kernels must not read.
            for (words) |*w| w.* = rnd.int(u64);
            // All-present, all-null and clustered spans exercise the whole-word copy and fill.
            const p: f64 = switch (iter % 4) {
                0 => 0,
                1 => 1,
                else => rnd.float(f64),
            };
            var np: usize = 0;
            for (levels, 0..) |*l, i| {
                l.* = @intFromBool(if (iter % 4 == 3) (i / 97) % 2 == 0 else rnd.float(f64) >= p);
                np += l.*;
                const bit: u64 = @as(u64, 1) << @intCast((off + i) % 64);
                if (l.* == 1) words[(off + i) / 64] |= bit else words[(off + i) / 64] &= ~bit;
            }
            const src = try testing.allocator.alloc(T, np);
            defer testing.allocator.free(src);
            for (src, 0..) |*s, k| s.* = switch (T) {
                []const u8 => strs[k % 4],
                bool => k % 3 != 0,
                f64 => @as(f64, @floatFromInt(k)) * 1.5 + 1,
                else => @intCast(k * 3 + 1),
            };
            const default: T = switch (T) {
                []const u8 => "",
                bool => false,
                else => 0,
            };
            const want = try testing.allocator.alloc(T, n);
            defer testing.allocator.free(want);
            const fwd = try testing.allocator.alloc(T, n);
            defer testing.allocator.free(fwd);
            const back = try testing.allocator.alloc(T, n);
            defer testing.allocator.free(back);
            @memcpy(want[0..np], src);
            @memcpy(back[0..np], src);
            scatterByLevels(T, want, levels, 1, np, default);
            ValidityExpand(T).from(fwd, src, words, off, default);
            ValidityExpand(T).inPlace(back, words, off, np, default);
            for (want, fwd, back) |w, f, b| {
                if (T == []const u8) {
                    try testing.expectEqualStrings(w, f);
                    try testing.expectEqualStrings(w, b);
                } else {
                    try testing.expectEqual(w, f);
                    try testing.expectEqual(w, b);
                }
            }
        }
    }
}

/// One uncompressed data page of a flat optional column, V1 or V2: `def` is its level stream as written, `values` its
/// encoded values (PLAIN, or RLE_DICTIONARY with the bit-width byte).
fn optionalPageForTest(
    arena: std.mem.Allocator,
    chunk: *std.ArrayList(u8),
    v2: bool,
    encoding: schema.Encoding,
    n: usize,
    nulls: usize,
    def: []const u8,
    values: []const u8,
) !void {
    var body: std.ArrayList(u8) = .empty;
    if (!v2) try body.appendSlice(arena, &std.mem.toBytes(@as(u32, @intCast(def.len))));
    try body.appendSlice(arena, def);
    try body.appendSlice(arena, values);
    const header = schema.PageHeader{
        .type = if (v2) .DATA_PAGE_V2 else .DATA_PAGE,
        .uncompressed_page_size = @intCast(body.items.len),
        .compressed_page_size = @intCast(body.items.len),
        .crc = null,
        .data_page_header = if (v2) null else .{
            .num_values = @intCast(n),
            .encoding = encoding,
            .definition_level_encoding = .RLE,
            .repetition_level_encoding = .RLE,
        },
        .dictionary_page_header = null,
        .data_page_header_v2 = if (!v2) null else .{
            .num_values = @intCast(n),
            .num_nulls = @intCast(nulls),
            .num_rows = @intCast(n),
            .encoding = encoding,
            .definition_levels_byte_length = @intCast(def.len),
            .repetition_levels_byte_length = 0,
            .is_compressed = false,
        },
    };
    var w = thrift.Writer.init(arena);
    try header.write(&w);
    try chunk.appendSlice(arena, w.bytes());
    try chunk.appendSlice(arena, body.items);
}

/// A flat optional chunk of random pages (V1 and V2; empty, one-value, all-null, clustered and scattered nulls), its
/// leaves' levels and values as written. With `corrupt`, one page's level stream is damaged.
fn OptionalChunkForTest(comptime T: type) type {
    return struct { bytes: []u8, levels: []u32, values: []T, n: usize };
}

fn optionalChunkForTest(
    comptime T: type,
    arena: std.mem.Allocator,
    rnd: std.Random,
    dictionary: bool,
    corrupt: bool,
) !OptionalChunkForTest(T) {
    const dict_len = 1 + rnd.uintLessThan(u32, 40);
    const strs = [_][]const u8{ "", "x", "yy", "zzz", "wwww", "a long one" };
    const valueOf = struct {
        fn f(k: usize) T {
            return switch (T) {
                []const u8 => strs[k % strs.len],
                f64 => @as(f64, @floatFromInt(k)) * 0.25 - 3,
                else => @intCast(@as(i64, @intCast(k)) * 7 - 20),
            };
        }
    }.f;
    const plainBytes = struct {
        fn f(a: std.mem.Allocator, out: *std.ArrayList(u8), v: T) !void {
            if (T == []const u8) {
                try out.appendSlice(a, &std.mem.toBytes(@as(u32, @intCast(v.len))));
                try out.appendSlice(a, v);
            } else try out.appendSlice(a, &std.mem.toBytes(v));
        }
    }.f;
    var chunk: std.ArrayList(u8) = .empty;
    if (dictionary) {
        var entries: std.ArrayList(u8) = .empty;
        for (0..dict_len) |k| try plainBytes(arena, &entries, valueOf(k));
        const header = schema.PageHeader{
            .type = .DICTIONARY_PAGE,
            .uncompressed_page_size = @intCast(entries.items.len),
            .compressed_page_size = @intCast(entries.items.len),
            .crc = null,
            .data_page_header = null,
            .dictionary_page_header = .{ .num_values = @intCast(dict_len), .encoding = .PLAIN, .is_sorted = null },
            .data_page_header_v2 = null,
        };
        var w = thrift.Writer.init(arena);
        try header.write(&w);
        try chunk.appendSlice(arena, w.bytes());
        try chunk.appendSlice(arena, entries.items);
    }
    var levels: std.ArrayList(u32) = .empty;
    var values: std.ArrayList(T) = .empty;
    const pages = 1 + rnd.uintLessThan(usize, 6);
    const bad_page = rnd.uintLessThan(usize, pages);
    for (0..pages) |pi| {
        const shape = rnd.uintLessThan(u8, 8);
        const n: usize = switch (shape) {
            0 => 0,
            1 => 1,
            else => rnd.uintLessThan(usize, 900),
        };
        const v2 = rnd.boolean();
        const page_levels = try arena.alloc(u32, n);
        const p_null = rnd.float(f64);
        var cur: u32 = 1;
        for (page_levels) |*l| l.* = switch (shape) {
            2 => 0,
            3 => 1,
            4 => blk: {
                if (rnd.float(f64) < 0.03) cur ^= 1;
                break :blk cur;
            },
            else => @intFromBool(rnd.float(f64) >= p_null),
        };
        var codes: std.ArrayList(u32) = .empty;
        var plain_values: std.ArrayList(u8) = .empty;
        var nulls: usize = 0;
        for (page_levels) |l| {
            try levels.append(arena, l);
            if (l == 0) {
                nulls += 1;
                try values.append(arena, if (T == []const u8) "" else 0);
                continue;
            }
            const k = rnd.uintLessThan(usize, if (dictionary) dict_len else 1000);
            try values.append(arena, valueOf(k));
            if (dictionary) try codes.append(arena, @intCast(k)) else try plainBytes(arena, &plain_values, valueOf(k));
        }
        var def = try arena.dupe(u8, try hybrid_rle.encode(arena, page_levels, 1));
        // A V2 page must carry level bytes: an empty page's stream is one empty run.
        if (v2 and def.len == 0) def = try arena.dupe(u8, &.{ 0, 0 });
        if (corrupt and pi == bad_page) switch (rnd.uintLessThan(u8, 3)) {
            0 => def = def[0 .. def.len - @min(def.len, 1 + rnd.uintLessThan(usize, 3))],
            1 => if (def.len > 0) {
                def[rnd.uintLessThan(usize, def.len)] = rnd.int(u8);
            },
            else => def = try std.mem.concat(arena, u8, &.{ &.{ 0, 1 }, def }),
        };
        if (dictionary) {
            const bw: u8 = @intCast(@max(1, 32 - @clz(dict_len - 1)));
            try plain_values.append(arena, bw);
            try plain_values.appendSlice(arena, try hybrid_rle.encode(arena, codes.items, bw));
        }
        const encoding: schema.Encoding = if (dictionary) .RLE_DICTIONARY else .PLAIN;
        try optionalPageForTest(arena, &chunk, v2, encoding, n, nulls, def, plain_values.items);
    }
    return .{ .bytes = chunk.items, .levels = levels.items, .values = values.items, .n = levels.items.len };
}

fn expectSameLeaves(comptime T: type, want: []const T, got: []const T) !void {
    try testing.expectEqual(want.len, got.len);
    for (want, got) |w, g| {
        if (T == []const u8) try testing.expectEqualStrings(w, g) else try testing.expectEqual(w, g);
    }
}

/// Null levels mean every leaf present (level 1), however a reader proved it.
fn expectSameLevels(want: ?[]const u32, got: ?[]const u32) !void {
    if (want != null and got != null) return testing.expectEqualSlices(u32, want.?, got.?);
    for (want orelse got orelse return) |l| try testing.expectEqual(@as(u32, 1), l);
}

/// Every flat read path, on a reader that keeps a max_def-1 page's levels as bits and on one forced to expand them:
/// the same leaves, levels and errors. The expanded reader is the oracle; a valid chunk is also checked as written.
fn expectBitsReadAsLevels(comptime T: type, arena: std.mem.Allocator, rnd: std.Random, dictionary: bool) !void {
    const corrupt = rnd.uintLessThan(u8, 3) == 0;
    const chunk = try optionalChunkForTest(T, arena, rnd, dictionary, corrupt);
    const levels: schema.Levels = .{ .max_def = 1, .max_rep = 0 };
    const Reader = ColumnChunkReader(T);
    const Pair = struct {
        bits: Reader,
        expanded: Reader,
        fn init(bytes: []const u8, a: std.mem.Allocator, fast: bool) @This() {
            const o: DecodeOptions = .{ .fast_levels = fast, .any_dictionary = true };
            var expand = o;
            expand.level_runs = false;
            return .{
                .bits = Reader.initWithOptions(bytes, .UNCOMPRESSED, levels, a, o, null),
                .expanded = Reader.initWithOptions(bytes, .UNCOMPRESSED, levels, a, expand, null),
            };
        }
    };
    const n = chunk.n;

    // readAll, fast levels on and off.
    for ([_]bool{ true, false }) |fast| {
        var p = Pair.init(chunk.bytes, arena, fast);
        const want = p.expanded.readAll(n);
        const got = p.bits.readAll(n);
        if (want) |w| {
            const g = try got;
            try expectSameLeaves(T, w.values, g.values);
            try expectSameLevels(w.def_levels, g.def_levels);
            try testing.expectEqual(w.has_nulls, g.has_nulls);
            // A damaged stream can still be a valid one (a packed bit flipped); only an intact one is as written.
            if (!corrupt) {
                try expectSameLeaves(T, chunk.values, g.values);
                if (g.def_levels) |d| try testing.expectEqualSlices(u32, chunk.levels, d);
            }
        } else |err| {
            try testing.expect(corrupt);
            try testing.expectError(err, got);
        }
    }

    // Windows of any size, so a page is read from every bit offset.
    {
        var p = Pair.init(chunk.bytes, arena, true);
        p.bits.value_budget = n;
        p.expanded.value_budget = n;
        const wv = try arena.alloc(T, n);
        const gv = try arena.alloc(T, n);
        const wd = try arena.alloc(u32, n);
        const gd = try arena.alloc(u32, n);
        var done: usize = 0;
        while (done < n) {
            const take = @min(n - done, 1 + rnd.uintLessThan(usize, 150));
            const want = p.expanded.decodeWithLevels(wv[done..][0..take], wd[done..][0..take]);
            const got = p.bits.decodeWithLevels(gv[done..][0..take], gd[done..][0..take]);
            if (want) |w| {
                try testing.expectEqual(w, try got);
                if (w == 0) break;
                try expectSameLeaves(T, wv[done..][0..w], gv[done..][0..w]);
                try testing.expectEqualSlices(u32, wd[done..][0..w], gd[done..][0..w]);
                done += w;
            } else |err| {
                try testing.expectError(err, got);
                break;
            }
        }
    }

    // Levels only, a slice at a time.
    {
        var q = Pair.init(chunk.bytes, arena, true);
        const wd = try arena.alloc(u32, n);
        const gd = try arena.alloc(u32, n);
        var done: usize = 0;
        while (done < n) {
            const take = @min(n - done, 1 + rnd.uintLessThan(usize, 300));
            const w = q.expanded.readLevels(wd[done..][0..take]);
            const g = q.bits.readLevels(gd[done..][0..take]);
            if (w) |k| {
                try testing.expectEqual(k, try g);
                if (k == 0) break;
                try testing.expectEqualSlices(u32, wd[done..][0..k], gd[done..][0..k]);
                done += k;
            } else |err| {
                try testing.expectError(err, g);
                break;
            }
        }
    }

    if (!dictionary) return;
    // Dictionary codes, and their histogram.
    {
        var p = Pair.init(chunk.bytes, arena, true);
        const want = p.expanded.readAllCodes(n);
        const got = p.bits.readAllCodes(n);
        if (want) |w_opt| {
            const g_opt = try got;
            try testing.expectEqual(w_opt == null, g_opt == null);
            if (w_opt) |w| switch (w) {
                .codes => |wc| {
                    const gc = g_opt.?.codes;
                    try testing.expectEqualSlices(u32, wc.codes, gc.codes);
                    try expectSameLevels(wc.def_levels, gc.def_levels);
                    try testing.expectEqual(wc.has_nulls, gc.has_nulls);
                },
                .values => |wl| {
                    const gl = g_opt.?.values;
                    try expectSameLeaves(T, wl.values, gl.values);
                    try expectSameLevels(wl.def_levels, gl.def_levels);
                },
            };
        } else |err| try testing.expectError(err, got);
    }
    {
        var p = Pair.init(chunk.bytes, arena, true);
        const want = p.expanded.readAllHistogram(n, false, null);
        const got = p.bits.readAllHistogram(n, false, null);
        if (want) |w_opt| {
            const g_opt = try got;
            try testing.expectEqual(w_opt == null, g_opt == null);
            if (w_opt) |w| {
                try testing.expectEqualSlices(u64, w.hist.hist, g_opt.?.hist.hist);
                try testing.expectEqual(w.hist.num_present, g_opt.?.hist.num_present);
            }
        } else |err| try testing.expectError(err, got);
    }
}

test "max_def-1 pages read the same as bits as expanded, V1 and V2, values, codes and levels alone" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    var prng = std.Random.DefaultPrng.init(0xb175);
    const rnd = prng.random();
    for (0..150) |_| {
        inline for (.{ i32, i64, f64, []const u8 }) |T| for ([_]bool{ false, true }) |dictionary| {
            _ = arena_state.reset(.retain_capacity);
            try expectBitsReadAsLevels(T, arena_state.allocator(), rnd, dictionary);
        };
    }
}

test "levels-only reads match decodeLevels on clustered and random pages, V1 and V2, in windows of any size" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    var prng = std.Random.DefaultPrng.init(0x1e7e15);
    const rnd = prng.random();
    for (0..200) |iter| {
        _ = arena_state.reset(.retain_capacity);
        const a = arena_state.allocator();
        var chunk: std.ArrayList(u8) = .empty;
        var want: std.ArrayList(u32) = .empty;
        const pages = 1 + rnd.uintLessThan(usize, 4);
        for (0..pages) |_| {
            const n = rnd.uintLessThan(usize, 6000);
            const page_levels = try a.alloc(u32, n);
            // Clustered: runs of up to many bitmap words, as a sorted or appended null stretch writes them.
            const clustered = rnd.boolean();
            const p_null = rnd.float(f64);
            var cur: u32 = rnd.uintLessThan(u32, 2);
            var left: usize = 0;
            for (page_levels) |*l| {
                if (clustered) {
                    if (left == 0) {
                        cur ^= 1;
                        left = 1 + rnd.uintLessThan(usize, 2500);
                    }
                    left -= 1;
                    l.* = cur;
                } else l.* = @intFromBool(rnd.float(f64) >= p_null);
            }
            const v2 = rnd.boolean();
            var def = try hybrid_rle.encode(a, page_levels, 1);
            if (v2 and def.len == 0) def = try a.dupe(u8, &.{ 0, 0 });
            // The oracle: the page's stream through decodeLevels.
            const decoded = try a.alloc(u32, n);
            try hybrid_rle.decodeLevels(def, 1, decoded);
            try want.appendSlice(a, decoded);
            var plain_values: std.ArrayList(u8) = .empty;
            var nulls: usize = 0;
            for (decoded, 0..) |l, k| {
                if (l == 0) nulls += 1 else try plain_values.appendSlice(a, &std.mem.toBytes(@as(i64, @intCast(k))));
            }
            try optionalPageForTest(a, &chunk, v2, .PLAIN, n, nulls, def, plain_values.items);
        }
        const n = want.items.len;
        const levels: schema.Levels = .{ .max_def = 1, .max_rep = 0 };
        var scratch = DecodeScratch.init(testing.allocator);
        defer scratch.deinit();
        const scratch_opt: ?*DecodeScratch = if (iter % 2 == 0) &scratch else null;
        {
            var r = ColumnChunkReader(i64).initWithOptions(chunk.items, .UNCOMPRESSED, levels, a, .{}, scratch_opt);
            const got = try a.alloc(u32, n);
            @memset(got, 7);
            var done: usize = 0;
            while (done < n) {
                const take = @min(n - done, 1 + rnd.uintLessThan(usize, 3000));
                const k = try r.readLevels(got[done..][0..take]);
                try testing.expectEqual(take, k);
                done += k;
            }
            try testing.expectEqualSlices(u32, want.items, got);
        }
    }
}

test "regression: a short PLAIN payload on a bitmap page reports an out-of-range narrow integer first, V1 and V2" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    for ([_]bool{ false, true }) |v2| {
        var chunk: std.ArrayList(u8) = .empty;
        // One packed group whose first three levels are 1, 0, 1; one INT32 (128, past INT_8) of the two promised.
        try optionalPageForTest(arena, &chunk, v2, .PLAIN, 3, 1, &.{ 3, 5 }, &.{ 128, 0, 0, 0 });
        var reader = ColumnChunkReader(i32).initWithOptions(chunk.items, .UNCOMPRESSED, .{ .max_def = 1, .max_rep = 0 }, arena, .{
            .fast_levels = true,
            .int_range = .{ .min = -128, .max = 127 },
        }, null);
        try testing.expectError(error.IntOutOfRange, reader.readAll(3));
    }
}

test "a page past the chunk's inflate cap is refused before it is inflated" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    // Header claims 4 KiB behind a 4-byte body.
    const body = [_]u8{ 0, 0, 0, 0 };
    const header: schema.PageHeader = .{
        .type = .DATA_PAGE,
        .uncompressed_page_size = 4096,
        .compressed_page_size = @intCast(body.len),
        .crc = null,
        .data_page_header = .{
            .num_values = 1,
            .encoding = .PLAIN,
            .definition_level_encoding = .RLE,
            .repetition_level_encoding = .RLE,
        },
        .dictionary_page_header = null,
        .data_page_header_v2 = null,
    };
    var chunk: std.ArrayList(u8) = .empty;
    var w = thrift.Writer.init(arena);
    try header.write(&w);
    try chunk.appendSlice(arena, w.bytes());
    try chunk.appendSlice(arena, &body);

    const levels: schema.Levels = .{ .max_def = 0, .max_rep = 0 };
    const options: DecodeOptions = .{ .page_bytes_limit = 32 };
    var values = ColumnChunkReader([]const u8).initWithOptions(chunk.items, .UNCOMPRESSED, levels, arena, options, null);
    var dest: [1][]const u8 = undefined;
    try testing.expectError(error.PageLargerThanChunk, values.decode(&dest));
}

test "a page without rows is passed over wherever it stands, and a count that its bytes can't hold is refused" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const add = struct {
        fn add(a: std.mem.Allocator, chunk: *std.ArrayList(u8), rows: i32, body: []const u8) !void {
            const header: schema.PageHeader = .{
                .type = .DATA_PAGE,
                .uncompressed_page_size = @intCast(body.len),
                .compressed_page_size = @intCast(body.len),
                .crc = null,
                .data_page_header = .{
                    .num_values = rows,
                    .encoding = .PLAIN,
                    .definition_level_encoding = .RLE,
                    .repetition_level_encoding = .RLE,
                },
                .dictionary_page_header = null,
                .data_page_header_v2 = null,
            };
            var w = thrift.Writer.init(a);
            try header.write(&w);
            try chunk.appendSlice(a, w.bytes());
            try chunk.appendSlice(a, body);
        }
    }.add;
    const levels: schema.Levels = .{ .max_def = 0, .max_rep = 0 };
    var chunk: std.ArrayList(u8) = .empty;
    try add(arena, &chunk, 0, "");
    try add(arena, &chunk, 1, "\x02\x00\x00\x00ab");
    try add(arena, &chunk, 0, "");
    try add(arena, &chunk, 1, "\x00\x00\x00\x00");
    var good = ColumnChunkReader([]const u8).initWithOptions(chunk.items, .UNCOMPRESSED, levels, arena, .{}, null);
    var dest: [2][]const u8 = undefined;
    try testing.expectEqual(@as(usize, 2), try good.decode(&dest));
    try testing.expectEqualStrings("ab", dest[0]);
    try testing.expectEqualStrings("", dest[1]);

    var over: std.ArrayList(u8) = .empty;
    try add(arena, &over, 0, "");
    try add(arena, &over, 5, "");
    var bad = ColumnChunkReader([]const u8).initWithOptions(over.items, .UNCOMPRESSED, levels, arena, .{}, null);
    if (bad.decode(&dest)) |n| {
        std.debug.print("{d} values of a page without bytes\n", .{n});
        return error.TestUnexpectedResult;
    } else |err| try testing.expectEqual(error.UnexpectedPage, err);
}
