//! RLE / Bit-Packing Hybrid encoding.
//!
//! Single most-touched code path in the decoder: dictionary indices
//! and definition/repetition levels both go through here.
//!
//! Stream format (Parquet spec):
//!
//!   stream := <run>*
//!   run    := <header (uleb128)> <body>
//!
//! The lowest bit of the decoded header determines the run kind:
//!   - bit 0 = 0 (RLE run):       header = (count << 1) | 0
//!     body = the value, encoded little-endian in
//!     ceil(bit_width / 8) bytes.
//!   - bit 0 = 1 (bit-packed run): header = (groups << 1) | 1
//!     body = `groups` groups of 8 values, each group `bit_width`
//!     bytes. Bits are packed LSB-first within each byte and
//!     little-endian across bytes within a group.
//!
//! Edge cases worth knowing:
//!   - bit_width = 0 means every value is implicitly zero. The stream
//!     may carry RLE runs with empty body in that case (we don't
//!     actually need to read the value byte).
//!   - The stream knows nothing about how many values the caller
//!     wants — caller drives the loop and stops when their dest is
//!     full or when remaining() (combined with run state) is exhausted.
//!
//! Output is always u32: indices and levels both fit comfortably.
//! Wider widths would need a different decoder.

const std = @import("std");
const readLe = @import("../../bytes.zig").readLe;
const readUleb128 = @import("../../bytes.zig").readUleb128;

pub const Error = error{
    InvalidBitWidth,
    UnexpectedEndOfStream,
    /// An RLE run's value does not fit the stream's bit width.
    CorruptRleValue,
};

pub const HybridRleDecoder = struct {
    bytes: []const u8,
    pos: usize,
    bit_width: u8,
    /// (1 << bit_width) - 1, or 0 when bit_width == 0.
    mask: u32,

    // Current run state. `remaining_in_run` is in *values* (not bytes,
    // not bit groups). When 0, we read the next run header on the next
    // decode() call.
    //
    // We do NOT carry bit-accumulator state across calls: the bit-
    // packed decoder is stateless per call (reads bytes by direct
    // byte-offset arithmetic). Parquet bit-packed runs are always
    // multiples of 8 values, and `decode` only ever asks for whole
    // multiples of 8 from a single run — so each call resumes at a
    // byte-aligned position. Cross-call drift is the failure mode to
    // avoid: a persistent bit accumulator can silently carry one bad
    // offset through a long dictionary-index run. The stateless version
    // eliminates that class of error by construction. See
    // decodeBitPackedFixed for the per-call algorithm.
    remaining_in_run: usize,
    in_rle: bool,
    rle_value: u32,

    // Parquet bit-packed runs come in groups of 8 values. When a
    // caller asks for fewer than 8 values from a bit-packed group
    // (e.g. RLE→bit-packed transition with only 5 caller slots left
    // in the current batch), we have to decode the WHOLE group from
    // the byte stream — the group is byte-aligned but its 8 values
    // can't be split mid-byte by external offset arithmetic. The
    // 1..7 over-decoded values stash here until the next decode()
    // call drains them.
    //
    // Without this carry buffer, the alternative would be partial-
    // byte cross-call state (a `bit_buffer` accumulator), which is
    // harder to reason about and easier to drift.
    bp_carry: [7]u32,
    bp_carry_count: u8,

    pub fn init(bytes: []const u8, bit_width: u8) HybridRleDecoder {
        // Per Parquet, bit_width may be 0..32. Wider widths would
        // overflow our u32 output, and we don't need them for our
        // current use cases.
        std.debug.assert(bit_width <= 32);
        return .{
            .bytes = bytes,
            .pos = 0,
            .bit_width = bit_width,
            // 32 is a legal width whose shift doesn't fit a u5.
            .mask = if (bit_width == 0) 0 else if (bit_width >= 32) std.math.maxInt(u32) else (@as(u32, 1) << @intCast(bit_width)) - 1,
            .remaining_in_run = 0,
            .in_rle = false,
            .rle_value = 0,
            .bp_carry = undefined,
            .bp_carry_count = 0,
        };
    }

    /// Decode up to dest.len values into dest. Returns the number
    /// written. Zero means the stream is exhausted (no more runs).
    pub fn decode(self: *HybridRleDecoder, dest: []u32) Error!usize {
        // bit_width=0 short-circuit: output is all zeros up to dest.len,
        // but we have no way to know how many values the stream "has."
        // The caller bounds this externally (via num_values from the
        // page header). Without that bound we'd loop forever, so we
        // require the caller to pass dest.len = bound.
        if (self.bit_width == 0) {
            @memset(dest, 0);
            return dest.len;
        }

        var written: usize = 0;

        // Drain any bit-packed carry from a previous call first.
        // bp_carry holds 1..7 values from a partial group whose
        // tail couldn't fit in the previous call's dest.
        if (self.bp_carry_count > 0) {
            const drain = @min(@as(usize, self.bp_carry_count), dest.len);
            @memcpy(dest[0..drain], self.bp_carry[0..drain]);
            if (drain < self.bp_carry_count) {
                // Shift remaining carry to the front.
                const remaining = self.bp_carry_count - drain;
                std.mem.copyForwards(u32, self.bp_carry[0..remaining], self.bp_carry[drain..self.bp_carry_count]);
            }
            self.bp_carry_count -= @intCast(drain);
            written += drain;
        }

        while (written < dest.len) {
            if (self.remaining_in_run == 0) {
                if (self.pos >= self.bytes.len) break;
                try self.readNextRun();
                if (self.remaining_in_run == 0) break;
            }
            const want = dest.len - written;
            const take = @min(want, self.remaining_in_run);

            if (self.in_rle) {
                @memset(dest[written .. written + take], self.rle_value);
            } else {
                // Bit-packed: decode must happen in whole 8-value groups
                // (each group is byte-aligned and exactly bw bytes). If
                // `take` isn't a multiple of 8, split into the aligned
                // prefix and a partial-group tail. The tail decodes a
                // whole next group and stashes the unused 1..7 into
                // bp_carry for the next decode() call.
                const aligned = (take / 8) * 8;
                if (aligned > 0) {
                    try self.decodeBitPacked(dest[written .. written + aligned]);
                }
                const tail = take - aligned;
                if (tail > 0) {
                    // Decode one full group (8 values) into a temp,
                    // copy `tail` to dest, stash the rest in carry.
                    var grp: [8]u32 = undefined;
                    const backed = if (self.remaining_in_run - aligned == 8 and
                        self.bytes.len - self.pos < self.bit_width)
                    blk: {
                        const n = try self.decodeShortBitPacked(tail, &grp);
                        self.remaining_in_run = take;
                        break :blk n;
                    } else blk: {
                        try self.decodeBitPacked(&grp);
                        // We consumed an extra `8 - tail` values from the
                        // run; reflect that in remaining_in_run. (Take
                        // bookkeeping below counts only `take`.)
                        self.remaining_in_run -= 8 - tail;
                        break :blk @as(usize, 8);
                    };
                    @memcpy(dest[written + aligned .. written + take], grp[0..tail]);
                    const leftover = backed - tail;
                    @memcpy(self.bp_carry[0..leftover], grp[tail..backed]);
                    self.bp_carry_count = @intCast(leftover);
                }
            }

            written += take;
            self.remaining_in_run -= take;
        }
        return written;
    }

    /// Go on past `n` values without unpacking them: returns how many there were, fewer only where the stream ends. The
    /// next `decode` gives what it would have given after decoding them.
    pub fn skip(self: *HybridRleDecoder, n: usize) Error!usize {
        if (self.bit_width == 0) return n;
        var few: [8]u32 = undefined;
        var done: usize = if (self.bp_carry_count == 0) 0 else try self.decode(few[0..@min(n, self.bp_carry_count)]);
        while (done < n) {
            if (self.remaining_in_run == 0) {
                if (self.pos >= self.bytes.len) break;
                try self.readNextRun();
                if (self.remaining_in_run == 0) break;
            }
            const left = @min(n - done, self.remaining_in_run);
            // A group of eight takes whole bytes. Part of one is unpacked, for the rest of it to come next.
            const take = if (self.in_rle) left else left / 8 * 8;
            if (take == 0) {
                done += try self.decode(few[0..left]);
                continue;
            }
            if (!self.in_rle) {
                const size = std.math.mul(usize, take / 8, self.bit_width) catch return error.UnexpectedEndOfStream;
                if (size > self.bytes.len - self.pos) return error.UnexpectedEndOfStream;
                self.pos += size;
            }
            self.remaining_in_run -= take;
            done += take;
        }
        return done;
    }

    /// If the stream is positioned on an RLE run (no bit-packed values pending), consume up to `max` of its values
    /// and return the run's value and how many were taken. Null when the next values are bit-packed or the stream
    /// is exhausted; `decode` handles both. Lets a caller that maps each value (dictionary lookup) do it once per run.
    pub fn takeRleRun(self: *HybridRleDecoder, max: usize) Error!?struct { value: u32, count: usize } {
        if (max == 0) return null;
        if (self.bit_width == 0) return .{ .value = 0, .count = max }; // every value is 0; see `decode`
        if (self.bp_carry_count > 0) return null;
        if (self.remaining_in_run == 0) {
            if (self.pos >= self.bytes.len) return null;
            try self.readNextRun();
            if (self.remaining_in_run == 0) return null;
        }
        if (!self.in_rle) return null;
        const n = @min(max, self.remaining_in_run);
        self.remaining_in_run -= n;
        return .{ .value = self.rle_value, .count = n };
    }

    /// Bit-packed values left before the next run starts (none on an RLE run). `decode` of at most this many never
    /// expands an RLE run, so a caller folding runs whole through `takeRleRun` sees every one.
    pub fn packedLeft(self: *const HybridRleDecoder) usize {
        return self.bp_carry_count + if (self.in_rle) 0 else self.remaining_in_run;
    }

    /// A performance hint only: keep run-dominated pages encoded. On mostly packed levels, decoding twice
    /// (validation then consumption) costs more than copying the expanded page. Malformed hints fall back to
    /// decodeLevels, which retains the error and its precedence. Sixty-four levels are one selection-mask word.
    pub fn preferLevelRuns(bytes: []const u8, width: u8, count: usize) bool {
        if (width == 0 or count == 0) return false;
        var stream = HybridRleDecoder.init(bytes, width);
        var left = count;
        var long_rows: usize = 0;
        while (left != 0) {
            if (stream.pos >= bytes.len) return false;
            stream.readNextRun() catch return false;
            if (stream.remaining_in_run == 0) return false;
            const n = @min(left, stream.remaining_in_run);
            if (stream.in_rle) {
                if (n >= 64) long_rows += n;
            } else {
                const size = (stream.remaining_in_run / 8) *| width;
                if (size > bytes.len - stream.pos) return false;
                stream.pos += size;
            }
            left -= n;
        }
        return long_rows >= count / 2 + count % 2;
    }

    /// Count present levels without expanding RLE runs. Packed spans use bounded scratch. The whole page
    /// must be checked before value decoding: corruption/count errors precede an out-of-range level anywhere.
    pub fn countPresentLevels(self: *HybridRleDecoder, max_level: u32, count: usize) LevelError!usize {
        if (self.bit_width == 0) return count;
        var done: usize = 0;
        var present: usize = 0;
        var bad_range = false;
        var packed_buf: [256]u32 = undefined;
        while (done < count) {
            if (self.remaining_in_run == 0 and self.bp_carry_count == 0) {
                if (self.pos >= self.bytes.len) break;
                self.readNextRun() catch return error.CorruptLevels;
                // decodeLevels stops at an empty run, even if more bytes follow it.
                if (self.remaining_in_run == 0) break;
            }
            if (self.in_rle and self.bp_carry_count == 0) {
                const n = @min(count - done, self.remaining_in_run);
                bad_range = bad_range or self.rle_value > max_level;
                if (self.rle_value == max_level) present += n;
                self.remaining_in_run -= n;
                done += n;
            } else {
                const n = @min(count - done, packed_buf.len, self.remaining_in_run + self.bp_carry_count);
                const got = self.decode(packed_buf[0..n]) catch return error.CorruptLevels;
                if (got != n) return error.LevelCountMismatch;
                for (packed_buf[0..n]) |v| {
                    bad_range = bad_range or v > max_level;
                    present += @intFromBool(v == max_level);
                }
                done += n;
            }
        }
        if (done != count) return error.LevelCountMismatch;
        if (!self.in_rle and (self.remaining_in_run / 8) *| self.bit_width > self.bytes.len - self.pos)
            return error.CorruptLevels;
        if (bad_range) return error.LevelOutOfRange;
        return present;
    }

    /// Peek the stream's opening run without expanding a single value.
    ///
    /// Returns null when the stream is empty/truncated or opens with a
    /// bit-packed run. Otherwise reports the RLE run's value and length
    /// in values, read straight out of the run header — O(1) regardless
    /// of how many values the run covers.
    ///
    /// This is the primitive behind the all-present definition-level
    /// check: a level stream that opens with one long enough RLE run at
    /// max_def proves the page has no nulls, so the page's levels never
    /// have to be materialised at all.
    pub fn peekFirstRun(bytes: []const u8, bit_width: u8) ?struct { value: u32, count: usize } {
        // bit_width 0 means every level is implicitly 0 with no run
        // structure to read; report it as an unbounded run of zeros so
        // callers compare against their own max level as usual.
        if (bit_width == 0) return .{ .value = 0, .count = std.math.maxInt(usize) };
        var d = HybridRleDecoder.init(bytes, bit_width);
        d.readNextRun() catch return null;
        if (!d.in_rle) return null;
        return .{ .value = d.rle_value, .count = d.remaining_in_run };
    }

    fn readNextRun(self: *HybridRleDecoder) Error!void {
        const header = try self.readVarint();
        self.in_rle = (header & 1) == 0;
        const count_field = header >> 1;
        if (self.in_rle) {
            self.remaining_in_run = @intCast(count_field);
            self.rle_value = try self.readRleValue();
        } else {
            // Bit-packed run: count_field is the number of 8-value
            // groups. Stateless decode reads bytes directly from
            // `self.bytes` by computed offsets — no accumulator to
            // reset, no carry state.
            // A header claiming more groups than any address space
            // holds is corrupt, not a run to start decoding.
            self.remaining_in_run = std.math.mul(usize, @intCast(count_field), 8) catch return error.UnexpectedEndOfStream;
        }
    }

    /// Read a ULEB128-encoded varint. Used for the run header.
    fn readVarint(self: *HybridRleDecoder) Error!u64 {
        const d = readUleb128(self.bytes[self.pos..]) catch return error.UnexpectedEndOfStream;
        self.pos += d.len;
        return d.value;
    }

    fn readRleValue(self: *HybridRleDecoder) Error!u32 {
        const value_bytes = (self.bit_width + 7) / 8;
        if (self.pos + value_bytes > self.bytes.len) return error.UnexpectedEndOfStream;
        var v: u32 = 0;
        var i: u8 = 0;
        while (i < value_bytes) : (i += 1) {
            v |= @as(u32, self.bytes[self.pos + i]) << @intCast(i * 8);
        }
        self.pos += value_bytes;
        // A run value wider than the bit width is no value of the stream: masked, a dictionary index of 16 at width 4
        // read as entry 0 and answered with the incorrect value.
        if (v & ~self.mask != 0) return error.CorruptRleValue;
        return v;
    }

    fn decodeBitPacked(self: *HybridRleDecoder, dest: []u32) Error!void {
        // Each width has constant byte offsets, shifts and mask.
        return switch (self.bit_width) {
            inline 1...32 => |bw| self.decodeBitPackedFixed(bw, dest),
            // bit_width=0 short-circuits in `decode()` before reaching
            // here; widths >32 are rejected at init().
            else => error.InvalidBitWidth,
        };
    }

    /// Final bit-packed group cut short at stream end (arrow2 / Polars 0.19 omits trailing padding past the
    /// last real value). Requires enough bytes for `tail` values, unpacks with zero padding, and returns how
    /// many values the remaining bytes actually back (tail..7).
    noinline fn decodeShortBitPacked(self: *HybridRleDecoder, tail: usize, grp: *[8]u32) Error!usize {
        @branchHint(.cold);
        const bw: usize = self.bit_width;
        const avail = self.bytes.len - self.pos;
        if (avail < (tail * bw + 7) / 8) return error.UnexpectedEndOfStream;
        var pad: [32 + 8]u8 = @splat(0);
        @memcpy(pad[0..avail], self.bytes[self.pos..][0..avail]);
        for (grp, 0..) |*dst, k| {
            const bit = k * bw;
            const word = readLe(u64, pad[bit / 8 ..][0..8]);
            dst.* = @as(u32, @truncate(word >> @intCast(bit % 8))) & self.mask;
        }
        self.pos = self.bytes.len;
        return @min(8, (avail * 8) / bw);
    }

    /// Stateless bit-packed decode for `dest.len` values at comptime
    /// `bw`. Reads bytes directly at computed offsets — no cross-call
    /// bit-accumulator. After return, `self.pos` advances by exactly
    /// `(dest.len * bw + 7) / 8` bytes.
    ///
    /// Why stateless: every value's bit position is computed afresh
    /// from `i * bw`, so a long bit-packed sequence cannot accumulate
    /// cross-call bit drift. This mirrors the byte-offset approach used
    /// by arrow-rs and DuckDB's FastPFor.
    ///
    /// Contract assumed by caller:
    /// - `dest.len` ≤ `self.remaining_in_run`
    /// - `self.pos` is byte-aligned at the start of a bit-packed group
    ///   (parquet guarantees this: bit-packed runs are byte-aligned,
    ///   groups of 8 values are byte-aligned)
    fn decodeBitPackedFixed(
        self: *HybridRleDecoder,
        comptime bw: u8,
        dest: []u32,
    ) Error!void {
        if (dest.len == 0) return;
        const bytes_needed = (dest.len * @as(usize, bw) + 7) / 8;
        if (self.pos + bytes_needed > self.bytes.len) {
            return error.UnexpectedEndOfStream;
        }

        // Per-call mask. comptime so it folds into constants.
        const mask: u32 = comptime if (bw == 32) std.math.maxInt(u32) else (@as(u32, 1) << bw) - 1;

        // Both kernels may read into the next run, but never use those bits.
        if (self.pos + bytes_needed + 8 <= self.bytes.len) {
            unpackFastFixed(bw, mask, self.bytes, self.pos, dest);
        } else {
            // Slow path, near the end of the stream: copy bytes into a
            // stack pad with 8 trailing zeros so the loads at the
            // end of the dest sequence are safe. Level decoding asks for
            // a whole page's levels in one call, so `dest` is unbounded;
            // unpack in chunks of `pad_values` (1024 bytes at bw 32).
            // Chunks are a multiple of 8 values, so each starts
            // byte-aligned.
            const pad_values = 256;
            var pad_buf: [pad_values * 4 + 8]u8 = undefined;
            var done: usize = 0;
            var pos = self.pos;
            while (done < dest.len) {
                const n = @min(dest.len - done, pad_values);
                const n_bytes = (n * @as(usize, bw) + 7) / 8;
                @memcpy(pad_buf[0..n_bytes], self.bytes[pos..][0..n_bytes]);
                @memset(pad_buf[n_bytes..][0..8], 0);
                unpackFastFixed(bw, mask, pad_buf[0 .. n_bytes + 8], 0, dest[done..][0..n]);
                done += n;
                pos += n_bytes;
            }
        }
        self.pos += bytes_needed;
    }
};

/// Decode `out.len` repetition or definition levels, each checked against `max_level`, the schema's bound: the one
/// place every reader decodes levels. A level past the bound names no slot; a definition level of 3 under a maximum of
/// 2 read as a present value, its slot a placeholder.
pub fn decodeLevels(bytes: []const u8, max_level: u32, out: []u32) LevelError!void {
    const width: u8 = if (max_level == 0) 0 else @intCast(32 - @clz(max_level));
    var dec = HybridRleDecoder.init(bytes, width);
    const got = dec.decode(out) catch return error.CorruptLevels;
    if (got != out.len) return error.LevelCountMismatch;
    // A level stream is exactly its runs, every bit-packed group of them written whole. A run claiming groups past the
    // stream's end is a corrupt header, and the levels read from its start are the next bytes, not levels; a V1 page
    // has no null count to catch it by.
    if (!dec.in_rle and (dec.remaining_in_run / 8) *| width > bytes.len - dec.pos) return error.CorruptLevels;
    if (!levelsWithin(out, max_level)) return error.LevelOutOfRange;
}

pub const LevelError = error{ CorruptLevels, LevelCountMismatch, LevelOutOfRange };

/// Whether no level exceeds `max`. A bound of 2^k - 1 is every value the bit width can hold, so most columns pay
/// nothing; the others take one vector max over the page.
pub fn levelsWithin(levels: []const u32, max: u32) bool {
    if (max & (max +% 1) == 0) return true;
    const L = 16;
    const V = @Vector(L, u32);
    var acc: V = @splat(0);
    var i: usize = 0;
    while (i + L <= levels.len) : (i += L) acc = @max(acc, @as(V, levels[i..][0..L].*));
    var m = @reduce(.Max, acc);
    for (levels[i..]) |l| m = @max(m, l);
    return m <= max;
}

// ============================================================
// Width-1 definition levels as validity bitmaps
// ============================================================
//
// A flat optional column (max definition level 1) has one bit of level per leaf, so its levels are a validity bitmap:
// `[]u64` words, LSB-first, bit i set when leaf i is present.

/// Words a bitmap of `n` validity bits takes.
pub fn bitmapWords(n: usize) usize {
    return n / 64 + @intFromBool(n % 64 != 0);
}

/// `n` max-level-1 definition levels from `bytes` as validity bits from bit 0 of `words` (`bitmapWords(n)` long), and
/// how many are present. RLE runs fill whole words, and bit-packed runs copy 64 levels a load into a destination
/// aligned first, so no level is ever widened to a u32. The errors, and their precedence, are those of
/// `decodeLevels(bytes, 1, out[0..n])`; a differential test holds the two together. `LevelOutOfRange` can't arise at
/// width 1: an RLE value past 1 is corrupt, and every packed bit is a level.
pub fn defToBitmap(bytes: []const u8, n: usize, words: []u64) LevelError!usize {
    var bw: BitWriter = .{ .words = words };
    var pos: usize = 0;
    var done: usize = 0;
    var present: usize = 0;
    while (done < n) {
        // An empty run ends the stream as it does `decode`'s.
        const run = try nextLevelRun(bytes, &pos) orelse return error.LevelCountMismatch;
        const take = @min(n - done, run.count);
        if (run.rle) {
            bw.fill(run.value == 1, take);
            if (run.value == 1) present += take;
        } else {
            const take_bytes = take / 8 + @intFromBool(take % 8 != 0);
            if (take_bytes > bytes.len - pos) return error.CorruptLevels;
            present += bw.copy(bytes[pos..], take);
            // A run cut short by `n` is the last: its unread groups must still be in the stream (`decodeLevels`).
            const unread_groups = run.count / 8 - take_bytes;
            if (take < run.count and unread_groups > bytes.len - pos - take_bytes) return error.CorruptLevels;
            pos += take_bytes;
        }
        done += take;
    }
    bw.finish();
    return present;
}

/// One run header of a width-1 level stream, with `HybridRleDecoder.readNextRun`'s errors: a bad varint, a missing or
/// out-of-width RLE value, and a group count past the address space are corrupt. Null for an empty run, or at the
/// stream's end.
fn nextLevelRun(bytes: []const u8, pos: *usize) LevelError!?struct { rle: bool, value: u1, count: usize } {
    if (pos.* >= bytes.len) return null;
    const header = readUleb128(bytes[pos.*..]) catch return error.CorruptLevels;
    pos.* += header.len;
    const count = std.math.cast(usize, header.value >> 1) orelse return error.CorruptLevels;
    if (header.value & 1 == 0) {
        if (pos.* >= bytes.len) return error.CorruptLevels;
        const value = bytes[pos.*];
        pos.* += 1;
        if (value > 1) return error.CorruptLevels;
        return if (count == 0) null else .{ .rle = true, .value = @intCast(value), .count = count };
    }
    const values = std.math.mul(usize, count, 8) catch return error.CorruptLevels;
    return if (count == 0) null else .{ .rle = false, .value = 0, .count = values };
}

/// Appends bits to a bitmap in whole-word stores: `acc` holds the `nbits` low bits of word `w` not yet stored.
const BitWriter = struct {
    words: []u64,
    w: usize = 0,
    acc: u64 = 0,
    nbits: u32 = 0,

    /// Append `k` (1..64) bits; `x` has none above them.
    inline fn put(self: *BitWriter, x: u64, k: u32) void {
        self.acc |= x << @intCast(self.nbits);
        const t = self.nbits + k;
        if (t < 64) {
            self.nbits = t;
            return;
        }
        self.words[self.w] = self.acc;
        self.w += 1;
        self.acc = if (self.nbits == 0) 0 else x >> @intCast(64 - self.nbits);
        self.nbits = t - 64;
    }

    /// `len` copies of one bit: up to the word boundary, then whole words, then the rest held.
    fn fill(self: *BitWriter, one: bool, len: usize) void {
        const ones: u64 = if (one) ~@as(u64, 0) else 0;
        var left = len;
        if (left == 0) return;
        if (self.nbits != 0) {
            const t: u32 = @intCast(@min(left, 64 - self.nbits));
            self.put(ones >> @intCast(64 - t), t);
            left -= t;
            if (left == 0) return;
        }
        @memset(self.words[self.w..][0 .. left / 64], ones);
        self.w += left / 64;
        const r: u32 = @intCast(left % 64);
        if (r != 0) {
            self.acc = ones >> @intCast(64 - r);
            self.nbits = r;
        }
    }

    /// `n` bits from byte-aligned `src` (at least `n / 8` bytes, rounded up), and their popcount from the same loads.
    fn copy(self: *BitWriter, src: []const u8, n: usize) usize {
        var pop: usize = 0;
        const whole = n / 64;
        const dst = self.words[self.w..][0..whole];
        if (self.nbits == 0) {
            for (dst, 0..) |*d, j| {
                d.* = std.mem.readInt(u64, src[j * 8 ..][0..8], .little);
                pop += @popCount(d.*);
            }
        } else {
            // The destination is mid-word: each source word lands across two, one shift apart.
            const s: u6 = @intCast(self.nbits);
            const rs: u6 = @intCast(64 - self.nbits);
            for (dst, 0..) |*d, j| {
                const x = std.mem.readInt(u64, src[j * 8 ..][0..8], .little);
                d.* = self.acc | (x << s);
                self.acc = x >> rs;
                pop += @popCount(x);
            }
        }
        self.w += whole;
        const r: u32 = @intCast(n % 64);
        if (r != 0) {
            var buf: [8]u8 = @splat(0);
            const tail = src[whole * 8 ..][0 .. r / 8 + @intFromBool(r % 8 != 0)];
            @memcpy(buf[0..tail.len], tail);
            const x = std.mem.readInt(u64, &buf, .little) & ((@as(u64, 1) << @intCast(r)) - 1);
            pop += @popCount(x);
            self.put(x, r);
        }
        return pop;
    }

    fn finish(self: *BitWriter) void {
        if (self.nbits != 0) self.words[self.w] = self.acc;
    }
};

/// Bits set in `[off, off + n)` of `words`.
pub fn countBits(words: []const u64, off: usize, n: usize) usize {
    if (n == 0) return 0;
    const first = off / 64;
    const last = (off + n - 1) / 64;
    const lo = ~@as(u64, 0) << @intCast(off % 64);
    const hi = ~@as(u64, 0) >> @intCast(63 - (off + n - 1) % 64);
    if (first == last) return @popCount(words[first] & lo & hi);
    var count: usize = @popCount(words[first] & lo);
    count += @popCount(words[last] & hi);
    for (words[first + 1 .. last]) |w| count += @popCount(w);
    return count;
}

/// Bits `[off, off + out.len)` of `words` as levels 0 and 1, for callers holding the `[]u32` level contract. A span of
/// all-present or all-null words is a fill, as the run stream writes an RLE run, so a page of long runs costs no more
/// as bits than as runs: each further word of the same bit is checked and stored in one pass, 64 levels in register
/// stores (`@memset` came out as one 4-byte store a level on aarch64, 0.35 ns a level against the runs' 0.09).
pub fn bitsToLevels(out: []u32, words: []const u64, off: usize) void {
    const ones: @Vector(16, u32) = @splat(1);
    const zeros: @Vector(16, u32) = @splat(0);
    var i: usize = 0;
    while (i < out.len) {
        const bit = off + i;
        const take = @min(64 - bit % 64, out.len - i);
        const all: u64 = if (take == 64) ~@as(u64, 0) else (@as(u64, 1) << @intCast(take)) - 1;
        const w = (words[bit / 64] >> @intCast(bit % 64)) & all;
        if (w == 0 or w == all) {
            const same: u64 = if (w == 0) 0 else ~@as(u64, 0);
            const fill = if (w == 0) zeros else ones;
            @memset(out[i..][0..take], @intFromBool(w != 0));
            i += take;
            // The span now ends on a word boundary.
            while (out.len - i >= 64 and words[(off + i) / 64] == same) : (i += 64) {
                inline for (0..4) |k| out[i + 16 * k ..][0..16].* = fill;
            }
            continue;
        }
        var j: usize = 0;
        while (j + 16 <= take) : (j += 16) {
            const m: @Vector(16, bool) = @bitCast(@as(u16, @truncate(w >> @intCast(j))));
            out[i + j ..][0..16].* = @select(u32, m, ones, zeros);
        }
        while (j < take) : (j += 1) out[i + j] = @intCast((w >> @intCast(j)) & 1);
        i += take;
    }
}

/// RLE-encoded BOOLEAN values (encoding == RLE). Boolean data is the
/// hybrid RLE/bit-packed stream at a fixed bit-width of 1; a `1` bit is
/// `true`. The 4-byte little-endian length prefix that precedes the
/// stream in a data page is stripped by the caller — `bytes` here is the
/// raw RLE stream only. Thin streaming adapter over `HybridRleDecoder`
/// that emits `bool` rather than `u32`.
pub const BooleanRleDecoder = struct {
    inner: HybridRleDecoder,

    pub fn init(bytes: []const u8) BooleanRleDecoder {
        return .{ .inner = HybridRleDecoder.init(bytes, 1) };
    }

    pub fn decode(self: *BooleanRleDecoder, dest: []bool) Error!usize {
        var written: usize = 0;
        var buf: [256]u32 = undefined;
        while (written < dest.len) {
            const want = @min(buf.len, dest.len - written);
            const got = try self.inner.decode(buf[0..want]);
            if (got == 0) break;
            for (0..got) |i| dest[written + i] = (buf[i] != 0);
            written += got;
        }
        return written;
    }
};

const cpu = @import("builtin").cpu;
const shuffle_bytes = switch (cpu.arch) {
    .x86_64 => std.Target.x86.featureSetHas(cpu.features, .avx2),
    .aarch64 => cpu.arch.endian() == .little and std.Target.aarch64.featureSetHas(cpu.features, .neon),
    else => false,
};

/// Eight values occupy exactly bw bytes. Put the bytes touching each value at the bottom of its little-endian
/// lane. The load reaches at most seven bytes beyond the group, within the caller's padding.
inline fn unpackEight(comptime bw: u8, src: []const u8, mask: u32) @Vector(8, u32) {
    const n = if (bw <= 8) 8 else 16;
    const bytes: @Vector(n, u8) = src[0..n].*;
    comptime var pick: [32]i32 = @splat(-1);
    comptime var shifts: [8]u5 = undefined;
    inline for (0..8) |i| {
        shifts[i] = i * bw % 8;
        inline for (0..(shifts[i] + bw + 7) / 8) |j| pick[i * 4 + j] = i * bw / 8 + j;
    }
    const words: @Vector(8, u32) = @bitCast(@shuffle(u8, bytes, @as(@Vector(n, u8), @splat(0)), pick));
    return (words >> shifts) & @as(@Vector(8, u32), @splat(mask));
}

/// Whole groups only, with eight readable bytes after the last group.
inline fn unpackFastFixed(
    comptime bw: u8,
    mask: u32,
    src: []const u8,
    src_off: usize,
    dest: []u32,
) void {
    unpackFastFixedWith(shuffle_bytes and bw <= 16, bw, mask, src, src_off, dest);
}

inline fn unpackFastFixedWith(
    comptime use_shuffle: bool,
    comptime bw: u8,
    mask: u32,
    src: []const u8,
    src_off: usize,
    dest: []u32,
) void {
    if (use_shuffle and bw <= 16) {
        std.debug.assert(dest.len % 8 == 0);
        var at = src_off;
        for (0..dest.len / 8) |group| {
            dest[group * 8 ..][0..8].* = unpackEight(bw, src[at..], mask);
            at += bw;
        }
        return;
    }
    var i: usize = 0;
    while (i + 32 <= dest.len) : (i += 32) {
        const batch_start_byte = src_off + (i * @as(usize, bw)) / 8;
        inline for (0..32) |k| {
            const start_bit: usize = k * bw;
            const byte_off = start_bit / 8;
            const bit_off: u6 = @intCast(start_bit % 8);
            const word = readLe(u64, src[batch_start_byte + byte_off ..][0..8]);
            dest[i + k] = @as(u32, @intCast((word >> bit_off) & mask));
        }
    }
    // Tail: 0..31 values. Same stateless arithmetic.
    while (i < dest.len) : (i += 1) {
        const start_bit = src_off * 8 + i * @as(usize, bw);
        const byte_off = start_bit / 8;
        const bit_off: u6 = @intCast(start_bit % 8);
        const word = readLe(u64, src[byte_off..][0..8]);
        dest[i] = @as(u32, @intCast((word >> bit_off) & mask));
    }
}

// ============================================================
// Encoder
// ============================================================

/// Encode `values` using the RLE/bit-packed-hybrid scheme.
///
/// A run of equal values is an RLE run once its header and value cost fewer bytes than packing it would
/// (`rleMinRun`), or when it is 8 or more and ends the stream, so an all-present page of levels stays the one RLE
/// run the readers' O(1) check looks for. Everything between RLE runs is bit-packed in whole groups of 8. The fewer
/// than 8 values left before the next RLE run either complete one more group, taking that run's first values (or
/// zero padding at the stream's end, the one place the format allows it), or go out as short RLE runs, whichever is
/// smaller. Writing them as one-value runs instead made width-1 definition levels at 10% nulls 2.2x Arrow's size and
/// 2x slower to read. Output is what `HybridRleDecoder.decode(.., bit_width)` roundtrips.
pub fn encode(arena: std.mem.Allocator, values: []const u32, bit_width: u8) std.mem.Allocator.Error![]u8 {
    return encodeRuns(arena, values, bit_width, max_run_groups);
}

/// The most groups of 8 one bit-packed run may hold: a run represents at most 2^31-1 values, its padding included
/// (parquet-format 2.14.0, RLE/bit-packing hybrid, rule 3).
const max_run_groups: usize = std.math.maxInt(i32) / 8;

/// `encode`, with bit-packed runs split at `max_groups` groups, so tests can reach the limit with small inputs.
fn encodeRuns(
    arena: std.mem.Allocator,
    values: []const u32,
    bit_width: u8,
    max_groups: usize,
) std.mem.Allocator.Error![]u8 {
    std.debug.assert(bit_width <= 32 and max_groups > 0);
    if (bit_width == 0 or values.len == 0) return &.{};
    // Written straight into a buffer sized for the worst case (an RLE run per value: header + value bytes, plus a
    // padded group) instead of a byte append per output byte.
    const value_bytes: usize = (bit_width + 7) / 8;
    const cap = values.len * (2 + value_bytes) + values.len * bit_width / 8 + bit_width + 64;
    const out = try arena.alloc(u8, cap);
    const min_run = rleMinRun(bit_width);
    var o: usize = 0;
    var i: usize = 0;
    const n = values.len;
    while (i < n) {
        const end = runEnd(values, i);
        if (end - i >= min_run or (end == n and end - i >= 8)) {
            o = putRleRun(out, o, values[i], end - i, value_bytes);
            i = end;
            continue;
        }
        const j = nextRleRun(values, end, min_run);
        const groups = (j - i) / 8;
        const rest = values[i + groups * 8 .. j];
        if (rest.len > 0 and bit_width + @intFromBool(groups == 0) < shortRunsBytes(rest, value_bytes)) {
            const take = @min(n - i, (groups + 1) * 8);
            o = putBitPackedRuns(out, o, values[i..][0..take], groups + 1, bit_width, max_groups);
            i += take;
            continue;
        }
        if (groups > 0) o = putBitPackedRuns(out, o, values[i..][0 .. groups * 8], groups, bit_width, max_groups);
        var k = i + groups * 8;
        while (k < j) {
            const e = @min(runEnd(values, k), j);
            o = putRleRun(out, o, values[k], e - k, value_bytes);
            k = e;
        }
        i = j;
    }
    // Shrunk to what was written, so callers may free it with its own length (in place on an arena).
    return arena.realloc(out, o);
}

/// The shortest run worth an RLE run between packed values: its header and value, plus the header of the packed
/// run resuming after it, against its values packed. Width 1 takes 25 values; width 4 and wider, the format's 8.
fn rleMinRun(bit_width: u8) usize {
    const value_bytes: usize = (bit_width + 7) / 8;
    return @max(8, 8 * (2 + value_bytes) / bit_width + 1);
}

/// Bytes `values` (fewer than 8) take as RLE runs, one per run of equal values.
fn shortRunsBytes(values: []const u32, value_bytes: usize) usize {
    var runs: usize = 1;
    for (values[1..], values[0 .. values.len - 1]) |b, a| runs += @intFromBool(a != b);
    return runs * (1 + value_bytes);
}

/// The first run start `s >= from` (`values[from - 1]` differing from `values[from]`, or `from` 0) that `encode`
/// writes as an RLE run, or `values.len`.
fn nextRleRun(values: []const u32, from: usize, min_run: usize) usize {
    var s = nextLongRun(values, from);
    while (s < values.len) {
        const e = runEnd(values, s);
        if (e - s >= min_run or e == values.len) return s;
        s = nextLongRun(values, e);
    }
    return values.len;
}

/// The first `s >= from` where `values[s..s+8]` are all equal, or `values.len`. Each step compares 64 positions with
/// their successors into a bit mask (with 16 more for lookahead); a run of 8 starts where 7 consecutive bits are set.
fn nextLongRun(values: []const u32, from: usize) usize {
    const n = values.len;
    var p = from;
    while (p + 8 <= n) {
        if (p + 81 > n) {
            // Too close to the end for a full window: scalar.
            while (p + 8 <= n) : (p += 1) {
                if (runEnd(values, p) - p >= 8) return p;
            }
            return n;
        }
        var m: u128 = 0;
        inline for (0..5) |c| {
            const a: @Vector(16, u32) = values[p + c * 16 ..][0..16].*;
            const b: @Vector(16, u32) = values[p + c * 16 + 1 ..][0..16].*;
            const eq: u16 = @bitCast(a == b);
            m |= @as(u128, eq) << (c * 16);
        }
        // Bit k: values[p+k] == values[p+k+1]; a run of 8 at p+k needs bits k..k+6.
        const q = m & (m >> 1) & (m >> 2) & (m >> 3) & (m >> 4) & (m >> 5) & (m >> 6);
        const lo: u64 = @truncate(q);
        if (lo != 0) return p + @ctz(lo);
        p += 64;
    }
    return n;
}

/// End of the maximal run of `values[start]`'s value that starts at `start`: 16 values compared per step.
fn runEnd(values: []const u32, start: usize) usize {
    const L = 16;
    const x = values[start];
    if (start + 1 >= values.len or values[start + 1] != x) return start + 1;
    var k = start + 1;
    const splat: @Vector(L, u32) = @splat(x);
    while (k + L <= values.len) : (k += L) {
        const v: @Vector(L, u32) = values[k..][0..L].*;
        const ne: u16 = @bitCast(v != splat);
        if (ne != 0) return k + @ctz(ne);
    }
    while (k < values.len and values[k] == x) : (k += 1) {}
    return k;
}

fn putUleb128(out: []u8, o: usize, value: u64) usize {
    var v = value;
    var p = o;
    while (true) {
        var b: u8 = @truncate(v & 0x7f);
        v >>= 7;
        if (v != 0) b |= 0x80;
        out[p] = b;
        p += 1;
        if (v == 0) return p;
    }
}

fn putRleRun(out: []u8, o: usize, value: u32, count: usize, value_bytes: usize) usize {
    var p = putUleb128(out, o, @as(u64, count) << 1);
    for (0..value_bytes) |b| {
        out[p] = @truncate(value >> @intCast(b * 8));
        p += 1;
    }
    return p;
}

/// `putBitPackedRun` as runs of at most `max_groups` groups. Only the last group may be padded, so it ends the last
/// run.
fn putBitPackedRuns(out: []u8, o: usize, values: []const u32, groups: usize, bit_width: u8, max_groups: usize) usize {
    var p = o;
    var rest = values;
    var left = groups;
    while (left > max_groups) : (left -= max_groups) {
        p = putBitPackedRun(out, p, rest[0 .. max_groups * 8], max_groups, bit_width);
        rest = rest[max_groups * 8 ..];
    }
    return putBitPackedRun(out, p, rest, left, bit_width);
}

/// `values` bit-packed LSB-first as `groups` groups of 8, zero-padded past its end (at most the last group), through
/// a 128-bit accumulator drained 8 bytes at a time. The buffer's slack covers the 8-byte stores past the last whole
/// byte.
fn putBitPackedRun(out: []u8, o: usize, values: []const u32, groups: usize, bit_width: u8) usize {
    std.debug.assert(values.len <= groups * 8 and values.len + 8 > groups * 8);
    const p0 = putUleb128(out, o, (@as(u64, groups) << 1) | 1);
    const mask: u64 = if (bit_width == 32) 0xffff_ffff else (@as(u64, 1) << @intCast(bit_width)) - 1;
    var acc: u128 = 0;
    var bits: u32 = 0;
    var p = p0;
    for (values) |v| {
        acc |= @as(u128, v & mask) << @intCast(bits);
        bits += bit_width;
        if (bits >= 64) {
            std.mem.writeInt(u64, out[p..][0..8], @truncate(acc), .little);
            p += 8;
            acc >>= 64;
            bits -= 64;
        }
    }
    // The rest of the last group: what the accumulator holds, then zeros. A group is `bit_width` whole bytes.
    const end = p0 + groups * bit_width;
    while (p < end) : (p += 1) {
        out[p] = @truncate(acc);
        acc >>= 8;
    }
    return p;
}

// ============================================================
// Tests
// ============================================================

const testing = std.testing;

test "packed groups match scalar extraction at every width, unaligned and at page end" {
    @setEvalBranchQuota(10_000);
    var rng: std.Random.DefaultPrng = .init(789);
    var bytes: [16 + 1 + 33 * 32 + 9]u8 = undefined;
    var want: [33 * 8]u32 = undefined;
    var got: [33 * 8]u32 = undefined;
    var shuf_out: [33 * 8]u32 = undefined;
    var old_out: [33 * 8]u32 = undefined;
    inline for (1..33) |width| {
        const bw: u8 = @intCast(width);
        const mask = @as(u32, std.math.maxInt(u32)) >> @as(u5, @intCast(32 - width));
        for ([_]usize{ 1, 5, 33 }) |groups| {
            const count = groups * 8;
            for (0..16) |start| {
                rng.random().bytes(&bytes);
                bytes[start] = @intCast((groups << 1) | 1);
                const end = start + 1 + groups * width;
                for (want[0..count], 0..) |*v, i| {
                    const bit = i * width;
                    const word = readLe(u64, bytes[start + 1 + bit / 8 ..][0..8]);
                    v.* = @as(u32, @truncate(word >> @intCast(bit % 8))) & mask;
                }
                if (comptime bw <= 16) {
                    unpackFastFixedWith(true, bw, mask, bytes[0 .. end + 8], start + 1, shuf_out[0..count]);
                    unpackFastFixedWith(false, bw, mask, bytes[0 .. end + 8], start + 1, old_out[0..count]);
                    try testing.expectEqualSlices(u32, want[0..count], shuf_out[0..count]);
                    try testing.expectEqualSlices(u32, want[0..count], old_out[0..count]);
                }
                for (0..10) |trail| {
                    var d = HybridRleDecoder.init(bytes[start .. end + trail], bw);
                    try testing.expectEqual(count, try d.decode(got[0..count]));
                    try testing.expectEqualSlices(u32, want[0..count], got[0..count]);
                }
                // Partial-group decode exercising bp_carry across 3 + 11 + remainder.
                var pd = HybridRleDecoder.init(bytes[start..end], bw);
                const p0 = try pd.decode(got[0..3]);
                const p1 = if (count > 3) try pd.decode(got[3..@min(count, 14)]) else 0;
                const p2 = if (count > 14) try pd.decode(got[14..count]) else 0;
                try testing.expectEqual(count, p0 + p1 + p2);
                try testing.expectEqualSlices(u32, want[0..count], got[0..count]);
                var short = HybridRleDecoder.init(bytes[start .. end - 1], bw);
                try testing.expectError(error.UnexpectedEndOfStream, short.decode(got[0..count]));
            }
        }
    }
}

test "packed groups never read past the checked end across guard page at widths 1..16" {
    if (comptime @import("builtin").os.tag != .linux) return;
    const linux = std.os.linux;
    const posix = std.posix;
    const page_size: usize = std.heap.pageSize();
    const map = try posix.mmap(
        null,
        page_size * 2,
        .{ .READ = true, .WRITE = true },
        .{ .TYPE = .PRIVATE, .ANONYMOUS = true },
        -1,
        0,
    );
    defer posix.munmap(map);
    try testing.expectEqual(.SUCCESS, linux.errno(linux.mprotect(map.ptr + page_size, page_size, .{})));

    var rng: std.Random.DefaultPrng = .init(4242);
    var want: [33 * 8]u32 = undefined;
    var got: [33 * 8]u32 = undefined;
    for (1..17) |width| {
        const bw: u8 = @intCast(width);
        const mask = (@as(u32, 1) << @intCast(width)) - 1;
        for ([_]usize{ 1, 5, 33 }) |groups| {
            const count = groups * 8;
            const run_len = 1 + groups * width;
            for (0..9) |trail| {
                const start = page_size - (run_len + trail);
                const slice = map[start..page_size];
                rng.random().bytes(slice);
                slice[0] = @intCast((groups << 1) | 1);
                for (want[0..count], 0..) |*v, i| {
                    const bit = i * width;
                    var raw: u64 = 0;
                    const base = 1 + bit / 8;
                    const take = @min(8, run_len - base);
                    for (0..take) |j| raw |= @as(u64, slice[base + j]) << @intCast(j * 8);
                    v.* = @as(u32, @truncate(raw >> @intCast(bit % 8))) & mask;
                }
                var d = HybridRleDecoder.init(slice, bw);
                try testing.expectEqual(count, try d.decode(got[0..count]));
                try testing.expectEqualSlices(u32, want[0..count], got[0..count]);
            }
        }
    }
}

test "a long bit-packed run ending the stream decodes in one call" {
    // Level decoding asks for a whole page at once. A run this close to the end of the bytes takes the padded
    // slow path, which used to assume at most 1024 bytes (256 values at bw 32) and overran its stack pad.
    const n = 2048; // 256 groups at bw 8: 2048 bytes
    var bytes: [3 + n]u8 = undefined;
    // header = (groups << 1) | 1 = 513 as ULEB128
    bytes[0] = 0x81;
    bytes[1] = 0x04;
    for (0..n) |i| bytes[2 + i] = @truncate(i *% 7);
    var dec = HybridRleDecoder.init(bytes[0 .. 2 + n], 8);
    var out: [n]u32 = undefined;
    try std.testing.expectEqual(@as(usize, n), try dec.decode(&out));
    for (out, 0..) |v, i| try std.testing.expectEqual(@as(u32, @as(u8, @truncate(i *% 7))), v);
}

test "bit width 32 and hostile run headers are handled, not trapped on" {
    // 32 is a legal width; its mask used to be built with a shift that doesn't fit a u5.
    var dec = HybridRleDecoder.init(&[_]u8{ 0x06, 0xff, 0xff, 0xff, 0xff }, 32); // RLE run of 3 x 0xffffffff
    var out: [3]u32 = undefined;
    try std.testing.expectEqual(@as(usize, 3), try dec.decode(&out));
    try std.testing.expectEqual(@as(u32, 0xffff_ffff), out[2]);

    // Eleven continuation bytes: longer than any u64 varint.
    var overlong = HybridRleDecoder.init(&[_]u8{ 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01 }, 4);
    try std.testing.expectError(error.UnexpectedEndOfStream, overlong.decode(&out));

    // A run header of 2^64 used to wrap to an empty RLE run and decode on from the bytes after it.
    var wrapped = HybridRleDecoder.init(&(@as([9]u8, @splat(0x80)) ++ [_]u8{ 0x02, 0x00, 0x02, 0x01 }), 4);
    try std.testing.expectError(error.UnexpectedEndOfStream, wrapped.decode(out[0..1]));

    // A bit-packed header whose group count times 8 overflows usize.
    var huge = HybridRleDecoder.init(&[_]u8{ 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01 }, 4);
    try std.testing.expectError(error.UnexpectedEndOfStream, huge.decode(&out));
}

test "BooleanRleDecoder decodes a bit-width-1 RLE run" {
    // RLE run header: count<<1 | 0 = (5<<1)=10 (varint 0x0A), value byte 0x01.
    // Then a bit-packed group: header (1<<1)|1 = 3 (0x03), one byte 0b00000010
    // → 8 values LSB-first: 0,1,0,0,0,0,0,0.
    const bytes = [_]u8{ 0x0A, 0x01, 0x03, 0x02 };
    var d = BooleanRleDecoder.init(&bytes);
    var out: [13]bool = undefined;
    const n = try d.decode(&out);
    try std.testing.expectEqual(@as(usize, 13), n);
    try std.testing.expectEqualSlices(bool, &.{
        true, true, true, true, true, // RLE run of 5 ones
        false, true, false, false, false, false, false, false, // bit-packed 8
    }, &out);
}

test "bit_width=0 outputs all zeros" {
    var dec = HybridRleDecoder.init(&[_]u8{}, 0);
    var out: [10]u32 = undefined;
    const n = try dec.decode(&out);
    try testing.expectEqual(@as(usize, 10), n);
    for (out) |v| try testing.expectEqual(@as(u32, 0), v);
}

test "single RLE run of length 5, bit_width=4" {
    // header: count=5, kind=0 (RLE) → header = (5 << 1) | 0 = 10 = 0x0a
    // value: bit_width=4, ceil(4/8)=1 byte → 7
    const bytes = [_]u8{ 0x0a, 0x07 };
    var dec = HybridRleDecoder.init(&bytes, 4);
    var out: [8]u32 = undefined;
    const n = try dec.decode(&out);
    try testing.expectEqual(@as(usize, 5), n);
    for (out[0..5]) |v| try testing.expectEqual(@as(u32, 7), v);
}

test "regression: a level run claiming bit-packed groups past its stream is refused, not read short" {
    var out: [16]u32 = undefined;
    // Two groups at width 1, as a writer writes them, then one byte flipped to claim 127.
    const whole = [_]u8{ (2 << 1) | 1, 0b1011_0110, 0b0000_0001 };
    try decodeLevels(&whole, 1, &out);
    try std.testing.expectEqualSlices(u32, &.{ 0, 1, 1, 0, 1, 1, 0, 1, 1, 0, 0, 0, 0, 0, 0, 0 }, &out);
    const claims = [_]u8{ 0xff, 0x01, 0b1011_0110, 0b0000_0001 };
    try std.testing.expectError(error.CorruptLevels, decodeLevels(&claims, 1, &out));
    // Fewer levels than the run holds, all of it written: still a whole stream.
    try decodeLevels(&whole, 1, out[0..13]);
}

test "regression: an RLE run value wider than the bit width is refused, not masked" {
    // bit_width=3: 0xFF has bits past the width. Masked it read as 7, a dictionary index the run never named.
    // header: count=2, kind=0 → 0x04
    const bytes = [_]u8{ 0x04, 0xff };
    var dec = HybridRleDecoder.init(&bytes, 3);
    var out: [4]u32 = undefined;
    try testing.expectError(error.CorruptRleValue, dec.decode(&out));
    const fits = [_]u8{ 0x04, 0x07 };
    var ok = HybridRleDecoder.init(&fits, 3);
    try testing.expectEqual(@as(usize, 2), try ok.decode(&out));
    try testing.expectEqualSlices(u32, &.{ 7, 7 }, out[0..2]);
}

test "single bit-packed run, 1 group of 8, bit_width=3" {
    // header: groups=1, kind=1 → (1 << 1) | 1 = 3 = 0x03
    // body: 1 group × 3 bytes = 3 bytes encoding 8 values of 3 bits each.
    // Values 0..7 packed LSB-first:
    //   v0=0 (3 bits), v1=1 (3 bits), v2=2 (3 bits) = 0b010_001_000 = 0x88
    //   v3=3, v4=4, v5=5 = 0b101_100_011 = ...
    // It's easier to compute by packing manually:
    //   bits 0..2  = 0b000  (v0=0)
    //   bits 3..5  = 0b001  (v1=1)
    //   bits 6..8  = 0b010  (v2=2)
    //   bits 9..11 = 0b011  (v3=3)
    //   bits 12..14= 0b100  (v4=4)
    //   bits 15..17= 0b101  (v5=5)
    //   bits 18..20= 0b110  (v6=6)
    //   bits 21..23= 0b111  (v7=7)
    // Concatenated LSB-first: 111_110_101_100_011_010_001_000
    // That's a 24-bit number: 0xFAC688 reading as MSB-first; we need bytes
    // little-endian:
    //   byte 0 = bits 0..7   = 0b01_010_001_000 → take low 8: 0b01001000 = 0x88
    // Wait, easier: build the u24 then split.
    var packed_val: u64 = 0;
    var bit_pos: u6 = 0;
    var i: u32 = 0;
    while (i < 8) : (i += 1) {
        packed_val |= @as(u64, i) << @intCast(bit_pos);
        bit_pos += 3;
    }
    // packed_val now has 24 bits worth of payload.
    var bytes: [4]u8 = undefined;
    bytes[0] = 0x03; // header: 1 group, bit-packed
    bytes[1] = @truncate(packed_val);
    bytes[2] = @truncate(packed_val >> 8);
    bytes[3] = @truncate(packed_val >> 16);

    var dec = HybridRleDecoder.init(bytes[0..4], 3);
    var out: [8]u32 = undefined;
    const n = try dec.decode(&out);
    try testing.expectEqual(@as(usize, 8), n);
    for (out, 0..) |v, idx| {
        try testing.expectEqual(@as(u32, @intCast(idx)), v);
    }
}

test "mixed RLE then bit-packed run" {
    // Run 1: RLE, count=4, bit_width=2, value=3 → header=0x08, body=0x03
    // Run 2: bit-packed, 1 group=8 values bw=2: each value 2 bits.
    //   Pack v=0..7 mod 4 → 0,1,2,3,0,1,2,3 in 2 bits each.
    //   bits LSB→MSB: 00 01 10 11 00 01 10 11
    //   byte 0: bits 0..7 = 11_10_01_00 = 0xE4
    //   byte 1: bits 8..15= 11_10_01_00 = 0xE4
    // Header: groups=1 → (1<<1)|1 = 3 = 0x03
    const bytes = [_]u8{ 0x08, 0x03, 0x03, 0xe4, 0xe4 };
    var dec = HybridRleDecoder.init(&bytes, 2);
    var out: [12]u32 = undefined;
    const n = try dec.decode(&out);
    try testing.expectEqual(@as(usize, 12), n);
    // First 4 are RLE 3
    for (out[0..4]) |v| try testing.expectEqual(@as(u32, 3), v);
    // Next 8 are 0,1,2,3,0,1,2,3
    const expected = [_]u32{ 0, 1, 2, 3, 0, 1, 2, 3 };
    try testing.expectEqualSlices(u32, &expected, out[4..12]);
}

test "decode in two calls preserves run state" {
    // RLE run of 6 values=9, bit_width=4
    // header = (6 << 1) | 0 = 12 = 0x0c
    // value byte = 9
    const bytes = [_]u8{ 0x0c, 0x09 };
    var dec = HybridRleDecoder.init(&bytes, 4);
    var out: [3]u32 = undefined;

    const n1 = try dec.decode(&out);
    try testing.expectEqual(@as(usize, 3), n1);
    for (out) |v| try testing.expectEqual(@as(u32, 9), v);

    const n2 = try dec.decode(&out);
    try testing.expectEqual(@as(usize, 3), n2);
    for (out) |v| try testing.expectEqual(@as(u32, 9), v);

    const n3 = try dec.decode(&out);
    try testing.expectEqual(@as(usize, 0), n3);
}

test "wide bit_width=12 RLE value spans two bytes" {
    // bit_width=12 → ceil(12/8)=2 bytes for RLE value
    // value = 0xABC = 2748, low 12 bits.
    // RLE bytes LE: 0xBC, 0x0A (since 0x0ABC LE = BC 0A)
    // header: count=3, RLE → (3<<1)|0 = 6 = 0x06
    const bytes = [_]u8{ 0x06, 0xbc, 0x0a };
    var dec = HybridRleDecoder.init(&bytes, 12);
    var out: [3]u32 = undefined;
    const n = try dec.decode(&out);
    try testing.expectEqual(@as(usize, 3), n);
    for (out) |v| try testing.expectEqual(@as(u32, 0xABC), v);
}

test "exhausted stream returns 0" {
    var dec = HybridRleDecoder.init(&[_]u8{}, 4);
    var out: [4]u32 = undefined;
    const n = try dec.decode(&out);
    try testing.expectEqual(@as(usize, 0), n);
}

test "large single bit-packed run at bw=15, decoded in 256-chunks" {
    // Reproduces the shape from a real-world wide-table production
    // parquet:
    //   - bit_width = 15 (dict has 16384..32768 entries)
    //   - one large single bit-packed run (no RLE breaks)
    //   - decoded in 256-value chunks the way rle_dict.Decoder calls
    //     HybridRleDecoder
    //
    // Real-world case discovered 2026-05-12: a DOUBLE column dict-
    // encoded with bit_width=15 and 122,880 values per page produced
    // systematically-wrong values, ~7% off the correct sum. Per-RG
    // round-trips through smaller pages were correct; only the large
    // single-page run shape broke. This test pins the shape so
    // regressions can't slip back in.
    const arena = testing.allocator;
    const N: usize = 122880;
    const bw: u8 = 15;

    // Pseudo-random indices in [0, 2^15 - 1]. Random distribution
    // ensures no RLE-eligible runs ≥ 8, so the encoder emits a single
    // bit-packed run, the shape most sensitive to cross-call drift.
    const values = try arena.alloc(u32, N);
    defer arena.free(values);
    var rng: u64 = 0xfeedfacecafebeef;
    for (values) |*v| {
        rng = rng *% 6364136223846793005 +% 1442695040888963407;
        v.* = @intCast((rng >> 32) & 0x7FFF); // 15-bit mask
    }

    const encoded = try encode(arena, values, bw);
    defer arena.free(encoded);

    var dec = HybridRleDecoder.init(encoded, bw);
    const out = try arena.alloc(u32, N);
    defer arena.free(out);

    // Decode in 256-value chunks — exactly how rle_dict.Decoder
    // calls HybridRleDecoder. State persistence across calls is
    // the load-bearing invariant.
    var written: usize = 0;
    while (written < N) {
        const want = @min(@as(usize, 256), N - written);
        const n = try dec.decode(out[written .. written + want]);
        if (n == 0) break;
        written += n;
    }
    try testing.expectEqual(N, written);

    var mismatches: usize = 0;
    var first_bad: usize = N;
    for (values, out, 0..) |expected, actual, i| {
        if (expected != actual) {
            if (first_bad == N) first_bad = i;
            mismatches += 1;
        }
    }
    if (mismatches > 0) {
        std.debug.print(
            "\nbw=15 large run: {d} / {d} mismatches; first at idx={d} expected={d} got={d}\n",
            .{ mismatches, N, first_bad, values[first_bad], out[first_bad] },
        );
    }
    try testing.expectEqual(@as(usize, 0), mismatches);
}

test "bw=15 mixed RLE+bit-packed runs decoded in 256-chunks" {
    // Large dictionary-index streams often alternate repeated default
    // values with varied stretches. That produces mixed RLE and
    // bit-packed runs, which stresses both carry handling and cross-call
    // alignment.
    const arena = testing.allocator;
    const N: usize = 122880;
    const bw: u8 = 15;

    // Build the value sequence: blocks of [16 random values] then
    // [256 repeated zeros], repeating. The zeros block is RLE-eligible
    // (≥8 same), the random block is bit-packed (multiple of 8).
    const values = try arena.alloc(u32, N);
    defer arena.free(values);
    var rng: u64 = 0xfeedfacecafebeef;
    var i: usize = 0;
    while (i < N) {
        // Bit-packed block of 16 random 15-bit indices.
        const bp_end = @min(i + 16, N);
        while (i < bp_end) : (i += 1) {
            rng = rng *% 6364136223846793005 +% 1442695040888963407;
            values[i] = @intCast((rng >> 32) & 0x7FFF);
        }
        // RLE block of 256 zeros.
        const rle_end = @min(i + 256, N);
        while (i < rle_end) : (i += 1) values[i] = 0;
    }

    const encoded = try encode(arena, values, bw);
    defer arena.free(encoded);

    var dec = HybridRleDecoder.init(encoded, bw);
    const out = try arena.alloc(u32, N);
    defer arena.free(out);

    // Decode in 256-value chunks (matches rle_dict.Decoder's pattern).
    var written: usize = 0;
    while (written < N) {
        const want = @min(@as(usize, 256), N - written);
        const n = try dec.decode(out[written .. written + want]);
        if (n == 0) break;
        written += n;
    }
    try testing.expectEqual(N, written);

    var mismatches: usize = 0;
    var first_bad: usize = N;
    for (values, out, 0..) |expected, actual, k| {
        if (expected != actual) {
            if (first_bad == N) first_bad = k;
            mismatches += 1;
        }
    }
    if (mismatches > 0) {
        std.debug.print(
            "\nbw=15 mixed: {d} / {d} mismatches; first at idx={d} expected={d} got={d}\n",
            .{ mismatches, N, first_bad, values[first_bad], out[first_bad] },
        );
        // Show a few surrounding rows to see the drift pattern.
        const lo = if (first_bad > 4) first_bad - 4 else 0;
        const hi = @min(first_bad + 8, N);
        var k = lo;
        while (k < hi) : (k += 1) {
            const mark: u8 = if (values[k] != out[k]) '*' else ' ';
            std.debug.print("  {c} idx={d:>5} expected={d:>5} got={d:>5}\n", .{ mark, k, values[k], out[k] });
        }
    }
    try testing.expectEqual(@as(usize, 0), mismatches);
}

test "encode all-1s def levels for 1000 rows roundtrips" {
    const arena = testing.allocator;
    const values = try arena.alloc(u32, 1000);
    defer arena.free(values);
    @memset(values, 1);

    const encoded = try encode(arena, values, 1);
    defer arena.free(encoded);

    // RLE single-run encoding: ULEB128(2000) is 2 bytes (2000 = 0x7d0
    // → 0xd0 0x0f), plus 1 value byte = 3 bytes total.
    try testing.expectEqual(@as(usize, 3), encoded.len);

    var dec = HybridRleDecoder.init(encoded, 1);
    var out: [1000]u32 = undefined;
    const n = try dec.decode(&out);
    try testing.expectEqual(@as(usize, 1000), n);
    for (out) |v| try testing.expectEqual(@as(u32, 1), v);
}

test "encode mixed values roundtrips" {
    const arena = testing.allocator;
    // 100 ones, then 0,1,0,1,0,1,0,1, then 50 zeros — exercises
    // RLE → bit-packed → RLE transitions.
    var values: std.ArrayList(u32) = .empty;
    defer values.deinit(arena);
    for (0..100) |_| try values.append(arena, 1);
    for (0..8) |i| try values.append(arena, @as(u32, @intCast(i & 1)));
    for (0..50) |_| try values.append(arena, 0);

    const encoded = try encode(arena, values.items, 1);
    defer arena.free(encoded);

    var dec = HybridRleDecoder.init(encoded, 1);
    const out = try arena.alloc(u32, values.items.len);
    defer arena.free(out);
    const n = try dec.decode(out);
    try testing.expectEqual(values.items.len, n);
    try testing.expectEqualSlices(u32, values.items, out);
}

test "encode bit_width=4 mixed values roundtrips" {
    const arena = testing.allocator;
    const values = [_]u32{ 0, 5, 12, 7, 7, 7, 7, 7, 7, 7, 7, 7, 3, 14, 1, 0 };
    const encoded = try encode(arena, &values, 4);
    defer arena.free(encoded);

    var dec = HybridRleDecoder.init(encoded, 4);
    var out: [16]u32 = undefined;
    const n = try dec.decode(&out);
    try testing.expectEqual(@as(usize, 16), n);
    try testing.expectEqualSlices(u32, &values, &out);
}

test "encode empty input produces empty output" {
    const arena = testing.allocator;
    const encoded = try encode(arena, &.{}, 1);
    defer arena.free(encoded);
    try testing.expectEqual(@as(usize, 0), encoded.len);
}

test "encode bit_width=0 produces empty output" {
    const arena = testing.allocator;
    const values = [_]u32{ 0, 0, 0, 0 };
    const encoded = try encode(arena, &values, 0);
    defer arena.free(encoded);
    try testing.expectEqual(@as(usize, 0), encoded.len);
}

test "encode roundtrips random runs at every width with spec-valid runs, padding only the last group" {
    var prng = std.Random.DefaultPrng.init(0x81e);
    const r = prng.random();
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    for (0..3000) |iter| {
        _ = arena_state.reset(.retain_capacity);
        const bw: u8 = @intCast(1 + r.uintLessThan(u8, 32));
        const n = r.uintLessThan(usize, if (iter % 10 == 0) 5000 else 200);
        const vals = try a.alloc(u32, n);
        const maxv: u64 = (@as(u64, 1) << @intCast(bw)) - 1;
        var k: usize = 0;
        while (k < n) {
            const run = 1 + r.uintLessThan(usize, if (r.boolean()) 3 else 40);
            const v: u32 = @intCast(r.uintAtMost(u64, @min(maxv, if (r.boolean()) 3 else maxv)));
            var m: usize = 0;
            while (m < run and k < n) : (m += 1) {
                vals[k] = v;
                k += 1;
            }
        }
        const bytes = try encode(a, vals, bw);
        const out = try a.alloc(u32, n);
        var dec = HybridRleDecoder.init(bytes, bw);
        try testing.expectEqual(n, try dec.decode(out));
        try testing.expectEqualSlices(u32, vals, out);
        // The runs cover exactly the values, bar a last bit-packed group's padding; each run ends in its bytes.
        var walk = HybridRleDecoder.init(bytes, bw);
        var covered: usize = 0;
        while (walk.pos < bytes.len) {
            try testing.expect(covered < n);
            try walk.readNextRun();
            try testing.expect(walk.remaining_in_run > 0);
            covered += walk.remaining_in_run;
            if (!walk.in_rle) walk.pos += walk.remaining_in_run / 8 * bw;
            try testing.expect(walk.pos <= bytes.len);
            if (covered > n) try testing.expect(!walk.in_rle and covered - n < 8 and walk.pos == bytes.len);
        }
        try testing.expect(covered >= n);
    }
}

test "regression: encode splits bit-packed runs at the format's run-length limit, padding included" {
    // The limit: the most whole groups whose values, padding included, stay within 2^31-1.
    try testing.expect(max_run_groups * 8 <= std.math.maxInt(i32) and (max_run_groups + 1) * 8 > std.math.maxInt(i32));
    var prng = std.Random.DefaultPrng.init(0x3172);
    const r = prng.random();
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    for (1..6) |max_groups| for (0..400) |iter| {
        _ = arena_state.reset(.retain_capacity);
        const bw: u8 = @intCast(1 + r.uintLessThan(u8, 32));
        // Lengths at the limit and around it (`max_groups` stands in for `max_run_groups`, scaled down), then random.
        const n = if (iter < 20) max_groups * 8 - 1 + iter else r.uintLessThan(usize, 300);
        const vals = try a.alloc(u32, n);
        const maxv: u32 = @intCast((@as(u64, 1) << @intCast(bw)) - 1);
        // Alternating values, so long stretches pack, now and then a run long enough for RLE.
        var k: usize = 0;
        while (k < n) {
            const run: usize = if (iter >= 20 and r.uintLessThan(u8, 8) == 0) 30 else 1;
            for (0..@min(run, n - k)) |_| {
                vals[k] = if (k % 2 == 0) 0 else maxv;
                k += 1;
            }
        }
        const bytes = try encodeRuns(a, vals, bw, max_groups);
        const out = try a.alloc(u32, n);
        var dec = HybridRleDecoder.init(bytes, bw);
        try testing.expectEqual(n, try dec.decode(out));
        try testing.expectEqualSlices(u32, vals, out);
        var walk = HybridRleDecoder.init(bytes, bw);
        var covered: usize = 0;
        while (walk.pos < bytes.len) {
            try walk.readNextRun();
            if (!walk.in_rle) {
                try testing.expect(walk.remaining_in_run <= max_groups * 8);
                walk.pos += walk.remaining_in_run / 8 * bw;
            }
            covered += walk.remaining_in_run;
            if (covered > n) try testing.expect(!walk.in_rle and covered - n < 8 and walk.pos == bytes.len);
        }
        try testing.expect(covered >= n);
    };
}

test "encode packs width-1 levels with scattered nulls tighter than one-value runs did" {
    var prng = std.Random.DefaultPrng.init(0x10);
    const r = prng.random();
    const levels = try testing.allocator.alloc(u32, 20_000);
    defer testing.allocator.free(levels);
    for ([_]f64{ 0.01, 0.1, 0.5, 0.9, 0.99 }) |p_null| {
        for (levels) |*l| l.* = @intFromBool(r.float(f64) >= p_null);
        const bytes = try encode(testing.allocator, levels, 1);
        defer testing.allocator.free(bytes);
        // One-value runs for the leftovers took 0.33 bytes a level at 10% and 90% nulls; Arrow's writer takes 0.15.
        try testing.expect(bytes.len * 100 < levels.len * 14);
        const out = try testing.allocator.alloc(u32, levels.len);
        defer testing.allocator.free(out);
        try decodeLevels(bytes, 1, out);
        try testing.expectEqualSlices(u32, levels, out);
    }
}

test "regression: decodeLevels refuses a level past its maximum, whatever the bound's width" {
    var out: [8]u32 = undefined;
    // One RLE run of eight 3s at width 2: the most a maximum of 2 encodes in, and one past it.
    const run3 = [_]u8{ 8 << 1, 3 };
    try std.testing.expectError(error.LevelOutOfRange, decodeLevels(&run3, 2, &out));
    const run2 = [_]u8{ 8 << 1, 2 };
    try decodeLevels(&run2, 2, &out);
    try std.testing.expectEqualSlices(u32, &.{ 2, 2, 2, 2, 2, 2, 2, 2 }, &out);
    // At a bound of 2^k - 1 every value the width holds is in range.
    try decodeLevels(&run3, 3, &out);
    try std.testing.expect(levelsWithin(&.{ 0, 1, 5, 2 }, 5) and !levelsWithin(&.{ 0, 6, 1 }, 5));
    var many: [100]u32 = @splat(4);
    try std.testing.expect(levelsWithin(&many, 4));
    many[97] = 5;
    try std.testing.expect(!levelsWithin(&many, 4) and !levelsWithin(&many, 2));
    try std.testing.expectError(error.LevelCountMismatch, decodeLevels(&run2, 2, &many));
}

test "run-counted levels match expanded validation and error precedence" {
    var prng = std.Random.DefaultPrng.init(0x739d187a);
    const random = prng.random();
    var bytes: [32]u8 = undefined;
    var out: [64]u32 = undefined;
    for (0..5000) |_| {
        random.bytes(&bytes);
        const n = random.uintLessThan(usize, out.len + 1);
        const len = random.uintLessThan(usize, bytes.len + 1);
        const max = random.uintLessThan(u32, 16);
        try compareLevelCount(bytes[0..len], max, out[0..n]);
    }
    // Earlier out-of-range values lose to later corruption / short streams; a zero run ends decoding.
    for ([_][]const u8{ &.{ 2, 3, 2 }, &.{ 2, 3 }, &.{ 5, 0, 0 }, &.{ 0, 0, 2, 1 } }) |encoded|
        try compareLevelCount(encoded, 2, out[0..2]);
    // Trailing bytes after the requested RLE prefix remain ignored, matching decodeLevels.
    try compareLevelCount(&.{ 2, 1, 255 }, 1, out[0..1]);
}

fn compareLevelCount(bytes: []const u8, max: u32, out: []u32) !void {
    const width: u8 = if (max == 0) 0 else @intCast(32 - @clz(max));
    var stream = HybridRleDecoder.init(bytes, width);
    const expected = decodeLevels(bytes, max, out);
    const counted = stream.countPresentLevels(max, out.len);
    if (expected) |_| {
        var present: usize = 0;
        for (out) |v| present += @intFromBool(v == max);
        try std.testing.expectEqual(present, try counted);
    } else |want_error| {
        if (counted) |_| {
            return error.TestExpectedError;
        } else |got_error| {
            try std.testing.expectEqual(want_error, got_error);
        }
    }
}

test "run-counted levels keep packed carry across arbitrary consumer windows" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var levels: [1543]u32 = undefined;
    for (&levels, 0..) |*v, i| v.* = if (i < 700) 1 else if (i < 1300) 0 else @intCast(i % 2);
    const encoded = try encode(a, &levels, 1);
    for ([_]usize{ 1, 3, 63, 64, 129, 512 }) |size| {
        var stream = HybridRleDecoder.init(encoded, 1);
        var off: usize = 0;
        while (off < levels.len) {
            const n = @min(size, levels.len - off);
            var present: usize = 0;
            for (levels[off..][0..n]) |v| present += v;
            try std.testing.expectEqual(present, try stream.countPresentLevels(1, n));
            off += n;
        }
    }
}

test "level run admission is encoded-byte based and leaves packed pages to decodeLevels" {
    try std.testing.expect(HybridRleDecoder.preferLevelRuns(&.{ 128, 1, 1, 128, 1, 0 }, 1, 128));
    try std.testing.expect(!HybridRleDecoder.preferLevelRuns(&.{ 3, 0xff }, 1, 8));
    try std.testing.expect(!HybridRleDecoder.preferLevelRuns(&.{ 5, 0xff }, 1, 8));
    try std.testing.expect(!HybridRleDecoder.preferLevelRuns(&.{ 0, 0, 128, 1, 1 }, 1, 64));
    // A packed opening followed by a long run also admits: the decision is not restricted to the first header.
    try std.testing.expect(HybridRleDecoder.preferLevelRuns(&.{ 3, 0xaa, 128, 1, 1 }, 1, 72));
}

/// A width-1 level stream of `n` levels or so: written by `encode` from random levels, or random runs (RLE and
/// bit-packed, of any length) that `encode` would never write.
fn randomLevelStreamForTest(a: std.mem.Allocator, rnd: std.Random, n: usize) ![]u8 {
    if (rnd.boolean()) {
        const levels = try a.alloc(u32, n);
        const p_null = rnd.float(f64);
        const clustered = rnd.boolean();
        var cur: u32 = 1;
        for (levels) |*l| {
            if (clustered) {
                if (rnd.float(f64) < 0.02) cur ^= 1;
                l.* = cur;
            } else l.* = @intFromBool(rnd.float(f64) >= p_null);
        }
        return encode(a, levels, 1);
    }
    var out: std.ArrayList(u8) = .empty;
    var covered: usize = 0;
    var header: [10]u8 = undefined;
    while (covered < n) {
        if (rnd.boolean()) {
            const count = 1 + rnd.uintLessThan(usize, 300);
            try out.appendSlice(a, header[0..putUleb128(&header, 0, @as(u64, count) << 1)]);
            try out.append(a, rnd.uintLessThan(u8, 2));
            covered += count;
        } else {
            const groups = 1 + rnd.uintLessThan(usize, 40);
            try out.appendSlice(a, header[0..putUleb128(&header, 0, (@as(u64, groups) << 1) | 1)]);
            for (0..groups) |_| try out.append(a, rnd.int(u8));
            covered += groups * 8;
        }
    }
    return out.items;
}

test "bitsToLevels reads long runs as decodeLevels does, from any bit offset, across whole-word fills" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    var prng = std.Random.DefaultPrng.init(0xf111);
    const rnd = prng.random();
    for (0..600) |iter| {
        _ = arena_state.reset(.retain_capacity);
        const a = arena_state.allocator();
        const n = rnd.uintLessThan(usize, 8000);
        // Runs up to many words long, between short runs and scattered stretches, so fills start and end mid-word.
        const levels = try a.alloc(u32, n);
        var i: usize = 0;
        while (i < n) {
            const len = @min(n - i, switch (rnd.uintLessThan(u8, 4)) {
                0 => 1 + rnd.uintLessThan(usize, 8),
                1 => 1 + rnd.uintLessThan(usize, 200),
                else => 1 + rnd.uintLessThan(usize, 3000),
            });
            const scattered = iter % 5 == 0 and rnd.uintLessThan(u8, 4) == 0;
            const v: u32 = rnd.uintLessThan(u32, 2);
            for (levels[i..][0..len]) |*l| l.* = if (scattered) rnd.uintLessThan(u32, 2) else v;
            i += len;
        }
        const stream = try encode(a, levels, 1);
        const expected = try a.alloc(u32, n);
        try decodeLevels(stream, 1, expected);
        try testing.expectEqualSlices(u32, levels, expected);
        const words = try a.alloc(u64, bitmapWords(n));
        _ = try defToBitmap(stream, n, words);
        for (0..6) |_| {
            const off = rnd.uintAtMost(usize, n);
            const len = rnd.uintAtMost(usize, n - off);
            const back = try a.alloc(u32, len);
            @memset(back, 7);
            bitsToLevels(back, words, off);
            try testing.expectEqualSlices(u32, expected[off..][0..len], back);
        }
    }
}

test "defToBitmap matches decodeLevels on random and corrupted streams, errors in order" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    var prng = std.Random.DefaultPrng.init(0x1e7e1);
    const rnd = prng.random();
    for (0..4000) |_| {
        _ = arena_state.reset(.retain_capacity);
        const a = arena_state.allocator();
        const n = rnd.uintLessThan(usize, 3000);
        var stream = try a.dupe(u8, try randomLevelStreamForTest(a, rnd, n));
        // A third of the cases damage the stream: truncated, a byte changed, an empty run spliced in, or more levels
        // asked for than it holds.
        var want = n;
        switch (rnd.uintLessThan(u8, 12)) {
            0 => if (stream.len > 0) {
                stream = stream[0..rnd.uintLessThan(usize, stream.len)];
            },
            1 => if (stream.len > 0) {
                stream[rnd.uintLessThan(usize, stream.len)] = rnd.int(u8);
            },
            2 => {
                const at = rnd.uintLessThan(usize, stream.len + 1);
                const empty: []const u8 = if (rnd.boolean()) &.{ 0, 1 } else &.{1};
                stream = try std.mem.concat(a, u8, &.{ stream[0..at], empty, stream[at..] });
            },
            3 => want = n + 1 + rnd.uintLessThan(usize, 20),
            else => {},
        }
        const levels = try a.alloc(u32, want);
        const expected = decodeLevels(stream, 1, levels);
        const words = try a.alloc(u64, bitmapWords(want));
        const got = defToBitmap(stream, want, words);
        if (expected) |_| {
            var present: usize = 0;
            for (levels) |l| present += l;
            try testing.expectEqual(present, try got);
            // Any window, at any bit offset, reads back as the levels.
            for (0..4) |_| {
                const off = rnd.uintAtMost(usize, want);
                const len = rnd.uintAtMost(usize, want - off);
                var window_present: usize = 0;
                for (levels[off..][0..len]) |l| window_present += l;
                try testing.expectEqual(window_present, countBits(words, off, len));
                const back = try a.alloc(u32, len);
                bitsToLevels(back, words, off);
                try testing.expectEqualSlices(u32, levels[off..][0..len], back);
            }
        } else |err| try testing.expectError(err, got);
    }
}

test "hybrid_rle: what comes after values that were skipped is what comes after them decoded" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var prng: std.Random.DefaultPrng = .init(t.random_seed);
    const r = prng.random();
    for (0..400) |round| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const width: u8 = @intCast(round % 33);
        const most: u32 = if (width == 0) 0 else @as(u32, std.math.maxInt(u32)) >> @intCast(32 - width);
        const values = try a.alloc(u32, r.intRangeAtMost(usize, 1, 3000));
        var at: usize = 0;
        while (at < values.len) {
            // Runs and none, in turn.
            const n = @min(values.len - at, r.intRangeAtMost(usize, 1, 200));
            const same = r.intRangeAtMost(u32, 0, most);
            const run = r.boolean();
            for (values[at..][0..n]) |*v| v.* = if (run) same else r.intRangeAtMost(u32, 0, most);
            at += n;
        }
        const bytes = try encode(a, values, width);
        var d: HybridRleDecoder = .init(bytes, width);
        const got = try a.alloc(u32, values.len);
        at = 0;
        while (at < values.len) {
            const n = @min(values.len - at, r.uintAtMost(usize, if (r.boolean()) 10 else 700));
            if (r.boolean()) {
                try t.expectEqual(n, try d.skip(n));
            } else {
                try t.expectEqual(n, try d.decode(got[0..n]));
                try t.expectEqualSlices(u32, values[at..][0..n], got[0..n]);
            }
            at += n;
        }
        if (width == 0) continue;
        // Past the end there is nothing but what fills up the last group.
        try t.expect(try d.skip(100) < 8);
        // One that is cut off is no other than for `decode`.
        d = .init(bytes[0 .. bytes.len - 1], width);
        var same: HybridRleDecoder = .init(bytes[0 .. bytes.len - 1], width);
        const want = same.decode(got);
        const skipped = d.skip(got.len);
        try t.expectEqual(if (want) |_| null else |err| @as(?anyerror, err), if (skipped) |_| null else |err| @as(?anyerror, err));
        if (want) |n| try t.expectEqual(n, try skipped) else |_| {}
    }
}

test "hybrid_rle: final bit-packed group cut short after its last real value still decodes" {
    const t = std.testing;
    var rng: std.Random.DefaultPrng = .init(9001);
    const r = rng.random();
    for ([_]u8{ 2, 3, 7, 8, 9, 13, 32 }) |bw| {
        const mask: u32 = if (bw == 32) std.math.maxInt(u32) else (@as(u32, 1) << @intCast(bw)) - 1;
        for (1..8) |tail| {
            const count = 16 + tail;
            var want: [24]u32 = @splat(0);
            for (want[0..count]) |*v| v.* = r.int(u32) & mask;
            var full_buf: [1 + 3 * 32]u8 = undefined;
            const full_len = putBitPackedRun(&full_buf, 0, want[0..count], 3, bw);
            // Cut off trailing bytes beyond the last real value in the final group (arrow2 / Polars 0.19).
            const pad_tail = @as(usize, bw) - (tail * @as(usize, bw) + 7) / 8;
            if (pad_tail == 0) continue;
            const cut = full_buf[0 .. full_len - pad_tail];

            // All at once, by 1, by 5, and with skip.
            for ([_]usize{ count, 1, 5 }) |step| {
                var d = HybridRleDecoder.init(cut, bw);
                var got: [24]u32 = undefined;
                var at: usize = 0;
                while (at < count) {
                    const n = @min(step, count - at);
                    try t.expectEqual(n, try d.decode(got[at..][0..n]));
                    at += n;
                }
                try t.expectEqualSlices(u32, want[0..count], got[0..count]);
                // Past the backed values, EOF (0), never unbacked garbage.
                var extra: [8]u32 = undefined;
                const backed = @min(8, (((tail * @as(usize, bw) + 7) / 8) * 8) / bw);
                try t.expectEqual(backed - tail, try d.decode(&extra));
                try t.expectEqual(@as(usize, 0), try d.decode(&extra));
            }
            var sd = HybridRleDecoder.init(cut, bw);
            try t.expectEqual(count, try sd.skip(count));

            // One byte short of `tail` values must still fail.
            var too_short = HybridRleDecoder.init(cut[0 .. cut.len - 1], bw);
            var out: [24]u32 = undefined;
            try t.expectError(error.UnexpectedEndOfStream, too_short.decode(out[0..count]));

            // Claiming another full group past the end must still fail.
            var bad_hdr = try t.allocator.dupe(u8, cut);
            defer t.allocator.free(bad_hdr);
            bad_hdr[0] = (4 << 1) | 1; // 4 groups instead of 3
            var bad = HybridRleDecoder.init(bad_hdr, bw);
            try t.expectError(error.UnexpectedEndOfStream, bad.decode(out[0..count]));
        }
    }
}
