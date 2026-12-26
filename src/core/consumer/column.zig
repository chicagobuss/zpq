const std = @import("std");
const profile = @import("../../profile.zig");
const int96_mod = @import("../parquet/int96.zig");
const metadata = @import("../parquet/metadata.zig");
const sourceBytes = @import("types.zig").sourceBytes;
const chunkArgs = @import("types.zig").chunkArgs;
const decimal_mod = @import("../parquet/decimal.zig");
const page_mod = @import("../parquet/page.zig");
const invariant = @import("../invariant.zig");
const enterChunk = @import("types.zig").enterChunk;
const schema = @import("../schema.zig");
const column_view = @import("../parquet/column_view.zig");
const column_mod = @import("../parquet/column.zig");
const RGSrc = @import("types.zig").RGSrc;
const DecodeOptions = column_mod.DecodeOptions;
const DecodeScratch = column_mod.DecodeScratch;

/// A decoded column must describe exactly its row group's rows: a flat column one value per row, a repeated one
/// `num_rows` record starts (repetition level 0), the first entry among them. Filters, the selection vector and the
/// output aggregator all walk every column against `num_rows`, so a chunk whose counts or levels disagree is corrupt.
/// O(1) for flat columns; a pass over the levels for repeated ones.
pub fn checkRowShape(col: column_view.Column, num_rows: usize) error{ColumnRowCountMismatch}!void {
    switch (col) {
        inline else => |c| {
            if (c.rep_levels) |rl| {
                if (rl.len > 0 and rl[0] != 0) return error.ColumnRowCountMismatch;
                var starts: usize = 0;
                for (rl) |r| starts += @intFromBool(r == 0);
                if (starts != num_rows) return error.ColumnRowCountMismatch;
            } else if (c.rowCount() != num_rows) return error.ColumnRowCountMismatch;
            if (c.def_levels) |dl| if (dl.len != c.rowCount()) return error.ColumnRowCountMismatch;
        },
    }
}

/// One uncompressed page: header + body.
/// Slice the source page-index bytes for a chunk out of `src.bytes`,
/// accounting for `byte_origin` (the buffer may start partway into the
/// file). Null when the index isn't present in the fetched bytes.
pub fn originSlice(src: RGSrc, file_off: i64, len: i32) ?[]const u8 {
    if (file_off < 0 or len < 0) return null;
    const fo: u64 = @intCast(file_off);
    if (fo < src.byte_origin) return null;
    const buf_off: usize = @intCast(fo - src.byte_origin);
    const l: usize = @intCast(len);
    if (buf_off + l > src.bytes.len) return null;
    return src.bytes[buf_off .. buf_off + l];
}

/// A chunk's page index resolved against the filter: which pages to skip,
/// which the filter matches in full, and where each page lies.
pub const PruningInfo = struct {
    locations: []const schema.PageLocation,
    page_is_skipped: []const bool,
    page_is_always_match: []const bool,
    dictionary_page_offset: ?i64,
    chunk_file_offset: i64,
    col_index: schema.ColumnIndex,
    /// Decode only these rows, in order, into a column of their total length (`compactRows`).
    keep: ?[]const RowRange = null,
};

/// Rows `lo..hi` of a row group.
pub const RowRange = @import("../row_subgroups.zig").Range;

pub fn defaultVal(comptime T: type) T {
    return switch (T) {
        i32, i64 => 0,
        f32, f64 => 0.0,
        bool => false,
        []const u8 => "",
        else => unreachable,
    };
}

/// `decodeWithReaderPruned` for just the rows of `keep` (sorted, disjoint, one value per row): pages with no kept row
/// are skipped unread, the others decode into a page-sized scratch and their kept rows are copied out in order. The
/// result has one entry per kept row and never zero-fills the rows it leaves out.
/// Whether a data page of rows `start..end` is passed unread by the reader's row gate (`DecodeOptions.row_gate`).
fn gatedOut(comptime T: type, reader: *const column_mod.ColumnChunkReader(T), start: usize, end: usize) bool {
    const gate = reader.gate orelse return false;
    return !gate.anyInRange(@min(start, gate.len), @min(end, gate.len));
}

fn decodeKeptRows(
    comptime T: type,
    arena: std.mem.Allocator,
    reader: *column_mod.ColumnChunkReader(T),
    levels: schema.Levels,
    num_leaves: usize,
    prune: PruningInfo,
    keep: []const RowRange,
) !column_view.ColumnT(T) {
    if (levels.max_rep != 0) return error.ShortDecode;
    // The row gate is in compact positions here: decided below per page, never by the reader in row-group rows.
    const gate_kept = reader.gate;
    reader.gate = null;
    var total: usize = 0;
    for (keep) |r| total += r.hi - r.lo;
    reader.value_budget = num_leaves;
    const max_def = levels.max_def;
    const values = try arena.alloc(T, total);
    const def_levels: ?[]u32 = if (max_def > 0) try arena.alloc(u32, total) else null;
    const possible_dict_offset = prune.dictionary_page_offset orelse blk: {
        if (prune.locations.len > 0 and prune.locations[0].offset > prune.chunk_file_offset)
            break :blk prune.chunk_file_offset;
        break :blk null;
    };
    if (possible_dict_offset) |dict_off| _ = try reader.seekAndInstallDictionaryPage(dict_off, prune.chunk_file_offset);
    for (prune.locations) |loc| if (loc.first_row_index > num_leaves) return error.ShortDecode;
    var page_values: []T = &.{};
    var page_def: []u32 = &.{};
    var k: usize = 0; // first range that may meet the current page
    var out: usize = 0; // where range `k`'s rows go
    for (prune.locations, 0..) |loc, pi| {
        const start: usize = @intCast(loc.first_row_index);
        const end: usize = if (pi + 1 < prune.locations.len) @intCast(prune.locations[pi + 1].first_row_index) else num_leaves;
        while (k < keep.len and keep[k].hi <= start) : (k += 1) out += keep[k].hi - keep[k].lo;
        var meets = k < keep.len and keep[k].lo < end;
        if (meets) if (gate_kept) |gate| {
            // Gated by the filter's survivors among the kept rows, in compact positions.
            var any = false;
            var j = k;
            var o = out;
            while (j < keep.len and keep[j].lo < end) : (j += 1) {
                const lo = @max(keep[j].lo, start);
                const hi = @min(keep[j].hi, end);
                const at = o + (lo - keep[j].lo);
                any = any or gate.anyInRange(at, at + (hi - lo));
                if (keep[j].hi > end) break;
                o += keep[j].hi - keep[j].lo;
            }
            if (!any) {
                // The page survived page pruning and the filter then dropped every kept row. Fill those slots and
                // leave `k`/`out` so the next page still lines up. Required columns have no definition levels; a
                // missing slice panics, and writing 0 there would call present defaults null.
                var j2 = k;
                var o2 = out;
                while (j2 < keep.len and keep[j2].lo < end) : (j2 += 1) {
                    const lo = @max(keep[j2].lo, start);
                    const hi = @min(keep[j2].hi, end);
                    const at = o2 + (lo - keep[j2].lo);
                    @memset(values[at..][0 .. hi - lo], defaultVal(T));
                    if (def_levels) |dl| @memset(dl[at..][0 .. hi - lo], 0);
                    if (keep[j2].hi > end) break;
                    o2 += keep[j2].hi - keep[j2].lo;
                }
                meets = false;
            }
        };
        const null_page = pi < prune.col_index.null_pages.items.len and prune.col_index.null_pages.items[pi];
        const always = prune.page_is_always_match[pi] and (!null_page or def_levels != null);
        // A skipped page holds no kept row (pruning deselected its rows); one that did would decode below.
        if (!meets or always) {
            if (meets) {
                // An always-match page stands in for its rows as `decodeWithReaderPruned` fills them.
                const fill: T = if (null_page or T == []const u8 or T == bool) defaultVal(T) else blk: {
                    const encoded_mod = @import("../filter/encoded.zig");
                    break :blk encoded_mod.readFixedLE(T, prune.col_index.min_values.items[pi]) orelse defaultVal(T);
                };
                var j = k;
                var o = out;
                while (j < keep.len and keep[j].lo < end) : (j += 1) {
                    const lo = @max(keep[j].lo, start);
                    const hi = @min(keep[j].hi, end);
                    const at = o + (lo - keep[j].lo);
                    @memset(values[at..][0 .. hi - lo], fill);
                    if (def_levels) |dl| @memset(dl[at..][0 .. hi - lo], if (null_page) 0 else @intCast(max_def));
                    if (keep[j].hi > end) break;
                    o += keep[j].hi - keep[j].lo;
                }
            }
            if (pi + 1 < prune.locations.len) {
                try reader.pages.seekToPage(prune.locations[pi + 1].offset, prune.chunk_file_offset);
            } else reader.pages.pos = reader.pages.chunk.len;
            continue;
        }
        // The row gate counts from this page's first row, which a seek skips to.
        reader.gate_row = start;
        _ = try reader.seekAndInstallPage(loc.offset, prune.chunk_file_offset);
        const want = end - start;
        if (page_values.len < want) {
            page_values = try arena.alloc(T, want);
            if (max_def > 0) page_def = try arena.alloc(u32, want);
        }
        // Null slots keep the default the decoder leaves them at.
        @memset(page_values[0..want], defaultVal(T));
        const n = if (max_def > 0)
            try reader.decodeWithLevels(page_values[0..want], page_def[0..want])
        else
            try reader.decode(page_values[0..want]);
        if (n != want) return error.ShortDecode;
        var j = k;
        var o = out;
        while (j < keep.len and keep[j].lo < end) : (j += 1) {
            const lo = @max(keep[j].lo, start);
            const hi = @min(keep[j].hi, end);
            const at = o + (lo - keep[j].lo);
            @memcpy(values[at..][0 .. hi - lo], page_values[lo - start .. hi - start]);
            if (def_levels) |dl| @memcpy(dl[at..][0 .. hi - lo], page_def[lo - start .. hi - start]);
            if (keep[j].hi > end) break;
            o += keep[j].hi - keep[j].lo;
        }
    }
    return .{
        .values = values,
        .def_levels = def_levels,
        .max_def = @intCast(max_def),
        .rep_levels = null,
        .max_rep = 0,
        .has_nulls = reader.has_nulls,
    };
}

pub fn decodeWithReaderPruned(
    comptime T: type,
    arena: std.mem.Allocator,
    reader: *column_mod.ColumnChunkReader(T),
    levels: schema.Levels,
    num_leaves: usize,
    prune: PruningInfo,
) !column_view.ColumnT(T) {
    if (prune.keep) |keep| return decodeKeptRows(T, arena, reader, levels, num_leaves, prune, keep);
    reader.value_budget = num_leaves;
    const values = try arena.alloc(T, num_leaves);
    @memset(values, defaultVal(T));

    const max_def = levels.max_def;
    const max_rep = levels.max_rep;

    var def_levels: ?[]u32 = null;
    var rep_levels: ?[]u32 = null;

    if (max_rep > 0) {
        def_levels = try arena.alloc(u32, num_leaves);
        @memset(def_levels.?, 0);
        rep_levels = try arena.alloc(u32, num_leaves);
        @memset(rep_levels.?, 0);
    } else if (max_def > 0) {
        // Always materialised on the pruned path, even under
        // `--fast-levels`. The zero-fill is load-bearing here: a page
        // this scan skips keeps def level 0, which is what makes
        // downstream treat its untouched default values as null rather
        // than as real data. Dropping the array would turn skipped
        // pages into present zeros. Pages that ARE decoded still take
        // the cheap all-present path inside `decodePageSlice`.
        def_levels = try arena.alloc(u32, num_leaves);
        @memset(def_levels.?, 0);
    }

    // `dictionary_page_offset` is optional. When it is absent, writers may
    // place a dictionary at `data_page_offset` or put the first data page
    // there. The OffsetIndex distinguishes the observed shapes: a first data
    // page after the chunk start leaves a leading page worth probing, while an
    // equal offset proves there is nothing to install. Do not use the
    // deprecated `ColumnChunk.file_offset`, which is inconsistent across
    // writers. A file that hides a dictionary before an unfetched
    // `data_page_offset` still fails cleanly with DictionaryMissing.
    const possible_dict_offset = prune.dictionary_page_offset orelse blk: {
        if (prune.locations.len > 0 and
            prune.locations[0].offset > prune.chunk_file_offset)
        {
            break :blk prune.chunk_file_offset;
        }
        break :blk null;
    };
    if (possible_dict_offset) |dict_off| {
        _ = try reader.seekAndInstallDictionaryPage(dict_off, prune.chunk_file_offset);
    }

    // Page row starts slice `values`, which is sized from the chunk's value count, not the row group's row count
    // the index was checked against.
    for (prune.locations) |loc| if (loc.first_row_index > num_leaves) return error.ShortDecode;

    // 2. Loop over pages and decode or skip
    for (prune.locations, 0..) |loc, pi| {
        const start: usize = @intCast(loc.first_row_index);
        const end: usize = if (pi + 1 < prune.locations.len) @intCast(prune.locations[pi + 1].first_row_index) else num_leaves;

        const is_skipped = prune.page_is_skipped[pi] or gatedOut(T, reader, start, end);
        // An always-match page stands in for its rows with values that satisfy what the filter proved. On a page
        // the ColumnIndex flags all-null that is `IS NULL`, so its rows must read as absent (definition level 0),
        // not as present copies of the page minimum. A leaf without levels cannot express that: decode instead.
        const null_page = pi < prune.col_index.null_pages.items.len and prune.col_index.null_pages.items[pi];
        const is_always_match = prune.page_is_always_match[pi] and (!null_page or def_levels != null);

        if (is_skipped or is_always_match) {
            if (is_always_match and null_page) {
                @memset(values[start..end], defaultVal(T));
                @memset(def_levels.?[start..end], 0);
            } else if (is_always_match) {
                const min_bytes = prune.col_index.min_values.items[pi];
                const min_v = if (T == []const u8 or T == bool)
                    defaultVal(T)
                else blk: {
                    const encoded_mod = @import("../filter/encoded.zig");
                    break :blk encoded_mod.readFixedLE(T, min_bytes) orelse defaultVal(T);
                };
                @memset(values[start..end], min_v);

                if (def_levels) |dl| {
                    @memset(dl[start..end], @intCast(max_def));
                }
            }

            // Reposition the PageReader past this page
            if (pi + 1 < prune.locations.len) {
                try reader.pages.seekToPage(prune.locations[pi + 1].offset, prune.chunk_file_offset);
            } else {
                reader.pages.pos = reader.pages.chunk.len;
            }
            continue;
        }

        // The row gate counts from this page's first row, which a seek skips to.
        reader.gate_row = start;
        _ = try reader.seekAndInstallPage(loc.offset, prune.chunk_file_offset);

        const want = end - start;
        if (max_rep > 0) {
            const n = try reader.decodeWithRepLevels(values[start..end], def_levels.?[start..end], rep_levels.?[start..end]);
            if (n != want) return error.ShortDecode;
        } else if (max_def > 0) {
            const n = try reader.decodeWithLevels(values[start..end], def_levels.?[start..end]);
            if (n != want) return error.ShortDecode;
        } else {
            const n = try reader.decode(values[start..end]);
            if (n != want) return error.ShortDecode;
        }
    }

    return .{
        .values = values,
        .def_levels = def_levels,
        .max_def = @intCast(max_def),
        .rep_levels = rep_levels,
        .max_rep = @intCast(max_rep),
        .has_nulls = reader.has_nulls,
    };
}

/// Decode an entire column chunk into a `ColumnT(T)` view: values
/// plus def_levels (OPTIONAL) and optionally rep_levels (LIST/MAP).
/// `num_leaves` is the column chunk's `num_values` from metadata
/// (counts LEAVES, not logical rows — for nested cols this can be
/// larger than the RG's row count).
pub fn decodeColumnTPruned(
    comptime T: type,
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    prune: ?PruningInfo,
    decode_options: DecodeOptions,
    scratch: ?*DecodeScratch,
) !column_view.ColumnT(T) {
    var reader = column_mod.ColumnChunkReader(T).initWithOptions(chunk, codec, levels, arena, decode_options, scratch);
    if (prune) |p| {
        return decodeWithReaderPruned(T, arena, &reader, levels, num_leaves, p);
    } else {
        return decodeWithReader(T, &reader, num_leaves);
    }
}

pub fn decodeFloat16ColumnAsF64Pruned(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    prune: ?PruningInfo,
    decode_options: DecodeOptions,
    scratch: ?*DecodeScratch,
) !column_view.ColumnT(f64) {
    const cb = try decodeFlbaColumnPruned(arena, chunk, codec, levels, num_leaves, 2, prune, decode_options, scratch);
    const out = try arena.alloc(f64, cb.values.len);
    @memset(out, 0);
    for (cb.values, 0..) |bytes, i| {
        if (bytes.len >= 2) {
            const bits = std.mem.readInt(u16, bytes[0..2], .little);
            out[i] = @floatCast(@as(f16, @bitCast(bits)));
        }
    }
    return .{
        .values = out,
        .def_levels = cb.def_levels,
        .max_def = cb.max_def,
        .rep_levels = cb.rep_levels,
        .has_nulls = cb.has_nulls,
    };
}

pub fn decodeU32ColumnAsI64Pruned(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    prune: ?PruningInfo,
    decode_options: DecodeOptions,
    scratch: ?*DecodeScratch,
) !column_view.ColumnT(i64) {
    const c32 = try decodeColumnTPruned(i32, arena, chunk, codec, levels, num_leaves, prune, decode_options, scratch);
    const out = try arena.alloc(i64, c32.values.len);
    @memset(out, 0);
    for (c32.values, 0..) |v, i| out[i] = @as(i64, @as(u32, @bitCast(v)));
    return .{
        .values = out,
        .def_levels = c32.def_levels,
        .max_def = c32.max_def,
        .rep_levels = c32.rep_levels,
        .has_nulls = c32.has_nulls,
    };
}

pub fn decodeFlbaColumnPruned(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    type_length: usize,
    prune: ?PruningInfo,
    decode_options: DecodeOptions,
    scratch: ?*DecodeScratch,
) !column_view.ColumnT([]const u8) {
    var reader = column_mod.ColumnChunkReader([]const u8).initWithOptions(
        chunk,
        codec,
        levels,
        arena,
        decode_options,
        scratch,
    );
    reader.type_length = type_length;
    if (prune) |p| {
        return decodeWithReaderPruned([]const u8, arena, &reader, levels, num_leaves, p);
    } else {
        return decodeWithReader([]const u8, &reader, num_leaves);
    }
}

pub fn decodeColumnT(
    comptime T: type,
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
) !column_view.ColumnT(T) {
    return decodeColumnTWithOptions(T, arena, chunk, codec, levels, num_leaves, .{});
}

pub fn decodeColumnTWithOptions(
    comptime T: type,
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    decode_options: DecodeOptions,
) !column_view.ColumnT(T) {
    var reader = column_mod.ColumnChunkReader(T).initWithOptions(chunk, codec, levels, arena, decode_options, null);
    return decodeWithReader(T, &reader, num_leaves);
}

/// Fixed byte width of a FIXED_LEN_BYTE_ARRAY chunk from its file's element
/// (0 if absent). Used to drive `decodeFlbaColumn`.
pub fn flbaWidth(se: ?schema.StoredElement) usize {
    if (se) |s| if (s.element.type_length) |t| return @intCast(t);
    return 0;
}

/// Decode a FLOAT16 column (FIXED_LEN_BYTE_ARRAY(2), IEEE half) into the f64
/// lane: each 2-byte little-endian half → `f16` → `f64`. Mirrors the decimal
/// path so float16 flows through numeric agg/filter/expr.
pub fn decodeFloat16ColumnAsF64(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    decode_options: DecodeOptions,
) !column_view.ColumnT(f64) {
    const cb = try decodeFlbaColumnWithOptions(arena, chunk, codec, levels, num_leaves, 2, decode_options);
    const out = try arena.alloc(f64, cb.values.len);
    for (cb.values, 0..) |bytes, i| {
        if (bytes.len >= 2) {
            const bits = std.mem.readInt(u16, bytes[0..2], .little);
            out[i] = @floatCast(@as(f16, @bitCast(bits)));
        } else {
            out[i] = 0;
        }
    }
    return .{
        .values = out,
        .def_levels = cb.def_levels,
        .max_def = cb.max_def,
        .rep_levels = cb.rep_levels,
        .has_nulls = cb.has_nulls,
    };
}

/// FIXED_LEN_BYTE_ARRAY columns decode to raw fixed-width `[]const u8` slices
/// (no per-value length prefix). `type_length` is the column's fixed byte width
/// from its SchemaElement. Decimal-FLBA has its own f64 path (decimal.zig); this
/// is the raw-bytes path — UUID / Float16 / fixed binary.
pub fn decodeFlbaColumn(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    type_length: usize,
) !column_view.ColumnT([]const u8) {
    return decodeFlbaColumnWithOptions(arena, chunk, codec, levels, num_leaves, type_length, .{});
}

pub fn decodeFlbaColumnWithOptions(
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    type_length: usize,
    decode_options: DecodeOptions,
) !column_view.ColumnT([]const u8) {
    var reader = column_mod.ColumnChunkReader([]const u8).initWithOptions(
        chunk,
        codec,
        levels,
        arena,
        decode_options,
        null,
    );
    reader.type_length = type_length;
    return decodeWithReader([]const u8, &reader, num_leaves);
}

fn decodeWithReader(
    comptime T: type,
    reader: *column_mod.ColumnChunkReader(T),
    num_leaves: usize,
) !column_view.ColumnT(T) {
    const leaves = try reader.readAll(num_leaves);
    return .{
        .values = leaves.values,
        .def_levels = leaves.def_levels,
        .max_def = @intCast(reader.levels.max_def),
        .rep_levels = leaves.rep_levels,
        .max_rep = @intCast(reader.levels.max_rep),
        .has_nulls = leaves.has_nulls,
    };
}

test "checkRowShape ties flat and repeated columns to the row count" {
    const testing = std.testing;
    try checkRowShape(.{ .i32 = .{ .values = &.{ 1, 2, 3 } } }, 3);
    try testing.expectError(error.ColumnRowCountMismatch, checkRowShape(.{ .i32 = .{ .values = &.{ 1, 2 } } }, 3));
    // Repeated: three records, the second holding two entries.
    const rep = column_view.Column{ .i32 = .{
        .values = &.{ 1, 2, 3, 4 },
        .def_levels = &.{ 1, 1, 1, 1 },
        .max_def = 1,
        .rep_levels = &.{ 0, 0, 1, 0 },
        .max_rep = 1,
    } };
    try checkRowShape(rep, 3);
    try testing.expectError(error.ColumnRowCountMismatch, checkRowShape(rep, 4));
    const no_start = column_view.Column{ .i32 = .{ .values = &.{1}, .rep_levels = &.{1}, .max_rep = 1 } };
    try testing.expectError(error.ColumnRowCountMismatch, checkRowShape(no_start, 1));
}

pub fn valuesCol(comptime T: type, v: anytype, levels: schema.Levels) column_view.ColumnT(T) {
    return .{
        .values = v.values,
        .def_levels = v.def_levels,
        .max_def = @intCast(levels.max_def),
        .has_nulls = v.has_nulls,
    };
}

pub fn codedCol(comptime T: type, c: anytype, dict: []const T, levels: schema.Levels) column_view.ColumnT(T) {
    return .{
        .values = &.{},
        .codes = c.codes,
        .dict = dict,
        .def_levels = c.def_levels,
        .max_def = @intCast(levels.max_def),
        .has_nulls = c.has_nulls,
    };
}

/// Decode one DECIMAL column's chunk to unscaled i128 integers (the
/// lossless output lane). Re-derives the chunk window the same way the
/// batch-decode loop does. Caller guarantees the column is an
/// INT32/INT64-backed decimal.
/// Leaf `ci`'s DECIMAL kind, or null when it is no decimal.
pub fn decimalKind(rg: *const schema.RowGroup, meta: *const schema.FileMetaData, ci: usize) ?decimal_mod.Kind {
    const cm = rg.columns.items[ci].meta_data orelse return null;
    const se = meta.settledSchema(cm.path_in_schema.items) orelse return null;
    return decimal_mod.exactKind(&se);
}

pub fn decodeDecimalI128(
    ra: std.mem.Allocator,
    rg: *const schema.RowGroup,
    meta: *const schema.FileMetaData,
    src: RGSrc,
    kept_ci: usize,
    decode_options_in: DecodeOptions,
) !column_view.ColumnT(i128) {
    enterChunk(rg, kept_ci);
    const cm = rg.columns.items[kept_ci].meta_data orelse return error.ColumnMetaMissing;
    if (meta.widened(cm.path_in_schema.items)) |w| {
        const own = meta.asStored();
        const from = decimal_mod.kindFromSchema(&w.from.element) orelse {
            const ints = try decodeWriteColumn(ra, rg, &own, src, kept_ci, decode_options_in, null);
            const c = try toDecimal(i128, ra, ints, w.from.element, w.to.scale orelse 0);
            return liftLevels(ra, withValues(i128, c, if (c.unscaled) |x| x.i128 else &.{}, &.{}), w.lift);
        };
        const c = try decodeDecimalI128(ra, rg, &own, src, kept_ci, decode_options_in);
        const up = decimal_mod.pow10((w.to.scale orelse 0) - from.scale);
        const exact = try scaleUp(i128, ra, .{ .i128 = c.values }, up, false, c.def_levels, c.max_def);
        return liftLevels(ra, withValues(i128, c, exact, &.{}), w.lift);
    }
    const decode_options = column_mod.chunkOptions(decode_options_in, meta, cm);
    const start: usize = if (cm.dictionary_page_offset) |dp| @intCast(dp) else @intCast(cm.data_page_offset);
    const len: usize = @intCast(cm.total_compressed_size);
    invariant.assert(start >= @as(usize, @intCast(src.byte_origin)));
    const buf_off = start - @as(usize, @intCast(src.byte_origin));
    if (buf_off + len > src.bytes.len) return error.MissingChunkBytes;
    const chunk = src.bytes[buf_off .. buf_off + len];

    const levels = meta.storedLevels(cm.path_in_schema.items);
    const n_leaves: usize = @intCast(cm.num_values);
    const se = meta.storedSchema(cm.path_in_schema.items) orelse return error.SchemaLookupFailed;
    const kind = decimal_mod.exactKind(&se.element) orelse return error.SchemaLookupFailed;
    return decimal_mod.decodeColumnAsI128WithOptions(
        ra,
        chunk,
        cm.codec,
        levels,
        n_leaves,
        kind,
        decode_options,
    );
}

pub fn codedOrValues(
    comptime T: type,
    comptime tag: std.meta.Tag(column_view.Column),
    ra: std.mem.Allocator,
    chunk: []const u8,
    cm: schema.ColumnMetaData,
    levels: schema.Levels,
    n_leaves: usize,
    decode_options: DecodeOptions,
    scratch: ?*DecodeScratch,
) !?column_view.Column {
    const r = (try decodeCodes(T, ra, chunk, cm.codec, levels, n_leaves, decode_options, scratch)) orelse return null;
    return switch (r) {
        .codes => |c| @unionInit(column_view.Column, @tagName(tag), codedCol(T, c, c.dict, levels)),
        .values => |v| @unionInit(column_view.Column, @tagName(tag), valuesCol(T, v, levels)),
    };
}

pub fn decodeCodes(
    comptime T: type,
    ra: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    n_leaves: usize,
    decode_options: DecodeOptions,
    scratch: ?*DecodeScratch,
) !?column_mod.ColumnChunkReader(T).CodedOrValues {
    var reader = column_mod.ColumnChunkReader(T).initWithOptions(chunk, codec, levels, ra, decode_options, scratch);
    return reader.readAllCodes(n_leaves);
}

/// Decode a physical lane shared by output and aggregate consumers; logical conversions stay with their callers.
pub fn decodePhysical(
    ra: std.mem.Allocator,
    chunk: []const u8,
    cm: schema.ColumnMetaData,
    schema_elem: ?schema.StoredElement,
    levels: schema.Levels,
    n_leaves: usize,
    prune_info: ?PruningInfo,
    decode_options: DecodeOptions,
    scratch: ?*DecodeScratch,
) !column_view.Column {
    return switch (cm.type) {
        .INT32 => .{ .i32 = try decodeColumnTPruned(i32, ra, chunk, cm.codec, levels, n_leaves, prune_info, decode_options, scratch) },
        .INT64 => .{ .i64 = try decodeColumnTPruned(
            i64,
            ra,
            chunk,
            cm.codec,
            levels,
            n_leaves,
            prune_info,
            decode_options,
            scratch,
        ) },
        .FLOAT => .{ .f32 = try decodeColumnTPruned(
            f32,
            ra,
            chunk,
            cm.codec,
            levels,
            n_leaves,
            prune_info,
            decode_options,
            scratch,
        ) },
        .DOUBLE => .{ .f64 = try decodeColumnTPruned(
            f64,
            ra,
            chunk,
            cm.codec,
            levels,
            n_leaves,
            prune_info,
            decode_options,
            scratch,
        ) },
        .BYTE_ARRAY => .{ .string = try decodeColumnTPruned(
            []const u8,
            ra,
            chunk,
            cm.codec,
            levels,
            n_leaves,
            prune_info,
            decode_options,
            scratch,
        ) },
        .BOOLEAN => .{ .boolean = try decodeColumnTPruned(
            bool,
            ra,
            chunk,
            cm.codec,
            levels,
            n_leaves,
            prune_info,
            decode_options,
            scratch,
        ) },
        .INT96 => .{ .i64 = try int96_mod.decodeColumnAsI64Nanos(
            ra,
            chunk,
            cm.codec,
            levels,
            n_leaves,
            decode_options.page_bytes_limit,
        ) },
        .FIXED_LEN_BYTE_ARRAY => .{ .string = try decodeFlbaColumnPruned(
            ra,
            chunk,
            cm.codec,
            levels,
            n_leaves,
            flbaWidth(schema_elem),
            prune_info,
            decode_options,
            scratch,
        ) },
    };
}

/// `col`, decoded as its file's own element `w.from` says, with the values of the type its column was settled at
/// (`FileMetaData.widened`, which gives `w`).
pub fn widen(
    a: std.mem.Allocator,
    col: column_view.Column,
    w: schema.FileMetaData.Widened,
) !column_view.Column {
    if (col.levelsOnly()) return col;
    const wide = if (w.converts()) try widenType(a, col, w) else col;
    switch (wide) {
        inline else => |c, tag| return @unionInit(
            column_view.Column,
            @tagName(tag),
            try liftLevels(a, c, w.lift),
        ),
    }
}

/// `c`, read by its file's levels, with the levels of the schema its columns were settled at.
pub fn liftLevels(a: std.mem.Allocator, c: anytype, lift: ?schema.FileMetaData.Lift) !@TypeOf(c) {
    const l = lift orelse return c;
    var out = c;
    out.max_def = l.max_def;
    if (c.def_levels) |levels| {
        const lifted = try a.alloc(u32, levels.len);
        for (lifted, levels) |*o, d| o.* = l.map[d];
        out.def_levels = lifted;
    }
    return out;
}

fn widenType(
    a: std.mem.Allocator,
    col: column_view.Column,
    w: schema.FileMetaData.Widened,
) !column_view.Column {
    const from = w.from.element;
    if (from.isNullType()) return nullsOf(a, col, w.to);
    if (decimal_mod.kindFromSchema(&w.to)) |k| return .{ .f64 = switch (k.physical) {
        .INT32 => try toDecimal(i32, a, col, from, k.scale),
        .INT64 => try toDecimal(i64, a, col, from, k.scale),
        else => try toDecimal(i128, a, col, from, k.scale),
    } };
    const unsigned = schema.isUnsignedIntTo32(from);
    return switch (col) {
        .i32 => |c| if (w.to.type == .DOUBLE)
            .{ .f64 = try widenLanes(f64, a, c, unsigned) }
        else
            .{ .i64 = try widenLanes(i64, a, c, unsigned) },
        // An unsigned column these decoders widened already.
        .i64 => |c| if (w.to.type == .DOUBLE)
            .{ .f64 = try exactDoubles(a, c, schema.isUnsignedInt64(from)) }
        else if (schema.isUnsignedInt64(from)) .{ .i64 = try checkBigints(c) } else col,
        .f32 => |c| if (w.to.type == .DOUBLE) .{ .f64 = try widenLanes(f64, a, c, false) } else col,
        // A FLOAT16 is read into DOUBLEs; a FLOAT holds each exactly.
        .f64 => |c| if (w.to.type == .FLOAT) .{ .f32 = try widenLanes(f32, a, c, false) } else col,
        else => col,
    };
}

/// The rows of `col`, a null type's column, as NULLs of the type `to`.
fn nullsOf(a: std.mem.Allocator, col: column_view.Column, to: schema.SchemaElement) !column_view.Column {
    const rows, const levels, const max_def, const rep, const max_rep = switch (col) {
        inline else => |c| .{ c.rowCount(), c.def_levels, c.max_def, c.rep_levels, c.max_rep },
    };
    // The format has no value for it to hold.
    for (levels orelse if (rows == 0) &.{} else return error.UnexpectedPage) |d| {
        if (d == max_def) return error.UnexpectedPage;
    }
    const as: struct {
        a: std.mem.Allocator,
        rows: usize,
        shape: column_view.ColumnT(bool),

        fn of(self: @This(), comptime T: type) !column_view.ColumnT(T) {
            const values = try self.a.alloc(T, self.rows);
            @memset(values, defaultVal(T));
            return withValues(T, self.shape, values, &.{});
        }

        fn exact(self: @This(), comptime T: type) !column_view.Exact {
            const ints = try self.a.alloc(T, self.rows);
            @memset(ints, 0);
            return @unionInit(column_view.Exact, @typeName(T), ints);
        }
    } = .{ .a = a, .rows = rows, .shape = .{
        .values = &.{},
        .def_levels = levels,
        .max_def = max_def,
        .rep_levels = rep,
        .max_rep = max_rep,
        .has_nulls = rows != 0,
    } };
    if (decimal_mod.exactKind(&to)) |k| {
        var c = try as.of(f64);
        c.unscaled = switch (k.physical) {
            .INT32 => try as.exact(i32),
            .INT64, .INT96 => try as.exact(i64),
            else => try as.exact(i128),
        };
        return .{ .f64 = c };
    }
    if (schema.isFloat16(to)) return .{ .f64 = try as.of(f64) };
    return switch (to.type orelse return error.TypeMismatch) {
        .BOOLEAN => .{ .boolean = try as.of(bool) },
        .INT32 => .{ .i32 = try as.of(i32) },
        .INT64, .INT96 => .{ .i64 = try as.of(i64) },
        .FLOAT => .{ .f32 = try as.of(f32) },
        .DOUBLE => .{ .f64 = try as.of(f64) },
        .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => .{ .string = try as.of([]const u8) },
    };
}

fn widenLanes(comptime To: type, a: std.mem.Allocator, c: anytype, unsigned: bool) !column_view.ColumnT(To) {
    return withValues(To, c, try widenValues(To, a, c.values, unsigned), try widenValues(To, a, c.dict, unsigned));
}

/// `c`'s 64-bit integers as DOUBLEs, or an error at the first one a DOUBLE would round.
fn exactDoubles(a: std.mem.Allocator, c: column_view.ColumnT(i64), unsigned: bool) !column_view.ColumnT(f64) {
    const def: ?[]const u32 = if (c.codes == null) c.def_levels else null;
    var out: [2][]f64 = undefined;
    for ([_][]const i64{ c.values, c.dict }, &out, 0..) |ints, *doubles, of| {
        doubles.* = try a.alloc(f64, ints.len);
        for (ints, doubles.*, 0..) |v, *d, i| {
            const exact: i128 = if (unsigned) @as(u64, @bitCast(v)) else v;
            d.* = @floatFromInt(exact);
            if (@as(i128, @intFromFloat(d.*)) == exact) continue;
            // A NULL's lane holds anything.
            if (of == 0) if (def) |levels| if (levels[i] < c.max_def) continue;
            page_mod.last_value = exact;
            return error.IntegerNotDouble;
        }
    }
    return withValues(f64, c, out[0], out[1]);
}

/// `c`, a UBIGINT column's lanes, or an error at the first value past the BIGINT maximum.
fn checkBigints(c: column_view.ColumnT(i64)) !column_view.ColumnT(i64) {
    const def: ?[]const u32 = if (c.codes == null) c.def_levels else null;
    for ([_][]const i64{ c.values, c.dict }, 0..) |ints, of| {
        var past: u64 = 0;
        for (ints) |v| past |= @bitCast(v);
        if (past >> 63 == 0) continue;
        for (ints, 0..) |v, i| {
            if (v >= 0) continue;
            // A NULL's lane holds anything.
            if (of == 0) if (def) |levels| if (levels[i] < c.max_def) continue;
            page_mod.last_value = @as(u64, @bitCast(v));
            return error.IntegerNotBigint;
        }
    }
    return c;
}

/// `c`'s rows, levels and codes over other values.
fn withValues(comptime To: type, c: anytype, values: []const To, dict: []const To) column_view.ColumnT(To) {
    return .{
        .values = values,
        .def_levels = c.def_levels,
        .max_def = c.max_def,
        .rep_levels = c.rep_levels,
        .max_rep = c.max_rep,
        .has_nulls = c.has_nulls,
        .codes = c.codes,
        .dict = dict,
        .levels_only_rows = c.levels_only_rows,
        .hist = c.hist,
        .hist_first = c.hist_first,
    };
}

fn widenValues(comptime To: type, a: std.mem.Allocator, values: anytype, unsigned: bool) ![]const To {
    if (values.len == 0) return &.{};
    const out = try a.alloc(To, values.len);
    if (@TypeOf(values[0]) == i32 and unsigned) {
        for (out, values) |*o, v| {
            const u: u32 = @bitCast(v);
            o.* = if (@typeInfo(To) == .float) @floatFromInt(u) else u;
        }
    } else for (out, values) |*o, v| o.* = switch (@typeInfo(@TypeOf(v))) {
        .int => if (@typeInfo(To) == .float) @floatFromInt(v) else v,
        else => @floatCast(v),
    };
    return out;
}

/// `col`, a DECIMAL or an integer, as a DECIMAL of `scale` whose exact integers are `T`s, beside their DOUBLE view as
/// `decimal.decodeColumnExact` gives a DECIMAL column.
fn toDecimal(
    comptime T: type,
    a: std.mem.Allocator,
    col: column_view.Column,
    from: schema.SchemaElement,
    scale: i32,
) !column_view.ColumnT(f64) {
    const up = decimal_mod.pow10(scale - if (decimal_mod.kindFromSchema(&from)) |k| k.scale else 0);
    switch (col) {
        inline .i32, .i64, .f64 => |c, tag| {
            const Exact = column_view.Exact;
            const ints: ?Exact = if (tag == .f64) null else @unionInit(Exact, @tagName(tag), c.values);
            const entries: ?Exact = if (tag == .f64) null else @unionInit(Exact, @tagName(tag), c.dict);
            // The lanes of an unsigned integer hold its bits.
            const unsigned = switch (tag) {
                .i32 => schema.isUnsignedIntTo32(from),
                .i64 => schema.isUnsignedInt64(from),
                else => false,
            };
            const def: ?[]const u32 = if (c.codes == null) c.def_levels else null;
            const exact = if (c.unscaled orelse ints) |x| try scaleUp(T, a, x, up, unsigned, def, c.max_def) else null;
            const dict = if (c.dict_unscaled orelse entries) |x| try scaleUp(T, a, x, up, unsigned, null, 0) else null;
            // A DECIMAL in a LIST decodes to its DOUBLE view alone, which is the same at every scale.
            const kept: column_view.ColumnT(f64) = if (tag == .f64) c else .{ .values = &.{} };
            var out = withValues(
                f64,
                c,
                if (exact) |x| try view(T, a, x, scale) else kept.values,
                if (dict) |x| try view(T, a, x, scale) else kept.dict,
            );
            // A coded column has no values yet, and an empty list would pass for them.
            if (exact) |x| if (c.codes == null) {
                out.unscaled = @unionInit(Exact, @typeName(T), x);
            };
            if (dict) |x| if (x.len != 0) {
                out.dict_unscaled = @unionInit(Exact, @typeName(T), x);
            };
            return out;
        },
        else => return error.TypeMismatch,
    }
}

fn view(comptime T: type, a: std.mem.Allocator, exact: []const T, scale: i32) ![]const f64 {
    const out = try a.alloc(f64, exact.len);
    decimal_mod.applyScaleSimd(T, exact, scale, out);
    return out;
}

/// `x * up` in `T`. The settled type holds every value its file's type does; a value past that type is refused.
fn scaleUp(
    comptime T: type,
    a: std.mem.Allocator,
    x: column_view.Exact,
    up: i128,
    unsigned: bool,
    def_levels: ?[]const u32,
    max_def: u32,
) ![]const T {
    switch (x) {
        inline else => |vs| {
            const V = @TypeOf(vs[0]);
            if (T == V and up == 1 and !unsigned) return vs;
            const out = try a.alloc(T, vs.len);
            for (vs, out, 0..) |v, *o, i| {
                const exact: i128 = if (unsigned and V != i128) @as(@Int(.unsigned, @bitSizeOf(V)), @bitCast(v)) else v;
                const scaled: ?i128 = std.math.mul(i128, exact, up) catch null;
                o.* = (if (scaled) |s| std.math.cast(T, s) else null) orelse o: {
                    // A NULL's lane holds anything.
                    if (def_levels) |d| if (d[i] < max_def) break :o 0;
                    return error.DecimalOverflow;
                };
            }
            return out;
        },
    }
}

/// Decode column `ci` of a row group into the batch lane the write path keeps it in.
pub fn decodeWriteColumn(
    ra: std.mem.Allocator,
    rg: *const schema.RowGroup,
    meta: *const schema.FileMetaData,
    src: RGSrc,
    ci: usize,
    decode_options_in: DecodeOptions,
    prof: ?*profile.Thread,
) !column_view.Column {
    enterChunk(rg, ci);
    if (rg.columns.items[ci].meta_data) |cm| if (meta.widened(cm.path_in_schema.items)) |w| {
        const own = meta.asStored();
        return widen(ra, try decodeWriteColumn(ra, rg, &own, src, ci, decode_options_in, prof), w);
    };
    const num_rows: usize = @intCast(rg.num_rows);
    const chunk_span = profile.Span.begin(prof);
    const col = &rg.columns.items[ci];
    const cm = col.meta_data orelse return error.ColumnMetaMissing;
    const decode_options = column_mod.chunkOptions(decode_options_in, meta, cm);
    const start: usize = if (cm.dictionary_page_offset) |dp| @intCast(dp) else @intCast(cm.data_page_offset);
    const len: usize = @intCast(cm.total_compressed_size);
    // Programmer invariant: the chunk's absolute start is at or past
    // this byte window's origin, so the subtraction below can't
    // underflow. A malformed file is caught by the bounds error on
    // the next line; this guards our own RGSrc/byte_origin math.
    invariant.assert(start >= @as(usize, @intCast(src.byte_origin)));
    const buf_off = start - @as(usize, @intCast(src.byte_origin));
    if (buf_off + len > src.bytes.len) return error.MissingChunkBytes;
    const chunk = src.bytes[buf_off .. buf_off + len];

    const levels = meta.storedLevels(cm.path_in_schema.items);
    const n_leaves: usize = @intCast(cm.num_values);

    // DECIMAL columns, whatever their backing: the f64 view, with the exact unscaled values beside it that filters,
    // expressions and aggregates read (`decodeColumnExact`).
    const schema_elem = meta.storedSchema(cm.path_in_schema.items);
    const dec_kind: ?decimal_mod.Kind = if (schema_elem) |se| decimal_mod.exactKind(&se.element) else null;

    const decoded: column_view.Column = if (dec_kind) |k| .{
        .f64 = try decimal_mod.decodeColumnExact(ra, chunk, cm.codec, levels, n_leaves, k, decode_options, null),
    } else if (schema_elem != null and schema.isFloat16(schema_elem.?.element)) .{
        // FLOAT16 (FLBA(2), IEEE half) → f64 lane for numeric agg/filter.
        .f64 = try decodeFloat16ColumnAsF64(ra, chunk, cm.codec, levels, n_leaves, decode_options),
    } else try decodePhysical(ra, chunk, cm, schema_elem, levels, n_leaves, null, decode_options, null);
    try checkRowShape(decoded, num_rows);
    if (chunk_span.t != null) chunk_span.end(.column_chunk, chunkArgs(0, 0, ci, cm));
    return decoded;
}

/// The dictionary of flat BYTE_ARRAY chunk `ci`, on `a`, when every one of its data pages is dictionary-encoded, so
/// that each of its values is an entry; null otherwise. Reads no data page's body.
pub fn chunkDictionary(
    a: std.mem.Allocator,
    rg: *const schema.RowGroup,
    meta: *const schema.FileMetaData,
    src: RGSrc,
    ci: usize,
) !?[]const []const u8 {
    const cm = rg.columns.items[ci].meta_data orelse return error.ColumnMetaMissing;
    if (cm.type != .BYTE_ARRAY) return null;
    const levels = meta.storedLevels(cm.path_in_schema.items);
    if (levels.max_rep > 0) return null;
    const start: usize = if (cm.dictionary_page_offset) |dp| @intCast(dp) else @intCast(cm.data_page_offset);
    const len: usize = @intCast(cm.total_compressed_size);
    invariant.assert(start >= @as(usize, @intCast(src.byte_origin)));
    const buf_off = start - @as(usize, @intCast(src.byte_origin));
    if (buf_off + len > src.bytes.len) return error.MissingChunkBytes;
    var r = column_mod.ColumnChunkReader([]const u8).initWithOptions(
        src.bytes[buf_off..][0..len],
        cm.codec,
        levels,
        a,
        column_mod.chunkOptions(.{}, meta, cm),
        null,
    );
    return r.dictionaryOfEveryPage();
}

/// `decodeWriteColumn`, but a dictionary-encoded chunk of a type the write path keeps unconverted decodes to codes
/// (see `ColumnChunkReader.readAllCodes`); anything else decodes as values.
pub fn decodeWriteColumnMaybeCoded(
    ra: std.mem.Allocator,
    rg: *const schema.RowGroup,
    meta: *const schema.FileMetaData,
    src: RGSrc,
    ci: usize,
    decode_options_in: DecodeOptions,
    prof: ?*profile.Thread,
) !column_view.Column {
    enterChunk(rg, ci);
    if (rg.columns.items[ci].meta_data) |cm| if (meta.widened(cm.path_in_schema.items)) |w| {
        const own = meta.asStored();
        return widen(ra, try decodeWriteColumnMaybeCoded(ra, rg, &own, src, ci, decode_options_in, prof), w);
    };
    const cm = rg.columns.items[ci].meta_data orelse return error.ColumnMetaMissing;
    const decode_options = column_mod.chunkOptions(decode_options_in, meta, cm);
    const levels = meta.storedLevels(cm.path_in_schema.items);
    const se = meta.storedSchema(cm.path_in_schema.items);
    const converted = if (se) |e| decimal_mod.exactKind(&e.element) != null or schema.isFloat16(e.element) else false;
    if (!decode_options.encoded or converted or levels.max_rep > 0)
        return decodeWriteColumn(ra, rg, meta, src, ci, decode_options, prof);
    const start: usize = if (cm.dictionary_page_offset) |dp| @intCast(dp) else @intCast(cm.data_page_offset);
    const chunk = try sourceBytes(src, .{ .start = start, .len = @intCast(cm.total_compressed_size) });
    const n_leaves: usize = @intCast(cm.num_values);
    const chunk_span = profile.Span.begin(prof);
    const coded: ?column_view.Column = switch (cm.type) {
        .INT32 => try codedOrValues(i32, .i32, ra, chunk, cm, levels, n_leaves, decode_options, null),
        .INT64 => try codedOrValues(i64, .i64, ra, chunk, cm, levels, n_leaves, decode_options, null),
        .FLOAT => try codedOrValues(f32, .f32, ra, chunk, cm, levels, n_leaves, decode_options, null),
        .DOUBLE => try codedOrValues(f64, .f64, ra, chunk, cm, levels, n_leaves, decode_options, null),
        .BYTE_ARRAY => try codedOrValues([]const u8, .string, ra, chunk, cm, levels, n_leaves, decode_options, null),
        else => null,
    };
    const col = coded orelse return decodeWriteColumn(ra, rg, meta, src, ci, decode_options, prof);
    try checkRowShape(col, @intCast(rg.num_rows));
    if (chunk_span.t != null) chunk_span.end(.column_chunk, chunkArgs(0, 0, ci, cm));
    return col;
}

test "a widened column keeps every value, or names the first it cannot" {
    var state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const expectEqualSlices = std.testing.expectEqualSlices;
    const plain: schema.SchemaElement = .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "h",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    var ubigint = plain;
    ubigint.logical_type = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = false } };
    var double = plain;
    double.type = .DOUBLE;
    const most = 1 << 53;
    const defs = [_]u32{ 1, 0, 1 };
    // The NULL's lane holds a value no DOUBLE does.
    const fits: column_view.ColumnT(i64) = .{
        .values = &.{ most, most + 1, -most },
        .def_levels = &defs,
        .max_def = 1,
        .has_nulls = true,
    };
    const f = (try widen(a, .{ .i64 = fits }, .{ .from = .{ .element = plain }, .to = double })).f64;
    try std.testing.expectEqual(@as(f64, most), f.values[0]);
    try std.testing.expectEqual(@as(f64, -most), f.values[2]);
    const past: column_view.ColumnT(i64) = .{ .values = &.{ 1, most + 1, most + 3 } };
    const rounds: schema.FileMetaData.Widened = .{ .from = .{ .element = plain }, .to = double };
    try std.testing.expectError(error.IntegerNotDouble, widen(a, .{ .i64 = past }, rounds));
    try std.testing.expectEqual(@as(?i128, most + 1), page_mod.last_value);
    const top: column_view.ColumnT(i64) = .{ .values = &.{}, .codes = &.{ 0, 0 }, .dict = &.{std.math.minInt(i64)} };
    // A NULL's lane past the BIGINT maximum is no value; a value past it is an error.
    var ids: column_view.ColumnT(i64) = .{ .values = &.{ most, -1, 7 }, .def_levels = &defs, .max_def = 1 };
    const checked: schema.FileMetaData.Widened = .{ .from = .{ .element = ubigint }, .to = plain };
    try std.testing.expect(checked.converts());
    try expectEqualSlices(i64, ids.values, (try widen(a, .{ .i64 = ids }, checked)).i64.values);
    ids.def_levels = null;
    try std.testing.expectError(error.IntegerNotBigint, widen(a, .{ .i64 = ids }, checked));
    try std.testing.expectEqual(@as(?i128, std.math.maxInt(u64)), page_mod.last_value);
    const u = (try widen(a, .{ .i64 = top }, .{ .from = .{ .element = ubigint }, .to = double })).f64;
    try expectEqualSlices(f64, &.{9223372036854775808}, u.dict);

    var dec9 = plain;
    dec9.type = .INT32;
    dec9.logical_type = .{ .DECIMAL = .{ .precision = 9, .scale = 2 } };
    var dec22 = plain;
    dec22.type = .FIXED_LEN_BYTE_ARRAY;
    dec22.type_length = 16;
    dec22.logical_type = .{ .DECIMAL = .{ .precision = 22, .scale = 3 } };
    const cents: column_view.ColumnT(f64) = .{ .values = &.{ 1.25, -0.5 }, .unscaled = .{ .i32 = &.{ 125, -50 } } };
    const d = (try widen(a, .{ .f64 = cents }, .{ .from = .{ .element = dec9 }, .to = dec22 })).f64;
    try expectEqualSlices(i128, &.{ 1250, -500 }, d.unscaled.?.i128);
    try expectEqualSlices(f64, &.{ 1.25, -0.5 }, d.values);
    const whole = (try widen(a, .{ .i64 = top }, .{ .from = .{ .element = ubigint }, .to = dec22 })).f64;
    try expectEqualSlices(i128, &.{9223372036854775808000}, whole.dict_unscaled.?.i128);
    // Its rows are still codes: no list of values, not an empty one.
    try std.testing.expect(whole.unscaled == null and whole.codes != null);

    // A null type's column holds no value, whatever its physical type shares with the settled one.
    var nothing = plain;
    nothing.type = .INT32;
    nothing.logical_type = .{ .UNKNOWN = .{} };
    var date = nothing;
    date.logical_type = .{ .DATE = .{} };
    const empty: schema.FileMetaData.Widened = .{ .from = .{ .element = nothing }, .to = date };
    const days: column_view.ColumnT(i32) = .{ .values = &.{ 0, 0 }, .def_levels = &.{ 0, 0 }, .max_def = 1 };
    try std.testing.expectEqual(2, (try widen(a, .{ .i32 = days }, empty)).i32.values.len);
    const held: column_view.ColumnT(i32) = .{ .values = &.{ 0, 19723 }, .def_levels = &.{ 0, 1 }, .max_def = 1 };
    try std.testing.expectError(error.UnexpectedPage, widen(a, .{ .i32 = held }, empty));

    // A value past the DECIMAL's lane: an error, unless it is a NULL's.
    var dec10 = plain;
    dec10.logical_type = .{ .DECIMAL = .{ .precision = 18, .scale = 17 } };
    const wide: column_view.ColumnT(i64) = .{ .values = &.{ 1, 1000 }, .def_levels = &.{ 1, 0 }, .max_def = 1 };
    const scaled: schema.FileMetaData.Widened = .{ .from = .{ .element = plain }, .to = dec10 };
    _ = try widen(a, .{ .i64 = wide }, scaled);
    const bad: column_view.ColumnT(i64) = .{ .values = &.{1000} };
    try std.testing.expectError(error.DecimalOverflow, widen(a, .{ .i64 = bad }, scaled));
    // So is one past what the widest lane holds.
    const huge: column_view.Exact = .{ .i128 = &.{std.math.maxInt(i128) / 10} };
    try expectEqualSlices(i128, &.{std.math.maxInt(i128) / 10 * 10}, try scaleUp(i128, a, huge, 10, false, null, 0));
    try std.testing.expectError(error.DecimalOverflow, scaleUp(i128, a, huge, 100, false, null, 0));
    try expectEqualSlices(i128, &.{0}, try scaleUp(i128, a, huge, 100, false, &.{0}, 1));
}

fn testPageBytes(arena: std.mem.Allocator, header: schema.PageHeader, body: []const u8) ![]u8 {
    const thrift = @import("../thrift.zig");
    var w = thrift.Writer.init(arena);
    try header.write(&w);
    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(arena, w.bytes());
    try out.appendSlice(arena, body);
    return out.items;
}

const fl_test_elem = schema.SchemaElement{
    .type = .INT32,
    .type_length = null,
    .repetition_type = .OPTIONAL,
    .name = "v",
    .num_children = 0,
    .converted_type = null,
    .logical_type = null,
    .scale = null,
    .precision = null,
    .field_id = null,
};

fn flEncodePage(arena: std.mem.Allocator, values: []const i32, def: ?[]const u32) ![]u8 {
    const encoder = @import("../writer/encoder.zig");
    const enc = try encoder.encodeColumn(arena, .{
        .values = .{ .i32 = .{ .values = values, .def_levels = def, .max_def = 1 } },
        .schema_elem = &fl_test_elem,
        .path_in_schema = &[_][]const u8{"v"},
        .codec = .UNCOMPRESSED,
    });
    return enc.bytes;
}

const fl_levels = schema.Levels{ .max_def = 1, .max_rep = 0 };

test "a page claiming more values than its chunk is rejected before sizing buffers from the claim" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const claimed: u32 = 1 << 24;
    var body: std.ArrayList(u8) = .empty;
    var run: [8]u8 = undefined; // ULEB128 run header (claimed << 1), then the 1-byte value
    var n: u32 = claimed << 1;
    var len: usize = 0;
    while (true) : (len += 1) {
        run[len] = @truncate(n & 0x7f);
        n >>= 7;
        if (n == 0) break;
        run[len] |= 0x80;
    }
    len += 1;
    run[len] = 1;
    len += 1;
    var prefix: [4]u8 = undefined;
    std.mem.writeInt(u32, &prefix, @intCast(len), .little);
    try body.appendSlice(a, &prefix);
    try body.appendSlice(a, run[0..len]);
    try body.appendSlice(a, &[_]u8{ 42, 0, 0, 0 });
    const page = try testPageBytes(a, .{
        .type = .DATA_PAGE,
        .uncompressed_page_size = @intCast(body.items.len),
        .compressed_page_size = @intCast(body.items.len),
        .crc = null,
        .data_page_header = .{ .num_values = claimed, .encoding = .PLAIN, .definition_level_encoding = .RLE, .repetition_level_encoding = .RLE },
        .dictionary_page_header = null,
        .data_page_header_v2 = null,
    }, body.items);
    const optional: schema.Levels = .{ .max_def = 1, .max_rep = 0 };
    try testing.expectError(error.PageValueCountExceedsChunk, decodeColumnT(i32, a, page, .UNCOMPRESSED, optional, 1));

    const dict_body = [_]u8{ 1, 0, 0, 0, 'a' };
    const dict_page = try testPageBytes(a, .{
        .type = .DICTIONARY_PAGE,
        .uncompressed_page_size = dict_body.len,
        .compressed_page_size = dict_body.len,
        .crc = null,
        .data_page_header = null,
        .dictionary_page_header = .{ .num_values = 1 << 20, .encoding = .PLAIN, .is_sorted = null },
        .data_page_header_v2 = null,
    }, &dict_body);
    const required: schema.Levels = .{ .max_def = 0, .max_rep = 0 };
    try testing.expectError(error.DictionaryLargerThanPage, decodeColumnT([]const u8, a, dict_page, .UNCOMPRESSED, required, 1));
}

test "a required row gate skips an unread page and defaults the unselected slots of a partial page" {
    const testing = std.testing;
    const encoder = @import("../writer/encoder.zig");
    const filter_selection = @import("../filter/selection.zig");
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const levels = schema.Levels{ .max_def = 0, .max_rep = 0 };

    const req_f64 = schema.SchemaElement{
        .type = .DOUBLE,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "v",
        .num_children = 0,
        .converted_type = null,
        .logical_type = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    var one_page: [32]f64 = undefined;
    for (&one_page, 0..) |*v, i| v.* = @floatFromInt(i + 1);
    const whole = try encoder.encodeColumn(arena, .{
        .values = .{ .f64 = .{ .values = &one_page } },
        .schema_elem = &req_f64,
        .path_in_schema = &.{"v"},
        .codec = .UNCOMPRESSED,
        .dictionary_bloom = false,
        .distinct = true,
        .page_rows = 64,
    });
    var saw_plain = false;
    for (whole.meta.encodings.items) |enc_kind| {
        if (enc_kind == .PLAIN) saw_plain = true;
        try testing.expect(enc_kind != .RLE_DICTIONARY and enc_kind != .PLAIN_DICTIONARY);
    }
    try testing.expect(saw_plain);
    const full = try decodeColumnT(f64, arena, whole.bytes, .UNCOMPRESSED, levels, one_page.len);
    var odds_off = try filter_selection.SelectionVector.init(arena, one_page.len);
    for (0..one_page.len) |i| if (i % 2 == 1) odds_off.set(i, false);
    const gathered = try decodeColumnTWithOptions(f64, arena, whole.bytes, .UNCOMPRESSED, levels, one_page.len, .{
        .row_gate = &odds_off,
    });
    for (full.values, gathered.values, 0..) |want, got, i| {
        try testing.expectEqual(if (i % 2 == 0) want else 0, got);
    }

    const req_i32 = schema.SchemaElement{
        .type = .INT32,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "v",
        .num_children = 0,
        .converted_type = null,
        .logical_type = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    var paged: [32]i32 = undefined;
    for (&paged, 0..) |*v, i| v.* = @intCast(i + 1);
    const pages = try encoder.encodeColumn(arena, .{
        .values = .{ .i32 = .{ .values = &paged } },
        .schema_elem = &req_i32,
        .path_in_schema = &.{"v"},
        .codec = .UNCOMPRESSED,
        .dictionary_bloom = false,
        .distinct = true,
        .page_rows = 16,
    });
    const clean = try decodeColumnT(i32, arena, pages.bytes, .UNCOMPRESSED, levels, paged.len);
    var corrupt = try arena.dupe(u8, pages.bytes);
    var walker = page_mod.PageReader.init(corrupt, .UNCOMPRESSED, arena);
    const first = (try walker.peek()) orelse return error.UnexpectedPage;
    const header_len = first.size - @as(usize, @intCast(first.header.compressed_page_size));
    try testing.expect(first.header.compressed_page_size > 4);
    corrupt[walker.pos + header_len + 4] ^= 0xff;
    const page_rows: usize = @intCast(first.header.data_page_header.?.num_values);
    var tail = try filter_selection.SelectionVector.init(arena, paged.len);
    for (0..page_rows) |i| tail.set(i, false);
    const skipped = try decodeColumnTWithOptions(i32, arena, corrupt, .UNCOMPRESSED, levels, paged.len, .{
        .row_gate = &tail,
    });
    for (clean.values, skipped.values, 0..) |want, got, i| {
        try testing.expectEqual(if (i < page_rows) 0 else want, got);
    }
}

test "fast-levels: all-present OPTIONAL column decodes identically with the flag on" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var vals: [512]i32 = undefined;
    for (&vals, 0..) |*v, i| v.* = @intCast(i * 7919);
    const chunk = try flEncodePage(arena, &vals, null);

    const off = try decodeColumnT(i32, arena, chunk, .UNCOMPRESSED, fl_levels, vals.len);
    const on = try decodeColumnTWithOptions(i32, arena, chunk, .UNCOMPRESSED, fl_levels, vals.len, .{ .fast_levels = true });

    try testing.expectEqualSlices(i32, &vals, off.values);
    try testing.expectEqualSlices(i32, &vals, on.values);
    try testing.expect(off.def_levels != null);
    for (off.def_levels.?) |d| try testing.expectEqual(@as(u32, 1), d);
    try testing.expect(on.def_levels == null);
    try testing.expectEqual(@as(u32, 1), on.max_def);
    try testing.expect(!on.has_nulls);
}

test "fast-levels: a page with real nulls still decodes through the ordinary path" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const n = 300;
    var vals: [n]i32 = undefined;
    var def: [n]u32 = undefined;
    for (0..n) |i| {
        const is_null = (i % 5) == 0;
        def[i] = if (is_null) 0 else 1;
        vals[i] = if (is_null) 0 else @intCast(i * 31 + 1);
    }
    const chunk = try flEncodePage(arena, &vals, &def);

    const off = try decodeColumnT(i32, arena, chunk, .UNCOMPRESSED, fl_levels, n);
    const on = try decodeColumnTWithOptions(i32, arena, chunk, .UNCOMPRESSED, fl_levels, n, .{ .fast_levels = true });

    try testing.expectEqualSlices(i32, &vals, off.values);
    try testing.expectEqualSlices(i32, &vals, on.values);
    try testing.expect(on.def_levels != null);
    try testing.expectEqualSlices(u32, &def, on.def_levels.?);
    try testing.expect(on.has_nulls);
}

test "fast-levels: chunk that turns null part-way hands back to the level path" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const per_page = 256;
    var p1: [per_page]i32 = undefined;
    for (&p1, 0..) |*v, i| v.* = @intCast(i * 7919 + 3);

    var p2: [per_page]i32 = undefined;
    var p2_def: [per_page]u32 = undefined;
    for (0..per_page) |i| {
        const is_null = (i % 2) == 1;
        p2_def[i] = if (is_null) 0 else 1;
        p2[i] = if (is_null) 0 else @intCast(1_000_000 + i * 13);
    }

    const page1 = try flEncodePage(arena, &p1, null);
    const page2 = try flEncodePage(arena, &p2, &p2_def);
    const chunk = try arena.alloc(u8, page1.len + page2.len);
    @memcpy(chunk[0..page1.len], page1);
    @memcpy(chunk[page1.len..], page2);

    const total = per_page * 2;
    var want_vals: [total]i32 = undefined;
    var want_def: [total]u32 = undefined;
    @memcpy(want_vals[0..per_page], &p1);
    @memcpy(want_vals[per_page..], &p2);
    @memset(want_def[0..per_page], 1);
    @memcpy(want_def[per_page..], &p2_def);

    const off = try decodeColumnT(i32, arena, chunk, .UNCOMPRESSED, fl_levels, total);
    const on = try decodeColumnTWithOptions(i32, arena, chunk, .UNCOMPRESSED, fl_levels, total, .{ .fast_levels = true });

    try testing.expectEqualSlices(i32, &want_vals, off.values);
    try testing.expectEqualSlices(i32, &want_vals, on.values);
    try testing.expect(on.def_levels != null);
    try testing.expectEqualSlices(u32, &want_def, on.def_levels.?);
    try testing.expect(on.has_nulls);
}

test "fast-levels: all-present pages on both sides of a null page" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const per_page = 128;
    var present: [per_page]i32 = undefined;
    for (&present, 0..) |*v, i| v.* = @intCast(i * 104729 + 5);

    var mid: [per_page]i32 = undefined;
    var mid_def: [per_page]u32 = undefined;
    for (0..per_page) |i| {
        const is_null = i < 4;
        mid_def[i] = if (is_null) 0 else 1;
        mid[i] = if (is_null) 0 else @intCast(500 + i);
    }

    const pages = [_][]u8{
        try flEncodePage(arena, &present, null),
        try flEncodePage(arena, &mid, &mid_def),
        try flEncodePage(arena, &present, null),
    };
    var total_len: usize = 0;
    for (pages) |p| total_len += p.len;
    const chunk = try arena.alloc(u8, total_len);
    var at: usize = 0;
    for (pages) |p| {
        @memcpy(chunk[at .. at + p.len], p);
        at += p.len;
    }

    const total = per_page * 3;
    const off = try decodeColumnT(i32, arena, chunk, .UNCOMPRESSED, fl_levels, total);
    const on = try decodeColumnTWithOptions(i32, arena, chunk, .UNCOMPRESSED, fl_levels, total, .{ .fast_levels = true });

    try testing.expectEqualSlices(i32, off.values, on.values);
    try testing.expectEqualSlices(u32, off.def_levels.?, on.def_levels.?);
    try testing.expectEqualSlices(i32, &present, on.values[per_page * 2 ..]);
    for (on.def_levels.?[per_page * 2 ..]) |d| try testing.expectEqual(@as(u32, 1), d);
}
