//! The parts of a byte-for-byte copy: column chunks go from the input to the output as they are, and only the footer and
//! the offsets are written anew. `engine/output/parquet_copied.zig` puts files together from them, `coalesce.zig` row
//! groups.
//!
//! Nothing is decoded or encoded. Known writer defects require stripping affected statistics, including those in page
//! headers.
//!
//! - Each copied run holding a whole `share_block` starts at its input offset modulo that block, after zero bytes no
//!   offset names (`alignGap`), so a sink that range-copies can share blocks.
//! - The page index is carried forward: the ColumnIndex copies through unchanged and the OffsetIndex page locations are
//!   rebased by the same shift applied to the chunk data. It is dropped only when page-header removal changes the
//!   layout, the source has none, or its index bytes were not fetched (an S3 input may hold just the column chunks and
//!   the footer).
//! - Bloom filters are carried forward too: a copied chunk's rows are its source's, so its filter still holds. Each is
//!   written after the row groups (`placeFilters`), one column's together, with fields 14 and 15 pointing at it.
//! - Strings (paths, stats min/max) are borrowed from the source's metadata, which has to outlive the copied chunk.

const std = @import("std");
const schema = @import("../schema.zig");
const statistics = @import("../parquet/statistics.zig");
const writer_statistics = @import("../parquet/writer_statistics.zig");
const thrift = @import("../thrift.zig");
const bloom = @import("../parquet/bloom.zig");
const page_header = @import("page_header.zig");

pub const coalesce = @import("coalesce.zig");
const MAGIC: [4]u8 = .{ 'P', 'A', 'R', '1' };

pub const Error = error{
    InvalidColumnOffsets,
} || std.mem.Allocator.Error ||
    @typeInfo(@typeInfo(@TypeOf(schema.PageHeader.read)).@"fn".return_type.?).error_union.error_set ||
    error{ BadPageHeader, TruncatedPage, Overflow, ShortDecode } ||
    @import("../parquet/compression.zig").Error ||
    @import("../parquet/encoding/hybrid_rle.zig").Error ||
    @import("../parquet/encoding/hybrid_rle.zig").LevelError ||
    @import("../parquet/column.zig").Error;

/// The block copied bytes keep their offset modulo: a fixed 4 KiB, never the filesystem's block size, so the output's
/// bytes do not depend on where it is written. It is the block size of every reflink filesystem's default format.
pub const share_block = 4096;

/// The zero bytes to put before a verbatim run of input bytes `[start, start + len)` at output offset `pos`, so that it
/// keeps its offset modulo `share_block` and a filesystem can share its whole blocks with the input instead of copying
/// them. Null when the run holds no whole block: it has nothing to share and goes where it is. A gap is under one
/// block, so it is always smaller than what the run can share. Depends on the run and `pos` alone.
pub fn alignGap(pos: usize, start: usize, len: usize) ?usize {
    const first = std.mem.alignForward(usize, start, share_block);
    if (start +| len < first +| share_block) return null;
    return (start % share_block + share_block - pos % share_block) % share_block;
}

/// Where `copyRun` put a run, and how: `kernel` of its bytes went by the output's range copy, after `pad` zeros.
pub const Placed = struct { at: usize, kernel: usize = 0, pad: usize = 0 };

/// Append verbatim input bytes `bytes`, found at offset `start` of the input (open on `fd`, when known), at their
/// `alignGap` position when `start` is a file offset (`aligned`), else where they are. `out` gives `pos()`, `pad(n)`
/// and `copyRange(fd, offset, bytes)`, which appends `bytes` and says how many went by a range copy; the output
/// bytes are the same however many did.
pub fn copyRun(out: anytype, fd: ?std.posix.fd_t, aligned: bool, start: usize, bytes: []const u8) !Placed {
    var placed: Placed = .{ .at = out.pos() };
    // Called for a zero gap too: a sink that places this output elsewhere learns the run is aligned.
    if (if (aligned) alignGap(placed.at, start, bytes.len) else null) |gap| {
        try out.pad(gap);
        placed.pad = gap;
        placed.at += gap;
    }
    placed.kernel = try out.copyRange(fd, start, bytes);
    return placed;
}

/// A row group's `total_byte_size`: the format defines it as the uncompressed bytes of its column data, the sum of
/// its chunks' `total_uncompressed_size` (what other writers store), not the bytes it occupies in the file.
pub fn uncompressedBytes(columns: []const schema.ColumnChunk) i64 {
    var total: i64 = 0;
    for (columns) |c| if (c.meta_data) |m| {
        total += m.total_uncompressed_size;
    };
    return total;
}

fn offsetDelta(new_start: usize, src_start: usize) i64 {
    return @as(i64, @intCast(new_start)) - @as(i64, @intCast(src_start));
}

/// What a copy may hand on of a chunk's statistics: nothing beside a bound of a length that no value of the column has. zpq
/// itself never reads such a one, but the next reader of the copy may take its first bytes for the bound.
pub fn writerPolicy(src: *const schema.ColumnChunk, file_meta: ?*const schema.FileMetaData) writer_statistics.Policy {
    const cm = src.meta_data orelse return .trust;
    const elem = storedElement(&cm, file_meta);
    if (cm.statistics) |st| if (!statistics.chunkBoundsFit(st, cm.type, elem)) return .absent;
    const fm = file_meta orelse return cm.writer_stats;
    if (elem == null) return .absent;
    return writer_statistics.policy(fm.created_by, cm.type, elem, writer_statistics.chunkContext(cm, fm));
}

fn storedElement(cm: *const schema.ColumnMetaData, file_meta: ?*const schema.FileMetaData) ?schema.StoredElement {
    return (file_meta orelse return null).storedSchema(cm.leaf);
}

/// Copy one chunk's payloads verbatim, removing only affected page-header statistics. Offsets and size totals
/// follow the shorter headers. A changed page layout drops optional indexes; unchanged layouts keep rebased ones.
/// Streaming the header fields uses bounded stack scratch, independent of a page or statistics record's size.
pub fn copyPolicyChunk(
    a: std.mem.Allocator,
    out: anytype,
    input: []const u8,
    src: *const schema.ColumnChunk,
    emit_index: bool,
) !schema.ColumnChunk {
    const cm = src.meta_data orelse return error.InvalidColumnOffsets;
    const range = chunkRange(&cm, input.len) orelse return error.InvalidColumnOffsets;
    if (!cm.writer_stats.touchesPages()) {
        const placed = try copyRun(out, null, true, range.start, input[range.start..][0..range.len]);
        const moved = offsetDelta(placed.at, range.start);
        return if (emit_index) try rebaseChunk(a, input, src, moved) else copiedChunk(input, src, moved);
    }
    // Rewritten headers change the chunk's bytes: it is written, never shared, so it is not aligned either.
    const start = out.pos();
    const delta = offsetDelta(start, range.start);
    const bytes = input[range.start..][0..range.len];
    const old_start: i64 = @intCast(range.start);
    const old_offsets = [_]?i64{ cm.data_page_offset, cm.dictionary_page_offset, cm.index_page_offset };
    var moved: [3]?i64 = .{ null, null, null };
    var pos: usize = 0;
    var header_delta: i64 = 0;
    var layout_changed = false;
    while (pos < bytes.len) {
        const old_page = old_start + @as(i64, @intCast(pos));
        for (old_offsets, &moved) |old, *at| if (old != null and at.* == null and old.? <= old_page) {
            at.* = @intCast(out.pos());
        };
        var reader = thrift.Reader.init(bytes[pos..]);
        const h = try schema.PageHeader.read(&reader);
        if (h.compressed_page_size < 0 or h.uncompressed_page_size < 0) return error.BadPageHeader;
        const header = bytes[pos..][0..reader.pos];
        const body_size: usize = @intCast(h.compressed_page_size);
        if (body_size > bytes.len - pos - header.len) return error.TruncatedPage;
        const header_start = out.pos();
        try page_header.write(out, header, null, cm.writer_stats);
        layout_changed = layout_changed or out.pos() - header_start != header.len;
        header_delta += @as(i64, @intCast(out.pos() - header_start)) - @as(i64, @intCast(header.len));
        try out.write(bytes[pos + header.len ..][0..body_size]);
        pos += header.len + body_size;
    }
    // Keep the established relocation semantics for an offset that names no page: the next page, or the end.
    for (old_offsets, &moved) |old, *at| if (old != null and at.* == null) {
        at.* = @intCast(out.pos());
    };
    var chunk = copiedChunk(input, src, delta);
    chunk.meta_data.?.data_page_offset = moved[0].?;
    chunk.meta_data.?.dictionary_page_offset = moved[1];
    chunk.meta_data.?.index_page_offset = moved[2];
    chunk.file_offset = moved[0].?;
    chunk.meta_data.?.total_compressed_size = @intCast(out.pos() - start);
    const raw = std.math.add(i64, cm.total_uncompressed_size, header_delta) catch return error.InvalidColumnOffsets;
    if (raw < 0) return error.InvalidColumnOffsets;
    chunk.meta_data.?.total_uncompressed_size = raw;
    if (emit_index and !layout_changed) try carryPageIndex(a, input, src, delta, &chunk);
    return chunk;
}

/// `src` with every offset shifted by `delta`, the distance its data
/// moved, its page index held for `page_index.placeCarried`, and its Bloom filter
/// held for `placeFilters`. Inner slices (encodings, paths, stats, the
/// filter) are borrowed from the source.
pub fn rebaseChunk(
    arena: std.mem.Allocator,
    input: []const u8,
    src: *const schema.ColumnChunk,
    delta: i64,
) std.mem.Allocator.Error!schema.ColumnChunk {
    var chunk = copiedChunk(input, src, delta);
    try carryPageIndex(arena, input, src, delta, &chunk);
    return chunk;
}

/// `rebaseChunk` without the page index, for output that carries none.
pub fn copiedChunk(input: []const u8, src: *const schema.ColumnChunk, delta: i64) schema.ColumnChunk {
    var chunk = shiftChunk(src, delta);
    chunk.bloom_out = if (src.bloom_out.len > 0) src.bloom_out else carriedFilter(input, src);
    return chunk;
}

/// The Bloom filter (header and bitset) of `src` inside `input`, which an output copying the chunk's rows unchanged
/// may keep; empty when there is none, it lies outside `input` (an S3 input holds only the ranges it fetched), the
/// chunk is encrypted, or it reads as no filter.
pub fn carriedFilter(input: []const u8, src: *const schema.ColumnChunk) []const u8 {
    if (src.encrypted) return &.{};
    const cm = src.meta_data orelse return &.{};
    const off = std.math.cast(usize, cm.bloom_filter_offset orelse return &.{}) orelse return &.{};
    if (off < 4 or off >= input.len) return &.{};
    const h = bloom.parseHeader(input[off..]) orelse return &.{};
    const total = h.len + h.num_bytes;
    if (total > input.len - off) return &.{};
    // A length that disagrees with the header leaves no telling which to trust.
    if (cm.bloom_filter_length) |l| if (l != total) return &.{};
    return input[off..][0..total];
}

/// Write the Bloom filter each chunk of `row_groups` carries (`bloom_out`) to `out`, which must be past the last row
/// group, and point the chunk's fields 14 and 15 at it. Column by column, then row group: an `=` reads one column's
/// filters, and laid out together they come back in one ranged read rather than one per row group. (The spec places
/// filters only as "after the row groups"; readers locate each through its own offset.)
pub fn placeFilters(out: anytype, row_groups: []schema.RowGroup) !void {
    var cols: usize = 0;
    for (row_groups) |rg| cols = @max(cols, rg.columns.items.len);
    for (0..cols) |ci| for (row_groups) |*rg| {
        if (ci >= rg.columns.items.len) continue;
        const c = &rg.columns.items[ci];
        if (c.bloom_out.len == 0) continue;
        const m = if (c.meta_data) |*m| m else continue;
        m.bloom_filter_offset = @intCast(out.pos());
        m.bloom_filter_length = @intCast(c.bloom_out.len);
        try out.write(c.bloom_out);
    };
}

/// `src` moved by `delta`, carrying neither its page index nor its Bloom filter.
pub fn shiftChunk(src: *const schema.ColumnChunk, delta: i64) schema.ColumnChunk {
    var chunk = src.*;
    if (chunk.meta_data) |*m| {
        m.data_page_offset += delta;
        if (m.dictionary_page_offset) |d| m.dictionary_page_offset = d + delta;
        // index_page_offset is rarely set; treat the same way.
        if (m.index_page_offset) |d| m.index_page_offset = d + delta;
        // Parquet's older file_offset field mirrors data_page_offset.
        // Readers should use the structured offsets, but keeping this
        // consistent costs nothing.
        chunk.file_offset = m.data_page_offset;
        // The filter is not part of the chunk's bytes; the copy has none until one is placed for it.
        m.bloom_filter_offset = null;
        m.bloom_filter_length = null;
    }
    chunk.absent = &.{};
    chunk.bloom_out = &.{};
    chunk.column_index_out = &.{};
    chunk.offset_index_out = &.{};
    chunk.offset_index_offset = null;
    chunk.offset_index_length = null;
    chunk.column_index_offset = null;
    chunk.column_index_length = null;
    return chunk;
}

pub const ByteRange = struct { start: usize, len: usize };

/// The contiguous span of bytes in the source file that holds all of
/// this row group's column-chunk data. Returns null if no column has
/// readable metadata (shouldn't happen on real files but we don't panic).
pub fn rowGroupByteRange(rg: *const schema.RowGroup, input_len: usize) Error!?ByteRange {
    var min_start: usize = std.math.maxInt(usize);
    var max_end: usize = 0;
    for (rg.columns.items) |*chunk| if (chunk.meta_data) |*m| {
        const range = chunkRange(m, input_len) orelse return error.InvalidColumnOffsets;
        min_start = @min(min_start, range.start);
        max_end = @max(max_end, range.start + range.len);
    };
    if (min_start == std.math.maxInt(usize)) return null;
    return .{ .start = min_start, .len = max_end - min_start };
}

/// A chunk's bytes in its input, from the dictionary page (if any)
/// through the last data page. Null when the footer's offset or size is
/// negative, or the range overflows or runs past the input:
/// `metadata.open` rejects the first two, but the builders take any
/// FileMetaData, and only the code holding the bytes knows their length.
pub fn chunkRange(m: *const schema.ColumnMetaData, input_len: usize) ?ByteRange {
    const start = std.math.cast(usize, m.dictionary_page_offset orelse m.data_page_offset) orelse return null;
    const len = std.math.cast(usize, m.total_compressed_size) orelse return null;
    const end = std.math.add(usize, start, len) catch return null;
    if (end > input_len) return null;
    return .{ .start = start, .len = len };
}

/// Hold a source chunk's page index for `page_index.placeCarried`, which writes every output chunk's after the row
/// groups. ColumnIndex holds only per-page values (no file offsets) so it copies through unchanged; OffsetIndex
/// page-location offsets are absolute, so each is rebased by `delta`, the exact shift applied to that chunk's data.
///
/// Best-effort for missing or unparseable source indexes: holds nothing when the source carries no index, when the
/// index bytes weren't fetched (the S3 fast path may hold only column-chunk + footer ranges, leaving index blocks
/// outside `input`), or when the source index fails to parse. Allocation failure (`error.OutOfMemory`) is always
/// returned so the output bytes never depend on available memory.
fn carryPageIndex(
    arena: std.mem.Allocator,
    input: []const u8,
    src: *const schema.ColumnChunk,
    delta: i64,
    chunk: *schema.ColumnChunk,
) std.mem.Allocator.Error!void {
    if (src.column_index_out.len > 0) chunk.column_index_out = try arena.dupe(u8, src.column_index_out);
    if (src.offset_index_out.len > 0)
        chunk.offset_index_out = (try reserializeOffsetIndexShifted(arena, src.offset_index_out, delta)) orelse &.{};
    if (src.column_index_offset) |co| if (src.column_index_length) |cl| {
        if (sliceInBounds(input, co, cl)) |bytes| {
            if (try reserializeColumnIndex(arena, bytes)) |ser| chunk.column_index_out = ser;
        }
    };
    if (src.offset_index_offset) |oo| if (src.offset_index_length) |ol| {
        if (sliceInBounds(input, oo, ol)) |bytes| {
            if (try reserializeOffsetIndexShifted(arena, bytes, delta)) |ser| chunk.offset_index_out = ser;
        }
    };
}

/// Sub-slice `input[offset..offset+length]`, or null if the range falls
/// outside the buffer (the S3 fast path may not have fetched the index
/// blocks) or has a negative offset/length.
pub fn sliceInBounds(input: []const u8, offset: i64, length: i32) ?[]const u8 {
    if (offset < 0 or length < 0) return null;
    const start: usize = @intCast(offset);
    const len: usize = @intCast(length);
    if (start + len > input.len) return null;
    return input[start .. start + len];
}

/// Re-serialize a ColumnIndex verbatim onto `arena` (the re-parse drops
/// only fields we don't model — the level histograms, which are
/// advisory). Null on parse failure; `error.OutOfMemory` propagates.
/// Shared with the consumer's copy path so every writer carries an identical index forward.
pub fn reserializeColumnIndex(arena: std.mem.Allocator, bytes: []const u8) std.mem.Allocator.Error!?[]const u8 {
    var r = thrift.Reader.init(bytes);
    var ci = schema.ColumnIndex.read(arena, &r) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return null,
    };
    var w = thrift.Writer.init(arena); // arena-backed; bytes outlive `w`
    try ci.write(&w);
    return w.bytes();
}

/// Re-serialize an OffsetIndex onto `arena` with every page-location
/// offset shifted by `delta`. Null on parse failure or offset overflow;
/// `error.OutOfMemory` propagates.
pub fn reserializeOffsetIndexShifted(arena: std.mem.Allocator, bytes: []const u8, delta: i64) std.mem.Allocator.Error!?[]const u8 {
    var r = thrift.Reader.init(bytes);
    var oi = schema.OffsetIndex.read(arena, &r) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return null,
    };
    // Offsets come from the source file; a hostile one must drop the index, not overflow.
    for (oi.page_locations.items) |*pl| pl.offset = std.math.add(i64, pl.offset, delta) catch return null;
    var w = thrift.Writer.init(arena);
    try oi.write(&w);
    return w.bytes();
}

// ============================================================
// Tests
// ============================================================

const testing = std.testing;
const metadata = @import("../parquet/metadata.zig");

test "alignGap aligns a run with a whole block to its input offset modulo 4096, and leaves the rest in place" {
    const b = share_block;
    // No whole block inside: nothing to share, no gap, wherever it lands.
    try testing.expectEqual(@as(?usize, null), alignGap(4, 100, b - 1));
    try testing.expectEqual(@as(?usize, null), alignGap(4, b + 1, 2 * b - 2));
    // Exactly one whole block.
    try testing.expectEqual(@as(?usize, 0), alignGap(b, b, b));
    try testing.expectEqual(@as(?usize, 1), alignGap(b - 1, b, b));
    // The gap is the distance to the next output offset with the input's remainder: under one block.
    try testing.expectEqual(@as(?usize, 96), alignGap(4, 100, 3 * b));
    try testing.expectEqual(@as(?usize, b - 4), alignGap(104, 100, 3 * b));
    for ([_]usize{ 0, 1, 7, 4095, 4096, 123457 }) |pos| for ([_]usize{ 0, 4, 4095, 4097, 99999 }) |start| {
        const gap = alignGap(pos, start, 5 * b) orelse return error.TestUnexpectedResult;
        try testing.expect(gap < b);
        try testing.expectEqual(start % b, (pos + gap) % b);
    };
}

test "byte copy refuses chunk ranges outside its input" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // `metadata.open` rejects this footer's negative data_page_offset, but the builders take any FileMetaData: one
    // read without that validation must be refused, not panic on the cast.
    const hostile = @import("../parquet/test_fixtures.zig").readFileSlice("ci/fixtures/parquet/negative_data_page_offset.parquet", arena) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    const footer_len = std.mem.readInt(u32, hostile[hostile.len - 8 ..][0..4], .little);
    var r = thrift.Reader.init(hostile[hostile.len - 8 - footer_len .. hostile.len - 8]);
    const unchecked = try schema.FileMetaData.read(arena, &r);
    try testing.expectError(error.InvalidColumnOffsets, rowGroupByteRange(&unchecked.row_groups.items[0], hostile.len));
    try testing.expectEqual(@as(?ByteRange, null), chunkRange(&unchecked.row_groups.items[0].columns.items[0].meta_data.?, hostile.len));

    // Ranges a footer can't be checked against on its own: past the end of the input, or past maxInt(i64).
    const bytes = @import("../parquet/test_fixtures.zig").readFileSlice("ci/fixtures/parquet/column_order.parquet", arena) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    const meta = try metadata.open(arena, bytes);
    const Bad = struct { start: i64, len: i64 };
    for ([_]Bad{
        .{ .start = @intCast(bytes.len - 1), .len = 100 },
        .{ .start = std.math.maxInt(i64) - 1, .len = 10 },
        .{ .start = 4, .len = -1 },
    }) |bad| {
        var broken = meta;
        broken.row_groups = try meta.row_groups.clone(arena);
        const rg = &broken.row_groups.items[0];
        rg.columns = try rg.columns.clone(arena);
        const m = &rg.columns.items[0].meta_data.?;
        m.dictionary_page_offset = null;
        m.data_page_offset = bad.start;
        m.total_compressed_size = bad.len;
        try testing.expectError(error.InvalidColumnOffsets, rowGroupByteRange(rg, bytes.len));
        try testing.expectEqual(@as(?ByteRange, null), chunkRange(m, bytes.len));
    }
}

test "carriedFilter: only a filter that reads whole and agrees with the footer" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const bytes = @import("../parquet/test_fixtures.zig").readFileSlice("ci/fixtures/parquet/bloom_keys.parquet", arena) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    const meta = try metadata.open(arena, bytes);
    const good = meta.row_groups.items[0].columns.items[0];
    const len: usize = @intCast(good.meta_data.?.bloom_filter_length.?);
    try testing.expectEqual(len, carriedFilter(bytes, &good).len);
    var c = good;
    c.encrypted = true;
    try testing.expectEqual(@as(usize, 0), carriedFilter(bytes, &c).len);
    c = good;
    c.meta_data.?.bloom_filter_length = good.meta_data.?.bloom_filter_length.? + 1;
    try testing.expectEqual(@as(usize, 0), carriedFilter(bytes, &c).len);
    // Not in this buffer (an S3 input that did not fetch it).
    try testing.expectEqual(@as(usize, 0), carriedFilter(bytes[0..1000], &good).len);
    // No length: the header alone locates it.
    c = good;
    c.meta_data.?.bloom_filter_length = null;
    try testing.expectEqual(carriedFilter(bytes, &good).len, carriedFilter(bytes, &c).len);
}

test "writer statistics: a copy hands on no bound longer than the column's values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fixtures = @import("../parquet/test_fixtures.zig");
    const nine = "\x09\x00\x00\x00\x00\x00\x00\x00";
    const long = nine ++ "\x00";
    for ([_][2][]const u8{ .{ nine, nine }, .{ long, nine }, .{ nine, long }, .{ long, long } }) |said| {
        var ci: schema.ColumnIndex = .{};
        try ci.null_pages.append(a, false);
        try ci.min_values.append(a, nine);
        try ci.max_values.append(a, said[1]);
        var index = thrift.Writer.init(a);
        try ci.write(&index);
        var file = try fixtures.StatsColumn.init(a, fixtures.statsLeaf(.INT64), .{ .min_value = nine, .max_value = said[0], .null_count = 0 });
        const chunk = &file.rg.columns.items[0];
        chunk.column_index_offset = 0;
        chunk.column_index_length = @intCast(index.bytes().len);
        const kept = said[0].len == 8;
        try std.testing.expectEqual(kept, writerPolicy(chunk, &file.fm).isTrust());
        const elem = file.fm.storedSchema(chunk.meta_data.?.leaf);
        try std.testing.expectEqual(said[1].len == 8, statistics.indexBoundsFit(index.bytes(), .INT64, elem));
        // The source keeps what it says.
        try std.testing.expect(chunk.meta_data.?.statistics != null and chunk.column_index_offset != null);
    }
}

test "writer page headers: copied V1/V2 chunks preserve payloads and relocate dictionary/data offsets" {
    const TestOut = struct {
        a: std.mem.Allocator,
        buf: std.ArrayList(u8) = .empty,
        pub fn pos(self: *const @This()) usize {
            return self.buf.items.len;
        }
        pub fn write(self: *@This(), data: []const u8) !void {
            try self.buf.appendSlice(self.a, data);
        }
        pub fn pad(self: *@This(), n: usize) !void {
            try self.buf.appendNTimes(self.a, 0, n);
        }
        pub fn copyRange(self: *@This(), _: ?std.posix.fd_t, _: usize, data: []const u8) !usize {
            try self.buf.appendSlice(self.a, data);
            return 0;
        }
    };
    for ([_][]const u8{
        "ci/fixtures/parquet/writer_headers_v1.parquet",
        "ci/fixtures/parquet/writer_headers_v2.parquet",
    }) |path| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const a = arena_state.allocator();
        const bytes = try @import("../parquet/test_fixtures.zig").readFileSlice(path, a);
        const meta = try metadata.open(a, bytes);
        try testing.expectEqual(
            writer_statistics.Policy.absent,
            meta.row_groups.items[0].columns.items[0].meta_data.?.writer_stats,
        );
        var out: TestOut = .{ .a = a };
        try out.write(&MAGIC);
        var new_cols: std.ArrayList(schema.ColumnChunk) = .empty;
        var raw_total: i64 = 0;
        for (meta.row_groups.items[0].columns.items) |*src_col| {
            var col = src_col.*;
            col.meta_data.?.writer_stats = writerPolicy(src_col, &meta);
            const copied = try copyPolicyChunk(a, &out, bytes, &col, false);
            try new_cols.append(a, copied);
            raw_total += copied.meta_data.?.total_uncompressed_size;
        }
        const output = out.buf.items;
        for (new_cols.items, 0..) |column, ci| {
            const old = meta.row_groups.items[0].columns.items[ci].meta_data.?;
            const new = column.meta_data.?;
            const before = chunkRange(&old, bytes.len).?;
            const after = chunkRange(&new, output.len).?;
            var bp = before.start;
            var ap = after.start;
            while (bp < before.start + before.len) {
                var br = thrift.Reader.init(bytes[bp..]);
                const bh = try schema.PageHeader.read(&br);
                var ar = thrift.Reader.init(output[ap..]);
                const ah = try schema.PageHeader.read(&ar);
                try testing.expectEqual(bh.type, ah.type);
                try testing.expectEqual(bh.crc, ah.crc);
                const n: usize = @intCast(bh.compressed_page_size);
                try testing.expectEqualSlices(u8, bytes[bp + br.pos ..][0..n], output[ap + ar.pos ..][0..n]);
                if (bh.type == .DICTIONARY_PAGE)
                    try testing.expectEqual(@as(i64, @intCast(ap)), new.dictionary_page_offset.?);
                if (bh.type == .DATA_PAGE or bh.type == .DATA_PAGE_V2)
                    try testing.expectEqual(@as(i64, @intCast(ap)), new.data_page_offset);
                bp += br.pos + n;
                ap += ar.pos + n;
            }
            try testing.expectEqual(after.start + after.len, ap);
            const saved_header_bytes = old.total_compressed_size - new.total_compressed_size;
            try testing.expectEqual(saved_header_bytes, old.total_uncompressed_size - new.total_uncompressed_size);
            if (ci < 3) try testing.expect(saved_header_bytes > 0);
        }
        try testing.expectEqual(raw_total, uncompressedBytes(new_cols.items));
    }
}

test "fastpath page index carry propagates OutOfMemory instead of dropping indexes" {
    const a = testing.allocator;
    var setup = std.heap.ArenaAllocator.init(a);
    defer setup.deinit();
    const sa = setup.allocator();

    // Build valid serialized ColumnIndex and OffsetIndex payloads.
    var ci_src: schema.ColumnIndex = .{ .boundary_order = .ASCENDING };
    try ci_src.null_pages.append(sa, false);
    try ci_src.min_values.append(sa, "aaa");
    try ci_src.max_values.append(sa, "zzz");
    var ci_w = thrift.Writer.init(sa);
    try ci_src.write(&ci_w);
    const ci_bytes = ci_w.bytes();

    var oi_src: schema.OffsetIndex = .{};
    try oi_src.page_locations.append(sa, .{ .offset = 100, .compressed_page_size = 64, .first_row_index = 0 });
    try oi_src.page_locations.append(sa, .{ .offset = 164, .compressed_page_size = 80, .first_row_index = 10 });
    var oi_w = thrift.Writer.init(sa);
    try oi_src.write(&oi_w);
    const oi_bytes = oi_w.bytes();

    // Build a synthetic input buffer holding both indexes at known offsets.
    const ci_off: i64 = 16;
    const oi_off: i64 = @intCast(16 + ci_bytes.len);
    const input = try sa.alloc(u8, @as(usize, @intCast(oi_off)) + oi_bytes.len);
    @memset(input, 0);
    @memcpy(input[@intCast(ci_off)..][0..ci_bytes.len], ci_bytes);
    @memcpy(input[@intCast(oi_off)..][0..oi_bytes.len], oi_bytes);

    // 1. reserializeColumnIndex returns OutOfMemory at every failing allocation.
    {
        var fail_idx: usize = 0;
        while (true) : (fail_idx += 1) {
            var fail = testing.FailingAllocator.init(a, .{ .fail_index = fail_idx });
            var aa = std.heap.ArenaAllocator.init(fail.allocator());
            defer aa.deinit();
            const res = reserializeColumnIndex(aa.allocator(), ci_bytes);
            if (res) |out| {
                try testing.expect(out != null);
                try testing.expect(out.?.len > 0);
                break;
            } else |err| {
                try testing.expectEqual(error.OutOfMemory, err);
            }
        }
        try testing.expect(fail_idx > 0);
    }

    // 2. reserializeOffsetIndexShifted returns OutOfMemory at every failing allocation.
    {
        var fail_idx: usize = 0;
        while (true) : (fail_idx += 1) {
            var fail = testing.FailingAllocator.init(a, .{ .fail_index = fail_idx });
            var aa = std.heap.ArenaAllocator.init(fail.allocator());
            defer aa.deinit();
            const res = reserializeOffsetIndexShifted(aa.allocator(), oi_bytes, 32);
            if (res) |out| {
                try testing.expect(out != null);
                try testing.expect(out.?.len > 0);
                break;
            } else |err| {
                try testing.expectEqual(error.OutOfMemory, err);
            }
        }
        try testing.expect(fail_idx > 0);
    }

    // 3. rebaseChunk propagates OutOfMemory both for input-offset indexes and pre-carried *_out buffers.
    const chunk_from_file: schema.ColumnChunk = .{
        .file_path = null,
        .file_offset = 0,
        .meta_data = null,
        .column_index_offset = ci_off,
        .column_index_length = @intCast(ci_bytes.len),
        .offset_index_offset = oi_off,
        .offset_index_length = @intCast(oi_bytes.len),
    };
    const chunk_from_out: schema.ColumnChunk = .{
        .file_path = null,
        .file_offset = 0,
        .meta_data = null,
        .column_index_out = ci_bytes,
        .offset_index_out = oi_bytes,
    };
    for ([_]schema.ColumnChunk{ chunk_from_file, chunk_from_out }) |src_chunk| {
        var fail_idx: usize = 0;
        while (true) : (fail_idx += 1) {
            var fail = testing.FailingAllocator.init(a, .{ .fail_index = fail_idx });
            var aa = std.heap.ArenaAllocator.init(fail.allocator());
            defer aa.deinit();
            const res = rebaseChunk(aa.allocator(), input, &src_chunk, 16);
            if (res) |out| {
                try testing.expect(out.column_index_out.len > 0);
                try testing.expect(out.offset_index_out.len > 0);
                break;
            } else |err| {
                try testing.expectEqual(error.OutOfMemory, err);
            }
        }
        try testing.expect(fail_idx > 0);
    }

    // 4. Corrupt Thrift bytes and overflowing delta still return null (not an error).
    try testing.expectEqual(@as(?[]const u8, null), try reserializeColumnIndex(sa, &.{ 0xFF, 0xFF }));
    try testing.expectEqual(@as(?[]const u8, null), try reserializeOffsetIndexShifted(sa, &.{ 0xFF, 0xFF }, 0));
    try testing.expectEqual(@as(?[]const u8, null), try reserializeOffsetIndexShifted(sa, oi_bytes, std.math.maxInt(i64)));
}
