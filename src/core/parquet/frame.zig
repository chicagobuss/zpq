//! A Parquet row group as it is stored: what `Frame.metadata` of the contract points to when nobody decoded it.
const std = @import("std");
const schema = @import("../schema.zig");
const thrift = @import("../thrift.zig");
const Allocator = std.mem.Allocator;

/// If such a frame has bytes, they are one piece of the file, from `byte_origin` on, that covers every chunk of the row
/// group.
pub const format = "parquet/rg-v1";

pub const RawRowGroup = struct {
    /// The file's schema and who wrote it. A copy has no row groups in it.
    meta: *const schema.FileMetaData,
    rg: *const schema.RowGroup,
    /// Where in the file `Frame.bytes` begins (0 when `Frame.bytes` is empty for projected runs).
    byte_origin: usize,
    /// One entry per output leaf in output order. If empty, all chunks of the row group are in `Frame.bytes`.
    /// Whole contiguous copies may carry both `Frame.bytes` and `chunks` slicing into that span plus
    /// out-of-span metadata (`column_index`, `offset_index`, `bloom`).
    chunks: []const Chunk = &.{},
    /// Borrowed descriptor for the source file while the frame is lent (for block sharing); `clone` and
    /// `cloneWithSpan` always clear this to null so a closed descriptor can never be used after `retain`.
    fd: ?std.posix.fd_t = null,
    /// Plan source index (`SourceId.index()`) that produced this frame. Combined with `file_id` and `stamp`
    /// as the writer's per-attempt dup'd descriptor cache key so two sources in a `UNION ALL` never collide.
    source_id: usize = 0,
    /// Index of this file within its source's list of files.
    file_id: usize = 0,
    /// Full-precision file stamp matching `local_fs.Stamp` / `local.version`, verified before and after range copies.
    stamp: ?Stamp = null,
    /// What follows this row group in the reader's output order, when known from the footer ahead of time.
    /// Writers use this to skip staging a small row group that cannot coalesce with the next one.
    next: Next = .unknown,

    pub const Next = union(enum) {
        unknown,
        none,
        known: struct {
            rows: usize,
            /// Sum of `total_uncompressed_size` across all copied columns; 0 means unknown (check rows only).
            uncompressed_bytes: u64 = 0,
        },
    };

    /// One kept column chunk of the row group, in output leaf order.
    pub const Chunk = struct {
        /// Column index in `rg.columns` (the original source row group).
        leaf: usize,
        /// Absolute file offset of `bytes[0]` in the source file.
        origin: u64,
        /// Encoded page bytes of this chunk (may slice into `Frame.bytes` for contiguous whole-RG copies).
        bytes: []const u8,
        /// Serialized ColumnIndex bytes outside the page span, or null when the source has none.
        column_index: ?[]const u8 = null,
        /// Serialized OffsetIndex bytes outside the page span, or null when the source has none.
        offset_index: ?[]const u8 = null,
        /// Serialized Bloom filter (header + bitset) outside the page span, or null when the source has none.
        bloom: ?[]const u8 = null,
    };

    /// Full-precision file identity matching `local_fs.Stamp` field-for-field without pulling OS I/O into `core/`.
    pub const Stamp = struct {
        dev: u64,
        ino: u64,
        size: u64,
        mtime_sec: i64,
        mtime_nsec: u32,
    };

    /// All that a writer asks of the row group and its file, in the memory of `a`.
    pub fn clone(g: RawRowGroup, a: Allocator) !RawRowGroup {
        return g.cloneWithSpan(a, &.{}, &.{});
    }

    /// `clone`, re-slicing any `chunks[i].bytes` that fell inside `old_span` into `new_span` so a shared contiguous
    /// row-group span is copied once instead of twice. Always clears borrowed `fd` to null while keeping `origin`s,
    /// `source_id`, `file_id`, `stamp`, `column_orders`, and owned copies of indexes and Bloom filters.
    pub fn cloneWithSpan(g: RawRowGroup, a: Allocator, old_span: []const u8, new_span: []const u8) !RawRowGroup {
        const meta = try a.create(schema.FileMetaData);
        meta.* = .{
            .version = g.meta.version,
            .schema = .fromOwnedSlice(try cloneSchema(a, g.meta.schema.items)),
            .num_rows = g.meta.num_rows,
            .created_by = if (g.meta.created_by) |by| try a.dupe(u8, by) else null,
            .original_created_by = if (g.meta.original_created_by) |by| try a.dupe(u8, by) else null,
            .row_groups = .empty,
            .column_orders = if (g.meta.column_orders) |orders| .fromOwnedSlice(try a.dupe(i16, orders.items)) else null,
            .stored = if (g.meta.stored) |own| try cloneSchema(a, own) else null,
        };
        const rg = try a.create(schema.RowGroup);
        rg.* = try cloneRowGroup(a, g.rg);
        for (g.rg.columns.items, rg.columns.items) |*src, *dst| {
            if (dst.meta_data) |*cm| {
                cm.leaf = src.meta_data.?.leaf;
                cm.writer_stats = src.meta_data.?.writer_stats;
            }
            if (src.bloom_out.len > 0) dst.bloom_out = try a.dupe(u8, src.bloom_out);
            if (src.column_index_out.len > 0) dst.column_index_out = try a.dupe(u8, src.column_index_out);
            if (src.offset_index_out.len > 0) dst.offset_index_out = try a.dupe(u8, src.offset_index_out);
        }
        const chunks = if (g.chunks.len == 0) &.{} else blk: {
            const out = try a.alloc(Chunk, g.chunks.len);
            for (g.chunks, out) |c, *dst| {
                dst.* = .{
                    .leaf = c.leaf,
                    .origin = c.origin,
                    .bytes = reslice(old_span, new_span, c.bytes) orelse try a.dupe(u8, c.bytes),
                    .column_index = if (c.column_index) |b| try a.dupe(u8, b) else null,
                    .offset_index = if (c.offset_index) |b| try a.dupe(u8, b) else null,
                    .bloom = if (c.bloom) |b| try a.dupe(u8, b) else null,
                };
            }
            break :blk out;
        };
        return .{
            .meta = meta,
            .rg = rg,
            .byte_origin = g.byte_origin,
            .chunks = chunks,
            .fd = null,
            .source_id = g.source_id,
            .file_id = g.file_id,
            .stamp = g.stamp,
            .next = g.next,
        };
    }
};

fn reslice(old_span: []const u8, new_span: []const u8, sub: []const u8) ?[]const u8 {
    if (old_span.len == 0 or old_span.len != new_span.len or sub.len == 0) return null;
    const base = @intFromPtr(old_span.ptr);
    const end = base + old_span.len;
    const p = @intFromPtr(sub.ptr);
    if (p < base or p > end or sub.len > end - p) return null;
    return new_span[p - base ..][0..sub.len];
}

/// Written and read back, since the elements hold many slices of the footer they came from.
pub fn cloneSchema(a: Allocator, from: []const schema.SchemaElement) ![]schema.SchemaElement {
    const all = try a.alloc(schema.SchemaElement, from.len);
    for (from, all) |*one, *own| {
        var writer: thrift.Writer = .init(a);
        try one.write(&writer);
        var reader: thrift.Reader = .init(try a.dupe(u8, writer.bytes()));
        own.* = try .read(&reader);
    }
    return all;
}

/// What a footer has of a row group. Left behind are the Bloom filters and indexes that go with it, and what only holds
/// for the file it is from: the numbers of its leaves and how far its writer's statistics are trusted.
pub fn cloneRowGroup(a: Allocator, from: *const schema.RowGroup) !schema.RowGroup {
    var writer: thrift.Writer = .init(a);
    try from.write(&writer);
    var reader: thrift.Reader = .init(try a.dupe(u8, writer.bytes()));
    return .read(a, &reader);
}

test "frame: cloneWithSpan owns metadata, reslices shared span, keeps stamp, and clears borrowed fd" {
    const t = std.testing;
    var src_arena = std.heap.ArenaAllocator.init(t.allocator);
    defer src_arena.deinit();
    const sa = src_arena.allocator();

    const span = try sa.dupe(u8, "AAAABBBBCCCC");
    const ci = try sa.dupe(u8, "col-idx");
    const oi = try sa.dupe(u8, "off-idx");
    const bl = try sa.dupe(u8, "bloom-bits");
    const separate = try sa.dupe(u8, "SEPARATE");

    var col_orders: std.ArrayList(i16) = .empty;
    try col_orders.appendSlice(sa, &.{ 1, 1 });
    var elems: std.ArrayList(schema.SchemaElement) = .empty;
    try elems.append(sa, .{ .name = "schema", .type = null, .type_length = null, .repetition_type = null, .num_children = 1, .scale = null, .precision = null, .field_id = null });
    try elems.append(sa, .{ .name = "a", .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .num_children = null, .scale = null, .precision = null, .field_id = null });
    var cols: std.ArrayList(schema.ColumnChunk) = .empty;
    try cols.append(sa, .{ .file_path = null, .file_offset = 4, .bloom_out = bl, .meta_data = .{
        .type = .INT64,
        .encodings = .empty,
        .path_in_schema = .empty,
        .leaf = .of(0),
        .writer_stats = .absent,
        .codec = .UNCOMPRESSED,
        .num_values = 10,
        .total_uncompressed_size = 12,
        .total_compressed_size = 12,
        .data_page_offset = 4,
        .index_page_offset = null,
        .dictionary_page_offset = null,
    } });
    const src_meta: schema.FileMetaData = .{
        .version = 2,
        .schema = elems,
        .num_rows = 10,
        .created_by = "test-writer",
        .row_groups = .empty,
        .column_orders = col_orders,
    };
    const src_rg: schema.RowGroup = .{ .columns = cols, .total_byte_size = 12, .num_rows = 10 };
    const chunks = [_]RawRowGroup.Chunk{
        .{ .leaf = 0, .origin = 100, .bytes = span[0..4], .column_index = ci, .offset_index = oi, .bloom = bl },
        .{ .leaf = 2, .origin = 500, .bytes = separate, .column_index = null, .offset_index = null, .bloom = null },
    };
    const stamp: RawRowGroup.Stamp = .{ .dev = 7, .ino = 42, .size = 999, .mtime_sec = 1700000000, .mtime_nsec = 123456789 };
    const fake_fd: std.posix.fd_t = if (@import("builtin").os.tag == .windows) @ptrFromInt(8) else 3;
    const orig: RawRowGroup = .{
        .meta = &src_meta,
        .rg = &src_rg,
        .byte_origin = 100,
        .chunks = &chunks,
        .fd = fake_fd,
        .source_id = 2,
        .file_id = 5,
        .stamp = stamp,
        .next = .{ .known = .{ .rows = 20, .uncompressed_bytes = 128 } },
    };

    var dst_arena = std.heap.ArenaAllocator.init(t.allocator);
    defer dst_arena.deinit();
    const da = dst_arena.allocator();
    const new_span = try da.dupe(u8, span);
    const cloned = try orig.cloneWithSpan(da, span, new_span);

    // Free source arena completely to prove the clone owns every byte.
    src_arena.deinit();
    src_arena = std.heap.ArenaAllocator.init(t.allocator);

    try t.expectEqual(@as(?std.posix.fd_t, null), cloned.fd);
    try t.expectEqual(@as(usize, 2), cloned.source_id);
    try t.expectEqual(@as(usize, 5), cloned.file_id);
    try t.expectEqual(stamp, cloned.stamp.?);
    try t.expectEqual(RawRowGroup.Next{ .known = .{ .rows = 20, .uncompressed_bytes = 128 } }, cloned.next);
    try t.expectEqualSlices(i16, &.{ 1, 1 }, cloned.meta.column_orders.?.items);
    try t.expectEqualStrings("bloom-bits", cloned.rg.columns.items[0].bloom_out);
    // Of the same file, so its column has the same number, and its writer is trusted as far.
    try t.expectEqual(schema.LeafId.of(0), cloned.rg.columns.items[0].meta_data.?.leaf);
    const Policy = @import("writer_statistics.zig").Policy;
    try t.expectEqual(Policy.absent, cloned.rg.columns.items[0].meta_data.?.writer_stats);
    try t.expectEqual(@as(usize, 2), cloned.chunks.len);
    // Chunk 0 was inside old_span -> re-sliced directly into new_span without a second copy.
    try t.expectEqual(@intFromPtr(new_span.ptr), @intFromPtr(cloned.chunks[0].bytes.ptr));
    try t.expectEqualStrings("AAAA", cloned.chunks[0].bytes);
    try t.expectEqualStrings("col-idx", cloned.chunks[0].column_index.?);
    try t.expectEqualStrings("off-idx", cloned.chunks[0].offset_index.?);
    try t.expectEqualStrings("bloom-bits", cloned.chunks[0].bloom.?);
    // Chunk 1 was outside old_span -> duped cleanly.
    try t.expectEqual(@as(usize, 2), cloned.chunks[1].leaf);
    try t.expectEqual(@as(u64, 500), cloned.chunks[1].origin);
    try t.expectEqualStrings("SEPARATE", cloned.chunks[1].bytes);
    try t.expectEqual(@as(?[]const u8, null), cloned.chunks[1].column_index);
}
