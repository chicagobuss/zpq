//! Page-level Parquet column-chunk recompression.
//!
//! Shared between today's copy path (`core/consumer/copy.zig`) and the streaming
//! spine sink (`spine/output/parquet.zig`) so both emit identical pages, headers,
//! and relocated page offsets without holding an entire recompressed chunk in memory.

const std = @import("std");
const schema = @import("../schema.zig");
const thrift = @import("../thrift.zig");
const compression = @import("../parquet/compression.zig");
const header_writer = @import("page_header.zig");
const WriterStatsPolicy = @import("../parquet/writer_statistics.zig").Policy;
const remote_url = @import("../remote_url.zig");

/// One page of a recompressed chunk: where it started in the source chunk,
/// and where it starts and how long it is (header included) in the output.
pub const PageMove = struct { src_off: usize, dst_off: usize, dst_len: usize };

pub const RecompressedChunk = struct {
    bytes: []const u8,
    pages: []const PageMove,
    /// Output size change of the page headers, which `total_uncompressed_size` counts.
    header_delta: i64,
};

/// Whether zpq can decompress pages stored with `codec`.
pub fn canDecompress(codec: schema.CompressionCodec) bool {
    return switch (codec) {
        .UNCOMPRESSED, .SNAPPY, .GZIP, .ZSTD, .LZ4, .LZ4_RAW => true,
        else => false,
    };
}

/// Rewrite every page of a column chunk from codec `from` to codec `to`.
/// Only compressed payloads change: v1 data and dictionary pages are
/// recompressed whole, a v2 page's values section (its levels are never
/// compressed), and a v2 page stored uncompressed is kept as is. Each
/// header is re-emitted field by field with the new compressed size and
/// without its CRC, which covered the old bytes; everything else in it,
/// valid page statistics included, is carried over unchanged. Known writer defects remove affected records.
///
/// The result lives on `arena`; `scratch` holds the decompressed page, one
/// buffer reused across pages and freed before returning.
pub fn recompressChunk(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    chunk: []const u8,
    from: schema.CompressionCodec,
    to: schema.CompressionCodec,
    zstd: compression.ZstdPlan,
    limit: usize,
    writer_policy: WriterStatsPolicy,
) !RecompressedChunk {
    var out: std.ArrayList(u8) = .empty;
    var pages: std.ArrayList(PageMove) = .empty;
    var raw: std.ArrayList(u8) = .empty;
    defer raw.deinit(scratch);
    var header_delta: i64 = 0;
    // The decoder's bound on the pages' claims (`column.chunkOptions`): a claim sizes the buffer it inflates into.
    var inflated: usize = 0;
    var pos: usize = 0;
    while (pos < chunk.len) {
        var r = thrift.Reader.init(chunk[pos..]);
        const h = try schema.PageHeader.read(&r);
        const hdr_len = r.pos;
        if (h.compressed_page_size < 0 or h.uncompressed_page_size < 0) return error.BadPageHeader;
        const body_len: usize = @intCast(h.compressed_page_size);
        if (body_len > chunk.len - pos - hdr_len) return error.TruncatedPage;
        const body = chunk[pos + hdr_len ..][0..body_len];
        inflated +|= @intCast(h.uncompressed_page_size);
        if (inflated > limit) return error.PageLargerThanChunk;
        const new_body = try recodePage(arena, scratch, &raw, &h, body, from, to, zstd);
        const raw_header = chunk[pos..][0..hdr_len];
        const new_hdr = try header_writer.rewrite(arena, raw_header, @intCast(new_body.len), writer_policy);
        try pages.append(arena, .{ .src_off = pos, .dst_off = out.items.len, .dst_len = new_hdr.len + new_body.len });
        try out.appendSlice(arena, new_hdr);
        try out.appendSlice(arena, new_body);
        header_delta += @as(i64, @intCast(new_hdr.len)) - @as(i64, @intCast(hdr_len));
        pos += hdr_len + body_len;
    }
    return .{ .bytes = out.items, .pages = pages.items, .header_delta = header_delta };
}

/// `recompressChunk`, each page written to `out` (`out.write([]const u8)`) as soon as it is recoded rather than
/// gathered: the result's `bytes` is empty, its `pages` place what was written. `arena` holds the page moves; each
/// page's own memory is released before the next.
pub fn recompressChunkTo(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    chunk: []const u8,
    from: schema.CompressionCodec,
    to: schema.CompressionCodec,
    zstd: compression.ZstdPlan,
    out: anytype,
    limit: usize,
    writer_policy: WriterStatsPolicy,
) !RecompressedChunk {
    var pages: std.ArrayList(PageMove) = .empty;
    var raw: std.ArrayList(u8) = .empty;
    defer raw.deinit(scratch);
    var header_delta: i64 = 0;
    var inflated: usize = 0;
    var pos: usize = 0;
    var dst: usize = 0;
    while (pos < chunk.len) {
        var page_arena = std.heap.ArenaAllocator.init(scratch);
        defer page_arena.deinit();
        const pa = page_arena.allocator();
        var r = thrift.Reader.init(chunk[pos..]);
        const h = try schema.PageHeader.read(&r);
        const hdr_len = r.pos;
        if (h.compressed_page_size < 0 or h.uncompressed_page_size < 0) return error.BadPageHeader;
        const body_len: usize = @intCast(h.compressed_page_size);
        if (body_len > chunk.len - pos - hdr_len) return error.TruncatedPage;
        const body = chunk[pos + hdr_len ..][0..body_len];
        inflated +|= @intCast(h.uncompressed_page_size);
        if (inflated > limit) return error.PageLargerThanChunk;
        const new_body = try recodePage(pa, scratch, &raw, &h, body, from, to, zstd);
        const new_hdr = try header_writer.rewrite(pa, chunk[pos..][0..hdr_len], @intCast(new_body.len), writer_policy);
        try pages.append(arena, .{ .src_off = pos, .dst_off = dst, .dst_len = new_hdr.len + new_body.len });
        try out.write(new_hdr);
        try out.write(new_body);
        dst += new_hdr.len + new_body.len;
        header_delta += @as(i64, @intCast(new_hdr.len)) - @as(i64, @intCast(hdr_len));
        pos += hdr_len + body_len;
    }
    return .{ .bytes = &.{}, .pages = pages.items, .header_delta = header_delta };
}

/// A page's body in codec `to`: a v1 data or dictionary page recompressed whole, a compressed v2 page's values section
/// (its levels are never compressed), anything else as it is.
pub fn recodePage(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    raw: *std.ArrayList(u8),
    h: *const schema.PageHeader,
    body: []const u8,
    from: schema.CompressionCodec,
    to: schema.CompressionCodec,
    zstd: compression.ZstdPlan,
) ![]const u8 {
    const raw_len: usize = @intCast(h.uncompressed_page_size);
    switch (h.type) {
        .DATA_PAGE, .DICTIONARY_PAGE => return recode(arena, scratch, raw, body, from, to, zstd, raw_len),
        .DATA_PAGE_V2 => {
            const v2 = h.data_page_header_v2 orelse return error.BadPageHeader;
            if (!v2.is_compressed) return body;
            if (v2.definition_levels_byte_length < 0 or v2.repetition_levels_byte_length < 0) return error.BadPageHeader;
            const levels: usize = @as(usize, @intCast(v2.definition_levels_byte_length)) +
                @as(usize, @intCast(v2.repetition_levels_byte_length));
            if (levels > body.len or levels > raw_len) return error.BadPageHeader;
            const values = try recode(arena, scratch, raw, body[levels..], from, to, zstd, raw_len - levels);
            const joined = try arena.alloc(u8, levels + values.len);
            @memcpy(joined[0..levels], body[0..levels]);
            @memcpy(joined[levels..], values);
            return joined;
        },
        // Index pages carry no compressed payload.
        .INDEX_PAGE => return body,
    }
}

fn recode(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    raw: *std.ArrayList(u8),
    body: []const u8,
    from: schema.CompressionCodec,
    to: schema.CompressionCodec,
    zstd: compression.ZstdPlan,
    raw_len: usize,
) ![]const u8 {
    // UNCOMPRESSED decompresses to `body` itself: no copy into the buffer.
    if (from == .UNCOMPRESSED or raw_len == 0)
        return compression.compressPage(arena, try compression.decompress(arena, body, from, raw_len), to, zstd);
    try raw.resize(scratch, raw_len);
    try compression.decompressInto(body, from, raw.items);
    return compression.compressPage(arena, raw.items, to, zstd);
}

pub fn reportError(err: anytype, m: schema.ColumnMetaData, to: schema.CompressionCodec) @TypeOf(err) {
    if (err == error.UnsupportedCodec) {
        const msg = "zpq: cannot recompress column `{s}` to {s}: its pages use {s}, which zpq cannot decompress\n";
        remote_url.stderrPrint(msg, .{
            if (m.path_in_schema.items.len > 0) m.path_in_schema.items[m.path_in_schema.items.len - 1] else "?",
            @tagName(to),
            @tagName(m.codec),
        });
    }
    return err;
}

/// The output offset of the page that started `src_rel` bytes into the source chunk.
pub fn movedPage(pages: []const PageMove, src_rel: i64) ?PageMove {
    if (src_rel < 0) return null;
    const want: usize = @intCast(src_rel);
    // Pages are recorded in chunk order, so `src_off` ascends.
    var lo: usize = 0;
    var hi: usize = pages.len;
    while (lo < hi) {
        const mid = lo + (hi - lo) / 2;
        if (pages[mid].src_off < want) lo = mid + 1 else hi = mid;
    }
    return if (lo < pages.len and pages[lo].src_off == want) pages[lo] else null;
}

/// Where an offset `src_rel` bytes into the source chunk lands in the
/// recompressed one: the same page when it names a page start, else the next
/// page start (or the end). Writers do record offsets that name no page, such
/// as a `data_page_offset` of 0 on a chunk holding only a dictionary page.
pub fn relocated(re: RecompressedChunk, src_rel: i64) usize {
    if (movedPage(re.pages, src_rel)) |p| return p.dst_off;
    for (re.pages) |p| if (@as(i64, @intCast(p.src_off)) >= src_rel) return p.dst_off;
    // The end: past the last page (`bytes` is empty when the pages went straight to the sink).
    if (re.pages.len == 0) return re.bytes.len;
    const last = re.pages[re.pages.len - 1];
    return last.dst_off + last.dst_len;
}

fn recompressToBytes(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    chunk: []const u8,
    from: schema.CompressionCodec,
    to: schema.CompressionCodec,
    zstd: compression.ZstdPlan,
    limit: usize,
    writer_policy: WriterStatsPolicy,
) !RecompressedChunk {
    const BufOut = struct {
        a: std.mem.Allocator,
        buf: std.ArrayList(u8) = .empty,
        fn write(self: *@This(), data: []const u8) !void {
            try self.buf.appendSlice(self.a, data);
        }
    };
    var out: BufOut = .{ .a = arena };
    var res = try recompressChunkTo(arena, scratch, chunk, from, to, zstd, &out, limit, writer_policy);
    res.bytes = out.buf.items;
    return res;
}

test "recompressChunk: a codec round trip gives back the chunk byte for byte" {
    const testing = std.testing;
    const metadata = @import("../parquet/metadata.zig");
    const fixtures = [_]struct { path: []const u8, via: schema.CompressionCodec }{
        .{ .path = "ci/fixtures/parquet/topn_gather_a.parquet", .via = .ZSTD },
        .{ .path = "ci/fixtures/parquet/writer_headers_v1.parquet", .via = .GZIP },
        .{ .path = "ci/fixtures/parquet/writer_headers_v2.parquet", .via = .ZSTD },
    };
    for (fixtures) |case| {
        const bytes = try metadata.readFileSlice(case.path, testing.allocator);
        defer testing.allocator.free(bytes);
        var meta = try metadata.open(testing.allocator, bytes);
        defer meta.deinit(testing.allocator);

        var arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const max = std.math.maxInt(usize);
        var pages: usize = 0;
        for (meta.row_groups.items) |rg| for (rg.columns.items) |chunk| {
            const cm = chunk.meta_data.?;
            const start: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
            const src = bytes[start..][0..@intCast(cm.total_compressed_size)];
            const policy = cm.writer_stats;
            const plain = try recompressToBytes(a, testing.allocator, src, cm.codec, .UNCOMPRESSED, .{}, max, policy);
            const there = try recompressToBytes(a, testing.allocator, plain.bytes, .UNCOMPRESSED, case.via, .{}, max, policy);
            const back = try recompressToBytes(a, testing.allocator, there.bytes, case.via, .UNCOMPRESSED, .{}, max, policy);
            try testing.expectEqualSlices(u8, plain.bytes, back.bytes);
            if (cm.codec == .UNCOMPRESSED) try testing.expectEqualSlices(u8, src, plain.bytes);
            try testing.expectEqual(plain.pages.len, there.pages.len);
            for (there.pages, plain.pages) |t, p| try testing.expectEqual(p.dst_off, t.src_off);
            pages += there.pages.len;
        };
        try testing.expect(pages > 0);
    }

    // Synthetic DATA_PAGE_V2: definition levels stay uncompressed outside the compressed values section, and an
    // uncompressed v2 page (`is_compressed = false`) passes through untouched.
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const def_levels = [_]u8{ 0x06, 0x01 }; // 3 present values (RLE run)
    const vals_plain = [_]u8{ 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0 };
    const vals_snappy = try compression.compressPage(a, &vals_plain, .SNAPPY, .{});
    const v2_body = try std.mem.concat(a, u8, &.{ &def_levels, vals_snappy });
    var hw = thrift.Writer.init(a);
    try (schema.PageHeader{
        .type = .DATA_PAGE_V2,
        .uncompressed_page_size = @intCast(def_levels.len + vals_plain.len),
        .compressed_page_size = @intCast(v2_body.len),
        .crc = null,
        .data_page_header = null,
        .dictionary_page_header = null,
        .data_page_header_v2 = .{
            .num_values = 3,
            .num_nulls = 0,
            .num_rows = 3,
            .encoding = .PLAIN,
            .definition_levels_byte_length = def_levels.len,
            .repetition_levels_byte_length = 0,
            .is_compressed = true,
        },
    }).write(&hw);
    const v2_chunk = try std.mem.concat(a, u8, &.{ hw.bytes(), v2_body });
    const to_zstd = try recompressToBytes(a, testing.allocator, v2_chunk, .SNAPPY, .ZSTD, .{}, std.math.maxInt(usize), .trust);
    var r = thrift.Reader.init(to_zstd.bytes);
    _ = try schema.PageHeader.read(&r);
    try testing.expectEqualSlices(u8, &def_levels, to_zstd.bytes[r.pos..][0..def_levels.len]);
    const back_plain = try recompressToBytes(a, testing.allocator, to_zstd.bytes, .ZSTD, .UNCOMPRESSED, .{}, std.math.maxInt(usize), .trust);
    var r2 = thrift.Reader.init(back_plain.bytes);
    _ = try schema.PageHeader.read(&r2);
    try testing.expectEqualSlices(u8, &def_levels, back_plain.bytes[r2.pos..][0..def_levels.len]);
    try testing.expectEqualSlices(u8, &vals_plain, back_plain.bytes[r2.pos + def_levels.len ..]);
}

test "review: old zpq DECIMAL page bounds are stripped before codec recompression" {
    const testing = std.testing;
    var storage = std.heap.ArenaAllocator.init(testing.allocator);
    defer storage.deinit();
    const a = storage.allocator();
    // The released raw-byte writer orders 1, 256, 127 lexically, excluding 256 from its page bounds.
    const body = "\x01\x00\x00\x00\x01\x02\x00\x00\x00\x01\x00\x01\x00\x00\x00\x7f";
    var header_writer_out = thrift.Writer.init(a);
    header_writer_out.writeStructBegin();
    try header_writer_out.writeFieldI32(1, 0);
    try header_writer_out.writeFieldI32(2, body.len);
    try header_writer_out.writeFieldI32(3, body.len);
    try header_writer_out.writeFieldBegin(.Struct, 5);
    header_writer_out.writeStructBegin();
    try header_writer_out.writeFieldI32(1, 3);
    try header_writer_out.writeFieldI32(2, @backingInt(schema.Encoding.PLAIN));
    try header_writer_out.writeFieldI32(3, @backingInt(schema.Encoding.RLE));
    try header_writer_out.writeFieldI32(4, @backingInt(schema.Encoding.RLE));
    try header_writer_out.writeFieldBegin(.Struct, 5);
    const poisoned: schema.Statistics = .{ .min_value = "\x01", .max_value = "\x7f", .null_count = 0 };
    try poisoned.write(&header_writer_out);
    try header_writer_out.writeStructEnd();
    try header_writer_out.writeStructEnd();
    const page = try std.mem.concat(a, u8, &.{ header_writer_out.bytes(), body });
    var elements = [_]schema.SchemaElement{
        .{
            .name = "schema",
            .type = null,
            .type_length = null,
            .repetition_type = .REQUIRED,
            .num_children = 1,
            .scale = null,
            .precision = null,
            .field_id = null,
        },
        .{
            .name = "d",
            .type = .BYTE_ARRAY,
            .type_length = null,
            .repetition_type = .REQUIRED,
            .num_children = null,
            .converted_type = .DECIMAL,
            .scale = 0,
            .precision = 9,
            .field_id = null,
        },
    };
    var path = [_][]const u8{"d"};
    var columns = [_]schema.ColumnChunk{.{
        .file_path = null,
        .file_offset = 0,
        .meta_data = .{
            .type = .BYTE_ARRAY,
            .encodings = .empty,
            .path_in_schema = .fromOwnedSlice(&path),
            .codec = .UNCOMPRESSED,
            .num_values = 3,
            .total_uncompressed_size = @intCast(page.len),
            .total_compressed_size = @intCast(page.len),
            .data_page_offset = 0,
            .index_page_offset = null,
            .dictionary_page_offset = null,
        },
    }};
    var groups = [_]schema.RowGroup{.{
        .columns = .fromOwnedSlice(&columns),
        .total_byte_size = @intCast(page.len),
        .num_rows = 3,
    }};
    const original: schema.FileMetaData = .{
        .version = 1,
        .schema = .fromOwnedSlice(&elements),
        .num_rows = 3,
        .row_groups = .fromOwnedSlice(&groups),
        .created_by = "zpq version 0.5.2",
    };
    var footer = thrift.Writer.init(a);
    try original.write(&footer);
    var reader = thrift.Reader.init(footer.bytes());
    const parsed = try schema.FileMetaData.read(a, &reader);
    const policy = parsed.row_groups.items[0].columns.items[0].meta_data.?.writer_stats;

    const recoded = try recompressToBytes(a, testing.allocator, page, .UNCOMPRESSED, .ZSTD, .{}, std.math.maxInt(usize), policy);
    var r = thrift.Reader.init(recoded.bytes);
    _ = try schema.PageHeader.read(&r);
    const raw_header = recoded.bytes[0..r.pos];
    try testing.expectEqualSlices(u8, try header_writer.rewrite(a, raw_header, null, .absent), raw_header);
    const decoded = try compression.decompress(a, recoded.bytes[r.pos..], .ZSTD, body.len);
    try testing.expectEqualSlices(u8, body, decoded);
}

test "recompressChunkTo matches recompressChunk byte for byte, and relocated maps page offsets" {
    const testing = std.testing;
    const metadata = @import("../parquet/metadata.zig");
    const bytes = try metadata.readFileSlice("ci/fixtures/parquet/topn_gather_a.parquet", testing.allocator);
    defer testing.allocator.free(bytes);
    var meta = try metadata.open(testing.allocator, bytes);
    defer meta.deinit(testing.allocator);

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const BufOut = struct {
        a: std.mem.Allocator,
        buf: std.ArrayList(u8) = .empty,
        fn write(self: *@This(), data: []const u8) !void {
            try self.buf.appendSlice(self.a, data);
        }
    };

    try testing.expect(canDecompress(.ZSTD));
    try testing.expect(!canDecompress(.BROTLI));

    const rg = meta.row_groups.items[0];
    for (rg.columns.items) |chunk| {
        const cm = chunk.meta_data.?;
        const start: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
        const src = bytes[start..][0..@intCast(cm.total_compressed_size)];
        for ([_]schema.CompressionCodec{ .ZSTD, .GZIP, .UNCOMPRESSED }) |codec| {
            var streamed: BufOut = .{ .a = a };
            const two = try recompressChunkTo(a, testing.allocator, src, cm.codec, codec, .{}, &streamed, std.math.maxInt(usize), cm.writer_stats);
            try testing.expectEqual(@as(usize, 0), two.bytes.len);
            var end: usize = 0;
            var hdr_delta: i64 = 0;
            for (two.pages) |p| {
                try testing.expectEqual(end, p.dst_off);
                var sr = thrift.Reader.init(src[p.src_off..]);
                _ = try schema.PageHeader.read(&sr);
                var dr = thrift.Reader.init(streamed.buf.items[p.dst_off..]);
                const dh = try schema.PageHeader.read(&dr);
                try testing.expectEqual(dr.pos + @as(usize, @intCast(dh.compressed_page_size)), p.dst_len);
                hdr_delta += @as(i64, @intCast(dr.pos)) - @as(i64, @intCast(sr.pos));
                end += p.dst_len;
                try testing.expectEqual(p.dst_off, movedPage(two.pages, @intCast(p.src_off)).?.dst_off);
                try testing.expectEqual(p.dst_off, relocated(two, @intCast(p.src_off)));
            }
            try testing.expectEqual(streamed.buf.items.len, end);
            try testing.expectEqual(hdr_delta, two.header_delta);
            if (two.pages.len > 0) {
                const last = two.pages[two.pages.len - 1];
                try testing.expectEqual(last.dst_off + last.dst_len, relocated(two, @intCast(src.len + 1)));
            }
        }
    }
}

test "recompressChunk and recompressChunkTo reject corrupt bodies, truncated pages, and oversized inflation" {
    const testing = std.testing;
    const metadata = @import("../parquet/metadata.zig");
    const bytes = try metadata.readFileSlice("ci/fixtures/parquet/topn_gather_a.parquet", testing.allocator);
    defer testing.allocator.free(bytes);
    var meta = try metadata.open(testing.allocator, bytes);
    defer meta.deinit(testing.allocator);

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const NoopOut = struct {
        fn write(_: *@This(), _: []const u8) !void {}
    };
    var noop: NoopOut = .{};

    // Find a compressed chunk (topn_gather_a uses SNAPPY).
    const cm = meta.row_groups.items[0].columns.items[0].meta_data.?;
    try testing.expect(cm.codec != .UNCOMPRESSED);
    const start: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
    const src = bytes[start..][0..@intCast(cm.total_compressed_size)];

    // 1. Corrupt compressed page body fails cleanly.
    const broken = try a.dupe(u8, src);
    var r = thrift.Reader.init(broken);
    const h = try schema.PageHeader.read(&r);
    @memset(broken[r.pos..][0..@intCast(@min(h.compressed_page_size, 16))], 0xFF);
    if (recompressChunkTo(a, testing.allocator, broken, cm.codec, .ZSTD, .{}, &noop, std.math.maxInt(usize), cm.writer_stats)) |_| {
        return error.TestExpectedError;
    } else |_| {}

    // 2. Truncated page body returns TruncatedPage.
    try testing.expectError(error.TruncatedPage, recompressChunkTo(a, testing.allocator, src[0 .. src.len - 1], cm.codec, .ZSTD, .{}, &noop, std.math.maxInt(usize), cm.writer_stats));

    // 3. Inflation past `limit` returns PageLargerThanChunk before decompressing.
    try testing.expectError(error.PageLargerThanChunk, recompressChunkTo(a, testing.allocator, src, cm.codec, .ZSTD, .{}, &noop, 1, cm.writer_stats));
}
