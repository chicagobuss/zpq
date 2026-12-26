const std = @import("std");
const schema = @import("../schema.zig");
const thrift = @import("../thrift.zig");
const column_mod = @import("../parquet/column.zig");
// Regression: copyRG(no_projection) used to write whatever `src.bytes`
// the caller passed, even when those bytes covered more than just this
// RG. The engine passes the *whole file*, so a file with N row groups
// produced an N×-bloated output. Lock the fix: with a hand-built 2-RG
// layout in a 1000-byte buffer, copying RG0 must write only RG0's
// bounding box (60 bytes), not the whole buffer.
// --- DECIMAL decode: fixture-free encode→decode round-trip ---
// The decimal *decode* tests in decimal.zig read parquet-testing fixtures
// and skip in CI without the corpus (as do all of column.zig's decode
// tests). This exercises the full INT32/INT64-backed decimal decode path
test "PLAIN byte-array lengths record emptiness without the payloads" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    // The column encoder writes strings as delta or dictionary, never PLAIN. This page is the length-prefix layout.
    var body: std.ArrayList(u8) = .empty;
    var len = [_]u8{ 0, 0, 0, 0 };
    try body.appendSlice(arena, &len);
    std.mem.writeInt(u32, &len, 2, .little);
    try body.appendSlice(arena, &len);
    try body.appendSlice(arena, "ab");
    const header = schema.PageHeader{
        .type = .DATA_PAGE,
        .uncompressed_page_size = @intCast(body.items.len),
        .compressed_page_size = @intCast(body.items.len),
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
    var w: thrift.Writer = .init(arena);
    try header.write(&w);
    var chunk: std.ArrayList(u8) = .empty;
    try chunk.appendSlice(arena, w.bytes());
    try chunk.appendSlice(arena, body.items);
    const levels = schema.Levels{ .max_def = 0, .max_rep = 0 };
    var reader = column_mod.ColumnChunkReader([]const u8).initWithOptions(
        chunk.items,
        .UNCOMPRESSED,
        levels,
        arena,
        .{},
        null,
    );
    const got = try reader.readPlainLengths(2);
    try testing.expectEqualSlices(u32, &.{ 0, 2 }, got.lengths);
    try testing.expect(got.def_levels == null);
}

fn appendV1Plain(
    arena: std.mem.Allocator,
    chunk: *std.ArrayList(u8),
    num_values: i32,
    body: []const u8,
    claimed: i32,
) !void {
    const header = schema.PageHeader{
        .type = .DATA_PAGE,
        .uncompressed_page_size = claimed,
        .compressed_page_size = @intCast(body.len),
        .crc = null,
        .data_page_header = .{
            .num_values = num_values,
            .encoding = .PLAIN,
            .definition_level_encoding = .RLE,
            .repetition_level_encoding = .RLE,
        },
        .dictionary_page_header = null,
        .data_page_header_v2 = null,
    };
    var w: thrift.Writer = .init(arena);
    try header.write(&w);
    try chunk.appendSlice(arena, w.bytes());
    try chunk.appendSlice(arena, body);
}

test "PLAIN lengths skip a leading or intermediate zero-row page and still reject an oversized count" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var ab: [8]u8 = undefined;
    std.mem.writeInt(u32, ab[0..4], 2, .little);
    @memcpy(ab[4..6], "ab");
    var chunk: std.ArrayList(u8) = .empty;
    try appendV1Plain(arena, &chunk, 0, &.{}, 0);
    try appendV1Plain(arena, &chunk, 1, ab[0..6], 6);
    try appendV1Plain(arena, &chunk, 0, &.{}, 0);
    try appendV1Plain(arena, &chunk, 1, &[_]u8{ 0, 0, 0, 0 }, 4);
    const levels = schema.Levels{ .max_def = 0, .max_rep = 0 };
    var reader = column_mod.ColumnChunkReader([]const u8).initWithOptions(
        chunk.items,
        .UNCOMPRESSED,
        levels,
        arena,
        .{},
        null,
    );
    const lengths = try reader.readPlainLengths(2);
    try testing.expectEqualSlices(u32, &.{ 2, 0 }, lengths.lengths);
    var again = column_mod.ColumnChunkReader([]const u8).initWithOptions(
        chunk.items,
        .UNCOMPRESSED,
        levels,
        arena,
        .{},
        null,
    );
    var dest: [2][]const u8 = undefined;
    try testing.expectEqual(@as(usize, 2), try again.decode(&dest));
    try testing.expectEqualStrings("ab", dest[0]);
    try testing.expectEqualStrings("", dest[1]);

    var over: std.ArrayList(u8) = .empty;
    try appendV1Plain(arena, &over, 0, &.{}, 0);
    try appendV1Plain(arena, &over, 5, &.{}, 0);
    var bad = column_mod.ColumnChunkReader([]const u8).initWithOptions(
        over.items,
        .UNCOMPRESSED,
        levels,
        arena,
        .{},
        null,
    );
    try testing.expectError(error.UnexpectedPage, bad.readPlainLengths(2));
}
