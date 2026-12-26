//! The Bloom filters of a Parquet file on their way into it. An `=` asks the filters of one column. So those of many row
//! groups are written together, column by column, and one read brings all that it needs. Until then they are held here.
//! When they would come to more than a share of what a row group may have, they are written where the file has got to,
//! which is between two row groups. The format allows that. It depends on the rows and on what the caller asked for,
//! never on the memory that happens to be free, so a file is the same however it is made.
const std = @import("std");
const schema = @import("../../core/schema.zig");
const fastpath = @import("../../core/writer/fastpath.zig");
const Cuts = @import("parquet_rows.zig").Cuts;
const Allocator = std.mem.Allocator;
const Filters = @This();

/// Those of one row group each.
blocks: std.ArrayList([]u8) = .empty,
held: usize = 0,
/// The first row group whose filters aren't in the file yet.
from: usize = 0,

pub fn most(cuts: Cuts) u64 {
    return cuts.bytes / 8;
}

/// Take the filters of the last of `groups`, which is new. They are still the caller's, who can let go of them after
/// this: they are in the file then, or held here.
pub fn add(f: *Filters, a: Allocator, cuts: Cuts, out: anytype, groups: []schema.RowGroup) !void {
    const chunks = groups[groups.len - 1].columns.items;
    var bytes: usize = 0;
    for (chunks) |chunk| bytes += chunk.bloom_out.len;
    if (bytes == 0) return;
    if (f.held + bytes > most(cuts)) return f.write(a, out, groups);

    try f.blocks.ensureUnusedCapacity(a, 1);
    const block = try a.alloc(u8, bytes);
    f.blocks.appendAssumeCapacity(block);
    f.held += bytes;
    var rest = block;
    for (chunks) |*chunk| {
        const own = rest[0..chunk.bloom_out.len];
        @memcpy(own, chunk.bloom_out);
        chunk.bloom_out = own;
        rest = rest[own.len..];
    }
}

/// Write all that are left.
pub fn write(f: *Filters, a: Allocator, out: anytype, groups: []schema.RowGroup) !void {
    const left = groups[f.from..];
    try fastpath.placeFilters(out, left);
    for (left) |group| for (group.columns.items) |*chunk| {
        chunk.bloom_out = &.{};
    };
    for (f.blocks.items) |block| a.free(block);
    f.blocks.clearRetainingCapacity();
    f.held = 0;
    f.from = groups.len;
}

pub fn deinit(f: *Filters, a: Allocator) void {
    for (f.blocks.items) |block| a.free(block);
    f.blocks.deinit(a);
    f.* = .{};
}

test "parquet filters: held up to their share, then written column by column" {
    const t = std.testing;
    const File = struct {
        bytes: std.ArrayList(u8) = .empty,
        pub fn pos(file: *const @This()) usize {
            return file.bytes.items.len;
        }
        pub fn write(file: *@This(), bytes: []const u8) !void {
            try file.bytes.appendSlice(t.allocator, bytes);
        }
    };
    const cuts: Cuts = .{ .bytes = 8 * 8 };
    const cases = [_]struct { filters: []const [2][]const u8, during: []const u8, all: []const u8 }{
        // Up to the share they wait for each other.
        .{ .filters = &.{ .{ "aa", "BB" }, .{ "cc", "DD" } }, .during = "", .all = "aaccBBDD" },
        // One byte more, and all go out, the last ones too.
        .{ .filters = &.{ .{ "aa", "BB" }, .{ "cc", "DDD" }, .{ "e", "F" } }, .during = "aaccBBDDD", .all = "aaccBBDDDeF" },
        // Those of one row group that are more than the share alone are never held.
        .{ .filters = &.{ .{ "aaaaa", "BBBB" }, .{ "", "" }, .{ "", "D" } }, .during = "aaaaaBBBB", .all = "aaaaaBBBBD" },
    };
    for (cases) |case| {
        var file: File = .{};
        defer file.bytes.deinit(t.allocator);
        var filters: Filters = .{};
        defer filters.deinit(t.allocator);
        var chunks: [3][2]schema.ColumnChunk = undefined;
        var groups: [3]schema.RowGroup = undefined;
        for (case.filters, 0..) |two, i| {
            var lent: [2][8]u8 = undefined;
            for (two, &lent, &chunks[i]) |filter, *own, *chunk| {
                @memcpy(own[0..filter.len], filter);
                chunk.* = .{ .file_path = null, .file_offset = 0, .meta_data = undefined, .bloom_out = own[0..filter.len] };
                chunk.meta_data = std.mem.zeroInit(schema.ColumnMetaData, .{ .type = .INT64, .codec = .UNCOMPRESSED });
            }
            groups[i] = .{ .columns = .fromOwnedSlice(&chunks[i]), .total_byte_size = 0, .num_rows = 1 };
            try filters.add(t.allocator, cuts, &file, groups[0 .. i + 1]);
            try t.expect(filters.held <= most(cuts));
            lent = @splat(@splat('?'));
        }
        try t.expectEqualStrings(case.during, file.bytes.items);
        try filters.write(t.allocator, &file, groups[0..case.filters.len]);
        try t.expectEqualStrings(case.all, file.bytes.items);
        for (case.filters, 0..) |two, i| for (two, chunks[i]) |filter, chunk| {
            if (filter.len == 0) {
                try t.expectEqual(null, chunk.meta_data.?.bloom_filter_offset);
                continue;
            }
            const at: usize = @intCast(chunk.meta_data.?.bloom_filter_offset.?);
            try t.expectEqualStrings(filter, file.bytes.items[at..][0..@intCast(chunk.meta_data.?.bloom_filter_length.?)]);
        };
    }
}
