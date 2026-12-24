const std = @import("std");
const C = @import("../contract.zig");
const read = @import("../read.zig");
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const Diag = @import("../../core/diag.zig").Diag;
const metadata = @import("../../core/parquet/metadata.zig");
const column_types = @import("../../core/parquet/column_types.zig");
const snapshot = @import("snapshot.zig");
const counts = @import("counts.zig");
const t = std.testing;
const A = std.mem.Allocator;

/// One row group of a column: the greatest value that the footer says it has, or null if it doesn't say.
pub const Most = ?u64;
const Kind = enum { signed, unsigned, narrow };

/// A file that is nothing but a footer: INT64 columns `x` and `y` with ten rows in each row group.
pub fn write(a: A, dir: std.Io.Dir, name: []const u8, x: Kind, groups: []const Most) !void {
    var meta: schema.FileMetaData = .{
        .version = 2,
        .schema = .empty,
        .num_rows = @intCast(10 * groups.len),
        .created_by = "parquet-cpp-arrow version 25.0.0",
        .row_groups = .empty,
    };
    const leaf: schema.SchemaElement = .{
        .type = if (x == .narrow) .INT32 else .INT64,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "x",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
        .converted_type = if (x == .unsigned) .UINT_64 else null,
        .logical_type = if (x == .unsigned) .{ .INTEGER = .{ .bitWidth = 64, .isSigned = false } } else null,
    };
    var root = leaf;
    root.type = null;
    root.repetition_type = null;
    root.converted_type = null;
    root.logical_type = null;
    root.name = "schema";
    root.num_children = 2;
    var other = leaf;
    other.type = .INT64;
    other.name = "y";
    other.converted_type = null;
    other.logical_type = null;
    try meta.schema.appendSlice(a, &.{ root, leaf, other });
    var orders: std.ArrayList(i16) = .empty;
    try orders.appendSlice(a, &.{ 1, 1 });
    meta.column_orders = orders;
    for (groups) |most| {
        var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 200, .num_rows = 10 };
        for ([_][]const u8{ "x", "y" }, 0..) |column, i| {
            var path: std.ArrayList([]const u8) = .empty;
            try path.append(a, column);
            const zero = try a.dupe(u8, &std.mem.toBytes(@as(u64, 0)));
            const greatest: ?[]const u8 = if (most) |m| try a.dupe(u8, &std.mem.toBytes(m)) else null;
            const n: usize = if (i == 0 and x == .narrow) 4 else 8;
            try rg.columns.append(a, .{ .file_path = null, .file_offset = 0, .meta_data = .{
                .type = if (n == 4) .INT32 else .INT64,
                .encodings = .empty,
                .path_in_schema = path,
                .codec = .UNCOMPRESSED,
                .num_values = 10,
                .total_uncompressed_size = 100,
                .total_compressed_size = 100,
                .data_page_offset = 4,
                .index_page_offset = null,
                .dictionary_page_offset = null,
                .statistics = .{
                    .min_value = if (greatest != null) zero[0..n] else null,
                    .max_value = if (greatest) |bytes| bytes[0..n] else null,
                    .null_count = 0,
                },
            } });
        }
        try meta.row_groups.append(a, rg);
    }
    var out: thrift.Writer = .init(a);
    try meta.write(&out);
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(out.bytes().len), .little);
    const file = try std.mem.concat(a, u8, &.{ "PAR1", out.bytes(), &len, "PAR1" });
    try dir.writeFile(t.io, .{ .sub_path = name, .data = file });
}

const top = std.math.maxInt(i64);

test "spine read: columns settle as they would with every footer parsed whole" {
    const File = struct { Kind, []const Most };
    const cases = [_][]const File{
        &.{ .{ .signed, &.{5} }, .{ .unsigned, &.{top} } }, // fits exactly
        &.{ .{ .signed, &.{5} }, .{ .unsigned, &.{ 1, top + 1 } } }, // one more doesn't
        &.{ .{ .signed, &.{5} }, .{ .unsigned, &.{null} } }, // nobody knows
        &.{ .{ .signed, &.{5} }, .{ .unsigned, &.{ 7, null } } },
        &.{ .{ .signed, &.{5} }, .{ .unsigned, &.{} } }, // no row group, so nothing that doesn't fit
        &.{ .{ .narrow, &.{5} }, .{ .unsigned, &.{top} } },
        &.{ .{ .narrow, &.{5} }, .{ .unsigned, &.{top + 1} } },
        &.{ .{ .unsigned, &.{top + 1} }, .{ .unsigned, &.{null} } }, // all alike: no question
        &.{ .{ .unsigned, &.{1} }, .{ .signed, &.{2} }, .{ .unsigned, &.{top + 1} } },
        &.{ .{ .unsigned, &.{1} }, .{ .signed, &.{2} }, .{ .unsigned, &.{top} } },
    };
    for (cases, 0..) |case, number| for ([_]bool{ false, true }) |backwards| {
        errdefer std.debug.print("case {d}, backwards: {}\n", .{ number, backwards });
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        var tmp = t.tmpDir(.{});
        defer tmp.cleanup();
        const metas = try a.alloc(schema.FileMetaData, case.len);
        const folder = try tmp.dir.realPathFileAlloc(t.io, ".", a);
        for (metas, 0..) |*meta, i| {
            const kind, const groups = case[if (backwards) case.len - 1 - i else i];
            const name = try std.fmt.allocPrint(a, "{d}.parquet", .{i});
            try write(a, tmp.dir, name, kind, groups);
            const path = try std.fs.path.join(a, &.{ folder, name });
            meta.* = (try @import("footer_tools.zig").whole(a, path)).*;
        }
        const want = try column_types.settle(a, metas);
        const src = try read.describe(null, a, t.allocator, null, try std.fs.path.join(a, &.{ folder, "*.parquet" }));
        const known = try read.learn(null, a, t.allocator, src, &.{ .of(0), .of(1) }, null);
        for (want, 0..) |*meta, i| {
            for ([_]C.Source{ src, known }) |one| {
                const got = snapshot.file(one, i).?.meta.?;
                try t.expectEqualDeep(meta.schema.items, got.schema.items);
                try t.expectEqualDeep(meta.stored, got.stored);
            }
        }
        // What was bound stays bound.
        try t.expectEqualDeep(src.schema, known.schema);
        try t.expectEqualDeep(src.unsupported, known.unsupported);
    };
}

test "spine read: files that spell their schema alike have it once" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    for (0..4) |i| {
        var name: [16]u8 = undefined;
        try write(a, tmp.dir, try std.fmt.bufPrint(&name, "{d}.parquet", .{i}), .signed, &.{ 1, 2 });
    }
    const folder = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    const src = try read.describe(null, a, t.allocator, null, try std.fs.path.join(a, &.{ folder, "*.parquet" }));
    const first = snapshot.file(src, 0).?.meta.?;
    for (1..4) |i| {
        const meta = snapshot.file(src, i).?.meta.?;
        try t.expectEqual(first.schema.items.ptr, meta.schema.items.ptr);
        try t.expectEqual(first.leaf_index, meta.leaf_index);
    }
    const known = try read.learn(null, a, t.allocator, src, &.{.of(1)}, null);
    try t.expectEqual(80, known.facts.?.rows.?);
    try t.expectEqual(8, known.facts.?.segments.?);
    try t.expectEqualSlices(?u64, &.{ null, 800 }, known.facts.?.unpacked);
    try t.expectEqualSlices(?u64, &.{ null, null }, known.facts.?.dictionaries);
}

test "spine read: what the dictionaries take is known of the columns asked for, if every row group has one" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]struct { []const u8, []const struct { []const u8, ?u64 } }{
        .{ "census_dictionary_review", &.{ .{ "s", 101_543 }, .{ "t", 411 }, .{ "u", 61_838 } } },
        .{ "census_topk", &.{ .{ "s", null }, .{ "t", null } } }, // without a dictionary
    }) |case| {
        const path = try std.fmt.allocPrint(a, "ci/fixtures/parquet/{s}.parquet", .{case[0]});
        const src = try read.describe(null, a, t.allocator, null, path);
        const ids = try a.alloc(C.ColumnId, case[1].len);
        for (ids, case[1]) |*id, one| id.* = for (src.schema, 0..) |field, i| {
            if (std.mem.eql(u8, field.name, one[0])) break .of(i);
        } else return error.NoColumn;
        const known = (try read.learn(null, a, t.allocator, src, ids, null)).facts.?.dictionaries;
        var others: usize = 0;
        for (known) |bytes| others += @intFromBool(bytes == null);
        for (ids, case[1]) |id, one| {
            try t.expectEqual(one[1], known[id.index()]);
            others -= @intFromBool(one[1] == null);
        }
        try t.expectEqual(src.schema.len - ids.len, others);
    }
}

test "spine read: what a column's values are like is worked out for whoever asks, and once" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const folder = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    const Case = struct { Kind, []const Most, C.ColumnFacts };
    for ([_]Case{
        .{ .signed, &.{ 5, 7 }, .{ .distinct_upper = 8, .bounds = .{ .lo = 0, .hi = 7 } } },
        // Too large for the bounds that go out, but how many values fit in between is known.
        .{ .unsigned, &.{ 7, 5 }, .{ .distinct_upper = 8 } },
        .{ .unsigned, &.{ 7, top + 1 }, .{ .distinct_upper = 20 } },
        .{ .signed, &.{ 5, null }, .{ .distinct_upper = 20 } },
        .{ .signed, &.{}, .{ .distinct_upper = 0 } },
    }) |case| {
        const kind, const groups, const want = case;
        try write(a, tmp.dir, "x.parquet", kind, groups);
        const src = try read.describe(null, a, t.allocator, null, try std.fs.path.join(a, &.{ folder, "x.parquet" }));
        var brief: t.FailingAllocator = .init(t.allocator, .{});
        const facts = (try read.learn(null, a, brief.allocator(), src, &.{.of(0)}, null)).facts.?;
        _ = counts.take(.columns_asked_about);
        // A lack of memory isn't an answer, and the next one who asks may have more.
        brief.fail_index = brief.alloc_index;
        if (groups.len > 0) try t.expectError(error.OutOfMemory, facts.column(.of(0)));
        brief.fail_index = std.math.maxInt(usize);
        _ = counts.take(.columns_asked_about);
        const same = facts;
        for ([_]C.Facts{ facts, same, facts }) |one| try t.expectEqualDeep(want, try one.column(.of(0)));
        try t.expectEqual(1, counts.take(.columns_asked_about));
        // Nobody reads `y`, so its entries weren't kept.
        try t.expectEqualDeep(C.ColumnFacts{}, try facts.column(.of(1)));
        try t.expectEqual(0, counts.take(.columns_asked_about));
        try t.expectEqual(brief.allocated_bytes, brief.freed_bytes);
    }
}

test "spine read: learning from a local file takes far less memory than its footer has" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const groups: [2000]Most = @splat(1);
    try write(a, tmp.dir, "0.parquet", .signed, &groups);
    const path = try std.fs.path.join(a, &.{ try tmp.dir.realPathFileAlloc(t.io, ".", a), "0.parquet" });
    const src = try read.describe(null, a, t.allocator, null, path);
    const footer = snapshot.file(src, 0).?.footer_len;
    const room = try a.alloc(u8, footer / 4);
    var brief: std.heap.FixedBufferAllocator = .init(room);
    const known = try read.learn(null, a, brief.allocator(), src, &.{.of(0)}, null);
    try t.expectEqual(groups.len, known.facts.?.segments.?);
}

test "spine read: a footer that can't be trusted is refused before the query is planned, whatever it reads" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try write(a, tmp.dir, "0.parquet", .signed, &.{ 1, 2 });
    const path = try std.fs.path.join(a, &.{ try tmp.dir.realPathFileAlloc(t.io, ".", a), "0.parquet" });
    const good = try @import("../../local_fs.zig").readFile(a, path);
    var meta = try metadata.open(a, good);
    meta.row_groups.items[1].columns.items[1].meta_data.?.total_compressed_size = -1;
    var out: thrift.Writer = .init(a);
    try meta.write(&out);
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(out.bytes().len), .little);
    const bad = try std.mem.concat(a, u8, &.{ "PAR1", out.bytes(), &len, "PAR1" });
    try tmp.dir.writeFile(t.io, .{ .sub_path = "0.parquet", .data = bad });

    // Its columns are known, and nothing else is.
    const src = try read.describe(null, a, t.allocator, null, path);
    try t.expectEqual(2, src.schema.len);
    for ([_][]const C.ColumnId{ &.{}, &.{.of(0)}, &.{.of(1)} }) |columns| {
        var diag: Diag = .{};
        try t.expectError(error.NotParquet, read.learn(null, a, t.allocator, src, columns, &diag));
        try t.expectEqual(error.BadColumnChunkRange, diag.cause.?);
        try t.expectEqualStrings(path, diag.input.?);
    }
}

test "spine read: a small footer is read once, and for a large one the file has to be the same" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(a, &.{ try tmp.dir.realPathFileAlloc(t.io, ".", a), "0.parquet" });
    for ([_]usize{ 2, 2000 }) |count| {
        const groups = try a.alloc(Most, count);
        @memset(groups, 1);
        try write(a, tmp.dir, "0.parquet", .signed, groups);
        var budget: @import("../../core/ledger.zig").SharedBudget = .{ .limit = 1 << 30 };
        var endings: read.Endings = .init(t.allocator, &budget, read.Endings.usual);
        defer endings.deinit();
        const src = try read.describe(null, a, t.allocator, &endings, path);
        try tmp.dir.writeFile(t.io, .{ .sub_path = "0.parquet", .data = "PAR1" });
        const known = read.learn(null, a, t.allocator, src, &.{.of(0)}, null);
        if (count == 2) {
            try t.expectEqual(20, (try known).facts.?.rows.?);
        } else try t.expectError(error.SourceChanged, known);
        // To read any rows it is opened, and then it has to be the same in any case.
        const plan: C.ReadPlan = .{ .source = .of(0), .columns = &.{.of(0)} };
        const lease: C.Lease = .{ .allocator = t.allocator, .bytes = std.math.maxInt(usize) };
        try t.expectError(error.SourceChanged, read.open(null, lease, src, plan, 1, &.{}, undefined, .{}));
    }
}
