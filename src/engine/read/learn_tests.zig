const std = @import("std");
const ParquetSink = @import("../output/parquet.zig").ParquetSink;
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
                .leaf = .of(i),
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

test "engine read: columns settle as they would with every footer parsed whole" {
    const File = struct { Kind, []const Most };
    const cases = [_][]const File{
        &.{ .{ .signed, &.{5} }, .{ .unsigned, &.{ 7, null } } },
        &.{ .{ .signed, &.{5} }, .{ .unsigned, &.{} } }, // no row group
        &.{ .{ .narrow, &.{5} }, .{ .unsigned, &.{7} } },
        &.{ .{ .unsigned, &.{7} }, .{ .unsigned, &.{null} } }, // all alike: no question
        &.{ .{ .unsigned, &.{1} }, .{ .signed, &.{2} }, .{ .unsigned, &.{7} } },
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
        const want = try column_types.settleAs(a, metas, &.{});
        const src = try read.describe(null, a, t.allocator, null, try std.fs.path.join(a, &.{ folder, "*.parquet" }));
        const known = try read.learn(null, a, t.allocator, src, &.{ .of(0), .of(1) }, null);
        for (want, 0..) |*meta, i| {
            for ([_]C.Source{ src, known }) |one| {
                const got = snapshot.file(one, i).?.format.parquet.meta;
                try t.expectEqualDeep(meta.schema.items, got.schema.items);
                try t.expectEqualDeep(meta.stored, got.stored);
            }
        }
        // What was bound stays bound.
        try t.expectEqualDeep(src.schema, known.schema);
        try t.expectEqualDeep(src.unsupported, known.unsupported);
    };
}

test "engine read: files that spell their schema alike have it once" {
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
    const first = snapshot.file(src, 0).?.format.parquet.meta;
    for (1..4) |i| {
        const meta = snapshot.file(src, i).?.format.parquet.meta;
        try t.expectEqual(first.schema.items.ptr, meta.schema.items.ptr);
        try t.expectEqual(first.leaf_index, meta.leaf_index);
    }
    const known = try read.learn(null, a, t.allocator, src, &.{.of(1)}, null);
    try t.expectEqual(80, known.facts.?.rows.?);
    try t.expectEqual(8, known.facts.?.segments.?);
    try t.expectEqualSlices(?u64, &.{ null, 800 }, known.facts.?.unpacked);
    try t.expectEqualSlices(?u64, &.{ null, null }, known.facts.?.dictionaries);
}

test "engine read: what the dictionaries take is known of the columns asked for, if every row group has one" {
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

test "engine read: what a column's values are like is worked out for whoever asks, and once" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const folder = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    const Case = struct { Kind, []const Most, C.ColumnFacts };
    for ([_]Case{
        .{ .signed, &.{ 5, 7 }, .{ .distinct_upper = 8, .nulls = 0, .bounds = .{ .lo = 0, .hi = 7 } } },
        // Too large for the bounds that go out, but how many values fit in between is known.
        .{ .unsigned, &.{ 7, 5 }, .{ .distinct_upper = 8, .nulls = 0 } },
        .{ .unsigned, &.{ 7, std.math.maxInt(i64) + 1 }, .{ .distinct_upper = 20, .nulls = 0 } },
        .{ .signed, &.{ 5, null }, .{ .distinct_upper = 20 } },
        .{ .signed, &.{}, .{ .distinct_upper = 0, .nulls = 0, .room = 0 } },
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

/// The same file, but its footer says how many bytes the first column's values have in each row group, where that isn't
/// null. zpq reads that and never writes it.
pub fn withBytes(a: A, file: []const u8, sizes: []const ?i64) ![]const u8 {
    const footer = std.mem.readInt(u32, file[file.len - 8 ..][0..4], .little);
    var meta = try metadata.open(a, file);
    // Something to find the end of each chunk's entry by. Without a place such a length is nothing.
    const marks = 0x0abc_de00;
    for (meta.row_groups.items, sizes, 0..) |*rg, size, i| if (size != null) {
        rg.columns.items[0].meta_data.?.bloom_filter_length = @intCast(marks + i);
    };
    var out: thrift.Writer = .init(a);
    try meta.write(&out);
    var text = out.bytes();
    for (sizes, 0..) |size, i| if (size) |n| {
        var mark: thrift.Writer = .init(a);
        try mark.writeZigZag(@as(i32, @intCast(marks + i)));
        var more: thrift.Writer = .init(a);
        more.writeStructBegin();
        try more.writeFieldI64(1, n);
        try more.writeStructEnd();
        const field_16 = [_]u8{1 << 4 | @as(u8, @backingInt(thrift.Type.Struct))}; // one more than the length's
        const end = std.mem.find(u8, text, mark.bytes()).? + mark.bytes().len;
        text = try std.mem.concat(a, u8, &.{ text[0..end], &field_16, more.bytes(), text[end..] });
    };
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(text.len), .little);
    return std.mem.concat(a, u8, &.{ file[0 .. file.len - 8 - footer], text, &len, "PAR1" });
}

test "engine read: how many texts are NULL is known, and how many bytes all have if each footer says it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(a, &.{ try tmp.dir.realPathFileAlloc(t.io, ".", a), "x.parquet" });
    const out = try ParquetSink.init(a, &.{.{ .name = "x", .meaning = .text, .nullable = true }}, null);
    defer out.deinit();
    out.options.cuts.rows = 4;
    const sink = out.sink();
    // By row group. One has no text at all.
    for ([_][4]?[]const u8{
        .{ "a", null, "ccc", "bbbbbbbb" }, .{ null, null, null, null }, .{ null, "abcde", null, null },
    }) |own| {
        var texts: [4]C.Text = @splat("");
        var valid: u64 = 0;
        for (own, &texts, 0..) |some, *text, i| if (some) |x| {
            text.* = x;
            valid |= @as(u64, 1) << @intCast(i);
        };
        try sink.write(sink.ctx, .{ .tile = .{ .len = 4, .columns = &.{.{ .data = .{ .bytes = &texts }, .valid = &.{valid} }} } });
    }
    try sink.commit(sink.ctx);
    for ([_]struct { [3]?i64, ?u64 }{
        .{ .{ 12, 0, 5 }, 17 },
        // Without any text there is nothing to say.
        .{ .{ 12, null, 5 }, 17 },
        .{ .{ 12, 0, null }, null },
        .{ .{ 12, 0, -5 }, null },
        .{ .{ null, null, null }, null },
    }) |case| {
        const sizes, const want = case;
        try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = try withBytes(a, out.committed, &sizes) });
        const src = try read.describe(null, a, t.allocator, null, path);
        const facts = (try read.learn(null, a, t.allocator, src, &.{.of(0)}, null)).facts.?;
        try t.expectEqual(3, facts.segments.?);
        const said = try facts.column(.of(0));
        try t.expectEqualDeep(C.ColumnFacts{ .distinct_upper = 4, .nulls = 8, .texts = want, .room = said.room }, said);
    }
}

test "engine read: the room that a column takes says whether it can have a value of its own in each row" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(a, &.{ try tmp.dir.realPathFileAlloc(t.io, ".", a), "x.parquet" });
    const out = try ParquetSink.init(a, &.{
        .{ .name = "few", .meaning = .text },
        .{ .name = "own", .meaning = .text },
        .{ .name = "wide", .meaning = .int64 },
    }, null);
    defer out.deinit();
    const rows = 4096;
    out.options.cuts.rows = rows / 2;
    var few: [rows]C.Text = undefined;
    var own: [rows]C.Text = undefined;
    var wide: [rows]i64 = undefined;
    for (&few, &own, &wide, 0..) |*x, *y, *z, i| {
        x.* = try std.fmt.allocPrint(a, "tenant {d}", .{i % 5});
        y.* = try std.fmt.allocPrint(a, "{d}", .{i});
        z.* = @as(i64, @intCast(i % 5)) << 60;
    }
    const sink = out.sink();
    try sink.write(sink.ctx, .{ .tile = .{ .len = rows, .columns = &.{
        .{ .data = .{ .bytes = &few } }, .{ .data = .{ .bytes = &own } }, .{ .data = .{ .int = &wide } },
    } } });
    try sink.commit(sink.ctx);
    // Then a page may hold differences, as far as the footer says. At last each row group says how many values it has.
    for ([_]enum { written, differences, counted }{ .written, .differences, .counted }) |how| {
        var file: []const u8 = out.committed;
        if (how != .written) {
            const footer = std.mem.readInt(u32, file[file.len - 8 ..][0..4], .little);
            var meta = try metadata.open(a, file);
            for (meta.row_groups.items, 0..) |*group, g| for (group.columns.items, [_]i64{ 5, rows / 2, 4 }) |*one, n| {
                if (g == 1) try one.meta_data.?.encodings.append(a, .DELTA_BINARY_PACKED);
                if (how == .counted) one.meta_data.?.statistics.?.distinct_count = n;
            };
            var text: thrift.Writer = .init(a);
            try meta.write(&text);
            var len: [4]u8 = undefined;
            std.mem.writeInt(u32, &len, @intCast(text.bytes().len), .little);
            file = try std.mem.concat(a, u8, &.{ file[0 .. file.len - 8 - footer], text.bytes(), &len, "PAR1" });
        }
        try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = file });
        const src = try read.describe(null, a, t.allocator, null, path);
        const facts = (try read.learn(null, a, t.allocator, src, &.{ .of(0), .of(1), .of(2) }, null)).facts.?;
        for ([_]bool{ true, false, true }, [_]u64{ 10, rows, 8 }, 0..) |is_few, counted, i| {
            const room = (try facts.column(.of(i))).room;
            switch (how) {
                // Texts that all differ may be written as differences from the start.
                .written => try t.expectEqual(is_few, (room orelse rows) < rows / 2),
                .differences => try t.expectEqual(null, room),
                .counted => try t.expectEqual(counted, room),
            }
        }
    }
}

test "engine read: learning from a local file takes far less memory than its footer has" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const groups: [2000]Most = @splat(1);
    try write(a, tmp.dir, "0.parquet", .signed, &groups);
    const path = try std.fs.path.join(a, &.{ try tmp.dir.realPathFileAlloc(t.io, ".", a), "0.parquet" });
    const src = try read.describe(null, a, t.allocator, null, path);
    const footer = snapshot.file(src, 0).?.format.parquet.footer_len;
    const room = try a.alloc(u8, footer / 4);
    var brief: std.heap.FixedBufferAllocator = .init(room);
    const known = try read.learn(null, a, brief.allocator(), src, &.{.of(0)}, null);
    try t.expectEqual(groups.len, known.facts.?.segments.?);
}

test "engine read: a footer that can't be trusted is refused before the query is planned, whatever it reads" {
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

test "engine read: a small footer is read once, and for a large one the file has to be the same" {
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

/// One thread reads no footer early. Of several, one that gets more than its share of the files runs out of room and leaves
/// the rest to be read in their turn, so how many are early goes by chance. The first file always finds an empty room.
fn expectEarly(workers: usize, most: usize) !void {
    const early = counts.take(.footer_read_early);
    if (workers == 1) return t.expectEqual(0, early);
    try t.expect(early > 0 and early <= most);
}

test "engine read: with several threads for the footers of many files all is as with one, also what is wrong first" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // Of some the footer is kept from describe, and those of others are too large for that.
    const groups = try a.alloc(Most, 500);
    for (groups, 0..) |*most, i| most.* = i;
    for (0..20) |i| {
        var name: [16]u8 = undefined;
        const file = try std.fmt.bufPrint(&name, "{d:0>2}.parquet", .{i});
        try write(a, tmp.dir, file, .signed, groups[0..if (i % 3 == 0) 500 else 90 + i]);
    }
    const folder = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    const all = try std.fs.path.join(a, &.{ folder, "*.parquet" });
    const ledger = @import("../../core/ledger.zig");
    for ([_]enum { good, damaged, changed }{ .good, .damaged, .changed }) |state| {
        errdefer std.debug.print("{t}\n", .{state});
        const place = try std.fs.path.join(a, &.{ folder, "07.parquet" });
        if (state == .damaged) for ([_][]const u8{ "07.parquet", "15.parquet" }) |name| {
            const bytes = try tmp.dir.readFileAlloc(t.io, name, a, .limited(1 << 20));
            // The last row group's list of columns, which describe doesn't look at.
            const from = std.mem.lastIndexOf(u8, bytes, "x").?;
            bytes[from] = 'z';
            try tmp.dir.writeFile(t.io, .{ .sub_path = name, .data = bytes });
        };
        var want: ?C.Source = null;
        var least: usize = 0;
        for ([_]usize{ 1, 8 }) |workers| {
            var budget: ledger.SharedBudget = .{ .limit = 1 << 30 };
            var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
            const brief = charged.allocator();
            const src = try read.describeMany(null, a, brief, null, &.{all}, .{ .workers = workers }, null);
            if (state == .changed) {
                try std.Io.sleep(t.io, .fromMilliseconds(20), .awake); // or the time of the change may look the same
                const other = try tmp.dir.readFileAlloc(t.io, "08.parquet", a, .limited(1 << 20));
                try tmp.dir.writeFile(t.io, .{ .sub_path = "07.parquet", .data = other });
            }
            var diag: Diag = .{};
            _ = counts.take(.footer_read_early);
            const known = read.learn(null, a, brief, src, &.{.of(1)}, &diag) catch |err| {
                try t.expect(err == @as(anyerror, switch (state) {
                    .good => return err,
                    .damaged => error.NotParquet,
                    .changed => error.SourceChanged,
                }));
                try t.expectEqualStrings(place, diag.input.?);
                try t.expectEqual(0, budget.used.load(.monotonic));
                // Of those before the first one that is damaged.
                try expectEarly(workers, 7);
                continue;
            };
            try t.expect(state == .good);
            try expectEarly(workers, 20);
            try t.expectEqual(0, budget.used.load(.monotonic));
            if (want) |one| {
                try t.expectEqual(one.facts.?.rows, known.facts.?.rows);
                try t.expectEqual(one.facts.?.segments, known.facts.?.segments);
                try t.expectEqualSlices(?u64, one.facts.?.unpacked, known.facts.?.unpacked);
                for (snapshot.all(one).?.files, snapshot.all(known).?.files) |x, y| {
                    try t.expectEqualDeep(x.format.parquet.footer.?.kept, y.format.parquet.footer.?.kept);
                }
            } else want = known;
            // The least memory that is enough for one thread is enough for several, and so is any more.
            if (workers == 1) {
                try t.expect(try fits(brief, &budget, src, 16 << 20));
                var enough: usize = 16 << 20;
                while (enough - least > 1) {
                    const middle = least + (enough - least) / 2;
                    if (try fits(brief, &budget, src, middle)) enough = middle else least = middle;
                }
                least = enough;
            } else {
                try t.expect(!try fits(brief, &budget, src, least - 1));
                try t.expect(try fits(brief, &budget, src, least));
            }
        }
    }
}

/// Whether so much memory is enough to learn all of `src`, with what stays in it too.
fn fits(brief: A, budget: *@import("../../core/ledger.zig").SharedBudget, src: C.Source, limit: usize) !bool {
    budget.limit = limit;
    var stays: std.heap.ArenaAllocator = .init(brief);
    defer stays.deinit();
    _ = read.learn(null, stays.allocator(), brief, src, &.{.of(1)}, null) catch |err| {
        try t.expectEqual(error.OutOfMemory, err);
        return false;
    };
    return true;
}

test "engine read: a footer's copy has room for all of it, however many columns are kept" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][]const u8{ "key_kinds", "sql_windows" }) |name| { // 16 and 12 columns, one row group and four
        const path = try std.fmt.allocPrint(a, "ci/fixtures/parquet/{s}.parquet", .{name});
        const src = try read.describe(null, a, t.allocator, null, path);
        const ids = try a.alloc(C.ColumnId, src.schema.len);
        for (ids, 0..) |*id, i| id.* = .of(i);
        for (0..ids.len + 1) |n| {
            const known = try read.learn(null, a, t.allocator, src, ids[0..n], null);
            const footer = snapshot.file(known, 0).?.format.parquet.footer.?;
            const copy = try footer.copy(a, footer.meta);
            try t.expectEqual(n, copy.kept.columns.len);
            try t.expectEqualDeep(footer.kept, copy.kept);
        }
    }
}

test "engine read: with a memory limit, several threads need what one does over many files" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const groups: [500]Most = @splat(1);
    try write(a, tmp.dir, "00.parquet", .signed, &groups);
    const one = try tmp.dir.readFileAlloc(t.io, "00.parquet", a, .unlimited);
    for (1..75) |i| {
        var name: [16]u8 = undefined;
        try tmp.dir.writeFile(t.io, .{ .sub_path = try std.fmt.bufPrint(&name, "{d:0>2}.parquet", .{i}), .data = one });
    }
    const folder = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    // The footers rule out every row, and there are none in these files.
    const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n, sum(y) AS s FROM '{s}/*.parquet' WHERE x > 5", .{folder});
    const query = @import("../query.zig");
    var want: ?[]const u8 = null;
    for ([_]struct { memory: ?usize, found: bool = false, early: bool }{
        .{ .memory = 40 << 20, .early = false },
        .{ .memory = 1 << 30, .early = false },
        .{ .memory = 1 << 30, .found = true, .early = true },
        .{ .memory = null, .early = true },
    }) |case| {
        var held: [2]usize = undefined;
        for ([_]usize{ 1, 8 }, &held) |workers, *now| {
            errdefer std.debug.print("{any}, {d} workers\n", .{ case, workers });
            _ = counts.take(.footer_read_early);
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = workers, .memory = case.memory, .memory_found = case.found }, null, null);
            defer q.deinit();
            now.* = q.held.used.load(.monotonic);
            try t.expectEqual(case.early and workers > 1, counts.take(.footer_read_early) > 0);
            var out: std.Io.Writer.Allocating = .init(a);
            var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
            _ = try q.run(t.allocator, sink.sink());
            if (want) |text| try t.expectEqualStrings(text, out.written()) else want = out.written();
        }
        if (!case.early) try t.expectEqual(held[0], held[1]);
    }
}
