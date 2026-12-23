const std = @import("std");
const C = @import("../contract.zig");
const t = std.testing;
const csv = @import("csv.zig");
test "spine read: CSV quoted delimiters, escapes, NULL and empty text" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fields: C.Schema = &.{ .{ .name = "k", .meaning = .{ .int = .{} } }, .{ .name = "t", .meaning = .text, .nullable = true } };
    const batches = try csv.Batch.split(a, "k,t\r\n1,\"a,b\"\"c\"\r\n2,\r\n3,\"\"\r\n4,\"d\ne\"", fields);
    const plan = C.ReadPlan{ .source = .of(0), .columns = &.{ .of(1), .of(0) } };
    const tile = (try batches[0].offer(a, plan, &.{})).tile;
    try t.expectEqual(4, tile.len);
    try t.expectEqual(13, tile.columns[0].valid[0]);
    try t.expectEqualStrings("a,b\"c", tile.columns[0].data.bytes[0]);
    try t.expectEqualStrings("", tile.columns[0].data.bytes[2]);
    try t.expectEqualStrings("d\ne", tile.columns[0].data.bytes[3]);
    try t.expectEqualSlices(i64, &.{ 1, 2, 3, 4 }, tile.columns[1].data.int);
}
test "spine read: a CSV column that is only asked which rows have a value may hold anything" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const int: C.Meaning = .{ .int = .{} };
    const fields: C.Schema = &.{ .{ .name = "k", .meaning = int }, .{ .name = "h", .meaning = int, .nullable = true } };
    const batches = try csv.Batch.split(a, "k,h\n1,10\n2,\n3,ten\n", fields);
    var plan = C.ReadPlan{ .source = .of(0), .columns = &.{ .of(1), .of(0) } };
    try t.expectError(error.CsvTypeChanged, batches[0].offer(a, plan, &.{}));
    plan.columns = &.{ .{ .column = .of(1), .wants = .presence }, .of(0) };
    const tile = (try batches[0].offer(a, plan, &.{})).tile;
    try t.expectEqual(0b101, tile.columns[0].valid[0]);
    try t.expectEqualSlices(bool, &.{ true, true, true }, tile.columns[0].data.boolean);
    try t.expectEqualSlices(i64, &.{ 1, 2, 3 }, tile.columns[1].data.int);
}
test "spine read: CSV projection through the driver contract" {
    const fields: C.Schema = &.{
        .{ .name = "id", .meaning = .{ .int = .{} } }, .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true }, .{ .name = "s", .meaning = .text },
        .{ .name = "u", .meaning = .{ .int = .{} } },  .{ .name = "f", .meaning = .{ .float = .f64 } },                .{ .name = "dec", .meaning = .text },
        .{ .name = "ts", .meaning = .text },           .{ .name = "c", .meaning = .text },
    };
    const r = try @import("../read.zig").open(null, .{ .allocator = t.allocator, .bytes = 1 << 20 }, .{ .name = "tools/check/goldens/limit_filter/nulls.csv", .schema = fields }, .{ .source = .of(0), .columns = &.{ .of(0), .of(1), .of(2) } }, 1, &.{}, @import("tiles_tests.zig").none, .{});
    defer r.deinit();
    defer r.close();
    try t.expect(try r.segment(0, 0));
    const tile = (try r.nextTile(0, .{})).?.offer.tile;
    try t.expectEqual(44, tile.columns[0].data.int[1]);
    try t.expectEqual(0, tile.columns[1].valid[0] & 2);
    try t.expectEqualStrings("s0483-xxxx", tile.columns[2].data.bytes[1]);
    try t.expect(try r.nextTile(0, .{}) == null);
}

test "spine read: CSV custom delimiter, no header, and null tokens" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fields: C.Schema = &.{ .{ .name = "col0", .meaning = .{ .int = .{} }, .nullable = true }, .{ .name = "col1", .meaning = .text, .nullable = true } };
    const batches = try csv.Batch.splitWith(a, "1|NA\n2|\"NA\"\nNA|ok\n", fields, .{
        .dialect = .{ .delimiter = '|' },
        .header = false,
        .nulls = &.{"NA"},
    });
    const plan = C.ReadPlan{ .source = .of(0), .columns = &.{ .of(0), .of(1) } };
    const tile = (try batches[0].offer(a, plan, &.{})).tile;
    try t.expectEqual(3, tile.len);
    try t.expectEqual(@as(u64, 0b011), tile.columns[0].valid[0]);
    try t.expectEqual(@as(u64, 0b110), tile.columns[1].valid[0]);
    try t.expectEqual(@as(i64, 1), tile.columns[0].data.int[0]);
    try t.expectEqual(@as(i64, 2), tile.columns[0].data.int[1]);
    try t.expectEqualStrings("NA", tile.columns[1].data.bytes[1]);
    try t.expectEqualStrings("ok", tile.columns[1].data.bytes[2]);
}

test "spine read: a CSV lane without a value has one that can be loaded, whatever its type" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fields: C.Schema = &.{
        .{ .name = "i", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "d", .meaning = .{ .float = .f64 }, .nullable = true },
        .{ .name = "b", .meaning = .boolean, .nullable = true },
        .{ .name = "t", .meaning = .text, .nullable = true },
    };
    const batches = try csv.Batch.split(a, "i,d,b,t\n,,,\n7,0.5,true,x\n", fields);
    const plan: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), .of(1), .of(2), .of(3) } };
    const tile = (try batches[0].offer(a, plan, &.{})).tile;
    for (tile.columns) |col| try t.expectEqual(0b10, col.valid[0]);
    try t.expectEqualSlices(i64, &.{ 0, 7 }, tile.columns[0].data.int);
    try t.expectEqualSlices(f64, &.{ 0, 0.5 }, tile.columns[1].data.double);
    try t.expectEqualSlices(bool, &.{ false, true }, tile.columns[2].data.boolean);
    try t.expectEqualStrings("", tile.columns[3].data.bytes[0]);
    try t.expectEqualStrings("x", tile.columns[3].data.bytes[1]);
}

test "spine read: a CSV record that is not whole is refused under the name that today's engine gives it" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fields: C.Schema = &.{ .{ .name = "k", .meaning = .int64 }, .{ .name = "t", .meaning = .text } };
    for ([_][]const u8{ "k,t\n1\n", "k,t\n1,a,b\n" }) |bytes|
        try t.expectError(error.CsvFieldCount, csv.Batch.split(a, bytes, fields));
    try t.expectError(error.CsvMalformed, csv.Batch.split(a, "k,t\n1,\"a", fields));
    // Where the record ends is clear here, so only the values show it.
    const batches = try csv.Batch.split(a, "k,t\n1,\"a\"b\n", fields);
    const plan: C.ReadPlan = .{ .source = .of(0), .columns = &.{.of(1)} };
    try t.expectError(error.CsvMalformed, batches[0].offer(a, plan, &.{}));
}

test "spine read: CSV numbers, days and times are whole numbers in their column's unit, and an empty line is no record" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fields: C.Schema = &.{
        .{ .name = "n", .meaning = .{ .decimal = .{ .precision = 4, .scale = 2 } }, .nullable = true },
        .{ .name = "wide", .meaning = .{ .decimal = .{ .precision = 21, .scale = 1 } }, .nullable = true },
        .{ .name = "day", .meaning = .date, .nullable = true },
        .{ .name = "at", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } }, .nullable = true },
        .{ .name = "exact", .meaning = .{ .timestamp = .{ .unit = .nanos, .utc = true } }, .nullable = true },
    };
    const batches = try csv.Batch.split(a, "n,wide,day,at,exact\n\n" ++
        "1.5,12345678901234567890.5,1970-01-02,1970-01-02,1970-01-01T01:00:00.000000001+01:00\n\n\r\n,,,,\n-22.25,-3,1969-12-31,1970-01-01 00:00:01.5,\n\n", fields);
    const plan: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), .of(1), .of(2), .of(3), .of(4) } };
    try t.expectEqual(1, batches.len);
    const tile = (try batches[0].offer(a, plan, &.{})).tile;
    try t.expectEqual(3, tile.len);
    for (tile.columns[0..4]) |column| try t.expectEqual(0b101, column.valid[0]);
    try t.expectEqual(0b001, tile.columns[4].valid[0]);
    try t.expectEqualSlices(i64, &.{ 150, 0, -2225 }, tile.columns[0].data.int);
    try t.expectEqualSlices(i128, &.{ 123456789012345678905, 0, -30 }, tile.columns[1].data.wide);
    try t.expectEqualSlices(i64, &.{ 1, 0, -1 }, tile.columns[2].data.int);
    try t.expectEqualSlices(i64, &.{ 86_400_000_000, 0, 1_500_000 }, tile.columns[3].data.int);
    try t.expectEqualSlices(i64, &.{ 1, 0, 0 }, tile.columns[4].data.int);
}

test "spine read: what is wrong first in a CSV file is found with its line, and a value only in the column asked for" {
    const fields: C.Schema = &.{
        .{ .name = "k", .meaning = .int64, .nullable = true },
        .{ .name = "n", .meaning = .{ .decimal = .{ .precision = 3, .scale = 1 } }, .nullable = true },
    };
    const Kind = @import("../../engine/csv_write.zig").Failure.Kind;
    for ([_]struct { []const u8, ?usize, ?Kind, u64, u64, usize }{
        .{ "k,n\n1,2\n", 1, null, 0, 0, 0 },
        .{ "k,n\n1,2\n\n3\n", null, .field_count, 4, 9, 1 },
        .{ "k,n\n1,2\n3,4,5\n", null, .field_count, 3, 8, 2 },
        .{ "k,n\n\"1\n\",2\n3,a\"\n", null, .malformed, 4, 13, 1 },
        .{ "k,n\n1,2.25\nx,100.5\n", 1, .type_changed, 2, 6, 1 },
        .{ "k,n\n1,99.5\nx,100.5\n", 1, .type_changed, 3, 13, 1 },
        .{ "k,n\n1,99.5\nx,100.5\n", 0, .type_changed, 3, 11, 0 },
        .{ "k,n\n1,99.5\nx,100.5\n", null, null, 0, 0, 0 },
    }) |case| {
        const text, const column, const kind, const line, const byte, const at = case;
        errdefer std.debug.print("{s}\n", .{text});
        const found = csv.firstFailure(t.allocator, text, fields, .{}, if (column) |i| .of(i) else null) orelse {
            try t.expect(kind == null);
            continue;
        };
        try t.expectEqual(kind, found.kind);
        try t.expectEqual(line, found.line);
        try t.expectEqual(byte, found.offset);
        try t.expectEqual(at, found.column.?);
        if (found.kind == .type_changed) try t.expectEqualStrings(if (line == 2) "2.25" else if (at == 0) "x" else "100.5", found.valueText());
    }
}
