const std = @import("std");
const C = @import("../contract.zig");
const t = std.testing;
const csv = @import("csv.zig");
const scan = @import("../../core/csv/scan.zig");
const types = @import("../../core/csv/types.zig");
const CsvConfig = @import("snapshot.zig").CsvConfig;

inline fn times(comptime text: []const u8, comptime n: usize) []const u8 {
    return comptime all: {
        var out: []const u8 = "";
        for (0..n) |_| out = out ++ text;
        break :all out;
    };
}

fn hasValue(column: C.Column, lane: usize) bool {
    return column.valid.len == 0 or column.valid[lane / 64] >> @intCast(lane % 64) & 1 == 1;
}

/// The first tile of a file whose records are in one part.
fn tileOf(a: std.mem.Allocator, bytes: []const u8, fields: C.Schema, given: CsvConfig, plan: C.ReadPlan) !C.Tile {
    const cfg = try csv.framed(a, t.allocator, bytes, fields.len, given);
    if (cfg.broken) |err| return err;
    const reading: csv.Reading = try .init(a, bytes, fields, cfg, plan);
    try t.expectEqual(1, cfg.parts.?.len);
    const part = cfg.parts.?[0];
    var records = reading.records(part);
    return (try reading.offer(a, &records, 0, part.rows, C.Lease.most_rows, &.{})).tile;
}

test "spine read: CSV quoted delimiters, escapes, NULL and empty text" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fields: C.Schema = &.{ .{ .name = "k", .meaning = .{ .int = .{} } }, .{ .name = "t", .meaning = .text, .nullable = true } };
    const plan = C.ReadPlan{ .source = .of(0), .columns = &.{ .of(1), .of(0) } };
    const tile = try tileOf(a, "k,t\r\n1,\"a,b\"\"c\"\r\n2,\r\n3,\"\"\r\n4,\"d\ne\"", fields, .{}, plan);
    try t.expectEqual(4, tile.len);
    try t.expectEqual(13, tile.columns[0].valid[0]);
    try t.expectEqualStrings("a,b\"c", tile.columns[0].data.bytes[0]);
    try t.expectEqualStrings("", tile.columns[0].data.bytes[2]);
    try t.expectEqualStrings("d\ne", tile.columns[0].data.bytes[3]);
    try t.expectEqualSlices(i64, &.{ 1, 2, 3, 4 }, tile.columns[1].data.int);
}

test "spine read: a long CSV text with doubled quotes is held once" {
    const ledger = @import("../../core/ledger.zig");
    const Scratch = @import("../../core/scratch.zig").Scratch;
    const long = 2 * scan.long;
    const fields: C.Schema = &.{.{ .name = "t", .meaning = .text }};
    const plan: C.ReadPlan = .{ .source = .of(0), .columns = &.{.of(0)} };
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(t.allocator);
    try bytes.appendSlice(t.allocator, "t\n\"a\"\"b\"\n\"");
    try bytes.appendNTimes(t.allocator, '"', 2 * long);
    try bytes.appendSlice(t.allocator, "\"\n\"c\"\"d\"\n\"\"\"\"\n");
    // Room for the text as it is in the file, which is twice what it is without the doubled quotes.
    var budget: ledger.SharedBudget = .{ .limit = 2 * long + (256 << 10) };
    var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
    var scratch: Scratch = .init(charged.allocator(), 0);
    defer scratch.deinit();
    const a = scratch.allocator();
    const cfg = try csv.framed(a, charged.allocator(), bytes.items, 1, .{});
    try t.expectEqual(null, cfg.broken);
    const reading: csv.Reading = try .init(a, bytes.items, fields, cfg, plan);
    var want: usize = 0;
    for (cfg.parts.?) |part| {
        var records = reading.records(part);
        const tile = (try reading.offer(a, &records, 0, part.rows, C.Lease.most_rows, &.{})).tile;
        for (tile.columns[0].data.bytes) |text| {
            switch (want) {
                0 => try t.expectEqualStrings("a\"b", text),
                1 => try t.expect(text.len == long and std.mem.allEqual(u8, text, '"')),
                2 => try t.expectEqualStrings("c\"d", text),
                else => try t.expectEqualStrings("\"", text),
            }
            want += 1;
        }
    }
    try t.expectEqual(4, want);
}

test "spine read: a CSV column that is only asked which rows have a value may hold anything" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const int: C.Meaning = .{ .int = .{} };
    const fields: C.Schema = &.{ .{ .name = "k", .meaning = int }, .{ .name = "h", .meaning = int, .nullable = true } };
    const text = "k,h\n1,10\n2,\n3,ten\n";
    var plan = C.ReadPlan{ .source = .of(0), .columns = &.{ .of(1), .of(0) } };
    try t.expectError(error.CsvTypeChanged, tileOf(a, text, fields, .{}, plan));
    plan.columns = &.{ .{ .column = .{ .id = .of(1), .wants = .presence } }, .of(0) };
    const tile = try tileOf(a, text, fields, .{}, plan);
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
    const plan = C.ReadPlan{ .source = .of(0), .columns = &.{ .of(0), .of(1) } };
    const tile = try tileOf(a, "1|NA\n2|\"NA\"\nNA|ok\n", fields, .{
        .dialect = .{ .delimiter = '|' },
        .header = false,
        .nulls = &.{"NA"},
    }, plan);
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
    const plan: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), .of(1), .of(2), .of(3) } };
    const tile = try tileOf(a, "i,d,b,t\n,,,\n7,0.5,true,x\n", fields, .{}, plan);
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
    // Whichever columns are read: a record that isn't whole may be cut elsewhere than its writer meant.
    for ([_]struct { []const u8, anyerror }{
        .{ "1\n", error.CsvFieldCount },
        .{ "1,a,b\n", error.CsvFieldCount },
        .{ "1,\"a", error.CsvMalformed },
        .{ "1,\"a\"b\n", error.CsvMalformed },
    }) |case| for ([_]u32{ 0, 1 }) |column| {
        const bytes = try std.mem.concat(a, u8, &.{ "k,t\n", case[0] });
        const plan: C.ReadPlan = .{ .source = .of(0), .columns = &.{.of(column)} };
        try t.expectError(case[1], tileOf(a, bytes, fields, .{}, plan));
    };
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
    const text = "n,wide,day,at,exact\n\n" ++
        "1.5,12345678901234567890.5,1970-01-02,1970-01-02,1970-01-01T01:00:00.000000001+01:00\n" ++
        "\n\r\n,,,,\n-22.25,-3,1969-12-31,1970-01-01 00:00:01.5,\n\n";
    const plan: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), .of(1), .of(2), .of(3), .of(4) } };
    const tile = try tileOf(a, text, fields, .{}, plan);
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

test "spine read: a CSV file has the same types, rows and first error however it is cut, with any number of workers" {
    const records = "7,a,1.5\n" ++ "8,\"b\nb,\"\"b\",2.25\r\n" ++ "\n" ++ ",\"\",\n" ++
        "\"9\",\"\n\n\n\",1e2\n" ++ "\r\n";
    const Case = struct { text: []const u8, header: bool = true, columns: usize = 3 };
    for ([_]Case{
        .{ .text = "k,t,n\n" ++ times(records, 40) },
        .{ .text = times(records, 20) ++ "10,z,3", .header = false },
        .{ .text = "k,t,n\n" ++ times(records, 20) ++ "x,\xff,0\n" ++ times(records, 20) },
        .{ .text = "k,t,n\n" ++ times(records, 20) ++ "1,2\n" ++ times(records, 20) ++ "1,a\"b,3\n" },
        .{ .text = "k,t,n\n" ++ times(records, 20) ++ "1,a\"b,3\n" ++ times(records, 20) ++ "1,2\n" },
        .{ .text = "k,t,n\n" ++ times(records, 20) ++ "1,\"a" ++ records },
        .{ .text = "k,t,n\n" },
        .{ .text = "k,t,n\n\n\r\n\n" },
        .{ .text = "k\n" ++ times("1\n\n\"\"\n2.5\n\r\n", 30), .columns = 1 },
        .{ .text = "k\n1\n\n", .columns = 1 },
    }) |case| {
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        errdefer std.debug.print("{s}\n", .{case.text[0..@min(case.text.len, 200)]});
        var look: csv.Look = .{
            .from = if (case.header) std.mem.indexOfScalar(u8, case.text, '\n').? + 1 else 0,
            .columns = case.columns,
            .part = case.text.len + 1,
        };
        const whole = try csv.survey(a, t.allocator, case.text, look);
        try t.expect(whole.parts.len <= 1);
        const fields = try a.alloc(C.Field, case.columns);
        for (fields) |*f| f.* = .{ .name = "", .meaning = .bytes, .nullable = true };
        const slots = try a.alloc(C.ReadSlot, case.columns);
        for (slots, 0..) |*slot, i| slot.* = .of(@intCast(i));
        const plan: C.ReadPlan = .{ .source = .of(0), .columns = slots };
        const wanted = switch (try scan.reference.parse(a, case.text[look.from..], .{})) {
            .records => |all| all,
            .malformed => null,
        };
        try t.expectEqual(wanted == null or whole.broken != null, whole.broken != null);
        for ([_]usize{ 1, 2, 3, 7, 16, 61, 64, 65, 200, 1000 }) |part| {
            look.part = part;
            look.workers = 1;
            const one = try csv.survey(a, t.allocator, case.text, look);
            for ([_]usize{ 3, 8 }) |workers| {
                look.workers = workers;
                try t.expectEqualDeep(one, try csv.survey(a, t.allocator, case.text, look));
            }
            try t.expectEqual(whole.broken, one.broken);
            if (one.broken != null) continue;
            try t.expectEqualSlices(types.Type, whole.types, one.types);
            const cfg: CsvConfig = .{ .parts = one.parts };
            const reading: csv.Reading = try .init(a, case.text, fields, cfg, plan);
            // Blank lines are no records, but in a file of one column each is a NULL.
            var left: std.ArrayList(scan.reference.Record) = .empty;
            for (wanted.?) |record| if (record.len == case.columns) try left.append(a, record);
            var row: usize = 0;
            for (one.parts) |own| {
                var at = reading.records(own);
                var from: usize = 0;
                while (from < own.rows) {
                    const tile = (try reading.offer(a, &at, from, own.rows - from, 5, &.{})).tile;
                    try t.expectEqual(from, tile.first);
                    for (0..tile.len) |lane| {
                        for (tile.columns, left.items[row]) |column, text| {
                            try t.expectEqual(text.quoted or text.bytes.len > 0, hasValue(column, lane));
                            try t.expectEqualStrings(text.bytes, column.data.bytes[lane]);
                        }
                        row += 1;
                    }
                    from += tile.len;
                }
            }
            try t.expectEqual(left.items.len, row);
        }
    }
}

/// A field like others of its column, but now and then one that isn't.
fn writeField(out: *std.Io.Writer, random: std.Random, usual: usize) !void {
    const kind = if (random.uintLessThan(u8, 60) == 0) random.uintLessThan(usize, 10) else usual;
    if (random.uintLessThan(u8, 12) == 0) return;
    const quoted = random.uintLessThan(u8, 12) == 0;
    if (quoted) try out.writeByte('"');
    const digits = random.uintLessThan(u8, 19);
    const x = random.int(u64) % (std.math.powi(u64, 10, digits) catch unreachable);
    if (kind < 5 and random.uintLessThan(u8, 6) == 0) try out.writeByte('-');
    switch (kind) {
        0 => try out.print("{d}", .{x % 100}),
        1, 2 => try out.print("{d}", .{x}),
        3 => try out.print("{d}.{d:0>2}", .{ x % 1000, x / 1000 % 100 }),
        4 => try out.print("{d}.{d}", .{ x % 100_000, x % 7919 }),
        5, 8 => {
            // Now and then there is no such day or time, or not in nanoseconds.
            const odd = random.uintLessThan(u8, 200) == 0;
            const year = if (odd) random.uintLessThan(u32, 10_000) else 1900 + random.uintLessThan(u32, 200);
            const month = if (odd) random.uintLessThan(u32, 14) else 1 + random.uintLessThan(u32, 12);
            const days: u32 = if (odd) 32 else if (month < 8 and month % 2 == 1) 31 else 28;
            try out.print("{d:0>4}-{d:0>2}-{d:0>2}", .{ year, month, 1 + random.uintLessThan(u32, days) });
            if (kind == 8) {
                try out.writeByte(if (random.boolean()) ' ' else 'T');
                try out.print("{d:0>2}:", .{random.uintLessThan(u32, if (odd) 25 else 24)});
                try out.print("{d:0>2}:{d:0>2}", .{ random.uintLessThan(u32, 60), random.uintLessThan(u32, 60) });
                if (random.boolean()) try out.print(".{d}", .{if (odd) x else x % 1_000_000});
                if (random.uintLessThan(u8, 250) == 0) try out.writeAll("+01:30");
            }
        },
        6 => for (0..x % 90) |i| {
            const some = [_][]const u8{ "a", "0", "\u{e9}", "\u{4e16}", ".", " " };
            try out.writeAll(some[(x >> @intCast(i % 50)) % some.len]);
        },
        7 => if (random.uintLessThan(u8, 20) == 0) try out.writeAll("\xffq") else try out.writeAll("\u{1f600}"),
        else => if (quoted) try out.writeAll("1,\"\"\n,2") else try out.writeAll("007"),
    }
    if (quoted) try out.writeByte('"');
}

test "spine read: a CSV file's columns have the least types of their values, and exactly those values" {
    var prng = std.Random.DefaultPrng.init(11);
    const random = prng.random();
    for (0..300) |file| {
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const columns = random.intRangeAtMost(usize, 1, 7);
        var usual: [7]usize = undefined;
        for (&usual) |*one| one.* = random.uintLessThan(usize, 9);
        const rows = random.uintLessThan(usize, 120);
        const returns = random.boolean();
        var written: std.Io.Writer.Allocating = .init(a);
        const out = &written.writer;
        for (0..rows) |row| {
            if (random.uintLessThan(u8, 40) == 0) try out.writeAll(if (returns) "\r\n" else "\n");
            for (0..columns) |i| {
                if (i > 0) try out.writeByte(',');
                try writeField(out, random, usual[i]);
            }
            if (row + 1 < rows or random.boolean()) try out.writeAll(if (returns) "\r\n" else "\n");
        }
        const text = written.written();
        errdefer std.debug.print("file {d}, {d} columns:\n{s}\n", .{ file, columns, text });

        var records: std.ArrayList(scan.reference.Record) = .empty;
        for ((try scan.reference.parse(a, text, .{})).records) |record| {
            const blank = record.len == 1 and columns > 1;
            if (!blank) try records.append(a, record);
        }
        const wanted = try a.alloc(types.Type, columns);
        for (wanted, 0..) |*its, i| {
            its.* = .{};
            for (records.items) |record| if (record[i].quoted or record[i].bytes.len > 0) {
                its.* = its.join(types.classify(record[i].bytes, std.unicode.utf8ValidateSlice(record[i].bytes)));
            };
            if (its.kind == .string or its.kind == .binary) its.* = .{ .kind = its.kind };
        }
        const fields = try a.alloc(C.Field, columns);
        for (fields, wanted) |*f, its| f.* = .{ .name = "", .meaning = csv.meaningOf(its), .nullable = true };
        var slots: std.ArrayList(C.ReadSlot) = .empty;
        for (0..columns) |i| if (random.uintLessThan(u8, 4) > 0) try slots.append(a, .of(@intCast(i)));

        for ([_]usize{ 1, 9, 64, 65, 300, 5000 }) |part| for ([_]usize{ 1, 3 }) |workers| {
            const look: csv.Look = .{ .from = 0, .columns = columns, .part = part, .workers = workers };
            const found = try csv.survey(a, t.allocator, text, look);
            try t.expectEqual(null, found.broken);
            try t.expectEqualSlices(types.Type, wanted, found.types);
            if (workers > 1 or slots.items.len == 0) continue;
            const plan: C.ReadPlan = .{ .source = .of(0), .columns = slots.items };
            const reading: csv.Reading = try .init(a, text, fields, .{ .parts = found.parts }, plan);
            var row: usize = 0;
            for (found.parts) |own| {
                var at = reading.records(own);
                var from: usize = 0;
                while (from < own.rows) {
                    const tile = (try reading.offer(a, &at, from, own.rows - from, 70, &.{})).tile;
                    for (tile.columns, slots.items) |column, slot| for (0..tile.len) |lane| {
                        const i = slot.column.id.index();
                        const value = records.items[row + lane][i];
                        const there = value.quoted or value.bytes.len > 0;
                        try t.expectEqual(there, hasValue(column, lane));
                        if (!there) continue;
                        const its = csv.typeOf(fields[i].meaning);
                        switch (its.kind) {
                            .int64 => try t.expectEqual(types.parseInt(value.bytes).?, column.data.int[lane]),
                            .decimal => {
                                const data = column.data;
                                const x: i128 = if (data == .int) data.int[lane] else data.wide[lane];
                                try t.expectEqual(types.parseDecimal(value.bytes, its.scale, its.int_digits).?, x);
                            },
                            .date => try t.expectEqual(types.parseDate(value.bytes).?, column.data.int[lane]),
                            .timestamp => {
                                const x = types.timestampValue(its, value.bytes).?;
                                try t.expectEqual(x, column.data.int[lane]);
                            },
                            .float64 => try t.expectEqual(types.parseFloat(value.bytes).?, column.data.double[lane]),
                            .string, .binary => try t.expectEqualStrings(value.bytes, column.data.bytes[lane]),
                            else => {},
                        }
                    };
                    row += tile.len;
                    from += tile.len;
                }
            }
            try t.expectEqual(records.items.len, row);
        };
    }
}

test "spine read: a CSV field that is almost a day or a time has the type that it has by itself" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var some: std.ArrayList([]const u8) = .empty;
    for (0..15) |month| for (0..34) |day| {
        for ([_][]const u8{ "2023", "2024", "1900" }) |year|
            try some.append(a, try std.fmt.allocPrint(a, "{s}-{d:0>2}-{d:0>2}", .{ year, month, day }));
    };
    for ([_][]const u8{ "1677", "1678", "1699", "1700", "2199", "2200", "2262", "2263", "0000", "9999" }) |year|
        try some.append(a, try std.fmt.allocPrint(a, "{s}-06-15", .{year}));
    for (0..100) |n| for ([_][]const u8{ "{}:00:00", "00:{}:00", "00:00:{}" }) |form| {
        const time = try std.mem.replaceOwned(u8, a, form, "{}", try std.fmt.allocPrint(a, "{d:0>2}", .{n}));
        try some.append(a, try std.fmt.allocPrint(a, "2024-06-15 {s}", .{time}));
    };
    try some.appendSlice(a, &.{
        "2024-6-15",                  "2024/06/15",                  "2024-06-1x",
        "2024-06-150",                "-024-06-15",                  "2024-06--5",
        "2024.06.15",                 "2024-06-15 ",                 "2024-06-15T01:02:03",
        "2024-06-15t01:02:03",        "2024-06-15-01:02:03",         "2024-06-15 01-02-03",
        "2024-06-15 01:02",           "2024-06-15 01:02:0",          "2024-06-15 01:02:03.",
        "2024-06-15 01:02:03.1",      "2024-06-15 01:02:03.123456",  "2024-06-15 01:02:03;5",
        "2024-06-15 01:02:03 5",      "2024-06-15 01:02:03.1234567", "2024-06-15 01:02:03.123456000",
        "2024-06-15 01:02:03.12345x", "2024-06-15 01:02:03.1.2",     "2024-06-15 01:02:03Z",
        "2024-06-15 01:02:03+01:00",  "2024-06-15 01:02:03.5Z",      "1500-06-15 01:02:03",
        "2024-02-30 01:02:03",
    });
    for ([_][]const u8{ "2024-01-01", "2024-01-01 00:00:00" }) |usual| for (some.items) |one| {
        errdefer std.debug.print("{s} among {s}\n", .{ one, usual });
        var text: std.ArrayList(u8) = .empty;
        for (0..9) |i| try text.print(a, "{s}\n", .{if (i == 3) one else usual});
        const found = try csv.survey(a, t.allocator, text.items, .{ .from = 0, .columns = 1 });
        const want = types.classify(usual, true).join(types.classify(one, true));
        try t.expectEqual(if (want.kind == .string) types.Type{ .kind = .string } else want, found.types[0]);
    };
}

test "spine read: only the columns asked for have the type of all values in a CSV file" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const text = times("1,1,1\n", 10) ++ "x,2.5,\xff\n" ++ times("1,1,1\n", 10);
    const found = try csv.survey(arena.allocator(), t.allocator, text, .{
        .from = 0,
        .columns = 3,
        .asked = &.{ false, true, false },
        .early = 20,
        .part = 8,
        .workers = 3,
    });
    for (found.types, found.early, [_]types.Kind{ .int64, .decimal, .int64 }) |all, early, kind| {
        try t.expectEqual(kind, all.kind);
        try t.expectEqual(.int64, early.kind);
    }
}

test "spine read: a survey of a CSV file gives back what it takes when there is no memory" {
    const Survey = struct {
        fn run(a: std.mem.Allocator) !void {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const text = times("1,\"a\"\"b\"\n", 9);
            const found = try csv.survey(arena.allocator(), a, text, .{ .from = 0, .columns = 2, .part = 16 });
            try t.expectEqual(null, found.broken);
        }
    };
    try t.checkAllAllocationFailures(t.allocator, Survey.run, .{});
}
