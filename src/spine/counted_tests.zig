//! Totals of all rows from how often each entry of a dictionary comes. They have to be what the rows give, whatever is in
//! the file, and `scan_all` asks for the rows.
const std = @import("std");
const t = std.testing;
const c = @import("contract.zig");
const query = @import("query.zig");
const shapes = @import("shapes.zig");
const parquet = @import("output/parquet.zig");
const metadata = @import("../core/parquet/metadata.zig");
const split = @import("read/split.zig");
const marks = @import("read/counts.zig");
const Settings = @import("choose.zig").Settings;

const io = std.Io.Threaded.global_single_threaded.io();
const fixtures = "ci/fixtures/parquet/";

/// What a query says, or the error it ends with, and how many rows were taken as counts.
const Said = struct { text: []const u8, counted: u64 };

fn ask(a: std.mem.Allocator, sql: []const u8, settings: Settings) !Said {
    const text = lines(a, sql, settings) catch |err| if (err == error.OutOfMemory and settings.memory == null) return err else @errorName(err);
    return .{ .text = text, .counted = shapes.rowsBy(.group_by_times) };
}

fn lines(a: std.mem.Allocator, sql: []const u8, settings: Settings) ![]const u8 {
    shapes.forget();
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, settings, null, null);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return std.mem.trimEnd(u8, out.written(), "\n");
}

/// The same from the rows and from the counts, with any number of workers. How many rows were counted.
fn same(a: std.mem.Allocator, sql: []const u8) !u64 {
    errdefer std.debug.print("{s}\n", .{sql});
    const rows = try ask(a, sql, .{ .scan_all = true });
    try t.expectEqual(0, rows.counted);
    var counted: u64 = 0;
    for ([_]usize{ 1, 3, 8 }) |workers| {
        const got = try ask(a, sql, .{ .workers = workers, .all_workers = true });
        try t.expectEqualStrings(rows.text, got.text);
        counted = got.counted;
        // Which row groups are divided depends on how many workers there are, so only one worker has them all.
        if (workers == 1 and counted == 0) break;
    }
    return counted;
}

test "counts by dictionary: every column of every file has the same totals as by its rows" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var names: std.heap.ArenaAllocator = .init(t.allocator);
    defer names.deinit();
    var dir = try std.Io.Dir.cwd().openDir(io, fixtures, .{ .iterate = true });
    defer dir.close(io);
    var files: usize = 0;
    var each = dir.iterate();
    while (try each.next(io)) |entry| {
        if (!std.mem.endsWith(u8, entry.name, ".parquet")) continue;
        _ = arena.reset(.retain_capacity);
        _ = names.reset(.retain_capacity);
        const a = arena.allocator();
        const from = try std.fmt.allocPrint(names.allocator(), "'" ++ fixtures ++ "{s}'", .{entry.name});
        const columns = columnsOf(names.allocator(), from) catch continue; // it has to be a file that can be read
        var counted: u64 = 0;
        for (columns) |name| {
            for ([_][]const u8{
                "SELECT min({c}) AS a, max({c}) AS b, count({c}) AS n, count(*) AS m FROM {f}",
                "SELECT sum({c}) AS a, avg({c}) AS b, count(*) AS m FROM {f}",
            }) |form| {
                const some = try std.mem.replaceOwned(u8, a, form, "{f}", from);
                counted += try same(a, try std.mem.replaceOwned(u8, a, some, "{c}", name));
            }
        }
        files += @intFromBool(counted > 0);
    }
    // Most writers have a dictionary for some column.
    try t.expect(files >= 20);
}

fn columnsOf(a: std.mem.Allocator, from: []const u8) ![]const []const u8 {
    var q: query.Query = undefined;
    try q.init(t.allocator, try std.fmt.allocPrint(a, "SELECT * FROM {s}", .{from}), .{}, null, null);
    defer q.deinit();
    const names = try a.alloc([]const u8, @min(q.schema().len, 12));
    for (names, q.schema()[0..names.len]) |*name, field| name.* = try std.fmt.allocPrint(a, "\"{s}\"", .{field.name});
    return names;
}

const max = std.math.floatMax(f64);
const nan = std.math.nan(f64);
const inf = std.math.inf(f64);

const Row = struct { i: ?i64 = null, l: ?i64 = null, u: ?i128 = null, d: ?f64 = null, s: ?[]const u8 = null };

/// A file with a row group for each list of rows. Every one of them comes so many times, in no order that would make
/// anything but a dictionary the shortest way to write them. If each comes once, they stay in the order of the list.
fn made(a: std.mem.Allocator, tmp: *t.TmpDir, name: []const u8, groups: []const []const Row, times: usize) ![]const u8 {
    const fields: []const c.Field = &.{
        .{ .name = "i", .meaning = .int32, .nullable = true },
        .{ .name = "l", .meaning = .int64, .nullable = true },
        .{ .name = "u", .meaning = .{ .int = .{ .signed = false } }, .nullable = true },
        .{ .name = "d", .meaning = .float64, .nullable = true },
        .{ .name = "s", .meaning = .text, .nullable = true },
    };
    const sink = try parquet.ParquetSink.init(t.allocator, fields, null);
    defer sink.deinit();
    const to = sink.sink();
    var random = std.Random.DefaultPrng.init(5);
    for (groups) |some| {
        const n = some.len * times;
        sink.options.cuts.rows = n;
        if (sink.rows) |*rows| rows.cuts.rows = n;
        const which = try a.alloc(usize, n);
        for (which, 0..) |*one, i| one.* = i % some.len;
        if (times > 1) random.random().shuffle(usize, which);
        var columns: [fields.len]c.Column = undefined;
        inline for (@typeInfo(Row).@"struct".field_names, .{ "int", "int", "wide", "double", "bytes" }, 0..) |field, lane, at| {
            const T = @typeInfo(@FieldType(Row, field)).optional.child;
            const values = try a.alloc(T, n);
            const valid = try a.alloc(u64, (n + 63) / 64);
            @memset(valid, 0);
            for (values, which, 0..) |*value, one, i| {
                const own = @field(some[one], field);
                value.* = own orelse if (T == []const u8) "" else std.mem.zeroes(T);
                if (own != null) valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
            }
            columns[at] = .{ .valid = valid, .data = @unionInit(@FieldType(c.Column, "data"), lane, values) };
        }
        try to.write(to.ctx, .{ .tile = .{ .len = n, .columns = &columns } });
    }
    try to.commit(to.ctx);
    try tmp.dir.writeFile(io, .{ .sub_path = name, .data = sink.committed });
    return std.fmt.allocPrint(a, "'{s}/{s}'", .{ try tmp.dir.realPathFileAlloc(io, ".", a), name });
}

test "counts by dictionary: NULLs, zeros, NaN, sums that nearly overflow, and what a total adds to each value" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const top = std.math.maxInt(i64);
    const least = std.math.minInt(i64);
    const widest = std.math.maxInt(u64);
    const low = std.math.minInt(i32);
    const none: Row = .{};
    const cases = [_]struct { name: []const u8, groups: []const []const Row, times: usize = 1000, column: []const u8 = "", sum: ?[]const u8 = null }{
        // Any values and their negatives, and one that is never there.
        .{ .name = "cancel", .column = "i", .sum = "0", .groups = &.{ &.{
            .{ .i = 50_000, .l = top, .u = 7, .d = 0.1, .s = "x" },
            .{ .i = -50_000, .l = -top, .u = widest, .d = -0.1, .s = "y" },
            .{ .i = 0, .l = 0, .u = 0, .d = 0, .s = "" },
            none,
        }, &.{none} } },
        .{ .name = "extremes", .column = "l", .sum = "9223372036854775806000", .groups = &.{&.{
            .{ .i = low, .l = top, .u = widest, .d = 1e308, .s = "a" },
            .{ .i = std.math.maxInt(i32), .l = least, .u = widest, .d = 1e308, .s = "b" },
            .{ .i = low, .l = top, .u = widest, .d = -1e308, .s = "a" },
        }} },
        // Three times the largest and twice its negative is just the largest, though neither product is a double.
        .{ .name = "large", .times = 1, .groups = &.{&(@as([15]Row, @splat(.{ .d = max })) ++ @as([15]Row, @splat(.{ .d = -max })) ++
            @as([70]Row, @splat(.{ .d = 0 })) ++ .{ Row{ .d = max }, none })} },
        .{ .name = "nans", .groups = &.{ &.{ .{ .i = 100_000, .d = -0.0, .s = "" }, .{ .i = 1, .d = 0, .s = "" } }, &.{ .{ .i = 1, .d = nan }, none } } },
        .{ .name = "minus", .groups = &.{&.{ .{ .d = -0.0 }, none }} },
        .{ .name = "infs", .groups = &.{ &.{ .{ .d = inf, .s = "" }, .{ .d = 1, .s = "" } }, &.{.{ .d = -inf, .s = "" }} } },
    };
    var counted: [@typeInfo(Row).@"struct".field_names.len]u64 = @splat(0);
    for (cases) |case| {
        errdefer std.debug.print("{s}\n", .{case.name});
        const from = try made(a, &tmp, case.name, case.groups, case.times);
        inline for (@typeInfo(Row).@"struct".field_names, 0..) |name, at| {
            for ([_][]const u8{
                "SELECT sum({c}) AS a, count(*) AS n FROM {f}",
                "SELECT sum({c}) AS a, sum({c} + 1) AS b, avg({c} + 2) AS d, avg({c}) AS e FROM {f}",
                "SELECT min({c}) AS a, max({c}) AS b, count({c}) AS n FROM {f}",
            }, 0..) |form, i| {
                if (comptime std.mem.eql(u8, name, "s")) if (i != 2) continue;
                const some = try std.mem.replaceOwned(u8, a, form, "{f}", from);
                counted[at] += try same(a, try std.mem.replaceOwned(u8, a, some, "{c}", name));
            }
        }
        if (case.sum) |sum| {
            const got = try ask(a, try std.fmt.allocPrint(a, "SELECT sum({s}) AS a FROM {s}", .{ case.column, from }), .{});
            try t.expectEqualStrings(try std.fmt.allocPrint(a, "{{\"a\":{s}}}", .{sum}), got.text);
            try t.expect(got.counted > 0);
        }
        if (std.mem.eql(u8, case.name, "large")) {
            const got = try ask(a, try std.fmt.allocPrint(a, "SELECT sum(d) AS d FROM {s}", .{from}), .{});
            try t.expectEqual(max, try std.fmt.parseFloat(f64, got.text["{\"d\":".len .. got.text.len - 1]));
            try t.expect(got.counted > 0);
        }
    }
    for (counted) |n| try t.expect(n > 0);
}

test "counts by dictionary: a query takes them where it can, and nowhere else" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const from = "'" ++ fixtures ++ "group_order.parquet'";
    for ([_]struct { bool, []const u8 }{
        .{ true, "SELECT sum(i) AS a, count(*) AS b FROM {f}" },
        .{ true, "SELECT sum(i) AS a, count(*) AS b, avg(i) AS c FROM {f}" },
        .{ true, "SELECT min(i) AS a, max(k) AS b FROM {f}" },
        .{ true, "SELECT a FROM (SELECT sum(i) AS a FROM {f}) WHERE a > 0" },
        .{ false, "SELECT sum(i) AS a FROM {f} WHERE i > 200" },
        .{ false, "SELECT sum(i * 3) AS a FROM {f}" },
        .{ false, "SELECT sum(i) FILTER (WHERE i > 200) AS a FROM {f}" },
        .{ false, "SELECT count(DISTINCT i) AS a, sum(i) AS b FROM {f}" },
        .{ false, "SELECT k, sum(i) AS a FROM {f} GROUP BY k ORDER BY k" },
        .{ false, "SELECT sum(i) AS a FROM (SELECT i FROM {f} LIMIT 5000)" },
        .{ false, "SELECT stddev(i) AS a, sum(i) AS b FROM {f}" },
    }) |case| {
        const sql = try std.mem.replaceOwned(u8, a, case[1], "{f}", from);
        errdefer std.debug.print("{s}\n", .{sql});
        const counted = try same(a, sql);
        try t.expectEqual(case[0], counted > 0);
    }
}

test "counts by dictionary: the parts of a divided row group come as rows, and whole ones next to them as counts" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const usual = split.tested;
    defer split.tested = usual;
    split.tested = 1 << 10;
    const some: []const Row = &.{ .{ .i = 70_000, .s = "a" }, .{ .i = -3, .s = "b" }, .{ .i = 12, .s = "" }, .{} };
    // The large one is divided if there are workers left over.
    const from = try made(a, &tmp, "x", &.{ some[0..1], some }, 20_000);
    const sql = try std.fmt.allocPrint(a, "SELECT sum(i) AS a, count(i) AS b, count(*) AS n, min(s) AS c FROM {s}", .{from});
    const right = (try ask(a, sql, .{ .scan_all = true })).text;
    var mixed = false;
    for ([_]usize{ 1, 2, 3, 8 }) |workers| {
        _ = marks.take(.divided);
        const got = try ask(a, sql, .{ .workers = workers, .all_workers = true });
        try t.expectEqualStrings(right, got.text);
        const divided = marks.take(.divided) > 0;
        if (!divided) try t.expect(got.counted >= 80_000) else try t.expect(got.counted < 100_000);
        mixed = mixed or divided;
    }
    try t.expect(mixed);
}

test "counts by dictionary: many sums that add something to one column are one sum and one count" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const least = std.math.minInt(i32);
    const most = std.math.maxInt(i32);
    // The sums of these are more than 32 bits hold, and those of the last column more than 64 bits do.
    const some: []const Row = &.{ .{ .i = most, .l = std.math.maxInt(i64) }, .{ .i = most, .l = 5 }, .{ .i = 0, .l = -5 }, .{ .i = least, .l = 0 }, .{} };
    const from = try made(a, &tmp, "x", &.{ some, some[4..], some[0..2] }, 1000);
    for ([_][]const u8{ "i", "l" }) |name| {
        var sql: std.Io.Writer.Allocating = .init(a);
        try sql.writer.print("SELECT sum({s}) AS s0", .{name});
        for (1..90) |n| try sql.writer.print("{s}sum({s} + {d}) AS s{d}", .{ ", ", name, n, n });
        try sql.writer.print(" FROM {s}", .{from});
        const counted = try same(a, sql.written());
        // A value of 64 bits may have no room for what is added, and only its row can say so.
        if (name[0] == 'l') {
            try t.expectEqual(0, counted);
            try t.expect((try ask(a, sql.written(), .{})).text[0] != '{');
            continue;
        }
        // One group has no value at all, and so no dictionary.
        try t.expectEqual(7000, counted);
        const got = (try ask(a, sql.written(), .{})).text;
        const sum: i64 = 1000 * (4 * @as(i64, most) + least);
        const wanted = try std.fmt.allocPrint(a, "{{\"s0\":{d},\"s1\":{d},", .{ sum, sum + 6000 });
        try t.expectEqualStrings(wanted, got[0..wanted.len]);
        try t.expect(std.mem.endsWith(u8, got, try std.fmt.allocPrint(a, "\"s89\":{d}}}", .{sum + 89 * 6000})));
    }
}

test "counts by dictionary: a sum that is too large for a moment is right once the rest has come" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var some: [1024]Row = @splat(.{ .d = 0 });
    some[0].d = max;
    some[1].d = 0x1p968;
    some[2].d = 0x1.8p969;
    some[8].d = -max;
    // The same few values as rows, one after the other: too few for a dictionary.
    const few: []const Row = &.{ some[0], some[1], some[2], some[8] };
    for ([_][]const Row{ &some, few }, [_]f64{ 0x1p960, 0x1p968 }, 0..) |rows, mean, case| {
        const from = try made(a, &tmp, if (case == 0) "many" else "few", &.{rows}, 1);
        const sum = try std.fmt.allocPrint(a, "SELECT sum(d) AS x FROM {s}", .{from});
        const avg = try std.fmt.allocPrint(a, "SELECT avg(d) AS x FROM {s}", .{from});
        try t.expectEqual(if (case == 0) @as(u64, 1024) else 0, try same(a, sum));
        _ = try same(a, avg);
        for ([_][]const u8{ sum, avg }, [_]f64{ 0x1p970, mean }) |sql, right| {
            const got = (try ask(a, sql, .{})).text;
            try t.expectEqual(right, try std.fmt.parseFloat(f64, got["{\"x\":".len .. got.len - 1]));
        }
    }
}

test "counts by dictionary: any memory limit that is enough for the rows is enough for the counts" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const sql = "SELECT sum(i) AS a, min(k) AS b, max(k) AS c, count(*) AS n FROM '" ++ fixtures ++ "group_order.parquet'";
    const right = (try ask(a, sql, .{ .scan_all = true })).text;
    for ([_]usize{ 1, 8 }) |workers| {
        var enough = false;
        var counted = false;
        var refused = false;
        var memory: usize = 64 << 10;
        while (memory < 64 << 20) : (memory += memory / 6) {
            errdefer std.debug.print("{d} workers, {d} bytes\n", .{ workers, memory });
            const rows = try ask(a, sql, .{ .workers = workers, .memory = memory, .scan_all = true });
            const got = try ask(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true });
            const fits = std.mem.eql(u8, right, got.text);
            if (!fits) try t.expect(std.mem.eql(u8, rows.text, got.text) and !enough);
            enough = fits;
            refused = refused or !fits;
            counted = counted or got.counted > 0;
        }
        try t.expect(enough and counted and refused);
    }
}

test "counts by dictionary: a damaged page is reported as it is by the rows" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, fixtures ++ "group_order.parquet", a, .unlimited);
    const meta = try metadata.open(a, bytes);
    const from = try std.fmt.allocPrint(a, "'{s}/x.parquet'", .{try tmp.dir.realPathFileAlloc(io, ".", a)});
    var failed: usize = 0;
    for (meta.row_groups.items, 0..) |rg, group| for (rg.columns.items) |column| {
        const cm = column.meta_data.?;
        const data: usize = @intCast(cm.data_page_offset);
        const first: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
        const end = first + @as(usize, @intCast(cm.total_compressed_size));
        for ([_]usize{ first, first + 30, data, data + 40, end - 1 }) |at| {
            if (at >= end) continue;
            errdefer std.debug.print("row group {d}, byte {d}\n", .{ group, at });
            const other = try a.dupe(u8, bytes);
            defer a.free(other);
            other[at] ^= 0xff;
            try tmp.dir.writeFile(io, .{ .sub_path = "x.parquet", .data = other });
            const sql = try std.mem.replaceOwned(u8, a, "SELECT sum(i) AS a, min(k) AS b, count(*) AS n FROM {f}", "{f}", from);
            _ = try same(a, sql);
            failed += @intFromBool((try ask(a, sql, .{})).text[0] != '{');
        }
        if (group > 2) break;
    };
    try t.expect(failed > 0);
}

test "counts by dictionary: every way for a column not to add up is noticed" {
    const values: c.Plain = .{ .int = &.{ 7, 8 } };
    const good: c.Counted = .{ .rows = 5, .columns = &.{.{ .values = values, .times = &.{ 2, 2 }, .absent = 1 }} };
    try good.check();
    for ([_]c.Counted.Counts{
        .{ .values = values, .times = &.{ 2, 3 }, .absent = 1 },
        .{ .values = values, .times = &.{2}, .absent = 3 },
        .{ .values = values, .times = &.{ 2, 2 }, .absent = 0 },
    }) |bad| try t.expectError(error.BadCounts, (c.Counted{ .rows = 5, .columns = &.{bad} }).check());
    const over: c.Counted.Counts = .{ .values = values, .times = &.{ std.math.maxInt(u64), 6 }, .absent = 0 };
    try t.expectError(error.Overflow, (c.Counted{ .rows = 5, .columns = &.{over} }).check());
}
