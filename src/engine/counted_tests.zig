//! Totals and groups of rows from how often each entry of a dictionary comes. They have to be what the rows give, whatever is in
//! the file, and `scan_all` asks for the rows.
const std = @import("std");
const t = std.testing;
const c = @import("contract.zig");
const drive = @import("drive.zig");
const query = @import("query.zig");
const read = @import("read.zig");
const work = @import("work.zig");
const shapes = @import("shapes.zig");
const parquet = @import("output/parquet.zig");
const metadata = @import("../core/parquet/metadata.zig");
const split = @import("read/split.zig");
const hw = @import("../core/hw.zig");
const marks = @import("read/counts.zig");
const footer_tools = @import("read/footer_tools.zig");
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
    // A date is its days, but only a column's own.
    const some = try made(a, &tmp, "days", &.{&.{ .{ .i = 15_888 }, .{ .i = 15_917 }, .{ .i = -400_000 } }}, 1000);
    const days = try std.fmt.allocPrint(a, "SELECT min(make_date(i)) AS a, max(make_date(i)) AS b FROM {s}", .{some});
    try t.expectEqual(3000, try same(a, days));
    try t.expectEqualStrings("{\"a\":-400000,\"b\":15917}", (try ask(a, days, .{})).text);
    try t.expectEqual(0, try same(a, try std.fmt.allocPrint(a, "SELECT min(make_date(i + 1)) AS a FROM {s}", .{some})));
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
        .{ true, "SELECT sum(i) AS a FROM {f} WHERE i > 200" },
        .{ true, "SELECT i, count(*) AS n FROM {f} GROUP BY i" },
        .{ true, "SELECT i, count(*) AS n FROM {f} WHERE i <> 200 GROUP BY i ORDER BY n DESC" },
        .{ true, "SELECT i, count(*) AS n FROM {f} WHERE i <> 200 GROUP BY i ORDER BY n DESC LIMIT 5" },
        .{ true, "SELECT i + 1 AS j, count(*) AS n FROM {f} WHERE i % 3 = 1 GROUP BY i HAVING count(*) > 2" },
        .{ true, "SELECT i, count(*) AS n FROM {f} WHERE k <> 'alpha' GROUP BY i" },
        .{ false, "SELECT i, count(*) AS n FROM {f} WHERE i > (SELECT stddev(i) FROM {f}) GROUP BY i" },
        .{ false, "SELECT i, count(*) AS n, sum(i) AS s FROM {f} GROUP BY i" },
        .{ false, "SELECT i, k, count(*) AS n FROM {f} GROUP BY i, k" },
        .{ false, "SELECT i % 7 AS j, count(*) AS n FROM {f} GROUP BY i % 7" },
        .{ false, "SELECT i, count(*) FILTER (WHERE i > 9) AS n FROM {f} GROUP BY i" },
        .{ false, "SELECT i, count(*) AS n FROM (SELECT i FROM {f} WHERE i > 9 LIMIT 5000) GROUP BY i" },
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
    // The large one is divided if there are more workers than row groups.
    const from = try made(a, &tmp, "x", &.{ some[0..1], some }, 20_000);
    const sql = try std.fmt.allocPrint(a, "SELECT sum(i) AS a, count(i) AS b, count(*) AS n, min(s) AS c FROM {s}", .{from});
    const right = (try ask(a, sql, .{ .scan_all = true })).text;
    var mixed = false;
    for ([_]usize{ 1, 2, 3, 8 }) |workers| {
        _ = marks.take(.divided);
        const got = try ask(a, sql, .{ .workers = workers, .all_workers = true });
        try t.expectEqualStrings(right, got.text);
        const divided = marks.take(.divided) > 0;
        try t.expectEqual(workers > 2, divided);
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
            for ([_][]const u8{
                "SELECT sum(i) AS a, min(k) AS b, count(*) AS n FROM {f}",
                "SELECT i, count(*) AS n FROM {f} WHERE i <> 200 GROUP BY i ORDER BY n DESC",
                "SELECT k, count(*) AS n FROM {f} GROUP BY k",
            }) |form| {
                const sql = try std.mem.replaceOwned(u8, a, form, "{f}", from);
                _ = try same(a, sql);
                failed += @intFromBool((try ask(a, sql, .{})).text[0] != '{');
            }
        }
        if (group > 2) break;
    };
    try t.expect(failed > 0);
}

test "counts by dictionary: a false statistic makes no difference between counts and rows" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const rows: []const Row = &.{ .{ .i = -12345 }, .{ .i = 23456 }, .{ .i = 23457 }, .{ .i = 23458 } };
    _ = try made(a, &tmp, "good", &.{ rows, rows }, 60_000);
    const from = try std.fmt.allocPrint(a, "'{s}/x.parquet'", .{try tmp.dir.realPathFileAlloc(io, ".", a)});
    const good = try tmp.dir.readFileAlloc(io, "good", a, .unlimited);
    const footer = good.len - 8 - std.mem.readInt(u32, good[good.len - 8 ..][0..4], .little);
    // Every row of a row group passes, or no row of a page does. The rows are read by both, so the counts have to be.
    for ([_]enum { none, least_of_groups, largest_of_page }{ .none, .least_of_groups, .largest_of_page }) |false_one| {
        const bytes = try a.dupe(u8, good);
        switch (false_one) {
            .none => {},
            .least_of_groups => try t.expect(std.mem.replace(u8, good[footer..], &std.mem.toBytes(@as(i32, -12345)), &std.mem.toBytes(@as(i32, 12345)), bytes[footer..]) >= 2),
            .largest_of_page => {
                const at = std.mem.lastIndexOf(u8, good[0..footer], &std.mem.toBytes(@as(i32, 23458))).?;
                bytes[at..][0..4].* = std.mem.toBytes(@as(i32, -1));
            },
        }
        try tmp.dir.writeFile(io, .{ .sub_path = "x.parquet", .data = bytes });
        // A total of the column besides the count is only taken from rows.
        const by_rows = try std.fmt.allocPrint(a, "SELECT i, count(i) AS n FROM {s} WHERE i > 0 GROUP BY i", .{from});
        const by_counts = try std.fmt.allocPrint(a, "SELECT i, count(*) AS n FROM {s} WHERE i > 0 GROUP BY i", .{from});
        const right = try ask(a, by_rows, .{});
        try t.expectEqual(0, right.counted);
        const truth = try ask(a, by_rows, .{ .scan_all = true });
        try t.expectEqual(false_one == .none, std.mem.eql(u8, right.text, truth.text));
        var counted: u64 = 0;
        for ([_]usize{ 1, 3, 8 }) |workers| for ([_]?usize{ null, 40 << 20 }) |memory| {
            errdefer std.debug.print("{t}, {d} workers, memory {?d}\n", .{ false_one, workers, memory });
            const got = try ask(a, by_counts, .{ .workers = workers, .memory = memory, .all_workers = true });
            try t.expectEqualStrings(right.text, got.text);
            counted += got.counted;
        };
        try t.expect(counted > 0);
    }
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
    // Where each comes first: all that some row has are in the list, once, and it may have others too.
    const three: c.Plain = .{ .int = &.{ 7, 8, 9 } };
    for ([_]struct { in_order: []const u32, fits: bool }{
        .{ .in_order = &.{ 2, 0 }, .fits = true },
        .{ .in_order = &.{ 2, 1, 0 }, .fits = true },
        .{ .in_order = &.{0}, .fits = false },
        .{ .in_order = &.{ 1, 0 }, .fits = false }, // as many as there have to be, but not those
        .{ .in_order = &.{ 0, 2 }, .fits = false },
        .{ .in_order = &.{ 2, 2, 0 }, .fits = false },
        .{ .in_order = &.{ 2, 0, 3 }, .fits = false },
    }) |list| {
        const counted: c.Counted = .{ .rows = 5, .columns = &.{.{
            .values = three,
            .times = &.{ 2, 0, 3 },
            .absent = 0,
            .first = &.{ 3, 1, 0 },
            .in_order = list.in_order,
        }} };
        if (list.fits) try counted.check() else try t.expectError(error.BadCounts, counted.check());
    }
    const over: c.Counted.Counts = .{ .values = values, .times = &.{ std.math.maxInt(u64), 6 }, .absent = 0 };
    try t.expectError(error.Overflow, (c.Counted{ .rows = 5, .columns = &.{over} }).check());
    // With places, absent_first is required exactly when absent > 0, including an empty dictionary.
    try (c.Counted{ .rows = 5, .columns = &.{.{ .values = values, .times = &.{ 2, 2 }, .absent = 1, .first = &.{ 2, 0 }, .absent_first = 4, .in_order = &.{ 1, 0 } }} }).check();
    try (c.Counted{ .rows = 3, .columns = &.{.{ .values = .{ .int = &.{} }, .times = &.{}, .absent = 3, .absent_first = 0 }} }).check();
    try t.expectError(error.BadCounts, (c.Counted{ .rows = 5, .columns = &.{.{ .values = values, .times = &.{ 2, 2 }, .absent = 1, .first = &.{ 2, 0 }, .in_order = &.{ 1, 0 } }} }).check());
    try t.expectError(error.BadCounts, (c.Counted{ .rows = 4, .columns = &.{.{ .values = values, .times = &.{ 2, 2 }, .absent = 0, .first = &.{ 2, 0 }, .absent_first = 1, .in_order = &.{ 1, 0 } }} }).check());
}

test "counts by dictionary: groups of a column, and what a filter leaves of it, are those of the rows" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // Of values that are one key the first is handed out, and of each group its place is where it began. Some begin only
    // after two tiles, and in another order than the dictionary of the row group before has them.
    var late: [40_000]Row = undefined;
    for (&late, 0..) |*row, i| {
        const x: i64 = @intCast(i);
        const k = if (i < 35_000) @mod(x * x, 13) else 60 - @mod(x, 40);
        row.* = .{ .i = k - 5, .l = (k - 5) * (1 << 40), .u = @intCast(k), .d = @floatFromInt(k - 5), .s = ([_][]const u8{ "", "b", "a", "long enough to be no short text" })[@intCast(@mod(k, 4))] };
    }
    const zeros: []const Row = &.{ .{ .i = 0, .l = 0, .u = 0, .d = -0.0, .s = "" }, .{ .i = 7, .l = 7, .u = 7, .d = 0, .s = "x" }, .{ .i = 7, .l = 7, .u = 7, .d = nan, .s = "x" }, .{ .i = -9, .l = -9, .u = 9, .d = -nan, .s = "y" }, .{ .i = 1, .l = 1, .u = 1, .d = inf, .s = "z" } };
    const files = [_]struct { name: []const u8, groups: []const []const Row, times: usize }{
        .{ .name = "late", .groups = &.{ &late, late[30_000..], late[0..20_000] }, .times = 1 },
        .{ .name = "zeros", .groups = &.{ zeros, zeros[1..], zeros[0..2] }, .times = 1500 },
        // One row group has a NULL, and another nothing else.
        .{ .name = "nulls", .groups = &.{ zeros, zeros ++ &[_]Row{.{}}, &.{.{}}, zeros[2..] }, .times = 900 },
    };
    const forms = [_][]const u8{
        "SELECT {c}, count(*) AS n FROM {f} WHERE {w} GROUP BY {c}",
        "SELECT {c}, count(*) AS n FROM {f} WHERE {w} GROUP BY {c} ORDER BY n DESC",
        "SELECT {c}, count(*) AS n FROM {f} WHERE {w} GROUP BY {c} ORDER BY n, {c} LIMIT 3",
        "SELECT count(*) AS n, min({c}) AS a, count({c}) AS b FROM {f} WHERE {w}",
        "SELECT n, count(*) AS m FROM (SELECT {c}, count(*) AS n FROM {f} WHERE {w} GROUP BY {c}) GROUP BY n",
        "SELECT {c}, count(*) AS n FROM {f} WHERE {w} GROUP BY {c} UNION ALL SELECT {c}, 1 AS n FROM {f} WHERE {c} IS NULL",
    };
    const numbers = [_][]const u8{ "true", "{c} <> 0", "{c} > 1", "{c} = 7", "{c} > 1000", "{c} >= -100000", "{c} IN (0, 1, 7)", "{c} < 0 OR {c} > 6", "{c} IS NOT NULL", "{c} IS NULL", "coalesce({c}, 7) = 7", "10 / ({c} - 8) > 0", "10 / ({c} - 7) > 0", "NOT {c} BETWEEN 1 AND 7" };
    const texts = [_][]const u8{ "true", "{c} <> ''", "{c} LIKE '%x%'", "{c} > 'a'", "length({c}) = 1", "{c} = 'nothing'", "coalesce({c}, 'x') = 'x'", "CAST({c} AS INTEGER) = 1" };
    for (files) |file| {
        const from = try made(a, &tmp, file.name, file.groups, file.times);
        inline for (@typeInfo(Row).@"struct".field_names) |name| {
            var counted: u64 = 0;
            for (if (comptime std.mem.eql(u8, name, "s")) &texts else &numbers) |filter| for (forms) |form| {
                var some = try std.mem.replaceOwned(u8, a, form, "{w}", filter);
                some = try std.mem.replaceOwned(u8, a, some, "{f}", from);
                counted += try same(a, try std.mem.replaceOwned(u8, a, some, "{c}", name));
            };
            errdefer std.debug.print("{s} of {s}\n", .{ name, file.name });
            try t.expect(counted > 0);
        }
    }
}

test "counts by dictionary: a dictionary with too many entries is only decompressed for the rows" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var rows: [1000]Row = undefined;
    for (&rows, 0..) |*row, i| row.* = .{ .s = try std.fmt.allocPrint(a, "the value {d}", .{i}) };
    // Ungrouped totals require an eighth as many entries as rows; grouped counts allow a sixth.
    for ([_]struct { times: usize, group: bool, want: bool }{
        .{ .times = 7, .group = false, .want = false },
        .{ .times = 8, .group = false, .want = true },
        .{ .times = 5, .group = true, .want = false },
        .{ .times = 6, .group = true, .want = true },
    }) |case| {
        const from = try made(a, &tmp, "x", &.{ &rows, &rows, &rows }, case.times);
        const forms: []const []const u8 = if (case.group)
            &.{"s, count(*) FROM {f} GROUP BY s"}
        else
            &.{ "max(s) FROM {f}", "count(*), min(s) FROM {f} WHERE s > 'the value 3'" };
        for (forms) |rest| {
            const sql = try std.mem.concat(a, u8, &.{ "SELECT ", try std.mem.replaceOwned(u8, a, rest, "{f}", from) });
            errdefer std.debug.print("{d} times: {s}\n", .{ case.times, sql });
            _ = marks.take(.dictionary_first);
            try t.expectEqual(case.want, try same(a, sql) > 0);
            try t.expectEqual(case.want, marks.take(.dictionary_first) > 0);
        }
    }
}

test "counts by dictionary: a row group with nothing but known values needs only its dictionary" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // Enough values that some aren't found in the first place where their hash fits, and so far apart that the writer
    // makes dictionaries of them.
    const all = try a.alloc(Row, 6000);
    for (all, 0..) |*row, i| {
        const x: i64 = @intCast(i);
        const far = @as(u64, i) *% 0x9e3779b97f4a7c15;
        row.* = .{ .i = @as(i32, @bitCast(@as(u32, @intCast(far >> 32)))), .l = @bitCast(far), .u = far, .d = @as(f64, @floatFromInt(x)) / 3, .s = try std.fmt.allocPrint(a, "{s}{d}", .{ if (i % 2 == 0) "" else "one that is long enough ", i }) };
    }
    const more: []const Row = &.{.{ .i = -1, .l = -1, .u = 5, .d = -1, .s = "another" }};
    const nothing: []const Row = &.{.{}};
    const some = all[1000..3000];
    for ([_]struct { name: []const u8, groups: []const []const Row, known: usize }{
        .{ .name = "same", .groups = &.{ all, all, some, all }, .known = 3 },
        .{ .name = "more", .groups = &.{ some, all, try std.mem.concat(a, Row, &.{ some, more }), some }, .known = 1 },
        // The first NULL comes where all other values are known, and in the last one it is known too.
        .{ .name = "nulls", .groups = &.{ all, all, try std.mem.concat(a, Row, &.{ some, nothing }), some }, .known = 3 },
    }) |file| {
        const from = try made(a, &tmp, file.name, file.groups, 12);
        inline for (@typeInfo(Row).@"struct".field_names) |name| for ([_]struct { []const u8, bool }{
            .{ "SELECT count(DISTINCT {c}) AS n FROM {f}", true },
            .{ "SELECT count(DISTINCT {c}) AS n, max(DISTINCT {c}) AS m FROM {f}", true },
            // Here NULL is a value like others, so it can only be known once one has come.
            .{ "SELECT count(*) AS n FROM (SELECT DISTINCT {c} FROM {f})", false },
            .{ "SELECT DISTINCT {c} FROM {f} ORDER BY {c}", false },
            .{ "SELECT DISTINCT {c} FROM {f}", false },
            .{ "SELECT count(DISTINCT {c}) AS n FROM {f} WHERE {c} IS NOT NULL", false },
        }) |form| {
            const sql = try std.mem.replaceOwned(u8, a, try std.mem.replaceOwned(u8, a, form[0], "{f}", from), "{c}", name);
            errdefer std.debug.print("{s}\n", .{sql});
            _ = try same(a, sql);
            _ = marks.take(.known_by_entry);
            _ = try ask(a, sql, .{ .workers = 1 });
            const known = marks.take(.known_by_entry);
            // A DOUBLE has two zeros that are one value.
            if (form[1]) try t.expectEqual(if (comptime std.mem.eql(u8, name, "d")) 0 else file.known, known);
        };
    }
}

test "counts by dictionary: rows that are all known already, by what several columns can have together" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // Every number with every text, NULL among both, and each pair with two others. Then the same without one pair, whose
    // values come with others.
    var all: std.ArrayList(Row) = .empty;
    for ([_]?i64{ 1 << 40, null, 5 << 50, 3 << 45 }) |l| for ([_]?[]const u8{ "a", "one that is long enough ", null, "", "b" }) |s| {
        for ([_]i64{ 1 << 30, 3 }) |i| try all.append(a, .{ .l = l, .s = s, .i = i });
    };
    const pairs = all.items;
    const other: []const Row = &.{.{ .l = 9 << 41, .s = "a", .i = 3 }};
    const more = try std.mem.concat(a, Row, &.{ pairs, other });
    for ([_]struct { name: []const u8, groups: []const []const Row, known: usize }{
        .{ .name = "same", .groups = &.{ pairs, pairs, pairs[6..], pairs }, .known = 3 },
        // There is a row group with every value, but the first one with all pairs is the third.
        .{ .name = "late", .groups = &.{ pairs[2..], pairs[2..], pairs, pairs[4..], pairs }, .known = 2 },
        // The new value has come with one text only, so whether it has others can't be known without the rows.
        .{ .name = "more", .groups = &.{ pairs, more, more, pairs }, .known = 1 },
    }) |file| {
        const from = try made(a, &tmp, file.name, file.groups, 40);
        for ([_][]const u8{
            "SELECT DISTINCT l, s FROM {f}",
            "SELECT DISTINCT s, l FROM {f} ORDER BY l, s",
            "SELECT s, i, l FROM {f} GROUP BY s, i, l",
            "SELECT count(*) AS n FROM (SELECT DISTINCT s, l FROM {f})",
        }) |form| {
            const sql = try std.mem.replaceOwned(u8, a, form, "{f}", from);
            errdefer std.debug.print("{s}\n", .{sql});
            _ = try same(a, sql);
            _ = marks.take(.known_by_entry);
            _ = try ask(a, sql, .{ .workers = 1 });
            try t.expectEqual(file.known, marks.take(.known_by_entry));
        }
        // These ask for more than which there are, or of other rows.
        for ([_][]const u8{
            "SELECT l, s, count(*) AS n FROM {f} GROUP BY l, s",
            "SELECT DISTINCT l, s FROM {f} WHERE i = 3",
            "SELECT DISTINCT l, d FROM {f}",
            "SELECT DISTINCT l + 1 AS l, s FROM {f}",
        }) |form| {
            const sql = try std.mem.replaceOwned(u8, a, form, "{f}", from);
            errdefer std.debug.print("{s}\n", .{sql});
            _ = try same(a, sql);
            _ = marks.take(.known_by_entry);
            _ = try ask(a, sql, .{ .workers = 1 });
            try t.expectEqual(0, marks.take(.known_by_entry));
        }
    }
}

test "counts by dictionary: that there is no NULL is only true if the rows say so" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const sink = try parquet.ParquetSink.init(t.allocator, &.{.{ .name = "l", .meaning = .int64, .nullable = true }}, null);
    defer sink.deinit();
    const each = 6000;
    sink.options.codec = .UNCOMPRESSED;
    sink.options.cuts.rows = each;
    const to = sink.sink();
    for (0..3) |_| {
        const values = try a.alloc(i64, each);
        for (values, 0..) |*value, i| value.* = ([_]i64{ 1 << 40, 5 << 50, 3 << 45 })[i % 3];
        try to.write(to.ctx, .{ .tile = .{ .len = each, .columns = &.{.{ .data = .{ .int = values } }} } });
    }
    try to.commit(to.ctx);
    const true_one = try a.dupe(u8, sink.committed);
    const false_one = try a.dupe(u8, sink.committed);
    // The rows of the second row group become NULL, and its footer goes on to say that none is.
    const cm = (try metadata.open(a, false_one)).row_groups.items[1].columns.items[0].meta_data.?;
    try t.expectEqual(0, cm.statistics.?.null_count.?);
    const levels = [_]u8{ 0xe0, 0x5d, 1 }; // 6000 rows that have a value
    const at = std.mem.indexOfPos(u8, false_one, @intCast(cm.data_page_offset), &levels).? + levels.len - 1;
    false_one[at] = 0;
    for ([_]struct { name: []const u8, bytes: []const u8, nulls: bool }{
        .{ .name = "true", .bytes = true_one, .nulls = false },
        .{ .name = "false", .bytes = false_one, .nulls = true },
    }) |file| {
        try tmp.dir.writeFile(io, .{ .sub_path = file.name, .data = file.bytes });
        const from = try std.fmt.allocPrint(a, "'{s}/{s}'", .{ try tmp.dir.realPathFileAlloc(io, ".", a), file.name });
        for ([_]struct { []const u8, usize }{
            // Here it is a value like others, so the second row group has to be read. If it matters where NULL begins, that
            // one can't be counted, and then the next one isn't tried.
            .{ "SELECT DISTINCT l FROM {f}", if (file.nulls) 0 else 2 },
            .{ "SELECT DISTINCT l FROM {f} ORDER BY l", if (file.nulls) 1 else 2 },
            .{ "SELECT count(DISTINCT l) AS n FROM {f}", 2 },
        }) |case| {
            const sql = try std.mem.replaceOwned(u8, a, case[0], "{f}", from);
            errdefer std.debug.print("{s}\n", .{sql});
            _ = try same(a, sql);
            const got = try ask(a, sql, .{ .workers = 1 });
            if (std.mem.indexOf(u8, sql, "count(") == null)
                try t.expectEqual(file.nulls, std.mem.indexOf(u8, got.text, "null") != null);
            _ = marks.take(.known_by_entry);
            _ = try ask(a, sql, .{ .workers = 1 });
            try t.expectEqual(case[1], marks.take(.known_by_entry));
        }
    }
}

test "counts by dictionary: a value that no row has isn't one, whether it is known or not" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const sink = try parquet.ParquetSink.init(t.allocator, &.{.{ .name = "l", .meaning = .int64 }}, null);
    defer sink.deinit();
    const each = 6000;
    sink.options.codec = .UNCOMPRESSED;
    sink.options.cuts.rows = each;
    const to = sink.sink();
    // Three long runs of values in each row group. The second row group has one that the first hasn't.
    for ([_][3]i64{ .{ 1 << 40, 5 << 50, 3 << 45 }, .{ 1 << 40, 5 << 50, 7 << 41 } }) |its| {
        const values = try a.alloc(i64, each);
        for (values, 0..) |*value, i| value.* = its[i * 3 / each];
        try to.write(to.ctx, .{ .tile = .{ .len = each, .columns = &.{.{ .data = .{ .int = values } }} } });
    }
    try to.commit(to.ctx);
    const bytes = try a.dupe(u8, sink.committed);
    const meta = try metadata.open(a, bytes);
    const cm = meta.row_groups.items[1].columns.items[0].meta_data.?;
    const first: usize = @intCast(cm.data_page_offset);
    const end = @as(usize, @intCast(cm.dictionary_page_offset.?)) + @as(usize, @intCast(cm.total_compressed_size));
    // The run of the last value becomes one more of the value before it.
    const run = [_]u8{ 0xa0, 0x1f }; // 2000 rows
    const at = std.mem.lastIndexOf(u8, bytes[first..end], &run).? + first + run.len;
    try t.expectEqual(2, bytes[at]);
    bytes[at] = 1;
    try tmp.dir.writeFile(io, .{ .sub_path = "x.parquet", .data = bytes });
    const from = try std.fmt.allocPrint(a, "'{s}/x.parquet'", .{try tmp.dir.realPathFileAlloc(io, ".", a)});
    for ([_]struct { []const u8, []const u8 }{
        .{ "SELECT count(DISTINCT l) AS n FROM {f}", "{\"n\":3}" },
        .{ "SELECT count(*) AS n FROM (SELECT l, count(*) AS n FROM {f} GROUP BY l)", "{\"n\":3}" },
    }) |case| {
        const sql = try std.mem.replaceOwned(u8, a, case[0], "{f}", from);
        try t.expect(try same(a, sql) > 0);
        try t.expectEqualStrings(case[1], (try ask(a, sql, .{ .workers = 1 })).text);
    }
}

test "counts by dictionary: more groups than a worker keeps apart, with any memory limit" {
    // With 128 KiB for a worker, as on some laptops, the shares get them all and nothing is set aside.
    defer hw.test_l2 = null;
    hw.test_l2 = 512 << 10;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // Every other row group has each value once, and so no dictionary. So rows and counts take turns, and some of the
    // groups get both.
    const each = 800;
    var groups: [12][]const Row = undefined;
    for (&groups, 0..) |*group, g| {
        const some = try a.alloc(Row, if (g % 2 == 0) 12 * each else 8 * each);
        for (some, 0..) |*row, i| {
            const x = (if (g % 4 == 3) g - 1 else g) * each + if (g % 2 == 0) i / 1200 * 100 + i % 100 else i;
            // Numbers so far apart that a dictionary is the shortest way to write them.
            row.* = .{ .l = @bitCast(@as(u64, x) *% 0x9e3779b97f4a7c15), .s = try std.fmt.allocPrint(a, "the value {d}", .{x}) };
        }
        group.* = some;
    }
    const from = try made(a, &tmp, "x", &groups, 1);
    for ([_][]const u8{ "l", "s" }) |name| {
        const sql = try std.fmt.allocPrint(a, "SELECT sum(n) AS n, count(*) AS m, min(k) AS a, max(n) AS b FROM (SELECT {s} AS k, count(*) AS n FROM {s} WHERE {s} IS NOT NULL GROUP BY {s})", .{ name, from, name, name });
        const right = (try ask(a, sql, .{ .scan_all = true })).text;
        var lent: u64 = 0;
        var aside: u64 = 0;
        for ([_]usize{ 1, 4 }) |workers| {
            var fitted = false;
            var memory: usize = 1 << 20;
            while (memory < 64 << 20) : (memory += memory / 2) {
                errdefer std.debug.print("{s}, {d} workers, {d} bytes\n", .{ name, workers, memory });
                const got = try ask(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true });
                const fits = std.mem.eql(u8, right, got.text);
                if (!fits) try t.expect(got.text[0] != '{' and !fitted);
                fitted = fits;
                if (got.counted == 0) continue;
                lent += shapes.rowsBy(.group_hands_over);
                aside += shapes.rowsBy(.group_sets_aside);
            }
            try t.expect(fitted);
        }
        errdefer std.debug.print("{s}: {d} lent, {d} aside\n", .{ name, lent, aside });
        try t.expect(lent > 0 and aside > 0);
    }
}

test "counts by dictionary: with a small limit, unless the groups are so large that it is quicker to read twice" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // The same ten values in the first row groups, each as often as the others, so which of them are wanted is decided by
    // where they began. Then others in each row group, none as often as those.
    const some = try a.alloc(Row, 3000);
    for (some, 0..) |*row, i| row.* = .{ .l = @intCast((i * 7) % 10), .s = ([_][]const u8{ "a", "b", "c", "d", "e", "f", "g", "h", "i", "j" })[(i * 7) % 10] };
    var groups: [14][]const Row = undefined;
    for (&groups, 0..) |*group, g| {
        if (g < 4) {
            group.* = some;
            continue;
        }
        const others = try a.alloc(Row, 2400);
        for (others, 0..) |*row, i| {
            const x = g * 2400 + i;
            row.* = .{ .l = @bitCast(@as(u64, x) *% 0x9e3779b97f4a7c15), .s = try std.fmt.allocPrint(a, "the value {d:0>600}", .{x}) };
        }
        group.* = others;
    }
    const files = [_]struct { from: []const u8, few: bool }{
        .{ .from = try made(a, &tmp, "few", groups[0..4], 12), .few = true },
        .{ .from = try made(a, &tmp, "many", &groups, 12), .few = false },
    };
    for (files) |file| for ([_][]const u8{ "l", "s" }) |name| for ([_][]const u8{ "", "WHERE {c} IS NOT NULL", "WHERE {c} <> {x}" }) |where| for ([_][]const u8{ "LIMIT 3", "LIMIT 4 OFFSET 5" }) |limit| {
        var filter = try std.mem.replaceOwned(u8, a, where, "{c}", name);
        filter = try std.mem.replaceOwned(u8, a, filter, "{x}", if (name[0] == 'l') "4" else "'e'");
        const sql = try std.fmt.allocPrint(a, "SELECT {s}, count(*) AS n FROM {s} {s} GROUP BY {s} ORDER BY n DESC {s}", .{ name, file.from, filter, name, limit });
        const right = (try ask(a, sql, .{ .scan_all = true })).text;
        for ([_]usize{ 1, 8 }) |workers| {
            errdefer std.debug.print("{d} workers: {s}\n", .{ workers, sql });
            // Not enough for a worker to keep all to itself. All numbers fit, and not all texts.
            const memory: usize = if (name[0] == 'l') 6 << 20 else 8 << 20;
            const got = try ask(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true });
            try t.expectEqualStrings(right, got.text);
            // Other ways read twice and count no dictionaries. One is only taken once the groups of this one were too many,
            // and too large beside their rows.
            const all = file.few or name[0] == 'l';
            try t.expectEqual(all, got.counted > 0);
            if (all) try t.expectEqual(0, shapes.rowsBy(.cells_written) + shapes.rowsBy(.cells_by_code));
        }
    };
}

test "counts by dictionary: groups that a worker's cache has no room for go to the shares at once" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // Most values are in several row groups, and each is there as often as many others. So where it began decides which
    // are wanted. The third row group is one of a few values, whose groups fit into the cache, and the fifth has no
    // dictionary with few enough entries, so its rows come.
    var groups: [7][]const Row = undefined;
    for (&groups, 0..) |*group, g| {
        const some = try a.alloc(Row, switch (g) {
            2 => 12 * 90,
            4 => 1700,
            else => 12 * 1500,
        });
        const different: usize = if (g == 2) 90 else if (g == 4) 1700 else 1500;
        for (some, 0..) |*row, i| {
            const x = g * 400 + i * 7 % different;
            row.* = .{ .l = @bitCast(@as(u64, x) *% 0x9e3779b97f4a7c15), .s = try std.fmt.allocPrint(a, "the value {d}", .{x}) };
        }
        group.* = some;
    }
    const from = try made(a, &tmp, "x", &groups, 1);
    defer hw.test_l2 = null;
    for ([_][]const u8{ "l", "s" }) |name| for ([_][]const u8{
        "SELECT {c}, count(*) AS n FROM {f} GROUP BY {c}",
        "SELECT {c}, count(*) AS n FROM {f} GROUP BY {c} ORDER BY n DESC LIMIT 700",
        "SELECT {c}, count(*) AS n FROM {f} WHERE {c} IS NOT NULL GROUP BY {c} ORDER BY n DESC LIMIT 5 OFFSET 2000",
    }) |query_text| {
        var sql = try std.mem.replaceOwned(u8, a, query_text, "{c}", name);
        sql = try std.mem.replaceOwned(u8, a, sql, "{f}", from);
        const right = (try ask(a, sql, .{ .scan_all = true })).text;
        for ([_]bool{ false, true }) |small| for ([_]usize{ 1, 3, 8 }) |workers| for ([_]?usize{ null, 2 << 20 }) |memory| {
            errdefer std.debug.print("{d} workers, {?d} bytes, small: {}: {s}\n", .{ workers, memory, small, sql });
            hw.test_l2 = if (small) 16 << 10 else 512 << 10;
            const got = try ask(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true });
            try t.expectEqualStrings(right, got.text);
            if (memory == null) try t.expect(got.counted > 0);
            // One worker has all groups anyway, and nobody looks for theirs again. And where all that the dictionaries can
            // bring isn't little beside the memory, a worker sees first how many it gets.
            if (shapes.rowsBy(.group_hands_over) > 0) continue;
            const for_all = small and workers > 1 and memory == null;
            try t.expectEqual(for_all, shapes.rowsBy(.group_shared_by_key) > 0);
        };
    };
}

/// A reader of files that says something else of what it has counted.
const Forging = struct {
    how: enum { nothing, no_filter, another, no_places, not_asked },
    inner: c.Reader = undefined,
    vtable: c.Reader.VTable = undefined,

    fn open(ctx: ?*anyopaque, lease: c.Lease, source: c.Source, plan: c.ReadPlan, workers: usize, cuts: []const c.Cut, evaluator: c.Evaluator, lent: c.Lent) !c.Reader {
        const r = of(ctx.?);
        r.inner = try read.open(null, lease, source, plan, workers, cuts, evaluator, lent);
        r.vtable = .{ .segment = segment, .nextTile = nextTile, .close = close, .deinit = deinit };
        return .{ .ctx = r, .vtable = &r.vtable };
    }
    fn of(ctx: *anyopaque) *Forging {
        return @ptrCast(@alignCast(ctx));
    }
    fn segment(ctx: *anyopaque, worker: usize, n: usize) !bool {
        return of(ctx).inner.segment(worker, n);
    }
    fn nextTile(ctx: *anyopaque, worker: usize, feedback: c.Feedback) !?c.Next {
        const r = of(ctx);
        var next = try r.inner.nextTile(worker, feedback) orelse return null;
        if (r.how == .not_asked) return .{ .counted = .{ .rows = 0, .columns = &.{} } };
        if (next == .counted) switch (r.how) {
            .nothing, .not_asked => {},
            .no_filter => next.counted.passed_filter = null,
            .another => next.counted.passed_filter = .of(99),
            .no_places => {
                const own = struct {
                    var column: [1]c.Counted.Counts = undefined;
                };
                own.column[0] = next.counted.columns[0];
                own.column[0].first = &.{};
                next.counted.columns = &own.column;
            },
        };
        return next;
    }
    fn close(ctx: *anyopaque) void {
        of(ctx).inner.close();
    }
    fn deinit(ctx: *anyopaque) void {
        of(ctx).inner.deinit();
    }
};

test "counts by dictionary: what a reader has counted without being asked, or after another filter, is refused" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const from = "'" ++ fixtures ++ "group_order.parquet'";
    const plain = "SELECT i, count(*) AS n FROM " ++ from ++ " GROUP BY i";
    const filtered = "SELECT i, count(*) AS n FROM " ++ from ++ " WHERE i <> 200 GROUP BY i";
    for ([_]struct { @FieldType(Forging, "how"), []const u8, bool }{
        .{ .nothing, plain, true },
        .{ .nothing, filtered, true },
        .{ .no_filter, plain, true },
        .{ .no_filter, filtered, false },
        .{ .another, plain, false },
        .{ .another, filtered, false },
        .{ .no_places, plain, false },
        .{ .no_places, filtered, false },
        .{ .not_asked, "SELECT i, k FROM " ++ from, false },
        .{ .not_asked, "SELECT i, sum(i) AS n FROM " ++ from ++ " GROUP BY i", false },
    }) |case| {
        errdefer std.debug.print("{t}: {s}\n", .{ case[0], case[1] });
        var forging: Forging = .{ .how = case[0] };
        var q: query.Query = undefined;
        try q.init(t.allocator, case[1], .{}, null, null);
        defer q.deinit();
        var out: std.Io.Writer.Allocating = .init(a);
        var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
        var state: c.Run = .{ .plan = &q.plan };
        const host: drive.Host = .{
            .allocator = t.allocator,
            .held = q.keeps(),
            .open = Forging.open,
            .transport = &forging,
            .start = work.start,
        };
        const ran = drive.run(host, &state, sink.sink());
        if (case[2]) _ = try ran else try t.expectError(error.UnexpectedCounts, ran);
    }
}

test "counts by dictionary: a row group ends once all that it can have has come, also from another one" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // So close together that each number gets a bit, and so many rows that the dictionary is asked again on the way.
    const all = try a.alloc(Row, 3000);
    for (all, 0..) |*row, i| row.* = .{ .l = @as(i64, @intCast(i)) - 1000, .i = @intCast(i % 7) };
    const with_null = try std.mem.concat(a, Row, &.{ all, &.{.{}} });
    const from = try made(a, &tmp, "close", &.{ all, with_null, all }, 50);
    // The same, but the footers say that there is nothing above 1000.
    const path = try std.fmt.allocPrint(a, "{s}/close", .{try tmp.dir.realPathFileAlloc(io, ".", a)});
    const bytes = try tmp.dir.readFileAlloc(io, "close", a, .unlimited);
    const footer = bytes.len - 8 - std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little);
    const top, const false_top = .{ std.mem.toBytes(@as(i64, 1999)), std.mem.toBytes(@as(i64, 1000)) };
    var at = footer;
    var said: usize = 0;
    while (std.mem.indexOfPos(u8, bytes, at, &top)) |found| : (at = found + 8) {
        @memcpy(bytes[found..][0..8], &false_top);
        said += 1;
    }
    try t.expect(said >= 3);
    try tmp.dir.writeFile(io, .{ .sub_path = "false", .data = bytes });
    const false_one = try std.fmt.allocPrint(a, "'{s}/false'", .{std.fs.path.dirname(path).?});
    for ([_][]const u8{ from, false_one }) |file| for ([_]struct { []const u8, ?u64 }{
        .{ "SELECT count(DISTINCT l) AS n FROM {f}", 3 },
        // NULL is a value like others here. Once it has come, the rest of its row group can go too.
        .{ "SELECT count(*) AS n FROM (SELECT DISTINCT l FROM {f})", 3 },
        .{ "SELECT DISTINCT l FROM {f} ORDER BY l", null },
        .{ "SELECT count(DISTINCT l) AS n FROM {f} WHERE l > 5", null },
        .{ "SELECT count(DISTINCT l) AS n FROM {f} WHERE i = 3", null },
    }) |case| {
        const sql = try std.mem.replaceOwned(u8, a, case[0], "{f}", file);
        errdefer std.debug.print("{s}\n", .{sql});
        const want = try ask(a, sql, .{ .scan_all = true });
        try t.expectEqual(0, shapes.rowsBy(.group_by_number));
        for ([_]usize{ 1, 3, 8 }) |workers| {
            _ = marks.take(.known_by_entry);
            const got = try ask(a, sql, .{ .workers = workers, .all_workers = true });
            try t.expectEqualStrings(want.text, got.text);
            try t.expect(shapes.rowsBy(.group_by_number) > 0);
            const known = marks.take(.known_by_entry);
            if (workers == 1) if (case[1]) |n| try t.expectEqual(n, known);
        }
        // With so little there are no bits.
        const small = try ask(a, sql, .{ .workers = 2, .all_workers = true, .memory = 1 << 20 });
        if (!std.mem.eql(u8, small.text, "OutOfMemory")) try t.expectEqualStrings(want.text, small.text);
    };
}

test "counts by dictionary: single-key groups through offer, bailout, split pieces, and fallback" {
    const thrift = @import("../core/thrift.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const main_rows: []const Row = &.{
        .{ .i = 0, .l = 1, .d = -0.0, .s = "a" },
        .{ .i = 0, .l = 1, .d = 0.0, .s = "a" },
        .{ .i = 0, .l = null, .d = null, .s = null },
        .{ .i = 0, .l = null, .d = 1.0, .s = null },
        .{ .i = 0, .l = 2, .d = 2.0, .s = "b" },
        .{ .i = 0, .l = 2, .d = 3.0, .s = "b" },
        .{ .i = 1, .l = 3, .d = 4.0, .s = "c" },
        .{ .i = 1, .l = 3, .d = 5.0, .s = "c" },
        .{ .i = 0, .l = 4, .d = 1.0, .s = "d" },
        .{ .i = 0, .l = 4, .d = 2.0, .s = "d" },
        .{ .i = 0, .l = 5, .d = 3.0, .s = "e" },
        .{ .i = 0, .l = 5, .d = 4.0, .s = "e" },
    };
    const main_f = try made(a, &tmp, "main", &.{main_rows}, 2000);
    const sparse_rows = try a.alloc(Row, 2000);
    for (sparse_rows, 0..) |*row, i| row.* = .{ .i = @intCast(i), .l = @intCast(i % 500) };
    const sparse_f = try made(a, &tmp, "sparse", &.{sparse_rows}, 20);
    const split_f = try made(a, &tmp, "split", &.{main_rows[0..8]}, 12_500);
    // Strip encoding_stats from mixed_text_join.parquet (20,000 dict rows then 8,192 PLAIN rows).
    const raw = try std.Io.Dir.cwd().readFileAlloc(io, fixtures ++ "mixed_text_join.parquet", a, .limited(4 << 20));
    const meta = try metadata.open(a, raw);
    for (meta.row_groups.items) |rg| for (rg.columns.items) |*col| {
        col.meta_data.?.encoding_stats = null;
    };
    var fw: thrift.Writer = .init(a);
    try meta.write(&fw);
    var flen: [4]u8 = undefined;
    std.mem.writeInt(u32, &flen, @intCast(fw.bytes().len), .little);
    const fstart = raw.len - 8 - std.mem.readInt(u32, raw[raw.len - 8 ..][0..4], .little);
    try tmp.dir.writeFile(io, .{ .sub_path = "mixed", .data = try std.mem.concat(a, u8, &.{ raw[0..fstart], fw.bytes(), &flen, "PAR1" }) });
    const mixed_f = try std.fmt.allocPrint(a, "'{s}/mixed'", .{try tmp.dir.realPathFileAlloc(io, ".", a)});
    const usual = split.tested;
    defer split.tested = usual;
    split.tested = 1 << 10;
    for ([_]struct { file: []const u8, sql: []const u8, counted: bool, divided: bool = false }{
        .{ .file = main_f, .sql = "SELECT l, count(*) AS n FROM {f} GROUP BY l ORDER BY n DESC LIMIT 4", .counted = true },
        .{ .file = main_f, .sql = "SELECT l, count(*) AS n FROM {f} WHERE i = 0 GROUP BY l ORDER BY n DESC LIMIT 4", .counted = true },
        .{ .file = main_f, .sql = "SELECT s, count(*) AS n FROM {f} WHERE i = 0 AND d >= 1.0 GROUP BY s ORDER BY n DESC, s NULLS FIRST", .counted = true },
        .{ .file = main_f, .sql = "SELECT s, count(*) AS n FROM {f} WHERE i = 0 AND s <> 'a' GROUP BY s ORDER BY n DESC, s NULLS FIRST", .counted = true },
        .{ .file = main_f, .sql = "SELECT s, count(*) AS n FROM {f} WHERE i = 0 AND d < 0 GROUP BY s", .counted = false },
        .{ .file = main_f, .sql = "SELECT d, count(*) AS n FROM {f} WHERE i = 0 GROUP BY d ORDER BY n DESC, d", .counted = false },
        .{ .file = main_f, .sql = "SELECT count(*) AS n FROM {f} WHERE i <> 0", .counted = false },
        .{ .file = sparse_f, .sql = "SELECT l, count(*) AS n FROM {f} WHERE i < 5 GROUP BY l ORDER BY n DESC, l LIMIT 10", .counted = false },
        .{ .file = split_f, .sql = "SELECT l, count(*) AS n FROM {f} WHERE i = 0 GROUP BY l ORDER BY n DESC LIMIT 4", .counted = true, .divided = true },
        .{ .file = mixed_f, .sql = "SELECT k, count(*) AS n FROM {f} GROUP BY k ORDER BY n DESC, k LIMIT 5", .counted = false },
        .{ .file = mixed_f, .sql = "SELECT k, count(*) AS n FROM {f} WHERE v % 2 = 0 GROUP BY k ORDER BY n DESC, k LIMIT 5", .counted = true },
    }) |case| {
        const sql = try std.mem.replaceOwned(u8, a, case.sql, "{f}", case.file);
        errdefer std.debug.print("{s}\n", .{sql});
        _ = marks.take(.divided);
        _ = marks.take(.counted_by_entry);
        if (case.divided) {
            const want = (try ask(a, sql, .{ .scan_all = true })).text;
            const got = try ask(a, sql, .{ .workers = 8, .all_workers = true });
            try t.expectEqualStrings(want, got.text);
            try t.expect(marks.take(.divided) > 0);
        } else try t.expectEqual(case.counted, try same(a, sql) > 0);
        try t.expectEqual(case.counted, marks.take(.counted_by_entry) > 0);
    }
}

test "counts by dictionary: how many rows pass is counted only by runs, whatever the footer says" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // `i` has runs, `l` has the same values in no order, and `u` has runs of NULL too.
    const rows = try a.alloc(Row, 24_000);
    for (rows, 0..) |*row, n| {
        const run = n / 1000 % 8;
        const any = std.hash.int(@as(u32, @intCast(n))) % 8;
        row.* = .{ .i = @intCast(run), .l = any, .u = if (run == 5) null else run };
    }
    const good = try made(a, &tmp, "good", &.{ rows, rows[0..12_000], rows }, 1);
    const bytes = try tmp.dir.readFileAlloc(io, "good", a, .unlimited);
    const from = try std.fmt.allocPrint(a, "'{s}/x'", .{try tmp.dir.realPathFileAlloc(io, ".", a)});
    const Says = union(enum) { truth, size: i64, nulls: ?i64, writer: []const u8 };
    for ([_]Says{
        .truth,          .{ .size = 0 },     .{ .size = 1 },       .{ .size = std.math.maxInt(i64) },
        .{ .nulls = 0 }, .{ .nulls = null }, .{ .nulls = 24_000 }, .{ .writer = "somebody version 1" },
    }) |says| {
        var meta = try metadata.open(a, bytes);
        switch (says) {
            .truth => {},
            .writer => |name| meta.created_by = name,
            .size, .nulls => for (meta.row_groups.items) |rg| for (rg.columns.items[0..3]) |*col| {
                const cm = &col.meta_data.?;
                if (says == .size) cm.total_uncompressed_size = says.size else cm.statistics.?.null_count = says.nulls;
            },
        }
        try tmp.dir.writeFile(io, .{ .sub_path = "x", .data = try footer_tools.refooted(a, bytes, "", &meta) });
        for ([_]struct { []const u8, bool }{
            .{ "SELECT count(*) AS n FROM {f} WHERE i <> 3", true },
            .{ "SELECT count(*) AS n FROM {f} WHERE i IN (1, 6)", true },
            .{ "SELECT count(*) AS n FROM {f} WHERE l <> 3", false },
            .{ "SELECT count(*) AS n FROM {f} WHERE u <> 3", false },
            .{ "SELECT count(*) AS n FROM {f} WHERE coalesce(u, 3) = 3", false },
        }) |case| {
            errdefer std.debug.print("{any}: {s}\n", .{ says, case[0] });
            const want = try ask(a, try std.mem.replaceOwned(u8, a, case[0], "{f}", good), .{ .scan_all = true });
            const sql = try std.mem.replaceOwned(u8, a, case[0], "{f}", from);
            _ = marks.take(.counted_by_entry);
            for ([_]usize{ 1, 3, 8 }) |workers|
                try t.expectEqualStrings(want.text, (try ask(a, sql, .{ .workers = workers, .all_workers = true })).text);
            const counted = marks.take(.counted_by_entry) > 0;
            if (says == .truth) try t.expectEqual(case[1], counted);
        }
    }
}
