//! ORDER BY ... LIMIT with columns of a joined table that nobody needs before the last rows are known: that table is read
//! once more for those. Nobody may notice, whether it has each key once or not.
const std = @import("std");
const c = @import("contract.zig");
const choose = @import("choose.zig");
const parquet = @import("output/parquet.zig");
const query = @import("query.zig");
const t = std.testing;

const Tmp = @TypeOf(@import("../test_scratch.zig").tmpDir(.{}));

const whole: c.Meaning = .{ .int = .{} };
const people = 20_000;

/// `sold` finds many people more than once, most never, and has rows without any. Each person is there once in `people`.
/// In `same` one of them is there twice, in different row groups, and in `other` too, but with another name. Every ninth
/// has neither name nor place, one place has no name, and one is missing.
const Files = struct {
    arena: std.heap.ArenaAllocator,
    tmp: Tmp,

    const names = [_][]const u8{ "sold", "people", "same", "other", "places", "wide" };

    fn init(f: *Files) !void {
        f.arena = .init(t.allocator);
        errdefer f.arena.deinit();
        f.tmp = @import("../test_scratch.zig").tmpDir(.{});
        errdefer f.tmp.cleanup();
        const a = f.arena.allocator();
        var prng: std.Random.DefaultPrng = .init(5);
        const r = prng.random();

        const rows = people + 10_000;
        const ids = try a.alloc(?i64, rows);
        const ns = try a.alloc(?i64, rows);
        const vs = try a.alloc(?i64, rows);
        for (ids, ns, vs, 0..) |*id, *n, *v, i| {
            // Some thousand people, and few sums, so that many of them are equal.
            id.* = if (r.uintLessThan(u8, 30) == 0) null else r.uintLessThan(u16, 4000) * @as(i64, 6) - 60;
            n.* = @intCast(i);
            v.* = r.intRangeLessThan(i64, 0, 4);
        }
        try f.write("sold", &.{ "id", "n", "v" }, &.{ whole, whole, whole }, .{ ids, ns, vs }, 7000);

        for ([_][]const u8{ "people", "same", "other" }) |file| {
            const twice = !std.mem.eql(u8, file, "people");
            const n: usize = people + @as(usize, 1) + @intFromBool(twice);
            const keys = try a.alloc(?i64, n);
            const texts = try a.alloc(?c.Text, n);
            const places = try a.alloc(?i64, n);
            const owed = try a.alloc(?i64, n);
            for (keys, texts, places, owed, 0..) |*key, *text, *place, *owes, i| {
                const k: usize = if (i < people) i * 7 % people else 6;
                key.* = if (i == people) null else @intCast(k);
                const other = i > people and std.mem.eql(u8, file, "other");
                text.* = if (k % 9 == 0) null else try std.fmt.allocPrint(a, "{s} number {d}", .{ if (other) "nobody" else "somebody", k });
                place.* = if (k % 9 == 0) null else @intCast(k % 7);
                owes.* = @intCast(k * 11 % 1000);
            }
            try f.write(file, &.{ "k", "name", "place", "owes" }, &.{ whole, .text, whole, whole }, .{ keys, texts, places, owed }, 6000);
        }
        try f.write("places", &.{ "k", "name" }, &.{ whole, .text }, .{
            &[_]?i64{ 0, 1, 2, 3, 4, 5 },
            &[_]?c.Text{ "here", "there", null, "nowhere", "here", "everywhere" },
        }, 100);
        try f.write("wide", &.{ "a", "b", "name" }, &.{ whole, .text, .text }, wide: {
            const as = try a.alloc(?i64, people);
            const bs = try a.alloc(?c.Text, people);
            const cs = try a.alloc(?c.Text, people);
            for (as, bs, cs, 0..) |*x, *y, *z, i| {
                x.* = @intCast(i / 2);
                y.* = if (i % 2 == 0) "even" else "odd";
                z.* = try std.fmt.allocPrint(a, "somebody number {d}", .{i});
            }
            break :wide .{ as, bs, cs };
        }, 6000);
    }

    fn deinit(f: *Files) void {
        f.tmp.cleanup();
        f.arena.deinit();
    }

    fn write(f: *Files, name: []const u8, fields_: []const []const u8, meanings: []const c.Meaning, columns: anytype, group: usize) !void {
        const a = f.arena.allocator();
        const fields = try a.alloc(c.Field, fields_.len);
        for (fields, fields_, meanings) |*field, its, meaning| field.* = .{ .name = its, .meaning = meaning, .nullable = true };
        const out = try parquet.ParquetSink.init(a, fields, null);
        defer out.deinit();
        out.options.cuts.rows = group;
        const sink = out.sink();
        const rows = columns[0].len;
        var from: usize = 0;
        while (from < rows) : (from += group) {
            const n = @min(group, rows - from);
            var tile: [columns.len]c.Column = undefined;
            inline for (columns, &tile) |values, *column| {
                const T = @typeInfo(std.meta.Elem(@TypeOf(values))).optional.child;
                const own = try a.alloc(T, n);
                const valid = try a.alloc(u64, (n + 63) / 64);
                @memset(valid, 0);
                for (own, values[from..][0..n], 0..) |*x, value, i| {
                    x.* = value orelse if (T == c.Text) "" else 0;
                    if (value != null) valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                }
                column.* = .{ .valid = valid, .data = switch (T) {
                    i64 => .{ .int = own },
                    c.Text => .{ .bytes = own },
                    else => comptime unreachable,
                } };
            }
            try sink.write(sink.ctx, .{ .tile = .{ .len = n, .columns = &tile } });
        }
        try sink.commit(sink.ctx);
        try f.tmp.dir.writeFile(t.io, .{ .sub_path = try std.fmt.allocPrint(a, "{s}.parquet", .{name}), .data = out.committed });
    }

    /// Each `{name}` in the query is a file.
    fn sql(f: *Files, form: []const u8) ![]const u8 {
        const a = f.arena.allocator();
        var out = form;
        for (names) |name| {
            const path = try std.fmt.allocPrint(a, "'{s}'", .{try std.fs.path.join(a, &.{ f.tmp.path, try std.fmt.allocPrint(a, "{s}.parquet", .{name}) })});
            out = try std.mem.replaceOwned(u8, a, out, try std.fmt.allocPrint(a, "{{{s}}}", .{name}), path);
        }
        return out;
    }
};

const Ran = struct {
    said: []const u8,
    /// How many tables the quicker form reads twice. Null if there is none.
    twice: ?usize,
    /// Whether the quicker form gave the answer.
    quick: bool,
};

fn run(a: std.mem.Allocator, sql: []const u8, workers: usize, memory: ?usize, usual: bool) !Ran {
    const settings: choose.Settings = .{ .workers = workers, .memory = memory, .all_workers = true };
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, settings, null, null);
    defer q.deinit();
    const has_both = q.bound.quicker != null;
    const twice = if (has_both) readsOf(q.plan.attempts[0]) - readsOf(q.plan.attempts[1]) else null;
    if (usual) {
        q.bound.quicker = null;
        q.plan = try choose.choose(q.arena.allocator(), &q.bound, &q.programs, settings);
    }
    var out: std.Io.Writer.Allocating = .init(a);
    var lines = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    const attempt = try q.run(t.allocator, lines.sink());
    return .{ .said = out.written(), .twice = twice, .quick = has_both and !usual and attempt % 2 == 0 };
}

fn readsOf(attempt: c.Attempt) usize {
    var n: usize = 0;
    for (attempt.steps) |step| n += @intFromBool(step.op == .read);
    return n;
}

const Case = struct {
    sql: []const u8,
    /// So many tables are read twice. Null if there is only the usual form.
    twice: ?usize = null,
    /// A table has a key twice, so it is the usual form after all.
    falls: bool = false,
    /// Run it with little memory too.
    limits: bool = false,
};

const by_person = " FROM {sold} s JOIN {people} p ON s.id = p.k GROUP BY p.k, p.name ";
const cases = [_]Case{
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC LIMIT 10", .twice = 1, .limits = true },
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC LIMIT 7 OFFSET 9", .twice = 1 },
    .{ .sql = "SELECT p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC, p.k LIMIT 10", .twice = 1 },
    .{ .sql = "SELECT p.name, count(*) AS n" ++ by_person ++ "HAVING sum(s.v) > 20 ORDER BY n DESC, p.k DESC LIMIT 1000", .twice = 1 },
    // What the row was asked with leads to the table too.
    .{ .sql = "SELECT s.id, p.name, sum(s.v) AS total FROM {sold} s JOIN {people} p ON s.id = p.k GROUP BY s.id, p.name ORDER BY total DESC LIMIT 10", .twice = 1 },
    // The other columns come with the name. The one that leads to the next table needn't be in the answer.
    .{ .sql = "SELECT p.k, p.name, p.owes, sum(s.v) AS total, p.place FROM {sold} s JOIN {people} p ON s.id = p.k GROUP BY p.k, p.name, p.owes, p.place ORDER BY total DESC LIMIT 10", .twice = 1 },
    .{ .sql = "SELECT p.k, p.name, w.name AS place, sum(s.v) AS total FROM {sold} s JOIN {people} p ON s.id = p.k JOIN {places} w ON p.place = w.k GROUP BY p.k, p.name, w.name ORDER BY total DESC LIMIT 10", .twice = 2, .limits = true },
    // Rows that find nobody are a group of their own, with NULL for all of the person's columns.
    .{ .sql = "SELECT p.k, p.name, p.owes, count(*) AS n FROM {sold} s LEFT JOIN {people} p ON s.id = p.k GROUP BY p.k, p.name, p.owes ORDER BY n DESC LIMIT 10", .twice = 1 },
    .{ .sql = "SELECT s.id, p.name, count(*) AS n FROM {sold} s LEFT JOIN {people} p ON s.id = p.k GROUP BY s.id, p.name ORDER BY n DESC, s.id LIMIT 40", .twice = 1 },
    .{ .sql = "SELECT p.k, p.name, w.name AS place, count(*) AS n FROM {sold} s LEFT JOIN {people} p ON s.id = p.k LEFT JOIN {places} w ON p.place = w.k GROUP BY p.k, p.name, w.name ORDER BY n DESC LIMIT 30", .twice = 2 },
    // The second table is asked by a text of the first, which is late itself.
    .{ .sql = "SELECT p.k, p.name, w.b, count(*) AS n FROM {sold} s JOIN {people} p ON s.id = p.k JOIN {wide} w ON p.name = w.name GROUP BY p.k, p.name, w.b ORDER BY n DESC LIMIT 10", .twice = 2 },
    // Nobody asks for the key that says whose name it is. So it comes along to the end, past a HAVING too, and into the
    // answer it doesn't come.
    .{ .sql = "SELECT p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC LIMIT 10", .twice = 1, .limits = true },
    .{ .sql = "SELECT count(*) AS n, p.name" ++ by_person ++ "HAVING sum(s.v) > 20 ORDER BY n DESC LIMIT 20", .twice = 1 },
    .{ .sql = "SELECT * FROM (SELECT p.name, max(s.v) - min(s.v) AS apart" ++ by_person ++ ") x WHERE apart > 1 ORDER BY apart LIMIT 25", .twice = 1 },
    .{ .sql = "SELECT p.name, count(*) AS n FROM {sold} s LEFT JOIN {people} p ON s.id = p.k GROUP BY p.k, p.name ORDER BY n DESC LIMIT 10", .twice = 1 },
    .{ .sql = "SELECT p.name, w.name AS place, sum(s.v) AS total FROM {sold} s JOIN {people} p ON s.id = p.k JOIN {places} w ON p.place = w.k GROUP BY p.k, p.name, w.name ORDER BY total DESC LIMIT 10", .twice = 2 },
    .{ .sql = "SELECT w.name, count(*) AS n FROM {sold} s JOIN {wide} w ON s.id = w.a AND w.b = CASE WHEN s.v > 1 THEN 'odd' ELSE 'even' END GROUP BY w.a, w.b, w.name ORDER BY n DESC LIMIT 10", .twice = 1 },
    .{ .sql = "SELECT s.n, p.name FROM {sold} s JOIN {people} p ON s.id = p.k ORDER BY s.n LIMIT 10", .twice = 1 },
    .{ .sql = "SELECT p.name, sum(s.v) AS total FROM {sold} s JOIN {same} p ON s.id = p.k GROUP BY p.k, p.name ORDER BY total DESC LIMIT 10", .twice = 1, .falls = true },
    // Without groups, and with an order by the table's own column.
    .{ .sql = "SELECT s.n, p.k, p.name FROM {sold} s JOIN {people} p ON s.id = p.k ORDER BY s.v DESC, s.n LIMIT 10", .twice = 1 },
    .{ .sql = "SELECT s.n, s.id, p.name, p.owes FROM {sold} s JOIN {people} p ON s.id = p.k ORDER BY p.owes DESC LIMIT 10", .twice = 1 },
    .{ .sql = "SELECT s.n, s.id, p.name FROM {sold} s LEFT JOIN {people} p ON s.id = p.k ORDER BY s.n LIMIT 50", .twice = 1 },
    // In a subquery, whose rows go on.
    .{ .sql = "SELECT x.name, y.n FROM (SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC LIMIT 10) x JOIN {sold} y ON x.k = y.id ORDER BY y.n", .twice = 1 },
    .{ .sql = "WITH best AS (SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC LIMIT 10) SELECT name, total FROM best UNION ALL SELECT name, k FROM best", .twice = 1 },
    // What is worked out of the late column, for the last rows alone.
    .{ .sql = "SELECT upper(x.name) AS name, x.total FROM (SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC LIMIT 10) x WHERE x.name IS NOT NULL", .twice = 1 },
    // A key that others tell apart, but that can fail. So it is worked out for all rows, and the name isn't.
    .{ .sql = "SELECT p.k, p.name, count(*) AS n FROM {sold} s JOIN {people} p ON s.id = p.k GROUP BY p.k, p.name, 1 // (p.k + 1) ORDER BY n DESC LIMIT 10", .twice = 1 },
    // A subquery that stands for a value belongs to both forms.
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total FROM {sold} s JOIN {people} p ON s.id = p.k WHERE s.v < (SELECT max(v) FROM {sold}) GROUP BY p.k, p.name ORDER BY total DESC LIMIT 10", .twice = 1 },
    // Two columns are the key, and one of them is a text. That one has to be there early.
    .{ .sql = "SELECT w.a, w.b, w.name, count(*) AS n FROM {sold} s JOIN {wide} w ON s.id = w.a AND w.b = CASE WHEN s.v > 1 THEN 'odd' ELSE 'even' END GROUP BY w.a, w.b, w.name ORDER BY n DESC LIMIT 10", .twice = 1 },
    // One person is there twice, so the sums are twice as much, or there are two groups.
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total FROM {sold} s JOIN {same} p ON s.id = p.k GROUP BY p.k, p.name ORDER BY total DESC LIMIT 10", .twice = 1, .falls = true, .limits = true },
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total FROM {sold} s JOIN {other} p ON s.id = p.k GROUP BY p.k, p.name ORDER BY p.k LIMIT 10", .twice = 1, .falls = true },
    .{ .sql = "SELECT s.n, p.k, p.name FROM {sold} s JOIN {other} p ON s.id = p.k ORDER BY p.k, s.n LIMIT 40", .twice = 1, .falls = true },

    // The late column can fail where its table is held, and there it is worked out for all rows.
    .{ .sql = "SELECT p.k, p.z, count(*) AS n FROM {sold} s JOIN (SELECT k, CAST(1000 // (k + 1) AS VARCHAR) AS z FROM {people}) p ON s.id = p.k GROUP BY p.k, p.z ORDER BY n DESC LIMIT 10" },
    // The name is needed before: for the order, for the groups, or by a condition on them.
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY p.name DESC, total LIMIT 10" },
    .{ .sql = "SELECT p.name, sum(s.v) AS total FROM {sold} s JOIN {people} p ON s.id = p.k GROUP BY p.name ORDER BY total DESC LIMIT 10" },
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "HAVING p.name LIKE '%7' ORDER BY total DESC LIMIT 10" },
    // All rows are wanted, or many, or none.
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC, p.k" },
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC LIMIT 3000" },
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC LIMIT 0" },
    // A small table is read at once, and so is one with a condition. The large one is no use between it and the rows.
    .{ .sql = "SELECT p.k, w.name AS place, sum(s.v) AS total FROM {sold} s JOIN {people} p ON s.id = p.k JOIN {places} w ON p.place = w.k GROUP BY p.k, w.name ORDER BY total DESC LIMIT 10" },
    .{ .sql = "SELECT w.k, w.name, sum(s.v) AS total FROM {sold} s JOIN {places} w ON s.v = w.k GROUP BY w.k, w.name ORDER BY total DESC LIMIT 2" },
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total FROM {sold} s JOIN {people} p ON s.id = p.k WHERE p.owes < 500 GROUP BY p.k, p.name ORDER BY total DESC LIMIT 10" },
};

test "last rows: the answer is that of the usual form" {
    var files: Files = undefined;
    try files.init();
    defer files.deinit();
    for (cases) |case| {
        errdefer std.debug.print("in {s}\n", .{case.sql});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const sql = try files.sql(case.sql);
        const want = try run(a, sql, 1, null, true);
        try t.expectEqual(case.twice, want.twice);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            errdefer std.debug.print("{d} workers\n", .{workers});
            const got = try run(a, sql, workers, null, false);
            try t.expectEqualStrings(want.said, got.said);
            try t.expectEqual(case.twice != null and !case.falls, got.quick);
        }
    }
}

test "last rows: what fails in the usual form fails in this one" {
    var files: Files = undefined;
    try files.init();
    defer files.deinit();
    // Person 5 is one that nobody has sold to. The held table works it out for them all the same.
    const people_with = "(SELECT k, name, 1 // (k - 5) AS z, CAST(1 // (k - 5) AS VARCHAR) AS text FROM {people})";
    for ([_][]const u8{
        "SELECT p.k, p.name, count(*) AS n FROM {sold} s JOIN {people} p ON s.id = p.k GROUP BY p.k, p.name, 1 // (p.k - p.k) ORDER BY n DESC LIMIT 10",
        "SELECT p.k, p.name, count(*) AS n FROM {sold} s JOIN " ++ people_with ++ " p ON s.id = p.k GROUP BY p.k, p.name, p.z ORDER BY n DESC LIMIT 10",
        "SELECT p.k, p.text, count(*) AS n FROM {sold} s JOIN " ++ people_with ++ " p ON s.id = p.k GROUP BY p.k, p.text ORDER BY n DESC LIMIT 10",
        "SELECT p.k, p.name, p.z, count(*) AS n FROM {sold} s JOIN " ++ people_with ++ " p ON s.id = p.k GROUP BY p.k, p.name, p.z ORDER BY n DESC LIMIT 10",
        "SELECT s.n, p.k, p.name, p.text FROM {sold} s JOIN " ++ people_with ++ " p ON s.id = p.k ORDER BY s.n LIMIT 10",
        "SELECT s.n, p.k, p.name, p.z FROM {sold} s LEFT JOIN " ++ people_with ++ " p ON s.id = p.k ORDER BY s.n LIMIT 10",
    }) |form| {
        errdefer std.debug.print("in {s}\n", .{form});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const sql = try files.sql(form);
        for ([_]bool{ true, false }) |usual| for ([_]usize{ 1, 3 }) |workers| {
            errdefer std.debug.print("{d} workers, the usual form: {}\n", .{ workers, usual });
            try t.expectError(error.DivisionByZero, run(arena.allocator(), sql, workers, null, usual));
        };
    }
}

test "last rows: whatever the memory, the answer is the same, and there is one wherever the usual form has one" {
    var files: Files = undefined;
    try files.init();
    defer files.deinit();
    for (cases) |case| if (case.limits) {
        errdefer std.debug.print("in {s}\n", .{case.sql});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const sql = try files.sql(case.sql);
        const want = try run(a, sql, 1, null, true);
        var answered = false;
        for ([_]usize{ 1, 2, 3, 4, 6, 8, 12, 16, 32 }) |megabytes| for ([_]usize{ 1, 3 }) |workers| {
            errdefer std.debug.print("{d} MiB, {d} workers\n", .{ megabytes, workers });
            const usual = run(a, sql, workers, megabytes << 20, true);
            const got = run(a, sql, workers, megabytes << 20, false) catch |err| {
                try t.expect(err == error.ExceededMemoryBudget or err == error.OutOfMemory);
                try t.expect(!answered and std.meta.isError(usual));
                continue;
            };
            answered = true;
            try t.expectEqualStrings(want.said, got.said);
            if (usual) |one| try t.expectEqualStrings(want.said, one.said) else |_| {}
        };
        try t.expect(answered);
    };
}
