//! GROUP BY with keys that follow from others: only those others are hashed and compared. Nobody may notice, whether
//! a joined table has each key once or not.
const std = @import("std");
const c = @import("contract.zig");
const parquet = @import("output/parquet.zig");
const query = @import("query.zig");
const shapes = @import("shapes.zig");
const t = std.testing;

const Tmp = @TypeOf(@import("../test_scratch.zig").tmpDir(.{}));

const whole: c.Meaning = .{ .int = .{} };
const people = 700;

/// `rows` finds many people more than once, some never, and has rows without any. Each person is there once in `people`,
/// and in `twice` too but for one: that one is in the first row group and with another name in the last. Some have no
/// name and no place, and one has no key. Two have zeros of both signs in `d`.
pub const Files = struct {
    arena: std.heap.ArenaAllocator,
    tmp: Tmp,

    /// Without any file yet.
    pub fn empty() Files {
        return .{ .arena = .init(t.allocator), .tmp = @import("../test_scratch.zig").tmpDir(.{}) };
    }

    fn init(f: *Files) !void {
        f.* = .empty();
        errdefer f.deinit();
        const a = f.arena.allocator();
        var prng: std.Random.DefaultPrng = .init(11);
        const r = prng.random();

        const rows = 6000;
        const ids = try a.alloc(?i64, rows);
        const others = try a.alloc(?i64, rows);
        const doubles = try a.alloc(?f64, rows);
        const vs = try a.alloc(?i64, rows);
        const fews = try a.alloc(?i64, rows);
        for (ids, others, doubles, vs, fews) |*id, *other, *double, *v, *few| {
            id.* = if (r.uintLessThan(u8, 30) == 0) null else r.intRangeLessThan(i64, -20, people + 50);
            other.* = r.intRangeLessThan(i64, 0, people);
            double.* = if (r.boolean()) -0.0 else @floatFromInt(r.intRangeLessThan(i64, 0, 5));
            v.* = r.intRangeLessThan(i64, 0, 10);
            few.* = if (r.uintLessThan(u8, 5) == 0) null else r.intRangeLessThan(i64, 0, 5);
        }
        try f.write("rows", &.{ "id", "other", "d", "v", "few" }, &.{ whole, whole, .float64, whole, whole }, .{ ids, others, doubles, vs, fews }, 1000);

        for ([_][]const u8{ "people", "twice" }) |file| {
            const again = std.mem.eql(u8, file, "twice");
            const n: usize = people + @as(usize, 1) + @intFromBool(again);
            const keys = try a.alloc(?i64, n);
            const names = try a.alloc(?c.Text, n);
            const places = try a.alloc(?i64, n);
            const zeros = try a.alloc(?f64, n);
            for (keys, names, places, zeros, 0..) |*key, *name, *place, *zero, i| {
                key.* = if (i < people) @intCast(i * 3 % people) else if (i == people) null else 6;
                // Few names, so that many people have the same one.
                name.* = if (i % 9 == 0) null else try std.fmt.allocPrint(a, "somebody with the name {d}", .{i % 40});
                place.* = if (i % 9 == 0) null else @intCast(i % 7);
                zero.* = if (i == 1) -0.0 else @floatFromInt(i);
            }
            try f.write(file, &.{ "k", "name", "place", "d" }, &.{ whole, .text, whole, .float64 }, .{ keys, names, places, zeros }, 100);
        }
        try f.write("places", &.{ "k", "name" }, &.{ whole, .text }, .{
            &[_]?i64{ 0, 1, 2, 3, 4, 5 },
            &[_]?c.Text{ "here", "there", null, "nowhere", "here", "everywhere" },
        }, 100);
        // Each row's `c` and `d` are the next one's `a` and `b`.
        try f.write("ring", &.{ "a", "b", "c", "d" }, &.{ whole, whole, whole, whole }, .{
            &[_]?i64{ 0, 1, 2, 3, 4 },
            &[_]?i64{ 0, 2, 4, 1, 3 },
            &[_]?i64{ 1, 2, 3, 4, 0 },
            &[_]?i64{ 2, 4, 1, 3, 0 },
        }, 100);
    }

    pub fn deinit(f: *Files) void {
        f.tmp.cleanup();
        f.arena.deinit();
    }

    pub fn write(f: *Files, name: []const u8, names: []const []const u8, meanings: []const c.Meaning, columns: anytype, group: usize) !void {
        const a = f.arena.allocator();
        const fields = try a.alloc(c.Field, names.len);
        for (fields, names, meanings) |*field, its, meaning| field.* = .{ .name = its, .meaning = meaning, .nullable = true };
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
                    f64 => .{ .double = own },
                    c.Text => .{ .bytes = own },
                    else => comptime unreachable,
                } };
            }
            try sink.write(sink.ctx, .{ .tile = .{ .len = n, .columns = &tile } });
        }
        try sink.commit(sink.ctx);
        try f.tmp.dir.writeFile(t.io, .{ .sub_path = try std.fmt.allocPrint(a, "{s}.parquet", .{name}), .data = out.committed });
    }

    pub fn path(f: *Files, name: []const u8) ![]const u8 {
        const a = f.arena.allocator();
        return std.fs.path.join(a, &.{ f.tmp.path, try std.fmt.allocPrint(a, "{s}.parquet", .{name}) });
    }

    /// Each `{name}` in the query is a file.
    fn sql(f: *Files, form: []const u8) ![]const u8 {
        const a = f.arena.allocator();
        var out = form;
        for ([_][]const u8{ "rows", "people", "twice", "places", "ring" }) |name| {
            const quoted = try std.fmt.allocPrint(a, "'{s}'", .{try f.path(name)});
            out = try std.mem.replaceOwned(u8, a, out, try std.fmt.allocPrint(a, "{{{s}}}", .{name}), quoted);
        }
        return out;
    }
};

const Ran = struct {
    said: []const u8,
    /// By how many keys the plan tells the groups apart, and how many tables that depends on. Null if by all.
    keys: ?usize = null,
    tables: usize = 0,
    /// How many rows went by those keys alone.
    rows: u64,
    /// How many found their group by codes.
    coded: u64,
};

/// With `all` the groups go by all keys, whatever the plan says.
fn run(a: std.mem.Allocator, sql: []const u8, workers: usize, memory: ?usize, all: bool) !Ran {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = workers, .memory = memory, .all_workers = true }, null, null);
    defer q.deinit();
    var ran: Ran = .{ .said = "", .rows = 0, .coded = 0 };
    for (q.plan.attempts) |attempt| for (@constCast(attempt.steps)) |*step| if (step.op == .group) {
        if (step.op.group.enough) |enough| {
            ran.keys = enough.keys.len;
            ran.tables = enough.once.len;
        }
        if (all) step.op.group.enough = null;
    };
    var out: std.Io.Writer.Allocating = .init(a);
    var lines = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    shapes.forget();
    _ = try q.run(t.allocator, lines.sink());
    ran.rows = shapes.rowsBy(.group_by_enough);
    for ([_]shapes.Path{ .group_by_code, .group_by_grid, .group_counted, .group_counted_in_grid }) |path| ran.coded += shapes.rowsBy(path);
    ran.said = out.written();
    return ran;
}

const Case = struct {
    sql: []const u8,
    /// So many keys are enough if so many tables have each key once. Null if all are needed.
    enough: ?struct { usize, usize } = null,
    /// The tables don't have it once, so all keys count after all.
    twice: bool = false,
    /// The keys that are enough come as codes.
    coded: bool = false,
};

const cases = [_]Case{
    .{ .sql = "SELECT p.k, p.name, p.place, count(*) AS n, sum(r.v) AS s FROM {rows} r JOIN {people} p ON r.id = p.k GROUP BY p.k, p.name, p.place", .enough = .{ 1, 1 } },
    .{ .sql = "SELECT p.name, count(*) AS n FROM {rows} r JOIN {people} p ON r.id = p.k GROUP BY p.name, r.id", .enough = .{ 1, 1 } },
    // These keys have few values, so their file has codes for them.
    .{ .sql = "SELECT w.k, w.name, sum(r.other) AS s FROM {rows} r JOIN {places} w ON r.v = w.k GROUP BY w.k, w.name", .enough = .{ 1, 1 }, .coded = true },
    .{ .sql = "SELECT r.v, w.name, count(*) AS n FROM {rows} r LEFT JOIN {places} w ON r.v = w.k GROUP BY r.v, w.name", .enough = .{ 1, 1 }, .coded = true },
    .{ .sql = "SELECT w.name, r.few, r.v, sum(r.other) AS s FROM {rows} r JOIN {places} w ON r.v = w.k GROUP BY w.name, r.few, r.v", .enough = .{ 2, 1 }, .coded = true },
    .{ .sql = "SELECT w.name, r.few, r.v, count(*) AS n FROM {rows} r LEFT JOIN {places} w ON r.v = w.k GROUP BY w.name, r.few, r.v", .enough = .{ 2, 1 }, .coded = true },
    // One of two that are enough never comes as codes, so none counts by them.
    .{ .sql = "SELECT w.name, r.d, r.v, count(*) AS n FROM {rows} r JOIN {places} w ON r.v = w.k GROUP BY w.name, r.d, r.v", .enough = .{ 2, 1 } },
    // A place has more than one person. The plan can't know, so all keys count after all. Five are more
    // than go by their codes.
    .{ .sql = "SELECT p.place, p.name, r.v, count(*) AS n FROM {rows} r JOIN {people} p ON r.v = p.place GROUP BY p.place, p.name, r.v", .enough = .{ 1, 1 }, .twice = true },
    .{ .sql = "SELECT p.place, p.name, p.k, r.few, r.v, count(*) AS n FROM {rows} r JOIN {people} p ON r.v = p.place GROUP BY p.place, p.name, p.k, r.few, r.v", .enough = .{ 2, 1 }, .twice = true },
    .{ .sql = "SELECT r.v, p.name, count(*) AS n, sum(r.other) AS s FROM {rows} r JOIN {people} p ON r.v = p.place GROUP BY r.v, p.name", .enough = .{ 1, 1 }, .twice = true },
    // The values are no key: they are told apart within each group, and the groups go by the person alone.
    .{ .sql = "SELECT p.name, count(DISTINCT r.other) AS n FROM {rows} r JOIN {people} p ON r.id = p.k GROUP BY p.name, p.k", .enough = .{ 1, 1 } },
    // Unless they are groups first, and then the name follows from them. In the second step every key counts again.
    .{ .sql = "SELECT p.name, count(DISTINCT p.k) AS n, count(*) AS m FROM {rows} r JOIN {people} p ON r.id = p.k GROUP BY p.name", .enough = .{ 1, 1 } },
    .{ .sql = "SELECT p.name, count(DISTINCT p.k) AS n, count(*) AS m FROM {rows} r JOIN {twice} p ON r.id = p.k GROUP BY p.name", .enough = .{ 1, 1 }, .twice = true },
    // The first join's table leads to the next one's.
    .{ .sql = "SELECT p.k, p.name, w.name AS place, sum(r.v) AS s FROM {rows} r JOIN {people} p ON r.id = p.k JOIN {places} w ON p.place = w.k GROUP BY p.k, p.name, w.name", .enough = .{ 1, 2 } },
    .{ .sql = "SELECT p.k, w.name AS place, sum(r.v) AS s FROM {rows} r LEFT JOIN {people} p ON r.id = p.k LEFT JOIN {places} w ON p.place = w.k GROUP BY p.k, w.name", .enough = .{ 1, 2 } },
    // One person is there twice, with two names. The plan can't know.
    .{ .sql = "SELECT p.k, p.name, p.place, count(*) AS n, sum(r.v) AS s FROM {rows} r JOIN {twice} p ON r.id = p.k GROUP BY p.k, p.name, p.place", .enough = .{ 1, 1 }, .twice = true },
    .{ .sql = "SELECT p.k, p.name, count(*) AS n FROM {rows} r LEFT JOIN {twice} p ON r.id = p.k GROUP BY p.k, p.name", .enough = .{ 1, 1 }, .twice = true },
    .{ .sql = "SELECT p.k, w.name, count(*) AS n FROM {rows} r JOIN {twice} p ON r.id = p.k JOIN {places} w ON p.place = w.k GROUP BY p.k, w.name", .enough = .{ 1, 2 }, .twice = true },
    // Rows that find nobody have NULL in all of the person's columns, and so have people with nothing but a key in all
    // others.
    .{ .sql = "SELECT p.k, p.name, p.place, count(*) AS n FROM {rows} r LEFT JOIN {people} p ON r.id = p.k GROUP BY p.k, p.name, p.place", .enough = .{ 1, 1 } },
    .{ .sql = "SELECT r.id, p.name, p.place, count(*) AS n FROM {rows} r LEFT JOIN {people} p ON r.id = p.k GROUP BY r.id, p.name, p.place", .enough = .{ 1, 1 } },
    .{ .sql = "SELECT p.k, p.name, count(*) AS n, sum(r.v) AS s FROM {people} p RIGHT JOIN {rows} r ON r.id = p.k GROUP BY p.k, p.name", .enough = .{ 1, 1 } },
    .{ .sql = "SELECT p.k, p.name, count(*) AS n, sum(r.v) AS s FROM {twice} p RIGHT JOIN {rows} r ON r.id = p.k GROUP BY p.k, p.name", .enough = .{ 1, 1 }, .twice = true },
    // The person's place may be missing, and the person as well.
    .{ .sql = "SELECT x.k, x.name, x.place, count(*) AS n FROM {rows} r LEFT JOIN (SELECT p.k, p.name, w.name AS place FROM {people} p LEFT JOIN {places} w ON p.place = w.k) x ON r.id = x.k GROUP BY x.k, x.name, x.place", .enough = .{ 1, 1 } },
    .{ .sql = "SELECT x.k, x.name, x.place, count(*) AS n FROM {rows} r LEFT JOIN (SELECT p.k, p.name, w.name AS place FROM {twice} p LEFT JOIN {places} w ON p.place = w.k) x ON r.id = x.k GROUP BY x.k, x.name, x.place", .enough = .{ 1, 1 }, .twice = true },
    // It takes more than the row's key to know whether it found anybody, but the person's own key says it.
    .{ .sql = "SELECT r.id, p.name, count(*) AS n FROM {rows} r LEFT JOIN {people} p ON r.id = p.k AND r.v > 5 GROUP BY r.id, p.name" },
    .{ .sql = "SELECT p.k, p.name, count(*) AS n FROM {rows} r LEFT JOIN {people} p ON r.id = p.k AND r.v > 5 GROUP BY p.k, p.name", .enough = .{ 1, 1 } },
    .{ .sql = "SELECT r.id, p.name, count(*) AS n FROM {rows} r JOIN {people} p ON r.id = p.k AND r.v > 5 GROUP BY r.id, p.name", .enough = .{ 1, 1 } },
    // Where nobody was found this is 0 too, and then there is no name.
    .{ .sql = "SELECT coalesce(p.k, 0) AS k, p.name, count(*) AS n FROM {rows} r LEFT JOIN {people} p ON r.id = coalesce(p.k, 0) GROUP BY coalesce(p.k, 0), p.name" },
    .{ .sql = "SELECT coalesce(p.k, 0) AS k, p.name, count(*) AS n FROM {rows} r LEFT JOIN {people} p ON r.id = p.k GROUP BY coalesce(p.k, 0), p.name" },
    .{ .sql = "SELECT x.name, x.z, count(*) AS n FROM {rows} r LEFT JOIN (SELECT k, name, coalesce(name, 'nobody') AS z FROM {people}) x ON r.id = x.k GROUP BY x.name, x.z" },
    // No key of a table is among them.
    .{ .sql = "SELECT p.name, p.place, count(*) AS n FROM {rows} r JOIN {people} p ON r.id = p.k GROUP BY p.name, p.place" },
    .{ .sql = "SELECT p.name, w.name AS place, count(*) AS n FROM {rows} r JOIN {people} p ON r.id = p.k JOIN {places} w ON p.place = w.k GROUP BY p.name, w.name" },
    // What is worked out from columns that follow does so too.
    .{ .sql = "SELECT p.k, upper(p.name) AS name, p.place + 1 AS place, count(*) AS n FROM {rows} r JOIN {people} p ON r.id = p.k GROUP BY p.k, upper(p.name), p.place + 1", .enough = .{ 1, 1 } },
    // One table in two places: a person says nothing about the other one.
    .{ .sql = "SELECT p.k, q.name, count(*) AS n FROM {rows} r JOIN {people} p ON r.id = p.k JOIN {people} q ON r.other = q.k GROUP BY p.k, q.name" },
    .{ .sql = "SELECT p.k, p.name, q.k AS other, q.name AS o, count(*) AS n FROM {rows} r JOIN {people} p ON r.id = p.k JOIN {people} q ON r.other = q.k GROUP BY p.k, p.name, q.k, q.name", .enough = .{ 2, 2 } },
    // Each half has a table of its own.
    .{ .sql = "SELECT k, name, count(*) AS n FROM (SELECT p.k, p.name FROM {rows} r JOIN {people} p ON r.id = p.k UNION ALL SELECT p.k, p.name FROM {rows} r JOIN {twice} p ON r.id = p.k) GROUP BY k, name" },
    // Groups are there once, whatever file they come from, so this depends on no table.
    .{ .sql = "SELECT g.k, g.n, g.low, count(*) AS rows FROM {rows} r JOIN (SELECT k, count(*) AS n, min(name) AS low FROM {twice} GROUP BY k) g ON r.id = g.k GROUP BY g.k, g.n, g.low", .enough = .{ 1, 0 } },
    .{ .sql = "SELECT id, n, count(*) AS m FROM (SELECT id, v, count(*) AS n FROM {rows} GROUP BY id, v) GROUP BY id, n" },
    // The largest set may go by fewer keys. The others are made of its groups, and there every key counts again: a name
    // may stand alone in a set without the key that it follows from.
    .{ .sql = "SELECT p.name, p.k, p.place, count(*) AS n, sum(r.v) AS s FROM {rows} r JOIN {people} p ON r.id = p.k GROUP BY ROLLUP (p.name, p.k, p.place)", .enough = .{ 1, 1 } },
    .{ .sql = "SELECT p.name, p.k, p.place, count(*) AS n, sum(r.v) AS s FROM {rows} r JOIN {twice} p ON r.id = p.k GROUP BY ROLLUP (p.name, p.k, p.place)", .enough = .{ 1, 1 }, .twice = true },
    .{ .sql = "SELECT p.k, p.name, grouping(p.k, p.name) AS g, count(DISTINCT r.other) AS n FROM {rows} r LEFT JOIN {people} p ON r.id = p.k GROUP BY CUBE (p.k, p.name)", .enough = .{ 1, 1 } },
    .{ .sql = "SELECT p.k, p.name, grouping(p.k, p.name) AS g, count(DISTINCT r.other) AS n FROM {rows} r LEFT JOIN {twice} p ON r.id = p.k GROUP BY CUBE (p.k, p.name)", .enough = .{ 1, 1 }, .twice = true },
    // Two sets that are read apart. Only in one is there a key that the other follows from.
    .{ .sql = "SELECT p.k, p.name, p.place, count(*) AS n FROM {rows} r JOIN {people} p ON r.id = p.k GROUP BY GROUPING SETS ((p.k, p.name), (p.name, p.place))", .enough = .{ 1, 1 } },
    // NULL stands for a key that a set lacks, so in all of them together nothing follows from anything.
    .{ .sql = "SELECT k, name, count(*) AS n FROM (SELECT p.k, p.name, p.place FROM {rows} r JOIN {people} p ON r.id = p.k GROUP BY GROUPING SETS ((p.k, p.place), (p.name, p.place))) GROUP BY k, name", .enough = .{ 1, 1 } },
    // Zeros of both signs are the same key, but nothing else follows from that: neither whose zero it is nor its text.
    .{ .sql = "SELECT r.d, p.name, count(*) AS n FROM {rows} r JOIN {people} p ON r.d = p.d GROUP BY r.d, p.name" },
    .{ .sql = "SELECT r.d, CAST(r.d AS VARCHAR) AS said, count(*) AS n FROM {rows} r GROUP BY r.d, CAST(r.d AS VARCHAR)" },
    .{ .sql = "SELECT p.d, p.name, count(*) AS n FROM {rows} r JOIN {people} p ON CAST(r.d AS VARCHAR) = CAST(p.d AS VARCHAR) GROUP BY p.d, p.name" },
    .{ .sql = "SELECT p.d, p.name, count(*) AS n FROM {rows} r LEFT JOIN {people} p ON CAST(r.d AS VARCHAR) = CAST(p.d AS VARCHAR) GROUP BY p.d, p.name" },
    // arg_max/arg_min with a key that follows from another as arg or order column, with the rule on and on fallback.
    .{ .sql = "SELECT p.k, p.name, p.place, arg_max(p.name, r.v) AS hi_n, arg_min(r.v, p.place) AS lo_v, arg_max(r.other, p.name) AS hi_o FROM {rows} r JOIN {people} p ON r.id = p.k GROUP BY p.k, p.name, p.place", .enough = .{ 1, 1 } },
    .{ .sql = "SELECT p.k, p.name, p.place, arg_max(p.name, r.v) AS hi_n, arg_min(r.v, p.place) AS lo_v FROM {rows} r LEFT JOIN {people} p ON r.id = p.k GROUP BY p.k, p.name, p.place", .enough = .{ 1, 1 } },
    .{ .sql = "SELECT p.k, p.name, p.place, arg_max(p.name, r.v) AS hi_n, arg_min(r.v, p.place) AS lo_v FROM {rows} r JOIN {twice} p ON r.id = p.k GROUP BY p.k, p.name, p.place", .enough = .{ 1, 1 }, .twice = true },
};

test "keys that follow from others: the groups are the same as by all keys" {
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
        try t.expect(want.said.len > 0 and want.rows == 0);
        for ([_]usize{ 1, 3, 8 }) |workers| for ([_]?usize{ null, 24 << 20 }) |memory| {
            errdefer std.debug.print("{d} workers, {?d} bytes\n", .{ workers, memory });
            const got = try run(a, sql, workers, memory, false);
            try t.expectEqualStrings(want.said, got.said);
            const keys, const tables = case.enough orelse .{ null, 0 };
            try t.expectEqual(@as(?usize, keys), got.keys);
            try t.expectEqual(tables, got.tables);
            try t.expectEqual(case.enough != null and !case.twice, got.rows > 0);
            if (case.coded) try t.expect(got.coded > 0);
        };
    }
}

test "keys that follow from others: a query that reads no rows goes by all keys, and ends without groups" {
    var files: Files = undefined;
    try files.init();
    defer files.deinit();
    const a = files.arena.allocator();
    for ([_][]const u8{
        "SELECT r.id, p.name, count(*) AS n FROM (SELECT * FROM {rows} LIMIT 0) r LEFT JOIN {people} p ON r.id = p.k GROUP BY r.id, p.name",
        "SELECT r.id, p.name, count(*) AS n FROM (SELECT * FROM {rows} LIMIT 0) r JOIN {people} p ON r.id = p.k GROUP BY r.id, p.name",
        "SELECT p.k, p.name, w.name AS place, count(*) AS n FROM (SELECT * FROM {rows} LIMIT 0) r JOIN {people} p ON r.id = p.k JOIN {places} w ON p.place = w.k GROUP BY p.k, p.name, w.name",
        "SELECT p.name, p.k, count(*) AS n FROM (SELECT * FROM {rows} LIMIT 0) r JOIN {people} p ON r.id = p.k GROUP BY GROUPING SETS ((p.name, p.k), (p.k))",
        "SELECT DISTINCT r.id, p.name FROM (SELECT * FROM {rows} LIMIT 0) r CROSS JOIN (SELECT k, name FROM {people} INTERSECT SELECT k, name FROM {twice}) p",
        "WITH e AS (SELECT r.id, p.name, count(*) AS n FROM (SELECT * FROM {rows} LIMIT 0) r LEFT JOIN {people} p ON r.id = p.k GROUP BY r.id, p.name) SELECT x.id, y.n FROM e x JOIN e y ON x.id = y.id",
    }) |form| for ([_]usize{ 1, 8 }) |workers| {
        errdefer std.debug.print("{d} workers, {s}\n", .{ workers, form });
        const got = try run(a, try files.sql(form), workers, null, false);
        try t.expectEqualStrings("", got.said);
        try t.expectEqual(null, got.keys);
    };
}

test "keys that follow from others: a long way costs no more than its length" {
    var files: Files = undefined;
    try files.init();
    defer files.deinit();
    const a = files.arena.allocator();
    // Every table needs two columns of the one before, so there are 2^joins ways to the last one's.
    const joins = 40;
    var sql: std.Io.Writer.Allocating = .init(a);
    try sql.writer.writeAll("SELECT t0.c, t0.d, t40.c AS last, count(*) AS n FROM {ring} t0");
    for (1..joins + 1) |i| try sql.writer.print(" JOIN {{ring}} t{d} ON t{d}.c = t{d}.a AND t{d}.d = t{d}.b", .{ i, i - 1, i, i - 1, i });
    try sql.writer.writeAll(" GROUP BY t0.c, t0.d, t40.c");
    const all = try files.sql(sql.written());
    const want = try run(a, all, 1, null, true);
    const got = try run(a, all, 1, null, false);
    try t.expectEqualStrings(want.said, got.said);
    try t.expectEqual(@as(?usize, 2), got.keys);
    try t.expectEqual(joins, got.tables);
    try t.expectEqual(@as(u64, 5), got.rows);
}
