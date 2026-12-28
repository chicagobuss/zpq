//! ORDER BY ... LIMIT with columns of a joined table that nobody needs before the last rows are known: that table is read
//! once more for those. Nobody may notice, whether it has each key once or not.
const std = @import("std");
const c = @import("contract.zig");
const parquet = @import("output/parquet.zig");
const claim = @import("read/best_tests.zig").claim;
const query = @import("query.zig");
const fs = @import("../local_fs.zig");
const test_skip = @import("../test_skip.zig");
const FakeS3 = @import("../io/fake_s3.zig").FakeS3;
const t = std.testing;

const Tmp = @TypeOf(@import("../test_scratch.zig").tmpDir(.{}));

const whole: c.Meaning = .{ .int = .{} };
const people = 20_000;

/// `sold` finds many people more than once, most never, and has rows without any. Each person is there once in `people`.
/// In `same` one of them is there twice, in different row groups, and in `other` too, but with another name and place.
/// Every ninth has neither name nor place, one place has no name, and one is missing.
const Files = struct {
    arena: std.heap.ArenaAllocator,
    tmp: Tmp,

    const names = [_][]const u8{ "sold", "people", "same", "other", "places", "wide", "part-*" };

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
                place.* = if (other) 0 else if (k % 9 == 0) null else @intCast(k % 7);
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

const How = struct {
    workers: usize = 1,
    memory: ?usize = null,
    /// The usual form alone, as if there were no other.
    usual: bool = false,
    scan_all: bool = false,
    mode: c.Sink.Mode = .resumable,
    /// The footer says of every key of the people, or of every `n` in `sold`, that it is another than it is.
    misled: enum { by_none, by_people, by_sold, by_sold_ones } = .by_none,
    /// So many attempts lose all memory that is left after the first write, or before it.
    robbed: usize = 0,
    after: usize = 1,
    store: ?*query.Transport = null,
};

const Ran = struct {
    said: []const u8,
    /// How many columns the first attempt asks for by the place of their rows. Null if it doesn't.
    placed: ?usize,
    /// How many tables the quicker form reads twice. Null if there is none.
    twice: ?usize,
    /// Which attempt gave the answer.
    attempt: usize,
    /// What the meaning, the plans and the footers hold of the limit.
    held: usize,
    /// Whether the quicker form gave the answer.
    quick: bool,
    /// What the first attempt leaves out by what the footers say. See `trusted`.
    trusted: []const u8,
};

fn run(a: std.mem.Allocator, sql: []const u8, how: How) !Ran {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{
        .workers = how.workers,
        .memory = how.memory,
        .all_workers = true,
        .one_form = how.usual,
        .scan_all = how.scan_all,
    }, how.store, null);
    defer q.deinit();
    const has_both = q.bound.quicker != null;
    try t.expect(!(how.usual and has_both));
    const claims: [5][2]i64 = @splat(if (how.misled == .by_sold_ones) .{ 1, 1 } else .{ 1_000_000, 2_000_000 });
    const what: struct { []const u8, usize } = switch (how.misled) {
        .by_none, .by_people => .{ "people.parquet", 0 },
        .by_sold, .by_sold_ones => .{ "sold.parquet", 1 },
    };
    const file, const column = what;
    if (how.misled != .by_none) for (q.plan.bound.sources) |source| {
        if (std.mem.endsWith(u8, source.paths[0], file)) try claim(null, a, source, column, &claims);
    };
    var out: std.Io.Writer.Allocating = .init(a);
    var lines = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    var robber: Robber = .{ .inner = lines.sink(), .attempts = how.robbed, .after = how.after };
    var sink = if (how.robbed > 0) robber.sink() else lines.sink();
    sink.mode = how.mode;
    const attempt = try q.run(t.allocator, sink);
    return .{
        .said = out.written(),
        .placed = placedIn(q.plan.attempts[0]),
        .twice = if (has_both) readsOf(q.plan.attempts[0]) - readsOf(q.plan.attempts[1]) else null,
        .attempt = attempt,
        .held = q.held.used.load(.monotonic),
        // The quick form is the first with free sizes, and the first with fixed ones.
        .quick = has_both and (attempt == 0 or q.plan.attempts[attempt].budget.fixed and !q.plan.attempts[attempt - 1].budget.fixed),
        .trusted = try trusted(a, q.plan.attempts[0]),
    };
}

/// Whether this read is the same as another one, for an arm with its joins in another order.
fn isCopy(attempt: c.Attempt, read: c.StepId) bool {
    for (attempt.phases) |phase| for (phase.arms) |arm| for (arm.instead) |other| {
        if (other.read == read and arm.read != read) return true;
    };
    return false;
}

/// All by which the reads of an attempt leave rows out, or don't look at them again, because of what a footer says, and
/// which tables are asked by a read or before others are held. Two forms of a query with the same have the same rows and
/// errors, whatever the footers say. The keys that have been found before aren't asked of the footers.
pub fn trusted(a: std.mem.Allocator, attempt: c.Attempt) ![]const u8 {
    var lines: std.ArrayList([]const u8) = .empty;
    for (attempt.steps, 0..) |step, i| if (step.op == .read and !isCopy(attempt, .of(i))) {
        const plan = step.op.read;
        const from = plan.source.index();
        for (plan.cuts) |cut| switch (cut) {
            .column => |one| if (!one.seen) {
                try lines.append(a, try std.fmt.allocPrint(a, "{d}.{d} in {any} or NULL: {}\n", .{ from, one.id.index(), one.set, one.keep_null }));
            },
            .keys_of => |one| if (!one.seen) {
                try lines.append(a, try std.fmt.allocPrint(a, "{d}.{d} in the keys of a table\n", .{ from, one.at.column.index() }));
            },
            .positions => {},
            .any => |sides| try lines.append(a, try std.fmt.allocPrint(a, "{d} in one of {any}\n", .{ from, sides })),
            .scalar_cmp => |one| try lines.append(a, try std.fmt.allocPrint(a, "{d}.{d} {t} a value\n", .{ from, one.column.index(), one.op })),
        };
        for (plan.tests) |one| if (!one.seen) {
            var conditions: usize = 0;
            for (attempt.phases) |phase| if (phase.into == one.held) for (phase.arms) |arm| for (arm.steps) |id| {
                const op = attempt.steps[id.index()].op;
                conditions += @intFromBool(op == .rows and op.rows.filter != null);
            };
            try lines.append(
                a,
                try std.fmt.allocPrint(a, "{d} asks with {any} for what {d} conditions left\n", .{ from, one.columns, conditions }),
            );
        };
        if (plan.filter) |filter| if (filter.implied) try lines.append(a, try std.fmt.allocPrint(a, "{d} is cut as its filter asks\n", .{from}));
        if (plan.best_first) |best| {
            try lines.append(a, try std.fmt.allocPrint(a, "{d}.{d} {t} first, {?d}\n", .{ from, best.column.index(), best.direction, best.wanted }));
        }
        if (plan.first_rows) |rows_| try lines.append(
            a,
            try std.fmt.allocPrint(a, "{d} ends after {t} {d} rows\n", .{ from, rows_, rows_.rows() }),
        );
    };
    for (attempt.phases) |phase| if (attempt.steps[phase.into.index()].op == .build) for (phase.arms) |arm| {
        const read = attempt.steps[arm.read.index()].op;
        for (arm.steps) |id| {
            const op = attempt.steps[id.index()].op;
            if (read != .read or op != .probe or op.probe.does != .keep) continue;
            if (attempt.steps[op.probe.held().index()].op != .build) continue; // the keys of the last rows, say
            try lines.append(a, try std.fmt.allocPrint(a, "{d} is held after a table was asked\n", .{read.read.source.index()}));
        }
    };
    std.mem.sort([]const u8, lines.items, {}, struct {
        fn before(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.lessThan(u8, x, y);
        }
    }.before);
    return std.mem.concat(a, u8, lines.items);
}

/// Takes all memory that an attempt has left, once it has written so often, and keeps it until the attempt ends.
const Robber = struct {
    inner: c.Sink,
    attempts: usize,
    after: usize,
    writes: usize = 0,
    from: std.mem.Allocator = undefined,
    taken: [256][]u8 = undefined,
    n: usize = 0,

    fn sink(r: *Robber) c.Sink {
        return .{ .ctx = r, .begin = begin, .write = write, .commit = commit, .abort = abort };
    }
    fn begin(ctx: *anyopaque, lease: c.Lease) !void {
        const r: *Robber = @ptrCast(@alignCast(ctx));
        if (r.inner.begin) |its| try its(r.inner.ctx, lease);
        r.from = lease.allocator;
        r.writes = 0;
        r.rob();
    }
    fn write(ctx: *anyopaque, offer: c.Offer) !void {
        const r: *Robber = @ptrCast(@alignCast(ctx));
        try r.inner.write(r.inner.ctx, offer);
        r.writes += 1;
        r.rob();
    }
    fn rob(r: *Robber) void {
        if (r.writes != r.after or r.attempts == 0) return;
        r.attempts -= 1;
        var size: usize = 1 << 30;
        while (size >= 16 and r.n < r.taken.len) {
            r.taken[r.n] = r.from.alloc(u8, size) catch {
                size /= 2;
                continue;
            };
            r.n += 1;
        }
    }
    fn giveBack(r: *Robber) void {
        for (r.taken[0..r.n]) |bytes| r.from.free(bytes);
        r.n = 0;
    }
    fn commit(ctx: *anyopaque) !void {
        const r: *Robber = @ptrCast(@alignCast(ctx));
        r.giveBack();
        try r.inner.commit(r.inner.ctx);
    }
    fn abort(ctx: *anyopaque) void {
        const r: *Robber = @ptrCast(@alignCast(ctx));
        r.giveBack();
        r.inner.abort(r.inner.ctx);
    }
};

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
    // The places say which people are held at all, in both forms. Of one who is there twice only the second read sees both.
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total FROM {sold} s JOIN {people} p ON s.id = p.k JOIN {places} w ON p.place = w.k WHERE w.name = 'here' GROUP BY p.k, p.name ORDER BY total DESC LIMIT 10", .twice = 1, .limits = true },
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total FROM {sold} s JOIN {other} p ON s.id = p.k JOIN {places} w ON p.place = w.k WHERE w.name = 'here' GROUP BY p.k, p.name ORDER BY p.k LIMIT 10", .twice = 1, .falls = true, .limits = true },
    .{ .sql = "SELECT s.n, p.k, p.name FROM {sold} s JOIN {other} p ON s.id = p.k JOIN {places} w ON p.place = w.k WHERE w.name = 'here' ORDER BY p.k, s.n LIMIT 40", .twice = 1, .falls = true },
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
    .{ .sql = flowing, .twice = 1, .limits = true },
    .{ .sql = "SELECT x.name, y.n FROM (SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC LIMIT 10) x JOIN {sold} y ON x.k = y.id ORDER BY y.n", .twice = 1 },
    .{ .sql = "WITH best AS (SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC LIMIT 10) SELECT name, total FROM best UNION ALL SELECT name, k FROM best", .twice = 1 },
    // What the read of the first table leaves out, it leaves out in both forms.
    .{ .sql = "SELECT s.n, p.name FROM {sold} s JOIN {people} p ON s.id = p.k WHERE s.n < 9000 AND s.v > 0 ORDER BY s.n DESC LIMIT 10", .twice = 1 },
    .{ .sql = "SELECT s.n, p.name FROM {sold} s JOIN {people} p ON s.id = p.k WHERE s.n < (SELECT count(*) FROM {people}) ORDER BY s.v, s.n LIMIT 10", .twice = 1 },
    // Two read the same, in both forms: from the first table, or from the held one.
    .{ .sql = "WITH x AS (SELECT id, n FROM {sold}) SELECT s.n, p.name FROM x s JOIN {people} p ON s.id = p.k WHERE s.n < 9000 AND s.n IN (SELECT n + 1 FROM x WHERE n > 50) ORDER BY s.n LIMIT 10", .twice = 1 },
    .{ .sql = "WITH x AS (SELECT k, name FROM {people}) SELECT s.n, a.name, b.name AS other FROM {sold} s JOIN x a ON s.id = a.k LEFT JOIN x b ON s.n = b.k ORDER BY s.n LIMIT 10", .twice = 2 },
    // What is worked out of the late column, for the last rows alone.
    .{ .sql = "SELECT upper(x.name) AS name, x.total FROM (SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC LIMIT 10) x WHERE x.name IS NOT NULL", .twice = 1 },
    // A key that others tell apart, but that can fail. So it is worked out for all rows, and the name isn't.
    .{ .sql = "SELECT p.k, p.name, count(*) AS n FROM {sold} s JOIN {people} p ON s.id = p.k GROUP BY p.k, p.name, 1 // (p.k + 1) ORDER BY n DESC LIMIT 10", .twice = 1 },
    // A subquery that stands for a value belongs to both forms.
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total FROM {sold} s JOIN {people} p ON s.id = p.k WHERE s.v < (SELECT max(v) FROM {sold}) GROUP BY p.k, p.name ORDER BY total DESC LIMIT 10", .twice = 1 },
    // Two columns are the key, and one of them is a text. That one has to be there early.
    .{ .sql = "SELECT w.a, w.b, w.name, count(*) AS n FROM {sold} s JOIN {wide} w ON s.id = w.a AND w.b = CASE WHEN s.v > 1 THEN 'odd' ELSE 'even' END GROUP BY w.a, w.b, w.name ORDER BY n DESC LIMIT 10", .twice = 1 },
    // Another read goes by what these last rows hold, in both forms alike, also when two keys look them up again.
    .{ .sql = "SELECT y.n, x.name FROM {sold} y JOIN (SELECT w.a, w.b, w.name, count(*) AS n FROM {sold} s JOIN {wide} w ON s.id = w.a AND w.b = CASE WHEN s.v > 1 THEN 'odd' ELSE 'even' END GROUP BY w.a, w.b, w.name ORDER BY n DESC LIMIT 10) x ON x.a = y.id", .twice = 1 },
    // One person is there twice, so the sums are twice as much, or there are two groups.
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total FROM {sold} s JOIN {same} p ON s.id = p.k GROUP BY p.k, p.name ORDER BY total DESC LIMIT 10", .twice = 1, .falls = true, .limits = true },
    .{ .sql = "SELECT p.k, p.name, sum(s.v) AS total FROM {sold} s JOIN {other} p ON s.id = p.k GROUP BY p.k, p.name ORDER BY p.k LIMIT 10", .twice = 1, .falls = true },
    .{ .sql = "SELECT s.n, p.k, p.name FROM {sold} s JOIN {other} p ON s.id = p.k ORDER BY p.k, s.n LIMIT 40", .twice = 1, .falls = true },
    // The rows that are read come from a set operation, or one takes in the last rows.
    .{ .sql = "SELECT p.k, p.name, count(*) AS n FROM (SELECT id, v FROM {sold} WHERE v > 1 UNION SELECT id, n FROM {sold} WHERE n < 500) s JOIN {people} p ON s.id = p.k GROUP BY p.k, p.name ORDER BY n DESC LIMIT 10", .twice = 1, .limits = true },
    .{ .sql = "SELECT s.id, p.name FROM (SELECT id FROM {sold} WHERE v > 1 INTERSECT SELECT id FROM {sold} WHERE v < 1) s JOIN {people} p ON s.id = p.k ORDER BY s.id DESC LIMIT 10", .twice = 1 },
    .{ .sql = "WITH x AS (SELECT id, n FROM {sold}) SELECT s.id, p.name FROM (SELECT id FROM x EXCEPT SELECT id FROM x WHERE n < 9000) s JOIN {people} p ON s.id = p.k ORDER BY s.id LIMIT 10", .twice = 1 },
    .{ .sql = "SELECT * FROM (SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC LIMIT 10) x UNION SELECT k, name, owes FROM {people} WHERE k < 5", .twice = 1 },
    // The late column is one of a set operation, below the order or in the table that is held.
    .{ .sql = "SELECT p.k, p.name FROM {sold} s JOIN {people} p ON s.id = p.k UNION SELECT k, name FROM {places} ORDER BY k LIMIT 10" },
    .{ .sql = "SELECT s.n, p.name FROM {sold} s JOIN (SELECT k, name FROM {people} UNION SELECT k, name FROM {places}) p ON s.id = p.k ORDER BY s.n LIMIT 10" },
    .{ .sql = "SELECT s.n, p.name FROM {sold} s JOIN (SELECT k, name FROM {people} EXCEPT SELECT k, name FROM {places}) p ON s.id = p.k ORDER BY s.n LIMIT 10" },
    // A subquery that stands for a value reads what the rows come from, or their table does.
    .{ .sql = shared },
    .{ .sql = "WITH x AS (SELECT id, n FROM {sold}) SELECT s.n, p.name FROM x s JOIN {people} p ON s.id = p.k WHERE s.n > (SELECT max(n) - 50 FROM (SELECT n FROM x WHERE n < 100) AS y) ORDER BY s.n LIMIT 10" },
    .{ .sql = "WITH x AS (SELECT k, name FROM {people}) SELECT s.n, p.name FROM {sold} s JOIN x p ON s.id = p.k WHERE s.n < (SELECT count(*) FROM x) ORDER BY s.n LIMIT 10" },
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
        const want = try run(a, sql, .{ .usual = true });
        for ([_]usize{ 1, 3, 8 }) |workers| {
            errdefer std.debug.print("{d} workers\n", .{workers});
            const got = try run(a, sql, .{ .workers = workers });
            try t.expectEqual(case.twice, got.twice);
            try t.expectEqualStrings(want.said, got.said);
            try t.expectEqualStrings(want.trusted, got.trusted);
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
            try t.expectError(error.DivisionByZero, run(arena.allocator(), sql, .{ .workers = workers, .usual = usual }));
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
        const want = try run(a, sql, .{ .usual = true });
        // The second form has to be written down too, beside the usual one. No more is known of how much that takes: what
        // is held comes in blocks that grow in steps, and with some lengths of a file's path both take less than one.
        const more = (try run(a, sql, .{})).held;
        for ([_]struct { usize, c.Sink.Mode }{ .{ 1, .resumable }, .{ 3, .resumable }, .{ 1, .irreversible } }) |with| {
            const workers, const mode = with;
            var answered = false;
            var limit: usize = 1 << 20;
            while (limit < 48 << 20) : (limit += limit / 2) {
                errdefer std.debug.print("{d} bytes, {d} workers, {t}\n", .{ limit, workers, mode });
                const usual = run(a, sql, .{ .workers = workers, .mode = mode, .memory = limit - more, .usual = true });
                const got = run(a, sql, .{ .workers = workers, .mode = mode, .memory = limit }) catch |err| {
                    try t.expect(err == error.ExceededMemoryBudget or err == error.OutOfMemory);
                    try t.expect(!answered and std.meta.isError(usual));
                    continue;
                };
                answered = true;
                try t.expectEqualStrings(want.said, got.said);
                if (usual) |one| try t.expectEqualStrings(want.said, one.said) else |_| {}
            }
            try t.expect(answered);
        }
    };
}

/// The last rows go into another join, whose rows go out while a file is read.
const flowing = "SELECT y.n, x.name FROM {sold} y JOIN (SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC LIMIT 10) x ON x.k = y.id";

test "last rows: either form goes on where the other one ran out of memory" {
    var files: Files = undefined;
    try files.init();
    defer files.deinit();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const sql = try files.sql(flowing);
    const want = try run(a, sql, .{ .usual = true });
    try t.expectEqual(1, (try run(a, sql, .{})).twice);
    for ([_]usize{ 0, 1 }) |after| for ([_]usize{ 1, 3 }) |workers| {
        errdefer std.debug.print("after {d} writes, {d} workers\n", .{ after, workers });
        // Several workers can have all the memory that they need before the first rows are written.
        const sure = after == 0 or workers == 1;
        var how: How = .{ .workers = workers, .memory = 24 << 20, .after = after, .robbed = 1 };
        // From the quicker form to itself with fixed sizes, and then to the usual one.
        for ([_]usize{ 2, 3 }, 1..) |attempt, robbed| {
            how.robbed = robbed;
            const got = try run(a, sql, how);
            if (sure) try t.expectEqual(attempt, got.attempt);
            try t.expectEqualStrings(want.said, got.said);
        }
        how.robbed = 3;
        if (run(a, sql, how)) |got| {
            try t.expect(!sure);
            try t.expectEqualStrings(want.said, got.said);
        } else |err| try t.expectEqual(error.ExceededMemoryBudget, err);
        how.usual = true;
        how.robbed = 1;
        const got = try run(a, sql, how);
        if (sure) try t.expectEqual(1, got.attempt);
        try t.expectEqualStrings(want.said, got.said);
    };
}

test "last rows: where neither form has the memory to keep a table of WITH, the usual one reads it again" {
    var files: Files = undefined;
    try files.init();
    defer files.deinit();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const sql = try files.sql("WITH x AS (SELECT id, n FROM {sold} WHERE n < 1000) " ++
        "SELECT s.n, p.name, (SELECT count(*) FROM x) AS z, (SELECT max(id) FROM x) AS m " ++
        "FROM {sold} s JOIN {people} p ON s.id = p.k ORDER BY s.n LIMIT 40");
    const want = try run(a, sql, .{ .usual = true });
    try t.expectEqual(40, std.mem.count(u8, want.said, "\n"));
    try t.expectEqual(1, (try run(a, sql, .{})).twice);
    for ([_]usize{ 1, 3 }) |workers| for ([_]usize{ 0, 3, 4, 5 }, 0..) |attempt, robbed| {
        errdefer std.debug.print("{d} workers, {d} without memory\n", .{ workers, robbed });
        const got = try run(a, sql, .{ .workers = workers, .memory = 24 << 20, .robbed = robbed, .after = 0 });
        try t.expectEqual(attempt, got.attempt);
        try t.expectEqual(attempt < 4, got.quick);
        try t.expectEqualStrings(want.said, got.said);
    };
    const none = run(a, sql, .{ .memory = 24 << 20, .robbed = 5, .after = 0 });
    try t.expectError(error.ExceededMemoryBudget, none);
}

test "a table of WITH on both sides of a join is read again without what only others look at" {
    var files: Files = undefined;
    try files.init();
    defer files.deinit();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][]const u8{
        "SELECT a.k AS p FROM x a JOIN x b ON a.k = b.k + 5",
        "SELECT a.k AS p FROM x a LEFT JOIN x b ON a.k = b.k * 3 AND a.owes < b.owes",
        "SELECT a.k AS p FROM x a WHERE EXISTS (SELECT 1 FROM x b WHERE b.k = a.k + 3 AND b.owes > a.owes)",
        "SELECT a.k AS p FROM x a WHERE a.k NOT IN (SELECT owes FROM x)",
    }) |joined| {
        const form = try std.fmt.allocPrint(a, "WITH x AS (SELECT k, name, owes FROM {{people}} WHERE k < 9000) " ++
            "{s} UNION ALL SELECT length(name) AS p FROM x", .{joined});
        const sql = try files.sql(form);
        const want = try run(a, sql, .{});
        try t.expect(std.mem.count(u8, want.said, "\n") > 9000);
        for ([_]usize{ 1, 3 }) |workers| for (0..4) |robbed| {
            errdefer std.debug.print("{s}, {d} workers, {d} without memory\n", .{ joined, workers, robbed });
            const got = try run(a, sql, .{ .workers = workers, .memory = 24 << 20, .robbed = robbed, .after = 0 });
            try t.expectEqual(robbed, got.attempt);
            try t.expectEqualStrings(want.said, got.said);
        };
    }
}

test "last rows: a row that has been found is found again, whatever its footer says" {
    var files: Files = undefined;
    try files.init();
    defer files.deinit();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][]const u8{
        "SELECT s.n, p.name FROM {sold} s JOIN {people} p ON s.id = p.k ORDER BY s.n LIMIT 1",
        "SELECT s.n, p.name FROM {sold} s LEFT JOIN {people} p ON s.id = p.k ORDER BY s.n LIMIT 40",
        "SELECT p.k, p.name, sum(s.v) AS total" ++ by_person ++ "ORDER BY total DESC LIMIT 10",
        "SELECT p.k, p.name, w.name AS place, sum(s.v) AS total FROM {sold} s JOIN {people} p ON s.id = p.k JOIN {places} w ON p.place = w.k GROUP BY p.k, p.name, w.name ORDER BY total DESC LIMIT 10",
        flowing,
    }) |form| {
        errdefer std.debug.print("in {s}\n", .{form});
        const sql = try files.sql(form);
        const want = try run(a, sql, .{ .usual = true, .misled = .by_people });
        try t.expectEqualStrings((try run(a, sql, .{ .usual = true })).said, want.said);
        for ([_]usize{ 1, 3 }) |workers| {
            const got = try run(a, sql, .{ .workers = workers, .misled = .by_people });
            try t.expect(got.quick);
            try t.expectEqualStrings(want.said, got.said);
        }
        // Which form gives the answer goes by the memory. Nothing else may.
        const other = try run(a, sql, .{ .misled = .by_people, .memory = 24 << 20, .robbed = 2, .after = 0 });
        try t.expectEqual(3, other.attempt);
        try t.expectEqualStrings(want.said, other.said);
    }
}

/// Both the rows and the value come from `x`, and only the rows are asked for a small `n`.
const shared = "WITH x AS (SELECT id, n FROM {sold}) SELECT s.n, p.name, (SELECT count(*) FROM x) AS z FROM x s LEFT JOIN {people} p ON s.id = p.k WHERE s.n < 100 ORDER BY s.n LIMIT 10";

test "last rows: a footer has no say in one form that it doesn't have in the other" {
    var files: Files = undefined;
    try files.init();
    defer files.deinit();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const sql = try files.sql(shared);
    const want = try run(a, sql, .{ .usual = true });
    try t.expectEqual(10, std.mem.count(u8, want.said, "\n"));
    for ([_]bool{ true, false }) |usual| for ([_]usize{ 1, 3 }) |workers| {
        const got = try run(a, sql, .{ .usual = usual, .workers = workers, .misled = .by_sold });
        try t.expectEqualStrings(want.said, got.said);
    };
    // Where both ask the footers for the same, a false one takes the same rows from both.
    const cut = try files.sql("SELECT s.n, p.name FROM {sold} s JOIN {people} p ON s.id = p.k WHERE s.n < 100 ORDER BY s.n LIMIT 10");
    for ([_]usize{ 1, 2 }) |robbed| {
        const got = try run(a, cut, .{ .misled = .by_sold, .memory = 24 << 20, .robbed = robbed, .after = 0 });
        try t.expectEqual(robbed + 1, got.attempt);
        try t.expectEqualStrings((try run(a, cut, .{ .usual = true, .misled = .by_sold })).said, got.said);
    }
    // Nor in the form for keys that fail on a row: here it has one key where the usual one has two.
    const two_keys = "SELECT s.n FROM {sold} s JOIN {places} p ON s.n = p.k AND s.n + 1 = p.k + 1";
    const then = " UNION ALL SELECT q.k + 100 AS n FROM {people} q JOIN {places} z " ++
        "ON q.k = z.k AND 0 // (q.k - 6) = z.k - z.k";
    for ([_][]const u8{ two_keys, two_keys ++ then }) |text| {
        const both = try files.sql(text);
        for ([_]?usize{ null, 64 << 20 }) |memory| {
            const got = try run(a, both, .{ .misled = .by_sold, .memory = memory });
            const from_one = try run(a, both, .{ .misled = .by_sold, .memory = memory, .mode = .irreversible });
            try t.expectEqualStrings(from_one.said, got.said);
        }
    }
    // That form also asks a condition before the join, so it holds fewer keys. If the footers were asked for those, it
    // would find less: with this claim, each row group seems to have just the key that the condition drops.
    const fails = " UNION ALL SELECT q.k + 100 FROM {people} q JOIN {places} z ON q.k = z.k AND 0 // (q.k - 6) = z.k - z.k";
    for ([_][]const u8{
        "SELECT count(*) AS c FROM {sold} s JOIN {places} p ON s.n = p.k + 1 WHERE p.k + 1 > 1",
        "SELECT s.n FROM {sold} s JOIN {places} p ON s.n = p.k + 1 WHERE p.k + 1 > 1" ++ fails,
        // The condition is about a table that the held one is made of.
        "SELECT s.n FROM {sold} s JOIN (SELECT q.k FROM {people} q JOIN {places} p ON q.k = p.k WHERE p.k + 1 > 1) h " ++
            "ON s.n = h.k + 1" ++ fails,
        "SELECT s.n FROM {sold} s JOIN ({people} q JOIN {places} p ON q.k = p.k) ON s.n = q.k + 1 " ++
            "WHERE p.k + 1 > 1" ++ fails,
        // Here it is two tables away: the held one is made of rows that are joined to `p`.
        "SELECT s.n FROM {sold} s JOIN (({people} q JOIN {places} p ON q.k + 0 = p.k) LEFT JOIN {places} z ON z.k = q.k) " ++
            "ON s.n = q.k + 1 WHERE p.k + 1 > 1" ++ fails,
        "SELECT s.n, z.name FROM {sold} s JOIN {places} p ON s.n = p.k + 1 JOIN {people} z ON z.k = s.n " ++
            "WHERE p.k + 1 > 1 ORDER BY s.n LIMIT 4",
    }) |text| {
        errdefer std.debug.print("in {s}\n", .{text});
        const all = try files.sql(text);
        for ([_]?usize{ null, 64 << 20 }) |memory| {
            const got = try run(a, all, .{ .misled = .by_sold_ones, .memory = memory });
            const from_one = try run(a, all, .{ .misled = .by_sold_ones, .memory = memory, .mode = .irreversible });
            try t.expectEqualStrings(from_one.said, got.said);
        }
    }
}

test "last rows: a table that is made of itself many times over is looked at once" {
    var files: Files = undefined;
    try files.init();
    defer files.deinit();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var with: std.Io.Writer.Allocating = .init(a);
    try with.writer.writeAll("WITH x0 AS (SELECT k, name FROM {people} WHERE k < 0)");
    for (1..26) |i| try with.writer.print(", x{d} AS (SELECT * FROM x{d} UNION ALL SELECT * FROM x{d})", .{ i, i - 1, i - 1 });
    // The sort's own table is not one that can be read again, and planning it takes no time.
    try with.writer.writeAll(" SELECT x.name FROM {sold} s LEFT JOIN x25 x ON s.id = x.k ORDER BY s.n LIMIT 1");
    var q: query.Query = undefined;
    try q.init(t.allocator, try files.sql(with.written()), .{}, null, null);
    defer q.deinit();
    try t.expectEqual(null, q.bound.quicker);
}

/// Two files of one table, many row groups each. `n` counts their rows from 0, `k` has few values and is sometimes NULL,
/// and the others are what nobody needs before the last rows are known.
fn writeParts(files: *Files) !void {
    const a = files.arena.allocator();
    var prng: std.Random.DefaultPrng = .init(11);
    const r = prng.random();
    var next: i64 = 0;
    for ([_]struct { []const u8, usize }{ .{ "part-0", 30_000 }, .{ "part-1", 25_000 } }) |part| {
        const file, const rows = part;
        const ns = try a.alloc(?i64, rows);
        const ks = try a.alloc(?i64, rows);
        const names = try a.alloc(?c.Text, rows);
        const more = try a.alloc(?i64, rows);
        for (ns, ks, names, more) |*n, *k, *name, *m| {
            n.* = next;
            k.* = if (@rem(next, 50) == 7) null else r.uintLessThan(u16, 3000);
            name.* = if (r.uintLessThan(u8, 9) == 0) null else try std.fmt.allocPrint(a, "row number {d}", .{next});
            m.* = if (r.uintLessThan(u8, 5) == 0) null else next * 3;
            next += 1;
        }
        try files.write(file, &.{ "n", "k", "name", "more" }, &.{ whole, whole, .text, whole }, .{ ns, ks, names, more }, 4000);
    }
}

/// How many columns wait, and how the second read is told of the rows. Null if nothing is asked for by its place.
fn placedIn(attempt: c.Attempt) ?usize {
    var first: usize = 0;
    var second: ?usize = null;
    var checked = false;
    for (attempt.steps) |step| switch (step.op) {
        .read => |plan| {
            const has = for (plan.columns) |slot| {
                if (slot == .position) break true;
            } else false;
            if (!has) continue;
            const again = for (plan.cuts) |cut| {
                if (cut == .keys_of and cut.keys_of.at == .position) break true;
            } else false;
            if (again) second = plan.columns.len - 1 else first += 1;
        },
        .build => |plan| if (plan.expects != null) {
            checked = true;
        },
        else => {},
    };
    if (second == null) return null;
    std.debug.assert(checked and first == 1);
    return second;
}

test "last rows: what is asked for by its place in the files is what stood there" {
    var files: Files = undefined;
    try files.init();
    defer files.deinit();
    try writeParts(&files);
    for ([_]struct { []const u8, ?usize }{
        .{ "SELECT * FROM {part-*} ORDER BY k LIMIT 10", 3 },
        .{ "SELECT * FROM {part-*} ORDER BY k DESC LIMIT 20 OFFSET 13", 3 },
        .{ "SELECT * FROM {part-*} ORDER BY k NULLS FIRST LIMIT 30", 3 },
        .{ "SELECT name, more FROM {part-*} ORDER BY k, n DESC LIMIT 10", 2 },
        .{ "SELECT CASE WHEN name IS NULL THEN 1 ELSE 0 END AS nameless, more FROM {part-*} ORDER BY k LIMIT 10", 1 },
        .{ "SELECT more, k, name, more AS twice FROM {part-*} ORDER BY k + 1 LIMIT 10", 2 },
        // Whether there is one is asked before or after the rest, or a condition reads all of them anyway.
        .{ "SELECT more FROM (SELECT * FROM {part-*} ORDER BY k LIMIT 10) x WHERE name IS NOT NULL", 2 },
        .{ "SELECT CASE WHEN name IS NULL THEN 1 ELSE 0 END AS nameless, name, more FROM {part-*} ORDER BY k LIMIT 10", 1 },
        .{ "SELECT name, CASE WHEN name LIKE '%7' THEN 1 ELSE 0 END AS seven, more FROM {part-*} ORDER BY k LIMIT 10", 1 },
        // The first look leaves row groups out, of the first file and of the second one, and then all but one row.
        .{ "SELECT * FROM {part-*} WHERE n >= 13000 ORDER BY k LIMIT 10", 2 },
        .{ "SELECT * FROM {part-*} WHERE n > 41000 ORDER BY k DESC LIMIT 10", 2 },
        .{ "SELECT * FROM {part-*} WHERE n = 54999 ORDER BY k LIMIT 10", 2 },
        .{ "SELECT * FROM {part-*} WHERE n < 0 ORDER BY k LIMIT 10", 2 },
        .{ "SELECT * FROM {part-*} WHERE name LIKE '%77' ORDER BY k, n LIMIT 10", 1 },
        .{ "SELECT * FROM {part-*} WHERE name LIKE '%nobody%' ORDER BY k, n LIMIT 10", 1 },
        .{ "SELECT * FROM {part-*} WHERE k < (SELECT max(v) FROM {sold}) ORDER BY k DESC, n LIMIT 10", 2 },
        // In a subquery, and beside a table that is read twice for another reason.
        .{ "SELECT upper(name) AS name, more + 1 AS more FROM (SELECT * FROM {part-*} ORDER BY k LIMIT 10) x WHERE more IS NOT NULL", 2 },
        .{ "SELECT x.name, y.name AS other FROM (SELECT * FROM {part-*} ORDER BY k, n LIMIT 10) x JOIN {people} y ON x.n = y.k ORDER BY x.name", 1 },
        .{ "WITH x AS (SELECT * FROM {part-*} ORDER BY k, n LIMIT 9) SELECT a.name, b.more FROM x a JOIN x b ON a.n = b.n", 2 },
        // Just few enough of the 55,000 are wanted. Then too many, or all, or everything is needed for the order, or it can
        // fail.
        .{ "SELECT * FROM {part-*} ORDER BY k LIMIT 3437", 3 },
        .{ "SELECT * FROM {part-*} ORDER BY k LIMIT 3438", null },
        .{ "SELECT * FROM {part-*} ORDER BY k", null },
        .{ "SELECT k, n FROM {part-*} ORDER BY k, n LIMIT 10", null },
        .{ "SELECT k, 100 // (n + 1) AS z FROM {part-*} ORDER BY k LIMIT 10", null },
        .{ "SELECT * FROM {places} ORDER BY k LIMIT 2", null },
    }) |case| {
        const form, const wait = case;
        errdefer std.debug.print("in {s}\n", .{form});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const sql = try files.sql(form);
        const want = try run(a, sql, .{ .usual = true });
        try t.expectEqual(null, want.placed);
        for ([_]usize{ 1, 3, 8 }) |workers| for ([_]bool{ false, true }) |little| {
            errdefer std.debug.print("{d} workers, little memory: {}\n", .{ workers, little });
            // With none left for the first attempt, the one with fixed sizes answers.
            const got = try run(a, sql, .{ .workers = workers, .memory = if (little) 32 << 20 else null, .robbed = @intFromBool(little), .after = 0 });
            try t.expectEqual(wait, got.placed);
            try t.expectEqual(@intFromBool(little), got.attempt);
            try t.expectEqualStrings(want.said, got.said);
            try t.expectEqualStrings(want.trusted, got.trusted);
        };
        // Whoever wants all rows read gets the usual form.
        const all = try run(a, sql, .{ .workers = 3, .scan_all = true });
        try t.expectEqual(null, all.placed);
        try t.expectEqualStrings(want.said, all.said);
    }
}

test "last rows: a file that says it has other rows than those it has is no way to get another answer" {
    var files: Files = undefined;
    try files.init();
    defer files.deinit();
    try writeParts(&files);
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Neither read may go by what the footers say of `more`, which is asked of nobody.
    const sql = try files.sql("SELECT * FROM {part-*} ORDER BY k, n LIMIT 10");
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = 3, .memory = null, .all_workers = true }, null, null);
    defer q.deinit();
    const claims: [15][2]i64 = @splat(.{ 1_000_000_000, 2_000_000_000 });
    const want = try run(a, sql, .{ .usual = true });
    try claim(null, a, q.plan.bound.sources[0], 3, &claims);
    var out: std.Io.Writer.Allocating = .init(a);
    var lines = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, lines.sink());
    try t.expectEqualStrings(want.said, out.written());
}

const far_group = 1000;

/// A file that is worth asking a store for twice. Gives back its column `n`.
fn writeFar(files: *Files) ![]const ?i64 {
    const a = files.arena.allocator();
    // 20 row groups with 2.5 MB of text in each, which doesn't get smaller. Many `k` are equal or NULL.
    const rows, const long = .{ 20 * far_group, 2500 };
    var prng: std.Random.DefaultPrng = .init(3);
    const r = prng.random();
    const letters = try a.alloc(u8, 1 << 20);
    for (letters) |*one| one.* = 'A' + r.uintLessThan(u8, 26) + @as(u8, 32) * r.uintLessThan(u8, 2);
    const ks = try a.alloc(?i64, rows);
    const texts = try a.alloc(?c.Text, rows);
    const ns = try a.alloc(?i64, rows);
    for (ks, texts, ns, 0..) |*k, *text, *n, i| {
        k.* = if (r.uintLessThan(u16, 5000) == 0) null else r.uintLessThan(u16, 5000);
        text.* = letters[i * (long + 1) % (letters.len - long) ..][0..long];
        n.* = @intCast(i);
    }
    try files.write("far", &.{ "k", "text", "n" }, &.{ whole, .text, whole }, .{ ks, texts, ns }, far_group);
    return ns;
}

test "last rows: a store is asked again only if that spares enough, and says what a local file says" {
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var files: Files = .{ .arena = .init(t.allocator), .tmp = tmp };
    defer files.arena.deinit();
    const a = files.arena.allocator();
    const ns = try writeFar(&files);
    const path = try std.fs.path.join(a, &.{ tmp.path, "far.parquet" });
    const bytes = try fs.readFile(a, path);
    const groups = (try @import("read/footer_tools.zig").whole(a, path)).row_groups.items;

    var server: FakeS3 = undefined;
    try server.start(t.allocator);
    defer server.deinit();
    var endpoint: [64]u8 = undefined;
    var env = [4:null]?[*:0]const u8{
        "AWS_ACCESS_KEY_ID=fake-access",
        "AWS_SECRET_ACCESS_KEY=sk",
        "AWS_REGION=us-east-1",
        try std.fmt.bufPrintSentinel(&endpoint, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{server.port}, 0),
    };
    var store: query.Transport = .{ .gpa = t.allocator, .io = t.io, .env = try @import("../core/system.zig").testEnv(&env) };
    defer store.deinit();
    try server.serveBytes("far", bytes);

    const Way = struct { sql: []const u8, far: []const u8 };
    const both = struct {
        fn of(own: std.mem.Allocator, local: []const u8, form: []const u8) !Way {
            const quoted = try std.fmt.allocPrint(own, "'{s}'", .{local});
            return .{
                .sql = try std.mem.replaceOwned(u8, own, form, "{far}", quoted),
                .far = try std.mem.replaceOwned(u8, own, form, "{far}", "'s3://bkt/far'"),
            };
        }
    }.of;
    for ([_]struct { []const u8, ?usize }{
        .{ "SELECT * FROM {far} ORDER BY k LIMIT 3", 2 },
        .{ "SELECT * FROM {far} ORDER BY k DESC LIMIT 2 OFFSET 2", 2 },
        .{ "SELECT * FROM {far} ORDER BY k NULLS FIRST LIMIT 4", 2 },
        .{ "SELECT text, n FROM {far} WHERE n >= 1500 ORDER BY k, n DESC LIMIT 3", 1 },
        .{ "SELECT * FROM {far} ORDER BY k % 3 LIMIT 5", 2 },
        // The rows may come from too many row groups, or a condition or the order leave few to look at.
        .{ "SELECT * FROM {far} ORDER BY k LIMIT 10", null },
        .{ "SELECT * FROM {far} WHERE n >= 9000 ORDER BY k LIMIT 3", null },
        .{ "SELECT * FROM {far} ORDER BY n DESC LIMIT 3", null },
    }) |case| {
        const form, const wait = case;
        errdefer std.debug.print("in {s}\n", .{form});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const own = arena.allocator();
        const way = try both(own, path, form);
        const want = try run(own, way.sql, .{ .usual = true });
        for ([_]How{
            .{ .store = &store },
            .{ .store = &store, .workers = 3, .memory = 32 << 20 },
            .{ .store = &store, .workers = 3, .scan_all = true },
        }) |how| {
            errdefer std.debug.print("{d} workers, {?d} bytes, all: {}\n", .{ how.workers, how.memory, how.scan_all });
            const before = server.get_bytes;
            const got = try run(own, way.far, how);
            try t.expectEqualStrings(want.said, got.said);
            try t.expectEqual(if (how.scan_all) null else wait, got.placed);
            if (got.placed != null) try t.expect(server.get_bytes - before < bytes.len / 3);
        }
    }

    // A text that can't be read, in a row group with none of the rows, is nobody's business, as in a local file.
    const way = try both(a, path, "SELECT * FROM {far} ORDER BY k % 5000 LIMIT 3");
    const said = (try run(a, way.sql, .{ .usual = true })).said;
    const damaged = for (0..groups.len) |g| {
        const its = ns[g * far_group ..][0..far_group];
        const wins = for (its) |n| {
            if (std.mem.indexOf(u8, said, try std.fmt.allocPrint(a, "\"n\":{d}}}", .{n.?})) != null) break true;
        } else false;
        if (!wins) break g;
    } else unreachable;
    const broken = try a.dupe(u8, bytes);
    @memset(broken[@intCast(groups[damaged].columns.items[1].meta_data.?.data_page_offset)..][0..64], 0);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "far.parquet", .data = broken });
    try server.serveVersion("far", broken, "broken");
    for ([_]struct { []const u8, ?*query.Transport }{ .{ way.sql, null }, .{ way.far, &store } }) |one| {
        try t.expectEqualStrings(said, (try run(a, one[0], .{ .store = one[1] })).said);
        try t.expect(std.meta.isError(run(a, one[0], .{ .store = one[1], .usual = true })));
    }

    try server.serveBytes("far", bytes);

    // A server that can't tell two versions apart is asked once, for all of it.
    server.get_etag = .weak;
    const once = try run(a, way.far, .{ .store = &store });
    try t.expectEqual(null, once.placed);
    try t.expectEqualStrings(said, once.said);
    server.get_etag = .always;

    // Another version once the last row is known. No row of it may get into the answer.
    var q: query.Query = undefined;
    try q.init(t.allocator, way.far, .{ .workers = 1 }, &store, null);
    defer q.deinit();
    var first: u64 = 0;
    for (groups) |g| first += @intCast(g.columns.items[0].meta_data.?.total_compressed_size);
    server.changes_after = server.get_bytes + first;
    var out: std.Io.Writer.Allocating = .init(a);
    var lines = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    try t.expectError(error.SourceChanged, q.run(t.allocator, lines.sink()));
    try t.expectEqualStrings("", out.written());
    try t.expect(server.get_bytes >= server.changes_after.?);
}

test "last rows: Azure is asked again by the same rule, for the same version" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX socket fixture");
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var files: Files = .{ .arena = .init(t.allocator), .tmp = tmp };
    defer files.arena.deinit();
    const a = files.arena.allocator();
    _ = try writeFar(&files);
    const path = try std.fs.path.join(a, &.{ tmp.path, "far.parquet" });
    var f: @import("read/azure_tests.zig").Fixture = undefined;
    try f.serve(path);
    defer f.deinit();
    const from = " FROM '{s}' ";
    inline for (.{
        .{ "SELECT *" ++ from ++ "ORDER BY k NULLS FIRST LIMIT 2 OFFSET 1", 2 },
        .{ "SELECT text" ++ from ++ "WHERE n >= 1500 ORDER BY k, n DESC LIMIT 3", 1 },
        .{ "SELECT *" ++ from ++ "ORDER BY k LIMIT 10", null },
    }) |case| {
        const form = case[0];
        const wait: ?usize = case[1];
        errdefer std.debug.print("in {s}\n", .{form});
        const want = try run(a, try std.fmt.allocPrint(a, form, .{path}), .{ .usual = true });
        const before = f.server.get_bytes;
        const far = try std.fmt.allocPrint(a, form, .{"az://ctr/obj"});
        const got = try run(a, far, .{ .store = &f.transport, .workers = 3 });
        try t.expectEqualStrings(want.said, got.said);
        try t.expectEqual(wait, got.placed);
        try t.expectEqual(wait != null, f.server.get_bytes - before < f.bytes.len / 3);
    }

    // Another version once the last row is known.
    var q: query.Query = undefined;
    const sql = "SELECT * FROM 'az://ctr/obj' ORDER BY k % 5000 LIMIT 3";
    try q.init(t.allocator, sql, .{ .workers = 1 }, &f.transport, null);
    defer q.deinit();
    var first: u64 = 0;
    for ((try @import("read/footer_tools.zig").whole(a, path)).row_groups.items) |g| {
        first += @intCast(g.columns.items[0].meta_data.?.total_compressed_size);
    }
    f.server.changes_after = f.server.get_bytes + first;
    var out: std.Io.Writer.Allocating = .init(a);
    var lines = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    try t.expectError(error.SourceChanged, q.run(t.allocator, lines.sink()));
    try t.expectEqualStrings("", out.written());
    try t.expect(f.server.get_bytes >= f.server.changes_after.?);
}
