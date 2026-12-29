//! Joins with a key that can't be worked out for some row: `CAST(a.s AS INT) = b.x` where `s` is no number. That is an
//! error only if a row of the other table is compared with that one.

const std = @import("std");
const c = @import("contract.zig");
const choose = @import("choose.zig");
const claim = @import("read/best_tests.zig").claim;
const parquet = @import("output/parquet.zig");
const last_rows_tests = @import("last_rows_tests.zig");
const query = @import("query.zig");
const scratch = @import("../test_scratch.zig");
const t = std.testing;

const fields: c.Schema = &.{
    .{ .name = "id", .meaning = .{ .int = .{} } },
    .{ .name = "g", .meaning = .{ .int = .{} } },
    .{ .name = "n", .meaning = .{ .int = .{} } },
    .{ .name = "x", .meaning = .{ .int = .{} }, .nullable = true },
    .{ .name = "s", .meaning = .text, .nullable = true },
};

/// `a` has 3000 rows, each with an `id` of its own. `s` is `x` as text, or NULL, but in every 40th row from 1010 on it
/// is no number, and there `n` is far larger than anywhere else. `b` has the other ids of `a`, three times each, and
/// `d` some of those twice. `e` is empty, and `z` is like `b` but has all ids.
const Tables = struct {
    tmp: scratch.TmpDir,
    arena: std.heap.ArenaAllocator,

    const names = "abcdez";

    fn init() !Tables {
        var tables: Tables = .{ .tmp = scratch.tmpDir(.{}), .arena = .init(t.allocator) };
        errdefer tables.deinit();
        for (names) |name| try tables.write(name);
        return tables;
    }

    fn deinit(tables: *Tables) void {
        tables.arena.deinit();
        tables.tmp.cleanup();
    }

    fn isBad(id: usize) bool {
        return id >= 1010 and id % 40 == 10;
    }

    fn write(tables: *Tables, name: u8) !void {
        const a = tables.arena.allocator();
        var rows: std.MultiArrayList(Row) = .empty;
        const times: usize = switch (name) {
            'a' => 1,
            'd' => 2,
            'e' => 0,
            else => 3,
        };
        for (0..times) |time| for (0..3000) |i| {
            // The other tables don't lie in the order of their ids.
            const id = if (name == 'a') i else i * 1007 % 3000;
            if (name != 'a' and name != 'z' and isBad(id)) continue;
            if (name == 'd' and id % 3 == 0) continue;
            const x: i64 = @intCast(id % 7 + if (name == 'a') 0 else time);
            const bad = name == 'a' and isBad(id);
            try rows.append(a, .{
                .id = @intCast(id),
                .g = @intCast(id % 50),
                .n = if (bad) 1 << 40 else @intCast(id),
                .x = x,
                .s = if (bad) "none" else if (name == 'c')
                    try std.fmt.allocPrint(a, "text {d} of time {d}", .{ id, time })
                else
                    try std.fmt.allocPrint(a, "{d}", .{x}),
                .there = id % 11 != 0,
            });
        };
        // In `c` the texts take far more room than the groups, so their rows are counted before the texts are read.
        try tables.save(name, rows, if (name == 'c') 3000 else 100);
    }

    const Row = struct { id: i64, g: i64, n: i64, x: i64, s: c.Text, there: bool };

    fn save(tables: *Tables, name: u8, rows: std.MultiArrayList(Row), group: usize) !void {
        const a = tables.arena.allocator();
        const valid = try a.alloc(u64, (rows.len + 63) / 64);
        @memset(valid, 0);
        for (rows.items(.there), 0..) |there, i| valid[i / 64] |= @as(u64, @intFromBool(there)) << @truncate(i);
        const out = try parquet.ParquetSink.init(a, fields, null);
        defer out.deinit();
        out.options.cuts.rows = group;
        const sink = out.sink();
        if (rows.len > 0) try sink.write(sink.ctx, .{ .tile = .{ .len = rows.len, .columns = &.{
            .{ .data = .{ .int = rows.items(.id) } },
            .{ .data = .{ .int = rows.items(.g) } },
            .{ .data = .{ .int = rows.items(.n) } },
            .{ .valid = valid, .data = .{ .int = rows.items(.x) } },
            .{ .valid = valid, .data = .{ .bytes = rows.items(.s) } },
        } } });
        try sink.commit(sink.ctx);
        try tables.tmp.dir.writeFile(t.io, .{ .sub_path = &.{name}, .data = out.committed });
    }

    /// `$a` stands for the file, which has that name in the query too, and `int(` for this kind of cast.
    fn sql(tables: *Tables, text: []const u8, cast: enum { CAST, TRY_CAST }) ![]const u8 {
        const a = tables.arena.allocator();
        var out = text;
        for (names) |name| {
            const path = try std.fmt.allocPrint(a, "'{s}/{c}' {c}", .{ tables.tmp.path, name, name });
            out = try std.mem.replaceOwned(u8, a, out, &.{ '$', name }, path);
        }
        out = try std.mem.replaceOwned(u8, a, out, "int(", try std.fmt.allocPrint(a, "{t}(", .{cast}));
        return out;
    }
};

const How = struct {
    workers: usize = 1,
    memory: ?usize = null,
    mode: c.Sink.Mode = .resumable,
    lie: ?Lie = null,
};

/// The footers of the table with this name say something false of one column. The plan is made before that.
const Lie = struct {
    table: u8,
    column: usize,
    claims: []const [2]i64,

    fn tell(lie: Lie, q: *query.Query) !void {
        for (q.bound.sources) |source| if (std.mem.endsWith(u8, source.paths[0], &.{ '/', lie.table })) {
            try claim(null, q.arena.allocator(), source, lie.column, lie.claims);
        };
    }
};

const Ran = struct {
    rows: []const u8,
    /// Whether only pairs of rows were asked for what can fail.
    on_pairs: bool,
};

fn run(sql: []const u8, how: How) !Ran {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = how.workers, .all_workers = true, .memory = how.memory }, null, null);
    defer q.deinit();
    if (how.lie) |lie| try lie.tell(&q);
    var out: std.Io.Writer.Allocating = .init(t.allocator);
    errdefer out.deinit();
    var text = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    var buffer: [64]u8 = undefined;
    var rechecked: query.recheck.Writer = .init(&out.writer, &buffer);
    if (how.mode == .rechecked) text.rechecked = &rechecked;
    var sink = text.sink();
    var staged: Staged = .{ .out = &out, .inner = sink };
    if (how.mode == .staged) sink = staged.sink() else sink.mode = how.mode;
    const by = q.plan.attempts[try q.run(t.allocator, sink)];
    return .{ .rows = try out.toOwnedSlice(), .on_pairs = by.on_pairs };
}

/// Throws away what an attempt that failed has written.
const Staged = struct {
    out: *std.Io.Writer.Allocating,
    inner: c.Sink,
    /// The first commit fails like this, as if it were a row that did.
    fails: ?anyerror = null,
    commits: usize = 0,

    fn sink(s: *Staged) c.Sink {
        return .{ .ctx = s, .mode = .staged, .write = write, .commit = commit, .abort = abort };
    }
    fn write(ctx: *anyopaque, offer: c.Offer) !void {
        const s: *Staged = @ptrCast(@alignCast(ctx));
        return s.inner.write(s.inner.ctx, offer);
    }
    fn commit(ctx: *anyopaque) !void {
        const s: *Staged = @ptrCast(@alignCast(ctx));
        s.commits += 1;
        if (s.commits == 1) if (s.fails) |err| return err;
        return s.inner.commit(s.inner.ctx);
    }
    fn abort(ctx: *anyopaque) void {
        const s: *Staged = @ptrCast(@alignCast(ctx));
        s.inner.abort(s.inner.ctx);
        s.out.clearRetainingCapacity();
    }
};

const sinks = [_]c.Sink.Mode{ .resumable, .rechecked, .staged, .irreversible };

/// The join that most of these are about, and the condition by itself.
const joined = " FROM $a JOIN $b ON a.id = b.id AND int(a.s AS INT) = b.x ";
const same = "int(a.s AS INT) = b.x";

/// `$c` lacks the bad rows, so its largest groups are none that those are in. Each of them has 180 rows.
const largest = " FROM $a JOIN (SELECT g, count(*) AS n, count(DISTINCT s) AS d FROM $c GROUP BY g " ++
    "ORDER BY n DESC LIMIT 10) l ON a.g = l.g AND int(a.s AS INT) * 0 + 180 = l.n ";

const first_limit = "int(a.s AS INT) <= z.x WHERE a.id >= 1003 LIMIT 3";

test "on pairs: a row that nobody is compared with is no error, whatever the workers, the limit and the output" {
    var tables: Tables = try .init();
    defer tables.deinit();
    // By what the first plan already does right.
    const Case = struct { enum { needs_pairs, any }, []const u8 };
    for ([_]Case{
        .{ .needs_pairs, "SELECT a.id, b.x, b.n" ++ joined },
        .{ .needs_pairs, "SELECT a.id, b.x, b.n FROM $a JOIN $b ON b.x = int(a.s AS INT) AND a.id = b.id" },
        .{ .needs_pairs, "SELECT a.id, b.x, b.n FROM $b JOIN $a ON " ++ same ++ " AND a.id = b.id" },
        .{ .needs_pairs, "SELECT a.id, b.x, b.n FROM $a, $b WHERE a.id = b.id AND " ++ same },
        .{ .needs_pairs, "SELECT a.id, b.x FROM $a LEFT JOIN $b ON a.id = b.id AND " ++ same },
        .{ .needs_pairs, "SELECT a.id, b.id AS i, b.x FROM $b LEFT JOIN $a ON a.id = b.id AND " ++ same },
        // Rows find several others in two tables, and their order goes by which one is asked first.
        .{ .needs_pairs, "SELECT a.id, b.x, d.x AS y FROM $a JOIN $b ON a.id = b.id JOIN $d " ++
            "ON d.id = b.id AND int(a.s AS INT) <= d.x AND int(a.s AS INT) + 1 = d.x" },
        .{ .needs_pairs, "SELECT a.id, b.x, d.x AS y FROM $a JOIN $d ON a.id = d.id JOIN $b " ++
            "ON d.id = b.id AND " ++ same },
        .{ .needs_pairs, "SELECT d.id, b.x, a.n FROM $d JOIN $a ON int(a.s AS INT) = d.x AND a.id = d.id " ++
            "JOIN $b ON a.id = b.id" },
        .{ .needs_pairs, "SELECT a.id, d.x, b.x AS y FROM $a JOIN $d ON a.id = d.id LEFT JOIN $b " ++
            "ON b.id = a.id AND " ++ same },
        .{ .needs_pairs, "SELECT a.id FROM $a WHERE EXISTS (SELECT 1 FROM $b WHERE a.id = b.id AND " ++ same ++ ")" },
        // Here the held side has the bad rows, and the reader of the other one could ask for the keys.
        .{ .needs_pairs, "SELECT b.id FROM $b WHERE EXISTS (SELECT 1 FROM $a WHERE a.id = b.id AND " ++ same ++ ")" },
        .{ .needs_pairs, "SELECT a.id FROM $a WHERE NOT EXISTS (SELECT 1 FROM $b " ++
            "WHERE a.id = b.id AND int(a.s AS INT) + 1 = b.x)" },
        // What can't fail is asked first, wherever it stands.
        .{ .needs_pairs, "SELECT a.id, b.id AS i FROM $a JOIN $b " ++
            "ON a.g = b.g AND int(a.s AS INT) + 1 = b.x AND a.n < b.n" },
        // Of two keys that can fail the first stays one.
        .{ .needs_pairs, "SELECT a.id, b.id AS i FROM $a JOIN $b ON a.id + 2500 = b.id AND " ++ same },
        // A semi join with few rows, which could be asked before the others. That must not be in one form only.
        .{ .any, "SELECT count(*) AS c, sum(b.n) AS n FROM $a JOIN $b ON b.id = a.id AND a.x = int(b.s AS INT) " ++
            "JOIN $d ON d.id = a.x WHERE EXISTS (SELECT 1 FROM $z WHERE z.id = a.id AND int(z.s AS INT) = z.x " ++
            "AND z.n < 50)" },
        // Above the join, beside it and in a subquery.
        .{ .needs_pairs, "SELECT a.g, count(*) AS n, sum(b.x) AS x" ++ joined ++
            "GROUP BY a.g ORDER BY n DESC, a.g LIMIT 7" },
        .{ .needs_pairs, "SELECT a.id, b.s" ++ joined ++ "ORDER BY a.n DESC, b.n LIMIT 9" },
        .{ .needs_pairs, "SELECT d.id FROM $d WHERE d.n < (SELECT count(*) / 5" ++ joined ++ ")" },
        .{ .needs_pairs, "SELECT id FROM $d UNION ALL SELECT a.id" ++ joined },
        .{ .needs_pairs, "SELECT a.id, l.g, l.n, l.d" ++ largest },
        // Without a row on the other side there is nothing to compare at all, whichever side that is.
        .{ .any, "SELECT a.id FROM $a JOIN $e ON int(a.s AS INT) = e.x" },
        .{ .any, "SELECT a.id FROM $e JOIN $a ON int(a.s AS INT) = e.x" },
        .{ .any, "SELECT a.id, e.x FROM $a LEFT JOIN $e ON int(a.s AS INT) = e.x" },
        .{ .any, "SELECT a.id, e.x FROM $e LEFT JOIN $a ON int(a.s AS INT) = e.x" },
        .{ .any, "SELECT a.id FROM $a JOIN $b ON " ++ same ++ " WHERE b.n < 0" },
        .{ .any, "SELECT a.id FROM $b JOIN $a ON " ++ same ++ " WHERE b.n < 0" },
        .{ .any, "SELECT a.id FROM $b LEFT JOIN $a ON " ++ same ++ " WHERE b.n < 0" },
        // The bad rows are dropped, but by a condition that can fail itself.
        .{ .needs_pairs, "SELECT count(*) AS c, sum(b.n) AS n FROM $a JOIN $b ON " ++ same ++ " WHERE a.n + 1 < 5000" },
        .{ .needs_pairs, "SELECT count(*) AS c, sum(b.n) AS n FROM $b JOIN $a ON " ++ same ++ " WHERE a.n + 1 < 5000" },
        .{ .needs_pairs, "SELECT count(*) AS c, sum(b.n) AS n FROM $a LEFT JOIN $b ON " ++ same ++
            " WHERE a.n + 1 < 5000" },
        .{ .needs_pairs, "SELECT a.id, d.n FROM $a JOIN $d ON a.id = d.id JOIN $z ON a.id = z.id AND " ++
            "int(a.s AS INT) = z.x WHERE a.n + 1 < 5000 AND d.g < 40" },
        .{ .needs_pairs, "SELECT a.id, z.x FROM $a JOIN $z ON a.id = z.id AND int(a.s AS INT) < z.x " ++
            "WHERE a.n + 1 < 5000" },
        .{ .any, "SELECT a.id FROM $a WHERE a.n + 1 < 5000 AND EXISTS (SELECT 1 FROM $z WHERE int(a.s AS INT) = z.x)" },
        // This one also lets rows through that nobody was found for, so it can't be asked of `b` before.
        .{ .needs_pairs, "SELECT a.id, b.n FROM $a LEFT JOIN $b ON a.id = b.id AND " ++ same ++
            " WHERE coalesce(b.n, 0) + 1 < 700" },
        // No row of the other side is left, and the footers can't say so.
        .{ .any, "SELECT a.id FROM $a JOIN $b ON " ++ same ++ " WHERE b.n * 2 < b.n" },
        .{ .any, "SELECT a.id FROM $b JOIN $a ON " ++ same ++ " WHERE b.n * 2 < b.n" },
        .{ .any, "SELECT a.id FROM $b LEFT JOIN $a ON " ++ same ++ " WHERE b.n * 2 < b.n" },
        .{ .any, "SELECT b.id FROM $b WHERE b.n * 2 < b.n AND EXISTS (SELECT 1 FROM $a WHERE " ++ same ++ ")" },
        .{ .any, "SELECT a.id FROM $a WHERE int(a.s AS INT) IN (SELECT x FROM $e)" },
        .{ .any, "SELECT a.id FROM $a WHERE int(a.s AS INT) NOT IN (SELECT x FROM $e)" },
        .{ .any, "SELECT a.id FROM $a WHERE NOT EXISTS (SELECT 1 FROM $e WHERE int(a.s AS INT) = e.x)" },
        // So it is if any table of several has none, wherever that one stands.
        .{ .any, "SELECT a.id FROM $a JOIN $e ON a.id = e.id JOIN $b ON " ++ same },
        .{ .any, "SELECT a.id FROM $a JOIN $b ON " ++ same ++ " JOIN $e ON b.id = e.id" },
        .{ .any, "SELECT a.id FROM $a JOIN $b ON " ++ same ++ " JOIN $d ON b.id = d.id WHERE d.n < 0" },
        .{ .any, "SELECT a.id FROM $d JOIN $b ON d.id = b.id JOIN $a ON int(a.s AS INT) = d.x WHERE b.n < 0" },
        .{ .any, "SELECT a.id FROM $a JOIN $b ON " ++ same ++
            " WHERE EXISTS (SELECT 1 FROM $e WHERE e.id = a.id)" },
        .{ .any, "SELECT a.id, b.x FROM $a LEFT JOIN $e ON a.id = e.id AND int(a.s AS INT) = e.x " ++
            "JOIN $b ON a.id = b.id AND b.g < 3" },
        // Row 1010 has a partner, but the limit is met by rows of the same tile that come before.
        .{ .any, "SELECT a.id, d.id AS i FROM $a LEFT JOIN $d ON int(a.s AS INT) = d.x AND d.id < 100 " ++
            "WHERE a.id >= 1003 LIMIT 3" },
        .{ .any, "SELECT a.id, z.n FROM $a JOIN (SELECT * FROM $z WHERE id < 1050 ORDER BY id DESC LIMIT 200) z " ++
            "ON a.id = z.id AND " ++ first_limit },
        .{ .any, "SELECT a.id, z.n FROM $a LEFT JOIN $z ON a.id = z.id AND z.id < 1050 AND " ++ first_limit },
        .{ .any, "SELECT a.id, z.n, d.n AS m FROM $a JOIN $z ON a.id = z.id AND int(a.s AS INT) = z.x " ++
            "JOIN $d ON int(a.s AS INT) = d.x WHERE a.id >= 1003 AND z.id < 1050 AND d.id < 100 LIMIT 3" },
        .{ .any, "SELECT a.id FROM $a WHERE a.id >= 1003 AND EXISTS (SELECT 1 FROM $d " ++
            "WHERE int(a.s AS INT) = d.x) LIMIT 3" },
        .{ .any, "SELECT a.id FROM $a WHERE a.id >= 1003 AND NOT EXISTS (SELECT 1 FROM $z " ++
            "WHERE a.id = z.id AND z.id < 1050 AND int(a.s AS INT) = z.x + 1) LIMIT 3" },
    }) |case| {
        const needs, const text = case;
        errdefer std.debug.print("{s}\n", .{text});
        // A value that can't be worked out is NULL there, and equals none.
        const want = try run(try tables.sql(text, .TRY_CAST), .{});
        defer t.allocator.free(want.rows);
        try t.expect(!want.on_pairs);
        const from = try tables.sql(text, .CAST);
        for ([_]usize{ 1, 3, 8 }, [_][]const ?usize{
            &.{null},
            &.{ 200 << 10, 500 << 10, 1 << 20, 3 << 20, 16 << 20, null },
            &.{ 8 << 20, null },
        }) |workers, limits| for (sinks) |mode| {
            // Whatever can be answered at one limit can be at each higher one.
            var enough = false;
            for (limits) |memory| {
                const how: How = .{ .workers = workers, .memory = memory, .mode = mode };
                errdefer std.debug.print("{}\n", .{how});
                const got = run(from, how) catch |err| {
                    try t.expectEqual(error.ExceededMemoryBudget, err);
                    try t.expect(!enough);
                    continue;
                };
                defer t.allocator.free(got.rows);
                enough = true;
                try t.expectEqualStrings(want.rows, got.rows);
                if (needs == .needs_pairs) try t.expect(got.on_pairs);
            }
            try t.expect(enough);
        };
    }
}

test "on pairs: a row that is compared with another one is an error" {
    var tables: Tables = try .init();
    defer tables.deinit();
    for ([_][]const u8{
        "SELECT a.id FROM $a JOIN $z ON a.id = z.id AND CAST(a.s AS INT) = z.x",
        "SELECT a.id FROM $z JOIN $a ON CAST(a.s AS INT) = z.x AND a.id = z.id",
        "SELECT a.id FROM $a LEFT JOIN $z ON a.id = z.id AND CAST(a.s AS INT) = z.x",
        "SELECT a.id FROM $z LEFT JOIN $a ON a.id = z.id AND CAST(a.s AS INT) = z.x",
        "SELECT a.id FROM $a JOIN $z ON a.id = z.id JOIN $d ON d.g = a.g AND CAST(a.s AS INT) = d.x",
        "SELECT a.id FROM $a WHERE EXISTS (SELECT 1 FROM $z WHERE a.id = z.id AND CAST(a.s AS INT) = z.x)",
        "SELECT a.id FROM $a JOIN $b ON CAST(a.s AS INT) = b.x",
        "SELECT a.id FROM $b JOIN $a ON CAST(a.s AS INT) = b.x",
        "SELECT a.id FROM $a LEFT JOIN $b ON CAST(a.s AS INT) = b.x",
        "SELECT b.id FROM $b LEFT JOIN $a ON CAST(a.s AS INT) = b.x",
        "SELECT a.id FROM $a WHERE CAST(a.s AS INT) IN (SELECT x FROM $b)",
        "SELECT b.id FROM $b WHERE b.x IN (SELECT CAST(s AS INT) FROM $a)",
        "SELECT b.id FROM $b WHERE b.x NOT IN (SELECT CAST(s AS INT) FROM $a)",
        // No row before the one that fails has a key that is wanted here.
        "SELECT a.id FROM $b JOIN $a ON CAST(a.s AS INT) = b.n WHERE b.n > 100",
        "SELECT b.id FROM $b WHERE b.n > 100 AND b.n IN (SELECT CAST(s AS INT) FROM $a)",
        // And here the footers alone would leave out all that is read, if those were all the keys.
        "SELECT q.id FROM (SELECT * FROM $a) q JOIN $a ON CAST(a.s AS INT) = q.n WHERE q.n > 100",
        "SELECT q.id FROM (SELECT * FROM $a) q WHERE q.n > 100 " ++
            "AND EXISTS (SELECT 1 FROM $a WHERE CAST(a.s AS INT) = q.n)",
        // What stands above the join is asked about every row that the join leaves.
        "SELECT 1 // (b.x - 3) AS q FROM $a JOIN $b ON a.id = b.id AND CAST(a.s AS INT) = b.x",
    }) |text| {
        const from = try tables.sql(text, .CAST);
        errdefer std.debug.print("{s}\n", .{text});
        for ([_]usize{ 1, 3, 8 }) |workers| for (sinks) |mode| for ([_]?usize{ null, 16 << 20 }) |memory| {
            const how: How = .{ .workers = workers, .memory = memory, .mode = mode };
            errdefer std.debug.print("{}\n", .{how});
            if (run(from, how)) |got| {
                t.allocator.free(got.rows);
                return error.NoError;
            } else |err| try t.expect(err == error.ConversionInvalid or err == error.DivisionByZero);
        };
    }
}

test "on pairs: whatever goes before leads there, also when rows are out" {
    var tables: Tables = try .init();
    defer tables.deinit();
    for ([_][]const u8{
        "SELECT a.id" ++ joined,
        // By itself the subquery would be answered from its first keys, or from its largest groups.
        "SELECT a.id FROM (SELECT id, s FROM $a GROUP BY id, s ORDER BY id LIMIT 5) a " ++
            "JOIN $b ON a.id = b.id AND " ++ same,
        "SELECT a.id FROM (SELECT id, s, count(*) AS n FROM $a GROUP BY id, s ORDER BY n DESC LIMIT 5) a " ++
            "JOIN $b ON a.id = b.id AND " ++ same,
        // And here from its largest groups, once their rows are counted.
        "SELECT a.id, l.d" ++ largest,
        // By size `d` would come before `b`, and only the key that can fail connects it with `a`.
        "SELECT a.id FROM $a JOIN (SELECT * FROM $b ORDER BY id LIMIT 500) b ON a.id = b.id " ++
            "JOIN (SELECT * FROM $d ORDER BY id LIMIT 400) d ON d.id = b.id AND int(a.s AS INT) = d.n",
    }) |text| {
        errdefer std.debug.print("{s}\n", .{text});
        for ([_]?usize{ null, 16 << 20 }) |memory| for ([_]usize{ 1, 8 }) |workers| {
            var q: query.Query = undefined;
            const how: choose.Settings = .{ .workers = workers, .all_workers = true, .memory = memory };
            try q.init(t.allocator, try tables.sql(text, .CAST), how, null, null);
            defer q.deinit();
            const attempts = q.plan.attempts;
            const counts_first = for (attempts[0].steps) |step| {
                if (step.op == .group and step.op.group.loop == .candidates) break true;
            } else false;
            try t.expectEqual(std.mem.endsWith(u8, text, largest), counts_first);
            for (attempts) |one| {
                if (one.on_pairs) break;
                var leads: std.EnumSet(c.Reason) = .empty;
                for (one.edges) |edge| if (edge.same_rows) {
                    leads.insert(edge.reason);
                    if (edge.reason == .fault) try t.expect(attempts[edge.target].on_pairs);
                };
                try t.expect(leads.contains(.fault));
                // With one worker and no limit no attempt has fixed sizes.
                try t.expect(leads.contains(.capacity) or (workers == 1 and memory == null));
            } else return error.NoSuchForm;
            // Each table there has a key that connects it with those before.
            for (attempts) |one| if (one.on_pairs) for (one.steps) |step| switch (step.op) {
                .build => |build| try t.expect(build.key_slots.len > 0),
                else => {},
            };
        };
    }
}

test "on pairs: what fails outside of a join is no reason to go there, and fails there too" {
    var tables: Tables = try .init();
    defer tables.deinit();
    // The first two are asked about a row in vain if the form for pairs asks them before the join.
    const found = " FROM $a JOIN $b ON a.id = b.id AND a.n + 1 = b.n + 1 ";
    const Case = struct { []const u8, ?anyerror };
    for ([_]Case{
        .{ "SELECT a.id" ++ found ++ "WHERE 1 // (a.id - 1010) < 9", null },
        .{ "SELECT a.id" ++ found ++ "WHERE CAST(a.s AS INT) >= 0", null },
        .{ "SELECT a.id" ++ found ++ "WHERE 1 // (a.id - 11) < 9", error.DivisionByZero },
        .{ "SELECT 1 // (a.id - 11) AS q" ++ found, error.DivisionByZero },
        // `e` is empty, but what a subquery asks for itself has to be asked.
        .{ "SELECT q.id FROM (SELECT id, n FROM $a WHERE 1 // (id - 1010) < 9) q " ++
            "JOIN $e ON q.id = e.id AND q.n + 1 = e.n + 1", error.DivisionByZero },
        // The same where the read can't ask it.
        .{ "SELECT q.id FROM (SELECT id, n FROM (SELECT id, n, id + 1 AS m FROM $a) WHERE 1 // (m - 1011) < 9) q " ++
            "JOIN $e ON q.id = e.id AND q.n + 1 = e.n + 1", error.DivisionByZero },
        // No row of `z` has a partner in the subquery. If a read could ask for that first, the joins would get no row.
        .{ "SELECT z.id FROM $z JOIN $a ON a.id = z.id AND CAST(a.s AS INT) = z.x JOIN (SELECT id AS k FROM $a) q " ++
            "ON q.k = z.id WHERE z.n IN (SELECT n FROM $a WHERE n > 5000)", error.ConversionInvalid },
        .{ "SELECT z.id FROM $z JOIN $a ON a.id = z.id AND CAST(a.s AS INT) = z.x JOIN (SELECT id AS k FROM $a) q " ++
            "ON q.k = z.id WHERE EXISTS (SELECT 1 FROM $a WHERE a.n > 5000 AND a.n = z.n AND a.x = z.x)", error.ConversionInvalid },
        // A key has failed in the held table before that, and nobody asks for one. The rest of it is read all the same.
        .{ "SELECT e.id FROM $e LEFT JOIN (SELECT * FROM $a WHERE 1 // (id - 2990) < 9) q " ++
            "ON CAST(q.s AS INT) = e.x", error.DivisionByZero },
        .{ "SELECT e.id FROM $e LEFT JOIN (SELECT * FROM $a WHERE 1 // (id - 2990) < 9) q " ++
            "ON CAST(q.s AS INT) = e.x AND q.id = e.id", error.DivisionByZero },
        // Where the equalities are keys, the rest is only asked about pairs that have them all.
        .{ "SELECT a.id FROM $a JOIN $b ON a.id = b.id AND 1 // (a.id - 11) < b.g + 9 AND a.n + 1 = b.n + 2", null },
        .{ "SELECT a.id FROM $a JOIN $b ON a.id = b.id AND a.n + 1 = b.n + 2 " ++
            "LEFT JOIN $d ON d.id = a.id AND 1 // (d.id - 11) < a.n", null },
        .{ "SELECT a.id, b.x FROM $a LEFT JOIN $b ON a.id = b.id AND 1 // (b.id - 11) < a.n AND a.n + 1 = b.n + 2", null },
        // Of two conditions above a join, the later one drops the row before the join that the first one fails on.
        .{ "SELECT a.id FROM $a WHERE EXISTS (SELECT 1 FROM $b WHERE a.id = b.id AND a.n + 1 = b.n + 1) " ++
            "AND 1 // (a.id - 11) < 9 AND a.n + 1 < 5", null },
        .{ "SELECT q.id FROM (SELECT * FROM (SELECT a.id, a.n FROM $a LEFT JOIN $b ON a.id = b.id AND a.n + 1 = b.n + 1) " ++
            "WHERE 1 // (id - 11) < 9) q WHERE q.n + 1 < 5", error.DivisionByZero },
    }) |case| {
        const text, const wanted = case;
        errdefer std.debug.print("{s}\n", .{text});
        const sql = try tables.sql(text, .CAST);
        var first: ?[]const u8 = null;
        defer if (first) |rows| t.allocator.free(rows);
        for ([_]usize{ 1, 3 }) |workers| for (sinks) |mode| for ([_]?usize{ null, 16 << 20 }) |memory| {
            const how: How = .{ .workers = workers, .memory = memory, .mode = mode };
            errdefer std.debug.print("{}\n", .{how});
            const got = run(sql, how) catch |err| {
                try t.expectEqual(wanted orelse return err, err);
                continue;
            };
            errdefer t.allocator.free(got.rows);
            try t.expectEqual(null, wanted);
            if (first) |rows| {
                try t.expectEqualStrings(rows, got.rows);
                t.allocator.free(got.rows);
            } else first = got.rows;
        };
    }
}

test "on pairs: a value that can't be read is an error for every output" {
    var tables: Tables = try .init();
    defer tables.deinit();
    const a = tables.arena.allocator();
    // In the first file `v` is a whole number that no DOUBLE is, and the second one says that it is a DOUBLE.
    try tables.tmp.dir.createDir(t.io, "drift", .default_dir);
    const id: c.Field = .{ .name = "id", .meaning = .{ .int = .{} } };
    const values = [_]c.Column{
        .{ .data = .{ .int = &.{(1 << 53) + 1} } },
        .{ .data = .{ .double = &.{1.0} } },
    };
    for (values, [_]c.Meaning{ .{ .int = .{} }, .{ .float = .f64 } }, 1..) |value, meaning, i| {
        const out = try parquet.ParquetSink.init(a, &.{ id, .{ .name = "v", .meaning = meaning } }, null);
        defer out.deinit();
        const sink = out.sink();
        const ids: c.Column = .{ .data = .{ .int = &.{@intCast(i)} } };
        try sink.write(sink.ctx, .{ .tile = .{ .len = 1, .columns = &.{ ids, value } } });
        try sink.commit(sink.ctx);
        const name = try std.fmt.allocPrint(a, "drift/{d}.parquet", .{i});
        try tables.tmp.dir.writeFile(t.io, .{ .sub_path = name, .data = out.committed });
    }
    const drift = try std.fmt.allocPrint(a, " FROM '{s}/drift/*.parquet' q ", .{tables.tmp.path});
    for ([_][]const u8{
        // Nothing is held, so no row could be compared with any.
        "JOIN $e ON q.id = e.id AND q.id + 1 = e.n",
        // The condition would drop the row, but the form on pairs has to read what the usual one does.
        "JOIN $b ON q.id = b.id AND q.id + 1 = b.n + 1 WHERE q.id + 1 > 2",
        "JOIN $b ON q.id = b.id AND q.id + 1 = b.n + 1 WHERE q.id + 1 > 2 AND q.id IN (SELECT id FROM $d WHERE id > 1)",
    }) |rest| {
        errdefer std.debug.print("{s}\n", .{rest});
        const text = try std.mem.concat(a, u8, &.{ "SELECT q.v", drift, rest });
        const sql = try tables.sql(text, .CAST);
        for ([_]usize{ 1, 3 }) |workers| for (sinks) |mode| for ([_]?usize{ null, 16 << 20 }) |memory| {
            const how: How = .{ .workers = workers, .memory = memory, .mode = mode };
            errdefer std.debug.print("{}\n", .{how});
            const got = run(sql, how) catch |err| {
                try t.expectEqual(error.IntegerNotDouble, err);
                continue;
            };
            t.allocator.free(got.rows);
            return error.ReadAll;
        };
    }
}

test "on pairs: an output that fails like a row is not begun again" {
    var tables: Tables = try .init();
    defer tables.deinit();
    const sql = try tables.sql("SELECT a.id FROM $a JOIN $b ON a.id = b.id AND a.n + 1 = b.n + 1", .CAST);
    for ([_]?usize{ null, 16 << 20 }) |memory| {
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 1, .memory = memory }, null, null);
        defer q.deinit();
        try t.expect(q.bound.on_pairs != null);
        var out: std.Io.Writer.Allocating = .init(t.allocator);
        defer out.deinit();
        var text = query.jsonl.Sink.init(q.schema(), &out.writer, null);
        var staged: Staged = .{ .out = &out, .inner = text.sink(), .fails = error.DecimalOverflow };
        try t.expectError(error.DecimalOverflow, q.run(t.allocator, staged.sink()));
        try t.expectEqual(1, staged.commits);
    }
}

/// Queries made of parts that fail on some rows, on small tables.
const Random = struct {
    r: std.Random,
    a: std.mem.Allocator,
    tables: *Tables,

    const names = "abcd";

    fn pick(x: Random, of: []const []const u8) []const u8 {
        return of[x.r.uintLessThan(usize, of.len)];
    }

    fn odds(x: Random, percent: usize) bool {
        return x.r.uintLessThan(usize, 100) < percent;
    }

    fn save(x: Random) !void {
        for (names) |name| {
            var rows: std.MultiArrayList(Tables.Row) = .empty;
            const n = ([_]usize{ 0, 1, 12, 30, 60 })[x.r.uintLessThan(usize, 5)];
            const bad = x.odds(60);
            for (0..n) |i| {
                const id: i64 = @intCast(if (x.odds(80)) i else x.r.uintLessThan(usize, n));
                const v = @rem(id, 7);
                const fails = bad and x.odds(8);
                try rows.append(x.a, .{
                    .id = id,
                    .g = @rem(id, 10),
                    .n = if (fails) std.math.maxInt(i64) else id,
                    .x = v,
                    .s = if (fails) "none" else try std.fmt.allocPrint(x.a, "{d}", .{v}),
                    .there = x.odds(95),
                });
            }
            try x.tables.save(name, rows, 8);
        }
    }

    /// Mostly of a few numbers that some row has, but seldom one in that row group.
    fn lie(x: Random) !Lie {
        const claims = try x.a.alloc([2]i64, 8);
        for (claims) |*one| {
            const from: i64 = x.r.uintLessThan(u8, 12);
            one.* = .{ from, from + x.r.uintLessThan(u8, 3) };
        }
        return .{ .table = names[x.r.uintLessThan(usize, 4)], .column = x.r.uintLessThan(usize, 4), .claims = claims };
    }

    /// `text` with `L` and `R` for the names of two tables, and `K` for a number that some `id` has.
    fn on(x: Random, text: []const u8, left: u8, right: u8) ![]const u8 {
        const k = try std.fmt.allocPrint(x.a, "{d}", .{x.r.uintLessThan(usize, 60)});
        var out = try std.mem.replaceOwned(u8, x.a, text, "L.", &.{ left, '.' });
        out = try std.mem.replaceOwned(u8, x.a, out, "R.", &.{ right, '.' });
        return std.mem.replaceOwned(u8, x.a, out, "K", k);
    }

    fn sql(x: Random) ![]const u8 {
        var out: std.ArrayList(u8) = .empty;
        const n = 2 + x.r.uintLessThan(usize, 3);
        const keys: []const []const u8 = &.{
            "L.id = R.id",
            "L.id = R.id",
            "L.g = R.g",
            "R.x = L.x",
            "CAST(L.s AS INT) = R.x",
            "L.x = CAST(R.s AS INT)",
            "L.n + 1 = R.n + 1",
            "1 // (L.id - K) = R.g",
            "R.g = 9 // (R.id - K) + L.g",
        };
        const rest: []const []const u8 = &.{
            "L.g < R.g", "1 // (R.id - K) < L.g", "L.n + R.n < 60", "L.n + 1 < 50",
        };
        const shown = x.pick(&.{
            "a.id, b.id AS j, b.n AS m",    "a.id, b.x AS y",
            "count(*) AS n, sum(b.g) AS s", "1 // (a.id - K) AS q",
            "DISTINCT a.g AS id",           "DISTINCT a.g, 1 // (b.id - K) AS q",
        });
        try out.print(x.a, "SELECT {s} FROM ", .{try x.on(shown, 'a', 'b')});
        for (names[0..n], 0..) |name, i| {
            if (i > 0) try out.appendSlice(x.a, x.pick(&.{ " JOIN ", " JOIN ", " LEFT JOIN " }));
            try out.print(x.a, "{s}", .{if (x.odds(85))
                try std.fmt.allocPrint(x.a, "'{s}/{c}' {c}", .{ x.tables.tmp.path, name, name })
            else
                try std.fmt.allocPrint(
                    x.a,
                    "(SELECT * FROM '{s}/{c}' WHERE 1 // (id - {d}) < 9) {c}",
                    .{ x.tables.tmp.path, name, x.r.uintLessThan(usize, 60), name },
                )});
            if (i == 0) continue;
            for (0..1 + x.r.uintLessThan(usize, 3)) |k| {
                const other = names[x.r.uintLessThan(usize, i)];
                const text = x.pick(if (k > 0 and x.odds(30)) rest else keys);
                try out.print(x.a, " {s} {s}", .{ if (k == 0) "ON" else "AND", try x.on(text, other, name) });
            }
        }
        const wheres: []const []const u8 = &.{
            "L.n + 1 < 50",   "CAST(L.s AS INT) >= 0", "L.id < 20", "1 // (L.id - K) < 9",
            "L.n + R.n < 70", "L.g <> 3",
        };
        const conditions = x.r.uintLessThan(usize, 3);
        for (0..conditions) |k| {
            const l, const r = .{ names[x.r.uintLessThan(usize, n)], names[x.r.uintLessThan(usize, n)] };
            try out.print(x.a, " {s} {s}", .{ if (k == 0) "WHERE" else "AND", try x.on(x.pick(wheres), l, r) });
        }
        if (x.odds(20)) {
            const from = names[x.r.uintLessThan(usize, names.len)];
            try out.print(x.a, " {s} {s}EXISTS (SELECT 1 FROM '{s}/{c}' e WHERE", .{
                if (conditions > 0) "AND" else "WHERE",
                x.pick(&.{ "", "NOT " }),
                x.tables.tmp.path,
                from,
            });
            for (0..1 + x.r.uintLessThan(usize, 3)) |k| {
                const text = x.pick(if (k > 0 and x.odds(50)) rest else keys);
                const other = names[x.r.uintLessThan(usize, n)];
                try out.print(x.a, "{s} {s}", .{ if (k == 0) "" else " AND", try x.on(text, other, 'e') });
            }
            try out.appendSlice(x.a, ")");
        }
        const ends: []const []const u8 = &.{ "", "", " LIMIT 3", " ORDER BY a.g DESC LIMIT 5" };
        if (std.mem.startsWith(u8, shown, "a.id")) try out.appendSlice(x.a, x.pick(ends));
        if (std.mem.startsWith(u8, shown, "DISTINCT")) try out.appendSlice(x.a, x.pick(ends[1..3]));
        return out.items;
    }
};

/// Whether this query has an answer. Each output says the same about it, with one and with several workers: the same rows,
/// or some error.
fn sameForAll(sql: []const u8, lie: ?Lie) !bool {
    var first: ?(anyerror![]const u8) = null;
    defer if (first) |said| if (said) |rows| t.allocator.free(rows) else |_| {};
    for ([_]usize{ 1, 3 }) |workers| for (sinks) |mode| for ([_]?usize{ null, 16 << 20 }) |memory| {
        const how: How = .{ .workers = workers, .memory = memory, .mode = mode, .lie = lie };
        errdefer std.debug.print("{d} workers, {?d} bytes, {t}\n", .{ workers, memory, mode });
        const said: anyerror![]const u8 = if (run(sql, how)) |got| got.rows else |err| err;
        const before = first orelse {
            first = said;
            continue;
        };
        // Which error it is may depend on the form, but not whether there is one.
        if (said) |rows| {
            defer t.allocator.free(rows);
            try t.expectEqualStrings(try before, rows);
        } else |err| if (before) |_| return err else |_| {}
    };
    return if (first.?) |_| true else |_| false;
}

test "on pairs: of the many others that a row is compared with, those before a bad one can be enough" {
    var answered: usize = 0;
    var tried: usize = 0;
    for (0..8) |seed| {
        var tables: Tables = .{ .tmp = scratch.tmpDir(.{}), .arena = .init(t.allocator) };
        defer tables.deinit();
        const a = tables.arena.allocator();
        var from: std.Random.DefaultPrng = .init(seed);
        const r = from.random();
        const one: Tables.Row = .{ .id = 1, .g = 0, .n = 1, .x = 1, .s = "1", .there = true };
        var few: std.MultiArrayList(Tables.Row) = .empty;
        for (0..1 + seed % 3) |g| {
            var row = one;
            row.g = @intCast(g);
            try few.append(a, row);
        }
        try tables.save('a', few, 100);
        // Pairs are tested in batches of 1024. The first rows are some that only the usual form leaves out by their key.
        // So the batches of the two forms end at different rows.
        var many: std.MultiArrayList(Tables.Row) = .empty;
        const last = 1020 + r.uintLessThan(usize, 1100);
        const others = if (seed == 0) 1 else r.uintLessThan(usize, 40);
        for (0..last + 2 + r.uintLessThan(usize, 8)) |g| {
            var row = one;
            row.g = @intCast(g);
            row.s = if (g < others) "2" else "1";
            row.n = if (g == last) 1 else if (g > last) 0 else -1;
            try many.append(a, row);
        }
        try tables.save('b', many, 5000);
        for ([_][]const u8{
            "SELECT a.id, b.g FROM $a LEFT JOIN $b ON " ++ hard ++ " LIMIT 1",
            "SELECT a.id, b.g FROM $a JOIN $b ON " ++ hard ++ " LIMIT 1",
            "SELECT a.id, b.g FROM $b JOIN $a ON " ++ hard ++ " LIMIT 1",
            "SELECT a.g FROM $a WHERE EXISTS (SELECT 1 FROM $b WHERE " ++ hard ++ ")",
            "SELECT a.g FROM $a WHERE NOT EXISTS (SELECT 1 FROM $b WHERE " ++ hard ++ ")",
            "SELECT a.id, b.g FROM $a LEFT JOIN $b ON " ++ hard,
        }) |text| {
            errdefer std.debug.print("seed {d}: {s}\n", .{ seed, text });
            const got = try sameForAll(try tables.sql(text, .CAST), null);
            // Only the last one asks for the bad pair.
            try t.expectEqual(!std.mem.endsWith(u8, text, "> 0"), got);
            answered += @intFromBool(got);
            tried += 1;
        }
    }
    try t.expectEqual(tried / 6 * 5, answered);
}

const hard = "a.id = b.id AND a.x = CAST(b.s AS INT) AND a.id // b.n > 0";

test "on pairs: a read asks for the same keys in both forms, or in none" {
    var tables: Tables = try .init();
    defer tables.deinit();
    const a = tables.arena.allocator();
    // On pairs the last condition is asked before `a` is held, so that has other rows than in the usual form.
    const first = "SELECT a.id, b.g FROM $b JOIN (SELECT * FROM $a WHERE g > 9) a ON a.id = b.id AND a.g = b.g ";
    for ([_]struct { []const u8, usize }{
        .{ first ++ "JOIN $d ON a.id = 1 // d.id WHERE 1 // a.n > 0", 0 },
        .{ first ++ "JOIN $d ON a.id = 1 // d.id", 1 },
    }) |case| {
        const text, const asked = case;
        errdefer std.debug.print("{s}\n", .{text});
        var q: query.Query = undefined;
        try q.init(t.allocator, try tables.sql(text, .CAST), .{ .workers = 1 }, null, null);
        defer q.deinit();
        const at = for (q.plan.attempts, 0..) |one, i| {
            if (one.on_pairs) break i;
        } else return error.NoForm;
        const usual = try last_rows_tests.trusted(a, q.plan.attempts[at - 1]);
        try t.expectEqualStrings(usual, try last_rows_tests.trusted(a, q.plan.attempts[at]));
        try t.expectEqual(asked, std.mem.count(u8, usual, "asks with"));
    }
}

test "on pairs: made-up joins end the same way for every output, also if a footer isn't true" {
    var with_form: usize = 0;
    var answered: usize = 0;
    for (0..12) |seed| {
        var tables: Tables = .{ .tmp = scratch.tmpDir(.{}), .arena = .init(t.allocator) };
        defer tables.deinit();
        var from: std.Random.DefaultPrng = .init(seed);
        const x: Random = .{ .r = from.random(), .a = tables.arena.allocator(), .tables = &tables };
        try x.save();
        for (0..40) |_| {
            const sql = try x.sql();
            const lie = if (x.odds(50)) try x.lie() else null;
            const own = try std.mem.replaceOwned(u8, x.a, sql, tables.tmp.path, "");
            const short = try std.mem.replaceOwned(u8, x.a, own, " ON ", "\n ON ");
            errdefer std.debug.print("seed {d}: {s}\n{any}\n", .{ seed, short, lie });
            {
                var q: query.Query = undefined;
                try q.init(t.allocator, sql, .{ .workers = 1 }, null, null);
                defer q.deinit();
                // Without a limit and with one worker the usual form is the last before this one.
                for (q.plan.attempts, 0..) |one, i| if (one.on_pairs) {
                    const believed = try last_rows_tests.trusted(x.a, q.plan.attempts[i - 1]);
                    try t.expectEqualStrings(believed, try last_rows_tests.trusted(x.a, one));
                    with_form += 1;
                    break;
                };
            }
            answered += @intFromBool(try sameForAll(sql, lie));
        }
    }
    // They are of use only if many of them have both forms and an answer.
    try t.expect(with_form > 200 and answered > 100);
}
