//! Whether a memory limit is enough depends on the query and its files alone: not on the limit, on how many workers there
//! are or on their timing. That rests on the fixed attempts, which end every plan.

const std = @import("std");
const c = @import("contract.zig");
const Settings = @import("choose.zig").Settings;
const Diag = @import("../core/diag.zig").Diag;
const drive = @import("drive.zig");
const fs = @import("../local_fs.zig");
const jsonl = @import("output/jsonl.zig");
const parquet = @import("output/parquet.zig");
const query = @import("query.zig");
const read = @import("read.zig");
const Scratch = @import("../core/scratch.zig").Scratch;
const shapes = @import("shapes.zig");
const work = @import("work.zig");
const t = std.testing;
const none = std.math.maxInt(usize);

const fields: c.Schema = &.{
    .{ .name = "id", .meaning = .{ .int = .{} } },
    .{ .name = "name", .meaning = .text },
    .{ .name = "few", .meaning = .text, .nullable = true },
    .{ .name = "x", .meaning = c.Meaning.float64 },
    .{ .name = "near", .meaning = .{ .int = .{} } },
};
const rows_in_all = 12_000;
const rows_per_group = 3_000;

/// One of eight rows has a name of its own, and all others have the same. With many more of their own the writer would
/// store no dictionary, which the quick way needs. `near` is there twice in each hundred rows, and otherwise once.
fn writeFile(a: std.mem.Allocator, dir: std.Io.Dir) !void {
    const ids = try a.alloc(i64, rows_in_all);
    const names = try a.alloc(c.Text, rows_in_all);
    const few = try a.alloc(c.Text, rows_in_all);
    const xs = try a.alloc(f64, rows_in_all);
    const nears = try a.alloc(i64, rows_in_all);
    const valid = try a.alloc(u64, (rows_in_all + 63) / 64);
    @memset(valid, 0);
    for (ids, nears, names, few, xs, 0..) |*id, *near, *name, *one, *x, i| {
        id.* = @intCast(i);
        near.* = @intCast(if (i % 100 == 99) i - 1 else i);
        name.* = if (i % 8 != 0) "the hot one" else try std.fmt.allocPrint(a, "a name of its own: {d}", .{i});
        one.* = ([_]c.Text{ "red", "green", "blue", "" })[i % 4];
        x.* = @as(f64, @floatFromInt((i * 7919) % 1000)) / 8;
        if (i % 5 != 0) valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
    }
    const out = try parquet.ParquetSink.init(a, fields, null);
    defer out.deinit();
    out.options.cuts.rows = rows_per_group;
    const sink = out.sink();
    var from: usize = 0;
    while (from < rows_in_all) : (from += rows_per_group) {
        const keep = try a.alloc(u64, valid.len);
        @memset(keep, 0);
        for (from..from + rows_per_group) |i| keep[i / 64] |= @as(u64, 1) << @intCast(i % 64);
        try sink.write(sink.ctx, .{ .tile = .{ .len = rows_in_all, .keep = keep, .columns = &.{
            .{ .data = .{ .int = ids } },
            .{ .data = .{ .bytes = names } },
            .{ .valid = valid, .data = .{ .bytes = few } },
            .{ .data = .{ .double = xs } },
            .{ .data = .{ .int = nears } },
        } } });
    }
    try sink.commit(sink.ctx);
    try dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = out.committed });
}

const queries = [_][]const u8{
    "SELECT * FROM '{s}'",
    "SELECT id, x FROM '{s}' WHERE id % 7 = 3",
    "SELECT name FROM '{s}' WHERE id > 11990",
    "SELECT * FROM '{s}' LIMIT 700 OFFSET 2500",
    "SELECT few, count(*) AS n, sum(x) AS s FROM '{s}' GROUP BY few",
    "SELECT name, count(*) AS n FROM '{s}' GROUP BY name",
    hot,
    "SELECT id, name FROM '{s}' ORDER BY x, id LIMIT 10",
    "SELECT id, name FROM '{s}' ORDER BY x, id",
    "SELECT DISTINCT few FROM '{s}'",
    "SELECT count(DISTINCT name) AS n FROM '{s}'",
    "SELECT few, count(DISTINCT name) AS n, count(DISTINCT id) AS m FROM '{s}' GROUP BY few",
    both,
    // Nobody knows between which numbers these values are.
    "SELECT few, count(DISTINCT id * 1000003) AS n FROM '{s}' GROUP BY few",
    // They are groups first, or with less memory go to sets, for which there is more room than for all that is asked beside.
    "SELECT few, count(DISTINCT id * 1000003) AS n, count(*) AS m FROM '{s}' GROUP BY few",
    "SELECT near, count(DISTINCT name) AS n, count(*) AS m FROM '{s}' GROUP BY near ORDER BY m DESC LIMIT 3",
    "SELECT few, count(DISTINCT id * 1000003) AS n, sum(id) AS s, min(id) AS l, max(near) AS h, count(near) AS m FROM '{s}' GROUP BY few",
    own,
    "SELECT a.id, b.name FROM '{s}' a JOIN '{s}' b ON a.id = b.id WHERE a.x > 60",
    "SELECT a.id, b.x FROM '{s}' a JOIN '{s}' b ON a.id = b.id",
    "SELECT a.id, b.few FROM '{s}' a LEFT JOIN '{s}' b ON a.id = b.id * 2 AND b.x > a.x",
    "SELECT b.few, count(*) AS n FROM '{s}' a JOIN '{s}' b ON a.name = b.name WHERE a.id < 30 GROUP BY b.few",
    twice,
    beside,
    nearly,
};
/// It takes less to read this table again than to keep it,
const twice = "WITH w AS (SELECT id, name FROM '{s}' WHERE x > 20) " ++
    "SELECT id FROM w UNION ALL SELECT id FROM w WHERE name > 'b'";
/// and more to read this one again: the page with the long text would be there once more beside all of the groups.
const beside = "WITH w AS (SELECT id FROM '{long}' WHERE name <> '') " ++
    "SELECT id, count(*) AS n FROM (SELECT id FROM w UNION ALL SELECT id FROM w) AS u GROUP BY id";
/// One name is certain to win, so this needs far fewer groups than there are names.
const hot = "SELECT name, count(*) AS n FROM '{s}' GROUP BY name ORDER BY n DESC LIMIT 1";
/// Nearly each row is a group, and the wanted ones have two. They are found by counting rows in cells first, where the
/// filter and what else is asked of the groups change nothing.
const nearly = "SELECT near, count(*) AS n, min(x) AS m FROM '{s}' WHERE id % 7 < 6 " ++
    "GROUP BY near ORDER BY n DESC LIMIT 10 OFFSET 3";
/// Both calls take the same values, which need less room while they wait with their rows than in a set.
const both = "SELECT few, count(DISTINCT id) AS n, sum(DISTINCT id) AS s FROM '{s}' GROUP BY few ORDER BY few LIMIT 3";
/// Each row is a group.
const own = "SELECT id, name, min(few) AS m, sum(x) AS s FROM '{s}' GROUP BY id, name ORDER BY s, id LIMIT 5";

/// A file whose first text is much longer than all others.
fn writeLong(a: std.mem.Allocator, dir: std.Io.Dir) !void {
    var ids: [rows_per_group]i64 = undefined;
    var names: [rows_per_group]c.Text = @splat("short");
    for (&ids, 0..) |*id, i| id.* = @intCast(i);
    const long = try a.alloc(u8, 1 << 20);
    @memset(long, 'x');
    names[0] = long;
    const out = try parquet.ParquetSink.init(a, fields[0..2], null);
    defer out.deinit();
    const sink = out.sink();
    try sink.write(sink.ctx, .{ .tile = .{ .len = ids.len, .columns = &.{
        .{ .data = .{ .int = &ids } },
        .{ .data = .{ .bytes = &names } },
    } } });
    try sink.commit(sink.ctx);
    try dir.writeFile(t.io, .{ .sub_path = "long.parquet", .data = out.committed });
}

/// How a plan ends.
pub const Ran = struct { peak: usize, text: anyerror![]const u8, stopped: ?c.Stopped };

/// `held`: what counts towards the limit beside the attempts.
fn whole(a: std.mem.Allocator, q: *const query.Query, plan: *const c.Plan, held: usize) Ran {
    var state: c.Run = .{ .plan = plan };
    var text: std.Io.Writer.Allocating = .init(a);
    var sink: jsonl.Sink = .init(q.schema(), &text.writer, null);
    const host: drive.Host = .{ .allocator = t.allocator, .held = held, .open = Crowd.open, .start = work.start };
    const ran = drive.run(host, &state, sink.sink());
    return .{ .peak = state.peak, .text = if (ran) |_| text.written() else |err| err, .stopped = state.stopped };
}

/// The same if one of its attempts is all there is.
pub fn alone(a: std.mem.Allocator, q: *const query.Query, n: usize, limit: usize) Ran {
    var attempts = [_]c.Attempt{q.plan.attempts[n]};
    attempts[0].edges = &.{};
    attempts[0].budget.peak = limit;
    return whole(a, q, &.{ .bound = q.plan.bound, .attempts = &attempts }, 0);
}

pub fn answer(a: std.mem.Allocator, sql: []const u8, settings: Settings) ![]const u8 {
    return (try ranBy(a, sql, settings)).text;
}

pub fn ranBy(a: std.mem.Allocator, sql: []const u8, settings: Settings) !Ran {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, settings, null, null);
    defer q.deinit();
    return whole(a, &q, &q.plan, q.keeps());
}

/// A reader that makes it hard for the steps: its workers wait for each other, so that most of the time each of them
/// holds a tile.
const Crowd = struct {
    inner: c.Reader,
    vtable: c.Reader.VTable,
    workers: usize,
    came: std.atomic.Value(usize) = .init(0),

    fn open(
        transport: ?*anyopaque,
        lease: c.Lease,
        source: c.Source,
        plan: c.ReadPlan,
        workers: usize,
        cuts: []const c.Cut,
        evaluator: c.Evaluator,
        lent: c.Lent,
    ) !c.Reader {
        const r = try t.allocator.create(Crowd);
        errdefer t.allocator.destroy(r);
        const inner = try read.open(transport, lease, source, plan, workers, cuts, evaluator, lent);
        r.* = .{ .inner = inner, .workers = workers, .vtable = .{
            .segment = segment,
            .nextTile = nextTile,
            .close = close,
            .deinit = deinit,
            .rest = if (inner.vtable.rest == null) null else rest,
        } };
        return .{ .ctx = r, .vtable = &r.vtable, .promising = inner.promising };
    }

    fn get(ctx: *anyopaque) *Crowd {
        return @ptrCast(@alignCast(ctx));
    }
    fn segment(ctx: *anyopaque, worker: usize, n: usize) !bool {
        return get(ctx).inner.segment(worker, n);
    }
    fn nextTile(ctx: *anyopaque, worker: usize, feedback: c.Feedback) !?c.Next {
        const r = get(ctx);
        const next = try r.inner.nextTile(worker, feedback) orelse return null;
        // Some may have left, so nobody waits for long.
        const all = r.came.fetchAdd(1, .monotonic) + r.workers;
        for (0..50) |_| if (r.came.load(.monotonic) < all) std.Thread.yield() catch {} else break;
        return next;
    }
    fn rest(ctx: *anyopaque, n: usize) c.Rest {
        const inner = get(ctx).inner;
        return inner.vtable.rest.?(inner.ctx, n);
    }
    fn close(ctx: *anyopaque) void {
        get(ctx).inner.close();
    }
    fn deinit(ctx: *anyopaque) void {
        const r = get(ctx);
        r.inner.deinit();
        t.allocator.destroy(r);
    }
};

/// The queries, of files that are there.
fn prepare(a: std.mem.Allocator, tmp: anytype) ![queries.len][]const u8 {
    try writeFile(a, tmp.dir);
    try writeLong(a, tmp.dir);
    const path = try std.fs.path.join(a, &.{ tmp.path, "x.parquet" });
    const long = try std.fs.path.join(a, &.{ tmp.path, "long.parquet" });
    var out: [queries.len][]const u8 = undefined;
    for (&out, queries) |*sql, form| {
        const some = try std.mem.replaceOwned(u8, a, form, "{s}", path);
        sql.* = try std.mem.replaceOwned(u8, a, some, "{long}", long);
    }
    return out;
}

test "engine limits: a fixed attempt keeps nothing from one tile to the next" {
    // It would be given back when memory runs out, and what the attempt needs would depend on when it does.
    try t.expectEqual(0, Scratch.of(t.allocator, c.Lease.least_bytes, 1).most);
}

test "engine limits: a query is planned within the most that planning holds, and not with a byte less" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const usual = try prepare(a, &tmp);
    // Its tree takes many of the parser's blocks, so a limit can fall into any part of it.
    var long: std.Io.Writer.Allocating = .init(a);
    try long.writer.writeAll("SELECT id");
    for (0..400) |i| try long.writer.print(", abs(id - {d}) AS away_{d}", .{ i, i });
    try long.writer.writeAll(usual[0]["SELECT *".len..]);
    for (usual ++ .{long.written()}) |sql| {
        errdefer std.debug.print("in {s}\n", .{sql[0..@min(sql.len, 100)]});
        // Footers are held for a moment while they are read, so planning can hold more than the query keeps of it.
        // What it needs is what it holds without the bytes that it can do without. With as little memory as that the plan
        // can be another one, so it is planned once more with no more.
        var keeps: usize = undefined;
        var most: usize = 1 << 30;
        for (0..2) |_| {
            var bare: query.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .empty, .room = 0 };
            defer bare.deinit();
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = 1, .memory = most }, &bare, null);
            defer q.deinit();
            keeps = q.held.used.load(.monotonic);
            most = q.held.peak.load(.monotonic);
        }
        var limits: [18]usize = undefined;
        limits[0..2].* = .{ most, most - 1 };
        for (limits[2..], 0..) |*limit, part| limit.* = 1 + most * part / 16;
        for (limits) |limit| {
            errdefer std.debug.print("{d} of {d} bytes\n", .{ limit, most });
            var diag: Diag = .{};
            var q: query.Query = undefined;
            const planned = q.init(t.allocator, sql, .{ .workers = 1, .memory = limit }, null, &diag);
            if (limit < most) {
                try t.expectError(error.ExceededMemoryBudget, planned);
                const stop = diag.detail.memory;
                try t.expectEqual(limit, stop.limit);
                try t.expect(stop.held <= limit and stop.held + stop.requested > limit);
            } else {
                try planned;
                defer q.deinit();
                try t.expectEqual(keeps, q.keeps());
            }
        }
    }
}

test "engine limits: files beside those that a query names count only while their folder is listed" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const twin = "ci/fixtures/parquet/dotted_twin.parquet";
    const bytes = try std.Io.Dir.cwd().readFileAlloc(t.io, twin, a, .unlimited);
    var held: [2]usize = undefined;
    var peak: [2]usize = undefined;
    for ([_][]const u8{ "few", "all" }, [_]usize{ 0, 2000 }, &held, &peak) |name, others, *keeps, *most| {
        try tmp.dir.createDir(t.io, name, .default_dir);
        var dir = try tmp.dir.openDir(t.io, name, .{});
        defer dir.close(t.io);
        for ([_][]const u8{ "x1.parquet", "x2.parquet" }) |one| try dir.writeFile(t.io, .{ .sub_path = one, .data = bytes });
        for (0..others) |i| {
            const one = try std.fmt.allocPrint(a, "another file that nobody asked for {d}.parquet", .{i});
            try dir.writeFile(t.io, .{ .sub_path = one, .data = "" });
        }
        const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}/{s}/x*.parquet'", .{ tmp.path, name });
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 1, .memory = 1 << 30 }, null, null);
        defer q.deinit();
        keeps.* = q.held.used.load(.monotonic);
        most.* = q.held.peak.load(.monotonic);
        if (others == 0) continue;
        var diag: Diag = .{};
        var refused: query.Query = undefined;
        const planned = refused.init(t.allocator, sql, .{ .workers = 1, .memory = peak[0] }, null, &diag);
        try t.expectError(error.ExceededMemoryBudget, planned);
        try t.expectEqualStrings("planning", diag.detail.memory.doing);
    }
    try t.expectEqual(held[0], held[1]);
    try t.expect(peak[1] > peak[0]);
}

test "engine limits: a fixed attempt needs the same at every limit, and succeeds from there on" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    for (queries, try prepare(arena.allocator(), &tmp)) |form, sql| {
        errdefer std.debug.print("in {s}\n", .{form});
        // By attempt: what it needs, with whatever settings the plan was made. The usual one is the last.
        var needs: [4]?usize = @splat(null);
        var usual: usize = 0;
        var held: ?usize = null;
        for ([_]Settings{
            .{ .workers = 1, .memory = 2 << 20 },
            .{ .workers = 1, .memory = 1 << 30 },
            .{ .workers = 8, .memory = 1 << 20 },
        }) |settings| {
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, settings, null, null);
            defer q.deinit();
            if (held) |before| try t.expectEqual(before, q.held.used.load(.monotonic));
            held = q.held.used.load(.monotonic);
            const all_of_them = q.plan.attempts;
            const fixed = for (all_of_them, 0..) |attempt, n| {
                if (attempt.budget.fixed) break n;
            } else unreachable;
            usual = all_of_them.len - fixed - 1;
            for (fixed..all_of_them.len, needs[0 .. usual + 1]) |n, *need| {
                var scratch: std.heap.ArenaAllocator = .init(t.allocator);
                defer scratch.deinit();
                const a = scratch.allocator();
                try t.expect(all_of_them[n].budget.fixed);
                const all = alone(a, &q, n, none);
                const want = all.text catch |err| {
                    try t.expectEqual(error.NotProven, err);
                    continue;
                };
                if (need.*) |before| try t.expectEqual(before, all.peak);
                need.* = all.peak;
                for ([_]usize{ all.peak, all.peak + 1, all.peak * 2, 1 << 30 }) |limit| {
                    const ran = alone(a, &q, n, limit);
                    try t.expectEqualStrings(want, try ran.text);
                    try t.expectEqual(all.peak, ran.peak);
                }
                const short = alone(a, &q, n, all.peak - 1);
                try t.expectError(error.ExceededMemoryBudget, short.text);
                const at = short.stopped.?;
                try t.expect(at.held < all.peak and at.held + at.requested >= all.peak);
            }
        }
        // Without the quick way's own fixed attempt a limit that is enough for that alone would be so only by luck.
        if (form.ptr == hot.ptr or form.ptr == nearly.ptr) try t.expect(needs[0] != null and needs[usual] != null);
        if (form.ptr == nearly.ptr) try t.expect(needs[0].? < needs[usual].? / 2);
        // Of a table that is kept, or else read again, each way takes less for one of these two.
        if (form.ptr == twice.ptr) try t.expect(needs[0].? > needs[1].?);
        if (form.ptr == beside.ptr) try t.expect(needs[0].? < needs[1].?);
    }
}

test "engine limits: a median holds its values once, with some room to grow" {
    if (comptime std.posix.MREMAP == void)
        return @import("../test_skip.zig").skipNeeding(.linux, "mremap page growth");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    try writeFile(a, tmp.dir);
    const path = try std.fs.path.join(a, &.{ tmp.path, "x.parquet" });
    // 9.2 MiB of values. If the list doubled, and the old one were still there meanwhile, it would take 24.
    const times = 100;
    const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n, median(a.id) AS m FROM '{s}' a " ++
        "CROSS JOIN (SELECT id FROM '{s}' LIMIT {d}) b", .{ path, path, times });
    for ([_]usize{ 1, 3, 8 }) |workers| {
        errdefer std.debug.print("{d} workers\n", .{workers});
        const text = try answer(a, sql, .{ .workers = workers, .memory = 18 << 20, .all_workers = true });
        try t.expectEqualStrings("{\"n\":1200000,\"m\":5999.5}\n", text);
    }
}

test "engine limits: a refusal says what the query was doing, and after how many row groups" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const all = try prepare(a, &tmp);
    // With a group for each row, so that they are most of what is held, and not the reader.
    for ([_]struct { usize, []const u8 }{ .{ 13, "grouping" }, .{ 8, "sorting" } }) |case| for ([_]usize{ 1, 8 }) |workers| {
        const which, const doing = case;
        errdefer std.debug.print("{d} workers, {s}\n", .{ workers, queries[which] });
        var settings: Settings = .{ .workers = workers, .memory = 1 << 30, .all_workers = true };
        const limit = limit: {
            var q: query.Query = undefined;
            try q.init(t.allocator, all[which], settings, null, null);
            defer q.deinit();
            break :limit alone(a, &q, q.plan.attempts.len - 1, none).peak * 3 / 4;
        };
        settings.memory = limit;
        var diag: Diag = .{};
        var q: query.Query = undefined;
        try q.init(t.allocator, all[which], settings, null, &diag);
        defer q.deinit();
        var text: std.Io.Writer.Allocating = .init(a);
        var sink: jsonl.Sink = .init(q.schema(), &text.writer, null);
        try t.expectError(error.ExceededMemoryBudget, q.run(t.allocator, sink.sink()));
        const said = diag.detail.memory;
        try t.expectEqual(limit, said.limit);
        try t.expect(said.held <= limit and said.held + said.requested > limit);
        try t.expectEqualStrings(doing, said.doing);
        try t.expectEqual(rows_in_all / rows_per_group, said.row_groups.?.of);
        try t.expect(said.row_groups.?.done > 0);
        try t.expectEqual(null, said.page);
    };
}

test "engine limits: a page that doesn't fit is named, with a limit that has room for it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    // Each text is a page. They hardly take any room in the file, so all of it is for unpacking them.
    const mb = 1 << 20;
    const texts = try a.alloc(c.Text, 3);
    for (texts, 'x'..) |*text, char| {
        const bytes = try a.alloc(u8, 4 * mb);
        @memset(bytes, @intCast(char));
        text.* = bytes;
    }
    // A row group for each row, and one for all.
    for ([_]usize{ 1, 3 }) |rows| {
        const out = try parquet.ParquetSink.init(a, &.{
            .{ .name = "id", .meaning = .{ .int = .{} } },
            .{ .name = "first", .meaning = .text },
            .{ .name = "second", .meaning = .text },
        }, null);
        defer out.deinit();
        out.options.cuts.rows = rows;
        const to = out.sink();
        for (0..3) |i| try to.write(to.ctx, .{ .tile = .{ .len = 1, .columns = &.{
            .{ .data = .{ .int = &.{@intCast(i)} } },
            .{ .data = .{ .bytes = texts[i..][0..1] } },
            .{ .data = .{ .bytes = texts[i..][0..1] } },
        } } });
        try to.commit(to.ctx);
        try tmp.dir.writeFile(t.io, .{ .sub_path = "long.parquet", .data = out.committed });
        const path = try std.fs.path.join(a, &.{ tmp.path, "long.parquet" });
        const sql = try std.fmt.allocPrint(a, "SELECT id, length(first) + length(second) AS n FROM '{s}'", .{path});
        const want = try answer(a, sql, .{ .workers = 1, .memory = 1 << 30 });
        for ([_]usize{ 3, 6 }, [_][]const u8{ "first", "second" }) |limit, column| for ([_]usize{ 1, 8 }) |workers| {
            // Of three rows the copies of the first column are too much already, and no page is.
            if (rows == 3 and limit == 6) continue;
            errdefer std.debug.print("{d} in a row group, {d} workers, {d} MiB\n", .{ rows, workers, limit });
            var settings: Settings = .{ .workers = workers, .memory = limit * mb, .all_workers = true };
            var diag: Diag = .{};
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, settings, null, &diag);
            defer q.deinit();
            var text: std.Io.Writer.Allocating = .init(a);
            var sink: jsonl.Sink = .init(q.schema(), &text.writer, null);
            try t.expectError(error.ExceededMemoryBudget, q.run(t.allocator, sink.sink()));
            const page = diag.detail.memory.page orelse return error.NoPage;
            try t.expectEqualStrings(column, page.column.get());
            try t.expectEqual(4, page.size / mb);
            // A page of each, and copies of the texts in both columns, plus 25% headroom.
            try t.expectEqual((8 + 8 * rows) * 5 / 4, page.enough / mb);
            settings.memory = page.enough;
            try t.expectEqualStrings(want, try answer(a, sql, settings));
        };
    }
}

test "engine limits: page hint does not double-count reader pages and suffices for Parquet output" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const mb = 1 << 20;
    const rows: usize = 18_000;
    const extra_cols: usize = 12;
    const ids = try a.alloc(i64, rows);
    const ks = try a.alloc(c.Text, rows);
    for (0..rows) |i| {
        ids[i] = @intCast(i);
        ks[i] = try std.fmt.allocPrint(a, "cat_{d:02}", .{i % 20});
    }
    const fields_in = try a.alloc(c.Field, 2 + extra_cols);
    const cols_in = try a.alloc(c.Column, 2 + extra_cols);
    fields_in[0] = .{ .name = "id", .meaning = .{ .int = .{} } };
    fields_in[1] = .{ .name = "k", .meaning = .text };
    cols_in[0] = .{ .data = .{ .int = ids } };
    cols_in[1] = .{ .data = .{ .bytes = ks } };
    const tail = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";
    for (0..extra_cols) |ci| {
        const vals = try a.alloc(c.Text, rows);
        for (0..rows) |i| vals[i] = try std.fmt.allocPrint(a, "c{d:02}_{d:06}_{s}", .{ ci, i, tail });
        fields_in[2 + ci] = .{ .name = try std.fmt.allocPrint(a, "c{d}", .{ci}), .meaning = .text };
        cols_in[2 + ci] = .{ .data = .{ .bytes = vals } };
    }
    const writer = try parquet.ParquetSink.init(a, fields_in, null);
    defer writer.deinit();
    writer.options.codec = .SNAPPY;
    const w_sink = writer.sink();
    // Each column fits in one data page (matching huge_rg_snappy.parquet); multi-page / giant single-row PLAIN texts
    // into ParquetSink are left for after 0.7.0.
    try w_sink.write(w_sink.ctx, .{ .tile = .{ .len = rows, .columns = cols_in } });
    try w_sink.commit(w_sink.ctx);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "single_pages.parquet", .data = writer.committed });
    const path = try std.fs.path.join(a, &.{ tmp.path, "single_pages.parquet" });
    const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}' WHERE k = 'cat_00'", .{path});

    var want_bytes: []const u8 = undefined;
    {
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 1, .memory = 1 << 30, .copies = true }, null, null);
        defer q.deinit();
        const out = try parquet.ParquetSink.init(a, q.schema(), null);
        defer out.deinit();
        _ = try q.run(t.allocator, out.sink());
        want_bytes = try a.dupe(u8, out.committed);
    }

    var hints: [3]usize = undefined;
    var min_hint: usize = none;
    var max_hint: usize = 0;
    for ([_]usize{ 3, 6, 9 }, &hints) |limit, *hint| {
        var diag: Diag = .{};
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 1, .memory = limit * mb, .copies = true }, null, &diag);
        defer q.deinit();
        const out = try parquet.ParquetSink.init(a, q.schema(), null);
        defer out.deinit();
        try t.expectError(error.ExceededMemoryBudget, q.run(t.allocator, out.sink()));
        const page = diag.detail.memory.page orelse return error.NoPage;
        hint.* = page.enough;
        min_hint = @min(min_hint, page.enough);
        max_hint = @max(max_hint, page.enough);
    }
    // The old `limit + room.all` formula grows by 6 MiB between the 3 MiB and 9 MiB limits.
    try t.expect(max_hint - min_hint <= mb);

    {
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 1, .memory = hints[0], .copies = true }, null, null);
        defer q.deinit();
        const out = try parquet.ParquetSink.init(a, q.schema(), null);
        defer out.deinit();
        _ = try q.run(t.allocator, out.sink());
        try t.expectEqualSlices(u8, want_bytes, out.committed);
    }
}

test "engine limits: a query succeeds from one limit on, the same for any number of workers" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    for (queries, try prepare(arena.allocator(), &tmp)) |form, sql| {
        var need: usize = none;
        var want: []const u8 = undefined;
        {
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = 1, .memory = 1 << 30 }, null, null);
            defer q.deinit();
            for (q.plan.attempts, 0..) |attempt, n| if (attempt.budget.fixed) {
                const all = alone(arena.allocator(), &q, n, none);
                const text = all.text catch continue; // not proven
                if (need != none) try t.expectEqualStrings(want, text);
                want = text;
                need = @min(need, q.keeps() + all.peak);
            };
        }
        var limits: [26]usize = undefined;
        limits[0..3].* = .{ need - 1, need, need + 1 };
        for (limits[3..], 2..) |*limit, eighths| limit.* = need * eighths / 8;
        for ([_]usize{ 1, 3, 8 }) |workers| for (limits) |limit| {
            errdefer std.debug.print("{d} of {d} bytes, {d} workers, {s}\n", .{ limit, need, workers, form });
            var scratch: std.heap.ArenaAllocator = .init(t.allocator);
            defer scratch.deinit();
            const text = answer(scratch.allocator(), sql, .{ .workers = workers, .memory = limit, .all_workers = true });
            if (limit < need) {
                // The known exceptions: an attempt with sizes of its own may need less than those with fixed ones. Alone,
                // a worker may answer two of these with up to 2% less than several need. With `both`, whose values
                // wait instead of going to a set, any number of workers may do with less.
                const nearly_enough = limit == need - 1 and (form.ptr == hot.ptr or form.ptr == own.ptr);
                if (form.ptr == both.ptr or (workers == 1 and nearly_enough)) {
                    if (text) |got| {
                        try t.expectEqualStrings(want, got);
                        continue;
                    } else |_| {}
                }
                try t.expectError(error.ExceededMemoryBudget, text);
            } else try t.expectEqualStrings(want, try text);
        };
    }
}

test "engine limits: rows wait without room for all their groups if nobody has these at once" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const len = 300_000;
    const each = 50_000;
    {
        const out = try parquet.ParquetSink.init(a, fields[0..2], null);
        defer out.deinit();
        out.options.cuts.rows = each;
        const ids = try a.alloc(i64, each);
        const names = try a.alloc([]const u8, each);
        const letters = try a.alloc(u8, each + 60);
        for (letters, 0..) |*letter, i| letter.* = 'a' + @as(u8, @intCast((i *% 0x9E3779B97F4A7C15 >> 40) % 26));
        const sink = out.sink();
        for (0..len / each) |n| {
            // In no order, and one of a thousand is there twice. The names are longer later on.
            for (ids, names, n * each.., 0..) |*id, *name, i, at| {
                const which: u64 = if (i % 1000 == 999) i - 500 else i;
                id.* = @bitCast(which *% 0x9E3779B97F4A7C15);
                name.* = if (n < 2) "abcd" else letters[at..][0..60];
            }
            const columns = [_]c.Column{ .{ .data = .{ .int = ids } }, .{ .data = .{ .bytes = names } } };
            try sink.write(sink.ctx, .{ .tile = .{ .len = each, .columns = &columns } });
        }
        try sink.commit(sink.ctx);
        try tmp.dir.writeFile(t.io, .{ .sub_path = "ids.parquet", .data = out.committed });
    }
    const path = try std.fs.path.join(a, &.{ tmp.path, "ids.parquet" });
    for ([_]struct { what: []const u8, where: []const u8 = "", by: []const u8 = "id", rest: []const u8, limit: usize = 14 << 20, waits: ?bool = false }{
        .{ .what = "id, count(*) AS n", .rest = "HAVING count(*) > 1 ORDER BY n DESC, id LIMIT 400", .waits = true },
        // Ids with as many rows stay in the order of their first rows.
        .{ .what = "id, count(*) AS n", .rest = "HAVING count(*) > 1 ORDER BY n DESC LIMIT 400", .limit = 20 << 20, .waits = true },
        // A sort of all groups has them all at once.
        .{ .what = "id, count(*) AS n", .rest = "HAVING count(*) > 1 ORDER BY n DESC, id" },
        // The first names don't say how much room all of them need.
        .{ .what = "id, min(name) AS n", .rest = "ORDER BY n DESC, id LIMIT 400" },
        // Few of the first rows pass, and nearly all of the later ones.
        .{ .what = "id % 30011 AS k, sum(id % 7) AS n", .where = "WHERE name <> 'abcd' OR id % 50 = 0", .by = "id % 30011", .rest = "ORDER BY n DESC, k LIMIT 400", .limit = 10 << 20, .waits = null },
    }) |one| {
        errdefer std.debug.print("{s} {s}\n", .{ one.what, one.rest });
        const sql = try std.fmt.allocPrint(a, "SELECT {s} FROM '{s}' {s} GROUP BY {s} {s}", .{ one.what, path, one.where, one.by, one.rest });
        const want = try answer(a, sql, .{ .workers = 1, .memory = 1 << 30 });
        for ([_]usize{ 1, 2, 4 }) |workers| {
            errdefer std.debug.print("{d} workers\n", .{workers});
            shapes.forget();
            const ran = try ranBy(a, sql, .{ .workers = workers, .memory = one.limit, .all_workers = true });
            if (ran.text) |text| try t.expectEqualStrings(want, text) else |e| if (one.waits != false or e != error.ExceededMemoryBudget) return e;
            try t.expect(ran.peak <= one.limit);
            // How many rows are to come several workers find out in another order each time.
            if (workers > 1) continue;
            if (one.waits) |waits| try t.expectEqual(waits, shapes.rowsBy(.group_all_wait) > 0);
            if (one.waits == true) try t.expectEqual(0, shapes.rowsBy(.group_gives_rows));
        }
    }
}

test "engine limits: first_tile LIMIT handles small first row group, pruned prefix, UNION ALL second arm, and raw copy" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const schema: c.Schema = &.{
        .{ .name = "id", .meaning = c.Meaning.int64, .nullable = false },
    };
    const writeGroups = struct {
        fn go(alloc: std.mem.Allocator, dir: std.Io.Dir, name: []const u8, groups: []const []const i64) !void {
            const sink = try parquet.ParquetSink.init(alloc, schema, null);
            defer sink.deinit();
            sink.options.cuts.rows = 1; // flush each tile as its own row group by setting cuts.rows per group below
            const s = sink.sink();
            for (groups) |g| {
                sink.options.cuts.rows = g.len;
                try s.write(s.ctx, .{ .tile = .{
                    .len = g.len,
                    .columns = &.{.{ .data = .{ .int = g } }},
                } });
            }
            try s.commit(s.ctx);
            try dir.writeFile(t.io, .{ .sub_path = name, .data = sink.committed });
        }
    }.go;

    // RG 0 has 3 rows (smaller than OFFSET 2 + LIMIT 5 = 7), RG 1 has 10 rows, RG 2 has 10 rows.
    try writeGroups(a, tmp.dir, "small_first.parquet", &.{
        &.{ 1, 2, 3 },
        &.{ 11, 12, 13, 14, 15, 16, 17, 18, 19, 20 },
        &.{ 21, 22, 23, 24, 25, 26, 27, 28, 29, 30 },
    });
    // Arm 2 for UNION ALL: 3 row groups of 4 rows each.
    try writeGroups(a, tmp.dir, "arm2.parquet", &.{
        &.{ 101, 102, 103, 104 },
        &.{ 105, 106, 107, 108 },
        &.{ 109, 110, 111, 112 },
    });
    const f1 = try std.fs.path.join(a, &.{ tmp.path, "small_first.parquet" });
    const f2 = try std.fs.path.join(a, &.{ tmp.path, "arm2.parquet" });

    // 1. First row group smaller than OFFSET + LIMIT: promising is `.{ .first_tile = 1 }`, answers match across -j.
    {
        const sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE id > 0 LIMIT 5 OFFSET 2", .{f1});
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 4, .all_workers = true, .memory = 64 << 20 }, null, null);
        defer q.deinit();
        const rstep = q.plan.attempts[0].steps[0].op.read;
        try t.expectEqual(@as(?c.ReadPlan.Wanted, .{ .rows = 7, .keeps_all = false, .first_tile = true }), rstep.wanted);
        const r = try read.open(null, .{ .allocator = t.allocator, .bytes = 4 << 20 }, q.bound.sources[0], rstep, 4, rstep.cuts, q.programs.evaluator(), .{});
        defer r.deinit();
        defer r.close();
        try t.expectEqual(@as(?c.Reader.Promising, .{ .first_tile = 1 }), r.promising);
        for ([_]usize{ 1, 4, 8 }) |workers| {
            const got = try answer(a, sql, .{ .workers = workers, .all_workers = true, .memory = 64 << 20 });
            try t.expectEqualStrings("{\"id\":3}\n{\"id\":11}\n{\"id\":12}\n{\"id\":13}\n{\"id\":14}\n", got);
        }
    }

    // 2. Pruned prefix (RG 0 ruled out by min/max cut): promising is `.{ .first_tile = 2 }`.
    {
        const sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE id > 10 LIMIT 3", .{f1});
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 4, .all_workers = true, .memory = 64 << 20 }, null, null);
        defer q.deinit();
        const rstep = q.plan.attempts[0].steps[0].op.read;
        const r = try read.open(null, .{ .allocator = t.allocator, .bytes = 4 << 20 }, q.bound.sources[0], rstep, 4, rstep.cuts, q.programs.evaluator(), .{});
        defer r.deinit();
        defer r.close();
        try t.expectEqual(@as(?c.Reader.Promising, .{ .first_tile = 2 }), r.promising);
        for ([_]usize{ 1, 4, 8 }) |workers| {
            const got = try answer(a, sql, .{ .workers = workers, .all_workers = true, .memory = 64 << 20 });
            try t.expectEqualStrings("{\"id\":11}\n{\"id\":12}\n{\"id\":13}\n", got);
        }
    }

    // 3. Second UNION ALL arm with only 1 row still wanted (arm 1 yields 3 rows, LIMIT 4).
    {
        const sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE id <= 3 UNION ALL SELECT id FROM '{s}' WHERE id > 100 LIMIT 4", .{ f1, f2 });
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 4, .all_workers = true, .memory = 64 << 20 }, null, null);
        defer q.deinit();
        var reads_seen: usize = 0;
        for (q.plan.attempts[0].steps) |step| if (step.op == .read) {
            try t.expectEqual(@as(?c.ReadPlan.Wanted, .{ .rows = 4, .keeps_all = false, .first_tile = true }), step.op.read.wanted);
            const r = try read.open(null, .{ .allocator = t.allocator, .bytes = 4 << 20 }, q.bound.sources[step.op.read.source.index()], step.op.read, 4, step.op.read.cuts, q.programs.evaluator(), .{});
            defer r.deinit();
            defer r.close();
            try t.expectEqual(@as(?c.Reader.Promising, .{ .first_tile = 1 }), r.promising);
            reads_seen += 1;
        };
        try t.expectEqual(@as(usize, 2), reads_seen);
        for ([_]usize{ 1, 4, 8 }) |workers| {
            const got = try answer(a, sql, .{ .workers = workers, .all_workers = true, .memory = 64 << 20 });
            try t.expectEqualStrings("{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n{\"id\":101}\n", got);
        }
    }

    // 4. Plain unfiltered LIMIT keeps `.segments` (never `.first_tile`), including raw-copyable queries.
    {
        const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}' LIMIT 5", .{f1});
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 4, .all_workers = true, .memory = 64 << 20 }, null, null);
        defer q.deinit();
        const rstep = q.plan.attempts[0].steps[0].op.read;
        try t.expectEqual(@as(?c.ReadPlan.Wanted, .{ .rows = 5, .first_tile = false }), rstep.wanted);
        const r = try read.open(null, .{ .allocator = t.allocator, .bytes = 4 << 20 }, q.bound.sources[0], rstep, 4, rstep.cuts, q.programs.evaluator(), .{});
        defer r.deinit();
        defer r.close();
        try t.expectEqual(@as(?c.Reader.Promising, .{ .segments = 2 }), r.promising);
    }
}

/// Opens files as a query does, but before the second time another one has taken this one's place.
const Swapped = struct {
    var opened: usize = 0;
    var from: []const u8 = undefined;
    var to: []const u8 = undefined;

    fn open(
        transport: ?*anyopaque,
        lease: c.Lease,
        source: c.Source,
        plan: c.ReadPlan,
        workers: usize,
        cuts: []const c.Cut,
        evaluator: c.Evaluator,
        lent: c.Lent,
    ) !c.Reader {
        opened += 1;
        if (opened == 2) try fs.rename(from, to);
        return read.open(transport, lease, source, plan, workers, cuts, evaluator, lent);
    }
};

test "engine limits: an attempt that reads a file twice doesn't take another one for it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{ hot, nearly }) |form| {
        errdefer std.debug.print("in {s}\n", .{form});
        try writeFile(a, tmp.dir);
        Swapped.to = try std.fs.path.join(a, &.{ tmp.path, "x.parquet" });
        Swapped.from = try std.fs.path.join(a, &.{ tmp.path, "y.parquet" });
        // It holds the same, but nobody can know that.
        const bytes = try tmp.dir.readFileAlloc(t.io, "x.parquet", a, .unlimited);
        try tmp.dir.writeFile(t.io, .{ .sub_path = "y.parquet", .data = bytes });
        const sql = try std.mem.replaceOwned(u8, a, form, "{s}", Swapped.to);
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 1, .memory = 1 << 30 }, null, null);
        defer q.deinit();
        const n = for (q.plan.attempts, 0..) |attempt, n| {
            if (attempt.budget.fixed) break n;
        } else unreachable;
        try t.expect((try alone(a, &q, n, none).text).len > 0);
        var attempts = [_]c.Attempt{q.plan.attempts[n]};
        attempts[0].edges = &.{};
        const plan: c.Plan = .{ .bound = q.plan.bound, .attempts = &attempts };
        var state: c.Run = .{ .plan = &plan };
        var text: std.Io.Writer.Allocating = .init(a);
        var sink: jsonl.Sink = .init(q.schema(), &text.writer, null);
        Swapped.opened = 0;
        const host: drive.Host = .{ .allocator = t.allocator, .open = Swapped.open, .start = work.start };
        try t.expectError(error.SourceChanged, drive.run(host, &state, sink.sink()));
        try t.expectEqual(2, Swapped.opened);
        try t.expectEqualStrings("", text.written());
    }
}

test "engine limits: rows that nobody can take back come from an attempt that needs no other" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    for (queries, try prepare(a, &tmp)) |form, sql| if (form.ptr == hot.ptr or form.ptr == nearly.ptr) {
        errdefer std.debug.print("in {s}\n", .{form});
        const need, const want = usual: {
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = 1, .memory = 1 << 30 }, null, null);
            defer q.deinit();
            const last = alone(a, &q, q.plan.attempts.len - 1, none);
            break :usual .{ q.keeps() + last.peak, try last.text };
        };
        for ([_]usize{ 1, 8 }) |workers| for ([_]?usize{ need - 1, need, 2 * need, null }) |limit| {
            errdefer std.debug.print("{?d} of {d} bytes, {d} workers\n", .{ limit, need, workers });
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = workers, .memory = limit, .all_workers = true }, null, null);
            defer q.deinit();
            var text: std.Io.Writer.Allocating = .init(a);
            var lines: jsonl.Sink = .init(q.schema(), &text.writer, null);
            var sink = lines.sink();
            sink.mode = .irreversible;
            if (limit == need - 1) {
                try t.expectError(error.ExceededMemoryBudget, q.run(t.allocator, sink));
                try t.expectEqualStrings("", text.written());
            } else {
                _ = try q.run(t.allocator, sink);
                try t.expectEqualStrings(want, text.written());
            }
        };
    };
}

test "engine limits: a bare LIMIT in a subselect streams its prefix without holding its rows" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    // 120,000 rows across 2 row groups of 60,000 rows (large enough that RG 1's [0, 40,000) slice can also be divided):
    // materializing 100,000 rows of two BIGINT columns takes ~1.7 MiB, which exceeds the 1 MiB budget below;
    // streaming the prefix with `first_rows = .exact` stays well below it.
    const total: usize = 120_000;
    const per_rg: usize = 60_000;
    const ks = try a.alloc(i64, per_rg);
    const vs = try a.alloc(i64, per_rg);
    const schema: c.Schema = &.{
        .{ .name = "k", .meaning = c.Meaning.int64, .nullable = false },
        .{ .name = "v", .meaning = c.Meaning.int64, .nullable = false },
    };
    const out = try parquet.ParquetSink.init(a, schema, null);
    defer out.deinit();
    out.options.cuts.rows = per_rg;
    const sink = out.sink();
    var base: usize = 0;
    while (base < total) : (base += per_rg) {
        for (ks, vs, 0..) |*k, *v, i| {
            const row = base + i;
            k.* = @intCast((row * 7 + 3) % 10);
            v.* = @intCast(row);
        }
        try sink.write(sink.ctx, .{ .tile = .{ .len = per_rg, .columns = &.{
            .{ .data = .{ .int = ks } },
            .{ .data = .{ .int = vs } },
        } } });
    }
    try sink.commit(sink.ctx);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "big.parquet", .data = out.committed });
    const path = try std.fs.path.join(a, &.{ tmp.path, "big.parquet" });

    // 1. Subselect LIMIT into GROUP BY: no `.sort` step, coded loop, answers well under 1 MiB (also with divided RGs).
    const split = @import("read/split.zig");
    const prev_split = split.tested;
    defer split.tested = prev_split;
    const sql = try std.fmt.allocPrint(
        a,
        "SELECT k, count(*) AS n, sum(v) AS s FROM (SELECT * FROM '{s}' LIMIT 100000) GROUP BY k",
        .{path},
    );
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = 4, .memory = 1 << 20, .all_workers = true }, null, null);
    defer q.deinit();
    const first = q.plan.attempts[0];
    var saw_exact = false;
    var saw_coded = false;
    for (first.steps) |step| switch (step.op) {
        .read => |read_| if (read_.first_rows) |fr| if (fr == .exact and fr.exact == 100_000) {
            saw_exact = true;
        },
        .group => |group| if (group.loop == .coded) {
            saw_coded = true;
        },
        .sort => return error.UnexpectedSortPhase,
        else => {},
    };
    try t.expect(saw_exact and saw_coded);
    const want = try answer(a, sql, .{ .workers = 1, .memory = 64 << 20 });
    for ([_]?u64{ prev_split, 1 << 10 }) |threshold| {
        split.tested = threshold;
        for ([_]usize{ 1, 4, 8 }) |workers| for ([_]bool{ false, true }) |scan_all| {
            const got = try answer(a, sql, .{
                .workers = workers,
                .memory = 1 << 20,
                .all_workers = true,
                .scan_all = scan_all,
            });
            try t.expectEqualStrings(want, got);
        };
    }
    split.tested = prev_split;

    // 2. Shared CTE with bare LIMIT used twice: re-reads the exact prefix under a 1 MiB budget.
    const cte_sql = try std.fmt.allocPrint(
        a,
        "WITH c AS (SELECT k, v FROM '{s}' LIMIT 100000) " ++
            "SELECT count(*) AS n, sum(v) AS s FROM c UNION ALL SELECT count(*) AS n, sum(v) AS s FROM c",
        .{path},
    );
    const cte_want = "{\"n\":100000,\"s\":4999950000}\n{\"n\":100000,\"s\":4999950000}\n";
    for ([_]usize{ 1, 4 }) |workers| {
        const got = try answer(a, cte_sql, .{ .workers = workers, .memory = 1 << 20, .all_workers = true });
        try t.expectEqualStrings(cte_want, got);
    }
}

test "engine limits: exact first_rows handles multi-file, empty row groups, edges, and false footers" {
    const metadata = @import("../core/parquet/metadata.zig");
    const thrift = @import("../core/thrift.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const schema: c.Schema = &.{
        .{ .name = "k", .meaning = c.Meaning.int64, .nullable = false },
        .{ .name = "v", .meaning = c.Meaning.int64, .nullable = false },
    };
    const rewriteFooter = struct {
        const Meta = @import("../core/schema.zig").FileMetaData;
        fn go(alloc: std.mem.Allocator, raw: []const u8, meta: *const Meta) ![]u8 {
            const footer_off = raw.len - 8 - std.mem.readInt(u32, raw[raw.len - 8 ..][0..4], .little);
            var tw: thrift.Writer = .init(alloc);
            try meta.write(&tw);
            const enc = tw.bytes();
            var bytes = try std.ArrayList(u8).initCapacity(alloc, footer_off + enc.len + 8);
            bytes.appendSliceAssumeCapacity(raw[0..footer_off]);
            bytes.appendSliceAssumeCapacity(enc);
            var tail: [8]u8 = undefined;
            std.mem.writeInt(u32, tail[0..4], @intCast(enc.len), .little);
            @memcpy(tail[4..8], "PAR1");
            bytes.appendSliceAssumeCapacity(&tail);
            return bytes.items;
        }
    }.go;
    const writeFileRows = struct {
        fn go(alloc: std.mem.Allocator, dir: std.Io.Dir, name: []const u8, start: usize, counts: []const usize) !void {
            const sink_out = try parquet.ParquetSink.init(alloc, schema, null);
            defer sink_out.deinit();
            const s = sink_out.sink();
            var cur = start;
            for (counts) |n| {
                if (n == 0) continue;
                const ks = try alloc.alloc(i64, n);
                const vs = try alloc.alloc(i64, n);
                for (ks, vs, 0..) |*k, *v, i| {
                    k.* = @intCast((cur + i) % 5);
                    v.* = @intCast(cur + i);
                }
                sink_out.options.cuts.rows = n;
                try s.write(s.ctx, .{ .tile = .{ .len = n, .columns = &.{
                    .{ .data = .{ .int = ks } },
                    .{ .data = .{ .int = vs } },
                } } });
                cur += n;
            }
            try s.commit(s.ctx);
            try dir.writeFile(t.io, .{ .sub_path = name, .data = sink_out.committed });
        }
    }.go;

    // Three files: f0 has 0 rows (empty file), f1 has 4 RGs (0, 40, 0, 60), f2 has 2 RGs (50, 50). Total 200 rows.
    try writeFileRows(a, tmp.dir, "part_0.parquet", 0, &.{});
    try writeFileRows(a, tmp.dir, "part_1.parquet", 0, &.{ 40, 60 });
    try writeFileRows(a, tmp.dir, "part_2.parquet", 100, &.{ 50, 50 });
    const raw_f1 = try tmp.dir.readFileAlloc(t.io, "part_1.parquet", a, .unlimited);
    {
        var meta = try metadata.open(a, raw_f1);
        var empty_rg = meta.row_groups.items[0];
        empty_rg.num_rows = 0;
        empty_rg.total_byte_size = 0;
        empty_rg.columns = .empty;
        for (meta.row_groups.items[0].columns.items) |col| {
            var c0 = col;
            var cm = col.meta_data.?;
            cm.num_values = 0;
            cm.total_compressed_size = 0;
            cm.total_uncompressed_size = 0;
            cm.data_page_offset = 4;
            cm.dictionary_page_offset = null;
            cm.statistics = null;
            c0.file_offset = 4;
            c0.meta_data = cm;
            try empty_rg.columns.append(a, c0);
        }
        try meta.row_groups.insert(a, 0, empty_rg);
        try meta.row_groups.insert(a, 2, empty_rg);
        try tmp.dir.writeFile(t.io, .{ .sub_path = "part_1.parquet", .data = try rewriteFooter(a, raw_f1, &meta) });
    }
    const glob = try std.fs.path.join(a, &.{ tmp.path, "part_*.parquet" });
    const f1 = try std.fs.path.join(a, &.{ tmp.path, "part_1.parquet" });

    for ([_]struct { []const u8, []const u8 }{
        // LIMIT 0, inside first non-empty RG, at RG boundary, crossing empty RG and file boundary, beyond end,
        // OFFSET, count(*) with 0 cols, nested LIMIT, and same table joined twice under different LIMITs.
        .{ "SELECT count(*) AS n, sum(v) AS s FROM (SELECT * FROM '{g}' LIMIT 0)", "{\"n\":0,\"s\":null}\n" },
        .{ "SELECT count(*) AS n, sum(v) AS s FROM (SELECT * FROM '{g}' LIMIT 25)", "{\"n\":25,\"s\":300}\n" },
        .{ "SELECT count(*) AS n, sum(v) AS s FROM (SELECT * FROM '{g}' LIMIT 40)", "{\"n\":40,\"s\":780}\n" },
        .{ "SELECT count(*) AS n, sum(v) AS s FROM (SELECT * FROM '{g}' LIMIT 41)", "{\"n\":41,\"s\":820}\n" },
        .{ "SELECT count(*) AS n, sum(v) AS s FROM (SELECT * FROM '{g}' LIMIT 100)", "{\"n\":100,\"s\":4950}\n" },
        .{ "SELECT count(*) AS n, sum(v) AS s FROM (SELECT * FROM '{g}' LIMIT 120)", "{\"n\":120,\"s\":7140}\n" },
        .{ "SELECT count(*) AS n, sum(v) AS s FROM (SELECT * FROM '{g}' LIMIT 999)", "{\"n\":200,\"s\":19900}\n" },
        .{
            "SELECT count(*) AS n, sum(v) AS s FROM (SELECT * FROM '{g}' LIMIT 30 OFFSET 90)",
            "{\"n\":30,\"s\":3135}\n",
        },
        .{ "SELECT count(*) AS n FROM (SELECT * FROM '{g}' LIMIT 120)", "{\"n\":120}\n" },
        .{
            "SELECT count(*) AS n, sum(v) AS s FROM (SELECT * FROM (SELECT * FROM '{g}' LIMIT 120) LIMIT 75)",
            "{\"n\":75,\"s\":2775}\n",
        },
        .{
            "SELECT count(*) AS n, sum(a.v + b.v) AS s " ++
                "FROM (SELECT * FROM '{f}' LIMIT 20) a JOIN (SELECT * FROM '{f}' LIMIT 50) b ON a.v = b.v",
            "{\"n\":20,\"s\":380}\n",
        },
    }) |case| {
        const sql = try std.mem.replaceOwned(u8, a, try std.mem.replaceOwned(u8, a, case[0], "{g}", glob), "{f}", f1);
        for ([_]usize{ 1, 4 }) |workers| for ([_]bool{ false, true }) |scan_all| {
            const got = try answer(a, sql, .{
                .workers = workers,
                .all_workers = true,
                .scan_all = scan_all,
                .memory = 16 << 20,
            });
            try t.expectEqualStrings(case[1], got);
        };
    }

    // False footer row counts in RG 0 (actual 40): high (60) -> ShortDecode; low (25) -> PageValueCountExceedsChunk.
    for ([_]struct { i64, anyerror }{ .{ 60, error.ShortDecode }, .{ 25, error.PageValueCountExceedsChunk } }) |bad| {
        var meta = try metadata.open(a, raw_f1);
        meta.row_groups.items[0].num_rows = bad[0];
        for (meta.row_groups.items[0].columns.items) |*col| col.meta_data.?.num_values = bad[0];
        meta.num_rows = bad[0] + 60;
        const name = if (bad[0] > 40) "false_high.parquet" else "false_low.parquet";
        try tmp.dir.writeFile(t.io, .{ .sub_path = name, .data = try rewriteFooter(a, raw_f1, &meta) });
        const bad_path = try std.fs.path.join(a, &.{ tmp.path, name });
        const bad_sql = try std.fmt.allocPrint(
            a,
            "SELECT count(*), sum(v) FROM (SELECT * FROM '{s}' LIMIT 80)",
            .{bad_path},
        );
        for ([_]usize{ 1, 4 }) |workers| for ([_]bool{ false, true }) |scan_all| {
            try t.expectError(bad[1], answer(a, bad_sql, .{
                .workers = workers,
                .all_workers = true,
                .scan_all = scan_all,
                .memory = 16 << 20,
            }));
        };
    }
}
