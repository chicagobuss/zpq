//! Whether a memory limit is enough depends on the query and its files alone: not on the limit, the number of workers or
//! their timing. Here are the fixed attempts, which that rests on.

const std = @import("std");
const c = @import("contract.zig");
const Settings = @import("choose.zig").Settings;
const drive = @import("drive.zig");
const jsonl = @import("output/jsonl.zig");
const parquet = @import("output/parquet.zig");
const query = @import("query.zig");
const read = @import("read.zig");
const work = @import("work.zig");
const t = std.testing;
const none = std.math.maxInt(usize);

const fields: c.Schema = &.{
    .{ .name = "id", .meaning = .{ .int = .{} } },
    .{ .name = "name", .meaning = .text },
    .{ .name = "few", .meaning = .text, .nullable = true },
    .{ .name = "x", .meaning = c.Meaning.float64 },
};
const rows_in_all = 12_000;
const rows_per_group = 3_000;

/// Every third row has the same name, and all others have one of their own.
fn writeFile(a: std.mem.Allocator, dir: std.Io.Dir) !void {
    const ids = try a.alloc(i64, rows_in_all);
    const names = try a.alloc(c.Text, rows_in_all);
    const few = try a.alloc(c.Text, rows_in_all);
    const xs = try a.alloc(f64, rows_in_all);
    const valid = try a.alloc(u64, (rows_in_all + 63) / 64);
    @memset(valid, 0);
    for (ids, names, few, xs, 0..) |*id, *name, *one, *x, i| {
        id.* = @intCast(i);
        name.* = if (i % 3 == 0) "the hot one" else try std.fmt.allocPrint(a, "a name of its own: {d}", .{i});
        one.* = ([_]c.Text{ "red", "green", "blue", "" })[i % 4];
        x.* = @as(f64, @floatFromInt((i * 7919) % 1000)) / 8;
        if (i % 5 != 0) valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
    }
    const out = try parquet.ParquetSink.init(a, fields);
    defer out.deinit();
    out.rg_rows_limit = rows_per_group;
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
};
/// One name is certain to win, so this needs far fewer groups than there are names.
const hot = "SELECT name, count(*) AS n FROM '{s}' GROUP BY name ORDER BY n DESC LIMIT 1";

/// How one attempt of a plan ends if it is all there is.
const Ran = struct { peak: usize, text: anyerror![]const u8 };

fn alone(a: std.mem.Allocator, q: *const query.Query, n: usize, limit: usize) !Ran {
    var attempts = [_]c.Attempt{q.plan.attempts[n]};
    attempts[0].edges = &.{};
    attempts[0].budget.peak = limit;
    const plan: c.Plan = .{ .bound = q.plan.bound, .attempts = &attempts };
    var state: c.Run = .{ .plan = &plan };
    var text: std.Io.Writer.Allocating = .init(a);
    var sink: jsonl.Sink = .init(q.schema(), &text.writer, null);
    const ran = drive.run(.{ .allocator = t.allocator, .open = read.open, .start = work.start }, &state, sink.sink());
    return .{ .peak = state.peak, .text = if (ran) |_| text.written() else |err| err };
}

test "spine limits: a fixed attempt needs the same at every limit, and succeeds from there on" {
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    try writeFile(arena.allocator(), tmp.dir);
    const path = try std.fs.path.join(arena.allocator(), &.{ tmp.path, "x.parquet" });

    for (queries) |form| {
        const sql = try std.mem.replaceOwned(u8, arena.allocator(), form, "{s}", path);
        errdefer std.debug.print("in {s}\n", .{form});
        // By attempt: what it needs, with whatever settings the plan was made.
        var needs: [2]?usize = @splat(null);
        for ([_]Settings{
            .{ .workers = 1, .memory = 64 << 10 },
            .{ .workers = 1, .memory = 1 << 30 },
            .{ .workers = 8, .memory = 1 << 20 },
        }) |settings| {
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, settings, null, null);
            defer q.deinit();
            const half = q.plan.attempts.len / 2;
            for (half..q.plan.attempts.len, needs[0..half]) |n, *need| {
                var scratch: std.heap.ArenaAllocator = .init(t.allocator);
                defer scratch.deinit();
                const a = scratch.allocator();
                try t.expect(q.plan.attempts[n].budget.fixed);
                const all = try alone(a, &q, n, none);
                const want = all.text catch |err| {
                    try t.expectEqual(error.NotProven, err);
                    continue;
                };
                if (need.*) |before| try t.expectEqual(before, all.peak);
                need.* = all.peak;
                for ([_]usize{ all.peak, all.peak + 1, all.peak * 2, 1 << 30 }) |limit| {
                    const ran = try alone(a, &q, n, limit);
                    try t.expectEqualStrings(want, try ran.text);
                    try t.expectEqual(all.peak, ran.peak);
                }
                const short = try alone(a, &q, n, all.peak - 1);
                try t.expectError(error.ExceededMemoryBudget, short.text);
            }
        }
        // Without the quick way's own fixed attempt a limit between the two would be enough only by luck.
        if (form.ptr == hot.ptr) try t.expect(needs[0].? * 2 < needs[1].?);
    }
}
