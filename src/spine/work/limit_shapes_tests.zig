//! LIMIT and OFFSET over the same rows, said in every way that tiles can say them: straight out, cut, and after a wait.
const std = @import("std");
const c = @import("../contract.zig");
const shapes = @import("../shapes.zig");
const limit = @import("limit.zig");
const rows = @import("rows.zig");
const A = std.mem.Allocator;
const t = std.testing;

fn nothing(_: *const anyopaque, _: c.ProgramId, _: c.Tile, _: c.Lease) anyerror!c.Column {
    return error.TestUnexpectedResult; // it has no expressions
}
const evaluator: c.Evaluator = .{ .ctx = "", .evaluate = nothing };

const schema: c.Schema = &.{
    .{ .name = "text", .meaning = .text, .nullable = true },
    .{ .name = "double", .meaning = .float64, .nullable = true },
    .{ .name = "int", .meaning = .int64, .nullable = true },
    .{ .name = "wide", .meaning = .int128, .nullable = true },
    .{ .name = "yes", .meaning = .boolean, .nullable = true },
};
const many = 2300;
const plans = [_]c.LimitPlan{
    .{},
    .{ .limit = 1 },
    .{ .limit = 900 },
    .{ .limit = 1000, .offset = 1100 },
    .{ .offset = 65 },
    .{ .limit = 5000, .offset = many - 1 },
};

const Example = enum { all_there, some_null, all_null, empty };

fn example(a: A, which: Example) !c.Tile {
    const len: usize = if (which == .empty) 0 else many;
    const texts = try a.alloc(c.Text, len);
    const doubles = try a.alloc(f64, len);
    const ints = try a.alloc(i64, len);
    const wides = try a.alloc(i128, len);
    const yes = try a.alloc(bool, len);
    const bits = try a.alloc([(many + 63) / 64]u64, schema.len);
    @memset(std.mem.sliceAsBytes(bits), 0);
    const special = [_]f64{ 0.0, -0.0, 1.5, std.math.nan(f64), std.math.inf(f64) };
    var random: std.Random.DefaultPrng = .init(5);
    for (0..len) |i| {
        const before = if (i % 3 == 0) "" else "a longer text ";
        texts[i] = if (i % 7 == 0) "" else try std.fmt.allocPrint(a, "{s}{d}", .{ before, i % 400 });
        doubles[i] = special[i % special.len];
        ints[i] = @intCast(i % 300);
        wides[i] = @as(i128, @intCast(i % 200)) << 70;
        yes[i] = i % 3 == 0;
        for (bits) |*word| if (which == .some_null and random.random().uintLessThan(u8, 9) > 0) {
            word[i / 64] |= @as(u64, 1) << @intCast(i % 64);
        };
    }
    const columns = try a.dupe(c.Column, &.{
        .{ .data = .{ .bytes = texts } },
        .{ .data = .{ .double = doubles } },
        .{ .data = .{ .int = ints } },
        .{ .data = .{ .wide = wides } },
        .{ .data = .{ .boolean = yes } },
    });
    if (which == .some_null or which == .all_null) for (columns, bits) |*column, *all| {
        column.valid = all;
    };
    return .{ .len = len, .columns = columns };
}

/// The step hands on what it gets, so not even the sign of a zero may change.
fn same(a: ?rows.Value, b: ?rows.Value) bool {
    const x = a orelse return b == null;
    const y = b orelse return false;
    if (x == .double) return y == .double and @as(u64, @bitCast(x.double)) == @as(u64, @bitCast(y.double));
    return x.equal(y);
}

/// Compares what goes out with the rows it should be, one after another.
const Out = struct {
    plain: c.Tile,
    at: usize,
    end: usize,
    enough: bool = false,

    fn of(plain: c.Tile, plan: c.LimitPlan) Out {
        const from = @min(plan.offset, plain.len);
        const end = if (plan.limit) |most| @min(plain.len, from + most) else plain.len;
        return .{ .plain = plain, .at = from, .end = end };
    }

    fn follow(out: *Out, worker: c.StepWorker, first: c.Reply) !void {
        var reply = first;
        while (true) {
            if (reply.output) |offer| try out.take(offer.tile);
            if (reply.enough != null) out.enough = true;
            if (reply.flow == .next) return;
            reply = try worker.more(worker.ctx);
        }
    }

    fn take(out: *Out, tile: c.Tile) !void {
        try shapes.check(tile, null);
        try t.expectEqual(out.plain.columns.len, tile.columns.len);
        for (0..tile.len) |lane| {
            if (!c.isSet(tile.keep, lane)) continue;
            if (out.at == out.end) return error.TooManyRows;
            for (out.plain.columns, tile.columns, 0..) |want, got, id| {
                if (same(rows.value(want, out.at), rows.value(got, lane))) continue;
                std.debug.print("row {d}, column {d}: want {any}, got {any}\n", .{
                    out.at, id, rows.value(want, out.at), rows.value(got, lane),
                });
                return error.TestExpectedEqual;
            }
            out.at += 1;
        }
    }
};

/// For which forms of the first column a path was taken with which `keep`.
const Seen = std.EnumArray(shapes.Path, [shapes.Said.all.len][std.enums.values(shapes.Keep).len]bool);

const Running = struct {
    step: c.RunningStep,
    plan: c.LimitPlan,
    /// Whether the tiles have to wait for a segment without rows, which another worker ends after the last of them.
    waits: bool,
    out: Out,
    /// The first segment that has not ended.
    open: u64,

    fn start(plain: c.Tile, plan: c.LimitPlan, waits: bool) !Running {
        const step: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = schema, .op = .{ .limit = plan } };
        const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 1 << 40 };
        const running = try limit.start(step, &.{}, lease, 2, evaluator);
        return .{ .step = running, .plan = plan, .waits = waits, .out = .of(plain, plan), .open = @intFromBool(waits) };
    }

    fn take(one: *Running, lent: c.Tile) !void {
        var tile = lent;
        tile.segment += @intFromBool(one.waits);
        try one.endBefore(tile.segment);
        if (one.out.enough) return;
        const reads = one.step.worker(one.step.ctx, 1);
        try one.out.follow(reads, try reads.tile(reads.ctx, tile));
    }

    fn endBefore(one: *Running, segment: u64) !void {
        const reads = one.step.worker(one.step.ctx, 1);
        while (one.open < segment and !one.out.enough) : (one.open += 1)
            try one.out.follow(reads, try reads.endSegment(reads.ctx, one.open, null));
    }

    fn finish(one: *Running) !void {
        try one.endBefore(one.open + 1);
        const plain = one.out.plain;
        const from = @min(one.plan.offset, plain.len);
        if (one.waits) {
            if (one.out.at != from) return error.TestUnexpectedResult; // rows came before their turn
            const other = one.step.worker(one.step.ctx, 0);
            try one.out.follow(other, try other.endSegment(other.ctx, 0, null));
        }
        try t.expectEqual(one.out.end, one.out.at);
        if (one.plan.limit) |most| try t.expectEqual(plain.len - from >= most, one.out.enough);
    }
};

test "spine limit: the rows are the same in whatever way tiles say them, straight out, cut or after a wait" {
    var seen: Seen = .initFill(@splat(@splat(false)));
    for (std.enums.values(Example)) |which| {
        errdefer std.debug.print("rows: {t}\n", .{which});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const plain = try example(arena.allocator(), which);
        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();
        while (ways.next()) |way| {
            errdefer way.print();
            var running: [2 * plans.len]Running = undefined;
            var begun: usize = 0;
            defer for (running[0..begun]) |one| one.step.deinit(one.step.ctx);
            for (&running, 0..) |*one, i| {
                one.* = try .start(plain, plans[i / 2], i % 2 == 1);
                begun += 1;
            }
            for (&shapes.ran) |*path| path.store(false, .monotonic);
            var tile_no: usize = 0;
            while (try way.next()) |tile| : (tile_no += 1) {
                for (&running) |*one| {
                    errdefer std.debug.print("{any}, waits: {}\n", .{ one.plan, one.waits });
                    try one.take(tile);
                }
                const said = way.said(tile_no, 0);
                const form = for (shapes.Said.all, 0..) |form, i| {
                    if (std.meta.eql(form, said)) break i;
                } else unreachable;
                for (std.enums.values(shapes.Path)) |path| if (shapes.ran[@backingInt(path)].swap(false, .monotonic)) {
                    seen.getPtr(path)[form][@backingInt(way.keep(tile_no))] = true;
                };
            }
            for (&running) |*one| {
                errdefer std.debug.print("{any}, waits: {}\n", .{ one.plan, one.waits });
                try one.finish();
            }
        }
    }
    for (std.enums.values(shapes.Path)) |path| for (shapes.Said.all, seen.get(path)) |said, by_keep| {
        for (std.enums.values(shapes.Keep), by_keep) |keep, yes| {
            const drops = keep == .drops_values or keep == .drops_nulls;
            const wanted = switch (path) {
                .limit_passes_on => true,
                .limit_cuts_lanes => keep == .absent,
                .limit_cuts_kept => keep != .absent,
                .limit_waits_whole => !drops,
                .limit_waits_kept => drops,
                else => continue,
            };
            if (yes or !wanted) continue;
            std.debug.print("{t} was never taken for {any} with keep {t}\n", .{ path, said, keep });
            return error.TestUnexpectedResult;
        }
    };
}
