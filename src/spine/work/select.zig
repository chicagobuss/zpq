//! The rows step: WHERE or HAVING, then the SELECT list. It holds nothing, so what comes out is still in input order.
//!
//! A row that fails, by an overflow for example, fails the query only if it is wanted. A LIMIT may have all its rows
//! before that one, wherever the tile ends. So the rows before it go out first, and the error comes when the next step
//! asks for more.

const std = @import("std");
const c = @import("../contract.zig");
const passing = @import("../passing.zig").passing;
const stage = @import("../stage.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const Remembering = @import("results_by_entry.zig").Remembering;

fn kept(keep: []const u64, n: usize) u64 {
    if (keep.len == 0) return n;
    var total: u64 = 0;
    for (keep, 0..) |word, i| {
        const left = n - i * 64;
        const bits = if (left >= 64) word else word & ((@as(u64, 1) << @intCast(left)) - 1);
        total += @popCount(bits);
    }
    return total;
}

pub fn start(step: c.Step, _: []const c.Product, lease: c.Lease, workers: usize, evaluator: c.Evaluator) !c.RunningStep {
    const a = lease.allocator;
    const all = try a.alloc(Select.Worker, workers);
    errdefer a.free(all);
    const counted = try a.alloc(c.Seen, workers);
    errdefer a.free(counted);
    const s = try a.create(Select);
    errdefer a.destroy(s);
    @memset(counted, .{});
    s.* = .{ .plan = step.op.rows, .lease = lease, .workers = all, .counted = counted };
    for (s.workers, 0..) |*w, n|
        w.* = .{ .shared = s, .n = n, .scratch = .of(a, lease.bytes, workers), .programs = .{ .evaluator = evaluator } };
    errdefer for (s.workers) |*w| w.programs.deinit(a);
    const project = s.plan.project orelse &.{};
    const programs = try a.alloc(c.ProgramId, project.len + 1);
    defer a.free(programs);
    @memcpy(programs[0..project.len], project);
    if (s.plan.filter) |filter| programs[project.len] = filter;
    const asked = programs[0 .. project.len + @intFromBool(s.plan.filter != null)];
    for (s.workers) |*w| w.programs = try .init(a, evaluator, asked, lease.bytes, workers);
    return stage.running(Select, s);
}

const Select = struct {
    const Reply = stage.Reply(@This());
    plan: c.RowsPlan,
    lease: c.Lease,
    workers: []Worker,
    counted: []c.Seen,

    pub const Worker = struct {
        shared: *Select,
        n: usize,
        /// What the last result is made of. The next one takes its place.
        scratch: Scratch,
        programs: Remembering,
        /// The tile at hand, and how many of its rows are through.
        input: c.Tile = .{ .columns = &.{}, .len = 0 },
        done: usize = 0,

        pub fn tile(w: *Worker, input: c.Tile) !Reply {
            w.input = input;
            w.done = 0;
            return w.more();
        }

        /// The rest of the tile, which nearly always is all of it, or as much of that as doesn't fail.
        pub fn more(w: *Worker) !Reply {
            var n = w.input.len - w.done;
            while (true) {
                w.scratch.clear();
                const some = try w.part(n);
                const out = w.apply(some) catch |err| {
                    if (err == error.OutOfMemory or n <= 1) return err;
                    n /= 2;
                    continue;
                };
                w.count(some, out);
                w.done += n;
                return .{
                    .output = if (out) |rest| .{ .tile = rest } else null,
                    .flow = if (w.done < w.input.len) .more else .next,
                };
            }
        }

        /// The next `n` rows, as a tile that leaves out all others.
        fn part(w: *Worker, n: usize) !c.Tile {
            var some = w.input;
            if (n == some.len) return some;
            const keep = try w.scratch.allocator().alloc(u64, (some.len + 63) / 64);
            @memset(keep, 0);
            for (w.done..w.done + n) |lane| if (c.isSet(some.keep, lane)) {
                keep[lane / 64] |= @as(u64, 1) << @intCast(lane % 64);
            };
            some.keep = keep;
            return some;
        }

        /// Null if no row is left.
        fn apply(w: *Worker, input: c.Tile) !?c.Tile {
            const s = w.shared;
            const lease: c.Lease = .{ .allocator = w.scratch.allocator(), .bytes = s.lease.bytes };
            var out = input;
            out.passed_filter = null;
            // The reader may have proven already that all these rows pass.
            if (s.plan.filter) |filter| if (input.passed_filter != filter) {
                const passes = try w.programs.eval(filter, input, lease);
                const keep = try lease.allocator.alloc(u64, (input.len + 63) / 64);
                if (!try passing(keep, passes, input)) return null;
                out.keep = keep;
            };
            if (s.plan.project) |proj| {
                const columns = try lease.allocator.alloc(c.Column, proj.len);
                for (columns, proj) |*column, program| column.* = try w.programs.eval(program, out, lease);
                out.columns = columns;
            }
            return out;
        }

        /// Count the WHERE matches of a part that succeeded. The reader already counted a tile it filtered itself.
        fn count(w: *Worker, input: c.Tile, out: ?c.Tile) void {
            const s = w.shared;
            const filter = s.plan.filter orelse return;
            if (input.passed_filter == filter) return;
            const keep = if (out) |got| got.keep else return;
            s.counted[w.n].matched += kept(keep, input.len);
        }

        /// The reader has proven that all of an undecoded row group passes.
        pub fn frame(_: *Worker, input: c.Frame) !Reply {
            return .{ .output = .{ .frame = input } };
        }
    };

    pub fn deinit(s: *Select) void {
        const a = s.lease.allocator;
        for (s.workers) |*w| {
            w.scratch.deinit();
            w.programs.deinit(a);
        }
        a.free(s.workers);
        a.free(s.counted);
        a.destroy(s);
    }
};

test "select: rows before one that fails go out, and the error comes only when more is asked for" {
    const t = std.testing;
    const Fails = struct {
        at: usize,
        failure: anyerror = error.Overflow,
        calls: usize = 0,

        /// Program 0 is a condition that every third row fails to meet, and 1 the row's number. Both fail at one row.
        fn evaluate(ctx: *const anyopaque, program: c.ProgramId, tile: c.Tile, lease: c.Lease) anyerror!c.Column {
            const e: *@This() = @ptrCast(@alignCast(@constCast(ctx)));
            e.calls += 1;
            const numbers = try lease.allocator.alloc(i64, tile.len);
            const yes = try lease.allocator.alloc(bool, tile.len);
            for (numbers, yes, 0..) |*number, *y, i| if (c.isSet(tile.keep, i)) {
                if (i == e.at) return e.failure;
                number.* = @intCast(i);
                y.* = i % 3 != 0;
            };
            return .{ .data = if (program == c.ProgramId.of(0)) .{ .boolean = yes } else .{ .int = numbers } };
        }
    };
    const step: c.Step = .{
        .relation = .of(0),
        .schema = &.{},
        .inputs = &.{},
        .op = .{ .rows = .{ .filter = .of(0), .project = &.{.of(1)} } },
    };
    const lent: c.Lease = .{ .allocator = t.allocator, .bytes = 1 << 20 };
    var odd: [16]u64 = @splat(0xaaaaaaaaaaaaaaaa);
    for ([_]usize{ 1, 2, 63, 64, 65, 1000 }) |len| for ([_][]const u64{ &.{}, odd[0 .. (len + 63) / 64] }) |keep| {
        for ([_]usize{ 0, 1, 2, 31, 64, 998, 999, 5000 }) |at| {
            var fails: Fails = .{ .at = at };
            const running = try start(step, &.{}, lent, 1, .{ .ctx = &fails, .evaluate = Fails.evaluate });
            defer running.deinit(running.ctx);
            const w = running.worker(running.ctx, 0);
            const wanted = at < len and c.isSet(keep, at);
            var next: usize = 0;
            var failed = false;
            var reply: anyerror!c.Reply = w.tile(w.ctx, .{ .columns = &.{}, .len = len, .keep = keep });
            while (reply) |got| {
                if (got.output) |offer| for (0..len) |lane| if (c.isSet(offer.tile.keep, lane)) {
                    while (next % 3 == 0 or !c.isSet(keep, next)) next += 1;
                    try t.expectEqual(next, lane);
                    try t.expectEqual(@as(i64, @intCast(lane)), offer.tile.columns[0].data.int[lane]);
                    next += 1;
                };
                if (got.flow == .next) break;
                reply = w.more(w.ctx);
            } else |err| {
                try t.expectEqual(error.Overflow, err);
                failed = true;
            }
            try t.expectEqual(wanted, failed);
            for (next..if (failed) at else len) |i| try t.expect(i % 3 == 0 or !c.isSet(keep, i));
            // It costs nothing where no row fails. The first row by itself meets the condition in no case.
            if (!wanted) try t.expectEqual(@as(usize, if (len == 1) 1 else 2), fails.calls);
        }
    };
    // With less at once memory might do, but that is not for a step to try.
    var fails: Fails = .{ .at = 5, .failure = error.OutOfMemory };
    const running = try start(step, &.{}, lent, 1, .{ .ctx = &fails, .evaluate = Fails.evaluate });
    defer running.deinit(running.ctx);
    const w = running.worker(running.ctx, 0);
    try t.expectError(error.OutOfMemory, w.tile(w.ctx, .{ .columns = &.{}, .len = 10 }));
    try t.expectEqual(1, fails.calls);
}

test "select: a step that gets no memory to start gives back what it had" {
    const Starts = struct {
        fn once(a: std.mem.Allocator) !void {
            const step: c.Step = .{ .relation = .of(0), .schema = &.{}, .inputs = &.{}, .op = .{ .rows = .{ .project = &.{} } } };
            const running = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 3, .{ .ctx = undefined, .evaluate = undefined });
            running.deinit(running.ctx);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Starts.once, .{});
}

test "select: the first row that fails says what the error is, whichever program was evaluated first" {
    const t = std.testing;
    const Fails = struct {
        /// Where the condition and the two columns fail, in the order they are evaluated in.
        at: [3]usize,
        /// The one row that doesn't meet the condition.
        unmet: usize,

        fn evaluate(ctx: *const anyopaque, program: c.ProgramId, tile: c.Tile, lease: c.Lease) anyerror!c.Column {
            const f: *const @This() = @ptrCast(@alignCast(ctx));
            const errors = [_]anyerror{ error.InFilter, error.InFirst, error.InSecond };
            const at = f.at[program.index()];
            if (at < tile.len and c.isSet(tile.keep, at)) return errors[program.index()];
            const met = try lease.allocator.alloc(bool, tile.len);
            for (met, 0..) |*m, lane| m.* = lane != f.unmet;
            return .{ .data = .{ .boolean = met } };
        }
    };
    const step: c.Step = .{
        .relation = .of(0),
        .schema = &.{},
        .inputs = &.{},
        .op = .{ .rows = .{ .filter = .of(0), .project = &.{ .of(1), .of(2) } } },
    };
    const cases = [_]struct { fails: Fails, rows: usize, err: anyerror }{
        .{ .fails = .{ .at = .{ 9, 7, 3 }, .unmet = 100 }, .rows = 3, .err = error.InSecond },
        // Without row 3, nothing fails before row 7.
        .{ .fails = .{ .at = .{ 9, 7, 3 }, .unmet = 3 }, .rows = 6, .err = error.InFirst },
        .{ .fails = .{ .at = .{ 9, 9, 9 }, .unmet = 100 }, .rows = 9, .err = error.InFilter },
        .{ .fails = .{ .at = .{ 10, 9, 9 }, .unmet = 100 }, .rows = 9, .err = error.InFirst },
        .{ .fails = .{ .at = .{ 0, 0, 0 }, .unmet = 100 }, .rows = 0, .err = error.InFilter },
    };
    for (cases) |case| {
        const lent: c.Lease = .{ .allocator = t.allocator, .bytes = 1 << 20 };
        const running = try start(step, &.{}, lent, 1, .{ .ctx = &case.fails, .evaluate = Fails.evaluate });
        defer running.deinit(running.ctx);
        const w = running.worker(running.ctx, 0);
        var out: usize = 0;
        var reply: anyerror!c.Reply = w.tile(w.ctx, .{ .columns = &.{}, .len = 16 });
        const err = while (reply) |got| : (reply = w.more(w.ctx)) {
            try t.expect(got.flow == .more);
            if (got.output) |offer| for (0..16) |lane| {
                out += @intFromBool(c.isSet(offer.tile.keep, lane));
            };
        } else |err| err;
        try t.expectEqual(case.err, err);
        try t.expectEqual(case.rows, out);
    }
}
