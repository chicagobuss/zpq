//! The rows step: WHERE or HAVING, then the SELECT list. It holds nothing, so what comes out is still in input order.
//!
//! A row that fails, by an overflow for example, fails the query only if it is wanted. A LIMIT may have all its rows
//! before that one, wherever the tile ends. So the rows before it go out first, and the error comes when the next step
//! asks for more.

const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const stage = @import("../stage.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;

pub fn start(step: c.Step, _: []const c.Product, lease: c.Lease, workers: usize, evaluator: c.Evaluator) !c.RunningStep {
    const a = lease.allocator;
    const s = try a.create(Select);
    errdefer a.destroy(s);
    s.* = .{ .plan = step.op.rows, .evaluator = evaluator, .lease = lease, .workers = try a.alloc(Select.Worker, workers) };
    for (s.workers) |*w| w.* = .{ .shared = s, .scratch = .of(a, lease.bytes, workers) };
    return stage.running(Select, s);
}

const Select = struct {
    const Reply = stage.Reply(@This());
    plan: c.RowsPlan,
    evaluator: c.Evaluator,
    lease: c.Lease,
    workers: []Worker,

    pub const Worker = struct {
        shared: *Select,
        /// What the last result is made of. The next one takes its place.
        scratch: Scratch,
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
                const out = w.apply(try w.part(n)) catch |err| {
                    if (err == error.OutOfMemory or n <= 1) return err;
                    n /= 2;
                    continue;
                };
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
                const passes = try s.evaluator.eval(filter, input, lease);
                const keep = try lease.allocator.alloc(u64, (input.len + 63) / 64);
                if (!try passing(keep, passes, input)) return null;
                out.keep = keep;
            };
            if (s.plan.project) |proj| {
                const columns = try lease.allocator.alloc(c.Column, proj.len);
                for (columns, proj) |*column, program| column.* = try s.evaluator.eval(program, out, lease);
                out.columns = columns;
            }
            return out;
        }

        /// The reader has proven that all of an undecoded row group passes.
        pub fn frame(_: *Worker, input: c.Frame) !Reply {
            return .{ .output = .{ .frame = input } };
        }
    };

    pub fn deinit(s: *Select) void {
        const a = s.lease.allocator;
        for (s.workers) |*w| w.scratch.deinit();
        a.free(s.workers);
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

/// The rows of `input` for which a condition is true, as bits. False if there are none.
fn passing(keep: []u64, condition: c.Column, input: c.Tile) !bool {
    if (rows.columnType(condition) != .boolean) return error.ExpectedBooleanColumn;
    var any: u64 = 0;
    for (keep, 0..) |*word, k| {
        const from = k * 64;
        const n = @min(64, input.len - from);
        var yes: [64]bool = @splat(false);
        switch (condition.data) {
            // A branch for each row would be guessed wrong half the time where half of them pass.
            .boolean => |values| if (n == 64) {
                yes = values[from..][0..64].*;
            } else @memcpy(yes[0..n], values[from..][0..n]),
            else => for (yes[0..n], from..) |*y, row| if (rows.valid(input.keep, row)) {
                if (rows.value(condition, row)) |v| y.* = v.boolean;
            },
        }
        word.* = @bitCast(@as(@Vector(64, bool), yes));
        if (input.keep.len > 0) word.* &= input.keep[k];
        if (condition.valid.len > 0) word.* &= condition.valid[k];
        any |= word.*;
    }
    return any != 0;
}

test "select: the rows a condition is true for, with NULLs and rows left out before" {
    const t = std.testing;
    var rng = std.Random.DefaultPrng.init(7);
    const random = rng.random();
    for ([_]usize{ 1, 63, 64, 65, 200 }) |n| for (0..32) |round| {
        const words = (n + 63) / 64;
        var keep: [4]u64 = undefined;
        var valid: [4]u64 = undefined;
        for (&keep, &valid) |*k, *v| {
            k.* = random.int(u64);
            v.* = random.int(u64);
        }
        var yes: [200]bool = undefined;
        var codes: [200]u32 = undefined;
        const input: c.Tile = .{ .columns = &.{}, .len = n, .keep = if (round & 1 == 0) &.{} else keep[0..words] };
        const present: []const u64 = if (round & 2 == 0) &.{} else valid[0..words];
        var some = false;
        for (yes[0..n], codes[0..n], 0..) |*y, *code, i| {
            y.* = round & 4 == 0 and random.boolean();
            const read = c.isSet(input.keep, i) and c.isSet(present, i);
            code.* = if (read) @intFromBool(y.*) else std.math.maxInt(u32);
            some = some or (read and y.*);
        }
        for ([_]c.Column{
            .{ .valid = present, .data = .{ .boolean = yes[0..n] } },
            .{ .valid = present, .data = .{ .dictionary = .{
                .values = .{ .boolean = &.{ false, true } },
                .codes = codes[0..n],
            } } },
        }) |condition| {
            var out: [4]u64 = @splat(std.math.maxInt(u64));
            try t.expectEqual(some, try passing(out[0..words], condition, input));
            for (0..words * 64) |i| {
                const wanted = i < n and yes[i] and c.isSet(input.keep, i) and c.isSet(present, i);
                try t.expectEqual(wanted, c.isSet(&out, i));
            }
        }
    };
    var out: [1]u64 = undefined;
    const ints: c.Column = .{ .data = .{ .int = &.{1} } };
    try t.expectError(error.ExpectedBooleanColumn, passing(&out, ints, .{ .columns = &.{}, .len = 1 }));
}
