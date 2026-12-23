//! The driver against a reader and steps small enough to see through: one column of integers, segments given as lists.

const std = @import("std");
const c = @import("contract.zig");
const drive = @import("drive.zig");
const spawn = @import("../core/spawn.zig");
const blocking = @import("../core/blocking.zig");
const stage = @import("stage.zig");

const none = std.math.maxInt(usize);

// ---- the plan ----

fn noProgram(_: *const anyopaque, _: c.ProgramId, _: c.Tile, _: c.Lease) anyerror!c.Column {
    return error.UnknownExpression;
}

const evaluator: c.Evaluator = .{ .ctx = "", .evaluate = noProgram };
const schema: c.Schema = &.{.{ .name = "n", .meaning = .{ .int = .{} } }};
const sources = [_]c.Source{
    .{ .name = "a", .schema = schema, .versions = &.{"1"}, .replayable = true },
    .{ .name = "b", .schema = schema, .versions = &.{"1"}, .replayable = true },
};
const unpinned = [_]c.Source{ sources[0], .{ .name = "b", .schema = schema, .versions = &.{""}, .replayable = true } };
const bound: c.Bound = .{ .sources = &sources, .relations = &.{}, .evaluator = evaluator, .root = .of(0) };

/// Steps the plans below pick from. `rows` hands every row on `times` over, `sort` hands rows out in order up to a
/// limit, `group` adds them up.
const steps = [_]c.Step{
    // 0 to 2 read; 1 with two pumps
    read(.of(0), 0),
    read(.of(0), 2),
    read(.of(1), 0),
    // 3 to 7 take rows
    step(.{ .rows = .{} }, &.{}),
    step(.{ .sort = .{} }, &.{}),
    step(.{ .sort = .{ .limit = 5 } }, &.{}),
    step(.{ .group = .{ .keys = &.{}, .totals = &.{} } }, &.{}),
    step(.{ .sort = .{} }, &.{.of(6)}),
    // 8 is a table of keys, and 9 reads only where those are
    step(.{ .build = .{ .keys = &.{.of(0)} } }, &.{}),
    step(.{ .read = .{ .source = .of(1), .columns = &.{.of(0)}, .cuts = &.{
        .{ .column = .{ .id = .of(0), .set = .all, .keep_null = false } },
        .{ .keys_of = .{ .producer = .of(8), .column = .of(0) } },
    } } }, &.{.of(8)}),
    // 10 and 11 are 0 with a cut, not the same one
    step(.{ .read = .{ .source = .of(0), .columns = &.{.of(0)}, .cuts = &.{
        .{ .column = .{ .id = .of(0), .set = .all, .keep_null = false } },
    } } }, &.{}),
    step(.{ .read = .{ .source = .of(0), .columns = &.{.of(0)}, .cuts = &.{
        .{ .column = .{ .id = .of(0), .set = .all, .keep_null = true } },
    } } }, &.{}),
};

fn step(op: c.Step.Op, inputs: []const c.StepId) c.Step {
    return .{ .relation = .of(0), .inputs = inputs, .schema = schema, .op = op };
}

fn read(source: c.SourceId, jobs: usize) c.Step {
    return step(.{ .read = .{ .source = source, .columns = &.{.of(0)}, .window = .{ .jobs = jobs } } }, &.{});
}

const Shape = []const c.Phase;
const in_order: Shape = &.{.{ .arms = &.{.{ .read = .of(0), .steps = &.{.of(3)} }}, .into = .of(4) }};
const limited: Shape = &.{.{ .arms = &.{.{ .read = .of(0), .steps = &.{.of(3)} }}, .into = .of(5) }};
const limited_with_pumps: Shape = &.{.{ .arms = &.{.{ .read = .of(1), .steps = &.{.of(3)} }}, .into = .of(5) }};
const both_files: Shape = &.{.{ .arms = &.{ .{ .read = .of(0), .steps = &.{.of(3)} }, .{ .read = .of(2), .steps = &.{} } }, .into = .of(5) }};
const among_keys: Shape = &.{
    .{ .arms = &.{.{ .read = .of(0), .steps = &.{} }}, .into = .of(8) },
    .{ .arms = &.{.{ .read = .of(9), .steps = &.{} }}, .into = .of(4) },
};
const summed: Shape = &.{
    .{ .arms = &.{.{ .read = .of(0), .steps = &.{.of(3)} }}, .into = .of(6) },
    .{ .arms = &.{.{ .read = .of(6), .steps = &.{} }}, .into = .of(4) },
};

fn attemptOf(phases: Shape, workers: usize, edges: []const c.Edge) c.Attempt {
    return .{
        .steps = &steps,
        .phases = phases,
        .workers = workers,
        .budget = .{ .peak = 1 << 20 },
        .edges = edges,
    };
}

// ---- the disk ----

const Piece = union(enum) { rows: []const i64, damage };
const File = []const []const Piece;

const Disk = struct {
    files: []const File,
    /// A worker further ahead of the oldest open segment than this waits, as one does whose memory credit is not free.
    window: usize = none,
    /// How many workers can hold a tile at once before there is no memory for one more.
    room: usize = none,
    /// What a tile needs at least, for when there was no room.
    need: usize = 0,
    /// Reading this segment takes until so many others have been read, or until nobody reads on for a while.
    slow: ?struct { segment: usize, others: usize } = null,
    /// How many segments were finished when the slow one went on.
    finished_early: usize = 0,
    /// What the reader says of its first segments, and how often a later one was begun before those were through.
    promising: ?usize = null,
    too_soon: std.atomic.Value(u32) = .init(0),
    opened: std.atomic.Value(u32) = .init(0),
    /// The first of the keys that a read was to keep to.
    key: ?i64 = null,
    pauses: u32 = 0,
    /// Workers that hold a tile, and the most there have been since the last pause ended.
    holding: std.atomic.Value(u32) = .init(0),
    most_after_pause: std.atomic.Value(u32) = .init(0),

    fn open(ctx: ?*anyopaque, lease: c.Lease, source: c.Source, plan: c.ReadPlan, workers: usize, cuts: []const c.Cut) anyerror!c.Reader {
        const disk: *Disk = @ptrCast(@alignCast(ctx.?));
        for (cuts) |cut| if (cut.column.set == .keys) {
            disk.key = cut.column.set.keys.int[0];
        };
        _ = disk.opened.fetchAdd(1, .monotonic);
        const input = try lease.allocator.create(Input);
        errdefer lease.allocator.destroy(input);
        const lanes = try lease.allocator.alloc(Input.Lane, workers);
        errdefer lease.allocator.free(lanes);
        @memset(lanes, .{});
        const file = disk.files[plan.source.index()];
        std.debug.assert(std.mem.eql(u8, source.name, sources[plan.source.index()].name));
        const closed = try lease.allocator.alloc(bool, file.len);
        @memset(closed, false);
        input.* = .{ .disk = disk, .file = file, .lease = lease, .lanes = lanes, .done = closed };
        const vtable = if (plan.window.jobs > 0) &with_pump else &without;
        return .{ .ctx = input, .vtable = vtable, .promising = disk.promising };
    }

    const without: c.Reader.VTable = .{
        .segment = Input.segment,
        .nextTile = Input.nextTile,
        .pause = Input.pause,
        .close = Input.close,
        .deinit = Input.deinit,
        .need = Input.need,
    };
    const with_pump = with: {
        var v = without;
        v.pump = Input.pump;
        break :with v;
    };
};

const Input = struct {
    disk: *Disk,
    file: File,
    lease: c.Lease,
    lanes: []Lane,
    lock: std.Io.Mutex = .init,
    done: []bool, // by segment, under the lock
    state: std.atomic.Value(u32) = .init(running),
    resumed: bool = false,

    const running = 0;
    const paused = 1;
    const over = 2;
    const Lane = struct {
        segment: ?usize = null,
        piece: usize = 0,
        row: u64 = 0,
        buffer: [8]i64 = undefined,
        column: [1]c.Column = undefined,
        holds: bool = false,
    };

    fn of(ctx: *anyopaque) *Input {
        return @ptrCast(@alignCast(ctx));
    }

    fn segment(ctx: *anyopaque, worker: usize, n: usize, from_row: u64) anyerror!bool {
        const in = of(ctx);
        std.debug.assert(in.state.load(.acquire) != over);
        if (n >= in.file.len) return false;
        if (in.disk.promising) |mark| if (n >= mark and in.oldest() < mark) {
            _ = in.disk.too_soon.fetchAdd(1, .monotonic);
        };
        const lane = &in.lanes[worker];
        lane.* = .{ .segment = n };
        while (lane.row < from_row) : (lane.piece += 1) lane.row += in.file[n][lane.piece].rows.len;
        std.debug.assert(lane.row == from_row);
        return true;
    }

    fn nextTile(ctx: *anyopaque, worker: usize, feedback: c.Feedback) anyerror!?c.Offer {
        const in = of(ctx);
        const lane = &in.lanes[worker];
        in.giveBack(lane);
        const n = lane.segment orelse return null;
        while (in.state.load(.acquire) == running and !feedback.stop and in.oldest() +| in.disk.window < n)
            std.Thread.yield() catch {};
        if (in.disk.slow) |slow| if (slow.segment == n and lane.piece == 0) {
            var patience: usize = 2000;
            while (in.closed() < slow.others and patience > 0) : (patience -= 1) std.Thread.yield() catch {};
            in.disk.finished_early = @max(in.disk.finished_early, in.closed());
        };
        if (feedback.stop or lane.piece == in.file[n].len) {
            in.finished(n);
            lane.segment = null;
            return null;
        }
        if (in.state.load(.acquire) != running) return null;
        const now = in.disk.holding.fetchAdd(1, .monotonic) + 1;
        if (now > in.disk.room) {
            _ = in.disk.holding.fetchSub(1, .monotonic);
            return error.OutOfMemory;
        }
        lane.holds = true;
        defer lane.piece += 1;
        switch (in.file[n][lane.piece]) {
            .damage => return error.DamagedPage,
            .rows => |rows| {
                @memcpy(lane.buffer[0..rows.len], rows);
                defer lane.row += rows.len;
                if (in.resumed) _ = in.disk.most_after_pause.fetchMax(now, .monotonic);
                lane.column = .{.{ .data = .{ .int = lane.buffer[0..rows.len] } }};
                return .{ .tile = .{ .columns = &lane.column, .len = rows.len, .first = lane.row } };
            },
        }
    }

    fn need(ctx: *anyopaque, worker: usize) usize {
        const in = of(ctx);
        std.debug.assert(in.lanes[worker].segment == null); // the worker has given back what it borrowed
        return in.disk.need;
    }

    /// What was lent is gone: a step that kept it instead of copying it reads nonsense.
    fn giveBack(in: *Input, lane: *Lane) void {
        if (!lane.holds) return;
        lane.holds = false;
        @memset(&lane.buffer, -999);
        _ = in.disk.holding.fetchSub(1, .monotonic);
    }

    fn oldest(in: *Input) usize {
        in.lock.lockUncancelable(blocking.io);
        defer in.lock.unlock(blocking.io);
        return std.mem.indexOfScalar(bool, in.done, false) orelse in.done.len;
    }

    fn closed(in: *Input) usize {
        in.lock.lockUncancelable(blocking.io);
        defer in.lock.unlock(blocking.io);
        return std.mem.countScalar(bool, in.done, true);
    }

    fn finished(in: *Input, n: usize) void {
        in.lock.lockUncancelable(blocking.io);
        defer in.lock.unlock(blocking.io);
        in.done[n] = true;
    }

    fn pump(ctx: *anyopaque) void {
        const in = of(ctx);
        while (in.state.load(.acquire) == running) std.Thread.yield() catch {};
    }

    fn pause(ctx: *anyopaque, on: bool) void {
        const in = of(ctx);
        std.debug.assert(in.state.load(.acquire) == @as(u32, if (on) running else paused));
        in.resumed = !on;
        if (on) in.disk.pauses += 1;
        in.state.store(if (on) paused else running, .release);
    }

    fn close(ctx: *anyopaque) void {
        of(ctx).state.store(over, .release);
    }

    fn deinit(ctx: *anyopaque) void {
        const in = of(ctx);
        for (in.lanes) |*lane| in.giveBack(lane);
        in.lease.allocator.free(in.lanes);
        in.lease.allocator.free(in.done);
        in.lease.allocator.destroy(in);
    }
};

// ---- the steps ----

/// What the steps do in a test, and what the driver did with them.
const Bench = struct {
    disk: Disk,
    sources: []const c.Source = &sources,
    times: usize = 1,
    /// From this row on the group step holds most of the memory there is.
    tight_after: usize = none,
    /// How it fails, in the first `failing` attempts.
    failing: u32 = 0,
    failure: union(enum) { none, not_proven, out_of_memory } = .none,
    attempts: std.atomic.Value(u32) = .init(0),
    live: std.atomic.Value(u32) = .init(0),
    most_live: u32 = 0,
    /// After how many rows the last step runs out of memory: in the first attempt, in the second, and so on.
    runs_out_after: []const usize = &.{},
    /// How many rows the last step can hold at once. A segment's rows stay with it until all of them are out.
    holds: usize = none,
    last_steps: usize = 0,
    /// The group step hands a row out while draining, which nobody may.
    drains_a_row: bool = false,
    out: Out = .{},

    /// The last test's bench: a step is started from its plan alone, so it finds its settings here.
    var current: *Bench = undefined;

    fn start(plan: c.Step, _: []const c.Product, lease: c.Lease, workers: usize, _: c.Evaluator) anyerror!c.RunningStep {
        const bench = current;
        const made = switch (plan.op) {
            .rows => try Repeat.create(lease.allocator, workers, bench.times),
            .sort => |sort| made: {
                defer bench.last_steps += 1;
                const room = if (bench.last_steps < bench.runs_out_after.len) bench.runs_out_after[bench.last_steps] else none;
                break :made try InOrder.create(lease.allocator, workers, sort.limit orelse none, room, bench.holds);
            },
            .group, .build => try Sum.create(lease.allocator, workers, bench, plan.op == .build),
            else => return error.Unsupported,
        };
        bench.most_live = @max(bench.most_live, bench.live.fetchAdd(1, .monotonic) + 1);
        return made;
    }

    fn run(bench: *Bench, attempts: []const c.Attempt) !void {
        current = bench;
        bench.disk.opened = .init(0);
        bench.live = .init(0);
        bench.attempts = .init(0);
        bench.last_steps = 0;
        bench.out.rows.clearRetainingCapacity();
        var of_these = bound;
        of_these.sources = bench.sources;
        const plan: c.Plan = .{ .bound = &of_these, .attempts = attempts };
        var r: c.Run = .{ .plan = &plan };
        const host: drive.Host = .{
            .allocator = std.testing.allocator,
            .open = Disk.open,
            .transport = &bench.disk,
            .start = start,
        };
        defer std.testing.expectEqual(0, bench.live.load(.monotonic)) catch unreachable;
        try drive.run(host, &r, bench.out.sink());
    }
};

const Out = struct {
    rows: std.ArrayList(i64) = .empty,
    staged: bool = true,
    /// Nothing that was written can be followed by another attempt.
    irreversible: bool = false,
    writes: usize = none, // how many succeed
    failure: anyerror = error.NoSpaceLeft,
    again: bool = false, // only one write fails
    commits: usize = 0,

    fn sink(out: *Out) c.Sink {
        const mode: c.Sink.Mode = if (out.irreversible) .irreversible else if (out.staged) .staged else .resumable;
        return .{ .ctx = out, .mode = mode, .write = write, .commit = commit, .abort = abort };
    }
    fn write(ctx: *anyopaque, offer: c.Offer) anyerror!void {
        const out: *Out = @ptrCast(@alignCast(ctx));
        if (out.writes == 0) {
            if (out.again) out.writes = none;
            return out.failure;
        }
        if (out.writes != none) out.writes -= 1;
        for (offer.tile.columns[0].data.int, 0..) |row, lane| {
            if (c.isSet(offer.tile.keep, lane)) try out.rows.append(std.testing.allocator, row);
        }
    }
    fn commit(ctx: *anyopaque) anyerror!void {
        const out: *Out = @ptrCast(@alignCast(ctx));
        out.commits += 1;
    }
    fn abort(ctx: *anyopaque) void {
        const out: *Out = @ptrCast(@alignCast(ctx));
        if (out.staged) out.rows.clearRetainingCapacity();
    }
};

/// Hands every tile on `times` over, one reply each, as a probe does with its matches.
const Repeat = struct {
    gpa: std.mem.Allocator,
    workers: []Worker,

    pub const Worker = struct {
        times: usize,
        left: usize = 0,
        input: c.Tile = undefined,
        given: u64 = 0,

        pub fn tile(w: *Worker, input: c.Tile) !c.Reply {
            if (input.first == 0) w.given = 0;
            w.input = input;
            w.left = w.times;
            return w.more();
        }
        pub fn more(w: *Worker) !c.Reply {
            if (w.left == 0) return .{};
            w.left -= 1;
            var out = w.input;
            out.first = w.given;
            w.given += out.len;
            return .{ .output = .{ .tile = out }, .flow = if (w.left > 0) .more else .next };
        }
    };

    fn create(gpa: std.mem.Allocator, workers: usize, times: usize) !c.RunningStep {
        const s = try gpa.create(Repeat);
        errdefer gpa.destroy(s);
        s.* = .{ .gpa = gpa, .workers = try gpa.alloc(Worker, workers) };
        @memset(s.workers, .{ .times = times });
        return stage.running(Repeat, s);
    }
    pub fn seal(_: *Repeat) !c.Outcome {
        return .streamed;
    }
    pub fn deinit(s: *Repeat) void {
        s.gpa.free(s.workers);
        s.gpa.destroy(s);
        _ = Bench.current.live.fetchSub(1, .monotonic);
    }
};

/// Hands rows out in the order of the segments, as soon as all before them are out, and stops at a limit. Each of its
/// tiles begins with a lane that isn't kept.
const InOrder = struct {
    gpa: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    workers: []Worker,
    lock: std.Io.Mutex = .init,
    segments: std.ArrayList(Segment) = .empty,
    head: usize = 0,
    left: usize,
    /// Rows it can hand out until it has no memory for more.
    room: usize,
    /// How many more it can hold.
    free: usize,
    emitting: bool = false,

    const Segment = struct { tiles: std.ArrayList([]const i64) = .empty, rows: usize = 0, sent: usize = 0, ended: bool = false };

    pub const Worker = struct {
        shared: *InOrder = undefined,
        column: [1]c.Column = undefined,
        emitting: bool = false,

        pub fn tile(w: *Worker, input: c.Tile) !c.Reply {
            const s = w.shared;
            s.lock.lockUncancelable(blocking.io);
            defer s.lock.unlock(blocking.io);
            const a = s.arena.allocator();
            const mine = try s.at(input.segment);
            if (s.free < input.len) return error.OutOfMemory;
            s.free -= input.len;
            mine.rows += input.len;
            try mine.tiles.append(a, try a.dupe(i64, input.columns[0].data.int));
            return s.handOut(w);
        }
        pub fn endSegment(w: *Worker, segment: u64, _: ?c.Rest) !c.Reply {
            const s = w.shared;
            s.lock.lockUncancelable(blocking.io);
            defer s.lock.unlock(blocking.io);
            (try s.at(segment)).ended = true;
            return s.handOut(w);
        }
        pub fn more(w: *Worker) !c.Reply {
            const s = w.shared;
            s.lock.lockUncancelable(blocking.io);
            defer s.lock.unlock(blocking.io);
            return s.handOut(w);
        }
    };

    fn at(s: *InOrder, segment: u64) !*Segment {
        while (s.segments.items.len <= segment) try s.segments.append(s.arena.allocator(), .{});
        return &s.segments.items[@intCast(segment)];
    }

    /// One worker at a time hands out: whoever finds rows that are next and nobody at it. The others leave theirs here.
    fn handOut(s: *InOrder, w: *Worker) !c.Reply {
        if (w.emitting) {
            w.emitting = false;
            s.emitting = false;
        }
        if (s.emitting) return .{};
        while (s.left > 0 and s.head < s.segments.items.len) {
            const segment = &s.segments.items[s.head];
            if (segment.sent < segment.tiles.items.len) {
                const rows = segment.tiles.items[segment.sent];
                if (s.room == 0) return error.OutOfMemory;
                const given = rows[0..@min(rows.len, s.left, s.room)];
                segment.sent += 1;
                s.left -= given.len;
                s.room -= given.len;
                const a = s.arena.allocator();
                w.column = .{.{ .data = .{ .int = try std.mem.concat(a, i64, &.{ &.{-1}, given }) } }};
                const keep = try a.dupe(u64, &.{~@as(u64, 1)});
                const out: c.Offer = .{ .tile = .{ .columns = &w.column, .len = 1 + given.len, .keep = keep } };
                if (s.left == 0) return .{ .output = out, .enough = s.head };
                w.emitting = true;
                s.emitting = true;
                return .{ .output = out, .flow = .more };
            }
            if (!segment.ended) break;
            s.free += segment.rows;
            s.head += 1;
        }
        return .{ .enough = if (s.left == 0) s.head else null };
    }

    fn create(gpa: std.mem.Allocator, workers: usize, limit: usize, room: usize, holds: usize) !c.RunningStep {
        const s = try gpa.create(InOrder);
        errdefer gpa.destroy(s);
        const each = try gpa.alloc(Worker, workers);
        s.* = .{ .gpa = gpa, .arena = .init(gpa), .workers = each, .left = limit, .room = room, .free = holds };
        @memset(s.workers, .{ .shared = s });
        return stage.running(InOrder, s);
    }
    pub fn seal(_: *InOrder) !c.Outcome {
        return .streamed;
    }
    pub fn deinit(s: *InOrder) void {
        s.arena.deinit();
        s.gpa.free(s.workers);
        s.gpa.destroy(s);
        _ = Bench.current.live.fetchSub(1, .monotonic);
    }
};

/// Adds everything up in two rounds of draining: first every worker hands in, then the first one adds.
const Sum = struct {
    gpa: std.mem.Allocator,
    workers: []Worker,
    bench: *Bench,
    fails: bool,
    /// Seal the sum as the only key of a table, not as a group.
    table: bool,
    rows: std.atomic.Value(usize) = .init(0),
    handed_in: std.atomic.Value(u32) = .init(0),
    total: [1]i64 = .{0},
    column: [1]c.Column = undefined,
    ballast: []u8 = &.{},

    pub const Worker = struct {
        shared: *Sum,
        n: usize,
        sum: i64 = 0,
        round: u32 = 0,

        pub fn tile(w: *Worker, input: c.Tile) !c.Reply {
            const s = w.shared;
            for (input.columns[0].data.int) |v| w.sum += v;
            const before = s.rows.fetchAdd(input.len, .monotonic);
            if (s.fails) switch (s.bench.failure) {
                .none => {},
                .not_proven => return .{ .flow = .{ .not_proven = .proof } },
                .out_of_memory => _ = try s.gpa.alloc(u8, 2 << 20),
            };
            if (before <= s.bench.tight_after and s.bench.tight_after < before + input.len) s.ballast = try s.gpa.alloc(u8, 800 << 10);
            return .{};
        }
        pub fn drain(w: *Worker) !c.Reply {
            const s = w.shared;
            w.round += 1;
            if (s.bench.drains_a_row) return .{ .output = .{ .tile = .{ .columns = &.{}, .len = 1 } }, .flow = .more };
            if (w.round == 1) {
                _ = s.handed_in.fetchAdd(1, .monotonic);
                return .{ .flow = .more };
            }
            std.debug.assert(s.handed_in.load(.monotonic) == s.workers.len);
            if (w.n == 0) for (s.workers) |other| {
                s.total[0] += other.sum;
            };
            return .{};
        }
    };

    fn create(gpa: std.mem.Allocator, workers: usize, bench: *Bench, table: bool) !c.RunningStep {
        const s = try gpa.create(Sum);
        errdefer gpa.destroy(s);
        const fails = bench.attempts.fetchAdd(1, .monotonic) < bench.failing;
        s.* = .{ .gpa = gpa, .workers = try gpa.alloc(Worker, workers), .bench = bench, .fails = fails, .table = table };
        for (s.workers, 0..) |*w, n| w.* = .{ .shared = s, .n = n };
        return stage.running(Sum, s);
    }
    pub fn seal(s: *Sum) !c.Outcome {
        s.column = .{.{ .data = .{ .int = &s.total } }};
        const keys: c.KeySet = .{ .keys = .{ .int = &s.total } };
        if (s.table) return .{ .sealed = .{ .lookup = .{ .rows = .{ .tiles = &.{} }, .index = s, .key_set = keys } } };
        return .{ .sealed = .{ .groups = .{ .ctx = s, .len = 1, .gather = gather } } };
    }
    fn gather(ctx: *const anyopaque, indices: []const usize, _: c.Lease) anyerror!c.Tile {
        const s: *const Sum = @ptrCast(@alignCast(ctx));
        std.debug.assert(indices.len == 1 and indices[0] == 0);
        return .{ .columns = &s.column, .len = 1 };
    }
    pub fn deinit(s: *Sum) void {
        s.gpa.free(s.ballast);
        s.gpa.free(s.workers);
        s.gpa.destroy(s);
        _ = Bench.current.live.fetchSub(1, .monotonic);
    }
};

// ---- the tests ----

const each_worker_count = [_]usize{ 1, 3, 8 };

fn rowsOf(comptime rows: []const i64) Piece {
    return .{ .rows = rows };
}

/// Six segments, one of them empty: 1 to 12.
const numbers: File = &.{
    &.{ rowsOf(&.{ 1, 2 }), rowsOf(&.{3}) },
    &.{rowsOf(&.{4})},
    &.{},
    &.{ rowsOf(&.{ 5, 6, 7 }), rowsOf(&.{ 8, 9 }) },
    &.{rowsOf(&.{10})},
    &.{ rowsOf(&.{11}), rowsOf(&.{12}) },
};

/// Repeat what depends on how threads interleave.
fn often(bench: *Bench, attempts: []const c.Attempt, want: anyerror![]const i64) !void {
    defer bench.out.rows.deinit(std.testing.allocator);
    for (0..200) |_| {
        const ran = bench.run(attempts);
        if (want) |rows| {
            try ran;
            try std.testing.expectEqualSlices(i64, rows, bench.out.rows.items);
        } else |err| try std.testing.expectError(err, ran);
        try std.testing.expectEqual(0, bench.disk.holding.load(.monotonic));
    }
}

test "rows come out in the order of the file with any number of workers" {
    for (each_worker_count) |workers| {
        var bench: Bench = .{ .disk = .{ .files = &.{numbers}, .window = 2 } };
        try often(&bench, &.{attemptOf(in_order, workers, &.{})}, &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 });
        bench = .{ .disk = .{ .files = &.{numbers} }, .times = 2 };
        try often(&bench, &.{attemptOf(limited, workers, &.{})}, &.{ 1, 2, 1, 2, 3 });
    }
}

test "a damaged page after a LIMIT is never an error, and one before it always is" {
    const later: File = &.{ &.{rowsOf(&.{ 1, 2 })}, &.{ rowsOf(&.{ 3, 4, 5 }), .damage }, &.{.damage}, &.{.damage} };
    const earlier: File = &.{ &.{rowsOf(&.{ 1, 2 })}, &.{ rowsOf(&.{ 3, 4 }), .damage }, &.{rowsOf(&.{ 5, 6 })}, &.{.damage} };
    for (each_worker_count) |workers| for ([_]Shape{ limited, limited_with_pumps }) |shape| {
        for ([_]usize{ 1, none }) |window| {
            var bench: Bench = .{ .disk = .{ .files = &.{later}, .window = window } };
            try often(&bench, &.{attemptOf(shape, workers, &.{})}, &.{ 1, 2, 3, 4, 5 });
            bench = .{ .disk = .{ .files = &.{earlier}, .window = window } };
            try often(&bench, &.{attemptOf(shape, workers, &.{})}, error.DamagedPage);
        }
    };
}

test "a row that cannot be written is an error even when the LIMIT is met" {
    for (each_worker_count) |workers| for (0..2) |writes| {
        var bench: Bench = .{ .disk = .{ .files = &.{numbers} } };
        defer bench.out.rows.deinit(std.testing.allocator);
        for (0..200) |_| {
            bench.out.writes = writes;
            try std.testing.expectError(error.NoSpaceLeft, bench.run(&.{attemptOf(limited, workers, &.{})}));
        }
    };
}

test "the second file is numbered after the first, and not opened when the first was enough" {
    const four: File = &.{ &.{rowsOf(&.{ 1, 2, 3 })}, &.{}, &.{rowsOf(&.{4})} };
    for (each_worker_count) |workers| {
        var bench: Bench = .{ .disk = .{ .files = &.{ four, numbers } } };
        try often(&bench, &.{attemptOf(both_files, workers, &.{})}, &.{ 1, 2, 3, 4, 1 });
        try std.testing.expectEqual(2, bench.disk.opened.load(.monotonic));
        bench = .{ .disk = .{ .files = &.{ numbers, &.{&.{.damage}} } } };
        try often(&bench, &.{attemptOf(both_files, workers, &.{})}, &.{ 1, 2, 3, 4, 5 });
        try std.testing.expectEqual(1, bench.disk.opened.load(.monotonic));
    }
}

test "a read that waits for an earlier phase's keys is opened with them" {
    for (each_worker_count) |workers| {
        var bench: Bench = .{ .disk = .{ .files = &.{ numbers, &.{&.{rowsOf(&.{ 7, 78 })}} } } };
        try often(&bench, &.{attemptOf(among_keys, workers, &.{})}, &.{ 7, 78 });
        try std.testing.expectEqual(78, bench.disk.key);
    }
}

test "nobody runs further ahead of a slow segment than two segments for each worker" {
    const file: File = &@as([40][]const Piece, @splat(&.{rowsOf(&.{1})}));
    for ([_]usize{ 2, 3, 8 }) |workers| {
        var bench: Bench = .{ .disk = .{ .files = &.{file}, .slow = .{ .segment = 0, .others = 39 } } };
        try often(&bench, &.{attemptOf(in_order, workers, &.{})}, &@as([40]i64, @splat(1)));
        try std.testing.expect(bench.disk.finished_early < 2 * workers);
        // A slow segment that fails, or a pause, lets the waiting workers go.
        const sound: [39][]const Piece = @splat(&.{rowsOf(&.{1})});
        bench = .{ .disk = .{ .files = &.{&(.{&.{.damage}} ++ sound)}, .slow = .{ .segment = 0, .others = 39 } } };
        try often(&bench, &.{attemptOf(in_order, workers, &.{})}, error.DamagedPage);
        bench = .{ .disk = .{ .files = &.{file}, .slow = .{ .segment = 0, .others = 39 } }, .tight_after = 0 };
        try often(&bench, &.{attemptOf(summed, workers, &.{})}, &.{40});
    }
}

test "what looks sufficient is read before anything else is begun, and the rest if it was not" {
    const all: []const i64 = &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 };
    for (each_worker_count) |workers| for ([_]usize{ 1, 3, 6, 9 }) |mark| {
        // The segments before the mark are read side by side, and any of them can be the last to end.
        for (0..@min(mark, 3)) |slow| {
            const others = @min(mark, workers) - 1;
            var bench: Bench = .{ .disk = .{
                .files = &.{numbers},
                .promising = mark,
                .slow = .{ .segment = slow, .others = others },
            } };
            try often(&bench, &.{attemptOf(in_order, workers, &.{})}, all);
            bench.out = .{};
            try often(&bench, &.{attemptOf(limited_with_pumps, workers, &.{})}, all[0..5]);
            try std.testing.expectEqual(0, bench.disk.too_soon.load(.monotonic));
        }
        // Whoever waits is let go by an error and by a pause, also if only one segment was open.
        const damaged: File = &.{ &.{ rowsOf(&.{1}), .damage }, &.{rowsOf(&.{2})}, &.{rowsOf(&.{3})}, &.{rowsOf(&.{4})} };
        var bench: Bench = .{ .disk = .{ .files = &.{damaged}, .promising = mark } };
        try often(&bench, &.{attemptOf(in_order, workers, &.{})}, error.DamagedPage);
        for ([_]usize{ 0, 2, 5 }) |tight_after| {
            bench = .{ .disk = .{ .files = &.{numbers}, .promising = mark }, .tight_after = tight_after };
            try often(&bench, &.{attemptOf(summed, workers, &.{})}, &.{78});
        }
        try std.testing.expectEqual(200, bench.disk.pauses);
    };
    // The threads that start may be fewer than planned.
    defer spawn.resetFailure();
    for (0..5) |started| {
        var bench: Bench = .{ .disk = .{ .files = &.{numbers}, .promising = 2 } };
        defer bench.out.rows.deinit(std.testing.allocator);
        for (0..50) |_| {
            spawn.injectFailureAfter(started);
            try bench.run(&.{attemptOf(in_order, 3, &.{})});
            try std.testing.expectEqualSlices(i64, all, bench.out.rows.items);
        }
        try std.testing.expectEqual(0, bench.disk.too_soon.load(.monotonic));
    }
}

test "a keeper short of memory gets its workers one after another, and no row is lost or counted twice" {
    for (each_worker_count) |workers| for (0..13) |tight_after| for ([_]usize{ 1, none }) |window| {
        var bench: Bench = .{ .disk = .{ .files = &.{numbers}, .window = window }, .tight_after = tight_after, .times = 3 };
        try often(&bench, &.{attemptOf(summed, workers, &.{})}, &.{78 * 3});
        try std.testing.expect(bench.disk.most_after_pause.load(.monotonic) <= 1);
        try std.testing.expectEqual(200, bench.disk.pauses);
        try std.testing.expectEqual(2, bench.most_live); // the sum, beside the step before it and then the one after
    };
}

test "a reader with no memory for one more tile gets its workers one after another, and no row is lost" {
    const edges: []const c.Edge = &.{.{ .reason = .capacity, .target = 1 }};
    for (each_worker_count) |workers| for ([_]usize{ 1, 2, 7 }) |room| for ([_]Shape{ summed, in_order }) |phases| {
        var bench: Bench = .{ .disk = .{ .files = &.{numbers}, .room = room } };
        // With a second attempt on offer, so that a start from the beginning would show.
        const attempts = [_]c.Attempt{ attemptOf(phases, workers, edges), attemptOf(phases, 1, &.{}) };
        try often(&bench, &attempts, if (phases.ptr == summed.ptr) &.{78} else &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 });
        try std.testing.expectEqual(1, bench.disk.opened.load(.monotonic));
        if (workers <= room) try std.testing.expectEqual(0, bench.disk.pauses);
    };
    // Not even one tile fits: that is no reason to go on for ever.
    var bench: Bench = .{ .disk = .{ .files = &.{numbers}, .room = 0 } };
    try often(&bench, &.{attemptOf(summed, 3, &.{})}, error.OutOfMemory);
}

test "a page that is too large for the limit isn't read again the same way" {
    const other_cut: Shape = &.{.{ .arms = &.{.{ .read = .of(11), .steps = &.{} }}, .into = .of(4) }};
    const one_cut: Shape = &.{.{ .arms = &.{.{ .read = .of(10), .steps = &.{} }}, .into = .of(4) }};
    const peak = attemptOf(summed, 1, &.{}).budget.peak;
    for (each_worker_count) |workers| for ([_]struct { usize, bool, Shape, Shape, u32 }{
        .{ peak + 1, true, summed, summed, 1 },
        .{ peak, true, summed, summed, 2 }, // it can still fit when it is alone
        .{ 0, true, summed, summed, 2 }, // nobody knows
        // The same columns with one cut each can still be two reads: the second may never come to that page.
        .{ peak + 1, false, one_cut, other_cut, 2 },
    }) |case| {
        const need, const same, const first, const then, const opened = case;
        const edges: []const c.Edge = &.{.{ .reason = .capacity, .target = 1, .same_reads = same }};
        var bench: Bench = .{ .disk = .{ .files = &.{ numbers, numbers }, .room = 0, .need = need } };
        try often(&bench, &.{ attemptOf(first, workers, edges), attemptOf(then, 1, &.{}) }, error.OutOfMemory);
        try std.testing.expectEqual(opened, bench.disk.opened.load(.monotonic));
    };
    // A step without memory is another matter, whatever the reader could say about itself.
    const edges: []const c.Edge = &.{.{ .reason = .capacity, .target = 1, .same_reads = true }};
    var bench: Bench = .{
        .disk = .{ .files = &.{numbers}, .need = peak + 1 },
        .failing = 1,
        .failure = .out_of_memory,
    };
    try often(&bench, &.{ attemptOf(summed, 3, edges), attemptOf(summed, 1, &.{}) }, &.{78});
}

test "an attempt that proves nothing or runs out of memory is followed by the one its edge names" {
    const edges: []const c.Edge = &.{ .{ .reason = .proof, .target = 1 }, .{ .reason = .capacity, .target = 1 } };
    for (each_worker_count) |workers| {
        const attempts = [_]c.Attempt{ attemptOf(summed, workers, edges), attemptOf(summed, 1, &.{}) };
        for ([_]@FieldType(Bench, "failure"){ .not_proven, .out_of_memory }, [_]anyerror{ error.NotProven, error.ExceededMemoryBudget }) |failure, err| {
            var bench: Bench = .{ .disk = .{ .files = &.{numbers} }, .failing = 1, .failure = failure };
            try often(&bench, &attempts, &.{78});
            bench = .{ .disk = .{ .files = &.{numbers} }, .failing = 2, .failure = failure };
            try often(&bench, &attempts, err);
        }
        var bench: Bench = .{ .disk = .{ .files = &.{&.{ &.{rowsOf(&.{1})}, &.{.damage} }} } };
        try often(&bench, &attempts, error.DamagedPage);
        try std.testing.expectEqual(1, bench.disk.opened.load(.monotonic));
    }
}

test "rows that are out stay out, and the next attempt writes only what comes after them" {
    const edges = [_][1]c.Edge{
        .{.{ .reason = .capacity, .target = 1, .same_rows = true }},
        .{.{ .reason = .capacity, .target = 2, .same_rows = true }},
    };
    const all: []const i64 = &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 };
    for (each_worker_count) |workers| for ([_]bool{ false, true }) |staged| {
        const attempts = [_]c.Attempt{
            attemptOf(in_order, workers, &edges[0]), attemptOf(in_order, workers, &edges[1]), attemptOf(in_order, 1, &.{}),
        };
        for (0..all.len) |first| for (0..all.len) |second| {
            var bench: Bench = .{ .disk = .{ .files = &.{numbers} }, .runs_out_after = &.{ first, second } };
            bench.out.staged = staged;
            defer bench.out.rows.deinit(std.testing.allocator);
            for (0..5) |_| {
                try bench.run(&attempts);
                try std.testing.expectEqualSlices(i64, all, bench.out.rows.items);
                try std.testing.expectEqual(3, bench.last_steps);
            }
        };
        // It has to be certain that they are the same rows: the plan says so, and the source has a known version.
        const other = [_]c.Attempt{ attemptOf(in_order, workers, &.{.{ .reason = .capacity, .target = 1 }}), attempts[2] };
        for ([_]usize{ 0, 4 }) |first| for ([_]bool{ true, false }) |promised| {
            var bench: Bench = .{ .disk = .{ .files = &.{numbers} }, .runs_out_after = &.{first} };
            if (promised) bench.sources = &unpinned;
            bench.out.staged = staged;
            const want: anyerror![]const i64 = if (first > 0 and !staged) error.OutOfMemory else all;
            try often(&bench, if (promised) &attempts else &other, want);
        };
        // What fails in the middle of a write leaves nothing to go on from, unless all of it can be taken back.
        var bench: Bench = .{ .disk = .{ .files = &.{numbers} } };
        bench.out = .{ .staged = staged, .writes = 2, .failure = error.OutOfMemory };
        defer bench.out.rows.deinit(std.testing.allocator);
        try std.testing.expectError(error.OutOfMemory, bench.run(&attempts));
        try std.testing.expectEqual(@as(usize, if (staged) 3 else 1), bench.last_steps);
        // Nor does what another worker could still write.
        bench.disk.opened = .init(0);
        const at_once: Shape = &.{.{ .arms = &.{.{ .read = .of(0), .steps = &.{} }}, .into = .of(3) }};
        for (0..200) |_| {
            bench.out = .{ .staged = staged, .rows = bench.out.rows, .writes = 0, .again = true, .failure = error.OutOfMemory };
            const ran = bench.run(&.{ attemptOf(at_once, workers, &edges[0]), attemptOf(in_order, 1, &.{}) });
            if (staged) try ran else try std.testing.expectError(error.OutOfMemory, ran);
            try std.testing.expectEqualSlices(i64, if (staged) all else &.{}, bench.out.rows.items);
        }
    };
}

test "whether an answer fits the limit doesn't depend on which segment was read first" {
    // Either of the two long segments fits, but not both, and rows are out before the first of them is read.
    const file: File = &.{ &.{rowsOf(&.{1})}, &.{rowsOf(&.{ 2, 3, 4 })}, &.{rowsOf(&.{ 5, 6, 7 })} };
    const all: []const i64 = &.{ 1, 2, 3, 4, 5, 6, 7 };
    const Case = struct { out: Out, sources: []const c.Source = &sources, same_rows: bool = true, limit: usize = 1 << 20, holds: usize = 5, ahead: bool };
    for ([_]Case{
        // Another attempt can take over, so the workers may run ahead of each other and fail.
        .{ .out = .{ .staged = true }, .sources = &unpinned, .same_rows = false, .ahead = true },
        .{ .out = .{ .staged = false }, .ahead = true },
        // None can: there is no way back, or nobody knows that the same rows would come again.
        .{ .out = .{ .irreversible = true }, .ahead = false },
        .{ .out = .{ .staged = false }, .sources = &unpinned, .ahead = false },
        .{ .out = .{ .staged = false }, .same_rows = false, .ahead = false },
        // Without a limit nothing can run out.
        .{ .out = .{ .irreversible = true }, .limit = none, .holds = none, .ahead = true },
    }) |case| for ([_]usize{ 2, 3, 8 }) |workers| for ([_]usize{ 1, 2 }) |slow| {
        const edges: []const c.Edge = &.{.{ .reason = .capacity, .target = 1, .same_rows = case.same_rows }};
        var attempts = [_]c.Attempt{ attemptOf(in_order, workers, edges), attemptOf(in_order, 1, &.{}) };
        for (&attempts) |*one| one.budget.peak = case.limit;
        var bench: Bench = .{
            .disk = .{ .files = &.{file}, .slow = .{ .segment = slow, .others = 2 } },
            .sources = case.sources,
            .holds = case.holds,
            .out = case.out,
        };
        try often(&bench, &attempts, all);
        // The last segment was through before the one in the middle only if somebody ran ahead.
        if (slow == 1) try std.testing.expectEqual(@as(usize, if (case.ahead) 2 else 1), bench.disk.finished_early);
        // Before the last phase no row is out, so all workers may read there.
        bench = .{ .disk = bench.disk, .sources = case.sources, .out = case.out };
        bench.disk.finished_early = 0;
        attempts = .{ attemptOf(summed, workers, edges), attemptOf(summed, 1, &.{}) };
        try often(&bench, &attempts, &.{28});
        try std.testing.expectEqual(2, bench.disk.finished_early);
    };
}

test "a source with fewer rows than are out already has changed" {
    const the_other: Shape = &.{.{ .arms = &.{.{ .read = .of(2), .steps = &.{} }}, .into = .of(4) }};
    const edges: []const c.Edge = &.{.{ .reason = .capacity, .target = 1, .same_rows = true }};
    for (each_worker_count) |workers| for ([_]File{ &.{&.{rowsOf(&.{ 1, 2, 3 })}}, &.{&.{rowsOf(&.{ 1, 2 })}} }, 3..) |now, rows| {
        var bench: Bench = .{ .disk = .{ .files = &.{ numbers, now } }, .runs_out_after = &.{3} };
        bench.out.staged = false;
        const attempts = [_]c.Attempt{ attemptOf(in_order, workers, edges), attemptOf(the_other, 1, &.{}) };
        try often(&bench, &attempts, if (rows == 3) &.{ 1, 2, 3 } else error.SourceChanged);
    };
}

test "the answer is the same when only some threads start, or none" {
    defer spawn.resetFailure();
    for ([_]Shape{ in_order, limited, limited_with_pumps, summed }) |shape| for (0..5) |started| {
        const want: []const i64 = if (shape.ptr == summed.ptr) &.{78} else if (shape.ptr == in_order.ptr)
            &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 }
        else
            &.{ 1, 2, 3, 4, 5 };
        var bench: Bench = .{ .disk = .{ .files = &.{numbers}, .window = 1 } };
        defer bench.out.rows.deinit(std.testing.allocator);
        for (0..50) |_| {
            spawn.injectFailureAfter(started);
            try bench.run(&.{attemptOf(shape, 3, &.{})});
            try std.testing.expectEqualSlices(i64, want, bench.out.rows.items);
        }
    };
}

test "a plan that would lose its answer is refused, not committed" {
    for (each_worker_count) |workers| {
        var bench: Bench = .{ .disk = .{ .files = &.{numbers} }, .drains_a_row = true };
        try std.testing.expectError(error.UnexpectedDrainOutput, bench.run(&.{attemptOf(summed, workers, &.{})}));
        try std.testing.expectEqual(0, bench.out.commits);
        bench.drains_a_row = false;
        try std.testing.expectError(error.AnswerNotHandedOut, bench.run(&.{attemptOf(summed[0..1], workers, &.{})}));
        const streams_twice: Shape = &.{ in_order[0], limited[0] };
        try std.testing.expectError(error.OutputBeforeLastPhase, bench.run(&.{attemptOf(streams_twice, workers, &.{})}));
        try std.testing.expectEqual(0, bench.out.commits);
        bench.out.rows.deinit(std.testing.allocator);
    }
}

test "sink lifecycle: begin lease cleanup, copy endSegment with pruned & pause, staged commit OOM retry, irreversible closes retry" {
    const t = std.testing;

    // 1. Copy keeper calls Sink.endSegment once per segment (including pruned empty segment), never on pause.
    {
        const CopyPass = struct {
            alloc: std.mem.Allocator,
            workers: []Worker,
            pub const Worker = struct {
                pub fn tile(_: *Worker, input: c.Tile) !c.Reply {
                    return .{ .output = .{ .tile = input } };
                }
            };
            fn start(_: c.Step, _: []const c.Product, lease: c.Lease, workers: usize, _: c.Evaluator) !c.RunningStep {
                const s = try lease.allocator.create(@This());
                s.* = .{ .alloc = lease.allocator, .workers = try lease.allocator.alloc(Worker, workers) };
                return stage.running(@This(), s);
            }
            pub fn seal(_: *@This()) !c.Outcome {
                return .streamed;
            }
            pub fn deinit(s: *@This()) void {
                s.alloc.free(s.workers);
                s.alloc.destroy(s);
            }
        };

        const ProbeSink = struct {
            lease_alloc: ?std.mem.Allocator = null,
            buf: []u8 = &.{},
            ended: [4]usize = .{ 0, 0, 0, 0 },
            copy_flag: bool = false,
            rows: usize = 0,
            begins: usize = 0,
            commits: usize = 0,
            aborts: usize = 0,

            fn begin(ctx: *anyopaque, lease: c.Lease, copy_segments: bool) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                self.begins += 1;
                self.lease_alloc = lease.allocator;
                self.copy_flag = copy_segments;
                self.buf = try lease.allocator.alloc(u8, 128);
            }
            fn write(ctx: *anyopaque, offer: c.Offer) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                self.rows += offer.tile.len;
            }
            fn endSegment(ctx: *anyopaque, ord: u64) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                self.ended[@intCast(ord)] += 1;
            }
            fn commit(ctx: *anyopaque) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                self.commits += 1;
                if (self.lease_alloc) |a| {
                    if (self.buf.len > 0) a.free(self.buf);
                    self.buf = &.{};
                }
            }
            fn abort(ctx: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                self.aborts += 1;
                if (self.lease_alloc) |a| {
                    if (self.buf.len > 0) a.free(self.buf);
                    self.buf = &.{};
                }
            }
        };

        // Segment 0 is pruned (empty tile list), segments 1 and 2 have rows; `.room = 1` triggers a
        // real pause mid-arm so workers drop to serial and finish without duplicating `endSegment`.
        const file_with_pruned: File = &.{
            &.{},
            &.{ rowsOf(&.{ 1, 2 }), rowsOf(&.{ 3, 4 }) },
            &.{ rowsOf(&.{ 5, 6 }), rowsOf(&.{ 7, 8 }) },
        };
        var disk: Disk = .{ .files = &.{file_with_pruned}, .room = 1 };
        const copy_steps = [_]c.Step{
            .{ .relation = .of(0), .inputs = &.{}, .schema = schema, .op = .{ .read = .{ .source = .of(0), .columns = &.{.of(0)}, .window = .{ .bytes = 1, .jobs = 1 } } } },
            .{ .relation = .of(0), .inputs = &.{}, .schema = schema, .op = .copy },
        };
        const phases = [_]c.Phase{.{ .arms = &.{.{ .read = .of(0), .steps = &.{} }}, .into = .of(1) }};
        const attempts = [_]c.Attempt{.{ .steps = &copy_steps, .phases = &phases, .workers = 3, .budget = .{ .peak = 1 << 20 } }};
        const plan: c.Plan = .{ .bound = &bound, .attempts = &attempts };
        var run_state: c.Run = .{ .plan = &plan };
        var ps: ProbeSink = .{};
        try drive.run(.{ .allocator = t.allocator, .open = Disk.open, .transport = &disk, .start = CopyPass.start }, &run_state, .{
            .ctx = &ps,
            .mode = .staged,
            .begin = ProbeSink.begin,
            .write = ProbeSink.write,
            .endSegment = ProbeSink.endSegment,
            .commit = ProbeSink.commit,
            .abort = ProbeSink.abort,
        });
        try t.expect(ps.copy_flag);
        try t.expectEqual(@as(usize, 8), ps.rows);
        try t.expectEqualSlices(usize, &.{ 1, 1, 1, 0 }, &ps.ended);
        try t.expectEqual(@as(usize, 1), ps.commits);
        try t.expectEqual(@as(usize, 0), ps.aborts);
    }

    // 2. Partial failure in Sink.begin invokes abort and frees charged memory before budget assert.
    // 3. Staged commit OOM retries on attempt 1; irreversible write/commit failure closes retry (1 header max).
    {
        const CommitSink = struct {
            mode: c.Sink.Mode,
            fail_begin_once: bool = false,
            fail_commit_once: bool = false,
            fail_after_header: bool = false,
            lease_alloc: ?std.mem.Allocator = null,
            held: []u8 = &.{},
            headers: usize = 0,
            begins: usize = 0,
            aborts: usize = 0,
            commits: usize = 0,

            fn begin(ctx: *anyopaque, lease: c.Lease, _: bool) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                self.begins += 1;
                self.lease_alloc = lease.allocator;
                self.held = try lease.allocator.alloc(u8, 64);
                if (self.fail_begin_once) {
                    self.fail_begin_once = false;
                    return error.OutOfMemory;
                }
            }
            fn write(ctx: *anyopaque, _: c.Offer) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                if (self.headers == 0) self.headers += 1;
                if (self.fail_after_header) return error.OutOfMemory;
            }
            fn commit(ctx: *anyopaque) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                if (self.headers == 0) self.headers += 1;
                if (self.fail_commit_once) {
                    self.fail_commit_once = false;
                    return error.OutOfMemory;
                }
                self.commits += 1;
                if (self.lease_alloc) |a| {
                    if (self.held.len > 0) a.free(self.held);
                    self.held = &.{};
                }
            }
            fn abort(ctx: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                self.aborts += 1;
                if (self.lease_alloc) |a| {
                    if (self.held.len > 0) a.free(self.held);
                    self.held = &.{};
                }
            }
            fn sink(self: *@This()) c.Sink {
                return .{
                    .ctx = self,
                    .mode = self.mode,
                    .begin = begin,
                    .write = write,
                    .commit = commit,
                    .abort = abort,
                };
            }
        };

        const edges = [_]c.Edge{.{ .reason = .capacity, .target = 1, .same_rows = true }};
        const attempts = [_]c.Attempt{ attemptOf(in_order, 2, &edges), attemptOf(in_order, 1, &.{}) };
        const plan: c.Plan = .{ .bound = &bound, .attempts = &attempts };

        // 2a: begin partial OOM cleans up charged memory and retries cleanly.
        {
            var bench: Bench = .{ .disk = .{ .files = &.{numbers} } };
            Bench.current = &bench;
            var s: CommitSink = .{ .mode = .staged, .fail_begin_once = true };
            var run_state: c.Run = .{ .plan = &plan };
            try drive.run(.{ .allocator = t.allocator, .open = Disk.open, .transport = &bench.disk, .start = Bench.start }, &run_state, s.sink());
            try t.expectEqual(@as(usize, 2), s.begins);
            try t.expectEqual(@as(usize, 1), s.aborts);
            try t.expectEqual(@as(usize, 1), s.commits);
        }

        // 2b: staged commit OOM retries cleanly.
        {
            var bench: Bench = .{ .disk = .{ .files = &.{numbers} } };
            Bench.current = &bench;
            var s: CommitSink = .{ .mode = .staged, .fail_commit_once = true };
            var run_state: c.Run = .{ .plan = &plan };
            try drive.run(.{ .allocator = t.allocator, .open = Disk.open, .transport = &bench.disk, .start = Bench.start }, &run_state, s.sink());
            try t.expectEqual(@as(usize, 2), s.begins);
            try t.expectEqual(@as(usize, 1), s.aborts);
            try t.expectEqual(@as(usize, 1), s.commits);
        }

        // 2c: irreversible failure right after header closes retry (only 1 attempt, 1 header).
        {
            var bench: Bench = .{ .disk = .{ .files = &.{numbers} } };
            Bench.current = &bench;
            var s: CommitSink = .{ .mode = .irreversible, .fail_after_header = true };
            var run_state: c.Run = .{ .plan = &plan };
            try t.expectError(error.OutOfMemory, drive.run(.{ .allocator = t.allocator, .open = Disk.open, .transport = &bench.disk, .start = Bench.start }, &run_state, s.sink()));
            try t.expectEqual(@as(usize, 1), s.begins);
            try t.expectEqual(@as(usize, 1), s.headers);
            try t.expectEqual(@as(usize, 1), s.aborts);
        }

        // 2d: irreversible empty-result commit failure is terminal (no retry, 1 header).
        {
            const empty_file: File = &.{};
            var bench: Bench = .{ .disk = .{ .files = &.{empty_file} } };
            Bench.current = &bench;
            var s: CommitSink = .{ .mode = .irreversible, .fail_commit_once = true };
            var run_state: c.Run = .{ .plan = &plan };
            try t.expectError(error.OutOfMemory, drive.run(.{ .allocator = t.allocator, .open = Disk.open, .transport = &bench.disk, .start = Bench.start }, &run_state, s.sink()));
            try t.expectEqual(@as(usize, 1), s.begins);
            try t.expectEqual(@as(usize, 1), s.headers);
            try t.expectEqual(@as(usize, 1), s.aborts);
        }
    }
}
