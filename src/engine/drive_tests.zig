//! The driver against a reader and steps small enough to see through: one column of integers, segments given as lists.

const std = @import("std");
const c = @import("contract.zig");
const drive = @import("drive.zig");
const spawn = @import("../core/spawn.zig");
const blocking = @import("../core/blocking.zig");
const stage = @import("stage.zig");
const stored = @import("stored.zig");
const group = @import("work/group.zig");
const limit_step = @import("work/limit.zig");
const rows_mod = @import("work/rows.zig");

const none = std.math.maxInt(usize);

// ---- the plan ----

fn noProgram(_: *const anyopaque, _: c.ProgramId, _: c.Tile, _: c.Lease) anyerror!c.Column {
    return error.UnknownExpression;
}

const evaluator: c.Evaluator = .{ .ctx = "", .evaluate = noProgram };
pub const schema: c.Schema = &.{.{ .name = "n", .meaning = .{ .int = .{} } }};
const sources = [_]c.Source{
    .{ .name = "a", .schema = schema, .versions = &.{"1"}, .replayable = true },
    .{ .name = "b", .schema = schema, .versions = &.{"1"}, .replayable = true },
};
pub const unpinned = [_]c.Source{ sources[0], .{ .name = "b", .schema = schema, .versions = &.{""}, .replayable = true } };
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
    step(.{ .keys = .{ .keys = &.{.of(0)} } }, &.{}),
    step(.{ .read = .{ .source = .of(1), .columns = &.{.of(0)}, .cuts = &.{
        .{ .column = .{ .id = .of(0), .set = .all, .keep_null = false } },
        .{ .keys_of = .{ .producer = .of(8), .at = .{ .column = .of(0) } } },
    } } }, &.{.of(8)}),
    // 10 and 11 are 0 with a cut, not the same one
    step(.{ .read = .{ .source = .of(0), .columns = &.{.of(0)}, .cuts = &.{
        .{ .column = .{ .id = .of(0), .set = .all, .keep_null = false } },
    } } }, &.{}),
    step(.{ .read = .{ .source = .of(0), .columns = &.{.of(0)}, .cuts = &.{
        .{ .column = .{ .id = .of(0), .set = .all, .keep_null = true } },
    } } }, &.{}),
    // 12 is the last step of real plans
    step(.{ .limit = .{} }, &.{}),
};

fn step(op: c.Step.Op, inputs: []const c.StepId) c.Step {
    return .{ .relation = .of(0), .inputs = inputs, .schema = schema, .op = op };
}

fn read(source: c.SourceId, jobs: usize) c.Step {
    return step(.{ .read = .{ .source = source, .columns = &.{.of(0)}, .window = .{ .jobs = jobs } } }, &.{});
}

const Shape = []const c.Phase;
const in_order: Shape = &.{.{ .arms = &.{.{ .read = .of(0), .steps = &.{.of(3)} }}, .into = .of(4) }};
pub const handed_out: Shape = &.{.{ .arms = &.{.{ .read = .of(0), .steps = &.{.of(3)} }}, .into = .of(12) }};
const both_handed_out: Shape = &.{.{ .arms = &.{ .{ .read = .of(0), .steps = &.{.of(3)} }, .{ .read = .of(2), .steps = &.{} } }, .into = .of(12) }};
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

pub fn attemptOf(phases: Shape, workers: usize, edges: []const c.Edge) c.Attempt {
    return .{
        .steps = &steps,
        .phases = phases,
        .workers = workers,
        .budget = .{ .peak = 1 << 20 },
        .edges = edges,
    };
}

// ---- the disk ----

/// `passed` rows were read and none of them is wanted. While somebody has the `changing` ones, the file changes.
const Piece = union(enum) { rows: []const i64, changing: []const i64, damage, corrupt, passed };
pub const File = []const []const Piece;

const Disk = struct {
    files: []const File,
    /// What is there from the second time on that anything is opened.
    changed: ?[]const File = null,
    /// A worker further ahead of the oldest open segment than this waits, as one does whose memory credit is not free.
    window: usize = none,
    /// How many workers can hold a tile at once before there is no memory for one more.
    room: usize = none,
    /// Reading this segment takes until so many others have been read, or until nobody reads on for a while.
    slow: ?Slow = null,
    /// How many segments were finished when the slow one went on.
    finished_early: usize = 0,
    /// What the reader says of its first segments, and how often a later one was begun before those were through.
    promising: ?c.Reader.Promising = null,
    /// How many pumps it says can have something to do, and how many ran.
    pumps: usize = none,
    /// How many rows it says are to be read.
    rows: u64 = none,
    pumped: std.atomic.Value(u32) = .init(0),
    /// Supply a `rest` callback on the reader vtable (best-first top-N readers).
    with_rest: bool = false,
    /// What that says after each segment, and the last segment that the reader was told is needed.
    rests: []const c.Rest = &.{},
    last: std.atomic.Value(usize) = .init(none),
    /// If its segments are parts of row groups: how many of those come before each.
    groups_before: []const u64 = &.{},
    too_soon: std.atomic.Value(u32) = .init(0),
    opened_after_mark: std.atomic.Value(u32) = .init(0),
    opened: std.atomic.Value(u32) = .init(0),
    /// The first of the keys that a read was to keep to.
    key: ?i64 = null,
    /// How many tiles without a wanted row were read.
    passed: std.atomic.Value(u32) = .init(0),
    /// Workers that hold a tile.
    holding: std.atomic.Value(u32) = .init(0),
    /// Somebody has met a damaged page, and what it had to wait for before.
    damaged: std.atomic.Value(bool) = .init(false),
    not_before: ?*const std.atomic.Value(bool) = null,

    fn open(ctx: ?*anyopaque, lease: c.Lease, source: c.Source, plan: c.ReadPlan, workers: usize, cuts: []const c.Cut, _: c.Evaluator, _: c.Lent) anyerror!c.Reader {
        const disk: *Disk = @ptrCast(@alignCast(ctx.?));
        for (cuts) |cut| if (cut.column.set == .keys) {
            disk.key = cut.column.set.keys.int[0];
        };
        const again = disk.opened.fetchAdd(1, .monotonic) > 0;
        const input = try lease.allocator.create(Input);
        errdefer lease.allocator.destroy(input);
        const lanes = try lease.allocator.alloc(Input.Lane, workers);
        errdefer lease.allocator.free(lanes);
        @memset(lanes, .{});
        const files = if (again) disk.changed orelse disk.files else disk.files;
        const file = files[plan.source.index()];
        std.debug.assert(std.mem.eql(u8, source.name, sources[plan.source.index()].name));
        const closed = try lease.allocator.alloc(bool, file.len);
        @memset(closed, false);
        input.* = .{
            .disk = disk,
            .file = file,
            .lease = lease,
            .lanes = lanes,
            .done = closed,
            .columns = plan.columns.len,
        };
        const vtable = if (disk.with_rest)
            &with_rest_vtable
        else if (plan.window.jobs > 0)
            &with_pump
        else
            &without;
        return .{
            .ctx = input,
            .vtable = vtable,
            .promising = disk.promising,
            .groups_before = disk.groups_before,
            .rows = disk.rows,
            .pumps = disk.pumps,
        };
    }

    const Slow = struct { segment: usize, others: usize, patience: usize = 2000 };

    const without: c.Reader.VTable = .{
        .segment = Input.segment,
        .nextTile = Input.nextTile,
        .close = Input.close,
        .deinit = Input.deinit,
    };
    const with_pump = with: {
        var v = without;
        v.pump = Input.pump;
        break :with v;
    };
    const with_rest_vtable = with: {
        var v = without;
        v.rest = Input.rest;
        v.until = Input.until;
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
    /// How many columns are read: the only one, or none.
    columns: usize,
    over: std.atomic.Value(bool) = .init(false),
    /// Set once the `first_tile` target segment (`mark - 1`) has produced its first tile or ended.
    first_tile_released: std.atomic.Value(bool) = .init(false),

    const Lane = struct {
        segment: ?usize = null,
        piece: usize = 0,
        row: u64 = 0,
        buffer: [8]i64 = undefined,
        column: [1]c.Column = undefined,
        holds: bool = false,
        changed: bool = false,
    };

    fn of(ctx: *anyopaque) *Input {
        return @ptrCast(@alignCast(ctx));
    }

    fn segment(ctx: *anyopaque, worker: usize, n: usize) anyerror!bool {
        const in = of(ctx);
        std.debug.assert(!in.over.load(.acquire));
        if (n >= in.file.len) return false;
        if (in.disk.promising) |p| switch (p) {
            .segments => |mark| if (n >= mark and in.oldest() < mark) {
                _ = in.disk.too_soon.fetchAdd(1, .monotonic);
            },
            .first_tile => |mark| if (mark > 0) {
                if (n == mark - 1 and in.oldest() < n) {
                    _ = in.disk.too_soon.fetchAdd(1, .monotonic);
                } else if (n >= mark) {
                    _ = in.disk.opened_after_mark.fetchAdd(1, .monotonic);
                    if (!in.first_tile_released.load(.acquire)) {
                        _ = in.disk.too_soon.fetchAdd(1, .monotonic);
                    }
                }
            },
        };
        in.lanes[worker] = .{ .segment = n };
        return true;
    }

    fn nextTile(ctx: *anyopaque, worker: usize, feedback: c.Feedback) anyerror!?c.Next {
        const in = of(ctx);
        const lane = &in.lanes[worker];
        in.giveBack(lane);
        const n = lane.segment orelse return null;
        if (lane.changed) {
            in.finished(n);
            lane.* = .{};
            return error.SourceChanged;
        }
        while (!feedback.stop and in.oldest() +| in.disk.window < n)
            std.Thread.yield() catch {};
        if (in.disk.slow) |slow| if (slow.segment == n and lane.piece == 0) {
            var patience = slow.patience;
            while (in.closed() < slow.others and patience > 0) : (patience -= 1) std.Thread.yield() catch {};
            in.disk.finished_early = @max(in.disk.finished_early, in.closed());
        };
        if (feedback.stop or lane.piece == in.file[n].len) {
            if (in.disk.promising) |p| if (p == .first_tile and p.first_tile > 0 and n + 1 == p.first_tile) {
                in.first_tile_released.store(true, .release);
            };
            in.finished(n);
            lane.segment = null;
            return null;
        }
        const now = in.disk.holding.fetchAdd(1, .monotonic) + 1;
        if (now > in.disk.room) {
            _ = in.disk.holding.fetchSub(1, .monotonic);
            return error.OutOfMemory;
        }
        lane.holds = true;
        defer lane.piece += 1;
        if (in.disk.promising) |p| if (p == .first_tile and p.first_tile > 0 and n + 1 == p.first_tile) {
            in.first_tile_released.store(true, .release);
        };
        switch (in.file[n][lane.piece]) {
            .damage => {
                if (in.disk.not_before) |flag| if (flag != &in.disk.damaged) {
                    while (!flag.load(.acquire)) std.Thread.yield() catch {};
                };
                in.disk.damaged.store(true, .release);
                return error.DamagedPage;
            },
            .corrupt => {
                if (in.disk.not_before) |flag| while (!flag.load(.acquire)) std.Thread.yield() catch {};
                return error.CorruptPage;
            },
            .passed => {
                _ = in.disk.passed.fetchAdd(1, .monotonic);
                return .passed;
            },
            .rows, .changing => |rows, kind| {
                lane.changed = kind == .changing;
                @memcpy(lane.buffer[0..rows.len], rows);
                defer lane.row += rows.len;
                lane.column = .{.{ .data = .{ .int = lane.buffer[0..rows.len] } }};
                const columns = lane.column[0..in.columns];
                return .{ .offer = .{ .tile = .{ .columns = columns, .len = rows.len, .first = lane.row } } };
            },
        }
    }

    fn rest(ctx: *anyopaque, n: usize) c.Rest {
        const rests = of(ctx).disk.rests;
        return if (n < rests.len) rests[n] else .{};
    }

    fn until(ctx: *anyopaque, n: usize) void {
        _ = of(ctx).disk.last.fetchMin(n, .monotonic);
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
        _ = in.disk.pumped.fetchAdd(1, .monotonic);
        while (!in.over.load(.acquire)) std.Thread.yield() catch {};
    }

    fn close(ctx: *anyopaque) void {
        of(ctx).over.store(true, .release);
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
pub const Bench = struct {
    disk: Disk,
    sources: []const c.Source = &sources,
    times: usize = 1,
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
    /// How many workers the group step had, and the last one.
    workers_of: [2]usize = .{ 0, 0 },
    /// Where the last attempt ran out of memory, if it did.
    stopped: ?c.Stopped = null,
    /// What the group step was lent, by attempt.
    lent: [2]c.Lease = undefined,
    /// What `RunningStep.expects` has told it.
    coming: u64 = 0,
    out: Out = .{},
    /// Where the rows go instead of `out`.
    sink: ?c.Sink = null,
    allocator: std.mem.Allocator = std.testing.allocator,

    /// The last test's bench: a step is started from its plan alone, so it finds its settings here.
    var current: *Bench = undefined;

    fn start(plan: c.Step, products: []const c.Product, lease: c.Lease, workers: usize, e: c.Evaluator) anyerror!c.RunningStep {
        if (plan.op == .limit) return @import("work/limit.zig").start(plan, products, lease, workers, e);
        const bench = current;
        const made = switch (plan.op) {
            .rows => try Repeat.create(lease.allocator, workers, bench.times),
            .sort => |sort| made: {
                defer bench.last_steps += 1;
                bench.workers_of[1] = workers;
                const room = if (bench.last_steps < bench.runs_out_after.len) bench.runs_out_after[bench.last_steps] else none;
                break :made try InOrder.create(lease.allocator, workers, sort.limit orelse none, room, bench.holds);
            },
            .group, .keys => made: {
                bench.workers_of[0] = workers;
                bench.lent[@min(1, bench.attempts.load(.monotonic))] = lease;
                break :made try Sum.create(lease.allocator, workers, bench, plan.op == .keys);
            },
            else => return error.Unsupported,
        };
        bench.most_live = @max(bench.most_live, bench.live.fetchAdd(1, .monotonic) + 1);
        return made;
    }

    pub fn run(bench: *Bench, attempts: []const c.Attempt) !void {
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
            .allocator = bench.allocator,
            .open = Disk.open,
            .transport = &bench.disk,
            .start = start,
        };
        defer std.testing.expectEqual(0, bench.live.load(.monotonic)) catch unreachable;
        defer bench.stopped = r.stopped;
        try drive.run(host, &r, bench.sink orelse bench.out.sink());
    }
};

const Out = struct {
    rows: std.ArrayList(i64) = .empty,
    staged: bool = true,
    /// Nothing that was written can be followed by another attempt.
    irreversible: bool = false,
    /// It gets all rows again and compares them with those that are out.
    rechecked: bool = false,
    /// So many of them have come again.
    made: usize = 0,
    writes: usize = none, // how many succeed
    failure: anyerror = error.NoSpaceLeft,
    again: bool = false, // only one write fails
    commits: usize = 0,

    fn sink(out: *Out) c.Sink {
        const mode: c.Sink.Mode = if (out.irreversible) .irreversible else if (out.rechecked) .rechecked else if (out.staged) .staged else .resumable;
        return .{ .ctx = out, .mode = mode, .begin = begin, .write = write, .commit = commit, .abort = abort };
    }
    fn begin(ctx: *anyopaque, _: c.Lease) anyerror!void {
        const out: *Out = @ptrCast(@alignCast(ctx));
        out.made = 0;
    }
    fn write(ctx: *anyopaque, offer: c.Offer) anyerror!void {
        const out: *Out = @ptrCast(@alignCast(ctx));
        if (out.writes == 0) {
            if (out.again) out.writes = none;
            return out.failure;
        }
        if (out.writes != none) out.writes -= 1;
        for (offer.tile.columns[0].data.int, 0..) |row, lane| {
            if (!c.isSet(offer.tile.keep, lane)) continue;
            defer out.made += 1;
            if (out.rechecked and out.made < out.rows.items.len) {
                if (out.rows.items[out.made] != row) return error.SourceChanged;
            } else try out.rows.append(std.testing.allocator, row);
        }
    }
    fn commit(ctx: *anyopaque) anyerror!void {
        const out: *Out = @ptrCast(@alignCast(ctx));
        if (out.rechecked and out.made < out.rows.items.len) return error.SourceChanged;
        out.commits += 1;
    }
    fn abort(ctx: *anyopaque) void {
        const out: *Out = @ptrCast(@alignCast(ctx));
        if (out.staged and !out.rechecked) out.rows.clearRetainingCapacity();
    }
};

/// Hands every tile on `times` over, one reply each, as a probe does with its matches.
const Repeat = struct {
    const Reply = stage.Reply(@This());
    gpa: std.mem.Allocator,
    workers: []Worker,

    pub const Worker = struct {
        times: usize,
        left: usize = 0,
        input: c.Tile = undefined,
        given: u64 = 0,

        pub fn tile(w: *Worker, input: c.Tile) !Reply {
            if (input.first == 0) w.given = 0;
            w.input = input;
            w.left = w.times;
            return w.more();
        }
        pub fn more(w: *Worker) !Reply {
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
    pub fn deinit(s: *Repeat) void {
        s.gpa.free(s.workers);
        s.gpa.destroy(s);
        _ = Bench.current.live.fetchSub(1, .monotonic);
    }
};

/// Hands rows out in the order of the segments, as soon as all before them are out, and stops at a limit. Each of its
/// tiles begins with a lane that isn't kept.
const InOrder = struct {
    const Reply = stage.Reply(@This());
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

        pub fn tile(w: *Worker, input: c.Tile) !Reply {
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
        pub fn endSegment(w: *Worker, segment: u64, _: ?c.Rest) !Reply {
            const s = w.shared;
            s.lock.lockUncancelable(blocking.io);
            defer s.lock.unlock(blocking.io);
            (try s.at(segment)).ended = true;
            return s.handOut(w);
        }
        pub fn more(w: *Worker) !Reply {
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
    fn handOut(s: *InOrder, w: *Worker) !Reply {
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
                // Every lane but the first, and no bit after the last one.
                const keep = try a.dupe(u64, &.{((@as(u64, 2) << @intCast(given.len)) - 1) & ~@as(u64, 1)});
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
    const Reply = stage.Reply(@This());
    pub const can_run_ahead = true;
    gpa: std.mem.Allocator,
    workers: []Worker,
    bench: *Bench,
    fails: bool,
    /// Seal the sum as the only key of a table, not as a group.
    table: bool,
    coming: u64 = none,
    handed_in: std.atomic.Value(u32) = .init(0),
    total: [1]i64 = .{0},
    column: [1]c.Column = undefined,

    pub const Worker = struct {
        shared: *Sum,
        n: usize,
        sum: i64 = 0,
        round: u32 = 0,

        pub fn tile(w: *Worker, input: c.Tile) !Reply {
            const s = w.shared;
            for (input.columns[0].data.int) |v| w.sum += v;
            if (s.fails) switch (s.bench.failure) {
                .none => {},
                .not_proven => return .{ .flow = .{ .not_proven = .proof } },
                .out_of_memory => _ = try s.gpa.alloc(u8, 2 << 20),
            };
            return .{};
        }
        pub fn drain(w: *Worker) !c.Drained {
            const s = w.shared;
            w.round += 1;
            if (w.round == 1) {
                _ = s.handed_in.fetchAdd(1, .monotonic);
                return .again;
            }
            std.debug.assert(s.handed_in.load(.monotonic) == s.workers.len);
            if (w.n == 0) for (s.workers) |other| {
                s.total[0] += other.sum;
            };
            return .done;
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
    pub fn expects(s: *Sum, rows: u64) !void {
        s.coming = rows;
    }
    pub fn seal(s: *Sum) !c.Outcome {
        s.bench.coming = s.coming;
        s.column = .{.{ .data = .{ .int = &s.total } }};
        const keys: c.KeySet = .{ .keys = .{ .int = &s.total } };
        if (s.table) return .{ .sealed = .{ .keys = .{ .index = s, .key_set = keys } } };
        return .{ .sealed = .{ .groups = .{ .ctx = s, .len = 1, .gather = gather } } };
    }
    fn gather(ctx: *const anyopaque, indices: []const usize, _: c.Lease) anyerror!c.Tile {
        const s: *const Sum = @ptrCast(@alignCast(ctx));
        std.debug.assert(indices.len == 1 and indices[0] == 0);
        return .{ .columns = &s.column, .len = 1 };
    }
    pub fn deinit(s: *Sum) void {
        s.gpa.free(s.workers);
        s.gpa.destroy(s);
        _ = Bench.current.live.fetchSub(1, .monotonic);
    }
};

/// A sink with a keeper of its own, which adds up all rows. A tile is only lent to the worker that it was given to. So
/// that one lets the others do the work, and stays until it's done.
const Helped = struct {
    const Reply = stage.Reply(@This());

    /// How long a worker waits for help before it adds up a tile by itself. How often it had to.
    patience: usize = 0,
    alone: usize = 0,
    /// What a worker without a segment fails with, after its first tile and not before anybody has met a damaged page.
    failure: ?struct { err: anyerror, after: ?*Disk } = null,
    fails_in: usize = none, // so many attempts
    attempts: usize = 0,
    failures: usize = 0,
    helping: std.atomic.Value(bool) = .init(false),

    workers: []Worker = &.{},
    lock: std.Io.Mutex = .init,
    lent: std.ArrayList(*Lent) = .empty,
    called: std.Io.Condition = .init,
    through: std.Io.Condition = .init,
    sum: i64 = 0,
    out: ?i64 = null,
    handed_out: bool = false,

    const Lent = struct { rows: []const i64, sum: ?i64 = null };

    pub const Worker = struct {
        s: *Helped,
        /// It was given a tile, or the last one that it had is out again.
        has: bool = false,

        pub fn tile(w: *Worker, input: c.Tile) !Reply {
            const s = w.s;
            var lent: Lent = .{ .rows = input.columns[0].data.int };
            w.has = true;
            defer w.has = false;
            s.lock.lockUncancelable(blocking.io);
            defer s.lock.unlock(blocking.io);
            try s.lent.append(std.testing.allocator, &lent);
            s.called.signal(blocking.io);
            var left = s.patience;
            // Once one has failed nobody comes any more.
            while (left > 0 and s.failures < s.attempts and std.mem.indexOfScalar(*Lent, s.lent.items, &lent) != null) : (left -= 1) {
                s.lock.unlock(blocking.io);
                defer s.lock.lockUncancelable(blocking.io);
                std.Thread.yield() catch {};
            }
            if (std.mem.indexOfScalar(*Lent, s.lent.items, &lent)) |at| {
                s.alone += 1;
                _ = s.lent.orderedRemove(at);
                for (lent.rows) |row| s.sum += row;
                return .{};
            }
            while (lent.sum == null) s.through.waitUncancelable(blocking.io, &s.lock);
            s.sum += lent.sum.?;
            return .{};
        }

        pub fn more(w: *Worker) !Reply {
            const s = w.s;
            std.debug.assert(!w.has);
            const lent = lent: {
                s.lock.lockUncancelable(blocking.io);
                defer s.lock.unlock(blocking.io);
                break :lent s.lent.pop() orelse return .{};
            };
            var sum: i64 = 0;
            for (lent.rows) |row| sum += row;
            {
                s.lock.lockUncancelable(blocking.io);
                defer s.lock.unlock(blocking.io);
                lent.sum = sum;
                s.through.broadcast(blocking.io);
            }
            s.helping.store(true, .release);
            const failure = s.failure orelse return .{ .flow = .more };
            if (s.attempts > s.fails_in) return .{ .flow = .more };
            if (failure.after) |disk| while (!disk.damaged.load(.acquire)) std.Thread.yield() catch {};
            s.lock.lockUncancelable(blocking.io);
            defer s.lock.unlock(blocking.io);
            s.failures = s.attempts;
            return failure.err;
        }

        pub fn drain(w: *Worker) !c.Drained {
            std.debug.assert(w.s.lent.items.len == 0);
            return .done;
        }
    };

    fn sink(s: *Helped) c.Sink {
        return .{ .ctx = s, .mode = .staged, .keep = keep, .write = write, .commit = nothing, .abort = nothing_ };
    }
    fn keep(ctx: *const anyopaque, _: c.Lease, workers: usize) anyerror!?c.OutputKeeper {
        const s: *Helped = @ptrCast(@alignCast(@constCast(ctx)));
        s.attempts += 1;
        s.sum = 0;
        s.out = null;
        s.handed_out = false;
        s.workers = try std.testing.allocator.alloc(Worker, workers);
        @memset(s.workers, .{ .s = s });
        return .{ .step = stage.running(Helped, s), .nextFrame = nextFrame, .wait = wait, .wake = wake };
    }
    fn wait(ctx: *anyopaque, over: *const std.atomic.Value(bool)) bool {
        const s: *Helped = @ptrCast(@alignCast(ctx));
        s.lock.lockUncancelable(blocking.io);
        defer s.lock.unlock(blocking.io);
        while (s.lent.items.len == 0) {
            if (over.load(.acquire)) return false;
            s.called.waitUncancelable(blocking.io, &s.lock);
        }
        return true;
    }
    fn wake(ctx: *anyopaque) void {
        const s: *Helped = @ptrCast(@alignCast(ctx));
        s.lock.lockUncancelable(blocking.io);
        defer s.lock.unlock(blocking.io);
        s.called.broadcast(blocking.io);
    }
    fn nextFrame(ctx: *anyopaque) anyerror!?c.Frame {
        const s: *Helped = @ptrCast(@alignCast(ctx));
        if (s.handed_out) return null;
        s.handed_out = true;
        return .{ .rows = 1, .format = "a sum", .metadata = &s.sum, .retain = undefined };
    }
    fn write(ctx: *anyopaque, offer: c.Offer) anyerror!void {
        const s: *Helped = @ptrCast(@alignCast(ctx));
        // One worker has no keeper of the sink's.
        if (offer == .frame) s.out = s.sum else for (offer.tile.columns[0].data.int) |row| {
            s.out = (s.out orelse 0) + row;
        }
    }
    fn nothing(_: *anyopaque) anyerror!void {}
    fn nothing_(_: *anyopaque) void {}
    pub fn seal(_: *Helped) !c.Outcome {
        return .streamed;
    }
    pub fn deinit(s: *Helped) void {
        std.testing.allocator.free(s.workers);
        s.workers = &.{};
        s.lent.clearAndFree(std.testing.allocator);
    }

    /// Nobody does by itself what somebody without a segment could do.
    const enough_patience = 10_000_000;
};

// ---- the tests ----

const each_worker_count = [_]usize{ 1, 3, 8 };

fn rowsOf(comptime rows: []const i64) Piece {
    return .{ .rows = rows };
}

/// Six segments, one of them empty: 1 to 12.
pub const numbers: File = &.{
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

test "no more pumps run than can have something to do, and none if there is nothing" {
    const file: File = &.{ &.{rowsOf(&.{ 1, 2 })}, &.{rowsOf(&.{ 3, 4, 5 })} };
    for (each_worker_count) |workers| for ([_]struct { usize, u32 }{ .{ 0, 0 }, .{ 1, 1 }, .{ none, 2 } }) |case| {
        const says, const run = case;
        var bench: Bench = .{ .disk = .{ .files = &.{file}, .pumps = says } };
        try often(&bench, &.{attemptOf(limited_with_pumps, workers, &.{})}, &.{ 1, 2, 3, 4, 5 });
        try std.testing.expectEqual(200 * run, bench.disk.pumped.load(.monotonic));
    };
}

test "a file that changes under the rows that a LIMIT takes is an error, and one that changes later isn't" {
    const used: File = &.{ &.{rowsOf(&.{ 1, 2 })}, &.{ .{ .changing = &.{ 3, 4, 5 } }, rowsOf(&.{6}) }, &.{rowsOf(&.{7})} };
    const last: File = &.{ &.{rowsOf(&.{ 1, 2 })}, &.{ rowsOf(&.{3}), .{ .changing = &.{ 4, 5 } } }, &.{.damage} };
    const earlier: File = &.{ &.{.{ .changing = &.{ 1, 2 } }}, &.{rowsOf(&.{ 3, 4, 5 })}, &.{.damage} };
    const later: File = &.{ &.{rowsOf(&.{ 1, 2 })}, &.{rowsOf(&.{ 3, 4, 5 })}, &.{.{ .changing = &.{ 6, 7 } }}, &.{.damage} };
    for (each_worker_count) |workers| for ([_]Shape{ limited, limited_with_pumps }) |shape| for ([_]usize{ 1, none }) |window| {
        for ([_]File{ used, last, earlier }) |file| {
            var bench: Bench = .{ .disk = .{ .files = &.{file}, .window = window } };
            try often(&bench, &.{attemptOf(shape, workers, &.{})}, error.SourceChanged);
        }
        var bench: Bench = .{ .disk = .{ .files = &.{later}, .window = window } };
        try often(&bench, &.{attemptOf(shape, workers, &.{})}, &.{ 1, 2, 3, 4, 5 });
    };
    // A step that has no memory for changed rows needs no other attempt.
    const again: []const c.Edge = &.{.{ .reason = .capacity, .target = 1 }};
    for (each_worker_count) |workers| {
        var bench: Bench = .{ .disk = .{ .files = &.{used} }, .holds = 2 };
        try often(&bench, &.{ attemptOf(limited, workers, again), attemptOf(limited, 1, &.{}) }, error.SourceChanged);
    }
}

test "rows that aren't wanted reach no step, and their segment ends like any other" {
    const file: File = &.{
        &.{ .passed, rowsOf(&.{ 1, 2 }), .passed },
        &.{ .passed, .passed },
        &.{ rowsOf(&.{3}), .passed, rowsOf(&.{ 4, 5 }) },
        &.{.passed},
    };
    for (each_worker_count) |workers| {
        var bench: Bench = .{ .disk = .{ .files = &.{file}, .window = 2 } };
        try often(&bench, &.{attemptOf(in_order, workers, &.{})}, &.{ 1, 2, 3, 4, 5 });
        try std.testing.expectEqual(200 * 6, bench.disk.passed.load(.monotonic));
    }
}

test "a worker that finds no wanted row still hears after each tile that its segment isn't needed" {
    const nothing: []const Piece = &@as([50]Piece, @splat(.passed));
    // The later segment begins once the first is through, which has the rows for the LIMIT or fails.
    const slow: Disk.Slow = .{ .segment = 1, .others = 1, .patience = none };
    for ([_]usize{ 2, 8 }) |workers| {
        var bench: Bench = .{ .disk = .{ .files = &.{&.{ &.{rowsOf(&.{ 1, 2, 3, 4, 5 })}, nothing }}, .slow = slow } };
        try often(&bench, &.{attemptOf(limited, workers, &.{})}, &.{ 1, 2, 3, 4, 5 });
        try std.testing.expect(bench.disk.passed.load(.monotonic) <= 200);
        bench = .{ .disk = .{ .files = &.{&.{ &.{.damage}, nothing }}, .slow = slow } };
        try often(&bench, &.{attemptOf(limited, workers, &.{})}, error.DamagedPage);
        try std.testing.expect(bench.disk.passed.load(.monotonic) <= 200);
    }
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
        // A slow segment that fails lets the waiting workers go.
        const sound: [39][]const Piece = @splat(&.{rowsOf(&.{1})});
        bench = .{ .disk = .{ .files = &.{&(.{&.{.damage}} ++ sound)}, .slow = .{ .segment = 0, .others = 39 } } };
        try often(&bench, &.{attemptOf(in_order, workers, &.{})}, error.DamagedPage);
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
                .promising = .{ .segments = mark },
                .slow = .{ .segment = slow, .others = others },
            } };
            try often(&bench, &.{attemptOf(in_order, workers, &.{})}, all);
            bench.out = .{};
            try often(&bench, &.{attemptOf(limited_with_pumps, workers, &.{})}, all[0..5]);
            try std.testing.expectEqual(0, bench.disk.too_soon.load(.monotonic));
        }
        // Whoever waits is let go by an error, also if only one segment was open.
        const damaged: File = &.{ &.{ rowsOf(&.{1}), .damage }, &.{rowsOf(&.{2})}, &.{rowsOf(&.{3})}, &.{rowsOf(&.{4})} };
        var bench: Bench = .{ .disk = .{ .files = &.{damaged}, .promising = .{ .segments = mark } } };
        try often(&bench, &.{attemptOf(in_order, workers, &.{})}, error.DamagedPage);
    };
    // The threads that start may be fewer than planned.
    defer spawn.resetFailure();
    for (0..5) |started| {
        var bench: Bench = .{ .disk = .{ .files = &.{numbers}, .promising = .{ .segments = 2 } } };
        defer bench.out.rows.deinit(std.testing.allocator);
        for (0..50) |_| {
            spawn.injectFailureAfter(started);
            try bench.run(&.{attemptOf(in_order, 3, &.{})});
            try std.testing.expectEqualSlices(i64, all, bench.out.rows.items);
        }
        try std.testing.expectEqual(0, bench.disk.too_soon.load(.monotonic));
    }
}

test "a reader with no memory for one more tile ends the attempt, and the next one starts again" {
    const edges: []const c.Edge = &.{.{ .reason = .capacity, .target = 1 }};
    for (each_worker_count) |workers| for ([_]usize{ 1, 2, 7 }) |room| for ([_]Shape{ summed, in_order }) |phases| {
        var bench: Bench = .{ .disk = .{ .files = &.{numbers}, .room = room } };
        const attempts = [_]c.Attempt{ attemptOf(phases, workers, edges), attemptOf(phases, 1, &.{}) };
        try often(&bench, &attempts, if (phases.ptr == summed.ptr) &.{78} else &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 });
        if (workers <= room) try std.testing.expectEqual(1, bench.disk.opened.load(.monotonic));
    };
    // Not even one tile fits: that is no reason to go on for ever.
    var bench: Bench = .{ .disk = .{ .files = &.{numbers}, .room = 0 } };
    try often(&bench, &.{ attemptOf(summed, 3, edges), attemptOf(summed, 1, &.{}) }, error.OutOfMemory);
    try std.testing.expectEqual(2, bench.disk.opened.load(.monotonic));
}

test "a fixed attempt lends the same at every limit, and no other lends less" {
    const edges: []const c.Edge = &.{.{ .reason = .capacity, .target = 1 }};
    for (each_worker_count) |workers| for ([_]usize{ 20 << 10, 100 << 10, 1 << 20 }) |limit| {
        var attempts = [_]c.Attempt{ attemptOf(summed, workers, edges), attemptOf(summed, 1, &.{}) };
        for (&attempts) |*one| one.budget.peak = limit;
        attempts[1].budget.fixed = true;
        var bench: Bench = .{ .disk = .{ .files = &.{numbers} }, .failing = 1, .failure = .out_of_memory };
        try often(&bench, &attempts, &.{78});
        try std.testing.expect(bench.lent[0].bytes >= c.Lease.least_bytes);
        try std.testing.expect(bench.lent[0].bytes <= @max(c.Lease.least_bytes, limit));
        try std.testing.expectEqual(c.Lease.most_rows, bench.lent[0].rows);
        try std.testing.expectEqual(c.Lease.least_bytes, bench.lent[1].bytes);
        try std.testing.expectEqual(c.Lease.least_rows, bench.lent[1].rows);
    };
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

test "an attempt that runs out of memory says who asked for how much, and how far it had come" {
    const file: File = &.{ &.{}, &.{rowsOf(&.{1})}, &.{rowsOf(&.{2})} };
    const edges: []const c.Edge = &.{ .{ .reason = .proof, .target = 1 }, .{ .reason = .capacity, .target = 1 } };
    var known = sources;
    known[0].facts = .{ .segments = file.len };
    for (each_worker_count) |workers| {
        const attempts = [_]c.Attempt{ attemptOf(summed, workers, edges), attemptOf(summed, 1, &.{}) };
        const limit = attempts[1].budget.peak;
        var bench: Bench = .{ .disk = .{ .files = &.{file} }, .sources = &known, .failing = 2, .failure = .out_of_memory };
        try std.testing.expectError(error.ExceededMemoryBudget, bench.run(&attempts));
        const at = bench.stopped.?;
        try std.testing.expectEqual(c.StepId.of(6), at.step);
        try std.testing.expectEqual(2 << 20, at.requested);
        try std.testing.expect(at.held > 0 and at.held <= limit and at.held + at.requested > limit);
        try std.testing.expectEqual(c.Stopped.Through{ .segments = 1, .of = file.len }, at.through);

        // Two of the segments are of one row group, and none is of the third.
        known[0].facts = .{ .segments = 3 };
        for ([_][]const u64{ &.{ 0, 1, 1 }, &.{ 0, 0, 1 }, &.{0} }, [_]?u64{ 1, 0, null }) |groups, through| {
            bench.disk.groups_before = groups;
            try std.testing.expectError(error.ExceededMemoryBudget, bench.run(&attempts));
            const want: ?c.Stopped.Through = if (through) |n| .{ .segments = n, .of = 3 } else null;
            try std.testing.expectEqual(want, bench.stopped.?.through);
        }
        bench.disk.groups_before = &.{};
        known[0].facts = .{ .segments = file.len };

        // The files don't say how many segments they have.
        bench.sources = &sources;
        try std.testing.expectError(error.ExceededMemoryBudget, bench.run(&attempts));
        try std.testing.expectEqual(null, bench.stopped.?.through);
        // Several workers have no one place they came to.
        bench.sources = &known;
        try std.testing.expectError(error.ExceededMemoryBudget, bench.run(&.{attemptOf(summed, workers, &.{})}));
        try std.testing.expectEqual(workers == 1, bench.stopped.?.through != null);

        // The next attempt came through, or ended for another reason.
        bench.failing = 1;
        try bench.run(&attempts);
        try std.testing.expectEqual(null, bench.stopped);
        bench.failing = 2;
        bench.failure = .not_proven;
        try std.testing.expectError(error.NotProven, bench.run(&attempts));
        try std.testing.expectEqual(null, bench.stopped);
        bench.out.rows.deinit(std.testing.allocator);
    }
}

test "what the budget has nothing to do with isn't said to be its refusal" {
    const nothing = struct {
        fn begin(_: *anyopaque, _: c.Lease) !void {
            return error.OutOfMemory;
        }
        fn greedy(_: *anyopaque, lease: c.Lease) !void {
            lease.allocator.free(try lease.allocator.alloc(u8, 2 << 20));
        }
    };
    var bench: Bench = .{ .disk = .{ .files = &.{numbers} } };
    var sink = bench.out.sink();
    bench.sink = sink;
    bench.sink.?.begin = nothing.begin;
    try std.testing.expectError(error.OutOfMemory, bench.run(&.{attemptOf(summed, 1, &.{})}));
    try std.testing.expectEqual(null, bench.stopped);
    // A sink's request is nobody's step.
    sink.begin = nothing.greedy;
    bench.sink = sink;
    try std.testing.expectError(error.ExceededMemoryBudget, bench.run(&.{attemptOf(summed, 1, &.{})}));
    try std.testing.expectEqual(null, bench.stopped.?.step);
    try std.testing.expectEqual(2 << 20, bench.stopped.?.requested);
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
        // It has to be certain that they are the same rows: the plan says so, and the source has a known version. Without
        // a version none of these can follow another, and only the last is run. Nothing is left if that one fails.
        const other = [_]c.Attempt{ attemptOf(in_order, workers, &.{.{ .reason = .capacity, .target = 1 }}), attempts[2] };
        for ([_]usize{ 0, 4 }) |first| for ([_]bool{ true, false }) |promised| {
            var bench: Bench = .{ .disk = .{ .files = &.{numbers} }, .runs_out_after = &.{first} };
            if (promised) bench.sources = &unpinned;
            bench.out.staged = staged;
            const want: anyerror![]const i64 = if (!staged and (promised or first > 0)) error.OutOfMemory else all;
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

test "a sink that compares the rows that come again needs no known version, but the plan's promise" {
    const all: []const i64 = &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 };
    const same = [_][1]c.Edge{
        .{.{ .reason = .capacity, .target = 1, .same_rows = true }},
        .{.{ .reason = .capacity, .target = 2, .same_rows = true }},
    };
    const other = [_]c.Edge{.{ .reason = .capacity, .target = 1 }};
    const later: Shape = &.{.{ .arms = &.{.{ .read = .of(2), .steps = &.{} }}, .into = .of(4) }};
    for (each_worker_count) |workers| for (0..all.len) |first| {
        // The second attempt may end before it comes to a row that is new.
        for (0..all.len) |second| {
            const attempts = [_]c.Attempt{
                attemptOf(in_order, workers, &same[0]), attemptOf(in_order, workers, &same[1]), attemptOf(in_order, 1, &.{}),
            };
            var bench: Bench = .{ .disk = .{ .files = &.{numbers} }, .sources = &unpinned, .runs_out_after = &.{ first, second } };
            bench.out.rechecked = true;
            try often(&bench, &attempts, all);
            try std.testing.expectEqual(3, bench.last_steps);
        }
        var bench: Bench = .{ .disk = .{ .files = &.{numbers} }, .sources = &unpinned, .runs_out_after = &.{first} };
        bench.out.rechecked = true;
        // If the plan doesn't promise the same rows, others would look like another file.
        const loose = [_]c.Attempt{ attemptOf(in_order, workers, &other), attemptOf(in_order, 1, &.{}) };
        try often(&bench, &loose, if (first == 0) all else error.OutOfMemory);
        // Rows stay out when an attempt between them ends before it has any.
        bench = .{ .disk = .{ .files = &.{numbers} }, .sources = &unpinned, .runs_out_after = &.{ first, 0 } };
        bench.out.rechecked = true;
        const then_loose = [_]c.Attempt{
            attemptOf(in_order, workers, &same[0]),
            attemptOf(in_order, workers, &.{.{ .reason = .capacity, .target = 2 }}),
            attemptOf(in_order, 1, &.{}),
        };
        try often(&bench, &then_loose, if (first == 0) all else error.OutOfMemory);
        // Nor may they if a write fails: part of its rows may be out, and only the sink knows how much.
        for ([_][]const c.Attempt{ &loose, &.{ attemptOf(in_order, workers, &same[0]), loose[1] } }, [_]bool{ false, true }) |two, goes_on| {
            bench = .{ .disk = .{ .files = &.{numbers} }, .sources = &unpinned };
            bench.out = .{ .rechecked = true, .writes = 0, .again = true, .failure = error.OutOfMemory };
            defer bench.out.rows.deinit(std.testing.allocator);
            const ran = bench.run(two);
            if (goes_on) try ran else try std.testing.expectError(error.OutOfMemory, ran);
            try std.testing.expectEqualSlices(i64, if (goes_on) all else &.{}, bench.out.rows.items);
        }
        // If it does, a file with others is another one, and so is one with fewer. One that has more came later.
        for ([_]File{ &.{&.{rowsOf(&.{ 1, 2, 3, 0, 5 })}}, &.{&.{rowsOf(&.{ 1, 2, 3 })}}, numbers ++ .{&.{rowsOf(&.{13})}} }, [_][]const i64{ &.{ 1, 2, 3, 0, 5 }, &.{ 1, 2, 3 }, all ++ .{13} }) |now, rows| {
            bench = .{ .disk = .{ .files = &.{ numbers, now } }, .sources = &unpinned, .runs_out_after = &.{first} };
            bench.out.rechecked = true;
            const changed = [_]c.Attempt{ attemptOf(in_order, workers, &same[0]), attemptOf(later, 1, &.{}) };
            const equal = std.mem.startsWith(i64, rows, all[0..first]);
            try often(&bench, &changed, if (equal) rows else error.SourceChanged);
        }
    };
}

test "a sink that holds rows back says how many are out, and the next attempt goes on after them" {
    const Holds = struct {
        rows: std.ArrayList(i64) = .empty,
        /// What isn't out yet. A batch goes out once it has so many rows.
        held: std.ArrayList(i64) = .empty,
        each: usize,
        /// Before which row its own memory runs out, once.
        memory_ends: usize = none,
        seen: usize = 0,
        broken: bool = false,
        fails_to_finish: bool = false,

        fn sink(s: *@This()) c.Sink {
            return .{ .ctx = s, .mode = .resumable, .write = write, .resumeAt = resumeAt, .commit = commit, .abort = abort };
        }
        fn write(ctx: *anyopaque, offer: c.Offer) anyerror!void {
            const s: *@This() = @ptrCast(@alignCast(ctx));
            for (offer.tile.columns[0].data.int, 0..) |row, lane| if (c.isSet(offer.tile.keep, lane)) {
                defer s.seen += 1;
                if (s.seen == s.memory_ends) return error.OutOfMemory;
                try s.held.append(std.testing.allocator, row);
                if (s.held.items.len == s.each) try s.handOn();
            };
        }
        fn handOn(s: *@This()) !void {
            try s.rows.appendSlice(std.testing.allocator, s.held.items);
            s.held.clearRetainingCapacity();
        }
        fn resumeAt(ctx: *anyopaque) ?u64 {
            const s: *const @This() = @ptrCast(@alignCast(ctx));
            return if (s.broken) null else s.rows.items.len;
        }
        fn commit(ctx: *anyopaque) anyerror!void {
            const s: *@This() = @ptrCast(@alignCast(ctx));
            if (s.fails_to_finish) return error.OutOfMemory;
            try s.handOn();
        }
        fn abort(ctx: *anyopaque) void {
            const s: *@This() = @ptrCast(@alignCast(ctx));
            s.held.clearRetainingCapacity();
        }
        fn deinit(s: *@This()) void {
            s.rows.deinit(std.testing.allocator);
            s.held.deinit(std.testing.allocator);
        }
    };
    const edges: []const c.Edge = &.{.{ .reason = .capacity, .target = 1, .same_rows = true }};
    const all: []const i64 = &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 };
    for (each_worker_count) |workers| {
        const attempts = [_]c.Attempt{ attemptOf(in_order, workers, edges), attemptOf(in_order, 1, &.{}) };
        for (1..all.len + 2) |each| for (0..all.len) |after| for ([_]bool{ false, true }) |by_sink| for (0..5) |_| {
            // Either a step before it runs out of memory, when it has written those rows or only holds them, or the sink.
            var holds: Holds = .{ .each = each, .memory_ends = if (by_sink) after else none };
            defer holds.deinit();
            var bench: Bench = .{ .disk = .{ .files = &.{numbers} }, .sink = holds.sink() };
            if (!by_sink) bench.runs_out_after = &.{after};
            try bench.run(&attempts);
            try std.testing.expectEqual(2, bench.last_steps);
            try std.testing.expectEqualSlices(i64, all, holds.rows.items);
        };
        // Nothing follows if a row may be out in part, or if all rows were there and the sink can't finish.
        for ([_]bool{ false, true }) |finish| {
            var holds: Holds = .{ .each = 5, .broken = true, .memory_ends = if (finish) none else 7, .fails_to_finish = finish };
            defer holds.deinit();
            var bench: Bench = .{ .disk = .{ .files = &.{numbers} }, .sink = holds.sink() };
            try std.testing.expectError(error.OutOfMemory, bench.run(&attempts));
            try std.testing.expectEqual(1, bench.last_steps);
            holds.broken = false;
            if (finish) {
                bench.disk.opened = .init(0);
                holds.rows.clearRetainingCapacity();
                try std.testing.expectError(error.OutOfMemory, bench.run(&attempts));
                try std.testing.expectEqual(1, bench.last_steps);
            }
        }
    }
}

test "a quick way that proves nothing after rows are out leaves the rest to the next one" {
    const all: []const i64 = &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 };
    for (each_worker_count) |workers| for ([_]bool{ true, false }) |staged| for ([_]bool{ true, false }) |promised| {
        const attempts = [_]c.Attempt{
            attemptOf(in_order, workers, &.{.{ .reason = .capacity, .target = 1, .same_rows = true }}),
            attemptOf(summed, 1, &.{
                .{ .reason = .proof, .target = 2, .same_rows = promised },
                .{ .reason = .capacity, .target = 2, .same_rows = true },
            }),
            attemptOf(in_order, 1, &.{}),
        };
        for ([_]usize{ 0, 1, 5, 11 }) |rows| {
            var bench: Bench = .{
                .disk = .{ .files = &.{numbers} },
                .runs_out_after = &.{rows},
                .failing = 1,
                .failure = .not_proven,
            };
            bench.out.staged = staged;
            const want: anyerror![]const i64 = if (staged or promised or rows == 0) all else error.NotProven;
            try often(&bench, &attempts, want);
        }
    };
}

test "whether an answer fits the limit doesn't depend on which segment was read first" {
    // Either of the two long segments fits, but not both, and rows are out before the first of them is read.
    const file: File = &.{ &.{rowsOf(&.{1})}, &.{rowsOf(&.{ 2, 3, 4 })}, &.{rowsOf(&.{ 5, 6, 7 })} };
    const all: []const i64 = &.{ 1, 2, 3, 4, 5, 6, 7 };
    const Case = struct {
        out: Out,
        sources: []const c.Source = &sources,
        same_rows: bool = true,
        limit: usize = 1 << 20,
        holds: usize = 5,
        ahead: bool,
        /// Whether several workers read what an earlier phase takes in.
        ahead_before: bool = true,
    };
    for ([_]Case{
        // Another attempt can take over, so the workers may run ahead of each other and fail.
        .{ .out = .{ .staged = true }, .sources = &unpinned, .same_rows = false, .ahead = true },
        .{ .out = .{ .staged = false }, .ahead = true },
        // None can from this one, so one worker hands out what all have read.
        .{ .out = .{ .staged = false }, .same_rows = false, .ahead = false },
        // None ever can: there is no way back, or nobody knows that the source is the same. Then only the last is run.
        .{ .out = .{ .irreversible = true }, .ahead = false, .ahead_before = false },
        .{ .out = .{ .staged = false }, .sources = &unpinned, .ahead = false, .ahead_before = false },
        // Unless the sink compares what comes again.
        .{ .out = .{ .rechecked = true }, .sources = &unpinned, .ahead = true },
        .{ .out = .{ .rechecked = true }, .sources = &unpinned, .same_rows = false, .ahead = false },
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
        bench = .{ .disk = bench.disk, .sources = case.sources, .out = case.out };
        bench.disk.finished_early = 0;
        attempts = .{ attemptOf(summed, workers, edges), attemptOf(summed, 1, &.{}) };
        for (&attempts) |*one| one.budget.peak = case.limit;
        try often(&bench, &attempts, &.{28});
        try std.testing.expectEqual(@as(usize, if (case.ahead_before) 2 else slow), bench.disk.finished_early);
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

test "a phase has as many workers as its files or what it reads of an earlier phase are worth" {
    const wide = [_]c.Field{.{ .name = "x", .meaning = .int128 }};
    const all: [40]c.Tile = @splat(.{ .columns = &.{}, .len = 1 << 16 }); // a MiB of these in each
    for ([_]usize{ 0, 1, 2, 3, 7, 40 }, [_]usize{ 1, 1, 1, 2, 4, 20 }) |tiles, want| {
        const product: c.Product = .{ .rows = .{ .tiles = all[0..tiles] } };
        try std.testing.expectEqual(want, stored.workersFor(product, &wide));
    }
    // What the group step seals is one row, so one worker reads it, however many there were before.
    for ([_]usize{ 1, 3, none }) |worth| for (each_worker_count) |workers| {
        var phases = summed[0..2].*;
        phases[0].workers = worth;
        phases[1].workers = 1;
        var bench: Bench = .{ .disk = .{ .files = &.{numbers} } };
        defer bench.out.rows.deinit(std.testing.allocator);
        try bench.run(&.{attemptOf(&phases, workers, &.{})});
        try std.testing.expectEqualSlices(i64, &.{78}, bench.out.rows.items);
        try std.testing.expectEqualSlices(usize, &.{ @min(worth, workers), 1 }, &bench.workers_of);
    };
}

/// Reads what a query over the table `a` answers from `disk`, planned as every query is. With `n`, it is planned for a
/// memory limit, and only attempt `n` runs. Returns how many attempts there are.
fn answer(disk: *Disk, out: *Out, version: *const [1][]const u8, sql: []const u8, workers: usize, n: ?usize) !usize {
    const lp = @import("liteparser_c");
    const bind = @import("meaning/bind.zig");
    const choose = @import("choose.zig");
    const Programs = @import("meaning/programs.zig").Programs;
    const Opened = struct {
        fn describe(ctx: ?*anyopaque, _: std.mem.Allocator, _: []const u8) anyerror!c.Source {
            const versions: *const [1][]const u8 = @ptrCast(@alignCast(ctx.?));
            return .{ .name = sources[0].name, .schema = schema, .versions = versions, .replayable = true };
        }
    };
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    var programs: Programs = .{ .arena = a, .parse = parse };
    const catalog: bind.Catalog = .{ .ctx = @constCast(version), .describe = Opened.describe };
    const written = try bind.bind(a, &programs, catalog, sql, .{});
    var plan = try choose.choose(a, &written, &programs, .{
        .workers = workers,
        .all_workers = true,
        .memory = if (n == null) null else 64 << 20,
    });
    const attempts = plan.attempts.len;
    var only: [1]c.Attempt = undefined;
    if (n) |i| {
        only[0] = plan.attempts[i];
        only[0].edges = &.{};
        plan.attempts = &only;
        // Each comes with free sizes, and then again with fixed ones.
        try std.testing.expectEqual(i >= attempts / 2, only[0].budget.fixed);
        try std.testing.expectEqual(attempts == 4 and i % 2 == 1, only[0].reads_again);
    }
    var r: c.Run = .{ .plan = &plan };
    const host: drive.Host = .{
        .allocator = std.testing.allocator,
        .open = Disk.open,
        .transport = disk,
        .start = @import("work.zig").start,
    };
    try drive.run(host, &r, out.sink());
    return attempts;
}

test "all sets of a GROUP BY see the same rows, although their source has changed since they were read" {
    const later: File = &.{&.{rowsOf(&.{ 100, 101, 102 })}};
    const Case = struct { version: [1][]const u8, opened: u32, want: []const i64 };
    for ([_]Case{
        .{ .version = .{""}, .opened = 1, .want = &.{ 11, 12, 10, 11, 12 } },
        // Where the version is known a reader would say that this is another one, which the one here doesn't.
        .{ .version = .{"1"}, .opened = 2, .want = &.{ 11, 12, 100, 101, 102 } },
    }) |case| for ([_][]const u8{
        "SELECT max(n) AS n FROM a GROUP BY GROUPING SETS ((n % 2), (n % 3))",
        "SELECT max(n) AS n FROM a WHERE n > 0 GROUP BY GROUPING SETS ((n % 2), (n % 3))",
        "SELECT max(m) AS n FROM (SELECT n AS m FROM a) AS x GROUP BY GROUPING SETS ((m % 2), (m % 3))",
        "WITH x AS (SELECT * FROM a) SELECT max(n) AS n FROM x GROUP BY GROUPING SETS ((n % 2), (n % 3))",
    }) |sql| for (each_worker_count) |workers| {
        errdefer std.debug.print("{s}, version '{s}', {d} workers\n", .{ sql, case.version[0], workers });
        var disk: Disk = .{ .files = &.{numbers}, .changed = &.{later} };
        var out: Out = .{};
        defer out.rows.deinit(std.testing.allocator);
        _ = try answer(&disk, &out, &case.version, sql, workers, null);
        try std.testing.expectEqualSlices(i64, case.want, out.rows.items);
        try std.testing.expectEqual(case.opened, disk.opened.load(.monotonic));
    };
}

test "every empty set of a GROUP BY is one row, with or without a function over all rows" {
    const Case = struct { []const u8, []const i64 };
    for ([_]Case{
        .{ "SELECT max(n) AS n FROM a GROUP BY GROUPING SETS ((), ())", &.{ 12, 12 } },
        .{ "SELECT CAST(7 AS BIGINT) AS n FROM a GROUP BY GROUPING SETS ((), ())", &.{ 7, 7 } },
        .{ "SELECT CAST(7 AS BIGINT) AS n FROM a WHERE n > 100 GROUP BY GROUPING SETS ((), ())", &.{ 7, 7 } },
        .{ "SELECT count(*) AS n FROM a WHERE n > 100 GROUP BY GROUPING SETS ((), ())", &.{ 0, 0 } },
        .{ "SELECT count(*) AS n FROM a GROUP BY GROUPING SETS ((), (n % 2), ())", &.{ 12, 6, 6, 12 } },
    }) |case| for (each_worker_count) |workers| {
        errdefer std.debug.print("{s}, {d} workers\n", .{ case[0], workers });
        var disk: Disk = .{ .files = &.{numbers} };
        var out: Out = .{};
        defer out.rows.deinit(std.testing.allocator);
        _ = try answer(&disk, &out, &.{"1"}, case[0], workers, null);
        try std.testing.expectEqualSlices(i64, case[1], out.rows.items);
    };
}

test "each attempt by itself has the same answer, whether it keeps a table of WITH or reads it again" {
    const of_x = struct {
        fn times(comptime n: usize) []const u8 {
            return comptime all: {
                var sql: []const u8 = "SELECT n FROM x";
                for (1..n) |_| sql = sql ++ " UNION ALL SELECT n FROM x";
                break :all "WITH x AS (SELECT n FROM a) SELECT count(*) AS n FROM (" ++ sql ++ ") AS y";
            };
        }
    };
    // How often the last attempt reads the file, if that one reads again.
    const Case = struct { sql: []const u8, want: anyerror![]const i64, reads: ?u32 };
    for ([_]Case{
        .{
            .sql = "WITH x AS (SELECT n FROM a WHERE n > 9) SELECT n FROM x UNION ALL SELECT n + 1 AS n FROM x",
            .want = &.{ 10, 11, 12, 11, 12, 13 },
            .reads = 2,
        },
        .{
            .sql = "WITH x AS (SELECT n FROM a), y AS (SELECT n FROM x WHERE n > 9) " ++
                "SELECT n FROM y WHERE n > 11 UNION ALL SELECT n FROM y WHERE n < 12 " ++
                "UNION ALL SELECT max(n) AS n FROM x",
            .want = &.{ 12, 10, 11, 12 },
            .reads = 3,
        },
        // A sum can be too large for its type, so the second is worked out once. The first is still read again.
        .{
            .sql = "WITH x AS (SELECT n FROM a), y AS (SELECT n + 1 AS n FROM x WHERE n > 9) " ++
                "SELECT n FROM y WHERE n > 11 UNION ALL SELECT n FROM y WHERE n < 12 " ++
                "UNION ALL SELECT max(n) AS n FROM x",
            .want = &.{ 12, 13, 11, 12 },
            .reads = 2,
        },
        // What is more than a choice of a file's rows is worked out once.
        .{
            .sql = "WITH x AS (SELECT n FROM a WHERE n > 9), " ++
                "y AS (SELECT n FROM x UNION ALL SELECT n + 5 AS n FROM x) " ++
                "SELECT max(n) AS n FROM y UNION ALL SELECT min(n) AS n FROM y",
            .want = &.{ 17, 10 },
            .reads = 2,
        },
        .{ .sql = of_x.times(17), .want = &.{17 * 12}, .reads = 17 },
        .{ .sql = of_x.times(18), .want = &.{18 * 12}, .reads = null },
        // Whoever keeps all rows meets the second, which can't be worked out. So nobody may stop at the first.
        .{
            .sql = "WITH x AS (SELECT 12 // (n - 2) AS n FROM a) SELECT n FROM x UNION ALL SELECT n FROM x LIMIT 1",
            .want = error.DivisionByZero,
            .reads = null,
        },
        .{
            .sql = "WITH x AS (SELECT n FROM a WHERE 12 // (n - 2) < 0), y AS (SELECT n FROM x) " ++
                "SELECT n FROM y UNION ALL SELECT n FROM y LIMIT 1",
            .want = error.DivisionByZero,
            .reads = null,
        },
        .{
            .sql = "WITH x AS (SELECT n FROM a) SELECT n FROM x UNION ALL SELECT n FROM x LIMIT 1",
            .want = &.{1},
            .reads = 1, // the second comes after the end
        },
    }) |case| for (each_worker_count) |workers| for ([_][1][]const u8{ .{"1"}, .{""} }) |version| {
        const again = if (version[0].len > 0) case.reads else null;
        const attempts: usize = if (again == null) 2 else 4;
        for (0..attempts) |n| {
            errdefer std.debug.print("{s}, version '{s}', {d} workers, {d}\n", .{ case.sql, version[0], workers, n });
            var disk: Disk = .{ .files = &.{numbers} };
            var out: Out = .{};
            defer out.rows.deinit(std.testing.allocator);
            const ran = answer(&disk, &out, &version, case.sql, workers, n);
            if (case.want) |rows| {
                try std.testing.expectEqual(attempts, try ran);
                try std.testing.expectEqualSlices(i64, rows, out.rows.items);
                const reads = if (attempts == 4 and n % 2 == 1) again.? else 1;
                try std.testing.expectEqual(reads, disk.opened.load(.monotonic));
            } else |err| try std.testing.expectError(err, ran);
        }
    };
}

test "an attempt that reads again follows another only where rows that are out are no obstacle" {
    const edges = [_][]const c.Edge{
        &.{.{ .reason = .capacity, .target = 1, .same_rows = true }},
        &.{.{ .reason = .capacity, .target = 2, .same_rows = true }},
        &.{},
    };
    const all: []const i64 = &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 };
    const Case = struct { out: Out, sources: []const c.Source = &sources, all_three: bool };
    for ([_]Case{
        .{ .out = .{ .staged = true }, .sources = &unpinned, .all_three = true },
        .{ .out = .{ .staged = false }, .all_three = true },
        .{ .out = .{ .rechecked = true }, .sources = &unpinned, .all_three = true },
        // Else it would depend on whether memory runs out before the first rows, which comes earlier at a lower limit.
        .{ .out = .{ .staged = false }, .sources = &unpinned, .all_three = false },
        .{ .out = .{ .irreversible = true }, .all_three = false },
    }) |case| for (each_worker_count) |workers| for ([_]usize{ 0, 4 }) |rows| {
        var attempts: [3]c.Attempt = undefined;
        for (&attempts, edges, 0..) |*one, leads, i| {
            one.* = attemptOf(in_order, if (i == 0) workers else 1, leads);
            one.budget.peak = 1 << 20;
        }
        attempts[2].reads_again = true;
        var bench: Bench = .{
            .disk = .{ .files = &.{numbers} },
            .sources = case.sources,
            .runs_out_after = &.{ rows, rows },
            .out = case.out,
        };
        try often(&bench, &attempts, if (case.all_three) all else error.OutOfMemory);
        try std.testing.expectEqual(@as(usize, if (case.all_three) 3 else 1), bench.last_steps);
        // The one that keeps what it can is the one to begin with there.
        bench = .{ .disk = .{ .files = &.{numbers} }, .sources = case.sources, .out = case.out };
        try often(&bench, &attempts, all);
        try std.testing.expectEqual(@as(usize, if (case.all_three) workers else 1), bench.workers_of[1]);
    };
}

test "a plan that would lose its answer is refused, not committed" {
    for (each_worker_count) |workers| {
        var bench: Bench = .{ .disk = .{ .files = &.{numbers} } };
        try std.testing.expectError(error.AnswerNotHandedOut, bench.run(&.{attemptOf(summed[0..1], workers, &.{})}));
        const streams_twice: Shape = &.{ in_order[0], limited[0] };
        try std.testing.expectError(error.OutputBeforeLastPhase, bench.run(&.{attemptOf(streams_twice, workers, &.{})}));
        try std.testing.expectEqual(0, bench.out.commits);
        bench.out.rows.deinit(std.testing.allocator);
    }
}

test "sink lifecycle: begin lease cleanup, staged commit OOM retry, irreversible closes retry" {
    const t = std.testing;

    // 1. Partial failure in Sink.begin invokes abort and frees charged memory before budget assert.
    // 2. Staged commit OOM retries on attempt 1; irreversible write/commit failure closes retry (1 header max).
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

            fn begin(ctx: *anyopaque, lease: c.Lease) !void {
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

test "a worker without a segment helps the others until they are through" {
    const one: File = &.{&.{ rowsOf(&.{ 1, 2 }), rowsOf(&.{3}), rowsOf(&.{ 4, 5, 6 }) }};
    for ([_]usize{ 2, 3, 8 }) |workers| for (0..50) |_| {
        // One segment, and one in each of two files that are read one after the other. All others only help.
        for ([_]Shape{ &.{.{ .arms = handed_out[0].arms, .into = .of(12) }}, both_handed_out }, [_]i64{ 21, 42 }) |shape, want| {
            var sink: Helped = .{ .patience = Helped.enough_patience };
            var bench: Bench = .{ .disk = .{ .files = &.{ one, one } }, .sink = sink.sink() };
            try bench.run(&.{attemptOf(shape, workers, &.{})});
            try std.testing.expectEqual(want, sink.out);
            try std.testing.expectEqual(0, sink.alone);
        }
        // More segments than workers, with one that has no rows, and no segment at all.
        for ([_]File{ numbers, &.{} }, [_]i64{ 78, 0 }) |file, want| {
            var sink: Helped = .{};
            var bench: Bench = .{ .disk = .{ .files = &.{ file, file } }, .sink = sink.sink() };
            try bench.run(&.{attemptOf(both_handed_out, workers, &.{})});
            try std.testing.expectEqual(2 * want, sink.out);
        }
    };
}

test "nobody waits for a worker that never started, nor for one that has failed" {
    defer spawn.resetFailure();
    for (0..5) |started| for (0..50) |_| {
        spawn.injectFailureAfter(started);
        for ([_]File{ numbers, &.{} }, [_]i64{ 78, 0 }) |file, want| {
            var sink: Helped = .{};
            var bench: Bench = .{ .disk = .{ .files = &.{ file, file } }, .sink = sink.sink() };
            try bench.run(&.{attemptOf(both_handed_out, 3, &.{})});
            try std.testing.expectEqual(2 * want, sink.out);
        }
        var sink: Helped = .{};
        var bench: Bench = .{ .disk = .{ .files = &.{&.{ &.{ rowsOf(&.{1}), .damage }, &.{rowsOf(&.{2})} }} }, .sink = sink.sink() };
        try std.testing.expectError(error.DamagedPage, bench.run(&.{attemptOf(handed_out, 3, &.{})}));
    };
}

test "a keeper hears how many rows are to be read, if all come from one arm" {
    const both: Shape = &.{ .{ .arms = both_files[0].arms, .into = .of(6) }, summed[1] };
    for ([_]struct { Shape, u64 }{ .{ summed, 12 }, .{ both, none } }) |case| {
        var bench: Bench = .{ .disk = .{ .files = &.{ numbers, numbers }, .rows = 12 } };
        defer bench.out.rows.deinit(std.testing.allocator);
        try bench.run(&.{attemptOf(case[0], 2, &.{})});
        try std.testing.expectEqual(case[1], bench.coming);
    }
}

test "a keeper with can_run_ahead lets workers pass a slow head, keeps rest/promising bounded, and earliest error wins" {
    const file: File = &@as([40][]const Piece, @splat(&.{rowsOf(&.{1})}));
    for ([_]usize{ 2, 3, 8 }) |workers| {
        // 1. Slow head with latch (patience = none): all 39 other segments finish before segment 0 releases.
        {
            var bench: Bench = .{ .disk = .{
                .files = &.{file},
                .slow = .{ .segment = 0, .others = 39, .patience = none },
            } };
            try often(&bench, &.{attemptOf(summed, workers, &.{})}, &.{40});
            try std.testing.expectEqual(@as(usize, 39), bench.disk.finished_early);
        }
        // 2. A reader with `rest != null` still bounds a willing keeper to < 2 * workers.
        {
            var bench: Bench = .{ .disk = .{
                .files = &.{file},
                .with_rest = true,
                .slow = .{ .segment = 0, .others = 39 },
            } };
            try often(&bench, &.{attemptOf(summed, workers, &.{})}, &.{40});
            try std.testing.expect(bench.disk.finished_early < 2 * workers);
        }
        // 3. `promising` still holds back segments >= mark even when `can_run_ahead` is true.
        {
            const mark: usize = 6;
            var bench: Bench = .{ .disk = .{
                .files = &.{numbers},
                .promising = .{ .segments = mark },
                .slow = .{ .segment = 0, .others = @min(mark, workers) - 1 },
            } };
            try often(&bench, &.{attemptOf(summed, workers, &.{})}, &.{78});
            try std.testing.expectEqual(@as(u32, 0), bench.disk.too_soon.load(.monotonic));
        }
        // 4. Far segment fails first (`DamagedPage`), releasing slow head 0 which fails with `CorruptPage`:
        // the earlier segment's error (`CorruptPage`) must always win.
        {
            var segments: [40][]const Piece = @splat(&.{rowsOf(&.{1})});
            segments[0] = &.{.corrupt};
            segments[30] = &.{.damage};
            var bench: Bench = .{ .disk = .{ .files = &.{&segments} } };
            bench.disk.not_before = &bench.disk.damaged;
            try often(&bench, &.{attemptOf(summed, workers, &.{})}, error.CorruptPage);
        }
    }
}

test "enough rows of one segment end the read behind the last that can have better ones" {
    // Segment n has n * 10 and n * 10 + 1, and the footers promise a little less.
    var values: [40][2]i64 = undefined;
    var pieces: [40][1]Piece = undefined;
    var file: [40][]const Piece = undefined;
    var bests: [40][1]i64 = undefined;
    var rests: [40]c.Rest = undefined;
    for (&values, &pieces, &file, 0..) |*two, *piece, *segment, n| {
        two.* = .{ @intCast(n * 10), @intCast(n * 10 + 1) };
        piece.* = .{.{ .rows = two }};
        segment.* = piece;
    }
    for (&bests, &rests, 1..) |*best, *rest, next| {
        best.* = .{@intCast(next * 10 - 5)};
        rest.* = .{ .best = .{ .data = .{ .int = best } }, .later = rests[next..] };
    }
    for (0..5) |_| {
        // The other worker is stuck in the first segment for as long as this one finds anything to do.
        var disk: Disk = .{
            .files = &.{&file},
            .with_rest = true,
            .rests = &rests,
            .slow = .{ .segment = 0, .others = none, .patience = 5_000 },
        };
        var out: Out = .{};
        defer out.rows.deinit(std.testing.allocator);
        _ = try answer(&disk, &out, &.{"1"}, "SELECT n FROM a ORDER BY n LIMIT 2", 2, null);
        try std.testing.expectEqualSlices(i64, &.{ 0, 1 }, out.rows.items);
        try std.testing.expect(disk.finished_early <= 1);
        try std.testing.expectEqual(0, disk.last.load(.monotonic));
    }
}

test "group with can_run_ahead keeps the same answer, appearance order, and bounded memory with a slowed worker" {
    const gpa = std.testing.allocator;
    const grp_schema: c.Schema = &.{
        .{ .name = "k", .meaning = .int64 },
        .{ .name = "v", .meaning = .int64 },
    };
    const out_schema: c.Schema = &.{
        .{ .name = "k", .meaning = .int64 },
        .{ .name = "s", .meaning = .int128 },
    };
    const seg_count: usize = 40;
    const rows_per_seg: usize = 256;
    const key_count: usize = 2000;

    const Pair = struct { k: i64, s: i128 };
    const Eval = struct {
        fn eval(_: *const anyopaque, id: c.ProgramId, tile: c.Tile, _: c.Lease) anyerror!c.Column {
            return tile.columns[id.index()];
        }
    };
    const eval: c.Evaluator = .{ .ctx = "", .evaluate = Eval.eval };

    const GroupReader = struct {
        const Self = @This();
        lease: c.Lease,
        lanes: []Lane,
        lock: std.Io.Mutex = .init,
        done: [seg_count]bool = @splat(false),
        closed_count: usize = 0,
        slow_target: usize,
        finished_early: *std.atomic.Value(usize),

        const Lane = struct {
            seg: ?usize = null,
            emitted: bool = false,
            ks: [rows_per_seg]i64 = undefined,
            vs: [rows_per_seg]i64 = undefined,
            cols: [2]c.Column = undefined,
        };

        fn open(ctx: ?*anyopaque, lease: c.Lease, _: c.Source, _: c.ReadPlan, workers: usize, _: []const c.Cut, _: c.Evaluator, _: c.Lent) anyerror!c.Reader {
            const cfg: *const struct { slow_target: usize, finished_early: *std.atomic.Value(usize) } = @ptrCast(@alignCast(ctx.?));
            const self = try lease.allocator.create(Self);
            errdefer lease.allocator.destroy(self);
            const lanes = try lease.allocator.alloc(Lane, workers);
            @memset(lanes, .{});
            self.* = .{
                .lease = lease,
                .lanes = lanes,
                .slow_target = cfg.slow_target,
                .finished_early = cfg.finished_early,
            };
            return .{ .ctx = self, .vtable = &vtable };
        }
        fn segment(ctx: *anyopaque, w: usize, n: usize) anyerror!bool {
            const self: *Self = @ptrCast(@alignCast(ctx));
            if (n >= seg_count) return false;
            self.lanes[w] = .{ .seg = n };
            return true;
        }
        fn nextTile(ctx: *anyopaque, w: usize, fb: c.Feedback) anyerror!?c.Next {
            const self: *Self = @ptrCast(@alignCast(ctx));
            const lane = &self.lanes[w];
            const n = lane.seg orelse return null;
            if (fb.stop or lane.emitted) {
                self.lock.lockUncancelable(blocking.io);
                if (!self.done[n]) {
                    self.done[n] = true;
                    self.closed_count += 1;
                }
                self.lock.unlock(blocking.io);
                lane.seg = null;
                return null;
            }
            if (n == 0 and self.slow_target > 0) {
                while (true) {
                    self.lock.lockUncancelable(blocking.io);
                    const done = self.closed_count;
                    self.lock.unlock(blocking.io);
                    if (done >= self.slow_target) {
                        _ = self.finished_early.fetchMax(done, .monotonic);
                        break;
                    }
                    std.Thread.yield() catch {};
                }
            }
            for (0..rows_per_seg) |r| {
                lane.ks[r] = @intCast((n * 97 + r * 13) % key_count);
                lane.vs[r] = @intCast(n * 100 + r);
            }
            lane.cols = .{
                .{ .data = .{ .int = &lane.ks } },
                .{ .data = .{ .int = &lane.vs } },
            };
            lane.emitted = true;
            return .{ .offer = .{ .tile = .{ .columns = &lane.cols, .len = rows_per_seg, .first = 0 } } };
        }
        fn close(_: *anyopaque) void {}
        fn deinit(ctx: *anyopaque) void {
            const self: *Self = @ptrCast(@alignCast(ctx));
            self.lease.allocator.free(self.lanes);
            self.lease.allocator.destroy(self);
        }
        const vtable: c.Reader.VTable = .{ .segment = segment, .nextTile = nextTile, .close = close, .deinit = deinit };
    };

    const Collector = struct {
        const Self = @This();
        list: std.ArrayList(Pair) = .empty,
        fn write(ctx: *anyopaque, offer: c.Offer) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ctx));
            const tile = offer.tile;
            for (0..tile.len) |r| {
                if (!c.isSet(tile.keep, r)) continue;
                try self.list.append(gpa, .{
                    .k = rows_mod.value(tile.columns[0], r).?.int,
                    .s = rows_mod.value(tile.columns[1], r).?.wide,
                });
            }
        }
        fn commit(_: *anyopaque) anyerror!void {}
        fn abort(_: *anyopaque) void {}
        fn sink(self: *Self) c.Sink {
            return .{ .ctx = self, .write = write, .commit = commit, .abort = abort };
        }
    };

    const Start = struct {
        fn start(s: c.Step, products: []const c.Product, lease: c.Lease, workers: usize, ev: c.Evaluator) anyerror!c.RunningStep {
            return switch (s.op) {
                .group => group.start(s, products, lease, workers, ev),
                .limit => limit_step.start(s, products, lease, workers, ev),
                else => unreachable,
            };
        }
    };

    const src_list = [_]c.Source{.{ .name = "g", .schema = grp_schema, .versions = &.{"1"}, .replayable = true }};
    const bnd: c.Bound = .{ .sources = &src_list, .relations = &.{}, .evaluator = eval, .root = .of(0) };

    for ([_]c.GroupPlan.Order{ .appearance, .any }) |order| {
        const grp_steps = [_]c.Step{
            .{ .relation = .of(0), .inputs = &.{}, .schema = grp_schema, .op = .{ .read = .{ .source = .of(0), .columns = &.{ .of(0), .of(1) } } } },
            .{ .relation = .of(0), .inputs = &.{}, .schema = out_schema, .op = .{ .group = .{
                .keys = &.{.of(0)},
                .totals = &.{.{ .keep = .int, .arg = .of(1) }},
                .order = order,
            } } },
            .{ .relation = .of(0), .inputs = &.{.of(1)}, .schema = out_schema, .op = .{ .limit = .{} } },
        };
        const grp_phases = [_]c.Phase{
            .{ .arms = &.{.{ .read = .of(0), .steps = &.{} }}, .into = .of(1) },
            .{ .arms = &.{.{ .read = .of(1), .steps = &.{} }}, .into = .of(2) },
        };

        var baseline: std.ArrayList(Pair) = .empty;
        defer baseline.deinit(gpa);

        for ([_]usize{ 1, 3, 8, 16 }) |workers| {
            const slow_modes: []const bool = if (workers == 1) &.{false} else &.{ false, true };
            for (slow_modes) |slow| {
                const slow_target: usize = if (slow) @min(seg_count - 1, 2 * workers + 4) else 0;
                var finished_early: std.atomic.Value(usize) = .init(0);
                const cfg = .{ .slow_target = slow_target, .finished_early = &finished_early };
                var col: Collector = .{};
                defer col.list.deinit(gpa);

                const att = [_]c.Attempt{.{
                    .steps = &grp_steps,
                    .phases = &grp_phases,
                    .workers = workers,
                    .budget = .{ .peak = 8 << 20 },
                    .edges = &.{},
                }};
                const plan: c.Plan = .{ .bound = &bnd, .attempts = &att };
                var run_state: c.Run = .{ .plan = &plan };
                const host: drive.Host = .{
                    .allocator = gpa,
                    .transport = @constCast(&cfg),
                    .open = GroupReader.open,
                    .start = Start.start,
                };
                try drive.run(host, &run_state, col.sink());

                if (slow) {
                    try std.testing.expect(finished_early.load(.monotonic) >= slow_target);
                }
                if (order == .any) {
                    std.mem.sort(Pair, col.list.items, {}, struct {
                        fn lt(_: void, a: Pair, b: Pair) bool {
                            return a.k < b.k;
                        }
                    }.lt);
                }
                if (baseline.items.len == 0) {
                    try baseline.appendSlice(gpa, col.list.items);
                    try std.testing.expect(baseline.items.len > 1500);
                } else {
                    try std.testing.expectEqualSlices(Pair, baseline.items, col.list.items);
                }
            }
        }
    }
}

test "a worker that fails without a segment doesn't hide what is wrong with one" {
    const damaged: File = &.{ &.{rowsOf(&.{1})}, &.{.damage} };
    const again = [_]c.Edge{.{ .reason = .capacity, .target = 1, .same_rows = true }};
    for ([_]usize{ 3, 8 }) |workers| for (0..100) |_| {
        // The page is met first, and a helper that is at work fails later.
        {
            var sink: Helped = .{ .patience = Helped.enough_patience };
            var bench: Bench = .{ .disk = .{ .files = &.{damaged} }, .sink = sink.sink() };
            sink.failure = .{ .err = error.OutOfMemory, .after = &bench.disk };
            bench.disk.not_before = &sink.helping;
            try std.testing.expectError(error.DamagedPage, bench.run(&.{attemptOf(handed_out, workers, &.{})}));
            try std.testing.expectEqual(1, sink.failures);
        }
        // Whichever is met first: if it's the helper's memory, the next attempt meets the page.
        {
            var sink: Helped = .{ .patience = 1000, .failure = .{ .err = error.OutOfMemory, .after = null } };
            var bench: Bench = .{ .disk = .{ .files = &.{damaged} }, .sink = sink.sink() };
            const attempts = [_]c.Attempt{ attemptOf(handed_out, workers, &again), attemptOf(handed_out, 1, &.{}) };
            try std.testing.expectError(error.DamagedPage, bench.run(&attempts));
        }
        // With sound pages that attempt has the answer.
        {
            var sink: Helped = .{ .patience = Helped.enough_patience, .failure = .{ .err = error.OutOfMemory, .after = null }, .fails_in = 1 };
            var bench: Bench = .{ .disk = .{ .files = &.{&.{&.{ rowsOf(&.{ 1, 2 }), rowsOf(&.{3}) }}} }, .sink = sink.sink() };
            const attempts = [_]c.Attempt{ attemptOf(handed_out, workers, &again), attemptOf(handed_out, workers, &.{}) };
            try bench.run(&attempts);
            try std.testing.expectEqual(6, sink.out);
            try std.testing.expectEqual(2, sink.attempts);
        }
    };
}

test "first_tile waits for delayed pruned prefix, probes one tile, and releases on empty, passed, or failing target" {
    const rest_rows: [7][]const Piece = @splat(&.{rowsOf(&.{9})});
    for (each_worker_count) |workers| {
        // 1. Delayed pruned prefix (segs 0 and 1 empty; seg 0 slow); seg 2's first tile satisfies LIMIT 5.
        //    Seg 2 must not start before segs 0 and 1 finish, and segs >= 3 must never be opened.
        {
            const file: File = &(.{ &.{}, &.{}, &.{ rowsOf(&.{ 1, 2, 3, 4, 5 }), rowsOf(&.{6}) } } ++ rest_rows);
            var bench: Bench = .{ .disk = .{
                .files = &.{file},
                .promising = .{ .first_tile = 3 },
                .slow = .{ .segment = 0, .others = if (workers > 1) 1 else 0 },
            } };
            try often(&bench, &.{attemptOf(limited_with_pumps, workers, &.{})}, &.{ 1, 2, 3, 4, 5 });
            try std.testing.expectEqual(@as(u32, 0), bench.disk.too_soon.load(.monotonic));
            try std.testing.expectEqual(@as(u32, 0), bench.disk.opened_after_mark.load(.monotonic));
        }
        // 2. First tile of target segment is `.passed` (all filtered out): releases later workers cleanly.
        {
            const file: File = &(.{ &.{}, &.{}, &.{ .passed, rowsOf(&.{1}) } } ++ rest_rows);
            var bench: Bench = .{ .disk = .{
                .files = &.{file},
                .promising = .{ .first_tile = 3 },
                .slow = .{ .segment = 0, .others = if (workers > 1) 1 else 0 },
            } };
            try often(&bench, &.{attemptOf(limited_with_pumps, workers, &.{})}, &.{ 1, 9, 9, 9, 9 });
            try std.testing.expectEqual(@as(u32, 0), bench.disk.too_soon.load(.monotonic));
        }
        // 3. Target segment yields zero tiles (e.g. skipped at segment entry): `leave` still releases later workers.
        {
            const file: File = &(.{ &.{}, &.{}, &.{} } ++ rest_rows);
            var bench: Bench = .{ .disk = .{
                .files = &.{file},
                .promising = .{ .first_tile = 3 },
            } };
            try often(&bench, &.{attemptOf(limited_with_pumps, workers, &.{})}, &.{ 9, 9, 9, 9, 9 });
            try std.testing.expectEqual(@as(u32, 0), bench.disk.too_soon.load(.monotonic));
        }
        // 4. Target segment fails: waiting workers wake and exit cleanly with that error.
        {
            const file: File = &(.{ &.{}, &.{}, &.{.damage} } ++ rest_rows);
            var bench: Bench = .{ .disk = .{
                .files = &.{file},
                .promising = .{ .first_tile = 3 },
            } };
            try often(&bench, &.{attemptOf(limited_with_pumps, workers, &.{})}, error.DamagedPage);
            try std.testing.expectEqual(@as(u32, 0), bench.disk.too_soon.load(.monotonic));
        }
    }
    // 5. Fewer threads starting than planned never deadlocks or breaks the ordering invariant.
    defer spawn.resetFailure();
    const all: []const i64 = &.{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 };
    for (0..5) |started| {
        var bench: Bench = .{ .disk = .{ .files = &.{numbers}, .promising = .{ .first_tile = 2 } } };
        defer bench.out.rows.deinit(std.testing.allocator);
        for (0..50) |_| {
            spawn.injectFailureAfter(started);
            try bench.run(&.{attemptOf(in_order, 3, &.{})});
            try std.testing.expectEqualSlices(i64, all, bench.out.rows.items);
        }
        try std.testing.expectEqual(@as(u32, 0), bench.disk.too_soon.load(.monotonic));
    }
}

test "profile: retry records max failed ledger peak, logical prune once, and profile-only enables clocks" {
    const profile = @import("../profile.zig");
    const profile_summary = @import("../profile_summary.zig");
    if (!profile.enabled) return error.SkipZigTest;
    const t = std.testing;

    const profiled_sources = [_]c.Source{
        .{ .name = "a", .schema = schema, .versions = &.{"1"}, .replayable = true, .facts = .{ .rows = 12, .segments = 4 } },
    };
    // A profile counts the rows that matched, by the relations that they go through.
    const read_a = [_]c.Bound.Relation{
        .{ .inputs = &.{}, .schema = schema, .does = .{ .source = .{ .id = .of(0), .columns = &.{.of(0)} } } },
    };
    const profiled_bound: c.Bound = .{ .sources = &profiled_sources, .relations = &read_a, .evaluator = evaluator, .root = .of(0) };

    // 1. Larger failed attempt peak followed by smaller succeeding attempt.
    {
        const RetrySink = struct {
            begins: usize = 0,
            alloc: ?std.mem.Allocator = null,
            held: []u8 = &.{},
            second_peak: usize = 0,
            failed_peak_seen: usize = 0,

            fn begin(ctx: *anyopaque, lease: c.Lease) anyerror!void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                self.begins += 1;
                self.alloc = lease.allocator;
                const size: usize = if (self.begins == 1) 128 * 1024 else 1024;
                self.held = try lease.allocator.alloc(u8, size);
                @memset(self.held, 1);
            }
            fn write(_: *anyopaque, _: c.Offer) anyerror!void {}
            fn commit(ctx: *anyopaque) anyerror!void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                defer if (self.alloc) |a| {
                    if (self.held.len > 0) a.free(self.held);
                    self.held = &.{};
                };
                if (self.begins == 1) {
                    self.failed_peak_seen = self.held.len;
                    return error.ExceededMemoryBudget;
                }
                self.second_peak = self.held.len;
            }
            fn abort(ctx: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                if (self.alloc) |a| {
                    if (self.held.len > 0) a.free(self.held);
                    self.held = &.{};
                }
            }
            fn sink(self: *@This()) c.Sink {
                return .{ .ctx = self, .mode = .staged, .begin = begin, .write = write, .commit = commit, .abort = abort };
            }
        };

        const edges = [_]c.Edge{.{ .reason = .capacity, .target = 1, .same_rows = true }};
        var a0 = attemptOf(in_order, 2, &edges);
        a0.budget = .{ .peak = 1 << 20 };
        var a1 = attemptOf(in_order, 1, &.{});
        a1.budget = .{ .peak = 1 << 20 };
        const attempts = [_]c.Attempt{ a0, a1 };
        const plan: c.Plan = .{ .bound = &profiled_bound, .attempts = &attempts };

        const p = try profile.Profiler.create(t.allocator, .{ .sample_interval_ns = 0 }, .{ .query = "q" });
        defer p.destroy();
        var bench: Bench = .{ .disk = .{ .files = &.{numbers} } };
        defer bench.out.rows.deinit(t.allocator);
        Bench.current = &bench;
        var s: RetrySink = .{};
        var run_state: c.Run = .{ .plan = &plan, .timed = false };
        try drive.run(.{ .allocator = t.allocator, .open = Disk.open, .transport = &bench.disk, .start = Bench.start, .profiler = p }, &run_state, s.sink());
        p.finish();

        try t.expectEqual(@as(usize, 2), s.begins);
        try t.expectEqual(@as(usize, 1), run_state.attempt);
        try t.expect(p.ledger_peak >= s.failed_peak_seen);
        try t.expect(p.ledger_peak > run_state.peak);
        try t.expectEqual(@as(u64, 1 << 20), p.ledger_limit);
        try t.expectEqual(@as(u64, 4), p.logical_prune.?.row_groups);
        const sum = try profile_summary.compute(t.allocator, p);
        try t.expectEqual(run_state.summary.decode_ns, sum.reconcile.decode_ns);
        try t.expectEqual(run_state.summary.filter_ns, sum.reconcile.eval_ns);
        try t.expectEqual(run_state.summary.fold_ns, sum.reconcile.agg_ns);
    }

    // 2. Profile-only run turns on `Run.timed` and records properly nested spans.
    {
        const attempts = [_]c.Attempt{attemptOf(in_order, 2, &.{})};
        const plan: c.Plan = .{ .bound = &profiled_bound, .attempts = &attempts };
        const p = try profile.Profiler.create(t.allocator, .{ .sample_interval_ns = 0 }, .{ .query = "q" });
        defer p.destroy();
        var bench: Bench = .{ .disk = .{ .files = &.{numbers} } };
        defer bench.out.rows.deinit(t.allocator);
        Bench.current = &bench;
        var run_state: c.Run = .{ .plan = &plan, .timed = false };
        const q_span = profile.Span.begin(profile.threadOf(p, .main));
        try drive.run(.{ .allocator = t.allocator, .open = Disk.open, .transport = &bench.disk, .start = Bench.start, .profiler = p }, &run_state, bench.out.sink());
        q_span.end(.query, profile.args(.{}));
        p.finish();

        try t.expect(run_state.timed);
        try t.expectEqual(@as(u64, 4), p.logical_prune.?.row_groups);
        const s = try profile_summary.compute(t.allocator, p);
        try t.expect(s.events > 0);
        try t.expect(s.workers > 0);
        var share_sum: u64 = s.idle_ns;
        for (s.phases) |ph| share_sum += ph.share_ns;
        // Per-phase `share_ns` values are rounded independently, so their sum may differ from `total_ns` by a few ns.
        const diff = @max(s.total_ns, share_sum) - @min(s.total_ns, share_sum);
        try t.expect(diff <= profile.Phase.count);
    }
}
