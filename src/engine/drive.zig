//! The one driver. It alone starts threads, lends memory, tries again and publishes.
//!
//! A plan is a list of attempts, and an attempt a list of phases that run one after another. A phase reads one or more
//! arms into one keeper: the step that holds everything it is given (groups, a join's table, sorted rows) or, in the
//! last phase, passes it on in order. Every worker of an arm does the same: take the next segment, push its tiles
//! through the steps, tell the steps that the segment has ended.
//!
//!     run                     the attempts, until one succeeds or none is left for the failure
//!       RunningAttempt.run    the phases: start the keeper, run its arms, seal it
//!         RunningAttempt.arm  the threads: workers and pumps over one reader
//!           Worker            the segments, the tiles, the steps

const build_options = @import("build_options");
const builtin = @import("builtin");
const std = @import("std");
const c = @import("contract.zig");
const shapes = @import("shapes.zig");
const spawn = @import("../core/spawn.zig");
const ledger = @import("../core/ledger.zig");
const memory = @import("../core/memory.zig");
const blocking = @import("../core/blocking.zig");
const stored = @import("stored.zig");
const clock = @import("../clock.zig");
const profile = @import("../profile.zig");

/// For tests: how many arms made their joins in another order than planned.
pub var reordered: std.atomic.Value(usize) = .init(0);
/// The same for a worker that went over to another one while it read.
pub var changed: std.atomic.Value(usize) = .init(0);

/// What the driver is given: where memory comes from, how to open a source, and how to start a step.
pub const Host = struct {
    allocator: std.mem.Allocator,
    /// What the query holds already and keeps to the end. It is part of every attempt's budget.
    held: usize = 0,
    /// UPDATE keeps a growing list of matches after the attempt ends. Its parent budget
    /// counts those positions and every block the attempt borrows, including large mappings.
    parent: ?*ledger.SharedBudget = null,
    /// What it holds beside that and can do without. It goes before any attempt is refused memory.
    spare: ?ledger.Spare = null,
    /// If the first `n` attempts are only there until another begins, whoever has them drops them and says what is held
    /// then.
    first: ?struct { n: usize, ctx: *anyopaque, drop: *const fn (*anyopaque) usize } = null,
    open: c.Open,
    transport: ?*anyopaque = null,
    start: c.Start,
    /// The merger keeps the state and the schema it was bound against alive until run returns.
    borrowed: ?struct { schema: c.Schema, product: c.Product } = null,
    /// Optional profiler borrowed for the duration of the run.
    profiler: ?*profile.Profiler = null,
};

/// Run a plan to its one answer or its one error. An attempt that fails for a reason the plan foresaw is followed by
/// another, which starts from the first row. If rows are out already that nobody can take back, that one writes only
/// what comes after them. For this the plan has to promise the same rows, and every source has to be the same as
/// before, which only a known version tells, or a sink that compares the rows. Incorrect data is never a reason to try
/// again. A row that a join can't work out a key for is one if the plan says so: there is a form then that asks for the
/// key only if it is compared.
///
/// An attempt that runs out of memory isn't helped along: whether that is enough would depend on how its workers happen
/// to run. What each plan ends with is, which needs the same every time.
pub fn run(given: Host, r: *c.Run, sink: c.Sink) !void {
    // Pages that one step frees are kept for the next, and at the end no more than may stay.
    memory.beginQuery();
    defer memory.endQuery();
    var host = given;
    if (profile.enabled and host.profiler != null) r.timed = true;
    try checkEnd(r.plan, sink);
    r.attempt = whereToBegin(r.plan, sink);
    var rows_out = false;
    while (true) {
        if (host.first) |first| if (r.attempt >= first.n) {
            host.held = first.drop(first.ctx);
            host.first = null;
        };
        const spec = &r.plan.attempts[r.attempt];
        r.in_join = false;
        const res = attempt(host, r, spec, sink);
        if (profile.enabled) if (host.profiler) |p| {
            const limit: u64 = if (spec.budget.peak == std.math.maxInt(usize)) 0 else spec.budget.peak;
            p.noteLedger(r.peak, limit);
        };
        if (res) |_| {
            if (profile.enabled) if (host.profiler) |p| {
                p.noteEngineClocks(.{
                    .decode_ns = r.summary.decode_ns,
                    .filter_ns = r.summary.filter_ns,
                    .fold_ns = r.summary.fold_ns,
                    .encode_ns = r.summary.encode_ns,
                });
                if (r.summary.row_groups_in > 0) {
                    p.notePrune(.{
                        .row_groups = r.summary.row_groups_in,
                        .skipped = r.summary.row_groups_pruned,
                        .full_match = r.summary.row_groups_full_match,
                        .dict_pruned = r.summary.dict_pruned,
                    });
                }
            };
            return;
        } else |err| {
            if (sink.mode == .staged) r.written = 0;
            if (r.torn) return err;
            const reason: c.Reason = switch (err) {
                error.OutOfMemory, error.ExceededMemoryBudget => .capacity,
                error.NotProven => .proof,
                else => if (r.in_join and r.plan.bound.evaluator.row_error(err)) .fault else return err,
            };
            rows_out = rows_out or r.written > 0;
            r.attempt = next(r, spec, sink, reason, rows_out) orelse return err;
            if (sink.mode == .rechecked) r.written = 0;
            // What the heap still keeps of this attempt is in nobody's budget, and the next one would come on top.
            if (r.plan.attempts[r.attempt].budget.peak != std.math.maxInt(usize)) memory.trimHeap();
        }
    }
}

/// Groups to be `sent` need a sink that takes them, and one that takes them gets nothing else. It has to be staged, since
/// another attempt brings all of them again.
fn checkEnd(plan: *const c.Plan, sink: c.Sink) error{ AnswerNotHandedOut, InvalidPlan }!void {
    for (plan.attempts) |*spec| {
        const sends = spec.phases.len > 0 and switch (spec.steps[spec.phases[spec.phases.len - 1].into.index()].op) {
            .group => |group| group.purpose == .sent,
            else => false,
        };
        if (sends != (sink.groups != null)) return error.AnswerNotHandedOut;
    }
    if (sink.groups != null and sink.mode != .staged) return error.InvalidPlan;
}

/// Where no attempt could go on after rows that are out, only one will do that a row can't fail for nothing. With a
/// memory limit it also has to be one that has no other to go to when memory runs out. It alone can be relied on to
/// come through if any does. One that reads again isn't chosen for that, since it takes longer and may even need more.
fn whereToBegin(plan: *const c.Plan, sink: c.Sink) usize {
    if (canGoOn(plan, sink)) return 0;
    return for (plan.attempts, 0..) |one, i| {
        const limited = one.budget.peak != std.math.maxInt(usize);
        const leads = for (one.edges) |edge| switch (edge.reason) {
            .fault => break true,
            .capacity => if (limited and !plan.attempts[edge.target].reads_again) break true,
            .proof => {},
        } else false;
        if (!leads) break i;
    } else unreachable; // every edge leads to a later attempt
}

/// Whether one attempt can take over from another even if rows are out already.
fn canGoOn(plan: *const c.Plan, sink: c.Sink) bool {
    return switch (sink.mode) {
        .staged, .rechecked => true,
        .resumable => pinned(plan.bound.sources),
        .irreversible => false,
    };
}

fn fillInputs(r: *c.Run) void {
    for (r.plan.bound.sources) |source| {
        r.summary.files_in += if (source.paths.len == 0) 1 else source.paths.len;
        const facts = source.facts orelse continue;
        if (facts.rows) |n| r.summary.rows_in +|= n;
        if (facts.segments) |n| r.summary.row_groups_in +|= n;
    }
}

/// Whether every source is known to be the same whenever it is read.
pub fn pinned(sources: []const c.Source) bool {
    return for (sources) |source| {
        if (!source.canReplayPinned()) break false;
    } else true;
}

/// The attempt that takes over if this one fails, which is harder to find once rows are out that nobody can take back.
fn next(r: *const c.Run, spec: *const c.Attempt, sink: c.Sink, reason: c.Reason, rows_out: bool) ?usize {
    for (spec.edges) |edge| if (edge.reason == reason) {
        // If this could only follow as long as no rows are out, a query might be answered at a limit and not at a
        // higher one, where memory lasts until the first rows.
        if (r.plan.attempts[edge.target].reads_again and !canGoOn(r.plan, sink)) continue;
        if (!rows_out or edge.same_rows and (sink.mode == .rechecked or pinned(r.plan.bound.sources))) return edge.target;
    };
    return null;
}

fn setback(reason: c.Reason) anyerror {
    return switch (reason) {
        .capacity => error.ExceededMemoryBudget,
        .proof => error.NotProven,
        .fault => unreachable, // whoever fails on a row says how
    };
}

/// One attempt on a ledger of its own. All it borrowed is back before the next one starts.
fn attempt(host: Host, r: *c.Run, spec: *const c.Attempt, sink: c.Sink) !void {
    r.stopped = null;
    r.failed = null;
    r.summary = .{};
    fillInputs(r);
    shapes.forget();
    if (host.parent != null) std.debug.assert(host.held == 0 and host.spare == null);
    var budget: ledger.SharedBudget = .{ .limit = spec.budget.peak, .parent = host.parent };
    budget.force(host.held);
    var loan: ?ledger.Loan = if (host.spare) |spare| .{ .spare = spare, .budget = &budget } else null;
    defer std.debug.assert(budget.used.load(.monotonic) == host.held);
    if (loan) |*l| l.begin();
    defer if (loan) |*l| l.end();
    var refusal: ledger.Refusal = .{};
    var own: ledger.Charged = .{
        .child = host.allocator,
        .budget = &budget,
        .refusal_note = &refusal,
        .maps_large = true,
    };
    defer r.peak = budget.peak.load(.monotonic);
    var arena: std.heap.ArenaAllocator = .init(own.allocator());
    defer arena.deinit();
    var a: RunningAttempt = .{
        .host = host,
        .query = r,
        .spec = spec,
        .sink = sink,
        .own = &own,
        .arena = arena.allocator(),
        .evaluator = r.plan.bound.evaluator,
        .skip = r.written,
    };
    a.answer() catch |err| {
        const refused = refusal.last;
        a.goOnAfter();
        sink.abort(sink.ctx);
        if (err != error.OutOfMemory and err != error.ExceededMemoryBudget) return err;
        r.stopped = a.stopped(refused orelse return err); // or it wasn't the budget that had no more
        return error.ExceededMemoryBudget;
    };
}

const RunningAttempt = struct {
    host: Host,
    query: *c.Run,
    spec: *const c.Attempt,
    sink: c.Sink,
    /// What the driver and the sink allocate from, and by step what each reader and step does. All of it is one budget.
    /// They are apart only to tell who asked for what was refused.
    own: *ledger.Charged,
    borrowed: []ledger.Charged = &.{},
    /// The driver's own lists.
    arena: std.mem.Allocator,
    /// Both by step: what has been started, and what it sealed.
    running: []?c.RunningStep = &.{},
    products: []?c.Product = &.{},
    scalars: []?c.ScalarValue = &.{},
    evaluator: c.Evaluator,
    /// So many rows of the answer were written by earlier attempts and have yet to come by here again.
    skip: u64,
    /// Which rows are left of the one tile where they end. It is always there, so that an attempt needs no more memory
    /// after another than by itself.
    mask: []u64 = &.{},
    /// In the phase at hand.
    workers: usize = 1,
    /// How far the arm came that ended the attempt.
    through: ?c.Stopped.Through = null,
    /// All rows are with the sink. If that fails to finish, no other attempt follows.
    finishing: bool = false,
    /// See `countedSources`. For the summary.
    counted: []const bool = &.{},

    fn answer(a: *RunningAttempt) !void {
        if (a.query.timed) a.counted = try a.countedSources();
        const sink = a.sink;
        if (sink.begin) |begin| try begin(sink.ctx, a.lease(null));
        try a.run();
        a.finishing = true;
        if (sink.mode != .staged) a.query.torn = true;
        try sink.commit(sink.ctx);
        if (sink.mode == .resumable) a.query.torn = false;
    }

    /// The attempt has failed. A sink that holds rows back knows better than `write` how many of them are out.
    fn goOnAfter(a: *RunningAttempt) void {
        const resumeAt = a.sink.resumeAt orelse return;
        if (a.finishing) return;
        a.query.torn = true;
        a.query.written = resumeAt(a.sink.ctx) orelse return;
        a.query.torn = false;
    }

    fn stopped(a: *const RunningAttempt, last: ledger.Refusal.Request) c.Stopped {
        return .{
            .step = for (a.borrowed, 0..) |*charged, n| {
                if (charged == last.who) break .of(n);
            } else null,
            .held = last.held,
            .requested = last.requested,
            .own = last.own,
            .through = a.through,
        };
    }

    fn run(a: *RunningAttempt) !void {
        a.borrowed = try a.arena.alloc(ledger.Charged, a.spec.steps.len);
        @memset(a.borrowed, .{
            .child = a.host.allocator,
            .budget = a.own.budget,
            .refusal_note = a.own.refusal_note,
            .maps_large = true,
        });
        // A reader takes few blocks, and a page that has no room needs to be told apart from what else the reader holds.
        for (a.borrowed, a.spec.steps) |*charged, step| charged.knows_own = step.op == .read;
        a.running = try a.arena.alloc(?c.RunningStep, a.spec.steps.len);
        @memset(a.running, null);
        a.products = try a.arena.alloc(?c.Product, a.spec.steps.len);
        @memset(a.products, null);
        if (a.spec.borrowed) |id| {
            const input = a.host.borrowed orelse return error.ProductMissing;
            if (a.spec.steps.len == 0 or id.index() >= a.query.plan.bound.relations.len) return error.UnexpectedProduct;
            const step = a.spec.steps[0];
            const rel = a.query.plan.bound.relations[id.index()];
            const suits = switch (step.op) {
                .group => |group| group.purpose == .regroup and rel.does == .group and input.product == .mergeable,
                .sort => input.product == .rows,
                else => false,
            };
            if (!suits or step.relation != id or
                step.inputs.len != 0 or step.schema.ptr != rel.schema.ptr or step.schema.len != rel.schema.len or
                input.schema.ptr != rel.schema.ptr or input.schema.len != rel.schema.len) return error.UnexpectedProduct;
            for (a.spec.phases) |phase| {
                if (phase.into.index() == 0) return error.UnexpectedProduct;
                for (phase.arms) |arm_spec| for (arm_spec.steps) |next_step| {
                    if (next_step.index() == 0) return error.UnexpectedProduct;
                };
            }
            a.products[0] = input.product;
        } else if (a.host.borrowed != null) return error.UnexpectedProduct;
        a.scalars = try a.arena.alloc(?c.ScalarValue, a.query.plan.bound.scalars.len);
        @memset(a.scalars, null);
        a.evaluator = try a.query.plan.bound.evaluator.bind(a.query.plan.bound.evaluator, a.arena, a.scalars);
        a.mask = try a.arena.alloc(u64, a.lease(null).rows / 64);
        defer a.release(a.spec.phases.len);

        for (a.spec.phases, 1..) |spec, done| {
            a.through = null;
            const last = done == a.spec.phases.len;
            a.workers = if (last and !a.followed()) 1 else a.worth(spec);
            const plain = last and a.handsOnAll(spec.into);
            const own = if (plain) if (a.sink.keep) |keep| try keep(a.sink.ctx, a.lease(null), a.workers) else null else null;
            defer if (own) |it| it.step.deinit(it.step.ctx);
            var keeper = if (own) |it| it.step else try a.start(spec.into);
            if (spec.arms.len > 1) if (keeper.expects) |expects| {
                try expects(keeper.ctx, std.math.maxInt(u64)); // no reader knows how many rows there are in all
                keeper.expects = null;
            };
            const encoder = if (plain and own == null) try a.encoding() else null;
            defer if (encoder) |step| step.deinit(step.ctx);
            const both = [_]c.RunningStep{ encoder orelse keeper, keeper };
            const ends = if (encoder == null) both[1..] else both[0..];
            var phase: RunningPhase = .{ .output = if (last) a else null, .own = own };
            for (spec.arms) |one| try a.arm(one, spec.into, ends, &phase);
            // Memory can run out after the last row has come too, when a step puts all of them in order.
            const all = phase.enough.load(.monotonic) == std.math.maxInt(usize);
            if (spec.arms.len == 1 and all) a.through = a.groupsOf(spec.arms[0].read, .all);
            try a.drain(keeper, spec.into);
            if (own) |it| while (try it.nextFrame(it.step.ctx)) |frame| try phase.publish(.{ .frame = frame });
            const seal_span = profile.Span.begin(profile.threadOf(a.host.profiler, .main));
            const outcome = keeper.seal(keeper.ctx);
            seal_span.end(.finalize, profile.args(.{}));
            errdefer a.query.in_join = a.isOfJoin(spec.into);
            switch (try outcome) {
                // What the last phase holds nobody would read, and an earlier phase that kept nothing leaves nothing to read.
                .sealed => |product| if (last) {
                    const take = a.sink.groups orelse return error.AnswerNotHandedOut;
                    if (product != .mergeable) return error.AnswerNotHandedOut;
                    try take(a.sink.ctx, product.mergeable, a.lease(spec.into));
                } else {
                    a.products[spec.into.index()] = product;
                    if (a.spec.steps[spec.into.index()].op == .scalar) {
                        const sid = a.spec.steps[spec.into.index()].op.scalar;
                        a.scalars[sid.index()] = product.scalar;
                    }
                },
                .streamed => if (!last) return error.NothingSealed,
                .not_proven => |reason| return setback(reason),
            }
            a.release(done);
        }
        if (a.skip > 0) return error.SourceChanged; // or there would be as many rows as before
        a.fillFooterCount();
    }

    fn worth(a: *const RunningAttempt, phase: c.Phase) usize {
        var most = phase.workers;
        for (phase.arms) |one| if (a.products[one.read.index()]) |product| {
            most = @max(most, stored.workersFor(product, a.spec.steps[one.read.index()].schema));
        };
        // What the keeper itself works on, if no arm brings it anything.
        if (phase.arms.len == 0) for (a.spec.steps[phase.into.index()].inputs) |input| {
            most = @max(most, stored.workersFor(a.products[input.index()].?, a.spec.steps[input.index()].schema));
        };
        return @min(most, a.spec.workers);
    }

    /// Whether the last keeper does nothing but put the rows in order. Those that a LIMIT or an earlier attempt leaves
    /// out have to be counted one by one, which nobody can do in a finished text or row group.
    fn handsOnAll(a: *const RunningAttempt, keeper: c.StepId) bool {
        return switch (a.spec.steps[keeper.index()].op) {
            .limit => |limit| limit.limit == null and limit.offset == 0 and a.skip == 0,
            else => false,
        };
    }

    /// The sink's own step, if it has one and several workers can use it.
    fn encoding(a: *RunningAttempt) !?c.RunningStep {
        const encode = a.sink.encode orelse return null;
        if (a.workers == 1) return null;
        return try encode(a.sink.ctx, a.lease(null), a.workers);
    }

    /// The orders in which an arm can make its joins, with the one first that is the cheapest by what the tables hold.
    fn ordersOf(a: *RunningAttempt, planned: c.Arm, ends: []const c.RunningStep) !Orders {
        var o: Orders = .{ .attempt = a, .ends = ends, .all = try a.arena.dupe(c.Arm, &.{planned}) };
        const several = if (planned.instead.len > 0) try a.severalIn(planned) else return o;
        if (several.len == 0) return o;
        const known = try a.arena.alloc(Orders.Known, planned.steps.len);
        const flows = try a.arena.alloc(Orders.Flow, known.len);
        for (known, flows, planned.steps) |*its, *flow, id| {
            its.* = .{};
            flow.* = .{ .in = 1, .out = 1 };
            if (a.spec.steps[id.index()].op != .probe) continue;
            its.price = 1;
            // Whether a row asks for a key that failed goes by the order, and so would the error.
            if (switch (a.products[a.spec.steps[id.index()].op.probe.held().index()].?) {
                .keys => |keys| keys.fault,
                .matches => |matches| matches.keys.fault,
                else => null,
            } != null) return o;
            const matches = a.matchesOf(id) orelse continue;
            const different: f64 = @floatFromInt(@max(1, matches.different));
            if (different <= Orders.few_keys) its.price = Orders.near;
            its.each = @max(1, @as(f64, @floatFromInt(matches.with_key)) / different);
            its.all_go_on = a.spec.steps[id.index()].op.probe.does.pair.unmatched == .nulls;
            flow.out = its.each;
        }
        o.known = known;
        var first = planned;
        var least = o.price(planned, flows) / Orders.margin;
        var all: std.ArrayList(c.Arm) = try .initCapacity(a.arena, planned.instead.len + 1);
        all.appendAssumeCapacity(planned);
        for (planned.instead) |other| {
            // Those that find several partners stay as they are among themselves, and so do the rows.
            if (!std.mem.eql(c.StepId, several, try a.severalIn(other))) continue;
            all.appendAssumeCapacity(other);
            const costs = o.price(other, flows);
            if (costs >= least) continue;
            least = costs;
            first = other;
        }
        if (builtin.is_test and first.steps.ptr != planned.steps.ptr) _ = reordered.fetchAdd(1, .monotonic);
        var some: usize = 0;
        for (all.items) |other| if (other.steps.ptr != first.steps.ptr and o.price(other, flows) <= Orders.most) {
            all.items[some] = other;
            some += 1;
        };
        all.items.len = some;
        try all.insert(a.arena, 0, first);
        o.all = all.items;
        o.steps = try a.arena.alloc(?[]const c.RunningStep, o.all.len);
        @memset(o.steps, null);
        o.flows = flows;
        return o;
    }

    /// The tables of an arm in which a row can find several partners, in the order they are asked in.
    fn severalIn(a: *RunningAttempt, one: c.Arm) ![]const c.StepId {
        var out: std.ArrayList(c.StepId) = .empty;
        for (one.steps) |id| if (a.matchesOf(id)) |matches| {
            if (!matches.once) try out.append(a.arena, a.spec.steps[id.index()].op.probe.held());
        };
        return out.items;
    }

    /// What a join has on its other side, if a row goes out with each partner that it finds there.
    fn matchesOf(a: *const RunningAttempt, id: c.StepId) ?c.Matches {
        const op = a.spec.steps[id.index()].op;
        if (op != .probe or op.probe.does != .pair) return null;
        return a.products[op.probe.held().index()].?.matches;
    }

    /// Run one arm: its workers, and the reader's pumps beside them. `ends`: the steps after its own.
    fn arm(a: *RunningAttempt, planned: c.Arm, into: c.StepId, ends: []const c.RunningStep, phase: *RunningPhase) !void {
        if (phase.before > phase.enough.load(.monotonic)) return; // an earlier arm had all the rows a LIMIT asks for
        var orders = try a.ordersOf(planned, ends);
        const spec = orders.all[0];
        const steps = try a.stepsOf(spec, ends);

        const workers = try a.arena.alloc(Worker, a.workers);
        for (workers, 0..) |*w, n| {
            const states = try a.arena.alloc(c.StepWorker, steps.len);
            for (states, steps) |*state, step| state.* = step.worker(step.ctx, n);
            w.* = .{ .arm = undefined, .n = n, .states = states };
            if (orders.all.len == 1) continue;
            w.flows = try a.arena.dupe(Orders.Flow, orders.flows);
            const others = try a.arena.alloc([]const c.StepWorker, orders.all.len);
            @memset(others, &.{});
            others[0] = states;
            w.others = others;
        }
        const places = try a.arena.alloc(?c.Place, a.workers);
        @memset(places, null);
        const seen = try a.arena.alloc(c.Seen, a.workers);
        @memset(seen, .{});
        const reader = a.open(spec, workers, phase.before, places, seen) catch |err| {
            a.misread(spec.read, places[0]);
            return err;
        };
        defer reader.deinit();
        defer reader.close();
        const keeper = ends[ends.len - 1];
        if (keeper.expects) |expects| try expects(keeper.ctx, reader.rows);
        var shared: RunningArm = .{
            .reader = reader,
            .read = switch (a.spec.steps[spec.read.index()].op) {
                .read => |plan| .{ .schema = a.query.plan.bound.sources[plan.source.index()].schema, .plan = plan },
                else => null,
            },
            .phase = phase,
            .workers = workers,
            .drops_all = a.dropsAll(spec),
            .places = places,
            .busy = .init(workers.len),
            .timed = a.query.timed,
            .profiler = a.host.profiler,
            .attempt = a.spec,
            .orders = &orders,
            .into = into,
            .encoded_end = ends.len > 1,
            .bounded = !ends[ends.len - 1].can_run_ahead or reader.vtable.rest != null,
        };
        for (workers) |*w| w.arm = &shared;
        const pumps = if (reader.vtable.pump == null) 0 else @min(reader.pumps, a.window(spec.read).jobs);
        const tasks = try a.arena.alloc(Task, workers.len + pumps);
        for (tasks[0..workers.len], workers) |*task, *w| task.* = .{ .work = w };
        @memset(tasks[workers.len..], .{ .pump = reader });

        errdefer if (workers.len == 1) if (workers[0].at) |at| {
            a.through = a.groupsOf(spec.read, .{ .before = .{ .segment = at, .of = reader } });
        };
        // Threads take the tasks in order, so if only some can start, they are workers. If none can, this one works.
        const scan_span = profile.Span.begin(profile.threadOf(a.host.profiler, .main));
        if (tasks.len == 1 or !spawn.runTree(Task, tasks, .{}, Task.run)) workers[0].run();
        scan_span.end(.scan, profile.args(.{workers.len}));

        if (a.query.timed) for (workers) |w| {
            a.query.summary.decode_ns += w.decode_ns;
            a.query.summary.filter_ns += w.filter_ns;
            a.query.summary.fold_ns += w.fold_ns;
        };
        if (phase.unwritten) |err| return err;
        a.takeSeen(spec, seen, steps);
        const failed = phase.failed.load(.monotonic);
        const enough = phase.enough.load(.monotonic);
        for (workers) |w| if (w.failure) |err| if (phase.before + w.at.? == failed) {
            // A LIMIT that was met in this segment has used rows of it, and they may be the changed ones.
            if (failed < enough or (failed == enough and err == error.SourceChanged)) {
                a.misread(spec.read, w.place);
                if (w.failed_in) |i| a.query.in_join = a.isOfJoin(if (i < spec.steps.len) orders.all[w.order].steps[i] else into);
                return err;
            }
        };
        if (shared.helpless) |err| return err;
        phase.before +|= shared.count.load(.monotonic);
    }

    /// See `Arm.drops`.
    fn dropsAll(a: *const RunningAttempt, spec: c.Arm) bool {
        return for (spec.drops) |id| switch (a.products[a.spec.steps[id.index()].op.probe.held().index()].?) {
            .keys => |keys| if (keys.key_set == .none) break true,
            .matches => |table| if (table.keys.key_set == .none) break true,
            else => {},
        } else false;
    }

    /// Whether a step does what a join asks. See `Reason.fault`.
    fn isOfJoin(a: *const RunningAttempt, id: c.StepId) bool {
        return switch (a.spec.steps[id.index()].op) {
            .build, .keys, .probe, .marks => true,
            .rows => |rows| rows.for_join,
            else => false,
        };
    }

    /// Remember where in its source a read failed, if it was the read.
    fn misread(a: *RunningAttempt, id: c.StepId, place: ?c.Place) void {
        const at = place orelse return;
        switch (a.spec.steps[id.index()].op) {
            .read => |plan| a.query.failed = .{ .source = plan.source, .at = at },
            else => {},
        }
    }

    /// How many row groups a read is through with: all that its files say they have, or those before a segment. Null if
    /// that isn't known.
    fn groupsOf(
        a: *const RunningAttempt,
        id: c.StepId,
        which: union(enum) { all, before: struct { segment: usize, of: c.Reader } },
    ) ?c.Stopped.Through {
        const plan = switch (a.spec.steps[id.index()].op) {
            .read => |plan| plan,
            else => return null,
        };
        const facts = a.query.plan.bound.sources[plan.source.index()].facts orelse return null;
        const all = facts.segments orelse return null;
        const done = switch (which) {
            .all => return .{ .segments = all, .of = all },
            .before => |b| done: {
                const groups = b.of.groups_before;
                if (groups.len == 0) break :done b.segment;
                // The one after the last segment has nothing left before it.
                break :done if (b.segment < groups.len) groups[b.segment] else all;
            },
        };
        return if (done < all) .{ .segments = done, .of = all } else null;
    }

    /// Whether another attempt can go on if memory runs out while rows go out. If none can, one worker hands them out,
    /// which needs no more than in the last attempt.
    fn followed(a: *const RunningAttempt) bool {
        return a.sink.mode == .staged or a.spec.budget.peak == std.math.maxInt(usize) or
            next(a.query, a.spec, a.sink, .capacity, true) != null;
    }

    /// Every segment is in: each worker finishes its share of what the keeper holds, all at once. `again` asks for
    /// another round, which starts when every worker has ended this one.
    fn drain(a: *RunningAttempt, keeper: c.RunningStep, into: c.StepId) !void {
        const began = if (a.query.timed) clock.monoNs() else 0;
        const shares = try a.arena.alloc(Share, a.workers);
        for (shares, 0..) |*share, n| share.* = .{ .worker = keeper.worker(keeper.ctx, n), .profiler = a.host.profiler };
        var again = true;
        while (again) {
            const wait_span = if (shares.len > 1) profile.Span.begin(profile.threadOf(a.host.profiler, .main)) else profile.Span{ .t = null, .start = 0 };
            spawn.eachTask(Share, shares, .{}, Share.run);
            if (shares.len > 1) wait_span.end(.phase_wait, profile.args(.{shares.len}));
            again = false;
            for (shares) |share| switch (try share.drained) {
                .done => {},
                .again => again = true,
                .not_proven => |reason| return setback(reason),
            };
        }
        if (a.query.timed) switch (a.spec.steps[into.index()].op) {
            .group, .regroup => a.query.summary.addNs(.fold, @intCast(@max(0, clock.monoNs() - began))),
            else => {},
        };
    }

    /// The steps of an arm and `ends`. Orders share those before the first join that moves.
    fn stepsOf(a: *RunningAttempt, spec: c.Arm, ends: []const c.RunningStep) ![]const c.RunningStep {
        const steps = try a.arena.alloc(c.RunningStep, spec.steps.len + ends.len);
        for (spec.steps, steps[0..spec.steps.len]) |id, *step| step.* = a.running[id.index()] orelse try a.start(id);
        @memcpy(steps[spec.steps.len..], ends);
        return steps;
    }

    fn start(a: *RunningAttempt, id: c.StepId) !c.RunningStep {
        const step = a.spec.steps[id.index()];
        const products = try a.arena.alloc(c.Product, step.inputs.len);
        for (products, step.inputs) |*product, input| product.* = a.products[input.index()].?;
        const started = try a.host.start(step, products, a.lease(id), a.workers, a.evaluator);
        a.running[id.index()] = started;
        return started;
    }

    /// An arm reads a source, or what an earlier phase sealed.
    fn open(a: *RunningAttempt, spec: c.Arm, workers: []const Worker, before: u64, places: []?c.Place, seen: []c.Seen) !c.Reader {
        const id = spec.read;
        var plan = switch (a.spec.steps[id.index()].op) {
            .read => |plan| plan,
            else => return stored.open(a.products[id.index()].?, a.lease(id), a.workers),
        };
        plan.tests = try a.fewestFirst(plan.tests, spec.steps);
        const cuts = try a.arena.dupe(c.Cut, plan.cuts);
        for (cuts, plan.cuts) |*cut, planned| switch (planned) {
            .keys_of => |wanted| {
                const keys = try stored.keysOf(a.products[wanted.producer.index()].?, .{ .allocator = a.arena, .bytes = 0 });
                cut.* = switch (wanted.at) {
                    .column => |column| .{ .column = .{
                        .id = column,
                        .set = keys.set,
                        .keep_null = keys.with_null,
                        .seen = keys.seen or wanted.seen,
                    } },
                    .position => .{ .positions = try keys.set.numbers() },
                };
            },
            .scalar_cmp => |sc| {
                const val = a.products[sc.producer.index()].?.scalar;
                cut.* = .{ .column = .{
                    .id = sc.column,
                    .set = try c.KeySet.compared(a.arena, val, sc.op),
                    .keep_null = false,
                } };
            },
            .column, .positions, .any => {},
        };
        const source = a.query.plan.bound.sources[plan.source.index()];
        var lent_ = try a.lent(spec, plan, workers, before);
        lent_.failed = places;
        if (a.query.timed and a.countsRead(id, plan.source)) lent_.seen = seen;
        return a.host.open(a.host.transport, a.lease(id), source, plan, a.workers, cuts, a.evaluator, lent_);
    }

    /// Count this read unless a later arm of the attempt reads the same source again.
    fn countsRead(a: *const RunningAttempt, id: c.StepId, source: c.SourceId) bool {
        var past = false;
        for (a.spec.phases) |phase| for (phase.arms) |one| {
            if (one.has(id)) {
                past = true;
                continue;
            }
            if (!past) continue;
            const plan = switch (a.spec.steps[one.read.index()].op) {
                .read => |plan| plan,
                else => continue,
            };
            if (plan.source == source) return false;
        };
        return true;
    }

    fn takeSeen(a: *RunningAttempt, spec: c.Arm, seen: []const c.Seen, steps: []const c.RunningStep) void {
        if (!a.query.timed) return;
        const plan = switch (a.spec.steps[spec.read.index()].op) {
            .read => |plan| plan,
            else => return, // an internal product is not a logical input
        };
        if (!a.countsRead(spec.read, plan.source)) return;
        var scanned: u64 = 0;
        var matched: u64 = 0;
        var pruned: u64 = 0;
        var bloom: u64 = 0;
        var dict: u64 = 0;
        var full: u64 = 0;
        for (seen) |one| {
            scanned += one.scanned;
            matched += one.matched;
            pruned += one.groups_pruned;
            bloom += one.bloom_pruned;
            dict += one.dict_pruned;
            full += one.groups_full;
        }
        a.query.summary.row_groups_pruned += pruned;
        a.query.summary.bloom_pruned += bloom;
        a.query.summary.dict_pruned += dict;
        a.query.summary.row_groups_full_match += full;
        // The first WHERE may sit on the read, on the first rows step, or on both.
        // Select.count adds nothing for a tile the reader already filtered, so the
        // two counts add. A later WHERE on the same source rows replaces that sum,
        // including when it is zero. A WHERE after a probe counts partners, not source rows.
        var paired = false;
        for (spec.steps, steps[0..spec.steps.len]) |id, step| {
            switch (a.spec.steps[id.index()].op) {
                .probe => {
                    paired = true;
                    continue;
                },
                .rows => |rows| {
                    if (paired or !a.whereStep(a.spec.steps[id.index()])) continue;
                    var one_matched: u64 = 0;
                    for (step.seen) |one| one_matched += one.matched;
                    if (plan.filter) |filter| if (rows.filter == filter.program) {
                        matched += one_matched;
                        continue;
                    };
                    matched = one_matched;
                },
                else => {},
            }
        }
        a.query.summary.rows_scanned += scanned;
        // A WHERE on the source rows is counted where it ran. A table that is joined with such a source and has none
        // itself adds nothing. Otherwise every row the reader went on by is kept. HAVING is not a WHERE. A WHERE after
        // a join filters the answer, which stays in `written`.
        if (a.armFilters(spec, plan)) {
            a.query.summary.rows_matched += matched;
        } else if (a.counted[plan.source.index()]) {
            a.query.summary.rows_matched += scanned;
        }
    }

    /// Whether this arm has a WHERE on its source rows, on the read or on a rows step before a probe.
    fn armFilters(a: *const RunningAttempt, spec: c.Arm, plan: c.ReadPlan) bool {
        if (plan.filter != null) return true;
        for (spec.steps) |id| {
            if (a.spec.steps[id.index()].op == .probe) return false;
            if (a.whereStep(a.spec.steps[id.index()])) return true;
        }
        return false;
    }

    /// By source, whether each row of it that the reader goes on by has matched if the source has no WHERE of its own. Not
    /// if all that becomes of its rows is that they are joined with those of a source that has one. The arms of a
    /// UNION ALL are not joined with each other, and neither is a query with the subquery that works out a value for it.
    fn countedSources(a: *const RunningAttempt) ![]const bool {
        const bound = a.query.plan.bound;
        const n, const m = .{ bound.sources.len, bound.relations.len };
        const flags = try a.arena.alloc(bool, 2 * n + 2 * m);
        @memset(flags, false);
        const out, const filtered = .{ flags[0..n], flags[n..][0..n] };
        const has_where, const counts = .{ flags[2 * n ..][0..m], flags[2 * n + m ..][0..m] };
        for (a.spec.phases) |phase| for (phase.arms) |one| switch (a.spec.steps[one.read.index()].op) {
            .read => |plan| if (a.armFilters(one, plan)) {
                filtered[plan.source.index()] = true;
            },
            else => {},
        };
        // Up from the sources, and then down from what is asked for. An input nearly always stands before what reads it,
        // and then each way takes one pass and another that finds nothing new. A query can be thousands of relations deep.
        var more = true;
        while (more) {
            more = false;
            for (bound.relations, has_where) |relation, *has| {
                if (has.*) continue;
                has.* = if (relation.does == .source) filtered[relation.does.source.id.index()] else for (relation.inputs) |input| {
                    if (has_where[input.index()]) break true;
                } else false;
                if (has.*) more = true;
            }
        }
        counts[a.spec.steps[a.spec.phases[a.spec.phases.len - 1].into.index()].relation.index()] = true;
        for (a.spec.steps) |step| if (step.op == .scalar) {
            counts[step.relation.index()] = true;
        };
        more = true;
        while (more) {
            more = false;
            var at = m;
            while (at > 0) {
                at -= 1;
                if (!counts[at]) continue;
                const relation = bound.relations[at];
                for (relation.inputs, 0..) |input, side| {
                    if (counts[input.index()] or relation.does == .join and has_where[relation.inputs[1 - side].index()]) continue;
                    counts[input.index()] = true;
                    more = true;
                }
            }
        }
        // Several may read one source, and one of them is enough.
        for (bound.relations, counts) |relation, counted| if (counted and relation.does == .source) {
            out[relation.does.source.id.index()] = true;
        };
        return out;
    }

    /// Whether the query has a WHERE. A keys-only read of the other table then adds nothing to `rows_matched`.
    fn queryHasWhere(a: *const RunningAttempt) bool {
        for (a.spec.steps) |step| switch (step.op) {
            .read => |plan| if (plan.filter != null) return true,
            else => if (a.whereStep(step)) return true,
        };
        return false;
    }

    /// `count(*)` from the footers reads no columns. Until the reader counts those rows, take them from `rows_in`.
    fn fillFooterCount(a: *RunningAttempt) void {
        if (!a.query.timed or a.query.summary.rows_scanned != 0 or a.queryHasWhere()) return;
        var reads: usize = 0;
        for (a.spec.steps) |step| switch (step.op) {
            .limit => |limit| if (limit.limit != null or limit.offset != 0) return,
            .read => |plan| {
                reads += 1;
                if (plan.columns.len != 0 or plan.filter != null or plan.first_rows != null) return;
            },
            else => {},
        };
        if (reads == 0 or a.query.summary.rows_in == 0) return;
        a.query.summary.rows_scanned = a.query.summary.rows_in;
        a.query.summary.rows_matched = a.query.summary.rows_in;
    }

    /// A rows step whose filter is a WHERE. HAVING's input is a group.
    fn whereStep(a: *const RunningAttempt, step: c.Step) bool {
        const rows = switch (step.op) {
            .rows => |rows| rows,
            else => return false,
        };
        if (rows.filter == null) return false;
        const input = a.query.plan.bound.relations[step.relation.index()].inputs[0];
        return a.query.plan.bound.relations[input.index()].does != .group;
    }

    /// The tests that a read makes for an arm of these `steps`, in the order of how many rows each will leave: as large
    /// a part as the other side has left of its own, since every row had a partner in all of it, mostly. All tables have
    /// been sealed by now, so that is counted.
    ///
    /// A join that pairs rows looks its keys up in any case, and the first one gets every row that the tests leave. So
    /// there is no use in asking for its keys before. What the tests after that would leave are more rows than it does:
    /// to ask them of all took more time than they spared it.
    fn fewestFirst(a: *RunningAttempt, tests: []const c.KeyTest, steps: []const c.StepId) ![]const c.KeyTest {
        if (tests.len == 0) return tests;
        const One = struct {
            its: c.KeyTest,
            part: f64,

            fn before(_: void, one: @This(), other: @This()) bool {
                return one.part < other.part;
            }
        };
        const ordered = try a.arena.alloc(One, tests.len);
        for (ordered, tests) |*one, its| {
            const keys = try stored.askable(a.products[its.held.index()].?);
            // Which row comes to a key that has failed goes by who was asked before.
            if (keys.fault != null) return tests;
            const all: f64 = @floatFromInt(its.all orelse 0);
            one.* = .{ .its = its, .part = if (all > 0) @as(f64, @floatFromInt(keys.rows)) / all else 1 };
        }
        std.sort.insertion(One, ordered, {}, One.before);
        const first = for (steps) |id| {
            if (a.pairs(id)) break id;
        } else null;
        var out: std.ArrayList(c.KeyTest) = try .initCapacity(a.arena, tests.len);
        var without = false;
        for (ordered) |one| {
            without = without or one.its.step == first;
            // A join that only keeps rows is made by the read, and nobody asks again.
            if (!without or !a.pairs(one.its.step)) out.appendAssumeCapacity(one.its);
        }
        return out.items;
    }

    /// Whether a step looks each row's key up by itself, whoever has asked for it before.
    fn pairs(a: *const RunningAttempt, id: c.StepId) bool {
        const op = a.spec.steps[id.index()].op;
        return op == .probe and op.probe.does != .keep;
    }

    /// For each worker what its own steps ask with, for the tests that the read can make in their place.
    fn lent(a: *RunningAttempt, spec: c.Arm, plan: c.ReadPlan, workers: []const Worker, before: u64) !c.Lent {
        if (plan.tests.len == 0) return .{};
        const all = try a.arena.alloc([]const c.Lookup, workers.len);
        for (all, workers) |*one, w| {
            const lookups = try a.arena.alloc(c.Lookup, plan.tests.len);
            for (lookups, plan.tests) |*lookup, key_test| {
                const at = std.mem.indexOfScalar(c.StepId, spec.steps, key_test.step) orelse return error.InvalidPlan;
                const does = a.spec.steps[key_test.step.index()].op.probe.does;
                // Its mark would mean nothing to the step. A join that pairs rows looks them up again in any case.
                if (does == .keep and does.keep.step != key_test.step) return error.InvalidPlan;
                lookup.* = w.states[at].lookup orelse return error.InvalidPlan;
            }
            one.* = lookups;
        }
        return .{ .lookups = all, .before = before };
    }

    fn write(a: *RunningAttempt, offer: c.Offer) !void {
        const new = try a.unwritten(offer) orelse return;
        if (a.sink.mode == .irreversible) {
            a.query.torn = true;
            try a.sink.write(a.sink.ctx, new);
            a.query.written += kept(new);
            return;
        }
        if (a.sink.mode == .rechecked) {
            // Part of them may be out even if this fails, and the sink knows how much.
            a.query.written += kept(new);
            return a.sink.write(a.sink.ctx, new);
        }
        a.query.torn = a.sink.mode != .staged;
        try a.sink.write(a.sink.ctx, new);
        a.query.torn = false;
        a.query.written += kept(new);
    }

    /// What is left of an offer without the rows that earlier attempts wrote.
    fn unwritten(a: *RunningAttempt, offer: c.Offer) !?c.Offer {
        if (a.skip == 0) return offer;
        const rows = kept(offer);
        if (rows <= a.skip) {
            a.skip -= rows;
            return null;
        }
        var tile = switch (offer) {
            .tile => |tile| tile,
            .frame => return error.UnexpectedFrame, // only a staged sink takes frames, and that starts again from nothing
        };
        std.debug.assert(tile.len <= 64 * a.mask.len);
        const keep = a.mask[0 .. std.math.divCeil(usize, tile.len, 64) catch unreachable];
        @memset(keep, 0);
        for (0..tile.len) |lane| if (c.isSet(tile.keep, lane)) {
            if (a.skip > 0) a.skip -= 1 else keep[lane / 64] |= @as(u64, 1) << @intCast(lane % 64);
        };
        tile.keep = keep;
        return .{ .tile = tile };
    }

    fn window(a: *const RunningAttempt, id: c.StepId) c.Window {
        return switch (a.spec.steps[id.index()].op) {
            .read => |plan| plan.window,
            else => .{},
        };
    }

    /// All leases draw on the attempt's one ledger, so what one borrower takes, no other can have. `by`: null for the
    /// driver and the sink.
    fn lease(a: *const RunningAttempt, by: ?c.StepId) c.Lease {
        const charged = if (by) |id| &a.borrowed[id.index()] else a.own;
        const all = charged.allocator();
        const most = mostRows();
        if (a.spec.budget.fixed)
            return .{ .allocator = all, .bytes = c.Lease.least_bytes, .rows = @min(most, c.Lease.least_rows), .least = true };
        return .{ .allocator = all, .bytes = @max(c.Lease.least_bytes, charged.budget.available()), .rows = most };
    }

    /// `ZPQ_TILE_ROWS`, a power of two, makes tiles end after fewer rows. Answers and refusals may not depend on where
    /// they end. Only programs built for tests (`-Dcheck-build`) look at it.
    fn mostRows() usize {
        if (!build_options.check_build) return c.Lease.most_rows;
        const word = std.c.getenv("ZPQ_TILE_ROWS") orelse return c.Lease.most_rows;
        const rows = std.fmt.parseInt(usize, std.mem.span(word), 10) catch 0;
        if (rows == 0 or !std.math.isPowerOfTwo(rows) or rows > c.Lease.most_rows) @panic("ZPQ_TILE_ROWS is no power of two up to 16384");
        return rows;
    }

    /// Free every step that no phase from `at` on reads or takes as an input.
    fn release(a: *RunningAttempt, at: usize) void {
        for (a.running, a.products, 0..) |*running, *product, n| {
            const step = running.* orelse continue;
            if (a.spec.neededFrom(at, .of(n))) continue;
            step.deinit(step.ctx);
            running.* = null;
            product.* = null;
            if (a.spec.steps[n].op == .scalar) {
                a.scalars[a.spec.steps[n].op.scalar.index()] = null;
            }
        }
    }
};

/// What a phase's arms share. Segments are numbered through all of them, in the order the plan lists the arms.
const RunningPhase = struct {
    /// How many segments the arms before the current one had.
    before: usize = 0,
    /// The first segment a LIMIT was met in, and the first that failed. Neither needs what comes after it, but all that
    /// comes before it still counts, and a failure counts only if the rows before it were not enough. So the answer or
    /// the error is the same with any number of workers. Only that the source has changed counts in the segment with the
    /// last row too.
    enough: std.atomic.Value(usize) = .init(std.math.maxInt(usize)),
    failed: std.atomic.Value(usize) = .init(std.math.maxInt(usize)),
    /// The last segment that is needed at all, as far as anybody knows. What becomes of a later one doesn't count, and
    /// the one a LIMIT is met in comes no later. See `c.Reply.last`.
    last: std.atomic.Value(usize) = .init(std.math.maxInt(usize)),
    /// Where the last phase's keeper sends its rows. No other keeper has an output.
    output: ?*RunningAttempt,
    /// Rows of the answer that could not be written. Whoever hands them out may be far ahead in a segment nobody needs,
    /// so this error doesn't go by segment: it always counts.
    unwritten: ?anyerror = null,
    /// The sink's own keeper, which workers without a segment can help.
    own: ?c.OutputKeeper,
    /// A sink gets one offer at a time. The keeper hands them out in order.
    writing: std.Io.Mutex = .init,

    fn publish(p: *RunningPhase, offer: c.Offer) !void {
        const a = p.output orelse return error.OutputBeforeLastPhase;
        p.writing.lockUncancelable(blocking.io);
        defer p.writing.unlock(blocking.io);
        if (p.unwritten) |err| return err; // what comes later must not follow a gap
        a.write(offer) catch |err| {
            p.unwritten = err;
            return err;
        };
    }
};

/// What one arm's workers share.
const RunningArm = struct {
    reader: c.Reader,
    /// What the reader's tiles are checked against in Debug. Null if it lends what a step has sealed.
    read: ?shapes.Read,
    phase: *RunningPhase,
    workers: []Worker,
    /// Its steps get none of its rows. See `c.Arm.drops`.
    drops_all: bool,
    /// See `c.Lent.failed`.
    places: []const ?c.Place,
    /// Guards `next`, the first segment nobody has taken, and `Worker.taken`.
    lock: std.Io.Mutex = .init,
    next: usize = 0,
    /// A worker has finished its segment, or has left.
    moved: std.Io.Condition = .init,
    /// How many segments there are, once a worker has asked for one too many.
    count: std.atomic.Value(usize) = .init(std.math.maxInt(usize)),
    /// Workers that are not through yet, counted before any has started.
    busy: std.atomic.Value(usize),
    /// Nobody has a segment any more, and there is none left. So whoever helps can go.
    over: std.atomic.Value(bool) = .init(false),
    /// What stopped a worker that had no segment, behind `lock`. It's not in any row, so an error in a segment counts
    /// before it.
    helpless: ?anyerror = null,
    /// The same, for all to see.
    stopped: std.atomic.Value(bool) = .init(false),
    timed: bool = false,
    profiler: ?*profile.Profiler = null,
    attempt: *const c.Attempt,
    orders: *Orders,
    into: c.StepId,
    /// The last phase put an encoder in front of the keeper.
    encoded_end: bool,
    /// Whether workers stay within 2 * workers segments of the oldest open one.
    bounded: bool = true,
    /// For `Reader.Promising.first_tile`, set once segment `mark - 1` has finished its first tile (or left).
    probed: bool = false,

    fn clockKind(arm: *const RunningArm, order: usize, i: usize) ?c.Summary.Clock {
        const steps = arm.orders.all[order].steps;
        if (i < steps.len) return kindOf(arm.attempt.steps[steps[i].index()].op);
        const end = i - steps.len;
        if (arm.encoded_end and end == 0) return .encode;
        return kindOf(arm.attempt.steps[arm.into.index()].op);
    }

    fn kindOf(op: c.Step.Op) ?c.Summary.Clock {
        return switch (op) {
            .rows => .filter,
            .group, .regroup => .fold,
            else => null,
        };
    }

    /// Take the next segment, or null if there is nothing left to do. Where finished segments wait in memory for what
    /// comes before them (`bounded`), nobody runs further ahead of the oldest open segment than two for each worker. And
    /// nobody begins what the reader thinks won't be needed before all it thinks will be is through.
    fn take(arm: *RunningArm, w: *Worker) ?usize {
        arm.lock.lockUncancelable(blocking.io);
        defer arm.lock.unlock(blocking.io);
        while (true) {
            if (!arm.needs(arm.next)) return null;
            if (!arm.bounded and arm.reader.promising == null) break;
            var oldest = arm.next;
            for (arm.workers) |other| if (other.taken) |segment| {
                oldest = @min(oldest, segment);
            };
            const early = if (arm.reader.promising) |p| switch (p) {
                .segments => |mark| oldest < mark and mark <= arm.next,
                .first_tile => |mark| if (mark == 0)
                    false
                else if (arm.next == mark - 1)
                    oldest < arm.next
                else if (arm.next >= mark)
                    !arm.probed
                else
                    false,
            } else false;
            if (!early and (!arm.bounded or arm.next - oldest < 2 * arm.workers.len)) break;
            arm.moved.waitUncancelable(blocking.io, &arm.lock);
        }
        w.taken = arm.next;
        arm.next += 1;
        return w.taken;
    }

    fn markProbed(arm: *RunningArm, segment: usize) void {
        const mark = switch (arm.reader.promising orelse return) {
            .first_tile => |m| m,
            .segments => return,
        };
        if (mark == 0 or segment + 1 != mark) return;
        arm.lock.lockUncancelable(blocking.io);
        defer arm.lock.unlock(blocking.io);
        if (!arm.probed) {
            arm.probed = true;
            arm.moved.broadcast(blocking.io);
        }
    }

    /// Worker `w` is through with its segment, or gives up on it.
    fn leave(arm: *RunningArm, w: *Worker) void {
        const over = over: {
            arm.lock.lockUncancelable(blocking.io);
            defer arm.lock.unlock(blocking.io);
            if (w.taken) |seg| if (arm.reader.promising) |p| if (p == .first_tile and p.first_tile > 0 and seg + 1 == p.first_tile) {
                arm.probed = true;
            };
            w.taken = null;
            arm.moved.broadcast(blocking.io);
            for (arm.workers) |other| if (other.taken != null) break :over false;
            // A segment that isn't needed now never will be. So whoever is last sees this, also if some never started.
            break :over !arm.needs(arm.next);
        };
        if (over) if (arm.phase.own) |own| {
            arm.over.store(true, .release);
            own.wake(own.step.ctx);
        };
    }

    fn needs(arm: *const RunningArm, segment: usize) bool {
        const n = arm.phase.before + segment;
        return segment < arm.count.load(.monotonic) and !arm.stopped.load(.monotonic) and
            n <= arm.phase.enough.load(.monotonic) and n <= arm.phase.failed.load(.monotonic) and
            n <= arm.phase.last.load(.monotonic);
    }

    fn stop(arm: *RunningArm, err: anyerror) void {
        arm.lock.lockUncancelable(blocking.io);
        defer arm.lock.unlock(blocking.io);
        if (arm.helpless == null) arm.helpless = err;
        arm.stopped.store(true, .monotonic);
        arm.moved.broadcast(blocking.io);
    }
};

/// The orders in which an arm can make its joins. All workers begin with the first, and each goes over to another between
/// two tiles if that is cheaper by what has come of the last rows. A file can be sorted by the key of a join, so nobody
/// decides that once and for all.
const Orders = struct {
    attempt: *RunningAttempt,
    ends: []const c.RunningStep,
    all: []const c.Arm,
    /// For each step of the planned arm. None of this is there if it has only one order.
    known: []const Known = &.{},
    flows: []const Flow = &.{},
    lock: std.Io.Mutex = .init,
    /// The steps of each order that a worker has gone over to.
    steps: []?[]const c.RunningStep = &.{},
    /// There was no memory for one. Then nobody asks again.
    refused: bool = false,

    /// What it takes to look a row up in a table with few keys, or right after another copy of the same row, against 1
    /// for a new one in a large table. It depends on the caches: on the one machine where it was measured it was 0.2 to
    /// 0.5, less with several workers.
    const near = 0.25;
    const few_keys = 4096;
    /// So much cheaper has another order to be, or workers would go back and forth.
    const margin = 1.15;
    /// How many times the loss from an order that was no better has to be earned back before the next try.
    const earned_back = 4;
    /// Nobody goes over to an order in which a row costs more than this if it finds a partner everywhere. As long as few
    /// do it may be the cheapest, but then one tile of others can take longer than all of that has saved.
    const most = 64;
    /// How many rows go by before the next look.
    const rows = 8192;

    const Known = struct {
        /// None if it looks nothing up.
        price: f64 = 0,
        /// How many partners a row has that has any.
        each: f64 = 1,
        all_go_on: bool = false,
    };
    /// How many rows went into a step and came out, those of late counting more.
    const Flow = struct { in: f64, out: f64 };

    fn at(one: c.Arm, i: usize) usize {
        return if (one.was.len > 0) one.was[i] else i;
    }

    /// What the lookups for a row cost in this order.
    fn price(o: *const Orders, one: c.Arm, flows: []const Flow) f64 {
        var all: f64 = 0;
        var copies: f64 = 1;
        var different: f64 = 1;
        for (0..one.steps.len) |i| {
            const its, const flow = .{ o.known[at(one, i)], flows[at(one, i)] };
            all += its.price * (different + (copies - different) * near);
            const each = flow.out / flow.in;
            if (!its.all_go_on) different *= @min(1, each / its.each);
            copies = @max(different, copies * each);
        }
        return all;
    }

    /// What a worker has in the steps of an order.
    fn statesOf(o: *Orders, order: usize, n: usize) ![]const c.StepWorker {
        o.lock.lockUncancelable(blocking.io);
        defer o.lock.unlock(blocking.io);
        const steps = o.steps[order] orelse steps: {
            if (o.refused) return error.OutOfMemory;
            errdefer o.refused = true;
            o.steps[order] = try o.attempt.stepsOf(o.all[order], o.ends);
            break :steps o.steps[order].?;
        };
        const states = try o.attempt.arena.alloc(c.StepWorker, steps.len);
        for (states, steps) |*state, step| state.* = step.worker(step.ctx, n);
        return states;
    }
};

/// One worker's way through an arm.
const Worker = struct {
    arm: *RunningArm,
    n: usize,
    /// This worker's state in each step, the keeper's last.
    states: []const c.StepWorker,
    /// Which of the arm's `orders` it is in, its state in each, and what came of the last rows. Empty if there is one.
    order: usize = 0,
    others: [][]const c.StepWorker = &.{},
    flows: []Orders.Flow = &.{},
    /// What a row cost in the order before, when it left that. For so many looks (`wait`) none counts as cheaper than
    /// `dear`, which is what the last one cost that was no better.
    left: f64 = std.math.inf(f64),
    dear: f64 = 0,
    wait: f64 = 0,
    /// How many rows came since it last looked, and how many of this segment's have gone out of the joins.
    since: f64 = 0,
    joined: u64 = 0,
    /// The segment it is in, or the one it failed in.
    at: ?usize = null,
    /// The same segment, for the others to see.
    taken: ?usize = null,
    failure: ?anyerror = null,
    /// Which of its steps failed, if it was one.
    failed_in: ?usize = null,
    /// Where the reader failed, if it was the reader.
    place: ?c.Place = null,
    /// This worker's times. Summed into the summary after every worker has joined.
    decode_ns: u64 = 0,
    filter_ns: u64 = 0,
    fold_ns: u64 = 0,
    /// Calling OS thread's profile buffer, acquired once at `run` entry.
    prof: ?*profile.Thread = null,
    segments: u64 = 0,

    fn addDecode(w: *Worker, began: i64) void {
        if (!w.arm.timed) return;
        const ended = clock.monoNs();
        w.decode_ns += @intCast(@max(0, ended - began));
        profile.record(w.prof, .decode, began, ended, profile.args(.{}));
    }

    fn addClock(w: *Worker, i: usize, began: i64) void {
        if (!w.arm.timed) return;
        const kind = w.arm.clockKind(w.order, i) orelse return;
        const ended = clock.monoNs();
        const ns: u64 = @intCast(@max(0, ended - began));
        switch (kind) {
            .filter => {
                w.filter_ns += ns;
                profile.record(w.prof, .filter, began, ended, profile.args(.{}));
            },
            .fold => {
                w.fold_ns += ns;
                profile.record(w.prof, .aggregate, began, ended, profile.args(.{}));
            },
            else => {},
        }
    }

    fn run(w: *Worker) void {
        const arm = w.arm;
        w.prof = profile.threadOf(arm.profiler, .scan);
        const w_began = if (profile.enabled and w.prof != null) clock.monoNs() else 0;
        const usage0 = if (profile.enabled and w.prof != null) profile.usage(.thread) else profile.Usage{};
        defer if (profile.enabled and w.prof != null) {
            const du = profile.usage(.thread).sub(usage0);
            profile.record(w.prof, .scan_worker, w_began, clock.monoNs(), profile.args(.{
                w.n, w.segments, du.user_ns, du.sys_ns, du.minor_faults, du.major_faults,
            }));
        };
        var going = true;
        while (going) {
            going = w.work() catch |err| failed: {
                w.failure = err;
                w.place = arm.places[w.n];
                _ = arm.phase.failed.fetchMin(arm.phase.before + w.at.?, .monotonic);
                // Give back what this worker still borrows. If that has changed meanwhile, nothing else it met counts.
                _ = arm.reader.nextTile(w.n, .{ .stop = true }) catch |late| if (late == error.SourceChanged) {
                    w.failure = late;
                    w.failed_in = null;
                    w.place = arm.places[w.n];
                };
                break :failed false;
            };
            arm.leave(w);
            if (w.failure != null) break;
            if (arm.phase.own) |own| w.help(own, going) catch |err| {
                arm.stop(err);
                break;
            };
        }
        // The last one out stops the pumps. If too few threads start for all workers, there are no pumps to stop.
        if (arm.busy.fetchSub(1, .acq_rel) == 1) arm.reader.close();
    }

    /// Take a segment and bring its rows to the keeper. False if there is none left for this worker.
    fn work(w: *Worker) !bool {
        const arm = w.arm;
        const segment = arm.take(w) orelse return false;
        w.at = segment;
        const opened = if (arm.timed) clock.monoNs() else 0;
        if (!try arm.reader.segment(w.n, segment)) {
            w.addDecode(opened);
            _ = arm.count.fetchMin(segment, .monotonic);
            return false;
        }
        w.addDecode(opened);
        w.segments += 1;
        const n = arm.phase.before + if (arm.reader.places.len > 0) arm.reader.places[segment] else segment;
        var stop = false;
        var known = false;
        var probed_first = false;
        w.joined = 0;
        while (true) {
            const began = if (arm.timed) clock.monoNs() else 0;
            const came = try arm.reader.nextTile(w.n, .{ .stop = stop, .known = known }) orelse {
                w.addDecode(began);
                break;
            };
            w.addDecode(began);
            known = false;
            switch (came) {
                .offer => |offer| if (!arm.drops_all) {
                    try w.push(0, if (arm.reader.vtable.rest == null) stamp(offer, n) else offer);
                },
                .passed => {},
                .counted => |counted| if (!arm.drops_all) try w.pushCounted(counted, n),
                .values => |values| known = try w.knows(values, n),
            }
            if (!probed_first) {
                probed_first = true;
                arm.markProbed(segment);
            }
            stop = w.hasEnough() or !arm.needs(segment);
            if (w.since >= Orders.rows and !stop) try w.reorder();
        }
        // The reader may have ended it because it isn't needed any more.
        if (stop or !arm.needs(segment)) return false;
        const rest: ?c.Rest = if (arm.reader.vtable.rest) |rest| rest(arm.reader.ctx, segment) else null;
        for (w.states, 0..) |state, i| {
            const began = if (arm.timed) clock.monoNs() else 0;
            const reply = state.endSegment(state.ctx, n, rest) catch |err| return w.failIn(i, err);
            w.addClock(i, began);
            try w.follow(i, reply);
        }
        return true;
    }

    /// This worker has no segment, but others may have theirs still. It has nothing of the reader any more, nor is it
    /// anywhere in the answer. So it only does what the keeper has for it. If it is `going` on to another segment, it
    /// doesn't wait for that.
    fn help(w: *Worker, own: c.OutputKeeper, going: bool) !void {
        const arm = w.arm;
        const keeper = w.states[w.states.len - 1];
        while (going or own.wait(own.step.ctx, &arm.over)) {
            var more = true;
            while (more) {
                // Nothing of this attempt will be used.
                if (arm.stopped.load(.monotonic) or arm.phase.failed.load(.monotonic) != std.math.maxInt(usize)) return;
                const reply = try keeper.more(keeper.ctx);
                std.debug.assert(reply.enough == null); // see `handsOnAll`
                if (reply.output) |offer| try arm.phase.publish(offer);
                more = switch (reply.flow) {
                    .next => false,
                    .more => true,
                    .not_proven => |reason| return setback(reason),
                };
            }
            if (going) return;
        }
    }

    /// Go on in the cheapest order. If there's no memory for its steps, stay in this one.
    fn reorder(w: *Worker) !void {
        const orders = w.arm.orders;
        w.since = 0;
        w.wait -= 1;
        var best = w.order;
        const here = orders.price(orders.all[best], w.flows);
        var least = here / Orders.margin;
        for (orders.all, 0..) |other, i| {
            const costs = @max(orders.price(other, w.flows), if (w.wait > 0) w.dear else 0);
            if (costs >= least) continue;
            least = costs;
            best = i;
        }
        for (w.flows) |*flow| if (flow.in > 1) {
            flow.* = .{ .in = flow.in / 2, .out = flow.out / 2 };
        };
        if (best == w.order) return;
        if (w.others[best].len == 0) w.others[best] = orders.statesOf(best, w.n) catch |err|
            return if (err != error.OutOfMemory) err;
        w.states = w.others[best];
        w.order = best;
        // What rows cost is known in the order they take, and a guess in the others: whether they find someone in one table
        // may go by whether they do in another. So that nobody goes back and forth, the loss is earned back first.
        if (here > w.left) {
            w.dear = here;
            w.wait = Orders.earned_back * (here / w.left - 1);
        }
        w.left = here;
        if (builtin.is_test) _ = changed.fetchAdd(1, .monotonic);
    }

    /// Count a tile on its way into step `i`. Behind the joins its rows get their numbers here, since each order would
    /// count them by itself.
    fn count(w: *Worker, i: usize, tile: c.Tile) c.Tile {
        const one = w.arm.orders.all[w.order];
        if (i > one.steps.len) return tile;
        const rows: f64 = @floatFromInt(kept(.{ .tile = tile }));
        if (i == 0) w.since += rows else w.flows[Orders.at(one, i - 1)].out += rows;
        if (i < one.steps.len) {
            w.flows[Orders.at(one, i)].in += rows;
            return tile;
        }
        var out = tile;
        out.first = w.joined;
        w.joined += tile.len;
        return out;
    }

    /// Give a step one offer, and the next step whatever comes out, until this one has no more to give. A probe with
    /// many matches waits here, on the stack, while the steps after it use what it has found so far.
    fn push(w: *Worker, i: usize, offer: c.Offer) anyerror!void {
        if (builtin.mode == .debug and offer == .tile) {
            const gaps = if (w.arm.read) |read| read.plan.unread.len > 0 else false;
            const checked = if (i == 0) shapes.check(offer.tile, w.arm.read) else shapes.checkNext(offer.tile, gaps);
            checked catch |err| std.debug.panic("{t} in a tile that step {d} of an arm is given", .{ err, i });
        }
        if (i == w.states.len) return w.arm.phase.publish(offer);
        const state = w.states[i];
        const began = if (w.arm.timed) clock.monoNs() else 0;
        const reply = switch (offer) {
            .tile => |tile| state.tile(state.ctx, if (w.flows.len > 0) w.count(i, tile) else tile),
            .frame => |frame| state.frame(state.ctx, frame),
        } catch |err| return w.failIn(i, err);
        w.addClock(i, began);
        try w.follow(i, reply);
    }

    /// Give the keeper what the reader has counted. Only a read whose plan asks for it may do that. If there is a filter
    /// in between, the reader has to have applied that very one.
    fn pushCounted(w: *Worker, counted: c.Counted, segment: usize) !void {
        const plan = if (w.arm.read) |read| read.plan else return error.UnexpectedCounts;
        const filter = if (plan.filter) |filter| filter.program else null;
        if (plan.counts == .none or counted.passed_filter != filter) return error.UnexpectedCounts;
        const to: usize = @intFromBool(filter != null);
        if (w.states.len != to + 1) return error.UnexpectedCounts;
        if (filter != null) switch (w.arm.attempt.steps[w.arm.orders.all[0].steps[0].index()].op) {
            .rows => |rows| if (rows.filter != filter or rows.for_join or (rows.movesColumns() and plan.counts != .places)) return error.UnexpectedCounts,
            else => return error.UnexpectedCounts,
        };
        const state = w.states[to];
        const take = state.counted orelse return error.UnexpectedCounts;
        if (builtin.mode == .debug) counted.check() catch |err|
            std.debug.panic("{t} in what a reader has counted", .{err});
        var stamped = counted;
        stamped.segment = segment;
        const began = if (w.arm.timed) clock.monoNs() else 0;
        const reply = take(state.ctx, stamped) catch |err| return w.failIn(to, err);
        w.addClock(to, began);
        try w.follow(to, reply);
    }

    /// Whether rows like these would change nothing for the keeper. Only a read whose plan says `which` may ask that.
    fn knows(w: *Worker, values: c.Values, segment: u64) !bool {
        const plan = if (w.arm.read) |read| read.plan else return error.UnexpectedCounts;
        if (plan.which == .none) return error.UnexpectedCounts;
        const i = w.states.len - 1;
        const ask = w.states[i].knows orelse return error.UnexpectedCounts;
        const began = if (w.arm.timed) clock.monoNs() else 0;
        var stamped = values;
        stamped.segment = segment;
        const answer = ask(w.states[i].ctx, stamped) catch |err| return w.failIn(i, err);
        w.addClock(i, began);
        return answer;
    }

    fn follow(w: *Worker, i: usize, first: c.Reply) anyerror!void {
        var reply = first;
        while (true) {
            if (reply.enough) |segment| {
                std.debug.assert(i + 1 == w.states.len and reply.flow == .next); // the keeper, with nothing left to hand out
                _ = w.arm.phase.enough.fetchMin(@intCast(segment), .monotonic);
            }
            if (reply.last orelse reply.enough) |segment| {
                const last: usize = @intCast(segment);
                // First the workers hear of it, so that one whose segment the reader ends knows why.
                if (w.arm.phase.last.fetchMin(last, .monotonic) > last)
                    w.arm.reader.vtable.until(w.arm.reader.ctx, last -| w.arm.phase.before);
            }
            if (reply.output) |offer| try w.push(i + 1, offer);
            switch (reply.flow) {
                .next => return,
                .more => if (w.hasEnough()) return,
                .not_proven => |reason| return setback(reason),
            }
            const began = if (w.arm.timed) clock.monoNs() else 0;
            reply = w.states[i].more(w.states[i].ctx) catch |err| return w.failIn(i, err);
            w.addClock(i, began);
        }
    }

    fn failIn(w: *Worker, i: usize, err: anyerror) anyerror {
        w.failed_in = i;
        return err;
    }

    /// A LIMIT was met in this worker's segment or before it.
    fn hasEnough(w: *const Worker) bool {
        return w.arm.phase.enough.load(.monotonic) <= w.arm.phase.before + w.at.?;
    }
};

const Task = union(enum) {
    work: *Worker,
    pump: c.Reader,

    fn run(task: *Task) void {
        switch (task.*) {
            .work => |w| w.run(),
            .pump => |reader| reader.pump(),
        }
    }
};

const Share = struct {
    worker: c.StepWorker,
    profiler: ?*profile.Profiler = null,
    drained: anyerror!c.Drained = .done,

    fn run(share: *Share) void {
        const span = profile.Span.begin(profile.threadOf(share.profiler, .scan));
        share.drained = share.worker.drain(share.worker.ctx);
        span.end(.merge, profile.args(.{}));
    }
};

fn stamp(offer: c.Offer, segment: usize) c.Offer {
    var stamped = offer;
    switch (stamped) {
        inline else => |*one| one.segment = segment,
    }
    return stamped;
}

/// How many rows an offer has.
fn kept(offer: c.Offer) u64 {
    const tile = switch (offer) {
        .tile => |tile| tile,
        .frame => |frame| return frame.rows,
    };
    if (tile.keep.len == 0) return tile.len;
    var n: u64 = 0;
    for (tile.keep) |word| n += @popCount(word);
    return n;
}

test {
    _ = @import("drive_tests.zig");
}
