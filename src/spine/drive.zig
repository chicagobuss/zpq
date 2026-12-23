//! The one driver. It alone starts threads, lends memory, tries again and publishes.
//!
//! A plan is a list of attempts, and an attempt a list of phases that run one after another. A phase reads one or more
//! arms into one keeper: the step that holds everything it is given (groups, a join's table, sorted rows) or, in the
//! last phase, passes it on in order. Every worker of an arm does the same: take the next segment, push its tiles
//! through the steps, tell the steps that the segment has ended.
//!
//!     run              the attempts, until one succeeds or none is left for the failure
//!       Attempt.run    the phases: start the keeper, run its arms, seal it
//!         Attempt.arm  the threads: workers and pumps over one reader
//!           Worker     the segments, the tiles, the steps

const std = @import("std");
const c = @import("contract.zig");
const spawn = @import("../core/spawn.zig");
const ledger = @import("../core/ledger.zig");
const blocking = @import("../core/blocking.zig");
const stored = @import("stored.zig");

/// What the driver is given: where memory comes from, how to open a source, and how to start a step.
pub const Host = struct {
    allocator: std.mem.Allocator,
    open: c.Open,
    transport: ?*anyopaque = null,
    start: c.Start,
};

/// Run a plan to its one answer or its one error. An attempt that fails for a reason the plan foresaw is followed by
/// the next one, unless rows are already out that nobody can take back. Incorrect data is never a reason to try again.
pub fn run(host: Host, r: *c.Run, sink: c.Sink) !void {
    while (true) {
        const spec = &r.plan.attempts[r.attempt];
        if (attempt(host, r, spec, sink)) |_| {
            return sink.commit(sink.ctx);
        } else |err| {
            sink.abort(sink.ctx);
            if (r.published and !sink.staged) return err;
            r.attempt = next(spec, err) orelse return err;
            r.published = false;
        }
    }
}

fn next(spec: *const c.Attempt, err: anyerror) ?c.Id {
    const reason: c.Reason = switch (err) {
        error.OutOfMemory, error.ExceededMemoryBudget => .capacity,
        error.NotProven => .proof,
        error.DuplicateBuildKey => .duplicate_build_key,
        error.Unsorted => .unsorted,
        else => return null,
    };
    for (spec.edges) |edge| if (edge.reason == reason) return edge.target;
    return null;
}

fn setback(reason: c.Reason) anyerror {
    return switch (reason) {
        .capacity => error.ExceededMemoryBudget,
        .proof => error.NotProven,
        .duplicate_build_key => error.DuplicateBuildKey,
        .unsorted => error.Unsorted,
    };
}

/// One attempt on a ledger of its own. All it borrowed is back before the next one starts.
fn attempt(host: Host, r: *c.Run, spec: *const c.Attempt, sink: c.Sink) !void {
    var budget: ledger.SharedBudget = .{ .limit = spec.budget.peak };
    var charged: ledger.Charged = .{ .child = host.allocator, .budget = &budget };
    defer std.debug.assert(budget.used.load(.monotonic) == 0);
    var arena: std.heap.ArenaAllocator = .init(charged.allocator());
    defer arena.deinit();
    var a: Attempt = .{
        .host = host,
        .query = r,
        .spec = spec,
        .sink = sink,
        .budget = &budget,
        .memory = charged.allocator(),
        .arena = arena.allocator(),
    };
    a.run() catch |err| return charged.refusal(err);
}

const Attempt = struct {
    host: Host,
    query: *c.Run,
    spec: *const c.Attempt,
    sink: c.Sink,
    budget: *ledger.SharedBudget,
    /// What readers and steps allocate from. The driver's own lists are in `arena`.
    memory: std.mem.Allocator,
    arena: std.mem.Allocator,
    /// Both by step: what has been started, and what it sealed.
    stores: []?c.Store = &.{},
    products: []?c.Product = &.{},

    fn run(a: *Attempt) !void {
        a.stores = try a.arena.alloc(?c.Store, a.spec.steps.len);
        @memset(a.stores, null);
        a.products = try a.arena.alloc(?c.Product, a.spec.steps.len);
        @memset(a.products, null);
        defer a.release(a.spec.phases.len);

        for (a.spec.phases, 1..) |spec, done| {
            const keeper = try a.start(spec.into);
            var phase: Phase = .{ .output = if (done == a.spec.phases.len) a else null };
            for (spec.arms) |one| try a.arm(one, keeper, &phase);
            try a.drain(keeper);
            switch (try keeper.seal(keeper.ctx)) {
                // What the last phase holds nobody would read, and an earlier phase that kept nothing leaves nothing to read.
                .sealed => |product| if (done == a.spec.phases.len) return error.AnswerNotHandedOut else {
                    a.products[spec.into] = product;
                },
                .streamed => if (done < a.spec.phases.len) return error.NothingSealed,
                .not_proven => |reason| return setback(reason),
            }
            a.release(done);
        }
    }

    /// Run one arm: its workers, and the reader's pumps beside them.
    fn arm(a: *Attempt, spec: c.Arm, keeper: c.Store, phase: *Phase) !void {
        if (phase.before > phase.enough.load(.monotonic)) return; // an earlier arm had all the rows a LIMIT asks for
        const stores = try a.arena.alloc(c.Store, spec.steps.len + 1);
        for (spec.steps, stores[0..spec.steps.len]) |id, *store| store.* = try a.start(id);
        stores[spec.steps.len] = keeper;

        const reader = try a.open(spec.read);
        defer reader.deinit();
        defer reader.close();
        const workers = try a.arena.alloc(Worker, a.spec.workers);
        var shared: Arm = .{
            .reader = reader,
            .phase = phase,
            .budget = a.budget,
            .workers = workers,
            .busy = .init(workers.len),
        };
        for (workers, 0..) |*w, n| {
            const steps = try a.arena.alloc(c.Worker, stores.len);
            for (steps, stores) |*step, store| step.* = store.worker(store.ctx, n);
            w.* = .{ .arm = &shared, .n = n, .steps = steps };
        }
        const pumps = if (reader.vtable.pump == null) 0 else a.window(spec.read).jobs;
        const tasks = try a.arena.alloc(Task, workers.len + pumps);
        for (tasks[0..workers.len], workers) |*task, *w| task.* = .{ .work = w };
        @memset(tasks[workers.len..], .{ .pump = reader });

        // Threads take the tasks in order, so if only some can start, they are workers. If none can, this one works.
        if (tasks.len == 1 or !spawn.runTree(Task, tasks, .{}, Task.run)) workers[0].run();
        if (shared.tight.load(.monotonic)) shared.serially();

        if (phase.unwritten) |err| return err;
        const failed = phase.failed.load(.monotonic);
        if (failed < phase.enough.load(.monotonic)) {
            for (workers) |w| if (w.failure) |err| if (phase.before + w.at.?.segment == failed) return err;
        }
        phase.before +|= shared.count.load(.monotonic);
    }

    /// Every segment is in: each worker finishes its share of what the keeper holds, all at once. `more` asks for
    /// another round, which starts when every worker has ended this one.
    fn drain(a: *Attempt, keeper: c.Store) !void {
        const shares = try a.arena.alloc(Share, a.spec.workers);
        for (shares, 0..) |*share, n| share.* = .{ .worker = keeper.worker(keeper.ctx, n) };
        var again = true;
        while (again) {
            spawn.eachTask(Share, shares, .{}, Share.run);
            again = false;
            for (shares) |share| {
                const reply = try share.reply;
                if (reply.output != null) return error.UnexpectedDrainOutput; // rows go out with their segment, in order
                switch (reply.flow) {
                    .next => {},
                    .more => again = true,
                    .not_proven => |reason| return setback(reason),
                }
            }
        }
    }

    fn start(a: *Attempt, id: c.Id) !c.Store {
        const step = a.spec.steps[id];
        const products = try a.arena.alloc(c.Product, step.inputs.len);
        for (products, step.inputs) |*product, input| product.* = a.products[input].?;
        const evaluator = a.query.plan.bound.evaluator;
        const store = try a.host.start(step, products, a.lease(0), a.spec.workers, evaluator);
        a.stores[id] = store;
        return store;
    }

    /// An arm reads a source, or what an earlier phase sealed.
    fn open(a: *Attempt, id: c.Id) !c.Reader {
        const plan = switch (a.spec.steps[id].op) {
            .read => |plan| plan,
            else => return stored.open(a.products[id].?, a.lease(0), a.spec.workers),
        };
        const cuts = try a.arena.dupe(c.Cut, plan.cuts);
        for (cuts) |*cut| if (cut.* == .after_seal) {
            const product = a.products[cut.after_seal.producer].?;
            cut.* = try stored.resolve(cut.*, product, .{ .allocator = a.arena, .bytes = 0 });
        };
        const source = a.query.plan.bound.sources[plan.source];
        return a.host.open(a.host.transport, a.lease(plan.window.bytes), source, plan, a.spec.workers, .{ .cuts = cuts });
    }

    fn window(a: *const Attempt, id: c.Id) c.Window {
        return switch (a.spec.steps[id].op) {
            .read => |plan| plan.window,
            else => .{},
        };
    }

    /// All leases draw on the attempt's one ledger, so what one borrower takes, no other can have. `bytes` promises
    /// nothing: it is the window a read was planned with or, for a step, all that is free at this moment.
    fn lease(a: *const Attempt, bytes: usize) c.Lease {
        return .{ .allocator = a.memory, .bytes = if (bytes > 0) bytes else a.budget.available() };
    }

    /// Free every step that no phase from `at` on reads or takes as an input.
    fn release(a: *Attempt, at: usize) void {
        for (a.stores, a.products, 0..) |*store, *product, id| {
            const s = store.* orelse continue;
            if (a.neededFrom(at, @intCast(id))) continue;
            s.deinit(s.ctx);
            store.* = null;
            product.* = null;
        }
    }

    fn neededFrom(a: *const Attempt, at: usize, id: c.Id) bool {
        for (a.spec.phases[at..]) |phase| {
            if (a.takes(phase.into, id)) return true;
            for (phase.arms) |one| {
                if (one.read == id or a.takes(one.read, id)) return true;
                for (one.steps) |step| if (a.takes(step, id)) return true;
            }
        }
        return false;
    }

    fn takes(a: *const Attempt, step: c.Id, id: c.Id) bool {
        return std.mem.indexOfScalar(c.Id, a.spec.steps[step].inputs, id) != null;
    }
};

/// What a phase's arms share. Segments are numbered through all of them, in the order the plan lists the arms.
const Phase = struct {
    /// How many segments the arms before the current one had.
    before: u64 = 0,
    /// The first segment a LIMIT was met in, and the first that failed. Neither needs what comes after it, but all that
    /// comes before it still counts, and a failure counts only if the rows before it were not enough. So the answer or
    /// the error is the same with any number of workers.
    enough: std.atomic.Value(u64) = .init(std.math.maxInt(u64)),
    failed: std.atomic.Value(u64) = .init(std.math.maxInt(u64)),
    /// Where the last phase's keeper sends its rows. No other keeper has an output.
    output: ?*Attempt,
    /// Rows of the answer that could not be written. Whoever hands them out may be far ahead in a segment nobody needs,
    /// so this error doesn't go by segment: it always counts.
    unwritten: ?anyerror = null,
    /// A sink gets one offer at a time. The keeper decides whether they come in order: rows do, whole row groups say
    /// themselves where they belong.
    writing: std.Io.Mutex = .init,

    fn publish(p: *Phase, offer: c.Offer) !void {
        const a = p.output orelse return error.OutputBeforeLastPhase;
        p.writing.lockUncancelable(blocking.io);
        defer p.writing.unlock(blocking.io);
        a.query.published = true;
        a.sink.write(a.sink.ctx, offer) catch |err| {
            p.unwritten = err;
            return err;
        };
    }
};

/// What one arm's workers share.
const Arm = struct {
    reader: c.Reader,
    phase: *Phase,
    budget: *const ledger.SharedBudget,
    workers: []Worker,
    /// Guards `next`, the first segment nobody has taken, and `Worker.taken`.
    lock: std.Io.Mutex = .init,
    next: usize = 0,
    /// A worker has finished its segment, or has left.
    moved: std.Io.Condition = .init,
    /// How many segments there are, once a worker has asked for one too many.
    count: std.atomic.Value(usize) = .init(std.math.maxInt(usize)),
    /// Workers that are not through yet, counted before any has started.
    busy: std.atomic.Value(usize),
    /// Memory is short: every worker leaves after its current tile. Happens only once.
    tight: std.atomic.Value(bool) = .init(false),
    mode: enum { parallel, begun, rest } = .parallel,

    fn pause(arm: *Arm) void {
        if (arm.mode == .parallel and !arm.tight.swap(true, .monotonic)) arm.reader.pause(true);
    }

    /// One worker at a time from here on, each with the state it has: first the segments that were begun, in order,
    /// then the rest.
    fn serially(arm: *Arm) void {
        const workers = arm.workers;
        arm.tight.store(false, .monotonic);
        arm.reader.pause(false);
        arm.mode = .begun;
        std.mem.sort(Worker, workers, {}, Worker.earlier);
        for (workers) |*w| if (w.at != null and w.failure == null) w.run();
        arm.mode = .rest;
        for (workers) |*w| if (w.at == null) return w.run();
    }

    /// Take the next segment, or null if there is nothing left to do. What is finished early has to wait in memory for
    /// what comes before it, so nobody runs further ahead of the oldest open segment than two for each worker.
    fn take(arm: *Arm, w: *Worker) ?usize {
        arm.lock.lockUncancelable(blocking.io);
        defer arm.lock.unlock(blocking.io);
        while (true) {
            if (arm.mode == .begun or arm.tight.load(.monotonic) or !arm.needs(arm.next)) return null;
            var oldest = arm.next;
            for (arm.workers) |other| if (other.taken) |segment| {
                oldest = @min(oldest, segment);
            };
            if (arm.next - oldest < 2 * arm.workers.len) break;
            arm.moved.waitUncancelable(blocking.io, &arm.lock);
        }
        w.taken = arm.next;
        arm.next += 1;
        return w.taken;
    }

    /// Worker `w` is through with its segment, or gives up on it.
    fn leave(arm: *Arm, w: *Worker) void {
        arm.lock.lockUncancelable(blocking.io);
        defer arm.lock.unlock(blocking.io);
        w.taken = null;
        arm.moved.broadcast(blocking.io);
    }

    fn needs(arm: *const Arm, segment: usize) bool {
        const n = arm.phase.before + segment;
        return segment < arm.count.load(.monotonic) and
            n <= arm.phase.enough.load(.monotonic) and n <= arm.phase.failed.load(.monotonic);
    }
};

/// One worker's way through an arm. The same code runs on many threads and, after a pause, on one.
const Worker = struct {
    arm: *Arm,
    n: usize,
    /// This worker's state in each step, the keeper's last.
    steps: []const c.Worker,
    /// The segment it is in. Every row before `row` has been through all steps.
    at: ?c.Cursor = null,
    /// The same segment, for the others to see.
    taken: ?usize = null,
    /// Nobody needs the rest of the segment.
    stop: bool = false,
    failure: ?anyerror = null,

    fn run(w: *Worker) void {
        const arm = w.arm;
        w.work() catch |err| {
            w.failure = err;
            _ = arm.phase.failed.fetchMin(arm.phase.before + w.at.?.segment, .monotonic);
            _ = arm.reader.nextTile(w.n, .{ .stop = true }) catch null; // give back what this worker still borrows
        };
        arm.leave(w);
        // The last one out stops the pumps. If too few threads start for all workers, there are no pumps to stop.
        if (arm.mode == .parallel and arm.busy.fetchSub(1, .acq_rel) == 1 and !arm.tight.load(.monotonic)) arm.reader.close();
    }

    fn work(w: *Worker) !void {
        const arm = w.arm;
        while (try w.enter()) |segment| {
            const n = arm.phase.before + segment;
            while (try w.next()) |offer| {
                try w.push(0, stamp(offer, n));
                w.at.?.row = end(offer);
                if (arm.budget.tight()) arm.pause();
                w.stop = w.hasEnough() or !arm.needs(segment);
            }
            if (w.stop) return;
            // In a pause, null need not be the segment's end. Going back in finds out.
            if (arm.tight.load(.monotonic)) return;
            for (w.steps, 0..) |step, i| try w.follow(i, try step.endBlock(step.ctx, n));
            w.at = null;
            arm.leave(w);
        }
    }

    /// The next offer of the segment. A reader that runs out of memory has handed nothing out, so no row is lost if this
    /// worker leaves and comes back when the others are gone. Most often it was their tiles that took the room.
    fn next(w: *Worker) !?c.Offer {
        const arm = w.arm;
        while (true) return arm.reader.nextTile(w.n, .{ .stop = w.stop }) catch |err| {
            if (err != error.OutOfMemory or arm.mode != .parallel) return err;
            arm.pause();
            continue;
        };
    }

    /// Go back into the segment a pause left open, or take the next one. Null when there is nothing left to do.
    fn enter(w: *Worker) !?usize {
        const arm = w.arm;
        const at = w.at orelse c.Cursor{ .segment = arm.take(w) orelse return null, .row = 0 };
        w.at = at;
        if (!arm.needs(at.segment)) return null;
        if (try arm.reader.segment(w.n, at.segment, at.row)) return at.segment;
        if (at.row > 0) return error.SourceChanged;
        w.at = null;
        _ = arm.count.fetchMin(at.segment, .monotonic);
        return null;
    }

    /// Give a step one offer, and the next step whatever comes out, until this one has no more to give. A probe with
    /// many matches waits here, on the stack, while the steps after it use what it has found so far.
    fn push(w: *Worker, i: usize, offer: c.Offer) anyerror!void {
        if (i == w.steps.len) return w.arm.phase.publish(offer);
        try w.follow(i, try w.steps[i].take(w.steps[i].ctx, offer));
    }

    fn follow(w: *Worker, i: usize, first: c.Reply) anyerror!void {
        var reply = first;
        while (true) {
            if (reply.enough) |segment| {
                std.debug.assert(i + 1 == w.steps.len and reply.flow == .next); // the keeper, with nothing left to hand out
                _ = w.arm.phase.enough.fetchMin(segment, .monotonic);
            }
            if (reply.output) |offer| try w.push(i + 1, offer);
            switch (reply.flow) {
                // A step that learns on the way what can be left out has to be heard. None does so far, and dropping what
                // one says would never be noticed.
                .next => |feedback| return if (feedback.cuts.len > 0) error.UnheardFeedback,
                .more => if (w.hasEnough()) return,
                .not_proven => |reason| return setback(reason),
            }
            reply = try w.steps[i].resumeWork(w.steps[i].ctx);
        }
    }

    /// A LIMIT was met in this worker's segment or before it.
    fn hasEnough(w: *const Worker) bool {
        return w.arm.phase.enough.load(.monotonic) <= w.arm.phase.before + w.at.?.segment;
    }

    fn earlier(_: void, a: Worker, b: Worker) bool {
        const x = a.at orelse return false;
        const y = b.at orelse return true;
        return x.segment < y.segment;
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
    worker: c.Worker,
    reply: anyerror!c.Reply = .{},

    fn run(share: *Share) void {
        share.reply = share.worker.drain(share.worker.ctx);
    }
};

fn stamp(offer: c.Offer, segment: usize) c.Offer {
    var stamped = offer;
    switch (stamped) {
        .tile => |*tile| tile.segment = segment,
        .summary => |*summary| summary.segment = segment,
        .frame => {}, // knows its place in the file by itself
    }
    return stamped;
}

fn end(offer: c.Offer) u64 {
    return switch (offer) {
        .tile => |tile| tile.first + tile.len,
        .summary => |summary| summary.first + summary.rows,
        .frame => |frame| frame.rows,
    };
}

test {
    _ = @import("drive_tests.zig");
}
