//! A context's ceiling on the budgets its queries declare, shared by the queries that run on it at once. It admits
//! declared budgets; what a query then allocates is the engine's to hold to its budget (docs/libzpq.md, Memory).
//!
//! A query reserves its whole budget before it starts and returns it when it ends. Reservations are granted in
//! arrival order: a query waits while any query that arrived before it is still waiting, so a large query is never
//! overtaken forever by small ones. A query asking for more than the ceiling is refused at once. `close` wakes every
//! waiter with `error.Closed`.
//!
//! An Arrow stream keeps its budget while it waits for its reader, who may be about to start another query on the same
//! thread. So a query that names no budget makes do with what the streams leave, a stream with half of that (`share`),
//! and nobody waits forever for streams that nobody reads (`patience_ms`).
//!
//! Evictable bytes (cached footers and ETags) will live inside the same ceiling. The head waiter asks `reclaimer`,
//! when one is set, to free what it is short of before it blocks; nothing sets one yet.

const std = @import("std");
const Held = @import("service").Admission.Held;
const c = std.c;

pub const Error = error{
    /// The query asked for more than the whole ceiling.
    OverCeiling,
    /// `wait_ms` passed before the reservation could be granted.
    WaitTimeout,
    /// The time to wait passed, and all that is reserved is held by streams waiting for their readers.
    StreamsHoldMemory,
    /// `close` has begun, or this query's own `cancel`.
    Closed,
};

/// Frees evictable bytes held inside the ceiling. Called with the budget's lock held, so it must not call back into
/// the budget; it returns how many bytes it released, which `reserved` stops counting at once.
pub const Reclaimer = struct {
    ctx: *anyopaque,
    reclaimFn: *const fn (ctx: *anyopaque, need: usize) usize,
};

/// A query's place in line, and what a stream holds once it has had its turn.
pub const Claim = struct {
    node: std.DoublyLinkedList.Node = .{},
    stream: bool = false,
    in_line: bool = false,
    /// Whether it's known yet what it asks for. A stream takes its place before its request is read.
    asked: bool = false,
    cancelled: bool = false,
    /// What a stream holds.
    bytes: usize = 0,
};

pub const Budget = struct {
    lock: c.pthread_mutex_t = .{},
    cond: c.pthread_cond_t = .{},
    ceiling: usize,
    /// Bytes reserved by running queries, plus evictable bytes once a cache charges them.
    reserved: usize = 0,
    /// The highest `reserved` has been; for tests and stats.
    peak: usize = 0,
    /// What streams hold of `reserved`.
    streams: Held = .{},
    /// What is held by streams that wait for their readers, and when a reader last let one go on or had it wait.
    parked: usize = 0,
    moved_ms: u64 = 0,
    closed: bool = false,
    /// Waiters in arrival order; only the first may be granted.
    queue: std.DoublyLinkedList = .{},
    reclaimer: ?Reclaimer = null,
    /// How long a query without a `wait_ms` waits for streams that nobody reads.
    patience_ms: u64 = 30 * std.time.ms_per_s,

    /// The least that a query gets if it names no budget: enough to read or filter a file.
    const least = 16 << 20;

    pub fn init(ceiling: usize) Budget {
        return .{ .ceiling = ceiling };
    }

    /// Takes the last place in line for `claim`, which must stay where it is until `leave`.
    pub fn enqueue(self: *Budget, claim: *Claim) void {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        self.queue.append(&claim.node);
        claim.in_line = true;
    }

    /// Reserves `asked` bytes, or a `share` if that's null, and returns how many. Waits for its turn, at most
    /// `wait_ms` (null: as long as it takes, but see `patience_ms`). `held`: what is in the way of
    /// `error.StreamsHoldMemory`.
    pub fn acquire(self: *Budget, claim: *Claim, asked: ?usize, wait_ms: ?u64, held: *Held) Error!usize {
        const began = monoMs();
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        defer self.step(claim);
        claim.asked = true;
        if (asked) |bytes| if (bytes > self.ceiling) return error.OverCeiling;
        while (true) {
            if (self.closed or claim.cancelled) return error.Closed;
            const first = self.queue.first == &claim.node;
            const bytes = asked orelse self.share(claim.stream);
            if (first and self.fits(bytes)) {
                self.reserved += bytes;
                self.peak = @max(self.peak, self.reserved);
                if (claim.stream) {
                    claim.bytes = bytes;
                    self.streams.bytes += bytes;
                    self.streams.count += 1;
                }
                return bytes;
            }
            const unread = self.parked > 0 and self.parked == self.reserved;
            const deadline: ?u64 = if (wait_ms) |ms|
                began +| ms
            else if (first and unread)
                @max(began, self.moved_ms) + self.patience_ms
            else
                null;
            const now = monoMs();
            const head: *const Claim = @fieldParentPtr("node", self.queue.first.?);
            if (deadline) |at| if (now >= at and head.asked) {
                if (!unread) return error.WaitTimeout;
                held.* = self.streams;
                return error.StreamsHoldMemory;
            };
            waitSlice(&self.cond, &self.lock, if (deadline) |at| std.math.clamp(at -| now, 1, slice_ms) else slice_ms);
        }
    }

    /// What a query gets that names no budget: all that streams leave, and a stream half of that.
    fn share(self: *const Budget, stream: bool) usize {
        const left = self.ceiling - self.streams.bytes;
        return @max(if (stream) left / 2 else left, @min(least, self.ceiling));
    }

    /// Whether `bytes` more fit, after asking the reclaimer for any shortfall. Called with the lock held.
    fn fits(self: *Budget, bytes: usize) bool {
        const free = self.ceiling - self.reserved;
        if (bytes <= free) return true;
        const r = self.reclaimer orelse return false;
        const released = @min(r.reclaimFn(r.ctx, bytes - free), self.reserved);
        self.reserved -= released;
        return bytes <= self.ceiling - self.reserved;
    }

    /// Out of the line, if it's in it: the next one may now be first, or may fit in what this one didn't take. Called
    /// with the lock held.
    fn step(self: *Budget, claim: *Claim) void {
        if (claim.in_line) self.queue.remove(&claim.node);
        claim.in_line = false;
        _ = c.pthread_cond_broadcast(&self.cond);
    }

    /// Gives back what a query other than a stream has reserved.
    pub fn release(self: *Budget, bytes: usize) void {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        self.reserved -= bytes;
        _ = c.pthread_cond_broadcast(&self.cond);
    }

    /// The end of a stream: it gives back what it holds, and its place if it never had its turn. Idempotent.
    pub fn leave(self: *Budget, claim: *Claim) void {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        if (claim.bytes > 0) {
            self.reserved -= claim.bytes;
            self.streams.bytes -= claim.bytes;
            self.streams.count -= 1;
            claim.bytes = 0;
        }
        self.step(claim);
    }

    /// A stream begins to wait for its reader, or goes on.
    pub fn park(self: *Budget, claim: *const Claim, waits: bool) void {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        if (waits) self.parked += claim.bytes else self.parked -= claim.bytes;
        self.moved_ms = monoMs();
    }

    /// Wakes a stream that waits for its turn with `error.Closed`.
    pub fn cancel(self: *Budget, claim: *Claim) void {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        claim.cancelled = true;
        _ = c.pthread_cond_broadcast(&self.cond);
    }

    /// Refuse new reservations and wake every waiter with `error.Closed`. Running queries keep theirs.
    pub fn close(self: *Budget) void {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        self.closed = true;
        _ = c.pthread_cond_broadcast(&self.cond);
    }

    /// Wait until no waiter is left in the queue (after `close`, they all leave with `error.Closed`).
    pub fn drainWaiters(self: *Budget) void {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        while (self.queue.first != null) waitSlice(&self.cond, &self.lock, slice_ms);
    }
};

/// The longest one condition wait lasts. Waits take an absolute CLOCK_REALTIME time, which a clock step can move;
/// bounding each wait and re-reading the monotonic clock after it keeps a deadline honest whatever the wall clock does.
const slice_ms: u64 = 100;

fn waitSlice(cond: *c.pthread_cond_t, lock: *c.pthread_mutex_t, ms: u64) void {
    var now: c.timespec = undefined;
    _ = c.clock_gettime(.REALTIME, &now);
    const ns = @as(u64, @intCast(now.nsec)) + ms * std.time.ns_per_ms;
    const abs: c.timespec = .{
        .sec = now.sec + @as(@TypeOf(now.sec), @intCast(ns / std.time.ns_per_s)),
        .nsec = @intCast(ns % std.time.ns_per_s),
    };
    _ = c.pthread_cond_timedwait(cond, lock, &abs);
}

fn monoMs() u64 {
    var ts: c.timespec = undefined;
    _ = c.clock_gettime(.MONOTONIC, &ts);
    return @as(u64, @intCast(ts.sec)) * std.time.ms_per_s + @as(u64, @intCast(ts.nsec)) / std.time.ns_per_ms;
}

const testing = std.testing;

/// `acquire` for a query that isn't a stream.
fn take(b: *Budget, asked: ?usize, wait_ms: ?u64) Error!usize {
    var claim: Claim = .{};
    var held: Held = .{};
    b.enqueue(&claim);
    return b.acquire(&claim, asked, wait_ms, &held);
}

test "a reservation over the ceiling is refused at once" {
    var b: Budget = .init(100);
    try testing.expectError(error.OverCeiling, take(&b, 101, null));
    _ = try take(&b, 100, 0);
    b.release(100);
    try testing.expectEqual(@as(usize, 0), b.reserved);
}

test "a waiter times out when nothing is released, and the queue it leaves lets the next one in" {
    var b: Budget = .init(100);
    _ = try take(&b, 80, null);
    try testing.expectError(error.WaitTimeout, take(&b, 50, 30));
    _ = try take(&b, 20, 0);
    b.release(20);
    b.release(80);
    try testing.expect(b.queue.first == null);
    try testing.expectEqual(@as(usize, 100), b.peak);
}

const Order = struct {
    budget: *Budget,
    bytes: usize,
    hold_ms: u64,
    log: *std.atomic.Value(u32),
    slot: *u32,
    err: ?Error = null,

    fn run(o: *Order) void {
        _ = take(o.budget, o.bytes, null) catch |e| {
            o.err = e;
            return;
        };
        o.slot.* = o.log.fetchAdd(1, .monotonic);
        sleepMs(o.hold_ms);
        o.budget.release(o.bytes);
    }
};

fn sleepMs(ms: u64) void {
    const ts: c.timespec = .{
        .sec = @intCast(ms / std.time.ms_per_s),
        .nsec = @intCast((ms % std.time.ms_per_s) * std.time.ns_per_ms),
    };
    _ = c.nanosleep(&ts, null);
}

test "reservations are granted in arrival order, and never exceed the ceiling" {
    var b: Budget = .init(100);
    // Hold the whole ceiling so every later thread queues, in a known order.
    _ = try take(&b, 100, null);
    var grants = std.atomic.Value(u32).init(0);
    // Any pair exceeds the ceiling, so a later acquire cannot return before the preceding caller records its grant.
    const sizes = [_]usize{ 60, 55, 70, 80, 100, 65 };
    for (sizes) |n| try testing.expect(n > b.ceiling / 2);
    var slots: [sizes.len]u32 = @splat(0);
    var orders: [sizes.len]Order = undefined;
    var threads: [sizes.len]std.Thread = undefined;
    for (sizes, 0..) |n, i| {
        orders[i] = .{ .budget = &b, .bytes = n, .hold_ms = 5, .log = &grants, .slot = &slots[i] };
        threads[i] = try std.Thread.spawn(.{}, Order.run, .{&orders[i]});
        // Arrival order: wait until this thread is queued before starting the next.
        while (true) {
            _ = c.pthread_mutex_lock(&b.lock);
            var len: usize = 0;
            var it = b.queue.first;
            while (it) |node| : (it = node.next) len += 1;
            _ = c.pthread_mutex_unlock(&b.lock);
            if (len == i + 1) break;
            sleepMs(1);
        }
    }
    b.release(100);
    for (threads) |t| t.join();
    for (orders) |o| try testing.expect(o.err == null);
    // Granted in the order they arrived, whatever their sizes.
    for (slots, 0..) |s, i| try testing.expectEqual(@as(u32, @intCast(i)), s);
    try testing.expect(b.peak <= b.ceiling);
    try testing.expectEqual(@as(usize, 0), b.reserved);
}

test "close wakes every waiter with Closed and refuses new reservations" {
    var b: Budget = .init(100);
    _ = try take(&b, 100, null);
    var grants = std.atomic.Value(u32).init(0);
    var slots: [3]u32 = @splat(0);
    var orders: [3]Order = undefined;
    var threads: [3]std.Thread = undefined;
    for (&orders, &threads, 0..) |*o, *t, i| {
        o.* = .{ .budget = &b, .bytes = 10, .hold_ms = 0, .log = &grants, .slot = &slots[i] };
        t.* = try std.Thread.spawn(.{}, Order.run, .{o});
    }
    while (true) {
        _ = c.pthread_mutex_lock(&b.lock);
        const all = b.queue.first != null and b.queue.first.?.next != null and b.queue.first.?.next.?.next != null;
        _ = c.pthread_mutex_unlock(&b.lock);
        if (all) break;
        sleepMs(1);
    }
    b.close();
    b.drainWaiters();
    for (threads) |t| t.join();
    for (orders) |o| try testing.expectEqual(@as(?Error, error.Closed), o.err);
    try testing.expectError(error.Closed, take(&b, 1, null));
    b.release(100);
}

test "the head waiter reclaims evictable bytes before it blocks" {
    const Cache = struct {
        held: usize,
        fn reclaim(ctx: *anyopaque, need: usize) usize {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const n = @min(need, self.held);
            self.held -= n;
            return n;
        }
    };
    var cache: Cache = .{ .held = 40 };
    var b: Budget = .init(100);
    b.reserved = 40; // the cache's evictable bytes, charged inside the ceiling
    b.reclaimer = .{ .ctx = &cache, .reclaimFn = Cache.reclaim };
    _ = try take(&b, 90, 0);
    try testing.expectEqual(@as(usize, 10), cache.held);
    try testing.expectEqual(@as(usize, 100), b.reserved);
}

/// A stream on a thread of its own, as its producer asks.
const Streaming = struct {
    budget: *Budget,
    claim: Claim = .{ .stream = true },
    asked: ?usize = null,
    wait_ms: ?u64 = null,
    held: Held = .{},
    got: Error!usize = 0,

    fn run(s: *Streaming) void {
        s.got = s.budget.acquire(&s.claim, s.asked, s.wait_ms, &s.held);
    }
};

test "streams get half of what is left in the order they were opened, and a query all that they leave" {
    const mb = 1 << 20;
    var b: Budget = .init(512 * mb);
    var streams: [7]Streaming = @splat(.{ .budget = &b, .wait_ms = 0 });
    for (&streams) |*s| b.enqueue(&s.claim);
    // The last one asks first. It waits for those before it to ask, and doesn't take that for its time to wait.
    const last = try std.Thread.spawn(.{}, Streaming.run, .{&streams[6]});
    while (true) {
        _ = c.pthread_mutex_lock(&b.lock);
        const asked = streams[6].claim.asked;
        _ = c.pthread_mutex_unlock(&b.lock);
        if (asked) break;
        sleepMs(1);
    }
    for (streams[0..6]) |*s| s.run();
    last.join();
    for (streams[0..6], [_]usize{ 256, 128, 64, 32, 16, 16 }) |s, want| try testing.expectEqual(want * mb, try s.got);
    try testing.expectError(error.WaitTimeout, streams[6].got);
    try testing.expectEqual(b.ceiling, b.reserved);

    for (streams[1..]) |*s| b.leave(&s.claim);
    try testing.expectEqual(256 * mb, try take(&b, null, 0));
    b.release(256 * mb);
    b.leave(&streams[0].claim);
    try testing.expectEqual(b.ceiling, try take(&b, null, 0));
    b.release(b.ceiling);
    // Whoever names a budget gets that. One stream alone has the least it needs, if there is so much.
    var named: Streaming = .{ .budget = &b, .asked = 500 * mb };
    b.enqueue(&named.claim);
    named.run();
    try testing.expectEqual(500 * mb, try named.got);
    b.leave(&named.claim);
    b.leave(&named.claim);
    try testing.expectEqual(0, b.reserved);
    for ([_]usize{ 40, 20, 10 }, [_]usize{ 20, 16, 10 }) |ceiling, want| {
        var small: Budget = .init(ceiling * mb);
        var alone: Streaming = .{ .budget = &small };
        small.enqueue(&alone.claim);
        alone.run();
        try testing.expectEqual(want * mb, try alone.got);
    }
}

test "a query waits for a stream as long as somebody reads it, and not forever" {
    var b: Budget = .init(100);
    b.patience_ms = 60;
    var stream: Streaming = .{ .budget = &b, .asked = 80 };
    b.enqueue(&stream.claim);
    stream.run();
    // It works on its next batch: that's an ordinary wait.
    try testing.expectError(error.WaitTimeout, take(&b, 50, 0));
    b.park(&stream.claim, true);
    var other: Streaming = .{ .budget = &b, .asked = 50, .wait_ms = 0 };
    b.enqueue(&other.claim);
    other.run();
    try testing.expectError(error.StreamsHoldMemory, other.got);
    try testing.expectEqual(Held{ .bytes = 80, .count = 1 }, other.held);

    // Each batch that is read starts its patience anew. Unpark the stream while waiting past `patience_ms`, so
    // an arbitrary scheduling delay cannot expire the waiter mid-sleep; then park again to renew `moved_ms` and
    // wake `other` twice via a counting reclaimer so at least one full post-park deadline check runs (without
    // renewal, `began + patience_ms` has already passed and `other` leaves with `StreamsHoldMemory`).
    const Probe = struct {
        checks: std.atomic.Value(usize) = .init(0),
        fn reclaim(ctx: *anyopaque, _: usize) usize {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            _ = self.checks.fetchAdd(1, .release);
            return 0;
        }
    };
    var probe: Probe = .{};
    b.reclaimer = .{ .ctx = &probe, .reclaimFn = Probe.reclaim };
    b.patience_ms = 500;
    b.park(&stream.claim, false);
    other = .{ .budget = &b, .asked = 50 };
    b.enqueue(&other.claim);
    const waiting = try std.Thread.spawn(.{}, Streaming.run, .{&other});
    while (probe.checks.load(.acquire) == 0) std.Thread.yield() catch {};
    const entered = monoMs();
    while (monoMs() - entered < b.patience_ms + 20) sleepMs(10);
    b.park(&stream.claim, true);
    const after_park = probe.checks.load(.acquire);
    while (true) {
        _ = c.pthread_mutex_lock(&b.lock);
        const done = !other.claim.in_line or probe.checks.load(.acquire) >= after_park + 2;
        if (!done) _ = c.pthread_cond_broadcast(&b.cond);
        _ = c.pthread_mutex_unlock(&b.lock);
        if (done) break;
        std.Thread.yield() catch {};
    }
    b.park(&stream.claim, false);
    b.leave(&stream.claim);
    waiting.join();
    try testing.expectEqual(50, try other.got);
    b.reclaimer = null;

    b.patience_ms = 60;
    b.park(&other.claim, true);
    const began = monoMs();
    try testing.expectError(error.StreamsHoldMemory, take(&b, 60, null));
    try testing.expect(monoMs() - began >= 60);
}

test "a stream that is released while it waits for memory leaves the line, and those behind it move up" {
    var b: Budget = .init(100);
    _ = try take(&b, 60, null);
    var large: Streaming = .{ .budget = &b, .asked = 90 };
    var small: Streaming = .{ .budget = &b, .asked = 40 };
    b.enqueue(&large.claim);
    b.enqueue(&small.claim);
    const first = try std.Thread.spawn(.{}, Streaming.run, .{&large});
    const second = try std.Thread.spawn(.{}, Streaming.run, .{&small});
    b.cancel(&large.claim);
    first.join();
    second.join();
    try testing.expectError(error.Closed, large.got);
    try testing.expectEqual(40, try small.got);
}
