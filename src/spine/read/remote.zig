//! Row groups from any store: fetched ahead under one window, paused and taken up again. What a store is, object.zig
//! says.
//!
//! Requests go out in the order of the pieces, which is the file's unless the best row groups go first, and come back in
//! any order. Pumps send them ahead of the workers. A worker whose row group is next in line sends its requests itself,
//! so it never depends on a pump having started.
//!
//! A piece is one row group on its way through the reader:
//!
//!     waiting ──admit──> coming ──arrive──> here ──lend──> lent
//!        ^                  │                │ ^             │
//!        │                  │                │ └──takeBack───┘   rows are left
//!        └──────────────── drop ─────────────┴───────────────┴─> gone
//!
//! `admit` pays for its bytes out of the window and `drop` returns them. A dropped piece is `gone`, or `waiting` if it
//! is to be asked for again. While requests are still writing into it, it is `leaving` until the last one has ended.
//! One that can't be had is `failed`, which concerns only the worker that wants it.
const std = @import("std");
const C = @import("../contract.zig");
const io = @import("../../core/blocking.zig").io;
const store = @import("object.zig");
const snapshot = @import("snapshot.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const Segment = @import("cuts.zig").Segment;
const best = @import("best.zig");
const parquet = @import("parquet.zig");
const RowGroup = parquet.RowGroup;
const Strip = @import("strip.zig").Strip;
const tiles = @import("tiles.zig");
const coalescer = @import("../../io/coalescer.zig");
const schema = @import("../../core/schema.zig");
const Arena = std.heap.ArenaAllocator;
const A = std.mem.Allocator;

const Piece = struct {
    object: store.Object,
    file: u32,
    group: RowGroup,
    state: enum { waiting, coming, here, lent, leaving, gone, failed } = .waiting,
    /// The group's spans, one after another.
    bytes: []u8 = &.{},
    /// Instead of `bytes`, for a row group too large to hold.
    strip: ?*Strip = null,
    /// What it holds of the window.
    paid: usize = 0,
    /// About how much its tile takes while it is lent.
    tile: usize = 0,
    /// Bytes asked for so far, and requests that haven't ended.
    asked: usize = 0,
    active: usize = 0,
    /// Of several requests that fail, the one with the lowest offset is reported, whichever ends first.
    err: ?anyerror = null,
    err_at: usize = std.math.maxInt(usize),
};
const Request = struct { piece: *Piece, from: usize, len: usize };
const Worker = struct {
    scratch: Scratch,
    tiles: tiles.Tiles,
    /// The piece it is in, the row its next tile begins with, and the rows in the tile it has.
    n: ?usize = null,
    from: usize = 0,
    len: usize = 0,
    lent: bool = false,
    /// See `C.Reader.need`.
    need: usize = 0,

    fn release(w: *Worker) void {
        w.scratch.release();
        w.tiles.release();
    }
};
const Remote = struct {
    arena: Arena,
    workers: []Worker = &.{},
    pieces: []Piece = &.{},
    plan: C.ReadPlan,
    cuts: []const C.Cut,
    /// If it goes best first.
    visits: ?best.Visits = null,
    /// The memory that was free when it opened.
    free: usize,
    lock: std.Io.Mutex = .init,
    change: std.Io.Condition = .init,
    /// After a pause the driver runs one worker at a time and no pump: nothing is fetched ahead, and what was may be
    /// dropped to make room.
    mode: enum { parallel, paused, alone, closed } = .parallel,
    /// The first piece that may still have something to ask for.
    front: usize = 0,
    /// Nothing from here on is asked for ahead of time. No limit once a worker has come this far.
    ahead: usize = std.math.maxInt(usize),
    /// Requests under way, pieces that hold part of the window, and how much of it they hold.
    requests: usize = 0,
    held: usize = 0,
    paid: usize = 0,
    /// About how much memory all tiles take that are lent.
    tiles: usize = 0,

    fn get(ctx: *anyopaque) *Remote {
        return @ptrCast(@alignCast(ctx));
    }
    fn memory(r: *Remote) A {
        return r.arena.child_allocator;
    }
    fn deinit(ctx: *anyopaque) void {
        const r = get(ctx);
        const a = r.memory();
        for (r.pieces) |p| {
            a.free(p.bytes);
            if (p.strip) |s| s.deinit();
        }
        for (r.workers) |*w| {
            w.scratch.deinit();
            w.tiles.deinit();
        }
        r.arena.deinit();
        a.destroy(r);
    }
    fn close(ctx: *anyopaque) void {
        const r = get(ctx);
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        r.mode = .closed;
        r.change.broadcast(io);
    }
    fn pause(ctx: *anyopaque, on: bool) void {
        const r = get(ctx);
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        if (r.mode != .closed) if (on) {
            r.mode = .paused;
        } else r.goOnAlone();
        r.change.broadcast(io);
    }
    /// Everybody has stopped, and from now on one worker at a time asks. Versions, failures and what has been fetched
    /// stay. Only a request that ran out of memory says nothing about the data.
    fn goOnAlone(r: *Remote) void {
        r.mode = .alone;
        // From here on nothing is kept that isn't in use.
        for (r.workers) |*w| {
            w.scratch.most = 0;
            w.tiles.group.most = 0;
        }
        for (r.pieces) |*p| if (p.state == .failed and p.err.? == error.OutOfMemory) r.drop(p, .waiting);
    }
    fn running(r: *const Remote) bool {
        return r.mode == .parallel or r.mode == .alone;
    }

    // The transitions of a piece. All run under the lock.

    /// Pay for a piece and make room for its bytes. False if the window has none now. A piece without bytes, or one too
    /// large to hold, is `here` at once, and one that memory has no room for is `failed`.
    fn admit(r: *Remote, p: *Piece, wanted: bool) bool {
        const n = p.group.size();
        const window = r.plan.window;
        if (r.tooLarge(p.group)) {
            // It takes the whole window, and only when a worker wants it. Until then nothing passes it.
            if (!wanted or r.held > 0) return false;
            const s = Strip.init(r.memory(), .{ .object = p.object }, p.group, r.plan, r.room()) catch |err| {
                r.fail(p, err);
                return true;
            };
            r.pay(p, window.bytes);
            p.strip = s;
            p.state = .here;
        } else if (n == 0) {
            p.state = .here;
        } else {
            if (r.held >= window.segments or n > window.bytes - r.paid) return false;
            p.bytes = r.memory().alloc(u8, n) catch |err| {
                r.fail(p, err);
                return true;
            };
            r.pay(p, n);
            p.state = .coming;
        }
        r.change.broadcast(io);
        return true;
    }
    /// What the window holds and the tiles that are lent may take together. The rest is for the steps that use them: a
    /// reader that finds no room can try with less, but a step can't.
    fn cap(r: *const Remote) usize {
        return r.free - r.free / 4;
    }
    /// Whether to read it in strips from the start: if it is over the window, or would by itself take more than `cap`.
    fn tooLarge(r: *const Remote, g: RowGroup) bool {
        const n = g.size();
        return n > r.plan.window.bytes or n +| r.decoded(g) > r.cap();
    }
    /// Copying a row group whole decodes nothing.
    fn decoded(r: *const Remote, g: RowGroup) usize {
        return if (r.plan.mode == .raw) 0 else g.held(r.plan, tiles.grid);
    }
    /// For a strip and its decoded values.
    fn room(r: *const Remote) usize {
        return @min(r.plan.window.bytes, r.free / 2);
    }
    fn pay(r: *Remote, p: *Piece, n: usize) void {
        p.paid = n;
        r.paid += n;
        r.held += 1;
    }
    fn fail(r: *Remote, p: *Piece, err: anyerror) void {
        r.drop(p, .waiting);
        p.err = err;
        p.state = .failed;
    }
    /// One of its requests has ended.
    fn arrive(r: *Remote, q: Request, result: anyerror!void) void {
        const p = q.piece;
        r.requests -= 1;
        p.active -= 1;
        result catch |err| if (q.from < p.err_at) {
            p.err = err;
            p.err_at = q.from;
        };
        if (p.active == 0) {
            if (p.state == .leaving) {
                r.drop(p, .gone);
            } else if (p.err) |err| {
                r.fail(p, err);
            } else if (p.asked == p.bytes.len) p.state = .here;
        }
        r.change.broadcast(io);
    }
    /// Let go of all a piece holds. `waiting`: as if it had never been asked for.
    fn drop(r: *Remote, p: *Piece, then: enum { waiting, gone }) void {
        r.change.broadcast(io);
        if (p.active > 0) {
            std.debug.assert(then == .gone); // whoever asks again is alone, with no request under way
            p.state = .leaving;
            return;
        }
        if (p.strip) |s| s.deinit();
        r.memory().free(p.bytes);
        if (p.paid > 0) r.held -= 1;
        r.paid -= p.paid;
        p.* = .{ .object = p.object, .file = p.file, .group = p.group };
        if (then == .gone) p.state = .gone;
        if (then == .waiting) r.front = @min(r.front, p - r.pieces.ptr);
    }
    /// The worker is through with its tile. A piece that has rows left stays.
    fn takeBack(r: *Remote, w: *Worker) void {
        if (!w.lent) return;
        w.lent = false;
        w.from += w.len;
        const p = &r.pieces[w.n.?];
        r.giveBack(p);
        if (w.from < p.group.segment.rows) p.state = .here else r.leave(w, p);
    }

    /// The worker wants no more of a piece.
    fn leave(r: *Remote, w: *Worker, p: *Piece) void {
        w.tiles.close();
        r.drop(p, .gone);
    }
    fn giveBack(r: *Remote, p: *Piece) void {
        r.tiles -= p.tile;
        p.tile = 0;
        r.change.broadcast(io); // somebody may have waited for the room
    }

    // What the transitions are used for.

    /// Make room for the only worker, at the price of asking again later. False if nothing was held for later.
    fn dropOthers(r: *Remote, mine: *const Piece) bool {
        const before = r.held;
        for (r.pieces) |*p| if (p != mine and (p.state == .here or p.state == .coming)) r.drop(p, .waiting);
        return r.held < before;
    }
    /// The next request to send, or null if there is none now. A worker that waits for piece `mine` asks for no other.
    fn claim(r: *Remote, mine: ?usize) ?Request {
        const window = r.plan.window;
        const parallel = if (r.mode == .alone) 1 else @max(1, window.jobs);
        if (r.requests >= parallel) return null;
        while (r.front < r.pieces.len) : (r.front += 1) {
            const p = &r.pieces[r.front];
            if (p.state != .waiting and p.state != .coming) continue;
            if (p.state == .coming and (p.err != null or p.asked == p.bytes.len)) continue;
            if (mine) |n| {
                if (r.front != n) return null;
            } else if (r.front >= r.ahead) return null;
            if (p.state == .waiting) {
                if (!r.admit(p, mine != null)) return null;
                if (p.state != .coming) continue;
            }
            // A large row group, or the only one held at a time, uses more than one request at once.
            const n = p.bytes.len;
            const divided = parallel > 1 and (window.segments == 1 or n > window.bytes / 2);
            const most = if (divided) (n - 1) / parallel + 1 else n;
            const q: Request = .{ .piece = p, .from = p.asked, .len = @min(most, place(p.group, p.asked).len) };
            p.asked += q.len;
            p.active += 1;
            r.requests += 1;
            r.change.broadcast(io);
            return q;
        }
        return null;
    }
    /// Send a request and wait for it, without the lock.
    fn send(r: *Remote, q: Request) void {
        r.lock.unlock(io);
        const result = r.fetch(q);
        r.lock.lockUncancelable(io);
        r.arrive(q, result);
    }
    fn fetch(r: *Remote, q: Request) !void {
        var scratch = Arena.init(r.memory());
        defer scratch.deinit();
        const at = place(q.piece.group, q.from);
        _ = try q.piece.object.fetch(scratch.allocator(), at.start, q.piece.bytes[q.from..][0..q.len]);
    }
    /// Decode the next tile of a piece that is `here`, without the lock. Null if there wasn't room, but now is more.
    ///
    /// Tiles that each fit alone can be too many together. Then a worker waits until one comes back. The first always
    /// goes out, and who waits here has none that others could be waiting for.
    fn lend(r: *Remote, w: *Worker, p: *Piece) !?C.Offer {
        const tile = if (p.strip == null) r.decoded(p.group) else r.room();
        if (r.tiles > 0 and r.paid +| r.tiles +| tile > r.cap()) {
            r.change.waitUncancelable(io, &r.lock);
            return null;
        }
        p.tile = tile;
        r.tiles += tile;
        p.state = .lent;
        r.lock.unlock(io);
        const offer = decode(p, w, r.plan, r.cuts);
        r.lock.lockUncancelable(io);
        if (offer) |o| {
            w.lent = true;
            w.len = if (o == .tile) o.tile.len else p.group.segment.rows - w.from;
            return o;
        } else |err| {
            r.giveBack(p);
            p.state = .here; // nothing was handed out, so it can be decoded again
            if (err != error.OutOfMemory or r.mode != .alone) return err;
            w.release();
            if (r.dropOthers(p)) return null;
            if (p.strip) |s| {
                if (s.shrink(w.from)) return null;
                w.need = s.need(w.from);
                return err;
            }
            if (p.bytes.len == 0) return err;
            try r.divide(p);
            return null;
        }
    }
    /// A row group that fits the window can be too large for memory, by itself or with its decoded values beside it.
    /// Then it is read in strips.
    fn divide(r: *Remote, p: *Piece) !void {
        const all = p.group.size() +| p.group.decoded(r.plan);
        const s = try Strip.init(r.memory(), .{ .object = p.object }, p.group, r.plan, @min(all / 2, r.room()));
        r.drop(p, .waiting);
        r.pay(p, r.plan.window.bytes);
        p.strip = s;
        p.state = .here;
    }

    // What the driver calls.

    fn segment(ctx: *anyopaque, id: usize, n: usize, row: u64) !bool {
        const r = get(ctx);
        const w = &r.workers[id];
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        if (r.mode == .paused) {
            w.release();
            r.takeBack(w);
            w.n = null;
            return true;
        }
        if (w.lent) return error.UnreleasedTile;
        w.n = null;
        w.tiles.close();
        if (n >= r.pieces.len or r.mode == .closed) {
            w.release();
            return false;
        }
        if (row > r.pieces[n].group.segment.rows) return error.BadCursor;
        w.n = n;
        w.from = @intCast(row);
        if (r.mode == .alone) r.front = n;
        if (n >= r.ahead) {
            r.ahead = std.math.maxInt(usize);
            r.change.broadcast(io);
        }
        return true;
    }
    fn next(ctx: *anyopaque, id: usize, fb: C.Feedback) !?C.Offer {
        const r = get(ctx);
        const w = &r.workers[id];
        w.scratch.clear();
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        const n = w.n orelse return null;
        const p = &r.pieces[n];
        r.takeBack(w);
        if (!fb.stop) w.need = 0;
        if (fb.stop or w.from == p.group.segment.rows) r.leave(w, p);
        while (r.running()) switch (p.state) {
            .gone, .leaving => break,
            .here => if (try r.lend(w, p)) |offer| return offer,
            .failed => {
                const err = p.err.?;
                if (err != error.OutOfMemory or r.mode != .alone) return err;
                if (r.dropOthers(p)) r.drop(p, .waiting) else try r.divide(p);
            },
            .waiting, .coming => {
                if (r.claim(n)) |q| {
                    r.send(q);
                    continue;
                }
                if (p.state != .waiting and p.state != .coming) continue;
                if (r.mode == .alone) {
                    if (r.dropOthers(p)) continue;
                    return error.OutOfMemory; // nobody is left to wait for
                }
                r.change.waitUncancelable(io, &r.lock);
            },
            .lent => return error.UnreleasedTile,
        };
        w.n = null;
        return null;
    }
    fn rest(ctx: *anyopaque, n: usize) C.Rest {
        return get(ctx).visits.?.rest(n);
    }
    fn need(ctx: *anyopaque, id: usize) usize {
        return get(ctx).workers[id].need;
    }
    fn pump(ctx: *anyopaque) void {
        const r = get(ctx);
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        while (r.mode == .parallel) {
            if (r.claim(null)) |q| {
                r.send(q);
            } else if (r.front == r.pieces.len) {
                return;
            } else r.change.waitUncancelable(io, &r.lock);
        }
    }
    const vtable: C.Reader.VTable = .{
        .segment = segment,
        .nextTile = next,
        .pump = pump,
        .pause = pause,
        .close = close,
        .deinit = deinit,
        .need = need,
    };
    const best_first: C.Reader.VTable = blk: {
        var v = vtable;
        v.rest = rest;
        break :blk v;
    };
};

fn decode(p: *Piece, w: *Worker, plan: C.ReadPlan, cuts: []const C.Cut) !C.Offer {
    if (p.strip) |s| return s.offer(w.scratch.allocator(), plan, w.from, cuts);
    if (plan.mode == .raw) if (try p.group.whole(w.scratch.allocator(), p.bytes, w.from, cuts)) |frame| return frame;
    return w.tiles.offer(&w.scratch, p.group, .{ .spans = p.group.spans, .bytes = p.bytes }, plan, w.from, cuts);
}

/// Where in the file byte `at` of a piece comes from, and how much follows it there.
fn place(g: RowGroup, at: usize) parquet.Span {
    var left = at;
    for (g.spans) |span| {
        if (left < span.len) return .{ .start = span.start + left, .len = span.len - left };
        left -= span.len;
    }
    unreachable;
}

/// Decide which chunks are fetched together. Touching ones always are. While there are more requests than go out at
/// once, the smallest gaps are read too: none longer than a connection moves in the time a request takes, and no more
/// in all than the bytes that are wanted.
fn join(r: *Remote) !void {
    var scratch = Arena.init(r.memory());
    defer scratch.deinit();
    const a = scratch.allocator();
    const window = r.plan.window;
    var chunks: std.ArrayList(coalescer.Piece) = .empty;
    var wanted: u64 = 0;
    for (r.pieces, 0..) |p, i| {
        if (p.state != .waiting or r.tooLarge(p.group)) continue; // strips ask for each column by itself
        wanted +|= p.group.size();
        for (p.group.spans) |span| try chunks.append(a, .{
            .object = p.file,
            .group = std.math.cast(u32, i) orelse return error.BadMetadata,
            .start = span.start,
            .end = span.start + span.len,
            .gap_cap = coalescer.s3_gap_default,
        });
    }
    const Joined = coalescer.PlannedSpan;
    const spans = try coalescer.coalesceDispatch(a, chunks.items, window.jobs, wanted *| 2, window.bytes);
    const sorted = try a.dupe(Joined, spans);
    std.mem.sort(Joined, sorted, {}, struct {
        fn before(_: void, x: Joined, y: Joined) bool {
            return if (x.group != y.group) x.group < y.group else x.start < y.start;
        }
    }.before);
    const all = try r.arena.allocator().alloc(parquet.Span, sorted.len);
    for (all, sorted) |*span, x| span.* = .{ .start = @intCast(x.start), .len = @intCast(x.len()) };
    var from: usize = 0;
    for (sorted, 1..) |x, to| {
        if (to < sorted.len and sorted[to].group == x.group) continue;
        r.pieces[x.group].group.spans = all[from..to];
        from = to;
    }
}

pub fn open(
    ctx: ?*anyopaque,
    lease: C.Lease,
    src: C.Source,
    plan: C.ReadPlan,
    workers: usize,
    cuts: []const C.Cut,
) !C.Reader {
    const t = try store.Transport.of(ctx);
    if (plan.window.segments == 0) return error.WindowTooSmall;
    const r = try lease.allocator.create(Remote);
    r.* = .{ .arena = .init(lease.allocator), .plan = plan, .cuts = cuts, .free = lease.bytes };
    if (r.plan.window.bytes == 0) r.plan.window.bytes = lease.bytes;
    errdefer Remote.deinit(r);
    const a = r.arena.allocator();
    const paths = if (src.paths.len == 0) &[_][]const u8{src.name} else src.paths;
    var pieces: std.ArrayList(Piece) = .empty;
    for (paths, 0..) |path, i| {
        const pinned = snapshot.version(src, i);
        const kept = if (pinned != null) snapshot.file(src, i) else null;
        // With the footer at hand no request is due: each range asks for the footer's own version.
        const obj, const meta = if (kept) |f|
            .{ try store.Object.reopen(t, path, pinned.?, f.len, f.whole), f.meta.? }
        else blk: {
            const meta = try a.create(schema.FileMetaData);
            break :blk .{ try store.Object.open(t, a, path, meta, pinned, 0), meta };
        };
        for (meta.row_groups.items) |*rg| {
            const group = try RowGroup.init(a, meta, pieces.items.len, rg, obj.len, plan);
            const none = group.segment.rows == 0 or group.segment.judge(cuts) == .none;
            try pieces.append(a, .{
                .object = obj,
                .file = std.math.cast(u32, i) orelse return error.TooManyFiles,
                .group = group,
                .state = if (none) .gone else .waiting,
            });
        }
    }
    r.pieces = pieces.items;
    if (plan.best_first) |by| {
        const segments = try a.alloc(Segment, r.pieces.len);
        for (segments, r.pieces) |*s, p| s.* = p.group.segment;
        if (try best.visits(a, by, src.schema, segments, cuts)) |visits| {
            r.pieces = try a.alloc(Piece, segments.len);
            for (r.pieces, visits.order) |*p, n| p.* = pieces.items[n];
            r.visits = visits;
        }
    }
    try join(r);
    r.workers = try a.alloc(Worker, workers);
    for (r.workers) |*w| w.* = .{
        .scratch = .of(lease.allocator, lease.bytes, workers),
        .tiles = .init(lease, tiles.grid, workers),
    };
    const visits = r.visits orelse return .{ .ctx = r, .vtable = &Remote.vtable };
    r.ahead = visits.promising orelse r.ahead;
    return .{ .ctx = r, .vtable = &Remote.best_first, .promising = visits.promising };
}
