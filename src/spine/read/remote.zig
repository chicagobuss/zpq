//! Row groups from any store, fetched ahead under one window. What a store is, object.zig says.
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
const learn = @import("learn.zig");
const best = @import("best.zig");
const parquet = @import("parquet.zig");
const RowGroup = parquet.RowGroup;
const Feeds = @import("feed.zig").Feeds;
const tiles = @import("tiles.zig");
const coalescer = @import("../../io/coalescer.zig");
const footers = @import("footer.zig");
const bloom = @import("bloom.zig");
const counts = @import("counts.zig");
const segments = @import("cuts.zig");
const Arena = std.heap.ArenaAllocator;
const A = std.mem.Allocator;

const File = struct {
    object: store.Object,
    footer: footers.Footer,
    /// Where in the object that begins.
    footer_at: usize,
};
const Piece = struct {
    file: *const File,
    /// The file's place among all, the row group's in it, and the segment that is.
    path: u32,
    at: usize,
    n: usize,
    rows: usize,
    /// See `RowGroup.spans`. `size` is that of the bytes the plan wants, without what is read along between them.
    spans: []const parquet.Span,
    size: usize,
    /// Whether it goes out as it is stored. That is settled by the row group and the plan's cuts alone. If the window had
    /// a say in it, a file written with less memory would be another one.
    raw: bool,
    /// What the footer says of its rows: whether the cuts leave none, or all of them pass the WHERE.
    footer_says: segments.Verdict,
    /// It leaves some, and a Bloom filter none. Then `footer_says` is `none` too.
    by_bloom: bool,
    /// About how much its tile takes while it is lent.
    decoded: usize,
    state: enum { waiting, coming, here, lent, leaving, gone, failed } = .waiting,
    /// Its spans, one after another.
    bytes: []u8 = &.{},
    /// Instead of `bytes`, for a row group too large to hold.
    feeds: ?*Feeds = null,
    /// What it holds of the window.
    paid: usize = 0,
    /// `decoded` while it is lent.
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
    /// What the footer says of the piece, parsed for as long as the worker is in it.
    group_arena: Arena,
    group: ?RowGroup = null,

    fn release(w: *Worker) void {
        w.scratch.release();
        w.tiles.release();
        w.group = null;
        _ = w.group_arena.reset(.free_all);
    }
};
const Remote = struct {
    arena: Arena,
    workers: []Worker = &.{},
    pieces: []Piece = &.{},
    plan: C.ReadPlan,
    cuts: []const C.Cut,
    /// See `parquet.mustCopy`.
    copies: bool,
    /// If it goes best first.
    visits: ?best.Visits = null,
    /// What the steps after this one lend it.
    from_steps: C.Lent,
    /// See `C.Lease`. How much is fetched ahead, and in which pieces, follows from the plan's window alone.
    free: usize,
    lock: std.Io.Mutex = .init,
    change: std.Io.Condition = .init,
    closed: bool = false,
    /// The first piece that may still have something to ask for.
    front: usize = 0,
    /// Nothing from here on is asked for ahead of time. No limit once a worker has come this far.
    ahead: usize = std.math.maxInt(usize),
    /// The first piece that can't be had, and why. Workers take the pieces in order, so whoever gets as far as a later
    /// one has this one before it, and the query doesn't need the later one any more.
    failed: struct { n: usize = std.math.maxInt(usize), why: anyerror = error.Unexpected } = .{},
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
            if (p.feeds) |f| f.deinit();
        }
        for (r.workers) |*w| {
            w.scratch.deinit();
            w.tiles.deinit();
            w.group_arena.deinit();
        }
        r.arena.deinit();
        a.destroy(r);
    }
    fn close(ctx: *anyopaque) void {
        const r = get(ctx);
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        r.closed = true;
        r.change.broadcast(io);
    }
    // The transitions of a piece. All run under the lock.

    /// Pay for a piece and make room for its bytes. False if the window has none now. A piece without bytes, or one too
    /// large to hold, is `here` at once, and one that memory has no room for is `failed`.
    fn admit(r: *Remote, p: *Piece, wanted: bool) bool {
        const n = sizeOf(p.spans);
        const window = r.plan.window;
        if (r.tooLarge(p)) {
            // It takes the whole window, and only when a worker wants it. Until then nothing passes it.
            if (!wanted or r.held > 0) return false;
            const feeds = r.feedsOf(p) catch |err| {
                r.fail(p, err);
                return true;
            };
            r.pay(p, window.bytes);
            p.feeds = feeds;
            p.state = .here;
        } else if (n == 0) {
            p.state = .here;
        } else {
            // One that must stay in one piece may be larger than the window. It comes alone, once a worker wants it.
            const alone = n > window.bytes;
            if (alone and (!wanted or r.held > 0)) return false;
            if (!alone and (r.held >= window.segments or n > window.bytes -| r.paid)) return false;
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
    fn feedsOf(r: *Remote, p: *const Piece) !*Feeds {
        var brief: Arena = .init(r.memory());
        defer brief.deinit();
        const g = try r.parse(brief.allocator(), p);
        return .init(r.memory(), .{ .object = p.file.object }, g, r.plan, r.plan.window.bytes);
    }
    fn parse(r: *const Remote, a: A, p: *const Piece) !RowGroup {
        return p.file.footer.group(a, p.at, p.n, p.file.object.len, r.plan);
    }
    /// What the window holds and the tiles that are lent may take together. The rest is for the steps that use them.
    /// It decides when a tile is lent, never how large it is.
    fn cap(r: *const Remote) usize {
        return r.free - r.free / 4;
    }
    /// Whether to fetch only the pages that are due.
    fn tooLarge(r: *const Remote, p: *const Piece) bool {
        return !r.copies and !p.raw and p.size > r.plan.window.bytes;
    }
    fn pay(r: *Remote, p: *Piece, n: usize) void {
        p.paid = n;
        r.paid += n;
        r.held += 1;
    }
    fn fail(r: *Remote, p: *Piece, err: anyerror) void {
        r.drop(p);
        p.err = err;
        p.state = .failed;
        r.failedAt(p - r.pieces.ptr, err);
    }
    fn failedAt(r: *Remote, n: usize, err: anyerror) void {
        if (n < r.failed.n) r.failed = .{ .n = n, .why = err };
    }
    /// One of its requests has ended.
    fn arrive(r: *Remote, q: Request, result: anyerror!void) void {
        const p = q.piece;
        r.requests -= 1;
        p.active -= 1;
        result catch |err| if (q.from < p.err_at) {
            r.failedAt(p - r.pieces.ptr, err);
            p.err = err;
            p.err_at = q.from;
        };
        if (p.active == 0) {
            if (p.state == .leaving) {
                r.drop(p);
            } else if (p.err) |err| {
                r.fail(p, err);
            } else if (p.asked == p.bytes.len) p.state = .here;
        }
        r.change.broadcast(io);
    }
    /// Let go of all a piece holds. Nobody wants it any more.
    fn drop(r: *Remote, p: *Piece) void {
        r.change.broadcast(io);
        if (p.active > 0) {
            p.state = .leaving;
            return;
        }
        if (p.feeds) |f| f.deinit();
        r.memory().free(p.bytes);
        if (p.paid > 0) r.held -= 1;
        r.paid -= p.paid;
        p.* = .{
            .file = p.file,
            .path = p.path,
            .at = p.at,
            .n = p.n,
            .rows = p.rows,
            .spans = p.spans,
            .size = p.size,
            .raw = p.raw,
            .footer_says = p.footer_says,
            .by_bloom = p.by_bloom,
            .decoded = p.decoded,
            .state = .gone,
        };
    }
    /// The worker is through with its tile. A piece that has rows left stays.
    fn takeBack(r: *Remote, w: *Worker) void {
        if (!w.lent) return;
        w.lent = false;
        w.from += w.len;
        const p = &r.pieces[w.n.?];
        r.giveBack(p);
        if (w.from < p.rows) p.state = .here else r.leave(w, p);
    }

    /// The worker wants no more of a piece.
    fn leave(r: *Remote, w: *Worker, p: *Piece) void {
        w.tiles.close();
        r.drop(p);
    }
    fn giveBack(r: *Remote, p: *Piece) void {
        r.tiles -= p.tile;
        p.tile = 0;
        r.change.broadcast(io); // somebody may have waited for the room
    }

    // What the transitions are used for.

    /// The next request to send, or null if there is none now. A worker that waits for piece `mine` asks for no other.
    fn claim(r: *Remote, mine: ?usize) ?Request {
        const window = r.plan.window;
        const parallel = @max(1, window.jobs);
        if (r.requests >= parallel) return null;
        while (r.front < r.pieces.len) : (r.front += 1) {
            const p = &r.pieces[r.front];
            if (p.state != .waiting and p.state != .coming) continue;
            if (p.state == .coming and (p.err != null or p.asked == p.bytes.len)) continue;
            if (r.front > r.failed.n) return null;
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
            const q: Request = .{ .piece = p, .from = p.asked, .len = @min(most, place(p.spans, p.asked).len) };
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
        const at = place(q.piece.spans, q.from);
        _ = try q.piece.file.object.fetch(scratch.allocator(), at.start, q.piece.bytes[q.from..][0..q.len]);
    }
    /// Decode the next tile of a piece that is `here`, without the lock. Null if there wasn't room, but now is more.
    ///
    /// Tiles that each fit alone can be too many together. Then a worker waits until one comes back. The first always
    /// goes out, and who waits here has none that others could be waiting for.
    fn lend(r: *Remote, w: *Worker, p: *Piece) !?tiles.Step {
        const tile = p.decoded;
        if (r.tiles > 0 and r.paid +| r.tiles +| tile > r.cap()) {
            r.change.waitUncancelable(io, &r.lock);
            return null;
        }
        p.tile = tile;
        r.tiles += tile;
        p.state = .lent;
        r.lock.unlock(io);
        const step = r.decode(p, w);
        r.lock.lockUncancelable(io);
        if (step) |one| {
            // Also if there is no tile: the next call takes back what this one took.
            w.lent = true;
            w.len = one.rows;
            return one;
        } else |err| {
            r.giveBack(p);
            p.state = .here; // nothing was handed out
            return err;
        }
    }
    fn decode(r: *Remote, p: *const Piece, w: *Worker) !tiles.Step {
        if (w.group == null) {
            _ = w.group_arena.reset(.free_all);
            w.group = try r.parse(w.group_arena.allocator(), p);
        }
        const g = w.group.?;
        if (p.raw)
            if (try g.whole(w.scratch.allocator(), r.plan, .{ .spans = p.spans, .bytes = p.bytes }, r.cuts, .{
                .file = p.path,
                .len = p.file.object.len,
                .ask = .{ .ctx = &p.file.object, .get = ask },
            })) |frame|
                return .{ .next = .{ .offer = frame }, .rows = p.rows - w.from, .matched = p.rows - w.from };
        if (r.copies) return error.UnsupportedColumn;
        const from: tiles.From = if (p.feeds) |feeds|
            .{ .feeds = feeds }
        else
            .{ .parts = .{ .spans = p.spans, .bytes = p.bytes } };
        return w.tiles.offer(&w.scratch, g, from, r.plan, w.from, r.cuts);
    }
    fn ask(ctx: *const anyopaque, a: A, start: usize, len: usize) ![]const u8 {
        const object: *const store.Object = @ptrCast(@alignCast(ctx));
        return object.fetch(a, start, try a.alloc(u8, len));
    }
    // What the driver calls.

    fn segment(ctx: *anyopaque, id: usize, n: usize) !bool {
        const r = get(ctx);
        const w = &r.workers[id];
        parquet.forgetPlace();
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        if (w.lent) return error.UnreleasedTile;
        w.n = null;
        w.tiles.close();
        w.group = null;
        if (n >= r.pieces.len or r.closed) {
            w.release();
            return false;
        }
        w.n = n;
        w.from = 0;
        segments.count(r.pieces[n].footer_says, r.pieces[n].by_bloom, r.from_steps, id);
        if (n >= r.ahead) {
            r.ahead = std.math.maxInt(usize);
            r.change.broadcast(io);
        }
        return true;
    }
    fn next(ctx: *anyopaque, id: usize, fb: C.Feedback) !?C.Next {
        const r = get(ctx);
        const w = &r.workers[id];
        const n = w.n orelse {
            w.scratch.clear();
            return null;
        };
        return r.goOn(id, n, fb) catch |err| {
            const p = &r.pieces[n];
            r.from_steps.fail(id, if (w.group) |g|
                parquet.placeIn(g, r.plan, w.tiles.most, err, p.path, p.at)
            else
                parquet.placeOf(err, p.path, p.at));
            r.lock.lockUncancelable(io);
            defer r.lock.unlock(io);
            r.failedAt(n, err);
            r.change.broadcast(io); // for whoever waits for a later one
            return err;
        };
    }
    fn goOn(r: *Remote, id: usize, n: usize, fb: C.Feedback) !?C.Next {
        const w = &r.workers[id];
        w.scratch.clear();
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        const p = &r.pieces[n];
        r.takeBack(w);
        if (fb.stop or w.from == p.rows) r.leave(w, p);
        while (!r.closed) switch (p.state) {
            .gone, .leaving => break,
            .here => if (try r.lend(w, p)) |step| {
                step.count(r.from_steps, id);
                return step.next;
            },
            .failed => return p.err.?,
            .waiting, .coming => {
                if (n > r.failed.n) return r.failed.why;
                if (r.claim(n)) |q| {
                    r.send(q);
                    continue;
                }
                if (p.state != .waiting and p.state != .coming) continue;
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
    fn pump(ctx: *anyopaque) void {
        const r = get(ctx);
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        while (!r.closed) {
            if (r.claim(null)) |q| {
                r.send(q);
            } else if (r.front == r.pieces.len or r.front > r.failed.n) {
                return;
            } else r.change.waitUncancelable(io, &r.lock);
        }
    }
    const vtable: C.Reader.VTable = .{
        .segment = segment,
        .nextTile = next,
        .pump = pump,
        .close = close,
        .deinit = deinit,
    };
    const best_first: C.Reader.VTable = blk: {
        var v = vtable;
        v.rest = rest;
        break :blk v;
    };
};

fn sizeOf(spans: []const parquet.Span) usize {
    var n: usize = 0;
    for (spans) |span| n +|= span.len;
    return n;
}

/// Where in the file byte `at` of a piece comes from, and how much follows it there.
fn place(spans: []const parquet.Span, at: usize) parquet.Span {
    var left = at;
    for (spans) |span| {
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
        if (p.state != .waiting or r.tooLarge(&p)) continue; // each column asks for its own pages
        wanted +|= p.size;
        for (p.spans) |span| try chunks.append(a, .{
            .object = p.path,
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
        r.pieces[x.group].spans = all[from..to];
        from = to;
    }
}

/// The filters' bytes take no more than the window that the row groups get later.
fn askBloom(r: *Remote, brief: A, room: usize, t: *store.Transport, files: []const File) !bloom.RuledOut {
    if (r.cuts.len == 0) return .{};
    const feet = try brief.alloc(?*const footers.Footer, files.len);
    defer brief.free(feet);
    const objects = try brief.alloc(store.Object, files.len);
    defer brief.free(objects);
    const ends = try brief.alloc(usize, files.len);
    defer brief.free(ends);
    for (files, feet, objects, ends) |*f, *foot, *object, *end| {
        foot.* = &f.footer;
        object.* = f.object;
        end.* = f.footer_at;
    }
    var from: bloom.Remote = .{
        .objects = objects,
        .ends = ends,
        .brief = brief,
        // With fixed sizes the memory it takes may not depend on how requests overlap.
        .at_once = if (r.plan.window.jobs == 0) 1 else t.atOnce(),
        .window = r.plan.window.bytes,
    };
    errdefer if (from.failed) |file| r.from_steps.fail(0, .{ .file = file });
    return bloom.ask(r.arena.allocator(), brief, feet, r.plan, r.cuts, room, &from);
}

pub fn open(
    ctx: ?*anyopaque,
    lease: C.Lease,
    src: C.Source,
    plan: C.ReadPlan,
    workers: usize,
    cuts: []const C.Cut,
    evaluator: C.Evaluator,
    lent: C.Lent,
) !C.Reader {
    const t = try store.Transport.of(ctx);
    if (plan.window.segments == 0) return error.WindowTooSmall;
    const copies = try parquet.mustCopy(src, plan);
    const r = try lease.allocator.create(Remote);
    r.* = .{ .arena = .init(lease.allocator), .plan = plan, .cuts = cuts, .copies = copies, .from_steps = lent, .free = lease.bytes };
    if (r.plan.window.bytes == 0) r.plan.window.bytes = lease.bytes;
    errdefer Remote.deinit(r);
    const a = r.arena.allocator();
    const paths = if (src.paths.len == 0) &[_][]const u8{src.name} else src.paths;
    var brief_arena: Arena = .init(lease.allocator);
    defer brief_arena.deinit();
    const brief = brief_arena.allocator();
    const files = try a.alloc(File, paths.len);
    var pieces: std.ArrayList(Piece) = .empty;
    var looks: std.ArrayList(best.Look) = .empty;
    // So many of the pieces are read, and so many rows are in those so far.
    var reached: usize = 0;
    var before: usize = 0;
    // So many pieces, the first ones, may be enough for a LIMIT.
    var sufficient: ?usize = null;
    for (files, paths, 0..) |*f, _, i| {
        errdefer if (lent.failed.len > 0 and lent.failed[0] == null) lent.fail(0, .{ .file = i });
        _ = brief_arena.reset(.free_all);
        const addr = snapshot.address(src, i);
        const pinned = snapshot.version(src, i);
        const seen = if (pinned != null) snapshot.file(src, i) else null;
        // With the footer at hand no request is due: each range asks for the footer's own version.
        if (seen) |one| {
            f.object = try .open(t, addr, pinned.?, one.len, one.kept);
            const ids = try footers.wanted(brief, plan, cuts, one.meta.?);
            const ready = one.footer != null and one.footer.?.has(ids);
            const bytes: []const u8 = if (ready) &.{} else try learn.remoteBytes(ctx, lease.allocator, src, i);
            defer lease.allocator.free(bytes);
            f.footer = try footers.forOpen(a, lease.allocator, one, bytes, f.object.len, plan, cuts, src.trusted);
            f.footer_at = one.len - 8 - one.footer_len;
        } else {
            const end: store.End = try .fetch(t, lease.allocator, addr, pinned);
            defer end.deinit();
            f.object = try .open(t, addr, try a.dupe(u8, end.version), end.len(), null);
            f.footer = try footers.forOpen(a, lease.allocator, null, end.footer(), end.len(), plan, cuts, src.trusted);
            f.footer_at = end.footerAt();
        }
    }
    const ruled_out = try askBloom(r, lease.allocator, lease.bytes, t, files);
    for (files, 0..) |*f, i| {
        errdefer if (lent.failed.len > 0 and lent.failed[0] == null) lent.fail(0, .{ .file = i });
        for (0..f.footer.kept.groups.len) |at| {
            _ = brief_arena.reset(.free_all);
            const n = pieces.items.len;
            const by_footer = f.footer.groupLeft(brief, at, n, f.object.len, plan, cuts) catch |err| {
                lent.fail(0, parquet.placeOf(err, i, at));
                return err;
            };
            const by_bloom = by_footer != null and ruled_out.has(i, at);
            if (by_bloom) counts.add(.ruled_out_by_bloom);
            const left = if (by_bloom) null else by_footer;
            const raw = if (left) |g| plan.mode == .raw and g.copyable(plan, cuts) else false;
            const spans = if (left) |g| try g.beside(a, plan, cuts, f.object.len) else &.{};
            try pieces.append(a, .{
                .file = f,
                .path = std.math.cast(u32, i) orelse return error.TooManyFiles,
                .at = at,
                .n = n,
                .rows = try f.footer.kept.groups[at].count(),
                .spans = spans,
                .size = sizeOf(spans),
                .raw = raw,
                .footer_says = if (left) |g| (if (g.passed != null) .every else .some) else .none,
                .by_bloom = by_bloom,
                // Copying a row group whole decodes nothing.
                .decoded = if (raw) 0 else if (left) |g| g.held(plan, lease.rows) else 0,
                .state = if (left == null or left.?.segment.rows == 0) .gone else .waiting,
            });
            if (plan.best_first) |by|
                try looks.append(a, if (left) |g| try .at(a, by, src.schema, g.segment, cuts) else .nothing);
            if (plan.reaches(before)) reached = n + 1;
            if (left) |g| before +|= g.segment.rows;
            if (sufficient == null and plan.satisfied(before)) sufficient = n + 1;
        }
    }
    r.pieces = pieces.items[0..reached];
    if (plan.best_first) |by| if (try best.visits(a, by, src.schema, looks.items)) |visits| {
        r.pieces = try a.alloc(Piece, pieces.items.len);
        for (r.pieces, visits.order) |*p, n| p.* = pieces.items[n];
        r.visits = visits;
    };
    try join(r);
    r.workers = try a.alloc(Worker, workers);
    for (r.workers) |*w| w.* = .{
        .scratch = .of(lease.allocator, lease.bytes, workers),
        .tiles = .init(lease, workers, evaluator),
        .group_arena = .init(lease.allocator),
    };
    if (lent.lookups.len > 0) for (r.workers, lent.lookups) |*w, own| try w.tiles.lend(own, lent.before);
    const promising = if (r.visits) |visits| visits.promising else sufficient;
    r.ahead = promising orelse r.ahead;
    const vtable = if (r.visits == null) &Remote.vtable else &Remote.best_first;
    return .{ .ctx = r, .vtable = vtable, .promising = promising };
}
