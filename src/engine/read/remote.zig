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
//!
//! A piece comes whole, in several requests if it is large, or page by page (feed.zig). Then it takes only a share of
//! the window, is `here` from the start, and more of it is on its way while a worker decodes.
const std = @import("std");
const C = @import("../contract.zig");
const io = @import("../../core/blocking.zig").io;
const store = @import("object.zig");
const snapshot = @import("snapshot.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const learn = @import("learn.zig");
const best = @import("best.zig");
const chosen = @import("chosen.zig");
const parquet = @import("parquet.zig");
const frame = @import("../../core/parquet/frame.zig");
const RowGroup = parquet.RowGroup;
const feed = @import("feed.zig");
const Feeds = feed.Feeds;
const Load = feed.Load;
const tiles = @import("tiles.zig");
const coalescer = @import("../../core/coalescer.zig");
const footers = @import("footer.zig");
const bloom = @import("bloom.zig");
const nans = @import("nans.zig");
const counts = @import("counts.zig");
const segments = @import("cuts.zig");
const split = @import("split.zig");
const writers = @import("../../core/parquet/writer_statistics.zig");
const profile = @import("../../profile.zig");
const testing = @import("builtin").is_test;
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
    /// See `Segment.first`.
    first: ?i64,
    rows: usize,
    /// See `RowGroup.spans`. `size` is that of the bytes the plan wants, without what is read along between them.
    spans: []const parquet.Span,
    size: usize,
    /// If `spans` has only some pages of its chunks.
    chosen: ?*const chosen.Chosen = null,
    /// If only deciding bytes come first (NaN probe or selective filter).
    unsure: ?Stage = null,
    /// True once a tile from this piece has been handed to steps downstream.
    emitted: bool = false,
    /// Whether it goes out as it is stored. That is settled by the row group and the plan's cuts alone. If the window had
    /// a say in it, a file written with less memory would be another one.
    raw: bool,
    /// What the footer says of its rows: whether the cuts leave none, or all of them pass the WHERE.
    footer_says: segments.Verdict,
    /// It leaves some, and a Bloom filter none. Then `footer_says` is `none` too.
    by_bloom: bool,
    /// The same for the dictionaries that were asked before anything else of it.
    by_dictionary: bool = false,
    /// About how much its tile takes while it is lent.
    decoded: usize,
    /// What it takes of the window if it comes page by page. Null if it comes whole.
    share: ?usize = null,
    /// See `feed.leastRoom`.
    least: usize,
    /// Whether a LIMIT may need no more than its first rows.
    /// `fixed`: byte bound for an unfiltered LIMIT (`rows still wanted / rows * size`, at least `least`).
    /// `grow`: filtered or joined LIMIT; start at two pages and widen once past the initial step.
    soon: union(enum) { no, fixed: usize, grow } = .no,
    state: enum { waiting, coming, here, deciding, lent, leaving, gone, failed } = .waiting,
    /// Its spans, one after another.
    bytes: []u8 = &.{},
    /// Instead of `bytes`, if it comes page by page.
    feeds: ?*Feeds = null,
    /// What it holds of the window.
    paid: usize = 0,
    /// Whether a worker has come to it.
    begun: bool = false,
    /// `decoded` from its first tile to its last. Between two of them its worker keeps the pages it has unpacked.
    tile: usize = 0,
    /// Bytes asked for so far, and requests that haven't ended.
    asked: usize = 0,
    active: usize = 0,
    /// Of several requests that fail, the one with the lowest offset is reported, whichever ends first.
    err: ?anyerror = null,
    err_at: usize = std.math.maxInt(usize),
};
/// Either a NaN-only probe column or deciding columns fetched before payload spans.
const Stage = struct {
    all: []const parquet.Span,
    kind: union(enum) {
        nan: usize,
        filter: struct { payload: []const parquet.Span, has_oi: bool },
    },
};
/// To spare fewer bytes than this isn't worth the request more that it takes if there is a NaN.
const least_spared = 64 << 10;
/// For the tests, whose files are small.
pub threadlocal var least_spared_here: if (testing) usize else void = if (testing) least_spared else {};
pub threadlocal var filter_spared_here: if (testing) ?usize else void = if (testing) null else {};
pub threadlocal var on_decide_unlocked: if (testing) ?*const fn (usize, bool) void else void =
    if (testing) null else {};
fn fewest() usize {
    return if (testing) least_spared_here else least_spared;
}
/// For the tests, whose files are so small that every gap would be read along.
pub threadlocal var gap_here: if (testing) ?u64 else void = if (testing) null else {};
/// The longest gap that is read along to save a request, of so many that are under way.
fn longestGap(in_flight: usize) u64 {
    const usual = coalescer.gapWorthARequest(in_flight);
    return if (testing) gap_here orelse usual else usual;
}
/// One slice of a piece's `bytes`, or of what one of its feeds sent for.
const Slice = struct {
    piece: *Piece,
    load: ?*Load,
    /// Where in those it goes, and the room for it there.
    from: usize,
    into: []u8,
    /// So many bytes before it come along that nobody asked for.
    gap: usize,
};
/// Most slices that can share one GET.
const most_joined = store.Object.most_into;
/// For one or more touching pieces' `bytes`, or for feeds of one piece whose bytes are near each other.
const Request = struct {
    /// Where in the file it begins.
    start: usize,
    parts: [most_joined]Slice = undefined,
    n: usize = 0,
    /// Room for the longest gap. All of them are written there, one over the other.
    aside: []u8 = &.{},

    fn slices(q: *const Request) []const Slice {
        return q.parts[0..q.n];
    }
};
/// As many row groups that come page by page share the window.
const most_shares = 8;
/// A request for less than this takes longer to answer than to transfer.
const least_part = 1 << 20;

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
pub const Remote = struct {
    arena: Arena,
    workers: []Worker = &.{},
    pieces: []Piece = &.{},
    files: []File = &.{},
    transport: *store.Transport,
    plan: C.ReadPlan,
    cuts: []const C.Cut,
    /// See `parquet.mustCopy`.
    copies: bool,
    /// If it goes best first.
    visits: ?best.Visits = null,
    /// What the steps after this one lend it.
    from_steps: C.Lent,
    /// See `C.Lease`. In which pieces row groups come follows from the plan's window alone.
    free: usize,
    /// The most that a tile of any piece takes, about.
    largest: usize = 0,
    lock: std.Io.Mutex = .init,
    /// What a worker may wait for, and what a pump may. There can be many pumps, so only one is woken: if it finds a
    /// request to send, it wakes the next.
    change: std.Io.Condition = .init,
    work: std.Io.Condition = .init,
    closed: bool = false,
    /// The first piece that may still have something to ask for.
    front: usize = 0,
    /// Nothing from here on is asked for ahead of time. No limit once a worker has come this far.
    ahead: usize = std.math.maxInt(usize),
    /// Whether the dictionaries of the pieces from there on are still to be asked.
    unasked: bool = false,
    /// The first piece that can't be had, and why. Workers take the pieces in order, so whoever gets as far as a later
    /// one has this one before it, and the query doesn't need the later one any more.
    failed: struct { n: usize = std.math.maxInt(usize), why: anyerror = error.Unexpected } = .{},
    /// Nothing after this one is asked for any more. See `C.Reader.VTable.until`.
    last: usize = std.math.maxInt(usize),
    /// Requests under way, pieces that hold part of the window, and how much of it they hold.
    requests: usize = 0,
    held: usize = 0,
    paid: usize = 0,
    /// What the requests under way hold for gaps. It isn't part of the window, only of what `cap` allows.
    aside: usize = 0,
    /// Of the pieces, the ones that no worker has come to yet, and how much whole pieces hold that one has.
    unbegun: usize = 0,
    begun: usize = 0,
    /// The most bytes in one request. Nothing is divided if it is 0.
    part: usize = 0,
    /// See `longestGap`.
    gap: u64,
    least_gap: usize,
    /// What the feeds have sent for and nobody has asked the store for yet, and how many pieces have feeds.
    loads: std.DoublyLinkedList = .{},
    fed: usize = 0,
    /// How many pieces there were to fetch in the beginning.
    due: usize = 0,
    /// How many pieces are `unsure`. The rest of any may still have to be asked for, behind `front`.
    unsure: usize = 0,
    /// About how much memory the tiles of all pieces take that a worker is in.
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
        r.work.broadcast(io);
    }
    fn until(ctx: *anyopaque, n: usize) void {
        const r = get(ctx);
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        if (n >= r.last) return;
        r.last = n;
        // No worker comes to these any more. Whoever is in one lets go of it by itself.
        for (r.pieces[@min(n + 1, r.pieces.len)..]) |*p| switch (p.state) {
            .waiting, .coming, .here => if (!p.begun) r.drop(p),
            .deciding, .lent, .leaving, .gone, .failed => {},
        };
        r.change.broadcast(io);
        r.work.broadcast(io);
    }
    /// Whether piece `n` may still be asked for.
    fn isDue(r: *const Remote, n: usize) bool {
        return n <= @min(r.failed.n, r.last);
    }
    fn changed(r: *Remote) void {
        r.change.broadcast(io);
        r.work.signal(io);
    }
    // The transitions of a piece. All run under the lock.

    /// Pay for a piece and make room for its bytes. False if the window has none now. A piece without bytes, or one
    /// that comes page by page, is `here` at once, and one that memory has no room for is `failed`.
    fn admit(r: *Remote, p: *Piece, wanted: bool) bool {
        const window = r.plan.window;
        const n = p.share orelse sizeOf(p.spans);
        if (n == 0) {
            p.state = .here;
            r.changed();
            return true;
        }
        // One that must stay in one piece may be larger than the window, and one that comes page by page can need all
        // of it. It comes alone, once a worker wants it. Until then nothing passes it.
        const alone = n > window.bytes or p.share != null and n == window.bytes;
        if (alone and (!wanted or r.held > 0)) return false;
        const most_held = if (r.joins() and r.readsAll() and window.segments > 1)
            window.segments *| most_joined
        else
            window.segments;
        if (!alone and (r.held >= most_held or n > window.bytes -| r.paid)) return false;
        // A tile has to fit beside all that is held. Otherwise what comes ahead of time takes the room of the one that
        // is due, and all of it was fetched for nothing.
        if (r.held > 0 and r.paid +| r.aside +| n +| @max(r.largest, r.tiles) > r.cap()) return false;
        // The window has room for what the workers are in. Ahead of them no more is asked for than can be under way.
        const under_way = if (window.part == 0) window.bytes else window.jobs *| window.part;
        if (!wanted and r.unbegun > 0 and r.paid - r.begun +| n > under_way) return false;
        r.take(p, n, null) catch |err| {
            r.fail(p, err);
            return true;
        };
        r.changed();
        return true;
    }
    fn take(r: *Remote, p: *Piece, n: usize, kept: ?parquet.Parts) !void {
        if (p.share == null) {
            p.bytes = try r.memory().alloc(u8, n);
            p.state = .coming;
        } else {
            var brief: Arena = .init(r.memory());
            defer brief.deinit();
            const g = try r.parse(brief.allocator(), p);
            const feeds: *Feeds = try .init(r.memory(), .{ .far = .{
                .ctx = r,
                .piece = p - r.pieces.ptr,
                .len = p.file.object.len,
                .ask = ask,
                .wait = wait,
                .drop = forget,
                .widen = if (p.soon == .grow) widen else null,
            } }, g, r.plan, n, switch (p.soon) {
                .no => .full,
                .fixed => .least,
                .grow => .grow,
            });
            if (kept) |k| feeds.pin(g, r.plan, k);
            p.feeds = feeds;
            p.state = .here;
            r.fed += 1;
            for (feeds.columns) |*col| if (col.*) |*one| if (one.file == .far) one.sendFor(list);
        }
        p.paid = n;
        r.paid += n;
        r.held += 1;
        r.unbegun += 1;
    }
    /// A worker has come to a piece that is paid for.
    fn begin(r: *Remote, p: *Piece) void {
        if (p.begun or p.paid == 0) return;
        p.begun = true;
        r.unbegun -= 1;
        if (p.share == null) r.begun += p.paid;
        r.work.signal(io); // more can go ahead now
    }
    fn parse(r: *const Remote, a: A, p: *const Piece) !RowGroup {
        var g = try p.file.footer.group(a, p.at, p.n, p.file.object.len, r.plan);
        g.to = p.rows;
        g.segment.first = p.first;
        return g;
    }
    /// What the window holds, the gaps and the tiles that are lent may take together. The rest is for the steps that
    /// use them. It decides when a row group is fetched and when a tile is lent, never how large it is.
    fn cap(r: *const Remote) usize {
        return r.free - r.free / 4;
    }
    /// How much of the window a piece takes if it comes page by page. Null if it is better whole: if it is small beside
    /// the window, or its pages are so large that they would take about as much. How many workers there are has no say.
    fn shareOf(r: *const Remote, p: *const Piece) ?usize {
        const window = r.plan.window;
        if (r.copies or p.raw) return null;
        const fits = p.size <= window.bytes;
        if (window.part == 0) return if (fits) null else window.bytes;
        if (fits and p.least > p.size / 2) return null;
        // With pages that are larger than the window it comes alone, and it gets more if that fits beside its tile.
        if (p.least > window.bytes) return if (p.least +| p.decoded <= r.cap()) p.least else window.bytes;
        // As many share the window as have room for their tiles beside it, and one that is on its way, if there are.
        const tiles_beside = (r.cap() -| window.bytes) / @max(1, p.decoded);
        const room = @min(window.bytes / @max(1, p.least), tiles_beside +| 1, most_shares);
        const shares = @max(1, @min(room, r.due));
        const share = window.bytes / shares;
        return switch (p.soon) {
            .no => if (p.size <= share) null else share,
            .fixed => |need| blk: {
                const bound = @min(need, share);
                break :blk if (p.size <= bound) null else bound;
            },
            .grow => if (p.chosen == null and p.unsure == null and p.size > 0) @min(p.size, share) else if (p.size <= share) null else share,
        };
    }
    fn settle(r: *Remote, p: *Piece) void {
        if (p.unsure == null) return;
        p.unsure = null;
        r.unsure -= 1;
        r.work.signal(io); // for the last one the pumps may have waited
    }
    /// What of a piece is due.
    fn want(r: *Remote, p: *Piece, spans: []const parquet.Span) void {
        p.spans = spans;
        p.size = sizeOf(spans);
        p.share = r.shareOf(p);
        // Its pages come one at a time then, and all of them.
        if (p.share != null) if (p.chosen) |some| {
            p.chosen = null;
            r.want(p, some.whole);
        };
    }
    /// Send for `spans` in place of what a worker found in its piece. That doesn't wait for room in the window: what
    /// was fetched ahead may have that, for the worker that would wait here. The query's memory still has to have it.
    fn fetchAnew(r: *Remote, p: *Piece, spans: []const parquet.Span) void {
        // It was `here`: nothing of it is under way, so `drop` lets go of it at once.
        std.debug.assert(p.active == 0 and p.feeds == null);
        r.drop(p);
        r.want(p, spans);
        r.take(p, p.share orelse p.size, null) catch |err| return r.fail(p, err);
        r.begin(p);
        r.front = @min(r.front, p - r.pieces.ptr);
        r.changed();
    }
    fn hasEarlierHeld(r: *const Remote, p: *const Piece) bool {
        for (r.pieces[0 .. p - r.pieces.ptr]) |*other| if (other.paid > 0) return true;
        return false;
    }
    fn readyUnsure(r: *Remote, after: usize) ?*Piece {
        const end = @min(r.pieces.len, r.ahead, r.last +| 1);
        for (r.pieces[@min(after + 1, end)..end]) |*other| {
            if (other.state != .here or other.begun) continue;
            const st = other.unsure orelse continue;
            if (st.kind != .filter) continue;
            const need = @max(sizeOf(st.kind.filter.payload), r.plan.window.bytes, other.least);
            if (r.paid +| r.aside +| need +| @max(r.largest, r.tiles) <= r.cap()) return other;
        }
        return null;
    }
    fn fetchMore(
        r: *Remote,
        p: *Piece,
        payload_spans: []const parquet.Span,
        new_chosen: ?*const chosen.Chosen,
        wait_room: bool,
    ) void {
        const old_spans = p.spans;
        const old_bytes = p.bytes;
        const old_chosen = p.chosen;
        const old_len = old_bytes.len;
        p.chosen = new_chosen;
        r.want(p, payload_spans);
        const need = p.share orelse (old_len +| p.size);
        while (!r.closed and p - r.pieces.ptr <= r.last and r.hasEarlierHeld(p)) {
            const extra = if (p.share != null) r.paid +| need else r.paid - p.paid +| need;
            if (extra +| r.aside +| @max(r.largest, r.tiles) <= r.cap()) break;
            if (!wait_room) {
                p.spans, p.size, p.chosen, p.share = .{ old_spans, old_len, old_chosen, null };
                return;
            }
            r.change.waitUncancelable(io, &r.lock);
        }
        if (r.closed or p - r.pieces.ptr > r.last) {
            p.spans, p.size, p.chosen, p.share = .{ old_spans, old_len, old_chosen, null };
            r.settle(p);
            return;
        }
        if (p.share) |share| {
            const old_paid = p.paid;
            if (p.begun) r.begun -= old_paid else r.unbegun -= 1;
            r.held -= 1;
            r.paid -= old_paid;
            p.paid = 0;
            r.take(p, share, .{ .spans = old_spans, .bytes = old_bytes }) catch |err| {
                p.paid = old_paid;
                p.share = null;
                r.held += 1;
                r.paid += old_paid;
                if (p.begun) r.begun += old_paid else r.unbegun += 1;
                return r.fail(p, err);
            };
            if (p.begun) r.unbegun -= 1;
            p.paid += old_paid;
            r.paid += old_paid;
            r.settle(p);
            return r.changed();
        }
        const total = old_len +| p.size;
        const combined = std.mem.concat(r.arena.allocator(), parquet.Span, &.{ old_spans, p.spans }) catch |err|
            return r.fail(p, err);
        const buf = r.memory().alloc(u8, total) catch |err| return r.fail(p, err);
        @memcpy(buf[0..old_len], old_bytes);
        r.memory().free(old_bytes);
        r.paid = r.paid - p.paid + total;
        if (p.begun) r.begun = r.begun - p.paid + total;
        p.bytes, p.paid, p.asked, p.spans, p.size = .{ buf, total, old_len, combined, total };
        p.state = if (total == old_len) .here else .coming;
        r.front = @min(r.front, p - r.pieces.ptr);
        r.settle(p);
        r.changed();
    }
    /// Run stage-1 deciding checks unlocked, then either drop the piece or fetch only the needed payload pages.
    fn decide(r: *Remote, id: usize, w: *Worker, p: *Piece, helper: bool) !void {
        const stage = p.unsure.?;
        switch (stage.kind) {
            .nan => |column| {
                p.state = .deciding;
                r.lock.unlock(io);
                const free = r.hasNoNan(w, p, column);
                r.lock.lockUncancelable(io);
                p.state = .here;
                defer r.changed();
                if (p - r.pieces.ptr > r.last) return r.drop(p);
                if (try free) {
                    r.drop(p);
                    return counts.add(.ruled_out_by_nan);
                }
                counts.add(.column_undecided);
                r.fetchAnew(p, stage.all);
            },
            .filter => |one| {
                var brief: Arena = .init(r.memory());
                defer brief.deinit();
                const g = r.parse(brief.allocator(), p) catch |err|
                    return if (helper and err != error.OutOfMemory and err != error.Canceled) {} else err;
                p.state = .deciding;
                r.lock.unlock(io);
                if (testing) if (on_decide_unlocked) |hook| hook(p - r.pieces.ptr, helper);
                const filtered = w.tiles.filterRows(
                    brief.allocator(),
                    &w.scratch,
                    g,
                    .{ .spans = p.spans, .bytes = p.bytes },
                    r.plan,
                    r.cuts,
                );
                r.lock.lockUncancelable(io);
                p.state = .here;
                defer r.changed();
                if (p - r.pieces.ptr > r.last) return r.drop(p);
                const found = (try filtered) orelse {
                    return r.fetchMore(p, one.payload, p.chosen, !helper);
                };
                if (found.ruled_out or found.matched == 0) {
                    const step: tiles.Step = .{ .next = .passed, .rows = p.rows, .ruled_out = found.ruled_out };
                    step.count(r.from_steps, id);
                    r.drop(p);
                    return counts.add(.filter_pruned);
                }
                const pruned: ?*const chosen.Chosen = if (chosen.selectPages(
                    r.arena.allocator(),
                    brief.allocator(),
                    g,
                    r.plan,
                    found.out,
                    &p.file.object,
                    r.least_gap,
                ) catch null) |some| blk: {
                    const own = r.arena.allocator().create(chosen.Chosen) catch break :blk null;
                    own.* = some;
                    break :blk own;
                } else null;
                const payload_spans = if (pruned) |some| some.spans else one.payload;
                const payload_size = sizeOf(one.payload);
                const kept_bytes = if (pruned) |some| sizeOf(some.spans) else payload_size;
                if (kept_bytes * 4 > payload_size * 3) {
                    for (r.pieces[(p - r.pieces.ptr) + 1 ..]) |*other| {
                        if (other.state != .waiting) continue;
                        const st = other.unsure orelse continue;
                        if (st.kind != .filter) continue;
                        r.settle(other);
                        r.want(other, touching(r.arena.allocator(), st.all) catch st.all);
                    }
                }
                r.fetchMore(p, payload_spans, pruned orelse p.chosen, !helper);
            },
        }
    }
    fn hasNoNan(r: *Remote, w: *Worker, p: *const Piece, id: usize) !bool {
        if (w.group == null) {
            _ = w.group_arena.reset(.free_all);
            w.group = try r.parse(w.group_arena.allocator(), p);
        }
        return nans.absent(w.scratch.allocator(), w.group.?.segment, id, p.bytes);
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
    pub fn arrive(r: *Remote, q: Request, result: anyerror!void) void {
        r.requests -= 1;
        r.aside -= q.aside.len;
        r.memory().free(q.aside);
        for (q.slices()) |part| {
            const p = part.piece;
            p.active -= 1;
            const at, const why = if (part.load) |load| .{ &load.err_at, &load.err } else .{ &p.err_at, &p.err };
            result catch |err| if (part.from < at.*) {
                at.* = part.from;
                why.* = err;
                if (part.load) |load| r.unlist(load) else r.failedAt(p - r.pieces.ptr, err);
            };
            if (part.load) |load| load.active -= 1;
            if (p.active == 0) switch (p.state) {
                .leaving => r.drop(p),
                .coming => if (p.err) |err| r.fail(p, err) else if (p.asked == p.bytes.len) {
                    p.state = .here;
                },
                else => {}, // page by page
            };
        }
        r.changed();
    }
    /// Let go of all a piece holds. Nobody wants it any more.
    fn drop(r: *Remote, p: *Piece) void {
        r.settle(p);
        r.changed();
        if (p.feeds) |f| for (f.columns) |*col| if (col.*) |*one| {
            for (one.coming.items) |load| r.unlist(load);
        };
        if (p.active > 0) {
            p.state = .leaving;
            return;
        }
        if (p.feeds) |f| {
            f.deinit();
            r.fed -= 1;
        }
        r.memory().free(p.bytes);
        if (p.paid > 0) {
            r.held -= 1;
            if (!p.begun) r.unbegun -= 1 else if (p.share == null) r.begun -= p.paid;
        }
        r.paid -= p.paid;
        p.* = .{
            .file = p.file,
            .path = p.path,
            .at = p.at,
            .n = p.n,
            .first = p.first,
            .rows = p.rows,
            .spans = p.spans,
            .size = p.size,
            .chosen = p.chosen,
            .raw = p.raw,
            .footer_says = p.footer_says,
            .by_bloom = p.by_bloom,
            .decoded = p.decoded,
            .share = p.share,
            .least = p.least,
            .soon = p.soon,
            .state = .gone,
        };
    }
    /// Its index and its pages contradict each other, so all of it is due.
    fn fetchWhole(r: *Remote, p: *Piece) void {
        const all = p.chosen.?.whole;
        counts.add(.index_contradicted);
        p.chosen = null;
        r.fetchAnew(p, all);
    }
    /// The worker is through with its tile. A piece that has rows left stays.
    fn takeBack(r: *Remote, w: *Worker) void {
        if (!w.lent) return;
        w.lent = false;
        w.from += w.len;
        const p = &r.pieces[w.n.?];
        if (w.from < p.rows) p.state = .here else r.leave(w, p);
    }

    /// The worker wants no more of a piece.
    fn leave(r: *Remote, w: *Worker, p: *Piece) void {
        w.tiles.close();
        r.giveBack(p);
        r.drop(p);
    }
    fn giveBack(r: *Remote, p: *Piece) void {
        r.tiles -= p.tile;
        p.tile = 0;
        r.changed(); // somebody may have waited for the room
    }

    // What the feeds call.

    fn ask(ctx: *anyopaque, load: *Load) void {
        const r = get(ctx);
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        list(ctx, load);
    }
    /// The same under the lock.
    fn list(ctx: *anyopaque, load: *Load) void {
        const r = get(ctx);
        load.listed = true;
        r.loads.append(&load.node);
        r.work.signal(io);
    }
    fn unlist(r: *Remote, load: *Load) void {
        if (load.listed) r.loads.remove(&load.node);
        load.listed = false;
    }
    /// Also once the reader is closed: a worker ends its tile.
    fn wait(ctx: *anyopaque, load: *Load) !void {
        const r = get(ctx);
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        while (!load.done()) {
            if (load.listed and r.requests < r.parallel()) {
                r.send(r.nextPart(load));
            } else r.change.waitUncancelable(io, &r.lock);
        }
        if (load.err) |err| return err;
    }
    fn openAhead(r: *Remote, from: usize) void {
        if (r.ahead >= r.pieces.len) return;
        // Those before it had too few rows and hold nothing any more. Now all others are due, and until it is known
        // which of them can be spared nobody has anything to do.
        if (r.unasked) r.askDictionaries(r.ahead, r.workers.len);
        r.unasked = false;
        r.ahead = std.math.maxInt(usize);
        var rest_bytes: usize = 0;
        for (r.pieces[from..]) |*other| if (other.state == .waiting or other.feeds != null) {
            rest_bytes +|= other.size;
        };
        const window = r.plan.window;
        const bigger = std.math.clamp(rest_bytes / @max(1, window.jobs), @min(least_part, window.part), window.part);
        r.part = @max(r.part, bigger);
        r.changed();
    }
    fn widen(ctx: *anyopaque, piece: usize) void {
        const r = get(ctx);
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        if (r.closed) return;
        r.openAhead(piece);
        if (r.pieces[piece].feeds) |feeds| {
            for (feeds.columns) |*col| if (col.*) |*one| one.widen(list);
        }
    }
    fn forget(ctx: *anyopaque, load: *Load) void {
        const r = get(ctx);
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        r.unlist(load);
        while (load.active > 0) r.change.waitUncancelable(io, &r.lock);
    }

    fn parallel(r: *const Remote) usize {
        return @max(1, r.plan.window.jobs);
    }
    /// How many pumps can have a request to send, at most. A count that the footers answer has none, and what came with
    /// a footer isn't asked for again: a small file is often here already.
    fn pumps(r: *const Remote) usize {
        var n: usize = 0;
        for (r.pieces) |*p| {
            if (p.state != .waiting) continue;
            if (p.share != null) return std.math.maxInt(usize); // each page can be a request
            // Of these more can be due than is asked for at first.
            const later = if (p.unsure) |one| one.all else if (p.chosen) |some| some.whole else &.{};
            n +|= @max(r.requestsFor(p, p.spans), r.requestsFor(p, later));
        }
        return n;
    }
    fn requestsFor(r: *const Remote, p: *const Piece, spans: []const parquet.Span) usize {
        var n: usize = 0;
        for (spans) |span| {
            const here = if (p.file.object.kept) |kept| kept.endings.reaches(kept.ending, span.start, span.len) else false;
            if (!here) n +|= if (r.part == 0) 1 else @max(1, span.len / r.part);
        }
        return n;
    }
    /// How much of what is `left` of a range the next request asks for. A rest of less than a part comes with the part
    /// before it: a request of its own would take longer to answer than to transfer.
    fn partOf(r: *const Remote, left: usize) usize {
        return if (r.part == 0 or left / 2 < r.part) left else r.part;
    }
    /// The next request for a feed. If that is a small one, it also brings what the feeds after it sent for, as long as
    /// they are near in the file: a row group can have a hundred columns of a few KB each.
    fn nextPart(r: *Remote, load: *Load) Request {
        const most = @min(least_part, r.plan.window.part);
        const p = &r.pieces[load.piece];
        var q: Request = .{ .start = load.start + load.asked };
        var node = load.node.next;
        r.requests += 1;
        r.add(&q, p, load, r.partOf(load.into.len - load.asked), 0);
        if (load.asked < load.into.len) return q;
        var wanted = q.parts[0].into.len;
        var spare: usize = 0;
        var bufs: usize = 1;
        var last = load;
        while (node) |one| {
            const other: *Load = @fieldParentPtr("node", one);
            const end = last.start + last.into.len;
            if (other.piece != load.piece or other.asked > 0 or other.start < end) break;
            const gap = other.start - end;
            wanted += other.into.len;
            spare += gap;
            bufs += if (gap > 0) 2 else 1;
            // As in `join`, no more comes along than is wanted.
            if (gap > r.gap or spare > wanted or wanted + spare > most or bufs > most_joined) break;
            if (!r.makeRoom(&q, gap)) break;
            node = one.next;
            r.add(&q, p, other, other.into.len, gap);
            last = other;
        }
        return q;
    }
    /// Ask for the next `len` bytes of a load, or of a piece that comes whole.
    fn add(r: *Remote, q: *Request, p: *Piece, load: ?*Load, len: usize, gap: usize) void {
        const all, const asked = if (load) |one| .{ one.into, &one.asked } else .{ p.bytes, &p.asked };
        const into = all[asked.*..][0..len];
        q.parts[q.n] = .{ .piece = p, .load = load, .from = asked.*, .into = into, .gap = gap };
        q.n += 1;
        asked.* += len;
        p.active += 1;
        if (load) |one| {
            one.active += 1;
            if (one.asked == all.len) r.unlist(one);
        }
    }
    /// Memory for a gap, before anything is asked for. False if the query has none for it: then each column asks for
    /// itself.
    fn makeRoom(r: *Remote, q: *Request, gap: usize) bool {
        if (gap <= q.aside.len) return true;
        if (r.paid +| r.aside +| gap +| @max(r.largest, r.tiles) > r.cap()) return false;
        const longer = r.memory().alloc(u8, gap) catch return false;
        r.memory().free(q.aside);
        r.aside = r.aside - q.aside.len + gap;
        q.aside = longer;
        return true;
    }

    // What the transitions are used for.

    /// Whether touching spans of consecutive pieces can share one GET.
    fn joins(r: *const Remote) bool {
        return r.plan.window.jobs > 0 and r.part > 0 and r.visits == null;
    }

    /// Whether this read is certain to take every remaining piece. A read that can stop early (`wanted`, `best_first`,
    /// or approximate `first_rows` `.about`) keeps `window.segments` as its held-piece cap so pumps do not fetch far
    /// ahead; it may still join touching ranges within that cap when `joins()` holds. `first_rows` `.exact` trims
    /// `r.pieces` to the limit upfront and reads every remaining piece.
    fn readsAll(r: *const Remote) bool {
        if (r.plan.wanted != null or r.plan.best_first != null) return false;
        if (r.plan.first_rows) |limit| if (limit == .about) return false;
        return true;
    }

    /// The next request to send, or null if there is none now. A worker waiting for piece `mine` starts only at `mine`
    /// (never skipping earlier pieces), and when `r.joins()` may append consecutive touching whole pieces of the same
    /// file up to `r.part` bytes; each added piece is admitted with `wanted = false` under `r.ahead`, `r.failed.n`,
    /// and the window, so workers that start before pumps still join leading small row groups safely.
    pub fn claim(r: *Remote, mine: ?usize) ?Request {
        if (r.requests >= r.parallel()) return null;
        var node = if (mine == null) r.loads.first else null;
        while (node) |one| : (node = one.next) {
            const load: *Load = @fieldParentPtr("node", one);
            if (r.isDue(load.piece)) return r.nextPart(load);
        }
        while (r.front < r.pieces.len) : (r.front += 1) {
            const p = &r.pieces[r.front];
            if (p.state != .waiting and p.state != .coming) continue;
            if (p.state == .coming and (p.err != null or p.asked == p.bytes.len)) continue;
            if (!r.isDue(r.front)) return null;
            if (mine) |n| {
                if (r.front != n) return null;
            } else if (r.front >= r.ahead) return null;
            if (p.state == .waiting) {
                if (!r.admit(p, mine != null)) return null;
                if (p.state != .coming) continue;
            }
            const first = place(p.spans, p.asked);
            const len = r.partOf(first.len);
            var q: Request = .{ .start = first.start };
            r.add(&q, p, null, len, 0);
            r.requests += 1;
            if (r.joins()) {
                const limit = r.part;
                var end = first.start + len;
                var total = len;
                while (q.n < most_joined and total < limit and
                    q.parts[q.n - 1].piece.asked == q.parts[q.n - 1].piece.bytes.len)
                {
                    r.front += 1;
                    while (r.front < r.pieces.len and r.pieces[r.front].state == .gone) r.front += 1;
                    if (r.front >= r.pieces.len or r.front >= r.ahead or !r.isDue(r.front)) break;
                    const other = &r.pieces[r.front];
                    if (other.file != p.file or other.state != .waiting or other.share != null) break;
                    if (other.spans.len == 0 or other.spans[0].len == 0 or other.spans[0].start != end) break;
                    if (!r.admit(other, false)) break;
                    if (other.state != .coming) break;
                    const step = @min(other.spans[0].len, limit - total);
                    r.add(&q, other, null, step, 0);
                    end += step;
                    total += step;
                }
            }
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
    pub fn fetch(r: *Remote, q: Request) !void {
        var scratch = Arena.init(r.memory());
        defer scratch.deinit();
        var bufs: [most_joined][]u8 = undefined;
        var n: usize = 0;
        for (q.slices()) |part| {
            if (part.gap > 0) {
                bufs[n] = q.aside[0..part.gap];
                n += 1;
            }
            bufs[n] = part.into;
            n += 1;
        }
        try q.parts[0].piece.file.object.fetchMany(scratch.allocator(), q.start, bufs[0..n]);
    }
    /// Decode the next tile of a piece that is `here`, without the lock. Null if there wasn't room, but now is more.
    ///
    /// Tiles that each fit alone can be too many together. Then a worker waits until another is through with its row
    /// group. The first always goes out, and who waits here has none that others could be waiting for.
    fn lend(r: *Remote, w: *Worker, p: *Piece) !?tiles.Step {
        if (p.tile == 0) {
            if (r.tiles > 0 and r.paid +| r.aside +| r.tiles +| p.decoded > r.cap()) {
                r.change.waitUncancelable(io, &r.lock);
                return null;
            }
            p.tile = p.decoded;
            r.tiles += p.tile;
        }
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
                .next = r.nextGroup(p),
                .ask = .{ .ctx = &p.file.object, .get = more },
            })) |f|
                return .{ .next = .{ .offer = f }, .rows = p.rows - w.from, .matched = p.rows - w.from };
        if (r.copies) return error.UnsupportedColumn;
        const parts: parquet.Parts = .{ .spans = p.spans, .bytes = p.bytes };
        const from: tiles.From = if (p.feeds) |feeds| .{ .feeds = feeds } else if (p.chosen) |some| from: {
            if (w.from == 0 and !some.agrees(parts)) return error.IndexDisagrees;
            break :from .{ .some = .{ .parts = parts, .chosen = some } };
        } else .{ .parts = parts };
        return w.tiles.offer(&w.scratch, g, from, r.plan, w.from, r.cuts);
    }
    fn nextGroup(r: *const Remote, current: *const Piece) frame.RawRowGroup.Next {
        if (r.plan.filter != null or r.cuts.len > 0) return .unknown;
        const idx = (@intFromPtr(current) - @intFromPtr(r.pieces.ptr)) / @sizeOf(Piece);
        for (r.pieces[idx + 1 ..]) |*p| {
            if (p.footer_says == .none or p.rows == 0) continue;
            if (!p.raw) return .none;
            const grp = p.file.footer.kept.groups[p.at];
            const unpacked: u64 = if (parquet.keptMatchesCopied(r.plan, p.file.footer.kept.columns)) grp.kept_unpacked else 0;
            return .{ .known = .{ .rows = p.rows, .uncompressed_bytes = unpacked } };
        }
        return .none;
    }
    fn more(ctx: *const anyopaque, a: A, start: usize, len: usize) ![]const u8 {
        const object: *const store.Object = @ptrCast(@alignCast(ctx));
        return object.fetch(a, start, try a.alloc(u8, len));
    }
    /// Which pages its index leaves of a row group. That only spares something, so nobody hears of it if it fails.
    /// Only here is an index believed about which rows are in a page that nobody reads.
    fn choose(
        r: *Remote,
        brief: A,
        g: RowGroup,
        object: *const store.Object,
        looks: *chosen.Looks,
    ) ?*const chosen.Chosen {
        const a = r.arena.allocator();
        const some = (chosen.choose(a, brief, g, r.plan, r.cuts, object, looks) catch return null) orelse return null;
        const own = a.create(chosen.Chosen) catch return null;
        own.* = some;
        return own;
    }
    fn isDeciding(spans: []const parquet.Span, sp: parquet.Span) bool {
        for (spans) |gs| {
            if (gs.decides and sp.start >= gs.start and sp.start - gs.start +| sp.len <= gs.len) return true;
        }
        return false;
    }

    /// Choose stage-1 spans when a NaN check or selective filter can avoid fetching large payload columns.
    fn stageOf(
        r: *const Remote,
        a: A,
        g: RowGroup,
        wanted: []const parquet.Span,
        some: ?*const chosen.Chosen,
        object: *const store.Object,
    ) !?struct { spans: []const parquet.Span, stage: Stage } {
        if (r.plan.mode == .raw or g.passed != null or r.plan.first_rows != null) return null;
        if (r.plan.pruning != .full or r.plan.window.jobs == 0) return null;
        const size = sizeOf(wanted);
        if (nans.deciding(g.segment, r.cuts)) |id| {
            for (r.plan.columns, 0..) |slot, i| {
                if (!slot.reads(.of(@intCast(id)))) continue;
                const span = try g.chunk(r.plan, i, object.len) orelse continue;
                if (span.len == 0 or size -| span.len < fewest()) return null;
                counts.add(.column_first);
                return .{
                    .spans = try a.dupe(parquet.Span, &.{span}),
                    .stage = .{ .all = try touching(a, wanted), .kind = .{ .nan = id } },
                };
            }
        }
        if (r.plan.wanted != null) return null;
        if (r.plan.filter == null and r.cuts.len == 0 and r.plan.tests.len == 0) return null;
        for (r.cuts) |cut| if (cut == .positions) return null;
        // Skip filter_first if ColumnIndex already parted a deciding column; check for any payload OffsetIndex.
        var has_oi = false;
        for (r.plan.columns, 0..) |slot, i| {
            const sp = (try g.chunk(r.plan, i, object.len)) orelse continue;
            if (isDeciding(g.spans, sp)) {
                if (some) |s| if (s.chunks[i]) |c| if (c.parted) return null;
                continue;
            }
            if (has_oi) continue;
            const kept = object.kept orelse continue;
            const ch = g.rg.columns.items[(slot.physical() orelse continue).id.index()];
            const cm = ch.meta_data orelse continue;
            if ((g.meta.storedLevels(cm.leaf) orelse continue).max_rep > 0 and
                !writers.keepsListsWhole(g.meta.created_by)) continue;
            const off = std.math.cast(usize, ch.offset_index_offset orelse continue) orelse continue;
            const n = std.math.cast(usize, ch.offset_index_length orelse continue) orelse continue;
            has_oi = n > 0 and kept.endings.reaches(kept.ending, off, n);
        }
        var deciding: std.ArrayList(parquet.Span) = .empty;
        var payload: std.ArrayList(parquet.Span) = .empty;
        for (wanted) |span| {
            try (if (isDeciding(g.spans, span)) &deciding else &payload).append(a, span);
        }
        const dec_size = sizeOf(deciding.items);
        if (dec_size == 0 or dec_size *| 8 > sizeOf(payload.items)) return null;
        return .{
            .spans = try touching(a, deciding.items),
            .stage = .{
                .all = wanted,
                .kind = .{ .filter = .{ .payload = try touching(a, payload.items), .has_oi = has_oi } },
            },
        };
    }
    /// Ask for the dictionaries of the pieces from the `first`th on, which nobody has sent for yet, and let go of those
    /// that they rule out. That only spares something: if it fails, whoever reads a piece says what is the matter.
    fn askDictionaries(r: *Remote, first: usize, workers: usize) void {
        r.letGo(r.pieces[first..], workers) catch {};
    }
    fn letGo(r: *Remote, pieces: []Piece, workers: usize) !void {
        const window = r.plan.window;
        // With fixed sizes the memory that a query takes may not depend on what they say. And the first rows of a
        // source are those of its first row groups, whatever is in them.
        if (r.cuts.len == 0 or window.jobs == 0 or r.plan.first_rows != null) return;
        var arena: Arena = .init(r.memory());
        defer arena.deinit();
        const a = arena.allocator();
        const spares = try a.alloc([]usize, r.files.len);
        for (spares, r.files) |*all, *f| {
            all.* = try a.alloc(usize, f.footer.kept.groups.len);
            @memset(all.*, 0);
        }
        for (pieces) |*p| {
            if (p.state == .waiting and p.footer_says == .some) spares[p.path][p.at] = fullSize(p);
        }
        const ruled_out = try askBloom(r, a, r.memory(), r.free, .{
            .spares = spares,
            .enough = 8 *| r.transport.request,
            // Half of the window for the pages, at least 16 of them, and a quarter for those that are being opened.
            .room = window.bytes / 2,
            .largest = window.bytes / 32,
            .threads = std.math.clamp(workers, 1, 8),
        });
        for (pieces) |*p| if (p.state == .waiting and ruled_out.has(p.path, p.at)) {
            counts.add(.ruled_out_by_dictionary);
            p.by_dictionary = true;
            p.footer_says = .none;
            r.settle(p);
            p.state = .gone;
            p.spans = &.{};
            p.size = 0;
            p.decoded = 0;
            r.due -= 1;
        };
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
        if (n >= r.ahead and n <= r.last) r.openAhead(r.ahead);
        const p = &r.pieces[n];
        segments.count(p.footer_says, p.by_bloom, r.from_steps, id);
        if (id < r.from_steps.seen.len) {
            const seen = &r.from_steps.seen[id];
            if (p.by_dictionary) seen.dict_pruned += 1;
            // A local file's reader passes over the pages of such a one and counts their rows.
            if (p.chosen) |some| if (some.nothing()) {
                seen.scanned += p.rows;
            };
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
            r.lock.lockUncancelable(io);
            defer r.lock.unlock(io);
            const beside: parquet.Beside = .{ .stored = .{
                .refused = if (p.feeds) |f| f.refused(r.plan) else null,
                .largest = if (p.feeds) |f| f.largest(r.plan) else null,
            } };
            r.from_steps.fail(id, if (w.group) |g|
                parquet.placeIn(g, r.plan, w.tiles.most, err, p.path, p.at, beside)
            else
                parquet.placeOf(err, p.path, p.at));
            r.failedAt(n, err);
            r.changed(); // for whoever waits for a later one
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
        while (p.state == .deciding) r.change.waitUncancelable(io, &r.lock);
        if (fb.stop or w.from == p.rows or n > r.last) r.leave(w, p) else r.begin(p);
        // It may have become one that nobody needs while this worker waited.
        while (!r.closed) if (p.state == .deciding) {
            r.change.waitUncancelable(io, &r.lock);
        } else if (n > r.last) {
            r.leave(w, p);
            break;
        } else switch (p.state) {
            .gone, .leaving => break,
            .here => if (p.unsure != null) {
                r.begin(p);
                try r.decide(id, w, p, false);
                w.scratch.clear();
            } else if (r.lend(w, p) catch |err| again: {
                if (err != error.IndexDisagrees) return err;
                if (p.emitted) return err;
                r.fetchWhole(p);
                break :again null;
            }) |step| {
                if (step.next == .offer) p.emitted = true;
                step.count(r.from_steps, id);
                return step.next;
            },
            .failed => return p.err.?,
            .waiting, .coming => {
                if (n > r.failed.n) return r.failed.why;
                if (p.state == .coming and w.from == 0) if (r.readyUnsure(n)) |other| {
                    try r.decide(id, w, other, true);
                    w.scratch.clear();
                    if (other.unsure == null) continue;
                };
                if (r.claim(n)) |q| {
                    r.begin(p);
                    r.send(q);
                    continue;
                }
                r.begin(p);
                if (p.state != .waiting and p.state != .coming) continue;
                r.change.waitUncancelable(io, &r.lock);
            },
            .deciding => unreachable,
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
                r.work.signal(io);
                r.send(q);
            } else if (r.fed == 0 and (r.front > r.failed.n or
                r.unsure == 0 and (r.front == r.pieces.len or r.front > r.last)))
            {
                r.work.signal(io); // the next has nothing to do either
                return;
            } else r.work.waitUncancelable(io, &r.lock);
        }
    }
    const vtable: C.Reader.VTable = .{
        .segment = segment,
        .nextTile = next,
        .pump = pump,
        .until = until,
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

fn fullSize(p: *const Piece) usize {
    return if (p.unsure) |one| sizeOf(one.all) else p.size;
}

/// The same bytes, with one span for those that touch: `join` never sees what a piece wants after its first column.
fn touching(a: A, spans: []const parquet.Span) ![]const parquet.Span {
    var all: std.ArrayList(parquet.Span) = try .initCapacity(a, spans.len);
    for (spans) |span| {
        if (all.items.len > 0) {
            const last = &all.items[all.items.len - 1];
            if (last.start + last.len == span.start) {
                last.len += span.len;
                continue;
            }
        }
        all.appendAssumeCapacity(span);
    }
    return all.items;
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
fn join(r: *Remote, prof: ?*profile.Thread) !void {
    const planning = profile.Span.begin(prof);
    var scratch = Arena.init(r.memory());
    defer scratch.deinit();
    const a = scratch.allocator();
    const window = r.plan.window;
    var chunks: std.ArrayList(coalescer.Piece) = .empty;
    var wanted: u64 = 0;
    // To get rows by their places everything is asked for at once. If that is more than can be under way, whoever comes
    // last waits another round trip, so the smallest gaps are read along until it isn't.
    const at_once = for (r.cuts) |cut| {
        if (cut == .positions) break true;
    } else false;
    const gap = if (at_once) longestGap(1) else r.gap;
    for (r.pieces, 0..) |p, i| {
        if (p.state != .waiting or p.share != null) continue; // each column asks for its own pages
        wanted +|= p.size;
        for (p.spans) |span| try chunks.append(a, .{
            .object = p.path,
            .group = std.math.cast(u32, i) orelse return error.BadMetadata,
            .start = span.start,
            .end = span.start + span.len,
            .gap_cap = gap,
        });
    }
    const Joined = coalescer.PlannedSpan;
    // Each gap is judged by itself. How many ranges are left has no say: these are all of the query's, and they go out
    // as others come back, not in waves. What is read along takes room in the window, so it is never more than half.
    const enough = if (at_once) window.jobs else 1;
    const spans = try coalescer.coalesceDispatch(a, chunks.items, enough, wanted *| 2, window.bytes);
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
    if (planning.t == null) return;
    var requests: usize = 0;
    for (all) |span| requests += if (r.part == 0) 1 else @max(1, span.len / r.part);
    var gone: usize = 0;
    for (r.pieces) |p| gone += @intFromBool(p.state == .gone);
    planning.end(.plan_ranges, profile.args(.{ chunks.items.len, all.len, requests, wanted, r.pieces.len, gone }));
}

/// What is read of filters or dictionaries takes no more than the window that the row groups get later.
fn askBloom(r: *Remote, a: A, brief: A, room: usize, pages: ?bloom.Pages) !bloom.RuledOut {
    if (r.cuts.len == 0) return .{};
    const files = r.files;
    const t = r.transport;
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
        .transport = t,
        .objects = objects,
        .ends = ends,
        .brief = brief,
        // With fixed sizes the memory it takes may not depend on how requests overlap.
        .at_once = if (r.plan.window.jobs == 0) 1 else t.atOnce(),
        .window = r.plan.window.bytes,
        .request = t.request,
    };
    errdefer if (from.failed) |file| if (pages == null) r.from_steps.fail(0, .{ .file = file });
    return bloom.ask(a, brief, feet, r.plan, r.cuts, room, &from, pages);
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
    r.* = .{
        .arena = .init(lease.allocator),
        .transport = t,
        .plan = plan,
        .cuts = cuts,
        .copies = copies,
        .from_steps = lent,
        .free = lease.bytes,
        .gap = longestGap(plan.window.jobs),
        .least_gap = chosen.fewest(),
    };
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
    var looks_at_pages: chosen.Looks = .within(lease.bytes);
    var places: segments.Places = .{};
    for (files, paths, 0..) |*f, _, i| {
        errdefer if (lent.failed.len > 0 and lent.failed[0] == null) lent.fail(0, .{ .file = i });
        _ = brief_arena.reset(.free_all);
        const addr = snapshot.address(src, i);
        const pinned = snapshot.version(src, i);
        const seen = if (pinned != null) snapshot.file(src, i) else null;
        // With the footer at hand no request is due: each range asks for the footer's own version.
        if (seen) |one| {
            const its = try one.afar();
            f.object = try .open(t, addr, pinned.?, one.len, its.kept);
            const ids = try footers.wanted(brief, plan, cuts, its.meta);
            const ready = its.footer != null and its.footer.?.has(ids);
            const bytes: []const u8 = if (ready) &.{} else try learn.remoteBytes(ctx, lease.allocator, src, i);
            defer lease.allocator.free(bytes);
            f.footer = try footers.forOpen(a, lease.allocator, its, bytes, f.object.len, plan, cuts, src.trusted);
            f.footer_at = one.len - 8 - its.footer_len;
        } else {
            var end: store.End = try .fetch(t, lease.allocator, addr, lease.bytes / 8, pinned);
            defer end.deinit();
            end.trim();
            f.object = try .open(t, addr, try a.dupe(u8, end.version), end.len(), null);
            f.footer = try footers.forOpen(a, lease.allocator, null, end.footer(), end.len(), plan, cuts, src.trusted);
            f.footer_at = end.footerAt();
        }
    }
    r.files = files;
    const ruled_out = try askBloom(r, a, lease.allocator, lease.bytes, null);
    for (files, 0..) |*f, i| {
        errdefer if (lent.failed.len > 0 and lent.failed[0] == null) lent.fail(0, .{ .file = i });
        for (0..f.footer.kept.groups.len) |at| {
            _ = brief_arena.reset(.free_all);
            const n = pieces.items.len;
            const kept = f.footer.kept.groups[at];
            const rg_rows = kept.count() catch |err| {
                lent.fail(0, parquet.placeOf(err, i, at));
                return err;
            };
            const first = places.take(kept.rows);
            const elsewhere = (segments.Segment{ .n = n, .rows = rg_rows, .first = first }).isElsewhere(cuts);
            // If an entry is damaged, that is an error here too.
            const by_footer = if (elsewhere and kept.sound)
                null
            else
                f.footer.groupLeft(brief, at, n, f.object.len, plan, cuts) catch |err| {
                    lent.fail(0, parquet.placeOf(err, i, at));
                    return err;
                };
            const by_bloom = !elsewhere and by_footer != null and ruled_out.has(i, at);
            if (by_bloom) counts.add(.ruled_out_by_bloom);
            var left = if (elsewhere or by_bloom) null else by_footer;
            if (left) |*g| g.segment.first = first;
            const take = if (left != null) if (plan.first_rows) |limit| switch (limit) {
                .exact => |want| @min(rg_rows, want -| before),
                .about => rg_rows,
            } else rg_rows else rg_rows;
            const raw = if (left) |g| plan.mode == .raw and take == rg_rows and g.copyable(plan, cuts) else false;
            const some = if (left != null and take > 0) r.choose(brief, left.?, &f.object, &looks_at_pages) else null;
            const nothing = left == null or take == 0 or if (some) |one| one.nothing() else false;
            const all = if (left != null and take > 0) try left.?.beside(a, plan, cuts, f.object.len) else &.{};
            const wanted = if (some) |one| one.spans else all;
            const first_stage = if (nothing) null else try r.stageOf(a, left.?, wanted, some, &f.object);
            const spans = if (first_stage) |one| one.spans else wanted;
            const rg_grid = split.gridFor(split.readsList(plan, f.footer.meta), rg_rows, kept.kept_unpacked);
            try pieces.append(a, .{
                .file = f,
                .path = std.math.cast(u32, i) orelse return error.TooManyFiles,
                .at = at,
                .n = n,
                .first = first,
                .rows = take,
                .spans = spans,
                .size = sizeOf(spans),
                .chosen = some,
                .unsure = if (first_stage) |one| one.stage else null,
                .raw = raw,
                .footer_says = if (left == null) .none else if (left.?.passed != null) .every else .some,
                .by_bloom = by_bloom,
                // Copying a row group whole decodes nothing.
                .decoded = if (raw) 0 else if (left) |g| g.held(plan, @min(lease.rows, rg_grid)) else 0,
                .least = if (left) |g| (if (plan.window.part > 0) try feed.leastRoom(g, plan) else 0) else 0,
                .state = if (nothing) .gone else .waiting,
            });
            if (plan.best_first) |by|
                try looks.append(a, if (left) |g| try .at(a, by, src.schema, g.segment, cuts, .read) else .nothing);
            if (plan.reaches(before)) reached = n + 1;
            if (left != null) before +|= take;
            if (sufficient == null and plan.satisfied(before)) sufficient = n + 1;
        }
    }
    r.pieces = pieces.items[0..reached];
    if (plan.best_first) |by| if (try best.visits(a, by, src.schema, looks.items)) |visits| {
        r.pieces = try a.alloc(Piece, pieces.items.len);
        for (r.pieces, visits.order) |*p, n| p.* = pieces.items[n];
        r.visits = visits;
    };
    for (r.pieces) |p| {
        r.unsure += @intFromBool(p.unsure != null);
        r.due += @intFromBool(p.state == .waiting);
    }
    const promising_mark = if (r.visits) |visits| visits.promising else sufficient;
    if (promising_mark == null) r.askDictionaries(0, workers) else r.unasked = true;
    var filter_payload: usize = 0;
    for (r.pieces) |p| if (p.state == .waiting) if (p.unsure) |one| if (one.kind == .filter) {
        filter_payload +|= sizeOf(one.kind.filter.payload);
    };
    const min_spared = if (testing) filter_spared_here orelse C.least_spared else C.least_spared;
    var soon: usize = 0;
    for (r.pieces) |p| r.largest = @max(r.largest, p.decoded);
    const keeps_all = if (plan.wanted) |w| w.keeps_all else false;
    var prior_rows: usize = 0;
    for (r.pieces, 0..) |*p, n| {
        const rg_rows = p.file.footer.kept.groups[p.at].count() catch p.rows;
        if (n < sufficient orelse 0) {
            if (!keeps_all) {
                p.soon = .grow;
            } else {
                const want_rows = plan.wanted.?.rows;
                const need_rows = @min(p.rows, want_rows -| prior_rows);
                if (p.rows == 0 or need_rows >= rg_rows) {
                    p.soon = .no;
                } else {
                    const est: usize = @intCast((@as(u128, p.size) * need_rows + rg_rows - 1) / @max(1, rg_rows));
                    p.soon = .{ .fixed = @max(p.least, est) };
                }
            }
        } else if (p.rows < rg_rows and rg_rows > 0) {
            const est: usize = @intCast((@as(u128, p.size) * p.rows + rg_rows - 1) / rg_rows);
            p.soon = .{ .fixed = @max(p.least, est) };
        } else p.soon = .no;
        if (p.footer_says != .none) prior_rows +|= p.rows;
        if (p.state == .waiting) if (p.unsure) |one| {
            const unusable = one.kind == .filter and
                (filter_payload < min_spared or (r.due <= 1 and !one.kind.filter.has_oi));
            if (unusable or r.shareOf(p) != null) {
                r.settle(p);
                r.want(p, one.all);
            } else if (one.kind == .filter) counts.add(.filter_first);
        } else r.want(p, p.spans);
        if (n < promising_mark orelse r.pieces.len) soon +|= fullSize(p);
    }
    // A little that is wanted comes in smaller parts, so that all connections have a share in it.
    const window = r.plan.window;
    r.part = std.math.clamp(soon / @max(1, window.jobs), @min(least_part, window.part), window.part);
    try join(r, profile.threadOf(t.profiler, .main));
    r.workers = try a.alloc(Worker, workers);
    for (r.workers) |*w| w.* = .{
        .scratch = .of(lease.allocator, lease.bytes, workers),
        .tiles = .init(lease, workers, evaluator),
        .group_arena = .init(lease.allocator),
    };
    if (lent.lookups.len > 0) for (r.workers, lent.lookups) |*w, own| try w.tiles.lend(own, lent.before);
    const promising: ?C.Reader.Promising = if (promising_mark) |m| .{ .segments = m } else null;
    if (promising) |p| r.ahead = p.mark();
    const vtable = if (r.visits == null) &Remote.vtable else &Remote.best_first;
    return .{ .ctx = r, .vtable = vtable, .promising = promising, .rows = before, .pumps = r.pumps() };
}
