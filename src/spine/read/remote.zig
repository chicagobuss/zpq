//! Row groups from any store: fetched ahead under one window, paused and taken up again. What a store is, object.zig
//! says. Range admission is ordered. Completion is independent. A worker has the same claim path
//! as a pump, so no progress depends on a speculative task having started.
const std = @import("std");
const C = @import("../contract.zig");
const io = @import("../../core/blocking.zig").io;
const store = @import("object.zig");
const snapshot = @import("snapshot.zig");
const Group = @import("parquet.zig").Group;
const Strip = @import("strip.zig").Strip;
const schema = @import("../../core/schema.zig");
const Arena = std.heap.ArenaAllocator;
const Piece = struct {
    object: store.Object,
    group: Group,
    state: enum { pending, fetching, ready, borrowed, done } = .pending,
    skip: bool = false,
    bytes: []u8 = &.{},
    /// Set instead of `bytes` while a row group larger than the window is read. It has the window to itself.
    strip: ?*Strip = null,
    issued: usize = 0,
    active: usize = 0,
    err: ?anyerror = null,
    failed_at: usize = std.math.maxInt(usize),
};
const Job = struct { piece: *Piece, offset: usize, len: usize };
const Worker = struct { scratch: Arena, n: ?usize = null, from: usize = 0, len: usize = 0, borrowed: bool = false };
const State = struct {
    arena: Arena,
    workers: []Worker = &.{},
    pieces: []Piece = &.{},
    plan: C.ReadPlan,
    initial: C.Feedback,
    lock: std.Io.Mutex = .init,
    change: std.Io.Condition = .init,
    closed: bool = false,
    paused: bool = false,
    front: usize = 0,
    serial: bool = false,
    jobs: usize = 0,
    live: usize = 0,
    bytes: usize = 0,

    fn get(ctx: *anyopaque) *State {
        return @ptrCast(@alignCast(ctx));
    }
    fn deinit(ctx: *anyopaque) void {
        const r = get(ctx);
        const a = r.arena.child_allocator;
        for (r.pieces) |p| {
            a.free(p.bytes);
            if (p.strip) |s| s.deinit();
        }
        for (r.workers) |*w| w.scratch.deinit();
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
    fn pause(ctx: *anyopaque, on: bool) void {
        const r = get(ctx);
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        r.paused = on;
        if (!on) {
            // Joined. Keep the original validators, any deferred failure, and what has been fetched: it is
            // read next, in cursor order. A request that ran out of memory says nothing about the data.
            r.serial = true;
            for (r.pieces, 0..) |*p, i| if (p.err) |err| if (err == error.OutOfMemory) r.forget(i);
        }
        r.change.broadcast(io);
    }
    /// `again`: the segment may be entered once more, so what a strip has not handed out yet stays.
    fn giveBack(r: *State, w: *Worker, again: bool) void {
        if (w.borrowed) {
            const p = &r.pieces[w.n.?];
            if (again and p.strip != null) p.state = .ready else r.release(p);
            w.borrowed = false;
        }
        w.n = null;
    }
    fn segment(ctx: *anyopaque, id: usize, n: usize, row: u64) !bool {
        const r = get(ctx);
        const w = &r.workers[id];
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        if (r.paused) {
            _ = w.scratch.reset(.free_all);
            r.giveBack(w, true);
            return true;
        }
        if (w.borrowed) return error.UnreleasedTile;
        w.n = null;
        if (n >= r.pieces.len or r.closed) return false;
        w.n = n;
        if (row > r.pieces[n].group.rg.num_rows) return error.BadCursor;
        w.from = @intCast(row);
        if (r.serial) r.front = n;
        return true;
    }
    // All transitions except the transfer and decode run under lock. A canceled request
    // still owns both its slot and the target until the last writer returns.
    fn release(r: *State, p: *Piece) void {
        std.debug.assert(p.active == 0);
        if (p.strip) |s| {
            r.live -= 1;
            r.bytes -= r.plan.window.bytes;
            s.deinit();
            p.strip = null;
        }
        if (p.bytes.len != 0) {
            r.live -= 1;
            r.bytes -= p.bytes.len;
            r.arena.child_allocator.free(p.bytes);
            p.bytes = &.{};
        }
        p.state = .done;
        r.change.broadcast(io);
    }
    /// As if this piece had never been asked for.
    fn forget(r: *State, i: usize) void {
        const p = &r.pieces[i];
        r.release(p);
        r.front = @min(r.front, i);
        p.issued = 0;
        p.err = null;
        p.failed_at = std.math.maxInt(usize);
        p.state = .pending;
    }
    /// A row group that fits the window can be too large with its decoded values beside it. Then it is read in strips.
    fn divide(r: *State, p: *Piece) !bool {
        if (p.bytes.len == 0) return false;
        const s = try Strip.init(r.arena.child_allocator, p.object, p.group, r.plan);
        s.goal = p.bytes.len / 2;
        r.arena.child_allocator.free(p.bytes);
        r.bytes = r.bytes - p.bytes.len + r.plan.window.bytes;
        p.bytes = &.{};
        p.strip = s;
        return true;
    }
    /// Make room for the only worker left, at the price of asking again later. False if nothing was held for later.
    fn surrender(r: *State, n: usize) bool {
        var any = false;
        for (r.pieces, 0..) |*p, i| {
            if (i == n or (p.bytes.len == 0 and p.strip == null) or p.err != null) continue;
            if (p.state != .ready and p.state != .fetching) continue;
            r.forget(i);
            any = true;
        }
        return any;
    }
    fn narrow(r: *State, fb: C.Feedback) void {
        if (fb.cuts.len == 0) return;
        for (r.pieces) |*p| {
            if (p.state == .borrowed or p.state == .done or p.skip) continue;
            if (p.group.segment.judge(&.{fb.cuts}) != .none) continue;
            p.skip = true;
            if (p.active == 0) r.release(p);
        }
    }
    fn claim(r: *State, worker: ?usize) ?Job {
        const win = r.plan.window;
        const parallel = if (r.serial) 1 else @max(1, win.jobs);
        if (r.jobs >= parallel) return null;
        while (r.front < r.pieces.len) : (r.front += 1) {
            const i = r.front;
            const p = &r.pieces[i];
            if (p.state != .pending and p.state != .fetching) continue;
            if (p.skip or p.err != null) continue;
            const n = p.group.bytes.len;
            if (p.state == .fetching and p.issued == n) continue;
            if (worker) |w| if (i != w) return null;
            if (p.state == .pending) {
                if (n > win.bytes) {
                    // Only the worker that wants it reads it, once nothing else is held. Until then nothing passes it.
                    if (worker == null or r.live > 0) return null;
                    if (Strip.init(r.arena.child_allocator, p.object, p.group, r.plan)) |s| {
                        p.strip = s;
                        r.live += 1;
                        r.bytes += win.bytes;
                    } else |err| p.err = err;
                    p.state = .ready;
                    r.change.broadcast(io);
                    continue;
                }
                if (n == 0) {
                    p.state = .ready;
                    r.change.broadcast(io);
                    continue;
                }
                if (r.live >= win.segments or n > win.bytes - r.bytes) return null;
                p.bytes = r.arena.child_allocator.alloc(u8, n) catch |err| {
                    p.err = err;
                    p.state = .ready;
                    r.change.broadcast(io);
                    continue;
                };
                r.bytes += n;
                r.live += 1;
                p.state = .fetching;
            }
            // Even one remaining segment can use more than one range request.
            const split = r.serial or win.segments == 1 or n > win.bytes / 2;
            const size = if (split) (n - 1) / parallel + 1 else n;
            const j = Job{ .piece = p, .offset = p.issued, .len = @min(size, n - p.issued) };
            p.issued += j.len;
            if (p.issued == n) r.front += 1;
            p.active += 1;
            r.jobs += 1;
            r.change.broadcast(io);
            return j;
        }
        return null;
    }
    fn fetch(r: *State, j: Job) !void {
        var scratch = Arena.init(r.arena.child_allocator);
        defer scratch.deinit();
        const p = j.piece;
        _ = try p.object.fetch(scratch.allocator(), p.group.bytes.start + j.offset, p.bytes[j.offset..][0..j.len]);
    }
    fn transfer(r: *State, j: Job) void {
        r.lock.unlock(io);
        const result = r.fetch(j);
        r.lock.lockUncancelable(io);
        const p = j.piece;
        r.jobs -= 1;
        p.active -= 1;
        result catch |err| {
            if (j.offset < p.failed_at) {
                p.err = err;
                p.failed_at = j.offset;
            }
        };
        if (p.active == 0) {
            if (p.skip) r.release(p) else if (p.err != null or p.issued == p.bytes.len) p.state = .ready;
        }
        r.change.broadcast(io);
    }
    fn pump(ctx: *anyopaque) void {
        const r = get(ctx);
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        while (!r.closed and !r.paused and !r.serial) {
            if (r.claim(null)) |job| {
                r.transfer(job);
                continue;
            }
            if (r.front == r.pieces.len) return;
            r.change.waitUncancelable(io, &r.lock);
        }
    }
    fn next(ctx: *anyopaque, id: usize, fb: C.Feedback) !?C.Offer {
        const r = get(ctx);
        const w = &r.workers[id];
        _ = w.scratch.reset(.free_all);
        r.lock.lockUncancelable(io);
        defer r.lock.unlock(io);
        const n = w.n orelse return null;
        const p = &r.pieces[n];
        if (!fb.stop and !r.closed and !r.paused) r.narrow(fb);
        if (w.borrowed and p.strip != null and !fb.stop and !r.paused and !r.closed) {
            w.from += w.len;
            w.borrowed = false;
            p.state = .ready;
        }
        if (w.borrowed or r.paused or r.closed) {
            r.giveBack(w, !fb.stop);
            return null;
        }
        if (fb.stop or w.from == p.group.rg.num_rows) {
            p.skip = true;
            if (p.active == 0) r.release(p);
            w.n = null;
            return null;
        }
        while (!r.closed and !r.paused) {
            if (p.skip or p.state == .done) break;
            if (p.state == .ready) {
                if (p.err) |err| {
                    if (err != error.OutOfMemory or !r.serial or !r.surrender(n)) return err;
                    r.forget(n);
                    continue;
                }
                p.state = .borrowed;
                w.borrowed = true;
                r.lock.unlock(io);
                const cuts = [_][]const C.Cut{ r.initial.cuts, fb.cuts };
                const a = w.scratch.allocator();
                const offer = if (p.strip) |s|
                    s.offer(a, r.plan, w.from, &cuts)
                else
                    p.group.offer(a, r.plan, p.bytes, w.from, &cuts);
                r.lock.lockUncancelable(io);
                if (offer) |o| {
                    w.len = if (o == .tile) o.tile.len else 0;
                    return o;
                } else |err| {
                    // Nothing was handed out, so the piece can be decoded again.
                    p.state = .ready;
                    w.borrowed = false;
                    if (err != error.OutOfMemory or !r.serial) return err;
                    _ = w.scratch.reset(.free_all);
                    if (r.surrender(n)) continue;
                    if (p.strip) |s| {
                        if (s.shrink()) continue;
                    } else if (try r.divide(p)) continue;
                    return err;
                }
            }
            if (r.claim(w.n)) |job| {
                r.transfer(job);
                continue;
            }
            if (p.state == .ready or r.serial and r.surrender(n)) continue;
            if (r.serial) return error.OutOfMemory; // nobody is left to wait for
            r.change.waitUncancelable(io, &r.lock);
        }
        w.n = null;
        return null;
    }
};

pub fn open(ctx: ?*anyopaque, lease: C.Lease, src: C.Source, plan: C.ReadPlan, workers: usize, initial: C.Feedback) !C.Reader {
    const t = try store.Transport.of(ctx);
    if (plan.window.segments == 0) return error.WindowTooSmall;
    const r = try lease.allocator.create(State);
    r.* = .{ .arena = .init(lease.allocator), .plan = plan, .initial = initial, .closed = initial.stop };
    if (r.plan.window.bytes == 0) r.plan.window.bytes = lease.bytes;
    errdefer State.deinit(r);
    const a = r.arena.allocator();
    const paths = if (src.paths.len == 0) &[_][]const u8{src.name} else src.paths;
    var pieces: std.ArrayList(Piece) = .empty;
    for (paths, 0..) |path, i| {
        const pinned = snapshot.version(src, i);
        const kept = if (pinned != null) snapshot.file(src, i) else null;
        // With the footer at hand no request is due: each range asks for the footer's own version.
        const obj, const meta = if (kept) |f|
            .{ try store.Object.reopen(t, path, pinned.?, f.len), f.meta.? }
        else blk: {
            const meta = try a.create(schema.FileMetaData);
            break :blk .{ try store.Object.open(t, a, path, meta, pinned), meta };
        };
        for (meta.row_groups.items) |*rg| {
            const group = try Group.init(meta, pieces.items.len, rg, obj.len, plan);
            const skip = rg.num_rows == 0 or group.segment.judge(&.{initial.cuts}) == .none;
            try pieces.append(a, .{ .object = obj, .group = group, .state = if (skip) .done else .pending });
        }
    }
    r.pieces = pieces.items;
    r.workers = try a.alloc(Worker, workers);
    for (r.workers) |*w| w.* = .{ .scratch = .init(lease.allocator) };
    return .{ .ctx = r, .vtable = &.{ .segment = State.segment, .nextTile = State.next, .pump = State.pump, .pause = State.pause, .close = State.close, .deinit = State.deinit } };
}
