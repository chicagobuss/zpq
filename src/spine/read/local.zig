const std = @import("std");
const C = @import("../contract.zig");
const fs = @import("../../local_fs.zig");
const parse = @import("../../core/scan/footers.zig").parseFooter;
const schema = @import("../../core/schema.zig");
const P = @import("parquet.zig");
const Batch = @import("csv.zig").Batch;
const Segment = @import("cuts.zig").Segment;
const Strip = @import("strip.zig").Strip;
const snapshot = @import("snapshot.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const best = @import("best.zig");
const Arena = std.heap.ArenaAllocator;

// Capture the identity of the mapping itself. Encoding fields as words avoids
// comparing struct padding or racing a second lookup of the path.
pub fn version(s: fs.Stamp) [40]u8 {
    return std.mem.toBytes([5]u64{ s.dev, s.ino, s.size, @bitCast(s.mtime_sec), s.mtime_nsec });
}

const File = struct {
    path: []const u8,
    map: fs.Mapped,
    meta: *const schema.FileMetaData = undefined,
    batches: ?[]const Batch = null,
};
const Piece = struct { file: *const File, segment: Segment, group: P.RowGroup = undefined, csv: ?Batch = null };
const Worker = struct {
    scratch: Scratch,
    n: usize = 0,
    /// The row its next tile begins with, and the rows in the tile it has.
    from: usize = 0,
    len: usize = 0,
    /// Set while it reads a row group too large to decode at once.
    strip: ?*Strip = null,
    /// See `C.Reader.need`.
    need: usize = 0,
    /// Between segments, or through with one.
    idle: bool = true,

    fn letGo(w: *Worker) void {
        w.scratch.clear();
        if (w.strip) |s| s.deinit();
        w.strip = null;
        w.idle = true;
    }
};
const Local = struct {
    arena: Arena,
    files: []File = &.{},
    pieces: []Piece = &.{},
    workers: []Worker = &.{},
    plan: C.ReadPlan,
    cuts: []const C.Cut,
    /// If it goes best first.
    visits: ?best.Visits = null,
    /// What a worker may expect to have for its tile.
    share: usize,
    paused: std.atomic.Value(bool) = .init(false),
    /// After a pause the driver runs one worker at a time.
    alone: std.atomic.Value(bool) = .init(false),
    closed: std.atomic.Value(bool) = .init(false),

    fn get(ctx: *anyopaque) *Local {
        return @ptrCast(@alignCast(ctx));
    }
    fn segment(ctx: *anyopaque, id: usize, n: usize, row: u64) !bool {
        const r = get(ctx);
        const w = &r.workers[id];
        w.letGo();
        const paused = r.paused.load(.acquire);
        if (paused or n >= r.pieces.len or r.closed.load(.acquire)) {
            w.scratch.release();
            return paused;
        }
        const p = &r.pieces[n];
        if (row > p.segment.rows) return error.BadCursor;
        w.n = n;
        w.from = @intCast(row);
        w.len = 0;
        w.idle = false;
        return true;
    }
    fn next(ctx: *anyopaque, id: usize, fb: C.Feedback) !?C.Offer {
        const r = get(ctx);
        const w = &r.workers[id];
        w.scratch.clear();
        if (w.idle) return null;
        w.from += w.len;
        w.len = 0;
        const p = &r.pieces[w.n];
        if (!fb.stop) w.need = 0;
        if (fb.stop or r.closed.load(.acquire) or r.paused.load(.acquire) or
            w.from == p.segment.rows or p.segment.judge(r.cuts) == .none)
        {
            w.letGo();
            if (r.paused.load(.acquire)) w.scratch.release();
            return null;
        }
        try p.file.map.intact(p.file.path);
        const offer = try r.decode(w, p);
        w.len = if (offer == .tile) offer.tile.len else p.segment.rows - w.from;
        return offer;
    }
    fn decode(r: *Local, w: *Worker, p: *const Piece) !C.Offer {
        const a = w.scratch.allocator();
        if (p.csv) |b| return b.offer(a, r.plan, w.from, r.cuts);
        // Copying a row group whole decodes nothing.
        if (w.strip == null and r.plan.mode != .raw and p.group.decoded(r.plan) > r.share) {
            w.strip = try r.strips(p, r.share);
        }
        while (true) {
            const offer = if (w.strip) |s| s.offer(a, r.plan, w.from, r.cuts) else whole: {
                const parts = try a.alloc([]const u8, p.group.spans.len);
                for (parts, p.group.spans) |*part, span| part.* = p.file.map.bytes[span.start..][0..span.len];
                break :whole p.group.offer(a, r.plan, parts, w.from, r.cuts);
            };
            return offer catch |err| {
                if (err != error.OutOfMemory or !r.alone.load(.acquire)) return err;
                w.scratch.release();
                if (w.strip) |s| {
                    if (!s.shrink(w.from)) {
                        w.need = s.need(w.from);
                        return err;
                    }
                } else w.strip = try r.strips(p, p.group.decoded(r.plan) / 2);
                continue;
            };
        }
    }
    fn strips(r: *Local, p: *const Piece, room: usize) !*Strip {
        return .init(r.arena.child_allocator, .{ .mapped = p.file.map.bytes }, p.group, r.plan, room);
    }
    fn rest(ctx: *anyopaque, n: usize) C.Rest {
        return get(ctx).visits.?.rest(n);
    }
    fn need(ctx: *anyopaque, id: usize) usize {
        return get(ctx).workers[id].need;
    }
    fn pause(ctx: *anyopaque, on: bool) void {
        const r = get(ctx);
        if (!on) {
            r.alone.store(true, .release);
            // From here on nothing is kept that isn't in use.
            for (r.workers) |*w| w.scratch.most = 0;
        }
        r.paused.store(on, .release);
    }
    fn close(ctx: *anyopaque) void {
        get(ctx).closed.store(true, .release);
    }
    const vtable: C.Reader.VTable = .{
        .segment = segment,
        .nextTile = next,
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
    fn deinit(ctx: *anyopaque) void {
        const r = get(ctx);
        const a = r.arena.child_allocator;
        for (r.workers) |*w| {
            w.letGo();
            w.scratch.deinit();
        }
        for (r.files) |f| f.map.unmap();
        r.arena.deinit();
        a.destroy(r);
    }
};

pub fn open(ctx: ?*anyopaque, lease: C.Lease, source: C.Source, plan: C.ReadPlan, workers: usize, cuts: []const C.Cut) !C.Reader {
    const r = try lease.allocator.create(Local);
    r.* = .{
        .plan = plan,
        .arena = .init(lease.allocator),
        .cuts = cuts,
        // Half of it. The other half is for what the steps after this one keep.
        .share = lease.bytes / 2 / @max(1, workers),
    };
    errdefer Local.deinit(r);
    const a = r.arena.allocator();
    const paths = if (source.paths.len == 0) &[_][]const u8{source.name} else source.paths;
    const files = try a.alloc(File, paths.len);
    var total: usize = 0;
    for (files, paths, 0..) |*f, path, i| {
        f.batches = null;
        f.path = path;
        const expected = snapshot.version(source, i);
        f.map = fs.mapFile(path) catch |err| {
            if (expected != null) switch (err) {
                error.FileNotFound,
                error.EmptyFile,
                error.InputChanged,
                error.NotAFile,
                error.NotDir,
                => return error.SourceChanged,
                else => {},
            };
            return err;
        };
        r.files = files[0 .. i + 1];
        if (expected) |v| if (!std.mem.eql(u8, v, &version(f.map.stamp))) return error.SourceChanged;
        const snap = snapshot.file(source, i);
        const is_csv = if (snap) |s| s.csv != null else blk: {
            const fmt = if (ctx) |p| @as(*const @import("object.zig").Transport, @ptrCast(@alignCast(p))).input_format else .auto;
            break :blk @import("describe.zig").isCsv(path, fmt);
        };
        if (is_csv) {
            const cfg: snapshot.CsvConfig = if (snap) |s| s.csv.? else .{};
            f.batches = try Batch.splitWith(a, f.map.bytes, source.schema, cfg);
            total += f.batches.?.len;
            continue;
        }
        f.meta = if (snap) |kept| kept.meta.? else blk: {
            const meta = try a.create(schema.FileMetaData);
            meta.* = try parse(a, f.map.bytes);
            break :blk meta;
        };
        total += f.meta.row_groups.items.len;
    }
    r.pieces = try a.alloc(Piece, total);
    var i: usize = 0;
    for (files) |*f| {
        if (f.batches) |bs| {
            for (bs) |b| {
                r.pieces[i] = .{ .file = f, .csv = b, .segment = .{ .n = i, .rows = b.rows } };
                i += 1;
            }
            continue;
        }
        for (f.meta.row_groups.items) |*rg| {
            const g = try P.RowGroup.init(a, f.meta, i, rg, f.map.bytes.len, plan);
            r.pieces[i] = .{ .file = f, .group = g, .segment = g.segment };
            i += 1;
        }
    }
    // CSV has no footers to go by.
    if (plan.best_first) |by| if (total > 0 and source.schema.len > 0) {
        const segments = try a.alloc(Segment, total);
        for (segments, r.pieces) |*s, p| s.* = p.segment;
        if (try best.visits(a, by, source.schema, segments, cuts)) |visits| {
            const pieces = try a.alloc(Piece, total);
            for (pieces, visits.order) |*p, n| p.* = r.pieces[n];
            r.pieces = pieces;
            r.visits = visits;
        }
    };
    r.workers = try a.alloc(Worker, workers);
    for (r.workers) |*w| w.* = .{ .scratch = .of(lease.allocator, lease.bytes, workers) };
    const visits = r.visits orelse return .{ .ctx = r, .vtable = &Local.vtable };
    return .{ .ctx = r, .vtable = &Local.best_first, .promising = visits.promising };
}
