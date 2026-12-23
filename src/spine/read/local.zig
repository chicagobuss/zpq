const std = @import("std");
const C = @import("../contract.zig");
const fs = @import("../../local_fs.zig");
const parse = @import("../../core/scan/footers.zig").parseFooter;
const schema = @import("../../core/schema.zig");
const P = @import("parquet.zig");
const Batch = @import("csv.zig").Batch;
const Arena = std.heap.ArenaAllocator;
const File = struct { path: []const u8, map: fs.Mapped, meta: schema.FileMetaData, batches: ?[]const Batch = null };
const Piece = struct { file: *const File, group: P.Group = undefined, csv: ?Batch = null };
const Worker = struct {
    scratch: Arena,
    n: usize = 0,
    from: usize = 0,
    offered: bool = true,
};
const Local = struct {
    arena: Arena,
    files: []File = &.{},
    pieces: []Piece = &.{},
    workers: []Worker = &.{},
    plan: C.ReadPlan,
    initial: C.Feedback,
    paused: std.atomic.Value(bool) = .init(false),
    closed: std.atomic.Value(bool) = .init(false),

    fn get(ctx: *anyopaque) *Local {
        return @ptrCast(@alignCast(ctx));
    }
    fn segment(ctx: *anyopaque, id: usize, n: usize, row: u64) !bool {
        const r = get(ctx);
        if (r.paused.load(.acquire)) {
            _ = r.workers[id].scratch.reset(.free_all);
            r.workers[id].offered = true;
            return true;
        }
        if (n >= r.pieces.len or r.closed.load(.acquire)) return false;
        const w = &r.workers[id];
        const p = &r.pieces[n];
        if (p.csv) |b| {
            if (row > b.rows) return error.BadCursor;
        } else if (row > p.group.rg.num_rows) return error.BadCursor;
        w.n = n;
        w.from = @intCast(row);
        w.offered = false;
        return true;
    }
    fn next(ctx: *anyopaque, id: usize, fb: C.Feedback) !?C.Offer {
        const r = get(ctx);
        const w = &r.workers[id];
        _ = w.scratch.reset(.free_all);
        const done = w.offered;
        w.offered = true;
        if (fb.stop or done or r.closed.load(.acquire) or r.paused.load(.acquire)) return null;
        const p = &r.pieces[w.n];
        if (p.csv) |b| {
            if (w.from == b.rows) return null;
            try p.file.map.intact(p.file.path);
            return try b.offer(w.scratch.allocator(), r.plan, w.from);
        }
        const g = p.group;
        if (w.from == g.rg.num_rows or g.skip(r.plan.key, r.initial) or g.skip(r.plan.key, fb)) return null;
        try p.file.map.intact(p.file.path);
        const bytes = p.file.map.bytes[g.bytes.start..][0..g.bytes.len];
        return try g.offer(w.scratch.allocator(), r.plan, bytes, w.n, w.from, if (fb.text_keys != null) fb else r.initial);
    }
    fn pause(ctx: *anyopaque, on: bool) void {
        get(ctx).paused.store(on, .release);
    }
    fn close(ctx: *anyopaque) void {
        get(ctx).closed.store(true, .release);
    }
    fn deinit(ctx: *anyopaque) void {
        const r = get(ctx);
        const a = r.arena.child_allocator;
        for (r.workers) |*w| w.scratch.deinit();
        for (r.files) |f| f.map.unmap();
        r.arena.deinit();
        a.destroy(r);
    }
};

pub fn open(_: ?*anyopaque, lease: C.Lease, source: C.Source, plan: C.ReadPlan, workers: usize, initial: C.Feedback) !C.Reader {
    const r = try lease.allocator.create(Local);
    r.* = .{ .plan = plan, .arena = .init(lease.allocator), .initial = initial };
    errdefer Local.deinit(r);
    const a = r.arena.allocator();
    const paths = if (source.paths.len == 0) &[_][]const u8{source.name} else source.paths;
    const files = try a.alloc(File, paths.len);
    var total: usize = 0;
    for (files, paths, 0..) |*f, path, i| {
        f.batches = null;
        f.path = path;
        f.map = try fs.mapFile(path);
        r.files = files[0 .. i + 1];
        if (std.ascii.endsWithIgnoreCase(path, ".csv")) {
            f.batches = try Batch.split(a, f.map.bytes, source.schema);
            total += f.batches.?.len;
            continue;
        }
        f.meta = try parse(a, f.map.bytes);
        total += f.meta.row_groups.items.len;
    }
    r.pieces = try a.alloc(Piece, total);
    var i: usize = 0;
    for (files) |*f| {
        if (f.batches) |bs| {
            for (bs) |b| {
                r.pieces[i] = .{ .file = f, .csv = b };
                i += 1;
            }
            continue;
        }
        for (f.meta.row_groups.items) |*rg| {
            r.pieces[i] = .{ .file = f, .group = try P.Group.init(&f.meta, rg, f.map.bytes.len, plan) };
            i += 1;
        }
    }
    r.workers = try a.alloc(Worker, workers);
    for (r.workers) |*w| w.* = .{ .scratch = .init(lease.allocator) };
    return .{ .ctx = r, .vtable = &.{ .segment = Local.segment, .nextTile = Local.next, .pause = Local.pause, .close = Local.close, .deinit = Local.deinit } };
}
