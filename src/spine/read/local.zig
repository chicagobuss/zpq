const std = @import("std");
const C = @import("../contract.zig");
const fs = @import("../../local_fs.zig");
const parse = @import("../../core/scan/footers.zig").parseFooter;
const schema = @import("../../core/schema.zig");
const P = @import("parquet.zig");
const Batch = @import("csv.zig").Batch;
const Segment = @import("cuts.zig").Segment;
const snapshot = @import("snapshot.zig");
const Scratch = @import("scratch.zig").Scratch;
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
    from: usize = 0,
    offered: bool = true,
};
const Local = struct {
    arena: Arena,
    files: []File = &.{},
    pieces: []Piece = &.{},
    workers: []Worker = &.{},
    plan: C.ReadPlan,
    cuts: []const C.Cut,
    paused: std.atomic.Value(bool) = .init(false),
    closed: std.atomic.Value(bool) = .init(false),

    fn get(ctx: *anyopaque) *Local {
        return @ptrCast(@alignCast(ctx));
    }
    fn segment(ctx: *anyopaque, id: usize, n: usize, row: u64) !bool {
        const r = get(ctx);
        if (r.paused.load(.acquire)) {
            r.workers[id].scratch.clear();
            r.workers[id].offered = true;
            return true;
        }
        if (n >= r.pieces.len or r.closed.load(.acquire)) return false;
        const w = &r.workers[id];
        const p = &r.pieces[n];
        if (row > p.segment.rows) return error.BadCursor;
        w.n = n;
        w.from = @intCast(row);
        w.offered = false;
        return true;
    }
    fn next(ctx: *anyopaque, id: usize, fb: C.Feedback) !?C.Offer {
        const r = get(ctx);
        const w = &r.workers[id];
        w.scratch.clear();
        const done = w.offered;
        w.offered = true;
        if (fb.stop or done or r.closed.load(.acquire) or r.paused.load(.acquire)) return null;
        const p = &r.pieces[w.n];
        if (w.from == p.segment.rows) return null;
        if (p.segment.judge(r.cuts) == .none) return null;
        try p.file.map.intact(p.file.path);
        const a = w.scratch.allocator();
        if (p.csv) |b| return try b.offer(a, r.plan, w.from, r.cuts);
        const parts = try a.alloc([]const u8, p.group.spans.len);
        for (parts, p.group.spans) |*part, span| part.* = p.file.map.bytes[span.start..][0..span.len];
        return try p.group.offer(a, r.plan, parts, w.from, r.cuts);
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

pub fn open(_: ?*anyopaque, lease: C.Lease, source: C.Source, plan: C.ReadPlan, workers: usize, cuts: []const C.Cut) !C.Reader {
    const r = try lease.allocator.create(Local);
    r.* = .{ .plan = plan, .arena = .init(lease.allocator), .cuts = cuts };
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
        if (std.ascii.endsWithIgnoreCase(path, ".csv")) {
            f.batches = try Batch.split(a, f.map.bytes, source.schema);
            total += f.batches.?.len;
            continue;
        }
        f.meta = if (snapshot.file(source, i)) |kept| kept.meta.? else blk: {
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
    r.workers = try a.alloc(Worker, workers);
    for (r.workers) |*w| w.* = .{ .scratch = .init(lease.allocator) };
    return .{ .ctx = r, .vtable = &.{ .segment = Local.segment, .nextTile = Local.next, .pause = Local.pause, .close = Local.close, .deinit = Local.deinit } };
}
