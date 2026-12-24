const std = @import("std");
const C = @import("../contract.zig");
const host = @import("host.zig");
const fs = host.Fs;
const metadata = @import("../../core/parquet/metadata.zig");
const footers = @import("footer.zig");
const P = @import("parquet.zig");
const csv = @import("csv.zig");
const Diag = @import("../../core/diag.zig").Diag;
const segments = @import("cuts.zig");
const Segment = segments.Segment;
const tiles = @import("tiles.zig");
const snapshot = @import("snapshot.zig");
const counts = @import("counts.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const best = @import("best.zig");
const bloom = @import("bloom.zig");
const nans = @import("nans.zig");
const Coming = @import("coming.zig");
const Arena = std.heap.ArenaAllocator;

// Capture the identity of the mapping itself. Encoding fields as words avoids
// comparing struct padding or racing a second lookup of the path.
pub fn version(s: fs.Stamp) [40]u8 {
    return std.mem.toBytes([5]u64{ s.dev, s.ino, s.size, @bitCast(s.mtime_sec), s.mtime_nsec });
}

/// Map a file. If it was seen before, it has to be the same one.
pub fn map(path: []const u8, seen: ?[]const u8) !fs.Mapped {
    counts.add(.files_opened);
    const m = fs.mapFile(path) catch |err| {
        // Not every platform has all of these errors.
        if (seen != null) switch (@as(anyerror, err)) {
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
    errdefer m.unmap();
    if (seen) |v| if (!std.mem.eql(u8, v, &version(m.stamp))) return error.SourceChanged;
    return m;
}

/// Say what is wrong in a CSV file that couldn't be read to its end: it is read again up to there.
pub fn explainCsv(a: std.mem.Allocator, source: C.Source, at: C.Place, err: anyerror, diag: *Diag) void {
    const cfg = (snapshot.file(source, at.file) orelse return).csv orelse return;
    const file = map(if (source.paths.len == 0) source.name else source.paths[at.file], snapshot.version(source, at.file)) catch return;
    defer file.unmap();
    const failure = csv.firstFailure(a, file.bytes, source.schema, cfg, at.column) orelse return;
    const names = a.alloc([]const u8, source.schema.len) catch return;
    defer a.free(names);
    for (names, source.schema) |*name, field| name.* = field.name;
    @import("../../engine/csv_write.zig").explain(diag, err, &failure, names, cfg.strict);
}

/// The filters of a file that changed meanwhile say nothing, whatever they said.
fn askBloom(
    a: std.mem.Allocator,
    lease: C.Lease,
    files: []const File,
    plan: C.ReadPlan,
    cuts: []const C.Cut,
    lent: C.Lent,
) !bloom.RuledOut {
    if (cuts.len == 0) return .{};
    const feet = try lease.allocator.alloc(?*const footers.Footer, files.len);
    defer lease.allocator.free(feet);
    const bytes = try lease.allocator.alloc([]const u8, files.len);
    defer lease.allocator.free(bytes);
    for (files, feet, bytes) |*f, *foot, *all| {
        foot.* = if (f.csv == null) &f.footer else null;
        all.* = f.backing.slice();
    }
    var from: bloom.Local = .{ .files = bytes };
    const out = try bloom.ask(a, lease.allocator, feet, plan, cuts, lease.bytes, &from);
    if (out.asked) for (files, 0..) |*f, i| if (f.csv == null) f.backing.intact(f.path) catch |err| {
        lent.fail(0, .{ .file = i });
        return err;
    };
    return out;
}

const Backing = union(enum) {
    mapped: fs.Mapped,
    bytes: []const u8,

    fn slice(b: Backing) []const u8 {
        return switch (b) {
            .mapped => |m| m.bytes,
            .bytes => |s| s,
        };
    }
    fn intact(b: Backing, path: []const u8) !void {
        switch (b) {
            .mapped => |m| m.intact(path) catch return error.SourceChanged,
            .bytes => {},
        }
    }
    fn unmap(b: Backing) void {
        switch (b) {
            .mapped => |m| m.unmap(),
            .bytes => {},
        }
    }
};

const File = struct {
    path: []const u8,
    backing: Backing,
    footer: footers.Footer = undefined,
    /// Only of a CSV file.
    csv: ?csv.Reading = null,
};
/// Segment `n` of the source: row group `at` of its file, or a part of a CSV file.
const Piece = struct {
    file: *const File,
    n: usize,
    at: usize,
    csv: ?csv.Part = null,
    /// The position of its first row, if the rows before it are known and can be counted.
    first: ?i64 = null,
    /// The cuts leave no row, as far as its footer says, or a Bloom filter of its columns.
    nothing: bool = false,
    /// It was the Bloom filter.
    by_bloom: bool = false,
};
const Worker = struct {
    scratch: Scratch,
    piece: *const Piece = undefined,
    /// What its footer says of the segment, parsed for as long as it is here. Its arena is always emptied: one that is
    /// only reset may ask for more than anybody needs, which a limit then seems to need too.
    group_arena: Arena,
    group: P.RowGroup = undefined,
    segment: Segment = undefined,
    /// Where it is in a CSV file.
    records: csv.Records = undefined,
    /// The row its next tile begins with, and the rows in the tile it has.
    from: usize = 0,
    len: usize = 0,
    tiles: tiles.Tiles,
    /// Between segments, or through with one.
    idle: bool = true,
    /// Its tiles so far, those with rows left, and whether the kernel knows of all chunks.
    seen: usize = 0,
    left: usize = 0,
    told: bool = false,

    fn mostStay(w: *const Worker) bool {
        return 2 * w.left >= w.seen;
    }
    fn letGo(w: *Worker) void {
        w.scratch.clear();
        w.tiles.close();
        w.idle = true;
    }
    fn release(w: *Worker) void {
        w.scratch.release();
        w.tiles.release();
        _ = w.group_arena.reset(.free_all);
    }
};
const Local = struct {
    arena: Arena,
    files: []File = &.{},
    pieces: []Piece = &.{},
    workers: []Worker = &.{},
    plan: C.ReadPlan,
    cuts: []const C.Cut,
    /// See `parquet.mustCopy`.
    copies: bool,
    /// The most rows in a tile.
    rows: usize,
    /// If it goes best first.
    visits: ?best.Visits = null,
    lent: C.Lent,
    coming: Coming = .{},
    closed: std.atomic.Value(bool) = .init(false),

    fn get(ctx: *anyopaque) *Local {
        return @ptrCast(@alignCast(ctx));
    }
    fn segment(ctx: *anyopaque, id: usize, n: usize) !bool {
        const r = get(ctx);
        P.forgetPlace();
        return r.enter(id, n) catch |err| r.note(id, err);
    }
    fn next(ctx: *anyopaque, id: usize, fb: C.Feedback) !?C.Next {
        const r = get(ctx);
        return r.goOn(id, fb) catch |err| r.note(id, err);
    }
    /// Worker `id` failed in the piece that it is in.
    fn note(r: *Local, id: usize, err: anyerror) anyerror {
        const w = &r.workers[id];
        const p = w.piece;
        const file = r.origin(p.file).file;
        r.lent.fail(id, if (p.csv) |part| .{
            .file = file,
            .column = if (err == error.CsvTypeChanged or err == error.CsvPinnedType)
                p.file.csv.?.unfitColumn(r.arena.child_allocator, part)
            else
                null,
        } else if (w.idle)
            P.placeOf(err, file, p.at)
        else
            P.placeIn(w.group, r.plan, w.tiles.most, err, file, p.at, .nothing));
        return err;
    }
    fn enter(r: *Local, id: usize, n: usize) !bool {
        const w = &r.workers[id];
        w.letGo();
        if (n >= r.pieces.len or r.closed.load(.acquire)) {
            w.release();
            return false;
        }
        const p = &r.pieces[n];
        w.piece = p;
        if (p.nothing) {
            w.segment = .{ .n = p.n, .rows = 0 };
            if (p.csv == null) segments.count(.none, p.by_bloom, r.lent, id);
        } else if (p.csv) |part| {
            w.segment = .{ .n = p.n, .rows = part.rows };
            w.records = p.file.csv.?.records(part);
        } else {
            _ = w.group_arena.reset(.free_all);
            w.group = try p.file.footer.group(w.group_arena.allocator(), p.at, p.n, p.file.backing.slice().len, r.plan);
            w.group.segment.first = p.first;
            w.segment = w.group.segment;
            segments.count(if (w.group.passed != null) .every else .some, false, r.lent, id);
        }
        w.from = 0;
        w.len = 0;
        w.idle = false;
        w.seen = 0;
        w.left = 0;
        // Looking ahead costs the next row groups' footer entries, so it takes a sign that they aren't in memory.
        const again = r.coming.begin(n);
        var cold = again;
        if (p.csv == null and p.file.backing == .mapped) {
            const file = p.file.backing.mapped;
            w.told = r.coming.stays.load(.monotonic);
            if (!p.nothing) {
                if (r.coming.now(file, w.group.spans, true, again)) cold = true;
                if (w.told and r.coming.now(file, w.group.spans, false, again)) cold = true;
            }
            if (cold) r.tellAhead(w);
        } else w.told = true;
        if (p.csv == null and !p.nothing and w.group.passed == null and
            try nans.ruleOut(w.scratch.allocator(), w.segment, r.cuts, p.file.backing.slice()))
        {
            // That has to be true of the file that was opened.
            try p.file.backing.intact(p.file.path);
            counts.add(.ruled_out_by_nan);
            w.segment = .{ .n = p.n, .rows = 0 };
        }
        return true;
    }
    fn tellAhead(r: *Local, w: *Worker) void {
        const look = r.coming.look() orelse return;
        defer look.done();
        defer w.scratch.clear();
        while (look.segment()) |n| {
            const p = &r.pieces[n];
            if (p.nothing or p.csv != null or p.file.backing != .mapped) {
                look.pass();
                continue;
            }
            w.scratch.clear();
            const file = p.file.backing.mapped;
            // Whoever reads it says what is the matter with it.
            const g = p.file.footer.group(w.scratch.allocator(), p.at, p.n, file.bytes.len, r.plan) catch return;
            if (!look.tell(file, g.spans)) return;
        }
    }
    /// Rows are left in most tiles, so the chunks that are only wanted then are read to their end.
    fn count(r: *Local, w: *Worker, next_is: C.Next) void {
        w.seen += 1;
        w.left += @intFromBool(next_is == .offer);
        if (w.told or w.left < 2 or !w.mostStay()) return;
        w.told = true;
        _ = r.coming.now(w.piece.file.backing.mapped, w.group.spans, false, false);
    }
    fn goOn(r: *Local, id: usize, fb: C.Feedback) !?C.Next {
        const w = &r.workers[id];
        w.scratch.clear();
        if (w.idle) return null;
        const file = w.piece.file;
        const lent = w.len > 0;
        w.from += w.len;
        w.len = 0;
        const over = fb.stop or r.closed.load(.acquire) or w.from == w.segment.rows;
        if (over) {
            if (w.seen > 0) r.coming.stays.store(w.mostStay(), .monotonic);
            w.letGo();
            // The last offer may have lent the file's own bytes, and nobody checks them after this.
            if (lent) try file.backing.intact(file.path);
            return null;
        }
        try file.backing.intact(file.path);
        const step = try r.decode(w);
        // That these rows aren't wanted has to be true of the file that was opened. Nobody may ask for more.
        if (step.next == .passed) try file.backing.intact(file.path);
        w.len = step.rows;
        r.count(w, step.next);
        step.count(r.lent, id);
        return step.next;
    }
    fn decode(r: *Local, w: *Worker) !tiles.Step {
        const left = w.segment.rows - w.from;
        if (w.piece.file.csv) |*reading| {
            const offer = try reading.offer(w.scratch.allocator(), &w.records, w.from, left, r.rows, r.cuts);
            return .{ .next = .{ .offer = offer }, .rows = offer.tile.len };
        }
        const bytes = w.piece.file.backing.slice();
        const all: P.Parts = .{ .spans = &.{.{ .start = 0, .len = bytes.len }}, .bytes = bytes };
        if (r.plan.mode == .raw) {
            if (try w.group.whole(w.scratch.allocator(), r.plan, all, r.cuts, r.origin(w.piece.file))) |frame|
                return .{ .next = .{ .offer = frame }, .rows = left, .matched = left };
        }
        if (r.copies) return error.UnsupportedColumn;
        const from: tiles.From = .{ .parts = all };
        return w.tiles.offer(&w.scratch, w.group, from, r.plan, w.from, r.cuts);
    }
    fn origin(r: *const Local, file: *const File) P.Origin {
        const at = (@intFromPtr(file) - @intFromPtr(r.files.ptr)) / @sizeOf(File);
        return switch (file.backing) {
            .bytes => |bytes| .{ .file = at, .len = bytes.len },
            .mapped => |m| .{ .file = at, .len = m.bytes.len, .fd = m.fd, .stamp = .{
                .dev = m.stamp.dev,
                .ino = m.stamp.ino,
                .size = m.stamp.size,
                .mtime_sec = m.stamp.mtime_sec,
                .mtime_nsec = m.stamp.mtime_nsec,
            } },
        };
    }
    fn rest(ctx: *anyopaque, n: usize) C.Rest {
        return get(ctx).visits.?.rest(n);
    }
    fn close(ctx: *anyopaque) void {
        get(ctx).closed.store(true, .release);
    }
    const vtable: C.Reader.VTable = .{
        .segment = segment,
        .nextTile = next,
        .close = close,
        .deinit = deinit,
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
            w.scratch.deinit();
            w.tiles.deinit();
            w.group_arena.deinit();
        }
        for (r.files) |f| f.backing.unmap();
        r.arena.deinit();
        a.destroy(r);
    }
};

pub fn open(
    ctx: ?*anyopaque,
    lease: C.Lease,
    source: C.Source,
    plan: C.ReadPlan,
    workers: usize,
    cuts: []const C.Cut,
    evaluator: C.Evaluator,
    lent: C.Lent,
) !C.Reader {
    const copies = try P.mustCopy(source, plan);
    const r = try lease.allocator.create(Local);
    r.* = .{
        .copies = copies,
        .plan = plan,
        .arena = .init(lease.allocator),
        .cuts = cuts,
        .rows = lease.rows,
        .lent = lent,
    };
    errdefer Local.deinit(r);
    const a = r.arena.allocator();
    const paths = if (source.paths.len == 0) &[_][]const u8{source.name} else source.paths;
    const files = try a.alloc(File, paths.len);
    var total: usize = 0;
    for (files, paths, 0..) |*f, path, i| {
        errdefer lent.fail(0, .{ .file = i });
        f.csv = null;
        f.path = path;
        const snap = snapshot.file(source, i);
        if (snap != null and snap.?.whole != null) {
            f.backing = .{ .bytes = snap.?.whole.? };
        } else {
            f.backing = .{ .mapped = try map(path, snapshot.version(source, i)) };
        }
        r.files = files[0 .. i + 1];
        const bytes = f.backing.slice();
        const is_csv = if (snap) |s| s.csv != null else blk: {
            const fmt = if (ctx) |p| @as(*const host.Transport, @ptrCast(@alignCast(p))).input_format else .auto;
            break :blk @import("describe.zig").isCsv(path, bytes, fmt);
        };
        if (is_csv) {
            const cfg = if (snap) |s| s.csv.? else try csv.framed(a, lease.allocator, bytes, source.schema.len, .{});
            if (cfg.broken) |err| return err;
            f.csv = try .init(a, bytes, source.schema, cfg, plan);
            total += cfg.parts.?.len;
            continue;
        }
        f.footer = try footers.forOpen(a, lease.allocator, snap, metadata.footerOf(bytes), bytes.len, plan, cuts, source.trusted);
        total += f.footer.kept.groups.len;
    }
    const ruled_out = try askBloom(a, lease, files, plan, cuts, lent);
    r.pieces = try a.alloc(Piece, total);
    const by = if (source.schema.len > 0) plan.best_first else null;
    const looks = try a.alloc(best.Look, if (by == null) 0 else total);
    var group_arena: Arena = .init(lease.allocator);
    defer group_arena.deinit();
    var i: usize = 0;
    // The end of what is read, and how many rows there are up to it.
    var end: usize = 0;
    var before: usize = 0;
    // So many pieces, the first ones, may be enough for a LIMIT.
    var sufficient: ?usize = null;
    var places: segments.Places = .{};
    for (files, 0..) |*f, path| {
        if (f.csv) |reading| {
            places.next = null;
            for (reading.cfg.parts.?, 0..) |part, at| {
                // CSV has no footers to go by.
                const segment: Segment = .{ .n = i, .rows = part.rows };
                r.pieces[i] = .{ .file = f, .n = i, .at = at, .csv = part, .nothing = segment.judge(cuts) == .none };
                if (by) |one| looks[i] = try .at(a, one, source.schema, segment, cuts);
                i += 1;
                if (plan.reaches(before)) end = i;
                if (!r.pieces[i - 1].nothing) before +|= part.rows;
                if (sufficient == null and plan.satisfied(before)) sufficient = i;
            }
            continue;
        }
        for (0..f.footer.kept.groups.len) |at| {
            // Whoever reads it parses it. What is wrong with any that is read is said before the first row.
            _ = group_arena.reset(.free_all);
            const kept = f.footer.kept.groups[at];
            const rows = kept.count() catch |err| {
                lent.fail(0, P.placeOf(err, path, at));
                return err;
            };
            const first = places.take(kept.rows);
            const none = for (cuts) |cut| {
                if (cut == .positions and (Segment{ .n = i, .rows = rows, .first = first }).judge(&.{cut}) == .none) break true;
            } else false;
            // If an entry is damaged, that is an error here too.
            const by_footer = if (none and kept.sound) null else f.footer.ahead(group_arena.allocator(), at, i, f.backing.slice().len, plan, cuts) catch |err| {
                lent.fail(0, P.placeOf(err, path, at));
                return err;
            };
            const by_bloom = !none and by_footer != null and ruled_out.has(path, at);
            if (by_bloom) counts.add(.ruled_out_by_bloom);
            const left = if (none or by_bloom) null else by_footer;
            r.pieces[i] = .{ .file = f, .n = i, .at = at, .first = first, .nothing = left == null, .by_bloom = by_bloom };
            if (by) |one| looks[i] = if (left) |segment| try .at(a, one, source.schema, segment, cuts) else .nothing;
            i += 1;
            if (plan.reaches(before)) end = i;
            if (left) |segment| before +|= segment.rows;
            if (sufficient == null and plan.satisfied(before)) sufficient = i;
        }
    }
    r.pieces = r.pieces[0..end];
    if (by) |one| if (total > 0) {
        if (try best.visits(a, one, source.schema, looks)) |visits| {
            const pieces = try a.alloc(Piece, total);
            for (pieces, visits.order) |*p, n| p.* = r.pieces[n];
            r.pieces = pieces;
            r.visits = visits;
        }
    };
    r.coming = try .init(a, total, workers);
    const promising = if (r.visits) |visits| visits.promising else sufficient;
    r.coming.promising = promising orelse r.coming.promising;
    r.workers = try a.alloc(Worker, workers);
    for (r.workers) |*w| w.* = .{
        .scratch = .of(lease.allocator, lease.bytes, workers),
        .tiles = .init(lease, workers, evaluator),
        .group_arena = .init(lease.allocator),
    };
    if (lent.lookups.len > 0) for (r.workers, lent.lookups) |*w, own| try w.tiles.lend(own, lent.before);
    const vtable = if (r.visits == null) &Local.vtable else &Local.best_first;
    return .{ .ctx = r, .vtable = vtable, .promising = promising };
}
