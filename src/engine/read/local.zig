const std = @import("std");
const builtin = @import("builtin");
const C = @import("../contract.zig");
const host = @import("host.zig");
const fs = host.Fs;
const metadata = @import("../../core/parquet/metadata.zig");
const footers = @import("footer.zig");
const frame = @import("../../core/parquet/frame.zig");
const P = @import("parquet.zig");
const csv = @import("csv.zig");
const Diag = @import("../../core/diag.zig").Diag;
const segments = @import("cuts.zig");
const Segment = segments.Segment;
const tiles = @import("tiles.zig");
const page_index = @import("pages.zig");
const fast = @import("../../core/writer/fastpath.zig");
const split = @import("split.zig");
const snapshot = @import("snapshot.zig");
const counts = @import("counts.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const best = @import("best.zig");
const bloom = @import("bloom.zig");
const nans = @import("nans.zig");
const Coming = @import("readahead.zig");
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
    const cfg = switch ((snapshot.file(source, at.file) orelse return).format) {
        .csv => |cfg| cfg,
        .parquet => return,
    };
    const file = map(if (source.paths.len == 0) source.name else source.paths[at.file], snapshot.version(source, at.file)) catch return;
    defer file.unmap();
    const failure = csv.firstFailure(a, file.bytes, source.schema, cfg, at.column) orelse return;
    const names = a.alloc([]const u8, source.schema.len) catch return;
    defer a.free(names);
    for (names, source.schema) |*name, field| name.* = field.name;
    @import("../../core/csv/plan.zig").explain(diag, err, &failure, names, cfg.strict);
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
        foot.* = switch (f.format) {
            .parquet => |*footer| footer,
            .csv => null,
        };
        all.* = f.backing.slice();
    }
    var from: bloom.Local = .{ .files = bytes };
    const out = try bloom.ask(a, lease.allocator, feet, plan, cuts, lease.bytes, &from, null);
    if (out.asked) for (files, 0..) |*f, i| switch (f.format) {
        .parquet => f.backing.intact(f.path) catch |err| {
            lent.fail(0, .{ .file = i });
            return err;
        },
        .csv => {},
    };
    return out;
}

const Backing = union(enum) {
    mapped: fs.Mapped,
    bytes: []const u8,
    /// Nothing of it is read, because its footer is known and leaves nothing to read. This is its length.
    unopened: usize,

    fn slice(b: Backing) []const u8 {
        return switch (b) {
            .mapped => |m| m.bytes,
            .bytes => |s| s,
            .unopened => &.{},
        };
    }
    fn len(b: Backing) usize {
        return if (b == .unopened) b.unopened else b.slice().len;
    }
    fn intact(b: Backing, path: []const u8) !void {
        counts.add(.asked_if_intact);
        switch (b) {
            .mapped => |m| m.intact(path) catch return error.SourceChanged,
            .bytes, .unopened => {},
        }
    }
    fn unmap(b: Backing) void {
        switch (b) {
            .mapped => |m| m.unmap(),
            .bytes, .unopened => {},
        }
    }
};

const File = struct {
    path: []const u8,
    backing: Backing,
    format: union(snapshot.Kind) { parquet: footers.Footer, csv: csv.Reading },
};
/// Segment `n` of the source.
const Piece = struct {
    file: *const File,
    n: usize,
    /// The cuts leave no row, as far as is known before any of it is read.
    nothing: bool,
    /// Of the file's own format.
    format: union(snapshot.Kind) { parquet: Group, csv: Lines },

    /// A row group, or some of its rows.
    const Group = struct {
        footer: *const footers.Footer,
        at: usize,
        /// The position of its first row, if the rows before that are known and can be counted.
        first: ?i64 = null,
        /// It was a Bloom filter that said that the cuts leave no row.
        by_bloom: bool = false,
        /// If this is one of several pieces of it.
        part: ?Part = null,

        /// How many of the row group's rows are the piece's own.
        fn rows(g: Group) !usize {
            const all = try g.footer.kept.groups[g.at].count();
            return if (g.part) |part| (part.to orelse all) - part.from else all;
        }

        /// Whether the row group began in an earlier piece.
        fn goesOn(g: Group) bool {
            return if (g.part) |part| part.from > 0 else false;
        }
    };

    /// A part of a CSV file.
    const Lines = struct { reading: *const csv.Reading, part: csv.Part };

    const Part = struct {
        from: usize,
        /// Null for the last one.
        to: ?usize,
        /// How many pieces of it come before this one.
        nth: usize,
        all: *All,
    };

    /// What the pieces of a row group share.
    const All = struct {
        /// What whoever is in one of them has found of the whole row group.
        found: std.atomic.Value(Found) = .init(.nothing_yet),
        /// How many of them somebody has still to come to the end of.
        open: std.atomic.Value(usize),
        tally: Tally = .{},
    };

    /// How many rows of a row group have been looked at so far, and how many of them were in tiles with rows that are
    /// wanted.
    const Tally = struct {
        seen: std.atomic.Value(usize) = .init(0),
        left: std.atomic.Value(usize) = .init(0),

        fn mostStay(t: *const Tally) bool {
            return 2 * t.left.load(.monotonic) >= t.seen.load(.monotonic);
        }
    };

    /// No row of a row group is wanted, says its dictionary: `ruled_out` before any was looked at, which doesn't count
    /// as scanned, or as soon as the WHERE was worked out for all that is in it.
    const Found = enum(u8) { nothing_yet, ruled_out, none_passes };
};
const Worker = struct {
    scratch: Scratch,
    piece: *const Piece = undefined,
    /// The first piece of its row group, by which `Coming` knows all of it.
    first: usize = undefined,
    /// What its footer says of the segment, parsed for as long as it is here. Its arena is always emptied: one that is
    /// only reset may ask for more than anybody needs, which a limit then seems to need too.
    group_arena: Arena,
    group: P.RowGroup = undefined,
    segment: Segment = undefined,
    /// Where it is in a CSV file.
    records: csv.Records = undefined,
    /// The row its next tile begins with, the rows in the tile it has, and where the segment ends. These are rows of
    /// the row group.
    from: usize = 0,
    len: usize = 0,
    to: usize = 0,
    tiles: tiles.Tiles,
    /// Between segments, or through with one.
    idle: bool = true,
    /// The row from which on to hand out once more what its rows can have.
    offers: usize = 0,
    /// Of a row group that is one piece, or a part of a CSV file.
    tally: Piece.Tally = .{},
    /// Whether the kernel knows of all chunks.
    told: bool = false,
    /// Whether the kernel knows only of dictionaries yet, and of nothing else before one of them has left the row group.
    asks: bool = false,
    home: *Local,
    /// Windows overlapped `ReadFile` state so scanned chunks avoid faulting into the mapping's working set.
    /// Zero-sized outside Windows so other targets carry no extra fields and never touch `fs.fd_t`.
    win: WinRead = .{},

    const WinRead = if (builtin.os.tag == .windows) struct {
        event: ?fs.fd_t = null,
        buf: std.ArrayList(u8) = .empty,
        spans: []const P.Span = &.{},
        all: bool = false,
    } else struct {};

    fn parts(w: *const Worker, bytes: []const u8) P.Parts {
        return if (comptime builtin.os.tag == .windows)
            .{ .spans = w.win.spans, .bytes = w.win.buf.items, .fallback = bytes }
        else
            .{ .spans = &.{}, .bytes = &.{}, .fallback = bytes };
    }
    fn allRead(w: *const Worker) bool {
        return if (comptime builtin.os.tag == .windows) w.win.all else false;
    }

    /// The dictionaries haven't ruled out the row group.
    fn isLeft(ctx: *anyopaque) void {
        const w: *Worker = @ptrCast(@alignCast(ctx));
        if (comptime builtin.os.tag == .windows) w.home.coming.leaves.store(true, .monotonic);
        if (!w.asks) return;
        w.asks = false;
        const c = &w.home.coming;
        c.leaves.store(true, .monotonic);
        w.told = c.stays.load(.monotonic);
        const file = w.piece.file.backing.mapped;
        _ = c.now(w.first, file, w.group.spans, .deciding, false);
        if (w.told) _ = c.now(w.first, file, w.group.spans, .others, false);
    }
    /// A tile has rows that are wanted, and is about to read the columns that only those need. The kernel is told of
    /// these chunks to their end if most tiles so far had some, or if it takes longer to wait for the disk at each tile
    /// that will have some.
    fn passes(ctx: *anyopaque) void {
        const w: *Worker = @ptrCast(@alignCast(ctx));
        if (w.told) return;
        const before = w.tallyOf().left.load(.monotonic);
        const left = before + w.tiles.most;
        const seen = w.tallyOf().seen.load(.monotonic) + w.tiles.most;
        const rows = w.group.segment.rows;
        // In a large row group one tile says little about the others.
        if (before == 0 and rows > few_tiles * C.Lease.most_rows) return;
        if (2 * left >= seen) {
            // One tile is too little to go by for the row groups that follow.
            if (before > 0) w.home.coming.stays.store(true, .monotonic);
        } else {
            var bytes: usize = 0;
            for (w.group.spans) |span| bytes +|= if (span.decides) 0 else span.len;
            const waits = left / w.tiles.most *| rows / seen;
            if (waits *| each_wait < bytes) return;
        }
        w.told = true;
        _ = w.home.coming.now(w.first, w.piece.file.backing.mapped, w.group.spans, .others, false);
    }
    /// About what a disk reads while somebody waits for a page of it.
    const each_wait = 1 << 20;
    const few_tiles = 16;
    fn tallyOf(w: *Worker) *Piece.Tally {
        return switch (w.piece.format) {
            .parquet => |*g| if (g.part) |part| &part.all.tally else &w.tally,
            .csv => &w.tally,
        };
    }
    fn letGo(w: *Worker) void {
        w.scratch.clear();
        w.tiles.close();
        if (comptime builtin.os.tag == .windows) {
            w.win.spans = &.{};
            w.win.all = false;
        }
        w.idle = true;
    }
    /// Whether its readers are just where `g` begins, since it has read the piece before.
    fn isAt(w: *const Worker, g: *const Piece.Group) bool {
        const part = g.part orelse return false;
        const at = w.tiles.at orelse return false;
        return part.from > 0 and at == part.from and switch (w.piece.format) {
            .parquet => |*before| before.footer == g.footer and before.at == g.at,
            .csv => false,
        };
    }
    /// It has a new piece, of which it hands out rows `from` to `to`.
    fn begin(w: *Worker, segment: Segment, from: usize, to: usize) void {
        w.segment = segment;
        w.from = from;
        w.to = to;
        w.len = 0;
        w.offers = 0;
        w.idle = false;
        w.tally = .{};
    }
    fn release(w: *Worker) void {
        w.scratch.release();
        w.tiles.release();
        if (comptime builtin.os.tag == .windows) w.win.buf.clearAndFree(w.home.arena.child_allocator);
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
    lease_bytes: usize,
    /// If it goes best first.
    visits: ?best.Visits = null,
    lent: C.Lent,
    /// See `C.Reader`.
    groups_before: []const u64 = &.{},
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
    fn note(r: *Local, id: usize, why: anyerror) anyerror {
        const w = &r.workers[id];
        const p = w.piece;
        // Pages that were cut off or written over look damaged. Then what is the matter is that somebody changed them.
        const err = switch (why) {
            error.OutOfMemory, error.Canceled => why,
            else => if (p.file.backing.intact(p.file.path)) why else |changed| changed,
        };
        const file = r.origin(p.file).file;
        r.lent.fail(id, switch (p.format) {
            .parquet => |g| if (w.idle)
                P.placeOf(err, file, g.at)
            else
                P.placeIn(w.group, r.plan, w.tiles.most, err, file, g.at, .nothing),
            .csv => |lines| .{
                .file = file,
                .column = if (err == error.CsvTypeChanged or err == error.CsvPinnedType)
                    lines.reading.unfitColumn(r.arena.child_allocator, lines.part)
                else
                    null,
            },
        });
        return err;
    }
    fn enter(r: *Local, id: usize, n: usize) !bool {
        const w = &r.workers[id];
        if (n >= r.pieces.len or r.closed.load(.acquire)) {
            w.letGo();
            w.release();
            return false;
        }
        const p = &r.pieces[n];
        const g = switch (p.format) {
            .parquet => |*g| g,
            .csv => |lines| {
                w.letGo();
                w.piece = p;
                const rows = if (p.nothing) 0 else lines.part.rows;
                w.records = lines.reading.records(lines.part);
                w.begin(.{ .n = p.n, .rows = rows }, 0, rows);
                w.told = true;
                _ = r.coming.begin(n);
                return true;
            },
        };
        const stays = w.isAt(g);
        if (!stays) w.letGo();
        w.piece = p;
        const found: Piece.Found = if (g.part) |part| part.all.found.load(.acquire) else .nothing_yet;
        const nothing = p.nothing or found != .nothing_yet;
        if (nothing) {
            w.letGo();
            // What has been ruled out since is counted by whoever found it.
            if (p.nothing) segments.count(.none, g.by_bloom, r.lent, id);
            if (found == .none_passes) (tiles.Step{ .next = .passed, .rows = try g.rows() }).count(r.lent, id);
            w.begin(.{ .n = p.n, .rows = 0 }, 0, 0);
        } else {
            if (stays) {
                w.group.segment.n = p.n;
            } else {
                _ = w.group_arena.reset(.free_all);
                w.group = try r.groupOf(w.group_arena.allocator(), p, g);
                if (!g.goesOn()) segments.count(if (w.group.passed != null) .every else .some, false, r.lent, id);
            }
            const all = w.group.segment;
            if (g.part) |part| {
                w.group.from = part.from;
                w.group.to = part.to orelse all.rows;
                w.begin(all, w.group.from, w.group.to);
            } else w.begin(all, 0, all.rows);
        }
        // Looking ahead costs the next row groups' footer entries, so it takes a sign that they aren't in memory.
        const again = r.coming.begin(n);
        w.first = n - if (g.part) |part| part.nth else 0;
        var cold = again;
        if (p.file.backing != .bytes) {
            const file = mappedOf(p);
            // Whoever took the row group's first piece tells of all of it, but may not have known yet that rows stay.
            w.told = r.coming.stays.load(.monotonic) and !g.goesOn();
            w.asks = !nothing and !stays and r.coming.asksFirst(w.group.spans);
            if (w.asks) {
                if (r.coming.now(w.first, file.?, w.group.spans, .asked, again)) cold = true;
                w.asks = cold;
                if (cold) w.told = true; // the others are for `isLeft`
            }
            if (!nothing and !w.asks and !g.goesOn()) {
                if (r.coming.now(w.first, file.?, w.group.spans, .deciding, again)) cold = true;
                if (w.told and r.coming.now(w.first, file.?, w.group.spans, .others, again)) cold = true;
            }
            if (cold) r.tellAhead(w);
        } else w.told = true;
        if (r.plan.pruning == .full and !nothing and w.group.passed == null and
            try nans.ruleOut(w.scratch.allocator(), w.segment, r.cuts, p.file.backing.slice()))
        {
            // That has to be true of the file that was opened.
            try p.file.backing.intact(p.file.path);
            counts.add(.ruled_out_by_nan);
            w.segment = .{ .n = p.n, .rows = 0 };
            w.from = 0;
            w.to = 0;
        }
        if (comptime builtin.os.tag == .windows) {
            if (w.from < w.to and !stays and p.file.backing == .mapped and !r.copies and r.plan.mode != .raw and
                g.part == null and r.plan.first_rows == null and r.plan.wanted == null)
            {
                r.copyWindows(w, p.file);
            }
        }
        return true;
    }
    /// Copy chunks sure to be read via overlapped `ReadFile` on Windows so their pages stay out of the mapping's
    /// working set (avoiding serial `UnmapViewOfFile` teardown). On any miss or refusal the mapping serves as usual.
    fn copyWindows(r: *Local, w: *Worker, f: *const File) void {
        w.win.spans = &.{};
        w.win.all = false;
        const file = f.backing.mapped;
        const fd = file.fd orelse return;
        if (w.group.spans.len == 0) return;
        if (r.coming.asksFirst(w.group.spans)) return;
        if (r.plan.which != .none and tiles.Tiles.inDictionaries(w.group, r.plan)) return;
        const all_cols = r.coming.stays.load(.monotonic);
        const room = @min(r.lease_bytes / @max(16 * r.workers.len, 16), 8 << 20);
        const ga = w.group_arena.allocator();
        var kept: std.ArrayList(P.Span) = .empty;
        kept.ensureTotalCapacity(ga, w.group.spans.len) catch return;
        var total: usize = 0;
        for (w.group.spans) |span| {
            if (!span.decides and !all_cols) continue;
            if (r.plan.pruning == .full and hasPageIndex(w.group, r.cuts, span.start, file.bytes.len)) continue;
            total +|= span.len;
            if (total > room) return;
            kept.appendAssumeCapacity(span);
        }
        if (total == 0) return;
        const a = r.arena.child_allocator;
        if (w.win.event == null) w.win.event = fs.createWinEvent() catch return;
        if (w.win.buf.capacity < total) {
            w.win.buf.clearAndFree(a);
            w.win.buf.ensureTotalCapacityPrecise(a, total) catch return;
        }
        w.win.buf.items.len = total;
        var pos: usize = 0;
        for (kept.items) |span| {
            if (span.len == 0) continue;
            fs.preadWindows(fd, w.win.buf.items[pos..][0..span.len], span.start, w.win.event.?) catch return;
            pos += span.len;
        }
        if (kept.items.len == w.group.spans.len) {
            f.backing.intact(f.path) catch return;
            w.win.all = true;
        }
        w.win.spans = kept.items;
    }
    fn hasPageIndex(g: P.RowGroup, cuts: []const C.Cut, start: usize, file_len: usize) bool {
        for (cuts) |cut| {
            if (!page_index.asks(cut)) continue;
            const cid = cut.column.id.index();
            if (cid >= g.rg.columns.items.len) continue;
            const col = g.rg.columns.items[cid];
            if (col.column_index_offset == null or col.offset_index_offset == null) continue;
            const cm = &(col.meta_data orelse continue);
            const range = fast.chunkRange(cm, file_len) orelse continue;
            if (range.start == start) return true;
        }
        return false;
    }
    fn tellAhead(r: *Local, w: *Worker) void {
        const look = r.coming.look() orelse return;
        defer look.done();
        defer w.scratch.clear();
        while (look.segment()) |n| {
            const p = &r.pieces[n];
            const own = switch (p.format) {
                .parquet => |*own| if (p.nothing or own.goesOn() or p.file.backing != .mapped) null else own,
                .csv => null,
            } orelse {
                look.pass();
                continue;
            };
            w.scratch.clear();
            const file = p.file.backing.mapped;
            // Whoever reads it says what is the matter with it.
            const g = own.footer.group(w.scratch.allocator(), own.at, p.n, file.bytes.len, r.plan) catch return;
            if (!look.tell(file, g.spans)) return;
        }
    }
    fn goOn(r: *Local, id: usize, fb: C.Feedback) !?C.Next {
        const w = &r.workers[id];
        w.scratch.clear();
        if (w.idle) return null;
        if (fb.known and try isAsSaid(w)) {
            counts.add(.known_by_entry);
            (tiles.Step{ .next = .passed, .rows = w.to - w.from - w.len }).count(r.lent, id);
            w.from = w.to;
            w.len = 0;
        }
        const file = w.piece.file;
        const lent = w.len > 0;
        w.from += w.len;
        w.len = 0;
        const stops = fb.stop or r.closed.load(.acquire);
        if (stops or w.from == w.to) {
            const tally = w.tallyOf();
            if (tally.seen.load(.monotonic) > 0) r.coming.stays.store(tally.mostStay(), .monotonic);
            // The next piece may go on from here.
            if (stops or w.to == w.segment.rows) w.letGo();
            w.scratch.clear();
            w.idle = true;
            // The last offer may have lent the file's own bytes, and nobody checks them after this.
            if (lent) try file.backing.intact(file.path);
            if (!stops) r.giveBack(w);
            return null;
        }
        // This is about what was lent before, and about what is read now. Where nothing is read, the last check will do.
        if (r.reads(w) and !w.allRead()) try file.backing.intact(file.path);
        if (try r.valuesOf(w)) |values| {
            // Then nothing else of the row group may be read, so this is about what has been read of it.
            try file.backing.intact(file.path);
            return .{ .values = values };
        }
        const step = try r.countRows(w) orelse try r.decode(w);
        // That these rows aren't wanted has to be true of the file that was opened. Nobody may ask for more.
        // And what has been counted says so of all rows at once, so it is asked before anybody has it.
        if (step.next != .offer) try file.backing.intact(file.path);
        // Of several workers that find it at once, the first one counts it.
        const again = step.none and switch (w.piece.format) {
            .parquet => |*g| if (g.part) |part|
                part.all.found.swap(if (step.ruled_out) .ruled_out else .none_passes, .acq_rel) == .ruled_out
            else
                false,
            .csv => false,
        };
        w.len = step.rows;
        _ = w.tallyOf().seen.fetchAdd(step.rows, .monotonic);
        if (step.next != .passed) _ = w.tallyOf().left.fetchAdd(step.rows, .monotonic);
        if (step.ruled_out) r.coming.leaves.store(false, .monotonic);
        if (!again) step.count(r.lent, id);
        return step.next;
    }
    /// Whether a tile may take any byte from the file: not if no column is wanted or tested. Then the footer has said all
    /// there is, and that was the footer of the file that was opened.
    fn reads(r: *const Local, w: *const Worker) bool {
        return switch (w.piece.format) {
            .parquet => r.plan.mode == .raw or w.group.spans.len > 0 or r.cuts.len > 0 or r.plan.cuts.len > 0,
            .csv => true,
        };
    }
    /// The worker is through with its piece. If that was the last one of the row group, nobody needs its chunks any more.
    fn giveBack(r: *Local, w: *Worker) void {
        const p = w.piece;
        // What is copied as it is may still have to be written.
        if (p.file.backing != .mapped or w.segment.rows == 0 or r.plan.mode == .raw) return;
        switch (p.format) {
            .parquet => |*g| {
                if (g.part) |part| {
                    const last = part.all.open.fetchSub(1, .acq_rel) == 1;
                    const rows = w.group.segment.rows;
                    for (w.group.spans) |s| if (s.len >= 32 << 20) {
                        const a = s.start + @as(usize, @intCast(@as(u128, s.len) * part.from / rows));
                        const b = s.start + @as(usize, @intCast(@as(u128, s.len) * (part.to orelse rows) / rows));
                        Coming.over(p.file.backing.mapped, &.{.{ .start = a, .len = b - a }});
                    } else if (last) Coming.over(p.file.backing.mapped, &.{s});
                    return;
                }
                Coming.over(p.file.backing.mapped, w.group.spans);
            },
            .csv => |lines| {
                const part = lines.part;
                Coming.over(p.file.backing.mapped, &.{.{ .start = part.start, .len = part.end - part.start }});
            },
        }
    }
    /// Whether the segment may be counted by dictionary; `whole` requires an undivided row group from row 0.
    fn mayCount(r: *const Local, w: *const Worker, whole: bool) bool {
        // The cuts of the plan ask no more than its filter does, and that is asked of every value.
        if (r.cuts.len != r.plan.cuts.len or r.plan.filter == null and r.cuts.len > 0) return false;
        if (r.copies or w.piece.format != .parquet) return false;
        if (whole) return w.from == 0 and w.piece.format.parquet.part == null;
        return w.from == w.group.from;
    }
    /// What the rows of the segment can have, if the plan asks which values there are. If the workers have in common which
    /// have come, once more whenever it has gone over twice as many rows as the last time.
    fn valuesOf(r: *Local, w: *Worker) !?C.Values {
        if (r.plan.which == .none or w.from < w.offers) return null;
        w.offers = if (r.plan.which_in_common) @max(least_offered, 2 * w.from) else std.math.maxInt(usize);
        if (w.from > 0) return w.tiles.offered;
        if (!r.mayCount(w, true)) return null;
        const all = w.parts(w.piece.file.backing.slice());
        return w.tiles.valuesOf(&w.scratch, w.group, all, r.plan);
    }
    const least_offered = 64 << 10;
    /// Whether the rows have no more than what `valuesOf` has handed out.
    fn isAsSaid(w: *Worker) !bool {
        if (!try w.tiles.hasNoNull(&w.scratch, w.to - w.from - w.len)) return false;
        try w.piece.file.backing.intact(w.piece.file.path);
        return true;
    }
    /// The rows of the segment as counts: all of them, or only those before `valuesOf` has something to hand out again.
    fn countRows(r: *Local, w: *Worker) !?tiles.Step {
        if (r.plan.counts == .none) return null;
        const in_parts = w.tiles.offered != null and r.plan.columns.len == 1;
        if (!in_parts and !r.mayCount(w, r.plan.counts != .places)) return null;
        const to = if (in_parts) @min(w.to, w.offers) else w.to;
        const all = w.parts(w.piece.file.backing.slice());
        return w.tiles.countRows(&w.scratch, w.group, all, r.plan, w.from, to, r.cuts);
    }
    fn decode(r: *Local, w: *Worker) !tiles.Step {
        const left = w.to - w.from;
        switch (w.piece.format) {
            .parquet => {},
            .csv => |lines| {
                const offer = try lines.reading.offer(w.scratch.allocator(), &w.records, w.from, left, r.rows, r.cuts);
                return .{ .next = .{ .offer = offer }, .rows = offer.tile.len };
            },
        }
        const all = w.parts(w.piece.file.backing.slice());
        if (r.plan.mode == .raw) {
            var orig = r.origin(w.piece.file);
            orig.next = r.nextGroup(w.piece);
            if (try w.group.whole(w.scratch.allocator(), r.plan, all, r.cuts, orig)) |f|
                return .{ .next = .{ .offer = f }, .rows = left, .matched = left };
        }
        if (r.copies) return error.UnsupportedColumn;
        const from: tiles.From = .{ .parts = all };
        return w.tiles.offer(&w.scratch, w.group, from, r.plan, w.from, r.cuts);
    }
    /// Next non-empty row group after `current` in reader order, for skipping needless staging when it cannot join.
    fn nextGroup(r: *const Local, current: *const Piece) frame.RawRowGroup.Next {
        // A filter could suppress an intermediate row group to 0 rows, letting a later one coalesce instead.
        if (r.plan.filter != null or r.cuts.len > 0) return .unknown;
        const idx = (@intFromPtr(current) - @intFromPtr(r.pieces.ptr)) / @sizeOf(Piece);
        for (r.pieces[idx + 1 ..]) |*p| {
            if (p.nothing) continue;
            const own = switch (p.format) {
                .parquet => |*own| own,
                .csv => return .none,
            };
            if (own.part != null) return .unknown;
            const grp = own.footer.kept.groups[own.at];
            const rows = grp.count() catch return .unknown;
            if (rows == 0) continue; // ParquetSink skips 0-row frames
            if (!P.canCopyMeta(own.footer.meta)) return .none; // emits tiles, flushing copied_group
            const unpacked: u64 = if (P.keptMatchesCopied(r.plan, own.footer.kept.columns)) grp.kept_unpacked else 0;
            return .{ .known = .{ .rows = rows, .uncompressed_bytes = unpacked } };
        }
        return .none;
    }
    /// Make several pieces of large row groups, if whole row groups wouldn't spread cleanly across `workers`. What is
    /// wrong with one is left to whoever reads it.
    fn divide(r: *Local, brief: std.mem.Allocator, workers: usize) error{OutOfMemory}!void {
        if (workers <= 1) return;
        // Rows that have been found already: then the work is in their pages alone.
        const wanted: ?[]const i64 = for (r.cuts) |cut| {
            if (cut == .positions) break cut.positions;
        } else null;
        var any_list = false;
        {
            var weights: std.ArrayList(u64) = .empty;
            defer weights.deinit(brief);
            var any_large = false;
            for (r.pieces) |*p| {
                const g = switch (p.format) {
                    .parquet => |g| g,
                    .csv => return,
                };
                if (p.nothing) continue;
                const rows = g.rows() catch return;
                const grp = g.footer.kept.groups[g.at];
                const is_list = split.readsList(r.plan, g.footer.meta);
                if (is_list) any_list = true;
                if (split.isLarge(rows, r.gridOf(&g) catch return)) any_large = true;
                const weight: u64 = if (wanted) |want|
                    if (g.first) |first| segments.theirs(want, first, rows).len else rows
                else if (is_list and g.part == null and grp.kept_unpacked > 0) grp.kept_unpacked else rows;
                try weights.append(brief, weight);
            }
            if (!any_large or try split.enough(workers, weights.items, brief)) return;
        }
        const a = r.arena.allocator();
        var group_arena: Arena = .init(brief);
        defer group_arena.deinit();
        var kept: Arena = .init(brief);
        defer kept.deinit();
        const some = try kept.allocator().alloc(?split.Some, if (wanted == null) 0 else r.pieces.len);
        @memset(some, null);
        // To go by the dictionaries of a whole row group takes far less than its rows do, however many share those. But
        // only as long as every worker has one.
        const whole = wanted == null and (r.plan.counts != .none or r.plan.which != .none) and workers <= r.pieces.len;
        var all: u64 = 0;
        for (r.pieces) |*p| {
            const own = r.largeOf(p) orelse continue;
            _ = group_arena.reset(.free_all);
            const g = r.groupOf(group_arena.allocator(), p, own) catch |err|
                return if (err == error.OutOfMemory) error.OutOfMemory;
            const n = split.work(g, r.plan);
            all +|= n;
            // The headers are looked at one after the other. So the disk is asked for all of them before that.
            const counted = whole and r.plan.counts != .rows and tiles.Tiles.inDictionaries(g, r.plan);
            if (split.isWork(n) and !counted) if (mappedOf(p)) |file| split.tell(g, file, r.plan);
        }
        if (wanted) |rows| {
            all = 0;
            for (r.pieces, some) |*p, *one| {
                const own = r.largeOf(p) orelse continue;
                _ = group_arena.reset(.free_all);
                const g = r.groupOf(group_arena.allocator(), p, own) catch |err|
                    return if (err == error.OutOfMemory) error.OutOfMemory;
                const first = own.first orelse return;
                const its = segments.theirs(rows, first, g.segment.rows);
                one.* = try split.Some.of(kept.allocator(), g, p.file.backing.slice(), mappedOf(p), r.plan, its, first);
                if (one.*) |found| all +|= found.work();
            }
        }
        if (all == 0) return;
        const each = if (any_list) @max(split.least(0, workers), all / workers) else split.least(all, workers);
        var pieces: std.ArrayList(Piece) = .empty;
        var before: std.ArrayList(u64) = .empty;
        for (r.pieces, 0..) |*p, nth| {
            const large = r.largeOf(p) orelse {
                var one = p.*;
                one.n = pieces.items.len;
                try pieces.append(a, one);
                try before.append(a, nth);
                continue;
            };
            const cap = if (large.part) |part| part.to else null;
            var starts: []const usize = if (wanted != null)
                if (some[nth]) |one| try one.starts(a, each) else &.{}
            else starts: {
                _ = group_arena.reset(.free_all);
                const g = r.groupOf(group_arena.allocator(), p, large) catch |err|
                    if (err == error.OutOfMemory) return error.OutOfMemory else break :starts &.{};
                // Whoever has all of it looks for a NaN once.
                if (r.plan.pruning == .full and nans.mayRuleOut(g.segment, r.cuts)) break :starts &.{};
                // `starts` would say so too, but only after a header has been read here.
                if (split.work(g, r.plan) < 2 * each) break :starts &.{};
                const file: P.Parts = .{ .spans = &.{}, .bytes = &.{}, .fallback = p.file.backing.slice() };
                if (whole and tiles.Tiles.inDictionaries(g, r.plan) and
                    (r.plan.counts != .rows or tiles.Tiles.isInRuns(g, file, r.plan))) break :starts &.{};
                const step = r.gridOf(large) catch break :starts &.{};
                break :starts try split.starts(a, brief, g, p.file.backing.slice(), mappedOf(p), r.plan, each, step);
            };
            if (cap) |end| {
                var k = starts.len;
                while (k > 0 and starts[k - 1] >= end) k -= 1;
                starts = starts[0..k];
            }
            if (starts.len == 0) {
                var one = p.*;
                one.n = pieces.items.len;
                try pieces.append(a, one);
                try before.append(a, nth);
                continue;
            }
            const all_of = try a.create(Piece.All);
            all_of.* = .{ .open = .init(starts.len + 1) };
            for (0..starts.len + 1) |i| {
                var one = large.*;
                one.part = .{
                    .from = if (i == 0) 0 else starts[i - 1],
                    .to = if (i == starts.len) cap else starts[i],
                    .nth = i,
                    .all = all_of,
                };
                const piece: Piece = .{
                    .file = p.file,
                    .n = pieces.items.len,
                    .nothing = false,
                    .format = .{ .parquet = one },
                };
                try pieces.append(a, piece);
                try before.append(a, nth);
            }
        }
        if (pieces.items.len == r.pieces.len) return;
        counts.add(.divided);
        r.pieces = pieces.items;
        r.groups_before = before.items;
    }
    /// Bring forward some row groups from all over the files, each with all of its pieces. Which place each
    /// piece had before.
    fn sampleFirst(r: *Local) ![]const usize {
        const a = r.arena.allocator();
        // Where each row group that something is left of begins.
        var begins: std.ArrayList(usize) = .empty;
        for (r.pieces, 0..) |p, n| switch (p.format) {
            .parquet => |g| if (!p.nothing and (if (g.part) |part| part.nth == 0 else true)) try begins.append(a, n),
            .csv => return &.{},
        };
        const some: usize = @min(r.plan.sampled, begins.items.len / 2);
        if (some == 0) return &.{};
        const pieces = try a.alloc(Piece, r.pieces.len);
        const places = try a.alloc(usize, r.pieces.len);
        const taken = try a.alloc(bool, r.pieces.len);
        @memset(taken, false);
        var len: usize = 0;
        for (0..some) |i| {
            var n = begins.items[(2 * i + 1) * begins.items.len / (2 * some)];
            while (true) {
                pieces[len], places[len], taken[n] = .{ r.pieces[n], n, true };
                len += 1;
                n += 1;
                if (n == r.pieces.len or !r.pieces[n].format.parquet.goesOn()) break;
            }
        }
        for (r.pieces, taken, 0..) |p, already, n| if (!already) {
            pieces[len], places[len] = .{ p, n };
            len += 1;
        };
        r.pieces = pieces;
        return places;
    }
    /// Open the files that something is left to read of. To open one costs more than all else there is to do for it, so
    /// the others are only looked at: they have to be the same as before too.
    fn openRest(r: *Local, source: C.Source) !void {
        var n: usize = 0;
        for (r.files, 0..) |*f, i| {
            var left = false;
            while (n < r.pieces.len and r.pieces[n].file == f) : (n += 1) left = left or !r.pieces[n].nothing;
            if (f.backing != .unopened) continue;
            errdefer r.lent.fail(0, .{ .file = i });
            const seen = snapshot.version(source, i).?;
            if (!left) if (fs.pathStamp(f.path)) |now| {
                if (std.mem.eql(u8, seen, &version(now))) continue;
            } else |_| {};
            // `deinit` looks at `backing`, so it stays as it is until the file is open.
            const mapped = try map(f.path, seen);
            f.backing = .{ .mapped = mapped };
        }
    }
    fn mappedOf(p: *const Piece) ?fs.Mapped {
        return if (p.file.backing == .mapped) p.file.backing.mapped else null;
    }
    fn gridOf(r: *const Local, g: *const Piece.Group) !usize {
        const grp = g.footer.kept.groups[g.at];
        return split.stepFor(split.readsList(r.plan, g.footer.meta), try grp.count(), grp.kept_unpacked);
    }
    /// The row group of a piece that may be worth dividing.
    fn largeOf(r: *const Local, p: *const Piece) ?*const Piece.Group {
        return switch (p.format) {
            .parquet => |*g| if (!p.nothing and
                split.isLarge(g.rows() catch return null, r.gridOf(g) catch return null)) g else null,
            .csv => null,
        };
    }
    /// What the footer says of `p`'s row group `own`, all of it in `a`.
    fn groupOf(r: *const Local, a: std.mem.Allocator, p: *const Piece, own: *const Piece.Group) !P.RowGroup {
        var g = try own.footer.group(a, own.at, p.n, p.file.backing.len(), r.plan);
        g.segment.first = own.first;
        return g;
    }
    fn origin(r: *const Local, file: *const File) P.Origin {
        const at = (@intFromPtr(file) - @intFromPtr(r.files.ptr)) / @sizeOf(File);
        return switch (file.backing) {
            .bytes, .unopened => .{ .file = at, .len = file.backing.len() },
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
    fn until(ctx: *anyopaque, n: usize) void {
        _ = get(ctx).coming.last.fetchMin(n, .monotonic);
    }
    fn close(ctx: *anyopaque) void {
        get(ctx).closed.store(true, .release);
    }
    const vtable: C.Reader.VTable = .{
        .segment = segment,
        .nextTile = next,
        .until = until,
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
            if (comptime builtin.os.tag == .windows) {
                w.win.buf.deinit(a);
                if (w.win.event) |ev| fs.close(ev);
            }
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
        .lease_bytes = lease.bytes,
        .lent = lent,
    };
    errdefer Local.deinit(r);
    const a = r.arena.allocator();
    const paths = if (source.paths.len == 0) &[_][]const u8{source.name} else source.paths;
    const files = try a.alloc(File, paths.len);
    var total: usize = 0;
    var brief: Arena = .init(lease.allocator);
    defer brief.deinit();
    for (files, paths, 0..) |*f, path, i| {
        _ = brief.reset(.retain_capacity);
        errdefer lent.fail(0, .{ .file = i });
        f.path = path;
        const snap = snapshot.file(source, i);
        const known = if (snap) |s| switch (s.format) {
            .parquet => |its| try footers.known(brief.allocator(), its, plan, cuts),
            .csv => null,
        } else null;
        if (snap != null and snap.?.whole != null) {
            f.backing = .{ .bytes = snap.?.whole.? };
        } else if (known != null and snapshot.version(source, i) != null and !bloom.mayAsk(&known.?, cuts)) {
            f.backing = .{ .unopened = snap.?.len };
        } else {
            f.backing = .{ .mapped = try map(path, snapshot.version(source, i)) };
        }
        r.files = files[0 .. i + 1];
        if (known) |footer| {
            f.format = .{ .parquet = footer };
            total += footer.kept.groups.len;
            continue;
        }
        const bytes = f.backing.slice();
        const What = union(snapshot.Kind) { parquet: ?snapshot.Parquet, csv: snapshot.CsvConfig };
        const what: What = if (snap) |s| switch (s.format) {
            .parquet => |its| .{ .parquet = its },
            .csv => |cfg| .{ .csv = cfg },
        } else blk: {
            const fmt = if (ctx) |p| @as(*const host.Transport, @ptrCast(@alignCast(p))).input_format else .auto;
            if (!@import("describe.zig").isCsv(path, bytes, fmt)) break :blk .{ .parquet = null };
            break :blk .{ .csv = try csv.framed(a, lease.allocator, bytes, source.schema.len, .{}) };
        };
        switch (what) {
            .parquet => |its| {
                const end = metadata.footerOf(bytes);
                const footer = try footers.forOpen(a, lease.allocator, its, end, bytes.len, plan, cuts, source.trusted);
                f.format = .{ .parquet = footer };
                total += footer.kept.groups.len;
            },
            .csv => |cfg| {
                if (cfg.broken) |err| return err;
                f.format = .{ .csv = try .init(a, bytes, source.schema, cfg, plan) };
                total += cfg.parts.?.len;
            },
        }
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
    // Arm-local index + 1 of the first surviving nonempty piece (for local filtered/joined `first_tile` LIMITs).
    var first_nonempty: ?usize = null;
    for (files, 0..) |*f, path| {
        const footer = switch (f.format) {
            .parquet => |*footer| footer,
            .csv => |*reading| {
                places.next = null;
                for (reading.cfg.parts.?) |part| {
                    // CSV has no footers to go by.
                    const segment: Segment = .{ .n = i, .rows = part.rows };
                    r.pieces[i] = .{
                        .file = f,
                        .n = i,
                        .nothing = segment.judge(cuts) == .none,
                        .format = .{ .csv = .{ .reading = reading, .part = part } },
                    };
                    if (by) |one| looks[i] = try .at(a, one, source.schema, segment, cuts, .read);
                    i += 1;
                    if (plan.reaches(before)) end = i;
                    if (!r.pieces[i - 1].nothing) {
                        before +|= part.rows;
                        if (first_nonempty == null and part.rows > 0) first_nonempty = i;
                    }
                    if (sufficient == null and plan.satisfied(before)) sufficient = i;
                }
                continue;
            },
        };
        const look = try footer.lookAhead(lease.allocator, plan, cuts);
        defer look.deinit(lease.allocator);
        for (0..footer.kept.groups.len) |at| {
            // Whoever reads it parses it. What is wrong with any that is read is said before the first row.
            _ = group_arena.reset(.free_all);
            const kept = footer.kept.groups[at];
            const rows = kept.count() catch |err| {
                lent.fail(0, P.placeOf(err, path, at));
                return err;
            };
            const first = places.take(kept.rows);
            const none = (Segment{ .n = i, .rows = rows, .first = first }).isElsewhere(cuts);
            // If an entry is damaged, that is an error here too.
            const len = f.backing.len();
            const own = group_arena.allocator();
            const by_footer = if (none and kept.sound)
                null
            else
                footer.ahead(look, own, at, i, len, plan, cuts) catch |err| {
                    lent.fail(0, P.placeOf(err, path, at));
                    return err;
                };
            const by_bloom = !none and by_footer != null and ruled_out.has(path, at);
            if (by_bloom) counts.add(.ruled_out_by_bloom);
            const left = if (none or by_bloom) null else by_footer;
            const part: ?Piece.Part = if (left != null) if (plan.first_rows) |limit| switch (limit) {
                .exact => |want| if (before < want and want - before < rows) part: {
                    const all = try a.create(Piece.All);
                    all.* = .{ .open = .init(1) };
                    break :part .{ .from = 0, .to = want - before, .nth = 0, .all = all };
                } else null,
                .about => null,
            } else null else null;
            r.pieces[i] = .{
                .file = f,
                .n = i,
                .nothing = left == null,
                .format = .{ .parquet = .{
                    .footer = footer,
                    .at = at,
                    .first = first,
                    .by_bloom = by_bloom,
                    .part = part,
                } },
            };
            if (by) |one| looks[i] = if (left) |segment| try .at(a, one, source.schema, segment, cuts, .read) else .nothing;
            i += 1;
            if (plan.reaches(before)) end = i;
            if (left) |segment| {
                const take = if (part) |some| some.to.? else segment.rows;
                before +|= take;
                if (first_nonempty == null and take > 0) first_nonempty = i;
            }
            if (sufficient == null and plan.satisfied(before)) sufficient = i;
        }
    }
    r.pieces = r.pieces[0..end];
    try r.openRest(source);
    if (by) |one| if (total > 0) {
        if (try best.visits(a, one, source.schema, looks)) |visits| {
            const pieces = try a.alloc(Piece, total);
            for (pieces, visits.order) |*p, n| p.* = r.pieces[n];
            r.pieces = pieces;
            r.visits = visits;
        }
    };
    if (plan.divides() and !copies and split.allowed()) try r.divide(lease.allocator, workers);
    const in_order: []const usize = if (plan.sampled > 0) try r.sampleFirst() else &.{};
    r.coming = try .init(a, r.pieces.len, workers);
    const promising: ?C.Reader.Promising = if (r.visits) |visits|
        if (visits.promising) |m| .{ .segments = m } else null
    else if (plan.wanted) |w|
        if (w.first_tile)
            if (first_nonempty) |m| .{ .first_tile = m } else null
        else if (sufficient) |m| .{ .segments = m } else null
    else
        null;
    if (promising) |p| r.coming.promising = p.mark();
    r.workers = try a.alloc(Worker, workers);
    for (r.workers) |*w| w.* = .{
        .scratch = .of(lease.allocator, lease.bytes, workers),
        .tiles = .init(lease, workers, evaluator),
        .group_arena = .init(lease.allocator),
        .home = r,
    };
    for (r.workers) |*w| w.tiles.left = .{ .ctx = w, .call = Worker.isLeft };
    for (r.workers) |*w| w.tiles.passes = .{ .ctx = w, .call = Worker.passes };
    if (lent.lookups.len > 0) for (r.workers, lent.lookups) |*w, own| try w.tiles.lend(own, lent.before);
    const vtable = if (r.visits == null) &Local.vtable else &Local.best_first;
    return .{ .ctx = r, .vtable = vtable, .promising = promising, .groups_before = r.groups_before, .places = in_order, .rows = before };
}
