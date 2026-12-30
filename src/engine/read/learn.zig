//! The second look at a source's footers, after binding and before planning: now it is known which columns are read.
//! It keeps their entries for the reader, adds up sizes for the planner, and lets that ask for more. A footer that can't
//! be trusted is refused here, whichever columns are read and also if none is.
const std = @import("std");
const builtin = @import("builtin");
const C = @import("../contract.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const schema = @import("../../core/schema.zig");
const host = @import("host.zig");
const marks = @import("counts.zig");
const snapshot = @import("snapshot.zig");
const facts = @import("facts.zig");
const split = @import("split.zig");
const runTree = @import("../../core/spawn.zig").runTree;
const Footer = @import("footer.zig").Footer;
const invalid = @import("footer.zig").invalid;
const both = @import("footer.zig").both;
const Diag = @import("../../core/diag.zig").Diag;
const A = std.mem.Allocator;

/// `source` with its facts and with what `open` needs. `columns` are all that any use of the source reads or tests, in
/// any order. What stays comes from `a`; all that is taken from `brief` is given back. The facts take from both
/// when somebody asks. `diag` hears which file an error is about.
pub fn learn(ctx: ?*anyopaque, a: A, brief: A, source: C.Source, columns: []const C.ColumnId, diag: ?*Diag) !C.Source {
    const seen = snapshot.all(source) orelse return source;
    const ids = try idsOf(a, columns, source.schema.len);
    const files = try a.dupe(snapshot.File, seen.files);
    const unpacked = try a.alloc(?u64, source.schema.len);
    const dictionaries = try a.alloc(?u64, source.schema.len);
    @memset(unpacked, null);
    @memset(dictionaries, null);
    for (ids) |id| {
        unpacked[id] = 0;
        dictionaries[id] = 0;
    }
    var rows: ?u64 = 0;
    var segments: u64 = 0;
    var pieces: u64 = 0;
    const has_list = for (ids) |id| if (source.schema[id].meaning == .float_list) break true else {} else false;
    const kept = if (source.remote) (try files[0].afar()).kept else null;
    const wanted = if (kept != null) try missing(brief, source, files) else &.{};
    defer brief.free(wanted);
    var ahead: host.Ahead = .{ .brief = brief };
    defer ahead.deinit();
    if (wanted.len > 0) try ahead.start(try .of(ctx), kept.?.endings, wanted);
    var early: Early = .{};
    defer early.deinit(brief);
    if (!source.remote) early.read(ctx, brief, source, files, seen.workers, ids);
    for (files, 0..) |*f, i| {
        const its = switch (f.format) {
            .parquet => |*its| its,
            .csv => |cfg| {
                rows = null; // it says nothing about itself
                // Every name in a query is asked for, so this can't happen. A type that not all values have would be
                // worse.
                if (cfg.asked) |asked| for (ids) |id| if (!asked[id]) return error.BadColumn;
                continue;
            },
        };
        errdefer if (diag) |d| if (d.input == null) Diag.keepInput(d, source.paths[i], null);
        const end = if (wanted.len > 0) try ahead.take(i) else null;
        defer if (end) |one| one.deinit();
        its.footer = if (end) |one|
            Footer.read(a, brief, its.meta, one.footer(), one.len(), ids, its.span, source.keep_notes) catch |err|
                return invalid(diag, source.paths[i], err)
        else
            early.take(brief, a, i, its.meta) orelse try footerOf(ctx, a, brief, source, i, its.meta, ids, diag);
        its.footer.?.kept.trusted = source.trusted;
        if (its.kept) |own| own.endings.footerRead(own.ending);
        const entries = its.footer.?.kept;
        for (ids, entries.unpacked, entries.dictionaries) |id, bytes, dictionary| {
            unpacked[id] = both(unpacked[id], bytes);
            dictionaries[id] = both(dictionaries[id], dictionary);
        }
        for (entries.groups) |group| rows = std.math.add(u64, rows orelse break, try group.count()) catch null;
        segments += entries.groups.len;
        for (entries.groups) |group| {
            pieces +|= split.most(try group.count(), split.stepFor(has_list, try group.count(), group.kept_unpacked));
        }
    }
    early.deinit(brief);
    const own = try a.create(snapshot.Snapshot);
    own.* = .{ .files = files, .workers = seen.workers };
    var out = source;
    out.opened = own;
    out.facts = if (rows) |all| .{
        .rows = all,
        .segments = segments,
        .pieces = if (source.remote) null else pieces,
        .unpacked = unpacked,
        .dictionaries = dictionaries,
        .about = try facts.About.of(a, brief, source, files, all),
    } else null;
    return out;
}

/// The footers of many local files, read by several threads before their turn. All that this takes is one block, which
/// is there before they start; without room for it there is none of this. A footer is copied out of it at once or not at
/// all, and before anything else is read the block goes. So nobody lacks memory because of it. Only whoever goes through
/// the files in their order says what is wrong with one, for it reads again what isn't here.
const Early = struct {
    room: []align(at) u8 = &.{},
    footers: []?Footer = &.{},

    const at = 16;
    /// About what it takes to be worth a thread's while: 0.2 ms of work.
    const least = 128 << 10;

    const Shared = struct {
        ctx: ?*anyopaque,
        source: C.Source,
        files: []const snapshot.File,
        columns: []const u32,
        footers: []?Footer,
        next: std.atomic.Value(usize) = .init(0),
    };
    const Reader = struct {
        shared: *Shared,
        /// What it hands over, and what it needs for one footer at a time.
        stays: std.heap.FixedBufferAllocator,
        brief: std.heap.FixedBufferAllocator,

        fn run(r: *Reader) void {
            const s = r.shared;
            while (true) {
                const i = s.next.fetchAdd(1, .monotonic);
                if (i >= s.files.len) return;
                const described = switch (s.files[i].format) {
                    .parquet => |its| its.meta,
                    .csv => continue,
                };
                r.brief.reset();
                const a = r.stays.allocator();
                const brief = r.brief.allocator();
                s.footers[i] = footerOf(s.ctx, a, brief, s.source, i, described, s.columns, null) catch continue;
            }
        }
    };

    fn read(
        e: *Early,
        ctx: ?*anyopaque,
        brief: A,
        source: C.Source,
        files: []const snapshot.File,
        workers: usize,
        columns: []const u32,
    ) void {
        if (workers < 2) return;
        var bytes: usize = 0;
        var largest: usize = 0;
        for (files) |f| {
            const len = switch (f.format) {
                .parquet => |its| its.footer_len,
                .csv => continue,
            };
            bytes = std.math.add(usize, bytes, len) catch return;
            largest = @max(largest, len);
        }
        const n = @min(workers, files.len, bytes / least);
        if (n < 2) return;
        const own, const stays, const each, const all = sizes(usize, files.len, n, bytes, largest) catch return;
        e.room = brief.alignedAlloc(u8, .fromByteUnits(at), all) catch return;
        var first: std.heap.FixedBufferAllocator = .init(e.room[0..own]);
        const readers = first.allocator().alloc(Reader, n) catch return e.deinit(brief);
        const footers = first.allocator().alloc(?Footer, files.len) catch return e.deinit(brief);
        @memset(footers, null);
        var shared: Shared = .{ .ctx = ctx, .source = source, .files = files, .columns = columns, .footers = footers };
        for (readers, 0..) |*r, i| {
            const some = e.room[own + i * each ..][0..each];
            r.* = .{ .shared = &shared, .stays = .init(some[0..stays]), .brief = .init(some[stays..]) };
        }
        makeRoom(files.len);
        // If none starts, all is read in its turn.
        _ = runTree(Reader, readers, .{}, Reader.run);
        e.footers = footers;
    }

    /// The bytes for the lists, for what a thread hands over, for all that a thread has, and of the block. What stays of a
    /// footer is some of its bytes, and a row group that is parsed takes several times what it has in the file. Whatever
    /// doesn't fit is read in its turn.
    fn sizes(comptime N: type, files: N, threads: N, bytes: N, largest: N) error{Overflow}![4]N {
        const add = std.math.add;
        const mul = std.math.mul;
        const lists = try add(N, try mul(N, files, @sizeOf(?Footer)), try mul(N, threads, @sizeOf(Reader)));
        const own = try whole(N, lists);
        const stays = try whole(N, try add(N, try mul(N, 2, bytes / threads), largest));
        const each = try whole(N, try add(N, try add(N, stays, try mul(N, 8, largest)), 64 << 10));
        return .{ own, stays, each, try add(N, own, try mul(N, threads, each)) };
    }

    fn whole(comptime N: type, n: N) error{Overflow}!N {
        return (try std.math.add(N, n, at - 1)) & ~@as(N, at - 1);
    }

    /// The reader opens all files at once. When Linux has no more room in its table of a process's open files, it makes
    /// a larger one, and if there are other threads it first waits for every processor to be through with the old one:
    /// 10 ms, more than all footers take. So it is made large enough while there are none.
    fn makeRoom(files: usize) void {
        if (builtin.os.tag != .linux) return;
        const linux = std.os.linux;
        const limit = std.posix.getrlimit(.NOFILE) catch return;
        // A query may have several such tables, and what is asked for has to be allowed.
        const last = @min(@max(1024, 2 *| files), limit.cur, 1 << 20) -| 1;
        for (0..3) |fd| {
            const rc = linux.fcntl(@intCast(fd), linux.F.DUPFD_CLOEXEC, last);
            if (linux.errno(rc) != .SUCCESS) continue;
            _ = linux.close(@intCast(rc));
            return;
        }
    }

    /// File `i`'s footer in `a`, or null if it is to be read now. Then there is nothing left of this.
    fn take(e: *Early, brief: A, a: A, i: usize, described: *const schema.FileMetaData) ?Footer {
        if (e.footers.len > 0) if (e.footers[i]) |footer| if (footer.copy(a, described)) |own| {
            marks.add(.footer_read_early);
            return own;
        } else |_| {};
        e.deinit(brief);
        return null;
    }

    fn deinit(e: *Early, brief: A) void {
        brief.free(e.room);
        e.* = .{};
    }
};

/// What to ask for if the footers aren't all here any more. Nothing if they are, or if nothing was ever kept.
fn missing(brief: A, source: C.Source, files: []const snapshot.File) ![]const host.Ahead.Wanted {
    const all_here = for (files) |f| {
        const kept = (try f.afar()).kept.?;
        if (!kept.endings.has(kept.ending)) break false;
    } else true;
    if (all_here) return &.{};
    const wanted = try brief.alloc(host.Ahead.Wanted, files.len);
    errdefer brief.free(wanted);
    for (wanted, files, source.versions, 0..) |*one, f, version, i| {
        const its = try f.afar();
        one.* = .{
            .address = snapshot.address(source, i),
            .known = .{ .version = version, .len = f.len, .footer_len = its.footer_len },
            .here = its.kept.?.endings.has(its.kept.?.ending),
        };
    }
    return wanted;
}

/// What path `i` says of the row groups of `columns`, in the version that describe saw. `described` is its schema. All
/// that is taken from `brief` is given back.
fn footerOf(
    ctx: ?*anyopaque,
    a: A,
    brief: A,
    source: C.Source,
    i: usize,
    described: *const schema.FileMetaData,
    columns: []const u32,
    diag: ?*Diag,
) !Footer {
    const path = source.paths[i];
    const seen = snapshot.file(source, i);
    const its: ?snapshot.Parquet = if (seen) |f| switch (f.format) {
        .parquet => |its| its,
        .csv => return error.BadMagic,
    } else null;
    const span: snapshot.Span = if (its) |one| one.span else .all;
    errdefer if (diag) |d| if (d.input == null) Diag.keepInput(d, path, null);
    if (source.remote) {
        const bytes = try remoteBytes(ctx, brief, source, i);
        defer brief.free(bytes);
        return Footer.read(a, brief, described, bytes, seen.?.len, columns, span, source.keep_notes) catch |err|
            invalid(diag, path, err);
    }
    if (seen) |f| {
        if (f.whole) |bytes|
            return readMapped(a, brief, described, bytes, columns, span, source.keep_notes) catch |err|
                invalid(diag, path, err);
        if (its.?.kept) |kept| {
            const bytes = kept.endings.take(kept.ending);
            defer kept.endings.free(bytes);
            if (bytes.len > 0)
                return Footer.read(a, brief, described, bytes, f.len, columns, span, source.keep_notes) catch |err|
                    invalid(diag, path, err);
        }
    }
    // A footer can be larger than all the memory a query may use, so a local one is read where it is. If the file
    // changed meanwhile, neither what was read nor what was found to be damaged means anything.
    const map = try @import("local.zig").map(path, source.versions[i]);
    defer map.unmap();
    const footer = readMapped(a, brief, described, map.bytes, columns, span, source.keep_notes);
    if (footer) |_| {} else |err| if (err == error.OutOfMemory) return err;
    map.intact(path) catch return error.SourceChanged;
    return footer catch |err| invalid(diag, path, err);
}

fn readMapped(
    a: A,
    brief: A,
    described: *const schema.FileMetaData,
    file: []const u8,
    columns: []const u32,
    span: snapshot.Span,
    keep_notes: bool,
) !Footer {
    return .read(a, brief, described, try metadata.footerOf(file), file.len, columns, span, keep_notes);
}

/// The footer of remote path `i`, without its trailer, from the version that describe saw. It is a block of its own from
/// `brief`, for the caller to free.
pub fn remoteBytes(ctx: ?*anyopaque, brief: A, source: C.Source, i: usize) ![]const u8 {
    const addr = snapshot.address(source, i);
    const version = source.versions[i];
    const seen = snapshot.file(source, i).?;
    const its = try seen.afar();
    const obj: host.Object = try .open(try .of(ctx), addr, version, seen.len, its.kept);
    const bytes = try brief.alloc(u8, its.footer_len);
    errdefer brief.free(bytes);
    var arena: std.heap.ArenaAllocator = .init(brief);
    defer arena.deinit();
    return obj.fetch(arena.allocator(), seen.len - 8 - its.footer_len, bytes);
}

fn idsOf(a: A, columns: []const C.ColumnId, len: usize) ![]const u32 {
    const need = try a.alloc(bool, len);
    @memset(need, false);
    for (columns) |id| {
        if (id.index() >= len) return error.BadColumn;
        need[id.index()] = true;
    }
    var ids: std.ArrayList(u32) = .empty;
    for (need, 0..) |one, id| if (one) try ids.append(a, @intCast(id));
    return ids.items;
}

test "reading footers early: sizes that don't fit in an address are no sizes" {
    // Two footers of 400 MiB in 32 bits: each part fits, and all of them together don't.
    try std.testing.expectError(error.Overflow, Early.sizes(u32, 2, 2, 800 << 20, 400 << 20));
    for ([_]u32{ 2, 8 }) |threads| {
        var largest: u32 = std.math.maxInt(u32);
        while (largest > 0) : (largest /= 2) {
            const own, const stays, const each, const all = Early.sizes(u32, 100, threads, largest, largest) catch continue;
            const more = try Early.sizes(u64, 100, threads, largest, largest);
            try std.testing.expectEqual([4]u64{ own, stays, each, all }, more);
        }
    }
}
