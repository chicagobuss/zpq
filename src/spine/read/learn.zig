//! The second look at a source's footers, after binding and before planning: now it is known which columns are read.
//! It keeps their entries for the reader, adds up sizes for the planner, and lets that ask for more. A footer that can't
//! be trusted is refused here, whichever columns are read and also if none is.
const std = @import("std");
const C = @import("../contract.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const schema = @import("../../core/schema.zig");
const host = @import("host.zig");
const snapshot = @import("snapshot.zig");
const facts = @import("facts.zig");
const split = @import("split.zig");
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
    const kept = if (source.remote) files[0].kept else null;
    const wanted = if (kept != null) try missing(brief, source, files) else &.{};
    defer brief.free(wanted);
    var ahead: host.Ahead = .{ .brief = brief };
    defer ahead.deinit();
    if (wanted.len > 0) try ahead.start(try .of(ctx), kept.?.endings, wanted);
    for (files, 0..) |*f, i| {
        const described = f.meta orelse {
            rows = null; // a CSV file says nothing about itself
            // Every name in a query is asked for, so this can't happen. A type that not all values have would be worse.
            if (f.csv) |cfg| if (cfg.asked) |asked| for (ids) |id| if (!asked[id]) return error.BadColumn;
            continue;
        };
        errdefer if (diag) |d| if (d.input == null) Diag.keepInput(d, source.paths[i], null);
        const end = if (wanted.len > 0) try ahead.take(i) else null;
        defer if (end) |one| one.deinit();
        f.footer = if (end) |one|
            Footer.read(a, brief, described, one.footer(), one.len(), ids, f.span) catch |err|
                return invalid(diag, source.paths[i], err)
        else
            try footerOf(ctx, a, brief, source, i, described, ids, diag);
        f.footer.?.kept.trusted = source.trusted;
        if (f.kept) |own| own.endings.footerRead(own.ending);
        const entries = f.footer.?.kept;
        for (ids, entries.unpacked, entries.dictionaries) |id, bytes, dictionary| {
            unpacked[id] = both(unpacked[id], bytes);
            dictionaries[id] = both(dictionaries[id], dictionary);
        }
        for (entries.groups) |group| rows = std.math.add(u64, rows orelse break, try group.count()) catch null;
        segments += entries.groups.len;
        for (entries.groups) |group| pieces +|= split.most(try group.count());
    }
    const own = try a.create(snapshot.Snapshot);
    own.* = .{ .files = files };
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

/// What to ask for if the footers aren't all here any more. Nothing if they are, or if nothing was ever kept.
fn missing(brief: A, source: C.Source, files: []const snapshot.File) ![]const host.Ahead.Wanted {
    const all_here = for (files) |f| {
        if (!f.kept.?.endings.has(f.kept.?.ending)) break false;
    } else true;
    if (all_here) return &.{};
    const wanted = try brief.alloc(host.Ahead.Wanted, files.len);
    for (wanted, files, source.versions, 0..) |*one, f, version, i| one.* = .{
        .address = snapshot.address(source, i),
        .known = .{ .version = version, .len = f.len, .footer_len = f.footer_len },
        .here = f.kept.?.endings.has(f.kept.?.ending),
    };
    return wanted;
}

/// What path `i` says of the row groups of `columns`, in the version that describe saw. `described` is its schema. All
/// that is taken from `brief` is given back.
pub fn footerOf(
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
    const span: snapshot.Span = if (snapshot.file(source, i)) |seen| seen.span else .{};
    errdefer if (diag) |d| if (d.input == null) Diag.keepInput(d, path, null);
    if (source.remote) {
        const bytes = try remoteBytes(ctx, brief, source, i);
        defer brief.free(bytes);
        return Footer.read(a, brief, described, bytes, snapshot.file(source, i).?.len, columns, span) catch |err|
            invalid(diag, path, err);
    }
    if (snapshot.file(source, i)) |seen| {
        if (seen.whole) |bytes|
            return readMapped(a, brief, described, bytes, columns, span) catch |err| invalid(diag, path, err);
        if (seen.kept) |kept| {
            const bytes = kept.endings.take(kept.ending);
            defer kept.endings.free(bytes);
            if (bytes.len > 0)
                return Footer.read(a, brief, described, bytes, seen.len, columns, span) catch |err| invalid(diag, path, err);
        }
    }
    // A footer can be larger than all the memory a query may use, so a local one is read where it is. If the file
    // changed meanwhile, neither what was read nor what was found to be damaged means anything.
    const map = try @import("local.zig").map(path, source.versions[i]);
    defer map.unmap();
    const footer = readMapped(a, brief, described, map.bytes, columns, span);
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
) !Footer {
    return .read(a, brief, described, try metadata.footerOf(file), file.len, columns, span);
}

/// The footer of remote path `i`, without its trailer, from the version that describe saw. It is a block of its own from
/// `brief`, for the caller to free.
pub fn remoteBytes(ctx: ?*anyopaque, brief: A, source: C.Source, i: usize) ![]const u8 {
    const addr = snapshot.address(source, i);
    const version = source.versions[i];
    const seen = snapshot.file(source, i).?;
    const obj: host.Object = try .open(try .of(ctx), addr, version, seen.len, seen.kept);
    const bytes = try brief.alloc(u8, seen.footer_len);
    errdefer brief.free(bytes);
    var arena: std.heap.ArenaAllocator = .init(brief);
    defer arena.deinit();
    return obj.fetch(arena.allocator(), seen.len - 8 - seen.footer_len, bytes);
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
