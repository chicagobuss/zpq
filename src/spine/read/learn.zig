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
const Footer = @import("footer.zig").Footer;
const invalid = @import("footer.zig").invalid;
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
    @memset(unpacked, null);
    for (ids) |id| unpacked[id] = 0;
    var rows: ?u64 = 0;
    var segments: u64 = 0;
    for (files, 0..) |*f, i| {
        const described = f.meta orelse {
            rows = null; // a CSV file says nothing about itself
            continue;
        };
        f.footer = try footerOf(ctx, a, brief, source, i, described, ids, diag);
        if (source.remote) try (try host.Transport.of(ctx)).dropFooter(snapshot.address(source, i), source.versions[i]);
        const kept = f.footer.?.kept;
        for (ids, kept.unpacked) |id, more|
            unpacked[id] = if (unpacked[id] != null and more != null) unpacked[id].? +| more.? else null;
        for (kept.groups) |group| rows = std.math.add(u64, rows orelse break, try group.count()) catch null;
        segments += kept.groups.len;
    }
    const own = try a.create(snapshot.Snapshot);
    own.* = .{ .files = files };
    var out = source;
    out.opened = own;
    out.facts = if (rows) |all| .{
        .rows = all,
        .segments = segments,
        .unpacked = unpacked,
        .about = try facts.About.of(a, brief, source, files, all),
    } else null;
    return out;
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
    errdefer if (diag) |d| if (d.input == null) Diag.keepInput(d, path, null);
    if (source.remote) {
        const bytes = try remoteBytes(ctx, brief, source, i);
        defer brief.free(bytes);
        return Footer.read(a, brief, described, bytes, snapshot.file(source, i).?.len, columns) catch |err|
            invalid(diag, path, err);
    }
    if (snapshot.file(source, i)) |seen| if (seen.whole) |bytes| {
        return readMapped(a, brief, described, bytes, columns) catch |err| invalid(diag, path, err);
    } else if (seen.ending) |bytes|
        return Footer.read(a, brief, described, bytes, seen.len, columns) catch |err| invalid(diag, path, err);
    // A footer can be larger than all the memory a query may use, so a local one is read where it is. If the file
    // changed meanwhile, neither what was read nor what was found to be damaged means anything.
    const map = try @import("local.zig").map(path, source.versions[i]);
    defer map.unmap();
    const footer = readMapped(a, brief, described, map.bytes, columns);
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
) !Footer {
    return .read(a, brief, described, try metadata.footerOf(file), file.len, columns);
}

/// The footer of remote path `i`, without its trailer, from the version that describe saw. It is a block of its own from
/// `brief`, for the caller to free.
pub fn remoteBytes(ctx: ?*anyopaque, brief: A, source: C.Source, i: usize) ![]const u8 {
    const addr = snapshot.address(source, i);
    const version = source.versions[i];
    const seen = snapshot.file(source, i).?;
    const at = seen.len - 8 - seen.footer_len;
    if (seen.whole) |all| return brief.dupe(u8, all[at..][0..seen.footer_len]);
    const t = try host.Transport.of(ctx);
    if (try t.keptFooter(brief, addr, version)) |bytes| return bytes;
    const obj: host.Object = try .reopen(t, addr, version, seen.len, null);
    const bytes = try brief.alloc(u8, seen.footer_len);
    errdefer brief.free(bytes);
    var arena: std.heap.ArenaAllocator = .init(brief);
    defer arena.deinit();
    return obj.fetch(arena.allocator(), at, bytes);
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
