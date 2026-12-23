//! The second look at a source's footers, after binding and before planning: now it is known which columns are read.
//! It keeps their entries for the reader, and adds up the facts for the planner. A footer that can't be trusted is
//! refused here, whichever columns are read and also if none is.
const std = @import("std");
const C = @import("../contract.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const store = @import("object.zig");
const snapshot = @import("snapshot.zig");
const facts = @import("facts.zig");
const Footer = @import("footer.zig").Footer;
const A = std.mem.Allocator;

/// `source` with its facts and with what `open` needs. `columns` are all that any use of the source reads or tests, in
/// any order. What stays comes from `a`; all that is taken from `brief` is given back.
pub fn learn(ctx: ?*anyopaque, a: A, brief: A, source: C.Source, columns: []const C.ColumnId) !C.Source {
    const seen = snapshot.all(source) orelse return source;
    const ids = try idsOf(a, columns, source.schema.len);
    const files = try a.dupe(snapshot.File, seen.files);
    var file_arena: std.heap.ArenaAllocator = .init(brief);
    defer file_arena.deinit();
    var group_arena: std.heap.ArenaAllocator = .init(brief);
    defer group_arena.deinit();
    var sum: ?facts.Sum = try .init(a, source.schema, ids);
    for (files, 0..) |*f, i| {
        const described = f.meta orelse {
            sum = null; // a CSV file says nothing about itself
            continue;
        };
        _ = file_arena.reset(.retain_capacity);
        const bytes = try bytesOf(ctx, file_arena.allocator(), source, i);
        f.footer = try .read(a, brief, described, bytes, ids);
        if (source.remote) try (try store.Transport.of(ctx)).dropFooter(source.paths[i], source.versions[i]);
        const footer = &f.footer.?;
        for (0..footer.kept.groups.len) |n| {
            if (sum == null) break;
            _ = group_arena.reset(.retain_capacity);
            const rg = try footer.kept.group(group_arena.allocator(), footer.meta, n);
            sum.?.add(footer.meta, &rg) catch |err| switch (err) {
                error.OutOfMemory => return err,
                // A footer can be too damaged for facts and still good for the columns a query reads.
                else => sum = null,
            };
        }
    }
    const own = try a.create(snapshot.Snapshot);
    own.* = .{ .files = files };
    var out = source;
    out.opened = own;
    out.facts = if (sum) |*s| s.finish(source.unsupported) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => null,
    } else null;
    return out;
}

/// The footer of path `i`, without its trailer, from the version that describe saw. It lives in `brief`, or in what was
/// kept of the file so far.
pub fn bytesOf(ctx: ?*anyopaque, brief: A, source: C.Source, i: usize) ![]const u8 {
    const path = source.paths[i];
    const version = source.versions[i];
    const seen = snapshot.file(source, i).?;
    if (source.remote) {
        const at = seen.len - 8 - seen.footer_len;
        if (seen.whole) |all| return all[at..][0..seen.footer_len];
        const t = try store.Transport.of(ctx);
        if (try t.keptFooter(brief, path, version)) |bytes| return bytes;
        const obj: store.Object = try .reopen(t, path, version, seen.len, null);
        return obj.fetch(brief, at, try brief.alloc(u8, seen.footer_len));
    }
    const map = try @import("local.zig").map(path, version);
    defer map.unmap();
    const bytes = try brief.dupe(u8, try metadata.footerOf(map.bytes));
    map.intact(path) catch return error.SourceChanged;
    return bytes;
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
