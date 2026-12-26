//! For tests: footers parsed whole, and footers that say something else than their file does.
const std = @import("std");
const C = @import("../contract.zig");
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const learn = @import("learn.zig");
const snapshot = @import("snapshot.zig");
const t = std.testing;
const A = std.mem.Allocator;

/// All that the footer of a local file says.
pub fn whole(a: A, path: []const u8) !*const schema.FileMetaData {
    const meta = try a.create(schema.FileMetaData);
    meta.* = try metadata.open(a, try @import("../../local_fs.zig").readFile(a, path));
    return meta;
}

/// `src` with the entries and facts of all its columns.
pub fn learned(ctx: ?*anyopaque, a: A, src: C.Source) !C.Source {
    const ids = try a.alloc(C.ColumnId, src.schema.len);
    for (ids, 0..) |*id, i| id.* = .of(i);
    return learn.learn(ctx, a, t.allocator, src, ids, null);
}

/// Change what the footer of the first file says of column `id`, for everyone who has `src`. `how.change` is called
/// with each row group's number and the column's statistics there.
pub fn restate(ctx: ?*anyopaque, a: A, src: C.Source, id: usize, how: anytype) !void {
    const file = &@constCast(&snapshot.all(src).?.files[0]).format.parquet;
    if (file.footer == null or !file.footer.?.has(&.{@intCast(id)}))
        file.footer = snapshot.file(try learned(ctx, a, src), 0).?.format.parquet.footer;
    const footer = &file.footer.?;
    const groups = try a.dupe(@TypeOf(footer.kept.groups[0]), footer.kept.groups);
    for (groups, 0..) |*group, n| {
        const rg = try footer.kept.group(a, footer.meta, n, footer.kept.columns);
        if (rg.columns.items[id].meta_data) |*cm| if (cm.statistics) |*st| how.change(n, st);
        var out: thrift.Writer = .init(a);
        const ends = try a.alloc(u32, footer.kept.columns.len);
        for (footer.kept.columns, ends) |one, *end| {
            try rg.columns.items[one].write(&out);
            end.* = @intCast(out.bytes().len);
        }
        group.entries = out.bytes();
        group.ends = ends;
    }
    footer.kept.groups = groups;
}

/// The Parquet file `bytes` with `more` behind its pages, and a footer that says `meta`.
pub fn refooted(a: A, bytes: []const u8, more: []const u8, meta: *const schema.FileMetaData) ![]u8 {
    var out: thrift.Writer = .init(a);
    try meta.write(&out);
    const pages = bytes[0 .. bytes.len - 8 - std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little)];
    var len: [4]u8 = undefined;
    std.mem.writeInt(u32, &len, @intCast(out.bytes().len), .little);
    return std.mem.concat(a, u8, &.{ pages, more, out.bytes(), &len, "PAR1" });
}
