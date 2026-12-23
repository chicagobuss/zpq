//! Binding keeps only names and logical types. A mapped footer may borrow its names.
const std = @import("std");
const C = @import("../contract.zig");
const fs = @import("../../local_fs.zig");
const schema = @import("../../core/schema.zig");
const csv = @import("../../engine/csv_write.zig");
const remote = @import("remote.zig");
const A = std.mem.Allocator;

pub fn describe(transport: ?*anyopaque, arena: A, name: []const u8) !C.Source {
    const io = std.Io.Threaded.global_single_threaded.io();
    const cloud: ?*const remote.Transport = if (std.mem.startsWith(u8, name, "s3://"))
        @ptrCast(@alignCast(transport orelse return error.NoTransport))
    else
        null;
    const paths = if (cloud) |t| try remote.expand(t, arena, name) else try @import("../../frontend.zig").expandGlob(arena, io, name, .empty, null);
    if (paths.len == 0) return error.NoFiles;
    const versions = try arena.alloc([]const u8, paths.len);
    var fields: []C.Field = &.{};
    for (paths, 0..) |path, i| {
        const next = if (cloud) |t| blk: {
            var meta: schema.FileMetaData = undefined;
            const obj = try remote.Object.open(t, arena, path, &meta, null);
            versions[i] = obj.etag;
            break :blk try parquetFields(arena, meta);
        } else blk: {
            const file = try fs.mapFile(path);
            defer file.unmap();
            versions[i] = try arena.dupe(u8, &@import("local.zig").version(file.stamp));
            const columns = if (std.ascii.endsWithIgnoreCase(path, ".csv"))
                try csvFields(arena, file.bytes)
            else
                try parquetFields(arena, try @import("../../core/scan/footers.zig").parseFooter(arena, file.bytes));
            file.intact(path) catch return error.SourceChanged;
            break :blk columns;
        };
        if (i == 0) fields = next else try merge(fields, next);
    }
    return .{ .name = try arena.dupe(u8, name), .schema = fields, .paths = paths, .versions = versions, .replayable = true, .remote = cloud != null };
}

fn merge(fields: []C.Field, next: C.Schema) !void {
    if (fields.len != next.len) return error.SchemaMismatch;
    for (fields, next) |*f, g| {
        if (f.ty != g.ty or !std.mem.eql(u8, f.name, g.name)) return error.SchemaMismatch;
        f.nullable = f.nullable or g.nullable;
    }
}

fn parquetFields(a: A, meta: schema.FileMetaData) ![]C.Field {
    const elems = meta.schema.items;
    if (elems.len == 0) return error.BadMetadata;
    const fields = try a.alloc(C.Field, elems.len - 1);
    for (elems[1..], fields) |e, *f| {
        const rep = e.repetition_type orelse return error.UnsupportedColumn;
        if (rep == .REPEATED or e.type == null) return error.UnsupportedColumn;
        const ty: C.Type = if (e.effectiveLogicalType()) |lt| switch (lt) {
            .STRING => if (e.type == .BYTE_ARRAY) .text else return error.UnsupportedColumn,
            .INTEGER => |i| if (i.isSigned and (e.type == .INT32 or e.type == .INT64)) .int else return error.UnsupportedColumn,
            else => return error.UnsupportedColumn,
        } else switch (e.type.?) {
            .BOOLEAN => .boolean,
            .INT32, .INT64 => .int,
            .FLOAT, .DOUBLE => .double,
            else => return error.UnsupportedColumn,
        };
        f.* = .{ .name = try a.dupe(u8, e.name), .ty = ty, .nullable = rep == .OPTIONAL };
    }
    return fields;
}

fn csvFields(a: A, bytes: []const u8) ![]C.Field {
    var failure: csv.Failure = undefined;
    const p = try csv.plan(a, bytes, .{ .header = true, .delimiter = ',', .sample_bytes = bytes.len }, &failure);
    const fields = try a.alloc(C.Field, p.names.len);
    for (fields, p.names, p.types) |*f, name, t| {
        f.* = .{ .name = name, .nullable = true, .ty = switch (t.kind) {
            .boolean => .boolean,
            .int64 => .int,
            .float64 => .double,
            .null_only, .string => .text,
            else => return error.UnsupportedColumn,
        } };
    }
    return fields;
}

test "spine read: CSV inference uses all nonempty values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const f = try csvFields(arena.allocator(), "k1,k2,v\n1,2,\n,word,3\n");
    try std.testing.expectEqualStrings("k2", f[1].name);
    try std.testing.expect(f[0].ty == .int and f[1].ty == .text and f[2].ty == .int and f[2].nullable);
}
