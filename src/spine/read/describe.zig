//! Bind a name to its files: their columns, versions and facts. The footers are kept for the reader (snapshot.zig).
const std = @import("std");
const C = @import("../contract.zig");
const fs = @import("../../local_fs.zig");
const schema = @import("../../core/schema.zig");
const csv = @import("../../engine/csv_write.zig");
const store = @import("object.zig");
const Snapshot = @import("snapshot.zig");
const facts = @import("facts.zig");
const parse = @import("../../core/scan/footers.zig").parseFooter;
const A = std.mem.Allocator;

pub fn describe(transport: ?*anyopaque, arena: A, name: []const u8) !C.Source {
    const io = std.Io.Threaded.global_single_threaded.io();
    const cloud = if (store.isRemote(name)) try store.Transport.of(transport) else null;
    const paths = if (cloud) |t| try store.expand(t, arena, name) else try @import("../../frontend.zig").expandGlob(arena, io, name, .empty, null);
    if (paths.len == 0) return error.NoFiles;
    const versions = try arena.alloc([]const u8, paths.len);
    const files = try arena.alloc(Snapshot.File, paths.len);
    const metas = try arena.alloc(schema.FileMetaData, paths.len);
    var fields: []C.Field = &.{};
    var footers = true;
    for (paths, files, metas, 0..) |path, *kept, *meta, i| {
        const next = if (cloud) |t| blk: {
            const obj = try store.Object.open(t, arena, path, meta, null);
            versions[i] = obj.version;
            kept.* = .{ .meta = meta, .len = obj.len };
            break :blk try parquetFields(arena, meta.*);
        } else blk: {
            const file = try fs.mapFile(path);
            defer file.unmap();
            versions[i] = try arena.dupe(u8, &@import("local.zig").version(file.stamp));
            kept.* = .{ .len = file.bytes.len };
            const columns = if (std.ascii.endsWithIgnoreCase(path, ".csv")) csv: {
                footers = false;
                break :csv try csvFields(arena, file.bytes);
            } else parquet: {
                meta.* = try parse(arena, try footerOf(arena, file.bytes));
                kept.meta = meta;
                break :parquet try parquetFields(arena, meta.*);
            };
            file.intact(path) catch return error.SourceChanged;
            break :blk columns;
        };
        if (i == 0) fields = next else try merge(fields, next);
    }
    const snapshot = try arena.create(Snapshot.Snapshot);
    snapshot.* = .{ .files = files };
    return .{
        .name = try arena.dupe(u8, name),
        .schema = fields,
        .paths = paths,
        .versions = versions,
        .opened = snapshot,
        // A footer can be too damaged for facts and still good for the columns a query reads.
        .facts = if (footers) facts.from(arena, metas, fields) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => null,
        } else null,
        .replayable = true,
        .remote = cloud != null,
    };
}

/// A file's magic, footer and trailer, copied: parsed metadata points into its bytes, and the mapping goes at once.
fn footerOf(a: A, bytes: []const u8) ![]const u8 {
    if (bytes.len < 12) return bytes;
    const n = std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little);
    if (n > bytes.len - 12) return bytes; // the parse refuses it
    return std.mem.concat(a, u8, &.{ bytes[0..4], bytes[bytes.len - 8 - n ..] });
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
