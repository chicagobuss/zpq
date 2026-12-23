//! A Parquet row group as it is stored: what `Frame.metadata` of the contract points to when nobody decoded it.
const std = @import("std");
const schema = @import("../schema.zig");
const thrift = @import("../thrift.zig");
const Allocator = std.mem.Allocator;

/// The bytes of such a frame are one piece of the file, from `byte_origin` on, that covers every chunk of the row group.
pub const format = "parquet/rg-v1";

pub const RawRowGroup = struct {
    /// The file's schema and who wrote it. A copy has no row groups in it.
    meta: *const schema.FileMetaData,
    rg: *const schema.RowGroup,
    /// Where in the file the frame's bytes begin.
    byte_origin: usize,

    /// All that a writer asks of the row group and its file, in the memory of `a`.
    pub fn clone(g: RawRowGroup, a: Allocator) !RawRowGroup {
        const meta = try a.create(schema.FileMetaData);
        meta.* = .{
            .version = g.meta.version,
            .schema = .fromOwnedSlice(try cloneSchema(a, g.meta.schema.items)),
            .num_rows = g.meta.num_rows,
            .created_by = if (g.meta.created_by) |by| try a.dupe(u8, by) else null,
            .row_groups = .empty,
            .column_orders = if (g.meta.column_orders) |orders| .fromOwnedSlice(try a.dupe(i16, orders.items)) else null,
            .stored = if (g.meta.stored) |own| try cloneSchema(a, own) else null,
        };
        const rg = try a.create(schema.RowGroup);
        rg.* = try cloneRowGroup(a, g.rg);
        return .{ .meta = meta, .rg = rg, .byte_origin = g.byte_origin };
    }
};

/// Written and read back, since the elements hold many slices of the footer they came from.
pub fn cloneSchema(a: Allocator, from: []const schema.SchemaElement) ![]schema.SchemaElement {
    const all = try a.alloc(schema.SchemaElement, from.len);
    for (from, all) |*one, *own| {
        var writer: thrift.Writer = .init(a);
        try one.write(&writer);
        var reader: thrift.Reader = .init(try a.dupe(u8, writer.bytes()));
        own.* = try .read(&reader);
    }
    return all;
}

pub fn cloneRowGroup(a: Allocator, from: *const schema.RowGroup) !schema.RowGroup {
    var writer: thrift.Writer = .init(a);
    try from.write(&writer);
    var reader: thrift.Reader = .init(try a.dupe(u8, writer.bytes()));
    return .read(a, &reader);
}
