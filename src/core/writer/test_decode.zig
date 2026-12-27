//! Test-only round-trip decode helper over `SliceReader`. Imported only from tests in `encoder.zig`.
const std = @import("std");
const schema = @import("../schema.zig");
const column_view = @import("../parquet/column_view.zig");
const encoder = @import("encoder.zig");
const slice_reader = @import("../consumer/slice_reader.zig");

pub fn decodeViaSliceReader(
    arena: std.mem.Allocator,
    elem: schema.SchemaElement,
    enc: encoder.EncodedColumn,
    n: usize,
) !column_view.Column {
    var file_meta: schema.FileMetaData = .{
        .version = 2,
        .schema = .empty,
        .num_rows = @intCast(n),
        .created_by = null,
        .row_groups = .empty,
    };
    try file_meta.schema.append(arena, .{
        .type = null,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "schema",
        .num_children = 1,
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    var elem_named = elem;
    if (enc.meta.path_in_schema.items.len == 1) elem_named.name = enc.meta.path_in_schema.items[0];
    try file_meta.schema.append(arena, elem_named);
    var columns: std.ArrayList(schema.ColumnChunk) = .empty;
    try columns.append(arena, .{ .file_path = null, .file_offset = 0, .meta_data = enc.meta });
    columns.items[0].meta_data.?.leaf = .of(0);
    try file_meta.row_groups.append(arena, .{
        .columns = columns,
        .total_byte_size = @intCast(enc.bytes.len),
        .num_rows = @intCast(n),
    });
    var reader = (try slice_reader.SliceReader.init(
        arena,
        std.testing.allocator,
        &file_meta.row_groups.items[0],
        &file_meta,
        .{ .bytes = enc.bytes, .byte_origin = 0 },
        0,
        .{},
    )).?;
    defer reader.deinit();
    return reader.next(arena, n);
}
