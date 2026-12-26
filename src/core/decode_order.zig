//! Decode-error ordering, evaluated only after a decoder has failed. Pages are the failing units: their first
//! logical row wins, then the projected column's position. Each page keeps the decoder's established checks.
const std = @import("std");
const schema = @import("schema.zig");
const column = @import("parquet/column.zig");

pub const Site = struct {
    rg: *const schema.RowGroup,
    column: usize,
    page: ?u32 = null,
    encoding: ?schema.Encoding = null,
    value: ?i128 = null,
    // An unverified execution marker must not sort ahead of a reproduced page.
    first_row: usize = std.math.maxInt(usize),
    projection: usize = std.math.maxInt(usize),
};
