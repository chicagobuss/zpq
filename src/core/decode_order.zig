//! Decode-error site recorded for a column chunk so a decode failure names its row group, column, page, encoding, and
//! value.
const schema = @import("schema.zig");

pub const Site = struct {
    rg: *const schema.RowGroup,
    column: usize,
    page: ?u32 = null,
    encoding: ?schema.Encoding = null,
    value: ?i128 = null,
};
