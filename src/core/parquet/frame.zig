//! Parquet interpretation of a borrowed raw frame. Nothing here survives
//! the offer. A sink that stages output owns its copies before write returns.
const schema = @import("../schema.zig");

pub const format = "parquet/rg-v1";

pub const RawRowGroup = struct {
    meta: *const schema.FileMetaData,
    rg: *const schema.RowGroup,
    /// Absolute file offset of Frame.bytes[0]. Each Frame.chunks entry
    /// borrows its compressed span from those bytes, in physical column order.
    byte_origin: usize,
};
