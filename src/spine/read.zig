//! Bind the input once. No worker or plan carries a format-specific type.
const C = @import("contract.zig");
const local = @import("read/local.zig");
pub const ParquetFrame = @import("read/parquet.zig").Group;

pub const open: C.Open = local.open;
pub const describe = @import("read/describe.zig").describe;
