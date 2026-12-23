//! Bind the input once. No worker or plan carries a format-specific type.
const C = @import("contract.zig");
const local = @import("read/local.zig");
pub const ParquetFrame = @import("../core/parquet/frame.zig").RawRowGroup;

pub const Transport = @import("read/remote.zig").Transport;
pub const open: C.Open = dispatch;

fn dispatch(ctx: ?*anyopaque, lease: C.Lease, src: C.Source, plan: C.ReadPlan, workers: usize, initial: C.Feedback) !C.Reader {
    if (src.versions.len != 0 and src.versions.len != @max(1, src.paths.len)) return error.InvalidSourceVersions;
    const path = if (src.paths.len == 0) src.name else src.paths[0];
    if (@import("std").mem.startsWith(u8, path, "s3://"))
        return @import("read/s3.zig").open(ctx, lease, src, plan, workers, initial);
    return local.open(ctx, lease, src, plan, workers, initial);
}
pub const describe = @import("read/describe.zig").describe;
