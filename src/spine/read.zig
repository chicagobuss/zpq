//! Bind the input once. No worker or plan carries a format-specific type.
const C = @import("contract.zig");
const local = @import("read/local.zig");
pub const ParquetFrame = @import("../core/parquet/frame.zig").RawRowGroup;

pub const Transport = @import("read/object.zig").Transport;
pub const open: C.Open = dispatch;

fn dispatch(
    ctx: ?*anyopaque,
    lease: C.Lease,
    src: C.Source,
    plan: C.ReadPlan,
    workers: usize,
    cuts: []const C.Cut,
    evaluator: C.Evaluator,
) !C.Reader {
    if (src.versions.len != 0 and src.versions.len != @max(1, src.paths.len)) return error.InvalidSourceVersions;
    const path = if (src.paths.len == 0) src.name else src.paths[0];
    if (@import("read/object.zig").isRemote(path))
        return @import("read/remote.zig").open(ctx, lease, src, plan, workers, cuts, evaluator);
    return local.open(ctx, lease, src, plan, workers, cuts, evaluator);
}
pub const describe = @import("read/describe.zig").describe;
pub const describeMany = @import("read/describe.zig").describeMany;
pub const learn = @import("read/learn.zig").learn;
pub const sourceElements = @import("read/snapshot.zig").sourceElements;

pub fn isCsv(src: C.Source) bool {
    return (@import("read/snapshot.zig").file(src, 0) orelse return false).csv != null;
}
