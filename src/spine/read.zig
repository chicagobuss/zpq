//! Bind the input once. No worker or plan carries a format-specific type.
const std = @import("std");
const C = @import("contract.zig");
const local = @import("read/local.zig");
const Diag = @import("../core/diag.zig").Diag;
pub const ParquetFrame = @import("../core/parquet/frame.zig").RawRowGroup;
pub const MemoryFile = @import("read/describe.zig").MemoryFile;

const has_host = @import("read/host.zig").has_host;
pub const Transport = @import("read/host.zig").Transport;

pub const open: C.Open = dispatch;

fn dispatch(
    ctx: ?*anyopaque,
    lease: C.Lease,
    src: C.Source,
    plan: C.ReadPlan,
    workers: usize,
    cuts: []const C.Cut,
    evaluator: C.Evaluator,
    lent: C.Lent,
) !C.Reader {
    if (comptime has_host) {
        if (src.versions.len != 0 and src.versions.len != @max(1, src.paths.len)) return error.InvalidSourceVersions;
        // What the caller holds in memory may have any name, so a source that was described knows better.
        const path = if (src.paths.len == 0) src.name else src.paths[0];
        const far = if (src.opened != null) src.remote else @import("read/object.zig").isRemote(path);
        if (far) return @import("read/remote.zig").open(ctx, lease, src, plan, workers, cuts, evaluator, lent);
    }
    return local.open(ctx, lease, src, plan, workers, cuts, evaluator, lent);
}

pub fn describe(transport: ?*anyopaque, arena: std.mem.Allocator, brief: std.mem.Allocator, name: []const u8) !C.Source {
    if (comptime has_host) return @import("read/describe.zig").describe(transport, arena, brief, name) else return error.UnsupportedSource;
}

pub fn describeMany(transport: ?*anyopaque, arena: std.mem.Allocator, brief: std.mem.Allocator, inputs: []const []const u8, diag: ?*Diag) !C.Source {
    if (comptime has_host) return @import("read/describe.zig").describeMany(transport, arena, brief, inputs, diag) else return error.UnsupportedSource;
}

pub const describeMemory = @import("read/describe.zig").describeMemory;
pub const learn = @import("read/learn.zig").learn;
pub const sourceElements = @import("read/snapshot.zig").sourceElements;

/// Which record of a CSV file is wrong, for `Diag`. Nothing for other files.
pub fn explainCsv(a: std.mem.Allocator, source: C.Source, at: C.Place, err: anyerror, diag: *Diag) void {
    if (comptime has_host) local.explainCsv(a, source, at, err, diag);
}

pub fn isCsv(src: C.Source) bool {
    return (@import("read/snapshot.zig").file(src, 0) orelse return false).csv != null;
}
