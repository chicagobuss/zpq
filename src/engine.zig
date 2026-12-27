//! Not the way into the engine: that is `engine/query.zig`, which other programs know as `zpq.engine`. This is a root
//! for the build and its tests, to compile the boundaries without linking the CLI (`build.zig:refuseSteps`).
const std = @import("std");
pub const contract = @import("engine/contract.zig");
pub const stage = @import("engine/stage.zig");
pub const work = struct {
    pub const block = @import("engine/work/block.zig");
};

test "engine contracts" {
    const C = contract;
    std.testing.refAllDecls(C);
    std.testing.refAllDecls(C.Reader);
}

test "membership prunes ranges including signed endpoints and word boundaries" {
    const M = contract.Membership;
    const min = std.math.minInt(i64);
    const max = std.math.maxInt(i64);
    const sparse: M = .{ .sorted = &.{ min, -1, 1 } };
    const dense: M = .{ .dense = .{ .base = -64, .bits = &.{ @as(u64, 1) << 63, 2 } } };
    for ([_]M{ sparse, dense }) |keys| {
        try std.testing.expect(keys.mayContain(-1, -1));
        try std.testing.expect(keys.mayContain(1, 1));
        try std.testing.expect(!keys.mayContain(0, 0));
        try std.testing.expect(!keys.mayContain(2, max));
        try std.testing.expect(keys.mayContain(min, max));
    }
    try std.testing.expect(sparse.mayContain(min, min));
    try std.testing.expect(!dense.mayContain(min, min));
}
