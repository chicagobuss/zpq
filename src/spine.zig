//! Compile the boundaries without linking the CLI.
const std = @import("std");
pub const contract = @import("spine/contract.zig");
pub const stage = @import("spine/stage.zig");
pub const drive = @import("spine/drive.zig");
pub const shapes = @import("spine/shapes.zig");
pub const work = struct {
    pub const rows = @import("spine/work/rows.zig");
    pub const block = @import("spine/work/block.zig");
    pub const kept = @import("spine/work/kept.zig");
    pub const heads = @import("spine/work/heads.zig");
    pub const select = @import("spine/work/select.zig");
    pub const group = @import("spine/work/group.zig");
    pub const exact = @import("spine/work/exact.zig");
    pub const group_tests = @import("spine/work/group_tests.zig");
    pub const group_shapes_tests = @import("spine/work/group_shapes_tests.zig");
    pub const group_lists_tests = @import("spine/work/group_lists_tests.zig");
    pub const candidates = @import("spine/work/candidates.zig");
    pub const keys = @import("spine/work/keys.zig");
    pub const key_table = @import("spine/work/key_table.zig");
    pub const key_outline = @import("spine/work/key_outline.zig");
    pub const key_index = @import("spine/work/key_index.zig");
    pub const join_rows = @import("spine/work/join_rows.zig");
    pub const join_table = @import("spine/work/join_table.zig");
    pub const join_find = @import("spine/work/join_find.zig");
    pub const join_keep = @import("spine/work/join_keep.zig");
    pub const join_span = @import("spine/work/join_span.zig");
    pub const join = @import("spine/work/join.zig");
    pub const join_shapes_tests = @import("spine/work/join_shapes_tests.zig");
    pub const sort = @import("spine/work/sort.zig");
    pub const limit = @import("spine/work/limit.zig");
    pub const limit_shapes_tests = @import("spine/work/limit_shapes_tests.zig");
    pub const window = @import("spine/work/window.zig");
    pub const order_shapes_tests = @import("spine/work/order_shapes_tests.zig");
};

test {
    std.testing.refAllDecls(work);
    _ = drive;
    _ = shapes;
}

test "spine contracts" {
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
