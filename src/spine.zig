//! Compile the boundaries without linking the CLI.
const std = @import("std");
pub const contract = @import("spine/contract.zig");
pub const drive = @import("spine/drive.zig");
pub const Wire = @import("core/wire.zig").Wire;
pub const work = struct {
    pub const rows = @import("spine/work/rows.zig");
    pub const select = @import("spine/work/select.zig");
    pub const group = @import("spine/work/group.zig");
    pub const exact = @import("spine/work/exact.zig");
    pub const group_tests = @import("spine/work/group_tests.zig");
    pub const candidates = @import("spine/work/candidates.zig");
    pub const join_table = @import("spine/work/join_table.zig");
    pub const join = @import("spine/work/join.zig");
    pub const sort = @import("spine/work/sort.zig");
    pub const limit = @import("spine/work/limit.zig");
    pub const window = @import("spine/work/window.zig");
    pub const copy = @import("spine/work/copy.zig");
};
pub const output = struct {
    pub const jsonl = @import("spine/output/jsonl.zig");
};

test {
    std.testing.refAllDecls(work);
    std.testing.refAllDecls(output);
    _ = drive;
}

test "spine contracts and checked tile dispatch" {
    const C = contract;
    std.testing.refAllDecls(C);
    std.testing.refAllDecls(C.Reader);
    const Count = struct {
        pub const Reply = C.Reply;
        n: u64 = 0,
        fn take(self: *@This(), t: C.Tile) anyerror!Reply {
            self.n += t.len;
            return .{};
        }
    };
    const Tiles = union(enum) { tile: C.Tile };
    var counter: Count = .{};
    const reply = try Wire(Tiles, Count, .{Count.take}).send(&counter, .{ .tile = .{ .columns = &.{}, .len = 3 } });
    try std.testing.expect(reply.flow == .next);
    try std.testing.expectEqual(3, counter.n);
}

test "membership prunes ranges including signed endpoints and word boundaries" {
    const M = contract.Membership;
    const min = std.math.minInt(i64);
    const max = std.math.maxInt(i64);
    const sparse: M = .{ .sorted = &.{ min, -1, 1 } };
    const dense: M = .{ .dense = .{ .base = -64, .bits = &.{ @as(u64, 1) << 63, 2 } } };
    for ([_]M{ sparse, dense }) |keys| {
        try std.testing.expect(keys.contains(-1));
        try std.testing.expect(keys.contains(1));
        try std.testing.expect(!keys.contains(0));
        try std.testing.expect(!keys.mayContain(2, max));
        try std.testing.expect(keys.mayContain(min, max));
    }
    try std.testing.expect(sparse.contains(min));
    try std.testing.expect(!dense.contains(min));
}
