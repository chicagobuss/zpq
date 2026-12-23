//! Compile the boundaries without linking the CLI.
const std = @import("std");
pub const contract = @import("spine/contract.zig");
pub const Wire = @import("core/wire.zig").Wire;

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
