const std = @import("std");
const contracts = @import("contracts.zig");

pub const KeyArena = contracts.KeyArena;

test "STRGROUP stable arena records cover empty embedded-zero and multi-chunk values" {
    const a = std.testing.allocator;
    var arena: KeyArena = .{};
    defer arena.deinit(a);
    var refs: [7]u32 = undefined;
    const sizes = [_]usize{ 0, 1, 127, 65530, 65536, 131073, 3 };
    for (sizes, &refs) |n, *ref| {
        const bytes = try a.alloc(u8, n);
        defer a.free(bytes);
        @memset(bytes, 0);
        if (n > 0) bytes[n - 1] = 17;
        ref.* = try arena.put(a, bytes);
        try std.testing.expectEqualStrings(bytes, arena.get(ref.*));
    }
    for (sizes, refs) |n, ref| {
        const bytes = arena.get(ref);
        try std.testing.expectEqual(n, bytes.len);
        if (n > 0) try std.testing.expectEqual(@as(u8, 17), bytes[n - 1]);
    }
    const blocks = arena.blocks.items.len;
    var data_bytes: usize = 0;
    for (arena.blocks.items) |block| data_bytes += block.bytes.len;
    try std.testing.expectEqual(data_bytes, arena.data_bytes);
    const held = arena.held();
    arena.reset();
    try std.testing.expectEqualStrings("reuse", arena.get(try arena.put(a, "reuse")));
    try std.testing.expectEqual(blocks, arena.blocks.items.len);
    try std.testing.expectEqual(held, arena.held());
}
