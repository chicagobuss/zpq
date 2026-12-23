//! What somebody remembers about each entry of a dictionary, so that rows with the same entry ask for it only once.
const std = @import("std");
const c = @import("contract.zig");

pub fn PerEntry(comptime T: type) type {
    return struct {
        /// By code, and with NULL as the last one.
        of: []T = &.{},
        /// Room for more entries than this dictionary may have.
        room: []T = &.{},
        /// Which dictionary that is. A name holds only within a segment: the next arm of a UNION ALL can use it again.
        whose: ?struct { segment: u64, id: u64 } = null,

        const Self = @This();

        /// Whether it still knows what it learned from an earlier tile, begins with a dictionary that is new, or has no
        /// room for so many entries.
        pub const Start = enum { again, new, too_many };

        /// Get ready for a tile from `segment`. Of a new dictionary, which may have `most` entries, all is `unknown`.
        /// One without a name is new each time.
        pub fn start(
            p: *Self,
            a: std.mem.Allocator,
            segment: u64,
            dictionary: c.Dictionary,
            most: usize,
            unknown: T,
        ) !Start {
            if (p.whose) |last| if (last.segment == segment and last.id == dictionary.id) return .again;
            const n = entries(dictionary);
            if (n >= most) return .too_many;
            p.whose = null;
            if (n >= p.room.len) {
                p.deinit(a);
                p.room = try a.alloc(T, n + 1);
            }
            p.of = p.room[0 .. n + 1];
            @memset(p.of, unknown);
            if (dictionary.id) |id| p.whose = .{ .segment = segment, .id = id };
            return .new;
        }

        pub fn ofNull(p: *const Self) *T {
            return &p.of[p.of.len - 1];
        }

        pub fn deinit(p: *Self, a: std.mem.Allocator) void {
            a.free(p.room);
            p.* = .{};
        }
    };
}

pub fn entries(dictionary: c.Dictionary) usize {
    return switch (dictionary.values) {
        inline else => |values| values.len,
    };
}

test "per entry: what is known holds for one dictionary of one segment" {
    const t = std.testing;
    var p: PerEntry(u8) = .{};
    defer p.deinit(t.allocator);
    const three: c.Dictionary = .{ .values = .{ .int = &.{ 5, 6, 7 } }, .codes = &.{}, .id = 1 };
    try t.expectEqual(.too_many, try p.start(t.allocator, 0, three, 3, 9));
    try t.expectEqual(.new, try p.start(t.allocator, 0, three, 4, 9));
    try t.expectEqualSlices(u8, &.{ 9, 9, 9, 9 }, p.of);
    p.of[1] = 0;
    p.ofNull().* = 1;
    try t.expectEqual(.again, try p.start(t.allocator, 0, three, 4, 9));
    try t.expectEqualSlices(u8, &.{ 9, 0, 9, 1 }, p.of);
    // The same name in another segment, another name, and none.
    try t.expectEqual(.new, try p.start(t.allocator, 1, three, 4, 9));
    try t.expectEqualSlices(u8, &.{ 9, 9, 9, 9 }, p.of);
    var other = three;
    other.id = 2;
    try t.expectEqual(.new, try p.start(t.allocator, 1, other, 4, 9));
    other.id = null;
    other.values = .{ .int = &.{} };
    for (0..2) |_| try t.expectEqual(.new, try p.start(t.allocator, 1, other, 4, 9));
    try t.expectEqual(1, p.of.len);
    // One that is refused leaves nothing behind that a later tile could take for its own.
    try t.expectEqual(.new, try p.start(t.allocator, 1, three, 4, 9));
    other = .{ .values = .{ .int = &.{ 1, 2, 3, 4 } }, .codes = &.{}, .id = 3 };
    try t.expectEqual(.too_many, try p.start(t.allocator, 1, other, 4, 9));
    try t.expectEqual(.again, try p.start(t.allocator, 1, three, 4, 9));
}
