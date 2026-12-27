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

/// The values of these codes, as if they had never been in a dictionary. A lane that `some` leaves out can have any code
/// and gets a value that says nothing. Without `some` all are wanted.
pub fn valuesOf(a: std.mem.Allocator, from: c.Plain, codes: []const u32, some: []const u64) !@FieldType(c.Column, "data") {
    switch (from) {
        inline else => |values, lane| {
            const T = std.meta.Elem(@TypeOf(values));
            const nothing: T = switch (lane) {
                .boolean => false,
                .bytes => "",
                else => 0,
            };
            const to = try a.alloc(T, codes.len);
            if (some.len == 0) {
                for (to, codes) |*value, code| value.* = values[code];
            } else for (some[0 .. (codes.len + 63) / 64], 0..) |word, k| {
                const end = @min(codes.len, k * 64 + 64);
                const out = to[k * 64 .. end];
                const own = codes[k * 64 .. end];
                if (word == 0) {
                    @memset(out, nothing);
                } else if (word == ~@as(u64, 0)) {
                    for (out, own) |*value, code| value.* = values[code];
                } else for (out, own, 0..) |*value, code, i| {
                    value.* = if (word >> @intCast(i) & 1 != 0) values[code] else nothing;
                }
            }
            return @unionInit(@FieldType(c.Column, "data"), @tagName(lane), to);
        },
    }
}

/// The same without a copy, if these codes follow each other. For whoever is done with them before the dictionary goes.
pub fn valuesAt(from: c.Plain, codes: []const u32) ?@FieldType(c.Column, "data") {
    if (codes.len == 0) return null;
    var apart = false;
    for (codes[1..], codes[0 .. codes.len - 1]) |code, before| apart = apart or code -% before != 1;
    if (apart) return null;
    return switch (from) {
        inline else => |values, lane| @unionInit(@FieldType(c.Column, "data"), @tagName(lane), values[codes[0]..][0..codes.len]),
    };
}

test "per entry: values are only taken as they lie if they follow each other" {
    const t = std.testing;
    const from: c.Plain = .{ .int = &.{ 5, 6, 7, 8 } };
    try t.expectEqualSlices(i64, &.{ 6, 7, 8 }, valuesAt(from, &.{ 1, 2, 3 }).?.int);
    try t.expectEqualSlices(i64, &.{5}, valuesAt(from, &.{0}).?.int);
    for ([_][]const u32{ &.{}, &.{ 0, 2 }, &.{ 1, 0 }, &.{ 2, 2 }, &.{ 0, 1, 3 }, &.{ 3, 0 } }) |codes|
        try t.expectEqual(null, valuesAt(from, codes));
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
