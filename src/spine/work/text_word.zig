//! A text as one word: where it is and how long it is.
//!
//! The lower 48 bits are an address, which no system gives more of unless it's asked to, and the others the length. Of
//! a text that is too long for them the address is that of a slice, which says both. A text that is `put` somewhere has
//! it in front of it. The empty one is the word 0.
const std = @import("std");
const bytes = @import("../../core/bytes.zig");
const Column = @import("../contract.zig").Column;
const Text = @import("../contract.zig").Text;
const Texts = @import("kept.zig").Texts;

const address = 48;
const long = std.math.maxInt(u16);

/// How many bytes a text of this length takes.
pub inline fn room(len: usize) usize {
    return if (len < long) len else @sizeOf(Text) + len;
}

/// Copy a text to where there is room for it in one piece.
pub inline fn put(texts: *Texts, some: Text) u64 {
    if (some.len < long) return wordOf(some.len, texts.put(some).ptr);
    const front = texts.put(&@as([@sizeOf(Text)]u8, @splat(0)));
    const own = texts.put(some);
    @memcpy(@constCast(front), std.mem.asBytes(&own));
    return wordOf(long, front.ptr);
}

/// The word of a text that stays in this lane of a column.
pub inline fn lent(some: Text, column: Column, lane: usize) u64 {
    if (some.len < long) return wordOf(some.len, some.ptr);
    return wordOf(long, switch (column.data) {
        .bytes => |values| &values[lane],
        .dictionary => |dictionary| &dictionary.values.bytes[dictionary.codes[lane]],
        else => unreachable,
    });
}

/// Of a text that is there already and shorter than `long`.
pub inline fn wordOf(len: usize, place: anytype) u64 {
    if (len == 0) return 0;
    const at: u64 = @intFromPtr(place);
    std.debug.assert(at >> address == 0);
    return @as(u64, len) << address | at;
}

pub inline fn text(word: u64) Text {
    if (word == 0) return "";
    const at: usize = @intCast(word & (1 << address) - 1);
    const len: usize = @intCast(word >> address);
    if (len == long) return @as(*align(1) const Text, @ptrFromInt(at)).*;
    return @as([*]const u8, @ptrFromInt(at))[0..len];
}

/// Have it on its way to the cache before someone reads it. The empty one is nowhere, and that does no harm.
pub inline fn fetch(word: u64) void {
    @prefetch(@as([*]allowzero const u8, @ptrFromInt(@as(usize, @intCast(word & (1 << address) - 1)))), .{});
}

/// Whether two texts are as long, and if so, have both on their way.
pub inline fn fetchBoth(a: u64, b: u64) bool {
    if (a >> address != b >> address) return false;
    if (a != b) {
        fetch(a);
        fetch(b);
    }
    return true;
}

pub inline fn is(word: u64, some: Text) bool {
    return word >> address == @min(some.len, long) and bytes.keyEql(text(word), some);
}

pub inline fn same(a: u64, b: u64) bool {
    return a == b or a >> address == b >> address and bytes.keyEql(text(a), text(b));
}

test "texts of all lengths are what they were, and only equal ones are the same" {
    const t = std.testing;
    const a = t.allocator;
    var texts: Texts = .{};
    defer texts.deinit(a);
    const all = try a.alloc(u8, 3 * long);
    defer a.free(all);
    for (all, 0..) |*byte, i| byte.* = @truncate(i *% 31 >> 3);
    const lengths = [_]usize{ 0, 1, 7, 8, 9, 200, long - 1, long, long + 1, 2 * long, 3 * long };
    var words: [lengths.len]u64 = undefined;
    for (&words, lengths) |*word, len| {
        try texts.makeRoom(a, room(len), false);
        word.* = put(&texts, all[0..len]);
    }
    for (words, lengths, 0..) |word, len, i| {
        fetch(word);
        try t.expectEqualSlices(u8, all[0..len], text(word));
        const column: Column = .{ .data = .{ .bytes = &.{ "", all[0..len] } } };
        try t.expect(same(word, lent(all[0..len], column, 1)));
        for (lengths, 0..) |other, j| try t.expectEqual(i == j, is(word, all[0..other]));
        for (words, 0..) |other, j| try t.expectEqual(i == j, same(word, other));
        // The same text somewhere else, and one that differs in its last byte.
        try texts.makeRoom(a, room(len), true);
        const again = put(&texts, all[0..len]);
        try t.expect(same(word, again));
        if (len == 0) continue;
        all[len - 1] +%= 1;
        defer all[len - 1] -%= 1;
        try t.expect(!is(word, all[0..len]));
    }
}
