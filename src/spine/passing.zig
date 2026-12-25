//! Which rows a condition lets through. The rows step asks this of WHERE and HAVING, and a reader of its filter.
const std = @import("std");
const c = @import("contract.zig");

/// The rows of `input` for which a condition is true, as bits. False if there are none.
pub fn passing(keep: []u64, condition: c.Column, input: c.Tile) !bool {
    if (condition.lane() != .boolean) return error.ExpectedBooleanColumn;
    var any: u64 = 0;
    const few: ?u32 = if (condition.data == .dictionary) bitsOf(condition.data.dictionary.values.boolean) else null;
    for (keep, 0..) |*word, k| {
        const from = k * 64;
        const n = @min(64, input.len - from);
        var yes: [64]bool = @splat(false);
        switch (condition.data) {
            // A branch for each row would be guessed wrong half the time where half of them pass.
            .boolean => |values| if (n == 64) {
                yes = values[from..][0..64].*;
            } else @memcpy(yes[0..n], values[from..][0..n]),
            .dictionary => |d| if (few) |bits| {
                var room: [64]u32 = undefined;
                const codes = if (n == 64) d.codes[from..][0..64] else &room;
                if (n < 64) @memcpy(room[0..n], d.codes[from..][0..n]);
                for (0..8) |i| yes[i * 8 ..][0..8].* = lookUp(bits, codes[i * 8 ..][0..8].*);
                @memset(yes[n..], false);
            } else for (yes[0..n], from..) |*y, row| {
                // What a lane holds that isn't kept, or is NULL, may be anything.
                if (c.isSet(input.keep, row) and c.isSet(condition.valid, row)) y.* = d.values.boolean[d.codes[row]];
            },
            else => unreachable,
        }
        word.* = @bitCast(@as(@Vector(64, bool), yes));
        if (input.keep.len > 0) word.* &= input.keep[k];
        if (condition.valid.len > 0) word.* &= condition.valid[k];
        any |= word.*;
    }
    return any != 0;
}

/// What a condition says of each value of a dictionary, as bits, if a register has room for all.
fn bitsOf(values: []const bool) ?u32 {
    if (values.len > 32) return null;
    var bits: u32 = 0;
    for (values, 0..) |yes, code| bits |= @as(u32, @intFromBool(yes)) << @intCast(code);
    return bits;
}

/// Which of these codes have their bit set. One that nobody may read can be anything, and gets any answer.
inline fn lookUp(bits: u32, codes: @Vector(8, u32)) @Vector(8, bool) {
    const places: @Vector(8, u5) = @truncate(codes);
    return @as(@Vector(8, u32), @splat(bits)) >> places & @as(@Vector(8, u32), @splat(1)) != @as(@Vector(8, u32), @splat(0));
}

test "passing: the rows a condition is true for, with NULLs and rows left out before" {
    const t = std.testing;
    var rng = std.Random.DefaultPrng.init(7);
    const random = rng.random();
    for ([_]usize{ 1, 63, 64, 65, 200 }) |n| for (0..32) |round| {
        const words = (n + 63) / 64;
        var keep: [4]u64 = undefined;
        var valid: [4]u64 = undefined;
        for (&keep, &valid) |*k, *v| {
            k.* = random.int(u64);
            v.* = random.int(u64);
        }
        var yes: [200]bool = undefined;
        var codes: [200]u32 = undefined;
        // The same with a dictionary that has more values than a register has bits.
        var far: [200]u32 = undefined;
        var many: [70]bool = undefined;
        for (&many, 0..) |*y, i| y.* = i % 3 == 0;
        const input: c.Tile = .{ .columns = &.{}, .len = n, .keep = if (round & 1 == 0) &.{} else keep[0..words] };
        const present: []const u64 = if (round & 2 == 0) &.{} else valid[0..words];
        var some = false;
        for (yes[0..n], codes[0..n], far[0..n], 0..) |*y, *code, *other, i| {
            y.* = round & 4 == 0 and random.boolean();
            const read = c.isSet(input.keep, i) and c.isSet(present, i);
            code.* = if (read) @intFromBool(y.*) else std.math.maxInt(u32);
            const third = random.uintLessThan(u32, 23) * 3;
            other.* = if (read) third + @intFromBool(!y.*) else std.math.maxInt(u32);
            some = some or (read and y.*);
        }
        for ([_]c.Column{
            .{ .valid = present, .data = .{ .boolean = yes[0..n] } },
            .{ .valid = present, .data = .{ .dictionary = .{
                .values = .{ .boolean = &.{ false, true } },
                .codes = codes[0..n],
            } } },
            .{ .valid = present, .data = .{ .dictionary = .{ .values = .{ .boolean = &many }, .codes = far[0..n] } } },
        }) |condition| {
            var out: [4]u64 = @splat(std.math.maxInt(u64));
            try t.expectEqual(some, try passing(out[0..words], condition, input));
            for (0..words * 64) |i| {
                const wanted = i < n and yes[i] and c.isSet(input.keep, i) and c.isSet(present, i);
                try t.expectEqual(wanted, c.isSet(&out, i));
            }
        }
    };
    var out: [1]u64 = undefined;
    const ints: c.Column = .{ .data = .{ .int = &.{1} } };
    try t.expectError(error.ExpectedBooleanColumn, passing(&out, ints, .{ .columns = &.{}, .len = 1 }));
}
