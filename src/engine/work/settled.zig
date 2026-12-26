//! MIN and MAX of all rows, over a column in codes. As soon as no entry of a dictionary would change what a total says,
//! no row with that dictionary can, and the rest of them aren't looked at. In sorted data and in long row groups that
//! is nearly every row.
//!
//! A total only ever gets better, so an entry that wouldn't change it now never will. Each is asked once.
const std = @import("std");
const c = @import("../contract.zig");
const totals_of = @import("totals.zig");

/// What one worker knows of the dictionary that the argument of one total has now.
pub const Settled = struct {
    whose: ?struct { segment: u64, id: u64 } = null,
    /// So many entries, from the first one on, wouldn't change the total.
    passed: usize = 0,

    /// Whether there are totals of this kind that it's of use for.
    pub fn takes(keep: totals_of.Keep) bool {
        return switch (keep) {
            inline else => |one| @hasDecl(totals_of.Of(one), "changedBy"),
        };
    }

    /// Whether `total` stays as it is whatever rows of a tile it gets, of which `kept` are wanted. With few of them not
    /// many entries are asked, so that a large dictionary costs no more than a small part of what the rows do.
    pub fn is(s: *Settled, total: anytype, column: c.Column, segment: u64, kept: usize) bool {
        if (column.data != .dictionary) return false;
        const dictionary = column.data.dictionary;
        const id = dictionary.id orelse return false;
        if (s.whose == null or s.whose.?.segment != segment or s.whose.?.id != id) s.* = .{ .whose = .{ .segment = segment, .id = id } };
        switch (dictionary.values) {
            inline else => |values| if (comptime std.meta.Elem(@TypeOf(values)) != @TypeOf(total).Arg) unreachable else {
                const end = @min(values.len, s.passed + 16 + kept / 8);
                while (s.passed < end and !total.changedBy(values[s.passed])) s.passed += 1;
                return s.passed == values.len;
            },
        }
    }
};

test "totals: rows that can't change a MIN or MAX are left out" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var rng: std.Random.DefaultPrng = .init(t.random_seed);
    const random = rng.random();
    const doubles = [_]f64{ -std.math.inf(f64), -2, -0.0, 0.0, 3, std.math.inf(f64), std.math.nan(f64) };
    inline for (comptime std.enums.values(totals_of.Keep)) |keep| if (comptime Settled.takes(keep)) {
        const Total = totals_of.Of(keep);
        var left_out: usize = 0;
        for (0..60) |_| {
            _ = arena.reset(.retain_capacity);
            const a = arena.allocator();
            var all: Total = .{};
            var some: Total = .{};
            var s: Settled = .{};
            var values: []Total.Arg = &.{};
            var id: ?u64 = null;
            var segment: u64 = 0;
            for (0..30) |tile| {
                // A dictionary stays for some tiles. The same name in another segment is another one, and some have none.
                if (tile == 0 or random.uintLessThan(u32, 5) == 0) {
                    values = try a.alloc(Total.Arg, random.intRangeAtMost(usize, 1, 40));
                    for (values) |*value| {
                        const x = random.intRangeAtMost(i64, -9, 9);
                        value.* = switch (Total.Arg) {
                            bool => x > 0,
                            f64 => doubles[random.uintLessThan(usize, doubles.len)],
                            c.Text => try std.fmt.allocPrint(a, "{d}", .{x}),
                            else => x,
                        };
                    }
                    if (random.boolean()) segment += 1 else id = (id orelse 0) + 1;
                    if (random.uintLessThan(u32, 6) == 0) id = null;
                    if (id == null) segment += 1;
                }
                const rows = try a.alloc(Total.Arg, random.uintLessThan(usize, 12));
                for (rows) |*row| row.* = values[random.uintLessThan(usize, values.len)];
                const column: c.Column = .{ .data = .{ .dictionary = .{
                    .values = @unionInit(c.Plain, switch (Total.Arg) {
                        bool => "boolean",
                        i64 => "int",
                        i128 => "wide",
                        f64 => "double",
                        c.Text => "bytes",
                        else => unreachable,
                    }, values),
                    .codes = &.{},
                    .id = id,
                } } };
                try all.addAll(a, rows);
                if (s.is(some, column, segment, rows.len)) left_out += rows.len else try some.addAll(a, rows);
                const want, const got = .{ try all.value(), try some.value() };
                try t.expectEqual(want == null, got == null);
                if (want) |one| switch (one) {
                    .bytes => |text| try t.expectEqualStrings(text, got.?.bytes),
                    // Zero has a sign.
                    .double => |x| try t.expectEqual(@as(u64, @bitCast(x)), @as(u64, @bitCast(got.?.double))),
                    else => try t.expectEqual(one, got.?),
                };
            }
        }
        try t.expect(left_out > 0);
    };
}

test "totals: a large dictionary is asked a little at a time" {
    const t = std.testing;
    const values: [100]i64 = @splat(5);
    const column: c.Column = .{ .data = .{ .dictionary = .{ .values = .{ .int = &values }, .codes = &.{}, .id = 1 } } };
    var s: Settled = .{};
    var total: totals_of.Of(.min_int) = .{};
    try t.expect(!s.is(total, column, 0, 64));
    try t.expectEqual(0, s.passed);
    try total.add(t.allocator, 5);
    for ([_]usize{ 24, 48, 72, 96 }) |passed| {
        try t.expect(!s.is(total, column, 0, 64));
        try t.expectEqual(passed, s.passed);
    }
    try t.expect(s.is(total, column, 0, 64));
    try t.expect(s.is(total, column, 0, 0));
    try t.expect(!s.is(total, column, 1, 0));
}
