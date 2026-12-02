//! The counts a source position is built from, as scalars that depend on nothing else in zpq, so that every boundary
//! can be exercised on any target, a 32-bit one included, without building anything large.
const std = @import("std");

/// A source position packs the work item in its high 32 bits and the row in its low 32 (`firstPosition`). It names a
/// row only if there are at most 2^32 items and every item has at most 2^32 rows: the last ordinal of a full item is
/// 2^32 - 1, the last the low field holds. A count of exactly 2^32 is representable; one more is not.
pub const limit: u64 = 1 << 32;

/// What admission learns about a work list, one item at a time.
pub const Tally = struct {
    items: u64 = 0,
    /// The most rows any one item holds.
    most: u64 = 0,
    /// Rows across the items, in the type the owner counts rows in.
    rows: usize = 0,

    /// Count one more item that holds `num_rows` rows. False, with nothing changed, when the item cannot be used: a
    /// negative count (a corrupt footer), a count whose last ordinal the row field cannot hold, a count `usize` cannot
    /// represent (a 32-bit target meeting exactly 2^32 rows), a total that overflows `usize`, or an item past the item
    /// field. The caller declines before it writes anything.
    pub fn add(t: *Tally, num_rows: i64) bool {
        if (num_rows < 0 or t.items >= limit) return false;
        const n: u64 = @intCast(num_rows);
        if (n > limit) return false;
        const here = std.math.cast(usize, n) orelse return false;
        const total = std.math.add(usize, t.rows, here) catch return false;
        t.items += 1;
        t.most = @max(t.most, n);
        t.rows = total;
        return true;
    }
};

const testing = std.testing;
const wide = @bitSizeOf(usize) > 32;

test "position counts: row counts either side of the 32-bit limit, on this target's usize" {
    const target = @import("builtin").target;
    std.debug.print(
        "position counts target {s}-{s}-{s} usize {d} bits\n",
        .{ @tagName(target.cpu.arch), @tagName(target.os.tag), @tagName(target.abi), @bitSizeOf(usize) },
    );
    const cases = [_]struct { rows: i64, fits: bool }{
        .{ .rows = 0, .fits = true },
        .{ .rows = 1, .fits = true },
        .{ .rows = 0x7fff_ffff, .fits = true },
        .{ .rows = 0xffff_ffff, .fits = true },
        // Exactly 2^32 rows: the last ordinal, 2^32 - 1, fits the position's row field, so a host whose usize can count
        // them admits the item and a 32-bit host declines it.
        .{ .rows = 0x1_0000_0000, .fits = wide },
        .{ .rows = 0x1_0000_0001, .fits = false },
        .{ .rows = 1 << 53, .fits = false },
        .{ .rows = std.math.maxInt(i64), .fits = false },
        .{ .rows = -1, .fits = false },
        .{ .rows = std.math.minInt(i64), .fits = false },
    };
    for (cases) |c| {
        var t: Tally = .{};
        try testing.expectEqual(c.fits, t.add(c.rows));
        if (c.fits) {
            try testing.expectEqual(@as(u64, 1), t.items);
            try testing.expectEqual(@as(u64, @intCast(c.rows)), t.most);
            try testing.expectEqual(@as(usize, @intCast(c.rows)), t.rows);
        } else {
            // A refused item changes nothing.
            try testing.expectEqual(Tally{}, t);
        }
    }
}

test "position counts: the item field and the usize total are bounded without a giant list" {
    // The last item index is 2^32 - 1: the list may hold 2^32 items and not one more.
    var t: Tally = .{ .items = limit - 1 };
    try testing.expect(t.add(1));
    try testing.expectEqual(limit, t.items);
    const before = t;
    try testing.expect(!t.add(1));
    try testing.expectEqual(before, t);

    // A total that would overflow usize is declined, one short of it is not.
    var near: Tally = .{ .rows = std.math.maxInt(usize) - 1 };
    try testing.expect(near.add(1));
    try testing.expectEqual(@as(usize, std.math.maxInt(usize)), near.rows);
    try testing.expect(!near.add(1));
    try testing.expect(!near.add(0x7fff_ffff));
    try testing.expectEqual(@as(usize, std.math.maxInt(usize)), near.rows);
}

test "position counts: a work list of exact-limit row groups is admitted where usize can count it" {
    var t: Tally = .{};
    const first = t.add(0x1_0000_0000);
    try testing.expectEqual(wide, first);
    if (wide) {
        try testing.expectEqual(limit, t.most);
        // Two such items still index separately (item field), though their total is 2^33 rows.
        try testing.expect(t.add(0x1_0000_0000));
        try testing.expectEqual(@as(usize, 2 * limit), t.rows);
    }
}
