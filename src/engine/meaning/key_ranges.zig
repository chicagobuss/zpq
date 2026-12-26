//! Two large tables that are joined by a whole number, and both sorted by it. Each worker gets a range of that number
//! and the row groups of both tables that may have it. So a row of either table counts in one place, whatever the
//! footers say: they only decide where the ranges end, and each worker tests the key of every row that it reads.
const std = @import("std");
const c = @import("../contract.zig");

const A = std.mem.Allocator;

/// The rows of one table that a worker answers for: from the one key up to the other, both included. Null is no end.
pub const Side = struct {
    from: ?i64 = null,
    to: ?i64 = null,
    /// And those without a key.
    nulls: bool = false,
};

/// What a worker does of the join.
pub const Range = struct {
    inputs: Side = .{},
    joined: Side = .{},
    /// The row groups of the joined table, which is one file: from the first up to the second of so many.
    groups: [3]u32 = .{ 0, 1, 1 },
};

pub const Share = struct {
    range: Range,
    /// The row groups of each of the inputs' files.
    files: []const [3]u32,
};

/// What there is to say of a join beside its keys.
pub const How = struct {
    workers: usize,
    /// The footers may be incorrect about anything but where a range had best end. Everybody reads all row groups.
    scan_all: bool = false,
    /// With `scan_all`, the rows without a key that the first share has to look at, and those that all have to.
    input_nulls: bool = false,
    joined_nulls: bool = false,
};

/// The lowest and highest key of a row group.
const Span = c.KeysPlan.Span;

fn less(_: void, x: Span, y: Span) bool {
    return if (x.lo == y.lo) x.hi < y.hi else x.lo < y.lo;
}

/// The same key is often on both sides of the end of a row group. If more than that is, a range has rows everywhere.
fn ordered(spans: []const Span) error{AlignedJoinUnordered}!void {
    for (spans, 0..) |span, i| {
        if (span.lo > span.hi) return error.AlignedJoinUnordered;
        if (i > 0 and (span.lo < spans[i - 1].hi or span.hi < spans[i - 1].hi)) return error.AlignedJoinUnordered;
    }
}

/// At most `workers` ranges, each with about as many of the inputs' row groups. No key is between two of them.
pub fn cut(a: A, inputs: []const []const Span, joined: []const Span, how: How) ![]const Share {
    try ordered(joined);
    for (inputs) |spans| try ordered(spans);
    const all = try std.mem.concat(a, Span, inputs);
    std.mem.sort(Span, all, {}, less);
    try ordered(all);
    if (how.workers == 0 or all.len == 0) return error.AlignedJoinNoKeys;
    const n = @min(how.workers, all.len);
    var out: std.ArrayList(Share) = .empty;
    var low = all[0].lo;
    for (0..n) |i| {
        const high = all[(i + 1) * all.len / n - 1].hi;
        // One key can have several row groups for itself.
        if (high < low) continue;
        const own: Span = .{ .lo = low, .hi = high };
        const files = try a.alloc([3]u32, inputs.len);
        for (files, inputs) |*file, spans| file.* = overlapping(spans, own, how.scan_all);
        try out.append(a, .{ .files = files, .range = .{
            .inputs = .{ .from = low, .to = high },
            .joined = .{ .from = low, .to = high, .nulls = how.joined_nulls },
            .groups = overlapping(joined, own, how.scan_all),
        } });
        if (high == std.math.maxInt(i64)) break;
        low = high + 1;
    }
    // All of the inputs' rows count, even if a footer doesn't know of them. The joined table may have many more on both
    // sides of the inputs' keys. Those only matter if the footers are not to be believed.
    const first = &out.items[0].range;
    const last = &out.items[out.items.len - 1].range;
    first.inputs.from = null;
    first.inputs.nulls = how.input_nulls;
    last.inputs.to = null;
    if (how.scan_all) {
        first.joined.from = null;
        last.joined.to = null;
    }
    return out.items;
}

/// The row groups that may have keys of the range, those included that share an end with it.
fn overlapping(spans: []const Span, range: Span, everything: bool) [3]u32 {
    const n: u32 = @intCast(spans.len);
    if (n == 0) return .{ 0, 0, 1 };
    if (everything) return .{ 0, n, n };
    var start: u32 = 0;
    while (start < n and spans[start].hi < range.lo) start += 1;
    var end = start;
    while (end < n and spans[end].lo <= range.hi) end += 1;
    return .{ start, end, n };
}

const t = std.testing;

test "engine: ranges of a key leave none out and have none twice" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const most = std.math.maxInt(i64);
    const least = std.math.minInt(i64);
    // A key at an end that two row groups share, gaps, and both ends of what a key can be. In two files, not in order.
    const inputs = [_][]const Span{
        &.{ .{ .lo = 8, .hi = 8 }, .{ .lo = 8, .hi = 20 }, .{ .lo = 30, .hi = most } },
        &.{ .{ .lo = least, .hi = 1 }, .{ .lo = 1, .hi = 4 } },
    };
    const joined = [_]Span{ .{ .lo = least, .hi = -5 }, .{ .lo = 1, .hi = 8 }, .{ .lo = 8, .hi = 9 }, .{ .lo = 25, .hi = 40 } };
    for (1..8) |workers| for ([_]bool{ false, true }) |scan_all| {
        const shares = try cut(a, &inputs, &joined, .{ .workers = workers, .scan_all = scan_all });
        try t.expect(shares.len <= @min(workers, 5));
        for ([_]i64{ least, least + 1, -5, 0, 1, 2, 4, 5, 7, 8, 9, 20, 25, 30, 40, most }) |key| {
            var owners: usize = 0;
            for (shares) |share| {
                const side = share.range.inputs;
                if (key < side.from orelse least or key > side.to orelse most) continue;
                owners += 1;
                try t.expect((share.range.joined.from orelse least) <= key and key <= (share.range.joined.to orelse most));
                for (inputs, share.files) |spans, groups| for (spans, 0..) |span, i| if (span.lo <= key and key <= span.hi)
                    try t.expect(groups[0] <= i and i < groups[1] and groups[2] == spans.len);
                for (joined, 0..) |span, i| if (span.lo <= key and key <= span.hi)
                    try t.expect(share.range.groups[0] <= i and i < share.range.groups[1]);
            }
            try t.expectEqual(1, owners);
        }
    };
    // A short table beside a long one: the long one's other rows are nobody's, unless the footers may be incorrect.
    const short = [_][]const Span{&.{ .{ .lo = 1, .hi = 2 }, .{ .lo = 3, .hi = 8 } }};
    const ends = (try cut(a, &short, &joined, .{ .workers = 1 }))[0];
    try t.expectEqual(Side{}, ends.range.inputs);
    try t.expectEqual(Side{ .from = 1, .to = 8 }, ends.range.joined);
    try t.expectEqual([3]u32{ 1, 3, 4 }, ends.range.groups);
    try t.expectEqual(Side{}, (try cut(a, &short, &joined, .{ .workers = 1, .scan_all = true }))[0].range.joined);

    try t.expectEqual(1, (try cut(a, &.{&.{ .{ .lo = 1, .hi = 1 }, .{ .lo = 1, .hi = 1 } }}, &.{}, .{ .workers = 2 })).len);
    try t.expectError(error.AlignedJoinNoKeys, cut(a, &.{&.{}}, &joined, .{ .workers = 2 }));
    try t.expectError(error.AlignedJoinUnordered, cut(a, &.{ &.{.{ .lo = 0, .hi = 4 }}, &.{.{ .lo = 3, .hi = 9 }} }, &joined, .{ .workers = 2 }));
}
