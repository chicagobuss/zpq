//! For a sort with a limit: which segments to visit first, and what the ones after them can still hold.
const std = @import("std");
const C = @import("../contract.zig");
const Segment = @import("cuts.zig").Segment;
const facts = @import("facts.zig");
const A = std.mem.Allocator;

/// The best value any row of a segment can have, as far as its footer says.
const Best = union(enum) {
    /// Visited first, since it could be anything.
    unknown,
    null,
    is: C.Plain,
    /// The cuts leave no row. Visited last, and nobody has to expect anything from it.
    nothing,
};

pub const Visits = struct {
    /// Places in the file, in the order to go.
    order: []const usize,
    rests: []const C.Rest,
    /// See `C.Reader.promising`.
    promising: ?usize,

    pub fn rest(v: Visits, n: usize) C.Rest {
        return if (n < v.rests.len) v.rests[n] else .{};
    }
};

/// What the footer says of one segment. Its text, if any, still points into the footer's entries.
pub const Look = struct {
    best: Best,
    sure: ?Sure,

    /// The same for `reach`: as if the cuts left all rows of a segment that isn't ruled out.
    pub fn ahead(a: A, by: C.BestFirst, schema: C.Schema, s: Segment, cuts: []const C.Cut) !Look {
        var look: Look = try .at(a, by, schema, s, cuts);
        if (look.best != .nothing) look.sure = try .of(a, by, schema[by.column.index()], s);
        return look;
    }

    /// Its footer and the cuts leave no row.
    pub const nothing: Look = .{ .best = .nothing, .sure = null };

    pub fn at(a: A, by: C.BestFirst, schema: C.Schema, s: Segment, cuts: []const C.Cut) !Look {
        const field = schema[by.column.index()];
        return .{
            .best = if (s.rows == 0 or s.judge(cuts) == .none) .nothing else try of(a, by, field, s),
            // Cuts leave rows out, and no footer says how many.
            .sure = if (cuts.len == 0 and by.wanted != null) try .of(a, by, field, s) else null,
        };
    }
};

/// How many segments such a sort has to look at, as far as the footers know. Where a condition leaves fewer rows than
/// they say, there are more to look at.
pub fn reach(a: A, by: C.BestFirst, schema: C.Schema, looks: []const Look) !usize {
    var left: usize = 0;
    for (looks) |look| left += @intFromBool(look.best != .nothing);
    const its = try visits(a, by, schema, looks) orelse return left;
    return @min(left, its.promising orelse left);
}

/// Null if no footer says anything: then the order of the file is as good as any.
pub fn visits(a: A, by: C.BestFirst, schema: C.Schema, looks: []const Look) !?Visits {
    const field = schema[by.column.index()];
    const all = try a.alloc(Best, looks.len);
    const order = try a.alloc(usize, looks.len);
    var known = false;
    for (all, order, looks, 0..) |*best, *place, look, i| {
        place.* = i;
        best.* = look.best;
        known = known or best.* == .is or best.* == .null;
    }
    if (!known) return null;
    const By = struct { by: C.BestFirst, all: []const Best };
    std.mem.sort(usize, order, By{ .by = by, .all = all }, struct {
        fn before(x: By, i: usize, j: usize) bool {
            return compare(x.by, x.all[i], x.all[j]) == .lt; // equal ones keep the order of the file
        }
    }.before);
    const rests = try a.alloc(C.Rest, looks.len);
    for (rests, 1..) |*rest, next| rest.* = .{
        // They are sorted, so the next is the best of all that follow.
        .best = if (next == order.len) null else switch (all[order[next]]) {
            .unknown, .nothing => null,
            .null => .{ .valid = &.{0}, .data = switch (field.lane()) {
                .boolean => .{ .boolean = &.{false} },
                .int => .{ .int = &.{0} },
                .wide => .{ .wide = &.{0} },
                .double => .{ .double = &.{0} },
                .bytes => .{ .bytes = &.{""} },
            } },
            .is => |plain| switch (plain) {
                inline else => |one, tag| .{ .data = @unionInit(@FieldType(C.Column, "data"), @tagName(tag), one) },
            },
        },
    };
    const known_to = for (0..rests.len) |i| {
        if (rests[rests.len - 1 - i].best != null) break rests.len - i;
    } else 0;
    for (rests[0..known_to], 1..) |*rest, next| rest.later = rests[next..known_to];
    const ordered = try a.alloc(Best, looks.len);
    for (ordered, order) |*best, place| best.* = all[place];
    const promising = if (by.wanted) |n| try enough(a, by, looks, ordered, n) else null;
    return .{ .order = order, .rests = rests, .promising = promising };
}

/// How many of the first visits surely hold `wanted` rows better than all that follow, if the footers are right. Rows
/// that are only as good don't count, since the sort may have more keys. Null if it takes all, or if nobody knows.
fn enough(
    a: A,
    by: C.BestFirst,
    looks: []const Look,
    ordered: []const Best,
    wanted: usize,
) !?usize {
    const sure = try a.alloc(Sure, looks.len);
    var known: usize = 0;
    for (looks) |look| if (look.sure) |one| {
        sure[known] = one;
        known += 1;
    };
    std.mem.sort(Sure, sure[0..known], by, struct {
        fn before(x: C.BestFirst, i: Sure, j: Sure) bool {
            return compare(x, i.worst, j.worst) == .lt;
        }
    }.before);
    var rows: usize = 0;
    var next: usize = 0;
    // Whatever is better than the best of visit `n` can only come before it.
    for (ordered[1..], 1..) |best, n| {
        while (next < known and compare(by, sure[next].worst, best) == .lt) : (next += 1) rows +|= sure[next].rows;
        if (rows >= wanted) return n;
    }
    return null;
}

/// So many rows of a segment are no worse than this.
const Sure = struct {
    worst: Best,
    rows: usize,

    fn of(a: A, by: C.BestFirst, field: C.Field, s: Segment) !?Sure {
        const footer = s.footer orelse return null;
        const known = facts.chunk(footer.meta, footer.rg, by.column.index(), field) orelse return null;
        const nulls = known.nulls orelse return null;
        switch (known.bounds orelse return null) {
            inline else => |span, tag| {
                if (tag == .double and known.nans != @as(?u64, 0)) return null;
                const one = (if (by.direction == .asc) span.upper else span.lower) orelse return null;
                return .{
                    .worst = .{ .is = @unionInit(C.Plain, @tagName(tag), try a.dupe(@TypeOf(one), &.{one})) },
                    // Those that are NULL are better than any value, or worse.
                    .rows = if (by.nulls == .first) s.rows else s.rows -| std.math.lossyCast(usize, nulls),
                };
            },
        }
    }
};

/// A NULL that comes first is the best there is. So is a NaN when the largest value is wanted, and bounds don't tell of
/// either: only their counts do.
fn of(a: A, by: C.BestFirst, field: C.Field, s: Segment) !Best {
    const footer = s.footer orelse return .unknown;
    const known = facts.chunk(footer.meta, footer.rg, by.column.index(), field) orelse return .unknown;
    if (by.nulls == .first or known.bounds == null) {
        const nulls = known.nulls orelse return .unknown;
        if (nulls == s.rows or by.nulls == .first and nulls > 0) return .null;
    }
    const bounds = known.bounds orelse return .unknown;
    switch (bounds) {
        inline else => |span, tag| {
            if (tag == .double and by.direction == .desc and known.nans != @as(?u64, 0)) return .unknown;
            const one = (if (by.direction == .asc) span.lower else span.upper) orelse return .unknown;
            return .{ .is = @unionInit(C.Plain, @tagName(tag), try a.dupe(@TypeOf(one), &.{one})) };
        },
    }
}

fn compare(by: C.BestFirst, x: Best, y: Best) std.math.Order {
    if (x == .is and y == .is) {
        const o = switch (x.is) {
            .bytes => |v| std.mem.order(u8, v[0], y.is.bytes[0]),
            .boolean => |v| std.math.order(@intFromBool(v[0]), @intFromBool(y.is.boolean[0])),
            inline else => |v, tag| std.math.order(v[0], @field(y.is, @tagName(tag))[0]),
        };
        return if (by.direction == .asc) o else o.invert();
    }
    return std.math.order(rank(by, x), rank(by, y));
}
fn rank(by: C.BestFirst, x: Best) u8 {
    return switch (x) {
        .unknown => 0,
        .null => if (by.nulls == .first) 1 else 3,
        .is => 2,
        .nothing => 4,
    };
}
