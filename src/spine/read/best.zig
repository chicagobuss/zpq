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

    pub fn rest(v: Visits, n: usize) C.Rest {
        return if (n < v.rests.len) v.rests[n] else .{};
    }
};

/// Null if no footer says anything: then the order of the file is as good as any.
pub fn visits(a: A, by: C.BestFirst, schema: C.Schema, segments: []const Segment, cuts: []const C.Cut) !?Visits {
    const field = schema[by.column.index()];
    const all = try a.alloc(Best, segments.len);
    const order = try a.alloc(usize, segments.len);
    var known = false;
    for (all, order, segments, 0..) |*best, *place, s, i| {
        place.* = i;
        best.* = if (s.rows == 0 or s.judge(cuts) == .none) .nothing else try of(a, by, field, s);
        known = known or best.* == .is or best.* == .null;
    }
    if (!known) return null;
    const By = struct { by: C.BestFirst, all: []const Best };
    std.mem.sort(usize, order, By{ .by = by, .all = all }, struct {
        fn before(x: By, i: usize, j: usize) bool {
            return compare(x.by, x.all[i], x.all[j]) == .lt; // equal ones keep the order of the file
        }
    }.before);
    const rests = try a.alloc(C.Rest, segments.len);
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
    return .{ .order = order, .rests = rests };
}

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
