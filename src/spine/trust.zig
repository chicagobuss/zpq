//! What the reads of a plan take from the footers alone: which rows they leave out, or don't look at again, because of
//! bounds that nobody has checked. Two ways to answer a query with the same trust have the same rows, also where a
//! footer says something false. So one can go on where the other one has handed out rows.

const std = @import("std");
const c = @import("contract.zig");

const Belief = struct {
    source: c.SourceId,
    what: What,

    const What = union(enum) {
        cut: c.Cut,
        /// The keys of a table that holds rows of these sources.
        keys: struct { column: c.ColumnId, of: []const c.SourceId },
        /// The value that is worked out of these.
        value: struct { column: c.ColumnId, op: c.KeySet.Cmp, of: []const c.SourceId },
        /// Where all rows pass the cuts, the filter isn't evaluated.
        no_filter,
        best_first: c.BestFirst,
        first_rows: usize,
    };
};

/// Whether both attempts believe the same.
pub fn same(arena: std.mem.Allocator, one: c.Attempt, other: c.Attempt) !bool {
    const wanted = try of(arena, one);
    var left: std.ArrayList(Belief) = .fromOwnedSlice(try of(arena, other));
    if (wanted.len != left.items.len) return false;
    // The steps of the two can come in another order.
    for (wanted) |belief| {
        const at = for (left.items, 0..) |its, i| {
            if (alike(belief, its)) break i;
        } else return false;
        _ = left.orderedRemove(at);
    }
    return true;
}

fn of(arena: std.mem.Allocator, attempt: c.Attempt) ![]Belief {
    var all: std.ArrayList(Belief) = .empty;
    for (attempt.steps) |step| if (step.op == .read) {
        const read = step.op.read;
        const source = read.source;
        // What is left out because an earlier read has found all there is goes by the values.
        for (read.cuts) |cut| switch (cut) {
            .column => |its| if (!its.seen) try all.append(arena, .{ .source = source, .what = .{ .cut = cut } }),
            .any => try all.append(arena, .{ .source = source, .what = .{ .cut = cut } }),
            .positions => {},
            .keys_of => |its| if (!its.seen and its.at == .column) try all.append(arena, .{ .source = source, .what = .{
                .keys = .{ .column = its.at.column, .of = try madeOf(arena, attempt, its.producer) },
            } }),
            .scalar_cmp => |its| try all.append(arena, .{ .source = source, .what = .{
                .value = .{ .column = its.column, .op = its.op, .of = try madeOf(arena, attempt, its.producer) },
            } }),
        };
        if (read.filter) |filter| if (filter.implied) try all.append(arena, .{ .source = source, .what = .no_filter });
        if (read.best_first) |best| try all.append(arena, .{ .source = source, .what = .{ .best_first = best } });
        if (read.first_rows) |n| try all.append(arena, .{ .source = source, .what = .{ .first_rows = n } });
    };
    return all.items;
}

/// The sources that the arms of this step read.
fn madeOf(arena: std.mem.Allocator, attempt: c.Attempt, step: c.StepId) ![]const c.SourceId {
    var sources: std.ArrayList(c.SourceId) = .empty;
    for (attempt.phases) |phase| if (phase.into == step) for (phase.arms) |arm| {
        const first = attempt.steps[arm.read.index()].op;
        if (first == .read) try sources.append(arena, first.read.source);
    };
    return sources.items;
}

/// Whether two values say the same, also through slices.
fn alike(x: anytype, y: @TypeOf(x)) bool {
    switch (@typeInfo(@TypeOf(x))) {
        .@"struct" => |info| {
            inline for (info.field_names) |name| if (!alike(@field(x, name), @field(y, name))) return false;
            return true;
        },
        .@"union" => switch (x) {
            inline else => |its, tag| return y == tag and alike(its, @field(y, @tagName(tag))),
        },
        .optional => return if (x) |its| alike(its, y orelse return false) else y == null,
        .pointer => {
            if (x.len != y.len) return false;
            for (x, y) |a, b| if (!alike(a, b)) return false;
            return true;
        },
        .void => return true,
        else => return x == y,
    }
}
