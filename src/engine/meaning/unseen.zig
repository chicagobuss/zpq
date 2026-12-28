//! Whether anybody can tell in which order some rows of a query have come. Without an ORDER BY a join gives its rows
//! in the order of the table that it reads, and that has to be the largest (docs/output-format.md, "Join order"). Where
//! the answer is the same in any order, a join may read whichever side is less work.
//!
//! This goes by what each relation does with the rows it gets, not by what queries look like, and it is said only of
//! what is known to be so. Anything else counts as if it showed the order: a new aggregate does until somebody adds it
//! to `minds`.

const std = @import("std");
const c = @import("../contract.zig");
const Programs = @import("programs.zig").Programs;

/// By relation: whether the answer stays the same, to the last bit, in whatever order the rows of this one come. If the
/// query fails, it fails with the same message too.
pub fn of(arena: std.mem.Allocator, programs: *const Programs, bound: *const c.Bound) ![]const bool {
    const out = try arena.alloc(bool, bound.relations.len);
    @memset(out, true);
    out[bound.root.index()] = false;
    for (bound.scalars) |scalar| out[scalar.relation.index()] = false;
    var at = out.len;
    while (at > 0) {
        at -= 1;
        for (bound.relations[at].inputs, 0..) |input, side| {
            if (!try loses(arena, programs, bound, .of(at), out[at], side)) out[input.index()] = false;
        }
    }
    return out;
}

/// By relation: whether some row can be the reason that it, or one that it is made of, fails.
pub fn failing(arena: std.mem.Allocator, programs: *const Programs, bound: *const c.Bound) ![]const bool {
    const out = try arena.alloc(bool, bound.relations.len);
    for (out, bound.relations) |*fails, relation| {
        fails.* = for (relation.inputs) |input| {
            if (out[input.index()]) break true;
        } else canFail(programs, bound.sources, relation);
    }
    return out;
}

/// Whether some row can be the reason that `relation` itself fails.
pub fn canFail(programs: *const Programs, sources: []const c.Source, relation: c.Bound.Relation) bool {
    return switch (relation.does) {
        // A value that has no place in the column's type.
        .source => |source| for (source.columns) |slot| {
            const risky = sources[source.id.index()].may_not_fit;
            const own = slot.physical() orelse continue;
            if (std.mem.indexOfScalar(c.ColumnId, risky, own.id) != null) break true;
        } else false,
        .rows => |rows| (rows.filter != null and programs.canFail(rows.filter.?)) or
            (rows.project != null and anyCanFail(programs, rows.project.?)),
        .group => |group| programs.groupCanFail(group),
        .join => |join| programs.joinCanFail(join),
        .sort => |sort| for (sort.keys) |key| {
            if (programs.canFail(key.expr)) break true;
        } else false,
        .union_all, .regroup => false,
        .window => true,
    };
}

/// Whether relation `id` makes the same of its input number `side` in any order. `unseen`: nobody sees that of its own.
fn loses(
    arena: std.mem.Allocator,
    programs: *const Programs,
    bound: *const c.Bound,
    id: c.RelationId,
    unseen: bool,
    side: usize,
) !bool {
    const relation = bound.relations[id.index()];
    // Of several rows that fail, the first one is in the message.
    switch (relation.does) {
        .source, .window => return false,
        .union_all => return unseen,
        .regroup => |group| return unseen or group.keys.len == 0,
        .rows => |rows| {
            if (rows.filter) |filter| if (programs.canFail(filter)) return false;
            if (rows.project) |project| if (anyCanFail(programs, project)) return false;
            return unseen;
        },
        .group => |group| {
            if (programs.groupCanFail(group)) return false;
            for (group.calls) |call| if (minds(call.kind)) return false;
            // Keys that are equal look the same: a zero is kept without its sign. But groups come as their first rows
            // did.
            return unseen or group.keys.len == 0;
        },
        .sort => |sort| {
            for (sort.keys) |key| if (programs.canFail(key.expr)) return false;
            if (unseen and sort.limit == null and sort.offset == 0) return true;
            // Rows that are alike in all it sorts by stay in the order they came in.
            const by = try arena.alloc(?usize, sort.keys.len);
            for (by, sort.keys) |*slot, key| slot.* = columnOf(programs, key.expr);
            return tellApart(programs, bound, relation.inputs[0], by);
        },
        .join => |join| {
            if (anyCanFail(programs, join.left_keys) or anyCanFail(programs, join.right_keys)) return false;
            if (join.residual) |residual| if (programs.canFail(residual)) return false;
            return unseen or side == 1 and join.asksOnlyForKeys();
        },
    }
}

/// Whether a call can come to something else if its rows come in another order, with DISTINCT or without.
pub fn minds(kind: @FieldType(c.Call, "kind")) bool {
    return switch (kind) {
        .count => false,
        // Doubles are added up exactly and rounded once.
        .sum, .avg => false,
        // -0 is less than 0, all NaNs are one, and texts that are equal are the same.
        .min, .max => false,
        // These go by which of several rows is first, or by the order of all, or nobody has shown yet that they don't.
        else => true,
    };
}

/// Whether no two rows of relation `from` are alike in all the columns `by`, because these have all the keys of a
/// grouping. Null stands for something that isn't a column.
fn tellApart(programs: *const Programs, bound: *const c.Bound, from: c.RelationId, by: []?usize) bool {
    var id = from;
    while (true) {
        const relation = bound.relations[id.index()];
        switch (relation.does) {
            .rows => |rows| if (rows.project) |project| for (by) |*slot| {
                slot.* = columnOf(programs, project[slot.* orelse continue]);
            },
            .sort => {},
            inline .group, .regroup => |group| return for (0..group.keys.len) |key| {
                if (std.mem.indexOfScalar(?usize, by, key) == null) break false;
            } else true,
            .source, .join, .window, .union_all => return false,
        }
        id = relation.inputs[0];
    }
}

fn columnOf(programs: *const Programs, id: c.ProgramId) ?usize {
    const program = programs.of(id);
    return if (program.does == .column) program.does.column else null;
}

fn anyCanFail(programs: *const Programs, all: []const c.ProgramId) bool {
    return for (all) |one| {
        if (programs.canFail(one)) break true;
    } else false;
}
