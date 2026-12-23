//! The groups of an answer that is written to a format with groups. The binder hands a group on as its fields, and for
//! each group a slot that says in which rows it is there. A group that is NULL and one with nothing but NULL in it would
//! look the same without that.
const std = @import("std");
const c = @import("../contract.zig");
const Diag = @import("../../core/diag.zig").Diag;
const Name = @import("bind.zig").Name;

/// Which slots of the last relation make up the answer. As rows it has no groups. In a file a group needs its slot only
/// if it can be missing where what is around it is there. A LEFT JOIN takes away whole rows of a side, so that is said
/// by the outermost group. Bare `avg_state` items drop their mean slot in favor of their hidden `(sum, count)` slots.
pub fn wanted(arena: std.mem.Allocator, columns: []const Name, schema: c.Schema, groups: bool) ![]const bool {
    const out = try arena.alloc(bool, schema.len);
    for (out, columns, schema) |*want, name, field| {
        if (name.avg_state != null) {
            want.* = false;
        } else if (name.avg_state_hidden) {
            want.* = true;
        } else {
            want.* = !name.there or
                (groups and (name.lacks[name.path.len - 1] or (name.path.len == 1 and field.nullable)));
        }
    }
    return out;
}

/// `schema` and `slots` are those after what isn't wanted went. Null if there is neither a group nor an `avg_state`.
pub fn of(
    arena: std.mem.Allocator,
    diag: ?*Diag,
    columns: []const Name,
    schema: c.Schema,
    slots: []const ?usize,
    groups: bool,
) !?[]const c.Bound.Shape {
    const shown = for (columns, 0..) |name, n| {
        if (name.there or name.avg_state_hidden) break n;
    } else columns.len;
    var any = false;
    for (columns[0..shown]) |name| {
        if (groups and name.path.len > 0) any = true;
        if (name.avg_state != null) any = true;
        if (!groups or !name.lost) continue;
        Diag.set(diag, name.column, .{ .unsupported = .of("Writing a field of a group to a Parquet file") });
        return error.UnsupportedColumn;
    }
    if (!any) return null;
    const build: Build = .{ .arena = arena, .columns = columns, .shown = shown, .schema = schema, .slots = slots, .groups = groups };
    const all = try build.fields(0, shown, 0);
    if (groups) {
        for (all, 0..) |one, i| for (all[0..i]) |other| if (std.mem.eql(u8, one.name, other.name)) {
            Diag.setColumn(diag, one.name);
            return error.DuplicateOutputColumn;
        };
    }
    return all;
}

const Build = struct {
    arena: std.mem.Allocator,
    columns: []const Name,
    shown: usize,
    schema: c.Schema,
    slots: []const ?usize,
    groups: bool,

    /// What lies in the group that the first `depth` names of the paths of these columns lead to.
    fn fields(b: Build, from: usize, to: usize, depth: usize) error{OutOfMemory}![]const c.Bound.Shape {
        var out: std.ArrayList(c.Bound.Shape) = .empty;
        var i = from;
        while (i < to) {
            const name = b.columns[i];
            if (name.avg_state) |as| {
                try out.append(b.arena, .{ .name = name.column, .is = .{ .avg_state = .{
                    .sum = b.slots[as.sum].?,
                    .count = b.slots[as.count].?,
                    .decimal_scale = as.decimal_scale,
                } } });
                i += 1;
                continue;
            }
            if (!b.groups or name.path.len <= depth + 1) {
                const slot = b.slots[i].?;
                try out.append(b.arena, if (!b.groups or name.path.len == 0)
                    .{ .name = name.column, .is = .{ .column = .{ .slot = slot, .nullable = b.schema[slot].nullable } } }
                else
                    .{ .name = name.path[depth], .is = .{ .column = .{ .slot = slot, .nullable = name.lacks[depth] } } });
                i += 1;
                continue;
            }
            var end = i + 1;
            while (end < to and b.columns[end].isIn(name, depth + 1)) end += 1;
            const there = for (b.columns[b.shown..], b.slots[b.shown..]) |one, slot| {
                if (one.there and one.path.len == depth + 1 and one.isIn(name, depth + 1)) break slot;
            } else null;
            const inside = try b.fields(i, end, depth + 1);
            try out.append(b.arena, .{ .name = name.path[depth], .is = .{ .group = .{ .there = there, .fields = inside } } });
            i = end;
        }
        return out.items;
    }
};
