//! Whether an answer has fields of groups as they stand in their files. Written to Parquet as flat columns, they would
//! have lost their group without a word. So such an answer is refused until whole groups can be written.
const std = @import("std");
const c = @import("../contract.zig");
const Diag = @import("../../core/diag.zig").Diag;
const Programs = @import("programs.zig").Programs;

pub fn refuse(bound: *const c.Bound, programs: *const Programs) error{UnsupportedColumn}!void {
    for (bound.relations[bound.root.index()].schema, 0..) |field, slot| if (isField(bound, programs, bound.root, slot)) {
        Diag.set(programs.diag, field.name, .{ .unsupported = .of("Writing a field of a group to a Parquet file") });
        return error.UnsupportedColumn;
    };
}

/// Whether column `slot` of relation `id` is such a field in any of its rows.
fn isField(bound: *const c.Bound, programs: *const Programs, id: c.RelationId, slot: usize) bool {
    const relation = &bound.relations[id.index()];
    const program = switch (relation.does) {
        .source => |source| {
            for (bound.sources[source.id.index()].nested) |one| if (one.column == source.columns[slot].column) return true;
            return false;
        },
        .join => {
            const width = bound.relations[relation.inputs[0].index()].schema.len;
            const right = slot >= width;
            return isField(bound, programs, relation.inputs[@intFromBool(right)], if (right) slot - width else slot);
        },
        .union_all => {
            for (relation.inputs) |input| if (isField(bound, programs, input, slot)) return true;
            return false;
        },
        .sort => return isField(bound, programs, relation.inputs[0], slot),
        .window => {
            const width = bound.relations[relation.inputs[0].index()].schema.len;
            return slot < width and isField(bound, programs, relation.inputs[0], slot);
        },
        .rows => |rows| if (rows.project) |all| all[slot] else return isField(bound, programs, relation.inputs[0], slot),
        .group => |grouping| if (slot < grouping.keys.len) grouping.keys[slot] else return false,
    };
    const does = programs.of(program).does;
    return does == .column and isField(bound, programs, relation.inputs[0], does.column);
}
