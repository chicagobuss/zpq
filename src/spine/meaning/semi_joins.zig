//! Where a query asks whether a key is there (`IN`, `EXISTS`). This comes after the joins are in their order, which goes
//! by who reads what.

const std = @import("std");
const c = @import("../contract.zig");
const Programs = @import("programs.zig").Programs;

/// The same query, in which a SEMI JOIN about the keys of a table that a join holds is made with that table, before it
/// is held.
///
/// TPC-H 18 wants the orders of more than 300 pieces. As it is written, that is asked once every row of lineitem has
/// found its order and its customer. Asked of the orders first, a few hundred of them are held, and few rows find one.
///
/// About the table that is read it is asked where it was. There it may well be better asked last, after joins that leave
/// few rows, and the reader can ask first if nothing before it can fail.
pub fn askedFirst(arena: std.mem.Allocator, programs: *Programs, bound: c.Bound) !c.Bound {
    var m: Moves = try .init(arena, programs, &bound);
    for (bound.relations, 0..) |relation, i| {
        if (relation.does != .join) continue;
        const join = relation.does.join;
        if (join.kind != .semi or !join.asksOnlyForKeys()) continue;
        const slots = try arena.alloc(usize, join.left_keys.len);
        const columns = for (slots, join.left_keys) |*slot, key| {
            slot.* = m.columnOf(key) orelse break false;
        } else true;
        if (!columns) continue;
        const table = try m.heldWith(relation.inputs[0], slots) orelse continue;
        m.gone[i] = true;
        try m.ask(table.id, .{ .slots = table.slots, .of = relation.inputs[1], .keys = join.right_keys });
    }
    return m.done();
}

const Moves = struct {
    arena: std.mem.Allocator,
    programs: *Programs,
    bound: *const c.Bound,
    /// By relation: how many others read it.
    readers: []usize,
    /// By relation: it is a SEMI JOIN that isn't made here any more.
    gone: []bool,
    /// By relation: the SEMI JOINs that its rows come to next.
    asks: std.AutoHashMapUnmanaged(c.RelationId, std.ArrayList(Ask)) = .empty,
    /// By relation: where it is now.
    now: []?c.RelationId,
    relations: std.ArrayList(c.Bound.Relation) = .empty,

    /// Whether these columns are among the `keys` of another relation.
    const Ask = struct { slots: []const usize, of: c.RelationId, keys: []const c.ProgramId };

    fn init(arena: std.mem.Allocator, programs: *Programs, bound: *const c.Bound) !Moves {
        const n = bound.relations.len;
        const m: Moves = .{
            .arena = arena,
            .programs = programs,
            .bound = bound,
            .readers = try arena.alloc(usize, n),
            .gone = try arena.alloc(bool, n),
            .now = try arena.alloc(?c.RelationId, n),
        };
        @memset(m.readers, 0);
        @memset(m.gone, false);
        @memset(m.now, null);
        for (bound.relations) |relation| for (relation.inputs) |input| {
            m.readers[input.index()] += 1;
        };
        for (bound.scalars) |s| m.readers[s.relation.index()] += 1;
        return m;
    }

    fn ask(m: *Moves, id: c.RelationId, one: Ask) !void {
        const here = try m.asks.getOrPutValue(m.arena, id, .empty);
        try here.value_ptr.append(m.arena, one);
    }

    fn relationAt(m: *const Moves, id: c.RelationId) c.Bound.Relation {
        return m.bound.relations[id.index()];
    }

    fn columnOf(m: *const Moves, id: c.ProgramId) ?usize {
        const program = m.programs.of(id);
        return if (program.does == .column) program.does.column else null;
    }

    /// A table that joins hold on the way to relation `id`, and has all these columns of it. Rows that it loses no longer
    /// come to anything in between, so nothing there may fail on one. It is never the side of a LEFT JOIN that is filled
    /// with NULL: a row that finds nobody there any more would still go on.
    fn heldWith(m: *const Moves, id: c.RelationId, slots: []const usize) !?struct { id: c.RelationId, slots: []const usize } {
        // Whoever else reads it wants all rows.
        if (m.readers[id.index()] != 1) return null;
        const relation = m.relationAt(id);
        const below = try m.arena.dupe(usize, slots);
        switch (relation.does) {
            .rows => |rows| {
                if (rows.filter) |filter| if (m.programs.canFail(filter)) return null;
                if (rows.project) |project| {
                    for (project) |program| if (m.programs.canFail(program)) return null;
                    for (below) |*slot| slot.* = m.columnOf(project[slot.*]) orelse return null;
                }
                return m.heldWith(relation.inputs[0], below);
            },
            .join => |join| {
                if (m.joinCanFail(join)) return null;
                const width = m.relationAt(relation.inputs[0]).schema.len;
                var held: usize = 0;
                for (below) |*slot| if (slot.* >= width) {
                    slot.* -= width;
                    held += 1;
                };
                if (held == 0) return m.heldWith(relation.inputs[0], below);
                const table = relation.inputs[1];
                if (held < slots.len or join.kind != .inner or m.readers[table.index()] != 1) return null;
                return try m.heldWith(table, below) orelse .{ .id = table, .slots = below };
            },
            .source, .group, .regroup, .window, .sort, .union_all => return null,
        }
    }

    fn joinCanFail(m: *const Moves, join: c.Join) bool {
        for (join.left_keys, join.right_keys) |left, right| {
            if (m.programs.canFail(left) or m.programs.canFail(right)) return true;
        }
        return if (join.residual) |residual| m.programs.canFail(residual) else false;
    }

    /// The query with all of that.
    fn done(m: *Moves) !c.Bound {
        var out = m.bound.*;
        if (m.asks.count() == 0) return out;
        const scalars = try m.arena.dupe(c.Bound.Scalar, out.scalars);
        for (scalars) |*s| s.relation = try m.place(s.relation);
        out.scalars = scalars;
        out.root = try m.place(out.root);
        out.relations = m.relations.items;
        return out;
    }

    /// Relation `id`, after all that it reads.
    fn place(m: *Moves, id: c.RelationId) error{OutOfMemory}!c.RelationId {
        const now = &m.now[id.index()];
        if (now.*) |there| return there;
        const relation = m.relationAt(id);
        const made = if (m.gone[id.index()]) try m.place(relation.inputs[0]) else blk: {
            const inputs = try m.arena.alloc(c.RelationId, relation.inputs.len);
            for (inputs, relation.inputs) |*input, old| input.* = try m.place(old);
            break :blk try m.add(inputs, relation.schema, relation.does);
        };
        now.* = made;
        const asks = m.asks.get(id) orelse return made;
        for (asks.items) |one| {
            const left = try m.arena.alloc(c.ProgramId, one.slots.len);
            for (left, one.slots) |*key, slot| key.* = try m.programs.column(relation.schema, slot);
            const inputs = try m.arena.dupe(c.RelationId, &.{ now.*.?, try m.place(one.of) });
            now.* = try m.add(inputs, relation.schema, .{ .join = .{ .kind = .semi, .left_keys = left, .right_keys = one.keys } });
        }
        return now.*.?;
    }

    fn add(m: *Moves, inputs: []const c.RelationId, schema: c.Schema, does: @FieldType(c.Bound.Relation, "does")) !c.RelationId {
        try m.relations.append(m.arena, .{ .inputs = inputs, .schema = schema, .does = does });
        return .of(m.relations.items.len - 1);
    }
};
