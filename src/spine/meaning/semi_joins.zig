//! Where a query asks whether a key is there: for `IN` and `EXISTS`, and to leave out rows that no one needs. This comes
//! after the joins are in their order, which goes by who reads what.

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
        try m.ask(table.id, .{ .slots = table.slots, .of = .{ .rows = relation.inputs[1] }, .keys = join.right_keys });
    }
    return m.done();
}

/// The same query, in which a grouping gets no rows whose group nobody above it will look for. TPC-H 17 asks for the
/// average quantity of a few hundred parts, so there is no need to work it out for all of them.
///
/// Which keys the other side of the join can have isn't known beforehand. But if one of its tables has the key and a
/// condition, that table can be read once more, for its keys alone. They are more than will be asked for, never fewer.
/// How many the condition leaves isn't known either, so this is only for a table that is much smaller than what is
/// grouped: then the second read costs little even if it leaves nothing out.
///
/// Nothing changes where a row that is left out could have failed, or a condition that is now tested once more could.
pub fn fewerGroups(arena: std.mem.Allocator, programs: *Programs, bound: c.Bound) !c.Bound {
    var m: Moves = try .init(arena, programs, &bound);
    for (bound.relations) |relation| {
        if (relation.does != .join) continue;
        const join = relation.does.join;
        if (join.kind != .inner and join.kind != .left) continue;
        var best: ?struct { below: Slot, table: Slot } = null;
        for (join.left_keys, join.right_keys) |left, right| {
            const asked = m.columnOf(left) orelse continue;
            const key = m.columnOf(right) orelse continue;
            const below = m.belowGroups(.{ .id = relation.inputs[1], .at = key }, false) orelse continue;
            const table = try m.withCondition(.{ .id = relation.inputs[0], .at = asked }) orelse continue;
            if (!m.meaningOf(below).eql(m.meaningOf(table))) continue;
            const rows = m.rowsOf(below.id) orelse continue;
            const again = m.rowsOf(table.id).?;
            if (again > rows / 4) continue;
            if (best == null or again < m.rowsOf(best.?.table.id).?) best = .{ .below = below, .table = table };
        }
        const found = best orelse continue;
        const slots = try arena.dupe(usize, &.{found.below.at});
        const keys = try arena.dupe(c.ProgramId, &.{try programs.column(&.{m.fieldOf(found.table)}, 0)});
        try m.ask(found.below.id, .{ .slots = slots, .of = .{ .again = found.table }, .keys = keys });
    }
    return m.done();
}

/// A column of a relation.
const Slot = struct { id: c.RelationId, at: usize };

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
    /// What `withCondition` said.
    found: std.AutoHashMapUnmanaged(Slot, ?Slot) = .empty,
    /// By relation: where it is now.
    now: []?c.RelationId,
    relations: std.ArrayList(c.Bound.Relation) = .empty,

    /// Whether these columns are among the `keys` of another relation.
    const Ask = struct {
        slots: []const usize,
        of: union(enum) {
            rows: c.RelationId,
            /// A table's column, read a second time under the same condition.
            again: Slot,
        },
        keys: []const c.ProgramId,
    };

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

    fn fieldOf(m: *const Moves, slot: Slot) c.Field {
        return m.relationAt(slot.id).schema[slot.at];
    }

    fn meaningOf(m: *const Moves, slot: Slot) c.Meaning {
        return m.fieldOf(slot).meaning;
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

    /// Where rows can be left out by this column of a grouping's rows: as far down as nothing that they come to on the
    /// way can fail, and nobody else reads them. Null if there is no such grouping.
    fn belowGroups(m: *const Moves, slot: Slot, grouped: bool) ?Slot {
        const here: ?Slot = if (grouped) slot else null;
        if (m.readers[slot.id.index()] != 1) return null;
        const relation = m.relationAt(slot.id);
        switch (relation.does) {
            .source => return here,
            .rows => |rows| {
                // Its own condition is the cheaper one, so it stays the first.
                if (rows.filter != null and m.relationAt(relation.inputs[0]).does == .source) return here;
                if (rows.filter) |filter| if (m.programs.canFail(filter)) return here;
                var at = slot.at;
                if (rows.project) |project| {
                    for (project) |program| if (m.programs.canFail(program)) return here;
                    at = m.columnOf(project[at]) orelse return here;
                }
                return m.belowGroups(.{ .id = relation.inputs[0], .at = at }, grouped) orelse here;
            },
            .group => |group| {
                if (slot.at >= group.keys.len or m.programs.groupCanFail(group)) return here;
                const at = m.columnOf(group.keys[slot.at]) orelse return here;
                return m.belowGroups(.{ .id = relation.inputs[0], .at = at }, true) orelse here;
            },
            .join => |join| {
                if (m.joinCanFail(join)) return here;
                const width = m.relationAt(relation.inputs[0]).schema.len;
                if (slot.at < width) return m.belowGroups(.{ .id = relation.inputs[0], .at = slot.at }, grouped) orelse here;
                // A row of an outer join that finds nobody there any more would still go on.
                if (join.kind != .inner) return here;
                return m.belowGroups(.{ .id = relation.inputs[1], .at = slot.at - width }, grouped) orelse here;
            },
            .regroup, .sort, .window, .union_all => return here,
        }
    }

    /// A column of a table that has a condition, with all of this column's values but NULL. Of several such tables the
    /// one with the fewest rows in its file.
    fn withCondition(m: *Moves, slot: Slot) error{OutOfMemory}!?Slot {
        if (m.found.get(slot)) |found| return found;
        const found = try m.find(slot);
        try m.found.put(m.arena, slot, found);
        return found;
    }

    fn find(m: *Moves, slot: Slot) !?Slot {
        const relation = m.relationAt(slot.id);
        switch (relation.does) {
            .source, .group, .regroup, .sort, .window, .union_all => return null,
            .rows => |rows| {
                const input = relation.inputs[0];
                const at = if (rows.project) |project| m.columnOf(project[slot.at]) orelse return null else slot.at;
                if (m.relationAt(input).does != .source) return m.withCondition(.{ .id = input, .at = at });
                const filter = rows.filter orelse return null;
                if (m.programs.canFail(filter) or m.programs.of(filter).scalars.len > 0) return null;
                return if (m.rowsOf(slot.id) != null) slot else null;
            },
            .join => |join| {
                const width = m.relationAt(relation.inputs[0]).schema.len;
                const from_left = slot.at < width;
                if (!from_left and join.kind != .inner) return null;
                const own: Slot = if (from_left)
                    .{ .id = relation.inputs[0], .at = slot.at }
                else
                    .{ .id = relation.inputs[1], .at = slot.at - width };
                var best = try m.withCondition(own);
                if (join.kind != .inner and join.kind != .semi) return best;
                // What it is equal to has the same values, on the other side.
                for (join.left_keys, join.right_keys) |left, right| {
                    const l = m.columnOf(left) orelse continue;
                    const r = m.columnOf(right) orelse continue;
                    if (own.at != if (from_left) l else r) continue;
                    const other: Slot = .{ .id = relation.inputs[@intFromBool(from_left)], .at = if (from_left) r else l };
                    if (!m.meaningOf(own).eql(m.meaningOf(other))) continue;
                    const one = try m.withCondition(other) orelse continue;
                    if (best == null or m.rowsOf(one.id).? < m.rowsOf(best.?.id).?) best = one;
                }
                return best;
            },
        }
    }

    /// How many rows the file has that relation `id` is made of.
    fn rowsOf(m: *const Moves, id: c.RelationId) ?u64 {
        const relation = m.relationAt(id);
        return switch (relation.does) {
            .source => |source| (m.bound.sources[source.id.index()].facts orelse return null).rows,
            .rows => m.rowsOf(relation.inputs[0]),
            else => null,
        };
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
            const other = switch (one.of) {
                .rows => |other| try m.place(other),
                .again => |table| try m.readAgain(table),
            };
            const inputs = try m.arena.dupe(c.RelationId, &.{ now.*.?, other });
            now.* = try m.add(inputs, relation.schema, .{ .join = .{ .kind = .semi, .left_keys = left, .right_keys = one.keys } });
        }
        return now.*.?;
    }

    /// A column of a table that has a condition. This read needs fewer columns than the other one, so it is its own.
    fn readAgain(m: *Moves, slot: Slot) !c.RelationId {
        const table = m.relationAt(slot.id);
        const file = m.relationAt(table.inputs[0]);
        const read = try m.add(&.{}, file.schema, file.does);
        const rows = table.does.rows;
        const column = if (rows.project) |project| project[slot.at] else try m.programs.column(file.schema, slot.at);
        return m.add(
            try m.arena.dupe(c.RelationId, &.{read}),
            try m.arena.dupe(c.Field, &.{m.fieldOf(slot)}),
            .{ .rows = .{ .filter = rows.filter, .project = try m.arena.dupe(c.ProgramId, &.{column}) } },
        );
    }

    fn add(m: *Moves, inputs: []const c.RelationId, schema: c.Schema, does: @FieldType(c.Bound.Relation, "does")) !c.RelationId {
        try m.relations.append(m.arena, .{ .inputs = inputs, .schema = schema, .does = does });
        return .of(m.relations.items.len - 1);
    }
};
