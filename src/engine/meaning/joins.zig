//! Puts the joins of a query into the order they are made in. A join reads its left side and holds its right one, and
//! its rows come in the order of the left side. So of the tables that inner joins connect, the one with the most rows
//! goes to the left (docs/output-format.md, "Join order"). After it comes always the smallest that something connects
//! with those already there, but first those that don't multiply the rows. Where nobody knows whether one does, it comes
//! after those that don't and before those that do. It is known once the tables are held, and then those that don't can
//! still go ahead (`../orders.zig`).
//!
//! This goes by the query and by what its files say about themselves. It isn't told the memory limit or the number of
//! workers, since the order of the rows may depend on neither.
//!
//! Where nobody can see that order (`unseen.zig`), the largest table is held if the footers are certain that few of
//! its rows pass its conditions. A row that is held takes memory and costs more than one that is read. And once the few
//! keys are known, what is read can leave out whatever has none of them. It asks its own footers for that. So where a
//! footer says something untrue of the values, the side that is read also decides whether that is believed
//! (docs/output-format.md, "Validation and skipped data"). `--scan-all` reads the largest table and believes none.
//!
//! An equality between two tables is a key, and a key is worked out for each row of a table. If that fails, as
//! `CAST('x' AS INT)` does, the row may be one that no other row is ever compared with, and then it's no error. So for
//! a query with such a key there is a second form, which tests the equality on pairs of rows, after everything that
//! can't fail. A condition on one table that stands above the join, since it can fail too, is asked before it there.
//! The tables are in the same order in both.

const std = @import("std");
const c = @import("../contract.zig");
const order = @import("../../core/expr/join_order.zig");
const bind = @import("bind.zig");
const last_rows = @import("last_rows.zig");
const semi_joins = @import("semi_joins.zig");
const unseen = @import("unseen.zig");
const Programs = @import("programs.zig").Programs;
const Place = @import("programs.zig").Place;

/// The same query with its joins in that order, and each says which columns of its rows go on. Beside it stands a quicker
/// form, if there is one. If nothing has to be proved for that one, it stands alone.
pub fn ordered(arena: std.mem.Allocator, programs: *Programs, bound: c.Bound) !c.Bound {
    return orderedWith(arena, programs, bound, .{});
}

/// What can be switched off: see `choose.Settings`.
pub const Without = struct {
    one_form: bool = false,
    largest_read: bool = false,
    /// See `orderedAs`.
    joined: ?[]const usize = null,
};

pub fn orderedWith(arena: std.mem.Allocator, programs: *Programs, bound: c.Bound, without: Without) !c.Bound {
    const needs_pairs = needsPairs(programs, bound);
    var out = try quickest(arena, programs, bound, without, needs_pairs);
    if (!needs_pairs) return out;
    const form: Form = .{
        .largest_read = without.largest_read,
        .has_other = true,
        .on_pairs = true,
        .joined = without.joined,
    };
    const other = (try arranged(arena, programs, bound, form)).?;
    const added = try beside(arena, out, try bind.narrowed(arena, programs, other));
    out.relations = added.relations;
    out.on_pairs = .{ .root = added.root, .scalars = added.scalars };
    return out;
}

/// Whether something of a join can fail on a row that another plan wouldn't ask for it. For a single key, and with no
/// other join and no condition to ask before, none would, and `Keys.fault` is all that this takes.
fn needsPairs(programs: *const Programs, bound: c.Bound) bool {
    var n: usize = 0;
    var key_fails = false;
    var residual_fails = false;
    var asks_before = false;
    for (bound.relations) |relation| if (relation.does == .join) {
        const join = relation.does.join;
        n += 1;
        for (join.left_keys, join.right_keys) |left, right| {
            key_fails = key_fails or programs.canFail(left) or programs.canFail(right);
        }
        if (join.residual) |residual| residual_fails = residual_fails or programs.canFail(residual);
        const other = join.on_pairs orelse continue;
        if (other.keys.len < join.left_keys.len) return true;
        asks_before = asks_before or other.before[0].len + other.before[1].len > 0;
    };
    return key_fails and n > 1 or asks_before and (key_fails or residual_fails);
}

/// Without the form for keys that fail. If there will be one, the usual form is `needed` in any case: the quicker one may
/// not go by the same footers.
fn quickest(arena: std.mem.Allocator, programs: *Programs, bound: c.Bound, without: Without, needed: bool) !c.Bound {
    const form: Form = .{ .largest_read = without.largest_read, .has_other = needed, .joined = without.joined };
    const own = try arranged(arena, programs, bound, form);
    const usual = if (own) |out| try bind.narrowed(arena, programs, out) else bound;
    if (without.one_form) return usual;
    const other = try last_rows.of(arena, programs, if (own) |*out| out else &bound) orelse return usual;
    const quicker = try bind.narrowed(arena, programs, other.bound);
    if (!other.rests_on_proof and !needed and usual.scalars.len == 0) return quicker;
    const added = try beside(arena, usual, quicker);
    var both = usual;
    both.relations = added.relations;
    // Without a proof there is no need of the usual form, but for its subqueries.
    if (other.rests_on_proof or needed) both.quicker = added.root else both.root = added.root;
    return both;
}

/// Whether the rows of a relation come in the order of this table's.
pub fn beginsWith(bound: *const c.Bound, relation: c.RelationId, first: c.SourceId) bool {
    var at = bound.relations[relation.index()];
    while (true) switch (at.does) {
        .source => |source| return source.id == first,
        .rows, .join, .sort => at = bound.relations[at.inputs[0].index()],
        else => return false,
    };
}

/// One form for both the whole table and each share. Where a key might fail on an unmatched row, use the
/// pair form directly so the worker has just one grouping and one mapping of totals to answers.
pub fn orderedAlone(arena: std.mem.Allocator, programs: *Programs, bound: c.Bound) !c.Bound {
    return orderedAs(arena, programs, bound, null);
}

/// `joined` is what `Bound.joined` came to for the whole of all tables. Who has a share of one counts fewer rows and
/// values, and would find another order.
pub fn orderedAs(arena: std.mem.Allocator, programs: *Programs, bound: c.Bound, joined: ?[]const usize) !c.Bound {
    const pairs = needsPairs(programs, bound);
    const form: Form = .{ .largest_read = true, .has_other = pairs, .on_pairs = pairs, .joined = joined };
    var out = try bind.narrowed(arena, programs, try arranged(arena, programs, bound, form) orelse return bound);
    if (pairs) out.on_pairs = .{ .root = out.root, .scalars = out.scalars };
    return out;
}

/// Only joins above the borrowed group are ours to arrange. Neither a SEMI JOIN nor column pruning
/// may move into the worker's part. Keep its relation numbers, programs and schema exactly as bound.
pub fn orderedAfter(
    arena: std.mem.Allocator,
    programs: *Programs,
    bound: c.Bound,
    group: c.RelationId,
    joined: ?[]const usize,
) !c.Bound {
    const start = group.index() + 1;
    const pairs = needsPairs(programs, bound);
    const form: Form = .{ .start = start, .largest_read = true, .has_other = pairs, .on_pairs = pairs, .joined = joined };
    var out = try arranged(arena, programs, bound, form) orelse return bound;
    if (pairs) out.on_pairs = .{ .root = out.root, .scalars = out.scalars };
    return out;
}

const Form = struct {
    start: usize = 0,
    joined: ?[]const usize = null,
    /// See `Without`.
    largest_read: bool,
    /// There is the usual form and the one for keys that fail. What can fail stands in different places in the two. So a
    /// SEMI JOIN that is moved past what can't would be moved further in one of them, and other rows would come to
    /// what can. It stays where it is then.
    has_other: bool,
    /// Each join as its `on_pairs` has it.
    on_pairs: bool = false,

    /// Whether somebody has named more tables than there are. Who arranges only the last joins leaves the others.
    fn isLeft(form: Form, given: ?[]const usize) bool {
        return form.start == 0 and given != null and given.?.len > 0;
    }
};

/// The joins in their order, or null if there are none.
fn arranged(arena: std.mem.Allocator, programs: *Programs, bound: c.Bound, form: Form) !?c.Bound {
    for (bound.relations[form.start..]) |relation| {
        if (relation.does == .join) break;
    } else return null;
    var out = try inOrder(arena, programs, bound, form);
    if (form.start == 0 and !form.has_other) {
        out = try semi_joins.askedFirst(arena, programs, out);
        out = try semi_joins.fewerGroups(arena, programs, out);
    }
    const relations = try arena.dupe(c.Bound.Relation, out.relations);
    for (relations[form.start..]) |*relation| if (relation.does == .join) {
        if (form.start != 0) relation.does.join.out = try bind.passedOn(arena, programs, out.relations, relation.*);
        if (relation.does.join.left_keys.len != 0) continue;
        // Without an equality every row of the other side is a match, and so it is with a key that all rows share.
        const join = &relation.does.join;
        join.left_keys = try arena.dupe(c.ProgramId, &.{try programs.constant(c.Meaning.int64, 1)});
        join.right_keys = join.left_keys;
    };
    out.relations = relations;
    return out;
}

/// `other`, a form of the same query, with its relations behind those of `usual`.
fn beside(arena: std.mem.Allocator, usual: c.Bound, other: c.Bound) !c.Bound {
    const before = usual.relations.len;
    var out = other;
    const relations = try std.mem.concat(arena, c.Bound.Relation, &.{ usual.relations, other.relations });
    for (relations[before..]) |*relation| {
        const inputs = try arena.alloc(c.RelationId, relation.inputs.len);
        for (inputs, relation.inputs) |*input, own| input.* = .of(before + own.index());
        relation.inputs = inputs;
    }
    const scalars = try arena.dupe(c.Bound.Scalar, other.scalars);
    for (scalars) |*s| s.relation = .of(before + s.relation.index());
    out.relations = relations;
    out.scalars = scalars;
    out.root = .of(before + other.root.index());
    return out;
}

/// Everything above a join finds its columns where they were.
fn inOrder(arena: std.mem.Allocator, programs: *Programs, bound: c.Bound, form: Form) !c.Bound {
    const old = bound.relations;
    var changes = false;
    for (old[form.start..]) |relation| changes = changes or relation.does == .join and relation.does.join.on_pairs != null;
    for (old[form.start..]) |relation| {
        if (changes or joins(relation)) break;
    } else return if (form.isLeft(form.joined)) error.NotPrepared else bound;
    var o: Orderer = .{
        .on_pairs = form.on_pairs,
        .arena = arena,
        .programs = programs,
        .bound = &bound,
        .given = form.joined,
        .readers = try arena.alloc(usize, old.len),
        .sizes = try arena.alloc(Size, old.len),
        .now = try arena.alloc(c.RelationId, old.len),
        .unseen = try unseen.of(arena, programs, &bound),
        .failing = try unseen.failing(arena, programs, &bound),
    };
    @memset(o.readers, 0);
    for (old) |relation| for (relation.inputs) |input| {
        o.readers[input.index()] += 1;
    };
    for (bound.scalars) |s| o.readers[s.relation.index()] += 1;
    for (old, o.readers, o.sizes, 0..) |relation, readers, *size, i| {
        for (relation.inputs) |input| std.debug.assert(input.index() < i);
        size.* = .of(bound.sources, relation, o.sizes, readers > 1);
    }
    // The last join of a chain comes after the others, and it is the one that takes them in.
    const places = try arena.alloc(union(enum) { itself, inside, replaced, chain: Chain }, old.len);
    @memset(places, .itself);
    var at = old.len;
    while (at > form.start) {
        at -= 1;
        if (places[at] != .itself or !joins(old[at])) continue;
        const free = !form.largest_read and o.unseen[at] and !o.failing[at];
        var chain: Chain = .{ .fields = old[at].schema, .free = free };
        try o.gather(&chain, .of(at));
        const moves = try o.place(&chain);
        for (chain.links) |link| places[link.index()] = if (moves) .replaced else .inside;
        if (moves) places[at] = .{ .chain = chain };
        changes = changes or moves;
    }
    if (form.isLeft(o.given)) return error.NotPrepared;
    var out = bound;
    out.joined = o.joined.items;
    if (!changes) return out;
    try o.relations.appendSlice(arena, old[0..form.start]);
    for (o.now[0..form.start], 0..) |*now, i| now.* = .of(i);
    for (old[form.start..], o.now[form.start..], places[form.start..]) |relation, *now, place| switch (place) {
        .replaced => {},
        .chain => |chain| {
            var all = chain;
            now.* = try o.make(&all, relation.schema);
        },
        .itself, .inside => {
            const inputs = try arena.dupe(c.RelationId, relation.inputs);
            for (inputs, 0..) |*input, side| input.* = try o.asked(o.now[input.index()], o.asksBefore(relation, side));
            now.* = try o.add(inputs, relation.schema, switch (relation.does) {
                .join => |join| .{ .join = try o.inForm(join) },
                else => relation.does,
            });
        },
    };
    out.relations = o.relations.items;
    out.root = o.now[bound.root.index()];
    if (bound.scalars.len > 0) {
        const scalars = try arena.dupe(c.Bound.Scalar, bound.scalars);
        for (scalars) |*s| s.relation = o.now[s.relation.index()];
        out.scalars = scalars;
    }
    return out;
}

/// Whether this join may change places with others.
pub fn joins(relation: c.Bound.Relation) bool {
    if (relation.does != .join) return false;
    const join = relation.does.join;
    return !join.unique and (join.kind == .inner or join.kind == .left);
}

/// What inner and left joins put together, one after the other. In a row of the last one the columns of the members
/// come in the order they have here, which is that of the FROM.
const Chain = struct {
    /// Of a row of the last join.
    fields: c.Schema,
    members: std.ArrayList(Member) = .empty,
    /// Conditions on the rows of several members, as they were written. None belongs to an outer join. One that can
    /// fail on a row waits for the last join: whether a row that no other table matches gets as far as that would go by
    /// the sizes of the tables, and so would whether the query fails.
    conditions: std.ArrayList(Condition) = .empty,
    /// The relations this replaces, without the last join.
    links: []const c.RelationId = &.{},
    /// Nobody can see the order of the last join's rows, and no row can make it fail.
    free: bool,
    instead: @FieldType(c.Join, "instead") = null,
    /// The members in the order to join them in.
    order: []usize = &.{},
    /// By column of a row before `workOutKeys`: where it is after that.
    slots: ?[]const ?Place = null,
};

const Condition = struct {
    program: c.ProgramId,
    /// Those of a later part are asked after all of an earlier one. See `Join.OnPairs.Parts`.
    part: Part,
    asked: bool = false,

    const Part = enum { sure, equal, rest };

    fn of(programs: *const Programs, program: c.ProgramId) Condition {
        return .{ .program = program, .part = if (programs.canFail(program)) .rest else .sure };
    }
};

const Member = struct {
    relation: c.RelationId,
    /// Its first column.
    at: usize = 0,
    width: usize,
    /// What its rows have to pass before.
    before: []const c.ProgramId = &.{},
    /// How it is joined to those before it. The left keys and the residual count columns from the chain's first one,
    /// the right keys from its own.
    join: c.Join = no_join,
    /// The same before it got the form it has here. All forms take their order from this.
    written: c.Join = no_join,
    /// Its columns and then keys worked out from them, if there are such.
    project: ?[]const c.ProgramId = null,
    schema: c.Schema,

    const no_join: c.Join = .{ .kind = .inner, .left_keys = &.{}, .right_keys = &.{} };

    /// Whether a key is one in all forms.
    fn staysKey(member: Member, key: usize) bool {
        const other = member.written.on_pairs orelse return true;
        return std.mem.indexOfScalar(usize, other.keys, key) != null;
    }
};

/// What is known about the rows of a relation before anything is read.
const Size = struct {
    /// It has no more than this.
    rows: u64,
    /// It has exactly as many.
    exact: bool = false,
    /// It comes from files as it is read. Then their rows count, even if a condition leaves out some.
    files: bool = false,

    const unknown: Size = .{ .rows = std.math.maxInt(u64) };

    fn settled(size: Size) bool {
        return size.exact or size.files;
    }

    fn of(sources: []const c.Source, relation: c.Bound.Relation, sizes: []const Size, shared: bool) Size {
        const input: Size = if (relation.inputs.len > 0) sizes[relation.inputs[0].index()] else .unknown;
        var size = input;
        size.files = false;
        switch (relation.does) {
            .source => |source| {
                const facts = sources[source.id.index()].facts orelse return .unknown;
                return .{ .rows = facts.rows orelse return .unknown, .exact = true, .files = true };
            },
            .rows => |rows| {
                size.exact = input.exact and rows.filter == null;
                size.files = input.files;
            },
            .union_all => {
                size.files = input.files;
                for (relation.inputs[1..]) |other| {
                    const more = sizes[other.index()];
                    size.rows +|= more.rows;
                    size.exact = size.exact and more.exact;
                    size.files = size.files and more.files;
                }
            },
            inline .group, .regroup => |group| if (group.keys.len == 0) return .{ .rows = 1, .exact = true } else {
                size.exact = false;
            },
            .window => {},
            .sort => |sort| size.rows = @min(size.rows -| sort.offset, sort.limit orelse size.rows),
            .join => |join| if (join.kind == .inner or join.kind == .left) return .unknown else {
                size.exact = false;
            },
        }
        // What several read is worked out once, before anyone reads it.
        if (shared) size.files = false;
        return size;
    }
};

/// How many times as many rows the documented order has to hold before the largest table is held in their place. There
/// is little to gain where it's less. And a table's rows may well be some times as wide as another one's, so a query
/// could then need more memory than it does in that order.
const least_times = 16;

const Orderer = struct {
    /// See `Form`.
    on_pairs: bool,
    arena: std.mem.Allocator,
    programs: *Programs,
    bound: *const c.Bound,
    /// What is left of the order that somebody has said, and the one that is taken. See `Bound.joined`.
    given: ?[]const usize,
    joined: std.ArrayList(usize) = .empty,
    /// By relation: how many others read it.
    readers: []usize,
    sizes: []Size,
    /// By relation: the one that has its rows now.
    now: []c.RelationId,
    unseen: []const bool,
    failing: []const bool,
    relations: std.ArrayList(c.Bound.Relation) = .empty,
    cache: Programs.RemapCache = .{},

    const Does = @FieldType(c.Bound.Relation, "does");

    fn add(o: *Orderer, inputs: []const c.RelationId, schema: c.Schema, does: Does) !c.RelationId {
        try o.relations.append(o.arena, .{ .inputs = inputs, .schema = schema, .does = does });
        return .of(o.relations.items.len - 1);
    }

    fn relationAt(o: *const Orderer, id: c.RelationId) c.Bound.Relation {
        return o.bound.relations[id.index()];
    }

    fn inForm(o: *const Orderer, join: c.Join) !c.Join {
        var out = join;
        out.on_pairs = null;
        const other = if (o.on_pairs) join.on_pairs orelse return out else return out;
        const left_keys = try o.arena.alloc(c.ProgramId, other.keys.len);
        const right_keys = try o.arena.alloc(c.ProgramId, other.keys.len);
        for (other.keys, left_keys, right_keys) |key, *left, *right| {
            left.* = join.left_keys[key];
            right.* = join.right_keys[key];
        }
        out.left_keys = left_keys;
        out.right_keys = right_keys;
        out.had_more_keys = join.left_keys.len > left_keys.len;
        out.residual = other.residual;
        return out;
    }

    /// The conditions on this side of a join that its form asks before.
    fn asksBefore(o: *const Orderer, relation: c.Bound.Relation, side: usize) []const c.ProgramId {
        if (!o.on_pairs or relation.does != .join) return &.{};
        return (relation.does.join.on_pairs orelse return &.{}).before[side];
    }

    /// The rows of `relation`, one of the new ones, that pass all of these conditions.
    fn asked(o: *Orderer, relation: c.RelationId, conditions: []const c.ProgramId) !c.RelationId {
        var now = relation;
        for (conditions) |condition| {
            const schema = o.relations.items[now.index()].schema;
            now = try o.add(try o.arena.dupe(c.RelationId, &.{now}), schema, .{ .rows = .{ .filter = condition } });
        }
        return now;
    }

    /// All that is joined in `last`, from left to right. A relation that others read too is worked out for itself.
    fn gather(o: *Orderer, chain: *Chain, last: c.RelationId) !void {
        var steps: std.ArrayList(c.RelationId) = .empty;
        var id = last;
        while (true) {
            try steps.append(o.arena, id);
            id = o.relationAt(id).inputs[0];
            if (!o.goesOn(id)) break;
        }
        chain.links = steps.items[1..];
        const first = o.relationAt(id).schema;
        // The step before the first member is a join, as a condition stands above one.
        const before = o.asksBefore(o.relationAt(steps.getLast()), 0);
        try chain.members.append(o.arena, .{ .relation = id, .width = first.len, .schema = first, .before = before });
        var left = steps.items.len;
        while (left > 0) {
            left -= 1;
            const relation = o.relationAt(steps.items[left]);
            const join = switch (relation.does) {
                .rows => |rows| {
                    try chain.conditions.append(o.arena, .of(o.programs, rows.filter.?));
                    continue;
                },
                .join => |join| join,
                else => unreachable,
            };
            const schema = o.relationAt(relation.inputs[1]).schema;
            var member: Member = .{
                .relation = relation.inputs[1],
                .at = o.relationAt(relation.inputs[0]).schema.len,
                .width = schema.len,
                .before = o.asksBefore(relation, 1),
                .join = try o.inForm(join),
                .written = join,
                .schema = schema,
            };
            // Of an inner join's rows it's all the same when they are tested, as long as all is there to test.
            if (join.kind == .inner) if (member.join.residual) |residual| {
                const other = if (o.on_pairs) join.on_pairs else null;
                if (other) |form| {
                    const its = [_]?c.ProgramId{ form.parts.sure, form.parts.equal, form.parts.rest };
                    for (its, [_]Condition.Part{ .sure, .equal, .rest }) |program, part| try chain.conditions.append(
                        o.arena,
                        .{ .program = program orelse continue, .part = part },
                    );
                } else try chain.conditions.append(o.arena, .of(o.programs, residual));
                member.join.residual = null;
            };
            try chain.members.append(o.arena, member);
        }
    }

    /// Whether this is a join of the same chain, or a condition on the rows of one.
    fn goesOn(o: *const Orderer, id: c.RelationId) bool {
        const relation = o.relationAt(id);
        if (o.readers[id.index()] != 1) return false;
        if (relation.does != .rows) return joins(relation);
        const rows = relation.does.rows;
        return rows.project == null and rows.filter != null and o.goesOn(relation.inputs[0]);
    }

    /// Settles the order. False if all is well as it is written.
    fn place(o: *Orderer, chain: *Chain) !bool {
        const members = chain.members.items;
        // The rules count members in the bits of one number.
        if (members.len > 64) return false;
        var links: std.ArrayList(order.Link) = .empty;
        var connects: std.ArrayList(order.Link) = .empty;
        var ends: std.ArrayList(Ends) = .empty;
        const deps = try o.arena.alloc(u64, members.len);
        const outer = try o.arena.alloc(bool, members.len);
        const reads = try o.arena.alloc(u64, members.len);
        @memset(deps, 0);
        for (members, outer, reads, 0..) |member, *is_outer, *read, i| {
            is_outer.* = member.join.kind == .left;
            read.* = if (member.join.residual) |residual| o.membersOf(members, residual) else 0;
            for (member.written.left_keys, member.written.right_keys, 0..) |key, right, n| {
                const from = o.membersOf(members, key);
                // Which rows a key can fail on goes by the order, unless its table works it out (`workOutKeys`). Two
                // tables can't, and one that an outer join leaves out can't either: `coalesce(k, 1)` is no NULL there.
                if (@popCount(from) != 1 or (outer[@ctz(from)] and o.programs.canFail(key))) return false;
                const other = @ctz(from);
                const link: order.Link = .{ .left_member = other, .right_member = i, .is_left = is_outer.* };
                try links.append(o.arena, link);
                // Without this one a form of the query could join tables that nothing connects any more.
                if (!member.staysKey(n)) continue;
                try connects.append(o.arena, link);
                const keys = .{ try o.keyOf(members[other], members[other].at, key), try o.keyOf(member, 0, right) };
                try ends.append(o.arena, .{ .members = .{ other, i }, .keys = keys });
            }
        }
        order.outerDeps(deps, outer, links.items, reads);
        const plain = try o.arena.alloc(bool, members.len);
        for (plain, deps, outer) |*one, waits, is_outer| one.* = !is_outer and waits == 0;
        const eligible = try order.probeEligible(o.arena, plain, connects.items);

        chain.order = try o.arena.alloc(usize, members.len);
        var there: u64 = 0;
        if (o.given) |given| {
            if (given.len < members.len) return error.NotPrepared;
            for (chain.order, given[0..members.len]) |*next, i| {
                if (i >= members.len or there & bit(i) != 0) return error.NotPrepared;
                if (deps[i] & there != deps[i] or there == 0 and !eligible[i]) return error.NotPrepared;
                next.* = i;
                there |= bit(i);
            }
            o.given = given[members.len..];
        } else {
            chain.order[0] = o.largest(members, eligible);
            if (chain.free) try o.holdLargest(chain, eligible);
            there = bit(chain.order[0]);
            for (chain.order[1..]) |*next| {
                next.* = o.after(there, members, deps, ends.items);
                there |= bit(next.*);
            }
        }
        try o.joined.appendSlice(o.arena, chain.order);
        // Two tables test their pairs after the last join and work out their keys on every row, whichever is read.
        const late = chain.links.len > 0 and for (chain.conditions.items) |condition| {
            if (condition.part != .sure) break true;
        } else false;
        const keys = members.len > 2 and !o.on_pairs and try o.workOutKeys(chain);
        return late or keys or chain.instead != null or for (chain.order, 0..) |member, i| {
            if (member != i) break true;
        } else false;
    }

    /// The member to read: the largest, and the first of equals. If one may turn out to be larger than all whose size
    /// is settled, the first member stays the first.
    fn largest(o: *const Orderer, members: []const Member, eligible: []const bool) usize {
        var best: ?usize = null;
        var most: u64 = 0;
        var perhaps: u64 = 0;
        for (members, eligible, 0..) |member, may, i| if (may) {
            const size = o.sizes[member.relation.index()];
            if (!size.settled()) {
                perhaps = @max(perhaps, size.rows);
            } else if (best == null or size.rows > most) {
                best = i;
                most = size.rows;
            }
        };
        // A grouping has as many rows as what it reads only if no two of them have the same key. That is no reason to
        // hold a file of that size.
        return if (perhaps > most) 0 else best orelse 0;
    }

    /// Holds the largest table and reads another member first, if the footers are certain that this holds far fewer
    /// rows. An estimate wouldn't do: where most rows have the one value that is asked for, it could hold all of that
    /// table.
    fn holdLargest(o: *Orderer, chain: *Chain, eligible: []const bool) !void {
        const members = chain.members.items;
        const usual = chain.order[0];
        for (members, eligible) |member, may| if (may and !o.sizes[member.relation.index()].settled()) return;
        const held = (try o.rowsLeft(members[usual].relation)).most;
        var most: u64 = 0;
        var instead = usual;
        for (members, eligible, 0..) |member, may, i| if (may and i != usual) {
            const rows = (try o.rowsLeft(member.relation)).least;
            if (rows <= most) continue;
            most = rows;
            instead = i;
        };
        if (instead == usual or most / least_times < held) return;
        chain.order[0] = instead;
        chain.instead = .{ .read = most, .largest = held };
    }

    /// How many rows a relation has after the conditions on it, by the footers.
    fn rowsLeft(o: *const Orderer, relation: c.RelationId) !c.Facts.Left {
        const size = o.sizes[relation.index()];
        const unknown: c.Facts.Left = .{ .least = if (size.exact) size.rows else 0, .most = size.rows };
        var cuts: std.ArrayList(c.Cut) = .empty;
        // Whether the cuts say all that the conditions do.
        var all = true;
        var id = relation;
        while (o.relationAt(id).does == .rows) {
            const input = o.relationAt(id).inputs[0];
            if (o.relationAt(id).does.rows.filter) |filter| {
                const demands = try o.programs.demands(o.arena, filter);
                // An OR of several columns isn't asked about, nor what a subquery has to say first.
                comptime std.debug.assert(@typeInfo(Programs.Demands).@"struct".field_names.len == 4);
                if (!demands.exact or demands.disj.items.len + demands.scalars.items.len > 0) all = false;
                for (demands.list.items) |d| {
                    if (o.origin(input, d.slot)) |from| try cuts.append(o.arena, .{
                        .column = .{ .id = from.column, .set = d.set, .keep_null = d.keep_null },
                    }) else all = false;
                }
            }
            id = input;
        }
        const source = switch (o.relationAt(id).does) {
            .source => |source| source.id,
            else => return unknown,
        };
        const facts = o.bound.sources[source.index()].facts orelse return unknown;
        const left = try facts.left(cuts.items) orelse return unknown;
        return .{ .least = if (all) left.least else 0, .most = left.most };
    }

    /// The column of a file that a slot of a relation passes on as it is.
    fn origin(
        o: *const Orderer,
        relation: c.RelationId,
        column: usize,
    ) ?struct { source: c.SourceId, column: c.ColumnId } {
        var id = relation;
        var slot = column;
        while (true) {
            switch (o.relationAt(id).does) {
                .source => |source| {
                    const own = source.columns[slot].physical() orelse return null;
                    return if (own.wants == .value) .{ .source = source.id, .column = own.id } else null;
                },
                .rows => |rows| if (rows.project) |project| switch (o.programs.of(project[slot]).does) {
                    .column => |from| slot = from,
                    else => return null,
                },
                .sort => {},
                else => return null,
            }
            id = o.relationAt(id).inputs[0];
        }
    }

    /// What an equality connects, and what the files say of the key at each end.
    const Ends = struct { members: [2]usize, keys: [2]Key };

    /// How many different values a key can have.
    const Key = struct {
        /// No more than this. Null if the files don't say.
        most: ?u64 = null,
        /// How many there are from the smallest to the largest. 1 if nobody knows, or if most of them can't be there.
        range: u64 = 1,
    };

    /// The member to join to those that are `there`: of the ones that wait for no other, one that something connects
    /// with them. Then one that has few rows for each value of its keys. A table of customers that is joined by their
    /// nation makes thousands of rows out of each, and once their orders are there it makes one. At last the smallest.
    ///
    /// That a member has several rows for each value is certain where its keys have room for few values. That it has one
    /// never is. It is likely if the keys range over as many values as there are rows. It's possible if the files let one
    /// of the keys be different in every row, and least likely if it would take several keys. They come in that order.
    fn after(o: *const Orderer, there: u64, members: []const Member, deps: []const u64, ends: []const Ends) usize {
        var best: ?struct { usize, [4]u64 } = null;
        for (members, deps, 0..) |member, waits, i| {
            if (there & bit(i) != 0 or waits & there != waits) continue;
            const rows = o.sizes[member.relation.index()].rows;
            var connected = false;
            var most: u64 = 1;
            var range: u64 = 1;
            var one_may_do = false;
            for (ends) |end| for (end.members, end.keys, 0..) |one, key, side| {
                if (one != i or there & bit(end.members[1 - side]) == 0) continue;
                connected = true;
                // No more values than at the other end can match.
                const values = @max(1, key.most orelse end.keys[1 - side].most orelse std.math.maxInt(u64));
                most *|= values;
                range *|= key.range;
                one_may_do = one_may_do or rows / values <= 1;
            };
            const unlikely: u64 = if (range >= rows) 0 else if (one_may_do) 1 else 2;
            const cost: [4]u64 = .{ @intFromBool(!connected), @max(1, rows / most), unlikely, rows };
            if (best == null or std.mem.order(u64, &cost, &best.?[1]) == .lt) best = .{ i, cost };
        }
        return best.?[0];
    }

    /// What the footers say of a key. It is made of one member's columns, the first of which is `at`.
    fn keyOf(o: *const Orderer, member: Member, at: usize, key: c.ProgramId) !Key {
        const slot = switch (o.programs.of(key).does) {
            .column => |slot| slot - at,
            else => return .{},
        };
        const from = o.origin(member.relation, slot) orelse return .{};
        const facts = o.bound.sources[from.source.index()].facts orelse return .{};
        const column = try facts.column(from.column);
        const range = column.distinct_upper orelse return .{ .most = column.room };
        // A row without a value takes no part, so it needs none of its own.
        const with_nulls = range +| (column.nulls orelse 0);
        // As many as there are rows may only mean that the smallest and the largest aren't known.
        if (column.bounds == null and with_nulls >= facts.rows orelse 0) return .{ .most = column.room };
        const room = column.room orelse range;
        return .{ .most = @min(range, room), .range = if (range / 2 <= room) with_nulls else 1 };
    }

    /// Which rows are left when a key's turn comes goes by the sizes of the tables, and in the usual form whether a
    /// query fails doesn't. So every key that can fail becomes a column of the member it is made from. False if there
    /// is none.
    fn workOutKeys(o: *Orderer, chain: *Chain) !bool {
        const members = chain.members.items;
        const more = try o.arena.alloc(std.ArrayList(c.ProgramId), members.len);
        @memset(more, .empty);
        // First each key, as a program over its member's own columns.
        for (members, 0..) |member, i| for (member.join.left_keys, member.join.right_keys) |left, right| {
            const from = @ctz(o.membersOf(members, left));
            if (o.programs.canFail(left)) {
                const own = try o.ownSlots(chain, members[from]);
                try more[from].append(o.arena, try o.programs.remap(&o.cache, left, own));
            }
            if (o.programs.canFail(right)) try more[i].append(o.arena, right);
        };
        var any = false;
        for (more) |list| any = any or list.items.len > 0;
        if (!any) return false;

        // Then the members with these columns, which moves all that come after.
        const slots = try o.arena.alloc(?Place, chain.fields.len);
        const before = try o.arena.dupe(Member, members);
        var fields: std.ArrayList(c.Field) = .empty;
        for (members, more) |*member, list| {
            for (slots[member.at..][0..member.width], fields.items.len..) |*slot, now| slot.* = .{ .slot = now };
            const own = chain.fields[member.at..][0..member.width];
            const at = fields.items.len;
            try fields.appendSlice(o.arena, own);
            if (list.items.len > 0) {
                var schema: std.ArrayList(c.Field) = .empty;
                var project: std.ArrayList(c.ProgramId) = .empty;
                try schema.appendSlice(o.arena, member.schema);
                for (0..member.width) |slot| try project.append(o.arena, try o.programs.column(member.schema, slot));
                for (list.items) |key| {
                    var field = o.programs.of(key).field;
                    try schema.append(o.arena, field);
                    field.nullable = field.nullable or member.join.kind == .left;
                    try fields.append(o.arena, field);
                }
                try project.appendSlice(o.arena, list.items);
                member.project = project.items;
                member.schema = schema.items;
            }
            member.at = at;
            member.width = member.schema.len;
        }
        // And then all that reads columns. The keys come in the order they were found in.
        const used = try o.arena.alloc(usize, members.len);
        @memset(used, 0);
        for (members, 0..) |*member, i| {
            const left_keys = try o.arena.dupe(c.ProgramId, member.join.left_keys);
            const right_keys = try o.arena.dupe(c.ProgramId, member.join.right_keys);
            for (left_keys, right_keys) |*left, *right| {
                const from = @ctz(o.membersOf(before, left.*));
                if (o.programs.canFail(left.*)) {
                    left.* = try o.programs.column(fields.items, members[from].at + before[from].width + used[from]);
                    used[from] += 1;
                } else left.* = try o.programs.remap(&o.cache, left.*, slots);
                if (o.programs.canFail(right.*)) {
                    right.* = try o.programs.column(member.schema, before[i].width + used[i]);
                    used[i] += 1;
                }
            }
            member.join.left_keys = left_keys;
            member.join.right_keys = right_keys;
            if (member.join.residual) |*residual| residual.* = try o.programs.remap(&o.cache, residual.*, slots);
        }
        for (chain.conditions.items) |*condition| {
            condition.program = try o.programs.remap(&o.cache, condition.program, slots);
        }
        chain.fields = fields.items;
        chain.slots = slots;
        return true;
    }

    /// By column of the chain's row: which of the member's own columns it is.
    fn ownSlots(o: *const Orderer, chain: *const Chain, member: Member) ![]?Place {
        const own = try o.arena.alloc(?Place, chain.fields.len);
        @memset(own, null);
        for (own[member.at..][0..member.width], 0..) |*slot, i| slot.* = .{ .slot = i };
        return own;
    }

    /// The members whose columns a program over the chain's row reads, as bits.
    fn membersOf(o: *const Orderer, members: []const Member, program: c.ProgramId) u64 {
        var all: u64 = 0;
        for (o.programs.of(program).reads) |slot| for (members, 0..) |member, i| {
            if (slot >= member.at and slot < member.at + member.width) all |= bit(i);
        };
        return all;
    }

    /// The rows of `relation` that the conditions of this part are true of, as far as they are about members that are
    /// `there` and haven't been asked yet.
    fn ask(
        o: *Orderer,
        chain: *Chain,
        relation: c.RelationId,
        part: Condition.Part,
        there: u64,
        where: []const ?Place,
    ) !c.RelationId {
        var now = relation;
        for (chain.conditions.items) |*condition| {
            const reads = o.membersOf(chain.members.items, condition.program);
            if (condition.asked or condition.part != part or reads & there != reads) continue;
            condition.asked = true;
            const schema = o.relations.items[now.index()].schema;
            const filter = try o.programs.remap(&o.cache, condition.program, where);
            now = try o.add(try o.arena.dupe(c.RelationId, &.{now}), schema, .{
                .rows = .{ .filter = filter, .for_join = part != .sure },
            });
        }
        return now;
    }

    /// The joins of `chain` in its order, and then its columns as the last join had them.
    fn make(o: *Orderer, chain: *Chain, out: c.Schema) !c.RelationId {
        const members = chain.members.items;
        // By column of the chain's row: where it is by now.
        const where = try o.arena.alloc(?Place, chain.fields.len);
        @memset(where, null);
        var fields: std.ArrayList(c.Field) = .empty;
        var there: u64 = 0;
        var now: c.RelationId = undefined;
        for (chain.order, 0..) |next, step| {
            const member = members[next];
            const own = try o.ownSlots(chain, member);
            var left_keys: std.ArrayList(c.ProgramId) = .empty;
            var right_keys: std.ArrayList(c.ProgramId) = .empty;
            for (members, 0..) |other, i| {
                const is_there = there & bit(i) != 0;
                for (other.join.left_keys, other.join.right_keys) |left, right| {
                    const reads = o.membersOf(members, left);
                    if (i == next and reads & there != 0) {
                        try left_keys.append(o.arena, try o.programs.remap(&o.cache, left, where));
                        try right_keys.append(o.arena, right);
                    } else if (is_there and reads == bit(next)) {
                        const others = where[other.at..][0..other.width];
                        try left_keys.append(o.arena, try o.programs.remap(&o.cache, right, others));
                        try right_keys.append(o.arena, try o.programs.remap(&o.cache, left, own));
                    }
                }
            }
            for (where[member.at..][0..member.width], fields.items.len..) |*slot, i| slot.* = .{ .slot = i };
            try fields.appendSlice(o.arena, chain.fields[member.at..][0..member.width]);
            const before = there;
            there |= bit(next);
            var relation = try o.asked(o.now[member.relation.index()], member.before);
            if (member.project) |project| {
                const inputs = try o.arena.dupe(c.RelationId, &.{relation});
                relation = try o.add(inputs, member.schema, .{ .rows = .{ .project = project, .for_join = true } });
            }
            if (step == 0) {
                now = relation;
                continue;
            }
            // What this one asks about a pair may fail, and where the equalities are keys it isn't asked about a row
            // that one of those before isn't true of.
            if (member.join.residual) |residual| if (o.programs.canFail(residual)) {
                now = try o.ask(chain, now, .equal, before, where);
            };
            const schema = try o.arena.dupe(c.Field, fields.items);
            var join = member.join;
            join.left_keys = left_keys.items;
            join.right_keys = right_keys.items;
            if (step == 1) join.instead = chain.instead;
            if (join.residual) |*residual| residual.* = try o.programs.remap(&o.cache, residual.*, where);
            now = try o.add(try o.arena.dupe(c.RelationId, &.{ now, relation }), schema, .{ .join = join });
            now = try o.ask(chain, now, .sure, there, where);
        }
        now = try o.ask(chain, now, .equal, there, where);
        now = try o.ask(chain, now, .rest, there, where);
        const back = try o.arena.alloc(c.ProgramId, out.len);
        for (back, 0..) |*program, i| {
            const slot = if (chain.slots) |slots| slots[i].?.slot else i;
            program.* = try o.programs.column(fields.items, where[slot].?.slot);
        }
        return o.add(try o.arena.dupe(c.RelationId, &.{now}), out, .{ .rows = .{ .project = back } });
    }
};

fn bit(member: usize) u64 {
    return @as(u64, 1) << @intCast(member);
}
