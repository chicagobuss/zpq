//! Totals that the footers of a trusted source answer (`--trust-stats`).
//!
//! `SELECT max(x)` over a whole table is what the footers say of `x`, if they can be believed. Then the call isn't
//! made, and its result stands above the grouping as a constant, in the same slot and of the same type. So whatever
//! reads it, a HAVING for one, can't tell. The calls that are left see each row, as they would without the others.
//!
//! A call is answered for all files or not at all. Whatever the footers leave open is read.

const std = @import("std");
const c = @import("../contract.zig");
const ast = @import("../../core/expr/ast.zig");
const bind = @import("bind.zig");
const Programs = @import("programs.zig").Programs;
const Val = @import("eval_table.zig").Val;

/// `bound` with those totals answered. Its sources have their facts, and its joins aren't in their order yet.
pub fn answered(arena: std.mem.Allocator, programs: *Programs, bound: c.Bound) !c.Bound {
    var relations: std.ArrayList(c.Bound.Relation) = .empty;
    const now = try arena.alloc(c.RelationId, bound.relations.len);
    var any = false;
    var joined = false;
    for (bound.relations, now) |relation, *new| {
        var own = relation;
        const inputs = try arena.alloc(c.RelationId, relation.inputs.len);
        for (inputs, relation.inputs) |*input, old| input.* = now[old.index()];
        own.inputs = inputs;
        joined = joined or relation.does == .join;
        const above = if (relation.does == .group) try split(arena, programs, &bound, relation, &own) else null;
        try relations.append(arena, own);
        new.* = .of(relations.items.len - 1);
        const project = above orelse continue;
        any = true;
        try relations.append(arena, .{
            .inputs = try arena.dupe(c.RelationId, &.{new.*}),
            .schema = relation.schema,
            .does = .{ .rows = .{ .project = project } },
        });
        new.* = .of(relations.items.len - 1);
    }
    if (!any) return bound;
    var out = bound;
    out.relations = relations.items;
    out.root = now[bound.root.index()];
    const scalars = try arena.dupe(c.Bound.Scalar, bound.scalars);
    for (scalars) |*scalar| scalar.relation = now[scalar.relation.index()];
    out.scalars = scalars;
    // Columns that only those calls needed aren't read. With joins that is settled once these are in their order.
    return if (joined) out else bind.narrowed(arena, programs, out);
}

/// Leaves in `own` the calls of the grouping `relation` that have to be made, and returns what makes its rows of
/// theirs. Null if that is all of them.
fn split(
    arena: std.mem.Allocator,
    programs: *Programs,
    bound: *const c.Bound,
    relation: c.Bound.Relation,
    own: *c.Bound.Relation,
) !?[]const c.ProgramId {
    const group = relation.does.group;
    if (group.keys.len > 0) return null;
    const answers = try arena.alloc(?Val, group.calls.len);
    var calls: std.ArrayList(c.Call) = .empty;
    var schema: std.ArrayList(c.Field) = .empty;
    for (group.calls, answers, relation.schema) |call, *answer, field| {
        answer.* = try answerOf(programs, bound, relation.inputs[0], call, field.meaning);
        if (answer.* != null) continue;
        try calls.append(arena, call);
        try schema.append(arena, field);
    }
    if (calls.items.len == group.calls.len) return null;
    // There is one row whatever is asked, and counting takes no column.
    if (calls.items.len == 0) {
        try calls.append(arena, .{ .kind = .count });
        try schema.append(arena, .{ .name = "count(*)", .meaning = .int64, .nullable = false });
    }
    own.schema = schema.items;
    own.does = .{ .group = .{ .keys = &.{}, .calls = calls.items } };
    const project = try arena.alloc(c.ProgramId, relation.schema.len);
    var at: usize = 0;
    for (project, answers, relation.schema) |*program, answer, field| {
        if (answer) |val| {
            program.* = try programs.literal(field.meaning, val, field.name);
            continue;
        }
        program.* = try programs.column(schema.items, at);
        at += 1;
    }
    return project;
}

/// What `call` comes to over all rows of `input`, or null if the footers don't say.
fn answerOf(
    programs: *const Programs,
    bound: *const c.Bound,
    input: c.RelationId,
    call: c.Call,
    meaning: c.Meaning,
) !?Val {
    if (call.distinct or call.filter != null or call.arg2 != null) return null;
    const arg = programs.of(call.arg orelse return null);
    if (arg.does != .column) return null;
    const from = columnOf(programs, bound, input, arg.does.column) orelse return null;
    // Reading a value that has no place in the column's type is an error, and a footer would hide it.
    if (std.mem.indexOfScalar(c.ColumnId, from.source.may_not_fit, from.slot.id) != null) return null;
    const facts = from.source.facts orelse return null;
    const rows = facts.rows orelse return null;
    if (rows == 0) return null;
    if (call.kind == .count) {
        if (from.slot.wants == .group) return null;
        const told = (try facts.column(from.slot.id)).told orelse return null;
        const present = std.math.sub(u64, rows, told.nulls orelse return null) catch return null;
        return .{ .int_const = std.math.cast(i64, present) orelse return null };
    }
    if (from.slot.wants != .value) return null;
    const column = from.source.schema[from.slot.id.index()].meaning;
    switch (column) {
        .int => |int| if (!int.signed) return null,
        .float, .decimal, .date, .time, .timestamp => {},
        else => return null,
    }
    switch (call.kind) {
        .min, .max => {
            if (!meaning.eql(column)) return null;
            const told = (try facts.column(from.slot.id)).told orelse return null;
            return valueOf(if (call.kind == .min) told.least else told.greatest, meaning);
        },
        .sum => {
            const told = (try facts.column(from.slot.id)).told orelse return null;
            const present = std.math.sub(u64, rows, told.nulls orelse return null) catch return null;
            return sumOf(told, present, column, meaning);
        },
        else => return null,
    }
}

const From = struct { source: *const c.Source, slot: c.ReadSlot.Physical };

/// The column of a file that `slot` is, if every row of the source gets there.
fn columnOf(programs: *const Programs, bound: *const c.Bound, input: c.RelationId, slot: usize) ?From {
    const relation = bound.relations[input.index()];
    switch (relation.does) {
        .source => |source| return .{
            .source = &bound.sources[source.id.index()],
            .slot = source.columns[slot].physical() orelse return null,
        },
        .rows => |rows| {
            if (rows.filter != null) return null;
            const project = rows.project orelse return columnOf(programs, bound, relation.inputs[0], slot);
            // A row that another column fails on has to be heard of.
            for (project) |program| if (programs.canFail(program)) return null;
            const program = programs.of(project[slot]);
            if (program.does != .column) return null;
            return columnOf(programs, bound, relation.inputs[0], program.does.column);
        },
        else => return null,
    }
}

fn valueOf(end: c.ColumnFacts.Told.End, meaning: c.Meaning) ?Val {
    return switch (end) {
        .unknown => null,
        .none => .null_const,
        // Writers give both zeros as the bounds of a column that has either.
        .double => |x| if (x == 0 or meaning.lane() != .double) null else .{ .double_const = x },
        .whole => |x| whole(x, meaning),
    };
}

fn whole(x: i128, meaning: c.Meaning) ?Val {
    if (meaning == .decimal and @abs(x) >= ast.pow10(meaning.decimal.precision)) return null;
    return switch (meaning.lane()) {
        .int => .{ .int_const = std.math.cast(i64, x) orelse return null },
        .wide => .{ .wide_const = x },
        else => null,
    };
}

/// Only a column that has one value throughout says what it adds up to.
fn sumOf(told: c.ColumnFacts.Told, present: u64, column: c.Meaning, meaning: c.Meaning) ?Val {
    switch (column) {
        .int, .decimal => if (meaning.lane() != .wide) return null,
        .float => if (meaning.lane() != .double) return null,
        else => return null,
    }
    switch (told.least) {
        .unknown => return null,
        .none => return if (told.greatest == .none and present == 0) .null_const else null,
        .whole => |x| {
            if (told.greatest != .whole or told.greatest.whole != x or present == 0) return null;
            if (whole(x, column) == null) return null;
            return whole(std.math.mul(i128, x, present) catch return null, meaning);
        },
        .double => |x| {
            if (told.greatest != .double or told.greatest.double != x or present == 0) return null;
            return .{ .double_const = timesExactly(x, present) orelse return null };
        },
    }
}

/// `x` added up `n` times, if no order of adding has anything to round. In `x` = m * 2^e with the least m, each sum on
/// the way is a smaller multiple of 2^e than the last one, and there is a DOUBLE for all of them up to 2^53.
fn timesExactly(x: f64, n: u64) ?f64 {
    if (!std.math.isFinite(x) or x == 0) return null;
    const bits: u64 = @bitCast(x);
    const fraction = bits & ((1 << 52) - 1);
    const all = if ((bits >> 52) & 0x7ff == 0) fraction else fraction | 1 << 52;
    const m = all >> @intCast(@ctz(all));
    if (@as(u128, m) * n > 1 << 53) return null;
    const sum = x * @as(f64, @floatFromInt(n));
    return if (std.math.isFinite(sum)) sum else null;
}

test "a sum of one number many times is given only if nothing can round" {
    const t = std.testing;
    try t.expectEqual(3.0, timesExactly(1.5, 2));
    try t.expectEqual(-0.25 * 1e6, timesExactly(-0.25, 1_000_000));
    try t.expectEqual(null, timesExactly(0.1, 3));
    try t.expectEqual(0.1, timesExactly(0.1, 1));
    try t.expectEqual(null, timesExactly(-0.0, 7));
    try t.expectEqual(null, timesExactly(std.math.inf(f64), 2));
    try t.expectEqual(null, timesExactly(0x1p1023, 2));
    try t.expectEqual(9007199254740992.0, timesExactly(1, 1 << 53));
    try t.expectEqual(null, timesExactly(1, (1 << 53) + 1));
    // The smallest there is.
    try t.expectEqual(std.math.floatTrueMin(f64) * 3, timesExactly(std.math.floatTrueMin(f64), 3));
}
