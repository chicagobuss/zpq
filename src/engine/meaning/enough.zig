//! Which keys of a GROUP BY are enough to tell its groups apart, because the others follow from them.
//!
//! SQL wants every plain column of the answer among the keys. So often one of them is the key of a joined table and the
//! others are columns of the same row: `GROUP BY c_custkey, c_name, c_address, n_name`. Then `c_custkey` alone makes the
//! same groups, and the other keys need neither be hashed nor compared.
//!
//! That a table has each key once is written in no file. But a join knows it of the side that it holds, once it has read
//! all of it. So this says of which joins it has to be true, and the step that groups asks them when it starts.

const std = @import("std");
const c = @import("../contract.zig");
const Programs = @import("programs.zig").Programs;

pub const Enough = struct {
    /// Which of the grouping's keys, in their order. At least one, and fewer than there are.
    keys: []const u32,
    /// The joins whose held side has to have each of its keys once.
    once: []const c.RelationId,
};

/// Of a grouping by these keys of the rows of relation `from`. Null if every key is needed, or if it would take long to
/// find out.
pub fn of(
    arena: std.mem.Allocator,
    bound: *const c.Bound,
    programs: *const Programs,
    from: c.RelationId,
    keys: []const c.ProgramId,
) !?Enough {
    if (keys.len < 2) return null;
    var facts: Facts = .{ .arena = arena, .bound = bound, .programs = programs };
    const input = facts.visit(from, false) catch |err| switch (err) {
        error.TooMany => return null,
        else => |e| return e,
    };
    const values = try arena.alloc(Value, keys.len);
    for (values, keys) |*value, key| value.* = try facts.result(key, input, false);

    // Whoever has the choice does without the keys that are the most work.
    const order = try arena.alloc(u32, keys.len);
    for (order, 0..) |*key, i| key.* = @intCast(i);
    std.mem.sort(u32, order, Work{ .programs = programs, .keys = keys }, Work.more);
    const needed = try arena.alloc(bool, keys.len);
    @memset(needed, true);
    var left = keys.len;
    for (order) |key| {
        if (left == 1) break;
        needed[key] = false;
        const known = try facts.known(values, needed);
        if (known[values[key]] != null) left -= 1 else needed[key] = true;
    }
    if (left == keys.len) return null;

    const known = try facts.known(values, needed);
    var once: std.ArrayList(c.RelationId) = .empty;
    for (values, needed) |value, stays| if (!stays) try facts.collect(known, value, &once);
    const enough = try arena.alloc(u32, left);
    var n: usize = 0;
    for (needed, 0..) |stays, i| if (stays) {
        enough[n] = @intCast(i);
        n += 1;
    };
    return .{ .keys = enough, .once = once.items };
}

const Work = struct {
    programs: *const Programs,
    keys: []const c.ProgramId,

    fn more(w: Work, a: u32, b: u32) bool {
        return w.of(a) > w.of(b);
    }
    fn of(w: Work, key: u32) usize {
        return switch (w.programs.of(w.keys[key]).field.lane()) {
            .bytes => 2,
            .wide => 1,
            .boolean, .int, .double => 0,
        };
    }
};

/// Something that every row of the group's input has one of. A relation that is read in two places gives other values
/// in each: a table can be joined with itself.
const Value = u32;
/// Two rows with the same `from` have the same `to`, NULL being the same as NULL.
const Fact = struct { from: []const Value, to: []const Value, once: ?c.RelationId = null };

const Facts = struct {
    arena: std.mem.Allocator,
    bound: *const c.Bound,
    programs: *const Programs,
    list: std.ArrayList(Fact) = .empty,
    values: Value = 0,
    visits: usize = 0,

    const most_visits = 256;
    const Error = error{ TooMany, OutOfMemory };

    /// The columns of a relation, and what is known of them. `padded`: rows can come to them in which all these columns
    /// are NULL, since a LEFT JOIN found nothing. What is true of the relation's own rows is true of those as well only
    /// if a NULL there also stands for a row that found nothing. COALESCE(x, 0) doesn't follow from x any more.
    fn visit(f: *Facts, id: c.RelationId, padded: bool) Error![]const Value {
        f.visits += 1;
        if (f.visits > most_visits) return error.TooMany;
        const relation = f.bound.relations[id.index()];
        switch (relation.does) {
            .source, .window, .sort, .union_all => return f.new(relation.schema.len),
            .rows => |rows| {
                const input = try f.visit(relation.inputs[0], padded);
                const project = rows.project orelse return input;
                const out = try f.arena.alloc(Value, project.len);
                for (out, project) |*value, program| value.* = try f.result(program, input, padded);
                return out;
            },
            inline .group, .regroup => |group| {
                const out = try f.new(relation.schema.len);
                if (!padded) try f.add(.{ .from = out[0..group.keys.len], .to = out[group.keys.len..] });
                return out;
            },
            .join => |join| {
                const left = try f.visit(relation.inputs[0], padded);
                const all = switch (join.kind) {
                    .semi, .anti, .not_in => left,
                    .inner, .left => blk: {
                        const right = try f.visit(relation.inputs[1], padded or join.kind == .left);
                        try f.joined(id, join, left, right, padded);
                        break :blk try std.mem.concat(f.arena, Value, &.{ left, right });
                    },
                };
                const slots = join.out orelse return all;
                const out = try f.arena.alloc(Value, slots.len);
                for (out, slots) |*value, slot| value.* = all[slot];
                return out;
            },
        }
    }

    fn joined(f: *Facts, id: c.RelationId, join: c.Join, left: []const Value, right: []const Value, padded: bool) Error!void {
        // Zeros of both signs are equal, but they aren't one value.
        for (join.left_keys, join.right_keys) |x, y| {
            if (f.programs.of(x).field.meaning == .float or f.programs.of(y).field.meaning == .float) return;
        }
        const found = f.columnsOf(join.right_keys, right);
        const asked = f.columnsOf(join.left_keys, left);
        // A held row's key is its own, and no row goes on with a held key that is NULL unless it found nothing. With a
        // key that is computed one can't see from its columns whether it did.
        if (try found) |from|
            try f.add(.{ .from = from, .to = right, .once = id })
        else if (join.kind == .inner and !padded)
            if (try f.readBy(join.right_keys, right)) |from| try f.add(.{ .from = from, .to = right, .once = id });

        // The same goes for what a row asks for. But if ON has another condition, it may have found something and
        // another row with the same key nothing.
        if (join.kind == .inner or join.residual == null) {
            if (try asked) |from|
                try f.add(.{ .from = from, .to = right, .once = id })
            else if (!padded)
                if (try f.readBy(join.left_keys, left)) |from| try f.add(.{ .from = from, .to = right, .once = id });
        }

        // Equal and of one type means the same.
        if (join.kind == .inner) for (join.left_keys, join.right_keys) |a, b| {
            const mine = f.programs.of(a);
            const other = f.programs.of(b);
            if (mine.does != .column or other.does != .column) continue;
            if (!std.meta.eql(mine.field.meaning, other.field.meaning)) continue;
            const both = try f.arena.dupe(Value, &.{ left[mine.does.column], right[other.does.column] });
            try f.add(.{ .from = both[0..1], .to = both[1..2] });
            try f.add(.{ .from = both[1..2], .to = both[0..1] });
        };
    }

    /// What a program gives for a row with this input.
    fn result(f: *Facts, id: c.ProgramId, input: []const Value, padded: bool) Error!Value {
        const program = f.programs.of(id);
        if (program.does == .column) return input[program.does.column];
        const out = try f.new(1);
        if (!padded) if (try f.readBy(&.{id}, input)) |from| try f.add(.{ .from = from, .to = out });
        return out[0];
    }

    /// The columns that these programs are, if each is one.
    fn columnsOf(f: *Facts, ids: []const c.ProgramId, input: []const Value) Error!?[]const Value {
        const out = try f.arena.alloc(Value, ids.len);
        for (out, ids) |*value, id| {
            const program = f.programs.of(id);
            if (program.does != .column) return null;
            value.* = input[program.does.column];
        }
        return out;
    }

    /// All columns that these programs read, if what they give follows from them. It doesn't from a floating-point
    /// number: zeros of both signs are one key of a GROUP BY, but not one text.
    fn readBy(f: *Facts, ids: []const c.ProgramId, input: []const Value) Error!?[]const Value {
        var out: std.ArrayList(Value) = .empty;
        for (ids) |id| {
            const program = f.programs.of(id);
            for (program.reads, program.read_meanings) |slot, meaning| {
                if (meaning == .float) return null;
                try out.append(f.arena, input[slot]);
            }
        }
        return out.items;
    }

    fn new(f: *Facts, n: usize) Error![]const Value {
        const out = try f.arena.alloc(Value, n);
        for (out) |*value| {
            value.* = f.values;
            f.values += 1;
        }
        return out;
    }

    fn add(f: *Facts, fact: Fact) Error!void {
        try f.list.append(f.arena, fact);
    }

    /// How each value is known to whoever knows these keys: by which fact, or because it is one of them.
    const How = union(enum) { itself, fact: usize };

    fn known(f: *const Facts, keys: []const Value, given: []const bool) Error![]?How {
        const out = try f.arena.alloc(?How, f.values);
        @memset(out, null);
        for (keys, given) |key, is| if (is) {
            out[key] = .itself;
        };
        // A join is asked only for what nothing else says, since its answer may be no.
        while (f.learn(out, false) or f.learn(out, true)) {}
        return out;
    }

    /// What follows from what is known, by a fact that needs no join, or by the first one that does. False if nothing.
    fn learn(f: *const Facts, how: []?How, joins: bool) bool {
        var more = false;
        next: for (f.list.items, 0..) |fact, i| {
            if ((fact.once != null) != joins) continue;
            for (fact.from) |value| if (how[value] == null) continue :next;
            for (fact.to) |value| if (how[value] == null) {
                how[value] = .{ .fact = i };
                more = true;
            };
            if (joins and more) return true;
        }
        return more;
    }

    /// The joins that have to have each key once for this to be so. A fact comes after those that it needs, so this ends.
    /// What has been asked for is marked as known, since many facts can need the same value.
    fn collect(f: *const Facts, how: []?How, value: Value, once: *std.ArrayList(c.RelationId)) Error!void {
        const fact = switch (how[value].?) {
            .itself => return,
            .fact => |i| f.list.items[i],
        };
        how[value] = .itself;
        if (fact.once) |id| if (std.mem.indexOfScalar(c.RelationId, once.items, id) == null) try once.append(f.arena, id);
        for (fact.from) |from| try f.collect(how, from, once);
    }
};
