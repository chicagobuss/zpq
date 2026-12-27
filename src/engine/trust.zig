//! What the reads of a plan leave out before any step sees it: rows, because of footers that nobody has checked, and
//! values of rows that go nowhere, and with them what can't be read of those. Two ways to answer a query that leave out
//! the same have the same rows and the same errors, also where a footer says something false. So one can go on where
//! the other one has handed out rows.

const std = @import("std");
const c = @import("contract.zig");
const Programs = @import("meaning/programs.zig").Programs;

/// One thing that the read of a source leaves something out by.
pub const Belief = struct {
    source: c.SourceId,
    by: By,

    const By = union(enum) {
        cut: c.Cut,
        /// The keys of a table.
        keys: struct { column: c.ColumnId, of: []const Made },
        /// A value of a subquery. That is all of a query, so it is the same one however it is worked out.
        value: struct { column: c.ColumnId, op: c.KeySet.Cmp },
        /// The filter that the read may evaluate, and whether the footers can answer for it.
        filter: struct { implied: bool, pruning: c.ReadPlan.Pruning },
        /// The keys that a join holds, asked for by the read. A row that has none never comes to a join before that one,
        /// so nothing fails on it there.
        keys_held: struct { columns: []const c.ColumnId, of: []const Made },
        best_first: c.BestFirst,
        first_rows: c.ReadPlan.FirstRows,
    };
};

/// How the rows of a table come about. The same sources say little about them: the form for keys that fail asks some
/// conditions before a join that the usual one only asks above it, so it can hold fewer keys. Then a read that is cut
/// by them leaves out more.
const Made = union(enum) {
    /// Here an arm begins, with the rows of a source or of one of the tables in the order in which they are named.
    reads: c.SourceId,
    reads_table: usize,
    filter,
    asked_before,
    join: struct { table: usize, leaves: Leaves },
    into: std.meta.Tag(c.Step.Op),

    const Leaves = enum { matches, all, there, not_there, not_in };
};

/// What only one of the two attempts leaves something out by. Null if they leave out the same.
pub fn unlike(arena: std.mem.Allocator, programs: *const Programs, one: c.Attempt, other: c.Attempt) !?Belief {
    return compared(try of(arena, programs, one), try of(arena, programs, other));
}

/// The same where no key of a join can fail, and only what a footer says counts. Then it makes no difference who asks
/// for the keys that a join holds: that goes by the rows, and what else they have may go unread wherever they find no
/// partner (docs/output-format.md, "Validation and skipped data").
pub fn unlikeInFooters(arena: std.mem.Allocator, programs: *const Programs, one: c.Attempt, other: c.Attempt) !?Belief {
    var both = [_][]Belief{ try of(arena, programs, one), try of(arena, programs, other) };
    for (&both) |*all| {
        var n: usize = 0;
        for (all.*) |belief| if (belief.by != .keys_held) {
            all.*[n] = belief;
            n += 1;
        };
        all.len = n;
    }
    return compared(both[0], both[1]);
}

fn compared(wanted: []const Belief, others: []Belief) ?Belief {
    var left: std.ArrayList(Belief) = .fromOwnedSlice(others);
    // The steps of the two can come in another order.
    for (wanted) |belief| {
        const at = for (left.items, 0..) |its, i| {
            if (alike(belief, its)) break i;
        } else return belief;
        _ = left.orderedRemove(at);
    }
    return if (left.items.len > 0) left.items[0] else null;
}

fn of(arena: std.mem.Allocator, programs: *const Programs, attempt: c.Attempt) ![]Belief {
    const tables: Tables = try .init(arena, programs, attempt);
    var all: std.ArrayList(Belief) = .empty;
    for (attempt.steps) |step| if (step.op == .read) {
        const read = step.op.read;
        // Rows that an earlier read has found are only looked up again. That goes by the values.
        var found = false;
        for (read.cuts) |cut| {
            const by: ?Belief.By = switch (cut) {
                .column => |its| if (its.seen) null else .{ .cut = cut },
                .any => .{ .cut = cut },
                .positions => null,
                .keys_of => |its| if (its.seen or its.at != .column) null else .{
                    .keys = .{ .column = its.at.column, .of = try tables.made(its.producer) },
                },
                .scalar_cmp => |its| .{ .value = .{ .column = its.column, .op = its.op } },
            };
            if (by) |one| try all.append(arena, .{ .source = read.source, .by = one }) else found = true;
        }
        for (read.tests) |its| {
            if (!its.seen) try all.append(arena, .{ .source = read.source, .by = .{
                .keys_held = .{ .columns = its.columns, .of = try tables.made(its.held) },
            } }) else found = true;
        }
        if (read.filter) |its| if (!found or its.implied) {
            try all.append(arena, .{ .source = read.source, .by = .{ .filter = .{
                .implied = its.implied,
                .pruning = read.pruning,
            } } });
        };
        if (read.best_first) |best| try all.append(arena, .{ .source = read.source, .by = .{ .best_first = best } });
        if (read.first_rows) |n| try all.append(arena, .{ .source = read.source, .by = .{ .first_rows = n } });
    };
    return all.items;
}

const Tables = struct {
    arena: std.mem.Allocator,
    attempt: c.Attempt,
    /// By step: the phase that ends in it.
    phase_of: []const ?usize,
    programs: *const Programs,

    fn init(arena: std.mem.Allocator, programs: *const Programs, attempt: c.Attempt) !Tables {
        const phase_of = try arena.alloc(?usize, attempt.steps.len);
        @memset(phase_of, null);
        for (attempt.phases, 0..) |phase, i| phase_of[phase.into.index()] = i;
        return .{ .arena = arena, .attempt = attempt, .phase_of = phase_of, .programs = programs };
    }

    /// Everything that the rows of this step come from, also through other tables. Each of those is told once.
    fn made(t: *const Tables, step: c.StepId) ![]const Made {
        var out: std.ArrayList(Made) = .empty;
        var named: std.AutoArrayHashMapUnmanaged(c.StepId, void) = .empty;
        try named.put(t.arena, step, {});
        var next: usize = 0;
        while (next < named.count()) : (next += 1) {
            const table = named.keys()[next];
            const its = t.attempt.steps[table.index()];
            for (its.inputs) |input| _ = try t.name(&named, input);
            const phase = t.attempt.phases[t.phase_of[table.index()] orelse continue];
            for (phase.arms) |arm| {
                const first = t.attempt.steps[arm.read.index()].op;
                try out.append(t.arena, if (first == .read)
                    .{ .reads = first.read.source }
                else
                    .{ .reads_table = try t.name(&named, arm.read) });
                for (arm.steps) |id| switch (t.attempt.steps[id.index()].op) {
                    .rows => |rows| if (rows.filter) |filter| {
                        try out.append(t.arena, if (t.programs.of(filter).passes_failed) .asked_before else .filter);
                    },
                    .probe => |probe| if (!t.readAgain(probe.held())) try out.append(t.arena, .{ .join = .{
                        .table = try t.name(&named, probe.held()),
                        .leaves = switch (probe.does) {
                            .pair => |does| if (does.unmatched == .drop) .matches else .all,
                            inline .keep, .keep_if => |does| switch (does.when) {
                                inline else => |when| @field(Made.Leaves, @tagName(when)),
                            },
                        },
                    } }),
                    else => |op| try out.append(t.arena, .{ .into = op }),
                };
            }
            try out.append(t.arena, .{ .into = its.op });
        }
        return out.items;
    }

    /// Whether a table is read once more for the last rows of a sort. Each of those finds its own row there, so nothing
    /// becomes of them that they weren't before.
    fn readAgain(t: *const Tables, step: c.StepId) bool {
        for (t.attempt.phases[t.phase_of[step.index()] orelse return false].arms) |arm| {
            const first = t.attempt.steps[arm.read.index()].op;
            if (first != .read) continue;
            for (first.read.cuts) |cut| if (cut == .keys_of and cut.keys_of.seen) return true;
            for (first.read.tests) |its| if (its.seen) return true; // several keys are no cut
        }
        return false;
    }

    fn name(t: *const Tables, named: *std.AutoArrayHashMapUnmanaged(c.StepId, void), step: c.StepId) !usize {
        return (try named.getOrPut(t.arena, step)).index;
    }
};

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
