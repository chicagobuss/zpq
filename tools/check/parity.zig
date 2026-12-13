//! The gate over the expression program's parity log (`src/core/expr/program_check.zig`).
//!
//! Every process of a run appends what it did to one log. The gate reads it back and says whether the run counts: a
//! missing log, a log the runner did not start, a process that opened its account and never closed it, fewer processes
//! heard from than the runner started, a program that differed from its tree, a program whose roots were not the
//! query's, a query the builder could not represent, or a plan-time question the tree answered without a declared
//! reason (counted at the end of a process or noted as it happened) all fail the run, whatever the cases themselves
//! reported. A CLI that turned the mismatch into an expected refusal changes nothing here: the evidence is the log,
//! not the exit code. A run that started no process owes no evidence, and a log with nothing but the runner's marker
//! is then the right one.

const std = @import("std");

pub const Verdict = struct {
    programs: u64 = 0,
    roots: u64 = 0,
    expected: u64 = 0,
    visited: u64 = 0,
    nodes: u64 = 0,
    shared: u64 = 0,
    compared: u64 = 0,
    differed: u64 = 0,
    /// Programs the roots of which were not the number the bound query has (`expected` is what it has).
    root_count_differs: u64 = 0,
    /// Binds that ended with no program: a budget refusal, a shape the builder has no node for, a tree already tied to
    /// another program (the plan cache, after the join wrapper built one), and a bind with no ledger and no check.
    refused: u64 = 0,
    unsupported: u64 = 0,
    tied: u64 = 0,
    unbudgeted: u64 = 0,
    /// Plan-time questions, by the program and by the tree (the gaps), per walker; and the declared deferrals.
    by_program: [walker_names.len]u64 = @splat(0),
    by_tree: [walker_names.len]u64 = @splat(0),
    deferred: [deferral_names.len]u64 = @splat(0),
    /// Each process opens an account as it starts and closes it as it ends; a tree answer noted as it happened
    /// (`fallback`) is a gap whether or not its process lived to count it.
    opened: u64 = 0,
    closed: u64 = 0,
    noted: u64 = 0,
    /// How many processes the runner started to run its cases (it is one more itself): what the log owes evidence of.
    spawned: u64 = 0,
    /// Lines the gate could not read, and whether the runner's own marker was there.
    malformed: u64 = 0,
    started: bool = false,

    /// Why this run does not count, or null when it does.
    pub fn failure(self: Verdict) ?[]const u8 {
        if (!self.started) return "the parity log does not carry the runner's own marker: no evidence";
        if (self.malformed != 0) return "the parity log has lines the gate cannot read";
        if (self.opened != self.closed) return "a process opened its account in the log and never closed it";
        if (self.spawned != 0 and self.opened < self.spawned + 1)
            return "the log has the account of fewer processes than the run started: no evidence";
        if (self.differed != 0) return "a program differed from its tree";
        if (self.root_count_differs != 0) return "a program's roots are not the query's";
        if (self.unsupported != 0) return "a bound query has no program: a shape the builder cannot represent";
        const undeclared = "a plan-time question was answered by the tree with no declared reason";
        if (self.noted != 0) return undeclared;
        for (self.by_tree) |n| if (n != 0) return undeclared;
        return null;
    }
};

pub const walker_names = [_][]const u8{
    "mentions",       "mark_set",   "exact_tree",
    "float_safe",     "range",      "collect_columns",
    "append_columns", "tiles_tree", "cannot_fail",
    "float_plan",     "exact_plan", "exact_tiles",
};
pub const deferral_names = [_][]const u8{ "late_projection", "join_residual", "join_float_key" };

/// The first line of the log, written by the runner before any case runs.
pub const marker = "runner";

fn number(text: []const u8) ?u64 {
    return std.fmt.parseInt(u64, text, 10) catch null;
}

/// The verdict on `text`, the log of a run that started `spawned` processes to run its cases.
pub fn read(text: []const u8, spawned: u64) Verdict {
    var v: Verdict = .{ .spawned = spawned };
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| {
        if (line.len == 0) continue;
        if (std.mem.eql(u8, line, marker)) {
            v.started = true;
        } else if (std.mem.eql(u8, line, "open")) {
            v.opened += 1;
        } else if (std.mem.eql(u8, line, "close")) {
            v.closed += 1;
        } else if (std.mem.startsWith(u8, line, "program ")) {
            v.programs += 1;
            var roots: ?u64 = null;
            var expected: ?u64 = null;
            var fields = std.mem.tokenizeScalar(u8, line["program ".len..], ' ');
            while (fields.next()) |field| {
                const eq = std.mem.indexOfScalar(u8, field, '=') orelse {
                    v.malformed += 1;
                    continue;
                };
                const n = number(field[eq + 1 ..]) orelse {
                    v.malformed += 1;
                    continue;
                };
                const key = field[0..eq];
                if (std.mem.eql(u8, key, "roots")) roots = n;
                if (std.mem.eql(u8, key, "expected")) expected = n;
                if (std.mem.eql(u8, key, "visited")) v.visited += n;
                if (std.mem.eql(u8, key, "nodes")) v.nodes += n;
                if (std.mem.eql(u8, key, "shared")) v.shared += n;
                if (std.mem.eql(u8, key, "compared")) v.compared += n;
                if (std.mem.eql(u8, key, "mismatched")) v.differed += n;
            }
            if (roots == null or expected == null) {
                v.malformed += 1;
            } else {
                v.roots += roots.?;
                v.expected += expected.?;
                if (roots.? != expected.?) v.root_count_differs += 1;
            }
        } else if (std.mem.startsWith(u8, line, "skipped ")) {
            const why = line["skipped ".len..];
            const kinds = [_]struct { []const u8, *u64 }{
                .{ "refused", &v.refused },
                .{ "unsupported", &v.unsupported },
                .{ "tied", &v.tied },
                .{ "unbudgeted", &v.unbudgeted },
            };
            const known = for (kinds) |kind| {
                if (std.mem.eql(u8, why, kind[0])) {
                    kind[1].* += 1;
                    break true;
                }
            } else false;
            if (!known) v.malformed += 1;
        } else if (std.mem.startsWith(u8, line, "questions ")) {
            var fields = std.mem.tokenizeScalar(u8, line["questions ".len..], ' ');
            while (fields.next()) |field| {
                const eq = std.mem.indexOfScalar(u8, field, '=') orelse {
                    v.malformed += 1;
                    continue;
                };
                const slash = std.mem.indexOfScalar(u8, field, '/') orelse {
                    v.malformed += 1;
                    continue;
                };
                const by_program = number(field[eq + 1 .. slash]);
                const by_tree = number(field[slash + 1 ..]);
                if (by_program == null or by_tree == null) {
                    v.malformed += 1;
                    continue;
                }
                const known = for (walker_names, 0..) |name, i| {
                    if (std.mem.eql(u8, field[0..eq], name)) {
                        v.by_program[i] += by_program.?;
                        v.by_tree[i] += by_tree.?;
                        break true;
                    }
                } else false;
                if (!known) v.malformed += 1;
            }
        } else if (std.mem.startsWith(u8, line, "deferred ")) {
            var fields = std.mem.tokenizeScalar(u8, line["deferred ".len..], ' ');
            while (fields.next()) |field| {
                const eq = std.mem.indexOfScalar(u8, field, '=') orelse {
                    v.malformed += 1;
                    continue;
                };
                const n = number(field[eq + 1 ..]) orelse {
                    v.malformed += 1;
                    continue;
                };
                const known = for (deferral_names, 0..) |name, i| {
                    if (std.mem.eql(u8, field[0..eq], name)) {
                        v.deferred[i] += n;
                        break true;
                    }
                } else false;
                if (!known) v.malformed += 1;
            }
        } else if (std.mem.startsWith(u8, line, "fallback ")) {
            // A walker's first undeclared tree answer in a process, noted as it happened. The counts line carries the
            // number, but only if the process got to write it: this line stands on its own.
            v.noted += 1;
        } else {
            v.malformed += 1;
        }
    }
    return v;
}

/// Print what the run did, the evidence behind the verdict.
pub fn print(v: Verdict) void {
    std.debug.print("check: expr processes {d} opened, {d} closed, {d} started by the run; " ++
        "{d} undeclared tree answers noted\n", .{ v.opened, v.closed, v.spawned, v.noted });
    std.debug.print("check: expr programs {d} ({d} roots of {d} expected, {d} tree nodes, {d} array nodes, " ++
        "{d} shared), {d} property comparisons, {d} differed\n", .{
        v.programs, v.roots, v.expected, v.visited, v.nodes, v.shared, v.compared, v.differed,
    });
    std.debug.print("check: expr binds with no program: {d} refused by the budget, {d} unsupported, " ++
        "{d} already tied, " ++
        "{d} without a ledger\n", .{ v.refused, v.unsupported, v.tied, v.unbudgeted });
    std.debug.print("check: expr plan questions answered by the program / by the tree:", .{});
    for (walker_names, 0..) |name, i| std.debug.print(" {s} {d}/{d}", .{ name, v.by_program[i], v.by_tree[i] });
    std.debug.print("\n", .{});
    std.debug.print("check: expr plan questions deferred (answered by the tree, declared):", .{});
    for (deferral_names, 0..) |name, i| std.debug.print(" {s} {d}", .{ name, v.deferred[i] });
    std.debug.print("\n", .{});
}

/// The gate's own cases: a log, how many processes the run started, and whether the run it came from must fail.
const samples = [_]struct { label: []const u8, text: []const u8, spawned: u64 = 0, fails: bool }{
    .{
        .label = "a log with the runner's marker, closed accounts, matching roots and no gaps counts",
        .text = "runner\nopen\nopen\n" ++
            "program roots=3 expected=3 visited=9 nodes=7 shared=2 compared=120 mismatched=0\n" ++
            "skipped tied\n" ++
            "questions mentions=5/0 collect_columns=7/0\ndeferred late_projection=2 join_residual=1\nclose\nclose\n",
        .spawned = 1,
        .fails = false,
    },
    .{
        .label = "a budget refusal and a tree already tied are reported, not failures",
        .text = "runner\nopen\nskipped refused\nskipped tied\nskipped unbudgeted\nclose\n",
        .fails = false,
    },
    .{
        .label = "a run that started no process owes no evidence: the marker alone counts",
        .text = "runner\n",
        .fails = false,
    },
    .{
        .label = "a declared deferral on a refusal path, counted as it closed, counts",
        .text = "runner\nopen\nopen\ndeferred join_float_key=1\nclose\nclose\n",
        .spawned = 1,
        .fails = false,
    },
    .{
        .label = "a program that differed from its tree fails the run",
        .text = "runner\nopen\n" ++
            "program roots=3 expected=3 visited=9 nodes=7 shared=2 compared=120 mismatched=1\nclose\n",
        .fails = true,
    },
    .{
        .label = "a program with fewer roots than the query has fails the run",
        .text = "runner\nopen\n" ++
            "program roots=2 expected=3 visited=9 nodes=7 shared=2 compared=120 mismatched=0\nclose\n",
        .fails = true,
    },
    .{
        .label = "a log without the runner's marker is no evidence",
        .text = "open\nprogram roots=1 expected=1 visited=1 nodes=1 shared=0 compared=1 mismatched=0\nclose\n",
        .fails = true,
    },
    .{
        .label = "a log with only the runner's marker is no evidence of a run that started processes",
        .text = "runner\n",
        .spawned = 3,
        .fails = true,
    },
    .{
        .label = "fewer processes heard from than the run started is no evidence",
        .text = "runner\nopen\nopen\nclose\nclose\n",
        .spawned = 2,
        .fails = true,
    },
    .{
        .label = "a process that never closed its account fails the run, whatever else it wrote",
        .text = "runner\nopen\nopen\n" ++
            "program roots=1 expected=1 visited=1 nodes=1 shared=0 compared=1 mismatched=0\nclose\n",
        .spawned = 1,
        .fails = true,
    },
    .{
        .label = "an undeclared tree answer noted by a refusal that closed fails the run",
        .text = "runner\nopen\nopen\nfallback collect_columns\nquestions collect_columns=0/1\nclose\nclose\n",
        .spawned = 1,
        .fails = true,
    },
    .{
        .label = "an undeclared tree answer with no counts line of its own fails the run",
        .text = "runner\nopen\nopen\nfallback collect_columns\nclose\nclose\n",
        .spawned = 1,
        .fails = true,
    },
    .{
        .label = "an unreadable program line fails the run",
        .text = "runner\nprogram roots=one expected=1\n",
        .fails = true,
    },
    .{ .label = "an unreadable line fails the run", .text = "runner\nsomething else\n", .fails = true },
    .{
        .label = "a bound query the builder cannot represent fails the run",
        .text = "runner\nskipped unsupported\n",
        .fails = true,
    },
    .{
        .label = "a question the tree answered with no declared reason fails the run",
        .text = "runner\nquestions mentions=5/1\n",
        .fails = true,
    },
};

/// Run the gate on its own cases: how many it got wrong, each named. The runner's self-test calls it.
pub fn selfTest() u32 {
    var problems: u32 = 0;
    for (samples) |sample| {
        if ((read(sample.text, sample.spawned).failure() != null) != sample.fails) {
            problems += 1;
            std.debug.print("check: self-test: the parity gate is wrong: {s}\n", .{sample.label});
        }
    }
    return problems;
}

test "the parity gate passes what counts and fails what does not" {
    try std.testing.expectEqual(@as(u32, 0), selfTest());
    const v = read(samples[0].text, 1);
    try std.testing.expectEqual(@as(u64, 1), v.programs);
    try std.testing.expectEqual(@as(u64, 1), v.tied);
    try std.testing.expectEqual(@as(u64, 2), v.deferred[0]);
    try std.testing.expectEqual(@as(u64, 2), v.opened);
    try std.testing.expectEqual(@as(u64, 2), v.closed);
}
