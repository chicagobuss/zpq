//! Check the finished attempts, including the ones a particular run may never reach.
//! No scratch allocation: even a plan right at its memory limit gets the same check.
const std = @import("std");
const c = @import("contract.zig");
const Programs = @import("meaning/programs.zig").Programs;

pub fn check(attempts: []const c.Attempt, programs: *const Programs) void {
    for (attempts, 0..) |*attempt, i| {
        var v: Check = .{ .attempt = attempt, .programs = programs };
        v.run() catch |err| std.debug.panic(
            "invalid plan in attempt {d}, step {d} ({t}), producer {?d}: {t}",
            .{ i, v.reader.index(), attempt.steps[v.reader.index()].op, v.producer, err },
        );
        if (leavesGroupsOut(attempt)) for (attempt.edges) |edge| {
            if (edge.reason != .proof) continue; // the first one counts
            for (attempts[edge.target..]) |*later| if (leavesGroupsOut(later))
                std.debug.panic("if a group comes back that attempt {d} left out, a later one can do so too", .{i});
            break;
        } else std.debug.panic("if a group comes back that attempt {d} left out, there is no other one", .{i});
    }
}

/// Whether the first one is the other, but for the groups that it leaves out early.
pub fn sameButHaving(one: *const c.Attempt, other: *const c.Attempt) bool {
    var like = one.*;
    like.steps = other.steps;
    like.edges = other.edges;
    if (!std.meta.eql(like, other.*) or one.steps.len != other.steps.len) return false;
    return for (one.steps, other.steps) |its, theirs| {
        var step = its;
        if (step.op == .group) step.op.group.having = null;
        if (!std.meta.eql(step, theirs)) break false;
    } else true;
}

fn leavesGroupsOut(attempt: *const c.Attempt) bool {
    return for (attempt.steps) |step| {
        if (step.op == .group and step.op.group.having != null) break true;
    } else false;
}

/// The slot of the read that gives the one group key, through a projection if there is one.
pub fn keySlot(programs: *const Programs, all: []const c.Step, steps: []const c.StepId, plan: c.GroupPlan) ?usize {
    const key = programs.of(plan.keys[0]).does;
    if (key != .column) return null;
    const list = (if (steps.len == 1) all[steps[0].index()].op.rows.project else null) orelse return key.column;
    if (key.column >= list.len) return null;
    for (list) |prog| if (programs.of(prog).does != .column) return null;
    return programs.of(list[key.column]).does.column;
}

/// Whether a read that asks for a `c.Counted` may do so with these steps and this keeper after it. Nothing may depend on
/// where a row stands. `all`: the attempt's steps, of which `steps` are the arm's.
pub fn canCount(
    programs: *const Programs,
    read_: c.ReadPlan,
    all: []const c.Step,
    steps: []const c.StepId,
    plan: c.GroupPlan,
) bool {
    if (read_.columns.len == 0 or read_.mode == .raw) return false;
    if (read_.tests.len > 0 or read_.looked_up.len > 0) return false;
    if (read_.filter) |filter| {
        if (steps.len != 1) return false;
        const between = all[steps[0].index()];
        if (between.op != .rows or between.inputs.len > 0) return false;
        const rows = between.op.rows;
        if (rows.filter != filter.program or rows.for_join) return false;
        const program = programs.of(filter.program);
        if (program.scalars.len > 0) return false;
        if (plan.keys.len == 0 and (read_.columns.len != 1 or rows.movesColumns() or program.reads.len != 1 or program.reads[0] != 0))
            return false;
        // They leave out no row that the filter takes.
        for (read_.cuts) |cut| if (cut != .column or cut.column.seen) return false;
    } else if (steps.len > 0 or read_.cuts.len > 0) return false;
    if (read_.first_rows != null or read_.wanted != null or read_.best_first != null or read_.unread.len > 0) return false;
    if (plan.purpose != .answers or plan.order == .kept) return false;
    if (plan.keys.len > 0) {
        // A row group brings each group one number then, and it is known where the group begins.
        if (plan.keys.len != 1 or (plan.loop != .general and plan.loop != .coded)) return false;
        const slot = keySlot(programs, all, steps, plan) orelse return false;
        if ((read_.filter == null and read_.columns.len != 1) or slot >= read_.columns.len) return false;
        const own = read_.columns[slot].physical() orelse return false;
        if (own.wants != .value) return false;
        for (plan.totals) |total| if (total.keep != .count or total.arg != null) return false;
    } else if (plan.loop != .general or plan.few != null) return false;
    if (plan.enough != null or plan.only != null) return false;
    if (plan.counts.len != plan.totals.len) return false;
    for (plan.totals, plan.counts) |total, about| {
        if (total.filter != null or total.arg2 != null or total.distinct != null) return false;
        switch (total.keep) {
            .count, .int, .wide, .double => {},
            .min_bool, .max_bool, .min_int, .max_int, .min_wide, .max_wide => {},
            .min_double, .max_double, .min_bytes, .max_bytes => {},
            else => return false,
        }
        const arg = total.arg orelse {
            if (total.keep != .count or about != null) return false;
            continue;
        };
        const slot = about orelse return false;
        if (programs.of(arg).does != .column or programs.of(arg).does.column != slot) return false;
        if (slot >= read_.columns.len) return false;
        const own = read_.columns[slot].physical() orelse return false;
        if (own.wants != .value) return false;
    }
    return true;
}

/// Whether the read counts in the way that this keeper takes.
fn countsFor(programs: *const Programs, read_: c.ReadPlan, plan: c.GroupPlan) bool {
    return switch (read_.counts) {
        .none => true,
        .times => plan.keys.len == 0 or read_.filter == null and needsNoPlaces(programs, plan),
        .places => plan.keys.len == 1,
        .rows => plan.keys.len == 0 and for (plan.totals) |total| {
            if (total.arg != null) break false;
        } else true,
    };
}

/// Whether these groups are nothing but their key's values, and nobody asks where they begin. A DOUBLE has two zeros
/// that are one key, and the group has the one that came first.
pub fn needsNoPlaces(programs: *const Programs, plan: c.GroupPlan) bool {
    return plan.keys.len == 1 and plan.totals.len == 0 and plan.order == .any and plan.few == null and
        programs.of(plan.keys[0]).field.lane() != .double;
}

/// Whether a keeper asks nothing of a read but which rows there are, each once: its groups are nothing but their keys, and
/// those are the columns of the read as they are. Then a row group in which every row is like one that is there already
/// changes nothing. A DOUBLE has two zeros that are one key, and which of them the group has is up to the rows.
pub fn asksWhich(programs: *const Programs, read_: c.ReadPlan, steps: []const c.StepId, plan: c.GroupPlan) bool {
    if (steps.len > 0 or read_.columns.len == 0 or read_.mode == .raw) return false;
    if (read_.filter != null or read_.tests.len > 0 or read_.looked_up.len > 0 or read_.cuts.len > 0) return false;
    if (read_.first_rows != null or read_.wanted != null or read_.best_first != null or read_.unread.len > 0) return false;
    if (plan.purpose != .answers or plan.order == .kept or (plan.loop != .general and plan.loop != .coded)) return false;
    if (plan.totals.len > 0 or plan.few != null or plan.enough != null or plan.only != null) return false;
    for (plan.keys) |key| if (programs.of(key).does != .column or programs.of(key).field.lane() == .double) return false;
    return for (read_.columns, 0..) |column, slot| {
        const own = column.physical() orelse break false;
        if (own.wants != .value) break false;
        for (plan.keys) |key| {
            if (programs.of(key).does.column == slot) break;
        } else break false;
    } else true;
}

const Check = struct {
    attempt: *const c.Attempt,
    programs: *const Programs,
    reader: c.StepId = undefined,
    producer: ?usize = null,

    const Error = error{
        MissingInput,
        MissingScalar,
        InvalidProgram,
        WrongProduct,
        NotSealed,
        ReleasedEarly,
        InvalidLookup,
        InvalidCounts,
    };

    fn run(v: *Check) Error!void {
        for (v.attempt.steps, 0..) |step, i| {
            v.reader = .of(i);
            if (i == 0) if (v.attempt.borrowed) |relation| {
                if (step.relation != relation or step.inputs.len != 0 or !holdsBorrowed(step.op)) return error.WrongProduct;
                // Its programs and their scalar inputs belong to the workers.
                continue;
            };
            // The scalar operation defines a slot. Everywhere else a slot reads it.
            if (step.op != .scalar) try v.references(step.op);
        }
        for (v.attempt.phases, 0..) |phase, at| {
            if (v.attempt.borrowed != null and phase.into.index() == 0) return error.WrongProduct;
            try v.inputs(at, phase.into);
            for (phase.arms) |arm| {
                try v.stream(at, phase, arm);
                for (arm.instead) |other| {
                    if (other.steps.len != arm.steps.len or other.instead.len > 0) return error.WrongProduct;
                    try v.stream(at, phase, other);
                }
            }
        }
    }

    fn holdsBorrowed(op: c.Step.Op) bool {
        return switch (op) {
            .group => |group| group.purpose == .regroup,
            .sort => |sort| sort.keys.len == 0 and sort.limit == null and sort.offset == 0,
            else => false,
        };
    }

    fn stream(v: *Check, at: usize, phase: c.Phase, one: c.Arm) Error!void {
        const source = v.attempt.steps[one.read.index()];
        if (source.op == .read) {
            try v.inputs(at, one.read);
            for (source.op.read.tests) |ask| try v.lookup(one, ask);
            if (source.op.read.counts != .none) {
                const into = v.attempt.steps[phase.into.index()].op;
                if (into != .group or
                    !canCount(v.programs, source.op.read, v.attempt.steps, one.steps, into.group) or
                    !countsFor(v.programs, source.op.read, into.group)) return error.InvalidCounts;
                if (source.op.read.count_key != if (into.group.keys.len == 1) keySlot(v.programs, v.attempt.steps, one.steps, into.group).? else 0)
                    return error.InvalidCounts;
                if (phase.arms.len != 1 or v.attempt.budget.fixed) return error.InvalidCounts;
            }
            if (source.op.read.which != .none) {
                const into = v.attempt.steps[phase.into.index()].op;
                if (into != .group or !asksWhich(v.programs, source.op.read, one.steps, into.group)) return error.InvalidCounts;
                if (phase.arms.len != 1 or v.attempt.budget.fixed) return error.InvalidCounts;
                if (source.op.read.which == .but_null and source.op.read.columns.len != 1) return error.InvalidCounts;
            }
        } else {
            // The arm's stream is itself a product. Its own inputs were needed when it was made.
            v.reader = phase.into;
            try v.live(at, one.read);
        }
        for (one.steps) |id| {
            if (v.attempt.borrowed != null and id.index() == 0) return error.WrongProduct;
            try v.inputs(at, id);
        }
    }

    fn inputs(v: *Check, at: usize, id: c.StepId) Error!void {
        v.reader = id;
        for (v.attempt.steps[id.index()].inputs) |input| try v.live(at, input);
    }

    fn live(v: *Check, at: usize, input: c.StepId) Error!void {
        v.producer = input.index();
        if (input.index() != 0 or v.attempt.borrowed == null) for (v.attempt.phases[0..at]) |phase| {
            if (phase.into == input) break;
        } else return error.NotSealed;
        // Release looks through the entire suffix. If it sees this use immediately before the
        // reader's phase, it sees it at every earlier boundary back to the producer.
        if (!v.attempt.neededFrom(at, input)) return error.ReleasedEarly;
    }

    /// A read borrows a lookup from a probe in the same arm. The probe owns the dependency.
    fn lookup(v: *Check, arm: c.Arm, ask: c.KeyTest) Error!void {
        v.producer = ask.held.index();
        if (std.mem.indexOfScalar(c.StepId, arm.steps, ask.step) == null) return error.InvalidLookup;
        const op = v.attempt.steps[ask.step.index()].op;
        if (op != .probe or op.probe.held() != ask.held) return error.InvalidLookup;
        const drops = switch (op.probe.does) {
            .keep => |keep| keep.step == ask.step,
            .keep_if => |keep| keep.when == .there,
            .pair => |pair| pair.unmatched == .drop,
        };
        if (!drops) return error.InvalidLookup;
        if (ask.columns.len != op.probe.keys.len) return error.InvalidLookup;
        const plan = v.attempt.steps[arm.read.index()].op.read;
        for (ask.columns) |column| {
            if (std.mem.indexOfScalar(c.ColumnId, plan.unread, column) != null) return error.InvalidLookup;
            for (plan.columns) |slot| {
                if (slot.isValueOf(column)) break;
            } else return error.InvalidLookup;
        }
    }

    /// Follow the evaluator's actual reads. A scalar and a coercion bypass the list of scalar
    /// slots that the planner uses when computing inputs.
    fn program(v: *Check, start: c.ProgramId) Error!void {
        var id = start;
        for (0..v.programs.list.items.len) |_| {
            if (id.index() >= v.programs.list.items.len) return error.InvalidProgram;
            const expr = v.programs.of(id);
            switch (expr.does) {
                .column => return,
                .scalar => |slot| return v.references(slot),
                .coerce => |co| id = co.input,
                .value, .condition => return v.references(expr.scalars),
            }
        }
        return error.InvalidProgram; // a cycle of coercions
    }

    fn producerOp(v: *Check, id: c.StepId) Error!c.Step.Op {
        v.producer = id.index();
        if (id.index() >= v.attempt.steps.len) return error.NotSealed;
        return v.attempt.steps[id.index()].op;
    }

    /// The driver opens cuts itself, before a worker can check the product's type.
    fn product(v: *Check, value: anytype) Error!void {
        const T = @TypeOf(value);
        if (T == @FieldType(c.Cut, "scalar_cmp")) {
            if (try v.producerOp(value.producer) != .scalar) return error.WrongProduct;
        } else if (T == @FieldType(c.Cut, "keys_of")) {
            switch (try v.producerOp(value.producer)) {
                .keys, .build => {},
                .group => |g| if (g.purpose != .answers or g.order != .appearance) return error.WrongProduct,
                else => return error.WrongProduct,
            }
        } else if (T == c.Sealed(c.Keys)) {
            switch (try v.producerOp(value.step)) {
                .keys, .build => {},
                else => return error.WrongProduct,
            }
        } else if (T == c.Sealed(c.Matches)) {
            if (try v.producerOp(value.step) != .build) return error.WrongProduct;
        } else if (T == c.Sealed(c.StoredRows)) {
            if (try v.producerOp(value.step) != .marks) return error.WrongProduct;
        } else if (T == c.Sealed(c.MergeableGroups)) {
            switch (try v.producerOp(value.step)) {
                .group => |g| if (g.purpose != .regroup) return error.WrongProduct,
                .regroup => |g| if (!g.for_regroup) return error.WrongProduct,
                else => return error.WrongProduct,
            }
        }
    }

    /// Walk the operation independently of the code that collected its inputs. This includes
    /// programs nested in totals, frame bounds and filters moved onto reads.
    fn references(v: *Check, value: anytype) Error!void {
        const T = @TypeOf(value);
        if (T == c.StepId) {
            v.producer = value.index();
            const listed = v.attempt.steps[v.reader.index()].inputs;
            if (std.mem.indexOfScalar(c.StepId, listed, value) == null) return error.MissingInput;
            return;
        }
        if (T == c.ProgramId) return v.program(value);
        if (T == c.ScalarId) {
            v.producer = null;
            for (v.attempt.steps, 0..) |step, i| {
                if (step.op == .scalar and step.op.scalar == value) return v.references(c.StepId.of(i));
            }
            return error.MissingScalar;
        }
        if (@typeInfo(T) == .@"struct") try v.product(value);
        switch (@typeInfo(T)) {
            .@"struct" => |s| inline for (s.field_names) |name| {
                // These IDs identify the lookup checked above. All other step IDs are inputs.
                if (comptime T == c.KeyTest) {
                    if (comptime std.mem.eql(u8, name, "step") or std.mem.eql(u8, name, "held")) continue;
                }
                if (comptime T == @FieldType(c.ProbePlan.Does, "keep") and std.mem.eql(u8, name, "step")) continue;
                try v.references(@field(value, name));
            },
            .@"union" => switch (value) {
                inline else => |part| try v.references(part),
            },
            .optional => if (value) |part| try v.references(part),
            .pointer => |ptr| {
                if (ptr.size != .slice) @compileError("check plan references in " ++ @typeName(T));
                switch (@typeInfo(ptr.child)) {
                    .int, .bool, .float => {},
                    else => for (value) |part| try v.references(part),
                }
            },
            .array => for (value) |part| try v.references(part),
            .void, .int, .float, .bool, .@"enum" => {},
            else => @compileError("check plan references in " ++ @typeName(T)),
        }
    }
};

const t = std.testing;

fn stepOf(op: c.Step.Op) c.Step {
    return .{ .relation = .of(0), .inputs = &.{}, .schema = &.{}, .op = op };
}

const read: c.Step.Op = .{ .read = .{ .source = .of(0), .columns = &.{} } };
const keys: c.Step.Op = .{ .keys = .{ .keys = &.{} } };
const build: c.Step.Op = .{ .build = .{ .keys = &.{}, .holds = &.{}, .key_slots = &.{} } };
const scalar: c.Step.Op = .{ .scalar = .of(0) };

fn attemptOf(steps: []const c.Step, phases: []const c.Phase) c.Attempt {
    return .{ .steps = steps, .phases = phases, .workers = 1, .budget = .{ .peak = 1 << 20 } };
}

/// Check a good plan first. Then remove only the input, leaving the reference intact.
fn missing(programs: *const Programs, producer: c.Step.Op, consumer: c.Step.Op) !void {
    var steps = [_]c.Step{ stepOf(producer), stepOf(read), stepOf(.{ .rows = .{} }), stepOf(.{ .limit = .{} }) };
    const at: usize = switch (consumer) {
        .read => 1,
        .rows, .probe => 2,
        else => 3,
    };
    steps[at] = stepOf(consumer);
    steps[at].inputs = &.{.of(0)};
    const attempt = attemptOf(&steps, &.{
        .{ .into = .of(0), .arms = &.{} },
        .{ .into = .of(3), .arms = &.{.{ .read = .of(1), .steps = &.{.of(2)} }} },
    });
    var v: Check = .{ .attempt = &attempt, .programs = programs };
    try v.run();
    steps[at].inputs = &.{};
    try t.expectError(error.MissingInput, v.run());
    try t.expectEqual(c.StepId.of(at), v.reader);
    try t.expectEqual(@as(?usize, 0), v.producer);
}

test "engine plan requires each cut, join, late fetch and grouping to name its producer" {
    const p: Programs = .{ .arena = t.allocator, .parse = undefined };
    for ([_]c.Cut{
        .{ .keys_of = .{ .producer = .of(0), .at = .{ .column = .of(0) } } },
        .{ .keys_of = .{ .producer = .of(0), .at = .position } },
        .{ .scalar_cmp = .{ .producer = .of(0), .column = .of(0), .op = .eq } },
    }) |cut| {
        var op = read;
        op.read.cuts = &.{cut};
        try missing(&p, if (cut == .scalar_cmp) scalar else keys, op);
    }
    for ([_]c.ProbePlan.Does{
        .{ .keep = .{ .table = .{ .step = .of(0) }, .when = .there } },
        .{ .keep_if = .{ .table = .{ .step = .of(0) }, .when = .not_there } },
        .{ .pair = .{ .table = .{ .step = .of(0) }, .unmatched = .drop } },
    }) |does| {
        const probe: c.ProbePlan = .{ .keys = &.{}, .does = does, .out = &.{} };
        try missing(&p, if (does == .keep) keys else build, .{ .probe = probe });
    }
    var late = build;
    late.build.expects = .{ .step = .of(0) };
    try missing(&p, keys, late);
    try missing(&p, build, .{ .group = .{
        .keys = &.{},
        .totals = &.{},
        .enough = .{ .keys = &.{0}, .once = &.{.{ .step = .of(0) }} },
    } });
    try missing(&p, .{ .group = .{ .keys = &.{}, .totals = &.{}, .purpose = .regroup } }, .{
        .regroup = .{ .groups = .{ .step = .of(0) }, .keys = &.{}, .calls = &.{} },
    });
}

test "engine plan follows scalar uses inside programs, even on the read and deep inside a window" {
    var p: Programs = .{ .arena = t.allocator, .parse = undefined };
    defer p.list.deinit(t.allocator);
    // Leave both scalar lists empty to simulate a missed dependency during binding.
    try p.list.append(t.allocator, .{
        .does = .{ .scalar = .of(0) },
        .field = .{ .name = "s", .meaning = .int64 },
        .reads = &.{},
    });
    try p.list.append(t.allocator, .{
        .does = .{ .coerce = .{ .input = .of(0), .from = .int64, .to = .float64 } },
        .field = .{ .name = "cast", .meaning = .float64 },
        .reads = &.{},
    });
    try missing(&p, scalar, .{ .rows = .{ .project = &.{.of(1)} } });
    const expr = try p.literal(.int64, .{ .int_const = 1 }, "x");
    p.list.items[expr.index()].scalars = &.{.of(0)};
    try missing(&p, scalar, .{ .rows = .{ .project = &.{expr} } });
    const id: c.ProgramId = .of(0);
    var filtered = read;
    filtered.read.filter = .{ .program = id, .reads = &.{}, .only = &.{}, .implied = false };
    for ([_]c.Step.Op{
        filtered,
        .{ .rows = .{ .project = &.{id} } },
        .{ .group = .{ .keys = &.{}, .totals = &.{.{ .keep = .int, .arg = id }} } },
        .{ .keys = .{ .keys = &.{id} } },
        .{ .build = .{ .keys = &.{id}, .holds = &.{}, .key_slots = &.{null} } },
        .{ .sort = .{ .keys = &.{.{ .expr = id, .direction = .asc, .nulls = .last }} } },
        .{ .window = .{ .asked = .{ .partition = &.{}, .order = &.{}, .kept = &.{}, .calls = &.{.{
            .what = .{ .total = .{ .kind = .count } },
            .frame = .{ .end = .{ .to = .{ .key = id, .bound = id } } },
        }} }, .totals = &.{null} } },
    }) |op| try missing(&p, scalar, op);
}

test "engine plan checks a borrowed lookup against the probe of this arm" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var p: Programs = .{ .arena = arena.allocator(), .parse = undefined };
    const fields: c.Schema = &.{.{ .name = "k", .meaning = .int64 }};
    const key = try p.column(fields, 0);
    var ask: c.KeyTest = .{ .step = .of(2), .held = .of(0), .columns = &.{.of(0)} };
    var steps = [_]c.Step{ stepOf(keys), stepOf(read), stepOf(.{ .probe = .{
        .keys = &.{},
        .out = &.{},
        .does = .{ .keep = .{ .table = .{ .step = .of(0) }, .when = .there, .step = .of(2) } },
    } }), stepOf(.{ .limit = .{} }) };
    steps[1].op.read.columns = &.{.of(0)};
    steps[1].op.read.tests = (&ask)[0..1];
    steps[2].op.probe.keys = &.{key};
    steps[2].inputs = &.{.of(0)};
    const attempt = attemptOf(&steps, &.{
        .{ .into = .of(0), .arms = &.{} },
        .{ .into = .of(3), .arms = &.{.{ .read = .of(1), .steps = &.{.of(2)} }} },
    });
    var v: Check = .{ .attempt = &attempt, .programs = &p };
    try v.run();
    steps[1].op.read.unread = &.{.of(0)};
    try t.expectError(error.InvalidLookup, v.run());
    steps[1].op.read.unread = &.{};
    ask.columns = &.{.of(1)};
    try t.expectError(error.InvalidLookup, v.run());
    ask.columns = &.{};
    try t.expectError(error.InvalidLookup, v.run());
    ask.columns = &.{.of(0)};
    ask.step = .of(3);
    try t.expectError(error.InvalidLookup, v.run());
    ask.step = .of(2);
    ask.held = .of(1);
    try t.expectError(error.InvalidLookup, v.run());
    ask.held = .of(0);
    steps[2].op.probe.does.keep.step = null;
    try t.expectError(error.InvalidLookup, v.run());
}

test "engine plan checks every other order of an arm as it does the arm" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var p: Programs = .{ .arena = arena.allocator(), .parse = undefined };
    const key = try p.column(&.{.{ .name = "k", .meaning = .int64 }}, 0);
    const probe: c.Step = .{ .relation = .of(0), .inputs = &.{.of(0)}, .schema = &.{}, .op = .{ .probe = .{
        .keys = &.{key},
        .out = &.{},
        .does = .{ .keep = .{ .table = .{ .step = .of(0) }, .when = .there } },
    } } };
    var steps = [_]c.Step{ stepOf(keys), stepOf(read), probe, stepOf(.{ .limit = .{} }), stepOf(read), probe };
    var others = [_]c.Arm{.{ .read = .of(4), .steps = &.{.of(5)} }};
    const attempt = attemptOf(&steps, &.{
        .{ .into = .of(0), .arms = &.{} },
        .{ .into = .of(3), .arms = &.{.{ .read = .of(1), .steps = &.{.of(2)}, .instead = &others }} },
    });
    var v: Check = .{ .attempt = &attempt, .programs = &p };
    try v.run();
    others[0].steps = &.{};
    try t.expectError(error.WrongProduct, v.run());
    others[0] = .{ .read = .of(4), .steps = &.{.of(5)}, .instead = &.{.{ .read = .of(1), .steps = &.{.of(2)} }} };
    try t.expectError(error.WrongProduct, v.run());
    others[0].instead = &.{};
    // The test of a copied read has to name the step of its own arm.
    var ask: c.KeyTest = .{ .step = .of(5), .held = .of(0), .columns = &.{.of(0)} };
    for ([_]usize{ 2, 5 }) |at| steps[at].op.probe.does.keep.step = .of(at);
    steps[4].op.read.columns = &.{.of(0)};
    steps[4].op.read.tests = (&ask)[0..1];
    try v.run();
    ask.step = .of(2);
    try t.expectError(error.InvalidLookup, v.run());
}

test "engine plan lets a read count only for totals of whole columns" {
    const field: c.Field = .{ .name = "x", .meaning = .int64 };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var p: Programs = .{ .arena = arena.allocator(), .parse = undefined };
    const x = try p.column(&.{field}, 0);
    const other: c.ReadSlot = .{ .column = .{ .id = .of(1), .wants = .presence } };
    const good_read: c.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), other }, .counts = .times };
    const totals: []const c.Total = &.{ .{ .keep = .int, .arg = x }, .{ .keep = .count } };
    const good: c.GroupPlan = .{ .keys = &.{}, .totals = totals, .counts = &.{ 0, null } };
    try t.expect(canCount(&p, good_read, &.{}, &.{}, good));
    try t.expect(!canCount(&p, good_read, &.{}, &.{.of(1)}, good));
    inline for (.{
        .{ "columns", @as([]const c.ReadSlot, &.{}) },
        .{ "columns", @as([]const c.ReadSlot, &.{.position}) },
        .{ "columns", @as([]const c.ReadSlot, &.{other}) },
        .{ "mode", .raw },
        .{ "first_rows", @as(c.ReadPlan.FirstRows, .{ .about = 5 }) },
        .{ "first_rows", @as(c.ReadPlan.FirstRows, .{ .exact = 5 }) },
        .{ "wanted", @as(c.ReadPlan.Wanted, .{ .rows = 5 }) },
        .{ "unread", @as([]const c.ColumnId, &.{.of(1)}) },
        .{ "looked_up", @as([]const c.ColumnId, &.{.of(0)}) },
        .{ "filter", @as(@FieldType(c.ReadPlan, "filter"), .{ .program = x, .reads = &.{.of(0)}, .only = &.{}, .implied = true }) },
        .{ "cuts", @as([]const c.Cut, &.{.{ .positions = &.{} }}) },
        .{ "tests", @as([]const c.KeyTest, &.{.{ .step = .of(1), .held = .of(0), .columns = &.{} }}) },
    }) |change| {
        var bad = good_read;
        @field(bad, change[0]) = change[1];
        errdefer std.debug.print("read: {s}\n", .{change[0]});
        try t.expect(!canCount(&p, bad, &.{}, &.{}, good));
    }
    inline for (.{
        .{ "keys", @as([]const c.ProgramId, &.{x}) },
        .{ "counts", @as([]const ?usize, &.{}) },
        .{ "counts", @as([]const ?usize, &.{ 1, null }) },
        .{ "counts", @as([]const ?usize, &.{ null, null }) },
        .{ "counts", @as([]const ?usize, &.{ 0, 0 }) },
        .{ "purpose", .regroup },
        .{ "purpose", .sent },
        .{ "few", @as(c.GroupPlan.Few, .{ .rows = 5, .total = 0, .wanted = 1, .alone = false }) },
        .{ "loop", .coded },
        .{ "totals", @as([]const c.Total, &.{ .{ .keep = .int, .arg = x, .filter = x }, .{ .keep = .count } }) },
        .{ "totals", @as([]const c.Total, &.{ .{ .keep = .int, .arg = x, .arg2 = x }, .{ .keep = .count } }) },
        .{ "totals", @as([]const c.Total, &.{ .{ .keep = .int, .arg = x, .distinct = .int }, .{ .keep = .count } }) },
        .{ "totals", @as([]const c.Total, &.{ .{ .keep = .variance, .arg = x }, .{ .keep = .count } }) },
        .{ "totals", @as([]const c.Total, &.{ .{ .keep = .int }, .{ .keep = .count } }) },
    }) |change| {
        var bad = good;
        @field(bad, change[0]) = change[1];
        errdefer std.debug.print("group: {s}\n", .{change[0]});
        try t.expect(!canCount(&p, good_read, &.{}, &.{}, bad));
    }
}

test "engine plan lets a read count groups of its only column, and what one filter of that leaves" {
    const field: c.Field = .{ .name = "x", .meaning = .int64 };
    const fields: []const c.Field = &.{ field, field };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var p: Programs = .{ .arena = arena.allocator(), .parse = undefined };
    const x = try p.column(fields, 0);
    const y = try p.column(fields, 1);
    const some = p.list.items.len;
    try p.list.appendNTimes(p.arena, p.of(x), 4); // each is another program than the key's
    p.list.items[some + 1].scalars = &.{.of(0)};
    p.list.items[some + 2].reads = &.{ 0, 1 };
    p.list.items[some + 3].does = .{ .scalar = .of(0) };
    const own: c.ProgramId, const waiting: c.ProgramId, const both: c.ProgramId, const expr: c.ProgramId =
        .{ .of(some), .of(some + 1), .of(some + 2), .of(some + 3) };
    const Filter = @FieldType(c.ReadPlan, "filter");
    const by = struct {
        fn by(program: c.ProgramId) Filter {
            return .{ .program = program, .reads = &.{.of(0)}, .only = &.{}, .implied = false };
        }
    }.by;
    const static: c.Cut = .{ .column = .{ .id = .of(0), .set = .none, .keep_null = false } };
    const seen: c.Cut = .{ .column = .{ .id = .of(0), .set = .none, .keep_null = false, .seen = true } };
    const presence: c.ReadSlot = .{ .column = .{ .id = .of(0), .wants = .presence } };
    const read_: c.ReadPlan = .{ .source = .of(0), .columns = &.{.of(0)}, .filter = by(own), .cuts = &.{static} };
    const count: c.Total = .{ .keep = .count };
    const good: c.GroupPlan = .{ .keys = &.{x}, .totals = &.{count}, .counts = &.{null} };
    const steps = [_]c.Step{
        stepOf(.{ .rows = .{ .filter = own } }),
        stepOf(.{ .rows = .{ .filter = x } }),
        stepOf(.{ .rows = .{ .filter = own, .project = &.{expr} } }),
        stepOf(.{ .rows = .{ .filter = own, .for_join = true } }),
        stepOf(.{ .limit = .{} }),
        stepOf(.{ .rows = .{ .filter = waiting } }),
        stepOf(.{ .rows = .{ .filter = both } }),
        stepOf(.{ .rows = .{ .filter = own, .project = &.{x} } }),
        stepOf(.{ .rows = .{ .filter = both, .project = &.{y} } }),
        stepOf(.{ .rows = .{ .filter = own, .project = &.{} } }),
    };
    try t.expect(canCount(&p, read_, &steps, &.{.of(0)}, good));
    // A pure-column projection and a multi-column filter are accepted for a single key.
    try t.expect(canCount(&p, read_, &steps, &.{.of(7)}, good));
    var two_col = read_;
    two_col.columns = &.{ .of(0), .of(1) };
    two_col.filter = by(both);
    try t.expect(canCount(&p, two_col, &steps, &.{.of(8)}, good));
    try t.expectEqual(@as(?usize, 1), keySlot(&p, &steps, &.{.of(8)}, good));
    // Without the filter there is no step, and without the step no filter.
    var whole = read_;
    whole.filter = null;
    try t.expect(!canCount(&p, whole, &steps, &.{}, good)); // the cuts leave out rows
    whole.cuts = &.{};
    try t.expect(canCount(&p, whole, &steps, &.{}, good));
    try t.expect(!canCount(&p, whole, &steps, &.{.of(0)}, good));
    try t.expect(!canCount(&p, read_, &steps, &.{}, good));
    try t.expect(!canCount(&p, read_, &steps, &.{ .of(0), .of(0) }, good));
    for (1..5) |n| try t.expect(!canCount(&p, read_, &steps, &.{.of(n)}, good));
    var needs = steps;
    needs[0].inputs = &.{.of(4)};
    try t.expect(!canCount(&p, read_, &needs, &.{.of(0)}, good));
    inline for (.{
        .{ "filter", by(waiting), 5 },
        .{ "cuts", @as([]const c.Cut, &.{seen}), 0 },
        .{ "cuts", @as([]const c.Cut, &.{.{ .positions = &.{} }}), 0 },
        .{ "cuts", @as([]const c.Cut, &.{.{ .any = &.{} }}), 0 },
        .{ "columns", @as([]const c.ReadSlot, &.{presence}), 0 },
    }) |change| {
        var bad = read_;
        @field(bad, change[0]) = change[1];
        errdefer std.debug.print("read: {s}, step {d}\n", .{ change[0], change[2] });
        try t.expect(!canCount(&p, bad, &steps, &.{.of(change[2])}, good));
    }
    var ungrouped = good;
    ungrouped.keys = &.{};
    try t.expect(!canCount(&p, two_col, &steps, &.{.of(6)}, ungrouped));
    try t.expect(!canCount(&p, read_, &steps, &.{.of(7)}, ungrouped));
    // Of no column at all the number of rows is still known.
    try t.expect(canCount(&p, read_, &steps, &.{.of(9)}, ungrouped));
    inline for (.{
        .{ "keys", @as([]const c.ProgramId, &.{ x, x }), false },
        .{ "keys", @as([]const c.ProgramId, &.{y}), false },
        .{ "keys", @as([]const c.ProgramId, &.{}), true },
        .{ "loop", .coded, true },
        .{ "order", .any, true },
        .{ "order", .told, true },
        .{ "order", .kept, false },
        .{ "purpose", .regroup, false },
        .{ "purpose", .sent, false },
        .{ "few", @as(c.GroupPlan.Few, .{ .rows = 5, .total = 0, .wanted = 1, .alone = false }), true },
        .{ "totals", @as([]const c.Total, &.{.{ .keep = .count, .arg = x }}), false },
        .{ "totals", @as([]const c.Total, &.{.{ .keep = .int, .arg = x }}), false },
        .{ "totals", @as([]const c.Total, &.{.{ .keep = .count, .filter = x }}), false },
    }) |change| {
        var other = good;
        @field(other, change[0]) = change[1];
        errdefer std.debug.print("group: {s}\n", .{change[0]});
        try t.expectEqual(change[2], canCount(&p, read_, &steps, &.{.of(0)}, other));
    }
    // Check.stream rejects a mismatched count_key.
    var check_steps = [_]c.Step{
        stepOf(.{ .read = .{ .source = .of(0), .columns = &.{ .of(0), .of(1) }, .filter = by(both), .counts = .places, .count_key = 0 } }),
        stepOf(.{ .rows = .{ .filter = both, .project = &.{y} } }),
        stepOf(.{ .group = good }),
    };
    const phases = [_]c.Phase{.{ .into = .of(2), .arms = &.{.{ .read = .of(0), .steps = &.{.of(1)} }} }};
    const bad_attempt = attemptOf(&check_steps, &phases);
    var v: Check = .{ .attempt = &bad_attempt, .programs = &p };
    try t.expectError(error.InvalidCounts, v.run());
    check_steps[0].op.read.count_key = 1;
    try v.run();
}

test "engine plan keeps a result through intervening phases and refuses a read before sealing" {
    const p: Programs = .{ .arena = t.allocator, .parse = undefined };
    var steps = [_]c.Step{ stepOf(.{ .sort = .{} }), stepOf(keys), stepOf(.{ .limit = .{} }) };
    steps[2].inputs = &.{.of(1)};
    const attempt = attemptOf(&steps, &.{
        .{ .into = .of(0), .arms = &.{} },
        .{ .into = .of(1), .arms = &.{} },
        .{ .into = .of(2), .arms = &.{.{ .read = .of(0), .steps = &.{} }} },
    });
    var v: Check = .{ .attempt = &attempt, .programs = &p };
    try v.run();
    try t.expect(attempt.neededFrom(1, .of(0)));
    try t.expect(attempt.neededFrom(2, .of(0)));
    try t.expect(!attempt.neededFrom(3, .of(0)));
    steps[0].inputs = &.{.of(1)};
    try t.expectError(error.NotSealed, v.run());
}

test "engine plan rejects a listed producer of the wrong kind" {
    const p: Programs = .{ .arena = t.allocator, .parse = undefined };
    var steps = [_]c.Step{ stepOf(keys), stepOf(read), stepOf(.{ .limit = .{} }) };
    steps[1].inputs = &.{.of(0)};
    steps[1].op.read.cuts = &.{.{ .scalar_cmp = .{ .producer = .of(0), .column = .of(0), .op = .eq } }};
    const attempt = attemptOf(&steps, &.{
        .{ .into = .of(0), .arms = &.{} },
        .{ .into = .of(2), .arms = &.{.{ .read = .of(1), .steps = &.{} }} },
    });
    var v: Check = .{ .attempt = &attempt, .programs = &p };
    try t.expectError(error.WrongProduct, v.run());
    steps[0].op = scalar;
    try v.run();
}

test "engine plan borrows only step zero and never produces it" {
    const p: Programs = .{ .arena = t.allocator, .parse = undefined };
    const group = stepOf(.{ .group = .{ .keys = &.{}, .totals = &.{}, .purpose = .regroup } });
    const steps = [_]c.Step{ group, group, stepOf(.{ .limit = .{} }) };
    var attempt = attemptOf(&steps, &.{.{ .into = .of(2), .arms = &.{.{ .read = .of(0), .steps = &.{} }} }});
    var v: Check = .{ .attempt = &attempt, .programs = &p };
    try t.expectError(error.NotSealed, v.run());
    attempt.borrowed = .of(1);
    try t.expectError(error.WrongProduct, v.run());
    attempt.borrowed = .of(0);
    try v.run();
    attempt.phases = &.{.{ .into = .of(2), .arms = &.{.{ .read = .of(1), .steps = &.{} }} }};
    try t.expectError(error.NotSealed, v.run());
    attempt.phases = &.{.{ .into = .of(0), .arms = &.{} }};
    try t.expectError(error.WrongProduct, v.run());
}
