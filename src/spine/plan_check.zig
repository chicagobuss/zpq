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
    }
}

/// Whether a read that asks for a `c.Counted` may do so with these steps and this keeper after it. Nothing may depend on
/// where a row stands, or on what its other columns have, and no row may be left out.
pub fn canCount(programs: *const Programs, read_: c.ReadPlan, steps: []const c.StepId, plan: c.GroupPlan) bool {
    if (steps.len > 0 or read_.columns.len == 0 or read_.mode == .raw) return false;
    if (read_.filter != null or read_.tests.len > 0 or read_.looked_up.len > 0 or read_.cuts.len > 0) return false;
    if (read_.first_rows != null or read_.wanted != null or read_.best_first != null or read_.unread.len > 0) return false;
    if (plan.keys.len > 0 or plan.loop != .general or plan.purpose != .answers) return false;
    if (plan.enough != null or plan.only != null or plan.few != null) return false;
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
            if (i == 0) if (v.attempt.borrowed_group) |relation| {
                if (step.relation != relation or step.op != .group or step.op.group.purpose != .regroup or step.inputs.len != 0)
                    return error.WrongProduct;
                // Its programs and their scalar inputs belong to the workers.
                continue;
            };
            // The scalar operation defines a slot. Everywhere else a slot reads it.
            if (step.op != .scalar) try v.references(step.op);
        }
        for (v.attempt.phases, 0..) |phase, at| {
            if (v.attempt.borrowed_group != null and phase.into.index() == 0) return error.WrongProduct;
            try v.inputs(at, phase.into);
            for (phase.arms) |arm| {
                const source = v.attempt.steps[arm.read.index()];
                if (source.op == .read) {
                    try v.inputs(at, arm.read);
                    for (source.op.read.tests) |ask| try v.lookup(arm, ask);
                    if (source.op.read.counts) {
                        const into = v.attempt.steps[phase.into.index()].op;
                        if (into != .group or !canCount(v.programs, source.op.read, arm.steps, into.group))
                            return error.InvalidCounts;
                        if (phase.arms.len != 1 or v.attempt.budget.fixed) return error.InvalidCounts;
                    }
                } else {
                    // The arm's stream is itself a product. Its own inputs were needed when it was made.
                    v.reader = phase.into;
                    try v.live(at, arm.read);
                }
                for (arm.steps) |id| {
                    if (v.attempt.borrowed_group != null and id.index() == 0) return error.WrongProduct;
                    try v.inputs(at, id);
                }
            }
        }
    }

    fn inputs(v: *Check, at: usize, id: c.StepId) Error!void {
        v.reader = id;
        for (v.attempt.steps[id.index()].inputs) |input| try v.live(at, input);
    }

    fn live(v: *Check, at: usize, input: c.StepId) Error!void {
        v.producer = input.index();
        if (input.index() != 0 or v.attempt.borrowed_group == null) for (v.attempt.phases[0..at]) |phase| {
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
        if (op != .probe or op.probe.does != .keep) return error.InvalidLookup;
        const keep = op.probe.does.keep;
        if (keep.step != ask.step or keep.table.step != ask.held) return error.InvalidLookup;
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
            if (try v.producerOp(value.step) != .keys) return error.WrongProduct;
        } else if (T == c.Sealed(c.Matches)) {
            if (try v.producerOp(value.step) != .build) return error.WrongProduct;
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

test "spine plan requires each cut, join, late fetch and grouping to name its producer" {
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

test "spine plan follows scalar uses inside programs, even on the read and deep inside a window" {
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

test "spine plan checks a borrowed lookup against the probe of this arm" {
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

test "spine plan lets a read count only for totals of whole columns" {
    const field: c.Field = .{ .name = "x", .meaning = .int64 };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var p: Programs = .{ .arena = arena.allocator(), .parse = undefined };
    const x = try p.column(&.{field}, 0);
    const other: c.ReadSlot = .{ .column = .{ .id = .of(1), .wants = .presence } };
    const good_read: c.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), other }, .counts = true };
    const totals: []const c.Total = &.{ .{ .keep = .int, .arg = x }, .{ .keep = .count } };
    const good: c.GroupPlan = .{ .keys = &.{}, .totals = totals, .counts = &.{ 0, null } };
    try t.expect(canCount(&p, good_read, &.{}, good));
    try t.expect(!canCount(&p, good_read, &.{.of(1)}, good));
    inline for (.{
        .{ "columns", @as([]const c.ReadSlot, &.{}) },
        .{ "columns", @as([]const c.ReadSlot, &.{.position}) },
        .{ "columns", @as([]const c.ReadSlot, &.{other}) },
        .{ "mode", .raw },
        .{ "first_rows", 5 },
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
        try t.expect(!canCount(&p, bad, &.{}, good));
    }
    inline for (.{
        .{ "keys", @as([]const c.ProgramId, &.{x}) },
        .{ "counts", @as([]const ?usize, &.{}) },
        .{ "counts", @as([]const ?usize, &.{ 1, null }) },
        .{ "counts", @as([]const ?usize, &.{ null, null }) },
        .{ "counts", @as([]const ?usize, &.{ 0, 0 }) },
        .{ "purpose", .regroup },
        .{ "purpose", .sent },
        .{ "few", 5 },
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
        try t.expect(!canCount(&p, good_read, &.{}, bad));
    }
}

test "spine plan keeps a result through intervening phases and refuses a read before sealing" {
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

test "spine plan rejects a listed producer of the wrong kind" {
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

test "spine plan borrows only step zero and never produces it" {
    const p: Programs = .{ .arena = t.allocator, .parse = undefined };
    const group = stepOf(.{ .group = .{ .keys = &.{}, .totals = &.{}, .purpose = .regroup } });
    const steps = [_]c.Step{ group, group, stepOf(.{ .limit = .{} }) };
    var attempt = attemptOf(&steps, &.{.{ .into = .of(2), .arms = &.{.{ .read = .of(0), .steps = &.{} }} }});
    var v: Check = .{ .attempt = &attempt, .programs = &p };
    try t.expectError(error.NotSealed, v.run());
    attempt.borrowed_group = .of(1);
    try t.expectError(error.WrongProduct, v.run());
    attempt.borrowed_group = .of(0);
    try v.run();
    attempt.phases = &.{.{ .into = .of(2), .arms = &.{.{ .read = .of(1), .steps = &.{} }} }};
    try t.expectError(error.NotSealed, v.run());
    attempt.phases = &.{.{ .into = .of(0), .arms = &.{} }};
    try t.expectError(error.WrongProduct, v.run());
}
