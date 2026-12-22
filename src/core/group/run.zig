//! Runs a `GroupPlan` over a scan: the workers of `scan/worker.zig` read, decode and filter as for any aggregate, and
//! hand each batch to a `Tiles`; the tables then merge by number, and the answer is built as every other one is.
const std = @import("std");
const nowMonoNs = @import("../../clock.zig").monoNs;
const profile = @import("../../profile.zig");
const agg_dense = @import("../expr/agg_dense.zig");
const agg_plan = @import("../agg_plan.zig");
const binding = @import("../scan/binding.zig");
const coded = @import("coded.zig");
const consumer = @import("../consumer.zig");
const execute = @import("../scan/execute.zig");
const expr_agg = @import("../expr/agg.zig");
const key_decode = @import("../scan/key_decode.zig");
const key_pack = @import("../expr/key_pack.zig");
const memory = @import("../memory.zig");
const ndv = @import("../ndv.zig");
const output_values = @import("../scan/output_values.zig");
const plan_mod = @import("plan.zig");
const read_ahead = @import("../scan/read_ahead.zig");
const rows = @import("../scan/rows.zig");
const scan_types = @import("../scan/types.zig");
const schema = @import("../schema.zig");
const sortSlotsByFirst = @import("../scan/slot_sort.zig").sortSlotsByFirst;
const worker = @import("../scan/worker.zig");
const AggOutput = @import("../scan/output.zig").AggOutput;
const AggValue = output_values.AggValue;
const GroupPlan = plan_mod.GroupPlan;
const MergedSlot = @import("../scan/count_cut.zig").MergedSlot;
const MultiAggArgs = scan_types.MultiAggArgs;
const MultiAggResult = @import("../scan/result.zig").MultiAggResult;
const Tiles = @import("tiles.zig").Tiles;
const Worker = @import("../scan/worker_contracts.zig").Worker;

pub const Outcome = union(enum) {
    answered: MultiAggResult,
    /// Nothing but footers was read, unless too many keys were found: then the keys' dictionaries were too.
    declined: plan_mod.Decline,
    /// The attempt read rows and gave up, for this reason. What comes next is `GroupPlan.on_not_proven`.
    not_proven: anyerror,
};

/// A query as every step after its binding has it.
const Bound = struct {
    args: *const MultiAggArgs,
    metas: []const schema.FileMetaData,
    q: execute.BoundQueryPhase,
    scan: agg_plan.Plan,
    work: []const scan_types.WorkItem,
};

/// A plan and all it was made from. The domain is `gpa`'s.
const Planned = struct {
    bound: Bound,
    plan: GroupPlan,
    domain: agg_dense.Domain,
};

/// The plan for a query, or why there is none. `args.metas` is set: whoever opened the inputs parsed them.
fn prepare(gpa: std.mem.Allocator, arena: std.mem.Allocator, args: *const MultiAggArgs) !union(enum) {
    ready: Planned,
    declined: plan_mod.Decline,
} {
    const metas = args.metas orelse return .{ .declined = .source };
    if (metas.len == 0 or args.start_reads != null) return .{ .declined = .source };
    const q = try execute.bindAggregateQuery(arena, args.*, &metas[0]);
    const candidate = switch (try plan_mod.candidate(arena, .{
        .args = args,
        .metas = metas,
        .calls = q.calls,
        .keys = q.keys,
        .outputs = q.outputs,
        .filtered = q.filter != null,
    })) {
        .declined => |why| return .{ .declined = why },
        .ok => |c| c,
    };
    const keys = q.keys.?;
    const scan: agg_plan.Plan = try .init(arena, .{
        .filter = q.filter,
        .calls = q.calls,
        .group_keys = keys,
    }, metas, .fromFlags(args.scan_all, args.trust_stats));
    const phase = try execute.buildWorkPhase(false, arena, args.*, metas, scan, q.calls, keys);

    const room = if (args.ledger) |l| l.available() else args.max_memory;
    const file: ndv.File = .{ .bytes = args.inputs[0].bytes, .local = true };
    var domain: ?agg_dense.Domain = null;
    errdefer if (domain) |*d| d.deinit(gpa);
    // A lone key's footers can tell that its dictionaries hold too many values; then none is read.
    const only: ndv.UnionOpts = .{ .fold_only = true };
    _ = try ndv.collectRetaining(gpa, arena, &.{file}, metas, keys, phase.workers, room, true, true, &domain, only);
    if (domain == null) return .{ .declined = .too_many_keys };
    switch (plan_mod.finish(candidate, &domain.?, phase.workers, room)) {
        .declined => |why| {
            domain.?.deinit(gpa);
            return .{ .declined = why };
        },
        .ok => |plan| return .{ .ready = .{
            .bound = .{ .args = args, .metas = metas, .q = q, .scan = scan, .work = phase.items.items },
            .plan = plan,
            .domain = domain.?,
        } },
    }
}

/// The plan alone, for `--explain`; null where there is none.
pub fn explain(gpa: std.mem.Allocator, arena: std.mem.Allocator, args: *const MultiAggArgs) !?GroupPlan {
    switch (try prepare(gpa, arena, args)) {
        .declined => return null,
        .ready => |ready| {
            var p = ready;
            p.domain.deinit(gpa);
            return p.plan;
        },
    }
}

/// Answers a GROUP BY by plan, or says why it did not.
pub fn run(gpa: std.mem.Allocator, arena: std.mem.Allocator, args: *const MultiAggArgs) !Outcome {
    const span = profile.Span.begin(profile.threadOf(args.profiler, .main));
    var p = switch (try prepare(gpa, arena, args)) {
        .declined => |why| return .{ .declined = why },
        .ready => |ready| ready,
    };
    defer p.domain.deinit(gpa);
    const held = p.domain.bytes + p.plan.state_bytes;
    if (args.ledger) |l| if (l.drawExact(held) == null) return .{ .declined = .memory };
    defer if (args.ledger) |l| l.release(held);
    span.end(.plan, profile.args(.{ p.bound.work.len, p.plan.workers, p.bound.metas[0].row_groups.items.len }));

    if (args.diag) |d| d.execution_started = true;
    return .{ .answered = attempt(gpa, arena, &p.bound, &p.plan, &p.domain) catch |err| {
        if (err == error.NotProven or err == error.ExceededMemoryBudget or consumer.isDecodeError(err))
            return .{ .not_proven = err };
        return err;
    } };
}

fn attempt(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    b: *const Bound,
    plan: *const GroupPlan,
    domain: *const agg_dense.Domain,
) !MultiAggResult {
    const args = b.args;
    const n = plan.workers;
    // Each work item is a row group, and a row's number counts those left out too.
    const starts = try arena.alloc(u32, b.work.len);
    var row: u32 = 0;
    for (starts, b.work) |*s, item| {
        s.* = row;
        row += @intCast(b.metas[item.file].row_groups.items[item.rg].num_rows);
    }
    const sides = try arena.alloc(Tiles, n);
    for (sides) |*s| s.* = .{
        .domain = domain,
        .starts = starts,
        .leaves = plan.phase.inputs,
        .gpa = gpa,
        .storage = &plan.phase.storage,
    };
    defer for (sides) |*s| s.deinit();

    // The scan's workers want a table to fall back on; this plan has nothing to fall back to, and leaves it empty.
    const spare = try arena.alloc(expr_agg.GroupTable, n);
    for (spare) |*t| t.* = .init(gpa, 0);
    defer for (spare) |*t| t.deinit();
    var decode_budget: ?consumer.DecodeBudget = if (args.decode_limit) |l| .{ .limit = l, .workers = n } else null;
    var cursor: std.atomic.Value(usize) = .init(0);
    var ahead = try read_ahead.ReadAhead.forScan(arena, args.read_ahead, args.inputs, b.work, b.metas, &b.scan, n, args.ledger);
    // A process about to exit leaves the decoded rows' memory to it, unless its ledger is to have them back.
    const leave = args.leave_regions and args.ledger == null;
    const workers = try arena.alloc(Worker, n);
    for (workers, sides, 0..) |*w, *side, i| w.* = .{
        .gpa = gpa,
        .inputs = args.inputs,
        .metas = b.metas,
        .work = b.work,
        .cursor = &cursor,
        .read_ahead = if (ahead) |*ra| ra else null,
        .agg_calls = b.q.calls,
        .plan = &b.scan,
        .decode_options = .{
            .fast_levels = args.fast_levels,
            .level_runs = args.level_runs,
            .encoded = args.encoded,
            .expand_limit = args.max_memory,
        },
        .auto_decode_batches = args.auto_decode_batches,
        .compaction = args.compaction,
        .scan_workers = n,
        .retire_after_run = !leave,
        .error_outputs = b.q.error_outputs,
        .error_group_keys = b.q.error_keys,
        .profiler = args.profiler,
        .index = i,
        .group_by_keys = b.q.keys,
        .group_tables = spare,
        .dense = .{ .tiles = side },
        .decode_budget = if (decode_budget) |*d| d else null,
        .ledger = args.ledger,
    };
    const prof = profile.threadOf(args.profiler, .main);
    const t0 = nowMonoNs();
    worker.runWorkers(workers);
    const t1 = nowMonoNs();
    profile.record(prof, .scan, t0, t1, profile.args(.{n}));
    // Some may never have run, and an attempt that failed is followed by another scan.
    errdefer worker.releaseRegions(workers);
    if (!leave) worker.releaseRegionsParallel(workers);
    if (worker.firstWorkerFailure(workers, null)) |failure| return failure.err;

    const merge = profile.Span.begin(prof);
    var whole: ?*coded.Table = null;
    for (sides) |*s| if (s.table) |*t| {
        if (whole) |w| try w.merge(t) else whole = t;
    };
    if (whole) |w| try w.finish();
    var groups: usize = 0;
    if (whole) |w| for (0..plan.ids) |id| {
        groups += @intFromBool(w.group(id) != null);
    };
    const slots = try arena.alloc(MergedSlot, groups);
    if (whole) |w| {
        var at: usize = 0;
        for (0..plan.ids) |id| if (w.group(id)) |g| {
            slots[at] = .{ .key = &.{}, .first = g.first(), .idx = id };
            at += 1;
        };
    }
    try sortSlotsByFirst(arena, slots, n);
    merge.end(.merge, profile.args(.{}));

    const finalize = profile.Span.begin(prof);
    defer finalize.end(.finalize, profile.args(.{}));
    var r = try answer(gpa, arena, b, plan, domain, whole, slots);
    r.timings.decode_wall_ns = @intCast(t1 - t0);
    for (workers) |*w| {
        r.rows_in += w.rows_in;
        r.rows_scanned += w.rows_scanned;
        r.rows_matched += w.rows_matched;
        r.row_groups_in += w.rgs_in;
        r.row_groups_pruned += w.rgs_pruned;
        r.row_groups_full_match += w.rgs_full_match;
        r.timings.core.decode_ns += w.timings.decode_ns;
        r.timings.core.eval_ns += w.timings.eval_ns;
        r.timings.core.encode_ns += w.timings.encode_ns;
        r.timings.core.paths.merge(w.timings.paths);
    }
    return r;
}

/// What the answer's rows read of a group.
const View = struct {
    table: ?*const coded.Table,
    sums: []const ?u8,

    fn key(_: *const anyopaque, id: usize) u128 {
        return id;
    }
    fn integer(ctx: *const anyopaque, id: usize, call: usize) anyerror!?i128 {
        const v: *const View = @ptrCast(@alignCast(ctx));
        const g = v.table.?.group(id).?;
        return if (v.sums[call]) |s| g.sum(s) else g.rows();
    }
    fn value(ctx: *const anyopaque, _: std.mem.Allocator, id: usize, call: usize) anyerror!AggValue {
        return if (try integer(ctx, id, call)) |x| .{ .i = x } else .null_val;
    }
};

fn answer(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    b: *const Bound,
    plan: *const GroupPlan,
    domain: *const agg_dense.Domain,
    table: ?*const coded.Table,
    slots: []const MergedSlot,
) !MultiAggResult {
    const args = b.args;
    const keys = b.q.keys.?;
    const outputs = b.q.outputs.?;
    const types = try binding.groupColTypes(arena, outputs, keys, b.q.calls, b.q.sources, &b.metas[0]);
    const key_types = try arena.alloc(key_decode.KeyType, keys.len);
    for (keys, key_types) |k, *t| t.* = key_decode.keyTypeFromExpr(k);
    var identity = (try key_pack.Plan.init(gpa, keys, domain)) orelse return error.NotProven;
    defer identity.deinit(gpa);
    const view: View = .{ .table = table, .sums = plan.phase.sums };
    const source: rows.RowSource = .{
        .slots = slots,
        .outputs = outputs,
        .result_width = args.result_width,
        .calls = b.q.calls,
        .key_types = key_types,
        .key_exprs = keys,
        .accs = &.{},
        .folded = false,
        .fixed_keys = false,
        .identity = &identity,
        .owner = .{ .ctx = &view, .key = View.key, .integer = View.integer, .value = View.value },
    };
    const bytes = rows.answerBytesParallel(slots, types, key_types, args.typed_answer, plan.workers);
    if (args.ledger) |l| if (l.drawExact(bytes) == null) return error.ExceededMemoryBudget;
    errdefer if (args.ledger) |l| l.release(bytes);

    var out: AggOutput = .{};
    errdefer out.deinit(gpa);
    const names = try gpa.alloc([]const u8, outputs.len);
    @memset(names, "");
    out.group_cols = names;
    for (outputs, names) |o, *name| name.* = try gpa.dupe(u8, o.name);
    if (args.typed_answer) {
        out.typed = .{ .rows = 0, .columns = &.{} };
        try rows.buildGroupColumns(gpa, &out.typed.?, source, types, plan.workers);
    } else {
        const lines = try gpa.alloc([]const AggValue, slots.len);
        @memset(lines, &.{});
        out.group_rows = lines;
        try rows.buildGroupRows(gpa, &out.slab, source, lines, plan.workers, null);
    }
    const in = args.inputs[0];
    const accumulators = try arena.alloc(expr_agg.Accumulator, b.q.calls.len);
    for (accumulators, b.q.calls) |*acc, call| acc.* = .init(call);
    return .{
        .files_in = args.inputs.len,
        .rows_in = 0,
        .rows_scanned = 0,
        .rows_matched = 0,
        .bytes_in = if (in.logical_size != 0) in.logical_size else in.bytes.len,
        .row_groups_in = 0,
        .row_groups_pruned = 0,
        .cols_stat_pruned = b.scan.cols_stat_pruned,
        .timings = .{},
        .output = out,
        .visible_cols = if (args.bound_aggregate.layout) |l| l.visible_count else null,
        .state = .{
            .accumulators = accumulators,
            .agg_calls = b.q.calls,
            .group_col_types = types,
            .agg_sources = b.q.sources,
        },
    };
}
