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
const huge_pages = @import("../huge_pages.zig");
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
const spawn = @import("../spawn.zig");
const worker = @import("../scan/worker.zig");
const AggOutput = @import("../scan/output.zig").AggOutput;
const AggValue = output_values.AggValue;
const FailureProbe = @import("../scan/worker_contracts.zig").FailureProbe;
const GroupPlan = plan_mod.GroupPlan;
const MergedSlot = @import("../scan/count_cut.zig").MergedSlot;
const MultiAggArgs = scan_types.MultiAggArgs;
const MultiAggResult = @import("../scan/result.zig").MultiAggResult;
const Tiles = @import("tiles.zig").Tiles;
const Values = @import("values.zig").Values;
const Worker = @import("../scan/worker_contracts.zig").Worker;

pub const Outcome = union(enum) {
    answered: MultiAggResult,
    /// Nothing but footers was read, and the keys' dictionaries where that did not settle it.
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

/// A plan and all it was made from.
const Planned = struct {
    bound: Bound,
    plan: GroupPlan,
    /// What the attempt draws its memory from: the query's ledger, or its own where the query has none.
    ledger: *memory.SharedBudget,
    /// Draws from the ledger what it allocates: the domain, and what the attempt holds that no bound counts.
    charged: *memory.Charged,
    domain: agg_dense.Domain,
    /// The bound query's `work`. There is an item for each row group, of which a file may have very many.
    lists: std.heap.ArenaAllocator,

    fn deinit(p: *Planned) void {
        p.domain.deinit(p.charged.allocator());
        p.lists.deinit();
    }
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

    const ledger = args.ledger orelse own: {
        const l = try arena.create(memory.SharedBudget);
        l.* = .{ .limit = args.max_memory };
        break :own l;
    };
    const charged = try arena.create(memory.Charged);
    charged.* = .{ .child = gpa, .budget = ledger };
    const drawn = charged.allocator();
    // The scan that answers a query declined here makes lists as long, so these are gone by then.
    var lists: std.heap.ArenaAllocator = .init(drawn);
    var kept = false;
    defer if (!kept) lists.deinit();
    const phase = execute.buildWorkPhase(false, lists.allocator(), args.*, metas, scan, q.calls, keys) catch |err|
        return if (charged.refusal(err) == error.ExceededMemoryBudget) .{ .declined = .memory } else err;
    var scratch: std.heap.ArenaAllocator = .init(drawn);
    defer scratch.deinit();
    const file: ndv.File = .{ .bytes = args.inputs[0].bytes, .local = true };
    var domain: ?agg_dense.Domain = null;
    // A lone key's footers can tell that its dictionaries hold too many values; then none is read.
    const only: ndv.UnionOpts = .{ .fold_only = true };
    const n = phase.workers;
    const room = ledger.available();
    const tmp = scratch.allocator();
    _ = ndv.collectRetaining(drawn, tmp, &.{file}, metas, keys, n, room, true, true, &domain, only) catch |err|
        return if (charged.refusal(err) == error.ExceededMemoryBudget) .{ .declined = .memory } else err;
    if (domain == null) return .{ .declined = .too_many_keys };
    switch (plan_mod.finish(candidate, &domain.?, n, ledger.available())) {
        .declined => |why| {
            domain.?.deinit(drawn);
            return .{ .declined = why };
        },
        .ok => |plan| {
            kept = true;
            return .{ .ready = .{
                .bound = .{ .args = args, .metas = metas, .q = q, .scan = scan, .work = phase.items.items },
                .plan = plan,
                .ledger = ledger,
                .charged = charged,
                .domain = domain.?,
                .lists = lists,
            } };
        },
    }
}

/// The plan alone, for `--explain`; null where there is none.
pub fn explain(gpa: std.mem.Allocator, arena: std.mem.Allocator, args: *const MultiAggArgs) !?GroupPlan {
    switch (try prepare(gpa, arena, args)) {
        .declined => return null,
        .ready => |ready| {
            var p = ready;
            defer p.deinit();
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
    const charged = p.charged;
    var probe: FailureProbe = .{ .limit = args.max_memory, .arena = arena };
    const answered = held: {
        defer p.deinit();
        const state = p.ledger.drawExact(p.plan.state_bytes) orelse return .{ .declined = .memory };
        defer p.ledger.release(state);
        span.end(.plan, profile.args(.{ p.bound.work.len, p.plan.workers, p.bound.metas[0].row_groups.items.len }));
        if (args.diag) |d| d.execution_started = true;
        consumer.setDecodeFailure(null);
        break :held attempt(gpa, arena, &p, &probe);
    };
    return .{
        .answered = answered catch |err| switch (charged.refusal(err)) {
            // What the plan relied on did not hold, or decoding found no memory beside it: another way may do.
            error.NotProven, error.ExceededMemoryBudget => |e| return .{ .not_proven = e },
            // The file's fault or the query's, which every way would meet.
            else => |e| return execute.canonicalFailure(args, p.bound.metas, &probe, e),
        },
    };
}

/// What it holds beside the answer is gone when it returns.
fn attempt(gpa: std.mem.Allocator, arena: std.mem.Allocator, p: *const Planned, probe: *FailureProbe) !MultiAggResult {
    const b = &p.bound;
    const plan = &p.plan;
    const args = b.args;
    const n = plan.workers;
    var own_state: std.heap.ArenaAllocator = .init(p.charged.allocator());
    defer own_state.deinit();
    const own = own_state.allocator();
    // Each work item is a row group, and a row's number counts those left out too.
    const starts = try own.alloc(u32, b.work.len);
    var row: u32 = 0;
    for (starts, b.work) |*s, item| {
        s.* = row;
        row += @intCast(b.metas[item.file].row_groups.items[item.rg].num_rows);
    }
    // Only for tables with a huge page in them is it worth a look at how many the host has free.
    const table_bytes = plan.ids * plan.phase.storage.bytes;
    const huge = table_bytes >= huge_pages.huge_page_size and huge_pages.worthAdvising(n * table_bytes);
    const values = try own.alloc(Values, if (plan.phase.filtered) p.domain.axes.len else 0);
    for (values) |*v| v.* = .{};
    defer for (values) |*v| v.deinit(gpa);
    const sides = try own.alloc(Tiles, n);
    for (sides) |*s| s.* = .{
        .domain = &p.domain,
        .starts = starts,
        .leaves = plan.phase.inputs,
        .gpa = gpa,
        .storage = &plan.phase.storage,
        .huge = huge,
        .values = values,
    };
    defer {
        huge_pages.giveBack(Tiles, sides);
        for (sides) |*s| s.deinit();
    }

    // The scan's workers want a table to fall back on; this plan has nothing to fall back to, and leaves it empty.
    const spare = try own.alloc(expr_agg.GroupTable, n);
    for (spare) |*t| t.* = .init(gpa, 0);
    defer for (spare) |*t| t.deinit();
    var decode_budget: ?consumer.DecodeBudget = if (args.decode_limit) |l| .{ .limit = l, .workers = n } else null;
    var cursor: std.atomic.Value(usize) = .init(0);
    var ahead = try read_ahead.ReadAhead.forScan(own, args.read_ahead, args.inputs, b.work, b.metas, &b.scan, n, args.ledger);
    // A process about to exit leaves the decoded rows' memory to it, unless its ledger is to have them back.
    const leave = args.leave_regions and args.ledger == null;
    const workers = try own.alloc(Worker, n);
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
        .failure_probe = probe,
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
    if (worker.firstWorkerFailure(workers, probe)) |failure| {
        consumer.setDecodeFailure(failure.site);
        return failure.err;
    }

    const merge = profile.Span.begin(prof);
    const whole, const slots = try merged(gpa, own, sides, plan.ids);
    defer gpa.free(slots);
    try sortSlotsByFirst(gpa, slots, n);
    merge.end(.merge, profile.args(.{}));

    const finalize = profile.Span.begin(prof);
    defer finalize.end(.finalize, profile.args(.{}));
    var r = try answer(gpa, arena, b, plan, &p.domain, whole, slots);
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

/// The workers' tables added up in one of them, and the list of its groups. Null if no worker kept a row group.
fn merged(
    gpa: std.mem.Allocator,
    own: std.mem.Allocator,
    sides: []Tiles,
    ids: usize,
) !struct { ?*const coded.Table, []MergedSlot } {
    const tables = try own.alloc(*coded.Table, sides.len);
    var n: usize = 0;
    for (sides) |*s| if (s.table) |*t| {
        try t.finish();
        tables[n] = t;
        n += 1;
    };
    if (n == 0) return .{ null, &.{} };
    // Below this many records to a thread, starting one costs more than it saves.
    const stretches = try own.alloc(Stretch, std.math.clamp(ids * n >> 16, 1, sides.len));
    for (stretches, 0..) |*s, i| s.* = .{
        .tables = tables[0..n],
        .lo = ids * i / stretches.len,
        .hi = ids * (i + 1) / stretches.len,
    };
    const config: std.Thread.SpawnConfig = .{ .stack_size = 1 << 20 };
    spawn.eachTask(Stretch, stretches, config, Stretch.add);
    var groups: usize = 0;
    for (stretches) |s| groups += s.groups orelse return error.NotProven;
    const slots = try gpa.alloc(MergedSlot, groups);
    var at: usize = 0;
    for (stretches) |*s| {
        s.slots = slots[at..][0..s.groups.?];
        at += s.slots.len;
    }
    spawn.eachTask(Stretch, stretches, config, Stretch.list);
    return .{ tables[0], slots };
}

/// Neighbouring keys' numbers, for one thread to add up in every table. A number has the same place in each, so no
/// other thread touches what this one does, and the keys need no partitions of their own for it.
const Stretch = struct {
    tables: []const *coded.Table,
    lo: usize,
    hi: usize,
    /// Null if a total left its type.
    groups: ?usize = null,
    slots: []MergedSlot = &.{},

    /// So few at a time that the first table's are still near when the last one's are added.
    const near = 1 << 10;

    fn add(s: *Stretch) void {
        var groups: usize = 0;
        var lo = s.lo;
        while (lo < s.hi) {
            const hi = @min(s.hi, lo + near);
            for (s.tables[1..]) |t| s.tables[0].merge(t, lo, hi) catch return;
            for (lo..hi) |id| groups += @intFromBool(s.tables[0].group(id) != null);
            lo = hi;
        }
        s.groups = groups;
    }
    fn list(s: *Stretch) void {
        var at: usize = 0;
        for (s.lo..s.hi) |id| if (s.tables[0].group(id)) |g| {
            s.slots[at] = .{ .key = &.{}, .first = g.first(), .idx = id };
            at += 1;
        };
    }
};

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
