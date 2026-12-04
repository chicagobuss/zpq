//! The forced generalized-record pass and K2 typed partition fold. With `MultiAggArgs.keyed_records` a grouped
//! query's rows are scattered by the real scan workers into the byte storage of the packed owner framework
//! (`owner_packed.Keyed`: funded, block-tagged chains from `owner_keyed`), folded in parallel per partition into typed
//! state rows with per-partition key arenas and block-ordered DOUBLE partials (`owner_keyed_fold`), and materialized
//! into `MultiAggResult`. Refusal or unsupported shape rolls back completely and returns null so the established
//! executor answers.
//!
//! Everything the pass holds draws from one ledger, the scan's own or a private one of the query's size, and that same
//! ledger is the one its workers decode against: the admission metadata and the runner's arrays come from an arena over
//! a charged allocator, so a draw that fails stops the pass before the allocation it would have made.
const std = @import("std");
const builtin = @import("builtin");
const nowMonoNs = @import("../../clock.zig").monoNs;
const profile = @import("../../profile.zig");
const schema = @import("../schema.zig");
const consumer = @import("../consumer.zig");
const membership = @import("../filter/membership.zig");
const agg_plan = @import("../agg_plan.zig");
const expr_ast = @import("../expr/ast.zig");
const expr_agg = @import("../expr/agg.zig");
const core_memory = @import("../memory.zig");
const eval = @import("../filter/eval.zig");
const hw = @import("../hw.zig");
const keyed = @import("../owner_keyed.zig");
const fold = @import("../owner_keyed_fold.zig");
const Owner = @import("../owner_packed.zig").Keyed;
const SelectedBatch = @import("../selected_batch.zig").SelectedBatch;
const types = @import("types.zig");
const MultiAggArgs = types.MultiAggArgs;
const direct_hash_fold = @import("direct_hash_fold.zig");
const WorkItem = types.WorkItem;
const BoundOutputColumn = types.BoundOutputColumn;
const GroupColType = types.GroupColType;
const plan_impl = @import("plan.zig");
const record_workers = @import("record_workers.zig");
const scan_binding = @import("binding.zig");
const leafSchemaElem = scan_binding.leafSchemaElem;
const scanColumns = scan_binding.scanColumns;
const scan_count_cut = @import("count_cut.zig");
const MergedSlot = scan_count_cut.MergedSlot;
const key_decode = @import("key_decode.zig");
const KeyType = key_decode.KeyType;
const keyTypeFromExpr = key_decode.keyTypeFromExpr;
const owner_support = @import("owner_support.zig");
const outputNamesBytes = owner_support.outputNamesBytes;
const freeOwnedAccumulatorStrings = @import("owned_merge.zig").freeOwnedAccumulatorStrings;
const sortSlotsByFirst = @import("slot_sort.zig").sortSlotsByFirst;
const scan_rows = @import("rows.zig");
const RowSource = scan_rows.RowSource;
const answerBytesParallel = scan_rows.answerBytesParallel;
const buildGroupRows = scan_rows.buildGroupRows;
const buildGroupColumns = scan_rows.buildGroupColumns;
const scan_output = @import("output.zig");
const AggOutput = scan_output.AggOutput;
const AggValue = @import("output_values.zig").AggValue;
const scan_result = @import("result.zig");
const Timings = scan_result.Timings;
const MultiAggResult = scan_result.MultiAggResult;
const Probe = keyed.Probe;

const max_workers = 64;

const position_counts = @import("position_counts.zig");
const position_limit = position_counts.limit;

const SlotSpec = struct {
    col: expr_ast.ColRef,
    kind: keyed.Slot,
    /// False when every call on the column is a COUNT: only its NULL bit is read, and a levels-only column is fine.
    needs_value: bool,
};

/// What the query's keys and calls make of a record.
pub const Layout = struct {
    keys: []const expr_ast.ColRef,
    slots: []const SlotSpec,
    slot_map: []const u8,
    shape: keyed.Shape,
    /// Rows across the work list, as admission counted them (`position_counts.Tally`).
    rows: usize,
};

fn decline(reason: *Probe.Reason, why: Probe.Reason) ?Layout {
    reason.* = why;
    return null;
}

/// Bare columns only: a computed key or argument is the expression evaluator's, and string/moment aggregates have no
/// slot yet. Null, with the reason, leaves the query to the established executor untouched.
pub fn admit(
    arena: std.mem.Allocator,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    keys_opt: ?[]const expr_ast.Expr,
    reason: *Probe.Reason,
) !?Layout {
    // A reader-backed or streamed input is read once; this pass would spend it before the answer.
    if (work.len == 0 or args.start_reads != null or args.result_order.repeat != null) return decline(reason, .inputs);
    for (args.inputs) |in| if (in.gate != null or !in.rescannable()) return decline(reason, .inputs);
    // A split row group, or an item with a position of its own, has a base this pass would have to rebase.
    for (work) |item| if (item.subgroup != null or item.position != null) return decline(reason, .subgroups);
    // Before anything is written or any count is used: every row's position must be representable, with no two rows
    // sharing one, and every count must fit the type the owner counts rows in. A 32-bit host declines a row group of
    // exactly 2^32 rows that a 64-bit host admits.
    var tally: position_counts.Tally = .{};
    for (work) |item| {
        if (!tally.add(metas[item.file].row_groups.items[item.rg].num_rows)) return decline(reason, .positions);
    }
    const keys = keys_opt orelse return decline(reason, .keys);
    if (keys.len == 0) return decline(reason, .keys);
    const refs = try arena.alloc(expr_ast.ColRef, keys.len);
    for (keys, refs) |key, *ref| {
        if (key != .col_ref or key.col_ref.expr_type == .dec) return decline(reason, .keys);
        ref.* = key.col_ref;
    }
    const slot_map = try arena.alloc(u8, calls.len);
    var slots: std.ArrayList(SlotSpec) = .empty;
    for (calls, slot_map) |call, *mapped| {
        if (call.where != null or call.state or call.func.extended() or call.func == .count_distinct)
            return decline(reason, .calls);
        if (call.offset != 0 and (call.func != .sum or call.result != .i64)) return decline(reason, .calls);
        const arg = call.arg orelse {
            if (call.func != .count) return decline(reason, .calls);
            mapped.* = 0xff;
            continue;
        };
        if (arg != .col_ref) return decline(reason, .calls);
        const col = arg.col_ref;
        const counting = call.func == .count;
        const kind: keyed.Slot = if (!counting and col.expr_type == .dec) switch (col.physical_type) {
            .INT32, .INT64, .FIXED_LEN_BYTE_ARRAY, .BYTE_ARRAY => .i128,
            else => return decline(reason, .calls),
        } else switch (col.physical_type) {
            .INT32, .INT64 => .i64,
            .FLOAT, .DOUBLE => .f64,
            else => if (counting) .i64 else return decline(reason, .calls),
        };
        var found: ?usize = null;
        for (slots.items, 0..) |*slot, si| {
            if (slot.col.col_idx == col.col_idx and slot.col.unsigned_32 == col.unsigned_32 and
                slot.kind == kind and slot.col.expr_type == col.expr_type)
            {
                found = si;
                break;
            }
        }
        if (found) |si| {
            slots.items[si].needs_value = slots.items[si].needs_value or !counting;
            mapped.* = @intCast(si);
            continue;
        }
        if (slots.items.len >= keyed.Shape.max_slots) return decline(reason, .slots);
        mapped.* = @intCast(slots.items.len);
        try slots.append(arena, .{ .col = col, .kind = kind, .needs_value = !counting });
    }
    const kinds = try arena.alloc(keyed.Slot, slots.items.len);
    for (slots.items, kinds) |slot, *kind| kind.* = slot.kind;
    return .{
        .keys = refs,
        .slots = slots.items,
        .slot_map = slot_map,
        .shape = .{ .key_stride = expr_agg.fixedGroupStride(keys) orelse 0, .slots = kinds },
        .rows = tally.rows,
    };
}

const Source = struct { pos_base: u64, block: u32 };

/// One worker's seam into its writer. The scan hands it borrowed decoded batches; everything it keeps is copied into
/// the writer's chains before the callback returns.
const Sink = struct {
    local: *Owner.Local,
    layout: *const Layout,
    sources: []const Source,
    key_cols: []eval.Batch.Column = &.{},
    slot_cols: []eval.Batch.Column = &.{},
    bits: []u128 = &.{},
    list: std.ArrayList(u8) = .empty,
    source: Source = .{ .pos_base = 0, .block = 0 },

    fn funded(s: *const Sink) std.mem.Allocator {
        return s.local.writer.funded.allocator();
    }

    fn init(s: *Sink, local: *Owner.Local, layout: *const Layout, sources: []const Source) keyed.Error!void {
        s.* = .{ .local = local, .layout = layout, .sources = sources };
        errdefer s.deinit();
        const a = s.funded();
        const funding = &local.writer.funded;
        s.key_cols = a.alloc(eval.Batch.Column, layout.keys.len) catch |e| return funding.refusal(e);
        s.slot_cols = a.alloc(eval.Batch.Column, layout.slots.len) catch |e| return funding.refusal(e);
        s.bits = a.alloc(u128, layout.slots.len) catch |e| return funding.refusal(e);
    }

    fn deinit(s: *Sink) void {
        const a = s.funded();
        a.free(s.key_cols);
        a.free(s.slot_cols);
        a.free(s.bits);
        s.list.deinit(a);
    }

    fn startErased(ctx: *anyopaque, _: u64, item: usize) void {
        const s: *Sink = @ptrCast(@alignCast(ctx));
        std.debug.assert(item < s.sources.len);
        s.source = s.sources[item];
        s.local.setBlock(s.source.block);
    }

    fn batchErased(ctx: *anyopaque, source: SelectedBatch, lookup: []const ?usize) anyerror!void {
        const s: *Sink = @ptrCast(@alignCast(ctx));
        return s.batch(source, lookup);
    }

    fn batch(s: *Sink, source: SelectedBatch, lookup: []const ?usize) !void {
        try source.validate();
        const view = source.batch;
        for (s.layout.keys, s.key_cols) |ref, *dst| dst.* = try column(view, lookup, ref.col_idx, true);
        for (s.layout.slots, s.slot_cols) |spec, *dst| {
            dst.* = try column(view, lookup, spec.col.col_idx, spec.needs_value);
        }
        var row: usize = 0;
        while (row < view.num_rows) : (row += 1) {
            if (source.selected) |sel| if (!sel.isActive(row)) continue;
            try s.emit(try source.ordinal(row), row);
        }
    }

    fn emit(s: *Sink, ordinal: u64, row: usize) !void {
        const a = s.funded();
        s.list.clearRetainingCapacity();
        const fixed = s.local.state.shape.key_stride != 0;
        for (s.layout.keys, s.key_cols) |ref, col| {
            appendKeyUnsigned(&s.list, a, col, row, fixed, ref.unsigned_32) catch |e|
                return s.local.writer.funded.refusal(e);
        }
        var nulls: u32 = 0;
        for (s.layout.slots, s.slot_cols, s.bits, 0..) |spec, col, *bits, i| {
            bits.* = 0;
            if (expr_agg.isRowNull(col, row)) {
                nulls |= @as(u32, 1) << @intCast(i);
            } else if (spec.needs_value) bits.* = try slotBits(spec.kind, spec.col.unsigned_32, col, row);
        }
        // The row field is 32 bits and admission proved every item fits it: a row past it is metadata that lied.
        if (ordinal >= position_limit) return error.BadColumn;
        const position = std.math.add(u64, s.source.pos_base, ordinal) catch return error.BadColumn;
        const hash = std.hash.Wyhash.hash(0, s.list.items);
        try s.local.appendRow(hash, position, nulls, s.list.items, s.bits);
    }
};

/// The batch's column for query column `col_idx`, with every buffer a row read can touch checked against the batch.
fn column(view: *const eval.Batch, lookup: []const ?usize, col_idx: usize, need_values: bool) !eval.Batch.Column {
    if (col_idx >= lookup.len) return error.BadColumn;
    const index = lookup[col_idx] orelse return error.BadColumn;
    if (index >= view.cols.len) return error.BadColumn;
    const col = view.cols[index];
    switch (col) {
        inline else => |c| {
            if (c.hist != null or c.max_rep != 0) return error.BadColumn;
            if (c.def_levels) |levels| if (levels.len != view.num_rows) return error.BadColumn;
            if (!need_values) return col;
            if (c.levels_only_rows != 0) return error.BadColumn;
            if (c.codes) |codes| {
                if (codes.len != view.num_rows) return error.BadColumn;
            } else if (c.values.len < view.num_rows) return error.BadColumn;
        },
    }
    return col;
}

inline fn at(c: anytype, row: usize) !std.meta.Child(@TypeOf(c.values)) {
    if (c.codes) |codes| {
        if (codes[row] >= c.dict.len) return error.BadColumn;
        return c.dict[codes[row]];
    }
    return c.values[row];
}

fn slotBits(kind: keyed.Slot, unsigned_32: bool, col: eval.Batch.Column, row: usize) !u128 {
    if (kind == .i128) return decBits(col, row);
    return switch (col) {
        .i32 => |c| blk: {
            const v = try at(c, row);
            const wide: i64 = if (unsigned_32) @as(u32, @bitCast(v)) else v;
            break :blk @as(u64, @bitCast(wide));
        },
        .i64 => |c| @as(u64, @bitCast(try at(c, row))),
        .f32 => |c| @as(u64, @bitCast(@as(f64, try at(c, row)))),
        .f64 => |c| @as(u64, @bitCast(try at(c, row))),
        else => error.BadColumn,
    };
}

fn decBits(col: eval.Batch.Column, row: usize) !u128 {
    return switch (col) {
        .i32 => |c| @bitCast(@as(i128, try at(c, row))),
        .i64 => |c| @bitCast(@as(i128, try at(c, row))),
        .i128 => |c| @bitCast(try at(c, row)),
        .f64 => |c| {
            if (c.codes) |codes| {
                const du = c.dict_unscaled orelse return error.DecimalUnavailable;
                const code = codes[row];
                return switch (du) {
                    inline else => |vals| blk: {
                        if (code >= vals.len) return error.BadColumn;
                        break :blk @bitCast(@as(i128, vals[code]));
                    },
                };
            }
            const u = c.unscaled orelse return error.DecimalUnavailable;
            return switch (u) {
                inline else => |vals| blk: {
                    if (row >= vals.len) return error.BadColumn;
                    break :blk @bitCast(@as(i128, vals[row]));
                },
            };
        },
        else => error.BadColumn,
    };
}

fn appendInt(list: *std.ArrayList(u8), a: std.mem.Allocator, v: i64) !void {
    var buf: [8]u8 = undefined;
    std.mem.writeInt(i64, &buf, v, .little);
    try list.appendSlice(a, &buf);
}

fn appendFloat(list: *std.ArrayList(u8), a: std.mem.Allocator, v: f64) !void {
    // One NaN and one zero, as `serializeRowKey` writes them, so equal keys have equal bytes.
    const canon: f64 = if (std.math.isNan(v)) std.math.nan(f64) else if (v == 0.0) 0.0 else v;
    var buf: [8]u8 = undefined;
    std.mem.writeInt(u64, &buf, @bitCast(canon), .little);
    try list.appendSlice(a, &buf);
}

/// One key column's bytes, `serializeRowKey`'s, over flat or dictionary-coded values. `pad` writes a NULL as the zero
/// presence byte and eight zero payload bytes, the fixed width of the numeric image.
pub fn appendKey(list: *std.ArrayList(u8), a: std.mem.Allocator, col: eval.Batch.Column, row: usize, pad: bool) !void {
    return appendKeyUnsigned(list, a, col, row, pad, false);
}

fn appendKeyUnsigned(
    list: *std.ArrayList(u8),
    a: std.mem.Allocator,
    col: eval.Batch.Column,
    row: usize,
    pad: bool,
    unsigned_32: bool,
) !void {
    if (expr_agg.isRowNull(col, row)) {
        try list.append(a, 0);
        if (pad) try list.appendNTimes(a, 0, 8);
        return;
    }
    try list.append(a, 1);
    switch (col) {
        .i32 => |c| {
            const v = try at(c, row);
            try appendInt(list, a, if (unsigned_32) @as(i64, @as(u32, @bitCast(v))) else v);
        },
        .i64 => |c| try appendInt(list, a, try at(c, row)),
        .f32 => |c| try appendFloat(list, a, try at(c, row)),
        .f64 => |c| try appendFloat(list, a, try at(c, row)),
        .boolean => |c| try appendInt(list, a, @intFromBool(try at(c, row))),
        .string => |c| {
            const s = try at(c, row);
            var len: [4]u8 = undefined;
            std.mem.writeInt(u32, &len, std.math.cast(u32, s.len) orelse return error.BadColumn, .little);
            try list.appendSlice(a, &len);
            try list.appendSlice(a, s);
        },
        .i128 => |c| {
            var buf: [16]u8 = undefined;
            std.mem.writeInt(i128, &buf, try at(c, row), .little);
            try list.appendSlice(a, &buf);
        },
    }
}

fn partitionCount(rows: usize, record_bytes: usize) usize {
    const l2 = hw.l2BytesPerWorkerOr(640 << 10);
    const want = std.math.divCeil(usize, rows *| record_bytes, @max(1, l2)) catch 4096;
    return std.math.ceilPowerOfTwo(usize, std.math.clamp(want, 2, 4096)) catch 4096;
}

/// The arguments the pass's scan runs with. It answers nothing and must leave no trace in the chain a refusal walks,
/// the diagnostics or the failure probe the established scan will use; and its workers decode against the ledger the
/// pass itself draws from, the query's or the private one, never against none.
pub fn passArgs(args: MultiAggArgs, ledger: *core_memory.SharedBudget) MultiAggArgs {
    var pass = args;
    pass.taken = null;
    pass.diag = null;
    pass.failure_probe = null;
    pass.keyed_records = false;
    pass.direct_hash_fold = .off;
    pass.keyed_probe = null;
    pass.ledger = ledger;
    return pass;
}

fn note(probe: ?*Probe, outcome: Probe.Outcome, reason: Probe.Reason) void {
    if (probe) |p| {
        p.outcome = outcome;
        p.reason = reason;
    }
}

/// Run the forced scatter + K2 typed fold over `work`. Returns the completed `MultiAggResult`, or null when the query
/// declined or was refused by the ledger (every byte it drew is returned before returning null, so the established
/// executor answers unchanged). Only an invalid record (a bug), query-level overflow (`RowCountTooLarge` /
/// `DecimalOverflow`), or raw OS heap OOM outside the ledger is an error.
pub fn run(
    gpa: std.mem.Allocator,
    caller_arena: std.mem.Allocator,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    agg_sources: []const ?schema.SchemaElement,
    keys_opt: ?[]const expr_ast.Expr,
    outputs_opt: ?[]const BoundOutputColumn,
    requested_workers: usize,
    membership_stats: membership.Stats,
    timings: Timings,
) !?MultiAggResult {
    const probe = args.keyed_probe;
    const forced_parts: usize = if (probe) |p| p.parts else 0;
    const visit = if (comptime builtin.is_test) (if (probe) |p| p.visit else null) else {};
    const tap = if (probe) |p| p.tap else null;
    if (probe) |p| p.* = if (comptime builtin.is_test)
        .{ .parts = forced_parts, .visit = visit, .tap = tap }
    else
        .{ .parts = forced_parts, .tap = tap };
    // One ledger for everything: the query's, or a private one of its size. Workers draw decode memory from it too.
    var private: core_memory.SharedBudget = .{ .limit = args.max_memory };
    const ledger = args.ledger orelse &private;
    const before = ledger.used.load(.monotonic);
    if (tap) |t| t.call(t.ctx, .enter, ledger);
    var charged: core_memory.Charged = .{ .child = gpa, .budget = ledger };
    var answer_charge: usize = 0;
    const result = scatter(
        gpa,
        caller_arena,
        &charged,
        ledger,
        args,
        metas,
        plan,
        work,
        calls,
        agg_sources,
        keys_opt,
        outputs_opt,
        requested_workers,
        membership_stats,
        timings,
        &answer_charge,
    ) catch |e| {
        if (tap) |t| t.call(t.ctx, .exit, ledger);
        std.debug.assert(ledger.used.load(.monotonic) == before);
        return e;
    };
    if (result == null) {
        if (tap) |t| t.call(t.ctx, .exit, ledger);
        std.debug.assert(ledger.used.load(.monotonic) == before);
        return null;
    }
    // On a private ledger (not shared with the caller), release answer_charge before leaving `run` so `private.used`
    // returns to zero while the tap sees transient scratch already freed.
    if (args.ledger == null and answer_charge != 0) {
        ledger.release(answer_charge);
        answer_charge = 0;
    }
    if (tap) |t| t.call(t.ctx, .exit, ledger);
    std.debug.assert(ledger.used.load(.monotonic) == before + answer_charge);
    return result;
}

fn scatter(
    gpa: std.mem.Allocator,
    caller_arena: std.mem.Allocator,
    charged: *core_memory.Charged,
    ledger: *core_memory.SharedBudget,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    agg_sources: []const ?schema.SchemaElement,
    keys_opt: ?[]const expr_ast.Expr,
    outputs_opt: ?[]const BoundOutputColumn,
    requested_workers: usize,
    membership_stats: membership.Stats,
    timings: Timings,
    answer_charge_out: *usize,
) !?MultiAggResult {
    const probe = args.keyed_probe;
    // A refused draw, from the arena, writers, fold tables, or answer reservation, ends the pass here.
    const attempt = passOver(
        gpa,
        caller_arena,
        charged,
        ledger,
        args,
        metas,
        plan,
        work,
        calls,
        agg_sources,
        keys_opt,
        outputs_opt,
        requested_workers,
        membership_stats,
        timings,
        answer_charge_out,
    );
    return attempt catch |e| switch (charged.refusal(e)) {
        error.ExceededMemoryBudget => {
            note(probe, .refused, .funding);
            return null;
        },
        else => |other| return other,
    };
}

fn passOver(
    gpa: std.mem.Allocator,
    caller_arena: std.mem.Allocator,
    charged: *core_memory.Charged,
    ledger: *core_memory.SharedBudget,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    agg_sources: []const ?schema.SchemaElement,
    keys_opt: ?[]const expr_ast.Expr,
    outputs_opt: ?[]const BoundOutputColumn,
    requested_workers: usize,
    membership_stats: membership.Stats,
    timings: Timings,
    answer_charge_out: *usize,
) !?MultiAggResult {
    const probe = args.keyed_probe;
    const forced_parts: usize = if (probe) |p| p.parts else 0;
    const visit = if (comptime builtin.is_test) (if (probe) |p| p.visit else null) else {};
    const tap = if (probe) |p| p.tap else null;
    // The admission metadata, the work-list arrays, the runner's workers, read-ahead, and fold slices all come from
    // here: an arena over the charged allocator draws every chunk before allocation.
    var temporary = std.heap.ArenaAllocator.init(charged.allocator());
    defer temporary.deinit();
    const scratch = temporary.allocator();
    var reason: Probe.Reason = .none;
    const layout = (try admit(scratch, args, metas, work, calls, keys_opt, &reason)) orelse {
        note(probe, .declined, reason);
        return null;
    };
    const keys = keys_opt.?;
    const outputs = outputs_opt orelse {
        note(probe, .declined, .keys);
        return null;
    };
    for (outputs) |out| if (out.derived != null) {
        note(probe, .declined, .keys);
        return null;
    };
    // Superseded fixed-width numeric shapes are covered by `direct_hash_fold`; K2 retains only residual shapes.
    if (try direct_hash_fold.coversK2Shape(scratch, args, metas, plan, work, calls, keys_opt, outputs_opt)) {
        note(probe, .declined, .calls);
        return null;
    }

    const state_layout = try fold.StateLayout.init(scratch, layout.shape, calls, layout.slot_map);
    const ordered = !args.unordered and plan_impl.orderSensitive(calls);
    const n_blocks: usize = if (ordered) plan_impl.blockCount(work.len) else 0;
    const workers = std.math.clamp(requested_workers, 1, max_workers);
    var bounds: ?[]usize = null;
    const sources = try scratch.alloc(Source, work.len);
    if (ordered) {
        const b = try scratch.alloc(usize, n_blocks + 1);
        for (b, 0..) |*start, i| start.* = plan_impl.blockStart(i, work.len, n_blocks);
        bounds = b;
        var block: usize = 0;
        for (sources, 0..) |*source, item| {
            while (item >= b[block + 1]) block += 1;
            source.block = @intCast(block);
        }
    } else for (sources) |*source| {
        source.block = 0;
    }
    for (sources, 0..) |*source, idx| source.pos_base = expr_agg.firstPosition(idx, 0);
    const rows = layout.rows;
    const parts = if (forced_parts != 0) forced_parts else partitionCount(rows, layout.shape.encodedLen(24) orelse 64);

    comptime std.debug.assert(Owner.storage == .ordered_bytes);
    var state_opt = try Owner.State.initBytes(gpa, ledger, layout.shape, rows, workers, parts, ordered);
    if (state_opt == null) {
        note(probe, .refused, .funding);
        return null;
    }
    defer if (state_opt) |s| s.deinit();
    const state = state_opt.?;

    const adapters = try scratch.alloc(Sink, workers);
    const sinks = try scratch.alloc(consumer.RecordSink, workers);
    var ready: usize = 0;
    defer for (adapters[0..ready]) |*sink| sink.deinit();
    for (adapters, sinks, state.locals) |*sink, *record_sink, *local| {
        try sink.init(local, &layout, sources);
        ready += 1;
        record_sink.* = .{ .selected = .{ .ctx = sink, .startFn = Sink.startErased, .batchFn = Sink.batchErased } };
    }
    // Positions are item-relative: the starts the packed owners use would cap the input at 2^31 rows.
    const starts = try scratch.alloc(u32, work.len);
    @memset(starts, 0);

    const pass = passArgs(args, ledger);
    const prof = profile.threadOf(args.profiler, .main);
    const t0 = nowMonoNs();
    const scan = record_workers.runRecordWorkersBlocks(
        gpa,
        scratch,
        pass,
        metas,
        plan,
        work,
        calls,
        keys,
        sinks,
        starts,
        outputs,
        timings,
        bounds,
    ) catch |e| switch (e) {
        error.OutOfMemory => return e,
        // The established scan meets the same data and the same budget; it reports whatever it finds.
        else => {
            const is_budget = e == error.ExceededMemoryBudget;
            note(probe, if (is_budget) .refused else .declined, if (is_budget) .funding else .scan);
            return null;
        },
    };
    const t1 = nowMonoNs();

    var written: u64 = 0;
    var writing: usize = 0;
    for (state.writers) |w| {
        written += w.records;
        writing += @intFromBool(w.records != 0);
    }
    if (std.math.cast(u64, scan.rows_matched) != written) return error.BadRecord;

    const pieces = try scratch.alloc(fold.PartitionTable, parts);
    @memset(pieces, .{});
    var pieces_charged: core_memory.Charged = .{ .child = gpa, .budget = ledger };
    const pieces_alloc = pieces_charged.allocator();
    defer for (pieces) |*p| p.deinit(pieces_alloc);

    const folded = try fold.foldPartitions(gpa, scratch, state, ledger, state_layout, pieces, visit);
    if (folded.records != written) return error.BadRecord;
    const t2 = nowMonoNs();

    // Scattered record chains are no longer needed once every partition is folded; release them before output build.
    for (adapters[0..ready]) |*sink| sink.deinit();
    ready = 0;
    state.deinit();
    state_opt = null;

    const total_groups = std.math.cast(usize, folded.groups) orelse return error.ExceededMemoryBudget;
    const slots = try scratch.alloc(MergedSlot, total_groups);
    const accs_len = std.math.mul(usize, total_groups, calls.len) catch return error.ExceededMemoryBudget;
    const accs = try scratch.alloc(expr_agg.Accumulator, accs_len);
    var gi: usize = 0;
    for (pieces) |*p| {
        for (p.entries.items, 0..) |*e, pi| {
            const acc_base = gi * calls.len;
            const row = p.states.items[pi * state_layout.stride ..][0..state_layout.stride];
            for (0..calls.len) |ci| {
                accs[acc_base + ci] = try state_layout.toAccumulator(row, ci);
            }
            slots[gi] = .{
                .key = e.key(&p.arena),
                .first = e.first,
                .idx = acc_base,
            };
            gi += 1;
        }
    }
    std.debug.assert(gi == total_groups);

    var kept_slots = slots;
    if (!args.unordered) try sortSlotsByFirst(scratch, kept_slots, workers);

    const key_types = try scratch.alloc(KeyType, keys.len);
    for (keys, key_types) |key_expr, *kt| kt.* = keyTypeFromExpr(key_expr);
    const col_types_tmp = try scratch.alloc(GroupColType, outputs.len);
    for (outputs, col_types_tmp) |out, *ct| ct.* = switch (out.source) {
        .key => |k_idx| .{
            .nullable = true,
            .lane = switch (key_types[k_idx]) {
                .i64, .u64 => .i64,
                .f64 => .f64,
                .string => .string,
                .dec => .dec,
            },
            .dec = if (key_types[k_idx] == .dec) key_types[k_idx].dec else null,
            .source = leafSchemaElem(&metas[0], keys[k_idx].col_ref.col_idx),
        },
        .agg => |a_idx| GroupColType.ofAgg(calls[a_idx], agg_sources[a_idx]),
    };

    var row_src: RowSource = .{
        .slots = kept_slots,
        .outputs = outputs,
        .result_width = args.result_width,
        .calls = calls,
        .key_types = key_types,
        .key_exprs = keys,
        .accs = accs,
        .folded = true,
        .fixed_keys = layout.shape.key_stride != 0,
    };
    kept_slots = kept_slots[0..scan_rows.pruneHaving(&row_src, kept_slots, args.result_order.having)];
    row_src.slots = kept_slots;

    const order = args.result_order;
    const as_is = order.keys.len == 0 and order.limit == null and order.offset == 0 and order.having == null and
        order.hidden.len == 0;
    const typed = args.typed_answer and as_is;

    var output: AggOutput = .{};
    errdefer output.deinit(gpa);
    var answer_charge: usize = 0;
    errdefer ledger.release(answer_charge);

    const reserved = if (typed) 0 else kept_slots.len *| (args.result_width -| outputs.len) *| @sizeOf(AggValue);
    const bytes = answerBytesParallel(kept_slots, col_types_tmp, key_types, typed, workers) +|
        outputNamesBytes(outputs);
    answer_charge = ledger.drawExact(bytes +| reserved) orelse blk: {
        if (reserved != 0) {
            row_src.result_width = 0;
            if (ledger.drawExact(bytes)) |charge| break :blk charge;
        }
        return error.ExceededMemoryBudget;
    };

    if (typed) {
        output.typed = .{ .rows = 0, .columns = &.{} };
        try buildGroupColumns(gpa, &output.typed.?, row_src, col_types_tmp, workers);
    } else {
        const out_rows = try gpa.alloc([]const AggValue, kept_slots.len);
        @memset(out_rows, &.{});
        output.group_rows = out_rows;
        try buildGroupRows(gpa, &output.slab, row_src, out_rows, workers, null);
    }
    const cols = try gpa.alloc([]const u8, outputs.len);
    @memset(cols, "");
    output.group_cols = cols;
    for (outputs, cols) |out, *col| col.* = try gpa.dupe(u8, out.name);

    const out_col_types = try caller_arena.dupe(GroupColType, col_types_tmp);
    for (work) |item| freeOwnedAccumulatorStrings(gpa, item.accumulators);

    var result_timings = scan.timings;
    result_timings.core.paths.unmark(.owner_groups);
    result_timings.core.paths.mark(.keyed_fold);

    const scatter_args = profile.args(.{ written, folded.segments, parts, n_blocks, workers });
    profile.record(prof, .keyed_scatter, t0, t1, scatter_args);
    profile.record(prof, .keyed_fold, t1, t2, profile.args(.{
        folded.records,
        folded.groups,
        folded.flushes,
        folded.arena_bytes,
        parts,
    }));
    if (probe) |p| p.* = if (comptime builtin.is_test) .{
        .parts = forced_parts,
        .visit = visit,
        .tap = tap,
        .outcome = .folded,
        .workers = workers,
        .blocks = n_blocks,
        .ordered = ordered,
        .records = written,
        .segments = folded.segments,
        .writers = writing,
        .keys = folded.groups,
        .flushes = folded.flushes,
        .arena_bytes = folded.arena_bytes,
        .max_record_bytes = folded.max_record_bytes,
    } else .{
        .parts = forced_parts,
        .tap = tap,
        .outcome = .folded,
        .workers = workers,
        .blocks = n_blocks,
        .ordered = ordered,
        .records = written,
        .segments = folded.segments,
        .writers = writing,
        .keys = folded.groups,
        .flushes = folded.flushes,
        .arena_bytes = folded.arena_bytes,
        .max_record_bytes = folded.max_record_bytes,
    };

    answer_charge_out.* = answer_charge;
    var bytes_in: u64 = 0;
    for (args.inputs) |in| bytes_in += if (in.logical_size != 0) in.logical_size else in.bytes.len;
    return .{
        .files_in = args.inputs.len,
        .rows_in = scan.rows_in,
        .rows_scanned = scan.rows_scanned,
        .rows_matched = scan.rows_matched,
        .bytes_in = bytes_in,
        .row_groups_in = scan.row_groups_in,
        .row_groups_pruned = scan.row_groups_pruned,
        .row_groups_full_match = scan.row_groups_full_match,
        .cols_stat_pruned = plan.cols_stat_pruned,
        .membership = membership_stats,
        .timings = result_timings,
        .output = output,
        .part_agg = true,
        .visible_cols = if (args.result_order.hidden.len > 0) scanColumns(args.select_cols.?) else null,
        .state = .{
            .accumulators = &.{},
            .agg_calls = calls,
            .group_col_types = out_col_types,
            .agg_sources = agg_sources,
        },
    };
}
