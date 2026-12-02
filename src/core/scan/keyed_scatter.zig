//! The forced generalized-record pass. With `MultiAggArgs.keyed_records` a grouped query's rows are scattered by the
//! real scan workers into the byte storage of the packed owner framework (`owner_packed.Keyed`: funded, block-tagged
//! chains from `owner_keyed`), read back by the framework's parallel finish and checked, and the whole attempt is
//! rolled back before anything is published: the established executor then answers, on its own marks. The pass proves
//! the record layer on live inputs (every key's rows in input order at any worker count, whole-block claims, the
//! ledger returning to where it began); it computes no group, and no mark or output depends on it.
//!
//! Everything the pass holds draws from one ledger, the scan's own or a private one of the query's size, and that same
//! ledger is the one its workers decode against: the admission metadata and the runner's arrays come from an arena over
//! a charged allocator, so a draw that fails stops the pass before the allocation it would have made.
const std = @import("std");
const nowMonoNs = @import("../../clock.zig").monoNs;
const profile = @import("../../profile.zig");
const schema = @import("../schema.zig");
const consumer = @import("../consumer.zig");
const agg_plan = @import("../agg_plan.zig");
const expr_ast = @import("../expr/ast.zig");
const expr_agg = @import("../expr/agg.zig");
const core_memory = @import("../memory.zig");
const eval = @import("../filter/eval.zig");
const hw = @import("../hw.zig");
const keyed = @import("../owner_keyed.zig");
const Owner = @import("../owner_packed.zig").Keyed;
const SelectedBatch = @import("../selected_batch.zig").SelectedBatch;
const types = @import("types.zig");
const MultiAggArgs = types.MultiAggArgs;
const WorkItem = types.WorkItem;
const BoundOutputColumn = types.BoundOutputColumn;
const plan_impl = @import("plan.zig");
const record_workers = @import("record_workers.zig");
const Timings = @import("result.zig").Timings;
const Probe = keyed.Probe;

const max_workers = 64;

/// A source position packs the work item in its high 32 bits and the row in its low 32 (`firstPosition`), so it
/// identifies a row only if there are at most 2^32 items and every item has at most 2^32 rows. A count of exactly 2^32
/// is representable (indices 0..2^32 - 1); one more is not.
pub const position_limit: u64 = 1 << 32;

pub fn positionsFit(items: usize, max_rows: u64) bool {
    return items <= position_limit and max_rows <= position_limit;
}

const SlotSpec = struct {
    col: expr_ast.ColRef,
    kind: keyed.Slot,
    /// False when every call on the column is a COUNT: only its NULL bit is read, and a levels-only column is fine.
    needs_value: bool,
};

/// What the query's keys and calls make of a record.
const Layout = struct {
    keys: []const expr_ast.ColRef,
    slots: []const SlotSpec,
    shape: keyed.Shape,
};

fn decline(reason: *Probe.Reason, why: Probe.Reason) ?Layout {
    reason.* = why;
    return null;
}

/// Bare columns only: a computed key or argument is the expression evaluator's, and DECIMAL, string and moment
/// aggregates have no slot yet. Null, with the reason, leaves the query to the established executor untouched.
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
    if (work.len == 0 or args.start_reads != null) return decline(reason, .inputs);
    for (args.inputs) |in| if (in.gate != null or !in.rescannable()) return decline(reason, .inputs);
    // A split row group, or an item with a position of its own, has a base this pass would have to rebase.
    for (work) |item| if (item.subgroup != null or item.position != null) return decline(reason, .subgroups);
    // Before anything is written: every row's position must be representable, with no two rows sharing one.
    var most: u64 = 0;
    for (work) |item| {
        const n = metas[item.file].row_groups.items[item.rg].num_rows;
        if (n < 0) return decline(reason, .positions);
        most = @max(most, @as(u64, @intCast(n)));
    }
    if (!positionsFit(work.len, most)) return decline(reason, .positions);
    const keys = keys_opt orelse return decline(reason, .keys);
    if (keys.len == 0) return decline(reason, .keys);
    const refs = try arena.alloc(expr_ast.ColRef, keys.len);
    for (keys, refs) |key, *ref| {
        if (key != .col_ref or key.col_ref.expr_type == .dec) return decline(reason, .keys);
        ref.* = key.col_ref;
    }
    var slots: std.ArrayList(SlotSpec) = .empty;
    for (calls) |call| {
        if (call.where != null or call.offset != 0 or call.state or call.func.extended() or
            call.func == .count_distinct) return decline(reason, .calls);
        const arg = call.arg orelse {
            if (call.func != .count) return decline(reason, .calls);
            continue;
        };
        if (arg != .col_ref) return decline(reason, .calls);
        const col = arg.col_ref;
        const counting = call.func == .count;
        const kind: keyed.Slot = switch (col.physical_type) {
            .INT32, .INT64 => .i64,
            .FLOAT, .DOUBLE => .f64,
            else => if (counting) .i64 else return decline(reason, .calls),
        };
        if (!counting and (col.unsigned_64 or col.expr_type == .dec)) return decline(reason, .calls);
        var found: ?*SlotSpec = null;
        for (slots.items) |*slot| {
            if (slot.col.col_idx == col.col_idx and slot.col.unsigned_32 == col.unsigned_32) found = slot;
        }
        if (found) |slot| {
            slot.needs_value = slot.needs_value or !counting;
            continue;
        }
        try slots.append(arena, .{ .col = col, .kind = kind, .needs_value = !counting });
    }
    if (slots.items.len > keyed.Shape.max_slots) return decline(reason, .slots);
    const kinds = try arena.alloc(keyed.Slot, slots.items.len);
    for (slots.items, kinds) |slot, *kind| kind.* = slot.kind;
    return .{
        .keys = refs,
        .slots = slots.items,
        .shape = .{ .key_stride = expr_agg.fixedGroupStride(keys) orelse 0, .slots = kinds },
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
        for (s.key_cols) |col| appendKey(&s.list, a, col, row, fixed) catch |e|
            return s.local.writer.funded.refusal(e);
        var nulls: u32 = 0;
        for (s.layout.slots, s.slot_cols, s.bits, 0..) |spec, col, *bits, i| {
            bits.* = 0;
            if (expr_agg.isRowNull(col, row)) {
                nulls |= @as(u32, 1) << @intCast(i);
            } else if (spec.needs_value) bits.* = try slotBits(spec.col.unsigned_32, col, row);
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

fn slotBits(unsigned_32: bool, col: eval.Batch.Column, row: usize) !u128 {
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
    if (expr_agg.isRowNull(col, row)) {
        try list.append(a, 0);
        if (pad) try list.appendNTimes(a, 0, 8);
        return;
    }
    try list.append(a, 1);
    switch (col) {
        .i32 => |c| try appendInt(list, a, try at(c, row)),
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

/// Run the pass over `work`. Returns normally whether it verified, declined or was refused; every byte it drew is back
/// in the ledger either way (the tap, if any, sees that), and only an invalid record (a bug) or a failed allocation
/// outside the ledger is an error.
pub fn run(
    gpa: std.mem.Allocator,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    keys_opt: ?[]const expr_ast.Expr,
    outputs_opt: ?[]const BoundOutputColumn,
    requested_workers: usize,
    timings: Timings,
) !void {
    const probe = args.keyed_probe;
    const forced_parts: usize = if (probe) |p| p.parts else 0;
    const visit = if (probe) |p| p.visit else null;
    const tap = if (probe) |p| p.tap else null;
    if (probe) |p| p.* = .{ .parts = forced_parts, .visit = visit, .tap = tap };
    // One ledger for everything: the query's, or a private one of its size. Workers draw decode memory from it too.
    var private: core_memory.SharedBudget = .{ .limit = args.max_memory };
    const ledger = args.ledger orelse &private;
    const before = ledger.used.load(.monotonic);
    if (tap) |t| t.call(t.ctx, .enter, ledger);
    var charged: core_memory.Charged = .{ .child = gpa, .budget = ledger };
    const result = scatter(
        gpa,
        &charged,
        ledger,
        args,
        metas,
        plan,
        work,
        calls,
        keys_opt,
        outputs_opt,
        requested_workers,
        timings,
    );
    if (tap) |t| t.call(t.ctx, .exit, ledger);
    std.debug.assert(ledger.used.load(.monotonic) == before);
    return result;
}

fn scatter(
    gpa: std.mem.Allocator,
    charged: *core_memory.Charged,
    ledger: *core_memory.SharedBudget,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    keys_opt: ?[]const expr_ast.Expr,
    outputs_opt: ?[]const BoundOutputColumn,
    requested_workers: usize,
    timings: Timings,
) !void {
    const probe = args.keyed_probe;
    // A refused draw, from the arena below or from any writer, ends the pass here and nowhere else.
    const attempt = passOver(
        gpa,
        charged,
        ledger,
        args,
        metas,
        plan,
        work,
        calls,
        keys_opt,
        outputs_opt,
        requested_workers,
        timings,
    );
    attempt catch |e| {
        switch (charged.refusal(e)) {
            error.ExceededMemoryBudget => return note(probe, .refused, .funding),
            else => |other| return other,
        }
    };
}

fn passOver(
    gpa: std.mem.Allocator,
    charged: *core_memory.Charged,
    ledger: *core_memory.SharedBudget,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    keys_opt: ?[]const expr_ast.Expr,
    outputs_opt: ?[]const BoundOutputColumn,
    requested_workers: usize,
    timings: Timings,
) !void {
    const probe = args.keyed_probe;
    const forced_parts: usize = if (probe) |p| p.parts else 0;
    const visit = if (probe) |p| p.visit else null;
    const tap = if (probe) |p| p.tap else null;
    // The admission metadata, the work-list arrays, the runner's workers and read-ahead all come from here: an arena
    // over the charged allocator draws every chunk before it is allocated, so nothing is made that was refused.
    var temporary = std.heap.ArenaAllocator.init(charged.allocator());
    defer temporary.deinit();
    const scratch = temporary.allocator();
    var reason: Probe.Reason = .none;
    const layout = (try admit(scratch, args, metas, work, calls, keys_opt, &reason)) orelse
        return note(probe, .declined, reason);
    const keys = keys_opt.?;
    const outputs = outputs_opt orelse return note(probe, .declined, .keys);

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
    var rows: usize = 0;
    for (work, sources, 0..) |item, *source, idx| {
        source.pos_base = expr_agg.firstPosition(idx, 0);
        rows +|= @intCast(metas[item.file].row_groups.items[item.rg].num_rows);
    }
    const parts = if (forced_parts != 0) forced_parts else partitionCount(rows, layout.shape.encodedLen(24) orelse 64);

    comptime std.debug.assert(Owner.storage == .ordered_bytes);
    const state = (try Owner.State.initBytes(gpa, ledger, layout.shape, rows, workers, parts, ordered)) orelse
        return note(probe, .refused, .funding);
    defer state.deinit();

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
        else => return note(probe, if (e == error.ExceededMemoryBudget) .refused else .declined, .scan),
    };
    const t1 = nowMonoNs();

    var written: u64 = 0;
    var digest: u64 = 0;
    var writing: usize = 0;
    for (state.writers) |w| {
        written += w.records;
        digest +%= w.digest;
        writing += @intFromBool(w.records != 0);
    }
    if (std.math.cast(u64, scan.rows_matched) != written) return error.BadRecord;

    const checked = try verify(gpa, scratch, state, ledger, visit);
    if (checked.records != written or checked.digest != digest) return error.BadRecord;
    const t2 = nowMonoNs();

    const scatter_args = profile.args(.{ written, checked.segments, parts, n_blocks, workers });
    profile.record(prof, .keyed_scatter, t0, t1, scatter_args);
    profile.record(prof, .keyed_verify, t1, t2, profile.args(.{ checked.records, checked.keys }));
    if (probe) |p| p.* = .{
        .parts = forced_parts,
        .visit = visit,
        .tap = tap,
        .outcome = .verified,
        .workers = workers,
        .blocks = n_blocks,
        .ordered = ordered,
        .records = written,
        .segments = checked.segments,
        .writers = writing,
        .keys = checked.keys,
        .max_record_bytes = checked.max_record,
    };
}

const Checked = struct { records: u64 = 0, segments: u64 = 0, keys: u64 = 0, digest: u64 = 0, max_record: usize = 0 };

/// One worker's reader of the partitions the framework's finish hands it. It checks what a fold would rely on: each
/// record sits in the partition its key hashes to, blocks never go backwards, and, for an ordered scan, each key's
/// positions strictly increase (its rows are in input order, whichever workers wrote them). Its per-partition table
/// draws from the ledger; a refusal is the pass's.
const Verifier = struct {
    charged: core_memory.Charged,
    shape: keyed.Shape,
    shift: u6,
    ordered: bool,
    visit: ?Probe.Visit,
    /// A test's visitor is not thread-safe: calls to it are serialized.
    gate: *std.atomic.Value(bool),
    checked: Checked = .{},

    fn receive(v: *Verifier, p: usize, cursor: *keyed.Cursor) !void {
        const a = v.charged.allocator();
        var seen: std.StringHashMapUnmanaged(u64) = .empty;
        defer seen.deinit(a);
        var block: ?u32 = null;
        var n: u64 = 0;
        while (try cursor.next()) |r| {
            const hash = std.hash.Wyhash.hash(0, r.key);
            const part: usize = @intCast(hash >> v.shift);
            if (r.hash != @as(u32, @truncate(hash)) or part != p) return error.BadRecord;
            const block_now = cursor.current().?.block;
            if (block) |b| if (block_now < b) return error.BadRecord;
            block = block_now;
            const slot = seen.getOrPut(a, r.key) catch |e| return v.charged.refusal(e);
            // Only whole-block claims promise input order; an order-free scan's workers each hold a share of every key.
            if (v.ordered and slot.found_existing and slot.value_ptr.* >= r.position) return error.BadRecord;
            slot.value_ptr.* = r.position;
            if (v.visit) |visit| {
                while (v.gate.cmpxchgWeak(false, true, .acquire, .monotonic) != null) std.atomic.spinLoopHint();
                defer v.gate.store(false, .release);
                try visit.call(visit.ctx, v.shape, r);
            }
            v.checked.digest +%= std.hash.Wyhash.hash(0, r.raw);
            v.checked.max_record = @max(v.checked.max_record, r.len);
            n += 1;
        }
        v.checked.records += n;
        v.checked.keys += seen.count();
        v.checked.segments += cursor.refs.len;
    }
};

/// Read every partition back, in parallel, through the framework's finish; its scratch for the readers is drawn before
/// any worker makes one.
fn verify(
    gpa: std.mem.Allocator,
    scratch: std.mem.Allocator,
    state: *Owner.State,
    ledger: *core_memory.SharedBudget,
    visit: ?Probe.Visit,
) !Checked {
    var gate: std.atomic.Value(bool) = .init(false);
    const verifiers = try scratch.alloc(Verifier, state.locals.len);
    for (verifiers) |*v| v.* = .{
        .charged = .{ .child = gpa, .budget = ledger },
        .shape = state.shape,
        .shift = state.shift,
        .ordered = state.ordered,
        .visit = visit,
        .gate = &gate,
    };
    try state.finish(verifiers, Verifier.receive);
    var out: Checked = .{};
    for (verifiers) |v| {
        out.records += v.checked.records;
        out.segments += v.checked.segments;
        out.keys += v.checked.keys;
        out.digest +%= v.checked.digest;
        out.max_record = @max(out.max_record, v.checked.max_record);
    }
    return out;
}
