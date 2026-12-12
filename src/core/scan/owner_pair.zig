const std = @import("std");
const profile = @import("../../profile.zig");
const schema = @import("../schema.zig");
const consumer = @import("../consumer.zig");
const agg_plan = @import("../agg_plan.zig");
const expr_ast = @import("../expr/ast.zig");
const expr_agg = @import("../expr/agg.zig");
const core_memory = @import("../memory.zig");
const ndv = @import("../ndv.zig");
const agg_dense = @import("../expr/agg_dense.zig");
const key_pack = @import("../expr/key_pack.zig");
const owner_groups = @import("../owner_groups.zig");
const grouped_bitmap = @import("../grouped_distinct_bitmap.zig");
const owned_merge = @import("owned_merge.zig");
const freeOwnedAccumulatorStrings = owned_merge.freeOwnedAccumulatorStrings;
const key_decode = @import("key_decode.zig");
const KeyType = key_decode.KeyType;
const keyTypeFromExpr = key_decode.keyTypeFromExpr;
const worker_contracts = @import("worker_contracts.zig");
const Worker = worker_contracts.Worker;
const FailureProbe = worker_contracts.FailureProbe;
const plan_types = @import("plan_types.zig");
const RecordAdmission = plan_types.RecordAdmission;
const scan_count_cut = @import("count_cut.zig");
const MergedSlot = scan_count_cut.MergedSlot;
const CountCut = scan_count_cut.CountCut;
const countCut = scan_count_cut.countCut;
const scan_result = @import("result.zig");
const Timings = scan_result.Timings;
const MultiAggResult = scan_result.MultiAggResult;
const scan_binding = @import("binding.zig");
const leafSchemaElem = scan_binding.leafSchemaElem;
const scan_rows = @import("rows.zig");
const RowSource = scan_rows.RowSource;
const buildGroupRows = scan_rows.buildGroupRows;
const answerBytesParallel = scan_rows.answerBytesParallel;
const buildGroupColumns = scan_rows.buildGroupColumns;
const top_n = @import("top_n.zig");
const max_order_keys = @import("rank_cut.zig").max_tie_keys;
const slot_sort = @import("slot_sort.zig");
const sortSlotsByFirst = slot_sort.sortSlotsByFirst;
const record_workers = @import("record_workers.zig");
const runRecordWorkers = record_workers.runRecordWorkers;
const pairResult = record_workers.pairResult;
const owner_support = @import("owner_support.zig");
const IntegerRangeHint = owner_support.IntegerRangeHint;
const pairMixedIdentity = owner_support.pairMixedIdentity;
const outputNamesBytes = owner_support.outputNamesBytes;
const owner_integer = @import("owner_integer.zig");
const inlineIntegerAnswer = owner_integer.inlineIntegerAnswer;
const scan_types = @import("types.zig");
const MultiAggArgs = scan_types.MultiAggArgs;
const allRescannable = scan_types.allRescannable;
const GroupColType = scan_types.GroupColType;
const WorkItem = scan_types.WorkItem;
const RecordOrdinals = scan_types.RecordOrdinals;
const BoundOutputColumn = scan_types.BoundOutputColumn;
const WORKER_STACK_SIZE = scan_types.WORKER_STACK_SIZE;
const typed_answer = @import("typed_answer.zig");
const scan_output = @import("output.zig");
const AggOutput = scan_output.AggOutput;
const output_values = @import("output_values.zig");
const AggValue = output_values.AggValue;
const AggOutputItem = output_values.AggOutputItem;

/// Append-only exact pairs. Each slot publishes a fingerprint and a one-based offset
/// into immutable, query-owned [group, length, bytes] images. No decoder views escape.
const StringPairs = struct {
    const mask = (@as(u64, 1) << 40) - 1;
    const Block = struct { hash: u64, group: u32, value: []const u8 };
    slots: []u64,
    bytes: []u8,
    used: std.atomic.Value(usize) = .init(0),

    fn insert(t: *StringPairs, entry: Block, offset: usize) !bool {
        if (comptime @sizeOf(usize) < 8) return error.BitmapDomainDeclined;
        const hash = entry.hash;
        const tag = hash & ~mask;
        const header = @as(u64, entry.group) | (@as(u64, entry.value.len) << 32);
        var i = hash & (t.slots.len - 1);
        for (0..t.slots.len) |_| {
            const slot = &t.slots[@intCast(i)];
            var seen = @atomicLoad(u64, slot, .acquire);
            if (seen == 0) {
                // Leave duplicate offsets untouched. Only a potential publisher needs an image.
                const dst = t.bytes[offset..][0 .. 8 + entry.value.len];
                std.mem.writeInt(u64, dst[0..8], header, .little);
                @memcpy(dst[8..], entry.value);
                // Acquire the winner on failure and compare before advancing.
                seen = @cmpxchgStrong(u64, slot, 0, tag | (offset + 1), .acq_rel, .acquire) orelse return true;
            }
            if (seen & ~mask == tag) {
                const b = t.bytes[@intCast((seen & mask) - 1)..];
                if (std.mem.readInt(u64, b[0..8], .little) == header and
                    std.mem.eql(u8, entry.value, b[8..][0..entry.value.len])) return false;
            }
            i = (i + 1) & (t.slots.len - 1);
        }
        return error.BitmapDomainDeclined;
    }

    fn batch(t: *StringPairs, sink: *const BitmapSink, source: consumer.SelectedBatch, bindings: *const [1]agg_dense.CountAxis, pos: usize) !void {
        const column = source.batch.cols[pos];
        if (column != .string) return error.BitmapDomainDeclined;
        const col = column.string;
        const rows = source.batch.num_rows;
        if (col.max_rep != 0 or (if (col.codes) |codes| codes.len else col.values.len) < rows) return error.BitmapDomainDeclined;
        if (col.def_levels) |dl| if (dl.len < rows) return error.BadColumn;
        const state = sink.state;
        const base = sink.worker * state.geometry.groups;
        var block: [128]Block = undefined;
        var start: usize = 0;
        while (start < rows) : (start += block.len) {
            var n: usize = 0;
            var size: usize = 0;
            for (start..@min(start + block.len, rows)) |row| {
                if (source.selected) |sel| if (!sel.isActive(row)) continue;
                const group = try agg_dense.productId(bindings, row, true);
                if (group >= state.geometry.groups) return error.BadColumn;
                const ord = std.math.cast(u32, try source.ordinal(row)) orelse return error.BadColumn;
                const first = &state.first[base + group];
                first.* = @min(first.*, ord);
                if (col.def_levels) |dl| if (dl[row] < col.max_def) continue;
                const v = if (col.codes) |codes| blk: {
                    const code = codes[row];
                    if (code >= col.dict.len) return error.BadColumn;
                    break :blk col.dict[code];
                } else col.values[row];
                if (v.len > std.math.maxInt(u32)) return error.BitmapDomainDeclined;
                const h = std.hash.Wyhash.hash(group, v);
                @prefetch(&t.slots[@intCast(h & (t.slots.len - 1))], .{ .rw = .write, .locality = 1, .cache = .data });
                block[n] = .{ .hash = h, .group = @intCast(group), .value = v };
                n += 1;
                size += 8 + v.len;
            }
            var off = t.used.fetchAdd(size, .monotonic);
            if (size > t.bytes.len -| off) return error.BitmapDomainDeclined;
            for (block[0..n]) |entry| {
                if (try t.insert(entry, off)) state.bits[base + entry.group] += 1;
                off += 8 + entry.value.len;
            }
        }
    }
};

const BitmapSink = struct {
    const Shared = struct { refused: std.atomic.Value(bool) = .init(false), pairs: ?*StringPairs = null };
    const Source = struct { file: usize, rg: usize };
    state: *grouped_bitmap.State,
    worker: usize,
    domain: *const agg_dense.Domain,
    keys: []const expr_ast.Expr,
    sources: []const Source,
    value_column: usize,
    item: ?usize = null,
    shared: *Shared,

    fn startErased(ctx: *anyopaque, _: u64, item: usize) void {
        const s: *BitmapSink = @ptrCast(@alignCast(ctx));
        s.item = item;
    }

    fn batchErased(ctx: *anyopaque, source: consumer.SelectedBatch, lookup: []const ?usize) anyerror!void {
        const s: *BitmapSink = @ptrCast(@alignCast(ctx));
        s.batch(source, lookup) catch |e| {
            if (e != error.BitmapDomainDeclined) return e;
            s.shared.refused.store(true, .monotonic);
            return error.ExceededMemoryBudget;
        };
    }

    fn batch(s: *BitmapSink, source: consumer.SelectedBatch, lookup: []const ?usize) !void {
        try source.validate();
        const item = s.item orelse return error.BadColumn;
        if (item >= s.sources.len or s.value_column >= lookup.len) return error.BadColumn;
        const at = s.sources[item];
        var bindings: [1]agg_dense.CountAxis = undefined;
        if (!try s.domain.bind(s.keys, at.file, at.rg, source.batch, lookup, &bindings))
            return error.BitmapDomainDeclined;
        const pos = lookup[s.value_column] orelse return error.BadColumn;
        if (pos >= source.batch.cols.len) return error.BadColumn;
        if (s.shared.pairs) |pairs| return pairs.batch(s, source, &bindings, pos);
        const col = switch (source.batch.cols[pos]) {
            .i64 => |c| c,
            else => return error.BitmapDomainDeclined,
        };
        if (col.levels_only_rows != 0) return error.BitmapDomainDeclined;
        if (col.max_rep != 0 or col.rowCount() < source.batch.num_rows) return error.BadColumn;
        if (col.def_levels) |dl| if (dl.len < source.batch.num_rows) return error.BadColumn;
        for (0..source.batch.num_rows) |row| {
            if (source.selected) |selected| if (!selected.isActive(row)) continue;
            const group = try agg_dense.productId(&bindings, row, true);
            const is_null = if (col.def_levels) |dl| dl[row] < col.max_def else false;
            const value: ?i64 = if (is_null) null else if (col.codes) |codes| blk: {
                const code = codes[row];
                if (code >= col.dict.len) return error.BadColumn;
                break :blk col.dict[code];
            } else col.values[row];
            const index = try s.state.geometry.index(value);
            const input_row: u64 = if (source.input_rows) |rows| rows[row] else @intCast(row);
            const ordinal = std.math.cast(u32, try std.math.add(u64, source.input_base, input_row)) orelse
                return error.BadColumn;
            try s.state.add(s.worker, @intCast(group), index, ordinal);
        }
    }
};

fn inlineBitmapAnswer(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    keys_opt: ?[]const expr_ast.Expr,
    outputs_opt: ?[]const BoundOutputColumn,
    requested: usize,
    timings: Timings,
    comptime explain_only: bool,
) !if (explain_only) ?RecordAdmission else ?MultiAggResult {
    if (args.grouped_distinct_bitmap == .off or !args.integer_records or !args.encoded or !args.ndv_union or
        args.distinct_pairs != .auto or !allRescannable(args.inputs) or work.len == 0 or calls.len != 1) return null;
    const call = calls[0];
    if (call.func != .count_distinct or call.arg == null or call.arg.? != .col_ref or call.where != null or
        call.state or call.offset != 0 or call.result != .i64) return null;
    const x = call.arg.?.col_ref;
    const strings = x.physical_type == .BYTE_ARRAY and x.expr_type == .str;
    const keys = keys_opt orelse return null;
    if (keys.len != 1 or keys[0] != .col_ref) return null;
    const key = keys[0].col_ref;
    if (strings) {
        if (@sizeOf(usize) < 8 or key.expr_type != .str or key.physical_type != .BYTE_ARRAY or
            plan.query.filter != null or args.grouped_distinct_bitmap != .auto) return null;
        for (args.inputs) |in| if (std.mem.startsWith(u8, in.name, "s3://")) return null;
    } else if (x.physical_type != .INT64 or x.expr_type != .i64 or x.unsigned_64 or key.expr_type != .i64 or
        (key.physical_type != .INT32 and key.physical_type != .INT64)) return null;
    const outputs = outputs_opt orelse return null;
    for (outputs) |out| if (out.derived != null) return null;
    const input_rows = RecordOrdinals.rows(metas) orelse return null;
    if (input_rows >= @as(usize, 1) << 31) return null;
    const hw = @import("../hw.zig");
    const l2 = hw.l2BytesPerWorkerOrDefault();
    if (args.grouped_distinct_bitmap == .auto) {
        // Reject expensive discovery from footers alone: probing hundreds of cold headers can delay a decline.
        var dictionary_bytes: u64 = 0;
        for (metas) |meta| for (meta.row_groups.items) |rg| {
            if (rg.num_rows == 0) continue;
            if (key.col_idx >= rg.columns.items.len) return null;
            const cm = rg.columns.items[key.col_idx].meta_data orelse return null;
            if ((!strings or cm.encoding_stats != null) and !ndv.fullCoverage(&cm)) return null;
            const start = cm.dictionary_page_offset orelse return null;
            if (start < 0 or cm.data_page_offset <= start) return null;
            dictionary_bytes +|= @intCast(cm.data_page_offset - start);
            if (dictionary_bytes > l2) return null;
        };
    }
    var rows: usize = 0;
    var range: IntegerRangeHint = .{};
    var payload: usize = 0;
    var compressed: usize = 0;
    var has_dictionary = false;
    var all_coded = true;
    for (work) |item| {
        const meta = &metas[item.file];
        const rg = &meta.row_groups.items[item.rg];
        const cm = rg.columns.items[x.col_idx].meta_data orelse return null;
        if (meta.getColumnLevels(cm.path_in_schema.items).max_rep != 0) return null;
        rows +|= @intCast(rg.num_rows);
        if (strings) {
            if (cm.total_uncompressed_size < 0 or cm.total_compressed_size < 0) return null;
            has_dictionary = has_dictionary or cm.dictionary_page_offset != null;
            all_coded = all_coded and ndv.fullCoverage(&cm);
            for (cm.encodings.items) |enc| switch (enc) {
                .PLAIN, .RLE, .BIT_PACKED, .PLAIN_DICTIONARY, .RLE_DICTIONARY => {},
                else => return null,
            };
            payload +|= @intCast(cm.total_uncompressed_size);
            compressed +|= @intCast(cm.total_compressed_size);
        } else range.include(rg, meta, x.col_idx);
    }
    if (strings) {
        if (all_coded) return null;
        // PLAIN already includes a length, leaving one word per group ID. With
        // dictionaries, allow a decoded slice per row instead. This is a hard
        // capacity: expansion past it declines before a block writes anything.
        payload +|= rows *| @as(usize, if (has_dictionary) @sizeOf([]const u8) else @sizeOf(u32));
        if (payload == 0 or payload > StringPairs.mask or compressed <= hw.lastLevelBytesPerActiveWorker(1)) return null;
        // One private word per group holds a count of winning inserts instead of a bitmap.
        range = .{ .lo = 0, .hi = 0 };
    }
    if (rows == 0 or !range.known or range.lo > range.hi or
        (!strings and args.grouped_distinct_bitmap == .auto and rows < args.integer_records_min_rows)) return null;
    const workers = if (strings and args.serial_string_pairs) 1 else @max(1, @min(requested, work.len));
    // Where no L3 is known: if L2 was discovered (e.g. Apple Silicon), shared L2 is the last level;
    // if neither L2 nor L3 could be discovered (e.g. a Linux VM), fall back to arch default L3.
    const l3 = hw.lastLevelBytesPerActiveWorker(workers) *| workers;
    const minimum = grouped_bitmap.Geometry.plan(1, range.lo, range.hi, workers, l2, l3, args.grouped_distinct_bitmap) orelse return null;
    var private_ledger: core_memory.SharedBudget = .{ .limit = args.max_memory };
    const ledger = args.ledger orelse &private_ledger;
    const capacity = if (strings) std.math.ceilPowerOfTwo(usize, rows + rows / 3) catch return null else 0;
    const storage = payload +| capacity *| 8;
    if (storage > ledger.available()) return null;
    var charged: core_memory.Charged = .{ .child = gpa, .budget = ledger };
    var armed = false;
    return bitmapAnswer(gpa, arena, charged.allocator(), ledger, args, metas, plan, work, calls, keys, outputs, rows, workers, l2, l3, minimum, capacity, storage, timings, &armed, explain_only) catch |e| {
        if (!explain_only and strings and charged.refusal(e) == error.ExceededMemoryBudget) {
            if (args.taken) |taken| taken.insert(.grouped_distinct_strings);
            return error.ExceededMemoryBudget;
        }
        if (e == error.OutOfMemory and charged.refused.load(.monotonic)) {
            if (armed) return error.ExceededMemoryBudget;
            return null;
        }
        return e;
    };
}

fn bitmapAnswer(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    charged: std.mem.Allocator,
    ledger: *core_memory.SharedBudget,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    keys: []const expr_ast.Expr,
    outputs: []const BoundOutputColumn,
    rows: usize,
    workers: usize,
    l2: usize,
    l3: usize,
    minimum: grouped_bitmap.Geometry,
    capacity: usize,
    storage: usize,
    timings: Timings,
    armed: *bool,
    comptime explain_only: bool,
) !if (explain_only) ?RecordAdmission else ?MultiAggResult {
    var temporary = std.heap.ArenaAllocator.init(charged);
    defer temporary.deinit();
    const a = temporary.allocator();
    const files = try a.alloc(ndv.File, args.inputs.len);
    for (files, args.inputs) |*f, in| f.* = .{
        .bytes = in.plan_bytes orelse in.bytes,
        .local = !std.mem.startsWith(u8, in.name, "s3://"),
    };
    const row_bytes = minimum.words * @sizeOf(u64);
    // Header bounds reject expensive identity probes; they are only a cost gate, never group presence evidence.
    const strings = capacity != 0;
    if (!strings) {
        const stat = try ndv.collect(charged, a, files, metas, keys, workers, ledger.available(), false);
        if (args.grouped_distinct_bitmap == .auto and (stat.entries == null or stat.covered_rows != stat.rows or
            stat.dictionary_bytes > l2 or stat.lo *| row_bytes > l3 / 2)) return null;
    }
    const identity_limit = @min(rows + 1, (if (args.grouped_distinct_bitmap == .auto) l3 / 2 else ledger.available()) / row_bytes);
    var domain = (try ndv.retainIdentity(charged, a, files, metas, keys, if (strings) 1 else workers, ledger.available(), identity_limit)) orelse return null;
    defer domain.deinit(charged);
    const geometry = grouped_bitmap.Geometry.plan(domain.ids(), minimum.lo, @intCast(@as(i128, minimum.lo) + minimum.width - 1), workers, l2, l3, args.grouped_distinct_bitmap) orelse return null;
    if (strings and !geometry.private) return null;
    const hp = @import("../huge_pages.zig");
    const state_bytes = (geometry.bytes() orelse return null) +| std.mem.alignForward(usize, storage, hp.huge_page_size);
    if (state_bytes > ledger.available()) {
        if (strings and !explain_only) return error.ExceededMemoryBudget;
        return null;
    }
    if (explain_only) return .{
        .layout = if (strings) .grouped_distinct_strings else .grouped_distinct_bitmap,
        .reservation = state_bytes +| domain.bytes,
        .partitions = geometry.parts,
        .workers = if (strings) workers else 0,
    };
    var identity = (try key_pack.Plan.init(charged, keys, &domain)) orelse return null;
    defer identity.deinit(charged);
    if (identity.encoding.source != .dictionary) return null;
    var state = try grouped_bitmap.State.init(charged, geometry);
    defer state.deinit();
    const starts = try a.alloc(u32, work.len);
    if (!RecordOrdinals.fill(metas, work, starts)) return error.BadColumn;
    const sources = try a.alloc(BitmapSink.Source, work.len);
    for (sources, work) |*s, item| s.* = .{ .file = item.file, .rg = item.rg };
    const adapters = try a.alloc(BitmapSink, workers);
    const sinks = try a.alloc(consumer.RecordSink, workers);
    var shared: BitmapSink.Shared = .{};
    var region: hp.Region = .{ .child = gpa };
    defer region.deinit();
    var pairs: StringPairs = undefined;
    var fallback: []align(8) u8 = &.{};
    defer charged.free(fallback);
    if (strings) {
        // Only a fresh anonymous mapping guarantees empty slots without a clearing pass.
        if (@import("builtin").os.tag == .linux or @import("builtin").os.tag.isDarwin()) region = hp.Region.init(gpa, storage);
        region.budget = ledger;
        if (!region.admit(storage)) return error.ExceededMemoryBudget;
        if (region.buf.len == 0) fallback = try charged.alignedAlloc(u8, .@"8", storage);
        const memory = if (region.buf.len != 0) region.buf else fallback;
        const slots: []u64 = @alignCast(std.mem.bytesAsSlice(u64, memory[0 .. capacity * 8]));
        if (region.buf.len == 0) @memset(slots, 0) else if (hp.worthAdvising(region.buf.len)) hp.adviseBlock(region.buf);
        pairs = .{ .slots = slots, .bytes = memory[capacity * 8 .. storage] };
        shared.pairs = &pairs;
    }
    for (adapters, sinks, 0..) |*s, *sink, i| {
        s.* = .{ .state = &state, .worker = i, .domain = &domain, .keys = keys, .sources = sources, .value_column = calls[0].arg.?.col_ref.col_idx, .shared = &shared };
        sink.* = .{ .selected = .{ .ctx = s, .startFn = BitmapSink.startErased, .batchFn = BitmapSink.batchErased } };
    }
    // FailureProbe retains worker diagnostics until prepareAggregate has replayed its canonical error prefix.
    var worker_credit = workers *| (@sizeOf(Worker) +| @sizeOf(expr_agg.GroupTable));
    if (strings) worker_credit +|= outputs.len *| @sizeOf(GroupColType);
    _ = ledger.drawExact(worker_credit) orelse {
        if (strings) return error.ExceededMemoryBudget;
        return null;
    };
    defer ledger.release(worker_credit);
    armed.* = true;
    if (!strings) if (args.taken) |taken| taken.insert(.grouped_distinct_bitmap);
    var scan_args = args;
    scan_args.ledger = ledger;
    if (scan_args.decode_batch_rows == 0) scan_args.decode_batch_rows = owner_groups.batchRows(null);
    const run = runRecordWorkers(gpa, arena, scan_args, metas, plan, work, calls, keys, sinks, starts, outputs, timings) catch |e| {
        if (shared.refused.load(.monotonic)) if (args.taken) |taken| {
            taken.remove(.decode_memory);
            if (strings) taken.insert(.string_pairs_declined);
        };
        return e;
    };
    const span = profile.Span.begin(profile.threadOf(args.profiler, .main));
    if (strings) {
        for (state.bits, state.first, 0..) |count, first, i| {
            const group = i % geometry.groups;
            state.first[group] = @min(state.first[group], first);
            state.counts[group] += count;
        }
    } else state.finish(WORKER_STACK_SIZE);
    span.end(.merge, profile.args(.{geometry.parts}));
    var n: usize = 0;
    for (state.first[0..geometry.groups]) |first| if (first != grouped_bitmap.none) {
        n += 1;
    };
    const slots = try a.alloc(MergedSlot, n);
    var at: usize = 0;
    for (state.first[0..geometry.groups], 0..) |first, id| if (first != grouped_bitmap.none) {
        slots[at] = .{ .key = &.{}, .first = first, .idx = id };
        at += 1;
    };
    if (!args.unordered) try sortSlotsByFirst(a, slots, workers);
    const View = struct {
        fn key(_: *const anyopaque, i: usize) u128 {
            return i;
        }
        fn integer(ctx: *const anyopaque, i: usize, _: usize) anyerror!?i128 {
            const s: *const grouped_bitmap.State = @ptrCast(@alignCast(ctx));
            return s.counts[i];
        }
        fn value(ctx: *const anyopaque, _: std.mem.Allocator, i: usize, call: usize) anyerror!AggValue {
            return .{ .i = (try integer(ctx, i, call)).? };
        }
    };
    const types = try arena.alloc(GroupColType, outputs.len);
    const key_types = try a.alloc(KeyType, keys.len);
    for (keys, key_types) |key, *ty| ty.* = keyTypeFromExpr(key);
    for (outputs, types) |out, *ty| ty.* = .{
        .lane = if (strings and out.source == .key) .string else .i64,
        .nullable = true,
        .source = if (out.source == .key) leafSchemaElem(&metas[0], keys[out.source.key].col_ref.col_idx) else null,
    };
    const row_source: RowSource = .{ .slots = slots, .outputs = outputs, .calls = calls, .key_types = key_types, .key_exprs = keys, .accs = &.{}, .folded = false, .fixed_keys = false, .identity = &identity, .owner = .{ .ctx = &state, .key = View.key, .integer = View.integer, .value = View.value } };
    const typed = args.typed_answer and args.result_order.keys.len == 0 and args.result_order.limit == null and
        args.result_order.offset == 0 and args.result_order.having == null and args.result_order.hidden.len == 0;
    // Charge the actual string answer allocations, including task scratch and duplicate projections.
    const out_alloc = if (strings) charged else gpa;
    var output_charge = if (strings) 0 else answerBytesParallel(slots, types, key_types, typed, workers) +| outputNamesBytes(outputs);
    _ = ledger.drawExact(output_charge) orelse return error.ExceededMemoryBudget;
    defer ledger.release(output_charge);
    var output: AggOutput = .{};
    errdefer output.deinit(out_alloc);
    const names = try out_alloc.alloc([]const u8, outputs.len);
    @memset(names, "");
    output.group_cols = names;
    for (outputs, names) |out, *name| name.* = try out_alloc.dupe(u8, out.name);
    if (typed) {
        output.typed = .{ .rows = 0, .columns = &.{} };
        try buildGroupColumns(out_alloc, &output.typed.?, row_source, types, workers);
    } else {
        const out_rows = try out_alloc.alloc([]const AggValue, n);
        @memset(out_rows, &.{});
        output.group_rows = out_rows;
        try buildGroupRows(out_alloc, &output.slab, row_source, out_rows, workers, null);
    }
    for (work) |item| freeOwnedAccumulatorStrings(gpa, item.accumulators);
    if (args.ledger != null) {
        output_charge = 0;
        worker_credit = 0;
    }
    var result = pairResult(args, plan, run, output, .{ .accumulators = &.{}, .agg_calls = calls, .group_col_types = types });
    result.distinct_pairs = strings;
    result.grouped_distinct_bitmap = !strings;
    return result;
}

/// Pair counts and plain integer aggregates share group identities, not DISTINCT duplicate weights.
pub fn inlinePairAnswer(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    keys_opt: ?[]const expr_ast.Expr,
    outputs_opt: ?[]const BoundOutputColumn,
    requested: usize,
    timings: Timings,
    comptime explain_only: bool,
) !if (explain_only) ?RecordAdmission else ?MultiAggResult {
    if (try inlineBitmapAnswer(gpa, arena, args, metas, plan, work, calls, keys_opt, outputs_opt, requested, timings, explain_only)) |answer| return answer;
    if (!args.integer_records or args.distinct_pairs == .off or !allRescannable(args.inputs) or work.len == 0)
        return null;
    const max_multi = @import("../owner_distinct.zig").max_multi_distinct;
    var distincts: [max_multi]usize = undefined;
    var n_distinct: usize = 0;
    var companions = false;
    for (calls, 0..) |call, i| {
        if (call.where != null or call.state or call.offset != 0) return null;
        if (call.func == .count_distinct) {
            if (n_distinct == max_multi or call.arg == null or call.arg.? != .col_ref or call.result != .i64) return null;
            for (distincts[0..n_distinct]) |prev|
                if (calls[prev].arg.?.col_ref.col_idx == call.arg.?.col_ref.col_idx) return null;
            distincts[n_distinct] = i;
            n_distinct += 1;
        } else if (call.func != .count or call.arg != null) {
            companions = true;
        } else if (call.result != .i64) return null;
    }
    // COUNT-only composites keep their existing route and worker policy.
    if (n_distinct == 0) return null;
    const multi = n_distinct > 1;
    if (multi and (args.distinct_pairs != .auto or !args.grouped())) return null;
    if (companions) {
        if (!args.grouped() or args.result_order.having != null or args.result_order.hidden.len != 0) return null;
        for (calls) |call| if (call.func != .count_distinct and !pairCompanion(call)) return null;
        // Beside companions every DISTINCT argument keeps the integer lane rule the owner program held it to.
        for (distincts[0..n_distinct]) |di| {
            const arg = calls[di].arg.?.col_ref;
            if (arg.expr_type != .i64 or (arg.physical_type != .INT32 and arg.physical_type != .INT64)) return null;
        }
    }
    const keys = keys_opt orelse &.{};
    const outputs = outputs_opt orelse &.{};
    var top = if (keys_opt != null) pairCut(outputs, calls, distincts[0..n_distinct], args.result_order) else null;
    if (args.distinct_pairs == .auto and keys.len == 0) return null;
    for (outputs) |out| if (out.derived != null) return null;
    const input_rows = RecordOrdinals.rows(metas) orelse return null;
    if (input_rows >= @as(usize, 1) << 31) return null;
    var rows: usize = 0;
    for (work) |item| rows +|= @intCast(metas[item.file].row_groups.items[item.rg].num_rows);
    if (rows == 0 or (rows < args.integer_records_min_rows and args.distinct_pairs != .on)) return null;
    // W heaps of k groups: past rows / 64 they can outweigh every group kept once. Such a LIMIT keeps them all.
    if (top) |cut| if (cut.count == null and cut.k > rows / 64) {
        top = null;
    };
    // A full-output companion pass would replicate every group's states in every worker: companions need a cut.
    if (companions and top == null) return null;
    const all_axes = try arena.alloc(expr_ast.Expr, keys.len + n_distinct);
    @memcpy(all_axes[0..keys.len], keys);
    for (distincts[0..n_distinct], 0..) |di, d| all_axes[keys.len + d] = calls[di].arg.?;
    for (all_axes) |axis| {
        if (axis != .col_ref) return null;
        const c = axis.col_ref;
        if (c.expr_type != .i64 and c.expr_type != .str) return null;
        for (work) |item| {
            const cm = metas[item.file].row_groups.items[item.rg].columns.items[c.col_idx].meta_data orelse return null;
            if (metas[item.file].getColumnLevels(cm.path_in_schema.items).max_rep != 0) return null;
        }
    }
    // Rescannable readers retain a complete mapping for planning/replay. Union only dictionary pages from that
    // mapping; it never borrows a released remote window or depends on the streaming reader's current position.
    const files = try arena.alloc(ndv.File, args.inputs.len);
    for (args.inputs, files) |input, *file| {
        const bytes = input.plan_bytes orelse input.bytes;
        if (input.logical_size != 0 and input.logical_size != bytes.len) return null;
        file.* = .{ .bytes = bytes, .local = !std.mem.startsWith(u8, input.name, "s3://") };
    }
    const q: PairQuery = .{
        .gpa = gpa,
        .arena = arena,
        .args = args,
        .metas = metas,
        .plan = plan,
        .work = work,
        .calls = calls,
        .keys = keys,
        .outputs = outputs,
        .rows = rows,
        .input_rows = input_rows,
        .timings = timings,
    };
    if (multi) {
        for (all_axes) |axis| if (axis.col_ref.expr_type == .str and !knownDictionary(metas, work, axis.col_ref.col_idx)) return null;
        const owner_workers = if (args.tuning.cd_smt) requested else @import("../hw.zig").independentOwnerWorkers(requested);
        const workers = @min(owner_workers, owner_groups.max_workers);
        const id_ctx: owner_support.PairIdentityCtx = .{
            .metas = metas,
            .files = files,
            .workers = workers,
            .identity_limit = input_rows + 1,
            .scan_all = args.scan_all,
            .allow_coded = args.encoded and args.ndv_union,
        };
        var basis = (try owner_support.initPairKeyBasis(gpa, arena, id_ctx, keys, room(args))) orelse return null;
        defer basis.deinit(gpa);
        var identities: [max_multi]key_pack.Plan = undefined;
        var arg_axes: [max_multi]?agg_dense.Axis = @splat(null);
        var pass_domains: [max_multi]?agg_dense.Domain = @splat(null);
        var built: usize = 0;
        defer {
            for (identities[0..built]) |*id| id.deinit(gpa);
            for (arg_axes[0..n_distinct]) |*ax| if (ax.*) |*a| a.deinit(gpa);
        }
        var used_domain = basis.retainedBytes();
        for (0..n_distinct) |d| {
            identities[d] = (try owner_support.initPairPassIdentity(gpa, arena, id_ctx, keys, &basis, calls[distincts[d]].arg.?, room(args) -| used_domain, &arg_axes[d], &pass_domains[d])) orelse return null;
            built += 1;
            if (arg_axes[d]) |ax| used_domain +|= ax.bytes;
        }
        // For n_distinct > 1, pairs_policy.distinctPairsCall always returns null, so declining to coded_group_by
        // always runs true per-group sets (never the legacy DistinctPairs spill).
        if (args.plain_rules and args.integer_records_min_rows != 0 and !args.scan_all) {
            const all_small = for (identities[0..n_distinct]) |*id| {
                if (!pairSpaceSmall(metas, work, id)) break false;
            } else true;
            if (all_small) {
                if (!explain_only) if (args.taken) |taken| taken.insert(.plain_rule);
                return null;
            }
        }
        const all_u64 = for (identities[0..n_distinct]) |*id| {
            if (!id.fitsBits(u64)) break false;
        } else true;
        inline for ([_]type{ u64, u128 }) |Bits| if ((Bits == u64) == all_u64) {
            inline for ([_]bool{ true, false }) |is_top| if (is_top == (top != null))
                return pairAnswerMulti(Bits, is_top, q, &basis, identities[0..n_distinct], distincts[0..n_distinct], used_domain, workers, top, explain_only);
        };
        unreachable;
    }
    const di = distincts[0];
    const axes = all_axes[0 .. keys.len + 1];
    const auto = args.distinct_pairs == .auto;
    var all_dict = true;
    var str_dict = true;
    for (axes) |axis| {
        const d = knownDictionary(metas, work, axis.col_ref.col_idx);
        all_dict = all_dict and d;
        if (axis.col_ref.expr_type == .str) str_dict = str_dict and d;
    }
    // Two or more keys, all dictionary-encoded, keep the mixed-radix identity (forced mode too).
    // Everything else in automatic mode tries the footer-narrowed raw / mixed coded-string identity.
    const mixed = auto and (keys.len == 1 or !all_dict);
    if (mixed and !str_dict) return null;
    const use_siblings = args.tuning.cd_smt;
    const owner_workers = if (use_siblings or !mixed) requested else @import("../hw.zig").independentOwnerWorkers(requested);
    const workers = @min(owner_workers, owner_groups.max_workers);
    var domain: ?agg_dense.Domain = null;
    defer if (domain) |*d| d.deinit(gpa);
    var identity = if (mixed)
        (try pairMixedIdentity(gpa, arena, .{
            .metas = metas,
            .files = files,
            .workers = workers,
            .identity_limit = input_rows + 1,
            .scan_all = args.scan_all,
            .allow_coded = args.encoded and args.ndv_union,
        }, axes, room(args), &domain)) orelse return null
    else blk: {
        if (args.encoded and args.ndv_union)
            domain = try ndv.retainIdentity(gpa, arena, files, metas, axes, workers, room(args), input_rows + 1);
        break :blk (try key_pack.Plan.init(gpa, axes, if (domain) |*d| d else null)) orelse return null;
    };
    defer identity.deinit(gpa);
    const is_u64 = identity.fitsBits(u64);
    inline for ([_]type{ u64, u128 }) |Bits| if ((Bits == u64) == is_u64) {
        inline for ([_]bool{ true, false }) |is_top| if (is_top == (top != null))
            return pairAnswerBits(Bits, is_top, q, &identity, di, workers, top, explain_only);
    };
    unreachable;
}

const sets_max_groups: usize = 1024;
const sets_max_pairs: usize = 1 << 20;

fn knownDictionary(metas: []const schema.FileMetaData, work: []const WorkItem, col_idx: usize) bool {
    for (work) |item| {
        const cm = metas[item.file].row_groups.items[item.rg].columns.items[col_idx].meta_data.?;
        if (cm.dictionary_page_offset == null) return false;
        if (cm.encoding_stats) |stats| for (stats.items) |e| {
            if (e.count <= 0 or (e.page_type != @backingInt(schema.PageType.DATA_PAGE) and
                e.page_type != @backingInt(schema.PageType.DATA_PAGE_V2))) continue;
            if (e.encoding != @backingInt(schema.Encoding.PLAIN_DICTIONARY) and
                e.encoding != @backingInt(schema.Encoding.RLE_DICTIONARY)) return false;
        };
    }
    return true;
}

/// Upper bound on distinct groups: every decoded value is range-checked against its field.
fn keyDomain(identity: *const key_pack.Plan) usize {
    var n: usize = 1;
    for (0..identity.keys.len - 1) |i| n *|= if (identity.encoding.source == .dictionary)
        std.math.cast(usize, identity.radices[i]) orelse std.math.maxInt(usize)
    else if (identity.codedAxis(i))
        identity.domain.?.axes[i].ids()
    else if (identity.fields[i].bits >= @bitSizeOf(usize))
        std.math.maxInt(usize)
    else
        (@as(usize, 1) << @intCast(identity.fields[i].bits)) +| 1;
    return n;
}

fn axisSpace(metas: []const schema.FileMetaData, work: []const WorkItem, identity: *const key_pack.Plan, i: usize) ?usize {
    if (identity.codedAxis(i)) return identity.domain.?.axes[i].ids();
    const b = owner_support.footerIntBounds(metas, work, identity.keys[i]) orelse return null;
    const span: u128 = @intCast(b.hi - b.lo + 1);
    return (std.math.cast(usize, span) orelse std.math.maxInt(usize)) +| 1;
}

/// Small group or pair spaces run faster in per-group sets than a two-stage pair scatter.
/// Unknown spans keep pairs (return false).
fn pairSpaceSmall(metas: []const schema.FileMetaData, work: []const WorkItem, identity: *const key_pack.Plan) bool {
    if (identity.keys.len <= 1) return false;
    var groups: usize = 1;
    for (0..identity.keys.len - 1) |i| {
        const s = axisSpace(metas, work, identity, i) orelse return false;
        groups *|= s;
    }
    if (groups <= sets_max_groups) return true;
    const arg = axisSpace(metas, work, identity, identity.keys.len - 1) orelse return false;
    return groups *| arg <= sets_max_pairs;
}

/// A covered local key dictionary bounds the number of per-RG sets. A compact argument range makes the
/// existing sets/bitmaps a credible alternative; unknown or wide domains keep the pair owner's admission.
fn pairLocalSetWork(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    keys: []const expr_ast.Expr,
    distinct: usize,
    rows: usize,
    workers: usize,
) !?usize {
    if (!args.plain_rules or args.distinct_pairs != .auto or args.integer_records_min_rows == 0 or args.scan_all or
        !args.ndv_union or keys.len != 1 or keys[0].col_ref.expr_type != .i64 or plan.query.filter != null) return null;
    const arg = calls[distinct].arg.?.col_ref;
    if (arg.physical_type != .INT64 or arg.unsigned_64) return null;
    var range: IntegerRangeHint = .{};
    for (work) |item| range.include(&metas[item.file].row_groups.items[item.rg], &metas[item.file], arg.col_idx);
    if (!range.small(rows)) return null;
    const files = try arena.alloc(ndv.File, args.inputs.len);
    for (args.inputs, files) |input, *file| file.* = .{
        .bytes = input.plan_bytes orelse input.bytes,
        .local = !std.mem.startsWith(u8, input.name, "s3://"),
    };
    // Headers only: neither decompress nor build another union to decide whether to avoid this owner.
    const stat = try ndv.collect(gpa, arena, files, metas, keys, workers, args.max_memory, false);
    const entries = std.math.cast(usize, stat.entries orelse return null) orelse return null;
    const key_bytes: usize = 1 + if (keys[0].col_ref.physical_type == .INT32) @as(usize, 4) else 8;
    const key_table_bytes = expr_agg.GroupTable.variableEntryBytes(key_bytes, calls.len);
    // A cache-resident local group index also permits effective pair-cache coalescing. Its joint value NDV is
    // unknown: comparing worst-case owner rows with just the set objects would systematically underprice sets.
    // Keep the existing pair trial in that case; only price a table that exceeds its active workers' L2 shares here.
    const l2 = @import("../hw.zig").l2BytesPerWorkerOrDefault();
    if (entries *| key_table_bytes <= workers *| l2) return null;
    const set_bytes = key_table_bytes +| @sizeOf(expr_agg.DistinctSet);
    // Read the key/value and table pointers, then visit the local distinct values in the final set merge.
    return entries *| set_bytes +| rows *| (key_bytes + @sizeOf(u64) * 2 + @sizeOf(usize) * 2);
}

/// The compact owner's partitions. Its repeat filter thins the records before they reach the scatter, so the rows the
/// quote sized partitions from overstate what each one folds: the fan-out is the one the workers' L2 keeps resident
/// (`owner_cost.residentParts`) wherever that is the smaller. A forced count (`byte_top_partitions`) stays as asked.
fn compactParts(comptime words: usize, args: MultiAggArgs, quoted: usize) usize {
    if (args.byte_top_partitions != null) return quoted;
    const Record = @import("../owner_lanes.zig").PairImage(words).Record;
    const Block = @import("../owner_records.zig").Writer(Record, u32).Block;
    return @min(quoted, @import("../owner_cost.zig").residentParts(@sizeOf(Block)));
}

const PairQuote = struct {
    pairs: @import("../owner_cost.zig").Quote,
    groups: @import("../owner_cost.zig").Quote,
    group_records: usize,
    dense_width: usize = 0,

    // Two u32 hash slots per pair at half load. Cap only the physical scatter, never admission.
    fn capParts(q: *PairQuote, rows: usize) void {
        const l2 = @import("../hw.zig").l2BytesPerWorkerOrDefault();
        const target = std.math.divCeil(usize, rows *| (2 * @sizeOf(u32)), l2) catch return;
        const parts = std.math.ceilPowerOfTwo(usize, @max(64, target)) catch return;
        q.pairs.parts = @min(q.pairs.parts, parts);
        q.groups.parts = @min(q.groups.parts, parts);
    }
};

fn quotePairStages(
    comptime Bits: type,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    work: []const WorkItem,
    identity: *const key_pack.Plan,
    rows: usize,
    workers: usize,
) ?PairQuote {
    const cost = @import("../owner_cost.zig");
    const pq = cost.quote(Bits, &.{}, u32, rows, rows, workers, 0, args.byte_top_partitions) orelse return null;
    var null_rows: usize = 0;
    for (work) |item| {
        const rg = metas[item.file].row_groups.items[item.rg];
        const cm = rg.columns.items[identity.keys[identity.keys.len - 1].col_idx].meta_data.?;
        const n = if (cm.statistics) |st| st.null_count orelse rg.num_rows else rg.num_rows;
        if (n < 0 or n > rg.num_rows) return null;
        null_rows +|= @intCast(n);
    }
    var pair_bound: usize = rows;
    if (identity.encoding.source == .dictionary) {
        var product: u128 = 1;
        for (identity.radices) |r| product = std.math.mul(u128, product, r) catch rows;
        pair_bound = @intCast(@min(rows, product));
    }
    // A NULL presence row or one completed pair is the only possible second-stage contribution. Its duplicate
    // weight still uses the original row bound. Global DISTINCT therefore reserves by values, never rows twice.
    // Footer NULL counts are speculative: the weighted owner requests whole-attempt replay if physical records
    // exceed this quote, even when scatter tail capacity happened to accommodate them.
    const group_records = @min(rows, pair_bound +| null_rows);
    const gq = cost.quoteOwner(
        @import("../owner_distinct.zig").Pipeline(Bits).Groups,
        group_records,
        group_records,
        workers,
        0,
        args.byte_top_partitions,
        false,
    ) orelse return null;
    return .{ .pairs = pq, .groups = gq, .group_records = group_records };
}

const PairFinish = struct {
    q: PairQuery,
    a: std.mem.Allocator,
    identity: *const key_pack.Plan,
    distinct: usize,
    workers: usize,
    slots: []MergedSlot,
    n: usize,
    ledger: *core_memory.SharedBudget,
    run: record_workers.RecordRun,
    names_credit: usize,
};

fn finishPairOutput(
    comptime top: bool,
    context: PairFinish,
    view: anytype,
    output: *AggOutput,
    output_charge: *usize,
    held: *usize,
    leave_records: *bool,
) !MultiAggResult {
    const View = @TypeOf(view.*);
    const q = context.q;
    const gpa, const arena, const args, const metas = .{ q.gpa, q.arena, q.args, q.metas };
    const plan, const work, const calls, const keys, const outputs = .{ q.plan, q.work, q.calls, q.keys, q.outputs };
    const a, const identity, const distinct, const workers = .{ context.a, context.identity, context.distinct, context.workers };
    const slots, const n, const ledger, const run, const names_credit = .{ context.slots, context.n, context.ledger, context.run, context.names_credit };
    if (!args.grouped()) {
        output_charge.* = calls.len *| @sizeOf(AggOutputItem);
        for (calls) |c| output_charge.* +|= c.alias.len;
        _ = ledger.drawExact(output_charge.*) orelse {
            output_charge.* = 0;
            return error.ExceededMemoryBudget;
        };
        const items = try gpa.alloc(AggOutputItem, calls.len);
        @memset(items, .{ .alias = "", .value = .null_val });
        output.aggs = items;
        const accs = try arena.alloc(expr_agg.Accumulator, calls.len);
        for (items, calls, accs, 0..) |*item, call, *acc, ci| {
            const count: u64 = if (n == 0) 0 else @intCast((try View.integer(view, slots[0].idx, ci)).?);
            item.* = .{ .alias = try gpa.dupe(u8, call.alias), .value = .{ .i = count } };
            acc.* = .{ .count = count };
        }
        for (work) |item| freeOwnedAccumulatorStrings(gpa, item.accumulators);
        // The retained scalar output is released by the enclosing query ledger with its output.
        const finished = try countedCalls(arena, calls, distinct);
        const sources_out = try arena.alloc(?schema.SchemaElement, calls.len);
        @memset(sources_out, null);
        if (args.ledger != null) {
            held.* = workers *| (@sizeOf(Worker) +| @sizeOf(expr_agg.GroupTable));
            output_charge.* = 0;
        }
        return pairResult(args, plan, run, output.*, .{
            .accumulators = accs,
            .agg_calls = finished,
            .agg_sources = sources_out,
        });
    }
    const types = try arena.alloc(GroupColType, outputs.len);
    const key_types = try a.alloc(KeyType, keys.len);
    for (keys, key_types) |key, *ty| ty.* = keyTypeFromExpr(key);
    var key_bytes: usize = 0;
    for (outputs, types) |out, *ty| {
        ty.* = switch (out.source) {
            .key => |k| .{
                .lane = if (key_types[k] == .string) .string else .i64,
                .nullable = true,
                .source = leafSchemaElem(&metas[0], keys[k].col_ref.col_idx),
            },
            // The call's own type: a DECIMAL companion prints and writes as its DECIMAL.
            .agg => |c| GroupColType.ofAgg(calls[c], owner_support.passThroughSource(calls[c], &metas[0])),
        };
        if (out.source == .key) if (identity.domain) |d| switch (d.axes[out.source.key].values) {
            .bytes => |values| {
                var widest: usize = 0;
                for (values) |v| widest = @max(widest, v.len);
                key_bytes +|= widest;
            },
            else => {},
        };
    }
    const row_source: RowSource = .{
        .slots = slots,
        .outputs = outputs,
        .calls = calls,
        .key_types = key_types,
        .key_exprs = keys,
        .accs = &.{},
        .folded = false,
        .fixed_keys = false,
        .identity = identity,
        .owner = .{ .ctx = view, .key = View.key, .integer = View.integer, .value = View.value },
    };
    const typed = args.typed_answer and args.result_order.keys.len == 0 and args.result_order.limit == null and
        args.result_order.offset == 0 and args.result_order.having == null and args.result_order.hidden.len == 0;
    output_charge.* = answerBytesParallel(slots, types, key_types, typed, workers) +| names_credit +| n *| key_bytes;
    _ = ledger.drawExact(output_charge.*) orelse {
        output_charge.* = 0;
        return error.ExceededMemoryBudget;
    };
    const names = try gpa.alloc([]const u8, outputs.len);
    @memset(names, "");
    output.group_cols = names;
    for (outputs, names) |out, *name| name.* = try gpa.dupe(u8, out.name);
    if (typed) {
        output.typed = .{ .rows = 0, .columns = &.{} };
        try buildGroupColumns(gpa, &output.typed.?, row_source, types, workers);
    } else {
        const out_rows = try gpa.alloc([]const AggValue, n);
        @memset(out_rows, &.{});
        output.group_rows = out_rows;
        try buildGroupRows(gpa, &output.slab, row_source, out_rows, workers, null);
    }
    for (work) |item| freeOwnedAccumulatorStrings(gpa, item.accumulators);
    if (args.ledger != null) {
        held.* = workers *| (@sizeOf(Worker) +| @sizeOf(expr_agg.GroupTable));
        output_charge.* = 0; // retain the successful output credit in the query's enclosing ledger
    }
    // Keep the records and their full charge until process exit, as the ordinary table path does. A top-H
    // answer owns its copied keys and never reads these states again; all failure paths still deinitialize them.
    leave_records.* = top and args.leave_regions and !std.debug.runtime_safety;
    return pairResult(args, plan, run, output.*, .{ .accumulators = &.{}, .agg_calls = calls, .group_col_types = types });
}

/// What an admission quotes against: the query ledger's room now, or the whole budget on a private ledger.
fn room(args: MultiAggArgs) usize {
    return if (args.ledger) |l| l.available() else args.max_memory;
}

const PairQuery = struct {
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    keys: []const expr_ast.Expr,
    outputs: []const BoundOutputColumn,
    rows: usize,
    input_rows: usize,
    timings: Timings,
};

fn pairScratchBytes(comptime Bits: type, domain_bytes: usize, identity_bytes: usize, n_keys: usize, workers: usize, work_len: usize, extra_bytes: usize) usize {
    const P = @import("../owner_distinct.zig").Pipeline(Bits);
    return domain_bytes +| identity_bytes +| workers *| owner_groups.batchRows(null) *| @sizeOf(Bits) +|
        workers *| (n_keys *| @sizeOf(key_pack.Plan.Binding) +| @sizeOf(P.Sink) +|
            @sizeOf(P.Reducer) +| @sizeOf(consumer.RecordSink) +| @sizeOf(Worker) +| @sizeOf(expr_agg.GroupTable)) +|
        work_len *| (@sizeOf(P.Sink.Source) +| @sizeOf(u32)) +| extra_bytes;
}

fn pairAnswerRows(comptime top: bool, cut: ?PairCut, outputs: []const BoundOutputColumn, keys_len: usize, domain: ?*const agg_dense.Domain) usize {
    if (!top) return 0;
    const max_key = if (domain) |d| d.maxKeyBytes() else 0;
    return cut.?.k *| (outputs.len *| @sizeOf(AggValue) +| @sizeOf([]const AggValue) +|
        keys_len *| 16 +| outputs.len *| max_key) +| outputNamesBytes(outputs);
}

fn pairCompanionBytes(calls: []const expr_agg.AggCall, cut: ?PairCut, workers: usize, proj_bytes: usize, rewind_bytes: usize) usize {
    if (!needsCompanions(calls)) return 0;
    return PairCompanions.bytes(cut.?.k, calls.len, workers, false) +| proj_bytes +| rewind_bytes;
}

/// Reusable worker buffers and single-pass execution shared by single- and multi-DISTINCT pair routes.
fn PairPass(comptime Bits: type) type {
    const P = @import("../owner_distinct.zig").Pipeline(Bits);
    const G = P.Groups;
    return struct {
        const Self = @This();
        starts: []u32,
        sources: []P.Sink.Source,
        adapters: []P.Sink,
        sinks: []consumer.RecordSink,
        reducers: []P.Reducer,
        binds: []key_pack.Plan.Binding,
        pack: []Bits,
        n_keys: usize,
        pack_rows: usize,

        fn init(gpa: std.mem.Allocator, a: std.mem.Allocator, metas: []const schema.FileMetaData, work: []const WorkItem, n_keys: usize, workers: usize) !Self {
            const pack_rows = owner_groups.batchRows(null);
            const starts = try a.alloc(u32, work.len);
            if (!RecordOrdinals.fill(metas, work, starts)) return error.BadColumn;
            const sources = try a.alloc(P.Sink.Source, work.len);
            for (sources, work) |*s, item| s.* = .{ .file = item.file, .rg = item.rg };
            const binds = try gpa.alloc(key_pack.Plan.Binding, workers * n_keys);
            errdefer gpa.free(binds);
            return .{
                .starts = starts,
                .sources = sources,
                .adapters = try a.alloc(P.Sink, workers),
                .sinks = try a.alloc(consumer.RecordSink, workers),
                .reducers = try a.alloc(P.Reducer, workers),
                .binds = binds,
                .pack = try gpa.alloc(Bits, workers * pack_rows),
                .n_keys = n_keys,
                .pack_rows = pack_rows,
            };
        }

        fn deinit(ws: Self, gpa: std.mem.Allocator) void {
            gpa.free(ws.binds);
            gpa.free(ws.pack);
        }

        fn run(
            ws: Self,
            q: PairQuery,
            pa: std.mem.Allocator,
            identity: *const key_pack.Plan,
            prefix: P.Prefix,
            distinct: usize,
            workers: usize,
            quote: PairQuote,
            ledger: *core_memory.SharedBudget,
            timings: Timings,
            count_rows: bool,
            project_distinct: bool,
            rewind: bool,
            free_stages: bool,
            group_receivers: anytype,
            comptime receive_fn: anytype,
            pairs_out: *?*P.Pairs.State,
            groups_out: *?*G.State,
        ) !?record_workers.RecordRun {
            pairs_out.* = (try P.Pairs.State.init(q.gpa, ledger, q.input_rows, q.rows, workers, quote.pairs.parts)) orelse
                return if (rewind) refusedAfterFinish(q.args, workers) else null;
            groups_out.* = (try G.State.initWeighted(q.gpa, ledger, q.input_rows, q.rows, quote.group_records, workers, quote.groups.parts)) orelse
                return if (rewind) refusedAfterFinish(q.args, workers) else null;
            var refused: std.atomic.Value(bool) = .init(false);
            for (ws.adapters, ws.sinks, ws.reducers, pairs_out.*.?.locals, groups_out.*.?.locals, 0..) |*s, *sink, *r, *pl, *gl, w| {
                s.* = .{
                    .pairs = pl,
                    .groups = gl,
                    .identity = identity,
                    .prefix = prefix,
                    .sources = ws.sources,
                    .bindings = ws.binds[w * ws.n_keys ..][0..ws.n_keys],
                    .pack_buffer = ws.pack[w * ws.pack_rows ..][0..ws.pack_rows],
                    .refused = &refused,
                };
                sink.* = .{ .selected = .{ .ctx = s, .startFn = P.Sink.startErased, .batchFn = P.Sink.batchErased } };
                r.* = .{ .local = gl, .prefix = prefix, .count_rows = count_rows };
            }
            var pass_args = q.args;
            if (rewind) try @import("input_rewind.zig").rewindInputs(pa, &pass_args) else if (q.args.taken) |taken| taken.insert(.integer_records);
            const pair_keys = try pa.alloc(expr_ast.Expr, identity.keys.len);
            for (pair_keys, identity.keys) |*k, ref| k.* = .{ .col_ref = ref };
            const pass_work = if (project_distinct) blk: {
                const columns = try q.plan.forCalls(pa, q.calls[distinct..][0..1]);
                const projected = try pa.dupe(WorkItem, q.work);
                for (projected) |*item| item.columns = columns;
                break :blk projected;
            } else q.work;
            const pass_run = runRecordWorkers(q.gpa, q.arena, pass_args, q.metas, q.plan, pass_work, q.calls, pair_keys, ws.sinks, ws.starts, q.outputs, timings) catch |e| {
                if (refused.load(.monotonic)) if (q.args.taken) |taken| taken.remove(.decode_memory);
                return e;
            };
            const span = profile.Span.begin(profile.threadOf(q.args.profiler, .main));
            if (Bits == u64 and quote.dense_width != 0)
                try P.Dense.finish(pairs_out.*.?, ws.reducers, quote.dense_width, quote.pairs.finish)
            else
                try pairs_out.*.?.finish(ws.reducers, P.Reducer.receive);
            if (free_stages) {
                pairs_out.*.?.deinit();
                pairs_out.* = null;
            }
            try groups_out.*.?.finish(group_receivers, receive_fn);
            if (free_stages) {
                groups_out.*.?.deinit();
                groups_out.* = null;
            }
            span.end(.merge, profile.args(.{quote.groups.parts}));
            return pass_run;
        }
    };
}

fn pairAnswerBits(comptime Bits: type, comptime top: bool, q: PairQuery, identity: *const key_pack.Plan, distinct: usize, wanted: usize, cut: ?PairCut, comptime explain_only: bool) !if (explain_only) ?RecordAdmission else ?MultiAggResult {
    const gpa, const arena, const args, const metas = .{ q.gpa, q.arena, q.args, q.metas };
    const plan, const work, const calls, const keys, const outputs = .{ q.plan, q.work, q.calls, q.keys, q.outputs };
    const rows, const timings = .{ q.rows, q.timings };
    const P = @import("../owner_distinct.zig").Pipeline(Bits);
    const G = P.Groups;
    const F = @import("../owner_result.zig").Full(G.Group);
    const Rank = PairRank(G.Group, Bits);
    const T = @import("../owner_result.zig").Top(G.Group, Rank, Rank.worse);
    const prefix = try P.Prefix.init(identity);
    var workers = wanted;
    var quote = quotePairStages(Bits, args, metas, work, identity, rows, workers) orelse return null;
    if (top and cut.?.count != null and args.plain_rules and args.distinct_pairs == .auto and
        args.integer_records_min_rows != 0)
    {
        // Ask the existing admission, including its compression/range, schema, top-H and memory checks. This
        // prices a real alternative, not a raw integer plan that cannot execute this query.
        var legacy_args = args;
        if (try inlineIntegerAnswer(gpa, arena, &legacy_args, metas, plan, work, calls, keys, outputs, workers, timings, .{ .refined = null }, true)) |legacy| {
            if (legacy.layout == .integer_distinct_top_h) {
                const O = owner_groups.IntSumTop;
                // One key-owner reduction sorts its complete (key,value) records and counts directly into H.
                // The packed route materializes pair groups and then reduces them by group a second time.
                const legacy_work = rows *| (@sizeOf(O.Record) + @sizeOf(O.Group) + @sizeOf(u64)) +|
                    workers *| cut.?.k *| @sizeOf(O.Group);
                const pair_work = quote.pairs.work +| quote.groups.work +| workers *| cut.?.k *| @sizeOf(G.Group);
                if (legacy_work <= pair_work) {
                    if (!explain_only) if (args.taken) |taken| taken.insert(.plain_rule);
                    return null;
                }
            }
        }
    }
    if (try pairLocalSetWork(gpa, arena, args, metas, plan, work, calls, keys, distinct, rows, workers)) |sets| {
        if (sets <= quote.pairs.work +| quote.groups.work) {
            if (!explain_only) if (args.taken) |taken| taken.insert(.plain_rule);
            return null;
        }
    }
    if (args.plain_rules and args.distinct_pairs == .auto and args.integer_records_min_rows != 0 and
        !args.scan_all and identity.coded != 0 and pairSpaceSmall(metas, work, identity))
    {
        if (!explain_only) if (args.taken) |taken| taken.insert(.plain_rule);
        return null;
    }
    const order = args.result_order;
    const single = top and calls.len == 1 and keys.len == 1 and order.having == null and order.hidden.len == 0;
    // Even at maximum parallelism sweep at most one cell per input row. Compare the mask before adding one.
    const dense = Bits == u64 and single and !args.filtered() and identity.encoding.source == .raw and
        identity.coded == 0 and prefix == .mask and prefix.mask < rows / owner_groups.max_workers and
        order.keys[0].descending and outputs[order.keys[0].column].source == .agg and
        (order.keys.len == 1 or (order.keys.len == 2 and outputs[order.keys[1].column].source == .key));
    const domain_bytes = if (identity.domain) |d| d.bytes else 0;
    const proj_bytes = work.len *| @sizeOf(WorkItem) +| 3 *| plan.columns.read.len;
    const extra_bytes = if (needsCompanions(calls)) proj_bytes else 0;
    const rewind_bytes = args.inputs.len *| @sizeOf(scan_types.Input);
    const answer_rows = pairAnswerRows(top, cut, outputs, keys.len, identity.domain);
    var avail = room(args);
    // The quote grows with the workers (a stack, a cache and a tail block per partition each, W heaps, W pack buffers):
    // fund as many as fit, halving, so whether this owner admits is the one-worker quote's question at every -j.
    const Memory = struct { scratch: usize, peak: usize, free_stages: bool };
    const memory: Memory = while (true) {
        const pq, const gq = .{ quote.pairs, quote.groups };
        const result_credit = if (top) T.bytes(workers, cut.?.k) else F.bytes(workers, gq.parts);
        const scratch = pairScratchBytes(Bits, domain_bytes, identity.retainedBytes(), identity.keys.len, workers, work.len, extra_bytes);
        const companion_bytes = pairCompanionBytes(calls, cut, workers, proj_bytes, rewind_bytes);
        const retained = if (top) 0 else @min(quote.group_records, keyDomain(identity)) *| @sizeOf(G.Group);
        const answer = if (top)
            cut.?.k *| @sizeOf(MergedSlot) +| @max(slot_sort.scratchBytes(cut.?.k, workers), answer_rows)
        else
            0;
        const fixed = scratch +| result_credit +| companion_bytes;
        const kept = fixed +| pq.records +| gq.records +| @max(pq.finish, gq.finish +| retained, answer);
        const freed = fixed +| @max(pq.records +| gq.records +| pq.finish, gq.records +| gq.finish +| retained, answer);
        if (workers == wanted and args.compact_pairs and single and cut.?.count != null) {
            if (@import("../owner_distinct.zig").CompactGeometry.plan(identity)) |geometry| {
                const swap: ?CompactSubstitute = if (dense) .{ .freed = freed, .limit = &avail } else null;
                inline for ([_]usize{ 2, 3 }) |words| if ((words == 2) == (geometry.bits <= 64)) {
                    const parts = compactParts(words, args, quote.pairs.parts);
                    if (try compactPairAnswer(words, q, identity, workers, cut.?.count.?, geometry, parts, explain_only, swap)) |compact| return compact;
                };
            }
        }
        const free_stages = !top or kept > avail;
        const peak = if (free_stages) freed else kept;
        if (peak <= avail) break .{ .scratch = scratch, .peak = peak, .free_stages = free_stages };
        if (workers == 1) return null;
        workers = (workers + 1) / 2;
        quote = quotePairStages(Bits, args, metas, work, identity, rows, workers) orelse return null;
    };
    if (explain_only) return .{ .layout = .pair_distinct, .reservation = memory.peak, .workers = workers };
    if (dense) {
        quote.dense_width = @intCast(prefix.mask + 1);
        if (args.byte_top_partitions == null) quote.capParts(rows);
    }
    const gq = quote.groups;
    const scratch, const free_stages = .{ memory.scratch, memory.free_stages };
    var private_ledger: core_memory.SharedBudget = .{ .limit = args.max_memory };
    const ledger = args.ledger orelse &private_ledger;
    _ = ledger.drawExact(scratch) orelse return null;
    var held: usize = 0;
    defer ledger.release(scratch - held);
    var rank_failed: std.atomic.Value(bool) = .init(false);
    const result = if (top)
        T.init(gpa, ledger, workers, cut.?.k, .init(args.result_order.keys, outputs, (&distinct)[0..1], identity, &rank_failed))
    else
        F.init(gpa, ledger, workers, gq.parts);
    var receiver = result catch |e| return if (e == error.ExceededMemoryBudget) null else e;
    defer receiver.deinit();
    var temporary = std.heap.ArenaAllocator.init(gpa);
    defer temporary.deinit();
    const a = temporary.allocator();
    const pass = try PairPass(Bits).init(gpa, a, metas, work, identity.keys.len, workers);
    defer pass.deinit(gpa);
    var pairs: ?*P.Pairs.State = null;
    defer if (pairs) |s| s.deinit();
    var groups: ?*G.State = null;
    defer if (groups) |s| s.deinit();
    const run = (try pass.run(q, a, identity, prefix, distinct, workers, quote, ledger, timings, calls.len > 1, needsCompanions(calls), false, free_stages, receiver.receivers, if (top) T.Receiver.receive else F.Receiver.receive, &pairs, &groups)) orelse return null;
    if (rank_failed.load(.monotonic)) return error.BadGroupKey;
    const top_groups = if (top) receiver.finish() else &.{};
    var leave_records = false;
    defer if (leave_records) {
        pairs = null; // left with their charge for process exit, as the ordinary table path does
        groups = null;
    };
    return try finishPairGroups(G.Group, top, q, a, identity, (&distinct)[0..1], workers, pass.starts, top_groups, if (top) null else receiver, ledger, run, &held, &leave_records);
}

fn finishPairGroups(comptime Group: type, comptime top: bool, q: PairQuery, a: std.mem.Allocator, identity: *const key_pack.Plan, distincts: []const usize, workers: usize, starts: []const u32, top_groups: []const Group, full: ?*@import("../owner_result.zig").Full(Group), ledger: *core_memory.SharedBudget, run: record_workers.RecordRun, held: *usize, leave_records: *bool) !MultiAggResult {
    const gpa, const args, const metas = .{ q.gpa, q.args, q.metas };
    const plan, const work, const calls, const keys, const outputs = .{ q.plan, q.work, q.calls, q.keys, q.outputs };
    const F = @import("../owner_result.zig").Full(Group);
    const n = if (top) top_groups.len else full.?.count();
    // What follows the finishes draws from the ledger, exactly: one slot a group, the sort's scratch, the companions.
    var companion_charge: core_memory.Charged = .{ .child = gpa, .budget = ledger };
    const lists = companion_charge.allocator();
    const slots = lists.alloc(MergedSlot, n) catch |e| return refusedAfterLists(&companion_charge, args, workers, e);
    defer lists.free(slots);
    if (top) {
        for (top_groups, slots, 0..) |g, *s, i| s.* = .{ .key = &.{}, .first = g.first, .idx = i };
    } else full.?.fill(MergedSlot, slots, struct {
        fn make(g: Group, index: u64) MergedSlot {
            return .{ .key = &.{}, .first = g.first, .idx = @intCast(index) };
        }
    }.make) catch |e| return refusedAfterLists(&companion_charge, args, workers, e);
    if (!args.unordered)
        sortSlotsByFirst(lists, slots, workers) catch |e| return refusedAfterLists(&companion_charge, args, workers, e);
    var companion_arena = std.heap.ArenaAllocator.init(lists);
    defer companion_arena.deinit();
    const ca = companion_arena.allocator();
    var companion: ?PairCompanions = null;
    if (needsCompanions(calls)) {
        const group_keys = try ca.alloc(u128, slots.len);
        for (slots, group_keys) |slot, *key| key.* = if (top) top_groups[slot.idx].key else full.?.at(slot.idx).key;
        companion = PairCompanions.init(ca, lists, identity, group_keys, calls, workers, false) catch |e| {
            if (e == error.OutOfMemory and companion_charge.refused.load(.monotonic)) return refusedAfterFinish(args, workers);
            return e;
        };
        companion.?.run(gpa, args, metas, plan, work, keys, starts, outputs, run.timings, ledger) catch |e| {
            if (e == error.OutOfMemory and companion_charge.refused.load(.monotonic)) return refusedAfterFinish(args, workers);
            if (e == error.ExceededMemoryBudget) return refusedAfterFinish(args, workers);
            return e;
        };
    }
    const View = struct {
        groups: []const Group,
        full: ?*F,
        distincts: []const usize,
        companion: ?*const PairCompanions,
        calls: []const expr_agg.AggCall,
        fn at(v: *const @This(), i: usize) *const Group {
            return if (v.full) |f| f.at(i) else &v.groups[i];
        }
        fn key(ctx: *const anyopaque, i: usize) u128 {
            const v: *const @This() = @ptrCast(@alignCast(ctx));
            return v.at(i).key;
        }
        fn distinctPass(v: *const @This(), call: usize) ?usize {
            for (v.distincts, 0..) |di, pass| if (call == di) return pass;
            return null;
        }
        fn integer(ctx: *const anyopaque, i: usize, call: usize) anyerror!?i128 {
            const v: *const @This() = @ptrCast(@alignCast(ctx));
            if (v.distinctPass(call)) |pass| return v.at(i).distinctCount(pass);
            if (v.companion) |c| return switch (c.accumulator(v.at(i).key, call)) {
                .count => |number| number,
                .sum_i, .min_i, .max_i => |number| number,
                else => error.BadAggArg,
            };
            return v.at(i).weight;
        }
        fn value(ctx: *const anyopaque, allocator: std.mem.Allocator, i: usize, call: usize) anyerror!AggValue {
            const v: *const @This() = @ptrCast(@alignCast(ctx));
            if (v.distinctPass(call) == null) if (v.companion) |c|
                return @import("materialize.zig").materializeOne(allocator, v.calls[call], c.accumulator(v.at(i).key, call));
            return .{ .i = (try integer(ctx, i, call)).? };
        }
    };
    const view: View = .{ .groups = top_groups, .full = full, .distincts = distincts, .companion = if (companion) |*c| c else null, .calls = calls };
    var output: AggOutput = .{};
    errdefer output.deinit(gpa);
    const names_credit = outputNamesBytes(outputs);
    var output_charge: usize = 0;
    defer ledger.release(output_charge);
    return finishPairOutput(top, .{
        .q = q,
        .a = a,
        .identity = identity,
        .distinct = distincts[0],
        .workers = workers,
        .slots = slots,
        .n = slots.len,
        .ledger = ledger,
        .run = run,
        .names_credit = names_credit,
    }, &view, &output, &output_charge, held, leave_records) catch |e| {
        if (e == error.ExceededMemoryBudget) return refusedAfterFinish(args, workers);
        return e;
    };
}

fn pairAnswerMulti(comptime Bits: type, comptime top: bool, q: PairQuery, basis: *const owner_support.PairKeyBasis, identities: []const key_pack.Plan, distincts: []const usize, domain_bytes: usize, wanted: usize, cut: ?PairCut, comptime explain_only: bool) !if (explain_only) ?RecordAdmission else ?MultiAggResult {
    const gpa, const args, const metas = .{ q.gpa, q.args, q.metas };
    const plan, const work, const calls, const keys, const outputs = .{ q.plan, q.work, q.calls, q.keys, q.outputs };
    const rows, const timings = .{ q.rows, q.timings };
    const owner_distinct = @import("../owner_distinct.zig");
    const P = owner_distinct.Pipeline(Bits);
    const G = P.Groups;
    const MultiGroup = owner_distinct.MultiGroup(Bits);
    const Multi = owner_distinct.MultiCount(Bits);
    const Rank = PairRank(MultiGroup, Bits);
    const T = @import("../owner_result.zig").Top(MultiGroup, Rank, Rank.worse);
    var prefixes: [owner_distinct.max_multi_distinct]P.Prefix = undefined;
    var identity_bytes: usize = 0;
    for (identities, 0..) |*id, d| {
        prefixes[d] = try P.Prefix.init(id);
        identity_bytes +|= id.retainedBytes();
    }
    var workers = wanted;
    // All W9b passes are .raw (pair_bound == rows, group_records == rows), so one quote applies to every pass
    // and pins group_parts identically across passes.
    var quote = quotePairStages(Bits, args, metas, work, &identities[0], rows, workers) orelse return null;
    const proj_bytes = work.len *| @sizeOf(WorkItem) +| 3 *| plan.columns.read.len;
    const rewind_bytes = args.inputs.len *| @sizeOf(scan_types.Input);
    const answer_rows = pairAnswerRows(top, cut, outputs, keys.len, if (basis.domain) |*d| d else null);
    const avail = room(args);
    const memory = while (true) {
        const pq, const gq = .{ quote.pairs, quote.groups };
        const scratch = pairScratchBytes(Bits, domain_bytes, identity_bytes, identities[0].keys.len, workers, work.len, proj_bytes +| rewind_bytes);
        const companion_bytes = pairCompanionBytes(calls, cut, workers, proj_bytes, rewind_bytes);
        const multi_meta = @import("../owner_result.zig").Full(MultiGroup).bytes(workers, gq.parts);
        const retained = @min(quote.group_records, keyDomain(&identities[0])) *| @sizeOf(MultiGroup);
        const pass_peak = @max(pq.records +| gq.records +| pq.finish, gq.records +| gq.finish);
        const answer = if (top) cut.?.k *| @sizeOf(MergedSlot) +| @max(slot_sort.scratchBytes(cut.?.k, workers), answer_rows) else 0;
        // On a cut, MultiCount is freed right after serial Top finishes, before companions and output draw.
        const peak = if (top)
            scratch +| @max(multi_meta +| retained +| @max(pass_peak, T.bytes(1, cut.?.k)), T.bytes(1, cut.?.k) +| companion_bytes +| answer)
        else
            scratch +| multi_meta +| retained +| pass_peak;
        if (peak <= avail) break .{ .scratch = scratch, .peak = peak };
        if (workers == 1) return null;
        workers = (workers + 1) / 2;
        quote = quotePairStages(Bits, args, metas, work, &identities[0], rows, workers) orelse return null;
    };
    const group_parts, const scratch = .{ quote.groups.parts, memory.scratch };
    if (explain_only) return .{ .layout = .pair_distinct, .reservation = memory.peak, .workers = workers };
    var private_ledger: core_memory.SharedBudget = .{ .limit = args.max_memory };
    const ledger = args.ledger orelse &private_ledger;
    _ = ledger.drawExact(scratch) orelse return null;
    var held: usize = 0;
    defer ledger.release(scratch - held);
    var multi: ?Multi = Multi.init(gpa, ledger, workers, group_parts) catch |e| return if (e == error.ExceededMemoryBudget) null else e;
    defer if (multi) |*m| m.deinit();
    var temporary = std.heap.ArenaAllocator.init(gpa);
    defer temporary.deinit();
    const a = temporary.allocator();
    const pass = try PairPass(Bits).init(gpa, a, metas, work, identities[0].keys.len, workers);
    defer pass.deinit(gpa);
    var pass_arena = std.heap.ArenaAllocator.init(gpa);
    defer pass_arena.deinit();
    var run: record_workers.RecordRun = .{ .timings = timings };
    for (0..identities.len) |d| {
        _ = pass_arena.reset(.free_all);
        const multi_recs = multi.?.beginPass(d);
        var pairs: ?*P.Pairs.State = null;
        defer if (pairs) |s| s.deinit();
        var groups: ?*G.State = null;
        defer if (groups) |s| s.deinit();
        const prev_wall = run.timings.decode_wall_ns;
        const pass_run = (try pass.run(q, pass_arena.allocator(), &identities[d], prefixes[d], distincts[d], workers, quote, ledger, if (d == 0) timings else run.timings, true, true, d > 0, true, multi_recs, Multi.Receiver.receive, &pairs, &groups)) orelse return null;
        if (d == 0) run = pass_run else {
            run.timings = pass_run.timings;
            run.timings.decode_wall_ns +|= prev_wall;
        }
        try multi.?.finishPass();
    }
    var rank_failed: std.atomic.Value(bool) = .init(false);
    var top_state: ?T = null;
    defer if (top_state) |*ts| ts.deinit();
    var top_groups: []const MultiGroup = &.{};
    if (top) {
        top_state = T.init(gpa, ledger, 1, cut.?.k, Rank.init(args.result_order.keys, outputs, distincts, &identities[0], &rank_failed)) catch |e| return if (e == error.ExceededMemoryBudget) refusedAfterFinish(args, workers) else e;
        for (multi.?.full.pieces) |piece| try top_state.?.receivers[0].receive(0, piece.groups);
        if (rank_failed.load(.monotonic)) return error.BadGroupKey;
        top_groups = top_state.?.finish();
        // Free MultiCount before slots, companions, and output draw against the cut's quote.
        multi.?.deinit();
        multi = null;
    }
    var leave_records = false;
    return try finishPairGroups(MultiGroup, top, q, a, &identities[0], distincts, workers, pass.starts, top_groups, if (top) null else multi.?.full, ledger, run, &held, &leave_records);
}

/// What follows the finishes (the fill, companions, the answer's rows) is drawn beside what `workers` still hold, and
/// one worker holds least: on several, such a refusal runs the owner again on one (`narrowed`), as a refused decode does.
fn refusedAfterFinish(args: MultiAggArgs, workers: usize) error{ExceededMemoryBudget} {
    if (workers > 1) if (args.taken) |taken| taken.insert(.decode_memory);
    return error.ExceededMemoryBudget;
}

/// `err` from a draw on `lists`, the charged allocator after the finishes: its refusal is `refusedAfterFinish`'s.
fn refusedAfterLists(
    lists: *const core_memory.Charged,
    args: MultiAggArgs,
    workers: usize,
    err: anytype,
) @TypeOf(lists.refusal(err)) {
    const e = lists.refusal(err);
    return if (e == error.ExceededMemoryBudget) refusedAfterFinish(args, workers) else e;
}

/// A LIMIT the pair owner cuts as it folds its groups: every ORDER BY key is a plain group key, count(*) or the
/// distinct count. `count` is the single descending count the legacy, compact and companion owners also take.
const PairCut = struct { k: usize, count: ?CountCut };

fn pairCut(
    outputs: []const BoundOutputColumn,
    calls: []const expr_agg.AggCall,
    distincts: []const usize,
    order: expr_ast.ResultOrder,
) ?PairCut {
    const limit = order.limit orelse return null;
    if (order.keys.len == 0 or order.keys.len > max_order_keys) return null;
    for (order.keys) |ok| {
        if (ok.column >= outputs.len or outputs[ok.column].derived != null) return null;
        switch (outputs[ok.column].source) {
            .key => {},
            .agg => |ai| if (calls[ai].func != .count_distinct and (calls[ai].func != .count or calls[ai].arg != null)) return null,
        }
    }
    const k = std.math.cast(usize, order.offset +| limit) orelse return null;
    // LIMIT 0 keeps one group, never every group: the answer's own LIMIT drops it. No count route takes k = 0.
    return .{ .k = @max(k, 1), .count = if (k == 0 or distincts.len > 1) null else countCut(outputs, calls, order) };
}

/// The answer's ORDER BY over the pair owner's final groups (count(*) is the weight, distinct counts `distinctCount(d)`,
/// keys decoded from the identity), ties by first appearance as its stable sort breaks them; the losing group first,
/// as `owner_result.Top` keeps them. HAVING and NULLS FIRST reach the scan without a LIMIT (`ResultProgram.cutOrder`).
fn PairRank(comptime Group: type, comptime Bits: type) type {
    return struct {
        const Rank = @This();
        /// What each ORDER BY key reads of a group, resolved once.
        const Column = union(enum) { distinct: usize, weight, key: usize };
        keys: []const expr_ast.OrderKey,
        columns: [max_order_keys]Column = undefined,
        identity: *const key_pack.Plan,
        /// A key the identity cannot decode; the caller refuses the answer after the finish.
        failed: *std.atomic.Value(bool),

        /// `pairCut` admitted `keys`: each a plain group key, count(*) or a distinct count.
        pub fn init(
            keys: []const expr_ast.OrderKey,
            outputs: []const BoundOutputColumn,
            distincts: []const usize,
            identity: *const key_pack.Plan,
            failed: *std.atomic.Value(bool),
        ) Rank {
            var r: Rank = .{ .keys = keys, .identity = identity, .failed = failed };
            for (keys, r.columns[0..keys.len]) |ok, *c| c.* = switch (outputs[ok.column].source) {
                .agg => |ai| blk: {
                    for (distincts, 0..) |di, pass| if (ai == di) break :blk .{ .distinct = pass };
                    break :blk .weight;
                },
                .key => |ki| .{ .key = ki },
            };
            return r;
        }

        fn keyValue(r: Rank, g: Group, axis: usize) AggValue {
            return switch (r.identity.keyValueAs(Bits, g.key, axis) catch {
                r.failed.store(true, .monotonic);
                return .null_val;
            }) {
                .null_val => .null_val,
                .i => |i| .{ .i = i },
                .s => |bytes| .{ .s = bytes },
            };
        }

        pub fn worse(r: Rank, a: Group, b: Group) std.math.Order {
            const ord = for (r.keys, r.columns[0..r.keys.len]) |ok, c| {
                const o = switch (c) {
                    .distinct => |pass| std.math.order(a.distinctCount(pass), b.distinctCount(pass)),
                    .weight => std.math.order(a.weight, b.weight),
                    .key => |axis| key: {
                        const x = r.keyValue(a, axis);
                        const y = r.keyValue(b, axis);
                        if (x == .i and y == .i) break :key std.math.order(x.i, y.i);
                        // NULLs and strings take the answer's value order, its direction and NULL placement included.
                        const o = output_values.orderByKey(x, y, ok);
                        if (o != .eq) break o;
                        continue;
                    },
                };
                const directed = if (ok.descending) o.invert() else o;
                if (directed != .eq) break directed;
            } else .eq;
            return top_n.worstFirst(ord, std.math.order(a.first, b.first));
        }
    };
}

pub fn countedCalls(arena: std.mem.Allocator, calls: []const expr_agg.AggCall, i: usize) ![]const expr_agg.AggCall {
    std.debug.assert(calls[i].func == .count_distinct);
    const out = try arena.dupe(expr_agg.AggCall, calls);
    out[i].func = .count;
    return out;
}

fn needsCompanions(calls: []const expr_agg.AggCall) bool {
    for (calls) |call| if (call.func != .count_distinct and (call.func != .count or call.arg != null)) return true;
    return false;
}

/// A plain call the retained-group pass folds: count(x), or sum/min/max/avg over an INT32/INT64 lane, integers
/// and DECIMALs of up to 18 digits alike. Exact arithmetic only: the workers' partial states merge in any order.
fn pairCompanion(call: expr_agg.AggCall) bool {
    const arg = call.arg orelse return call.func == .count and call.result == .i64;
    if (arg != .col_ref) return false;
    if (call.func == .count) return call.result == .i64;
    const c = arg.col_ref;
    if ((c.physical_type != .INT32 and c.physical_type != .INT64) or c.unsigned_64) return false;
    return switch (call.func) {
        .sum, .min, .max => call.result == .i64 or call.result == .dec,
        .avg => call.result == .avg_f64 or call.result == .avg_dec,
        else => false,
    };
}

/// Row `row` of a DECIMAL column's unscaled integers. The record scan decodes them beside the f64 view
/// (`decimal.decodeColumnExact`), entry for entry with the dictionary when the rows are coded.
fn exactValue(col: @import("../filter/eval.zig").Batch.Column, row: usize) error{BadColumn}!i128 {
    switch (col) {
        inline .f64, .i32, .i64 => |lane| {
            const exact, const at = if (lane.codes) |codes| .{ lane.dict_unscaled, codes[row] } else .{ lane.unscaled, row };
            const values = exact orelse return error.BadColumn;
            return switch (values) {
                inline else => |v| if (at < v.len) v[at] else error.BadColumn,
            };
        },
        else => return error.BadColumn,
    }
}

/// The cut is final before this pass: only retained groups need plain payload state.
const PairCompanions = struct {
    a: std.mem.Allocator,
    batch_allocator: std.mem.Allocator,
    identity: key_pack.Plan,
    index: std.AutoHashMap(u128, u32),
    calls: []expr_agg.AggCall,
    states: []expr_agg.Accumulator,
    workers: usize,
    firsts: []std.atomic.Value(u32) = &.{},

    fn bytes(groups: usize, calls: usize, workers: usize, ordinals: bool) usize {
        // Hash capacity is a power of two with spare load; four slots per retained key is an upper bound.
        return @sizeOf(PairCompanions) +| 128 +| groups *| 4 *| (@sizeOf(u128) +| @sizeOf(u32) +| 1) +|
            calls *| @sizeOf(expr_agg.AggCall) +| (if (ordinals) groups *| @sizeOf(std.atomic.Value(u32)) else workers *| groups *| calls *| @sizeOf(expr_agg.Accumulator)) +|
            workers *| (@sizeOf(Sink) +| @sizeOf(consumer.RecordSink) +| @sizeOf(Worker) +| @sizeOf(expr_agg.GroupTable));
    }

    fn init(a: std.mem.Allocator, batch_allocator: std.mem.Allocator, identity: *const key_pack.Plan, keys: []const u128, calls: []const expr_agg.AggCall, workers: usize, ordinals: bool) !PairCompanions {
        var group_identity = identity.*;
        group_identity.keys = identity.keys[0 .. identity.keys.len - 1];
        if (identity.fields.len != 0) group_identity.fields = identity.fields[0 .. identity.fields.len - 1];
        if (identity.radices.len != 0) group_identity.radices = identity.radices[0 .. identity.radices.len - 1];
        if (group_identity.keys.len < 64)
            group_identity.coded &= (@as(u64, 1) << @intCast(group_identity.keys.len)) - 1;
        var index = std.AutoHashMap(u128, u32).init(a);
        // One table, sized once: growing it in the arena would leave every outgrown one behind, past `bytes`.
        try index.ensureTotalCapacity(@intCast(keys.len));
        for (keys, 0..) |key, i| index.putAssumeCapacity(key, @intCast(i));
        const plain = try a.dupe(expr_agg.AggCall, calls);
        for (plain) |*call| if (call.func == .count_distinct) {
            call.func = .count;
            call.arg = null;
        };
        const states = try a.alloc(expr_agg.Accumulator, if (ordinals) 0 else workers * keys.len * calls.len);
        for (states, 0..) |*state, i| state.* = .init(plain[i % plain.len]);
        const firsts = try a.alloc(std.atomic.Value(u32), if (ordinals) keys.len else 0);
        for (firsts) |*first| first.* = .init(std.math.maxInt(u32));
        return .{ .a = a, .batch_allocator = batch_allocator, .identity = group_identity, .index = index, .calls = plain, .states = states, .workers = workers, .firsts = firsts };
    }

    fn accumulator(c: *const PairCompanions, key: u128, call: usize) expr_agg.Accumulator {
        return c.states[c.index.get(key).? * c.calls.len + call];
    }

    fn prefixMayImprove(c: *const PairCompanions, base: u64) bool {
        for (c.firsts) |first| if (first.load(.monotonic) > base) return true;
        return false;
    }

    fn firstRow(c: *PairCompanions, id: usize, ordinal: u32, contiguous: bool) bool {
        _ = c.firsts[id].fetchMin(ordinal, .monotonic);
        if (!contiguous) return false;
        // Gathered rows may arrive out of source order. Only a contiguous suffix proves no later row is earlier.
        return !c.prefixMayImprove(ordinal);
    }

    const Sink = struct {
        pass: *PairCompanions,
        states: []expr_agg.Accumulator,
        sources: []const WorkItem,
        item: usize = 0,
        fn start(ctx: *anyopaque, _: u64, item: usize) void {
            const s: *Sink = @ptrCast(@alignCast(ctx));
            s.item = item;
        }
        fn batch(ctx: *anyopaque, source: consumer.SelectedBatch, lookup: []const ?usize) anyerror!void {
            const s: *Sink = @ptrCast(@alignCast(ctx));
            try source.validate();
            if (s.pass.firsts.len != 0 and !s.pass.prefixMayImprove(source.input_base)) return;
            var temporary = std.heap.ArenaAllocator.init(s.pass.batch_allocator);
            defer temporary.deinit();
            const a = temporary.allocator();
            const at = s.sources[s.item];
            const bound = (try s.pass.identity.bind(a, source, lookup, at.file, at.rg)) orelse
                return error.ExceededMemoryBudget;
            for (0..source.batch.num_rows) |row| {
                if (source.selected) |selection| if (!selection.isActive(row)) continue;
                const key = try bound.packAs(u128, row);
                const id = s.pass.index.get(key) orelse continue;
                if (s.pass.firsts.len != 0) {
                    const first = std.math.cast(u32, try source.ordinal(row)) orelse return error.BadColumn;
                    if (s.pass.firstRow(id, first, source.input_rows == null)) return;
                    continue;
                }
                for (s.pass.calls, s.states[id * s.pass.calls.len ..][0..s.pass.calls.len]) |call, *state| {
                    if (call.arg == null) {
                        state.count += 1;
                        continue;
                    }
                    const ref = call.arg.?.col_ref;
                    const pos = lookup[ref.col_idx] orelse return error.BadColumn;
                    const col = source.batch.cols[pos];
                    const ni = col.nullInfo();
                    if (ni.def_levels) |levels| if (levels[row] < ni.max_def) continue;
                    if (call.func == .count) {
                        state.count += 1;
                        continue;
                    }
                    const value: i128 = if (ref.expr_type == .dec) try exactValue(col, row) else switch (col) {
                        inline .i32, .i64 => |lane| value: {
                            const index = if (lane.codes) |codes| codes[row] else row;
                            const values = if (lane.codes != null) lane.dict else lane.values;
                            if (index >= values.len) return error.BadColumn;
                            const v: i64 = values[index];
                            break :value if (ref.unsigned_32) @as(u32, @truncate(@as(u64, @bitCast(v)))) else v;
                        },
                        else => return error.BadColumn,
                    };
                    switch (state.*) {
                        .sum_i => |*sum| sum.* = (sum.* orelse 0) + value,
                        .min_i, .min_d => |*minimum| minimum.* = if (minimum.*) |v| @min(v, value) else value,
                        .max_i, .max_d => |*maximum| maximum.* = if (maximum.*) |v| @max(v, value) else value,
                        .avg => |*avg| avg.addInt(value),
                        .sum_d, .avg_d => |*sum| sum.add(value, 1),
                        else => return error.BadAggArg,
                    }
                }
            }
        }
    };

    fn run(c: *PairCompanions, gpa: std.mem.Allocator, args: MultiAggArgs, metas: []const schema.FileMetaData, plan: *const agg_plan.Plan, work: []const WorkItem, keys: []const expr_ast.Expr, starts: []const u32, outputs: []const BoundOutputColumn, timings: Timings, ledger: *core_memory.SharedBudget) !void {
        _ = ledger;
        // Rescan metadata dies with this pass, including on a later output refusal in the caller.
        var scratch = std.heap.ArenaAllocator.init(c.batch_allocator);
        defer scratch.deinit();
        const a = scratch.allocator();
        const adapters = try a.alloc(Sink, c.workers);
        const sinks = try a.alloc(consumer.RecordSink, c.workers);
        const stride = if (c.firsts.len == 0) c.index.count() * c.calls.len else 0;
        for (adapters, sinks, 0..) |*adapter, *sink, i| {
            adapter.* = .{ .pass = c, .states = c.states[i * stride ..][0..stride], .sources = work };
            sink.* = .{ .selected = .{ .ctx = adapter, .startFn = Sink.start, .batchFn = Sink.batch } };
        }
        var rescan = args;
        try @import("input_rewind.zig").rewindInputs(a, &rescan);
        const columns = try plan.forCalls(a, c.calls);
        const rescan_work = try a.dupe(WorkItem, work);
        for (rescan_work) |*item| item.columns = columns;
        _ = try runRecordWorkers(gpa, a, rescan, metas, plan, rescan_work, c.calls, keys, sinks, starts, outputs, timings);
        for (1..c.workers) |w| for (c.states[0..stride], c.states[w * stride ..][0..stride]) |*dst, src|
            try dst.merge(src, c.a);
    }
};

const CompactSubstitute = struct { freed: usize, limit: *usize };

fn compactPairAnswer(
    comptime words: usize,
    q: PairQuery,
    identity: *const key_pack.Plan,
    workers: usize,
    cut: CountCut,
    geometry: @import("../owner_distinct.zig").CompactGeometry,
    parts: usize,
    comptime explain_only: bool,
    substitute: ?CompactSubstitute,
) !if (explain_only) ?RecordAdmission else ?MultiAggResult {
    const gpa, const arena, const args, const metas = .{ q.gpa, q.arena, q.args, q.metas };
    const plan, const work, const calls, const keys, const outputs = .{ q.plan, q.work, q.calls, q.keys, q.outputs };
    const rows, const input_rows, const timings = .{ q.rows, q.input_rows, q.timings };
    const O = @import("../owner_distinct.zig").Compact(words);
    const G = O.Groups;
    const F = @import("../owner_result.zig").Full(G.Group);
    const T = @import("../owner_result.zig").Top(G.Group, void, struct {
        fn worse(_: void, a: G.Group, b: G.Group) std.math.Order {
            return std.math.order(a.integer(0).?, b.integer(0).?);
        }
    }.worse);
    const group_bound = if (geometry.group_bits >= @bitSizeOf(usize)) rows else @min(rows, @as(usize, 1) << @as(std.math.Log2Int(usize), @intCast(geometry.group_bits)));
    const candidate_bound = @min(group_bound, @max(cut.k, @import("../hw.zig").l2BytesPerWorkerOrDefault() / @sizeOf(G.Group)));
    // Count every retained store beside the compact scatter and its worst-case concurrent fold.
    const retained = F.bytes(workers, parts) +| group_bound *| @sizeOf(G.Group) +|
        T.bytes(workers, cut.k) +| PairCompanions.bytes(candidate_bound, calls.len, workers, true) +|
        candidate_bound *| (2 * @sizeOf(G.Group) +| 2 * @sizeOf(u128) +| @sizeOf(MergedSlot) +|
            @sizeOf([]const AggValue) +| outputs.len *| @sizeOf(AggValue)) +| outputNamesBytes(outputs);
    const scratch = identity.retainedBytes() +| work.len *| (2 * @sizeOf(u32) +| 3 * @sizeOf(usize)) +|
        args.inputs.len *| @sizeOf(scan_types.Input) +| 3 *| plan.columns.read.len +|
        workers *| (owner_groups.batchRows(null) *| @sizeOf(u128) +| @sizeOf(O.Sink) +|
            @sizeOf(O.Reducer) +| @sizeOf(consumer.RecordSink) +| 2 * @sizeOf(usize) +|
            @sizeOf(Worker) +| @sizeOf(expr_agg.GroupTable) +| 2 *| @sizeOf(WorkItem) +| @sizeOf(u32));
    const peak = O.bytes(rows, workers, parts) +| G.State.charge(rows, workers, parts) +|
        O.finishBytes(rows, workers) +| retained +| scratch;
    if (peak > room(args)) return null;
    if (explain_only) return .{ .layout = .pair_distinct, .reservation = peak, .partitions = parts, .workers = workers };
    // Preserve compact's reservation and keep compact when the general owner cannot fit inside it.
    if (substitute) |alt| if (alt.freed <= peak) {
        alt.limit.* = peak;
        return null;
    };
    var private_ledger: core_memory.SharedBudget = .{ .limit = args.max_memory };
    const ledger = args.ledger orelse &private_ledger;
    var charged: core_memory.Charged = .{ .child = gpa, .budget = ledger };
    return compactPairRun(O, F, T, gpa, arena, charged.allocator(), ledger, args, metas, plan, work, calls, keys, outputs, identity, rows, input_rows, workers, cut, geometry, parts, timings) catch |e| {
        if (e == error.OutOfMemory and charged.refused.load(.monotonic)) return error.ExceededMemoryBudget;
        return e;
    };
}

fn compactPairRun(
    comptime O: type,
    comptime F: type,
    comptime T: type,
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    charged: std.mem.Allocator,
    ledger: *core_memory.SharedBudget,
    args: MultiAggArgs,
    metas: []const schema.FileMetaData,
    plan: *const agg_plan.Plan,
    work: []const WorkItem,
    calls: []const expr_agg.AggCall,
    keys: []const expr_ast.Expr,
    outputs: []const BoundOutputColumn,
    identity: *const key_pack.Plan,
    rows: usize,
    input_rows: usize,
    workers: usize,
    cut: CountCut,
    geometry: @import("../owner_distinct.zig").CompactGeometry,
    parts: usize,
    timings: Timings,
) !?MultiAggResult {
    const state = try O.init(charged, ledger, rows, workers, parts, args.tuning.cd_repeat);
    defer state.deinit();
    const groups = (try O.Groups.State.init(gpa, ledger, input_rows, rows, workers, parts)) orelse {
        return null;
    };
    defer groups.deinit();
    const full = try F.init(gpa, ledger, workers, parts);
    defer full.deinit();
    var top = try T.init(gpa, ledger, workers, cut.k, {});
    defer top.deinit();
    var temporary = std.heap.ArenaAllocator.init(charged);
    defer temporary.deinit();
    const a = temporary.allocator();
    const starts = try a.alloc(u32, work.len);
    if (!RecordOrdinals.fill(metas, work, starts)) return error.BadColumn;
    const sources = try a.alloc(@import("../owner_distinct.zig").Pipeline(u128).Sink.Source, work.len);
    for (sources, work) |*source, item| source.* = .{ .file = item.file, .rg = item.rg };
    const adapters = try a.alloc(O.Sink, workers);
    const sinks = try a.alloc(consumer.RecordSink, workers);
    const reducers = try a.alloc(O.Reducer, workers);
    var refused: std.atomic.Value(bool) = .init(false);
    for (adapters, sinks, reducers, state.locals, groups.locals) |*s, *sink, *r, *local, *gl| {
        s.* = .{ .local = local, .identity = identity, .sources = sources, .images = try a.alloc(u128, owner_groups.batchRows(null)), .input_rows = input_rows, .refused = &refused };
        sink.* = .{ .selected = .{ .ctx = s, .startFn = O.Sink.start, .batchFn = O.Sink.batch } };
        r.* = .{ .local = gl, .geometry = geometry };
    }
    const credit = workers *| (@sizeOf(Worker) +| @sizeOf(expr_agg.GroupTable));
    _ = ledger.drawExact(credit) orelse return null;
    var held: usize = 0;
    defer ledger.release(credit - held);
    if (args.taken) |taken| taken.insert(.integer_records);
    const run = runRecordWorkers(gpa, arena, args, metas, plan, work, calls, keys, sinks, starts, outputs, timings) catch |e| {
        if (refused.load(.monotonic)) if (args.taken) |taken| taken.remove(.decode_memory);
        return e;
    };
    const span = profile.Span.begin(profile.threadOf(args.profiler, .main));
    try state.finish(reducers);
    const Receiver = struct {
        full: *F.Receiver,
        top: *T.Receiver,
        fn receive(r: *@This(), p: usize, complete: []const O.Groups.Group) !void {
            try r.full.receive(p, complete);
            try r.top.receive(p, complete);
        }
    };
    const receivers = try a.alloc(Receiver, workers);
    for (receivers, full.receivers, top.receivers) |*r, *f, *t| r.* = .{ .full = f, .top = t };
    try groups.finish(receivers, Receiver.receive);
    const best = top.finish();
    const floor: i128 = if (best.len < cut.k) 0 else best[best.len - 1].integer(0).?;
    var candidates: std.ArrayList(O.Groups.Group) = .empty;
    const l2 = @import("../hw.zig").l2BytesPerWorkerOrDefault();
    const cap = @max(cut.k, l2 / @sizeOf(O.Groups.Group));
    for (full.pieces) |piece| for (piece.groups) |g| if (g.integer(0).? >= floor) {
        // A huge boundary tie privately replays the ordinal-carrying route rather than retaining all groups.
        if (candidates.items.len == cap) return error.CompactTieOverflow;
        try candidates.append(a, g);
    };
    std.mem.sortUnstable(O.Groups.Group, candidates.items, {}, struct {
        fn less(_: void, x: O.Groups.Group, y: O.Groups.Group) bool {
            return x.integer(0).? > y.integer(0).?;
        }
    }.less);
    if (args.tuning.cd_trace) {
        var records: usize = 0;
        var hits: usize = 0;
        var bypass: usize = 0;
        for (state.locals) |local| {
            for (local.frontier.histogram) |count| records += count;
            hits += local.hits;
            bypass += @intFromBool(local.bypass);
        }
        std.debug.print("distinct pairs: records={d} trial_hits={d} bypass_workers={d}\n", .{ records, hits, bypass });
    }
    span.end(.merge, profile.args(.{parts}));
    var tied: std.ArrayList(u128) = .empty;
    for (candidates.items, 0..) |g, i| {
        const count = g.integer(0).?;
        if ((i > 0 and candidates.items[i - 1].integer(0).? == count) or
            (i + 1 < candidates.items.len and candidates.items[i + 1].integer(0).? == count))
            try tied.append(a, g.key);
    }
    if (tied.items.len != 0) {
        var pass = try PairCompanions.init(a, charged, identity, tied.items, calls, workers, true);
        const order = try a.alloc(usize, work.len);
        for (order, 0..) |*item, i| item.* = i;
        std.mem.sortUnstable(usize, order, starts, struct {
            fn less(ordinals: []const u32, x: usize, y: usize) bool {
                return ordinals[x] < ordinals[y];
            }
        }.less);
        const prefix_work = try a.alloc(WorkItem, workers);
        const prefix_starts = try a.alloc(u32, workers);
        // Parallel source prefixes keep the early-stop proof while allowing late ties to use every worker.
        var at: usize = 0;
        while (at < order.len) {
            const width = @min(workers, order.len - at);
            for (order[at..][0..width], prefix_work[0..width], prefix_starts[0..width]) |item, *w, *start| {
                w.* = work[item];
                start.* = starts[item];
            }
            try pass.run(gpa, args, metas, plan, prefix_work[0..width], keys, prefix_starts[0..width], outputs, run.timings, ledger);
            at += width;
            if (at == order.len or !pass.prefixMayImprove(starts[order[at]])) break;
        }
        for (pass.firsts) |first| if (first.load(.monotonic) == std.math.maxInt(u32))
            return error.ExceededMemoryBudget;
        for (candidates.items) |*g| if (pass.index.get(g.key)) |i| {
            g.first = pass.firsts[i].load(.monotonic);
        };
    }
    const slots = try a.alloc(MergedSlot, candidates.items.len);
    for (candidates.items, slots, 0..) |g, *slot, i| slot.* = .{ .key = &.{}, .first = g.first, .idx = i };
    try sortSlotsByFirst(a, slots, workers);
    const View = struct {
        groups: []const O.Groups.Group,
        fn key(ctx: *const anyopaque, i: usize) u128 {
            const v: *const @This() = @ptrCast(@alignCast(ctx));
            return v.groups[i].key;
        }
        fn integer(ctx: *const anyopaque, i: usize, _: usize) anyerror!?i128 {
            const v: *const @This() = @ptrCast(@alignCast(ctx));
            return v.groups[i].integer(0);
        }
        fn value(ctx: *const anyopaque, _: std.mem.Allocator, i: usize, call: usize) anyerror!AggValue {
            return .{ .i = (try integer(ctx, i, call)).? };
        }
    };
    const view: View = .{ .groups = candidates.items };
    var output: AggOutput = .{};
    errdefer output.deinit(gpa);
    var output_charge: usize = 0;
    defer ledger.release(output_charge);
    var leave = false;
    return try finishPairOutput(true, .{ .q = .{ .gpa = gpa, .arena = arena, .args = args, .metas = metas, .plan = plan, .work = work, .calls = calls, .keys = keys, .outputs = outputs, .rows = rows, .input_rows = input_rows, .timings = timings }, .a = a, .identity = identity, .distinct = 0, .workers = workers, .slots = slots, .n = slots.len, .ledger = ledger, .run = run, .names_credit = outputNamesBytes(outputs) }, &view, &output, &output_charge, &held, &leave);
}

test "compact tied prefix keeps original minima across reordered gathered batches" {
    var firsts = [_]std.atomic.Value(u32){ .init(std.math.maxInt(u32)), .init(std.math.maxInt(u32)) };
    var pass: PairCompanions = undefined;
    pass.firsts = &firsts;
    try std.testing.expect(!pass.firstRow(0, 9, false));
    try std.testing.expect(!pass.firstRow(1, 2, false));
    try std.testing.expect(!pass.firstRow(0, 7, false));
    try std.testing.expect(!pass.firstRow(1, 0, false));
    try std.testing.expectEqual(@as(u32, 7), firsts[0].load(.monotonic));
    try std.testing.expectEqual(@as(u32, 0), firsts[1].load(.monotonic));
    try std.testing.expect(pass.prefixMayImprove(0));
    try std.testing.expect(!pass.prefixMayImprove(8));
    try std.testing.expect(!pass.firstRow(1, 0, true));
    try std.testing.expect(pass.firstRow(0, 1, true));
}

test "the pair cut keeps the stable full sort's first OFFSET + LIMIT groups, in its order" {
    const a = std.testing.allocator;
    const keys = [_]expr_ast.Expr{
        .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64 } },
        .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT32, .expr_type = .i64 } },
    };
    var identity = (try key_pack.Plan.init(a, &keys, null)).?;
    defer identity.deinit(a);
    // NULLs in both keys, an all-NULL pair among them; groups appear out of key order.
    const rows = 240;
    var v0: [rows]i32 = undefined;
    var d0: [rows]u32 = undefined;
    var v1: [rows]i32 = undefined;
    var d1: [rows]u32 = undefined;
    for (0..rows) |i| {
        v0[i] = @intCast((i * 7919) % 9);
        d0[i] = @intFromBool(i % 11 != 0);
        v1[i] = @as(i32, @intCast((i * 104729) % 5)) - 2;
        d1[i] = @intFromBool(i % 13 != 0);
    }
    const batch: @import("../filter/eval.zig").Batch = .{ .num_rows = rows, .cols = &.{
        .{ .i32 = .{ .values = &v0, .def_levels = &d0, .max_def = 1 } },
        .{ .i32 = .{ .values = &v1, .def_levels = &d1, .max_def = 1 } },
    } };
    var bindings: [2]key_pack.Binding = undefined;
    const bound = (try identity.bindInto(&bindings, .{ .batch = &batch }, &.{ 0, 1 }, 0, 0)).?;
    const Group = struct {
        key: u128,
        first: u32,
        weight: u32,
        fn integer(g: *const @This(), comptime i: usize) ?i128 {
            _ = i;
            return g.weight % 3;
        }
        fn distinctCount(g: *const @This(), _: usize) u32 {
            return g.weight % 3;
        }
    };
    const Groups = struct {
        items: []const Group,
        fn at(g: @This(), i: usize) *const Group {
            return &g.items[i];
        }
    };
    var group_list: std.ArrayList(Group) = .empty;
    defer group_list.deinit(a);
    var all: std.ArrayList(MergedSlot) = .empty;
    defer all.deinit(a);
    for (0..rows) |r| {
        const key = try bound.packAs(u128, r);
        for (group_list.items) |g| {
            if (g.key == key) break;
        } else {
            try all.append(a, .{ .key = &.{}, .first = r, .idx = group_list.items.len });
            try group_list.append(a, .{ .key = key, .first = @intCast(r), .weight = @intCast((r * 31) % 4) });
        }
    }
    const groups: Groups = .{ .items = group_list.items };
    const outputs = [_]BoundOutputColumn{
        .{ .source = .{ .key = 0 }, .name = "a" }, .{ .source = .{ .key = 1 }, .name = "b" },
        .{ .source = .{ .agg = 0 }, .name = "c" }, .{ .source = .{ .agg = 1 }, .name = "d" },
    };
    const Ctx = struct {
        identity: *const key_pack.Plan,
        groups: Groups,
        order: []const expr_ast.OrderKey,
        fn value(c: @This(), s: MergedSlot, col: usize) AggValue {
            const g = c.groups.at(s.idx);
            if (col == 2) return .{ .i = g.weight };
            if (col == 3) return .{ .i = g.integer(0).? };
            return switch (c.identity.keyValueAs(u128, g.key, col) catch unreachable) {
                .null_val => .null_val,
                .i => |i| .{ .i = i },
                .s => |b| .{ .s = b },
            };
        }
        fn before(c: @This(), x: MergedSlot, y: MergedSlot) bool {
            for (c.order) |ok| switch (output_values.orderByKey(c.value(x, ok.column), c.value(y, ok.column), ok)) {
                .lt => return true,
                .gt => return false,
                .eq => {},
            };
            return x.first < y.first;
        }
    };
    const orders = [_][]const expr_ast.OrderKey{
        &.{.{ .column = 0, .descending = true }},
        &.{.{ .column = 1, .descending = false }},
        &.{ .{ .column = 1, .descending = true }, .{ .column = 0, .descending = false } },
        &.{ .{ .column = 0, .descending = false, .nulls_first = true }, .{ .column = 1, .descending = true } },
        &.{ .{ .column = 2, .descending = true }, .{ .column = 0, .descending = false } },
        &.{.{ .column = 3, .descending = false }},
        &.{ .{ .column = 3, .descending = true }, .{ .column = 2, .descending = false }, .{ .column = 1, .descending = true } },
    };
    const Rank = PairRank(Group, u128);
    const T = @import("../owner_result.zig").Top(Group, Rank, Rank.worse);
    var ledger: core_memory.SharedBudget = .{ .limit = 1 << 30 };
    var failed: std.atomic.Value(bool) = .init(false);
    for (orders) |order_keys| for ([_]u64{ 1, 3, 7, 30, 10_000 }) |limit| for ([_]u64{ 0, 2 }) |offset| {
        const ctx: Ctx = .{ .identity = &identity, .groups = groups, .order = order_keys };
        const want = try a.dupe(MergedSlot, all.items);
        defer a.free(want);
        std.mem.sort(MergedSlot, want, ctx, Ctx.before);
        const k = limit + offset;
        // Three workers' receivers, each handed whole partitions of the groups, as the groups' finish does.
        var top = try T.init(a, &ledger, 3, k, .init(order_keys, &outputs, &.{1}, &identity, &failed));
        defer top.deinit();
        var p: usize = 0;
        while (p * 5 < group_list.items.len) : (p += 1) {
            const part = group_list.items[p * 5 .. @min(group_list.items.len, p * 5 + 5)];
            try T.Receiver.receive(&top.receivers[(p * 7) % 3], p, part);
        }
        const got = top.finish();
        try std.testing.expectEqual(@min(want.len, k), got.len);
        for (want[0..got.len], got) |w, g| try std.testing.expectEqual(w.first, g.first);
    };
    try std.testing.expect(!failed.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 1 << 30), ledger.available());
}

test "a LIMIT 0 pair cut keeps one group and no count route" {
    const outputs = [_]BoundOutputColumn{
        .{ .name = "k", .source = .{ .key = 0 } },
        .{ .name = "c", .source = .{ .agg = 0 } },
        .{ .name = "d", .source = .{ .agg = 1 } },
    };
    const calls = [_]expr_agg.AggCall{
        .{ .func = .count, .arg = null, .where = null, .alias = "c", .result = .i64 },
        .{ .func = .count_distinct, .arg = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } }, .where = null, .alias = "d", .result = .i64 },
    };
    for ([_]usize{ 0, 1, 2 }) |column| {
        const keys = [_]expr_ast.OrderKey{.{ .column = column, .descending = true }};
        const zero = pairCut(&outputs, &calls, &.{1}, .{ .keys = &keys, .limit = 0 }).?;
        try std.testing.expectEqual(@as(usize, 1), zero.k);
        try std.testing.expectEqual(null, zero.count);
        // OFFSET still counts: its groups are kept for the answer to skip.
        try std.testing.expectEqual(@as(usize, 3), pairCut(&outputs, &calls, &.{1}, .{ .keys = &keys, .limit = 0, .offset = 3 }).?.k);
        const one = pairCut(&outputs, &calls, &.{1}, .{ .keys = &keys, .limit = 1 }).?;
        try std.testing.expectEqual(@as(usize, 1), one.k);
        try std.testing.expectEqual(column != 0, one.count != null);
    }
}

/// A 16-row-group INT64 (k, x) parquet in memory: 64 keys, 127 values, so every worker has a row group.
fn testPairFixture(a: std.mem.Allocator) !struct { bytes: []const u8, meta: schema.FileMetaData } {
    const k = try a.alloc(i64, 4096);
    const x = try a.alloc(i64, 4096);
    for (k, x, 0..) |*key, *value, i| {
        key.* = (1 << 40) + @as(i64, @intCast(i / 64));
        value.* = @intCast(i % 127);
    }
    const cols = [_]expr_agg.OutputCol{
        .{ .name = "k", .col = .{ .i64 = .{ .values = k } }, .parquet_type = .INT64, .nullable = false },
        .{ .name = "x", .col = .{ .i64 = .{ .values = x } }, .parquet_type = .INT64, .nullable = false },
    };
    var sink: @import("../writer/streaming.zig").MemorySink = .{ .arena = a };
    _ = try consumer.writeAggregateRows(a, sink.sink(), &cols, @intCast(k.len), .SNAPPY, .{}, .{});
    var meta = try @import("../parquet/metadata.zig").open(a, sink.buffer.items);
    const rgs = try a.alloc(schema.RowGroup, 16);
    @memset(rgs, meta.row_groups.items[0]);
    meta.row_groups.items = rgs;
    meta.num_rows *= 16;
    return .{ .bytes = sink.buffer.items, .meta = meta };
}

fn testPairArgs(input: *const [1]scan_types.Input, meta: *const [1]schema.FileMetaData, parallelism: usize, max_memory: usize, limit: ?u64) MultiAggArgs {
    return .{
        .inputs = input,
        .metas = meta,
        .aggregate = "count(*) AS c, count(DISTINCT x) AS d",
        .group_by = "k",
        .max_memory = max_memory,
        .parallelism = parallelism,
        .min_bytes_per_worker = 1,
        .integer_records_min_rows = 1,
        .result_order = .{ .keys = &.{.{ .column = 0, .descending = true }}, .limit = limit },
        .distinct_pairs = .on,
        .grouped_distinct_bitmap = .off,
    };
}

/// The pair owner's reservation when the explanation chose it.
fn testPairQuote(ex: @import("plan_types.zig").AggregateExplanation) ?usize {
    const r = ex.record_path orelse return null;
    return if (r.layout == .pair_distinct) r.reservation else null;
}

/// Whether the pair owner gave the answer: the general scan's pair sinks set `distinct_pairs` too, but never run the
/// record workers.
fn testPairAnswered(r: MultiAggResult) bool {
    return r.distinct_pairs and r.timings.core.paths.has(.owner_groups);
}

/// The least `max_memory` at which the explanation chooses the pair owner, bisected up to 256 MiB.
fn testPairLeastBudget(gpa: std.mem.Allocator, a: std.mem.Allocator, args: MultiAggArgs) !?usize {
    const execute = @import("execute.zig");
    var probe = args;
    var hi: usize = 256 << 20;
    probe.max_memory = hi;
    if (testPairQuote(try execute.explainAggregate(gpa, a, probe)) == null) return null;
    var lo: usize = 0;
    while (hi - lo > 1) {
        probe.max_memory = lo + (hi - lo) / 2;
        if (testPairQuote(try execute.explainAggregate(gpa, a, probe)) != null) hi = probe.max_memory else lo = probe.max_memory;
    }
    return hi;
}

test "pair quote admits against the ledger's available bytes, not max_memory" {
    // The pair owner once priced its peak against `args.max_memory`, which a query's ledger can have lent elsewhere
    // (input, program, a peer stage). Every admission compares `ledger.available()`.
    const execute = @import("execute.zig");
    const gpa = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const f = try testPairFixture(a);
    const input = [1]scan_types.Input{.{ .name = "pair-ledger", .bytes = f.bytes }};
    const meta = [1]schema.FileMetaData{f.meta};
    var args = testPairArgs(&input, &meta, 1, 256 << 20, 10);
    const least = (try testPairLeastBudget(gpa, a, args)) orelse return error.TestUnexpectedResult;
    var want = try execute.runMultiAggregate(gpa, a, args);
    defer want.deinit(gpa);
    try std.testing.expect(testPairAnswered(want));
    try want.output.applyResultOrder(gpa, args.result_order);

    // The ledger has lent all but `least - 1` bytes elsewhere; max_memory still reads 256 MiB.
    var ledger: core_memory.SharedBudget = .{ .limit = args.max_memory };
    ledger.force(args.max_memory - (least - 1));
    args.ledger = &ledger;
    try std.testing.expectEqual(null, testPairQuote(try execute.explainAggregate(gpa, a, args)));
    {
        var got = try execute.runMultiAggregate(gpa, a, args);
        defer got.deinit(gpa);
        try std.testing.expect(!testPairAnswered(got));
        try got.output.applyResultOrder(gpa, args.result_order);
        try std.testing.expectEqualDeep(want.output.group_rows, got.output.group_rows);
    }
    // With room again, the same ledger admits and answers on the pair owner.
    ledger.release(1 << 20);
    try std.testing.expect(testPairQuote(try execute.explainAggregate(gpa, a, args)) != null);
    var got = try execute.runMultiAggregate(gpa, a, args);
    defer got.deinit(gpa);
    try std.testing.expect(testPairAnswered(got));
    try got.output.applyResultOrder(gpa, args.result_order);
    try std.testing.expectEqualDeep(want.output.group_rows, got.output.group_rows);
}

test "pair quote at LIMIT 0 prices and builds no more than LIMIT 1" {
    // A cut of OFFSET + LIMIT == 0 once fell through to the full answer, pricing and building every group's row for
    // the result order to drop. It keeps one group. The engine answers LIMIT 0 from the footer: this pins the core.
    const execute = @import("execute.zig");
    const gpa = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const f = try testPairFixture(a);
    const input = [1]scan_types.Input{.{ .name = "pair-limit-zero", .bytes = f.bytes }};
    const meta = [1]schema.FileMetaData{f.meta};
    // By key, by count(*) and by the distinct count, each descending; OFFSET 0 and 3.
    const orders = [_][]const expr_ast.OrderKey{
        &.{.{ .column = 0, .descending = true }},
        &.{.{ .column = 1, .descending = true }},
        &.{.{ .column = 2, .descending = true }},
    };
    for (orders) |keys| for ([_]u64{ 0, 3 }) |offset| {
        errdefer std.debug.print("ORDER BY column {d} DESC LIMIT 0 OFFSET {d}\n", .{ keys[0].column, offset });
        var args = testPairArgs(&input, &meta, 1, 256 << 20, 1);
        args.result_order = .{ .keys = keys, .limit = 1, .offset = offset };
        const one = testPairQuote(try execute.explainAggregate(gpa, a, args)) orelse return error.TestUnexpectedResult;
        args.result_order.limit = 0;
        // Priced at no more than LIMIT 1: no full answer's rows.
        if (testPairQuote(try execute.explainAggregate(gpa, a, args))) |zero| if (zero > one) {
            std.debug.print("LIMIT 0 quotes {d} bytes, LIMIT 1 {d}\n", .{ zero, one });
            return error.TestUnexpectedResult;
        };
        var got = try execute.runMultiAggregate(gpa, a, args);
        defer got.deinit(gpa);
        // Before the result order trims anything, the pair owner kept no more than OFFSET + LIMIT groups, or one.
        if (testPairAnswered(got) and got.output.rowCount() > @max(offset, 1)) {
            std.debug.print("the pair owner built {d} rows\n", .{got.output.rowCount()});
            return error.TestUnexpectedResult;
        }
        try got.output.applyResultOrder(gpa, args.result_order);
        try std.testing.expectEqual(@as(usize, 0), got.output.rowCount());
    };
}

test "pair quote steps funded workers down so its answering budget is the same at every -j" {
    // The reservation grows with workers (stacks, cache entries, tail blocks, frontiers, per-worker results), so a
    // budget -j1 answers in was once declined at -j16. Stepping the funded workers down (w, (w+1)/2, ... 1) before
    // declining makes the least answering budget -j independent.
    const execute = @import("execute.zig");
    const gpa = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const f = try testPairFixture(a);
    const input = [1]scan_types.Input{.{ .name = "pair-step-down", .bytes = f.bytes }};
    const meta = [1]schema.FileMetaData{f.meta};
    for ([_]?u64{ 10, null }) |limit| {
        errdefer std.debug.print("ORDER BY k DESC LIMIT {?d}\n", .{limit});
        // Sized so more workers cost more, or this pins nothing.
        const one = testPairQuote(try execute.explainAggregate(gpa, a, testPairArgs(&input, &meta, 1, 256 << 20, limit))) orelse
            return error.TestUnexpectedResult;
        const wide = testPairQuote(try execute.explainAggregate(gpa, a, testPairArgs(&input, &meta, 16, 256 << 20, limit))) orelse
            return error.TestUnexpectedResult;
        try std.testing.expect(wide > one);
        const least = (try testPairLeastBudget(gpa, a, testPairArgs(&input, &meta, 1, 0, limit))) orelse
            return error.TestUnexpectedResult;
        var want = try execute.runMultiAggregate(gpa, a, testPairArgs(&input, &meta, 1, least, limit));
        defer want.deinit(gpa);
        try std.testing.expect(testPairAnswered(want));
        try want.output.applyResultOrder(gpa, testPairArgs(&input, &meta, 1, least, limit).result_order);
        for ([_]usize{ 2, 4, 16 }) |j| {
            errdefer std.debug.print("-j{d}\n", .{j});
            const args = testPairArgs(&input, &meta, j, least, limit);
            try std.testing.expectEqual(least, (try testPairLeastBudget(gpa, a, args)).?);
            // And at that budget it answers on the pair owner, as -j1 did.
            var got = try execute.runMultiAggregate(gpa, a, args);
            defer got.deinit(gpa);
            try std.testing.expect(testPairAnswered(got));
            try got.output.applyResultOrder(gpa, args.result_order);
            try std.testing.expectEqualDeep(want.output.group_rows, got.output.group_rows);
        }
    }
}

test "a refused draw after the finishes asks several workers for the one-worker rerun" {
    // No query reaches this end to end today: admission's quote covers the slots and the sort, so the rows or the
    // quote refuse first. A budget refusal on the charged allocator is still `ExceededMemoryBudget`, and on several
    // workers it asks for the one-worker rerun, as every refusal after the finishes does.
    const input = [1]scan_types.Input{.{ .name = "lists-refusal", .bytes = "" }};
    for ([_]usize{ 1, 4 }) |workers| {
        var taken: std.EnumSet(scan_types.FastPath) = .{};
        const args: MultiAggArgs = .{ .inputs = &input, .aggregate = "count(*)", .taken = &taken };
        var ledger: core_memory.SharedBudget = .{ .limit = 64 };
        var charge: core_memory.Charged = .{ .child = std.testing.allocator, .budget = &ledger };
        try std.testing.expectError(error.OutOfMemory, charge.allocator().alloc(MergedSlot, 100));
        const refused = refusedAfterLists(&charge, args, workers, error.OutOfMemory);
        try std.testing.expectEqual(error.ExceededMemoryBudget, refused);
        try std.testing.expectEqual(workers > 1, taken.contains(.decode_memory));
        // The host's out-of-memory, with no refusal on the ledger, is passed on as it is and asks for nothing.
        var host_taken: std.EnumSet(scan_types.FastPath) = .{};
        var host_args = args;
        host_args.taken = &host_taken;
        var fresh: core_memory.Charged = .{ .child = std.testing.allocator, .budget = &ledger };
        const passed = refusedAfterLists(&fresh, host_args, workers, error.OutOfMemory);
        try std.testing.expectEqual(error.OutOfMemory, passed);
        try std.testing.expect(!host_taken.contains(.decode_memory));
    }
}

test "pair keyDomain bounds dictionary, coded, 64-bit raw, and saturating products; pairSpaceSmall keeps unknown on pairs" {
    const a = std.testing.allocator;
    // Dictionary plan: product over keys only (ignores argument radix).
    var keys3 = [_]expr_ast.ColRef{
        .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64 },
        .{ .col_idx = 1, .physical_type = .INT32, .expr_type = .i64 },
        .{ .col_idx = 2, .physical_type = .INT32, .expr_type = .i64 },
    };
    var radices = [_]u64{ 7, 11, 999 };
    const dict_plan: key_pack.Plan = .{
        .keys = &keys3,
        .radices = &radices,
        .fields = &.{},
        .domain = null,
        .encoding = .{ .width = .dense, .source = .{ .dictionary = &radices } },
    };
    try std.testing.expectEqual(@as(usize, 77), keyDomain(&dict_plan));

    // Coded axis uses exact axis.ids(); 64-bit raw field returns maxInt without shift overflow.
    var s0 = [_]u8{'a'};
    var s1 = [_]u8{'b'};
    var s2 = [_]u8{'c'};
    var strings = [_][]u8{ &s0, &s1, &s2 };
    var axes = [_]agg_dense.Axis{
        .{ .values = .{ .bytes = &strings }, .trans = &.{}, .file_base = &.{}, .bytes = 0 },
        .{ .values = .{ .int64 = &.{} }, .trans = &.{}, .file_base = &.{}, .bytes = 0 },
        .{ .values = .{ .int64 = &.{} }, .trans = &.{}, .file_base = &.{}, .bytes = 0 },
    };
    const dom: agg_dense.Domain = .{ .axes = &axes, .bytes = 0 };
    var fields_coded = [_]key_pack.RawField{
        .{ .bits = 2, .signed = false }, // 3 strings -> ids() == 4
        .{ .bits = 3, .signed = true }, // 2^3 + 1 == 9
        .{ .bits = 10, .signed = true },
    };
    const mixed_plan: key_pack.Plan = .{
        .keys = &keys3,
        .radices = &.{},
        .fields = &fields_coded,
        .domain = &dom,
        .coded = 1,
        .encoding = .{ .width = .word, .source = .{ .raw = &fields_coded } },
    };
    try std.testing.expectEqual(@as(usize, 36), keyDomain(&mixed_plan));

    var fields_64 = [_]key_pack.RawField{ .{ .bits = 64, .signed = true }, .{ .bits = 8, .signed = true } };
    const wide_plan: key_pack.Plan = .{
        .keys = keys3[0..2],
        .radices = &.{},
        .fields = &fields_64,
        .domain = null,
        .encoding = .{ .width = .wide, .source = .{ .raw = &fields_64 } },
    };
    try std.testing.expectEqual(std.math.maxInt(usize), keyDomain(&wide_plan));

    var fields_sat = [_]key_pack.RawField{ .{ .bits = 40, .signed = false }, .{ .bits = 40, .signed = false }, .{ .bits = 8, .signed = true } };
    const sat_plan: key_pack.Plan = .{
        .keys = &keys3,
        .radices = &.{},
        .fields = &fields_sat,
        .domain = null,
        .encoding = .{ .width = .wide, .source = .{ .raw = &fields_sat } },
    };
    try std.testing.expectEqual(std.math.maxInt(usize), keyDomain(&sat_plan));

    // pairSpaceSmall returns false when footer bounds are absent on a raw integer key.
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ta = arena.allocator();
    const f = try testPairFixture(ta);
    var meta = f.meta;
    // Strip statistics from column 0 so corroborated bounds are unknown.
    var rg = meta.row_groups.items[0];
    var cols = try ta.dupe(schema.ColumnChunk, rg.columns.items);
    cols[0].meta_data.?.statistics = null;
    rg.columns.items = cols;
    var rgs = [_]schema.RowGroup{rg};
    meta.row_groups.items = &rgs;
    const metas = [_]schema.FileMetaData{meta};
    const work = [_]WorkItem{.{
        .file = 0,
        .rg = 0,
        .agg_start = 0,
        .agg_len = 0,
        .columns = .{ .read = &.{}, .consumed = &.{}, .preserve = &.{} },
        .accumulators = &.{},
    }};
    var fields_small = [_]key_pack.RawField{ .{ .bits = 6, .signed = true }, .{ .bits = 7, .signed = true } };
    var k2 = [_]expr_ast.ColRef{
        .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 },
        .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 },
    };
    const raw_plan: key_pack.Plan = .{
        .keys = &k2,
        .radices = &.{},
        .fields = &fields_small,
        .domain = null,
        .encoding = .{ .width = .word, .source = .{ .raw = &fields_small } },
    };
    try std.testing.expect(!pairSpaceSmall(&metas, &work, &raw_plan));
}

test "worker-local DISTINCT caps physical parts by L2 independent of workers and keeps the original prices" {
    const hw = @import("../hw.zig");
    const saved = hw.test_cpu;
    defer hw.test_cpu = saved;
    const rows = 1 << 24;
    for ([_]usize{ 0, 256 << 10, 512 << 10 }) |l2| {
        hw.test_cpu = .{ .l2 = .{ .bytes = l2 } };
        for ([_]usize{ 1, 4, 16 }) |workers| {
            const q = @import("../owner_cost.zig").quote(u64, &.{}, u32, rows, rows, workers, 0, null).?;
            var plan = PairQuote{ .pairs = q, .groups = q, .group_records = rows };
            plan.capParts(rows);
            const share = if (l2 == 0) hw.default_l2_bytes_per_worker else l2;
            try std.testing.expectEqual(@max(64, rows * 8 / share), plan.pairs.parts);
            try std.testing.expectEqual(plan.pairs.parts, plan.groups.parts);
            try std.testing.expectEqual(q.peak, plan.pairs.peak);
            try std.testing.expectEqual(q.finish, plan.pairs.finish);
            plan.capParts(std.math.maxInt(usize));
            try std.testing.expect(plan.pairs.parts <= q.parts);
        }
    }
}

test "string pairs compare length, group and binary payload even with identical hashes" {
    var slots: [8]u64 = @splat(0);
    var images: [128]u8 = undefined;
    var pairs: StringPairs = .{ .slots = &slots, .bytes = &images };
    var off: usize = 0;
    for ([_][]const u8{ "", "\xff", "\x00", "\xff\x00", "\xff", "\xff", "" }, [_]u32{ 0, 0, 0, 0, 1, 0, 0 }, [_]bool{ true, true, true, true, true, false, false }) |v, group, novel| {
        try std.testing.expectEqual(novel, try pairs.insert(.{ .hash = 7, .group = group, .value = v }, off));
        off += 8 + v.len;
    }
}

test "string pairs retain NULL groups, distinguish binary strings and check the slab before publishing" {
    const Batch = @import("../filter/eval.zig").Batch;
    const col: Batch.Column = .{ .string = .{
        .values = &.{ "", "", "\xff", "\x00", "\xff", "", "last" },
        .def_levels = &.{ 0, 1, 1, 1, 1, 1, 1 },
        .max_def = 1,
    } };
    const values: Batch = .{ .cols = &.{col}, .num_rows = 7 };
    const binding = [_]agg_dense.CountAxis{.{
        .codes = &.{ 0, 1, 1, 1, 1, 1, 2 },
        .trans = &.{ 0, 1, 2 },
        .ni = .{ .def_levels = &.{ 1, 1, 1, 1, 1, 1, 0 }, .max_def = 1, .max_rep = 0 },
        .stride = 1,
    }};
    const geometry = grouped_bitmap.Geometry.plan(3, 0, 0, 1, 1024, 4096, .private).?;
    var state = try grouped_bitmap.State.init(std.testing.allocator, geometry);
    defer state.deinit();
    var sink: BitmapSink = undefined;
    sink.state = &state;
    sink.worker = 0;
    var slots: [16]u64 = @splat(0);
    var images: [55]u8 = undefined;
    @memset(&images, 0xa5);
    var pairs: StringPairs = .{ .slots = &slots, .bytes = images[0..54] };
    const source: consumer.SelectedBatch = .{ .batch = &values, .input_base = 100 };
    try std.testing.expectError(error.BitmapDomainDeclined, pairs.batch(&sink, source, &binding, 0));
    try std.testing.expect(std.mem.allEqual(u64, &slots, 0));
    pairs = .{ .slots = &slots, .bytes = &images };
    try pairs.batch(&sink, source, &binding, 0);
    try std.testing.expectEqualSlices(u64, &.{ 0, 3, 1 }, state.bits);
    try std.testing.expectEqualSlices(u32, &.{ 100, 101, 106 }, state.first);
    // The second occurrences reserve offsets but need no image.
    try std.testing.expect(std.mem.allEqual(u8, images[26..43], 0xa5));

    // The same logical input with a dictionary, including an unused code for NULL.
    const coded: Batch = .{ .num_rows = 7, .cols = &.{.{ .string = .{
        .values = &.{},
        .codes = &.{ 99, 0, 1, 2, 1, 0, 3 },
        .dict = &.{ "", "\xff", "\x00", "last" },
        .def_levels = col.string.def_levels,
        .max_def = 1,
    } }} };
    @memset(slots[0..], 0);
    @memset(state.bits, 0);
    pairs = .{ .slots = &slots, .bytes = &images };
    try pairs.batch(&sink, .{ .batch = &coded }, &binding, 0);
    try std.testing.expectEqualSlices(u64, &.{ 0, 3, 1 }, state.bits);
}
