const scan = @import("../core/scan.zig");
const expr_agg = @import("../core/expr/agg.zig");
const thrift = @import("../core/thrift.zig");
const huge_pages = @import("../core/huge_pages.zig");
const decimal_mod = @import("../core/parquet/decimal.zig");
const invariant = @import("../core/invariant.zig");
const std = @import("std");
const test_skip = @import("../test_skip.zig");
const nowMonoNs = @import("../clock.zig").monoNs;
const profile = @import("../profile.zig");
const local_fs = @import("../local_fs.zig");
const schema = @import("../core/schema.zig");
const schema_tree = @import("../core/parquet/schema_tree.zig");
const metadata = @import("../core/parquet/metadata.zig");
const column_types = @import("../core/parquet/column_types.zig");
const compression = @import("../core/parquet/compression.zig");
const consumer = @import("../core/consumer.zig");
const core_memory = @import("../core/memory.zig");
const filter_ast = @import("../core/filter/ast.zig");
const filter_eval = @import("../core/filter/eval.zig");
const filter_prune = @import("../core/filter/prune.zig");
const expr_ast = @import("../core/expr/ast.zig");
const membership = @import("../core/filter/membership.zig");
const nanprobe = @import("../core/filter/nanprobe.zig");
const encoder = @import("../core/writer/encoder.zig");
const EncodeScratch = @import("../core/consumer/encode_scratch.zig").EncodeScratch;
const streaming = @import("../core/writer/streaming.zig");
const fastpath = @import("../core/writer/fastpath.zig");
const page_index = @import("../core/writer/page_index.zig");
const s3 = @import("../io/s3.zig");
const local_reader = @import("../io/local_reader.zig");
const system = @import("../core/system.zig");
const tls = @import("../io/tls.zig");
const multipart_sink = @import("../io/multipart_sink.zig");
const Diag = @import("../core/diag.zig").Diag;
const Text = @import("../core/diag.zig").Text;
const engine_types = @import("types.zig");
const Context = engine_types.Context;
const envDisables = @import("env.zig").envDisables;
const QueryArgs = engine_types.QueryArgs;
const WriteResult = engine_types.WriteResult;
const Timings = engine_types.Timings;
const POOL_SIZE = engine_types.POOL_SIZE;
const OutputLane = engine_types.OutputLane;
const projection = @import("projection.zig");
const engine_join = @import("join.zig");
const ProjectionPlan = projection.ProjectionPlan;
const planProjection = projection.planProjection;
const input = @import("input.zig");
const openInputs = input.openInputs;
const materializeMetas = input.materializeMetas;
const loadLocalMembership = input.loadLocalMembership;
const credentialsFromEnv = input.credentialsFromEnv;
const s3_fetch = @import("s3_fetch.zig");
const s3FetchWindow = s3_fetch.s3FetchWindow;
const PAR1 = s3_fetch.PAR1;
const window_mod = @import("write_window.zig");
const ENCODE_REGION_RESERVE = window_mod.ENCODE_REGION_RESERVE;
const WorkRegions = window_mod.WorkRegions;
const RGJob = window_mod.RGJob;
const skipRowGroup = window_mod.skipRowGroup;
const Slot = window_mod.Slot;
const WinCtx = window_mod.WinCtx;
const runWindowedReencode = window_mod.runWindowedReencode;
const runWindowed = window_mod.runWindowed;
const RecompressCtx = window_mod.RecompressCtx;
const RecompressSlot = window_mod.RecompressSlot;
const writeWindow = window_mod.writeWindow;
const anyChunkNeedsRecompress = window_mod.anyChunkNeedsRecompress;
const keptColumnsUseCodec = window_mod.keptColumnsUseCodec;

/// The `--bloom-filter` columns of a write: false-positive probability by output column (re-encoded row groups) and by
/// source leaf (copied ones), null where none was asked for.
const BloomPlan = struct {
    outputs: []const ?f64 = &.{},
    leaves: []const ?f64 = &.{},
};

fn resolveBlooms(
    arena: std.mem.Allocator,
    args: QueryArgs,
    proj: *ProjectionPlan,
    meta0: *const schema.FileMetaData,
) !BloomPlan {
    if (args.bloom_filters.len == 0) return .{};
    const names = try proj.names(arena);
    const outputs = try arena.alloc(?f64, names.len);
    @memset(outputs, null);
    const leaves = try arena.alloc(?f64, metadata.leafCount(meta0));
    @memset(leaves, null);
    for (args.bloom_filters) |spec| {
        const i = outputIndex(names, spec.column) orelse {
            Diag.setColumn(args.diag, spec.column);
            return error.UnknownColumn;
        };
        switch (proj.output_specs[i]) {
            .passthrough => |pt| {
                const ci = pt.ci;
                var walk: schema.LeafIterator = undefined;
                const leaf = meta0.leafAt(ci, &walk) orelse return error.UnknownColumn;
                const elem = leaf.element.*;
                if (!elem.supportsBloom() or leaf.max_rep > 0) {
                    Diag.setColumn(args.diag, spec.column);
                    return error.BloomFilterUnsupportedColumn;
                }
                leaves[ci] = spec.fpp;
            },
            .computed => |c| if (c.expr.isBoolean()) {
                Diag.setColumn(args.diag, spec.column);
                return error.BloomFilterUnsupportedColumn;
            },
        }
        outputs[i] = spec.fpp;
    }
    return .{ .outputs = outputs, .leaves = leaves };
}

/// The output column `name` names: its exact name, else the one name equal to it ignoring ASCII case.
fn outputIndex(names: []const []const u8, name: []const u8) ?usize {
    for (names, 0..) |n, i| if (std.mem.eql(u8, n, name)) return i;
    var found: ?usize = null;
    for (names, 0..) |n, i| if (std.ascii.eqlIgnoreCase(n, name)) {
        if (found != null) return null;
        found = i;
    };
    return found;
}

/// The one codec the written column chunks share, `none_written` when there
/// are none, or null when they differ.
fn writtenCodec(rgs: []const schema.RowGroup, none_written: schema.CompressionCodec) ?schema.CompressionCodec {
    var seen: ?schema.CompressionCodec = null;
    for (rgs) |rg| for (rg.columns.items) |chunk| {
        const md = chunk.meta_data orelse continue;
        if (seen) |c| {
            if (c != md.codec) return null;
        } else seen = md.codec;
    };
    return seen orelse none_written;
}

/// A write answers or refuses alike whatever the page cache holds. Its first choice reads a cold input through the
/// reader only when every row group fits a producer's share (`input.readerFits`); the guarantee is the retry. A run
/// over the reader that the budget refuses is run again over the mapping, as a resident input is read, once its output
/// is gone: a path it created is removed as it fails, an S3 upload aborted, and the caller's own unpublished temp
/// file (`QueryArgs.output_restartable`) truncated here. A descriptor it cannot restart (stdout, a pipe) may already
/// have passed bytes on, so under an explicit `--max-memory` such a write takes the mapping from the start.
///
/// The retry is a fresh run, and owns everything the refused one had: its own plan cache (the first run's binding
/// lives in that run's arena, freed as it returned), and the caller's diagnostic as it was before the first run (which
/// its unwinding may have filled with a decode site of its own), so it reports exactly what a mapped run would alone.
pub fn runWrite(ctx: Context, initial_args: QueryArgs, out_path: []const u8) !WriteResult {
    var cache: engine_types.bound_plan.Cache = .{};
    const args = initial_args.withPlanCache(&cache);
    var changed = false;
    const restartable = args.output_fd == null or args.output_restartable;
    var through_reader = false;
    const first: ?local_reader.Reason = if (!restartable and args.max_memory_explicit != null) .unrestartable_output else null;
    const diag_before: ?Diag = if (args.diag) |d| d.* else null;
    return runWriteOver(ctx, args, out_path, &changed, first, &through_reader) catch |err| {
        if (changed) return error.InputChanged;
        if (err != error.ExceededMemoryBudget or !through_reader or !restartable) return err;
        if (args.output_fd) |fd| try local_fs.truncateToStart(fd);
        if (args.diag) |d| d.* = diag_before.?;
        var retry_cache: engine_types.bound_plan.Cache = .{};
        const retry_args = initial_args.withPlanCache(&retry_cache);
        return runWriteOver(ctx, retry_args, out_path, &changed, .retry_mapped, &through_reader) catch |again|
            if (changed) error.InputChanged else again;
    };
}

/// As `executeAggregateOver`. `mapped`: the mapping for this reason, whatever the choice would be (`runWrite`);
/// `through_reader` says whether the run read a local input through the reader.
fn runWriteOver(
    ctx: Context,
    args_in: QueryArgs,
    out_path: []const u8,
    changed: *bool,
    mapped: ?local_reader.Reason,
    through_reader: *bool,
) !WriteResult {
    var arena_state = std.heap.ArenaAllocator.init(ctx.gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var t: Timings = .{};

    if (args_in.select != null and args_in.columns != null) return error.AggregateMutexWithSelect;
    switch (@import("../core/remote_url.zig").classifyAzureOpenQuery(out_path)) {
        .damaged_sas => {
            Diag.setInput(args_in.diag orelse ctx.diag, out_path, error.DamagedAzureSas);
            return error.DamagedAzureSas;
        },
        .params => {
            Diag.setInput(args_in.diag orelse ctx.diag, out_path, error.BadOutputUrl);
            return error.BadOutputUrl;
        },
        else => {},
    }

    // The write's ledger: any join builds, the local reader's row groups, the producers' decode and encode memory,
    // the row groups waiting for the writer and the filters the pool builds hold no more than the budget together.
    var ledger: core_memory.SharedBudget = .{ .limit = args_in.max_memory };
    defer if (args_in.profiler) |p| p.noteLedger(ledger.peak.load(.monotonic), args_in.max_memory);
    if (args_in.plan_cache) |c| {
        c.ledger = &ledger;
        c.tree_plans = ctx.tuning.tree_plans;
    }
    defer if (args_in.plan_cache) |c| {
        c.ledger = null;
        c.releaseProgram();
    };
    var args = args_in;
    const joined = try engine_join.prepare(ctx, arena, args_in, &ledger);
    defer if (joined) |j| if (!ctx.exit_after or std.debug.runtime_safety) j.release();
    errdefer if (ctx.exit_after and !std.debug.runtime_safety and args.remote_footers != null)
        if (joined) |j| j.release();
    if (joined) |j| {
        args.plan_source = j.source(args_in.plan_source.?);
        args.join = j;
    }

    // 1. Open all inputs (mmap or parallel s3 range-fetch w/ column
    //    pruning — same path runAggregate uses).
    const prof = profile.threadOf(args.profiler, .main);
    t.core.prof = prof;
    const t_open = nowMonoNs();
    var opened = try openInputs(ctx, arena, args, .{ .limit = s3FetchWindow(ctx.env, args.max_memory) });
    defer opened.deinit();
    if (args.observed_sources) |observed| {
        try opened.recordSources(observed, args.diag);
        if (joined) |j| try j.recordSources(observed, args.diag);
    }
    errdefer changed.* = !opened.whole() or if (joined) |j| std.meta.isError(j.intact()) else false;
    const t_open_end = nowMonoNs();
    t.read_ns = @intCast(t_open_end - t_open);
    profile.record(prof, .open_inputs, t_open, t_open_end, profile.args(.{args.inputs.len}));

    // 2. Parse meta of every file (cheap; serial), validate schemas
    //    against meta[0].
    const t_parse_start = nowMonoNs();
    const metas = try engine_join.Prepared.extendMetas(
        arena,
        try column_types.settle(arena, try materializeMetas(arena, opened, args.diag, prof)),
        joined,
    );
    consumer.setDecodeFailure(null);
    errdefer consumer.resolveDecodeFailure(args.diag, metas, opened.inputs);
    const meta0 = &metas[0];
    // Same name is not enough: a byte-copy concatenation (and a shared footer) is only valid when the columns are
    // structurally identical, or the footer lies about the copied bytes.
    const tree0 = try schema_tree.SchemaTree.build(arena, meta0.schema.items);

    // 3. Parse --columns / --select / --filter against meta0 into the output columns and the leaves they read.
    var proj = try planProjection(arena, args, meta0);
    var parting: ?column_types.Parting = null;
    column_types.refuseRows(metas, proj.fetch, opened.inputs, args.diag, &parting) catch |err| {
        const at, const i, const m = if (parting) |p| .{ p.element, p.file, &metas[p.file] } else return err;
        // Name the input and the column where they part, as a scan's refusal does.
        if (at < meta0.schema.items.len and at < m.schema.items.len) {
            var first: Text = .{};
            var other: Text = .{};
            describeElement(&first, meta0.schema.items[at]);
            describeElement(&other, m.schema.items[at]);
            Diag.setInput(args.diag, opened.inputs[i].name, null);
            Diag.set(args.diag, first.get(), .{ .schema_mismatch = .{
                .file = i,
                .first_input = @import("../core/remote_url.zig").stripQuery(opened.inputs[0].name),
                .other = other,
            } });
        }
        return err;
    };
    const blooms = try resolveBlooms(arena, args, &proj, meta0);
    const kept_set = proj.kept_set;
    const kept_arr = proj.kept;
    const fetch_arr = proj.fetch;
    const select_schema = proj.select_items != null or proj.any_computed;
    const filter_opt = proj.filter;
    const output_specs = proj.output_specs;
    const num_leaves = kept_arr.len;
    var probed = opened.membership;
    probed.add(try loadLocalMembership(arena, opened, metas, filter_opt, args.scan_all, true));
    const t_parse_end = nowMonoNs();
    t.parse_ns = @intCast(t_parse_end - t_parse_start);
    profile.record(prof, .parse_query, t_parse_start, t_parse_end, profile.args(.{}));
    if (args.profiler) |p| p.setColumnsFromMeta(meta0);

    var kept_in_order: std.ArrayList(usize) = .empty;
    for (kept_arr, 0..) |b, i| if (b) try kept_in_order.append(arena, i);

    // Local inputs are read as the scan reads them (`input.chooseLocalIo`): a cold planned read goes through the
    // reader, ahead of every write path below, each of which waits on a row group's gate and gives it back once
    // it is written; a resident one stays on the mapping. Off Linux there is no reader.
    const on_linux = @import("builtin").os.tag == .linux;
    var io_policy = local_reader.Policy.fromEnv(ctx.env);
    io_policy.cache = args.cache;
    // A row group past the smallest decode share a producer can have is sliced on the writer, which over the reader
    // would need more of the budget than the mapping gives it: such a write reads through the mapping
    // (`input.readerFits`).
    const whole: input.WholeDecode = .{ .cols = fetch_arr, .share = window_mod.producerShareFloor(ctx, args) };
    // A local output is made here, before the read policy, so the filesystem can be asked whether it shares blocks.
    // Until the sink owns it, a failure removes it.
    const out_is_s3 = s3.isRemoteUrl(out_path);
    var made_fd: ?local_fs.fd_t = if (!out_is_s3 and args.output_fd == null) try createFile(out_path) else null;
    errdefer if (made_fd) |fd| {
        local_fs.close(fd);
        local_fs.removeFile(out_path);
    };
    // A descriptor the caller handed over is probed only when zpq may empty it (its publication's own staging file).
    const owned_out: ?local_fs.fd_t = made_fd orelse if (args.output_restartable) args.output_fd else null;
    const shares = !out_is_s3 and try sharesBlocks(ctx, opened, owned_out);
    // A file whose columns were settled at other types than it stores is re-encoded: its chunks are not what the output
    // declares.
    const settled = for (metas) |*m| {
        if (column_types.converted(m, fetch_arr)) break true;
    } else false;
    const copies = args.join == null and !settled and copiesOnly(args, proj, blooms);
    const range_copy: ?local_reader.Reason = if (shares and copies) .range_copy else null;
    const io_mapped = mapped orelse range_copy;
    const io = try input.chooseLocalIo(ctx.gpa, arena, args, opened, metas, io_policy, whole, io_mapped, prof);
    through_reader.* = io.choice.mode != .mmap;
    // Declared after `opened`, so it is torn down (its threads joined) before the mappings go.
    var reader: ?*local_reader.Reader = null;
    defer if (on_linux) if (reader) |rd| rd.destroy();
    // Never more than a quarter of the remaining budget ahead (a row group larger still reads, alone): the window's floor
    // suits a scan, but a write's filters and encoders draw on the same ledger and would be refused beside it.
    const reader_cap = (args.max_memory -| ledger.used.load(.monotonic)) / 4;
    const write_inputs = try input.localReaderInputs(ctx, arena, args, opened, io, &ledger, reader_cap, &reader);
    const t_reader = nowMonoNs();
    defer if (on_linux) if (reader) |rd| profile.record(prof, .local_read, t_reader, nowMonoNs(), profile.args(.{
        @as(u64, if (io.choice.mode == .uring) 2 else 1),
        rd.stats.bytes.load(.monotonic),
        rd.threads.items.len,
        rd.stats.stalls.load(.monotonic),
        rd.stats.stall_ns.load(.monotonic),
        rd.stats.window_waits.load(.monotonic),
    }));
    if (on_linux) if (reader) |rd| {
        try rd.start();
        // A row group the plan pruned holds no range; nothing waits on it.
        rd.releasePruned();
        const b = rd.backends();
        profile.record(prof, .local_backend, t_reader, t_reader, profile.args(.{
            b.uring_threads,
            b.pread_threads,
            b.direct_files,
            b.buffered_files,
        }));
    };

    // zstd pages are compressed per the destination's priority; the modes they take are counted for the profile.
    const priority = args.compress_priority;
    var zstd_counts: compression.ZstdModeCounts = .{};
    const zstd: compression.ZstdPlan = .{ .lambda = priority.lambda(), .counts = &zstd_counts };

    // 4. Open output sink: local fd or s3 multipart.
    var out: Output = .{ .path = out_path };
    defer out.deinit();
    // The sink takes over the descriptor made above, and with it removing the file on failure.
    try out.open(ctx, arena, args, .{ .fd = made_fd, .share = shares });
    made_fd = null;
    const sink = out.sink;

    // 5. Stream output. PAR1 magic, then per-file × per-RG
    //    encodeRG/copyRG, then footer.
    var out_offset: u64 = 0;
    t.output_started_ns = nowMonoNs();
    try sink.write(&PAR1);
    out_offset += PAR1.len;

    // `--select` always re-encodes: the byte-copy fastpath copies every column
    // chunk in leaf order with `kept_set == null`, but a select builds the
    // footer schema from only the selected/reordered columns — so a pure
    // passthrough `--select "a,b"` would emit a footer that disagrees with the
    // copied row-group data (N chunks, M<N columns). Routing it through the
    // encoder makes the footer match what's written. (`--columns` keeps the
    // fast lossless subset path via `kept_set`.)
    var need_encoder = filter_opt != null or select_schema or settled or args.join != null;
    // Byte-copied bounds keep their source's column order. Inputs that disagree on one leave no footer that is
    // truthful for every row group, so re-encode, which writes every bound in TYPE_DEFINED_ORDER.
    if (!need_encoder) {
        const all = try arena.alloc(*const schema.FileMetaData, metas.len);
        for (metas, all) |*m, *p| p.* = m;
        const kept_map: ?[]const usize = if (kept_set != null) kept_in_order.items else null;
        const check_schema: ?[]const schema.SchemaElement = if (kept_map) |km| blk: {
            const elems = try arena.alloc(schema.SchemaElement, km.len + 1);
            elems[0] = meta0.schema.items[0];
            elems[0].num_children = @intCast(km.len);
            for (km, elems[1..]) |src_ci, *dst| {
                dst.* = metadata.leafSchemaElement(meta0, src_ci) orelse break :blk null;
                dst.num_children = null;
            }
            break :blk elems;
        } else meta0.schema.items;
        if (check_schema) |cs| {
            _ = schema.FileMetaData.outputColumnOrdersForSchema(arena, cs, kept_map, all, false) catch |err| switch (err) {
                error.ColumnOrderMismatch => need_encoder = true,
                else => return err,
            };
        } else {
            need_encoder = true;
        }
    }

    // Re-encoding a nested (repeated) column would drop its rep-levels — the
    // OutputAggregator carries only values/def-levels — yielding pages whose
    // decoded level counts disagree with the header while the footer still
    // describes nested data. Reject loudly instead of writing corrupt output.
    // (Pure SELECT * / `--columns` byte-copy nested columns intact via the
    // fastpath, which never decodes.)
    if (need_encoder) {
        for (output_specs) |spec| switch (spec) {
            // From the schema, never a row group: the first input may have none, and the guards with it.
            .passthrough => |pt| {
                const ci = pt.ci;
                if (ci >= num_leaves) continue;
                const leaf = tree0.leaves[ci];
                if (leaf.type == .INT96)
                    return error.INT96ReencodeNotSupported;
                if (leaf.max_rep > 0)
                    return error.NestedReencodeNotSupported;
                if (metadata.leafSchemaElement(meta0, ci)) |elem| {
                    if (decimal_mod.kindFromSchema(&elem)) |k| {
                        if (k.physical == .BYTE_ARRAY and k.precision > 38) {
                            Diag.setColumn(args.diag, elem.name);
                            return error.UnsupportedDecimalPrecision;
                        }
                    }
                }
            },
            .computed => {},
        };
    }

    // The re-encode path (need_encoder) fans row groups across the Io pool
    // below; the byte copy writes on one thread, its filters built beside it. win_slots hold
    // the small per-row-group footer metadata (on private arenas) that the
    // footer write further down still references, so they are freed at function
    // scope, AFTER the footer is built. (The bulk encoded bytes are freed
    // earlier, by the windowed writer.)
    const kept_opt: ?[]const bool = if (kept_set != null) kept_arr else null;
    var rows: WriteRows = .{
        .ctx = ctx,
        .arena = arena,
        .args = args,
        .inputs = write_inputs,
        // Without shared blocks a range copy is no better than the copy loop: the inputs are read and written.
        .input_fds = if (shares) try inputFds(arena, opened) else &.{},
        .input_local = try inputLocal(arena, opened),
        .ledger = &ledger,
        .metas = metas,
        .meta0 = meta0,
        .prof = prof,
        .kept_opt = kept_opt,
        .kept_set = kept_set,
        .kept_arr = kept_arr,
        .fetch_arr = fetch_arr,
        .filter_opt = filter_opt,
        .output_specs = output_specs,
        .select_schema = select_schema,
        .num_leaves = num_leaves,
        .need_encoder = need_encoder,
        .zstd = zstd,
        .blooms = blooms,
        .sink = sink,
        .out_offset = out_offset,
        .t = &t,
    };
    defer rows.deinit();

    if (args.diag) |diag| diag.execution_started = true;
    const t_scan = nowMonoNs();
    rows.run() catch |err| {
        if (reader) |rd| rd.reportFailure(err, args.diag);
        return err;
    };

    if (args.codec == .ZSTD) {
        var pages: [4]u64 = undefined;
        for (&pages, &zstd_counts.pages) |*n, *c| n.* = c.load(.monotonic);
        const now = nowMonoNs();
        profile.record(prof, .zstd_plan, now, now, profile.args(.{
            @backingInt(priority), pages[0], pages[1], pages[2], pages[3], zstd_counts.rechecked.load(.monotonic),
        }));
    }

    // 6. Page indexes of the re-encoded chunks and Bloom filters after the row groups, then the footer.
    const t_footer = nowMonoNs();
    t.decode_wall_ns = @intCast(t_footer - t_scan);
    try rows.writeFooter(tree0, kept_in_order.items, t_footer);

    // Publish only after the sink has reported completion, and only what was read of inputs that stayed whole.
    try opened.intact();
    if (joined) |j| try j.intact();
    if (try out.finish()) |mp_stats| {
        t.mp_complete_ns = mp_stats.complete_ns;
        t.mp_await_ns = mp_stats.await_ns;
    }

    return .{
        .codec = writtenCodec(rows.new_row_groups.items, args.codec orelse .SNAPPY),
        .files_in = opened.inputs.len,
        .rows_in = rows.rows_in,
        .rows_scanned = rows.rows_in - rows.rows_pruned,
        .rows_matched = rows.rows_kept,
        .bytes_in = rows.bytes_in,
        .bytes_out = rows.out_offset,
        .row_groups_in = rows.rgs_in,
        .row_groups_kept = rows.rg_kept,
        .row_groups_pruned = rows.rgs_pruned,
        .membership = probed,
        .timings = t,
    };
}

/// Row-group output and its footer share the slot arenas until the footer has been written.
const WriteRows = struct {
    ctx: Context,
    arena: std.mem.Allocator,
    args: QueryArgs,
    /// What the row groups are read from: the mapping's inputs, or the local reader's, gated per row group.
    inputs: []const scan.Input,
    /// Each input's open file, when it is local and its mapping kept the descriptor: what a byte copy range-copies.
    input_fds: []const ?local_fs.fd_t = &.{},
    /// Whether each input is a local file, whose chunk offsets are its own (an S3 input's are rebased into its fetch).
    input_local: []const bool = &.{},
    ledger: *core_memory.SharedBudget,
    metas: []const schema.FileMetaData,
    meta0: *const schema.FileMetaData,
    prof: ?*profile.Thread,
    kept_opt: ?[]const bool,
    kept_set: ?[]const bool,
    kept_arr: []const bool,
    fetch_arr: []const bool,
    filter_opt: ?filter_ast.Filter,
    output_specs: []const consumer.OutputCol,
    select_schema: bool,
    num_leaves: usize,
    need_encoder: bool,
    zstd: compression.ZstdPlan,
    blooms: BloomPlan,
    sink: streaming.Sink,
    out_offset: u64,
    t: *Timings,
    rows_in: i64 = 0,
    rows_pruned: i64 = 0,
    rows_kept: i64 = 0,
    rgs_in: usize = 0,
    rgs_pruned: usize = 0,
    rg_kept: usize = 0,
    bytes_in: u64 = 0,
    new_row_groups: std.ArrayList(schema.RowGroup) = .empty,
    copied_from: std.ArrayList(*const schema.FileMetaData) = .empty,
    win_slots: []Slot = &.{},
    page_indexes: page_index.Deferred = .{},
    has_coalesced: bool = false,

    fn copySource(self: *WriteRows, s: fastpath.coalesce.Source) !void {
        const written = try consumer.copyRG(self.arena, s.rg, .{
            .bytes = s.bytes,
            .byte_origin = 0,
            .fd = s.fd,
            .file_offsets = s.file_offsets,
            .file_offset_delta = s.file_offset_delta,
        }, if (self.kept_set != null) self.kept_arr else null, self.sink, &self.out_offset, &self.t.core, true, null, .{
            .fpp = self.blooms.leaves,
            .meta = s.meta,
            .scratch = self.ctx.gpa,
            .strip_carried_claims = self.args.scan_all,
        });
        if (written.rg) |rg| {
            try self.new_row_groups.append(self.arena, rg);
            self.rg_kept += 1;
        }
        self.rows_kept += written.surviving_rows;
    }

    fn flushSources(self: *WriteRows, scratch: *std.heap.ArenaAllocator, sources: []const fastpath.coalesce.Source, kept: ?[]const usize) !void {
        var at: usize = 0;
        while (at < sources.len) {
            var used = sources.len - at;
            while (used > 1) : (used -= 1) {
                // Keep a bounded working set across groups instead of faulting and unmapping every dictionary map.
                defer _ = scratch.reset(.{ .retain_with_limit = self.args.max_memory / 4 });
                const candidate = fastpath.coalesce.Plan.init(scratch.allocator(), sources[at..][0..used], kept, .{ .filter_fpp = self.blooms.leaves, .strip_carried_claims = self.args.scan_all }) catch |err|
                    switch (err) {
                        error.OutOfMemory => blk: {
                            _ = scratch.reset(.free_all);
                            break :blk null;
                        },
                        else => return err,
                    };
                if (candidate) |plan| {
                    var out: streaming.SinkOut = .{ .sink = self.sink, .offset = @intCast(self.out_offset) };
                    const merged = try plan.write(self.arena, &out);
                    self.out_offset = out.offset;
                    try self.new_row_groups.append(self.arena, merged);
                    self.rows_kept += merged.num_rows;
                    self.rg_kept += 1;
                    self.has_coalesced = true;
                    break;
                }
            } else try self.copySource(sources[at]);
            at += used;
        }
    }

    fn stageSource(self: *WriteRows, a: std.mem.Allocator, parent: std.mem.Allocator, sources: *std.ArrayList(fastpath.coalesce.Source), source: fastpath.coalesce.Source, own: bool) !void {
        var held = try consumer.prepareCoalesceSource(a, parent, source, self.blooms.leaves, self.args.scan_all);
        if (own) held = try held.ownProjected(a, self.kept_opt);
        try sources.append(a, held);
    }

    fn coalesceSources(self: *WriteRows) !void {
        var charged: core_memory.Charged = .{ .child = self.ctx.gpa, .budget = self.ledger };
        const parent = charged.allocator();
        var kept: ?[]usize = null;
        defer if (kept) |k| parent.free(k);
        if (self.kept_set != null) {
            var count: usize = 0;
            for (self.kept_arr) |b| {
                if (b) count += 1;
            }
            kept = try parent.alloc(usize, count);
            var at: usize = 0;
            for (self.kept_arr, 0..) |b, ci| if (b) {
                kept.?[at] = ci;
                at += 1;
            };
        }
        var pending = std.heap.ArenaAllocator.init(parent);
        defer pending.deinit();
        var scratch = std.heap.ArenaAllocator.init(parent);
        defer scratch.deinit();
        var sources: std.ArrayList(fastpath.coalesce.Source) = .empty;
        var rows: u64 = 0;
        var encoded_bytes: u64 = 0;
        const limits = self.args.row_group.under(self.args.max_memory_explicit);
        const target: fastpath.coalesce.Target = .{ .rows = limits.rows, .encoded_uncompressed_bytes = limits.bytes };
        for (self.inputs, self.metas, 0..) |in, *meta, ii| {
            self.bytes_in += in.bytes.len;
            for (meta.row_groups.items, 0..) |*rg, ri| {
                self.rgs_in += 1;
                self.rows_in += rg.num_rows;
                const nr: u64 = @intCast(rg.num_rows);
                const nb = try self.keptBytes(rg);
                const whole = target.reached(nr, nb);
                // A merge never carries a group past the target: a source that would starts the next group, so groups
                // near it (DuckDB's 122,880 rows) are byte-copied, not page-merged into pairs twice the target.
                if ((whole or !fits(target, rows + nr, encoded_bytes +| nb)) and sources.items.len > 0) {
                    try self.flushSources(&scratch, sources.items, kept);
                    _ = pending.reset(.free_all);
                    sources = .empty;
                    rows = 0;
                    encoded_bytes = 0;
                }
                if (in.gate) |g| try g.wait(g.ctx, ri);
                // Release before waiting for the next fetch: retaining several gates can exhaust a one-group window.
                defer if (in.gate) |g| g.done(g.ctx, ri, 1);
                const source: fastpath.coalesce.Source = .{ .bytes = in.bytes, .meta = meta, .rg = rg, .fd = self.inputFd(ii), .file_offsets = self.fileOffsets(ii) };
                // A group the next one cannot join is copied as it stands, never staged (a gated input's staging
                // copies its bytes).
                const next = self.nextGroup(ii, ri);
                const alone = sources.items.len == 0 and
                    if (next) |n| !fits(target, nr + @as(u64, @intCast(n.num_rows)), nb +| try self.keptBytes(n)) else true;
                if (whole or alone) {
                    try self.copySource(source);
                    continue;
                }
                self.stageSource(pending.allocator(), parent, &sources, source, in.gate != null) catch |err| {
                    if (err != error.OutOfMemory) return err;
                    _ = scratch.reset(.free_all);
                    try self.flushSources(&scratch, sources.items, kept);
                    _ = scratch.reset(.free_all);
                    _ = pending.reset(.free_all);
                    sources = .empty;
                    rows = 0;
                    encoded_bytes = 0;
                    try self.copySource(source);
                    continue;
                };
                rows += nr;
                encoded_bytes +|= nb;
                if (target.reached(rows, encoded_bytes)) {
                    try self.flushSources(&scratch, sources.items, kept);
                    _ = pending.reset(.free_all);
                    sources = .empty;
                    rows = 0;
                    encoded_bytes = 0;
                }
            }
        }
        try self.flushSources(&scratch, sources.items, kept);
        for (self.metas) |*m| try self.copied_from.append(self.arena, m);
    }

    fn fits(target: fastpath.coalesce.Target, rows: u64, bytes: u64) bool {
        return rows <= target.rows and bytes <= target.encoded_uncompressed_bytes;
    }

    /// The kept columns' encoded uncompressed bytes: what a merge accounts a source group at.
    fn keptBytes(self: *const WriteRows, rg: *const schema.RowGroup) !u64 {
        var nb: u64 = 0;
        for (rg.columns.items, 0..) |c, ci| {
            if (self.kept_set != null and !self.kept_arr[ci]) continue;
            nb +|= @intCast(@max(0, (c.meta_data orelse return error.InvalidColumnOffsets).total_uncompressed_size));
        }
        return nb;
    }

    /// The source group after input `ii`'s group `ri`, in write order across inputs.
    fn nextGroup(self: *const WriteRows, ii: usize, ri: usize) ?*const schema.RowGroup {
        var i = ii;
        var r = ri + 1;
        while (i < self.metas.len) : ({
            i += 1;
            r = 0;
        }) if (r < self.metas[i].row_groups.items.len) return &self.metas[i].row_groups.items[r];
        return null;
    }

    fn inputFd(self: *const WriteRows, i: usize) ?local_fs.fd_t {
        return if (i < self.input_fds.len) self.input_fds[i] else null;
    }

    fn fileOffsets(self: *const WriteRows, i: usize) bool {
        return i < self.input_local.len and self.input_local[i];
    }

    fn deinit(self: *WriteRows) void {
        for (self.win_slots) |*slot| slot.meta_arena.deinit();
    }

    fn run(self: *WriteRows) !void {
        if (!self.need_encoder and self.args.codec != null and anyChunkNeedsRecompress(self.metas, self.kept_opt, self.args.codec.?)) {
            // Byte copy with a codec change: recompression is CPU-bound, so row groups fan out across the CPU budget
            // behind a byte window, as the re-encode path below does.
            var jobs: std.ArrayList(RGJob) = .empty;
            for (self.inputs, self.metas, 0..) |in, *meta_p, ii| {
                self.bytes_in += in.bytes.len;
                for (meta_p.row_groups.items, 0..) |*src_rg, ri| {
                    self.rgs_in += 1;
                    self.rows_in += src_rg.num_rows;
                    try jobs.append(self.arena, .{
                        .bytes = in.bytes,
                        .meta = meta_p,
                        .rg = src_rg,
                        .fd = self.inputFd(ii),
                        .file_offsets = self.fileOffsets(ii),
                        .file_index = ii,
                        .rg_index = self.rgs_in - 1,
                        .gate = in.gate,
                        .file_rg = ri,
                    });
                }
            }
            for (self.metas) |*m| try self.copied_from.append(self.arena, m);
            if (jobs.items.len > 0) {
                const sizing = writeWindow(self.ctx, self.args, jobs.items);
                const window = sizing.window;
                const slots = try self.arena.alloc(RecompressSlot, jobs.items.len);
                for (slots) |*sl| sl.* = .{ .arena = std.heap.ArenaAllocator.init(self.ctx.gpa) };
                defer for (slots) |*sl| sl.arena.deinit();
                var window_sem: std.Io.Semaphore = .{ .permits = sizing.units };
                var completions_sem: std.Io.Semaphore = .{ .permits = 0 };
                var rw = RecompressCtx{
                    .worker_io = self.ctx.worker_io,
                    .win_unit = sizing.unit,
                    .win_units = sizing.units,
                    .gpa = self.ctx.gpa,
                    .jobs = jobs.items,
                    .kept = self.kept_opt,
                    .codec = self.args.codec.?,
                    .zstd = self.zstd,
                    .bloom_leaves = self.blooms.leaves,
                    .dictionary_bloom = self.args.bloom_filters_enabled,
                    .strip_carried_claims = self.args.scan_all,
                    .slots = slots,
                    .window = &window_sem,
                    .completions = &completions_sem,
                    .sink = self.sink,
                    .out_offset = self.out_offset,
                    .new_row_groups = &self.new_row_groups,
                    .arena = self.arena,
                    .profiler = self.args.profiler,
                };
                const effective = sizing.workers;
                // The output in flight is a quarter of the budget, shared by the row groups recompressing at once.
                rw.share = self.args.max_memory / 4 / @max(1, effective);
                rw.page_workers = @max(1, sizing.budget / @max(1, effective));
                const re_span = profile.Span.begin(self.prof);
                defer re_span.end(.reencode, profile.args(.{ jobs.items.len, effective, window }));
                try runWindowed(RecompressCtx, &rw, jobs.items.len, effective);
                self.out_offset = rw.out_offset;
                self.rows_kept += rw.rows_kept;
                self.rg_kept += rw.rgs_kept;
                self.t.core.sink_ns += rw.core.sink_ns;
                self.t.core.encode_ns += rw.core.encode_ns;
                consumer.addCopyCounts(&self.t.core, rw.core);
            }
        } else if (!self.need_encoder) {
            try self.coalesceSources();
        } else {
            // Windowed re-encode: one path for all environments. Concurrency is
            // bounded by the CPU budget (quota- and Lambda-aware); in-flight
            // memory is bounded by a sliding window (W row groups). No env gate —
            // the two knobs below size themselves from the environment.

            // Byte-copy passthrough eligibility: a fully-passing row group
            // (Decision.always_match) can be copied verbatim instead of
            // decoded/filtered/re-encoded — but only for a plain filter over
            // passthrough columns. A reordering `--select` or a DECIMAL output
            // (which the footer coerces on re-encode) would make a byte-copied RG
            // disagree with the footer, so exclude those.
            var has_widened_output = false;
            if (!self.select_schema and self.filter_opt != null) {
                for (0..self.num_leaves) |ci| {
                    if (!self.kept_arr[ci]) continue;
                    const e = metadata.leafSchemaElement(self.meta0, ci) orelse continue;
                    if (decimal_mod.kindFromSchema(&e) != null or schema.isFloat16(e)) {
                        has_widened_output = true;
                        break;
                    }
                }
            }
            const bytecopy_ok = self.args.join == null and !self.select_schema and self.filter_opt != null and !has_widened_output;

            // 1. Collect surviving row groups (serial, cheap stats-only pruning).
            var jobs: std.ArrayList(RGJob) = .empty;
            for (self.inputs, 0..) |in, ii| {
                self.bytes_in += in.bytes.len;
                const meta_p = &self.metas[ii];
                for (meta_p.row_groups.items, 0..) |*src_rg, ri| {
                    self.rgs_in += 1;
                    self.rows_in += src_rg.num_rows;
                    var passthrough = false;
                    if (self.filter_opt) |f| if (!self.args.scan_all) {
                        const d = filter_prune.pruneRowGroup(src_rg, f, meta_p);
                        if (d == .skip) {
                            self.rgs_pruned += 1;
                            self.rows_pruned += src_rg.num_rows;
                            skipRowGroup(in, ri);
                            continue;
                        }
                        // Byte-copy preserves the source codec, so it may only stand
                        // in for a re-encode when the requested --codec already
                        // matches every kept column (else re-encode to honor it).
                        // ...and only when its bounds are in the TYPE_DEFINED_ORDER the re-encoded row groups declare.
                        if (bytecopy_ok and d == .always_match and !column_types.converted(meta_p, self.fetch_arr) and
                            keptColumnsUseCodec(src_rg, self.kept_arr, self.args.codec orelse .SNAPPY) and
                            meta_p.keptLeavesTypeDefined(self.kept_arr))
                            passthrough = true;
                    };
                    if (passthrough and (self.copied_from.items.len == 0 or self.copied_from.getLast() != meta_p))
                        try self.copied_from.append(self.arena, meta_p);
                    try jobs.append(self.arena, .{
                        .bytes = in.bytes,
                        .meta = meta_p,
                        .rg = src_rg,
                        .passthrough = passthrough,
                        .fd = self.inputFd(ii),
                        .file_offsets = self.fileOffsets(ii),
                        .file_index = ii,
                        .rg_index = self.rgs_in - 1,
                        .gate = in.gate,
                        .file_rg = ri,
                    });
                }
            }

            if (jobs.items.len > 0) {
                // 2. Size the two knobs from the environment.
                const sizing = writeWindow(self.ctx, self.args, jobs.items);
                const window = sizing.window;
                const effective_async_budget = sizing.workers;

                // 3. Slots hold per-RG results; their meta arenas live to the footer.
                const slots = try self.arena.alloc(Slot, jobs.items.len);
                for (slots) |*s| s.* = .{ .meta_arena = std.heap.ArenaAllocator.init(self.ctx.gpa) };
                self.win_slots = slots;

                // The write's ledger (`runWriteOver`), past each producer's first huge page.
                const ledger = self.ledger;
                var memory: core_memory.Charged = .{ .child = self.ctx.gpa, .budget = ledger };
                var slicing: core_memory.Charged = .{ .child = std.heap.page_allocator, .budget = ledger };
                var lean_ledger: core_memory.SharedBudget = .{ .limit = core_memory.lean_decode };
                var lean: core_memory.Charged = .{ .child = std.heap.page_allocator, .budget = &lean_ledger };
                const regions = try self.arena.alloc(WorkRegions, @max(effective_async_budget, 1) + sizing.budget + 1);
                for (regions) |*r| {
                    r.* = .init(self.ctx.gpa);
                    r.rows.budget = ledger;
                    r.work.budget = ledger;
                    r.rows.allowance = huge_pages.huge_page_size;
                }
                defer for (regions) |*r| r.deinit();
                var window_sem: std.Io.Semaphore = .{ .permits = sizing.units };
                var completions_sem: std.Io.Semaphore = .{ .permits = 0 };
                const early_arr = try self.arena.alloc(bool, self.fetch_arr.len);
                @memset(early_arr, false);
                if (self.filter_opt) |f| filter_ast.markColumns(f, early_arr);
                for (self.output_specs) |spec| if (spec == .computed) spec.computed.expr.collectColumns(early_arr);
                // Every piece's aggregator has these leaves; the row groups cut from them are written under them.
                const out_agg = try consumer.initOutputAggregator(self.arena, self.meta0, self.output_specs);
                var w = WinCtx{
                    .worker_io = self.ctx.worker_io,
                    .rg_target = self.args.row_group.under(self.args.max_memory_explicit),
                    .early_arr = early_arr,
                    .out_elems = out_agg.schema_elems,
                    .out_paths = out_agg.paths,
                    .page_indexes = &self.page_indexes,
                    .memory = &memory,
                    .slicing = &slicing,
                    .lean = &lean,
                    .win_unit = sizing.unit,
                    .win_units = sizing.units,
                    .gpa = self.ctx.gpa,
                    .jobs = jobs.items,
                    .filter = self.filter_opt,
                    .fetch_arr = self.fetch_arr,
                    .output_specs = self.output_specs,
                    .kept_set = self.kept_set,
                    .codec = self.args.codec orelse .SNAPPY,
                    .zstd = self.zstd,
                    .parquet_version = self.args.parquet_version,
                    .decode_options = .{ .fast_levels = self.args.fast_levels, .expand_limit = self.args.max_memory },
                    .bloom_outputs = self.blooms.outputs,
                    .bloom_leaves = self.blooms.leaves,
                    .dictionary_bloom = self.args.bloom_filters_enabled,
                    .slots = slots,
                    .regions = regions,
                    .window = &window_sem,
                    .completions = &completions_sem,
                    .sink = self.sink,
                    .out_offset = self.out_offset,
                    .new_row_groups = &self.new_row_groups,
                    .arena = self.arena,
                    .profiler = self.args.profiler,
                    .diag = self.args.diag,
                    // Leave room for the executor beside whole producer pieces; wide input need not take the serial
                    // slice path merely because few input groups are available. Output boundaries remain unchanged.
                    .decode_share = self.args.max_memory / 2 / @max(1, effective_async_budget),
                };
                // Set once, before any producer: the pieces' arenas hold these addresses until they are freed.
                w.cpu_budget = sizing.budget;
                w.piece_pages = w.outAlloc();
                w.piece_pool = .{ .gpa = self.ctx.gpa, .rows_alloc = w.pieceAlloc(), .ledger = ledger };
                defer w.piece_pool.deinit();
                defer consumer.releaseSlicePool(&w.slice_pool);
                w.slicing_pages = slicing.allocator();
                w.lean_pages = lean.allocator();
                var encode_scratch: EncodeScratch = .{
                    .io = self.ctx.io,
                    .ledger = ledger,
                    .limit = @intCast(sizing.unit * sizing.units),
                };
                defer encode_scratch.deinit();
                w.encode_scratch = &encode_scratch;
                w.encode_pages = encode_scratch.allocator();
                const re_span = profile.Span.begin(self.prof);
                defer re_span.end(.reencode, profile.args(.{ jobs.items.len, effective_async_budget, window }));
                try runWindowedReencode(&w, effective_async_budget, self.ctx.env);
                self.out_offset = w.out_offset;
                self.rows_kept += w.rows_kept;
                self.rg_kept += w.rgs_kept;
                self.t.core.sink_ns += w.sink_ns;
                self.t.core.decode_ns += w.core.decode_ns;
                consumer.addCopyCounts(&self.t.core, w.core);
                self.t.core.eval_ns += w.core.eval_ns;
                self.t.core.encode_ns += w.core.encode_ns;
            }
        }
    }

    fn writeFooter(
        self: *WriteRows,
        tree0: schema_tree.SchemaTree,
        kept_in_order: []const usize,
        t_footer: i64,
    ) !void {
        const footer_span = profile.Span.begin(self.prof);
        var new_schema_items = self.meta0.schema;
        if (self.select_schema) {
            // Build a flat schema for --select. Each output_spec produces
            // one leaf in the output. (Lifted from cli/query.zig.)
            new_schema_items = try buildSelectSchema(self.arena, self.meta0, self.output_specs);
        } else if (self.kept_set) |_| {
            const kept_u32 = try self.arena.alloc(u32, kept_in_order.len);
            for (kept_in_order, 0..) |idx, i| kept_u32[i] = @intCast(idx);
            const projected = try tree0.projectSubset(self.arena, kept_u32);
            new_schema_items = try projected.writeFlatThrift(self.arena);
        }

        // When re-encoding, BYTE_ARRAY-backed decimals are emitted as FIXED_LEN_BYTE_ARRAY
        // of the minimal width for their precision. Align the footer schema leaves so the
        // schema agrees with the on-disk column chunks. Byte-copy passthrough
        // (need_encoder=false) preserves the original BYTE_ARRAY encoding untouched.
        if (self.need_encoder) {
            coerceByteArrayDecimalLeavesToFlba(&new_schema_items);
            coerceFloat16LeavesToDouble(&new_schema_items);
        }

        // Output structural invariant — ALWAYS ON, even under ReleaseFast.
        // Every row group must carry exactly one column chunk per footer
        // leaf. If the footer leaf count and emitted chunks disagree, strict
        // readers reject the file. This guard must survive ReleaseFast, so it
        // is an error instead of a debug assert.
        const footer_leaves = invariant.footerLeafCount(new_schema_items.items);
        const kept_map: ?[]const usize = if (!self.select_schema and self.kept_set != null) kept_in_order else null;
        // Encoded, coalesced, or --scan-all output makes the file zpq's (row groups copied beside it keep only bounds
        // no writer quirk reads differently, and unordered leaves drop bounds + ColumnIndex before page indexes are
        // written); a pure byte copy or recompression stays its source's.
        const strip_claims = self.need_encoder or self.has_coalesced or self.args.scan_all;
        if (strip_claims) {
            for (self.new_row_groups.items) |*rg| {
                var it = schema.LeafIterator.init(new_schema_items.items);
                var j: usize = 0;
                while (it.next()) |leaf| : (j += 1) {
                    if (j >= rg.columns.items.len) continue;
                    const c = &rg.columns.items[j];
                    schema.dropForeignDeprecatedBounds(c);
                    if (!leaf.element.boundOrder().hasOrder()) {
                        if (c.meta_data) |*cm| {
                            if (cm.statistics) |*st| st.stripBounds();
                        }
                        c.column_index_out = &.{};
                    }
                    if (c.offset_index_out.len == 0) {
                        c.column_index_out = &.{};
                    }
                }
            }
        }
        {
            var so: streaming.SinkOut = .{ .sink = self.sink, .offset = @intCast(self.out_offset) };
            try self.page_indexes.write(self.arena, &so, self.new_row_groups.items);
            try fastpath.placeFilters(&so, self.new_row_groups.items);
            self.out_offset = so.offset;
        }
        const new_meta: schema.FileMetaData = .{
            .version = self.args.parquet_version.footer(),
            .schema = new_schema_items,
            .num_rows = self.rows_kept,
            .created_by = if (strip_claims) schema.ZPQ_CREATED_BY else self.meta0.created_by,
            .row_groups = self.new_row_groups,
            .column_orders = try schema.FileMetaData.outputColumnOrdersForSchemaWith(
                self.arena,
                new_schema_items.items,
                kept_map,
                self.copied_from.items,
                self.need_encoder,
                strip_claims,
            ),
        };

        for (self.new_row_groups.items) |rg_chk| {
            if (rg_chk.columns.items.len != footer_leaves) return error.FooterSchemaChunkMismatch;
        }

        var w: thrift.Writer = .init(self.arena);
        defer w.deinit();
        try new_meta.write(&w);
        const footer_bytes = w.bytes();
        try self.sink.write(footer_bytes);
        self.out_offset += footer_bytes.len;
        var len_bytes: [4]u8 = undefined;
        std.mem.writeInt(u32, &len_bytes, std.math.cast(u32, footer_bytes.len) orelse return error.TooLarge, .little);
        try self.sink.write(&len_bytes);
        self.out_offset += len_bytes.len;
        try self.sink.write(&PAR1);
        self.out_offset += PAR1.len;
        self.t.footer_ns += @intCast(nowMonoNs() - t_footer);
        footer_span.end(.footer_write, profile.args(.{footer_bytes.len + 8}));
    }
};

/// Build a flat output schema for --select mode. One leaf per
/// output_spec; passthrough columns copy the source leaf (preserving
/// type / type_length / converted_type / etc.), computed columns
/// declare a new leaf typed by the expression's resolved type.
///
/// This is derived from resolved output specs rather than raw query
/// args so passthrough columns preserve their exact leaf metadata and
/// computed columns match the encoder's required-column output shape.
/// The schema leaf shape and encoded data page must agree exactly.
/// Walk a flat thrift schema list and rewrite every BYTE_ARRAY DECIMAL leaf to
/// FIXED_LEN_BYTE_ARRAY with minimal byte width for its precision. Used after
/// the re-encode path, where BYTE_ARRAY decimals are emitted as FLBA by the encoder.
/// The file's footer must agree.
pub fn coerceByteArrayDecimalLeavesToFlba(items: *std.ArrayList(schema.SchemaElement)) void {
    for (items.items) |*elem| {
        // Only leaves (no children) can be DECIMAL.
        const nc = elem.num_children orelse 0;
        if (nc != 0) continue;
        const k = decimal_mod.kindFromSchema(elem) orelse continue;
        // Past 38 digits no FLBA width holds the value; the writers refuse such a column before it gets here.
        if (k.physical == .BYTE_ARRAY and k.precision >= 1 and k.precision <= 38) {
            elem.type = .FIXED_LEN_BYTE_ARRAY;
            elem.type_length = decimal_mod.minBytesForPrecision(k.precision);
        }
    }
}

/// FLOAT16 decodes into the f64 lane and the writer has no half-float
/// encoder. Re-encoded output is therefore DOUBLE; keep the footer in
/// lockstep with the column metadata and eight-byte PLAIN values.
pub fn coerceFloat16LeavesToDouble(items: *std.ArrayList(schema.SchemaElement)) void {
    for (items.items) |*elem| {
        const nc = elem.num_children orelse 0;
        if (nc != 0 or !schema.isFloat16(elem.*)) continue;
        elem.type = .DOUBLE;
        elem.type_length = null;
        elem.converted_type = null;
        elem.logical_type = null;
        elem.logical_type_raw = &.{};
        elem.scale = null;
        elem.precision = null;
    }
}

pub fn buildSelectSchema(
    arena: std.mem.Allocator,
    meta: *const schema.FileMetaData,
    specs: []const consumer.OutputCol,
) !std.ArrayList(schema.SchemaElement) {
    var out: std.ArrayList(schema.SchemaElement) = .empty;
    try out.ensureTotalCapacity(arena, specs.len + 1);

    // Root group.
    try out.append(arena, .{
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .name = "schema",
        .num_children = @intCast(specs.len),
        .converted_type = null,
        .logical_type = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    });

    for (specs) |spec| {
        switch (spec) {
            .passthrough => |pt| {
                const elem = metadata.leafSchemaElement(meta, pt.ci) orelse return error.SchemaMismatch;
                var copy = elem;
                copy.num_children = 0;
                if (pt.name) |name| {
                    const path = (try metadata.leafPathSegments(arena, meta, pt.ci)) orelse return error.SchemaMismatch;
                    consumer.renameLeaf(&copy, name, meta.settledLevels(path).max_def);
                }
                try out.append(arena, copy);
            },
            .computed => |c| try out.append(arena, consumer.computedSchemaElem(c)),
        }
    }

    return out;
}

/// A schema element as a refusal names it: its name, and what a byte copy needs to agree on besides.
fn describeElement(t: *Text, e: schema.SchemaElement) void {
    t.set(e.name);
    t.append(" ");
    t.append(if (e.type) |ty| @tagName(ty) else "group");
    if (e.repetition_type) |r| {
        t.append(" ");
        t.append(@tagName(r));
    }
}

/// Whether the output can share blocks with the inputs: a local file zpq made (never a caller's descriptor it may not
/// empty, such as stdout), on the device of every input, whose filesystem clones (`local_fs.sharesBlocks`, probed on
/// `out_fd`, still empty). `ZPQ_SHARE_BLOCKS=0` says no. Where it does not, byte copies are read and written, as a
/// range copy there is a serial copy through the page cache.
fn sharesBlocks(ctx: Context, opened: input.OpenedInputs, out_fd: ?local_fs.fd_t) !bool {
    if (envDisables(ctx.env, "ZPQ_SHARE_BLOCKS")) return false;
    const out = out_fd orelse return false;
    if (!local_fs.isRegular(out) or opened.mmaps.len == 0) return false;
    const out_dev = local_fs.deviceOf(out, "") orelse return false;
    for (opened.mmaps) |m| {
        const fd = (m orelse return false).fd orelse return false;
        if (local_fs.deviceOf(fd, "") != out_dev) return false;
    }
    return local_fs.sharesBlocks(opened.mmaps[0].?.fd.?, out);
}

/// Whether every chunk of this write is a byte copy (no filter, computed column, `--select`, codec change or decoded
/// Bloom filter): where blocks are shared, the reader would only read ahead what the kernel shares unread, and the
/// mapping reads just the footers and indexes.
fn copiesOnly(args: QueryArgs, proj: anytype, blooms: anytype) bool {
    if (proj.filter != null or proj.any_computed or proj.select_items != null or args.codec != null) return false;
    for (blooms.leaves) |fpp| if (fpp != null) return false;
    return true;
}

/// Each input's descriptor, from its mapping: null for S3 input, and for a mapping that gave its descriptor back.
fn inputFds(arena: std.mem.Allocator, opened: input.OpenedInputs) ![]const ?local_fs.fd_t {
    const fds = try arena.alloc(?local_fs.fd_t, opened.inputs.len);
    for (fds, opened.mmaps) |*fd, m| fd.* = if (m) |mapped| mapped.fd else null;
    return fds;
}

fn inputLocal(arena: std.mem.Allocator, opened: input.OpenedInputs) ![]const bool {
    const local = try arena.alloc(bool, opened.inputs.len);
    for (local, opened.mmaps) |*l, m| l.* = m != null;
    return local;
}

/// A write's destination: a local file, removed again if the write fails before `finish`, or an S3 multipart
/// upload, aborted then. `open` fills it in place, as `sink` points into it.
pub const Output = struct {
    path: []const u8,
    sink: streaming.Sink = undefined,
    fd_sink: FdSink = .{ .fd = undefined },
    mp_sink: ?multipart_sink.MultipartSink = null,
    owned_pool: ?*s3.Pool(POOL_SIZE) = null,
    owns_fd: bool = false,
    /// A failed write must not leave a truncated local file that looks like output.
    remove_on_error: bool = false,
    finished: bool = false,

    /// What the caller already decided about a local output: the file it made (`fd`, now the sink's to close or
    /// remove), and whether it shares blocks with the inputs (`sharesBlocks`), so byte copies may clone ranges.
    pub const Local = struct { fd: ?local_fs.fd_t = null, share: bool = false };

    pub fn open(o: *Output, ctx: Context, arena: std.mem.Allocator, args: QueryArgs, local: Local) !void {
        if (s3.isRemoteUrl(o.path)) {
            const out_url = try (s3.Url.parse(o.path) catch |err| {
                if (err == error.DamagedAzureSas) {
                    Diag.setInput(args.diag orelse ctx.diag, o.path, error.DamagedAzureSas);
                    return error.DamagedAzureSas;
                }
                return error.BadOutputUrl;
            }).decode(arena);
            if (out_url.query.len > 0) return error.BadOutputUrl;
            const creds = input.credentialsFromEnvForUrl(arena, ctx.env, out_url) catch |err| switch (err) {
                error.BadInputUrl => return error.BadOutputUrl,
                else => |e| return e,
            };
            const out_criteria = try s3.poolCriteria(arena, creds, out_url.bucket);
            const borrowed: ?*OutputLane = if (ctx.pool_registry) |reg| borrowed: {
                const ensure = reg.ensure_output orelse break :borrowed null;
                break :borrowed try ensure(reg.ctx, ctx.gpa, creds, out_url.bucket);
            } else null;
            const out_pool = borrowed orelse blk: {
                const p = try arena.create(s3.Pool(POOL_SIZE));
                try p.init(ctx.gpa);
                o.owned_pool = p;
                const lane = try arena.create(OutputLane);
                lane.init(p);
                break :blk lane;
            };
            o.mp_sink = multipart_sink.MultipartSink.init(
                ctx.io,
                ctx.gpa,
                arena,
                creds,
                out_url,
                out_pool,
                out_criteria,
                .{
                    .profiler = args.profiler,
                    .diag = args.diag,
                    // Parts uploading at once come out of the query's budget too: an eighth of it, at least two parts.
                    .max_bytes_in_flight = @max(
                        2 * multipart_sink.TARGET_PART_SIZE,
                        @min(multipart_sink.DEFAULT_MAX_BYTES_IN_FLIGHT, args.max_memory / 8),
                    ),
                },
            );
            o.sink = .{
                .ctx = @ptrCast(&o.mp_sink.?),
                .write_fn = multipart_sink.sinkWriteFn,
            };
        } else {
            o.fd_sink = .{ .fd = args.output_fd orelse local.fd orelse try createFile(o.path), .share = local.share };
            o.remove_on_error = args.output_fd == null;
            o.owns_fd = args.output_fd == null;
            o.sink = o.fd_sink.sink();
        }
    }

    /// Complete the upload (its completion's timings) or close the file.
    pub fn finish(o: *Output) !?multipart_sink.MultipartSink.Stats {
        var stats: ?multipart_sink.MultipartSink.Stats = null;
        if (o.mp_sink) |*ms| {
            try ms.close();
            stats = ms.snapshotStats();
        }
        if (o.owns_fd) {
            o.owns_fd = false;
            try local_fs.closeChecked(o.fd_sink.fd);
        }
        o.finished = true;
        return stats;
    }

    pub fn deinit(o: *Output) void {
        if (o.mp_sink) |*ms| {
            if (!ms.isClosed()) ms.abort();
            ms.deinit();
        }
        if (o.owned_pool) |p| p.deinit();
        if (o.owns_fd) local_fs.close(o.fd_sink.fd);
        if (!o.finished and o.remove_on_error) local_fs.removeFile(o.path);
    }
};

pub const FdSink = struct {
    fd: local_fs.fd_t,
    writeback: local_fs.Writeback = .{},
    /// How a range is copied: `local_fs.copyFileRange`, but for tests that force each fallback.
    copy: *const fn (local_fs.fd_t, u64, local_fs.fd_t, usize) local_fs.CopyRangeError!usize = local_fs.copyFileRange,
    /// The file's filesystem shares blocks with the inputs' (`sharesBlocks`): only then are ranges copied.
    share: bool = false,

    /// Range copies only where blocks are shared, and only into a regular file: a pipe or a terminal is written.
    pub fn sink(self: *FdSink) streaming.Sink {
        return .{
            .ctx = self,
            .write_fn = writeFn,
            .write_segments_fn = writeSegmentsFn,
            .copy_range_fn = if (self.share and local_fs.isRegular(self.fd)) copyRangeFn else null,
        };
    }

    /// As much of `range` as the kernel copies; an error that says it will not, or a short copy, leaves the rest to
    /// plain writes (`SinkOut.copyRange`), so the file's bytes are the same.
    pub fn copyRangeFn(ctx: *anyopaque, range: streaming.SourceRange) anyerror!usize {
        const self: *FdSink = @ptrCast(@alignCast(ctx));
        // Filesystems share only whole blocks, and copy a call that has any partial one whole: the blocks inside the
        // range go in a call of their own, between its unaligned head and tail.
        const block = fastpath.share_block;
        const end = range.offset + range.len;
        const first = @min(std.mem.alignForward(u64, range.offset, block), end);
        const last = @max(std.mem.alignBackward(u64, end, block), first);
        var done: usize = 0;
        for ([_]u64{ first, last, end }) |stop| {
            while (range.offset + done < stop) {
                const want: usize = @intCast(stop - range.offset - done);
                const n = self.copy(range.fd, range.offset + done, self.fd, want) catch |e| switch (e) {
                    error.Unsupported => break,
                    else => return e,
                };
                if (n == 0) break;
                done += n;
            }
            if (range.offset + done < stop) break;
        }
        try self.advance(done);
        return done;
    }

    pub fn writeFn(ctx: *anyopaque, bytes: []const u8) anyerror!void {
        const self: *FdSink = @ptrCast(@alignCast(ctx));
        try local_fs.writeAll(self.fd, bytes);
        try self.advance(bytes.len);
    }

    pub fn writeSegmentsFn(ctx: *anyopaque, segments: []const []const u8) anyerror!void {
        const self: *FdSink = @ptrCast(@alignCast(ctx));
        var item: usize = 0;
        var offset: usize = 0;
        while (item < segments.len) {
            var batch: [64][]const u8 = undefined;
            var count: usize = 0;
            var bytes: usize = 0;
            const room = self.writeback.room();
            while (item < segments.len and count < batch.len and bytes < room) {
                const segment = segments[item][offset..];
                const take = @min(segment.len, room - bytes);
                if (take != 0) {
                    batch[count] = segment[0..take];
                    count += 1;
                    bytes += take;
                }
                if (take == segment.len) {
                    item += 1;
                    offset = 0;
                } else offset += take;
            }
            try local_fs.writeSegments(self.fd, batch[0..count]);
            try self.advance(bytes);
        }
    }

    fn advance(self: *FdSink, bytes: usize) !void {
        try self.writeback.advance(self.fd, bytes);
    }
};

/// Keeps the engine's `OpenFailed` / `PathTooLong` contract over `local_fs.createFile`'s detailed errors.
pub fn createFile(path: []const u8) !local_fs.fd_t {
    return local_fs.createFile(path) catch |err| switch (err) {
        error.NameTooLong => error.PathTooLong,
        else => error.OpenFailed,
    };
}

test "re-encoded FLOAT16 footer widens to DOUBLE" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var items: std.ArrayList(schema.SchemaElement) = .empty;
    try items.append(arena, .{
        .type = .FIXED_LEN_BYTE_ARRAY,
        .type_length = 2,
        .repetition_type = .OPTIONAL,
        .name = "half",
        .num_children = 0,
        .logical_type = .{ .FLOAT16 = .{} },
        .scale = null,
        .precision = null,
        .field_id = 4,
    });
    try items.append(arena, .{
        .type = .FIXED_LEN_BYTE_ARRAY,
        .type_length = 16,
        .repetition_type = .OPTIONAL,
        .name = "opaque",
        .num_children = 0,
        .scale = null,
        .precision = null,
        .field_id = 5,
    });

    coerceFloat16LeavesToDouble(&items);

    try testing.expectEqual(schema.Type.DOUBLE, items.items[0].type.?);
    try testing.expect(items.items[0].type_length == null);
    try testing.expect(items.items[0].logical_type == null);
    try testing.expectEqual(@as(?i32, 4), items.items[0].field_id);
    try testing.expectEqual(schema.Type.FIXED_LEN_BYTE_ARRAY, items.items[1].type.?);
    try testing.expectEqual(@as(?i32, 16), items.items[1].type_length);
}

test "FdSink segments keep one contiguous writeback range across page and vector boundaries" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "FdSink writeback ranges");
    const fd = try std.posix.openat(std.posix.AT.FDCWD, "/dev/null", .{ .ACCMODE = .WRONLY }, 0);
    defer local_fs.close(fd);
    var buffer: [1 << 20]u8 = @splat(0x5a);
    var segments: [130][]const u8 = @splat(&buffer);
    segments[0] = "";
    segments[64] = "";
    var sink: FdSink = .{ .fd = fd };
    try FdSink.writeFn(&sink, "header");
    try FdSink.writeSegmentsFn(&sink, &segments);
    try std.testing.expectEqual(@as(u64, (128 << 20) + 6), sink.writeback.written);
    try std.testing.expectEqual(@as(u64, 128 << 20), sink.writeback.flushed);
    try FdSink.writeFn(&sink, "footer");
    try std.testing.expectEqual(@as(u64, (128 << 20) + 12), sink.writeback.written);
    try std.testing.expectEqual(@as(u64, 128 << 20), sink.writeback.flushed);
}

test "FdSink range copies write the input's bytes whether the kernel copies all, part or none of them" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "FdSink copy_file_range faults");
    const t = std.testing;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const block = fastpath.share_block;
    var src_bytes: [3 * block + 123]u8 = undefined;
    for (&src_bytes, 0..) |*b, i| b.* = @truncate(i *% 31 +% 7);
    const src_path = try std.fmt.bufPrint(&path_buf, "{s}/src", .{tmp.path});
    const src_w = try local_fs.createFile(src_path);
    try local_fs.writeAll(src_w, &src_bytes);
    local_fs.close(src_w);
    const src = try local_fs.openRead(src_path);
    defer local_fs.close(src);
    const Fake = struct {
        var budget: usize = 0;
        /// What a kernel does that refuses these files (another filesystem, none at all).
        fn refuse(_: local_fs.fd_t, _: u64, _: local_fs.fd_t, _: usize) local_fs.CopyRangeError!usize {
            return error.Unsupported;
        }
        /// A copy that stops early (a signal, a quota, a filesystem's own limit), then refuses.
        fn short(in: local_fs.fd_t, off: u64, out: local_fs.fd_t, len: usize) local_fs.CopyRangeError!usize {
            if (budget == 0) return error.Unsupported;
            const n = try local_fs.copyFileRange(in, off, out, @min(len, budget));
            budget -= n;
            return n;
        }
        fn none(_: local_fs.fd_t, _: u64, _: local_fs.fd_t, _: usize) local_fs.CopyRangeError!usize {
            return 0;
        }
    };
    const copiers = [_]*const fn (local_fs.fd_t, u64, local_fs.fd_t, usize) local_fs.CopyRangeError!usize{
        Fake.refuse, Fake.short, Fake.none, local_fs.copyFileRange,
    };
    for (copiers, 0..) |copier, k| {
        Fake.budget = 1000;
        var out_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
        const out_path = try std.fmt.bufPrint(&out_buf, "{s}/out{d}", .{ tmp.path, k });
        const fd = try local_fs.createFile(out_path);
        var fd_sink: FdSink = .{ .fd = fd, .copy = copier, .share = true };
        var out: streaming.SinkOut = .{ .sink = fd_sink.sink() };
        try out.write("PAR1");
        // A run with whole blocks inside, at its input offset modulo the block, after zero padding.
        const placed = try fastpath.copyRun(&out, src, true, 5, src_bytes[5..]);
        try out.write("tail");
        local_fs.close(fd);
        try t.expectEqual(@as(usize, 5), placed.at % block);
        try t.expectEqual(if (copier == Fake.short) @as(usize, 1000) else if (copier == local_fs.copyFileRange)
            placed.kernel
        else
            0, placed.kernel);
        const got = try local_fs.readFile(t.allocator, out_path);
        defer t.allocator.free(got);
        try t.expectEqualStrings("PAR1", got[0..4]);
        for (got[4..placed.at]) |b| try t.expectEqual(@as(u8, 0), b);
        try t.expectEqualSlices(u8, src_bytes[5..], got[placed.at..][0 .. src_bytes.len - 5]);
        try t.expectEqualStrings("tail", got[placed.at + src_bytes.len - 5 ..]);
        try t.expectEqual(@as(u64, got.len), fd_sink.writeback.written);
    }
}

test "FdSink takes plain writes into a pipe" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "pipe syscall");
    var fds: [2]i32 = undefined;
    try std.testing.expectEqual(@as(usize, 0), std.os.linux.pipe(&fds));
    defer local_fs.close(fds[0]);
    defer local_fs.close(fds[1]);
    var fd_sink: FdSink = .{ .fd = fds[1], .share = true };
    try std.testing.expect(fd_sink.sink().copy_range_fn == null);
}

// ============================================================
// 1-row aggregate output (local files)
// ============================================================

/// Write a 1-row aggregate parquet to a local path. Kept in the engine so
/// both binaries can call it.
pub fn writeOneRowParquet(
    arena: std.mem.Allocator,
    out_path: []const u8,
    agg_calls: []const expr_agg.AggCall,
    accumulators: []const expr_agg.Accumulator,
    sources: []const ?schema.SchemaElement,
    codec: schema.CompressionCodec,
    zstd: compression.ZstdPlan,
    encode: consumer.AggEncode,
    output_fd: ?local_fs.fd_t,
    empty: bool,
) !u64 {
    const fd = output_fd orelse try createFile(out_path);
    var fd_open = output_fd == null;
    defer if (fd_open) local_fs.close(fd);
    errdefer if (output_fd == null) local_fs.removeFile(out_path);
    var fd_sink: FdSink = .{ .fd = fd };
    const sink: streaming.Sink = fd_sink.sink();

    var all_outs: std.ArrayList(expr_agg.OutputCol) = .empty;
    for (agg_calls, 0..) |call, i| {
        const cols = try expr_agg.finalize(arena, call, accumulators[i]);
        for (cols) |c| try all_outs.append(arena, try answerColumn(arena, c, sources[i]));
    }
    if (empty) for (all_outs.items) |*out| switch (out.col) {
        inline else => |*col| {
            col.values = col.values[0..0];
            if (col.def_levels) |levels| col.def_levels = levels[0..0];
        },
    };
    const written = try consumer.writeAggregateRows(arena, sink, all_outs.items, if (empty) 0 else 1, codec, zstd, encode);
    if (fd_open) {
        fd_open = false;
        try local_fs.closeChecked(fd);
    }
    return written;
}

/// Write GROUP BY results as parquet: one row per group, columns in `cols` order, values exactly as the JSON output
/// reports them. avg_state splits into `<name>__sum` / `<name>__count` as in the 1-row output.
pub fn groupedColumns(arena: std.mem.Allocator, cols: []const []const u8, types: []const scan.GroupColType, rows: []const []const scan.AggValue) !std.ArrayList(expr_agg.OutputCol) {
    var outs: std.ArrayList(expr_agg.OutputCol) = .empty;
    for (cols, types, 0..) |name, ty, ci| switch (ty.lane) {
        inline .i64, .f64, .string => |lane| {
            const T, const phys: schema.Type = switch (lane) {
                .i64 => .{ i64, .INT64 },
                .f64 => .{ f64, .DOUBLE },
                .string => .{ []const u8, .BYTE_ARRAY },
                else => unreachable,
            };
            const raw_u64 = if (ty.source) |src| schema.isUnsignedInt64(src) else false;
            const col = try groupedColumn(T, arena, name, ty.nullable, rows, ci, phys, raw_u64);
            try outs.append(arena, try answerColumn(arena, col, ty.source));
        },
        .avg => {
            const sum_name = try std.fmt.allocPrint(arena, "{s}__sum", .{name});
            const count_name = try std.fmt.allocPrint(arena, "{s}__count", .{name});
            try outs.append(arena, try groupedColumn(f64, arena, sum_name, true, rows, ci, .DOUBLE, false));
            try outs.append(arena, try groupedColumn(i64, arena, count_name, false, rows, ci, .INT64, false));
        },
        .dec => {
            // An INT96 source reads as exact nanoseconds on this lane and is written back as a timestamp.
            const col = try groupedDecColumn(arena, name, rows, ci, ty.dec.?);
            try outs.append(arena, if (ty.source) |src| try retypeOutputCol(arena, col, src) else col);
        },
        .avg_dec => {
            const sum_name = try std.fmt.allocPrint(arena, "{s}__sum", .{name});
            const count_name = try std.fmt.allocPrint(arena, "{s}__count", .{name});
            try outs.append(arena, try groupedDecColumn(arena, sum_name, rows, ci, ty.dec.?.sum()));
            try outs.append(arena, try groupedColumn(i64, arena, count_name, false, rows, ci, .INT64, false));
        },
    };

    return outs;
}

pub fn writeGroupedParquet(
    arena: std.mem.Allocator,
    out_path: []const u8,
    cols: []const []const u8,
    types: []const scan.GroupColType,
    rows: []const []const scan.AggValue,
    codec: schema.CompressionCodec,
    zstd: compression.ZstdPlan,
    encode: consumer.AggEncode,
    output_fd: ?local_fs.fd_t,
) !u64 {
    const outs = try groupedColumns(arena, cols, types, rows);
    const fd = output_fd orelse try createFile(out_path);
    var fd_open = output_fd == null;
    defer if (fd_open) local_fs.close(fd);
    var fd_sink: FdSink = .{ .fd = fd };
    const sink: streaming.Sink = fd_sink.sink();
    const written = try consumer.writeAggregateRows(arena, sink, outs.items, @intCast(rows.len), codec, zstd, encode);
    if (fd_open) {
        fd_open = false;
        try local_fs.closeChecked(fd);
    }
    return written;
}

/// `writeGroupedParquet` for an answer built as typed columns (`scan.TypedAnswer`): the same columns, names, types and
/// file, with no row of values in between.
pub fn typedColumns(arena: std.mem.Allocator, cols: []const []const u8, types: []const scan.GroupColType, answer: scan.TypedAnswer) !std.ArrayList(expr_agg.OutputCol) {
    var outs: std.ArrayList(expr_agg.OutputCol) = .empty;
    for (cols, types, answer.columns) |name, ty, col| switch (col) {
        inline .i64, .f64, .string => |l, tag| {
            const phys: schema.Type = switch (tag) {
                .i64 => .INT64,
                .f64 => .DOUBLE,
                .string => .BYTE_ARRAY,
                else => unreachable,
            };
            const out = typedColumn(@FieldType(@TypeOf(l), "values"), name, ty.nullable, l, phys);
            try outs.append(arena, try answerColumn(arena, out, ty.source));
        },
        .avg => |a| {
            try outs.append(arena, typedColumn([]f64, try std.fmt.allocPrint(arena, "{s}__sum", .{name}), true, a.sum, .DOUBLE));
            try outs.append(arena, countColumn(try std.fmt.allocPrint(arena, "{s}__count", .{name}), a.count));
        },
        .dec => |l| {
            const out = decColumn(name, l, ty.dec.?);
            try outs.append(arena, if (ty.source) |src| try retypeOutputCol(arena, out, src) else out);
        },
        .avg_dec => |a| {
            try outs.append(arena, decColumn(try std.fmt.allocPrint(arena, "{s}__sum", .{name}), a.sum, ty.dec.?.sum()));
            try outs.append(arena, countColumn(try std.fmt.allocPrint(arena, "{s}__count", .{name}), a.count));
        },
    };
    return outs;
}

pub fn writeTypedParquet(
    arena: std.mem.Allocator,
    out_path: []const u8,
    cols: []const []const u8,
    types: []const scan.GroupColType,
    answer: scan.TypedAnswer,
    codec: schema.CompressionCodec,
    zstd: compression.ZstdPlan,
    encode: consumer.AggEncode,
    output_fd: ?local_fs.fd_t,
) !u64 {
    const outs = try typedColumns(arena, cols, types, answer);
    const fd = output_fd orelse try createFile(out_path);
    var fd_open = output_fd == null;
    defer if (fd_open) local_fs.close(fd);
    var fd_sink: FdSink = .{ .fd = fd };
    const sink: streaming.Sink = fd_sink.sink();
    const rows: i64 = @intCast(answer.rows);
    const written = try consumer.writeAggregateRows(arena, sink, outs.items, rows, codec, zstd, encode);
    if (fd_open) {
        fd_open = false;
        try local_fs.closeChecked(fd);
    }
    return written;
}

pub fn writeIntegerStream(
    arena: std.mem.Allocator,
    out_path: []const u8,
    names: []const []const u8,
    types: []const scan.GroupColType,
    stream: scan.IntegerStream,
    codec: schema.CompressionCodec,
    zstd: compression.ZstdPlan,
    encode: consumer.AggEncode,
    output_fd: ?local_fs.fd_t,
    profiler: ?*profile.Profiler,
) !u64 {
    const fd = output_fd orelse try createFile(out_path);
    var fd_open = output_fd == null;
    defer if (fd_open) local_fs.close(fd);
    var fd_sink: FdSink = .{ .fd = fd };
    var file = try consumer.AggregateFile.init(arena, fd_sink.sink());
    defer file.deinit();
    try file.reserveIntegerWorkspace(encode);
    var window = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer window.deinit();
    const cols = try arena.alloc(expr_agg.OutputCol, names.len);
    const total = stream.state.group_count;
    var lo: usize = 0;
    while (lo < total or (lo == 0 and total == 0)) {
        const hi = @min(total, lo + 4 * consumer.answer_rg_rows);
        const a = window.allocator();
        const columns_span = profile.Span.begin(profile.threadOf(profiler, .main));
        const answer = try stream.window(a, types, lo, hi, encode.workers);
        columns_span.end(.integer_columns, profile.args(.{}));
        for (names, types, answer.columns, cols) |name, ty, col, *out| {
            const plain = typedColumn([]i64, name, ty.nullable, col.i64, .INT64);
            out.* = if (ty.source) |src| try retypeOutputCol(arena, plain, src) else plain;
            out.distinct = ty.source != null;
        }
        try file.append(cols, hi - lo, codec, zstd, encode);
        lo = hi;
        if (lo == total) {
            const written = try file.finish(cols);
            if (fd_open) {
                fd_open = false;
                try local_fs.closeChecked(fd);
            }
            return written;
        }
        _ = window.reset(.retain_capacity);
    }
    unreachable;
}

pub fn writeByteStream(
    arena: std.mem.Allocator,
    out_path: []const u8,
    types: []const scan.GroupColType,
    stream: scan.ByteStream,
    codec: schema.CompressionCodec,
    zstd: compression.ZstdPlan,
    encode: consumer.AggEncode,
    output_fd: ?local_fs.fd_t,
    profiler: ?*profile.Profiler,
) !u64 {
    const fd = output_fd orelse try createFile(out_path);
    var fd_open = output_fd == null;
    defer if (fd_open) local_fs.close(fd);
    var fd_sink: FdSink = .{ .fd = fd };
    var file = try consumer.AggregateFile.init(arena, fd_sink.sink());
    defer file.deinit();
    try file.reserveByteWorkspace(encode);
    var window = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer window.deinit();
    const total = stream.state.group_count;
    var lo: usize = 0;
    while (lo < total or (lo == 0 and total == 0)) {
        const hi = @min(total, lo + 4 * consumer.answer_rg_rows);
        const columns_span = profile.Span.begin(profile.threadOf(profiler, .main));
        const answer = try stream.window(window.allocator(), lo, hi, encode.workers);
        columns_span.end(.byte_columns, profile.args(.{}));
        for (types, answer.columns) |ty, *col| col.* = try answerColumn(arena, col.*, ty.source);
        try file.append(answer.columns, hi - lo, codec, zstd, encode);
        lo = hi;
        if (lo == total) {
            const written = try file.finish(answer.columns);
            if (fd_open) {
                fd_open = false;
                try local_fs.closeChecked(fd);
            }
            return written;
        }
        _ = window.reset(.retain_capacity);
    }
    unreachable;
}

fn typedColumn(comptime S: type, name: []const u8, nullable: bool, l: anytype, parquet_type: schema.Type) expr_agg.OutputCol {
    const T = @typeInfo(S).pointer.child;
    const col: filter_eval.ColumnT(T) = .{
        .values = l.values,
        .def_levels = if (l.nulls) l.defs else null,
        .max_def = @intFromBool(nullable),
        .has_nulls = l.nulls,
    };
    return .{
        .name = name,
        .col = switch (T) {
            i64 => .{ .i64 = col },
            f64 => .{ .f64 = col },
            []const u8 => .{ .string = col },
            else => unreachable,
        },
        .parquet_type = parquet_type,
        .nullable = nullable,
    };
}

fn countColumn(name: []const u8, counts: []const i64) expr_agg.OutputCol {
    return .{ .name = name, .col = .{ .i64 = .{ .values = counts, .max_def = 0 } }, .parquet_type = .INT64, .nullable = false };
}

fn decColumn(name: []const u8, l: scan.TypedAnswer.Lane(i128), spec: expr_ast.Dec) expr_agg.OutputCol {
    return .{
        .name = name,
        .col = .{ .i128 = .{
            .values = l.values,
            .def_levels = if (l.nulls) l.defs else null,
            .max_def = 1,
            .has_nulls = l.nulls,
        } },
        .parquet_type = spec.physical(),
        .nullable = true,
        .dec = spec,
    };
}

/// An aggregate answer column's type: that of the column its values pass through unchanged (`retypeOutputCol`), or,
/// with none, STRING / UTF8 for a computed string (a key or min/max of `regexp_replace`, `||`, CASE, a text cast), as
/// the row path types one (`consumer.computedSchemaElem`). Parquet output and the Arrow export share it; text answers
/// print by their own rules (docs/binary-output.md).
pub fn answerColumn(arena: std.mem.Allocator, col: expr_agg.OutputCol, src: ?schema.SchemaElement) !expr_agg.OutputCol {
    if (src) |elem| return retypeOutputCol(arena, col, elem);
    var res = col;
    if (res.col == .string and res.parquet_type == .BYTE_ARRAY and res.dec == null and res.logical_type == null and
        res.converted_type == null)
    {
        res.logical_type = .{ .STRING = .{} };
        res.converted_type = .UTF8;
    }
    return res;
}

/// Give an aggregate output column the parquet type of the source column its values pass through from unchanged (a
/// bare GROUP BY key, min/max of a column), rather than its evaluation lane's plain INT64 / DOUBLE / BYTE_ARRAY: a
/// DATE comes back a DATE, a string a STRING, an INT8 an INT8. DECIMAL and FLOAT16 stay DOUBLE, the f64 values the
/// lane holds; INT96 becomes INT64 TIMESTAMP(NANOS), the value zpq decodes it to; fixed-length bytes retain their
/// width and logical annotation.
pub fn retypeOutputCol(arena: std.mem.Allocator, out: expr_agg.OutputCol, src: schema.SchemaElement) !expr_agg.OutputCol {
    if (src.type == .INT96) if (out.col == .i128) return int96OutputCol(arena, out);
    if (decimal_mod.kindFromSchema(&src) != null or schema.isFloat16(src)) return out;
    var res = out;
    res.logical_type = src.logical_type;
    res.logical_type_raw = src.logical_type_raw;
    res.converted_type = src.converted_type;
    switch (src.type orelse return out) {
        .INT64, .DOUBLE, .BYTE_ARRAY => {},
        .INT96 => {
            res.logical_type_raw = &.{};
            res.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = .{ .NANOS = .{} } } };
            res.converted_type = null;
        },
        .FIXED_LEN_BYTE_ARRAY => {
            res.parquet_type = .FIXED_LEN_BYTE_ARRAY;
            res.type_length = src.type_length;
        },
        .INT32 => {
            const c = out.col.i64;
            const vals = try arena.alloc(i32, c.values.len);
            // Low 32 bits: exact for signed values, and the stored form of UINT_32 values above 2^31.
            for (c.values, vals) |v, *o| o.* = @bitCast(@as(u32, @truncate(@as(u64, @bitCast(v)))));
            res.col = .{ .i32 = sameNulls(i32, c, vals) };
            res.parquet_type = .INT32;
        },
        .FLOAT => {
            const c = out.col.f64;
            const vals = try arena.alloc(f32, c.values.len);
            for (c.values, vals) |v, *o| o.* = @floatCast(v);
            res.col = .{ .f32 = sameNulls(f32, c, vals) };
            res.parquet_type = .FLOAT;
        },
        .BOOLEAN => {
            const c = out.col.i64;
            const vals = try arena.alloc(bool, c.values.len);
            for (c.values, vals) |v, *o| o.* = v != 0;
            res.col = .{ .boolean = sameNulls(bool, c, vals) };
            res.parquet_type = .BOOLEAN;
        },
    }
    return res;
}

/// `values` under `src`'s null layout.
/// An INT96 key or min/max, read as exact nanoseconds, written as INT64 TIMESTAMP(NANOS) as before; one past what
/// 64 bits of nanoseconds hold has no such column, and is refused rather than wrapped.
fn int96OutputCol(arena: std.mem.Allocator, out: expr_agg.OutputCol) !expr_agg.OutputCol {
    var res = out;
    res.col = .{ .i64 = try @import("../core/expr/eval.zig").narrowInt96(arena, out.col.i128, null) };
    res.parquet_type = .INT64;
    res.dec = null;
    res.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = .{ .NANOS = .{} } } };
    res.converted_type = null;
    return res;
}

fn sameNulls(comptime T: type, src: anytype, values: []const T) filter_eval.ColumnT(T) {
    return .{ .values = values, .def_levels = src.def_levels, .max_def = src.max_def, .has_nulls = src.has_nulls };
}

/// Column `ci` of every grouped row as a `T` lane. For an avg_state column, `T == f64` takes the pair's sum and
/// `T == i64` its count.
fn groupedColumn(
    comptime T: type,
    arena: std.mem.Allocator,
    name: []const u8,
    nullable: bool,
    rows: []const []const scan.AggValue,
    ci: usize,
    parquet_type: schema.Type,
    /// Values are unsigned 64-bit: store values of 2^63 and up as their raw bits (the column is annotated unsigned).
    raw_u64: bool,
) !expr_agg.OutputCol {
    const values = try arena.alloc(T, rows.len);
    const defs = try arena.alloc(u32, rows.len);
    var has_nulls = false;
    for (rows, values, defs) |row, *v, *d| {
        const cell: ?T = switch (row[ci]) {
            .null_val => null,
            .i => |x| if (T != i64)
                return error.TypeMismatch
            else if (raw_u64 and x >= 0 and x <= std.math.maxInt(u64))
                expr_agg.u64Lane(x)
            else
                std.math.cast(i64, x) orelse return error.AggIntTooWide,
            .f => |x| if (T == f64) x else return error.TypeMismatch,
            .s => |x| if (T == []const u8) x else return error.TypeMismatch,
            .avg => |p| switch (T) {
                f64 => p.sum,
                i64 => p.count,
                else => return error.TypeMismatch,
            },
            .avg_dec => |p| if (T == i64) p.count else return error.TypeMismatch,
            .dec => return error.TypeMismatch,
        };
        v.* = cell orelse std.mem.zeroes(T);
        d.* = @intFromBool(cell != null);
        if (cell == null) has_nulls = true;
    }
    if (has_nulls and !nullable) return error.UnexpectedNull;
    const col: filter_eval.ColumnT(T) = .{
        .values = values,
        .def_levels = if (has_nulls) defs else null,
        .max_def = @intFromBool(nullable),
        .has_nulls = has_nulls,
    };
    return .{
        .name = name,
        .col = switch (T) {
            i64 => .{ .i64 = col },
            f64 => .{ .f64 = col },
            []const u8 => .{ .string = col },
            else => unreachable,
        },
        .parquet_type = parquet_type,
        .nullable = nullable,
    };
}

/// Column `ci` of every grouped row as an exact DECIMAL(`spec`) column: a `dec` value, or an avg_state's exact sum.
fn groupedDecColumn(
    arena: std.mem.Allocator,
    name: []const u8,
    rows: []const []const scan.AggValue,
    ci: usize,
    spec: expr_ast.Dec,
) !expr_agg.OutputCol {
    const values = try arena.alloc(i128, rows.len);
    const defs = try arena.alloc(u32, rows.len);
    var has_nulls = false;
    for (rows, values, defs) |row, *v, *d| {
        const cell: ?i128 = switch (row[ci]) {
            .null_val => null,
            .dec => |x| x.v,
            // The `__sum` column is DECIMAL(38, s): a wider exact sum cannot be stored, and is not rounded to fit.
            .avg_dec => |p| blk: {
                const x = p.sum orelse break :blk null;
                if (@abs(x) >= @as(u192, @intCast(spec.bound()))) return error.DecimalOverflow;
                break :blk @as(i128, @intCast(x));
            },
            else => return error.TypeMismatch,
        };
        v.* = cell orelse 0;
        d.* = @intFromBool(cell != null);
        if (cell == null) has_nulls = true;
    }
    return .{
        .name = name,
        .col = .{ .i128 = .{
            .values = values,
            .def_levels = if (has_nulls) defs else null,
            .max_def = 1,
            .has_nulls = has_nulls,
        } },
        .parquet_type = spec.physical(),
        .nullable = true,
        .dec = spec,
    };
}
