const expr_ast = @import("../core/expr/ast.zig");
const engine_text = @import("text.zig");
const engine_types = @import("types.zig");
const engine_s3_rebase = @import("s3_rebase.zig");
const engine_s3_fetch = @import("s3_fetch.zig");
const engine_rank = @import("rank.zig");
const engine_write_window = @import("write_window.zig");
const engine_projection = @import("projection.zig");
const engine_input = @import("input.zig");
const engine_join = @import("join.zig");
const engine_join_topk = @import("join_topk.zig");
const join_fold = @import("join_fold.zig");
const HashJoin = @import("sql_join_run.zig").HashJoin;
const engine_write = @import("write.zig");
const engine_env = @import("env.zig");
const engine_print = @import("print.zig");
const std = @import("std");
const scan_rows = @import("../core/scan/rows.zig");
const winEnvValue = @import("../core/system.zig").winEnvValue;
const WindowsEnvironment = struct {
    environ: std.process.Environ,
    inline fn getPosix(self: @This(), name: []const u8) ?[]const u8 {
        return winEnvValue(self.environ, name);
    }
};
const nowMonoNs = @import("../clock.zig").monoNs;
const profile = @import("../profile.zig");
const local_fs = @import("../local_fs.zig");
const local_reader = @import("../io/local_reader.zig");
const schema = @import("../core/schema.zig");
const compression = @import("../core/parquet/compression.zig");
const huge_pages = @import("../core/huge_pages.zig");
const core_memory = @import("../core/memory.zig");
const consumer = @import("../core/consumer.zig");
const invariant = @import("../core/invariant.zig");
const scan = @import("../core/scan.zig");
const scan_execute = @import("../core/scan/execute.zig");
const ResultProgram = @import("../core/result_program.zig").ResultProgram;
const Diag = @import("../core/diag.zig").Diag;
const agg_plan = @import("../core/agg_plan.zig");
const system = @import("../core/system.zig");
const metadata = @import("../core/parquet/metadata.zig");
const column_types = @import("../core/parquet/column_types.zig");
const schema_tree = @import("../core/parquet/schema_tree.zig");
const thrift = @import("../core/thrift.zig");
const expr_agg = @import("../core/expr/agg.zig");
const filter_ast = @import("../core/filter/ast.zig");
const filter_parser = @import("../core/filter/parser.zig");
const statistics = @import("../core/parquet/statistics.zig");
const membership = @import("../core/filter/membership.zig");
const nanprobe = @import("../core/filter/nanprobe.zig");
const streaming = @import("../core/writer/streaming.zig");
const fastpath = @import("../core/writer/fastpath.zig");
const encoder = @import("../core/writer/encoder.zig");
const page_index = @import("../core/writer/page_index.zig");
const s3 = @import("../io/s3.zig");
const s3_window = @import("../io/s3_window.zig");
const tls = @import("../io/tls.zig");
const http = @import("../io/http.zig");
const sigv4 = @import("../io/sigv4.zig");
const multipart_sink = @import("../io/multipart_sink.zig");
const coalescer = @import("../io/coalescer.zig");
const work_cursor = @import("../io/work_cursor.zig");
const S3Fetcher = engine_s3_fetch.S3Fetcher;
const FetchWindow = engine_s3_fetch.FetchWindow;
const READ_CONCURRENCY = engine_s3_fetch.READ_CONCURRENCY;
const PAR1 = engine_s3_fetch.PAR1;
const planRanges = engine_s3_fetch.planRanges;
const appendSplitFetch = engine_s3_fetch.appendSplitFetch;
const orderFilterFirst = engine_s3_fetch.orderFilterFirst;
const FetchSpec = engine_s3_fetch.FetchSpec;
const S3Membership = engine_s3_fetch.S3Membership;
const releaseChargedTail = engine_s3_fetch.releaseChargedTail;
const trimRetainedSuffix = engine_s3_fetch.trimRetainedSuffix;
const appendRgFetchRanges = engine_s3_fetch.appendRgFetchRanges;
const ampCap = engine_s3_fetch.ampCap;
const fetchMetaBatch = engine_s3_fetch.fetchMetaBatch;
const ensureHeadMagic = engine_s3_fetch.ensureHeadMagic;
const lambda_window_cap = engine_s3_fetch.lambda_window_cap;
const s3FetchWindow = engine_s3_fetch.s3FetchWindow;
const POOL_SIZE = engine_types.POOL_SIZE;
const FOOTER_PROBE_DEFAULT = engine_s3_fetch.FOOTER_PROBE_DEFAULT;
const footerProbeBytes = engine_s3_fetch.footerProbeBytes;
const footerProbeFor = engine_s3_fetch.footerProbeFor;
const ByteAccount = engine_s3_fetch.ByteAccount;
const OUTPUT_POOL_SIZE = engine_types.OUTPUT_POOL_SIZE;
const OutputLane = engine_types.OutputLane;
const Error = engine_types.Error;
const ColumnarSink = engine_types.ColumnarSink;
const QueryArgs = engine_types.QueryArgs;
const CompressPriority = engine_types.CompressPriority;
const BloomSpec = engine_types.BloomSpec;
const Context = engine_types.Context;
const PoolRegistry = engine_types.PoolRegistry;
const QueryResult = engine_types.QueryResult;
const WriteResult = engine_types.WriteResult;
const AggResult = engine_types.AggResult;
const Timings = engine_types.Timings;
const AggregateExplanation = engine_types.AggregateExplanation;
const Conjunct = engine_types.Conjunct;
const ResultExplanation = engine_types.ResultExplanation;
const RowGroupTarget = engine_types.RowGroupTarget;
const default_row_group_rows = engine_types.default_row_group_rows;
const default_row_group_bytes = engine_types.default_row_group_bytes;
const ENCODE_REGION_RESERVE = engine_write_window.ENCODE_REGION_RESERVE;
const WorkRegions = engine_write_window.WorkRegions;
const RGJob = engine_write_window.RGJob;
const skipRowGroup = engine_write_window.skipRowGroup;
const Piece = engine_write_window.Piece;
const Slot = engine_write_window.Slot;
const WinCtx = engine_write_window.WinCtx;
const runWindowedReencode = engine_write_window.runWindowedReencode;
const runWindowed = engine_write_window.runWindowed;
const RecompressCtx = engine_write_window.RecompressCtx;
const RecompressSlot = engine_write_window.RecompressSlot;
const writeWindow = engine_write_window.writeWindow;
const anyChunkNeedsRecompress = engine_write_window.anyChunkNeedsRecompress;
const keptColumnsUseCodec = engine_write_window.keptColumnsUseCodec;
const sketchFromEnv = engine_env.sketchFromEnv;
const envFlag = engine_env.envFlag;
const envDisables = engine_env.envDisables;
const ProjectionPlan = engine_projection.ProjectionPlan;
const planProjection = engine_projection.planProjection;
const runWrite = engine_write.runWrite;
const coerceByteArrayDecimalLeavesToFlba = engine_write.coerceByteArrayDecimalLeavesToFlba;
const coerceFloat16LeavesToDouble = engine_write.coerceFloat16LeavesToDouble;
const buildSelectSchema = engine_write.buildSelectSchema;
const FdSink = engine_write.FdSink;
const createFile = engine_write.createFile;
const credentialsFromEnv = engine_input.credentialsFromEnv;
const OpenedInputs = engine_input.OpenedInputs;
const loadLocalMembership = engine_input.loadLocalMembership;
const materializeMetas = engine_input.materializeMetas;
const openInputs = engine_input.openInputs;
const hasGatedInputs = engine_input.hasGatedInputs;
const metadataGate = engine_input.metadataGate;
const allLocal = engine_input.allLocal;
const localIoNeeds = engine_input.localIoNeeds;
const chooseLocalIo = engine_input.chooseLocalIo;
const localReaderInputs = engine_input.localReaderInputs;
const DictProbeSink = engine_input.DictProbeSink;
const ReadStarter = engine_input.ReadStarter;
const bindFilter = engine_projection.bindFilter;
const CompactRange = engine_s3_rebase.CompactRange;
const rebaseFetchedOffsets = engine_s3_rebase.rebaseFetchedOffsets;
const suffixStart = engine_s3_fetch.suffixStart;
const parseTotalFromContentRange = engine_s3_fetch.parseTotalFromContentRange;
const writeOneRowParquet = engine_write.writeOneRowParquet;
const groupedColumns = engine_write.groupedColumns;
const writeGroupedParquet = engine_write.writeGroupedParquet;
const typedColumns = engine_write.typedColumns;
const writeTypedParquet = engine_write.writeTypedParquet;
const writeIntegerStream = engine_write.writeIntegerStream;
const writeByteStream = engine_write.writeByteStream;
const answerColumn = engine_write.answerColumn;
const releaseStreamAnswer = engine_text.releaseStreamAnswer;
const answerTypes = engine_text.answerTypes;
const answerTextKinds = engine_text.answerTextKinds;
const writeAggregateText = engine_text.writeAggregateText;
const writeAggregateJsonValue = engine_text.writeAggregateJsonValue;
const writeAggregateExplanationJson = engine_text.writeAggregateExplanationJson;
const PrintFormat = engine_types.PrintFormat;
const writeAggValueCsv = engine_text.writeAggValueCsv;
const writeCsvString = engine_text.writeCsvString;
const writeCsvParts = engine_text.writeCsvParts;
const writeJsonFloat = engine_text.writeJsonFloat;
const writeMembershipJson = engine_text.writeMembershipJson;
const kindAt = engine_text.kindAt;
const writeTypedAggValueJson = engine_text.writeTypedAggValueJson;
const writeAggValueJson = engine_text.writeAggValueJson;
const writeJsonQuoted = engine_text.writeJsonQuoted;
const writeJsonString = engine_text.writeJsonString;
const writeJsonText = engine_text.writeJsonText;
const TextKind = engine_text.TextKind;
const Temporal = engine_text.Temporal;
const writeBytesCsv = engine_text.writeBytesCsv;
const AnswerType = engine_text.AnswerType;
const DecimalColumns = engine_text.DecimalColumns;
const writeBytesJson = engine_text.writeBytesJson;
const printCell = engine_text.printCell;
const RowSortKey = engine_rank.RowSortKey;
const SortCell = engine_rank.SortCell;
const sortCell = engine_rank.sortCell;
const RowPos = engine_rank.RowPos;
const TopRows = engine_rank.TopRows;
const RankedRG = engine_rank.RankedRG;
const rankRowGroups = engine_rank.rankRowGroups;
const sortsAfter = engine_rank.sortsAfter;
const gatherEligible = engine_rank.gatherEligible;
const topnLimit = engine_rank.topnLimit;
const rankAndGather = engine_rank.rankAndGather;
const topn_gather_inputs = engine_rank.topn_gather_inputs;
const StdoutWriter = engine_print.StdoutWriter;
const PrintResult = engine_print.PrintResult;
const runPrint = engine_print.runPrint;
const runPrintTo = engine_print.runPrintTo;
const runPrintSink = engine_print.runPrintSink;
const pageIndexTestChunk = engine_s3_rebase.pageIndexTestChunk;
const profile_summary = @import("../profile_summary.zig");
const csv_write = @import("csv_write.zig");
const csv_agg = @import("csv_agg.zig");
const fake_s3 = @import("../io/fake_s3.zig");

pub fn runQuery(caller_ctx: Context, args: QueryArgs) !QueryResult {
    const ctx = caller_ctx.forQuery(&args);
    const span = profile.Span.begin(profile.threadOf(args.profiler, .main));
    defer span.end(.query, profile.args(.{}));
    if (args.inputs.len == 0) return error.NoInputs;
    // A CSV input is written to Parquet whole, filtered or projected, or aggregated during its parse (`csv_agg`).
    if (try csv_write.csvInput(args)) |path| {
        if (args.kind() != .rows) return .{ .aggregate = try csv_agg.query(ctx, args, path) };
        _ = try csv_write.queryInput(args);
        return .{ .write = try csv_write.writeQuery(ctx, args, path, args.output.?) };
    }
    if (args.kind() != .rows and (args.select != null or args.columns != null)) {
        return error.AggregateMutexWithSelect;
    }
    if (args.kind() != .rows) {
        if (args.bloom_filters.len > 0) return error.BloomFilterNeedsRows;
        const agg_str = args.aggregate orelse "";
        return .{ .aggregate = try runAggregate(ctx, args, agg_str) };
    }
    if (args.output) |out_path| {
        // The write streams row groups as they come; an ORDER BY over the rows goes through `runPrintTo`.
        if (args.result_order.rows.len > 0) return error.OrderByNotSupported;
        return .{ .write = try runWrite(ctx, args, out_path) };
    }
    return error.MissingOutputOrAggregate;
}

// ============================================================
// Aggregate path
// ============================================================

/// `filter`'s conjuncts as the plan runs them, each with the column it tests (a composite: its first leaf's).
fn explainConjuncts(arena: std.mem.Allocator, filter: ?filter_ast.Filter, meta: *const schema.FileMetaData) ![]const Conjunct {
    const f = filter orelse return &.{};
    const children: []const filter_ast.Filter = switch (f) {
        .and_filter => |c| if (c.in_set == null and !c.null_member) c.children else &.{f},
        else => &.{f},
    };
    const out = try arena.alloc(Conjunct, children.len);
    for (children, out) |child, *o| {
        var cols: std.ArrayList(usize) = .empty;
        try child.collectColumns(&cols, arena);
        const name = if (cols.items.len == 0) "" else blk: {
            const path = (try metadata.leafPathSegments(arena, meta, cols.items[0])) orelse break :blk "";
            break :blk try std.mem.join(arena, ".", path);
        };
        o.* = .{ .column = name, .cost = filter_ast.cost(child) };
    }
    return out;
}

/// Planning shares the execution path, with caller-owned arena storage and metadata-only input opening.
pub fn explainAggregate(caller_ctx: Context, arena: std.mem.Allocator, args: QueryArgs) !AggregateExplanation {
    const ctx = caller_ctx.forQuery(&args);
    if (args.inputs.len == 0) return error.NoInputs;
    if (args.kind() == .rows) return error.MissingOutputOrAggregate;
    if (args.select != null or args.columns != null) return error.AggregateMutuallyExclusive;
    return executeAggregate(ctx, arena, args, args.aggregate orelse "", true);
}

fn runAggregate(ctx: Context, args: QueryArgs, agg_str: []const u8) !AggResult {
    var arena_state = std.heap.ArenaAllocator.init(ctx.gpa);
    defer arena_state.deinit();
    return executeAggregate(ctx, arena_state.allocator(), args, agg_str, false);
}

fn executeAggregate(
    ctx: Context,
    arena: std.mem.Allocator,
    initial_args: QueryArgs,
    agg_str: []const u8,
    comptime explain: bool,
) !if (explain) AggregateExplanation else AggResult {
    var cache: engine_types.bound_plan.Cache = .{};
    const args = initial_args.withPlanCache(&cache);
    if (args.text_output != null and args.aggregate_sink != null) return error.ConflictingAggregateSinks;
    if (args.plan_source) |source| if (source.hash_join) |joined| {
        if (explain) return error.UnsupportedJoin;
        return foldJoin(ctx, arena, args, joined);
    };
    var changed = false;
    return executeAggregateOver(ctx, arena, args, agg_str, explain, &changed) catch |err|
        if (changed) error.InputChanged else err;
}

/// Aggregates over a hash join's rows, with a GROUP BY or without, on the ledger that holds the join's tables.
fn foldJoin(ctx: Context, arena: std.mem.Allocator, args: QueryArgs, joined: *const HashJoin) !AggResult {
    const ledger = joined.budget;
    defer if (args.profiler) |p| p.noteLedger(ledger.peak.load(.monotonic), ledger.limit);
    const cache = args.plan_cache.?;
    cache.ledger = ledger;
    cache.tree_plans = ctx.tuning.tree_plans;
    defer {
        cache.releaseProgram();
        cache.ledger = null;
    }
    var t: Timings = .{};
    var scan_args = aggregateScanArgs(ctx, args, "", &.{}, (&joined.meta)[0..1], ResultProgram.cutOrder(args.result_order), ledger);
    scan_args.dependent_keys = false;
    scan_args.bound_aggregate = try args.boundAggregate(arena, &joined.meta);
    const q = try scan_execute.bindAggregateQuery(arena, scan_args, &joined.meta);
    defer ledger.release(q.program_charged);
    var answer = join_fold.run(ctx.gpa, arena, ctx.io, ledger, joined.plan, &joined.meta, &q) catch |err| return joined.failure(err);
    defer ledger.release(answer.charge);
    answer.result.files_in = args.inputs.len;
    if (args.result_order.hidden.len > 0) answer.result.visible_cols = scan.scan_binding.scanColumns(args.select_cols.?);
    const intact: Intact = .{ .ctx = joined, .check = HashJoin.intact };
    const bound_layout = if (scan_args.bound_aggregate) |b| b.layout else null;
    return answerAggregate(ctx, arena, args, &answer.result, ledger, &t, .{}, intact, null, bound_layout);
}

/// A GROUP BY answer whose fetched values wait as their keys (`AggOutput.deferred_fetch`) gets them now when the
/// result program reads one before its cut (an ORDER BY, HAVING or computed column over it). True when they can
/// wait for the cut instead (`fetchAfterCut`).
fn fetchBeforeCut(gpa: std.mem.Allocator, out: *scan.AggOutput, program: ResultProgram) !bool {
    const deferred = out.deferred_fetch;
    if (deferred.len == 0) return false;
    const rows = out.group_rows orelse return false;
    const needed = for (deferred, 0..) |d, raw| {
        if (d != null and program.readsScanColumn(raw)) break true;
    } else false;
    if (!needed) return true;
    try scan_rows.fillDeferred(gpa, rows, deferred, program.workers);
    gpa.free(deferred);
    out.deferred_fetch = &.{};
    return false;
}

/// The cut answer's fetched values, for the rows it kept: each shown column the scan's fetched column is.
fn fetchAfterCut(gpa: std.mem.Allocator, out: *scan.AggOutput, program: ResultProgram) !void {
    const deferred = out.deferred_fetch;
    defer {
        gpa.free(deferred);
        out.deferred_fetch = &.{};
    }
    const rows = out.group_rows orelse return;
    const shown = program.shownColumns(deferred.len);
    const fetches = try gpa.alloc(?@import("../core/expr/ast.zig").Expr, shown);
    defer gpa.free(fetches);
    for (fetches, 0..) |*f, j| f.* = if (program.scanColumn(j)) |raw| (if (raw < deferred.len) deferred[raw] else null) else null;
    try scan_rows.fillDeferred(gpa, rows, fetches, program.workers);
}

/// `changed`: set on an error when a local input changed under the query (`OpenedInputs.whole`).
fn executeAggregateOver(
    ctx: Context,
    arena: std.mem.Allocator,
    args_in: QueryArgs,
    agg_str: []const u8,
    comptime explain: bool,
    changed: *bool,
) !if (explain) AggregateExplanation else AggResult {
    const empty_result = args_in.empty_scalar or args_in.result_order.limit == 0;
    var t: Timings = .{};
    // The query's ledger: what the scan's tables, decode memory, merge and answer hold together stays under it.
    var ledger: core_memory.SharedBudget = .{ .limit = args_in.max_memory };
    defer if (args_in.profiler) |p| p.noteLedger(ledger.peak.load(.monotonic), args_in.max_memory);
    // What this query binds draws its programs from the ledger, for as long as the ledger is the query's.
    if (args_in.plan_cache) |c| {
        c.ledger = &ledger;
        c.tree_plans = ctx.tuning.tree_plans;
    }
    defer if (args_in.plan_cache) |c| {
        c.ledger = null;
    };
    defer if (args_in.plan_cache) |c| c.releaseProgram();
    // A join reads its builds first, on this ledger; the probe binds against footers given the build columns.
    var args = args_in;
    const joined = try engine_join.prepare(ctx, arena, args_in, &ledger);
    // A process about to exit leaves the builds to it, as the scan leaves its tables (`leave_regions`): unmapping a
    // large dimension's arrays is serial time the exit would only repeat. Builds that check for leaks free them.
    defer if (joined) |j| if (!ctx.exit_after or std.debug.runtime_safety) j.release();
    errdefer if (ctx.exit_after and !std.debug.runtime_safety and args.remote_footers != null)
        if (joined) |j| j.release();
    if (joined) |j| {
        args.plan_source = j.source(args_in.plan_source.?);
        args.join = j;
    }

    // 1. Open all inputs — local mmap or s3 parallel range-fetch.
    //    This step already does column pruning for s3 (parses the
    //    aggregate to know which leaves to fetch), so by the time we
    //    return, every Input.bytes contains exactly what the scan
    //    needs.
    const prof = profile.threadOf(args.profiler, .main);
    const t_open = nowMonoNs();
    var opened = try openInputs(ctx, arena, args, .{
        .limit = s3FetchWindow(ctx.env, args.max_memory),
        .footer_only = explain or empty_result,
    });
    defer opened.deinit();
    if (args.observed_sources) |observed| {
        try opened.recordSources(observed, args.diag);
        if (joined) |j| try j.recordSources(observed, args.diag);
    }
    errdefer changed.* = !opened.whole() or if (joined) |j| std.meta.isError(j.intact()) else false;
    const t_open_end = nowMonoNs();
    t.read_ns = @intCast(t_open_end - t_open);
    profile.record(prof, .open_inputs, t_open, t_open_end, profile.args(.{args.inputs.len}));

    // 2. Run the orchestrator. (Yes, this re-parses the aggregate —
    //    cheap, microseconds. Easier than threading the parsed AST
    //    through the open step + the scan step.) Footers parsed here are probed here; the scan probes the ones it
    //    parses.
    //    Local files may be read explicitly rather than faulted in (`io/local_reader.zig`); their footers are then
    //    parsed here from the mapping, since the scan's copy of the bytes holds only what the reader plans.
    var io_policy = local_reader.Policy.fromEnv(ctx.env);
    io_policy.cache = args.cache;
    // A GROUP BY cut by a plain COUNT or a count(DISTINCT) first and descending (sketch, census), or by a LIMIT with
    // no ORDER BY (first keys), reads the input twice: the mapping serves both passes (the first warms the page cache
    // for the second), where the explicit reader reads each row group once and so rules those cuts out. Even cold, the
    // two cheap passes beat one full grouping; when the cut then declines, the mapping costs little. Only `auto` is
    // steered: an explicit pread/io_uring keeps its exact fallback. What the strategies may cut by is
    // `ResultProgram.cutOrder` (under HAVING, no limit), and the shape is decided from the query bound to the footer,
    // as the scan binds it.
    var cut_args = args;
    cut_args.result_order = ResultProgram.cutOrder(args.result_order);
    // The footers, parsed once here when the cut shape needs one, serve the scan below as well.
    var steer_metas: ?[]const schema.FileMetaData = null;
    if (io_policy.profile == .auto and args.kind() == .grouped and cut_args.result_order.limit != null and
        !empty_result and allLocal(opened))
        if (sketchFromEnv(ctx.env)) |cfg| steer: {
            // A footer that does not parse is reported where the scan parses it; it steers nothing here.
            const m = joinedMetas(arena, opened, args, null, prof) catch break :steer;
            steer_metas = m;
            const meta0 = m[0];
            const bound_opt = try args.boundAggregate(arena, &meta0);
            const cut_shape: scan.CutShape = if (bound_opt) |b|
                if (b.layout) |l| l.cut else cut: {
                    var probe_args: scan.MultiAggArgs = .{
                        .inputs = &.{},
                        .aggregate = agg_str,
                        .group_by = args.group_by,
                        .select_cols = args.select_cols,
                        .result_order = cut_args.result_order,
                        .bound_aggregate = b,
                    };
                    probe_args.column_order = args.column_order;
                    break :cut scan.cutShape(arena, &meta0, probe_args);
                }
            else cut: {
                var probe_args: scan.MultiAggArgs = .{
                    .inputs = &.{},
                    .aggregate = agg_str,
                    .group_by = args.group_by,
                    .select_cols = args.select_cols,
                    .result_order = cut_args.result_order,
                };
                probe_args.column_order = args.column_order;
                break :cut scan.cutShape(arena, &meta0, probe_args);
            };
            switch (cut_shape) {
                .count => io_policy.profile = .mmap,
                .count_distinct, .first_keys => if (cfg.census) {
                    io_policy.profile = .mmap;
                },
                .none => {},
            }
        };
    // A join's rows cut by an integer probe column: the plan gains the cut the ranking finds, so the scan below reads
    // and groups only rows that can reach the answer (`join_topk.zig`). The footers parsed for it serve the scan too.
    const join_rows = args.join != null and args.result_order.repeat != null;
    if (join_rows and !explain and !empty_result and allLocal(opened)) narrow: {
        const m = steer_metas orelse (joinedMetas(arena, opened, args, null, prof) catch break :narrow);
        engine_join_topk.narrow(ctx, arena, args, opened.inputs, m, &ledger);
        steer_metas = m;
    }
    // Off Linux everything below is comptime-dead, so the reader (io_uring, futexes) is never compiled in there.
    const on_linux = @import("builtin").os.tag == .linux;
    const plan_io = localIoNeeds(opened, io_policy).plan;
    var probed = opened.membership;
    // A `row_groups` range lives in the footers parsed here; the scan's own parse would read every row group.
    const metas: ?[]const schema.FileMetaData = if (explain or empty_result or opened.has_preparsed_meta or plan_io or
        steer_metas != null or args.row_groups != null or args.plan_source != null)
    blk: {
        const m = steer_metas orelse try joinedMetas(arena, opened, args, args.diag, prof);
        const filter: ?filter_ast.Filter = if (try args.boundAggregate(arena, &m[0])) |bound| bound.filter else if (args.filter) |fs|
            (if (fs.len > 0) try bindFilter(arena, fs, &m[0], args) else null)
        else
            null;
        if (!explain and !empty_result) probed.add(try loadLocalMembership(arena, opened, m, filter, args.scan_all, false));
        break :blk m;
    } else null;
    const io = try chooseLocalIo(ctx.gpa, arena, args, opened, metas, io_policy, null, null, prof);
    const choice = io.choice;
    const io_mode = choice.mode;
    var scan_args = aggregateScanArgs(ctx, args, agg_str, opened.inputs, metas, cut_args.result_order, &ledger);
    // Passes over the mapping read their planned chunks ahead of the workers. `ZPQ_IO_ADVISE=off`: they fault them in;
    // `=always`: they advise resident pages too (coverage of the advice path on resident test inputs).
    const vars = if (@import("builtin").os.tag == .windows) WindowsEnvironment{ .environ = ctx.env } else ctx.env;
    const advise = vars.getPosix("ZPQ_IO_ADVISE") orelse "";
    if (!std.mem.eql(u8, advise, "off")) if (io.read_ahead) |ra| {
        scan_args.read_ahead = ra;
        scan_args.read_ahead.?.force = std.mem.eql(u8, advise, "always");
    };
    if (args.plan_source != null) scan_args.bound_aggregate = try args.boundAggregate(arena, &metas.?[0]);
    if (explain) {
        if (io_mode != .mmap) {
            // As `planLocalReader` hands the scan its inputs: gated, with the mapped file beside them.
            const gated = try arena.dupe(scan.Input, opened.inputs);
            for (gated, opened.mmaps) |*in, m| {
                in.gate = metadataGate();
                if (m != null) in.plan_bytes = in.bytes;
            }
            scan_args.inputs = gated;
        }
        return .{
            .aggregate = try scan.explainAggregate(ctx.gpa, arena, scan_args),
            .io_mode = if (allLocal(opened)) switch (io_mode) {
                .mmap => .mmap,
                .pread => .pread,
                .uring => .uring,
            } else if (hasGatedInputs(opened.inputs)) .s3_windowed else .s3_buffered,
            .io_reason = choice.reason,
            .encoded = scan_args.encoded,
            .max_memory = args.max_memory,
            .sketch = scan_args.sketch_topk,
            .result = .of(args.result_order),
            .conjuncts = blk: {
                const ms = metas orelse break :blk &.{};
                if (ms.len == 0) break :blk &.{};
                const filter = if (scan_args.bound_aggregate) |bound| bound.filter else if (args.filter) |text|
                    try filter_parser.parse(arena, text, &ms[0], null)
                else
                    null;
                break :blk try explainConjuncts(arena, filter, &ms[0]);
            },
            .join = if (args.join) |j| try j.explained(arena) else null,
        };
    }
    // Declared after `opened`, so it is torn down (its threads joined) before the mappings go.
    var reader: ?*local_reader.Reader = null;
    // Off Linux the reader never exists (`on_linux`), and its teardown's futex and close must not be compiled in.
    defer if (on_linux) if (reader) |rd| rd.destroy();
    const scan_inputs = if (empty_result) opened.inputs else try localReaderInputs(ctx, arena, args, opened, io, &ledger, null, &reader);
    const t_reader = nowMonoNs();
    defer if (reader) |rd| profile.record(prof, .local_read, t_reader, nowMonoNs(), profile.args(.{
        @as(u64, if (io_mode == .uring) 2 else 1),
        rd.stats.bytes.load(.monotonic),
        rd.threads.items.len,
        rd.stats.stalls.load(.monotonic),
        rd.stats.stall_ns.load(.monotonic),
        rd.stats.window_waits.load(.monotonic),
    }));
    var starter: ReadStarter = undefined;
    if (reader) |rd| {
        starter = .{ .rd = rd };
        scan_args.start_reads = .{
            .ctx = &starter,
            .start = ReadStarter.start,
            .abandon = ReadStarter.abandon,
            .planned = ReadStarter.planned,
        };
    }
    scan_args.inputs = scan_inputs;
    scan_args.group_sink = args.group_sink;
    var probe_sink: DictProbeSink = .{ .inputs = scan_inputs, .mmaps = opened.mmaps };
    if (args.kind() == .grouped and allLocal(opened)) {
        probe_sink.cold = try arena.alloc(DictProbeSink.Cold, scan_inputs.len);
        @memset(probe_sink.cold, @fromBackingInt(@intCast(0)));
        scan_args.dict_probe = .{ .ctx = &probe_sink, .add = DictProbeSink.add };
    }
    if (empty_result) {
        const empty_metas = try arena.dupe(schema.FileMetaData, metas.?);
        for (empty_metas) |*m| {
            m.num_rows = 0;
            m.row_groups = .empty;
        }
        scan_args.metas = empty_metas;
    }
    // A group-join's partials draw from the ledger too: their refusal is the ledger's.
    var r = scan.runMultiAggregate(ctx.gpa, arena, scan_args) catch |err| {
        if (reader) |rd| rd.reportFailure(err, args.diag);
        const refusal = if (args.join) |j| j.refusal(err) else err;
        // A join's rows are held as their groups: too many to hold is that limit, by name.
        return if (refusal == error.ExceededMemoryBudget and args.result_order.repeat != null) error.JoinRowsExceedBudget else refusal;
    };
    if (args.join) |j| if (try j.takeRows(ctx.gpa)) |rows| {
        // The group-join's answer stands in for the empty one the group tables gave (`GroupJoin.rows`).
        if (r.output.group_rows) |old| {
            for (old) |row| r.output.releaseRow(ctx.gpa, row);
            ctx.gpa.free(old);
        }
        // A Parquet answer comes as typed columns or a stream instead of rows, which the writer prefers: the group
        // tables' empty one would be written in place of the group-join's.
        if (r.output.typed) |*typed| typed.deinit(ctx.gpa);
        if (r.output.integer_stream) |stream| stream.state.deinit();
        if (r.output.byte_stream) |stream| stream.state.deinit();
        r.output.typed = null;
        r.output.integer_stream = null;
        r.output.byte_stream = null;
        r.output.group_rows = rows;
    };
    // Known once the reader has started, which the scan does once it has planned.
    if (reader) |rd| {
        const b = rd.backends();
        profile.record(prof, .local_backend, t_reader, t_reader, profile.args(.{
            b.uring_threads,
            b.pread_threads,
            b.direct_files,
            b.buffered_files,
        }));
    }
    t.parse_ns = r.timings.parse_ns;
    t.core = r.timings.core;
    t.decode_wall_ns = r.timings.decode_wall_ns;
    probed.add(r.membership);
    if (args.footer_resident_peak) |p| p.* = opened.footer_resident_peak;

    const intact: Intact = .{ .ctx = &opened, .check = struct {
        fn check(c: *const anyopaque) anyerror!void {
            const o: *const engine_input.OpenedInputs = @ptrCast(@alignCast(c));
            try o.intact();
        }
    }.check };
    var fingerprint = if (metas) |ms| if (ms.len > 0) metadata.valuesFingerprint(ms[0].schema.items) else null else null;
    if (fingerprint) |fp| if (scan_args.bound_aggregate) |bound| {
        const first = &metas.?[0];
        const held: column_types.Reads = try .init(arena, metadata.leafCount(first), bound);
        fingerprint = column_types.fingerprint(fp, first, held, joined != null);
    };
    if (joined) |j| if (fingerprint) |fp| {
        fingerprint = engine_join.replicaFingerprint(j, fp);
    };
    if (r.piped) {
        errdefer r.deinit(ctx.gpa);
        try intact.check(intact.ctx);
        return pipedResult(&r, t, probed);
    }
    const bound_layout = if (scan_args.bound_aggregate) |b| b.layout else null;
    return answerAggregate(ctx, arena, args, &r, &ledger, &t, probed, intact, fingerprint, bound_layout);
}

/// A stage whose groups went to the query that reads them: what it read, and no answer.
fn pipedResult(r: *const scan.MultiAggResult, t: Timings, probed: membership.Stats) AggResult {
    return .{
        .files_in = r.files_in,
        .rows_in = r.rows_in,
        .rows_scanned = r.rows_scanned,
        .rows_matched = r.rows_matched,
        .bytes_in = r.bytes_in,
        .bytes_out = 0,
        .row_groups_in = r.row_groups_in,
        .row_groups_pruned = r.row_groups_pruned,
        .row_groups_full_match = r.row_groups_full_match,
        .cols_stat_pruned = r.cols_stat_pruned,
        .membership = probed,
        .timings = t,
        .output = r.output,
    };
}

/// Where an aggregate's input is checked unchanged before its answer is printed (`OpenedInputs.intact`, or a CSV
/// mapping's).
pub const Intact = struct {
    ctx: *const anyopaque,
    check: *const fn (ctx: *const anyopaque) anyerror!void,
};

/// The answer of a scan's (or a CSV parse's, `csv_agg`) aggregate: the result program (HAVING, the SELECT list), then
/// the Parquet file, columnar sink, text or aggregate sink the query asked for. Owns `r`'s state from here on.
pub fn answerAggregate(
    ctx: Context,
    arena: std.mem.Allocator,
    args: QueryArgs,
    r: *scan.MultiAggResult,
    ledger: *core_memory.SharedBudget,
    t: *Timings,
    probed: membership.Stats,
    intact: Intact,
    fingerprint: ?[16]u8,
    bound_layout: ?*const @import("../core/meaning.zig").ResultLayout,
) !AggResult {
    const trace_tail = engine_env.envFlag(ctx.env, "ZPQ_JOIN_TRACE");
    defer {
        const start = if (trace_tail) nowMonoNs() else 0;
        r.state.deinit(ctx.gpa);
        if (trace_tail) std.debug.print("join tail: state release {d:.2} ms\n", .{@as(f64, @floatFromInt(nowMonoNs() - start)) / 1e6});
    }
    errdefer r.output.deinit(ctx.gpa);
    // ORDER BY keys index the SELECT list then the hidden terms, which GROUP BY rows follow column for column; with
    // computed columns they index the wider row `ResultProgram` makes.
    const order = if (bound_layout) |l| l.semantic_order else args.result_order;
    const post = order.post;
    const select = if (post) (if (bound_layout) |l| l.select_cols else args.select_cols.?) else &.{};
    if (!post) if (r.output.group_cols) |cols| for (order.keys) |key| std.debug.assert(key.column < cols.len);
    const grouped = r.output.group_rows != null;
    if (post and !grouped) try scalarAsRows(ctx.gpa, r);
    const program: ResultProgram = .{
        .order = order,
        .visible = r.visible_cols,
        .select = select,
        .calls = r.state.agg_calls,
        .sources = r.state.agg_sources,
        .workers = if (args.parallelism > 0) args.parallelism else system.discoverAvailableParallelism(ctx.env),
        .budget = ledger,
        .post_plan = if (bound_layout) |l| if (l.post_plan) |*pp| pp else null else null,
    };
    // Only rows repeat: an answer in another form would show each group once, which is not the join's rows.
    if (order.repeat != null and !grouped) return error.JoinRowsNotSupported;
    var tail_start = if (trace_tail) nowMonoNs() else 0;
    const late = try fetchBeforeCut(ctx.gpa, &r.output, program);
    if (trace_tail) tail_start = traceTail("fetch before cut", tail_start);
    program.finish(ctx.gpa, &r.output, &r.state.group_col_types) catch |err|
        return if (err == error.ExceededMemoryBudget) error.JoinRowsExceedBudget else err;
    if (trace_tail) tail_start = traceTail("result program", tail_start);
    if (late) try fetchAfterCut(ctx.gpa, &r.output, program);
    if (args.join) |j| try j.intact();
    if (trace_tail) _ = traceTail("fetch after cut", tail_start);
    const text_kinds = try answerTextKinds(ctx.gpa, r.output, r.state, args.output == null, args.diag);
    errdefer ctx.gpa.free(text_kinds);
    const answer_types = try answerTypes(ctx.gpa, r.output, r.state);
    errdefer ctx.gpa.free(answer_types);
    // Without GROUP BY, the aggregates shown: the hidden HAVING terms follow them.
    const n_aggs = if (r.output.group_rows == null) r.visible_cols orelse r.state.agg_calls.len else r.state.agg_calls.len;

    // 3. Optional 1-row parquet output. Aggregate output is local-only;
    //    S3 writes use the row-group streaming path.
    var bytes_out = try writeAggregateParquet(ctx, arena, args, r, n_aggs, ledger, t);

    if (args.columnar_sink) |cs| {
        try exportAggregateColumns(ctx.gpa, arena, cs, r.*, n_aggs, args.empty_scalar);
        releaseStreamAnswer(&r.output);
    }

    // Text used to print only after runQuery returned: preserve its input/error check before the first byte.
    try intact.check(intact.ctx);
    if (args.output == null) if (args.text_output) |text| {
        t.output_started_ns = nowMonoNs();
        var writer: StdoutWriter = .{ .fd = text.fd, .sink = text.sink, .diag = args.diag };
        const rows = if (args.empty_scalar) 0 else r.output.rowCount();
        try writeAggregateText(&writer, r.output, text_kinds, answer_types, rows, text.format);
        try writer.flush();
        bytes_out = writer.bytes_written;
        // Both stream states hold the query's ledger, and their bound outputs borrow this arena.
        releaseStreamAnswer(&r.output);
    };
    var answer: AggResult = .{
        .files_in = r.files_in,
        .rows_in = r.rows_in,
        .rows_scanned = r.rows_scanned,
        .rows_matched = r.rows_matched,
        .bytes_in = r.bytes_in,
        .bytes_out = bytes_out,
        .row_groups_in = r.row_groups_in,
        .row_groups_pruned = r.row_groups_pruned,
        .row_groups_full_match = r.row_groups_full_match,
        .cols_stat_pruned = r.cols_stat_pruned,
        .membership = probed,
        .timings = t.*,
        .output = r.output,
        .text_kinds = text_kinds,
        .answer_types = answer_types,
        .schema_fingerprint = fingerprint,
    };
    if (args.output == null) if (args.aggregate_sink) |sink| {
        try sink.write_fn(sink.ctx, answer);
        releaseStreamAnswer(&answer.output);
    };
    // The returned arenas live with AggResult; this invocation's ledger is stack-local.
    answer.output.detachArenaLedger();
    return answer;
}

// Keep this setup in its caller, as before extraction, so the scan's options need no outlined argument handoff.
/// The inputs' footers; under a join, with the build columns appended as virtual leaves (`engine/join.zig`).
fn joinedMetas(
    arena: std.mem.Allocator,
    opened: engine_input.OpenedInputs,
    args: QueryArgs,
    diag: ?*Diag,
    prof: ?*profile.Thread,
) ![]const schema.FileMetaData {
    const m = try column_types.settleAs(arena, try materializeMetas(arena, opened, diag, prof), args.column_types);
    const j = args.join orelse return m;
    const out = try arena.dupe(schema.FileMetaData, m);
    for (out) |*meta| try j.extend(arena, meta);
    return out;
}

inline fn aggregateScanArgs(
    ctx: Context,
    args: QueryArgs,
    agg_str: []const u8,
    inputs: []const scan.Input,
    metas: ?[]const schema.FileMetaData,
    order: expr_ast.ResultOrder,
    ledger: *core_memory.SharedBudget,
) scan.MultiAggArgs {
    const vars = if (@import("builtin").os.tag == .windows) WindowsEnvironment{ .environ = ctx.env } else ctx.env;
    const decode_rows_env = vars.getPosix("ZPQ_DECODE_BATCH_ROWS");
    var scan_args: scan.MultiAggArgs = .{
        .inputs = inputs,
        .metas = metas,
        .filter = args.filter,
        .aggregate = agg_str,
        .group_by = args.group_by,
        .parallelism = args.parallelism,
        .scan_all = args.scan_all,
        .trust_stats = args.trust_stats,
        // Aggregate consumers need presence, not an expanded level array when the encoded run proves every row
        // present. The forced legacy path is for cross-checks; dictionary consumers already make this proof.
        .fast_levels = args.fast_levels or !envDisables(ctx.env, "ZPQ_LEVEL_RUNS"),
        .level_runs = blk: {
            const v = vars.getPosix("ZPQ_LEVEL_RUNS") orelse break :blk null;
            if (std.mem.eql(u8, v, "0")) break :blk false;
            break :blk if (std.mem.eql(u8, v, "1")) true else null;
        },
        .decode_batch_rows = if (decode_rows_env) |v|
            std.fmt.parseInt(usize, v, 10) catch 0
        else
            0,
        .auto_decode_batches = decode_rows_env == null,
        .dependent_keys = !envDisables(ctx.env, "ZPQ_GROUP_KEY_FD"),
        .ordered_parts = !envDisables(ctx.env, "ZPQ_ORDERED_PARTS"),
        // Under a LIMIT, fetched values wait for the cut (`fetchAfterCut`).
        .defer_fetches = args.result_order.limit != null and !envDisables(ctx.env, "ZPQ_LATE_FETCH"),
        .expr_batch_rows = if (vars.getPosix("ZPQ_EXPR_BATCH_ROWS")) |v|
            std.fmt.parseInt(usize, v, 10) catch null
        else
            null,
        .encoded = args.encoded and !envDisables(ctx.env, "ZPQ_ENCODED"),
        .leave_regions = ctx.exit_after,
        .unordered = args.unordered,
        .select_cols = args.select_cols,
        .result_order = order,
        .post_order = if (args.result_order.post) args.result_order else null,
        .result_width = if (args.result_order.post) args.select_cols.?.len + args.result_order.hidden.len else 0,
        // Rows that repeat (`ResultOrder.repeat`) are repeated as rows: no typed columns, no stream.
        .typed_answer = args.typed_answer and args.output != null and args.result_order.repeat == null,
        .record_answer = (args.text_output != null or args.aggregate_sink != null) and args.output == null and
            args.result_order.repeat == null,
        .integer_records = !envDisables(ctx.env, "ZPQ_INTEGER_RECORDS"),
        .direct_hash_fold = blk: {
            const v = vars.getPosix("ZPQ_DIRECT_HASH_FOLD") orelse break :blk .auto;
            if (std.mem.eql(u8, v, "0") or std.mem.eql(u8, v, "false") or std.mem.eql(u8, v, "off")) break :blk .off;
            if (std.mem.eql(u8, v, "1") or std.mem.eql(u8, v, "true") or std.mem.eql(u8, v, "force")) break :blk .force;
            break :blk .auto;
        },
        .probe_diag = envFlag(ctx.env, "ZPQ_PROBE_DIAG") or envFlag(ctx.env, "ZPQ_G2_DIAG"),
        .sorted_count_stream = !envDisables(ctx.env, "ZPQ_SORTED_COUNT_STREAM"),
        .msd_records = !envDisables(ctx.env, "ZPQ_MSD_RECORDS"),
        .msd_cache_rows = if (vars.getPosix("ZPQ_MSD_CACHE_ROWS")) |v|
            std.fmt.parseInt(usize, v, 10) catch null
        else
            null,
        .byte_records = !envDisables(ctx.env, "ZPQ_BYTE_RECORDS"),
        .byte_top_partitions = if (vars.getPosix("ZPQ_BYTE_TOP_PARTITIONS")) |v|
            std.fmt.parseInt(usize, v, 10) catch null
        else
            null,
        .byte_top_batch_rows = if (vars.getPosix("ZPQ_BYTE_TOP_BATCH_ROWS")) |v|
            std.fmt.parseInt(usize, v, 10) catch null
        else
            null,
        .column_order = args.column_order,
        .max_memory = args.max_memory,
        .ledger = ledger,
        // Half the budget for decoded row groups: the S3 fetch window takes a quarter, GROUP BY tables the rest.
        .decode_limit = args.max_memory / 2,
        .diag = args.diag,
        .profiler = args.profiler,
        .sketch_topk = sketchFromEnv(ctx.env),
        .tuning = ctx.tuning,
        .partagg = args.partagg or envFlag(ctx.env, "ZPQ_PARTAGG"),
        .spill = !envDisables(ctx.env, "ZPQ_SPILL"),
        // Tests: a small threshold makes a small input move to the runs.
        .spill_groups = if (vars.getPosix("ZPQ_SPILL_GROUPS")) |v|
            std.fmt.parseInt(usize, v, 10) catch (1 << 18)
        else
            1 << 18,
        .distinct_pairs = if (envFlag(ctx.env, "ZPQ_DISTINCT_PAIRS"))
            .on
        else if (envDisables(ctx.env, "ZPQ_DISTINCT_PAIRS")) .off else .auto,
        .ndv_union = !envDisables(ctx.env, "ZPQ_NDV_UNION"),
        .dense = !envDisables(ctx.env, "ZPQ_DENSE"),
    };
    if (args.quiet_diagnostics) if (scan_args.sketch_topk) |*cfg| {
        cfg.trace = false;
    };
    return scan_args;
}

/// A scalar answer as the one-row GROUP BY answer a result program with computed columns reads: the aggregates'
/// names, types and values, which that program's rows then share.
pub fn scalarAsRows(gpa: std.mem.Allocator, r: *scan.MultiAggResult) !void {
    const out = &r.output;
    const aggs = out.aggs;
    std.debug.assert(aggs.len == r.state.agg_calls.len);
    const types = try gpa.alloc(scan.GroupColType, aggs.len);
    errdefer gpa.free(types);
    for (types, r.state.agg_calls, r.state.agg_sources) |*ty, call, source| ty.* = .ofAgg(call, source);
    const names = try gpa.alloc([]const u8, aggs.len);
    errdefer gpa.free(names);
    const slab = try gpa.alloc(scan.AggValue, aggs.len);
    errdefer gpa.free(slab);
    const rows = try gpa.alloc([]const scan.AggValue, 1);
    for (aggs, names, slab) |item, *name, *cell| {
        name.* = item.alias;
        cell.* = item.value;
    }
    rows[0] = slab;
    gpa.free(aggs);
    out.aggs = &.{};
    out.group_cols = names;
    out.group_rows = rows;
    out.slab = slab;
    out.owned_types = types;
    r.state.group_col_types = types;
}

fn writeAggregateParquet(
    ctx: Context,
    arena: std.mem.Allocator,
    args: QueryArgs,
    r: *scan.MultiAggResult,
    n_aggs: usize,
    ledger: *core_memory.SharedBudget,
    t: *Timings,
) !u64 {
    const prof = profile.threadOf(args.profiler, .main);
    var bytes_out: u64 = 0;
    if (args.output) |out_path| {
        if (std.mem.startsWith(u8, out_path, "s3://")) {
            return error.BadOutputUrl;
        }
        const t_footer = nowMonoNs();
        t.output_started_ns = t_footer;
        const st = r.state;
        const codec = args.codec orelse .SNAPPY;
        const zstd: compression.ZstdPlan = .{ .lambda = args.compress_priority.lambda() };
        // A big answer's columns encode on the query's workers, with a quarter of its budget for those in flight, as a
        // re-encode's output in flight takes, drawn from the ledger beside the answer, within the slack a GROUP BY's
        // merge and answer have past its limit.
        const encode: consumer.AggEncode = .{
            .parquet_version = args.parquet_version,
            .workers = if (args.parallelism > 0) args.parallelism else system.discoverAvailableParallelism(ctx.env),
            .budget = args.max_memory / 4,
            .ledger = ledger,
            .dictionary_bloom = args.bloom_filters_enabled,
        };
        ledger.limit += core_memory.finalize_allowance;
        defer ledger.limit -= core_memory.finalize_allowance;
        const names = r.output.group_cols;
        const fd = args.output_fd;
        bytes_out = if (r.output.integer_stream) |stream|
            try writeIntegerStream(
                arena,
                out_path,
                names.?,
                st.group_col_types.?,
                stream,
                codec,
                zstd,
                encode,
                fd,
                args.profiler,
            )
        else if (r.output.byte_stream) |stream|
            try writeByteStream(arena, out_path, st.group_col_types.?, stream, codec, zstd, encode, fd, args.profiler)
        else if (r.output.typed) |typed|
            try writeTypedParquet(arena, out_path, names.?, st.group_col_types.?, typed, codec, zstd, encode, fd)
        else if (r.output.group_rows) |rows|
            try writeGroupedParquet(arena, out_path, names.?, st.group_col_types.?, rows, codec, zstd, encode, fd)
        else
            try writeOneRowParquet(arena, out_path, st.agg_calls[0..n_aggs], st.accumulators[0..n_aggs], st.agg_sources[0..n_aggs], codec, zstd, encode, args.output_fd, args.empty_scalar or r.output.no_row);
        releaseStreamAnswer(&r.output);
        const t_footer_end = nowMonoNs();
        t.footer_ns += @intCast(t_footer_end - t_footer);
        profile.record(prof, .footer_write, t_footer, t_footer_end, profile.args(.{bytes_out}));
    }
    return bytes_out;
}

fn exportAggregateColumns(gpa: std.mem.Allocator, arena: std.mem.Allocator, cs: ColumnarSink, r: anytype, n_aggs: usize, empty: bool) !void {
    const out = r.output;
    if (out.integer_stream) |stream| {
        var lo: usize = 0;
        while (true) {
            var window = std.heap.ArenaAllocator.init(gpa);
            defer window.deinit();
            const hi = @min(stream.state.group_count, lo + consumer.answer_rg_rows);
            const a = try stream.window(window.allocator(), r.state.group_col_types.?, lo, hi, 1);
            const cols = try typedColumns(window.allocator(), out.group_cols.?, r.state.group_col_types.?, a);
            if (lo == 0) try cs.schema_fn(cs.ctx, cols.items);
            if (hi > lo) try cs.batch_fn(cs.ctx, cols.items, 0, hi - lo);
            lo = hi;
            if (lo == stream.state.group_count) return;
        }
    }
    if (out.byte_stream) |stream| {
        var lo: usize = 0;
        while (true) {
            var window = std.heap.ArenaAllocator.init(gpa);
            defer window.deinit();
            const hi = @min(stream.state.group_count, lo + consumer.answer_rg_rows);
            const a = try stream.window(window.allocator(), lo, hi, 1);
            for (r.state.group_col_types.?, a.columns) |ty, *col| {
                col.* = try answerColumn(window.allocator(), col.*, ty.source);
            }
            if (lo == 0) try cs.schema_fn(cs.ctx, a.columns);
            if (hi > lo) try cs.batch_fn(cs.ctx, a.columns, 0, hi - lo);
            lo = hi;
            if (lo == stream.state.group_count) return;
        }
    }
    var cols: std.ArrayList(expr_agg.OutputCol) = .empty;
    var rows: usize = 0;
    if (out.typed) |typed| {
        cols = try typedColumns(arena, out.group_cols.?, r.state.group_col_types.?, typed);
        rows = typed.rows;
    } else if (out.group_rows) |group_rows| {
        cols = try groupedColumns(arena, out.group_cols.?, r.state.group_col_types.?, group_rows);
        rows = group_rows.len;
    } else {
        for (r.state.agg_calls[0..n_aggs], 0..) |call, i| {
            for (try expr_agg.finalize(arena, call, r.state.accumulators[i])) |col| {
                try cols.append(arena, try answerColumn(arena, col, r.state.agg_sources[i]));
            }
        }
        rows = if (empty or out.no_row) 0 else 1;
    }
    try cs.schema_fn(cs.ctx, cols.items);
    var lo: usize = 0;
    while (lo < rows) {
        const hi = @min(rows, lo + consumer.answer_rg_rows);
        try cs.batch_fn(cs.ctx, cols.items, lo, hi);
        lo = hi;
    }
}

test "aggregate consumers conflict before input opening or output in every build mode" {
    const a = std.testing.allocator;
    const ctx: Context = .{ .gpa = a, .env = .empty, .io = std.testing.io };
    var buf: [8]u8 = undefined;
    var writer: std.Io.Writer = .fixed(&buf);
    var called = false;
    const Callback = struct {
        fn write(raw: *anyopaque, _: AggResult) !void {
            const flag: *bool = @ptrCast(@alignCast(raw));
            flag.* = true;
        }
    };
    const args: QueryArgs = .{
        .inputs = &.{"missing-must-not-open.parquet"},
        .aggregate = "count(*) AS c",
        .text_output = .{ .format = .json, .sink = &writer },
        .aggregate_sink = .{ .ctx = &called, .write_fn = Callback.write },
    };
    try std.testing.expectError(error.ConflictingAggregateSinks, runQuery(ctx, args));
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    try std.testing.expectError(error.ConflictingAggregateSinks, explainAggregate(ctx, arena.allocator(), args));
    try std.testing.expect(!called);
    try std.testing.expectEqual(@as(usize, 0), writer.buffered().len);
}

test "aggregate drains retain input-change precedence over a later write error" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "Windows disallows truncating a mapped file");
    const a = std.testing.allocator;
    const bytes = try metadata.readFileSlice("ci/fixtures/parquet/full_match.parquet", a);
    defer a.free(bytes);
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}/changed.parquet", .{tmp.path});
    const Callback = struct {
        path: []const u8,
        failure: anyerror,
        called: bool = false,
        fn write(raw: *anyopaque, _: AggResult) !void {
            const c: *@This() = @ptrCast(@alignCast(raw));
            const fd = try local_fs.createFile(c.path);
            local_fs.close(fd);
            c.called = true;
            return c.failure;
        }
    };
    const ctx: Context = .{ .gpa = a, .env = .empty, .io = std.testing.io };
    for ([_]anyerror{ error.BrokenPipe, error.NoSpaceLeft, error.WriteFailed }) |failure| {
        const fd = try local_fs.createFile(path);
        try local_fs.writeAll(fd, bytes);
        local_fs.close(fd);
        var callback: Callback = .{ .path = path, .failure = failure };
        try std.testing.expectError(error.InputChanged, runQuery(ctx, .{
            .inputs = &.{path},
            .aggregate = "count(*) AS c",
            .aggregate_sink = .{ .ctx = &callback, .write_fn = Callback.write },
        }));
        try std.testing.expect(callback.called);
    }
}

test "released group metadata never emits a scalar phantom row" {
    const answer: scan.AggOutput = .{
        .group_cols = &.{ "k", "c", "s" },
        .typed = .{ .rows = 5, .columns = &.{} },
    };
    try std.testing.expectEqual(@as(usize, 5), answer.rowCount());
    const formats = [_]PrintFormat{ .json, .jsonl, .csv };
    const expected = [_][]const u8{ "[]\n", "", "k,c,s\n" };
    for (formats, expected) |format, want| {
        var buf: [64]u8 = undefined;
        var writer: std.Io.Writer = .fixed(&buf);
        try writeAggregateText(&writer, answer, &.{}, &.{}, answer.rowCount(), format);
        try std.testing.expectEqualStrings(want, writer.buffered());
    }
}

fn traceTail(label: []const u8, since: i64) i64 {
    const now = nowMonoNs();
    std.debug.print("join tail: {s} {d:.2} ms\n", .{ label, @as(f64, @floatFromInt(now - since)) / 1e6 });
    return now;
}
