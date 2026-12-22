const engine_text = @import("text.zig");
const engine_types = @import("types.zig");
const engine_s3_rebase = @import("s3_rebase.zig");
const engine_s3_fetch = @import("s3_fetch.zig");
const engine_rank = @import("rank.zig");
const row_auto = @import("row_auto.zig");
const engine_write_window = @import("write_window.zig");
const engine_projection = @import("projection.zig");
const engine_input = @import("input.zig");
const engine_write = @import("write.zig");
const engine_env = @import("env.zig");
const engine_print = @import("print.zig");
const engine_aggregate = @import("aggregate.zig");
const fetchS3Schema = engine_input.fetchS3Schema;
const std = @import("std");
const profile = @import("../profile.zig");
const local_fs = @import("../local_fs.zig");
const local_reader = @import("../io/local_reader.zig");
const schema = @import("../core/schema.zig");
const compression = @import("../core/parquet/compression.zig");
const huge_pages = @import("../core/huge_pages.zig");
const consumer = @import("../core/consumer.zig");
const invariant = @import("../core/invariant.zig");
const scan = @import("../core/scan.zig");
const ResultProgram = @import("../core/result_program.zig").ResultProgram;
const Diag = @import("../core/diag.zig").Diag;
const agg_plan = @import("../core/agg_plan.zig");
const system = @import("../core/system.zig");
const metadata = @import("../core/parquet/metadata.zig");
const schema_tree = @import("../core/parquet/schema_tree.zig");
const hw = @import("../core/hw.zig");
const thrift = @import("../core/thrift.zig");
const expr_ast = @import("../core/expr/ast.zig");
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
const runQuery = engine_aggregate.runQuery;
const explainAggregate = engine_aggregate.explainAggregate;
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
const plannedResidency = engine_input.plannedResidency;
const LocalPlan = engine_input.LocalPlan;
const planLocalReads = engine_input.planLocalReads;
const planLocalReader = engine_input.planLocalReader;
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
const retypeOutputCol = engine_write.retypeOutputCol;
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

test "explainAggregate: local IO and environment knobs preserve dispatch, and every read mode bounds dictionaries" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const saved_cpu = hw.test_cpu;
    defer hw.test_cpu = saved_cpu;
    hw.test_cpu = hw.test_x86_typical;
    const gpa = std.testing.allocator;
    const modes = [_][*:0]const u8{ "ZPQ_IO_PROFILE=mmap", "ZPQ_IO_PROFILE=pread", "ZPQ_IO_PROFILE=uring" };
    for (modes, 0..) |mode, i| for ([_]bool{ false, true }) |disabled|
        for ([_]bool{ false, true }) |dense| {
            var arena_state = std.heap.ArenaAllocator.init(gpa);
            defer arena_state.deinit();
            const lines = [_:null]?[*:0]const u8{
                mode,
                if (disabled) "ZPQ_SKETCH_TOPK=0" else "ZPQ_SKETCH_TOPK=1",
                if (dense) "ZPQ_DENSE=1" else "ZPQ_DENSE=0",
                "ZPQ_ENCODED=0",
                "ZPQ_SKETCH_BITS=10",
            };
            const ctx: Context = .{ .gpa = gpa, .env = .{ .block = .{ .slice = &lines } }, .io = std.testing.io };
            const explained = try @import("test_query.zig").explainAggregate(ctx, arena_state.allocator(), .{
                .inputs = &.{"ci/fixtures/parquet/topk_skew.parquet"},
                .group_by = "k",
                .aggregate = "count(*) AS c",
                .result_order = .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 3 },
            });
            try std.testing.expectEqual(.plain_hash, explained.aggregate.plan.dispatch.strategy);
            // Selected dictionary COUNT domains need the exact union beside readers too. With dense disabled,
            // headers suffice. Off Linux every mode uses the mapping, where the count cut and the selected count
            // owner read the union.
            const mapped = i == 0 or @import("builtin").os.tag != .linux;
            const reasons = explained.aggregate.plan.reasons;
            try std.testing.expect(reasons.contains(.small_ndv));
            try std.testing.expectEqual(mapped or dense, reasons.contains(.dictionary_union));
            // EXPLAIN reports the facts actually collected, including the reader's domain probe.
            const planning = explained.aggregate.plan.facts.planning.?;
            if (mapped or dense) {
                try std.testing.expectEqual(.dictionary_union, planning.source);
                const why: @TypeOf(planning.why) = if (mapped) .mapped else .reader_probe;
                try std.testing.expectEqual(why, planning.why);
            } else {
                try std.testing.expectEqual(.dictionary_headers, planning.source);
                try std.testing.expectEqual(.no_choice, planning.why);
            }
            try std.testing.expect(!explained.encoded);
        };
}

test "explainAggregate: a mapped plain plan reads the union only where the partition rule could turn on it" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const saved_cpu = hw.test_cpu;
    defer hw.test_cpu = saved_cpu;
    hw.test_cpu = hw.test_x86_typical;
    const gpa = std.testing.allocator;
    const lines = [_:null]?[*:0]const u8{ "ZPQ_IO_PROFILE=mmap", "ZPQ_SKETCH_TOPK=0", "ZPQ_DENSE=0", "ZPQ_ENCODED=0" };
    const ctx: Context = .{ .gpa = gpa, .env = .{ .block = .{ .slice = &lines } }, .io = std.testing.io };
    // `group_by`, `max_memory`, then whether the union is asked for: a composite key's union sets no estimate, and a
    // lone key's can cross the pressure line only when its dictionaries' entries could. Asked for, it runs as far as
    // its own gates allow, as it did before any check (here to its budget at 4 KiB, and past its values at 1 MiB).
    const cases = [_]struct { []const u8, usize, bool }{
        .{ "k, n", 1 << 30, false },
        .{ "k, n", 4096, false },
        .{ "k", 1 << 30, false },
        .{ "k", 1 << 20, true },
        .{ "k", 4096, true },
    };
    for (cases) |c| {
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const explained = try @import("test_query.zig").explainAggregate(ctx, arena_state.allocator(), .{
            .inputs = &.{"ci/fixtures/parquet/topk_skew.parquet"},
            .group_by = c[0],
            .aggregate = "count(*) AS c",
            .max_memory = c[1],
        });
        try std.testing.expectEqual(.mmap, explained.io_mode);
        const planning = explained.aggregate.plan.facts.planning.?;
        if (c[2]) {
            try std.testing.expect(planning.why != .no_choice);
            try std.testing.expect(explained.aggregate.plan.reasons.contains(.dictionary_union_incomplete) or
                explained.aggregate.plan.reasons.contains(.dictionary_union_budget));
        } else {
            try std.testing.expectEqual(.dictionary_headers, planning.source);
            try std.testing.expectEqual(.no_choice, planning.why);
        }
    }
}

test "a row group past half the query's budget is read through the mapping, whatever read mode is asked for" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const gpa = std.testing.allocator;
    for ([_][*:0]const u8{ "ZPQ_IO_PROFILE=pread", "ZPQ_IO_PROFILE=uring" }) |mode| for ([_]usize{ 1 << 30, 4096 }) |mm| {
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const lines = [_:null]?[*:0]const u8{mode};
        const ctx: Context = .{ .gpa = gpa, .env = .{ .block = .{ .slice = &lines } }, .io = std.testing.io };
        const explained = try @import("test_query.zig").explainAggregate(ctx, arena_state.allocator(), .{
            .inputs = &.{"ci/fixtures/parquet/topk_skew.parquet"},
            .group_by = "k",
            .aggregate = "count(*) AS c",
            .max_memory = mm,
        });
        // The reader would hold a row group whole, beside everything the ledger holds; the mapping holds none of it.
        // Off Linux there is no reader: the mapping, whatever the budget.
        try std.testing.expectEqual(mm == 4096 or @import("builtin").os.tag != .linux, explained.io_mode == .mmap);
    };
}

test "explainAggregate: the facts a plan was made from, the admissible strategies and the winner" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const lines = [_:null]?[*:0]const u8{"ZPQ_IO_PROFILE=mmap"};
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
    const ctx: Context = .{ .gpa = std.testing.allocator, .env = env, .io = std.testing.io };
    const got = try @import("test_query.zig").explainAggregate(ctx, arena.allocator(), .{
        .inputs = &.{"ci/fixtures/parquet/topk_skew.parquet"},
        .group_by = "k",
        .aggregate = "count(*) AS c",
        .filter = "n < 0",
        .result_order = .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 3 },
    });
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    try writeAggregateExplanationJson(&out.writer, got);
    const json = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, out.written(), .{});
    defer json.deinit();
    const facts = json.value.object.get("facts").?.object;
    try std.testing.expectEqualStrings("mmap", json.value.object.get("io").?.string);
    try std.testing.expectEqualStrings("profile asked for this", json.value.object.get("io_reason").?.string);
    try std.testing.expect(json.value.object.get("io_fallback") == null);
    try std.testing.expectEqual(@as(i64, 20000), facts.get("rows").?.object.get("value").?.integer);
    try std.testing.expectEqualStrings("exact", facts.get("row_groups").?.object.get("provenance").?.string);
    try std.testing.expectEqualStrings("bound", facts.get("groups").?.object.get("provenance").?.string);
    try std.testing.expectEqualStrings("dictionary_union", facts.get("planning").?.object.get("source").?.string);
    try std.testing.expectEqualStrings("mapped", facts.get("planning").?.object.get("why").?.string);
    try std.testing.expectEqualStrings("estimate", facts.get("filter_pass").?.object.get("provenance").?.string);
    var plain = false;
    for (json.value.object.get("candidates").?.array.items) |c| {
        if (std.mem.eql(u8, c.object.get("strategy").?.string, "plain_hash")) plain = c.object.get("admissible").?.bool;
    }
    try std.testing.expect(plain);
    try std.testing.expectEqualStrings(
        json.value.object.get("strategy").?.string,
        json.value.object.get("winner").?.string,
    );
    // The deciding rule is one of the plan's reasons: here the filter no row passes drops the count cut.
    const rule = json.value.object.get("rule").?.string;
    try std.testing.expectEqualStrings("selective_filter", rule);
    var listed = false;
    for (json.value.object.get("reasons").?.array.items) |r| listed = listed or std.mem.eql(u8, r.string, rule);
    try std.testing.expect(listed);
}

test "explainAggregate: partitioned force agrees for API and environment" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    for ([_]bool{ false, true }) |api| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const lines = [_:null]?[*:0]const u8{
            "ZPQ_IO_PROFILE=mmap", if (api) "ZPQ_PARTAGG=0" else "ZPQ_PARTAGG=1",
        };
        const ctx: Context = .{
            .gpa = std.testing.allocator,
            .env = .{ .block = .{ .slice = &lines } },
            .io = std.testing.io,
        };
        const got = try @import("test_query.zig").explainAggregate(ctx, arena.allocator(), .{
            .inputs = &.{"ci/fixtures/parquet/topk_skew.parquet"},
            .group_by = "k",
            .aggregate = "count(*) AS c",
            .partagg = api,
        });
        try std.testing.expectEqual(.partitioned_hash, got.aggregate.plan.dispatch.strategy);
        var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer out.deinit();
        try writeAggregateExplanationJson(&out.writer, got);
        const json = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, out.written(), .{});
        defer json.deinit();
        try std.testing.expectEqualStrings("shared_partitions", json.value.object.get("merge").?.string);
    }
}

const TopnCase = struct {
    inputs: []const []const u8 = &topn_gather_inputs,
    max_memory: ?usize = null,
    select: ?[]const u8,
    filter: ?[]const u8 = null,
    keys: []const expr_ast.RowKey,
    /// Null sorts every row.
    limit: ?usize,
    offset: usize = 0,
};

const TopnRun = struct { out: []u8, paths: @import("../core/path_registry.zig").Taken };

/// Run a plain-row Top-N over the gather fixtures and return what it printed, on `gpa`, and the paths it took.
fn topnRun(gpa: std.mem.Allocator, env: std.process.Environ, c: TopnCase, j: usize, path: []const u8) !TopnRun {
    const fd = try local_fs.createFile(path);
    var paths: @import("../core/path_registry.zig").Taken = .{};
    {
        defer local_fs.close(fd);
        var args: QueryArgs = .{
            .inputs = c.inputs,
            .select = c.select,
            .filter = c.filter,
            .result_order = .{ .rows = c.keys, .limit = c.limit, .offset = c.offset },
            .parallelism = j,
        };
        if (c.max_memory) |m| args.max_memory = m;
        const done = try runPrintTo(.{ .gpa = gpa, .env = env, .io = std.testing.io }, args, .jsonl, c.limit, fd, c.offset);
        paths = done.timings.core.paths;
    }
    return .{ .out = try metadata.readFileSlice(path, gpa), .paths = paths };
}

fn topnPrint(gpa: std.mem.Allocator, env: std.process.Environ, c: TopnCase, j: usize, path: []const u8) ![]u8 {
    return (try topnRun(gpa, env, c, j, path)).out;
}

/// Overwrite the values of every data page in row group 0, outside leaf `keep`, whose rows all lie before row `end`:
/// decompressing one fails. Headers, levels and dictionaries are untouched, so a page passed by its header reads as
/// before. Returns how many pages it damaged.
fn poisonPagesBefore(bytes: []u8, meta: *const schema.FileMetaData, keep: usize, end: usize) !usize {
    var poisoned: usize = 0;
    for (meta.row_groups.items[0].columns.items, 0..) |chunk, ci| {
        if (ci == keep) continue;
        const md = chunk.meta_data.?;
        var pos: usize = @intCast(md.dictionary_page_offset orelse md.data_page_offset);
        const stop = pos + @as(usize, @intCast(md.total_compressed_size));
        var row: usize = 0;
        while (pos < stop) {
            var r = thrift.Reader.init(bytes[pos..stop]);
            const h = try schema.PageHeader.read(&r);
            const body = pos + r.pos;
            pos = body + @as(usize, @intCast(h.compressed_page_size));
            // Flat leaves: a V1 page's values are its rows. A V2 page's levels precede its compressed values.
            const rows: usize, const values: usize, const compressed = if (h.data_page_header_v2) |v2| .{
                @intCast(v2.num_rows),
                body + @as(usize, @intCast(v2.definition_levels_byte_length + v2.repetition_levels_byte_length)),
                v2.is_compressed,
            } else if (h.data_page_header) |v1| .{ @intCast(v1.num_values), body, true } else continue;
            defer row += rows;
            if (row + rows > end or !compressed or md.codec == .UNCOMPRESSED) continue;
            // A Snappy length no varint ends in five bytes.
            @memset(bytes[values..][0..5], 0xff);
            poisoned += 1;
        }
    }
    return poisoned;
}

test "a slice that keeps no row reads only the filter's columns, and the rows after it are those decoding every row gives" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX file fixture");
    std.Io.Dir.cwd().access(std.testing.io, topn_gather_inputs[0], .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const bytes = try metadata.readFileSlice(topn_gather_inputs[0], a);
    const meta = try metadata.open(a, bytes);
    // Under LIMIT 10 the first slices are rows 0-63, 64-191 and 192-447; `id = 945` is first kept by rows 448-959.
    // Every other column's pages wholly before row 448 are damaged: read for the slices that keep nothing, they fail.
    try std.testing.expect(try poisonPagesBefore(bytes, &meta, 0, 448) > 0);
    const damaged = try std.fmt.allocPrint(a, "{s}/damaged.parquet", .{tmp.path});
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = damaged, .data = bytes });
    const out = try std.fmt.allocPrint(a, "{s}/out.jsonl", .{tmp.path});

    const Run = struct {
        fn print(input: []const u8, filter: []const u8, j: usize, path: []const u8) ![]u8 {
            const fd = try local_fs.createFile(path);
            {
                defer local_fs.close(fd);
                // Statistics would rule out a group that keeps no row before it is read.
                const args: QueryArgs = .{ .inputs = &.{input}, .filter = filter, .parallelism = j, .scan_all = true };
                _ = try runPrintTo(.{ .gpa = std.testing.allocator, .env = .empty, .io = std.testing.io }, args, .jsonl, 10, fd, 0);
            }
            return metadata.readFileSlice(path, std.testing.allocator);
        }
    };
    for ([_]usize{ 1, 16 }) |j| {
        // A slice keeping rows below 448 reads the damage, so the damage is real.
        if (Run.print(damaged, "id < 5", j, out)) |got| {
            gpa.free(got);
            return error.TestUnexpectedResult;
        } else |_| {}
        for ([_][]const u8{ "id = 945", "id < 0" }) |filter| {
            const want = try Run.print(topn_gather_inputs[0], filter, j, out);
            defer gpa.free(want);
            const got = try Run.print(damaged, filter, j, out);
            defer gpa.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }
}

test "the parallel plain-row Top-N prints what reading every row group in order prints, at every -j" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    std.Io.Dir.cwd().access(std.testing.io, topn_gather_inputs[1], .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}/out.jsonl", .{tmp.path});
    const serial_block = try gpa.allocSentinel(?[*:0]const u8, 1, null);
    defer gpa.free(serial_block);
    serial_block[0] = "ZPQ_TOPN_GATHER=0";
    const serial: std.process.Environ = .{ .block = .{ .slice = serial_block } };
    const run_block = [_:null]?[*:0]const u8{"ZPQ_ROWS_RUN=1"};
    const forced_run: std.process.Environ = .{ .block = .{ .slice = &run_block } };

    const cases = [_]TopnCase{
        // Ties within and across row groups and files; NULL keys last either way.
        .{ .select = "id, k, s", .keys = &.{.{ .expr = "k", .descending = false }}, .limit = 7 },
        .{ .select = "id, k", .keys = &.{.{ .expr = "k", .descending = true }}, .limit = 25, .offset = 40 },
        // A dictionary turning PLAIN mid-chunk, under a filter leaving gaps between survivors.
        .{ .select = "id, s", .filter = "k > 3", .keys = &.{.{ .expr = "s", .descending = true }}, .limit = 9, .offset = 4 },
        .{ .select = null, .filter = "s LIKE 's01%'", .keys = &.{
            .{ .expr = "k", .descending = true },
            .{ .expr = "s", .descending = false },
        }, .limit = 20 },
        // NaN and NULL floats, unsigned and DECIMAL order, a timestamp.
        .{ .select = "id, f", .keys = &.{.{ .expr = "f", .descending = false }}, .limit = 12 },
        .{ .select = "id, f", .keys = &.{.{ .expr = "f", .descending = true }}, .limit = 12 },
        .{ .select = "id, u", .keys = &.{.{ .expr = "u", .descending = true }}, .limit = 5 },
        .{ .select = "u, id", .keys = &.{.{ .expr = "u", .descending = false }}, .limit = 5 },
        .{ .select = "dec, id, ts", .keys = &.{
            .{ .expr = "dec", .descending = true },
            .{ .expr = "id", .descending = false },
        }, .limit = 8, .offset = 3 },
        // More rows than a row group holds, and an OFFSET reaching the last rows.
        .{ .select = "id, ts, s", .keys = &.{.{ .expr = "ts", .descending = false }}, .limit = 1500 },
        .{ .select = "id", .keys = &.{.{ .expr = "k", .descending = false }}, .limit = 5, .offset = 5990 },
        // A string key coded by its dictionary throughout, whose footer minimum ('') proves nothing: the dictionary
        // bounds each row group, judged by a filter on that column alone, by one on others, or by none.
        .{ .select = "id, c", .filter = "c != ''", .keys = &.{.{ .expr = "c", .descending = false }}, .limit = 6 },
        .{ .select = "id, c", .filter = "c != ''", .keys = &.{.{ .expr = "c", .descending = true }}, .limit = 6, .offset = 2 },
        .{ .select = "c, k", .filter = "k > 30", .keys = &.{
            .{ .expr = "c", .descending = false },
            .{ .expr = "k", .descending = true },
        }, .limit = 9 },
        .{ .select = "id, c", .keys = &.{.{ .expr = "c", .descending = false }}, .limit = 4 },
        .{ .select = "id, c", .filter = "c IS NULL OR c > 'c55'", .keys = &.{.{ .expr = "c", .descending = false }}, .limit = 30 },
        // No row survives the filter.
        .{ .select = "id", .filter = "id < 0", .keys = &.{.{ .expr = "id", .descending = false }}, .limit = 3 },
        // Every row sorted (the full run), over the same types: NaN and NULL floats both ways, unsigned, DECIMAL with a
        // second key, a timestamp, a string with NULLs, and one coded by its dictionary.
        .{ .select = "id, f", .keys = &.{.{ .expr = "f", .descending = false }}, .limit = null },
        .{ .select = "id, f", .keys = &.{.{ .expr = "f", .descending = true }}, .limit = null },
        .{ .select = "id, u", .keys = &.{.{ .expr = "u", .descending = true }}, .limit = null },
        .{ .select = "dec, id", .keys = &.{ .{ .expr = "dec", .descending = true }, .{ .expr = "id", .descending = false } }, .limit = null },
        .{ .select = "id, ts", .keys = &.{.{ .expr = "ts", .descending = false }}, .limit = null },
        .{ .select = "id, s", .keys = &.{.{ .expr = "s", .descending = true }}, .limit = null },
        .{ .select = "id, c", .keys = &.{.{ .expr = "c", .descending = false }}, .limit = null },
        // More rows than one row group and a high OFFSET that still returns rows.
        .{ .select = "id, f", .keys = &.{.{ .expr = "f", .descending = false }}, .limit = 20, .offset = 5800 },
    };
    for (cases) |c| {
        const want = try topnPrint(gpa, serial, c, 1, path);
        defer gpa.free(want);
        for ([_]bool{ false, true }) |forced| for ([_]usize{ 1, 2, 16 }) |j| {
            const env: std.process.Environ = if (forced) forced_run else .empty;
            const got = try topnRun(gpa, env, c, j, path);
            defer gpa.free(got.out);
            std.testing.expectEqualStrings(want, got.out) catch |err| {
                std.debug.print("case: select {?s} where {?s} limit {?d} offset {d} -j{d}\n", .{ c.select, c.filter, c.limit, c.offset, j });
                return err;
            };
            // The bytes only count if the route asked for is the one that ran: a run that declined or was refused
            // is the serial heap's answer, and agrees with itself.
            const P = @import("../core/path_registry.zig").Path;
            const ran = got.paths.has(.row_run) or got.paths.has(.row_run_trivial);
            std.testing.expectEqual(forced, ran) catch |err| {
                std.debug.print("route: select {?s} limit {?d} -j{d} forced {}\n", .{ c.select, c.limit, j, forced });
                return err;
            };
            if (forced) {
                // At least two rows were ordered unless nothing was printed (an empty answer may be trivial).
                if (want.len > 0) try std.testing.expect(got.paths.has(.row_run));
                try std.testing.expect(!got.paths.has(.row_run_fallback) and !got.paths.has(.row_run_unsupported));
                // The storage mode is the one the keep asks for: the full run for no LIMIT, else a heap or a selection.
                const full = got.paths.has(P.row_run_full);
                try std.testing.expectEqual(c.limit == null, full and got.paths.has(.row_run));
                if (got.paths.has(.row_run)) try std.testing.expect(full or got.paths.has(P.row_run_heap) or got.paths.has(P.row_run_select));
            } else {
                try std.testing.expect(!got.paths.has(.row_run_heap) and !got.paths.has(.row_run_select) and !got.paths.has(.row_run_full));
            }
        };
    }
}

test "the parallel plain-row Top-N fails an allocation cleanly wherever it happens" {
    std.Io.Dir.cwd().access(std.testing.io, topn_gather_inputs[1], .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var setup = std.heap.ArenaAllocator.init(gpa);
    defer setup.deinit();
    const sa = setup.allocator();
    // Footer opening has failures of its own to report (an allocation there reads as bad metadata); open first.
    var inputs: [topn_gather_inputs.len]scan.Input = undefined;
    var metas: [topn_gather_inputs.len]schema.FileMetaData = undefined;
    for (topn_gather_inputs, &inputs, &metas) |path, *in, *m| {
        const bytes = try metadata.readFileSlice(path, sa);
        in.* = .{ .name = path, .bytes = bytes };
        m.* = try metadata.open(sa, bytes);
    }
    const args: QueryArgs = .{
        .inputs = &topn_gather_inputs,
        .select = "id, s, dec",
        .filter = "k > 40",
        .result_order = .{ .rows = &.{
            .{ .expr = "s", .descending = true },
            .{ .expr = "id", .descending = false },
        }, .limit = 4 },
        .parallelism = 1,
    };
    const proj = try planProjection(sa, args, &metas[0]);
    const items = try rankRowGroups(sa, &inputs, &metas, proj.row_keys[0], true);
    var baseline_t: Timings = .{};
    const baseline_ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var baseline = (try rankAndGather(baseline_ctx, sa, args, &inputs, &metas, proj.filter, proj.fetch, proj.output_specs, proj.row_keys, 4, items, &baseline_t)).?;
    const expected_ids = try sa.dupe(i64, baseline.out.cols[0].i64.values.items);
    baseline.deinit();
    const Run = struct {
        fn run(a: std.mem.Allocator, x: QueryArgs, ins: []const scan.Input, ms: []const schema.FileMetaData, p: ProjectionPlan, its: []RankedRG, expected: []const i64, mode: u8, h: usize) !void {
            // An arena that may grow a block in place allocates a varying number of times, by where the heap left
            // room; refusing every resize keeps the count fixed from run to run.
            var fixed: NoResizeAllocator = .{ .child = a };
            const fa = fixed.allocator();
            var arena = std.heap.ArenaAllocator.init(fa);
            defer arena.deinit();
            var t: Timings = .{};
            const run_lines = [_:null]?[*:0]const u8{"ZPQ_ROWS_RUN=1"};
            const env: std.process.Environ = if (mode == 2) .{ .block = .{ .slice = &run_lines } } else .empty;
            const ctx: Context = .{ .gpa = fa, .env = env, .io = std.testing.io };
            // The run route answers or declines, whatever allocation fails, setup included: an error out of it would
            // reach the user in place of the serial heap's answer.
            const got = rankAndGather(ctx, arena.allocator(), x, ins, ms, p.filter, p.fetch, p.output_specs, p.row_keys, h, its, &t) catch |e| {
                if (mode == 2) {
                    std.debug.print("the forced run raised {s}\n", .{@errorName(e)});
                    return error.RunRaised;
                }
                return e;
            };
            var g = got orelse return error.OutOfMemory;
            defer g.deinit();
            try std.testing.expectEqual(expected.len, g.out.num_rows);
            try std.testing.expectEqualSlices(i64, expected, g.out.cols[0].i64.values.items);
        }
    };
    for ([_]u8{ 0, 2 }) |mode| try std.testing.checkAllAllocationFailures(gpa, Run.run, .{
        args, @as([]const scan.Input, &inputs), @as([]const schema.FileMetaData, &metas), proj, items, expected_ids, mode, @as(usize, 4),
    });
    // Every row sorted, on the run: it keeps all of them, and each allocation of its whole route may fail.
    var every = args;
    every.result_order = .{ .rows = args.result_order.rows, .limit = null };
    const every_proj = try planProjection(sa, every, &metas[0]);
    const every_items = try rankRowGroups(sa, &inputs, &metas, every_proj.row_keys[0], false);
    const run_lines = [_:null]?[*:0]const u8{"ZPQ_ROWS_RUN=1"};
    const every_ctx: Context = .{ .gpa = gpa, .env = .{ .block = .{ .slice = &run_lines } }, .io = std.testing.io };
    var every_t: Timings = .{};
    var every_run = (try rankAndGather(every_ctx, sa, every, &inputs, &metas, every_proj.filter, every_proj.fetch, every_proj.output_specs, every_proj.row_keys, std.math.maxInt(usize), every_items, &every_t)).?;
    const every_ids = try sa.dupe(i64, every_run.out.cols[0].i64.values.items);
    every_run.deinit();
    try std.testing.expect(every_ids.len > 100);
    try std.testing.checkAllAllocationFailures(gpa, Run.run, .{
        every, @as([]const scan.Input, &inputs), @as([]const schema.FileMetaData, &metas), every_proj, every_items, every_ids, @as(u8, 2), std.math.maxInt(usize),
    });
}

test "kthKey is the h-th best key of the rows the filter keeps, either way up, at any thread count" {
    std.Io.Dir.cwd().access(std.testing.io, topn_gather_inputs[1], .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var setup = std.heap.ArenaAllocator.init(gpa);
    defer setup.deinit();
    const sa = setup.allocator();
    var inputs: [topn_gather_inputs.len]scan.Input = undefined;
    var metas: [topn_gather_inputs.len]schema.FileMetaData = undefined;
    for (topn_gather_inputs, &inputs, &metas) |path, *in, *m| {
        const bytes = try metadata.readFileSlice(path, sa);
        in.* = .{ .name = path, .bytes = bytes };
        m.* = try metadata.open(sa, bytes);
    }
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    const kth = engine_rank.kthKey;
    for ([_]bool{ false, true }) |descending| for ([_]usize{ 1, 3, 4 }) |j| for ([_]usize{ 1, 5, 40, 100000 }) |h| {
        const args: QueryArgs = .{
            .inputs = &topn_gather_inputs,
            .select = "id",
            .filter = "k > 40",
            .result_order = .{ .rows = &.{.{ .expr = "id", .descending = descending }}, .limit = h },
            .parallelism = j,
        };
        const proj = try planProjection(sa, args, &metas[0]);
        var t: Timings = .{};
        // The plain-row Top-N ranks the same rows: its h-th is the answer, and a heap that does not fill has none.
        const key = proj.row_keys[0];
        const ranked = try rankRowGroups(sa, &inputs, &metas, key, true);
        var g = (try rankAndGather(
            ctx,
            sa,
            args,
            &inputs,
            &metas,
            proj.filter,
            proj.fetch,
            proj.output_specs,
            proj.row_keys,
            h,
            ranked,
            &t,
        )).?;
        defer g.deinit();
        const ids = g.out.cols[0].i64.values.items;
        const items = try rankRowGroups(sa, &inputs, &metas, key, true);
        const got = try kth(ctx, sa, args, &inputs, &metas, proj.filter, proj.fetch, key, h, items, 1 << 28, false, &t);
        if (ids.len < h) {
            try std.testing.expect(got == null);
        } else try std.testing.expectEqual(@as(i128, ids[h - 1]), got.?.int);
    };
}

test "kthKey with the guard on declines before a read when no row group can be passed over, and after a short pilot" {
    std.Io.Dir.cwd().access(std.testing.io, topn_gather_inputs[1], .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var setup = std.heap.ArenaAllocator.init(gpa);
    defer setup.deinit();
    const sa = setup.allocator();
    var inputs: [topn_gather_inputs.len]scan.Input = undefined;
    var metas: [topn_gather_inputs.len]schema.FileMetaData = undefined;
    for (topn_gather_inputs, &inputs, &metas) |path, *in, *m| {
        const bytes = try metadata.readFileSlice(path, sa);
        in.* = .{ .name = path, .bytes = bytes };
        m.* = try metadata.open(sa, bytes);
    }
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    // Six row groups of 1,000 rows: `id` climbs through them (0..2999, 10000..12999), `k` spans 0..49 in each.
    const Run = struct {
        got: ?engine_rank.SortCell,
        scanned: u64,
    };
    const run = struct {
        fn at(
            c: Context,
            a: std.mem.Allocator,
            ins: []const scan.Input,
            ms: []const schema.FileMetaData,
            order_by: []const u8,
            h: usize,
            economical: bool,
        ) !Run {
            const args: QueryArgs = .{
                .inputs = &topn_gather_inputs,
                .select = "id",
                .result_order = .{ .rows = &.{.{ .expr = order_by, .descending = false }}, .limit = h },
                .parallelism = 2,
            };
            const proj = try planProjection(a, args, &ms[0]);
            const key = proj.row_keys[0];
            const items = try rankRowGroups(a, ins, ms, key, true);
            var t: Timings = .{};
            const kth = engine_rank.kthKey;
            const got = try kth(c, a, args, ins, ms, proj.filter, proj.fetch, key, h, items, 1 << 28, economical, &t);
            return .{ .got = got, .scanned = t.core.rows_scanned };
        }
    }.at;
    const ins: []const scan.Input = &inputs;
    const ms: []const schema.FileMetaData = &metas;

    // The key climbs: the pilot is the first row group, five others sort wholly after it, one in six stays to be read.
    // The guard lets it through, and the cut is the fifth id with only that row group read.
    const climbs = try run(ctx, sa, ins, ms, "id", 5, true);
    try std.testing.expectEqual(@as(i128, 4), climbs.got.?.int);
    try std.testing.expectEqual(@as(u64, 1000), climbs.scanned);
    const unguarded = try run(ctx, sa, ins, ms, "id", 5, false);
    try std.testing.expectEqual(climbs.got.?.int, unguarded.got.?.int);

    // `k` spans the same values in every row group: the pilot's worst key is no better than any other row group's best,
    // so the cut cannot pass over any, and nothing is read. Without the guard the same call reads and answers.
    const spans = try run(ctx, sa, ins, ms, "k", 5, true);
    try std.testing.expect(spans.got == null);
    try std.testing.expectEqual(@as(u64, 0), spans.scanned);
    try std.testing.expect((try run(ctx, sa, ins, ms, "k", 5, false)).got != null);

    // The statistics promise a cut, but the pilot holds fewer than 1,500 rows: it reads its row group, finds no cutoff,
    // and the others all stay, which is too many. The guard declines; unguarded, it ranks them all and answers.
    const short = try run(ctx, sa, ins, ms, "id", 1500, true);
    try std.testing.expect(short.got == null);
    try std.testing.expectEqual(@as(u64, 1000), short.scanned);
    try std.testing.expectEqual(@as(i128, 1499), (try run(ctx, sa, ins, ms, "id", 1500, false)).got.?.int);
}

/// Passes allocations through and refuses to grow or move one in place.
const NoResizeAllocator = struct {
    child: std.mem.Allocator,

    fn allocator(self: *NoResizeAllocator) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = alloc,
            .resize = std.mem.Allocator.noResize,
            .remap = std.mem.Allocator.noRemap,
            .free = free,
        } };
    }

    fn alloc(ctx: *anyopaque, n: usize, a: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *NoResizeAllocator = @ptrCast(@alignCast(ctx));
        return self.child.rawAlloc(n, a, ra);
    }

    fn free(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, ra: usize) void {
        const self: *NoResizeAllocator = @ptrCast(@alignCast(ctx));
        self.child.rawFree(m, a, ra);
    }
};

/// Counts the bytes held through it and the most held at once.
const PeakAllocator = struct {
    child: std.mem.Allocator,
    held: usize = 0,
    peak: usize = 0,

    fn allocator(self: *PeakAllocator) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn note(self: *PeakAllocator, old: usize, new: usize) void {
        self.held = self.held - old + new;
        self.peak = @max(self.peak, self.held);
    }

    fn alloc(ctx: *anyopaque, n: usize, a: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *PeakAllocator = @ptrCast(@alignCast(ctx));
        const p = self.child.rawAlloc(n, a, ra) orelse return null;
        self.note(0, n);
        return p;
    }

    fn resize(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, n: usize, ra: usize) bool {
        const self: *PeakAllocator = @ptrCast(@alignCast(ctx));
        if (!self.child.rawResize(m, a, n, ra)) return false;
        self.note(m.len, n);
        return true;
    }

    fn remap(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, n: usize, ra: usize) ?[*]u8 {
        const self: *PeakAllocator = @ptrCast(@alignCast(ctx));
        const p = self.child.rawRemap(m, a, n, ra) orelse return null;
        self.note(m.len, n);
        return p;
    }

    fn free(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, ra: usize) void {
        const self: *PeakAllocator = @ptrCast(@alignCast(ctx));
        self.child.rawFree(m, a, ra);
        self.note(m.len, 0);
    }
};

test "the parallel plain-row Top-N answers within the memory budget wherever reading in order does" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    // Review repros: winners scattered through one dictionary-coded row group, so the gather reads many short runs.
    const small = "ci/fixtures/parquet/topn_budget_80.parquet";
    const wide = "ci/fixtures/parquet/topn_budget_12k.parquet";
    std.Io.Dir.cwd().access(std.testing.io, wide, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}/out.jsonl", .{tmp.path});
    const serial_block = try gpa.allocSentinel(?[*:0]const u8, 1, null);
    defer gpa.free(serial_block);
    serial_block[0] = "ZPQ_TOPN_GATHER=0";
    const serial: std.process.Environ = .{ .block = .{ .slice = serial_block } };
    const by_s: []const expr_ast.RowKey = &.{.{ .expr = "s", .descending = false }};

    for ([_]usize{ 10, 20, 40, 80 }) |limit| for ([_]usize{ 8192, 16384, 32768, 65536, 131072 }) |budget| {
        const c: TopnCase = .{ .inputs = &.{small}, .max_memory = budget, .select = null, .keys = by_s, .limit = limit };
        const want = topnPrint(gpa, serial, c, 1, path) catch |err| switch (err) {
            error.ExceededMemoryBudget => continue,
            else => return err,
        };
        defer gpa.free(want);
        for ([_]usize{ 1, 3, 16 }) |j| {
            const got = try topnPrint(gpa, .empty, c, j, path);
            defer gpa.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    };

    for ([_]usize{ 100, 500, 1000, 2000 }) |limit| {
        const c: TopnCase = .{ .inputs = &.{wide}, .max_memory = 8 << 20, .select = null, .keys = by_s, .limit = limit };
        const want = try topnPrint(gpa, serial, c, 1, path);
        defer gpa.free(want);
        var peak: PeakAllocator = .{ .child = gpa };
        const got = try topnPrint(peak.allocator(), .empty, c, 1, path);
        defer gpa.free(got);
        try std.testing.expectEqualStrings(want, got);
        // Its own reservations stay within half the budget; decoding the row group and the printed answer are the rest.
        try std.testing.expect(peak.peak < 8 << 20);
    }
}

/// `PeakAllocator` for runs with workers: the bytes held through it and the most held at once, across threads.
const SharedPeakAllocator = struct {
    child: std.mem.Allocator,
    held: std.atomic.Value(usize) = .init(0),
    peak: std.atomic.Value(usize) = .init(0),

    fn allocator(self: *SharedPeakAllocator) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn grow(self: *SharedPeakAllocator, old: usize, new: usize) void {
        if (new >= old) {
            const now = self.held.fetchAdd(new - old, .monotonic) + (new - old);
            _ = self.peak.fetchMax(now, .monotonic);
        } else _ = self.held.fetchSub(old - new, .monotonic);
    }

    fn alloc(ctx: *anyopaque, n: usize, a: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *SharedPeakAllocator = @ptrCast(@alignCast(ctx));
        const p = self.child.rawAlloc(n, a, ra) orelse return null;
        self.grow(0, n);
        return p;
    }

    fn resize(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, n: usize, ra: usize) bool {
        const self: *SharedPeakAllocator = @ptrCast(@alignCast(ctx));
        if (!self.child.rawResize(m, a, n, ra)) return false;
        self.grow(m.len, n);
        return true;
    }

    fn remap(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, n: usize, ra: usize) ?[*]u8 {
        const self: *SharedPeakAllocator = @ptrCast(@alignCast(ctx));
        const p = self.child.rawRemap(m, a, n, ra) orelse return null;
        self.grow(m.len, n);
        return p;
    }

    fn free(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, ra: usize) void {
        const self: *SharedPeakAllocator = @ptrCast(@alignCast(ctx));
        self.child.rawFree(m, a, ra);
        self.grow(m.len, 0);
    }
};

/// One plain-row Top-N run measured three ways: what it printed or why it was refused, the route marks, the most the
/// allocator held while it ran (every working buffer, charged or not) and the most the ledgers held beside their limit.
const Measured = struct {
    out: ?[]u8,
    err: ?anyerror,
    paths: @import("../core/path_registry.zig").Taken,
    alloc_peak: usize,
    ledger_peak: u64,
    ledger_limit: u64,
    /// Bytes the allocator still held when the run returned, answer printed: nothing may outlive it.
    leaked: usize,
};

fn topnMeasured(gpa: std.mem.Allocator, env: std.process.Environ, c: TopnCase, j: usize, path: []const u8) !Measured {
    const fd = try local_fs.createFile(path);
    defer local_fs.close(fd);
    const limit = c.max_memory orelse (1 << 30);
    const p = try profile.Profiler.create(gpa, profile.Options.forBudget(limit), .{});
    defer p.destroy();
    var shared: SharedPeakAllocator = .{ .child = gpa };
    var args: QueryArgs = .{
        .inputs = c.inputs,
        .select = c.select,
        .filter = c.filter,
        .result_order = .{ .rows = c.keys, .limit = c.limit, .offset = c.offset },
        .parallelism = j,
        .profiler = p,
    };
    if (c.max_memory) |m| args.max_memory = m;
    var m: Measured = .{ .out = null, .err = null, .paths = .{}, .alloc_peak = 0, .ledger_peak = 0, .ledger_limit = 0, .leaked = 0 };
    if (runPrintTo(.{ .gpa = shared.allocator(), .env = env, .io = std.testing.io }, args, .jsonl, c.limit, fd, c.offset)) |done| {
        m.paths = done.timings.core.paths;
    } else |e| m.err = e;
    m.alloc_peak = shared.peak.load(.monotonic);
    m.leaked = shared.held.load(.monotonic);
    m.ledger_peak = p.ledger_peak;
    m.ledger_limit = p.ledger_limit;
    if (m.err == null) m.out = try metadata.readFileSlice(path, gpa);
    return m;
}

/// Fails the `at`-th allocation and no other, counting them all.
const OneShotFailingAllocator = struct {
    child: std.mem.Allocator,
    at: usize,
    count: usize = 0,
    failed: bool = false,

    fn allocator(self: *OneShotFailingAllocator) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = alloc,
            .resize = std.mem.Allocator.noResize,
            .remap = std.mem.Allocator.noRemap,
            .free = free,
        } };
    }

    fn alloc(ctx: *anyopaque, n: usize, a: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *OneShotFailingAllocator = @ptrCast(@alignCast(ctx));
        defer self.count += 1;
        if (self.count == self.at) {
            self.failed = true;
            return null;
        }
        return self.child.rawAlloc(n, a, ra);
    }

    fn free(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, ra: usize) void {
        const self: *OneShotFailingAllocator = @ptrCast(@alignCast(ctx));
        self.child.rawFree(m, a, ra);
    }
};

test "the run's funded estimate is never below what its ledger held, whatever the shape, keep and workers" {
    std.Io.Dir.cwd().access(std.testing.io, topn_gather_inputs[1], .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var setup = std.heap.ArenaAllocator.init(gpa);
    defer setup.deinit();
    const sa = setup.allocator();
    var inputs: [topn_gather_inputs.len]scan.Input = undefined;
    var metas: [topn_gather_inputs.len]schema.FileMetaData = undefined;
    for (topn_gather_inputs, &inputs, &metas) |path, *in, *m| {
        const bytes = try metadata.readFileSlice(path, sa);
        in.* = .{ .name = path, .bytes = bytes };
        m.* = try metadata.open(sa, bytes);
    }
    const Shape = struct { select: ?[]const u8, filter: ?[]const u8 = null, key: []const u8, descending: bool = false, limit: ?usize };
    const shapes = [_]Shape{
        .{ .select = "id, s, dec", .key = "s", .limit = 40 },
        .{ .select = "id, f", .key = "f", .descending = true, .limit = 2000 },
        .{ .select = null, .key = "k", .limit = null },
        .{ .select = "id, c, ts", .filter = "k > 3", .key = "c", .limit = 500 },
        .{ .select = "id, u, dec", .key = "dec", .limit = 3 },
    };
    for (shapes) |shape| for ([_]usize{ 1, 2, 3, 6 }) |workers| {
        const keys = [_]expr_ast.RowKey{.{ .expr = shape.key, .descending = shape.descending }};
        const args: QueryArgs = .{
            .inputs = &topn_gather_inputs,
            .select = shape.select,
            .filter = shape.filter,
            .result_order = .{ .rows = &keys, .limit = shape.limit },
            .parallelism = workers,
        };
        const keep = shape.limit orelse std.math.maxInt(usize);
        const proj = try planProjection(sa, args, &metas[0]);
        const items = try rankRowGroups(sa, &inputs, &metas, proj.row_keys[0], shape.limit != null);
        const geo = row_auto.geometry(items, &metas, proj.filter, true, proj.fetch, proj.output_specs, proj.row_keys, keep);
        const p = try profile.Profiler.create(gpa, profile.Options.forBudget(1 << 30), .{});
        defer p.destroy();
        var run_args = args;
        run_args.profiler = p;
        var t: Timings = .{};
        const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
        var g = (try engine_rank.rankAndGatherWith(ctx, sa, run_args, &inputs, &metas, proj.filter, proj.fetch, proj.output_specs, proj.row_keys, keep, items, &t, true, workers)) orelse return error.RunDeclined;
        defer g.deinit();
        const estimate = row_auto.runBytes(geo, keep, workers, workers);
        errdefer std.debug.print("{s} limit {?d} workers {d}: held {d}, estimate {d}\n", .{ shape.key, shape.limit, workers, p.ledger_peak, estimate });
        try std.testing.expect(p.ledger_peak > 0 and p.ledger_peak <= estimate);
    };
}

test "funded estimate covers uneven dictionary strings, escaped zero-byte keys, and plain long strings" {
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var setup = std.heap.ArenaAllocator.init(gpa);
    defer setup.deinit();
    const sa = setup.allocator();

    const makeSet = struct {
        fn build(
            a: std.mem.Allocator,
            dir: []const u8,
            tag: []const u8,
            lens: [3]usize,
            mods: [3]usize,
            with_zero: bool,
        ) ![3][]const u8 {
            var paths: [3][]const u8 = undefined;
            const n: usize = 1500;
            const col_names = [_][]const u8{ "id", "k" };
            const col_types = [_]scan.GroupColType{
                .{ .lane = .i64, .nullable = false },
                .{ .lane = .string, .nullable = false },
            };
            for (lens, mods, 0..) |str_len, mod, fi| {
                const ids = try a.alloc(i64, n);
                const id_defs = try a.alloc(u32, n);
                const strs = try a.alloc([]const u8, n);
                const str_defs = try a.alloc(u32, n);
                for (0..n) |i| {
                    ids[i] = @intCast(fi * n + i);
                    id_defs[i] = 1;
                    str_defs[i] = 1;
                    const buf = try a.alloc(u8, str_len);
                    @memset(buf, if (with_zero) 0 else 'x');
                    const tag_s = try std.fmt.bufPrint(buf[0..@min(8, str_len)], "{x:0>8}", .{i % mod});
                    _ = tag_s;
                    strs[i] = buf;
                }
                var cols = [_]scan.TypedAnswer.TypedColumn{
                    .{ .i64 = .{ .values = ids, .defs = id_defs } },
                    .{ .string = .{ .values = strs, .defs = str_defs } },
                };
                const answer: scan.TypedAnswer = .{ .rows = n, .columns = &cols };
                const path = try std.fmt.allocPrint(a, "{s}/{s}_{d}.parquet", .{ dir, tag, fi });
                _ = try writeTypedParquet(a, path, &col_names, &col_types, answer, .SNAPPY, .{}, .{ .parquet_version = .v1 }, null);
                paths[fi] = path;
            }
            return paths;
        }
    }.build;

    const sets = [_]struct {
        name: []const u8,
        lens: [3]usize,
        mods: [3]usize,
        with_zero: bool,
        expect_insufficient: bool,
    }{
        .{ .name = "uneven_dict_exact", .lens = .{ 16, 60, 16 }, .mods = .{ 16, 64, 16 }, .with_zero = false, .expect_insufficient = true },
        .{ .name = "escaped_dict_exact", .lens = .{ 16, 60, 16 }, .mods = .{ 16, 64, 16 }, .with_zero = true, .expect_insufficient = true },
        .{ .name = "truncated_dict_long", .lens = .{ 16, 240, 16 }, .mods = .{ 16, 64, 16 }, .with_zero = false, .expect_insufficient = true },
        .{ .name = "plain_escaped", .lens = .{ 40, 200, 40 }, .mods = .{ 1500, 1500, 1500 }, .with_zero = true, .expect_insufficient = false },
    };
    const keys = [_]expr_ast.RowKey{
        .{ .expr = "k", .descending = false },
        .{ .expr = "id", .descending = false },
    };
    for (sets) |s| {
        const paths = try makeSet(sa, tmp.path, s.name, s.lens, s.mods, s.with_zero);
        var inputs: [3]scan.Input = undefined;
        var metas: [3]schema.FileMetaData = undefined;
        for (paths, &inputs, &metas) |path, *in, *m| {
            const bytes = try metadata.readFileSlice(path, sa);
            in.* = .{ .name = path, .bytes = bytes };
            m.* = try metadata.open(sa, bytes);
        }
        for ([_]?usize{ 500, 1500, null }) |limit| for ([_]usize{ 1, 2, 4 }) |workers| {
            const keep = limit orelse std.math.maxInt(usize);
            const args: QueryArgs = .{
                .inputs = &paths,
                .select = "id, k",
                .result_order = .{ .rows = &keys, .limit = limit },
                .parallelism = workers,
            };
            const proj = try planProjection(sa, args, &metas[0]);
            const items = try rankRowGroups(sa, &inputs, &metas, proj.row_keys[0], limit != null);
            const geo = row_auto.geometry(items, &metas, proj.filter, true, proj.fetch, proj.output_specs, proj.row_keys, keep);
            try std.testing.expectEqual(s.expect_insufficient, geo.insufficient);
            const p = try profile.Profiler.create(gpa, profile.Options.forBudget(1 << 30), .{});
            defer p.destroy();
            var run_args = args;
            run_args.profiler = p;
            var t: Timings = .{};
            const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
            var g = (try engine_rank.rankAndGatherWith(ctx, sa, run_args, &inputs, &metas, proj.filter, proj.fetch, proj.output_specs, proj.row_keys, keep, items, &t, true, workers)) orelse return error.RunDeclined;
            defer g.deinit();
            const estimate = row_auto.runBytes(geo, keep, workers, workers);
            errdefer std.debug.print("{s} limit {?d} workers {d}: held {d}, estimate {d}\n", .{ s.name, limit, workers, p.ledger_peak, estimate });
            try std.testing.expect(p.ledger_peak > 0 and p.ledger_peak <= estimate);
        };
    }
}

test "live string estimate exceeds mapping floor and fails when string expansion is underestimated" {
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var setup = std.heap.ArenaAllocator.init(gpa);
    defer setup.deinit();
    const sa = setup.allocator();

    const makeLiveSet = struct {
        fn build(
            a: std.mem.Allocator,
            dir: []const u8,
            tag: []const u8,
            n: usize,
            lens: [3]usize,
            mods: [3]usize,
            with_zero: bool,
            codec: schema.CompressionCodec,
        ) ![3][]const u8 {
            var paths: [3][]const u8 = undefined;
            const col_names = [_][]const u8{ "id", "k" };
            const col_types = [_]scan.GroupColType{
                .{ .lane = .i64, .nullable = false },
                .{ .lane = .string, .nullable = false },
            };
            for (lens, mods, 0..) |str_len, mod, fi| {
                const ids = try a.alloc(i64, n);
                const id_defs = try a.alloc(u32, n);
                const strs = try a.alloc([]const u8, n);
                const str_defs = try a.alloc(u32, n);
                for (0..n) |i| {
                    ids[i] = @intCast(fi * n + i);
                    id_defs[i] = 1;
                    str_defs[i] = 1;
                    const buf = try a.alloc(u8, str_len);
                    @memset(buf, if (with_zero and fi == 1) 0 else 'x');
                    _ = try std.fmt.bufPrint(buf[0..@min(8, str_len)], "{x:0>8}", .{i % mod});
                    strs[i] = buf;
                }
                var cols = [_]scan.TypedAnswer.TypedColumn{
                    .{ .i64 = .{ .values = ids, .defs = id_defs } },
                    .{ .string = .{ .values = strs, .defs = str_defs } },
                };
                const answer: scan.TypedAnswer = .{ .rows = n, .columns = &cols };
                const path = try std.fmt.allocPrint(a, "{s}/{s}_{d}.parquet", .{ dir, tag, fi });
                _ = try writeTypedParquet(a, path, &col_names, &col_types, answer, codec, .{}, .{ .parquet_version = .v1 }, null);
                paths[fi] = path;
            }
            return paths;
        }
    }.build;

    const keys = [_]expr_ast.RowKey{
        .{ .expr = "k", .descending = false },
        .{ .expr = "id", .descending = false },
    };
    const workers: usize = 2;
    const budget: usize = 1 << 30;
    const mapping_floor: usize = workers * (4 << 20);

    // 1. Live usable dictionary-encoded route (UNCOMPRESSED + distinct_count): exceeds mapping floor and fails
    // under a naive uncomp/rows (PLAIN-like) estimate.
    {
        const n: usize = 45_000;
        const limit: usize = 40_000;
        const mods = [3]i64{ 64, 256, 64 };
        const paths = try makeLiveSet(sa, tmp.path, "live_dict", n, .{ 16, 256, 16 }, .{ 64, 256, 64 }, true, .UNCOMPRESSED);
        var inputs: [3]scan.Input = undefined;
        var metas: [3]schema.FileMetaData = undefined;
        for (paths, &inputs, &metas) |path, *in, *m| {
            const bytes = try metadata.readFileSlice(path, sa);
            in.* = .{ .name = path, .bytes = bytes };
            m.* = try metadata.open(sa, bytes);
        }
        try std.testing.expect(metas[1].row_groups.items[0].columns.items[1].meta_data.?.dictionary_page_offset != null);

        const args: QueryArgs = .{
            .inputs = &paths,
            .select = "id, k",
            .result_order = .{ .rows = &keys, .limit = limit },
            .parallelism = workers,
        };
        const proj = try planProjection(sa, args, &metas[0]);
        const items = try rankRowGroups(sa, &inputs, &metas, proj.row_keys[0], true);

        // Before distinct_count is populated, L1 classifies width as unknown (up-front row_heap).
        const pre_geo = row_auto.geometry(items, &metas, proj.filter, true, proj.fetch, proj.output_specs, proj.row_keys, limit);
        try std.testing.expect(pre_geo.insufficient);

        // With trusted distinct_count present on UNCOMPRESSED dictionary pages, the bound is usable.
        for (&metas, mods) |*m, mod| {
            m.row_groups.items[0].columns.items[1].meta_data.?.statistics.?.distinct_count = mod;
        }
        const geo = row_auto.geometry(items, &metas, proj.filter, true, proj.fetch, proj.output_specs, proj.row_keys, limit);
        try std.testing.expect(!geo.insufficient);
        try std.testing.expectEqual(@as(usize, workers), row_auto.fundedWorkers(geo, limit, workers, workers, budget));

        const p = try profile.Profiler.create(gpa, profile.Options.forBudget(budget), .{});
        defer p.destroy();
        var run_args = args;
        run_args.profiler = p;
        var t: Timings = .{};
        const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
        var g = (try engine_rank.rankAndGatherWith(ctx, sa, run_args, &inputs, &metas, proj.filter, proj.fetch, proj.output_specs, proj.row_keys, limit, items, &t, true, workers)) orelse return error.RunDeclined;
        defer g.deinit();

        const estimate = row_auto.runBytes(geo, limit, workers, workers);

        // Negative control: treating the dictionary chunk like PLAIN without expansion (`uncomp / rows`).
        var naive_metas = try sa.alloc(schema.FileMetaData, 3);
        for (metas, 0..) |m, mi| {
            naive_metas[mi] = m;
            const rgs_slice = try sa.dupe(schema.RowGroup, m.row_groups.items);
            const cols_slice = try sa.dupe(schema.ColumnChunk, rgs_slice[0].columns.items);
            var plain_encs: schema.EncodingList = .empty;
            try plain_encs.append(sa, .PLAIN);
            var cm = cols_slice[1].meta_data.?;
            cm.dictionary_page_offset = null;
            cm.encodings = plain_encs;
            cm.encoding_stats = null;
            cm.statistics = null;
            cols_slice[1].meta_data = cm;
            rgs_slice[0].columns = .empty;
            try rgs_slice[0].columns.appendSlice(sa, cols_slice);
            naive_metas[mi].row_groups = .empty;
            try naive_metas[mi].row_groups.appendSlice(sa, rgs_slice);
        }
        const naive_geo = row_auto.geometry(items, naive_metas, proj.filter, true, proj.fetch, proj.output_specs, proj.row_keys, limit);
        const naive_estimate = row_auto.runBytes(naive_geo, limit, workers, workers);

        errdefer std.debug.print("live_dict: held={d} estimate={d} naive={d} floor={d}\n", .{ p.ledger_peak, estimate, naive_estimate, mapping_floor });
        try std.testing.expect(p.ledger_peak > mapping_floor);
        try std.testing.expect(p.ledger_peak <= estimate);
        try std.testing.expect(p.ledger_peak > naive_estimate);
    }

    // 2. Live PLAIN escaped long-string route (unmodified footer): exceeds mapping floor and fails when string
    // expansion is underestimated.
    {
        const n: usize = 25_000;
        const limit: usize = 25_000;
        const paths = try makeLiveSet(sa, tmp.path, "live_plain", n, .{ 16, 256, 16 }, .{ n, n, n }, true, .SNAPPY);
        var inputs: [3]scan.Input = undefined;
        var metas: [3]schema.FileMetaData = undefined;
        for (paths, &inputs, &metas) |path, *in, *m| {
            const bytes = try metadata.readFileSlice(path, sa);
            in.* = .{ .name = path, .bytes = bytes };
            m.* = try metadata.open(sa, bytes);
        }
        try std.testing.expect(metas[1].row_groups.items[0].columns.items[1].meta_data.?.dictionary_page_offset == null);

        const args: QueryArgs = .{
            .inputs = &paths,
            .select = "id, k",
            .result_order = .{ .rows = &keys, .limit = limit },
            .parallelism = workers,
        };
        const proj = try planProjection(sa, args, &metas[0]);
        const items = try rankRowGroups(sa, &inputs, &metas, proj.row_keys[0], true);
        const geo = row_auto.geometry(items, &metas, proj.filter, true, proj.fetch, proj.output_specs, proj.row_keys, limit);
        try std.testing.expect(!geo.insufficient);
        try std.testing.expectEqual(@as(usize, workers), row_auto.fundedWorkers(geo, limit, workers, workers, budget));

        const p = try profile.Profiler.create(gpa, profile.Options.forBudget(budget), .{});
        defer p.destroy();
        var run_args = args;
        run_args.profiler = p;
        var t: Timings = .{};
        const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
        var g = (try engine_rank.rankAndGatherWith(ctx, sa, run_args, &inputs, &metas, proj.filter, proj.fetch, proj.output_specs, proj.row_keys, limit, items, &t, true, workers)) orelse return error.RunDeclined;
        defer g.deinit();

        const estimate = row_auto.runBytes(geo, limit, workers, workers);

        // Negative control: underestimating string column width as fixed-width 8-byte scalars with no tail/payload expansion.
        var naive_metas = try sa.alloc(schema.FileMetaData, 3);
        for (metas, 0..) |m, mi| {
            naive_metas[mi] = m;
            const elems_slice = try sa.dupe(schema.SchemaElement, m.schema.items);
            elems_slice[2].type = .INT64;
            naive_metas[mi].schema = .empty;
            try naive_metas[mi].schema.appendSlice(sa, elems_slice);
            const rgs_slice = try sa.dupe(schema.RowGroup, m.row_groups.items);
            const cols_slice = try sa.dupe(schema.ColumnChunk, rgs_slice[0].columns.items);
            var cm = cols_slice[1].meta_data.?;
            cm.type = .INT64;
            cm.total_uncompressed_size = @intCast(n * 8);
            cm.encoding_stats = null;
            cm.statistics = null;
            cols_slice[1].meta_data = cm;
            rgs_slice[0].columns = .empty;
            try rgs_slice[0].columns.appendSlice(sa, cols_slice);
            naive_metas[mi].row_groups = .empty;
            try naive_metas[mi].row_groups.appendSlice(sa, rgs_slice);
        }
        const naive_geo = row_auto.geometry(items, naive_metas, proj.filter, true, proj.fetch, proj.output_specs, proj.row_keys, limit);
        const naive_estimate = row_auto.runBytes(naive_geo, limit, workers, workers);

        errdefer std.debug.print("live_plain: held={d} estimate={d} naive={d} floor={d}\n", .{ p.ledger_peak, estimate, naive_estimate, mapping_floor });
        try std.testing.expect(p.ledger_peak > mapping_floor);
        try std.testing.expect(p.ledger_peak <= estimate);
        try std.testing.expect(p.ledger_peak > naive_estimate);
    }
}

test "a full sort whose run fails at any one allocation answers as the serial heap does, or fails as the heap would" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const wide = "ci/fixtures/parquet/topn_budget_80.parquet";
    std.Io.Dir.cwd().access(std.testing.io, wide, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}/out.jsonl", .{tmp.path});
    const legacy_block = [_:null]?[*:0]const u8{"ZPQ_ROWS_RUN=0"};
    const legacy: std.process.Environ = .{ .block = .{ .slice = &legacy_block } };
    const run_block = [_:null]?[*:0]const u8{"ZPQ_ROWS_RUN=1"};
    const forced: std.process.Environ = .{ .block = .{ .slice = &run_block } };
    const by_s: []const expr_ast.RowKey = &.{.{ .expr = "s", .descending = false }};
    for ([_]?usize{ null, 40 }) |limit| {
        const c: TopnCase = .{ .inputs = &.{wide}, .select = null, .keys = by_s, .limit = limit };
        const want = try topnPrint(gpa, legacy, c, 1, path);
        defer gpa.free(want);
        // Count the allocations of one whole run, then fail each in turn once. The run's own work is among them, and
        // so is its setup before the first thing it can decline from; the serial heap that replays it is not failed.
        var counted: OneShotFailingAllocator = .{ .child = gpa, .at = std.math.maxInt(usize) };
        var total: usize = 0;
        {
            const fd = try local_fs.createFile(path);
            defer local_fs.close(fd);
            const args: QueryArgs = .{ .inputs = c.inputs, .result_order = .{ .rows = c.keys, .limit = c.limit }, .parallelism = 1 };
            _ = try runPrintTo(.{ .gpa = counted.allocator(), .env = forced, .io = std.testing.io }, args, .jsonl, c.limit, fd, 0);
            total = counted.count;
        }
        try std.testing.expect(total > 50);
        var replayed: usize = 0;
        var at: usize = 0;
        while (at < total) : (at += 1) {
            var once: OneShotFailingAllocator = .{ .child = gpa, .at = at };
            const fd = try local_fs.createFile(path);
            var args: QueryArgs = .{ .inputs = c.inputs, .result_order = .{ .rows = c.keys, .limit = c.limit }, .parallelism = 1 };
            args.max_memory = 1 << 28;
            const done = runPrintTo(.{ .gpa = once.allocator(), .env = forced, .io = std.testing.io }, args, .jsonl, c.limit, fd, 0);
            local_fs.close(fd);
            if (done) |r| {
                // It answered: the heap's bytes, whether the run did or declined to the heap.
                const got = try metadata.readFileSlice(path, gpa);
                defer gpa.free(got);
                try std.testing.expectEqualStrings(want, got);
                if (r.timings.core.paths.has(.row_run_fallback)) replayed += 1;
            } else |e| try std.testing.expectEqual(error.OutOfMemory, e);
        }
        // Failures inside the run were answered by the heap, not raised.
        try std.testing.expect(replayed > 0);
        std.debug.print("one-shot failures over {d} allocations, limit {?d}: {d} replayed to the serial heap\n", .{ total, limit, replayed });
    }
}

test "a full sort the serial heap refuses answers on the run within the same budget, every byte of working memory counted" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const wide = "ci/fixtures/parquet/topn_budget_12k.parquet";
    std.Io.Dir.cwd().access(std.testing.io, wide, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}/out.jsonl", .{tmp.path});
    const legacy_block = [_:null]?[*:0]const u8{"ZPQ_ROWS_RUN=0"};
    const legacy: std.process.Environ = .{ .block = .{ .slice = &legacy_block } };
    const run_block = [_:null]?[*:0]const u8{"ZPQ_ROWS_RUN=1"};
    const forced: std.process.Environ = .{ .block = .{ .slice = &run_block } };
    const by_s: []const expr_ast.RowKey = &.{.{ .expr = "s", .descending = false }};
    const base: TopnCase = .{ .inputs = &.{wide}, .select = null, .keys = by_s, .limit = null };

    // The legacy answer with all the memory it wants: the bytes any answer, at any budget, must equal.
    var rich = base;
    rich.max_memory = 1 << 30;
    const want = try topnPrint(gpa, legacy, rich, 1, path);
    defer gpa.free(want);

    var crossed: usize = 0;
    var replayed: usize = 0;
    for ([_]usize{ 1 << 20, 2 << 20, 3 << 20, 4 << 20, 6 << 20, 8 << 20, 12 << 20, 16 << 20, 32 << 20 }) |budget| {
        var c = base;
        c.max_memory = budget;
        for ([_]usize{ 1, 3, 16 }) |j| {
            // Run one: the legacy route at this budget.
            const old = try topnMeasured(gpa, legacy, c, j, path);
            defer if (old.out) |o| gpa.free(o);
            // Run two: the candidate at the identical budget.
            const new = try topnMeasured(gpa, forced, c, j, path);
            defer if (new.out) |o| gpa.free(o);
            errdefer std.debug.print("budget {d} -j{d}: legacy {s} candidate {s}\n", .{ budget, j, if (old.err) |e| @errorName(e) else "answer", if (new.err) |e| @errorName(e) else "answer" });
            // A legacy answer never becomes a refusal, and is the same bytes.
            if (old.out) |o| {
                try std.testing.expect(new.out != null);
                try std.testing.expectEqualStrings(o, new.out.?);
                try std.testing.expectEqualStrings(want, o);
            } else try std.testing.expectEqual(error.ExceededMemoryBudget, old.err.?);
            // The sole other change of outcome: a refusal answered at the same budget, with the legacy bytes at sufficient
            // memory, every working buffer counted: the ledgers stay under their limit, and so does the allocator.
            if (new.out) |o| {
                try std.testing.expectEqualStrings(want, o);
                if (old.err != null) crossed += 1;
                try std.testing.expect(new.ledger_limit > 0 and new.ledger_peak > 0);
                try std.testing.expect(new.ledger_peak <= new.ledger_limit);
                try std.testing.expect(new.alloc_peak <= budget);
                try std.testing.expect(new.paths.has(.row_run) or new.paths.has(.row_run_fallback));
                if (new.paths.has(.row_run_fallback)) replayed += 1;
            } else try std.testing.expectEqual(error.ExceededMemoryBudget, new.err.?);
            // Answered or refused, declined or not, nothing a run took outlives it.
            try std.testing.expectEqual(@as(usize, 0), new.leaked);
        }
    }
    // The budgets above include some where the heap is refused and the run answers (the 32 MB case's analogue).
    try std.testing.expect(crossed > 0);
    std.debug.print("full-sort budgets: {d} refusals answered, {d} replays\n", .{ crossed, replayed });
}

test "the run route answers within the budget wherever reading in order does, sorted or limited, and declines to it cleanly" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const small = "ci/fixtures/parquet/topn_budget_80.parquet";
    const wide = "ci/fixtures/parquet/topn_budget_12k.parquet";
    std.Io.Dir.cwd().access(std.testing.io, wide, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}/out.jsonl", .{tmp.path});
    const serial_block = [_:null]?[*:0]const u8{"ZPQ_TOPN_GATHER=0"};
    const serial: std.process.Environ = .{ .block = .{ .slice = &serial_block } };
    const run_block = [_:null]?[*:0]const u8{"ZPQ_ROWS_RUN=1"};
    const forced: std.process.Environ = .{ .block = .{ .slice = &run_block } };
    const by_s: []const expr_ast.RowKey = &.{.{ .expr = "s", .descending = false }};
    // The run draws its keys, entries, copies and gather from the query's account before it allocates them. Where the
    // serial heap answers within a budget the run must answer the same, directly or by declining to the heap; where
    // it declines it gives everything back first (`rankAndGather` asserts the account is empty).
    var declined: usize = 0;
    for ([_]?usize{ null, 10, 40, 80 }) |limit| for ([_]usize{ 8192, 16384, 32768, 65536, 131072, 1 << 20 }) |budget| {
        const c: TopnCase = .{ .inputs = &.{small}, .max_memory = budget, .select = null, .keys = by_s, .limit = limit };
        const want = topnPrint(gpa, serial, c, 1, path) catch |err| switch (err) {
            error.ExceededMemoryBudget => continue,
            else => return err,
        };
        defer gpa.free(want);
        for ([_]usize{ 1, 3, 16 }) |j| {
            const got = try topnRun(gpa, forced, c, j, path);
            defer gpa.free(got.out);
            try std.testing.expectEqualStrings(want, got.out);
            if (got.paths.has(.row_run_fallback)) declined += 1;
        }
    };
    for ([_]?usize{ null, 100, 2000 }) |limit| for ([_]usize{ 512 << 10, 1 << 20, 2 << 20, 8 << 20 }) |budget| {
        const c: TopnCase = .{ .inputs = &.{wide}, .max_memory = budget, .select = null, .keys = by_s, .limit = limit };
        const want = topnPrint(gpa, serial, c, 1, path) catch |err| switch (err) {
            error.ExceededMemoryBudget => continue,
            else => return err,
        };
        defer gpa.free(want);
        for ([_]usize{ 1, 16 }) |j| {
            const got = try topnRun(gpa, forced, c, j, path);
            defer gpa.free(got.out);
            try std.testing.expectEqualStrings(want, got.out);
            if (got.paths.has(.row_run_fallback)) declined += 1;
        }
    };
    // Some budget lets the heap answer and refuses the run, or the check above compared nothing about declining.
    try std.testing.expect(declined > 0);
}

test "row output and writes report the row groups pruning skipped, as aggregates do" {
    const fixture = "ci/fixtures/parquet/full_match.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&path_buf, "{s}/out.parquet", .{tmp.path});
    var text_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const text = try std.fmt.bufPrint(&text_buf, "{s}/out.jsonl", .{tmp.path});
    // Eight row groups, `b` 2i..2i+1 in row group i: only row group 6 can match.
    const filter = "b >= 12 AND b <= 13";

    var agg = try @import("test_query.zig").runQuery(ctx, .{ .inputs = &.{fixture}, .filter = filter, .aggregate = "count(*) AS n" });
    defer agg.aggregate.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 7), agg.aggregate.row_groups_pruned);

    var w = try runQuery(ctx, .{ .inputs = &.{fixture}, .output = out, .filter = filter });
    defer w.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 8), w.write.row_groups_in);
    try std.testing.expectEqual(@as(usize, 7), w.write.row_groups_pruned);
    try std.testing.expectEqual(@as(usize, 1), w.write.row_groups_kept);

    // Printed rows, in file order and ordered (a top-N over every row group), with and without a LIMIT.
    const orders = [_]expr_ast.ResultOrder{ .{}, .{ .rows = &.{.{ .expr = "b", .descending = true }} } };
    for (orders) |order| for ([_]?usize{ null, 3 }) |limit| {
        const fd = try local_fs.createFile(text);
        defer local_fs.close(fd);
        const p = try runPrintTo(ctx, .{ .inputs = &.{fixture}, .filter = filter, .columns = &.{"b"}, .result_order = order }, .jsonl, limit, fd, 0);
        // In file order a LIMIT the one matching row group fills stops before the last row group, as `rows_in` does.
        const stops = order.rows.len == 0 and limit != null;
        try std.testing.expectEqual(@as(usize, if (stops) 7 else 8), p.row_groups_in);
        try std.testing.expectEqual(@as(usize, if (stops) 6 else 7), p.row_groups_pruned);
    };
    // --scan-all prunes nothing.
    {
        const fd = try local_fs.createFile(text);
        defer local_fs.close(fd);
        const p = try runPrintTo(ctx, .{ .inputs = &.{fixture}, .filter = filter, .columns = &.{"b"}, .scan_all = true }, .jsonl, null, fd, 0);
        try std.testing.expectEqual(@as(usize, 0), p.row_groups_pruned);
    }
}

test "summary row counters: every input row, the rows read, and the rows the filter kept, on every query kind" {
    const fixture = "ci/fixtures/parquet/full_match.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&path_buf, "{s}/out.parquet", .{tmp.path});
    var text_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const text = try std.fmt.bufPrint(&text_buf, "{s}/out.jsonl", .{tmp.path});
    // 8 row groups of 200 rows, `b` 2i and 2i+1 100 times each in row group i: the filter rules out row groups 0
    // and 7 on statistics, reads 1..6 (1200 rows) and keeps b = 3..12 (1000 rows). Without it every row counts.
    const Want = struct { filter: ?[]const u8, scanned: i64, matched: i64 };
    for ([_]Want{
        .{ .filter = "b >= 3 AND b <= 12", .scanned = 1200, .matched = 1000 },
        .{ .filter = null, .scanned = 1600, .matched = 1600 },
    }) |want| {
        for ([_]usize{ 1, 3 }) |j| for ([_]?[]const u8{ null, "b" }) |group_by| {
            var agg = try @import("test_query.zig").runQuery(ctx, .{
                .inputs = &.{fixture},
                .filter = want.filter,
                .aggregate = "count(*) AS n",
                .group_by = group_by,
                .parallelism = j,
            });
            defer agg.aggregate.deinit(gpa);
            const a = agg.aggregate;
            try std.testing.expectEqual(@as(i64, 1600), a.rows_in);
            try std.testing.expectEqual(want.scanned, a.rows_scanned);
            try std.testing.expectEqual(want.matched, a.rows_matched);
            // The aggregates fold exactly the matched rows.
            var n: i128 = 0;
            if (a.output.group_rows) |rows| {
                const at = for (a.output.group_cols.?, 0..) |name, ci| {
                    if (std.mem.eql(u8, name, "n")) break ci;
                } else unreachable;
                for (rows) |row| n += row[at].i;
            } else n = a.output.aggs[0].value.i;
            try std.testing.expectEqual(@as(i128, want.matched), n);
        };

        var w = try runQuery(ctx, .{ .inputs = &.{fixture}, .output = out, .filter = want.filter });
        defer w.deinit(gpa);
        try std.testing.expectEqual(@as(i64, 1600), w.write.rows_in);
        try std.testing.expectEqual(want.scanned, w.write.rows_scanned);
        try std.testing.expectEqual(want.matched, w.write.rows_matched);

        // Rows in file order and ordered (a top-N, every row kept without a LIMIT).
        const orders = [_]expr_ast.ResultOrder{ .{}, .{ .rows = &.{.{ .expr = "b", .descending = true }} } };
        for (orders) |order| for ([_]?usize{ null, 3 }) |limit| {
            const fd = try local_fs.createFile(text);
            defer local_fs.close(fd);
            const p = try runPrintTo(ctx, .{
                .inputs = &.{fixture},
                .filter = want.filter,
                .columns = &.{"b"},
                .result_order = order,
            }, .jsonl, limit, fd, 0);
            try std.testing.expectEqual(@as(usize, 1600), p.rows_in);
            if (limit == null) {
                try std.testing.expectEqual(@as(usize, @intCast(want.scanned)), p.rows_scanned);
                try std.testing.expectEqual(@as(usize, @intCast(want.matched)), p.rows_matched);
                try std.testing.expectEqual(p.rows_matched, p.rows);
            } else {
                // In file order a LIMIT stops reading once it is met; a top-N's workers may each read a row group
                // before a cut passes over the rest. Never fewer kept than printed.
                try std.testing.expectEqual(@as(usize, 3), p.rows);
                try std.testing.expect(p.rows <= p.rows_matched and p.rows_matched <= p.rows_scanned);
                if (order.rows.len == 0)
                    try std.testing.expect(p.rows_scanned < @as(usize, @intCast(want.scanned)))
                else
                    try std.testing.expect(p.rows_scanned <= @as(usize, @intCast(want.scanned)));
            }
        };
    }
}

test "a page that fails to decode is named by file, row group, column and page, on every query kind" {
    // The crafted case dict_index_oob_rle_500: an RLE_DICTIONARY index of 500 into a 12-entry dictionary, in data page
    // 1 (page 0 the dictionary) of `z`; its sibling is valid, so the failure is in the second input.
    const bad = "ci/fixtures/parquet/dict_index_oob.parquet";
    const good = "ci/fixtures/parquet/dict_index_ok.parquet";
    std.Io.Dir.cwd().access(std.testing.io, bad, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&path_buf, "{s}/out.parquet", .{tmp.path});
    var text_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const text = try std.fmt.bufPrint(&text_buf, "{s}/out.jsonl", .{tmp.path});
    const inputs = [_][]const u8{ good, bad };
    const Check = struct {
        fn site(diag: *const Diag) !void {
            try std.testing.expect(diag.detail == .decode);
            const at = diag.detail.decode;
            try std.testing.expectEqualStrings(bad, at.input);
            try std.testing.expectEqual(@as(usize, 0), at.row_group);
            try std.testing.expectEqualStrings("z", at.column.get());
            try std.testing.expectEqual(@as(?u32, 1), at.page);
        }
    };
    for ([_]usize{ 1, 3 }) |j| for ([_]?[]const u8{ null, "z" }) |group_by| {
        var diag: Diag = .{};
        try std.testing.expectError(error.UnexpectedPage, @import("test_query.zig").runQuery(ctx, .{
            .inputs = &inputs,
            // sum reads the values; count(z) alone would read only the levels, which are sound.
            .aggregate = "sum(z) AS s",
            .group_by = group_by,
            .parallelism = j,
            .diag = &diag,
        }));
        try Check.site(&diag);
    };
    {
        var diag: Diag = .{};
        try std.testing.expectError(error.UnexpectedPage, runQuery(ctx, .{
            .inputs = &inputs,
            .output = out,
            .select = "z + 1 AS y",
            .diag = &diag,
        }));
        try Check.site(&diag);
    }
    const orders = [_]expr_ast.ResultOrder{ .{}, .{ .rows = &.{.{ .expr = "z", .descending = true }} } };
    for (orders) |order| {
        const fd = try local_fs.createFile(text);
        defer local_fs.close(fd);
        var diag: Diag = .{};
        try std.testing.expectError(error.UnexpectedPage, runPrintTo(ctx, .{
            .inputs = &inputs,
            .columns = &.{"z"},
            .result_order = order,
            .diag = &diag,
        }, .jsonl, null, fd, 0));
        try Check.site(&diag);
    }
}

test "written files name zpq as their writer once zpq encodes their data, and keep their source's otherwise" {
    const fixture = "ci/fixtures/parquet/full_match.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&path_buf, "{s}/out.parquet", .{tmp.path});
    const source = "parquet-cpp-arrow version 25.0.1";
    const Case = struct { args: QueryArgs, writer: []const u8 };
    const cases = [_]Case{
        // Re-encoded: a filter, a projection by --select, and a filter whose every row group fully matches.
        .{ .args = .{ .inputs = &.{fixture}, .output = out, .filter = "b >= 3" }, .writer = schema.ZPQ_CREATED_BY },
        .{ .args = .{ .inputs = &.{fixture}, .output = out, .select = "b, s" }, .writer = schema.ZPQ_CREATED_BY },
        // A byte copy, and a recompression that keeps every value and statistic: the source's.
        .{ .args = .{ .inputs = &.{fixture}, .output = out }, .writer = schema.ZPQ_CREATED_BY },
        .{ .args = .{ .inputs = &.{fixture}, .output = out, .row_group = .{ .rows = 1 } }, .writer = source },
        .{ .args = .{ .inputs = &.{fixture}, .output = out, .codec = .ZSTD }, .writer = source },
    };
    for (cases) |c| {
        var r = try runQuery(ctx, c.args);
        defer r.deinit(gpa);
        const bytes = try metadata.readFileSlice(out, gpa);
        defer gpa.free(bytes);
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        const meta = try metadata.open(arena.allocator(), bytes);
        try std.testing.expectEqualStrings(c.writer, meta.created_by.?);
    }
}

test "a borrowed worker runtime survives repeated writes and a sink failure" {
    const fixture = "ci/fixtures/parquet/full_match.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    var runtime = std.Io.Threaded.init(std.testing.allocator, .{});
    defer runtime.deinit();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}/borrowed.parquet", .{tmp.path});
    var expected: ?[]u8 = null;
    defer if (expected) |bytes| std.testing.allocator.free(bytes);
    for (0..3) |i| {
        const ctx: Context = .{
            .gpa = std.testing.allocator,
            .env = .empty,
            .io = std.testing.io,
            .worker_io = runtime.io(),
        };
        const args: QueryArgs = .{
            .inputs = &.{fixture},
            .output = path,
            .filter = "x > 0",
            .parallelism = 3,
            .max_memory = 256 << 20,
        };
        if (i == 1 and @import("builtin").os.tag == .linux) {
            const full = try std.posix.openat(std.posix.AT.FDCWD, "/dev/full", .{ .ACCMODE = .WRONLY }, 0);
            defer local_fs.close(full);
            var bad = args;
            bad.output_fd = full;
            try std.testing.expectError(error.NoSpaceLeft, runQuery(ctx, bad));
        }
        var answer = try runQuery(ctx, args);
        answer.deinit(std.testing.allocator);
        const bytes = try local_fs.readFile(std.testing.allocator, path);
        defer std.testing.allocator.free(bytes);
        if (expected) |want| try std.testing.expectEqualSlices(u8, want, bytes) else expected = try std.testing.allocator.dupe(u8, bytes);
        try std.testing.expect(runtime.worker_threads.load(.acquire) != null);
    }
}

test "ALP metadata opens and only a decoded ALP column refuses" {
    const path = "ci/fixtures/parquet/alp_extended.zstd.parquet";
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var plain = try @import("test_query.zig").runQuery(ctx, .{
        .inputs = &.{path},
        .aggregate = "count(float_plain) AS n",
    });
    defer plain.deinit(gpa);
    try std.testing.expect(plain.aggregate.output.aggs[0].value.i > 0);
    var diag: Diag = .{};
    try std.testing.expectError(error.UnsupportedEncoding, @import("test_query.zig").runQuery(ctx, .{
        .inputs = &.{path},
        .aggregate = "sum(float_alp_1024) AS s",
        .diag = &diag,
        .scan_all = true,
    }));
    try std.testing.expect(diag.detail == .decode);
    try std.testing.expectEqual(schema.Encoding.ALP, diag.detail.decode.encoding.?);
}

test "M1 DISTINCT writes identical canonical Parquet with sixteen actual producers and both selected readers" {
    const fixture = "ci/fixtures/parquet/packed_count_indexed.parquet";
    const gpa = std.testing.allocator;
    const bytes = try metadata.readFileSlice(fixture, gpa);
    defer gpa.free(bytes);
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}/m1.parquet", .{tmp.path});
    const Case = struct { grouped: bool, filter: ?[]const u8 = null, top: bool = false };
    for ([_]Case{
        .{ .grouped = true },
        .{ .grouped = true, .top = true },
        .{ .grouped = true, .filter = "k IS NULL" },
        .{ .grouped = false, .filter = "f < -1000" },
    }) |c| {
        var expected: ?[]u8 = null;
        defer if (expected) |b| gpa.free(b);
        for ([_]bool{ false, true }) |owner| for ([_]usize{ 1, 16 }) |workers|
            for ([_]usize{ 0, 64 }) |window| {
                var arena = std.heap.ArenaAllocator.init(gpa);
                defer arena.deinit();
                const a = arena.allocator();
                const meta = try metadata.open(a, bytes);
                const args = try @import("../core/scan/test_support.zig").makeArgs(a, .{
                    .inputs = &.{.{ .name = fixture, .bytes = bytes }},
                    .metas = &.{meta},
                    .aggregate = if (c.grouped) "count(DISTINCT k) AS d,count(*) AS c" else "count(DISTINCT b) AS d",
                    .group_by = if (c.grouped) @as(?[]const u8, "b") else null,
                    .filter = c.filter,
                    .parallelism = workers,
                    .min_bytes_per_worker = 1,
                    .decode_batch_rows = window,
                    .integer_records = owner,
                    .integer_records_min_rows = 0,
                    .byte_records = false,
                    .msd_records = false,
                    .dense = false,
                    .plain_rules = false,
                    .max_memory = 512 << 20,
                    .distinct_pairs = if (owner) @as(@FieldType(scan.MultiAggArgs, "distinct_pairs"), .on) else .off,
                    .result_order = if (c.top) @as(expr_ast.ResultOrder, .{
                        .keys = &.{.{ .column = 1, .descending = true }},
                        .limit = 3,
                    }) else @as(expr_ast.ResultOrder, .{}),
                });
                const explain = try scan.explainAggregate(gpa, a, args);
                try std.testing.expectEqual(workers, explain.workers);
                var result = try scan.runMultiAggregate(gpa, a, args);
                defer result.deinit(gpa);
                // runMultiAggregate owns its replay markers. These string-key/scalar cases cannot use the old
                // fixed-key pair fold, so this result flag proves the selected pair owner actually completed.
                try std.testing.expectEqual(owner, result.distinct_pairs);
                try result.output.applyResultOrder(gpa, args.result_order);
                if (result.output.group_rows) |rows| {
                    _ = try writeGroupedParquet(
                        a,
                        path,
                        result.output.group_cols.?,
                        result.state.group_col_types.?,
                        rows,
                        .SNAPPY,
                        .{},
                        .{},
                        null,
                    );
                } else {
                    _ = try writeOneRowParquet(
                        a,
                        path,
                        result.state.agg_calls,
                        result.state.accumulators,
                        result.state.agg_sources,
                        .SNAPPY,
                        .{},
                        .{},
                        null,
                        false,
                    );
                }
                const encoded = try metadata.readFileSlice(path, gpa);
                if (expected) |want| {
                    defer gpa.free(encoded);
                    try std.testing.expectEqualSlices(u8, want, encoded);
                } else expected = encoded;
            };
    }
}

test "M1 first-H finishes materialize only the original first keys at j1 and sixteen actual producers" {
    const fixture = "ci/fixtures/parquet/packed_count_indexed.parquet";
    const a = std.testing.allocator;
    const bytes = try metadata.readFileSlice(fixture, a);
    defer a.free(bytes);
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}/first.parquet", .{tmp.path});
    var expected: ?[]u8 = null;
    defer if (expected) |b| a.free(b);
    for ([_]usize{ 1, 16 }) |workers| for ([_]usize{ 0, 64 }) |window| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const temp = arena.allocator();
        const meta = try metadata.open(temp, bytes);
        const args = try @import("../core/scan/test_support.zig").makeArgs(temp, .{
            .inputs = &.{.{ .name = fixture, .bytes = bytes }},
            .metas = &.{meta},
            .aggregate = "count(*) AS c,sum(f) AS s",
            .group_by = "k,b,f",
            .parallelism = workers,
            .min_bytes_per_worker = 1,
            .decode_batch_rows = window,
            .integer_records = false,
            .byte_records = false,
            .msd_records = false,
            .dense = false,
            .plain_rules = false,
            .spill = false,
            .sketch_topk = null,
            .ndv_policy = false,
            .max_memory = 512 << 20,
            .result_order = .{ .limit = 3, .offset = 1 },
        });
        const explanation = try scan.explainAggregate(a, temp, args);
        try std.testing.expectEqual(workers, explanation.workers);
        try std.testing.expectEqual(.plain_hash, explanation.plan.dispatch.strategy);
        try std.testing.expect(explanation.record_path == null);
        var result = try scan.runMultiAggregate(a, temp, args);
        defer result.deinit(a);
        try std.testing.expectEqual(@as(usize, 4), result.output.group_rows.?.len);
        try result.output.applyResultOrder(a, args.result_order);
        _ = try writeGroupedParquet(
            temp,
            path,
            result.output.group_cols.?,
            result.state.group_col_types.?,
            result.output.group_rows.?,
            .SNAPPY,
            .{},
            .{},
            null,
        );
        const encoded = try metadata.readFileSlice(path, a);
        if (expected) |want| {
            defer a.free(encoded);
            try std.testing.expectEqualSlices(u8, want, encoded);
        } else expected = encoded;
    };
}

// Opt-in: ZPQ_OOM_SWEEP=1 zig build test-core -Doptimize=Debug -Dtest-filter="oom sweep".
// The ordinary tiers run these declarations without the expensive allocation sweep.
const OomSweep = struct {
    const Case = enum { filtered, jsonl, csv, group1, group4, distinct, topk, decimal, parquet, strings, explain };
    const input = "ci/fixtures/parquet/column_order.parquet";
    const decimal_input = "ci/fixtures/parquet/decimal_exact.parquet";
    const env_lines = [_:null]?[*:0]const u8{ "ZPQ_IO_PROFILE=mmap", "ZPQ_DENSE=0" };
    const env: std.process.Environ = .{ .block = .{ .slice = &env_lines } };

    const Point = struct { caller: usize, worker: bool };

    fn recordPoint(points: *std.ArrayList(Point), point: Point) !void {
        for (points.items) |p| if (std.meta.eql(p, point)) return;
        try points.append(std.testing.allocator, point);
    }

    // FailingAllocator's counters are not atomic; the engine may call the supplied allocator on worker threads.
    // Refusing resize/remap also keeps arena growth from depending on the backing allocator's placement.
    const Locked = struct {
        child: std.mem.Allocator,
        lock: std.Io.Mutex = .init,
        coordinator: std.Thread.Id = undefined,
        points: ?*std.ArrayList(Point) = null,
        threads: ?*std.ArrayList(std.Thread.Id) = null,
        target: ?Point = null,
        failing: ?*std.testing.FailingAllocator = null,
        fn allocator(s: *Locked) std.mem.Allocator {
            s.coordinator = std.Thread.getCurrentId();
            return .{ .ptr = s, .vtable = &.{
                .alloc = alloc,
                .resize = std.mem.Allocator.noResize,
                .remap = std.mem.Allocator.noRemap,
                .free = free,
            } };
        }
        fn alloc(ctx: *anyopaque, n: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
            const s: *Locked = @ptrCast(@alignCast(ctx));
            s.lock.lockUncancelable(std.testing.io);
            defer s.lock.unlock(std.testing.io);
            const thread = std.Thread.getCurrentId();
            const point: Point = .{ .caller = ra, .worker = thread != s.coordinator };
            if (s.points) |points| recordPoint(points, point) catch return null;
            if (s.threads) |threads| if (point.worker) {
                const known = for (threads.items) |id| {
                    if (id == thread) break true;
                } else false;
                if (!known) threads.append(std.testing.allocator, thread) catch return null;
            };
            if (s.target) |target| if (std.meta.eql(target, point)) {
                // Fail from this observed site onward, including allocations on peer workers during unwind.
                s.failing.?.fail_index = s.failing.?.alloc_index;
                s.target = null;
            };
            return s.child.rawAlloc(n, alignment, ra);
        }
        fn free(ctx: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
            const s: *Locked = @ptrCast(@alignCast(ctx));
            s.lock.lockUncancelable(std.testing.io);
            defer s.lock.unlock(std.testing.io);
            s.child.rawFree(bytes, alignment, ra);
        }
    };

    fn execute(a: std.mem.Allocator, case: Case, output: *std.Io.Writer, path: []const u8) !void {
        const ctx: Context = .{ .gpa = a, .env = env, .io = std.testing.io };
        var args_arena = std.heap.ArenaAllocator.init(a);
        defer args_arena.deinit();
        const aa = args_arena.allocator();
        const tq = @import("test_query.zig");
        var args: QueryArgs = .{ .inputs = &.{input}, .parallelism = 1, .cache = true };
        switch (case) {
            .filtered => args = try tq.queryArgs(aa, .{ .inputs = &.{input}, .parallelism = 1, .cache = true, .aggregate = "count(*) AS n", .filter = "i > 2" }),
            .jsonl, .csv => {
                args.select = "s, i";
                args.filter = "i > 2";
                _ = try runPrintSink(ctx, args, if (case == .jsonl) .jsonl else .csv, null, 1, 0, output);
                return;
            },
            .group1 => args = try tq.queryArgs(aa, .{ .inputs = &.{input}, .parallelism = 1, .cache = true, .group_by = "s", .aggregate = "count(*) AS n, sum(i) AS total" }),
            .group4 => {
                const wide = "ci/fixtures/parquet/census_widefilter.parquet";
                args = try tq.queryArgs(aa, .{ .inputs = &.{ wide, wide, wide, wide }, .parallelism = 4, .cache = true, .group_by = "k", .aggregate = "sum(strlen(p)) AS total" });
            },
            .distinct => args = try tq.queryArgs(aa, .{ .inputs = &.{input}, .parallelism = 1, .cache = true, .aggregate = "count(DISTINCT s) AS n" }),
            .topk => args = try tq.queryArgs(aa, .{
                .inputs = &.{input},
                .parallelism = 1,
                .cache = true,
                .group_by = "s",
                .aggregate = "sum(i) AS total",
                .result_order = .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 3 },
            }),
            .decimal => args = try tq.queryArgs(aa, .{ .inputs = &.{decimal_input}, .parallelism = 1, .cache = true, .aggregate = "sum(d9) AS total, avg(d9) AS mean" }),
            .parquet => {
                args.output = path;
                args.filter = "i > 2";
                args.fsync = false;
            },
            .strings => args = try tq.queryArgs(aa, .{ .inputs = &.{"ci/fixtures/parquet/full_match.parquet"}, .parallelism = 1, .cache = true, .group_by = "s", .aggregate = "count(*) AS n" }),
            .explain => {
                args = try tq.queryArgs(aa, .{ .inputs = &.{input}, .parallelism = 1, .cache = true, .group_by = "s", .aggregate = "count(*) AS n" });
                const explanation = try explainAggregate(ctx, aa, args);
                try writeAggregateExplanationJson(output, explanation);
                return;
            },
        }
        if (case != .parquet) args.text_output = .{ .format = .json, .sink = output };
        var result = try runQuery(ctx, args);
        defer result.deinit(a);
        if (case == .parquet) {
            const bytes = try local_fs.readFile(std.testing.allocator, path);
            defer std.testing.allocator.free(bytes);
            try output.writeAll(bytes);
        }
    }

    fn checkBaseline(case: Case, bytes: []const u8) !void {
        const expected: ?[]const u8 = switch (case) {
            .filtered => "[{\"n\":4}]\n",
            .jsonl => "{\"s\":\"c\",\"i\":3}\n{\"s\":\"x\",\"i\":101}\n{\"s\":\"Y\",\"i\":102}\n{\"s\":\"z\",\"i\":103}\n",
            .csv => "s,i\nc,3\nx,101\nY,102\nz,103\n",
            .distinct => "[{\"n\":6}]\n",
            .topk => "[{\"s\":\"z\",\"total\":103},{\"s\":\"Y\",\"total\":102},{\"s\":\"x\",\"total\":101}]\n",
            .decimal => "[{\"total\":-151.50,\"mean\":-0.505000}]\n",
            else => null,
        };
        if (expected) |want| return std.testing.expectEqualStrings(want, bytes);
        switch (case) {
            .group1, .group4, .strings => {
                const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, bytes, .{});
                defer parsed.deinit();
                const rows: usize = switch (case) {
                    .group1 => 6,
                    .group4 => 12000,
                    .strings => 1600,
                    else => unreachable,
                };
                try std.testing.expectEqual(rows, parsed.value.array.items.len);
            },
            .parquet => {
                try std.testing.expect(bytes.len >= 8);
                try std.testing.expectEqualStrings("PAR1", bytes[0..4]);
                try std.testing.expectEqualStrings("PAR1", bytes[bytes.len - 4 ..]);
            },
            .explain => {
                const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, bytes, .{});
                defer parsed.deinit();
                try std.testing.expectEqualStrings("mmap", parsed.value.object.get("io").?.string);
            },
            else => unreachable,
        }
    }

    fn sweep(case: Case) !void {
        if (std.c.getenv("ZPQ_OOM_SWEEP") == null) return;
        var tmp = @import("../test_scratch.zig").tmpDir(.{});
        defer tmp.cleanup();
        var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
        const path = try std.fmt.bufPrint(&path_buf, "{s}/answer.parquet", .{tmp.path});
        if (case == .group4) {
            const wide = "ci/fixtures/parquet/census_widefilter.parquet";
            var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
            defer arena.deinit();
            const explanation = try @import("test_query.zig").explainAggregate(.{ .gpa = std.testing.allocator, .env = env, .io = std.testing.io }, arena.allocator(), .{
                .inputs = &.{ wide, wide, wide, wide },
                .parallelism = 4,
                .cache = true,
                .group_by = "k",
                .aggregate = "sum(strlen(p)) AS total",
            });
            try std.testing.expectEqual(@as(usize, 4), explanation.aggregate.workers);
        }
        var baseline: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer baseline.deinit();
        var measuring = std.testing.FailingAllocator.init(std.testing.allocator, .{});
        var locked: Locked = .{ .child = measuring.allocator() };
        var points: std.ArrayList(Point) = .empty;
        defer points.deinit(std.testing.allocator);
        var threads: std.ArrayList(std.Thread.Id) = .empty;
        defer threads.deinit(std.testing.allocator);
        if (case == .group4) {
            locked.points = &points;
            locked.threads = &threads;
        }
        try execute(locked.allocator(), case, &baseline.writer, path);
        local_fs.removeFile(path);
        try checkBaseline(case, baseline.written());
        try std.testing.expectEqual(measuring.allocated_bytes, measuring.freed_bytes);
        if (case == .group4) try std.testing.expect(threads.items.len >= 4);
        const total = measuring.alloc_index;
        std.debug.print("oom sweep {s}: {d} allocations\n", .{ @tagName(case), total });
        var unreached: usize = 0;
        for (0..total) |i| {
            var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = i });
            var guarded: Locked = .{ .child = failing.allocator() };
            var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
            defer out.deinit();
            std.debug.print("oom sweep {s}: fail {d}/{d}\n", .{ @tagName(case), i, total });
            const result = execute(guarded.allocator(), case, &out.writer, path);
            try checkAttempt(case, baseline.written(), out.written(), path, &failing, result);
            if (!failing.has_induced_failure) {
                // A different work distribution may need fewer arena blocks. This ordinal did not exist in this
                // execution: it must have succeeded identically, and cannot have allocated past the target.
                try std.testing.expect(failing.alloc_index <= i);
                unreached += 1;
            }
        }
        std.debug.print("oom sweep {s}: {d} ordinal attempts, {d} absent in their execution\n", .{
            @tagName(case), total, unreached,
        });
        if (case != .group4) {
            if (unreached != 0) return error.NondeterministicMemoryUsage;
            return;
        }
        // Keep the ordinal attempts above, but also fail every observed allocation site on coordinator and worker
        // paths. A site is independent of which worker wins a work item or how many arena blocks it needs.
        var worker_points: usize = 0;
        for (points.items, 0..) |point, i| {
            var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{});
            var guarded: Locked = .{ .child = failing.allocator(), .target = point, .failing = &failing };
            var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
            defer out.deinit();
            std.debug.print("oom sweep group4: site {d}/{d}, worker={any}\n", .{ i, points.items.len, point.worker });
            const result = execute(guarded.allocator(), case, &out.writer, path);
            try checkAttempt(case, baseline.written(), out.written(), path, &failing, result);
            // Unlike a global ordinal, each measured site must actually have been failed: no vacuous coverage.
            try std.testing.expect(failing.has_induced_failure);
            if (point.worker) worker_points += 1;
        }
        try std.testing.expect(worker_points > 0);
        std.debug.print("oom sweep group4: {d}/{d} sites injected ({d} worker), {d} allocating worker threads\n", .{
            points.items.len, points.items.len, worker_points, threads.items.len,
        });
    }

    fn checkAttempt(
        case: Case,
        baseline: []const u8,
        out: []const u8,
        path: []const u8,
        failing: *const std.testing.FailingAllocator,
        result: anyerror!void,
    ) !void {
        defer local_fs.removeFile(path);
        if (result) |_| {
            try std.testing.expectEqualStrings(baseline, out);
            if (failing.has_induced_failure) return error.SwallowedOutOfMemoryError;
        } else |_| {
            if (!failing.has_induced_failure) return error.UnexpectedFailure;
            if (case == .parquet) {
                if (std.Io.Dir.cwd().access(std.testing.io, path, .{})) |_| {
                    return error.PartialParquetOutput;
                } else |err| switch (err) {
                    error.FileNotFound => {},
                    else => return err,
                }
            } else if (!std.mem.startsWith(u8, baseline, out)) {
                return error.IncorrectPartialOutput;
            }
        }
        if (failing.allocated_bytes != failing.freed_bytes) {
            std.debug.print("oom sweep {s}: allocated {d}, freed {d}\n", .{
                @tagName(case), failing.allocated_bytes, failing.freed_bytes,
            });
            return error.MemoryLeakDetected;
        }
    }
};

test "oom sweep filtered read" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    try OomSweep.sweep(.filtered);
}
test "oom sweep projection NDJSON" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    try OomSweep.sweep(.jsonl);
}
test "oom sweep projection CSV" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    try OomSweep.sweep(.csv);
}
test "oom sweep group one worker" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    try OomSweep.sweep(.group1);
}
test "oom sweep group four workers" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    try OomSweep.sweep(.group4);
}
test "oom sweep count distinct" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    try OomSweep.sweep(.distinct);
}
test "oom sweep top k" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    try OomSweep.sweep(.topk);
}
test "oom sweep decimal sum and average" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    try OomSweep.sweep(.decimal);
}
test "oom sweep parquet write" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    try OomSweep.sweep(.parquet);
}
test "oom sweep string groups" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    try OomSweep.sweep(.strings);
}
test "oom sweep explain" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    try OomSweep.sweep(.explain);
}

test "DISTINCT second passes survive cold auto pread and uring readers on a large file" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    if (@import("builtin").os.tag != .linux) return;
    const gpa = std.testing.allocator;
    var held = std.heap.ArenaAllocator.init(gpa);
    defer held.deinit();
    const a = held.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrintSentinel(&path_buf, "{s}/distinct-readers.parquet", .{tmp.path}, 0);
    const fd = try local_fs.createFile(path);
    defer local_fs.close(fd);
    const FileSink = struct {
        fd: local_fs.fd_t,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const sink: *@This() = @ptrCast(@alignCast(ctx));
            try local_fs.writeAll(sink.fd, bytes);
        }
    };
    var sink: FileSink = .{ .fd = fd };
    var file = try consumer.AggregateFile.init(a, .{ .ctx = &sink, .write_fn = FileSink.write });
    defer file.deinit();
    const n = 65536;
    const k = try a.alloc(i64, n);
    const v = try a.alloc(i64, n);
    const x = try a.alloc(i64, n);
    const defs = try a.alloc(u32, n);
    const cols = [_]@import("../core/expr/agg.zig").OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = k, .def_levels = defs, .max_def = 1 } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = v } } },
        .{ .name = "x", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = x } } },
    };
    for (0..64) |rg| {
        for (k, v, x, defs, 0..) |*key, *value, *other, *def, i| {
            const row = rg * n + i;
            const hash = @import("../core/expr/aggregate/census.zig").splitMix64(row);
            key.* = if (rg == 63) @intCast(i % 12) else @intCast(1000 + hash % 50000);
            value.* = @intCast(i % (if (rg == 63) @as(usize, 1000) else 17));
            other.* = @bitCast(hash);
            def.* = @intFromBool(row % 997 != 0);
        }
        try file.append(&cols, n, .UNCOMPRESSED, .{}, .{ .workers = 1 });
    }
    _ = try file.finish(&cols);
    try std.testing.expect(try local_fs.fileSize(fd) > 32 << 20);
    try std.testing.expectEqual(std.posix.E.SUCCESS, std.posix.errno(std.os.linux.fsync(fd)));
    const shapes = [_][]const u8{
        "count(DISTINCT v) AS d",
        "count(DISTINCT v) AS d,sum(x) AS s,avg(x) AS a,min(x) AS lo,max(x) AS hi,count(x) AS n",
        "count(*) AS c,sum(x) AS s,avg(x) AS a,count(DISTINCT v) AS d",
    };
    for (shapes) |aggregate| {
        const args = try @import("test_query.zig").queryArgs(a, .{
            .inputs = &.{path},
            .group_by = "k",
            .aggregate = aggregate,
            .parallelism = 4,
            .max_memory = 1 << 30,
            .result_order = .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 10 },
        });
        const old_lines = [_:null]?[*:0]const u8{ "ZPQ_IO_PROFILE=mmap", "ZPQ_INTEGER_RECORDS=0", "ZPQ_DISTINCT_PAIRS=0", "ZPQ_SKETCH_TOPK=0" };
        var want = try runQuery(.{ .gpa = gpa, .env = .{ .block = .{ .slice = &old_lines } }, .io = std.testing.io }, args);
        defer want.deinit(gpa);
        for ([_][*:0]const u8{ "ZPQ_IO_PROFILE=auto", "ZPQ_IO_PROFILE=pread", "ZPQ_IO_PROFILE=uring" }) |mode| {
            var trial = std.heap.ArenaAllocator.init(gpa);
            defer trial.deinit();
            const lines = [_:null]?[*:0]const u8{ mode, "ZPQ_SKETCH_TOPK=0" };
            const ctx: Context = .{ .gpa = gpa, .env = .{ .block = .{ .slice = &lines } }, .io = std.testing.io };
            // Only this test-owned, synced file is evicted; the benchmark inputs are untouched.
            try std.testing.expectEqual(std.posix.E.SUCCESS, std.posix.errno(std.os.linux.fadvise(fd, 0, 0, std.os.linux.POSIX_FADV.DONTNEED)));
            const explained = try explainAggregate(ctx, trial.allocator(), args);
            try std.testing.expect(explained.io_mode != .mmap);
            try std.testing.expectEqual(.pair_distinct, explained.aggregate.record_path.?.layout);
            var got = try runQuery(ctx, args);
            defer got.deinit(gpa);
            try std.testing.expectEqualDeep(want.aggregate.output.group_rows, got.aggregate.output.group_rows);
            try std.testing.expectEqualDeep(want.aggregate.output.aggs, got.aggregate.output.aggs);
        }
    }
}

test "cold mapped passes read ahead of their workers and answer as the faulting mapping, at every -j" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    if (@import("builtin").os.tag != .linux) return;
    const read_ahead = @import("../core/scan/read_ahead.zig");
    const gpa = std.testing.allocator;
    var held = std.heap.ArenaAllocator.init(gpa);
    defer held.deinit();
    const a = held.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrintSentinel(&path_buf, "{s}/read-ahead.parquet", .{tmp.path}, 0);
    const fd = try local_fs.createFile(path);
    defer local_fs.close(fd);
    const FileSink = struct {
        fd: local_fs.fd_t,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const sink: *@This() = @ptrCast(@alignCast(ctx));
            try local_fs.writeAll(sink.fd, bytes);
        }
    };
    var sink: FileSink = .{ .fd = fd };
    var file = try consumer.AggregateFile.init(a, .{ .ctx = &sink, .write_fn = FileSink.write });
    defer file.deinit();
    const n = 16384;
    const k = try a.alloc(i64, n);
    const v = try a.alloc(i64, n);
    const x = try a.alloc(i64, n);
    const cols = [_]@import("../core/expr/agg.zig").OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = k } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = v } } },
        .{ .name = "x", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = x } } },
    };
    for (0..48) |rg| {
        for (k, v, x, 0..) |*key, *value, *other, i| {
            const hash = @import("../core/expr/aggregate/census.zig").splitMix64(rg * n + i);
            key.* = @intCast(hash % 3000);
            value.* = @intCast(i % 97);
            other.* = @as(i64, @intCast(hash % 1000)) - 300;
        }
        try file.append(&cols, n, .UNCOMPRESSED, .{}, .{ .workers = 1 });
    }
    _ = try file.finish(&cols);
    try std.testing.expectEqual(std.posix.E.SUCCESS, std.posix.errno(std.os.linux.fsync(fd)));
    const Shape = struct { aggregate: []const u8, filter: ?[]const u8 };
    const shapes = [_]Shape{
        // The count-ranked DISTINCT: its first pass re-views the input as the mapping.
        .{ .aggregate = "count(*) AS c,sum(x) AS s,avg(x) AS a,count(DISTINCT v) AS d", .filter = null },
        // A filtered count cut, steered to the mapping for its passes.
        .{ .aggregate = "count(*) AS c,sum(x) AS s", .filter = "x > 0" },
    };
    for (shapes) |shape| for ([_]usize{ 1, 4, 16 }) |jobs| {
        const args = try @import("test_query.zig").queryArgs(a, .{
            .inputs = &.{path},
            .group_by = "k",
            .aggregate = shape.aggregate,
            .filter = shape.filter,
            .parallelism = jobs,
            .max_memory = 1 << 30,
            .result_order = .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 10 },
        });
        // Only this test-owned, synced file is evicted; the benchmark inputs are untouched.
        try std.testing.expectEqual(std.posix.E.SUCCESS, std.posix.errno(std.os.linux.fadvise(fd, 0, 0, std.os.linux.POSIX_FADV.DONTNEED)));
        const off = [_:null]?[*:0]const u8{"ZPQ_IO_ADVISE=off"};
        var want = try runQuery(.{ .gpa = gpa, .env = .{ .block = .{ .slice = &off } }, .io = std.testing.io }, args);
        defer want.deinit(gpa);
        for ([_][*:0]const u8{ "ZPQ_IO_ADVISE=auto", "ZPQ_IO_ADVISE=always" }) |mode| {
            try std.testing.expectEqual(std.posix.E.SUCCESS, std.posix.errno(std.os.linux.fadvise(fd, 0, 0, std.os.linux.POSIX_FADV.DONTNEED)));
            read_ahead.test_peak_ahead.store(0, .monotonic);
            read_ahead.test_seen.store(0, .monotonic);
            const lines = [_:null]?[*:0]const u8{mode};
            var got = try runQuery(.{ .gpa = gpa, .env = .{ .block = .{ .slice = &lines } }, .io = std.testing.io }, args);
            defer got.deinit(gpa);
            // Cold, the mapped passes looked at the chunks their workers were about to decode, ahead of them: advised
            // them, or found them resident where the kernel's own read-around around the workers' faults had already
            // brought them (a device whose read_ahead_kb spans the next row groups, as a 2 MiB one does these). Auto
            // advises only what is missing, so how much it advises is the device's to decide; always advises it all.
            try std.testing.expect(read_ahead.test_seen.load(.monotonic) > 0);
            if (std.mem.eql(u8, std.mem.span(mode), "ZPQ_IO_ADVISE=always"))
                try std.testing.expect(read_ahead.test_peak_ahead.load(.monotonic) > 0);
            try std.testing.expectEqualDeep(want.aggregate.output.group_rows, got.aggregate.output.group_rows);
            try std.testing.expectEqualDeep(want.aggregate.output.aggs, got.aggregate.output.aggs);
        }
    };
}

test "a CSV cell prints DuckDB's infinite DATE and TIMESTAMP as infinity, and an INT96 as its instant" {
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    const date: Temporal = .{ .kind = .date };
    try date.write(&out.writer, std.math.maxInt(i32));
    try out.writer.writeByte(',');
    try date.write(&out.writer, -std.math.maxInt(i32));
    try out.writer.writeByte(',');
    try date.write(&out.writer, std.math.maxInt(i32) - 1);
    for ([_]@FieldType(Temporal, "unit"){ .ms, .us, .ns }) |unit| {
        const ts: Temporal = .{ .kind = .timestamp, .unit = unit, .utc = unit == .us };
        try out.writer.writeByte(',');
        try ts.write(&out.writer, std.math.maxInt(i64));
        try out.writer.writeByte(',');
        try ts.write(&out.writer, -std.math.maxInt(i64));
    }
    try out.writer.writeByte(',');
    try (Temporal{ .kind = .timestamp, .unit = .ns, .int96 = true }).write(&out.writer, std.math.maxInt(i64));
    try std.testing.expectEqualStrings("infinity,-infinity,5881580-07-10,infinity,-infinity,infinity,-infinity," ++
        "infinity,-infinity,2262-04-11 23:47:16.854775807", out.written());
}

test "direct_hash_fold: >=500k auto, sums past i64, and tight budget under gated pread and uring" {
    if (comptime @import("../test_skip.zig").lacks(.linux))
        return @import("../test_skip.zig").skipNeeding(.linux, "gated local pread/io_uring reader");
    const gpa = std.testing.allocator;
    var held = std.heap.ArenaAllocator.init(gpa);
    defer held.deinit();
    const a = held.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const FileSink = struct {
        fd: local_fs.fd_t,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const sink: *@This() = @ptrCast(@alignCast(ctx));
            try local_fs.writeAll(sink.fd, bytes);
        }
    };

    const rg_rows = 70_000;
    const n_rgs = 8; // 560,000 rows, more than the pinned cache below holds as groups
    const k = try a.alloc(i64, rg_rows);
    const v = try a.alloc(i64, rg_rows);
    const v_ovf = try a.alloc(i64, rg_rows);
    const defs = try a.alloc(u32, rg_rows);
    @memset(defs, 1);

    // 1. OPTIONAL zero-null 560k file (exercises auto direct_hash_fold + gated reader in ReleaseSafe).
    var opt_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const opt_path = try std.fmt.bufPrintSentinel(&opt_buf, "{s}/opt_560k.parquet", .{tmp.path}, 0);
    const opt_fd = try local_fs.createFile(opt_path);
    defer local_fs.close(opt_fd);
    {
        var sink: FileSink = .{ .fd = opt_fd };
        var file = try consumer.AggregateFile.init(a, .{ .ctx = &sink, .write_fn = FileSink.write });
        defer file.deinit();
        const cols = [_]@import("../core/expr/agg.zig").OutputCol{
            .{ .name = "k", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = k, .def_levels = defs, .max_def = 1 } } },
            .{ .name = "v", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = v, .def_levels = defs, .max_def = 1 } } },
        };
        for (0..n_rgs) |rg| {
            for (k, v, 0..) |*key, *val, i| {
                const h = @import("../core/expr/aggregate/census.zig").splitMix64(rg * rg_rows + i + 1);
                key.* = @intCast(h % 180_000);
                val.* = @as(i64, @intCast((h >> 16) % 1000)) - 500;
            }
            try file.append(&cols, rg_rows, .SNAPPY, .{}, .{ .workers = 1 });
        }
        _ = try file.finish(&cols);
        try std.testing.expectEqual(std.posix.E.SUCCESS, std.posix.errno(std.os.linux.fsync(opt_fd)));
    }

    // 2. Overflow 560k file: INT64 sums exceed i64, so the direct fold carries them in i128 lanes.
    var ovf_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const ovf_path = try std.fmt.bufPrintSentinel(&ovf_buf, "{s}/ovf_560k.parquet", .{tmp.path}, 0);
    const ovf_fd = try local_fs.createFile(ovf_path);
    defer local_fs.close(ovf_fd);
    {
        var sink: FileSink = .{ .fd = ovf_fd };
        var file = try consumer.AggregateFile.init(a, .{ .ctx = &sink, .write_fn = FileSink.write });
        defer file.deinit();
        @memset(v_ovf, @as(i64, 1) << 62);
        const cols = [_]@import("../core/expr/agg.zig").OutputCol{
            .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = k } } },
            .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = v_ovf } } },
        };
        for (0..n_rgs) |rg| {
            for (k, 0..) |*key, i| {
                const h = @import("../core/expr/aggregate/census.zig").splitMix64(rg * rg_rows + i + 1);
                key.* = @intCast(h % 180_000);
            }
            try file.append(&cols, rg_rows, .SNAPPY, .{}, .{ .workers = 1 });
        }
        _ = try file.finish(&cols);
        try std.testing.expectEqual(std.posix.E.SUCCESS, std.posix.errno(std.os.linux.fsync(ovf_fd)));
    }

    const order: expr_ast.ResultOrder = .{
        .keys = &.{ .{ .column = 1, .descending = true }, .{ .column = 0, .descending = false } },
        .limit = 10,
    };
    const opt_args = try @import("test_query.zig").queryArgs(a, .{
        .inputs = &.{opt_path},
        .group_by = "k",
        .aggregate = "sum(v) AS s",
        .parallelism = 4,
        .max_memory = 1 << 30,
        .result_order = order,
    });
    const ovf_args = try @import("test_query.zig").queryArgs(a, .{
        .inputs = &.{ovf_path},
        .group_by = "k",
        .aggregate = "sum(v) AS s",
        .parallelism = 4,
        .max_memory = 1 << 30,
        .result_order = order,
    });

    // Auto routes by cache residency. Pin a cache smaller than the incumbent's merge state (about 10 MB here), so auto
    // takes the direct fold on every host.
    hw.test_cpu = .{ .l2 = .{ .bytes = 256 << 10, .max_sharing = 1 }, .l3 = .{ .bytes = 1 << 20 } };
    defer hw.test_cpu = null;

    // Stock mmap baselines (direct_hash_fold disabled).
    const base_env = [_:null]?[*:0]const u8{ "ZPQ_IO_PROFILE=mmap", "ZPQ_DIRECT_HASH_FOLD=0" };
    var want_opt = try runQuery(.{ .gpa = gpa, .env = .{ .block = .{ .slice = &base_env } }, .io = std.testing.io }, opt_args);
    defer want_opt.deinit(gpa);
    var want_ovf = try runQuery(.{ .gpa = gpa, .env = .{ .block = .{ .slice = &base_env } }, .io = std.testing.io }, ovf_args);
    defer want_ovf.deinit(gpa);

    for ([_][*:0]const u8{ "ZPQ_IO_PROFILE=pread", "ZPQ_IO_PROFILE=uring" }) |io_mode| {
        // A. Default auto on >=500k OPTIONAL zero-null under gated reader: must take direct_hash_fold and match baseline.
        try std.testing.expectEqual(std.posix.E.SUCCESS, std.posix.errno(std.os.linux.fadvise(opt_fd, 0, 0, std.os.linux.POSIX_FADV.DONTNEED)));
        const auto_env = [_:null]?[*:0]const u8{io_mode};
        var got_auto = try runQuery(.{ .gpa = gpa, .env = .{ .block = .{ .slice = &auto_env } }, .io = std.testing.io }, opt_args);
        defer got_auto.deinit(gpa);
        try std.testing.expect(got_auto.aggregate.timings.core.paths.has(.direct_hash_fold));
        try std.testing.expectEqualDeep(want_opt.aggregate.output.group_rows, got_auto.aggregate.output.group_rows);

        // B. Sums past i64 on auto and force: answered on the direct fold, exactly as the stock path.
        const fallback_envs = [_][2:null]?[*:0]const u8{
            .{ io_mode, "ZPQ_DIRECT_HASH_FOLD=auto" },
            .{ io_mode, "ZPQ_DIRECT_HASH_FOLD=1" },
        };
        for (&fallback_envs) |*env_lines| {
            try std.testing.expectEqual(std.posix.E.SUCCESS, std.posix.errno(std.os.linux.fadvise(ovf_fd, 0, 0, std.os.linux.POSIX_FADV.DONTNEED)));
            var got_ovf = try runQuery(.{ .gpa = gpa, .env = .{ .block = .{ .slice = env_lines } }, .io = std.testing.io }, ovf_args);
            defer got_ovf.deinit(gpa);
            try std.testing.expect(got_ovf.aggregate.timings.core.paths.has(.direct_hash_fold));
            try std.testing.expectEqualDeep(want_ovf.aggregate.output.group_rows, got_ovf.aggregate.output.group_rows);
        }

        // C. Tight-budget refusal/fallback under gated reader: never panics or corrupts pages, releases all buffers.
        for ([_]usize{ 8 << 20, 2 << 20 }) |budget| {
            var tight = opt_args;
            tight.max_memory = budget;
            for (&fallback_envs) |*env_lines| {
                const res = runQuery(.{ .gpa = gpa, .env = .{ .block = .{ .slice = env_lines } }, .io = std.testing.io }, tight) catch |e| {
                    try std.testing.expectEqual(error.ExceededMemoryBudget, e);
                    continue;
                };
                var owned = res;
                defer owned.deinit(gpa);
                try std.testing.expectEqualDeep(want_opt.aggregate.output.group_rows, owned.aggregate.output.group_rows);
            }
        }
    }

    // D. Partial read / corrupt-page fallback parity: corrupting RG 1's data page produces identical error under
    //    gated pread/uring auto & force as stock mmap, with zero leaked buffers.
    var bad_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const bad_path = try std.fmt.bufPrintSentinel(&bad_buf, "{s}/corrupt_560k.parquet", .{tmp.path}, 0);
    const opt_bytes = try metadata.readFileSlice(opt_path, a);
    const meta = try metadata.open(a, opt_bytes);
    const rg1_v = meta.row_groups.items[1].columns.items[1].meta_data.?;
    const off: usize = @intCast(rg1_v.data_page_offset);
    const bad_bytes = try a.dupe(u8, opt_bytes);
    // Flip bytes inside RG 1 column `v` page payload (keeping footer valid so scan starts and hits a mid-scan fault).
    for (bad_bytes[off + 4 .. @min(bad_bytes.len - 8, off + 64)]) |*b| b.* ^= 0xff;
    {
        const bad_fd = try local_fs.createFile(bad_path);
        defer local_fs.close(bad_fd);
        try local_fs.writeAll(bad_fd, bad_bytes);
    }
    var bad_args = opt_args;
    bad_args.inputs = &.{bad_path};
    const want_err = if (runQuery(.{ .gpa = gpa, .env = .{ .block = .{ .slice = &base_env } }, .io = std.testing.io }, bad_args)) |_|
        return error.TestExpectedError
    else |e|
        e;
    for ([_][*:0]const u8{ "ZPQ_IO_PROFILE=pread", "ZPQ_IO_PROFILE=uring" }) |io_mode| {
        const bad_envs = [_][2:null]?[*:0]const u8{
            .{ io_mode, "ZPQ_DIRECT_HASH_FOLD=auto" },
            .{ io_mode, "ZPQ_DIRECT_HASH_FOLD=1" },
        };
        for (&bad_envs) |*env_lines| {
            try std.testing.expectError(want_err, runQuery(.{ .gpa = gpa, .env = .{ .block = .{ .slice = env_lines } }, .io = std.testing.io }, bad_args));
        }
    }
}
test "rank pilot row group and in-place heap reuse match forced serial on sorted, reverse, and corrupt-pilot inputs" {
    const gpa = std.testing.allocator;
    var held = std.heap.ArenaAllocator.init(gpa);
    defer held.deinit();
    const a = held.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const FileSink = struct {
        fd: local_fs.fd_t,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const sink: *@This() = @ptrCast(@alignCast(ctx));
            try local_fs.writeAll(sink.fd, bytes);
        }
    };
    const writeMultiRg = struct {
        fn run(alloc: std.mem.Allocator, path: []const u8, reverse: bool) !void {
            const fd = try local_fs.createFile(path);
            defer local_fs.close(fd);
            var sink: FileSink = .{ .fd = fd };
            var file = try consumer.AggregateFile.init(alloc, .{ .ctx = &sink, .write_fn = FileSink.write });
            defer file.deinit();
            const n_rgs: usize = 12;
            const rg_rows: usize = 256;
            const total: usize = n_rgs * rg_rows;
            const k = try alloc.alloc(i64, rg_rows);
            const v = try alloc.alloc(i64, rg_rows);
            const cols = [_]@import("../core/expr/agg.zig").OutputCol{
                .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = k } } },
                .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = v } } },
            };
            for (0..n_rgs) |rg| {
                for (0..rg_rows) |i| {
                    const ord = rg * rg_rows + i;
                    const kv: i64 = @intCast(if (reverse) (total - 1 - ord) else ord);
                    k[i] = kv;
                    v[i] = kv * 3 + 7;
                }
                try file.append(&cols, rg_rows, .SNAPPY, .{}, .{ .workers = 1 });
            }
            _ = try file.finish(&cols);
        }
    }.run;

    const sorted_path = try std.fmt.allocPrint(a, "{s}/pilot_sorted.parquet", .{tmp.path});
    const reverse_path = try std.fmt.allocPrint(a, "{s}/pilot_reverse.parquet", .{tmp.path});
    const corrupt_path = try std.fmt.allocPrint(a, "{s}/pilot_corrupt.parquet", .{tmp.path});
    const out_got = try std.fmt.allocPrint(a, "{s}/got.jsonl", .{tmp.path});
    const out_serial = try std.fmt.allocPrint(a, "{s}/serial.jsonl", .{tmp.path});
    try writeMultiRg(a, sorted_path, false);
    try writeMultiRg(a, reverse_path, true);

    const serial_env_lines = [_:null]?[*:0]const u8{ "ZPQ_TOPN_GATHER=0", "ZPQ_ROWS_RUN=0" };
    const serial_env: std.process.Environ = .{ .block = .{ .slice = &serial_env_lines } };
    const asc_keys = [_]expr_ast.RowKey{.{ .expr = "k", .descending = false }};
    const desc_keys = [_]expr_ast.RowKey{.{ .expr = "k", .descending = true }};

    const Case = struct { path: []const u8, keys: []const expr_ast.RowKey, limit: usize };
    const cases = [_]Case{
        .{ .path = sorted_path, .keys = &asc_keys, .limit = 50 },
        .{ .path = sorted_path, .keys = &asc_keys, .limit = 400 },
        .{ .path = sorted_path, .keys = &desc_keys, .limit = 50 },
        .{ .path = reverse_path, .keys = &asc_keys, .limit = 50 },
        .{ .path = reverse_path, .keys = &asc_keys, .limit = 400 },
    };
    for (cases) |tc| {
        const inputs = [_][]const u8{tc.path};
        const topn: TopnCase = .{
            .inputs = &inputs,
            .select = "k, v",
            .keys = tc.keys,
            .limit = tc.limit,
        };
        for ([_]usize{ 1, 16 }) |jobs| {
            const serial = try topnMeasured(gpa, serial_env, topn, jobs, out_serial);
            defer if (serial.out) |buf| gpa.free(buf);
            const got = try topnMeasured(gpa, .empty, topn, jobs, out_got);
            defer if (got.out) |buf| gpa.free(buf);
            try std.testing.expect(serial.err == null);
            try std.testing.expect(got.err == null);
            try std.testing.expectEqual(@as(usize, 0), got.leaked);
            try std.testing.expect(serial.paths.has(.row_heap));
            try std.testing.expect(got.paths.has(.row_gather));
            try std.testing.expectEqualStrings(serial.out.?, got.out.?);
        }
    }

    // Corrupt the compressed data page of RG 0 (the pilot row group for ORDER BY k LIMIT 50) while keeping the
    // footer and remaining 11 row groups intact: both -j1 and -j16 must propagate the same decode error as serial.
    const sorted_bytes = try metadata.readFileSlice(sorted_path, a);
    const corrupt_bytes = try a.dupe(u8, sorted_bytes);
    const meta = try metadata.open(a, corrupt_bytes);
    const cm = meta.row_groups.items[0].columns.items[0].meta_data.?;
    const page_start: usize = @intCast(cm.data_page_offset);
    const chunk_len: usize = @intCast(cm.total_compressed_size);
    const damage_start = page_start + @min(@as(usize, 16), chunk_len / 2);
    const damage_end = @min(corrupt_bytes.len, page_start + chunk_len);
    try std.testing.expect(damage_end > damage_start);
    @memset(corrupt_bytes[damage_start..damage_end], 0xFF);
    {
        const fd = try local_fs.createFile(corrupt_path);
        defer local_fs.close(fd);
        try local_fs.writeAll(fd, corrupt_bytes);
    }

    const corrupt_inputs = [_][]const u8{corrupt_path};
    const corrupt_case: TopnCase = .{
        .inputs = &corrupt_inputs,
        .select = "k, v",
        .keys = &asc_keys,
        .limit = 50,
    };
    for ([_]usize{ 1, 16 }) |jobs| {
        const serial = try topnMeasured(gpa, serial_env, corrupt_case, jobs, out_serial);
        defer if (serial.out) |buf| gpa.free(buf);
        const got = try topnMeasured(gpa, .empty, corrupt_case, jobs, out_got);
        defer if (got.out) |buf| gpa.free(buf);
        try std.testing.expect(serial.err != null);
        try std.testing.expect(got.err != null);
        try std.testing.expectEqual(serial.err.?, got.err.?);
        try std.testing.expectEqual(@as(usize, 0), got.leaked);
    }
}

test "rank pilot handles cutoff ties, NULL keys, OFFSET, and variable-width string keys" {
    const gpa = std.testing.allocator;
    var held = std.heap.ArenaAllocator.init(gpa);
    defer held.deinit();
    const a = held.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const FileSink = struct {
        fd: local_fs.fd_t,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const sink: *@This() = @ptrCast(@alignCast(ctx));
            try local_fs.writeAll(sink.fd, bytes);
        }
    };
    const path = try std.fmt.allocPrint(a, "{s}/pilot_edges.parquet", .{tmp.path});
    const out_got = try std.fmt.allocPrint(a, "{s}/edges_got.jsonl", .{tmp.path});
    const out_serial = try std.fmt.allocPrint(a, "{s}/edges_serial.jsonl", .{tmp.path});
    {
        const fd = try local_fs.createFile(path);
        defer local_fs.close(fd);
        var sink: FileSink = .{ .fd = fd };
        var file = try consumer.AggregateFile.init(a, .{ .ctx = &sink, .write_fn = FileSink.write });
        defer file.deinit();
        const n_rgs: usize = 12;
        const rg_rows: usize = 256;
        const ids = try a.alloc(i64, rg_rows);
        const k_vals = try a.alloc(i64, rg_rows);
        const k_defs = try a.alloc(u32, rg_rows);
        const s_vals = try a.alloc([]const u8, rg_rows);
        const s_defs = try a.alloc(u32, rg_rows);
        const cols = [_]@import("../core/expr/agg.zig").OutputCol{
            .{ .name = "id", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = ids } } },
            .{ .name = "k", .parquet_type = .INT64, .nullable = true, .col = .{ .i64 = .{ .values = k_vals, .def_levels = k_defs, .max_def = 1 } } },
            .{ .name = "s", .parquet_type = .BYTE_ARRAY, .nullable = true, .logical_type = .STRING, .col = .{ .string = .{ .values = s_vals, .def_levels = s_defs, .max_def = 1 } } },
        };
        const pads = [_][]const u8{ "", "_mid12", "_long_variable_width_payload_0123456789" };
        for (0..n_rgs) |rg| {
            for (0..rg_rows) |i| {
                ids[i] = @intCast(rg * rg_rows + i);
                // Nullable INT64 key: RG 0 and RG 1 share a tie block at k=50 right across the cutoff;
                // RG 2..11 sit well above RG 0's worst key so the pilot triggers, with NULLs in RG 0, 1, 2.
                if ((rg <= 1 and i >= 250) or (rg == 2 and i < 4)) {
                    k_vals[i] = 0;
                    k_defs[i] = 0;
                } else {
                    k_defs[i] = 1;
                    k_vals[i] = if (rg == 0)
                        (if (i < 30) @as(i64, 10) else if (i < 130) @as(i64, 50) else @intCast(51 + (i - 130)))
                    else if (rg == 1)
                        (if (i < 20) @as(i64, 50) else @intCast(60 + i))
                    else
                        @intCast(rg * 1000 + (rg_rows - 1 - i));
                }
                // Nullable variable-width STRING key: descending within RG 0 across varying lengths (hitting both
                // same-length reuse and length-change fallback in RankWorker.reuse), with a tie block "a050_tie"
                // shared by RG 0 and RG 1, NULLs across RG 0..2, and strictly larger prefixes in RG 2..11.
                if ((rg <= 1 and i >= 250) or (rg == 2 and i < 4)) {
                    s_vals[i] = "";
                    s_defs[i] = 0;
                } else {
                    s_defs[i] = 1;
                    if (rg == 0) {
                        const rev = 249 - i;
                        if (rev >= 40 and rev < 80) {
                            s_vals[i] = "a050_tie";
                        } else {
                            s_vals[i] = try std.fmt.allocPrint(a, "a{d:0>3}{s}", .{ rev, pads[i % pads.len] });
                        }
                    } else if (rg == 1) {
                        if (i < 20) {
                            s_vals[i] = "a050_tie";
                        } else {
                            s_vals[i] = try std.fmt.allocPrint(a, "b{d:0>3}{s}", .{ 249 - i, pads[(i + 1) % pads.len] });
                        }
                    } else {
                        const pfx: u8 = @intCast('c' + rg - 2);
                        s_vals[i] = try std.fmt.allocPrint(a, "{c}{d:0>3}{s}", .{ pfx, 255 - i, pads[(rg + i) % pads.len] });
                    }
                }
            }
            try file.append(&cols, rg_rows, .SNAPPY, .{}, .{ .workers = 1 });
        }
        _ = try file.finish(&cols);
    }

    const serial_env_lines = [_:null]?[*:0]const u8{ "ZPQ_TOPN_GATHER=0", "ZPQ_ROWS_RUN=0" };
    const serial_env: std.process.Environ = .{ .block = .{ .slice = &serial_env_lines } };
    const inputs = [_][]const u8{path};
    const Case = struct { key: expr_ast.RowKey, limit: usize, offset: usize };
    const cases = [_]Case{
        // Ties at cutoff + OFFSET on nullable INT64 (NULLS LAST and NULLS FIRST, ASC and DESC).
        .{ .key = .{ .expr = "k", .descending = false, .nulls_first = false }, .limit = 40, .offset = 25 },
        .{ .key = .{ .expr = "k", .descending = false, .nulls_first = true }, .limit = 40, .offset = 10 },
        .{ .key = .{ .expr = "k", .descending = true, .nulls_first = true }, .limit = 40, .offset = 15 },
        // Variable-width nullable STRING keys + cutoff ties + OFFSET (NULLS LAST, NULLS FIRST, DESC).
        .{ .key = .{ .expr = "s", .descending = false, .nulls_first = false }, .limit = 40, .offset = 25 },
        .{ .key = .{ .expr = "s", .descending = false, .nulls_first = true }, .limit = 40, .offset = 10 },
        .{ .key = .{ .expr = "s", .descending = true, .nulls_first = false }, .limit = 40, .offset = 20 },
    };
    for (cases) |tc| {
        const keys = [_]expr_ast.RowKey{tc.key};
        const topn: TopnCase = .{
            .inputs = &inputs,
            .select = "id, k, s",
            .keys = &keys,
            .limit = tc.limit,
            .offset = tc.offset,
        };
        for ([_]usize{ 1, 16 }) |jobs| {
            const serial = try topnMeasured(gpa, serial_env, topn, jobs, out_serial);
            defer if (serial.out) |buf| gpa.free(buf);
            const got = try topnMeasured(gpa, .empty, topn, jobs, out_got);
            defer if (got.out) |buf| gpa.free(buf);
            try std.testing.expect(serial.err == null);
            try std.testing.expect(got.err == null);
            try std.testing.expectEqual(@as(usize, 0), got.leaked);
            try std.testing.expect(serial.paths.has(.row_heap));
            try std.testing.expect(got.paths.has(.row_gather));
            try std.testing.expectEqualStrings(serial.out.?, got.out.?);
        }
    }
}

test "rank pilot does not prune an earlier row group whose best key equals a later pilot's cutoff" {
    const gpa = std.testing.allocator;
    var held = std.heap.ArenaAllocator.init(gpa);
    defer held.deinit();
    const a = held.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const FileSink = struct {
        fd: local_fs.fd_t,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const sink: *@This() = @ptrCast(@alignCast(ctx));
            try local_fs.writeAll(sink.fd, bytes);
        }
    };
    const path = try std.fmt.allocPrint(a, "{s}/pilot_later_tie.parquet", .{tmp.path});
    const out_got = try std.fmt.allocPrint(a, "{s}/later_tie_got.jsonl", .{tmp.path});
    const out_serial = try std.fmt.allocPrint(a, "{s}/later_tie_serial.jsonl", .{tmp.path});
    {
        const fd = try local_fs.createFile(path);
        defer local_fs.close(fd);
        var sink: FileSink = .{ .fd = fd };
        var file = try consumer.AggregateFile.init(a, .{ .ctx = &sink, .write_fn = FileSink.write });
        defer file.deinit();
        const n_rgs: usize = 12;
        const rg_rows: usize = 256;
        const ids = try a.alloc(i64, rg_rows);
        const k_vals = try a.alloc(i64, rg_rows);
        const s_vals = try a.alloc([]const u8, rg_rows);
        const cols = [_]@import("../core/expr/agg.zig").OutputCol{
            .{ .name = "id", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = ids } } },
            .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = k_vals } } },
            .{ .name = "s", .parquet_type = .BYTE_ARRAY, .nullable = false, .logical_type = .STRING, .col = .{ .string = .{ .values = s_vals } } },
        };
        for (0..n_rgs) |rg| {
            for (0..rg_rows) |i| {
                ids[i] = @intCast(rg * rg_rows + i);
                if (rg == 0) {
                    // Earlier row group: best key equals RG 1's cutoff (k=50 / s="a050_tie"), so its tied rows
                    // must beat RG 1's tied rows by input RowPos.
                    k_vals[i] = if (i < 40) 50 else @intCast(200 + i);
                    s_vals[i] = if (i < 40) "a050_tie" else try std.fmt.allocPrint(a, "b{d:0>3}_earlier", .{i});
                } else if (rg == 1) {
                    // Later row group ranked first (pilot): best=0, worst=50 -> prunes RG 2..11 (beyond=10,
                    // pays(2, 12)), and sets s.cut = 50 / "a050_tie" == RG 0's best key.
                    k_vals[i] = if (i < 30) @intCast(i) else 50;
                    s_vals[i] = if (i < 30) try std.fmt.allocPrint(a, "a{d:0>3}", .{i}) else "a050_tie";
                } else {
                    k_vals[i] = @intCast(rg * 1000 + i);
                    const pfx: u8 = @intCast('c' + rg - 2);
                    s_vals[i] = try std.fmt.allocPrint(a, "{c}{d:0>3}_tail", .{ pfx, i });
                }
            }
            try file.append(&cols, rg_rows, .SNAPPY, .{}, .{ .workers = 1 });
        }
        _ = try file.finish(&cols);
    }

    const serial_env_lines = [_:null]?[*:0]const u8{ "ZPQ_TOPN_GATHER=0", "ZPQ_ROWS_RUN=0" };
    const serial_env: std.process.Environ = .{ .block = .{ .slice = &serial_env_lines } };
    const inputs = [_][]const u8{path};
    const k_key = [_]expr_ast.RowKey{.{ .expr = "k", .descending = false }};
    const s_key = [_]expr_ast.RowKey{.{ .expr = "s", .descending = false }};
    const Case = struct { keys: []const expr_ast.RowKey, limit: usize, offset: usize };
    const cases = [_]Case{
        .{ .keys = &k_key, .limit = 60, .offset = 0 },
        .{ .keys = &k_key, .limit = 30, .offset = 30 },
        .{ .keys = &s_key, .limit = 60, .offset = 0 },
        .{ .keys = &s_key, .limit = 30, .offset = 30 },
    };
    for (cases) |tc| {
        const topn: TopnCase = .{
            .inputs = &inputs,
            .select = "id, k, s",
            .keys = tc.keys,
            .limit = tc.limit,
            .offset = tc.offset,
        };
        for ([_]usize{ 1, 16 }) |jobs| {
            const serial = try topnMeasured(gpa, serial_env, topn, jobs, out_serial);
            defer if (serial.out) |buf| gpa.free(buf);
            const got = try topnMeasured(gpa, .empty, topn, jobs, out_got);
            defer if (got.out) |buf| gpa.free(buf);
            try std.testing.expect(serial.err == null);
            try std.testing.expect(got.err == null);
            try std.testing.expectEqual(@as(usize, 0), got.leaked);
            try std.testing.expect(serial.paths.has(.row_heap));
            try std.testing.expect(got.paths.has(.row_gather));
            try std.testing.expectEqualStrings(serial.out.?, got.out.?);
            // When OFFSET 30 skips RG 1's 30 strictly-smaller rows, all 30 returned tied rows must come from RG 0 (id 0..29).
            if (tc.offset == 30) {
                try std.testing.expect(std.mem.indexOf(u8, got.out.?, "\"id\":0,") != null);
                try std.testing.expect(std.mem.indexOf(u8, got.out.?, "\"id\":286,") == null);
            }
        }
    }
}

test "row gather ranks fault-free computed sort keys, reuses winner keys, and retries serially" {
    const gpa = std.testing.allocator;
    var held = std.heap.ArenaAllocator.init(gpa);
    defer held.deinit();
    const a = held.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const FileSink = struct {
        fd: local_fs.fd_t,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const sink: *@This() = @ptrCast(@alignCast(ctx));
            try local_fs.writeAll(sink.fd, bytes);
        }
    };
    const path = try std.fmt.allocPrint(a, "{s}/comp_keys.parquet", .{tmp.path});
    const out_got = try std.fmt.allocPrint(a, "{s}/comp_got.jsonl", .{tmp.path});
    const out_serial = try std.fmt.allocPrint(a, "{s}/comp_serial.jsonl", .{tmp.path});
    {
        const fd = try local_fs.createFile(path);
        defer local_fs.close(fd);
        var sink: FileSink = .{ .fd = fd };
        var file = try consumer.AggregateFile.init(a, .{ .ctx = &sink, .write_fn = FileSink.write });
        defer file.deinit();
        const n_rgs: usize = 8;
        const rg_rows: usize = 512;
        const ids = try a.alloc(i64, rg_rows);
        const ks = try a.alloc(i64, rg_rows);
        const xs = try a.alloc(f64, rg_rows);
        const ys = try a.alloc(f64, rg_rows);
        const x_defs = try a.alloc(u32, rg_rows);
        const ss = try a.alloc([]const u8, rg_rows);
        const s_defs = try a.alloc(u32, rg_rows);
        const cols = [_]@import("../core/expr/agg.zig").OutputCol{
            .{ .name = "id", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = ids } } },
            .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = ks } } },
            .{
                .name = "x",
                .parquet_type = .DOUBLE,
                .nullable = true,
                .col = .{ .f64 = .{ .values = xs, .def_levels = x_defs, .max_def = 1 } },
            },
            .{ .name = "y", .parquet_type = .DOUBLE, .nullable = false, .col = .{ .f64 = .{ .values = ys } } },
            .{
                .name = "s",
                .parquet_type = .BYTE_ARRAY,
                .nullable = true,
                .logical_type = .STRING,
                .col = .{ .string = .{ .values = ss, .def_levels = s_defs, .max_def = 1 } },
            },
        };
        for (0..n_rgs) |rg| {
            for (0..rg_rows) |i| {
                const row: i64 = @intCast(rg * rg_rows + i);
                ids[i] = row;
                ks[i] = if (rg == 5 and i == 17) 0 else @intCast((i % 23) + 1);
                x_defs[i] = @intFromBool(i % 19 != 0);
                xs[i] = switch (i % 17) {
                    0 => -0.0,
                    1 => 0.0,
                    2 => std.math.nan(f64),
                    3 => -std.math.nan(f64),
                    else => @as(f64, @floatFromInt(@as(i64, @intCast(i % 29)) - 14)) * 0.5,
                };
                ys[i] = if (i % 5 == 0) -1.0 else 2.0;
                s_defs[i] = @intFromBool(i % 23 != 0);
                ss[i] = try std.fmt.allocPrint(a, " Item_{d:0>2}_{c} ", .{
                    (rg * 7 + i) % 37,
                    @as(u8, if (i % 2 == 0) 'A' else 'z'),
                });
            }
            try file.append(&cols, rg_rows, .SNAPPY, .{}, .{ .workers = 1 });
        }
        _ = try file.finish(&cols);
    }

    const serial_env_lines = [_:null]?[*:0]const u8{ "ZPQ_TOPN_GATHER=0", "ZPQ_ROWS_RUN=0" };
    const serial_env: std.process.Environ = .{ .block = .{ .slice = &serial_env_lines } };
    const inputs = [_][]const u8{path};

    const f_desc = [_]expr_ast.RowKey{.{ .expr = "x * y", .descending = true }};
    const f_asc_nf = [_]expr_ast.RowKey{.{ .expr = "x * y", .descending = false, .nulls_first = true }};
    const s_asc = [_]expr_ast.RowKey{.{ .expr = "lower(trim(s))", .descending = false }};
    const multi_keys = [_]expr_ast.RowKey{
        .{ .expr = "lower(trim(s))", .descending = false },
        .{ .expr = "x * y", .descending = true },
    };
    const Case = struct { select: []const u8, keys: []const expr_ast.RowKey, limit: usize, offset: usize };
    const cases = [_]Case{
        // Computed key reused as output (+ bare passthrough id), with -0.0, NaN, NULL, ties and OFFSET.
        .{ .select = "id, x * y AS v", .keys = &f_desc, .limit = 25, .offset = 0 },
        .{ .select = "id, x * y AS v", .keys = &f_asc_nf, .limit = 25, .offset = 10 },
        // String computed key reused as output, key-only output (zero GatherTasks), and non-selected computed key.
        .{ .select = "id, lower(trim(s)) AS ls", .keys = &s_asc, .limit = 30, .offset = 5 },
        .{ .select = "lower(trim(s)) AS ls", .keys = &s_asc, .limit = 20, .offset = 0 },
        .{ .select = "id, s", .keys = &multi_keys, .limit = 30, .offset = 7 },
    };
    for (cases) |tc| {
        const topn: TopnCase = .{
            .inputs = &inputs,
            .select = tc.select,
            .keys = tc.keys,
            .limit = tc.limit,
            .offset = tc.offset,
        };
        for ([_]usize{ 1, 4, 16 }) |jobs| {
            const serial = try topnMeasured(gpa, serial_env, topn, jobs, out_serial);
            defer if (serial.out) |buf| gpa.free(buf);
            const got = try topnMeasured(gpa, .empty, topn, jobs, out_got);
            defer if (got.out) |buf| gpa.free(buf);
            try std.testing.expect(serial.err == null);
            try std.testing.expect(got.err == null);
            try std.testing.expectEqual(@as(usize, 0), got.leaked);
            try std.testing.expect(serial.paths.has(.row_heap));
            try std.testing.expect(got.paths.has(.row_gather));
            try std.testing.expectEqualStrings(serial.out.?, got.out.?);
        }
    }

    // A fallible sort key (`100 // k` where RG 5 holds k = 0) stays off `row_gather` and raises `DivisionByZero`.
    const bad_keys = [_]expr_ast.RowKey{.{ .expr = "100 // k", .descending = true }};
    const bad_case: TopnCase = .{ .inputs = &inputs, .select = "id", .keys = &bad_keys, .limit = 5 };
    for ([_]usize{ 1, 16 }) |jobs| {
        const got = try topnMeasured(gpa, .empty, bad_case, jobs, out_got);
        defer if (got.out) |buf| gpa.free(buf);
        try std.testing.expect(!got.paths.has(.row_gather));
        try std.testing.expectEqual(@as(?anyerror, error.DivisionByZero), got.err);
    }

    // Tight memory budgets: the serial retry keeps the least working `--max-memory` equal across -j1, -j4 and -j16.
    var least_by_j: [3]usize = undefined;
    for ([_]usize{ 1, 4, 16 }, 0..) |jobs, ji| {
        var lo: usize = 64 << 10;
        var hi: usize = 8 << 20;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            const tight: TopnCase = .{
                .inputs = &inputs,
                .max_memory = mid,
                .select = "id, lower(trim(s)) AS ls",
                .keys = &s_asc,
                .limit = 15,
            };
            const r = try topnMeasured(gpa, .empty, tight, jobs, out_got);
            defer if (r.out) |buf| gpa.free(buf);
            if (r.err == null) hi = mid else lo = mid + 1;
        }
        least_by_j[ji] = lo;
    }
    try std.testing.expectEqual(least_by_j[0], least_by_j[1]);
    try std.testing.expectEqual(least_by_j[0], least_by_j[2]);
}

test "row gather projects fault-free computed output columns and renamed passthrough columns" {
    const gpa = std.testing.allocator;
    var held = std.heap.ArenaAllocator.init(gpa);
    defer held.deinit();
    const a = held.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const FileSink = struct {
        fd: local_fs.fd_t,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const sink: *@This() = @ptrCast(@alignCast(ctx));
            try local_fs.writeAll(sink.fd, bytes);
        }
    };
    const path = try std.fmt.allocPrint(a, "{s}/comp_out.parquet", .{tmp.path});
    const out_got = try std.fmt.allocPrint(a, "{s}/comp_out_got.jsonl", .{tmp.path});
    const out_serial = try std.fmt.allocPrint(a, "{s}/comp_out_serial.jsonl", .{tmp.path});
    const pq_got = try std.fmt.allocPrint(a, "{s}/comp_out_got.parquet", .{tmp.path});
    const pq_serial = try std.fmt.allocPrint(a, "{s}/comp_out_serial.parquet", .{tmp.path});
    {
        const fd = try local_fs.createFile(path);
        defer local_fs.close(fd);
        var sink: FileSink = .{ .fd = fd };
        var file = try consumer.AggregateFile.init(a, .{ .ctx = &sink, .write_fn = FileSink.write });
        defer file.deinit();
        const n_rgs: usize = 8;
        const rg_rows: usize = 256;
        const ids = try a.alloc(i64, rg_rows);
        const ks = try a.alloc(i64, rg_rows);
        const xs = try a.alloc(f64, rg_rows);
        const ys = try a.alloc(f64, rg_rows);
        const x_defs = try a.alloc(u32, rg_rows);
        const ss = try a.alloc([]const u8, rg_rows);
        const s_defs = try a.alloc(u32, rg_rows);
        const cols = [_]@import("../core/expr/agg.zig").OutputCol{
            .{ .name = "id", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = ids } } },
            .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = ks } } },
            .{
                .name = "x",
                .parquet_type = .DOUBLE,
                .nullable = true,
                .col = .{ .f64 = .{ .values = xs, .def_levels = x_defs, .max_def = 1 } },
            },
            .{ .name = "y", .parquet_type = .DOUBLE, .nullable = false, .col = .{ .f64 = .{ .values = ys } } },
            .{
                .name = "s",
                .parquet_type = .BYTE_ARRAY,
                .nullable = true,
                .logical_type = .STRING,
                .col = .{ .string = .{ .values = ss, .def_levels = s_defs, .max_def = 1 } },
            },
        };
        for (0..n_rgs) |rg| {
            for (0..rg_rows) |i| {
                ids[i] = @intCast(rg * rg_rows + i);
                // RG 5 holds k = 0: under ORDER BY id DESC LIMIT 5 its rows lose to RG 7, yet reading in order
                // admits RG 5 before RG 7, so a fallible output (`100 // k`) must still raise DivisionByZero.
                ks[i] = if (rg == 5 and i == 9) 0 else @intCast((i % 19) + 1);
                x_defs[i] = @intFromBool(i % 11 != 0);
                xs[i] = if (i % 13 == 0) -0.0 else if (i % 17 == 0) std.math.nan(f64) else @floatFromInt(i);
                ys[i] = 1.5;
                s_defs[i] = @intFromBool(i % 7 != 0);
                ss[i] = try std.fmt.allocPrint(a, " Row_{d:0>3}_{d} ", .{ rg, i });
            }
            try file.append(&cols, rg_rows, .SNAPPY, .{}, .{ .workers = 1 });
        }
        _ = try file.finish(&cols);
    }

    const serial_env_lines = [_:null]?[*:0]const u8{ "ZPQ_TOPN_GATHER=0", "ZPQ_ROWS_RUN=0" };
    const serial_env: std.process.Environ = .{ .block = .{ .slice = &serial_env_lines } };
    const inputs = [_][]const u8{path};
    const id_desc = [_]expr_ast.RowKey{.{ .expr = "id", .descending = true }};
    const id_asc = [_]expr_ast.RowKey{.{ .expr = "id", .descending = false }};
    const selects = [_][]const u8{
        "id, x * y AS prod, lower(trim(s)) AS clean, starts_with(s, ' Row_00') AS hit, 42 AS tag",
        "id AS row_id, s AS label, x AS val",
        "id AS row_id, x * y + 1.0 AS score, lower(s) AS low_s",
    };
    for (selects) |sel_sql| {
        for ([_][]const expr_ast.RowKey{ &id_desc, &id_asc }) |keys| {
            const topn: TopnCase = .{
                .inputs = &inputs,
                .select = sel_sql,
                .keys = keys,
                .limit = 25,
                .offset = 5,
            };
            for ([_]usize{ 1, 4, 16 }) |jobs| {
                const serial = try topnMeasured(gpa, serial_env, topn, jobs, out_serial);
                defer if (serial.out) |buf| gpa.free(buf);
                const got = try topnMeasured(gpa, .empty, topn, jobs, out_got);
                defer if (got.out) |buf| gpa.free(buf);
                try std.testing.expect(serial.err == null);
                try std.testing.expect(got.err == null);
                try std.testing.expectEqual(@as(usize, 0), got.leaked);
                try std.testing.expect(serial.paths.has(.row_heap));
                try std.testing.expect(got.paths.has(.row_gather));
                try std.testing.expectEqualStrings(serial.out.?, got.out.?);
            }
        }
    }

    // Parquet output readback for computed + renamed columns on `row_gather` vs `row_heap`.
    const empty_ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    const serial_ctx: Context = .{ .gpa = gpa, .env = serial_env, .io = std.testing.io };
    const pq_args: QueryArgs = .{
        .inputs = &inputs,
        .select = "id AS row_id, x * y AS prod, lower(trim(s)) AS clean, starts_with(s, ' Row_') AS ok",
        .result_order = .{ .rows = &id_desc, .limit = 30, .offset = 4 },
        .parallelism = 4,
    };
    {
        const fd_g = try local_fs.createFile(pq_got);
        defer local_fs.close(fd_g);
        const res_g = try runPrintTo(empty_ctx, pq_args, .parquet, 30, fd_g, 4);
        try std.testing.expect(res_g.timings.core.paths.has(.row_gather));

        const fd_s = try local_fs.createFile(pq_serial);
        defer local_fs.close(fd_s);
        const res_s = try runPrintTo(serial_ctx, pq_args, .parquet, 30, fd_s, 4);
        try std.testing.expect(res_s.timings.core.paths.has(.row_heap));
    }
    {
        const rb_g_in = [_][]const u8{pq_got};
        const rb_s_in = [_][]const u8{pq_serial};
        const fd1 = try local_fs.createFile(out_got);
        {
            defer local_fs.close(fd1);
            _ = try runPrintTo(empty_ctx, .{ .inputs = &rb_g_in }, .jsonl, null, fd1, 0);
        }
        const fd2 = try local_fs.createFile(out_serial);
        {
            defer local_fs.close(fd2);
            _ = try runPrintTo(empty_ctx, .{ .inputs = &rb_s_in }, .jsonl, null, fd2, 0);
        }
        const b1 = try metadata.readFileSlice(out_got, gpa);
        defer gpa.free(b1);
        const b2 = try metadata.readFileSlice(out_serial, gpa);
        defer gpa.free(b2);
        try std.testing.expectEqualStrings(b2, b1);
    }

    // Fallible non-key output (`100 // k`, k = 0 in RG 5) stays off bounded/row_gather and raises DivisionByZero.
    const bad_out: TopnCase = .{
        .inputs = &inputs,
        .select = "id, 100 // k AS q",
        .keys = &id_desc,
        .limit = 5,
    };
    for ([_]usize{ 1, 16 }) |jobs| {
        const got = try topnMeasured(gpa, .empty, bad_out, jobs, out_got);
        defer if (got.out) |buf| gpa.free(buf);
        try std.testing.expect(!got.paths.has(.row_gather));
        try std.testing.expectEqual(@as(?anyerror, error.DivisionByZero), got.err);
    }
}
