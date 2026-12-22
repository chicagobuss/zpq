const engine_text = @import("text.zig");
const engine_types = @import("types.zig");
const engine_s3_rebase = @import("s3_rebase.zig");
const engine_s3_fetch = @import("s3_fetch.zig");
const engine_rank = @import("rank.zig");
const engine_write_window = @import("write_window.zig");
const engine_projection = @import("projection.zig");
const engine_input = @import("input.zig");
const engine_write = @import("write.zig");
const engine_env = @import("env.zig");
const engine_print = @import("print.zig");
const engine_aggregate = @import("aggregate.zig");
const fetchS3Schema = engine_input.fetchS3Schema;
const std = @import("std");
const test_skip = @import("../test_skip.zig");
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
const thrift = @import("../core/thrift.zig");
const statistics = @import("../core/parquet/statistics.zig");
const membership = @import("../core/filter/membership.zig");
const nanprobe = @import("../core/filter/nanprobe.zig");
const sbbf = @import("../core/parquet/bloom.zig");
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
const fake_s3 = @import("../io/fake_s3.zig");

test "regression: a BOOLEAN answer column (key, min, max) prints true/false as its rows do, not its 0/1 lane" {
    var elem: schema.SchemaElement = .{
        .type = .BOOLEAN,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "b",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    try std.testing.expectEqual(TextKind.boolean, TextKind.ofSource(elem));
    elem.type = .INT32;
    try std.testing.expectEqual(TextKind.bytes, TextKind.ofSource(elem));

    const cols = [_][]const u8{ "b", "n" };
    const r0 = [_]scan.AggValue{ .{ .i = 1 }, .{ .i = 2 } };
    const r1 = [_]scan.AggValue{ .{ .i = 0 }, .{ .i = 1 } };
    const r2 = [_]scan.AggValue{ .null_val, .{ .i = 0 } };
    const rows = [_][]const scan.AggValue{ &r0, &r1, &r2 };
    const kinds = [_]TextKind{ .boolean, .utf8 };
    var buf: [256]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try writeAggregateText(&w, .{ .group_cols = &cols, .group_rows = &rows }, &kinds, &.{}, rows.len, .jsonl);
    try std.testing.expectEqualStrings(
        \\{"b":true,"n":2}
        \\{"b":false,"n":1}
        \\{"b":null,"n":0}
        \\
    , w.buffered());
    // An integer column keeps its integers.
    w = .fixed(&buf);
    try writeTypedAggValueJson(&w, .{ .i = 1 }, .bytes);
    try std.testing.expectEqualStrings("1", w.buffered());
    // No BOOLEAN value is bytes.
    w = .fixed(&buf);
    try std.testing.expectError(error.InvalidBinaryValue, writeBytesJson(&w, "x", .boolean));
}

test "at a tight budget the local-I/O choice maps a write whose row group it would slice, as a resident input is" {
    const testing = std.testing;
    // One row group of 100,000 strings: by the footer, 1 MB of values and 3.4 MB decoded.
    var chunk = [_]schema.ColumnChunk{.{
        .file_path = null,
        .file_offset = 0,
        .meta_data = .{
            .type = .BYTE_ARRAY,
            .encodings = .empty,
            .path_in_schema = .empty,
            .codec = .ZSTD,
            .num_values = 100_000,
            .total_uncompressed_size = 1_000_000,
            .total_compressed_size = 300_000,
            .data_page_offset = 4,
            .index_page_offset = null,
            .dictionary_page_offset = null,
        },
    }};
    var groups = [_]schema.RowGroup{.{ .columns = .fromOwnedSlice(&chunk), .total_byte_size = 1_000_000, .num_rows = 100_000 }};
    const metas = [_]schema.FileMetaData{.{ .version = 2, .schema = .empty, .num_rows = 100_000, .created_by = null, .row_groups = .fromOwnedSlice(&groups) }};
    const cols = [_]bool{true};
    const budget: u64 = 64 << 20;
    // A scan holds the row group's 300 KB on the ledger and decodes it in its own budget: the reader fits.
    try testing.expect(engine_input.readerFits(300_000, budget, &metas, null));
    // A write whose producers may each decode 8 MB takes it whole: the reader fits.
    try testing.expect(engine_input.readerFits(300_000, budget, &metas, .{ .cols = &cols, .share = 8 << 20 }));
    // At 2 MB a producer it is sliced on the writer, which beside the reader has less of the budget than the mapping
    // gives it: the input is mapped, cold or resident, and the reader's choice becomes the mapping's.
    try testing.expect(!engine_input.readerFits(300_000, budget, &metas, .{ .cols = &cols, .share = 2 << 20 }));
    const cold: local_reader.Choice = .{ .mode = .uring, .reason = .cold_direct };
    const taken = cold.withinReader(engine_input.readerFits(300_000, budget, &metas, .{ .cols = &cols, .share = 2 << 20 }));
    try testing.expectEqual(local_reader.Mode.mmap, taken.mode);
    try testing.expectEqual(local_reader.Reason.over_budget, taken.reason);
    // A row group past half the budget is mapped for any caller.
    try testing.expect(!engine_input.readerFits(budget / 2 + 1, budget, &metas, null));
}

test "the read-ahead's device window: one hardware queue, never below the device's own read-ahead" {
    const testing = std.testing;
    const budget: u64 = 256 << 20;
    // An NVMe SSD: 1023 requests of 128 KiB, 128 KiB read-ahead: the queue binds, at 128 MB.
    try testing.expectEqual(@as(u64, 1023 * (128 << 10)), engine_input.deviceWindow(budget, 1023 * (128 << 10), 128 << 10));
    // A USB SSD: 2 requests of 1 MiB, 2 MiB read-ahead: one read-ahead's worth, 2 MiB.
    try testing.expectEqual(@as(u64, 2 << 20), engine_input.deviceWindow(budget, 2 * (1 << 20), 2 << 20));
    // A queue holding less than one read-ahead still advises one, as a single fault reads that much.
    try testing.expectEqual(@as(u64, 4 << 20), engine_input.deviceWindow(budget, 512 << 10, 4 << 20));
    // Never past the window the budget gave; sysfs silent: the window as it was.
    try testing.expectEqual(@as(u64, 1 << 20), engine_input.deviceWindow(1 << 20, 2 << 20, 8 << 20));
    try testing.expectEqual(budget, engine_input.deviceWindow(budget, null, 2 << 20));
}

test "windowed re-encode writes the same bytes at every parallelism" {
    const fixture = "ci/fixtures/parquet/full_match.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;

    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&path_buf, "{s}/out.parquet", .{tmp.path});

    // "ts >= 500" prunes two row groups, filters one and byte-copies the rest; "x > 0" re-encodes all eight.
    for ([_][]const u8{ "ts >= 500", "x > 0" }) |filter| {
        var first: ?[]u8 = null;
        defer if (first) |b| gpa.free(b);
        for ([_]usize{ 1, 2, 3, 8 }) |j| {
            var r = try runQuery(.{ .gpa = gpa, .env = .empty, .io = std.testing.io }, .{
                .inputs = &.{fixture},
                .output = out,
                .filter = filter,
                .parallelism = j,
            });
            defer r.deinit(gpa);
            const bytes = try metadata.readFileSlice(out, gpa);
            if (first) |b| {
                defer gpa.free(bytes);
                try std.testing.expectEqualSlices(u8, b, bytes);
            } else first = bytes;
        }
    }
}

test "a single-turn re-encode keeps its output window within max-memory" {
    const fixture = "ci/fixtures/parquet/repeat_keys.parquet";
    const gpa = std.heap.smp_allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&path_buf, "{s}/out.parquet", .{tmp.path});
    var input_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const delta = try std.fmt.bufPrint(&input_buf, "{s}/delta.parquet", .{tmp.path});
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var prepared = try runQuery(ctx, .{
        .inputs = &.{fixture},
        .output = delta,
        .select = "k+0 AS t0,k+1 AS t1,k+2 AS t2,k+3 AS t3,k+4 AS t4,k+5 AS t5,k+6 AS t6,k+7 AS t7," ++
            "k+8 AS t8,k+9 AS t9,k+10 AS t10,k+11 AS t11,k+12 AS t12,k+13 AS t13,k+14 AS t14,k+15 AS t15",
        .row_group = .{ .rows = 8000 },
        .parallelism = 1,
    });
    prepared.deinit(gpa);
    // DELTA-coded input is small on wire; its expanded output fills the window while the only CPU turn decodes.
    // Reserving an encoding beside later pieces used the lone-job allowance although the encoding itself fits.
    for ([_]usize{ 7 << 20, 16 << 20 }) |limit| {
        const opts = profile.Options.forBudget(limit);
        const p = try profile.Profiler.create(gpa, opts, .{});
        defer p.destroy();
        var r = try runQuery(ctx, .{
            .inputs = &.{delta},
            .output = out,
            .filter = "t0 >= 0",
            .select = "t0,t1,t2,t3,t4,t5,t6,t7,t8,t9,t10,t11,t12,t13,t14,t15",
            .codec = .ZSTD,
            .parallelism = 1,
            .max_memory = limit -| opts.reservedBytes(),
            .max_memory_explicit = limit,
            .row_group = .{ .rows = 2000 },
            .profiler = p,
        });
        defer r.deinit(gpa);
        try std.testing.expect(r.write.row_groups_kept > 0);
        try std.testing.expect(p.ledger_limit > 0);
        if (p.ledger_peak > p.ledger_limit)
            std.debug.print("re-encode ledger peak {d} exceeds {d}\n", .{ p.ledger_peak, p.ledger_limit });
        try std.testing.expect(p.ledger_peak <= p.ledger_limit);
    }
}

test "a row query prints the same bytes at every parallelism, in every text format, failing where -j1 fails" {
    const full = "ci/fixtures/parquet/full_match.parquet"; // 8 row groups
    const tiny = "ci/fixtures/parquet/many_tiny.parquet"; // 512 row groups, ZSTD, a FLBA decimal
    const mix = "ci/fixtures/parquet/nullable_mix.parquet"; // 2 row groups, NULLs in most columns
    const escape = "ci/fixtures/parquet/json_escape.parquet"; // 1 row group, uncompressed
    for ([_][]const u8{ full, tiny, mix, escape }) |f| std.Io.Dir.cwd().access(std.testing.io, f, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };

    // One 1600-row row group beside 1-row ones: a budget that runs producers over the small ones leaves the big one to
    // the writer, which prints it a slice at a time, as -j1 does.
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var big_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    var small_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const big = try std.fmt.bufPrint(&big_buf, "{s}/big.parquet", .{tmp.path});
    const small = try std.fmt.bufPrint(&small_buf, "{s}/small.parquet", .{tmp.path});
    for ([_]struct { []const u8, ?[]const u8, usize }{ .{ big, null, 1600 }, .{ small, "ts < 12", 1 } }) |w| {
        var r = try runQuery(ctx, .{ .inputs = &.{full}, .output = w[0], .filter = w[1], .row_group = .{ .rows = w[2] } });
        r.deinit(gpa);
    }
    // A STRING value that is not UTF-8 fails as it prints, after the bytes before it: the first `next` is a value
    // of the uncompressed column `s`, its first byte made one no UTF-8 has.
    var bad_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const bad = try std.fmt.bufPrint(&bad_buf, "{s}/bad_utf8.parquet", .{tmp.path});
    {
        const bytes = try metadata.readFileSlice(escape, gpa);
        defer gpa.free(bytes);
        bytes[std.mem.indexOf(u8, bytes, "next").?] = 0xff;
        try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = bad, .data = bytes });
    }

    const Case = struct {
        inputs: []const []const u8,
        select: ?[]const u8 = null,
        filter: ?[]const u8 = null,
        offset: usize = 0,
        max_memory: usize = 512 << 20,
        err: ?anyerror = null,
    };
    const skewed: []const []const u8 = &.{ small, big, small };
    const cases = [_]Case{
        .{ .inputs = &.{full}, .filter = "s LIKE '%1%'" },
        .{ .inputs = &.{ full, full }, .select = "ts * 2 AS t2, s, x", .filter = "x > 0" },
        .{ .inputs = &.{full}, .offset = 333 },
        .{ .inputs = &.{tiny}, .filter = "g != 1" },
        .{ .inputs = &.{ mix, mix, mix } },
        // Row groups the producers' half of a small budget cannot all hold at once.
        .{ .inputs = &.{ full, full }, .filter = "b = 0", .max_memory = 96 << 10 },
        .{ .inputs = skewed, .max_memory = 256 << 10 },
        .{ .inputs = skewed, .filter = "x > 0", .max_memory = 512 << 10 },
        .{ .inputs = skewed, .max_memory = 1 << 20 },
        // Row 1000 (row group 5) divides by zero: the rows before its row group print, then its error.
        .{ .inputs = &.{full}, .select = "ts, 100 // (ts - 1000) AS q", .err = error.DivisionByZero },
        .{ .inputs = &.{ escape, escape, bad, escape }, .err = error.InvalidUtf8 },
    };
    for (cases) |c| for ([_]PrintFormat{ .jsonl, .json, .csv }) |format| {
        var first: ?[]u8 = null;
        defer if (first) |b| gpa.free(b);
        var first_rows: usize = 0;
        var first_column: Diag = .{};
        for ([_]usize{ 1, 2, 3, 16 }) |j| {
            var out: std.Io.Writer.Allocating = .init(gpa);
            defer out.deinit();
            var diag: Diag = .{};
            const args: QueryArgs = .{
                .inputs = c.inputs,
                .select = c.select,
                .filter = c.filter,
                .parallelism = j,
                .max_memory = c.max_memory,
                .diag = &diag,
            };
            const rows = if (runPrintSink(ctx, args, format, null, std.Io.File.stdout().handle, c.offset, &out.writer)) |p| rows: {
                try std.testing.expect(c.err == null);
                break :rows p.rows;
            } else |e| rows: {
                const want: ?anyerror = e;
                if (c.err != want) std.debug.print("case of {d} inputs {t} at -j{d}: {t}\n", .{ c.inputs.len, format, j, e });
                try std.testing.expectEqual(c.err, want);
                break :rows 0;
            };
            if (first) |b| {
                std.testing.expectEqualStrings(b, out.written()) catch |e| {
                    std.debug.print("case of {d} inputs {t} at -j{d}\n", .{ c.inputs.len, format, j });
                    return e;
                };
                try std.testing.expectEqual(first_rows, rows);
                try std.testing.expectEqualStrings(first_column.column.get(), diag.column.get());
            } else {
                first = try gpa.dupe(u8, out.written());
                first_rows = rows;
                first_column = diag;
            }
        }
        try std.testing.expect(first.?.len > 0);
    };
}

test "a recompressing copy writes the same bytes at every parallelism and reads back the same answer" {
    const fixture = "ci/fixtures/parquet/full_match.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };

    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&path_buf, "{s}/out.parquet", .{tmp.path});
    const agg = "count(*) AS n, sum(x) AS sx, max(s) AS ms, sum(ts) AS st";

    var want = try @import("test_query.zig").runQuery(ctx, .{ .inputs = &.{fixture}, .aggregate = agg });
    defer want.aggregate.deinit(gpa);

    // The fixture is SNAPPY: every chunk changes codec, with and without a projection.
    const all: ?[]const []const u8 = null;
    const projections = [_]?[]const []const u8{ all, &.{ "ts", "x", "s" } };
    for (projections) |columns| for ([_]schema.CompressionCodec{ .ZSTD, .UNCOMPRESSED }) |codec| {
        var first: ?[]u8 = null;
        defer if (first) |b| gpa.free(b);
        for ([_]usize{ 1, 2, 3, 8 }) |j| {
            var r = try runQuery(ctx, .{
                .inputs = &.{fixture},
                .output = out,
                .columns = columns,
                .codec = codec,
                .parallelism = j,
            });
            defer r.deinit(gpa);
            try std.testing.expectEqual(@as(?schema.CompressionCodec, codec), r.write.codec);
            try std.testing.expectEqual(@as(usize, 8), r.write.row_groups_kept);
            const bytes = try metadata.readFileSlice(out, gpa);
            if (first) |b| {
                defer gpa.free(bytes);
                try std.testing.expectEqualSlices(u8, b, bytes);
            } else first = bytes;
        }
        var got = try @import("test_query.zig").runQuery(ctx, .{ .inputs = &.{out}, .aggregate = agg });
        defer got.aggregate.deinit(gpa);
        for (want.aggregate.output.aggs, got.aggregate.output.aggs) |w, g| switch (w.value) {
            .s => |ws| try std.testing.expectEqualStrings(ws, g.value.s),
            else => try std.testing.expectEqualDeep(w.value, g.value),
        };
    };
}

test "a recompressing copy drops page-index offsets that are not its chunk's, instead of overflowing on them" {
    const fixture = "ci/fixtures/parquet/null_pages.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    // The fixture, with every chunk's index_page_offset and its first OffsetIndex location at minInt(i64): both are
    // the file's word, which footer open does not check. The copy subtracted the chunk's start from them.
    const src = try metadata.readFileSlice(fixture, gpa);
    defer gpa.free(src);
    var meta = try metadata.open(a, src);
    const footer_len = std.mem.readInt(u32, src[src.len - 8 ..][0..4], .little);
    var file: std.ArrayList(u8) = .empty;
    try file.appendSlice(a, src[0 .. src.len - 8 - footer_len]);
    var oi_patched = false;
    for (meta.row_groups.items) |*rg| for (rg.columns.items) |*cc| {
        cc.meta_data.?.index_page_offset = std.math.minInt(i64);
        if (oi_patched) continue;
        const off: usize = @intCast(cc.offset_index_offset orelse continue);
        const len: usize = @intCast(cc.offset_index_length.?);
        var r = thrift.Reader.init(src[off..][0..len]);
        var oi = try schema.OffsetIndex.read(a, &r);
        oi.page_locations.items[0].offset = std.math.minInt(i64);
        var w = thrift.Writer.init(a);
        try oi.write(&w);
        cc.offset_index_offset = @intCast(file.items.len);
        cc.offset_index_length = @intCast(w.bytes().len);
        try file.appendSlice(a, w.bytes());
        oi_patched = true;
    };
    try std.testing.expect(oi_patched);
    var fw = thrift.Writer.init(a);
    try meta.write(&fw);
    try file.appendSlice(a, fw.bytes());
    var len_le: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_le, @intCast(fw.bytes().len), .little);
    try file.appendSlice(a, &len_le);
    try file.appendSlice(a, "PAR1");

    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var in_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const in = try std.fmt.bufPrint(&in_buf, "{s}/in.parquet", .{tmp.path});
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = in, .data = file.items });
    var out_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&out_buf, "{s}/out.parquet", .{tmp.path});

    var r = try runQuery(ctx, .{ .inputs = &.{in}, .output = out, .codec = .ZSTD });
    r.deinit(gpa);
    const agg = "count(*) AS n";
    var want = try @import("test_query.zig").runQuery(ctx, .{ .inputs = &.{fixture}, .aggregate = agg });
    defer want.aggregate.deinit(gpa);
    var got = try @import("test_query.zig").runQuery(ctx, .{ .inputs = &.{out}, .aggregate = agg });
    defer got.aggregate.deinit(gpa);
    try std.testing.expectEqualDeep(want.aggregate.output.aggs[0].value, got.aggregate.output.aggs[0].value);
}

test "an overflow or a zero divisor fails a query only on a row whose value it consumes" {
    // Row 500 holds 9e18 in p (plain) and a (dictionary-coded), whose doubles overflow, and 0 in the divisor d
    // (tools/zpq-gen overflow_rows). Every query that leaves row 500 out answers as if it were absent: a WHERE
    // that keeps the selection dense, a later conjunct, an aggregate's own FILTER, the group-key path, the coded path.
    // Every one that takes it in still fails.
    const fixture = "ci/fixtures/parquet/overflow_rows.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    const Case = struct {
        aggregate: []const u8,
        filter: ?[]const u8 = null,
        group_by: ?[]const u8 = null,
        /// The first aggregate's value, or with a GROUP BY the number of groups.
        want: i128 = 0,
        err: ?anyerror = null,
    };
    const cases = [_]Case{
        .{ .aggregate = "sum(p * 2) AS s", .filter = "p < 1000", .want = 99_000 },
        .{ .aggregate = "sum(p * 2) AS s", .filter = "p != 9000000000000000000", .want = 99_000 },
        .{ .aggregate = "sum(a * 2) AS s", .filter = "id != 500", .want = 99_000 },
        .{ .aggregate = "sum(10 // d) AS s", .filter = "id != 500", .want = 3_429 },
        .{ .aggregate = "sum(p * 2) AS s", .filter = "id >= 0 AND id <= 999 AND id != 500", .want = 99_000 },
        .{ .aggregate = "sum(p * 2) FILTER (WHERE id != 500) AS s, count(*) AS n", .want = 99_000 },
        .{ .aggregate = "count(*) AS n", .group_by = "p * 2 AS k", .filter = "id != 500", .want = 100 },
        .{ .aggregate = "count(*) AS n", .group_by = "a * 2 AS k", .filter = "id != 500", .want = 100 },
        .{ .aggregate = "count(*) AS n", .group_by = "10 // d AS k", .filter = "id != 500", .want = 5 },
        // Consumed: still an error.
        .{ .aggregate = "sum(p * 2) AS s", .err = error.IntegerOverflowMul },
        .{ .aggregate = "sum(a * 2) AS s", .filter = "id >= 0", .err = error.IntegerOverflowMul },
        .{ .aggregate = "sum(10 // d) AS s", .err = error.DivisionByZero },
        .{ .aggregate = "sum(p * 2) AS s", .filter = "id >= 0 AND id <= 999", .err = error.IntegerOverflowMul },
        .{ .aggregate = "sum(p * 2) FILTER (WHERE id >= 0) AS s", .err = error.IntegerOverflowMul },
        .{ .aggregate = "count(*) AS n", .group_by = "p * 2 AS k", .err = error.IntegerOverflowMul },
        .{ .aggregate = "count(*) AS n", .group_by = "10 // d AS k", .filter = "id >= 0", .err = error.DivisionByZero },
    };
    var args_arena = std.heap.ArenaAllocator.init(gpa);
    defer args_arena.deinit();
    for (cases) |c| {
        const args = try @import("test_query.zig").queryArgs(args_arena.allocator(), .{
            .inputs = &.{fixture},
            .aggregate = c.aggregate,
            .filter = c.filter,
            .group_by = c.group_by,
        });
        if (c.err) |want_err| {
            try std.testing.expectError(want_err, runQuery(ctx, args));
            continue;
        }
        var r = try runQuery(ctx, args);
        defer r.deinit(gpa);
        const got: i128 = if (c.group_by != null)
            @intCast(r.aggregate.output.group_rows.?.len)
        else
            r.aggregate.output.aggs[0].value.i;
        std.testing.expectEqual(c.want, got) catch |err| {
            std.debug.print("case: {s} where {?s} by {?s}\n", .{ c.aggregate, c.filter, c.group_by });
            return err;
        };
    }
}

test "a select output naming one column twice is rejected and named, like aggregate outputs" {
    const fixture = "ci/fixtures/parquet/full_match.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };

    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&path_buf, "{s}/out.parquet", .{tmp.path});

    const Case = struct { select: []const u8, column: []const u8 };
    const cases = [_]Case{
        .{ .select = "x AS v, ts AS v", .column = "v" },
        // Case-insensitive, as the aggregate rule is; a passthrough column keeps its own name.
        .{ .select = "x AS v, ts AS V", .column = "V" },
        .{ .select = "s, x AS S", .column = "S" },
    };
    for (cases) |c| {
        // The write, and both printed formats.
        var diag: Diag = .{};
        try std.testing.expectError(error.DuplicateOutputColumn, runQuery(ctx, .{
            .inputs = &.{fixture},
            .output = out,
            .select = c.select,
            .diag = &diag,
        }));
        try std.testing.expectEqualStrings(c.column, diag.column.get());
        for ([_]PrintFormat{ .csv, .jsonl }) |fmt| {
            var print_diag: Diag = .{};
            try std.testing.expectError(error.DuplicateOutputColumn, runPrint(ctx, .{
                .inputs = &.{fixture},
                .select = c.select,
                .diag = &print_diag,
            }, fmt, 0));
            try std.testing.expectEqualStrings(c.column, print_diag.column.get());
        }
    }
    // Nothing was written.
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, out, .{}));

    // The SQL front end's SELECT list reaches the same check.
    const sql_parser = if (@import("build_options").enable_sql) @import("../core/expr/sql_parser.zig") else return;
    const q = try sql_parser.parseSqlQuery(gpa, "SELECT x AS v, ts AS v FROM 't.parquet'");
    defer q.deinit(gpa);
    var diag: Diag = .{};
    try std.testing.expectError(error.DuplicateOutputColumn, runQuery(ctx, .{
        .inputs = &.{fixture},
        .output = out,
        .select = q.select_str,
        .diag = &diag,
    }));
    try std.testing.expectEqualStrings("v", diag.column.get());
}

test "an S3 query with no region says so rather than blaming the credentials" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const gpa = std.testing.allocator;
    const Case = struct { env: []const ?[*:0]const u8, want: anyerror };
    const cases = [_]Case{
        // Anonymous requests read no keys, so only the region can be missing. (Signed requests reach the same
        // `credentialsFromEnv`; `s3.Credentials.fromEnv`'s own tests cover their missing region.)
        .{ .env = &.{"S3_NO_SIGN_REQUEST=1"}, .want = error.NoRegion },
        .{ .env = &.{"AWS_REGION=us-west-2"}, .want = error.NoCredentials },
    };
    for (cases) |c| {
        const block = try gpa.allocSentinel(?[*:0]const u8, c.env.len, null);
        defer gpa.free(block);
        @memcpy(block, c.env);
        const env: std.process.Environ = .{ .block = .{ .slice = block } };
        try std.testing.expectError(c.want, @import("test_query.zig").runQuery(.{ .gpa = gpa, .env = env, .io = std.testing.io }, .{
            .inputs = &.{"s3://bucket/key.parquet"},
            .aggregate = "count(*) AS n",
        }));
    }
}

// ── Profiling ──

const profile_summary = @import("../profile_summary.zig");

/// Check `p`'s trace the way a viewer reads it: valid JSON, every slice complete, and each thread's slices nested
/// (each starts after the enclosing one ends, or ends within it). Returns how many slices each kind has.
fn checkTraceNests(gpa: std.mem.Allocator, p: *profile.Profiler) !std.enums.EnumArray(profile.Kind, usize) {
    var aw: std.Io.Writer.Allocating = .init(gpa);
    defer aw.deinit();
    try p.writeTrace(gpa, &aw.writer);
    const parsed = try std.json.parseFromSlice(std.json.Value, gpa, aw.written(), .{});
    defer parsed.deinit();
    const root = parsed.value.object;
    try std.testing.expectEqualStrings("ns", root.get("displayTimeUnit").?.string);
    try std.testing.expect(root.get("otherData").?.object.get("zpq_version") != null);

    const Slice = struct { tid: i64, start: i64, end: i64 };
    var slices: std.ArrayList(Slice) = .empty;
    defer slices.deinit(gpa);
    var counts: std.enums.EnumArray(profile.Kind, usize) = .initFill(0);
    for (root.get("traceEvents").?.array.items) |ev| {
        const o = ev.object;
        const ph = o.get("ph").?.string;
        try std.testing.expect(o.get("pid") != null);
        if (!std.mem.eql(u8, ph, "X")) {
            try std.testing.expect(std.mem.eql(u8, ph, "M") or std.mem.eql(u8, ph, "C"));
            continue;
        }
        const kind = std.meta.stringToEnum(profile.Kind, o.get("name").?.string).?;
        counts.getPtr(kind).* += 1;
        try std.testing.expectEqualStrings(@tagName(kind.phase()), o.get("cat").?.string);
        // Microseconds with three decimals: exact nanoseconds.
        const ts: i64 = @intFromFloat(@round(jsonNumber(o.get("ts").?) * 1000));
        const dur: i64 = @intFromFloat(@round(jsonNumber(o.get("dur").?) * 1000));
        try std.testing.expect(dur >= 0);
        try slices.append(gpa, .{ .tid = o.get("tid").?.integer, .start = ts, .end = ts + dur });
    }
    std.mem.sort(Slice, slices.items, {}, struct {
        fn lt(_: void, a: Slice, b: Slice) bool {
            if (a.tid != b.tid) return a.tid < b.tid;
            if (a.start != b.start) return a.start < b.start;
            return a.end > b.end;
        }
    }.lt);
    var stack: std.ArrayList(Slice) = .empty;
    defer stack.deinit(gpa);
    for (slices.items) |sl| {
        if (stack.items.len > 0 and stack.items[0].tid != sl.tid) stack.clearRetainingCapacity();
        while (stack.items.len > 0 and stack.items[stack.items.len - 1].end <= sl.start) _ = stack.pop();
        if (stack.items.len > 0) {
            const top = stack.items[stack.items.len - 1];
            std.testing.expect(sl.end <= top.end) catch |err| {
                const fmt = "slice [{d},{d}) overlaps [{d},{d}) on tid {d}\n";
                std.debug.print(fmt, .{ sl.start, sl.end, top.start, top.end, sl.tid });
                return err;
            };
        }
        try stack.append(gpa, sl);
    }
    return counts;
}

fn jsonNumber(v: std.json.Value) f64 {
    return switch (v) {
        .float => |f| f,
        .integer => |i| @floatFromInt(i),
        else => std.math.nan(f64),
    };
}

fn expectKinds(counts: std.enums.EnumArray(profile.Kind, usize), kinds: []const profile.Kind) !void {
    for (kinds) |k| std.testing.expect(counts.get(k) > 0) catch |err| {
        std.debug.print("no {s} span in the trace\n", .{@tagName(k)});
        return err;
    };
}

test "a profiled aggregate records every phase, nests per thread, and reconciles with its timings" {
    if (!profile.enabled) return error.SkipZigTest;
    const fixture = "ci/fixtures/parquet/full_match.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;

    // Unfiltered, filtered (two row groups skipped by statistics, one filtered, five proven to match), grouped.
    const Case = struct { filter: ?[]const u8, group_by: ?[]const u8 = null, aggregate: []const u8 };
    for ([_]Case{
        .{ .filter = null, .aggregate = "count(*) AS n, sum(x) AS sx, max(s) AS ms" },
        .{ .filter = "ts >= 500", .aggregate = "count(*) AS n, sum(x) AS sx" },
        .{ .filter = "x > 0", .group_by = "b", .aggregate = "sum(x) AS sx" },
    }) |c| {
        const p = try profile.Profiler.create(gpa, .{ .sample_interval_ns = 0 }, .{ .query = "test" });
        defer p.destroy();
        var r = try @import("test_query.zig").runQuery(.{ .gpa = gpa, .env = .empty, .io = std.testing.io }, .{
            .inputs = &.{fixture},
            .filter = c.filter,
            .aggregate = c.aggregate,
            .group_by = c.group_by,
            .parallelism = 4,
            .profiler = p,
        });
        defer r.deinit(gpa);
        p.finish();

        const counts = try checkTraceNests(gpa, p);
        try expectKinds(counts, &.{
            .query,       .open_inputs, .open_file, .footer_parse, .parse_query, .plan,      .scan,
            .scan_worker, .row_group,   .decode,    .column_chunk, .decompress,  .aggregate, .merge,
            .finalize,
        });
        if (c.filter != null) try expectKinds(counts, &.{ .filter, .prune_pages });

        const s = try profile_summary.compute(gpa, p);
        const t = r.aggregate.timings;
        // Same timestamps, so equal to the nanosecond.
        try std.testing.expectEqual(t.read_ns, s.reconcile.read_ns);
        try std.testing.expectEqual(t.parse_ns, s.reconcile.parse_ns);
        try std.testing.expectEqual(t.core.decode_ns, s.reconcile.decode_ns);
        try std.testing.expectEqual(t.core.eval_ns, s.reconcile.eval_ns);
        try std.testing.expectEqual(t.core.encode_ns, s.reconcile.agg_ns);
        try std.testing.expectEqual(t.decode_wall_ns, s.reconcile.decode_wall_ns);
        try std.testing.expectEqual(@as(u64, 8), s.prune.row_groups);
        try std.testing.expectEqual(@as(u64, r.aggregate.row_groups_pruned), s.prune.skipped);
        try std.testing.expectEqual(@as(u64, r.aggregate.row_groups_full_match), s.prune.full_match);
        if (r.aggregate.row_groups_pruned > 0) {
            try std.testing.expectEqual(@as(usize, 1), s.prune.n_reasons);
            try std.testing.expectEqualStrings("ts", p.columnName(s.prune.reasons[0].col));
        }
        // The wall shares account for every nanosecond of the query.
        var share: u64 = s.idle_ns;
        for (s.phases) |ph| share += ph.share_ns;
        try std.testing.expect(share + 16 >= s.total_ns and share <= s.total_ns + 16);
        try std.testing.expectEqual(@as(u64, 0), s.dropped);
    }
}

test "a profiled write records encode and sink spans and reconciles with its timings" {
    if (!profile.enabled) return error.SkipZigTest;
    const fixture = "ci/fixtures/parquet/full_match.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&path_buf, "{s}/out.parquet", .{tmp.path});

    for ([_][]const u8{ "x > 0", "ts >= 500" }) |filter| {
        const p = try profile.Profiler.create(gpa, .{ .sample_interval_ns = 0 }, .{});
        defer p.destroy();
        var r = try runQuery(.{ .gpa = gpa, .env = .empty, .io = std.testing.io }, .{
            .inputs = &.{fixture},
            .output = out,
            .filter = filter,
            .parallelism = 3,
            .profiler = p,
        });
        defer r.deinit(gpa);
        p.finish();
        const counts = try checkTraceNests(gpa, p);
        try expectKinds(counts, &.{
            .query, .open_inputs, .footer_parse, .parse_query, .reencode, .encode_rg, .footer_write, .sink_write,
        });
        if (std.mem.eql(u8, filter, "x > 0")) try expectKinds(counts, &.{
            .decode, .column_chunk, .filter, .project, .encode_work, .encode_job, .encode_chunk,
        });
        const s = try profile_summary.compute(gpa, p);
        const t = r.write.timings;
        try std.testing.expectEqual(t.read_ns, s.reconcile.read_ns);
        try std.testing.expectEqual(t.parse_ns, s.reconcile.parse_ns);
        try std.testing.expectEqual(t.core.decode_ns, s.reconcile.decode_ns);
        try std.testing.expectEqual(t.core.eval_ns, s.reconcile.eval_ns);
        try std.testing.expectEqual(t.core.encode_ns, s.reconcile.encode_ns);
    }
}

test "profiling stays well-formed and complete under -j N, run after run" {
    if (!profile.enabled) return error.SkipZigTest;
    const fixture = "ci/fixtures/parquet/full_match.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    for (0..50) |i| {
        const p = try profile.Profiler.create(gpa, .{ .sample_interval_ns = if (i % 2 == 0) 100_000 else 0 }, .{});
        defer p.destroy();
        var r = try @import("test_query.zig").runQuery(.{ .gpa = gpa, .env = .empty, .io = std.testing.io }, .{
            .inputs = &.{ fixture, fixture, fixture },
            .filter = "x > 0",
            .aggregate = "count(*) AS n, sum(x) AS sx, min(s) AS ms",
            .parallelism = 2 + i % 7,
            .profiler = p,
        });
        defer r.deinit(gpa);
        p.finish();
        const counts = try checkTraceNests(gpa, p);
        // One row_group span per work item, one decode per row group a work item read.
        try std.testing.expect(counts.get(.row_group) >= 24);
        try std.testing.expectEqual(counts.get(.decode), counts.get(.aggregate));
        const s = try profile_summary.compute(gpa, p);
        try std.testing.expectEqual(@as(u64, 24), s.prune.row_groups);
        try std.testing.expectEqual(r.aggregate.timings.core.decode_ns, s.reconcile.decode_ns);
        try std.testing.expectEqual(@as(u64, 0), s.dropped);
    }
}

test "a write builds the Bloom filters asked for, in re-encoded and copied row groups alike" {
    const fixture = "ci/fixtures/parquet/bloom_keys.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&path_buf, "{s}/out.parquet", .{tmp.path});

    // `id >= 2` re-encodes row group 0 (it holds id 0) and copies the rest, which carry `id` and `s` filters of their
    // own; `cat` and `x` have none anywhere. The bytes must not depend on parallelism.
    var first: ?[]u8 = null;
    defer if (first) |b| gpa.free(b);
    for ([_]usize{ 1, 4 }) |j| {
        var r = try runQuery(.{ .gpa = gpa, .env = .empty, .io = std.testing.io }, .{
            .inputs = &.{fixture},
            .output = out,
            .filter = "id >= 2",
            .parallelism = j,
            .bloom_filters = &.{ .{ .column = "cat" }, .{ .column = "X", .fpp = 0.001 } },
        });
        defer r.deinit(gpa);
        const bytes = try metadata.readFileSlice(out, gpa);
        if (first) |b| {
            defer gpa.free(bytes);
            try std.testing.expectEqualSlices(u8, b, bytes);
        } else first = bytes;
    }
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const bytes = first.?;
    const meta = try metadata.open(arena, bytes);
    const bloom = sbbf;
    var key_buf: [32]u8 = undefined;
    for (meta.row_groups.items, 0..) |rg, g| {
        const has = [_]bool{ g > 0, g > 0, true, true }; // id, s carried where copied; cat, x built everywhere
        for (rg.columns.items, has) |c, want| {
            try std.testing.expectEqual(want, c.meta_data.?.bloom_filter_offset != null);
        }
        const cat_bits = bloom.bitset(bytes[@intCast(rg.columns.items[2].meta_data.?.bloom_filter_offset.?)..]).?;
        for ([_]u8{ 'a', 'm', 'z' }) |p| {
            const v = try std.fmt.bufPrint(&key_buf, "{c}-{d}", .{ p, g });
            try std.testing.expect(bloom.Probe.init(bloom.hashBytes(v)).mightContain(cat_bits));
        }
        const x_bits = bloom.bitset(bytes[@intCast(rg.columns.items[3].meta_data.?.bloom_filter_offset.?)..]).?;
        for (0..500) |jj| {
            const id = 2 * (8 * jj + g);
            if (id < 2) continue;
            const x: f64 = @floatFromInt(id / 2);
            const xb = std.mem.toBytes(std.mem.nativeToLittle(u64, @bitCast(x)));
            try std.testing.expect(bloom.Probe.init(bloom.hashBytes(&xb)).mightContain(x_bits));
        }
    }

    // Asking for a filter on a column the output lacks, or on an aggregate, is an error.
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var diag: Diag = .{};
    try std.testing.expectError(error.UnknownColumn, runQuery(ctx, .{
        .inputs = &.{fixture},
        .output = out,
        .columns = &.{"id"},
        .bloom_filters = &.{.{ .column = "cat" }},
        .diag = &diag,
    }));
    try std.testing.expectEqualStrings("cat", diag.column.get());
    try std.testing.expectError(error.BloomFilterNeedsRows, @import("test_query.zig").runQuery(ctx, .{
        .inputs = &.{fixture},
        .aggregate = "count(*) AS n",
        .bloom_filters = &.{.{ .column = "id" }},
    }));
}

test "regression: an input with no row groups first keeps the re-encode guards of the inputs after it" {
    const dir = "ci/fixtures/parquet/";
    std.Io.Dir.cwd().access(std.testing.io, dir ++ "empty_first.parquet", .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&path_buf, "{s}/out.parquet", .{tmp.path});

    // A LIST column re-encoded drops its repetition levels: refused, as it is for the second input alone.
    try std.testing.expectError(error.NestedReencodeNotSupported, runQuery(ctx, .{
        .inputs = &.{ dir ++ "empty_first.parquet", dir ++ "empty_first_list.parquet" },
        .output = out,
        .filter = "id > 2",
    }));
    // A FLOAT16 column's footer widens to DOUBLE, so a fully matching row group is re-encoded, never copied as FLBA.
    var w = try runQuery(ctx, .{
        .inputs = &.{ dir ++ "empty_first_f16.parquet", dir ++ "float16_rows.parquet" },
        .output = out,
        .filter = "id > 2",
    });
    defer w.deinit(gpa);
    var want = try @import("test_query.zig").runQuery(ctx, .{
        .inputs = &.{dir ++ "float16_rows.parquet"},
        .aggregate = "sum(h) AS s",
        .filter = "id > 2",
    });
    defer want.deinit(gpa);
    var got = try @import("test_query.zig").runQuery(ctx, .{ .inputs = &.{out}, .aggregate = "sum(h) AS s" });
    defer got.deinit(gpa);
    try std.testing.expectEqual(want.aggregate.output.aggs[0].value.f, got.aggregate.output.aggs[0].value.f);
}

test "regression: inputs whose legacy DECIMAL scales differ are read at one scale on every path" {
    const dir = "ci/fixtures/parquet/";
    std.Io.Dir.cwd().access(std.testing.io, dir ++ "legacy_decimal_s2.parquet", .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&path_buf, "{s}/out.parquet", .{tmp.path});
    const inputs: []const []const u8 = &.{ dir ++ "legacy_decimal_s2.parquet", dir ++ "legacy_decimal_s4.parquet" };

    // 1 to 24 at scale 2, then the same unscaled integers at scale 4.
    try expectDecimalSum(ctx, .{ .inputs = inputs, .aggregate = "sum(value) AS s" }, 303_0000);
    for ([_]?[]const u8{ null, "value > 1" }, [_]i128{ 303_0000, 299_0000 }) |filter, want| {
        var w = try runQuery(ctx, .{ .inputs = inputs, .output = out, .filter = filter });
        w.deinit(gpa);
        try expectDecimalSum(ctx, .{ .inputs = &.{out}, .aggregate = "sum(value) AS s" }, want);
    }
}

fn expectDecimalSum(ctx: Context, args: @import("test_query.zig").TestQuerySpec, at_scale_4: i128) !void {
    var r = try @import("test_query.zig").runQuery(ctx, args);
    defer r.deinit(ctx.gpa);
    const sum = r.aggregate.output.aggs[0].value.dec;
    try std.testing.expectEqual(at_scale_4, sum.v);
    try std.testing.expectEqual(4, sum.spec.scale);
}

test "a byte copy writes every ColumnIndex, then every OffsetIndex, after its row groups" {
    // parquet-go reads each kind as one range from the first chunk's: an index beside its chunk breaks it.
    const dir = "ci/fixtures/parquet/";
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const in = dir ++ "filtered_records_ordered.parquet";
    std.Io.Dir.cwd().access(std.testing.io, in, .{}) catch return error.SkipZigTest;
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&path_buf, "{s}/out.parquet", .{tmp.path});
    const shapes = [_]QueryArgs{
        .{ .inputs = &.{in}, .output = out, .row_group = .{ .rows = 1 } },
        .{ .inputs = &.{in}, .output = out, .columns = &.{ "rid", "k" }, .row_group = .{ .rows = 1 } },
        .{ .inputs = &.{ in, in }, .output = out, .row_group = .{ .rows = 1 } },
    };
    for (shapes) |args| {
        var r = try runQuery(ctx, args);
        r.deinit(gpa);
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const a = arena_state.allocator();
        const got = try local_fs.readFile(a, out);
        const meta = try metadata.open(a, got);
        try std.testing.expect(meta.row_groups.items.len > 1);
        // The indexes start where the last chunk ends, in one run: every ColumnIndex column by column and row group
        // by row group, then every OffsetIndex in the same order.
        var data_end: usize = 0;
        for (meta.row_groups.items) |rg| for (rg.columns.items) |c| {
            const m = c.meta_data.?;
            const s: usize = @intCast(m.dictionary_page_offset orelse m.data_page_offset);
            data_end = @max(data_end, s + @as(usize, @intCast(m.total_compressed_size)));
        };
        var at = data_end;
        const cols = meta.row_groups.items[0].columns.items.len;
        for ([_]bool{ true, false }) |column_index| for (0..cols) |ci| for (meta.row_groups.items) |rg| {
            const c = rg.columns.items[ci];
            const off = if (column_index) c.column_index_offset else c.offset_index_offset;
            const len: ?i64 = if (column_index)
                (if (c.column_index_length) |l| l else null)
            else
                (if (c.offset_index_length) |l| l else null);
            try std.testing.expectEqual(@as(?i64, @intCast(at)), off);
            at += @intCast(len.?);
        };
        // Each OffsetIndex still names its chunk's pages.
        for (meta.row_groups.items) |rg| for (rg.columns.items) |c| {
            const io: usize = @intCast(c.offset_index_offset.?);
            var reader = thrift.Reader.init(got[io..][0..@intCast(c.offset_index_length.?)]);
            const index = try schema.OffsetIndex.read(a, &reader);
            const m = c.meta_data.?;
            const s = m.dictionary_page_offset orelse m.data_page_offset;
            for (index.page_locations.items) |pl| {
                try std.testing.expect(pl.offset >= s and pl.offset + pl.compressed_page_size <= s + m.total_compressed_size);
                var hr = thrift.Reader.init(got[@intCast(pl.offset)..]);
                _ = try schema.PageHeader.read(&hr);
            }
        };
    }
}

test "a byte-copy concatenation names the input and column whose schema differs" {
    const dir = "ci/fixtures/parquet/";
    std.Io.Dir.cwd().access(std.testing.io, dir ++ "legacy_decimal_s2.parquet", .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&path_buf, "{s}/out.parquet", .{tmp.path});
    const inputs: []const []const u8 = &.{
        dir ++ "legacy_decimal_s2.parquet",
        dir ++ "legacy_decimal_s2.parquet",
        dir ++ "decimal_precision40.parquet",
    };
    var diag: Diag = .{};
    try std.testing.expectError(error.SchemaMismatch, runQuery(ctx, .{ .inputs = inputs, .output = out, .diag = &diag }));
    try std.testing.expectEqualStrings(inputs[2], diag.input.?);
    const m = diag.detail.schema_mismatch;
    try std.testing.expectEqual(@as(usize, 2), m.file);
    try std.testing.expectEqualStrings(inputs[0], m.first_input);
    try std.testing.expect(std.mem.startsWith(u8, diag.column.get(), "value "));
    try std.testing.expectError(error.FileNotFound, local_fs.openRead(out));
}

test "a byte-copy concatenation keeps every input's chunks verbatim, aligned, its page indexes and filters carried" {
    const dir = "ci/fixtures/parquet/";
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{ "filtered_records_ordered.parquet", "bloom_keys.parquet" }) |name| {
        var in_buf: [96]u8 = undefined;
        const in = try std.fmt.bufPrint(&in_buf, "{s}{s}", .{ dir, name });
        std.Io.Dir.cwd().access(std.testing.io, in, .{}) catch return error.SkipZigTest;
        var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
        const out = try std.fmt.bufPrint(&path_buf, "{s}/{s}", .{ tmp.path, name });
        var r = try runQuery(ctx, .{ .inputs = &.{ in, in, in }, .output = out, .row_group = .{ .rows = 1 } });
        r.deinit(gpa);
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const a = arena_state.allocator();
        const src = try local_fs.readFile(a, in);
        const got = try local_fs.readFile(a, out);
        const src_meta = try metadata.open(a, src);
        const out_meta = try metadata.open(a, got);
        const n = src_meta.row_groups.items.len;
        try std.testing.expectEqual(3 * n, out_meta.row_groups.items.len);
        try std.testing.expectEqual(3 * src_meta.num_rows, out_meta.num_rows);
        var filters: usize = 0;
        var indexes: usize = 0;
        for (out_meta.row_groups.items, 0..) |out_rg, k| {
            const src_rg = src_meta.row_groups.items[k % n];
            const run = (try fastpath.rowGroupByteRange(&src_rg, src.len)).?;
            for (src_rg.columns.items, out_rg.columns.items) |sc, oc| {
                const sm = sc.meta_data.?;
                const om = oc.meta_data.?;
                const s: usize = @intCast(sm.dictionary_page_offset orelse sm.data_page_offset);
                const o: usize = @intCast(om.dictionary_page_offset orelse om.data_page_offset);
                const len: usize = @intCast(sm.total_compressed_size);
                try std.testing.expectEqualSlices(u8, src[s..][0..len], got[o..][0..len]);
                if (fastpath.alignGap(0, run.start, run.len) != null)
                    try std.testing.expectEqual(s % fastpath.share_block, o % fastpath.share_block);
                if (oc.offset_index_offset) |io| {
                    var reader = thrift.Reader.init(got[@intCast(io)..][0..@intCast(oc.offset_index_length.?)]);
                    const index = try schema.OffsetIndex.read(a, &reader);
                    for (index.page_locations.items) |pl| {
                        const at: usize = @intCast(pl.offset);
                        const size: usize = @intCast(pl.compressed_page_size);
                        try std.testing.expectEqualSlices(u8, src[at - o + s ..][0..size], got[at..][0..size]);
                    }
                    indexes += 1;
                }
                if (om.bloom_filter_offset) |bo| {
                    const bytes = got[@intCast(bo)..][0..@intCast(om.bloom_filter_length.?)];
                    try std.testing.expect(sbbf.parseHeader(bytes) != null);
                    if (sm.bloom_filter_offset) |so|
                        try std.testing.expectEqualSlices(u8, src[@intCast(so)..][0..bytes.len], bytes);
                    filters += 1;
                }
            }
        }
        try std.testing.expect(indexes + filters > 0);
    }
}

/// The answer's group rows as `v,v,...;` lines, sorted, so a test reads the same text whatever the group order.
fn sortedGroupText(gpa: std.mem.Allocator, ctx: Context, args: @import("test_query.zig").TestQuerySpec) ![]u8 {
    var r = try @import("test_query.zig").runQuery(ctx, args);
    defer r.deinit(gpa);
    var lines: std.ArrayList([]u8) = .empty;
    defer {
        for (lines.items) |l| gpa.free(l);
        lines.deinit(gpa);
    }
    for (r.aggregate.output.group_rows orelse &.{}) |row| {
        var aw: std.Io.Writer.Allocating = .init(gpa);
        errdefer aw.deinit();
        for (row) |v| {
            try writeAggValueJson(&aw.writer, v);
            try aw.writer.writeByte(',');
        }
        try lines.append(gpa, try aw.toOwnedSlice());
    }
    std.mem.sort([]u8, lines.items, {}, struct {
        fn lt(_: void, a: []u8, b: []u8) bool {
            return std.mem.lessThan(u8, a, b);
        }
    }.lt);
    var out: std.ArrayList(u8) = .empty;
    for (lines.items) |l| {
        try out.appendSlice(gpa, l);
        try out.append(gpa, ';');
    }
    return out.toOwnedSlice(gpa);
}

test "regression: grouped aggregates skip a computed argument's NULLs, coded or not" {
    const fixture = "ci/fixtures/parquet/nullable_mix.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    // a = [1, -, -, 4, -, 6], b = [10, 20, -, -, -, 60], g = 1 1 2 2 3 3; the strings s and t have NULLs likewise.
    for ([_]bool{ true, false }) |encoded| {
        const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
        const got = try sortedGroupText(gpa, ctx, .{
            .inputs = &.{fixture},
            .aggregate = "count(coalesce(a, b)) AS n, min(coalesce(a, b)) AS m, count(coalesce(s, t)) AS c, " ++
                "min(coalesce(s, t)) AS ms, count(strlen(s)) AS l",
            .group_by = "g",
            .encoded = encoded,
        });
        defer gpa.free(got);
        try std.testing.expectEqualStrings("1,2,1,2,\"q\",1,;2,1,4,1,\"y\",1,;3,1,6,1,\"z\",1,;", got);
    }
}

test "regression: arithmetic over a NULL is NULL, which aggregates skip" {
    const fixture = "ci/fixtures/parquet/nullable_mix.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    // NULLs a WHERE or FILTER leaves out are no operand: arithmetic over the rest is well defined.
    var r = try @import("test_query.zig").runQuery(ctx, .{
        .inputs = &.{fixture},
        .aggregate = "sum(i32n + 5) AS s, sum(i32n * 2) FILTER (WHERE i32n IS NOT NULL) AS f",
        .filter = "i32n IS NOT NULL",
    });
    defer r.deinit(gpa);
    try std.testing.expectEqual(@as(i128, 35), r.aggregate.output.aggs[0].value.i);
    try std.testing.expectEqual(@as(i128, 30), r.aggregate.output.aggs[1].value.i);
    var cw = try @import("test_query.zig").runQuery(ctx, .{
        .inputs = &.{fixture},
        .aggregate = "sum(CASE WHEN i32n IS NOT NULL THEN i32n + 1 ELSE 0 END) AS s",
    });
    defer cw.deinit(gpa);
    try std.testing.expectEqual(@as(i128, 19), cw.aggregate.output.aggs[0].value.i);
    // A column's NULL or a computed one's makes the row's result NULL, which sum and count skip (it was refused).
    var nulls = try @import("test_query.zig").runQuery(ctx, .{
        .inputs = &.{fixture},
        .aggregate = "sum(i32n * 2) AS s, count(i32n * 2) AS n, sum(coalesce(a, b) + 1) AS c, count(coalesce(a, b) + 1) AS m",
    });
    defer nulls.deinit(gpa);
    const want = [_]i128{ 30, 4, 35, 4 };
    for (want, nulls.aggregate.output.aggs) |w, got| try std.testing.expectEqual(w, got.value.i);
}

test "regression: an INT96 past what 64-bit nanoseconds hold reads, compares and aggregates exactly" {
    const dir = "ci/fixtures/parquet/";
    std.Io.Dir.cwd().access(std.testing.io, dir ++ "int96_year1.parquet", .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    const Want = struct { file: []const u8, aggregate: []const u8, filter: ?[]const u8 = null, values: []const i128 };
    for ([_]Want{
        // `ts` holds 0001-01-01 00:00:00.764, which wrapped to 1754-08-30, then was refused.
        .{ .file = "int96_year1.parquet", .aggregate = "min(ts) AS m, max(ts) AS x", .values = &.{
            -62135596036000000000, 9223372036000000000,
        } },
        .{ .file = "int96_year1.parquet", .aggregate = "count(*) AS n", .filter = "ts < '1700-01-01'", .values = &.{
            1,
        } },
        .{
            .file = "int96_year1.parquet",
            .aggregate = "count(*) AS n",
            .filter = "ts = -62135596036000000000",
            .values = &.{1},
        },
        // Spark's: 9999-12-31 03:00 among 2024 dates, and a day count past any calendar.
        .{ .file = "int96_from_spark.parquet", .aggregate = "min(a) AS m, max(a) AS x, count(a) AS n", .values = &.{
            -9357363680509551616000, 253402225200000000000, 5,
        } },
        .{ .file = "int96_from_spark.parquet", .aggregate = "count(*) AS n", .filter = "a > '2262-12-31'", .values = &.{
            1,
        } },
        .{
            .file = "int96_from_spark.parquet",
            .aggregate = "count(*) AS n",
            .filter = "a = -9357363680509551616000",
            .values = &.{1},
        },
        // `dt3` holds `dt2`'s seconds as nanoseconds, back to 0000-01-01: 1678 of 1971 rows wrapped.
        .{ .file = "int96_bug4903.parquet", .aggregate = "sum(dt3) AS s, min(dt3) AS m", .values = &.{
            -61265237128709000000000, -62167402800000000000,
        } },
        .{ .file = "int96_bug4903.parquet", .aggregate = "sum(dt2) AS s, min(dt2) AS m", .values = &.{
            -61265237128709, -62167402800,
        } },
    }) |w| {
        var buf: [96]u8 = undefined;
        const path = try std.fmt.bufPrint(&buf, dir ++ "{s}", .{w.file});
        var r = try @import("test_query.zig").runQuery(ctx, .{ .inputs = &.{path}, .aggregate = w.aggregate, .filter = w.filter });
        defer r.deinit(gpa);
        for (w.values, r.aggregate.output.aggs[0..w.values.len]) |want, got| {
            const v: i128 = switch (got.value) {
                .i => |x| x,
                .dec => |d| d.v,
                else => return error.TestUnexpectedResult,
            };
            try std.testing.expectEqual(want, v);
        }
    }
    // Written out, an INT96 key stays an INT64 TIMESTAMP(NANOS) where 64 bits hold it, and is refused where not.
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var obuf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&obuf, "{s}/keys.parquet", .{tmp.path});
    const y1: []const []const u8 = &.{dir ++ "int96_year1.parquet"};
    try std.testing.expectError(error.Int96OutOfRange, @import("test_query.zig").runQuery(ctx, .{
        .inputs = y1,
        .group_by = "ts",
        .aggregate = "count(*) AS n",
        .output = out,
    }));
    var written = try @import("test_query.zig").runQuery(ctx, .{
        .inputs = y1,
        .group_by = "ts",
        .aggregate = "count(*) AS n",
        .filter = "ts >= '1900-01-01' AND ts < '2262-01-01'",
        .output = out,
    });
    written.deinit(gpa);
    const bytes = try metadata.readFileSlice(out, gpa);
    defer gpa.free(bytes);
    var meta = try metadata.open(gpa, bytes);
    defer meta.deinit(gpa);
    const key = meta.schema.items[1];
    try std.testing.expectEqual(schema.Type.INT64, key.type.?);
    try std.testing.expect(key.logical_type.? == .TIMESTAMP);
}

test "regression: aggregate output writes a computed string key or min/max as STRING, a column's with its own type" {
    const escape = "ci/fixtures/parquet/json_escape.parquet"; // s: STRING, b: unannotated bytes
    std.Io.Dir.cwd().access(std.testing.io, escape, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var obuf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&obuf, "{s}/answer.parquet", .{tmp.path});
    const Want = enum { text, bytes };
    const Leaf = struct { []const u8, Want };
    // Grouped (as rows, and as the CLI's typed answer) and one-row answers: the computed strings `k` and `m` were
    // written as unannotated bytes, which DuckDB reads as BLOB.
    for ([_]struct { ?[]const u8, []const u8, bool, []const Leaf }{
        .{ "s || '!' AS k, s, b", "count(*) AS n, max(s || '?') AS m, min(b) AS lo", false, &.{
            .{ "k", .text }, .{ "s", .text }, .{ "b", .bytes }, .{ "m", .text }, .{ "lo", .bytes },
        } },
        .{ "s || '!' AS k, b", "count(*) AS n, max(s || '?') AS m", true, &.{
            .{ "k", .text }, .{ "b", .bytes }, .{ "m", .text },
        } },
        .{ null, "max(s || '?') AS m, min(b) AS lo, min(s) AS ls", false, &.{
            .{ "m", .text }, .{ "lo", .bytes }, .{ "ls", .text },
        } },
    }) |w| {
        var r = try @import("test_query.zig").runQuery(ctx, .{
            .inputs = &.{escape},
            .group_by = w[0],
            .aggregate = w[1],
            .typed_answer = w[2],
            .output = out,
        });
        r.deinit(gpa);
        const bytes = try metadata.readFileSlice(out, gpa);
        defer gpa.free(bytes);
        var meta = try metadata.open(gpa, bytes);
        defer meta.deinit(gpa);
        for (w[3]) |leaf| {
            const elem = for (meta.schema.items[1..]) |e| {
                if (std.mem.eql(u8, e.name, leaf[0])) break e;
            } else return error.TestUnexpectedResult;
            try std.testing.expectEqual(schema.Type.BYTE_ARRAY, elem.type.?);
            switch (leaf[1]) {
                .text => {
                    try std.testing.expect(elem.logical_type != null and elem.logical_type.? == .STRING);
                    try std.testing.expect(elem.converted_type == .UTF8);
                },
                .bytes => {
                    try std.testing.expect(elem.logical_type == null);
                    try std.testing.expect(elem.converted_type == null);
                },
            }
        }
    }
}

test "regression: inputs whose schema roots alone are named apart read together" {
    const dir = "ci/fixtures/parquet/";
    std.Io.Dir.cwd().access(std.testing.io, dir ++ "int96_pyarrow_root.parquet", .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    // The same column `a`, under Spark's root `spark_schema` and pyarrow's `schema`: refused as a schema mismatch.
    const both: []const []const u8 = &.{ dir ++ "int96_from_spark.parquet", dir ++ "int96_pyarrow_root.parquet" };
    var r = try @import("test_query.zig").runQuery(ctx, .{ .inputs = both, .aggregate = "count(*) AS n, count(a) AS m" });
    defer r.deinit(gpa);
    try std.testing.expectEqual(@as(i128, 8), r.aggregate.output.aggs[0].value.i);
    try std.testing.expectEqual(@as(i128, 6), r.aggregate.output.aggs[1].value.i);
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    const printed = try runPrintSink(ctx, .{ .inputs = both }, .jsonl, null, local_fs.invalidTestFd(), 0, &out.writer);
    try std.testing.expectEqual(@as(usize, 8), printed.rows);
}

test "regression: a definition level past its column's maximum fails the queries reading it" {
    const dir = "ci/fixtures/parquet/";
    std.Io.Dir.cwd().access(std.testing.io, dir ++ "def_level_past_max.parquet", .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    // `st.a` (max_def 2) holds definition level 3: its rows read as present zeros, `count(st.a)` 8.
    const def3: []const []const u8 = &.{dir ++ "def_level_past_max.parquet"};
    for ([_][]const u8{ "count(st.a) AS n", "sum(st.a) AS n" }) |agg| {
        try std.testing.expectError(error.LevelOutOfRange, @import("test_query.zig").runQuery(ctx, .{ .inputs = def3, .aggregate = agg }));
    }
}

test "regression: a dictionary-encoded INT32 or INT64 DECIMAL groups on the coded path as on the plain one" {
    const fixture = "ci/fixtures/parquet/decimal_int_dictionary.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    for ([_][]const u8{ "p4s4", "p9s2", "p18s4" }) |key| {
        for ([_]?[]const u8{ null, "id > 100" }) |filter| {
            var texts: [2][]u8 = undefined;
            for ([_]bool{ true, false }, &texts) |encoded, *t| t.* = try sortedGroupText(gpa, ctx, .{
                .inputs = &.{fixture},
                .aggregate = "count(*) AS n, sum(p9s2) AS s",
                .group_by = key,
                .filter = filter,
                .encoded = encoded,
            });
            defer for (texts) |t| gpa.free(t);
            try std.testing.expectEqualStrings(texts[1], texts[0]);
        }
    }
}

test "regression: a BYTE_ARRAY DECIMAL past 38 digits prints, or is refused for Parquet, and precision 0 is malformed" {
    const dir = "ci/fixtures/parquet/";
    std.Io.Dir.cwd().access(std.testing.io, dir ++ "decimal_precision40.parquet", .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    const p40: []const []const u8 = &.{dir ++ "decimal_precision40.parquet"};
    // Text output reads the column as a double (`initOutputAggregator`); coercing its schema to FLBA panicked.
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    const printed = try runPrintSink(ctx, .{ .inputs = p40 }, .jsonl, 3, local_fs.invalidTestFd(), 0, &out.writer);
    try std.testing.expectEqual(@as(usize, 3), printed.rows);
    var bin: std.Io.Writer.Allocating = .init(gpa);
    defer bin.deinit();
    var diag: Diag = .{};
    try std.testing.expectError(
        error.UnsupportedDecimalPrecision,
        runPrintSink(ctx, .{ .inputs = p40, .diag = &diag }, .parquet, 3, local_fs.invalidTestFd(), 0, &bin.writer),
    );
    try std.testing.expectEqualStrings("value", diag.column.get());
    try std.testing.expectError(
        error.NotParquet,
        @import("test_query.zig").runQuery(ctx, .{ .inputs = &.{dir ++ "decimal_precision0.parquet"}, .aggregate = "count(*) AS n" }),
    );
}

test "regression: a V2 page whose header miscounts its nulls reads by its levels, as other readers read it" {
    const path = "ci/fixtures/parquet/v2_num_nulls_lies.parquet";
    std.Io.Dir.cwd().access(std.testing.io, path, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    // `i64`'s first page header says 8 nulls; its levels hold 9. Writers have miscounted the field, and it was
    // refused; the levels are the answer.
    for ([_]bool{ false, true }) |fast| {
        var r = try @import("test_query.zig").runQuery(ctx, .{ .inputs = &.{path}, .aggregate = "count(i64) AS n", .fast_levels = fast });
        defer r.deinit(gpa);
        try std.testing.expectEqual(@as(i128, 271), r.aggregate.output.aggs[0].value.i);
    }
}

test "regression: a def-level run claiming bytes past its stream is refused, not read as extra NULLs" {
    const ctx: Context = .{ .gpa = std.testing.allocator, .env = .empty, .io = std.testing.io };
    // One byte of `i64`'s def stream made a bit-packed run longer than the stream, in a V2 page (42 of 271 values
    // read as NULL) and a V1 one (7), which has no null count to check.
    for ([_][]const u8{ "v2_def_run_corrupt", "v1_def_run_corrupt" }) |name| {
        var buf: [128]u8 = undefined;
        const path = try std.fmt.bufPrint(&buf, "ci/fixtures/parquet/{s}.parquet", .{name});
        std.Io.Dir.cwd().access(std.testing.io, path, .{}) catch return error.SkipZigTest;
        for ([_]bool{ false, true }) |fast| try std.testing.expectError(
            error.UnexpectedPage,
            @import("test_query.zig").runQuery(ctx, .{ .inputs = &.{path}, .aggregate = "count(i64) AS n", .fast_levels = fast }),
        );
    }
}

test "regression: a DELTA_BYTE_ARRAY value of another length than its FIXED_LEN_BYTE_ARRAY column is refused" {
    const path = "ci/fixtures/parquet/dba_flba_len6.parquet";
    std.Io.Dir.cwd().access(std.testing.io, path, .{}) catch return error.SkipZigTest;
    const ctx: Context = .{ .gpa = std.testing.allocator, .env = .empty, .io = std.testing.io };
    // One byte of `fb`'s suffix lengths makes a value 6 bytes long in an FLBA(4) column.
    try std.testing.expectError(
        error.UnexpectedPage,
        @import("test_query.zig").runQuery(ctx, .{ .inputs = &.{path}, .aggregate = "count(*) AS n", .filter = "fb != 'abcd'" }),
    );
}

test "regression: the local reader reads the file mapped, even once another is renamed over its path" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "mapped local reads");
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrintSentinel(&buf, "{s}/f.parquet", .{tmp.path}, 0);
    var obuf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const other = try std.fmt.bufPrintSentinel(&obuf, "{s}/g.parquet", .{tmp.path}, 0);
    const first = "PAR1 the file mapped PAR1";
    for ([_]local_reader.Mode{ .pread, .uring }) |mode| {
        for ([_][:0]const u8{ path, other }, [_][]const u8{ first, "PAR1 its replacement PAR1" }) |p, text| {
            const fd = try local_fs.createFile(p);
            defer local_fs.close(fd);
            try local_fs.writeAll(fd, text);
        }
        const m = try local_fs.mapFile(path);
        defer m.unmap();
        // Between the open that read the footer and the reads, as a tool replaces a file. The reader opened the path
        // again and read the replacement's bytes against the first file's footer.
        try std.testing.expectEqual(std.posix.E.SUCCESS, std.posix.errno(std.posix.system.rename(other, path)));
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const inputs = [_]scan.Input{.{ .name = path, .bytes = m.bytes, .logical_size = m.bytes.len }};
        const mmaps = [_]?local_fs.Mapped{m};
        const opened: OpenedInputs = .{
            .gpa = gpa,
            .inputs = &inputs,
            .metas = &.{},
            .meta_ready = &.{},
            .mmaps = &mmaps,
            .owned_pools = &.{},
            .s3_buffers = &.{},
        };
        var whole = [_]local_reader.Range{.{ .start = 0, .end = m.bytes.len }};
        const per_rg = [_]?[]local_reader.Range{&whole};
        const plan: LocalPlan = .{ .files = &.{&per_rg}, .planned = m.bytes.len, .total = m.bytes.len };
        var reader: ?*local_reader.Reader = null;
        defer if (reader) |rd| rd.destroy();
        const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
        const read = try planLocalReader(ctx, arena, opened, plan, .{ .mode = mode, .threads = 1 }, &reader);
        try reader.?.start();
        const gate = read[0].gate.?;
        try gate.wait(gate.ctx, 0);
        try std.testing.expectEqualStrings(first, read[0].bytes);
        gate.done(gate.ctx, 0, 1);
        try opened.intact();
    }
}

test "regression: more local inputs than the open-file limit allows still answer" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const posix = std.posix;
    if (posix.rlimit_resource == void) return error.SkipZigTest;
    const fixture = "ci/fixtures/parquet/nullable_mix.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const bytes = try metadata.readFileSlice(fixture, gpa);
    defer gpa.free(bytes);
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const n = 300;
    const paths = try arena.alloc([]const u8, n);
    for (paths, 0..) |*p, i| {
        p.* = try std.fmt.allocPrint(arena, "{s}/f{d}.parquet", .{ tmp.path, i });
        const fd = try local_fs.createFile(p.*);
        defer local_fs.close(fd);
        try local_fs.writeAll(fd, bytes);
    }
    // Each mapping held its descriptor to the query's end: past the limit the opens failed, where every file was
    // read before mappings held them. A host's limit can be this low; libzpq does not raise it.
    const before = try posix.getrlimit(.NOFILE);
    defer posix.setrlimit(.NOFILE, before) catch {};
    try posix.setrlimit(.NOFILE, .{ .cur = 64, .max = before.max });
    var one = try @import("test_query.zig").runQuery(.{ .gpa = gpa, .env = .empty, .io = std.testing.io }, .{
        .inputs = paths[0..1],
        .aggregate = "count(*) AS n",
    });
    const per_file = one.aggregate.output.aggs[0].value.i;
    one.deinit(gpa);
    for ([_][*:0]const u8{ "ZPQ_IO_PROFILE=auto", "ZPQ_IO_PROFILE=mmap" }) |line| {
        const lines = [_:null]?[*:0]const u8{line};
        const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
        var res = try @import("test_query.zig").runQuery(.{ .gpa = gpa, .env = env, .io = std.testing.io }, .{
            .inputs = paths,
            .aggregate = "count(*) AS n",
        });
        defer res.deinit(gpa);
        try std.testing.expectEqual(per_file * n, res.aggregate.output.aggs[0].value.i);
    }
}

test "regression: a UINT_8 value past 8 bits is refused, not zero-extended" {
    const path = "ci/fixtures/parquet/uint8_out_of_range.parquet";
    std.Io.Dir.cwd().access(std.testing.io, path, .{}) catch return error.SkipZigTest;
    const ctx: Context = .{ .gpa = std.testing.allocator, .env = .empty, .io = std.testing.io };
    // One `u8` value holds 52314 in its INT32: it read as that, where its 8 bits say 90.
    for ([_]?[]const u8{ null, "u8 > 0" }) |filter| try std.testing.expectError(
        error.IntOutOfRange,
        @import("test_query.zig").runQuery(ctx, .{ .inputs = &.{path}, .aggregate = "max(u8) AS m", .filter = filter }),
    );
    // The other columns of the file still read.
    var ok = try @import("test_query.zig").runQuery(ctx, .{ .inputs = &.{path}, .aggregate = "count(*) AS n, max(i32) AS m" });
    defer ok.deinit(std.testing.allocator);
}

test "regression: a FIXED_LEN_BYTE_ARRAY of length 0 is malformed, not a column of empty strings" {
    const path = "ci/fixtures/parquet/flba_length0.parquet";
    std.Io.Dir.cwd().access(std.testing.io, path, .{}) catch return error.SkipZigTest;
    const ctx: Context = .{ .gpa = std.testing.allocator, .env = .empty, .io = std.testing.io };
    // Seven FLBA(4) values whose footer says type_length 0; they read as seven "".
    try std.testing.expectError(
        error.NotParquet,
        @import("test_query.zig").runQuery(ctx, .{ .inputs = &.{path}, .aggregate = "count(*) AS n", .filter = "fb = ''" }),
    );
}

test "regression: DELTA_BYTE_ARRAY values are charged where they decode, and a row group past it streams" {
    const path = "ci/fixtures/parquet/dba_pages.parquet";
    std.Io.Dir.cwd().access(std.testing.io, path, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    // 6.6 KiB: 1500 values of 100 kB over 30 pages of 5 MB each, in a chunk whose footer says 3 MB.
    for ([_]usize{ 1, 3 }) |j| {
        // A page past the whole budget is refused wherever its values decode, and is no GROUP BY's.
        try std.testing.expectError(error.DecodeExceededBudget, @import("test_query.zig").runQuery(ctx, .{
            .inputs = &.{path},
            .aggregate = "count(*) AS n",
            .filter = "s = 'x'",
            .parallelism = j,
            .max_memory = 2 << 20,
        }));
        for ([_]usize{ 2 << 20, 8 << 20 }) |budget| {
            // count(s) reads levels alone and never builds a value: it was refused for them.
            var counted = try @import("test_query.zig").runQuery(ctx, .{
                .inputs = &.{path},
                .aggregate = "count(s) AS n",
                .parallelism = j,
                .max_memory = budget,
            });
            defer counted.deinit(gpa);
            try std.testing.expectEqual(@as(i128, 1500), counted.aggregate.output.aggs[0].value.i);
        }
        // Read whole, the chunk's pages together pass the budget; a slice at a time, slices cut by the bytes their rows
        // took, they hold a 5 MB page and a slice (it held 160 MB at 8 MiB before slices were cut by bytes): not
        // within 4 MiB, where it refuses, and within 8 MiB, charged for the pieces its decode arena handed out rather
        // than the nodes it reserved.
        const refused = @import("test_query.zig").runQuery(ctx, .{
            .inputs = &.{path},
            .aggregate = "count(*) AS n",
            .filter = "s = 'x'",
            .parallelism = j,
            .max_memory = 4 << 20,
        });
        if (refused) |r| {
            var rr = r;
            rr.deinit(gpa);
            return error.TestUnexpectedResult;
        } else |e| try std.testing.expect(e == error.ExceededMemoryBudget or e == error.DecodeExceededBudget);
        for ([_]usize{ 8 << 20, 32 << 20 }) |budget| {
            var res = try @import("test_query.zig").runQuery(ctx, .{
                .inputs = &.{path},
                .aggregate = "count(*) AS n",
                .filter = "s = 'x'",
                .parallelism = j,
                .max_memory = budget,
            });
            defer res.deinit(gpa);
            try std.testing.expectEqual(@as(i128, 0), res.aggregate.output.aggs[0].value.i);
        }
    }
    // Printed rows decode the same values, and took no budget at all.
    for ([_]usize{ 2 << 20, 64 << 20 }) |budget| {
        var out: std.Io.Writer.Allocating = .init(gpa);
        defer out.deinit();
        const print_args: QueryArgs = .{ .inputs = &.{path}, .filter = "s = 'x'", .max_memory = budget };
        const printed = runPrintSink(ctx, print_args, .jsonl, null, local_fs.invalidTestFd(), 0, &out.writer);
        if (budget == 2 << 20) try std.testing.expectError(error.DecodeExceededBudget, printed) else {
            try std.testing.expectEqual(@as(usize, 0), (try printed).rows);
        }
    }
}

test "regression: a write recompressing a page past its chunk refuses it, as a read does" {
    const path = "ci/fixtures/parquet/page_bomb.parquet";
    std.Io.Dir.cwd().access(std.testing.io, path, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&buf, "{s}/out.parquet", .{tmp.path});
    // Its one page claims 1 GiB in a chunk the footer gives 32 KiB: the byte copy decompressed it whole to recompress
    // it, at any budget, serially or a page per worker.
    for ([_]schema.CompressionCodec{ .SNAPPY, .UNCOMPRESSED }) |codec| for ([_]usize{ 1, 3 }) |j| {
        try std.testing.expectError(error.PageLargerThanChunk, runQuery(ctx, .{
            .inputs = &.{path},
            .output = out,
            .codec = codec,
            .parallelism = j,
            .max_memory = 16 << 20,
        }));
    };
}

test "regression: a page inflating past its chunk, or values expanding past the budget, are refused" {
    const dir = "ci/fixtures/parquet/";
    std.Io.Dir.cwd().access(std.testing.io, dir ++ "page_bomb.parquet", .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    // A 32 KiB file whose footer says one row and 32 KiB; its one page inflates to 1 GiB.
    var diag: Diag = .{};
    try std.testing.expectError(error.PageLargerThanChunk, @import("test_query.zig").runQuery(ctx, .{
        .inputs = &.{dir ++ "page_bomb.parquet"},
        .aggregate = "count(*) AS n",
        .filter = "x = 1",
        .max_memory = 16 << 20,
        .diag = &diag,
    }));
    // 442 bytes of DELTA_BYTE_ARRAY: 60 values of 100 kB, each its predecessor as a prefix.
    const dba: []const []const u8 = &.{dir ++ "dba_expand.parquet"};
    try std.testing.expectError(error.DecodeExceededBudget, @import("test_query.zig").runQuery(ctx, .{
        .inputs = dba,
        .aggregate = "count(*) AS n",
        .filter = "s = 'x'",
        .max_memory = 1 << 20,
    }));
    var r = try @import("test_query.zig").runQuery(ctx, .{ .inputs = dba, .aggregate = "count(*) AS n", .filter = "s = 'x'" });
    defer r.deinit(gpa);
    try std.testing.expectEqual(@as(i128, 0), r.aggregate.output.aggs[0].value.i);
}

test "every write path records a row group's uncompressed bytes as its total_byte_size" {
    const fixture = "ci/fixtures/parquet/bloom_keys.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&path_buf, "{s}/out.parquet", .{tmp.path});
    const Case = struct {
        filter: ?[]const u8 = null,
        columns: ?[]const []const u8 = null,
        codec: ?schema.CompressionCodec = null,
    };
    // A filter re-encodes row group 0 and copies the rest whole; --columns copies chunks one by one; --codec
    // recompresses pages. The snappy fixture compresses, so the uncompressed and compressed sums differ everywhere.
    const cases = [_]Case{
        .{ .filter = "id >= 2" },
        .{ .columns = &.{ "id", "x" } },
        .{ .codec = .ZSTD },
        .{ .filter = "id >= 2", .columns = &.{ "x", "cat" } },
    };
    for (cases) |c| {
        var r = try runQuery(.{ .gpa = gpa, .env = .empty, .io = std.testing.io }, .{
            .inputs = &.{fixture},
            .output = out,
            .filter = c.filter,
            .columns = c.columns,
            .codec = c.codec,
        });
        defer r.deinit(gpa);
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const bytes = try metadata.readFileSlice(out, arena_state.allocator());
        const meta = try metadata.open(arena_state.allocator(), bytes);
        try std.testing.expect(meta.row_groups.items.len > 0);
        for (meta.row_groups.items) |rg| {
            var compressed: i64 = 0;
            for (rg.columns.items) |col| compressed += col.meta_data.?.total_compressed_size;
            try std.testing.expectEqual(fastpath.uncompressedBytes(rg.columns.items), rg.total_byte_size);
            try std.testing.expect(rg.total_byte_size != compressed);
        }
    }
}

test "a join whose group-join the budget refuses frees what it allocated, request after request" {
    // Review R5 (zpq-060/REVIEW-joins.md): the refusal came partway through the group-join's arrays and kept the rest.
    const fact = "ci/fixtures/parquet/full_match.parquet"; // 1600 rows, `ts` unique
    std.Io.Dir.cwd().access(std.testing.io, fact, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const sql_parser = @import("../core/expr/sql_parser.zig");
    const engine_join = @import("join.zig");
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    try std.Io.Dir.cwd().copyFile(fact, tmp.dir, "dim.parquet", std.testing.io, .{});
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const dim = try std.fmt.bufPrint(&path_buf, "{s}/dim.parquet", .{tmp.path});
    // 100 sums over 1600 slots: the build fits half a megabyte, the group-join's slots do not.
    var sql: std.ArrayList(u8) = .empty;
    defer sql.deinit(gpa);
    try sql.appendSlice(gpa, "SELECT f.ts");
    for (0..100) |i| try sql.print(gpa, ", sum(f.b * {d}) AS s{d}", .{ i + 1, i });
    try sql.print(gpa, " FROM '{s}' f JOIN '{s}' d ON f.ts = d.ts GROUP BY f.ts", .{ fact, dim });
    for (0..8) |_| {
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        var schemas: engine_join.LocalSchemas = .{ .arena = arena };
        defer schemas.deinit();
        const pq = (try sql_parser.parseSqlJoinPlan(arena, sql.items, .{ .ctx = &schemas, .footer = engine_join.LocalSchemas.footer })).?;
        try std.testing.expectError(error.JoinBuildExceedsBudget, @import("test_query.zig").runQuery(.{ .gpa = gpa, .env = .empty, .io = std.testing.io }, .{
            .inputs = &.{fact},
            .plan_source = try @import("meaning_plan.zig").sqlSource(arena, pq.syntax.?, pq.result_order),
            .aggregate = pq.aggregate_str,
            .filter = pq.filter_str,
            .group_by = pq.group_by_str,
            .select = pq.select_str,
            .select_cols = pq.select_cols,
            .result_order = pq.result_order,
            .parallelism = 1,
            .max_memory = 512 * 1024,
            .max_memory_explicit = 512 * 1024,
        }));
    }
}

/// A join's probe bound through the plan cache as the engine binds it: the join prepared on a ledger, the probe's
/// footer extended with the build's columns. What `engine/aggregate.zig` does before a scan.
fn boundJoin(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    sql: []const u8,
    fact: []const u8,
    ledger: *@import("../core/memory.zig").SharedBudget,
    cache: *@import("bound_plan.zig").Cache,
) !struct { prepared: *@import("join.zig").Prepared, query: *const @import("bound_plan.zig").Query } {
    const sql_parser = @import("../core/expr/sql_parser.zig");
    const engine_join = @import("join.zig");
    var schemas: engine_join.LocalSchemas = .{ .arena = arena };
    defer schemas.deinit();
    const pq = (try sql_parser.parseSqlJoinPlan(arena, sql, .{
        .ctx = &schemas,
        .footer = engine_join.LocalSchemas.footer,
    })).?;
    const args: engine_types.QueryArgs = .{
        .inputs = &.{fact},
        .plan_source = try @import("meaning_plan.zig").sqlSource(arena, pq.syntax.?, pq.result_order),
        .filter = pq.filter_str,
        .select = pq.select_str,
        .select_cols = pq.select_cols,
        .result_order = pq.result_order,
        .parallelism = 1,
        .trust_stats = true,
    };
    const p = (try engine_join.prepare(.{ .gpa = gpa, .env = .empty, .io = std.testing.io }, arena, args, ledger)).?;
    errdefer p.release();
    const bytes = try metadata.readFileSlice(fact, arena);
    var meta = try metadata.open(arena, bytes);
    try p.extend(arena, &meta);
    const query = try cache.get(p.source(args.plan_source.?), arena, &meta, null, .{
        .trust_stats = true,
        .nested_output = false,
    });
    return .{ .prepared = p, .query = query };
}

test "a hashed join build answers and refuses alike whether its probes read its Bloom filter or not" {
    // `(ts, n)` spans 1600 x 4795 values for 1600 unique keys: too sparse for the dense map, so the build hashes.
    const fact = "ci/fixtures/parquet/full_match.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fact, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const sql_parser = @import("../core/expr/sql_parser.zig");
    const engine_join = @import("join.zig");
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    try std.Io.Dir.cwd().copyFile(fact, tmp.dir, "dim.parquet", std.testing.io, .{});
    var dim_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const dim = try std.fmt.bufPrint(&dim_buf, "{s}/dim.parquet", .{tmp.path});
    var out_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&out_buf, "{s}/out.parquet", .{tmp.path});
    // Unordered, the group-join emits its groups in slot order: a build that changed structure would show.
    var sql_buf: [1024]u8 = undefined;
    const sql = try std.fmt.bufPrint(&sql_buf, "SELECT f.ts, sum(f.b) AS s FROM '{s}' f JOIN '{s}' d " ++
        "ON f.ts = d.ts AND f.n = d.n GROUP BY f.ts", .{ fact, dim });
    const modes = [_]?[*:0]const u8{ null, "ZPQ_JOIN_BLOOM=0", "ZPQ_JOIN_BLOOM=1" };
    var answered: usize = 0;
    var refused: usize = 0;
    var budget: usize = 16 << 10;
    while (budget <= 4 << 20) : (budget += budget / 2) {
        var first: ?[]u8 = null;
        defer if (first) |b| gpa.free(b);
        var first_err: ?anyerror = null;
        for (modes, 0..) |mode, mi| {
            var arena_state = std.heap.ArenaAllocator.init(gpa);
            defer arena_state.deinit();
            const arena = arena_state.allocator();
            var schemas: engine_join.LocalSchemas = .{ .arena = arena };
            defer schemas.deinit();
            const pq = (try sql_parser.parseSqlJoinPlan(arena, sql, .{ .ctx = &schemas, .footer = engine_join.LocalSchemas.footer })).?;
            const lines = [_:null]?[*:0]const u8{mode};
            const env: std.process.Environ = if (mode == null) .empty else .{ .block = .{ .slice = &lines } };
            std.Io.Dir.cwd().deleteFile(std.testing.io, out) catch {};
            var got: ?[]u8 = null;
            var got_err: ?anyerror = null;
            if (@import("test_query.zig").runQuery(.{ .gpa = gpa, .env = env, .io = std.testing.io }, .{
                .inputs = &.{fact},
                .output = out,
                .plan_source = try @import("meaning_plan.zig").sqlSource(arena, pq.syntax.?, pq.result_order),
                .aggregate = pq.aggregate_str,
                .filter = pq.filter_str,
                .group_by = pq.group_by_str,
                .select = pq.select_str,
                .select_cols = pq.select_cols,
                .result_order = pq.result_order,
                .parallelism = 1,
                .max_memory = budget,
                .max_memory_explicit = budget,
            })) |r| {
                var done = r;
                done.deinit(gpa);
                got = try metadata.readFileSlice(out, gpa);
            } else |err| got_err = err;
            if (mi == 0) {
                first = got;
                first_err = got_err;
                if (got_err == null) answered += 1 else refused += 1;
                continue;
            }
            defer if (got) |b| gpa.free(b);
            try std.testing.expectEqual(first_err, got_err);
            if (first) |b| try std.testing.expectEqualSlices(u8, b, got.?);
        }
    }
    try std.testing.expect(answered > 0 and refused > 0);
}

/// A heap over one fixed buffer, where `resize` grows the newest block in place (as a general-purpose heap does when
/// nothing follows a block) unless `grows` is off. An arena over it that is allowed to grow its blocks sizes the
/// next one by what grew, so the two heaps draw differently wherever the allocator above lets them.
const GrowPolicy = struct {
    fixed: std.heap.FixedBufferAllocator,
    grows: bool,

    fn allocator(s: *GrowPolicy) std.mem.Allocator {
        return .{ .ptr = s, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const s: *GrowPolicy = @ptrCast(@alignCast(ctx));
        return s.fixed.allocator().rawAlloc(len, alignment, ret);
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const s: *GrowPolicy = @ptrCast(@alignCast(ctx));
        return s.grows and s.fixed.allocator().rawResize(memory, alignment, new_len, ret);
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const s: *GrowPolicy = @ptrCast(@alignCast(ctx));
        return s.fixed.allocator().rawRemap(memory, alignment, new_len, ret);
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const s: *GrowPolicy = @ptrCast(@alignCast(ctx));
        s.fixed.allocator().rawFree(memory, alignment, ret);
    }
};

test "a join build's refusals do not depend on whether its heap can grow a block in place" {
    const fact = "ci/fixtures/parquet/full_match.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fact, .{}) catch return error.SkipZigTest;
    const sql_parser = @import("../core/expr/sql_parser.zig");
    const engine_join = @import("join.zig");
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    try std.Io.Dir.cwd().copyFile(fact, tmp.dir, "dim.parquet", std.testing.io, .{});
    var dim_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const dim = try std.fmt.bufPrint(&dim_buf, "{s}/dim.parquet", .{tmp.path});
    var out_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const out = try std.fmt.bufPrint(&out_buf, "{s}/out.parquet", .{tmp.path});
    var sql_buf: [1024]u8 = undefined;
    const sql = try std.fmt.bufPrint(&sql_buf, "SELECT f.ts, sum(f.b) AS s FROM '{s}' f JOIN '{s}' d " ++
        "ON f.ts = d.ts AND f.n = d.n GROUP BY f.ts", .{ fact, dim });
    // The heaps' memory is one buffer each, so the runs also leave no leak for the testing allocator to find; the
    // sibling Bloom test holds that.
    const buffer = try std.heap.page_allocator.alloc(u8, 64 << 20);
    defer std.heap.page_allocator.free(buffer);
    var answered: usize = 0;
    var refused: usize = 0;
    var budget: usize = 16 << 10;
    while (budget <= 4 << 20) : (budget += budget / 16) {
        var outcome: [2]?anyerror = undefined;
        for (&outcome, [_]bool{ true, false }) |*got, grows| {
            var policy: GrowPolicy = .{ .fixed = .init(buffer), .grows = grows };
            const gpa = policy.allocator();
            var arena_state = std.heap.ArenaAllocator.init(gpa);
            defer arena_state.deinit();
            const arena = arena_state.allocator();
            var schemas: engine_join.LocalSchemas = .{ .arena = arena };
            defer schemas.deinit();
            const pq = (try sql_parser.parseSqlJoinPlan(arena, sql, .{ .ctx = &schemas, .footer = engine_join.LocalSchemas.footer })).?;
            std.Io.Dir.cwd().deleteFile(std.testing.io, out) catch {};
            got.* = null;
            if (@import("test_query.zig").runQuery(.{ .gpa = gpa, .env = .empty, .io = std.testing.io }, .{
                .inputs = &.{fact},
                .output = out,
                .plan_source = try @import("meaning_plan.zig").sqlSource(arena, pq.syntax.?, pq.result_order),
                .aggregate = pq.aggregate_str,
                .filter = pq.filter_str,
                .group_by = pq.group_by_str,
                .select = pq.select_str,
                .select_cols = pq.select_cols,
                .result_order = pq.result_order,
                .parallelism = 1,
                .max_memory = budget,
                .max_memory_explicit = budget,
            })) |r| {
                var done = r;
                done.deinit(gpa);
            } else |err| got.* = err;
        }
        try std.testing.expectEqual(outcome[0], outcome[1]);
        if (outcome[0] == null) answered += 1 else refused += 1;
    }
    try std.testing.expect(answered > 0 and refused > 0);
}

test "a join's program is built from its final trees: trust, fetches and the group-join's copied calls" {
    const fact = "ci/fixtures/parquet/full_match.parquet"; // `ts` unique, `b` INT32, `n` INT64
    std.Io.Dir.cwd().access(std.testing.io, fact, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const memory = @import("../core/memory.zig");
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    try std.Io.Dir.cwd().copyFile(fact, tmp.dir, "dim.parquet", std.testing.io, .{});
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const dim = try std.fmt.bufPrint(&path_buf, "{s}/dim.parquet", .{tmp.path});

    // A group-join: the plan cache binds with `--trust-stats`, and the group-join copies the calls' arguments.
    {
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const sql = try std.fmt.allocPrint(arena, "SELECT f.ts, sum(f.b * 2) AS s FROM '{s}' f JOIN '{s}' d " ++
            "ON f.ts = d.ts WHERE f.b > 3 GROUP BY f.ts", .{ fact, dim });
        var ledger: memory.SharedBudget = .{ .limit = 1 << 28 };
        var cache: @import("bound_plan.zig").Cache = .{ .ledger = &ledger };
        const got = try boundJoin(gpa, arena, sql, fact, &ledger, &cache);
        defer got.prepared.release();
        const bound = got.query.aggregate;
        const tied = bound.calls[0].arg.?.ref() orelse return error.TestUnexpectedResult;
        const group = got.prepared.main.join.group orelse return error.TestUnexpectedResult;
        // The copy the group-join keeps is tied to the same node of the same program as the call it copied.
        const copied = group.calls[0].arg.?.ref() orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(tied.program, copied.program);
        try std.testing.expectEqual(tied.node, copied.node);
        // The program holds the predicate as the trust rewrite made it, not as the probe first bound it.
        var leaves: usize = 0;
        for (tied.program.nodes) |n| if (n.tag == .pred_leaf) switch (tied.program.attrs[n.aux].leaf) {
            .int32 => |l| {
                try std.testing.expect(l.trust_stats);
                leaves += 1;
            },
            else => {},
        };
        try std.testing.expectEqual(@as(usize, 1), leaves);
        // The cache left it alone: one program, built by the join, and nothing for the cache to give back.
        try std.testing.expectEqual(@as(usize, 0), cache.held);
        try std.testing.expect(ledger.used.load(.monotonic) >= tied.program.charged);
    }
    // Not a group-join (an aggregate with a FILTER): the keys carry their fetches, and the program holds each key as
    // the query finally has it.
    {
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const sql = try std.fmt.allocPrint(arena, "SELECT f.ts, d.n AS dn, sum(f.b * 2) FILTER (WHERE f.b > 5) AS s " ++
            "FROM '{s}' f JOIN '{s}' d ON f.ts = d.ts WHERE f.b > 3 GROUP BY f.ts, d.n", .{ fact, dim });
        var ledger: memory.SharedBudget = .{ .limit = 1 << 28 };
        var cache: @import("bound_plan.zig").Cache = .{ .ledger = &ledger };
        const got = try boundJoin(gpa, arena, sql, fact, &ledger, &cache);
        defer got.prepared.release();
        try std.testing.expect(got.prepared.main.join.group == null);
        const bound = got.query.aggregate;
        const tied = bound.calls[0].arg.?.ref() orelse return error.TestUnexpectedResult;
        var fetched: usize = 0;
        for (bound.keys.?, 0..) |key, i| {
            var node: ?u32 = null;
            for (tied.program.roots) |r| if (r.kind == .key and r.index == i) {
                node = r.node;
            };
            const held = tied.program.attrs[tied.program.nodes[node.?].aux].col;
            try std.testing.expect(std.meta.eql(key.col_ref, held));
            if (key.col_ref.fetch != null) fetched += 1;
        }
        // The fetch is what makes the second key read from the first: it was in the program the moment it was built.
        try std.testing.expect(fetched > 0);
    }
}

test "concurrent builds the budget refuses at any point free what they allocated" {
    // Two dimensions build at once (`engine/join.zig` `Task`), each part's keys and codes outside its arena
    // (`join/lookup.zig` `Part.freeLarge`): a budget that runs out anywhere in either build leaks nothing.
    // The probe shares no column name with the dimensions, two copies of a 1600-row file its `v` matches.
    const fact = "ci/fixtures/parquet/census_heavy.parquet"; // 8000 rows: h, g, v
    const dim_src = "ci/fixtures/parquet/full_match.parquet"; // `ts` unique, 0..1599
    std.Io.Dir.cwd().access(std.testing.io, fact, .{}) catch return error.SkipZigTest;
    std.Io.Dir.cwd().access(std.testing.io, dim_src, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const sql_parser = @import("../core/expr/sql_parser.zig");
    const engine_join = @import("join.zig");
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    try std.Io.Dir.cwd().copyFile(dim_src, tmp.dir, "dim.parquet", std.testing.io, .{});
    try std.Io.Dir.cwd().copyFile(dim_src, tmp.dir, "dim2.parquet", std.testing.io, .{});
    var path_buf: [2][std.Io.Dir.max_path_bytes]u8 = undefined;
    const dim = try std.fmt.bufPrint(&path_buf[0], "{s}/dim.parquet", .{tmp.path});
    const dim2 = try std.fmt.bufPrint(&path_buf[1], "{s}/dim2.parquet", .{tmp.path});
    var sql: std.ArrayList(u8) = .empty;
    defer sql.deinit(gpa);
    try sql.print(gpa, "SELECT d.s, sum(e.x) AS sx, count(*) AS n FROM '{s}' c JOIN '{s}' d ON c.v = d.ts " ++
        "JOIN '{s}' e ON c.v = e.ts GROUP BY d.s", .{ fact, dim, dim2 });
    var answered = false;
    var refused = false;
    for ([_]usize{ 1, 4 }) |jobs| for ([_]usize{ 4, 16, 32, 64, 128, 256, 1024, 8192 }) |kib| {
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        var schemas: engine_join.LocalSchemas = .{ .arena = arena };
        defer schemas.deinit();
        const pq = (try sql_parser.parseSqlJoinPlan(arena, sql.items, .{ .ctx = &schemas, .footer = engine_join.LocalSchemas.footer })).?;
        var r = @import("test_query.zig").runQuery(.{ .gpa = gpa, .env = .empty, .io = std.testing.io }, .{
            .inputs = &.{fact},
            .plan_source = try @import("meaning_plan.zig").sqlSource(arena, pq.syntax.?, pq.result_order),
            .aggregate = pq.aggregate_str,
            .filter = pq.filter_str,
            .group_by = pq.group_by_str,
            .select = pq.select_str,
            .select_cols = pq.select_cols,
            .result_order = pq.result_order,
            .parallelism = jobs,
            .max_memory = kib * 1024,
            .max_memory_explicit = kib * 1024,
        }) catch |err| switch (err) {
            error.JoinBuildExceedsBudget, error.ExceededMemoryBudget, error.DecodeExceededBudget => {
                refused = true;
                continue;
            },
            else => return err,
        };
        r.deinit(gpa);
        answered = true;
    };
    // The sweep reaches both sides of the budget.
    try std.testing.expect(answered and refused);
}

test "a group-join whose scan fails leaks nothing, request after request" {
    // Beside review R10's deterministic case (`join/lookup.zig`): a failed row group 0 and the later row groups' folds
    // at several job counts. The decode error's replay resets the group-join, so this does not force R10's ordering.
    const fact = "ci/fixtures/parquet/full_match.parquet"; // 8 row groups, `ts` unique
    std.Io.Dir.cwd().access(std.testing.io, fact, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const sql_parser = @import("../core/expr/sql_parser.zig");
    const engine_join = @import("join.zig");
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    try std.Io.Dir.cwd().copyFile(fact, tmp.dir, "dim.parquet", std.testing.io, .{});
    // The probe: the same file with row group 0's first page of `b` unreadable.
    {
        const bytes = try metadata.readFileSlice(fact, gpa);
        defer gpa.free(bytes);
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const meta = try metadata.open(arena_state.allocator(), bytes);
        const b = try metadata.resolveColumn(&meta, "b");
        const at: usize = @intCast(meta.row_groups.items[0].columns.items[b].meta_data.?.data_page_offset);
        @memset(bytes[at..][0..16], 0xff);
        try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "fact.parquet", .data = bytes });
    }
    var path_buf: [2][std.Io.Dir.max_path_bytes]u8 = undefined;
    const probe = try std.fmt.bufPrint(&path_buf[0], "{s}/fact.parquet", .{tmp.path});
    const dim = try std.fmt.bufPrint(&path_buf[1], "{s}/dim.parquet", .{tmp.path});
    const sql = try std.fmt.allocPrint(gpa, "SELECT f.ts, sum(f.b) AS s, count(*) AS n FROM '{s}' f JOIN '{s}' d ON f.ts = d.ts GROUP BY f.ts", .{ probe, dim });
    defer gpa.free(sql);
    for ([_]usize{ 1, 4, 8, 8, 8, 8 }) |jobs| {
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        var schemas: engine_join.LocalSchemas = .{ .arena = arena };
        defer schemas.deinit();
        const pq = (try sql_parser.parseSqlJoinPlan(arena, sql, .{ .ctx = &schemas, .footer = engine_join.LocalSchemas.footer })).?;
        if (@import("test_query.zig").runQuery(.{ .gpa = gpa, .env = .empty, .io = std.testing.io }, .{
            .inputs = &.{probe},
            .plan_source = try @import("meaning_plan.zig").sqlSource(arena, pq.syntax.?, pq.result_order),
            .aggregate = pq.aggregate_str,
            .filter = pq.filter_str,
            .group_by = pq.group_by_str,
            .select = pq.select_str,
            .select_cols = pq.select_cols,
            .result_order = pq.result_order,
            .parallelism = jobs,
        })) |r| {
            var result = r;
            result.deinit(gpa);
            return error.TestExpectedError;
        } else |_| {}
    }
}

test "a streamed string the fold also reads is kept by the first pass and replayed by the second, the answer unchanged" {
    const fixture = "ci/fixtures/parquet/count_certificate_plain.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const slice_reader = @import("../core/consumer/slice_reader.zig");
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    // `v > ...` completes first, so `s` is deferred and read only at its survivors; min(s) and max(s) read it bare, so
    // the plan reads it in a first pass and a second. With strlen(s) the use is not bare, and the string reads whole.
    const Case = struct { like: []const u8, replays: bool, overflows: bool };
    for ([_]Case{
        .{ .like = "%7777%", .replays = true, .overflows = false }, // a few rows: kept, replayed
        .{ .like = "%1%", .replays = false, .overflows = true }, // a third of them: over the cap, read again
    }) |case| {
        var filter_buf: [96]u8 = undefined;
        const filter = try std.fmt.bufPrint(&filter_buf, "v > -100000 AND s LIKE '{s}'", .{case.like});
        const replays_before = slice_reader.test_replays.load(.monotonic);
        const overflows_before = slice_reader.test_overflows.load(.monotonic);
        const fused = try sortedGroupText(gpa, ctx, .{
            .inputs = &.{fixture},
            .filter = filter,
            .aggregate = "min(s) AS lo, max(s) AS hi, count(*) AS c",
            .group_by = "f",
            .parallelism = 1,
        });
        defer gpa.free(fused);
        try std.testing.expectEqual(case.replays, slice_reader.test_replays.load(.monotonic) != replays_before);
        // One worker: its first row group hits the cap, and its later groups read the string whole.
        try std.testing.expectEqual(
            @as(usize, @intFromBool(case.overflows)),
            slice_reader.test_overflows.load(.monotonic) - overflows_before,
        );
        const replays_mid = slice_reader.test_replays.load(.monotonic);
        const overflows_mid = slice_reader.test_overflows.load(.monotonic);
        const whole = try sortedGroupText(gpa, ctx, .{
            .inputs = &.{fixture},
            .filter = filter,
            .aggregate = "min(s) AS lo, max(s) AS hi, count(*) AS c, sum(strlen(s)) AS l",
            .group_by = "f",
            .parallelism = 1,
        });
        defer gpa.free(whole);
        // A use that is not the bare value leaves the string to the whole-row-group decode: nothing kept, nothing
        // replayed.
        try std.testing.expectEqual(replays_mid, slice_reader.test_replays.load(.monotonic));
        try std.testing.expectEqual(overflows_mid, slice_reader.test_overflows.load(.monotonic));
        // Each group row of `whole` is `lo,hi,c,l,`: without its last field it is a row of `fused`.
        var want: std.ArrayList(u8) = .empty;
        defer want.deinit(gpa);
        var rows = std.mem.splitScalar(u8, whole, ';');
        while (rows.next()) |row| {
            if (row.len == 0) continue;
            const body = row[0 .. row.len - 1];
            try want.appendSlice(gpa, body[0 .. std.mem.lastIndexOfScalar(u8, body, ',').? + 1]);
            try want.append(gpa, ';');
        }
        try std.testing.expect(fused.len > 0);
        try std.testing.expectEqualStrings(want.items, fused);
    }
}

test "a LIKE the empty string satisfies does not blank the rows it rejects" {
    const fixture = "ci/fixtures/parquet/count_certificate_plain.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    // `s` holds no empty string. A rejected value left as "" would be accepted again by `LIKE ''`, which the filter
    // re-evaluates; the filter-only string and the one min(s) also reads must both answer no rows.
    for ([_][]const u8{ "count(*) AS c", "min(s) AS lo, count(*) AS c" }) |aggregate| {
        const got = try sortedGroupText(gpa, ctx, .{
            .inputs = &.{fixture},
            .filter = "f >= 0 AND s LIKE ''",
            .aggregate = aggregate,
            .group_by = "f",
            .parallelism = 1,
        });
        defer gpa.free(got);
        try std.testing.expectEqualStrings("", got);
    }
    // Same invariant for `s = ''`: rejected rows left blank must not match `= ''`.
    for ([_][]const u8{ "count(*) AS c", "min(s) AS lo, count(*) AS c" }) |aggregate| {
        const got = try sortedGroupText(gpa, ctx, .{
            .inputs = &.{fixture},
            .filter = "f >= 0 AND s = ''",
            .aggregate = aggregate,
            .group_by = "f",
            .parallelism = 1,
        });
        defer gpa.free(got);
        try std.testing.expectEqualStrings("", got);
    }
}

test "exact string equality prefilters streamed strings and replays shared matches unchanged" {
    const fixture = "ci/fixtures/parquet/fusion_ilike.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const slice_reader = @import("../core/consumer/slice_reader.zig");
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    // Filter-only exact equality on a PLAIN string column, plus shared-fold exact equality (replayed from first pass),
    // and empty-string exact equality (which must keep actual '' rows and never accept blanked non-matching rows).
    const eq_only = try sortedGroupText(gpa, ctx, .{
        .inputs = &.{fixture},
        .filter = "s = 'Alpha'",
        .aggregate = "count(*) AS n",
        .group_by = "v",
        .parallelism = 1,
    });
    defer gpa.free(eq_only);
    const replays_before = slice_reader.test_replays.load(.monotonic);
    const eq_shared = try sortedGroupText(gpa, ctx, .{
        .inputs = &.{fixture},
        .filter = "v > -100000 AND s = 'Alpha'",
        .aggregate = "min(s) AS lo, count(*) AS n",
        .group_by = "v",
        .parallelism = 1,
    });
    defer gpa.free(eq_shared);
    try std.testing.expect(slice_reader.test_replays.load(.monotonic) != replays_before);
    const eq_whole = try sortedGroupText(gpa, ctx, .{
        .inputs = &.{fixture},
        .filter = "v > -100000 AND s = 'Alpha'",
        .aggregate = "min(s) AS lo, count(*) AS n, sum(strlen(s)) AS l",
        .group_by = "v",
        .parallelism = 1,
    });
    defer gpa.free(eq_whole);
    var want: std.ArrayList(u8) = .empty;
    defer want.deinit(gpa);
    var rows = std.mem.splitScalar(u8, eq_whole, ';');
    while (rows.next()) |row| {
        if (row.len == 0) continue;
        const body = row[0 .. row.len - 1];
        try want.appendSlice(gpa, body[0 .. std.mem.lastIndexOfScalar(u8, body, ',').? + 1]);
        try want.append(gpa, ';');
    }
    try std.testing.expect(eq_only.len > 0);
    try std.testing.expectEqualStrings(want.items, eq_shared);
    // `s = ''` matches only the actual empty-string rows in `fusion_ilike`, matching the non-fused `strlen(s)` path.
    const empty_only = try sortedGroupText(gpa, ctx, .{
        .inputs = &.{fixture},
        .filter = "s = ''",
        .aggregate = "count(*) AS n",
        .group_by = "v",
        .parallelism = 1,
    });
    defer gpa.free(empty_only);
    const empty_ref_full = try sortedGroupText(gpa, ctx, .{
        .inputs = &.{fixture},
        .filter = "s = ''",
        .aggregate = "count(*) AS n, sum(strlen(s)) AS l",
        .group_by = "v",
        .parallelism = 1,
    });
    defer gpa.free(empty_ref_full);
    var empty_ref: std.ArrayList(u8) = .empty;
    defer empty_ref.deinit(gpa);
    var erows = std.mem.splitScalar(u8, empty_ref_full, ';');
    while (erows.next()) |row| {
        if (row.len == 0) continue;
        const body = row[0 .. row.len - 1];
        try empty_ref.appendSlice(gpa, body[0 .. std.mem.lastIndexOfScalar(u8, body, ',').? + 1]);
        try empty_ref.append(gpa, ';');
    }
    try std.testing.expect(empty_only.len > 0);
    try std.testing.expectEqualStrings(empty_ref.items, empty_only);
}

test "a NULL that survives the filter comes back NULL from the replay, whatever the parallelism" {
    const slice_reader = @import("../core/consumer/slice_reader.zig");
    const gpa = std.testing.allocator;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    // pyarrow 26, PLAIN optional strings, no page index: `fusion_null_survivor` is three rows (v = 0, 1, 1; s = NULL,
    // 100 a's, 100 b's); the other two have 6000 rows in six row groups with v = k % 11 and s NULL on every 29th row,
    // `fusion_null_mixed` with dictionary pages that fall back to PLAIN. `v = 0 AND s IS NULL` keeps only NULLs, so
    // every MIN, MAX and DISTINCT over s is empty. A NULL the replay returned as "" made them "" and 1 (PF-1).
    const Fixture = struct { name: []const u8, rows: []const u8 };
    const aggregate = "min(s) AS lo, max(s) AS hi, count(*) AS n, count(s) AS nn, count(DISTINCT s) AS d";
    for ([_]Fixture{
        .{ .name = "fusion_null_survivor", .rows = "0,null,null,1,0,0,;" },
        .{ .name = "fusion_null_sparse", .rows = "0,null,null,19,0,0,;" },
        .{ .name = "fusion_null_mixed", .rows = "0,null,null,19,0,0,;" },
    }) |fixture| {
        var path_buf: [96]u8 = undefined;
        const path = try std.fmt.bufPrint(&path_buf, "ci/fixtures/parquet/{s}.parquet", .{fixture.name});
        std.Io.Dir.cwd().access(std.testing.io, path, .{}) catch return error.SkipZigTest;
        for ([_]usize{ 1, 4 }) |jobs| {
            const replays_before = slice_reader.test_replays.load(.monotonic);
            const got = try sortedGroupText(gpa, ctx, .{
                .inputs = &.{path},
                .filter = "v = 0 AND s IS NULL",
                .aggregate = aggregate,
                .group_by = "v",
                .parallelism = jobs,
            });
            defer gpa.free(got);
            try std.testing.expectEqualStrings(fixture.rows, got);
            // The first pass kept the NULLs and the second replayed them, so the replay is what this proves.
            if (jobs == 1) try std.testing.expect(slice_reader.test_replays.load(.monotonic) != replays_before);
        }
    }
    // A dense earlier conjunct keeps enough strings to overflow the first pass, so the replay is bypassed in that row
    // group and, for that worker, in the later ones. Which worker that is must not change an answer (PF-1 depended on
    // it).
    for ([_]usize{ 1, 4 }) |jobs| {
        const overflows_before = slice_reader.test_overflows.load(.monotonic);
        const got = try sortedGroupText(gpa, ctx, .{
            .inputs = &.{"ci/fixtures/parquet/fusion_null_sparse.parquet"},
            .filter = "v > 0 AND s IS NULL",
            .aggregate = aggregate,
            .group_by = "v",
            .parallelism = jobs,
        });
        defer gpa.free(got);
        try std.testing.expectEqualStrings("1,null,null,19,0,0,;10,null,null,19,0,0,;2,null,null,19,0,0,;" ++
            "3,null,null,19,0,0,;4,null,null,18,0,0,;5,null,null,19,0,0,;6,null,null,19,0,0,;7,null,null,19,0,0,;" ++
            "8,null,null,18,0,0,;9,null,null,19,0,0,;", got);
        if (jobs == 1) try std.testing.expect(slice_reader.test_overflows.load(.monotonic) != overflows_before);
    }
    // The NULLs the first pass also kept are not the rows that survive here: the non-NULL ones are, unchanged.
    for ([_]usize{ 1, 4 }) |jobs| {
        const got = try sortedGroupText(gpa, ctx, .{
            .inputs = &.{"ci/fixtures/parquet/fusion_null_sparse.parquet"},
            .filter = "v = 0 AND s IS NOT NULL",
            .aggregate = "min(s) AS lo, count(*) AS n",
            .group_by = "v",
            .parallelism = jobs,
        });
        defer gpa.free(got);
        try std.testing.expectEqualStrings("0,\"hay-1001-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\",527,;", got);
    }
}

test "a row group with a join in its filter is not fused, and answers as the same query without the join" {
    const fixture = "ci/fixtures/parquet/count_certificate_plain.parquet"; // PLAIN string `s`, `k` from -32767 to 102
    const build = "ci/fixtures/parquet/full_match.parquet"; // `ts` unique, 0 to 1599
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    std.Io.Dir.cwd().access(std.testing.io, build, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const slice_reader = @import("../core/consumer/slice_reader.zig");
    const sql_parser = @import("../core/expr/sql_parser.zig");
    const engine_join = @import("join.zig");
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    // The join keeps the probe rows with 0 <= k < 1600. Without it, the same filter keeps `s` from the first pass and
    // replays it; with it, the join's slices publish and fold, and `s` reads as it did before fusion.
    var sql: std.ArrayList(u8) = .empty;
    defer sql.deinit(gpa);
    try sql.print(gpa, "SELECT f.v, min(f.s) AS lo, count(*) AS c FROM '{s}' f JOIN '{s}' d ON f.k = d.ts " ++
        "WHERE f.v > -100000 AND f.s LIKE '%1%' GROUP BY f.v", .{ fixture, build });
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var schemas: engine_join.LocalSchemas = .{ .arena = arena };
    defer schemas.deinit();
    const pq = (try sql_parser.parseSqlJoinPlan(arena, sql.items, .{ .ctx = &schemas, .footer = engine_join.LocalSchemas.footer })).?;
    const replays_before = slice_reader.test_replays.load(.monotonic);
    const overflows_before = slice_reader.test_overflows.load(.monotonic);
    const joined = try sortedGroupText(gpa, ctx, .{
        .inputs = &.{fixture},
        .plan_source = try @import("meaning_plan.zig").sqlSource(arena, pq.syntax.?, pq.result_order),
        .filter = pq.filter_str,
        .select = pq.select_str,
        .select_cols = pq.select_cols,
        .result_order = pq.result_order,
        .parallelism = 1,
    });
    defer gpa.free(joined);
    try std.testing.expect(joined.len > 0);
    try std.testing.expectEqual(replays_before, slice_reader.test_replays.load(.monotonic));
    try std.testing.expectEqual(overflows_before, slice_reader.test_overflows.load(.monotonic));
    const plain = try sortedGroupText(gpa, ctx, .{
        .inputs = &.{fixture},
        .filter = "k >= 0 AND k < 1600 AND v > -100000 AND s LIKE '%1%'",
        .aggregate = "min(s) AS lo, count(*) AS c",
        .group_by = "v",
        .parallelism = 1,
    });
    defer gpa.free(plain);
    try std.testing.expectEqualStrings(plain, joined);
}

test "an ILIKE prefilters with its fold: the rows a case-folded match keeps are not blanked" {
    const fixture = "ci/fixtures/parquet/fusion_ilike.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const slice_reader = @import("../core/consumer/slice_reader.zig");
    const sql_parser = @import("../core/expr/sql_parser.zig");
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    // pyarrow 26, PLAIN optional strings, 3000 rows in three row groups, v = k % 7; s is 'Alpha', 'alpha' or 'ALPHA' on
    // the first three rows of every 27 and otherwise 'Beta', 'é', 'K', 'foo' or 'Delta' padded to 40 bytes, NULL or ''. ILIKE 'a%' keeps the
    // three spellings (DuckDB 2.0: 333 rows, few enough to stay under the keep cap). The prefilter matched the lowered
    // pattern against the unfolded value and blanked all but 'alpha', so min(s) came back 'alpha'. The answers are
    // DuckDB's.
    const Case = struct { sql: []const u8, rows: []const u8, replays: bool };
    for ([_]Case{
        .{
            .sql = "SELECT v, count(*) AS n FROM '{s}' WHERE v > -100000 AND s ILIKE 'a%' GROUP BY v",
            .rows = "0,48,;1,48,;2,48,;3,48,;4,48,;5,48,;6,48,;",
            .replays = false,
        },
        .{
            .sql = "SELECT v, min(s) AS lo, count(*) AS n FROM '{s}' WHERE v > -100000 AND s ILIKE 'a%' GROUP BY v",
            .rows = "0,\"ALPHA\",48,;1,\"ALPHA\",48,;2,\"ALPHA\",48,;3,\"ALPHA\",48,;" ++
                "4,\"ALPHA\",48,;5,\"ALPHA\",48,;6,\"ALPHA\",48,;",
            .replays = true,
        },
    }) |case| {
        const text = try std.mem.replaceOwned(u8, gpa, case.sql, "{s}", fixture);
        defer gpa.free(text);
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const pq = try sql_parser.parseSqlPlan(arena_state.allocator(), text);
        const replays_before = slice_reader.test_replays.load(.monotonic);
        const got = try sortedGroupText(gpa, ctx, .{
            .inputs = &.{fixture},
            .plan_source = if (pq.syntax) |sx| try @import("meaning_plan.zig").sqlSource(arena_state.allocator(), sx, pq.result_order) else null,
            .filter = pq.filter_str,
            .select = pq.select_str,
            .select_cols = pq.select_cols,
            .result_order = pq.result_order,
            .parallelism = 1,
        });
        defer gpa.free(got);
        try std.testing.expectEqualStrings(case.rows, got);
        try std.testing.expectEqual(case.replays, slice_reader.test_replays.load(.monotonic) != replays_before);
    }
}

test "local footers parse on several threads in input order, naming the first bad file as one thread names it" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const gpa = std.testing.allocator;
    // Told apart by their row counts. many_tiny's 199 KB footer is past a device's usual 128 KiB read-ahead.
    const fixtures = [_][]const u8{
        "ci/fixtures/parquet/nullable_mix.parquet",
        "ci/fixtures/parquet/many_tiny.parquet",
        "ci/fixtures/parquet/group_order.parquet",
    };
    for (fixtures) |f| std.Io.Dir.cwd().access(std.testing.io, f, .{}) catch return error.SkipZigTest;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var bytes: [fixtures.len][]const u8 = undefined;
    for (fixtures, &bytes) |f, *b| b.* = try metadata.readFileSlice(f, arena);
    const n = 24;
    const paths = try arena.alloc([]const u8, n);
    const rows = try arena.alloc(i64, n);
    const put = struct {
        fn put(path: []const u8, data: []const u8) !void {
            const fd = try local_fs.createFile(path);
            defer local_fs.close(fd);
            try local_fs.writeAll(fd, data);
        }
    }.put;
    for (paths, rows, 0..) |*p, *r, i| {
        p.* = try std.fmt.allocPrint(arena, "{s}/f{d:0>2}.parquet", .{ tmp.path, i });
        try put(p.*, bytes[i % fixtures.len]);
        r.* = (try metadata.open(arena, bytes[i % fixtures.len])).num_rows;
    }
    const serial = [_:null]?[*:0]const u8{"ZPQ_FOOTER_PARSE=serial"};
    const envs = [_]std.process.Environ{ .empty, .{ .block = .{ .slice = &serial } } };
    const jobs = [_]usize{ 0, 1, 2, 4, 16 };
    for (envs) |env| for (jobs) |j| {
        var opened = try openInputs(.{ .gpa = gpa, .env = env, .io = std.testing.io }, arena, .{ .inputs = paths, .parallelism = j }, .{ .limit = 1 << 30 });
        defer opened.deinit();
        const metas = try materializeMetas(arena, opened, null, null);
        for (metas, rows) |m, r| try std.testing.expectEqual(r, m.num_rows);
    };

    // A file cut before its trailer, one that is not Parquet, one of three bytes, the bare magic, and one whose footer
    // length runs past its start: each in turn the first bad file, the ones after it still bad.
    const junk: [64]u8 = @splat('x');
    var bogus = try arena.dupe(u8, bytes[0]);
    std.mem.writeInt(u32, bogus[bogus.len - 8 ..][0..4], std.math.maxInt(u32) - 1, .little);
    const bad = [_]struct { at: usize, data: []const u8 }{
        .{ .at = 3, .data = bytes[0][0 .. bytes[0].len / 2] },
        .{ .at = 8, .data = &junk },
        .{ .at = 11, .data = "PAR" },
        .{ .at = 15, .data = "PAR1" },
        .{ .at = 20, .data = bogus },
    };
    for (bad) |b| try put(paths[b.at], b.data);
    for (bad) |first| {
        var cause: ?anyerror = null;
        for (envs) |env| for (jobs) |j| {
            var diag: Diag = .{};
            var opened = try openInputs(.{ .gpa = gpa, .env = env, .io = std.testing.io }, arena, .{ .inputs = paths, .parallelism = j }, .{ .limit = 1 << 30 });
            defer opened.deinit();
            try std.testing.expectError(error.NotParquet, materializeMetas(arena, opened, &diag, null));
            try std.testing.expectEqualStrings(paths[first.at], diag.input.?);
            if (cause) |c| try std.testing.expectEqual(c, diag.cause.?) else cause = diag.cause.?;
        };
        try put(paths[first.at], bytes[first.at % fixtures.len]);
    }

    // An empty file is refused as it is opened, before any footer parses.
    try put(paths[7], "");
    for (envs) |env| for (jobs) |j| {
        var diag: Diag = .{};
        try std.testing.expectError(error.EmptyFile, openInputs(.{ .gpa = gpa, .env = env, .io = std.testing.io }, arena, .{ .inputs = paths, .parallelism = j, .diag = &diag }, .{ .limit = 1 << 30 }));
        try std.testing.expectEqualStrings(paths[7], diag.input.?);
    };
}

test "a many-file aggregate answers the same with its footers parsed on one thread or several" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const fixture = "ci/fixtures/parquet/many_tiny.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const bytes = try metadata.readFileSlice(fixture, arena);
    const paths = try arena.alloc([]const u8, 8);
    for (paths, 0..) |*p, i| {
        p.* = try std.fmt.allocPrint(arena, "{s}/f{d}.parquet", .{ tmp.path, i });
        const fd = try local_fs.createFile(p.*);
        defer local_fs.close(fd);
        try local_fs.writeAll(fd, bytes);
    }
    const serial = [_:null]?[*:0]const u8{"ZPQ_FOOTER_PARSE=serial"};
    const one: std.process.Environ = .{ .block = .{ .slice = &serial } };
    // Grouped under a LIMIT: the footers parse before the scan, to steer it (`joinedMetas`).
    for ([_]usize{ 1, 4, 16 }) |j| {
        const args = try @import("test_query.zig").queryArgs(arena, .{
            .inputs = paths,
            .group_by = "g",
            .aggregate = "count(*) AS n,sum(id) AS s",
            .parallelism = j,
            .result_order = .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 10 },
        });
        var want = try runQuery(.{ .gpa = gpa, .env = one, .io = std.testing.io }, args);
        defer want.deinit(gpa);
        var got = try runQuery(.{ .gpa = gpa, .env = .empty, .io = std.testing.io }, args);
        defer got.deinit(gpa);
        try std.testing.expectEqualDeep(want.aggregate.output.group_rows, got.aggregate.output.group_rows);
        try std.testing.expectEqualDeep(want.aggregate.output.aggs, got.aggregate.output.aggs);
    }
}

test "a query that exits right after still gives back the arenas of the footers it parsed on several threads" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const fixture = "ci/fixtures/parquet/many_tiny.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const bytes = try metadata.readFileSlice(fixture, arena);
    const paths = try arena.alloc([]const u8, 4);
    for (paths, 0..) |*p, i| {
        p.* = try std.fmt.allocPrint(arena, "{s}/f{d}.parquet", .{ tmp.path, i });
        const fd = try local_fs.createFile(p.*);
        defer local_fs.close(fd);
        try local_fs.writeAll(fd, bytes);
    }
    var d: Diag = .{};
    var opened = try openInputs(.{ .gpa = gpa, .env = .empty, .io = std.testing.io, .exit_after = true }, arena, .{ .inputs = paths, .parallelism = 4 }, .{ .limit = 1 << 30 });
    defer opened.deinit();
    _ = try materializeMetas(arena, opened, &d, null);
    try std.testing.expect(opened.footer_arenas.?.items.len > 0);
}

test "footers parsed on several threads draw on a charged budget as one thread's do, and a refusal names the same file" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const fixture = "ci/fixtures/parquet/many_tiny.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const memory = @import("../core/memory.zig");
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const bytes = try metadata.readFileSlice(fixture, arena);
    const paths = try arena.alloc([]const u8, 24);
    for (paths, 0..) |*p, i| {
        p.* = try std.fmt.allocPrint(arena, "{s}/f{d:0>2}.parquet", .{ tmp.path, i });
        const fd = try local_fs.createFile(p.*);
        defer local_fs.close(fd);
        try local_fs.writeAll(fd, bytes);
    }
    const before_fds = countOpenFds();
    // A query arena over a charged budget, as a fan-out plan's is (`fanout_plan.prepare`).
    const Run = struct { peak: usize, parallel: bool };
    const run = struct {
        fn run(env: std.process.Environ, inputs: []const []const u8, j: usize, limit: usize, diag: *Diag) !Run {
            var budget: memory.SharedBudget = .{ .limit = limit };
            defer std.testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic)) catch @panic("budget not given back");
            var charged: memory.Charged = .{ .child = std.testing.allocator, .budget = &budget };
            var state = std.heap.ArenaAllocator.init(charged.allocator());
            defer state.deinit();
            const a = state.allocator();
            var opened = try openInputs(.{ .gpa = std.testing.allocator, .env = env, .io = std.testing.io }, a, .{ .inputs = inputs, .parallelism = j }, .{ .limit = 1 << 30 });
            defer opened.deinit();
            _ = try materializeMetas(a, opened, diag, null);
            return .{ .peak = budget.peak.load(.monotonic), .parallel = opened.footer_arenas.?.items.len > 0 };
        }
    }.run;
    const serial = [_:null]?[*:0]const u8{"ZPQ_FOOTER_PARSE=serial"};
    const one: std.process.Environ = .{ .block = .{ .slice = &serial } };
    var d: Diag = .{};
    const want = try run(one, paths, 0, std.math.maxInt(usize), &d);
    try std.testing.expect(!want.parallel);
    const jobs = [_]usize{ 2, 4, 16 };
    for (jobs) |j| {
        const got = try run(.empty, paths, j, std.math.maxInt(usize), &d);
        try std.testing.expect(got.parallel);
        // Each worker's arena strands at most its last block's slack, as the one arena does.
        try std.testing.expect(got.peak <= want.peak + want.peak / 4);
    }
    // At one thread's peak every parse answers. Under it, a parse on several threads that fits answers; any other is
    // refused as one thread refuses it, naming the file one thread names.
    for (jobs) |j| _ = try run(.empty, paths, j, want.peak, &d);
    for ([_]usize{ want.peak - 1, want.peak / 2, want.peak / 5 }) |limit| {
        var at: Diag = .{};
        try std.testing.expectError(error.OutOfMemory, run(one, paths, 0, limit, &at));
        for (jobs) |j| {
            var got: Diag = .{};
            if (run(.empty, paths, j, limit, &got)) |fit| {
                try std.testing.expect(fit.parallel and fit.peak <= limit);
            } else |err| {
                try std.testing.expectEqual(error.OutOfMemory, err);
                try std.testing.expectEqualStrings(at.input.?, got.input.?);
                try std.testing.expectEqual(at.cause, got.cause);
            }
        }
    }
    // Far under both, every parse is refused as one thread refuses it.
    var at: Diag = .{};
    try std.testing.expectError(error.OutOfMemory, run(one, paths, 0, want.peak / 20, &at));
    for (jobs) |j| {
        var got: Diag = .{};
        try std.testing.expectError(error.OutOfMemory, run(.empty, paths, j, want.peak / 20, &got));
        try std.testing.expectEqualStrings(at.input.?, got.input.?);
    }
    try std.testing.expectEqual(before_fds, countOpenFds());
}

fn countOpenFds() usize {
    const posix = std.posix;
    const cap: usize = if (posix.rlimit_resource != void) blk: {
        const lim = posix.getrlimit(.NOFILE) catch break :blk 1024;
        break :blk @intCast(@min(lim.cur, 4096));
    } else 1024;
    var count: usize = 0;
    for (0..cap) |i| {
        const fd: posix.fd_t = @intCast(i);
        const rc = posix.system.fcntl(fd, posix.F.GETFD, @as(c_int, 0));
        if (posix.errno(rc) == .SUCCESS) count += 1;
    }
    return count;
}

test "openInputs closes mapped descriptors on mid-loop open failure" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const fixture = "ci/fixtures/parquet/many_tiny.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var setup_arena = std.heap.ArenaAllocator.init(gpa);
    defer setup_arena.deinit();
    const sa = setup_arena.allocator();
    const bytes = try metadata.readFileSlice(fixture, sa);
    const n = 8;
    var with_empty: [n + 1][]const u8 = undefined;
    for (with_empty[0..n], 0..) |*p, i| {
        p.* = try std.fmt.allocPrint(sa, "{s}/f{d:0>2}.parquet", .{ tmp.path, i });
        const fd = try local_fs.createFile(p.*);
        defer local_fs.close(fd);
        try local_fs.writeAll(fd, bytes);
    }
    const empty_path = try std.fmt.allocPrint(sa, "{s}/empty.parquet", .{tmp.path});
    {
        const fd = try local_fs.createFile(empty_path);
        defer local_fs.close(fd);
    }
    with_empty[n] = empty_path;
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    const before_fds = countOpenFds();

    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    var diag: Diag = .{};
    try std.testing.expectError(
        error.EmptyFile,
        openInputs(ctx, arena_state.allocator(), .{ .inputs = &with_empty, .diag = &diag }, .{ .limit = 1 << 30 }),
    );
    try std.testing.expectEqualStrings(empty_path, diag.input.?);
    try std.testing.expectEqual(before_fds, countOpenFds());
}

test "openInputs closes mapped descriptors on post-map allocation failure and transfers ownership on success" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const fixture = "ci/fixtures/parquet/many_tiny.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var setup_arena = std.heap.ArenaAllocator.init(gpa);
    defer setup_arena.deinit();
    const sa = setup_arena.allocator();
    const bytes = try metadata.readFileSlice(fixture, sa);
    const n = 8;
    const paths = try sa.alloc([]const u8, n);
    for (paths, 0..) |*p, i| {
        p.* = try std.fmt.allocPrint(sa, "{s}/f{d:0>2}.parquet", .{ tmp.path, i });
        const fd = try local_fs.createFile(p.*);
        defer local_fs.close(fd);
        try local_fs.writeAll(fd, bytes);
    }
    const ctx: Context = .{ .gpa = gpa, .env = .empty, .io = std.testing.io };
    const before_fds = countOpenFds();

    // Exhaustive arena OOM sweep covers post-map allocations (footer_arenas, toOwnedSlice),
    // verifying cleanup on every error arm and clean ownership transfer without double-close on success.
    var fail_index: usize = 0;
    var post_map_ooms: usize = 0;
    while (true) : (fail_index += 1) {
        var backing = std.heap.ArenaAllocator.init(gpa);
        defer backing.deinit();
        var fa = std.testing.FailingAllocator.init(backing.allocator(), .{ .fail_index = fail_index });
        const result = openInputs(ctx, fa.allocator(), .{ .inputs = paths }, .{ .limit = 1 << 30 });
        if (result) |opened_val| {
            var opened = opened_val;
            try std.testing.expect(opened.descriptorsHeld());
            try std.testing.expectEqual(before_fds + n, countOpenFds());
            try opened.intact();
            opened.deinit();
            try std.testing.expectEqual(before_fds, countOpenFds());
            break;
        } else |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            try std.testing.expectEqual(before_fds, countOpenFds());
            // The last failure before success is post-map (`footer_arenas` after all local files mapped).
            if (fail_index >= 6) post_map_ooms += 1;
        }
    }
    try std.testing.expect(post_map_ooms > 0);
}
