//! Every structural decline goes to another route in one step: never through the owner's serial retry, which would only
//! read the same data again. Declines an existing fixture reaches assert their attempt count beside that fixture.

const std = @import("std");
const schema = @import("../schema.zig");
const expr_ast = @import("../expr/ast.zig");
const consumer = @import("../consumer.zig");
const metadata = @import("../parquet/metadata.zig");
const thrift_mod = @import("../thrift.zig");
const core_memory = @import("../memory.zig");
const expr_agg = @import("../expr/agg.zig");
const integration_support = @import("integration_support.zig");
const ReleasingScanWindow = integration_support.ReleasingScanWindow;
const scan_execute = @import("execute.zig");
const runMultiAggregate = scan_execute.runMultiAggregate;
const explainAggregate = scan_execute.explainAggregate;
const prepareAggregate = scan_execute.prepareAggregate;
const scan_types = @import("types.zig");
const FastPath = scan_types.FastPath;
const Input = scan_types.Input;
const MultiAggArgs = scan_types.MultiAggArgs;
const RetryOptions = scan_types.RetryOptions;
const StopReason = scan_types.StopReason;
const StructuralDecline = scan_types.StructuralDecline;
const TypedAnswer = @import("typed_answer.zig").TypedAnswer;
const WorkItem = scan_types.WorkItem;
const Worker = @import("worker_contracts.zig").Worker;
const firstWorkerFailure = @import("worker.zig").firstWorkerFailure;
const testing = std.testing;

const Layout = @FieldType(@import("plan_types.zig").RecordAdmission, "layout");

/// `args` answers as `want_args`, its owner armed first and stopped by `why`, in `attempts` scans.
fn expectDecline(
    a: std.mem.Allocator,
    args: MultiAggArgs,
    want_args: MultiAggArgs,
    layout: Layout,
    why: StructuralDecline,
    attempts: usize,
) !void {
    const gpa = testing.allocator;
    var want = try runMultiAggregate(gpa, a, want_args);
    defer want.deinit(gpa);
    try want.output.applyResultOrder(gpa, args.result_order);
    try testing.expectEqual(layout, (try explainAggregate(gpa, a, args)).record_path.?.layout);
    if (args.start_reads == null) {
        var taken: std.EnumSet(FastPath) = .{};
        var once = args;
        once.taken = &taken;
        if (prepareAggregate(gpa, a, once, false)) |result| {
            var unexpected = result;
            unexpected.deinit(gpa);
            return error.TestUnexpectedResult;
        } else |err| try testing.expectEqual(@as(anyerror, why), err);
        try testing.expect(!taken.contains(.decode_memory));
    }
    var got = try runMultiAggregate(gpa, a, args);
    defer got.deinit(gpa);
    try testing.expectEqual(attempts, scan_execute.test_attempts.load(.monotonic));
    try got.output.applyResultOrder(gpa, args.result_order);
    try testing.expectEqualDeep(want.output.group_cols, got.output.group_cols);
    try testing.expectEqualDeep(want.output.group_rows, got.output.group_rows);
    try testing.expectEqualDeep(want.output.aggs, got.output.aggs);
}

const groups = 8;

const LateKey = struct { bytes: []u8, meta: schema.FileMetaData };

/// Distinct keys under `prefix`, and one in the last row group that no owner stores inline. The footer bounds none.
fn lateLongKey(a: std.mem.Allocator, prefix: []const u8, rows: usize) !LateKey {
    var sink: @import("../writer/streaming.zig").MemorySink = .{ .arena = a };
    var file = try consumer.AggregateFile.init(a, sink.sink());
    defer file.deinit();
    const keys = try a.alloc([]const u8, rows);
    const values = try a.alloc(i64, rows);
    const cols = [_]expr_agg.OutputCol{
        .{ .name = "k", .parquet_type = .BYTE_ARRAY, .nullable = false, .col = .{ .string = .{ .values = keys } } },
        .{ .name = "v", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = values } } },
    };
    for (0..groups) |rg| {
        for (keys, values, 0..) |*key, *value, r| {
            key.* = try std.fmt.allocPrint(a, "{s}-{d}", .{ prefix, rg * rows + r });
            value.* = @intCast(rg * rows + r);
        }
        if (rg == groups - 1) keys[rows - 1] = "a late key of far more than sixteen bytes";
        try file.append(&cols, rows, .SNAPPY, .{}, .{ .parquet_version = .v1 });
    }
    _ = try file.finish(&cols);
    const meta = try metadata.open(a, sink.buffer.items);
    for (meta.row_groups.items) |*rg| rg.columns.items[0].meta_data.?.statistics = null;
    return .{ .bytes = sink.buffer.items, .meta = meta };
}

fn byteArgs(a: std.mem.Allocator, inputs: []const Input, metas: []const schema.FileMetaData, agg: []const u8, gb: ?[]const u8, order: expr_ast.ResultOrder) !MultiAggArgs {
    return .{
        .inputs = inputs,
        .metas = metas,
        .bound_aggregate = try @import("test_support.zig").bindFlags(a, &metas[0], .{
            .aggregate = agg,
            .group_by = gb,
            .result_order = order,
        }),
        .min_bytes_per_worker = 1,
        .max_memory = 512 << 20,
        .integer_records = false,
        .msd_records = false,
        .byte_records = true,
        .byte_records_min_rows = 0,
        .plain_rules = false,
        .ndv_policy = false,
        .result_order = order,
    };
}

test "a decline drops its owner without a serial retry: byte keys past the inline width" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fixture = try lateLongKey(a, "key", 512);
    const inputs = [_]Input{.{ .name = "late-key.parquet", .bytes = fixture.bytes }};
    for ([_]Layout{ .byte_sum_top_h, .byte_count_top_h, .byte_group_stream, .byte_distinct }) |layout|
        for ([_]usize{ 1, 4, 16 }) |jobs| {
            var agg: []const u8 = "sum(v) AS s";
            var gb: ?[]const u8 = "k";
            var order: expr_ast.ResultOrder = .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 5 };
            var rec = false;
            switch (layout) {
                .byte_count_top_h => agg = "count(*) AS c",
                .byte_group_stream => {
                    agg = "count(*) AS c,sum(v) AS s";
                    rec = true;
                    order = .{};
                },
                .byte_distinct => {
                    agg = "count(DISTINCT k) AS d";
                    gb = null;
                    order = .{};
                },
                else => {},
            }
            var args = try byteArgs(a, &inputs, &.{fixture.meta}, agg, gb, order);
            args.parallelism = jobs;
            args.record_answer = rec;
            var want = args;
            want.byte_records = false;
            want.record_answer = false;
            try expectDecline(a, args, want, layout, error.KeyTooWide, 2);
        };
}

test "a decline drops its owner without a serial retry: a faulty page under a filtered shared string table" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const fixture = try lateLongKey(a, "a key of more than thirty-two bytes", 21_000);
    // The last chunk's second page, so that a slice reads it.
    var at: usize = @intCast(fixture.meta.row_groups.items[groups - 1].columns.items[0].meta_data.?.data_page_offset);
    for (0..2) |page| {
        var reader = thrift_mod.Reader.init(fixture.bytes[at..]);
        const size: usize = @intCast((try schema.PageHeader.read(&reader)).compressed_page_size);
        at += reader.pos;
        if (page == 1) @memset(fixture.bytes[at..][0..12], 0xff);
        at += size;
    }
    for ([_]usize{ 1, 4, 16 }) |jobs| {
        var budget: core_memory.SharedBudget = .{ .limit = 256 << 20 };
        var args: MultiAggArgs = .{
            .inputs = &.{.{ .name = "faulty.parquet", .bytes = fixture.bytes }},
            .metas = &.{fixture.meta},
            .bound_aggregate = try @import("test_support.zig").bindFlags(a, &fixture.meta, .{
                .aggregate = "count(*) AS c",
                .group_by = "k",
                .filter = "v <> 160000",
                .ledger = &budget,
            }),
            .decode_batch_rows = 64,
            .decode_limit = 1 << 20,
            .min_bytes_per_worker = 1,
            .max_memory = budget.limit,
            .ledger = &budget,
            .direct_hash_fold = .off,
            .parallelism = jobs,
        };
        try testing.expectEqual(.shared_string_table, (try explainAggregate(gpa, a, args)).record_path.?.layout);
        const declined = runMultiAggregate(gpa, a, args);
        try testing.expectEqual(@as(usize, 2), scan_execute.test_attempts.load(.monotonic));
        args.shared_strings = false;
        // The fault is the query's, and the other route is the one that says so.
        const plain = runMultiAggregate(gpa, a, args);
        const err = if (plain) |_| return error.TestUnexpectedResult else |e| e;
        try testing.expect(consumer.isDecodeError(err));
        try testing.expectError(err, declined);
    }
}

/// A reader whose first scan fails `with` at the row groups `refuse` names, after every one of `together` waited.
const RefusingWindow = struct {
    window: ReleasingScanWindow,
    refuse: []const usize,
    with: anyerror = error.ExceededMemoryBudget,
    together: usize,
    entered: std.atomic.Value(usize) = .init(0),

    fn wait(ctx: *anyopaque, rg: usize) anyerror!void {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        _ = self.entered.fetchAdd(1, .acq_rel);
        while (self.entered.load(.acquire) < self.together) std.Thread.yield() catch {};
        if (std.mem.indexOfScalar(usize, self.refuse, rg) != null) return self.with;
    }

    fn done(_: *anyopaque, _: usize, _: usize) void {}

    fn abandon(ctx: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        self.window.abandoned += 1;
    }

    fn arm(self: *@This(), args: *MultiAggArgs, input: *[1]Input) void {
        input[0] = self.window.input(self.window.bytes);
        input[0].gate = .{ .ctx = self, .wait = wait, .done = done };
        args.inputs = input;
        args.start_reads = .{ .ctx = self, .start = ReleasingScanWindow.start, .abandon = abandon };
    }
};

fn defaultByteArgs(a: std.mem.Allocator, inputs: []const Input, metas: []const schema.FileMetaData) !MultiAggArgs {
    return byteArgs(a, inputs, metas, "sum(v) AS s", "k", .{ .keys = &.{.{ .column = 1, .descending = true }}, .limit = 5 });
}

test "a decline on an owner's serial retry goes to the next route, not back to the owner" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fixture = try lateLongKey(a, "key", 512);
    const mapped = [_]Input{.{ .name = "late-key.parquet", .bytes = fixture.bytes }};
    var want = try defaultByteArgs(a, &mapped, &.{fixture.meta});
    want.byte_records = false;
    var every: [groups]usize = undefined;
    for (&every, 0..) |*rg, i| rg.* = i;
    var reader: RefusingWindow = .{
        .window = .{ .bytes = fixture.bytes, .meta = &fixture.meta },
        .refuse = &every,
        .together = 0,
    };
    var input: [1]Input = undefined;
    var args = try defaultByteArgs(a, &mapped, &.{fixture.meta});
    args.parallelism = 4;
    reader.arm(&args, &input);
    // Refused memory on four workers, declined on one, answered without the owner.
    try expectDecline(a, args, want, .byte_sum_top_h, error.KeyTooWide, 3);
    // Each retry goes on from the attempt before it: from the query's own arguments the reader would be back.
    try testing.expectEqual(@as(usize, 1), reader.window.abandoned);
}

test "a decline beside another worker's memory refusal is the attempt's reason, whichever row group met it" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fixture = try lateLongKey(a, "key", 512);
    const mapped = [_]Input{.{ .name = "late-key.parquet", .bytes = fixture.bytes }};
    const last = fixture.meta.row_groups.items[groups - 1];
    const first = fixture.meta.row_groups.items[0];
    for ([_][2]schema.RowGroup{ .{ first, last }, .{ last, first } }, 0..) |pair, declining| {
        var meta = fixture.meta;
        meta.row_groups.items = try a.dupe(schema.RowGroup, &pair);
        meta.num_rows = 2 * 512;
        var want = try defaultByteArgs(a, &mapped, &.{meta});
        want.byte_records = false;
        // Both row groups are claimed before either worker can fail, so both reasons are met every time.
        var reader: RefusingWindow = .{
            .window = .{ .bytes = fixture.bytes, .meta = &meta },
            .refuse = &.{declining},
            .together = 2,
        };
        var input: [1]Input = undefined;
        var args = try defaultByteArgs(a, &mapped, &.{meta});
        args.parallelism = 2;
        reader.arm(&args, &input);
        try expectDecline(a, args, want, .byte_sum_top_h, error.KeyTooWide, 2);
        try testing.expectEqual(@as(usize, 2), reader.entered.load(.monotonic));
    }
}

test "a failed read or a host out of memory ends the query, whatever decline another worker met" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fixture = try lateLongKey(a, "key", 512);
    const mapped = [_]Input{.{ .name = "late-key.parquet", .bytes = fixture.bytes }};
    const last = fixture.meta.row_groups.items[groups - 1];
    const first = fixture.meta.row_groups.items[0];
    for ([_]anyerror{ error.LocalReadFailed, error.OutOfMemory }) |failure|
        for ([_][2]schema.RowGroup{ .{ first, last }, .{ last, first } }, 0..) |pair, failing| {
            var meta = fixture.meta;
            meta.row_groups.items = try a.dupe(schema.RowGroup, &pair);
            meta.num_rows = 2 * 512;
            var reader: RefusingWindow = .{
                .window = .{ .bytes = fixture.bytes, .meta = &meta },
                .refuse = &.{failing},
                .with = failure,
                .together = 2,
            };
            var input: [1]Input = undefined;
            var args = try defaultByteArgs(a, &mapped, &.{meta});
            args.parallelism = 2;
            reader.arm(&args, &input);
            try testing.expectEqual(.byte_sum_top_h, (try explainAggregate(testing.allocator, a, args)).record_path.?.layout);
            try testing.expectError(failure, runMultiAggregate(testing.allocator, a, args));
            try testing.expectEqual(@as(usize, 1), scan_execute.test_attempts.load(.monotonic));
        };
}

test "the direct fold leaves a fault in the data to the established scan, and never a failed read" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const fixture = try lateLongKey(a, "key", 512);
    const mapped = [_]Input{.{ .name = "healthy.parquet", .bytes = fixture.bytes }};
    for ([_]anyerror{ error.LocalReadFailed, error.OutOfMemory }) |failure| for ([_]usize{ 1, 4 }) |jobs|
        // A caller may hand over a reader it has started itself.
        for ([_]bool{ true, false }) |starts| {
            var reader: RefusingWindow = .{
                .window = .{ .bytes = fixture.bytes, .meta = &fixture.meta },
                .refuse = &.{0},
                .with = failure,
                .together = 1,
            };
            var input: [1]Input = undefined;
            var args: MultiAggArgs = .{
                .inputs = &mapped,
                .metas = &.{fixture.meta},
                .bound_aggregate = try @import("test_support.zig").bindFlags(a, &fixture.meta, .{
                    .aggregate = "count(*) AS c",
                    .group_by = "v",
                }),
                .min_bytes_per_worker = 1,
                .max_memory = 512 << 20,
                .direct_hash_fold = .force,
                .parallelism = jobs,
            };
            reader.arm(&args, &input);
            if (!starts) args.start_reads = null;
            try testing.expectError(failure, runMultiAggregate(gpa, a, args));
            try testing.expectEqual(@as(usize, 1), scan_execute.test_attempts.load(.monotonic));
        };
}

test "the reason of an attempt is a decline whichever worker met it, and never hides an earlier fault" {
    const meta: schema.FileMetaData = undefined;
    const work = [_]WorkItem{
        .{ .file = 0, .rg = 0, .agg_start = 0, .agg_len = 1, .columns = undefined, .accumulators = &.{} },
        .{ .file = 0, .rg = 1, .agg_start = 0, .agg_len = 1, .columns = undefined, .accumulators = &.{} },
    };
    var cursor: std.atomic.Value(usize) = .init(0);
    var workers: [3]Worker = undefined;
    for (&workers) |*w| w.* = .{
        .gpa = testing.allocator,
        .inputs = &.{},
        .metas = (&meta)[0..1],
        .work = &work,
        .cursor = &cursor,
        .agg_calls = &.{},
        .plan = undefined,
        .decode_options = .{},
    };
    // The worker, the row group and the decline's place among the workers never choose the memory refusal.
    for (0..3) |declining| for (0..2) |rg| {
        for (&workers, 0..) |*w, i| {
            w.err = if (i == declining) error.RecordsPastFooter else error.ExceededMemoryBudget;
            w.failure_work = if (i == declining) rg else 1 - rg;
        }
        try testing.expectEqual(error.RecordsPastFooter, firstWorkerFailure(&workers, null).?.err);
        workers[declining].err = null;
        try testing.expectEqual(error.ExceededMemoryBudget, firstWorkerFailure(&workers, null).?.err);
    };
    // A fault located before every stop is the query's.
    workers[0].err = error.UnexpectedPage;
    workers[0].failure_work = 0;
    workers[1].err = error.RecordsPastFooter;
    workers[1].failure_work = 1;
    workers[2].err = error.ExceededMemoryBudget;
    workers[2].failure_work = 1;
    try testing.expectEqual(error.UnexpectedPage, firstWorkerFailure(&workers, null).?.err);
}

/// A `GroupSink` that no scan here reaches.
const Unused = struct {
    fn takes(
        _: *anyopaque,
        _: []const scan_types.BoundOutputColumn,
        _: []const scan_types.GroupColType,
        _: usize,
    ) ?[]const usize {
        return null;
    }
    fn begin(_: *anyopaque, _: *expr_agg.SharedBudget, _: usize) anyerror!void {}
    fn consume(_: *anyopaque, _: usize, _: TypedAnswer, _: []const u32) anyerror!void {}
    fn finish(_: *anyopaque) anyerror!void {}
    fn reset(_: *anyopaque) void {}
};

test "every structural decline is a stop reason, and no route after one is the owner or a refusal" {
    try testing.expectEqual(StopReason.memory, StopReason.of(error.ExceededMemoryBudget).?);
    try testing.expectEqual(null, StopReason.of(error.OutOfMemory));
    var nothing: u8 = 0;
    const empty_bound: scan_types.BoundAggregate = .{ .calls = &.{}, .filter = null };
    const args: MultiAggArgs = .{
        .inputs = &.{},
        .bound_aggregate = &empty_bound,
        .parallelism = 8,
        .sketch_topk = .{},
        .group_sink = .{
            .ctx = &nothing,
            .takes = Unused.takes,
            .begin = Unused.begin,
            .consume = Unused.consume,
            .finish = Unused.finish,
            .reset = Unused.reset,
        },
    };
    var serial = args;
    serial.parallelism = 1;
    serial.estimate_serial = true;
    // What else the attempt ran out of does not matter.
    const refused: std.EnumSet(FastPath) = .initMany(&.{ .decode_memory, .merge_memory, .plain_rule, .worker_tables });
    const routes = .{
        .{ error.LaneOverflow, "direct_fold_wide", true },
        .{ error.DirectFoldFallback, "direct_hash_fold", .off },
        .{ error.CompactTieOverflow, "compact_pairs", false },
        .{ error.CountRankedDistinctDeclined, "count_ranked_distinct", .off },
        .{ error.CensusDistinctHandoff, "sketch_topk", null },
        .{ error.GroupSinkDeclined, "group_sink", null },
    };
    // The last-resort fold's decline too: a refusal of it ends the query, data it cannot hold does not.
    var last = args;
    last.direct_hash_fold = .last_resort;
    inline for (routes) |route| for ([_]MultiAggArgs{ args, last }) |attempt| {
        var want: RetryOptions = .of(attempt);
        @field(want, route[1]) = route[2];
        try testing.expectEqualDeep(want, scan_execute.afterDecline(args, attempt, refused, route[0]).?);
    };
    var named: usize = 0;
    const declines = comptime blk: {
        const names = std.meta.fieldNames(StructuralDecline);
        var all: [names.len]StructuralDecline = undefined;
        for (names, &all) |name, *why| why.* = @field(StructuralDecline, name);
        break :blk all;
    };
    for (declines) |why| {
        try testing.expectEqual(StopReason{ .decline = why }, StopReason.of(why).?);
        // With no owner scanning there is no route to leave and the error is the query's, unless it names its route.
        if (scan_execute.afterDecline(args, args, refused, why)) |_| {
            named += 1;
            continue;
        }
        var taken = refused;
        taken.insert(.shared_strings);
        const no_strings = scan_execute.afterDecline(args, serial, taken, why).?;
        try testing.expect(!no_strings.shared_strings);
        try testing.expectEqual(args.parallelism, no_strings.parallelism);
        taken = refused;
        taken.insert(.integer_records);
        const no_records = scan_execute.afterDecline(args, serial, taken, why).?;
        try testing.expect(!no_records.integer_records and !no_records.byte_records and !no_records.msd_records);
        try testing.expectEqual(args.parallelism, no_records.parallelism);
        taken = refused;
        taken.insert(.msd_records);
        try testing.expect(!scan_execute.afterDecline(args, args, taken, why).?.msd_records);
        for ([_]FastPath{ .grouped_distinct_strings, .grouped_distinct_bitmap }) |owner| {
            taken = refused;
            taken.insert(owner);
            const next = scan_execute.afterDecline(args, args, taken, why).?;
            try testing.expectEqual(.off, next.grouped_distinct_bitmap);
            try testing.expect(!next.serial_string_pairs);
        }
    }
    try testing.expectEqual(routes.len, named);
}

test "what runs next cannot name the inputs it reads" {
    for (std.meta.fieldNames(RetryOptions)) |name|
        for ([_][]const u8{ "inputs", "start_reads", "dict_probe" }) |reads| try testing.expect(!std.mem.eql(u8, name, reads));
}
