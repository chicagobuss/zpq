//! Live tests of the forced generalized-record pass: real files, real workers, the real entry point. The model is built
//! from the generated columns with the established key serializers, never from the pass's own helpers.
const std = @import("std");
const thrift_mod = @import("../thrift.zig");
const schema = @import("../schema.zig");
const consumer = @import("../consumer.zig");
const metadata = @import("../parquet/metadata.zig");
const expr_agg = @import("../expr/agg.zig");
const core_memory = @import("../memory.zig");
const eval = @import("../filter/eval.zig");
const keyed = @import("../owner_keyed.zig");
const plan_impl = @import("plan.zig");
const execute = @import("execute.zig");
const keyed_scatter = @import("keyed_scatter.zig");
const expr_ast = @import("../expr/ast.zig");
const types = @import("types.zig");
const loadFixture = @import("test_support.zig").loadFixture;
const MultiAggArgs = types.MultiAggArgs;
const MultiAggResult = @import("result.zig").MultiAggResult;
const Input = types.Input;
const testing = std.testing;

const names = [_][]const u8{ "alpha", "beta", "gamma", "delta", "epsilon" };

/// One generated file: `n` rows of a nullable INT32 key `k`, a nullable string key `s`, nullable arguments `v` (INT64)
/// and `d` (DOUBLE), and a never-NULL INT32 `f` for filters. Row `i` of file `file` is global row `g`.
const FileData = struct {
    k: []i32,
    kd: []u32,
    s: [][]const u8,
    sd: []u32,
    v: []i64,
    vd: []u32,
    d: []f64,
    dd: []u32,
    f: []i32,

    fn init(a: std.mem.Allocator, file: usize, n: usize, long: ?[]const u8, special: bool) !FileData {
        var out: FileData = .{
            .k = try a.alloc(i32, n),
            .kd = try a.alloc(u32, n),
            .s = try a.alloc([]const u8, n),
            .sd = try a.alloc(u32, n),
            .v = try a.alloc(i64, n),
            .vd = try a.alloc(u32, n),
            .d = try a.alloc(f64, n),
            .dd = try a.alloc(u32, n),
            .f = try a.alloc(i32, n),
        };
        for (0..n) |i| {
            const g = file * 100_003 + i;
            out.k[i] = @intCast((g * 7) % 53);
            out.kd[i] = @intFromBool(g % 11 != 0);
            out.s[i] = if (long) |l| (if (g % 5 == 0) l else names[g % 5]) else names[g % 5];
            out.sd[i] = @intFromBool(g % 13 != 0);
            out.v[i] = @as(i64, @intCast(g % 19)) - 9;
            out.vd[i] = @intFromBool(g % 17 != 0);
            out.d[i] = @as(f64, @floatFromInt(g % 1000)) * 0.1 - 7.3;
            if (special and g % 29 == 0) out.d[i] = -0.0;
            if (special and g % 31 == 0) out.d[i] = @bitCast(@as(u64, 0x7ff8_0000_0000_0042));
            if (special and g % 37 == 0) out.d[i] = std.math.inf(f64);
            out.dd[i] = @intFromBool(g % 23 != 0);
            out.f[i] = @intCast(g % 100);
        }
        return out;
    }

    fn columns(d: FileData) [5]eval.Batch.Column {
        return .{
            .{ .i32 = .{ .values = d.k, .def_levels = d.kd, .max_def = 1 } },
            .{ .string = .{ .values = d.s, .def_levels = d.sd, .max_def = 1 } },
            .{ .i64 = .{ .values = d.v, .def_levels = d.vd, .max_def = 1 } },
            .{ .f64 = .{ .values = d.d, .def_levels = d.dd, .max_def = 1 } },
            .{ .i32 = .{ .values = d.f } },
        };
    }
};

fn outCol(name: []const u8, col: eval.Batch.Column, parquet_type: schema.Type) expr_agg.OutputCol {
    return .{ .name = name, .col = col, .parquet_type = parquet_type, .nullable = true };
}

const Fixture = struct {
    inputs: []Input,
    metas: []schema.FileMetaData,
    data: []FileData,
    rgs: usize,

    /// `files` files of `rows` rows, each file's one row group repeated `rgs` times (the bytes are shared, the work
    /// items are not).
    fn build(a: std.mem.Allocator, files: usize, rgs: usize, rows: usize, long: ?[]const u8, special: bool) !Fixture {
        const fx: Fixture = .{
            .inputs = try a.alloc(Input, files),
            .metas = try a.alloc(schema.FileMetaData, files),
            .data = try a.alloc(FileData, files),
            .rgs = rgs,
        };
        for (0..files) |file| {
            fx.data[file] = try FileData.init(a, file, rows, long, special);
            const d = fx.data[file];
            const cols = [_]expr_agg.OutputCol{
                outCol(
                    "k",
                    .{ .i32 = .{ .values = d.k, .def_levels = d.kd, .max_def = 1 } },
                    .INT32,
                ),
                outCol(
                    "s",
                    .{ .string = .{ .values = d.s, .def_levels = d.sd, .max_def = 1 } },
                    .BYTE_ARRAY,
                ),
                outCol("v", .{ .i64 = .{ .values = d.v, .def_levels = d.vd, .max_def = 1 } }, .INT64),
                outCol("d", .{ .f64 = .{ .values = d.d, .def_levels = d.dd, .max_def = 1 } }, .DOUBLE),
                .{ .name = "f", .col = .{ .i32 = .{ .values = d.f } }, .parquet_type = .INT32, .nullable = false },
            };
            const sink = try a.create(@import("../writer/streaming.zig").MemorySink);
            sink.* = .{ .arena = a };
            _ = try consumer.writeAggregateRows(a, sink.sink(), &cols, @intCast(rows), .SNAPPY, .{}, .{});
            var meta = try metadata.open(a, sink.buffer.items);
            const clones = try a.alloc(schema.RowGroup, rgs);
            @memset(clones, meta.row_groups.items[0]);
            meta.row_groups.items = clones;
            meta.num_rows *= @intCast(rgs);
            fx.metas[file] = meta;
            fx.inputs[file] = .{ .name = "keyed.parquet", .bytes = sink.buffer.items };
        }
        return fx;
    }
};

/// Which columns a query keys and folds, by the letters above, and what it should plan as.
const Query = struct {
    aggregate: []const u8,
    group_by: []const u8,
    keys: []const u8,
    slots: []const u8,
    filter: ?[]const u8 = null,
    ordered: bool,
};

const queries = [_]Query{
    .{
        .aggregate = "count(*) AS c,sum(d) AS sd,avg(v) AS av,min(d) AS lo,max(v) AS hi",
        .group_by = "k,s",
        .keys = "ks",
        .slots = "dv",
        .ordered = true,
    },
    .{
        .aggregate = "count(*) AS c,sum(v) AS sv,min(v) AS lo",
        .group_by = "s",
        .keys = "s",
        .slots = "v",
        .ordered = false,
    },
    .{ .aggregate = "sum(d) AS sd,count(d) AS n", .group_by = "k", .keys = "k", .slots = "d", .ordered = true },
    .{
        .aggregate = "count(*) AS c,sum(d) AS sd,max(v) AS hi",
        .group_by = "s,k",
        .keys = "sk",
        .slots = "dv",
        .filter = "f < 60",
        .ordered = true,
    },
};

fn letter(c: u8) usize {
    return std.mem.indexOfScalar(u8, "ksvdf", c).?;
}

const Row = struct { key: []const u8, nulls: u32, bits: [4]u128 };

/// Every row the query should have scattered, by position, as the generic serializers would image it.
const Model = struct {
    a: std.mem.Allocator,
    expected: std.AutoHashMapUnmanaged(u64, Row) = .empty,
    distinct: std.StringHashMapUnmanaged(void) = .empty,
    last: std.StringHashMapUnmanaged(u64) = .empty,
    total: u64 = 0,
    ordered: bool = false,

    fn build(a: std.mem.Allocator, fx: Fixture, q: Query) !Model {
        var m: Model = .{ .a = a, .ordered = q.ordered };
        var list: std.ArrayList(u8) = .empty;
        for (fx.data, 0..) |d, file| for (0..fx.rgs) |rg| for (0..d.k.len) |i| {
            if (q.filter != null and d.f[i] >= 60) continue;
            const all = d.columns();
            var key_cols: [3]eval.Batch.Column = undefined;
            for (q.keys, 0..) |c, n| key_cols[n] = all[letter(c)];
            const cols = key_cols[0..q.keys.len];
            var packed_key: [32]u8 = undefined;
            const key: []const u8 = if (expr_agg.packFixedKey(cols, i, &packed_key)) |n|
                try a.dupe(u8, packed_key[0..n])
            else blk: {
                try expr_agg.serializeRowKey(&list, a, cols, i);
                break :blk try a.dupe(u8, list.items);
            };
            var row: Row = .{ .key = key, .nulls = 0, .bits = @splat(0) };
            for (q.slots, 0..) |c, n| {
                if (expr_agg.isRowNull(all[letter(c)], i)) {
                    row.nulls |= @as(u32, 1) << @intCast(n);
                } else row.bits[n] = switch (c) {
                    'd' => @as(u64, @bitCast(d.d[i])),
                    'v' => @as(u64, @bitCast(d.v[i])),
                    else => unreachable,
                };
            }
            const position = expr_agg.firstPosition(file * fx.rgs + rg, i);
            try m.expected.putNoClobber(a, position, row);
            try m.distinct.put(a, key, {});
            m.total += 1;
        };
        return m;
    }

    fn visit(ctx: *anyopaque, shape: keyed.Shape, r: keyed.Record) anyerror!void {
        const m: *Model = @ptrCast(@alignCast(ctx));
        const kv = m.expected.fetchRemove(r.position) orelse return error.TestUnexpectedResult;
        try testing.expectEqualSlices(u8, kv.value.key, r.key);
        try testing.expectEqual(kv.value.nulls, r.nulls);
        for (0..shape.slots.len) |i| try testing.expectEqual(kv.value.bits[i], r.bits(shape, i));
        const seen = try m.last.getOrPut(m.a, r.key);
        if (m.ordered and seen.found_existing) try testing.expect(seen.value_ptr.* < r.position);
        seen.value_ptr.* = r.position;
    }
};

fn argsFor(fx: Fixture, q: Query, jobs: usize, window: usize) MultiAggArgs {
    return .{
        .inputs = fx.inputs,
        .metas = fx.metas,
        .aggregate = q.aggregate,
        .group_by = q.group_by,
        .filter = q.filter,
        .max_memory = 512 << 20,
        .parallelism = jobs,
        .min_bytes_per_worker = 1,
        .decode_batch_rows = window,
    };
}

fn expectVerified(probe: keyed.Probe, m: *const Model, q: Query, items: usize, jobs: usize) !void {
    try testing.expectEqual(keyed.Probe.Outcome.verified, probe.outcome);
    try testing.expectEqual(keyed.Probe.Reason.none, probe.reason);
    try testing.expectEqual(m.total, probe.records);
    // Every row the model expects was read back exactly once, with exactly its fields.
    try testing.expectEqual(@as(u32, 0), m.expected.count());
    try testing.expectEqual(@as(u64, m.distinct.count()), probe.keys);
    try testing.expectEqual(q.ordered, probe.ordered);
    try testing.expectEqual(if (q.ordered) plan_impl.blockCount(items) else 0, probe.blocks);
    try testing.expect(probe.workers >= 1 and probe.workers <= @max(jobs, 1));
    try testing.expect(probe.writers >= 1 and probe.writers <= probe.workers);
    try testing.expect(probe.segments >= 1);
}

fn oneRun(gpa: std.mem.Allocator, fx: Fixture, q: Query, jobs: usize, parts: usize, window: usize) !void {
    var trial = std.heap.ArenaAllocator.init(gpa);
    defer trial.deinit();
    const ta = trial.allocator();
    var m = try Model.build(ta, fx, q);
    var probe: keyed.Probe = .{ .parts = parts, .visit = .{ .ctx = &m, .call = Model.visit } };
    var args = argsFor(fx, q, jobs, window);
    var want = try execute.prepareAggregate(gpa, ta, args, false);
    defer want.deinit(gpa);
    args.keyed_records = true;
    args.keyed_probe = &probe;
    var got = try execute.prepareAggregate(gpa, ta, args, false);
    defer got.deinit(gpa);
    try testing.expectEqualDeep(want.output.group_rows, got.output.group_rows);
    try expectVerified(probe, &m, q, fx.data.len * fx.rgs, jobs);
    if (jobs == 1) try testing.expectEqual(@as(usize, 1), probe.writers);
}

test "keyed scatter: live forced pass reads back every selected row once, in order, at any worker count" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    // 75 work items cut into 64 blocks; and 5 items, fewer than the blocks it could have.
    for ([_][2]usize{ .{ 3, 25 }, .{ 1, 5 } }) |shape| {
        const fx = try Fixture.build(a, shape[0], shape[1], 512, null, false);
        for (queries, 0..) |q, qi| for ([_]usize{ 1, 2, 4, 16 }) |jobs| for ([_]usize{ 2, 64, 1024 }) |parts| {
            for ([_]usize{ 0, 100 }) |window| {
                oneRun(gpa, fx, q, jobs, parts, window) catch |e| {
                    std.debug.print(
                        "files={d} rgs={d} query={d} jobs={d} parts={d} window={d}: {s}\n",
                        .{ shape[0], shape[1], qi, jobs, parts, window, @errorName(e) },
                    );
                    return e;
                };
            }
        };
    }
}

test "keyed scatter: NaN payloads, signed zeros and infinities survive the record bit for bit" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const fx = try Fixture.build(a, 2, 8, 700, null, true);
    for ([_]usize{ 1, 3 }) |jobs| {
        var trial = std.heap.ArenaAllocator.init(gpa);
        defer trial.deinit();
        const ta = trial.allocator();
        var m = try Model.build(ta, fx, queries[0]);
        var probe: keyed.Probe = .{ .visit = .{ .ctx = &m, .call = Model.visit } };
        var args = argsFor(fx, queries[0], jobs, 0);
        args.keyed_records = true;
        args.keyed_probe = &probe;
        var got = try execute.prepareAggregate(gpa, ta, args, false);
        defer got.deinit(gpa);
        try expectVerified(probe, &m, queries[0], 16, jobs);
    }
}

test "keyed scatter: keys past a chunk and past a slab keep every byte, and positions pass 2^32" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]usize{ 1500, 70_000 }) |len| {
        const long = try a.alloc(u8, len);
        for (long, 0..) |*b, i| b.* = if (i < 900) 'p' else @intCast('a' + i % 26);
        // 40 work items: the item ordinal is the high word of every position.
        const fx = try Fixture.build(a, 2, 20, 40, long, false);
        for ([_]usize{ 1, 3 }) |jobs| {
            const q: Query = queries[1];
            var trial = std.heap.ArenaAllocator.init(gpa);
            defer trial.deinit();
            const ta = trial.allocator();
            var m = try Model.build(ta, fx, q);
            var probe: keyed.Probe = .{ .parts = 64, .visit = .{ .ctx = &m, .call = Model.visit } };
            var args = argsFor(fx, q, jobs, 0);
            args.keyed_records = true;
            args.keyed_probe = &probe;
            var got = try execute.prepareAggregate(gpa, ta, args, false);
            defer got.deinit(gpa);
            try expectVerified(probe, &m, q, 40, jobs);
            try testing.expect(probe.max_record_bytes > len);
        }
    }
}

test "keyed scatter: shapes without a record decline and leave the established answer alone" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const fx = try Fixture.build(a, 1, 4, 256, null, false);
    const cases = [_]struct { aggregate: []const u8, group_by: []const u8, reason: keyed.Probe.Reason }{
        .{ .aggregate = "count(DISTINCT v) AS n", .group_by = "k", .reason = .calls },
        .{ .aggregate = "sum(v + 1) AS n", .group_by = "k", .reason = .calls },
        .{ .aggregate = "sum(v) FILTER (WHERE f < 5) AS n", .group_by = "k", .reason = .calls },
        .{ .aggregate = "sum(v) AS n", .group_by = "k + 1 AS kk", .reason = .keys },
        .{ .aggregate = "sum(v) AS n", .group_by = "", .reason = .keys },
    };
    for (cases, 0..) |c, ci| {
        var probe: keyed.Probe = .{};
        var args = argsFor(fx, queries[0], 2, 0);
        args.aggregate = c.aggregate;
        args.group_by = if (c.group_by.len == 0) null else c.group_by;
        var want = execute.prepareAggregate(gpa, a, args, false) catch |e| {
            std.debug.print("case {d} unforced: {s}\n", .{ ci, @errorName(e) });
            return e;
        };
        defer want.deinit(gpa);
        args.keyed_records = true;
        args.keyed_probe = &probe;
        var got = try execute.prepareAggregate(gpa, a, args, false);
        defer got.deinit(gpa);
        testing.expectEqual(keyed.Probe.Outcome.declined, probe.outcome) catch |e| {
            const tags = .{ ci, @tagName(probe.outcome), @tagName(probe.reason) };
            std.debug.print("case {d} outcome {s} reason {s}\n", tags);
            return e;
        };
        testing.expectEqual(c.reason, probe.reason) catch |e| {
            std.debug.print("case {d} reason {s}\n", .{ ci, @tagName(probe.reason) });
            return e;
        };
        try testing.expectEqual(@as(u64, 0), probe.records);
        try testing.expectEqualDeep(want.output.group_rows, got.output.group_rows);
    }
}

test "keyed scatter: every budget answers as the unforced scan does and returns what the pass drew" {
    const gpa = testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const fx = try Fixture.build(a, 3, 25, 512, null, false);
    const q = queries[0];
    var verified: usize = 0;
    var refused: usize = 0;
    var limit: usize = 256 << 10;
    while (limit <= 256 << 20) : (limit += limit / 3) {
        for ([_]usize{ 1, 4 }) |jobs| {
            var args = argsFor(fx, q, jobs, 0);
            args.max_memory = limit;
            var plain: core_memory.SharedBudget = .{ .limit = limit };
            args.ledger = &plain;
            var want_error: ?anyerror = null;
            var want: ?MultiAggResult = null;
            if (execute.prepareAggregate(gpa, a, args, false)) |r| want = r else |e| want_error = e;
            defer if (want) |*r| r.deinit(gpa);
            if (want_error != null) try testing.expectEqual(@as(usize, 0), plain.used.load(.monotonic));

            var forced: core_memory.SharedBudget = .{ .limit = limit };
            var probe: keyed.Probe = .{};
            args.ledger = &forced;
            args.keyed_records = true;
            args.keyed_probe = &probe;
            if (execute.prepareAggregate(gpa, a, args, false)) |r| {
                var got = r;
                defer got.deinit(gpa);
                try testing.expect(want_error == null);
                try testing.expectEqualDeep(want.?.output.group_rows, got.output.group_rows);
            } else |e| {
                try testing.expectEqual(want_error.?, e);
                // A refusal returns every byte, the pass's and the scan's.
                try testing.expectEqual(@as(usize, 0), forced.used.load(.monotonic));
            }
            switch (probe.outcome) {
                .verified => verified += 1,
                .refused => refused += 1,
                else => {},
            }
        }
    }
    try testing.expect(verified > 0);
    try testing.expect(refused > 0);
}

test "keyed scatter: a corrupt page fails the query as it does unforced, at every worker count" {
    const gpa = testing.allocator;
    var held = std.heap.ArenaAllocator.init(gpa);
    defer held.deinit();
    const a = held.allocator();
    const bytes = (try loadFixture("ci/fixtures/parquet/filtered_records_indexed.parquet")) orelse
        return error.SkipZigTest;
    defer gpa.free(bytes);
    const meta = try metadata.open(a, bytes);
    const chunk = meta.row_groups.items[0].columns.items[0];
    var index_reader = thrift_mod.Reader.init(bytes[@intCast(chunk.offset_index_offset.?)..]);
    const index = try schema.OffsetIndex.read(a, &index_reader);
    const bad = try a.dupe(u8, bytes);
    const offset: usize = @intCast(index.page_locations.items[0].offset);
    var header_reader = thrift_mod.Reader.init(bad[offset..]);
    const header = try schema.PageHeader.read(&header_reader);
    const body = offset + header_reader.pos;
    @memset(bad[body..][0..@min(12, @as(usize, @intCast(header.compressed_page_size)))], 0xff);
    const inputs = [_]Input{.{ .name = "corrupt.parquet", .bytes = bad }};
    for (1..9) |jobs| {
        var args: MultiAggArgs = .{
            .inputs = &inputs,
            .metas = &.{meta},
            .aggregate = "count(*) AS c",
            .group_by = "k,f",
            .max_memory = 512 << 20,
            .parallelism = jobs,
            .min_bytes_per_worker = 1,
        };
        const plain = failed: {
            var r = execute.prepareAggregate(gpa, a, args, false) catch |e| break :failed e;
            r.deinit(gpa);
            return error.TestUnexpectedResult;
        };
        try testing.expect(consumer.isDecodeError(plain));
        const column = consumer.decodeFailure().?.column;
        const page = consumer.decodeFailure().?.page;
        var budget: core_memory.SharedBudget = .{ .limit = args.max_memory };
        var probe: keyed.Probe = .{};
        args.keyed_records = true;
        args.keyed_probe = &probe;
        args.ledger = &budget;
        const forced = failed: {
            var r = execute.prepareAggregate(gpa, a, args, false) catch |e| break :failed e;
            r.deinit(gpa);
            return error.TestUnexpectedResult;
        };
        try testing.expectEqual(plain, forced);
        try testing.expectEqual(column, consumer.decodeFailure().?.column);
        try testing.expectEqual(page, consumer.decodeFailure().?.page);
        try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        // The pass met the same corruption and stood aside for the scan that reports it.
        try testing.expect(probe.outcome == .declined and probe.reason == .scan);
    }
}

test "keyed scatter: key images match the established serializer over flat and coded columns" {
    const a = testing.allocator;
    var list: std.ArrayList(u8) = .empty;
    defer list.deinit(a);
    var flat: std.ArrayList(u8) = .empty;
    defer flat.deinit(a);
    const payload_nan: f64 = @bitCast(@as(u64, 0x7ff8_0000_0000_0042));
    const f64s = [_]f64{ 1.5, -0.0, 0.0, std.math.nan(f64), payload_nan, -std.math.inf(f64) };
    const f32s = [_]f32{ 1.5, -0.0, 0.0, std.math.nan(f32), 3, -4 };
    const strs = [_][]const u8{ "", "a", "ab", "\x00\x01", "longer string", "" };
    const bools = [_]bool{ true, false, true, false, true, false };
    const ints = [_]i64{ 0, -1, std.math.maxInt(i64), std.math.minInt(i64), 7, 8 };
    const small = [_]i32{ 0, -1, std.math.maxInt(i32), std.math.minInt(i32), 7, 8 };
    const levels = [_]u32{ 1, 0, 1, 1, 0, 1 };
    const codes = [_]u32{ 0, 0, 1, 2, 0, 3 };
    const cols = [_]eval.Batch.Column{
        .{ .i32 = .{ .values = &small, .def_levels = &levels, .max_def = 1 } },
        .{ .i64 = .{ .values = &ints, .def_levels = &levels, .max_def = 1 } },
        .{ .f32 = .{ .values = &f32s, .def_levels = &levels, .max_def = 1 } },
        .{ .f64 = .{ .values = &f64s, .def_levels = &levels, .max_def = 1 } },
        .{ .string = .{ .values = &strs, .def_levels = &levels, .max_def = 1 } },
        .{ .boolean = .{ .values = &bools } },
    };
    for (cols, 0..) |col, ci| for (0..6) |row| {
        // The established image of one column.
        try expr_agg.serializeRowKey(&flat, a, &.{col}, row);
        list.clearRetainingCapacity();
        try keyed_scatter.appendKey(&list, a, col, row, false);
        try testing.expectEqualSlices(u8, flat.items, list.items);
        // A numeric NULL pads to its fixed width, and nothing else changes.
        list.clearRetainingCapacity();
        try keyed_scatter.appendKey(&list, a, col, row, ci != 4);
        if (ci != 4 and expr_agg.isRowNull(col, row)) {
            try testing.expectEqual(@as(usize, 9), list.items.len);
            try testing.expect(std.mem.allEqual(u8, list.items, 0));
        } else try testing.expectEqualSlices(u8, flat.items, list.items);
    };
    // The same strings through a dictionary give the same bytes.
    const dict = [_][]const u8{ "", "a", "longer string", "ab" };
    const coded: eval.Batch.Column = .{ .string = .{
        .values = &.{},
        .codes = &codes,
        .dict = &dict,
        .def_levels = &levels,
        .max_def = 1,
    } };
    const flat_text = [_][]const u8{ "", "", "a", "longer string", "", "ab" };
    const plain: eval.Batch.Column = .{ .string = .{ .values = &flat_text, .def_levels = &levels, .max_def = 1 } };
    for (0..6) |row| {
        try expr_agg.serializeRowKey(&flat, a, &.{plain}, row);
        list.clearRetainingCapacity();
        try keyed_scatter.appendKey(&list, a, coded, row, false);
        try testing.expectEqualSlices(u8, flat.items, list.items);
    }
    const bad: eval.Batch.Column = .{ .string = .{ .values = &.{}, .codes = &.{9}, .dict = &dict } };
    try testing.expectError(error.BadColumn, keyed_scatter.appendKey(&list, a, bad, 0, false));
}

test "keyed scatter: positions that could name two rows, or counts that cannot be held, are declined before any write" {
    // The scalar boundaries live in `position_counts.zig`, run on a 32-bit target as well; this is admission itself,
    // over metadata that says what the row groups hold.
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fx = try Fixture.build(a, 1, 2, 8, null, false);
    const key: expr_ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64 } };
    const call: expr_agg.AggCall = .{ .func = .count, .alias = "c", .result = .i64, .where = null, .arg = null };
    var work: [2]types.WorkItem = undefined;
    for (&work, 0..) |*item, rg| item.* = .{
        .file = 0,
        .rg = rg,
        .agg_start = 0,
        .agg_len = 1,
        .columns = undefined,
        .accumulators = &.{},
    };
    const args = argsFor(fx, queries[0], 1, 0);
    const rows = &fx.metas[0].row_groups.items[1].num_rows;
    const wide = @bitSizeOf(usize) > 32;
    const cases = [_]struct { rows: i64, position: ?u64, reason: keyed.Probe.Reason }{
        // 2^32 rows: its last ordinal fits the row field, so a host that can count them admits it...
        .{ .rows = 1 << 32, .position = null, .reason = if (wide) .none else .positions },
        .{ .rows = 0xffff_ffff, .position = null, .reason = .none },
        .{ .rows = (1 << 32) + 1, .position = null, .reason = .positions },
        .{ .rows = 1 << 53, .position = null, .reason = .positions },
        .{ .rows = -1, .position = null, .reason = .positions },
        .{ .rows = 8, .position = 5, .reason = .subgroups },
    };
    for (cases) |c| {
        rows.* = c.rows;
        work[0].position = c.position;
        var reason: keyed.Probe.Reason = .none;
        const layout = try keyed_scatter.admit(a, args, fx.metas, &work, &.{call}, &.{key}, &reason);
        try testing.expectEqual(c.reason == .none, layout != null);
        try testing.expectEqual(c.reason, reason);
        // The count admission hands on is the sum it checked, in the owner's row type.
        if (layout) |l| try testing.expectEqual(@as(usize, @intCast(c.rows + 8)), l.rows);
    }
}

/// Counts live bytes and enforces a cap while armed, so a test can see what a stretch of code allocated, and fail any
/// allocation past what it was funded for.
const Tracking = struct {
    child: std.mem.Allocator,
    live: std.atomic.Value(usize) = .init(0),
    peak: std.atomic.Value(usize) = .init(0),
    base: usize = 0,
    /// Live bytes allowed while armed; `maxInt` is unarmed.
    cap: std.atomic.Value(usize) = .init(std.math.maxInt(usize)),

    const vtable: std.mem.Allocator.VTable = .{ .alloc = alloc, .resize = resize, .remap = remap, .free = free };

    fn allocator(t: *Tracking) std.mem.Allocator {
        return .{ .ptr = t, .vtable = &vtable };
    }

    fn grow(t: *Tracking, by: usize) bool {
        const now = t.live.fetchAdd(by, .monotonic) + by;
        if (now > t.cap.load(.monotonic)) {
            _ = t.live.fetchSub(by, .monotonic);
            return false;
        }
        var peak = t.peak.load(.monotonic);
        while (now > peak) peak = t.peak.cmpxchgWeak(peak, now, .monotonic, .monotonic) orelse break;
        return true;
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const t: *Tracking = @ptrCast(@alignCast(ctx));
        if (!t.grow(len)) return null;
        return t.child.rawAlloc(len, alignment, ret) orelse {
            _ = t.live.fetchSub(len, .monotonic);
            return null;
        };
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const t: *Tracking = @ptrCast(@alignCast(ctx));
        if (new_len > memory.len and !t.grow(new_len - memory.len)) return false;
        if (!t.child.rawResize(memory, alignment, new_len, ret)) {
            if (new_len > memory.len) _ = t.live.fetchSub(new_len - memory.len, .monotonic);
            return false;
        }
        if (new_len < memory.len) _ = t.live.fetchSub(memory.len - new_len, .monotonic);
        return true;
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const t: *Tracking = @ptrCast(@alignCast(ctx));
        if (new_len > memory.len and !t.grow(new_len - memory.len)) return null;
        const p = t.child.rawRemap(memory, alignment, new_len, ret) orelse {
            if (new_len > memory.len) _ = t.live.fetchSub(new_len - memory.len, .monotonic);
            return null;
        };
        if (new_len < memory.len) _ = t.live.fetchSub(memory.len - new_len, .monotonic);
        return p;
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const t: *Tracking = @ptrCast(@alignCast(ctx));
        t.child.rawFree(memory, alignment, ret);
        _ = t.live.fetchSub(memory.len, .monotonic);
    }
};

/// Leaves the pass `credit` bytes of the ledger and the heap `credit` plus a little slack, for exactly as long as it
/// runs, and notes what the ledger held when it began and when everything it drew had come back.
const Squeeze = struct {
    track: *Tracking,
    credit: usize,
    saved: usize = 0,
    used_enter: usize = 0,
    used_exit: usize = 0,
    heap_enter: usize = 0,
    heap_peak: usize = 0,
    entered: bool = false,
    exited: bool = false,

    const slack = 4096;

    fn tap(self: *Squeeze) keyed.Probe.Tap {
        return .{ .ctx = self, .call = call };
    }

    fn call(ctx: *anyopaque, phase: keyed.Probe.Tap.Phase, ledger: *core_memory.SharedBudget) void {
        const self: *Squeeze = @ptrCast(@alignCast(ctx));
        switch (phase) {
            .enter => {
                self.entered = true;
                self.saved = ledger.limit;
                self.used_enter = ledger.used.load(.monotonic);
                ledger.limit = self.used_enter + self.credit;
                self.heap_enter = self.track.live.load(.monotonic);
                self.track.peak.store(self.heap_enter, .monotonic);
                self.track.cap.store(self.heap_enter + self.credit + slack, .monotonic);
            },
            .exit => {
                self.exited = true;
                self.track.cap.store(std.math.maxInt(usize), .monotonic);
                self.heap_peak = self.track.peak.load(.monotonic);
                self.used_exit = ledger.used.load(.monotonic);
                ledger.limit = self.saved;
            },
        }
    }
};

test "keyed scatter: with little credit left a long work list is refused before it is allocated, on either ledger" {
    var tracking: Tracking = .{ .child = testing.allocator };
    const gpa = tracking.allocator();
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // 20,000 work items: their per-item arrays alone are several hundred KiB.
    const fx = try Fixture.build(a, 1, 20_000, 8, null, false);
    const q = queries[0];
    var want = try execute.prepareAggregate(gpa, a, argsFor(fx, q, 4, 0), false);
    defer want.deinit(gpa);
    for ([_]bool{ false, true }) |supplied| for ([_]usize{ 16 << 10, 64 << 10, 512 << 10, 2 << 20 }) |credit| {
        var ledger: core_memory.SharedBudget = .{ .limit = 512 << 20 };
        var squeeze: Squeeze = .{ .track = &tracking, .credit = credit };
        var probe: keyed.Probe = .{ .tap = squeeze.tap() };
        var args = argsFor(fx, q, 4, 0);
        args.keyed_records = true;
        args.keyed_probe = &probe;
        if (supplied) args.ledger = &ledger;
        var got = try execute.prepareAggregate(gpa, a, args, false);
        defer got.deinit(gpa);
        try testing.expect(squeeze.entered and squeeze.exited);
        try testing.expectEqual(keyed.Probe.Outcome.refused, probe.outcome);
        try testing.expectEqual(keyed.Probe.Reason.funding, probe.reason);
        // The heap never grew past the credit the ledger had left (plus a few unfunded words), and every byte the pass
        // drew was back before the established scan began.
        try testing.expect(squeeze.heap_peak - squeeze.heap_enter <= credit + Squeeze.slack);
        try testing.expectEqual(squeeze.used_enter, squeeze.used_exit);
        try testing.expectEqualDeep(want.output.group_rows, got.output.group_rows);
    };
}

test "keyed scatter: the pass's scan decodes against the effective ledger, supplied or private, and shares no state" {
    var supplied: core_memory.SharedBudget = .{ .limit = 1 << 20 };
    var private: core_memory.SharedBudget = .{ .limit = 2 << 20 };
    var taken: std.EnumSet(types.FastPath) = .{};
    var probe: keyed.Probe = .{};
    var base: MultiAggArgs = .{ .inputs = &.{}, .aggregate = "", .keyed_records = true, .keyed_probe = &probe };
    base.taken = &taken;
    for ([_]?*core_memory.SharedBudget{ &supplied, null }) |own| {
        var args = base;
        args.ledger = own;
        // The effective ledger is the query's when it has one, else the private one: the pass's scan gets exactly it.
        const effective = own orelse &private;
        const pass = keyed_scatter.passArgs(args, effective);
        try testing.expectEqual(@as(?*core_memory.SharedBudget, effective), pass.ledger);
        try testing.expectEqual(@as(?*std.EnumSet(types.FastPath), null), pass.taken);
        try testing.expect(pass.diag == null and pass.failure_probe == null and pass.keyed_probe == null);
        try testing.expect(!pass.keyed_records);
        // The established scan keeps what it had.
        try testing.expectEqual(own, args.ledger);
        try testing.expect(args.taken != null and args.keyed_probe != null and args.keyed_records);
    }
}
