//! Native fanout preparation: aliases and AVG partial states are values, never rebuilt SQL.
const std = @import("std");
const types = @import("types.zig");
const plans = @import("bound_plan.zig");
const meaning_plan = @import("meaning_plan.zig");
const meaning = @import("../core/meaning.zig");
const syntax = @import("../core/expr/syntax.zig");
const plan_flat = @import("plan_flat.zig");
const parser = @import("../core/expr/parser.zig");
const filters = @import("../core/filter/parser.zig");
const limits = @import("../core/limits.zig");
const scan = @import("../core/scan.zig");
const memory = @import("../core/memory.zig");
const input = @import("input.zig");
const s3_fetch = @import("s3_fetch.zig");
const metadata = @import("../core/parquet/metadata.zig");
const column_types = @import("../core/parquet/column_types.zig");
const statistics = @import("../core/parquet/statistics.zig");
const schema = @import("../core/schema.zig");
const thrift = @import("../core/thrift.zig");
const lookup = @import("../core/join/lookup.zig");

pub const Query = syntax.Query;

/// The structured plan versions: 1 is `syntax.Query` as nested JSON, 2 is `plan_flat`'s list of nodes. A worker reads
/// both; a coordinator sends the highest every worker advertises (`fanout.run`).
pub const plan_v1: u32 = 1;
pub const plan_v2: u32 = 2;

/// A plan as a version writes it into a request or a response (`encode`).
pub const PlanJson = union(enum) {
    v1: *const syntax.Query,
    v2: plan_flat.Flat,

    pub fn jsonStringify(self: PlanJson, jw: anytype) !void {
        switch (self) {
            .v1 => |query| try jw.write(query.*),
            .v2 => |flat| try flat.write(jw),
        }
    }
};

/// `query` as version `version` carries it, inside a response. A plan the version cannot carry is refused as
/// `PlanTooDeep`, before any record is built: version 1 where it nests past what its receivers read or a writer holds
/// (`plan_flat.fitsV1`, the `join` included), version 2 only where its `join` does. The refusal is the one a receiver of
/// that plan would give, where it can be given before a worker is asked.
pub fn encode(a: std.mem.Allocator, query: *const syntax.Query, version: u32) !PlanJson {
    switch (version) {
        plan_v1 => {
            if (!plan_flat.fitsV1(try plan_flat.v1Nesting(a, query), plan_flat.envelope)) return error.PlanTooDeep;
            return .{ .v1 = query };
        },
        plan_v2 => {
            if (!try plan_flat.fitsV2(a, query, plan_flat.envelope)) return error.PlanTooDeep;
            return .{ .v2 = try plan_flat.flatten(a, query) };
        },
        else => return error.UnsupportedPlanVersion,
    }
}

/// Refuse, as `PlanTooDeep`, a preparation in version 1 whose plan version 1 cannot carry, before anything is read: the
/// fragments parse as a worker parses them and no input is opened. A fragment that does not parse is not this function's
/// to name: it returns, and the worker reports it as it always has. For a coordinator that has settled on version 1 and
/// for a worker asked for it directly; the preparation's own `encode` still decides what it writes.
pub fn refuseUnwritable(a: std.mem.Allocator, aggregate: []const u8, group_by: ?[]const u8, filter: ?[]const u8, version: u32) !void {
    if (version != plan_v1) return;
    const m = mergeable(a, aggregate, group_by, filter) catch |err| return if (err == error.OutOfMemory) err else {};
    if (!plan_flat.fitsV1(try plan_flat.v1Nesting(a, &m.query), plan_flat.envelope)) return error.PlanTooDeep;
}

pub const MergeColumn = struct { function: []const u8, name: []const u8 };

/// Raw flag fragments for fanout preparation.
pub const FanoutQuery = struct {
    aggregate: ?[]const u8 = null,
    group_by: ?[]const u8 = null,
    filter: ?[]const u8 = null,
};

pub fn prepare(ctx: types.Context, args: types.QueryArgs, query_frags: FanoutQuery, result_limit: usize, version: u32) ![]u8 {
    var ledger: memory.SharedBudget = .{ .limit = args.max_memory };
    // Blocks, never grown in place: the footers' parse then refuses at the same file on one thread, after a refused
    // parse on several (`parallelMetas`), and on any platform.
    var charged: memory.Charged = .{ .child = ctx.gpa, .budget = &ledger };
    return prepareOver(ctx, args, query_frags, result_limit, version, charged.allocator(), &ledger) catch |err| return charged.refusal(err);
}

/// The query a fan-out worker runs, and what a coordinator merges its partial answers by.
pub const Mergeable = struct {
    query: syntax.Query,
    /// Per aggregate, in order: its merge function and the caller's output name. Aggregate `i` answers as `_a{i}`.
    aggregates: []const MergeColumn,
    /// The caller's group output names, in key order. Group key `i` answers as `_g{i}`.
    groups: []const []const u8,
};

/// The caller's aggregate, GROUP BY and filter as worker syntax: aggregates aliased `_aN` (AVG as its partial state),
/// group keys `_gN`. COUNT, SUM, MIN, MAX and AVG merge; anything else is `UnmergeableAggregate`.
pub fn mergeable(a: std.mem.Allocator, aggregate: []const u8, group_by: ?[]const u8, filter: ?[]const u8) !Mergeable {
    const calls = try parser.parseAggSyntax(a, aggregate);
    const keys = if (group_by) |group| try parser.parseSelectSyntax(a, group) else null;
    const merge_columns = try a.alloc(MergeColumn, calls.len);
    for (calls, merge_columns, 0..) |*call, *out, i| {
        if (call.state) return error.UnmergeableAggregate;
        switch (call.func) {
            .count, .sum, .min, .max, .avg => {},
            else => return error.UnmergeableAggregate,
        }
        out.* = .{ .function = @tagName(call.func), .name = call.default_name orelse call.alias };
        call.state = call.func == .avg;
        call.alias = try std.fmt.allocPrint(a, "_a{d}", .{i});
        call.default_name = null;
    }
    const groups = try a.alloc([]const u8, if (keys) |k| k.len else 0);
    if (keys) |items| for (items, groups, 0..) |*key, *out, i| {
        out.* = key.alias orelse key.display;
        key.alias = try std.fmt.allocPrint(a, "_g{d}", .{i});
    };
    return .{
        .query = .{
            .aggregate = true,
            .calls = calls,
            .keys = keys,
            .filter = if (filter) |f| (if (f.len == 0) null else try filters.parseSyntax(a, f)) else null,
        },
        .aggregates = merge_columns,
        .groups = groups,
    };
}

/// The members a `partial_aggregate` answer adds, without braces: `plan_digest` (the first 16 bytes of SHA-256 over
/// the plan's JSON, in hex; workers that planned the query apart answer different digests), then `aggregates` and
/// `groups` as `Mergeable` holds them. The JSON is hashed as it is written, so no copy of it is held. It is version 1's,
/// byte for byte what the integration base hashed, for every plan nesting up to `plan_flat.digest_v1_max` (every digest a
/// worker of that base ever answered, joins that nest as deep as a request may carry them included: the writer has no
/// limit of its own); a plan that nests deeper has no such digest, being one that worker's binder refuses, and is hashed
/// as version 2, or is `PlanTooDeep` if its join is past what a version 2 writer holds. `scratch` holds only the walk of
/// the plan and is the caller's to free.
pub fn partialMembers(a: std.mem.Allocator, scratch: std.mem.Allocator, m: Mergeable) ![]const u8 {
    var buffer: [512]u8 = undefined;
    var hashing = std.Io.Writer.Hashing(std.crypto.hash.sha2.Sha256).init(&buffer);
    if ((try plan_flat.v1Nesting(scratch, &m.query)) <= plan_flat.digest_v1_max) {
        try plan_flat.writeDeep(&hashing.writer, m.query);
    } else {
        if (!try plan_flat.fitsV2(scratch, &m.query, plan_flat.standalone)) return error.PlanTooDeep;
        var jw: std.json.Stringify = .{ .writer = &hashing.writer };
        try (try plan_flat.flatten(scratch, &m.query)).write(&jw);
    }
    try hashing.writer.flush();
    const digest = hashing.hasher.finalResult();
    const json = try std.json.Stringify.valueAlloc(a, .{
        .plan_digest = std.fmt.bytesToHex(digest[0..16].*, .lower),
        .aggregates = m.aggregates,
        .groups = m.groups,
    }, .{});
    return json[1 .. json.len - 1];
}

fn prepareOver(ctx: types.Context, args: types.QueryArgs, query_frags: FanoutQuery, result_limit: usize, version: u32, scratch: std.mem.Allocator, ledger: *memory.SharedBudget) ![]u8 {
    var state = std.heap.ArenaAllocator.init(scratch);
    defer state.deinit();
    const a = state.allocator();
    const m = try mergeable(a, query_frags.aggregate orelse return error.EmptyAggregate, query_frags.group_by, query_frags.filter);
    const query = m.query;
    // Before any footer is read: a plan the version cannot carry is refused first.
    const plan = try encode(a, &query, version);
    const merge_columns = m.aggregates;
    const groups = m.groups;
    var cache: plans.Cache = .{};
    var bound_args = args;
    bound_args.plan_source = try meaning_plan.fromSyntax(a, &query, meaning.Rules.flags, args.result_order, null);
    bound_args = bound_args.withPlanCache(&cache);
    var opened = try input.openInputs(ctx, a, bound_args, .{ .limit = args.max_memory, .footer_only = true, .footer_probe = s3_fetch.FOOTER_PROBE_MIN });
    defer opened.deinit();
    const declared = try input.materializeMetas(a, opened, args.diag, null);
    if (declared.len == 0) return error.NoInputs;
    const metas = try column_types.settle(a, declared);
    const bound = (try bound_args.boundAggregate(a, &metas[0])).?;
    const held: column_types.Reads = try .init(a, metadata.leafCount(&metas[0]), bound);
    try column_types.refuse(metas, held, opened.inputs, args.diag);
    // A worker settles the files it reads, which may all store a column as one type where the rest do not.
    const types_settled = try encodeColumnTypes(a, try column_types.changed(a, declared, metas, held));
    // Binding/refusals share the execution planner, while footer-only opening starts no column fetch or scan.
    _ = try scan.explainAggregate(ctx.gpa, a, .{
        .inputs = opened.inputs,
        .metas = metas,
        .bound_aggregate = bound,
        .max_memory = args.max_memory,
        .scan_all = args.scan_all,
        .trust_stats = args.trust_stats,
        .encoded = args.encoded,
        .unordered = args.unordered,
        .ledger = ledger,
        .parallelism = args.parallelism,
        .diag = args.diag,
    });
    const counts = try a.alloc(u32, metas.len);
    for (metas, counts) |meta, *count| count.* = std.math.cast(u32, meta.row_groups.items.len) orelse return error.RowGroupOutOfRange;
    const reads = try s3_fetch.planRanges(a, bound_args, metas);
    const read_bytes = try a.alloc(u64, metas.len);
    for (read_bytes, 0..) |*bytes, file| bytes.* = reads.fileBytes(file);
    var snapshots: std.json.ArrayHashMap(types.SourceSnapshot) = .{};
    for (args.inputs, opened.snapshots) |path, snapshot| if (snapshot) |s| try snapshots.map.put(a, path, s);
    try opened.intact();
    // The DECIMAL type of each AVG's input, by answer name: the coordinator finalizes a DECIMAL mean at `Dec.avg` of it.
    const DecimalType = struct { precision: u8, scale: u8 };
    var avg_decimal: std.json.ArrayHashMap(DecimalType) = .{};
    for (bound.calls) |call| if (call.func == .avg and call.result == .avg_dec) {
        const arg = call.arg.?.decSpec().?;
        try avg_decimal.map.put(a, call.alias, .{ .precision = arg.precision, .scale = arg.scale });
    };
    const json = try std.json.Stringify.valueAlloc(a, .{
        .plan_version = version,
        .plan = plan,
        .inputs = args.inputs,
        .row_group_counts = counts,
        .read_bytes = read_bytes,
        .source_snapshots = snapshots,
        .column_types = types_settled,
        .aggregates = merge_columns,
        .groups = groups,
        .avg_decimal = avg_decimal,
    }, .{});
    if (json.len > result_limit) return error.ResultTooLarge;
    return ctx.gpa.dupe(u8, json);
}

pub fn decodeSnapshots(a: std.mem.Allocator, value: std.json.Value) !types.SourceSnapshots {
    if (value != .object) return error.InvalidSourceSnapshots;
    var out: types.SourceSnapshots = .empty;
    try out.ensureTotalCapacity(a, @intCast(value.object.count()));
    for (value.object.keys(), value.object.values()) |path, v| {
        const snapshot = try std.json.parseFromValueLeaky(types.SourceSnapshot, a, v, .{});
        out.putAssumeCapacity(path, snapshot);
    }
    return out;
}

/// A column's settled type between processes: its leaf index and its footer element, as Parquet writes one, in base64.
const ColumnType = struct { column: u32, element: []const u8 };

fn encodeColumnTypes(a: std.mem.Allocator, settled: []const column_types.Settled) ![]const ColumnType {
    const out = try a.alloc(ColumnType, settled.len);
    for (settled, out) |s, *o| {
        var writer: thrift.Writer = .init(a);
        var element = s.element;
        element.name = "";
        try element.write(&writer);
        const text = try a.alloc(u8, std.base64.standard.Encoder.calcSize(writer.buffer.items.len));
        o.* = .{
            .column = @intCast(s.column),
            .element = std.base64.standard.Encoder.encode(text, writer.buffer.items),
        };
    }
    return out;
}

pub fn decodeColumnTypes(a: std.mem.Allocator, value: std.json.Value) ![]const column_types.Settled {
    const wire = try std.json.parseFromValueLeaky([]const ColumnType, a, value, .{});
    const out = try a.alloc(column_types.Settled, wire.len);
    for (wire, out) |w, *o| {
        const bytes = try a.alloc(u8, try std.base64.standard.Decoder.calcSizeForSlice(w.element));
        try std.base64.standard.Decoder.decode(bytes, w.element);
        var reader: thrift.Reader = .init(bytes);
        o.* = .{ .column = w.column, .element = try schema.SchemaElement.read(&reader) };
    }
    return out;
}

/// The JSON request codec keeps an opaque value; only the engine owns native syntax types across Zig modules. Version 1
/// is checked for its depth, then decoded as typed JSON; version 2 is a list, decoded in one pass (`plan_flat`).
pub fn decode(arena: std.mem.Allocator, value: std.json.Value, version: u32) !syntax.Query {
    if (version == plan_v2) {
        var query = try plan_flat.decode(arena, value);
        if (value.object.get("join")) |join| if (join != .null) {
            query.join = try decodeJoin(arena, join);
        };
        return query;
    }
    if (version != plan_v1) return error.UnsupportedPlanVersion;
    try checkDepth(value, 0);
    const query = std.json.parseFromValueLeaky(syntax.Query, arena, value, .{}) catch |err| {
        if (err == error.OutOfMemory) return err;
        return error.InvalidBoundPlan;
    };
    if (!query.aggregate or query.columns.len > 0 or query.hidden.len > 0 or
        query.row_keys.len > 0 or query.select != null) return error.InvalidBoundPlan;
    return query;
}

fn checkDepth(value: std.json.Value, depth: usize) error{PlanTooDeep}!void {
    // Tagged nodes add object/array wrappers around the bounded expression and predicate trees.
    if (depth > limits.default.planJsonDepth()) return error.PlanTooDeep;
    switch (value) {
        .array => |array| for (array.items) |v| try checkDepth(v, depth + 1),
        .object => |object| for (object.values()) |v| try checkDepth(v, depth + 1),
        else => {},
    }
}

/// Only the join engine binds the name-based build/probe description.
pub fn decodeJoin(a: std.mem.Allocator, value: std.json.Value) !syntax.Join {
    try checkDepth(value, 0);
    return std.json.parseFromValueLeaky(syntax.Join, a, value, .{}) catch |err| {
        if (err == error.OutOfMemory) return err;
        return error.InvalidBoundPlan;
    };
}

pub const KeySpan = struct { low: i64, high: i64 };

pub fn decodeAlignment(a: std.mem.Allocator, value: std.json.Value) !types.AlignedJoin {
    try checkDepth(value, 0);
    const s = std.json.parseFromValueLeaky(types.AlignedJoin, a, value, .{}) catch |err| {
        if (err == error.OutOfMemory) return err;
        return error.AlignedJoinBadRange;
    };
    if (s.low == null or s.high == null or s.low.? > s.high.? or s.build.of != null or s.build.start > s.build.end)
        return error.AlignedJoinBadRange;
    return s;
}

/// Equality at a row-group boundary is common for an N:1 probe. Wider overlaps cannot prove alignment.
pub fn ordered(spans: []const KeySpan) !void {
    for (spans, 0..) |s, i| {
        if (s.low > s.high) return error.AlignedJoinUnordered;
        if (i > 0 and (s.low < spans[i - 1].high or s.high < spans[i - 1].high)) return error.AlignedJoinUnordered;
    }
}

pub fn keyIntervals(a: std.mem.Allocator, spans: []const KeySpan, workers: usize) ![]const KeySpan {
    try ordered(spans);
    if (workers == 0 or spans.len == 0) return error.AlignedJoinNoKeys;
    const n = @min(workers, spans.len);
    var out: std.ArrayList(KeySpan) = .empty;
    var low = spans[0].low;
    for (0..n) |i| {
        const high = spans[(i + 1) * spans.len / n - 1].high;
        if (high < low) continue;
        try out.append(a, .{ .low = low, .high = high });
        if (high == std.math.maxInt(i64)) break;
        low = high + 1;
    }
    return out.toOwnedSlice(a);
}

/// Includes both groups when a key is shared at their boundary. The row predicate owns the boundary exactly once.
pub fn overlapping(spans: []const KeySpan, interval: KeySpan) types.RowGroupRange {
    var start: usize = 0;
    var end = spans.len;
    while (start < end) {
        const mid = start + (end - start) / 2;
        if (spans[mid].high < interval.low) start = mid + 1 else end = mid;
    }
    const first = start;
    end = spans.len;
    while (start < end) {
        const mid = start + (end - start) / 2;
        if (spans[mid].low <= interval.high) start = mid + 1 else end = mid;
    }
    return .{ .start = @intCast(first), .end = @intCast(start) };
}

fn spansOf(a: std.mem.Allocator, meta: *const schema.FileMetaData, key: []const u8) ![]const KeySpan {
    const leaf = try metadata.resolveColumn(meta, key);
    const element = metadata.leafSchemaElement(meta, leaf) orelse return error.AlignedJoinKeyType;
    if ((lookup.KeyDomain.of(element) orelse return error.AlignedJoinKeyType) != .signed) return error.AlignedJoinKeyType;
    const spans = try a.alloc(KeySpan, meta.row_groups.items.len);
    for (meta.row_groups.items, spans) |*rg, *out| {
        const stats = statistics.chunkStats(rg, leaf, meta, .corroborated);
        if (stats.null_count == null or stats.null_count.? != 0) return error.AlignedJoinMissingStats;
        const bounds = stats.bounds orelse return error.AlignedJoinMissingStats;
        out.* = switch (element.type.?) {
            .INT32 => if (bounds.min.len == 4 and bounds.max.len == 4) .{ .low = std.mem.readInt(i32, bounds.min[0..4], .little), .high = std.mem.readInt(i32, bounds.max[0..4], .little) } else return error.AlignedJoinMissingStats,
            .INT64 => if (bounds.min.len == 8 and bounds.max.len == 8) .{ .low = std.mem.readInt(i64, bounds.min[0..8], .little), .high = std.mem.readInt(i64, bounds.max[0..8], .little) } else return error.AlignedJoinMissingStats,
            else => return error.AlignedJoinKeyType,
        };
    }
    try ordered(spans);
    return spans;
}

const KeyFile = struct { spans: []const KeySpan, snapshot: types.SourceSnapshot };
fn keyFile(ctx: types.Context, a: std.mem.Allocator, args: types.QueryArgs, path: []const u8, key: []const u8) !KeyFile {
    if (!std.mem.startsWith(u8, path, "s3://")) return error.AlignedJoinNeedsS3;
    var footer_args = args;
    footer_args.inputs = &.{path};
    footer_args.filter = null;
    footer_args.plan_source = null;
    footer_args.join = null;
    footer_args.row_groups = null;
    footer_args.pin_input_generation = true;
    var opened = try input.openInputs(ctx, a, footer_args, .{ .limit = args.max_memory, .footer_only = true, .footer_probe = s3_fetch.FOOTER_PROBE_MIN });
    defer opened.deinit();
    const metas = try input.materializeMetas(a, opened, args.diag, null);
    const snapshot = opened.snapshots[0] orelse return error.JoinBuildNoSnapshot;
    if (snapshot.etag.len == 0 or std.mem.startsWith(u8, snapshot.etag, "W/")) return error.JoinBuildNoSnapshot;
    return .{ .spans = try spansOf(a, &metas[0], key), .snapshot = snapshot };
}

/// The existing Lambda preparation seam carries footer-derived physical selections, never exchanged rows.
pub fn prepareAligned(ctx: types.Context, args: types.QueryArgs, query_frags: FanoutQuery, join: syntax.Join, workers: usize, result_limit: usize) ![]u8 {
    var ledger: memory.SharedBudget = .{ .limit = args.max_memory };
    var charged: memory.Charged = .{ .child = ctx.gpa, .budget = &ledger };
    var state = std.heap.ArenaAllocator.init(charged.allocator());
    defer state.deinit();
    const a = state.allocator();
    var read_ctx = ctx;
    read_ctx.pool_gpa = ctx.pool_gpa orelse ctx.gpa;
    read_ctx.gpa = charged.allocator();
    _ = try mergeable(a, query_frags.aggregate orelse return error.EmptyAggregate, query_frags.group_by, query_frags.filter);
    const facts = try a.alloc(KeyFile, args.inputs.len);
    var all: std.ArrayList(KeySpan) = .empty;
    const snapshots = try a.alloc(?types.SourceSnapshot, args.inputs.len);
    for (args.inputs, facts, snapshots) |path, *fact, *snapshot| {
        fact.* = try keyFile(read_ctx, a, args, path, join.fk);
        snapshot.* = fact.snapshot;
        try all.appendSlice(a, fact.spans);
    }
    std.mem.sort(KeySpan, all.items, {}, struct {
        fn less(_: void, x: KeySpan, y: KeySpan) bool {
            return x.low < y.low or (x.low == y.low and x.high < y.high);
        }
    }.less);
    const intervals = try keyIntervals(a, all.items, workers);
    const build_file = try keyFile(read_ctx, a, args, join.build.path, join.build.key);
    const Selection = struct { alignment: types.AlignedJoin, row_groups: []const [2]u32 };
    const selections = try a.alloc(Selection, intervals.len);
    for (intervals, selections) |interval, *selection| {
        const ranges = try a.alloc([2]u32, facts.len);
        for (facts, ranges) |fact, *range| {
            const r = overlapping(fact.spans, interval);
            range.* = .{ r.start, r.end };
        }
        selection.* = .{
            .alignment = .{ .low = interval.low, .high = interval.high, .build = overlapping(build_file.spans, interval), .build_snapshot = build_file.snapshot, .probes = snapshots },
            .row_groups = ranges,
        };
    }
    const json = try std.json.Stringify.valueAlloc(a, .{ .aligned_join_version = 1, .selections = selections }, .{});
    if (json.len > result_limit) return error.ResultTooLarge;
    return ctx.gpa.dupe(u8, json);
}

/// Adds a physical key restriction without rebuilding user SQL or changing the common merge contract.
pub fn intervalFilter(a: std.mem.Allocator, base: ?syntax.Predicate, key: []const u8, low: ?i64, high: ?i64) !?syntax.Predicate {
    if (low != null and high != null and low.? > high.?) return error.AlignedJoinBadRange;
    var items: std.ArrayList(syntax.Predicate) = .empty;
    if (base) |p| try items.append(a, p);
    if (low) |n| try items.append(a, .{ .comparison = .{
        .operand = .{ .column = key },
        .op = .GtEq,
        .value = .{ .flag = try std.fmt.allocPrint(a, "{d}", .{n}) },
    } });
    if (high) |n| try items.append(a, .{ .comparison = .{
        .operand = .{ .column = key },
        .op = .LtEq,
        .value = .{ .flag = try std.fmt.allocPrint(a, "{d}", .{n}) },
    } });
    return if (items.items.len == 0) null else .{ .and_ = try items.toOwnedSlice(a) };
}

/// `sum(n + 1 + ... + 1)` with `links` additions, built by a loop.
fn chainQuery(a: std.mem.Allocator, links: usize) !syntax.Query {
    const one = try a.create(syntax.Expr);
    one.* = .{ .number = .{ .token = "1", .floating = false } };
    var at = try a.create(syntax.Expr);
    at.* = .{ .column = "n" };
    for (0..links) |_| {
        const next = try a.create(syntax.Expr);
        next.* = .{ .binary = .{ .op = .add, .left = at, .right = one } };
        at = next;
    }
    const calls = try a.alloc(syntax.Aggregate, 1);
    calls[0] = .{ .func = .sum, .arg = at.*, .where = null, .alias = "_a0", .default_name = null };
    return .{ .aggregate = true, .calls = calls };
}

/// A join whose one build filters through `nots` NOTs: a join as deep as a request can make one.
fn nestedJoin(a: std.mem.Allocator, nots: usize) !syntax.Join {
    var at = try a.create(syntax.Predicate);
    at.* = .{ .boolean = "true" };
    for (0..nots) |_| {
        const next = try a.create(syntax.Predicate);
        next.* = .{ .not_ = at };
        at = next;
    }
    return .{ .kind = .inner, .fk = "fk", .build = .{ .path = "o.parquet", .key = "k", .filter = at.* } };
}

test "fanout plan: a plan is written in a version that can carry it, and refused as PlanTooDeep before a record is built" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const shallow = try chainQuery(a, 20);
    const deep = try chainQuery(a, 400);
    try std.testing.expect((try encode(a, &shallow, plan_v1)) == .v1);
    try std.testing.expect((try encode(a, &shallow, plan_v2)) == .v2);
    try std.testing.expectError(error.UnsupportedPlanVersion, encode(a, &shallow, 3));
    try std.testing.expectError(error.UnsupportedPlanVersion, encode(a, &shallow, 0));
    // A chain version 1 cannot carry is version 2's whole: it is written and read back, link for link.
    try std.testing.expectError(error.PlanTooDeep, encode(a, &deep, plan_v1));
    const text = try std.json.Stringify.valueAlloc(a, try encode(a, &deep, plan_v2), .{});
    const back = try decode(a, try std.json.parseFromSliceLeaky(std.json.Value, a, text, .{}), plan_v2);
    var at: *const syntax.Expr = &back.calls[0].arg.?;
    var links: usize = 0;
    while (at.* == .binary) : (at = at.binary.left) links += 1;
    try std.testing.expectEqual(@as(usize, 400), links);
    // The join counts, in either version: expressions that are shallow do not make the plan so.
    var joined = shallow;
    joined.join = try nestedJoin(a, 20);
    try std.testing.expect((try encode(a, &joined, plan_v1)) == .v1);
    try std.testing.expect((try encode(a, &joined, plan_v2)) == .v2);
    joined.join = try nestedJoin(a, 300);
    try std.testing.expectError(error.PlanTooDeep, encode(a, &joined, plan_v1));
    try std.testing.expectError(error.PlanTooDeep, encode(a, &joined, plan_v2));
}

test "fanout plan: a preparation version 1 cannot carry is refused from its fragments, before any input, and only for version 1" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var long: std.Io.Writer.Allocating = .init(a);
    try long.writer.writeAll("sum(n");
    for (0..400) |_| try long.writer.writeAll(" + 1");
    try long.writer.writeAll(") AS s");
    try std.testing.expectError(error.PlanTooDeep, refuseUnwritable(a, long.written(), null, null, plan_v1));
    try refuseUnwritable(a, long.written(), null, null, plan_v2);
    try refuseUnwritable(a, "sum(n + 1) AS s", "b AS g", "n > 1", plan_v1);
    // A fragment that does not parse, or is no merge, is the worker's to name, as it always was.
    for ([_][]const u8{ "sum(", "median(n) AS m", "", "nonesuch(n)" }) |text| try refuseUnwritable(a, text, null, null, plan_v1);
}

test "fanout plan: settled column types survive the wire, and a request's own nonsense is refused" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const plain: schema.SchemaElement = .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "t",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    var stamp = plain;
    stamp.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } };
    var dec = plain;
    dec.type = .FIXED_LEN_BYTE_ARRAY;
    dec.type_length = 16;
    dec.logical_type = .{ .DECIMAL = .{ .precision = 22, .scale = 3 } };
    const sent = [_]column_types.Settled{
        .{ .column = 0, .element = plain },
        .{ .column = 3, .element = stamp },
        .{ .column = 9, .element = dec },
    };
    const json = try std.json.Stringify.valueAlloc(a, try encodeColumnTypes(a, &sent), .{});
    const got = try decodeColumnTypes(a, try std.json.parseFromSliceLeaky(std.json.Value, a, json, .{}));
    for (&sent, got) |*s, *g| {
        try std.testing.expectEqual(s.column, g.column);
        try std.testing.expectEqual(s.element.type, g.element.type);
        try std.testing.expectEqual(s.element.type_length, g.element.type_length);
        try std.testing.expect(s.element.sameAnnotation(&g.element));
    }
    for ([_][]const u8{
        "[1]",
        "[{\"column\":0}]",
        "[{\"column\":-1,\"element\":\"AA==\"}]",
        "[{\"column\":0,\"element\":\"!\"}]",
        "[{\"column\":0,\"element\":\"FQ==\"}]",
    }) |bad| {
        const value = try std.json.parseFromSliceLeaky(std.json.Value, a, bad, .{});
        if (decodeColumnTypes(a, value)) |_| return error.TestUnexpectedResult else |_| {}
    }
}

test "fanout plan: a digest is over the JSON the plan has always had, hashed as it is written" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Sha = std.crypto.hash.sha2.Sha256;
    const Case = struct { aggregate: []const u8, group_by: ?[]const u8 = null, filter: ?[]const u8 = null, join: bool = false };
    for ([_]Case{
        .{ .aggregate = "count(*) AS c" },
        .{ .aggregate = "sum(CASE WHEN n IS NULL THEN 0 ELSE n + 1 END) AS s, avg(x) AS a", .group_by = "b AS g", .filter = "n > 1 AND s LIKE 'k%'" },
        .{ .aggregate = "sum(n) AS s", .join = true },
    }) |c| {
        var m = try mergeable(a, c.aggregate, c.group_by, c.filter);
        if (c.join) m.query.join = try nestedJoin(a, 20);
        // What the plan's digest was before it was streamed: the typed writer's text, hashed whole.
        const text = try std.json.Stringify.valueAlloc(a, m.query, .{});
        var hash: [32]u8 = undefined;
        Sha.hash(text, &hash, .{});
        const members = try partialMembers(a, a, m);
        try std.testing.expect(std.mem.indexOf(u8, members, &std.fmt.bytesToHex(hash[0..16].*, .lower)) != null);
    }
    // Past what version 1 carries in a response, a digest is still over version 1's JSON as far as a worker of the
    // integration base could have answered one (`digest_v1_max`): below, the splice tests hold the text.
    var deep = try mergeable(a, "sum(n) AS s", null, null);
    deep.query = try chainQuery(a, 400);
    const v2_text = try std.json.Stringify.valueAlloc(a, try encode(a, &deep.query, plan_v2), .{});
    var hash: [32]u8 = undefined;
    Sha.hash(v2_text, &hash, .{});
    try std.testing.expect(std.mem.indexOf(u8, try partialMembers(a, a, deep), &std.fmt.bytesToHex(hash[0..16].*, .lower)) != null);
    // A join nested past anything a request can carry, past what a version 2 writer holds, is refused by name.
    var wide = try mergeable(a, "sum(n) AS s", null, null);
    wide.query.join = try nestedJoin(a, plan_flat.digest_v1_max + 50);
    try std.testing.expectError(error.PlanTooDeep, partialMembers(a, a, wide));
}

/// The text a plan nesting `depth` levels of one repeated unit has, from std's own text of the plan at one level: the unit
/// is what `make(1)` adds around the innermost part `make(0)` writes, found by the marker only that part holds, so the
/// text at any depth is `before` ++ `open`^depth ++ innermost ++ `close`^depth ++ `after`. The text at a small depth is
/// checked against std's by the caller, so the formula is std's wherever std can be asked, and holds at any depth.
const Pumped = struct {
    before: []const u8,
    open: []const u8,
    inner: []const u8,
    close: []const u8,
    after: []const u8,

    fn text(self: Pumped, a: std.mem.Allocator, depth: usize) ![]u8 {
        var out: std.Io.Writer.Allocating = .init(a);
        try out.writer.writeAll(self.before);
        for (0..depth) |_| try out.writer.writeAll(self.open);
        try out.writer.writeAll(self.inner);
        for (0..depth) |_| try out.writer.writeAll(self.close);
        try out.writer.writeAll(self.after);
        return out.toOwnedSlice();
    }
};

/// `base` is std's text of the innermost part alone (found inside `at0`, the text at depth 0, by `marker`), and `at1` is
/// the text at depth 1: the text only grows by the unit around that part.
fn pump(at0: []const u8, at1: []const u8, marker: []const u8) !Pumped {
    const start = std.mem.indexOf(u8, at0, marker) orelse return error.TestUnexpectedResult;
    const before = at0[0..start];
    const after_marker = at0[start + marker.len ..];
    // At depth 1 the same prefix and suffix surround the unit and the marker.
    if (!std.mem.startsWith(u8, at1, before) or !std.mem.endsWith(u8, at1, after_marker)) return error.TestUnexpectedResult;
    const middle = at1[before.len .. at1.len - after_marker.len];
    const at = std.mem.indexOf(u8, middle, marker) orelse return error.TestUnexpectedResult;
    return .{ .before = before, .open = middle[0..at], .inner = marker, .close = middle[at + marker.len ..], .after = after_marker };
}

fn notsQuery(a: std.mem.Allocator, nots: usize) !syntax.Query {
    var at = try a.create(syntax.Predicate);
    at.* = .{ .boolean = "zz-marker" };
    for (0..nots) |_| {
        const next = try a.create(syntax.Predicate);
        next.* = .{ .not_ = at };
        at = next;
    }
    return .{ .aggregate = true, .join = .{ .kind = .inner, .fk = "fk", .build = .{ .path = "o.parquet", .key = "k", .filter = at.* } } };
}

/// A join whose builds nest `depth` deep through `semis`, each level a build with a semi join to the next.
fn snowflakeQuery(a: std.mem.Allocator, depth: usize) !syntax.Query {
    var build: syntax.Build = .{ .path = "zz-leaf.parquet", .key = "k" };
    for (0..depth) |_| {
        const semis = try a.alloc(syntax.Semi, 1);
        semis[0] = .{ .fk = "fk", .build = build };
        build = .{ .path = "o.parquet", .key = "k", .semis = semis };
    }
    return .{ .aggregate = true, .join = .{ .kind = .inner, .fk = "fk", .build = build } };
}

fn deepText(a: std.mem.Allocator, query: syntax.Query) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(a);
    try plan_flat.writeDeep(&out.writer, query);
    return out.toOwnedSlice();
}

test "fanout plan: a join that nests past the checked writer is written as std writes it, and hashed as the integration base hashed it" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Sha = std.crypto.hash.sha2.Sha256;
    const Family = struct { marker: []const u8, make: *const fn (std.mem.Allocator, usize) anyerror!syntax.Query, deep: []const usize };
    // The innermost part of each family, as std writes it alone: the one thing at depth 0 that the unit is found around.
    const leaf_build: syntax.Build = .{ .path = "zz-leaf.parquet", .key = "k" };
    for ([_]Family{
        // A chain of NOTs in a build's filter, and a snowflake of builds through `semis`: each level is one container, or three.
        .{ .marker = "{\"boolean\":\"zz-marker\"}", .make = notsQuery, .deep = &.{ 253, 280, 301 } },
        .{ .marker = try std.json.Stringify.valueAlloc(a, leaf_build, .{}), .make = snowflakeQuery, .deep = &.{ 86, 95, 100 } },
    }) |f| {
        // The unit, from std's text at depths 0 and 1; and the formula against std's text at every depth std can write.
        const at0 = try std.json.Stringify.valueAlloc(a, try f.make(a, 0), .{});
        const at1 = try std.json.Stringify.valueAlloc(a, try f.make(a, 1), .{});
        const pumped = try pump(at0, at1, f.marker);
        for (0..40) |depth| {
            const query = try f.make(a, depth);
            const std_text = try std.json.Stringify.valueAlloc(a, query, .{});
            try std.testing.expectEqualStrings(std_text, try pumped.text(a, depth));
            try std.testing.expectEqualStrings(std_text, try deepText(a, query));
        }
        // Past 256 containers: no std to ask in a checked build, so the formula is the text, and the digest is its hash.
        for (f.deep) |depth| {
            const query = try f.make(a, depth);
            const nesting = try plan_flat.v1Nesting(a, &query);
            try std.testing.expect(nesting > plan_flat.stringify_depth and nesting <= plan_flat.digest_v1_max);
            const want = try pumped.text(a, depth);
            try std.testing.expectEqualStrings(want, try deepText(a, query));
            var hash: [32]u8 = undefined;
            Sha.hash(want, &hash, .{});
            var m = try mergeable(a, "sum(n) AS s", null, null);
            m.query = query;
            try std.testing.expect(std.mem.indexOf(u8, try partialMembers(a, a, m), &std.fmt.bytesToHex(hash[0..16].*, .lower)) != null);
        }
    }
}

test "fanout aligned: equal-key boundaries have one owner; overlap refuses; INT64 edge does not wrap" {
    const a = std.testing.allocator;
    const spans = [_]KeySpan{ .{ .low = -9, .high = 1 }, .{ .low = 1, .high = 4 }, .{ .low = 8, .high = std.math.maxInt(i64) } };
    const intervals = try keyIntervals(a, &spans, 3);
    defer a.free(intervals);
    try std.testing.expectEqual(@as(usize, 3), intervals.len);
    try std.testing.expectEqual(@as(i64, 2), intervals[1].low);
    try std.testing.expectEqual(@as(u32, 1), overlapping(&spans, intervals[0]).end - 1);
    try std.testing.expectEqual(@as(u32, 1), overlapping(&spans, intervals[1]).start);
    try std.testing.expectError(error.AlignedJoinUnordered, ordered(&.{ .{ .low = 0, .high = 4 }, .{ .low = 3, .high = 9 } }));
    const tied = try keyIntervals(a, &.{ .{ .low = 1, .high = 1 }, .{ .low = 1, .high = 1 } }, 2);
    defer a.free(tied);
    try std.testing.expectEqual(@as(usize, 1), tied.len);
}
