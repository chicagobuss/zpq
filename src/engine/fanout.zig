//! Coordinator primitives. Transport owns connections; query arenas own every decoded value.
const std = @import("std");
const diag = @import("../core/diag.zig");
const fanout_plan = @import("fanout_plan.zig");
const syntax = @import("../core/expr/syntax.zig");
const types = @import("types.zig");
const expr_agg = @import("../core/expr/agg.zig");
const expr_ast = @import("../core/expr/ast.zig");
const text_format = @import("../core/expr/text_format.zig");
const V = std.json.Value;
const A = std.mem.Allocator;

/// Fractional runs cover each input independently of the worker's actual footer count.
pub const Run = struct { input: usize, start: u64, end: u64, of: u64 };
pub const Split = struct { runs: []const Run };

/// Cuts the inputs' row groups into at most `workers` contiguous parts of near-equal weight, none of them empty. `counts`
/// holds each input's row groups, spread evenly over its weight; without `weights` every row group weighs the same.
pub fn split(a: A, counts: []const u64, weights: ?[]const u64, workers: usize) ![]const Split {
    if (workers == 0 or counts.len == 0) return error.NoWorkersOrInputs;
    if (weights) |w| if (w.len != counts.len) return error.InvalidCounts;
    const total = try totalOf(counts, 1);
    const weight = if (weights) |w| try totalOf(w, 1) else total;
    const n: usize = @intCast(@min(workers, total));
    const out = try a.alloc(Split, n);
    var input: usize = 0;
    var file_base: u64 = 0;
    // The file the next cut falls in, with the row groups and the weight before it.
    var at: struct { input: usize = 0, units: u64 = 0, weight: u64 = 0 } = .{};
    var pos: u64 = 0;
    for (out, 1..) |*part, k| {
        const target: u64 = @intCast(@as(u128, k) * weight / n);
        const hi = while (true) {
            const units = @max(1, counts[at.input]);
            const heavy = if (weights) |w| @max(1, w[at.input]) else units;
            const into = target - at.weight;
            if (into <= heavy) break at.units + @as(u64, @intCast((@as(u128, into) * units + heavy / 2) / heavy));
            at = .{ .input = at.input + 1, .units = at.units + units, .weight = at.weight + heavy };
        };
        // One row group at least for this part, and for each part after it.
        const end_pos = std.math.clamp(hi, pos + 1, total - (n - k));
        var runs: std.ArrayList(Run) = .empty;
        while (pos < end_pos) {
            const units = @max(1, counts[input]);
            const file_end = file_base + units;
            if (pos >= file_end) {
                file_base = file_end;
                input += 1;
                continue;
            }
            const end = @min(end_pos, file_end);
            try runs.append(a, .{ .input = input, .start = pos - file_base, .end = end - file_base, .of = units });
            pos = end;
        }
        part.* = .{ .runs = try runs.toOwnedSlice(a) };
    }
    return out;
}

/// The sum of `values`, each counted as at least `least`.
fn totalOf(values: []const u64, least: u64) !u64 {
    var total: u64 = 0;
    for (values) |v| total = try std.math.add(u64, total, @max(least, v));
    return total;
}

/// What a worker reads before another is worth its cost. Each spends about a tenth of a second opening files and
/// draining its last requests: shares this size cost a tenth more worker time in all than far larger ones, and shares
/// of half this size a fifth more. A Lambda sandbox also slows down after a burst of reading
/// (docs/lambda_capabilities.md), which a share this size mostly stays within.
const worker_bytes: u64 = 128 << 20;
/// A query too small to fill `few_workers` at `worker_bytes` is still answered sooner by them, until they read so
/// little that the fixed tenth of a second is most of their time.
const few_workers: usize = 32;
const few_worker_bytes: u64 = 16 << 20;
/// Opening a file costs a round trip, one of several in flight: a worker could have read about this much instead.
const file_bytes: u64 = 256 << 10;
/// Stands in for what a query reads of one row group when no footer has been read: a few of the columns of a 128 MiB
/// row group. It only ever adds workers.
const unread_row_group_bytes: u64 = 8 << 20;

/// How many workers read `bytes` when the caller names no number. More than `concurrency` would queue for one another,
/// and a worker's second piece costs its fixed time again.
fn width(bytes: u64, concurrency: usize) usize {
    const few = @min(few_workers, bytes / few_worker_bytes);
    return @intCast(@max(1, few, @min(concurrency, bytes / worker_bytes)));
}

/// `width` for inputs whose footers nobody has read: `row_groups` of them, or as many as there are files.
fn unreadWidth(row_groups: u64, concurrency: usize) usize {
    return @max(few_workers, width(row_groups *| unread_row_group_bytes, concurrency));
}

/// No provider types cross the seam. Every call returns bytes allocated from its own request arena.
pub const Transport = struct {
    ctx: *anyopaque,
    /// The structured plan versions every endpoint advertised, bit `v` for version `v`, or 0 if not known yet. Set only
    /// where the answer cannot change under the caller: a pinned Lambda version.
    plan_versions: ?*u8 = null,
    aligned_v1: ?*bool = null,
    /// How many distinct workers `invoke` reaches: invocation `i` goes to endpoint `i % endpoints`, so a capability
    /// asked of each index below this has asked each one.
    endpoints: usize = 1,
    invoke: *const fn (*anyopaque, A, usize, []const u8) anyerror![]const u8,
};

/// The highest structured plan version every worker advertises (`fanout_plan.plan_v1`, `plan_v2`): the coordinator
/// sends it to all of them, so a plan reaches no worker that cannot read it. What a worker does not say it does not do:
/// a capability answer without `prepare_aggregate_version` 1 or without `structured_plan_versions`, a list with no
/// version this build speaks, and a fleet with none in common are all `UnsupportedPlanVersion`, and nothing is read as
/// implicit version 1. An answer that is no object, or whose `structured_plan_versions` is present and no array, is no
/// capability answer: `InvalidWorkerResponse`. Whether a plan fits the version chosen is for the caller
/// (`fanout_plan.refuseUnwritable`) and, for a direct request, the worker (`fanout_plan.encode`).
fn planVersion(a: A, transport: Transport) !u32 {
    const all: u8 = (1 << fanout_plan.plan_v1) | (1 << fanout_plan.plan_v2);
    var common: u8 = if (transport.plan_versions) |known| known.* else 0;
    if (common == 0) {
        common = all;
        for (0..@max(1, transport.endpoints)) |endpoint| {
            const asked = "{\"operation\":\"capabilities\"}";
            const cap = try parse(a, try transport.invoke(transport.ctx, a, endpoint, asked));
            if (cap != .object) return error.InvalidWorkerResponse;
            const version = cap.object.get("prepare_aggregate_version") orelse return error.UnsupportedPlanVersion;
            if (version != .number_string or !std.mem.eql(u8, version.number_string, "1"))
                return error.UnsupportedPlanVersion;
            const listed = cap.object.get("structured_plan_versions") orelse return error.UnsupportedPlanVersion;
            if (listed != .array) return error.InvalidWorkerResponse;
            var has: u8 = 0;
            for (listed.array.items) |v| {
                if (v != .number_string) continue;
                inline for (.{ fanout_plan.plan_v1, fanout_plan.plan_v2 }) |known| {
                    if (std.mem.eql(u8, v.number_string, std.fmt.comptimePrint("{d}", .{known}))) has |= 1 << known;
                }
            }
            common &= has;
        }
        if (common == 0) return error.UnsupportedPlanVersion;
        if (transport.plan_versions) |known| known.* = common;
    }
    return if (common & (1 << fanout_plan.plan_v2) != 0) fanout_plan.plan_v2 else fanout_plan.plan_v1;
}

pub fn parse(a: A, bytes: []const u8) !V {
    return std.json.parseFromSliceLeaky(V, a, bytes, .{ .parse_numbers = false });
}

fn member(v: V, key: []const u8) !V {
    if (v != .object) return error.InvalidWorkerResponse;
    return v.object.get(key) orelse error.InvalidWorkerResponse;
}
fn string(v: V) ![]const u8 {
    if (v != .string) return error.InvalidWorkerResponse;
    return v.string;
}
fn array(v: V) ![]V {
    if (v != .array) return error.InvalidWorkerResponse;
    return v.array.items;
}
fn object() V {
    return .{ .object = .{} };
}
/// A request member that is text, or null where it is absent or anything else: the worker names a member that is wrong.
fn optionalText(request: V, key: []const u8) ?[]const u8 {
    const v = request.object.get(key) orelse return null;
    return if (v == .string) v.string else null;
}
fn put(a: A, v: *V, key: []const u8, value: V) !void {
    try v.object.put(a, key, value);
}
fn seq(a: A) V {
    return .{ .array = std.json.Array.init(a) };
}
fn text(v: []const u8) V {
    return .{ .string = v };
}
fn number(a: A, n: anytype) !V {
    return .{ .number_string = try std.fmt.allocPrint(a, "{d}", .{n}) };
}
fn equal(a: A, left: V, right: V) !bool {
    const l = try std.json.Stringify.valueAlloc(a, left, .{});
    const r = try std.json.Stringify.valueAlloc(a, right, .{});
    return std.mem.eql(u8, l, r);
}

pub fn partialPayload(a: A, request: V, part: Split) ![]const u8 {
    const inputs = try array(try member(request, "inputs"));
    var top = object();
    for (request.object.keys(), request.object.values()) |key, value| {
        var omit = false;
        for ([_][]const u8{ "inputs", "aggregate", "group_by", "filter", "sql", "row_groups", "operation", "plan_version", "plan", "join" }) |k| {
            if (std.mem.eql(u8, key, k)) omit = true;
        }
        if (!omit) try put(a, &top, key, value);
    }
    var partial = object();
    var urls = seq(a);
    var ranges = seq(a);
    for (part.runs) |r| {
        if (r.input >= inputs.len) return error.InvalidSplit;
        try urls.array.append(inputs[r.input]);
        var range = seq(a);
        for ([_]u64{ r.start, r.end, r.of }) |n| try range.array.append(try number(a, n));
        try ranges.array.append(range);
    }
    try put(a, &partial, "inputs", urls);
    try put(a, &partial, "row_groups", ranges);
    try put(a, &partial, "aggregate", try member(request, "aggregate"));
    for ([_][]const u8{ "group_by", "filter", "join" }) |key| {
        if (request.object.get(key)) |v| try put(a, &partial, key, v);
    }
    const joined = if (request.object.get("join")) |v| v != .null else false;
    try put(a, &top, "operation", text(if (joined) "partial_join_aggregate" else "partial_aggregate"));
    try put(a, &top, "plan_version", try number(a, 1));
    try put(a, &top, "partial", partial);
    return std.json.Stringify.valueAlloc(a, top, .{});
}

fn selectSnapshots(a: A, sources: V, inputs: []const V) !V {
    var out = object();
    for (inputs) |input| {
        const path = try string(input);
        if (@import("../core/remote_url.zig").isRemoteUrl(path)) try put(a, &out, path, try member(sources, path));
    }
    return out;
}

fn alignedPayload(a: A, request: V, selection: V) ![]const u8 {
    // Share the partial envelope; preparation supplies exact physical ranges instead of fractions.
    const inputs = try array(try member(request, "inputs"));
    const runs = try a.alloc(Run, inputs.len);
    for (runs, 0..) |*r, i| r.* = .{ .input = i, .start = 0, .end = 1, .of = 1 };
    var top = try parse(a, try partialPayload(a, request, .{ .runs = runs }));
    var partial = try member(top, "partial");
    try put(a, &partial, "row_groups", try member(selection, "row_groups"));
    try put(a, &partial, "alignment", try member(selection, "alignment"));
    try put(a, &top, "partial", partial);
    try put(a, &top, "operation", text("partial_aligned_join_aggregate"));
    return std.json.Stringify.valueAlloc(a, top, .{});
}

fn checkWorker(answer: V) !void {
    if (answer != .object) return error.InvalidWorkerResponse;
    if (answer.object.get("error") == null) return;
    const reason = answer.object.get("reason") orelse return error.WorkerFailed;
    if (reason != .string) return error.WorkerFailed;
    if (std.mem.eql(u8, reason.string, "InputChanged") or std.mem.eql(u8, reason.string, "AlignedJoinSnapshotChanged"))
        return error.InputChanged;
    inline for (.{ error.SchemaMismatch, error.PlanMismatch, error.RowGroupOutOfRange, error.UnmergeableAggregate, error.UnsupportedPlanVersion, error.ConflictingPlanFields, error.PlanTooDeep, error.InvalidBoundPlan, error.JoinNotLocal, error.MemoryLimitExceeded, error.JoinBuildExceedsBudget, error.ReplicatedJoinNeedsS3, error.JoinBuildReadFailed, error.JoinBuildNoSnapshot, error.JoinIncompleteBuild, error.JoinBuildNotUnique, error.DuplicateBuildKey, error.JoinKeyType, error.JoinKeyRange, error.JoinNotInComposite, error.JoinPayloadType, error.ExceededMemoryBudget, error.AlignedJoinUnordered, error.AlignedJoinMissingStats, error.AlignedJoinKeyType, error.AlignedJoinNoKeys, error.AlignedJoinNeedsS3, error.AlignedJoinBadRange }) |err| {
        if (std.mem.eql(u8, reason.string, @errorName(err))) return err;
    }
    if (std.mem.eql(u8, reason.string, "MissingField")) return error.WorkerLacksPartialAggregate;
    return error.WorkerRefused;
}

fn checkWorkerInput(answer: V, changed: ?*diag.Text) !void {
    checkWorker(answer) catch |err| {
        if (err == error.InputChanged) if (changed) |out| {
            if (answer.object.get("input")) |input| if (input == .string) out.set(input.string);
        };
        return err;
    };
}

/// Each named worker pins its own reads. Require every partition to agree before any partial is merged.
fn agreeSources(a: A, answers: []const V, inputs: []const V, parts: []const Split, join: ?syntax.Join, changed: ?*diag.Text) !void {
    var seen: types.SourceSnapshots = .empty;
    for (answers, parts) |answer, part| {
        const reports = answer.object.get("source_snapshots") orelse return error.UnsupportedPlanVersion;
        const snapshots = try fanout_plan.decodeSnapshots(a, reports);
        for (part.runs) |r| try requireSource(snapshots, try string(inputs[r.input]));
        if (join) |j| {
            try requireBuildSources(snapshots, j.build);
            for (j.semis) |semi| try requireBuildSources(snapshots, semi.build);
            for (j.dims) |dim| try requireBuildSources(snapshots, dim.build);
        }
        var it = snapshots.iterator();
        while (it.next()) |snapshot| {
            const entry = try seen.getOrPut(a, snapshot.key_ptr.*);
            if (entry.found_existing) {
                if (!entry.value_ptr.same(snapshot.value_ptr.*)) {
                    if (changed) |out| out.set(snapshot.key_ptr.*);
                    return error.InputChanged;
                }
            } else entry.value_ptr.* = snapshot.value_ptr.*;
        }
    }
}

fn requireSource(snapshots: types.SourceSnapshots, path: []const u8) !void {
    if (@import("../core/remote_url.zig").isRemoteUrl(path) and !snapshots.contains(path)) return error.InvalidWorkerResponse;
}

fn requireBuildSources(snapshots: types.SourceSnapshots, build: syntax.Build) error{InvalidWorkerResponse}!void {
    try requireSource(snapshots, build.path);
    for (build.semis) |semi| try requireBuildSources(snapshots, semi.build);
    for (build.dims) |dim| try requireBuildSources(snapshots, dim.build);
}

/// The partial version this coordinator reads: 2, whose `avg_decimal` types every AVG over a DECIMAL. A partial of version
/// 1 has no such type, so a mean over it would be a float of its sum and count; it is refused, whatever its aggregates.
pub const partial_version = "2";

pub fn agree(a: A, answers: []const V) !void {
    if (answers.len == 0) return error.NoWorkerAnswers;
    for (answers) |answer| {
        try checkWorker(answer);
        const version = try member(answer, "partial_version");
        if (version != .number_string or !std.mem.eql(u8, version.number_string, partial_version))
            return error.UnsupportedPartialVersion;
        _ = try member(answer, "agg");
        _ = try string(try member(answer, "schema_fingerprint"));
        _ = try string(try member(answer, "plan_digest"));
        _ = try array(try member(answer, "aggregates"));
        _ = try array(try member(answer, "groups"));
        if (!try equal(a, try member(answer, "schema_fingerprint"), try member(answers[0], "schema_fingerprint")))
            return error.SchemaMismatch;
        if (!try equal(a, try member(answer, "plan_digest"), try member(answers[0], "plan_digest")))
            return error.PlanMismatch;
        for ([_][]const u8{ "aggregates", "groups", "avg_decimal" }) |key| {
            if (!try equal(a, try member(answer, key), try member(answers[0], key))) return error.MergeMismatch;
        }
        if ((try member(answer, "avg_decimal")) != .object) return error.InvalidWorkerResponse;
    }
}

// Preserve decimal JSON numbers rather than round each partial through f64. Bounded arithmetic refuses overflow.
const Decimal = struct {
    coefficient: i256,
    scale: i32,
    fn read(v: V) !Decimal {
        if (v != .number_string) return error.InvalidAggregateState;
        const raw = v.number_string;
        const e = std.mem.indexOfAny(u8, raw, "eE") orelse raw.len;
        const exp = if (e < raw.len) try std.fmt.parseInt(i32, raw[e + 1 ..], 10) else 0;
        var coefficient: i256 = 0;
        var scale: i32 = 0;
        var point = false;
        for (raw[0..e]) |ch| {
            if (ch == '-' or ch == '+') continue;
            if (ch == '.') {
                point = true;
                continue;
            }
            if (ch < '0' or ch > '9') return error.InvalidAggregateState;
            coefficient = try std.math.add(i256, try std.math.mul(i256, coefficient, 10), ch - '0');
            if (point) scale += 1;
        }
        if (raw[0] == '-') coefficient = -coefficient;
        return .{ .coefficient = coefficient, .scale = try std.math.sub(i32, scale, exp) };
    }
    fn aligned(self: Decimal, scale: i32) !i256 {
        const delta = try std.math.sub(i32, scale, self.scale);
        if (delta > 76) return error.Overflow;
        var c = self.coefficient;
        var n = delta;
        while (n > 0) : (n -= 1) c = try std.math.mul(i256, c, 10);
        return c;
    }
    fn value(self: Decimal, a: A) !V {
        return .{ .number_string = try std.fmt.allocPrint(a, "{d}e{d}", .{ self.coefficient, -@as(i64, self.scale) }) };
    }
};
fn specialFloat(v: V) ?f64 {
    if (v != .string) return null;
    if (std.mem.eql(u8, v.string, "Infinity")) return std.math.inf(f64);
    if (std.mem.eql(u8, v.string, "-Infinity")) return -std.math.inf(f64);
    if (std.mem.eql(u8, v.string, "NaN")) return std.math.nan(f64);
    return null;
}
fn jsonFloat(f: f64) V {
    if (std.math.isFinite(f)) return .{ .float = f };
    if (std.math.isNan(f)) return text("NaN");
    return text(if (f > 0) "Infinity" else "-Infinity");
}
fn floatValue(v: V) !f64 {
    return switch (v) {
        .float => |f| f,
        .number_string => |s| std.fmt.parseFloat(f64, s) catch return error.InvalidAggregateState,
        .string => specialFloat(v) orelse return error.InvalidAggregateState,
        else => error.InvalidAggregateState,
    };
}
fn finalizeSum(v: V) !V {
    if (v == .number_string) {
        const f = std.fmt.parseFloat(f64, v.number_string) catch return error.InvalidAggregateState;
        if (!std.math.isFinite(f)) return jsonFloat(f);
    }
    return v;
}
fn add(a: A, left: V, right: V) !V {
    if (left == .null) return right;
    if (right == .null) return left;
    if (left == .number_string and right == .number_string) {
        const exact = blk: {
            const l = Decimal.read(left) catch |err| break :blk err;
            const r = Decimal.read(right) catch |err| break :blk err;
            const scale = @max(l.scale, r.scale);
            const la = l.aligned(scale) catch |err| break :blk err;
            const ra = r.aligned(scale) catch |err| break :blk err;
            break :blk Decimal{ .coefficient = std.math.add(i256, la, ra) catch |err| break :blk err, .scale = scale };
        };
        if (exact) |d| return d.value(a) else |err| if (err != error.Overflow) return err;
    }
    return jsonFloat(try floatValue(left) + try floatValue(right));
}
fn compare(left: V, right: V) !std.math.Order {
    if (left == .number_string and right == .number_string) {
        const exact = blk: {
            const l = Decimal.read(left) catch |err| break :blk err;
            const r = Decimal.read(right) catch |err| break :blk err;
            const scale = @max(l.scale, r.scale);
            break :blk std.math.order(l.aligned(scale) catch |err| break :blk err, r.aligned(scale) catch |err| break :blk err);
        };
        if (exact) |ord| return ord else |err| if (err != error.Overflow) return err;
        return std.math.order(try floatValue(left), try floatValue(right));
    }
    const lf: ?f64 = if (left == .float) left.float else specialFloat(left);
    const rf: ?f64 = if (right == .float) right.float else specialFloat(right);
    if ((lf != null and (rf != null or right == .number_string)) or
        (rf != null and left == .number_string))
    {
        const l = lf orelse try floatValue(left);
        const r = rf orelse try floatValue(right);
        // DuckDB orders NaN after every other number, with NaN equal to NaN.
        if (std.math.isNan(l) or std.math.isNan(r))
            return if (std.math.isNan(l) == std.math.isNan(r)) .eq else if (std.math.isNan(l)) .gt else .lt;
        return std.math.order(l, r);
    }
    if (left == .string and right == .string) return std.mem.order(u8, left.string, right.string);
    if (left == .bool and right == .bool) return std.math.order(@intFromBool(left.bool), @intFromBool(right.bool));
    return error.InvalidAggregateState;
}
fn fold(a: A, acc: *V, row: V, aggs: []V) !void {
    for (aggs, 0..) |agg, i| {
        const key = try std.fmt.allocPrint(a, "_a{d}", .{i});
        const fn_name = try string(try member(agg, "function"));
        const v = try member(row, key);
        const old = acc.object.get(key) orelse .null;
        const result = if (std.mem.eql(u8, fn_name, "avg")) blk: {
            var state = object();
            const sum = try add(a, if (old == .null) .null else try member(old, "sum"), try member(v, "sum"));
            const count = try add(a, if (old == .null) .null else try member(old, "count"), try member(v, "count"));
            try put(a, &state, "sum", sum);
            try put(a, &state, "count", count);
            break :blk state;
        } else if (std.mem.eql(u8, fn_name, "sum") or std.mem.eql(u8, fn_name, "count"))
            try add(a, old, v)
        else if (std.mem.eql(u8, fn_name, "min") or std.mem.eql(u8, fn_name, "max")) blk: {
            if (v == .null) break :blk old;
            if (old == .null) break :blk v;
            const ordering = try compare(v, old);
            break :blk if ((ordering == .lt and std.mem.eql(u8, fn_name, "min")) or
                (ordering == .gt and std.mem.eql(u8, fn_name, "max"))) v else old;
        } else return error.UnsupportedMergeFunction;
        try put(a, acc, key, result);
    }
}
/// The mean of a merged AVG state, as a bare AVG answers it: over a DECIMAL (`input` the type of its values), the exact
/// sum over the count rounded once, half away from zero, to the scale `Dec.avg` gives that type, as a JSON number with
/// every digit; any other, a double.
fn mean(a: A, state: V, input: ?V) !V {
    const sum = try member(state, "sum");
    const count = try member(state, "count");
    if (sum == .null) return .null;
    const dec = input orelse {
        if (count != .number_string) return error.InvalidAggregateState;
        const n = std.fmt.parseFloat(f64, count.number_string) catch return error.InvalidAggregateState;
        return if (n == 0) .null else jsonFloat(try floatValue(sum) / n);
    };
    const precision = try smallInt(try member(dec, "precision"));
    const scale = try smallInt(try member(dec, "scale"));
    if (!expr_ast.Dec.valid(precision, scale)) return error.InvalidWorkerResponse;
    const arg: expr_ast.Dec = .{ .precision = @intCast(precision), .scale = @intCast(scale) };
    const n = try Decimal.read(count);
    const total = try Decimal.read(sum);
    if (n.scale != 0 or n.coefficient < 0 or n.coefficient > std.math.maxInt(u64) or total.scale > arg.scale)
        return error.InvalidAggregateState;
    if (n.coefficient == 0) return .null;
    const exact = std.math.cast(i192, try total.aligned(arg.scale)) orelse return error.Overflow;
    const result = arg.avg();
    const value = expr_agg.meanOf(exact, @intCast(n.coefficient), result.scale - arg.scale) catch return error.Overflow;
    var text_out: std.ArrayList(u8) = .empty;
    try text_format.writeDecimal(&text_out, a, value, result.scale);
    return .{ .number_string = try text_out.toOwnedSlice(a) };
}
fn smallInt(v: V) !i64 {
    if (v != .number_string) return error.InvalidWorkerResponse;
    return std.fmt.parseInt(i64, v.number_string, 10) catch error.InvalidWorkerResponse;
}
fn finish(a: A, acc: V, aggs: []V, groups: []V, avg_decimal: V) !V {
    var out = object();
    for (groups, 0..) |name, i| {
        try put(a, &out, try string(name), try member(acc, try std.fmt.allocPrint(a, "_g{d}", .{i})));
    }
    for (aggs, 0..) |agg, i| {
        const key = try std.fmt.allocPrint(a, "_a{d}", .{i});
        const fn_name = try string(try member(agg, "function"));
        var v = try member(acc, key);
        if (std.mem.eql(u8, fn_name, "avg"))
            v = try mean(a, v, avg_decimal.object.get(key))
        else if (std.mem.eql(u8, fn_name, "sum"))
            v = try finalizeSum(v);
        try put(a, &out, try string(try member(agg, "name")), v);
    }
    return out;
}
pub fn merge(a: A, answers: []const V) !V {
    try agree(a, answers);
    const aggs = try array(try member(answers[0], "aggregates"));
    const groups = try array(try member(answers[0], "groups"));
    const avg_decimal = try member(answers[0], "avg_decimal");
    for (groups) |group| _ = try string(group);
    for (aggs) |agg| {
        const function = try string(try member(agg, "function"));
        _ = try string(try member(agg, "name"));
        var supported = false;
        for ([_][]const u8{ "count", "sum", "min", "max", "avg" }) |name| {
            if (std.mem.eql(u8, function, name)) supported = true;
        }
        if (!supported) return error.UnsupportedMergeFunction;
    }
    if (groups.len == 0) {
        var acc = object();
        for (answers) |answer| try fold(a, &acc, try member(answer, "agg"), aggs);
        return finish(a, acc, aggs, groups, avg_decimal);
    }
    var table: std.array_hash_map.String(V) = .{};
    for (answers) |answer| for (try array(try member(answer, "agg"))) |row| {
        var keys = seq(a);
        for (groups, 0..) |_, i| try keys.array.append(try member(row, try std.fmt.allocPrint(a, "_g{d}", .{i})));
        const encoded = try std.json.Stringify.valueAlloc(a, keys, .{});
        const entry = try table.getOrPut(a, encoded);
        if (!entry.found_existing) {
            entry.value_ptr.* = object();
            for (keys.array.items, 0..) |key, i| try put(a, entry.value_ptr, try std.fmt.allocPrint(a, "_g{d}", .{i}), key);
        }
        try fold(a, entry.value_ptr, row, aggs);
    };
    var out = seq(a);
    for (table.values()) |acc| try out.array.append(try finish(a, acc, aggs, groups, avg_decimal));
    return out;
}

test "fanout: fractional split is contiguous, balanced and includes empty inputs" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const runs = try split(arena.allocator(), &.{ 3, 0, 2 }, null, 2);
    try std.testing.expectEqual(2, runs.len);
    try std.testing.expectEqualDeep(Run{ .input = 0, .start = 0, .end = 3, .of = 3 }, runs[0].runs[0]);
    try std.testing.expectEqual(2, runs[1].runs.len);
    try std.testing.expectEqual(1, runs[1].runs[0].of);
    // Planning huge footer hints must not allocate or iterate once per row group.
    try std.testing.expectEqual(3, (try split(arena.allocator(), &.{1 << 50}, null, 3)).len);
}

test "fanout: exact wide and decimal sum, AVG partial state, schema refusal" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const template =
        \\{"partial_version":2,"schema_fingerprint":"s","plan_digest":"p","groups":[],"avg_decimal":{},"aggregates":[{"function":"sum","name":"s"},{"function":"avg","name":"a"}],"agg":{"_a0":9007199254740993.01,"_a1":{"sum":12,"count":3}}}
    ;
    const v = try parse(a, template);
    const out = try merge(a, &.{ v, v });
    const sum = try Decimal.read(try member(out, "s"));
    try std.testing.expectEqual(@as(i256, 1801439850948198602), sum.coefficient);
    try std.testing.expectEqual(@as(f64, 4), (try member(out, "a")).float);
    var bad = try parse(a, template);
    try put(a, &bad, "schema_fingerprint", text("different"));
    try std.testing.expectError(error.SchemaMismatch, merge(a, &.{ v, bad }));
}

test "fanout: a DECIMAL AVG merges exactly and rounds once at the scale the type gives its mean" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // DECIMAL(10, 2) values: one worker's two (1.01 and 1.02), another's one (2.50), a third's none.
    const head =
        \\{"partial_version":2,"schema_fingerprint":"s","plan_digest":"p","groups":[],"avg_decimal":{"_a0":{"precision":10,"scale":2}},"aggregates":[{"function":"avg","name":"a"}],"agg":
    ;
    const two = try parse(a, head ++ \\{"_a0":{"sum":2.03,"count":2}}}
    );
    const one = try parse(a, head ++ \\{"_a0":{"sum":2.50,"count":1}}}
    );
    const none = try parse(a, head ++ \\{"_a0":{"sum":null,"count":0}}}
    );
    // 4.53 / 3 = 1.51 at DECIMAL(14, 6): the exact mean 1.510000, not a double of it.
    const out = try merge(a, &.{ two, one, none });
    try std.testing.expectEqualStrings("1.510000", (try member(out, "a")).number_string);
    // A tie at the result scale rounds away from zero: 1.01 and 1.02 give 1.015 exactly, which a double does not hold.
    const tie = try merge(a, &.{two});
    try std.testing.expectEqualStrings("1.015000", (try member(tie, "a")).number_string);
    // No values is NULL.
    try std.testing.expect((try member(try merge(a, &.{none}), "a")) == .null);
    // Negative means round away from zero too, and keep the scale of the type: DECIMAL(4, 0) gives DECIMAL(8, 4).
    const neg = try parse(a,
        \\{"partial_version":2,"schema_fingerprint":"s","plan_digest":"p","groups":[],"avg_decimal":{"_a0":{"precision":4,"scale":0}},"aggregates":[{"function":"avg","name":"a"}],"agg":{"_a0":{"sum":-2,"count":3}}}
    );
    try std.testing.expectEqualStrings("-0.6667", (try member(try merge(a, &.{neg}), "a")).number_string);
    // An AVG over a DOUBLE or an integer stays a double of its sum over its count.
    const plain = try parse(a,
        \\{"partial_version":2,"schema_fingerprint":"s","plan_digest":"p","groups":[],"avg_decimal":{},"aggregates":[{"function":"avg","name":"a"}],"agg":{"_a0":{"sum":7,"count":2}}}
    );
    try std.testing.expectEqual(@as(f64, 3.5), (try member(try merge(a, &.{plain}), "a")).float);
    // A grouped answer takes the same path per group.
    const grouped = try parse(a,
        \\{"partial_version":2,"schema_fingerprint":"s","plan_digest":"p","groups":["k"],"avg_decimal":{"_a0":{"precision":38,"scale":0}},"aggregates":[{"function":"avg","name":"a"}],"agg":[{"_g0":"x","_a0":{"sum":99999999999999999999999999999999999999,"count":1}},{"_g0":"y","_a0":{"sum":1,"count":2}}]}
    );
    const rows = try array(try merge(a, &.{ grouped, grouped }));
    // DECIMAL(38, 0) answers its own type: the singleton's mean is its value, and 1/2 rounds away from zero to 1.
    try std.testing.expectEqualStrings("99999999999999999999999999999999999999", (try member(rows[0], "a")).number_string);
    try std.testing.expectEqualStrings("1", (try member(rows[1], "a")).number_string);
}

test "fanout: partial versions are explicit, and no partial of another is read as if it were typed" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const v2 = try parse(a,
        \\{"partial_version":2,"schema_fingerprint":"s","plan_digest":"p","groups":[],"avg_decimal":{"_a0":{"precision":10,"scale":2}},"aggregates":[{"function":"avg","name":"a"}],"agg":{"_a0":{"sum":2.03,"count":2}}}
    );
    // Version 1 answered an AVG over a DECIMAL as its sum and count with no type: never merged, alone or beside version 2.
    const v1 = try parse(a,
        \\{"partial_version":1,"schema_fingerprint":"s","plan_digest":"p","groups":[],"aggregates":[{"function":"avg","name":"a"}],"agg":{"_a0":{"sum":2.03,"count":2}}}
    );
    try std.testing.expectError(error.UnsupportedPartialVersion, merge(a, &.{v1}));
    try std.testing.expectError(error.UnsupportedPartialVersion, merge(a, &.{ v2, v1 }));
    try std.testing.expectError(error.UnsupportedPartialVersion, merge(a, &.{ v1, v2 }));
    // A later version is not guessed at either.
    var v3 = try parse(a,
        \\{"partial_version":3,"schema_fingerprint":"s","plan_digest":"p","groups":[],"avg_decimal":{},"aggregates":[{"function":"count","name":"n"}],"agg":{"_a0":1}}
    );
    try std.testing.expectError(error.UnsupportedPartialVersion, merge(a, &.{v3}));
    try put(a, &v3, "partial_version", .{ .string = "2" });
    try std.testing.expectError(error.UnsupportedPartialVersion, merge(a, &.{v3}));
    // Version 2 without its type member is no version 2.
    const untyped = try parse(a,
        \\{"partial_version":2,"schema_fingerprint":"s","plan_digest":"p","groups":[],"aggregates":[{"function":"avg","name":"a"}],"agg":{"_a0":{"sum":2.03,"count":2}}}
    );
    try std.testing.expectError(error.InvalidWorkerResponse, merge(a, &.{untyped}));
    // Workers that read different types of one column disagree on the mean's type: refused, not averaged.
    const wider = try parse(a,
        \\{"partial_version":2,"schema_fingerprint":"s","plan_digest":"p","groups":[],"avg_decimal":{"_a0":{"precision":12,"scale":2}},"aggregates":[{"function":"avg","name":"a"}],"agg":{"_a0":{"sum":2.03,"count":2}}}
    );
    try std.testing.expectError(error.MergeMismatch, merge(a, &.{ v2, wider }));
    // A type no DECIMAL has is refused.
    const bad = try parse(a,
        \\{"partial_version":2,"schema_fingerprint":"s","plan_digest":"p","groups":[],"avg_decimal":{"_a0":{"precision":39,"scale":2}},"aggregates":[{"function":"avg","name":"a"}],"agg":{"_a0":{"sum":2.03,"count":2}}}
    );
    try std.testing.expectError(error.InvalidWorkerResponse, merge(a, &.{bad}));
}

pub const Options = struct {
    changed_input: ?*diag.Text = null,
    /// Null lets the coordinator choose (`width`); a number is used as it is.
    workers: ?usize = null,
    concurrency: usize = 128,
    counts: ?[]const u64 = null,
    order_by: ?[]const u8 = null,
    limit: ?usize = null,
};

pub const InvokeStat = struct { issue_ns: i64 = 0, elapsed_ns: i64 = 0, request_bytes: usize = 0, response_bytes: usize = 0 };
pub const ScatterResult = struct { answers: []V, stats: []InvokeStat, decode_ns: i64 };

const Slot = struct {
    arena: std.heap.ArenaAllocator,
    payload: []const u8,
    response: ?[]const u8 = null,
    failure: ?anyerror = null,
    stat: InvokeStat = .{},
};
const Scatter = struct {
    transport: Transport,
    slots: []Slot,
    started_ns: i64,
    cursor: std.atomic.Value(usize) = .init(0),
    fn work(self: *Scatter) void {
        while (true) {
            const i = self.cursor.fetchAdd(1, .monotonic);
            if (i >= self.slots.len) return;
            const slot = &self.slots[i];
            const begin_ns = @import("../clock.zig").monoNs();
            slot.response = self.transport.invoke(self.transport.ctx, slot.arena.allocator(), i, slot.payload) catch |err| {
                slot.failure = err;
                continue;
            };
            slot.stat = .{ .issue_ns = begin_ns - self.started_ns, .elapsed_ns = @import("../clock.zig").monoNs() - begin_ns, .request_bytes = slot.payload.len, .response_bytes = slot.response.?.len };
        }
    }
};

/// a is query scratch; backing is a thread-safe, ledger-charged allocator for independent invoke arenas.
pub fn scatter(a: A, backing: A, transport: Transport, payloads: []const []const u8, concurrency: usize) !ScatterResult {
    if (concurrency == 0) return error.NoWorkersOrInputs;
    const slots = try a.alloc(Slot, payloads.len);
    for (slots, payloads) |*slot, payload| slot.* = .{ .arena = .init(backing), .payload = payload };
    defer for (slots) |*slot| slot.arena.deinit();
    var state: Scatter = .{ .transport = transport, .slots = slots, .started_ns = @import("../clock.zig").monoNs() };
    const threads = try a.alloc(std.Thread, @min(concurrency, payloads.len));
    var started: usize = 0;
    // A spawn failure still joins every thread holding a pointer into this stack frame.
    defer for (threads[0..started]) |thread| thread.join();
    for (threads) |*thread| {
        thread.* = try std.Thread.spawn(.{}, Scatter.work, .{&state});
        started += 1;
    }
    for (threads[0..started]) |thread| thread.join();
    started = 0;
    const decode_started_ns = @import("../clock.zig").monoNs();
    const answers = try a.alloc(V, slots.len);
    const stats = try a.alloc(InvokeStat, slots.len);
    for (slots, answers, stats) |slot, *answer, *stat| {
        stat.* = slot.stat;
        if (slot.failure) |err| return err;
        // parse alloc_always detaches strings from the soon-to-be-freed response arena.
        answer.* = try std.json.parseFromSliceLeaky(V, a, slot.response.?, .{
            .parse_numbers = false,
            .allocate = .alloc_always,
        });
    }
    return .{ .answers = answers, .stats = stats, .decode_ns = @import("../clock.zig").monoNs() - decode_started_ns };
}

const Order = struct { name: []const u8, desc: bool };
pub fn order(a: A, value: *V, order_by: ?[]const u8, limit: ?usize) !void {
    if (value.* != .array) return;
    var orders: std.ArrayList(Order) = .empty;
    if (order_by) |raw| {
        var start: usize = 0;
        var quoted = false;
        for (raw, 0..) |ch, i| {
            if (ch == '"') quoted = !quoted;
            if ((ch == ',' and !quoted) or i == raw.len - 1) {
                const end = if (ch == ',') i else i + 1;
                var item = std.mem.trim(u8, raw[start..end], " \t\r\n");
                var desc = false;
                if (std.mem.lastIndexOfScalar(u8, item, ' ')) |space| {
                    const suffix = std.mem.trim(u8, item[space + 1 ..], " \t");
                    if (std.ascii.eqlIgnoreCase(suffix, "asc") or std.ascii.eqlIgnoreCase(suffix, "desc")) {
                        desc = std.ascii.eqlIgnoreCase(suffix, "desc");
                        item = std.mem.trim(u8, item[0..space], " \t");
                    }
                }
                if (item.len >= 2 and item[0] == '"' and item[item.len - 1] == '"') item = item[1 .. item.len - 1];
                if (item.len == 0) return error.InvalidOrderBy;
                for (value.array.items) |row| _ = member(row, item) catch return error.UnknownOrderColumn;
                try orders.append(a, .{ .name = item, .desc = desc });
                start = i + 1;
            }
        }
        if (quoted) return error.InvalidOrderBy;
    }
    // Fallible comparisons are resolved before sorting so a refusal cannot be hidden by a comparator.
    for (orders.items) |key| {
        var prior: ?V = null;
        for (value.array.items) |row| {
            const v = try member(row, key.name);
            if (v == .null) continue;
            if (prior) |p| _ = try compare(p, v);
            prior = v;
        }
    }
    const Context = struct {
        keys: []const Order,
        fn less(self: @This(), l: V, r: V) bool {
            for (self.keys) |key| {
                const lv = l.object.get(key.name).?;
                const rv = r.object.get(key.name).?;
                if (lv == .null and rv == .null) continue;
                if (lv == .null) return false;
                if (rv == .null) return true;
                const cmp = compare(lv, rv) catch unreachable;
                if (cmp != .eq) return if (key.desc) cmp == .gt else cmp == .lt;
            }
            return false;
        }
    };
    std.mem.sort(V, value.array.items, Context{ .keys = orders.items }, Context.less);
    if (limit) |n| value.array.items.len = @min(n, value.array.items.len);
}

pub fn run(a: A, backing: A, transport: Transport, request: V, opts: Options) !V {
    return runOnce(a, backing, transport, request, opts, null) catch |err| {
        // Named files go to the workers unprepared. Where they store a column as two types, the partials differ, or a
        // worker refuses what its own file's type cannot do (`h + 1` past an INTEGER, where both files make a BIGINT),
        // unless a preparation, which reads every footer, names the type.
        if ((err != error.SchemaMismatch and err != error.WorkerRefused) or !unprepared(request)) return err;
        return runOnce(a, backing, transport, request, opts, err) catch |again| switch (again) {
            error.UnsupportedPlanVersion, error.UnsupportedPartialVersion, error.InvalidWorkerResponse => err,
            else => again,
        };
    };
}

/// What each prepared file costs to read, in bytes: its planned columns and its opening. Null from a worker that predates
/// `read_bytes`.
fn readWeights(a: A, prepared: V, files: usize) !?[]const u64 {
    const listed = try array(prepared.object.get("read_bytes") orelse return null);
    if (listed.len != files) return error.InvalidWorkerResponse;
    const out = try a.alloc(u64, files);
    for (listed, out) |v, *w| {
        if (v != .number_string) return error.InvalidWorkerResponse;
        w.* = file_bytes +| (std.fmt.parseInt(u64, v.number_string, 10) catch return error.InvalidWorkerResponse);
    }
    return out;
}

/// Whether `runOnce` sends the request to its workers without a preparation.
fn unprepared(request: V) bool {
    if (request.object.get("join")) |v| if (v != .null) return false;
    for (request.object.get("inputs").?.array.items) |url|
        if (std.mem.indexOfScalar(u8, url.string, '*') != null) return false;
    return true;
}

/// `refused` is what the same request came to unprepared: this run prepares it first.
fn runOnce(a: A, backing: A, transport: Transport, request: V, opts: Options, refused: ?anyerror) !V {
    const plan_started_ns = @import("../clock.zig").monoNs();
    if ((opts.workers orelse 1) == 0 or opts.concurrency == 0 or opts.concurrency > 256) return error.NoWorkersOrInputs;
    if (request != .object) return error.UnsupportedFanoutQuery;
    for ([_][]const u8{ "sql", "row_groups" }) |key| if (request.object.get(key)) |v| {
        if (v != .null) return error.UnsupportedFanoutQuery;
    };
    const inputs = try array(try member(request, "inputs"));
    if (inputs.len == 0) return error.NoWorkersOrInputs;
    const aggregate = try string(try member(request, "aggregate"));
    if (std.mem.trim(u8, aggregate, " \t\r\n").len == 0) return error.EmptyAggregate;
    var patterned = false;
    var remote = false;
    for (inputs) |url| {
        const path = try string(url);
        patterned = patterned or std.mem.indexOfScalar(u8, path, '*') != null;
        remote = remote or @import("../core/remote_url.zig").isRemoteUrl(path);
    }
    if (patterned) if (request.object.get("join")) |v| {
        if (v != .null) return error.JoinGlobNotSupported;
    };
    var payloads: std.ArrayList([]const u8) = .empty;
    var prepared: ?V = null;
    var pinned = false;
    var typed = false;
    var named_parts: ?[]const Split = null;
    const joined = if (request.object.get("join")) |v| v != .null else false;
    const strategy = if (request.object.get("join_strategy")) |v| try string(v) else "auto";
    if (!std.mem.eql(u8, strategy, "auto") and !std.mem.eql(u8, strategy, "aligned") and !std.mem.eql(u8, strategy, "replicated")) return error.UnsupportedJoinStrategy;
    if (!joined and !std.mem.eql(u8, strategy, "auto")) return error.AlignedJoinNeedsJoin;
    var alignment_prepared = false;
    var aligned = false;
    if (joined and !std.mem.eql(u8, strategy, "replicated")) {
        var supported = if (transport.aligned_v1) |known| known.* else false;
        if (!supported) {
            const cap = try parse(a, try transport.invoke(transport.ctx, a, 0, "{\"operation\":\"capabilities\"}"));
            const version = if (cap == .object) cap.object.get("aligned_join_version") else null;
            supported = if (version) |v| v == .number_string and std.mem.eql(u8, v.number_string, "1") else false;
            if (supported) if (transport.aligned_v1) |known| {
                known.* = true;
            };
        }
        if (!supported and std.mem.eql(u8, strategy, "aligned")) return error.UnsupportedPlanVersion;
        if (supported) {
            var prep_request = request;
            prep_request.object = try request.object.clone(a);
            try put(a, &prep_request, "operation", text("prepare_aggregate"));
            try put(a, &prep_request, "plan_version", try number(a, 1));
            try put(a, &prep_request, "workers", try number(a, opts.workers orelse few_workers));
            const selection = try parse(a, try transport.invoke(transport.ctx, a, 0, try std.json.Stringify.valueAlloc(a, prep_request, .{})));
            alignment_prepared = true;
            var usable = true;
            checkWorkerInput(selection, opts.changed_input) catch |err| switch (err) {
                error.AlignedJoinUnordered, error.AlignedJoinMissingStats, error.AlignedJoinKeyType, error.AlignedJoinNoKeys, error.AlignedJoinNeedsS3 => {
                    if (std.mem.eql(u8, strategy, "aligned")) return err;
                    usable = false;
                },
                else => return err,
            };
            if (usable) {
                const acknowledged = try member(selection, "aligned_join_version");
                if (acknowledged != .number_string or !std.mem.eql(u8, acknowledged.number_string, "1")) return error.UnsupportedPlanVersion;
                for (try array(try member(selection, "selections"))) |s| try payloads.append(a, try alignedPayload(a, request, s));
                if (payloads.items.len == 0) return error.NoWorkerAnswers;
                aligned = true;
            }
        }
    }
    const planned = patterned or refused != null;
    if (aligned) {} else if (planned) {
        const plan_version = try planVersion(a, transport);
        // Version 1 is what some worker needs: a plan it cannot carry is refused here, before any preparation, wherever the
        // preparing worker is in the fleet and whether or not it can say so itself. Nothing has read an input yet.
        try fanout_plan.refuseUnwritable(a, aggregate, optionalText(request, "group_by"), optionalText(request, "filter"), plan_version);
        var prep_request = request;
        // Clone the map before overriding an operation; caller's request remains unchanged.
        prep_request.object = try request.object.clone(a);
        try put(a, &prep_request, "operation", text("prepare_aggregate"));
        try put(a, &prep_request, "plan_version", try number(a, plan_version));
        prepared = try parse(a, try transport.invoke(transport.ctx, a, 0, try std.json.Stringify.valueAlloc(a, prep_request, .{})));
        const p = prepared.?;
        try checkWorkerInput(p, opts.changed_input);
        const pv = try member(p, "plan_version");
        if (pv != .number_string) return error.UnsupportedPlanVersion;
        if ((std.fmt.parseInt(u32, pv.number_string, 10) catch return error.UnsupportedPlanVersion) != plan_version)
            return error.UnsupportedPlanVersion;
        const urls = try array(try member(p, "inputs"));
        const snapshots = if (remote) try member(p, "source_snapshots") else null;
        pinned = snapshots != null;
        const column_types: ?V = if (p.object.get("column_types")) |v| (if ((try array(v)).len != 0) v else null) else null;
        typed = column_types != null;
        // The files agree on every type: the workers would refuse again.
        if (!typed) if (refused) |err| if (err == error.WorkerRefused) return err;
        const values = try array(try member(p, "row_group_counts"));
        const counts = try a.alloc(u64, values.len);
        for (values, counts) |v, *n| n.* = try std.fmt.parseInt(u64, v.number_string, 10);
        if (counts.len != urls.len) return error.InvalidWorkerResponse;
        const weights = try readWeights(a, p, counts.len);
        const workers = opts.workers orelse
            if (weights) |w| width(try totalOf(w, 0), opts.concurrency) else unreadWidth(try totalOf(counts, 1), opts.concurrency);
        // Exact zero-row ranges still invoke workers, validating empty inputs and their schemas.
        for (try split(a, counts, weights, workers)) |part| {
            var payload = object();
            for (request.object.keys(), request.object.values()) |key, v| {
                if (std.mem.eql(u8, key, "aggregate") or std.mem.eql(u8, key, "group_by") or
                    std.mem.eql(u8, key, "filter") or std.mem.eql(u8, key, "inputs")) continue;
                try put(a, &payload, key, v);
            }
            var selected = seq(a);
            var ranges = seq(a);
            for (part.runs) |r| {
                try selected.array.append(urls[r.input]);
                var range = seq(a);
                try range.array.append(try number(a, r.start));
                try range.array.append(try number(a, if (counts[r.input] == 0) 0 else r.end));
                try ranges.array.append(range);
            }
            try put(a, &payload, "inputs", selected);
            try put(a, &payload, "row_groups", ranges);
            if (snapshots) |sources| try put(a, &payload, "source_snapshots", try selectSnapshots(a, sources, selected.array.items));
            if (column_types) |v| try put(a, &payload, "column_types", v);
            try put(a, &payload, "plan", try member(p, "plan"));
            try put(a, &payload, "plan_version", try number(a, plan_version));
            try payloads.append(a, try std.json.Stringify.valueAlloc(a, payload, .{}));
        }
    } else {
        if (opts.counts) |counts| if (counts.len != inputs.len) return error.InvalidCounts;
        // Each worker of a join reads the build table again, so only the caller adds them.
        const workers = opts.workers orelse if (joined) few_workers else unreadWidth(
            if (opts.counts) |counts| try totalOf(counts, 1) else inputs.len,
            opts.concurrency,
        );
        const counts = opts.counts orelse blk: {
            const hints = try a.alloc(u64, inputs.len);
            @memset(hints, @intCast(workers / inputs.len + @intFromBool(workers % inputs.len != 0)));
            break :blk hints;
        };
        named_parts = try split(a, counts, null, workers);
        for (named_parts.?) |part| try payloads.append(a, try partialPayload(a, request, part));
    }
    const planned_ns = @import("../clock.zig").monoNs();
    const scattered = try scatter(a, backing, transport, payloads.items, opts.concurrency);
    const answers = scattered.answers;
    for (answers) |answer| {
        try checkWorkerInput(answer, opts.changed_input);
        if (pinned) {
            const ack = try member(answer, "source_snapshots_checked");
            if (ack != .bool or !ack.bool) return error.UnsupportedPlanVersion;
        }
        // A worker that predates the field would answer in its own files' types.
        if (typed and answer.object.get("column_types_settled") == null) return error.UnsupportedPlanVersion;
    }
    const scattered_ns = @import("../clock.zig").monoNs();
    if (named_parts) |parts| if (remote or joined) {
        const join = if (joined) try fanout_plan.decodeJoin(a, request.object.get("join").?) else null;
        try agreeSources(a, answers, inputs, parts, join, opts.changed_input);
    };
    // Structured-plan responses predate partial metadata: attach the preparation's merge contract.
    if (prepared) |p| for (answers) |*answer| {
        _ = try member(answer.*, "agg");
        // A preparation from a worker that predates `avg_decimal` cannot type an AVG over a DECIMAL: refused, never merged
        // as floats.
        if (p != .object) return error.InvalidWorkerResponse;
        const avg_decimal = p.object.get("avg_decimal") orelse return error.UnsupportedPartialVersion;
        try put(a, answer, "partial_version", .{ .number_string = partial_version });
        try put(a, answer, "schema_fingerprint", text("prepared"));
        try put(a, answer, "plan_digest", text("prepared"));
        try put(a, answer, "aggregates", try member(p, "aggregates"));
        try put(a, answer, "groups", try member(p, "groups"));
        try put(a, answer, "avg_decimal", avg_decimal);
    };
    var result = try merge(a, answers);
    try order(a, &result, opts.order_by, opts.limit);
    var out = object();
    try put(a, &out, "agg", result);
    try put(a, &out, "workers", try number(a, answers.len));
    try put(a, &out, "plan_ms", .{ .float = @as(f64, @floatFromInt(planned_ns - plan_started_ns)) / 1e6 });
    try put(a, &out, "decode_ms", .{ .float = @as(f64, @floatFromInt(scattered.decode_ns)) / 1e6 });
    try put(a, &out, "scatter_ms", .{ .float = @as(f64, @floatFromInt(scattered_ns - planned_ns)) / 1e6 });
    try put(a, &out, "merge_ms", .{ .float = @as(f64, @floatFromInt(@import("../clock.zig").monoNs() - scattered_ns)) / 1e6 });
    try put(a, &out, "footer_ms", if (pinned or planned or alignment_prepared) .null else .{ .integer = 0 });
    try put(a, &out, "check_ms", .{ .integer = 0 });
    var payload_bytes: u64 = 0;
    for (payloads.items) |payload| payload_bytes += payload.len;
    try put(a, &out, "request_bytes", try number(a, payload_bytes));
    try put(a, &out, "protocol", text(if (aligned) "aligned" else if (planned) "plan" else "partial"));
    var stats = seq(a);
    var response_bytes: usize = 0;
    for (answers, scattered.stats) |answer, stat| {
        try stats.array.append(try workerStats(a, answer, stat));
        response_bytes += stat.response_bytes;
    }
    try put(a, &out, "response_bytes", try number(a, response_bytes));
    try put(a, &out, "worker_stats", stats);
    return out;
}

test "fanout: native scatter codec merge and global top k" {
    const Mock = struct {
        calls: std.atomic.Value(usize) = .init(0),
        fn invoke(ctx: *anyopaque, a: A, _: usize, body: []const u8) ![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            _ = self.calls.fetchAdd(1, .monotonic);
            const req = try parse(a, body);
            const partial = try member(req, "partial");
            _ = try member(partial, "inputs");
            return a.dupe(u8,
                \\{"partial_version":2,"schema_fingerprint":"s","plan_digest":"p","groups":["key"],"avg_decimal":{},"aggregates":[{"function":"sum","name":"s"}],"agg":[{"_g0":"a","_a0":1},{"_g0":null,"_a0":9},{"_g0":"b","_a0":2}]}
            );
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var mock: Mock = .{};
    const req = try parse(a, "{\"inputs\":[\"x\"],\"aggregate\":\"sum(x) AS s\",\"group_by\":\"key\"}");
    const out = try run(a, std.heap.smp_allocator, .{ .ctx = &mock, .invoke = Mock.invoke }, req, .{ .workers = 4, .concurrency = 2, .order_by = "s DESC", .limit = 1 });
    try std.testing.expectEqual(4, mock.calls.load(.monotonic));
    const rows = try array(try member(out, "agg"));
    try std.testing.expectEqual(1, rows.len);
    try std.testing.expect((try member(rows[0], "key")) == .null);
    try std.testing.expectEqual(@as(i256, 36), (try Decimal.read(try member(rows[0], "s"))).coefficient);
}

test "fanout: refusal and transport failures never produce partial answers" {
    const Mock = struct {
        fn invoke(_: *anyopaque, _: A, _: usize, _: []const u8) anyerror![]const u8 {
            return error.InvokeHttpFailed;
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    var ctx: u8 = 0;
    const req = try parse(alloc, "{\"inputs\":[\"missing\"],\"aggregate\":\"count(*)\"}");
    try std.testing.expectError(error.InvokeHttpFailed, run(alloc, std.heap.smp_allocator, .{ .ctx = &ctx, .invoke = Mock.invoke }, req, .{ .workers = 4, .concurrency = 2 }));
    const old = try parse(alloc, "{\"error\":\"bad_json\",\"reason\":\"MissingField\"}");
    try std.testing.expectError(error.WorkerLacksPartialAggregate, agree(alloc, &.{old}));
}

test "fanout: float ordering includes mixed numeric tokens, infinities and DuckDB NaN equality" {
    const values = [_]f64{ -std.math.inf(f64), -2.5, 0, 2.5, std.math.inf(f64), std.math.nan(f64), std.math.nan(f64) };
    for (values, 0..) |l, i| for (values, 0..) |r, j| {
        const expected: std.math.Order = if (i >= 5 and j >= 5) .eq else std.math.order(i, j);
        try std.testing.expectEqual(expected, try compare(.{ .float = l }, .{ .float = r }));
    };
    const token: V = .{ .number_string = "2.5" };
    try std.testing.expectEqual(.eq, try compare(token, .{ .float = 2.5 }));
    try std.testing.expectEqual(.eq, try compare(.{ .float = 2.5 }, token));
    try std.testing.expectEqual(.gt, try compare(token, .{ .float = -2.5 }));
    try std.testing.expectEqual(.lt, try compare(.{ .float = -2.5 }, token));
    try std.testing.expectEqual(.gt, try compare(.{ .float = std.math.nan(f64) }, token));
    try std.testing.expectEqual(.lt, try compare(token, .{ .float = std.math.nan(f64) }));
    try std.testing.expectEqual(.eq, try compare(.{ .float = -0.0 }, .{ .float = 0.0 }));
}

test "fanout: a weighted split balances bytes, leaves no worker empty and covers every row group once" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // One file holds as much as the other three: by row groups the second worker would read three quarters of the bytes.
    const even = try split(a, &.{ 2, 2, 2, 6 }, &.{ 100, 100, 100, 300 }, 2);
    try std.testing.expectEqualDeep(&[_]Run{.{ .input = 3, .start = 0, .end = 6, .of = 6 }}, even[1].runs);
    const cases = [_]struct { counts: []const u64, weights: []const u64 }{
        .{ .counts = &.{ 1, 1, 1, 1, 1, 1 }, .weights = &.{ 1 << 40, 1, 1, 1, 1, 1 } },
        .{ .counts = &.{ 1, 1, 1, 1, 1, 1 }, .weights = &.{ 1, 1, 1, 1, 1, 1 << 40 } },
        .{ .counts = &.{ 5, 0, 3, 1 }, .weights = &.{ 0, 0, 0, 0 } },
        .{ .counts = &.{ 40, 0, 7 }, .weights = &.{ 11, 1 << 62, 13 } },
    };
    for (cases) |c| for (1..60) |workers| {
        const parts = try split(a, c.counts, c.weights, workers);
        try std.testing.expectEqual(@min(workers, try totalOf(c.counts, 1)), parts.len);
        var input: usize = 0;
        var next: u64 = 0;
        for (parts) |part| {
            try std.testing.expect(part.runs.len > 0);
            for (part.runs) |r| {
                if (r.input != input) {
                    try std.testing.expectEqual(@max(1, c.counts[input]), next);
                    try std.testing.expectEqual(input + 1, r.input);
                    input = r.input;
                    next = 0;
                }
                try std.testing.expectEqual(next, r.start);
                try std.testing.expect(r.end > r.start);
                next = r.end;
            }
        }
        try std.testing.expectEqual(c.counts.len - 1, input);
        try std.testing.expectEqual(@max(1, c.counts[input]), next);
    };
    try std.testing.expectError(error.InvalidCounts, split(a, &.{ 1, 1 }, &.{1}, 1));
}

test "fanout: the width follows the bytes, stays within the concurrency and is small for a small query" {
    for ([_]struct { bytes: u64, concurrency: usize, workers: usize }{
        .{ .bytes = 0, .concurrency = 128, .workers = 1 },
        .{ .bytes = 31 << 20, .concurrency = 128, .workers = 1 },
        .{ .bytes = 160 << 20, .concurrency = 128, .workers = 10 },
        .{ .bytes = 1 << 30, .concurrency = 128, .workers = 32 },
        .{ .bytes = 4 << 30, .concurrency = 128, .workers = 32 },
        .{ .bytes = 8 << 30, .concurrency = 128, .workers = 64 },
        .{ .bytes = 24 << 30, .concurrency = 128, .workers = 128 },
        .{ .bytes = 24 << 30, .concurrency = 256, .workers = 192 },
        .{ .bytes = 24 << 30, .concurrency = 4, .workers = 32 },
    }) |c| try std.testing.expectEqual(c.workers, width(c.bytes, c.concurrency));
    try std.testing.expectEqual(32, unreadWidth(1, 128));
    try std.testing.expectEqual(100, unreadWidth(1600, 128));
    try std.testing.expectEqual(128, unreadWidth(std.math.maxInt(u64), 128));
}

test "fanout: a preparation's bytes set the width and the split, one without them splits by row groups, and a caller's width stands" {
    const Mock = struct {
        prepared: []const u8,
        mutex: std.Io.Mutex = .init,
        ranges: [32][]const u8 = undefined,
        queries: usize = 0,
        fn invoke(raw: *anyopaque, a: A, index: usize, bytes: []const u8) ![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const payload = try parse(a, bytes);
            const operation = if (payload.object.get("operation")) |op| op.string else "";
            if (std.mem.eql(u8, operation, "capabilities")) return a.dupe(u8, lists("[1,2]"));
            if (std.mem.eql(u8, operation, "prepare_aggregate")) return a.dupe(u8, self.prepared);
            self.mutex.lockUncancelable(std.testing.io);
            defer self.mutex.unlock(std.testing.io);
            self.ranges[index] = try std.json.Stringify.valueAlloc(std.testing.allocator, try member(payload, "row_groups"), .{});
            self.queries += 1;
            return a.dupe(u8, "{\"agg\":{\"_a0\":1}}");
        }
    };
    const head = "{\"plan_version\":2,\"plan\":{},\"inputs\":[\"x\",\"y\"],\"row_group_counts\":[4,4],\"aggregates\":[{\"function\":\"count\",\"name\":\"n\"}],\"groups\":[],\"avg_decimal\":{}";
    for ([_]struct { read_bytes: []const u8, workers: ?usize, ranges: []const []const u8 }{
        // With their opening, 64 MiB each: eight workers at 16 MiB. Then 16 MiB each: two.
        .{ .read_bytes = ",\"read_bytes\":[66846720,66846720]}", .workers = null, .ranges = &.{ "[[0,1]]", "[[1,2]]", "[[2,3]]", "[[3,4]]", "[[0,1]]", "[[1,2]]", "[[2,3]]", "[[3,4]]" } },
        .{ .read_bytes = ",\"read_bytes\":[16515072,16515072]}", .workers = null, .ranges = &.{ "[[0,4]]", "[[0,4]]" } },
        .{ .read_bytes = ",\"read_bytes\":[0,66846720]}", .workers = 2, .ranges = &.{ "[[0,4],[0,2]]", "[[2,4]]" } },
        .{ .read_bytes = "}", .workers = 2, .ranges = &.{ "[[0,4]]", "[[0,4]]" } },
        .{ .read_bytes = "}", .workers = null, .ranges = &.{ "[[0,1]]", "[[1,2]]", "[[2,3]]", "[[3,4]]", "[[0,1]]", "[[1,2]]", "[[2,3]]", "[[3,4]]" } },
        .{ .read_bytes = ",\"read_bytes\":[1]}", .workers = null, .ranges = &.{} },
        .{ .read_bytes = ",\"read_bytes\":[1,-1]}", .workers = null, .ranges = &.{} },
    }) |c| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        var mock: Mock = .{ .prepared = try std.mem.concat(a, u8, &.{ head, c.read_bytes }) };
        defer for (mock.ranges[0..mock.queries]) |r| std.testing.allocator.free(r);
        const out = run(a, std.heap.smp_allocator, .{ .ctx = &mock, .invoke = Mock.invoke }, try parse(a, count_request), .{ .workers = c.workers });
        if (c.ranges.len == 0) {
            try std.testing.expectError(error.InvalidWorkerResponse, out);
            continue;
        }
        _ = try out;
        try std.testing.expectEqual(c.ranges.len, mock.queries);
        for (c.ranges, mock.ranges[0..mock.queries]) |want, got| try std.testing.expectEqualStrings(want, got);
    }
}

test "fanout: splits preserve coverage for every footer count and malformed hints refuse" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    for ([_]u64{ 0, 1, 3, 8, 100 }) |hint| {
        const parts = try split(alloc, &.{hint}, null, 16);
        for (0..33) |actual| {
            var covered: [33]u8 = @splat(0);
            for (parts) |part| for (part.runs) |r| {
                const lo: usize = @intCast(r.start * actual / r.of);
                const hi: usize = @intCast(r.end * actual / r.of);
                for (covered[lo..hi]) |*n| n.* += 1;
            };
            for (covered[0..actual]) |n| try std.testing.expectEqual(1, n);
        }
    }
    try std.testing.expectError(error.NoWorkersOrInputs, split(alloc, &.{1}, null, 0));
    try std.testing.expectError(error.Overflow, split(alloc, &.{ std.math.maxInt(u64), 1 }, null, 1));
}

test "fanout: only explicit immutable transport acknowledgement is cached; bool versions refuse" {
    const Mock = struct {
        caps: std.atomic.Value(usize) = .init(0),
        bad: bool = false,
        refused: bool = false,
        fn invoke(ctx: *anyopaque, alloc: A, _: usize, bytes: []const u8) ![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const req = try parse(alloc, bytes);
            if (req.object.get("operation")) |op| {
                if (std.mem.eql(u8, op.string, "capabilities")) {
                    _ = self.caps.fetchAdd(1, .monotonic);
                    return alloc.dupe(u8, if (self.bad)
                        "{\"prepare_aggregate_version\":true,\"structured_plan_versions\":[1]}"
                    else
                        "{\"prepare_aggregate_version\":1,\"structured_plan_versions\":[1]}");
                }
                if (self.refused) return alloc.dupe(u8, "{\"error\":\"bad_json\",\"reason\":\"MissingField\"}");
                return alloc.dupe(u8, "{\"plan_version\":1,\"plan\":{},\"inputs\":[\"x\"],\"row_group_counts\":[1],\"aggregates\":[{\"function\":\"count\",\"name\":\"n\"}],\"groups\":[],\"avg_decimal\":{}}");
            }
            return alloc.dupe(u8, "{\"agg\":{\"_a0\":1}}");
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const req = try parse(alloc, "{\"inputs\":[\"x*\"],\"aggregate\":\"count(*) AS n\"}");
    var mock: Mock = .{};
    var known: u8 = 0;
    const transport: Transport = .{ .ctx = &mock, .invoke = Mock.invoke, .plan_versions = &known };
    for (0..3) |_| _ = try run(alloc, std.heap.smp_allocator, transport, req, .{ .workers = 1 });
    try std.testing.expectEqual(1, mock.caps.load(.monotonic));
    for (0..3) |_| _ = try run(alloc, std.heap.smp_allocator, .{ .ctx = &mock, .invoke = Mock.invoke }, req, .{ .workers = 1 });
    try std.testing.expectEqual(4, mock.caps.load(.monotonic));
    mock.bad = true;
    try std.testing.expectError(error.UnsupportedPlanVersion, run(alloc, std.heap.smp_allocator, .{ .ctx = &mock, .invoke = Mock.invoke }, req, .{ .workers = 1 }));
    mock.refused = true;
    try std.testing.expectError(error.WorkerLacksPartialAggregate, run(alloc, std.heap.smp_allocator, transport, req, .{ .workers = 1 }));
}

/// Workers that answer `capabilities` as given, one entry per endpoint, and a preparation with `answer` in place of the
/// version they were asked for when it is set. Invocations run on threads, so what they saw is kept under a lock and
/// owned: a payload's plan is copied while its invocation's arena lives, and read after the run.
const Fleet = struct {
    capabilities_of: []const []const u8,
    answer: ?u32 = null,
    mutex: std.Io.Mutex = .init,
    capabilities: usize = 0,
    probed: u32 = 0,
    prepared: ?u32 = null,
    prepares: usize = 0,
    payloads: std.ArrayList(Seen) = .empty,

    const Seen = struct { version: u32, plan: []u8 };

    fn deinit(self: *Fleet) void {
        for (self.payloads.items) |p| std.testing.allocator.free(p.plan);
        self.payloads.deinit(std.testing.allocator);
    }

    fn invoke(ctx: *anyopaque, a: A, index: usize, body: []const u8) ![]const u8 {
        const self: *Fleet = @ptrCast(@alignCast(ctx));
        const req = try parse(a, body);
        const op = if (req.object.get("operation")) |v| v.string else "";
        if (std.mem.eql(u8, op, "capabilities")) {
            self.mutex.lockUncancelable(std.testing.io);
            defer self.mutex.unlock(std.testing.io);
            self.capabilities += 1;
            self.probed |= @as(u32, 1) << @intCast(index);
            return a.dupe(u8, self.capabilities_of[index % self.capabilities_of.len]);
        }
        const asked = try std.fmt.parseInt(u32, (try member(req, "plan_version")).number_string, 10);
        if (std.mem.eql(u8, op, "prepare_aggregate")) {
            self.mutex.lockUncancelable(std.testing.io);
            defer self.mutex.unlock(std.testing.io);
            self.prepared = asked;
            self.prepares += 1;
            return std.fmt.allocPrint(a, "{{\"plan_version\":{d},\"plan\":{{\"nodes\":[[\"col\",\"x\"]],\"v\":{d}}},\"inputs\":[\"x\"],\"row_group_counts\":[2],\"aggregates\":[{{\"function\":\"count\",\"name\":\"n\"}}],\"groups\":[],\"avg_decimal\":{{}}}}", .{ self.answer orelse asked, asked });
        }
        // The reply is allocated first: once the plan is in `payloads` it is the list's, and nothing after that may fail.
        const reply = try a.dupe(u8, "{\"agg\":{\"_a0\":1}}");
        const plan = try std.json.Stringify.valueAlloc(std.testing.allocator, try member(req, "plan"), .{});
        errdefer std.testing.allocator.free(plan);
        self.mutex.lockUncancelable(std.testing.io);
        defer self.mutex.unlock(std.testing.io);
        try self.payloads.append(std.testing.allocator, .{ .version = asked, .plan = plan });
        return reply;
    }
};

/// A capability answer that lists `versions` (JSON text) and acknowledges the preparation.
fn lists(comptime versions: []const u8) []const u8 {
    return "{\"prepare_aggregate_version\":1,\"structured_plan_versions\":" ++ versions ++ "}";
}

const count_request = "{\"inputs\":[\"x*\"],\"aggregate\":\"count(*) AS n\"}";

test "fanout: the plan version is the highest every worker advertises, and the plan reaches no worker that cannot read it" {
    const Case = struct { caps: []const []const u8, version: ?u32, probes: u32 = 1, err: ?anyerror = null };
    const cases = [_]Case{
        .{ .caps = &.{lists("[1,2]")}, .version = 2 },
        .{ .caps = &.{lists("[2,1]")}, .version = 2 },
        .{ .caps = &.{lists("[1]")}, .version = 1 },
        .{ .caps = &.{lists("[2]")}, .version = 2 },
        // The fleet is as new as its oldest worker, wherever that one is, and each worker is asked.
        .{ .caps = &.{ lists("[1,2]"), lists("[1]") }, .version = 1, .probes = 2 },
        .{ .caps = &.{ lists("[1]"), lists("[1,2]") }, .version = 1, .probes = 2 },
        .{ .caps = &.{ lists("[1,2]"), lists("[1,2]"), lists("[1,2]") }, .version = 2, .probes = 3 },
        .{ .caps = &.{ lists("[1,2]"), lists("[1,2]"), lists("[1]") }, .version = 1, .probes = 3 },
        // No structured plan in common: nothing to send. Versions that are not 1 or 2, or are not whole numbers or are
        // not numbers, are no version.
        .{ .caps = &.{lists("[]")}, .version = null, .err = error.UnsupportedPlanVersion },
        .{ .caps = &.{lists("[3]")}, .version = null, .err = error.UnsupportedPlanVersion },
        .{ .caps = &.{lists("[0,3,4294967297]")}, .version = null, .err = error.UnsupportedPlanVersion },
        .{ .caps = &.{lists("[\"1\",\"2\"]")}, .version = null, .err = error.UnsupportedPlanVersion },
        .{ .caps = &.{lists("[2.0,true,null]")}, .version = null, .err = error.UnsupportedPlanVersion },
        .{ .caps = &.{lists("[1,2.0]")}, .version = 1 },
        .{ .caps = &.{ lists("[1,2]"), lists("[]") }, .version = null, .probes = 2, .err = error.UnsupportedPlanVersion },
        .{ .caps = &.{ lists("[2]"), lists("[1]") }, .version = null, .probes = 2, .err = error.UnsupportedPlanVersion },
        // What a worker does not say it does not do: no list, no acknowledgement of the preparation, or one that is not 1.
        .{ .caps = &.{"{\"prepare_aggregate_version\":1}"}, .version = null, .err = error.UnsupportedPlanVersion },
        .{ .caps = &.{"{\"structured_plan_versions\":[1,2]}"}, .version = null, .err = error.UnsupportedPlanVersion },
        .{ .caps = &.{"{\"prepare_aggregate_version\":2,\"structured_plan_versions\":[1,2]}"}, .version = null, .err = error.UnsupportedPlanVersion },
        .{ .caps = &.{"{\"prepare_aggregate_version\":true,\"structured_plan_versions\":[1,2]}"}, .version = null, .err = error.UnsupportedPlanVersion },
        .{ .caps = &.{"{}"}, .version = null, .err = error.UnsupportedPlanVersion },
        .{ .caps = &.{"{\"error\":\"bad_json\",\"reason\":\"MissingField\"}"}, .version = null, .err = error.UnsupportedPlanVersion },
        .{ .caps = &.{ lists("[1,2]"), "{\"prepare_aggregate_version\":1}" }, .version = null, .probes = 2, .err = error.UnsupportedPlanVersion },
        // A member that is there and is the wrong thing is no capability answer.
        .{ .caps = &.{lists("2")}, .version = null, .err = error.InvalidWorkerResponse },
        .{ .caps = &.{lists("{}")}, .version = null, .err = error.InvalidWorkerResponse },
        .{ .caps = &.{lists("null")}, .version = null, .err = error.InvalidWorkerResponse },
        .{ .caps = &.{ lists("[1,2]"), lists("{}") }, .version = null, .probes = 2, .err = error.InvalidWorkerResponse },
        .{ .caps = &.{"[1,2]"}, .version = null, .err = error.InvalidWorkerResponse },
        .{ .caps = &.{"null"}, .version = null, .err = error.InvalidWorkerResponse },
    };
    for (cases) |c| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        var fleet: Fleet = .{ .capabilities_of = c.caps };
        defer fleet.deinit();
        const req = try parse(a, count_request);
        const transport: Transport = .{ .ctx = &fleet, .invoke = Fleet.invoke, .endpoints = c.caps.len };
        // Two workers at the default concurrency: the invocations really do run at once.
        if (c.err) |err| {
            try std.testing.expectError(err, run(a, std.heap.smp_allocator, transport, req, .{ .workers = 2 }));
            try std.testing.expectEqual(@as(?u32, null), fleet.prepared);
            try std.testing.expectEqual(@as(usize, 0), fleet.payloads.items.len);
        } else {
            _ = try run(a, std.heap.smp_allocator, transport, req, .{ .workers = 2 });
            try std.testing.expectEqual(c.version, fleet.prepared);
            // Every worker gets the version asked of the preparing one, and the plan it answered, untouched.
            try std.testing.expectEqual(@as(usize, 2), fleet.payloads.items.len);
            const want = try std.fmt.allocPrint(a, "{{\"nodes\":[[\"col\",\"x\"]],\"v\":{d}}}", .{c.version.?});
            for (fleet.payloads.items) |p| {
                try std.testing.expectEqual(c.version.?, p.version);
                try std.testing.expectEqualStrings(want, p.plan);
            }
        }
        try std.testing.expectEqual(c.probes, @as(u32, @intCast(fleet.capabilities)));
        // One probe per distinct endpoint, each asked once.
        try std.testing.expectEqual((@as(u32, 1) << @intCast(c.probes)) - 1, fleet.probed);
    }
}

test "fanout: a mock worker that cannot allocate its reply owns no payload it did not keep" {
    // The payload's plan is the fleet's once it is in the list, and what follows may not fail: each failing allocation of
    // the invocation's arena (its parse, then its reply) must leave the list holding its own copies and nothing twice.
    for (0..24) |fail_at| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        var failing = std.testing.FailingAllocator.init(arena.allocator(), .{ .fail_index = fail_at });
        var fleet: Fleet = .{ .capabilities_of = &.{lists("[1,2]")} };
        defer fleet.deinit();
        const body = "{\"plan_version\":2,\"plan\":{\"nodes\":[[\"col\",\"x\"]]},\"inputs\":[\"x\"]}";
        if (Fleet.invoke(&fleet, failing.allocator(), 0, body)) |_| {
            try std.testing.expectEqual(@as(usize, 1), fleet.payloads.items.len);
        } else |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            // A refused reply keeps no payload: the plan was not copied before the reply could not be.
            try std.testing.expect(fleet.payloads.items.len <= 1);
        }
    }
}

test "fanout: an answer in a version that was not asked for is refused, whichever way it differs" {
    for ([_]struct { caps: []const []const u8, answer: u32 }{
        .{ .caps = &.{lists("[1,2]")}, .answer = 1 },
        .{ .caps = &.{lists("[1]")}, .answer = 2 },
        .{ .caps = &.{lists("[1,2]")}, .answer = 3 },
        .{ .caps = &.{lists("[1,2]")}, .answer = 0 },
    }) |c| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        var fleet: Fleet = .{ .capabilities_of = c.caps, .answer = c.answer };
        defer fleet.deinit();
        const req = try parse(a, count_request);
        try std.testing.expectError(error.UnsupportedPlanVersion, run(a, std.heap.smp_allocator, .{ .ctx = &fleet, .invoke = Fleet.invoke, .endpoints = c.caps.len }, req, .{ .workers = 2 }));
        try std.testing.expectEqual(@as(usize, 0), fleet.payloads.items.len);
    }
}

test "fanout: a plan version 1 cannot carry is refused before any preparation, whichever worker would have prepared it" {
    // A chain far past what version 1 carries (and past what binds): the coordinator parses the fragments as a worker does,
    // with no input read, and refuses once version 1 is what the fleet needs. Nothing but the capability questions is sent.
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var chain_text: std.Io.Writer.Allocating = .init(a);
    try chain_text.writer.writeAll("{\"inputs\":[\"x*\"],\"aggregate\":\"sum(n");
    for (0..400) |_| try chain_text.writer.writeAll(" + 1");
    try chain_text.writer.writeAll(") AS s\"}");
    const deep = try parse(a, chain_text.written());
    const Case = struct { caps: []const []const u8, refused: bool };
    for ([_]Case{
        .{ .caps = &.{lists("[1]")}, .refused = true },
        .{ .caps = &.{ lists("[1]"), lists("[1,2]") }, .refused = true },
        .{ .caps = &.{ lists("[1,2]"), lists("[1]") }, .refused = true },
        .{ .caps = &.{ lists("[1,2]"), lists("[1,2]"), lists("[1]") }, .refused = true },
        // A fleet that all reads version 2 carries it, and nothing is refused.
        .{ .caps = &.{lists("[1,2]")}, .refused = false },
        .{ .caps = &.{ lists("[1,2]"), lists("[1,2]") }, .refused = false },
    }) |c| {
        var fleet: Fleet = .{ .capabilities_of = c.caps };
        defer fleet.deinit();
        const transport: Transport = .{ .ctx = &fleet, .invoke = Fleet.invoke, .endpoints = c.caps.len };
        if (c.refused) {
            try std.testing.expectError(error.PlanTooDeep, run(a, std.heap.smp_allocator, transport, deep, .{ .workers = 2 }));
            try std.testing.expectEqual(@as(usize, 0), fleet.prepares);
            try std.testing.expectEqual(@as(usize, 0), fleet.payloads.items.len);
        } else {
            _ = try run(a, std.heap.smp_allocator, transport, deep, .{ .workers = 2 });
            try std.testing.expectEqual(@as(?u32, 2), fleet.prepared);
        }
        try std.testing.expectEqual(@as(u32, @intCast(c.caps.len)), @as(u32, @intCast(fleet.capabilities)));
    }
    // A fragment that does not parse is not the coordinator's to name: the preparation goes out and the worker answers it.
    var fleet: Fleet = .{ .capabilities_of = &.{lists("[1]")} };
    defer fleet.deinit();
    _ = try run(a, std.heap.smp_allocator, .{ .ctx = &fleet, .invoke = Fleet.invoke }, try parse(a, "{\"inputs\":[\"x*\"],\"aggregate\":\"sum(\"}"), .{ .workers = 1 });
    try std.testing.expectEqual(@as(usize, 1), fleet.prepares);
}

test "fanout: a pinned worker version is asked once, and what it advertised is what every later run sends" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var fleet: Fleet = .{ .capabilities_of = &.{lists("[1,2]")} };
    defer fleet.deinit();
    var known: u8 = 0;
    const transport: Transport = .{ .ctx = &fleet, .invoke = Fleet.invoke, .plan_versions = &known };
    const req = try parse(a, count_request);
    for (0..3) |_| {
        _ = try run(a, std.heap.smp_allocator, transport, req, .{ .workers = 1 });
        try std.testing.expectEqual(@as(?u32, 2), fleet.prepared);
    }
    try std.testing.expectEqual(@as(usize, 1), fleet.capabilities);
    try std.testing.expectEqual(@as(u8, 0b110), known);
    // An old worker's cached answer sends version 1; the cache is the mask, not a flag for "any".
    known = 0b010;
    _ = try run(a, std.heap.smp_allocator, transport, req, .{ .workers = 1 });
    try std.testing.expectEqual(@as(?u32, 1), fleet.prepared);
    try std.testing.expectEqual(@as(usize, 1), fleet.capabilities);
    // A fleet with nothing in common caches nothing.
    var none: Fleet = .{ .capabilities_of = &.{lists("[]")} };
    defer none.deinit();
    var unknown: u8 = 0;
    try std.testing.expectError(error.UnsupportedPlanVersion, run(a, std.heap.smp_allocator, .{ .ctx = &none, .invoke = Fleet.invoke, .plan_versions = &unknown }, req, .{ .workers = 1 }));
    try std.testing.expectEqual(@as(u8, 0), unknown);
}

fn workerStats(a: A, answer: V, measured: InvokeStat) !V {
    var stats = object();
    for ([_][]const u8{ "total_ms", "rows_in", "bytes_in", "row_groups_in", "files_in", "wall_ms", "worker_ms", "pool" }) |key| {
        try put(a, &stats, key, answer.object.get(key) orelse .null);
    }
    const total = answer.object.get("total_ms") orelse .null;
    try put(a, &stats, "duration_ms", total);
    var billed: V = .null;
    if (total != .null) {
        if (total != .number_string) return error.InvalidWorkerResponse;
        const ms = try std.fmt.parseFloat(f64, total.number_string);
        if (!std.math.isFinite(ms) or ms < 0 or ms >= @as(f64, @floatFromInt(std.math.maxInt(u64))))
            return error.InvalidWorkerResponse;
        billed = try number(a, @as(u64, @intFromFloat(@ceil(ms))));
    }
    try put(a, &stats, "billed_ms", billed);
    try put(a, &stats, "issue_ms", .{ .float = @as(f64, @floatFromInt(measured.issue_ns)) / 1e6 });
    try put(a, &stats, "invoke_ms", .{ .float = @as(f64, @floatFromInt(measured.elapsed_ns)) / 1e6 });
    try put(a, &stats, "request_bytes", try number(a, measured.request_bytes));
    try put(a, &stats, "response_bytes", try number(a, measured.response_bytes));
    return stats;
}

test "fanout: worker statistics retain cost and phase counters without partial rows" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const answer = try parse(a, "{\"total_ms\":12.2,\"rows_in\":9,\"agg\":[{\"_g0\":\"large result\"}],\"wall_ms\":{\"fetch\":1},\"pool\":{\"get_requests\":2,\"ttfb_ms_max\":3.5}}");
    const stats = try workerStats(a, answer, .{ .issue_ns = 2_000_000, .elapsed_ns = 25_000_000, .request_bytes = 30, .response_bytes = 40 });
    try std.testing.expect(stats.object.get("agg") == null);
    try std.testing.expectEqual(@as(i256, 13), (try Decimal.read(try member(stats, "billed_ms"))).coefficient);
    try std.testing.expectEqual(@as(f64, 25), (try member(stats, "invoke_ms")).float);
    try std.testing.expectEqual(@as(f64, 2), (try member(stats, "issue_ms")).float);
    try std.testing.expectEqualStrings("9", (try member(stats, "rows_in")).number_string);
    try std.testing.expect((try member(stats, "wall_ms")) == .object);
    try std.testing.expectEqualStrings("2", (try member(try member(stats, "pool"), "get_requests")).number_string);
    const legacy = try workerStats(a, try parse(a, "{}"), .{});
    try std.testing.expect((try member(legacy, "pool")) == .null);
}

test "fanout: a legacy worker must not silently ignore a replicated join" {
    const Old = struct {
        fn invoke(_: *anyopaque, a: A, _: usize, bytes: []const u8) ![]const u8 {
            const req = try parse(a, bytes);
            if (req.object.get("inputs") != null) return error.OldWorkerOpenedInput;
            if (std.mem.eql(u8, (try member(req, "operation")).string, "partial_aggregate")) {
                // A legacy aggregate worker would execute this count while ignoring the unknown join member.
                return a.dupe(u8, "{\"partial_version\":2,\"schema_fingerprint\":\"s\",\"plan_digest\":\"p\",\"groups\":[],\"avg_decimal\":{},\"aggregates\":[{\"function\":\"count\",\"name\":\"n\"}],\"agg\":{\"_a0\":100}}");
            }
            return a.dupe(u8, "{\"error\":\"bad_json\",\"reason\":\"BadFieldType\",\"field\":\"operation\"}");
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var ctx: u8 = 0;
    const req = try parse(a, "{\"inputs\":[\"missing.parquet\"],\"aggregate\":\"count(*) AS n\",\"join\":{\"kind\":\"inner\",\"fk\":\"k\",\"build\":{\"path\":\"s3://b/d\",\"key\":\"k\"}}}");
    try std.testing.expectError(error.WorkerRefused, run(a, std.heap.smp_allocator, .{ .ctx = &ctx, .invoke = Old.invoke }, req, .{ .workers = 1 }));
}

test "fanout: empty grouped answers cannot acknowledge an unsupported merge function" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const answer = try parse(a, "{\"partial_version\":2,\"schema_fingerprint\":\"s\",\"plan_digest\":\"p\",\"groups\":[\"k\"],\"avg_decimal\":{},\"aggregates\":[{\"function\":\"median\",\"name\":\"m\"}],\"agg\":[]}");
    try std.testing.expectError(error.UnsupportedMergeFunction, merge(a, &.{answer}));
}

test "fanout aligned: only explicit version acknowledgement is cached; physical ranges use a guarded operation" {
    const Mock = struct {
        caps: usize = 0,
        plans: usize = 0,
        bad: bool = false,
        fn invoke(raw: *anyopaque, a: A, _: usize, bytes: []const u8) ![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const payload = try parse(a, bytes);
            const operation = try string(try member(payload, "operation"));
            if (std.mem.eql(u8, operation, "capabilities")) {
                self.caps += 1;
                return a.dupe(u8, if (self.bad) "{\"aligned_join_version\":true}" else "{\"aligned_join_version\":1}");
            }
            if (std.mem.eql(u8, operation, "prepare_aggregate")) {
                self.plans += 1;
                return a.dupe(u8, "{\"aligned_join_version\":1,\"selections\":[{\"alignment\":{\"low\":1,\"high\":9,\"build\":{\"start\":0,\"end\":1},\"build_snapshot\":{\"etag\":\"e\",\"size\":100},\"probes\":[{\"etag\":\"e\",\"size\":100}]},\"row_groups\":[[0,1]]}]}");
            }
            if (!std.mem.eql(u8, operation, "partial_aligned_join_aggregate")) return error.InvalidWorkerResponse;
            _ = try member(try member(payload, "partial"), "alignment");
            return a.dupe(u8, "{\"partial_version\":2,\"schema_fingerprint\":\"s\",\"plan_digest\":\"p\",\"avg_decimal\":{},\"aggregates\":[{\"function\":\"count\",\"name\":\"n\"}],\"groups\":[],\"agg\":{\"_a0\":1}}");
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const req = try parse(a, "{\"inputs\":[\"x\"],\"aggregate\":\"count(*) AS n\",\"join_strategy\":\"aligned\",\"join\":{}}");
    var mock: Mock = .{};
    var known = false;
    const transport: Transport = .{ .ctx = &mock, .invoke = Mock.invoke, .aligned_v1 = &known };
    for (0..3) |_| _ = try run(a, std.heap.smp_allocator, transport, req, .{ .workers = 1 });
    try std.testing.expectEqual(@as(usize, 1), mock.caps);
    try std.testing.expectEqual(@as(usize, 3), mock.plans);
    known = false;
    mock.bad = true;
    try std.testing.expectError(error.UnsupportedPlanVersion, run(a, std.heap.smp_allocator, transport, req, .{ .workers = 1 }));
    try std.testing.expect(!known);
    try std.testing.expectEqual(@as(usize, 3), mock.plans);
}

test "fanout: non-finite float SUM, AVG, MIN, MAX and overflowed worker sums merge across two and three workers" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const head =
        \\{"partial_version":2,"schema_fingerprint":"s","plan_digest":"p","groups":[],"avg_decimal":{},"aggregates":[{"function":"sum","name":"s"},{"function":"avg","name":"a"},{"function":"min","name":"mn"},{"function":"max","name":"mx"}],"agg":
    ;
    const w_one = try parse(a, head ++ \\{"_a0":1.0,"_a1":{"sum":1.0,"count":1},"_a2":1.0,"_a3":1.0}}
    );
    const w_two = try parse(a, head ++ \\{"_a0":2.0,"_a1":{"sum":2.0,"count":1},"_a2":2.0,"_a3":2.0}}
    );
    const w_nan = try parse(a, head ++ \\{"_a0":"NaN","_a1":{"sum":"NaN","count":1},"_a2":"NaN","_a3":"NaN"}}
    );
    const w_inf = try parse(a, head ++ \\{"_a0":"Infinity","_a1":{"sum":"Infinity","count":1},"_a2":"Infinity","_a3":"Infinity"}}
    );
    const w_ninf = try parse(a, head ++ \\{"_a0":"-Infinity","_a1":{"sum":"-Infinity","count":1},"_a2":"-Infinity","_a3":"-Infinity"}}
    );
    const w_big = try parse(a, head ++ \\{"_a0":1e308,"_a1":{"sum":1e308,"count":1},"_a2":1e308,"_a3":1e308}}
    );
    const w_neg_big = try parse(a, head ++ \\{"_a0":-1e308,"_a1":{"sum":-1e308,"count":1},"_a2":-1e308,"_a3":-1e308}}
    );

    // NaN in one worker only (2 and 3 workers): SUM/AVG/MAX are NaN, MIN keeps finite minimum.
    for ([_][]const V{ &.{ w_nan, w_one }, &.{ w_one, w_nan, w_two } }) |parts| {
        const out = try merge(a, parts);
        try std.testing.expectEqualStrings("NaN", (try member(out, "s")).string);
        try std.testing.expectEqualStrings("NaN", (try member(out, "a")).string);
        try std.testing.expectEqual(@as(f64, 1.0), try floatValue(try member(out, "mn")));
        try std.testing.expectEqualStrings("NaN", (try member(out, "mx")).string);
    }

    // +Infinity in one worker and -Infinity in another (2 and 3 workers): SUM/AVG are NaN, MIN=-Inf, MAX=+Inf.
    for ([_][]const V{ &.{ w_inf, w_ninf }, &.{ w_inf, w_one, w_ninf } }) |parts| {
        const out = try merge(a, parts);
        try std.testing.expectEqualStrings("NaN", (try member(out, "s")).string);
        try std.testing.expectEqualStrings("NaN", (try member(out, "a")).string);
        try std.testing.expectEqualStrings("-Infinity", (try member(out, "mn")).string);
        try std.testing.expectEqualStrings("Infinity", (try member(out, "mx")).string);
    }

    // Worker sum overflowing to Infinity merges as Infinity (both alone and with finite/-1e308 workers);
    // two finite 1e308 workers also finalize as Infinity for SUM and AVG.
    for ([_][]const V{ &.{ w_inf, w_neg_big }, &.{ w_inf, w_one, w_neg_big }, &.{ w_big, w_big } }) |parts| {
        const out = try merge(a, parts);
        try std.testing.expectEqualStrings("Infinity", (try member(out, "s")).string);
        try std.testing.expectEqualStrings("Infinity", (try member(out, "a")).string);
    }

    // Grouped: group present in only one worker (NaN, -Infinity, +Infinity) plus multi-worker groups.
    const ghead =
        \\{"partial_version":2,"schema_fingerprint":"s","plan_digest":"p","groups":["k"],"avg_decimal":{},"aggregates":[{"function":"sum","name":"s"},{"function":"avg","name":"a"},{"function":"min","name":"mn"},{"function":"max","name":"mx"}],"agg":
    ;
    const gw0 = try parse(a, ghead ++
        \\[{"_g0":1,"_a0":"NaN","_a1":{"sum":"NaN","count":1},"_a2":"NaN","_a3":"NaN"},{"_g0":2,"_a0":"Infinity","_a1":{"sum":"Infinity","count":1},"_a2":"Infinity","_a3":"Infinity"},{"_g0":3,"_a0":"-Infinity","_a1":{"sum":"-Infinity","count":1},"_a2":"-Infinity","_a3":"-Infinity"}]}
    );
    const gw1 = try parse(a, ghead ++
        \\[{"_g0":1,"_a0":2.0,"_a1":{"sum":2.0,"count":1},"_a2":2.0,"_a3":2.0},{"_g0":2,"_a0":"-Infinity","_a1":{"sum":"-Infinity","count":1},"_a2":"-Infinity","_a3":"-Infinity"},{"_g0":4,"_a0":"NaN","_a1":{"sum":"NaN","count":1},"_a2":"NaN","_a3":"NaN"}]}
    );
    const gw2 = try parse(a, ghead ++
        \\[{"_g0":1,"_a0":5.0,"_a1":{"sum":5.0,"count":1},"_a2":5.0,"_a3":5.0}]}
    );
    const rows = try array(try merge(a, &.{ gw0, gw1, gw2 }));
    try std.testing.expectEqual(@as(usize, 4), rows.len);
    for (rows) |row| {
        const k = try smallInt(try member(row, "k"));
        switch (k) {
            1 => {
                try std.testing.expectEqualStrings("NaN", (try member(row, "s")).string);
                try std.testing.expectEqualStrings("NaN", (try member(row, "a")).string);
                try std.testing.expectEqual(@as(f64, 2.0), try floatValue(try member(row, "mn")));
                try std.testing.expectEqualStrings("NaN", (try member(row, "mx")).string);
            },
            2 => {
                try std.testing.expectEqualStrings("NaN", (try member(row, "s")).string);
                try std.testing.expectEqualStrings("NaN", (try member(row, "a")).string);
                try std.testing.expectEqualStrings("-Infinity", (try member(row, "mn")).string);
                try std.testing.expectEqualStrings("Infinity", (try member(row, "mx")).string);
            },
            3 => {
                try std.testing.expectEqualStrings("-Infinity", (try member(row, "s")).string);
                try std.testing.expectEqualStrings("-Infinity", (try member(row, "a")).string);
                try std.testing.expectEqualStrings("-Infinity", (try member(row, "mn")).string);
                try std.testing.expectEqualStrings("-Infinity", (try member(row, "mx")).string);
            },
            4 => {
                try std.testing.expectEqualStrings("NaN", (try member(row, "s")).string);
                try std.testing.expectEqualStrings("NaN", (try member(row, "a")).string);
                try std.testing.expectEqualStrings("NaN", (try member(row, "mn")).string);
                try std.testing.expectEqualStrings("NaN", (try member(row, "mx")).string);
            },
            else => unreachable,
        }
    }

    // String MIN/MAX containing literal "Infinity" still compares as text against ordinary strings.
    try std.testing.expectEqual(std.math.Order.lt, try compare(text("Infinity"), text("apple")));
}
