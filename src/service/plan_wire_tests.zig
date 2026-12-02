//! Structured plan versions 1 and 2 between the coordinator (`engine.fanout.run`) and the worker's entry point
//! (`handler.handle`), over an in-process transport: the same bytes a Lambda Invoke carries, with no network.
//!
//! A worker of the version before this one (`old`) is the current handler behind that version's two differences, which
//! are all there are: its capability answer lists plan version 1 alone, and a request that names plan version 2 is
//! refused `UnsupportedPlanVersion`, as `request.zig` refused any version but 1.
const std = @import("std");
const zpq = @import("zpq");
const handler = @import("handler.zig");
const engine = zpq.engine;
const fanout = engine.fanout;
const fanout_plan = engine.fanout_plan;
const syntax = zpq.core.expr.syntax;
const V = std.json.Value;

const gpa = std.testing.allocator;
const fixture = "ci/fixtures/parquet/full_match.parquet";
const pattern = "ci/fixtures/parquet/full_matc*.parquet";

const Kind = enum { new, old, silent };
const Seen = struct { op: enum { capabilities, prepare, query }, version: u32, flat: bool };

const caps_old = "{\"structured_plan_versions\":[1],\"prepare_aggregate_version\":1,\"partial_aggregate_version\":2,\"partial_join_aggregate_version\":2,\"replicated_join_max_bytes\":67108864,\"aligned_join_version\":1}";
const caps_silent = "{\"structured_plan_versions\":[],\"prepare_aggregate_version\":1,\"partial_aggregate_version\":2,\"partial_join_aggregate_version\":2,\"replicated_join_max_bytes\":67108864,\"aligned_join_version\":1}";

/// One worker per endpoint, each a handler of its own kind; what each was sent is logged.
const World = struct {
    kinds: []const Kind,
    pool: handler.PersistentPool,
    seen: std.ArrayList(Seen) = .empty,
    probes: usize = 0,

    fn deinit(self: *World) void {
        self.pool.deinit();
        self.seen.deinit(gpa);
    }

    fn transport(self: *World) fanout.Transport {
        return .{ .ctx = self, .invoke = invoke, .endpoints = self.kinds.len };
    }

    fn invoke(ctx: *anyopaque, a: std.mem.Allocator, index: usize, body: []const u8) anyerror![]const u8 {
        const self: *World = @ptrCast(@alignCast(ctx));
        const kind = self.kinds[index % self.kinds.len];
        const req = try std.json.parseFromSliceLeaky(V, a, body, .{});
        const operation = if (req.object.get("operation")) |v| v.string else "query";
        const version: u32 = if (req.object.get("plan_version")) |v| @intCast(v.integer) else 0;
        const plan = req.object.get("plan");
        const is_capabilities = std.mem.eql(u8, operation, "capabilities");
        try self.seen.append(gpa, .{
            .op = if (is_capabilities) .capabilities else if (std.mem.eql(u8, operation, "prepare_aggregate")) .prepare else .query,
            .version = version,
            .flat = if (plan) |p| p == .object and p.object.contains("nodes") else false,
        });
        if (is_capabilities) {
            self.probes += 1;
            switch (kind) {
                .old => return a.dupe(u8, caps_old),
                .silent => return a.dupe(u8, caps_silent),
                .new => {},
            }
        }
        if (kind == .old and version == 2) return a.dupe(u8, "{\"error\":\"bad_json\",\"reason\":\"UnsupportedPlanVersion\"}");
        const answer = try handler.handle(std.testing.io, gpa, .empty, body, &self.pool, null);
        defer gpa.free(answer);
        return a.dupe(u8, answer);
    }

    /// The version every prepare and every query of the run named, or null if they did not agree.
    fn planVersion(self: *const World) ?u32 {
        var version: ?u32 = null;
        for (self.seen.items) |s| {
            if (s.op == .capabilities) continue;
            if (version != null and version.? != s.version) return null;
            version = s.version;
        }
        return version;
    }

    /// Whether every plan that crossed the wire is the flat form.
    fn allFlat(self: *const World, want: bool) bool {
        for (self.seen.items) |s| {
            if (s.op == .query and s.flat != want) return false;
        }
        return true;
    }
};

const Case = struct { aggregate: []const u8, group_by: ?[]const u8 = null, filter: ?[]const u8 = null };

/// Every kind of node the wire has, run for real: a CASE with conditions of three kinds, calls, arithmetic, a cast, and
/// filters of every predicate kind.
const cases = [_]Case{
    .{ .aggregate = "count(*) AS c, sum(n) AS sn" },
    .{
        .aggregate = "sum(CASE WHEN n IS NULL THEN 0 WHEN b IN (1, 2, 3) THEN n * 2 ELSE n + 1 END) AS s, max(CASE WHEN s LIKE 'k00%' THEN ts END) AS m, count(*) AS c",
        .group_by = "b AS g",
    },
    .{
        .aggregate = "sum(coalesce(n, -1) * 2 - u) AS t, min(lower(s)) AS ms, avg(x * 2.0 + 1) AS ax, count(n) AS cn",
        .group_by = "b AS g",
        .filter = "(ts BETWEEN 10 AND 1500 AND NOT (b = 3)) OR s LIKE 'k0001%'",
    },
    .{ .aggregate = "sum(n) AS sn, avg(n) AS an, min(s) AS ms", .filter = "n IS NOT NULL AND ts NOT BETWEEN 100 AND 200 AND b NOT IN (4, 5)" },
};

fn requestOf(a: std.mem.Allocator, c: Case, inputs: []const []const u8) !V {
    const Wire = struct { inputs: []const []const u8, aggregate: []const u8, group_by: ?[]const u8, filter: ?[]const u8 };
    const text = try std.json.Stringify.valueAlloc(a, Wire{ .inputs = inputs, .aggregate = c.aggregate, .group_by = c.group_by, .filter = c.filter }, .{ .emit_null_optional_fields = false });
    return fanout.parse(a, text);
}

/// What one process answers whole, with no coordinator and no plan: the reference.
fn whole(a: std.mem.Allocator, c: Case, pool: *handler.PersistentPool) !V {
    const text = try std.json.Stringify.valueAlloc(a, try requestOf(a, c, &.{fixture}), .{});
    const answer = try handler.handle(std.testing.io, gpa, .empty, text, pool, null);
    defer gpa.free(answer);
    const parsed = try fanout.parse(a, try a.dupe(u8, answer));
    return parsed.object.get("agg") orelse {
        std.debug.print("no answer for {s}: {s}\n", .{ c.aggregate, answer });
        return error.NoAnswer;
    };
}

fn number(v: V) !f64 {
    return switch (v) {
        .number_string => |s| try std.fmt.parseFloat(f64, s),
        .integer => |n| @floatFromInt(n),
        .float => |f| f,
        else => error.NotANumber,
    };
}

/// Answers equal, groups in any order, numbers to the tolerance of the merge's own float order.
fn same(l: V, r: V) bool {
    if (l == .null or r == .null) return l == .null and r == .null;
    if (l == .number_string or l == .integer or l == .float) {
        const x = number(l) catch return false;
        const y = number(r) catch return false;
        return @abs(x - y) <= 1e-9 * @max(1, @max(@abs(x), @abs(y)));
    }
    if (l == .string and r == .string) return std.mem.eql(u8, l.string, r.string);
    if (l == .bool and r == .bool) return l.bool == r.bool;
    if (l == .object and r == .object) {
        if (l.object.count() != r.object.count()) return false;
        for (l.object.keys(), l.object.values()) |key, val| if (!same(val, r.object.get(key) orelse return false)) return false;
        return true;
    }
    if (l == .array and r == .array) {
        if (l.array.items.len != r.array.items.len) return false;
        for (l.array.items) |row| {
            var found = false;
            for (r.array.items) |other| if (same(row, other)) {
                found = true;
                break;
            };
            if (!found) return false;
        }
        return true;
    }
    return false;
}

test "plan wire: every mix of old and new workers negotiates, and answers as one process does" {
    const Fleet = struct { kinds: []const Kind, version: u32 };
    const fleets = [_]Fleet{
        .{ .kinds = &.{.new}, .version = 2 },
        .{ .kinds = &.{ .new, .new, .new }, .version = 2 },
        .{ .kinds = &.{.old}, .version = 1 },
        .{ .kinds = &.{ .new, .old }, .version = 1 },
        .{ .kinds = &.{ .old, .new }, .version = 1 },
        .{ .kinds = &.{ .new, .new, .old }, .version = 1 },
    };
    var reference: handler.PersistentPool = .sized(256 << 20);
    defer reference.deinit();
    for (cases) |c| {
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        const a = arena.allocator();
        const want = try whole(a, c, &reference);
        for (fleets) |fleet| {
            var world: World = .{ .kinds = fleet.kinds, .pool = .sized(256 << 20) };
            defer world.deinit();
            const out = try fanout.run(a, std.heap.smp_allocator, world.transport(), try requestOf(a, c, &.{pattern}), .{ .workers = 4, .concurrency = 1 });
            // One question per worker, and the one version everywhere after it.
            try std.testing.expectEqual(fleet.kinds.len, world.probes);
            try std.testing.expectEqual(@as(?u32, fleet.version), world.planVersion());
            try std.testing.expect(world.allFlat(fleet.version == 2));
            const got = out.object.get("agg").?;
            if (!same(got, want)) {
                std.debug.print("{s} on {any}:\ngot  {s}\nwant {s}\n", .{ c.aggregate, fleet.kinds, try std.json.Stringify.valueAlloc(a, got, .{}), try std.json.Stringify.valueAlloc(a, want, .{}) });
                return error.AnswerMismatch;
            }
        }
    }
}

test "plan wire: a worker with no structured plan in common with the rest leaves the fleet with nothing to send" {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][]const Kind{ &.{.silent}, &.{ .new, .silent }, &.{ .silent, .new } }) |kinds| {
        var world: World = .{ .kinds = kinds, .pool = .sized(256 << 20) };
        defer world.deinit();
        try std.testing.expectError(error.UnsupportedPlanVersion, fanout.run(a, std.heap.smp_allocator, world.transport(), try requestOf(a, cases[0], &.{pattern}), .{ .workers = 2, .concurrency = 1 }));
        // Only capabilities were asked: no worker saw a plan, or a request to prepare one.
        for (world.seen.items) |s| try std.testing.expectEqual(.capabilities, s.op);
    }
}

/// A body that sends `plan` as version `version` to `query`, and the response's `reason` (or "ok").
fn reason(a: std.mem.Allocator, pool: *handler.PersistentPool, body: []const u8) ![]const u8 {
    const answer = try handler.handle(std.testing.io, gpa, .empty, body, pool, null);
    defer gpa.free(answer);
    const parsed = try fanout.parse(a, try a.dupe(u8, answer));
    if (parsed.object.get("error") == null) return "ok";
    return if (parsed.object.get("reason")) |r| r.string else "no reason";
}

fn planBody(a: std.mem.Allocator, version: []const u8, plan: []const u8) ![]const u8 {
    return std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}\"],\"plan_version\":{s},\"plan\":{s}}}", .{ fixture, version, plan });
}

test "plan wire: the worker's entry point refuses a plan that is not a plan of the version it names, each by its name" {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: handler.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const good = "{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"]],\"calls\":[{\"func\":\"sum\",\"arg\":0,\"alias\":\"_a0\"}]}";
    try std.testing.expectEqualStrings("ok", try reason(a, &pool, try planBody(a, "2", good)));
    // Versions: 3, none, 0, a string; and 2 for a request that holds no plan.
    for ([_][]const u8{ "3", "0", "\"2\"", "2.0", "[2]" }) |v| {
        try std.testing.expectEqualStrings("UnsupportedPlanVersion", try reason(a, &pool, try planBody(a, v, good)));
    }
    try std.testing.expectEqualStrings("UnsupportedPlanVersion", try reason(a, &pool, "{\"inputs\":[\"" ++ fixture ++ "\"],\"plan\":{}}"));
    try std.testing.expectEqualStrings("UnsupportedPlanVersion", try reason(a, &pool, "{\"inputs\":[\"" ++ fixture ++ "\"],\"plan_version\":2,\"aggregate\":\"count(*)\"}"));
    // A plan of one version sent as the other is not a plan of that one.
    try std.testing.expectEqualStrings("BadFieldType", try reason(a, &pool, try planBody(a, "1", good)));
    const nested = "{\"aggregate\":true,\"calls\":[{\"func\":\"count\",\"arg\":null,\"where\":null,\"alias\":\"_a0\",\"default_name\":null}],\"keys\":null,\"filter\":null}";
    try std.testing.expectEqualStrings("ok", try reason(a, &pool, try planBody(a, "1", nested)));
    try std.testing.expectEqualStrings("BadFieldType", try reason(a, &pool, try planBody(a, "2", nested)));
    // Indices: a later node, itself, a negative, a huge one, an unused node, a node used twice, a predicate for an
    // expression.
    for ([_][]const u8{
        "{\"aggregate\":true,\"nodes\":[[\"neg\",1],[\"col\",\"n\"]],\"calls\":[{\"func\":\"sum\",\"arg\":0,\"alias\":\"a\"}]}",
        "{\"aggregate\":true,\"nodes\":[[\"neg\",0]],\"calls\":[{\"func\":\"sum\",\"arg\":0,\"alias\":\"a\"}]}",
        "{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"],[\"neg\",-1]],\"calls\":[{\"func\":\"sum\",\"arg\":1,\"alias\":\"a\"}]}",
        "{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"]],\"calls\":[{\"func\":\"sum\",\"arg\":4294967296,\"alias\":\"a\"}]}",
        "{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"],[\"col\",\"b\"]],\"calls\":[{\"func\":\"sum\",\"arg\":0,\"alias\":\"a\"}]}",
        "{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"]],\"calls\":[{\"func\":\"sum\",\"arg\":0,\"arg2\":0,\"alias\":\"a\"}]}",
        "{\"aggregate\":true,\"nodes\":[[\"bool\",\"true\"]],\"calls\":[{\"func\":\"sum\",\"arg\":0,\"alias\":\"a\"}]}",
        "{\"aggregate\":true,\"nodes\":[],\"calls\":[],\"keys\":[],\"filter\":0}",
    }) |plan| try std.testing.expectEqualStrings("BadFieldType", try reason(a, &pool, try planBody(a, "2", plan)));
    // Nesting past the constant is refused by that name, however far it goes.
    var deep: std.Io.Writer.Allocating = .init(a);
    try deep.writer.writeAll("{\"aggregate\":true,\"calls\":[],\"nodes\":[");
    for (0..4000) |_| try deep.writer.writeByte('[');
    for (0..4000) |_| try deep.writer.writeByte(']');
    try deep.writer.writeAll("]}");
    try std.testing.expectEqualStrings("PlanTooDeep", try reason(a, &pool, try planBody(a, "2", deep.written())));
}

/// A chain of `links` additions over `n`: `sum(n + 1 + ... + 1)`, built by a loop.
fn chain(a: std.mem.Allocator, links: usize) !syntax.Query {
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

test "plan wire: a plan of either version is admitted at the same depth, and deeper is refused by name, not by the stack" {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: handler.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    var admitted: usize = 0;
    var refused: usize = 0;
    var last_refusal: []const u8 = "";
    // The text of the same chain, written as the fragment the coordinator parses, as version 1 and as version 2.
    for (28..40) |links| {
        var text: std.Io.Writer.Allocating = .init(a);
        try text.writer.writeAll("sum(n");
        for (0..links) |_| try text.writer.writeAll(" + 1");
        try text.writer.writeAll(") AS s");
        const fragment = try std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}\"],\"aggregate\":\"{s}\"}}", .{ fixture, text.written() });
        const query = try chain(a, links);
        const v1 = try planBody(a, "1", try std.json.Stringify.valueAlloc(a, try fanout_plan.encode(a, &query, 1), .{}));
        const v2 = try planBody(a, "2", try std.json.Stringify.valueAlloc(a, try fanout_plan.encode(a, &query, 2), .{}));
        const by_text = try reason(a, &pool, fragment);
        try std.testing.expectEqualStrings(by_text, try reason(a, &pool, v1));
        try std.testing.expectEqualStrings(by_text, try reason(a, &pool, v2));
        if (std.mem.eql(u8, by_text, "ok")) admitted += 1 else {
            refused += 1;
            last_refusal = by_text;
        }
    }
    // The range holds the public cap: some chains are admitted and some are not, so the comparison above met both.
    try std.testing.expect(admitted > 0 and refused > 0);
    std.debug.print("plan wire: chains of 28..39 links: {d} admitted, {d} refused ({s})\n", .{ admitted, refused, last_refusal });
    // Far past any stack: version 2 decodes it whole and the binder's own depth limit refuses it, as it refuses the
    // fragment. Version 1 cannot carry it at all, and says so before a worker is asked.
    const deep = try chain(a, 5000);
    try std.testing.expectError(error.PlanTooDeep, fanout_plan.encode(a, &deep, 1));
    const refusal = try reason(a, &pool, try planBody(a, "2", try std.json.Stringify.valueAlloc(a, try fanout_plan.encode(a, &deep, 2), .{})));
    try std.testing.expectEqualStrings(last_refusal, refusal);
}

test "plan wire: version 1 is what it was: the plan's bytes, its digest and its admission" {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: handler.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    for (cases) |c| {
        // The preparation a version 1 coordinator asks for, and what it carries.
        var body = try requestOf(a, c, &.{pattern});
        try body.object.put(a, "operation", .{ .string = "prepare_aggregate" });
        try body.object.put(a, "plan_version", .{ .integer = 1 });
        const answer = try handler.handle(std.testing.io, gpa, .empty, try std.json.Stringify.valueAlloc(a, body, .{}), &pool, null);
        defer gpa.free(answer);
        var prepared = try std.json.parseFromSliceLeaky(V, a, answer, .{});
        try std.testing.expectEqual(@as(i64, 1), prepared.object.get("plan_version").?.integer);
        // The plan is the nested JSON `syntax.Query` has always been written as, and its digest is over those bytes.
        const merged = try fanout_plan.mergeable(a, c.aggregate, c.group_by, c.filter);
        const bytes = try std.json.Stringify.valueAlloc(a, merged.query, .{});
        try std.testing.expectEqualStrings(bytes, try std.json.Stringify.valueAlloc(a, prepared.object.get("plan").?, .{}));
        var hash: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(bytes, &hash, .{});
        const members = try fanout_plan.partialMembers(a, merged);
        try std.testing.expect(std.mem.indexOf(u8, members, &std.fmt.bytesToHex(hash[0..16].*, .lower)) != null);
        // Version 2 of the same preparation is the same plan: decoded, they are one query.
        try body.object.put(a, "plan_version", .{ .integer = 2 });
        const answer2 = try handler.handle(std.testing.io, gpa, .empty, try std.json.Stringify.valueAlloc(a, body, .{}), &pool, null);
        defer gpa.free(answer2);
        var prepared2 = try std.json.parseFromSliceLeaky(V, a, answer2, .{});
        try std.testing.expectEqual(@as(i64, 2), prepared2.object.get("plan_version").?.integer);
        const q1 = try fanout_plan.decode(a, prepared.object.get("plan").?, 1);
        const q2 = try fanout_plan.decode(a, prepared2.object.get("plan").?, 2);
        try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(a, q1, .{}), try std.json.Stringify.valueAlloc(a, q2, .{}));
        // The same fields, but for the plan, answer in both versions, and a plan that is v2 only where v1 is
        // refused names its version.
        for ([_][]const u8{ "plan", "plan_version" }) |k| {
            _ = prepared.object.orderedRemove(k);
            _ = prepared2.object.orderedRemove(k);
        }
        try std.testing.expectEqualStrings(try std.json.Stringify.valueAlloc(a, prepared, .{}), try std.json.Stringify.valueAlloc(a, prepared2, .{}));
    }
    // A preparation in a version a worker does not read is refused as a request, before it opens an input.
    try std.testing.expectEqualStrings("UnsupportedPlanVersion", try reason(a, &pool, "{\"operation\":\"prepare_aggregate\",\"plan_version\":3,\"inputs\":[\"" ++ pattern ++ "\"],\"aggregate\":\"count(*) AS n\"}"));
    // Capabilities say what a coordinator negotiates on: the plan versions, and the partial version, which is another
    // thing.
    const caps = try handler.handle(std.testing.io, gpa, .empty, "{\"operation\":\"capabilities\"}", &pool, null);
    defer gpa.free(caps);
    const parsed = try std.json.parseFromSliceLeaky(V, a, caps, .{});
    try std.testing.expectEqual(@as(usize, 2), parsed.object.get("structured_plan_versions").?.array.items.len);
    try std.testing.expectEqual(@as(i64, 1), parsed.object.get("structured_plan_versions").?.array.items[0].integer);
    try std.testing.expectEqual(@as(i64, 2), parsed.object.get("structured_plan_versions").?.array.items[1].integer);
    try std.testing.expectEqual(@as(i64, 1), parsed.object.get("prepare_aggregate_version").?.integer);
    try std.testing.expectEqual(@as(i64, 2), parsed.object.get("partial_aggregate_version").?.integer);
}
