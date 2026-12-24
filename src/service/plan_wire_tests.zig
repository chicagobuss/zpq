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

const no_environment = "POSIX environment fixture";
/// Workers do their part of an aggregate with today's engine: the new one refuses it.
const workers_env: std.process.Environ = if (zpq.test_skip.lacks(.posix)) .empty else zpq.io.s3.testEnviron(&.{"ZPQ_ENGINE=today"});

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
        const answer = try handler.handle(std.testing.io, gpa, workers_env, body, &self.pool, null);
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
    const answer = try handler.handle(std.testing.io, gpa, workers_env, text, pool, null);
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

/// What a worker built at the integration base (`b9ea0f6b`) wrote for these fragments, captured from its own
/// `prepare_aggregate` answer and `partial_aggregate` digest: the plan's bytes and the first 16 bytes of their SHA-256.
/// Nothing here is computed by the code under test.
const historical = [_]struct { aggregate: []const u8, group_by: ?[]const u8, filter: ?[]const u8, digest: []const u8, plan: []const u8 }{
    .{
        .aggregate = "count(*) AS c, sum(n) AS sn",
        .group_by = null,
        .filter = null,
        .digest = "8484699cabae261d13f96bcdcd6ef353",
        .plan =
        \\{"join":null,"aggregate":true,"calls":[{"func":"count","arg":null,"where":null,"alias":"_a0","default_name":null,"state":false,"boolean_only":false,"sql_temporals":false,"arg2":null},{"func":"sum","arg":{"column":"n"},"where":null,"alias":"_a1","default_name":null,"state":false,"boolean_only":false,"sql_temporals":false,"arg2":null}],"keys":null,"filter":null,"select":null,"columns":[],"hidden":[],"row_keys":[]}
        ,
    },
    .{
        .aggregate = "sum(CASE WHEN n IS NULL THEN 0 WHEN b IN (1, 2, 3) THEN n * 2 ELSE n + 1 END) AS s, max(CASE WHEN s LIKE 'k00%' THEN ts END) AS m, count(*) AS c",
        .group_by = "b AS g",
        .filter = null,
        .digest = "23362a980f1f9251d23a2aaee44e1b05",
        .plan =
        \\{"join":null,"aggregate":true,"calls":[{"func":"sum","arg":{"case_":{"whens":[{"cond":{"null_check":{"column":"n","is_not":false}},"then":{"number":{"token":"0","floating":false}}},{"cond":{"in_list":{"operand":{"column":"b","make_date":false},"values":["1","2","3"],"negate":false}},"then":{"binary":{"op":"mul","left":{"column":"n"},"right":{"number":{"token":"2","floating":false}}}}}],"else_":{"binary":{"op":"add","left":{"column":"n"},"right":{"number":{"token":"1","floating":false}}}}}},"where":null,"alias":"_a0","default_name":null,"state":false,"boolean_only":false,"sql_temporals":false,"arg2":null},{"func":"max","arg":{"case_":{"whens":[{"cond":{"like":{"column":"s","pattern":"'k00%'","negate":false,"fold":false}},"then":{"column":"ts"}}],"else_":null}},"where":null,"alias":"_a1","default_name":null,"state":false,"boolean_only":false,"sql_temporals":false,"arg2":null},{"func":"count","arg":null,"where":null,"alias":"_a2","default_name":null,"state":false,"boolean_only":false,"sql_temporals":false,"arg2":null}],"keys":[{"expr":{"column":"b"},"alias":"_g0","display":"b"}],"filter":null,"select":null,"columns":[],"hidden":[],"row_keys":[]}
        ,
    },
    .{
        .aggregate = "sum(n) AS sn, avg(n) AS an, min(s) AS ms",
        .group_by = null,
        .filter = "n IS NOT NULL AND ts NOT BETWEEN 100 AND 200 AND b NOT IN (4, 5)",
        .digest = "3a6acef3a4fcc9a59e69aff8f3cd374a",
        .plan =
        \\{"join":null,"aggregate":true,"calls":[{"func":"sum","arg":{"column":"n"},"where":null,"alias":"_a0","default_name":null,"state":false,"boolean_only":false,"sql_temporals":false,"arg2":null},{"func":"avg","arg":{"column":"n"},"where":null,"alias":"_a1","default_name":null,"state":true,"boolean_only":false,"sql_temporals":false,"arg2":null},{"func":"min","arg":{"column":"s"},"where":null,"alias":"_a2","default_name":null,"state":false,"boolean_only":false,"sql_temporals":false,"arg2":null}],"keys":null,"filter":{"and_":[{"null_check":{"column":"n","is_not":true}},{"not_":{"between":{"operand":{"column":"ts","make_date":false},"low":"100","high":"200","negate":false}}},{"in_list":{"operand":{"column":"b","make_date":false},"values":["4","5"],"negate":true}}]},"select":null,"columns":[],"hidden":[],"row_keys":[]}
        ,
    },
};

test "plan wire: every mix of old and new workers negotiates, and answers as one process does" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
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
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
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
    const answer = try handler.handle(std.testing.io, gpa, workers_env, body, pool, null);
    defer gpa.free(answer);
    const parsed = try fanout.parse(a, try a.dupe(u8, answer));
    if (parsed.object.get("error") == null) return "ok";
    return if (parsed.object.get("reason")) |r| r.string else "no reason";
}

fn planBody(a: std.mem.Allocator, version: []const u8, plan: []const u8) ![]const u8 {
    return std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}\"],\"plan_version\":{s},\"plan\":{s}}}", .{ fixture, version, plan });
}

test "plan wire: the worker's entry point refuses a plan that is not a plan of the version it names, each by its name" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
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
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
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
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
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
        const answer = try handler.handle(std.testing.io, gpa, workers_env, try std.json.Stringify.valueAlloc(a, body, .{}), &pool, null);
        defer gpa.free(answer);
        var prepared = try std.json.parseFromSliceLeaky(V, a, answer, .{});
        try std.testing.expectEqual(@as(i64, 1), prepared.object.get("plan_version").?.integer);
        // The plan is the nested JSON `syntax.Query` has always been written as, and its digest is over those bytes.
        const merged = try fanout_plan.mergeable(a, c.aggregate, c.group_by, c.filter);
        const bytes = try std.json.Stringify.valueAlloc(a, merged.query, .{});
        try std.testing.expectEqualStrings(bytes, try std.json.Stringify.valueAlloc(a, prepared.object.get("plan").?, .{}));
        var hash: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(bytes, &hash, .{});
        const members = try fanout_plan.partialMembers(a, a, merged);
        try std.testing.expect(std.mem.indexOf(u8, members, &std.fmt.bytesToHex(hash[0..16].*, .lower)) != null);
        // Version 2 of the same preparation is the same plan: decoded, they are one query.
        try body.object.put(a, "plan_version", .{ .integer = 2 });
        const answer2 = try handler.handle(std.testing.io, gpa, workers_env, try std.json.Stringify.valueAlloc(a, body, .{}), &pool, null);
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
    const caps = try handler.handle(std.testing.io, gpa, workers_env, "{\"operation\":\"capabilities\"}", &pool, null);
    defer gpa.free(caps);
    const parsed = try std.json.parseFromSliceLeaky(V, a, caps, .{});
    try std.testing.expectEqual(@as(usize, 2), parsed.object.get("structured_plan_versions").?.array.items.len);
    try std.testing.expectEqual(@as(i64, 1), parsed.object.get("structured_plan_versions").?.array.items[0].integer);
    try std.testing.expectEqual(@as(i64, 2), parsed.object.get("structured_plan_versions").?.array.items[1].integer);
    try std.testing.expectEqual(@as(i64, 1), parsed.object.get("prepare_aggregate_version").?.integer);
    try std.testing.expectEqual(@as(i64, 2), parsed.object.get("partial_aggregate_version").?.integer);
}

test "plan wire: version 1 is what the integration base wrote: the plan's bytes and its digest, from a captured worker" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: handler.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    for (historical) |h| {
        const merged = try fanout_plan.mergeable(a, h.aggregate, h.group_by, h.filter);
        // The typed writer's bytes, the digest this build computes, and what its worker answers on the wire.
        try std.testing.expectEqualStrings(h.plan, try std.json.Stringify.valueAlloc(a, merged.query, .{}));
        const members = try fanout_plan.partialMembers(a, a, merged);
        try std.testing.expect(std.mem.indexOf(u8, members, h.digest) != null);
        const Wire = struct { operation: []const u8, plan_version: u32, inputs: []const []const u8, aggregate: []const u8, group_by: ?[]const u8, filter: ?[]const u8 };
        const prepare = try std.json.Stringify.valueAlloc(a, Wire{ .operation = "prepare_aggregate", .plan_version = 1, .inputs = &.{pattern}, .aggregate = h.aggregate, .group_by = h.group_by, .filter = h.filter }, .{ .emit_null_optional_fields = false });
        const answer = try handler.handle(std.testing.io, gpa, workers_env, prepare, &pool, null);
        defer gpa.free(answer);
        const at = std.mem.indexOf(u8, answer, "\"plan\":").? + "\"plan\":".len;
        try std.testing.expect(std.mem.startsWith(u8, answer[at..], h.plan));
        const partial = try std.fmt.allocPrint(a, "{{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{{\"inputs\":[\"{s}\"],\"row_groups\":[[0,1,1]],\"aggregate\":{f}{s}{s}}}}}", .{
            fixture,
            std.json.fmt(h.aggregate, .{}),
            if (h.group_by) |g| try std.fmt.allocPrint(a, ",\"group_by\":{f}", .{std.json.fmt(g, .{})}) else "",
            if (h.filter) |f| try std.fmt.allocPrint(a, ",\"filter\":{f}", .{std.json.fmt(f, .{})}) else "",
        });
        const answered = try handler.handle(std.testing.io, gpa, workers_env, partial, &pool, null);
        defer gpa.free(answered);
        const parsed = try std.json.parseFromSliceLeaky(V, a, answered, .{});
        try std.testing.expectEqualStrings(h.digest, parsed.object.get("plan_digest").?.string);
    }
}

fn plainBody(a: std.mem.Allocator, comptime fmt: []const u8, args: anytype) ![]const u8 {
    return std.fmt.allocPrint(a, fmt, args);
}

/// The whole of the worker's answer to `body` when it refuses it, so a test pins the bytes a coordinator would read.
fn refusalText(a: std.mem.Allocator, pool: *handler.PersistentPool, body: []const u8) ![]const u8 {
    const answer = try handler.handle(std.testing.io, gpa, workers_env, body, pool, null);
    defer gpa.free(answer);
    return a.dupe(u8, answer);
}

const decimals = "ci/fixtures/parquet/decimal_exact.parquet";
const wire_plan_error = "{\"error\":\"bad_json\",\"reason\":\"BadFieldType\",\"field\":\"plan\"}";

test "plan wire: a binary node with the binder's own negation is refused by name in both versions, and unary minus still answers" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: handler.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const v1_open = "{\"join\":null,\"aggregate\":true,\"calls\":[{\"func\":\"sum\",\"arg\":";
    const v1_close = ",\"where\":null,\"alias\":\"_a0\",\"default_name\":null,\"state\":false,\"boolean_only\":false,\"sql_temporals\":false,\"arg2\":null}],\"keys\":null,\"filter\":null,\"select\":null,\"columns\":[],\"hidden\":[],\"row_keys\":[]}";
    // The DECIMAL column is the one that reached `unreachable`; a BIGINT and a DOUBLE answered the negation of the right operand.
    for ([_]struct { input: []const u8, column: []const u8 }{
        .{ .input = decimals, .column = "d9" },
        .{ .input = decimals, .column = "d38" },
        .{ .input = fixture, .column = "n" },
        .{ .input = fixture, .column = "x" },
    }) |t| {
        const left = try plainBody(a, "{{\"column\":\"{s}\"}}", .{t.column});
        const v1 = try plainBody(a, "{{\"inputs\":[\"{s}\"],\"plan_version\":1,\"plan\":{s}{{\"binary\":{{\"op\":\"neg\",\"left\":{s},\"right\":{s}}}}}{s}}}", .{ t.input, v1_open, left, left, v1_close });
        try std.testing.expectEqualStrings("BadOperator", try reason(a, &pool, v1));
        const v2 = try plainBody(a, "{{\"inputs\":[\"{s}\"],\"plan_version\":2,\"plan\":{{\"aggregate\":true,\"nodes\":[[\"col\",\"{s}\"],[\"col\",\"{s}\"],[\"bin\",\"neg\",0,1]],\"calls\":[{{\"func\":\"sum\",\"arg\":2,\"alias\":\"a\"}}]}}}}", .{ t.input, t.column, t.column });
        try std.testing.expectEqualStrings(wire_plan_error, try refusalText(a, &pool, v2));
        // Unary minus, through its own node in each version.
        const unary1 = try plainBody(a, "{{\"inputs\":[\"{s}\"],\"plan_version\":1,\"plan\":{s}{{\"negate\":{s}}}{s}}}", .{ t.input, v1_open, left, v1_close });
        try std.testing.expectEqualStrings("ok", try reason(a, &pool, unary1));
        const unary2 = try plainBody(a, "{{\"inputs\":[\"{s}\"],\"plan_version\":2,\"plan\":{{\"aggregate\":true,\"nodes\":[[\"col\",\"{s}\"],[\"neg\",0]],\"calls\":[{{\"func\":\"sum\",\"arg\":1,\"alias\":\"a\"}}]}}}}", .{ t.input, t.column });
        try std.testing.expectEqualStrings("ok", try reason(a, &pool, unary2));
    }
}

test "plan wire: a node used more than once, or by nothing, is one wire error, and the worker says which field" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: handler.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    // The released contract is a forest: exactly one reference to each node, from an operand or a root, checked before
    // anything binds. Every defect answers `BadFieldType` naming `plan` (`InvalidBoundPlan` inside), the wire's only word
    // for a plan that is wrong in structure: a coordinator cannot tell the kinds apart and does not need to.
    for ([_][]const u8{
        // Used by two operands.
        "{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"],[\"bin\",\"add\",0,0]],\"calls\":[{\"func\":\"sum\",\"arg\":1,\"alias\":\"a\"}]}",
        // An operand and a root.
        "{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"],[\"neg\",0]],\"calls\":[{\"func\":\"sum\",\"arg\":1,\"arg2\":0,\"alias\":\"a\"}]}",
        "{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"],[\"neg\",0]],\"calls\":[{\"func\":\"sum\",\"arg\":1,\"alias\":\"a\"}],\"keys\":[{\"expr\":0}]}",
        "{\"aggregate\":true,\"nodes\":[[\"bool\",\"true\"],[\"not\",0]],\"calls\":[{\"func\":\"count\",\"where\":1,\"alias\":\"a\"}],\"filter\":0}",
        // Two roots.
        "{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"]],\"calls\":[{\"func\":\"sum\",\"arg\":0,\"arg2\":0,\"alias\":\"a\"}]}",
        "{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"]],\"calls\":[{\"func\":\"sum\",\"arg\":0,\"alias\":\"a\"},{\"func\":\"max\",\"arg\":0,\"alias\":\"b\"}]}",
        "{\"aggregate\":true,\"nodes\":[[\"bool\",\"true\"]],\"calls\":[{\"func\":\"count\",\"where\":0,\"alias\":\"a\"}],\"filter\":0}",
        // Used by nothing.
        "{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"],[\"col\",\"b\"]],\"calls\":[{\"func\":\"sum\",\"arg\":0,\"alias\":\"a\"}]}",
        "{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"]],\"calls\":[]}",
    }) |plan| try std.testing.expectEqualStrings(wire_plan_error, try refusalText(a, &pool, try planBody(a, "2", plan)));
    // One reference each answers.
    try std.testing.expectEqualStrings("ok", try reason(a, &pool, try planBody(a, "2", "{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"],[\"neg\",0]],\"calls\":[{\"func\":\"sum\",\"arg\":1,\"alias\":\"a\"}]}")));
}

test "plan wire: an aligned preparation is version 1: version 2 is refused for it before an input is touched" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: handler.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const join = "\"join\":{\"kind\":\"inner\",\"fk\":\"k\",\"build\":{\"path\":\"no-such-build.parquet\",\"key\":\"k\"}},\"workers\":2";
    const open = "{\"operation\":\"prepare_aggregate\",\"inputs\":[\"no-such-dir/none*.parquet\"],\"aggregate\":\"count(*) AS n\",";
    const v2 = try plainBody(a, "{s}\"plan_version\":2,{s}}}", .{ open, join });
    try std.testing.expectEqualStrings("UnsupportedPlanVersion", try reason(a, &pool, v2));
    // Version 1 is the aligned preparation, and reaches its inputs (the glob matches nothing, whatever it then says).
    const v1 = try plainBody(a, "{s}\"plan_version\":1,{s}}}", .{ open, join });
    try std.testing.expect(!std.mem.eql(u8, "UnsupportedPlanVersion", try reason(a, &pool, v1)));
    // Without a join the same operation names an encoding, and version 2 is accepted.
    const plain = try plainBody(a, "{s}\"plan_version\":2}}", .{open});
    try std.testing.expect(!std.mem.eql(u8, "UnsupportedPlanVersion", try reason(a, &pool, plain)));
}

test "plan wire: a plan version 1 cannot carry is refused by the worker before a glob is expanded or an input opened" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: handler.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    var long: std.Io.Writer.Allocating = .init(a);
    try long.writer.writeAll("sum(n");
    for (0..400) |_| try long.writer.writeAll(" + 1");
    try long.writer.writeAll(") AS s");
    const nowhere = "no-such-dir/none*.parquet";
    const body = struct {
        fn make(alloc: std.mem.Allocator, version: u32, input: []const u8, aggregate: []const u8) ![]const u8 {
            return std.fmt.allocPrint(alloc, "{{\"operation\":\"prepare_aggregate\",\"plan_version\":{d},\"inputs\":[\"{s}\"],\"aggregate\":\"{s}\"}}", .{ version, input, aggregate });
        }
    }.make;
    // Version 1: the refusal names the plan, with nothing to read. The glob matches nothing, so an expansion would have said so.
    try std.testing.expectEqualStrings("PlanTooDeep", try reason(a, &pool, try body(a, 1, nowhere, long.written())));
    try std.testing.expectEqualStrings("PlanTooDeep", try reason(a, &pool, try body(a, 1, pattern, long.written())));
    // Version 2 carries it: the worker goes on to its inputs, and the binder's own depth limit refuses it there.
    try std.testing.expect(!std.mem.eql(u8, "PlanTooDeep", try reason(a, &pool, try body(a, 2, nowhere, long.written()))));
    try std.testing.expectEqualStrings("ExpressionTooDeep", try reason(a, &pool, try body(a, 2, pattern, long.written())));
    // A plan version 1 carries goes on to its inputs.
    try std.testing.expect(!std.mem.eql(u8, "PlanTooDeep", try reason(a, &pool, try body(a, 1, nowhere, "sum(n + 1) AS s"))));
}

const Gate = struct {
    acquired: usize = 0,
    released: usize = 0,
    bytes: usize = 0,
    fn acquire(ctx: *anyopaque, bytes: usize, _: ?u64) handler.Admission.Refusal!void {
        const self: *Gate = @ptrCast(@alignCast(ctx));
        self.acquired += 1;
        self.bytes = bytes;
    }
    fn release(ctx: *anyopaque, _: usize) void {
        const self: *Gate = @ptrCast(@alignCast(ctx));
        self.released += 1;
    }
};

test "plan wire: a structured aggregate is admitted like a text one, and what its plan holds comes out of its budget" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var gate: Gate = .{};
    var pool: handler.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    pool.admission = .{ .ctx = &gate, .acquireFn = Gate.acquire, .releaseFn = Gate.release, .ceiling = 1 << 30 };
    const count_plan = "{\"aggregate\":true,\"nodes\":[],\"calls\":[{\"func\":\"count\",\"alias\":\"a\"}]}";
    // A plan-only request carries no text aggregate, which is what admission looked at: it takes the budget the request
    // names, as a text aggregate does, and gives it back.
    try std.testing.expectEqualStrings("ok", try reason(a, &pool, try plainBody(a, "{{\"inputs\":[\"{s}\"],\"plan_version\":2,\"max_memory\":123456789,\"plan\":{s}}}", .{ fixture, count_plan })));
    try std.testing.expectEqual(@as(usize, 1), gate.acquired);
    try std.testing.expectEqual(@as(usize, 1), gate.released);
    try std.testing.expectEqual(@as(usize, 123456789), gate.bytes);
    try std.testing.expectEqualStrings("ok", try reason(a, &pool, "{\"inputs\":[\"" ++ fixture ++ "\"],\"aggregate\":\"count(*) AS n\",\"max_memory\":123456789}"));
    try std.testing.expectEqual(@as(usize, 2), gate.acquired);
    // A capabilities request spends no gate. A plan that is refused as malformed does: it is admitted first, so that what is
    // built to read it is held against the budget, and the reservation is given back with it.
    _ = try reason(a, &pool, "{\"operation\":\"capabilities\"}");
    try std.testing.expectEqual(@as(usize, 2), gate.acquired);
    try std.testing.expectEqualStrings(wire_plan_error, try refusalText(a, &pool, try planBody(a, "2", "{\"aggregate\":true,\"nodes\":[[\"neg\",0]],\"calls\":[]}")));
    try std.testing.expectEqual(@as(usize, 3), gate.acquired);
    try std.testing.expectEqual(@as(usize, 3), gate.released);

    // The plan is drawn from the budget as it is decoded: a plan of 10,001 nodes cannot be held in 100 KB, and is refused
    // by the budget's name before an input is looked at; in a budget that holds it, the binder is what refuses it.
    var chain_plan: std.Io.Writer.Allocating = .init(a);
    try chain_plan.writer.writeAll("{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"]");
    for (0..5000) |k| try chain_plan.writer.print(",[\"num\",\"1\",false],[\"bin\",\"add\",{d},{d}]", .{ if (k == 0) 0 else 2 * k, 1 + 2 * k });
    try chain_plan.writer.print("],\"calls\":[{{\"func\":\"sum\",\"arg\":{d},\"alias\":\"a\"}}]}}", .{2 * 5000});
    const small = try plainBody(a, "{{\"inputs\":[\"no-such-input.parquet\"],\"plan_version\":2,\"max_memory\":100000,\"plan\":{s}}}", .{chain_plan.written()});
    try std.testing.expectEqualStrings("ExceededMemoryBudget", try reason(a, &pool, small));
    const roomy = try plainBody(a, "{{\"inputs\":[\"{s}\"],\"plan_version\":2,\"max_memory\":1073741824,\"plan\":{s}}}", .{ fixture, chain_plan.written() });
    try std.testing.expectEqualStrings("ExpressionTooDeep", try reason(a, &pool, roomy));
    // The same for the fragments a partial parses and digests: held against the budget, refused by its name.
    var long: std.Io.Writer.Allocating = .init(a);
    try long.writer.writeAll("sum(n");
    for (0..400) |_| try long.writer.writeAll(" + 1");
    try long.writer.writeAll(") AS s");
    const partial = struct {
        fn make(alloc: std.mem.Allocator, aggregate: []const u8, max_memory: usize) ![]const u8 {
            return std.fmt.allocPrint(alloc, "{{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"max_memory\":{d},\"partial\":{{\"inputs\":[\"{s}\"],\"row_groups\":[[0,1,1]],\"aggregate\":\"{s}\"}}}}", .{ max_memory, fixture, aggregate });
        }
    }.make;
    try std.testing.expectEqualStrings("ExceededMemoryBudget", try reason(a, &pool, try partial(a, long.written(), 2000)));
    try std.testing.expectEqualStrings("ExpressionTooDeep", try reason(a, &pool, try partial(a, long.written(), 1 << 30)));
    try std.testing.expectEqualStrings("ok", try reason(a, &pool, try partial(a, "sum(n + 1) AS s", 1 << 30)));
}

/// An allocator that counts the blocks of at least `threshold` bytes it hands out and takes back, so a test can see when
/// the one big thing a request builds is made and unmade.
const Probe = struct {
    child: std.mem.Allocator,
    threshold: usize,
    allocs: std.atomic.Value(usize) = .init(0),
    frees: std.atomic.Value(usize) = .init(0),

    fn allocator(self: *Probe) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn crossed(self: *Probe, old: usize, new: usize) void {
        if (old < self.threshold and new >= self.threshold) _ = self.allocs.fetchAdd(1, .monotonic);
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *Probe = @ptrCast(@alignCast(ctx));
        const p = self.child.rawAlloc(len, alignment, ret) orelse return null;
        self.crossed(0, len);
        return p;
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const self: *Probe = @ptrCast(@alignCast(ctx));
        if (!self.child.rawResize(memory, alignment, new_len, ret)) return false;
        self.crossed(memory.len, new_len);
        return true;
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const self: *Probe = @ptrCast(@alignCast(ctx));
        const p = self.child.rawRemap(memory, alignment, new_len, ret) orelse return null;
        self.crossed(memory.len, new_len);
        return p;
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const self: *Probe = @ptrCast(@alignCast(ctx));
        if (memory.len >= self.threshold) _ = self.frees.fetchAdd(1, .monotonic);
        self.child.rawFree(memory, alignment, ret);
    }
};

/// A gate that records what the probe had seen when it admitted a request and when it was given the reservation back, and
/// can refuse.
const ProbeGate = struct {
    probe: *Probe,
    refuse: ?handler.Admission.Refusal = null,
    acquired: usize = 0,
    released: usize = 0,
    allocs_at_acquire: usize = 0,
    frees_at_acquire: usize = 0,
    allocs_at_release: usize = 0,
    frees_at_release: usize = 0,

    fn acquire(ctx: *anyopaque, _: usize, _: ?u64) handler.Admission.Refusal!void {
        const self: *ProbeGate = @ptrCast(@alignCast(ctx));
        self.allocs_at_acquire = self.probe.allocs.load(.monotonic);
        self.frees_at_acquire = self.probe.frees.load(.monotonic);
        if (self.refuse) |err| return err;
        self.acquired += 1;
    }

    fn release(ctx: *anyopaque, _: usize) void {
        const self: *ProbeGate = @ptrCast(@alignCast(ctx));
        self.released += 1;
        self.allocs_at_release = self.probe.allocs.load(.monotonic);
        self.frees_at_release = self.probe.frees.load(.monotonic);
    }
};

/// A version 2 plan of `conjuncts` comparisons under one AND (a big, shallow list: its decode holds 80 bytes a node), counting
/// rows; `tail` is another node after the AND, such as one that is wrong.
fn wideFilterPlan(a: std.mem.Allocator, conjuncts: usize, tail: []const u8) ![]const u8 {
    var out: std.Io.Writer.Allocating = .init(a);
    const w = &out.writer;
    try w.writeAll("{\"aggregate\":true,\"nodes\":[");
    for (0..conjuncts) |_| try w.writeAll("[\"cmp\",\"n\",false,\"Gt\",\"0\"],");
    try w.writeAll("[\"and\",[");
    for (0..conjuncts) |i| try w.print("{s}{d}", .{ if (i == 0) "" else ",", i });
    try w.print("]]{s}],\"calls\":[{{\"func\":\"count\",\"alias\":\"a\"}}],\"filter\":{d}}}", .{ tail, conjuncts });
    return out.toOwnedSlice();
}

test "plan wire: a plan is typed storage of the query: none of it exists before admission and all of it is gone before the admission is given back" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var probe: Probe = .{ .child = gpa, .threshold = 100_000 };
    var gate: ProbeGate = .{ .probe = &probe };
    var pool: handler.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    pool.admission = .{ .ctx = &gate, .acquireFn = ProbeGate.acquire, .releaseFn = ProbeGate.release, .ceiling = 1 << 30 };
    const pa = probe.allocator();
    const request_of = struct {
        fn make(alloc: std.mem.Allocator, plan: []const u8) ![]const u8 {
            return std.fmt.allocPrint(alloc, "{{\"inputs\":[\"{s}\"],\"plan_version\":2,\"max_memory\":1073741824,\"plan\":{s}}}", .{ fixture, plan });
        }
    }.make;
    const good = try request_of(a, try wideFilterPlan(a, 3000, ""));
    // A plan that is wrong only in its last node: the slots for all of it are made before that is found.
    const wrong = try request_of(a, try wideFilterPlan(a, 3000, ",[\"bogus\"]"));

    // Admitted and answered: the plan's block is made after the gate and freed before it is released.
    {
        const answer = try handler.handle(std.testing.io, pa, workers_env, good, &pool, null);
        defer pa.free(answer);
        try std.testing.expect(std.mem.startsWith(u8, answer, "{\"ok\":true"));
        try std.testing.expectEqual(@as(usize, 1), gate.acquired);
        try std.testing.expectEqual(@as(usize, 1), gate.released);
        const built = gate.allocs_at_release - gate.allocs_at_acquire;
        try std.testing.expect(built >= 1);
        try std.testing.expectEqual(built, gate.frees_at_release - gate.frees_at_acquire);
    }
    // Admitted and refused as malformed, by the plan's own wire error: the same, on the error path.
    {
        const answer = try handler.handle(std.testing.io, pa, workers_env, wrong, &pool, null);
        defer pa.free(answer);
        try std.testing.expectEqualStrings(wire_plan_error, answer);
        try std.testing.expectEqual(@as(usize, 2), gate.acquired);
        try std.testing.expectEqual(@as(usize, 2), gate.released);
        const built = gate.allocs_at_release - gate.allocs_at_acquire;
        try std.testing.expect(built >= 1);
        try std.testing.expectEqual(built, gate.frees_at_release - gate.frees_at_acquire);
    }
    // Not admitted: over the ceiling, or waited out. Nothing is built for the plan, and a malformed plan is not looked at,
    // so the answer is the gate's, not the plan's.
    for ([_]handler.Admission.Refusal{ error.OverCeiling, error.WaitTimeout }) |refusal| {
        gate.refuse = refusal;
        for ([_][]const u8{ good, wrong }) |body| {
            const before = probe.allocs.load(.monotonic);
            const answer = try handler.handle(std.testing.io, pa, workers_env, body, &pool, null);
            defer pa.free(answer);
            try std.testing.expect(std.mem.indexOf(u8, answer, "\"error\":\"budget\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, answer, @errorName(refusal)) != null);
            try std.testing.expect(std.mem.indexOf(u8, answer, "BadFieldType") == null);
            // The gate ran after the request's own JSON was parsed, and nothing typed was built after it.
            try std.testing.expectEqual(gate.allocs_at_acquire, probe.allocs.load(.monotonic));
            try std.testing.expect(before <= gate.allocs_at_acquire);
        }
    }
    try std.testing.expectEqual(@as(usize, 2), gate.acquired);
    try std.testing.expectEqual(@as(usize, 2), gate.released);
    // A caller whose handle is going away gets no answer.
    gate.refuse = error.Closed;
    try std.testing.expectError(error.ContextClosed, handler.handle(std.testing.io, pa, workers_env, good, &pool, null));
}

test "plan wire: a join as deep as a request may carry it still has the digest a worker of the integration base answered" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: handler.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    for ([_]usize{ 20, 250, 280, 300 }) |nots| {
        var join: std.Io.Writer.Allocating = .init(a);
        try join.writer.writeAll("{\"kind\":\"inner\",\"fk\":\"b\",\"build\":{\"path\":\"no-such-build.parquet\",\"key\":\"k\",\"filter\":");
        for (0..nots) |_| try join.writer.writeAll("{\"not_\":");
        try join.writer.writeAll("{\"boolean\":\"true\"}");
        for (0..nots) |_| try join.writer.writeAll("}");
        try join.writer.writeAll("}}");
        const body = try plainBody(a, "{{\"operation\":\"partial_join_aggregate\",\"plan_version\":1,\"partial\":{{\"inputs\":[\"{s}\"],\"row_groups\":[[0,1,1]],\"aggregate\":\"count(*) AS n\",\"join\":{s}}}}}", .{ fixture, join.written() });
        // The digest is taken before the join runs, and this one cannot run here (its build is nowhere), so the answer is
        // the join's refusal: what it must not be is a refusal of the plan's depth, which no worker before this one gave.
        const named = try reason(a, &pool, body);
        try std.testing.expect(!std.mem.eql(u8, "PlanTooDeep", named));
        try std.testing.expect(!std.mem.eql(u8, "ok", named));
    }
}

fn writeStringParquet(a: std.mem.Allocator, path: []const u8, values: []const []const u8) !void {
    const BufSink = struct {
        buf: std.ArrayList(u8) = .empty,
        alloc: std.mem.Allocator,
        fn write(ctx: *anyopaque, bytes: []const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.buf.appendSlice(self.alloc, bytes);
        }
        fn sink(self: *@This()) zpq.core.writer.streaming.Sink {
            return .{ .ctx = self, .write_fn = write };
        }
    };
    var bs: BufSink = .{ .alloc = a };
    const cols = [_]zpq.core.expr.agg.OutputCol{.{
        .name = "s",
        .col = .{ .string = .{ .values = values } },
        .parquet_type = .BYTE_ARRAY,
        .nullable = false,
        .logical_type = .{ .STRING = .{} },
    }};
    _ = try zpq.core.consumer.writeAggregateRows(a, bs.sink(), &cols, @intCast(values.len), .UNCOMPRESSED, .{}, .{});
    const fd = try zpq.local_fs.createFile(path);
    defer zpq.local_fs.close(fd);
    try zpq.local_fs.writeAll(fd, bs.buf.items);
}

test "plan wire: --filter text codes (02, 2, true, '02') match locally and through fan-out in v1 and v2" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir_path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    const file_path = try std.fmt.allocPrint(a, "{s}/flag_codes.parquet", .{dir_path});
    const glob_path = try std.fmt.allocPrint(a, "{s}/flag_code*.parquet", .{dir_path});
    try writeStringParquet(a, file_path, &.{ "2", "02", " 2", "2.0", "true", "3" });

    const FlagCase = struct { filter: []const u8, want: i64 };
    const flag_cases = [_]FlagCase{
        .{ .filter = "s = 02", .want = 1 },
        .{ .filter = "s <> 02", .want = 5 },
        .{ .filter = "s = 2", .want = 1 },
        .{ .filter = "s = true", .want = 1 },
        .{ .filter = "s = '02'", .want = 1 },
        .{ .filter = "s IN (02, 2, true)", .want = 3 },
        .{ .filter = "s NOT IN (02, true)", .want = 4 },
        .{ .filter = "s IN ('02', true)", .want = 2 },
    };

    var reference: handler.PersistentPool = .sized(256 << 20);
    defer reference.deinit();
    for (flag_cases) |fc| {
        const c: Case = .{ .aggregate = "count(*) AS c", .filter = fc.filter };
        // Local one-process answer.
        const local_req = try std.json.Stringify.valueAlloc(a, try requestOf(a, c, &.{file_path}), .{});
        const local_ans = try handler.handle(std.testing.io, gpa, workers_env, local_req, &reference, null);
        defer gpa.free(local_ans);
        const local_v = try fanout.parse(a, try a.dupe(u8, local_ans));
        const local_c = try std.fmt.parseInt(i64, local_v.object.get("agg").?.object.get("c").?.number_string, 10);
        try std.testing.expectEqual(fc.want, local_c);

        // Fan-out through both v1 (old worker) and v2 (new worker) structured plans.
        for ([_][]const Kind{ &.{.old}, &.{.new} }) |kinds| {
            var world: World = .{ .kinds = kinds, .pool = .sized(256 << 20) };
            defer world.deinit();
            const out = try fanout.run(
                a,
                std.heap.smp_allocator,
                world.transport(),
                try requestOf(a, c, &.{glob_path}),
                .{ .workers = 2, .concurrency = 1 },
            );
            const got_c = try std.fmt.parseInt(i64, out.object.get("agg").?.object.get("c").?.number_string, 10);
            try std.testing.expectEqual(fc.want, got_c);
        }

        // Direct `partial_aggregate` worker path (`service/handler.zig:1190`).
        const partial = try std.fmt.allocPrint(
            a,
            "{{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{{\"inputs\":[{f}],\"row_groups\":[[0,1,1]],\"aggregate\":\"count(*) AS c\",\"filter\":{f}}}}}",
            .{ std.json.fmt(file_path, .{}), std.json.fmt(fc.filter, .{}) },
        );
        const p_ans = try handler.handle(std.testing.io, gpa, workers_env, partial, &reference, null);
        defer gpa.free(p_ans);
        const p_v = try fanout.parse(a, try a.dupe(u8, p_ans));
        const p_c = try std.fmt.parseInt(i64, p_v.object.get("agg").?.object.get("_a0").?.number_string, 10);
        try std.testing.expectEqual(fc.want, p_c);
    }
}

test "plan wire: SQL VARCHAR-vs-INT64 equality and IN survive v1 and v2 plan round trips on a worker" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir_path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    const file_path = try std.fmt.allocPrint(a, "{s}/sql_codes.parquet", .{dir_path});
    try writeStringParquet(a, file_path, &.{ "1", "2", "02", " 2", "2.0", "3" });

    var pool: handler.PersistentPool = .sized(256 << 20);
    defer pool.deinit();

    const SqlCase = struct { sql: []const u8, want: i64 };
    const sql_cases = [_]SqlCase{
        .{ .sql = "SELECT count(*) AS c FROM 't' WHERE s = 2", .want = 4 },
        .{ .sql = "SELECT count(*) AS c FROM 't' WHERE 2 = s", .want = 4 },
        .{ .sql = "SELECT count(*) AS c FROM 't' WHERE s IN (2, 3)", .want = 5 },
        .{ .sql = "SELECT count(*) AS c FROM 't' WHERE s IN ('02', 3)", .want = 5 },
    };
    for (sql_cases) |sc| {
        const parsed = try zpq.core.expr.sql_parser.parseSqlPlan(a, sc.sql);
        // A worker plan carries no result columns: the coordinator keeps them (`fanout_plan` refuses them in v1).
        var query = parsed.syntax.?.*;
        query.columns = &.{};
        // Round-trip through both plan version 1 and plan version 2 into handler.handle.
        for ([_]u32{ fanout_plan.plan_v1, fanout_plan.plan_v2 }) |ver| {
            const encoded = try fanout_plan.encode(a, &query, ver);
            const plan_json = try std.json.Stringify.valueAlloc(a, encoded, .{});
            const body = try std.fmt.allocPrint(
                a,
                "{{\"inputs\":[{f}],\"plan_version\":{d},\"plan\":{s}}}",
                .{ std.json.fmt(file_path, .{}), ver, plan_json },
            );
            const ans = try handler.handle(std.testing.io, gpa, workers_env, body, &pool, null);
            defer gpa.free(ans);
            const v = try fanout.parse(a, try a.dupe(u8, ans));
            const got_c = try std.fmt.parseInt(i64, v.object.get("agg").?.object.get("c").?.number_string, 10);
            try std.testing.expectEqual(sc.want, got_c);
        }
    }
}

fn writeTypedParquet(a: std.mem.Allocator, path: []const u8) !void {
    const BufSink = struct {
        buf: std.ArrayList(u8) = .empty,
        alloc: std.mem.Allocator,
        fn write(ctx: *anyopaque, bytes: []const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.buf.appendSlice(self.alloc, bytes);
        }
        fn sink(self: *@This()) zpq.core.writer.streaming.Sink {
            return .{ .ctx = self, .write_fn = write };
        }
    };
    var bs: BufSink = .{ .alloc = a };
    const strs = [_][]const u8{ "1", "2", "02", " 2", "2.0", "Alpha" };
    const num_strs = [_][]const u8{ "1", "2", "02", "002", "10", "3" };
    const floats = [_]f32{ 0.1, 0.25, 0.5, 1.0, 2.0, 3.0 };
    const dates = [_]i32{ 19723, 19724, 19725, 19726, 19727, 19728 };
    const ns = [_]i64{ 1, 2, 3, 4, 5, 6 };
    const vs = [_]i64{ 1, 9, 3, 9, 5, 9 };
    const cols = [_]zpq.core.expr.agg.OutputCol{
        .{
            .name = "s",
            .col = .{ .string = .{ .values = &strs } },
            .parquet_type = .BYTE_ARRAY,
            .nullable = false,
            .logical_type = .{ .STRING = .{} },
        },
        .{
            .name = "sn",
            .col = .{ .string = .{ .values = &num_strs } },
            .parquet_type = .BYTE_ARRAY,
            .nullable = false,
            .logical_type = .{ .STRING = .{} },
        },
        .{
            .name = "f",
            .col = .{ .f32 = .{ .values = &floats } },
            .parquet_type = .FLOAT,
            .nullable = false,
        },
        .{
            .name = "d",
            .col = .{ .i32 = .{ .values = &dates } },
            .parquet_type = .INT32,
            .nullable = false,
            .converted_type = .DATE,
            .logical_type = .{ .DATE = .{} },
        },
        .{
            .name = "n",
            .col = .{ .i64 = .{ .values = &ns } },
            .parquet_type = .INT64,
            .nullable = false,
        },
        .{
            .name = "v",
            .col = .{ .i64 = .{ .values = &vs } },
            .parquet_type = .INT64,
            .nullable = false,
        },
    };
    _ = try zpq.core.consumer.writeAggregateRows(a, bs.sink(), &cols, strs.len, .UNCOMPRESSED, .{}, .{});
    const fd = try zpq.local_fs.createFile(path);
    defer zpq.local_fs.close(fd);
    try zpq.local_fs.writeAll(fd, bs.buf.items);
}

fn directSqlAggJson(a: std.mem.Allocator, file_path: []const u8, sql: []const u8) ![]const u8 {
    const parsed = try zpq.core.expr.sql_parser.parseSqlPlan(a, sql);
    const ctx: engine.Context = .{ .gpa = gpa, .io = std.testing.io, .env = .empty };
    const src = try engine.meaning_plan.sqlSource(a, parsed.syntax.?, parsed.result_order);
    var res = engine.aggregate.runQuery(ctx, .{
        .inputs = &.{file_path},
        .plan_source = src,
        .parallelism = 1,
    }) catch |err| return @errorName(err);
    defer res.deinit(gpa);
    var out: std.Io.Writer.Allocating = .init(a);
    try engine.writeAggregateJsonValue(&out.writer, res.aggregate.output, res.aggregate.text_kinds, res.aggregate.output.rowCount());
    return out.toOwnedSlice();
}

test "plan wire: zero-call SQL GROUP BY and DISTINCT keep SQL dialect across v1 and v2 worker round trips" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir_path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    const file_path = try std.fmt.allocPrint(a, "{s}/typed_sql.parquet", .{dir_path});
    try writeTypedParquet(a, file_path);

    var pool: handler.PersistentPool = .sized(256 << 20);
    defer pool.deinit();

    const ZeroCallCase = struct { sql: []const u8, want_groups: ?usize = null, want_err: ?[]const u8 = null };
    const zero_call_cases = [_]ZeroCallCase{
        .{ .sql = "SELECT sn FROM 't' WHERE sn = 2 GROUP BY sn", .want_groups = 3 },
        .{ .sql = "SELECT DISTINCT sn FROM 't' WHERE sn = 2", .want_groups = 3 },
        .{ .sql = "SELECT s FROM 't' WHERE s = 2 GROUP BY s", .want_err = "ConversionInvalid" },
        .{ .sql = "SELECT DISTINCT s FROM 't' WHERE s = 2", .want_err = "ConversionInvalid" },
        .{ .sql = "SELECT s FROM 't' WHERE f = 0.1 GROUP BY s", .want_groups = 1 },
        .{ .sql = "SELECT DISTINCT s FROM 't' WHERE f = 0.1", .want_groups = 1 },
        .{ .sql = "SELECT s FROM 't' WHERE f = 0.1e0 GROUP BY s", .want_groups = 0 },
        .{ .sql = "SELECT DISTINCT s FROM 't' WHERE f = 0.1e0", .want_groups = 0 },
        .{ .sql = "SELECT s FROM 't' WHERE f BETWEEN 0e0 AND 0.1 GROUP BY s", .want_groups = 0 },
        .{ .sql = "SELECT s FROM 't' WHERE f IN (0.1, 0.2) GROUP BY s", .want_groups = 1 },
        .{ .sql = "SELECT s FROM 't' WHERE f IN (0.1e0, 0.2e0) GROUP BY s", .want_groups = 0 },
        .{ .sql = "SELECT s FROM 't' WHERE s ILIKE 'alpha' GROUP BY s", .want_groups = 1 },
        .{ .sql = "SELECT DISTINCT s FROM 't' WHERE s ILIKE 'alpha'", .want_groups = 1 },
        .{ .sql = "SELECT s FROM 't' WHERE d > 19724 GROUP BY s", .want_err = "TypeMismatch" },
        .{ .sql = "SELECT DISTINCT s FROM 't' WHERE d > 19724", .want_err = "TypeMismatch" },
        .{ .sql = "SELECT s FROM 't' WHERE d = '19724' GROUP BY s", .want_err = "BadValue" },
        .{ .sql = "SELECT DISTINCT s FROM 't' WHERE d = '19724'", .want_err = "BadValue" },
    };

    for (zero_call_cases) |sc| {
        const parsed = try zpq.core.expr.sql_parser.parseSqlPlan(a, sc.sql);
        var query = parsed.syntax.?.*;
        try std.testing.expectEqual(@as(usize, 0), query.calls.len);
        query.columns = &.{};

        const direct = try directSqlAggJson(a, file_path, sc.sql);
        if (sc.want_err) |we| {
            try std.testing.expectEqualStrings(we, direct);
        } else {
            try std.testing.expect(direct.len > 0 and direct[0] == '[');
        }

        for ([_]u32{ fanout_plan.plan_v1, fanout_plan.plan_v2 }) |ver| {
            const encoded = try fanout_plan.encode(a, &query, ver);
            const plan_json = try std.json.Stringify.valueAlloc(a, encoded, .{});
            const body = try std.fmt.allocPrint(
                a,
                "{{\"inputs\":[{f}],\"plan_version\":{d},\"plan\":{s}}}",
                .{ std.json.fmt(file_path, .{}), ver, plan_json },
            );
            if (sc.want_err) |we| {
                try std.testing.expectEqualStrings(we, try reason(a, &pool, body));
            } else {
                const ans = try handler.handle(std.testing.io, gpa, workers_env, body, &pool, null);
                defer gpa.free(ans);
                const got_v = try fanout.parse(a, try a.dupe(u8, ans));
                const got_agg = got_v.object.get("agg") orelse {
                    std.debug.print("refused {s} (v{d}): {s}\n", .{ sc.sql, ver, ans });
                    return error.NoAnswer;
                };
                const want_v = try fanout.parse(a, try a.dupe(u8, direct));
                try std.testing.expectEqual(sc.want_groups.?, got_agg.array.items.len);
                try std.testing.expect(same(got_agg, want_v));
            }
        }
    }
}

test "plan wire: decoded plans take filter meaning from literal kind and temporal check from each call" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, no_environment);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir_path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    const file_path = try std.fmt.allocPrint(a, "{s}/wire_mixed.parquet", .{dir_path});
    try writeTypedParquet(a, file_path);

    var pool: handler.PersistentPool = .sized(256 << 20);
    defer pool.deinit();

    const JsonCase = struct {
        ver: u32,
        plan: []const u8,
        field: ?[]const u8 = null,
        want: ?i64 = null,
        want_err: ?[]const u8 = null,
    };
    const json_cases = [_]JsonCase{
        // 1. Literal-kind VARCHAR comparison (`sql_int` casts; `flag` compares as text) regardless of `sql_temporals`.
        .{ .ver = 1, .plan = "{\"aggregate\":true,\"filter\":{\"comparison\":{\"operand\":{\"column\":\"sn\"},\"op\":\"Eq\",\"value\":{\"sql_int\":\"2\"}}},\"calls\":[{\"func\":\"count\",\"arg\":null,\"where\":null,\"alias\":\"n\",\"default_name\":null}]}", .field = "n", .want = 3 },
        .{ .ver = 2, .plan = "{\"aggregate\":true,\"nodes\":[[\"cmp\",\"sn\",false,\"Eq\",{\"sql_int\":\"2\"}]],\"filter\":0,\"calls\":[{\"func\":\"count\",\"alias\":\"n\"}]}", .field = "n", .want = 3 },
        .{ .ver = 2, .plan = "{\"aggregate\":true,\"nodes\":[[\"cmp\",\"sn\",false,\"Eq\",{\"sql_int\":\"2\"}]],\"filter\":0,\"calls\":[{\"func\":\"count\",\"alias\":\"n\",\"sql_temporals\":true}]}", .field = "n", .want = 3 },
        .{ .ver = 1, .plan = "{\"aggregate\":true,\"filter\":{\"comparison\":{\"operand\":{\"column\":\"s\"},\"op\":\"Eq\",\"value\":{\"sql_int\":\"2\"}}},\"calls\":[{\"func\":\"count\",\"arg\":null,\"where\":null,\"alias\":\"n\",\"default_name\":null}]}", .want_err = "ConversionInvalid" },
        .{ .ver = 1, .plan = "{\"aggregate\":true,\"filter\":{\"comparison\":{\"operand\":{\"column\":\"sn\"},\"op\":\"Eq\",\"value\":\"2\"}},\"calls\":[{\"func\":\"count\",\"arg\":null,\"where\":null,\"alias\":\"n\",\"default_name\":null,\"sql_temporals\":true}]}", .field = "n", .want = 1 },
        .{ .ver = 2, .plan = "{\"aggregate\":true,\"nodes\":[[\"cmp\",\"sn\",false,\"Eq\",\"2\"]],\"filter\":0,\"calls\":[{\"func\":\"count\",\"alias\":\"n\",\"sql_temporals\":true}]}", .field = "n", .want = 1 },
        // 2. Column-vs-column comparison (`expr_compare` / `xcmp`) works even when no call sets `sql_temporals`.
        .{ .ver = 1, .plan = "{\"aggregate\":true,\"filter\":{\"expr_compare\":{\"left\":{\"column\":\"n\"},\"op\":\"Eq\",\"right\":{\"column\":\"v\"}}},\"calls\":[{\"func\":\"count\",\"arg\":null,\"where\":null,\"alias\":\"n\",\"default_name\":null}]}", .field = "n", .want = 3 },
        .{ .ver = 2, .plan = "{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"],[\"col\",\"v\"],[\"xcmp\",0,\"Eq\",1]],\"filter\":2,\"calls\":[{\"func\":\"count\",\"alias\":\"n\"}]}", .field = "n", .want = 3 },
        // 3. `sql_temporals` applies only to the call that carries it, never leaking to unrelated `sum(DATE)` calls.
        .{ .ver = 1, .plan = "{\"aggregate\":true,\"calls\":[{\"func\":\"sum\",\"arg\":{\"column\":\"d\"},\"where\":null,\"alias\":\"t\",\"default_name\":null},{\"func\":\"count\",\"arg\":null,\"where\":null,\"alias\":\"n\",\"default_name\":null,\"sql_temporals\":true}]}", .field = "t", .want = 118353 },
        .{ .ver = 2, .plan = "{\"aggregate\":true,\"nodes\":[[\"col\",\"d\"]],\"calls\":[{\"func\":\"sum\",\"alias\":\"t\",\"arg\":0},{\"func\":\"count\",\"alias\":\"n\",\"sql_temporals\":true}]}", .field = "t", .want = 118353 },
        .{ .ver = 1, .plan = "{\"aggregate\":true,\"calls\":[{\"func\":\"sum\",\"arg\":{\"column\":\"d\"},\"where\":null,\"alias\":\"t\",\"default_name\":null,\"sql_temporals\":true},{\"func\":\"count\",\"arg\":null,\"where\":null,\"alias\":\"n\",\"default_name\":null}]}", .want_err = "TypeMismatch" },
        .{ .ver = 2, .plan = "{\"aggregate\":true,\"nodes\":[[\"col\",\"d\"]],\"calls\":[{\"func\":\"sum\",\"alias\":\"t\",\"arg\":0,\"sql_temporals\":true},{\"func\":\"count\",\"alias\":\"n\"}]}", .want_err = "TypeMismatch" },
    };

    for (json_cases) |jc| {
        const body = try std.fmt.allocPrint(
            a,
            "{{\"inputs\":[{f}],\"plan_version\":{d},\"plan\":{s}}}",
            .{ std.json.fmt(file_path, .{}), jc.ver, jc.plan },
        );
        if (jc.want_err) |we| {
            try std.testing.expectEqualStrings(we, try reason(a, &pool, body));
        } else {
            const ans = try handler.handle(std.testing.io, gpa, workers_env, body, &pool, null);
            defer gpa.free(ans);
            const got_v = try fanout.parse(a, try a.dupe(u8, ans));
            const agg = got_v.object.get("agg") orelse {
                std.debug.print("unexpected refusal (v{d}): {s}\n", .{ jc.ver, ans });
                return error.NoAnswer;
            };
            const got_n = try std.fmt.parseInt(i64, agg.object.get(jc.field.?).?.number_string, 10);
            try std.testing.expectEqual(jc.want.?, got_n);
        }
    }

    // Legacy flags plans (`fanout_plan.mergeable`) keep raw ticks and text/f32 semantics in v1 and v2.
    const LegacyFlag = struct { aggregate: []const u8, filter: ?[]const u8 = null, want: i64 };
    const legacy_flags = [_]LegacyFlag{
        .{ .aggregate = "sum(d) AS sd", .want = 118353 },
        .{ .aggregate = "count(*) AS c", .filter = "s = 2", .want = 1 },
        .{ .aggregate = "count(*) AS c", .filter = "f = 0.1", .want = 1 },
        .{ .aggregate = "count(*) AS c", .filter = "d > 19724", .want = 4 },
    };
    for (legacy_flags) |lf| {
        const m = try fanout_plan.mergeable(a, lf.aggregate, null, lf.filter);
        for ([_]u32{ fanout_plan.plan_v1, fanout_plan.plan_v2 }) |ver| {
            const encoded = try fanout_plan.encode(a, &m.query, ver);
            const plan_json = try std.json.Stringify.valueAlloc(a, encoded, .{});
            const body = try std.fmt.allocPrint(
                a,
                "{{\"inputs\":[{f}],\"plan_version\":{d},\"plan\":{s}}}",
                .{ std.json.fmt(file_path, .{}), ver, plan_json },
            );
            const ans = try handler.handle(std.testing.io, gpa, workers_env, body, &pool, null);
            defer gpa.free(ans);
            const got_v = try fanout.parse(a, try a.dupe(u8, ans));
            const got_n = try std.fmt.parseInt(i64, got_v.object.get("agg").?.object.get("_a0").?.number_string, 10);
            try std.testing.expectEqual(lf.want, got_n);
        }
    }
}
