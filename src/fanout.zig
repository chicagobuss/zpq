//! Shared CLI/Lambda coordinator entry point. Only the Invoke adapter knows Lambda transport.
const std = @import("std");
const route = @import("frontend/route.zig");
const joined = @import("engine/fanout.zig");
pub const coordinator = @import("coordinator.zig");
const invoke = @import("io/invoke.zig");
const memory = @import("core/memory.zig");
const clock = @import("clock.zig");
const envValue = @import("core/system.zig").winEnvValue;

pub const Event = struct {
    operation: []const u8 = "fanout",
    function: []const u8 = "zpq-worker",
    endpoints: []const []const u8 = &.{},
    region: ?[]const u8 = null,
    sign_endpoints: bool = false,
    workers: ?usize = null,
    concurrency: usize = 128,
    request: std.json.Value,
    counts: ?[]const u64 = null,
    row_group_counts: ?[]const u64 = null,
    order_by: ?[]const u8 = null,
    limit: ?usize = null,
};

pub fn isCoordinator(a: std.mem.Allocator, body: []const u8) bool {
    const parsed = std.json.parseFromSlice(struct { operation: ?[]const u8 = null }, a, body, .{ .ignore_unknown_fields = true }) catch return false;
    defer parsed.deinit();
    return if (parsed.value.operation) |op| std.mem.eql(u8, op, "fanout") else false;
}

pub fn handle(io: std.Io, gpa: std.mem.Allocator, env: std.process.Environ, pool: *invoke.Pool, body: []const u8) ![]u8 {
    return handleLimited(io, gpa, env, pool, body, null);
}

/// Use the Lambda allowance from discoverAvailableMemory. The coordinator opens no files and needs no footer cache.
/// Whether this is a join whose workers may each take a range of its keys. That is so unless the request says that every
/// worker reads the other tables whole.
fn byKeyRanges(request: std.json.Value) bool {
    const join = request.object.get("join") orelse return false;
    if (join == .null) return false;
    const strategy = request.object.get("join_strategy") orelse return true;
    return strategy != .string or !std.mem.eql(u8, strategy.string, "replicated");
}

fn coordinatorLimit(env: std.process.Environ, maximum: ?usize) usize {
    if (@import("core/system.zig").getLambdaMemory(env)) |bytes| return @min(bytes, maximum orelse bytes);
    return maximum orelse 384 << 20;
}

/// Lambda reserves a quarter of its tier for the process. The CLI defaults to the same allowance as a 512 MiB tier.
pub fn handleLimited(
    io: std.Io,
    gpa: std.mem.Allocator,
    env: std.process.Environ,
    pool: *invoke.Pool,
    body: []const u8,
    max_memory: ?usize,
) ![]u8 {
    const limit = coordinatorLimit(env, max_memory);
    var budget: memory.SharedBudget = .{ .limit = limit };
    var charged: memory.Charged = .{ .child = gpa, .budget = &budget, .maps_large = true };
    return handleOver(io, gpa, env, pool, body, &charged) catch |err| return charged.refusal(err);
}
fn handleOver(
    io: std.Io,
    gpa: std.mem.Allocator,
    env: std.process.Environ,
    pool: *invoke.Pool,
    body: []const u8,
    charged: *memory.Charged,
) ![]u8 {
    const backing = charged.allocator();
    pool.beginRequest(io);
    var fixed_limit = false;
    errdefer {
        if (!fixed_limit and pool.worker_reason.len == 0)
            pool.coordinator_limit = charged.budget.limit;
    }
    const started = clock.monoNs();
    var arena = std.heap.ArenaAllocator.init(backing);
    defer arena.deinit();
    const a = arena.allocator();
    const event = try std.json.parseFromSliceLeaky(Event, a, body, .{ .parse_numbers = false });
    if (event.request != .object) return error.UnsupportedFanoutQuery;
    const engine = try route.fanout(a, env, byKeyRanges(event.request));
    if (engine == .today) {
        // Keep the original coordinator's fixed allowance and diagnostics.
        fixed_limit = true;
        charged.budget.limit = 512 << 20;
    }
    const region = event.region orelse envValue(env, "AWS_REGION") orelse envValue(env, "AWS_DEFAULT_REGION");
    // Local endpoints need no region; function path construction still has one uniform contract.
    if (event.counts != null and event.row_group_counts != null) return error.ConflictingCounts;
    const target = try invoke.Target.init(a, event.function, region orelse if (event.endpoints.len > 0) "local" else null);
    const urls = if (event.endpoints.len > 0) event.endpoints else &.{
        try std.fmt.allocPrint(a, "https://lambda.{s}.amazonaws.com", .{target.region}),
    };
    const endpoints = try a.alloc(invoke.Endpoint, urls.len);
    for (urls, endpoints) |url, *endpoint| endpoint.* = try invoke.Endpoint.init(a, url, target.path);
    var client: invoke.Client = .{ .io = io, .env = env, .pool = pool, .endpoints = endpoints, .region = if (event.endpoints.len == 0 or event.sign_endpoints) target.region else null };
    const ready_ns = clock.monoNs();
    const before = pool.connections.snapshotStats();
    const retries_before = pool.snapshotRetries();
    var rows: []const u8 = undefined;
    var out = if (engine == .today) try joined.run(a, backing, client.transport(), event.request, .{
        .workers = event.workers,
        .concurrency = event.concurrency,
        .counts = event.counts orelse event.row_group_counts,
        .order_by = event.order_by,
        .limit = event.limit,
        .changed_input = &pool.changed_input,
    }) else blk: {
        const report = try coordinator.run(a, charged, &client, event.request, .{
            .workers = event.workers,
            .concurrency = event.concurrency,
            .counts = event.counts orelse event.row_group_counts,
            .order_by = event.order_by,
            .limit = event.limit,
        });
        rows = report.rows;
        break :blk report.stats;
    };
    const after = pool.connections.snapshotStats();
    var transport: std.json.Value = .{ .object = .{} };
    const retries_after = pool.snapshotRetries();
    var retries: u64 = 0;
    inline for (invoke.retry_names, 0..) |key, i| {
        const n = retries_after[i] -| retries_before[i];
        retries += n;
        try transport.object.put(a, key, .{ .integer = @intCast(n) });
    }
    try transport.object.put(a, "retries", .{ .integer = @intCast(retries) });
    inline for (.{ "acquires", "opens", "reuses", "stale_retries", "idle_evictions" }) |key| {
        try transport.object.put(a, key, .{ .number_string = try std.fmt.allocPrint(a, "{d}", .{@field(after, key) -| @field(before, key)}) });
    }
    try transport.object.put(a, "acquire_wait_ms", .{ .float = @as(f64, @floatFromInt(after.acquire_wait_ns -| before.acquire_wait_ns)) / 1e6 });
    try transport.object.put(a, "acquire_lock_ms", .{ .float = @as(f64, @floatFromInt(after.acquire_lock_ns -| before.acquire_lock_ns)) / 1e6 });
    try out.object.put(a, "transport", transport);
    try out.object.put(a, "coordinator_setup_ms", .{ .float = @as(f64, @floatFromInt(ready_ns - started)) / 1e6 });
    try out.object.put(a, "e2e_ms", .{ .float = @as(f64, @floatFromInt(clock.monoNs() - started)) / 1e6 });
    if (engine == .today) return std.json.Stringify.valueAlloc(gpa, out, .{});
    const wire = try std.json.Stringify.valueAlloc(backing, coordinator.Report{ .stats = out, .rows = rows }, .{});
    defer backing.free(wire);
    // The caller owns the final copy. Charge it until ownership passes out of this request.
    const held = charged.budget.drawExact(wire.len) orelse return error.ExceededMemoryBudget;
    defer charged.budget.release(held);
    return gpa.dupe(u8, wire);
}

test "fanout event: legacy count hints decode and conflicting aliases refuse before endpoint I/O" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const event = try std.json.parseFromSliceLeaky(Event, arena.allocator(), "{\"request\":{},\"row_group_counts\":[8]}", .{});
    try std.testing.expectEqual(@as(u64, 8), event.row_group_counts.?[0]);
    var pool: invoke.Pool = undefined;
    try pool.init(std.testing.allocator);
    defer pool.deinit();
    try std.testing.expectError(error.ConflictingCounts, handle(std.testing.io, std.testing.allocator, .empty, &pool, "{\"endpoints\":[\"invalid\"],\"request\":{},\"counts\":[8],\"row_group_counts\":[8]}"));
}

test "fanout handler refuses unknown and impossible engine requests before connecting" {
    if (route.nameForTests(.spine) == null or @import("builtin").os.tag == .windows) return error.SkipZigTest;
    const t = std.testing;
    var pool: invoke.Pool = undefined;
    try pool.init(t.allocator);
    defer pool.deinit();
    for ([_]struct { [*:0]const u8, []const u8, anyerror }{
        .{ "ZPQ_ENGINE=other", "{}", error.UnknownEngine },
        .{ "ZPQ_ENGINE=spine", "{\"join\":{}}", error.UnsupportedQuery },
        .{ "ZPQ_ENGINE=today", "{\"sql\":\"SELECT 1\"}", error.UnsupportedFanoutQuery },
    }) |case| {
        const lines = [_:null]?[*:0]const u8{case[0]};
        const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
        const body = try std.fmt.allocPrint(t.allocator, "{{\"endpoints\":[\"http://127.0.0.1:1\"],\"request\":{s}}}", .{case[1]});
        defer t.allocator.free(body);
        try t.expectError(case[2], handle(t.io, t.allocator, env, &pool, body));
    }
}

test "fanout reports the coordinator allowance only when its own budget runs out" {
    var pool: invoke.Pool = undefined;
    try pool.init(std.testing.allocator);
    defer pool.deinit();
    const result = handleLimited(std.testing.io, std.testing.allocator, .empty, &pool, "{\"request\":{}}", 1);
    try std.testing.expectError(error.ExceededMemoryBudget, result);
    var buf: [256]u8 = undefined;
    const said = pool.errorMessage(std.testing.io, error.ExceededMemoryBudget, &buf);
    try std.testing.expect(std.mem.indexOf(u8, said, "1 byte") != null);
    try std.testing.expect(std.mem.indexOf(u8, said, "coordinator") != null);
    pool.beginRequest(std.testing.io);
    try std.testing.expect(pool.coordinator_limit == null);
}

test "fanout coordinator uses the Lambda allowance or the CLI memory limit" {
    const t = std.testing;
    try t.expectEqual(384 << 20, coordinatorLimit(.empty, null));
    try t.expectEqual(1024 << 20, coordinatorLimit(.empty, 1024 << 20));
    if (@import("builtin").os.tag == .windows) return;
    for ([_]struct { [*:0]const u8, usize }{
        .{ "AWS_LAMBDA_FUNCTION_MEMORY_SIZE=512", 384 << 20 },
        .{ "AWS_LAMBDA_FUNCTION_MEMORY_SIZE=1024", 768 << 20 },
        .{ "AWS_LAMBDA_FUNCTION_MEMORY_SIZE=2048", 1536 << 20 },
    }) |case| {
        const lines = [_:null]?[*:0]const u8{case[0]};
        const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
        try t.expectEqual(case[1], coordinatorLimit(env, null));
        try t.expectEqual(@import("core/system.zig").discoverAvailableMemory(env), coordinatorLimit(env, null));
        try t.expectEqual(128 << 20, coordinatorLimit(env, 128 << 20));
        try t.expectEqual(case[1], coordinatorLimit(env, 2048 << 20));
    }
}
