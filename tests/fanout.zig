//! Native coordinator parity: real worker processes, Runtime API, Invoke HTTP, whole query and DuckDB.
const std = @import("std");
const zpq = @import("zpq");
const fake = @import("lambda_integration.zig");
const opts = @import("integration_opts");
const V = std.json.Value;
const a = std.heap.smp_allocator;
const full = "ci/fixtures/parquet/full_match.parquet";
const grouped = "ci/fixtures/parquet/group_order.parquet";
const io = std.testing.io;

const Worker = struct {
    runtime: fake.FakeServer,
    endpoint: fake.FakeServer,
    child: std.process.Child,
    thread: ?std.Thread = null,
    failure: ?anyerror = null,
    fn startWithEnv(self: *Worker, override: []const [2][]const u8) !void {
        self.runtime = try fake.FakeServer.start();
        errdefer self.runtime.deinit();
        self.endpoint = try fake.FakeServer.start();
        errdefer self.endpoint.deinit();
        const address = try std.fmt.allocPrint(a, "127.0.0.1:{d}", .{self.runtime.port});
        defer a.free(address);
        var extra: std.ArrayList([2][]const u8) = .empty;
        defer extra.deinit(a);
        for ([_][]const u8{ "S3_ENDPOINT_URL", "S3_ACCESS_KEY_ID", "S3_SECRET_ACCESS_KEY", "S3_REGION" }) |name| {
            if (std.testing.environ.getPosix(name)) |value| try extra.append(a, .{ name, value });
        }
        try extra.appendSlice(a, override);
        self.child = try fake.spawnLambdaWithEnv(a, address, extra.items);
        errdefer fake.killChild(&self.child);
        self.thread = try std.Thread.spawn(.{}, serve, .{self});
    }
    fn serve(self: *Worker) void {
        self.loop() catch |err| {
            self.failure = err;
        };
    }
    fn loop(self: *Worker) !void {
        while (true) {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const scratch = arena.allocator();
            var req = self.endpoint.acceptRequest(scratch) catch return;
            const response = try fake.invoke(&self.runtime, scratch, req.body);
            try req.replyAndClose(scratch, 200, "Content-Type: application/json\r\n", response);
        }
    }
    fn stop(self: *Worker) void {
        self.endpoint.stop();
        fake.killChild(&self.child);
        self.runtime.stop();
        if (self.thread) |t| t.join();
        self.endpoint.deinit();
        self.runtime.deinit();
    }
};
const Fixture = struct {
    workers: [4]Worker = undefined,
    pool: zpq.io.invoke.Pool = undefined,
    endpoints: [4]zpq.io.invoke.Endpoint = undefined,
    arena: std.heap.ArenaAllocator,
    started: usize = 0,
    fn start(self: *Fixture) !void {
        return self.startWithEnv(&.{});
    }
    fn startWithEnv(self: *Fixture, override: []const [2][]const u8) !void {
        self.* = .{ .arena = .init(a) };
        errdefer self.stopWorkers();
        for (&self.workers, &self.endpoints) |*worker, *endpoint| {
            worker.* = .{ .runtime = undefined, .endpoint = undefined, .child = undefined };
            try worker.startWithEnv(override);
            self.started += 1;
            const url = try std.fmt.allocPrint(self.arena.allocator(), "http://127.0.0.1:{d}", .{worker.endpoint.port});
            endpoint.* = try zpq.io.invoke.Endpoint.init(self.arena.allocator(), url, "/2015-03-31/functions/worker/invocations");
        }
        try self.pool.init(a);
    }
    /// Workers that read objects from `store` with fake credentials.
    fn startS3(self: *Fixture, scratch: std.mem.Allocator, store: *const fake.FakeS3) !void {
        return self.startWithEnv(&.{
            .{ "S3_ENDPOINT_URL", try std.fmt.allocPrint(scratch, "http://127.0.0.1:{d}", .{store.port}) },
            .{ "S3_ACCESS_KEY_ID", "fake" },
            .{ "S3_SECRET_ACCESS_KEY", "fake" },
            .{ "S3_REGION", "us-east-1" },
            .{ "ZPQ_S3_PRECONNECT", "0" },
        });
    }
    fn stopWorkers(self: *Fixture) void {
        for (self.workers[0..self.started]) |*w| w.stop();
        self.arena.deinit();
    }
    fn stop(self: *Fixture) void {
        self.pool.deinit();
        self.stopWorkers();
    }
    fn client(self: *Fixture) zpq.io.invoke.Client {
        return .{ .io = io, .env = .empty, .pool = &self.pool, .endpoints = &self.endpoints };
    }
};
fn get(v: V, key: []const u8) !V {
    if (v != .object) return error.ExpectedObject;
    return v.object.get(key) orelse error.MissingMember;
}
fn same(l: V, r: V) bool {
    if (l == .null or r == .null) return l == .null and r == .null;
    if (l == .number_string or l == .float or l == .integer) {
        const x = numeric(l) catch return false;
        const y = numeric(r) catch return false;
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
fn numeric(v: V) !f64 {
    return switch (v) {
        .number_string => try std.fmt.parseFloat(f64, v.number_string),
        .string => try std.fmt.parseFloat(f64, v.string),
        .float => v.float,
        .integer => @floatFromInt(v.integer),
        else => error.ExpectedNumber,
    };
}
const Case = struct { inputs: []const []const u8, aggregate: []const u8, group_by: ?[]const u8 = null, filter: ?[]const u8 = null };
const all = "count(*) AS c, count(n) AS cn, sum(n) AS sn, min(n) AS mn, max(n) AS xn, avg(n) AS an, min(s) AS ms, max(s) AS xs, sum(x) AS sx, avg(x) AS ax, sum(u) AS su";
const cases = [_]Case{
    .{ .inputs = &.{full}, .aggregate = all },
    .{ .inputs = &.{full}, .aggregate = all, .filter = "ts < 300" },
    .{ .inputs = &.{full}, .aggregate = all, .filter = "b < 0" },
    .{ .inputs = &.{ full, full }, .aggregate = all, .filter = "n > 100" },
    .{ .inputs = &.{full}, .aggregate = "count(*) AS c, count(n) AS cn, sum(n) AS sn, min(n) AS mn, max(n) AS xn, avg(n) AS an, avg(x) AS ax", .group_by = "b" },
    .{ .inputs = &.{full}, .aggregate = "count(*) AS c, sum(n) AS sn, avg(n) AS an, min(s) AS ms", .group_by = "b AS bucket", .filter = "ts < 300" },
    .{ .inputs = &.{grouped}, .aggregate = "count(*) AS c, sum(i) AS si, min(x) AS mx, max(i) AS xi, avg(x) AS ax", .group_by = "k" },
    .{ .inputs = &.{ grouped, grouped }, .aggregate = "count(*) AS c, sum(x) AS sx, avg(i) AS ai", .group_by = "k AS key", .filter = "i > 5000" },
};
/// DuckDB's `-json` stdout for `script`, run single-threaded under a 1GB cap; any failure is `OracleFailed`.
fn duckdb(scratch: std.mem.Allocator, script: []const u8) ![]const u8 {
    const full_script = try std.mem.concat(scratch, u8, &.{ "SET memory_limit='1GB'; SET threads=1; ", script });
    const result = try std.process.run(scratch, io, .{ .argv = &.{ opts.duckdb, "-no-init", "-json", "-c", full_script } });
    if (result.term != .exited or result.term.exited != 0) {
        std.debug.print("duckdb: {s}\n", .{result.stderr});
        return error.OracleFailed;
    }
    return result.stdout;
}
fn request(scratch: std.mem.Allocator, c: Case) !V {
    return zpq.engine.fanout.parse(scratch, try std.json.Stringify.valueAlloc(scratch, c, .{ .emit_null_optional_fields = false }));
}
/// An ordinary request runs all the files on one process, on the same engine as the parts.
fn alone(scratch: std.mem.Allocator, t: zpq.engine.fanout.Transport, req: V) !V {
    return zpq.engine.fanout.parse(scratch, try t.invoke(t.ctx, scratch, 0, try std.json.Stringify.valueAlloc(scratch, req, .{})));
}
fn oracle(scratch: std.mem.Allocator, c: Case) !V {
    return oracleWithOrder(scratch, c, "");
}
fn oracleWithOrder(scratch: std.mem.Allocator, c: Case, suffix: []const u8) !V {
    var names: std.ArrayList(u8) = .empty;
    try names.append(scratch, '[');
    for (c.inputs, 0..) |input, i| {
        if (i > 0) try names.append(scratch, ',');
        try names.print(scratch, "'{s}'", .{input});
    }
    try names.append(scratch, ']');
    // GROUP BY aliases belong in SELECT; DuckDB accepts GROUP BY ALL for these aggregate-only requests.
    const sql = try std.fmt.allocPrint(scratch, "SELECT {s}{s}{s} FROM read_parquet({s}) {s}{s} {s} {s};", .{
        if (c.group_by != null) c.group_by.? else "", if (c.group_by != null) "," else "", c.aggregate,                                    names.items,
        if (c.filter != null) "WHERE " else "",       c.filter orelse "",                  if (c.group_by != null) "GROUP BY ALL" else "", suffix,
    });
    return zpq.engine.fanout.parse(scratch, try duckdb(scratch, sql));
}

fn coordinate(scratch: std.mem.Allocator, client: *zpq.io.invoke.Client, req: V, options: zpq.fanout.coordinator.Options) !V {
    return coordinateAt(scratch, client, req, options, 384 << 20);
}

fn coordinateAt(scratch: std.mem.Allocator, client: *zpq.io.invoke.Client, req: V, options: zpq.fanout.coordinator.Options, limit: usize) !V {
    const memory = zpq.core.memory;
    var budget: memory.SharedBudget = .{ .limit = limit };
    var charged: memory.Charged = .{ .child = a, .budget = &budget, .maps_large = true };
    defer std.debug.assert(budget.used.load(.monotonic) == 0);
    const report = zpq.fanout.coordinator.run(scratch, &charged, client, req, options) catch |err| return charged.refusal(err);
    return zpq.engine.fanout.parse(scratch, try std.json.Stringify.valueAlloc(scratch, report, .{}));
}

/// A successful retry still has to return the real groups of that particular share.
fn forward(client: *zpq.io.invoke.Client, index: usize, req: *fake.Request) void {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const t = client.transport();
    const answer = t.invoke(t.ctx, arena.allocator(), index, req.body) catch {
        req.deinit();
        return;
    };
    req.replyAndClose(a, 200, "", answer) catch {};
}

fn throughHandler(fixture: *Fixture, scratch: std.mem.Allocator, env: std.process.Environ, req: V, expected: zpq.route.Engine) !V {
    var urls: [4][]const u8 = undefined;
    for (&urls, fixture.endpoints) |*url, endpoint| url.* = try std.fmt.allocPrint(scratch, "http://{s}", .{endpoint.authority});
    const body = try std.json.Stringify.valueAlloc(scratch, .{ .endpoints = urls, .workers = 4, .request = req }, .{});
    const response = try zpq.fanout.handle(io, scratch, env, &fixture.pool, body);
    const out = try zpq.engine.fanout.parse(scratch, response);
    try std.testing.expectEqual(expected == .spine, out.object.contains("worker_totals"));
    const stats = (try get(out, "worker_stats")).array.items;
    try std.testing.expectEqual(4, stats.len);
    if (zpq.route.nameForTests(.spine) != null) {
        try std.testing.expectEqualStrings(@tagName(expected), (try get(out, "engine")).string);
        for (stats) |stat| try std.testing.expectEqualStrings(@tagName(expected), (try get(stat, "engine")).string);
    } else {
        try std.testing.expect(!out.object.contains("engine"));
        for (stats) |stat| try std.testing.expect(!stat.object.contains("engine"));
    }
    return out;
}

test "fanout handler chooses the requested engine for an ordinary aggregate and reports each worker" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const req = try zpq.engine.fanout.parse(scratch, "{\"inputs\":[\"" ++ grouped ++ "\"],\"aggregate\":\"count(*) AS n\"}");
    var first: ?V = null;
    inline for (.{ "", "spine", "today" }) |name| {
        var fixture: Fixture = undefined;
        if (name.len == 0) try fixture.start() else try fixture.startWithEnv(&.{.{ "ZPQ_ENGINE", name }});
        defer fixture.stop();
        const lines = [_:null]?[*:0]const u8{"ZPQ_ENGINE=" ++ name};
        const env: std.process.Environ = if (name.len == 0) .empty else .{ .block = .{ .slice = &lines } };
        const expected: zpq.route.Engine = if (zpq.route.nameForTests(.spine) != null and std.mem.eql(u8, name, "today")) .today else .spine;
        const out = try throughHandler(&fixture, scratch, env, req, expected);
        if (name.len == 0) {
            const tier = [_:null]?[*:0]const u8{"AWS_LAMBDA_FUNCTION_MEMORY_SIZE=512"};
            const small = try throughHandler(&fixture, scratch, .{ .block = .{ .slice = &tier } }, req, .spine);
            try std.testing.expectEqual(384 << 20, try numeric(try get(small, "coordinator_limit_bytes")));
            try std.testing.expect(same(try get(out, "agg"), try get(small, "agg")));
        }
        const agg = try get(out, "agg");
        if (first) |value| try std.testing.expect(same(value, agg));
        first = agg;
    }
}

test "fanout parity: eight query shapes, wrong counts, globs, real Invoke and DuckDB" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();
    for (cases) |c| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const req = try request(scratch, c);
        const whole = try alone(scratch, client.transport(), req);
        const ref = try oracle(scratch, c);
        for ([_]usize{ 1, 2, 4, 16 }) |workers| {
            const counts = try scratch.alloc(u64, c.inputs.len);
            @memset(counts, 3);
            for ([_]?[]const u64{ null, counts }) |hint| {
                const out = try coordinate(scratch, &client, req, .{ .workers = workers, .concurrency = 4, .counts = hint });
                for ((try get(out, "worker_stats")).array.items) |stat| {
                    const pool = try get(stat, "pool");
                    for ([_][]const u8{ "get_requests", "head_requests", "bytes_fetched", "tls_handshake_ms_sum", "ttfb_ms_sum" }) |key|
                        try std.testing.expectEqual(@as(f64, 0), try numeric(try get(pool, key)));
                }
                const agg = try get(out, "agg");
                const whole_agg = try get(whole, "agg");
                const expected = if (c.group_by == null) ref.array.items[0] else ref;
                if (!same(agg, whole_agg) or !same(agg, expected)) {
                    std.debug.print("query {s} workers={d}\ngot={s}\nwhole={s}\nref={s}\n", .{
                        c.aggregate,                                                workers,                                                   try std.json.Stringify.valueAlloc(scratch, agg, .{}),
                        try std.json.Stringify.valueAlloc(scratch, whole_agg, .{}), try std.json.Stringify.valueAlloc(scratch, expected, .{}),
                    });
                    return error.AnswerMismatch;
                }
            }
        }
    }
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const req = try request(scratch, .{ .inputs = &.{"ci/fixtures/parquet/full_matc*.parquet"}, .aggregate = "count(*) AS n" });
    const out = try coordinate(scratch, &client, req, .{ .workers = 4, .concurrency = 4 });
    try std.testing.expectEqual(@as(f64, 1600), try numeric(try get(try get(out, "agg"), "n")));
}

test "fanout Invoke retries transient failures exactly once per split and reports terminal HTTP details" {
    const Fault = struct {
        status: u16 = 503,
        close: bool = false,
        truncated: bool = false,
        repeat: bool = false,
        function_error: bool = false,
        header_type: bool = false,
        code: []const u8 = "ServiceException",
        expected: ?anyerror = null,
        calls: usize = 5,
        retries: u64 = 1,
    };
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();
    const Server = struct {
        client: *zpq.io.invoke.Client,
        server: fake.FakeServer,
        fault: Fault,
        calls: std.atomic.Value(usize) = .init(0),
        fn serve(self: *@This()) void {
            while (true) {
                var req = self.server.acceptRequest(a) catch return;
                const n = self.calls.fetchAdd(1, .monotonic);
                if (n == 0 or self.fault.repeat) {
                    if (self.fault.close or self.fault.truncated) {
                        if (self.fault.truncated) {
                            const raw = if (self.fault.function_error)
                                "HTTP/1.1 200 OK\r\nX-Amz-Function-Error: Unhandled\r\nContent-Length: 100\r\n\r\n{"
                            else
                                "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{";
                            fake.writeAllFd(req.conn, raw) catch {};
                        }
                        req.deinit();
                        continue;
                    }
                    var arena = std.heap.ArenaAllocator.init(a);
                    defer arena.deinit();
                    const scratch = arena.allocator();
                    const body = std.fmt.allocPrint(scratch, "{{\"__type\":\"namespace#{s}\",\"message\":\"PRIVATE-MESSAGE\"}}", .{self.fault.code}) catch return;
                    const headers = if (self.fault.function_error) "X-Amz-Function-Error: Unhandled\r\n" else if (self.fault.header_type)
                        "x-amzn-ErrorType: TooManyRequestsException:extra\r\n"
                    else
                        "";
                    req.replyAndClose(a, self.fault.status, headers, body) catch return;
                } else {
                    forward(self.client, n, &req);
                }
            }
        }
    };
    for ([_]Fault{
        .{ .close = true },
        .{ .truncated = true },
        .{ .status = 429, .header_type = true, .code = "TooManyRequestsException" },
        .{},
        .{ .code = "TooManyRequestsException" },
        .{ .repeat = true, .expected = error.InvokeHttpFailed, .calls = 3, .retries = 2 },
        .{ .status = 403, .repeat = true, .code = "AccessDeniedException", .expected = error.InvokeHttpFailed, .calls = 1, .retries = 0 },
        .{ .status = 408, .repeat = true, .expected = error.InvokeHttpFailed, .calls = 1, .retries = 0 },
        .{ .status = 400, .repeat = true, .code = "TooManyRequestsException", .expected = error.InvokeHttpFailed, .calls = 1, .retries = 0 },
        .{ .function_error = true, .repeat = true, .expected = error.WorkerFunctionFailed, .calls = 1, .retries = 0 },
        .{ .status = 200, .function_error = true, .repeat = true, .expected = error.WorkerFunctionFailed, .calls = 1, .retries = 0 },
        .{ .truncated = true, .function_error = true, .expected = error.WorkerFunctionFailed, .calls = 1, .retries = 0 },
    }) |fault| {
        var server: Server = .{ .client = &client, .server = try fake.FakeServer.start(), .fault = fault };
        defer server.server.deinit();
        const thread = try std.Thread.spawn(.{}, Server.serve, .{&server});
        defer {
            server.server.stop();
            thread.join();
        }
        var pool: zpq.io.invoke.Pool = undefined;
        try pool.init(a);
        defer pool.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const url = try std.fmt.allocPrint(scratch, "http://127.0.0.1:{d}", .{server.server.port});
        const event: zpq.fanout.Event = .{
            .endpoints = &.{url},
            .workers = if (fault.expected == null) 4 else 1,
            .concurrency = 4,
            .request = try zpq.engine.fanout.parse(scratch, "{\"inputs\":[\"" ++ full ++ "\"],\"aggregate\":\"count(*) AS n\"}"),
        };
        const body = try std.json.Stringify.valueAlloc(scratch, event, .{});
        const result = zpq.fanout.handle(io, a, .empty, &pool, body);
        if (fault.expected) |err| {
            try std.testing.expectError(err, result);
            if (err == error.InvokeHttpFailed) {
                var buffer: [256]u8 = undefined;
                const detail = pool.errorMessage(io, err, &buffer);
                try std.testing.expect(std.mem.indexOf(u8, detail, try std.fmt.allocPrint(scratch, "HTTP {d}", .{fault.status})) != null);
                try std.testing.expect(std.mem.indexOf(u8, detail, fault.code) != null);
                try std.testing.expect(std.mem.indexOf(u8, detail, "PRIVATE-MESSAGE") == null);
            }
        } else {
            const answer = try result;
            defer a.free(answer);
            const parsed = try zpq.engine.fanout.parse(scratch, answer);
            try std.testing.expectEqual(@as(f64, 1600), try numeric(try get(try get(parsed, "agg"), "n")));
            try std.testing.expectEqual(@as(f64, 1), try numeric(try get(try get(parsed, "transport"), "retries")));
            const kind = if (fault.close or fault.truncated) "transport_retries" else if (fault.status == 429 or std.mem.eql(u8, fault.code, "TooManyRequestsException")) "throttle_retries" else "server_retries";
            try std.testing.expectEqual(@as(f64, 1), try numeric(try get(try get(parsed, "transport"), kind)));
        }
        var retries: u64 = 0;
        for (pool.snapshotRetries()) |n| retries += n;
        try std.testing.expectEqual(fault.calls, server.calls.load(.monotonic));
        try std.testing.expectEqual(fault.retries, retries);
        if (fault.repeat and fault.status == 503 and !fault.function_error) {
            var rt = try fake.FakeServer.start();
            defer rt.deinit();
            var child = try fake.spawnLambdaWithEnv(a, try std.fmt.allocPrint(scratch, "127.0.0.1:{d}", .{rt.port}), &.{});
            defer fake.killChild(&child);
            var poll = try rt.acceptRequest(scratch);
            try poll.replyAndClose(scratch, 200, "Lambda-Runtime-Aws-Request-Id: retry-error\r\n", body);
            var response = try rt.acceptRequest(scratch);
            try std.testing.expect(std.mem.endsWith(u8, response.path, "/error"));
            const failed = try zpq.engine.fanout.parse(scratch, response.body);
            try response.replyAndClose(scratch, 202, "", "");
            const detail = (try get(failed, "errorMessage")).string;
            try std.testing.expect(std.mem.indexOf(u8, detail, "HTTP 503, AWS ServiceException") != null);
            try std.testing.expect(std.mem.indexOf(u8, detail, "PRIVATE-MESSAGE") == null);
            try std.testing.expectEqual(@as(usize, 6), server.calls.load(.monotonic));
        }
    }
}

test "fanout Invoke waits for its own calls when Lambda has fewer slots than workers, and gives up when it has none" {
    // Send one batch. With no slots, each queued first attempt can keep the other calls waiting through
    // another backoff. The 200-share test covers queueing beyond the coordinator's 64 open calls.
    const workers = 64;
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();
    const Server = struct {
        client: *zpq.io.invoke.Client,
        server: fake.FakeServer,
        slots: usize,
        refusal_ms: u64,
        running: std.atomic.Value(usize) = .init(0),
        most: std.atomic.Value(usize) = .init(0),
        refused: std.atomic.Value(u64) = .init(0),
        answered: std.atomic.Value(usize) = .init(0),
        group: std.Io.Group = .init,
        fn serve(self: *@This()) void {
            while (true) {
                const req = self.server.acceptRequest(a) catch return;
                self.group.concurrent(io, answer, .{ self, req }) catch return;
            }
        }
        fn answer(self: *@This(), accepted: fake.Request) std.Io.Cancelable!void {
            var req = accepted;
            defer _ = self.running.fetchSub(1, .acq_rel);
            const before = self.running.fetchAdd(1, .acq_rel);
            if (before >= self.slots) {
                _ = self.refused.fetchAdd(1, .monotonic);
                zpq.clock.sleepNs(self.refusal_ms * std.time.ns_per_ms);
                return req.replyAndClose(a, 429, "x-amzn-ErrorType: TooManyRequestsException\r\n", "{\"Reason\":\"ConcurrentInvocationLimitExceeded\"}") catch {};
            }
            _ = self.most.fetchMax(before + 1, .monotonic);
            // The first calls run for longer than three attempts last with nothing running.
            if (self.answered.fetchAdd(1, .monotonic) < self.slots) zpq.clock.sleepNs(6 * std.time.ns_per_s);
            forward(self.client, before, &req);
        }
    };
    // The last refuses more slowly than the shortest wait, so calls about to be refused are still out after it. This
    // server closes every connection without saying so: calls sent on a kept one break, which is no sign of a free slot.
    for ([_]usize{ 10, 0, 0 }, [_]u64{ 0, 0, 600 }) |slots, refusal_ms| {
        var server: Server = .{ .client = &client, .server = try fake.FakeServer.start(), .slots = slots, .refusal_ms = refusal_ms };
        defer server.server.deinit();
        const thread = try std.Thread.spawn(.{}, Server.serve, .{&server});
        defer {
            server.server.stop();
            thread.join();
            server.group.await(io) catch {};
        }
        var pool: zpq.io.invoke.Pool = undefined;
        try pool.init(a);
        defer pool.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const body = try std.json.Stringify.valueAlloc(scratch, zpq.fanout.Event{
            .endpoints = &.{try std.fmt.allocPrint(scratch, "http://127.0.0.1:{d}", .{server.server.port})},
            .workers = workers,
            .request = try zpq.engine.fanout.parse(scratch, "{\"inputs\":[\"" ++ full ++ "\"],\"aggregate\":\"count(*) AS n\"}"),
        }, .{});
        const result = zpq.fanout.handle(io, a, .empty, &pool, body);
        if (slots > 0) {
            const text = try result;
            defer a.free(text);
            const parsed = try zpq.engine.fanout.parse(scratch, text);
            try std.testing.expectEqual(@as(usize, workers), server.answered.load(.monotonic));
            try std.testing.expect(server.refused.load(.monotonic) > 0);
            try std.testing.expectEqual(slots, server.most.load(.monotonic));
            try std.testing.expectEqual(@as(f64, 1600), try numeric(try get(try get(parsed, "agg"), "n")));
            try std.testing.expectEqual(@as(f64, @floatFromInt(server.refused.load(.monotonic))), try numeric(try get(try get(parsed, "transport"), "throttle_retries")));
        } else {
            try std.testing.expectError(error.InvokeHttpFailed, result);
            var buffer: [256]u8 = undefined;
            const detail = pool.errorMessage(io, error.InvokeHttpFailed, &buffer);
            try std.testing.expectStringStartsWith(detail, "InvokeHttpFailed: HTTP 429, AWS TooManyRequestsException, invoke 0, attempts 3, retries ");
            // Every call was refused once, and then one at a time was sent again: not three times each, nor without end.
            const refused = server.refused.load(.monotonic);
            if (refused < workers or refused > workers + 16) {
                std.debug.print("{d} refusals for {d} workers, refused after {d} ms; {s}\n", .{ refused, workers, refusal_ms, detail });
                return error.TestUnexpectedResult;
            }
        }
    }
}

test "fanout Invoke permits function execution beyond S3 first-byte and body idle limits" {
    const Slow = struct {
        fn serve(server: *fake.FakeServer) void {
            var req = server.acceptRequest(a) catch return;
            defer req.deinit();
            zpq.clock.sleepNs(11 * std.time.ns_per_s);
            const header = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n";
            fake.writeAllFd(req.conn, header) catch return;
            zpq.clock.sleepNs(11 * std.time.ns_per_s);
            fake.writeAllFd(req.conn, "{}") catch {};
        }
    };
    var server = try fake.FakeServer.start();
    defer server.deinit();
    const thread = try std.Thread.spawn(.{}, Slow.serve, .{&server});
    defer {
        server.stop();
        thread.join();
    }
    var pool: zpq.io.invoke.Pool = undefined;
    try pool.init(a);
    defer pool.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const endpoints = [_]zpq.io.invoke.Endpoint{try zpq.io.invoke.Endpoint.init(scratch, try std.fmt.allocPrint(scratch, "http://127.0.0.1:{d}", .{server.port}), "/2015-03-31/functions/worker/invocations")};
    var client: zpq.io.invoke.Client = .{ .io = io, .env = .empty, .pool = &pool, .endpoints = &endpoints };
    const transport = client.transport();
    try std.testing.expectEqualStrings("{}", try transport.invoke(transport.ctx, scratch, 0, "{}"));
}

test "fanout parity: grouped AVG orders ASC and DESC with NULL last against DuckDB" {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    try std.Io.Dir.cwd().createDirPath(io, "zig-out");
    const path = try zpq.test_scratch.filePath(scratch, "zig-out/fanout-avg-order.parquet");
    defer std.Io.Dir.cwd().deleteFile(io, path) catch {};
    _ = try duckdb(scratch, try std.mem.concat(scratch, u8, &.{ "COPY (SELECT i%3 AS k, ", "CASE WHEN i%3=2 THEN NULL ELSE i%2+10*(i%3) END AS x FROM range(6144) t(i)) ", "TO '", path, "' (FORMAT PARQUET, ROW_GROUP_SIZE 2048);" }));
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();
    const c: Case = .{ .inputs = &.{path}, .aggregate = "avg(x) AS a", .group_by = "k" };
    for ([_][]const u8{ "a ASC, k", "a DESC, k" }) |ordering| {
        const out = try coordinate(scratch, &client, try request(scratch, c), .{
            .workers = 4,
            .concurrency = 4,
            .order_by = ordering,
        });
        const expected = try oracleWithOrder(scratch, c, try std.fmt.allocPrint(scratch, "ORDER BY {s}", .{ordering}));
        const rows = (try get(out, "agg")).array.items;
        try std.testing.expectEqual(3, rows.len);
        try std.testing.expectEqual(3, expected.array.items.len);
        _ = try numeric(try get(rows[0], "a"));
        _ = try numeric(try get(rows[1], "a"));
        try std.testing.expect((try get(rows[2], "a")) == .null);
        for (rows, expected.array.items) |l, r| if (!same(l, r)) return error.OrderMismatch;
    }
}

test "fanout parity: worker refusals, quoted aliases, empty ranges and global order" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const quoted: Case = .{ .inputs = &.{full}, .aggregate = "count(*) FILTER (WHERE s != 'O''Reilly)') AS \"count value\", avg(x) AS \"average value\"", .group_by = "b AS \"group name\"" };
    const req = try request(scratch, quoted);
    const out = try coordinate(scratch, &client, req, .{ .workers = 3, .concurrency = 4 });
    const quoted_ref = try oracle(scratch, quoted);
    if (!same(try get(out, "agg"), quoted_ref)) {
        std.debug.print("quoted got={s} ref={s}\n", .{ try std.json.Stringify.valueAlloc(scratch, try get(out, "agg"), .{}), try std.json.Stringify.valueAlloc(scratch, quoted_ref, .{}) });
        return error.QuotedMismatch;
    }
    // What has no alias is called by its text. `ORDER BY` finds it by that name.
    const named: Case = .{ .inputs = &.{full}, .aggregate = "count(*) AS \"count(*)\", sum(n) AS \"sum(n)\"", .group_by = "n % 3 AS \"n % 3\", upper(s) AS \"upper(s)\"" };
    var unnamed = named;
    unnamed.aggregate = "count(*), sum(n)";
    unnamed.group_by = "n % 3, upper(s)";
    for ([_]?[]const u8{ null, "\"n % 3\", \"upper(s)\"" }) |order| {
        const by_text = try get(try coordinate(scratch, &client, try request(scratch, unnamed), .{ .workers = 3, .order_by = order }), "agg");
        const by_alias = try get(try coordinate(scratch, &client, try request(scratch, named), .{ .workers = 3, .order_by = order }), "agg");
        if (by_text.array.items.len < 3 or !same(by_text, by_alias)) return error.KeyNameMismatch;
    }
    if (!same(try get(try coordinate(scratch, &client, try request(scratch, unnamed), .{ .workers = 3 }), "agg"), try oracle(scratch, named))) return error.KeyNameMismatch;
    for ([_][]const u8{ "count(DISTINCT s) AS d", "median(x) AS m", "quantile(x, 0.9) AS q", "sum(x) OVER (PARTITION BY b) AS w", "sum(x) / count(*) AS r", "x AS y" }) |agg| {
        const refused = coordinate(scratch, &client, try request(scratch, .{ .inputs = &.{"missing.parquet"}, .aggregate = agg }), .{ .workers = 4, .concurrency = 4 });
        if (refused) |_| return error.ExpectedRefusal else |_| {}
    }
    // A fan-out takes expressions, not a query: its worker refuses a subquery, as it does any value it does not read.
    const value: Case = .{ .inputs = &.{full}, .aggregate = "count(*) AS n", .filter = "n > (SELECT avg(n) FROM '" ++ full ++ "')" };
    try std.testing.expectError(error.WorkerRefused, coordinate(scratch, &client, try request(scratch, value), .{ .workers = 4, .concurrency = 4 }));
    const ordered: Case = .{ .inputs = &.{grouped}, .aggregate = "sum(i) AS si, count(*) AS c", .group_by = "k" };
    const ordered_out = try coordinate(scratch, &client, try request(scratch, ordered), .{ .workers = 8, .concurrency = 4, .order_by = "si DESC, k", .limit = 5 });
    const expected = try oracleWithOrder(scratch, ordered, "ORDER BY si DESC, k LIMIT 5");
    const got = try get(ordered_out, "agg");
    try std.testing.expectEqual(5, got.array.items.len);
    for (got.array.items, expected.array.items) |l, r| if (!same(l, r)) return error.OrderMismatch;
    const ranges = [_][]const u8{
        "{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{\"inputs\":[\"" ++ full ++ "\"],\"row_groups\":[[5,5]],\"aggregate\":\"count(*) AS c, sum(n) AS s, avg(n) AS a\"}}",
        "{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{\"inputs\":[\"" ++ full ++ "\"],\"row_groups\":[[0,9]],\"aggregate\":\"count(*) AS c\"}}",
    };
    const empty = try zpq.engine.fanout.parse(scratch, try client.transport().invoke(client.transport().ctx, scratch, 0, ranges[0]));
    const empty_agg = try zpq.engine.fanout.merge(scratch, &.{empty});
    try std.testing.expectEqual(@as(f64, 0), try numeric(try get(empty_agg, "c")));
    if ((try get(empty_agg, "s")) != .null) return error.EmptySumMismatch;
    if ((try get(empty_agg, "a")) != .null) return error.EmptyAvgMismatch;
    const past = try zpq.engine.fanout.parse(scratch, try client.transport().invoke(client.transport().ctx, scratch, 0, ranges[1]));
    try std.testing.expectEqualStrings("RowGroupOutOfRange", (try get(past, "reason")).string);
    var argv: std.ArrayList([]const u8) = .empty;
    try argv.appendSlice(scratch, &.{ opts.cli_bin, "fanout", "--workers", "4", "--concurrency", "4", "--input", full, "--aggregate", "count(*) AS n" });
    for (fixture.endpoints) |endpoint| try argv.appendSlice(scratch, &.{ "--endpoint", try std.fmt.allocPrint(scratch, "http://{s}", .{endpoint.authority}) });
    const cli_result = try std.process.run(scratch, io, .{ .argv = argv.items });
    if (cli_result.term != .exited or cli_result.term.exited != 0) {
        std.debug.print("CLI: {s}\n", .{cli_result.stderr});
        return error.CliFailed;
    }
    const cli_answer = try zpq.engine.fanout.parse(scratch, cli_result.stdout);
    try std.testing.expect(try numeric(try get(cli_answer, "coordinator_peak_bytes")) > 0);
    // The fixture's statistics say no row group holds the value. `--scan-all` doesn't believe them, in all three forms.
    const false_bounds = "ci/fixtures/parquet/false_bounds.parquet";
    const asked = try std.fmt.allocPrint(scratch, "{{\"inputs\":[\"{s}\"],\"aggregate\":\"sum(v) AS s\",\"filter\":\"x = 100001\"}}", .{false_bounds});
    for ([_][]const []const u8{
        &.{ "--sql", try std.fmt.allocPrint(scratch, "SELECT sum(v) AS s FROM '{s}' WHERE x = 100001", .{false_bounds}) },
        &.{ "--input", false_bounds, "--aggregate", "sum(v) AS s", "--filter", "x = 100001" },
        &.{ "--request", asked },
    }) |form| for ([_]bool{ false, true }) |scan_all| {
        var line: std.ArrayList([]const u8) = .empty;
        try line.appendSlice(scratch, &.{ opts.cli_bin, "fanout", "--workers", "2" });
        try line.appendSlice(scratch, form);
        if (scan_all) try line.append(scratch, "--scan-all");
        for (fixture.endpoints) |endpoint| try line.appendSlice(scratch, &.{ "--endpoint", try std.fmt.allocPrint(scratch, "http://{s}", .{endpoint.authority}) });
        const answered = try std.process.run(scratch, io, .{ .argv = line.items });
        try std.testing.expectEqualStrings("", if (answered.term == .exited and answered.term.exited == 0) "" else answered.stderr);
        const said = try zpq.engine.fanout.parse(scratch, answered.stdout);
        const agg = try get(said, "agg");
        const sum = try get(if (agg == .array) agg.array.items[0] else agg, "s");
        if (scan_all) try std.testing.expectEqual(@as(f64, 20), try numeric(sum)) else try std.testing.expect(sum == .null);
    };
    try argv.appendSlice(scratch, &.{ "--max-memory", "1" });
    const small = try std.process.run(scratch, io, .{ .argv = argv.items });
    try std.testing.expect(small.term == .exited and small.term.exited != 0);
    try std.testing.expectEqualStrings("", small.stdout);
    try std.testing.expect(std.mem.indexOf(u8, small.stderr, "coordinator needs more memory") != null);
    try std.testing.expect(std.mem.indexOf(u8, small.stderr, "--max-memory") != null);
    try std.testing.expectEqual(@as(f64, 1600), try numeric(try get(try get(cli_answer, "agg"), "n")));
    var coordinator_rt = try fake.FakeServer.start();
    defer coordinator_rt.deinit();
    var coordinator_child = try fake.spawnLambdaWithEnv(a, try std.fmt.allocPrint(scratch, "127.0.0.1:{d}", .{coordinator_rt.port}), &.{});
    defer fake.killChild(&coordinator_child);
    const urls = try scratch.alloc([]const u8, fixture.endpoints.len);
    for (fixture.endpoints, urls) |endpoint, *url| url.* = try std.fmt.allocPrint(scratch, "http://{s}", .{endpoint.authority});
    const event: zpq.fanout.Event = .{ .endpoints = urls, .workers = 4, .concurrency = 4, .request = try request(scratch, .{ .inputs = &.{full}, .aggregate = "count(*) AS n" }) };
    const coordinated = try zpq.engine.fanout.parse(scratch, try fake.invoke(&coordinator_rt, scratch, try std.json.Stringify.valueAlloc(scratch, event, .{})));
    try std.testing.expectEqual(@as(f64, 1600), try numeric(try get(try get(coordinated, "agg"), "n")));
    // The fixture gives this coordinator a 1024 MiB Lambda tier.
    try std.testing.expectEqual(768 << 20, try numeric(try get(coordinated, "coordinator_limit_bytes")));
    if (std.testing.environ.getPosix("ZPQ_FANOUT_S3_INPUT")) |input| {
        const remote: Case = .{ .inputs = &.{input}, .aggregate = all };
        const remote_req = try request(scratch, remote);
        const remote_out = try coordinate(scratch, &client, remote_req, .{ .workers = 4, .concurrency = 4 });
        const local_ref = try oracle(scratch, .{ .inputs = &.{full}, .aggregate = all });
        try std.testing.expect(same(try get(remote_out, "agg"), local_ref.array.items[0]));
        std.debug.print("rustfs fanout: 4 real workers, S3-only input, DuckDB answer matched\n", .{});
    }
}

test "fanout settles the split type even when an individual share overflows" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    try std.Io.Dir.cwd().createDirPath(io, "zig-out");
    const small = try zpq.test_scratch.filePath(scratch, "zig-out/fanout-max-int.parquet");
    const large = try zpq.test_scratch.filePath(scratch, "zig-out/fanout-max-bigint.parquet");
    defer std.Io.Dir.cwd().deleteFile(io, small) catch {};
    defer std.Io.Dir.cwd().deleteFile(io, large) catch {};
    _ = try duckdb(scratch, try std.fmt.allocPrint(scratch,
        \\COPY (SELECT 2147483647::INTEGER AS i) TO '{s}' (FORMAT parquet);
        \\COPY (SELECT 1::BIGINT AS i) TO '{s}' (FORMAT parquet);
    , .{ small, large }));
    // One at a time, in both orders, to exercise an error before and after the first good answer.
    for ([_][2][]const u8{ .{ small, large }, .{ large, small } }) |paths| {
        const req = try request(scratch, .{ .inputs = &paths, .aggregate = "max(i+1) AS mx" });
        const out = try coordinate(scratch, &client, req, .{ .workers = 2, .concurrency = 1 });
        try std.testing.expectEqual(2, try numeric(try get(out, "rounds")));
        try std.testing.expectEqual(2147483648, try numeric(try get(try get(out, "agg"), "mx")));
    }
}

// Each h is a distinct key. Match each of the thousands of groups exactly once.
fn sameByH(left: V, right: V) bool {
    if (left != .array or right != .array or left.array.items.len != right.array.items.len) return false;
    if (left.array.items.len == 0) return true;
    // DuckDB quotes DECIMAL. Sort both sides according to the type emitted by zpq.
    const text = left.array.items[0].object.get("h").? == .string;
    const byH = struct {
        fn less(as_text: bool, x: V, y: V) bool {
            const l = x.object.get("h").?;
            const r = y.object.get("h").?;
            if (as_text) return std.mem.lessThan(u8, l.string, r.string);
            return (numeric(l) catch unreachable) < (numeric(r) catch unreachable);
        }
    };
    std.mem.sort(V, left.array.items, text, byH.less);
    std.mem.sort(V, right.array.items, text, byH.less);
    for (left.array.items, right.array.items) |l, r| if (!same(l, r)) {
        std.debug.print("first difference {any} and {any}\n", .{ l.object.get("h").?, r.object.get("h").? });
        return false;
    };
    return true;
}

test "fanout parity: a column stored as two types merges where one type holds both, and refuses elsewhere" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    try std.Io.Dir.cwd().createDirPath(io, "zig-out");
    const pairs = [_]struct { types: [2][]const u8, values: [2][]const u8, merges: bool }{
        .{ .types = .{ "INTEGER", "BIGINT" }, .values = .{ "i - 40", "3000000000 + i" }, .merges = true },
        .{ .types = .{ "INTEGER", "UINTEGER" }, .values = .{ "i - 40", "4294967295 - i" }, .merges = true },
        .{ .types = .{ "SMALLINT", "USMALLINT" }, .values = .{ "i - 40", "65535 - i" }, .merges = true },
        .{ .types = .{ "FLOAT", "DOUBLE" }, .values = .{ "i + 0.1", "i + 0.1" }, .merges = true },
        .{ .types = .{ "BIGINT", "DOUBLE" }, .values = .{ "9007199254740992 - i", "i + 0.5" }, .merges = true },
        .{ .types = .{ "DECIMAL(9,2)", "DECIMAL(18,4)" }, .values = .{ "i + 0.25", "i + 0.125" }, .merges = true },
        .{ .types = .{ "INTEGER", "DECIMAL(9,2)" }, .values = .{ "i - 40", "i + 0.25" }, .merges = true },
        .{ .types = .{ "VARCHAR", "BLOB" }, .values = .{ "'v' || i", "('w' || i)" }, .merges = true },
        .{ .types = .{ "TIMESTAMP_MS", "TIMESTAMP" }, .values = @splat("make_timestamp(i * 1000)"), .merges = false },
    };
    const aggregate = "count(*) AS c, min(h) AS mn, max(h) AS mx";
    for (pairs, 0..) |pair, p| for ([_][2]usize{ .{ 0, 1 }, .{ 1, 0 } }) |order| {
        var paths: [2][]const u8 = undefined;
        for (order, &paths, 0..) |t, *path, f| {
            const name = try std.fmt.allocPrint(scratch, "zig-out/fanout-types-{d}{d}{d}.parquet", .{ p, order[0], f });
            path.* = try zpq.test_scratch.filePath(scratch, name);
            _ = try duckdb(scratch, try std.fmt.allocPrint(scratch,
                \\COPY (SELECT ({s})::{s} AS h, i % 3 AS g FROM range(4096) t(i)) TO '{s}'
                \\(FORMAT PARQUET, ROW_GROUP_SIZE 2048);
            , .{ pair.values[t], pair.types[t], path.* }));
        }
        defer for (paths) |path| std.Io.Dir.cwd().deleteFile(io, path) catch {};
        for ([_]Case{
            .{ .inputs = &paths, .aggregate = aggregate },
            .{ .inputs = &paths, .aggregate = aggregate, .group_by = "g" },
            .{ .inputs = &paths, .aggregate = "count(*) AS c", .group_by = "h" },
            .{ .inputs = &paths, .aggregate = "count(*) AS c, count(h) AS n", .group_by = "g" },
        }, 0..) |c, shape| for ([_]?[]const u64{ null, &.{ 2, 2 } }) |hint| {
            const req = try request(scratch, c);
            const opt: zpq.fanout.coordinator.Options = .{ .workers = 4, .concurrency = 4, .counts = hint };
            const out = coordinate(scratch, &client, req, opt);
            if (!pair.merges and shape < 3) {
                try std.testing.expectError(error.SchemaMismatch, out);
                continue;
            }
            const by = c.group_by orelse "";
            const sep = if (c.group_by != null) "," else "";
            const ref = try zpq.engine.fanout.parse(scratch, try duckdb(scratch, try std.fmt.allocPrint(scratch,
                \\SELECT {s}{s}{s} FROM read_parquet(['{s}','{s}'], union_by_name=true) {s};
            , .{ by, sep, c.aggregate, paths[0], paths[1], if (c.group_by != null) "GROUP BY ALL" else "" })));
            if (!pair.merges and shape == 3) try std.testing.expectEqual(1, try numeric(try get(try out, "rounds")));
            const got = try get(try out, "agg");
            if (shape == 2) {
                if (!sameByH(got, ref)) {
                    std.debug.print("{s} and {s}, got {d} groups, expected {d}\n", .{
                        pair.types[order[0]], pair.types[order[1]], got.array.items.len, ref.array.items.len,
                    });
                    return error.AnswerMismatch;
                }
                continue;
            }
            if (!same(got, if (c.group_by == null) ref.array.items[0] else ref)) {
                std.debug.print("{s} first: {s} by {s}\n", .{ pair.types[order[0]], c.aggregate, by });
                return error.AnswerMismatch;
            }
        };
    };
}

/// A column `h` as one file stores it: the list of its values, and a literal to compare it with. No list: a file PyArrow
/// wrote, as DuckDB has no such type or spells it apart.
const Stored = struct { type: []const u8, values: ?[]const u8 = null, literal: []const u8 = "1" };
const stored = [_]Stored{
    .{ .type = "TINYINT", .values = "0, 1, 100, -128" },
    .{ .type = "SMALLINT", .values = "0, 1, 100, -32768" },
    .{ .type = "INTEGER", .values = "0, 1, 100, 2147483647", .literal = "2147483647" },
    .{ .type = "BIGINT", .values = "0, 1, -1, 9007199254740992", .literal = "9007199254740992" },
    .{ .type = "BIGINT", .values = "0, 1, -1, 9007199254740993" },
    .{ .type = "UTINYINT", .values = "0, 1, 100, 255" },
    .{ .type = "USMALLINT", .values = "0, 1, 100, 65535" },
    .{ .type = "UINTEGER", .values = "0, 1, 100, 4294967295", .literal = "4294967295" },
    .{ .type = "UBIGINT", .values = "0, 1, 100, 9007199254740992" },
    .{ .type = "UBIGINT", .values = "0, 1, 100, 18446744073709551615", .literal = "18446744073709551615" },
    .{ .type = "FLOAT", .values = "0, 1, 100, 0.1", .literal = "0.1" },
    .{ .type = "DOUBLE", .values = "0, 1, 100, 0.1", .literal = "0.1" },
    .{ .type = "DECIMAL(9,2)", .values = "0, 1, 100, 0.1", .literal = "0.1" },
    .{ .type = "DECIMAL(18,2)", .values = "0, 1, 100, 9999999999.5" },
    .{ .type = "DECIMAL(18,4)", .values = "0, 1, 100, 0.1234", .literal = "0.1234" },
    // No sum here passes 38 digits: each worker checks its own part only, so fan-out and one node differ on those.
    .{ .type = "DECIMAL(38,0)", .values = "0, 1, 100, 90000000000000000000000000000000000000" },
    .{ .type = "VARCHAR", .values = "'', '1', 'abc'", .literal = "'abc'" },
    .{ .type = "BLOB", .values = "'', '1', 'abc'", .literal = "'abc'" },
    .{ .type = "BOOLEAN", .values = "true, false", .literal = "true" },
    .{ .type = "DATE", .values = "'1970-01-02', '2024-01-01'", .literal = "'2024-01-01'" },
    .{ .type = "TIME", .values = "'00:00:01', '12:00:00'", .literal = "'12:00:00'" },
    .{ .type = "TIMESTAMP_MS", .values = "'1970-01-01 00:00:01', '2024-01-01'", .literal = "1000" },
    .{ .type = "TIMESTAMP", .values = "'1970-01-01 00:00:01', '2024-01-01'", .literal = "1000" },
    .{ .type = "TIMESTAMPTZ", .values = "'1970-01-01 00:00:01+00', '2024-01-01 00:00:00+00'", .literal = "1000" },
    .{ .type = "UUID", .values = "'b6d5f6a0-0000-4000-8000-000000000001'", .literal = "'abc'" },
    .{ .type = "bigint" },
    .{ .type = "null_type" },
    .{ .type = "float16" },
    .{ .type = "int96" },
};
/// Every place a query reads `h`, beside those that need none of its values. `$` is the literal.
const shapes = [_]struct { aggregate: []const u8, group_by: ?[]const u8 = null, filter: ?[]const u8 = null }{
    .{ .aggregate = "count(*) AS c, sum(g) AS s", .filter = "h = $" },
    .{ .aggregate = "count(*) AS c", .filter = "h > $" },
    .{ .aggregate = "count(*) AS c", .group_by = "g", .filter = "h IS NULL OR h <> $" },
    .{ .aggregate = "count(*) FILTER (WHERE h = $) AS c, count(*) AS n" },
    .{ .aggregate = "sum(CASE WHEN h = $ THEN 1 ELSE 0 END) AS s" },
    .{ .aggregate = "min(h) AS a, max(h) AS b, count(h) AS c" },
    .{ .aggregate = "sum(h) AS s, avg(h) AS m" },
    .{ .aggregate = "sum(h + 1) AS s, max(h * 2) AS m" },
    .{ .aggregate = "max(h) AS m", .group_by = "g" },
    .{ .aggregate = "count(*) AS c", .group_by = "h" },
    .{ .aggregate = "count(*) AS c", .group_by = "h + 1 AS x" },
    .{ .aggregate = "count(h) AS c, count(*) AS n", .filter = "h IS NOT NULL" },
};

test "fanout parity: a column stored as any two types answers, or refuses, as on one node" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();
    const t = client.transport();
    var state = std.heap.ArenaAllocator.init(a);
    defer state.deinit();
    const names = state.allocator();
    try std.Io.Dir.cwd().createDirPath(io, "zig-out");
    var paths: [stored.len][]const u8 = undefined;
    var script: std.ArrayList(u8) = .empty;
    for (stored, &paths, 0..) |x, *path, i| {
        path.* = if (x.values) |values| made: {
            const name = try std.fmt.allocPrint(names, "zig-out/fanout-stored-{d}.parquet", .{i});
            const file = try zpq.test_scratch.filePath(names, name);
            try script.print(names,
                \\COPY (SELECT unnest([{s}, NULL]::{s}[]) AS h, unnest(range(5)) % 2 AS g) TO '{s}' (FORMAT PARQUET);
            , .{ values, x.type, file });
            break :made file;
        } else try std.fmt.allocPrint(names, "ci/fixtures/parquet/mixed_{s}.parquet", .{x.type});
    }
    defer for (stored, paths) |x, path| if (x.values != null) std.Io.Dir.cwd().deleteFile(io, path) catch {};
    _ = try duckdb(names, script.items);
    var answered: usize = 0;
    var differ: usize = 0;
    for (stored, paths, 0..) |x, first, i| for (stored, paths, 0..) |y, second, j| {
        if (i == j) continue;
        for (shapes) |shape| for ([_][]const u8{ x.literal, y.literal }, 0..) |literal, l| {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const scratch = arena.allocator();
            const c: Case = .{
                .inputs = &.{ first, second },
                .aggregate = try std.mem.replaceOwned(u8, scratch, shape.aggregate, "$", literal),
                .group_by = shape.group_by,
                .filter = if (shape.filter) |f| try std.mem.replaceOwned(u8, scratch, f, "$", literal) else null,
            };
            const reads_literal = !std.mem.eql(u8, c.aggregate, shape.aggregate) or
                (c.filter != null and !std.mem.eql(u8, c.filter.?, shape.filter.?));
            if (l == 1 and (!reads_literal or std.mem.eql(u8, x.literal, y.literal))) continue;
            const req = try request(scratch, c);
            const whole = try alone(scratch, t, req);
            const want = whole.object.get("agg");
            answered += @intFromBool(want != null);
            // Named files go to the workers unprepared; a pattern is prepared first.
            const patterns = [_][]const u8{
                try std.mem.concat(scratch, u8, &.{ first[0 .. first.len - 1], "*" }),
                try std.mem.concat(scratch, u8, &.{ second[0 .. second.len - 1], "*" }),
            };
            var globbed = c;
            globbed.inputs = &patterns;
            for ([_]V{ req, try request(scratch, globbed) }) |sent| {
                const got = coordinate(scratch, &client, sent, .{ .workers = 2, .concurrency = 2 });
                if (got) |out| {
                    if (want) |w| if (same(try get(out, "agg"), w)) continue;
                } else |_| if (want == null) continue;
                differ += 1;
                std.debug.print("{s}, {s}: {s} by {s} where {s}\none node {s}\nfan-out  {s}\n", .{
                    x.type,                                                                                y.type,                                                                                                         c.aggregate, c.group_by orelse "-", c.filter orelse "-",
                    try std.json.Stringify.valueAlloc(scratch, want orelse try get(whole, "reason"), .{}), if (got) |out| try std.json.Stringify.valueAlloc(scratch, try get(out, "agg"), .{}) else |err| @errorName(err),
                });
            }
        };
    };
    try std.testing.expectEqual(0, differ);
    // Not all of them refused.
    try std.testing.expect(answered > 3000);
}

test "fanout parity: schema disagreement and plan version refusals before I/O" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    try std.Io.Dir.cwd().createDirPath(io, "zig-out");
    const dec = try zpq.test_scratch.filePath(scratch, "zig-out/fanout-schema-dec.parquet");
    const flag = try zpq.test_scratch.filePath(scratch, "zig-out/fanout-schema-flag.parquet");
    defer std.Io.Dir.cwd().deleteFile(io, dec) catch {};
    defer std.Io.Dir.cwd().deleteFile(io, flag) catch {};
    _ = try duckdb(scratch, try std.mem.concat(scratch, u8, &.{ "COPY (SELECT 1.00::DECIMAL(15,2) AS x) TO '", dec, "' (FORMAT parquet); COPY (SELECT true AS x) TO '", flag, "' (FORMAT parquet);" }));
    const mixed = try request(scratch, .{ .inputs = &.{ dec, flag }, .aggregate = "count(*) AS c", .group_by = "x" });
    for ([_]?[]const u64{ null, &.{ 1, 1 }, &.{ 1, 0 } }) |hint| {
        try std.testing.expectError(error.SchemaMismatch, coordinate(scratch, &client, mixed, .{ .workers = 2, .concurrency = 4, .counts = hint }));
    }
    const bad = [_]struct { body: []const u8, reason: []const u8 }{
        .{ .body = "{\"inputs\":[\"missing\"],\"plan_version\":3,\"plan\":{}}", .reason = "UnsupportedPlanVersion" },
        .{ .body = "{\"inputs\":[\"missing\"],\"plan\":{}}", .reason = "UnsupportedPlanVersion" },
        // Version 2: a plan nested past the constant, and one with an operand that is no earlier node.
        .{ .body = "{\"inputs\":[\"missing\"],\"plan_version\":2,\"plan\":{\"aggregate\":true,\"nodes\":[],\"calls\":[[[[[[]]]]]]}}", .reason = "PlanTooDeep" },
        .{ .body = "{\"inputs\":[\"missing\"],\"plan_version\":2,\"plan\":{\"aggregate\":true,\"nodes\":[[\"neg\",0]],\"calls\":[]}}", .reason = "BadFieldType" },
        // A binary node does not carry the binder's own `neg`, and an aligned preparation (it has a join) has no version 2.
        .{ .body = "{\"inputs\":[\"missing\"],\"plan_version\":2,\"plan\":{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"],[\"col\",\"n\"],[\"bin\",\"neg\",0,1]],\"calls\":[{\"func\":\"sum\",\"arg\":2,\"alias\":\"a\"}]}}", .reason = "BadFieldType" },
        .{ .body = "{\"operation\":\"prepare_aggregate\",\"plan_version\":2,\"inputs\":[\"missing\"],\"aggregate\":\"count(*) AS n\",\"join\":{},\"workers\":2}", .reason = "UnsupportedPlanVersion" },
        .{ .body = "{\"operation\":\"prepare_aggregate\",\"plan_version\":1,\"plan\":{},\"inputs\":[\"missing\"]}", .reason = "ConflictingPlanFields" },
        .{ .body = "{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"inputs\":[\"missing\"],\"partial\":{}}", .reason = "ConflictingPlanFields" },
    };
    for (bad) |item| {
        const response = try zpq.engine.fanout.parse(scratch, try client.transport().invoke(client.transport().ctx, scratch, 0, item.body));
        try std.testing.expectEqualStrings(item.reason, (try get(response, "reason")).string);
    }
    const legacy = try zpq.engine.fanout.parse(scratch, try client.transport().invoke(client.transport().ctx, scratch, 0, "{\"inputs\":[\"" ++ full ++ "\"],\"aggregate\":\"count(*) AS n\"}"));
    const null_fields = try zpq.engine.fanout.parse(scratch, try client.transport().invoke(client.transport().ctx, scratch, 0, "{\"inputs\":[\"" ++ full ++ "\"],\"aggregate\":\"count(*) AS n\",\"operation\":null,\"plan\":null,\"plan_version\":null}"));
    try std.testing.expect(same(try get(legacy, "agg"), try get(null_fields, "agg")));
    // A worker process advertises both plan versions, and reads a version 2 plan far deeper than any stack could recurse
    // over: it decodes it whole and the binder refuses it by its own depth limit's name.
    const caps = try zpq.engine.fanout.parse(scratch, try client.transport().invoke(client.transport().ctx, scratch, 0, "{\"operation\":\"capabilities\"}"));
    const advertised = (try get(caps, "structured_plan_versions")).array.items;
    try std.testing.expectEqual(@as(usize, 2), advertised.len);
    try std.testing.expectEqualStrings("1", advertised[0].number_string);
    try std.testing.expectEqualStrings("2", advertised[1].number_string);
    var chain: std.ArrayList(u8) = .empty;
    try chain.appendSlice(scratch, "{\"inputs\":[\"" ++ full ++ "\"],\"plan_version\":2,\"plan\":{\"aggregate\":true,\"nodes\":[[\"col\",\"n\"]");
    const links = 5000;
    for (0..links) |k| try chain.print(scratch, ",[\"num\",\"1\",false],[\"bin\",\"add\",{d},{d}]", .{ if (k == 0) 0 else 2 * k, 1 + 2 * k });
    try chain.print(scratch, "],\"calls\":[{{\"func\":\"sum\",\"arg\":{d},\"alias\":\"a\"}}]}}}}", .{2 * links});
    const chained = try zpq.engine.fanout.parse(scratch, try client.transport().invoke(client.transport().ctx, scratch, 0, chain.items));
    try std.testing.expectEqualStrings("ExpressionTooDeep", (try get(chained, "reason")).string);
    var deep: std.ArrayList(u8) = .empty;
    try deep.appendSlice(scratch, "{\"inputs\":[\"missing\"],\"plan_version\":1,\"plan\":");
    try deep.appendNTimes(scratch, '[', 512);
    try deep.appendSlice(scratch, "null");
    try deep.appendNTimes(scratch, ']', 512);
    try deep.append(scratch, '}');
    const response = try zpq.engine.fanout.parse(scratch, try client.transport().invoke(client.transport().ctx, scratch, 0, deep.items));
    try std.testing.expectEqualStrings("PlanTooDeep", (try get(response, "reason")).string);
}

test "fanout joins: bounded replicated S3 dimensions, inner left semi anti, generation disagreement" {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    try std.Io.Dir.cwd().createDirPath(io, "zig-out");
    const fact = try zpq.test_scratch.filePath(scratch, "zig-out/fanout-join-fact.parquet");
    const dim = try zpq.test_scratch.filePath(scratch, "zig-out/fanout-join-dimension.parquet");
    defer std.Io.Dir.cwd().deleteFile(io, fact) catch {};
    defer std.Io.Dir.cwd().deleteFile(io, dim) catch {};
    _ = try duckdb(scratch, try std.mem.concat(scratch, u8, &.{ "COPY (SELECT i::BIGINT AS id, CASE WHEN i%64=0 THEN NULL ELSE (i%4)::BIGINT END AS fk, i::BIGINT AS amount FROM range(8192) t(i)) TO '", fact, "' (FORMAT parquet, ROW_GROUP_SIZE 2048); COPY (SELECT k::BIGINT AS dim_key, 'r'||k AS region FROM range(3) t(k)) TO '", dim, "' (FORMAT parquet);" }));
    const fact_bytes = try fake.paddedParquet(scratch, fact, 2 << 20);
    const dim_bytes = try std.Io.Dir.cwd().readFileAlloc(io, dim, scratch, .limited(64 << 20));
    var store: fake.FakeS3 = undefined;
    try store.startPair(fact_bytes, dim_bytes, 0);
    defer store.deinit();
    var fixture: Fixture = undefined;
    try fixture.startS3(scratch, &store);
    defer fixture.stop();
    var client = fixture.client();
    for ([_][]const u8{ "inner", "left", "semi", "anti" }) |kind| {
        const simple = std.mem.eql(u8, kind, "semi") or std.mem.eql(u8, kind, "anti");
        const req = try zpq.engine.fanout.parse(scratch, try std.json.Stringify.valueAlloc(scratch, .{
            .inputs = &.{"s3://test/fact.parquet"},
            .join_strategy = "replicated",
            .aggregate = "count(*) AS c, sum(amount) AS s, avg(amount) AS a",
            .group_by = if (simple) "fk" else "region",
            .join = .{ .kind = kind, .fk = "fk", .build = .{
                .path = "s3://test/dimension.parquet",
                .key = "dim_key",
                .columns = if (simple) @as([]const []const u8, &.{}) else @as([]const []const u8, &.{"region"}),
            } },
        }, .{}));
        const parts = try zpq.engine.fanout.split(scratch, &.{4}, null, 1);
        const probe = try zpq.engine.fanout.parse(scratch, try client.transport().invoke(client.transport().ctx, scratch, 0, try zpq.engine.fanout.partialPayload(scratch, req, parts[0])));
        if (probe.object.get("error") != null) {
            std.debug.print("join {s} worker: {s}\n", .{ kind, try std.json.Stringify.valueAlloc(scratch, probe, .{}) });
            return error.WorkerJoinFailed;
        }
        const out = try throughHandler(&fixture, scratch, .empty, req, .today);
        for ((try get(out, "worker_stats")).array.items) |stat| {
            const pool = try get(stat, "pool");
            try std.testing.expect(try numeric(try get(pool, "get_requests")) > 0);
            try std.testing.expect(try numeric(try get(pool, "bytes_fetched")) > 0);
            try std.testing.expectEqual(@as(f64, 0), try numeric(try get(pool, "head_requests")));
            try std.testing.expectEqual(@as(f64, 0), try numeric(try get(pool, "tls_handshake_ms_sum")));
            try std.testing.expect(try numeric(try get(pool, "ttfb_ms_max")) > 0);
            try std.testing.expect(try numeric(try get(pool, "ttfb_ms_sum")) >= try numeric(try get(pool, "ttfb_ms_max")));
        }
        const sql = if (std.mem.eql(u8, kind, "anti"))
            try std.fmt.allocPrint(scratch, "SELECT fk, count(*) AS c, sum(amount) AS s, avg(amount) AS a FROM read_parquet('{s}') WHERE fk NOT IN (SELECT dim_key FROM read_parquet('{s}')) GROUP BY ALL;", .{ fact, dim })
        else
            try std.fmt.allocPrint(scratch, "SELECT {s}, count(*) AS c, sum(amount) AS s, avg(amount) AS a FROM read_parquet('{s}') f {s} JOIN read_parquet('{s}') d ON f.fk=d.dim_key GROUP BY ALL;", .{ if (simple) "fk" else "region", fact, kind, dim });
        try std.testing.expect(same(try get(out, "agg"), try zpq.engine.fanout.parse(scratch, try duckdb(scratch, sql))));
        if (!simple) {
            var filtered = req;
            filtered.object = try req.object.clone(scratch);
            try filtered.object.put(scratch, "filter", .{ .string = "region = 'r1'" });
            const filtered_out = try zpq.engine.fanout.run(scratch, a, client.transport(), filtered, .{ .workers = 4, .concurrency = 4 });
            const filtered_sql = try std.fmt.allocPrint(scratch, "SELECT region,count(*) AS c,sum(amount) AS s,avg(amount) AS a FROM read_parquet('{s}') f {s} JOIN read_parquet('{s}') d ON f.fk=d.dim_key WHERE region='r1' GROUP BY ALL;", .{ fact, kind, dim });
            try std.testing.expect(same(try get(filtered_out, "agg"), try zpq.engine.fanout.parse(scratch, try duckdb(scratch, filtered_sql))));
        }
        if (std.mem.eql(u8, kind, "inner")) {
            var automatic = req;
            automatic.object = try req.object.clone(scratch);
            _ = automatic.object.swapRemove("join_strategy");
            const automatic_out = try zpq.engine.fanout.run(scratch, a, client.transport(), automatic, .{ .workers = 3, .concurrency = 3 });
            try std.testing.expectEqualStrings("partial", (try get(automatic_out, "protocol")).string);
            try std.testing.expect(same(try get(automatic_out, "agg"), try get(out, "agg")));
            try automatic.object.put(scratch, "join_strategy", .{ .string = "aligned" });
            try std.testing.expectError(error.AlignedJoinMissingStats, zpq.engine.fanout.run(scratch, a, client.transport(), automatic, .{ .workers = 3 }));
            var compact = req;
            compact.object = try req.object.clone(scratch);
            try compact.object.put(scratch, "aggregate", .{ .string = "count(*) AS c, sum(amount) AS s" });
            var twice = std.json.Array.init(scratch);
            try twice.append(.{ .string = "s3://test/fact.parquet" });
            try twice.append(.{ .string = "s3://test/fact.parquet" });
            try compact.object.put(scratch, "inputs", .{ .array = twice });
            const compact_out = try zpq.engine.fanout.run(scratch, a, client.transport(), compact, .{ .workers = 3, .concurrency = 3, .counts = &.{ 4, 4 } });
            try std.testing.expectEqual((try get(out, "agg")).array.items.len, (try get(compact_out, "agg")).array.items.len);
            for ((try get(compact_out, "agg")).array.items) |row| {
                const key = try get(row, "region");
                var matched = false;
                for ((try get(out, "agg")).array.items) |original| {
                    if (same(key, try get(original, "region"))) {
                        try std.testing.expectEqual(2 * try numeric(try get(original, "c")), try numeric(try get(row, "c")));
                        try std.testing.expectEqual(2 * try numeric(try get(original, "s")), try numeric(try get(row, "s")));
                        matched = true;
                    }
                }
                try std.testing.expect(matched);
            }
            var star = req;
            star.object = try req.object.clone(scratch);
            var star_join = try get(req, "join");
            star_join.object = try star_join.object.clone(scratch);
            var star_build = try get(star_join, "build");
            star_build.object = try star_build.object.clone(scratch);
            try star_build.object.put(scratch, "columns", .{ .array = std.json.Array.init(scratch) });
            try star_join.object.put(scratch, "build", star_build);
            try star_join.object.put(scratch, "dims", try zpq.engine.fanout.parse(scratch, "[{\"fk\":\"fk\",\"build\":{\"path\":\"s3://test/dimension.parquet\",\"key\":\"dim_key\",\"columns\":[\"region\"]}}]"));
            try star.object.put(scratch, "join", star_join);
            const star_out = try zpq.engine.fanout.run(scratch, a, client.transport(), star, .{ .workers = 4, .concurrency = 4 });
            try std.testing.expect(same(try get(out, "agg"), try get(star_out, "agg")));
            var tiny = req;
            tiny.object = try req.object.clone(scratch);
            try tiny.object.put(scratch, "max_memory", .{ .integer = 32 * 1024 });
            const tiny_probe = try zpq.engine.fanout.parse(scratch, try client.transport().invoke(client.transport().ctx, scratch, 0, try zpq.engine.fanout.partialPayload(scratch, tiny, parts[0])));
            if (!std.mem.eql(u8, (try get(tiny_probe, "reason")).string, "JoinBuildExceedsBudget")) {
                std.debug.print("replica budget refusal: {s}\n", .{try std.json.Stringify.valueAlloc(scratch, tiny_probe, .{})});
                return error.UnexpectedReplicaBudgetRefusal;
            }
            try std.testing.expectError(error.JoinBuildExceedsBudget, zpq.engine.fanout.run(scratch, a, client.transport(), tiny, .{ .workers = 1, .concurrency = 1 }));
            store.changing_dimension.store(true, .release);
            const changed = zpq.engine.fanout.run(scratch, a, client.transport(), req, .{ .workers = 4, .concurrency = 4 });
            store.changing_dimension.store(false, .release);
            try std.testing.expectError(error.InputChanged, changed);
        }
    }
    const dim_null = try zpq.test_scratch.filePath(scratch, "zig-out/fanout-join-dimension-null.parquet");
    defer std.Io.Dir.cwd().deleteFile(io, dim_null) catch {};
    _ = try duckdb(scratch, try std.mem.concat(scratch, u8, &.{ "COPY (SELECT k::BIGINT AS dim_key FROM range(3) t(k) UNION ALL SELECT NULL::BIGINT) TO '", dim_null, "' (FORMAT parquet);" }));
    var null_store: fake.FakeS3 = undefined;
    try null_store.startPair(fact_bytes, try std.Io.Dir.cwd().readFileAlloc(io, dim_null, scratch, .limited(64 << 20)), 0);
    defer null_store.deinit();
    var null_fixture: Fixture = undefined;
    try null_fixture.startS3(scratch, &null_store);
    defer null_fixture.stop();
    var null_client = null_fixture.client();
    const null_req = try zpq.engine.fanout.parse(scratch, "{\"inputs\":[\"s3://test/fact.parquet\"],\"aggregate\":\"count(*) AS n\",\"group_by\":\"fk\",\"join\":{\"kind\":\"anti\",\"fk\":\"fk\",\"build\":{\"path\":\"s3://test/dimension.parquet\",\"key\":\"dim_key\"}}}");
    const null_out = try zpq.engine.fanout.run(scratch, a, null_client.transport(), null_req, .{ .workers = 4, .concurrency = 4 });
    try std.testing.expectEqual(0, (try get(null_out, "agg")).array.items.len);
    const null_reference = try zpq.engine.fanout.parse(scratch, try duckdb(scratch, try std.mem.concat(scratch, u8, &.{ "SELECT count(*) AS n FROM read_parquet('", fact, "') WHERE fk NOT IN (SELECT dim_key FROM read_parquet('", dim_null, "'));" })));
    try std.testing.expectEqual(@as(f64, 0), try numeric(try get(null_reference.array.items[0], "n")));
}

test "named fanout compares successful worker snapshots, including long and empty ETags" {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const bytes = try fake.paddedParquet(scratch, full, 2 << 20);
    // Both workers read stable responses for the same path; only the coordinator can detect the disagreement.
    const tag: [200]u8 = @splat('x');
    var tagged: fake.FakeS3 = undefined;
    try tagged.startTagged(bytes, &tag);
    defer tagged.deinit();
    var untagged: fake.FakeS3 = undefined;
    try untagged.startTagged(bytes, "");
    defer untagged.deinit();
    var tagged_fixture: Fixture = undefined;
    try tagged_fixture.startS3(scratch, &tagged);
    defer tagged_fixture.stop();
    var untagged_fixture: Fixture = undefined;
    try untagged_fixture.startS3(scratch, &untagged);
    defer untagged_fixture.stop();
    const path = "s3://test/fact.parquet";
    const event = try zpq.engine.fanout.parse(scratch, "{\"inputs\":[\"" ++ path ++ "\"],\"aggregate\":\"sum(n) AS total\"}");
    var first = tagged_fixture.client();
    var second = untagged_fixture.client();
    const tagged_result = try coordinate(scratch, &first, event, .{ .workers = 2 });
    try std.testing.expectError(error.InexactSourceVersion, coordinate(scratch, &second, event, .{ .workers = 2 }));
    var buffer: [512]u8 = undefined;
    const reason = second.pool.errorMessage(io, error.InexactSourceVersion, &buffer);
    for ([_][]const u8{ path, "exact version", "--workers 1" }) |part| try std.testing.expect(std.mem.indexOf(u8, reason, part) != null);
    const untagged_result = try coordinate(scratch, &second, event, .{ .workers = 1 });
    try std.testing.expect(same(try get(tagged_result, "agg"), try get(untagged_result, "agg")));

    const pool = try get(try get(tagged_result, "worker_totals"), "pool");
    for ([_][]const u8{ "get_requests", "head_requests", "bytes_fetched", "retries" }) |field| {
        var sum: f64 = 0;
        for ((try get(tagged_result, "worker_stats")).array.items) |stat| {
            sum += try numeric(try get(try get(stat, "pool"), field));
        }
        try std.testing.expectEqual(sum, try numeric(try get(pool, field)));
    }
    try std.testing.expect(try numeric(try get(pool, "get_requests")) > 0);

    const endpoints = [_]zpq.io.invoke.Endpoint{ tagged_fixture.endpoints[0], untagged_fixture.endpoints[0] };
    first.endpoints = &endpoints;
    try std.testing.expectError(error.SourceChanged, coordinate(scratch, &first, event, .{ .workers = 2 }));
    try std.testing.expectEqualStrings(path, first.pool.changed_input.get());
}

test "fanout aligned joins: boundaries, both sides split, oversized source, small dimensions and snapshot refusal" {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    try std.Io.Dir.cwd().createDirPath(io, "zig-out");
    const fact = try zpq.test_scratch.filePath(scratch, "zig-out/fanout-aligned-fact.parquet");
    const dim = try zpq.test_scratch.filePath(scratch, "zig-out/fanout-aligned-build.parquet");
    defer std.Io.Dir.cwd().deleteFile(io, fact) catch {};
    defer std.Io.Dir.cwd().deleteFile(io, dim) catch {};
    _ = try duckdb(scratch, try std.mem.concat(scratch, u8, &.{ "COPY (SELECT (i//3-4096)::BIGINT AS fk, i::BIGINT AS amount FROM range(24576) t(i)) TO '", fact, "' (FORMAT parquet, ROW_GROUP_SIZE 2048); COPY (SELECT (k-4096)::BIGINT AS dim_key, 'r'||(k%3) AS bucket FROM range(8192) t(k) WHERE k%5<>0) TO '", dim, "' (FORMAT parquet, ROW_GROUP_SIZE 2048);" }));
    const fact_bytes = try fake.paddedParquet(scratch, fact, 2 << 20);
    const dimension = try fake.paddedParquet(scratch, dim, (64 << 20) + 4096);
    const small = try std.Io.Dir.cwd().readFileAlloc(io, dim, scratch, .limited(1 << 20));
    var store: fake.FakeS3 = undefined;
    try store.startTriple(fact_bytes, dimension, small, 0);
    defer store.deinit();
    var fixture: Fixture = undefined;
    try fixture.startS3(scratch, &store);
    defer fixture.stop();
    var client = fixture.client();
    for ([_][]const u8{ "inner", "left", "semi", "anti" }) |kind| {
        const simple = std.mem.eql(u8, kind, "semi") or std.mem.eql(u8, kind, "anti");
        const req = try zpq.engine.fanout.parse(scratch, try std.json.Stringify.valueAlloc(scratch, .{
            .inputs = &.{"s3://test/fact.parquet"},
            .join_strategy = "aligned",
            .aggregate = "count(*) AS c, sum(amount) AS s, avg(amount) AS a",
            .group_by = if (simple) "fk" else "bucket",
            .join = .{ .kind = kind, .fk = "fk", .build = .{ .path = "s3://test/dimension.parquet", .key = "dim_key", .columns = if (simple) @as([]const []const u8, &.{}) else @as([]const []const u8, &.{"bucket"}) } },
        }, .{}));
        const sql = if (std.mem.eql(u8, kind, "anti"))
            try std.fmt.allocPrint(scratch, "SELECT fk,count(*) AS c,sum(amount) AS s,avg(amount) AS a FROM '{s}' WHERE fk NOT IN (SELECT dim_key FROM '{s}') GROUP BY ALL", .{ fact, dim })
        else
            try std.fmt.allocPrint(scratch, "SELECT {s},count(*) AS c,sum(amount) AS s,avg(amount) AS a FROM '{s}' f {s} JOIN '{s}' d ON f.fk=d.dim_key GROUP BY ALL", .{ if (simple) "fk" else "bucket", fact, kind, dim });
        const reference = try duckdb(scratch, sql);
        const expected = try zpq.engine.fanout.parse(scratch, reference);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const out = try zpq.engine.fanout.run(scratch, a, client.transport(), req, .{ .workers = workers, .concurrency = 4, .counts = &.{1} });
            try std.testing.expectEqualStrings("aligned", (try get(out, "protocol")).string);
            if (!same(try get(out, "agg"), expected)) {
                std.debug.print("aligned {s} N{d}: {s}\nexpected: {s}\n", .{ kind, workers, try std.json.Stringify.valueAlloc(scratch, out, .{}), reference });
                return error.AlignedAnswerMismatch;
            }
        }
        if (std.mem.eql(u8, kind, "inner")) {
            var automatic = req;
            automatic.object = try req.object.clone(scratch);
            _ = automatic.object.swapRemove("join_strategy");
            // Its preparation gets this too, but only the workers write something there.
            try automatic.object.put(scratch, "profile_url", .{ .string = "s3://test/trace.json" });
            const auto_out = try zpq.engine.fanout.run(scratch, a, client.transport(), automatic, .{ .workers = 3 });
            try std.testing.expectEqualStrings("aligned", (try get(auto_out, "protocol")).string);
            try std.testing.expect(same(try get(auto_out, "agg"), expected));
            try std.testing.expectEqual((try get(auto_out, "worker_stats")).array.items.len, store.written.load(.monotonic));
            var star = req;
            star.object = try req.object.clone(scratch);
            var joined = try get(req, "join");
            joined.object = try joined.object.clone(scratch);
            try joined.object.put(scratch, "dims", try zpq.engine.fanout.parse(scratch, "[{\"fk\":\"fk\",\"build\":{\"path\":\"s3://test/small.parquet\",\"key\":\"dim_key\",\"columns\":[]}}]"));
            try star.object.put(scratch, "join", joined);
            const star_out = try zpq.engine.fanout.run(scratch, a, client.transport(), star, .{ .workers = 3 });
            try std.testing.expect(same(try get(star_out, "agg"), expected));
            store.change_on_match.store(true, .release);
            const changed = zpq.engine.fanout.run(scratch, a, client.transport(), req, .{ .workers = 3 });
            store.change_on_match.store(false, .release);
            try std.testing.expectError(error.InputChanged, changed);
            var replica = req;
            replica.object = try req.object.clone(scratch);
            try replica.object.put(scratch, "join_strategy", .{ .string = "replicated" });
            const replica_out = try zpq.engine.fanout.run(scratch, a, client.transport(), replica, .{ .workers = 1 });
            try std.testing.expect(same(try get(replica_out, "agg"), expected));
        }
    }
    try std.testing.expect(store.matched_requests.load(.acquire) > 0);
}

test "fanout fixture: CLI joins S3 and local tables and an S3 glob" {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const fact = try zpq.test_scratch.filePath(scratch, "zig-out/wp3-fact.parquet");
    const dim = try zpq.test_scratch.filePath(scratch, "zig-out/wp3-dim.parquet");
    defer std.Io.Dir.cwd().deleteFile(io, fact) catch {};
    defer std.Io.Dir.cwd().deleteFile(io, dim) catch {};
    _ = try duckdb(scratch, try std.fmt.allocPrint(scratch, "COPY (SELECT i::BIGINT AS id, (i%3)::BIGINT AS fk FROM range(100) t(i)) TO '{s}' (FORMAT PARQUET); COPY (SELECT i::BIGINT AS pk FROM range(3) t(i)) TO '{s}' (FORMAT PARQUET);", .{ fact, dim }));
    const fact_bytes = try std.Io.Dir.cwd().readFileAlloc(io, fact, scratch, .limited(64 << 20));
    const dim_bytes = try std.Io.Dir.cwd().readFileAlloc(io, dim, scratch, .limited(64 << 20));
    var store: fake.FakeS3 = undefined;
    try store.startPair(fact_bytes, dim_bytes, 0);
    defer store.deinit();
    var env_map: std.process.Environ.Map = .{ .allocator = scratch, .array_hash_map = .empty };
    defer env_map.deinit();
    try env_map.put("S3_ENDPOINT_URL", try std.fmt.allocPrint(scratch, "http://127.0.0.1:{d}", .{store.port}));
    try env_map.put("S3_ACCESS_KEY_ID", "fake");
    try env_map.put("S3_SECRET_ACCESS_KEY", "fake");
    try env_map.put("S3_REGION", "us-east-1");
    try env_map.put("PATH", "/usr/bin:/bin");
    const expected_sql = try std.fmt.allocPrint(scratch, "SELECT count(*) AS n, sum(f.id) AS s FROM '{s}' f JOIN '{s}' d ON f.fk=d.pk", .{ fact, dim });
    const expected = (try zpq.engine.fanout.parse(scratch, try duckdb(scratch, expected_sql))).array.items[0];
    for ([_][]const u8{ "s3://test/fact.parquet", fact, "s3://test/fact*.parquet" }) |probe| {
        const sql = try std.fmt.allocPrint(scratch, "SELECT count(*) AS n, sum(f.id) AS s FROM '{s}' f JOIN 's3://test/dimension.parquet' d ON f.fk=d.pk", .{probe});
        const result = try std.process.run(scratch, io, .{ .argv = &.{ opts.cli_bin, "query", "--query", sql }, .environ_map = &env_map });
        if (result.term != .exited or result.term.exited != 0) {
            std.debug.print("CLI join: {s}\n", .{result.stderr});
            return error.CliFailed;
        }
        if (!same(try zpq.engine.fanout.parse(scratch, result.stdout), expected)) {
            std.debug.print("probe {s}: expected {s}; got {s}\n", .{ probe, try std.json.Stringify.valueAlloc(scratch, expected, .{}), result.stdout });
            return error.AnswerMismatch;
        }
    }
}

test "fanout fixture: CLI reads a column stored as two types from S3, or from S3 and a local file" {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    try std.Io.Dir.cwd().createDirPath(io, "zig-out");
    // The narrow file's rows lie apart from the wide one's, so bounds read as the other type would prune them.
    const pairs = [_]struct { types: [2][]const u8, values: [2][]const u8, filters: []const []const u8 = &.{} }{
        .{
            .types = .{ "INTEGER", "BIGINT" },
            .values = .{ "i - 9000", "5000000000 + i" },
            .filters = &.{ "h < -8000", "h = -7", "h >= 5000000100", "h IN (-7, 5000000007)" },
        },
        .{
            .types = .{ "UINTEGER", "INTEGER" },
            .values = .{ "4294967295 - i", "i - 9000" },
            .filters = &.{ "h < -8000", "h = 4294967290", "h > 4294960000", "h IN (-7, 4294967290)" },
        },
        .{
            .types = .{ "FLOAT", "DOUBLE" },
            .values = .{ "i + 0.5", "0.25 - i" },
            .filters = &.{ "h < -8000", "h = 7.5", "h > 8000", "h IN (7.5, -6.75)" },
        },
        .{ .types = .{ "TIMESTAMP_MS", "TIMESTAMP" }, .values = @splat("make_timestamp(i * 1000)") },
    };
    for (pairs, 0..) |pair, p| for ([_][2]usize{ .{ 0, 1 }, .{ 1, 0 } }) |order| {
        var local: [2][]const u8 = undefined;
        var bytes: [2][]const u8 = undefined;
        for (order, &local, &bytes, 0..) |t, *path, *object, f| {
            const name = try std.fmt.allocPrint(scratch, "zig-out/s3-types-{d}{d}{d}.parquet", .{ p, order[0], f });
            path.* = try zpq.test_scratch.filePath(scratch, name);
            _ = try duckdb(scratch, try std.fmt.allocPrint(scratch,
                \\COPY (SELECT ({s})::{s} AS h FROM range(8192) t(i)) TO '{s}' (FORMAT PARQUET, ROW_GROUP_SIZE 2048);
            , .{ pair.values[t], pair.types[t], path.* }));
            object.* = try fake.paddedParquet(scratch, path.*, 2 << 20);
        }
        defer for (local) |path| std.Io.Dir.cwd().deleteFile(io, path) catch {};
        var store: fake.FakeS3 = undefined;
        try store.startPair(bytes[0], bytes[1], 0);
        defer store.deinit();
        var env_map: std.process.Environ.Map = .{ .allocator = scratch, .array_hash_map = .empty };
        defer env_map.deinit();
        try env_map.put("S3_ENDPOINT_URL", try std.fmt.allocPrint(scratch, "http://127.0.0.1:{d}", .{store.port}));
        try env_map.put("S3_ACCESS_KEY_ID", "fake");
        try env_map.put("S3_SECRET_ACCESS_KEY", "fake");
        try env_map.put("S3_REGION", "us-east-1");
        try env_map.put("PATH", "/usr/bin:/bin");
        const remote = [2][]const u8{ "s3://test/fact.parquet", "s3://test/dimension.parquet" };
        for ([_][2][]const u8{ remote, .{ remote[0], local[1] }, .{ local[0], remote[1] } }) |inputs| {
            // Fetched up front, then through a window of a row group at a time.
            for ([_][]const u8{ "262144", "1" }) |window| {
                try env_map.put("ZPQ_S3_WINDOW_KIB", window);
                const aggregate = "count(*) AS c, min(h) AS mn, max(h) AS mx, count(DISTINCT h) AS d";
                for (0..pair.filters.len + 1) |i| {
                    const filter = if (i == 0) null else pair.filters[i - 1];
                    var argv: std.ArrayList([]const u8) = .empty;
                    try argv.appendSlice(scratch, &.{ opts.cli_bin, "query", inputs[0], inputs[1] });
                    try argv.appendSlice(scratch, &.{ "--aggregate", aggregate });
                    if (filter) |f| try argv.appendSlice(scratch, &.{ "--filter", f });
                    const result = try std.process.run(scratch, io, .{ .argv = argv.items, .environ_map = &env_map });
                    if (pair.filters.len == 0) {
                        try std.testing.expect(result.term == .exited and result.term.exited != 0);
                        try std.testing.expect(std.mem.indexOf(u8, result.stderr, "column `h` is TIMESTAMP") != null);
                        continue;
                    }
                    const where = if (filter != null) "WHERE " else "";
                    const ref = try duckdb(scratch, try std.fmt.allocPrint(scratch,
                        \\SELECT {s} FROM read_parquet(['{s}','{s}'], union_by_name=true) {s}{s};
                    , .{ aggregate, local[0], local[1], where, filter orelse "" }));
                    const want = (try zpq.engine.fanout.parse(scratch, ref)).array.items[0];
                    if (result.term == .exited and result.term.exited == 0 and
                        same(try zpq.engine.fanout.parse(scratch, result.stdout), want)) continue;
                    std.debug.print("{s} first, {s} then {s}, window {s}, {s}: {s}{s}\n", .{
                        pair.types[order[0]], inputs[0],     inputs[1],     window,
                        filter orelse "all",  result.stdout, result.stderr,
                    });
                    return error.AnswerMismatch;
                }
            }
        }
    };
}

test "fanout fixture: CLI join S3 errors match plain query diagnostics" {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, full, scratch, .limited(64 << 20));
    var store: fake.FakeS3 = undefined;
    try store.start(bytes, 0);
    defer store.deinit();
    var env_map: std.process.Environ.Map = .{ .allocator = scratch, .array_hash_map = .empty };
    defer env_map.deinit();
    try env_map.put("S3_ENDPOINT_URL", try std.fmt.allocPrint(scratch, "http://127.0.0.1:{d}", .{store.port}));
    try env_map.put("S3_ACCESS_KEY_ID", "fake");
    try env_map.put("S3_SECRET_ACCESS_KEY", "incorrect");
    try env_map.put("S3_REGION", "us-east-1");
    try env_map.put("PATH", "/usr/bin:/bin");
    for ([_][]const u8{ "missing.parquet", "bad-auth.parquet" }) |name| {
        const path = try std.fmt.allocPrint(scratch, "s3://test/{s}", .{name});
        const plain = try std.fmt.allocPrint(scratch, "SELECT count(*) FROM '{s}'", .{path});
        const join_sql = try std.fmt.allocPrint(scratch, "SELECT count(*) FROM '{s}' f JOIN '{s}' d ON f.n=d.pk", .{ full, path });
        const single = try std.process.run(scratch, io, .{ .argv = &.{ opts.cli_bin, "query", "--query", plain }, .environ_map = &env_map });
        const joined = try std.process.run(scratch, io, .{ .argv = &.{ opts.cli_bin, "query", "--query", join_sql }, .environ_map = &env_map });
        try std.testing.expect(single.term == .exited and single.term.exited != 0);
        try std.testing.expect(joined.term == .exited and joined.term.exited != 0);
        try std.testing.expectEqualStrings(single.stderr, joined.stderr);
        try std.testing.expect(std.mem.indexOf(u8, joined.stderr, path) != null);
        try std.testing.expect(std.mem.indexOf(u8, joined.stderr, if (std.mem.eql(u8, name, "missing.parquet")) "NoSuchKey" else "SignatureDoesNotMatch") != null);
        if (std.mem.eql(u8, name, "bad-auth.parquet")) try std.testing.expect(std.mem.indexOf(u8, joined.stderr, "check AWS_ACCESS_KEY_ID") != null);
    }
}

test "fanout workers, one Lambda and the CLI use no page index with scan_all" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, "ci/fixtures/parquet/false_rows.parquet", scratch, .unlimited);
    var store: fake.FakeS3 = undefined;
    try store.start(bytes, 0);
    defer store.deinit();
    const settings = [_][2][]const u8{
        .{ "S3_ENDPOINT_URL", try std.fmt.allocPrint(scratch, "http://127.0.0.1:{d}", .{store.port}) },
        .{ "S3_ACCESS_KEY_ID", "fake" },
        .{ "S3_SECRET_ACCESS_KEY", "fake" },
        .{ "S3_REGION", "us-east-1" },
        .{ "ZPQ_S3_PRECONNECT", "0" },
        // The usual first request would bring this file whole.
        .{ "ZPQ_S3_FOOTER_PROBE", "65536" },
    };
    var fixture: Fixture = undefined;
    try fixture.startWithEnv(&settings);
    defer fixture.stop();
    var client = fixture.client();
    var env_map: std.process.Environ.Map = .{ .allocator = scratch, .array_hash_map = .empty };
    defer env_map.deinit();
    for (settings) |one| try env_map.put(one[0], one[1]);

    // The file has v = 10 * x, but see docs/statistics-trust.md.
    const ways = [_][]const u8{
        "\"sql\":\"SELECT sum(v) AS v FROM 's3://test/{s}' WHERE x = 10000\"",
        "\"inputs\":[\"s3://test/{s}\"],\"aggregate\":\"sum(v) AS v\",\"filter\":\"x = 10000\"",
    };
    for ([_]bool{ false, true }) |scan_all| {
        const wanted = if (scan_all) "100000" else "100010";
        const other = if (scan_all) "100010" else "100000";
        for (ways, 0..) |way, i| for ([_][]const u8{ "fanout", "one" }) |how| {
            // The store has the file under any name. No worker has seen this one, so its index comes with its footer.
            const name = try std.fmt.allocPrint(scratch, "{s}{d}{}.parquet", .{ how, i, scan_all });
            const text = try std.fmt.allocPrint(scratch, "{{{s},\"scan_all\":{}}}", .{ try std.mem.replaceOwned(u8, scratch, way, "{s}", name), scan_all });
            const req = try zpq.engine.fanout.parse(scratch, text);
            const got = try std.json.Stringify.valueAlloc(scratch, if (how.len == 3)
                try alone(scratch, client.transport(), req)
            else
                try get(try coordinate(scratch, &client, req, .{ .workers = 4 }), "agg"), .{});
            errdefer std.debug.print("{s}: {s}\n{s}\n", .{ how, text, got });
            try std.testing.expect(std.mem.indexOf(u8, got, wanted) != null);
            try std.testing.expect(std.mem.indexOf(u8, got, other) == null);
        };
        for ([_][]const []const u8{
            &.{ "--query", "SELECT v FROM 's3://test/cli.parquet' WHERE x = 10000" },
            &.{ "s3://test/cli.parquet", "--select", "v", "--filter", "x = 10000" },
            &.{ "s3://test/cli.parquet", "--aggregate", "sum(v) AS v", "--filter", "x = 10000" },
        }) |words| {
            var argv: std.ArrayList([]const u8) = .empty;
            try argv.appendSlice(scratch, &.{ opts.cli_bin, "query" });
            try argv.appendSlice(scratch, words);
            if (scan_all) try argv.append(scratch, "--scan-all");
            const result = try std.process.run(scratch, io, .{ .argv = argv.items, .environ_map = &env_map });
            errdefer std.debug.print("{s}: {s}{s}\n", .{ words[1], result.stdout, result.stderr });
            try std.testing.expect(result.term == .exited and result.term.exited == 0);
            try std.testing.expectEqualStrings(try std.fmt.allocPrint(scratch, "{{\"v\":{s}}}", .{wanted}), std.mem.trimEnd(u8, result.stdout, "\n"));
        }
    }
}

fn writeFloatParquet(scratch: std.mem.Allocator, path: []const u8, k: []const i64, d: []const f64, f: []const f32) !void {
    const fd = try zpq.local_fs.createFile(path);
    defer zpq.local_fs.close(fd);
    var fd_sink: zpq.engine.write.FdSink = .{ .fd = fd };
    var file = try zpq.core.consumer.AggregateFile.init(scratch, fd_sink.sink());
    defer file.deinit();
    const cols = [_]zpq.core.expr.agg.OutputCol{
        .{ .name = "k", .parquet_type = .INT64, .nullable = false, .col = .{ .i64 = .{ .values = k } } },
        .{ .name = "d", .parquet_type = .DOUBLE, .nullable = false, .col = .{ .f64 = .{ .values = d } } },
        .{ .name = "f", .parquet_type = .FLOAT, .nullable = false, .col = .{ .f32 = .{ .values = f } } },
    };
    try file.append(&cols, k.len, .UNCOMPRESSED, .{}, .{ .workers = 1 });
    _ = try file.finish(&cols);
}

test "fanout parity: non-finite DOUBLE and FLOAT sums, averages, min, max, and overflow across two and three workers" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();

    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", scratch);

    const inf = std.math.inf(f64);
    const nan = std.math.nan(f64);
    const inf32 = std.math.inf(f32);
    const nan32 = std.math.nan(f32);

    // Two-worker files:
    //   k=1: NaN in worker 0 only; k=2: +Inf in worker 0, -Inf in worker 1 (NaN);
    //   k=3: group only in worker 0 (NaN + finite); k=4: group only in worker 1 (-Inf + finite);
    //   k=5: worker 0 overflows DOUBLE sum to Infinity, worker 1 adds -1e308 (stays Infinity);
    //   k=6: finite control.
    const two0 = try std.fmt.allocPrint(scratch, "{s}/two0.parquet", .{dir});
    const two1 = try std.fmt.allocPrint(scratch, "{s}/two1.parquet", .{dir});
    try writeFloatParquet(
        scratch,
        two0,
        &.{ 1, 2, 3, 3, 5, 5, 6 },
        &.{ nan, inf, nan, 5.0, 1e308, 1e308, 1.5 },
        &.{ nan32, inf32, nan32, 5.0, 1e30, 1e30, 1.5 },
    );
    try writeFloatParquet(
        scratch,
        two1,
        &.{ 1, 2, 4, 4, 5, 6 },
        &.{ 2.0, -inf, -inf, 3.0, -1e308, 2.5 },
        &.{ 2.0, -inf32, -inf32, 3.0, -1e30, 2.5 },
    );

    // Three-worker files:
    //   k=1: NaN in worker 1 only; k=2: +Inf in w0, finite in w1, -Inf in w2 (NaN);
    //   k=3: group only in worker 2 (+Inf); k=4: w0 overflows to Infinity, w1/w2 finite.
    const tri0 = try std.fmt.allocPrint(scratch, "{s}/tri0.parquet", .{dir});
    const tri1 = try std.fmt.allocPrint(scratch, "{s}/tri1.parquet", .{dir});
    const tri2 = try std.fmt.allocPrint(scratch, "{s}/tri2.parquet", .{dir});
    try writeFloatParquet(
        scratch,
        tri0,
        &.{ 1, 2, 4, 4 },
        &.{ 1.0, inf, 1e308, 1e308 },
        &.{ 1.0, inf32, 1e30, 1e30 },
    );
    try writeFloatParquet(
        scratch,
        tri1,
        &.{ 1, 2, 4 },
        &.{ nan, 4.0, 1.0 },
        &.{ nan32, 4.0, 1.0 },
    );
    try writeFloatParquet(
        scratch,
        tri2,
        &.{ 1, 2, 3, 4 },
        &.{ 3.0, -inf, inf, -1e308 },
        &.{ 3.0, -inf32, inf32, -1e30 },
    );

    const agg_all = "sum(d) AS sd, avg(d) AS ad, min(d) AS mnd, max(d) AS mxd, sum(f) AS sf, avg(f) AS af, min(f) AS mnf, max(f) AS mxf";
    const RunCase = struct { c: Case, workers: usize };
    const run_cases = [_]RunCase{
        // 2 workers: grouped + ungrouped (NaN-only-in-one, +Inf/-Inf, single-worker group, overflow)
        .{ .c = .{ .inputs = &.{ two0, two1 }, .aggregate = agg_all, .group_by = "k" }, .workers = 2 },
        .{ .c = .{ .inputs = &.{ two0, two1 }, .aggregate = agg_all, .filter = "k = 1" }, .workers = 2 },
        .{ .c = .{ .inputs = &.{ two0, two1 }, .aggregate = agg_all, .filter = "k = 2" }, .workers = 2 },
        .{ .c = .{ .inputs = &.{ two0, two1 }, .aggregate = agg_all, .filter = "k = 3" }, .workers = 2 },
        .{ .c = .{ .inputs = &.{ two0, two1 }, .aggregate = agg_all, .filter = "k = 5" }, .workers = 2 },
        .{ .c = .{ .inputs = &.{ two0, two1 }, .aggregate = agg_all }, .workers = 2 },
        // 3 workers: grouped + ungrouped
        .{ .c = .{ .inputs = &.{ tri0, tri1, tri2 }, .aggregate = agg_all, .group_by = "k" }, .workers = 3 },
        .{ .c = .{ .inputs = &.{ tri0, tri1, tri2 }, .aggregate = agg_all, .filter = "k = 1" }, .workers = 3 },
        .{ .c = .{ .inputs = &.{ tri0, tri1, tri2 }, .aggregate = agg_all, .filter = "k = 2" }, .workers = 3 },
        .{ .c = .{ .inputs = &.{ tri0, tri1, tri2 }, .aggregate = agg_all, .filter = "k = 3" }, .workers = 3 },
        .{ .c = .{ .inputs = &.{ tri0, tri1, tri2 }, .aggregate = agg_all, .filter = "k = 4" }, .workers = 3 },
        .{ .c = .{ .inputs = &.{ tri0, tri1, tri2 }, .aggregate = agg_all }, .workers = 3 },
    };
    for (run_cases) |rc| {
        const req = try request(scratch, rc.c);
        const whole = try alone(scratch, client.transport(), req);
        const out = try coordinate(scratch, &client, req, .{ .workers = rc.workers, .concurrency = 4 });
        const got_agg = try get(out, "agg");
        const whole_agg = try get(whole, "agg");
        if (!same(got_agg, whole_agg)) {
            std.debug.print("non-finite mismatch workers={d} filter={s} group_by={s}\ngot={s}\nwhole={s}\n", .{
                rc.workers,
                rc.c.filter orelse "",
                rc.c.group_by orelse "",
                try std.json.Stringify.valueAlloc(scratch, got_agg, .{}),
                try std.json.Stringify.valueAlloc(scratch, whole_agg, .{}),
            });
            return error.AnswerMismatch;
        }
    }
}

/// The worker processes are reused, as in a warm Lambda. Each share is a separate Invoke.
/// `most`: a query with a join is prepared, which reads the footers, and then no share is smaller than a row group. Any
/// other is split before anybody has read a footer, and has as many shares as it asks for.
fn compareSql(scratch: std.mem.Allocator, fixture: *Fixture, sql: []const u8, widths: []const usize, most: ?usize) !void {
    const single = try std.process.run(scratch, io, .{
        .argv = &.{ opts.cli_bin, "query", "--spine", "--format", "json", "--query", sql },
    });
    if (single.term != .exited or single.term.exited != 0) {
        std.debug.print("single process {s}\n{s}\n", .{ sql, single.stderr });
        return error.CliFailed;
    }
    for (widths) |width| {
        var argv: std.ArrayList([]const u8) = .empty;
        try argv.appendSlice(scratch, &.{
            opts.cli_bin,    "fanout", "--workers", try std.fmt.allocPrint(scratch, "{d}", .{width}),
            "--concurrency", "4",      "--sql",     sql,
        });
        for (fixture.endpoints) |endpoint| {
            try argv.appendSlice(scratch, &.{ "--endpoint", try std.fmt.allocPrint(scratch, "http://{s}", .{endpoint.authority}) });
        }
        const many = try std.process.run(scratch, io, .{ .argv = argv.items });
        if (many.term != .exited or many.term.exited != 0) {
            std.debug.print("{d} shares {s}\n{s}\n", .{ width, sql, many.stderr });
            return error.CliFailed;
        }
        const answer = try zpq.engine.fanout.parse(scratch, many.stdout);
        try std.testing.expectEqual(@as(f64, @floatFromInt(@min(width, most orelse width))), try numeric(try get(answer, "workers")));
        const raw = std.mem.trimEnd(u8, many.stdout, "\n");
        const rows = std.mem.trimEnd(u8, single.stdout, "\n");
        const suffix = try std.mem.concat(scratch, u8, &.{ "\"agg\":", rows, "}" });
        try std.testing.expectStringEndsWith(raw, suffix);
    }
}

test "fanout SQL uses one grouping and runs the rest after all shares arrive" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    const from = " FROM '" ++ grouped ++ "'";
    for ([_][]const u8{
        "WITH g AS (SELECT i%3 AS k, count(*) AS n" ++ from ++ " GROUP BY i%3) " ++
            "SELECT x.k AS kx, y.k AS ky FROM g x JOIN (SELECT k FROM g WHERE k<>2) y " ++
            "ON x.k=y.k AND CAST(CASE WHEN x.k=2 THEN 'bad' ELSE '1' END AS INT)=y.k ORDER BY x.k,y.k",
        "WITH g AS (SELECT i%3 AS k, count(*) AS n" ++ from ++ " GROUP BY i%3) " ++
            "SELECT x.k AS kx, y.k AS ky FROM g x JOIN g y ON x.k=y.k " ++
            "AND CAST(CASE WHEN x.k=2 THEN 'bad' ELSE '1' END AS INT)=y.k WHERE x.k IN (SELECT k FROM g WHERE k<0)",
        "SELECT count(*) AS n, sum(i) AS s, avg(x) AS m" ++ from ++ " WHERE i > 17",
        "SELECT k, sum(i)+1 AS s, count(*) AS n" ++ from ++ " GROUP BY k HAVING count(*)>1 ORDER BY s DESC, k LIMIT 5",
        "SELECT k, row_number() OVER (ORDER BY count(*) DESC,k) AS pos" ++ from ++ " GROUP BY k ORDER BY pos LIMIT 4",
        "SELECT k,count(*) AS n" ++ from ++ " WHERE i > (SELECT min(n) FROM '" ++ full ++ "') GROUP BY k",
        "SELECT k, sum(x) AS sx" ++ from ++ " GROUP BY k LIMIT 0",
        "SELECT count(DISTINCT k) AS n" ++ from,
        "SELECT k, count(*) AS n, sum(i) AS s" ++ from ++ " GROUP BY ROLLUP(k) ORDER BY k",
        "SELECT count(*) AS n, min(i) AS lo, sum(i) AS s" ++ from ++ " WHERE i IS NULL AND i IS NOT NULL",
    }, 0..) |sql, i| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        // The first two are joins, and the file has 24 row groups.
        try compareSql(arena.allocator(), &fixture, sql, &.{ 1, 8, 128 }, if (i < 2) 24 else null);
    }
}

/// The two TPC-H tests read files too large for the repository: a lineitem of 128 row groups and a region.
fn noLineitem() error{SkipZigTest} {
    return zpq.test_skip.skipNeeding(.named_file, "ZPQ_FANOUT_LINEITEM and ZPQ_FANOUT_REGION");
}

test "fanout SQL on local TPC-H lineitem and region" {
    const lineitem = std.testing.environ.getPosix("ZPQ_FANOUT_LINEITEM") orelse return noLineitem();
    const region = std.testing.environ.getPosix("ZPQ_FANOUT_REGION") orelse return error.MissingRegionFixture;
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    for ([_][]const u8{
        "select count(*) as n, sum(l_quantity) as units, avg(l_extendedprice) as price from '@lineitem' where l_discount > 0.03",
        "select l_returnflag, l_linestatus, sum(l_quantity) as qty, count(*) as n from '@lineitem' where l_shipdate < date '1998-09-01' group by l_returnflag, l_linestatus order by l_returnflag, l_linestatus",
        "select l_shipmode, sum(l_quantity) + count(*) as score from '@lineitem' group by l_shipmode having count(*) > 1000 order by score desc, l_shipmode limit 3",
        "select l_shipmode, count(*) as n, row_number() over (order by count(*) desc, l_shipmode) as pos from '@lineitem' group by l_shipmode order by pos limit 4",
        "select l_linenumber, count(*) as n from '@lineitem' where l_linenumber in (select r_regionkey from '@region') group by l_linenumber",
        "select l_returnflag, sum(cast(l_extendedprice as double) * cast(l_discount as double)) as revenue, avg(l_discount) as discount from '@lineitem' group by l_returnflag",
    }) |text| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const fact = try std.mem.replaceOwned(u8, scratch, text, "@lineitem", lineitem);
        const sql = try std.mem.replaceOwned(u8, scratch, fact, "@region", region);
        try compareSql(scratch, &fixture, sql, &.{ 1, 8, 128 }, null);
    }
}

test "fanout SQL joins replicate the small table for inner, left, semi and anti" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    const fact = " FROM '" ++ grouped ++ "' f ";
    const dim = "(SELECT DISTINCT n FROM '" ++ full ++ "') d ON f.i = d.n";
    for ([_][]const u8{
        "SELECT f.k,count(*) AS n" ++ fact ++ "JOIN " ++ dim ++ " GROUP BY f.k ORDER BY f.k",
        "SELECT f.k,count(d.n) AS n" ++ fact ++ "LEFT JOIN " ++ dim ++ " GROUP BY f.k ORDER BY f.k",
        "SELECT f.k,count(*) AS n" ++ fact ++ "WHERE f.i IN (SELECT n FROM '" ++ full ++ "') GROUP BY f.k ORDER BY f.k",
        "SELECT f.k,count(*) AS n" ++ fact ++ "WHERE f.i NOT IN (SELECT n FROM '" ++ full ++ "') GROUP BY f.k ORDER BY f.k",
    }) |sql| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        try compareSql(arena.allocator(), &fixture, sql, &.{ 1, 8 }, 24);
    }
}

test "fanout SQL makes groups of different values from what the shares sent, for one table and for joins" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    const one = " FROM '" ++ grouped ++ "' f ";
    const dim = "(SELECT DISTINCT n FROM '" ++ full ++ "') d ON f.i = d.n ";
    for ([_][]const u8{ one, one ++ "JOIN " ++ dim, one ++ "LEFT JOIN " ++ dim }, 0..) |from, i| {
        for ([_][2][]const u8{
            .{ "SELECT f.k, count(DISTINCT f.i) AS n", "GROUP BY f.k ORDER BY f.k" },
            .{ "SELECT f.i, count(DISTINCT f.k) AS n", "GROUP BY f.i ORDER BY n DESC, f.i LIMIT 3" },
            .{ "SELECT f.i, sum(DISTINCT f.i) AS s, avg(DISTINCT f.i) AS m", "GROUP BY f.i ORDER BY f.i" },
            .{ "SELECT f.k, f.i, count(DISTINCT f.i) AS n", "GROUP BY f.k, f.i ORDER BY f.k, f.i" },
            .{ "SELECT f.k, min(f.i) AS lo, max(f.k) AS hi", "GROUP BY f.k ORDER BY f.k" },
            .{ "SELECT f.k, count(*) AS n", "GROUP BY f.k ORDER BY count(*) DESC, f.k LIMIT 2" },
        }) |sql| {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const scratch = arena.allocator();
            const text = try std.mem.concat(scratch, u8, &.{ sql[0], from, sql[1] });
            try compareSql(scratch, &fixture, text, &.{ 1, 8 }, if (i == 0) null else 24);
        }
    }
    // The key or the value comes from the other table, or there are two of those.
    const more = "JOIN (SELECT DISTINCT n AS m FROM '" ++ full ++ "') e ON f.i = e.m ";
    for ([_][]const u8{
        "SELECT d.n, count(DISTINCT f.k) AS c" ++ one ++ "JOIN " ++ dim ++ "GROUP BY d.n ORDER BY d.n",
        "SELECT f.k, count(DISTINCT d.n) AS c, sum(DISTINCT d.n) AS s" ++ one ++ "JOIN " ++ dim ++ "GROUP BY f.k ORDER BY f.k",
        "SELECT f.k, count(DISTINCT f.i) AS c" ++ one ++ "JOIN " ++ dim ++ more ++ "GROUP BY f.k ORDER BY f.k",
    }) |sql| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        try compareSql(arena.allocator(), &fixture, sql, &.{ 1, 8 }, 24);
    }
}

test "fanout refuses a different program before reading any input" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    for ([_][]const u8{ "missing.parquet", "missing-*.parquet" }) |path| {
        const req = try request(scratch, .{ .inputs = &.{path}, .aggregate = "count(*) AS n" });
        try std.testing.expectError(error.OtherProgram, coordinate(scratch, &client, req, .{
            .program = "different",
            .workers = 1,
        }));
    }
}

test "fanout over one table passes over the fields that workers do, and refuses those that ask for something else" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const start = "{\"inputs\":[\"" ++ grouped ++ "\"],\"aggregate\":\"count(*) AS n\"";
    const plain = try coordinate(scratch, &client, try zpq.engine.fanout.parse(scratch, start ++ "}"), .{ .workers = 2 });
    const more = try zpq.engine.fanout.parse(scratch, start ++
        \\,"operation":"query","ordered":true,"profile":false,"workers":3,"no_such_field":[1],"row_groups":null,"columns":null,"output_url":null}
    );
    try std.testing.expect(same(try get(plain, "agg"), try get(try coordinate(scratch, &client, more, .{ .workers = 2 }), "agg")));
    for ([_][]const u8{ "\"row_groups\":[[0,1]]", "\"columns\":[\"id\"]", "\"select\":\"id\"", "\"column_order\":\"n\"", "\"output_url\":\"s3://bkt/out\"", "\"source_snapshots\":{}", "\"alignment\":{}" }) |field| {
        const req = try zpq.engine.fanout.parse(scratch, try std.mem.concat(scratch, u8, &.{ start, ",", field, "}" }));
        try std.testing.expectError(error.UnsupportedFanoutQuery, coordinate(scratch, &client, req, .{ .workers = 2 }));
    }
}

test "fanout says why a worker cannot split the query" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const req = try request(scratch, .{ .inputs = &.{full}, .aggregate = "count(DISTINCT n), sum(x)" });
    try std.testing.expectError(error.CannotSplit, coordinate(scratch, &client, req, .{ .workers = 2 }));
    var buffer: [256]u8 = undefined;
    const detail = client.pool.errorMessage(io, error.CannotSplit, &buffer);
    try std.testing.expect(std.mem.indexOf(u8, detail, "DISTINCT") != null);
}

test "fanout SQL refuses an incompatible or failed last share before writing any answer" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    const Fail = struct {
        fn serve(server: *fake.FakeServer, body: []const u8) void {
            var req = server.acceptRequest(a) catch return;
            req.replyAndClose(a, 200, "", body) catch {};
        }
    };
    const other_version = ": a worker runs another version or build of zpq. " ++
        "Update the Lambda function to the same version as the program.";
    for ([_][2][]const u8{
        .{ "{\"partial_version\":2,\"groups\":\"AAAA\"}", "UnsupportedPartialVersion" ++ other_version },
        // What a 0.6 worker answers.
        .{ "{\"error\":\"bad_json\",\"reason\":\"BadFieldType\",\"field\":\"operation\"}", "UnsupportedPartialVersion" ++ other_version },
        .{ "{\"error\":\"engine\",\"reason\":\"OtherProgram\"}", "OtherProgram" ++ other_version },
        .{ "{\"error\":\"engine\",\"reason\":\"ExceededMemoryBudget\"}", "ExceededMemoryBudget" },
    }) |failure| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        var bad = try fake.FakeServer.start();
        defer bad.deinit();
        const thread = try std.Thread.spawn(.{}, Fail.serve, .{ &bad, failure[0] });
        defer {
            bad.stop();
            thread.join();
        }
        const result = try std.process.run(scratch, io, .{ .argv = &.{
            opts.cli_bin, "fanout",                                                                         "--sql",         "SELECT count(*) AS n FROM '" ++ full ++ "'",
            "--endpoint", try std.fmt.allocPrint(scratch, "http://{s}", .{fixture.endpoints[0].authority}), "--endpoint",    try std.fmt.allocPrint(scratch, "http://127.0.0.1:{d}", .{bad.port}),
            "--workers",  "2",                                                                              "--concurrency", "1",
        } });
        try std.testing.expect(result.term == .exited and result.term.exited != 0);
        try std.testing.expectEqualStrings("", result.stdout);
        try std.testing.expect(std.mem.indexOf(u8, result.stderr, failure[1]) != null);
        if (std.mem.eql(u8, failure[1], "ExceededMemoryBudget")) {
            try std.testing.expect(std.mem.indexOf(u8, result.stderr, "worker needs more memory") != null);
            try std.testing.expect(std.mem.indexOf(u8, result.stderr, "coordinator needs more memory") == null);
        }
    }
}

test "fanout join preparation protects tied arg_min and preserves duplicate matches" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    try std.Io.Dir.cwd().createDirPath(io, "zig-out");
    const left = try zpq.test_scratch.filePath(scratch, "zig-out/fanout-two.parquet");
    const right = try zpq.test_scratch.filePath(scratch, "zig-out/fanout-three.parquet");
    const duplicate = try zpq.test_scratch.filePath(scratch, "zig-out/fanout-duplicates.parquet");
    defer std.Io.Dir.cwd().deleteFile(io, left) catch {};
    defer std.Io.Dir.cwd().deleteFile(io, right) catch {};
    defer std.Io.Dir.cwd().deleteFile(io, duplicate) catch {};
    _ = try duckdb(scratch, try std.fmt.allocPrint(scratch,
        \\COPY (SELECT * FROM (VALUES (1), (2)) s(k)) TO '{s}' (FORMAT parquet);
        \\COPY (SELECT * FROM (VALUES (2,7),(1,7),(3,7)) b(id, score)) TO '{s}' (FORMAT parquet);
        \\COPY (SELECT * FROM (VALUES (1,4),(1,3),(2,9),(2,8)) d(id, v)) TO '{s}' (FORMAT parquet);
    , .{ left, right, duplicate }));
    const text = try std.fmt.allocPrint(scratch, "SELECT arg_min(s.k,b.score) AS a FROM '{s}' s JOIN '{s}' b ON s.k=b.id", .{ left, right });
    const single = try std.process.run(scratch, io, .{
        .argv = &.{ opts.cli_bin, "query", "--spine", "--format", "json", "--query", text },
    });
    try std.testing.expectEqualStrings("[{\"a\":2}]\n", single.stdout);
    const req = try zpq.engine.fanout.parse(scratch, try std.json.Stringify.valueAlloc(scratch, .{ .sql = text }, .{}));
    const tied = try coordinate(scratch, &client, req, .{ .workers = 2 });
    try std.testing.expectEqual(1, try numeric(try get(tied, "preparations")));
    try std.testing.expectEqual(1, try numeric(try get(tied, "rounds")));
    try std.testing.expectEqual(2, try numeric(try get((try get(tied, "agg")).array.items[0], "a")));

    const multi = try std.fmt.allocPrint(scratch,
        \\SELECT arg_min(d.v,b.score) AS a, count(*) AS n
        \\FROM '{s}' f JOIN '{s}' b ON f.n % 3=b.id JOIN '{s}' d ON d.id=b.id
    , .{ full, right, duplicate });
    try compareSql(scratch, &fixture, multi, &.{ 1, 8 }, 8);
}

// The local TPC-H file has 128 row groups and DECIMAL(15,2) measures. DuckDB returns AVG
// as DOUBLE, so ask it for the six places of the result type here.
test "fanout TPC-H aggregate flags and SQL top groups match DuckDB at benchmark widths" {
    const path = std.testing.environ.getPosix("ZPQ_FANOUT_LINEITEM") orelse return noLineitem();
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();
    var meta_arena = std.heap.ArenaAllocator.init(a);
    defer meta_arena.deinit();
    const meta = meta_arena.allocator();
    const info = try duckdb(meta, try std.fmt.allocPrint(meta, "SELECT num_rows, num_row_groups FROM parquet_file_metadata('{s}')", .{path}));
    const footer = (try zpq.engine.fanout.parse(meta, info)).array.items[0];
    const by_status = "l_returnflag, l_linestatus";
    const sums = "sum(l_quantity) AS units, sum(l_extendedprice) AS price, ";
    const status = sums ++ "avg(l_discount) AS disc, count(*) AS n";
    const expected_status = sums ++ "CAST(avg(l_discount) AS DECIMAL(19,6)) AS disc, count(*) AS n";
    const supplier = "count(*) AS n, sum(l_quantity) AS units";
    const inputs = &[_][]const u8{path};
    const Trial = struct {
        ask: Case,
        widths: []const usize,
        order: ?[]const u8 = null,
    };
    for ([_]Trial{
        .{
            .ask = .{ .inputs = inputs, .aggregate = supplier, .filter = "l_quantity > 45" },
            .widths = &.{64},
        },
        .{
            .ask = .{ .inputs = inputs, .aggregate = status, .group_by = by_status },
            .widths = &.{ 8, 64, 128 },
        },
        .{
            .ask = .{ .inputs = inputs, .aggregate = supplier, .group_by = "l_suppkey" },
            .widths = &.{ 8, 64 },
        },
        .{
            .ask = .{ .inputs = inputs, .aggregate = status, .group_by = by_status },
            .widths = &.{64},
            .order = "ORDER BY 3 DESC LIMIT 3",
        },
        .{
            .ask = .{ .inputs = inputs, .aggregate = supplier, .group_by = "l_suppkey" },
            .widths = &.{64},
            .order = "ORDER BY 3 DESC LIMIT 10",
        },
    }, 0..) |trial, number| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        var reference = trial.ask;
        if (std.mem.eql(u8, reference.aggregate, status)) reference.aggregate = expected_status;
        const expected = try oracleWithOrder(scratch, reference, trial.order orelse "");
        const sql = if (trial.order) |order| try std.fmt.allocPrint(
            scratch,
            "SELECT {s}, {s} FROM '{s}' GROUP BY {s} {s}",
            .{ trial.ask.group_by.?, trial.ask.aggregate, path, trial.ask.group_by.?, order },
        ) else null;
        const req = if (sql) |text|
            try zpq.engine.fanout.parse(scratch, try std.json.Stringify.valueAlloc(scratch, .{ .sql = text }, .{}))
        else
            try request(scratch, trial.ask);
        for (trial.widths) |width| {
            errdefer std.debug.print("TPC-H trial {d} width {d}\n", .{ number, width });
            const out = try coordinate(scratch, &client, req, .{ .workers = width, .concurrency = 4 });
            try std.testing.expectEqual(@as(f64, @floatFromInt(width)), try numeric(try get(out, "workers")));
            try std.testing.expectEqual(1, try numeric(try get(out, "rounds")));
            try std.testing.expectEqual(0, try numeric(try get(out, "preparations")));
            const totals = try get(out, "worker_totals");
            try std.testing.expectEqual(try numeric(try get(footer, "num_rows")), try numeric(try get(totals, "rows_in")));
            try std.testing.expectEqual(try numeric(try get(footer, "num_row_groups")), try numeric(try get(totals, "row_groups_in")));
            var longest: f64 = 0;
            for ((try get(out, "worker_stats")).array.items) |stat| longest = @max(longest, try numeric(try get(stat, "total_ms")));
            try std.testing.expectEqual(longest, try numeric(try get(totals, "max_total_ms")));
            for ([_][]const u8{ "get_requests", "head_requests", "bytes_fetched", "retries" }) |field| {
                try std.testing.expectEqual(0, try numeric(try get(try get(totals, "pool"), field)));
            }
            const got = try get(out, "agg");
            if (trial.ask.group_by == null) {
                try std.testing.expect(same(got, expected.array.items[0]));
            } else {
                if (trial.order != null) {
                    try std.testing.expectEqual(expected.array.items.len, got.array.items.len);
                    for (expected.array.items, got.array.items) |one, many| {
                        try std.testing.expectEqual(try numeric(try get(one, "units")), try numeric(try get(many, "units")));
                    }
                }
                if (std.mem.eql(u8, trial.ask.group_by.?, "l_suppkey")) {
                    // The order of ties is the single process's. Compare membership with DuckDB by key.
                    var by_key: std.AutoHashMapUnmanaged(u64, V) = .empty;
                    for (expected.array.items) |row| {
                        try by_key.putNoClobber(scratch, @intFromFloat(try numeric(try get(row, "l_suppkey"))), row);
                    }
                    for (got.array.items) |row| {
                        const key: u64 = @intFromFloat(try numeric(try get(row, "l_suppkey")));
                        const one = by_key.fetchRemove(key) orelse return error.UnexpectedKey;
                        try std.testing.expect(same(row, one.value));
                    }
                    try std.testing.expectEqual(0, by_key.count());
                } else try std.testing.expect(same(got, expected));
            }
        }
        if (sql) |text| try compareSql(scratch, &fixture, text, trial.widths, null);
    }
}

/// A proxy in front of real workers. One request at a time gives a deterministic arrival
/// order. Only the specified messages change, and saved responses are replayed byte for byte.
const Replay = struct {
    const Action = union(enum) {
        pass,
        save,
        replay,
        shorter,
        different_sql,
        damage,
        pin: []const u8,
        edit: struct { field: []const u8, value: []const u8 },
    };

    backend: zpq.io.invoke.Client,
    saved: ?[]u8 = null,
    server: fake.FakeServer = undefined,
    script: []const Action = &.{},
    seen: usize = 0,
    concurrency: usize = 1,
    peak: u32 = 0,
    detail: []const u8 = "",
    failure: ?anyerror = null,

    fn deinit(r: *Replay) void {
        if (r.saved) |bytes| a.free(bytes);
    }

    fn run(r: *Replay, scratch: std.mem.Allocator, req: V, workers: usize, script: []const Action) !V {
        r.server = try .start();
        defer r.server.deinit();
        r.seen = 0;
        r.script = script;
        r.failure = null;
        const url = try std.fmt.allocPrint(scratch, "http://127.0.0.1:{d}", .{r.server.port});
        const endpoint = try zpq.io.invoke.Endpoint.init(scratch, url, "/test");
        var pool: zpq.io.invoke.Pool = undefined;
        try pool.init(a);
        defer pool.deinit();
        var client: zpq.io.invoke.Client = .{ .io = io, .env = .empty, .pool = &pool, .endpoints = &.{endpoint} };
        const thread = try std.Thread.spawn(.{}, serve, .{ r, &pool });
        const result = coordinate(scratch, &client, req, .{ .concurrency = r.concurrency, .workers = workers });
        r.server.stop();
        thread.join();
        if (r.failure) |err| return err;
        try std.testing.expectEqual(script.len, r.seen);
        return result catch |err| {
            var buffer: [512]u8 = undefined;
            r.detail = try scratch.dupe(u8, pool.errorMessage(io, err, &buffer));
            return err;
        };
    }

    fn serve(r: *Replay, pool: *zpq.io.invoke.Pool) void {
        while (true) {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const scratch = arena.allocator();
            var req = r.server.acceptRequest(scratch) catch return;
            // Count outstanding Invoke calls, including calls queued at the stand-in's socket.
            if (r.concurrency > 1 and r.seen == 0) zpq.clock.sleepNs(100 * std.time.ns_per_ms);
            r.peak = @max(r.peak, pool.slots.running.load(.acquire));
            const i = r.seen;
            r.seen += 1;
            const answer = r.reply(scratch, req.body, if (i < r.script.len) r.script[i] else .pass) catch |err| blk: {
                r.failure = err;
                break :blk "{}";
            };
            req.replyAndClose(scratch, 200, "", answer) catch return;
        }
    }

    fn reply(r: *Replay, scratch: std.mem.Allocator, raw: []const u8, action: Action) ![]const u8 {
        if (action == .replay) return r.saved orelse error.NoSavedAnswer;
        var body = raw;
        if (action == .shorter or action == .different_sql) {
            var msg = try zpq.engine.fanout.parse(scratch, raw);
            if (action == .shorter) {
                const split = try get(msg, "split");
                for ([_][]const u8{ "files", "row_groups" }) |key| if (split.object.getPtr(key)) |items| {
                    items.array.items.len = 1;
                };
                if (msg.object.getPtr("versions")) |items| items.array.items.len = 1;
            } else {
                const text = try get(msg, "sql");
                try msg.object.put(scratch, "sql", .{ .string = try std.mem.concat(scratch, u8, &.{ text.string, " WHERE k > 0" }) });
            }
            body = try std.json.Stringify.valueAlloc(scratch, msg, .{});
        }
        if (action == .pin) {
            const msg = try zpq.engine.fanout.parse(scratch, body);
            const pins = (try get(msg, "versions")).array.items;
            try std.testing.expect(pins.len > 0);
            for (pins) |pin| try std.testing.expectEqualStrings(action.pin, pin.string);
        }
        const tr = r.backend.transport();
        const answer = try tr.invoke(tr.ctx, scratch, r.seen - 1, body);
        switch (action) {
            .save => {
                const copy = try a.dupe(u8, answer);
                if (r.saved) |old| a.free(old);
                r.saved = copy;
            },
            .damage, .edit => {
                var v = try zpq.engine.fanout.parse(scratch, answer);
                if (action == .damage) {
                    const groups = (try get(v, "groups")).string;
                    try v.object.put(scratch, "groups", .{ .string = groups[0 .. groups.len - 4] });
                } else {
                    const edit = action.edit;
                    try v.object.put(scratch, edit.field, try zpq.engine.fanout.parse(scratch, edit.value));
                }
                return std.json.Stringify.valueAlloc(scratch, v, .{});
            },
            else => {},
        }
        return answer;
    }
};

test "fanout replay: a different preparation or share with the same first input" {
    try replayCase(.preparation);
}

test "fanout replay: an earlier result for the same path after replacement" {
    try replayCase(.stale);
}

test "fanout replay: a damaged reply before or after a type disagreement" {
    try replayCase(.damage);
}

fn replayCase(case: enum { preparation, stale, damage }) !void {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var proxy: Replay = .{ .backend = fixture.client() };
    defer proxy.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const s = arena.allocator();
    var tmp = zpq.test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    const one = try std.fs.path.join(s, &.{ tmp.path, "a1.parquet" });
    const two = try std.fs.path.join(s, &.{ tmp.path, "a2.parquet" });
    const three = try std.fs.path.join(s, &.{ tmp.path, "a3.parquet" });
    const glob = try std.fs.path.join(s, &.{ tmp.path, "a1*.parquet" });
    const every = try std.fs.path.join(s, &.{ tmp.path, "a*.parquet" });
    _ = try duckdb(s, try std.fmt.allocPrint(s,
        \\COPY (SELECT 1::INTEGER k FROM range(2000)) TO '{s}' (FORMAT PARQUET);
        \\COPY (SELECT 2::INTEGER k FROM range(3000)) TO '{s}' (FORMAT PARQUET);
    , .{ one, two }));
    const agg = "count(*) AS n, sum(k) AS s";
    if (case == .damage) {
        _ = try duckdb(s, try std.fmt.allocPrint(s, "COPY (SELECT 3::BIGINT k) TO '{s}' (FORMAT PARQUET)", .{three}));
        const more = try request(s, .{ .inputs = &.{ one, three, two }, .aggregate = agg });
        try std.testing.expectError(error.DamagedGroups, proxy.run(s, more, 3, &.{ .pass, .pass, .damage }));
        try std.testing.expectError(error.DamagedGroups, proxy.run(s, more, 3, &.{ .damage, .pass, .pass }));
        return;
    }
    if (case == .stale) {
        const named = try request(s, .{ .inputs = &.{ one, two }, .aggregate = agg });
        const before = try proxy.run(s, named, 2, &.{ .save, .pass });
        try std.testing.expectEqual(8000, try numeric(try get(try get(before, "agg"), "s")));
        _ = try duckdb(s, try std.fmt.allocPrint(s, "COPY (SELECT 2::INTEGER k FROM range(3000)) TO '{s}' (FORMAT PARQUET)", .{one}));
        try std.testing.expectError(error.OtherShare, proxy.run(s, named, 2, &.{ .replay, .pass }));
        const after = try proxy.run(s, named, 2, &.{ .pass, .pass });
        try std.testing.expectEqual(12000, try numeric(try get(try get(after, "agg"), "s")));

        _ = try duckdb(s, try std.fmt.allocPrint(s, "COPY (SELECT 3::BIGINT k) TO '{s}' (FORMAT PARQUET)", .{three}));
        const mixed = try request(s, .{ .inputs = &.{ one, three }, .aggregate = agg });
        try std.testing.expectError(error.OtherShare, proxy.run(s, mixed, 2, &.{ .save, .pass, .pass, .replay, .pass }));
        return;
    }
    const globbed = try request(s, .{ .inputs = &.{ glob, two }, .aggregate = agg });
    const all_files = try request(s, .{ .inputs = &.{every}, .aggregate = agg });
    const sql = try zpq.engine.fanout.parse(s, try std.json.Stringify.valueAlloc(s, .{
        .sql = try std.fmt.allocPrint(s, "SELECT count(*) AS n FROM '{s}'", .{glob}),
    }, .{}));
    try std.testing.expectError(error.InvalidPreparation, proxy.run(s, globbed, 1, &.{.shorter}));
    try std.testing.expectError(error.InvalidPreparation, proxy.run(s, sql, 1, &.{.different_sql}));
    try std.testing.expectError(error.OtherShare, proxy.run(s, globbed, 1, &.{ .pass, .shorter }));
    for ([_][2][]const u8{
        .{ "inputs", "[\"another\"]" },     .{ "split", "\"another\"" },                                                    .{ "program", "\"other\"" },
        .{ "row_group_counts", "[77,88]" }, .{ "read_bytes", "[4,5]" },                                                     .{ "versions", "[null,null]" },
        .{ "schema", "\"AA==\"" },          .{ "others", "[{\"name\":\"extra\",\"schema\":\"AA==\",\"snapshot\":\"v\"}]" }, .{ "seal", "\"\"" },
        .{ "round", "\"\"" },
    }) |edit| {
        errdefer std.debug.print("modified {s}\n", .{edit[0]});
        try std.testing.expectError(error.InvalidPreparation, proxy.run(s, globbed, 1, &.{.{ .edit = .{ .field = edit[0], .value = edit[1] } }}));
    }
    _ = try proxy.run(s, all_files, 1, &.{ .save, .pass });
    _ = try duckdb(s, try std.fmt.allocPrint(s, "COPY (SELECT 3::BIGINT k) TO '{s}' (FORMAT PARQUET)", .{three}));
    try std.testing.expectError(error.InvalidPreparation, proxy.run(s, all_files, 1, &.{.replay}));
}

test "fanout replay: two shares need an exact version for a common remote path" {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const s = arena.allocator();
    var tmp = zpq.test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    var files: [4][]const u8 = undefined;
    for (&files, 0..) |*bytes, i| {
        const path = try std.fs.path.join(s, &.{ tmp.path, "values.parquet" });
        _ = try duckdb(s, try std.fmt.allocPrint(
            s,
            "COPY (SELECT {d}::{s} AS k FROM range(4096)) TO '{s}' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)",
            .{ @as(u8, switch (i) {
                0 => 1,
                1 => 2,
                else => 6,
            }), if (i == 3) "BIGINT" else "INTEGER", path },
        ));
        bytes.* = try std.Io.Dir.cwd().readFileAlloc(io, path, s, .limited(1 << 20));
    }
    try std.testing.expectEqual(files[0].len, files[1].len);
    const fact = "s3://test/fact.parquet";
    const dim = "s3://test/dimension.parquet";
    const agg = "count(*) AS n, sum(k) AS s";
    const single = try request(s, .{ .inputs = &.{fact}, .aggregate = agg });
    const pair = try request(s, .{ .inputs = &.{ fact, dim }, .aggregate = agg });
    for ([_]@FieldType(fake.FakeS3, "tag_kind"){ .absent, .weak, .strong }) |kind| {
        var first: fake.FakeS3 = undefined;
        try first.startVersioned(files[0], if (kind == .strong) files[3] else files[1], "v1", kind);
        defer first.deinit();
        var second: fake.FakeS3 = undefined;
        try second.startVersioned(files[1], files[1], if (kind == .strong) "v2" else "v1", kind);
        defer second.deinit();
        var left: Fixture = undefined;
        try left.startS3(s, &first);
        defer left.stop();
        var right: Fixture = undefined;
        try right.startS3(s, &second);
        defer right.stop();
        var client = left.client();
        const both = [_]zpq.io.invoke.Endpoint{ left.endpoints[0], right.endpoints[0] };
        client.endpoints = &both;
        const opts2: zpq.fanout.coordinator.Options = .{ .workers = 2, .concurrency = 1 };
        try std.testing.expectError(if (kind == .strong) error.SourceChanged else error.InexactSourceVersion, coordinate(s, &client, single, opts2));
        if (kind != .strong) {
            const apart = try coordinate(s, &client, pair, opts2);
            try std.testing.expectEqual(12288, try numeric(try get(try get(apart, "agg"), "s")));
            const one_worker = try coordinate(s, &client, single, .{ .workers = 1 });
            try std.testing.expectEqual(4096, try numeric(try get(try get(one_worker, "agg"), "s")));
            continue;
        }
        // The first round has INTEGER beside BIGINT. Both files change before the preparation.
        var replacement: fake.FakeS3 = undefined;
        try replacement.startVersioned(files[2], files[3], "v2", .strong);
        defer replacement.deinit();
        var fresh: Fixture = undefined;
        try fresh.startS3(s, &replacement);
        defer fresh.stop();
        const v1 = left.endpoints[0];
        const v2 = fresh.endpoints[0];
        var proxy: Replay = .{ .backend = left.client() };
        defer proxy.deinit();
        proxy.backend.endpoints = &.{ v1, v1, v2, v2, v2 };
        const pin: Replay.Action = .{ .pin = "InYyIg==" }; // base64 of "v2" including the quotes
        const result = try proxy.run(s, pair, 2, &.{ .pass, .pass, .pass, pin, pin });
        try std.testing.expectEqual(49152, try numeric(try get(try get(result, "agg"), "s")));
        try std.testing.expectEqual(2, try numeric(try get(result, "rounds")));
        proxy.backend.endpoints = &.{ v1, v1, v2, v1, v2 };
        try std.testing.expectError(error.SourceChanged, proxy.run(s, pair, 2, &.{ .pass, .pass, .pass, pin, pin }));
    }
}

test "fanout replay: highly compressible groups are limited by decoded memory" {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const s = arena.allocator();
    var tmp = zpq.test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(s, &.{ tmp.path, "long.parquet" });
    _ = try duckdb(s, try std.fmt.allocPrint(s, "COPY (SELECT repeat('a',3000000) s) TO '{s}' (FORMAT PARQUET, COMPRESSION ZSTD)", .{path}));
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var client = fixture.client();
    const text = try std.fmt.allocPrint(s, "SELECT length(max(s)) AS n FROM '{s}'", .{path});
    var req = try zpq.engine.fanout.parse(s, try std.json.Stringify.valueAlloc(s, .{ .sql = text }, .{}));
    for ([_]usize{ 1, 2 }) |width| {
        const got = try coordinate(s, &client, req, .{ .workers = width });
        try std.testing.expectEqual(3000000, try numeric(try get((try get(got, "agg")).array.items[0], "n")));
    }
    try std.testing.expectError(error.ExceededMemoryBudget, coordinateAt(s, &client, req, .{ .workers = 2 }, 2 << 20));
    try req.object.put(s, "max_memory", .{ .integer = 2 << 20 });
    try std.testing.expectError(error.ExceededMemoryBudget, coordinate(s, &client, req, .{ .workers = 2 }));
}

test "fanout queues 200 shares behind at most 64 open calls" {
    var fixture: Fixture = undefined;
    try fixture.start();
    defer fixture.stop();
    var proxy: Replay = .{ .backend = fixture.client(), .concurrency = 256 };
    defer proxy.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const req = try request(scratch, .{ .inputs = &.{full}, .aggregate = "count(*) AS n" });
    const calls: [200]Replay.Action = @splat(.pass);
    const result = try proxy.run(scratch, req, calls.len, &calls);
    try std.testing.expect(proxy.peak > 1 and proxy.peak <= 64);
    try std.testing.expectEqual(200, (try get(result, "worker_stats")).array.items.len);
    try std.testing.expectEqual(1600, try numeric(try get(try get(result, "agg"), "n")));
}

test "fanout names a replica changed since preparation even when both shares see its new version" {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const s = arena.allocator();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, full, s, .limited(1 << 20));
    var first: fake.FakeS3 = undefined;
    try first.startTagged(bytes, "v1");
    defer first.deinit();
    var second: fake.FakeS3 = undefined;
    try second.startTagged(bytes, "v2");
    defer second.deinit();
    var before: Fixture = undefined;
    try before.startS3(s, &first);
    defer before.stop();
    var after: Fixture = undefined;
    try after.startS3(s, &second);
    defer after.stop();
    const dim = "s3://test/dimension.parquet";
    const sql = "SELECT count(*) AS n FROM 'ci/fixtures/parquet/census_topk.parquet' f JOIN '" ++ dim ++ "' d ON f.n = d.n";
    const req = try zpq.engine.fanout.parse(s, try std.json.Stringify.valueAlloc(s, .{ .sql = sql }, .{}));
    var proxy: Replay = .{ .backend = before.client() };
    defer proxy.deinit();
    const v1 = before.endpoints[0];
    const v2 = after.endpoints[0];
    const second_share = after.endpoints[1];
    const script: []const Replay.Action = &.{ .pass, .pass, .pass };
    proxy.backend.endpoints = &.{ v2, v2, second_share };
    _ = try proxy.run(s, req, 2, script);
    for ([_]zpq.io.invoke.Endpoint{ v2, v1 }) |worker| {
        proxy.backend.endpoints = &.{ v1, worker, second_share };
        try std.testing.expectError(error.SourceChanged, proxy.run(s, req, 2, script));
        try std.testing.expectEqualStrings("SourceChanged: '" ++ dim ++ "'", proxy.detail);
    }
}
