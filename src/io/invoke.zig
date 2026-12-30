//! Lambda Invoke over zpq's pooled HTTP/TLS and SigV4, or unsigned local Invoke endpoints.
const std = @import("std");
const ledger = @import("../core/ledger.zig");
const pool_mod = @import("pool.zig");
const http = @import("http.zig");
const s3 = @import("s3.zig");
const tls = @import("tls.zig");
const SigV4 = @import("sigv4.zig").SigV4;
const envValue = @import("../core/system.zig").winEnvValue;
const A = std.mem.Allocator;
const invoke_ms = 15 * 60_000;
const retry = @import("retry.zig");
/// Calls that a query may have open at once.
pub const max_calls = 256;
/// The largest answer that Lambda gives to a call.
const max_reply = 6 << 20;
const max_attempts = 3; // AWS standard retry mode: the initial call plus two retries.
const RetryKind = enum { connect, handshake, transport, throttle, server };
pub const retry_names = [_][]const u8{ "connect_retries", "handshake_retries", "transport_retries", "throttle_retries", "server_retries" };

const HttpFailure = struct {
    index: usize,
    status: u16,
    attempts: usize,
    aws_type: [96]u8 = undefined,
    len: usize = 0,

    fn read(a: A, response: http.Response, index: usize, attempts: usize) HttpFailure {
        var out: HttpFailure = .{ .index = index, .status = response.status, .attempts = attempts };
        var name = response.header("x-amzn-ErrorType") orelse "";
        if (name.len == 0) {
            const body = std.json.parseFromSliceLeaky(std.json.Value, a, response.body[0..@min(response.body.len, 4096)], .{ .parse_numbers = false }) catch return out;
            if (body == .object) for ([_][]const u8{ "__type", "code", "errorType", "Type" }) |key| {
                if (body.object.get(key)) |v| if (v == .string) {
                    name = v.string;
                    break;
                };
            };
        }
        if (std.mem.lastIndexOfScalar(u8, name, '#')) |i| name = name[i + 1 ..];
        // Only the type identifier is diagnostic: never the AWS message, payload, or signed headers.
        for (name) |ch| {
            if (out.len == out.aws_type.len or !(std.ascii.isAlphanumeric(ch) or ch == '_' or ch == '-' or ch == '.')) break;
            out.aws_type[out.len] = ch;
            out.len += 1;
        }
        return out;
    }
};

/// What one query's calls know of each other when Lambda refuses a call for want of a slot (HTTP 429: the account's or
/// the function's concurrency is in use). While others of the query run, a refused call waits for one to end and is not
/// charged an attempt: a query wider than the account allows then takes longer, and does not fail beside its own calls.
const Slots = struct {
    /// One refused call at a time waits and is sent again; those waiting are not `running`. Nothing but time tells a
    /// call Lambda runs from one it is about to refuse, so a wait lasts twice the slowest refusal seen: a call that is
    /// still out then, the one sent last included, has a slot.
    turn: std.Io.Mutex = .init,
    slowest_refusal_ms: std.atomic.Value(u32) = .init(0),
    running: std.atomic.Value(u32) = .init(0),
    /// Calls that were answered, less the refused calls sent in their place. A call whose connection broke is no
    /// answer: one sent on a kept connection that had died says nothing about slots.
    freed: std.atomic.Value(u32) = .init(0),
    /// Refusals since a call was last answered, each with none of the query's calls running.
    refusals: std.atomic.Value(u32) = .init(0),

    fn ended(self: *Slots, io: std.Io, answered: bool, refused: bool, started_ms: u64) void {
        if (refused) _ = self.slowest_refusal_ms.fetchMax(@intCast(@min(tls.deadlineFromNow(0) -| started_ms, invoke_ms)), .monotonic);
        _ = self.running.fetchSub(1, .acq_rel);
        if (!answered) return;
        self.refusals.store(0, .release);
        _ = self.freed.fetchAdd(1, .acq_rel);
        io.futexWake(u32, &self.freed.raw, 1);
    }

    /// Whether a refused call may be sent again, after waiting for one of the query's calls to end, or for a backoff
    /// where none does. False once `max_attempts` in a row were refused with nothing of the query running.
    fn wait(self: *Slots, io: std.Io, deadline: u64) !bool {
        try self.turn.lock(io);
        defer self.turn.unlock(io);
        const refusals = self.refusals.load(.acquire);
        if (refusals + 1 >= max_attempts and self.running.load(.acquire) == 0) return false;
        // AWS's backoff for throttling, from a base of 1000 ms, but never less than half of it.
        const half = @as(u64, 500) << @intCast(@min(refusals, max_attempts - 2));
        const backoff = half + retry.backoffMs(.{ .base_ms = half, .cap_ms = half }, 0);
        const until = @min(deadline, tls.deadlineFromNow(@intCast(@max(backoff, 2 * self.slowest_refusal_ms.load(.monotonic)))));
        while (self.freed.load(.acquire) == 0) {
            const left = Client.remaining(until);
            if (left == 0) {
                if (self.running.load(.acquire) == 0 and self.refusals.fetchAdd(1, .acq_rel) + 1 >= max_attempts) return false;
                break;
            }
            try io.futexWaitTimeout(u32, &self.freed.raw, 0, .{ .duration = .{ .raw = .fromMilliseconds(left), .clock = .awake } });
        } else _ = self.freed.fetchSub(1, .acq_rel);
        return Client.remaining(deadline) != 0;
    }
};

pub const Pool = struct {
    connections: pool_mod.Pool(max_calls) = undefined,
    slots: Slots = .{},
    changed_input: @import("../core/diag.zig").Text = .{},
    coordinator_limit: ?usize = null,
    tcp_memory: ?usize = null,
    /// The calls that the query has open at once.
    calls: usize = 1,
    worker_reason: @import("../core/diag.zig").Text = .{},
    retry_counts: [retry_names.len]std.atomic.Value(u64) = @splat(.init(0)),
    failure_mutex: std.Io.Mutex = .init,
    http_failure: ?HttpFailure = null,
    retry_start: u64 = 0,
    /// Idle Invoke connections older than this are closed rather than reused. Unlike S3 (which drops idle sockets
    /// between 4 s and 6 s), AWS Lambda's Invoke front end keeps idle TLS connections alive across sandbox freezes
    /// through at least 120 s.
    pub const idle_timeout_ns: i64 = 120 * std.time.ns_per_s;

    pub fn init(self: *Pool, a: A) !void {
        self.* = .{ .tcp_memory = @import("../core/system.zig").tcpMemory() };
        try self.connections.init(a);
        self.connections.idle_timeout_ns = idle_timeout_ns;
    }
    pub fn deinit(self: *Pool) void {
        self.connections.deinit();
    }
    pub fn snapshotRetries(self: *Pool) [retry_names.len]u64 {
        var out: [retry_names.len]u64 = undefined;
        for (&out, &self.retry_counts) |*n, *counter| n.* = counter.load(.monotonic);
        return out;
    }
    /// The largest receive buffer with which a connection is used again. Linux lets the buffer grow only while someone
    /// reads, and it stays that large. Of a reply that waits to be read, a new connection takes in about 128 KiB, a kept
    /// one up to 6 MiB. Together they can fill the memory for all connections. Linux then drops packets, also of the
    /// replies being read, and the query stalls. So a grown connection is used again only if there is room for as many
    /// like it as the query has calls.
    fn maxReceiveBuffer(self: *const Pool) ?usize {
        return (self.tcp_memory orelse return null) / self.calls;
    }
    pub fn beginRequest(self: *Pool, io: std.Io) void {
        self.failure_mutex.lockUncancelable(io);
        defer self.failure_mutex.unlock(io);
        self.http_failure = null;
        self.changed_input.len = 0;
        self.worker_reason.len = 0;
        self.coordinator_limit = null;
        self.calls = 1;
        self.retry_start = 0;
        self.slots = .{};
        for (self.snapshotRetries()) |n| self.retry_start += n;
    }
    fn recordFailure(self: *Pool, io: std.Io, failure: HttpFailure) void {
        self.failure_mutex.lockUncancelable(io);
        defer self.failure_mutex.unlock(io);
        if (self.http_failure == null or failure.index < self.http_failure.?.index) self.http_failure = failure;
    }
    pub fn errorMessage(self: *Pool, io: std.Io, err: anyerror, buffer: []u8) []const u8 {
        self.failure_mutex.lockUncancelable(io);
        defer self.failure_mutex.unlock(io);
        if (err == error.InexactSourceVersion)
            return std.fmt.bufPrint(buffer, "InexactSourceVersion: the store gives no strong ETag for '{s}'. " ++
                "Several workers need an exact version. Use --workers 1.", .{self.changed_input.get()}) catch @errorName(err);
        if (err == error.UnsupportedPartialVersion or err == error.OtherProgram)
            return std.fmt.bufPrint(buffer, "{s}: a worker runs another version or build of zpq. " ++
                "Update the Lambda function to the same version as the program.", .{@errorName(err)}) catch @errorName(err);
        if ((err == error.InputChanged or err == error.SourceChanged) and self.changed_input.len > 0)
            return std.fmt.bufPrint(buffer, "{s}: '{s}'", .{ @errorName(err), @import("../core/remote_url.zig").stripQuery(self.changed_input.get()) }) catch @errorName(err);
        if (err == error.ExceededMemoryBudget) if (self.coordinator_limit) |bytes| {
            return std.fmt.bufPrint(buffer, "ExceededMemoryBudget: the coordinator needs more memory. " ++
                "Its limit was {d} byte{s} ({d} MiB). Increase the Lambda memory or set --max-memory on the CLI.", .{
                bytes, if (bytes == 1) "" else "s", bytes >> 20,
            }) catch @errorName(err);
        };
        if (err == error.SqlNotCompiledIn) {
            if (self.worker_reason.len > 0)
                return std.fmt.bufPrint(buffer, "SqlNotCompiledIn: {s}", .{self.worker_reason.get()}) catch @errorName(err);
            return "SqlNotCompiledIn: this build has no SQL frontend (built with -Dsql=false)";
        }
        if ((err == error.CannotSplit or err == error.WorkerRefused or err == error.AnswerTooLarge or
            err == error.ExceededMemoryBudget or err == error.UnsupportedFanoutQuery) and self.worker_reason.len > 0)
            return std.fmt.bufPrint(buffer, "{s}: {s}", .{ @errorName(err), self.worker_reason.get() }) catch @errorName(err);
        var total: u64 = 0;
        for (self.snapshotRetries()) |n| total += n;
        const retried = total -| self.retry_start;
        if (err == error.InvokeHttpFailed) if (self.http_failure) |f| {
            return std.fmt.bufPrint(buffer, "InvokeHttpFailed: HTTP {d}, AWS {s}, invoke {d}, attempts {d}, retries {d}", .{
                f.status, if (f.len == 0) "Unknown" else f.aws_type[0..f.len], f.index, f.attempts, retried,
            }) catch @errorName(err);
        };
        if (retried == 0) return @errorName(err);
        return std.fmt.bufPrint(buffer, "{s}: retries {d}", .{ @errorName(err), retried }) catch @errorName(err);
    }
};

pub const Target = struct {
    region: []const u8,
    path: []const u8,
    pub fn init(a: A, function: []const u8, configured_region: ?[]const u8) !Target {
        if (function.len == 0) return error.InvalidFunction;
        var name = function;
        var qualifier: ?[]const u8 = null;
        var region = configured_region;
        if (std.mem.startsWith(u8, function, "arn:")) {
            var parts = std.mem.splitScalar(u8, function, ':');
            _ = parts.next();
            _ = parts.next();
            if (!std.mem.eql(u8, parts.next() orelse "", "lambda")) return error.InvalidFunction;
            const arn_region = parts.next() orelse return error.InvalidFunction;
            if (arn_region.len > 0) region = arn_region;
            _ = parts.next() orelse return error.InvalidFunction;
            if (!std.mem.eql(u8, parts.next() orelse "", "function")) return error.InvalidFunction;
            const fname = parts.next() orelse return error.InvalidFunction;
            if (fname.len == 0) return error.InvalidFunction;
            if (parts.next()) |q| {
                qualifier = q;
                name = function[0 .. function.len - q.len - 1];
            }
            if (parts.next() != null) return error.InvalidFunction;
        } else if (std.mem.indexOf(u8, function, ":function:")) |marker| {
            const rest = function[marker + ":function:".len ..];
            if (std.mem.indexOfScalar(u8, rest, ':')) |colon| {
                const end = marker + ":function:".len + colon;
                name = function[0..end];
                qualifier = function[end + 1 ..];
            }
        } else if (std.mem.indexOfScalar(u8, function, ':')) |colon| {
            name = function[0..colon];
            qualifier = function[colon + 1 ..];
        }
        const r = region orelse return error.MissingRegion;
        if (r.len == 0) return error.MissingRegion;
        var path = try std.fmt.allocPrint(a, "/2015-03-31/functions/{s}/invocations", .{try encode(a, name, false)});
        if (qualifier) |q| {
            if (q.len == 0) return error.InvalidFunction;
            path = try std.fmt.allocPrint(a, "{s}?Qualifier={s}", .{ path, try encode(a, q, false) });
        }
        return .{ .region = r, .path = path };
    }
};
fn encode(a: A, raw: []const u8, preserve_slashes: bool) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    for (raw) |ch| {
        if (std.ascii.isAlphanumeric(ch) or std.mem.indexOfScalar(u8, "-_.~", ch) != null or (preserve_slashes and ch == '/'))
            try out.append(a, ch)
        else {
            const hex = "0123456789ABCDEF";
            try out.appendSlice(a, &.{ '%', hex[ch >> 4], hex[ch & 15] });
        }
    }
    return out.toOwnedSlice(a);
}

pub const Endpoint = struct {
    authority: []const u8,
    host: []const u8,
    port: u16,
    use_tls: bool,
    path: []const u8,
    addrs: []const tls.Ipv4,
    pub fn init(a: A, url: []const u8, default_path: []const u8) !Endpoint {
        const secure = std.mem.startsWith(u8, url, "https://");
        if (!secure and !std.mem.startsWith(u8, url, "http://")) return error.InvalidInvokeEndpoint;
        const rest = url[if (secure) 8 else 7..];
        const slash = std.mem.indexOfScalar(u8, rest, '/') orelse rest.len;
        const authority = rest[0..slash];
        if (authority.len == 0 or std.mem.indexOfAny(u8, authority, "@\r\n?#") != null)
            return error.InvalidInvokeEndpoint;
        const colon = std.mem.lastIndexOfScalar(u8, authority, ':');
        const host = if (colon) |i| authority[0..i] else authority;
        const port: u16 = if (colon) |i| try std.fmt.parseInt(u16, authority[i + 1 ..], 10) else if (secure) 443 else 80;
        const path = if (slash == rest.len or std.mem.eql(u8, rest[slash..], "/")) default_path else rest[slash..];
        if (std.mem.indexOfAny(u8, path, "\r\n#") != null) return error.InvalidInvokeEndpoint;
        return .{ .authority = authority, .host = host, .port = port, .use_tls = secure, .path = path, .addrs = try s3.resolveIpv4(a, host) };
    }
};

/// The reply bodies that a coordinator holds at once. Four always may. Up to 16 let one that is far from its workers wait
/// for several round trips at a time. Past four, all of them at their largest and everything else charged have to fit in
/// half of the limit: the other half lets the merged groups double.
pub const Bodies = struct {
    budget: *const ledger.SharedBudget,
    mutex: std.Io.Mutex = .init,
    given: std.Io.Condition = .init,
    held: usize = 0,

    fn room(b: *const Bodies) bool {
        if (b.held < 4) return true;
        return b.held < 16 and b.budget.used.load(.monotonic) +| (b.held + 1) * max_reply < b.budget.limit / 2;
    }

    fn take(b: *Bodies, io: std.Io) void {
        b.mutex.lockUncancelable(io);
        defer b.mutex.unlock(io);
        while (!b.room()) b.given.waitUncancelable(io, &b.mutex);
        b.held += 1;
        // A body given back can make room for more than one.
        if (b.room()) b.given.signal(io);
    }

    fn give(b: *Bodies, io: std.Io) void {
        b.mutex.lockUncancelable(io);
        defer b.mutex.unlock(io);
        b.held -= 1;
        b.given.signal(io);
    }
};

test "more than four reply bodies need half of the memory limit to spare" {
    var budget: ledger.SharedBudget = .{ .limit = 384 << 20 };
    var bodies: Bodies = .{ .budget = &budget };
    for (0..16) |_| bodies.take(std.testing.io);
    try std.testing.expect(!bodies.room());
    for (0..12) |_| bodies.give(std.testing.io);
    // Four are held. A fifth fits beside less than 162 MiB, and never in a limit of 60 MiB.
    budget.used.store((162 << 20) - 1, .monotonic);
    try std.testing.expect(bodies.room());
    budget.used.store(162 << 20, .monotonic);
    try std.testing.expect(!bodies.room());
    budget = .{ .limit = 60 << 20 };
    try std.testing.expect(!bodies.room());
    bodies.give(std.testing.io);
    try std.testing.expect(bodies.room());
}

/// An Invoke owns one place among the bodies from its response headers through consumption. The receiver never
/// needs a second one to decode or merge. Return failed attempts' storage before any retry waits.
pub const Reply = struct {
    io: std.Io,
    bodies: *Bodies,
    arena: std.heap.ArenaAllocator,
    held: bool = false,

    pub fn init(io: std.Io, bodies: *Bodies, backing: A) Reply {
        return .{ .io = io, .bodies = bodies, .arena = .init(backing) };
    }

    fn acquire(ctx: *anyopaque) void {
        const r: *Reply = @ptrCast(@alignCast(ctx));
        r.bodies.take(r.io);
        r.held = true;
    }

    pub fn release(r: *Reply) void {
        _ = r.arena.reset(.free_all);
        if (r.held) r.bodies.give(r.io);
        r.held = false;
    }
};

pub const Client = struct {
    io: std.Io,
    env: std.process.Environ,
    pool: *Pool,
    endpoints: []const Endpoint,
    /// Non-null only for AWS; local endpoints never inspect credentials.
    region: ?[]const u8 = null,

    /// Sends one request to the worker of this place in the list and gives its answer, which lives as long as `a`.
    pub fn invoke(self: *Client, a: A, index: usize, body: []const u8) ![]const u8 {
        return self.request(a, index, body, null);
    }

    pub fn receive(self: *Client, r: *Reply, index: usize, body: []const u8) ![]const u8 {
        return self.request(r.arena.allocator(), index, body, r);
    }

    fn request(self: *Client, a: A, index: usize, body: []const u8, reply: ?*Reply) ![]const u8 {
        if (self.endpoints.len == 0) return error.NoInvokeEndpoints;
        if (body.len > 6 << 20) return error.InvokeRequestTooLarge;
        const endpoint = self.endpoints[index % self.endpoints.len];
        const invocation_deadline = tls.invocation_deadline_ms.load(.monotonic);
        const deadline = @min(tls.deadlineFromNow(invoke_ms), if (invocation_deadline == 0) std.math.maxInt(u64) else invocation_deadline);
        var fresh = false;
        var attempt: usize = 0;
        while (true) {
            if (remaining(deadline) == 0) return error.RequestTimeout;
            var failure: Failure = .{};
            const started_ms = tls.deadlineFromNow(0);
            _ = self.pool.slots.running.fetchAdd(1, .acq_rel);
            const answer = self.once(a, endpoint, index, body, fresh, deadline, attempt + 1, &failure, reply);
            self.pool.slots.ended(self.io, if (answer) |_| true else |_| false, failure.kind == .throttle, started_ms);
            return answer catch |err| {
                if (reply) |r| r.release();
                if (failure.kind) |kind| if (kind == .throttle) {
                    if (try self.pool.slots.wait(self.io, deadline)) {
                        _ = self.pool.retry_counts[@backingInt(kind)].fetchAdd(1, .monotonic);
                        fresh = false;
                        continue;
                    }
                    if (failure.http) |*f| f.attempts = max_attempts;
                } else if (try self.retryAfter(kind, attempt, deadline)) {
                    attempt += 1;
                    if (failure.stale) self.pool.connections.noteRetry(self.io, .stale);
                    fresh = kind == .connect or kind == .handshake or kind == .transport;
                    continue;
                };
                if (failure.http) |f| self.pool.recordFailure(self.io, f);
                return err;
            };
        }
    }
    const Failure = struct { kind: ?RetryKind = null, http: ?HttpFailure = null, stale: bool = false };
    fn remaining(deadline: u64) u32 {
        return @intCast(@min(deadline -| tls.deadlineFromNow(0), std.math.maxInt(u32)));
    }
    fn retryAfter(self: *Client, kind: RetryKind, attempt: usize, deadline: u64) !bool {
        if (attempt + 1 == max_attempts or remaining(deadline) == 0) return false;
        // AWS's standard full-jitter base for transient errors. A throttled call waits in `Slots` instead.
        const policy: retry.Policy = .{ .base_ms = 50, .cap_ms = 20_000 };
        const delay = @min(retry.backoffMs(policy, @intCast(attempt)), remaining(deadline));
        if (delay != 0) try self.io.sleep(.fromMilliseconds(@intCast(delay)), .awake);
        if (remaining(deadline) == 0) return false;
        _ = self.pool.retry_counts[@backingInt(kind)].fetchAdd(1, .monotonic);
        return true;
    }
    fn once(self: *Client, a: A, endpoint: Endpoint, index: usize, body: []const u8, fresh: bool, deadline: u64, attempt: usize, failure: *Failure, reply: ?*Reply) ![]const u8 {
        const h = self.pool.connections.acquire(self.io, .{
            .host = endpoint.host,
            .addrs = endpoint.addrs,
            .port = endpoint.port,
            .use_tls = endpoint.use_tls,
            // Synchronous Invoke may be silent until the function finishes, even after response headers.
            .timeouts = .{ .first_byte_ms = invoke_ms, .idle_ms = invoke_ms },
            .deadline_ms = deadline,
        }, .{ .fresh = fresh, .max_receive_buffer = self.pool.maxReceiveBuffer() }) catch |err| {
            if (retry.classifyConnect(err) != .fatal or err == error.ConnectionReset or err == error.UncleanClose) failure.kind = switch (err) {
                error.HandshakeFailed, error.HandshakeTimeout => .handshake,
                else => .connect,
            };
            return err;
        };
        var retained = false;
        defer if (!retained) self.pool.connections.discard(self.io, h);
        const signed_headers = try self.headers(a, endpoint, body);
        const left = remaining(deadline);
        if (left == 0) return error.RequestTimeout;
        const response = http.sendRequest(a, h.conn, .{
            .method = .POST,
            .host = endpoint.authority,
            .path = endpoint.path,
            .headers = signed_headers,
            .body = body,
            .total_ms = left,
            .reject_response_header = "X-Amz-Function-Error",
            .response_limit = max_reply,
            .on_body = if (reply) |r| .{ .ctx = r, .f = Reply.acquire } else null,
        }) catch |err| {
            if (err == error.BodyTooLarge) return error.InvokeResponseTooLarge;
            if (err == error.RejectedResponseHeader) return error.WorkerFunctionFailed;
            const classification = retry.classify(err, .{ .idempotent = true, .reused = h.reused });
            if (classification != .fatal or err == error.ConnectionReset or err == error.UncleanClose) failure.kind = .transport;
            failure.stale = classification == .stale;
            return err;
        };
        if (!response.closes()) {
            self.pool.connections.release(self.io, h);
            retained = true;
        }
        if (response.status != 200) {
            failure.http = HttpFailure.read(a, response, index, attempt);
            const f = failure.http.?;
            const throttle = std.mem.eql(u8, f.aws_type[0..f.len], "TooManyRequestsException");
            failure.kind = if (response.status == 429) .throttle else if (response.status >= 500 and response.status <= 599)
                (if (throttle) .throttle else .server)
            else
                null;
            return error.InvokeHttpFailed;
        }
        if (response.body.len > max_reply) return error.InvokeResponseTooLarge;
        return response.body;
    }
    fn headers(self: *Client, a: A, endpoint: Endpoint, body: []const u8) ![]const http.Header {
        if (self.region) |region| {
            const access = envValue(self.env, "AWS_ACCESS_KEY_ID") orelse return error.MissingCredentials;
            const secret = envValue(self.env, "AWS_SECRET_ACCESS_KEY") orelse return error.MissingCredentials;
            if (access.len == 0 or secret.len == 0) return error.MissingCredentials;
            const signer: SigV4 = .{ .region = region, .service = "lambda", .access_key = access, .secret_key = secret, .session_token = envValue(self.env, "AWS_SESSION_TOKEN") };
            const q = std.mem.indexOfScalar(u8, endpoint.path, '?') orelse endpoint.path.len;
            // The shared S3 signer takes a canonical URI verbatim; Lambda escapes the wire path again.
            const canonical_path = try encode(a, endpoint.path[0..q], true);
            const signed = try signer.sign(a, "POST", endpoint.authority, canonical_path, if (q < endpoint.path.len) endpoint.path[q + 1 ..] else null, &.{.{ .name = "Content-Type", .value = "application/json" }}, body, .{});
            const out = try a.alloc(http.Header, signed.len);
            for (signed, out) |s, *d| d.* = .{ .name = s.name, .value = s.value };
            return out;
        }
        return &.{.{ .name = "Content-Type", .value = "application/json" }};
    }
};

test "fanout invoke: preserve account region and qualifier" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const target = try Target.init(arena.allocator(), "arn:aws:lambda:eu-west-1:222222222222:function:worker:7", "us-west-2");
    try std.testing.expectEqualStrings("eu-west-1", target.region);
    try std.testing.expectEqualStrings("/2015-03-31/functions/arn%3Aaws%3Alambda%3Aeu-west-1%3A222222222222%3Afunction%3Aworker/invocations?Qualifier=7", target.path);
    const partial = try Target.init(arena.allocator(), "222222222222:function:worker:7", "eu-west-1");
    try std.testing.expectEqualStrings("/2015-03-31/functions/222222222222%3Afunction%3Aworker/invocations?Qualifier=7", partial.path);
}

test "fanout invoke: Lambda canonical ARN URI is escaped again, wire URI stays single encoded" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const target = try Target.init(a, "123456789012:function:worker:7", "us-west-2");
    const q = std.mem.indexOfScalar(u8, target.path, '?').?;
    try std.testing.expectEqualStrings("/2015-03-31/functions/123456789012%253Afunction%253Aworker/invocations", try encode(a, target.path[0..q], true));
    try std.testing.expectEqualStrings("/2015-03-31/functions/123456789012%3Afunction%3Aworker/invocations?Qualifier=7", target.path);
    try std.testing.expectEqualStrings("/plain/path", try encode(a, "/plain/path", true));
}

test "fanout invoke: retry backoff cannot start an attempt after its deadline or budget" {
    var pool: Pool = undefined;
    try pool.init(std.testing.allocator);
    defer pool.deinit();
    try std.testing.expectEqual(Pool.idle_timeout_ns, pool.connections.idle_timeout_ns);
    var client: Client = .{ .io = std.testing.io, .env = .empty, .pool = &pool, .endpoints = &.{} };
    try std.testing.expect(!try client.retryAfter(.handshake, 0, tls.deadlineFromNow(0)));
    try std.testing.expect(!try client.retryAfter(.server, max_attempts - 1, tls.deadlineFromNow(1000)));
    try std.testing.expectEqualDeep(@as([retry_names.len]u64, @splat(0)), pool.snapshotRetries());
}
