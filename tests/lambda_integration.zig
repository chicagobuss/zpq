//! Lambda integration tests — in-process fake runtime API.
//!
//! Spawns ./zig-out/bin/zpq-lambda as a subprocess with
//! `AWS_LAMBDA_RUNTIME_API=127.0.0.1:<port>`, where <port> is a
//! kernel-assigned localhost port we hold open in the parent process.
//! The parent serves AWS Lambda's runtime API HTTP/1.1 contract,
//! sends synthetic invocation events, captures responses, and
//! asserts on them.
//!
//! This is the same kind of testing loop AWS's RIE provides, but
//! with no external binary, no Docker, no network setup. Iteration
//! latency is single-digit milliseconds — TDD-grade fast.
//!
//! Build target: `zig build test-integration` (depends on the lambda
//! binary being built first).

const std = @import("std");
const builtin = @import("builtin");
const posix = std.posix;
const sys = posix.system;
const integration_opts = @import("integration_opts");

const LAMBDA_BIN = integration_opts.lambda_bin;
const CLI_BIN = integration_opts.cli_bin;

// ============================================================
// Fake runtime API server
// ============================================================

pub const FakeServer = struct {
    listen_fd: posix.fd_t,
    port: u16,
    stopping: std.atomic.Value(bool) = .init(false),

    pub fn start() !FakeServer {
        const listener = try listenLocal(8);
        return .{ .listen_fd = listener.fd, .port = listener.port };
    }

    pub fn deinit(self: *FakeServer) void {
        sysClose(self.listen_fd);
    }

    /// Fails the `acceptRequest` a thread is blocked in, and every later one.
    pub fn stop(self: *FakeServer) void {
        self.stopping.store(true, .release);
        wakeAccept(self.port);
    }

    /// Accept one connection, read the request, return the parsed
    /// method+path. Caller closes the conn via `replyAndClose`.
    pub fn acceptRequest(self: *FakeServer, allocator: std.mem.Allocator) !Request {
        const conn = try sysAccept(self.listen_fd);
        errdefer sysClose(conn);
        if (self.stopping.load(.acquire)) return error.Stopped;

        const raw = try readUntilHeadersOrBody(allocator, conn);
        const parsed = try parseRequest(allocator, raw);
        return .{
            .conn = conn,
            .method = parsed.method,
            .path = parsed.path,
            .body = parsed.body,
            .raw = raw,
            .allocator = allocator,
        };
    }
};

pub const Request = struct {
    conn: posix.fd_t,
    method: []const u8,
    path: []const u8,
    body: []const u8,
    raw: []u8,
    allocator: std.mem.Allocator,

    pub fn deinit(self: *Request) void {
        sysClose(self.conn);
        self.allocator.free(self.raw);
        self.* = undefined;
    }

    pub fn replyAndClose(
        self: *Request,
        allocator: std.mem.Allocator,
        status: u16,
        extra_headers: []const u8,
        body: []const u8,
    ) !void {
        defer self.deinit();
        const status_text = switch (status) {
            200 => "OK",
            202 => "Accepted",
            else => "Unknown",
        };
        const resp = try std.fmt.allocPrint(
            allocator,
            "HTTP/1.1 {d} {s}\r\nContent-Length: {d}\r\nConnection: close\r\n{s}\r\n{s}",
            .{ status, status_text, body.len, extra_headers, body },
        );
        defer allocator.free(resp);
        try writeAllFd(self.conn, resp);
    }
};

/// Answer a next-invocation poll with `body` framed `Transfer-Encoding: chunked`, as the real runtime API
/// sends events above a few KiB: 4000-byte chunks, the first carrying a chunk extension.
fn replyChunkedAndClose(req: *Request, allocator: std.mem.Allocator, headers: []const u8, body: []const u8) !void {
    var resp: std.ArrayList(u8) = .empty;
    defer resp.deinit(allocator);
    const head = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n{s}\r\n";
    try resp.print(allocator, head, .{headers});
    var off: usize = 0;
    while (off < body.len) {
        const n = @min(4000, body.len - off);
        try resp.print(allocator, "{x}{s}\r\n", .{ n, if (off == 0) ";ext=1" else "" });
        try resp.appendSlice(allocator, body[off..][0..n]);
        try resp.appendSlice(allocator, "\r\n");
        off += n;
    }
    try resp.appendSlice(allocator, "0\r\n\r\n");
    try writeAllFd(req.conn, resp.items);
    req.deinit();
}

const ParsedRequest = struct {
    method: []const u8,
    path: []const u8,
    body: []const u8,
};

fn parseRequest(allocator: std.mem.Allocator, raw: []const u8) !ParsedRequest {
    _ = allocator;
    const header_end = std.mem.indexOf(u8, raw, "\r\n\r\n") orelse return error.BadRequest;
    const start_line_end = std.mem.indexOf(u8, raw, "\r\n") orelse return error.BadRequest;
    const start_line = raw[0..start_line_end];
    const sp1 = std.mem.indexOfScalar(u8, start_line, ' ') orelse return error.BadRequest;
    const sp2 = std.mem.indexOfScalarPos(u8, start_line, sp1 + 1, ' ') orelse return error.BadRequest;
    const method = start_line[0..sp1];
    const path = start_line[sp1 + 1 .. sp2];

    // Honor Content-Length if present.
    const headers = raw[start_line_end + 2 .. header_end];
    var content_length: ?usize = null;
    var lines = std.mem.splitSequence(u8, headers, "\r\n");
    while (lines.next()) |line| {
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
        const name = line[0..colon];
        const value = std.mem.trim(u8, line[colon + 1 ..], " \t");
        if (std.ascii.eqlIgnoreCase(name, "content-length")) {
            content_length = std.fmt.parseInt(usize, value, 10) catch null;
        }
    }
    const body_start = header_end + 4;
    const body_end = if (content_length) |n| @min(body_start + n, raw.len) else raw.len;
    return .{ .method = method, .path = path, .body = raw[body_start..body_end] };
}

/// Read until we have at least the headers + Content-Length-many body bytes.
/// HTTP/1.1 with Connection: close usually lets the kernel deliver everything
/// before the recv loop ends, but we don't rely on that.
fn readUntilHeadersOrBody(allocator: std.mem.Allocator, fd: posix.fd_t) ![]u8 {
    var buf: std.ArrayList(u8) = .empty;
    errdefer buf.deinit(allocator);
    var tmp: [4096]u8 = undefined;
    var content_length: ?usize = null;
    var headers_end: ?usize = null;

    while (true) {
        const r = sys.read(fd, &tmp, tmp.len);
        if (posix.errno(r) != .SUCCESS) return error.ReadFailed;
        const n: usize = @intCast(r);
        if (n == 0) break;
        try buf.appendSlice(allocator, tmp[0..n]);

        if (headers_end == null) {
            if (std.mem.indexOf(u8, buf.items, "\r\n\r\n")) |i| {
                headers_end = i;
                // Look for Content-Length in the headers.
                const start_line_end = std.mem.indexOf(u8, buf.items, "\r\n") orelse continue;
                const headers = buf.items[start_line_end + 2 .. i];
                var lines = std.mem.splitSequence(u8, headers, "\r\n");
                while (lines.next()) |line| {
                    const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
                    const name = line[0..colon];
                    const value = std.mem.trim(u8, line[colon + 1 ..], " \t");
                    if (std.ascii.eqlIgnoreCase(name, "content-length")) {
                        content_length = std.fmt.parseInt(usize, value, 10) catch null;
                    }
                }
            }
        }
        if (headers_end) |he| {
            const want = he + 4 + (content_length orelse 0);
            if (buf.items.len >= want) break;
        }
    }
    return buf.toOwnedSlice(allocator);
}

// ============================================================
// Fake S3 endpoint
// ============================================================

/// Plain-HTTP, path-style S3 stand-in that serves one object under every key: ranged and conditional GETs on
/// keep-alive connections, one thread per connection. With `idle_close_ms` > 0 it drops a connection left idle that
/// long, the way S3 and the network path drop a pooled keep-alive socket while a Lambda sandbox is frozen.
pub const FakeS3 = struct {
    const MAX_CONNS = 256;
    const ETAG = "fake-etag";

    listen_fd: posix.fd_t,
    port: u16,
    stopping: std.atomic.Value(bool) = .init(false),
    object: []const u8,
    secondary: ?[]const u8 = null,
    tertiary: ?[]const u8 = null,
    /// The secondary object's data is of another version than its footer, as if it had been replaced in between.
    changing_data: std.atomic.Value(bool) = .init(false),
    changing_dimension: std.atomic.Value(bool) = .init(false),
    dimension_generation: std.atomic.Value(u32) = .init(0),
    idle_close_ms: i32,
    etag: []const u8 = ETAG,
    tag_kind: enum { strong, weak, absent } = .strong,
    accept_thread: std.Thread = undefined,
    conn_fds: [MAX_CONNS]posix.fd_t = @splat(-1),
    conn_threads: [MAX_CONNS]?std.Thread = @splat(null),
    /// Written only by the accept thread; read by `deinit` after joining it.
    conns: usize = 0,
    requests: std.atomic.Value(u32) = .init(0),
    idle_closes: std.atomic.Value(u32) = .init(0),
    /// How many objects were written. What was in them isn't kept.
    written: std.atomic.Value(u32) = .init(0),

    pub fn start(self: *FakeS3, object: []const u8, idle_close_ms: i32) !void {
        return self.startPair(object, null, idle_close_ms);
    }
    pub fn startPair(self: *FakeS3, object: []const u8, secondary: ?[]const u8, idle_close_ms: i32) !void {
        return self.startTriple(object, secondary, null, idle_close_ms);
    }
    pub fn startTriple(self: *FakeS3, object: []const u8, secondary: ?[]const u8, tertiary: ?[]const u8, idle_close_ms: i32) !void {
        return self.startObjects(object, secondary, tertiary, idle_close_ms, ETAG, .strong);
    }
    pub fn startTagged(self: *FakeS3, object: []const u8, etag: []const u8) !void {
        return self.startObjects(object, null, null, 0, etag, .strong);
    }
    pub fn startVersioned(self: *FakeS3, object: []const u8, secondary: ?[]const u8, etag: []const u8, kind: @FieldType(FakeS3, "tag_kind")) !void {
        return self.startObjects(object, secondary, null, 0, etag, kind);
    }
    fn startObjects(self: *FakeS3, object: []const u8, secondary: ?[]const u8, tertiary: ?[]const u8, idle_close_ms: i32, etag: []const u8, kind: @FieldType(FakeS3, "tag_kind")) !void {
        const listener = try listenLocal(64);
        errdefer sysClose(listener.fd);
        self.* = .{
            .listen_fd = listener.fd,
            .port = listener.port,
            .object = object,
            .secondary = secondary,
            .tertiary = tertiary,
            .idle_close_ms = idle_close_ms,
            .etag = etag,
            .tag_kind = kind,
        };
        self.accept_thread = try std.Thread.spawn(.{}, acceptLoop, .{self});
    }

    /// Call after the Lambda child is gone, so every connection thread has seen its peer close.
    pub fn deinit(self: *FakeS3) void {
        self.stopping.store(true, .release);
        wakeAccept(self.port);
        self.accept_thread.join();
        for (self.conn_fds[0..self.conns], self.conn_threads[0..self.conns]) |fd, thread| {
            _ = sys.shutdown(fd, posix.SHUT.RDWR);
            if (thread) |t| t.join();
            sysClose(fd);
        }
        sysClose(self.listen_fd);
    }

    fn acceptLoop(self: *FakeS3) void {
        while (self.conns < MAX_CONNS) {
            const fd = sysAccept(self.listen_fd) catch return;
            if (self.stopping.load(.acquire)) return sysClose(fd);
            self.conn_fds[self.conns] = fd;
            self.conn_threads[self.conns] = std.Thread.spawn(.{}, serveConn, .{ self, fd }) catch null;
            self.conns += 1;
        }
    }

    fn serveConn(self: *FakeS3, fd: posix.fd_t) void {
        var buf: [16 * 1024]u8 = undefined;
        var len: usize = 0;
        while (true) {
            if (std.mem.indexOf(u8, buf[0..len], "\r\n\r\n")) |head_end| {
                if (std.mem.startsWith(u8, buf[0..head_end], "PUT ")) {
                    var left = contentLength(buf[0..head_end]) -| (len - head_end - 4);
                    while (left > 0) {
                        const r = sys.read(fd, &buf, @min(left, buf.len));
                        if (posix.errno(r) != .SUCCESS or r == 0) return;
                        left -= @intCast(r);
                    }
                    _ = self.written.fetchAdd(1, .monotonic);
                    writeAllFd(fd, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n") catch return;
                    len = 0;
                    continue;
                }
                self.respond(fd, buf[0..head_end]) catch return;
                const used = head_end + 4;
                std.mem.copyForwards(u8, buf[0 .. len - used], buf[used..len]);
                len -= used;
                continue;
            }
            if (len == buf.len) return;
            if (self.idle_close_ms > 0 and len == 0) {
                var pfd = [_]posix.pollfd{.{ .fd = fd, .events = posix.POLL.IN, .revents = 0 }};
                const r = sys.poll(&pfd, 1, self.idle_close_ms);
                if (posix.errno(r) != .SUCCESS) return;
                if (r == 0) {
                    // FIN now while keeping the receive side open until `deinit`, so the client sits in CLOSE_WAIT
                    // before its next write (matching AWS S3's idle close without a loopback RST race).
                    _ = self.idle_closes.fetchAdd(1, .monotonic);
                    _ = sys.shutdown(fd, posix.SHUT.WR);
                    return;
                }
            }
            const r = sys.read(fd, buf[len..].ptr, buf.len - len);
            if (posix.errno(r) != .SUCCESS or r == 0) return;
            len += @intCast(r);
        }
    }

    fn contentLength(head: []const u8) usize {
        var lines = std.mem.splitSequence(u8, head, "\r\n");
        while (lines.next()) |line| {
            const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
            if (std.ascii.eqlIgnoreCase(line[0..colon], "content-length"))
                return std.fmt.parseInt(usize, std.mem.trim(u8, line[colon + 1 ..], " "), 10) catch 0;
        }
        return 0;
    }

    fn respond(self: *FakeS3, fd: posix.fd_t, head: []const u8) !void {
        _ = self.requests.fetchAdd(1, .monotonic);
        const first_line = head[0 .. std.mem.indexOf(u8, head, "\r\n") orelse head.len];
        if (std.mem.indexOf(u8, first_line, "/missing.parquet") != null or
            std.mem.indexOf(u8, first_line, "/bad-auth.parquet") != null)
        {
            const missing = std.mem.indexOf(u8, first_line, "/missing.parquet") != null;
            const body = if (missing)
                "<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>"
            else
                "<Error><Code>SignatureDoesNotMatch</Code><Message>The request signature does not match.</Message></Error>";
            var error_header: [128]u8 = undefined;
            try writeAllFd(fd, try std.fmt.bufPrint(&error_header, "HTTP/1.1 {s}\r\nContent-Length: {d}\r\n\r\n", .{ if (missing) "404 Not Found" else "403 Forbidden", body.len }));
            return writeAllFd(fd, body);
        }
        if (std.mem.indexOf(u8, first_line, "list-type=2") != null) {
            const body = "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>fact.parquet</Key><Size>1</Size></Contents></ListBucketResult>";
            var list_header: [128]u8 = undefined;
            try writeAllFd(fd, try std.fmt.bufPrint(&list_header, "HTTP/1.1 200 OK\r\nContent-Length: {d}\r\n\r\n", .{body.len}));
            return writeAllFd(fd, body);
        }
        const dimension = std.mem.indexOf(u8, first_line, "/dimension.parquet") != null;
        const small = std.mem.indexOf(u8, first_line, "/small.parquet") != null;
        const obj = if (dimension) self.secondary orelse self.object else if (small) self.tertiary orelse self.object else self.object;
        const total_size = obj.len;
        var etag_buffer: [64]u8 = undefined;
        var etag = if (dimension and self.changing_dimension.load(.acquire))
            try std.fmt.bufPrint(&etag_buffer, "generation-{d}", .{self.dimension_generation.fetchAdd(1, .monotonic)})
        else
            self.etag;
        var range: ?[]const u8 = null;
        var if_none_match: ?[]const u8 = null;
        var if_match: ?[]const u8 = null;
        var lines = std.mem.splitSequence(u8, head, "\r\n");
        _ = lines.next();
        while (lines.next()) |line| {
            const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
            const value = std.mem.trim(u8, line[colon + 1 ..], " \t");
            if (std.ascii.eqlIgnoreCase(line[0..colon], "range")) range = value;
            if (std.ascii.eqlIgnoreCase(line[0..colon], "if-none-match")) if_none_match = value;
            if (std.ascii.eqlIgnoreCase(line[0..colon], "if-match")) if_match = value;
        }
        var hdr_buf: [512]u8 = undefined;
        const data_range = if (range) |r| !std.mem.startsWith(u8, r, "bytes=-") else false;
        if (dimension and data_range and self.changing_data.load(.acquire)) etag = "replaced";
        if (if_match) |v| if (!std.mem.eql(u8, std.mem.trim(u8, v, "\""), etag))
            return writeAllFd(fd, "HTTP/1.1 412 Precondition Failed\r\nContent-Length: 0\r\n\r\n");
        if (if_none_match) |v| if (std.mem.eql(u8, std.mem.trim(u8, v, "\""), etag)) {
            return writeAllFd(fd, try std.fmt.bufPrint(&hdr_buf, "HTTP/1.1 304 Not Modified\r\nETag: \"{s}\"\r\n\r\n", .{etag}));
        };
        var tag_header: [320]u8 = undefined;
        const header = switch (self.tag_kind) {
            .absent => "",
            .weak => try std.fmt.bufPrint(&tag_header, "ETag: W/\"{s}\"\r\n", .{etag}),
            .strong => try std.fmt.bufPrint(&tag_header, "ETag: \"{s}\"\r\n", .{etag}),
        };
        var first: usize = 0;
        var end: usize = obj.len; // exclusive
        if (range) |r| {
            const spec = if (std.mem.startsWith(u8, r, "bytes=")) r["bytes=".len..] else return error.BadRange;
            const dash = std.mem.indexOfScalar(u8, spec, '-') orelse return error.BadRange;
            if (dash == 0) {
                first = obj.len - @min(obj.len, try std.fmt.parseInt(usize, spec[1..], 10));
            } else {
                first = @min(obj.len, try std.fmt.parseInt(usize, spec[0..dash], 10));
                if (dash + 1 < spec.len) end = @min(obj.len, try std.fmt.parseInt(usize, spec[dash + 1 ..], 10) + 1);
            }
            const hdr = try std.fmt.bufPrint(&hdr_buf, "HTTP/1.1 206 Partial Content\r\nContent-Length: {d}\r\n" ++
                "Content-Range: bytes {d}-{d}/{d}\r\n{s}\r\n", .{ end - first, first, end - 1, total_size, header });
            try writeAllFd(fd, hdr);
        } else {
            const hdr = try std.fmt.bufPrint(&hdr_buf, "HTTP/1.1 200 OK\r\nContent-Length: {d}\r\n" ++
                "{s}\r\n", .{ obj.len, header });
            try writeAllFd(fd, hdr);
        }
        try writeAllFd(fd, obj[first..end]);
    }
};

/// Writes all of `bytes`; a peer that has gone is an error, never SIGPIPE (MSG_NOSIGNAL, or SO_NOSIGPIPE from `sysAccept`).
pub fn writeAllFd(fd: posix.fd_t, bytes: []const u8) !void {
    const flags = if (@hasDecl(posix.MSG, "NOSIGNAL")) posix.MSG.NOSIGNAL else 0;
    var off: usize = 0;
    while (off < bytes.len) {
        const r = sys.sendto(fd, bytes[off..].ptr, bytes.len - off, flags, null, 0);
        if (posix.errno(r) != .SUCCESS or r == 0) return error.WriteFailed;
        off += @intCast(r);
    }
}

/// `path` with `pad` zero bytes spliced in before its footer. Column-chunk offsets are absolute, so they still point at
/// the unmoved chunks and the file stays valid Parquet; the padding pushes every chunk out of the footer suffix zpq
/// reads first (1 MiB unless `ZPQ_S3_FOOTER_PROBE` is set), so a query also runs the parallel range-fetch stage.
pub fn paddedParquet(allocator: std.mem.Allocator, path: []const u8, pad: usize) ![]u8 {
    const raw = try readFileSlice(allocator, path);
    defer allocator.free(raw);
    const footer_len = std.mem.readInt(u32, raw[raw.len - 8 ..][0..4], .little);
    const footer_start = raw.len - 8 - footer_len;
    const out = try allocator.alloc(u8, raw.len + pad);
    @memcpy(out[0..footer_start], raw[0..footer_start]);
    @memset(out[footer_start..][0..pad], 0);
    @memcpy(out[footer_start + pad ..], raw[footer_start..]);
    return out;
}

/// A Lambda child whose `s3://` inputs resolve to `s3`.
fn spawnLambdaForS3(allocator: std.mem.Allocator, runtime_endpoint: []const u8, s3: *const FakeS3) !std.process.Child {
    var url_buf: [64]u8 = undefined;
    const url = try std.fmt.bufPrint(&url_buf, "http://127.0.0.1:{d}", .{s3.port});
    const extra = [_][2][]const u8{
        .{ "S3_ENDPOINT_URL", url },
        .{ "S3_ACCESS_KEY_ID", "fake" },
        .{ "S3_SECRET_ACCESS_KEY", "fake" },
        .{ "S3_REGION", "us-east-1" },
    };
    return spawnLambdaWithEnv(allocator, runtime_endpoint, &extra);
}

/// Pin `pid` (and the threads it starts afterwards) to one CPU. The read stage's worker hand-off races are easiest to
/// lose on a single CPU, which is also what a small Lambda gets. Linux only: Darwin cannot pin a process to a CPU, so there
/// the test runs unpinned.
fn pinToOneCpu(pid: posix.pid_t) void {
    if (builtin.os.tag != .linux) return;
    const linux = std.os.linux;
    var set: linux.cpu_set_t = @splat(0);
    if (linux.errno(linux.sched_getaffinity(0, @sizeOf(linux.cpu_set_t), &set)) != .SUCCESS) return;
    for (set, 0..) |word, i| if (word != 0) {
        var one: linux.cpu_set_t = @splat(0);
        one[i] = @as(usize, 1) << @intCast(@ctz(word));
        linux.sched_setaffinity(pid, &one) catch {};
        return;
    };
}

/// Serve one invocation of `body` and return the response body (caller frees).
pub fn invoke(server: *FakeServer, allocator: std.mem.Allocator, body: []const u8) ![]u8 {
    var poll = try server.acceptRequest(allocator);
    try poll.replyAndClose(allocator, 200, "Lambda-Runtime-Aws-Request-Id: req-s3\r\nContent-Type: application/json\r\n", body);
    var resp = try server.acceptRequest(allocator);
    const out = try allocator.dupe(u8, resp.body);
    errdefer allocator.free(out);
    if (!std.mem.endsWith(u8, resp.path, "/response")) return error.TestUnexpectedResult;
    try resp.replyAndClose(allocator, 202, "", "");
    return out;
}

/// The `"agg":{...}` member of an aggregate response.
fn aggMember(resp: []const u8) ?[]const u8 {
    const start = std.mem.indexOf(u8, resp, "\"agg\":{") orelse return null;
    const end = std.mem.indexOfScalarPos(u8, resp, start, '}') orelse return null;
    return resp[start .. end + 1];
}

// ============================================================
// Process spawning
// ============================================================

fn spawnLambda(allocator: std.mem.Allocator, runtime_endpoint: []const u8) !std.process.Child {
    return spawnLambdaWithEnv(allocator, runtime_endpoint, &.{});
}

/// Match real AWS Lambda's hard 1,024-file limit on the child process (Linux only).
fn applyLambdaLimits(pid: posix.pid_t) void {
    if (comptime builtin.os.tag != .linux) return;
    const linux = std.os.linux;
    const nofile: linux.rlimit = .{ .cur = 1024, .max = 1024 };
    _ = linux.prlimit(pid, .NOFILE, &nofile, null);
}

pub fn spawnLambdaWithEnv(
    allocator: std.mem.Allocator,
    runtime_endpoint: []const u8,
    extra_env: []const [2][]const u8,
) !std.process.Child {
    var env_map: std.process.Environ.Map = .{ .allocator = allocator, .array_hash_map = .empty };
    defer env_map.deinit();
    for (extra_env) |kv| try env_map.put(kv[0], kv[1]);
    try env_map.put("AWS_LAMBDA_RUNTIME_API", runtime_endpoint);
    try env_map.put("AWS_LAMBDA_FUNCTION_NAME", "test-fn");
    try env_map.put("AWS_LAMBDA_FUNCTION_VERSION", "$LATEST");
    try env_map.put("AWS_LAMBDA_FUNCTION_MEMORY_SIZE", "1024");
    try env_map.put("AWS_REGION", "us-west-2");
    try env_map.put("PATH", "/usr/bin:/bin");

    const child = try std.process.spawn(std.testing.io, .{
        .argv = &.{LAMBDA_BIN},
        .environ_map = &env_map,
        .stdout = .pipe,
        .stderr = .pipe,
    });
    if (child.id) |pid| applyLambdaLimits(pid);
    return child;
}

pub fn killChild(child: *std.process.Child) void {
    // kill() in 0.16 internally reaps and clears child.id; no wait() after.
    child.kill(std.testing.io);
}

// ============================================================
// Test scenarios
// ============================================================

test "lambda rejects empty body cleanly" {
    var server = try FakeServer.start();
    defer server.deinit();

    const endpoint = try std.fmt.allocPrint(
        std.testing.allocator,
        "127.0.0.1:{d}",
        .{server.port},
    );
    defer std.testing.allocator.free(endpoint);

    var child = try spawnLambda(std.testing.allocator, endpoint);
    defer killChild(&child);

    var poll = try server.acceptRequest(std.testing.allocator);
    try std.testing.expectEqualStrings("GET", poll.method);
    try std.testing.expectEqualStrings("/2018-06-01/runtime/invocation/next", poll.path);
    try poll.replyAndClose(
        std.testing.allocator,
        200,
        "Lambda-Runtime-Aws-Request-Id: req-empty\r\n" ++
            "Content-Type: application/octet-stream\r\n",
        "",
    );

    var resp = try server.acceptRequest(std.testing.allocator);
    try std.testing.expectEqualStrings("POST", resp.method);
    try std.testing.expect(std.mem.indexOf(u8, resp.body, "\"error\":\"empty_body\"") != null);
    try resp.replyAndClose(std.testing.allocator, 202, "", "");
}

test "lambda refuses an event over 32 MiB, and answers the next two in the same process" {
    var server = try FakeServer.start();
    defer server.deinit();
    const endpoint = try std.fmt.allocPrint(std.testing.allocator, "127.0.0.1:{d}", .{server.port});
    defer std.testing.allocator.free(endpoint);
    var child = try spawnLambda(std.testing.allocator, endpoint);
    defer killChild(&child);

    // A runaway event is refused before dispatch; the same process resumes polling.
    const oversized = try std.testing.allocator.alloc(u8, (32 << 20) + 1);
    defer std.testing.allocator.free(oversized);
    @memset(oversized, 0);
    var rejected = try server.acceptRequest(std.testing.allocator);
    rejected.replyAndClose(std.testing.allocator, 200, "Lambda-Runtime-Aws-Request-Id: oversized\r\n", oversized) catch |err| {
        if (err != error.WriteFailed) return err; // The bounded reader may close before the send finishes.
    };

    for ([_][]const u8{ "cold", "warm" }) |id| {
        var poll = try server.acceptRequest(std.testing.allocator);
        try std.testing.expectEqualStrings("GET", poll.method);
        try std.testing.expectEqualStrings("/2018-06-01/runtime/invocation/next", poll.path);
        const headers = try std.fmt.allocPrint(std.testing.allocator, "Lambda-Runtime-Aws-Request-Id: {s}\r\nContent-Type: application/json\r\n", .{id});
        defer std.testing.allocator.free(headers);
        try poll.replyAndClose(std.testing.allocator, 200, headers, "{\"inputs\":[\"ci/fixtures/parquet/lambda_int8.parquet\"]," ++
            "\"aggregate\":\"count(*) AS n, min(int8) AS lo, max(int8) AS hi, sum(int8) AS s\"}");
        var response = try server.acceptRequest(std.testing.allocator);
        try std.testing.expectEqualStrings("POST", response.method);
        const path = try std.fmt.allocPrint(std.testing.allocator, "/2018-06-01/runtime/invocation/{s}/response", .{id});
        defer std.testing.allocator.free(path);
        try std.testing.expectEqualStrings(path, response.path);
        try std.testing.expect(std.mem.indexOf(u8, response.body, "\"agg\":{\"n\":16388,\"lo\":-128,\"hi\":127,\"s\":255869}") != null);
        try response.replyAndClose(std.testing.allocator, 202, "", "");
    }
}

test "lambda aggregate over no rows answers NULL for sum/avg/min/max, 0 for count" {
    const fixture_path = "ci/fixtures/parquet/mixed_codec.parquet";
    var server = try FakeServer.start();
    defer server.deinit();
    const endpoint = try std.fmt.allocPrint(std.testing.allocator, "127.0.0.1:{d}", .{server.port});
    defer std.testing.allocator.free(endpoint);
    var child = try spawnLambda(std.testing.allocator, endpoint);
    defer killChild(&child);

    var poll = try server.acceptRequest(std.testing.allocator);
    try poll.replyAndClose(
        std.testing.allocator,
        200,
        "Lambda-Runtime-Aws-Request-Id: req-empty-agg\r\n" ++
            "Content-Type: application/json\r\n",
        "{\"inputs\":[\"" ++ fixture_path ++ "\"],\"filter\":\"a < 0\"," ++
            "\"aggregate\":\"sum(a) AS s, avg(a) AS a, min(b) AS m, max(c) AS x, " ++
            "count(*) AS c, count(a) AS ci, avg_state(a) AS st\"}",
    );

    var resp = try server.acceptRequest(std.testing.allocator);
    const want = "\"agg\":{\"s\":null,\"a\":null,\"m\":null,\"x\":null,\"c\":0,\"ci\":0," ++
        "\"st\":{\"sum\":null,\"count\":0}}";
    if (std.mem.indexOf(u8, resp.body, want) == null) {
        std.debug.print("[lambda empty agg] response: {s}\n", .{resp.body});
        return error.TestUnexpectedResult;
    }
    try resp.replyAndClose(std.testing.allocator, 202, "", "");
}

test "lambda aggregate JSON escapes strings and spells NaN/Infinity like the CLI" {
    // A string min/max and a group key carrying `"`, `\`, a newline and 0x01; a NaN sum and an +inf max.
    const fixture_path = "ci/fixtures/parquet/json_escape.parquet";
    try expectResponses("lambda json escape", &.{
        .{
            .body = "{\"inputs\":[\"" ++ fixture_path ++ "\"]," ++
                "\"aggregate\":\"min(s) AS m, sum(x) AS n, max(y) AS i, avg(x) AS a, avg_state(x) AS st\"}",
            .want = "\"agg\":{\"m\":\"a \\\"q\\\" c:\\\\d\\nnext\\u0001end\",\"n\":\"NaN\",\"i\":\"Infinity\"," ++
                "\"a\":\"NaN\",\"st\":{\"sum\":\"NaN\",\"count\":3}}",
        },
        .{
            .body = "{\"inputs\":[\"" ++ fixture_path ++ "\"],\"group_by\":\"s\",\"aggregate\":\"sum(x) AS n\"}",
            .want = "{\"s\":\"a \\\"q\\\" c:\\\\d\\nnext\\u0001end\",\"n\":1},{\"s\":\"b\",\"n\":\"NaN\"},{\"s\":\"c\",\"n\":2}",
        },
        .{
            // Unannotated bytes (docs/binary-output.md): `ff fe 41 e2 80` and a surrogate are not UTF-8, so base64;
            // U+2028 is text, escaped.
            .body = "{\"inputs\":[\"" ++ fixture_path ++ "\"],\"group_by\":\"b\",\"aggregate\":\"count(*) AS n\"}",
            .want = "[{\"b\":{\"base64\":\"//5B4oA=\"},\"n\":1},{\"b\":{\"base64\":\"7aCA\"},\"n\":1}," ++
                "{\"b\":\"\\u2028\",\"n\":1}]",
        },
    });
}

test "lambda labels a nested GROUP BY key by its quoted path when a top-level column takes its dotted name" {
    // Top-level `a.b` (1, null, 3) beside the group `a`'s field `b` (10, 20, null): two key names, not one. Named
    // unquoted here (`b` binds the nested field, `a.b` the top-level column); quoted in the escapes test.
    const fixture_path = "ci/fixtures/parquet/dotted_twin.parquet";
    const q = "\"\\\"a\\\".\\\"b\\\"\""; // the JSON key "\"a\".\"b\""
    try expectResponses("lambda dotted twin", &.{
        .{
            .body = "{\"inputs\":[\"" ++ fixture_path ++ "\"],\"group_by\":\"b, a.b\",\"aggregate\":\"count(*) AS n\"}",
            .want = "\"agg\":[{" ++ q ++ ":10,\"a.b\":1,\"n\":1},{" ++ q ++ ":20,\"a.b\":null,\"n\":1}," ++
                "{" ++ q ++ ":null,\"a.b\":3,\"n\":1}]",
        },
        .{
            .body = "{\"inputs\":[\"" ++ fixture_path ++ "\"],\"group_by\":\"b\",\"aggregate\":\"max(a.b) AS m\"}",
            .want = "\"agg\":[{" ++ q ++ ":10,\"m\":1},{" ++ q ++ ":20,\"m\":null},{" ++ q ++ ":null,\"m\":3}]",
        },
    });
}

const Event = struct { body: []const u8, want: []const u8 };

/// Send each event in turn to one lambda process and require every response to be valid JSON containing `want`.
fn expectResponses(tag: []const u8, events: []const Event) !void {
    var server = try FakeServer.start();
    defer server.deinit();
    const endpoint = try std.fmt.allocPrint(std.testing.allocator, "127.0.0.1:{d}", .{server.port});
    defer std.testing.allocator.free(endpoint);
    var child = try spawnLambda(std.testing.allocator, endpoint);
    defer killChild(&child);

    for (events) |ev| {
        var poll = try server.acceptRequest(std.testing.allocator);
        try poll.replyAndClose(
            std.testing.allocator,
            200,
            "Lambda-Runtime-Aws-Request-Id: req-event\r\nContent-Type: application/json\r\n",
            ev.body,
        );
        var resp = try server.acceptRequest(std.testing.allocator);
        const parsed = std.json.parseFromSlice(std.json.Value, std.testing.allocator, resp.body, .{}) catch |err| {
            std.debug.print("[{s}] invalid JSON ({s}) for {s}: {s}\n", .{ tag, @errorName(err), ev.body, resp.body });
            return err;
        };
        parsed.deinit();
        if (!std.mem.endsWith(u8, resp.path, "/response") or std.mem.indexOf(u8, resp.body, ev.want) == null) {
            const fmt = "[{s}] request {s}\n  response {s} {s}\n  want {s}\n";
            std.debug.print(fmt, .{ tag, ev.body, resp.path, resp.body, ev.want });
            return error.TestUnexpectedResult;
        }
        try resp.replyAndClose(std.testing.allocator, 202, "", "");
    }
}

test "lambda returns a bounded profile summary inline when asked" {
    const esc = "ci/fixtures/parquet/json_escape.parquet";
    const agg = "{\"inputs\":[\"" ++ esc ++ "\"],\"aggregate\":\"count(*) AS n, sum(x) AS sx\",\"profile\":true";
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const scratch = arena.allocator();
    const out = try @import("test_scratch").filePath(scratch, "zig-out/lambda_profile_out.parquet");
    const quoted_out = try std.json.Stringify.valueAlloc(scratch, out, .{});
    defer std.Io.Dir.cwd().deleteFile(std.testing.io, out) catch {};
    // The request is echoed cut to 512 bytes; put an `é` across that byte. The cut must fall before it.
    // This process has a region and no keys, so it opens no connections early, and nothing about them follows the query.
    const note = agg ++ ",\"note\":\"";
    const straddle = note ++ @as([511 - note.len]u8, @splat('a')) ++ "\u{e9}\"}";
    try expectResponses("lambda profile", &.{
        .{ .body = straddle, .want = "aaaa\"},\"phases\":{" },
        // The event cap is 1/32 of the memory budget, in 72-byte events.
        .{ .body = agg ++ ",\"max_memory\":\"64MB\"}", .want = "\"dropped\":0,\"event_cap\":29127," },
        // The answer is untouched; the summary joins it, phases and engine sums included.
        .{ .body = agg ++ "}", .want = "\"agg\":{\"n\":3," },
        .{ .body = agg ++ "}", .want = "\"profile\":{\"total_ns\":" },
        .{ .body = agg ++ "}", .want = "\"engine\":{\"parse_ns\":" },
        .{ .body = agg ++ "}", .want = "\"zpq_version\":" },
        // A trace URL that is not S3 is reported, not fatal.
        .{
            .body = agg ++ ",\"profile_url\":\"nope\"}",
            .want = "\"profile_trace\":{\"url\":\"nope\",\"error\":\"BadProfileUrl\"}",
        },
        .{
            .body = try std.fmt.allocPrint(scratch, "{{\"inputs\":[\"{s}\"],\"columns\":[\"s\"],\"output_url\":{s},\"profile\":true}}", .{ esc, quoted_out }),
            .want = "\"phases\":{",
        },
    });
}

test "lambda write response escapes an output name holding a quote and a backslash" {
    const esc = "ci/fixtures/parquet/json_escape.parquet";
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const scratch = arena.allocator();
    const out = try @import("test_scratch").filePath(scratch, "zig-out/lambda \"q\" \\ out.parquet");
    const quoted_out = try std.json.Stringify.valueAlloc(scratch, out, .{});
    defer std.Io.Dir.cwd().deleteFile(std.testing.io, out) catch {};
    try expectResponses("lambda write escape", &.{.{
        .body = try std.fmt.allocPrint(scratch, "{{\"inputs\":[\"{s}\"],\"columns\":[\"s\"],\"output_url\":{s}}}", .{ esc, quoted_out }),
        .want = try std.fmt.allocPrint(scratch, "{{\"ok\":true,\"output\":{s},\"files_in\":1,", .{quoted_out}),
    }});
}

test "lambda decodes JSON escapes in request strings" {
    const twin = "ci/fixtures/parquet/dotted_twin.parquet";
    const esc = "ci/fixtures/parquet/json_escape.parquet";
    const q = "\"\\\"a\\\".\\\"b\\\"\""; // the response key "\"a\".\"b\""
    try expectResponses("lambda escapes", &.{
        .{
            // Quoted column names: the nested field b of group a, then the top-level column `a.b`.
            .body = "{\"inputs\":[\"" ++ twin ++ "\"],\"group_by\":\"\\\"a\\\".\\\"b\\\", \\\"a.b\\\"\"," ++
                "\"aggregate\":\"count(*) AS n\"}",
            .want = "\"agg\":[{" ++ q ++ ":10,\"a.b\":1,\"n\":1},{" ++ q ++ ":20,\"a.b\":null,\"n\":1}," ++
                "{" ++ q ++ ":null,\"a.b\":3,\"n\":1}]",
        },
        .{
            // \u escapes, and a surrogate pair decoded into one UTF-8 sequence (no row holds it).
            .body = "{\"inputs\":[\"" ++ twin ++ "\"],\"group_by\":\"\\u0062\"," ++
                "\"aggregate\":\"count(*) AS n\",\"filter\":\"\\\"a.b\\\" IS NOT NULL\"}",
            .want = "\"agg\":[{" ++ q ++ ":10,\"n\":1},{" ++ q ++ ":null,\"n\":1}]",
        },
        .{
            // A string literal holding an escaped quote, a backslash, a newline and a control byte.
            .body = "{\"inputs\":[\"" ++ esc ++ "\"],\"filter\":\"s = 'a \\\"q\\\" c:\\\\d\\nnext\\u0001end'\"," ++
                "\"aggregate\":\"count(*) AS n\"}",
            .want = "\"agg\":{\"n\":1}",
        },
        .{
            .body = "{\"inputs\":[\"" ++ esc ++ "\"]," ++
                "\"filter\":\"s != '\\ud83d\\ude00' AND s != '\\/\\b\\f\\r\\t'\"," ++
                "\"aggregate\":\"count(*) AS n\",\"mode\":\"ignored\"}",
            .want = "\"agg\":{\"n\":3}",
        },
    });
}

test "lambda rejects malformed requests with a clean error and keeps serving" {
    const esc = "ci/fixtures/parquet/json_escape.parquet";
    const head = "{\"inputs\":[\"" ++ esc ++ "\"]";
    const bad = "{\"error\":\"bad_json\",\"reason\":\"";
    try expectResponses("lambda malformed", &.{
        .{ .body = "{\"inputs\":[", .want = bad },
        .{ .body = head ++ ",\"filter\":\"x}", .want = bad },
        .{ .body = head ++ ",\"filter\":\"\\q\"}", .want = bad },
        .{ .body = head ++ ",\"filter\":\"\\ud800\"}", .want = bad },
        .{ .body = head ++ ",\"filter\":\"\xff\"}", .want = bad },
        .{ .body = head ++ "} trailing", .want = bad },
        .{
            .body = head ++ ",\"aggregate\":\"count(*) AS n\",\"aggregate\":\"sum(x) AS n\"}",
            .want = "{\"error\":\"bad_json\",\"reason\":\"DuplicateField\"}",
        },
        .{
            .body = head ++ ",\"aggregate\":\"count(*) AS n\",\"filter\":5}",
            .want = "{\"error\":\"bad_json\",\"reason\":\"BadFieldType\",\"field\":\"filter\"}",
        },
        .{
            .body = "{\"inputs\":\"" ++ esc ++ "\",\"aggregate\":\"count(*) AS n\"}",
            .want = "{\"error\":\"bad_json\",\"reason\":\"BadFieldType\",\"field\":\"inputs\"}",
        },
        .{
            .body = "{\"inputs\":[\"" ++ esc ++ "\", 7],\"aggregate\":\"count(*) AS n\"}",
            .want = "{\"error\":\"bad_json\",\"reason\":\"BadFieldType\",\"field\":\"inputs\"}",
        },
        .{
            .body = head ++ ",\"aggregate\":\"count(*) AS n\",\"scan_all\":\"yes\"}",
            .want = "{\"error\":\"bad_json\",\"reason\":\"BadFieldType\",\"field\":\"scan_all\"}",
        },
        .{ .body = "{\"aggregate\":\"count(*) AS n\"}", .want = bad ++ "MissingField\",\"field\":\"inputs\"}" },
        // It names a file and doesn't say what to do with it.
        .{ .body = head ++ "}", .want = "\"reason\":\"NoOperation\",\"message\":\"The request does not say what to do with its inputs. Add aggregate," },
        .{ .body = head ++ ",\"filter\":\"s = 'a'\"}", .want = "{\"error\":\"bad_request\",\"reason\":\"NoOperation\",\"message\":\"" },
        // It names none.
        .{ .body = "{}", .want = bad ++ "MissingField\",\"field\":\"inputs\"}" },
        .{ .body = "[]", .want = bad ++ "NotAnObject\"}" },
        .{ .body = "PAR1\x15\x04\x15\x10PAR1", .want = bad ++ "NotAnObject\"}" },
        // Still serving: a well-formed request after all of the above.
        .{ .body = head ++ ",\"aggregate\":\"count(*) AS n\"}", .want = "\"agg\":{\"n\":3}" },
    });
}

test "lambda answers a ~50 KB event the runtime API sends chunked" {
    // Events of about 5 KB and up arrive chunked; they used to reach the JSON parser still framed (UnexpectedToken).
    const a = std.testing.allocator;
    const fixture_path = "ci/fixtures/parquet/json_escape.parquet";
    const pad = try a.alloc(u8, 50 * 1024);
    defer a.free(pad);
    for (pad, 0..) |*b, i| b.* = 'a' + @as(u8, @intCast(i % 26));
    const body = try std.mem.concat(a, u8, &.{
        "{\"inputs\":[\"" ++ fixture_path ++ "\"],\"aggregate\":\"count(*) AS n\",\"filter\":\"s != '",
        pad,
        "'\"}",
    });
    defer a.free(body);

    var server = try FakeServer.start();
    defer server.deinit();
    const endpoint = try std.fmt.allocPrint(a, "127.0.0.1:{d}", .{server.port});
    defer a.free(endpoint);
    var child = try spawnLambda(a, endpoint);
    defer killChild(&child);

    var poll = try server.acceptRequest(a);
    const headers = "Lambda-Runtime-Aws-Request-Id: req-chunked\r\nContent-Type: application/json\r\n";
    try replyChunkedAndClose(&poll, a, headers, body);
    var resp = try server.acceptRequest(a);
    const ok = std.mem.eql(u8, resp.path, "/2018-06-01/runtime/invocation/req-chunked/response") and
        std.mem.indexOf(u8, resp.body, "\"agg\":{\"n\":3}") != null;
    if (!ok) {
        std.debug.print("[lambda chunked event] {s}: {s}\n", .{ resp.path, resp.body });
        return error.TestUnexpectedResult;
    }
    try resp.replyAndClose(a, 202, "", "");
}

test "lambda rejects clashing or unknown column names and names the column" {
    const fixture_path = "ci/fixtures/parquet/json_escape.parquet";
    const events = [_]struct { body: []const u8, want: []const u8 }{
        .{
            .body = "{\"inputs\":[\"" ++ fixture_path ++ "\"],\"group_by\":\"s AS k\",\"aggregate\":\"sum(x) AS s\"}",
            // A key and an aggregate that swap a column's name are two names.
            .want = "{\"ok\":true,\"agg\":[{\"k\":",
        },
        .{
            .body = "{\"inputs\":[\"" ++ fixture_path ++ "\"],\"aggregate\":\"sum(x) AS t, max(y) AS t\"}",
            .want = "{\"error\":\"engine\",\"reason\":\"DuplicateOutputColumn\",\"column\":\"t\",",
        },
        .{
            // An unknown projection column is named too, and nothing is written.
            .body = "{\"inputs\":[\"" ++ fixture_path ++ "\"],\"columns\":[\"s\",\"nope\"]," ++
                "\"output_url\":\"zig-out/lambda_unknown_columns.parquet\"}",
            .want = "{\"error\":\"engine\",\"reason\":\"UnknownColumn\",\"column\":\"nope\",",
        },
        .{
            // A select naming one output twice (case-insensitively) is rejected like an aggregate's, and nothing is
            // written.
            .body = "{\"inputs\":[\"" ++ fixture_path ++ "\"],\"select\":\"x AS v, y AS V\"," ++
                "\"output_url\":\"zig-out/lambda_duplicate_select.parquet\"}",
            .want = "{\"error\":\"engine\",\"reason\":\"DuplicateOutputColumn\",\"column\":\"V\",",
        },
    };

    var server = try FakeServer.start();
    defer server.deinit();
    const endpoint = try std.fmt.allocPrint(std.testing.allocator, "127.0.0.1:{d}", .{server.port});
    defer std.testing.allocator.free(endpoint);
    var child = try spawnLambda(std.testing.allocator, endpoint);
    defer killChild(&child);

    for (events) |ev| {
        var poll = try server.acceptRequest(std.testing.allocator);
        try poll.replyAndClose(
            std.testing.allocator,
            200,
            "Lambda-Runtime-Aws-Request-Id: req-name-clash\r\nContent-Type: application/json\r\n",
            ev.body,
        );
        var resp = try server.acceptRequest(std.testing.allocator);
        if (!std.mem.startsWith(u8, resp.body, ev.want)) {
            std.debug.print("[lambda name clash] response: {s}\n", .{resp.body});
            return error.TestUnexpectedResult;
        }
        for ([_][]const u8{ "zig-out/lambda_unknown_columns.parquet", "zig-out/lambda_duplicate_select.parquet" }) |out| {
            if (readFileSlice(std.testing.allocator, out)) |bytes| {
                std.testing.allocator.free(bytes);
                return error.TestUnexpectedResult;
            } else |_| {}
        }
        try resp.replyAndClose(std.testing.allocator, 202, "", "");
    }
}

test "lambda names the input file a query could not read, and why" {
    try expectResponses("lambda bad input", &.{
        .{
            .body = "{\"inputs\":[\"zig-out/no such \\\"file\\\".parquet\"],\"aggregate\":\"count(*) AS n\"}",
            .want = "{\"error\":\"engine\",\"reason\":\"OpenFailed\"," ++
                "\"input\":\"zig-out/no such \\\"file\\\".parquet\",\"cause\":\"FileNotFound\",",
        },
        .{
            .body = "{\"inputs\":[\"build.zig\"],\"aggregate\":\"count(*) AS n\"}",
            .want = "{\"error\":\"engine\",\"reason\":\"NotParquet\",\"input\":\"build.zig\",\"cause\":",
        },
    });
}

test "lambda answers SQL, and names what it can't answer" {
    const escapes = "'ci/fixtures/parquet/json_escape.parquet'";
    const many = "'" ++ S3_FIXTURE ++ "'";
    try expectResponses("lambda sql", &.{
        .{
            .body = "{\"sql\":\"WITH t AS (SELECT s, count(*) AS n FROM " ++ escapes ++ " GROUP BY s) SELECT n, s FROM t ORDER BY s DESC LIMIT 2\"}",
            .want = "{\"ok\":true,\"ndjson\":\"{\\\"n\\\":1,\\\"s\\\":\\\"c\\\"}\\n{\\\"n\\\":1,\\\"s\\\":\\\"b\\\"}\\n\"",
        },
        .{ .body = "{\"sql\":\"SELECT no_such FROM " ++ escapes ++ "\"}", .want = "\"error\":\"engine\",\"reason\":\"UnknownColumn\"" },
        .{ .body = "{\"sql\":\"SELECT s FROM " ++ escapes ++ "\",\"aggregate\":\"count(*)\"}", .want = "ConflictingSqlFields" },
        .{ .body = "{\"sql\":\"SELECT count(*) FROM " ++ many ++ "\",\"row_groups\":[[0,1]]}", .want = "\"error\":" },
        // 1600 times 1600 rows are far more than 6 MB of text.
        .{ .body = "{\"sql\":\"SELECT a.n, b.n AS m FROM " ++ many ++ " a CROSS JOIN " ++ many ++ " b\"}", .want = "\"error\":\"result_too_large\"" },
        .{ .body = "{\"sql\":\"SELECT count(*) AS n FROM " ++ many ++ "\"}", .want = "\"ndjson\":\"{\\\"n\\\":1600}\\n\"" },
    });
}

test "lambda row_groups ranges split one file into answers that add up" {
    // full_match.parquet: 8 row groups of 200 rows; n is NULL in 2 of every 5 rows (DuckDB: rows 0..599 hold 320
    // non-null n summing to 288000, min 3, max 1797).
    const a = std.testing.allocator;
    var server = try FakeServer.start();
    defer server.deinit();
    const endpoint = try std.fmt.allocPrint(a, "127.0.0.1:{d}", .{server.port});
    defer a.free(endpoint);
    var child = try spawnLambda(a, endpoint);
    defer killChild(&child);

    const f = "\"inputs\":[\"" ++ S3_FIXTURE ++ "\"]";
    const agg = "\"aggregate\":\"count(*) AS c, count(n) AS cn, sum(n) AS sn, min(n) AS mn, max(n) AS xn\"";
    const whole = try invoke(&server, a, "{" ++ f ++ "," ++ agg ++ "}");
    defer a.free(whole);
    const all = try invoke(&server, a, "{" ++ f ++ ",\"row_groups\":[[0,8]]," ++ agg ++ "}");
    defer a.free(all);
    const head = try invoke(&server, a, "{" ++ f ++ ",\"row_groups\":[[0,3]]," ++ agg ++ "}");
    defer a.free(head);
    const empty = try invoke(&server, a, "{" ++ f ++ ",\"row_groups\":[[3,3]]," ++ agg ++ "}");
    defer a.free(empty);
    const past = try invoke(&server, a, "{" ++ f ++ ",\"row_groups\":[[6,9]]," ++ agg ++ "}");
    defer a.free(past);
    const backwards = try invoke(&server, a, "{" ++ f ++ ",\"row_groups\":[[3,2]]," ++ agg ++ "}");
    defer a.free(backwards);
    const short = try invoke(&server, a, "{\"inputs\":[\"" ++ S3_FIXTURE ++ "\",\"" ++ S3_FIXTURE ++
        "\"],\"row_groups\":[[0,1]]," ++ agg ++ "}");
    defer a.free(short);

    const checks = [_]struct { got: []const u8, want: []const u8 }{
        .{ .got = all, .want = aggMember(whole) orelse "<no agg>" },
        .{ .got = head, .want = "\"agg\":{\"c\":600,\"cn\":320,\"sn\":288000,\"mn\":3,\"xn\":1797}" },
        .{ .got = empty, .want = "\"agg\":{\"c\":0,\"cn\":0,\"sn\":null,\"mn\":null,\"xn\":null}" },
        .{ .got = past, .want = "\"reason\":\"RowGroupOutOfRange\",\"input\":\"" ++ S3_FIXTURE ++ "\"" },
        .{ .got = backwards, .want = "\"field\":\"row_groups\"" },
        .{ .got = short, .want = "\"field\":\"row_groups\"" },
    };
    for (checks, 0..) |c, i| if (std.mem.indexOf(u8, c.got, c.want) == null) {
        std.debug.print("[lambda row_groups] case {d}: {s}\n  want {s}\n", .{ i, c.got, c.want });
        return error.TestUnexpectedResult;
    };
}

const S3_AGG = "\"aggregate\":\"count(*) AS c, sum(x) AS sx, min(s) AS ms, max(n) AS mn, sum(u) AS su\"";
const S3_FIXTURE = "ci/fixtures/parquet/full_match.parquet";

test "lambda answers back-to-back S3 queries without running out of read workers" {
    // Eight inputs fill both read stages to the worker limit: eight metadata fetches, then eight range fetches, on one
    // executor. The fetch stage used to be rejected with ConcurrencyUnavailable whenever a metadata worker had finished
    // but was still counted busy.
    const a = std.testing.allocator;
    const object = try paddedParquet(a, S3_FIXTURE, 128 * 1024);
    defer a.free(object);
    var s3: FakeS3 = undefined;
    try s3.start(object, 0);
    defer s3.deinit();

    var server = try FakeServer.start();
    defer server.deinit();
    const endpoint = try std.fmt.allocPrint(a, "127.0.0.1:{d}", .{server.port});
    defer a.free(endpoint);
    var child = try spawnLambdaForS3(a, endpoint, &s3);
    defer killChild(&child);
    if (child.id) |pid| pinToOneCpu(pid);

    const f = "\"" ++ S3_FIXTURE ++ "\"";
    const local = try invoke(&server, a, "{\"inputs\":[" ++ f ++ "," ++ f ++ "," ++ f ++ "," ++ f ++ "," ++ f ++ "," ++
        f ++ "," ++ f ++ "," ++ f ++ "]," ++ S3_AGG ++ "}");
    defer a.free(local);
    const want = aggMember(local) orelse {
        std.debug.print("[s3 back-to-back] local reference failed: {s}\n", .{local});
        return error.TestUnexpectedResult;
    };

    const body = "{\"inputs\":[\"s3://bkt/f0.parquet\",\"s3://bkt/f1.parquet\",\"s3://bkt/f2.parquet\"," ++
        "\"s3://bkt/f3.parquet\",\"s3://bkt/f4.parquet\",\"s3://bkt/f5.parquet\",\"s3://bkt/f6.parquet\"," ++
        "\"s3://bkt/f7.parquet\"]," ++ S3_AGG ++ "}";
    for (0..60) |i| {
        const resp = try invoke(&server, a, body);
        defer a.free(resp);
        const got = aggMember(resp) orelse "";
        if (!std.mem.eql(u8, got, want)) {
            std.debug.print("[s3 back-to-back] invocation {d}: {s}\n  want {s}\n", .{ i, resp, want });
            return error.TestUnexpectedResult;
        }
    }
}

test "an S3 query over an object with a corrupt footer fails and frees all it made" {
    // The error left openInputs after its connection pool was made, and only a successful return freed it.
    const a = std.testing.allocator;
    const object = try paddedParquet(a, S3_FIXTURE, 128 * 1024);
    defer a.free(object);
    const footer_len = std.mem.readInt(u32, object[object.len - 8 ..][0..4], .little);
    @memset(object[object.len - 8 - footer_len ..][0..16], 0xff);
    var s3: FakeS3 = undefined;
    try s3.start(object, 0);
    defer s3.deinit();
    const res = try runCliOnS3(a, &s3, &.{ "query", "s3://bkt/f.parquet", "--aggregate", "count(*) AS c" });
    defer a.free(res.stdout);
    defer a.free(res.stderr);
    if ((res.term == .exited and res.term.exited == 0) or std.mem.indexOf(u8, res.stderr, "leaked") != null) {
        std.debug.print("[s3 corrupt footer] {any}\nstderr: {s}\n", .{ res.term, res.stderr });
        return error.TestUnexpectedResult;
    }
}

/// Run the CLI with its `s3://` inputs resolved to `s3`.
fn runCliOnS3(a: std.mem.Allocator, s3: *const FakeS3, args: []const []const u8) !std.process.RunResult {
    var url_buf: [64]u8 = undefined;
    const url = try std.fmt.bufPrint(&url_buf, "http://127.0.0.1:{d}", .{s3.port});
    var env_map: std.process.Environ.Map = .{ .allocator = a, .array_hash_map = .empty };
    defer env_map.deinit();
    try env_map.put("S3_ENDPOINT_URL", url);
    try env_map.put("S3_ACCESS_KEY_ID", "fake");
    try env_map.put("S3_SECRET_ACCESS_KEY", "fake");
    try env_map.put("S3_REGION", "us-east-1");
    try env_map.put("PATH", "/usr/bin:/bin");
    var argv: std.ArrayList([]const u8) = .empty;
    defer argv.deinit(a);
    try argv.append(a, CLI_BIN);
    try argv.appendSlice(a, args);
    return std.process.run(a, std.testing.io, .{ .argv = argv.items, .environ_map = &env_map });
}

test "an S3 query whose every row group prunes frees all it fetched" {
    // Nothing is left to fetch past the footer, and the fetched tail used to leak on that path. The CLI's Debug
    // allocator reports leaks on stderr as it exits.
    const a = std.testing.allocator;
    const object = try paddedParquet(a, S3_FIXTURE, 128 * 1024);
    defer a.free(object);
    var s3: FakeS3 = undefined;
    try s3.start(object, 0);
    defer s3.deinit();

    for ([_][]const u8{ "ts < 0", "ts < 0 OR ts > 1000000" }) |filter| {
        const res = try runCliOnS3(a, &s3, &.{ "query", "s3://bkt/f.parquet", "--filter", filter, "--aggregate", "count(*) AS c" });
        defer a.free(res.stdout);
        defer a.free(res.stderr);
        if (res.term != .exited or res.term.exited != 0 or std.mem.indexOf(u8, res.stderr, "leaked") != null) {
            std.debug.print("[s3 all pruned] {s}: {any}\nstdout: {s}\nstderr: {s}\n", .{ filter, res.term, res.stdout, res.stderr });
            return error.TestUnexpectedResult;
        }
        try std.testing.expect(std.mem.indexOf(u8, res.stdout, "0") != null);
    }
}

test "lambda reopens S3 connections the server dropped while it sat idle, without backing off" {
    // The server drops a connection after 1500 ms idle. A second query 2500 ms later finds every pooled connection
    // dead (younger than the pool's 4 s idle timeout, so still offered for reuse) and must retry each at once on a new
    // connection. A third query after more than the idle timeout must not try them at all. The drop is long next to
    // one query, so only these sleeps can outlast it: at 150 ms a slow host's own pauses between a query's requests
    // also did, and its retries then counted against the third query.
    const a = std.testing.allocator;
    const object = try paddedParquet(a, S3_FIXTURE, 128 * 1024);
    defer a.free(object);
    var s3: FakeS3 = undefined;
    try s3.start(object, 1500);
    defer s3.deinit();

    var server = try FakeServer.start();
    defer server.deinit();
    const endpoint = try std.fmt.allocPrint(a, "127.0.0.1:{d}", .{server.port});
    defer a.free(endpoint);
    var child = try spawnLambdaForS3(a, endpoint, &s3);
    defer killChild(&child);

    const body = "{\"inputs\":[\"s3://bkt/f0.parquet\",\"s3://bkt/f1.parquet\",\"s3://bkt/f2.parquet\"," ++
        "\"s3://bkt/f3.parquet\"]," ++ S3_AGG ++ "}";
    const first = try invoke(&server, a, body);
    defer a.free(first);
    const want = aggMember(first) orelse {
        std.debug.print("[s3 idle] first query failed: {s}\n", .{first});
        return error.TestUnexpectedResult;
    };

    const Step = struct { idle_ms: u64, stale: bool };
    for ([_]Step{ .{ .idle_ms = 2500, .stale = true }, .{ .idle_ms = 4300, .stale = false } }) |step| {
        const ts: posix.timespec = .{ .sec = @intCast(step.idle_ms / 1000), .nsec = @intCast((step.idle_ms % 1000) * std.time.ns_per_ms) };
        _ = sys.nanosleep(&ts, null);
        const resp = try invoke(&server, a, body);
        defer a.free(resp);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, resp, .{});
        defer parsed.deinit();
        const pool = parsed.value.object.get("pool") orelse return error.TestUnexpectedResult;
        const stale = pool.object.get("stale_retries").?.integer;
        const evicted = pool.object.get("idle_evictions").?.integer;
        const backoff = pool.object.get("backoff_retries").?.integer;
        const ok = std.mem.eql(u8, aggMember(resp) orelse "", want) and backoff == 0 and
            if (step.stale) stale > 0 and evicted == 0 else stale == 0 and evicted > 0;
        if (!ok) {
            std.debug.print("[s3 idle] after {d} ms idle: {s}\n  want {s}\n", .{ step.idle_ms, resp, want });
            return error.TestUnexpectedResult;
        }
    }
    try std.testing.expect(s3.idle_closes.load(.monotonic) > 0);
}

test "the connections that the lambda opens at its start serve its first query" {
    const a = std.testing.allocator;
    const object = try paddedParquet(a, S3_FIXTURE, 128 * 1024);
    defer a.free(object);
    var s3: FakeS3 = undefined;
    try s3.start(object, 0);
    defer s3.deinit();
    var server = try FakeServer.start();
    defer server.deinit();
    const endpoint = try std.fmt.allocPrint(a, "127.0.0.1:{d}", .{server.port});
    defer a.free(endpoint);
    var child = try spawnLambdaForS3(a, endpoint, &s3);
    defer killChild(&child);

    // The runtime's first request comes once they are on their way. They need a moment to be there.
    var poll = try server.acceptRequest(a);
    const moment: posix.timespec = .{ .sec = 0, .nsec = 500 * std.time.ns_per_ms };
    _ = sys.nanosleep(&moment, null);
    try poll.replyAndClose(a, 200, "Lambda-Runtime-Aws-Request-Id: req-s3\r\nContent-Type: application/json\r\n", "{\"inputs\":[\"s3://bkt/f0.parquet\"]," ++ S3_AGG ++ "}");
    var resp = try server.acceptRequest(a);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, resp.body, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    errdefer std.debug.print("{s}\n", .{resp.body});
    const pool = parsed.value.object.get("pool").?.object;
    // One that has waited for as long as that is one of those. Others may be opened beside them.
    try std.testing.expect(pool.get("max_idle_ms").?.integer >= 400);
    try resp.replyAndClose(a, 202, "", "");
}

const BLOOM_FIXTURE = "ci/fixtures/parquet/bloom_keys.parquet";

test "lambda prunes S3 row groups on Bloom filters and reuses the filters warm" {
    // The fixture's statistics prune no equality (tools/zpq-gen bloom); its Bloom filters prune all but the
    // group holding the key. Filters the 1 MiB suffix already holds are copied from it, so that cold probe makes
    // no HTTP GET. Filters outside the tail are fetched. By a case's third invocation a cached filter is not read
    // again.
    const a = std.testing.allocator;
    const object = try paddedParquet(a, BLOOM_FIXTURE, 128 * 1024);
    defer a.free(object);
    var s3: FakeS3 = undefined;
    try s3.start(object, 0);
    defer s3.deinit();

    var server = try FakeServer.start();
    defer server.deinit();
    const endpoint = try std.fmt.allocPrint(a, "127.0.0.1:{d}", .{server.port});
    defer a.free(endpoint);
    var child = try spawnLambdaForS3(a, endpoint, &s3);
    defer killChild(&child);

    // `cat` has no Bloom filter but every chunk is dictionary-encoded: the dictionaries prune it, read afresh each
    // time (only filters are kept warm).
    const Case = struct { filter: []const u8, kept: i64, by: []const u8 = "bloom_pruned" };
    for ([_]Case{
        .{ .filter = "id = 1000", .kept = 1 },
        .{ .filter = "id = 1001", .kept = 0 },
        .{ .filter = "s = 'key-001000'", .kept = 1 },
        .{ .filter = "id IN (1001, 1003, 1000)", .kept = 1 },
        .{ .filter = "cat = 'm-3'", .kept = 1, .by = "dict_pruned" },
    }) |c| {
        const agg = "\"aggregate\":\"count(*) AS n, sum(x) AS sx\"";
        const local_body = try std.fmt.allocPrint(
            a,
            "{{\"inputs\":[\"" ++ BLOOM_FIXTURE ++ "\"],\"filter\":\"{s}\"," ++ agg ++ "}}",
            .{c.filter},
        );
        defer a.free(local_body);
        const local = try invoke(&server, a, local_body);
        defer a.free(local);
        const want = aggMember(local) orelse return error.TestUnexpectedResult;
        const s3_body = try std.fmt.allocPrint(
            a,
            "{{\"inputs\":[\"s3://bkt/bloom.parquet\"],\"filter\":\"{s}\"," ++ agg ++ "}}",
            .{c.filter},
        );
        defer a.free(s3_body);
        // The very first invocation builds the warm cache and the next fills it; by a case's third no filter is read.
        for (0..3) |i| {
            const resp = try invoke(&server, a, s3_body);
            defer a.free(resp);
            const parsed = try std.json.parseFromSlice(std.json.Value, a, resp, .{});
            defer parsed.deinit();
            const m = parsed.value.object.get("membership") orelse return error.TestUnexpectedResult;
            const pruned = m.object.get(c.by).?.integer;
            const requests = m.object.get("requests").?.integer;
            const warm = std.mem.eql(u8, c.by, "bloom_pruned");
            // A suffix-served cold probe has requests == 0, which is the right answer. By the third invocation a
            // cached Bloom filter is not fetched again.
            const warm_ok = i < 2 or !warm or requests == 0;
            const ok = std.mem.eql(u8, aggMember(resp) orelse "", want) and pruned == 8 - c.kept and warm_ok;
            if (!ok) {
                std.debug.print("[s3 bloom] {s} invocation {d}: {s}\n  want {s}\n", .{ c.filter, i, resp, want });
                return error.TestUnexpectedResult;
            }
        }
    }
}

fn readFileSlice(allocator: std.mem.Allocator, path: []const u8) ![]u8 {
    return std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, allocator, .unlimited);
}

// ============================================================
// Raw syscall helpers
// ============================================================

/// A TCP socket listening on a kernel-chosen 127.0.0.1 port.
fn listenLocal(backlog: u31) !struct { fd: posix.fd_t, port: u16 } {
    const fd = try sysSocket();
    errdefer sysClose(fd);
    // SO_REUSEADDR so re-running tests doesn't hit TIME_WAIT.
    const yes: c_int = 1;
    _ = sys.setsockopt(fd, posix.SOL.SOCKET, posix.SO.REUSEADDR, std.mem.asBytes(&yes), @sizeOf(c_int));
    var addr: posix.sockaddr.in = .{ .port = 0, .addr = std.mem.nativeToBig(u32, 0x7f000001) };
    var len: posix.socklen_t = @sizeOf(posix.sockaddr.in);
    if (posix.errno(sys.bind(fd, @ptrCast(&addr), len)) != .SUCCESS) return error.BindFailed;
    if (posix.errno(sys.listen(fd, backlog)) != .SUCCESS) return error.ListenFailed;
    if (posix.errno(sys.getsockname(fd, @ptrCast(&addr), &len)) != .SUCCESS) return error.GetsocknameFailed;
    return .{ .fd = fd, .port = std.mem.bigToNative(u16, addr.port) };
}

/// Returns a thread blocked in `accept` on the 127.0.0.1 `port` by connecting to it once; the acceptor checks its stop
/// flag first. Shutting the listening socket down would wake it on Linux only: on Darwin it fails and `accept` waits on.
fn wakeAccept(port: u16) void {
    const fd = sysSocket() catch return;
    defer sysClose(fd);
    const addr: posix.sockaddr.in = .{ .port = std.mem.nativeToBig(u16, port), .addr = std.mem.nativeToBig(u32, 0x7f000001) };
    _ = sys.connect(fd, @ptrCast(&addr), @sizeOf(posix.sockaddr.in));
}

// Darwin has no SOCK_CLOEXEC or accept4: the flag is set after. Either way no spawned child inherits a test socket.
const cloexec = if (builtin.os.tag == .linux) posix.SOCK.CLOEXEC else 0;

fn sysSocket() !posix.fd_t {
    const r = sys.socket(posix.AF.INET, posix.SOCK.STREAM | cloexec, posix.IPPROTO.TCP);
    if (posix.errno(r) != .SUCCESS) return error.SocketFailed;
    const fd: posix.fd_t = @intCast(r);
    if (builtin.os.tag != .linux) _ = sys.fcntl(fd, posix.F.SETFD, @as(c_int, posix.FD_CLOEXEC));
    return fd;
}

fn sysAccept(listen_fd: posix.fd_t) !posix.fd_t {
    const r = if (builtin.os.tag == .linux) sys.accept4(listen_fd, null, null, cloexec) else sys.accept(listen_fd, null, null);
    if (posix.errno(r) != .SUCCESS) return error.AcceptFailed;
    const fd: posix.fd_t = @intCast(r);
    if (builtin.os.tag != .linux) _ = sys.fcntl(fd, posix.F.SETFD, @as(c_int, posix.FD_CLOEXEC));
    if (@hasDecl(posix.SO, "NOSIGPIPE")) {
        const one: c_int = 1;
        _ = sys.setsockopt(fd, posix.SOL.SOCKET, posix.SO.NOSIGPIPE, std.mem.asBytes(&one), @sizeOf(c_int));
    }
    return fd;
}

fn sysClose(fd: posix.fd_t) void {
    _ = sys.close(fd);
}

test "lambda profiles an S3 query: requests, coalescing and footer fetches land in the summary" {
    const a = std.testing.allocator;
    // Past the 1 MiB footer probe, so each file's chunks are outside the suffix and fetched as ranges.
    const object = try paddedParquet(a, S3_FIXTURE, 1 << 20);
    defer a.free(object);
    var s3: FakeS3 = undefined;
    try s3.start(object, 0);
    defer s3.deinit();

    var server = try FakeServer.start();
    defer server.deinit();
    const endpoint = try std.fmt.allocPrint(a, "127.0.0.1:{d}", .{server.port});
    defer a.free(endpoint);
    var child = try spawnLambdaForS3(a, endpoint, &s3);
    defer killChild(&child);

    const plain = "{\"inputs\":[\"s3://bkt/f0.parquet\",\"s3://bkt/f1.parquet\"]," ++ S3_AGG ++ ",\"profile\":true";
    // Cold, then warm: the second revalidates its cached footers, with or without `row_groups`.
    for ([_][]const u8{ plain ++ "}", plain ++ ",\"row_groups\":[null,null]}" }) |body| for (0..2) |_| {
        const resp = try invoke(&server, a, body);
        defer a.free(resp);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, resp, .{});
        defer parsed.deinit();
        const prof = parsed.value.object.get("profile") orelse {
            std.debug.print("[s3 profile] no profile member: {s}\n", .{resp});
            return error.TestUnexpectedResult;
        };
        const io = prof.object.get("io").?.object;
        // One suffix per file plus at least one coalesced column range per file.
        try std.testing.expect(io.get("gets").?.integer >= 4);
        try std.testing.expect(io.get("bytes").?.integer > 0);
        try std.testing.expect(io.get("merged").?.integer >= 2);
        try std.testing.expect(io.get("ranges").?.integer >= io.get("merged").?.integer);
        try std.testing.expect(prof.object.get("phases").?.object.get("io") != null);
        try std.testing.expect(prof.object.get("meta").?.object.get("s3_preconnect_ns").? == .integer);
        try std.testing.expect(resp.len < 64 * 1024);
    };
}

test "lambda profile honors the request memory budget without changing the answer" {
    const a = std.testing.allocator;
    var server = try FakeServer.start();
    defer server.deinit();
    const endpoint = try std.fmt.allocPrint(a, "127.0.0.1:{d}", .{server.port});
    defer a.free(endpoint);
    var child = try spawnLambda(a, endpoint);
    defer killChild(&child);
    const resp = try invoke(&server, a, "{\"inputs\":[\"ci/fixtures/parquet/json_escape.parquet\"]," ++
        "\"aggregate\":\"count(*) AS n\",\"profile\":true,\"max_memory\":1048576}");
    defer a.free(resp);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, resp, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(i64, 3), parsed.value.object.get("agg").?.object.get("n").?.integer);
    const prof = parsed.value.object.get("profile").?.object;
    const cap = prof.get("event_cap").?.integer;
    try std.testing.expect(cap > 0 and cap < 1024);
    try std.testing.expect(prof.get("events").?.integer <= cap + 4096);
}

test "many files keep a count under the loose rss bound in a fresh process" {
    const a = std.testing.allocator;
    // Same shape as the unit test: 48 copies, a 1 MiB pad so the suffix is real, 16 MiB budget, two workers.
    // The child's ru_maxrss is that process's own high-water. The unit binary's VmHWM is not, because it is the
    // lifetime peak of every test that ran before this one.
    const object = try paddedParquet(a, "ci/fixtures/parquet/group_order.parquet", 1 << 20);
    defer a.free(object);
    var s3: FakeS3 = undefined;
    try s3.start(object, 0);
    defer s3.deinit();

    const n_files: usize = 48;
    const budget: u64 = 16 << 20;
    var url_buf: [64]u8 = undefined;
    const endpoint = try std.fmt.bufPrint(&url_buf, "http://127.0.0.1:{d}", .{s3.port});
    var env_map: std.process.Environ.Map = .{ .allocator = a, .array_hash_map = .empty };
    defer env_map.deinit();
    try env_map.put("S3_ENDPOINT_URL", endpoint);
    try env_map.put("S3_ACCESS_KEY_ID", "fake");
    try env_map.put("S3_SECRET_ACCESS_KEY", "fake");
    try env_map.put("S3_REGION", "us-east-1");
    try env_map.put("PATH", "/usr/bin:/bin");

    var arena_state = std.heap.ArenaAllocator.init(a);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var argv: std.ArrayList([]const u8) = .empty;
    try argv.append(arena, CLI_BIN);
    try argv.append(arena, "query");
    for (0..n_files) |i| {
        try argv.append(arena, try std.fmt.allocPrint(arena, "s3://bkt/p{d}.parquet", .{i}));
    }
    try argv.appendSlice(arena, &.{ "--aggregate", "count(*) AS n", "--max-memory", "16MB", "-j", "2" });

    var child = try std.process.spawn(std.testing.io, .{
        .argv = argv.items,
        .environ_map = &env_map,
        .stdin = .ignore,
        .stdout = .pipe,
        .stderr = .pipe,
        .request_resource_usage_statistics = true,
    });
    defer child.kill(std.testing.io);

    var multi_reader_buffer: std.Io.File.MultiReader.Buffer(2) = undefined;
    var multi_reader: std.Io.File.MultiReader = undefined;
    multi_reader.init(a, std.testing.io, multi_reader_buffer.toStreams(), &.{ child.stdout.?, child.stderr.? });
    defer multi_reader.deinit();
    while (multi_reader.fill(4096, .none)) |_| {
        // Drain both pipes until the child closes them.
    } else |err| switch (err) {
        error.EndOfStream => {},
        else => |e| return e,
    }
    try multi_reader.checkAnyError();
    const term = try child.wait(std.testing.io);
    const stdout = try multi_reader.toOwnedSlice(0);
    defer a.free(stdout);
    const stderr = try multi_reader.toOwnedSlice(1);
    defer a.free(stderr);
    const exited_ok = if (term == .exited) term.exited == 0 else false;
    if (!exited_ok or std.mem.indexOf(u8, stdout, "\"n\":576000") == null) {
        std.debug.print("[rss bound] {any}\nstdout: {s}\nstderr: {s}\n", .{ term, stdout, stderr });
        return error.TestUnexpectedResult;
    }
    const rss = child.resource_usage_statistics.getMaxRss() orelse return error.TestUnexpectedResult;
    try std.testing.expect(rss <= budget + (56 << 20));
}
