//! In-process, plain-HTTP, path-style S3 stand-in for unit tests. Serves CreateMultipartUpload, UploadPart,
//! CompleteMultipartUpload, AbortMultipartUpload, ListMultipartUploads, HEAD and single-object PUT from memory, and
//! ranged GETs of objects a test registers with `serveBytes`, one thread per connection. `drop` makes it lose the
//! response to one matching request, the way a response lost on the network looks to the client: the server applies
//! the request (or, with `apply_dropped = false`, does not) and then resets the connection without sending a byte.
//! `stall` makes it go silent on matching requests while keeping the connection open, the way a stuck server or
//! network path looks: before the response, part-way through its headers or its body, or (for a request with a body)
//! without reading that body, so the client's send blocks. `fail` makes it refuse matching requests with an error
//! status and S3 error code, without applying them.
//!
//! Test-only: imported from tests, never from the engine.

const std = @import("std");
const posix = if (@import("builtin").os.tag == .windows) @import("win_test_socket.zig") else std.posix;
const Md5 = std.crypto.hash.Md5;
const Connections = @import("fake_connections.zig").Connections;

pub const Upload = struct {
    key: []u8,
    id: []u8,
    initiated_s: i64,
    parts: std.ArrayList(Part) = .empty,
};

pub const Part = struct { number: u32, md5: [Md5.digest_length]u8, crc32: [8]u8 };

pub const Object = struct {
    key: []u8,
    etag: []u8,
    len: usize,
    /// The bytes a GET reads, borrowed from the test (`serveBytes`); null for objects only written.
    data: ?[]const u8 = null,
};

pub const FakeS3 = struct {
    allocator: std.mem.Allocator,
    listen_fd: posix.fd_t,
    port: u16,
    /// `deinit` writes to `stop[0]`; the accept thread polls `stop[1]`, and writes to it once it has stopped.
    stop: [2]posix.fd_t,
    accept_thread: std.Thread = undefined,
    connections: Connections = .{},
    /// How many there ever were.
    conns: usize = 0,

    /// Guards everything below.
    busy: std.Io.Mutex = .init,
    uploads: std.ArrayList(Upload) = .empty,
    objects: std.ArrayList(Object) = .empty,
    next_id: u32 = 1,
    /// Substring of "METHOD target" whose next response is lost.
    drop: ?[]const u8 = null,
    apply_dropped: bool = true,
    dropped: u32 = 0,
    /// When set, object GETs past this many are refused (403), as a revoked credential or a deleted object would be.
    gets_allowed: ?u32 = null,
    gets: u32 = 0,
    /// Where each object GET began and ended, as far as the list has room.
    ranges: std.ArrayList([2]usize) = .empty,
    ignore_if_match: bool = false,
    /// Answer an If-None-Match for a version that is no longer there with the whole object (200), whatever the Range.
    changed_comes_whole: bool = false,
    reject_if_match: ?u16 = null,
    get_etag: enum { always, omit, omit_conditional, weak_range, weak, bare } = .always,
    /// The ETag of every object GET whatever it is of, as it goes into the header.
    tag: ?[]const u8 = null,
    /// Send no ETag with a 304.
    silent_304: bool = false,
    /// The Last-Modified of every object GET, if any.
    modified: ?[]const u8 = null,
    /// Object byte ranges served by GETs, for metadata-only and range-planning assertions.
    get_bytes: u64 = 0,
    lowest_get_offset: ?usize = null,
    /// Once that many bytes were served, the next object GET finds another version of what it asks for.
    changes_after: ?u64 = null,
    /// Substring of "METHOD target" on whose next `stalls_left` matches the server goes silent (`stall_at`), holding
    /// the connection open until the client closes it or the server stops.
    stall: ?[]const u8 = null,
    stall_at: StallAt = .mid_body,
    stalls_left: u32 = 1,
    /// Matching requests let through before the stalls start (the footer read, say, to stall a ranged fetch after it).
    stall_skip: u32 = 0,
    /// When set, only a request for an explicit byte range at least this long matches: a column-chunk fetch, not the
    /// footer read (a suffix range) or a short header read.
    stall_min_len: usize = 0,
    stalled: u32 = 0,
    trickle_ms: u32 = 60,
    /// Substring of "METHOD target" whose next `fails_left` matches are refused with `fail_status` and `fail_code`,
    /// unapplied.
    fail: ?[]const u8 = null,
    fail_status: u16 = 503,
    fail_code: []const u8 = "SlowDown",
    fail_body: ?[]const u8 = null,
    /// Raw response head for framing tests, followed by fail_body. Leave the socket open.
    fail_response_head: ?[]const u8 = null,
    fails_left: u32 = 1,
    /// `fail` refuses nothing until this many data GETs have been served.
    fail_after_gets: u32 = 0,
    /// When set, a CompleteMultipartUpload answers 200 at once and then a space every `complete_keepalive_every_ms`
    /// for this long before its result, as S3 does while it assembles a large object.
    complete_keepalive_ms: u32 = 0,
    complete_keepalive_every_ms: u32 = 1000,
    failed: u32 = 0,
    /// CreateMultipartUpload requests received, whatever became of them.
    creates: u32 = 0,
    lists: u32 = 0,
    list_page_size: usize = 0,
    list_body: ?[]const u8 = null,
    list_unframed: bool = false,
    list_false_with_token: bool = false,
    sessions: u32 = 0,
    session_bad_signature: bool = false,
    hold_session: bool = false,
    session_arrived: std.atomic.Value(bool) = .init(false),
    release_session: std.atomic.Value(bool) = .init(false),
    require_session: bool = false,
    redirect_status: u16 = 0,
    redirect_location: []const u8 = "",
    requests_seen: std.atomic.Value(u32) = .init(0),
    /// Answer a CreateMultipartUpload 200, having applied it, with a body that carries no UploadId.
    create_unreadable: bool = false,
    /// Set by `deinit`: stalled connection threads stop waiting.
    stopping: std.atomic.Value(bool) = .init(false),
    /// Expire the client's next blocked socket wait on `tls`'s test clock. Only that request may be in flight;
    /// the client consumes the expiry once, so partial writes and retries cannot race server-side clock ticks.
    expire_virtual_deadline: bool = false,
    /// When set, a data GET is counted in `gets_arrived` and not answered until `release_gets`. `release_one_get`
    /// lets exactly one of those answers go out, so a test can open the data-wave gate and watch the rest start.
    hold_gets: bool = false,
    /// Minimum response body length (bytes) required for `hold_gets` to block a GET.
    hold_min_len: usize = 0,
    gets_arrived: std.atomic.Value(u32) = .init(0),
    /// Data GETs currently blocked in `hold_gets`, and the most that were blocked at once.
    gets_waiting: std.atomic.Value(u32) = .init(0),
    max_waiting: std.atomic.Value(u32) = .init(0),
    release_gets: std.atomic.Value(bool) = .init(false),
    release_one_get: std.atomic.Value(bool) = .init(false),
    /// While it isn't zero, requests for the ends of objects are answered from the last of so many objects to the
    /// first. Each waits until those behind it have their answer.
    backwards: std.atomic.Value(u32) = .init(0),
    /// Per-part upload delays (ms) for odd/even part numbers, slept outside the mutex so parts overlap and can
    /// complete out of order.
    part_delay_odd_ms: u32 = 0,
    part_delay_even_ms: u32 = 0,
    max_part_completed: u32 = 0,
    part_out_of_order: u32 = 0,
    /// When > 0, every Nth UploadPart request fails with alternating 500 InternalError and 503 SlowDown.
    fail_every_nth_part: u32 = 0,
    part_puts_seen: u32 = 0,
    part_5xx_sent: u32 = 0,
    /// Substring of "METHOD target" whose next `trickle_req_left` matches read the request body in chunks of
    /// `trickle_req_chunk`, advancing `tls`'s test clock by `trickle_req_advance_ms` per chunk.
    trickle_req_body: ?[]const u8 = null,
    trickle_req_chunk: usize = 0,
    trickle_req_advance_ms: u64 = 0,
    trickle_req_left: u32 = 1,
    trickled_req: u32 = 0,

    pub const StallAt = enum {
        /// No byte of the response.
        before_headers,
        /// Part of the status line.
        mid_headers,
        /// The headers and half the body.
        mid_body,
        /// The request's head is read but not its body: a large body (an UploadPart) fills the socket buffers and
        /// the client's send blocks.
        request_body,
        /// Not a stall: the whole response, its body in eight pieces `trickle_ms` apart, slower in all than a
        /// client's idle timeout but never silent for that long.
        trickle,
    };

    pub fn start(self: *FakeS3, allocator: std.mem.Allocator) !void {
        var stop: [2]posix.fd_t = undefined;
        if (posix.errno(posix.system.socketpair(posix.AF.UNIX, posix.SOCK.STREAM, 0, &stop)) != .SUCCESS)
            return error.SkipZigTest;
        errdefer for (stop) |fd| {
            _ = posix.system.close(fd);
        };
        const rc = posix.system.socket(posix.AF.INET, posix.SOCK.STREAM, posix.IPPROTO.TCP);
        if (posix.errno(rc) != .SUCCESS) return error.SkipZigTest;
        const fd: posix.fd_t = @intCast(rc);
        errdefer _ = posix.system.close(fd);
        var addr: posix.sockaddr.in = .{ .port = 0, .addr = std.mem.nativeToBig(u32, 0x7f000001) };
        var len: posix.socklen_t = @sizeOf(posix.sockaddr.in);
        if (posix.errno(posix.system.bind(fd, @ptrCast(&addr), len)) != .SUCCESS) return error.SkipZigTest;
        if (posix.errno(posix.system.listen(fd, 64)) != .SUCCESS) return error.SkipZigTest;
        if (posix.errno(posix.system.getsockname(fd, @ptrCast(&addr), &len)) != .SUCCESS) return error.SkipZigTest;
        self.* = .{ .allocator = allocator, .listen_fd = fd, .port = std.mem.bigToNative(u16, addr.port), .stop = stop };
        self.accept_thread = try std.Thread.spawn(.{}, acceptLoop, .{self});
    }

    /// Call once the client side has closed its connections.
    ///
    /// The accept thread is stopped by a byte on a socketpair it polls alongside the listening socket: shutting that
    /// socket down wakes a blocked accept on Linux but not on macOS. Connection threads are woken by shutting their
    /// sockets down, which does work everywhere. A thread that still has not stopped after `stop_timeout_ms` is a
    /// panic naming the server, not a test run that never ends; it cannot be abandoned, since it points into `self`.
    pub fn deinit(self: *FakeS3) void {
        self.stopping.store(true, .release);
        _ = posix.system.write(self.stop[0], "s", 1);
        if (!waitReadable(self.stop[0], stop_timeout_ms))
            std.debug.panic("fake_s3 on port {d}: the accept thread has not stopped {d} ms after deinit()", .{ self.port, stop_timeout_ms });
        self.accept_thread.join();
        self.connections.deinit();
        _ = posix.system.close(self.listen_fd);
        for (self.stop) |fd| _ = posix.system.close(fd);
        for (self.uploads.items) |*u| self.freeUpload(u);
        self.uploads.deinit(self.allocator);
        for (self.objects.items) |o| {
            self.allocator.free(o.key);
            self.allocator.free(o.etag);
        }
        self.objects.deinit(self.allocator);
    }

    pub fn lock(self: *FakeS3) void {
        self.busy.lockUncancelable(std.testing.io);
    }

    pub fn unlock(self: *FakeS3) void {
        self.busy.unlock(std.testing.io);
    }

    /// An open upload for `key` started `age_s` seconds ago, as if by another writer.
    pub fn addUpload(self: *FakeS3, key: []const u8, age_s: i64) !void {
        self.lock();
        defer self.unlock();
        _ = try self.createUpload(key, realtimeS() - age_s);
    }

    pub fn openUploadsFor(self: *FakeS3, key: []const u8) usize {
        self.lock();
        defer self.unlock();
        var n: usize = 0;
        for (self.uploads.items) |u| {
            if (std.mem.eql(u8, u.key, key)) n += 1;
        }
        return n;
    }

    /// Serve `data` (borrowed; it must outlive the server) as object `key` to GETs.
    pub fn serveBytes(self: *FakeS3, key: []const u8, data: []const u8) !void {
        var tag: [40]u8 = undefined;
        return self.serveVersion(key, data, std.fmt.bufPrint(&tag, "etag-{d}", .{data.len}) catch unreachable);
    }

    pub fn serveVersion(self: *FakeS3, key: []const u8, data: []const u8, etag: []const u8) !void {
        self.lock();
        defer self.unlock();
        try self.putObject(key, try self.allocator.dupe(u8, etag), data.len);
        for (self.objects.items) |*o| if (std.mem.eql(u8, o.key, key)) {
            o.data = data;
        };
    }

    pub fn object(self: *FakeS3, key: []const u8) ?Object {
        self.lock();
        defer self.unlock();
        for (self.objects.items) |o| if (std.mem.eql(u8, o.key, key)) return o;
        return null;
    }

    fn freeUpload(self: *FakeS3, u: *Upload) void {
        self.allocator.free(u.key);
        self.allocator.free(u.id);
        u.parts.deinit(self.allocator);
    }

    fn createUpload(self: *FakeS3, key: []const u8, initiated_s: i64) ![]const u8 {
        const id = try std.fmt.allocPrint(self.allocator, "upload-{d}", .{self.next_id});
        self.next_id += 1;
        try self.uploads.append(self.allocator, .{ .key = try self.allocator.dupe(u8, key), .id = id, .initiated_s = initiated_s });
        return id;
    }

    fn acceptLoop(self: *FakeS3) void {
        defer _ = posix.system.write(self.stop[1], "d", 1);
        while (Connections.next(self.listen_fd, self.stop[1])) |fd| {
            const small_rcvbuf = blk: {
                self.lock();
                defer self.unlock();
                break :blk (self.stall != null and self.stall_at == .request_body) or self.trickle_req_body != null;
            };
            if (small_rcvbuf) {
                // A small receive buffer, so a body this server does not read (or reads slowly) soon blocks the client's send.
                const small: c_int = 16 * 1024;
                _ = posix.system.setsockopt(fd, posix.SOL.SOCKET, posix.SO.RCVBUF, @ptrCast(&small), @sizeOf(c_int));
            }
            // A response goes out in several writes; without this, Nagle holds each later one for the client's delayed
            // ACK, about 40 ms a request, which a test fetching row group by row group pays hundreds of times.
            const one: c_int = 1;
            _ = posix.system.setsockopt(fd, posix.IPPROTO.TCP, posix.TCP.NODELAY, @ptrCast(&one), @sizeOf(c_int));
            if (@hasDecl(posix.SO, "NOSIGPIPE"))
                _ = posix.system.setsockopt(fd, posix.SOL.SOCKET, posix.SO.NOSIGPIPE, @ptrCast(&one), @sizeOf(c_int));
            self.conns += 1;
            self.connections.serve(self, fd);
        }
    }

    pub fn serveConn(self: *FakeS3, fd: posix.fd_t) void {
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(self.allocator);
        while (true) {
            // One request: head, then Content-Length bytes of body.
            const head_end = while (true) {
                if (std.mem.indexOf(u8, buf.items, "\r\n\r\n")) |i| break i;
                if (!readMore(self.allocator, fd, &buf)) return;
            };
            const body_len = contentLength(buf.items[0..head_end]);
            if (self.takeStall(buf.items[0..head_end], .request_body)) {
                self.holdSilent(fd);
                return;
            }
            if (self.takeTrickleReqBody(buf.items[0..head_end])) {
                if (!self.readTrickledBody(fd, &buf, head_end + 4 + body_len)) return;
            } else {
                while (buf.items.len < head_end + 4 + body_len) if (!readMore(self.allocator, fd, &buf)) return;
            }
            // Sliced only now: reading the body may have moved `buf`.
            const request = buf.items[0 .. head_end + 4 + body_len];
            const keep = self.handle(fd, request[0..head_end], request[head_end + 4 ..]) catch false;
            if (!keep) {
                // Reset rather than close: the client sees ECONNRESET or EOF with no response byte.
                const linger: extern struct { on: c_int, secs: c_int } = .{ .on = 1, .secs = 0 };
                _ = posix.system.setsockopt(fd, posix.SOL.SOCKET, posix.SO.LINGER, @ptrCast(&linger), @sizeOf(@TypeOf(linger)));
                _ = posix.system.shutdown(fd, posix.SHUT.RDWR);
                return;
            }
            const used = request.len;
            std.mem.copyForwards(u8, buf.items[0 .. buf.items.len - used], buf.items[used..]);
            buf.shrinkRetainingCapacity(buf.items.len - used);
        }
    }

    /// Whether the request with this head is the next to stall at `at` (and count it).
    fn takeStall(self: *FakeS3, head: []const u8, at: StallAt) bool {
        if (self.stall_at != at) return false;
        const line_end = std.mem.indexOf(u8, head, "\r\n") orelse head.len;
        const sp2 = std.mem.lastIndexOfScalar(u8, head[0..line_end], ' ') orelse return false;
        self.lock();
        defer self.unlock();
        const pat = self.stall orelse return false;
        if (std.mem.indexOf(u8, head[0..sp2], pat) == null) return false;
        if (self.stall_skip > 0) {
            self.stall_skip -= 1;
            return false;
        }
        self.stalled += 1;
        self.stalls_left -|= 1;
        if (self.stalls_left == 0) self.stall = null;
        return true;
    }

    fn takeTrickleReqBody(self: *FakeS3, head: []const u8) bool {
        const line_end = std.mem.indexOf(u8, head, "\r\n") orelse head.len;
        const sp2 = std.mem.lastIndexOfScalar(u8, head[0..line_end], ' ') orelse return false;
        self.lock();
        defer self.unlock();
        const pat = self.trickle_req_body orelse return false;
        if (std.mem.indexOf(u8, head[0..sp2], pat) == null) return false;
        self.trickled_req += 1;
        self.trickle_req_left -|= 1;
        if (self.trickle_req_left == 0) self.trickle_req_body = null;
        return true;
    }

    fn readTrickledBody(self: *FakeS3, fd: posix.fd_t, buf: *std.ArrayList(u8), target_len: usize) bool {
        const tls = @import("tls.zig");
        const chunk = @max(1, @min(self.trickle_req_chunk, 64 * 1024));
        const advance_ms = self.trickle_req_advance_ms;
        var tmp: [64 * 1024]u8 = undefined;
        var pending_bytes: usize = 0;
        while (buf.items.len < target_len) {
            if (self.stopping.load(.acquire)) return false;
            const want = @min(chunk, target_len - buf.items.len);
            const r = posix.system.read(fd, &tmp, want);
            if (posix.errno(r) != .SUCCESS or r == 0) return false;
            const got: usize = @intCast(r);
            buf.appendSlice(self.allocator, tmp[0..got]) catch return false;
            pending_bytes += got;
            if (pending_bytes >= chunk) {
                const steps = pending_bytes / chunk;
                pending_bytes %= chunk;
                tls.advanceTestClock(advance_ms * steps);
            }
        }
        return true;
    }

    /// Say nothing more on `fd`, without reading from it, until the client gives up and closes its end, or the server
    /// stops.
    fn holdSilent(self: *FakeS3, fd: posix.fd_t) void {
        if (self.expire_virtual_deadline) {
            const tls = @import("tls.zig");
            tls.expireNextTestWait();
        }
        Connections.hold(fd, &self.stopping);
    }

    /// Apply one request and answer it; false when the connection is to be dropped instead.
    fn handle(self: *FakeS3, fd: posix.fd_t, head: []const u8, body: []const u8) !bool {
        _ = self.requests_seen.fetchAdd(1, .monotonic);
        const line_end = std.mem.indexOf(u8, head, "\r\n") orelse head.len;
        const line = head[0..line_end];
        const sp1 = std.mem.indexOfScalar(u8, line, ' ') orelse return false;
        const sp2 = std.mem.lastIndexOfScalar(u8, line, ' ') orelse return false;
        const method = line[0..sp1];
        const target = line[sp1 + 1 .. sp2];
        const desc = line[0..sp2];

        self.lock();
        var locked = true;
        defer if (locked) self.unlock();
        var lose = false;
        stall_reply = null;
        if (std.mem.eql(u8, method, "POST") and std.mem.indexOf(u8, target, "?uploads") != null) self.creates += 1;
        if (self.fail) |pat| if (self.gets >= self.fail_after_gets and std.mem.indexOf(u8, desc, pat) != null) {
            self.failed += 1;
            self.fails_left -|= 1;
            if (self.fails_left == 0) self.fail = null;
            if (self.fail_response_head) |response_head| {
                try writeAll(fd, response_head);
                try writeAll(fd, self.fail_body.?);
                return true;
            }
            var err_buf: [256]u8 = undefined;
            const err_body = self.fail_body orelse try std.fmt.bufPrint(&err_buf, "<Error><Code>{s}</Code></Error>", .{self.fail_code});
            return self.reply(fd, false, self.fail_status, "", err_body, null);
        };
        const stalls_here = self.stall_at != .request_body and self.stall != null and
            std.mem.indexOf(u8, desc, self.stall.?) != null and
            (self.stall_min_len == 0 or (rangeLen(head) orelse 0) >= self.stall_min_len);
        if (stalls_here) {
            if (self.stall_skip > 0) {
                self.stall_skip -= 1;
            } else {
                self.stalled += 1;
                self.stalls_left -|= 1;
                if (self.stalls_left == 0) self.stall = null;
                stall_reply = self.stall_at;
            }
        }
        if (self.drop) |pat| if (std.mem.indexOf(u8, desc, pat) != null) {
            self.drop = null;
            self.dropped += 1;
            lose = true;
            if (!self.apply_dropped) return false;
        };

        var arena_state = std.heap.ArenaAllocator.init(self.allocator);
        defer arena_state.deinit();
        const a = arena_state.allocator();
        const q = std.mem.indexOfScalar(u8, target, '?');
        const path = target[0 .. q orelse target.len];
        const query = if (q) |i| target[i + 1 ..] else "";
        // Path-style: /bucket/key
        const after_bucket = std.mem.indexOfScalarPos(u8, path, 1, '/');
        const key = if (after_bucket) |i| try percentDecode(a, path[i + 1 ..]) else "";

        var status: u16 = 200;
        var extra: []const u8 = "";
        // The object's place among all, and whether its answer waits for those behind it.
        var place: u32 = 0;
        var waits = false;
        var resp_body: []const u8 = "";
        var advertised_len: ?usize = null;
        if (std.mem.eql(u8, method, "GET") and std.mem.eql(u8, query, "session")) {
            self.sessions += 1;
            const auth = header(head, "Authorization") orelse "";
            const mode = header(head, "x-amz-create-session-mode") orelse "";
            if (std.mem.indexOf(u8, auth, "/s3express/aws4_request") == null or
                !(std.mem.eql(u8, mode, "ReadOnly") or std.mem.eql(u8, mode, "ReadWrite"))) self.session_bad_signature = true;
            const hold = self.hold_session;
            self.session_arrived.store(true, .release);
            self.unlock();
            locked = false;
            while (hold and !self.release_session.load(.acquire) and !self.stopping.load(.acquire)) sleepMs(1);
            return self.reply(fd, lose, 200, "", "<CreateSessionResult><Credentials>" ++
                "<AccessKeyId>session-key</AccessKeyId><SecretAccessKey>session-secret</SecretAccessKey>" ++
                "<SessionToken>session-token</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration>" ++
                "</Credentials></CreateSessionResult>", null);
        } else if (self.require_session and (header(head, "Content-MD5") != null or header(head, "x-amz-s3session-token") == null or
            std.mem.indexOf(u8, header(head, "Authorization") orelse "", "/s3express/aws4_request") == null))
        {
            return self.reply(fd, lose, 403, "", "<Error><Code>AccessDenied</Code></Error>", null);
        } else if (self.redirect_status != 0) {
            const location = try std.fmt.allocPrint(a, "Location: {s}\r\n", .{self.redirect_location});
            return self.reply(fd, lose, self.redirect_status, location, "", null);
        } else if (std.mem.eql(u8, method, "GET") and param(query, "list-type") != null) {
            self.lists += 1;
            if (self.list_body) |raw| {
                if (self.list_unframed) {
                    self.unlock();
                    locked = false;
                    try writeAll(fd, "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n\r\n");
                    try writeAll(fd, raw);
                    return false;
                }
                resp_body = raw;
            } else {
                const prefix = try percentDecode(a, param(query, "prefix") orelse "");
                var matched: std.ArrayList(Object) = .empty;
                for (self.objects.items) |o| {
                    if (std.mem.startsWith(u8, o.key, prefix)) try matched.append(a, o);
                }
                const raw_start: usize = if (param(query, "continuation-token")) |tok|
                    std.fmt.parseInt(usize, try percentDecode(a, tok), 10) catch 0
                else
                    0;
                const start_idx = @min(matched.items.len, raw_start);
                const end_idx: usize = if (self.list_page_size > 0)
                    @min(matched.items.len, start_idx + self.list_page_size)
                else
                    matched.items.len;
                const truncated = end_idx < matched.items.len;
                var out: std.ArrayList(u8) = .empty;
                try out.print(a, "<ListBucketResult><IsTruncated>{s}</IsTruncated>", .{if (truncated and !self.list_false_with_token) "true" else "false"});
                for (matched.items[start_idx..end_idx]) |o| {
                    try out.print(a, "<Contents><Key>{s}</Key><Size>{d}</Size></Contents>", .{ try xmlEscape(a, o.key), o.len });
                }
                if (truncated) try out.print(a, "<NextContinuationToken>{d}</NextContinuationToken>", .{end_idx});
                try out.appendSlice(a, "</ListBucketResult>");
                resp_body = out.items;
            }
        } else if (std.mem.eql(u8, method, "POST") and param(query, "uploads") != null) {
            if (self.require_session and !std.mem.eql(u8, header(head, "x-amz-checksum-algorithm") orelse "", "CRC32"))
                return self.reply(fd, lose, 400, "", "<Error><Code>InvalidRequest</Code></Error>", null);
            const id = try self.createUpload(key, realtimeS());
            resp_body = if (self.create_unreadable)
                "<InitiateMultipartUploadResult/>"
            else
                try std.fmt.allocPrint(a, "<InitiateMultipartUploadResult><UploadId>{s}</UploadId>" ++
                    "</InitiateMultipartUploadResult>", .{id});
        } else if (std.mem.eql(u8, method, "PUT") and param(query, "uploadId") != null) {
            self.part_puts_seen += 1;
            if (self.fail_every_nth_part > 0 and self.part_puts_seen % self.fail_every_nth_part == 0) {
                self.part_5xx_sent += 1;
                const err_status: u16 = if (self.part_5xx_sent % 2 == 1) 500 else 503;
                const err_code: []const u8 = if (err_status == 500) "InternalError" else "SlowDown";
                var err_buf: [128]u8 = undefined;
                const err_body = try std.fmt.bufPrint(&err_buf, "<Error><Code>{s}</Code></Error>", .{err_code});
                return self.reply(fd, lose, err_status, "", err_body, null);
            }
            const u = self.findUpload(param(query, "uploadId").?) orelse return self.reply(fd, lose, 404, "", "<Error><Code>NoSuchUpload</Code></Error>", null);
            var md5: [Md5.digest_length]u8 = undefined;
            Md5.hash(body, &md5, .{});
            var crc: [4]u8 = undefined;
            var crc64: [8]u8 = undefined;
            std.mem.writeInt(u32, &crc, std.hash.Crc32.hash(body), .big);
            const crc_text = std.base64.standard.Encoder.encode(&crc64, &crc);
            if (self.require_session and !std.mem.eql(u8, header(head, "x-amz-checksum-crc32") orelse "", crc_text))
                return self.reply(fd, lose, 400, "", "<Error><Code>BadDigest</Code></Error>", null);
            const number = try std.fmt.parseInt(u32, param(query, "partNumber") orelse "0", 10);
            // As S3: a part sent again replaces the one with its number.
            for (u.parts.items, 0..) |p, i| if (p.number == number) {
                _ = u.parts.orderedRemove(i);
                break;
            };
            try u.parts.append(self.allocator, .{ .number = number, .md5 = md5, .crc32 = crc64 });
            extra = try std.fmt.allocPrint(a, "ETag: \"{x}\"\r\n", .{md5});
            const delay_ms = if (number % 2 == 1) self.part_delay_odd_ms else self.part_delay_even_ms;
            if (delay_ms > 0) {
                self.unlock();
                locked = false;
                var slept: u32 = 0;
                while (slept < delay_ms and !self.stopping.load(.acquire)) : (slept += 20) {
                    sleepMs(@min(20, delay_ms - slept));
                }
                self.lock();
                locked = true;
                if (number < self.max_part_completed) {
                    self.part_out_of_order += 1;
                } else {
                    self.max_part_completed = number;
                }
            }
        } else if (std.mem.eql(u8, method, "POST") and param(query, "uploadId") != null) {
            const id = param(query, "uploadId").?;
            const u = self.findUpload(id) orelse return self.reply(fd, lose, 404, "", "<Error><Code>NoSuchUpload</Code></Error>", null);
            if (self.require_session) for (u.parts.items) |p| {
                const checksum_element = try std.fmt.allocPrint(a, "<ChecksumCRC32>{s}</ChecksumCRC32>", .{&p.crc32});
                if (std.mem.indexOf(u8, body, checksum_element) == null)
                    return self.reply(fd, lose, 400, "", "<Error><Code>InvalidPart</Code></Error>", null);
            };
            std.mem.sort(Part, u.parts.items, {}, struct {
                fn lt(_: void, x: Part, y: Part) bool {
                    return x.number < y.number;
                }
            }.lt);
            var h = Md5.init(.{});
            for (u.parts.items) |p| h.update(&p.md5);
            var digest: [Md5.digest_length]u8 = undefined;
            h.final(&digest);
            const etag = try std.fmt.allocPrint(self.allocator, "{x}-{d}", .{ digest, u.parts.items.len });
            try self.putObject(key, etag, body.len);
            _ = self.removeUpload(id);
            const escaped_key = try xmlEscape(a, key);
            resp_body = try std.fmt.allocPrint(a, "<CompleteMultipartUploadResult><Key>{s}</Key><ETag>\"{s}\"</ETag></CompleteMultipartUploadResult>", .{ escaped_key, etag });
            if (self.complete_keepalive_ms > 0) {
                // As S3 does for a large object: 200 at once, then whitespace while it assembles, then the result.
                const total = self.complete_keepalive_ms;
                const every = self.complete_keepalive_every_ms;
                locked = false;
                self.unlock();
                const opening = "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n" ++
                    "Transfer-Encoding: chunked\r\n\r\n";
                try writeAll(fd, opening);
                var waited: u32 = 0;
                while (waited < total) : (waited += every) {
                    sleepMs(every);
                    try writeAll(fd, "1\r\n \r\n");
                }
                var chunk_buf: [32]u8 = undefined;
                try writeAll(fd, try std.fmt.bufPrint(&chunk_buf, "{x}\r\n", .{resp_body.len}));
                try writeAll(fd, resp_body);
                try writeAll(fd, "\r\n0\r\n\r\n");
                return true;
            }
        } else if (std.mem.eql(u8, method, "DELETE") and param(query, "uploadId") != null) {
            if (self.removeUpload(param(query, "uploadId").?)) {
                status = 204;
            } else {
                status = 404;
                resp_body = "<Error><Code>NoSuchUpload</Code></Error>";
            }
        } else if (std.mem.eql(u8, method, "GET") and param(query, "uploads") != null) {
            const prefix = try percentDecode(a, param(query, "prefix") orelse "");
            var out: std.ArrayList(u8) = .empty;
            try out.appendSlice(a, "<ListMultipartUploadsResult>");
            for (self.uploads.items) |u| {
                if (!std.mem.startsWith(u8, u.key, prefix)) continue;
                const t = std.time.epoch.EpochSeconds{ .secs = @intCast(u.initiated_s) };
                const yd = t.getEpochDay().calculateYearDay();
                const md = yd.calculateMonthDay();
                const ds = t.getDaySeconds();
                try out.print(a, "<Upload><Key>{s}</Key><UploadId>{s}</UploadId><Initiated>{d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}.000Z</Initiated></Upload>", .{
                    try xmlEscape(a, u.key), u.id, yd.year, md.month.numeric(), md.day_index + 1, ds.getHoursIntoDay(), ds.getMinutesIntoHour(), ds.getSecondsIntoMinute(),
                });
            }
            try out.appendSlice(a, "</ListMultipartUploadsResult>");
            resp_body = out.items;
        } else if (std.mem.eql(u8, method, "GET")) {
            var found: ?Object = null;
            for (self.objects.items, 0..) |o, n| if (std.mem.eql(u8, o.key, key)) {
                found = o;
                place = @intCast(n);
            };
            const o = found orelse return self.reply(fd, lose, 404, "", "<Error><Code>NoSuchKey</Code></Error>", null);
            self.gets += 1;
            if (self.changes_after) |n| if (self.get_bytes >= n) {
                o.etag[0] = '?';
            };
            if (self.gets_allowed) |n| if (self.gets > n) {
                return self.reply(fd, lose, 403, "", "<Error><Code>AccessDenied</Code></Error>", null);
            };
            const if_match = header(head, "If-Match");
            if (if_match != null) if (self.reject_if_match) |rejection_status| {
                return self.reply(fd, lose, rejection_status, "", "", null);
            };
            if (!self.ignore_if_match) if (if_match) |tag| {
                const quoted = try std.fmt.allocPrint(a, "\"{s}\"", .{o.etag});
                if (!std.mem.eql(u8, tag, quoted)) return self.reply(fd, lose, 412, "", "", null);
            };
            const known = header(head, "If-None-Match");
            if (known) |tag| {
                const now = self.tag orelse try std.fmt.allocPrint(a, "\"{s}\"", .{o.etag});
                const same = if (self.silent_304) "" else try std.fmt.allocPrint(a, "ETag: {s}\r\n", .{now});
                if (std.mem.eql(u8, tag, "*") or @import("s3.zig").sameEtag(tag, now)) return self.reply(fd, lose, 304, same, "", null);
            }
            const range = if (known != null and self.changed_comes_whole) null else header(head, "Range");
            const weak = self.get_etag == .weak or self.get_etag == .weak_range and
                if (range) |r| std.mem.startsWith(u8, r, "bytes=") and !std.mem.startsWith(u8, r, "bytes=-") else false;
            const modified = if (self.modified) |date| try std.fmt.allocPrint(a, "Last-Modified: {s}\r\n", .{date}) else "";
            const before = switch (self.get_etag) {
                .bare => "",
                else => if (weak) "W/\"" else "\"",
            };
            const after = if (self.get_etag == .bare) "" else "\"";
            const etag_header = if (self.tag) |tag|
                try std.fmt.allocPrint(a, "ETag: {s}\r\n{s}", .{ tag, modified })
            else if (self.get_etag != .omit and !(self.get_etag == .omit_conditional and if_match != null))
                try std.fmt.allocPrint(a, "ETag: {s}{s}{s}\r\n{s}", .{ before, o.etag, after, modified })
            else
                modified;
            const no_key = "<Error><Code>NoSuchKey</Code></Error>";
            const data = o.data orelse return self.reply(fd, lose, 404, "", no_key, null);
            var lo: usize = 0;
            var hi: usize = data.len; // exclusive
            if (range) |r| if (std.mem.startsWith(u8, r, "bytes=")) {
                const spec = r["bytes=".len..];
                const dash = std.mem.indexOfScalar(u8, spec, '-') orelse return false;
                if (dash == 0) {
                    waits = self.backwards.load(.acquire) > 0;
                    const n = try std.fmt.parseInt(usize, spec[1..], 10);
                    lo = data.len -| n;
                } else {
                    lo = try std.fmt.parseInt(usize, spec[0..dash], 10);
                    if (dash + 1 < spec.len) {
                        hi = @min(data.len, try std.fmt.parseInt(usize, spec[dash + 1 ..], 10) + 1);
                    }
                }
                status = 206;
                extra = try std.fmt.allocPrint(a, "{s}Content-Range: bytes {d}-{d}/{d}\r\n", .{
                    etag_header, lo, hi -| 1, data.len,
                });
            };
            if (lo > hi) return self.reply(fd, lose, 416, "", "", null);
            if (status == 200) extra = etag_header;
            self.get_bytes += hi - lo;
            self.ranges.appendBounded(.{ lo, hi }) catch {};
            self.lowest_get_offset = @min(self.lowest_get_offset orelse lo, lo);
            resp_body = data[lo..hi];
        } else if (std.mem.eql(u8, method, "HEAD")) {
            var found: ?Object = null;
            for (self.objects.items) |o| if (std.mem.eql(u8, o.key, key)) {
                found = o;
            };
            const o = found orelse return self.reply(fd, lose, 404, "", "", 0);
            extra = try std.fmt.allocPrint(a, "ETag: \"{s}\"\r\n", .{o.etag});
            advertised_len = o.len;
        } else if (std.mem.eql(u8, method, "PUT")) {
            var md5: [Md5.digest_length]u8 = undefined;
            Md5.hash(body, &md5, .{});
            try self.putObject(key, try std.fmt.allocPrint(self.allocator, "{x}", .{md5}), body.len);
            extra = try std.fmt.allocPrint(a, "ETag: \"{x}\"\r\n", .{md5});
        } else {
            status = 400;
        }
        const hold_this = self.hold_gets and std.mem.eql(u8, method, "GET") and param(query, "uploads") == null and
            resp_body.len >= self.hold_min_len;
        self.unlock();
        locked = false;
        if (hold_this) {
            _ = self.gets_arrived.fetchAdd(1, .release);
            const waiting = self.gets_waiting.fetchAdd(1, .acq_rel) + 1;
            var prev = self.max_waiting.load(.acquire);
            while (waiting > prev) {
                if (self.max_waiting.cmpxchgWeak(prev, waiting, .acq_rel, .acquire)) |seen| {
                    prev = seen;
                    continue;
                }
                break;
            }
            defer _ = self.gets_waiting.fetchSub(1, .release);
            while (!self.release_gets.load(.acquire) and !self.stopping.load(.acquire)) {
                if (self.release_one_get.swap(false, .acq_rel)) break;
                sleepMs(5);
            }
        }
        if (!waits) return self.reply(fd, lose, status, extra, resp_body, advertised_len);
        while (self.backwards.load(.acquire) > place + 1 and !self.stopping.load(.acquire)) sleepMs(1);
        defer self.backwards.store(place, .release);
        return self.reply(fd, lose, status, extra, resp_body, advertised_len);
    }

    fn reply(
        self: *FakeS3,
        fd: posix.fd_t,
        lose: bool,
        status: u16,
        extra: []const u8,
        body: []const u8,
        advertised_len: ?usize,
    ) !bool {
        if (lose) return false;
        var head_buf: [512]u8 = undefined;
        const head = try std.fmt.bufPrint(&head_buf, "HTTP/1.1 {d} X\r\nContent-Length: {d}\r\n{s}\r\n", .{ status, advertised_len orelse body.len, extra });
        if (stall_reply) |at| {
            if (at == .trickle) {
                try writeAll(fd, head);
                const step = (body.len + 7) / 8;
                var off: usize = 0;
                while (off < body.len) : (off += step) {
                    sleepMs(self.trickle_ms);
                    try writeAll(fd, body[off..@min(body.len, off + step)]);
                }
                return true;
            }
            switch (at) {
                .before_headers, .request_body, .trickle => {},
                .mid_headers => try writeAll(fd, head[0 .. head.len / 2]),
                .mid_body => {
                    try writeAll(fd, head);
                    try writeAll(fd, body[0 .. body.len / 2]);
                },
            }
            self.holdSilent(fd);
            return false;
        }
        try writeAll(fd, head);
        if (status != 204 and advertised_len == null) try writeAll(fd, body);
        return true;
    }

    fn findUpload(self: *FakeS3, id: []const u8) ?*Upload {
        for (self.uploads.items) |*u| if (std.mem.eql(u8, u.id, id)) return u;
        return null;
    }

    fn removeUpload(self: *FakeS3, id: []const u8) bool {
        for (self.uploads.items, 0..) |*u, i| if (std.mem.eql(u8, u.id, id)) {
            self.freeUpload(u);
            _ = self.uploads.orderedRemove(i);
            return true;
        };
        return false;
    }

    /// Takes ownership of `etag`.
    fn putObject(self: *FakeS3, key: []const u8, etag: []u8, len: usize) !void {
        for (self.objects.items) |*o| if (std.mem.eql(u8, o.key, key)) {
            self.allocator.free(o.etag);
            o.etag = etag;
            o.len = len;
            return;
        };
        try self.objects.append(self.allocator, .{ .key = try self.allocator.dupe(u8, key), .etag = etag, .len = len });
    }
};

/// The length a request's `Range: bytes=a-b` asks for; null without one, or for a suffix range (`bytes=-n`).
fn rangeLen(head: []const u8) ?usize {
    const r = header(head, "Range") orelse return null;
    if (!std.mem.startsWith(u8, r, "bytes=")) return null;
    const spec = r["bytes=".len..];
    const dash = std.mem.indexOfScalar(u8, spec, '-') orelse return null;
    if (dash == 0) return null;
    const lo = std.fmt.parseInt(usize, spec[0..dash], 10) catch return null;
    const hi = std.fmt.parseInt(usize, spec[dash + 1 ..], 10) catch return null;
    return if (hi >= lo) hi - lo + 1 else null;
}

fn sleepMs(ms: u32) void {
    var ts: posix.timespec = .{
        .sec = @intCast(ms / 1000),
        .nsec = @intCast(@as(u64, ms % 1000) * std.time.ns_per_ms),
    };
    _ = posix.system.nanosleep(&ts, &ts);
}

/// The stall `handle` picked for the request this connection thread is answering, acted on by `reply`.
threadlocal var stall_reply: ?FakeS3.StallAt = null;

/// How long `deinit` waits for the accept thread. A test that works never gets near it.
const stop_timeout_ms = 20_000;

/// Whether `fd` becomes readable within `timeout_ms`.
fn waitReadable(fd: posix.fd_t, timeout_ms: i32) bool {
    while (true) {
        var pfd = [_]posix.pollfd{.{ .fd = fd, .events = posix.POLL.IN, .revents = 0 }};
        const n = posix.system.poll(&pfd, pfd.len, timeout_ms);
        switch (posix.errno(n)) {
            .SUCCESS => return n > 0,
            .INTR => continue,
            else => return false,
        }
    }
}

fn realtimeS() i64 {
    return @import("../clock.zig").realtimeS();
}

fn readMore(allocator: std.mem.Allocator, fd: posix.fd_t, buf: *std.ArrayList(u8)) bool {
    var tmp: [64 * 1024]u8 = undefined;
    const r = posix.system.read(fd, &tmp, tmp.len);
    if (posix.errno(r) != .SUCCESS or r == 0) return false;
    buf.appendSlice(allocator, tmp[0..@intCast(r)]) catch return false;
    return true;
}

fn writeAll(fd: posix.fd_t, bytes: []const u8) !void {
    var off: usize = 0;
    while (off < bytes.len) {
        const flags = if (@hasDecl(posix.MSG, "NOSIGNAL")) posix.MSG.NOSIGNAL else 0;
        const r = posix.system.sendto(fd, bytes[off..].ptr, bytes.len - off, flags, null, 0);
        if (posix.errno(r) != .SUCCESS or r == 0) return error.WriteFailed;
        off += @intCast(r);
    }
}

/// The value of header `name` (case-insensitive), trimmed.
fn header(head: []const u8, name: []const u8) ?[]const u8 {
    var lines = std.mem.splitSequence(u8, head, "\r\n");
    _ = lines.next();
    while (lines.next()) |l| {
        const colon = std.mem.indexOfScalar(u8, l, ':') orelse continue;
        if (std.ascii.eqlIgnoreCase(l[0..colon], name)) return std.mem.trim(u8, l[colon + 1 ..], " ");
    }
    return null;
}

fn contentLength(head: []const u8) usize {
    var lines = std.mem.splitSequence(u8, head, "\r\n");
    _ = lines.next();
    while (lines.next()) |line| {
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
        if (std.ascii.eqlIgnoreCase(line[0..colon], "content-length"))
            return std.fmt.parseInt(usize, std.mem.trim(u8, line[colon + 1 ..], " \t"), 10) catch 0;
    }
    return 0;
}

/// Value of `name` in a query string (empty for a bare `name=`); null when absent.
fn param(query: []const u8, name: []const u8) ?[]const u8 {
    var it = std.mem.splitScalar(u8, query, '&');
    while (it.next()) |kv| {
        const eq = std.mem.indexOfScalar(u8, kv, '=') orelse kv.len;
        if (std.mem.eql(u8, kv[0..eq], name)) return if (eq < kv.len) kv[eq + 1 ..] else "";
    }
    return null;
}

/// A key as S3 writes it into a listing: `&` `<` `>` `"` `'` as entities, and a control character (which XML 1.0 cannot
/// hold) as a numeric reference.
fn xmlEscape(a: std.mem.Allocator, s: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    for (s) |c| switch (c) {
        '&' => try out.appendSlice(a, "&amp;"),
        '<' => try out.appendSlice(a, "&lt;"),
        '>' => try out.appendSlice(a, "&gt;"),
        '"' => try out.appendSlice(a, "&quot;"),
        '\'' => try out.appendSlice(a, "&apos;"),
        0...31 => try out.print(a, "&#{d};", .{c}),
        else => try out.append(a, c),
    };
    return out.items;
}

fn percentDecode(a: std.mem.Allocator, s: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < s.len) : (i += 1) {
        if (s[i] == '%' and i + 2 < s.len) {
            try out.append(a, try std.fmt.parseInt(u8, s[i + 1 .. i + 3], 16));
            i += 2;
        } else try out.append(a, s[i]);
    }
    return out.items;
}
