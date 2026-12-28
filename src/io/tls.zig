//! Synchronous TLS-over-TCP for HTTPS.
//!
//! Combines a raw TCP socket with the BoringSSL memory-BIO client
//! from `vendor/boring_tls`: connect, handshake, send/recv plaintext,
//! close. Bytes shuttle through the BIOs synchronously, with blocking
//! socket I/O.
//!
//! Memory-BIO pattern:
//!   Read path:  Socket → BIO_write → SSL_read → application
//!   Write path: Application → SSL_write → BIO_read → socket
//!
//! Keeping TLS as a memory-BIO state machine lets the I/O scheduler
//! change without changing the TLS logic.
//!
//! Every network wait has a deadline (`Timeouts`): connecting and the TLS handshake each as a whole, the first byte
//! of a response after the request went out, and silence while reading or sending. The last two are idle timeouts,
//! reset by every byte that moves, so a slow transfer that keeps moving is never cut off. A stalled peer that keeps
//! its connection open would otherwise block a read forever (and with it the whole query).

const std = @import("std");
const winEnvValue = @import("../core/system.zig").winEnvValue;
const builtin = @import("builtin");
const test_skip = @import("../test_skip.zig");
const posix = std.posix;
const boring = @import("boring_tls");
const clock = @import("../clock.zig");

const socket_t = if (builtin.os.tag == .windows) usize else posix.fd_t;
const WinSocket = struct {
    const ws = std.os.windows.ws2_32;
    const PollFd = extern struct { fd: usize, events: i16, revents: i16 = 0 };
    extern "ws2_32" fn WSAStartup(u16, *anyopaque) callconv(.winapi) c_int;
    extern "ws2_32" fn WSAGetLastError() callconv(.winapi) c_int;
    extern "ws2_32" fn socket(c_int, c_int, c_int) callconv(.winapi) usize;
    extern "ws2_32" fn closesocket(usize) callconv(.winapi) c_int;
    extern "ws2_32" fn ioctlsocket(usize, u32, *u32) callconv(.winapi) c_int;
    extern "ws2_32" fn connect(usize, *const ws.sockaddr.in, c_int) callconv(.winapi) c_int;
    extern "ws2_32" fn getsockopt(usize, c_int, c_int, *anyopaque, *c_int) callconv(.winapi) c_int;
    extern "ws2_32" fn setsockopt(usize, c_int, c_int, *const anyopaque, c_int) callconv(.winapi) c_int;
    extern "ws2_32" fn WSAPoll(*PollFd, u32, c_int) callconv(.winapi) c_int;
    extern "ws2_32" fn send(usize, [*]const u8, c_int, c_int) callconv(.winapi) c_int;
    extern "ws2_32" fn recv(usize, [*]u8, c_int, c_int) callconv(.winapi) c_int;
    // WSAStartup is process-wide and runs once before any resolver or socket use.
    var state: std.atomic.Value(u8) = .init(0);
    fn startup() bool {
        if (state.cmpxchgStrong(0, 1, .acq_rel, .acquire) == null) {
            var data: [512]u8 align(8) = undefined;
            const ok = WSAStartup(0x202, &data) == 0;
            state.store(if (ok) 2 else 3, .release);
            return ok;
        }
        while (state.load(.acquire) == 1) std.atomic.spinLoopHint();
        return state.load(.acquire) == 2;
    }
    fn poll(fd: usize, events: i16, ms: u32) c_int {
        var p: PollFd = .{ .fd = fd, .events = events };
        return WSAPoll(&p, 1, @intCast(@min(ms, std.math.maxInt(i32))));
    }
    fn open(ip: Ipv4, port: u16, timeout_ms: u32, clock_ms: ?*const fn () u64, deadline_ms: ?u64, test_sndbuf: u32) Error!usize {
        if (!startup()) return error.SocketFailed;
        const fd = socket(2, 1, 6);
        if (fd == std.math.maxInt(usize)) return error.SocketFailed;
        errdefer _ = closesocket(fd);
        if (test_sndbuf > 0) {
            const sz: u32 = test_sndbuf;
            _ = setsockopt(fd, 0xffff, 0x1001, &sz, @sizeOf(u32));
        }
        var mode: u32 = 1;
        if (ioctlsocket(fd, 0x8004667e, &mode) != 0) return error.SocketFailed;
        const addr: ws.sockaddr.in = .{ .port = std.mem.nativeToBig(u16, port), .addr = @bitCast(ip) };
        if (connect(fd, &addr, @sizeOf(@TypeOf(addr))) != 0) {
            const e = WSAGetLastError();
            if (e != 10035 and e != 10036) return error.ConnectFailed;
            const end = deadline_ms orelse nowMs(clock_ms) + timeout_ms;
            const real_start = monoMs();
            while (true) {
                const left = msLeft(end, clock_ms) orelse return error.ConnectTimeout;
                if (clock_ms != null and monoMs() - real_start > 120_000) return error.ConnectTimeout;
                const rc = poll(fd, 0x10, if (clock_ms == null) left else @min(left, 20));
                if (rc < 0) return error.ConnectFailed;
                if (rc > 0) break;
            }
            var so_err: c_int = 0;
            var len: c_int = @sizeOf(c_int);
            if (getsockopt(fd, 0xffff, 0x1007, &so_err, &len) != 0 or so_err != 0) return error.ConnectFailed;
        }
        mode = 0;
        if (ioctlsocket(fd, 0x8004667e, &mode) != 0) return error.SocketFailed;
        return fd;
    }
    fn timeout(fd: usize, opt: c_int, ms: u32) bool {
        return setsockopt(fd, 0xffff, opt, &ms, @sizeOf(u32)) == 0;
    }
    fn write(fd: usize, buf: []const u8, idle_ms: u32, stage: ?u64, send_rate: ?*SendRate, opts: *SockTimeouts) WriteError!void {
        if (buf.len == 0) return;
        // Use nonblocking sends with WSAPoll so the 1 s rate-check cadence never triggers a blocking
        // SO_SNDTIMEO (WSAETIMEDOUT leaves the connection indeterminate and requires closing it).
        var nb: u32 = 1;
        if (ioctlsocket(fd, 0x8004667e, &nb) != 0) return error.SendFailed;
        defer {
            var blk: u32 = 0;
            _ = ioctlsocket(fd, 0x8004667e, &blk);
        }
        var end = nowMs(opts.clock_ms) + idle_ms;
        if (stage) |d| end = @min(end, d);
        const real_start = monoMs();
        var off: usize = 0;
        while (off < buf.len) {
            const now = nowMs(opts.clock_ms);
            if (send_rate) |sr| if (sr.isStalled(now)) {
                if (opts.clock_ms != null) noteDeadline(.virtual, real_start, .write);
                return error.WouldBlock;
            };
            const left = msLeft(end, opts.clock_ms) orelse {
                if (opts.clock_ms != null) noteDeadline(.virtual, real_start, .write);
                return error.WouldBlock;
            };
            if (opts.clock_ms != null and monoMs() - real_start > 120_000) {
                noteDeadline(.backstop, real_start, .write);
                return error.Backstop;
            }
            const poll_wait = if (opts.clock_ms != null) @min(left, 20) else if (send_rate != null) @min(left, send_rate_bucket_ms) else left;
            const ready = poll(fd, 0x10, poll_wait);
            if (ready < 0) return error.SendFailed;
            if (ready == 0) {
                if (opts.clock_ms) |clk| expireBlockedTestWait(clk, end);
                continue;
            }
            const n = send(fd, buf[off..].ptr, @intCast(@min(buf.len - off, std.math.maxInt(i32))), 0);
            if (n < 0) {
                const e = WSAGetLastError();
                if (e == 10035) {
                    if (opts.clock_ms) |clk| expireBlockedTestWait(clk, end);
                    continue;
                }
                if (e == 10060) return error.WouldBlock;
                return error.SendFailed;
            }
            if (n == 0) return error.SendFailed;
            off += @intCast(n);
            const after = nowMs(opts.clock_ms);
            if (send_rate) |sr| sr.record(after, @intCast(n));
            end = after + idle_ms;
            if (stage) |d| end = @min(end, d);
        }
    }
    fn read(fd: usize, buf: []u8, end: u64, opts: *SockTimeouts) ReadError!usize {
        const real_start = monoMs();
        while (true) {
            const left = msLeft(end, opts.clock_ms) orelse {
                if (opts.clock_ms != null) noteDeadline(.virtual, real_start, .read);
                return error.WouldBlock;
            };
            if (opts.clock_ms != null and monoMs() - real_start > 120_000) {
                noteDeadline(.backstop, real_start, .read);
                return error.Backstop;
            }
            const wait = if (opts.clock_ms == null) left else @min(left, 20);
            if (!timeout(fd, 0x1006, wait)) return error.ReadFailed;
            const ready = poll(fd, 0x100, wait);
            if (ready < 0) return error.ReadFailed;
            if (ready == 0) {
                if (opts.clock_ms) |clk| expireBlockedTestWait(clk, end);
                continue;
            }
            const n = recv(fd, buf.ptr, @intCast(@min(buf.len, std.math.maxInt(i32))), 0);
            if (n >= 0) return @intCast(n);
            const e = WSAGetLastError();
            if (e == 10035 or e == 10060) {
                if (opts.clock_ms) |clk| expireBlockedTestWait(clk, end);
                continue;
            }
            if (e == 10053 or e == 10054) return error.ConnectionReset;
            return error.ReadFailed;
        }
    }
};

pub fn ensureWindowsSockets() bool {
    if (builtin.os.tag == .windows) return WinSocket.startup();
    return true;
}

pub const Error = error{
    DnsFailed,
    SocketFailed,
    ConnectFailed,
    HandshakeFailed,
    /// The server's certificate does not chain to a trusted root or does not name the host. Not retried: another
    /// attempt meets the same certificate.
    CertificateRejected,
    SendFailed,
    RecvFailed,
    /// The peer reset or aborted the connection (ECONNRESET, ECONNABORTED, ETIMEDOUT on a read).
    ConnectionReset,
    /// The TCP stream ended without a TLS close_notify, so the data before it may have been cut short. Whether it
    /// was is for the protocol above to judge.
    UncleanClose,
    Closed,
    /// No TCP connection within `Timeouts.connect_ms`.
    ConnectTimeout,
    /// The TLS handshake did not complete within `Timeouts.handshake_ms`.
    HandshakeTimeout,
    /// No byte of a response within `Timeouts.first_byte_ms` of sending the request.
    FirstByteTimeout,
    /// No further byte of a response for `Timeouts.idle_ms`.
    ReadTimeout,
    /// The peer took no byte of what was being sent for `Timeouts.idle_ms`.
    SendTimeout,
    /// A request and its response took longer in all than `Timeouts.request_ms`, or than their bytes at
    /// `Timeouts.min_rate` (`Connection.armDeadline`): a peer trickling a byte inside every idle timeout.
    RequestTimeout,
    /// A test clock's wait hit the wall-clock backstop instead of the virtual deadline. Production never returns it.
    WallClockBackstop,
} || std.mem.Allocator.Error;

/// How long a connection waits on the network. The defaults, and the environment variables that override them (in
/// milliseconds, read by `fromEnv`):
///
///   connect_ms     5 000   ZPQ_S3_CONNECT_TIMEOUT_MS      TCP connect, per address tried
///   handshake_ms   5 000   ZPQ_S3_HANDSHAKE_TIMEOUT_MS    the whole TLS handshake
///   first_byte_ms 10 000   ZPQ_S3_FIRST_BYTE_TIMEOUT_MS   from the request sent to the first byte of its response
///   idle_ms       10 000   ZPQ_S3_IDLE_TIMEOUT_MS         silence while reading a response or sending a request
///   request_ms    30 000   ZPQ_S3_REQUEST_TIMEOUT_MS      a request and its response in all, at least; more for a
///                                                         transfer of more than `request_ms` at `min_rate`
///   min_rate      64 KiB/s ZPQ_S3_MIN_RATE_KIBS (KiB/s)   the slowest transfer let run; 0 bounds none by size
///   complete_ms  900 000   ZPQ_S3_COMPLETE_TIMEOUT_MS     CompleteMultipartUpload in all, in place of the above
///
/// S3 answers its first byte in tens of milliseconds and moves 8 MiB in about 0.1 s even under Lambda's network
/// policer, so ten seconds without a byte is a stalled connection, not a slow one; each extra second waited is billed
/// on Lambda. A timeout fails the attempt; the request layer retries it on a new connection (`retry.classify`).
pub const Timeouts = struct {
    connect_ms: u32 = 5_000,
    handshake_ms: u32 = 5_000,
    first_byte_ms: u32 = 10_000,
    idle_ms: u32 = 10_000,
    request_ms: u32 = 30_000,
    /// Bytes a second below which a long transfer is cut off: the idle timeout restarts at every byte. 0: no bound
    /// by size, only the idle timeout, for a link slower than any floor.
    min_rate: u32 = 64 * 1024,
    /// CompleteMultipartUpload's whole deadline. S3 may take minutes over a large object, keeping the connection
    /// alive with whitespace, which resets the idle timeout.
    complete_ms: u32 = 15 * 60_000,
    /// Test-only. When set, read and write deadlines use this millisecond clock instead of wall time, and waits
    /// poll so a test can expire a stalled attempt by advancing the clock. Production leaves it null.
    clock_ms: ?*const fn () u64 = null,
    /// Test-only. When non-zero, sets SO_SNDBUF on newly opened sockets so loopback tests can bound socket buffering
    /// when exercising the sliding-window upload rate limit. Production leaves it 0.
    test_sndbuf: u32 = 0,

    /// The defaults, each overridden by its environment variable when that holds a positive integer.
    pub fn fromEnv(env: std.process.Environ) Timeouts {
        var t: Timeouts = .{};
        inline for (.{
            .{ "connect_ms", "ZPQ_S3_CONNECT_TIMEOUT_MS" },
            .{ "handshake_ms", "ZPQ_S3_HANDSHAKE_TIMEOUT_MS" },
            .{ "first_byte_ms", "ZPQ_S3_FIRST_BYTE_TIMEOUT_MS" },
            .{ "idle_ms", "ZPQ_S3_IDLE_TIMEOUT_MS" },
            .{ "request_ms", "ZPQ_S3_REQUEST_TIMEOUT_MS" },
            .{ "complete_ms", "ZPQ_S3_COMPLETE_TIMEOUT_MS" },
        }) |f| {
            if (winEnvValue(env, f[1])) |v| {
                const n = std.fmt.parseInt(u32, std.mem.trim(u8, v, " "), 10) catch 0;
                if (n > 0) @field(t, f[0]) = n;
            }
        }
        // KiB a second; 0 is a value here, not unset.
        if (winEnvValue(env, "ZPQ_S3_MIN_RATE_KIBS")) |v| {
            if (std.fmt.parseInt(u32, std.mem.trim(u8, v, " "), 10)) |kib| t.min_rate = kib *| 1024 else |_| {}
        }
        return t;
    }
};

/// The last moment (`monoMs`) any request may run to, 0 for none: the Lambda sets it a second before its invocation's
/// deadline, so a query still waiting on S3 then fails, cleans up and says why before the sandbox is stopped. One
/// invocation runs at a time there; libzpq and the CLI never set it.
pub var invocation_deadline_ms: std.atomic.Value(u64) = .init(0);

/// Set `invocation_deadline_ms` `ms` from now, or clear it with null.
pub fn setInvocationDeadline(ms: ?u64) void {
    invocation_deadline_ms.store(if (ms) |m| monoMs() +| @max(1, m) else 0, .monotonic);
}

/// Whether nothing may run any more `ms` from now.
pub fn pastInvocation(ms: u64) bool {
    const last = invocation_deadline_ms.load(.monotonic);
    return last != 0 and monoMs() +| ms >= last;
}

pub const ClientContext = boring.tls_client.ClientContext;

/// An IPv4 address, in network byte order.
pub const Ipv4 = [4]u8;

/// One synchronous connect's handshake samples, including failed and certificate-fallback attempts.
pub const HandshakeTiming = struct {
    sum_ns: u64 = 0,
    max_ns: u64 = 0,
    fn record(self: *HandshakeTiming, ns: u64) void {
        self.sum_ns +|= ns;
        self.max_ns = @max(self.max_ns, ns);
    }
};

/// Where to connect: a host's IPv4 addresses, tried from `first` on (wrapping) until one accepts the TCP connection.
/// A refused, unreachable or silent address (`Timeouts.connect_ms`) only costs a failed connect, which is the whole
/// of the fallback: there is no racing. `deadline_ms`, when set, is one absolute bound over every address and over
/// both TLS contexts; each stage then waits only `min(its cap, the time left)`.
pub const Peer = struct {
    addrs: []const Ipv4,
    first: usize = 0,
    port: u16,
    /// The connection's deadlines, from connecting on.
    timeouts: Timeouts = .{},
    /// Absolute millisecond deadline (`monoMs`) for this whole connect. Null: each stage uses only its own cap.
    deadline_ms: ?u64 = null,
    handshake_timing: ?*HandshakeTiming = null,
    /// The most the kernel may hold of what has arrived and nobody has read, in bytes; 0 leaves it to the kernel.
    receive_buffer: u32 = 0,

    pub fn loopback(port: u16) Peer {
        return .{ .addrs = &.{.{ 127, 0, 0, 1 }}, .port = port };
    }
};

/// A client context built on first use and shared by every connection on every thread from then on. Building one
/// parses its trust store, which for the system bundle cost ~25 ms of CPU and ~2.6 MB per connection on Lambda when
/// each connection built its own. Never freed: it lives as long as the process.
const LazyContext = struct {
    options: boring.tls_client.TlsClientOptions,
    context: ClientContext = undefined,
    ready: std.atomic.Value(bool) = .init(false),
    /// Blocking, not a spin: threads racing on a cold start sleep through the first one's build instead of burning
    /// CPU in yield loops. libc is linked anyway (getaddrinfo).
    lock: if (builtin.os.tag == .windows) std.os.windows.SRWLOCK else std.c.pthread_mutex_t = .{},

    fn get(self: *LazyContext) Error!*const ClientContext {
        if (self.ready.load(.acquire)) return &self.context;
        if (builtin.os.tag == .windows) std.os.windows.ntdll.RtlAcquireSRWLockExclusive(&self.lock) else _ = std.c.pthread_mutex_lock(&self.lock);
        defer if (builtin.os.tag == .windows) std.os.windows.ntdll.RtlReleaseSRWLockExclusive(&self.lock) else {
            _ = std.c.pthread_mutex_unlock(&self.lock);
        };
        if (!self.ready.load(.monotonic)) {
            self.context = ClientContext.init(self.options) catch return error.HandshakeFailed;
            self.ready.store(true, .release);
        }
        return &self.context;
    }

    fn deinitForTest(self: *LazyContext) void {
        if (self.ready.load(.monotonic)) self.context.deinit();
    }
};

var system_context: LazyContext = .{ .options = .{} };

/// The process-wide client context verifying against the system CA bundle.
pub fn sharedContext() Error!*const ClientContext {
    return system_context.get();
}

/// Amazon's five root CAs (see the file for provenance and fingerprints). AWS endpoints chain to them, and a store of
/// five loads in ~0.1 ms where the system bundle takes 20-40 ms of a Lambda cold start.
const amazon_roots = @embedFile("amazon_roots.pem");

var amazon_preference: Preference = .{ .lazy = .{ .options = .{ .ca_pem = amazon_roots } } };

/// A context to try before the system one, for the hosts it is meant for.
const Preference = struct {
    lazy: LazyContext,
    /// Set once a certificate failed against the preferred context and passed against the system one: from then on
    /// this process goes straight to the system context rather than paying two handshakes per connection.
    abandoned: std.atomic.Value(bool) = .init(false),
};

/// Whether `name` (a server name, no port) is an AWS endpoint, which the Amazon roots should verify.
fn isAwsEndpoint(name: []const u8) bool {
    const suffix = ".amazonaws.com";
    return name.len > suffix.len and std.ascii.endsWithIgnoreCase(name, suffix);
}

/// Sliding window for upload send-rate enforcement (`Timeouts.min_rate` over `send_rate_window_s` seconds).
pub const send_rate_window_s: u32 = 10;
const send_rate_bucket_ms: u32 = 1_000;
const send_rate_slots: usize = send_rate_window_s + 1;

const SendRate = struct {
    start_ms: u64,
    cur_sec: u64 = 0,
    min_bytes: u64,
    buckets: [send_rate_slots]u64 = @splat(0),

    fn init(now_ms: u64, min_rate: u32) SendRate {
        return .{
            .start_ms = now_ms,
            .min_bytes = @as(u64, min_rate) * send_rate_window_s,
        };
    }

    fn advance(self: *SendRate, now_ms: u64) void {
        const sec = (now_ms -| self.start_ms) / @as(u64, send_rate_bucket_ms);
        if (sec <= self.cur_sec) return;
        const step = sec - self.cur_sec;
        if (step >= send_rate_slots) {
            self.buckets = @splat(0);
        } else {
            for (0..@as(usize, @intCast(step))) |i| {
                self.buckets[@intCast((self.cur_sec + 1 + @as(u64, i)) % send_rate_slots)] = 0;
            }
        }
        self.cur_sec = sec;
    }

    fn record(self: *SendRate, now_ms: u64, n: usize) void {
        self.advance(now_ms);
        self.buckets[@intCast(self.cur_sec % send_rate_slots)] +|= @as(u64, n);
    }

    fn isStalled(self: *SendRate, now_ms: u64) bool {
        self.advance(now_ms);
        if (self.cur_sec < send_rate_window_s) return false;
        var sum: u64 = 0;
        for (self.buckets) |b| sum +|= b;
        return sum < self.min_bytes;
    }
};

pub const Connection = struct {
    fd: socket_t,
    tls: boring.tls_client.TlsClient,
    allocator: std.mem.Allocator,
    plain: bool = false,
    /// IPv4 address this socket connected to (`0.0.0.0` if unset), so retries can avoid a stalled peer.
    remote_addr: Ipv4 = .{ 0, 0, 0, 0 },
    /// Plaintext bytes that the TLS layer decrypted but the caller's
    /// recv() buffer wasn't big enough to consume. Drained first on
    /// the next recv() call. processIncoming() clears its internal
    /// buffer on each invocation, so we must own this carry-over.
    pending: std.ArrayList(u8) = .empty,
    timeouts: Timeouts = .{},
    /// A request has gone out and no byte of its response has come back: a read waits `first_byte_ms`, not `idle_ms`.
    awaiting_response: bool = false,
    /// When the request being sent or answered must be done (`armDeadline`); null between requests.
    deadline_ms: ?u64 = null,
    /// Sliding-window upload send-rate state while an upload request is active (`armSendRate`).
    send_rate: ?SendRate = null,
    /// The socket's SO_RCVTIMEO and SO_SNDTIMEO as last set, so each is only set again when it changes.
    sock: SockTimeouts = .{},

    /// Open a TCP connection, perform a TLS handshake, return the
    /// connected client. Caller eventually calls deinit().
    ///
    /// The caller does DNS resolution. We use raw IPv4 sockets; v6 is a
    /// future follow-up (S3 endpoints are reachable via v4 from Lambda
    /// without exception). `host` names the server: a host name or IP
    /// literal, optionally with a `:port` (an HTTP authority).
    pub fn connect(
        allocator: std.mem.Allocator,
        peer: Peer,
        host: []const u8,
    ) Error!Connection {
        const preferred: ?*Preference = if (isAwsEndpoint(serverName(host))) &amazon_preference else null;
        return connectPreferring(allocator, preferred, &system_context, peer, host);
    }

    /// `connect` under a given client context instead of the process-wide one.
    pub fn connectWithContext(
        allocator: std.mem.Allocator,
        context: *const ClientContext,
        peer: Peer,
        host: []const u8,
    ) Error!Connection {
        return connectWith(allocator, context, peer, host, true);
    }

    /// Verify against `preferred`'s context first; a certificate it rejects gets a new connection verified against
    /// `fallback`, which a certificate both reject fails as usual. `fallback` is only built if it is needed. Both
    /// attempts share `peer.deadline_ms`, so a fallback does not start its own second.
    fn connectPreferring(
        allocator: std.mem.Allocator,
        preferred: ?*Preference,
        fallback: *LazyContext,
        peer: Peer,
        host: []const u8,
    ) Error!Connection {
        const pref = preferred orelse return connectWith(allocator, try fallback.get(), peer, host, true);
        if (pref.abandoned.load(.monotonic))
            return connectWith(allocator, try fallback.get(), peer, host, true);
        if (connectWith(allocator, try pref.lazy.get(), peer, host, false)) |conn| {
            return conn;
        } else |err| if (err != error.CertificateRejected) return err;
        const conn = try connectWith(allocator, try fallback.get(), peer, host, true);
        if (!pref.abandoned.swap(true, .monotonic)) {
            std.log.warn("TLS: {s} does not chain to the built-in Amazon roots; using the system CA bundle", .{
                serverName(host),
            });
        }
        return conn;
    }

    fn connectWith(
        allocator: std.mem.Allocator,
        context: *const ClientContext,
        peer: Peer,
        host: []const u8,
        log_rejection: bool,
    ) Error!Connection {
        const opened = try openTcpAny(peer);
        const fd = opened.fd;
        errdefer closeFd(fd);

        var tls = boring.tls_client.TlsClient.init(allocator, context, serverName(host)) catch |err|
            return handshakeError(err);
        errdefer tls.deinit();
        var opts: SockTimeouts = .{};
        const budget = stageBudget(peer.timeouts.handshake_ms, peer.deadline_ms, peer.timeouts.clock_ms);
        if (peer.deadline_ms != null and budget == 0) return error.HandshakeTimeout;
        const handshake_started = clock.monoNs();
        defer if (peer.handshake_timing) |timing| timing.record(@intCast(@max(0, clock.monoNs() - handshake_started)));
        handshake(fd, &tls, budget, &opts) catch |err| {
            if (log_rejection and err == error.CertificateRejected) {
                const reason = boring.tls.c.X509_verify_cert_error_string(boring.tls.c.SSL_get_verify_result(tls.ssl));
                std.log.warn("TLS: certificate of {s} rejected: {s}", .{ serverName(host), std.mem.span(reason) });
            }
            return err;
        };
        return .{
            .fd = fd,
            .tls = tls,
            .allocator = allocator,
            .remote_addr = opened.addr,
            .timeouts = peer.timeouts,
            .sock = opts,
        };
    }

    /// Drive the handshake to completion, within `budget_ms` in all. Each iteration:
    ///   1. ask the TLS client for outgoing bytes (ClientHello / Finished / ...)
    ///   2. write them to the socket
    ///   3. read from the socket, feed back into TLS
    /// Stop when the client reports handshake complete.
    fn handshake(fd: socket_t, tls: *boring.tls_client.TlsClient, budget_ms: u32, opts: *SockTimeouts) Error!void {
        // One deadline for the whole stage: every read and write gets only what is left of it.
        const deadline = monoMs() + budget_ms;
        const initial = tls.startHandshake() catch |err| return handshakeError(err);
        if (initial.encrypted) |bytes|
            writeAllBy(fd, bytes, budget_ms, deadline, null, opts) catch |err| return handshakeIo(err);

        var rx_buf: [16 * 1024]u8 = undefined;
        while (!tls.isHandshakeComplete()) {
            const n = readBy(fd, &rx_buf, deadline, opts) catch |err| return if (err == error.WouldBlock)
                error.HandshakeTimeout
            else
                error.HandshakeFailed;
            if (n == 0) return error.HandshakeFailed;
            _ = tls.processIncoming(rx_buf[0..n], null) catch |err| return handshakeError(err);
            // After feeding bytes in, drain any outgoing handshake data.
            const out = tls.processOutgoing(null) catch |err| return handshakeError(err);
            if (out.encrypted) |bytes|
                writeAllBy(fd, bytes, budget_ms, deadline, null, opts) catch |err| return handshakeIo(err);
        }
    }

    fn handshakeIo(err: WriteError) Error {
        return if (err == error.WouldBlock) error.HandshakeTimeout else error.SendFailed;
    }

    pub fn connectPlain(allocator: std.mem.Allocator, peer: Peer) Error!Connection {
        const opened = try openTcpAny(peer);
        return .{ .fd = opened.fd, .tls = undefined, .allocator = allocator, .plain = true, .remote_addr = opened.addr, .timeouts = peer.timeouts };
    }

    /// Use `t` from the next request on: a pooled connection takes the timeouts of the query that reuses it. The
    /// socket options follow at the next read or write.
    pub fn setTimeouts(self: *Connection, t: Timeouts) void {
        self.timeouts = t;
    }

    /// Bound the request about to be sent, and its response, which together move about `bytes`: they must be done
    /// within `request_ms`, or the time `bytes` take at `min_rate` if longer. Every other timeout restarts at each
    /// byte, so a peer trickling one inside each could hold an attempt for ever. Until `disarmDeadline`.
    pub fn armDeadline(self: *Connection, bytes: usize, total_ms: ?u32) void {
        const at_rate = if (self.timeouts.min_rate == 0)
            std.math.maxInt(u64)
        else
            (std.math.mul(u64, bytes, std.time.ms_per_s) catch std.math.maxInt(u64)) / self.timeouts.min_rate;
        const total: u64 = if (total_ms) |t| t else @max(self.timeouts.request_ms, at_rate);
        var at = nowMs(self.timeouts.clock_ms) +| total;
        const last = invocation_deadline_ms.load(.monotonic);
        if (last != 0 and self.timeouts.clock_ms == null) at = @min(at, last);
        self.deadline_ms = at;
    }

    pub fn disarmDeadline(self: *Connection) void {
        self.deadline_ms = null;
    }

    /// Track outgoing bytes over the last `send_rate_window_s` seconds and fail with `error.SendTimeout` if the rate
    /// drops below `timeouts.min_rate` (disabled when `min_rate == 0`). Until `disarmSendRate`.
    pub fn armSendRate(self: *Connection) void {
        self.send_rate = if (self.timeouts.min_rate > 0) SendRate.init(nowMs(self.timeouts.clock_ms), self.timeouts.min_rate) else null;
    }

    pub fn disarmSendRate(self: *Connection) void {
        self.send_rate = null;
    }

    fn pastDeadline(self: *const Connection) bool {
        const d = self.deadline_ms orelse return false;
        return nowMs(self.sock.clock_ms) >= d;
    }

    /// Read from the socket, waiting at most `first_byte_ms` for a response's first byte, else `idle_ms`, and never
    /// past `deadline_ms`.
    fn readSocket(self: *Connection, buf: []u8) Error!usize {
        self.sock.clock_ms = self.timeouts.clock_ms;
        if (self.pastDeadline()) return error.RequestTimeout;
        const wait = if (self.awaiting_response) self.timeouts.first_byte_ms else self.timeouts.idle_ms;
        var until = nowMs(self.sock.clock_ms) + wait;
        if (self.deadline_ms) |d| until = @min(until, d);
        const n = readBy(self.fd, buf, until, &self.sock) catch |err| {
            if (err == error.WouldBlock and self.pastDeadline()) return error.RequestTimeout;
            return self.recvError(err);
        };
        if (n > 0) self.awaiting_response = false;
        return n;
    }

    /// Write all of `buf`, failing with `error.SendTimeout` once `idle_ms` pass with no byte taken, and never past
    /// `deadline_ms`.
    fn writeSocket(self: *Connection, buf: []const u8) Error!void {
        self.sock.clock_ms = self.timeouts.clock_ms;
        if (self.pastDeadline()) return error.RequestTimeout;
        const rate_ptr: ?*SendRate = if (self.send_rate != null) &self.send_rate.? else null;
        writeAllBy(self.fd, buf, self.timeouts.idle_ms, self.deadline_ms, rate_ptr, &self.sock) catch |err| {
            if (err == error.WouldBlock and self.pastDeadline()) return error.RequestTimeout;
            return sendError(err);
        };
    }

    /// A socket read that timed out, named for what it was waiting for.
    fn readTimeout(self: *const Connection) Error {
        return if (self.awaiting_response) error.FirstByteTimeout else error.ReadTimeout;
    }

    pub fn deinit(self: *Connection) void {
        self.pending.deinit(self.allocator);
        if (!self.plain) self.tls.deinit();
        closeFd(self.fd);
        self.* = undefined;
    }

    /// Encrypt and send plaintext. Loops until all bytes are committed
    /// to the socket.
    ///
    /// SSL_write can return 0 with WANT_WRITE when the underlying mem BIO
    /// hits internal back-pressure on a large plaintext (~MBs). In that
    /// case `consumed == 0` doesn't mean failure — it means "drain the
    /// encrypted bytes to the socket, then I can encrypt more." Only fail
    /// when neither side makes progress.
    ///
    /// Sending is what a request does, so afterwards the next read waits for the first byte of its response.
    pub fn send(self: *Connection, plaintext: []const u8) Error!void {
        self.awaiting_response = true;
        if (self.plain) return self.writeSocket(plaintext);

        var off: usize = 0;
        while (off < plaintext.len) {
            const out = self.tls.processOutgoing(plaintext[off..]) catch return error.SendFailed;
            const drained = if (out.encrypted) |bytes| bytes.len else 0;
            if (drained > 0) try self.writeSocket(out.encrypted.?);
            if (out.consumed == 0 and drained == 0) return error.SendFailed;
            off += out.consumed;
        }
    }

    /// Read up to `dest.len` plaintext bytes. Returns 0 at the end of the stream: over TLS only once the peer has sent
    /// close_notify; the TCP stream ending without one is `error.UncleanClose`, and data that does not decrypt is
    /// `error.RecvFailed`.
    pub fn recv(self: *Connection, dest: []u8) Error!usize {
        if (self.plain) return self.readSocket(dest);

        // Drain anything we previously buffered.
        if (self.pending.items.len > 0) {
            return self.consumePending(dest);
        }
        // Otherwise pull from the socket and decrypt.
        var rx_buf: [16 * 1024]u8 = undefined;
        // The first pass feeds TLS nothing and reports what it already holds. A socket read that brought plaintext
        // followed by a corrupt record or a close_notify left that outcome inside the TLS state (BoringSSL keeps a
        // read error), where reading the socket again would miss it, or hang if the peer held the connection open.
        var input: []const u8 = &.{};
        while (true) {
            const decrypted = self.tls.processIncoming(input, null) catch |err| switch (err) {
                error.TlsConnectionClosed => return 0,
                error.OutOfMemory => return error.OutOfMemory,
                else => return error.RecvFailed,
            };
            if (decrypted) |plain| {
                if (plain.len > 0) {
                    try self.pending.appendSlice(self.allocator, plain);
                    return self.consumePending(dest);
                }
            }
            // No plaintext yet (mid-record); read more. Any byte is progress: the idle timeout applies from here.
            const n = try self.readSocket(&rx_buf);
            if (n == 0) return error.UncleanClose;
            input = rx_buf[0..n];
        }
    }

    fn recvError(self: *const Connection, err: ReadError) Error {
        return switch (err) {
            error.ConnectionReset => error.ConnectionReset,
            error.ReadFailed => error.RecvFailed,
            error.WouldBlock => self.readTimeout(),
            error.Backstop => error.WallClockBackstop,
        };
    }

    fn consumePending(self: *Connection, dest: []u8) usize {
        const n = @min(dest.len, self.pending.items.len);
        @memcpy(dest[0..n], self.pending.items[0..n]);
        // Shift the rest down. Cheap for our typical small dest sizes.
        const remaining = self.pending.items.len - n;
        if (remaining > 0) {
            std.mem.copyForwards(u8, self.pending.items[0..remaining], self.pending.items[n..]);
        }
        self.pending.shrinkRetainingCapacity(remaining);
        return n;
    }
};

fn handshakeError(err: anyerror) Error {
    return switch (err) {
        error.CertificateVerificationFailed => error.CertificateRejected,
        error.OutOfMemory => error.OutOfMemory,
        else => error.HandshakeFailed,
    };
}

// ============================================================
// Raw socket helpers
// ============================================================

const OpenedTcp = struct { fd: socket_t, addr: Ipv4 };

fn openTcpAny(peer: Peer) Error!OpenedTcp {
    if (peer.addrs.len == 0) return error.DnsFailed;
    var last: Error = error.ConnectFailed;
    for (0..peer.addrs.len) |k| {
        const wait = stageBudget(peer.timeouts.connect_ms, peer.deadline_ms, peer.timeouts.clock_ms);
        if (peer.deadline_ms != null and wait == 0) return if (last == error.ConnectFailed) error.ConnectTimeout else last;
        const addr = peer.addrs[(peer.first +% k) % peer.addrs.len];
        const fd = openTcp(addr, peer, wait) catch |err| switch (err) {
            error.ConnectFailed, error.ConnectTimeout => {
                last = err;
                continue;
            },
            else => return err,
        };
        return .{ .fd = fd, .addr = addr };
    }
    return last;
}

const send_flags: u32 = if (@hasDecl(posix.MSG, "NOSIGNAL")) posix.MSG.NOSIGNAL else 0;

/// One write to a socket that cannot raise SIGPIPE: MSG_NOSIGNAL, or SO_NOSIGPIPE set at `openTcp` where there is no
/// such flag. A peer that reset the connection is `SendFailed`, whatever SIGPIPE disposition the process has: a
/// libzpq host keeps its own, and one context closing (`std.Io.Threaded` restores the disposition it saved) cannot
/// leave another's writes to kill the host.
fn sendNoSignal(fd: socket_t, buf: []const u8) @TypeOf(posix.system.sendto(fd, buf.ptr, buf.len, 0, null, 0)) {
    return posix.system.sendto(fd, buf.ptr, buf.len, send_flags, null, 0);
}

/// A connected TCP socket to `ip:port`, in blocking mode, or `error.ConnectTimeout` when the connection is not
/// established within `timeout_ms`. The connect itself runs non-blocking under `poll`, which bounds it the same way
/// on Linux and Darwin (Darwin's connect ignores SO_SNDTIMEO). `clock_ms`, when set, is the deadline clock: the
/// wait polls briefly and gives up when that clock passes, and a wall-clock backstop is a different failure.
fn openTcp(ip: Ipv4, peer: Peer, timeout_ms: u32) Error!socket_t {
    const clock_ms = peer.timeouts.clock_ms;
    const test_sndbuf = peer.timeouts.test_sndbuf;
    const port = peer.port;
    if (builtin.os.tag == .windows) return WinSocket.open(ip, port, timeout_ms, clock_ms, peer.deadline_ms, test_sndbuf);
    // Darwin has no SOCK_CLOEXEC; set FD_CLOEXEC right after instead.
    const cloexec_flag = if (builtin.target.os.tag == .linux) posix.SOCK.CLOEXEC else 0;
    const r = posix.system.socket(posix.AF.INET, posix.SOCK.STREAM | cloexec_flag, posix.IPPROTO.TCP);
    if (posix.errno(r) != .SUCCESS) return error.SocketFailed;
    const fd: socket_t = @intCast(r);
    errdefer closeFd(fd);
    if (builtin.target.os.tag != .linux) _ = posix.system.fcntl(fd, posix.F.SETFD, @as(c_int, posix.FD_CLOEXEC));
    // Darwin has no MSG_NOSIGNAL: the socket itself is told not to raise SIGPIPE (see `sendNoSignal`).
    if (@hasDecl(posix.SO, "NOSIGPIPE")) {
        const one: c_int = 1;
        _ = posix.system.setsockopt(fd, posix.SOL.SOCKET, posix.SO.NOSIGPIPE, std.mem.asBytes(&one), @sizeOf(c_int));
    }
    if (test_sndbuf > 0) {
        const sz: c_int = @intCast(test_sndbuf);
        _ = posix.system.setsockopt(fd, posix.SOL.SOCKET, posix.SO.SNDBUF, std.mem.asBytes(&sz), @sizeOf(c_int));
    }
    if (peer.receive_buffer > 0) {
        // Before connecting, which settles the window's scale. Linux doubles the number to count its own overhead.
        const sz: c_int = @intCast(peer.receive_buffer / 2);
        const rc = posix.system.setsockopt(fd, posix.SOL.SOCKET, posix.SO.RCVBUF, std.mem.asBytes(&sz), @sizeOf(c_int));
        if (posix.errno(rc) != .SUCCESS) return error.SocketFailed;
    }

    // `posix.sockaddr.in` carries Darwin's leading `len` byte and defaults `family`.
    const addr: posix.sockaddr.in = .{
        .port = std.mem.nativeToBig(u16, port),
        .addr = @bitCast(ip),
    };

    const flags = posix.system.fcntl(fd, posix.F.GETFL, @as(c_int, 0));
    if (posix.errno(flags) != .SUCCESS) return error.SocketFailed;
    const nonblock: c_int = @intCast(@as(u32, @bitCast(posix.O{ .NONBLOCK = true })));
    const blocking: c_int = @intCast(flags);
    if (posix.errno(posix.system.fcntl(fd, posix.F.SETFL, blocking | nonblock)) != .SUCCESS) return error.SocketFailed;

    const cr = posix.system.connect(fd, @ptrCast(&addr), @sizeOf(posix.sockaddr.in));
    switch (posix.errno(cr)) {
        .SUCCESS => {},
        .INPROGRESS, .INTR => {
            var pfd = [_]posix.pollfd{.{ .fd = fd, .events = posix.POLL.OUT, .revents = 0 }};
            if (clock_ms) |clk| {
                // The batch deadline, not a fresh timeout: a clock step between the budget and this wait
                // still stops at the same instant as the other addresses.
                const virtual_deadline = peer.deadline_ms orelse (clk() + timeout_ms);
                const real_start = monoMs();
                while (true) {
                    if (clk() >= virtual_deadline) {
                        noteDeadline(.virtual, real_start, .connect);
                        return error.ConnectTimeout;
                    }
                    // A hang backstop, distinct from the virtual deadline, so a stalled test cannot pass by it.
                    if (monoMs() - real_start > 120_000) {
                        noteDeadline(.backstop, real_start, .connect);
                        return error.ConnectTimeout;
                    }
                    const pr = posix.system.poll(&pfd, 1, 20);
                    switch (posix.errno(pr)) {
                        .SUCCESS => if (pr > 0) break else continue,
                        .INTR => continue,
                        else => return error.ConnectFailed,
                    }
                }
            } else {
                const deadline = monoMs() + timeout_ms;
                while (true) {
                    const now = monoMs();
                    if (now >= deadline) return error.ConnectTimeout;
                    const pr = posix.system.poll(&pfd, 1, @intCast(@min(deadline - now, std.math.maxInt(i32))));
                    switch (posix.errno(pr)) {
                        .SUCCESS => if (pr > 0) break else return error.ConnectTimeout,
                        .INTR => continue,
                        else => return error.ConnectFailed,
                    }
                }
            }
            var so_err: c_int = 0;
            var len: posix.socklen_t = @sizeOf(c_int);
            const gr = posix.system.getsockopt(fd, posix.SOL.SOCKET, posix.SO.ERROR, @ptrCast(&so_err), &len);
            if (posix.errno(gr) != .SUCCESS or so_err != 0) return error.ConnectFailed;
        },
        else => return error.ConnectFailed,
    }
    if (posix.errno(posix.system.fcntl(fd, posix.F.SETFL, blocking)) != .SUCCESS) return error.SocketFailed;
    return fd;
}

/// A socket's SO_RCVTIMEO and SO_SNDTIMEO as last set, ms (0: never).
pub const SockTimeouts = struct {
    rcv_ms: u32 = 0,
    snd_ms: u32 = 0,
    /// Copied from `Timeouts.clock_ms` for the wait in progress. Null uses wall time and the socket timeout.
    clock_ms: ?*const fn () u64 = null,
};

const test_clock = struct {
    var on: std.atomic.Value(bool) = .init(false);
    var ms: std.atomic.Value(u64) = .init(0);
    var expire_wait: std.atomic.Value(bool) = .init(false);
    /// One test arms the clock at a time. A second waits, so two UploadPart tests cannot move each other's deadlines.
    var held: std.atomic.Value(bool) = .init(false);
};

fn waitTestClock() void {
    while (test_clock.held.cmpxchgWeak(false, true, .acq_rel, .acquire) != null) {
        clock.sleepNs(std.time.ns_per_ms);
    }
}

/// Freeze deadline time at the current wall clock until a test advances it or expires a blocked socket wait.
pub fn armTestClock() void {
    waitTestClock();
    test_clock.ms.store(monoMs(), .release);
    test_clock.expire_wait.store(false, .release);
    resetDeadlineHit();
    test_clock.on.store(true, .release);
}

pub fn disarmTestClock() void {
    test_clock.on.store(false, .release);
    test_clock.held.store(false, .release);
}

/// Move the frozen clock forward. A no-op unless `armTestClock` is in effect, so a stall in some other test cannot
/// expire a deadline that is still on the wall clock.
pub fn advanceTestClock(by_ms: u64) void {
    if (test_clock.on.load(.acquire)) _ = test_clock.ms.fetchAdd(by_ms, .release);
}

pub fn testClockMs() u64 {
    return test_clock.ms.load(.acquire);
}

/// The fake peer has stopped making progress. Only one request may be in flight: its next blocked wait consumes
/// this once, on the client thread, so neither a partial write nor a retry races a server thread's clock tick.
pub fn expireNextTestWait() void {
    if (test_clock.on.load(.acquire)) test_clock.expire_wait.store(true, .release);
}

fn expireBlockedTestWait(clock_ms: *const fn () u64, deadline: u64) void {
    if (clock_ms != &testClockMs) return;
    if (test_clock.expire_wait.swap(false, .acq_rel)) advanceTestClock(deadline -| testClockMs());
}

/// Why a test clock's read or write gave up. `virtual` is the idle deadline on the injected clock. `backstop` is the
/// wall-clock limit that only exists so a stuck socket cannot hang the test; a stall test must not pass that way.
pub const DeadlineCause = enum { virtual, backstop };
pub const DeadlineWait = enum { connect, read, write };

const deadline_hit = struct {
    var ready = std.atomic.Value(bool).init(false);
    var cause: DeadlineCause = .virtual;
    var real_ms: u64 = 0;
    var wait: DeadlineWait = .read;
};

pub fn resetDeadlineHit() void {
    deadline_hit.ready.store(false, .release);
}

pub fn deadlineHit() ?DeadlineCause {
    if (!deadline_hit.ready.load(.acquire)) return null;
    return deadline_hit.cause;
}

pub fn deadlineHitRealMs() u64 {
    return deadline_hit.real_ms;
}

pub fn deadlineHitWait() ?DeadlineWait {
    if (!deadline_hit.ready.load(.acquire)) return null;
    return deadline_hit.wait;
}

fn noteDeadline(cause: DeadlineCause, real_start: u64, wait: DeadlineWait) void {
    if (deadline_hit.ready.load(.acquire)) return;
    deadline_hit.cause = cause;
    deadline_hit.real_ms = monoMs() -| real_start;
    deadline_hit.wait = wait;
    deadline_hit.ready.store(true, .release);
}

/// Set SO_RCVTIMEO or SO_SNDTIMEO to `ms` unless it already holds it. A blocking read or write that waits that long
/// without moving a byte then fails with EAGAIN.
fn armSockTimeout(fd: socket_t, opt: u32, ms: u32, current: *u32) bool {
    if (current.* == ms) return true;
    const tv: posix.timeval = .{ .sec = @intCast(ms / 1000), .usec = @intCast(@as(u32, ms % 1000) * 1000) };
    const r = posix.system.setsockopt(fd, posix.SOL.SOCKET, opt, @ptrCast(&tv), @sizeOf(posix.timeval));
    if (posix.errno(r) != .SUCCESS) return false;
    current.* = ms;
    return true;
}

/// Milliseconds left until `deadline`, at least 1; null once it has passed.
fn msLeft(deadline: u64, clock_ms: ?*const fn () u64) ?u32 {
    const now = nowMs(clock_ms);
    if (now >= deadline) return null;
    return @intCast(@min(deadline - now, std.math.maxInt(u32)));
}

fn monoMs() u64 {
    return @intCast(@divTrunc(clock.monoNs(), std.time.ns_per_ms));
}

/// Absolute millisecond deadline `ms` from now, for `Peer.deadline_ms`.
pub fn deadlineFromNow(ms: u32) u64 {
    return monoMs() + ms;
}

/// `cap`, or what is left until `deadline_ms` when that is sooner. Zero means the deadline has already passed.
/// `clock_ms` is the same clock the deadline was taken on; null is wall time.
fn stageBudget(cap: u32, deadline_ms: ?u64, clock_ms: ?*const fn () u64) u32 {
    const deadline = deadline_ms orelse return cap;
    const now = nowMs(clock_ms);
    if (now >= deadline) return 0;
    return @intCast(@min(@as(u64, cap), deadline - now));
}

fn nowMs(clock_ms: ?*const fn () u64) u64 {
    if (clock_ms) |f| return f();
    return monoMs();
}

fn closeFd(fd: socket_t) void {
    if (builtin.os.tag == .windows) {
        _ = WinSocket.closesocket(fd);
        return;
    }
    _ = posix.system.close(fd);
}

const WriteError = error{ SendFailed, WouldBlock, Backstop };
const ReadError = error{ ReadFailed, ConnectionReset, WouldBlock, Backstop };

/// Write all of `buf`. `error.WouldBlock`: `idle_ms` passed with no byte taken, or `stage` (an absolute deadline,
/// for the handshake) passed. Every byte taken restarts the idle wait; a signal interrupting a wait does not, since
/// the socket timeout is set to the time left before each write.
fn writeAllBy(fd: socket_t, buf: []const u8, idle_ms: u32, stage: ?u64, send_rate: ?*SendRate, opts: *SockTimeouts) WriteError!void {
    if (builtin.os.tag == .windows) return WinSocket.write(fd, buf, idle_ms, stage, send_rate, opts);
    const clock_ms = opts.clock_ms;
    var deadline = nowMs(clock_ms) + idle_ms;
    if (stage) |d| deadline = @min(deadline, d);
    // A test clock must not block inside one write for the whole socket timeout: a partial send then restarts the
    // idle deadline, and the virtual clock is only noticed on the next wake. Wake often, and give up on the virtual
    // deadline. The wall-clock check is a backstop and a different error, so a test cannot mistake it for the deadline.
    if (clock_ms != null) {
        if (!armSockTimeout(fd, posix.SO.SNDTIMEO, 20, &opts.snd_ms)) return error.SendFailed;
        const real_start = monoMs();
        var off: usize = 0;
        while (off < buf.len) {
            const now = nowMs(clock_ms);
            if (send_rate) |sr| if (sr.isStalled(now)) {
                noteDeadline(.virtual, real_start, .write);
                return error.WouldBlock;
            };
            if (now >= deadline) {
                noteDeadline(.virtual, real_start, .write);
                return error.WouldBlock;
            }
            if (monoMs() - real_start > 120_000) {
                noteDeadline(.backstop, real_start, .write);
                return error.Backstop;
            }
            var pfd = [_]posix.pollfd{.{ .fd = fd, .events = posix.POLL.OUT, .revents = 0 }};
            const pr = posix.system.poll(&pfd, 1, 20);
            switch (posix.errno(pr)) {
                .SUCCESS => {},
                .INTR => continue,
                else => return error.SendFailed,
            }
            if (pr == 0) {
                expireBlockedTestWait(clock_ms.?, deadline);
                continue;
            }
            // One blocking send of everything would return only at its end if the peer reads fast, and the clock with it.
            const r = sendNoSignal(fd, buf[off..][0..@min(buf.len - off, 4096)]);
            switch (posix.errno(r)) {
                .SUCCESS => {},
                .INTR => continue,
                .AGAIN => {
                    expireBlockedTestWait(clock_ms.?, deadline);
                    continue;
                },
                else => return error.SendFailed,
            }
            const n: usize = @intCast(r);
            if (n == 0) return error.SendFailed;
            off += n;
            const after = nowMs(clock_ms);
            if (send_rate) |sr| sr.record(after, n);
            deadline = after + idle_ms;
            if (stage) |d| deadline = @min(deadline, d);
        }
        return;
    }
    var off: usize = 0;
    while (off < buf.len) {
        if (send_rate) |sr| if (sr.isStalled(monoMs())) return error.WouldBlock;
        const left = msLeft(deadline, null) orelse return error.WouldBlock;
        // Keep SO_SNDTIMEO at a constant 1 s while checking the sliding send-rate window so setsockopt runs once.
        const wait = if (send_rate != null) @min(left, send_rate_bucket_ms) else left;
        if (!armSockTimeout(fd, posix.SO.SNDTIMEO, wait, &opts.snd_ms)) return error.SendFailed;
        const r = sendNoSignal(fd, buf[off..]);
        switch (posix.errno(r)) {
            .SUCCESS => {},
            .INTR => continue,
            .AGAIN => if (send_rate != null) continue else return error.WouldBlock,
            else => return error.SendFailed,
        }
        const n: usize = @intCast(r);
        if (n == 0) return error.SendFailed;
        off += n;
        const after = monoMs();
        if (send_rate) |sr| sr.record(after, n);
        deadline = after + idle_ms;
        if (stage) |d| deadline = @min(deadline, d);
    }
}

fn sendError(err: WriteError) Error {
    return switch (err) {
        error.WouldBlock => error.SendTimeout,
        error.SendFailed => error.SendFailed,
        error.Backstop => error.WallClockBackstop,
    };
}

/// The read for a socket that refused its receive timeout. macOS refuses every socket option once the connection is
/// shut both ways, as a reset or a close the peer finished leave it, so the timeout fails just when the read would say
/// why: it is asked without waiting, and a reset is `error.ConnectionReset` (an idle pooled connection S3 dropped is
/// closed before the response, not a failed read), the end of the stream 0. Elsewhere, and for anything else, the
/// refusal is a local failure.
fn readShut(fd: socket_t, buf: []u8) ReadError!usize {
    if (comptime !builtin.target.os.tag.isDarwin()) return error.ReadFailed;
    const r = posix.system.recvfrom(fd, buf.ptr, buf.len, posix.MSG.DONTWAIT, null, null);
    return switch (posix.errno(r)) {
        .SUCCESS => @intCast(r),
        .CONNRESET, .CONNABORTED, .TIMEDOUT => error.ConnectionReset,
        else => error.ReadFailed,
    };
}

/// One read, by `deadline` (absolute, `monoMs`). `error.WouldBlock`: the deadline passed without a byte arriving.
/// A signal interrupting the wait does not extend it: the socket timeout is set to the time left before each try.
fn readBy(fd: socket_t, buf: []u8, deadline: u64, opts: *SockTimeouts) ReadError!usize {
    if (builtin.os.tag == .windows) return WinSocket.read(fd, buf, deadline, opts);
    if (opts.clock_ms) |clock_ms| {
        if (!armSockTimeout(fd, posix.SO.RCVTIMEO, 20, &opts.rcv_ms)) return readShut(fd, buf);
        const real_start = monoMs();
        while (true) {
            if (clock_ms() >= deadline) {
                noteDeadline(.virtual, real_start, .read);
                return error.WouldBlock;
            }
            if (monoMs() - real_start > 120_000) {
                noteDeadline(.backstop, real_start, .read);
                return error.Backstop;
            }
            var pfd = [_]posix.pollfd{.{ .fd = fd, .events = posix.POLL.IN, .revents = 0 }};
            const pr = posix.system.poll(&pfd, 1, 20);
            switch (posix.errno(pr)) {
                .SUCCESS => {},
                .INTR => continue,
                else => return error.ReadFailed,
            }
            if (pr == 0) {
                expireBlockedTestWait(clock_ms, deadline);
                continue;
            }
            const r = posix.system.read(fd, buf.ptr, buf.len);
            switch (posix.errno(r)) {
                .SUCCESS => return @intCast(r),
                .INTR, .AGAIN => continue,
                .CONNRESET, .CONNABORTED, .TIMEDOUT => return error.ConnectionReset,
                else => return error.ReadFailed,
            }
        }
    }
    while (true) {
        const left = msLeft(deadline, null) orelse return error.WouldBlock;
        if (!armSockTimeout(fd, posix.SO.RCVTIMEO, left, &opts.rcv_ms)) return readShut(fd, buf);
        const r = posix.system.read(fd, buf.ptr, buf.len);
        return switch (posix.errno(r)) {
            .SUCCESS => @intCast(r),
            .INTR => continue,
            .AGAIN => error.WouldBlock,
            .CONNRESET, .CONNABORTED, .TIMEDOUT => error.ConnectionReset,
            else => error.ReadFailed,
        };
    }
}

/// The TLS server name in `host`, a host name or IP literal optionally written as an HTTP authority: `:port`, IPv6
/// brackets and a trailing dot are dropped (`store.local:9000` -> `store.local`, `[::1]:9000` -> `::1`).
pub fn serverName(host: []const u8) []const u8 {
    var h = host;
    if (h.len > 0 and h[0] == '[') {
        const close = std.mem.indexOfScalar(u8, h, ']') orelse return h;
        return h[1..close];
    }
    // More than one colon is a bare IPv6 literal, not a host and port.
    if (std.mem.indexOfScalar(u8, h, ':')) |colon| {
        if (std.mem.indexOfScalarPos(u8, h, colon + 1, ':') == null) h = h[0..colon];
    }
    if (h.len > 1 and h[h.len - 1] == '.') h = h[0 .. h.len - 1];
    return h;
}

// ============================================================
// Tests
// ============================================================

const testing = std.testing;
const c = boring.tls.c;
const test_server = @import("tls_test_server.zig");
const retry = @import("retry.zig");

test "serverName drops the port, IPv6 brackets and a trailing dot" {
    try testing.expectEqualStrings("s3.us-east-1.amazonaws.com", serverName("s3.us-east-1.amazonaws.com"));
    try testing.expectEqualStrings("store.local", serverName("store.local:9000"));
    try testing.expectEqualStrings("store.local", serverName("store.local.:9000"));
    try testing.expectEqualStrings("10.0.0.5", serverName("10.0.0.5:9000"));
    try testing.expectEqualStrings("::1", serverName("[::1]:9000"));
    try testing.expectEqualStrings("::1", serverName("[::1]"));
    try testing.expectEqualStrings("fe80::1", serverName("fe80::1"));
}

test "SNI carries the bare host name, and nothing for an IP literal" {
    var pki = try test_server.Pki.init();
    defer pki.deinit();
    var leaf = try pki.issue("sni.test", "DNS:sni.test,IP:127.0.0.1");
    defer leaf.deinit();

    // SNI alone is under test here; the certificate checks have their own test.
    var context = try ClientContext.init(.{ .verify_certificate = false });
    defer context.deinit();

    const Case = struct { host: []const u8, sni: ?[]const u8 };
    for ([_]Case{
        .{ .host = "sni.test", .sni = "sni.test" },
        .{ .host = "sni.test:9000", .sni = "sni.test" },
        .{ .host = "127.0.0.1", .sni = null },
        .{ .host = "127.0.0.1:9000", .sni = null },
        .{ .host = "[::1]:9000", .sni = null },
    }) |case| {
        var server: test_server.Server = undefined;
        try server.start(&leaf, 1);
        var conn = Connection.connectWithContext(testing.allocator, &context, .loopback(server.port), case.host);
        if (conn) |*cn| cn.deinit() else |_| {}
        try server.finish();
        _ = try conn;
        try testing.expect(server.handshake_ok);
        if (case.sni) |want| {
            try testing.expectEqualStrings(want, server.sni() orelse "(none)");
        } else if (server.sni()) |got| {
            std.debug.print("host {s}: unexpected SNI {s}\n", .{ case.host, got });
            return error.TestUnexpectedResult;
        }
    }
}

const Verdict = enum { accepted, rejected };

/// Connect to a server presenting `leaf` under the name `host`, trusting `ca`, and report whether the client took it.
fn handshakeVerdict(ca: *boring.tls.c.X509, leaf: *const test_server.Leaf, host: []const u8) !Verdict {
    var server: test_server.Server = undefined;
    try server.start(leaf, 1);
    var context = try ClientContext.init(.{ .ca_cert = ca });
    defer context.deinit();
    var conn = Connection.connectWithContext(testing.allocator, &context, .loopback(server.port), host);
    if (conn) |*cn| cn.deinit() else |_| {}
    try server.finish();
    _ = conn catch |err| switch (err) {
        error.CertificateRejected => return .rejected,
        else => return err,
    };
    try testing.expect(server.handshake_ok);
    return .accepted;
}

test "the server certificate must name the host it was reached by" {
    var pki = try test_server.Pki.init();
    defer pki.deinit();
    const Case = struct { cn: [:0]const u8 = "leaf", san: ?[:0]const u8, host: []const u8, want: Verdict };
    for ([_]Case{
        .{ .san = "DNS:good.test", .host = "good.test", .want = .accepted },
        .{ .san = "DNS:good.test", .host = "good.test:9000", .want = .accepted },
        .{ .san = "DNS:good.test", .host = "GOOD.test.", .want = .accepted },
        // A valid certificate for some other name: the man in the middle.
        .{ .san = "DNS:other.test", .host = "good.test", .want = .rejected },
        .{ .san = "DNS:other.test", .host = "good.test:9000", .want = .rejected },
        // The subject CN is not a name: only subjectAltNames count.
        .{ .cn = "good.test", .san = "DNS:other.test", .host = "good.test", .want = .rejected },
        .{ .cn = "good.test", .san = null, .host = "good.test", .want = .rejected },
        // A wildcard covers exactly one label, which is why dotted S3 buckets go path-style.
        .{ .san = "DNS:*.s3.test", .host = "bucket.s3.test", .want = .accepted },
        .{ .san = "DNS:*.s3.test", .host = "my.bucket.s3.test", .want = .rejected },
        // An IP endpoint matches an IP subjectAltName only, never a DNS name spelling the address.
        .{ .san = "IP:127.0.0.1", .host = "127.0.0.1", .want = .accepted },
        .{ .san = "DNS:good.test,IP:127.0.0.1", .host = "127.0.0.1:9000", .want = .accepted },
        .{ .san = "DNS:127.0.0.1", .host = "127.0.0.1", .want = .rejected },
        .{ .san = "IP:127.0.0.2", .host = "127.0.0.1", .want = .rejected },
        .{ .san = "IP:127.0.0.1", .host = "good.test", .want = .rejected },
    }) |case| {
        var leaf = try pki.issue(case.cn, case.san);
        defer leaf.deinit();
        const got = try handshakeVerdict(pki.ca, &leaf, case.host);
        if (got != case.want) {
            const fmt = "cn={s} san={s} host={s}: {t}, want {t}\n";
            std.debug.print(fmt, .{ case.cn, case.san orelse "-", case.host, got, case.want });
            return error.TestUnexpectedResult;
        }
    }
}

test "a certificate from an untrusted CA is rejected whatever it names" {
    var pki = try test_server.Pki.init();
    defer pki.deinit();
    var stranger = try test_server.Pki.init();
    defer stranger.deinit();
    var leaf = try stranger.issue("good.test", "DNS:good.test");
    defer leaf.deinit();
    try testing.expectEqual(Verdict.rejected, try handshakeVerdict(pki.ca, &leaf, "good.test"));
}

test "every connection on every thread shares one client context" {
    const Worker = struct {
        fn run(out: *?*c.SSL_CTX) void {
            const context = sharedContext() catch return;
            var client = boring.tls_client.TlsClient.init(testing.allocator, context, "s3.test") catch return;
            defer client.deinit();
            out.* = c.SSL_get_SSL_CTX(client.ssl);
        }
    };
    // Eight threads at once, as a cold pool fill opens its connections.
    var got: [8]?*c.SSL_CTX = @splat(null);
    var threads: [8]std.Thread = undefined;
    for (&threads, &got) |*t, *g| t.* = try std.Thread.spawn(.{}, Worker.run, .{g});
    for (threads) |t| t.join();
    const want = (try sharedContext()).ctx;
    for (got) |g| try testing.expectEqual(@as(?*c.SSL_CTX, want), g);
    try testing.expectEqual(want, (try sharedContext()).ctx);
}

test "the embedded Amazon roots are the five pinned certificates" {
    const want = [_][]const u8{
        "8ECDE6884F3D87B1125BA31AC3FCB13D7016DE7F57CC904FE1CB97C6AE98196E", // Amazon Root CA 1
        "1BA5B2AA8C65401A82960118F80BEC4F62304D83CEC4713A19C39C011EA46DB4", // Amazon Root CA 2
        "18CE6CFE7BF14E60B2E347B8DFE868CB31D02EBB3ADA271569F50343B46DB3A4", // Amazon Root CA 3
        "E35D28419ED02025CFA69038CD623962458DA5C695FBDEA3C22B0BFB25897092", // Amazon Root CA 4
        "568D6905A2C88708A4B3025190EDCFEDB1974A606A13C6E5290FCB2AE63EDAB5", // Starfield Services Root CA - G2
    };
    const bio = c.BIO_new_mem_buf(amazon_roots.ptr, @intCast(amazon_roots.len)).?;
    defer _ = c.BIO_free(bio);
    var n: usize = 0;
    while (c.PEM_read_bio_X509(bio, null, null, null)) |x| : (n += 1) {
        defer c.X509_free(x);
        var md: [32]u8 = undefined;
        var md_len: c_uint = 0;
        try testing.expect(c.X509_digest(x, c.EVP_sha256(), &md, &md_len) == 1);
        try testing.expect(n < want.len);
        var hex: [64]u8 = undefined;
        _ = try std.fmt.bufPrint(&hex, "{X}", .{&md});
        try testing.expectEqualStrings(want[n], &hex);
    }
    c.ERR_clear_error();
    try testing.expectEqual(want.len, n);
    var context = try ClientContext.init(.{ .ca_pem = amazon_roots });
    context.deinit();
}

test "only AWS endpoints prefer the Amazon roots" {
    for ([_][]const u8{ "bkt.s3.us-west-2.amazonaws.com", "s3.us-west-2.amazonaws.com", "S3.AMAZONAWS.COM" }) |h|
        try testing.expect(isAwsEndpoint(h));
    for ([_][]const u8{
        "acct.r2.cloudflarestorage.com",
        "amazonaws.com",
        ".amazonaws.com",
        "evil-amazonaws.com",
        "s3.amazonaws.com.evil.test",
        "s3.cn-north-1.amazonaws.com.cn",
        "127.0.0.1",
        "localhost",
    }) |h| try testing.expect(!isAwsEndpoint(h));
}

test "a certificate the preferred roots reject is verified again against the system ones" {
    var pki = try test_server.Pki.init();
    defer pki.deinit();
    var other = try test_server.Pki.init();
    defer other.deinit();
    var fallback: LazyContext = .{ .options = .{ .ca_cert = pki.ca } };
    defer fallback.deinitForTest();
    const host = "bkt.s3.us-west-2.amazonaws.com";

    // Preferred roots that verify it: one connection, and the fallback is never built.
    {
        var leaf = try pki.issue("leaf", "DNS:" ++ host);
        defer leaf.deinit();
        var pref: Preference = .{ .lazy = .{ .options = .{ .ca_cert = pki.ca } } };
        defer pref.lazy.deinitForTest();
        var server: test_server.Server = undefined;
        try server.start(&leaf, 1);
        var conn = Connection.connectPreferring(testing.allocator, &pref, &fallback, .loopback(server.port), host);
        if (conn) |*cn| cn.deinit() else |_| {}
        try server.finish();
        _ = try conn;
        try testing.expect(!pref.abandoned.load(.monotonic));
        try testing.expect(!fallback.ready.load(.monotonic));
    }
    // Preferred roots that do not: a second connection under the fallback, which later connections go to directly.
    {
        var leaf = try pki.issue("leaf", "DNS:" ++ host);
        defer leaf.deinit();
        var pref: Preference = .{ .lazy = .{ .options = .{ .ca_cert = other.ca } } };
        defer pref.lazy.deinitForTest();
        var server: test_server.Server = undefined;
        try server.start(&leaf, 3);
        for (0..2) |_| {
            const port = server.port;
            var conn = try Connection.connectPreferring(testing.allocator, &pref, &fallback, .loopback(port), host);
            conn.deinit();
            try testing.expect(pref.abandoned.load(.monotonic));
        }
        try server.finish();
        try testing.expect(server.handshake_ok);
    }
    // A certificate neither trusts, or one naming another host, still fails.
    {
        var stranger = try test_server.Pki.init();
        defer stranger.deinit();
        var leaf = try stranger.issue("leaf", "DNS:" ++ host);
        defer leaf.deinit();
        var pref: Preference = .{ .lazy = .{ .options = .{ .ca_cert = other.ca } } };
        defer pref.lazy.deinitForTest();
        var server: test_server.Server = undefined;
        try server.start(&leaf, 2);
        const conn = Connection.connectPreferring(testing.allocator, &pref, &fallback, .loopback(server.port), host);
        try server.finish();
        try testing.expectError(error.CertificateRejected, conn);
    }
}

test "a handshake that fails before any certificate is a retryable failure, not a rejected certificate" {
    var pki = try test_server.Pki.init();
    defer pki.deinit();
    var leaf = try pki.issue("leaf", "DNS:bkt.s3.us-west-2.amazonaws.com");
    defer leaf.deinit();
    var fallback: LazyContext = .{ .options = .{ .ca_cert = pki.ca } };
    defer fallback.deinitForTest();
    var pref: Preference = .{ .lazy = .{ .options = .{ .ca_cert = pki.ca } } };
    defer pref.lazy.deinitForTest();

    // The server answers the ClientHello with a handshake_failure alert.
    var server: test_server.Server = undefined;
    // Two accepts: a mistaken fallback to the system roots gets its second connection refused the same way.
    try server.startWith(&leaf, 2, .alert);
    const conn = Connection.connectPreferring(
        testing.allocator,
        &pref,
        &fallback,
        .loopback(server.port),
        "bkt.s3.us-west-2.amazonaws.com",
    );
    try server.finish();
    try testing.expectError(error.HandshakeFailed, conn);
    try testing.expectEqual(@as(usize, 1), server.accepted);
    try testing.expectEqual(retry.Failure.transient, retry.classifyConnect(error.HandshakeFailed));
    // Nothing was learnt about the Amazon roots.
    try testing.expect(!pref.abandoned.load(.monotonic));
    try testing.expect(!fallback.ready.load(.monotonic));
}

test "Timeouts.fromEnv takes positive overrides and keeps the defaults otherwise" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const block = [_:null]?[*:0]const u8{
        "ZPQ_S3_CONNECT_TIMEOUT_MS=250",
        "ZPQ_S3_HANDSHAKE_TIMEOUT_MS=0",
        "ZPQ_S3_FIRST_BYTE_TIMEOUT_MS=abc",
        "ZPQ_S3_IDLE_TIMEOUT_MS= 30000",
    };
    const t = Timeouts.fromEnv(.{ .block = .{ .slice = &block } });
    try testing.expectEqual(@as(u32, 250), t.connect_ms);
    try testing.expectEqual(@as(u32, 5_000), t.handshake_ms);
    try testing.expectEqual(@as(u32, 10_000), t.first_byte_ms);
    try testing.expectEqual(@as(u32, 30_000), t.idle_ms);
    try testing.expectEqual(Timeouts{}, Timeouts.fromEnv(.empty));
}

/// Milliseconds since `t0` (from `monoMs`).
fn sinceMs(t0: u64) u64 {
    return monoMs() - t0;
}

const short: Timeouts = .{ .connect_ms = 200, .handshake_ms = 200, .first_byte_ms = 200, .idle_ms = 200 };

test "a TLS handshake the server never answers fails within its timeout, as a retryable connect failure" {
    var pki = try test_server.Pki.init();
    defer pki.deinit();
    var leaf = try pki.issue("mute.test", "DNS:mute.test");
    defer leaf.deinit();
    var server: test_server.Server = undefined;
    try server.startWith(&leaf, 1, .mute);
    defer server.finish() catch {};
    var context = try ClientContext.init(.{ .verify_certificate = false });
    defer context.deinit();

    var peer: Peer = .loopback(server.port);
    peer.timeouts = short;
    var timing: HandshakeTiming = .{};
    peer.handshake_timing = &timing;
    const t0 = monoMs();
    const got = Connection.connectWithContext(testing.allocator, &context, peer, "mute.test");
    try testing.expectError(error.HandshakeTimeout, got);
    try testing.expect(timing.sum_ns > 0);
    try testing.expectEqual(timing.sum_ns, timing.max_ns);
    try testing.expect(sinceMs(t0) < 2_000);
    try testing.expectEqual(retry.Failure.transient, retry.classifyConnect(error.HandshakeTimeout));
}

test "a TLS response that never starts fails with FirstByteTimeout, and a request on it may not be retried at once" {
    var pki = try test_server.Pki.init();
    defer pki.deinit();
    var leaf = try pki.issue("hold.test", "DNS:hold.test");
    defer leaf.deinit();
    var server: test_server.Server = undefined;
    try server.startWith(&leaf, 1, .hold);
    defer server.finish() catch {};
    var context = try ClientContext.init(.{ .verify_certificate = false });
    defer context.deinit();

    var peer: Peer = .loopback(server.port);
    peer.timeouts = short;
    var conn = try Connection.connectWithContext(testing.allocator, &context, peer, "hold.test");
    defer conn.deinit();
    try conn.send("GET /k HTTP/1.1\r\nHost: hold.test\r\n\r\n");
    var buf: [64]u8 = undefined;
    const t0 = monoMs();
    try testing.expectError(error.FirstByteTimeout, conn.recv(&buf));
    try testing.expect(sinceMs(t0) >= 150 and sinceMs(t0) < 2_000);
    // Charged and backed off on a new connection, whether or not this one came from the pool.
    const fbt = error.FirstByteTimeout;
    try testing.expectEqual(retry.Failure.stalled, retry.classify(fbt, .{ .idempotent = true, .reused = true }));
    try testing.expectEqual(retry.Failure.fatal, retry.classify(fbt, .{ .idempotent = false, .reused = false }));
}

test "a connect the listener never completes fails within its timeout" {
    const test_posix = if (builtin.os.tag == .windows) @import("win_test_socket.zig") else std.posix;
    // A listener that never accepts, with the shortest backlog: once its queue is full the kernel drops further SYNs,
    // so a connect waits on retransmissions with no answer, as an unreachable front end looks. macOS queues every
    // connection to it, but drops a SYN to a socket that is bound and not listening: there that is the front end.
    const lfd_r = test_posix.system.socket(test_posix.AF.INET, test_posix.SOCK.STREAM, test_posix.IPPROTO.TCP);
    if (test_posix.errno(lfd_r) != .SUCCESS) return error.SkipZigTest;
    const lfd: socket_t = @intCast(lfd_r);
    defer closeFd(lfd);
    var addr: test_posix.sockaddr.in = .{ .port = 0, .addr = @bitCast([4]u8{ 127, 0, 0, 1 }) };
    var len: test_posix.socklen_t = @sizeOf(test_posix.sockaddr.in);
    if (test_posix.errno(test_posix.system.bind(lfd, @ptrCast(&addr), len)) != .SUCCESS) return error.SkipZigTest;
    if (!builtin.target.os.tag.isDarwin() and test_posix.errno(test_posix.system.listen(lfd, 0)) != .SUCCESS) return error.SkipZigTest;
    if (test_posix.errno(test_posix.system.getsockname(lfd, @ptrCast(&addr), &len)) != .SUCCESS) return error.SkipZigTest;

    var peer: Peer = .loopback(std.mem.bigToNative(u16, addr.port));
    peer.timeouts = short;
    var opened: [8]?Connection = @splat(null);
    defer for (&opened) |*o| if (o.*) |*conn| conn.deinit();
    for (&opened) |*o| {
        const t0 = monoMs();
        o.* = Connection.connectPlain(testing.allocator, peer) catch |err| {
            try testing.expectEqual(error.ConnectTimeout, err);
            try testing.expect(sinceMs(t0) >= 150 and sinceMs(t0) < 2_000);
            try testing.expectEqual(retry.Failure.transient, retry.classifyConnect(err));
            return;
        };
    }
    return error.SkipZigTest; // this kernel queued every connection: nothing to time out here
}

/// Interrupts one thread with SIGUSR1 every 20 ms, through a handler installed without SA_RESTART, so each of its
/// blocking reads and writes keeps returning EINTR, as a profiler's or runtime's signals do.
const Interrupter = struct {
    target: std.c.pthread_t,
    stop: std.atomic.Value(bool) = .init(false),
    sent: std.atomic.Value(u32) = .init(0),
    old: posix.Sigaction = undefined,
    thread: std.Thread = undefined,

    fn ignore(_: posix.SIG) callconv(.c) void {}

    fn start(self: *Interrupter) !void {
        const act: posix.Sigaction = .{ .handler = .{ .handler = ignore }, .mask = posix.sigemptyset(), .flags = 0 };
        posix.sigaction(.USR1, &act, &self.old);
        errdefer posix.sigaction(.USR1, &self.old, null);
        self.thread = try std.Thread.spawn(.{}, run, .{self});
    }

    fn run(self: *Interrupter) void {
        while (!self.stop.load(.acquire)) {
            _ = std.c.pthread_kill(self.target, .USR1);
            _ = self.sent.fetchAdd(1, .monotonic);
            const ts: posix.timespec = .{ .sec = 0, .nsec = 20 * std.time.ns_per_ms };
            _ = posix.system.nanosleep(&ts, null);
        }
    }

    fn finish(self: *Interrupter) void {
        self.stop.store(true, .release);
        self.thread.join();
        posix.sigaction(.USR1, &self.old, null);
    }
};

test "signals interrupting a wait do not extend the handshake, first-byte, idle read or send deadlines" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "signal-interrupted waits");
    var irq: Interrupter = .{ .target = std.c.pthread_self() };
    try irq.start();
    defer irq.finish();

    {
        var pki = try test_server.Pki.init();
        defer pki.deinit();
        var leaf = try pki.issue("mute.test", "DNS:mute.test");
        defer leaf.deinit();
        var server: test_server.Server = undefined;
        try server.startWith(&leaf, 1, .mute);
        defer server.finish() catch {};
        var context = try ClientContext.init(.{ .verify_certificate = false });
        defer context.deinit();
        var peer: Peer = .loopback(server.port);
        peer.timeouts = short;
        const t0 = monoMs();
        const got = Connection.connectWithContext(testing.allocator, &context, peer, "mute.test");
        try testing.expectError(error.HandshakeTimeout, got);
        try testing.expect(sinceMs(t0) >= 150 and sinceMs(t0) < 600);
    }
    {
        var pki = try test_server.Pki.init();
        defer pki.deinit();
        var leaf = try pki.issue("hold.test", "DNS:hold.test");
        defer leaf.deinit();
        var server: test_server.Server = undefined;
        try server.startWith(&leaf, 1, .hold);
        defer server.finish() catch {};
        var context = try ClientContext.init(.{ .verify_certificate = false });
        defer context.deinit();
        var peer: Peer = .loopback(server.port);
        peer.timeouts = short;
        var conn = try Connection.connectWithContext(testing.allocator, &context, peer, "hold.test");
        defer conn.deinit();
        try conn.send("GET /k HTTP/1.1\r\nHost: hold.test\r\n\r\n");
        var buf: [64]u8 = undefined;
        const t0 = monoMs();
        try testing.expectError(error.FirstByteTimeout, conn.recv(&buf));
        try testing.expect(sinceMs(t0) >= 150 and sinceMs(t0) < 600);
    }
    {
        // A plain connection over a socket pair whose far end neither writes nor reads.
        var fds: [2]i32 = undefined;
        if (posix.errno(posix.system.socketpair(posix.AF.UNIX, posix.SOCK.STREAM, 0, &fds)) != .SUCCESS)
            return error.SkipZigTest;
        defer closeFd(fds[1]);
        var conn: Connection = .{ .fd = fds[0], .tls = undefined, .allocator = testing.allocator, .plain = true };
        defer conn.deinit();
        conn.setTimeouts(short);
        var buf: [64]u8 = undefined;
        var t0 = monoMs();
        try testing.expectError(error.ReadTimeout, conn.recv(&buf));
        try testing.expect(sinceMs(t0) >= 150 and sinceMs(t0) < 600);

        const big = try testing.allocator.alloc(u8, 8 << 20);
        defer testing.allocator.free(big);
        @memset(big, 'x');
        t0 = monoMs();
        try testing.expectError(error.SendTimeout, conn.send(big));
        try testing.expect(sinceMs(t0) >= 150 and sinceMs(t0) < 600);
    }
    // At 20 ms apart, each 200 ms wait above was interrupted several times.
    try testing.expect(irq.sent.load(.monotonic) >= 20);
}

test "regression: an attempt's deadline never runs past the invocation's" {
    var conn: Connection = undefined;
    conn.timeouts = .{};
    conn.deadline_ms = null;
    // The Lambda's last second: a request armed now must be done by then, not 30 s on.
    setInvocationDeadline(100);
    defer setInvocationDeadline(null);
    const before = monoMs();
    conn.armDeadline(0, null);
    try std.testing.expect(conn.deadline_ms.? <= before + 100 + 5);
    setInvocationDeadline(null);
    conn.armDeadline(0, null);
    try std.testing.expect(conn.deadline_ms.? >= before + conn.timeouts.request_ms);
}

test "SendRate sliding window catches trickle after burst and passes steady or boundary rates" {
    const t = std.testing;
    // Initial 2 MB burst followed by 9 KB/s trickle: holds through second 10, stalls at second 11.
    var burst = SendRate.init(0, 64 * 1024);
    burst.record(0, 2 * 1024 * 1024);
    for (1..11) |sec| {
        burst.record(sec * 1_000, 9_000);
        try t.expect(!burst.isStalled(sec * 1_000));
    }
    burst.record(11 * 1_000, 9_000);
    try t.expect(burst.isStalled(11 * 1_000));

    // Steady 100 KB/s for 30 s never stalls.
    var steady = SendRate.init(0, 64 * 1024);
    for (0..31) |sec| {
        steady.record(sec * 1_000, 100_000);
        try t.expect(!steady.isStalled(sec * 1_000));
    }

    // Exact 64 KiB/s boundary never stalls.
    var exact = SendRate.init(0, 64 * 1024);
    for (0..25) |sec| {
        exact.record(sec * 1_000, 64 * 1024);
        try t.expect(!exact.isStalled(sec * 1_000));
    }

    // min_rate = 0 disables the sliding window.
    var conn: Connection = undefined;
    conn.timeouts = .{ .min_rate = 0 };
    conn.send_rate = null;
    conn.armSendRate();
    try t.expect(conn.send_rate == null);
}
