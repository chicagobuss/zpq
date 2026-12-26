//! Streaming S3 multipart upload sink.
//!
//! Producers `push(bytes)` repeatedly; the sink tops up any partial
//! buffer, then schedules full `UploadPart` tasks on a long-lived
//! `Io.Group`. Concurrent in-flight uploads are bounded by
//! BYTES not part count (Vortex's pattern), via a mutex+condition
//! around `bytes_in_flight`. `close` flushes any remainder, awaits
//! the group, and either calls `CompleteMultipartUpload` or falls
//! back to a single `PutObject` if no part ever flushed.
//!
//! Worker tasks use the existing connection pool from `pool.zig` and
//! the `createMultipart` / `completeMultipart` helpers from `s3.zig`,
//! keeping HTTP/SigV4 details in one place.

const std = @import("std");
const builtin = @import("builtin");
const clock = @import("../clock.zig");
const nowMonoNs = clock.monoNs;
const Io = std.Io;
const posix = if (builtin.os.tag == .windows) @import("win_test_socket.zig") else std.posix;
const s3 = @import("s3.zig");
const tls = @import("tls.zig");
const http = @import("http.zig");
const sigv4 = @import("sigv4.zig");
const azure_auth = @import("azure_auth.zig");
const retry = @import("retry.zig");
const profile = @import("../profile.zig");
const diag_mod = @import("../core/diag.zig");
const Diag = diag_mod.Diag;
const S3Failure = diag_mod.S3Failure;

/// Percent-encode an S3 query-parameter value (RFC 3986: keep the unreserved
/// set A-Za-z0-9-._~, escape everything else as %XX). `sigv4.zig` signs the
/// query string as-is (assumes it's already encoded), and S3 multipart upload
/// IDs routinely contain '+', '/', '=' — so the raw value must be encoded
/// before it goes into the query or both the SigV4 signature and S3's own
/// query parse break. Matches the canonical-query encoding SigV4 expects.
fn uriEncodeQueryValue(arena: std.mem.Allocator, s: []const u8) ![]u8 {
    const hex = "0123456789ABCDEF";
    var out: std.ArrayList(u8) = .empty;
    for (s) |c| {
        if (std.ascii.isAlphanumeric(c) or c == '-' or c == '.' or c == '_' or c == '~') {
            try out.append(arena, c);
        } else {
            try out.appendSlice(arena, &.{ '%', hex[c >> 4], hex[c & 0xf] });
        }
    }
    return out.toOwnedSlice(arena);
}

/// Smaller parts with high concurrency. The narrow per-part wall
/// time (8 MB / ~100 MB-per-second effective ≈ 80 ms) lets many
/// parts overlap, and total upload wall is bounded by the slowest
/// part rather than the sum. For 65 MB output: 8-9 parts at ~80 ms
/// each running concurrently lands ~80 ms wall + Complete RT
/// instead of 4 × ~250 ms = 1000 ms serialized via backpressure.
pub const TARGET_PART_SIZE: usize = 8 * 1024 * 1024;
pub const MAX_PARTS: u32 = 10_000;
pub const AZURE_MAX_BLOCKS: u32 = 50_000;
/// In-flight byte budget. Honest bound: real upload concurrency
/// is capped by the S3 pool's permit count (`s3.MAX_PARTS = 8`),
/// not by this number. Sized to let the producer stage one part
/// ahead per worker — `pool_permits × 2 × target_part_size` —
/// so workers are never idle waiting for buffer fill, but memory
/// doesn't grow without bound. With 8 permits + 8 MB parts that
/// lands at 128 MB. Anything larger just keeps already-encoded
/// part bodies sitting in memory, since there are still only
/// 8 sockets actively uploading.
pub const DEFAULT_MAX_BYTES_IN_FLIGHT: usize = 128 * 1024 * 1024;

pub const Options = struct {
    target_part_size: usize = TARGET_PART_SIZE,
    max_bytes_in_flight: usize = DEFAULT_MAX_BYTES_IN_FLIGHT,
    /// Optional allocator for per-request HTTP/SigV4 scratch arenas in `partWorker`. Defaults to `gpa` when null.
    /// Keeping worker scratch off the query memory budget ensures an in-flight part upload can always sign, send,
    /// and retry to completion so it can free its counted part buffer back to the budget.
    worker_gpa: ?std.mem.Allocator = null,
    /// Records the upload's requests when set.
    profiler: ?*profile.Profiler = null,
    /// Receives the cause of a failed CreateMultipartUpload or CompleteMultipartUpload; see `core/diag.zig`.
    diag: ?*Diag = null,
    /// Optional hook invoked right before the final publish RPC (`CompleteMultipartUpload`, `PutObject`,
    /// `Put Block List`, or `Put Blob`), after all uncommitted parts have been uploaded and awaited.
    /// Any error aborts the uncommitted upload so nothing is published.
    pre_publish: ?PrePublish = null,
    control: Control = .{},
};

pub const PrePublish = struct {
    ctx: *anyopaque,
    check: *const fn (*anyopaque) anyerror!void,
};

/// How the control-plane requests (Create, Complete, Abort) get their connections. Tests replace `connect` to fail the
/// way a network does, and `policy` to back off briefly.
pub const Control = struct {
    pub const ConnectFn = fn (std.mem.Allocator, s3.Credentials, []const tls.Ipv4, []const u8) s3.Error!tls.Connection;

    connect: *const ConnectFn = s3.connect,
    policy: retry.Policy = retry.default_policy,
};

const EtagSlot = struct {
    buf: [512]u8 = undefined,
    len: usize = 0,
    crc32: [8]u8 = undefined,

    fn slice(self: *const EtagSlot) []const u8 {
        return self.buf[0..self.len];
    }
};

const PartTaskCtx = struct {
    sink: *MultipartSink,
    part_number: u32,
    body: []const u8, // owned by the sink's gpa; freed in the worker
    body_len: usize,
    etag_slot: *EtagSlot,
};

pub const MultipartSink = struct {
    // S3 session
    creds: s3.Credentials,
    url: s3.Url,
    pool: s3.AnyPool,
    criteria: s3.PoolCriteria,
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator, // for ephemeral per-control-message allocs
    io: Io,
    options: Options,

    // Multipart state
    upload_id: ?[]const u8 = null,
    next_part_number: u32 = 1,
    /// Per-sink random prefix embedded in Azure Block IDs so concurrent writers to one blob never collide.
    azure_block_prefix: [10]u8 = @splat(0),

    // Producer-side accumulator
    buffer: std.ArrayList(u8) = .empty,

    // Backpressure: byte-aware bound (Vortex pattern)
    bytes_lock: Io.Mutex = .init,
    bytes_cond: Io.Condition = .init,
    bytes_in_flight: usize = 0,

    // Long-lived group: tasks repeatedly added; resources released
    // when each task returns. We `await` once at close to drain.
    group: Io.Group = .init,

    // Per-part etag storage. Heap-allocated so pointers handed to
    // workers are stable across ArrayList growth.
    etags: std.ArrayList(*EtagSlot) = .empty,

    // First worker error wins; checked at close.
    error_lock: Io.Mutex = .init,
    first_failure: ?S3Failure = null,
    first_named: ?anyerror = null,

    closed: bool = false,

    // Telemetry — populated as the upload progresses, surfaced via
    // `snapshotStats()`. `complete_ns` is the CompleteMultipartUpload
    // round-trip; `await_ns` is how long close() waits for in-flight
    // part workers to drain.
    complete_ns: u64 = 0,
    await_ns: u64 = 0,

    /// `pool_ptr` is `*Pool(N)` for any comptime N — type-erased here
    /// via `AnyPool` so the sink struct itself is not generic.
    pub fn init(
        io: Io,
        gpa: std.mem.Allocator,
        arena: std.mem.Allocator,
        creds: s3.Credentials,
        url: s3.Url,
        pool_ptr: anytype,
        criteria: s3.PoolCriteria,
        options: Options,
    ) MultipartSink {
        var prefix: [10]u8 = @splat(0);
        if (creds.isAzure()) io.random(&prefix);
        return .{
            .creds = creds,
            .url = url,
            .pool = s3.AnyPool.of(pool_ptr),
            .criteria = criteria,
            .gpa = gpa,
            .arena = arena,
            .io = io,
            .options = options,
            .azure_block_prefix = prefix,
        };
    }

    /// Route incoming bytes to the multipart upload with at most one
    /// memcpy of any byte. Three stages:
    ///   1. If the producer buffer is partially full, top it up to a
    ///      complete part and dispatch it via `flushBufferAsPart`
    ///      (zero-copy steal of the buffer).
    ///   2. While the remaining input is at least one part, schedule
    ///      target-sized slices directly from the caller's slice via
    ///      `flushSliceAsPart` (one gpa.dupe per part).
    ///   3. Stash the final sub-target fragment in the buffer.
    ///
    /// Step 2 must not copy the still-unflushed remainder back into the
    /// staging buffer on every part boundary; that turns a single large
    /// encoder push quadratic. This shape copies each byte once: `dupe`
    /// for full parts plus `appendSlice` for the small tail.
    pub fn push(self: *MultipartSink, bytes: []const u8) !void {
        if (self.closed) return error.SinkAlreadyClosed;
        try self.failIfWorkerError();
        var input = bytes;

        // 1. Top up the producer buffer to a full part if we have
        //    enough new bytes to do so. Otherwise just append and
        //    return.
        if (self.buffer.items.len > 0 and
            self.buffer.items.len + input.len >= self.options.target_part_size)
        {
            const need = self.options.target_part_size - self.buffer.items.len;
            try self.buffer.appendSlice(self.gpa, input[0..need]);
            input = input[need..];
            try self.flushBufferAsPart(self.options.target_part_size);
        }

        // 2. Carve off full target-sized slices directly from input.
        //    One `dupe` per part — no remainder shuffling.
        while (input.len >= self.options.target_part_size) {
            const part = input[0..self.options.target_part_size];
            try self.flushSliceAsPart(part);
            input = input[self.options.target_part_size..];
        }

        // 3. Final fragment goes into the producer buffer for the
        //    next push (or close()).
        if (input.len > 0) {
            try self.buffer.appendSlice(self.gpa, input);
        }
    }

    /// Send the producer buffer's first `n` bytes as one multipart
    /// part. Steals the existing buffer (toOwnedSlice) — zero extra
    /// copy. Used when the buffer has been topped up to exactly a
    /// full part and at close() for the trailing fragment.
    fn flushBufferAsPart(self: *MultipartSink, n: usize) !void {
        std.debug.assert(self.buffer.items.len == n);
        try self.ensureUploadId();
        // Reserve in-flight budget before stealing/dispatching so backpressure waits while existing parts drain.
        try self.reserveBytes(n);
        errdefer self.releaseBytes(n);

        var stolen = self.buffer;
        self.buffer = .empty;
        const owned = stolen.toOwnedSlice(self.gpa) catch |err| {
            self.buffer = stolen;
            return err;
        };
        try self.dispatchReservedPart(owned, n);
    }

    /// Send a slice of caller-owned bytes as one multipart part.
    /// Reserves in-flight budget BEFORE copying the slice so a waiting producer does not hold an extra full-part
    /// buffer while sleeping in `reserveBytes`.
    fn flushSliceAsPart(self: *MultipartSink, slice: []const u8) !void {
        try self.ensureUploadId();
        try self.reserveBytes(slice.len);
        errdefer self.releaseBytes(slice.len);

        const owned = try self.gpa.dupe(u8, slice);
        try self.dispatchReservedPart(owned, slice.len);
    }

    fn ensureUploadId(self: *MultipartSink) !void {
        if (self.upload_id != null) return;
        // Azure Block Blobs need no CreateMultipartUpload round trip: blocks stage directly under fixed-length IDs
        // and commit atomically in Put Block List.
        if (self.creds.isAzure()) {
            self.upload_id = "azure-blocks";
            return;
        }
        // Lazy-create on first part. Some outputs are small enough to
        // stay below target_part_size and never flush — they go via
        // single PutObject in close().
        const span = profile.Span.begin(profile.threadOf(self.options.profiler, .writer));
        defer span.end(.upload_create, profile.args(.{0}));
        var failure: S3Failure = .{ .op = .CreateMultipartUpload, .phase = .connect, .bucket = .of(self.url.bucket), .key = .of(self.url.key) };
        const control = self.options.control;
        const arena = self.arena;
        self.upload_id = createMultipartUpload(arena, self.creds, self.url, control, self.io, &failure) catch |err| {
            if (err == error.Canceled) return error.Canceled;
            if (failure.err == null and failure.phase != .response) failure.err = err;
            self.controlFailed(failure);
            // Never guess or abort unknown upload IDs: another writer may have initiated an upload for the same key
            // in the same second. Warn and rely on the bucket's lifecycle rule when our upload ID was never received.
            const maybe_started = failure.phase == .request or (failure.phase == .response and failure.status == 200);
            if (maybe_started) {
                std.log.warn("multipart sink: {f}; an upload for s3://{s}/{s} may have been left open without an upload ID until a lifecycle rule aborts it", .{ failure, self.url.bucket, self.url.key });
            }
            return error.CreateMultipartFailed;
        };
    }

    /// Report a failed control-plane request: always logged, and kept in the query's `Diag` unless it already holds a
    /// detail.
    fn controlFailed(self: *MultipartSink, failure: S3Failure) void {
        std.log.warn("multipart sink: {f}", .{failure});
        const d = self.options.diag orelse return;
        if (d.detail == .none) d.detail = .{ .s3_request = failure };
    }

    /// Common machinery: register the etag slot and spawn the worker for an already-reserved byte budget.
    fn dispatchReservedPart(self: *MultipartSink, owned: []u8, n: usize) !void {
        errdefer self.gpa.free(owned);
        try self.failIfWorkerError();
        const max_parts = if (self.creds.isAzure()) AZURE_MAX_BLOCKS else MAX_PARTS;
        if (self.next_part_number > max_parts) return error.PartNumberOverflow;

        const part_no = self.next_part_number;

        const slot = try self.gpa.create(EtagSlot);
        errdefer self.gpa.destroy(slot);
        slot.* = .{};
        try self.etags.append(self.gpa, slot);
        errdefer _ = self.etags.pop();

        const ctx = try self.gpa.create(PartTaskCtx);
        errdefer self.gpa.destroy(ctx);
        ctx.* = .{
            .sink = self,
            .part_number = part_no,
            .body = owned,
            .body_len = n,
            .etag_slot = slot,
        };

        try self.group.concurrent(self.io, partWorker, .{ self.io, ctx });
        self.next_part_number += 1;
    }

    fn reserveBytes(self: *MultipartSink, n: usize) !void {
        try self.bytes_lock.lock(self.io);
        defer self.bytes_lock.unlock(self.io);
        while (self.bytes_in_flight > 0 and self.bytes_in_flight + n > self.options.max_bytes_in_flight) {
            try self.bytes_cond.wait(self.io, &self.bytes_lock);
        }
        self.bytes_in_flight += n;
    }

    fn releaseBytes(self: *MultipartSink, n: usize) void {
        self.bytes_lock.lockUncancelable(self.io);
        defer self.bytes_lock.unlock(self.io);
        self.bytes_in_flight -= n;
        self.bytes_cond.signal(self.io);
    }

    fn recordError(self: *MultipartSink, err: anyerror) void {
        self.error_lock.lockUncancelable(self.io);
        defer self.error_lock.unlock(self.io);
        if (self.first_named == null) self.first_named = err;
    }

    fn recordFailure(self: *MultipartSink, failure: S3Failure, named: anyerror) void {
        self.error_lock.lockUncancelable(self.io);
        defer self.error_lock.unlock(self.io);
        if (self.first_failure == null) self.first_failure = failure;
        if (self.first_named == null) self.first_named = named;
    }

    fn failIfWorkerError(self: *MultipartSink) !void {
        self.error_lock.lockUncancelable(self.io);
        const failure = self.first_failure;
        const named = self.first_named;
        self.error_lock.unlock(self.io);
        if (named) |err| {
            if (failure) |f| self.controlFailed(f);
            return err;
        }
    }

    fn abortOpenUpload(self: *MultipartSink) void {
        if (self.upload_id) |id| {
            // Azure garbage-collects uncommitted blocks automatically; no abort RPC exists.
            if (!self.creds.isAzure()) _ = abortLogged(self.arena, self.creds, self.url, self.options.control, id);
            self.upload_id = null;
        }
    }

    /// Flush any remainder, drain in-flight workers, then either
    /// CompleteMultipartUpload or fall back to a single PutObject if
    /// nothing was multiparted.
    pub fn close(self: *MultipartSink) !void {
        if (self.closed) return error.SinkAlreadyClosed;
        self.closed = true;

        // Flush whatever's left in the buffer as the last part. The
        // last part is exempt from the 5 MB minimum.
        if (self.buffer.items.len > 0 and self.upload_id != null) {
            self.flushBufferAsPart(self.buffer.items.len) catch |err| {
                self.group.cancel(self.io);
                self.abortOpenUpload();
                return err;
            };
        }

        // Drain. Long-lived group awaits all in-flight tasks.
        const prof = profile.threadOf(self.options.profiler, .writer);
        const t_await_start = nowMonoNs();
        self.group.await(self.io) catch |err| {
            self.abortOpenUpload();
            return err;
        };
        const t_await_end = nowMonoNs();
        self.await_ns +%= @intCast(t_await_end - t_await_start);
        profile.record(prof, .upload_wait, t_await_start, t_await_end, profile.args(.{self.next_part_number - 1}));

        if (self.first_named) |named| {
            // Best-effort abort — we don't expose the abort error
            // separately; the caller already knows there was a
            // failure.
            self.abortOpenUpload();
            if (self.first_failure) |f| self.controlFailed(f);
            std.log.warn("multipart sink: first worker error: {s}", .{@errorName(named)});
            return named;
        }

        if (self.options.pre_publish) |hook| {
            hook.check(hook.ctx) catch |err| {
                self.abortOpenUpload();
                return err;
            };
        }

        const t_complete_start = nowMonoNs();
        if (self.upload_id) |id| {
            const url = self.url;
            var failure: S3Failure = .{ .op = .CompleteMultipartUpload, .phase = .connect, .provider = self.creds.provider(), .bucket = .of(url.bucket), .key = .of(url.key) };
            const control = self.options.control;
            const etags = self.etags.items;
            completeMultipartUpload(self.arena, self.creds, url, control, self.io, id, etags, &failure) catch |err| {
                if (failure.err == null and failure.phase != .response) failure.err = err;
                if (self.creds.isAzure()) {
                    if (failure.phase == .request) failure.unconfirmed_complete = true;
                    self.controlFailed(failure);
                    self.upload_id = null;
                    return err;
                }
                if (failure.phase == .request) {
                    const first_match = completedObjectMatches(self.arena, self.creds, self.url, etags);
                    // Always abort our own upload ID (never deleting the key):
                    // - If HEAD matched, an abort (204/200 or 404 NoSuchUpload) guarantees our upload is not left open,
                    //   and a second HEAD confirms the key still carries our exact bytes.
                    // - If HEAD did not match, a 204/200 abort proves our upload was not committed; any other abort
                    //   outcome leaves completion uncertain.
                    const abort_outcome = abortOwnUpload(self.arena, self.creds, url, control, id);
                    self.upload_id = null;
                    if (first_match and abort_outcome != .failed and completedObjectMatches(self.arena, self.creds, self.url, etags)) {
                        std.log.warn("multipart sink: {f}; the object carries this upload's ETag and no open upload remains", .{failure});
                    } else {
                        if (abort_outcome != .aborted) failure.unconfirmed_complete = true;
                        self.controlFailed(failure);
                        return err;
                    }
                } else {
                    const abort_outcome = abortOwnUpload(self.arena, self.creds, url, control, id);
                    self.upload_id = null;
                    // For a 200 with an untrustworthy body (no definite Error), an abort returning 204/200
                    // proves the upload stayed open and was aborted; otherwise completion remains uncertain.
                    if (abort_outcome == .aborted) failure.unconfirmed_complete = false;
                    self.controlFailed(failure);
                    return err;
                }
            };
            self.upload_id = null;
        } else {
            // No part ever flushed → single PutObject/PutBlob for the whole buffer.
            var failure: S3Failure = .{ .op = .PutObject, .phase = .request, .provider = self.creds.provider(), .bucket = .of(self.url.bucket), .key = .of(self.url.key) };
            singlePut(self.io, self.pool, self.arena, self.creds, self.url, self.buffer.items, &failure) catch |err| {
                self.controlFailed(failure);
                return err;
            };
        }
        const t_complete_end = nowMonoNs();
        self.complete_ns +%= @intCast(t_complete_end - t_complete_start);
        const parts = self.next_part_number - 1;
        profile.record(prof, .upload_complete, t_complete_start, t_complete_end, profile.args(.{parts}));
    }

    /// Best-effort cleanup for callers that hit an error after multipart
    /// workers have been scheduled but before `close()` can commit.
    pub fn abort(self: *MultipartSink) void {
        if (self.closed) return;
        self.closed = true;
        self.group.cancel(self.io);
        self.abortOpenUpload();
    }

    pub fn isClosed(self: *const MultipartSink) bool {
        return self.closed;
    }

    pub const Stats = struct {
        complete_ns: u64 = 0,
        await_ns: u64 = 0,
    };

    pub fn snapshotStats(self: *const MultipartSink) Stats {
        return .{ .complete_ns = self.complete_ns, .await_ns = self.await_ns };
    }

    pub fn deinit(self: *MultipartSink) void {
        self.buffer.deinit(self.gpa);
        for (self.etags.items) |slot| self.gpa.destroy(slot);
        self.etags.deinit(self.gpa);
    }
};

/// Worker task. Acquires a connection from the sink's pool, sends
/// the UploadPart, parses the ETag from the response. Releases its
/// in-flight byte reservation on exit (success or failure).
const PartUploadState = struct {
    ctx: *PartTaskCtx,
    arenas: [2]std.heap.ArenaAllocator,
    active: u1 = 0,
};

fn partWorker(io: Io, ctx: *PartTaskCtx) Io.Cancelable!void {
    const sink = ctx.sink;
    const body_len = ctx.body_len;
    // LIFO defer order: free the counted part buffer and task context BEFORE signaling `releaseBytes`,
    // so a woken producer immediately sees the returned bytes in the query's memory budget.
    defer sink.releaseBytes(body_len);
    defer sink.gpa.destroy(ctx);
    defer sink.gpa.free(ctx.body);

    const scratch_gpa = sink.options.worker_gpa orelse sink.gpa;
    // Two rotating scratch arenas: emptying the inactive arena before each attempt bounds retry memory
    // while keeping `arenas[active]` alive in case `requestViaPool` falls back to the last 5xx refusal.
    var state: PartUploadState = .{
        .ctx = ctx,
        .arenas = .{
            std.heap.ArenaAllocator.init(scratch_gpa),
            std.heap.ArenaAllocator.init(scratch_gpa),
        },
    };
    defer state.arenas[0].deinit();
    defer state.arenas[1].deinit();
    // UploadPart replaces the whole part, so it is idempotent: a dead pooled connection retries at once; connect
    // failures, throttling (429/5xx) and the rest back off. Keep healthy connections pooled: testing against R2
    // showed opening a fresh connection per part paid ~30-51 ms handshake overhead and did not prevent stalls,
    // while `.check_send_rate` cuts stalled uploads below `min_rate` over the last 10 s and retries on a new
    // connection (preferring another peer address).
    const opts: s3.RequestOpts = .{
        .idempotent = true,
        .prof = profile.threadOf(ctx.sink.options.profiler, .upload),
        .kind = .http_put,
        .tag = .{ ctx.part_number, 0 },
        .bytes = ctx.body_len,
    };
    const resp = s3.requestViaPool(io, ctx.sink.pool, state.arenas[0].allocator(), ctx.sink.criteria, opts, &state, doUploadPart) catch |err| {
        if (err == error.Canceled) return error.Canceled;
        ctx.sink.recordError(err);
        return;
    };
    if (ctx.sink.creds.isAzure()) {
        if (resp.status != 201 and resp.status != 200) {
            const r = s3.refusal(.UploadPart, ctx.sink.url.bucket, ctx.sink.url.key, resp, ctx.sink.creds);
            ctx.sink.recordFailure(r.failure, r.err);
        }
        return;
    }
    if (resp.status != 200) {
        const r = s3.refusal(.UploadPart, ctx.sink.url.bucket, ctx.sink.url.key, resp, ctx.sink.creds);
        ctx.sink.recordFailure(r.failure, r.err);
        return;
    }
    if (!storePartEtag(ctx, resp)) ctx.sink.recordError(error.PartUploadFailed);
}

/// Record the part's ETag from a successful UploadPart response; false for any other answer.
fn storePartEtag(ctx: *PartTaskCtx, resp: http.Response) bool {
    if (resp.status != 200) return false;
    var etag = resp.header("ETag") orelse return false;
    if (etag.len >= 2 and etag[0] == '"' and etag[etag.len - 1] == '"') {
        etag = etag[1 .. etag.len - 1];
    }
    if (etag.len > ctx.etag_slot.buf.len) return false;
    @memcpy(ctx.etag_slot.buf[0..etag.len], etag);
    ctx.etag_slot.len = etag.len;
    return true;
}

fn doUploadPart(state: *PartUploadState, _: std.mem.Allocator, conn: *tls.Connection) !http.Response {
    const ctx = state.ctx;
    const next_slot = state.active ^ 1;
    _ = state.arenas[next_slot].reset(.{ .retain_with_limit = 16 * 1024 });
    const arena = state.arenas[next_slot].allocator();
    const url = ctx.sink.url;
    const creds = try s3.sessionCredentialsWithIo(ctx.sink.io, arena, ctx.sink.creds, url.bucket, .read_write);
    const host = try s3.hostFor(arena, creds, url.bucket);
    const path = try s3.pathForUrl(arena, creds, url);

    if (creds.azure) |az| {
        // Fixed 15-byte raw ID: 10 random per-sink bytes + 5-digit part number (up to 50,000 blocks).
        // Multiple of 3 -> 20-byte unpadded Base64 of uniform length; concurrent writers never overwrite each other's blocks.
        var raw_id: [15]u8 = undefined;
        @memcpy(raw_id[0..10], &ctx.sink.azure_block_prefix);
        _ = std.fmt.bufPrint(raw_id[10..15], "{d:0>5}", .{ctx.part_number}) catch unreachable;
        const b64 = std.base64.standard.Encoder.encode(ctx.etag_slot.buf[0..20], &raw_id);
        ctx.etag_slot.len = b64.len;
        const query = try std.fmt.allocPrint(arena, "blockid={s}&comp=block", .{try uriEncodeQueryValue(arena, b64)});
        const auth = azure_auth.authorizeRequest(arena, ctx.sink.io, az, "PUT", path, query, &.{}, ctx.body.len, .{}) catch |err|
            return s3.mapAzureAuthError(err);
        const resp = s3.withAzureSecret(try http.sendRequest(arena, conn, .{
            .method = .PUT,
            .host = host,
            .path = auth.target,
            .headers = auth.headers,
            .body = ctx.body,
            .check_send_rate = true,
        }), auth.secret);
        state.active = next_slot;
        return resp;
    }

    const upload_id = ctx.sink.upload_id.?;
    const query = try std.fmt.allocPrint(arena, "partNumber={d}&uploadId={s}", .{ ctx.part_number, try uriEncodeQueryValue(arena, upload_id) });
    const path_with_query = try std.fmt.allocPrint(arena, "{s}?{s}", .{ path, query });

    var checksum: [4]u8 = undefined;
    var extra_buf: [1]sigv4.SigV4.Header = undefined;
    const extra: []const sigv4.SigV4.Header = if (s3.directoryBucketZone(url.bucket) != null) blk: {
        std.mem.writeInt(u32, &checksum, std.hash.Crc32.hash(ctx.body), .big);
        const checksum64 = std.base64.standard.Encoder.encode(&ctx.etag_slot.crc32, &checksum);
        extra_buf[0] = .{ .name = "x-amz-checksum-crc32", .value = checksum64 };
        break :blk &extra_buf;
    } else &.{};
    const signed = try creds.signer().sign(arena, "PUT", host, path, query, extra, ctx.body, .{ .use_unsigned_payload = true });

    var headers: std.ArrayList(http.Header) = .empty;
    for (signed) |h| try headers.append(arena, .{ .name = h.name, .value = h.value });

    const resp = s3.withRequestSecrets(try http.sendRequest(arena, conn, .{
        .method = .PUT,
        .host = host,
        .path = path_with_query,
        .headers = headers.items,
        .body = ctx.body,
        .check_send_rate = true,
    }), creds);
    state.active = next_slot;
    return resp;
}

// ============================================================
// Control-plane operations (one-off connections, not pool-backed)
// ============================================================

/// S3's refusal for a control request, keeping the attempts its connection already took.
fn refused(op: S3Failure.Op, url: s3.Url, resp: http.Response, previous: S3Failure, creds: s3.Credentials) S3Failure {
    var failure = s3.refusal(op, url.bucket, url.key, resp, creds).failure;
    failure.attempts = previous.attempts;
    return failure;
}

/// Start a multipart upload. A failure to connect is tried again (`controlConnect`); once the request is being sent
/// it is never repeated, since the server may have applied it. A failure is described in `failure`.
fn createMultipartUpload(
    arena: std.mem.Allocator,
    base: s3.Credentials,
    url: s3.Url,
    control: Control,
    io: Io,
    failure: *S3Failure,
) ![]const u8 {
    const creds = try s3.sessionCredentialsWithIo(io, arena, base, url.bucket, .read_write);
    const host = try s3.hostFor(arena, creds, url.bucket);
    const path = try s3.pathForUrl(arena, creds, url);
    const query = "uploads=";
    const path_with_query = try std.fmt.allocPrint(arena, "{s}?{s}", .{ path, query });

    var conn = try controlConnect(arena, creds, url, control, io, failure);
    defer conn.deinit();

    const extra: []const sigv4.SigV4.Header = if (s3.directoryBucketZone(url.bucket) != null)
        &.{.{ .name = "x-amz-checksum-algorithm", .value = "CRC32" }}
    else
        &.{};
    const signed = try creds.signer().sign(arena, "POST", host, path, query, extra, "", .{});

    var headers: std.ArrayList(http.Header) = .empty;
    for (signed) |h| try headers.append(arena, .{ .name = h.name, .value = h.value });

    const resp = try controlSend(arena, &conn, .{
        .method = .POST,
        .host = host,
        .path = path_with_query,
        .headers = headers.items,
        .body = "",
    }, failure);
    if (resp.status != 200) {
        failure.* = refused(.CreateMultipartUpload, url, resp, failure.*, creds);
        return error.CreateMultipartFailed;
    }
    return s3.extractXml(arena, resp.body, "UploadId") catch |err| {
        failure.* = refused(.CreateMultipartUpload, url, resp, failure.*, creds);
        failure.err = err;
        return err;
    };
}

/// A connection for one control-plane request, recording a failure in `failure` (phase `connect`). Nothing has been
/// sent then, so with `io` a failure `retry.classifyConnect` calls transient (resolving, connecting, the TLS
/// handshake) is tried again on a new connection, charged and backed off, until the budget runs out; a rejected
/// certificate and local errors are not.
fn controlConnect(
    arena: std.mem.Allocator,
    creds: s3.Credentials,
    url: s3.Url,
    control: Control,
    io: ?Io,
    failure: *S3Failure,
) !tls.Connection {
    const host = try s3.hostFor(arena, creds, url.bucket);
    const connect_host = try s3.connectHostFor(arena, creds, url.bucket);
    var attempts: retry.Attempts = .{ .policy = control.policy };
    var tried: u8 = 0;
    while (true) {
        tried += 1;
        const err = connected: {
            const addrs = s3.resolveIpv4(arena, connect_host) catch |err| break :connected err;
            const conn = control.connect(arena, creds, addrs, host) catch |err| break :connected err;
            // Connected: what fails from here is this attempt's, not the earlier connect error.
            failure.phase = .connect;
            failure.err = null;
            failure.attempts = tried;
            return conn;
        };
        failure.phase = .connect;
        failure.err = err;
        failure.attempts = tried;
        const again = if (io) |i| try attempts.retryAfter(i, retry.classifyConnect(err)) else false;
        if (!again) return err;
    }
}

/// Send a control-plane request and read its answer, recording a failure in `failure` (phase `request`).
fn controlSend(arena: std.mem.Allocator, conn: *tls.Connection, req: http.Request, failure: *S3Failure) !http.Response {
    return http.sendRequest(arena, conn, req) catch |err| {
        failure.phase = .request;
        failure.err = err;
        return err;
    };
}

fn completeMultipartUpload(
    arena: std.mem.Allocator,
    base: s3.Credentials,
    url: s3.Url,
    control: Control,
    io: Io,
    upload_id: []const u8,
    etag_slots: []const *EtagSlot,
    failure: *S3Failure,
) !void {
    const creds = try s3.sessionCredentialsWithIo(io, arena, base, url.bucket, .read_write);
    const host = try s3.hostFor(arena, creds, url.bucket);
    const path = try s3.pathForUrl(arena, creds, url);

    if (creds.azure) |az| {
        const query = "comp=blocklist";
        var body: std.ArrayList(u8) = .empty;
        try body.appendSlice(arena, "<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>");
        for (etag_slots) |slot| {
            try body.appendSlice(arena, "<Latest>");
            try body.appendSlice(arena, slot.slice());
            try body.appendSlice(arena, "</Latest>");
        }
        try body.appendSlice(arena, "</BlockList>");

        var conn = try controlConnect(arena, creds, url, control, io, failure);
        defer conn.deinit();

        const extra = [_]http.Header{.{ .name = "Content-Type", .value = "application/xml; charset=utf-8" }};
        const auth = azure_auth.authorizeRequest(arena, io, az, "PUT", path, query, &extra, body.items.len, .{}) catch |err|
            return s3.mapAzureAuthError(err);
        const resp = s3.withAzureSecret(try controlSend(arena, &conn, .{
            .method = .PUT,
            .host = host,
            .path = auth.target,
            .headers = auth.headers,
            .body = body.items,
            .total_ms = conn.timeouts.complete_ms,
        }, failure), auth.secret);
        if (resp.status != 201 and resp.status != 200) {
            failure.* = refused(.CompleteMultipartUpload, url, resp, failure.*, creds);
            return error.CompleteMultipartFailed;
        }
        return;
    }

    const query = try std.fmt.allocPrint(arena, "uploadId={s}", .{try uriEncodeQueryValue(arena, upload_id)});
    const path_with_query = try std.fmt.allocPrint(arena, "{s}?{s}", .{ path, query });

    var body: std.ArrayList(u8) = .empty;
    try body.appendSlice(arena, "<CompleteMultipartUpload>");
    for (etag_slots, 1..) |slot, part_no| {
        const piece = if (s3.directoryBucketZone(url.bucket) != null)
            try std.fmt.allocPrint(arena, "<Part><PartNumber>{d}</PartNumber><ETag>{s}</ETag><ChecksumCRC32>{s}</ChecksumCRC32></Part>", .{ part_no, slot.slice(), &slot.crc32 })
        else
            try std.fmt.allocPrint(arena, "<Part><PartNumber>{d}</PartNumber><ETag>{s}</ETag></Part>", .{ part_no, slot.slice() });
        try body.appendSlice(arena, piece);
    }
    try body.appendSlice(arena, "</CompleteMultipartUpload>");

    // Every part is uploaded by now: a connect that fails before anything is sent is tried again, as Create's is.
    var conn = try controlConnect(arena, creds, url, control, io, failure);
    defer conn.deinit();

    const signed = try creds.signer().sign(arena, "POST", host, path, query, &.{}, body.items, .{});

    var headers: std.ArrayList(http.Header) = .empty;
    for (signed) |h| try headers.append(arena, .{ .name = h.name, .value = h.value });

    // S3 may take minutes to assemble a large object, answering 200 at once and whitespace until its result: the
    // idle timeout bounds that, and only a long whole deadline the rest.
    const resp = try controlSend(arena, &conn, .{
        .method = .POST,
        .host = host,
        .path = path_with_query,
        .headers = headers.items,
        .body = body.items,
        .total_ms = conn.timeouts.complete_ms,
    }, failure);
    // S3 can answer 200 and then stream an <Error ...> XML body or a truncated/damaged body.
    // Accept only a root `<CompleteMultipartUploadResult>` (after optional BOM, whitespace, and XML declaration)
    // with direct `Key` and `ETag` children. Any other 200 without a definite `<Error>` root marks completion
    // uncertain unless a subsequent abort proves the upload stayed open.
    if (resp.status != 200) {
        failure.* = refused(.CompleteMultipartUpload, url, resp, failure.*, creds);
        return error.CompleteMultipartFailed;
    }
    switch (classifyCompleteBody(arena, resp.body, url.key)) {
        .valid_result => return,
        .definite_error => {
            failure.* = refused(.CompleteMultipartUpload, url, resp, failure.*, creds);
            return error.CompleteMultipartFailed;
        },
        .untrustworthy => {
            failure.* = refused(.CompleteMultipartUpload, url, resp, failure.*, creds);
            failure.unconfirmed_complete = true;
            return error.CompleteMultipartFailed;
        },
    }
}

const CompleteBodyKind = enum { valid_result, definite_error, untrustworthy };

fn xmlLocalName(tag: []const u8) []const u8 {
    return if (std.mem.lastIndexOfScalar(u8, tag, ':')) |i| tag[i + 1 ..] else tag;
}

fn xmlSkipWs(s: []const u8, pos: *usize) void {
    while (pos.* < s.len and std.ascii.isWhitespace(s[pos.*])) pos.* += 1;
}

const StartTag = struct { name: []const u8, self_closing: bool };

/// Parse `<name ...>` or `<name .../>` at `s[pos.*]`, advancing `pos.*` past `>`.
fn xmlReadStartTag(s: []const u8, pos: *usize) ?StartTag {
    if (pos.* >= s.len or s[pos.*] != '<') return null;
    var i = pos.* + 1;
    if (i >= s.len or s[i] == '/' or s[i] == '!' or s[i] == '?' or std.ascii.isWhitespace(s[i])) return null;
    const name_start = i;
    while (i < s.len and !std.ascii.isWhitespace(s[i]) and s[i] != '>' and s[i] != '/') : (i += 1) {
        if (s[i] == '<') return null;
    }
    const name = s[name_start..i];
    if (name.len == 0) return null;
    var quote: u8 = 0;
    while (i < s.len) : (i += 1) {
        const c = s[i];
        if (quote != 0) {
            if (c == quote) quote = 0;
        } else if (c == '"' or c == '\'') {
            quote = c;
        } else if (c == '<') {
            return null;
        } else if (c == '>') {
            const self_closing = i > name_start and s[i - 1] == '/';
            pos.* = i + 1;
            return .{ .name = name, .self_closing = self_closing };
        }
    }
    return null;
}

/// Match `</expected>` (with optional whitespace before `>`) at `s[pos.*]`, advancing past `>`.
fn xmlConsumeEndTag(s: []const u8, pos: *usize, expected: []const u8) bool {
    if (pos.* + 2 + expected.len >= s.len) return false;
    if (s[pos.*] != '<' or s[pos.* + 1] != '/') return false;
    const name_start = pos.* + 2;
    if (!std.mem.eql(u8, s[name_start..][0..expected.len], expected)) return false;
    var i = name_start + expected.len;
    while (i < s.len and std.ascii.isWhitespace(s[i])) : (i += 1) {}
    if (i >= s.len or s[i] != '>') return false;
    pos.* = i + 1;
    return true;
}

/// Skip the content and matching end tag of an already-opened element (ignoring comments, CDATA, and sub-elements).
/// When `reject_error` is true, any nested element with local name `Error` (including self-closing or namespaced) fails.
fn xmlSkipElementBody(s: []const u8, pos: *usize, root_name: []const u8, reject_error: bool) bool {
    var depth: usize = 1;
    while (pos.* < s.len) {
        const lt = std.mem.indexOfScalarPos(u8, s, pos.*, '<') orelse return false;
        pos.* = lt;
        if (std.mem.startsWith(u8, s[pos.*..], "<!--")) {
            const end = std.mem.indexOfPos(u8, s, pos.* + 4, "-->") orelse return false;
            pos.* = end + 3;
        } else if (std.mem.startsWith(u8, s[pos.*..], "<![CDATA[")) {
            const end = std.mem.indexOfPos(u8, s, pos.* + 9, "]]>") orelse return false;
            pos.* = end + 3;
        } else if (std.mem.startsWith(u8, s[pos.*..], "<?")) {
            const end = std.mem.indexOfPos(u8, s, pos.* + 2, "?>") orelse return false;
            pos.* = end + 2;
        } else if (std.mem.startsWith(u8, s[pos.*..], "</")) {
            if (depth == 1) return xmlConsumeEndTag(s, pos, root_name);
            const gt = std.mem.indexOfScalarPos(u8, s, pos.* + 2, '>') orelse return false;
            pos.* = gt + 1;
            depth -= 1;
        } else {
            const st = xmlReadStartTag(s, pos) orelse return false;
            if (reject_error and std.mem.eql(u8, xmlLocalName(st.name), "Error")) return false;
            if (!st.self_closing) depth += 1;
        }
    }
    return false;
}

/// Strictly classify an HTTP 200 `CompleteMultipartUpload` XML body:
/// - `.valid_result`: document root (after optional UTF-8 BOM, whitespace, and `<?xml ...?>`) is
///   `CompleteMultipartUploadResult` (any namespace prefix), with direct character-data `Key` and `ETag`
///   children matching `expected_key` and non-empty ETag, and nothing but whitespace after the root closes.
/// - `.definite_error`: document root is a well-formed `Error` element with nothing but whitespace after it.
/// - `.untrustworthy`: anything else (wrong root, commented/CDATA/nested fake fields, trailing root, truncated).
fn classifyCompleteBody(arena: std.mem.Allocator, body: []const u8, expected_key: []const u8) CompleteBodyKind {
    var pos: usize = 0;
    if (std.mem.startsWith(u8, body, "\xEF\xBB\xBF")) pos = 3;
    xmlSkipWs(body, &pos);
    if (std.mem.startsWith(u8, body[pos..], "<?xml")) {
        const after = pos + 5;
        if (after >= body.len or !(std.ascii.isWhitespace(body[after]) or body[after] == '?')) return .untrustworthy;
        const end = std.mem.indexOfPos(u8, body, after, "?>") orelse return .untrustworthy;
        pos = end + 2;
        xmlSkipWs(body, &pos);
    }
    const root = xmlReadStartTag(body, &pos) orelse return .untrustworthy;
    if (root.self_closing) return .untrustworthy;
    const local_root = xmlLocalName(root.name);
    if (std.mem.eql(u8, local_root, "Error")) {
        if (!xmlSkipElementBody(body, &pos, root.name, false)) return .untrustworthy;
        xmlSkipWs(body, &pos);
        return if (pos == body.len) .definite_error else .untrustworthy;
    }
    if (!std.mem.eql(u8, local_root, "CompleteMultipartUploadResult")) return .untrustworthy;

    var found_key: ?[]const u8 = null;
    var found_etag: ?[]const u8 = null;
    while (true) {
        xmlSkipWs(body, &pos);
        if (pos >= body.len or body[pos] != '<') return .untrustworthy;
        if (std.mem.startsWith(u8, body[pos..], "<!--")) {
            const end = std.mem.indexOfPos(u8, body, pos + 4, "-->") orelse return .untrustworthy;
            pos = end + 3;
            continue;
        }
        if (std.mem.startsWith(u8, body[pos..], "</")) {
            if (!xmlConsumeEndTag(body, &pos, root.name)) return .untrustworthy;
            break;
        }
        const child = xmlReadStartTag(body, &pos) orelse return .untrustworthy;
        const local_child = xmlLocalName(child.name);
        if (std.mem.eql(u8, local_child, "Error")) return .untrustworthy;
        const is_key = std.mem.eql(u8, local_child, "Key");
        const is_etag = std.mem.eql(u8, local_child, "ETag");
        if (is_key or is_etag) {
            if (child.self_closing) return .untrustworthy;
            if ((is_key and found_key != null) or (is_etag and found_etag != null)) return .untrustworthy;
            // Require plain character data directly inside <Key> / <ETag>: reject comments, CDATA, or nested tags.
            const text_start = pos;
            const text_end = std.mem.indexOfScalarPos(u8, body, pos, '<') orelse return .untrustworthy;
            pos = text_end;
            if (!xmlConsumeEndTag(body, &pos, child.name)) return .untrustworthy;
            if (is_key) found_key = body[text_start..text_end] else found_etag = body[text_start..text_end];
        } else if (!child.self_closing) {
            if (!xmlSkipElementBody(body, &pos, child.name, true)) return .untrustworthy;
        }
    }
    xmlSkipWs(body, &pos);
    if (pos != body.len) return .untrustworthy;

    const raw_key = found_key orelse return .untrustworthy;
    const raw_etag = found_etag orelse return .untrustworthy;
    const key = s3.xmlUnescape(arena, raw_key) catch return .untrustworthy;
    if (!std.mem.eql(u8, key, expected_key)) return .untrustworthy;
    const etag = s3.xmlUnescape(arena, raw_etag) catch return .untrustworthy;
    const trimmed = std.mem.trim(u8, etag, " \t\r\n\"");
    return if (trimmed.len > 0) .valid_result else .untrustworthy;
}

const AbortOutcome = enum { aborted, gone, failed };

/// Abort our own `upload_id`: `.aborted` when S3 returned 204/200 (proving it was open and is now closed),
/// `.gone` on 404 NoSuchUpload (already closed/completed/expired), or `.failed` on any other error (logged with ID).
fn abortOwnUpload(
    arena: std.mem.Allocator,
    creds: s3.Credentials,
    url: s3.Url,
    control: Control,
    upload_id: []const u8,
) AbortOutcome {
    var failure: S3Failure = .{ .op = .AbortMultipartUpload, .phase = .connect, .bucket = .of(url.bucket), .key = .of(url.key) };
    abortMultipartUpload(arena, creds, url, control, upload_id, &failure) catch |err| {
        if (err == error.NoSuchUpload or failure.status == 404) return .gone;
        if (failure.err == null and failure.phase != .response) failure.err = err;
        std.log.warn("multipart sink: {f} (upload_id={s}); the upload stays open until a lifecycle rule aborts it", .{ failure, upload_id });
        return .failed;
    };
    return .aborted;
}

/// The ETag S3 gives an object completed from `parts`: the MD5 of the parts' binary MD5s, then `-` and the part count.
/// Null when a part ETag is not a plain MD5 (SSE-KMS, for one), since then the object's ETag cannot be predicted.
fn multipartEtag(arena: std.mem.Allocator, parts: []const *EtagSlot) !?[]const u8 {
    const Md5 = std.crypto.hash.Md5;
    var h = Md5.init(.{});
    for (parts) |slot| {
        const hex = slot.slice();
        if (hex.len != 2 * Md5.digest_length) return null;
        var md5: [Md5.digest_length]u8 = undefined;
        _ = std.fmt.hexToBytes(&md5, hex) catch return null;
        h.update(&md5);
    }
    var digest: [Md5.digest_length]u8 = undefined;
    h.final(&digest);
    return try std.fmt.allocPrint(arena, "{x}-{d}", .{ &digest, parts.len });
}

/// After a CompleteMultipartUpload whose answer was lost: whether `url` now holds the object those parts complete to,
/// by HEAD and ETag. Any doubt (a request failing, an unpredictable ETag) answers no.
fn completedObjectMatches(arena: std.mem.Allocator, creds: s3.Credentials, url: s3.Url, parts: []const *EtagSlot) bool {
    if (s3.directoryBucketZone(url.bucket) != null) return false;
    const want = (multipartEtag(arena, parts) catch return false) orelse return false;
    const resp = headObject(arena, creds, url) catch return false;
    if (resp.status != 200) return false;
    var got = resp.header("ETag") orelse return false;
    if (got.len >= 2 and got[0] == '"' and got[got.len - 1] == '"') got = got[1 .. got.len - 1];
    return std.ascii.eqlIgnoreCase(got, want);
}

fn headObject(arena: std.mem.Allocator, creds: s3.Credentials, url: s3.Url) !http.Response {
    const host = try s3.hostFor(arena, creds, url.bucket);
    const path = try s3.pathForUrl(arena, creds, url);
    const connect_host = try s3.connectHostFor(arena, creds, url.bucket);
    const addrs = try s3.resolveIpv4(arena, connect_host);
    var conn = try s3.connect(arena, creds, addrs, host);
    defer conn.deinit();

    const signed = try creds.signer().sign(arena, "HEAD", host, path, null, &.{}, "", .{ .use_unsigned_payload = true });
    var headers: std.ArrayList(http.Header) = .empty;
    for (signed) |h| try headers.append(arena, .{ .name = h.name, .value = h.value });
    return http.sendRequest(arena, &conn, .{ .method = .HEAD, .host = host, .path = path, .headers = headers.items });
}

/// Abort upload `upload_id`, best effort: a failure is logged with its cause and upload ID. True when S3 confirmed it.
fn abortLogged(
    arena: std.mem.Allocator,
    creds: s3.Credentials,
    url: s3.Url,
    control: Control,
    upload_id: []const u8,
) bool {
    var failure: S3Failure = .{ .op = .AbortMultipartUpload, .phase = .connect, .bucket = .of(url.bucket), .key = .of(url.key) };
    abortMultipartUpload(arena, creds, url, control, upload_id, &failure) catch |err| {
        if (err == error.NoSuchUpload or failure.status == 404) return true;
        if (failure.err == null and failure.phase != .response) failure.err = err;
        std.log.warn("multipart sink: {f} (upload_id={s}); the upload stays open until a lifecycle rule aborts it", .{ failure, upload_id });
        return false;
    };
    return true;
}

fn abortMultipartUpload(
    arena: std.mem.Allocator,
    base: s3.Credentials,
    url: s3.Url,
    control: Control,
    upload_id: []const u8,
    failure: *S3Failure,
) !void {
    const creds = try s3.sessionCredentials(arena, base, url.bucket, .read_write);
    const host = try s3.hostFor(arena, creds, url.bucket);
    const path = try s3.pathForUrl(arena, creds, url);
    const query = try std.fmt.allocPrint(arena, "uploadId={s}", .{try uriEncodeQueryValue(arena, upload_id)});
    const path_with_query = try std.fmt.allocPrint(arena, "{s}?{s}", .{ path, query });

    var conn = try controlConnect(arena, creds, url, control, null, failure);
    defer conn.deinit();

    const signed = try creds.signer().sign(arena, "DELETE", host, path, query, &.{}, "", .{});

    var headers: std.ArrayList(http.Header) = .empty;
    for (signed) |h| try headers.append(arena, .{ .name = h.name, .value = h.value });

    const resp = try controlSend(arena, &conn, .{
        .method = .DELETE,
        .host = host,
        .path = path_with_query,
        .headers = headers.items,
        .body = "",
    }, failure);
    if (resp.status != 204 and resp.status != 200) {
        failure.* = refused(.AbortMultipartUpload, url, resp, failure.*, creds);
        if (resp.status == 404 or std.mem.eql(u8, failure.code.get(), "NoSuchUpload")) return error.NoSuchUpload;
        return error.AbortMultipartFailed;
    }
}

/// The whole output as one PutObject, when it is smaller than a part. A PUT of a whole object is idempotent, so it is
/// retried as a part is (`s3.requestViaPool`): a 503 SlowDown failed the write. A failure is described in `failure`.
fn singlePut(
    io: Io,
    pool: s3.AnyPool,
    arena: std.mem.Allocator,
    creds: s3.Credentials,
    url: s3.Url,
    body: []const u8,
    failure: *S3Failure,
) !void {
    const resp = s3.putViaPool(io, pool, arena, creds, url, body) catch |err| {
        failure.err = err;
        if (retry.classifyConnect(err) == .transient and err != error.SendFailed and err != error.RecvFailed) {
            failure.phase = .connect;
        }
        return err;
    };
    if (resp.status != 200 and !(creds.isAzure() and resp.status == 201)) {
        const r = s3.refusal(.PutObject, url.bucket, url.key, resp, creds);
        failure.* = r.failure;
        return r.err;
    }
}

// Compile-time reference check: forces type-checking of the public API
// and the worker. Without this, Zig's lazy body-compilation would not
// surface errors in functions that no caller in the tree references yet.
const testing = std.testing;
const fake_s3 = @import("fake_s3.zig");

/// Push `payload` through a sink with 1 KiB parts to `fake`'s bucket `bkt`, then close it.
fn writeThroughSink(fake: *fake_s3.FakeS3, key: []const u8, payload: []const u8) !void {
    return writeThroughSinkWith(fake, key, payload, .{}, 1024);
}

/// `writeThroughSink` with the connections' deadlines and the part size given.
fn writeThroughSinkWith(
    fake: *fake_s3.FakeS3,
    key: []const u8,
    payload: []const u8,
    timeouts: tls.Timeouts,
    part_size: usize,
) !void {
    return writeToPort(fake.port, key, payload, timeouts, .{ .target_part_size = part_size });
}

/// Push `payload` through a sink with `options` to bucket `bkt` of the S3 endpoint on local `port`, then close it.
fn writeToPort(port: u16, key: []const u8, payload: []const u8, timeouts: tls.Timeouts, options: Options) !void {
    return writeToBucket(port, "bkt", key, payload, timeouts, options);
}

fn writeToBucket(port: u16, bucket: []const u8, key: []const u8, payload: []const u8, timeouts: tls.Timeouts, options: Options) !void {
    var threaded = std.Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var endpoint_buf: [64]u8 = undefined;
    const creds: s3.Credentials = .{
        .access_key = "ak",
        .secret_key = "sk",
        .region = "us-east-1",
        .endpoint = try std.fmt.bufPrint(&endpoint_buf, "http://127.0.0.1:{d}", .{port}),
        .timeouts = timeouts,
    };
    const url: s3.Url = .{ .bucket = bucket, .key = key };
    var pool: s3.Pool(4) = undefined;
    try pool.init(testing.allocator);
    defer pool.deinit();
    const criteria = try s3.poolCriteria(arena, creds, url.bucket);

    var sink = MultipartSink.init(io, testing.allocator, arena, creds, url, &pool, criteria, options);
    defer {
        if (!sink.isClosed()) sink.abort();
        sink.deinit();
    }
    try sink.push(payload);
    try sink.close();
}

const test_payload: [2500]u8 = blk: {
    @setEvalBranchQuota(10_000);
    var b: [2500]u8 = undefined;
    for (&b, 0..) |*c, i| c.* = @truncate(i *% 31 +% 7);
    break :blk b;
};

test "S3 Express multipart sends CRC32 for every part" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    fake.require_session = true;
    const bucket = "test--usw2-az1--x-s3";
    try writeToBucket(fake.port, bucket, "dir/out.parquet", &test_payload, .{}, .{ .target_part_size = 1024 });
    try testing.expect(fake.object("dir/out.parquet") != null);
    try testing.expectEqual(@as(usize, 0), fake.openUploadsFor("dir/out.parquet"));
    try writeToBucket(fake.port, bucket, "dir/small.parquet", "small", .{}, .{});
    try testing.expect(fake.object("dir/small.parquet") != null);
}

test "a CreateMultipartUpload whose response is lost never aborts another writer's upload" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    // Another writer's upload for the same key started in the same second, plus a prefix key.
    try fake.addUpload("out.parquet", 0);
    try fake.addUpload("out.parquet.bak", 0);
    fake.drop = "POST /bkt/out.parquet?uploads";

    try testing.expectError(error.CreateMultipartFailed, writeThroughSink(&fake, "out.parquet", &test_payload));
    try testing.expectEqual(@as(u32, 1), fake.dropped);
    // Neither the other writer's same-second upload nor our unknown-ID upload was blindly aborted.
    try testing.expectEqual(@as(usize, 2), fake.openUploadsFor("out.parquet"));
    try testing.expectEqual(@as(usize, 1), fake.openUploadsFor("out.parquet.bak"));
}

test "a CompleteMultipartUpload whose response is lost succeeds after aborting own ID and rechecking ETag" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    fake.drop = "POST /bkt/out.parquet?uploadId";

    try writeThroughSink(&fake, "out.parquet", &test_payload);
    try testing.expectEqual(@as(u32, 1), fake.dropped);
    try testing.expect(fake.object("out.parquet") != null);
    try testing.expectEqual(@as(usize, 0), fake.openUploadsFor("out.parquet"));
}

test "a lost CompleteMultipartUpload beside an identical older object aborts our upload, rechecks ETag, and leaves no open upload" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    // Pre-populate an identical older object with the exact same multipart ETag.
    try writeThroughSink(&fake, "out.parquet", &test_payload);
    try testing.expect(fake.object("out.parquet") != null);

    // Drop our second Complete without applying it: first HEAD matches the older object,
    // our own upload ID is aborted (leaving 0 open uploads), and second HEAD confirms the object still matches.
    fake.drop = "POST /bkt/out.parquet?uploadId";
    fake.apply_dropped = false;
    try writeThroughSink(&fake, "out.parquet", &test_payload);
    try testing.expectEqual(@as(usize, 0), fake.openUploadsFor("out.parquet"));
    try testing.expect(fake.object("out.parquet") != null);

    // If aborting our own upload ID fails (500), we cannot guarantee no open upload remains -> fail with uncertain notice.
    fake.drop = "POST /bkt/out.parquet?uploadId";
    fake.apply_dropped = false;
    fake.fail = "DELETE /bkt/out.parquet?uploadId";
    fake.fail_status = 500;
    fake.fail_code = "InternalError";
    fake.fails_left = 10;
    var diag: Diag = .{};
    try testing.expectError(
        error.ClosedBeforeResponse,
        writeToPort(fake.port, "out.parquet", &test_payload, .{}, .{ .target_part_size = 1024, .diag = &diag }),
    );
    var msg_buf: [512]u8 = undefined;
    const msg = try std.fmt.bufPrint(&msg_buf, "{f}", .{diag.detail.s3_request});
    try testing.expect(std.mem.indexOf(u8, msg, "the service did not confirm the write; the object may already be complete") != null);

    // Azure unconfirmed Put Block List names "blob" and warns before re-running.
    const az_fail: S3Failure = .{
        .op = .CompleteMultipartUpload,
        .phase = .request,
        .provider = .azure,
        .bucket = .of("ctr"),
        .key = .of("out.parquet"),
        .err = error.ClosedBeforeResponse,
        .unconfirmed_complete = true,
    };
    const az_msg = try std.fmt.bufPrint(&msg_buf, "{f}", .{az_fail});
    try testing.expect(std.mem.indexOf(u8, az_msg, "the service did not confirm the write; the blob may already be complete") != null);
}

test "a CompleteMultipartUpload answered 200 with Error xmlns, comment/CDATA spoof, or wrong root fails and aborts" {
    const bad_bodies = [_][]const u8{
        "<Error xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Code>InternalError</Code><Message>try again</Message></Error>",
        "",
        "<Response><!-- <CompleteMultipartUploadResult><Key>out.parquet</Key><ETag>abc</ETag></CompleteMultipartUploadResult> --></Response>",
        "<CompleteMultipartUploadResult><!-- <Key>out.parquet</Key><ETag>abc</ETag> --></CompleteMultipartUploadResult>",
        "<CompleteMultipartUploadResult><![CDATA[<Key>out.parquet</Key><ETag>abc</ETag>]]></CompleteMultipartUploadResult>",
        "<CompleteMultipartUploadResult><Key><![CDATA[out.parquet]]></Key><ETag>abc</ETag></CompleteMultipartUploadResult>",
        "<CompleteMultipartUploadResult><Other><Key>out.parquet</Key><ETag>abc</ETag></Other></CompleteMultipartUploadResult>",
        "<CompleteMultipartUploadResult><Key>out.parquet</Key><ETag>\"abc-2\"</ETag></CompleteMultipartUploadResult><Extra/>",
        "<CompleteMultipartUploadResult><Key>other.parquet</Key><ETag>\"abc-2\"</ETag></CompleteMultipartUploadResult>",
        "<CompleteMultipartUploadResult><Key>out.parquet</Key></CompleteMultipartUploadResult>",
        "<CompleteMultipartUploadResult><Key>out.parquet</Key><ETag>abc</ETag><Errors><Error><Code>InternalError</Code></Error></Errors></CompleteMultipartUploadResult>",
        "<CompleteMultipartUploadResult><Key>out.parquet</Key><ETag>abc</ETag><Errors><ns:Error/></Errors></CompleteMultipartUploadResult>",
    };
    for (bad_bodies) |bad_body| {
        var fake: fake_s3.FakeS3 = undefined;
        try fake.start(testing.allocator);
        defer fake.deinit();
        fake.fail = "POST /bkt/out.parquet?uploadId";
        fake.fail_status = 200;
        fake.fail_body = bad_body;
        fake.fails_left = 1;
        var diag: Diag = .{};
        try testing.expectError(
            error.CompleteMultipartFailed,
            writeToPort(fake.port, "out.parquet", &test_payload, .{}, .{ .target_part_size = 1024, .diag = &diag }),
        );
        // Because FakeS3 never committed and AbortMultipartUpload returned 204, the upload stayed open and was aborted.
        try testing.expect(!diag.detail.s3_request.unconfirmed_complete);
        try testing.expect(fake.object("out.parquet") == null);
        try testing.expectEqual(@as(usize, 0), fake.openUploadsFor("out.parquet"));
    }

    // Valid keepalive whitespace + BOM + XML declaration + xmlns + entity-escaped Key/ETag + prefixed namespace.
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    try testing.expectEqual(
        CompleteBodyKind.valid_result,
        classifyCompleteBody(
            arena.allocator(),
            "\xEF\xBB\xBF   \n<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n" ++
                "<CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" ++
                "<Location>https://example/bkt/a&amp;b.parquet</Location><Key>a&amp;b.parquet</Key>" ++
                "<ETag>&quot;abc-2&quot;</ETag></CompleteMultipartUploadResult> \n",
            "a&b.parquet",
        ),
    );
    try testing.expectEqual(
        CompleteBodyKind.valid_result,
        classifyCompleteBody(
            arena.allocator(),
            "  <s3:CompleteMultipartUploadResult xmlns:s3=\"http://s3.amazonaws.com/doc/2006-03-01/\">" ++
                "<s3:Key>out.parquet</s3:Key><s3:ETag>\"abc-2\"</s3:ETag></s3:CompleteMultipartUploadResult>",
            "out.parquet",
        ),
    );
    try testing.expectEqual(
        CompleteBodyKind.definite_error,
        classifyCompleteBody(
            arena.allocator(),
            "<?xml version=\"1.0\"?><Error xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Code>InternalError</Code></Error>",
            "out.parquet",
        ),
    );

    // An untrustworthy 200 where AbortMultipartUpload fails (cannot prove the upload stayed open) marks uncertain.
    {
        var fake: fake_s3.FakeS3 = undefined;
        try fake.start(testing.allocator);
        defer fake.deinit();
        fake.fail = "POST /bkt/out.parquet?uploadId";
        fake.fail_status = 200;
        fake.fail_body = "<Response>damaged</Response>";
        fake.fails_left = 1;
        // Drop the DELETE abort so abortOwnUpload cannot prove the upload stayed open.
        fake.drop = "DELETE /bkt/out.parquet?uploadId";
        fake.apply_dropped = false;
        var diag: Diag = .{};
        try testing.expectError(
            error.CompleteMultipartFailed,
            writeToPort(fake.port, "out.parquet", &test_payload, .{}, .{ .target_part_size = 1024, .diag = &diag }),
        );
        try testing.expect(diag.detail.s3_request.unconfirmed_complete);
        var msg_buf: [512]u8 = undefined;
        const msg = try std.fmt.bufPrint(&msg_buf, "{f}", .{diag.detail.s3_request});
        try testing.expect(std.mem.indexOf(u8, msg, "the service did not confirm the write; the object may already be complete") != null);
    }
}

test "a lost CompleteMultipartUpload that did not take effect still fails and aborts the upload" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    fake.drop = "POST /bkt/out.parquet?uploadId";
    fake.apply_dropped = false;

    try testing.expectError(error.ClosedBeforeResponse, writeThroughSink(&fake, "out.parquet", &test_payload));
    try testing.expect(fake.object("out.parquet") == null);
    try testing.expectEqual(@as(usize, 0), fake.openUploadsFor("out.parquet"));
}

test "multipartEtag is the MD5 of the part MD5s and the part count, and refuses ETags that are not MD5s" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const Md5 = std.crypto.hash.Md5;
    var a: EtagSlot = .{};
    var b: EtagSlot = .{};
    var ma: [16]u8 = undefined;
    var mb: [16]u8 = undefined;
    Md5.hash("part one", &ma, .{});
    Md5.hash("part two", &mb, .{});
    a.len = (try std.fmt.bufPrint(&a.buf, "{x}", .{&ma})).len;
    b.len = (try std.fmt.bufPrint(&b.buf, "{x}", .{&mb})).len;
    var cat: [32]u8 = undefined;
    @memcpy(cat[0..16], &ma);
    @memcpy(cat[16..], &mb);
    var want: [16]u8 = undefined;
    Md5.hash(&cat, &want, .{});
    const got = (try multipartEtag(arena.allocator(), &.{ &a, &b })).?;
    try testing.expectEqualStrings(try std.fmt.allocPrint(arena.allocator(), "{x}-2", .{&want}), got);

    var kms: EtagSlot = .{};
    kms.len = (try std.fmt.bufPrint(&kms.buf, "not-an-md5", .{})).len;
    try testing.expectEqual(@as(?[]const u8, null), try multipartEtag(arena.allocator(), &.{ &a, &kms }));
}

// ------------------------------------------------------------------ stalled connections (tls.Timeouts)

const stall_timeouts: tls.Timeouts = .{ .connect_ms = 300, .handshake_ms = 300, .first_byte_ms = 250, .idle_ms = 250 };

/// Same deadlines, read off the test clock. A stall advances that clock, so the attempt times out without waiting
/// out 250 ms of wall time, and a loaded machine cannot expire the retry that follows.
const stall_clock_timeouts: tls.Timeouts = .{
    .connect_ms = 300,
    .handshake_ms = 300,
    .first_byte_ms = 250,
    .idle_ms = 250,
    .clock_ms = &tls.testClockMs,
};

/// A part bigger than the client's socket send buffer can grow to (Linux: tcp_wmem's maximum) plus the server's
/// small receive buffer, so a part whose body the server stops reading blocks the send itself: at least 6 MiB.
fn stallPartSize() usize {
    var buf: [64]u8 = undefined;
    const text = std.Io.Dir.cwd().readFile(testing.io, "/proc/sys/net/ipv4/tcp_wmem", &buf) catch return 12 << 20;
    var it = std.mem.tokenizeAny(u8, text, " \t\n");
    _ = it.next();
    _ = it.next();
    const max = std.fmt.parseInt(usize, it.next() orelse return 12 << 20, 10) catch return 12 << 20;
    return @max(6 << 20, max + (2 << 20));
}

/// Two parts of `part` bytes.
fn bigPayload(part: usize) ![]u8 {
    const b = try testing.allocator.alloc(u8, 2 * part);
    for (b, 0..) |*x, i| x.* = @truncate((i *% 2654435761) >> 7);
    return b;
}

test "an UploadPart whose body the server stops reading is sent again on a new connection" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "loopback fixture does not force a blocked Winsock send");
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    fake.stall = "PUT /bkt/out.parquet?partNumber=1&";
    fake.stall_at = .request_body;
    fake.expire_virtual_deadline = true;
    tls.armTestClock();
    defer tls.disarmTestClock();
    const part = stallPartSize();
    const payload = try bigPayload(part);
    defer testing.allocator.free(payload);

    const started = nowMonoNs();
    // Only the stalled part may own a deadline when the shared clock moves. The second part still runs, after it.
    const uploaded = writeToPort(fake.port, "out.parquet", payload, stall_clock_timeouts, .{
        .target_part_size = part,
        .max_bytes_in_flight = part,
    });
    const elapsed_ms = @divTrunc(nowMonoNs() -| started, std.time.ns_per_ms);
    // The stall must expire on the virtual idle deadline. That cause is the check. Wall time is only a hang
    // backstop: a loaded machine can spend seconds here, and the 120 s socket backstop is a different error.
    try testing.expectEqual(tls.DeadlineCause.virtual, tls.deadlineHit() orelse return error.TestExpectedEqual);
    try testing.expectEqual(tls.DeadlineWait.write, tls.deadlineHitWait() orelse return error.TestExpectedEqual);
    try testing.expect(tls.deadlineHitRealMs() <= 30_000);
    try testing.expect(elapsed_ms <= 30_000);
    try uploaded;
    try testing.expectEqual(@as(u32, 1), fake.stalled);
    const obj = fake.object("out.parquet") orelse return error.TestUnexpectedResult;
    var part_md5s: [32]u8 = undefined;
    std.crypto.hash.Md5.hash(payload[0..part], part_md5s[0..16], .{});
    std.crypto.hash.Md5.hash(payload[part..], part_md5s[16..32], .{});
    var digest: [16]u8 = undefined;
    std.crypto.hash.Md5.hash(&part_md5s, &digest, .{});
    var etag_buf: [34]u8 = undefined;
    try testing.expectEqualStrings(try std.fmt.bufPrint(&etag_buf, "{x}-2", .{&digest}), obj.etag);
    try testing.expectEqual(@as(usize, 0), fake.openUploadsFor("out.parquet"));
}

test "an UploadPart that trickles below min_rate over 10 s is cut, retried on a new connection, and completes" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "loopback fixture does not bound Winsock send buffering");
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    fake.trickle_req_body = "PUT /bkt/out.parquet?partNumber=1&";
    fake.trickle_req_chunk = 4096;
    fake.trickle_req_advance_ms = 455; // ~9 KB/s, well under 64 KiB/s.
    fake.trickle_req_left = 1;
    tls.armTestClock();
    defer tls.disarmTestClock();

    const rate_timeouts: tls.Timeouts = .{
        .connect_ms = 300,
        .handshake_ms = 300,
        .first_byte_ms = 10_000,
        .idle_ms = 10_000,
        .request_ms = 30_000,
        .min_rate = 64 * 1024,
        .clock_ms = &tls.testClockMs,
        .test_sndbuf = 32 * 1024,
    };
    const part: usize = 256 * 1024;
    const payload = try bigPayload(part);
    defer testing.allocator.free(payload);

    try writeToPort(fake.port, "out.parquet", payload, rate_timeouts, .{
        .target_part_size = part,
        .max_bytes_in_flight = part,
    });
    try testing.expectEqual(@as(u32, 1), fake.trickled_req);
    try testing.expectEqual(tls.DeadlineCause.virtual, tls.deadlineHit() orelse return error.TestExpectedEqual);
    try testing.expectEqual(tls.DeadlineWait.write, tls.deadlineHitWait() orelse return error.TestExpectedEqual);
    try testing.expect(fake.conns >= 2);
    const obj = fake.object("out.parquet") orelse return error.TestUnexpectedResult;
    var part_md5s: [32]u8 = undefined;
    std.crypto.hash.Md5.hash(payload[0..part], part_md5s[0..16], .{});
    std.crypto.hash.Md5.hash(payload[part..], part_md5s[16..32], .{});
    var digest: [16]u8 = undefined;
    std.crypto.hash.Md5.hash(&part_md5s, &digest, .{});
    var etag_buf: [34]u8 = undefined;
    try testing.expectEqualStrings(try std.fmt.bufPrint(&etag_buf, "{x}-2", .{&digest}), obj.etag);
    try testing.expectEqual(@as(usize, 0), fake.openUploadsFor("out.parquet"));
}

test "an UploadPart at a steady 100 KB/s beyond 10 s is not cut" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "loopback fixture does not bound Winsock send buffering");
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    fake.trickle_req_body = "PUT /bkt/out.parquet?partNumber=1&";
    fake.trickle_req_chunk = 16 * 1000;
    fake.trickle_req_advance_ms = 160; // 100 KB/s across 20 virtual seconds (> 10 s window).
    fake.trickle_req_left = 1;
    tls.armTestClock();
    defer tls.disarmTestClock();

    const rate_timeouts: tls.Timeouts = .{
        .connect_ms = 300,
        .handshake_ms = 300,
        .first_byte_ms = 10_000,
        .idle_ms = 10_000,
        .request_ms = 30_000,
        .min_rate = 64 * 1024,
        .clock_ms = &tls.testClockMs,
        .test_sndbuf = 32 * 1024,
    };
    const part: usize = 2 * 1000 * 1000;
    const payload = try bigPayload(part);
    defer testing.allocator.free(payload);

    try writeToPort(fake.port, "out.parquet", payload, rate_timeouts, .{
        .target_part_size = part,
        .max_bytes_in_flight = part,
    });
    try testing.expectEqual(@as(u32, 1), fake.trickled_req);
    try testing.expectEqual(@as(?tls.DeadlineCause, null), tls.deadlineHit());
    try testing.expectEqual(@as(u32, 2), fake.part_puts_seen);
    const obj = fake.object("out.parquet") orelse return error.TestUnexpectedResult;
    var part_md5s: [32]u8 = undefined;
    std.crypto.hash.Md5.hash(payload[0..part], part_md5s[0..16], .{});
    std.crypto.hash.Md5.hash(payload[part..], part_md5s[16..32], .{});
    var digest: [16]u8 = undefined;
    std.crypto.hash.Md5.hash(&part_md5s, &digest, .{});
    var etag_buf: [34]u8 = undefined;
    try testing.expectEqualStrings(try std.fmt.bufPrint(&etag_buf, "{x}-2", .{&digest}), obj.etag);
    try testing.expectEqual(@as(usize, 0), fake.openUploadsFor("out.parquet"));
}

test "an UploadPart whose answer never comes is sent again, and the upload holds that part once" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    fake.stall = "PUT /bkt/out.parquet?partNumber=2&";
    fake.stall_at = .before_headers;
    fake.expire_virtual_deadline = true;
    tls.armTestClock();
    defer tls.disarmTestClock();
    const payload = try bigPayload(6 << 20);
    defer testing.allocator.free(payload);

    try writeToPort(fake.port, "out.parquet", payload, stall_clock_timeouts, .{
        .target_part_size = 6 << 20,
        .max_bytes_in_flight = 6 << 20,
    });
    try testing.expectEqual(@as(u32, 1), fake.stalled);
    const obj = fake.object("out.parquet") orelse return error.TestUnexpectedResult;
    // The ETag of a two-part upload: the part sent twice counted once.
    try testing.expect(std.mem.endsWith(u8, obj.etag, "-2"));
}

test "a CreateMultipartUpload whose answer never comes is not sent again, and does not guess an upload ID to abort" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    fake.stall = "POST /bkt/out.parquet?uploads";
    fake.stall_at = .before_headers;

    var diag: Diag = .{};
    try testing.expectError(
        error.CreateMultipartFailed,
        writeToPort(fake.port, "out.parquet", &test_payload, stall_timeouts, .{
            .target_part_size = 1024,
            .diag = &diag,
        }),
    );
    try testing.expectEqual(@as(u32, 1), fake.stalled);
    try testing.expectEqual(@as(u32, 1), fake.creates);
    try testing.expectEqual(@as(usize, 1), fake.openUploadsFor("out.parquet"));
    try expectFailure(&diag, "CreateMultipartUpload s3://bkt/out.parquet: failed after the request was sent: FirstByteTimeout");
}

test "a CompleteMultipartUpload whose answer never comes is not sent again, and is accepted once the object shows it" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    fake.stall = "POST /bkt/out.parquet?uploadId";
    fake.stall_at = .before_headers;

    try writeThroughSinkWith(&fake, "out.parquet", &test_payload, stall_timeouts, 1024);
    try testing.expectEqual(@as(u32, 1), fake.stalled);
    try testing.expect(fake.object("out.parquet") != null);
    try testing.expectEqual(@as(usize, 0), fake.openUploadsFor("out.parquet"));
}

/// `diag` holds an S3 failure that reads `want`.
fn expectFailure(diag: *const Diag, want: []const u8) !void {
    if (diag.detail != .s3_request) return error.TestUnexpectedResult;
    var buf: [256]u8 = undefined;
    try testing.expectEqualStrings(want, try std.fmt.bufPrint(&buf, "{f}", .{diag.detail.s3_request}));
}

/// A `Control.connect` that fails its next `failures` calls with `fail_with`, then connects. One test at a time uses
/// it; `arm` resets it.
const FlakyConnect = struct {
    var failures: u32 = 0;
    var fail_with: s3.Error = error.ConnectFailed;
    var failed: u32 = 0;

    fn arm(n: u32, err: s3.Error) Control {
        failures = n;
        fail_with = err;
        failed = 0;
        return .{ .connect = connect, .policy = fast_policy };
    }

    fn connect(
        arena: std.mem.Allocator,
        creds: s3.Credentials,
        addrs: []const tls.Ipv4,
        host: []const u8,
    ) s3.Error!tls.Connection {
        if (failures > 0) {
            failures -= 1;
            failed += 1;
            return fail_with;
        }
        return s3.connect(arena, creds, addrs, host);
    }
};

const fast_policy: retry.Policy = .{ .base_ms = 1, .cap_ms = 2 };

test "a CreateMultipartUpload that could not connect or finish its TLS handshake is tried again, and sent once" {
    // Each fails before the request is written: a TLS handshake's own SendFailed included.
    for ([_]s3.Error{
        error.ConnectFailed,    error.ConnectTimeout, error.DnsFailed,  error.HandshakeFailed,
        error.HandshakeTimeout, error.SendFailed,     error.RecvFailed,
    }) |err| {
        var fake: fake_s3.FakeS3 = undefined;
        try fake.start(testing.allocator);
        defer fake.deinit();
        var diag: Diag = .{};
        const control = FlakyConnect.arm(2, err);

        const options: Options = .{ .target_part_size = 1024, .control = control, .diag = &diag };
        try writeToPort(fake.port, "out.parquet", &test_payload, .{}, options);
        try testing.expectEqual(@as(u32, 2), FlakyConnect.failed);
        try testing.expectEqual(@as(u32, 1), fake.creates);
        try testing.expect(fake.object("out.parquet") != null);
        try testing.expectEqual(@as(usize, 0), fake.openUploadsFor("out.parquet"));
        try testing.expect(diag.detail == .none);
    }
}

test "a CreateMultipartUpload whose connections are all refused gives up after the retry budget, never sent" {
    // A bound socket that is not listening: every connect to its port is refused on Linux. macOS drops a SYN to such
    // a socket unanswered, so there the connects would time out instead; its port, once closed, refuses them.
    const rc = posix.system.socket(posix.AF.INET, posix.SOCK.STREAM, posix.IPPROTO.TCP);
    if (posix.errno(rc) != .SUCCESS) return error.SkipZigTest;
    const fd: posix.fd_t = @intCast(rc);
    var open = true;
    defer if (open) {
        _ = posix.system.close(fd);
    };
    var addr: posix.sockaddr.in = .{ .port = 0, .addr = std.mem.nativeToBig(u32, 0x7f000001) };
    var len: posix.socklen_t = @sizeOf(posix.sockaddr.in);
    if (posix.errno(posix.system.bind(fd, @ptrCast(&addr), len)) != .SUCCESS) return error.SkipZigTest;
    if (posix.errno(posix.system.getsockname(fd, @ptrCast(&addr), &len)) != .SUCCESS) return error.SkipZigTest;
    if (builtin.target.os.tag.isDarwin()) {
        _ = posix.system.close(fd);
        open = false;
    }

    var diag: Diag = .{};
    try testing.expectError(error.CreateMultipartFailed, writeToPort(
        std.mem.bigToNative(u16, addr.port),
        "out.parquet",
        &test_payload,
        .{},
        .{ .target_part_size = 1024, .control = .{ .policy = fast_policy }, .diag = &diag },
    ));
    try expectFailure(&diag, "CreateMultipartUpload s3://bkt/out.parquet: failed while connecting (9 attempts): ConnectFailed");
    try testing.expectEqual(retry.max_attempts, diag.detail.s3_request.attempts);
}

test "a CreateMultipartUpload whose certificate is rejected is not tried again" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    var diag: Diag = .{};
    const control = FlakyConnect.arm(100, error.CertificateRejected);

    const options: Options = .{ .target_part_size = 1024, .control = control, .diag = &diag };
    const got = writeToPort(fake.port, "out.parquet", &test_payload, .{}, options);
    try testing.expectError(error.CreateMultipartFailed, got);
    try testing.expectEqual(@as(u32, 1), FlakyConnect.failed);
    try testing.expectEqual(@as(u32, 0), fake.creates);
    try expectFailure(&diag, "CreateMultipartUpload s3://bkt/out.parquet: failed while connecting: CertificateRejected");
}

test "a CreateMultipartUpload answered with a 5xx is not sent again, and the status and S3 code are reported" {
    // S3 may have applied a request it answered 500 InternalError; 503 SlowDown is treated the same.
    for ([_]struct { u16, []const u8 }{ .{ 503, "SlowDown" }, .{ 500, "InternalError" } }) |answer| {
        var fake: fake_s3.FakeS3 = undefined;
        try fake.start(testing.allocator);
        defer fake.deinit();
        fake.fail = "POST /bkt/out.parquet?uploads";
        fake.fail_status = answer[0];
        fake.fail_code = answer[1];
        var diag: Diag = .{};

        try testing.expectError(
            error.CreateMultipartFailed,
            writeToPort(fake.port, "out.parquet", &test_payload, .{}, .{ .target_part_size = 1024, .diag = &diag }),
        );
        try testing.expectEqual(@as(u32, 1), fake.creates);
        try testing.expectEqual(@as(u32, 1), fake.failed);
        try testing.expectEqual(@as(usize, 0), fake.openUploadsFor("out.parquet"));
        var want: [96]u8 = undefined;
        try expectFailure(&diag, try std.fmt.bufPrint(&want, "CreateMultipartUpload s3://bkt/out.parquet: {d} {s}", answer));
    }
}

test "a CompleteMultipartUpload answered with an error is not sent again, aborts the upload, and is reported" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    fake.fail = "POST /bkt/out.parquet?uploadId";
    fake.fail_status = 500;
    fake.fail_code = "InternalError";
    var diag: Diag = .{};

    try testing.expectError(
        error.CompleteMultipartFailed,
        writeToPort(fake.port, "out.parquet", &test_payload, .{}, .{ .target_part_size = 1024, .diag = &diag }),
    );
    try testing.expectEqual(@as(u32, 1), fake.failed);
    try testing.expect(fake.object("out.parquet") == null);
    try testing.expectEqual(@as(usize, 0), fake.openUploadsFor("out.parquet"));
    try expectFailure(&diag, "CompleteMultipartUpload s3://bkt/out.parquet: 500 InternalError");
}

test "a CreateMultipartUpload that connects on its third try and then fails reports three attempts and its own error" {
    // Refused: answered 503 SlowDown.
    {
        var fake: fake_s3.FakeS3 = undefined;
        try fake.start(testing.allocator);
        defer fake.deinit();
        fake.fail = "POST /bkt/out.parquet?uploads";
        var diag: Diag = .{};
        const control = FlakyConnect.arm(2, error.ConnectTimeout);
        const options: Options = .{ .target_part_size = 1024, .control = control, .diag = &diag };

        const got = writeToPort(fake.port, "out.parquet", &test_payload, .{}, options);
        try testing.expectError(error.CreateMultipartFailed, got);
        try testing.expectEqual(@as(u32, 1), fake.creates);
        try expectFailure(&diag, "CreateMultipartUpload s3://bkt/out.parquet: 503 SlowDown (3 attempts)");
    }
    // Unanswered: the response never starts.
    {
        var fake: fake_s3.FakeS3 = undefined;
        try fake.start(testing.allocator);
        defer fake.deinit();
        fake.stall = "POST /bkt/out.parquet?uploads";
        fake.stall_at = .before_headers;
        var diag: Diag = .{};
        const control = FlakyConnect.arm(2, error.ConnectTimeout);
        const options: Options = .{ .target_part_size = 1024, .control = control, .diag = &diag };

        const got = writeToPort(fake.port, "out.parquet", &test_payload, stall_timeouts, options);
        try testing.expectError(error.CreateMultipartFailed, got);
        try testing.expectEqual(@as(u32, 1), fake.creates);
        try testing.expectEqual(@as(usize, 1), fake.openUploadsFor("out.parquet"));
        const want = "CreateMultipartUpload s3://bkt/out.parquet: failed after the request was sent (3 attempts): FirstByteTimeout";
        try expectFailure(&diag, want);
    }
}

/// A `Control.connect` that times out twice, then connects and makes `alloc`'s next allocation fail: a local failure
/// after a retried connect.
const OomAfterConnect = struct {
    var failures: u32 = 0;
    var alloc: *std.testing.FailingAllocator = undefined;

    fn connect(
        arena: std.mem.Allocator,
        creds: s3.Credentials,
        addrs: []const tls.Ipv4,
        host: []const u8,
    ) s3.Error!tls.Connection {
        if (failures > 0) {
            failures -= 1;
            return error.ConnectTimeout;
        }
        const conn = try s3.connect(arena, creds, addrs, host);
        alloc.fail_index = alloc.alloc_index;
        return conn;
    }
};

test "a CreateMultipartUpload that fails locally after a retried connect reports that failure, not the connect's" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    var threaded = std.Io.Threaded.init(testing.allocator, .{});
    defer threaded.deinit();
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    var alloc = std.testing.FailingAllocator.init(arena_state.allocator(), .{});
    OomAfterConnect.alloc = &alloc;
    OomAfterConnect.failures = 2;
    var endpoint_buf: [64]u8 = undefined;
    const creds: s3.Credentials = .{
        .access_key = "ak",
        .secret_key = "sk",
        .region = "us-east-1",
        .endpoint = try std.fmt.bufPrint(&endpoint_buf, "http://127.0.0.1:{d}", .{fake.port}),
    };
    const url: s3.Url = .{ .bucket = "bkt", .key = "out.parquet" };
    var pool: s3.Pool(4) = undefined;
    try pool.init(testing.allocator);
    defer pool.deinit();
    const criteria = try s3.poolCriteria(arena_state.allocator(), creds, url.bucket);
    var diag: Diag = .{};
    var sink = MultipartSink.init(threaded.io(), testing.allocator, alloc.allocator(), creds, url, &pool, criteria, .{
        .diag = &diag,
        .control = .{ .connect = OomAfterConnect.connect, .policy = fast_policy },
    });
    defer {
        if (!sink.isClosed()) sink.abort();
        sink.deinit();
    }

    try testing.expectError(error.CreateMultipartFailed, sink.ensureUploadId());
    try testing.expect(alloc.has_induced_failure);
    try testing.expectEqual(@as(u32, 0), fake.creates);
    try expectFailure(&diag, "CreateMultipartUpload s3://bkt/out.parquet: failed while connecting (3 attempts): OutOfMemory");
}

test "a CreateMultipartUpload answered 200 without an UploadId is sent once, and does not guess an upload ID to abort" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    fake.create_unreadable = true;
    var diag: Diag = .{};

    const got = writeToPort(fake.port, "out.parquet", &test_payload, .{}, .{ .target_part_size = 1024, .diag = &diag });
    try testing.expectError(error.CreateMultipartFailed, got);
    try testing.expectEqual(@as(u32, 1), fake.creates);
    try testing.expectEqual(@as(usize, 1), fake.openUploadsFor("out.parquet"));
    try expectFailure(&diag, "CreateMultipartUpload s3://bkt/out.parquet: 200 (no S3 error code): XmlTagMissing");
}

/// A control-plane connect that fails at its `fail_call`th call (1-based: Create, Complete, Abort) and works otherwise.
const NthConnect = struct {
    var call: u32 = 0;
    var fail_call: u32 = 0;

    fn arm(n: u32) Control {
        call = 0;
        fail_call = n;
        return .{ .connect = connect, .policy = fast_policy };
    }

    fn connect(
        a: std.mem.Allocator,
        creds: s3.Credentials,
        addrs: []const tls.Ipv4,
        host: []const u8,
    ) s3.Error!tls.Connection {
        call += 1;
        if (call == fail_call) return error.ConnectFailed;
        return s3.connect(a, creds, addrs, host);
    }
};

test "regression: one refused connect for CompleteMultipartUpload is tried again, not the upload lost" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    // Every part was uploaded; the Complete's one connect failed and the whole upload was aborted.
    const options: Options = .{ .target_part_size = 1024, .control = NthConnect.arm(2) };
    try writeToPort(fake.port, "out.parquet", &test_payload, .{}, options);
    try testing.expectEqual(@as(u32, 3), NthConnect.call);
    try testing.expect(fake.object("out.parquet") != null);
    try testing.expectEqual(@as(usize, 0), fake.openUploadsFor("out.parquet"));
}

test "regression: a single-PUT output is retried past a 503 SlowDown, as a part is" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    fake.fail = "PUT /bkt/small.parquet";
    fake.fails_left = 1;
    // Below one part: close() takes the single PutObject path, which failed the write on the first 503.
    try writeToPort(fake.port, "small.parquet", &test_payload, .{}, .{});
    try testing.expectEqual(@as(u32, 1), fake.failed);
    const obj = fake.object("small.parquet") orelse return error.TestUnexpectedResult;
    try testing.expectEqual(test_payload.len, obj.len);

    // Refused for good: the failure names the operation and S3's answer.
    fake.fail = "PUT /bkt/never.parquet";
    fake.fails_left = std.math.maxInt(u32);
    fake.fail_status = 403;
    fake.fail_code = "AccessDenied";
    var diag: Diag = .{};
    try testing.expectError(error.AccessDenied, writeToPort(fake.port, "never.parquet", &test_payload, .{}, .{
        .diag = &diag,
    }));
    var buf: [256]u8 = undefined;
    const said = try std.fmt.bufPrint(&buf, "{f}", .{diag.detail.s3_request});
    try testing.expectEqualStrings("PUT s3://bkt/never.parquet: 403 AccessDenied", said);
}

test "an UploadPart refusal keeps its named error and names the part request" {
    const Case = struct { status: u16, code: []const u8, want: anyerror, text: []const u8 };
    const cases = [_]Case{
        .{ .status = 403, .code = "AccessDenied", .want = error.AccessDenied, .text = "PUT part s3://bkt/out.parquet: 403 AccessDenied" },
        .{ .status = 404, .code = "NoSuchUpload", .want = error.NoSuchUpload, .text = "PUT part s3://bkt/out.parquet: 404 NoSuchUpload" },
    };
    for (cases) |case| {
        var fake: fake_s3.FakeS3 = undefined;
        try fake.start(testing.allocator);
        defer fake.deinit();
        fake.fail = "PUT /bkt/out.parquet?partNumber=1&";
        fake.fail_status = case.status;
        fake.fail_code = case.code;
        var diag: Diag = .{};

        try testing.expectError(case.want, writeToPort(fake.port, "out.parquet", &test_payload, .{}, .{
            .target_part_size = 1024,
            .diag = &diag,
        }));
        var buf: [256]u8 = undefined;
        try testing.expectEqualStrings(case.text, try std.fmt.bufPrint(&buf, "{f}", .{diag.detail.s3_request}));
    }
}

test "regression: a CompleteMultipartUpload that S3 keeps alive for minutes completes, past the request bound" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    // 200 at once, then a space every 200 ms while the object is assembled. ZPQ_TEST_CMU_MS stretches it (60000 for
    // a minute); the whole-request bound here is 300 ms, which cut Complete off with the rest.
    const long_ms: u32 = blk: {
        const v = std.c.getenv("ZPQ_TEST_CMU_MS") orelse break :blk 3000;
        break :blk std.fmt.parseInt(u32, std.mem.span(v), 10) catch 3000;
    };
    fake.complete_keepalive_ms = long_ms;
    fake.complete_keepalive_every_ms = 200;
    const timeouts: tls.Timeouts = .{ .idle_ms = 1000, .request_ms = 300 };
    const t0 = clock.monoNs();
    try writeToPort(fake.port, "big.parquet", &test_payload, timeouts, .{ .target_part_size = 1024 });
    try testing.expect(clock.monoNs() - t0 >= @as(i64, long_ms) * std.time.ns_per_ms);
    try testing.expect(fake.object("big.parquet") != null);
    try testing.expectEqual(@as(usize, 0), fake.openUploadsFor("big.parquet"));
}

test "regression: a write of several full-size parts completes under the default deadlines" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();
    const payload = try testing.allocator.alloc(u8, 24 << 20);
    defer testing.allocator.free(payload);
    for (payload, 0..) |*b, i| b.* = @truncate((i *% 2654435761) >> 13);
    try writeToPort(fake.port, "large.parquet", payload, .{}, .{ .target_part_size = 8 << 20 });
    const obj = fake.object("large.parquet") orelse return error.TestUnexpectedResult;
    try testing.expect(std.mem.endsWith(u8, obj.etag, "-3"));
}

test "partWorker completes and frees its part buffer when query budget has zero bytes left" {
    var fake: fake_s3.FakeS3 = undefined;
    try fake.start(testing.allocator);
    defer fake.deinit();

    // Limit the part-buffer allocator so only one 4 KiB part + minimal metadata fits;
    // once that part is dispatched, zero budget remains for HTTP/SigV4 scratch.
    // With `worker_gpa` set, `partWorker` still finishes, frees the 4 KiB buffer, and
    // unblocks the second part.
    const memory = @import("../core/memory.zig");
    var budget: memory.SharedBudget = .{ .limit = 6 * 1024 };
    var charged: memory.Charged = .{ .child = testing.allocator, .budget = &budget };
    const part_alloc = charged.allocator();

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var endpoint_buf: [64]u8 = undefined;
    const creds: s3.Credentials = .{
        .access_key = "ak",
        .secret_key = "sk",
        .region = "us-east-1",
        .endpoint = try std.fmt.bufPrint(&endpoint_buf, "http://127.0.0.1:{d}", .{fake.port}),
    };
    const url: s3.Url = .{ .bucket = "bkt", .key = "tight.parquet" };
    var pool: s3.Pool(2) = undefined;
    try pool.init(testing.allocator);
    defer pool.deinit();
    const criteria = try s3.poolCriteria(arena, creds, url.bucket);

    var sink = MultipartSink.init(testing.io, part_alloc, arena, creds, url, &pool, criteria, .{
        .target_part_size = 4096,
        .max_bytes_in_flight = 4096,
        .worker_gpa = testing.allocator,
    });
    defer {
        if (!sink.isClosed()) sink.abort();
        sink.deinit();
    }

    var data: [8192]u8 = undefined;
    for (&data, 0..) |*b, i| b.* = @truncate(i *% 17 +% 3);
    try sink.push(&data);
    try sink.close();

    try testing.expectEqual(@as(usize, 0), fake.openUploadsFor("tight.parquet"));
    const obj = fake.object("tight.parquet") orelse return error.TestUnexpectedResult;
    try testing.expect(std.mem.endsWith(u8, obj.etag, "-2"));
}

test "partWorker recycles scratch arenas across 503 retries and bounds worker_gpa peak" {
    const memory = @import("../core/memory.zig");

    // 1. Five 1 MiB 503 replies on part 1 then success: rotating arenas bound worker_gpa peak
    //    instead of accumulating every retry body (~13 MB unbounded).
    {
        var fake: fake_s3.FakeS3 = undefined;
        try fake.start(testing.allocator);
        defer fake.deinit();
        const big_503 = try testing.allocator.alloc(u8, 1 << 20);
        defer testing.allocator.free(big_503);
        const prefix = "<Error><Code>SlowDown</Code><Message>";
        const suffix = "</Message></Error>";
        @memcpy(big_503[0..prefix.len], prefix);
        @memset(big_503[prefix.len .. big_503.len - suffix.len], 'x');
        @memcpy(big_503[big_503.len - suffix.len ..], suffix);
        fake.fail = "PUT /bkt/out.parquet?partNumber=1&";
        fake.fail_status = 503;
        fake.fail_body = big_503;
        fake.fails_left = 5;

        var worker_budget: memory.SharedBudget = .{ .limit = 8 << 20 };
        var worker_charged: memory.Charged = .{ .child = testing.allocator, .budget = &worker_budget };

        try writeToPort(fake.port, "out.parquet", &test_payload, .{}, .{
            .target_part_size = 1024,
            .max_bytes_in_flight = 1024,
            .worker_gpa = worker_charged.allocator(),
        });
        try testing.expectEqual(@as(u32, 5), fake.failed);
        try testing.expectEqual(@as(usize, 0), worker_budget.used.load(.monotonic));
        try testing.expect(worker_budget.peak.load(.monotonic) < 6 << 20);
        try testing.expect(fake.object("out.parquet") != null);
    }

    // 2. Every third part fails with 500/503 under a tight worker_gpa meter: peak stays small across all parts.
    {
        var fake: fake_s3.FakeS3 = undefined;
        try fake.start(testing.allocator);
        defer fake.deinit();
        fake.fail_every_nth_part = 3;

        var worker_budget: memory.SharedBudget = .{ .limit = 256 * 1024 };
        var worker_charged: memory.Charged = .{ .child = testing.allocator, .budget = &worker_budget };

        var payload: [12 * 1024]u8 = undefined;
        for (&payload, 0..) |*b, i| b.* = @truncate(i *% 29 +% 11);
        try writeToPort(fake.port, "every3.parquet", &payload, .{}, .{
            .target_part_size = 1024,
            .max_bytes_in_flight = 1024,
            .worker_gpa = worker_charged.allocator(),
        });
        try testing.expect(fake.part_5xx_sent >= 4);
        try testing.expectEqual(@as(usize, 0), worker_budget.used.load(.monotonic));
        try testing.expect(worker_budget.peak.load(.monotonic) < 128 * 1024);
        const obj = fake.object("every3.parquet") orelse return error.TestUnexpectedResult;
        try testing.expect(std.mem.endsWith(u8, obj.etag, "-12"));
    }
}

test "Azure Blob: concurrent writers to one blob never mix blocks (P0-2)" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const gpa = testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var fake: @import("fake_azure.zig").FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.auth_mode = .bearer;
    fake.expected_bearer = "tok";

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{
        ep,
        "AZURE_STORAGE_ACCOUNT=testacct",
        "AZURE_STORAGE_ACCESS_TOKEN=tok",
    };
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
    const url = try s3.Url.parse("az://ctr/out/raced.bin");
    const creds = try s3.Credentials.fromEnvForUrl(a, env, url);
    const criteria = try s3.poolCriteria(a, creds, url.bucket);

    var pool: s3.Pool(8) = undefined;
    try pool.init(gpa);
    defer pool.deinit();

    var sink_a = MultipartSink.init(testing.io, gpa, a, creds, url, &pool, criteria, .{
        .target_part_size = 1024,
        .max_bytes_in_flight = 4096,
    });
    defer sink_a.deinit();
    var sink_b = MultipartSink.init(testing.io, gpa, a, creds, url, &pool, criteria, .{
        .target_part_size = 1024,
        .max_bytes_in_flight = 4096,
    });
    defer sink_b.deinit();

    const body_a = try a.alloc(u8, 2048);
    @memset(body_a, 'A');
    const body_b = try a.alloc(u8, 2048);
    @memset(body_b, 'B');

    // A stages both blocks, B stages its first block to the same blob before A commits.
    try sink_a.push(body_a);
    try sink_b.push(body_b[0..1024]);
    while (true) {
        fake.lock();
        const staged_blocks = fake.put_blocks;
        fake.unlock();
        if (staged_blocks >= 3) break;
        std.atomic.spinLoopHint();
    }
    try sink_a.close();

    // A's committed blob must contain only A's bytes (never B's first block mixed with A's second).
    const stored = (try fake.getBlobCopy(gpa, "ctr", "out/raced.bin")).?;
    defer gpa.free(stored);
    try testing.expectEqualSlices(u8, body_a, stored);

    // B's earlier uncommitted block was discarded by A's commit, so B fails visibly instead of committing a mix.
    try sink_b.push(body_b[1024..]);
    try testing.expectError(error.CompleteMultipartFailed, sink_b.close());
}
