//! Parquet written to S3 or Azure Blob Storage, for the command line, Lambda, and libzpq.
//!
//! Streams directly into `io/multipart_sink.zig` as a `.staged` `parquet.Target`:
//! - Nothing is visible at the destination until `commit()` completes the upload
//!   (`CompleteMultipartUpload` / `PutObject` on S3, `PutBlockList` / `PutBlob` on Azure).
//! - Part staging buffers, in-flight part bodies, and upload worker arenas allocate from the
//!   attempt's budget-counted `lease.allocator` (`begin`), so memory for parts counts under
//!   `--max-memory`. Control-plane requests (`Create`/`Complete`/`Abort`) use an uncounted
//!   arena so aborting already-sent parts always succeeds even when the query budget is full.
//! - Any error before or during `commit()` triggers `abort()` (and `deinit()`), canceling
//!   in-flight workers, aborting any open S3 multipart upload, and leaving no partial object.
//! - On a spine retry (`reset` + `begin`), any prior uncommitted upload is aborted before the
//!   next attempt starts fresh, so retries never double-write or publish twice.
const std = @import("std");
const parquet = @import("parquet.zig");
const has_host = @import("../read/host.zig").has_host;
const Diag = @import("../../core/diag.zig").Diag;
const remote_url = @import("../../core/remote_url.zig");
const system = @import("../../core/system.zig");
const profile = @import("../../profile.zig");

const s3 = if (has_host) @import("../../io/s3.zig") else struct {};
const azure_auth = if (has_host) @import("../../io/azure_auth.zig") else struct {};
const pool_mod = if (has_host) @import("../../io/pool.zig") else struct {};
const multipart_sink = if (has_host) @import("../../io/multipart_sink.zig") else struct {};

pub const POOL_SIZE: usize = if (has_host) s3.S3_IN_FLIGHT_MAX else 0;
pub const OUTPUT_POOL_SIZE: usize = if (has_host) s3.MAX_PARTS else 0;
pub const OutputLane = if (has_host) pool_mod.Lane(s3.Pool(POOL_SIZE), OUTPUT_POOL_SIZE) else struct {};
pub const Stats = if (has_host) multipart_sink.MultipartSink.Stats else struct {};
pub const Credentials = if (has_host) s3.Credentials else struct {};
pub const PrePublish = if (has_host) multipart_sink.PrePublish else struct {
    ctx: *anyopaque,
    check: *const fn (*anyopaque) anyerror!void,
};

pub const EnsureOutput = struct {
    ctx: *anyopaque,
    ensure: *const fn (
        ctx: *anyopaque,
        gpa: std.mem.Allocator,
        creds: Credentials,
        bucket: []const u8,
    ) anyerror!*OutputLane,
};

pub const Options = struct {
    /// Total query memory budget; in-flight upload buffers are capped at
    /// `min(DEFAULT_MAX_BYTES_IN_FLIGHT, max(part_size, memory / 8))`.
    memory: usize = 512 << 20,
    /// Optional upload permit provider (e.g. `PersistentPool.ensureOutput` in libzpq/service).
    /// When null, `Target` creates and owns a dedicated connection pool for the upload.
    ensure_output: ?EnsureOutput = null,
    /// Optional override for the multipart part/block size (0 uses `multipart_sink.TARGET_PART_SIZE`).
    target_part_size: usize = 0,
    /// Optional profiler recording upload spans (`upload_create`, `upload_wait`, `upload_complete`).
    profiler: ?*profile.Profiler = null,
    /// Optional hook invoked right before the final publish RPC (after all parts are uploaded and awaited).
    pre_publish: ?PrePublish = null,
    /// Receives detailed cause on S3/Azure control-plane or SAS failures.
    diag: ?*Diag = null,
};

/// Refuse when a remote output destination names the same live object as any query input
/// (compared by parsed provider, Azure account, bucket/container, and decoded key).
/// Historical `?snapshot=` / `?versionid=` inputs are distinct read targets and remain allowed.
pub fn checkNotInput(
    gpa: std.mem.Allocator,
    env: std.process.Environ,
    output_url: []const u8,
    inputs: []const []const u8,
) !void {
    if (comptime !has_host) return;
    if (!remote_url.isRemoteUrl(output_url)) return;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();

    const parsed_out = s3.Url.parse(output_url) catch return;
    const out_url = try parsed_out.decode(a);
    const default_account = if (out_url.provider == .azure) defaultAzureAccount(env) else "";
    const out_account = if (out_url.account.len > 0) out_url.account else default_account;

    for (inputs) |in_path| {
        if (!remote_url.isRemoteUrl(in_path)) continue;
        const parsed_in = s3.Url.parse(in_path) catch continue;
        const in_url = try parsed_in.decode(a);
        if (in_url.provider != out_url.provider) continue;
        if (hasHistoricalParam(in_url.query) or hasHistoricalParam(in_url.sas)) continue;
        if (out_url.provider == .azure) {
            const in_account = if (in_url.account.len > 0) in_url.account else default_account;
            if (!std.ascii.eqlIgnoreCase(in_account, out_account)) continue;
        }
        if (std.mem.eql(u8, in_url.bucket, out_url.bucket) and std.mem.eql(u8, in_url.key, out_url.key)) {
            return error.InputOutputSame;
        }
    }
}

fn defaultAzureAccount(env: std.process.Environ) []const u8 {
    if (comptime !has_host) return "";
    if (system.winEnvValue(env, "AZURE_STORAGE_ACCOUNT")) |v| if (v.len > 0) return v;
    if (system.winEnvValue(env, "AZURE_STORAGE_ACCOUNT_NAME")) |v| if (v.len > 0) return v;
    if (system.winEnvValue(env, "AZURE_STORAGE_CONNECTION_STRING")) |raw| {
        if (azure_auth.ConnectionString.parse(raw).account_name) |v| if (v.len > 0) return v;
    }
    return "";
}

fn hasHistoricalParam(qs: []const u8) bool {
    if (qs.len == 0) return false;
    var it = std.mem.splitScalar(u8, qs, '&');
    while (it.next()) |part| {
        const eq = std.mem.indexOfScalar(u8, part, '=') orelse continue;
        const k = part[0..eq];
        if (std.ascii.eqlIgnoreCase(k, "snapshot") or std.ascii.eqlIgnoreCase(k, "versionid")) return true;
    }
    return false;
}

/// In-place S3 or Azure upload target. Must stay pinned in memory from `open()` through `deinit()`.
pub const Target = struct {
    arena: ?std.heap.ArenaAllocator = null,
    upload_arena: ?std.heap.ArenaAllocator = null,
    mp_sink: if (has_host) ?multipart_sink.MultipartSink else ?void = null,
    owned_pool: if (has_host) ?*s3.Pool(POOL_SIZE) else ?void = null,
    stats: Stats = .{},

    // Retained across attempts so spine retries reuse parsed URL, credentials, and connection pool.
    gpa: std.mem.Allocator = undefined,
    io: std.Io = undefined,
    creds: if (has_host) s3.Credentials else void = undefined,
    out_url: if (has_host) s3.Url else void = undefined,
    out_lane: if (has_host) ?*OutputLane else ?void = null,
    out_criteria: if (has_host) s3.PoolCriteria else void = undefined,
    mp_opts: if (has_host) multipart_sink.Options else void = undefined,

    pub fn open(
        self: *Target,
        gpa: std.mem.Allocator,
        io: std.Io,
        env: std.process.Environ,
        url: []const u8,
        opts: Options,
    ) !void {
        if (comptime !has_host) return error.UnsupportedOutput;

        self.arena = std.heap.ArenaAllocator.init(gpa);
        errdefer self.deinit();
        const a = self.arena.?.allocator();

        const parsed = s3.Url.parse(url) catch |err| {
            if (err == error.DamagedAzureSas) {
                Diag.setInput(opts.diag, url, error.DamagedAzureSas);
                return error.DamagedAzureSas;
            }
            return error.BadOutputUrl;
        };
        const out_url = try parsed.decode(a);
        // Snapshot/version query parameters name historical read targets, never writable destinations.
        if (out_url.query.len > 0) return error.BadOutputUrl;

        var creds = s3.Credentials.fromEnvForUrl(a, env, out_url) catch |err| switch (err) {
            error.NoRegion => return error.NoRegion,
            error.BadS3Url => return error.BadOutputUrl,
            error.OutOfMemory => return error.OutOfMemory,
            else => return error.NoCredentials,
        };
        if (!creds.isAzure() and system.onLambda(env)) creds.path_style = true;

        const out_criteria = try s3.poolCriteria(a, creds, out_url.bucket);
        const out_lane: *OutputLane = if (opts.ensure_output) |provider|
            try provider.ensure(provider.ctx, gpa, creds, out_url.bucket)
        else blk: {
            const p = try a.create(s3.Pool(POOL_SIZE));
            try p.init(gpa);
            self.owned_pool = p;
            const lane = try a.create(OutputLane);
            lane.init(p);
            break :blk lane;
        };

        const part_size = if (opts.target_part_size > 0) opts.target_part_size else multipart_sink.TARGET_PART_SIZE;
        self.gpa = gpa;
        self.io = io;
        self.creds = creds;
        self.out_url = out_url;
        self.out_lane = out_lane;
        self.out_criteria = out_criteria;
        self.stats = .{};
        self.mp_opts = .{
            .target_part_size = part_size,
            .worker_gpa = gpa,
            .profiler = opts.profiler,
            .diag = opts.diag,
            .pre_publish = opts.pre_publish,
            .max_bytes_in_flight = @min(
                multipart_sink.DEFAULT_MAX_BYTES_IN_FLIGHT,
                @max(part_size, opts.memory / 8),
            ),
        };
    }

    /// Snapshot upload timing stats (including `await_ns` during a `pre_publish` callback).
    pub fn currentStats(self: *const Target) Stats {
        if (comptime !has_host) return .{};
        if (self.mp_sink) |*ms| return ms.snapshotStats();
        return self.stats;
    }

    fn initUpload(self: *Target, part_alloc: std.mem.Allocator) void {
        if (comptime !has_host) return;
        // Control-plane strings (Create/Complete/Abort) stay off the query budget so aborting
        // already-sent parts succeeds even when `--max-memory` is completely exhausted.
        self.upload_arena = std.heap.ArenaAllocator.init(self.gpa);
        self.stats = .{};
        self.mp_sink = multipart_sink.MultipartSink.init(
            self.io,
            part_alloc,
            self.upload_arena.?.allocator(),
            self.creds,
            self.out_url,
            self.out_lane.?,
            self.out_criteria,
            self.mp_opts,
        );
    }

    fn clearUpload(self: *Target) void {
        if (comptime !has_host) return;
        if (self.mp_sink) |*ms| {
            if (!ms.isClosed()) ms.abort();
            ms.deinit();
        }
        self.mp_sink = null;
        if (self.upload_arena) |*ua| ua.deinit();
        self.upload_arena = null;
    }

    pub fn target(self: *Target) parquet.Target {
        return .{
            .ctx = self,
            .write = write,
            .reset = reset,
            .begin = begin,
            .commit = commit,
            .abort = abort,
        };
    }

    fn begin(ctx: *anyopaque, alloc: std.mem.Allocator) anyerror!void {
        if (comptime !has_host) return error.UnsupportedOutput;
        const self: *Target = @ptrCast(@alignCast(ctx));
        self.clearUpload();
        self.initUpload(alloc);
    }

    fn write(ctx: *anyopaque, bytes: []const u8) anyerror!void {
        if (comptime !has_host) return error.UnsupportedOutput;
        const self: *Target = @ptrCast(@alignCast(ctx));
        if (self.mp_sink == null) self.initUpload(self.gpa);
        return self.mp_sink.?.push(bytes);
    }

    fn reset(ctx: *anyopaque) anyerror!void {
        if (comptime !has_host) return error.UnsupportedOutput;
        const self: *Target = @ptrCast(@alignCast(ctx));
        self.clearUpload();
    }

    fn commit(ctx: *anyopaque) anyerror!void {
        if (comptime !has_host) return error.UnsupportedOutput;
        const self: *Target = @ptrCast(@alignCast(ctx));
        if (self.mp_sink) |*ms| {
            errdefer self.clearUpload();
            try ms.close();
            self.stats = ms.snapshotStats();
            self.clearUpload();
        }
    }

    fn abort(ctx: *anyopaque) void {
        if (comptime !has_host) return;
        const self: *Target = @ptrCast(@alignCast(ctx));
        self.clearUpload();
    }

    /// Complete the upload if not already finalized by `ParquetSink.commitFn` and return its stats.
    pub fn finish(self: *Target) !Stats {
        if (comptime !has_host) return error.UnsupportedOutput;
        try commit(self);
        return self.stats;
    }

    /// Abort any unfinished upload and release all resources.
    pub fn deinit(self: *Target) void {
        self.clearUpload();
        if (comptime has_host) {
            if (self.owned_pool) |p| p.deinit();
            self.owned_pool = null;
            self.out_lane = null;
        }
        if (self.arena) |*ar| ar.deinit();
        self.arena = null;
    }
};
