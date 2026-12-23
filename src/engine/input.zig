const std = @import("std");
const nowMonoNs = @import("../clock.zig").monoNs;
const profile = @import("../profile.zig");
const local_fs = @import("../local_fs.zig");
const local_reader = @import("../io/local_reader.zig");
const fastpath = @import("../core/writer/fastpath.zig");
const scan_read_ahead = @import("../core/scan/read_ahead.zig");
const s3 = @import("../io/s3.zig");
const s3_window = @import("../io/s3_window.zig");
const tls = @import("../io/tls.zig");
const http = @import("../io/http.zig");
const coalescer = @import("../io/coalescer.zig");
const meta_cache_mod = @import("../io/meta_cache.zig");
const schema = @import("../core/schema.zig");
const metadata = @import("../core/parquet/metadata.zig");
const column_types = @import("../core/parquet/column_types.zig");
const scan = @import("../core/scan.zig");
const consumer = @import("../core/consumer.zig");
const system = @import("../core/system.zig");
const core_memory = @import("../core/memory.zig");
const filter_ast = @import("../core/filter/ast.zig");
const filter_prune = @import("../core/filter/prune.zig");
const membership = @import("../core/filter/membership.zig");
const nanprobe = @import("../core/filter/nanprobe.zig");
const expr_ast = @import("../core/expr/ast.zig");
const Diag = @import("../core/diag.zig").Diag;
const types = @import("types.zig");
const Context = types.Context;
const QueryArgs = types.QueryArgs;
const POOL_SIZE = types.POOL_SIZE;
const fetch = @import("s3_fetch.zig");
const S3Fetcher = fetch.S3Fetcher;
const FetchWindow = fetch.FetchWindow;
const FetchSpec = fetch.FetchSpec;
const S3Membership = fetch.S3Membership;
const ByteAccount = fetch.ByteAccount;
const PAR1 = fetch.PAR1;
const planRanges = fetch.planRanges;
const appendSplitFetch = fetch.appendSplitFetch;
const orderFilterFirst = fetch.orderFilterFirst;
const releaseChargedTail = fetch.releaseChargedTail;
const trimRetainedSuffix = fetch.trimRetainedSuffix;
const appendRgFetchRanges = fetch.appendRgFetchRanges;
const ampCap = fetch.ampCap;
const fetchMetaBatch = fetch.fetchMetaBatch;
const ensureHeadMagic = fetch.ensureHeadMagic;
const CompactRange = @import("s3_rebase.zig").CompactRange;
const rebaseFetchedOffsets = @import("s3_rebase.zig").rebaseFetchedOffsets;
const bindFilter = @import("projection.zig").bindFilter;

/// Local coalesce gap. There is no first-byte latency to trade for extra bytes, so only the few bytes of metadata
/// between adjacent column chunks are merged. S3 uses `coalescer.s3CoalesceGap` instead.
const COALESCE_GAP: u64 = 64 * 1024;

/// Zig's 16 MiB default makes short-lived worker creation expensive, but this is deliberately not tuned to the minimum:
/// a real fetch descends into BoringSSL and libc `getaddrinfo`/NSS, whose stack use nothing here bounds.
const READ_WORKER_STACK_SIZE: usize = 4 << 20;

/// Bounds threads, not just sockets: the process-wide `std.Io.Threaded` has `concurrent_limit = .unlimited`, and
/// `Io.Group.concurrent` spawns a fresh OS thread whenever every worker is busy — including one parked on a blocking
/// socket read — so pool permits alone bound sockets only. Both fetch sites start workers through `startWorkers`, so a
/// submission at the limit waits rather than failing the query; that matters because the metadata stage's workers can
/// still count as busy when the column stage starts. `deinit` joins every worker before the caller returns.
fn readExecutor(gpa: std.mem.Allocator) std.Io.Threaded {
    return std.Io.Threaded.init(gpa, .{
        .concurrent_limit = .limited(s3.S3_IN_FLIGHT_MAX),
        .stack_size = READ_WORKER_STACK_SIZE,
    });
}

/// S3 credentials from the environment, telling a missing region apart from missing keys.
pub fn credentialsFromEnv(env: std.process.Environ) error{ NoCredentials, NoRegion }!s3.Credentials {
    var creds = s3.Credentials.fromEnv(env) catch |err| {
        return if (err == error.NoRegion) error.NoRegion else error.NoCredentials;
    };
    // The Lambda binary pre-connects the regional endpoint before it knows the bucket. Path-style uses that
    // same host, so those sockets are the ones the query acquires. The CLI is not on Lambda and stays virtual-hosted.
    if (system.onLambda(env)) creds.path_style = true;
    return creds;
}

/// Remote store credentials for `url` (S3 or native Azure Blob).
pub fn credentialsFromEnvForUrl(
    arena: std.mem.Allocator,
    env: std.process.Environ,
    url: s3.Url,
) error{ NoCredentials, NoRegion, BadInputUrl, OutOfMemory }!s3.Credentials {
    var creds = s3.Credentials.fromEnvForUrl(arena, env, url) catch |err| switch (err) {
        error.NoRegion => return error.NoRegion,
        error.BadS3Url => return error.BadInputUrl,
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.NoCredentials,
    };
    if (!creds.isAzure() and system.onLambda(env)) creds.path_style = true;
    return creds;
}

// ============================================================
// Input opening — mmap for local, parallel range-fetch for s3
// ============================================================

pub const OpenedInputs = struct {
    gpa: std.mem.Allocator,
    inputs: []const scan.Input,
    metas: []schema.FileMetaData,
    snapshots: []const ?types.SourceSnapshot = &.{},
    footer_rtt_ns: u64 = 0,
    meta_ready: []bool,
    /// `QueryArgs.row_groups`, applied to each footer as it is parsed (`restrictRowGroups`).
    row_groups: ?[]const ?types.RowGroupRange = null,
    has_preparsed_meta: bool = false,
    /// Threads for the local footers' parse (`materializeMetas`): `QueryArgs.parallelism`, or 1 under
    /// `ZPQ_FOOTER_PARSE=serial` (path parity: the same footers parsed on one thread).
    footer_parallelism: usize = 0,
    /// The arenas footers parsed on several threads went into (`parallelMetas`): drawn from the query arena's own
    /// allocator, so charged where it is, and freed here with the mappings the footers borrow from. Null: footers
    /// parse on one thread, into the query arena.
    footer_arenas: ?*std.ArrayList(std.heap.ArenaAllocator) = null,
    /// Per-input mmap state — set for local files so we can munmap on
    /// deinit. Null for s3 inputs (their bytes live in the arena).
    mmaps: []const ?local_fs.Mapped,
    /// One s3 pool per bucket touched. Owned here when the caller's
    /// `Context.pool_registry` is null; borrowed otherwise.
    owned_pools: []*s3.Pool(POOL_SIZE),
    /// S3 sparse file buffers are gpa-owned because they must outlive the
    /// per-task scratch arenas used during parallel metadata fetch.
    s3_buffers: []const []u8,
    /// Bloom filter probing done while planning the S3 fetch.
    membership: membership.Stats = .{},
    /// `Context.exit_after`: the mappings go with the process (`local_fs.leaveForExit`).
    leave_mappings: bool = false,
    release_io: ?std.Io = null,
    /// Fetching S3 bytes into `s3_mapped` behind the scan's gates, when the query reads more than its window.
    s3_fetcher: ?*S3Fetcher = null,
    s3_mapped: []const []align(s3_window.page) u8 = &.{},
    /// High-water of retained footer suffixes plus in-flight footer responses, in bytes.
    footer_resident_peak: u64 = 0,

    /// `error.InputChanged` when a local input was truncated while it was mapped (`local_fs.Mapped.intact`): checked
    /// before an answer is returned or published.
    pub fn recordSources(self: OpenedInputs, observed: *types.ObservedSources, diag: ?*Diag) !void {
        for (self.inputs, self.snapshots) |file, maybe_snapshot| {
            const snapshot = maybe_snapshot orelse continue;
            const entry = try observed.snapshots.map.getOrPut(observed.arena, file.name);
            if (entry.found_existing) {
                if (!entry.value_ptr.same(snapshot)) {
                    Diag.setInput(diag, file.name, error.InputChanged);
                    return error.InputChanged;
                }
            } else {
                entry.key_ptr.* = try observed.arena.dupe(u8, file.name);
                entry.value_ptr.* = .{ .etag = try observed.arena.dupe(u8, snapshot.etag), .size = snapshot.size };
            }
        }
    }

    pub fn intact(self: *const OpenedInputs) error{InputChanged}!void {
        for (self.inputs, self.mmaps) |in, m_opt| if (m_opt) |m| try m.intact(in.name);
    }

    /// Every local input kept its descriptor (`local_fs.Mapped.fd`).
    pub fn descriptorsHeld(self: *const OpenedInputs) bool {
        for (self.mmaps) |m_opt| if (m_opt) |m| if (m.fd == null) return false;
        return true;
    }

    /// For a query's error path: zeros read past a cut parse as a corrupt page, which is the cut, not the file.
    pub fn whole(self: *const OpenedInputs) bool {
        self.intact() catch return false;
        return true;
    }

    pub fn deinit(self: *OpenedInputs) void {
        for (self.mmaps) |m_opt| if (m_opt) |m| {
            if (self.leave_mappings) {
                local_fs.leaveForExit(m);
            } else {
                if (self.release_io) |io| local_fs.releaseMappingPages(m.bytes, io);
                m.unmap();
            }
        };
        // Left for the exit with the mappings, except where leaks are checked: the arenas are heap, which a checking
        // allocator reports at exit (a query over several files, run to the process's end, printed three to five).
        if (self.footer_arenas) |kept| if (!self.leave_mappings or std.debug.runtime_safety) for (kept.items) |a| a.deinit();
        // Joined before its buffers go: a batch may still be landing in them.
        if (self.s3_fetcher) |f| f.stop();
        for (self.s3_mapped) |buf| s3_window.unmapBuffer(buf);
        for (self.s3_buffers) |buf| self.gpa.free(buf);
        for (self.owned_pools) |p| {
            p.deinit();
        }
    }
};

/// Probe the Bloom filters of the inputs whose footers were parsed from their mapped bytes (`materializeMetas`); S3
/// inputs were probed through the range fetcher while their fetch was planned.
pub fn loadLocalMembership(
    arena: std.mem.Allocator,
    opened: OpenedInputs,
    metas: []const schema.FileMetaData,
    filter: ?filter_ast.Filter,
    scan_all: bool,
    /// `nanprobe.Options.compressed`: false for the aggregate scan, which evaluates its filter column first.
    probe_compressed: bool,
) !membership.Stats {
    const f = filter orelse return .{};
    if (scan_all) return .{};
    var local_metas: std.ArrayList(schema.FileMetaData) = .empty;
    var local_bytes: std.ArrayList([]const u8) = .empty;
    for (opened.inputs, opened.meta_ready, metas) |in, ready, m| {
        if (ready) continue;
        // A copy of the footer shares its row groups, so what is recorded on its chunks lands in `metas`.
        try local_metas.append(arena, m);
        try local_bytes.append(arena, in.bytes);
    }
    if (local_metas.items.len == 0) return .{};
    const mapped: membership.MappedSource = .{ .files = local_bytes.items };
    const stats = try membership.load(arena, opened.gpa, f, local_metas.items, mapped.source(), .{});
    // Float chunks the bounds would skip but for an unknown NaN count: proven free of NaN from their values.
    _ = try nanprobe.load(opened.gpa, f, local_metas.items, mapped.source(), .{ .compressed = probe_compressed });
    return stats;
}

pub fn materializeMetas(
    arena: std.mem.Allocator,
    opened: OpenedInputs,
    diag: ?*Diag,
    prof: ?*profile.Thread,
) ![]const schema.FileMetaData {
    var metas = try arena.alloc(schema.FileMetaData, opened.inputs.len);
    // A row-group range is applied file by file as each parses, its refusal ordered among the files'.
    if (opened.row_groups == null and opened.footer_parallelism != 1 and parallelMetas(arena, opened, metas, prof))
        return metas;
    for (opened.inputs, 0..) |in, i| {
        if (opened.meta_ready[i]) {
            metas[i] = opened.metas[i];
            continue;
        }
        const span = profile.Span.begin(prof);
        defer span.end(.footer_parse, profile.args(.{ i, in.bytes.len }));
        metas[i] = scan.scan_footers.parseFooter(arena, in.bytes) catch |err| return footerError(diag, in.name, err);
        if (opened.row_groups) |ranges| try restrictRowGroups(arena, &metas[i], ranges[i], diag, in.name);
    }
    return metas;
}

/// Parse the local footers on several threads (`parseFooters`) into `metas`, so a cold file's faults on its two ends
/// wait beside the other files' instead of one file at a time. False, with nothing kept, when there are fewer than two
/// or any of them fails: the caller then parses them on one thread, so the error, the file it names, and what a
/// budget refuses are one thread's. Everything here draws on the allocator under the query arena (`arenaChild`), never
/// on the arena itself: workers sharing it stranded slack in it (181 footers under a charged budget: 110-170 MiB for
/// one thread's 72), and what the arena holds cannot be given back before the parse on one thread runs.
fn parallelMetas(
    arena: std.mem.Allocator,
    opened: OpenedInputs,
    metas: []schema.FileMetaData,
    prof: ?*profile.Thread,
) bool {
    const kept = opened.footer_arenas orelse return false;
    const child = arenaChild(arena) orelse return false;
    var n: usize = 0;
    for (opened.meta_ready) |ready| n += @intFromBool(!ready);
    if (n < 2) return false;
    var scratch: std.heap.ArenaAllocator = .init(child);
    var meta_arenas: []std.heap.ArenaAllocator = &.{};
    var keep = false;
    defer if (!keep) {
        for (meta_arenas) |a| a.deinit();
        scratch.deinit();
    };
    const s = scratch.allocator();
    const pending = s.alloc(scan.Input, n) catch return false;
    const slots = s.alloc(usize, n) catch return false;
    var k: usize = 0;
    for (opened.inputs, opened.meta_ready, 0..) |in, ready, i| {
        if (ready) continue;
        pending[k] = in;
        slots[k] = i;
        k += 1;
    }
    const profiler = if (prof) |p| p.profiler else null;
    const parsed = switch (scan.scan_footers.parseFooters(s, child, pending, opened.footer_parallelism, &meta_arenas, profiler) catch return false) {
        .ok => |ok| ok,
        .failed => return false,
    };
    kept.ensureUnusedCapacity(arena, meta_arenas.len + 1) catch return false;
    kept.appendAssumeCapacity(scratch);
    kept.appendSliceAssumeCapacity(meta_arenas);
    keep = true;
    for (opened.inputs, 0..) |_, i| if (opened.meta_ready[i]) {
        metas[i] = opened.metas[i];
    };
    for (slots, parsed) |i, m| metas[i] = m;
    return true;
}

/// The allocator under `arena` when it is a `std.heap.ArenaAllocator`, as every query arena is; else null.
fn arenaChild(arena: std.mem.Allocator) ?std.mem.Allocator {
    var probe: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
    if (arena.vtable != probe.allocator().vtable) return null;
    const outer: *std.heap.ArenaAllocator = @ptrCast(@alignCast(arena.ptr));
    return outer.child_allocator;
}

/// `QueryArgs.parallelism` for the footers' parse, or 1 under `ZPQ_FOOTER_PARSE=serial`.
fn footerParallelism(env: std.process.Environ, parallelism: usize) usize {
    if (comptime @import("builtin").os.tag == .windows) return parallelism;
    const v = env.getPosix("ZPQ_FOOTER_PARSE") orelse return parallelism;
    return if (std.mem.eql(u8, v, "serial")) 1 else parallelism;
}

/// A footer that did not parse, as the query reports it: named, and the file called invalid unless the failure is
/// memory's or a feature's, not the file's.
fn footerError(
    diag: ?*Diag,
    name: []const u8,
    err: anyerror,
) error{ EncryptedFile, ExternalColumnChunk, InvalidDecimalType, OutOfMemory, NotParquet } {
    Diag.setInput(diag, name, err);
    return switch (err) {
        error.EncryptedFile => error.EncryptedFile,
        error.ExternalColumnChunk => error.ExternalColumnChunk,
        error.InvalidDecimalType => error.InvalidDecimalType,
        // Memory, not the file: a valid footer that cannot be held is no reason to call the file invalid.
        error.OutOfMemory => error.OutOfMemory,
        else => error.NotParquet,
    };
}

/// Keep the row groups `range` resolves to in a footer (`RowGroupRange.resolve`), and the row count they hold. A range
/// past the footer's row groups is refused, naming the input, rather than clamped.
fn restrictRowGroups(
    arena: std.mem.Allocator,
    meta: *schema.FileMetaData,
    range: ?types.RowGroupRange,
    diag: ?*Diag,
    name: []const u8,
) !void {
    const all = meta.row_groups.items;
    const r = (range orelse return).resolve(all.len) orelse {
        Diag.setInput(diag, name, error.RowGroupOutOfRange);
        return error.RowGroupOutOfRange;
    };
    const kept = try arena.dupe(schema.RowGroup, all[r[0]..r[1]]);
    var rows: i64 = 0;
    for (kept) |rg| rows +|= rg.num_rows;
    meta.row_groups = .fromOwnedSlice(kept);
    meta.num_rows = rows;
}

pub fn fetchS3Schema(
    ctx: Context,
    path: []const u8,
    arena: std.mem.Allocator,
) !schema.FileMetaData {
    const url = try (s3.Url.parse(path) catch |err| {
        if (err == error.DamagedAzureSas) {
            Diag.setInput(ctx.diag, path, error.DamagedAzureSas);
            return error.DamagedAzureSas;
        }
        return error.BadInputUrl;
    }).decode(arena);
    const creds = try credentialsFromEnvForUrl(arena, ctx.env, url);

    const pool = try arena.create(s3.Pool(POOL_SIZE));
    try pool.init(ctx.gpa);
    defer pool.deinit();

    var read_exec = readExecutor(ctx.gpa);
    defer read_exec.deinit();
    var read_ctx = ctx;
    read_ctx.io = read_exec.io();

    var specs = [_]FetchSpec{.{ .url = url, .path = path }};
    var account: ByteAccount = .{ .limit = std.math.maxInt(u64) };
    try fetchMetaBatch(read_ctx, arena, creds, pool, &specs, null, &account);

    // fetchMetaBatch's parsed metadata borrows string bytes from the
    // gpa-owned footer_region (thrift readString borrows, never copies).
    // Re-parse from an arena-owned copy so the gpa buffers can be freed
    // here instead of leaking out of this one-shot helper.
    const sp = &specs[0];
    sp.releaseTail(ctx.gpa);
    const footer_len = sp.footer_region.len - 8;
    const footer_copy = try arena.dupe(u8, sp.footer_region[0..footer_len]);
    ctx.gpa.free(sp.footer_region);
    return metadata.openFooter(arena, footer_copy);
}

pub fn openInputs(
    ctx: Context,
    arena: std.mem.Allocator,
    args: QueryArgs,
    /// The S3 bytes the query may hold fetched at once (`s3FetchWindow`). Past it — or always, with `always` — S3
    /// inputs are fetched behind the consumer's row group gates instead of all up front.
    fetch_window: FetchWindow,
) !OpenedInputs {
    const paths = args.inputs;
    const prof = profile.threadOf(args.profiler, .main);
    if (args.profiler) |p| p.setFiles(paths);
    if (args.row_groups) |ranges| if (ranges.len != paths.len) return error.RowGroupOutOfRange;
    if (args.input_snapshots) |snapshots| if (snapshots.len != paths.len) return error.AlignedJoinSnapshotChanged;
    var inputs = try arena.alloc(scan.Input, paths.len);
    const metas = try arena.alloc(schema.FileMetaData, paths.len);
    const snapshots = try arena.alloc(?types.SourceSnapshot, paths.len);
    @memset(snapshots, null);
    const meta_ready = try arena.alloc(bool, paths.len);
    @memset(meta_ready, false);
    var mmaps = try arena.alloc(?local_fs.Mapped, paths.len);
    @memset(mmaps, null);
    // On success the returned `OpenedInputs` owns every local mapping (and its descriptor and SIGBUS slot);
    // until then, any failure — a later local open, remote open, or post-map arena allocation — unmaps them.
    errdefer for (mmaps) |m_opt| if (m_opt) |m| m.unmap();

    // First pass: classify and group s3 URLs by bucket so we can build
    // one pool per bucket (lambda's PersistentPool already does this;
    // CLI does it inline here).
    var s3_indices: std.ArrayList(usize) = .empty;
    var local_indices: std.ArrayList(usize) = .empty;
    for (paths, 0..) |p, i| {
        if (s3.isRemoteUrl(p)) {
            try s3_indices.append(arena, i);
        } else {
            try local_indices.append(arena, i);
        }
    }

    // Local: mmap each, slice into bytes.
    for (local_indices.items) |i| {
        const span = profile.Span.begin(prof);
        const m = local_fs.mapFile(paths[i]) catch |err| {
            Diag.setInput(args.diag, paths[i], err);
            return switch (err) {
                error.EmptyFile => error.EmptyFile,
                error.NameTooLong => error.PathTooLong,
                else => error.OpenFailed,
            };
        };
        mmaps[i] = m;
        inputs[i] = .{ .name = paths[i], .bytes = m.bytes, .logical_size = m.bytes.len };
        span.end(.open_file, profile.args(.{ i, m.bytes.len }));
    }

    // S3: gather per-bucket batches, one pool per bucket, fetch each
    // batch in parallel via Io.Group.
    var owned_pools: std.ArrayList(*s3.Pool(POOL_SIZE)) = .empty;
    // On success the returned `OpenedInputs` owns them; until then, every way out frees them.
    errdefer for (owned_pools.items) |p| p.deinit();
    var s3_buffers: std.ArrayList([]u8) = .empty;
    // Windowed fetches: the mapped file buffers, and the fetcher filling them (`io/s3_window.zig`).
    var s3_mapped: std.ArrayList([]align(s3_window.page) u8) = .empty;
    errdefer for (s3_mapped.items) |b| s3_window.unmapBuffer(b);
    var s3_fetcher: ?*S3Fetcher = null;
    var membership_stats: membership.Stats = .{};
    var footer_resident_peak: u64 = 0;
    const remote: RemoteInputs = .{
        .ctx = ctx,
        .arena = arena,
        .args = args,
        .fetch_window = fetch_window,
        .paths = paths,
        .prof = prof,
        .inputs = inputs,
        .metas = metas,
        .snapshots = snapshots,
        .meta_ready = meta_ready,
        .mmaps = mmaps,
        .s3_indices = s3_indices,
        .owned_pools = &owned_pools,
        .s3_buffers = &s3_buffers,
        .s3_mapped = &s3_mapped,
        .s3_fetcher = &s3_fetcher,
        .membership_stats = &membership_stats,
        .footer_resident_peak = &footer_resident_peak,
    };
    if (s3_indices.items.len > 0) if (try remote.open()) |opened| return opened;
    const footer_arenas = try arena.create(std.ArrayList(std.heap.ArenaAllocator));
    footer_arenas.* = .empty;

    return .{
        .gpa = ctx.gpa,
        .inputs = inputs,
        .metas = metas,
        .snapshots = snapshots,
        .meta_ready = meta_ready,
        .has_preparsed_meta = s3_indices.items.len > 0,
        .footer_parallelism = footerParallelism(ctx.env, args.parallelism),
        .footer_arenas = footer_arenas,
        .row_groups = args.row_groups,
        .mmaps = mmaps,
        .owned_pools = try owned_pools.toOwnedSlice(arena),
        .s3_buffers = try s3_buffers.toOwnedSlice(arena),
        .membership = membership_stats,
        .leave_mappings = ctx.exit_after,
        .release_io = ctx.worker_io,
        .s3_fetcher = s3_fetcher,
        .s3_mapped = try s3_mapped.toOwnedSlice(arena),
        .footer_resident_peak = footer_resident_peak,
    };
}

const RemoteInputs = struct {
    ctx: Context,
    arena: std.mem.Allocator,
    args: QueryArgs,
    fetch_window: FetchWindow,
    paths: []const []const u8,
    prof: ?*profile.Thread,
    inputs: []scan.Input,
    metas: []schema.FileMetaData,
    snapshots: []?types.SourceSnapshot,
    meta_ready: []bool,
    mmaps: []?local_fs.Mapped,
    s3_indices: std.ArrayList(usize),
    owned_pools: *std.ArrayList(*s3.Pool(POOL_SIZE)),
    s3_buffers: *std.ArrayList([]u8),
    s3_mapped: *std.ArrayList([]align(s3_window.page) u8),
    s3_fetcher: *?*S3Fetcher,
    membership_stats: *membership.Stats,
    footer_resident_peak: *u64,

    /// Footers with each column at the type all the query's inputs settle on: the query binds and prunes by it, and
    /// reads only what was planned here.
    const Settled = struct {
        /// The S3 inputs', in the order of their specs.
        remote: []schema.FileMetaData,
        /// Every input's, in the order given: what the scan decides by, so the fetch has to decide by it too.
        all: []schema.FileMetaData,
    };

    fn settledMetas(self: *const RemoteInputs, specs: []const FetchSpec) !Settled {
        const out = try self.arena.alloc(schema.FileMetaData, specs.len);
        for (specs, out) |sp, *m| m.* = sp.meta;
        if (self.paths.len < 2 and self.args.column_types.len == 0) return .{ .remote = out, .all = out };
        const all = try self.arena.alloc(schema.FileMetaData, self.paths.len);
        for (self.inputs, all, self.mmaps, 0..) |in, *m, mapped, i| if (mapped != null) {
            // A footer that does not parse is reported where the scan parses it: here it has no rows to plan for.
            m.* = scan.scan_footers.parseFooter(self.arena, in.bytes) catch empty: {
                var e = specs[0].meta;
                e.row_groups = .empty;
                e.num_rows = 0;
                break :empty e;
            };
            if (self.args.row_groups) |r| try restrictRowGroups(self.arena, m, r[i], self.args.diag, self.paths[i]);
        };
        for (self.s3_indices.items, out) |idx, m| all[idx] = m;
        const settled = try self.arena.dupe(schema.FileMetaData, try column_types.settleAs(self.arena, all, self.args.column_types));
        for (self.s3_indices.items, out) |idx, *m| m.* = settled[idx];
        return .{ .remote = out, .all = settled };
    }

    fn open(self: *const RemoteInputs) !?OpenedInputs {
        var windowed = false;

        // Parse and validate remote URLs, group by bucket/container + provider/account. The current rule:
        // all remote inputs share one target per call (matches lambda's existing constraint).
        var s3_urls = try self.arena.alloc(s3.Url, self.s3_indices.items.len);
        var bucket: []const u8 = undefined;
        for (self.s3_indices.items, 0..) |idx, k| {
            s3_urls[k] = try (s3.Url.parse(self.paths[idx]) catch |err| {
                if (err == error.DamagedAzureSas) {
                    Diag.setInput(self.args.diag orelse self.ctx.diag, self.paths[idx], error.DamagedAzureSas);
                    return error.DamagedAzureSas;
                }
                return error.BadInputUrl;
            }).decode(self.arena);
            if (k == 0) bucket = s3_urls[k].bucket;
            if (!s3_urls[k].sameTarget(s3_urls[0])) return error.CrossBucketNotSupported;
        }

        const creds = try credentialsFromEnvForUrl(self.arena, self.ctx.env, s3_urls[0]);

        var read_exec = readExecutor(self.ctx.gpa);
        defer read_exec.deinit();
        var read_ctx = self.ctx;
        read_ctx.io = read_exec.io();
        read_ctx.diag = self.args.diag orelse self.ctx.diag;

        // Resolve a pool — either persistent (Lambda) or freshly built
        // (CLI). Either way, after this we have a `*s3.Pool(POOL_SIZE)`
        // we can drive.
        const pool: *s3.Pool(POOL_SIZE) = if (self.ctx.pool_registry) |reg|
            try reg.ensure_for_bucket(reg.ctx, self.ctx.pool_gpa orelse self.ctx.gpa, creds, bucket)
        else blk: {
            const p = try self.arena.create(s3.Pool(POOL_SIZE));
            try p.init(self.ctx.gpa);
            errdefer p.deinit();
            try self.owned_pools.append(self.arena, p);
            break :blk p;
        };

        // Fetch metadata (tail + head + footer) for every s3 file in
        // parallel. After this the per-file meta is parsed and we know
        // total file size + tail_start.
        var specs = try self.arena.alloc(FetchSpec, s3_urls.len);
        for (s3_urls, 0..) |u, k| specs[k] = .{
            .url = u,
            .path = self.paths[self.s3_indices.items[k]],
            .file_index = self.s3_indices.items[k],
            .footer_only = self.fetch_window.footer_only,
            .retain_binder_tail = self.fetch_window.binder_tail_bytes != null,
            .footer_probe = self.fetch_window.footer_probe,
            .pin_generation = self.args.pin_input_generation or self.args.input_snapshots != null,
        };
        if (self.args.source_snapshots) |planned| for (specs) |*sp| {
            const path = self.paths[sp.file_index];
            const snapshot = planned.get(path) orelse {
                Diag.setInput(self.args.diag, path, error.InputChanged);
                return error.InputChanged;
            };
            if (snapshot.etag.len > 0) sp.planned_snapshot = snapshot;
        };
        if (self.args.input_snapshots == null) if (self.args.remote_read_policies) |policies| {
            for (specs) |*sp| {
                sp.read_policy = policies.get(self.paths[sp.file_index]);
                if (sp.omitsIfMatch()) sp.pin_generation = true;
            }
        };
        if (self.args.input_snapshots) |expected| for (self.s3_indices.items, specs) |idx, *sp| {
            const snapshot = expected[idx] orelse return error.AlignedJoinSnapshotChanged;
            if (snapshot.etag.len == 0 or std.mem.startsWith(u8, snapshot.etag, "W/")) return error.JoinBuildNoSnapshot;
            for (snapshot.etag) |c| if (std.ascii.isControl(c) or c == '"') return error.JoinBuildNoSnapshot;
            sp.if_match = try std.fmt.allocPrint(self.arena, "\"{s}\"", .{snapshot.etag});
        };
        // Retained suffixes and in-flight footer bodies share one budget, capped by the caller's max memory.
        var account: ByteAccount = .{
            .limit = @min(s3_window.windowFor(self.args.max_memory), @as(u64, self.args.max_memory)),
        };
        if (self.args.remote_footers) |footers| {
            if (self.args.input_snapshots == null and self.args.source_snapshots == null) for (specs) |*sp| {
                if (sp.omitsIfMatch()) continue;
                const entry = footers.get(self.paths[sp.file_index]) orelse continue;
                if (!sp.reuseFooter(entry.snapshot, entry.rtt_ns)) continue;
                if (!self.fetch_window.footer_only and account.tryAdd(entry.tail.len)) {
                    sp.tail = entry.tail;
                    sp.tail_start = sp.total_size - entry.tail.len;
                }
                sp.meta = entry.meta;
                // Range planning rewrites chunks in place. The binder's copy is shared across builds and retries.
                sp.meta.row_groups = try entry.meta.row_groups.clone(self.arena);
                for (sp.meta.row_groups.items) |*rg| rg.columns = try rg.columns.clone(self.arena);
            };
        }
        const batch_span = profile.Span.begin(self.prof);
        fetchMetaBatch(read_ctx, self.arena, creds, pool, specs, self.args.profiler, &account) catch |err| {
            for (specs) |*sp| {
                sp.releaseTail(self.ctx.gpa);
                if (sp.file_buf.len > 0) self.ctx.gpa.free(sp.file_buf);
                if (sp.footer_region.len > 0) self.ctx.gpa.free(sp.footer_region);
            }
            return err;
        };
        batch_span.end(.footer_batch, profile.args(.{specs.len}));
        self.footer_resident_peak.* = account.peak.load(.monotonic);
        var specs_returned = false;
        errdefer if (!specs_returned) {
            for (specs) |*sp| {
                sp.releaseTail(self.ctx.gpa);
                // A windowed buffer is mapped, and unmapped with `s3_mapped`.
                if (sp.file_buf.len > 0 and !windowed) self.ctx.gpa.free(sp.file_buf);
                if (sp.footer_region.len > 0) self.ctx.gpa.free(sp.footer_region);
            }
            for (self.s3_buffers.items) |b| self.ctx.gpa.free(b);
        };

        // A worker's row groups, before anything plans or fetches from the footers.
        var seen: types.SourceSnapshots = .empty;
        for (self.s3_indices.items, specs) |idx, *sp| {
            const etag = sp.etag;
            var snapshot: types.SourceSnapshot = .{ .etag = etag, .size = sp.total_size };
            if (sp.pin_generation and sp.if_match == null and etag.len > 0 and !std.mem.startsWith(u8, etag, "W/"))
                sp.if_match = try std.fmt.allocPrint(self.arena, "\"{s}\"", .{etag});
            if (!sp.reused_footer and sp.omitsIfMatch()) if (self.args.remote_footers) |footers| {
                if (footers.get(self.paths[idx])) |entry| {
                    if (sp.if_match == null or !s3.sameEtag(entry.snapshot.etag, etag) or entry.snapshot.size != sp.total_size) {
                        Diag.setInput(self.args.diag, self.paths[idx], error.AlignedJoinSnapshotChanged);
                        return error.AlignedJoinSnapshotChanged;
                    }
                }
            };
            if (self.args.input_snapshots) |expected| {
                const want = expected[idx] orelse return error.AlignedJoinSnapshotChanged;
                if (etag.len == 0 or !s3.sameEtag(want.etag, etag) or want.size != sp.total_size) {
                    Diag.setInput(self.args.diag, self.paths[idx], error.AlignedJoinSnapshotChanged);
                    return error.AlignedJoinSnapshotChanged;
                }
                snapshot = want;
            }
            if (sp.planned_snapshot) |want| {
                if (etag.len == 0 or !s3.sameEtag(want.etag, etag) or want.size != sp.total_size) {
                    Diag.setInput(self.args.diag, self.paths[idx], error.InputChanged);
                    return error.InputChanged;
                }
                snapshot = want;
            }
            // A repeated key is still one object, even when arguments or glob expansions name it twice.
            if (specs.len > 1) {
                const entry = try seen.getOrPut(self.arena, sp.url.key);
                if (entry.found_existing) {
                    const prior = entry.value_ptr.*;
                    if ((prior.etag.len != 0 or snapshot.etag.len != 0) and
                        (!s3.sameEtag(prior.etag, snapshot.etag) or prior.size != snapshot.size))
                    {
                        Diag.setInput(read_ctx.diag, self.paths[idx], error.InputChanged);
                        return error.InputChanged;
                    }
                } else entry.value_ptr.* = snapshot;
            }
            self.snapshots[idx] = snapshot;
        }
        if (self.args.row_groups) |ranges| for (self.s3_indices.items, specs) |idx, *sp| {
            try restrictRowGroups(self.arena, &sp.meta, ranges[idx], self.args.diag, self.paths[idx]);
        };
        const settled = try self.settledMetas(specs);
        const metas_for_plan = settled.remote;
        // Fetch planning binds the same virtual columns as the scan, without changing cached raw footers.
        if (self.args.join) |j| {
            for (metas_for_plan) |*m| try j.extend(self.arena, m);
            if (settled.all.ptr != metas_for_plan.ptr) for (settled.all) |*m| try j.extend(self.arena, m);
        }

        // Bloom filters first: what they prove lands on the footers' chunks, so the plan below and the scan workers
        // after it prune the same row groups.
        if (!self.fetch_window.footer_only and !self.args.scan_all) {
            const bound = try self.args.bound(self.arena, &metas_for_plan[0]);
            const filter = if (bound) |query| query.filter() else if (self.args.filter) |fs|
                (if (fs.len > 0) try bindFilter(self.arena, fs, &metas_for_plan[0], self.args) else null)
            else
                null;
            if (filter) |f| {
                // Bloom holds its own copies of what it probes. Cap them at the bytes the query can keep, not at the
                // fetch window's 64 MiB floor when that floor is above `--max-memory`.
                var src: S3Membership = .init(read_ctx, creds, pool, specs, @min(self.fetch_window.limit, account.limit));
                src.profiler = self.args.profiler;
                self.membership_stats.* = try membership.load(self.arena, self.ctx.gpa, f, metas_for_plan, src.source(), .{});
                // Reads only the float chunks it probes, never the row group's other columns.
                _ = try nanprobe.load(self.ctx.gpa, f, metas_for_plan, src.source(), .{ .batch_bytes = @min(self.fetch_window.limit, account.limit) });
            }
        }

        // Bound frontend requests share their binding with fetch planning and execution.
        const plan_span = profile.Span.begin(self.prof);
        var n_ranges: usize = 0;
        var n_merged: usize = 0;
        var n_rgs: usize = 0;
        var n_rgs_pruned: usize = 0;
        const plan = try planRanges(self.arena, self.args, settled.all);
        // Bloom has already copied what it needed. Keep only suffix bytes a planned range still overlaps.
        for (specs) |*sp| trimRetainedSuffix(self.ctx.gpa, sp, plan, &account);

        // Per file: stat-prune RGs and collect raw byte ranges for every
        // (surviving RG) × (needed col). One planner then chooses the spans
        // for the whole dispatch. Coalescing matters
        // because column chunks in a parquet RG are written back-to-
        // back; fetching them as separate GETs spends most of the wall
        // in HTTP round-trip overhead even though the bytes are
        // physically adjacent.
        //
        // S3 inputs do NOT materialize a total_size-sized dense buffer.
        // Instead, merged source ranges are packed into a compact buffer
        // and the parsed metadata offsets are rebased to that layout.
        // Over a window's worth of bytes, an aggregate fetches as its workers go (`io/s3_window.zig`): each row group's
        // chunks get their own page-aligned stretch of the buffer, filled ahead of the workers and given back behind
        // them. Under it (and off Linux), everything is fetched before the scan starts.
        // Every file's original chunks, then one plan for the up-front dispatch. The wave target counts ranges in
        // every file. Merges stay inside a file. `need` is the bytes that plan would hold; past the window, each
        // file is planned again under the window cap and admitted a row group at a time.
        const saved = try self.arena.alloc(SavedRanges, specs.len);
        var all_pieces: std.ArrayList(coalescer.Piece) = .empty;
        var selected_all: u64 = 0;
        for (specs, saved, 0..) |*sp, *sv, fi| {
            var ranges: std.ArrayList(coalescer.Range) = .empty;
            const rg_first = try self.arena.alloc(usize, sp.meta.row_groups.items.len + 1);
            for (sp.meta.row_groups.items, 0..) |*rg, ri| {
                rg_first[ri] = ranges.items.len;
                const cols = plan.rowGroupColumns(sp.file_index, ri) orelse continue;
                const carry = plan.carriedFilters(sp.file_index, ri);
                try appendRgFetchRanges(self.arena, &ranges, rg, cols, carry, sp.total_size);
            }
            rg_first[sp.meta.row_groups.items.len] = ranges.items.len;
            const gap_cap = coalescer.s3CoalesceGap(sp.rtt_ns, s3.connectionBytesPerS(self.ctx.env));
            var selected: u64 = 0;
            var g: usize = 0;
            for (ranges.items, 0..) |r, ri| {
                while (g + 1 < rg_first.len and rg_first[g + 1] <= ri) g += 1;
                selected +|= r.len();
                const group: u32 = @intCast(g);
                try all_pieces.append(self.arena, .{
                    .object = @intCast(fi),
                    .group = group,
                    .start = r.start,
                    .end = r.end,
                    .gap_cap = gap_cap,
                });
            }
            sv.* = .{ .ranges = ranges.items, .rg_first = rg_first, .gap_cap = gap_cap, .selected = selected };
            selected_all +|= selected;
        }
        const upfront = try coalescer.coalesceDispatch(
            self.arena,
            all_pieces.items,
            s3.inFlight(self.ctx.env),
            ampCap(selected_all, self.fetch_window.limit),
            null,
        );
        if (s3_window.supported) {
            var need: u64 = 0;
            for (upfront) |s| need += s.len();
            windowed = need > self.fetch_window.limit or (self.fetch_window.always and need > 0);
        }
        if (self.fetch_window.footer_only) {
            const opened = try self.metadataOnly(specs, windowed, &account);
            specs_returned = true;
            return opened;
        }
        var win_order: std.ArrayList(*s3_window.RowGroup) = .empty;
        const win_files = try self.arena.alloc(s3_window.File, specs.len);

        var fetch_jobs: std.ArrayList(s3.FetchJob) = .empty;
        var span_at: usize = 0;
        var file_plan: RemoteFilePlan = .{
            .builder = self,
            .plan = plan,
            .windowed = windowed,
            .account = &account,
            .fetch_jobs = &fetch_jobs,
            .win_order = &win_order,
            .n_ranges = &n_ranges,
            .n_merged = &n_merged,
            .n_rgs = &n_rgs,
            .n_rgs_pruned = &n_rgs_pruned,
        };
        for (specs, win_files, saved, 0..) |*sp, *wf, sv, fi| {
            const obj: u32 = @intCast(fi);
            const span_lo = span_at;
            while (span_at < upfront.len and upfront[span_at].object == obj) span_at += 1;
            const file_spans = upfront[span_lo..span_at];
            try file_plan.run(sp, wf, sv, file_spans);
        }
        if (windowed) {
            const f = try self.arena.create(S3Fetcher);
            f.* = .{
                .window = .{
                    .gpa = self.ctx.gpa,
                    .order = win_order.items,
                    .limit = self.fetch_window.limit,
                    .batch = @max(1, self.fetch_window.limit / 4),
                    // Only a reader that may stop early (`always`: a print with a limit) fetches its first rows first.
                    .slow_start = self.fetch_window.always,
                    .diag = read_ctx.diag,
                },
                .pool = pool,
                .creds = creds,
                .workers = s3.inFlight(self.ctx.env),
                .profiler = self.args.profiler,
                .executor = readExecutor,
                .lookahead = !self.fetch_window.always and specs.len >= s3.inFlight(self.ctx.env) and
                    self.ctx.meta_cache == null and self.ctx.worker_io == null and !system.onLambda(self.ctx.env),
                .wave = .{ .cap = .init(s3.firstWaveCap(self.ctx.env)), .full = s3.inFlight(self.ctx.env) },
            };
            self.s3_fetcher.* = f;
        }

        if (plan_span.t != null) {
            var fetch_bytes: u64 = 0;
            for (fetch_jobs.items) |j| fetch_bytes += j.target.len;
            for (win_order.items) |rg| fetch_bytes += rg.bytes;
            plan_span.end(.plan_ranges, profile.args(.{
                n_ranges, n_merged, fetch_jobs.items.len, fetch_bytes, n_rgs, n_rgs_pruned,
            }));
        }

        // Parallel fetch all the column-chunk ranges across all files.
        // s3.fetchJobs handles the Io.Group fan-out + per-job pool
        // acquire/release.
        if (fetch_jobs.items.len > 0) {
            const fetch_span = profile.Span.begin(self.prof);
            // This call is the query's data wave. Footer and Bloom fetches do not share it.
            var data_wave: s3.DataWave = .{ .cap = .init(s3.firstWaveCap(self.ctx.env)), .full = s3.inFlight(self.ctx.env) };
            const fetched = try s3.fetchJobs(
                read_ctx.io,
                pool,
                self.ctx.gpa,
                self.arena,
                creds,
                fetch_jobs.items,
                s3.inFlight(self.ctx.env),
                self.args.profiler,
                &data_wave,
                read_ctx.diag,
            );
            fetch_span.end(.fetch, profile.args(.{ fetch_jobs.items.len, fetched }));
            for (fetch_jobs.items) |j| try ensureHeadMagic(j.range.start, j.target);
        }

        // Build scan.Inputs. bytes is the compact per-file buffer with
        // all needed chunks materialized and metadata already rebased.
        for (self.s3_indices.items, 0..) |orig_idx, k| {
            self.inputs[orig_idx] = .{
                .name = self.paths[orig_idx],
                .bytes = specs[k].file_buf,
                .logical_size = specs[k].total_size,
                .gate = if (self.s3_fetcher.* != null) win_files[k].gate() else null,
            };
            // Ownership of these gpa buffers moves into `s3_buffers`. Clear the spec so the error path, which frees
            // both lists, cannot free one twice.
            if (@import("builtin").is_test) if (test_arm_s3_buffer_fail) |fa| {
                if (self.s3_buffers.items.len > 0 and self.s3_buffers.items.len == self.s3_buffers.capacity)
                    fa.fail_index = fa.alloc_index;
            };
            if (specs[k].file_buf.len > 0 and self.s3_fetcher.* == null) {
                try self.s3_buffers.append(self.arena, specs[k].file_buf);
                specs[k].file_buf = &.{};
            }
            if (specs[k].footer_region.len > 0) {
                try self.s3_buffers.append(self.arena, specs[k].footer_region);
                specs[k].footer_region = &.{};
            }
            self.metas[orig_idx] = specs[k].meta;
            self.meta_ready[orig_idx] = true;
        }
        specs_returned = true;
        if (self.s3_fetcher.*) |f| try f.start();

        return null;
    }

    fn metadataOnly(
        self: *const RemoteInputs,
        specs: []FetchSpec,
        windowed: bool,
        account: *ByteAccount,
    ) !OpenedInputs {
        var footer_rtt_ns: u64 = 0;
        for (specs, 0..) |*sp, k| {
            const idx = self.s3_indices.items[k];
            self.inputs[idx] = .{
                .name = self.paths[idx],
                .bytes = &.{},
                .logical_size = sp.total_size,
                .gate = if (windowed) metadataGate() else null,
            };
            // Use the fastest sample from the binder batch so a slow first response does not widen the gaps.
            if (sp.rtt_ns != 0 and (footer_rtt_ns == 0 or sp.rtt_ns < footer_rtt_ns)) footer_rtt_ns = sp.rtt_ns;
            // Parsed from an arena copy and restricted to its row groups already, so both responses can go.
            self.metas[idx] = sp.meta;
            self.meta_ready[idx] = true;
            if (self.fetch_window.binder_tail_bytes) |used| {
                // Leave room for the later fetch and scan, and bound the arena across all batches and retries.
                const limit = @min(account.limit, self.args.max_memory / 4);
                if (sp.if_match != null and !sp.omitsIfMatch() and sp.tail.len > 0 and sp.tail.len <= limit -| used.*) {
                    self.inputs[idx].bytes = try self.arena.dupe(u8, sp.tail);
                    used.* += sp.tail.len;
                }
            }
            releaseChargedTail(sp, self.ctx.gpa, account);
            self.ctx.gpa.free(sp.footer_region);
            sp.footer_region = &.{};
        }
        return .{
            .gpa = self.ctx.gpa,
            .inputs = self.inputs,
            .metas = self.metas,
            .snapshots = self.snapshots,
            .footer_rtt_ns = footer_rtt_ns,
            .meta_ready = self.meta_ready,
            .has_preparsed_meta = true,
            .mmaps = self.mmaps,
            .owned_pools = self.owned_pools.items,
            .s3_buffers = &.{},
            .leave_mappings = self.ctx.exit_after,
            .release_io = self.ctx.worker_io,
            .footer_resident_peak = self.footer_resident_peak.*,
        };
    }
};

const SavedRanges = struct {
    ranges: []const coalescer.Range,
    rg_first: []usize,
    gap_cap: u64,
    selected: u64,
};

const RemoteFilePlan = struct {
    builder: *const RemoteInputs,
    plan: fetch.RangePlan,
    windowed: bool,
    account: *ByteAccount,
    fetch_jobs: *std.ArrayList(s3.FetchJob),
    win_order: *std.ArrayList(*s3_window.RowGroup),
    n_ranges: *usize,
    n_merged: *usize,
    n_rgs: *usize,
    n_rgs_pruned: *usize,

    fn run(
        self: *RemoteFilePlan,
        sp: *FetchSpec,
        wf: *s3_window.File,
        sv: SavedRanges,
        file_spans: []const coalescer.PlannedSpan,
    ) !void {
        // The tail serves the footer parse and the copies below. A windowed copy is applied when the row group
        // is admitted, so that tail stays until the fetcher stops; every other way out frees it here.
        var keep_tail = false;
        defer if (!keep_tail) releaseChargedTail(sp, self.builder.ctx.gpa, self.account);
        const meta = &sp.meta;
        sp.rg_columns = try self.builder.arena.alloc(?[]const bool, meta.row_groups.items.len);
        wf.* = .{ .rgs = try self.builder.arena.alloc(?*s3_window.RowGroup, meta.row_groups.items.len) };
        @memset(wf.rgs, null);

        // Each row group's ranges, `ranges[rg_first[rg]..rg_first[rg + 1]]`.
        var ranges: std.ArrayList(coalescer.Range) = .empty;
        var filter_ranges: std.ArrayList(coalescer.Range) = .empty;
        const rg_first = try self.builder.arena.alloc(usize, meta.row_groups.items.len + 1);
        for (meta.row_groups.items, sp.rg_columns, 0..) |*rg, *rg_cols, ri| {
            rg_first[ri] = ranges.items.len;
            rg_cols.* = self.plan.rowGroupColumns(sp.file_index, ri);
            self.n_rgs.* += 1;
            const cols = rg_cols.* orelse {
                self.n_rgs_pruned.* += 1;
                continue;
            };
            // EVERY needed chunk goes into the range list — including ones inside the prefetched tail — so the
            // compact buffer covers it and offset rebasing can find it. Bytes at or past tail_start are
            // satisfied by copying from the tail below (no re-fetch); only the sub-tail_start portion becomes
            // a fetch job.
            const carry = self.plan.carriedFilters(sp.file_index, ri);
            try appendRgFetchRanges(self.builder.arena, &ranges, rg, cols, carry, sp.total_size);
            for (cols, 0..) |needed, ci| {
                if (!needed or !self.plan.isFilterCol(ci)) continue;
                const cm = rg.columnMeta(ci) orelse continue;
                const start: u64 = if (cm.dictionary_page_offset) |dp| @intCast(dp) else @intCast(cm.data_page_offset);
                const len: u64 = @intCast(cm.total_compressed_size);
                try filter_ranges.append(self.builder.arena, .{ .start = start, .end = start + len });
            }
        }
        rg_first[meta.row_groups.items.len] = ranges.items.len;

        if (ranges.items.len == 0) {
            sp.file_buf = &.{};
            return;
        }
        // Up front, `upfront` is the one plan for every file: the wave target counted all of them, and each
        // span stays inside its file. A windowed file is planned on its own under the window cap, one row group
        // to a buffer. That charge is what admission adds. Nothing merges again at dispatch.
        var compact: std.ArrayList(CompactRange) = .empty;
        var compact_len: usize = 0;
        const page = std.heap.pageSize();
        // Per row group, `compact.items[rg_compact[rg]..rg_compact[rg + 1]]` (windowed only).
        const rg_compact = try self.builder.arena.alloc(usize, meta.row_groups.items.len + 1);
        var window_plan: []const coalescer.PlannedSpan = &.{};
        if (self.windowed) {
            var pieces: std.ArrayList(coalescer.Piece) = .empty;
            var g: usize = 0;
            for (sv.ranges, 0..) |r, ri| {
                while (g + 1 < sv.rg_first.len and sv.rg_first[g + 1] <= ri) g += 1;
                try pieces.append(self.builder.arena, .{
                    .object = 0,
                    .group = @intCast(g),
                    .start = r.start,
                    .end = r.end,
                    .gap_cap = sv.gap_cap,
                });
            }
            window_plan = try coalescer.coalesceDispatch(
                self.builder.arena,
                pieces.items,
                s3.inFlight(self.builder.ctx.env),
                sv.selected *| 2,
                self.builder.fetch_window.limit,
            );
            self.n_ranges.* += sv.ranges.len;
            self.n_merged.* += window_plan.len;
        } else {
            self.n_ranges.* += sv.ranges.len;
            self.n_merged.* += file_spans.len;
            for (file_spans) |s| {
                if (s.end < s.start or s.end > sp.total_size) return error.BadResponse;
                try compact.append(self.builder.arena, .{ .start = s.start, .end = s.end, .dst_start = compact_len });
                compact_len += @intCast(s.len());
            }
        }
        if (self.windowed) {
            const nrg = meta.row_groups.items.len;
            const bucket_n = try self.builder.arena.alloc(usize, nrg);
            @memset(bucket_n, 0);
            for (window_plan) |s| bucket_n[s.group] += 1;
            const start_ix = try self.builder.arena.alloc(usize, nrg);
            var acc: usize = 0;
            for (bucket_n, start_ix) |bn, *slot| {
                slot.* = acc;
                acc += bn;
            }
            const cursor = try self.builder.arena.alloc(usize, nrg);
            @memcpy(cursor, start_ix);
            const order = try self.builder.arena.alloc(usize, window_plan.len);
            for (window_plan, 0..) |s, i| {
                order[cursor[s.group]] = i;
                cursor[s.group] += 1;
            }
            for (0..nrg + 1) |ri| {
                rg_compact[ri] = compact.items.len;
                if (ri == nrg) break;
                if (bucket_n[ri] == 0) continue;
                compact_len = std.mem.alignForward(usize, compact_len, page);
                for (order[start_ix[ri] .. start_ix[ri] + bucket_n[ri]]) |si| {
                    const s = window_plan[si];
                    if (s.end < s.start or s.end > sp.total_size) return error.BadResponse;
                    try compact.append(self.builder.arena, .{ .start = s.start, .end = s.end, .dst_start = compact_len });
                    compact_len += @intCast(s.len());
                }
            }
        }
        sp.compact_ranges = compact.items;
        if (self.windowed) {
            const buf = try s3_window.mapBuffer(compact_len);
            errdefer s3_window.unmapBuffer(buf);
            try self.builder.s3_mapped.append(self.builder.arena, buf);
            sp.file_buf = buf[0..compact_len];
        } else sp.file_buf = try self.builder.ctx.gpa.alloc(u8, compact_len);
        try rebaseFetchedOffsets(
            &sp.meta,
            self.plan.columns(),
            sp.compact_ranges,
            sp.rg_columns,
            if (self.windowed) rg_compact else null,
        );

        const file_jobs_from = self.fetch_jobs.items.len;
        for (0..meta.row_groups.items.len) |ri| {
            if (!self.windowed and ri > 0) break;
            const span = if (self.windowed) sp.compact_ranges[rg_compact[ri]..rg_compact[ri + 1]] else sp.compact_ranges;
            if (span.len == 0) continue;
            var rg_jobs: std.ArrayList(s3.FetchJob) = .empty;
            var copies: std.ArrayList(s3_window.Copied) = .empty;
            var job_bytes: u64 = 0;
            var copy_bytes: u64 = 0;
            for (span) |r| {
                const source_len: usize = @intCast(r.end - r.start);
                const dst = sp.file_buf[r.dst_start .. r.dst_start + source_len];

                const fetch_end = @min(r.end, sp.tail_start);
                if (r.start < fetch_end) {
                    const list = if (self.windowed) &rg_jobs else self.fetch_jobs;
                    const before = list.items.len;
                    try appendSplitFetch(list, self.builder.arena, sp.url.bucket, sp.url.key, r.start, fetch_end, dst[0..@intCast(fetch_end - r.start)]);
                    for (list.items[before..]) |*j| {
                        job_bytes += j.target.len;
                        j.pin = sp.readPin();
                    }
                }

                if (r.end > sp.tail_start) {
                    const tail_copy_start = @max(r.start, sp.tail_start);
                    const dst_off: usize = @intCast(tail_copy_start - r.start);
                    const tail_off: usize = @intCast(tail_copy_start - sp.tail_start);
                    const copy_len: usize = @intCast(r.end - tail_copy_start);
                    if (tail_off + copy_len > sp.tail.len) return error.BadResponse;
                    const src = sp.tail[tail_off .. tail_off + copy_len];
                    if (self.windowed) {
                        try copies.append(self.builder.arena, .{ .dst = dst[dst_off .. dst_off + copy_len], .src = src });
                        copy_bytes += copy_len;
                    } else @memcpy(dst[dst_off .. dst_off + copy_len], src);
                }
            }
            if (copies.items.len > 0) keep_tail = true;
            if (self.windowed) try orderFilterFirst(self.builder.arena, rg_jobs.items, filter_ranges.items);
            const rg_bytes = job_bytes + copy_bytes;
            if (!self.windowed or rg_bytes == 0) continue;
            // The row group's pages: from its page-aligned start to the next row group's.
            const seg_start = span[0].dst_start;
            const last = span[span.len - 1];
            const seg_end = @min(
                std.mem.alignForward(usize, last.dst_start + @as(usize, @intCast(last.end - last.start)), page),
                self.builder.s3_mapped.items[self.builder.s3_mapped.items.len - 1].len,
            );
            const wrg = try self.builder.arena.create(s3_window.RowGroup);
            wrg.* = .{
                .jobs = rg_jobs.items,
                .copied = copies.items,
                .bytes = rg_bytes,
                .gap = coalescer.s3CoalesceGap(sp.rtt_ns, s3.connectionBytesPerS(self.builder.ctx.env)),
                .seg = @alignCast(self.builder.s3_mapped.items[self.builder.s3_mapped.items.len - 1][seg_start..seg_end]),
            };
            wf.rgs[ri] = wrg;
            try self.win_order.append(self.builder.arena, wrg);
        }
        if (keep_tail) {
            if (!sp.reused_footer) self.builder.s3_buffers.append(self.builder.arena, @constCast(sp.tail)) catch |err| {
                keep_tail = false;
                return err;
            };
            sp.tail = &.{};
        }
        if (!self.windowed) try orderFilterFirst(self.builder.arena, self.fetch_jobs.items[file_jobs_from..], filter_ranges.items);
    }
};

pub fn hasGatedInputs(inputs: []const scan.Input) bool {
    for (inputs) |in| if (in.gate != null) return true;
    return false;
}

pub fn metadataGate() scan.RowGroupGate {
    const Gate = struct {
        var marker: u8 = 0;
        fn wait(_: *anyopaque, _: usize) anyerror!void {
            return error.MetadataOnly;
        }
        fn done(_: *anyopaque, _: usize, _: usize) void {
            unreachable;
        }
    };
    return .{ .ctx = &Gate.marker, .wait = Gate.wait, .done = Gate.done };
}

/// How the scan reads this query's local files: `policy`'s choice, given how much of them the page cache holds.
/// The mapping when there are none, or when any input is remote (the S3 path plans its own reads).
pub fn allLocal(opened: OpenedInputs) bool {
    if (opened.mmaps.len == 0) return false;
    for (opened.mmaps) |m| if (m == null) return false;
    return true;
}

/// Residency of the bytes the query will read, each file weighted by its planned pages. A failed mincore counts
/// that file's pages as not cached. No plan is share 0, so it does not take the cached mapping.
pub fn plannedResidency(gpa: std.mem.Allocator, opened: OpenedInputs, plan: ?LocalPlan) f64 {
    const lp = plan orelse return 0;
    var weight: local_reader.Weight = .{};
    for (lp.files, opened.mmaps) |per_rg, m_opt| {
        const m = m_opt orelse continue;
        var list: std.ArrayList(local_reader.Range) = .empty;
        defer list.deinit(gpa);
        for (per_rg) |rs_opt| {
            const rs = rs_opt orelse continue;
            list.appendSlice(gpa, rs) catch return 0;
        }
        if (list.items.len == 0) continue;
        weight.add(local_reader.sampleRanges(gpa, m.bytes, m.fd, list.items));
    }
    return weight.share();
}

/// Per local input, per row group, the byte ranges the scan reads (null when pruned): needed chunks and their page
/// indexes. What the reader reads, and what `auto` weighs against the files' size.
pub const LocalPlan = struct {
    files: []const []const ?[]local_reader.Range,
    planned: u64,
    total: u64,
    /// The most one row group reads: the reader holds a row group's planned bytes whole.
    largest: u64 = 0,
    /// False when some byte a write would copy cannot be planned exactly: the query reads through the mapping.
    exact: bool = true,

    pub fn coverage(self: LocalPlan) f64 {
        if (self.total == 0) return 0;
        return @min(1.0, @as(f64, @floatFromInt(self.planned)) / @as(f64, @floatFromInt(self.total)));
    }
};

pub fn planLocalReads(
    arena: std.mem.Allocator,
    args: QueryArgs,
    opened: OpenedInputs,
    metas: []const schema.FileMetaData,
) !LocalPlan {
    const plan = try planRanges(arena, args, metas);
    const files = try arena.alloc([]const ?[]local_reader.Range, metas.len);
    var planned: u64 = 0;
    var total: u64 = 0;
    var largest: u64 = 0;
    var exact = true;
    for (files, metas, opened.mmaps, 0..) |*file, *meta, m_opt, fi| {
        const file_size: u64 = if (m_opt) |m| m.bytes.len else 0;
        total += file_size;
        const per_rg = try arena.alloc(?[]local_reader.Range, meta.row_groups.items.len);
        for (meta.row_groups.items, per_rg, 0..) |*rg, *rgs, ri| {
            const cols = plan.rowGroupColumns(fi, ri) orelse {
                rgs.* = null;
                continue;
            };
            var rs: std.ArrayList(local_reader.Range) = .empty;
            var rg_bytes: u64 = 0;
            defer largest = @max(largest, rg_bytes);
            // A write may copy this row group (`carry`): exactly the bytes the copy reads must be planned, since the
            // reader's buffer holds zeros everywhere else.
            const carry = plan.carriedFilters(fi, ri);
            // Every leaf kept, the copy may take the row group's bounding span whole, gaps between chunks included
            // (`copyRG`, `fastpath.rowGroupByteRange`); a span that does not resolve fails that copy either way.
            const span: ?fastpath.ByteRange = if (carry != null and allSet(cols, rg.columns.items.len))
                fastpath.rowGroupByteRange(rg, @intCast(file_size)) catch null
            else
                null;
            if (span) |sp| {
                try rs.append(arena, .{ .start = sp.start, .end = sp.start + sp.len });
                planned +|= sp.len;
                rg_bytes +|= sp.len;
            }
            for (cols, 0..) |needed, ci| {
                if (!needed) continue;
                const chunk = rg.columnChunk(ci) orelse continue;
                const cm = chunk.meta_data orelse continue;
                if (span == null) {
                    const start: u64 = @intCast(if (cm.dictionary_page_offset) |dp| @min(dp, cm.data_page_offset) else cm.data_page_offset);
                    try rs.append(arena, .{ .start = start, .end = start + @as(u64, @intCast(cm.total_compressed_size)) });
                    planned +|= @intCast(cm.total_compressed_size);
                    rg_bytes +|= @intCast(cm.total_compressed_size);
                }
                // The scan reads a needed chunk's page index too.
                if (chunk.column_index_offset) |o| if (chunk.column_index_length) |l| {
                    try rs.append(arena, .{ .start = @intCast(o), .end = @as(u64, @intCast(o)) + @as(u64, @intCast(l)) });
                };
                if (chunk.offset_index_offset) |o| if (chunk.offset_index_length) |l| {
                    try rs.append(arena, .{ .start = @intCast(o), .end = @as(u64, @intCast(o)) + @as(u64, @intCast(l)) });
                };
            }
            // The copy keeps its chunks' Bloom filters, read from the input (`fastpath.carriedFilter`), as an S3
            // fetch reads them (`appendRgFetchRanges`). With a length, the copy reads and checks nothing outside
            // [offset, offset + length). Without one (the field is optional), the extent is the header's: read here
            // from the mapping, by the copy's own acceptance. A filter the mapping refuses has no extent to plan,
            // and a parse over zeros past it could accept what the mapping refuses: then the file is mapped.
            const mapped: []const u8 = if (m_opt) |m| m.bytes else &.{};
            if (carry) |on_cols| for (on_cols, 0..) |on, ci| {
                if (!on) continue;
                const chunk = rg.columnChunk(ci) orelse continue;
                const cm = chunk.meta_data orelse continue;
                const off = cm.bloom_filter_offset orelse continue;
                if (off < 4) continue;
                const start: u64 = @intCast(off);
                const end: u64 = if (cm.bloom_filter_length) |len| blk: {
                    if (len <= 0) continue;
                    break :blk start + @as(u64, @intCast(len));
                } else blk: {
                    if (start >= file_size) continue;
                    const filter = fastpath.carriedFilter(mapped, chunk);
                    if (filter.len == 0) {
                        if (!chunk.encrypted) exact = false;
                        continue;
                    }
                    break :blk start + filter.len;
                };
                if (end > file_size) continue;
                try rs.append(arena, .{ .start = start, .end = end });
                planned +|= end - start;
                rg_bytes +|= end - start;
            };
            rgs.* = rs.items;
        }
        file.* = per_rg;
    }
    return .{ .files = files, .planned = planned, .total = total, .largest = largest, .exact = exact };
}

/// Whether `cols` marks every one of a row group's `n` leaves.
fn allSet(cols: []const bool, n: usize) bool {
    if (cols.len < n) return false;
    for (cols[0..n]) |c| if (!c) return false;
    return true;
}

/// Whether a query over `opened` chooses how its local inputs are read (`choose`), and whether that choice needs the
/// footers and a plan (`plan`): the explicit modes read by them, and `auto` weighs the bytes the query will read.
pub const LocalIoNeeds = struct { choose: bool, plan: bool };

pub fn localIoNeeds(opened: OpenedInputs, policy: local_reader.Policy) LocalIoNeeds {
    const all_local = @import("builtin").os.tag == .linux and allLocal(opened);
    // Files mapped when descriptors ran short gave theirs back: read through the mapping unless a mode is asked for.
    const choose = all_local and (policy.profile != .auto or opened.descriptorsHeld());
    return .{ .choose = choose, .plan = choose and policy.profile != .mmap };
}

/// What a caller decodes of each row group whole, and the most one row group's decode may take before the caller slices
/// it instead (`chooseLocalIo`'s `whole`).
pub const WholeDecode = struct {
    cols: []const bool,
    share: usize,
};

/// Whether the reader may serve a query's local inputs: no planned row group's bytes past half the query's budget
/// (the reader holds them on the ledger, where a mapping's pages are the page cache's), and, for a caller that decodes
/// row groups whole (`whole`), every row group of `metas` within its share by the footer's estimate. A row group past
/// that share is sliced on the write's writer, which over a gated input slices beside its producers and without the
/// room past the ledger it has alone (`write_window.projectRGSliced`'s callers): through the reader such a write
/// needs far more of the budget than the mapping (on granite, 70 MB where 23 MB answers it mapped), and would refuse
/// cold what it answers hot. Not fitting, the input is mapped, as a resident one is, and the same query answers or
/// refuses the same way whatever the page cache holds.
pub fn readerFits(largest: u64, max_memory: u64, metas: []const schema.FileMetaData, whole: ?WholeDecode) bool {
    if (largest > max_memory / 2) return false;
    const w = whole orelse return true;
    for (metas) |*m| for (m.row_groups.items) |*rg| {
        const est = consumer.decodeEstimate(.{
            .rg = rg,
            .meta = m,
            .src = .{ .bytes = &.{}, .byte_origin = 0 },
            .filter = null,
            .read = w.cols,
            .consumed = w.cols,
        }, w.cols, &.{}, false);
        if (est > w.share) return false;
    };
    return true;
}

/// How a query reads its local inputs, and the plan and residency the choice was made from.
pub const LocalIo = struct {
    policy: local_reader.Policy,
    choice: local_reader.Choice,
    plan: ?LocalPlan = null,
    resident: f64 = 0,
    coverage: f64 = 0,
    /// How a pass over these files' mappings reads ahead of its workers (`scan.read_ahead`): every local scan on Linux
    /// has one, used by whichever of its passes runs on the mapping (the cut-steered shapes, a mapped choice, the
    /// count-ranked first pass), never by one the reader serves. Residency is weighed per item as it is advised.
    read_ahead: ?scan_read_ahead.Config = null,
};

/// The mapped read-ahead of local inputs (`LocalIo.read_ahead`). Its window is a quarter of the query's budget, within
/// the reader's own window (`s3_window.windowFor`) and never past a quarter of the host's memory: the pages are the
/// page cache's, but a window past what the host holds would evict them before the workers reach them. Nor past what
/// one of the device's hardware queues holds in flight (`deviceWindow`): advice past that waits in the block layer
/// behind what is queued already, and the faults the workers issue meanwhile wait behind it. The scan caps it again by
/// what the query's ledger has free as it advises (`ReadAhead.cap`).
fn mappedReadAhead(arena: std.mem.Allocator, args: QueryArgs, opened: OpenedInputs) ?scan_read_ahead.Config {
    if (@import("builtin").os.tag != .linux or !allLocal(opened)) return null;
    const avail: u64 = system.discoverAvailableMemory(null);
    var window: u64 = @min(@min(s3_window.windowFor(args.max_memory), args.max_memory / 4), avail / 4);
    // One sysfs read per device the files sit on, not per file.
    var block: usize = std.math.maxInt(usize);
    var seen: ?[2]u32 = null;
    for (opened.inputs) |in| {
        const dev = deviceOf(arena, in.name) orelse {
            block = @min(block, default_read_ahead);
            continue;
        };
        if (seen) |d| if (d[0] == dev[0] and d[1] == dev[1]) continue;
        seen = dev;
        block = @min(block, deviceReadAhead(dev));
        window = deviceWindow(window, deviceQueueBytes(dev), deviceReadAhead(dev));
    }
    if (window == 0) return null;
    // Residency and advice through each file's descriptor, where the mapping kept one (`scan_read_ahead.Config.fds`).
    const fds = arena.alloc(i32, opened.mmaps.len) catch return .{ .window = window, .block = block };
    for (opened.mmaps, fds) |m, *fd| fd.* = if (m) |mapped| mapped.fd orelse -1 else -1;
    return .{ .window = window, .block = block, .fds = fds };
}

/// The kernel's own read-ahead default (`VM_READAHEAD_PAGES`), for a file whose device sysfs does not describe (tmpfs,
/// an overlay, no sysfs).
const default_read_ahead: usize = 128 << 10;

/// The block device (major, minor) holding `path`.
fn deviceOf(arena: std.mem.Allocator, path: []const u8) ?[2]u32 {
    const linux = std.os.linux;
    const z = arena.dupeSentinel(u8, path, 0) catch return null;
    var st: linux.Statx = undefined;
    if (linux.errno(linux.statx(linux.AT.FDCWD, z, 0, .{ .TYPE = true }, &st)) != .SUCCESS) return null;
    return .{ st.dev_major, st.dev_minor };
}

/// The read-ahead of block device `dev`, in bytes: the most one `WILLNEED` call reads.
fn deviceReadAhead(dev: [2]u32) usize {
    const kb = local_fs.deviceQueue(dev, "read_ahead_kb") orelse return default_read_ahead;
    if (kb == 0) return default_read_ahead;
    return kb << 10;
}

/// `window` within what one of a device's hardware queues holds in flight (`queue`, from `deviceQueueBytes`; null
/// where sysfs does not say), but never below the device's own read-ahead (`read_ahead`): one fault puts that much in
/// flight by itself, so a device whose queue holds less (a USB bridge's two requests of 1 MiB beside a 2 MiB
/// read-ahead) still advises one read-ahead's worth instead of nothing.
pub fn deviceWindow(window: u64, queue: ?u64, read_ahead: u64) u64 {
    const q = queue orelse return window;
    return @min(window, @max(q, read_ahead));
}

/// What one hardware queue of block device `dev` holds in flight, in bytes: its requests (`nr_requests`) at their
/// largest (`max_sectors_kb`). Null where sysfs does not say.
fn deviceQueueBytes(dev: [2]u32) ?u64 {
    const requests = local_fs.deviceQueue(dev, "nr_requests") orelse return null;
    const kb = local_fs.deviceQueue(dev, "max_sectors_kb") orelse return null;
    if (requests == 0 or kb == 0) return null;
    return std.math.mul(u64, requests, kb << 10) catch null;
}

/// The one choice every local read makes, scan or write: plan the reads (`metas` must be given when
/// `localIoNeeds(...).plan`), weigh their residency, and pick the mapping or the reader (`Policy.choose`).
pub fn chooseLocalIo(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    args: QueryArgs,
    opened: OpenedInputs,
    metas: ?[]const schema.FileMetaData,
    policy: local_reader.Policy,
    /// A caller that decodes each row group whole up to a share, and slices past it (a write): see `readerFits`.
    whole: ?WholeDecode,
    /// Set: the mapping, for this reason, whatever else would be chosen (a write's retry, or an output it cannot
    /// restart).
    mapped: ?local_reader.Reason,
    prof: ?*profile.Thread,
) !LocalIo {
    const needs = localIoNeeds(opened, policy);
    const local_plan: ?LocalPlan = if (needs.plan) try planLocalReads(arena, args, opened, metas.?) else null;
    const resident: f64 = if (needs.choose and policy.profile == .auto) plannedResidency(gpa, opened, local_plan) else 0;
    const coverage: f64 = if (local_plan) |lp| lp.coverage() else 0;
    // A row group the reader would hold past half the query's ledger, or one a write would slice, is read through the
    // mapping, whose pages are the page cache's, not the query's (`readerFits`).
    const fits_reader = if (local_plan) |lp| readerFits(lp.largest, args.max_memory, metas.?, whole) else true;
    // Off Linux a local file is always mapped: the mode asked for, or the only one there is.
    const local = allLocal(opened);
    const mapped_reason: local_reader.Reason = if (local and @import("builtin").os.tag == .linux)
        .mapping
    else if (!local)
        .remote
    else if (policy.profile == .mmap) .explicit else .not_linux;
    var choice: local_reader.Choice = if (!needs.choose)
        .{ .mode = .mmap, .reason = mapped_reason }
    else
        policy.choose(resident, coverage);
    choice = choice.withinReader(fits_reader);
    // A plan that cannot cover every byte a write copies reads through the mapping, whatever was asked for.
    if (local_plan) |lp| if (!lp.exact) {
        choice = .{ .mode = .mmap, .reason = .mapping };
    };
    if (mapped) |reason| choice = .{ .mode = .mmap, .reason = reason };
    profile.record(prof, .io_choice, nowMonoNs(), nowMonoNs(), profile.args(.{
        policy.profile,
        choice.mode,
        @as(u64, @intFromFloat(resident * 1000)),
        @as(u64, if (local_plan != null) @intFromFloat(coverage * 1000) else std.math.maxInt(u32)),
        choice.reason,
    }));
    return .{
        .policy = policy,
        .choice = choice,
        .plan = local_plan,
        .resident = resident,
        .coverage = coverage,
        .read_ahead = mappedReadAhead(arena, args, opened),
    };
}

/// The inputs a query reads: `opened`'s own when `io` maps them, else the reader's over `io.plan` (`planLocalReader`),
/// its buffers drawn from `ledger` as the S3 fetch window counts against the budget: a fixed 1 GiB held reads far past
/// --max-memory (and N GiB under N libzpq queries). `window_cap` bounds the window below that default when the
/// caller's other draws need the room. The caller starts the reader and destroys it before `opened`.
pub fn localReaderInputs(
    ctx: Context,
    arena: std.mem.Allocator,
    args: QueryArgs,
    opened: OpenedInputs,
    io: LocalIo,
    ledger: *core_memory.SharedBudget,
    window_cap: ?u64,
    out: *?*local_reader.Reader,
) ![]const scan.Input {
    if (io.choice.mode == .mmap) return opened.inputs;
    const default_window = readerWindow(args.max_memory, ledger.available());
    return planLocalReader(ctx, arena, opened, io.plan.?, .{
        .mode = io.choice.mode,
        .threads = io.policy.threads,
        .window = io.policy.window orelse if (window_cap) |cap| @min(default_window, cap) else default_window,
        .ledger = ledger,
        .direct = io.choice.directRead(),
        .device_admission = true,
    }, out);
}

/// The local reader's window, from what the ledger has `free` as it starts rather than the whole budget: a join's
/// builds and group-join are held by then, and a window sized from --max-memory took the room the scan's decode needs.
/// The cold read, the one that takes the reader, then refused where the warm one, on the mapping, answered (SF30 j2 in
/// a 1 GiB cgroup), or sliced its row groups at a tenth of the speed (a 64 MiB scan). A quarter of what is free, as
/// `windowFor` takes a quarter of the budget, and at least one MiB.
pub fn readerWindow(max_memory: usize, free: usize) u64 {
    return @min(s3_window.windowFor(max_memory), @max(1 << 20, @as(u64, free) / 4));
}

test "the local reader's window is a quarter of what the ledger has free, within windowFor" {
    const mib: u64 = 1 << 20;
    // Nothing held: the window `windowFor` gives the budget.
    try std.testing.expectEqual(s3_window.windowFor(8 << 30), readerWindow(8 << 30, 8 << 30));
    try std.testing.expectEqual(192 * mib, readerWindow(768 * mib, 768 * mib));
    // A join holding 495 MiB of 768: the decode keeps three quarters of the 273 left, not 81 after a 192 MiB window.
    try std.testing.expectEqual(273 * mib / 4, readerWindow(768 * mib, 273 * mib));
    // A small budget: no 64 MiB floor taking all of it.
    try std.testing.expectEqual(16 * mib, readerWindow(64 * mib, 64 * mib));
    try std.testing.expectEqual(mib, readerWindow(64 * mib, 0));
}

/// Start reading every local input's planned ranges, row group by row group, and return the inputs the scan should use:
/// each local one over the reader's buffer, gated per row group.
pub fn planLocalReader(
    ctx: Context,
    arena: std.mem.Allocator,
    opened: OpenedInputs,
    local_plan: LocalPlan,
    cfg: local_reader.Config,
    out: *?*local_reader.Reader,
) ![]const scan.Input {
    if (@import("builtin").os.tag == .windows) return opened.inputs;
    const rd = try local_reader.Reader.create(ctx.gpa, cfg);
    out.* = rd;
    const inputs = try arena.dupe(scan.Input, opened.inputs);
    for (inputs, local_plan.files, opened.mmaps) |*in, per_rg, m_opt| {
        const m = m_opt orelse continue;
        // Through the mapping's own descriptor: the footer and plan came from that file, whatever the path names now.
        // One that gave it back is opened again, and read only if the path still names that file as it was.
        const f = if (m.fd) |fd| try rd.borrowFile(fd, m.bytes.len) else blk: {
            const f = try rd.openFile(in.name, m.bytes.len);
            const now = local_fs.fdStamp(f.fd) catch return error.InputChanged;
            if (!std.meta.eql(now, m.stamp)) return error.InputChanged;
            break :blk f;
        };
        f.name = in.name;
        try rd.planFile(f, per_rg, COALESCE_GAP);
        in.bytes = f.bytes();
        in.gate = f.gate();
        in.plan_bytes = m.bytes;
        in.dict_wait = .{ .ctx = f, .wait = local_reader.File.probeWait };
    }
    // Started by the scan once it has planned (`scan.ReadStart`).
    return inputs;
}

/// `scan.DictProbe` for local inputs: a reader's input reads the range ahead of its row groups; a mapped one whose
/// first probed range is not all in the page cache (a cut steered to the mapping, no io_uring, a narrow cold read) is
/// told to read its ranges in now, so its dictionaries come in at once instead of fault by fault. A `mincore` of a few
/// ranges per file decides: a whole-file residency pass cost a warm short query more than the advice saves, and one
/// range is not enough, as the first sits in the page the magic read brought in.
pub const DictProbeSink = struct {
    inputs: []const scan.Input,
    mmaps: []const ?local_fs.Mapped,
    /// Per file: ranges found resident so far, until `checks`; `cold` once one is not, `warm` after `checks`.
    cold: []Cold = &.{},

    pub const Cold = enum(u8) { cold = 0xff, warm = 0xfe, _ };
    const checks = 4;

    pub fn add(ctx: *anyopaque, file: usize, rg: usize, start: u64, end: u64) anyerror!void {
        const self: *DictProbeSink = @ptrCast(@alignCast(ctx));
        const in = self.inputs[file];
        if (@import("builtin").os.tag == .linux) if (in.dict_wait) |w| {
            const f: *local_reader.File = @ptrCast(@alignCast(w.ctx));
            return f.reader.probe(f, rg, start, end);
        };
        if (in.gate != null) return;
        const m = self.mmaps[file] orelse return;
        const page = std.heap.pageSize();
        const lo = std.mem.alignBackward(u64, start, page);
        const hi = @min(std.mem.alignForward(u64, end, page), std.mem.alignForward(u64, m.bytes.len, page));
        if (hi <= lo) return;
        const ptr: [*]align(std.heap.page_size_min) u8 = @ptrCast(@alignCast(@constCast(m.bytes.ptr + lo)));
        const c = &self.cold[file];
        if (c.* != .cold and c.* != .warm) {
            const seen = @backingInt(c.*);
            const next: Cold = @fromBackingInt(@intCast(seen + 1));
            c.* = if (!allResident(ptr, hi - lo)) .cold else if (seen + 1 == checks) .warm else next;
        }
        // Advice only: a refusal leaves the pages to fault in as they would have.
        if (@import("builtin").os.tag != .windows and c.* == .cold)
            _ = std.posix.system.madvise(ptr, @intCast(hi - lo), std.posix.MADV.WILLNEED);
    }

    /// Whether the range's first pages (up to 64) are all in the page cache; false where it cannot tell (off Linux).
    fn allResident(ptr: [*]align(std.heap.page_size_min) u8, len: u64) bool {
        if (@import("builtin").os.tag != .linux) return false;
        var vec: [64]u8 = undefined;
        const page = std.heap.pageSize();
        const pages: usize = @intCast(@min((len + page - 1) / page, vec.len));
        if (std.os.linux.errno(std.os.linux.mincore(ptr, pages * page, &vec)) != .SUCCESS) return false;
        for (vec[0..pages]) |v| if (v & 1 == 0) return false;
        return true;
    }
};

/// `scan.ReadStart` for the local reader.
pub const ReadStarter = struct {
    rd: *local_reader.Reader,
    started: bool = false,

    pub fn start(ctx: *anyopaque) anyerror!void {
        const self: *ReadStarter = @ptrCast(@alignCast(ctx));
        if (self.started) return;
        self.started = true;
        // Off Linux the reader never exists (`on_linux`), and its io_uring must not be compiled in.
        if (@import("builtin").os.tag == .linux) try self.rd.start();
    }

    pub fn abandon(ctx: *anyopaque) void {
        const self: *ReadStarter = @ptrCast(@alignCast(ctx));
        if (@import("builtin").os.tag == .linux) self.rd.abandon();
    }

    pub fn planned(ctx: *anyopaque) void {
        const self: *ReadStarter = @ptrCast(@alignCast(ctx));
        if (@import("builtin").os.tag == .linux) self.rd.releasePruned();
    }
};

/// Armed by the footer-ownership test so the next `s3_buffers` growth returns `error.OutOfMemory`.
pub var test_arm_s3_buffer_fail: ?*std.testing.FailingAllocator = null;
