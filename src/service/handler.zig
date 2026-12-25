//! The JSON request handler the Lambda and libzpq share: a request (inputs, filter, aggregate or output, ...) in, a
//! JSON response out, over a `PersistentPool` of warm S3 connections and footers that outlives each request.

const std = @import("std");
const zpq = @import("zpq");
const nowMonoNs = zpq.clock.monoNs;
const request = @import("request.zig");
const JsonQuoting = @import("quoting.zig").JsonQuoting;
const Diag = zpq.core.diag.Diag;
const engine = zpq.engine;
const schema = zpq.core.schema;
const s3 = zpq.io.s3;

pub const POOL_SIZE: usize = engine.POOL_SIZE;

/// Persistent state that lives for the lifetime of one Lambda
/// container (across invocations): connection pool + metadata cache.
/// `s3.Pool` keeps a bounded request permit queue plus a host-keyed
/// idle LRU, so changing input/output buckets no longer tears down
/// the whole warm pool. Output uploads take permits of their own over
/// the same connections (`engine.OutputLane`). `meta_cache` caches
/// parquet footers keyed by (bucket, key) and revalidates with
/// `If-None-Match`.
pub const PersistentPool = struct {
    const Inner = s3.Pool(POOL_SIZE);
    /// Capacity tuned for typical Lambda fan-out (up to a few dozen
    /// distinct files in a single invocation, plus carryover across
    /// warm calls). Each entry stores a parquet footer (~hundreds of
    /// bytes to a few KB), so even at the cap the cache is sub-MB.
    const META_CACHE_CAPACITY: usize = 128;

    inner: Inner = undefined,
    cache: zpq.io.meta_cache.MetaCache = undefined,
    /// What the cache may hold of footers and Bloom filters across warm invocations.
    cache_budget: usize = zpq.io.meta_cache.MetaCache.default_budget,
    /// Set, with a release store, once `inner` and `cache` are; read with acquire loads, so a query that finds it set
    /// on another thread's first call also sees what it publishes. Written only under `lock`.
    initialized: std.atomic.Value(bool) = .init(false),
    output: engine.OutputLane = undefined,
    output_initialized: bool = false,
    /// Set when init tried to pre-connect. Null when it did not (no S3 config, or the count is 0).
    preconnect_ns: ?u64 = null,
    /// Guards the lazy set-up below, for callers that run queries on one pool from several threads (libzpq).
    lock: std.c.pthread_mutex_t = .{},
    /// Zero the connection counters at each query, so its `"pool"` member reports that query alone. Off where
    /// queries overlap (libzpq), which then report the pool's totals.
    per_call_stats: bool = true,
    /// A query's `max_memory` when its request names none; null derives it from the memory available (`queryMemory`).
    query_memory: ?usize = null,
    /// Gates each query's budget against a ceiling its pool's queries share (libzpq's context). Null: no gate (the
    /// Lambda runs one query at a time).
    admission: ?Admission = null,
    /// Owned by an embedding context and joined only when that context closes.
    worker_io: ?std.Io = null,
    /// How deep a SQL query's expressions may nest (`core/limits`), when the embedding context names it (libzpq's
    /// `max_expression_depth` option). Null: the operator's `ZPQ_MAX_EXPRESSION_DEPTH`, else DuckDB's 1000. Never a
    /// request field: a request that could raise its own admission limit would make the limit mean nothing here.
    max_expression_depth: ?u32 = null,

    /// A sixteenth of the function's memory for warm footers and Bloom filters (188 MB at 3008 MB), at most 256 MiB.
    pub fn sized(available: usize) PersistentPool {
        return .{ .cache_budget = @min(256 << 20, available / 16) };
    }

    /// A query's default `max_memory`: what the warm cache, which outlives it, may leave of `available`.
    pub fn queryMemory(self: *const PersistentPool, available: usize) usize {
        return available -| self.cache_budget;
    }

    pub fn ensureForBucket(
        self: *PersistentPool,
        gpa: std.mem.Allocator,
        creds: s3.Credentials,
        bucket: []const u8,
    ) !*Inner {
        _ = creds;
        _ = bucket;
        return self.ensure(gpa);
    }

    /// Set the pool up now rather than at the first S3 request, so queries that start together all see it ready.
    pub fn warm(self: *PersistentPool, gpa: std.mem.Allocator) !void {
        _ = try self.ensure(gpa);
    }

    fn ensure(self: *PersistentPool, gpa: std.mem.Allocator) !*Inner {
        _ = std.c.pthread_mutex_lock(&self.lock);
        defer _ = std.c.pthread_mutex_unlock(&self.lock);
        return self.ensureLocked(gpa);
    }

    fn ensureLocked(self: *PersistentPool, gpa: std.mem.Allocator) !*Inner {
        if (self.initialized.load(.acquire)) return &self.inner;
        try self.inner.init(gpa);
        self.cache.init(gpa, META_CACHE_CAPACITY);
        self.cache.budget = self.cache_budget;
        self.initialized.store(true, .release);
        return &self.inner;
    }

    pub fn ensureOutput(
        self: *PersistentPool,
        gpa: std.mem.Allocator,
        creds: s3.Credentials,
        bucket: []const u8,
    ) !*engine.OutputLane {
        _ = creds;
        _ = bucket;
        _ = std.c.pthread_mutex_lock(&self.lock);
        defer _ = std.c.pthread_mutex_unlock(&self.lock);
        const inner = try self.ensureLocked(gpa);
        if (!self.output_initialized) {
            self.output.init(inner);
            self.output_initialized = true;
        }
        return &self.output;
    }

    /// Free what the pool set up. Only for an owner that outlives every query on it (libzpq's `zpq_close`); the Lambda
    /// keeps its pool for the life of the process.
    pub fn deinit(self: *PersistentPool) void {
        if (!self.initialized.load(.acquire)) return;
        self.cache.deinit();
        self.inner.deinit();
        self.initialized.store(false, .release);
    }

    pub fn metaCache(self: *PersistentPool) ?*zpq.io.meta_cache.MetaCache {
        return if (self.initialized.load(.acquire)) &self.cache else null;
    }

    /// Zero the connection-pool counters, so `stats` after a query reports that invocation alone.
    pub fn resetStats(self: *PersistentPool) void {
        if (self.initialized.load(.acquire)) self.inner.resetStats();
    }

    pub fn stats(self: *PersistentPool) Inner.Stats {
        return if (self.initialized.load(.acquire)) self.inner.snapshotStats() else .{};
    }
};

/// The diagnostics a request that neither aggregates nor writes falls to: the Lambda's single-file int8 scan, given the
/// first input (null when the body is no JSON object) and the filter.
/// Start the regional endpoint's handshakes and return. Best-effort: a missing configuration, a thread that does not
/// spawn, or a handshake that fails leaves the query to connect on its own. The elapsed time is how long it took to
/// start them, not the handshakes. The Lambda calls this during init; libzpq only when a context asks for it.
pub fn preconnectS3(
    io: std.Io,
    allocator: std.mem.Allocator,
    env: std.process.Environ,
    pool: *PersistentPool,
) void {
    const n = s3.preconnectCount(env);
    if (n == 0) return;
    var creds = s3.Credentials.fromEnv(env) catch return;
    creds.path_style = true;
    const t0 = nowMonoNs();
    pool.preconnect_ns = 0;
    const inner = pool.ensureForBucket(allocator, creds, "preconnect") catch return;
    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    const criteria = s3.poolCriteria(arena_state.allocator(), creds, "preconnect") catch {
        pool.preconnect_ns = @as(u64, @intCast(nowMonoNs() - t0));
        return;
    };
    // Return as soon as the threads are started. The handshakes overlap `/next` and the first query.
    inner.preconnect(io, criteria, n);
    pool.preconnect_ns = @as(u64, @intCast(nowMonoNs() - t0));
}

/// Admits a query's memory budget before it runs and takes it back after: libzpq's context budget.
pub const Admission = struct {
    ctx: *anyopaque,
    /// Reserve `bytes`, waiting at most `wait_ms` (null: the gate's own default).
    acquireFn: *const fn (ctx: *anyopaque, bytes: usize, wait_ms: ?u64) Refusal!void,
    releaseFn: *const fn (ctx: *anyopaque, bytes: usize) void,
    /// The gate's ceiling, for the error response that names it.
    ceiling: usize,

    pub const Refusal = error{ OverCeiling, WaitTimeout, Closed };
};

pub const Legacy = *const fn (
    allocator: std.mem.Allocator,
    env: std.process.Environ,
    input: ?[]const u8,
    filter: ?[]const u8,
    body: []const u8,
) anyerror![]u8;

/// Answer one JSON request with a JSON response, an `{"error":...}` one for a request or query that fails. The same
/// request schema and response shapes for the Lambda and for libzpq; inputs and `output_url` may be local paths as
/// well as `s3://` URLs. Runs on `pool`'s connections and metadata cache, which outlive the request. Errors only when
/// no response can be built (out of memory).
pub fn handle(
    io: std.Io,
    allocator: std.mem.Allocator,
    env: std.process.Environ,
    body: []const u8,
    pool: *PersistentPool,
    legacy: ?Legacy,
) ![]u8 {
    return handleStaged(io, allocator, env, body, pool, legacy, null);
}

/// An embedding caller may retain publication until its response is fully allocated. It must commit or abort.
pub fn handleStaged(
    io: std.Io,
    allocator: std.mem.Allocator,
    env: std.process.Environ,
    body: []const u8,
    pool: *PersistentPool,
    legacy: ?Legacy,
    staged: ?*zpq.output_publication.OutputPublication,
) ![]u8 {
    return handleWithColumns(io, allocator, env, body, pool, legacy, staged, null);
}

/// Who takes an answer in columns as they come, from whichever engine runs the request.
pub const Columns = struct {
    today: engine.ColumnarSink,
    spine: if (@hasDecl(zpq.spine, "arrow")) zpq.spine.arrow.Out else void,
};

pub fn handleWithColumns(io: std.Io, allocator: std.mem.Allocator, env: std.process.Environ, body: []const u8, pool: *PersistentPool, legacy: ?Legacy, staged: ?*zpq.output_publication.OutputPublication, columns: ?Columns) ![]u8 {
    if (body.len == 0) {
        return std.fmt.allocPrint(allocator, "{{\"error\":\"empty_body\"}}", .{});
    }

    const trimmed = std.mem.trim(u8, body, " \r\n\t");

    if (trimmed.len > 0 and trimmed[0] == '{') {
        // Inputs: either {"inputs": ["s3://...", ...]} (multi-file)
        // or {"s3_url": "s3://..."} (single-file shorthand).
        var bad_field: []const u8 = "";
        var req = request.Request.parse(allocator, trimmed, &bad_field) catch |err| {
            if (err == error.OutOfMemory) return err;
            if (err == error.BadFieldType or err == error.ConflictingSqlFields or bad_field.len > 0)
                return rejectResponse(allocator, "bad_json", @errorName(err), "field", bad_field);
            return std.fmt.allocPrint(allocator, "{{\"error\":\"bad_json\",\"reason\":\"{s}\"}}", .{@errorName(err)});
        };
        defer req.deinit();
        if (misplaced(&req, columns != null)) |it| return rejectResponse(allocator, "bad_request", it.reason, "field", it.field);
        if (req.operation == .capabilities)
            return std.json.Stringify.valueAlloc(allocator, .{
                .structured_plan_versions = request.plan_versions,
                .prepare_aggregate_version = request.plan_version,
                .partial_aggregate_version = request.partial_version,
                .partial_join_aggregate_version = request.partial_version,
                .replicated_join_max_bytes = @as(usize, 64 << 20),
                .aligned_join_version = 1,
                .part_version = @as(?u32, if (has_spine) request.part_version else null),
            }, .{});

        // A budget of 0 is refused below, before anything is admitted or built, as libzpq's context ceiling of 0 is: it
        // can run nothing.
        const max_memory: ?usize = if (req.max_memory) |m| switch (m) {
            .bytes => |n| n,
            .text => |t| zpq.core.system.parseSizeString(t) catch 0,
        } else null;
        const budget = max_memory orelse pool.query_memory orelse
            pool.queryMemory(zpq.core.system.discoverAvailableMemory(env));

        // Output codec: "snappy", "zstd", "gzip", "lz4"/"lz4_raw" (both LZ4_RAW;
        // nothing compresses to the deprecated LZ4 codec), or "uncompressed" —
        // parity with the CLI's --codec. Absent, re-encoded output is snappy and
        // byte copies keep the source codec. Any other name is refused, as the CLI
        // refuses it: a misspelt "zsdt" wrote snappy.
        const output_codec: ?schema.CompressionCodec = if (req.output_codec) |s| blk: {
            if (std.ascii.eqlIgnoreCase(s, "zstd")) break :blk .ZSTD;
            if (std.ascii.eqlIgnoreCase(s, "uncompressed")) break :blk .UNCOMPRESSED;
            if (std.ascii.eqlIgnoreCase(s, "gzip")) break :blk .GZIP;
            if (std.ascii.eqlIgnoreCase(s, "lz4") or std.ascii.eqlIgnoreCase(s, "lz4_raw")) break :blk .LZ4_RAW;
            if (std.ascii.eqlIgnoreCase(s, "snappy")) break :blk .SNAPPY;
            return rejectResponse(allocator, "bad_json", "BadOutputCodec", "output_codec", s);
        } else null;

        const parquet_version: schema.ParquetVersion = if (req.parquet_version) |s|
            std.meta.stringToEnum(schema.ParquetVersion, s) orelse
                return rejectResponse(allocator, "bad_json", "BadParquetVersion", "parquet_version", s)
        else
            .v2;

        // How hard zstd works on the output, as the CLI's --compress-priority. Absent: size (level 3).
        const compress_priority: engine.CompressPriority = if (req.compress_priority) |s|
            std.meta.stringToEnum(engine.CompressPriority, s) orelse
                return rejectResponse(allocator, "bad_json", "BadCompressPriority", "compress_priority", s)
        else
            .size;

        if (max_memory == 0) return std.fmt.allocPrint(
            allocator,
            "{{\"error\":\"bad_json\",\"reason\":\"BadFieldType\",\"field\":\"max_memory\"}}",
            .{},
        );

        var row_group: engine.RowGroupTarget = .{};
        if (req.row_group_size) |n| row_group.rows = n;
        if (req.row_group_bytes) |b| row_group.bytes = switch (b) {
            .bytes => |n| n,
            .text => |t| zpq.core.system.parseSizeString(t) catch 0,
        };
        if (row_group.bytes == 0) return std.fmt.allocPrint(
            allocator,
            "{{\"error\":\"bad_json\",\"reason\":\"BadFieldType\",\"field\":\"row_group_bytes\"}}",
            .{},
        );

        const bloom_filters = try allocator.alloc(engine.BloomSpec, req.bloom_filters.len);
        defer allocator.free(bloom_filters);
        for (req.bloom_filters, bloom_filters) |text, *spec| spec.* = engine.BloomSpec.parse(text) catch
            return rejectResponse(allocator, "bad_json", "BadBloomFilter", "bloom_filters", text);

        // Single source of query options: the JSON event maps onto the
        // SAME `engine.QueryArgs` the CLI's flags populate (src/cli/main.zig).
        // Convention: CLI `--scan-all` ↔ JSON `"scan_all"` ↔ field `scan_all`.
        // A new option is one field on QueryArgs + one parse line on each
        // surface — the handlers below pass `qa` straight through to the
        // engine, so options like `scan_all` flow without touching them.
        // The profile's buffers come out of the query's budget, sized to it (`profile.Options.forBudget`).
        const prof_opts = zpq.profile.Options.forBudget(budget);
        const runs_on = switch (try engineFor(allocator, env, pool, &req, budget)) {
            .engine => |chosen| chosen,
            .refused => |response| return response,
        };
        // A query that aggregates or writes holds its whole budget while it runs, where a gate is set.
        const runs = columns != null or req.sql != null or req.aggregate != null or req.group_by != null or req.output_url != null or
            req.plan != null or req.part != null;
        const gate: ?Admission = if (runs) pool.admission else null;
        if (gate) |g| g.acquireFn(g.ctx, budget, req.budget_wait_ms) catch |err| switch (err) {
            // The caller's handle is going away: no response, the ABI reports it.
            error.Closed => return error.ContextClosed,
            error.OverCeiling => return std.fmt.allocPrint(
                allocator,
                "{{\"error\":\"budget\",\"reason\":\"OverCeiling\",\"max_memory\":{d},\"ceiling\":{d}}}",
                .{ budget, g.ceiling },
            ),
            error.WaitTimeout => return std.fmt.allocPrint(
                allocator,
                "{{\"error\":\"budget\",\"reason\":\"WaitTimeout\",\"max_memory\":{d},\"ceiling\":{d}}}",
                .{ budget, g.ceiling },
            ),
        };
        defer if (gate) |g| g.releaseFn(g.ctx, budget);

        var profiler: ?*zpq.profile.Profiler = null;
        defer if (profiler) |p| p.destroy();
        // Whoever takes columns gets the rows by another way, and there is no answer to put a profile into.
        if (req.profile and zpq.profile.enabled and columns == null) {
            var meta = zpq.profile.Meta.discover(env);
            var query_buf: [MAX_PROFILE_QUERY]u8 = undefined;
            meta.query = zpq.profile.utf8Prefix(zpq.core.remote_url.redactQueriesBuf(&query_buf, trimmed), MAX_PROFILE_QUERY);
            meta.s3_preconnect_ns = pool.preconnect_ns;
            meta.engine = if (runs_on == .spine) "spine" else zpq.route.nameForTests(.today);
            if (runs_on == .spine) meta.parallelism = workersOf(req.parallelism, env);
            // Read, not stored: requests on one pool may run at once (libzpq).
            if (pool.initialized.load(.acquire))
                meta.s3_preconnect_opened = pool.inner.preconnect_parked.load(.monotonic);
            profiler = try zpq.profile.Profiler.create(allocator, prof_opts, meta);
        }

        // What this request builds from its JSON beside the query (a decoded plan, the source snapshots, a partial's parsed
        // fragments, an alignment and the walk of a digest) is typed working storage of the query: it is built only once
        // the request is admitted, draws from the query's budget as it is built (less what the profiler holds), and is
        // destroyed before the admission is given back, whichever way the request ends (defers run last to first). The
        // request's own generic JSON is parsed before there is a budget and is not part of this: Invoke bounds it (6 MiB),
        // libzpq bounds it only by what the caller can address.
        // The backing blocks the arena obtains are what is charged (`TypedStorage`), so the ledger holds what is live.
        const after_profiler = scratchLimit(budget, if (profiler != null) prof_opts.reservedBytes() else 0);
        var plan_ledger: zpq.core.memory.SharedBudget = .{ .limit = after_profiler };
        var plan_storage: TypedStorage = undefined;
        plan_storage.init(allocator, &plan_ledger);
        defer plan_storage.deinit();
        const decoded_plan: ?engine.fanout_plan.Query = if (req.plan) |value|
            engine.fanout_plan.decode(plan_storage.allocator(), value, req.plan_version) catch |err| {
                if (err == error.OutOfMemory) return budgetRefusal(allocator, &plan_storage.charged, err);
                return rejectResponse(allocator, "bad_json", if (err == error.PlanTooDeep) "PlanTooDeep" else "BadFieldType", "field", "plan");
            }
        else
            null;
        var planned_sources = if (req.source_snapshots) |value|
            engine.fanout_plan.decodeSnapshots(plan_storage.allocator(), value) catch |err| {
                if (err == error.OutOfMemory) return budgetRefusal(allocator, &plan_storage.charged, err);
                return rejectResponse(allocator, "bad_json", "BadFieldType", "field", "source_snapshots");
            }
        else
            null;
        const settled_types = if (req.column_types) |value|
            engine.fanout_plan.decodeColumnTypes(plan_storage.allocator(), value) catch |err| {
                if (err == error.OutOfMemory) return budgetRefusal(allocator, &plan_storage.charged, err);
                return rejectResponse(allocator, "bad_json", "BadFieldType", "field", "column_types");
            }
        else
            &.{};
        const decoded_plan_source: @FieldType(engine.QueryArgs, "plan_source") = if (decoded_plan) |*plan|
            engine.meaning_plan.decodedPlanSource(plan_storage.allocator(), plan, .{}) catch |err|
                return budgetRefusal(allocator, &plan_storage.charged, err)
        else
            null;
        const query_memory = engineShare(after_profiler, 0, plan_ledger.used.load(.monotonic)) orelse
            return engineError(allocator, error.ExceededMemoryBudget, &Diag{});
        var qa: engine.QueryArgs = .{
            .inputs = req.inputs,
            .plan_source = decoded_plan_source,
            .parallelism = req.parallelism,
            .filter = req.filter,
            .output = req.output_url,
            .fsync = req.fsync orelse zpq.output_publication.default_fsync,
            .columns = req.columns,
            .select = req.select,
            .codec = output_codec,
            .parquet_version = parquet_version,
            .compress_priority = compress_priority,
            .scan_all = req.scan_all,
            .trust_stats = req.trust_stats,
            .cache = req.cache,
            .unordered = req.unordered,
            .max_memory = query_memory,
            .max_memory_explicit = max_memory,
            .row_group = row_group,
            .bloom_filters = bloom_filters,
            .bloom_filters_enabled = req.bloom_filters_enabled,
            .row_groups = req.row_groups,
            .source_snapshots = if (planned_sources != null) &planned_sources.? else null,
            .column_types = settled_types,
        };
        qa.profiler = profiler;
        var trace: ?TraceTarget = if (req.profile_url) |url| .{ .url = url } else null;
        // What a request writes can be none of the files that it names, however they are spelled. The new engine compares
        // again, its output too, once it knows the files behind a text or a pattern.
        if (req.output_url != null or trace != null) {
            var names: TypedStorage = undefined;
            names.init(allocator, &plan_ledger);
            defer names.deinit();
            if (trace) |*to| {
                const files = filesNamed(names.allocator(), &req, if (decoded_plan) |*plan| plan else null) catch |err|
                    return budgetRefusal(allocator, &names.charged, err);
                to.keepOff(names.allocator(), env, files) catch |err|
                    return if (err == error.ProfileUrlConflict) refusedTrace(allocator, err) else budgetRefusal(allocator, &names.charged, err);
                to.apart = runs_on == .today and req.sql == null and for (files) |file| {
                    if (std.mem.indexOfScalar(u8, file, '*') != null) break false;
                } else true;
            }
            if (runs_on == .today) if (req.output_url) |output| zpq.io.same_object.checkNotInput(names.allocator(), env, output, req.inputs) catch |err|
                return budgetRefusal(allocator, &names.charged, err);
        }
        qa.columnar_sink = if (columns) |taker| taker.today else null;

        const result_cap: ResultCap = if (columns != null)
            .{ .bytes = std.math.maxInt(usize) / 3, .lambda = false }
        else
            .of(req.max_result_bytes, budget, zpq.core.system.onLambda(env));
        if (req.operation == .prepare_aggregate) {
            var arena_state = std.heap.ArenaAllocator.init(allocator);
            defer arena_state.deinit();
            const arena = arena_state.allocator();
            // A plan the version asked for cannot carry is refused before a glob is expanded or a footer read. The parse it
            // needs is held against the budget and freed at once.
            if (req.join == null) if (req.aggregate) |text| {
                var gate_storage: TypedStorage = undefined;
                gate_storage.init(allocator, &plan_ledger);
                defer gate_storage.deinit();
                engine.fanout_plan.refuseUnwritable(gate_storage.allocator(), text, req.group_by, req.filter, req.plan_version) catch |err|
                    return budgetRefusal(allocator, &gate_storage.charged, err);
            };
            var diag: Diag = .{};
            var inputs: std.ArrayList([]const u8) = .empty;
            for (qa.inputs) |pattern| {
                const expanded = zpq.frontend.expandGlob(arena, io, pattern, env, &diag) catch |err| return engineError(allocator, err, &diag);
                try inputs.appendSlice(arena, expanded);
            }
            qa.inputs = inputs.items;
            var registry = persistentPoolAdapter(pool);
            qa.diag = &diag;
            const ctx: engine.Context = .{
                .gpa = allocator,
                .env = env,
                .io = io,
                .pool_registry = &registry,
                .meta_cache = pool.metaCache(),
                .worker_io = pool.worker_io,
            };
            const join = if (req.join) |value|
                engine.fanout_plan.decodeJoin(arena, value) catch |err| return engineError(allocator, err, &diag)
            else
                null;
            if (join) |j| {
                return engine.fanout_plan.prepareAligned(ctx, qa, .{ .aggregate = req.aggregate, .group_by = req.group_by, .filter = req.filter }, j, req.workers, result_cap.bytes) catch |err|
                    return engineError(allocator, err, &diag);
            }
            return engine.fanout_plan.prepare(ctx, qa, .{ .aggregate = req.aggregate, .group_by = req.group_by, .filter = req.filter }, result_cap.bytes, req.plan_version) catch |err|
                return engineError(allocator, err, &diag);
        }
        if (req.operation.isPartial()) {
            // Aligned partials use coordinator pins; named partials report their own versions.
            // The partial's storage is the request's: the same arena, so what it obtains is charged once and the share below
            // is the post-profiler budget less everything the ledger then holds, snapshots included.
            const partial = partialArgs(&plan_storage, &req, qa, after_profiler) catch |err|
                return budgetRefusal(allocator, &plan_storage.charged, err);
            const response = try runAggregate(io, allocator, env, pool, partial.args, result_cap, partial.members);
            const prof = profiler orelse return response;
            return attachProfile(io, allocator, env, pool, prof, trace, budget, result_cap, response);
        }
        // A request that asks for nothing is the same to both engines: it ends at the bottom.
        if (runs_on == .spine and runs) {
            const whole = zpq.profile.Span.begin(zpq.profile.threadOf(profiler, .main));
            const response = try runSpine(io, allocator, env, pool, qa, &req, result_cap, columns, staged, if (trace) |*to| to else null);
            whole.end(.query, zpq.profile.args(.{}));
            const p = profiler orelse return response;
            return attachProfile(io, allocator, env, pool, p, trace, budget, result_cap, response);
        }
        if (req.sql) |sql| {
            // `Request.parse` lets nothing stand beside `sql` that would send it here.
            if (comptime !zpq.route.reachesToday(.empty)) {
                const captured: Captured = .begin();
                defer captured.end();
                var diag: Diag = .{};
                return explained(allocator, zpq.route.refuse(null, &diag), &diag);
            }
            const response = try runSql(io, allocator, env, pool, qa, sql, result_cap);
            const p = profiler orelse return response;
            return attachProfile(io, allocator, env, pool, p, trace, budget, result_cap, response);
        }

        // or group-by wins, then write, then the legacy single-file diagnostics.
        if (qa.plan_source == null and (req.aggregate != null or req.group_by != null)) {
            var flags_arena = std.heap.ArenaAllocator.init(allocator);
            defer flags_arena.deinit();
            const parsed = try zpq.core.meaning.ParsedQuery.parseFlags(flags_arena.allocator(), .{
                .aggregate = req.aggregate,
                .group_by = req.group_by,
                .filter = req.filter,
                .column_order = req.column_order,
                .rules = zpq.core.meaning.Rules.flags,
            });
            qa.plan_source = engine.meaning_plan.source(&parsed);
            const response = try runAggregate(io, allocator, env, pool, qa, result_cap, null);
            const p = profiler orelse return response;
            return attachProfile(io, allocator, env, pool, p, trace, budget, result_cap, response);
        }
        if (qa.kind() != .rows) {
            const response = try runAggregate(io, allocator, env, pool, qa, result_cap, null);
            const p = profiler orelse return response;
            return attachProfile(io, allocator, env, pool, p, trace, budget, result_cap, response);
        }
        if (qa.output != null) {
            const response = try runWrite(io, allocator, env, pool, qa, staged);
            const p = profiler orelse return response;
            return attachProfile(io, allocator, env, pool, p, trace, budget, result_cap, response);
        }
        if (columns != null) {
            var registry = persistentPoolAdapter(pool);
            var diag: Diag = .{};
            qa.diag = &diag;
            _ = engine.runPrintSink(.{ .gpa = allocator, .env = env, .io = io, .pool_registry = &registry, .meta_cache = pool.metaCache(), .worker_io = pool.worker_io }, qa, .jsonl, null, -1, 0, null) catch |err| return engineError(allocator, err, &diag);
            return allocator.dupe(u8, "{}");
        }
        const f = legacy orelse return rejectResponse(
            allocator,
            "bad_request",
            "NoOperation",
            "expected",
            "aggregate, group_by or output_url",
        );
        return f(allocator, env, if (req.inputs.len > 0) req.inputs[0] else null, qa.filter, body);
    }

    // Not a JSON object.
    const f = legacy orelse
        return std.fmt.allocPrint(allocator, "{{\"error\":\"bad_json\",\"reason\":\"NotAnObject\"}}", .{});
    return f(allocator, env, null, null, body);
}

// Each caller owns diagnostics and parsing state; concurrent requests must never share query state.
threadlocal var sql_message: [16 * 1024]u8 = undefined;
threadlocal var sql_message_len: usize = 0;

fn captureSqlMessage(message_in: []const u8) void {
    const message = zpq.frontend.withoutCommand(message_in);
    const n = @min(message.len, sql_message.len - sql_message_len);
    @memcpy(sql_message[sql_message_len..][0..n], message[0..n]);
    sql_message_len += n;
}

fn runSql(
    io: std.Io,
    allocator: std.mem.Allocator,
    env: std.process.Environ,
    pool: *PersistentPool,
    options: engine.QueryArgs,
    sql: []const u8,
    result_cap: ResultCap,
) ![]u8 {
    if (comptime !@hasDecl(zpq.core.expr.sql_parser, "parseSqlQuery")) {
        return rejectResponse(allocator, "engine", "SqlNotCompiledIn", "message", "SQL is not compiled in");
    } else {
        const captured: Captured = .begin();
        defer captured.end();
        var diag: Diag = .{};
        var parse_arena = std.heap.ArenaAllocator.init(allocator);
        defer parse_arena.deinit();
        var capped: Capped = .{ .parent = allocator, .cap = result_cap.memory() };
        const result_memory = capped.allocator();
        const sql_arena = parse_arena.allocator();
        var scratch: ScratchCharge = .{ .limit = options.max_memory };
        var top: SqlStages = .{ .io = io, .gpa = allocator, .result_memory = result_memory, .arena = sql_arena, .env = env, .pool = pool, .options = options, .diag = &diag, .scratch = &scratch };
        return result_cap.admit(allocator, top.runText(sql, .{}) catch |err| {
            if (capped.hit) return resultTooLarge(allocator, result_cap);
            if (err == error.OutOfMemory) return err;
            return explained(allocator, err, &diag);
        });
    }
}

/// Whether this program has the new engine: `route.zig` never picks it where there is no SQL parser.
const has_spine = @hasDecl(zpq.spine, "Query");

/// The new engine's answer to a request, or what it says about an error.
fn runSpine(
    io: std.Io,
    allocator: std.mem.Allocator,
    env: std.process.Environ,
    pool: *PersistentPool,
    options: engine.QueryArgs,
    req: *const request.Request,
    result_cap: ResultCap,
    columns: ?Columns,
    staged: ?*zpq.output_publication.OutputPublication,
    trace: ?*TraceTarget,
) ![]u8 {
    if (comptime !has_spine) unreachable else {
        const answers = @import("answer.zig");
        const captured: Captured = .begin();
        defer captured.end();
        var diag: Diag = .{};
        var capped: Capped = .{ .parent = allocator, .cap = result_cap.memory() };
        const setting: answers.Setting = .{
            .gpa = allocator,
            .io = io,
            .env = env,
            .connections = try pool.ensure(allocator),
            .pool = pool,
            .memory = options.max_memory,
            .workers = workersOf(options.parallelism, env),
            .scan_all = options.scan_all,
            .trust_stats = options.trust_stats,
            .admit = spineAdmission(pool, env, options.max_memory),
            .profiler = options.profiler,
            .trace = trace,
            .diag = &diag,
        };
        if (req.part) |*part| {
            const answer = runPart(setting, capped.allocator(), req.operation, part, result_cap) catch |err| {
                if (capped.hit) return resultTooLarge(allocator, result_cap);
                if (err == error.OutOfMemory) return err;
                if (err == error.ProfileUrlConflict) return refusedTrace(allocator, err);
                return withTypes(setting, part, err, try explained(allocator, err, &diag));
            };
            return result_cap.admit(allocator, answer);
        }
        const grouped = req.aggregate != null or req.group_by != null;
        const pieces = try flagPieces(allocator, req);
        defer if (pieces) |p| allocator.free(p);
        const answer = if (grouped and options.bloom_filters.len > 0)
            error.BloomFilterNeedsRows
        else if (columns) |taker|
            answers.arrow(setting, capped.allocator(), if (req.sql) |text| .{ .sql = text } else .{ .flags = flagsOf(req, pieces) }, taker.spine)
        else if (req.sql) |text|
            answers.sql(setting, capped.allocator(), text)
        else if (options.output) |path|
            answers.write(setting, allocator, flagsOf(req, pieces), .{
                .path = path,
                .codec = options.codec,
                .limit = options.max_memory_explicit,
                .parquet_version = options.parquet_version,
                .compress_priority = options.compress_priority,
                .row_group = options.row_group,
                .dictionary_blooms = options.bloom_filters_enabled,
                .blooms = options.bloom_filters,
                .fsync = options.fsync,
                .staged = staged,
                .max_result_bytes = result_cap.bytes,
            })
        else
            answers.aggregate(setting, capped.allocator(), flagsOf(req, pieces));
        return result_cap.admit(allocator, answer catch |err| {
            if (capped.hit or err == error.ResultTooLarge) return resultTooLarge(allocator, result_cap);
            if (err == error.OutOfMemory) return err;
            if (err == error.ProfileUrlConflict) return refusedTrace(allocator, err);
            return explained(allocator, err, &diag);
        });
    }
}

/// Where the trace of a query is to go. An upload replaces what is there, so none begins before it's known that the query
/// neither reads nor writes that object.
pub const TraceTarget = struct {
    url: []const u8,
    apart: bool = false,

    /// `error.ProfileUrlConflict` if one of `files` is the trace's object, however either is spelled.
    pub fn keepOff(to: *const TraceTarget, gpa: std.mem.Allocator, env: std.process.Environ, files: []const []const u8) !void {
        zpq.io.same_object.checkNotInput(gpa, env, to.url, files) catch |err|
            return if (err == error.InputOutputSame) error.ProfileUrlConflict else err;
    }
};

fn refusedTrace(allocator: std.mem.Allocator, err: anyerror) ![]u8 {
    if (err != error.ProfileUrlConflict) return err;
    return rejectResponse(allocator, "bad_request", "ProfileUrlConflict", "field", "profile_url");
}

/// The files that a request names beside an SQL text: its inputs, a pattern as it stands, its joins' tables and its output.
fn filesNamed(arena: std.mem.Allocator, req: *const request.Request, plan: ?*const engine.fanout_plan.Query) ![]const []const u8 {
    var files: std.ArrayList([]const u8) = .empty;
    try files.appendSlice(arena, req.inputs);
    if (req.part) |part| for (part.files) |file| try files.append(arena, file.path);
    if (req.output_url) |output| try files.append(arena, output);
    const joined = if (plan) |p| p.join else if (req.join) |value| try engine.fanout_plan.decodeJoin(arena, value) else null;
    if (joined) |join| try addTables(arena, &files, join);
    return files.items;
}

/// The files of a join, or of a table that is joined to others itself.
fn addTables(arena: std.mem.Allocator, files: *std.ArrayList([]const u8), joined: anytype) !void {
    if (@hasField(@TypeOf(joined), "build")) try addTables(arena, files, joined.build) else try files.append(arena, joined.path);
    for (joined.semis) |semi| try addTables(arena, files, semi.build);
    for (joined.dims) |dim| try addTables(arena, files, dim.build);
}

/// One worker's part of a query, or what there is to split of it.
fn runPart(setting: @import("answer.zig").Setting, memory: std.mem.Allocator, operation: request.Operation, part: *const request.Part, result_cap: ResultCap) ![]u8 {
    const answers = @import("answer.zig");
    // Before anything is read: whoever asks couldn't understand the answer.
    if (!std.mem.eql(u8, part.program, zpq.program)) return error.OtherProgram;
    var arena: std.heap.ArenaAllocator = .init(setting.gpa);
    defer arena.deinit();
    const question: zpq.spine.partial.Question = .{
        .text = if (part.sql) |text| .{ .sql = text } else .{ .flags = .{
            .inputs = &.{part.name.?},
            .aggregate = part.flags.?.aggregate,
            .filter = part.flags.?.filter,
            .group_by = part.flags.?.group_by,
            .names_by_text = true,
        } },
        .split = part.name,
        .program = part.program,
        .limit = part.limit,
        .admit = setting.admit,
        .settled = part.settled,
    };
    if (operation == .prepare_partial) {
        const names = try arena.allocator().alloc([]const u8, part.files.len);
        for (names, part.files) |*name, file| name.* = file.path;
        return answers.preparePartial(setting, memory, question, names, part.round, part.options);
    }
    const files = try piecesOf(arena.allocator(), part);
    return answers.partial(setting, memory, question, .{ .round = part.round, .index = part.index, .of = part.of, .files = files }, result_cap.bytes);
}

fn piecesOf(arena: std.mem.Allocator, part: *const request.Part) ![]const zpq.spine.partial.Piece {
    const pieces = try arena.alloc(zpq.spine.partial.Piece, part.files.len);
    for (pieces, part.files) |*piece, file| piece.* = .{
        .path = file.path,
        .span = .{ .start = file.start, .end = file.end, .of = file.of },
        .version = file.version,
    };
    return pieces;
}

/// `response` to an error, with `"schema"`: what the worker's own files store. Another worker's may store a column
/// otherwise, and all of them settle on a type with which there is no error. Nobody is told who was given the settled
/// types already, nor if the files can't be read.
fn withTypes(setting: @import("answer.zig").Setting, part: *const request.Part, err: anyerror, response: []u8) ![]u8 {
    if (part.settled != null) return response;
    switch (err) {
        error.OtherProgram, error.CannotSplit, error.NotPrepared, error.AnswerTooLarge, error.SourceChanged => return response,
        else => {},
    }
    var arena: std.heap.ArenaAllocator = .init(setting.gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const types = @import("answer.zig").typesOf(setting, a, try piecesOf(a, part)) catch return response;
    defer setting.gpa.free(response);
    return std.fmt.allocPrint(setting.gpa, "{s},\"schema\":\"{b64}\"}}", .{ response[0 .. response.len - 1], types });
}

/// One `spine.Piece` per input when a request specifies `row_groups`; null entries keep their whole file.
fn flagPieces(allocator: std.mem.Allocator, req: *const request.Request) !?[]const ?zpq.spine.Piece {
    const ranges = req.row_groups orelse return null;
    const out = try allocator.alloc(?zpq.spine.Piece, ranges.len);
    for (out, req.inputs, ranges) |*dst, path, maybe| {
        dst.* = if (maybe) |r| .{ .path = path, .span = .{ .start = r.start, .end = r.end, .of = r.of } } else null;
    }
    return out;
}

/// A request without SQL, in the words of the command line's flags.
fn flagsOf(req: *const request.Request, pieces: ?[]const ?zpq.spine.Piece) zpq.spine.FlagQuery {
    return .{
        .inputs = req.inputs,
        .names = req.columns,
        .select = req.select,
        .filter = req.filter,
        .group_by = req.group_by,
        .aggregate = req.aggregate,
        .pieces = pieces,
        // Only groups have an order to give. Without them earlier releases passed over it, so requests may still have it.
        .column_order = if (req.group_by != null) req.column_order else null,
    };
}

/// While it lasts, what this thread would print about a query goes into `sql_message`.
const Captured = struct {
    parser: @TypeOf(zpq.core.expr.sql_parser.diagnostic_fn),
    frontend: @TypeOf(zpq.frontend.diagnostic_fn),

    fn begin() Captured {
        const before: Captured = .{
            .parser = zpq.core.expr.sql_parser.diagnostic_fn,
            .frontend = zpq.frontend.diagnostic_fn,
        };
        zpq.core.expr.sql_parser.diagnostic_fn = captureSqlMessage;
        zpq.frontend.diagnostic_fn = captureSqlMessage;
        sql_message_len = 0;
        return before;
    }

    fn end(before: Captured) void {
        zpq.core.expr.sql_parser.diagnostic_fn = before.parser;
        zpq.frontend.diagnostic_fn = before.frontend;
    }
};

/// `engineError` with a `"message"`: what the command line says about the same error. Only while a `Captured` lasts.
fn explained(allocator: std.mem.Allocator, err: anyerror, diag: *const Diag) ![]u8 {
    zpq.frontend.queryError(err, diag);
    const base = try engineError(allocator, err, diag);
    defer allocator.free(base);
    var out: std.Io.Writer.Allocating = .init(allocator);
    defer out.deinit();
    try out.writer.writeAll(base[0 .. base.len - 1]);
    try out.writer.writeAll(",\"message\":");
    // A diagnostic ends with the newline the CLI prints it with; a JSON string has no use for it.
    const said = std.mem.trimEnd(u8, sql_message[0..sql_message_len], "\n");
    const message = if (said.len > 0) said else @errorName(err);
    try engine.writeRedactedJsonQuoted(&out.writer, message);
    try out.writer.writeByte('}');
    return out.toOwnedSlice();
}

/// The engine for a request, or the response that says by name why none takes it.
fn engineFor(
    allocator: std.mem.Allocator,
    env: std.process.Environ,
    pool: *const PersistentPool,
    req: *const request.Request,
    budget: usize,
) !union(enum) { engine: zpq.route.Engine, refused: []u8 } {
    const asked = zpq.route.forTests(env) catch |err| return .{ .refused = try engineError(allocator, err, &.{}) };
    if (req.part != null) {
        // A partial group request is specific to the new engine.
        return if (has_spine and asked != .today) .{ .engine = .spine } else .{ .refused = try engineError(allocator, error.UnsupportedQuery, &.{}) };
    }
    if (comptime !@hasDecl(zpq.core.expr.sql_parser, "parseSqlQuery")) {
        return .{ .engine = .today };
    } else {
        const captured: Captured = .begin();
        defer captured.end();
        var diag: Diag = .{};
        const statement: zpq.route.Statement = .{
            .query = if (req.sql) |sql| .{ .sql = sql } else .{ .flags = flagsOf(req, null) },
            .admit = spineAdmission(pool, env, budget),
        };
        const choice = zpq.route.choose(allocator, asked, gapsOf(req), statement, &diag) catch |err| {
            if (err == error.OutOfMemory) return error.OutOfMemory;
            return .{ .refused = try explained(allocator, err, &diag) };
        };
        return .{ .engine = choice.engine };
    }
}

/// Which requests write: rows go to `output_url`, and the trace of a query to `profile_url`. Any other request with one of
/// them is refused by name before anything is opened, so nobody gets an answer without the file, or a file and an error.
/// (`sql` and what a coordinator sends have their own fields, and `Request.parse` lets no `output_url` stand beside them.)
fn misplaced(req: *const request.Request, columns: bool) ?struct { reason: []const u8, field: []const u8 } {
    const folds = req.aggregate != null or req.group_by != null or req.plan != null;
    if (req.output_url != null) {
        if (columns) return .{ .reason = "ArrowOutputUrlConflict", .field = "output_url" };
        if (folds or req.operation != .query) return .{ .reason = "AggregateOutputUrlConflict", .field = "output_url" };
    }
    if (req.profile_url != null) {
        if (!zpq.profile.enabled) return .{ .reason = "ProfileNotCompiledIn", .field = "profile_url" };
        if (columns) return .{ .reason = "ArrowProfileUrlConflict", .field = "profile_url" };
        // The coordinator of joins sends its whole request along with `prepare_aggregate`, which uploads nothing.
        if (req.operation == .query and !folds and req.sql == null and req.output_url == null)
            return .{ .reason = "NothingToProfile", .field = "profile_url" };
    }
    return null;
}

/// What a request asks for beside its query that not every engine can do.
fn gapsOf(req: *const request.Request) zpq.route.Gaps {
    // What a coordinator sends is one thing with whatever comes along with it.
    if (req.plan != null or req.operation == .prepare_aggregate or req.operation.isPartial()) return .initOne(.legacy_worker);
    return .empty;
}

/// How many workers the new engine gets: as many as the request says, or else what the computer has.
fn workersOf(asked: usize, env: std.process.Environ) usize {
    return if (asked > 0) asked else zpq.core.system.discoverAvailableParallelism(env);
}

/// How one SQL text of a request runs, beyond the request's own options.
const SqlRun = struct {
    /// A stage: the rows go into this scratch Parquet file, not the response.
    out: ?[]const u8 = null,
    /// zpq's own text over queries already admitted (`setops.Origin.generated`), held to no depth limit.
    internal: bool = false,
    /// A plan a stage rule built from the parse tree (`stage_plan.Action.bound`): nothing left to parse or stage.
    prebuilt: ?*const zpq.core.expr.sql_parser.ParsedQuery = null,
    in_stage_rewrite: bool = false,
    preserve_required_i64: bool = false,

    fn admission(run: SqlRun, pool: *const PersistentPool, env: std.process.Environ, options: engine.QueryArgs) zpq.core.expr.sql_parser.Admit {
        if (run.internal) return .{ .limits = .{ .max_expression_depth = std.math.maxInt(u32) } };
        return sqlAdmission(pool, env, options);
    }
};

/// A request's multi-stage SQL (CTEs, derived tables, set operations, windows), as the CLI runs it: `engine.stages`
/// plans the stages, and every text it hands back (a stage, the final query, a rewrite) comes through `runText` again.
/// Stages go to scratch Parquet files on disk, never the in-memory store, and read S3 through the request's pool.
const SqlStages = struct {
    io: std.Io,
    gpa: std.mem.Allocator,
    result_memory: std.mem.Allocator,
    arena: std.mem.Allocator,
    env: std.process.Environ,
    pool: *PersistentPool,
    options: engine.QueryArgs,
    diag: *Diag,
    scratch: *ScratchCharge,
    run: SqlRun = .{},
    /// A CTE's scratch directory while its stages run: a branch there keeps its required INT64 columns.
    cte_dir: ?[]const u8 = null,
    names: zpq.frontend.ColumnNames = undefined,
    /// The response the last query of this text built (`finish`, a rewrite or a bound plan).
    answer: ?[]u8 = null,

    fn runText(self: *SqlStages, sql: []const u8, run: SqlRun) ![]u8 {
        if (run.prebuilt != null) return self.execute(sql, run);
        var inner = self.*;
        inner.run = run;
        inner.cte_dir = null;
        inner.answer = null;
        var schemas: engine.join.LocalSchemas = .{ .arena = self.arena, .ctx = .{ .gpa = self.gpa, .io = self.io, .env = self.env, .diag = self.diag } };
        defer schemas.deinit();
        inner.names = .{ .schemas = &schemas, .io = self.io, .env = self.env, .diag = self.diag };
        const threads = if (self.options.parallelism > 0) self.options.parallelism else zpq.core.system.discoverAvailableParallelism(self.env);
        errdefer if (inner.answer) |built| self.result_memory.free(built);
        const outcome = try engine.stages.dispatch(.{
            .gpa = self.gpa,
            .io = self.io,
            .env = self.env,
            .diag = self.diag,
            .arena = self.arena,
            .raw_query = sql,
            // A stage's own stages keep their scratch beside its file, inside the outer scratch directory.
            .output = run.out,
            .explain = false,
            .max_memory = self.options.max_memory,
            .internal_text = run.internal,
            .preserve_required_i64 = run.preserve_required_i64,
            .in_stage_rewrite = run.in_stage_rewrite,
            .admit = run.admission(self.pool, self.env, self.options),
            .stager = .{ .ptr = &inner, .stage = stage, .finish = finish, .say = captureSqlMessage, .threads = threads },
            .host = .{
                .ctx = &inner,
                .run_rewritten = runRewritten,
                .run_bound = runBound,
                .table_columns = tableColumns,
                .set_cte_dir = setCteDir,
                .set_mem_store = setMemStore,
            },
            .threads = threads,
        });
        if (!outcome.handled) return self.execute(outcome.query, run);
        return inner.answer orelse self.gpa.alloc(u8, 0);
    }

    fn execute(self: *SqlStages, sql: []const u8, run: SqlRun) ![]u8 {
        var registry = persistentPoolAdapter(self.pool);
        const ctx: engine.Context = .{
            .gpa = self.gpa,
            .env = self.env,
            .io = self.io,
            .diag = self.diag,
            .pool_registry = &registry,
            .meta_cache = self.pool.metaCache(),
            .worker_io = self.pool.worker_io,
        };
        const query: SqlQuery = .{ .ctx = ctx, .stages = self, .out = run.out };
        return engine.sql_open.run([]u8, .{
            .ctx = ctx,
            .arena = self.arena,
            .sql = sql,
            .prebuilt = run.prebuilt,
            .admit = run.admission(self.pool, self.env, self.options),
            .max_memory = self.options.max_memory,
            // A stage's file and the response are built anew by each attempt; an embedder's sink has taken what it got.
            .output = if (run.out == null and self.options.columnar_sink != null) .shared else .own,
            .threads = self.options.parallelism,
            .stage = run.out != null,
        }, query, executeBound);
    }

    fn stage(ptr: *anyopaque, sql: []const u8, out: []const u8, leaf: bool) anyerror!void {
        const self: *SqlStages = @ptrCast(@alignCast(ptr));
        // A runner that thinks its stages are in memory has not made the directory.
        if (std.fs.path.dirname(out)) |dir| if (dir.len > 0) try engine.setops.ensureScratchDir(self.io, dir);
        const keep_i64 = leaf and self.cte_dir != null and self.run.preserve_required_i64;
        // A stage's text writes its file and answers nothing to free.
        _ = try self.runText(sql, .{ .out = out, .internal = !leaf, .in_stage_rewrite = self.run.in_stage_rewrite, .preserve_required_i64 = keep_i64 });
        try self.scratch.charge(self.io, self.arena, out);
    }

    fn finish(ptr: *anyopaque, sql: []const u8, origin: engine.setops.Origin) anyerror!void {
        const self: *SqlStages = @ptrCast(@alignCast(ptr));
        var run = self.run;
        run.internal = origin == .generated;
        run.preserve_required_i64 = false;
        // A window runner writes its passes beside its input stage, outside `stage`.
        try self.scratch.charge(self.io, self.arena, null);
        self.answer = try self.runText(sql, run);
    }

    fn runRewritten(ctx: *anyopaque, sql: []const u8, preserve_required_i64: bool) anyerror!void {
        const self: *SqlStages = @ptrCast(@alignCast(ctx));
        self.answer = try self.runText(sql, .{ .out = self.run.out, .in_stage_rewrite = true, .preserve_required_i64 = preserve_required_i64 });
    }

    fn runBound(ctx: *anyopaque, plan: *const zpq.core.expr.sql_parser.ParsedQuery) anyerror!void {
        const self: *SqlStages = @ptrCast(@alignCast(ctx));
        self.answer = try self.runText("", .{ .out = self.run.out, .in_stage_rewrite = true, .prebuilt = plan });
    }

    fn tableColumns(ctx: *anyopaque, arena: std.mem.Allocator, table: []const u8) anyerror![]const []const u8 {
        const self: *SqlStages = @ptrCast(@alignCast(ctx));
        return zpq.frontend.ColumnNames.of(&self.names, arena, table);
    }

    fn setCteDir(ctx: *anyopaque, dir: ?[]const u8) void {
        const self: *SqlStages = @ptrCast(@alignCast(ctx));
        self.cte_dir = dir;
    }

    /// The store stays empty: every stage is written to disk, which each runner falls back to.
    fn setMemStore(_: *anyopaque, _: ?*engine.mem_stage.Store) void {}
};

/// What a request's staged files hold on disk, charged to its budget: a daemon's or a Lambda's /tmp is shared by every
/// request, so one large CTE may not fill it. Measured after each stage is written and before each final query, so a
/// single stage's write is not stopped part way.
const ScratchCharge = struct {
    limit: u64,
    /// The directories stages were written into; a nested one is counted with the one it is in.
    dirs: std.ArrayList([]const u8) = .empty,

    fn charge(self: *ScratchCharge, io: std.Io, arena: std.mem.Allocator, out: ?[]const u8) !void {
        return self.chargeDir(io, arena, std.fs.path.dirname(out orelse ""));
    }

    fn chargeDir(self: *ScratchCharge, io: std.Io, arena: std.mem.Allocator, added: ?[]const u8) !void {
        if (added) |dir| {
            for (self.dirs.items) |seen| {
                if (std.mem.eql(u8, seen, dir)) break;
            } else try self.dirs.append(arena, try arena.dupe(u8, dir));
        }
        var held: u64 = 0;
        for (self.dirs.items) |dir| {
            const nested = for (self.dirs.items) |outer| {
                if (dir.len > outer.len and std.mem.startsWith(u8, dir, outer) and dir[outer.len] == '/') break true;
            } else false;
            if (nested) continue;
            // A runner that has finished removed its directory.
            var d = std.Io.Dir.cwd().openDir(io, dir, .{ .iterate = true }) catch continue;
            defer d.close(io);
            var walker = try d.walk(arena);
            defer walker.deinit();
            while (try walker.next(io)) |entry| if (entry.kind == .file) {
                held += (entry.dir.statFile(io, entry.basename, .{}) catch continue).size;
            };
        }
        if (held <= self.limit) return;
        var buf: [160]u8 = undefined;
        captureSqlMessage(std.fmt.bufPrint(&buf, "sql: the query's staged files hold {d} bytes, more than its budget of {d}\n", .{ held, self.limit }) catch "");
        return error.ScratchTooLarge;
    }
};

/// Run a stage's query into the scratch Parquet file `out`, as the CLI writes one (`stageOptions`).
fn writeStage(ctx: engine.Context, args: engine.QueryArgs, out: []const u8) ![]u8 {
    var qa = args;
    const order = qa.row_order;
    var publication: zpq.output_publication.OutputPublication = .{ .fsync = false };
    defer publication.abort();
    qa.output = try publication.prepare(ctx.io, out, qa.inputs);
    qa.output_fd = publication.fd orelse return error.BadOutputUrl;
    qa.output_restartable = true;
    qa.stage_timestamps = true;
    qa.typed_answer = true;
    qa.columnar_sink = null;
    if (qa.kind() != .rows or (order.limit == null and order.offset == 0 and order.rows.len == 0)) {
        var result = try engine.runQuery(ctx, qa);
        result.deinit(ctx.gpa);
    } else {
        const limit: ?usize = if (order.limit) |n| @intCast(n) else null;
        _ = try engine.runPrintTo(ctx, qa, .parquet, limit, qa.output_fd.?, @intCast(order.offset));
    }
    try publication.commit(ctx.io);
    return ctx.gpa.alloc(u8, 0);
}

/// The largest response the Lambda Runtime API takes (6 MB), less room for the envelope.
const lambda_result_cap = 6 * 1000 * 1000 - 64 * 1024;
/// The least an inline answer may take by default off Lambda (`max_result_bytes` sets it per request).
const default_result_floor = 1 << 30;

/// The most an inline answer may take, and whether that is Lambda's limit (which `max_result_bytes` cannot raise).
const ResultCap = struct {
    bytes: usize,
    lambda: bool,

    /// An answer returned inline is built whole, beside the query. On Lambda it can be no larger than the 6 MB a
    /// response may be (a larger one was posted and refused, with no reason given), whatever the request asks for.
    /// Elsewhere the floor of 1 GiB keeps every answer an embedding host took before (built three times over then, once
    /// now) under a budget set for the scan, not the answer.
    fn of(asked: ?usize, budget: usize, lambda: bool) ResultCap {
        if (lambda) return .{ .bytes = @min(asked orelse lambda_result_cap, lambda_result_cap), .lambda = true };
        return .{ .bytes = asked orelse @max(budget, default_result_floor), .lambda = false };
    }

    /// What building an answer of `bytes` may hold: a growing buffer has slack past what it holds, and the old and
    /// the new one both while it moves, so a cap on what is held would refuse answers well under `bytes`.
    fn memory(self: ResultCap) usize {
        return self.bytes *| 3;
    }

    /// `response`, or `resultTooLarge` in its place when it is longer than the cap.
    fn admit(self: ResultCap, allocator: std.mem.Allocator, response: []u8) ![]u8 {
        if (response.len <= self.bytes) return response;
        allocator.free(response);
        return resultTooLarge(allocator, self);
    }
};

/// An allocator that holds at most `cap` bytes at once: an answer built for the response on it fails as too large
/// (`resultTooLarge`) rather than growing without bound, as one built whole three times over did.
const Capped = struct {
    parent: std.mem.Allocator,
    cap: usize,
    held: usize = 0,
    /// Some allocation was refused for the cap.
    hit: bool = false,

    fn allocator(self: *Capped) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn admit(self: *Capped, more: usize) bool {
        if (self.held +| more > self.cap) {
            self.hit = true;
            return false;
        }
        return true;
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *Capped = @ptrCast(@alignCast(ctx));
        if (!self.admit(len)) return null;
        const p = self.parent.rawAlloc(len, alignment, ra) orelse return null;
        self.held += len;
        return p;
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) bool {
        const self: *Capped = @ptrCast(@alignCast(ctx));
        if (new_len > memory.len and !self.admit(new_len - memory.len)) return false;
        if (!self.parent.rawResize(memory, alignment, new_len, ra)) return false;
        self.held = self.held - memory.len + new_len;
        return true;
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
        const self: *Capped = @ptrCast(@alignCast(ctx));
        if (new_len > memory.len and !self.admit(new_len - memory.len)) return null;
        const p = self.parent.rawRemap(memory, alignment, new_len, ra) orelse return null;
        self.held = self.held - memory.len + new_len;
        return p;
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *Capped = @ptrCast(@alignCast(ctx));
        self.held -|= memory.len;
        self.parent.rawFree(memory, alignment, ra);
    }
};

fn resultTooLarge(allocator: std.mem.Allocator, cap: ResultCap) ![]u8 {
    const hint = if (cap.lambda)
        "a Lambda response holds at most 6 MB: write the answer to output_url"
    else
        "raise the request's max_result_bytes (a byte count) past this answer, or write the answer to output_url";
    return std.fmt.allocPrint(
        allocator,
        "{{\"error\":\"result_too_large\",\"reason\":\"ResultTooLarge\",\"max_result_bytes\":{d}," ++
            "\"hint\":\"{s}\"}}",
        .{ cap.bytes, hint },
    );
}

/// A SQL request's query, run once `engine.sql_open` has bound it.
const SqlQuery = struct {
    ctx: engine.Context,
    stages: *const SqlStages,
    out: ?[]const u8,
};

/// How a SQL request's text is admitted: the depth the context or the operator allows (and the one that names it, for
/// the refusal), and the memory the request may hold.
fn sqlAdmission(
    pool: *const PersistentPool,
    env: std.process.Environ,
    options: engine.QueryArgs,
) zpq.core.expr.sql_parser.Admit {
    const setting = zpq.core.system.winEnvValue(env, "ZPQ_MAX_EXPRESSION_DEPTH");
    const operator = if (setting) |v| zpq.core.limits.parseDepth(v) else null;
    return .{
        .limits = .{
            .max_expression_depth = pool.max_expression_depth orelse operator orelse
                zpq.core.limits.default.max_expression_depth,
        },
        .max_memory = options.max_memory,
        .knob = if (pool.max_expression_depth != null) .option else .setting,
    };
}

/// The same for the new engine, which is told where the parser's words go. Only while a `Captured` lasts.
fn spineAdmission(pool: *const PersistentPool, env: std.process.Environ, memory: usize) zpq.spine.Admit {
    var admit = sqlAdmission(pool, env, .{ .inputs = &.{}, .max_memory = memory });
    admit.report = zpq.core.expr.sql_parser.diagnostic_fn;
    return admit;
}

fn executeBound(query: SqlQuery, b: engine.sql_open.Bound) ![]u8 {
    const ctx = query.ctx;
    const allocator = ctx.gpa;
    const result_memory = query.stages.result_memory;
    const pq = b.pq;
    if (b.scratch) |dir| try query.stages.scratch.chargeDir(ctx.io, query.stages.arena, dir);
    var qa = query.stages.options;
    qa.inputs = b.inputs;
    // A coordinator's pins (`source_snapshots`) are checked against fresh footers, never the binder's.
    if (qa.source_snapshots == null) qa.remote_footers = b.remote_footers;
    if (qa.source_snapshots == null) qa.remote_read_policies = b.remote_read_policies;
    qa.replicated_join_limit = if (b.remote_join) qa.max_memory else null;
    qa.plan_source = b.plan_source;
    qa.filter = pq.filter_str;
    qa.select = pq.select_str;
    qa.select_cols = pq.select_cols;
    qa.row_order = .of(pq.result_order);
    qa.empty_scalar = pq.group_by_str == null and (pq.result_order.limit == 0 or pq.result_order.offset > 0);
    qa.quiet_diagnostics = true;
    qa.diag = ctx.diag;
    if (query.out) |out| return writeStage(ctx, qa, out);
    if (qa.columnar_sink != null) {
        if (qa.kind() != .rows) {
            var result = try engine.runQuery(ctx, qa);
            defer result.deinit(allocator);
        } else {
            _ = try engine.runPrintSink(ctx, qa, .jsonl, if (pq.result_order.limit) |n| @intCast(n) else null, -1, @intCast(pq.result_order.offset), null);
        }
        return allocator.dupe(u8, "{}");
    }
    var out: std.Io.Writer.Allocating = .init(result_memory);
    defer out.deinit();
    try out.writer.writeAll("{\"ok\":true,\"ndjson\":\"");
    // Quoted into the response as they are printed: an NDJSON copy beside it held the answer twice, under one cap.
    var quote_buf: [4096]u8 = undefined;
    var rows: JsonQuoting = .init(&out.writer, &quote_buf);
    var decimal: engine.DecimalColumns = .{ .gpa = allocator };
    defer decimal.deinit();
    if (qa.kind() != .rows) {
        qa.text_output = .{ .format = .jsonl, .sink = &rows.writer };
        var result = try engine.runQuery(ctx, qa);
        defer result.deinit(allocator);
        const answer = result.aggregate.output;
        for (result.aggregate.answer_types, 0..) |ty, ci| if (ty.decimal) {
            const name = if (answer.group_cols) |cols| cols[ci] else answer.aggs[ci].alias;
            try decimal.names.append(allocator, try allocator.dupe(u8, name));
        };
    } else {
        qa.decimal_columns = &decimal;
        _ = try engine.runPrintSink(
            ctx,
            qa,
            .jsonl,
            if (pq.result_order.limit) |n| @intCast(n) else null,
            1,
            @intCast(pq.result_order.offset),
            &rows.writer,
        );
    }
    try rows.finish();
    try out.writer.writeByte('"');
    try writeDecimalList(&out.writer, decimal.names.items);
    try zpq.route.writeNameForTests(&out.writer, .today);
    try out.writer.writeAll("}");
    return out.toOwnedSlice();
}

/// Bytes of the request echoed into a profile's metadata.
const MAX_PROFILE_QUERY: usize = 4096;

/// `response` (a JSON object) with the profile summary added as `"profile"`, and, given `profile_url`, the trace
/// uploaded there and reported as `"profile_trace"`. The summary is bounded (see `profile_summary.writeJson`), a few KB
/// against Lambda's 6 MB response limit; the trace, which grows with the query, never rides in the response and is
/// capped at `profile.traceBytesFor(budget)`. Profiling never fails the query: whatever goes wrong here is reported
/// in the response, or at worst the answer goes back without its profile. That is also what happens if the two don't fit
/// under `cap` together: `"profile_omitted":true` then says so, if at least that fits. Consumes `response`.
fn attachProfile(
    io: std.Io,
    allocator: std.mem.Allocator,
    env: std.process.Environ,
    pool: *PersistentPool,
    p: *zpq.profile.Profiler,
    trace: ?TraceTarget,
    budget: usize,
    cap: ResultCap,
    response: []u8,
) []u8 {
    p.finish();
    const body = std.mem.trimEnd(u8, response, " \r\n\t");
    if (body.len == 0 or body[body.len - 1] != '}') return response;

    const longer = writeProfiled(io, allocator, env, pool, p, trace, budget, cap, body) catch return response;
    allocator.free(response);
    return longer;
}

/// `error.TooLarge` if nothing about a profile fits under `cap`.
fn writeProfiled(
    io: std.Io,
    allocator: std.mem.Allocator,
    env: std.process.Environ,
    pool: *PersistentPool,
    p: *zpq.profile.Profiler,
    trace: ?TraceTarget,
    budget: usize,
    cap: ResultCap,
    body: []const u8,
) ![]u8 {
    var arena_state: std.heap.ArenaAllocator = .init(allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    // Each into a buffer of its own, so a failure part way leaves no half-written member behind.
    var profile: std.Io.Writer.Allocating = .init(arena);
    try profile.writer.writeAll(",\"profile\":");
    const head = profile.written().len;
    summaryJson(allocator, p, &profile.writer) catch |err| {
        profile.shrinkRetainingCapacity(head);
        try profile.writer.print("{{\"error\":\"{s}\"}}", .{@errorName(err)});
    };
    const omitted = ",\"profile_omitted\":true";
    var traced: std.Io.Writer.Allocating = .init(arena);
    if (trace) |to| {
        const w = &traced.writer;
        try w.writeAll(",\"profile_trace\":{\"url\":");
        try engine.writeRedactedJsonQuoted(w, zpq.core.remote_url.stripQuery(to.url));
        const most = comptime std.fmt.count(",\"bytes\":{d},\"omitted_events\":{d}}}", .{ std.math.maxInt(u64), std.math.maxInt(u64) });
        // No upload without room to tell of it.
        if (body.len + omitted.len + traced.written().len + most > cap.bytes) {
            traced.clearRetainingCapacity();
        } else if (uploadTrace(io, allocator, env, pool, p, to, zpq.profile.traceBytesFor(budget))) |st| {
            try w.print(",\"bytes\":{d},\"omitted_events\":{d}}}", .{ st.bytes, st.omitted });
        } else |err| {
            try w.print(",\"error\":\"{s}\"}}", .{@errorName(err)});
        }
    }
    for ([_][2][]const u8{
        .{ profile.written(), traced.written() },
        .{ omitted, traced.written() },
        .{ omitted, "" },
    }) |more| if (body.len + more[0].len + more[1].len <= cap.bytes)
        return std.mem.concat(allocator, u8, &.{ body[0 .. body.len - 1], more[0], more[1], "}" });
    return error.TooLarge;
}

fn summaryJson(allocator: std.mem.Allocator, p: *zpq.profile.Profiler, w: *std.Io.Writer) !void {
    const summary = try zpq.profile_summary.compute(allocator, p);
    try zpq.profile_summary.writeJson(summary, p, w);
}

/// PUT the Chrome trace, cut at `max_bytes`, to its target over the warm pool.
fn uploadTrace(
    io: std.Io,
    allocator: std.mem.Allocator,
    env: std.process.Environ,
    pool: *PersistentPool,
    p: *zpq.profile.Profiler,
    to: TraceTarget,
    max_bytes: usize,
) !zpq.profile.TraceStats {
    const url = s3.Url.parse(to.url) catch return error.BadProfileUrl;
    // The query failed before all its files were known, so this could be one of them.
    if (!to.apart) return error.InputsUnknown;
    var trace: std.Io.Writer.Allocating = .init(allocator);
    defer trace.deinit();
    const st = try p.writeTraceCapped(allocator, &trace.writer, max_bytes);
    var arena_state = std.heap.ArenaAllocator.init(allocator);
    defer arena_state.deinit();
    var creds = s3.Credentials.fromEnvForUrl(arena_state.allocator(), env, url) catch return error.NoCredentials;
    if (!creds.isAzure()) creds.path_style = true;
    const inner = try pool.ensureForBucket(allocator, creds, url.bucket);
    const resp = try s3.putViaPool(io, inner, arena_state.allocator(), creds, url, trace.written());
    if (resp.status != 200 and !(creds.isAzure() and resp.status == 201)) return error.TraceUploadFailed;
    return st;
}

/// The response for a failed query: the error, and the column or input file it is about when `diag` names one.
pub fn publicationError(allocator: std.mem.Allocator, err: anyerror) ![]u8 {
    return engineError(allocator, err, &.{});
}

/// How much of a query's budget request-built storage may draw: the budget less the profiler's buffers, which are held
/// beside the ledger and so are not the storage's to spend.
fn scratchLimit(budget: usize, reserved: usize) usize {
    return budget -| reserved;
}

/// A request's typed working storage: an arena whose backing blocks come from `backing` through a charge on `ledger`. The
/// arena obtains a block larger than what is asked of it (it grows each by half again, and keeps what it does not use), and
/// all of that stays live until it is destroyed, so it is the blocks that are charged: each is funded before it is
/// obtained, and the ledger holds exactly the arena's live backing bytes, no byte twice, until `deinit` gives them back.
/// Built in place: the arena keeps a pointer to the charge beside it.
const TypedStorage = struct {
    charged: zpq.core.memory.Charged,
    arena: std.heap.ArenaAllocator,

    fn init(self: *TypedStorage, backing: std.mem.Allocator, ledger: *zpq.core.memory.SharedBudget) void {
        self.charged = .{ .child = backing, .budget = ledger };
        self.arena = std.heap.ArenaAllocator.init(self.charged.allocator());
    }

    fn deinit(self: *TypedStorage) void {
        self.arena.deinit();
    }

    fn allocator(self: *TypedStorage) std.mem.Allocator {
        return self.arena.allocator();
    }
};

const Partial = struct { args: engine.QueryArgs, members: []const u8 };

/// A partial aggregate's engine arguments and the plan members of its answer. Everything the partial holds beside its
/// query is built here, in `storage`: the parsed fragments, the join, the digest, an alignment's snapshots and the interval
/// filter on its key (a plan's decoded state and an explicit source-snapshot map are already in it). The engine's allowance,
/// and the replicated join's, are set once, after the last of it: `engine_budget`, the budget less the profiler's buffers,
/// less what the ledger then holds, so every retained byte is out of what the engine may spend and none is taken twice. A
/// ledger denial is an out-of-memory the caller names with `budgetRefusal`; any other error is the request's own.
fn partialArgs(storage: *TypedStorage, req: *const request.Request, qa: engine.QueryArgs, engine_budget: usize) !Partial {
    const arena = storage.allocator();
    const merged = try arena.create(engine.fanout_plan.Mergeable);
    merged.* = try engine.fanout_plan.mergeable(arena, req.aggregate.?, req.group_by, req.filter);
    if (req.join) |value| merged.query.join = try engine.fanout_plan.decodeJoin(arena, value);
    // The digest hashes the plan as it writes it; only the walk of the plan is held, and it is freed before the share is set.
    var scratch = std.heap.ArenaAllocator.init(storage.charged.allocator());
    const members = engine.fanout_plan.partialMembers(arena, scratch.allocator(), merged.*) catch |err| {
        scratch.deinit();
        return err;
    };
    scratch.deinit();
    var pa = qa;
    if (req.alignment) |value| {
        const selection = try engine.fanout_plan.decodeAlignment(arena, value);
        if (selection.probes.len != pa.inputs.len or pa.row_groups == null) return error.AlignedJoinBadRange;
        for (pa.row_groups.?) |r| if (r == null or r.?.of != null) return error.AlignedJoinBadRange;
        pa.aligned_join = selection;
        pa.input_snapshots = selection.probes;
        merged.query.filter = try engine.fanout_plan.intervalFilter(arena, merged.query.filter, merged.query.join.?.fk, selection.low, selection.high);
    }
    pa.plan_source = try engine.meaning_plan.fromSyntax(arena, &merged.query, zpq.core.meaning.Rules.flags, .{}, null);
    pa.filter = null;
    pa.max_memory = engineShare(engine_budget, 0, storage.charged.budget.used.load(.monotonic)) orelse return error.ExceededMemoryBudget;
    if (req.join != null) pa.replicated_join_limit = @min(64 << 20, pa.max_memory / 8);
    return .{ .args = pa, .members = members };
}

/// What the engine may spend of a query's budget: the budget less the profiler's buffers and less what the request holds
/// beside the query (a decoded plan, a partial's parsed fragments), or null when the request holds something and nothing
/// is left for the query.
fn engineShare(budget: usize, reserved: usize, held: usize) ?usize {
    const left = budget -| reserved -| held;
    return if (held > 0 and left == 0) null else left;
}

test "the engine runs on the budget less the profiler's buffers and what the request holds beside it" {
    try std.testing.expectEqual(@as(?usize, 90), engineShare(100, 10, 0));
    try std.testing.expectEqual(@as(?usize, 60), engineShare(100, 10, 30));
    try std.testing.expectEqual(@as(?usize, 100), engineShare(100, 0, 0));
    // Nothing left after what the request holds: refused, not run on a budget of nothing.
    try std.testing.expectEqual(@as(?usize, null), engineShare(100, 10, 90));
    try std.testing.expectEqual(@as(?usize, null), engineShare(100, 0, 100));
    try std.testing.expectEqual(@as(?usize, null), engineShare(100, 0, 101));
    // A request that holds nothing keeps the answer it always had, a profiler reservation past the budget included.
    try std.testing.expectEqual(@as(?usize, 0), engineShare(100, 200, 0));
}

test "scratch storage draws from the budget less the profiler's buffers" {
    try std.testing.expectEqual(@as(usize, 100), scratchLimit(100, 0));
    try std.testing.expectEqual(@as(usize, 60), scratchLimit(100, 40));
    try std.testing.expectEqual(@as(usize, 0), scratchLimit(100, 100));
    try std.testing.expectEqual(@as(usize, 0), scratchLimit(100, 400));
}

/// An aligned partial of `probes` inputs, each one row group, with a probe snapshot apiece: what `decodeAlignment` holds is
/// the size of the list.
fn alignedBody(a: std.mem.Allocator, probes: usize, max_memory: usize, aligned: bool) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(a);
    const w = &out.writer;
    try w.print("{{\"operation\":\"{s}\",\"plan_version\":1,\"max_memory\":{d},\"partial\":{{\"inputs\":[", .{ if (aligned) "partial_aligned_join_aggregate" else "partial_join_aggregate", max_memory });
    for (0..probes) |i| try w.print("{s}\"f{d}.parquet\"", .{ if (i == 0) "" else ",", i });
    try w.writeAll("],\"row_groups\":[");
    for (0..probes) |i| try w.print("{s}[0,1]", .{if (i == 0) "" else ","});
    try w.writeAll("],\"aggregate\":\"count(*) AS n\",\"join\":{\"kind\":\"inner\",\"fk\":\"k\",\"build\":{\"path\":\"b.parquet\",\"key\":\"k\"}}");
    if (aligned) {
        try w.writeAll(",\"alignment\":{\"low\":1,\"high\":9,\"build\":{\"start\":0,\"end\":1},\"build_snapshot\":{\"etag\":\"e\",\"size\":100},\"probes\":[");
        for (0..probes) |i| try w.print("{s}{{\"etag\":\"e{d}\",\"size\":100}}", .{ if (i == 0) "" else ",", i });
        try w.writeAll("]}");
    }
    try w.writeAll("}}");
    return out.toOwnedSlice();
}

const Setup = struct {
    request: request.Request,
    ledger: zpq.core.memory.SharedBudget,
    storage: TypedStorage,

    fn init(self: *Setup, backing: std.mem.Allocator, body: []const u8, limit: usize) !void {
        var field: []const u8 = "";
        self.request = try request.Request.parse(backing, body, &field);
        self.ledger = .{ .limit = limit };
        self.storage.init(backing, &self.ledger);
    }

    fn deinit(self: *Setup) void {
        self.storage.deinit();
        self.request.deinit();
    }

    /// The partial as the handler sets it up, with `engine_budget` the budget less the profiler's buffers.
    fn run(self: *Setup, engine_budget: usize) !Partial {
        const qa: engine.QueryArgs = .{ .inputs = self.request.inputs, .row_groups = self.request.row_groups, .max_memory = engine_budget };
        return partialArgs(&self.storage, &self.request, qa, engine_budget);
    }
};

test "an aligned partial's engine and replica allowances are set after the last allocation it retains, and a denial is the budget's" {
    const a = std.testing.allocator;
    const engine_budget: usize = 100 << 20;
    const probes = 1500;

    // The same partial without an alignment holds the fragments, the join and their digest: the engine gets what is left.
    var plain: Setup = undefined;
    const plain_body = try alignedBody(a, probes, engine_budget, false);
    defer a.free(plain_body);
    try plain.init(a, plain_body, std.math.maxInt(usize));
    defer plain.deinit();
    const plain_partial = try plain.run(engine_budget);
    const plain_used = plain.ledger.used.load(.monotonic);
    try std.testing.expect(plain_used > 0);
    try std.testing.expectEqual(engine_budget - plain_used, plain_partial.args.max_memory);

    // With an alignment it also holds the snapshot list and the interval filter, a list as long as the probes: the
    // allowances come from what the ledger holds once all of it is built, not from before it.
    var aligned: Setup = undefined;
    const aligned_body = try alignedBody(a, probes, engine_budget, true);
    defer a.free(aligned_body);
    try aligned.init(a, aligned_body, std.math.maxInt(usize));
    defer aligned.deinit();
    const partial = try aligned.run(engine_budget);
    const used = aligned.ledger.used.load(.monotonic);
    try std.testing.expect(used >= plain_used + probes * @sizeOf(engine.types.SourceSnapshot));
    try std.testing.expectEqual(engine_budget - used, partial.args.max_memory);
    try std.testing.expect(partial.args.max_memory < plain_partial.args.max_memory);
    try std.testing.expectEqual(@min(64 << 20, partial.args.max_memory / 8), partial.args.replicated_join_limit);
    try std.testing.expect(partial.args.aligned_join != null and partial.args.input_snapshots.?.len == probes);

    // A budget that holds the partial but not its alignment refuses at the alignment, by the budget's name.
    var tight: Setup = undefined;
    try tight.init(a, aligned_body, plain_used + 1024);
    defer tight.deinit();
    const denied = tight.run(engine_budget);
    try std.testing.expectError(error.OutOfMemory, denied);
    try std.testing.expect(tight.storage.charged.refused.load(.monotonic));
    const refusal = try budgetRefusal(a, &tight.storage.charged, error.OutOfMemory);
    defer a.free(refusal);
    try std.testing.expect(std.mem.indexOf(u8, refusal, "\"reason\":\"ExceededMemoryBudget\"") != null);

    // The engine is refused, by the same name, when what the partial holds leaves it nothing, and exactly at the edge.
    var edge: Setup = undefined;
    try edge.init(a, aligned_body, std.math.maxInt(usize));
    defer edge.deinit();
    try std.testing.expectError(error.ExceededMemoryBudget, edge.run(used));
    const named = try budgetRefusal(a, &edge.storage.charged, error.ExceededMemoryBudget);
    defer a.free(named);
    try std.testing.expect(std.mem.indexOf(u8, named, "\"reason\":\"ExceededMemoryBudget\"") != null);
    var one: Setup = undefined;
    try one.init(a, aligned_body, std.math.maxInt(usize));
    defer one.deinit();
    try std.testing.expectEqual(@as(usize, 1), (try one.run(used + 1)).args.max_memory);
}

test "an aligned partial's allocation errors that are not the budget's stay the process's own" {
    const a = std.testing.allocator;
    const body = try alignedBody(a, 40, 100 << 20, true);
    defer a.free(body);
    var survived: usize = 0;
    for (0..60) |fail_at| {
        var field: []const u8 = "";
        var req = try request.Request.parse(a, body, &field);
        defer req.deinit();
        var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = fail_at });
        var ledger: zpq.core.memory.SharedBudget = .{ .limit = std.math.maxInt(usize) };
        var storage: TypedStorage = undefined;
        storage.init(failing.allocator(), &ledger);
        defer storage.deinit();
        const qa: engine.QueryArgs = .{ .inputs = req.inputs, .row_groups = req.row_groups, .max_memory = 100 << 20 };
        if (partialArgs(&storage, &req, qa, 100 << 20)) |_| {
            survived += 1;
        } else |err| {
            // The allocator failed, not the ledger: the error comes back as it is, never as the budget's.
            try std.testing.expectEqual(error.OutOfMemory, err);
            try std.testing.expect(!storage.charged.refused.load(.monotonic));
            try std.testing.expectError(error.OutOfMemory, budgetRefusal(a, &storage.charged, err));
        }
    }
    try std.testing.expect(survived > 0);
}

/// An allocator that counts what is live of what it handed out: the actual backing of whatever is built on it.
const LiveBytes = struct {
    child: std.mem.Allocator,
    live: usize = 0,

    fn allocator(self: *LiveBytes) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *LiveBytes = @ptrCast(@alignCast(ctx));
        const p = self.child.rawAlloc(len, alignment, ret) orelse return null;
        self.live += len;
        return p;
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const self: *LiveBytes = @ptrCast(@alignCast(ctx));
        if (!self.child.rawResize(memory, alignment, new_len, ret)) return false;
        self.live = self.live - memory.len + new_len;
        return true;
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const self: *LiveBytes = @ptrCast(@alignCast(ctx));
        const p = self.child.rawRemap(memory, alignment, new_len, ret) orelse return null;
        self.live = self.live - memory.len + new_len;
        return p;
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const self: *LiveBytes = @ptrCast(@alignCast(ctx));
        self.live -= memory.len;
        self.child.rawFree(memory, alignment, ret);
    }
};

/// An allocator that adds up what it is asked for: the logical size of what is built on it.
const Requested = struct {
    child: std.mem.Allocator,
    bytes: usize = 0,

    fn allocator(self: *Requested) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *Requested = @ptrCast(@alignCast(ctx));
        const p = self.child.rawAlloc(len, alignment, ret) orelse return null;
        self.bytes += len;
        return p;
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const self: *Requested = @ptrCast(@alignCast(ctx));
        return self.child.rawResize(memory, alignment, new_len, ret);
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const self: *Requested = @ptrCast(@alignCast(ctx));
        return self.child.rawRemap(memory, alignment, new_len, ret);
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const self: *Requested = @ptrCast(@alignCast(ctx));
        self.child.rawFree(memory, alignment, ret);
    }
};

const wire_fixture = "ci/fixtures/parquet/full_match.parquet";

/// A version 2 plan of `conjuncts` comparisons under one AND, counting rows: a big, shallow list. `tail` is another node
/// after the AND.
fn wideFilterText(a: std.mem.Allocator, conjuncts: usize, tail: []const u8) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(a);
    const w = &out.writer;
    try w.writeAll("{\"aggregate\":true,\"nodes\":[");
    for (0..conjuncts) |_| try w.writeAll("[\"cmp\",\"n\",false,\"Gt\",\"0\"],");
    try w.writeAll("[\"and\",[");
    for (0..conjuncts) |i| try w.print("{s}{d}", .{ if (i == 0) "" else ",", i });
    try w.print("]]{s}],\"calls\":[{{\"func\":\"count\",\"alias\":\"a\"}}],\"filter\":{d}}}", .{ tail, conjuncts });
    return out.toOwnedSlice();
}

/// The live backing bytes of decoding `plan` (version 2) into typed storage with no limit, up to its end or its first fault.
fn planBacking(a: std.mem.Allocator, plan: []const u8) !usize {
    var parsed = try std.json.parseFromSlice(std.json.Value, a, plan, .{});
    defer parsed.deinit();
    var live: LiveBytes = .{ .child = a };
    var ledger: zpq.core.memory.SharedBudget = .{ .limit = std.math.maxInt(usize) };
    var storage: TypedStorage = undefined;
    storage.init(live.allocator(), &ledger);
    defer storage.deinit();
    _ = engine.fanout_plan.decode(storage.allocator(), parsed.value, 2) catch {};
    return live.live;
}

test "typed storage is charged for the backing blocks it obtains, unused capacity included, and gives them back" {
    const a = std.testing.allocator;
    const plan = try wideFilterText(a, 3000, "");
    defer a.free(plan);
    const wrong = try wideFilterText(a, 3000, ",[\"bogus\"]");
    defer a.free(wrong);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, plan, .{});
    defer parsed.deinit();
    var parsed_wrong = try std.json.parseFromSlice(std.json.Value, a, wrong, .{});
    defer parsed_wrong.deinit();

    // With room to spare: the ledger holds exactly what is live, which is more than the decoder asked for.
    var live: LiveBytes = .{ .child = a };
    var ledger: zpq.core.memory.SharedBudget = .{ .limit = std.math.maxInt(usize) };
    var storage: TypedStorage = undefined;
    storage.init(live.allocator(), &ledger);
    var requested: Requested = .{ .child = storage.allocator() };
    _ = try engine.fanout_plan.decode(requested.allocator(), parsed.value, 2);
    const backing = live.live;
    try std.testing.expect(requested.bytes >= 3002 * @sizeOf(zpq.core.expr.syntax.Expr));
    try std.testing.expect(backing > requested.bytes);
    try std.testing.expectEqual(backing, ledger.used.load(.monotonic));
    // The engine's allowance is the budget less what is live, whatever the decoder asked for.
    try std.testing.expectEqual(@as(?usize, 4096), engineShare(backing + 4096, 0, live.live));
    try std.testing.expectEqual(@as(?usize, null), engineShare(backing, 0, live.live));
    // Destroyed: every block is given back, to the allocator and to the ledger.
    storage.deinit();
    try std.testing.expectEqual(@as(usize, 0), live.live);
    try std.testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));

    // One byte short of the backing: refused as the budget's, and nothing is left held. A budget between what was asked
    // for and what the arena obtains is where the arena used to take more than it was charged.
    var tight_ledger: zpq.core.memory.SharedBudget = .{ .limit = backing - 1 };
    var tight_live: LiveBytes = .{ .child = a };
    var tight: TypedStorage = undefined;
    tight.init(tight_live.allocator(), &tight_ledger);
    try std.testing.expectError(error.OutOfMemory, engine.fanout_plan.decode(tight.allocator(), parsed.value, 2));
    try std.testing.expect(tight.charged.refused.load(.monotonic));
    try std.testing.expect(tight_live.live <= backing - 1);
    try std.testing.expectEqual(tight_live.live, tight_ledger.used.load(.monotonic));
    const refusal = try budgetRefusal(a, &tight.charged, error.OutOfMemory);
    defer a.free(refusal);
    try std.testing.expect(std.mem.indexOf(u8, refusal, "\"reason\":\"ExceededMemoryBudget\"") != null);
    tight.deinit();
    try std.testing.expectEqual(@as(usize, 0), tight_live.live);
    try std.testing.expectEqual(@as(usize, 0), tight_ledger.used.load(.monotonic));

    // Exactly the backing: it fits, and the ledger holds it all.
    var exact_ledger: zpq.core.memory.SharedBudget = .{ .limit = backing };
    var exact_live: LiveBytes = .{ .child = a };
    var exact: TypedStorage = undefined;
    exact.init(exact_live.allocator(), &exact_ledger);
    _ = try engine.fanout_plan.decode(exact.allocator(), parsed.value, 2);
    try std.testing.expectEqual(backing, exact_ledger.used.load(.monotonic));
    try std.testing.expectEqual(exact_live.live, exact_ledger.used.load(.monotonic));
    exact.deinit();
    try std.testing.expectEqual(@as(usize, 0), exact_ledger.used.load(.monotonic));

    // A fault in the plan after the blocks were obtained: they are held while it is found, and given back on the way out.
    var bad_live: LiveBytes = .{ .child = a };
    var bad_ledger: zpq.core.memory.SharedBudget = .{ .limit = std.math.maxInt(usize) };
    var bad: TypedStorage = undefined;
    bad.init(bad_live.allocator(), &bad_ledger);
    try std.testing.expectError(error.InvalidBoundPlan, engine.fanout_plan.decode(bad.allocator(), parsed_wrong.value, 2));
    try std.testing.expect(bad_live.live > 0);
    try std.testing.expectEqual(bad_live.live, bad_ledger.used.load(.monotonic));
    bad.deinit();
    try std.testing.expectEqual(@as(usize, 0), bad_live.live);
    try std.testing.expectEqual(@as(usize, 0), bad_ledger.used.load(.monotonic));
}

/// Workers do their part of an aggregate with today's engine: the new one refuses it.
const workers_env: std.process.Environ = if (zpq.test_skip.lacks(.posix)) .empty else s3.testEnviron(&.{"ZPQ_ENGINE=today"});

test "a plan whose backing is one byte over the declared budget is refused by the budget, before its fault is found" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const a = std.testing.allocator;
    var pool: PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    // A plan that is wrong in its last node: while the budget holds its blocks the answer is the plan's own wire error, and
    // one byte short it is the budget's, since the blocks are asked for before the node is reached.
    const wrong = try wideFilterText(a, 3000, ",[\"bogus\"]");
    defer a.free(wrong);
    const backing = try planBacking(a, wrong);
    try std.testing.expect(backing > 3000 * @sizeOf(zpq.core.expr.syntax.Predicate));
    const at = struct {
        fn ask(alloc: std.mem.Allocator, p: *PersistentPool, plan: []const u8, max_memory: usize) ![]u8 {
            const body = try std.fmt.allocPrint(alloc, "{{\"inputs\":[\"{s}\"],\"plan_version\":2,\"max_memory\":{d},\"plan\":{s}}}", .{ wire_fixture, max_memory, plan });
            defer alloc.free(body);
            return handle(std.testing.io, alloc, workers_env, body, p, null);
        }
    }.ask;
    const exact = try at(a, &pool, wrong, backing);
    defer a.free(exact);
    try std.testing.expectEqualStrings("{\"error\":\"bad_json\",\"reason\":\"BadFieldType\",\"field\":\"plan\"}", exact);
    const short = try at(a, &pool, wrong, backing - 1);
    defer a.free(short);
    try std.testing.expect(std.mem.indexOf(u8, short, "\"reason\":\"ExceededMemoryBudget\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, short, "BadFieldType") == null);
}

/// An unaligned partial of one input with an explicit source-snapshot map of `entries` entries.
fn snapshotBody(a: std.mem.Allocator, entries: usize, max_memory: usize) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(a);
    const w = &out.writer;
    try w.print("{{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"max_memory\":{d},\"partial\":{{\"inputs\":[\"{s}\"],\"row_groups\":[[0,1,1]],\"aggregate\":\"count(*) AS n\",\"source_snapshots\":{{", .{ max_memory, wire_fixture });
    for (0..entries) |i| try w.print("{s}\"k{d}\":{{\"etag\":\"e{d}\",\"size\":{d}}}", .{ if (i == 0) "" else ",", i, i, i });
    try w.writeAll("}}}");
    return out.toOwnedSlice();
}

test "an unaligned partial with source snapshots pays for them once: its share is the budget less what the ledger holds" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const a = std.testing.allocator;
    const entries = 60_000;
    // What the ledger holds once the snapshots, the fragments and the digest are in it, and what the snapshots alone are
    // (more than the 2 MiB the engine is given below, so taking them out twice leaves it nothing).
    const measure_body = try snapshotBody(a, entries, 1 << 40);
    defer a.free(measure_body);
    var measure: Setup = undefined;
    try measure.init(a, measure_body, std.math.maxInt(usize));
    defer measure.deinit();
    _ = try engine.fanout_plan.decodeSnapshots(measure.storage.allocator(), measure.request.source_snapshots.?);
    const snapshots = measure.ledger.used.load(.monotonic);
    _ = try measure.run(1 << 40);
    const total = measure.ledger.used.load(.monotonic);
    // The map is the bulk of it, and the rest fits in the capacity its block left over.
    try std.testing.expect(snapshots > 3 << 20 and total >= snapshots);

    // The share is derived once: the budget less everything held. One byte above the total fits with a share of 1; the
    // total itself leaves the engine nothing and is refused by the budget's name.
    for ([_]struct { budget: usize, share: ?usize }{
        .{ .budget = total + 1, .share = 1 },
        .{ .budget = total + (2 << 20), .share = 2 << 20 },
        .{ .budget = total, .share = null },
    }) |c| {
        var one: Setup = undefined;
        try one.init(a, measure_body, c.budget);
        defer one.deinit();
        _ = try engine.fanout_plan.decodeSnapshots(one.storage.allocator(), one.request.source_snapshots.?);
        if (c.share) |share| {
            try std.testing.expectEqual(share, (try one.run(c.budget)).args.max_memory);
        } else {
            const refused = one.run(c.budget);
            // The ledger refuses the blocks when the budget is below them, and the share is refused when it is at them:
            // either way the budget's own name, never an engine run on nothing.
            if (refused) |_| return error.TestUnexpectedResult else |err| try std.testing.expect(err == error.ExceededMemoryBudget or err == error.OutOfMemory);
        }
    }

    // Through the handler: a budget with 2 MiB over the total runs the partial. Its snapshots, decoded first, had been taken
    // out of the engine's allowance a second time, and a request that fits was refused.
    var pool: PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const fits = try snapshotBody(a, entries, total + (2 << 20));
    defer a.free(fits);
    const answer = try handle(std.testing.io, a, workers_env, fits, &pool, null);
    defer a.free(answer);
    try std.testing.expect(std.mem.indexOf(u8, answer, "\"error\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, answer, "\"plan_digest\"") != null);
    const edge = try snapshotBody(a, entries, total);
    defer a.free(edge);
    const refused = try handle(std.testing.io, a, workers_env, edge, &pool, null);
    defer a.free(refused);
    try std.testing.expect(std.mem.indexOf(u8, refused, "\"reason\":\"ExceededMemoryBudget\"") != null);
}

/// A refusal from an allocator that draws on a query's budget: its out-of-memory is the budget's, named, and any other
/// error is named as it is. An out-of-memory the process itself raised is returned as such.
fn budgetRefusal(allocator: std.mem.Allocator, charged: *const zpq.core.memory.Charged, err: anyerror) ![]u8 {
    if (err == error.OutOfMemory and !charged.refused.load(.monotonic)) return err;
    return engineError(allocator, if (err == error.OutOfMemory) error.ExceededMemoryBudget else err, &Diag{});
}

fn engineError(allocator: std.mem.Allocator, err: anyerror, diag: *const Diag) ![]u8 {
    var aw: std.Io.Writer.Allocating = .init(allocator);
    defer aw.deinit();
    const w = &aw.writer;
    // Sink details are CLI diagnostics; keep the public service/ABI error vocabulary stable.
    const public_err = switch (err) {
        error.NoSpaceLeft, error.BrokenPipe, error.CloseFailed => error.WriteFailed,
        error.AlignedJoinSnapshotChanged => error.InputChanged,
        else => err,
    };
    try w.print("{{\"error\":\"engine\",\"reason\":\"{s}\"", .{@errorName(public_err)});
    if (diag.column.len > 0) {
        try w.writeAll(",\"column\":");
        try engine.writeRedactedJsonQuoted(w, diag.column.get());
    }
    if (diag.input) |input| {
        try w.writeAll(",\"input\":");
        try engine.writeRedactedJsonQuoted(w, zpq.core.remote_url.stripQuery(input));
        if (diag.cause) |cause| try w.print(",\"cause\":\"{s}\"", .{@errorName(cause)});
    }
    if (diag.detail == .s3_request) try writeS3Failure(w, diag.detail.s3_request);
    if (diag.detail == .local_io) {
        const f = diag.detail.local_io;
        try w.print(",\"local_io\":{{\"op\":\"{s}\",\"errno\":{d},\"offset\":{d}}}", .{ @tagName(f.op), f.errno, f.offset });
    }
    try w.writeByte('}');
    return aw.toOwnedSlice();
}

/// `,"s3":{...}`: the failed S3 request behind an engine error, its phase, and its error or its status, S3 code and
/// message. Credentials never appear, only the request's bucket and key.
fn writeS3Failure(w: *std.Io.Writer, f: zpq.core.diag.S3Failure) !void {
    try w.print(",\"s3\":{{\"op\":\"{s}\",\"phase\":\"{s}\",\"attempts\":{d}", .{
        @tagName(f.op), @tagName(f.phase), f.attempts,
    });
    if (f.bucket.len > 0) {
        try w.writeAll(",\"bucket\":");
        try engine.writeRedactedJsonQuoted(w, f.bucket.get());
    }
    if (f.key.len > 0) {
        try w.writeAll(",\"key\":");
        try engine.writeRedactedJsonQuoted(w, zpq.core.remote_url.stripQuery(f.key.get()));
    }
    if (f.err) |e| try w.print(",\"error\":\"{s}\"", .{@errorName(e)});
    if (f.phase == .response) {
        try w.print(",\"status\":{d},\"code\":", .{f.status});
        try engine.writeRedactedJsonQuoted(w, f.code.get());
        if (f.message.len > 0) {
            try w.writeAll(",\"message\":");
            try engine.writeRedactedJsonQuoted(w, f.message.get());
        }
        if (f.region.len > 0) {
            try w.writeAll(",\"region\":");
            try engine.writeRedactedJsonQuoted(w, f.region.get());
        }
    }
    try w.writeByte('}');
}

/// Adapter that lets engine.runQuery use a PersistentPool (warm connection reuse) without engine knowing about it.
fn persistentPoolAdapter(pool: *PersistentPool) engine.PoolRegistry {
    const Wrapper = struct {
        fn ensure(
            ctx: *anyopaque,
            gpa: std.mem.Allocator,
            creds: s3.Credentials,
            bucket: []const u8,
        ) anyerror!*s3.Pool(engine.POOL_SIZE) {
            const self: *PersistentPool = @ptrCast(@alignCast(ctx));
            return self.ensureForBucket(gpa, creds, bucket);
        }
        fn ensureOutput(
            ctx: *anyopaque,
            gpa: std.mem.Allocator,
            creds: s3.Credentials,
            bucket: []const u8,
        ) anyerror!*engine.OutputLane {
            const self: *PersistentPool = @ptrCast(@alignCast(ctx));
            return self.ensureOutput(gpa, creds, bucket);
        }
    };
    return .{
        .ctx = @ptrCast(pool),
        .ensure_for_bucket = Wrapper.ensure,
        .ensure_output = Wrapper.ensureOutput,
    };
}

/// The aggregate handler — one shape for single-file and multi-file. Same code path as the CLI's
/// `zpq query 's3://...'`, with a JSON envelope instead of stdout.
fn runAggregate(
    io: std.Io,
    allocator: std.mem.Allocator,
    env: std.process.Environ,
    pool: *PersistentPool,
    qa: engine.QueryArgs,
    result_cap: ResultCap,
    /// `partial_aggregate`'s members (`fanout_plan.partialMembers`), added to the answer with its schema fingerprint.
    partial: ?[]const u8,
) ![]u8 {
    // 1-row S3 output not yet supported (Stage 5b); engine.runQuery
    // gives aggregate precedence over output, so qa.output is ignored.
    const t_start = nowMonoNs();

    var registry = persistentPoolAdapter(pool);
    var diag: Diag = .{};
    var args = qa;
    args.diag = &diag;

    if (qa.columnar_sink != null) {
        var result = engine.runQuery(.{ .gpa = allocator, .env = env, .io = io, .pool_registry = &registry, .meta_cache = pool.metaCache(), .worker_io = pool.worker_io }, args) catch |err| return engineError(allocator, err, &diag);
        defer result.deinit(allocator);
        return allocator.dupe(u8, "{}");
    }
    var capped: Capped = .{ .parent = allocator, .cap = result_cap.memory() };
    var aw: std.Io.Writer.Allocating = .init(capped.allocator());
    defer aw.deinit();
    var source_arena = std.heap.ArenaAllocator.init(allocator);
    defer source_arena.deinit();
    var observed: engine.ObservedSources = .{ .arena = source_arena.allocator() };
    if (partial != null and qa.aligned_join == null and qa.source_snapshots == null)
        args.observed_sources = &observed;
    const Envelope = struct {
        writer: *std.Io.Writer,
        started: i64,
        pool: *PersistentPool,
        partial: ?[]const u8,
        pinned: bool,
        typed: bool,
        observed: ?*const engine.ObservedSources,
        failure: ?anyerror = null,
        fn write(ctx: *anyopaque, ar: engine.AggResult) !void {
            const e: *@This() = @ptrCast(@alignCast(ctx));
            const total_ms = @divTrunc(nowMonoNs() - e.started, std.time.ns_per_ms);
            aggregateResponse(e.writer, ar, total_ms, e.pool, e.partial, e.pinned, e.typed, e.observed) catch |err| {
                e.failure = err;
                return err;
            };
        }
    };
    var envelope: Envelope = .{
        .writer = &aw.writer,
        .started = t_start,
        .pool = pool,
        .partial = partial,
        .pinned = qa.source_snapshots != null,
        .typed = qa.column_types.len != 0,
        .observed = args.observed_sources,
    };
    args.aggregate_sink = .{ .ctx = &envelope, .write_fn = Envelope.write };
    if (pool.per_call_stats) pool.resetStats();
    var result = engine.runQuery(.{
        .gpa = allocator,
        .env = env,
        .io = io,
        .pool_registry = &registry,
        .meta_cache = pool.metaCache(),
        .worker_io = pool.worker_io,
    }, args) catch |err| {
        if (capped.hit) return resultTooLarge(allocator, result_cap);
        if (envelope.failure) |failure| return failure;
        return engineError(allocator, err, &diag);
    };
    defer result.deinit(allocator);
    if (args.output != null) aggregateResponse(
        &aw.writer,
        result.aggregate,
        @divTrunc(nowMonoNs() - t_start, std.time.ns_per_ms),
        pool,
        partial,
        qa.source_snapshots != null,
        qa.column_types.len != 0,
        args.observed_sources,
    ) catch |err| {
        if (capped.hit) return resultTooLarge(allocator, result_cap);
        return err;
    };
    return result_cap.admit(allocator, try aw.toOwnedSlice());
}

/// `,"decimal":[...]`: the answer's DECIMAL columns, which a reader parses exactly (python/zpq.py does); nothing when
/// there are none.
fn writeDecimalNames(w: *std.Io.Writer, ar: engine.AggResult) !void {
    var sep: []const u8 = ",\"decimal\":[";
    for (ar.answer_types, 0..) |ty, ci| if (ty.decimal) {
        try w.writeAll(sep);
        sep = ",";
        try engine.writeJsonQuoted(w, if (ar.output.group_cols) |cols| cols[ci] else ar.output.aggs[ci].alias);
    };
    if (sep.len == 1) try w.writeByte(']');
}

/// `,"avg_decimal":{...}`: the argument type of each AVG over a DECIMAL in a partial, by answer column name, so a
/// coordinator finalizes the merged sum and count at the type `Dec.avg` gives it. Always present, `{}` when no AVG is
/// over a DECIMAL.
fn writeAvgDecimal(w: *std.Io.Writer, ar: engine.AggResult) !void {
    try w.writeAll(",\"avg_decimal\":{");
    var sep: []const u8 = "";
    for (ar.answer_types, 0..) |ty, ci| if (ty.avg_arg) |arg| {
        try w.writeAll(sep);
        sep = ",";
        try engine.writeJsonQuoted(w, if (ar.output.group_cols) |cols| cols[ci] else ar.output.aggs[ci].alias);
        try w.print(":{{\"precision\":{d},\"scale\":{d}}}", .{ arg.precision, arg.scale });
    };
    try w.writeByte('}');
}

/// The DECIMAL columns of a SQL answer, as `writeDecimalNames` writes them.
fn writeDecimalList(w: *std.Io.Writer, names: []const []const u8) !void {
    if (names.len == 0) return;
    try w.writeAll(",\"decimal\":[");
    for (names, 0..) |name, i| {
        if (i > 0) try w.writeByte(',');
        try engine.writeJsonQuoted(w, name);
    }
    try w.writeByte(']');
}

/// `runAggregate`'s response for `ar`, onto `w`.
fn aggregateResponse(w: *std.Io.Writer, ar: engine.AggResult, total_ms: i64, pool: *PersistentPool, partial: ?[]const u8, pinned: bool, typed: bool, observed: ?*const engine.ObservedSources) !void {
    if (ar.output.group_cols != null) {
        try w.print("{{\"ok\":true,\"files_in\":{d},\"rows_in\":{d},\"rows_scanned\":{d},\"rows_matched\":{d},\"row_groups_in\":{d},\"row_groups_pruned\":{d},\"row_groups_full_match\":{d},\"cols_stat_pruned\":{d},\"bytes_in\":{d},\"agg\":", .{
            ar.files_in,      ar.rows_in,           ar.rows_scanned,          ar.rows_matched,
            ar.row_groups_in, ar.row_groups_pruned, ar.row_groups_full_match, ar.cols_stat_pruned,
            ar.bytes_in,
        });
        try engine.writeAggregateJsonValue(w, ar.output, ar.text_kinds, ar.output.rowCount());
    } else {
        try w.print("{{\"ok\":true,\"files_in\":{d},\"rows_in\":{d},\"rows_scanned\":{d},\"rows_matched\":{d},\"row_groups_in\":{d},\"row_groups_pruned\":{d},\"row_groups_full_match\":{d},\"cols_stat_pruned\":{d},\"bytes_in\":{d},\"agg\":{{", .{
            ar.files_in,      ar.rows_in,           ar.rows_scanned,          ar.rows_matched,
            ar.row_groups_in, ar.row_groups_pruned, ar.row_groups_full_match, ar.cols_stat_pruned,
            ar.bytes_in,
        });
        for (ar.output.aggs, 0..) |item, i| {
            if (i > 0) try w.writeByte(',');
            try engine.writeJsonQuoted(w, item.alias);
            try w.writeByte(':');
            try engine.writeTypedAggValueJson(w, item.value, engine.kindAt(ar.text_kinds, i));
        }
        try w.writeByte('}');
    }
    try writeDecimalNames(w, ar);
    // As the CLI summary's: wall-clock phases, then each worker phase summed over the workers.
    const ms = std.time.ns_per_ms;
    try w.print(",\"total_ms\":{d},\"wall_ms\":{{\"open\":{d},\"parse\":{d},\"scan\":{d},\"footer\":{d}}},\"worker_ms\":{{\"decode\":{d},\"filter\":{d},\"fold\":{d},\"encode\":0,\"sink\":{d}}},", .{
        total_ms,
        ar.timings.read_ns / ms,
        ar.timings.parse_ns / ms,
        ar.timings.decode_wall_ns / ms,
        ar.timings.footer_ns / ms,
        ar.timings.core.decode_ns / ms,
        ar.timings.core.eval_ns / ms,
        ar.timings.core.encode_ns / ms,
        ar.timings.core.sink_ns / ms,
    });
    try engine.writeMembershipJson(w, ar.membership);
    try w.writeByte(',');
    try writePoolStats(w, pool.stats());
    if (pinned) try w.writeAll(",\"source_snapshots_checked\":true");
    if (typed) try w.writeAll(",\"column_types_settled\":true");
    if (observed) |sources| {
        // Leave `source_snapshots` keys verbatim for now because the fan-out coordinator matches on exact input keys.
        try w.writeAll(",\"source_snapshots\":");
        try std.json.Stringify.value(sources.snapshots, .{}, w);
    }
    if (partial) |members| {
        try w.print(",\"partial_version\":{d},", .{request.partial_version});
        try w.writeAll(members);
        try writeAvgDecimal(w, ar);
        try w.writeAll(",\"schema_fingerprint\":");
        if (ar.schema_fingerprint) |fp| {
            try w.print("\"{s}\"", .{std.fmt.bytesToHex(fp, .lower)});
        } else try w.writeAll("null");
    }
    try zpq.route.writeNameForTests(w, .today);
    try w.writeByte('}');
}

/// The write handler — the iceberg-compaction shape (filter + project + write). Same engine path as the CLI's
/// `zpq query 's3://...' -o 's3://...'`, with a JSON envelope.
fn runWrite(
    io: std.Io,
    allocator: std.mem.Allocator,
    env: std.process.Environ,
    pool: *PersistentPool,
    qa: engine.QueryArgs,
    staged: ?*zpq.output_publication.OutputPublication,
) ![]u8 {
    const t_start = nowMonoNs();

    var registry = persistentPoolAdapter(pool);
    var diag: Diag = .{};
    var args = qa;
    args.diag = &diag;
    var local_publication: zpq.output_publication.OutputPublication = .{};
    const publication = staged orelse &local_publication;
    publication.fsync = qa.fsync;
    var written = false;
    defer if (!written or staged == null) publication.abort();
    args.output = publication.prepare(io, qa.output, qa.inputs) catch |err|
        return engineError(allocator, err, &diag);
    args.output_fd = publication.fd;
    args.output_restartable = publication.fd != null;

    if (pool.per_call_stats) pool.resetStats();
    const result = engine.runQuery(.{
        .gpa = allocator,
        .env = env,
        .io = io,
        .pool_registry = &registry,
        .meta_cache = pool.metaCache(),
        .worker_io = pool.worker_io,
    }, args) catch |err| return engineError(allocator, err, &diag);
    const wr = result.write;
    const output_url_str = qa.output.?; // dispatch only routes here when set
    const total_ms = @divTrunc(nowMonoNs() - t_start, std.time.ns_per_ms);

    const cache_stats: zpq.io.meta_cache.Stats = if (pool.metaCache()) |c| blk: {
        const s = c.snapshotStats();
        // Don't reset — cache stats are cumulative for the warm
        // container. Inserts/evictions are LRU-state, not per-invoke.
        break :blk s;
    } else .{};
    // Allocate the response before publishing: even an allocation failure must preserve an earlier target.
    const response = try writeResponse(allocator, output_url_str, wr, total_ms, pool.stats(), cache_stats);
    if (staged == null) publication.commit(io) catch |err| {
        allocator.free(response);
        return engineError(allocator, err, &diag);
    };
    written = true;
    return response;
}

/// The success response for a write. `output` is the caller's URL or path, so it is escaped like every other string
/// the response echoes back.
fn writeResponse(
    allocator: std.mem.Allocator,
    output: []const u8,
    wr: engine.WriteResult,
    total_ms: i64,
    stats: s3.Pool(POOL_SIZE).Stats,
    cache_stats: zpq.io.meta_cache.Stats,
) ![]u8 {
    var aw: std.Io.Writer.Allocating = .init(allocator);
    defer aw.deinit();
    const w = &aw.writer;
    try w.writeAll("{\"ok\":true,\"output\":");
    try engine.writeRedactedJsonQuoted(w, zpq.core.remote_url.stripQuery(output));
    try w.print(
        ",\"files_in\":{d},\"rows_in\":{d},\"rows_scanned\":{d},\"rows_matched\":{d},\"bytes_in\":{d},\"bytes_out\":{d},\"row_groups_in\":{d},\"row_groups_kept\":{d},\"total_ms\":{d},\"wall_ms\":{{\"open\":{d},\"parse\":{d},\"scan\":{d},\"footer\":{d},\"mp_await\":{d},\"mp_complete\":{d}}},\"worker_ms\":{{\"decode\":{d},\"filter\":{d},\"fold\":0,\"encode\":{d},\"sink\":{d}}},\"meta_cache\":{{\"hits\":{d},\"misses\":{d},\"revalidations\":{d},\"invalidations\":{d},\"inserts\":{d},\"evictions\":{d}}},",
        .{
            wr.files_in,
            wr.rows_in,
            wr.rows_scanned,
            wr.rows_matched,
            wr.bytes_in,
            wr.bytes_out,
            wr.row_groups_in,
            wr.row_groups_kept,
            total_ms,
            wr.timings.read_ns / std.time.ns_per_ms,
            wr.timings.parse_ns / std.time.ns_per_ms,
            wr.timings.decode_wall_ns / std.time.ns_per_ms,
            wr.timings.footer_ns / std.time.ns_per_ms,
            wr.timings.mp_await_ns / std.time.ns_per_ms,
            wr.timings.mp_complete_ns / std.time.ns_per_ms,
            wr.timings.core.decode_ns / std.time.ns_per_ms,
            wr.timings.core.eval_ns / std.time.ns_per_ms,
            wr.timings.core.encode_ns / std.time.ns_per_ms,
            wr.timings.core.sink_ns / std.time.ns_per_ms,
            cache_stats.hits,
            cache_stats.misses,
            cache_stats.revalidations,
            cache_stats.invalidations,
            cache_stats.inserts,
            cache_stats.evictions,
        },
    );
    try engine.writeMembershipJson(w, wr.membership);
    try w.writeByte(',');
    try writePoolStats(w, stats);
    try zpq.route.writeNameForTests(w, .today);
    try w.writeByte('}');
    return aw.toOwnedSlice();
}

/// The `"pool"` member: this invocation's connection reuse, idle evictions and retries. Cold TLS handshakes against
/// warm reuse, and stale or backed-off retries, are the first things to read when warm-path latency changes.
pub fn writePoolStats(w: *std.Io.Writer, stats: s3.Pool(POOL_SIZE).Stats) !void {
    try w.print(
        "\"pool\":{{\"acquires\":{d},\"opens\":{d},\"reuses\":{d},\"discards\":{d},\"idle_evictions\":{d}," ++
            "\"stale_retries\":{d},\"backoff_retries\":{d},\"timeout_retries\":{d},\"max_idle_ms\":{d}," ++
            "\"acquire_wait_ms\":{d},\"acquire_lock_ms\":{d}",
        .{
            stats.acquires,
            stats.opens,
            stats.reuses,
            stats.discards,
            stats.idle_evictions,
            stats.stale_retries,
            stats.backoff_retries,
            stats.timeout_retries,
            stats.max_idle_ns / std.time.ns_per_ms,
            stats.acquire_wait_ns / std.time.ns_per_ms,
            stats.acquire_lock_ns / std.time.ns_per_ms,
        },
    );
    try w.print(",\"retries\":{d}", .{stats.stale_retries + stats.backoff_retries});
    inline for (.{ "get_requests", "head_requests", "bytes_fetched", "retry_http_408", "retry_http_429", "retry_http_500", "retry_http_502", "retry_http_503", "retry_http_504", "retry_http_other", "last_retry_status", "slow_down_retries" }) |field| {
        try w.print(",\"{s}\":{d}", .{ field, @field(stats, field) });
    }
    inline for (.{ "tls_handshake", "ttfb" }) |field| {
        try w.print(",\"{s}_ms_sum\":{d},\"{s}_ms_max\":{d}", .{
            field, @as(f64, @floatFromInt(@field(stats, field ++ "_ns_sum"))) / 1e6,
            field, @as(f64, @floatFromInt(@field(stats, field ++ "_ns_max"))) / 1e6,
        });
    }
    try w.writeByte('}');
}

/// `{"error":kind,"reason":reason,"<key>":value}`: an early-exit response naming the field or text it rejects. `kind`
/// and `reason` are fixed names; `value` comes from the request, so it is escaped.
pub fn rejectResponse(
    allocator: std.mem.Allocator,
    kind: []const u8,
    reason: []const u8,
    key: []const u8,
    value: []const u8,
) ![]u8 {
    var aw: std.Io.Writer.Allocating = .init(allocator);
    defer aw.deinit();
    const w = &aw.writer;
    try w.print("{{\"error\":\"{s}\",\"reason\":\"{s}\",\"{s}\":", .{ kind, reason, key });
    try engine.writeRedactedJsonQuoted(w, value);
    try w.writeByte('}');
    return aw.toOwnedSlice();
}

/// Parse `body` as one JSON object and return its string field `key`, failing unless both hold.
fn expectStringField(body: []const u8, key: []const u8, want: []const u8) !void {
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, body, .{});
    defer parsed.deinit();
    const got = parsed.value.object.get(key) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings(want, got.string);
}

test "the operator's ZPQ_MAX_EXPRESSION_DEPTH sets a SQL request's depth limit, and a context's own outranks it" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, "POSIX environment fixture");
    if (comptime !@hasDecl(zpq.core.expr.sql_parser, "Admit")) return error.SkipZigTest;
    const Knob = zpq.core.expr.sql_parser.Admit.Knob;
    var pool: PersistentPool = .{};
    const options: engine.QueryArgs = .{ .inputs = &.{}, .max_memory = 123 << 20 };
    // No setting: DuckDB's 1000, named as the operator's, and the request's memory budget for the parse.
    const none = sqlAdmission(&pool, s3.testEnviron(&.{}), options);
    try std.testing.expectEqual(@as(u32, 1000), none.limits.max_expression_depth);
    try std.testing.expectEqual(Knob.setting, none.knob);
    try std.testing.expectEqual(@as(?usize, 123 << 20), none.max_memory);
    // The operator's setting.
    const set = sqlAdmission(&pool, s3.testEnviron(&.{"ZPQ_MAX_EXPRESSION_DEPTH=20000"}), options);
    try std.testing.expectEqual(@as(u32, 20000), set.limits.max_expression_depth);
    try std.testing.expectEqual(Knob.setting, set.knob);
    // A setting that is no whole number from 1 is not one: the default holds, so a typo never admits more.
    const malformed = [_][*:0]const u8{
        "ZPQ_MAX_EXPRESSION_DEPTH=0",
        "ZPQ_MAX_EXPRESSION_DEPTH=-1",
        "ZPQ_MAX_EXPRESSION_DEPTH=lots",
        "ZPQ_MAX_EXPRESSION_DEPTH=",
    };
    for (malformed) |bad| {
        const env: std.process.Environ = .{ .block = .{ .slice = &[_:null]?[*:0]const u8{bad} } };
        try std.testing.expectEqual(@as(u32, 1000), sqlAdmission(&pool, env, options).limits.max_expression_depth);
    }
    // An embedding context's own value is the limit, whatever the environment says, and its refusal names the option.
    pool.max_expression_depth = 5000;
    const own = sqlAdmission(&pool, s3.testEnviron(&.{"ZPQ_MAX_EXPRESSION_DEPTH=20000"}), options);
    try std.testing.expectEqual(@as(u32, 5000), own.limits.max_expression_depth);
    try std.testing.expectEqual(Knob.option, own.knob);
}

test "regression: a query's default memory budget leaves room for the warm Bloom filters" {
    for ([_]usize{ 128 << 20, 1024 << 20, 3008 << 20, 10240 << 20 }) |available| {
        const pool: PersistentPool = .sized(available);
        try std.testing.expect(pool.cache_budget > 0 and pool.cache_budget <= 256 << 20);
        try std.testing.expectEqual(available, pool.queryMemory(available) + pool.cache_budget);
    }
}

test "a released grouped Parquet answer has no phantom object in the service envelope" {
    const a = std.testing.allocator;
    var pool: PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const ar: engine.AggResult = .{
        .files_in = 1,
        .rows_in = 5,
        .rows_scanned = 5,
        .rows_matched = 5,
        .bytes_in = 0,
        .bytes_out = 0,
        .row_groups_in = 1,
        .row_groups_pruned = 0,
        .row_groups_full_match = 0,
        .cols_stat_pruned = 0,
        .timings = .{},
        .output = .{ .group_cols = &.{ "k", "c", "s" }, .typed = .{ .rows = 5, .columns = &.{} } },
    };
    var writer: std.Io.Writer.Allocating = .init(a);
    defer writer.deinit();
    try aggregateResponse(&writer.writer, ar, 0, &pool, null, false, false, null);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, writer.written(), .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(usize, 0), parsed.value.object.get("agg").?.array.items.len);
    try std.testing.expect(std.mem.indexOf(u8, writer.written(), "\"agg\":[],") != null);
}

test "the write response escapes the output name" {
    const a = std.testing.allocator;
    const wr: engine.WriteResult = .{
        .codec = .SNAPPY,
        .files_in = 1,
        .rows_in = 3,
        .rows_scanned = 3,
        .rows_matched = 2,
        .bytes_in = 10,
        .bytes_out = 8,
        .row_groups_in = 1,
        .row_groups_kept = 1,
        .timings = .{},
    };
    for ([_][]const u8{ "out.parquet", "s3://b/a \"q\" c:\\d\n.parquet" }) |name| {
        const body = try writeResponse(a, name, wr, 5, .{}, .{});
        defer a.free(body);
        try expectStringField(body, "output", name);
    }
}

test "uploads take permits of their own over the warm pool's connections" {
    const io = std.testing.io;
    var pool: PersistentPool = .{};
    var registry = persistentPoolAdapter(&pool);
    const creds: s3.Credentials = .{ .access_key = "ak", .secret_key = "sk", .region = "us-east-1" };
    const out = try registry.ensure_output.?(registry.ctx, std.testing.allocator, creds, "bkt");
    defer pool.inner.deinit();
    defer pool.cache.deinit();
    try std.testing.expectEqual(&pool.inner, out.pool);
    const in = try registry.ensure_for_bucket(registry.ctx, std.testing.allocator, creds, "bkt");
    try std.testing.expectEqual(&pool.inner, in);
    try std.testing.expectEqual(out, try registry.ensure_output.?(registry.ctx, std.testing.allocator, creds, "bkt"));

    // Reads holding every input permit leave every upload permit free.
    var permits: [PersistentPool.Inner.capacity]usize = undefined;
    try std.testing.expectEqual(permits.len, try pool.inner.permits.get(io, &permits, 0));
    var up: [engine.OutputLane.capacity]usize = undefined;
    try std.testing.expectEqual(up.len, try out.permits.get(io, &up, 0));
}

test "regression: an inline answer past max_result_bytes fails as too large, before it outgrows the budget" {
    const a = std.testing.allocator;
    const fixture = "ci/fixtures/parquet/nullable_mix.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    var pool: PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const Case = struct { body: []const u8, too_large: bool };
    for ([_]Case{
        .{ .body = "{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],\"aggregate\":\"count(*) AS n\"," ++
            "\"group_by\":\"id\",\"max_result_bytes\":64}", .too_large = true },
        .{
            .body = "{\"sql\":\"SELECT id FROM 'ci/fixtures/parquet/nullable_mix.parquet'\",\"max_result_bytes\":16}",
            .too_large = true,
        },
        .{ .body = "{\"sql\":\"SELECT id FROM 'ci/fixtures/parquet/nullable_mix.parquet'\"}", .too_large = false },
        .{ .body = "{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],\"aggregate\":\"count(*) AS n\"," ++
            "\"group_by\":\"id\"}", .too_large = false },
    }) |c| {
        const response = try handle(std.testing.io, a, .empty, c.body, &pool, null);
        defer a.free(response);
        if (c.too_large) {
            try expectStringField(response, "reason", "ResultTooLarge");
        } else try std.testing.expect(std.mem.startsWith(u8, response, "{\"ok\":true"));
    }
}

test "a request can lower Lambda's limit on an answer and can't raise it" {
    const limit = lambda_result_cap;
    for ([_]struct { ?usize, bool, usize }{
        .{ null, true, limit },    .{ 100, true, 100 },  .{ limit, true, limit },          .{ 100 << 20, true, limit },
        .{ null, false, 1 << 30 }, .{ 100, false, 100 }, .{ 100 << 20, false, 100 << 20 },
    }) |case| try std.testing.expectEqual(ResultCap{ .bytes = case[2], .lambda = case[1] }, ResultCap.of(case[0], 40 << 20, case[1]));
}

test "regression: max_result_bytes counts the answer once: one of exactly that many bytes is returned" {
    const a = std.testing.allocator;
    const fixture = "ci/fixtures/parquet/nullable_mix.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    var pool: PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const sql = "{\"sql\":\"SELECT * FROM 'ci/fixtures/parquet/nullable_mix.parquet'\"";
    const whole = try handle(std.testing.io, a, .empty, sql ++ "}", &pool, null);
    defer a.free(whole);
    try std.testing.expect(std.mem.startsWith(u8, whole, "{\"ok\":true"));
    // The rows and their quoted copy were held under one cap: an answer needed about twice its size.
    for ([_]usize{ whole.len, whole.len - 1 }) |cap| {
        const body = try std.fmt.allocPrint(a, "{s},\"max_result_bytes\":{d}}}", .{ sql, cap });
        defer a.free(body);
        const response = try handle(std.testing.io, a, .empty, body, &pool, null);
        defer a.free(response);
        if (cap == whole.len) try std.testing.expectEqualStrings(whole, response) else {
            try expectStringField(response, "reason", "ResultTooLarge");
        }
    }
}

test "JsonQuoting escapes as writeJsonString does, a UTF-8 sequence split between writes included" {
    const a = std.testing.allocator;
    const text = "a\"b\\ \xc3\xa9 \xe2\x82\xac \xf0\x9f\x98\x80 \xff end \xe2\x82";
    var want: std.Io.Writer.Allocating = .init(a);
    defer want.deinit();
    try engine.writeJsonString(&want.writer, text);
    for ([_]usize{ 0, 1, 3 }) |buffer_len| {
        var got: std.Io.Writer.Allocating = .init(a);
        defer got.deinit();
        var buf: [3]u8 = undefined;
        var q: JsonQuoting = .init(&got.writer, buf[0..buffer_len]);
        for (text) |c| try q.writer.writeByte(c);
        try q.finish();
        try std.testing.expectEqualStrings(want.written(), got.written());
    }
}

test "regression: an unknown output_codec is refused, and an SQL error names no CLI command" {
    const a = std.testing.allocator;
    var pool: PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    // A misspelt codec wrote snappy.
    const codec = try handle(std.testing.io, a, .empty, "{\"inputs\":[\"x.parquet\"],\"output_url\":\"o.parquet\"," ++
        "\"output_codec\":\"zsdt\"}", &pool, null);
    defer a.free(codec);
    try expectStringField(codec, "reason", "BadOutputCodec");
    try expectStringField(codec, "output_codec", "zsdt");
    const missing = "{\"sql\":\"SELECT * FROM 'no/such/file.parquet'\"}";
    const sql = try handle(std.testing.io, a, .empty, missing, &pool, null);
    defer a.free(sql);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, sql, .{});
    defer parsed.deinit();
    const message = parsed.value.object.get("message").?.string;
    try std.testing.expect(!std.mem.startsWith(u8, message, "zpq query:"));
    try std.testing.expect(!std.mem.endsWith(u8, message, "\n"));
    try std.testing.expect(std.mem.indexOf(u8, message, "no/such/file.parquet") != null);
}

test "regression: an SQL request whose rows are a join's or an IN (SELECT ...)'s answers with it, not without it" {
    const a = std.testing.allocator;
    const fixture = "ci/fixtures/parquet/nullable_mix.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    var pool: PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    // Every row came back once, as if the IN were not there. It lets two of the six through.
    const rows = "{\"sql\":\"SELECT id FROM '" ++ fixture ++ "' WHERE a IN (SELECT id FROM '" ++ fixture ++ "' WHERE id > 3) ORDER BY id\"}";
    const answered = try handle(std.testing.io, a, .empty, rows, &pool, null);
    defer a.free(answered);
    try std.testing.expect(std.mem.startsWith(u8, answered, "{\"ok\":true,\"ndjson\":\"{\\\"id\\\":4}\\n{\\\"id\\\":6}\\n\""));
    const star = "{\"sql\":\"SELECT * FROM '" ++ fixture ++ "' WHERE a IN (SELECT id FROM '" ++ fixture ++ "' WHERE id > 3) ORDER BY id\"}";
    const starred = try handle(std.testing.io, a, .empty, star, &pool, null);
    defer a.free(starred);
    try std.testing.expect(std.mem.startsWith(u8, starred, "{\"ok\":true,\"ndjson\":\"{\\\"id\\\":4,\\\"a\\\":4,"));
    try std.testing.expect(std.mem.indexOf(u8, starred, "\\n{\\\"id\\\":6,\\\"a\\\":6,") != null);
    const counted = "{\"sql\":\"SELECT count(*) AS n FROM '" ++ fixture ++ "' WHERE a IN (SELECT id FROM '" ++ fixture ++ "' WHERE id > 3)\"}";
    const answer = try handle(std.testing.io, a, .empty, counted, &pool, null);
    defer a.free(answer);
    try std.testing.expect(std.mem.startsWith(u8, answer, "{\"ok\":true"));
}

test "a multi-stage SQL request answers the rows the CLI prints: CTE, set operation, window and derived table" {
    const a = std.testing.allocator;
    const fixture = "ci/fixtures/parquet/nullable_mix.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    var pool: PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const f = "'" ++ fixture ++ "'";
    // Each answer is `zpq query --query SQL --format jsonl` verbatim. These were refused before: the request parsed
    // single-stage SQL only.
    const cases = [_]struct { sql: []const u8, cli: []const u8 }{
        .{
            .sql = "WITH t AS (SELECT id, b FROM " ++ f ++ " WHERE b IS NOT NULL) SELECT id, b FROM t ORDER BY id",
            .cli = "{\"id\":1,\"b\":10}\n{\"id\":2,\"b\":20}\n{\"id\":6,\"b\":60}\n",
        },
        .{
            .sql = "SELECT id FROM " ++ f ++ " WHERE id < 3 UNION ALL SELECT id FROM " ++ f ++ " WHERE id > 4 ORDER BY id",
            .cli = "{\"id\":1}\n{\"id\":2}\n{\"id\":5}\n{\"id\":6}\n",
        },
        .{
            .sql = "SELECT id, g, row_number() OVER (PARTITION BY g ORDER BY id DESC) AS rn FROM " ++ f ++ " ORDER BY id",
            .cli = "{\"id\":1,\"g\":1,\"rn\":2}\n{\"id\":2,\"g\":1,\"rn\":1}\n{\"id\":3,\"g\":2,\"rn\":2}\n" ++
                "{\"id\":4,\"g\":2,\"rn\":1}\n{\"id\":5,\"g\":3,\"rn\":2}\n{\"id\":6,\"g\":3,\"rn\":1}\n",
        },
        .{
            .sql = "SELECT g, n FROM (SELECT g, count(*) AS n FROM " ++ f ++ " WHERE a IS NULL GROUP BY g) AS d ORDER BY g",
            .cli = "{\"g\":1,\"n\":1}\n{\"g\":2,\"n\":1}\n{\"g\":3,\"n\":1}\n",
        },
        // A stage that is itself a set operation runs through the stages again, as the CLI's does.
        .{
            .sql = "WITH u AS (SELECT id FROM " ++ f ++ " WHERE id < 3 UNION ALL SELECT id FROM " ++ f ++
                " WHERE id = 6) SELECT count(*) AS n, sum(id) AS s FROM u",
            .cli = "{\"n\":3,\"s\":9}\n",
        },
        .{
            .sql = "SELECT id, b FROM " ++ f ++ " WHERE b > (SELECT avg(b) FROM " ++ f ++ " WHERE id < 6) ORDER BY id",
            .cli = "{\"id\":2,\"b\":20}\n{\"id\":6,\"b\":60}\n",
        },
        .{
            .sql = "WITH c AS (SELECT g, sum(id) AS t FROM " ++ f ++ " GROUP BY g) SELECT g, t, (SELECT max(t) FROM c) AS m FROM c " ++
                "WHERE t > (SELECT avg(t) FROM c)",
            .cli = "{\"g\":3,\"t\":11,\"m\":11}\n",
        },
    };
    for (cases) |c| {
        var body: std.Io.Writer.Allocating = .init(a);
        defer body.deinit();
        try std.json.Stringify.value(.{ .sql = c.sql }, .{}, &body.writer);
        const response = try handle(std.testing.io, a, .empty, body.written(), &pool, null);
        defer a.free(response);
        const parsed = std.json.parseFromSlice(std.json.Value, a, response, .{}) catch |err| {
            std.debug.print("{s}\n", .{response});
            return err;
        };
        defer parsed.deinit();
        const rows = parsed.value.object.get("ndjson") orelse {
            std.debug.print("{s}\n{s}\n", .{ c.sql, response });
            return error.TestUnexpectedResult;
        };
        try std.testing.expectEqualStrings(c.cli, rows.string);
    }
    // A stage runner's refusal reaches the error JSON as the CLI prints it to stderr.
    const refused = try handle(std.testing.io, a, .empty, "{\"sql\":\"SELECT id FROM " ++ f ++ " INTERSECT ALL SELECT id FROM " ++ f ++ "\"}", &pool, null);
    defer a.free(refused);
    try expectStringField(refused, "reason", "SetOperationAll");
    try expectStringField(refused, "message", "sql: INTERSECT ALL and EXCEPT ALL are not supported yet");
    const rows = try handle(std.testing.io, a, .empty, "{\"sql\":\"SELECT id FROM " ++ f ++ " WHERE id > (SELECT id FROM " ++ f ++ ")\"}", &pool, null);
    defer a.free(rows);
    try expectStringField(rows, "reason", "SubqueryRows");
    try expectStringField(rows, "message", "sql: a subquery used as a value gives more than one row");
}

test "a SQL request's staged files are charged to its budget, and a window trace stays out of its response" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const a = std.testing.allocator;
    const fixture = "ci/fixtures/parquet/nullable_mix.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fixture, .{}) catch return error.SkipZigTest;
    var pool: PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const f = "'" ++ fixture ++ "'";
    // The CTE stages its UNION's branches and the UNION itself: a few kilobytes of Parquet.
    const sql = "WITH u AS (SELECT id FROM " ++ f ++ " WHERE id < 3 UNION ALL SELECT id FROM " ++ f ++
        " WHERE id = 6) SELECT count(*) AS n FROM u";
    var arena_state = std.heap.ArenaAllocator.init(a);
    defer arena_state.deinit();
    var diag: Diag = .{};
    for ([_]u64{ 64, 64 << 20 }) |limit| {
        var scratch: ScratchCharge = .{ .limit = limit };
        var stages: SqlStages = .{ .io = std.testing.io, .gpa = a, .result_memory = a, .arena = arena_state.allocator(), .env = .empty, .pool = &pool, .options = .{ .inputs = &.{}, .max_memory = 256 << 20 }, .diag = &diag, .scratch = &scratch };
        sql_message_len = 0;
        const answer = stages.runText(sql, .{}) catch |err| {
            try std.testing.expectEqual(@as(u64, 64), limit);
            try std.testing.expectEqual(error.ScratchTooLarge, err);
            try std.testing.expect(std.mem.indexOf(u8, sql_message[0..sql_message_len], "more than its budget of 64") != null);
            continue;
        };
        defer a.free(answer);
        try std.testing.expect(limit > 64 and std.mem.indexOf(u8, answer, "{\\\"n\\\":3}") != null);
    }
    // A trace names internal SQL and scratch paths: it goes to stderr, and nothing of it reaches the client.
    const window = "{\"sql\":\"SELECT id, row_number() OVER (ORDER BY id) AS rn FROM " ++ f ++ " ORDER BY id\"}";
    const traced = try handle(std.testing.io, a, s3.testEnviron(&.{"ZPQ_WINDOW_TRACE=1"}), window, &pool, null);
    defer a.free(traced);
    try std.testing.expect(std.mem.startsWith(u8, traced, "{\"ok\":true"));
    try std.testing.expectEqual(@as(usize, 0), sql_message_len);
}

test "a rejected filter echoes its expression escaped" {
    const a = std.testing.allocator;
    const expr = "\"a\".\"b\" = 'x\\y'";
    const body = try rejectResponse(a, "filter_parse", "AmbiguousColumn", "expr", expr);
    defer a.free(body);
    try expectStringField(body, "expr", expr);
    try expectStringField(body, "reason", "AmbiguousColumn");
}

test {
    // The test-bearing files under this root, listed by build.zig (tests.gen.zig).
    _ = @import("tests.gen.zig");
}

test "an engine error names the failed S3 request, its phase, and its error or status and S3 code" {
    const gpa = std.testing.allocator;
    var diag: Diag = .{};
    diag.detail = .{ .s3_request = .{
        .op = .CreateMultipartUpload,
        .phase = .connect,
        .err = error.ConnectTimeout,
        .attempts = 3,
    } };
    const timed_out = try engineError(gpa, error.CreateMultipartFailed, &diag);
    defer gpa.free(timed_out);
    try std.testing.expectEqualStrings("{\"error\":\"engine\",\"reason\":\"CreateMultipartFailed\"," ++
        "\"s3\":{\"op\":\"CreateMultipartUpload\",\"phase\":\"connect\",\"attempts\":3," ++
        "\"error\":\"ConnectTimeout\"}}", timed_out);

    var refused: zpq.core.diag.S3Failure = .{ .op = .CreateMultipartUpload, .phase = .response, .status = 503 };
    refused.code.set("SlowDown");
    diag.detail = .{ .s3_request = refused };
    const slow = try engineError(gpa, error.CreateMultipartFailed, &diag);
    defer gpa.free(slow);
    try std.testing.expectEqualStrings("{\"error\":\"engine\",\"reason\":\"CreateMultipartFailed\"," ++
        "\"s3\":{\"op\":\"CreateMultipartUpload\",\"phase\":\"response\",\"attempts\":1,\"status\":503," ++
        "\"code\":\"SlowDown\"}}", slow);
}

test "an S3 refusal's JSON names the request's bucket, key, status, code and message" {
    var failure: zpq.core.diag.S3Failure = .{
        .op = .GetObject,
        .phase = .response,
        .status = 404,
    };
    failure.bucket.set("bkt");
    failure.key.set("key");
    failure.code.set("NoSuchKey");
    failure.message.set("The specified key does not exist.");
    var diag: Diag = .{};
    diag.detail = .{ .s3_request = failure };
    const body = try engineError(std.testing.allocator, error.NoSuchKey, &diag);
    defer std.testing.allocator.free(body);
    try std.testing.expectEqualStrings("{\"error\":\"engine\",\"reason\":\"NoSuchKey\",\"s3\":{" ++
        "\"op\":\"GetObject\",\"phase\":\"response\",\"attempts\":1,\"bucket\":\"bkt\",\"key\":\"key\"," ++
        "\"status\":404,\"code\":\"NoSuchKey\",\"message\":\"The specified key does not exist.\"}}", body);
}

test "sink error details retain the service WriteFailed reason" {
    for ([_]anyerror{ error.NoSpaceLeft, error.BrokenPipe, error.CloseFailed }) |err| {
        const response = try engineError(std.testing.allocator, err, &.{});
        defer std.testing.allocator.free(response);
        try std.testing.expectEqualStrings("{\"error\":\"engine\",\"reason\":\"WriteFailed\"}", response);
    }
}

test "local I/O errors keep their tag and escape the input name" {
    const a = std.testing.allocator;
    const d: Diag = .{ .input = "file\"name", .detail = .{ .local_io = .{ .op = .pread, .errno = 5, .offset = 123 } } };
    const response = try engineError(a, error.LocalReadFailed, &d);
    defer a.free(response);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, response, .{});
    defer parsed.deinit();
    const obj = parsed.value.object;
    try std.testing.expectEqualStrings("LocalReadFailed", obj.get("reason").?.string);
    try std.testing.expectEqualStrings(d.input.?, obj.get("input").?.string);
    const local = obj.get("local_io").?.object;
    try std.testing.expectEqual(@as(i64, 5), local.get("errno").?.integer);
    try std.testing.expectEqual(@as(i64, 123), local.get("offset").?.integer);
}

test "parquet version rejects an unknown profile" {
    const a = std.testing.allocator;
    var pool: PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const response = try handle(std.testing.io, a, .empty,
        \\{"inputs":["x.parquet"],"output_url":"o.parquet","parquet_version":"v3"}
    , &pool, null);
    defer a.free(response);
    try expectStringField(response, "reason", "BadParquetVersion");
    try expectStringField(response, "parquet_version", "v3");
}

test "Azure Blob: SAS marker never appears in query, write, damaged page, schema mismatch, profile, or unrecognized https output (P1-1)" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const gpa = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const Helpers = struct {
        const thrift = zpq.core.thrift;
        const encoder = zpq.core.writer.encoder;

        fn makeParquet(alloc: std.mem.Allocator, col2_name: []const u8, col2_string: bool) ![]u8 {
            const id_elem: schema.SchemaElement = .{
                .type = .INT64,
                .type_length = null,
                .repetition_type = .REQUIRED,
                .name = "id",
                .num_children = null,
                .scale = null,
                .precision = null,
                .field_id = null,
            };
            const col2_elem: schema.SchemaElement = .{
                .type = if (col2_string) .BYTE_ARRAY else .INT64,
                .type_length = null,
                .repetition_type = .REQUIRED,
                .name = col2_name,
                .num_children = null,
                .converted_type = if (col2_string) .UTF8 else null,
                .scale = null,
                .precision = null,
                .field_id = null,
            };
            var root = id_elem;
            root.type = null;
            root.repetition_type = null;
            root.name = "root";
            root.num_children = 2;

            var meta: schema.FileMetaData = .{
                .version = 1,
                .schema = .empty,
                .num_rows = 4,
                .row_groups = .empty,
                .created_by = null,
            };
            try meta.schema.append(alloc, root);
            try meta.schema.append(alloc, id_elem);
            try meta.schema.append(alloc, col2_elem);

            var out: std.ArrayList(u8) = .empty;
            try out.appendSlice(alloc, "PAR1");

            const ids = [_]i64{ 1, 2, 3, 4 };
            const id_enc = try encoder.encodeColumn(alloc, .{
                .values = .{ .i64 = .{ .values = &ids } },
                .schema_elem = &id_elem,
                .path_in_schema = &.{"id"},
                .codec = .UNCOMPRESSED,
            });
            const col2_enc = if (col2_string) blk: {
                const strs = [_][]const u8{ "a", "b", "c", "d" };
                break :blk try encoder.encodeColumn(alloc, .{
                    .values = .{ .string = .{ .values = &strs } },
                    .schema_elem = &col2_elem,
                    .path_in_schema = &.{col2_name},
                    .codec = .UNCOMPRESSED,
                });
            } else blk: {
                const vals = [_]i64{ 10, 20, 30, 40 };
                break :blk try encoder.encodeColumn(alloc, .{
                    .values = .{ .i64 = .{ .values = &vals } },
                    .schema_elem = &col2_elem,
                    .path_in_schema = &.{col2_name},
                    .codec = .UNCOMPRESSED,
                });
            };

            var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = 4 };
            const id_off = out.items.len;
            try out.appendSlice(alloc, id_enc.bytes);
            var id_cm = id_enc.meta;
            id_cm.path_in_schema = .empty;
            try id_cm.path_in_schema.append(alloc, "id");
            id_cm.data_page_offset += @intCast(id_off);
            try rg.columns.append(alloc, .{ .file_path = null, .file_offset = id_cm.data_page_offset, .meta_data = id_cm });
            rg.total_byte_size += id_cm.total_uncompressed_size;

            const c2_off = out.items.len;
            try out.appendSlice(alloc, col2_enc.bytes);
            var c2_cm = col2_enc.meta;
            c2_cm.path_in_schema = .empty;
            try c2_cm.path_in_schema.append(alloc, col2_name);
            c2_cm.data_page_offset += @intCast(c2_off);
            try rg.columns.append(alloc, .{ .file_path = null, .file_offset = c2_cm.data_page_offset, .meta_data = c2_cm });
            rg.total_byte_size += c2_cm.total_uncompressed_size;
            try meta.row_groups.append(alloc, rg);

            var footer: thrift.Writer = .init(alloc);
            try meta.write(&footer);
            try out.appendSlice(alloc, footer.bytes());
            var len_buf: [4]u8 = undefined;
            std.mem.writeInt(u32, &len_buf, @intCast(footer.bytes().len), .little);
            try out.appendSlice(alloc, &len_buf);
            try out.appendSlice(alloc, "PAR1");
            return out.items;
        }
    };

    const Capture = struct {
        var bytes: [8192]u8 = undefined;
        var len: usize = 0;
        fn reset() void {
            len = 0;
        }
        fn text() []const u8 {
            return bytes[0..len];
        }
        fn write(message: []const u8) void {
            const n = @min(message.len, bytes.len - len);
            @memcpy(bytes[len..][0..n], message[0..n]);
            len += n;
        }
    };

    const marker = "SAS_MARKER_DO_NOT_PRINT";
    const sas = "sv=2023-11-03&sp=racwdl&spr=https,http&sig=" ++ marker;
    const base = "https://exampleaccount.blob.core.windows.net/ctr/";
    const good_clean = base ++ "good.parquet";
    const good_url = good_clean ++ "?" ++ sas;
    const diff_name_url = base ++ "diff_name.parquet?" ++ sas;
    const diff_type_url = base ++ "diff_type.parquet?" ++ sas;
    const damaged_clean = base ++ "damaged.parquet";
    const damaged_url = damaged_clean ++ "?" ++ sas;
    const out_clean = base ++ "out/written.parquet";
    const out_url = out_clean ++ "?" ++ sas;
    const trace_clean = base ++ "out/trace.json";
    const trace_url = trace_clean ++ "?" ++ sas;
    const unknown_https_clean = "https://evil.example/unrecognized.parquet";
    const unknown_https_url = unknown_https_clean ++ "?" ++ sas;

    const good_pq = try Helpers.makeParquet(a, "val", false);
    const diff_name_pq = try Helpers.makeParquet(a, "other", false);
    const diff_type_pq = try Helpers.makeParquet(a, "val", true);
    const damaged_pq = try a.dupe(u8, good_pq);
    // Corrupt the first page header right after the leading PAR1 magic so metadata opens but page decode fails.
    @memset(damaged_pq[4..12], 0xff);

    var fake: zpq.io.fake_azure.FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.expected_sas = sas;
    try fake.putBlob("ctr", "good.parquet", good_pq, null);
    try fake.putBlob("ctr", "diff_name.parquet", diff_name_pq, null);
    try fake.putBlob("ctr", "diff_type.parquet", diff_type_pq, null);
    try fake.putBlob("ctr", "damaged.parquet", damaged_pq, null);

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=exampleaccount" };
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };

    var pool: PersistentPool = .sized(256 << 20);
    defer pool.deinit();

    // 1. Successful aggregate query with profile + profile_url upload.
    {
        const body = try std.fmt.allocPrint(
            a,
            "{{\"inputs\":[\"{s}\"],\"aggregate\":\"count(*) AS n, sum(val) AS s\",\"profile\":true,\"profile_url\":\"{s}\"}}",
            .{ good_url, trace_url },
        );
        const resp = try handle(std.testing.io, gpa, env, body, &pool, null);
        defer gpa.free(resp);
        try std.testing.expect(std.mem.indexOf(u8, resp, "\"ok\":true") != null);
        try std.testing.expect(std.mem.indexOf(u8, resp, marker) == null);
        if (zpq.profile.enabled) {
            try std.testing.expect(std.mem.indexOf(u8, resp, "\"profile_trace\":{\"url\":\"" ++ trace_clean ++ "\"") != null);
            const trace = (try fake.getBlobCopy(gpa, "ctr", "out/trace.json")).?;
            defer gpa.free(trace);
            try std.testing.expect(trace.len > 0);
            try std.testing.expect(std.mem.indexOf(u8, trace, good_clean) != null);
            try std.testing.expect(std.mem.indexOf(u8, trace, marker) == null);
            // Whoever compares the two engines sees in the profile which one this was.
            try std.testing.expect(std.mem.indexOf(u8, trace, "\"engine\":\"spine\"") != null);
        }
    }

    // 2. Successful write with SAS on input and output plus profile summary.
    {
        const body = try std.fmt.allocPrint(
            a,
            "{{\"inputs\":[\"{s}\"],\"output_url\":\"{s}\",\"profile\":true}}",
            .{ good_url, out_url },
        );
        const resp = try handle(std.testing.io, gpa, env, body, &pool, null);
        defer gpa.free(resp);
        try std.testing.expect(std.mem.indexOf(u8, resp, "\"ok\":true") != null);
        try std.testing.expect(std.mem.indexOf(u8, resp, "\"output\":\"" ++ out_clean ++ "\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, resp, marker) == null);
    }

    const saved_diag_fn = zpq.frontend.diagnostic_fn;
    zpq.frontend.diagnostic_fn = Capture.write;
    defer zpq.frontend.diagnostic_fn = saved_diag_fn;

    var registry = persistentPoolAdapter(&pool);
    const ctx: engine.Context = .{
        .gpa = gpa,
        .env = env,
        .io = std.testing.io,
        .pool_registry = &registry,
        .meta_cache = pool.metaCache(),
    };

    // 3. Damaged page: service response and CLI decode diagnostic omit the SAS marker.
    {
        const body = try std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}\"],\"aggregate\":\"sum(id) AS s\"}}", .{damaged_url});
        const resp = try handle(std.testing.io, gpa, env, body, &pool, null);
        defer gpa.free(resp);
        try std.testing.expect(std.mem.indexOf(u8, resp, "\"error\":\"engine\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, resp, marker) == null);

        var diag: Diag = .{};
        const parsed = try zpq.core.meaning.ParsedQuery.parseFlags(a, .{ .aggregate = "sum(id) AS s", .rules = zpq.core.meaning.Rules.flags });
        const err = if (engine.runQuery(ctx, .{
            .inputs = &.{damaged_url},
            .plan_source = engine.meaning_plan.source(&parsed),
            .diag = &diag,
        })) |_| return error.TestUnexpectedResult else |e| e;
        try std.testing.expect(diag.detail == .decode);
        try std.testing.expectEqualStrings(damaged_clean, diag.detail.decode.input);
        Capture.reset();
        zpq.frontend.queryError(err, &diag);
        try std.testing.expect(std.mem.indexOf(u8, Capture.text(), damaged_clean) != null);
        try std.testing.expect(std.mem.indexOf(u8, Capture.text(), marker) == null);
    }

    // 4a. Schema mismatch (different column names) on aggregate (scan/execute.zig).
    {
        const body = try std.fmt.allocPrint(
            a,
            "{{\"inputs\":[\"{s}\",\"{s}\"],\"aggregate\":\"count(*) AS n\"}}",
            .{ good_url, diff_name_url },
        );
        const resp = try handle(std.testing.io, gpa, env, body, &pool, null);
        defer gpa.free(resp);
        try std.testing.expect(std.mem.indexOf(u8, resp, "\"reason\":\"SchemaMismatch\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, resp, marker) == null);

        var diag: Diag = .{};
        const parsed = try zpq.core.meaning.ParsedQuery.parseFlags(a, .{ .aggregate = "count(*) AS n", .rules = zpq.core.meaning.Rules.flags });
        const err = if (engine.runQuery(ctx, .{
            .inputs = &.{ good_url, diff_name_url },
            .plan_source = engine.meaning_plan.source(&parsed),
            .diag = &diag,
        })) |_| return error.TestUnexpectedResult else |e| e;
        try std.testing.expect(diag.detail == .schema_mismatch);
        try std.testing.expectEqualStrings(good_clean, diag.detail.schema_mismatch.first_input);
        Capture.reset();
        zpq.frontend.queryError(err, &diag);
        try std.testing.expect(std.mem.indexOf(u8, Capture.text(), good_clean) != null);
        try std.testing.expect(std.mem.indexOf(u8, Capture.text(), marker) == null);
    }

    // 4b. Schema mismatch (incompatible column types) on aggregate (parquet/column_types.zig).
    {
        const body = try std.fmt.allocPrint(
            a,
            "{{\"inputs\":[\"{s}\",\"{s}\"],\"aggregate\":\"min(val) AS m\"}}",
            .{ good_url, diff_type_url },
        );
        const resp = try handle(std.testing.io, gpa, env, body, &pool, null);
        defer gpa.free(resp);
        try std.testing.expect(std.mem.indexOf(u8, resp, "\"reason\":\"SchemaMismatch\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, resp, marker) == null);

        var diag: Diag = .{};
        const parsed = try zpq.core.meaning.ParsedQuery.parseFlags(a, .{ .aggregate = "min(val) AS m", .rules = zpq.core.meaning.Rules.flags });
        const err = if (engine.runQuery(ctx, .{
            .inputs = &.{ good_url, diff_type_url },
            .plan_source = engine.meaning_plan.source(&parsed),
            .diag = &diag,
        })) |_| return error.TestUnexpectedResult else |e| e;
        try std.testing.expect(diag.detail == .column_types);
        try std.testing.expectEqualStrings(good_clean, diag.detail.column_types.first_input);
        Capture.reset();
        zpq.frontend.queryError(err, &diag);
        try std.testing.expect(std.mem.indexOf(u8, Capture.text(), good_clean) != null);
        try std.testing.expect(std.mem.indexOf(u8, Capture.text(), marker) == null);
    }

    // 4c. Schema mismatch on write (engine/write.zig).
    {
        var diag: Diag = .{};
        const err = if (engine.runQuery(ctx, .{
            .inputs = &.{ good_url, diff_name_url },
            .output = out_url,
            .diag = &diag,
        })) |_| return error.TestUnexpectedResult else |e| e;
        try std.testing.expect(diag.detail == .schema_mismatch);
        try std.testing.expectEqualStrings(good_clean, diag.detail.schema_mismatch.first_input);
        Capture.reset();
        zpq.frontend.queryError(err, &diag);
        try std.testing.expect(std.mem.indexOf(u8, Capture.text(), good_clean) != null);
        try std.testing.expect(std.mem.indexOf(u8, Capture.text(), marker) == null);
    }

    // 5. Unrecognized https:// address with query string is cut at `?` in service and CLI errors.
    {
        const body = try std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}\"],\"aggregate\":\"count(*) AS n\"}}", .{unknown_https_url});
        const resp = try handle(std.testing.io, gpa, env, body, &pool, null);
        defer gpa.free(resp);
        try std.testing.expect(std.mem.indexOf(u8, resp, unknown_https_clean) != null);
        try std.testing.expect(std.mem.indexOf(u8, resp, marker) == null);

        var diag: Diag = .{};
        const parsed = try zpq.core.meaning.ParsedQuery.parseFlags(a, .{ .aggregate = "count(*) AS n", .rules = zpq.core.meaning.Rules.flags });
        const err = if (engine.runQuery(ctx, .{
            .inputs = &.{unknown_https_url},
            .plan_source = engine.meaning_plan.source(&parsed),
            .diag = &diag,
        })) |_| return error.TestUnexpectedResult else |e| e;
        Capture.reset();
        zpq.frontend.queryError(err, &diag);
        try std.testing.expect(std.mem.indexOf(u8, Capture.text(), unknown_https_clean) != null);
        try std.testing.expect(std.mem.indexOf(u8, Capture.text(), marker) == null);
    }

    // 6. SQL text quoting a signed URL: syntax error right after the address, syntax error quoting the address,
    //    and an unknown column in the same query (from the service).
    if (comptime @hasDecl(zpq.core.expr.sql_parser, "parseSqlQuery")) {
        const sql_cases = [_][]const u8{
            try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' WHERE", .{good_url}),
            try std.fmt.allocPrint(a, "SELECT * '{s}'", .{good_url}),
            try std.fmt.allocPrint(a, "SELECT no_such_col FROM '{s}'", .{good_url}),
        };
        for (sql_cases) |sql_text| for ([_]bool{ false, true }) |profile| {
            const body = try std.fmt.allocPrint(a, "{{\"sql\":\"{s}\",\"profile\":{}}}", .{ sql_text, profile });
            const resp = try handle(std.testing.io, gpa, env, body, &pool, null);
            defer gpa.free(resp);
            try std.testing.expect(std.mem.indexOf(u8, resp, "\"error\":\"engine\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, resp, marker) == null);
        };
    }
}
