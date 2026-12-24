//! Requests that the new engine answers (`route.zig` sends them here). What every request needs whichever engine
//! answers it stays in `handler.zig`: reading it, its share of the memory, the cap on its answer, errors and profiles.

const std = @import("std");
const zpq = @import("zpq");
const spine = zpq.spine;
const engine = zpq.engine;
const Diag = zpq.core.diag.Diag;
const Response = @import("quoting.zig").Response;
const handler = @import("handler.zig");
const nowNs = zpq.clock.monoNs;

/// What a request needs to run, whatever it asks for.
pub const Setting = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    env: std.process.Environ,
    /// Whoever answers many requests: its connections, and what it knows of the files they read.
    connections: *spine.Transport.Pool,
    pool: *handler.PersistentPool,
    /// For the whole query, granted already.
    memory: usize,
    workers: usize,
    scan_all: bool,
    trust_stats: bool,
    admit: spine.Admit,
    diag: *Diag,
};

/// One query on its way to an answer.
const Running = struct {
    transport: spine.Transport,
    q: spine.Query,

    /// `file`: the version of the Parquet file that the answer goes to, or null if it goes elsewhere.
    fn init(r: *Running, setting: Setting, asked: spine.Query.Source, file: ?zpq.core.schema.ParquetVersion) !void {
        r.transport = .{
            .gpa = setting.gpa,
            .io = setting.io,
            .env = setting.env,
            .lent = setting.connections,
            .known = setting.pool.metaCache().?,
        };
        errdefer r.transport.deinit();
        try r.q.initSource(setting.gpa, asked, null, .{
            .workers = setting.workers,
            .memory = setting.memory,
            .copies = file != null,
            .encodes = file == .v1,
            .scan_all = setting.scan_all,
            .trust_stats = setting.trust_stats,
            .admit = setting.admit,
            .timed = true,
        }, &r.transport, setting.diag);
    }

    fn deinit(r: *Running) void {
        r.q.deinit();
        r.transport.deinit();
    }
};

/// The answer in columns, for whoever takes them as they come. The response is an empty object.
pub fn arrow(setting: Setting, memory: std.mem.Allocator, asked: spine.Query.Source, out: spine.arrow.Out) ![]u8 {
    var running: Running = undefined;
    try running.init(setting, asked, null);
    defer running.deinit();
    const q = &running.q;
    var names: std.heap.ArenaAllocator = .init(setting.gpa);
    defer names.deinit();
    const columns: spine.arrow.Columns = try .of(names.allocator(), q.schema(), q.shape(), setting.diag);
    var sink: spine.arrow.Sink = .init(columns, out, setting.diag);
    _ = try q.run(setting.gpa, sink.sink());
    return memory.dupe(u8, "{}");
}

/// The answer to one SQL text as a response, built in `memory`:
/// `{"ok":true,"ndjson":"{\"n\":1}\n"}`, and `"decimal"` with the names of the columns that are DECIMAL.
pub fn sql(setting: Setting, memory: std.mem.Allocator, text: []const u8) ![]u8 {
    var running: Running = undefined;
    try running.init(setting, .{ .sql = text }, null);
    defer running.deinit();
    const q = &running.q;
    var response: Response = undefined;
    try response.begin(memory);
    defer response.out.deinit();
    var sink = spine.jsonl.Sink.initShape(q.schema(), q.shape(), &response.rows.writer, setting.diag);
    sink.restart = response.restart();
    _ = q.run(setting.gpa, sink.sink()) catch |err| return noRoom(err);
    const w = response.end() catch |err| return noRoom(err);
    writeDecimalNames(w, q) catch |err| return noRoom(err);
    w.writeByte('}') catch |err| return noRoom(err);
    return response.out.toOwnedSlice();
}

/// The answer to an aggregate, built in `memory`, and what it took:
/// `{"ok":true,"agg":{"n":1},"files_in":1,...}`, where `"agg"` is an array of rows if there are groups. It comes first
/// because it is written while the query runs, and the numbers are known when that is over.
pub fn aggregate(setting: Setting, memory: std.mem.Allocator, asked: spine.FlagQuery) ![]u8 {
    const started = nowNs();
    if (setting.pool.per_call_stats) setting.pool.resetStats();
    var running: Running = undefined;
    try running.init(setting, .{ .flags = asked }, null);
    defer running.deinit();
    const q = &running.q;
    var out: std.Io.Writer.Allocating = .init(memory);
    defer out.deinit();
    const w = &out.writer;
    w.writeAll(before_rows) catch |err| return noRoom(err);
    const state = (if (asked.group_by == null) rows: {
        var sink = spine.jsonl.Sink.initShape(q.schema(), q.shape(), w, setting.diag);
        sink.restart = .{ .ctx = &out, .run = withoutRows };
        break :rows q.runInto(setting.gpa, sink.sink(), true);
    } else rows: {
        var sink = spine.json.Sink.initShape(q.schema(), q.shape(), w, setting.diag);
        sink.restart = .{ .ctx = &out, .run = withoutRows };
        break :rows q.runInto(setting.gpa, sink.sink(), true);
    }) catch |err| return noRoom(err);
    // Both end with a newline, for a terminal.
    out.shrinkRetainingCapacity(out.written().len - 1);
    const s = state.summary;
    writeDecimalNames(w, q) catch |err| return noRoom(err);
    writeCounts(w, s) catch |err| return noRoom(err);
    w.print(",\"row_groups_pruned\":{d},\"row_groups_full_match\":{d},\"cols_stat_pruned\":0", .{ s.row_groups_pruned, s.row_groups_full_match }) catch |err| return noRoom(err);
    writeTimes(w, s, started, "") catch |err| return noRoom(err);
    writeReading(w, s, setting.pool) catch |err| return noRoom(err);
    return out.toOwnedSlice();
}

const before_rows = "{\"ok\":true,\"agg\":";

/// An attempt that is given up leaves nothing: the next one begins with the first row.
fn withoutRows(ctx: *anyopaque) anyerror!void {
    const out: *std.Io.Writer.Allocating = @ptrCast(@alignCast(ctx));
    out.shrinkRetainingCapacity(before_rows.len);
}

/// Where the rows of a request go if not into its response, and how.
pub const Written = struct {
    path: []const u8,
    codec: ?zpq.core.schema.CompressionCodec,
    /// The memory limit that the request names. Only that may change what is written.
    limit: ?usize,
    /// Whether columns with a dictionary get a Bloom filter by themselves, and those that get one because they are named.
    parquet_version: zpq.core.schema.ParquetVersion,
    compress_priority: engine.CompressPriority,
    row_group: engine.RowGroupTarget,
    dictionary_blooms: bool,
    blooms: []const engine.BloomSpec,
    fsync: bool,
    /// The file of whoever gives it its name later, or null to do that here.
    staged: ?*zpq.output_publication.OutputPublication,
    /// Response byte ceiling (`max_result_bytes`), validated before publishing local or remote output.
    max_result_bytes: usize = std.math.maxInt(usize),
};

fn ensurePoolOutput(
    ctx: *anyopaque,
    gpa: std.mem.Allocator,
    creds: spine.output_remote.Credentials,
    bucket: []const u8,
) anyerror!*spine.output_remote.OutputLane {
    const self: *handler.PersistentPool = @ptrCast(@alignCast(ctx));
    return self.ensureOutput(gpa, creds, bucket);
}

/// Writes a Parquet file. It is there in full or not at all, and then the response says what was written.
pub fn write(setting: Setting, memory: std.mem.Allocator, asked: spine.FlagQuery, to: Written) ![]u8 {
    const started = nowNs();
    if (setting.pool.per_call_stats) setting.pool.resetStats();
    var running: Running = undefined;
    try running.init(setting, .{ .flags = asked }, to.parquet_version);
    defer running.deinit();
    const q = &running.q;
    var arena: std.heap.ArenaAllocator = .init(setting.gpa);
    defer arena.deinit();
    const blooms = try spine.parquet.resolveBlooms(arena.allocator(), q.schema(), q.parquetLayout(), to.blooms, setting.diag);
    const how: spine.parquet.Options = .{
        .codec = to.codec,
        .zstd = .{ .lambda = to.compress_priority.lambda() },
        .parquet_version = to.parquet_version,
        .cuts = .under(.{
            .rows = std.math.cast(usize, to.row_group.rows) orelse std.math.maxInt(usize),
            .bytes = to.row_group.bytes,
        }, to.limit),
        .dictionary_bloom = to.dictionary_blooms,
        .bloom_fpp = blooms,
    };

    var inputs = try spine.output_file.inputPaths(setting.gpa, q.bound.sources);
    defer inputs.deinit(setting.gpa);

    if (zpq.core.remote_url.isRemoteUrl(to.path)) {
        try spine.output_remote.checkNotInput(setting.gpa, setting.env, to.path, inputs.items);
        var state: spine.contract.Run = undefined;
        var remote: spine.output_remote.Target = .{};
        var file = spine.parquet.ParquetSink.initTarget(q.schema(), q.parquetLayout(), remote.target());
        file.options = how;
        file.timed = true;
        defer file.deinit();

        var prepared: PreparedWriteResponse = .{
            .setting = setting,
            .memory = memory,
            .q = q,
            .state = &state,
            .file = &file,
            .remote = &remote,
            .path = to.path,
            .started = started,
            .max_result_bytes = to.max_result_bytes,
        };
        defer prepared.deinit();

        try remote.open(setting.gpa, setting.io, setting.env, to.path, .{
            .memory = setting.memory,
            .ensure_output = .{ .ctx = @ptrCast(setting.pool), .ensure = ensurePoolOutput },
            .pre_publish = .{ .ctx = &prepared, .check = PreparedWriteResponse.check },
            .diag = setting.diag,
        });
        defer remote.deinit();

        try q.runIntoAt(setting.gpa, file.sink(), true, null, &state);
        file.addTo(&state.summary);
        return prepared.finish();
    }

    var own: zpq.output_publication.OutputPublication = .{};
    const publication = to.staged orelse &own;
    publication.fsync = to.fsync;
    var kept = false;
    defer if (!kept or to.staged == null) publication.abort();
    _ = try publication.prepare(setting.io, to.path, inputs.items);
    const fd = publication.fd orelse return error.BadOutputUrl;
    var target: spine.output_file.Target = .{
        .fd = fd,
        .seekable = true,
        .share = try spine.output_file.sharesBlocks(setting.env, inputs.items, fd),
    };
    var file = spine.parquet.ParquetSink.initTarget(q.schema(), q.parquetLayout(), target.target());
    file.options = how;
    file.timed = true;
    defer file.deinit();
    var state = try q.runInto(setting.gpa, file.sink(), true);
    file.addTo(&state.summary);

    // The response is built and size-checked before the file gets its name: if memory or max_result_bytes
    // fails, an earlier file stays untouched.
    const response = writtenResponse(setting, memory, to.path, state.summary, file.bytes_written, .{}, started) catch |err|
        return noRoom(err);
    if (response.len > to.max_result_bytes) {
        memory.free(response);
        return error.ResultTooLarge;
    }
    if (to.staged == null) publication.commit(setting.io) catch |err| {
        memory.free(response);
        return err;
    };
    kept = true;
    return response;
}

/// Counts bytes written without allocating.
const CountingWriter = struct {
    count: usize = 0,
    buf: [256]u8 = undefined,
    interface: std.Io.Writer = undefined,

    fn init(self: *CountingWriter) *std.Io.Writer {
        self.count = 0;
        self.interface = .{
            .vtable = &.{ .drain = drain },
            .buffer = &self.buf,
        };
        return &self.interface;
    }

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *CountingWriter = @fieldParentPtr("interface", w);
        self.count += w.end;
        w.end = 0;
        var consumed: usize = 0;
        for (data[0 .. data.len - 1]) |slice| {
            self.count += slice.len;
            consumed += slice.len;
        }
        const last = data[data.len - 1];
        self.count += last.len * splat;
        consumed += last.len * splat;
        return consumed;
    }

    fn total(self: *const CountingWriter) usize {
        return self.count + self.interface.end;
    }
};

/// Reserves and size-checks the remote write response BEFORE the final publish RPC so neither
/// out-of-memory nor `max_result_bytes` can ever reject a write after the remote object is replaced.
const PreparedWriteResponse = struct {
    setting: Setting,
    memory: std.mem.Allocator,
    q: *const spine.Query,
    state: *const spine.contract.Run,
    file: *const spine.parquet.ParquetSink,
    remote: *const spine.output_remote.Target,
    path: []const u8,
    started: i64,
    max_result_bytes: usize,
    buf: ?[]u8 = null,

    // Covers digit growth in `total_ms`, `mp_complete`, `scan_ns`, `footer_ns`, and single-PUT pool counters
    // between `pre_publish` and `finish`.
    const publish_slack: usize = 64;

    fn deinit(self: *PreparedWriteResponse) void {
        if (self.buf) |b| self.memory.free(b);
        self.buf = null;
    }

    fn check(ctx: *anyopaque) anyerror!void {
        const self: *PreparedWriteResponse = @ptrCast(@alignCast(ctx));
        if (self.buf) |old| {
            self.memory.free(old);
            self.buf = null;
        }
        var preview = self.state.summary;
        self.q.fillInputSummary(&preview);
        self.file.addTo(&preview);
        preview.open_ns = self.q.open_ns;
        preview.parse_ns = self.q.parse_ns;
        var counter: CountingWriter = .{};
        const cw = counter.init();
        writeWrittenBody(cw, self.setting, self.path, preview, self.file.bytes_written, self.remote.currentStats(), self.started) catch unreachable;
        const need = counter.total() + publish_slack;
        if (need > self.max_result_bytes) return error.ResultTooLarge;
        self.buf = try self.memory.alloc(u8, need);
    }

    /// Infallibly formats the final response into the pre-reserved buffer after publish succeeded.
    fn finish(self: *PreparedWriteResponse) []u8 {
        const buf = self.buf.?;
        self.buf = null;
        var fixed = std.Io.Writer.fixed(buf);
        writeWrittenBody(&fixed, self.setting, self.path, self.state.summary, self.file.bytes_written, self.remote.stats, self.started) catch unreachable;
        const actual = fixed.end;
        if (self.memory.resize(buf, actual)) return buf[0..actual];
        // Trailing ASCII spaces keep valid RFC 8259 JSON with exact allocation length when the allocator cannot shrink.
        @memset(buf[actual..], ' ');
        return buf;
    }
};

fn writtenResponse(
    setting: Setting,
    memory: std.mem.Allocator,
    path: []const u8,
    s: spine.contract.Summary,
    bytes: u64,
    mp_stats: spine.output_remote.Stats,
    started: i64,
) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(memory);
    defer out.deinit();
    try writeWrittenBody(&out.writer, setting, path, s, bytes, mp_stats, started);
    return out.toOwnedSlice();
}

fn writeWrittenBody(
    w: *std.Io.Writer,
    setting: Setting,
    path: []const u8,
    s: spine.contract.Summary,
    bytes: u64,
    mp_stats: spine.output_remote.Stats,
    started: i64,
) !void {
    try w.writeAll("{\"ok\":true,\"output\":");
    try engine.writeRedactedJsonQuoted(w, zpq.core.remote_url.stripQuery(path));
    try writeCounts(w, s);
    try w.print(",\"bytes_out\":{d},\"row_groups_kept\":{d}", .{ bytes, s.row_groups_in - s.row_groups_pruned });
    var mp_buf: [96]u8 = undefined;
    const more_wall = std.fmt.bufPrint(&mp_buf, ",\"mp_await\":{d},\"mp_complete\":{d}", .{
        mp_stats.await_ns / std.time.ns_per_ms,
        mp_stats.complete_ns / std.time.ns_per_ms,
    }) catch unreachable;
    try writeTimes(w, s, started, more_wall);
    const known = setting.pool.metaCache().?.snapshotStats();
    try w.print(",\"meta_cache\":{{\"hits\":{d},\"misses\":{d},\"revalidations\":{d},\"invalidations\":{d},\"inserts\":{d},\"evictions\":{d}}}", .{
        known.hits, known.misses, known.revalidations, known.invalidations, known.inserts, known.evictions,
    });
    try writeReading(w, s, setting.pool);
}

/// What was read, as every response without SQL says it. A number that isn't measured is 0.
fn writeCounts(w: *std.Io.Writer, s: spine.contract.Summary) !void {
    try w.print(",\"files_in\":{d},\"rows_in\":{d},\"rows_scanned\":{d},\"rows_matched\":{d},\"row_groups_in\":{d},\"bytes_in\":{d}", .{
        s.files_in, s.rows_in, s.rows_scanned, s.rows_matched, s.row_groups_in, s.bytes_in,
    });
}

/// How long it took, and each step summed over the workers.
fn writeTimes(w: *std.Io.Writer, s: spine.contract.Summary, started: i64, more_wall: []const u8) !void {
    const ms = std.time.ns_per_ms;
    try w.print(",\"total_ms\":{d},\"wall_ms\":{{\"open\":{d},\"parse\":{d},\"scan\":{d},\"footer\":{d}{s}}},\"worker_ms\":{{\"decode\":{d},\"filter\":{d},\"fold\":{d},\"encode\":{d},\"sink\":{d}}}", .{
        @divTrunc(nowNs() - started, ms),
        s.open_ns / ms,
        s.parse_ns / ms,
        s.scan_ns / ms,
        s.footer_ns / ms,
        more_wall,
        s.decode_ns / ms,
        s.filter_ns / ms,
        s.fold_ns / ms,
        s.encode_ns / ms,
        s.sink_ns / ms,
    });
}

/// The end of a response: what dictionaries and Bloom filters saved, and what the connections did.
fn writeReading(w: *std.Io.Writer, s: spine.contract.Summary, pool: *handler.PersistentPool) !void {
    try w.writeByte(',');
    try engine.writeMembershipJson(w, .{ .row_groups_bloom = s.bloom_pruned, .row_groups_dict = s.dict_pruned });
    try w.writeByte(',');
    try handler.writePoolStats(w, pool.stats());
    try w.writeByte('}');
}

/// `,"decimal":["price"]`: the columns that are DECIMAL, which a reader has to parse as such. Nothing if there are none.
fn writeDecimalNames(w: *std.Io.Writer, q: *const spine.Query) !void {
    var between: []const u8 = ",\"decimal\":[";
    if (q.shape()) |shape| {
        for (shape) |item| {
            const decimal = switch (item.is) {
                .column => |column| q.schema()[column.slot].meaning == .decimal,
                .avg_state => |state| state.decimal_scale != null,
                .group => false,
            };
            if (decimal) try name(w, &between, item.name);
        }
    } else {
        for (q.schema()) |field| if (field.meaning == .decimal) try name(w, &between, field.name);
    }
    if (between.len == 1) try w.writeByte(']');
}

fn name(w: *std.Io.Writer, between: *[]const u8, text: []const u8) !void {
    try w.writeAll(between.*);
    between.* = ",";
    try engine.writeJsonQuoted(w, text);
}

const noRoom = Response.noRoom;
