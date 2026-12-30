//! Runs the query of a request. What every request needs is in `handler.zig`: reading it, its share of the memory, the
//! cap on its answer, errors and profiles.

const std = @import("std");
const zpq = @import("zpq");
const engine = zpq.engine;
const Diag = zpq.core.diag.Diag;
const Response = @import("quoting.zig").Response;
const handler = @import("handler.zig");
const worker = @import("worker.zig");
const nowNs = zpq.clock.monoNs;

/// What a request needs to run, whatever it asks for.
pub const Setting = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    env: std.process.Environ,
    /// Whoever answers many requests: its connections, and what it knows of the files they read.
    connections: *engine.Transport.Pool,
    pool: *handler.PersistentPool,
    /// For the whole query, granted already.
    memory: usize,
    workers: usize,
    scan_all: bool,
    trust_stats: bool,
    admit: engine.Admit,
    /// What records the query, if the request asks for that. Its own memory isn't part of `memory`.
    profiler: ?*zpq.profile.Profiler,
    /// Where the trace of that goes, if anywhere.
    trace: ?*handler.TraceTarget,
    diag: *Diag,
};

/// One query on its way to an answer.
pub const Running = struct {
    transport: engine.Transport,
    q: engine.Query,

    const OutFile = struct { version: zpq.core.schema.ParquetVersion, cut_groups: bool = false };

    /// `file`: the Parquet file that the answer goes to, or null if it goes elsewhere.
    pub fn init(r: *Running, setting: Setting, asked: engine.Query.Source, file: ?OutFile) !void {
        r.transport = .{
            .gpa = setting.gpa,
            .io = setting.io,
            .env = setting.env,
            .lent = setting.connections,
            .known = setting.pool.metaCache().?,
        };
        errdefer r.transport.deinit();
        try r.q.initSourceProfiled(setting.gpa, asked, null, .{
            .workers = setting.workers,
            .memory = setting.memory,
            .copies = file != null,
            .cut_groups = if (file) |f| f.cut_groups else false,
            .encodes = if (file) |f| f.version == .v1 else false,
            .scan_all = setting.scan_all,
            .trust_stats = setting.trust_stats,
            .admit = setting.admit,
            .timed = true,
        }, &r.transport, setting.diag, setting.profiler);
        errdefer r.q.deinit();
        const trace = setting.trace orelse return;
        // Now every pattern and every table in the text has its files, and none of their rows has been read.
        var files = try engine.output_file.inputPaths(setting.gpa, r.q.bound.sources);
        defer files.deinit(setting.gpa);
        try trace.keepOff(setting.gpa, setting.env, files.items);
        trace.apart = true;
    }

    /// The query's rows into `sink`, recorded if the request asks for that.
    fn run(r: *const Running, setting: Setting, sink: engine.contract.Sink, timed: bool) !engine.contract.Run {
        return r.q.runIntoProfiled(setting.gpa, sink, timed, setting.profiler);
    }

    pub fn deinit(r: *Running) void {
        r.q.deinit();
        r.transport.deinit();
    }
};

/// The answer in columns, for whoever takes them as they come. The response is an empty object.
pub fn arrow(setting: Setting, memory: std.mem.Allocator, asked: engine.Query.Source, out: engine.arrow.Out) ![]u8 {
    var running: Running = undefined;
    try running.init(setting, asked, null);
    defer running.deinit();
    const q = &running.q;
    var names: std.heap.ArenaAllocator = .init(setting.gpa);
    defer names.deinit();
    const columns: engine.arrow.Columns = try .of(names.allocator(), q.schema(), q.shape(), setting.diag);
    var sink: engine.arrow.Sink = .init(columns, out, setting.diag);
    if (!q.isPinned()) sink.recheck = .{};
    _ = try running.run(setting, sink.sink(), false);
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
    var sink = engine.jsonl.Sink.initShape(q.schema(), q.shape(), &response.rows.writer, setting.diag);
    sink.restart = response.restart();
    _ = running.run(setting, sink.sink(), false) catch |err| return noRoom(err);
    const w = response.end() catch |err| return noRoom(err);
    writeDecimalNames(w, q) catch |err| return noRoom(err);
    w.writeByte('}') catch |err| return noRoom(err);
    return response.out.toOwnedSlice();
}

/// The answer to an aggregate, built in `memory`, and what it took:
/// `{"ok":true,"agg":{"n":1},"files_in":1,...}`, where `"agg"` is an array of rows if there are groups. It comes first
/// because it is written while the query runs, and the numbers are known when that is over. `part`: what else a coordinator
/// of zpq 0.6 wants to know, if it asks.
pub fn aggregate(setting: Setting, memory: std.mem.Allocator, asked: engine.FlagQuery, part: ?*const worker.Asked) ![]u8 {
    const started = nowNs();
    if (setting.pool.per_call_stats) setting.pool.resetStats();
    var running: Running = undefined;
    try running.init(setting, .{ .flags = asked }, null);
    defer running.deinit();
    const q = &running.q;
    if (part) |it| try it.check(q, setting.diag);
    const fields = if (part == null) q.schema() else worker.Asked.fields(q.arena.allocator(), q.schema()) catch |err| return q.charged.refusal(err);
    var out: std.Io.Writer.Allocating = .init(memory);
    defer out.deinit();
    const w = &out.writer;
    w.writeAll(before_rows) catch |err| return noRoom(err);
    const grouped = if (asked.parsed) |parsed| parsed.keys != null else asked.group_by != null;
    const state = (if (!grouped) rows: {
        var sink = engine.jsonl.Sink.initShape(fields, q.shape(), w, setting.diag);
        sink.restart = .{ .ctx = &out, .run = withoutRows };
        break :rows running.run(setting, sink.sink(), true);
    } else rows: {
        var sink = engine.json.Sink.initShape(fields, q.shape(), w, setting.diag);
        sink.restart = .{ .ctx = &out, .run = withoutRows };
        break :rows running.run(setting, sink.sink(), true);
    }) catch |err| return noRoom(err);
    // Both end with a newline, for a terminal.
    out.shrinkRetainingCapacity(out.written().len - 1);
    const s = state.summary;
    writeDecimalNames(w, q) catch |err| return noRoom(err);
    writeCounts(w, s) catch |err| return noRoom(err);
    w.print(",\"row_groups_pruned\":{d},\"row_groups_full_match\":{d},\"cols_stat_pruned\":0", .{ s.row_groups_pruned, s.row_groups_full_match }) catch |err| return noRoom(err);
    if (part) |it| it.write(q.arena.allocator(), w, q, setting.env) catch |err| return noRoom(q.charged.refusal(err));
    writeTimes(w, s, started, "") catch |err| return noRoom(err);
    writeReading(w, s, setting.pool) catch |err| return noRoom(err);
    return out.toOwnedSlice();
}

/// The groups of one worker's share, for whoever puts them together with the others':
/// `{"partial_version":1,"groups":"<base64>","files_in":1,...}`, with the numbers that an aggregate has. All of it takes
/// `most` bytes at most.
pub fn partial(setting: Setting, memory: std.mem.Allocator, question: engine.partial.Question, share: engine.partial.Share, most: usize) ![]u8 {
    const started = nowNs();
    if (setting.pool.per_call_stats) setting.pool.resetStats();
    var running: Running = undefined;
    try running.init(setting, .{ .part = .{ .question = question, .files = share.files } }, null);
    defer running.deinit();
    var taker = engine.partial.Taker.init(&running.q, setting.gpa, &share, question.program, (most -| numbers_at_most) / 4 * 3);
    defer taker.deinit();
    const state = try running.run(setting, taker.sink(), true);
    const bytes = taker.encoded();
    var out: std.Io.Writer.Allocating = .init(memory);
    defer out.deinit();
    const w = &out.writer;
    out.ensureTotalCapacityPrecise(std.base64.standard.Encoder.calcSize(bytes.len) + numbers_at_most) catch |err| return noRoom(err);
    w.print("{{\"partial_version\":1,\"groups\":\"{b64}\"", .{bytes}) catch |err| return noRoom(err);
    const s = state.summary;
    writeCounts(w, s) catch |err| return noRoom(err);
    writeTimes(w, s, started, "") catch |err| return noRoom(err);
    writeReading(w, s, setting.pool) catch |err| return noRoom(err);
    return out.toOwnedSlice();
}

/// What stands beside the groups in an answer.
const numbers_at_most = 4 << 10;

/// The types of a worker's files, see `partial.typesOf`.
pub fn typesOf(setting: Setting, arena: std.mem.Allocator, files: []const engine.partial.Piece) ![]const u8 {
    var transport: engine.Transport = .{
        .gpa = setting.gpa,
        .io = setting.io,
        .env = setting.env,
        .lent = setting.connections,
        .known = setting.pool.metaCache().?,
    };
    defer transport.deinit();
    return engine.partial.typesOf(arena, &transport, files, null);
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
    compress_priority: zpq.core.parquet.compression.CompressPriority,
    row_group: ?zpq.engine.parquet.Cuts = null,
    dictionary_blooms: bool,
    blooms: []const zpq.engine.parquet.BloomSpec,
    fsync: bool,
    /// The file of whoever gives it its name later, or null to do that here.
    staged: ?*zpq.output_publication.OutputPublication,
    /// Response byte ceiling (`max_result_bytes`), validated before publishing local or remote output.
    max_result_bytes: usize = std.math.maxInt(usize),
};

fn ensurePoolOutput(ctx: *anyopaque, gpa: std.mem.Allocator) anyerror!*engine.output_remote.OutputLane {
    const self: *handler.PersistentPool = @ptrCast(@alignCast(ctx));
    return self.ensureOutput(gpa);
}

/// Writes a Parquet file. It is there in full or not at all, and then the response says what was written.
pub fn write(setting: Setting, memory: std.mem.Allocator, asked: engine.FlagQuery, to: Written) ![]u8 {
    const started = nowNs();
    if (setting.pool.per_call_stats) setting.pool.resetStats();
    var running: Running = undefined;
    try running.init(setting, .{ .flags = asked }, .{
        .version = to.parquet_version,
        .cut_groups = to.row_group != null,
    });
    defer running.deinit();
    const q = &running.q;
    var arena: std.heap.ArenaAllocator = .init(setting.gpa);
    defer arena.deinit();
    const blooms = try engine.parquet.resolveBlooms(arena.allocator(), q.schema(), q.parquetLayout(), to.blooms, setting.diag);
    const rg = to.row_group orelse engine.parquet.Cuts{};
    const how: engine.parquet.Options = .{
        .codec = to.codec orelse try q.repackCodec(setting.gpa),
        .zstd = .{ .lambda = to.compress_priority.lambda() },
        .parquet_version = to.parquet_version,
        .cuts = .under(.{
            .rows = std.math.cast(usize, rg.rows) orelse std.math.maxInt(usize),
            .bytes = rg.bytes,
        }, to.limit),
        .dictionary_bloom = to.dictionary_blooms,
        .bloom_fpp = blooms,
        .strip_carried_claims = setting.scan_all,
    };

    var inputs = try engine.output_file.inputPaths(setting.gpa, q.bound.sources);
    defer inputs.deinit(setting.gpa);

    if (zpq.core.remote_url.isRemoteUrl(to.path)) {
        try engine.output_remote.checkNotInput(setting.gpa, setting.env, to.path, inputs.items);
        var state: engine.contract.Run = undefined;
        var remote: engine.output_remote.Target = .{};
        var file = engine.parquet.ParquetSink.initTarget(q.schema(), q.parquetLayout(), remote.target());
        file.options = how;
        file.timed = true;
        file.profiler = setting.profiler;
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

        try q.runIntoAt(setting.gpa, file.sink(), true, setting.profiler, &state);
        file.addTo(&state.summary);
        if (setting.profiler) |p| p.noteSinkEncode(file.encode_ns);
        return prepared.finish();
    }

    if (zpq.core.remote_url.isGsUrl(to.path)) {
        Diag.keepInput(setting.diag, to.path, error.FileNotFound);
        return error.BadOutputUrl;
    }

    var own: zpq.output_publication.OutputPublication = .{};
    const publication = to.staged orelse &own;
    publication.fsync = to.fsync;
    var kept = false;
    defer if (!kept or to.staged == null) publication.abort();
    _ = try publication.prepare(setting.io, to.path, inputs.items);
    const fd = publication.fd orelse return error.BadOutputUrl;
    var target: engine.output_file.Target = .{
        .fd = fd,
        .seekable = true,
        .share = try engine.output_file.sharesBlocks(setting.env, inputs.items, fd),
    };
    var file = engine.parquet.ParquetSink.initTarget(q.schema(), q.parquetLayout(), target.target());
    file.options = how;
    file.timed = true;
    file.profiler = setting.profiler;
    defer file.deinit();
    var state = try running.run(setting, file.sink(), true);
    file.addTo(&state.summary);
    if (setting.profiler) |p| p.noteSinkEncode(file.encode_ns);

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

/// The response of a write to S3 or Azure. Its text and its memory are there before the last request makes the object
/// visible, so that neither can fail a write whose object is out already.
const PreparedWriteResponse = struct {
    setting: Setting,
    memory: std.mem.Allocator,
    q: *const engine.Query,
    state: *const engine.contract.Run,
    file: *const engine.parquet.ParquetSink,
    remote: *const engine.output_remote.Target,
    path: []const u8,
    started: i64,
    max_result_bytes: usize,
    /// As it stood before the last request.
    before: []u8 = &.{},
    buf: []u8 = &.{},

    /// For the digits that times and the pool's numbers gain with the last request.
    const publish_slack: usize = 256;

    fn deinit(self: *PreparedWriteResponse) void {
        self.setting.gpa.free(self.before);
        self.memory.free(self.buf);
        self.before = &.{};
        self.buf = &.{};
    }

    fn check(ctx: *anyopaque) anyerror!void {
        const self: *PreparedWriteResponse = @ptrCast(@alignCast(ctx));
        self.deinit();
        var preview = self.state.summary;
        self.q.fillInputSummary(&preview);
        self.file.addTo(&preview);
        preview.open_ns = self.q.open_ns;
        preview.parse_ns = self.q.parse_ns;
        self.before = writtenResponse(self.setting, self.setting.gpa, self.path, preview, self.file.bytes_written, self.remote.currentStats(), self.started) catch |err|
            return noRoom(err);
        if (self.before.len > self.max_result_bytes) return error.ResultTooLarge;
        self.buf = try self.memory.alloc(u8, @min(self.before.len + publish_slack, self.max_result_bytes));
    }

    /// With the numbers as they are now. Other queries count in the same pool meanwhile, so there is no bound on how
    /// long that gets: what doesn't fit is told as it stood before the last request.
    fn finish(self: *PreparedWriteResponse) []u8 {
        const buf = self.buf;
        self.buf = &.{};
        var fixed: std.Io.Writer = .fixed(buf);
        const len = if (writeWrittenBody(&fixed, self.setting, self.path, self.state.summary, self.file.bytes_written, self.remote.stats, self.started))
            fixed.end
        else |_| len: {
            @memcpy(buf[0..self.before.len], self.before);
            break :len self.before.len;
        };
        if (self.memory.resize(buf, len)) return buf[0..len];
        // Spaces behind it are still JSON, and the caller frees what was allocated.
        @memset(buf[len..], ' ');
        return buf;
    }
};

fn writtenResponse(
    setting: Setting,
    memory: std.mem.Allocator,
    path: []const u8,
    s: engine.contract.Summary,
    bytes: u64,
    mp_stats: engine.output_remote.Stats,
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
    s: engine.contract.Summary,
    bytes: u64,
    mp_stats: engine.output_remote.Stats,
    started: i64,
) !void {
    try w.writeAll("{\"ok\":true,\"output\":");
    try zpq.core.json_string.writeRedactedJsonQuoted(w, zpq.core.remote_url.stripQuery(path));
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
fn writeCounts(w: *std.Io.Writer, s: engine.contract.Summary) !void {
    try w.print(",\"files_in\":{d},\"rows_in\":{d},\"rows_scanned\":{d},\"rows_matched\":{d},\"row_groups_in\":{d},\"bytes_in\":{d}", .{
        s.files_in, s.rows_in, s.rows_scanned, s.rows_matched, s.row_groups_in, s.bytes_in,
    });
}

/// How long it took, and each step summed over the workers.
fn writeTimes(w: *std.Io.Writer, s: engine.contract.Summary, started: i64, more_wall: []const u8) !void {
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

/// One aggregate result as a JSON value. The CLI and Lambda responses both go through here so they escape strings and
/// spell NULL and NaN the same way.
/// `"membership":{...}`: what Bloom filter and dictionary probing read, and the row groups each ruled out beyond
/// statistics (already counted in `row_groups_pruned`).
fn writeMembershipJson(writer: anytype, s: zpq.core.filter.membership.Stats) !void {
    try writer.print(
        "\"membership\":{{\"bloom_pruned\":{d},\"dict_pruned\":{d},\"filters\":{d},\"dictionaries\":{d},\"requests\":{d},\"bytes\":{d},\"suffix_bytes\":{d},\"bloom_stopped\":{},\"dict_stopped\":{},\"bloom_skipped_oversize\":{d},\"request_kb\":{d},\"us\":{d}}}",
        .{
            s.row_groups_bloom, s.row_groups_dict,        s.filters,              s.dictionaries,
            s.requests,         s.bytes,                  s.suffix_bytes,         s.bloom_stopped,
            s.dict_stopped,     s.bloom_skipped_oversize, s.request_bytes / 1024, s.ns / std.time.ns_per_us,
        },
    );
}

/// The end of a response: what dictionaries and Bloom filters saved, and what the connections did.
fn writeReading(w: *std.Io.Writer, s: engine.contract.Summary, pool: *handler.PersistentPool) !void {
    try w.writeByte(',');
    try writeMembershipJson(w, .{ .row_groups_bloom = s.bloom_pruned, .row_groups_dict = s.dict_pruned });
    try w.writeByte(',');
    try handler.writePoolStats(w, pool.stats());
    try w.writeByte('}');
}

/// `,"decimal":["price"]`: the columns that are DECIMAL, which a reader has to parse as such. Nothing if there are none.
fn writeDecimalNames(w: *std.Io.Writer, q: *const engine.Query) !void {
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
    try zpq.core.json_string.writeJsonQuoted(w, text);
}

const noRoom = Response.noRoom;

/// The worker that expands globs also measures the columns used by the query.
/// No plan runs here. The other workers get the same schema and opaque versions.
pub fn preparePartial(
    setting: Setting,
    memory: std.mem.Allocator,
    question: engine.partial.Question,
    files: []const []const u8,
    round: [16]u8,
    options: engine.partial.ReadOptions,
) ![]u8 {
    const pieces = try memory.alloc(engine.Piece, files.len);
    defer memory.free(pieces);
    for (pieces, files) |*piece, file| piece.* = .{ .path = file };
    var running: Running = undefined;
    try running.init(setting, .{ .part = .{
        .question = question,
        .files = pieces,
        .only_cut = true,
    } }, null);
    defer running.deinit();
    const q = &running.q;
    const prepared = q.splitFiles(q.cut.?.split, if (options.by_key) |by| .{
        .join = question.text.flags.join.?,
        .workers = by.workers,
        .must = by.must,
        .scan_all = options.scan_all orelse false,
    } else null) catch |err| return q.charged.refusal(err);
    const arena = q.arena.allocator();
    const schema = engine.partial.settled(q, arena) catch |err| return q.charged.refusal(err);
    const enc = std.base64.standard.Encoder;
    const encoded = arena.alloc(u8, enc.calcSize(schema.len)) catch |err| return q.charged.refusal(err);
    const token = std.fmt.bytesToHex(round, .lower);
    var reply: engine.partial.Preparation = .{
        .round = &token,
        .program = question.program,
        .split = q.cut.?.tables[q.cut.?.split.index()].name,
        .inputs = prepared.inputs,
        .row_group_counts = prepared.row_group_counts,
        .read_bytes = prepared.read_bytes,
        .versions = prepared.versions,
        .others = prepared.others,
        .shares = prepared.shares,
        .schema = enc.encode(encoded, schema),
        .joined = q.cut.?.joined,
    };
    const seal = std.fmt.bytesToHex(engine.partial.sealOf(question, files, options, reply), .lower);
    reply.seal = &seal;
    return std.json.Stringify.valueAlloc(memory, reply, .{});
}
