//! `zpq query`: runs a query and writes its answer, its summary and its profile.

const std = @import("std");
const zpq = @import("zpq");
const scratch = @import("scratch.zig");
const writeByteCopy = @import("summary.zig").writeByteCopy;
const engine = zpq.engine;
const enable_sql = @import("build_options").enable_sql;
/// Whoever calls `run` reports the error that it returns. What is said here goes into the same report.
const diagnosticPrint = @import("main.zig").diagnosticPrint;

pub const Format = enum { jsonl, json, csv, parquet, arrow };

pub const Options = struct {
    sql: ?[]const u8 = null,
    flags: ?engine.FlagQuery = null,
    limit: ?usize = null,
    /// A destination path, or `null` / `"-"` for standard output.
    output: ?[]const u8,
    format: Format = .jsonl,
    codec: ?zpq.core.schema.CompressionCodec = null,
    parquet_version: zpq.core.schema.ParquetVersion = .v2,
    compress_priority: zpq.core.parquet.compression.CompressPriority = .size,
    row_group: ?zpq.engine.parquet.Cuts = null,
    bloom_filters_enabled: bool = true,
    bloom_filters: []const zpq.engine.parquet.BloomSpec = &.{},
    /// Optional multipart part/block size override for remote `-o` uploads (0 uses default 8 MiB).
    remote_part_size: usize = 0,
    fsync: bool = zpq.output_publication.default_fsync,
    scan_all: bool = false,
    trust_stats: bool = false,
    repack: bool = false,
    outcome: ?*Outcome = null,
    workers: usize,
    all_workers: bool = false,
    /// Null for as much as the machine has available, and that is a limit like any other.
    memory: ?usize,
    /// Bytes held aside for the profiler (subtracted from the query budget without forcing explicit row-group cuts).
    memory_reserve: usize = 0,
    admit: ?engine.Admit = .{},
    /// Print what the query means and how it would run, and stop there.
    explain: bool,
    /// Optional writer for `--explain` JSON (defaults to stdout when null).
    explain_out: ?*std.Io.Writer = null,
    /// `--summary=json`: one JSON line on standard error after the answer.
    summary: bool,
    /// Path passed to `--profile`, checked against `-o` and resolved SQL/glob inputs before output begins.
    profile_path: ?[]const u8 = null,
    profiler: ?*zpq.profile.Profiler = null,
    /// Called once after `total_ns` is captured and before `writeSummary` (or before returning from `--explain`).
    before_summary: ?struct { ctx: *anyopaque, call: *const fn (*anyopaque) anyerror!void } = null,
};

pub const Outcome = struct {
    rows: u64 = 0,
    bytes_out: u64 = 0,
    row_groups: usize = 0,
    codec: zpq.core.schema.CompressionCodec = .SNAPPY,
};

pub fn run(
    process: std.mem.Allocator,
    io: std.Io,
    options: Options,
    transport: *engine.Transport,
    diag: *zpq.core.diag.Diag,
) !void {
    const to_stdout = options.output == null or std.mem.eql(u8, options.output.?, "-");
    const to_remote = !to_stdout and zpq.core.remote_url.isRemoteUrl(options.output.?);
    const binary: ?[]const u8 = switch (options.format) {
        .parquet => "Parquet",
        .arrow => "Arrow",
        .jsonl, .json, .csv => null,
    };
    if (binary) |name| if (to_stdout and !options.explain and try std.Io.File.stdout().isTty(io)) {
        diagnosticPrint("zpq query: refusing to write {s} to a terminal\n", .{name});
        return error.BadArgs;
    };

    if (to_remote and !options.explain and options.format != .parquet) {
        zpq.core.remote_url.stderrPrint("zpq query: writing {s} to S3 or Azure is not supported; use Parquet output\n", .{@tagName(options.format)});
        return error.BadArgs;
    }

    if (options.bloom_filters.len > 0 and (options.format != .parquet or options.limit != null)) {
        diagnosticPrint("zpq query: --bloom-filter requires unlimited Parquet output\n", .{});
        return error.BadArgs;
    }

    const source: engine.Query.Source = if (options.sql) |sql|
        .{ .sql = sql }
    else if (options.flags) |fq|
        .{ .flags = fq }
    else
        return error.BadArgs;

    const memory = (options.memory orelse zpq.core.system.discoverAvailableMemory(transport.env)) -| options.memory_reserve;
    const heap = zpq.core.memory.limitedAllocator(process, memory);
    const gpa = zpq.core.memory.queryAllocator(heap, options.memory != null);
    const started = if (options.summary) monoNs() else 0;
    var q: engine.Query = undefined;
    q.initSourceProfiled(gpa, source, options.limit, .{
        .workers = options.workers,
        .all_workers = options.all_workers,
        .memory = memory,
        .memory_found = options.memory == null,
        .copies = options.format == .parquet,
        .repack = options.repack,
        .cut_groups = options.row_group != null,
        .encodes = options.parquet_version == .v1,
        .recompresses = options.codec != null or options.bloom_filters.len > 0,
        .scan_all = options.scan_all,
        .trust_stats = options.trust_stats,
        .admit = options.admit,
        .timed = options.summary,
    }, transport, diag, options.profiler) catch |err| {
        if (err == error.LimitConflict) {
            diagnosticPrint("zpq query: --limit conflicts with SQL LIMIT\n", .{});
            return error.BadArgs;
        }
        return err;
    };
    defer q.deinit();

    if (options.profile_path) |trace_path| {
        if (!to_stdout) if (zpq.output_publication.sameLocalTarget(trace_path, options.output.?)) {
            diagnosticPrint("zpq query: --profile and --output must be different files\n", .{});
            return error.BadArgs;
        };
        if (options.explain_out == null and (to_stdout or options.explain)) if (zpq.output_publication.sameRegularFdTarget(std.Io.File.stdout().handle, trace_path)) {
            diagnosticPrint("zpq query: --profile and stdout must be different files\n", .{});
            return error.BadArgs;
        };
        var resolved = try engine.output_file.inputPaths(gpa, q.bound.sources);
        defer resolved.deinit(gpa);
        for (resolved.items) |inp| if (zpq.output_publication.sameLocalTarget(trace_path, inp)) {
            diagnosticPrint("zpq query: --profile and input must be different files\n", .{});
            return error.BadArgs;
        };
    }

    var bloom_arena = std.heap.ArenaAllocator.init(gpa);
    defer bloom_arena.deinit();
    var bloom_fpp: []const ?f64 = &.{};
    if (options.bloom_filters.len > 0) {
        if (q.hasLimitOrOffset()) {
            diagnosticPrint("zpq query: --bloom-filter requires unlimited Parquet output\n", .{});
            return error.BadArgs;
        }
        if (q.isAggregate()) return error.BloomFilterNeedsRows;
        bloom_fpp = try engine.parquet.resolveBlooms(bloom_arena.allocator(), q.schema(), q.parquetLayout(), options.bloom_filters, diag);
    }

    // JSON/NDJSON keep avg_state as one object under its alias; flattening formats expand it to __sum/__count.
    switch (options.format) {
        .parquet, .csv, .arrow => try engine.flat_names.check(diag, q.shape()),
        .jsonl, .json => {},
    }

    if (options.explain) {
        if (options.explain_out) |writer| {
            const explain: engine.Explain = .{
                .out = writer,
                .programs = &q.programs,
                .held = q.keeps(),
            };
            try explain.json(gpa, q.plan);
            try writer.flush();
            if (options.before_summary) |hook| try hook.call(hook.ctx);
            return;
        }
        var buffer: [4096]u8 = undefined;
        // Where others have written to before: the default writer would begin at the start of the file.
        var out = std.Io.File.stdout().writerStreaming(io, &buffer);
        const explain: engine.Explain = .{
            .out = &out.interface,
            .programs = &q.programs,
            .held = q.keeps(),
        };
        try explain.json(gpa, q.plan);
        try out.interface.flush();
        if (options.before_summary) |hook| try hook.call(hook.ctx);
        return;
    }
    // Only a limit that somebody asks for may change what is written.
    const rg = options.row_group orelse engine.parquet.Cuts{};
    const how: engine.parquet.Options = .{
        .codec = options.codec orelse try q.repackCodec(gpa),
        .zstd = .{ .lambda = options.compress_priority.lambda() },
        .parquet_version = options.parquet_version,
        .cuts = .under(.{
            .rows = std.math.cast(usize, rg.rows) orelse std.math.maxInt(usize),
            .bytes = rg.bytes,
        }, options.memory),
        .dictionary_bloom = options.bloom_filters_enabled,
        .bloom_fpp = bloom_fpp,
        .strip_carried_claims = options.scan_all,
    };
    const ran = try if (to_stdout)
        toStdout(gpa, io, &q, options, how, diag)
    else if (to_remote)
        toRemote(gpa, io, &q, options, how, memory, diag)
    else
        toFile(gpa, io, &q, options, how, diag);
    const done_ns = if (options.summary) monoNs() else 0;
    if (options.before_summary) |hook| try hook.call(hook.ctx);
    if (options.summary) try writeSummary(&q, if (to_stdout) null else options.output, ran, memory, done_ns - started);
    if (options.outcome) |o| o.* = .{
        .rows = ran.state.written,
        .bytes_out = ran.bytes_out,
        .row_groups = ran.row_groups,
        .codec = how.codec orelse .SNAPPY,
    };
}

const Ran = struct {
    state: engine.contract.Run,
    bytes_out: u64,
    output_ns: u64,
    /// When the first output byte went out. 0 if none has.
    output_started: i64 = 0,
    parquet: bool = false,
    row_groups: usize = 0,
    codec: ?zpq.core.schema.CompressionCodec = null,
    codec_mixed: bool = false,
    copied: engine.parquet.ByteCopyStats = .{},
};

fn monoNs() i128 {
    return zpq.clock.monoNs();
}

fn writeSummary(q: *const engine.Query, output: ?[]const u8, ran: Ran, memory: usize, total_ns: i128) !void {
    const s = ran.state.summary;
    var buffer: [4096]u8 = undefined;
    var out = FdWriter.init(std.Io.File.stderr().handle, &buffer, false);
    const w = &out.interface;
    try w.print("{{\"type\":\"summary\",\"ok\":true,\"rows\":{d},\"output\":", .{ran.state.written});
    try writeOutputName(w, output);
    try w.print(
        ",\"rows_in\":{d},\"rows_scanned\":{d},\"rows_matched\":{d},\"bytes_in\":{d},\"bytes_out\":{d},\"files_in\":{d},\"row_groups_in\":{d},\"row_groups_pruned\":{d},\"row_groups_full_match\":{d},\"cols_stat_pruned\":0,\"codec\":",
        .{
            s.rows_in,
            s.rows_scanned,
            s.rows_matched,
            s.bytes_in,
            ran.bytes_out,
            s.files_in,
            s.row_groups_in,
            s.row_groups_pruned,
            s.row_groups_full_match,
        },
    );
    if (!ran.parquet)
        try w.writeAll("null")
    else if (ran.codec_mixed)
        try w.writeAll("\"MIXED\"")
    else
        try w.print("\"{s}\"", .{@tagName(ran.codec orelse .SNAPPY)});
    try writeCsvTypes(w, q);
    try w.print(
        ",\"membership\":{{\"bloom_pruned\":{d},\"dict_pruned\":{d}}},\"max_memory\":{d}",
        .{ s.bloom_pruned, s.dict_pruned, memory },
    );
    if (ran.copied.copied > 0) try writeByteCopy(w, ran.copied.copied, ran.copied.kernel, ran.copied.pad);
    // The phases on the wall run one after another and add up to total_ms at most. Those of the workers are summed over
    // all of them.
    try w.print(
        ",\"total_ms\":{d},\"total_us\":{d},\"output_us\":{d},\"wall_ms\":{{\"open\":{d},\"parse\":{d},\"scan\":{d},\"footer\":{d}}},\"worker_ms\":{{\"decode\":{d},\"filter\":{d},\"fold\":{d},\"encode\":{d},\"sink\":{d}}}",
        .{
            @divTrunc(total_ns, std.time.ns_per_ms),
            @divTrunc(total_ns, std.time.ns_per_us),
            @divTrunc(ran.output_ns, std.time.ns_per_us),
            s.open_ns / std.time.ns_per_ms,
            s.parse_ns / std.time.ns_per_ms,
            s.scan_ns / std.time.ns_per_ms,
            s.footer_ns / std.time.ns_per_ms,
            s.decode_ns / std.time.ns_per_ms,
            s.filter_ns / std.time.ns_per_ms,
            s.fold_ns / std.time.ns_per_ms,
            s.encode_ns / std.time.ns_per_ms,
            s.sink_ns / std.time.ns_per_ms,
        },
    );
    try w.writeAll("}\n");
    try w.flush();
}

/// The file an answer went to, without the signature an Azure address may carry.
pub fn writeOutputName(w: *std.Io.Writer, output: ?[]const u8) !void {
    const path = output orelse return w.writeAll("null");
    try w.writeByte('"');
    try zpq.core.json_string.writeRedactedJsonString(w, zpq.core.remote_url.stripQuery(path));
    try w.writeByte('"');
}

/// `"csv":{"types":{"a":"BIGINT"}}` for a query over one CSV file: the types its columns turned out to have.
fn writeCsvTypes(w: *std.Io.Writer, q: *const engine.Query) !void {
    var between: []const u8 = ",\"csv\":{\"types\":{\"";
    for (q.bound.sources[0].schema, 0..) |field, column| {
        const its = q.csvType(column) orelse continue;
        try w.writeAll(between);
        try zpq.core.json_string.writeJsonString(w, field.name);
        var buffer: [64]u8 = undefined;
        try w.print("\":\"{s}\"", .{its.name(&buffer)});
        between = ",\"";
    }
    if (between.len == 2) try w.writeAll("}}");
}

const FdWriter = struct {
    fd: zpq.local_fs.fd_t,
    interface: std.Io.Writer,
    err: ?anyerror = null,
    wrote: u64 = 0,
    first_ns: i64 = 0,
    sink_ns: u64 = 0,
    timed: bool = false,
    profiler: ?*zpq.profile.Profiler = null,

    fn init(fd: zpq.local_fs.fd_t, buf: []u8, timed: bool) FdWriter {
        return initProfiled(fd, buf, timed, null);
    }

    fn initProfiled(fd: zpq.local_fs.fd_t, buf: []u8, timed: bool, profiler: ?*zpq.profile.Profiler) FdWriter {
        return .{
            .fd = fd,
            .timed = timed,
            .profiler = profiler,
            .interface = .{
                .vtable = &.{ .drain = drain },
                .buffer = buf,
            },
        };
    }

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *FdWriter = @fieldParentPtr("interface", w);
        const on = self.timed or (zpq.profile.enabled and self.profiler != null);
        const began: i64 = if (on) zpq.clock.monoNs() else 0;
        if (on and self.first_ns == 0) self.first_ns = began;
        const wrote_before = self.wrote;
        defer if (on) {
            const ended = zpq.clock.monoNs();
            self.sink_ns += @intCast(@max(0, ended - began));
            zpq.profile.record(zpq.profile.threadOf(self.profiler, .writer), .sink_write, began, ended, zpq.profile.args(.{self.wrote - wrote_before}));
        };
        if (w.end > 0) {
            zpq.local_fs.writeAll(self.fd, w.buffer[0..w.end]) catch |e| {
                self.err = e;
                return error.WriteFailed;
            };
            self.wrote += w.end;
            w.end = 0;
        }
        var consumed: usize = 0;
        for (data[0 .. data.len - 1]) |slice| {
            if (slice.len > 0) {
                zpq.local_fs.writeAll(self.fd, slice) catch |e| {
                    self.err = e;
                    return error.WriteFailed;
                };
            }
            consumed += slice.len;
        }
        const last = data[data.len - 1];
        for (0..splat) |_| {
            if (last.len > 0) {
                zpq.local_fs.writeAll(self.fd, last) catch |e| {
                    self.err = e;
                    return error.WriteFailed;
                };
            }
            consumed += last.len;
        }
        self.wrote += consumed;
        return consumed;
    }
};

/// Public for `query_tests.zig`.
pub fn runTextToWriter(gpa: std.mem.Allocator, q: *const engine.Query, format: Format, writer: *std.Io.Writer, diag: *zpq.core.diag.Diag, timed: bool, profiler: ?*zpq.profile.Profiler) !engine.contract.Run {
    return switch (format) {
        .jsonl => runText(engine.jsonl.Sink, gpa, q, writer, diag, timed, profiler),
        .json => runText(engine.json.Sink, gpa, q, writer, diag, timed, profiler),
        .csv => runText(engine.csv.Sink, gpa, q, writer, diag, timed, profiler),
        .parquet, .arrow => unreachable, // these don't go through a text writer
    };
}

fn runText(comptime Sink: type, gpa: std.mem.Allocator, q: *const engine.Query, writer: *std.Io.Writer, diag: *zpq.core.diag.Diag, timed: bool, profiler: ?*zpq.profile.Profiler) !engine.contract.Run {
    var out = Sink.initShape(q.schema(), q.shape(), writer, diag);
    var buffer: [4096]u8 = undefined;
    var rechecked: engine.recheck.Writer = .init(writer, &buffer);
    if (!q.isPinned()) out.rechecked = &rechecked;
    return q.runIntoProfiled(gpa, out.sink(), timed, profiler);
}

/// An Arrow stream. If the query fails when part of it is out already, whoever reads it is told that it is broken off.
/// Public for `query_tests.zig`.
pub fn arrowTo(gpa: std.mem.Allocator, q: *const engine.Query, fd: zpq.local_fs.fd_t, diag: *zpq.core.diag.Diag, timed: bool, profiler: ?*zpq.profile.Profiler) !Ran {
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var stream: @import("arrow_ipc.zig").Stream = .{
        .arena = arena.allocator(),
        .diag = diag,
        .writer = .{ .fd = fd },
        .timed = timed or (zpq.profile.enabled and profiler != null),
        .profiler = profiler,
    };
    errdefer stream.abort();
    var out: engine.arrow.Sink = .init(try .of(arena.allocator(), q.schema(), q.shape(), diag), stream.batches(), diag);
    if (!q.isPinned()) out.recheck = .{};
    var state = try q.runIntoProfiled(gpa, out.sink(), timed, profiler);
    try stream.finish();
    state.summary.sink_ns += stream.sink_ns;
    return .{
        .state = state,
        .bytes_out = stream.writer.bytes_written,
        .output_ns = if (timed and stream.first_ns != 0) @intCast(monoNs() - stream.first_ns) else 0,
        .output_started = stream.first_ns,
    };
}

fn toStdout(
    gpa: std.mem.Allocator,
    io: std.Io,
    q: *const engine.Query,
    options: Options,
    how: engine.parquet.Options,
    diag: *zpq.core.diag.Diag,
) !Ran {
    const fd = std.Io.File.stdout().handle;
    // An empty file can be begun again when memory runs out, a pipe can't.
    const empty = zpq.local_fs.isRegular(fd) and (zpq.local_fs.fileSize(fd) catch 1) == 0;
    if (options.format != .parquet or empty or !q.gainsFromAttempts())
        return writeTo(gpa, q, options, how, .{ .fd = fd, .seekable = empty }, diag);
    return toPipe(gpa, io, q, how, fd, Aside.open(gpa, io), options.summary, options.profiler, diag);
}

/// The answer in the format asked for. `how` is for Parquet alone.
fn writeTo(gpa: std.mem.Allocator, q: *const engine.Query, options: Options, how: engine.parquet.Options, to: engine.output_file.Target, diag: *zpq.core.diag.Diag) !Ran {
    return switch (options.format) {
        .jsonl, .json, .csv => textTo(gpa, q, options.format, to.fd, diag, options.summary, options.profiler),
        .arrow => arrowTo(gpa, q, to.fd, diag, options.summary, options.profiler),
        .parquet => parquetTo(gpa, q, how, to, options.summary, options.profiler, diag),
    };
}

/// Public for `query_tests.zig`.
pub fn parquetTo(
    gpa: std.mem.Allocator,
    q: *const engine.Query,
    how: engine.parquet.Options,
    to: engine.output_file.Target,
    timed: bool,
    profiler: ?*zpq.profile.Profiler,
    diag: ?*zpq.core.diag.Diag,
) !Ran {
    var dst = to;
    var file = engine.parquet.ParquetSink.initTarget(q.schema(), q.parquetLayout(), dst.target());
    file.diag = diag;
    file.options = how;
    file.timed = timed or (zpq.profile.enabled and profiler != null);
    file.profiler = profiler;
    defer file.deinit();
    var state = try q.runIntoProfiled(gpa, file.sink(), timed, profiler);
    file.addTo(&state.summary);
    if (zpq.profile.enabled) if (profiler) |p| p.noteSinkEncode(file.encode_ns);
    const output_ns: u64 = if (!timed) 0 else blk: {
        const started = if (file.output_started_ns != 0) file.output_started_ns else @as(i64, @intCast(monoNs()));
        break :blk @intCast(monoNs() - started);
    };
    return .{
        .state = state,
        .bytes_out = file.bytes_written,
        .output_ns = output_ns,
        .output_started = file.output_started_ns,
        .parquet = true,
        .row_groups = file.tile_rgs_encoded + file.raw_rgs_copied,
        .codec = file.codec_seen,
        .codec_mixed = file.codec_mixed,
        .copied = file.byte_copy,
    };
}

/// Without a place aside, or with too little room there, only the attempt is left that is sure to come through. It has
/// one worker. Public for `query_tests.zig`.
pub fn toPipe(
    gpa: std.mem.Allocator,
    io: std.Io,
    q: *const engine.Query,
    how: engine.parquet.Options,
    fd: zpq.local_fs.fd_t,
    place: ?Aside,
    timed: bool,
    profiler: ?*zpq.profile.Profiler,
    diag: ?*zpq.core.diag.Diag,
) !Ran {
    if (place) |aside| {
        defer aside.close(io);
        if (parquetTo(gpa, q, how, .{ .fd = aside.out, .seekable = true }, timed, profiler, diag)) |ran| {
            try aside.copyTo(gpa, fd);
            var out = ran;
            if (timed and ran.output_started != 0) out.output_ns = @intCast(monoNs() - ran.output_started);
            return out;
        } else |err| if (err != error.NoSpaceLeft) return err;
    }
    return parquetTo(gpa, q, how, .{ .fd = fd, .seekable = false }, timed, profiler, diag);
}

/// Where a Parquet file is written before it goes into a pipe. It has no name any more by the time there is anything in
/// it, so nothing stays behind however zpq ends. Windows can't do that and removes it at the end. It is never in a file
/// system that lives in memory, since all it holds there would come on top of the limit. Public for `query_tests.zig`.
pub const Aside = struct {
    out: zpq.local_fs.fd_t,
    in: zpq.local_fs.fd_t,
    named: ?Name = null,

    const Name = struct {
        dir: []const u8,
        file: []const u8,
        arena: std.heap.ArenaAllocator,

        fn remove(name: Name, io: std.Io) void {
            zpq.local_fs.removeFile(name.file);
            std.Io.Dir.cwd().deleteDir(io, name.dir) catch {};
            name.arena.deinit();
        }
    };

    pub fn open(gpa: std.mem.Allocator, io: std.Io) ?Aside {
        var arena: std.heap.ArenaAllocator = .init(gpa);
        // `/tmp` often lives in memory, and `/var/tmp` is for what shouldn't. Who names another place gets no third one.
        const named = if (std.c.getenv("TMPDIR")) |dir| dir[0] != 0 else false;
        for ([_]?[]const u8{ null, "/var/tmp" }) |parent| {
            return make(&arena, io, parent) catch |err| if (err == error.InMemory and !named) continue else break;
        }
        arena.deinit();
        return null;
    }

    pub fn make(arena: *std.heap.ArenaAllocator, io: std.Io, parent: ?[]const u8) !Aside {
        const a = arena.allocator();
        const dir = try scratch.scratchDirPath(a, parent);
        const file = try std.fs.path.join(a, &.{ dir, "out.parquet" });
        try scratch.createScratch(io, dir);
        errdefer std.Io.Dir.cwd().deleteDir(io, dir) catch {};
        const out = try zpq.local_fs.createNewFile(file);
        errdefer zpq.local_fs.removeFile(file);
        errdefer zpq.local_fs.close(out);
        if (zpq.local_fs.isInMemory(out)) return error.InMemory;
        const in = try zpq.local_fs.openRead(file);
        const name: Name = .{ .dir = dir, .file = file, .arena = arena.* };
        if (@import("builtin").os.tag == .windows) return .{ .out = out, .in = in, .named = name };
        name.remove(io);
        return .{ .out = out, .in = in };
    }

    pub fn close(aside: Aside, io: std.Io) void {
        zpq.local_fs.close(aside.in);
        zpq.local_fs.close(aside.out);
        if (aside.named) |name| name.remove(io);
    }

    fn copyTo(aside: Aside, gpa: std.mem.Allocator, fd: zpq.local_fs.fd_t) !void {
        const buffer = try gpa.alloc(u8, 1 << 20);
        defer gpa.free(buffer);
        while (true) {
            const n = try zpq.local_fs.read(aside.in, buffer);
            if (n == 0) return;
            try zpq.local_fs.writeAll(fd, buffer[0..n]);
        }
    }
};

fn textTo(gpa: std.mem.Allocator, q: *const engine.Query, format: Format, fd: zpq.local_fs.fd_t, diag: *zpq.core.diag.Diag, timed: bool, profiler: ?*zpq.profile.Profiler) !Ran {
    var buffer: [4096]u8 = undefined;
    var out = FdWriter.initProfiled(fd, &buffer, timed, profiler);
    var state = runTextToWriter(gpa, q, format, &out.interface, diag, timed, profiler) catch |err|
        return if (err == error.WriteFailed) out.err orelse err else err;
    try out.interface.flush();
    state.summary.sink_ns += out.sink_ns;
    const output_ns: u64 = if (!timed) 0 else blk: {
        const started = if (out.first_ns != 0) out.first_ns else @as(i64, @intCast(monoNs()));
        break :blk @intCast(monoNs() - started);
    };
    return .{
        .state = state,
        .bytes_out = out.wrote,
        .output_ns = output_ns,
        .output_started = out.first_ns,
    };
}

/// The file is there in full or not at all.
fn toFile(gpa: std.mem.Allocator, io: std.Io, q: *const engine.Query, options: Options, how: engine.parquet.Options, diag: *zpq.core.diag.Diag) !Ran {
    if (zpq.core.remote_url.isGsUrl(options.output.?)) {
        zpq.core.diag.Diag.keepInput(diag, options.output.?, error.FileNotFound);
        return error.BadOutputUrl;
    }
    var inputs = try engine.output_file.inputPaths(gpa, q.bound.sources);
    defer inputs.deinit(gpa);
    var publication: zpq.output_publication.OutputPublication = .{ .fsync = options.fsync };
    if (comptime @import("builtin").os.tag != .windows and std.posix.mode_t != u0) {
        if (options.repack and inputs.items.len == 1 and !zpq.core.remote_url.isRemoteUrl(inputs.items[0])) {
            if (std.Io.Dir.cwd().statFile(io, inputs.items[0], .{})) |st|
                publication.create_mode = @intCast(st.permissions.toMode())
            else |_| {}
        }
    }
    defer publication.abort();
    _ = try publication.prepare(io, options.output.?, inputs.items);
    var to: engine.output_file.Target = .{ .fd = publication.fd orelse return error.BadOutputUrl, .seekable = true };
    if (options.format == .parquet and !options.repack) {
        const env = if (q.transport) |tr| tr.env else std.process.Environ.empty;
        to.share = try engine.output_file.sharesBlocks(env, inputs.items, to.fd);
    }
    var ran = try writeTo(gpa, q, options, how, to, diag);
    try publication.commit(io);
    if (options.summary) {
        const started = if (ran.output_started != 0) ran.output_started else @as(i64, @intCast(monoNs()));
        ran.output_ns = @intCast(monoNs() - started);
    }
    return ran;
}

/// Upload Parquet output directly to S3 or Azure: nothing is visible before `commit()` completes,
/// part memory counts under `--max-memory`, and any failure aborts parts already sent.
fn toRemote(
    gpa: std.mem.Allocator,
    io: std.Io,
    q: *const engine.Query,
    options: Options,
    how: engine.parquet.Options,
    memory: usize,
    diag: *zpq.core.diag.Diag,
) !Ran {
    const env = if (q.transport) |tr| tr.env else std.process.Environ.empty;
    var inputs = try engine.output_file.inputPaths(gpa, q.bound.sources);
    defer inputs.deinit(gpa);
    try engine.output_remote.checkNotInput(gpa, env, options.output.?, inputs.items);
    var dst: engine.output_remote.Target = .{};
    try dst.open(gpa, io, env, options.output.?, .{
        .memory = memory,
        .target_part_size = options.remote_part_size,
        .profiler = options.profiler,
        .diag = diag,
    });
    defer dst.deinit();
    var file = engine.parquet.ParquetSink.initTarget(q.schema(), q.parquetLayout(), dst.target());
    file.options = how;
    file.timed = options.summary or (zpq.profile.enabled and options.profiler != null);
    file.profiler = options.profiler;
    defer file.deinit();
    var state = try q.runIntoProfiled(gpa, file.sink(), options.summary, options.profiler);
    file.addTo(&state.summary);
    if (zpq.profile.enabled) if (options.profiler) |p| p.noteSinkEncode(file.encode_ns);
    const output_ns: u64 = if (!options.summary) 0 else blk: {
        const started = if (file.output_started_ns != 0) file.output_started_ns else @as(i64, @intCast(monoNs()));
        break :blk @intCast(monoNs() - started);
    };
    return .{
        .state = state,
        .bytes_out = file.bytes_written,
        .output_ns = output_ns,
        .output_started = file.output_started_ns,
        .parquet = true,
        .row_groups = file.tile_rgs_encoded + file.raw_rgs_copied,
        .codec = file.codec_seen,
        .codec_mixed = file.codec_mixed,
    };
}
