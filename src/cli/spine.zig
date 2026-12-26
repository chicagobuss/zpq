//! `zpq query` through src/spine, for the queries that `route.zig` sends there.

const std = @import("std");
const zpq = @import("zpq");
const writeByteCopy = @import("summary.zig").writeByteCopy;
const spine = zpq.spine;
/// Whoever calls `run` reports the error that it returns. What is said here goes into the same report.
const diagnosticPrint = zpq.frontend.diagnosticPrint;

pub const Format = enum { jsonl, json, csv, parquet, arrow };

pub const Options = struct {
    sql: ?[]const u8 = null,
    flags: ?spine.FlagQuery = null,
    limit: ?usize = null,
    /// A destination path, or `null` / `"-"` for standard output.
    output: ?[]const u8,
    format: Format = .jsonl,
    codec: ?zpq.core.schema.CompressionCodec = null,
    parquet_version: zpq.core.schema.ParquetVersion = .v2,
    compress_priority: zpq.engine.CompressPriority = .size,
    row_group: zpq.engine.RowGroupTarget = .{},
    bloom_filters_enabled: bool = true,
    bloom_filters: []const zpq.engine.BloomSpec = &.{},
    /// Optional multipart part/block size override for remote `-o` uploads (0 uses default 8 MiB).
    remote_part_size: usize = 0,
    fsync: bool = zpq.output_publication.default_fsync,
    scan_all: bool = false,
    trust_stats: bool = false,
    workers: usize,
    all_workers: bool = false,
    /// Null for as much as the machine has available, and that is a limit like any other.
    memory: ?usize,
    /// Bytes held aside for the profiler (subtracted from the query budget without forcing explicit row-group cuts).
    memory_reserve: usize = 0,
    admit: ?spine.Admit = .{},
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

pub fn run(
    process: std.mem.Allocator,
    io: std.Io,
    options: Options,
    transport: *spine.Transport,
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

    const source: spine.Query.Source = if (options.sql) |sql|
        .{ .sql = sql }
    else if (options.flags) |fq|
        .{ .flags = fq }
    else
        return error.BadArgs;

    const memory = (options.memory orelse zpq.core.system.discoverAvailableMemory(transport.env)) -| options.memory_reserve;
    const heap = zpq.core.memory.limitedAllocator(process, memory);
    const gpa = zpq.core.memory.queryAllocator(heap, options.memory != null);
    const started = if (options.summary) monoNs() else 0;
    var q: spine.Query = undefined;
    q.initSourceProfiled(gpa, source, options.limit, .{
        .workers = options.workers,
        .all_workers = options.all_workers,
        .memory = memory,
        .memory_found = options.memory == null,
        .copies = options.format == .parquet,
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
        var resolved = try spine.output_file.inputPaths(gpa, q.bound.sources);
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
        bloom_fpp = try spine.parquet.resolveBlooms(bloom_arena.allocator(), q.schema(), q.parquetLayout(), options.bloom_filters, diag);
    }

    // JSON/NDJSON keep avg_state as one object under its alias; flattening formats expand it to __sum/__count.
    switch (options.format) {
        .parquet, .csv, .arrow => try spine.flat_names.check(diag, q.shape()),
        .jsonl, .json => {},
    }

    if (options.explain) {
        if (options.explain_out) |writer| {
            const explain: spine.Explain = .{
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
        const explain: spine.Explain = .{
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
    const how: spine.parquet.Options = .{
        .codec = options.codec,
        .zstd = .{ .lambda = options.compress_priority.lambda() },
        .parquet_version = options.parquet_version,
        .cuts = .under(.{
            .rows = std.math.cast(usize, options.row_group.rows) orelse std.math.maxInt(usize),
            .bytes = options.row_group.bytes,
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
}

const Ran = struct {
    state: spine.contract.Run,
    bytes_out: u64,
    output_ns: u64,
    /// When the first output byte went out. 0 if none has.
    output_started: i64 = 0,
    parquet: bool = false,
    codec: ?zpq.core.schema.CompressionCodec = null,
    codec_mixed: bool = false,
    copied: spine.parquet.ByteCopyStats = .{},
};

fn monoNs() i128 {
    return zpq.clock.monoNs();
}

fn writeSummary(q: *const spine.Query, output: ?[]const u8, ran: Ran, memory: usize, total_ns: i128) !void {
    const s = ran.state.summary;
    var buffer: [4096]u8 = undefined;
    var out = FdWriter.init(std.Io.File.stderr().handle, &buffer, false);
    const w = &out.interface;
    try w.print("{{\"type\":\"summary\",\"ok\":true,\"rows\":{d},\"output\":", .{ran.state.written});
    if (output) |path| {
        try w.writeByte('"');
        try zpq.engine.json_string.writeRedactedJsonString(w, zpq.core.remote_url.stripQuery(path));
        try w.writeByte('"');
    } else try w.writeAll("null");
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
    try zpq.route.writeNameForTests(w, .spine);
    try w.writeAll("}\n");
    try w.flush();
}

/// `"csv":{"types":{"a":"BIGINT"}}` for a query over one CSV file: the types its columns turned out to have.
fn writeCsvTypes(w: *std.Io.Writer, q: *const spine.Query) !void {
    var between: []const u8 = ",\"csv\":{\"types\":{\"";
    for (q.bound.sources[0].schema, 0..) |field, column| {
        const its = q.csvType(column) orelse continue;
        try w.writeAll(between);
        try zpq.engine.json_string.writeJsonString(w, field.name);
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

fn runTextToWriter(gpa: std.mem.Allocator, q: *const spine.Query, format: Format, writer: *std.Io.Writer, diag: *zpq.core.diag.Diag, timed: bool, profiler: ?*zpq.profile.Profiler) !spine.contract.Run {
    return switch (format) {
        .jsonl => runText(spine.jsonl.Sink, gpa, q, writer, diag, timed, profiler),
        .json => runText(spine.json.Sink, gpa, q, writer, diag, timed, profiler),
        .csv => runText(spine.csv.Sink, gpa, q, writer, diag, timed, profiler),
        .parquet, .arrow => unreachable, // these don't go through a text writer
    };
}

fn runText(comptime Sink: type, gpa: std.mem.Allocator, q: *const spine.Query, writer: *std.Io.Writer, diag: *zpq.core.diag.Diag, timed: bool, profiler: ?*zpq.profile.Profiler) !spine.contract.Run {
    var out = Sink.initShape(q.schema(), q.shape(), writer, diag);
    var buffer: [4096]u8 = undefined;
    var rechecked: spine.recheck.Writer = .init(writer, &buffer);
    if (!q.isPinned()) out.rechecked = &rechecked;
    return q.runIntoProfiled(gpa, out.sink(), timed, profiler);
}

/// An Arrow stream. If the query fails when part of it is out already, whoever reads it is told that it is broken off.
fn arrowTo(gpa: std.mem.Allocator, q: *const spine.Query, fd: zpq.local_fs.fd_t, diag: *zpq.core.diag.Diag, timed: bool, profiler: ?*zpq.profile.Profiler) !Ran {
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
    var out: spine.arrow.Sink = .init(try .of(arena.allocator(), q.schema(), q.shape(), diag), stream.batches(), diag);
    if (!q.isPinned()) out.recheck = .{};
    var state = try q.runIntoProfiled(gpa, out.sink(), timed, profiler);
    try stream.finish();
    state.summary.sink_ns += stream.sink_ns;
    if (zpq.profile.enabled) if (profiler) |p| p.noteSinkClocks(0, stream.sink_ns);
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
    q: *const spine.Query,
    options: Options,
    how: spine.parquet.Options,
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
fn writeTo(gpa: std.mem.Allocator, q: *const spine.Query, options: Options, how: spine.parquet.Options, to: spine.output_file.Target, diag: *zpq.core.diag.Diag) !Ran {
    return switch (options.format) {
        .jsonl, .json, .csv => textTo(gpa, q, options.format, to.fd, diag, options.summary, options.profiler),
        .arrow => arrowTo(gpa, q, to.fd, diag, options.summary, options.profiler),
        .parquet => parquetTo(gpa, q, how, to, options.summary, options.profiler, diag),
    };
}

fn parquetTo(
    gpa: std.mem.Allocator,
    q: *const spine.Query,
    how: spine.parquet.Options,
    to: spine.output_file.Target,
    timed: bool,
    profiler: ?*zpq.profile.Profiler,
    diag: ?*zpq.core.diag.Diag,
) !Ran {
    var dst = to;
    var file = spine.parquet.ParquetSink.initTarget(q.schema(), q.parquetLayout(), dst.target());
    file.diag = diag;
    file.options = how;
    file.timed = timed or (zpq.profile.enabled and profiler != null);
    file.profiler = profiler;
    defer file.deinit();
    var state = try q.runIntoProfiled(gpa, file.sink(), timed, profiler);
    file.addTo(&state.summary);
    if (zpq.profile.enabled) if (profiler) |p| p.noteSinkClocks(file.encode_ns, file.sink_ns);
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
        .codec = file.codec_seen,
        .codec_mixed = file.codec_mixed,
        .copied = file.byte_copy,
    };
}

/// Without a place aside, or with too little room there, only the attempt is left that is sure to come through. It has
/// one worker.
fn toPipe(
    gpa: std.mem.Allocator,
    io: std.Io,
    q: *const spine.Query,
    how: spine.parquet.Options,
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
/// system that lives in memory, since all it holds there would come on top of the limit.
const Aside = struct {
    out: zpq.local_fs.fd_t,
    in: zpq.local_fs.fd_t,
    named: ?Name = null,

    const setops = zpq.engine.setops;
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

    fn open(gpa: std.mem.Allocator, io: std.Io) ?Aside {
        var arena: std.heap.ArenaAllocator = .init(gpa);
        // `/tmp` often lives in memory, and `/var/tmp` is for what shouldn't. Who names another place gets no third one.
        const named = if (std.c.getenv("TMPDIR")) |dir| dir[0] != 0 else false;
        for ([_]?[]const u8{ null, "/var/tmp" }) |parent| {
            return make(&arena, io, parent) catch |err| if (err == error.InMemory and !named) continue else break;
        }
        arena.deinit();
        return null;
    }

    fn make(arena: *std.heap.ArenaAllocator, io: std.Io, parent: ?[]const u8) !Aside {
        const a = arena.allocator();
        const dir = try setops.scratchDirPath(a, &.{}, parent, ".zpq-pipe-");
        const file = try std.fs.path.join(a, &.{ dir, "out.parquet" });
        try setops.createScratch(io, dir);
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

    fn close(aside: Aside, io: std.Io) void {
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

fn textTo(gpa: std.mem.Allocator, q: *const spine.Query, format: Format, fd: zpq.local_fs.fd_t, diag: *zpq.core.diag.Diag, timed: bool, profiler: ?*zpq.profile.Profiler) !Ran {
    var buffer: [4096]u8 = undefined;
    var out = FdWriter.initProfiled(fd, &buffer, timed, profiler);
    var state = runTextToWriter(gpa, q, format, &out.interface, diag, timed, profiler) catch |err|
        return if (err == error.WriteFailed) out.err orelse err else err;
    try out.interface.flush();
    state.summary.sink_ns += out.sink_ns;
    if (zpq.profile.enabled) if (profiler) |p| p.noteSinkClocks(0, out.sink_ns);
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
fn toFile(gpa: std.mem.Allocator, io: std.Io, q: *const spine.Query, options: Options, how: spine.parquet.Options, diag: *zpq.core.diag.Diag) !Ran {
    if (zpq.core.remote_url.isGsUrl(options.output.?)) {
        zpq.core.diag.Diag.keepInput(diag, options.output.?, error.FileNotFound);
        return error.BadOutputUrl;
    }
    var inputs = try spine.output_file.inputPaths(gpa, q.bound.sources);
    defer inputs.deinit(gpa);
    var publication: zpq.output_publication.OutputPublication = .{ .fsync = options.fsync };
    defer publication.abort();
    _ = try publication.prepare(io, options.output.?, inputs.items);
    var to: spine.output_file.Target = .{ .fd = publication.fd orelse return error.BadOutputUrl, .seekable = true };
    if (options.format == .parquet) {
        const env = if (q.transport) |tr| tr.env else std.process.Environ.empty;
        to.share = try spine.output_file.sharesBlocks(env, inputs.items, to.fd);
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
    q: *const spine.Query,
    options: Options,
    how: spine.parquet.Options,
    memory: usize,
    diag: *zpq.core.diag.Diag,
) !Ran {
    const env = if (q.transport) |tr| tr.env else std.process.Environ.empty;
    var inputs = try spine.output_file.inputPaths(gpa, q.bound.sources);
    defer inputs.deinit(gpa);
    try spine.output_remote.checkNotInput(gpa, env, options.output.?, inputs.items);
    var dst: spine.output_remote.Target = .{};
    try dst.open(gpa, io, env, options.output.?, .{
        .memory = memory,
        .target_part_size = options.remote_part_size,
        .profiler = options.profiler,
        .diag = diag,
    });
    defer dst.deinit();
    var file = spine.parquet.ParquetSink.initTarget(q.schema(), q.parquetLayout(), dst.target());
    file.options = how;
    file.timed = options.summary or (zpq.profile.enabled and options.profiler != null);
    file.profiler = options.profiler;
    defer file.deinit();
    var state = try q.runIntoProfiled(gpa, file.sink(), options.summary, options.profiler);
    file.addTo(&state.summary);
    if (zpq.profile.enabled) if (options.profiler) |p| p.noteSinkClocks(file.encode_ns, file.sink_ns);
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
        .codec = file.codec_seen,
        .codec_mixed = file.codec_mixed,
    };
}

test "spine cli: Parquet for a pipe is made aside, by several workers, and without room there by one" {
    const io = std.testing.io;
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    for ([_]struct { []const u8, bool }{
        .{ "SELECT k, count(*) AS n FROM 'ci/fixtures/parquet/group_order.parquet' GROUP BY k", true },
        .{ "SELECT i + 1 AS i, k FROM 'ci/fixtures/parquet/group_order.parquet'", true },
        .{ "SELECT * FROM 'ci/fixtures/parquet/group_order.parquet' WHERE i > 100", true },
        .{ "SELECT * FROM 'ci/fixtures/parquet/group_order.parquet'", false },
    }, 0..) |case, n| {
        const sql, const gains = case;
        var q: spine.Query = undefined;
        try q.init(std.testing.allocator, sql, .{ .workers = 3, .memory = 1 << 30, .copies = true, .all_workers = true }, null, null);
        defer q.deinit();
        try std.testing.expectEqual(gains, q.gainsFromAttempts());
        var files: [3][]const u8 = undefined;
        for (&files, 0..) |*bytes, way| {
            const path = try std.fmt.allocPrint(a, "{s}/{d}-{d}.parquet", .{ dir, n, way });
            {
                const fd = try zpq.local_fs.createNewFile(path);
                defer zpq.local_fs.close(fd);
                const place: ?Aside = switch (way) {
                    0 => null,
                    1 => Aside.open(std.testing.allocator, io) orelse return error.TestUnexpectedResult,
                    else => if (@import("builtin").os.tag != .linux) null else full: {
                        const aside = Aside.open(std.testing.allocator, io) orelse return error.TestUnexpectedResult;
                        zpq.local_fs.close(aside.out);
                        break :full .{ .in = aside.in, .out = try zpq.local_fs.createFile("/dev/full") };
                    },
                };
                const ran = try toPipe(std.testing.allocator, io, &q, .{}, fd, place, false, null, null);
                try std.testing.expectEqual(if (way == 1) 0 else q.plan.attempts.len - 1, ran.state.attempt);
            }
            bytes.* = try zpq.local_fs.readFile(a, path);
        }
        try std.testing.expectEqualSlices(u8, files[0], files[1]);
        try std.testing.expectEqualSlices(u8, files[0], files[2]);
    }
}

test "spine cli: nothing is put aside in a file system that lives in memory" {
    if (comptime zpq.test_skip.lacks(.linux)) return zpq.test_skip.skipNeeding(.linux, "tmpfs at /dev/shm");
    const io = std.testing.io;
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const probe = try std.fmt.allocPrint(arena.allocator(), "/dev/shm/.zpq-test-{d}", .{std.os.linux.getpid()});
    {
        const fd = zpq.local_fs.createNewFile(probe) catch return error.SkipZigTest;
        defer zpq.local_fs.removeFile(probe);
        defer zpq.local_fs.close(fd);
        if (!zpq.local_fs.isInMemory(fd)) return error.SkipZigTest;
    }
    try std.testing.expectError(error.InMemory, Aside.make(&arena, io, "/dev/shm"));
    var place = Aside.open(std.testing.allocator, io) orelse return error.SkipZigTest;
    defer place.close(io);
    try std.testing.expect(!zpq.local_fs.isInMemory(place.out));
}

test "spine cli: a source without paths is an input by its name" {
    const FakeSource = struct { name: []const u8, paths: []const []const u8 = &.{} };
    const sources = [_]FakeSource{
        .{ .name = "one.parquet" },
        .{ .name = "*.parquet", .paths = &.{ "a.parquet", "b.parquet" } },
    };
    var got = try spine.output_file.inputPaths(std.testing.allocator, &sources);
    defer got.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 3), got.items.len);
    try std.testing.expectEqualStrings("one.parquet", got.items[0]);
    try std.testing.expectEqualStrings("a.parquet", got.items[1]);
    try std.testing.expectEqualStrings("b.parquet", got.items[2]);
}

test "spine cli: toFile refuses input-is-output (direct and symlink) and directory targets before writing" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);
    const in_path = try std.fs.path.join(a, &.{ dir_path, "in.parquet" });
    defer a.free(in_path);
    const link_path = try std.fs.path.join(a, &.{ dir_path, "link.parquet" });
    defer a.free(link_path);

    // Use tracked local Parquet test fixture copied into tmpDir so bytes stay isolated.
    const src_bytes = try std.Io.Dir.cwd().readFileAlloc(io, "packaging/fixtures/tiny.parquet", a, .limited(16 << 20));
    defer a.free(src_bytes);
    try tmp.dir.writeFile(io, .{ .sub_path = "in.parquet", .data = src_bytes });
    try tmp.dir.symLink(io, in_path, "link.parquet", .{});

    const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{in_path});
    defer a.free(sql);
    var transport: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer transport.deinit();
    var diag: zpq.core.diag.Diag = .{};
    try std.testing.expectError(error.InputOutputSame, run(a, io, .{
        .sql = sql,
        .output = in_path,
        .fsync = false,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &transport, &diag));
    try std.testing.expectError(error.InputOutputSame, run(a, io, .{
        .sql = sql,
        .output = link_path,
        .fsync = false,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &transport, &diag));
    try std.testing.expectError(error.OutputNotRegular, run(a, io, .{
        .sql = sql,
        .output = dir_path,
        .fsync = false,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &transport, &diag));

    const after_bytes = try tmp.dir.readFileAlloc(io, "in.parquet", a, .limited(16 << 20));
    defer a.free(after_bytes);
    try std.testing.expectEqualSlices(u8, src_bytes, after_bytes);

    var it = tmp.dir.iterate();
    while (try it.next(io)) |entry| {
        try std.testing.expect(!std.mem.endsWith(u8, entry.name, ".zpq-tmp"));
    }
}

test "spine cli: text that is no UTF-8 is refused with the name of its column, whatever the format" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const fields = [_]spine.contract.Field{ .{ .name = "id", .meaning = .int64 }, .{ .name = "bad", .meaning = .text } };
    const made = try spine.parquet.ParquetSink.init(a, &fields, null);
    defer made.deinit();
    const to = made.sink();
    var ids = [_]i64{ 1, 2 };
    var texts = [_]spine.contract.Text{ "good", "\xff" };
    try to.write(to.ctx, .{ .tile = .{ .len = 2, .columns = &.{ .{ .data = .{ .int = &ids } }, .{ .data = .{ .bytes = &texts } } } } });
    try to.commit(to.ctx);
    try tmp.dir.writeFile(io, .{ .sub_path = "in.parquet", .data = made.committed });
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir);
    const out = try std.fs.path.join(a, &.{ dir, "out" });
    defer a.free(out);
    const sql = try std.fmt.allocPrint(a, "SELECT id, bad AS said FROM '{s}/in.parquet'", .{dir});
    defer a.free(sql);
    var transport: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer transport.deinit();
    for ([_]Format{ .jsonl, .json, .csv, .arrow }) |format| {
        errdefer std.debug.print("{t}\n", .{format});
        var diag: zpq.core.diag.Diag = .{};
        try std.testing.expectError(error.InvalidUtf8, run(a, io, .{ .sql = sql, .output = out, .format = format, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag));
        try std.testing.expectEqualStrings("said", diag.column.get());
    }
}

test "spine cli: toFile writes jsonl, json, csv, and parquet formats" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);
    const in_path = try std.fs.path.join(a, &.{ dir_path, "in.parquet" });
    defer a.free(in_path);
    const src_bytes = try std.Io.Dir.cwd().readFileAlloc(io, "packaging/fixtures/tiny.parquet", a, .limited(16 << 20));
    defer a.free(src_bytes);
    try tmp.dir.writeFile(io, .{ .sub_path = "in.parquet", .data = src_bytes });

    const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}'", .{in_path});
    defer a.free(sql);
    var transport: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer transport.deinit();
    var diag: zpq.core.diag.Diag = .{};

    // No extension inference: explicit format decides the output encoding.
    const jsonl_path = try std.fs.path.join(a, &.{ dir_path, "out.answer" });
    defer a.free(jsonl_path);
    try run(a, io, .{ .sql = sql, .output = jsonl_path, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    const jsonl_bytes = try tmp.dir.readFileAlloc(io, "out.answer", a, .limited(1 << 20));
    defer a.free(jsonl_bytes);
    try std.testing.expect(std.mem.startsWith(u8, jsonl_bytes, "{\"n\":") and std.mem.endsWith(u8, jsonl_bytes, "}\n"));

    const json_path = try std.fs.path.join(a, &.{ dir_path, "out.json" });
    defer a.free(json_path);
    try run(a, io, .{ .sql = sql, .output = json_path, .format = .json, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    const json_bytes = try tmp.dir.readFileAlloc(io, "out.json", a, .limited(1 << 20));
    defer a.free(json_bytes);
    try std.testing.expect(std.mem.startsWith(u8, json_bytes, "[{\"n\":") and std.mem.endsWith(u8, json_bytes, "}]\n"));

    const csv_path = try std.fs.path.join(a, &.{ dir_path, "out.csv" });
    defer a.free(csv_path);
    try run(a, io, .{ .sql = sql, .output = csv_path, .format = .csv, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    const csv_bytes = try tmp.dir.readFileAlloc(io, "out.csv", a, .limited(1 << 20));
    defer a.free(csv_bytes);
    try std.testing.expect(std.mem.startsWith(u8, csv_bytes, "n\n") and std.mem.endsWith(u8, csv_bytes, "\n"));

    const pq_path = try std.fs.path.join(a, &.{ dir_path, "out.pq" });
    defer a.free(pq_path);
    try run(a, io, .{ .sql = sql, .output = pq_path, .format = .parquet, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    const pq_bytes = try tmp.dir.readFileAlloc(io, "out.pq", a, .limited(1 << 20));
    defer a.free(pq_bytes);
    try std.testing.expect(pq_bytes.len >= 8 and std.mem.eql(u8, pq_bytes[0..4], "PAR1") and std.mem.eql(u8, pq_bytes[pq_bytes.len - 4 ..], "PAR1"));
}

/// The columns and groups below `all[at]`, as in `st?{a? s?} id!`: `?` if they may be missing, `!` if not.
fn writeFields(all: []const zpq.core.schema.SchemaElement, at: *usize, out: *std.Io.Writer) !void {
    const count: usize = @intCast(all[at.*].num_children orelse return);
    at.* += 1;
    for (0..count) |i| {
        const one = all[at.*];
        if (i > 0) try out.writeByte(' ');
        try out.print("{s}{s}", .{ one.name, if (one.repetition_type == .OPTIONAL) "?" else "!" });
        if (one.num_children != null) {
            try out.writeByte('{');
            try writeFields(all, at, out);
            try out.writeByte('}');
        } else at.* += 1;
    }
}

test "spine cli: Parquet keeps its groups, --columns takes fields out of them, and SQL makes a named field a column" {
    const io = std.testing.io;
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    const out = try std.fs.path.join(a, &.{ dir_path, "out.parquet" });
    const lines = try std.fs.path.join(a, &.{ dir_path, "out.jsonl" });
    var transport: spine.Transport = .{ .gpa = std.testing.allocator, .io = io, .env = .empty };
    defer transport.deinit();

    const nested = "ci/fixtures/parquet/struct_fields.parquet";
    // `st.a` is a text here.
    const other = "ci/fixtures/parquet/struct_fields_text.parquet";
    const st = "st?{a? s? deep?{x? r!} f?}";
    const all = "id! " ++ st ++ " req!{n! o?}";
    // `count` and `sum(id)` of what is written, or the sum of `st.a` where it has no `id`.
    const Wrote = struct { fields: []const u8, sum: []const u8 = "id", rows: []const u8 };
    for ([_]struct { sql: ?[]const u8 = null, flags: ?spine.FlagQuery = null, wrote: anyerror!Wrote }{
        .{
            .sql = "SELECT id, st.a FROM '" ++ nested ++ "' WHERE id < 5",
            .wrote = .{ .fields = "id! st.a?", .rows = "{\"n\":5,\"s\":10}\n" },
        },
        .{
            .sql = "SELECT * FROM '" ++ nested ++ "'",
            .wrote = .{ .fields = all, .rows = "{\"n\":300,\"s\":44850}\n" },
        },
        .{
            .flags = .{ .inputs = &.{nested} },
            .wrote = .{ .fields = all, .rows = "{\"n\":300,\"s\":44850}\n" },
        },
        .{
            .flags = .{ .inputs = &.{nested}, .columns = "st" },
            .wrote = .{ .fields = st, .sum = "st.a", .rows = "{\"n\":300,\"s\":20626}\n" },
        },
        // The files agree on this field, and it stays in its group.
        .{
            .flags = .{ .inputs = &.{ nested, other }, .columns = "id,st.s" },
            .wrote = .{ .fields = "id! st?{s?}", .rows = "{\"n\":305,\"s\":44860}\n" },
        },
        // The files differ in one field, and that one is asked for too.
        .{ .flags = .{ .inputs = &.{ nested, other } }, .wrote = error.SchemaMismatch },
        .{
            .sql = "SELECT id FROM '" ++ nested ++ "' WHERE st.a = 1",
            .wrote = .{ .fields = "id!", .rows = "{\"n\":1,\"s\":1}\n" },
        },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case.sql orelse case.flags.?.columns orelse "all columns"});
        var diag: zpq.core.diag.Diag = .{};
        const ran = run(std.testing.allocator, io, .{ .sql = case.sql, .flags = case.flags, .output = out, .format = .parquet, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
        const wrote = case.wrote catch |err| {
            try std.testing.expectError(err, ran);
            var it = tmp.dir.iterate();
            while (try it.next(io)) |entry| try std.testing.expectEqualStrings("out.jsonl", entry.name);
            continue;
        };
        try ran;
        const bytes = try tmp.dir.readFileAlloc(io, "out.parquet", a, .limited(1 << 20));
        const meta = try zpq.core.parquet.metadata.open(a, bytes);
        var fields: std.Io.Writer.Allocating = .init(a);
        var at: usize = 0;
        try writeFields(meta.schema.items, &at, &fields.writer);
        try std.testing.expectEqualStrings(wrote.fields, fields.written());

        const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n, sum({s}) AS s FROM '{s}'", .{ wrote.sum, out });
        try run(std.testing.allocator, io, .{ .sql = sql, .output = lines, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
        try std.testing.expectEqualStrings(wrote.rows, try tmp.dir.readFileAlloc(io, "out.jsonl", a, .limited(1 << 20)));
        try tmp.dir.deleteFile(io, "out.parquet");
    }
}

test "spine cli: scan_all disables read cuts and best_first, and --input-format csv reads non-.csv files with custom options" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    // 1. scan_all omits read cuts and best_first ordering.
    const pq_path = try std.fs.path.join(a, &.{ dir_path, "in.parquet" });
    defer a.free(pq_path);
    const src_bytes = try std.Io.Dir.cwd().readFileAlloc(io, "packaging/fixtures/tiny.parquet", a, .limited(16 << 20));
    defer a.free(src_bytes);
    try tmp.dir.writeFile(io, .{ .sub_path = "in.parquet", .data = src_bytes });
    const pq_sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE id < 5 ORDER BY id LIMIT 1", .{pq_path});
    defer a.free(pq_sql);
    var pq_transport: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer pq_transport.deinit();
    var diag: zpq.core.diag.Diag = .{};

    var q_default: spine.Query = undefined;
    try q_default.init(a, pq_sql, .{ .workers = 1 }, &pq_transport, &diag);
    defer q_default.deinit();
    var q_scan_all: spine.Query = undefined;
    try q_scan_all.init(a, pq_sql, .{ .workers = 1, .scan_all = true }, &pq_transport, &diag);
    defer q_scan_all.deinit();
    var saw_cut_or_best = false;
    for (q_default.plan.attempts[0].steps) |st| {
        if (st.op == .read and (st.op.read.cuts.len > 0 or st.op.read.best_first != null)) saw_cut_or_best = true;
    }
    try std.testing.expect(saw_cut_or_best);
    for (q_scan_all.plan.attempts[0].steps) |st| {
        if (st.op == .read) {
            try std.testing.expectEqual(@as(usize, 0), st.op.read.cuts.len);
            try std.testing.expect(st.op.read.best_first == null);
            // The read may ask the filter, but of the rows: what the file says of them decides nothing.
            if (st.op.read.filter) |filter| {
                try std.testing.expect(filter.by_rows);
                try std.testing.expect(!filter.implied);
            }
        }
    }

    // 2. --input-format csv with delimiter, --csv-no-header, and --csv-null on a .txt file.
    const txt_path = try std.fs.path.join(a, &.{ dir_path, "rows.txt" });
    defer a.free(txt_path);
    try tmp.dir.writeFile(io, .{ .sub_path = "rows.txt", .data = "1|NA\n2|\"NA\"\nNA|ok\n" });
    const csv_sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{txt_path});
    defer a.free(csv_sql);
    const out_path = try std.fs.path.join(a, &.{ dir_path, "out.csv" });
    defer a.free(out_path);
    var csv_transport: spine.Transport = .{
        .gpa = a,
        .io = io,
        .env = .empty,
        .input_format = .csv,
        .csv = .{ .delimiter = '|', .header = false, .nulls = &.{"NA"} },
    };
    defer csv_transport.deinit();
    try run(a, io, .{
        .sql = csv_sql,
        .output = out_path,
        .format = .csv,
        .fsync = false,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &csv_transport, &diag);
    const out_bytes = try tmp.dir.readFileAlloc(io, "out.csv", a, .limited(1 << 20));
    defer a.free(out_bytes);
    try std.testing.expectEqualStrings("column0,column1\n1,\n2,NA\n,ok\n", out_bytes);
}

test "spine cli: zero-column projection under count(*) reads only filter column and counts accurately" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);
    const csv_path = try std.fs.path.join(a, &.{ dir_path, "pad.csv" });
    defer a.free(csv_path);
    const out_path = try std.fs.path.join(a, &.{ dir_path, "out.jsonl" });
    defer a.free(out_path);
    try tmp.dir.writeFile(io, .{ .sub_path = "pad.csv", .data = "k,pad\n1,aaa\n2,bbb\n1,ccc\n" });
    const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM (SELECT pad FROM '{s}' WHERE k = 1) AS s", .{csv_path});
    defer a.free(sql);

    var transport: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer transport.deinit();
    var diag: zpq.core.diag.Diag = .{};
    var q: spine.Query = undefined;
    try q.init(a, sql, .{ .workers = 1 }, &transport, &diag);
    defer q.deinit();
    try std.testing.expectEqual(@as(usize, 1), q.bound.relations[0].schema.len);
    try std.testing.expectEqualStrings("k", q.bound.relations[0].schema[0].name);

    try run(a, io, .{
        .sql = sql,
        .output = out_path,
        .format = .jsonl,
        .fsync = false,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &transport, &diag);
    const out_bytes = try tmp.dir.readFileAlloc(io, "out.jsonl", a, .limited(1 << 20));
    defer a.free(out_bytes);
    try std.testing.expectEqualStrings("{\"n\":2}\n", out_bytes);
}

test "spine cli: SELECT DISTINCT, comma joins, and JOIN USING run end to end" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);
    const a_path = try std.fs.path.join(a, &.{ dir_path, "a.csv" });
    defer a.free(a_path);
    const b_path = try std.fs.path.join(a, &.{ dir_path, "b.csv" });
    defer a.free(b_path);
    const c_path = try std.fs.path.join(a, &.{ dir_path, "c.csv" });
    defer a.free(c_path);
    try tmp.dir.writeFile(io, .{ .sub_path = "a.csv", .data = "ax,k,av\n10,1,x\n20,2,y\n30,,z\n40,1,x\n" });
    try tmp.dir.writeFile(io, .{ .sub_path = "b.csv", .data = "bx,k,bv\n100,1,b1\n200,3,b3\n" });
    try tmp.dir.writeFile(io, .{ .sub_path = "c.csv", .data = "cx,cy,cv\n10,100,c1\n40,100,c2\n" });

    var transport: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer transport.deinit();
    var diag: zpq.core.diag.Diag = .{};

    const runQuery = struct {
        fn go(alloc: std.mem.Allocator, io_: std.Io, tmp_: *std.testing.TmpDir, dir_: []const u8, sql_: []const u8, tr: *spine.Transport, dg: *zpq.core.diag.Diag) ![]u8 {
            const out_p = try std.fs.path.join(alloc, &.{ dir_, "res.jsonl" });
            defer alloc.free(out_p);
            try run(alloc, io_, .{ .sql = sql_, .output = out_p, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, tr, dg);
            return tmp_.dir.readFileAlloc(io_, "res.jsonl", alloc, .limited(1 << 20));
        }
    }.go;

    // 1. SELECT DISTINCT without ORDER BY: verify as an unordered set of lines.
    const sql_dist_set = try std.fmt.allocPrint(a, "SELECT DISTINCT k, av FROM '{s}'", .{a_path});
    defer a.free(sql_dist_set);
    const out_dist_set = try runQuery(a, io, &tmp, dir_path, sql_dist_set, &transport, &diag);
    defer a.free(out_dist_set);
    var lines: std.ArrayList([]const u8) = .empty;
    defer lines.deinit(a);
    var it = std.mem.tokenizeScalar(u8, out_dist_set, '\n');
    while (it.next()) |ln| try lines.append(a, ln);
    try std.testing.expectEqual(@as(usize, 3), lines.items.len);
    std.mem.sort([]const u8, lines.items, {}, struct {
        fn lt(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.order(u8, x, y) == .lt;
        }
    }.lt);
    try std.testing.expectEqualStrings("{\"k\":1,\"av\":\"x\"}", lines.items[0]);
    try std.testing.expectEqualStrings("{\"k\":2,\"av\":\"y\"}", lines.items[1]);
    try std.testing.expectEqualStrings("{\"k\":null,\"av\":\"z\"}", lines.items[2]);

    // 2. SELECT DISTINCT with ORDER BY + LIMIT, over expression, and over aggregate result.
    const sql_dist_expr = try std.fmt.allocPrint(a, "SELECT DISTINCT ax + 1 AS x FROM '{s}' ORDER BY x DESC LIMIT 2", .{a_path});
    defer a.free(sql_dist_expr);
    const out_dist_expr = try runQuery(a, io, &tmp, dir_path, sql_dist_expr, &transport, &diag);
    defer a.free(out_dist_expr);
    try std.testing.expectEqualStrings("{\"x\":41}\n{\"x\":31}\n", out_dist_expr);

    const sql_dist_agg = try std.fmt.allocPrint(a, "SELECT DISTINCT count(*) AS n FROM '{s}' GROUP BY k ORDER BY n", .{a_path});
    defer a.free(sql_dist_agg);
    const out_dist_agg = try runQuery(a, io, &tmp, dir_path, sql_dist_agg, &transport, &diag);
    defer a.free(out_dist_agg);
    try std.testing.expectEqualStrings("{\"n\":1}\n{\"n\":2}\n", out_dist_agg);

    // 3. 2-table and 3-table (out-of-order) comma joins + unconnected refusal.
    const sql_comma2 = try std.fmt.allocPrint(a, "SELECT a.ax, b.bv FROM '{s}' a, '{s}' b WHERE a.k = b.k ORDER BY a.ax", .{ a_path, b_path });
    defer a.free(sql_comma2);
    const out_comma2 = try runQuery(a, io, &tmp, dir_path, sql_comma2, &transport, &diag);
    defer a.free(out_comma2);
    try std.testing.expectEqualStrings("{\"ax\":10,\"bv\":\"b1\"}\n{\"ax\":40,\"bv\":\"b1\"}\n", out_comma2);

    const sql_comma3 = try std.fmt.allocPrint(a, "SELECT * FROM '{s}' a, '{s}' c, '{s}' b WHERE a.ax = c.cx AND c.cy = b.bx ORDER BY a.ax", .{ a_path, c_path, b_path });
    defer a.free(sql_comma3);
    const out_comma3 = try runQuery(a, io, &tmp, dir_path, sql_comma3, &transport, &diag);
    defer a.free(out_comma3);
    try std.testing.expectEqualStrings(
        "{\"ax\":10,\"k\":1,\"av\":\"x\",\"cx\":10,\"cy\":100,\"cv\":\"c1\",\"bx\":100,\"k_1\":1,\"bv\":\"b1\"}\n" ++
            "{\"ax\":40,\"k\":1,\"av\":\"x\",\"cx\":40,\"cy\":100,\"cv\":\"c2\",\"bx\":100,\"k_1\":1,\"bv\":\"b1\"}\n",
        out_comma3,
    );

    const sql_cartesian = try std.fmt.allocPrint(a, "SELECT a.ax FROM '{s}' a, '{s}' b WHERE a.ax = 10", .{ a_path, b_path });
    defer a.free(sql_cartesian);
    const out_cartesian = try runQuery(a, io, &tmp, dir_path, sql_cartesian, &transport, &diag);
    defer a.free(out_cartesian);
    try std.testing.expectEqualStrings("{\"ax\":10}\n{\"ax\":10}\n", out_cartesian);

    // 4. INNER and LEFT JOIN ... USING including SELECT * and qualified/unqualified key refs.
    const sql_using_star = try std.fmt.allocPrint(a, "SELECT * FROM '{s}' a JOIN '{s}' b USING (k) ORDER BY ax", .{ a_path, b_path });
    defer a.free(sql_using_star);
    const out_using_star = try runQuery(a, io, &tmp, dir_path, sql_using_star, &transport, &diag);
    defer a.free(out_using_star);
    try std.testing.expectEqualStrings(
        "{\"ax\":10,\"k\":1,\"av\":\"x\",\"bx\":100,\"bv\":\"b1\"}\n" ++
            "{\"ax\":40,\"k\":1,\"av\":\"x\",\"bx\":100,\"bv\":\"b1\"}\n",
        out_using_star,
    );

    const sql_using_left = try std.fmt.allocPrint(a, "SELECT ax, k, a.k AS ak, b.k AS bk FROM '{s}' a LEFT JOIN '{s}' b USING (k) ORDER BY ax", .{ a_path, b_path });
    defer a.free(sql_using_left);
    const out_using_left = try runQuery(a, io, &tmp, dir_path, sql_using_left, &transport, &diag);
    defer a.free(out_using_left);
    try std.testing.expectEqualStrings(
        "{\"ax\":10,\"k\":1,\"ak\":1,\"bk\":1}\n" ++
            "{\"ax\":20,\"k\":2,\"ak\":2,\"bk\":null}\n" ++
            "{\"ax\":30,\"k\":null,\"ak\":null,\"bk\":null}\n" ++
            "{\"ax\":40,\"k\":1,\"ak\":1,\"bk\":1}\n",
        out_using_left,
    );
}

test "spine cli: flag queries match SQL byte-for-byte and keep flags-only semantics" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);
    const p1 = try std.fs.path.join(a, &.{ dir_path, "p1.csv" });
    defer a.free(p1);
    const p2 = try std.fs.path.join(a, &.{ dir_path, "p2.csv" });
    defer a.free(p2);
    const out_a = try std.fs.path.join(a, &.{ dir_path, "out_a" });
    defer a.free(out_a);
    const out_b = try std.fs.path.join(a, &.{ dir_path, "out_b" });
    defer a.free(out_b);

    try tmp.dir.writeFile(io, .{ .sub_path = "p1.csv", .data = "k,s,v,code\n1,hi,10,123\n2,bye,20,456\n" });
    try tmp.dir.writeFile(io, .{ .sub_path = "p2.csv", .data = "k,s,v,code\n1,hi,30,123\n3,ok,40,789\n" });

    var transport: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer transport.deinit();
    var diag: zpq.core.diag.Diag = .{};

    // 1. Byte-for-byte parity between flags and SQL across formats (jsonl, json, csv).
    for ([_]Format{ .jsonl, .json, .csv }) |fmt| {
        const sql = try std.fmt.allocPrint(a, "SELECT k, v + 1 AS vp FROM '{s}' WHERE v >= 20 LIMIT 1", .{p1});
        defer a.free(sql);
        try run(a, io, .{ .sql = sql, .output = out_a, .format = fmt, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
        try run(a, io, .{ .flags = .{ .inputs = &.{p1}, .select = "k, v + 1 AS vp", .filter = "v >= 20" }, .limit = 1, .output = out_b, .format = fmt, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
        const bytes_sql = try tmp.dir.readFileAlloc(io, "out_a", a, .limited(1 << 20));
        defer a.free(bytes_sql);
        const bytes_flags = try tmp.dir.readFileAlloc(io, "out_b", a, .limited(1 << 20));
        defer a.free(bytes_flags);
        try std.testing.expectEqualStrings(bytes_sql, bytes_flags);
    }

    // 2. Multi-file parity (Parquet output re-read as JSONL for comparison).
    const sql_multi = try std.fmt.allocPrint(a, "SELECT count(*) AS count, sum(v) AS sum FROM '{s}/p*.csv'", .{dir_path});
    defer a.free(sql_multi);
    try run(a, io, .{ .sql = sql_multi, .output = out_a, .format = .parquet, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    try run(a, io, .{ .flags = .{ .inputs = &.{ p1, p2 }, .aggregate = "count(*), sum(v)" }, .output = out_b, .format = .parquet, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    const out_ja = try std.fs.path.join(a, &.{ dir_path, "ja.jsonl" });
    defer a.free(out_ja);
    const out_jb = try std.fs.path.join(a, &.{ dir_path, "jb.jsonl" });
    defer a.free(out_jb);
    const read_a = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{out_a});
    defer a.free(read_a);
    const read_b = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{out_b});
    defer a.free(read_b);
    try run(a, io, .{ .sql = read_a, .output = out_ja, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    try run(a, io, .{ .sql = read_b, .output = out_jb, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    const ja = try tmp.dir.readFileAlloc(io, "ja.jsonl", a, .limited(1 << 20));
    defer a.free(ja);
    const jb = try tmp.dir.readFileAlloc(io, "jb.jsonl", a, .limited(1 << 20));
    defer a.free(jb);
    try std.testing.expectEqualStrings("{\"count\":4,\"sum\":100}\n", ja);
    try std.testing.expectEqualStrings(ja, jb);

    // 3. Real Parquet fixture parity.
    const pq_path = "ci/fixtures/parquet/bloom_keys.parquet";
    const sql_pq = try std.fmt.allocPrint(a, "SELECT count(*) AS count FROM '{s}'", .{pq_path});
    defer a.free(sql_pq);
    try run(a, io, .{ .sql = sql_pq, .output = out_a, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    try run(a, io, .{ .flags = .{ .inputs = &.{pq_path}, .aggregate = "count(*)" }, .output = out_b, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    const pq_sql = try tmp.dir.readFileAlloc(io, "out_a", a, .limited(1 << 20));
    defer a.free(pq_sql);
    const pq_flags = try tmp.dir.readFileAlloc(io, "out_b", a, .limited(1 << 20));
    defer a.free(pq_flags);
    try std.testing.expectEqualStrings(pq_sql, pq_flags);

    // 4. Flags-only behaviors: --columns keeps user order (deduped) for CSV and file order (deduped) for Parquet,
    //    bare-word filter, VARCHAR vs number, --limit 0 scalar agg, and --group-by with empty --aggregate "".
    try run(a, io, .{ .flags = .{ .inputs = &.{p1}, .columns = "v,k,v", .filter = "s = hi" }, .output = out_a, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    const got_cols = try tmp.dir.readFileAlloc(io, "out_a", a, .limited(1 << 20));
    defer a.free(got_cols);
    try std.testing.expectEqualStrings("{\"v\":10,\"k\":1}\n", got_cols);

    // CSV --columns written to Parquet keeps user-given order with and without --filter.
    const out_csv_ord = try std.fs.path.join(a, &.{ dir_path, "csv_ord.parquet" });
    defer a.free(out_csv_ord);
    const read_csv_ord = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{out_csv_ord});
    defer a.free(read_csv_ord);
    try run(a, io, .{ .flags = .{ .inputs = &.{p1}, .columns = "s,k" }, .output = out_csv_ord, .format = .parquet, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    try run(a, io, .{ .sql = read_csv_ord, .output = out_a, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    const got_csv_pq = try tmp.dir.readFileAlloc(io, "out_a", a, .limited(1 << 20));
    defer a.free(got_csv_pq);
    try std.testing.expectEqualStrings("{\"s\":\"hi\",\"k\":1}\n{\"s\":\"bye\",\"k\":2}\n", got_csv_pq);

    try run(a, io, .{ .flags = .{ .inputs = &.{p1}, .columns = "s,k", .filter = "k > 1" }, .output = out_csv_ord, .format = .parquet, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    try run(a, io, .{ .sql = read_csv_ord, .output = out_a, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    const got_csv_pq_filt = try tmp.dir.readFileAlloc(io, "out_a", a, .limited(1 << 20));
    defer a.free(got_csv_pq_filt);
    try std.testing.expectEqualStrings("{\"s\":\"bye\",\"k\":2}\n", got_csv_pq_filt);

    // Parquet --columns keeps file order (u before t in census_topk.parquet), deduplicated.
    const pq_cols_path = "ci/fixtures/parquet/census_topk.parquet";
    try run(a, io, .{ .flags = .{ .inputs = &.{pq_cols_path}, .columns = "t,u,t" }, .limit = 1, .output = out_a, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    const got_pq_cols = try tmp.dir.readFileAlloc(io, "out_a", a, .limited(1 << 20));
    defer a.free(got_pq_cols);
    const u_pos = std.mem.indexOf(u8, got_pq_cols, "\"u\":").?;
    const t_pos = std.mem.indexOf(u8, got_pq_cols, "\"t\":").?;
    try std.testing.expect(u_pos < t_pos);
    try std.testing.expectEqual(@as(?usize, null), std.mem.indexOfPos(u8, got_pq_cols, t_pos + 1, "\"t\":"));

    // Make code explicitly text in a CSV so Rules.flags text comparison is exercised at runtime.
    const txt_path = try std.fs.path.join(a, &.{ dir_path, "txt.csv" });
    defer a.free(txt_path);
    try tmp.dir.writeFile(io, .{ .sub_path = "txt.csv", .data = "k,code\n1,123\n2,abc\n" });
    try run(a, io, .{ .flags = .{ .inputs = &.{txt_path}, .columns = "k", .filter = "code = 123" }, .output = out_a, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    const got_vchar = try tmp.dir.readFileAlloc(io, "out_a", a, .limited(1 << 20));
    defer a.free(got_vchar);
    try std.testing.expectEqualStrings("{\"k\":1}\n", got_vchar);

    try run(a, io, .{ .flags = .{ .inputs = &.{p1}, .aggregate = "count(*)" }, .limit = 0, .output = out_a, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    const got_lim0 = try tmp.dir.readFileAlloc(io, "out_a", a, .limited(1 << 20));
    defer a.free(got_lim0);
    try std.testing.expectEqualStrings("", got_lim0);

    try run(a, io, .{ .flags = .{ .inputs = &.{ p1, p2 }, .group_by = "k", .aggregate = "" }, .output = out_a, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    const got_keys = try tmp.dir.readFileAlloc(io, "out_a", a, .limited(1 << 20));
    defer a.free(got_keys);
    var key_lines: std.ArrayList([]const u8) = .empty;
    defer key_lines.deinit(a);
    var kit = std.mem.tokenizeScalar(u8, got_keys, '\n');
    while (kit.next()) |ln| try key_lines.append(a, ln);
    try std.testing.expectEqual(@as(usize, 3), key_lines.items.len);

    // 5. --limit conflicts with SQL LIMIT.
    const sql_conflict = try std.fmt.allocPrint(a, "SELECT k FROM '{s}' LIMIT 1", .{p1});
    defer a.free(sql_conflict);
    try std.testing.expectError(error.BadArgs, run(a, io, .{ .sql = sql_conflict, .limit = 2, .output = out_a, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag));
}

test "spine cli: MIN, MAX, AVG, bool_and, bool_or, FILTER, DISTINCT match today's engine across types and workers" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);
    const p1 = try std.fs.path.join(a, &.{ dir_path, "p1.parquet" });
    defer a.free(p1);
    const p2 = try std.fs.path.join(a, &.{ dir_path, "p2.parquet" });
    defer a.free(p2);
    const glob = try std.fmt.allocPrint(a, "{s}/p*.parquet", .{dir_path});
    defer a.free(glob);

    const fields = [_]spine.contract.Field{
        .{ .name = "g", .meaning = spine.contract.Meaning.int64, .nullable = true },
        .{ .name = "i", .meaning = spine.contract.Meaning.int64, .nullable = true },
        .{ .name = "u64", .meaning = spine.contract.Meaning.uint64, .nullable = true },
        .{ .name = "f", .meaning = spine.contract.Meaning.float64, .nullable = true },
        .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
        .{ .name = "d38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 6 } }, .nullable = true },
        .{ .name = "s", .meaning = .text, .nullable = true },
        .{ .name = "dt", .meaning = .date, .nullable = true },
        .{ .name = "b", .meaning = .boolean, .nullable = true },
        .{ .name = "n_i64", .meaning = spine.contract.Meaning.int64, .nullable = true },
        .{ .name = "n_bool", .meaning = .boolean, .nullable = true },
        .{ .name = "n_null", .meaning = .null_only, .nullable = true },
    };

    const writeTile = struct {
        fn go(alloc: std.mem.Allocator, io_: std.Io, dir: std.Io.Dir, name: []const u8, schema: spine.contract.Schema, tile: spine.contract.Tile) !void {
            const ps = try spine.parquet.ParquetSink.init(alloc, schema, null);
            defer ps.deinit();
            const sink = ps.sink();
            try sink.write(sink.ctx, .{ .tile = tile });
            try sink.commit(sink.ctx);
            var f = try dir.createFile(io_, name, .{ .truncate = true });
            defer f.close(io_);
            try f.writeStreamingAll(io_, ps.committed);
        }
    }.go;

    const hi_u64: i128 = 10_000_000_000_000_000_000;
    const all_null_4 = [_]u64{0};
    const false_4 = [_]bool{ false, false, false, false };
    const zero_i64_4 = [_]i64{ 0, 0, 0, 0 };

    // File 1: 4 rows covering g=1 (all-true b, positive i), g=2 (mixed b, neg/pos i), g=3 (all-false b, non-positive i).
    try writeTile(a, io, tmp.dir, "p1.parquet", &fields, .{
        .len = 4,
        .columns = &.{
            .{ .data = .{ .int = &.{ 1, 2, 2, 3 } } },
            .{ .valid = &.{0b1111}, .data = .{ .int = &.{ 10, -5, 10, 0 } } },
            .{ .valid = &.{0b1111}, .data = .{ .wide = &.{ 5, hi_u64, hi_u64, 0 } } },
            .{ .valid = &.{0b1111}, .data = .{ .double = &.{ 1.5, -0.0, 2.5, 1.5 } } },
            .{ .valid = &.{0b1111}, .data = .{ .int = &.{ 123, -456, 123, 0 } } },
            .{ .valid = &.{0b1111}, .data = .{ .wide = &.{ 1_000_000, -2_000_000, 1_000_000, 500_000 } } },
            .{ .valid = &.{0b1111}, .data = .{ .bytes = &.{ "beta", "alpha", "beta", "gamma" } } },
            .{ .valid = &.{0b1111}, .data = .{ .int = &.{ 19000, 19001, 19000, 18999 } } },
            .{ .valid = &.{0b1111}, .data = .{ .boolean = &.{ true, true, false, false } } },
            .{ .valid = &all_null_4, .data = .{ .int = &zero_i64_4 } },
            .{ .valid = &all_null_4, .data = .{ .boolean = &false_4 } },
            .{ .valid = &all_null_4, .data = .{ .boolean = &false_4 } },
        },
    });

    // File 2: 4 rows covering g=1 (duplicate i/s/dt, NULLs), g=2 (NULLs), g=3 (negative i), and g=NULL (all-NULL b).
    try writeTile(a, io, tmp.dir, "p2.parquet", &fields, .{
        .len = 4,
        .columns = &.{
            .{ .valid = &.{0b0111}, .data = .{ .int = &.{ 1, 2, 3, 0 } } },
            .{ .valid = &.{0b1101}, .data = .{ .int = &.{ 20, 0, -3, 7 } } },
            .{ .valid = &.{0b1011}, .data = .{ .wide = &.{ hi_u64 + 2, 7, 0, hi_u64 } } },
            .{ .valid = &.{0b0111}, .data = .{ .double = &.{ 0.0, 2.5, -3.5, 0.0 } } },
            .{ .valid = &.{0b1110}, .data = .{ .int = &.{ 0, 200, -456, 300 } } },
            .{ .valid = &.{0b1101}, .data = .{ .wide = &.{ 3_000_000, 0, 1_500_000, -500_000 } } },
            .{ .valid = &.{0b1011}, .data = .{ .bytes = &.{ "alpha", "delta", "", "beta" } } },
            .{ .valid = &.{0b1101}, .data = .{ .int = &.{ 19005, 0, 19002, 19000 } } },
            .{ .valid = &.{0b0011}, .data = .{ .boolean = &.{ true, false, false, false } } },
            .{ .valid = &all_null_4, .data = .{ .int = &zero_i64_4 } },
            .{ .valid = &all_null_4, .data = .{ .boolean = &false_4 } },
            .{ .valid = &all_null_4, .data = .{ .boolean = &false_4 } },
        },
    });

    const Helpers = struct {
        fn runSpineJsonl(alloc: std.mem.Allocator, io_: std.Io, opts: Options) ![]u8 {
            var tr: spine.Transport = .{ .gpa = alloc, .io = io_, .env = .empty };
            defer tr.deinit();
            var q: spine.Query = undefined;
            var dg: zpq.core.diag.Diag = .{};
            if (opts.sql) |sql| {
                try q.initSource(alloc, .{ .sql = sql }, opts.limit, .{ .workers = opts.workers }, &tr, &dg);
            } else {
                try q.initSource(alloc, .{ .flags = opts.flags.? }, opts.limit, .{ .workers = opts.workers }, &tr, &dg);
            }
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = spine.jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return aw.toOwnedSlice();
        }

        fn runTodaySql(alloc: std.mem.Allocator, io_: std.Io, paths: []const []const u8, sql: []const u8) ![]u8 {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const aa = arena.allocator();
            const pq = try zpq.core.expr.sql_parser.parseSqlPlan(aa, sql);
            defer pq.deinit(aa);
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = alloc, .env = .empty, .io = io_ };
            var res = try zpq.engine.runQuery(ctx, .{
                .inputs = paths,
                .plan_source = try zpq.engine.meaning_plan.sqlSource(aa, pq.syntax.?, pq.result_order),
                .select_cols = pq.select_cols,
                .text_output = .{ .format = .jsonl, .sink = &aw.writer },
                .parallelism = 1,
                .diag = &dg,
            });
            res.deinit(alloc);
            return aw.toOwnedSlice();
        }

        fn runTodayFlags(alloc: std.mem.Allocator, io_: std.Io, fq: spine.FlagQuery) ![]u8 {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const aa = arena.allocator();
            const parsed = try aa.create(zpq.core.meaning.ParsedQuery);
            parsed.* = try zpq.core.meaning.ParsedQuery.parseFlags(aa, .{
                .aggregate = fq.aggregate,
                .group_by = fq.group_by,
                .filter = fq.filter,
                .column_order = fq.column_order,
                .rules = zpq.core.meaning.Rules.flags,
            });
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = alloc, .env = .empty, .io = io_ };
            var res = try zpq.engine.runQuery(ctx, .{
                .inputs = fq.inputs,
                .plan_source = zpq.engine.meaning_plan.source(parsed),
                .text_output = .{ .format = .jsonl, .sink = &aw.writer },
                .parallelism = 1,
                .diag = &dg,
            });
            res.deinit(alloc);
            return aw.toOwnedSlice();
        }
    };

    const inputs = [_][]const u8{ p1, p2 };
    const sql_queries = [_][]const u8{
        // Ungrouped MIN, MAX, AVG across int, u64, DOUBLE, DECIMAL(9,2), DECIMAL(38,6), text, DATE, bool, all-NULL.
        try std.fmt.allocPrint(a, "SELECT min(i) AS mn_i, max(i) AS mx_i, avg(i) AS av_i, min(u64) AS mn_u, max(u64) AS mx_u, avg(u64) AS av_u, min(f) AS mn_f, max(f) AS mx_f, avg(f) AS av_f FROM '{s}'", .{glob}),
        try std.fmt.allocPrint(a, "SELECT min(d9) AS mn_d9, max(d9) AS mx_d9, avg(d9) AS av_d9, min(d38) AS mn_d38, max(d38) AS mx_d38, avg(d38) AS av_d38 FROM '{s}'", .{glob}),
        try std.fmt.allocPrint(a, "SELECT min(s) AS mn_s, max(s) AS mx_s, min(dt) AS mn_dt, max(dt) AS mx_dt, bool_and(b) AS ba, bool_or(b) AS bo FROM '{s}'", .{glob}),
        try std.fmt.allocPrint(a, "SELECT min(n_i64) AS mn_ni, max(n_i64) AS mx_ni, avg(n_i64) AS av_ni, sum(n_i64) AS sm_ni, bool_and(n_bool) AS ba_nb, bool_or(n_bool) AS bo_nb, min(n_null) AS mn_nn, max(n_null) AS mx_nn, avg(n_null) AS av_nn, sum(n_null) AS sm_nn, count(n_null) AS c_nn, count(DISTINCT n_null) AS cd_nn FROM '{s}'", .{glob}),
        // Unaliased SQL naming (single, collision, derived).
        try std.fmt.allocPrint(a, "SELECT min(i), max(i), avg(i) FROM '{s}'", .{glob}),
        try std.fmt.allocPrint(a, "SELECT count(*), count(i), count(DISTINCT i) FROM '{s}'", .{glob}),
        try std.fmt.allocPrint(a, "SELECT avg(i) + 1 FROM '{s}'", .{glob}),
        // COUNT(DISTINCT ...) across types.
        try std.fmt.allocPrint(a, "SELECT count(DISTINCT i) AS di, count(DISTINCT u64) AS du, count(DISTINCT f) AS df, count(DISTINCT d9) AS dd, count(DISTINCT s) AS ds, count(DISTINCT dt) AS ddt, count(DISTINCT n_i64) AS dni FROM '{s}'", .{glob}),
        // Grouped MIN, MAX, AVG, bool_and, bool_or, FILTER (including group 3 where all rows fail i > 0), DISTINCT, HAVING, ORDER BY.
        try std.fmt.allocPrint(a, "SELECT g, min(i), max(i), avg(i), min(s) AS mn_s, max(dt) AS mx_dt, bool_and(b) AS ba, bool_or(b) AS bo, count(DISTINCT i) AS di FROM '{s}' GROUP BY g ORDER BY g", .{glob}),
        try std.fmt.allocPrint(a, "SELECT g, count(*) FILTER (WHERE i > 0) AS cf, sum(i) FILTER (WHERE i > 0) AS sf, min(i) FILTER (WHERE i > 0) AS mnf, max(i) FILTER (WHERE i > 0) AS mxf, avg(i) FILTER (WHERE i > 0) AS avf, bool_and(b) FILTER (WHERE i > 0) AS baf, bool_or(b) FILTER (WHERE i > 0) AS bof, count(DISTINCT i) FILTER (WHERE i > 0) AS cdf FROM '{s}' GROUP BY g ORDER BY g", .{glob}),
        try std.fmt.allocPrint(a, "SELECT g, max(i) AS hi, min(i) AS lo FROM '{s}' GROUP BY g HAVING max(i) >= 0 ORDER BY max(i) - min(i), g", .{glob}),
    };
    defer for (sql_queries) |q| a.free(q);

    for (sql_queries) |sql| {
        const want = try Helpers.runTodaySql(a, io, &inputs, sql);
        defer a.free(want);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{
                .sql = sql,
                .output = null,
                .workers = workers,
                .memory = null,
                .explain = false,
                .summary = false,
            });
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    // What today's engine refuses: names of the output within an expression, and a bare BOOLEAN in HAVING.
    const only_here = [_]struct { rest: []const u8, want: []const u8 }{
        .{ .rest = "g, max(i) AS hi, min(i) AS lo FROM '{s}' GROUP BY g ORDER BY hi - lo", .want =
        \\{"g":null,"hi":7,"lo":7}
        \\{"g":3,"hi":0,"lo":-3}
        \\{"g":1,"hi":20,"lo":10}
        \\{"g":2,"hi":10,"lo":-5}
        \\
        },
        .{ .rest = "g, bool_and(b) AS ba FROM '{s}' GROUP BY g HAVING bool_and(b) ORDER BY g", .want =
        \\{"g":1,"ba":true}
        \\
        },
    };
    inline for (only_here) |case| {
        const sql = try std.fmt.allocPrint(a, "SELECT " ++ case.rest, .{glob});
        defer a.free(sql);
        const got = try Helpers.runSpineJsonl(a, io, .{
            .sql = sql,
            .output = null,
            .workers = 3,
            .memory = null,
            .explain = false,
            .summary = false,
        });
        defer a.free(got);
        try std.testing.expectEqualStrings(case.want, got);
    }

    // Flag-based aggregate parity (including Rules.flags raw_ticks AVG over DATE).
    const flag_queries = [_]spine.FlagQuery{
        .{ .inputs = &inputs, .aggregate = "min(i), max(u64), avg(i), avg(d9), bool_and(b), bool_or(b), count(DISTINCT s), count(*) FILTER (WHERE i > 0)" },
        .{ .inputs = &inputs, .aggregate = "avg(dt) AS av_dt" },
    };
    for (flag_queries) |fq| {
        const want = try Helpers.runTodayFlags(a, io, fq);
        defer a.free(want);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{
                .flags = fq,
                .output = null,
                .workers = workers,
                .memory = null,
                .explain = false,
                .summary = false,
            });
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    // DISTINCT inside SUM/AVG/MIN/MAX (unsupported by today's engine; verify exact answer across 1, 3, 8 workers).
    const distinct_sql = try std.fmt.allocPrint(
        a,
        "SELECT sum(DISTINCT i) AS sdi, avg(DISTINCT i) AS adi, min(DISTINCT i) AS mndi, max(DISTINCT i) AS mxdi, sum(DISTINCT d9) AS sdd, avg(DISTINCT u64) AS adu FROM '{s}'",
        .{glob},
    );
    defer a.free(distinct_sql);
    var first_distinct: ?[]u8 = null;
    defer if (first_distinct) |buf| a.free(buf);
    for ([_]usize{ 1, 3, 8 }) |workers| {
        const got = try Helpers.runSpineJsonl(a, io, .{
            .sql = distinct_sql,
            .output = null,
            .workers = workers,
            .memory = null,
            .explain = false,
            .summary = false,
        });
        errdefer a.free(got);
        if (first_distinct) |want| {
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        } else {
            first_distinct = got;
        }
    }
    // Distinct i values across p1+p2: {10, -5, 0, 20, -3, 7} -> sum=29, min=-5, max=20.
    // Distinct d9 values: {1.23, -4.56, 0.00, 2.00, 3.00} -> sum=1.67.
    try std.testing.expect(std.mem.indexOf(u8, first_distinct.?, "\"sdi\":29") != null);
    try std.testing.expect(std.mem.indexOf(u8, first_distinct.?, "\"mndi\":-5") != null);
    try std.testing.expect(std.mem.indexOf(u8, first_distinct.?, "\"mxdi\":20") != null);
    try std.testing.expect(std.mem.indexOf(u8, first_distinct.?, "\"sdd\":1.67") != null);

    // Type refusals match today's engine error tags.
    const bad_cases = [_]struct { column: []const u8, err: anyerror }{
        .{ .column = "bool_and(i)", .err = error.TypeMismatch },
        .{ .column = "bool_or(i)", .err = error.TypeMismatch },
        .{ .column = "avg(s)", .err = error.UnsupportedAggType },
        .{ .column = "avg(dt)", .err = error.TypeMismatch },
    };
    for (bad_cases) |bc| {
        const sql = try std.fmt.allocPrint(a, "SELECT {s} FROM '{s}'", .{ bc.column, glob });
        defer a.free(sql);
        try std.testing.expectError(bc.err, Helpers.runSpineJsonl(a, io, .{
            .sql = sql,
            .output = null,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }));
    }
}

test "spine cli: IN and NOT IN coerce mixed keys and preserve NULL semantics across workers" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const writeOne = struct {
        fn go(alloc: std.mem.Allocator, io_: std.Io, dir: std.Io.Dir, name: []const u8, schema: spine.contract.Schema, tile: ?spine.contract.Tile) !void {
            const ps = try spine.parquet.ParquetSink.init(alloc, schema, null);
            defer ps.deinit();
            const sink = ps.sink();
            if (tile) |tl| try sink.write(sink.ctx, .{ .tile = tl });
            try sink.commit(sink.ctx);
            var f = try dir.createFile(io_, name, .{ .truncate = true });
            defer f.close(io_);
            try f.writeStreamingAll(io_, ps.committed);
        }
    }.go;

    const s_i32 = [_]spine.contract.Field{.{ .name = "id", .meaning = .{ .int = .{ .bits = 32, .signed = true } }, .nullable = true }};
    const s_i64 = [_]spine.contract.Field{.{ .name = "k", .meaning = spine.contract.Meaning.int64, .nullable = true }};
    const s_dec = [_]spine.contract.Field{.{ .name = "k", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true }};

    try writeOne(a, io, tmp.dir, "left_i32.parquet", &s_i32, .{
        .len = 4,
        .columns = &.{.{ .valid = &.{0b0111}, .data = .{ .int = &.{ 1, 2, 3, 0 } } }},
    });
    try writeOne(a, io, tmp.dir, "right_i64_no_null.parquet", &s_i64, .{
        .len = 2,
        .columns = &.{.{ .valid = &.{0b11}, .data = .{ .int = &.{ 2, 4 } } }},
    });
    try writeOne(a, io, tmp.dir, "right_i64_with_null.parquet", &s_i64, .{
        .len = 2,
        .columns = &.{.{ .valid = &.{0b01}, .data = .{ .int = &.{ 2, 0 } } }},
    });
    try writeOne(a, io, tmp.dir, "right_i64_empty.parquet", &s_i64, null);
    try writeOne(a, io, tmp.dir, "right_dec_no_null.parquet", &s_dec, .{
        .len = 2,
        .columns = &.{.{ .valid = &.{0b11}, .data = .{ .int = &.{ 200, 400 } } }},
    });
    try writeOne(a, io, tmp.dir, "right_dec_with_null.parquet", &s_dec, .{
        .len = 2,
        .columns = &.{.{ .valid = &.{0b01}, .data = .{ .int = &.{ 200, 0 } } }},
    });

    const cases = [_]struct { right: []const u8, want: []const u8 }{
        .{ .right = "right_i64_no_null.parquet", .want = "{\"id\":1}\n{\"id\":3}\n" },
        .{ .right = "right_i64_with_null.parquet", .want = "" },
        .{ .right = "right_i64_empty.parquet", .want = "{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n{\"id\":null}\n" },
        .{ .right = "right_dec_no_null.parquet", .want = "{\"id\":1}\n{\"id\":3}\n" },
        .{ .right = "right_dec_with_null.parquet", .want = "" },
    };

    for (cases) |tc| {
        const sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}/left_i32.parquet' WHERE id NOT IN (SELECT k FROM '{s}/{s}') ORDER BY id", .{ dir_path, dir_path, tc.right });
        defer a.free(sql);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
            defer tr.deinit();
            var q: spine.Query = undefined;
            var dg: zpq.core.diag.Diag = .{};
            try q.initSource(a, .{ .sql = sql }, null, .{ .workers = workers }, &tr, &dg);
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(a);
            defer aw.deinit();
            var sink = spine.jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(a, sink.sink());
            try std.testing.expectEqualStrings(tc.want, aw.written());
        }
    }
}

test "spine cli: 100,000 coded text groups across 8 workers with no filter preserve total row count and aggregates" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const num_files: usize = 10;
    const priv_keys: usize = 10_000;
    const shared_keys: usize = 2_000;
    const keys_per_file: usize = priv_keys + shared_keys;
    const reps: usize = 5;
    const rows_per_file: usize = keys_per_file * reps; // 60,000 rows, 12,000 distinct (20% <= 25% -> RLE_DICTIONARY)
    const total_groups: u64 = num_files * priv_keys; // 100,000 distinct groups
    const total_rows: u64 = num_files * rows_per_file; // 600,000 rows (80k with count=5, 20k with count=10)

    const schema = [_]spine.contract.Field{
        .{ .name = "k", .meaning = .text, .nullable = false },
        .{ .name = "v", .meaning = spine.contract.Meaning.int64, .nullable = false },
    };

    for (0..num_files) |fi| {
        const key_buf = try a.alloc(u8, rows_per_file * 8);
        defer a.free(key_buf);
        const keys = try a.alloc(spine.contract.Text, rows_per_file);
        defer a.free(keys);
        const vals = try a.alloc(i64, rows_per_file);
        defer a.free(vals);

        var row_i: usize = 0;
        for (0..keys_per_file) |ki| {
            const key_id: usize = if (ki < priv_keys)
                fi * priv_keys + ki
            else
                ((fi + 1) % num_files) * priv_keys + (ki - priv_keys);
            for (0..reps) |rep| {
                const slot = key_buf[row_i * 8 ..][0..8];
                _ = try std.fmt.bufPrint(slot, "k_{d:0>6}", .{key_id});
                keys[row_i] = slot;
                vals[row_i] = @intCast(key_id * 10 + rep);
                row_i += 1;
            }
        }
        std.debug.assert(row_i == rows_per_file);

        const ps = try spine.parquet.ParquetSink.init(a, &schema, null);
        defer ps.deinit();
        const sink = ps.sink();
        try sink.write(sink.ctx, .{ .tile = .{
            .len = rows_per_file,
            .columns = &.{
                .{ .data = .{ .bytes = keys } },
                .{ .data = .{ .int = vals } },
            },
        } });
        try sink.commit(sink.ctx);

        var name_buf: [32]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "coded_{d}.parquet", .{fi});
        var f = try tmp.dir.createFile(io, name, .{ .truncate = true });
        defer f.close(io);
        try f.writeStreamingAll(io, ps.committed);
    }

    const sql = try std.fmt.allocPrint(
        a,
        "SELECT k, count(*) AS c, min(v) AS mn, max(v) AS mx, avg(v) AS av FROM '{s}/coded_*.parquet' GROUP BY k",
        .{dir_path},
    );
    defer a.free(sql);

    var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer tr.deinit();
    var q: spine.Query = undefined;
    var dg: zpq.core.diag.Diag = .{};
    try q.initSource(a, .{ .sql = sql }, null, .{ .workers = 8 }, &tr, &dg);
    defer q.deinit();

    var saw_codes_read = false;
    var saw_coded_group = false;
    for (q.plan.attempts[0].steps) |step| switch (step.op) {
        .read => |r| if (r.mode == .codes) {
            saw_codes_read = true;
        },
        .group => |g| if (g.loop == .coded) {
            saw_coded_group = true;
        },
        else => {},
    };
    try std.testing.expect(saw_codes_read);
    try std.testing.expect(saw_coded_group);

    const Checker = struct {
        groups: u64 = 0,
        sum_counts: u64 = 0,
        bad: bool = false,

        fn write(ctx: *anyopaque, offer: spine.contract.Offer) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const tile = switch (offer) {
                .tile => |tl| tl,
                .frame => return error.UnexpectedFrame,
            };
            const counts = tile.columns[1].data.int;
            const mins = tile.columns[2].data.int;
            const maxs = tile.columns[3].data.int;
            const avgs = tile.columns[4].data.double;
            for (0..tile.len) |r| {
                if (!spine.contract.isSet(tile.keep, r)) continue;
                const cnt = counts[r];
                const mn = mins[r];
                const mx = maxs[r];
                const av = avgs[r];
                self.groups += 1;
                self.sum_counts += @intCast(cnt);
                if ((cnt != 5 and cnt != 10) or mx != mn + 4 or av != @as(f64, @floatFromInt(mn)) + 2.0) {
                    self.bad = true;
                }
            }
        }
        fn commit(_: *anyopaque) anyerror!void {}
        fn abort(ctx: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.groups = 0;
            self.sum_counts = 0;
            self.bad = false;
        }
    };

    var checker: Checker = .{};
    _ = try q.run(a, .{
        .ctx = &checker,
        .mode = .resumable,
        .write = Checker.write,
        .commit = Checker.commit,
        .abort = Checker.abort,
    });
    try std.testing.expect(!checker.bad);
    try std.testing.expectEqual(total_groups, checker.groups);
    try std.testing.expectEqual(total_rows, checker.sum_counts);
}

test "spine cli: --codec writes all five codecs for raw copy, re-encode, mixed inputs, and ignores codec on text" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);
    const in_path = try std.fs.path.join(a, &.{ dir_path, "in.parquet" });
    defer a.free(in_path);
    const src_bytes = try std.Io.Dir.cwd().readFileAlloc(io, "packaging/fixtures/tiny.parquet", a, .limited(16 << 20));
    defer a.free(src_bytes);
    try tmp.dir.writeFile(io, .{ .sub_path = "in.parquet", .data = src_bytes });

    var src_meta = try zpq.core.parquet.metadata.open(a, src_bytes);
    defer src_meta.deinit(a);
    const src_codec = src_meta.row_groups.items[0].columns.items[0].meta_data.?.codec;

    var transport: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer transport.deinit();
    var diag: zpq.core.diag.Diag = .{};

    // Baseline raw copy without --codec.
    const default_out = try std.fs.path.join(a, &.{ dir_path, "default.parquet" });
    defer a.free(default_out);
    const sql_all = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{in_path});
    defer a.free(sql_all);
    try run(a, io, .{
        .sql = sql_all,
        .output = default_out,
        .format = .parquet,
        .fsync = false,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &transport, &diag);
    const default_bytes = try tmp.dir.readFileAlloc(io, "default.parquet", a, .limited(16 << 20));
    defer a.free(default_bytes);

    // Capture expected JSONL rows of tiny.parquet.
    const want_jsonl = try std.fs.path.join(a, &.{ dir_path, "want.jsonl" });
    defer a.free(want_jsonl);
    try run(a, io, .{
        .sql = sql_all,
        .output = want_jsonl,
        .format = .jsonl,
        .codec = .ZSTD, // ignored for text formats, matching today's CLI
        .fsync = false,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &transport, &diag);
    const expected_rows = try tmp.dir.readFileAlloc(io, "want.jsonl", a, .limited(16 << 20));
    defer a.free(expected_rows);

    const codecs = [_]zpq.core.schema.CompressionCodec{ .SNAPPY, .ZSTD, .GZIP, .LZ4_RAW, .UNCOMPRESSED };
    for (codecs) |codec| {
        // 1. Raw copy / page recompression path.
        const name = try std.fmt.allocPrint(a, "copy_{s}.parquet", .{@tagName(codec)});
        defer a.free(name);
        const out_path = try std.fs.path.join(a, &.{ dir_path, name });
        defer a.free(out_path);
        try run(a, io, .{
            .sql = sql_all,
            .output = out_path,
            .format = .parquet,
            .codec = codec,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag);
        const got_bytes = try tmp.dir.readFileAlloc(io, name, a, .limited(16 << 20));
        defer a.free(got_bytes);
        if (codec == src_codec) try std.testing.expectEqualSlices(u8, default_bytes, got_bytes);
        var dm = try zpq.core.parquet.metadata.open(a, got_bytes);
        defer dm.deinit(a);
        for (dm.row_groups.items) |rg| for (rg.columns.items) |col| {
            try std.testing.expectEqual(codec, col.meta_data.?.codec);
        };

        // Read back through spine to verify identical rows.
        const rb_sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{out_path});
        defer a.free(rb_sql);
        const rb_path = try std.fs.path.join(a, &.{ dir_path, "rb.jsonl" });
        defer a.free(rb_path);
        try run(a, io, .{
            .sql = rb_sql,
            .output = rb_path,
            .format = .jsonl,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag);
        const got_rows = try tmp.dir.readFileAlloc(io, "rb.jsonl", a, .limited(16 << 20));
        defer a.free(got_rows);
        try std.testing.expectEqualStrings(expected_rows, got_rows);

        // 2. Re-encode path (computed column forces tile encoding).
        const enc_name = try std.fmt.allocPrint(a, "enc_{s}.parquet", .{@tagName(codec)});
        defer a.free(enc_name);
        const enc_path = try std.fs.path.join(a, &.{ dir_path, enc_name });
        defer a.free(enc_path);
        const sql_enc = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}'", .{in_path});
        defer a.free(sql_enc);
        try run(a, io, .{
            .sql = sql_enc,
            .output = enc_path,
            .format = .parquet,
            .codec = codec,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag);
        const enc_bytes = try tmp.dir.readFileAlloc(io, enc_name, a, .limited(16 << 20));
        defer a.free(enc_bytes);
        var em = try zpq.core.parquet.metadata.open(a, enc_bytes);
        defer em.deinit(a);
        for (em.row_groups.items) |rg| for (rg.columns.items) |col| {
            try std.testing.expectEqual(codec, col.meta_data.?.codec);
        };
    }

    // 3. Mixed-codec inputs unified by --codec gzip.
    const zstd_path = try std.fs.path.join(a, &.{ dir_path, "copy_ZSTD.parquet" });
    defer a.free(zstd_path);
    const snappy_path = try std.fs.path.join(a, &.{ dir_path, "copy_SNAPPY.parquet" });
    defer a.free(snappy_path);
    const mixed_out = try std.fs.path.join(a, &.{ dir_path, "unmixed.parquet" });
    defer a.free(mixed_out);
    const inputs = [_][]const u8{ snappy_path, zstd_path };
    try run(a, io, .{
        .flags = .{ .inputs = &inputs },
        .output = mixed_out,
        .format = .parquet,
        .codec = .GZIP,
        .fsync = false,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &transport, &diag);
    const unmixed_bytes = try tmp.dir.readFileAlloc(io, "unmixed.parquet", a, .limited(16 << 20));
    defer a.free(unmixed_bytes);
    var um = try zpq.core.parquet.metadata.open(a, unmixed_bytes);
    defer um.deinit(a);
    try std.testing.expectEqual(src_meta.num_rows * 2, um.num_rows);
    // `copy_SNAPPY` coalesced `tiny.parquet`'s small RGs into 1 RG; `copy_ZSTD` kept source RG boundaries.
    try std.testing.expectEqual(@as(usize, 1) + src_meta.row_groups.items.len, um.row_groups.items.len);
    for (um.row_groups.items) |rg| for (rg.columns.items) |col| {
        try std.testing.expectEqual(zpq.core.schema.CompressionCodec.GZIP, col.meta_data.?.codec);
    };

    // 4. Overwriting a preexisting output file with --codec zstd replaces it cleanly.
    const existing_path = try std.fs.path.join(a, &.{ dir_path, "existing.parquet" });
    defer a.free(existing_path);
    try tmp.dir.writeFile(io, .{ .sub_path = "existing.parquet", .data = "preexisting-sentinel-bytes" });
    try run(a, io, .{
        .sql = sql_all,
        .output = existing_path,
        .format = .parquet,
        .codec = .ZSTD,
        .fsync = false,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &transport, &diag);
    const replaced_bytes = try tmp.dir.readFileAlloc(io, "existing.parquet", a, .limited(16 << 20));
    defer a.free(replaced_bytes);
    var rm = try zpq.core.parquet.metadata.open(a, replaced_bytes);
    defer rm.deinit(a);
    for (rm.row_groups.items) |rg| for (rg.columns.items) |col| {
        try std.testing.expectEqual(zpq.core.schema.CompressionCodec.ZSTD, col.meta_data.?.codec);
    };
}
test "spine cli: arg_max and arg_min match today across row groups, files, groups, floats, joins, flags, and refusals" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const writeRg = struct {
        fn go(
            alloc: std.mem.Allocator,
            io_: std.Io,
            dir: std.Io.Dir,
            name: []const u8,
            schema: spine.contract.Schema,
            tiles: []const spine.contract.Tile,
            rg_rows: usize,
        ) !void {
            const ps = try spine.parquet.ParquetSink.init(alloc, schema, null);
            defer ps.deinit();
            ps.options.cuts.rows = rg_rows;
            const sink = ps.sink();
            for (tiles) |tl| try sink.write(sink.ctx, .{ .tile = tl });
            try sink.commit(sink.ctx);
            var f = try dir.createFile(io_, name, .{ .truncate = true });
            defer f.close(io_);
            try f.writeStreamingAll(io_, ps.committed);
        }
    }.go;

    const schema: spine.contract.Schema = &.{
        .{ .name = "id", .meaning = .{ .int = .{ .bits = 32, .signed = true } }, .nullable = false },
        .{ .name = "g", .meaning = .{ .int = .{ .bits = 32, .signed = true } }, .nullable = false },
        .{ .name = "arg_i", .meaning = spine.contract.Meaning.int64, .nullable = true },
        .{ .name = "val_i", .meaning = spine.contract.Meaning.int64, .nullable = true },
        .{ .name = "v", .meaning = spine.contract.Meaning.float64, .nullable = true },
        .{ .name = "fl", .meaning = spine.contract.Meaning.float32, .nullable = true },
        .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
        .{ .name = "u64", .meaning = spine.contract.Meaning.uint64, .nullable = true },
        .{ .name = "b", .meaning = .boolean, .nullable = true },
        .{ .name = "s", .meaning = .text, .nullable = true },
    };

    const nan = std.math.nan(f64);
    const inf = std.math.inf(f64);
    // 16 rows written as 4 row groups of 4 rows each.
    try writeRg(a, io, tmp.dir, "multi_rg.parquet", schema, &.{.{
        .len = 16,
        .columns = &.{
            .{ .data = .{ .int = &.{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 } } },
            .{ .data = .{ .int = &.{ 1, 2, 1, 2, 1, 2, 1, 2, 3, 3, 3, 3, 4, 4, 5, 5 } } },
            // g=3 has NULL arg at max val (row 8) and non-NULL arg at same max val (row 10); g=4 is all-NULL arg; g=5 has NaN/inf/-inf.
            .{ .valid = &.{0b1100_0110_1111_1111}, .data = .{ .int = &.{
                100, 101, 102, 103, 104, 105, 106, 107,
                0,   500, 999, 100, 0,   0,   140, 150,
            } } },
            // Every row in g=1 and g=2 ties on val_i=7 across all 4 row groups.
            .{ .valid = &.{0b1111_0111_1111_1111}, .data = .{ .int = &.{
                7,   7,  7,   7, 7,  7,  7, 7,
                100, 50, 100, 0, 10, 20, 1, 2,
            } } },
            .{ .valid = &.{0b1111_1111_1111_1111}, .data = .{ .double = &.{
                -0.0, 0.0, 0.0, -0.0, -0.0, 0.0, 1.0, 2.0,
                1.0,  2.0, 3.0, 4.0,  1.0,  2.0, nan, -inf,
            } } },
            .{ .data = .{ .double = &.{
                1.5, 2.5, 0.5, 3.5, 1.5, 2.5, 0.5, 3.5,
                1.0, 2.0, 3.0, 4.0, 1.0, 2.0, inf, -inf,
            } } },
            .{ .data = .{ .int = &.{
                100, 200, 300, 400, 500, 600, 700, 800,
                150, 250, 999, 50,  10,  20,  30,  40,
            } } },
            .{ .data = .{ .wide = &.{
                1, 2,  3,  4,  5,  6,  7,  8,
                9, 10, 11, 12, 13, 14, 15, 16,
            } } },
            .{ .data = .{ .boolean = &.{
                false, true, false, true, false, true, false, true,
                false, true, false, true, false, true, false, true,
            } } },
            .{ .data = .{ .bytes = &.{
                "r0", "r1", "r2",  "r3",  "r4",  "r5",  "r6",  "r7",
                "r8", "r9", "r10", "r11", "r12", "r13", "r14", "r15",
            } } },
        },
    }}, 4);

    // Three separate files that all tie on val_i = 42.
    const f_schema: spine.contract.Schema = &.{
        .{ .name = "id", .meaning = .{ .int = .{ .bits = 32, .signed = true } }, .nullable = false },
        .{ .name = "k", .meaning = .{ .int = .{ .bits = 32, .signed = true } }, .nullable = false },
        .{ .name = "v", .meaning = spine.contract.Meaning.int64, .nullable = false },
    };
    try writeRg(a, io, tmp.dir, "f0.parquet", f_schema, &.{.{ .len = 2, .columns = &.{
        .{ .data = .{ .int = &.{ 10, 11 } } },
        .{ .data = .{ .int = &.{ 1, 2 } } },
        .{ .data = .{ .int = &.{ 42, 42 } } },
    } }}, 2);
    try writeRg(a, io, tmp.dir, "f1.parquet", f_schema, &.{.{ .len = 2, .columns = &.{
        .{ .data = .{ .int = &.{ 20, 21 } } },
        .{ .data = .{ .int = &.{ 1, 2 } } },
        .{ .data = .{ .int = &.{ 42, 42 } } },
    } }}, 2);
    try writeRg(a, io, tmp.dir, "f2.parquet", f_schema, &.{.{ .len = 2, .columns = &.{
        .{ .data = .{ .int = &.{ 30, 31 } } },
        .{ .data = .{ .int = &.{ 1, 2 } } },
        .{ .data = .{ .int = &.{ 42, 42 } } },
    } }}, 2);

    const p_multi = try std.fmt.allocPrint(a, "{s}/multi_rg.parquet", .{dir_path});
    defer a.free(p_multi);
    const p_f0 = try std.fmt.allocPrint(a, "{s}/f0.parquet", .{dir_path});
    defer a.free(p_f0);
    const p_f1 = try std.fmt.allocPrint(a, "{s}/f1.parquet", .{dir_path});
    defer a.free(p_f1);
    const p_f2 = try std.fmt.allocPrint(a, "{s}/f2.parquet", .{dir_path});
    defer a.free(p_f2);
    const p_glob = try std.fmt.allocPrint(a, "{s}/f*.parquet", .{dir_path});
    defer a.free(p_glob);
    const p_int96 = "ci/fixtures/parquet/mixed_int96.parquet";

    const Helpers = struct {
        fn runSpineJsonl(alloc: std.mem.Allocator, io_: std.Io, opts: Options) ![]u8 {
            var tr: spine.Transport = .{ .gpa = alloc, .io = io_, .env = .empty };
            defer tr.deinit();
            var q: spine.Query = undefined;
            var dg: zpq.core.diag.Diag = .{};
            if (opts.sql) |sql| {
                try q.initSource(alloc, .{ .sql = sql }, opts.limit, .{ .workers = opts.workers }, &tr, &dg);
            } else {
                try q.initSource(alloc, .{ .flags = opts.flags.? }, opts.limit, .{ .workers = opts.workers }, &tr, &dg);
            }
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = spine.jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return aw.toOwnedSlice();
        }

        fn runTodaySql(alloc: std.mem.Allocator, io_: std.Io, paths: []const []const u8, sql: []const u8) ![]u8 {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const aa = arena.allocator();
            const pq = try zpq.core.expr.sql_parser.parseSqlPlan(aa, sql);
            defer pq.deinit(aa);
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = alloc, .env = .empty, .io = io_ };
            var res = try zpq.engine.runQuery(ctx, .{
                .inputs = paths,
                .plan_source = try zpq.engine.meaning_plan.sqlSource(aa, pq.syntax.?, pq.result_order),
                .select_cols = pq.select_cols,
                .text_output = .{ .format = .jsonl, .sink = &aw.writer },
                .parallelism = 1,
                .diag = &dg,
            });
            res.deinit(alloc);
            return aw.toOwnedSlice();
        }

        fn runTodayFlags(alloc: std.mem.Allocator, io_: std.Io, fq: spine.FlagQuery) ![]u8 {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const aa = arena.allocator();
            const parsed = try aa.create(zpq.core.meaning.ParsedQuery);
            parsed.* = try zpq.core.meaning.ParsedQuery.parseFlags(aa, .{
                .aggregate = fq.aggregate,
                .group_by = fq.group_by,
                .filter = fq.filter,
                .column_order = fq.column_order,
                .rules = zpq.core.meaning.Rules.flags,
            });
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = alloc, .env = .empty, .io = io_ };
            var res = try zpq.engine.runQuery(ctx, .{
                .inputs = fq.inputs,
                .plan_source = zpq.engine.meaning_plan.source(parsed),
                .text_output = .{ .format = .jsonl, .sink = &aw.writer },
                .parallelism = 1,
                .diag = &dg,
            });
            res.deinit(alloc);
            return aw.toOwnedSlice();
        }
    };

    const sql_cases = [_]struct { paths: []const []const u8, sql: []u8 }{
        // Ties across row groups (ungrouped & grouped), aliases, NULL arg/val, NaN/inf, FILTER, HAVING, ORDER BY.
        .{ .paths = &.{p_multi}, .sql = try std.fmt.allocPrint(a, "SELECT arg_max(id, val_i) AS mx, arg_min(id, val_i) AS mn, max_by(s, val_i) AS mb, min_by(s, val_i) AS mnb, argmax(fl, d9) AS afl, argmin(id, u64) AS au FROM '{s}' WHERE g IN (1, 2)", .{p_multi}) },
        .{ .paths = &.{p_multi}, .sql = try std.fmt.allocPrint(a, "SELECT g, arg_max(id, val_i) AS mx, arg_min(id, val_i) AS mn, arg_max(arg_i, val_i) AS ai FROM '{s}' GROUP BY g ORDER BY g", .{p_multi}) },
        .{ .paths = &.{p_multi}, .sql = try std.fmt.allocPrint(a, "SELECT g, arg_max(id, v) AS mx_v, arg_min(id, v) AS mn_v FROM '{s}' WHERE g >= 3 GROUP BY g ORDER BY g", .{p_multi}) },
        .{ .paths = &.{p_multi}, .sql = try std.fmt.allocPrint(a, "SELECT arg_max(id, val_i) FILTER (WHERE g = 3) AS f3, arg_max(id, val_i) FILTER (WHERE g = 4) AS f4, arg_min(s, val_i) FILTER (WHERE id < 0) AS fe FROM '{s}'", .{p_multi}) },
        .{ .paths = &.{p_multi}, .sql = try std.fmt.allocPrint(a, "SELECT g, arg_max(id, d9) AS x FROM '{s}' GROUP BY g HAVING arg_max(id, d9) > 2 ORDER BY arg_max(id, d9) DESC, g", .{p_multi}) },
        // Ties across multiple files (ungrouped & grouped).
        .{ .paths = &.{ p_f0, p_f1, p_f2 }, .sql = try std.fmt.allocPrint(a, "SELECT arg_max(id, v) AS mx, arg_min(id, v) AS mn FROM '{s}'", .{p_glob}) },
        .{ .paths = &.{ p_f0, p_f1, p_f2 }, .sql = try std.fmt.allocPrint(a, "SELECT k, arg_max(id, v) AS mx, arg_min(id, v) AS mn FROM '{s}' GROUP BY k ORDER BY k", .{p_glob}) },
        // Combined arg_max/arg_min and plain max/min on -0.0 and +0.0 (both orders).
        .{ .paths = &.{p_multi}, .sql = try std.fmt.allocPrint(a, "SELECT arg_max(id, v) AS amx, max(v) AS mx, arg_min(id, v) AS amn, min(v) AS mn FROM '{s}' WHERE id IN (0, 1)", .{p_multi}) },
        .{ .paths = &.{p_multi}, .sql = try std.fmt.allocPrint(a, "SELECT arg_max(id, v) AS amx, max(v) AS mx, arg_min(id, v) AS amn, min(v) AS mn FROM '{s}' WHERE id IN (2, 3)", .{p_multi}) },
        // arg NULL protecting faulting arg2 (id=8 has arg_i=NULL, val_i=100; id=10 has arg_i=999, val_i=100).
        .{ .paths = &.{p_multi}, .sql = try std.fmt.allocPrint(a, "SELECT arg_max(arg_i, 10 // (id - 8)) AS x FROM '{s}' WHERE id IN (8, 10)", .{p_multi}) },
        // INT96 as val is allowed.
        .{ .paths = &.{p_int96}, .sql = try std.fmt.allocPrint(a, "SELECT arg_max(g, h) AS mx, arg_min(g, h) AS mn FROM '{s}'", .{p_int96}) },
        // Unaliased SQL naming.
        .{ .paths = &.{p_multi}, .sql = try std.fmt.allocPrint(a, "SELECT arg_max(s, id), arg_min(s, id), max_by(s, id), min_by(s, id) FROM '{s}'", .{p_multi}) },
    };
    defer for (sql_cases) |sc| a.free(sc.sql);

    for (sql_cases) |sc| {
        const want = try Helpers.runTodaySql(a, io, sc.paths, sc.sql);
        defer a.free(want);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{
                .sql = sc.sql,
                .output = null,
                .workers = workers,
                .memory = null,
                .explain = false,
                .summary = false,
            });
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    // JOIN + arg_max (every g=1 row ties on b.val_i=7, so earliest id=0 wins at every worker count).
    {
        const join_sql = try std.fmt.allocPrint(a, "SELECT arg_max(a.id, b.val_i) AS mx FROM '{s}' a JOIN '{s}' b ON a.id = b.id WHERE a.g = 1", .{ p_multi, p_multi });
        defer a.free(join_sql);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{
                .sql = join_sql,
                .output = null,
                .workers = workers,
                .memory = null,
                .explain = false,
                .summary = false,
            });
            defer a.free(got);
            try std.testing.expectEqualStrings("{\"mx\":0}\n", got);
        }
    }

    // Check raw sign bits of arg_max/max/arg_min/min on (-0.0, +0.0) and (+0.0, -0.0) in one query.
    for ([_][]const u8{ "id IN (0, 1)", "id IN (2, 3)" }, [_]i64{ 0, 2 }) |where, want_id| {
        const sql = try std.fmt.allocPrint(a, "SELECT arg_max(id, v) AS amx, max(v) AS mx, arg_min(id, v) AS amn, min(v) AS mn FROM '{s}' WHERE {s}", .{ p_multi, where });
        defer a.free(sql);
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var q: spine.Query = undefined;
        var dg: zpq.core.diag.Diag = .{};
        try q.initSource(a, .{ .sql = sql }, null, .{ .workers = 3 }, &tr, &dg);
        defer q.deinit();
        const Capture = struct {
            amx: i64 = -1,
            amn: i64 = -1,
            mx: f64 = 0,
            mn: f64 = 0,
            rows: usize = 0,
            fn write(ctx: *anyopaque, offer: spine.contract.Offer) anyerror!void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                const tl = offer.tile;
                self.amx = tl.columns[0].data.int[0];
                self.mx = tl.columns[1].data.double[0];
                self.amn = tl.columns[2].data.int[0];
                self.mn = tl.columns[3].data.double[0];
                self.rows += tl.len;
            }
            fn commit(_: *anyopaque) anyerror!void {}
            fn abort(_: *anyopaque) void {}
        };
        var cap: Capture = .{};
        _ = try q.run(a, .{ .ctx = &cap, .mode = .resumable, .write = Capture.write, .commit = Capture.commit, .abort = Capture.abort });
        try std.testing.expectEqual(@as(usize, 1), cap.rows);
        try std.testing.expectEqual(want_id, cap.amx);
        try std.testing.expectEqual(want_id, cap.amn);
        try std.testing.expect(!std.math.signbit(cap.mx));
        try std.testing.expect(std.math.signbit(cap.mn));
    }

    // Flags (--aggregate) parity across 1, 3, 8 workers.
    const flag_cases = [_]spine.FlagQuery{
        .{ .inputs = &.{p_multi}, .aggregate = "arg_max(s, val_i), arg_min(s, val_i)" },
        .{ .inputs = &.{p_multi}, .group_by = "g", .aggregate = "max_by(id, val_i) AS mx, min_by(id, d9) AS mn" },
    };
    for (flag_cases) |fq| {
        const want = try Helpers.runTodayFlags(a, io, fq);
        defer a.free(want);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{
                .flags = fq,
                .output = null,
                .workers = workers,
                .memory = null,
                .explain = false,
                .summary = false,
            });
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    // Refusals match today's error tags.
    const bad = [_]struct { path: []const u8, expr: []const u8, err: anyerror }{
        .{ .path = p_multi, .expr = "arg_max(id)", .err = error.WrongArity },
        .{ .path = p_multi, .expr = "arg_max(DISTINCT id, val_i)", .err = error.DistinctNotSupported },
        .{ .path = p_multi, .expr = "arg_max(b, id)", .err = error.UnsupportedAggType },
        .{ .path = p_multi, .expr = "arg_max(id, b)", .err = error.UnsupportedAggType },
        .{ .path = p_multi, .expr = "arg_max(d9, id)", .err = error.UnsupportedAggType },
        .{ .path = p_multi, .expr = "arg_max(u64, id)", .err = error.UnsupportedAggType },
        .{ .path = p_multi, .expr = "arg_max(fl + fl, id)", .err = error.UnsupportedAggType },
        .{ .path = p_int96, .expr = "arg_min(h, g)", .err = error.TypeMismatch },
    };
    for (bad) |bc| {
        const sql = try std.fmt.allocPrint(a, "SELECT {s} AS x FROM '{s}'", .{ bc.expr, bc.path });
        defer a.free(sql);
        try std.testing.expectError(bc.err, Helpers.runSpineJsonl(a, io, .{
            .sql = sql,
            .output = null,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }));
    }
}

test "spine cli: copied chunks produce identical bytes across -j1/-j2/-j8, sharing off, LIST, and remote Azure" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const fixtures = [_]struct {
        path: []const u8,
        name: []const u8,
        expect_coalesced: bool,
        expect_bloom: bool,
        expect_index: bool,
    }{
        .{ .path = "ci/fixtures/parquet/bloom_keys.parquet", .name = "bloom_keys.parquet", .expect_coalesced = true, .expect_bloom = true, .expect_index = true },
        .{ .path = "ci/fixtures/parquet/list_int64.parquet", .name = "list_int64.parquet", .expect_coalesced = false, .expect_bloom = false, .expect_index = false },
        .{ .path = "ci/fixtures/parquet/writer_stats.parquet", .name = "writer_stats.parquet", .expect_coalesced = false, .expect_bloom = false, .expect_index = true },
    };

    var fake: zpq.io.fake_azure.FakeAzure = undefined;
    try fake.start(a);
    defer fake.deinit();
    const sas = "sv=2023-11-03&ss=b&srt=o&sp=r&se=2099-01-01T00:00:00Z&spr=https,http&sig=COPYTESTSIG";
    fake.expected_sas = sas;

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    defer a.free(ep);
    const remote_env_lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=exampleaccount" };
    const remote_env: std.process.Environ = .{ .block = .{ .slice = &remote_env_lines } };
    const noshare_env_lines = [_:null]?[*:0]const u8{"ZPQ_SHARE_BLOCKS=0"};
    const noshare_env: std.process.Environ = .{ .block = .{ .slice = &noshare_env_lines } };

    for (fixtures) |fx| {
        const src_bytes = std.Io.Dir.cwd().readFileAlloc(io, fx.path, a, .limited(16 << 20)) catch |err| {
            if (err == error.FileNotFound) continue;
            return err;
        };
        defer a.free(src_bytes);
        var src_meta = try zpq.core.parquet.metadata.open(a, src_bytes);
        defer src_meta.deinit(a);
        try fake.putBlob("ctr", fx.name, src_bytes, null);

        var baseline: []u8 = &.{};
        defer a.free(baseline);

        // Local copies at -j1, -j2, -j8 and with ZPQ_SHARE_BLOCKS=0 must all be byte-for-byte identical.
        const local_sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{fx.path});
        defer a.free(local_sql);
        const runs = [_]struct { workers: usize, env: std.process.Environ, sql: []const u8 }{
            .{ .workers = 1, .env = .empty, .sql = local_sql },
            .{ .workers = 2, .env = .empty, .sql = local_sql },
            .{ .workers = 8, .env = .empty, .sql = local_sql },
            .{ .workers = 4, .env = noshare_env, .sql = local_sql },
        };
        for (runs, 0..) |r, ri| {
            var transport: spine.Transport = .{ .gpa = a, .io = io, .env = r.env };
            defer transport.deinit();
            var diag: zpq.core.diag.Diag = .{};
            const out_name = try std.fmt.allocPrint(a, "out_{s}_{d}.parquet", .{ fx.name, ri });
            defer a.free(out_name);
            const out_path = try std.fs.path.join(a, &.{ dir_path, out_name });
            defer a.free(out_path);
            try run(a, io, .{
                .sql = r.sql,
                .output = out_path,
                .format = .parquet,
                .fsync = false,
                .workers = r.workers,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &transport, &diag);
            const got = try tmp.dir.readFileAlloc(io, out_name, a, .limited(16 << 20));
            if (ri == 0) {
                baseline = got;
            } else {
                defer a.free(got);
                try t.expectEqualSlices(u8, baseline, got);
            }
        }

        // Remote Azure copy (with external page indexes + Bloom fetched under pin) must match local byte-for-byte!
        {
            const remote_sql = try std.fmt.allocPrint(a, "SELECT * FROM 'az://ctr/{s}?{s}'", .{ fx.name, sas });
            defer a.free(remote_sql);
            var transport: spine.Transport = .{ .gpa = a, .io = io, .env = remote_env };
            defer transport.deinit();
            var diag: zpq.core.diag.Diag = .{};
            const out_name = try std.fmt.allocPrint(a, "out_remote_{s}", .{fx.name});
            defer a.free(out_name);
            const out_path = try std.fs.path.join(a, &.{ dir_path, out_name });
            defer a.free(out_path);
            try run(a, io, .{
                .sql = remote_sql,
                .output = out_path,
                .format = .parquet,
                .fsync = false,
                .workers = 4,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &transport, &diag);
            const remote_got = try tmp.dir.readFileAlloc(io, out_name, a, .limited(16 << 20));
            defer a.free(remote_got);
            try t.expectEqualSlices(u8, baseline, remote_got);
        }

        var dm = try zpq.core.parquet.metadata.open(a, baseline);
        defer dm.deinit(a);
        try t.expectEqual(src_meta.num_rows, dm.num_rows);
        try t.expectEqual(src_meta.schema.items.len, dm.schema.items.len);
        if (fx.expect_coalesced) try t.expectEqual(@as(usize, 1), dm.row_groups.items.len);
        if (fx.expect_bloom and src_meta.row_groups.items[0].columns.items[0].meta_data.?.bloom_filter_offset != null) {
            try t.expect(dm.row_groups.items[0].columns.items[0].meta_data.?.bloom_filter_offset != null);
        }
        if (fx.expect_index and src_meta.row_groups.items[0].columns.items[0].offset_index_offset != null) {
            try t.expect(dm.row_groups.items[0].columns.items[0].offset_index_offset != null);
        }
    }
}

test "spine cli: zero-byte range transfer with changed source returns InputChanged" {
    if (comptime zpq.test_skip.lacks(.linux)) return zpq.test_skip.skipNeeding(.linux, "copy_file_range");
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const in_path = try std.fs.path.join(a, &.{ dir_path, "in.bin" });
    defer a.free(in_path);
    const out_path = try std.fs.path.join(a, &.{ dir_path, "out.bin" });
    defer a.free(out_path);

    const payload: [8192]u8 = @splat(0x5a);
    try tmp.dir.writeFile(io, .{ .sub_path = "in.bin", .data = &payload });
    const in_fd = try zpq.local_fs.openRead(in_path);
    defer zpq.local_fs.close(in_fd);
    const out_fd = try zpq.local_fs.createFile(out_path);
    defer zpq.local_fs.close(out_fd);

    const st = try zpq.local_fs.fdStamp(in_fd);
    const want: spine.parquet.RawRowGroup.Stamp = .{
        .dev = st.dev,
        .ino = st.ino,
        .size = st.size,
        .mtime_sec = st.mtime_sec,
        .mtime_nsec = @intCast(st.mtime_nsec),
    };

    // Simulate the race: the pre-check sees the original stamp, then the source is truncated before
    // `copy_file_range` executes, so the transfer returns 0 (or Unsupported). Both must fail with InputChanged.
    const Race = struct {
        var dir: std.Io.Dir = undefined;
        var io_handle: std.Io = undefined;
        fn zeroAfterTruncate(_: zpq.local_fs.fd_t, _: u64, _: zpq.local_fs.fd_t, _: usize) zpq.local_fs.CopyRangeError!usize {
            dir.writeFile(io_handle, .{ .sub_path = "in.bin", .data = "" }) catch {};
            return 0;
        }
        fn unsupportedAfterTruncate(_: zpq.local_fs.fd_t, _: u64, _: zpq.local_fs.fd_t, _: usize) zpq.local_fs.CopyRangeError!usize {
            dir.writeFile(io_handle, .{ .sub_path = "in.bin", .data = "" }) catch {};
            return error.Unsupported;
        }
    };
    Race.dir = tmp.dir;
    Race.io_handle = io;

    var fd_target: spine.output_file.Target = .{ .fd = out_fd, .seekable = true, .share = true };
    try t.expectError(error.InputChanged, fd_target.copyRangeWith(in_fd, 0, payload.len, want, Race.zeroAfterTruncate));

    // Restore original size + capture fresh stamp and check the Unsupported 0-byte fallback too.
    try tmp.dir.writeFile(io, .{ .sub_path = "in.bin", .data = &payload });
    const st2 = try zpq.local_fs.fdStamp(in_fd);
    const want2: spine.parquet.RawRowGroup.Stamp = .{
        .dev = st2.dev,
        .ino = st2.ino,
        .size = st2.size,
        .mtime_sec = st2.mtime_sec,
        .mtime_nsec = @intCast(st2.mtime_nsec),
    };
    try t.expectError(error.InputChanged, fd_target.copyRangeWith(in_fd, 0, payload.len, want2, Race.unsupportedAfterTruncate));
}

test "spine cli: approx_count_distinct matches today's engine across types, INT32 vs BIGINT -1, workers, flags, and refusals" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const writeRg = struct {
        fn go(
            alloc: std.mem.Allocator,
            io_: std.Io,
            dir: std.Io.Dir,
            name: []const u8,
            schema: spine.contract.Schema,
            tiles: []const spine.contract.Tile,
            rg_rows: usize,
        ) !void {
            const ps = try spine.parquet.ParquetSink.init(alloc, schema, null);
            defer ps.deinit();
            ps.options.cuts.rows = rg_rows;
            const sink = ps.sink();
            for (tiles) |tl| try sink.write(sink.ctx, .{ .tile = tl });
            try sink.commit(sink.ctx);
            var f = try dir.createFile(io_, name, .{ .truncate = true });
            defer f.close(io_);
            try f.writeStreamingAll(io_, ps.committed);
        }
    }.go;

    const n = 5000;
    const words = (n + 63) / 64;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();

    const g_col = try aa.alloc(i64, n);
    const i8_col = try aa.alloc(i64, n);
    const i16_col = try aa.alloc(i64, n);
    const i32_neg = try aa.alloc(i64, n);
    const i64_neg = try aa.alloc(i64, n);
    const u8_col = try aa.alloc(i64, n);
    const u16_col = try aa.alloc(i64, n);
    const u32_col = try aa.alloc(i64, n);
    const u64_col = try aa.alloc(i128, n);
    const f32_col = try aa.alloc(f64, n);
    const f64_col = try aa.alloc(f64, n);
    const d9_col = try aa.alloc(i64, n);
    const d18_col = try aa.alloc(i64, n);
    const d38_col = try aa.alloc(i128, n);
    const dt_col = try aa.alloc(i64, n);
    const tms_col = try aa.alloc(i64, n);
    const tus_col = try aa.alloc(i64, n);
    const tns_col = try aa.alloc(i64, n);
    const b_col = try aa.alloc(bool, n);
    const s_col = try aa.alloc(spine.contract.Text, n);
    const bin_col = try aa.alloc(spine.contract.Text, n);
    const flba_col = try aa.alloc(spine.contract.Text, n);
    const flba_buf = try aa.alloc(u8, n * 4);
    const valid_some = try aa.alloc(u64, words);
    @memset(valid_some, ~@as(u64, 0));

    const nan = std.math.nan(f64);
    for (0..n) |i| {
        const ki: i64 = @intCast(i);
        g_col[i] = @intCast(i % 5);
        i8_col[i] = @rem(ki, 100) - 50;
        i16_col[i] = @rem(ki, 1000) - 500;
        i32_neg[i] = -1 - ki;
        i64_neg[i] = -1 - ki;
        u8_col[i] = @intCast(i % 256);
        u16_col[i] = @intCast(i % 2000);
        u32_col[i] = ki;
        u64_col[i] = @as(i128, std.math.maxInt(u64) - i);
        f32_col[i] = switch (i) {
            0 => -0.0,
            1 => 0.0,
            2 => nan,
            3 => -nan,
            else => @as(f64, @floatFromInt(i % 2000)) * 0.5,
        };
        f64_col[i] = switch (i) {
            0 => -0.0,
            1 => 0.0,
            2 => nan,
            3 => -nan,
            else => @as(f64, @floatFromInt(i % 2500)) * 0.25,
        };
        d9_col[i] = ki - 2500;
        d18_col[i] = ki * 1000 - 2_500_000;
        d38_col[i] = @as(i128, 123456789012345678901234567890) + @as(i128, ki) * 977;
        dt_col[i] = 18000 + @rem(ki, 1500);
        tms_col[i] = switch (i) {
            0 => std.math.maxInt(i64),
            1 => -std.math.maxInt(i64),
            else => 1_700_000_000_000 + ki * 1000,
        };
        tus_col[i] = 1_700_000_000_000_000 + ki * 1000;
        tns_col[i] = 1_700_000_000_000_000_000 + ki * 1000;
        b_col[i] = (i % 3) == 0;
        s_col[i] = try std.fmt.allocPrint(aa, "w{d}", .{i % 1800});
        bin_col[i] = try std.fmt.allocPrint(aa, "b\x00{d}", .{i % 1600});
        std.mem.writeInt(u32, flba_buf[i * 4 ..][0..4], @intCast(i % 1400), .little);
        flba_col[i] = flba_buf[i * 4 ..][0..4];
        if (i % 17 == 0) valid_some[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
    }

    const schema: spine.contract.Schema = &.{
        .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "i8", .meaning = spine.contract.Meaning.int8, .nullable = true },
        .{ .name = "i16", .meaning = spine.contract.Meaning.int16, .nullable = true },
        .{ .name = "i32_neg", .meaning = spine.contract.Meaning.int32, .nullable = true },
        .{ .name = "i64_neg", .meaning = spine.contract.Meaning.int64, .nullable = true },
        .{ .name = "u8", .meaning = spine.contract.Meaning.uint8, .nullable = true },
        .{ .name = "u16", .meaning = spine.contract.Meaning.uint16, .nullable = true },
        .{ .name = "u32", .meaning = spine.contract.Meaning.uint32, .nullable = true },
        .{ .name = "u64", .meaning = spine.contract.Meaning.uint64, .nullable = true },
        .{ .name = "f32", .meaning = spine.contract.Meaning.float32, .nullable = true },
        .{ .name = "f64", .meaning = spine.contract.Meaning.float64, .nullable = true },
        .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
        .{ .name = "d18", .meaning = .{ .decimal = .{ .precision = 18, .scale = 3 } }, .nullable = true },
        .{ .name = "d38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 6 } }, .nullable = true },
        .{ .name = "dt", .meaning = .date, .nullable = true },
        .{ .name = "tms", .meaning = .{ .timestamp = .{ .unit = .millis, .utc = true } }, .nullable = true },
        .{ .name = "tus", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } }, .nullable = true },
        .{ .name = "tns", .meaning = .{ .timestamp = .{ .unit = .nanos, .utc = true } }, .nullable = true },
        .{ .name = "b", .meaning = .boolean, .nullable = true },
        .{ .name = "s", .meaning = .text, .nullable = true },
        .{ .name = "bin", .meaning = spine.contract.Meaning.bytes, .nullable = true },
        .{ .name = "flba", .meaning = .{ .binary = .{ .fixed_len = 4 } }, .nullable = true },
    };
    try writeRg(a, io, tmp.dir, "hll_all.parquet", schema, &.{.{
        .len = n,
        .columns = &.{
            .{ .data = .{ .int = g_col } },
            .{ .valid = valid_some, .data = .{ .int = i8_col } },
            .{ .valid = valid_some, .data = .{ .int = i16_col } },
            .{ .data = .{ .int = i32_neg } },
            .{ .data = .{ .int = i64_neg } },
            .{ .valid = valid_some, .data = .{ .int = u8_col } },
            .{ .valid = valid_some, .data = .{ .int = u16_col } },
            .{ .valid = valid_some, .data = .{ .int = u32_col } },
            .{ .valid = valid_some, .data = .{ .wide = u64_col } },
            .{ .valid = valid_some, .data = .{ .double = f32_col } },
            .{ .valid = valid_some, .data = .{ .double = f64_col } },
            .{ .valid = valid_some, .data = .{ .int = d9_col } },
            .{ .valid = valid_some, .data = .{ .int = d18_col } },
            .{ .valid = valid_some, .data = .{ .wide = d38_col } },
            .{ .valid = valid_some, .data = .{ .int = dt_col } },
            .{ .data = .{ .int = tms_col } },
            .{ .valid = valid_some, .data = .{ .int = tus_col } },
            .{ .valid = valid_some, .data = .{ .int = tns_col } },
            .{ .valid = valid_some, .data = .{ .boolean = b_col } },
            .{ .valid = valid_some, .data = .{ .bytes = s_col } },
            .{ .valid = valid_some, .data = .{ .bytes = bin_col } },
            .{ .valid = valid_some, .data = .{ .bytes = flba_col } },
        },
    }}, 1000);

    // Overflowing TIMESTAMP(MS) fixture.
    try writeRg(a, io, tmp.dir, "ts_over.parquet", &.{
        .{ .name = "t", .meaning = .{ .timestamp = .{ .unit = .millis, .utc = true } }, .nullable = true },
    }, &.{.{
        .len = 2,
        .columns = &.{.{ .data = .{ .int = &.{ 5, std.math.maxInt(i64) / 1000 + 1 } } }},
    }}, 2);

    // TIME and UUID refusal fixture.
    const uuid_bytes = [_]u8{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 };
    try writeRg(a, io, tmp.dir, "odd_refuse.parquet", &.{
        .{ .name = "tm", .meaning = .{ .time = .{ .unit = .micros, .utc = false } }, .nullable = true },
        .{ .name = "uu", .meaning = .uuid, .nullable = true },
    }, &.{.{
        .len = 1,
        .columns = &.{
            .{ .data = .{ .int = &.{12345} } },
            .{ .data = .{ .bytes = &.{&uuid_bytes} } },
        },
    }}, 1);

    // Wide sum(i64) subquery fixture (group sums exceed i64, hashed as 128-bit HUGEINT).
    const w_n = 10000;
    const wg_col = try aa.alloc(i64, w_n);
    const wv_col = try aa.alloc(i64, w_n);
    for (0..w_n) |i| {
        const half: i64 = @intCast(i / 2);
        wg_col[i] = half;
        wv_col[i] = 5_000_000_000_000_000_000 + half;
    }
    try writeRg(a, io, tmp.dir, "wide_subq.parquet", &.{
        .{ .name = "g", .meaning = spine.contract.Meaning.int64, .nullable = false },
        .{ .name = "v", .meaning = spine.contract.Meaning.int64, .nullable = false },
    }, &.{.{
        .len = w_n,
        .columns = &.{
            .{ .data = .{ .int = wg_col } },
            .{ .data = .{ .int = wv_col } },
        },
    }}, 2500);

    const p_all = try std.fmt.allocPrint(a, "{s}/hll_all.parquet", .{dir_path});
    defer a.free(p_all);
    const p_over = try std.fmt.allocPrint(a, "{s}/ts_over.parquet", .{dir_path});
    defer a.free(p_over);
    const p_odd = try std.fmt.allocPrint(a, "{s}/odd_refuse.parquet", .{dir_path});
    defer a.free(p_odd);
    const p_wide = try std.fmt.allocPrint(a, "{s}/wide_subq.parquet", .{dir_path});
    defer a.free(p_wide);
    const p_int96 = "ci/fixtures/parquet/mixed_int96.parquet";
    const p_hms = "ci/fixtures/parquet/sql_hll_ms.parquet";
    const p_iv = "ci/fixtures/parquet/format_interval.parquet";

    const Helpers = struct {
        fn runSpineJsonl(alloc: std.mem.Allocator, io_: std.Io, opts: Options) ![]u8 {
            var tr: spine.Transport = .{ .gpa = alloc, .io = io_, .env = .empty };
            defer tr.deinit();
            var q: spine.Query = undefined;
            var dg: zpq.core.diag.Diag = .{};
            if (opts.sql) |sql| {
                try q.initSource(alloc, .{ .sql = sql }, opts.limit, .{ .workers = opts.workers }, &tr, &dg);
            } else {
                try q.initSource(alloc, .{ .flags = opts.flags.? }, opts.limit, .{ .workers = opts.workers }, &tr, &dg);
            }
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = spine.jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return aw.toOwnedSlice();
        }

        fn runTodaySql(alloc: std.mem.Allocator, io_: std.Io, paths: []const []const u8, sql: []const u8) ![]u8 {
            var arena_ = std.heap.ArenaAllocator.init(alloc);
            defer arena_.deinit();
            const aa_ = arena_.allocator();
            const pq = try zpq.core.expr.sql_parser.parseSqlPlan(aa_, sql);
            defer pq.deinit(aa_);
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = alloc, .env = .empty, .io = io_ };
            var res = try zpq.engine.runQuery(ctx, .{
                .inputs = paths,
                .plan_source = try zpq.engine.meaning_plan.sqlSource(aa_, pq.syntax.?, pq.result_order),
                .select_cols = pq.select_cols,
                .text_output = .{ .format = .jsonl, .sink = &aw.writer },
                .parallelism = 1,
                .diag = &dg,
            });
            res.deinit(alloc);
            return aw.toOwnedSlice();
        }

        fn runTodayFlags(alloc: std.mem.Allocator, io_: std.Io, fq: spine.FlagQuery) ![]u8 {
            var arena_ = std.heap.ArenaAllocator.init(alloc);
            defer arena_.deinit();
            const aa_ = arena_.allocator();
            const parsed = try aa_.create(zpq.core.meaning.ParsedQuery);
            parsed.* = try zpq.core.meaning.ParsedQuery.parseFlags(aa_, .{
                .aggregate = fq.aggregate,
                .group_by = fq.group_by,
                .filter = fq.filter,
                .column_order = fq.column_order,
                .rules = zpq.core.meaning.Rules.flags,
            });
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = alloc, .env = .empty, .io = io_ };
            var res = try zpq.engine.runQuery(ctx, .{
                .inputs = fq.inputs,
                .plan_source = zpq.engine.meaning_plan.source(parsed),
                .text_output = .{ .format = .jsonl, .sink = &aw.writer },
                .parallelism = 1,
                .diag = &dg,
            });
            res.deinit(alloc);
            return aw.toOwnedSlice();
        }
    };

    // Lead's required check: INT32 -1..-5000 and BIGINT -1..-5000 in ONE query diverge (4851 vs 5033) and match today.
    {
        const sql = try std.fmt.allocPrint(a, "SELECT approx_count_distinct(i32_neg) AS n32, approx_count_distinct(i64_neg) AS n64 FROM '{s}'", .{p_all});
        defer a.free(sql);
        const want = try Helpers.runTodaySql(a, io, &.{p_all}, sql);
        defer a.free(want);
        try std.testing.expectEqualStrings("{\"n32\":4851,\"n64\":5033}\n", want);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{ .sql = sql, .output = null, .workers = workers, .memory = null, .explain = false, .summary = false });
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    const sql_cases = [_]struct { paths: []const []const u8, sql: []u8 }{
        .{ .paths = &.{p_all}, .sql = try std.fmt.allocPrint(a, "SELECT approx_count_distinct(i8) AS n8, approx_count_distinct(i16) AS n16, approx_count_distinct(u8) AS nu8, approx_count_distinct(u16) AS nu16, approx_count_distinct(u32) AS nu32, approx_count_distinct(u64) AS nu64 FROM '{s}'", .{p_all}) },
        .{ .paths = &.{p_all}, .sql = try std.fmt.allocPrint(a, "SELECT approx_count_distinct(f32) AS nf32, approx_count_distinct(f64) AS nf64, approx_count_distinct(d9) AS nd9, approx_count_distinct(d18) AS nd18, approx_count_distinct(d38) AS nd38 FROM '{s}'", .{p_all}) },
        .{ .paths = &.{p_all}, .sql = try std.fmt.allocPrint(a, "SELECT approx_count_distinct(dt) AS ndt, approx_count_distinct(tms) AS ntms, approx_count_distinct(tus) AS ntus, approx_count_distinct(tns) AS ntns, approx_count_distinct(b) AS nb, approx_count_distinct(s) AS ns, approx_count_distinct(bin) AS nbin, approx_count_distinct(flba) AS nflba FROM '{s}'", .{p_all}) },
        // Empty, all-NULL, FILTER, GROUP BY, HAVING, ORDER BY, and post-agg arithmetic.
        .{ .paths = &.{p_all}, .sql = try std.fmt.allocPrint(a, "SELECT approx_count_distinct(s) AS e, approx_count_distinct(i32_neg) FILTER (WHERE g < 2) AS f, approx_count_distinct(i64_neg) FILTER (WHERE g = 9) AS nf FROM '{s}'", .{p_all}) },
        .{ .paths = &.{p_all}, .sql = try std.fmt.allocPrint(a, "SELECT approx_count_distinct(s) AS a FROM '{s}' WHERE g < 0", .{p_all}) },
        .{ .paths = &.{p_all}, .sql = try std.fmt.allocPrint(a, "SELECT g, approx_count_distinct(i32_neg) AS n32, approx_count_distinct(i64_neg) + 1 AS n64p, approx_count_distinct(s) AS ns FROM '{s}' GROUP BY g HAVING approx_count_distinct(i32_neg) > 100 ORDER BY n32 DESC, g", .{p_all}) },
        // Existing fixtures for INT96 and TIMESTAMP(MS).
        .{ .paths = &.{p_int96}, .sql = try std.fmt.allocPrint(a, "SELECT approx_count_distinct(h) AS nh FROM '{s}'", .{p_int96}) },
        .{ .paths = &.{p_hms}, .sql = try std.fmt.allocPrint(a, "SELECT g, approx_count_distinct(t) AS a, approx_count_distinct(tz) AS b FROM '{s}' GROUP BY g ORDER BY g", .{p_hms}) },
    };
    defer for (sql_cases) |sc| a.free(sc.sql);

    for (sql_cases) |sc| {
        const want = try Helpers.runTodaySql(a, io, sc.paths, sc.sql);
        defer a.free(want);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{ .sql = sc.sql, .output = null, .workers = workers, .memory = null, .explain = false, .summary = false });
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    // Subquery `sum(i64)` exceeding i64 hashes as 128-bit HUGEINT, matching DuckDB 2.0.1 (`5048`).
    {
        const sql = try std.fmt.allocPrint(a, "SELECT approx_count_distinct(s) AS n FROM (SELECT g, sum(v) AS s FROM '{s}' GROUP BY g)", .{p_wide});
        defer a.free(sql);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{ .sql = sql, .output = null, .workers = workers, .memory = null, .explain = false, .summary = false });
            defer a.free(got);
            try std.testing.expectEqualStrings("{\"n\":5048}\n", got);
        }
    }

    // Flags (--aggregate) parity across 1, 3, 8 workers.
    const flag_cases = [_]spine.FlagQuery{
        .{ .inputs = &.{p_all}, .aggregate = "approx_count_distinct(i32_neg), approx_count_distinct(i64_neg) AS n64" },
        .{ .inputs = &.{p_all}, .group_by = "g", .aggregate = "approx_count_distinct(s) AS ns" },
    };
    for (flag_cases) |fq| {
        const want = try Helpers.runTodayFlags(a, io, fq);
        defer a.free(want);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{ .flags = fq, .output = null, .workers = workers, .memory = null, .explain = false, .summary = false });
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    // Refusals and runtime overflow match today's error tags.
    const bad = [_]struct { path: []const u8, expr: []const u8, err: anyerror }{
        .{ .path = p_all, .expr = "approx_count_distinct(*)", .err = error.StarOnlyValidInCount },
        .{ .path = p_all, .expr = "approx_count_distinct(DISTINCT i32_neg)", .err = error.DistinctNotSupported },
        .{ .path = p_all, .expr = "approx_count_distinct(i32_neg + 1)", .err = error.UnsupportedAggType },
        .{ .path = p_all, .expr = "approx_count_distinct(1)", .err = error.UnsupportedAggType },
        .{ .path = p_odd, .expr = "approx_count_distinct(tm)", .err = error.UnsupportedAggType },
        .{ .path = p_odd, .expr = "approx_count_distinct(uu)", .err = error.UnsupportedAggType },
        .{ .path = p_iv, .expr = "approx_count_distinct(v)", .err = error.TypeMismatch },
        .{ .path = p_over, .expr = "approx_count_distinct(t)", .err = error.ConversionOutOfRange },
    };
    for (bad) |bc| {
        const sql = try std.fmt.allocPrint(a, "SELECT {s} AS x FROM '{s}'", .{ bc.expr, bc.path });
        defer a.free(sql);
        try std.testing.expectError(bc.err, Helpers.runSpineJsonl(a, io, .{ .sql = sql, .output = null, .workers = 1, .memory = null, .explain = false, .summary = false }));
    }
}

test "spine cli: median and quantile_cont match today's engine across types, multiple q, workers, flags, and refusals" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const writeRg = struct {
        fn go(
            alloc: std.mem.Allocator,
            io_: std.Io,
            dir: std.Io.Dir,
            name: []const u8,
            schema: spine.contract.Schema,
            tiles: []const spine.contract.Tile,
            rg_rows: usize,
        ) !void {
            const ps = try spine.parquet.ParquetSink.init(alloc, schema, null);
            defer ps.deinit();
            ps.options.cuts.rows = rg_rows;
            const sink = ps.sink();
            for (tiles) |tl| try sink.write(sink.ctx, .{ .tile = tl });
            try sink.commit(sink.ctx);
            var f = try dir.createFile(io_, name, .{ .truncate = true });
            defer f.close(io_);
            try f.writeStreamingAll(io_, ps.committed);
        }
    }.go;

    const n = 200;
    const words = (n + 63) / 64;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();

    const g_col = try aa.alloc(i64, n);
    const sm_col = try aa.alloc(i64, n);
    const id_col = try aa.alloc(i64, n);
    const big_col = try aa.alloc(i64, n);
    const ub_col = try aa.alloc(i128, n);
    const v_col = try aa.alloc(f64, n);
    const fl_col = try aa.alloc(f64, n);
    const d9_col = try aa.alloc(i64, n);
    const dt_col = try aa.alloc(i64, n);
    const b_col = try aa.alloc(bool, n);
    const s_col = try aa.alloc(spine.contract.Text, n);
    const valid_some = try aa.alloc(u64, words);
    @memset(valid_some, ~@as(u64, 0));

    const nan = std.math.nan(f64);
    const inf = std.math.inf(f64);
    for (0..n) |i| {
        const ki: i64 = @intCast(i);
        g_col[i] = @intCast(i % 6); // g=0..4 regular, g=5 special
        id_col[i] = ki;
        sm_col[i] = @rem(ki * 7919, 1001) - 500;
        big_col[i] = 1_000_000_000_000 + @rem(ki * 104729, 100003);
        ub_col[i] = @as(i128, 9223372036854775808) + @as(i128, @mod(ki * 37, 500));
        v_col[i] = switch (i) {
            5 => nan,
            11 => inf,
            17 => -inf,
            23 => -0.0,
            29 => 0.0,
            else => @as(f64, @floatFromInt(i % 41)) * 0.5 - 10.0,
        };
        fl_col[i] = @as(f64, @floatFromInt(i % 19));
        d9_col[i] = ki - 100;
        dt_col[i] = 19000 + ki;
        b_col[i] = (i % 2) == 0;
        s_col[i] = try std.fmt.allocPrint(aa, "s{d}", .{i % 7});
        if (i % 13 == 0) valid_some[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
    }

    const schema: spine.contract.Schema = &.{
        .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "id", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "sm", .meaning = spine.contract.Meaning.int16, .nullable = true },
        .{ .name = "big", .meaning = spine.contract.Meaning.int64, .nullable = true },
        .{ .name = "ub", .meaning = spine.contract.Meaning.uint64, .nullable = true },
        .{ .name = "v", .meaning = spine.contract.Meaning.float64, .nullable = true },
        .{ .name = "fl", .meaning = spine.contract.Meaning.float32, .nullable = true },
        .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
        .{ .name = "dt", .meaning = .date, .nullable = true },
        .{ .name = "b", .meaning = .boolean, .nullable = true },
        .{ .name = "s", .meaning = .text, .nullable = true },
    };
    try writeRg(a, io, tmp.dir, "quant.parquet", schema, &.{.{
        .len = n,
        .columns = &.{
            .{ .data = .{ .int = g_col } },
            .{ .data = .{ .int = id_col } },
            .{ .valid = valid_some, .data = .{ .int = sm_col } },
            .{ .valid = valid_some, .data = .{ .int = big_col } },
            .{ .valid = valid_some, .data = .{ .wide = ub_col } },
            .{ .valid = valid_some, .data = .{ .double = v_col } },
            .{ .data = .{ .double = fl_col } },
            .{ .data = .{ .int = d9_col } },
            .{ .data = .{ .int = dt_col } },
            .{ .data = .{ .boolean = b_col } },
            .{ .data = .{ .bytes = s_col } },
        },
    }}, 50);

    const p_q = try std.fmt.allocPrint(a, "{s}/quant.parquet", .{dir_path});
    defer a.free(p_q);
    const p_int96 = "ci/fixtures/parquet/mixed_int96.parquet";
    const p_iv = "ci/fixtures/parquet/format_interval.parquet";

    const Helpers = struct {
        fn runSpineJsonl(alloc: std.mem.Allocator, io_: std.Io, opts: Options) ![]u8 {
            var tr: spine.Transport = .{ .gpa = alloc, .io = io_, .env = .empty };
            defer tr.deinit();
            var q: spine.Query = undefined;
            var dg: zpq.core.diag.Diag = .{};
            if (opts.sql) |sql| {
                try q.initSource(alloc, .{ .sql = sql }, opts.limit, .{ .workers = opts.workers }, &tr, &dg);
            } else {
                try q.initSource(alloc, .{ .flags = opts.flags.? }, opts.limit, .{ .workers = opts.workers }, &tr, &dg);
            }
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = spine.jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return aw.toOwnedSlice();
        }

        fn runTodaySql(alloc: std.mem.Allocator, io_: std.Io, paths: []const []const u8, sql: []const u8) ![]u8 {
            var arena_ = std.heap.ArenaAllocator.init(alloc);
            defer arena_.deinit();
            const aa_ = arena_.allocator();
            const pq = try zpq.core.expr.sql_parser.parseSqlPlan(aa_, sql);
            defer pq.deinit(aa_);
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = alloc, .env = .empty, .io = io_ };
            var res = try zpq.engine.runQuery(ctx, .{
                .inputs = paths,
                .plan_source = try zpq.engine.meaning_plan.sqlSource(aa_, pq.syntax.?, pq.result_order),
                .select_cols = pq.select_cols,
                .text_output = .{ .format = .jsonl, .sink = &aw.writer },
                .parallelism = 1,
                .diag = &dg,
            });
            res.deinit(alloc);
            return aw.toOwnedSlice();
        }

        fn runTodayFlags(alloc: std.mem.Allocator, io_: std.Io, fq: spine.FlagQuery) ![]u8 {
            var arena_ = std.heap.ArenaAllocator.init(alloc);
            defer arena_.deinit();
            const aa_ = arena_.allocator();
            const parsed = try aa_.create(zpq.core.meaning.ParsedQuery);
            parsed.* = try zpq.core.meaning.ParsedQuery.parseFlags(aa_, .{
                .aggregate = fq.aggregate,
                .group_by = fq.group_by,
                .filter = fq.filter,
                .column_order = fq.column_order,
                .rules = zpq.core.meaning.Rules.flags,
            });
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = alloc, .env = .empty, .io = io_ };
            var res = try zpq.engine.runQuery(ctx, .{
                .inputs = fq.inputs,
                .plan_source = zpq.engine.meaning_plan.source(parsed),
                .text_output = .{ .format = .jsonl, .sink = &aw.writer },
                .parallelism = 1,
                .diag = &dg,
            });
            res.deinit(alloc);
            return aw.toOwnedSlice();
        }
    };

    const sql_cases = [_][]u8{
        try std.fmt.allocPrint(a, "SELECT median(id) AS m, quantile_cont(id, 0) AS q0, quantile_cont(id, 0.25) AS q25, quantile_cont(id, 0.5) AS q50, quantile_cont(id, 0.75) AS q75, quantile_cont(id, 1) AS q1, quantile_cont(id, 0.3333) AS q33 FROM '{s}'", .{p_q}),
        try std.fmt.allocPrint(a, "SELECT median(sm) AS msm, median(big) AS mbig, median(ub) AS mub, median(v) AS mv, median(sm + 1) AS me FROM '{s}' WHERE g < 5", .{p_q}),
        try std.fmt.allocPrint(a, "SELECT median(sm) FILTER (WHERE g < 2) AS f, median(sm) FILTER (WHERE id < 0) AS e FROM '{s}'", .{p_q}),
        try std.fmt.allocPrint(a, "SELECT median(sm) AS e FROM '{s}' WHERE id < 0", .{p_q}),
        // Of a zero and a negative zero in the middle today's engine takes either. The sum has no sign then.
        try std.fmt.allocPrint(a, "SELECT g, median(sm) AS m, quantile_cont(sm, 0.9) AS p90, median(v) + 0.0 AS mv FROM '{s}' GROUP BY g HAVING median(sm) > -200 ORDER BY m DESC, g", .{p_q}),
        try std.fmt.allocPrint(a, "SELECT g, median(sm) * 2 + 1 AS x FROM '{s}' GROUP BY g ORDER BY g", .{p_q}),
    };
    defer for (sql_cases) |sql| a.free(sql);

    for (sql_cases) |sql| {
        const want = try Helpers.runTodaySql(a, io, &.{p_q}, sql);
        defer a.free(want);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{ .sql = sql, .output = null, .workers = workers, .memory = null, .explain = false, .summary = false });
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    // Group 5 mixes -0.0 and +0.0: today's unstable pdq zero sign depends on input order, while spine orders -0.0 < +0.0 deterministically.
    const mixed_zero_sql = try std.fmt.allocPrint(a, "SELECT median(v) AS mn, quantile_cont(v, 0.99) AS p99 FROM '{s}' WHERE g = 5", .{p_q});
    defer a.free(mixed_zero_sql);
    for ([_]usize{ 1, 3, 8 }) |workers| {
        const got = try Helpers.runSpineJsonl(a, io, .{ .sql = mixed_zero_sql, .output = null, .workers = workers, .memory = null, .explain = false, .summary = false });
        defer a.free(got);
        try std.testing.expectEqualStrings("{\"mn\":-0,\"p99\":\"NaN\"}\n", got);
    }

    const flag_cases = [_]spine.FlagQuery{
        .{ .inputs = &.{p_q}, .aggregate = "median(sm), quantile_cont(sm, 0.25) AS q25" },
        .{ .inputs = &.{p_q}, .group_by = "g", .aggregate = "median(id) AS m" },
    };
    for (flag_cases) |fq| {
        const want = try Helpers.runTodayFlags(a, io, fq);
        defer a.free(want);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{ .flags = fq, .output = null, .workers = workers, .memory = null, .explain = false, .summary = false });
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    const bad = [_]struct { path: []const u8, expr: []const u8, err: anyerror }{
        .{ .path = p_q, .expr = "median(*)", .err = error.StarOnlyValidInCount },
        .{ .path = p_q, .expr = "quantile_cont(sm, -0.25)", .err = error.UnsupportedAggType },
        .{ .path = p_q, .expr = "quantile_cont(sm, 1.5)", .err = error.UnsupportedAggType },
        .{ .path = p_q, .expr = "quantile_cont(sm, id)", .err = error.UnsupportedAggType },
        .{ .path = p_q, .expr = "quantile_cont(sm, 'a')", .err = error.UnsupportedAggType },
        .{ .path = p_q, .expr = "median(fl)", .err = error.UnsupportedAggType },
        .{ .path = p_q, .expr = "median(d9)", .err = error.UnsupportedAggType },
        .{ .path = p_q, .expr = "median(dt)", .err = error.UnsupportedAggType },
        .{ .path = p_q, .expr = "median(b)", .err = error.UnsupportedAggType },
        .{ .path = p_q, .expr = "median(s)", .err = error.UnsupportedAggType },
        .{ .path = p_q, .expr = "median(DISTINCT sm)", .err = error.DistinctNotSupported },
        .{ .path = p_int96, .expr = "median(h)", .err = error.TypeMismatch },
        .{ .path = p_iv, .expr = "quantile_cont(v, 0.5)", .err = error.TypeMismatch },
    };
    for (bad) |bc| {
        const sql = try std.fmt.allocPrint(a, "SELECT {s} AS x FROM '{s}'", .{ bc.expr, bc.path });
        defer a.free(sql);
        try std.testing.expectError(bc.err, Helpers.runSpineJsonl(a, io, .{ .sql = sql, .output = null, .workers = 1, .memory = null, .explain = false, .summary = false }));
    }
}

test "spine cli: string_agg matches today across row groups, files, joins, empty strings, separators, tight memory, flags, and refusals" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const writeRg = struct {
        fn go(
            alloc: std.mem.Allocator,
            io_: std.Io,
            dir: std.Io.Dir,
            name: []const u8,
            schema: spine.contract.Schema,
            tiles: []const spine.contract.Tile,
            rg_rows: usize,
        ) !void {
            const ps = try spine.parquet.ParquetSink.init(alloc, schema, null);
            defer ps.deinit();
            ps.options.cuts.rows = rg_rows;
            const sink = ps.sink();
            for (tiles) |tl| try sink.write(sink.ctx, .{ .tile = tl });
            try sink.commit(sink.ctx);
            var f = try dir.createFile(io_, name, .{ .truncate = true });
            defer f.close(io_);
            try f.writeStreamingAll(io_, ps.committed);
        }
    }.go;

    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();

    const n = 120;
    const half = n / 2;
    const g_col = try aa.alloc(i64, n);
    const id_col = try aa.alloc(i64, n);
    const s_col = try aa.alloc(spine.contract.Text, n);
    const gs_col = try aa.alloc(spine.contract.Text, n);
    const bin_col = try aa.alloc(spine.contract.Text, n);
    var valid_s1 = [_]u64{~@as(u64, 0)};
    var valid_s2 = [_]u64{~@as(u64, 0)};
    var valid_gs1 = [_]u64{~@as(u64, 0)};
    var valid_gs2 = [_]u64{~@as(u64, 0)};

    for (0..n) |i| {
        const ki: i64 = @intCast(i);
        g_col[i] = @intCast(i % 4);
        id_col[i] = ki;
        s_col[i] = if (i % 7 == 0) "" else try std.fmt.allocPrint(aa, "w{d}", .{i});
        gs_col[i] = try std.fmt.allocPrint(aa, "k{d}", .{i % 3});
        bin_col[i] = try std.fmt.allocPrint(aa, "\x01{d}", .{i % 5});
        if (i % 9 == 0) {
            if (i < half) valid_s1[0] &= ~(@as(u64, 1) << @intCast(i)) else valid_s2[0] &= ~(@as(u64, 1) << @intCast(i - half));
        }
        if (i % 11 == 0) {
            if (i < half) valid_gs1[0] &= ~(@as(u64, 1) << @intCast(i)) else valid_gs2[0] &= ~(@as(u64, 1) << @intCast(i - half));
        }
    }

    const sa_schema: spine.contract.Schema = &.{
        .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "id", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "s", .meaning = .text, .nullable = true },
        .{ .name = "gs", .meaning = .text, .nullable = true },
        .{ .name = "bin", .meaning = spine.contract.Meaning.bytes, .nullable = true },
    };
    try writeRg(a, io, tmp.dir, "sa1.parquet", sa_schema, &.{.{
        .len = half,
        .columns = &.{
            .{ .data = .{ .int = g_col[0..half] } },
            .{ .data = .{ .int = id_col[0..half] } },
            .{ .valid = &valid_s1, .data = .{ .bytes = s_col[0..half] } },
            .{ .valid = &valid_gs1, .data = .{ .bytes = gs_col[0..half] } },
            .{ .data = .{ .bytes = bin_col[0..half] } },
        },
    }}, 20);
    try writeRg(a, io, tmp.dir, "sa2.parquet", sa_schema, &.{.{
        .len = half,
        .columns = &.{
            .{ .data = .{ .int = g_col[half..n] } },
            .{ .data = .{ .int = id_col[half..n] } },
            .{ .valid = &valid_s2, .data = .{ .bytes = s_col[half..n] } },
            .{ .valid = &valid_gs2, .data = .{ .bytes = gs_col[half..n] } },
            .{ .data = .{ .bytes = bin_col[half..n] } },
        },
    }}, 20);

    // Small join table (3 rows matching id=1,2,3).
    const r_ids = [_]i64{ 1, 2, 3 };
    const r_tags = [_]spine.contract.Text{ "t1", "t2", "t3" };
    try writeRg(a, io, tmp.dir, "sa_r.parquet", &.{
        .{ .name = "id", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "tag", .meaning = .text, .nullable = false },
    }, &.{.{
        .len = 3,
        .columns = &.{
            .{ .data = .{ .int = &r_ids } },
            .{ .data = .{ .bytes = &r_tags } },
        },
    }}, 10);

    // Long strings table (> 600 KiB total) to prove text memory is charged to `--max-memory`.
    const ln = 64;
    const lg_col = try aa.alloc(i64, ln);
    const ls_col = try aa.alloc(spine.contract.Text, ln);
    const big_txt = try aa.alloc(u8, 10 * 1024);
    @memset(big_txt, 'x');
    for (0..ln) |i| {
        lg_col[i] = @intCast(i % 2);
        ls_col[i] = big_txt;
    }
    try writeRg(a, io, tmp.dir, "sa_long.parquet", &.{
        .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "s", .meaning = .text, .nullable = false },
    }, &.{.{
        .len = ln,
        .columns = &.{
            .{ .data = .{ .int = lg_col } },
            .{ .data = .{ .bytes = ls_col } },
        },
    }}, 16);

    const p_sa1 = try std.fmt.allocPrint(a, "{s}/sa1.parquet", .{dir_path});
    defer a.free(p_sa1);
    const p_sa2 = try std.fmt.allocPrint(a, "{s}/sa2.parquet", .{dir_path});
    defer a.free(p_sa2);
    const p_r = try std.fmt.allocPrint(a, "{s}/sa_r.parquet", .{dir_path});
    defer a.free(p_r);
    const p_long = try std.fmt.allocPrint(a, "{s}/sa_long.parquet", .{dir_path});
    defer a.free(p_long);
    const p_int96 = "ci/fixtures/parquet/mixed_int96.parquet";
    const p_iv = "ci/fixtures/parquet/format_interval.parquet";

    const Helpers = struct {
        fn runSpineJsonl(alloc: std.mem.Allocator, io_: std.Io, opts: Options) ![]u8 {
            var tr: spine.Transport = .{ .gpa = alloc, .io = io_, .env = .empty };
            defer tr.deinit();
            var q: spine.Query = undefined;
            var dg: zpq.core.diag.Diag = .{};
            if (opts.sql) |sql| {
                try q.initSource(alloc, .{ .sql = sql }, opts.limit, .{ .workers = opts.workers, .memory = opts.memory }, &tr, &dg);
            } else {
                try q.initSource(alloc, .{ .flags = opts.flags.? }, opts.limit, .{ .workers = opts.workers, .memory = opts.memory }, &tr, &dg);
            }
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = spine.jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return aw.toOwnedSlice();
        }

        fn runTodaySql(alloc: std.mem.Allocator, io_: std.Io, paths: []const []const u8, sql: []const u8) ![]u8 {
            var arena_ = std.heap.ArenaAllocator.init(alloc);
            defer arena_.deinit();
            const aa_ = arena_.allocator();
            const pq = try zpq.core.expr.sql_parser.parseSqlPlan(aa_, sql);
            defer pq.deinit(aa_);
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = alloc, .env = .empty, .io = io_ };
            var res = try zpq.engine.runQuery(ctx, .{
                .inputs = paths,
                .plan_source = try zpq.engine.meaning_plan.sqlSource(aa_, pq.syntax.?, pq.result_order),
                .select_cols = pq.select_cols,
                .text_output = .{ .format = .jsonl, .sink = &aw.writer },
                .parallelism = 1,
                .diag = &dg,
            });
            res.deinit(alloc);
            return aw.toOwnedSlice();
        }

        fn runTodayFlags(alloc: std.mem.Allocator, io_: std.Io, fq: spine.FlagQuery) ![]u8 {
            var arena_ = std.heap.ArenaAllocator.init(alloc);
            defer arena_.deinit();
            const aa_ = arena_.allocator();
            const parsed = try aa_.create(zpq.core.meaning.ParsedQuery);
            parsed.* = try zpq.core.meaning.ParsedQuery.parseFlags(aa_, .{
                .aggregate = fq.aggregate,
                .group_by = fq.group_by,
                .filter = fq.filter,
                .column_order = fq.column_order,
                .rules = zpq.core.meaning.Rules.flags,
            });
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = alloc, .env = .empty, .io = io_ };
            var res = try zpq.engine.runQuery(ctx, .{
                .inputs = fq.inputs,
                .plan_source = zpq.engine.meaning_plan.source(parsed),
                .text_output = .{ .format = .jsonl, .sink = &aw.writer },
                .parallelism = 1,
                .diag = &dg,
            });
            res.deinit(alloc);
            return aw.toOwnedSlice();
        }
    };

    const sql_cases = [_][]u8{
        try std.fmt.allocPrint(a, "SELECT string_agg(s) AS dflt, string_agg(s, '|') AS p, group_concat(s, '') AS e, listagg(s, '''') AS q FROM '{s}'", .{p_sa1}),
        try std.fmt.allocPrint(a, "SELECT string_agg(s, '|') FILTER (WHERE g < 2) AS f, string_agg(s, '|') FILTER (WHERE id < 0) AS empty FROM '{s}'", .{p_sa1}),
        try std.fmt.allocPrint(a, "SELECT string_agg(upper(s), '+') AS u FROM '{s}' WHERE id < 25", .{p_sa1}),
        try std.fmt.allocPrint(a, "SELECT g, string_agg(s, '|') AS p, string_agg(s, '') AS e, count(s) AS c FROM '{s}' GROUP BY g HAVING count(*) > 2 ORDER BY g", .{p_sa1}),
        try std.fmt.allocPrint(a, "SELECT gs, string_agg(s, ';') AS x FROM '{s}' GROUP BY gs ORDER BY gs NULLS FIRST", .{p_sa1}),
        try std.fmt.allocPrint(a, "SELECT string_agg(s, ',') AS empty FROM '{s}' WHERE id < 0", .{p_sa1}),
    };
    defer for (sql_cases) |sql| a.free(sql);

    for (sql_cases) |sql| {
        const want = try Helpers.runTodaySql(a, io, &.{p_sa1}, sql);
        defer a.free(want);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{ .sql = sql, .output = null, .workers = workers, .memory = null, .explain = false, .summary = false });
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    // Multi-file flags preserve input order across files and workers.
    const flag_cases = [_]spine.FlagQuery{
        .{ .inputs = &.{ p_sa1, p_sa2 }, .aggregate = "string_agg(s, '|') AS x" },
        .{ .inputs = &.{ p_sa1, p_sa2 }, .group_by = "g", .aggregate = "string_agg(s, ';') AS x" },
    };
    for (flag_cases) |fq| {
        const want = try Helpers.runTodayFlags(a, io, fq);
        defer a.free(want);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{ .flags = fq, .output = null, .workers = workers, .memory = null, .explain = false, .summary = false });
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    // JOIN with string_agg (today's runTodaySql rejects JOIN): verify exact order across workers.
    {
        const jsql = try std.fmt.allocPrint(a, "SELECT string_agg(r.tag || ':' || l.s, '|') AS x FROM '{s}' l JOIN '{s}' r ON l.id = r.id", .{ p_sa1, p_r });
        defer a.free(jsql);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{ .sql = jsql, .output = null, .workers = workers, .memory = null, .explain = false, .summary = false });
            defer a.free(got);
            try std.testing.expectEqualStrings("{\"x\":\"t1:w1|t2:w2|t3:w3\"}\n", got);
        }
    }

    // Unannotated binary Parquet output (`-o`).
    {
        const bsql = try std.fmt.allocPrint(a, "SELECT g, string_agg(bin, ',') AS b FROM '{s}' WHERE id < 8 GROUP BY g ORDER BY g", .{p_sa1});
        defer a.free(bsql);
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var q: spine.Query = undefined;
        var dg: zpq.core.diag.Diag = .{};
        try q.initSource(a, .{ .sql = bsql }, null, .{ .workers = 3, .copies = true }, &tr, &dg);
        defer q.deinit();
        const ps = try spine.parquet.ParquetSink.init(a, q.schema(), null);
        defer ps.deinit();
        _ = try q.run(a, ps.sink());
        try std.testing.expect(ps.committed.len > 8);
    }

    // Tight `--max-memory` on >600 KiB of strings fails cleanly with ExceededMemoryBudget.
    {
        const lsql = try std.fmt.allocPrint(a, "SELECT g, string_agg(s, '|') AS x FROM '{s}' GROUP BY g", .{p_long});
        defer a.free(lsql);
        try std.testing.expectError(error.ExceededMemoryBudget, Helpers.runSpineJsonl(a, io, .{
            .sql = lsql,
            .output = null,
            .workers = 2,
            .memory = 256 * 1024,
            .explain = false,
            .summary = false,
        }));
    }

    // Refusals matching today's engine.
    const bad = [_]struct { path: []const u8, expr: []const u8, err: anyerror }{
        .{ .path = p_sa1, .expr = "string_agg(*)", .err = error.StarOnlyValidInCount },
        .{ .path = p_sa1, .expr = "string_agg(id, ',')", .err = error.UnsupportedAggType },
        .{ .path = p_sa1, .expr = "string_agg(s, gs)", .err = error.UnsupportedAggType },
        .{ .path = p_sa1, .expr = "string_agg(DISTINCT s, ',')", .err = error.DistinctNotSupported },
        .{ .path = p_int96, .expr = "string_agg(h, ',')", .err = error.TypeMismatch },
        .{ .path = p_iv, .expr = "string_agg(v, ',')", .err = error.TypeMismatch },
    };
    for (bad) |bc| {
        const sql = try std.fmt.allocPrint(a, "SELECT {s} AS x FROM '{s}'", .{ bc.expr, bc.path });
        defer a.free(sql);
        try std.testing.expectError(bc.err, Helpers.runSpineJsonl(a, io, .{ .sql = sql, .output = null, .workers = 1, .memory = null, .explain = false, .summary = false }));
    }
}

test "spine cli: avg_state matches today across JSON, NDJSON, CSV, Parquet, wide decimals, ORDER BY mean, HAVING/LIMIT, flags, and refusals" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const writeRg = struct {
        fn go(
            alloc: std.mem.Allocator,
            io_: std.Io,
            dir: std.Io.Dir,
            name: []const u8,
            schema: spine.contract.Schema,
            tiles: []const spine.contract.Tile,
            rg_rows: usize,
        ) !void {
            const ps = try spine.parquet.ParquetSink.init(alloc, schema, null);
            defer ps.deinit();
            ps.options.cuts.rows = rg_rows;
            const sink = ps.sink();
            for (tiles) |tl| try sink.write(sink.ctx, .{ .tile = tl });
            try sink.commit(sink.ctx);
            var f = try dir.createFile(io_, name, .{ .truncate = true });
            defer f.close(io_);
            try f.writeStreamingAll(io_, ps.committed);
        }
    }.go;

    const p_avg = try std.fmt.allocPrint(a, "{s}/avg.parquet", .{dir_path});
    defer a.free(p_avg);
    const p_wide = try std.fmt.allocPrint(a, "{s}/wide.parquet", .{dir_path});
    defer a.free(p_wide);
    const p_ord = try std.fmt.allocPrint(a, "{s}/ord.parquet", .{dir_path});
    defer a.free(p_ord);
    const p_int96 = "ci/fixtures/parquet/mixed_int96.parquet";

    // Regular multi-type fixture (scale 0, scale 2, ints, floats, NULLs).
    {
        const g_vals = [_]i64{ 0, 1, 0, 1, 2, 0 };
        const i_vals = [_]i64{ 10, -5, 20, 7, 0, 30 };
        const f_vals = [_]f64{ 1.5, -2.5, 3.0, 4.5, 0.0, 5.0 };
        const d0_vals = [_]i128{ 100, 200, 300, 400, 0, 500 };
        const d2_vals = [_]i128{ 125, 250, 375, 500, 0, 625 };
        const dt_vals = [_]i64{ 19000, 19001, 19002, 19003, 19004, 19005 };
        const s_vals = [_]spine.contract.Text{ "a", "b", "c", "d", "e", "f" };
        const v_mask = [_]u64{0b10_1111}; // row 4 NULL
        const schema: spine.contract.Schema = &.{
            .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
            .{ .name = "i64", .meaning = spine.contract.Meaning.int64, .nullable = true },
            .{ .name = "f64", .meaning = spine.contract.Meaning.float64, .nullable = true },
            .{ .name = "d0", .meaning = .{ .decimal = .{ .precision = 38, .scale = 0 } }, .nullable = true },
            .{ .name = "d2", .meaning = .{ .decimal = .{ .precision = 10, .scale = 2 } }, .nullable = true },
            .{ .name = "dt", .meaning = .date, .nullable = true },
            .{ .name = "s", .meaning = .text, .nullable = true },
        };
        try writeRg(a, io, tmp.dir, "avg.parquet", schema, &.{.{
            .len = 6,
            .columns = &.{
                .{ .data = .{ .int = &g_vals } },
                .{ .valid = &v_mask, .data = .{ .int = &i_vals } },
                .{ .valid = &v_mask, .data = .{ .double = &f_vals } },
                .{ .valid = &v_mask, .data = .{ .wide = &d0_vals } },
                .{ .valid = &v_mask, .data = .{ .wide = &d2_vals } },
                .{ .data = .{ .int = &dt_vals } },
                .{ .data = .{ .bytes = &s_vals } },
            },
        }}, 2);
    }

    // Wide 39-digit fixture: group 0 sums to +3.1e38, group 1 to -3.1e38, group 2 fits 38 digits (sum=10, mean=10).
    const big_pos: i128 = 90_000_000_000_000_000_000_000_000_000_000_000_000;
    {
        const g_vals = [_]i64{ 0, 0, 0, 0, 1, 1, 1, 1, 2 };
        const w_vals = [_]i128{ big_pos, big_pos, big_pos, 40_000_000_000_000_000_000_000_000_000_000_000_000, -big_pos, -big_pos, -big_pos, -40_000_000_000_000_000_000_000_000_000_000_000_000, 10 };
        try writeRg(a, io, tmp.dir, "wide.parquet", &.{
            .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
            .{ .name = "w", .meaning = .{ .decimal = .{ .precision = 38, .scale = 0 } }, .nullable = false },
        }, &.{.{
            .len = 9,
            .columns = &.{
                .{ .data = .{ .int = &g_vals } },
                .{ .data = .{ .wide = &w_vals } },
            },
        }}, 3);
    }

    // Ordering fixture where mean and sum disagree: group A=[10] (sum=10, mean=10), group B=[6,6] (sum=12, mean=6).
    {
        const g_vals = [_]i64{ 1, 2, 2 };
        const d_vals = [_]i128{ 10, 6, 6 };
        try writeRg(a, io, tmp.dir, "ord.parquet", &.{
            .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
            .{ .name = "d", .meaning = .{ .decimal = .{ .precision = 10, .scale = 0 } }, .nullable = false },
        }, &.{.{
            .len = 3,
            .columns = &.{
                .{ .data = .{ .int = &g_vals } },
                .{ .data = .{ .wide = &d_vals } },
            },
        }}, 10);
    }

    const Helpers = struct {
        fn runSpineFmt(alloc: std.mem.Allocator, io_: std.Io, opts: Options) ![]u8 {
            var tr: spine.Transport = .{ .gpa = alloc, .io = io_, .env = .empty };
            defer tr.deinit();
            var q: spine.Query = undefined;
            var dg: zpq.core.diag.Diag = .{};
            if (opts.sql) |sql| {
                try q.initSource(alloc, .{ .sql = sql }, opts.limit, .{ .workers = opts.workers, .copies = opts.format == .parquet }, &tr, &dg);
            } else {
                try q.initSource(alloc, .{ .flags = opts.flags.? }, opts.limit, .{ .workers = opts.workers, .copies = opts.format == .parquet }, &tr, &dg);
            }
            defer q.deinit();
            if (opts.format == .parquet) {
                const ps = try spine.parquet.ParquetSink.init(alloc, q.schema(), q.parquetLayout());
                defer ps.deinit();
                _ = try q.run(alloc, ps.sink());
                return alloc.dupe(u8, ps.committed);
            }
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            _ = try runTextToWriter(alloc, &q, opts.format, &aw.writer, &dg, false, null);
            return aw.toOwnedSlice();
        }

        fn runTodayFmt(alloc: std.mem.Allocator, io_: std.Io, path: []const u8, sql: []const u8, fmt: zpq.engine.PrintFormat) ![]u8 {
            var arena_ = std.heap.ArenaAllocator.init(alloc);
            defer arena_.deinit();
            const aa_ = arena_.allocator();
            const pq = try zpq.core.expr.sql_parser.parseSqlPlan(aa_, sql);
            defer pq.deinit(aa_);
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = alloc, .env = .empty, .io = io_ };
            var res = try zpq.engine.runQuery(ctx, .{
                .inputs = &.{path},
                .plan_source = try zpq.engine.meaning_plan.sqlSource(aa_, pq.syntax.?, pq.result_order),
                .select_cols = pq.select_cols,
                .text_output = .{ .format = fmt, .sink = &aw.writer },
                .parallelism = 1,
                .diag = &dg,
            });
            res.deinit(alloc);
            return aw.toOwnedSlice();
        }
    };

    // Match today across JSON, NDJSON, CSV, workers 1/3/8.
    const queries = [_][]u8{
        try std.fmt.allocPrint(a, "SELECT avg(i64) AS ai, avg_state(i64) AS si, avg_state(f64) AS sf, avg_state(d0) AS sd0, avg_state(d2) AS sd2 FROM '{s}'", .{p_avg}),
        try std.fmt.allocPrint(a, "SELECT avg_state(i64) AS si, avg_state(d2) AS sd2 FROM '{s}' WHERE g < 0", .{p_avg}),
        try std.fmt.allocPrint(a, "SELECT g, avg_state(i64) AS si, avg_state(d0) AS sd0, avg_state(d2) AS sd2 FROM '{s}' GROUP BY g ORDER BY g", .{p_avg}),
        try std.fmt.allocPrint(a, "SELECT g, avg_state(i64) FILTER (WHERE g = 0) AS si FROM '{s}' GROUP BY g ORDER BY g", .{p_avg}),
        try std.fmt.allocPrint(a, "SELECT g, avg_state(w) AS st FROM '{s}' GROUP BY g ORDER BY g", .{p_wide}),
    };
    defer for (queries) |sql| a.free(sql);

    for (queries, 0..) |sql, qi| {
        const path = if (qi == 4) p_wide else p_avg;
        for ([_]struct { s: Format, t: zpq.engine.PrintFormat }{
            .{ .s = .jsonl, .t = .jsonl },
            .{ .s = .json, .t = .json },
            .{ .s = .csv, .t = .csv },
        }) |f| {
            const want = try Helpers.runTodayFmt(a, io, path, sql, f.t);
            defer a.free(want);
            for ([_]usize{ 1, 3, 8 }) |workers| {
                const got = try Helpers.runSpineFmt(a, io, .{ .sql = sql, .output = null, .format = f.s, .workers = workers, .memory = null, .explain = false, .summary = false });
                defer a.free(got);
                try std.testing.expectEqualStrings(want, got);
            }
        }
    }

    // ORDER BY st where mean and sum disagree (group 2 has sum=12, mean=6 -> comes before group 1 with sum=10, mean=10).
    {
        const osql = try std.fmt.allocPrint(a, "SELECT g, avg_state(d) AS st FROM '{s}' GROUP BY g ORDER BY st, g", .{p_ord});
        defer a.free(osql);
        const got = try Helpers.runSpineFmt(a, io, .{ .sql = osql, .output = null, .format = .jsonl, .workers = 3, .memory = null, .explain = false, .summary = false });
        defer a.free(got);
        try std.testing.expectEqualStrings(
            "{\"g\":2,\"st\":{\"sum\":12,\"count\":2}}\n{\"g\":1,\"st\":{\"sum\":10,\"count\":1}}\n",
            got,
        );
    }

    // Wide 39-digit group in Parquet fails DecimalOverflow; removed by HAVING or ORDER BY/LIMIT succeeds!
    {
        const w_fail = try std.fmt.allocPrint(a, "SELECT g, avg_state(w) AS st FROM '{s}' GROUP BY g", .{p_wide});
        defer a.free(w_fail);
        try std.testing.expectError(error.DecimalOverflow, Helpers.runSpineFmt(a, io, .{ .sql = w_fail, .output = null, .format = .parquet, .workers = 2, .memory = null, .explain = false, .summary = false }));

        const w_having = try std.fmt.allocPrint(a, "SELECT g, avg_state(w) AS st FROM '{s}' GROUP BY g HAVING avg_state(w) = 10", .{p_wide});
        defer a.free(w_having);
        const p1 = try Helpers.runSpineFmt(a, io, .{ .sql = w_having, .output = null, .format = .parquet, .workers = 2, .memory = null, .explain = false, .summary = false });
        defer a.free(p1);
        try std.testing.expect(p1.len > 8);

        const w_limit = try std.fmt.allocPrint(a, "SELECT g, avg_state(w) AS st FROM '{s}' GROUP BY g ORDER BY g DESC LIMIT 1", .{p_wide});
        defer a.free(w_limit);
        const p2 = try Helpers.runSpineFmt(a, io, .{ .sql = w_limit, .output = null, .format = .parquet, .workers = 2, .memory = null, .explain = false, .summary = false });
        defer a.free(p2);
        try std.testing.expect(p2.len > 8);
    }

    // Flags path matches SQL JSONL (grouped order follows first appearance).
    {
        const got = try Helpers.runSpineFmt(a, io, .{
            .flags = .{ .inputs = &.{p_avg}, .group_by = "g", .aggregate = "avg_state(i64) AS si" },
            .output = null,
            .format = .jsonl,
            .workers = 3,
            .memory = null,
            .explain = false,
            .summary = false,
        });
        defer a.free(got);
        try std.testing.expectEqualStrings(
            "{\"g\":0,\"si\":{\"sum\":60,\"count\":3}}\n{\"g\":1,\"si\":{\"sum\":2,\"count\":2}}\n{\"g\":2,\"si\":{\"sum\":null,\"count\":0}}\n",
            got,
        );
    }

    // Refusals match today.
    for ([_]struct { path: []const u8, col: []const u8, err: anyerror }{
        .{ .path = p_avg, .col = "dt", .err = error.TypeMismatch },
        .{ .path = p_int96, .col = "h", .err = error.TypeMismatch },
        .{ .path = p_avg, .col = "s", .err = error.UnsupportedAggType },
    }) |bc| {
        const sql = try std.fmt.allocPrint(a, "SELECT avg_state({s}) AS st FROM '{s}'", .{ bc.col, bc.path });
        defer a.free(sql);
        try std.testing.expectError(bc.err, Helpers.runSpineFmt(a, io, .{ .sql = sql, .output = null, .format = .jsonl, .workers = 1, .memory = null, .explain = false, .summary = false }));
    }
}

test "spine cli: avg_state expanded output name collisions refuse in flat formats and allow JSON" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const p_in = try std.fmt.allocPrint(a, "{s}/in.parquet", .{dir_path});
    defer a.free(p_in);
    {
        const k_vals = [_]i64{ 1, 2, 3 };
        const v_vals = [_]f64{ 10.0, 20.0, 30.0 };
        const schema: spine.contract.Schema = &.{
            .{ .name = "k", .meaning = spine.contract.Meaning.int64, .nullable = false },
            .{ .name = "v", .meaning = spine.contract.Meaning.float64, .nullable = false },
        };
        const ps = try spine.parquet.ParquetSink.init(a, schema, null);
        defer ps.deinit();
        const sink = ps.sink();
        try sink.write(sink.ctx, .{ .tile = .{
            .columns = &.{
                .{ .valid = &.{}, .data = .{ .int = &k_vals } },
                .{ .valid = &.{}, .data = .{ .double = &v_vals } },
            },
            .len = 3,
        } });
        try sink.commit(sink.ctx);
        var f = try tmp.dir.createFile(io, "in.parquet", .{ .truncate = true });
        defer f.close(io);
        try f.writeStreamingAll(io, ps.committed);
    }

    const out_path = try std.fmt.allocPrint(a, "{s}/dupe.out", .{dir_path});
    defer a.free(out_path);
    const sql_count = try std.fmt.allocPrint(a, "SELECT avg_state(v) AS a, max(k) AS a__count FROM '{s}'", .{p_in});
    defer a.free(sql_count);

    // JSONL and JSON keep avg_state as one object under "a" and answer normally.
    for ([_]struct { Format, []const u8 }{
        .{ .jsonl, "{\"a\":{\"sum\":60,\"count\":3},\"a__count\":3}\n" },
        .{ .json, "[{\"a\":{\"sum\":60,\"count\":3},\"a__count\":3}]\n" },
    }) |case| {
        const ok_path = try std.fmt.allocPrint(a, "{s}/ok.{s}", .{ dir_path, @tagName(case[0]) });
        defer a.free(ok_path);
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var diag: zpq.core.diag.Diag = .{};
        try run(a, io, .{
            .sql = sql_count,
            .output = ok_path,
            .format = case[0],
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &tr, &diag);
        const rel = try std.fmt.allocPrint(a, "ok.{s}", .{@tagName(case[0])});
        defer a.free(rel);
        const bytes = try tmp.dir.readFileAlloc(io, rel, a, .limited(4096));
        defer a.free(bytes);
        try std.testing.expectEqualStrings(case[1], bytes);

        var exp_aw: std.Io.Writer.Allocating = .init(a);
        defer exp_aw.deinit();
        try run(a, io, .{
            .sql = sql_count,
            .output = null,
            .format = case[0],
            .workers = 1,
            .memory = null,
            .explain = true,
            .explain_out = &exp_aw.writer,
            .summary = false,
        }, &tr, &diag);
        try std.testing.expect(exp_aw.written().len > 0);
        try std.testing.expect(std.mem.startsWith(u8, exp_aw.written(), "{"));
    }

    // Flattening formats (Parquet, CSV, Arrow) refuse before creating any output file or writing bytes.
    for ([_]Format{ .parquet, .csv, .arrow }) |fmt| {
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var diag: zpq.core.diag.Diag = .{};
        try std.testing.expectError(error.DuplicateOutputColumn, run(a, io, .{
            .sql = sql_count,
            .output = out_path,
            .format = fmt,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &tr, &diag));
        try std.testing.expectEqualStrings("a__count", diag.column.get());
        try std.testing.expect(!diag.execution_started);
        try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "dupe.out", .{}));

        var exp_aw: std.Io.Writer.Allocating = .init(a);
        defer exp_aw.deinit();
        var exp_diag: zpq.core.diag.Diag = .{};
        try std.testing.expectError(error.DuplicateOutputColumn, run(a, io, .{
            .sql = sql_count,
            .output = null,
            .format = fmt,
            .workers = 1,
            .memory = null,
            .explain = true,
            .explain_out = &exp_aw.writer,
            .summary = false,
        }, &tr, &exp_diag));
        try std.testing.expectEqualStrings("a__count", exp_diag.column.get());
        try std.testing.expectEqual(@as(usize, 0), exp_aw.written().len);
    }

    // a__sum, reversed order, case-insensitive, GROUP BY key, unaliased, and FILTER: refuse in flat, succeed in JSONL.
    inline for (.{
        .{ "SELECT avg_state(v) AS a, max(k) AS a__sum FROM '{s}'", "a__sum" },
        .{ "SELECT max(k) AS a__count, avg_state(v) AS a FROM '{s}'", "a__count" },
        .{ "SELECT avg_state(v) AS a, max(k) AS A__COUNT FROM '{s}'", "A__COUNT" },
        .{ "SELECT k AS a__count, avg_state(v) AS a FROM '{s}' GROUP BY k", "a__count" },
        .{ "SELECT avg_state(v), max(k) AS avg_state__count FROM '{s}'", "avg_state__count" },
        .{ "SELECT avg_state(v) FILTER (WHERE k > 0) AS a, max(k) AS a__count FROM '{s}'", "a__count" },
    }) |case| {
        const sql = try std.fmt.allocPrint(a, case[0], .{p_in});
        defer a.free(sql);
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        for ([_]Format{ .parquet, .csv, .arrow }) |fmt| {
            var diag: zpq.core.diag.Diag = .{};
            try std.testing.expectError(error.DuplicateOutputColumn, run(a, io, .{
                .sql = sql,
                .output = out_path,
                .format = fmt,
                .workers = 1,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &tr, &diag));
            try std.testing.expectEqualStrings(case[1], diag.column.get());
            try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "dupe.out", .{}));
        }
        const ok_jl = try std.fmt.allocPrint(a, "{s}/ok-case.jsonl", .{dir_path});
        defer a.free(ok_jl);
        var ok_diag: zpq.core.diag.Diag = .{};
        try run(a, io, .{
            .sql = sql,
            .output = ok_jl,
            .format = .jsonl,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &tr, &ok_diag);
        tmp.dir.deleteFile(io, "ok-case.jsonl") catch {};
    }

    // Flags path: colliding aggregate, GROUP BY key, and --column-order alias refuse in CSV and succeed in JSONL.
    for ([_]struct { fq: spine.FlagQuery, col: []const u8 }{
        .{ .fq = .{ .inputs = &.{p_in}, .aggregate = "avg_state(v) AS a, max(k) AS a__count" }, .col = "a__count" },
        .{ .fq = .{ .inputs = &.{p_in}, .aggregate = "avg_state(v) AS a", .group_by = "k AS a__count" }, .col = "a__count" },
        .{ .fq = .{ .inputs = &.{p_in}, .group_by = "k", .aggregate = "avg_state(v) AS a, max(k) AS b", .column_order = "a, b AS a__count" }, .col = "a__count" },
    }) |case| {
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var diag: zpq.core.diag.Diag = .{};
        try std.testing.expectError(error.DuplicateOutputColumn, run(a, io, .{
            .flags = case.fq,
            .output = out_path,
            .format = .csv,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &tr, &diag));
        try std.testing.expectEqualStrings(case.col, diag.column.get());
        try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "dupe.out", .{}));

        const ok_jl = try std.fmt.allocPrint(a, "{s}/ok-flag.jsonl", .{dir_path});
        defer a.free(ok_jl);
        var ok_diag: zpq.core.diag.Diag = .{};
        try run(a, io, .{
            .flags = case.fq,
            .output = ok_jl,
            .format = .jsonl,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &tr, &ok_diag);
        tmp.dir.deleteFile(io, "ok-flag.jsonl") catch {};
    }

    // Controls: dropping the colliding item succeeds; two avg_state items ("a", "a__count") write 4 Parquet columns;
    // avg_state inside an arithmetic expression refuses with TypeMismatch; subqueries expand avg_state before output
    // and refuse collisions with DuplicateOutputColumn across JSONL, CSV, and Parquet.
    {
        const ok_csv = try std.fmt.allocPrint(a, "{s}/ok.csv", .{dir_path});
        defer a.free(ok_csv);
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var diag: zpq.core.diag.Diag = .{};
        try run(a, io, .{
            .flags = .{ .inputs = &.{p_in}, .group_by = "k", .aggregate = "avg_state(v) AS a, max(k) AS a__count", .column_order = "a" },
            .output = ok_csv,
            .format = .csv,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &tr, &diag);
        const bytes = try tmp.dir.readFileAlloc(io, "ok.csv", a, .limited(4096));
        defer a.free(bytes);
        try std.testing.expect(std.mem.startsWith(u8, bytes, "a__sum,a__count\n"));
        try std.testing.expectEqual(@as(usize, 4), std.mem.count(u8, bytes, "\n"));
    }
    {
        const ok_pq = try std.fmt.allocPrint(a, "{s}/two.parquet", .{dir_path});
        defer a.free(ok_pq);
        const ok_sql = try std.fmt.allocPrint(a, "SELECT avg_state(v) AS a, avg_state(k) AS a__count FROM '{s}'", .{p_in});
        defer a.free(ok_sql);
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var diag: zpq.core.diag.Diag = .{};
        try run(a, io, .{
            .sql = ok_sql,
            .output = ok_pq,
            .format = .parquet,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &tr, &diag);
        var q: spine.Query = undefined;
        const rd_sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{ok_pq});
        defer a.free(rd_sql);
        try q.initSource(a, .{ .sql = rd_sql }, null, .{ .workers = 1 }, &tr, &diag);
        defer q.deinit();
        const sc = q.schema();
        try std.testing.expectEqual(@as(usize, 4), sc.len);
        try std.testing.expectEqualStrings("a__sum", sc[0].name);
        try std.testing.expectEqualStrings("a__count", sc[1].name);
        try std.testing.expectEqualStrings("a__count__sum", sc[2].name);
        try std.testing.expectEqualStrings("a__count__count", sc[3].name);
    }
    // Subquery collision matches 0.6.4 refusal (DuplicatePath on cddf0537; DuplicateOutputColumn here).
    {
        const sql = try std.fmt.allocPrint(a, "SELECT * FROM (SELECT avg_state(v) AS a, max(k) AS a__count FROM '{s}') s", .{p_in});
        defer a.free(sql);
        for ([_]Format{ .jsonl, .csv, .parquet }) |fmt| {
            const rel = try std.fmt.allocPrint(a, "sub-dup.{s}", .{@tagName(fmt)});
            defer a.free(rel);
            const p = try std.fmt.allocPrint(a, "{s}/{s}", .{ dir_path, rel });
            defer a.free(p);
            var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
            defer tr.deinit();
            var diag: zpq.core.diag.Diag = .{};
            try std.testing.expectError(error.DuplicateOutputColumn, run(a, io, .{
                .sql = sql,
                .output = p,
                .format = fmt,
                .workers = 1,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &tr, &diag));
            try std.testing.expectEqualStrings("a__count", diag.column.get());
            try std.testing.expect(!diag.execution_started);
            try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, rel, .{}));
        }
    }
    // avg_state inside an arithmetic expression refuses with TypeMismatch across JSONL, CSV, and Parquet.
    {
        const sql = try std.fmt.allocPrint(a, "SELECT avg_state(v) + 0 AS a, max(k) AS a__count FROM '{s}'", .{p_in});
        defer a.free(sql);
        for ([_]Format{ .jsonl, .csv, .parquet }) |fmt| {
            const rel = try std.fmt.allocPrint(a, "ctrl-expr.{s}", .{@tagName(fmt)});
            defer a.free(rel);
            const p = try std.fmt.allocPrint(a, "{s}/{s}", .{ dir_path, rel });
            defer a.free(p);
            var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
            defer tr.deinit();
            var diag: zpq.core.diag.Diag = .{};
            try std.testing.expectError(error.TypeMismatch, run(a, io, .{
                .sql = sql,
                .output = p,
                .format = fmt,
                .workers = 1,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &tr, &diag));
            try std.testing.expectEqualStrings("avg_state gives a sum and a count and can't stand in an expression; use avg", diag.detail.refused.get());
            try std.testing.expect(!diag.execution_started);
            try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, rel, .{}));
        }
    }
}

test "spine cli: avg_state expands to __sum and __count in subqueries, CTEs, and UNION ALL" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const writeRg = struct {
        fn go(
            alloc: std.mem.Allocator,
            io_: std.Io,
            dir: std.Io.Dir,
            name: []const u8,
            schema: spine.contract.Schema,
            tiles: []const spine.contract.Tile,
        ) !void {
            const ps = try spine.parquet.ParquetSink.init(alloc, schema, null);
            defer ps.deinit();
            const sink = ps.sink();
            for (tiles) |tl| try sink.write(sink.ctx, .{ .tile = tl });
            try sink.commit(sink.ctx);
            var f = try dir.createFile(io_, name, .{ .truncate = true });
            defer f.close(io_);
            try f.writeStreamingAll(io_, ps.committed);
        }
    }.go;

    const p_net = try std.fmt.allocPrint(a, "{s}/net.parquet", .{dir_path});
    defer a.free(p_net);
    {
        const x_vals = [_]i64{ 9007199254740993, -9007199254740992 };
        try writeRg(a, io, tmp.dir, "net.parquet", &.{
            .{ .name = "x", .meaning = spine.contract.Meaning.int64, .nullable = false },
        }, &.{.{ .len = 2, .columns = &.{.{ .data = .{ .int = &x_vals } }} }});
    }

    const p_dec = try std.fmt.allocPrint(a, "{s}/dec.parquet", .{dir_path});
    defer a.free(p_dec);
    {
        const g_vals = [_]i64{ 1, 1, 2 };
        const d_vals = [_]i128{ 100, 200, 400 };
        const valid = [_]u64{0b111};
        try writeRg(a, io, tmp.dir, "dec.parquet", &.{
            .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
            .{ .name = "d", .meaning = .{ .decimal = .{ .precision = 18, .scale = 2 } }, .nullable = true },
        }, &.{.{ .len = 3, .columns = &.{
            .{ .data = .{ .int = &g_vals } },
            .{ .valid = &valid, .data = .{ .wide = &d_vals } },
        } }});
    }

    const p_ord = try std.fmt.allocPrint(a, "{s}/ord.parquet", .{dir_path});
    defer a.free(p_ord);
    {
        const g_vals = [_]i64{ 1, 2, 2 };
        const d_vals = [_]i64{ 10, 6, 6 };
        try writeRg(a, io, tmp.dir, "ord.parquet", &.{
            .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
            .{ .name = "d", .meaning = spine.contract.Meaning.int64, .nullable = false },
        }, &.{.{ .len = 3, .columns = &.{
            .{ .data = .{ .int = &g_vals } },
            .{ .data = .{ .int = &d_vals } },
        } }});
    }

    const Helpers = struct {
        fn runSpineFmt(alloc: std.mem.Allocator, io_: std.Io, opts: Options) ![]u8 {
            var tr: spine.Transport = .{ .gpa = alloc, .io = io_, .env = .empty };
            defer tr.deinit();
            var q: spine.Query = undefined;
            var dg: zpq.core.diag.Diag = .{};
            try q.initSource(alloc, .{ .sql = opts.sql.? }, opts.limit, .{ .workers = opts.workers, .copies = opts.format == .parquet }, &tr, &dg);
            defer q.deinit();
            if (opts.format == .parquet) {
                const ps = try spine.parquet.ParquetSink.init(alloc, q.schema(), q.parquetLayout());
                defer ps.deinit();
                _ = try q.run(alloc, ps.sink());
                return alloc.dupe(u8, ps.committed);
            }
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            _ = try runTextToWriter(alloc, &q, opts.format, &aw.writer, &dg, false, null);
            return aw.toOwnedSlice();
        }
    };

    const cases = [_]struct { sql: []u8, jsonl: []const u8, csv: []const u8 }{
        .{
            .sql = try std.fmt.allocPrint(a, "SELECT * FROM (SELECT avg_state(x) AS s FROM '{s}')", .{p_net}),
            .jsonl = "{\"s__sum\":1,\"s__count\":2}\n",
            .csv = "s__sum,s__count\n1,2\n",
        },
        .{
            .sql = try std.fmt.allocPrint(a, "SELECT * FROM (SELECT avg_state(x) FROM '{s}')", .{p_net}),
            .jsonl = "{\"avg_state__sum\":1,\"avg_state__count\":2}\n",
            .csv = "avg_state__sum,avg_state__count\n1,2\n",
        },
        .{
            .sql = try std.fmt.allocPrint(a, "SELECT s__sum, s__count FROM (SELECT avg_state(x) AS s FROM '{s}')", .{p_net}),
            .jsonl = "{\"s__sum\":1,\"s__count\":2}\n",
            .csv = "s__sum,s__count\n1,2\n",
        },
        .{
            .sql = try std.fmt.allocPrint(a, "WITH t AS (SELECT x, avg_state(x) AS s FROM '{s}' GROUP BY x) SELECT sum(s__sum) AS tot, sum(s__count) AS cnt FROM t", .{p_net}),
            .jsonl = "{\"tot\":0,\"cnt\":2}\n",
            .csv = "tot,cnt\n0,2\n",
        },
        .{
            .sql = try std.fmt.allocPrint(a, "SELECT avg_state(x) AS s FROM '{s}' UNION ALL SELECT avg_state(x) AS s FROM '{s}'", .{ p_net, p_net }),
            .jsonl = "{\"s__sum\":1,\"s__count\":2}\n{\"s__sum\":1,\"s__count\":2}\n",
            .csv = "s__sum,s__count\n1,2\n1,2\n",
        },
    };
    defer for (cases) |c| a.free(c.sql);

    for (cases, 0..) |c, ci| {
        const j = try Helpers.runSpineFmt(a, io, .{ .sql = c.sql, .output = null, .format = .jsonl, .workers = 1, .memory = null, .explain = false, .summary = false });
        defer a.free(j);
        try std.testing.expectEqualStrings(c.jsonl, j);

        const csv = try Helpers.runSpineFmt(a, io, .{ .sql = c.sql, .output = null, .format = .csv, .workers = 3, .memory = null, .explain = false, .summary = false });
        defer a.free(csv);
        try std.testing.expectEqualStrings(c.csv, csv);

        const out_name = try std.fmt.allocPrint(a, "out_{d}.parquet", .{ci});
        defer a.free(out_name);
        const out_path = try std.fmt.allocPrint(a, "{s}/{s}", .{ dir_path, out_name });
        defer a.free(out_path);
        {
            var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
            defer tr.deinit();
            var diag: zpq.core.diag.Diag = .{};
            try run(a, io, .{
                .sql = c.sql,
                .output = out_path,
                .format = .parquet,
                .workers = 2,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &tr, &diag);
        }
        const read_sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{out_path});
        defer a.free(read_sql);
        const back = try Helpers.runSpineFmt(a, io, .{ .sql = read_sql, .output = null, .format = .jsonl, .workers = 1, .memory = null, .explain = false, .summary = false });
        defer a.free(back);
        try std.testing.expectEqualStrings(c.jsonl, back);
    }

    // UNION (distinct) deduplicates the expanded (__sum, __count) pair, matching cddf0537.
    {
        const u_sql = try std.fmt.allocPrint(a, "SELECT avg_state(x) AS s FROM '{s}' UNION SELECT avg_state(x) AS s FROM '{s}'", .{ p_net, p_net });
        defer a.free(u_sql);
        const got_u = try Helpers.runSpineFmt(a, io, .{ .sql = u_sql, .output = null, .format = .jsonl, .workers = 2, .memory = null, .explain = false, .summary = false });
        defer a.free(got_u);
        try std.testing.expectEqualStrings("{\"s__sum\":1,\"s__count\":2}\n", got_u);
    }

    // Refusals: bare alias `s` is unknown in subquery and CTE across JSONL, CSV, and Parquet (and leaves no -o file).
    const refusals = [_][]u8{
        try std.fmt.allocPrint(a, "SELECT s FROM (SELECT avg_state(x) AS s FROM '{s}')", .{p_net}),
        try std.fmt.allocPrint(a, "WITH t AS (SELECT x, avg_state(x) AS s FROM '{s}' GROUP BY x) SELECT s FROM t", .{p_net}),
    };
    defer for (refusals) |sql| a.free(sql);
    for (refusals, 0..) |sql, ri| {
        for ([_]Format{ .jsonl, .csv, .parquet }) |fmt| {
            try std.testing.expectError(error.UnknownColumn, Helpers.runSpineFmt(a, io, .{ .sql = sql, .output = null, .format = fmt, .workers = 1, .memory = null, .explain = false, .summary = false }));
        }
        const rel = try std.fmt.allocPrint(a, "refuse_{d}.parquet", .{ri});
        defer a.free(rel);
        const refuse_path = try std.fmt.allocPrint(a, "{s}/{s}", .{ dir_path, rel });
        defer a.free(refuse_path);
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var diag: zpq.core.diag.Diag = .{};
        try std.testing.expectError(error.UnknownColumn, run(a, io, .{
            .sql = sql,
            .output = refuse_path,
            .format = .parquet,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &tr, &diag));
        try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, rel, .{}));
    }

    // DECIMAL CTE re-aggregation stays exact (DECIMAL(38, 2)).
    {
        const sql = try std.fmt.allocPrint(a, "WITH t AS (SELECT g, avg_state(d) AS s FROM '{s}' GROUP BY g) SELECT sum(s__sum) AS tot, sum(s__count) AS cnt FROM t", .{p_dec});
        defer a.free(sql);
        const got = try Helpers.runSpineFmt(a, io, .{ .sql = sql, .output = null, .format = .jsonl, .workers = 2, .memory = null, .explain = false, .summary = false });
        defer a.free(got);
        try std.testing.expectEqualStrings("{\"tot\":7.00,\"cnt\":3}\n", got);
    }

    // Column alias lists, empty group, ORDER BY mean on expanded subquery, non-root collisions, scalar subquery refusal.
    {
        const cte_alias = try std.fmt.allocPrint(a, "WITH t(a, b) AS (SELECT avg_state(x) AS s FROM '{s}') SELECT a, b FROM t", .{p_net});
        defer a.free(cte_alias);
        const got_ca = try Helpers.runSpineFmt(a, io, .{ .sql = cte_alias, .output = null, .format = .jsonl, .workers = 1, .memory = null, .explain = false, .summary = false });
        defer a.free(got_ca);
        try std.testing.expectEqualStrings("{\"a\":1,\"b\":2}\n", got_ca);

        const tbl_alias = try std.fmt.allocPrint(a, "SELECT * FROM (SELECT avg_state(x) AS s FROM '{s}') AS q(u, v)", .{p_net});
        defer a.free(tbl_alias);
        const got_ta = try Helpers.runSpineFmt(a, io, .{ .sql = tbl_alias, .output = null, .format = .jsonl, .workers = 1, .memory = null, .explain = false, .summary = false });
        defer a.free(got_ta);
        try std.testing.expectEqualStrings("{\"u\":1,\"v\":2}\n", got_ta);

        const empty_sub = try std.fmt.allocPrint(a, "SELECT * FROM (SELECT avg_state(d) AS s FROM '{s}' WHERE g < 0)", .{p_dec});
        defer a.free(empty_sub);
        const got_es = try Helpers.runSpineFmt(a, io, .{ .sql = empty_sub, .output = null, .format = .jsonl, .workers = 1, .memory = null, .explain = false, .summary = false });
        defer a.free(got_es);
        try std.testing.expectEqualStrings("{\"s__sum\":null,\"s__count\":0}\n", got_es);

        const ord_sub = try std.fmt.allocPrint(a, "SELECT * FROM (SELECT g, avg_state(d) AS s FROM '{s}' GROUP BY g ORDER BY s, g)", .{p_ord});
        defer a.free(ord_sub);
        const got_os = try Helpers.runSpineFmt(a, io, .{ .sql = ord_sub, .output = null, .format = .jsonl, .workers = 2, .memory = null, .explain = false, .summary = false });
        defer a.free(got_os);
        try std.testing.expectEqualStrings(
            "{\"g\":2,\"s__sum\":12,\"s__count\":2}\n{\"g\":1,\"s__sum\":10,\"s__count\":1}\n",
            got_os,
        );

        const dup1 = try std.fmt.allocPrint(a, "SELECT * FROM (SELECT avg_state(x) AS s, max(x) AS s__count FROM '{s}')", .{p_net});
        defer a.free(dup1);
        try std.testing.expectError(error.DuplicateOutputColumn, Helpers.runSpineFmt(a, io, .{ .sql = dup1, .output = null, .format = .jsonl, .workers = 1, .memory = null, .explain = false, .summary = false }));

        const dup2 = try std.fmt.allocPrint(a, "SELECT * FROM (SELECT max(x) AS s__count, avg_state(x) AS s FROM '{s}')", .{p_net});
        defer a.free(dup2);
        try std.testing.expectError(error.DuplicateOutputColumn, Helpers.runSpineFmt(a, io, .{ .sql = dup2, .output = null, .format = .jsonl, .workers = 1, .memory = null, .explain = false, .summary = false }));

        const scalar = try std.fmt.allocPrint(a, "SELECT (SELECT avg_state(x) FROM '{s}') AS s FROM '{s}' LIMIT 1", .{ p_net, p_net });
        defer a.free(scalar);
        try std.testing.expectError(error.SubqueryNotSupported, Helpers.runSpineFmt(a, io, .{ .sql = scalar, .output = null, .format = .jsonl, .workers = 1, .memory = null, .explain = false, .summary = false }));

        // Root JSONL still keeps avg_state nested even beside a column named s__count.
        const root_ok = try std.fmt.allocPrint(a, "SELECT avg_state(x) AS s, max(x) AS s__count FROM '{s}'", .{p_net});
        defer a.free(root_ok);
        const got_ro = try Helpers.runSpineFmt(a, io, .{ .sql = root_ok, .output = null, .format = .jsonl, .workers = 1, .memory = null, .explain = false, .summary = false });
        defer a.free(got_ro);
        try std.testing.expectEqualStrings("{\"s\":{\"sum\":1,\"count\":2},\"s__count\":9007199254740993}\n", got_ro);

        // Correlated and uncorrelated scalar subqueries refuse bare avg_state and avg_state expressions.
        for ([_]struct { sql: []u8, err: anyerror, needle: []const u8 }{
            .{
                .sql = try std.fmt.allocPrint(a, "SELECT o.d FROM '{s}' o WHERE o.d < (SELECT avg_state(i.d) FROM '{s}' i WHERE i.g = o.g)", .{ p_ord, p_ord }),
                .err = error.SubqueryNotSupported,
                .needle = "must have one column, and this one has 2",
            },
            .{
                .sql = try std.fmt.allocPrint(a, "SELECT o.d FROM '{s}' o WHERE o.d = (SELECT avg_state(i.d) FROM '{s}' i WHERE i.g = o.g)", .{ p_ord, p_ord }),
                .err = error.SubqueryNotSupported,
                .needle = "must have one column, and this one has 2",
            },
            .{
                .sql = try std.fmt.allocPrint(a, "SELECT o.d FROM '{s}' o WHERE o.d < (SELECT avg_state(i.d) + 0 FROM '{s}' i WHERE i.g = o.g)", .{ p_ord, p_ord }),
                .err = error.TypeMismatch,
                .needle = "avg_state gives a sum and a count",
            },
            .{
                .sql = try std.fmt.allocPrint(a, "SELECT o.d FROM '{s}' o WHERE o.d < (SELECT avg_state(d) FROM '{s}')", .{ p_ord, p_ord }),
                .err = error.SubqueryNotSupported,
                .needle = "must have one column, and this one has 2",
            },
            .{
                .sql = try std.fmt.allocPrint(a, "SELECT o.d FROM '{s}' o WHERE o.d < (SELECT avg_state(d) + 0 FROM '{s}')", .{ p_ord, p_ord }),
                .err = error.TypeMismatch,
                .needle = "avg_state gives a sum and a count",
            },
            .{
                .sql = try std.fmt.allocPrint(a, "SELECT avg_state(x) + 0 AS s FROM '{s}'", .{p_net}),
                .err = error.TypeMismatch,
                .needle = "avg_state gives a sum and a count",
            },
            .{
                .sql = try std.fmt.allocPrint(a, "SELECT CAST(avg_state(x) AS VARCHAR) AS s FROM '{s}'", .{p_net}),
                .err = error.TypeMismatch,
                .needle = "avg_state gives a sum and a count",
            },
        }) |bc| {
            defer a.free(bc.sql);
            var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
            defer tr.deinit();
            var diag: zpq.core.diag.Diag = .{};
            try std.testing.expectError(bc.err, run(a, io, .{
                .sql = bc.sql,
                .output = null,
                .format = .jsonl,
                .workers = 1,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &tr, &diag));
            try std.testing.expect(std.mem.indexOf(u8, diag.detail.refused.get(), bc.needle) != null);
        }

        // Bare ORDER BY avg_state(d) ranks by the mean (matching 0.6.4): group 2 (mean 6) before group 1 (mean 10).
        const ord_root = try std.fmt.allocPrint(a, "SELECT g, avg_state(d) AS s FROM '{s}' GROUP BY g ORDER BY avg_state(d), g", .{p_ord});
        defer a.free(ord_root);
        const got_or = try Helpers.runSpineFmt(a, io, .{ .sql = ord_root, .output = null, .format = .jsonl, .workers = 2, .memory = null, .explain = false, .summary = false });
        defer a.free(got_or);
        try std.testing.expectEqualStrings(
            "{\"g\":2,\"s\":{\"sum\":12,\"count\":2}}\n{\"g\":1,\"s\":{\"sum\":10,\"count\":1}}\n",
            got_or,
        );

        const ord_only = try std.fmt.allocPrint(a, "SELECT g, sum(d) AS sm FROM '{s}' GROUP BY g ORDER BY avg_state(d), g", .{p_ord});
        defer a.free(ord_only);
        const got_oo = try Helpers.runSpineFmt(a, io, .{ .sql = ord_only, .output = null, .format = .jsonl, .workers = 2, .memory = null, .explain = false, .summary = false });
        defer a.free(got_oo);
        try std.testing.expectEqualStrings("{\"g\":2,\"sm\":12}\n{\"g\":1,\"sm\":10}\n", got_oo);
    }
}

test "spine cli: exact variance and stddev cover all types, Astra edge cases, workers, flags, and refusals" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const writeRg = struct {
        fn go(
            alloc: std.mem.Allocator,
            io_: std.Io,
            dir: std.Io.Dir,
            name: []const u8,
            schema: spine.contract.Schema,
            tiles: []const spine.contract.Tile,
            rg_rows: usize,
        ) !void {
            const ps = try spine.parquet.ParquetSink.init(alloc, schema, null);
            defer ps.deinit();
            ps.options.cuts.rows = rg_rows;
            const sink = ps.sink();
            for (tiles) |tl| try sink.write(sink.ctx, .{ .tile = tl });
            try sink.commit(sink.ctx);
            var f = try dir.createFile(io_, name, .{ .truncate = true });
            defer f.close(io_);
            try f.writeStreamingAll(io_, ps.committed);
        }
    }.go;

    const p_num = try std.fmt.allocPrint(a, "{s}/num.parquet", .{dir_path});
    defer a.free(p_num);
    const p_edge = try std.fmt.allocPrint(a, "{s}/edge.parquet", .{dir_path});
    defer a.free(p_edge);
    const p_int96 = "ci/fixtures/parquet/mixed_int96.parquet";

    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const aa = arena.allocator();

    // Numeric fixture with all accepted numeric types, singletons, NULLs, NaN, Inf.
    const num_schema: spine.contract.Schema = &.{
        .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "i8", .meaning = .{ .int = .{ .bits = 8, .signed = true } }, .nullable = true },
        .{ .name = "i64", .meaning = spine.contract.Meaning.int64, .nullable = false },
        .{ .name = "u64", .meaning = .{ .int = .{ .bits = 64, .signed = false } }, .nullable = false },
        .{ .name = "fl", .meaning = .{ .float = .f32 }, .nullable = true },
        .{ .name = "v", .meaning = spine.contract.Meaning.float64, .nullable = true },
        .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
        .{ .name = "d18", .meaning = .{ .decimal = .{ .precision = 18, .scale = 3 } }, .nullable = true },
        .{ .name = "d38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 6 } }, .nullable = true },
        .{ .name = "dt", .meaning = .date, .nullable = true },
        .{ .name = "b", .meaning = .boolean, .nullable = false },
        .{ .name = "s", .meaning = .text, .nullable = true },
    };
    const n: usize = 128;
    const g_col = try aa.alloc(i64, n);
    const i8_col = try aa.alloc(i64, n);
    const i64_col = try aa.alloc(i64, n);
    const u64_col = try aa.alloc(i128, n);
    const fl_col = try aa.alloc(f64, n);
    const v_col = try aa.alloc(f64, n);
    const d9_col = try aa.alloc(i64, n);
    const d18_col = try aa.alloc(i64, n);
    const d38_col = try aa.alloc(i128, n);
    const dt_col = try aa.alloc(i64, n);
    const b_col = try aa.alloc(bool, n);
    const s_col = try aa.alloc(spine.contract.Text, n);
    var v_valid = [_]u64{ ~@as(u64, 0), ~@as(u64, 0) };
    for (0..n) |i| {
        const ki: i64 = @intCast(i);
        g_col[i] = @intCast(i % 8);
        i8_col[i] = @as(i64, @intCast(i % 40)) - 20;
        i64_col[i] = 1_000_000_000_000 + @as(i64, @intCast(i % 19));
        u64_col[i] = @as(i128, 9223372036854775808) + @as(i128, @intCast(i % 23));
        fl_col[i] = @as(f64, @floatFromInt(i % 17)) * 0.5 - 4.0;
        v_col[i] = switch (i % 8) {
            0 => 1e9 + @as(f64, @floatFromInt((i / 8) % 5)) * 0.1,
            1 => if (i == 1) std.math.nan(f64) else 0.0,
            2 => if (i == 2) std.math.inf(f64) else 1.5,
            3 => 99.0,
            4 => 42.5,
            else => @as(f64, @floatFromInt(i % 13)) + 0.25,
        };
        if (i % 8 == 1 and i > 1) v_valid[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
        if (i % 8 == 3) v_valid[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
        if (i % 8 == 4 and i > 4) v_valid[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
        d9_col[i] = ki * 13 - 500;
        d18_col[i] = ki * 1009 - 50_000;
        d38_col[i] = @as(i128, 12345678901234567890) + @as(i128, ki) * 977;
        dt_col[i] = 19000 + ki;
        b_col[i] = (i % 2) == 0;
        s_col[i] = "x";
    }
    try writeRg(a, io, tmp.dir, "num.parquet", num_schema, &.{.{
        .len = n,
        .columns = &.{
            .{ .data = .{ .int = g_col } },
            .{ .data = .{ .int = i8_col } },
            .{ .data = .{ .int = i64_col } },
            .{ .data = .{ .wide = u64_col } },
            .{ .data = .{ .double = fl_col } },
            .{ .valid = &v_valid, .data = .{ .double = v_col } },
            .{ .data = .{ .int = d9_col } },
            .{ .data = .{ .int = d18_col } },
            .{ .data = .{ .wide = d38_col } },
            .{ .data = .{ .int = dt_col } },
            .{ .data = .{ .boolean = b_col } },
            .{ .data = .{ .bytes = s_col } },
        },
    }}, 32);

    // Edge-case fixture matching Astra's pinned cases + (1e9 + 0.1, 1e9 + 0.2, 1e9 + 0.4) + (2,4,4,4,5,5,7,9).
    const edge_schema: spine.contract.Schema = &.{
        .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "v", .meaning = spine.contract.Meaning.float64, .nullable = true },
    };
    const eg = [_]i64{ 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 4, 5, 5, 5, 5, 5, 5, 5, 5 };
    const ev = [_]f64{
        1e16,       1e16 + 2.0,
        1e16 + 2.0, 1e16,
        1e200,      1e200,
        1e200,      -1e200,
        1e9 + 0.1,  1e9 + 0.2,
        1e9 + 0.4,  2.0,
        4.0,        4.0,
        4.0,        5.0,
        5.0,        7.0,
        9.0,
    };
    try writeRg(a, io, tmp.dir, "edge.parquet", edge_schema, &.{.{
        .len = eg.len,
        .columns = &.{
            .{ .data = .{ .int = @constCast(&eg) } },
            .{ .data = .{ .double = @constCast(&ev) } },
        },
    }}, 4);

    const Helpers = struct {
        fn runSpineJsonl(alloc: std.mem.Allocator, io_: std.Io, opts: Options) ![]u8 {
            var tr: spine.Transport = .{ .gpa = alloc, .io = io_, .env = .empty };
            defer tr.deinit();
            var q: spine.Query = undefined;
            var dg: zpq.core.diag.Diag = .{};
            if (opts.sql) |sql| {
                try q.initSource(alloc, .{ .sql = sql }, opts.limit, .{ .workers = opts.workers, .memory = opts.memory }, &tr, &dg);
            } else {
                try q.initSource(alloc, .{ .flags = opts.flags.? }, opts.limit, .{ .workers = opts.workers, .memory = opts.memory }, &tr, &dg);
            }
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = spine.jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return aw.toOwnedSlice();
        }
    };

    // 1. Exact edge cases across 1, 3, and 8 workers (verify JSONL matches exact rounded-once values & worker invariance).
    const esql = try std.fmt.allocPrint(
        a,
        "SELECT g, var_pop(v) AS vp, var_samp(v) AS vs, stddev_pop(v) AS sp, stddev_samp(v) AS ss, variance(v) AS vr, stddev(v) AS sd FROM '{s}' GROUP BY g ORDER BY g",
        .{p_edge},
    );
    defer a.free(esql);
    const e1 = try Helpers.runSpineJsonl(a, io, .{ .sql = esql, .output = null, .workers = 1, .memory = null, .explain = false, .summary = false });
    defer a.free(e1);
    for ([_]usize{ 3, 8 }) |workers| {
        const ew = try Helpers.runSpineJsonl(a, io, .{ .sql = esql, .output = null, .workers = workers, .memory = null, .explain = false, .summary = false });
        defer a.free(ew);
        try std.testing.expectEqualStrings(e1, ew);
    }
    try std.testing.expect(std.mem.indexOf(u8, e1, "\"g\":0,\"vp\":1,\"vs\":2,\"sp\":1,\"ss\":1.4142135623730951") != null);
    try std.testing.expect(std.mem.indexOf(u8, e1, "\"g\":1,\"vp\":1,\"vs\":2,\"sp\":1,\"ss\":1.4142135623730951") != null);
    try std.testing.expect(std.mem.indexOf(u8, e1, "\"g\":2,\"vp\":0,\"vs\":0,\"sp\":0,\"ss\":0") != null);
    try std.testing.expect(std.mem.indexOf(u8, e1, "\"g\":4,\"vp\":0.015555549727546728,\"vs\":0.023333324591320093,\"sp\":0.12472188952844937,\"ss\":0.1527524945502367") != null);
    try std.testing.expect(std.mem.indexOf(u8, e1, "\"g\":5,\"vp\":4,\"vs\":4.571428571428571,\"sp\":2,\"ss\":2.138089935299395") != null);

    // 2. Worker-invariance across all numeric types, NULL/NaN/Inf, FILTER, HAVING, ORDER BY, empty, and flags.
    const sql_cases = [_][]u8{
        try std.fmt.allocPrint(a, "SELECT g, var_samp(v) AS vs, var_pop(v) AS vp, stddev_samp(v) AS ss, stddev_pop(v) AS sp FROM '{s}' GROUP BY g ORDER BY g", .{p_num}),
        try std.fmt.allocPrint(a, "SELECT var_samp(i8) AS a, var_pop(i64) AS b, stddev_samp(u64) AS c, stddev_pop(fl) AS d, var_pop(d9) AS e, var_samp(d18) AS f, stddev_pop(d38) AS h FROM '{s}'", .{p_num}),
        try std.fmt.allocPrint(a, "SELECT var_samp(v) FILTER (WHERE g = 0) AS a, stddev_pop(i8) FILTER (WHERE g < 2) AS b, var_pop(v) FILTER (WHERE g < 0) AS e FROM '{s}'", .{p_num}),
        try std.fmt.allocPrint(a, "SELECT g, stddev(i8) AS sd FROM '{s}' GROUP BY g HAVING var_pop(i8) > 10 ORDER BY sd DESC, g", .{p_num}),
        try std.fmt.allocPrint(a, "SELECT var_samp(v) AS vs, var_pop(v) AS vp FROM '{s}' WHERE g < 0", .{p_num}),
    };
    defer for (sql_cases) |sql| a.free(sql);
    for (sql_cases) |sql| {
        const w1 = try Helpers.runSpineJsonl(a, io, .{ .sql = sql, .output = null, .workers = 1, .memory = null, .explain = false, .summary = false });
        defer a.free(w1);
        for ([_]usize{ 3, 8 }) |workers| {
            const ww = try Helpers.runSpineJsonl(a, io, .{ .sql = sql, .output = null, .workers = workers, .memory = null, .explain = false, .summary = false });
            defer a.free(ww);
            try std.testing.expectEqualStrings(w1, ww);
        }
    }

    // Flags binding matches SQL across workers.
    const fq: spine.FlagQuery = .{ .inputs = &.{p_edge}, .group_by = "g", .aggregate = "var_pop(v) AS vp, stddev_samp(v) AS ss" };
    const f1 = try Helpers.runSpineJsonl(a, io, .{ .flags = fq, .output = null, .workers = 1, .memory = null, .explain = false, .summary = false });
    defer a.free(f1);
    const f3 = try Helpers.runSpineJsonl(a, io, .{ .flags = fq, .output = null, .workers = 3, .memory = null, .explain = false, .summary = false });
    defer a.free(f3);
    try std.testing.expectEqualStrings(f1, f3);

    // Refusals matching today.
    for ([_]struct { path: []const u8, expr: []const u8, err: anyerror }{
        .{ .path = p_num, .expr = "var_pop(*)", .err = error.StarOnlyValidInCount },
        .{ .path = p_num, .expr = "var_samp(DISTINCT i8)", .err = error.DistinctNotSupported },
        .{ .path = p_num, .expr = "stddev(dt)", .err = error.UnsupportedAggType },
        .{ .path = p_num, .expr = "var_pop(b)", .err = error.UnsupportedAggType },
        .{ .path = p_num, .expr = "stddev_samp(s)", .err = error.UnsupportedAggType },
        .{ .path = p_int96, .expr = "var_samp(h)", .err = error.TypeMismatch },
    }) |bc| {
        const sql = try std.fmt.allocPrint(a, "SELECT {s} AS x FROM '{s}'", .{ bc.expr, bc.path });
        defer a.free(sql);
        try std.testing.expectError(bc.err, Helpers.runSpineJsonl(a, io, .{ .sql = sql, .output = null, .workers = 1, .memory = null, .explain = false, .summary = false }));
    }
}

test "spine cli: --explain with -j 16 and -o emits one JSON object and leaves output untouched" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);
    const in_path = try std.fs.path.join(a, &.{ dir_path, "in.parquet" });
    defer a.free(in_path);
    const missing_out = try std.fs.path.join(a, &.{ dir_path, "missing.parquet" });
    defer a.free(missing_out);
    const existing_out = try std.fs.path.join(a, &.{ dir_path, "existing.parquet" });
    defer a.free(existing_out);

    const src_bytes = try std.Io.Dir.cwd().readFileAlloc(io, "packaging/fixtures/tiny.parquet", a, .limited(16 << 20));
    defer a.free(src_bytes);
    try tmp.dir.writeFile(io, .{ .sub_path = "in.parquet", .data = src_bytes });
    const sentinel = "keep-existing-bytes\n";
    try tmp.dir.writeFile(io, .{ .sub_path = "existing.parquet", .data = sentinel });

    const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{in_path});
    defer a.free(sql);
    var transport: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer transport.deinit();
    var diag: zpq.core.diag.Diag = .{};

    // Case 1: missing output path is not created.
    var out1: std.Io.Writer.Allocating = .init(a);
    defer out1.deinit();
    try run(a, io, .{
        .sql = sql,
        .output = missing_out,
        .fsync = false,
        .workers = 16,
        .memory = null,
        .explain = true,
        .explain_out = &out1.writer,
        .summary = false,
    }, &transport, &diag);
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "missing.parquet", .{}));

    // Case 2: existing output file keeps its exact bytes.
    var out2: std.Io.Writer.Allocating = .init(a);
    defer out2.deinit();
    try run(a, io, .{
        .sql = sql,
        .output = existing_out,
        .fsync = false,
        .workers = 16,
        .memory = null,
        .explain = true,
        .explain_out = &out2.writer,
        .summary = false,
    }, &transport, &diag);
    const kept = try tmp.dir.readFileAlloc(io, "existing.parquet", a, .limited(1024));
    defer a.free(kept);
    try std.testing.expectEqualStrings(sentinel, kept);

    for ([_][]const u8{ out1.written(), out2.written() }) |bytes| {
        const parsed = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
        defer parsed.deinit();
        try std.testing.expect(parsed.value == .object);
        const obj = parsed.value.object;
        try std.testing.expectEqual(true, obj.get("ok").?.bool);
        try std.testing.expectEqual(true, obj.get("explain").?.bool);
        try std.testing.expectEqualStrings("spine", obj.get("engine").?.string);
        try std.testing.expectEqual(@as(i64, 16), obj.get("workers").?.integer);
    }
}

test "spine cli: Bloom filters (auto dictionary, --no-bloom-filters, --bloom-filter, filtered boundary, and refusals)" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    var transport: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer transport.deinit();

    // 1. Auto dictionary Bloom filters ON by default on newly encoded output,
    //    disabled by --no-bloom-filters, and identical bytes at -j1 and -j4.
    {
        const sql_enc = "SELECT cat, id + 1 AS v FROM 'ci/fixtures/parquet/bloom_keys.parquet'";
        const auto1 = try std.fs.path.join(a, &.{ dir_path, "auto_j1.parquet" });
        defer a.free(auto1);
        const auto4 = try std.fs.path.join(a, &.{ dir_path, "auto_j4.parquet" });
        defer a.free(auto4);
        const off1 = try std.fs.path.join(a, &.{ dir_path, "off_j1.parquet" });
        defer a.free(off1);

        var diag: zpq.core.diag.Diag = .{};
        try run(a, io, .{
            .sql = sql_enc,
            .output = auto1,
            .format = .parquet,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag);
        try run(a, io, .{
            .sql = sql_enc,
            .output = auto4,
            .format = .parquet,
            .fsync = false,
            .workers = 4,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag);
        try run(a, io, .{
            .sql = sql_enc,
            .output = off1,
            .format = .parquet,
            .bloom_filters_enabled = false,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag);

        const b_auto1 = try tmp.dir.readFileAlloc(io, "auto_j1.parquet", a, .limited(16 << 20));
        defer a.free(b_auto1);
        const b_auto4 = try tmp.dir.readFileAlloc(io, "auto_j4.parquet", a, .limited(16 << 20));
        defer a.free(b_auto4);
        const b_off1 = try tmp.dir.readFileAlloc(io, "off_j1.parquet", a, .limited(16 << 20));
        defer a.free(b_off1);

        try t.expectEqualSlices(u8, b_auto1, b_auto4);

        var ma = try zpq.core.parquet.metadata.open(a, b_auto1);
        defer ma.deinit(a);
        try t.expect(ma.row_groups.items.len > 0);
        // `cat` (24 distinct strings across 4000 rows) is dictionary-encoded -> gets an automatic Bloom filter.
        // `v` (all unique) is not dictionary-encoded -> no automatic Bloom filter.
        for (ma.row_groups.items) |rg| {
            try t.expect(rg.columns.items[0].meta_data.?.bloom_filter_offset != null);
            try t.expect(rg.columns.items[1].meta_data.?.bloom_filter_offset == null);
        }

        var mo = try zpq.core.parquet.metadata.open(a, b_off1);
        defer mo.deinit(a);
        for (mo.row_groups.items) |rg| for (rg.columns.items) |col| {
            try t.expect(col.meta_data.?.bloom_filter_offset == null);
        };
    }

    // 2. Plain copy of a file WITHOUT source Bloom filters creates NO automatic filters,
    //    while explicit --bloom-filter builds one for the named column (case-insensitive too) and matches across -j1/-j4.
    {
        const src_path = "ci/fixtures/parquet/group_order.parquet";
        const plain_out = try std.fs.path.join(a, &.{ dir_path, "plain_copy.parquet" });
        defer a.free(plain_out);
        const exp1 = try std.fs.path.join(a, &.{ dir_path, "exp_copy_j1.parquet" });
        defer a.free(exp1);
        const exp4 = try std.fs.path.join(a, &.{ dir_path, "exp_copy_j4.parquet" });
        defer a.free(exp4);
        const reenc = try std.fs.path.join(a, &.{ dir_path, "exp_reenc.parquet" });
        defer a.free(reenc);

        const sql_all = "SELECT * FROM '" ++ src_path ++ "'";
        var diag: zpq.core.diag.Diag = .{};
        try run(a, io, .{
            .sql = sql_all,
            .output = plain_out,
            .format = .parquet,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag);
        const specs = [_]zpq.engine.BloomSpec{.{ .column = "K", .fpp = 0.05 }};
        try run(a, io, .{
            .sql = sql_all,
            .output = exp1,
            .format = .parquet,
            .bloom_filters_enabled = false,
            .bloom_filters = &specs,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag);
        try run(a, io, .{
            .sql = sql_all,
            .output = exp4,
            .format = .parquet,
            .bloom_filters_enabled = false,
            .bloom_filters = &specs,
            .fsync = false,
            .workers = 4,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag);
        // Also test explicit --bloom-filter with --codec zstd (recompress path).
        try run(a, io, .{
            .sql = sql_all,
            .output = reenc,
            .format = .parquet,
            .codec = .ZSTD,
            .bloom_filters_enabled = false,
            .bloom_filters = &specs,
            .fsync = false,
            .workers = 2,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag);

        const b_plain = try tmp.dir.readFileAlloc(io, "plain_copy.parquet", a, .limited(16 << 20));
        defer a.free(b_plain);
        const b_exp1 = try tmp.dir.readFileAlloc(io, "exp_copy_j1.parquet", a, .limited(16 << 20));
        defer a.free(b_exp1);
        const b_exp4 = try tmp.dir.readFileAlloc(io, "exp_copy_j4.parquet", a, .limited(16 << 20));
        defer a.free(b_exp4);
        const b_reenc = try tmp.dir.readFileAlloc(io, "exp_reenc.parquet", a, .limited(16 << 20));
        defer a.free(b_reenc);

        try t.expectEqualSlices(u8, b_exp1, b_exp4);

        var mp = try zpq.core.parquet.metadata.open(a, b_plain);
        defer mp.deinit(a);
        for (mp.row_groups.items) |rg| for (rg.columns.items) |col| {
            try t.expect(col.meta_data.?.bloom_filter_offset == null);
        };

        for ([_][]const u8{ b_exp1, b_reenc }) |buf| {
            var me = try zpq.core.parquet.metadata.open(a, buf);
            defer me.deinit(a);
            for (me.row_groups.items) |rg| {
                var saw_k = false;
                for (rg.columns.items) |col| {
                    const name = col.meta_data.?.path_in_schema.items[0];
                    if (std.mem.eql(u8, name, "k")) {
                        saw_k = true;
                        try t.expect(col.meta_data.?.bloom_filter_offset != null);
                        try t.expect(col.meta_data.?.bloom_filter_length != null);
                    } else {
                        try t.expect(col.meta_data.?.bloom_filter_offset == null);
                    }
                }
                try t.expect(saw_k);
            }
        }
    }

    // 3. Filtered copy boundary: when rows are left out of RG 0 (`cat > 'a-0'` drops 'a-0' from RG 0 while RG 1..7
    //    have min 'a-1' > 'a-0' and match wholly), source RG 0's Bloom filter on `id` is NEVER carried over:
    //    - with --no-bloom-filters: RG 0 has no Bloom filters at all; RG 1..7 keep their carried source filters.
    //    - with auto Bloom filters: RG 0 has no Bloom filter on unique `id` (never carried), and a fresh filter on `cat`.
    {
        const flt_off = try std.fs.path.join(a, &.{ dir_path, "flt_off.parquet" });
        defer a.free(flt_off);
        const flt_auto = try std.fs.path.join(a, &.{ dir_path, "flt_auto.parquet" });
        defer a.free(flt_auto);
        const sql_flt = "SELECT * FROM 'ci/fixtures/parquet/bloom_keys.parquet' WHERE cat > 'a-0'";
        var diag: zpq.core.diag.Diag = .{};
        try run(a, io, .{
            .sql = sql_flt,
            .output = flt_off,
            .format = .parquet,
            .bloom_filters_enabled = false,
            .fsync = false,
            .workers = 2,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag);
        try run(a, io, .{
            .sql = sql_flt,
            .output = flt_auto,
            .format = .parquet,
            .bloom_filters_enabled = true,
            .fsync = false,
            .workers = 2,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag);

        const b_off = try tmp.dir.readFileAlloc(io, "flt_off.parquet", a, .limited(16 << 20));
        defer a.free(b_off);
        var mo = try zpq.core.parquet.metadata.open(a, b_off);
        defer mo.deinit(a);
        try t.expectEqual(@as(usize, 8), mo.row_groups.items.len);
        // RG 0 dropped 'a-0' (500 -> 333): must NOT carry source's Bloom filter when --no-bloom-filters is set.
        try t.expectEqual(@as(i64, 333), mo.row_groups.items[0].num_rows);
        for (mo.row_groups.items[0].columns.items) |col| {
            try t.expect(col.meta_data.?.bloom_filter_offset == null);
        }
        // RG 1..7 matched wholly: carried source Bloom filters on `id` intact.
        for (mo.row_groups.items[1..]) |rg| {
            try t.expectEqual(@as(i64, 500), rg.num_rows);
            try t.expect(rg.columns.items[0].meta_data.?.bloom_filter_offset != null);
        }

        const b_auto = try tmp.dir.readFileAlloc(io, "flt_auto.parquet", a, .limited(16 << 20));
        defer a.free(b_auto);
        var ma = try zpq.core.parquet.metadata.open(a, b_auto);
        defer ma.deinit(a);
        try t.expectEqual(@as(usize, 8), ma.row_groups.items.len);
        try t.expectEqual(@as(i64, 333), ma.row_groups.items[0].num_rows);
        // Unique `id` and `s` in partially-matched RG 0 must NOT carry source RG 0's filters.
        try t.expect(ma.row_groups.items[0].columns.items[0].meta_data.?.bloom_filter_offset == null);
        try t.expect(ma.row_groups.items[0].columns.items[1].meta_data.?.bloom_filter_offset == null);
        // Low-cardinality `cat` (col 2: 'm-0', 'z-0') gets a fresh automatic dictionary filter.
        try t.expect(ma.row_groups.items[0].columns.items[2].meta_data.?.bloom_filter_offset != null);
    }

    // 4. Refusals: non-Parquet, LIMIT, aggregate, unknown column, and unsupported types (INT96, LIST, FLBA DECIMAL).
    {
        const out_p = try std.fs.path.join(a, &.{ dir_path, "refuse.parquet" });
        defer a.free(out_p);
        const spec_id = [_]zpq.engine.BloomSpec{.{ .column = "id" }};
        const spec_missing = [_]zpq.engine.BloomSpec{.{ .column = "no_such_col" }};
        const spec_ts = [_]zpq.engine.BloomSpec{.{ .column = "ts" }};
        const spec_d38 = [_]zpq.engine.BloomSpec{.{ .column = "d38" }};
        const spec_bool = [_]zpq.engine.BloomSpec{.{ .column = "b" }};
        const spec_list = [_]zpq.engine.BloomSpec{.{ .column = "l.list.element" }};
        var diag: zpq.core.diag.Diag = .{};

        // Non-Parquet format -> BadArgs
        try t.expectError(error.BadArgs, run(a, io, .{
            .sql = "SELECT id FROM 'ci/fixtures/parquet/bloom_keys.parquet'",
            .output = out_p,
            .format = .jsonl,
            .bloom_filters = &spec_id,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag));

        // --limit -> BadArgs
        try t.expectError(error.BadArgs, run(a, io, .{
            .sql = "SELECT id FROM 'ci/fixtures/parquet/bloom_keys.parquet'",
            .limit = 5,
            .output = out_p,
            .format = .parquet,
            .bloom_filters = &spec_id,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag));

        // SQL LIMIT -> BadArgs
        try t.expectError(error.BadArgs, run(a, io, .{
            .sql = "SELECT id FROM 'ci/fixtures/parquet/bloom_keys.parquet' LIMIT 5",
            .output = out_p,
            .format = .parquet,
            .bloom_filters = &spec_id,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag));

        // Aggregate -> BloomFilterNeedsRows
        try t.expectError(error.BloomFilterNeedsRows, run(a, io, .{
            .sql = "SELECT count(*) AS id FROM 'ci/fixtures/parquet/bloom_keys.parquet'",
            .output = out_p,
            .format = .parquet,
            .bloom_filters = &spec_id,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag));

        // Unknown column -> UnknownColumn
        try t.expectError(error.UnknownColumn, run(a, io, .{
            .sql = "SELECT id FROM 'ci/fixtures/parquet/bloom_keys.parquet'",
            .output = out_p,
            .format = .parquet,
            .bloom_filters = &spec_missing,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag));

        // BOOLEAN -> BloomFilterUnsupportedColumn
        try t.expectError(error.BloomFilterUnsupportedColumn, run(a, io, .{
            .sql = "SELECT true AS b FROM 'ci/fixtures/parquet/bloom_keys.parquet'",
            .output = out_p,
            .format = .parquet,
            .bloom_filters = &spec_bool,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag));

        // FLBA DECIMAL and INT96 -> BloomFilterUnsupportedColumn
        try t.expectError(error.BloomFilterUnsupportedColumn, run(a, io, .{
            .sql = "SELECT * FROM 'ci/fixtures/parquet/decimal_exact.parquet'",
            .output = out_p,
            .format = .parquet,
            .bloom_filters = &spec_d38,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag));
        try t.expectError(error.BloomFilterUnsupportedColumn, run(a, io, .{
            .sql = "SELECT * FROM 'ci/fixtures/parquet/int96_year1.parquet'",
            .output = out_p,
            .format = .parquet,
            .bloom_filters = &spec_ts,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag));

        // LIST (repeated) -> BloomFilterUnsupportedColumn
        try t.expectError(error.BloomFilterUnsupportedColumn, run(a, io, .{
            .sql = "SELECT * FROM 'ci/fixtures/parquet/list_int64.parquet'",
            .output = out_p,
            .format = .parquet,
            .bloom_filters = &spec_list,
            .fsync = false,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &diag));
    }
}

test "spine cli: circular CTE refuses with CteCircular" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var transport: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer transport.deinit();
    var diag: zpq.core.diag.Diag = .{};
    try std.testing.expectError(error.CteCircular, run(a, io, .{
        .sql = "WITH c AS (SELECT * FROM c) SELECT * FROM c",
        .output = null,
        .fsync = false,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &transport, &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.detail.refused.get(), "reads itself") != null);
}

test "spine cli: sum, avg, and avg_state over BOOLEAN match today in SQL and flags" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const writeRg = struct {
        fn go(
            alloc: std.mem.Allocator,
            io_: std.Io,
            dir: std.Io.Dir,
            name: []const u8,
            schema: spine.contract.Schema,
            tiles: []const spine.contract.Tile,
            rg_rows: usize,
        ) !void {
            const ps = try spine.parquet.ParquetSink.init(alloc, schema, null);
            defer ps.deinit();
            ps.options.cuts.rows = rg_rows;
            const sink = ps.sink();
            for (tiles) |tl| try sink.write(sink.ctx, .{ .tile = tl });
            try sink.commit(sink.ctx);
            var f = try dir.createFile(io_, name, .{ .truncate = true });
            defer f.close(io_);
            try f.writeStreamingAll(io_, ps.committed);
        }
    }.go;

    const schema: spine.contract.Schema = &.{
        .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "b", .meaning = .boolean, .nullable = true },
    };
    const gs = [_]i64{ 0, 0, 0, 1, 1, 1, 2, 2, 2, 2, 3, 3 };
    const bs = [_]bool{ true, false, true, false, false, true, true, true, false, false, false, false };
    // Rows 2, 5, 10, 11 are NULL (g=3 is all-NULL).
    const valid = [_]u64{0b0011_1101_1011};
    try writeRg(a, io, tmp.dir, "bools.parquet", schema, &.{.{
        .len = gs.len,
        .columns = &.{
            .{ .data = .{ .int = @constCast(&gs) } },
            .{ .valid = &valid, .data = .{ .boolean = @constCast(&bs) } },
        },
    }}, 4);
    const p = try std.fmt.allocPrint(a, "{s}/bools.parquet", .{dir_path});
    defer a.free(p);

    const Helpers = struct {
        fn runSpineJsonl(alloc: std.mem.Allocator, io_: std.Io, opts: Options) ![]u8 {
            var tr: spine.Transport = .{ .gpa = alloc, .io = io_, .env = .empty };
            defer tr.deinit();
            var q: spine.Query = undefined;
            var dg: zpq.core.diag.Diag = .{};
            if (opts.sql) |sql| {
                try q.initSource(alloc, .{ .sql = sql }, opts.limit, .{ .workers = opts.workers }, &tr, &dg);
            } else {
                try q.initSource(alloc, .{ .flags = opts.flags.? }, opts.limit, .{ .workers = opts.workers }, &tr, &dg);
            }
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = spine.jsonl.Sink.initShape(q.schema(), q.shape(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return aw.toOwnedSlice();
        }

        fn runTodaySql(alloc: std.mem.Allocator, io_: std.Io, paths: []const []const u8, sql: []const u8) ![]u8 {
            var arena_ = std.heap.ArenaAllocator.init(alloc);
            defer arena_.deinit();
            const aa_ = arena_.allocator();
            const pq = try zpq.core.expr.sql_parser.parseSqlPlan(aa_, sql);
            defer pq.deinit(aa_);
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = alloc, .env = .empty, .io = io_ };
            var res = try zpq.engine.runQuery(ctx, .{
                .inputs = paths,
                .plan_source = try zpq.engine.meaning_plan.sqlSource(aa_, pq.syntax.?, pq.result_order),
                .select_cols = pq.select_cols,
                .text_output = .{ .format = .jsonl, .sink = &aw.writer },
                .parallelism = 1,
                .diag = &dg,
            });
            res.deinit(alloc);
            return aw.toOwnedSlice();
        }

        fn runTodayFlags(alloc: std.mem.Allocator, io_: std.Io, fq: spine.FlagQuery) ![]u8 {
            var arena_ = std.heap.ArenaAllocator.init(alloc);
            defer arena_.deinit();
            const aa_ = arena_.allocator();
            const parsed = try aa_.create(zpq.core.meaning.ParsedQuery);
            parsed.* = try zpq.core.meaning.ParsedQuery.parseFlags(aa_, .{
                .aggregate = fq.aggregate,
                .group_by = fq.group_by,
                .filter = fq.filter,
                .column_order = fq.column_order,
                .rules = zpq.core.meaning.Rules.flags,
            });
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = alloc, .env = .empty, .io = io_ };
            var res = try zpq.engine.runQuery(ctx, .{
                .inputs = fq.inputs,
                .plan_source = zpq.engine.meaning_plan.source(parsed),
                .text_output = .{ .format = .jsonl, .sink = &aw.writer },
                .parallelism = 1,
                .diag = &dg,
            });
            res.deinit(alloc);
            return aw.toOwnedSlice();
        }
    };

    const sql_cases = [_][]u8{
        try std.fmt.allocPrint(a, "SELECT sum(b) AS s, avg(b) AS m, avg_state(b) AS st, min(b) AS mn, max(b) AS mx, count(b) AS c FROM '{s}'", .{p}),
        try std.fmt.allocPrint(a, "SELECT g, sum(b) AS s, avg(b) AS m, avg_state(b) AS st FROM '{s}' GROUP BY g ORDER BY g", .{p}),
        try std.fmt.allocPrint(a, "SELECT sum(b) FILTER (WHERE g = 0) AS s0, avg(b) FILTER (WHERE g = 2) AS m2, sum(b) FILTER (WHERE g = 3) AS s3, avg(b) FILTER (WHERE g = 3) AS m3 FROM '{s}'", .{p}),
        try std.fmt.allocPrint(a, "SELECT sum(b) AS s, avg(b) AS m FROM '{s}' WHERE g < 0", .{p}),
        try std.fmt.allocPrint(a, "SELECT sum(b) AS s, avg(b) AS m FROM '{s}' WHERE g = 3", .{p}),
    };
    defer for (sql_cases) |sql| a.free(sql);

    for (sql_cases) |sql| {
        const want = try Helpers.runTodaySql(a, io, &.{p}, sql);
        defer a.free(want);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{ .sql = sql, .output = null, .workers = workers, .memory = null, .explain = false, .summary = false });
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    // Flags (--aggregate) match today for scalar and grouped.
    for ([_]spine.FlagQuery{
        .{ .inputs = &.{p}, .aggregate = "sum(b) AS s, avg(b) AS m, min(b) AS mn, max(b) AS mx, count(b) AS c" },
        .{ .inputs = &.{p}, .group_by = "g", .aggregate = "sum(b) AS s, avg(b) AS m" },
    }) |fq| {
        const want = try Helpers.runTodayFlags(a, io, fq);
        defer a.free(want);
        for ([_]usize{ 1, 3 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, .{ .flags = fq, .output = null, .workers = workers, .memory = null, .explain = false, .summary = false });
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    // Parquet output writes INT64 for sum(BOOLEAN) and DOUBLE for avg(BOOLEAN).
    {
        const sql = try std.fmt.allocPrint(a, "SELECT sum(b) AS s, avg(b) AS m FROM '{s}'", .{p});
        defer a.free(sql);
        const pq_path = try std.fmt.allocPrint(a, "{s}/out_bool.parquet", .{dir_path});
        defer a.free(pq_path);
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var dg: zpq.core.diag.Diag = .{};
        try run(a, io, .{ .sql = sql, .output = pq_path, .format = .parquet, .fsync = false, .workers = 2, .memory = null, .explain = false, .summary = false }, &tr, &dg);
        const bytes = try tmp.dir.readFileAlloc(io, "out_bool.parquet", a, .limited(1 << 20));
        defer a.free(bytes);
        var meta = try zpq.core.parquet.metadata.open(a, bytes);
        defer meta.deinit(a);
        try std.testing.expectEqual(@as(usize, 3), meta.schema.items.len);
        try std.testing.expectEqualStrings("s", meta.schema.items[1].name);
        try std.testing.expectEqual(zpq.core.schema.Type.INT64, meta.schema.items[1].type.?);
        try std.testing.expectEqualStrings("m", meta.schema.items[2].name);
        try std.testing.expectEqual(zpq.core.schema.Type.DOUBLE, meta.schema.items[2].type.?);
    }

    // Window sum/avg over BOOLEAN keep returning WindowArgumentType.
    for ([_][]const u8{
        "SELECT sum(b) OVER () AS s FROM '",
        "SELECT avg(b) OVER () AS m FROM '",
    }) |prefix| {
        const sql = try std.fmt.allocPrint(a, "{s}{s}'", .{ prefix, p });
        defer a.free(sql);
        try std.testing.expectError(error.WindowArgumentType, Helpers.runSpineJsonl(a, io, .{ .sql = sql, .output = null, .workers = 1, .memory = null, .explain = false, .summary = false }));
    }
}

test "spine cli: post-agg round(int, neg) matches today, checks overflow, and preserves plain/key refusals" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const writeRg = struct {
        fn go(
            alloc: std.mem.Allocator,
            io_: std.Io,
            dir: std.Io.Dir,
            name: []const u8,
            schema: spine.contract.Schema,
            tiles: []const spine.contract.Tile,
            rg_rows: usize,
        ) !void {
            const ps = try spine.parquet.ParquetSink.init(alloc, schema, null);
            defer ps.deinit();
            ps.options.cuts.rows = rg_rows;
            const sink = ps.sink();
            for (tiles) |tl| try sink.write(sink.ctx, .{ .tile = tl });
            try sink.commit(sink.ctx);
            var f = try dir.createFile(io_, name, .{ .truncate = true });
            defer f.close(io_);
            try f.writeStreamingAll(io_, ps.committed);
        }
    }.go;

    const schema: spine.contract.Schema = &.{
        .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "t8", .meaning = .{ .int = .{ .bits = 8, .signed = true } }, .nullable = false },
        .{ .name = "small", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "imax", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "b", .meaning = spine.contract.Meaning.int64, .nullable = false },
        .{ .name = "bmax", .meaning = spine.contract.Meaning.int64, .nullable = false },
    };
    const gs = [_]i64{ 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5 };
    const t8s = [_]i64{ 19, 100, 127, 1, -19, -100, 5, 5, 5, 5, 5, 5 };
    const smalls = [_]i64{ 3, -3, 15, 4, 2, 1, 0, 0, 0, 0, 0, 0 };
    const imaxs = [_]i64{ 10, 2147483647, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };
    const bs = [_]i64{ 1000, 19, 42, -5, 1, 2, 3, 4, 5, 6, 7, 8 };
    const bmaxs = [_]i64{ 10, std.math.maxInt(i64), 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };
    try writeRg(a, io, tmp.dir, "rnd.parquet", schema, &.{.{
        .len = gs.len,
        .columns = &.{
            .{ .data = .{ .int = @constCast(&gs) } },
            .{ .data = .{ .int = @constCast(&t8s) } },
            .{ .data = .{ .int = @constCast(&smalls) } },
            .{ .data = .{ .int = @constCast(&imaxs) } },
            .{ .data = .{ .int = @constCast(&bs) } },
            .{ .data = .{ .int = @constCast(&bmaxs) } },
        },
    }}, 4);
    const p = try std.fmt.allocPrint(a, "{s}/rnd.parquet", .{dir_path});
    defer a.free(p);

    const Helpers = struct {
        fn runSpineJsonl(alloc: std.mem.Allocator, io_: std.Io, sql: []const u8, workers: usize) ![]u8 {
            var tr: spine.Transport = .{ .gpa = alloc, .io = io_, .env = .empty };
            defer tr.deinit();
            var q: spine.Query = undefined;
            var dg: zpq.core.diag.Diag = .{};
            try q.initSource(alloc, .{ .sql = sql }, null, .{ .workers = workers }, &tr, &dg);
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = spine.jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return aw.toOwnedSlice();
        }

        fn runTodaySql(alloc: std.mem.Allocator, io_: std.Io, path: []const u8, sql: []const u8) ![]u8 {
            var arena_ = std.heap.ArenaAllocator.init(alloc);
            defer arena_.deinit();
            const aa_ = arena_.allocator();
            const pq = try zpq.core.expr.sql_parser.parseSqlPlan(aa_, sql);
            defer pq.deinit(aa_);
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = alloc, .env = .empty, .io = io_ };
            var res = try zpq.engine.runQuery(ctx, .{
                .inputs = &.{path},
                .plan_source = try zpq.engine.meaning_plan.sqlSource(aa_, pq.syntax.?, pq.result_order),
                .select_cols = pq.select_cols,
                .text_output = .{ .format = .jsonl, .sink = &aw.writer },
                .parallelism = 1,
                .diag = &dg,
            });
            res.deinit(alloc);
            return aw.toOwnedSlice();
        }
    };

    const sql_cases = [_][]u8{
        try std.fmt.allocPrint(a, "SELECT round(max(small), -1) AS a, round(max(imax), 0) AS c, round(count(*), -1) AS d, round(sum(small), -1) AS s FROM '{s}'", .{p}),
        try std.fmt.allocPrint(a, "SELECT round(max(b), -19) AS e19, round(max(b), -30) AS e30 FROM '{s}'", .{p}),
        try std.fmt.allocPrint(a, "SELECT g, round(max(t8), -2) AS b, round(max(small), -1) AS s FROM '{s}' WHERE g <> 1 GROUP BY g ORDER BY g", .{p}),
    };
    defer for (sql_cases) |sql| a.free(sql);

    for (sql_cases) |sql| {
        const want = try Helpers.runTodaySql(a, io, p, sql);
        defer a.free(want);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, sql, workers);
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    // Today caps literal digit counts at 1000 (`PostAggNotSupported`); spine rounds `-2147483648` to 0.
    {
        const sql = try std.fmt.allocPrint(a, "SELECT round(max(b), -2147483648) AS emin FROM '{s}'", .{p});
        defer a.free(sql);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, sql, workers);
            defer a.free(got);
            try std.testing.expectEqualStrings("{\"emin\":0}\n", got);
        }
    }

    // Overflow and preserved refusals.
    for ([_]struct { tmpl: []const u8, err: anyerror }{
        .{ .tmpl = "SELECT round(max(imax), -1) AS r FROM '{s}'", .err = error.IntegerOverflowRound },
        .{ .tmpl = "SELECT round(max(bmax), -1) AS r FROM '{s}'", .err = error.IntegerOverflowRound },
        .{ .tmpl = "SELECT round(max(t8), -1) AS r FROM '{s}' WHERE g = 1", .err = error.IntegerOverflowRound },
        .{ .tmpl = "SELECT round(small, -1) AS r FROM '{s}'", .err = error.TypeMismatch },
        .{ .tmpl = "SELECT round(small, -1) AS r FROM '{s}' GROUP BY small", .err = error.TypeMismatch },
        .{ .tmpl = "SELECT round(max(small), max(t8)) AS r FROM '{s}'", .err = error.TypeMismatch },
    }) |tc| {
        const sql = try std.mem.replaceOwned(u8, a, tc.tmpl, "{s}", p);
        defer a.free(sql);
        try std.testing.expectError(tc.err, Helpers.runSpineJsonl(a, io, sql, 1));
    }
}

test "spine cli: post-agg UINT64 arithmetic matches today, checks overflow, and preserves refusals" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const writeRg = struct {
        fn go(
            alloc: std.mem.Allocator,
            io_: std.Io,
            dir: std.Io.Dir,
            name: []const u8,
            schema: spine.contract.Schema,
            tiles: []const spine.contract.Tile,
            rg_rows: usize,
        ) !void {
            const ps = try spine.parquet.ParquetSink.init(alloc, schema, null);
            defer ps.deinit();
            ps.options.cuts.rows = rg_rows;
            const sink = ps.sink();
            for (tiles) |tl| try sink.write(sink.ctx, .{ .tile = tl });
            try sink.commit(sink.ctx);
            var f = try dir.createFile(io_, name, .{ .truncate = true });
            defer f.close(io_);
            try f.writeStreamingAll(io_, ps.committed);
        }
    }.go;

    const schema: spine.contract.Schema = &.{
        .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "u", .meaning = spine.contract.Meaning.uint64, .nullable = false },
        .{ .name = "i", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "d", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = false },
    };
    const max_u: i128 = std.math.maxInt(u64);
    const gs = [_]i64{ 0, 0, 0, 1, 1, 1 };
    const us = [_]i128{ max_u, max_u - 19, max_u - 10, max_u - 1, max_u - 5, max_u - 2 };
    const is_ = [_]i64{ 3, 19, 10, 1, 2, 5 };
    const ds = [_]i64{ 1900, 100, 200, 50, 25, 10 };
    try writeRg(a, io, tmp.dir, "u64.parquet", schema, &.{.{
        .len = gs.len,
        .columns = &.{
            .{ .data = .{ .int = @constCast(&gs) } },
            .{ .data = .{ .wide = @constCast(&us) } },
            .{ .data = .{ .int = @constCast(&is_) } },
            .{ .data = .{ .int = @constCast(&ds) } },
        },
    }}, 3);
    const p = try std.fmt.allocPrint(a, "{s}/u64.parquet", .{dir_path});
    defer a.free(p);

    const Helpers = struct {
        fn runSpineJsonl(alloc: std.mem.Allocator, io_: std.Io, sql: []const u8, workers: usize) ![]u8 {
            var tr: spine.Transport = .{ .gpa = alloc, .io = io_, .env = .empty };
            defer tr.deinit();
            var q: spine.Query = undefined;
            var dg: zpq.core.diag.Diag = .{};
            try q.initSource(alloc, .{ .sql = sql }, null, .{ .workers = workers }, &tr, &dg);
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = spine.jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return aw.toOwnedSlice();
        }

        fn runTodaySql(alloc: std.mem.Allocator, io_: std.Io, path: []const u8, sql: []const u8) ![]u8 {
            var arena_ = std.heap.ArenaAllocator.init(alloc);
            defer arena_.deinit();
            const aa_ = arena_.allocator();
            const pq = try zpq.core.expr.sql_parser.parseSqlPlan(aa_, sql);
            defer pq.deinit(aa_);
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = alloc, .env = .empty, .io = io_ };
            var res = try zpq.engine.runQuery(ctx, .{
                .inputs = &.{path},
                .plan_source = try zpq.engine.meaning_plan.sqlSource(aa_, pq.syntax.?, pq.result_order),
                .select_cols = pq.select_cols,
                .text_output = .{ .format = .jsonl, .sink = &aw.writer },
                .parallelism = 1,
                .diag = &dg,
            });
            res.deinit(alloc);
            return aw.toOwnedSlice();
        }
    };

    const sql_cases = [_][]u8{
        try std.fmt.allocPrint(a, "SELECT max(u) - 1 AS a, max(u) - min(u) AS b, max(u) - max(i) AS c, max(u) + max(i) AS d, max(u) + (-1) AS e, max(u) - 1.5 AS f, max(u) + max(d) AS gd, max(u) / 2 AS h, max(u) * 1 AS m1, max(u) * 0 AS m0, abs(max(u)) AS ab, round(min(u), -1) AS rn, nullif(max(u), 0) AS nf FROM '{s}'", .{p}),
        try std.fmt.allocPrint(a, "SELECT g, max(u) - 1 AS a, max(u) - min(u) AS b, max(u) + max(i) AS c FROM '{s}' GROUP BY g ORDER BY g", .{p}),
    };
    defer for (sql_cases) |sql| a.free(sql);

    for (sql_cases) |sql| {
        const want = try Helpers.runTodaySql(a, io, p, sql);
        defer a.free(want);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            const got = try Helpers.runSpineJsonl(a, io, sql, workers);
            defer a.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    // Overflows and preserved Unsigned64Operand refusals.
    for ([_]struct { tmpl: []const u8, err: anyerror }{
        .{ .tmpl = "SELECT max(u) + 1 AS r FROM '{s}'", .err = error.IntegerOverflowAdd },
        .{ .tmpl = "SELECT max(u) + max(u) AS r FROM '{s}'", .err = error.IntegerOverflowAdd },
        .{ .tmpl = "SELECT min(u) - max(u) AS r FROM '{s}'", .err = error.IntegerOverflowSub },
        .{ .tmpl = "SELECT -max(u) AS r FROM '{s}'", .err = error.IntegerOverflowSub },
        .{ .tmpl = "SELECT max(u) * 2 AS r FROM '{s}'", .err = error.IntegerOverflowMul },
        .{ .tmpl = "SELECT round(max(u), -1) AS r FROM '{s}'", .err = error.IntegerOverflowRound },
        .{ .tmpl = "SELECT u - 1 AS r FROM '{s}'", .err = error.Unsigned64Operand },
        .{ .tmpl = "SELECT u - 1.5 AS r FROM '{s}'", .err = error.Unsigned64Operand },
        .{ .tmpl = "SELECT u + 1 AS r FROM '{s}' GROUP BY u", .err = error.Unsigned64Operand },
        .{ .tmpl = "SELECT m - 1 AS r FROM (SELECT max(u) AS m FROM '{s}')", .err = error.Unsigned64Operand },
        .{ .tmpl = "SELECT max(u) // 2 AS r FROM '{s}'", .err = error.Unsigned64Operand },
        .{ .tmpl = "SELECT max(u) % 10 AS r FROM '{s}'", .err = error.Unsigned64Operand },
        .{ .tmpl = "SELECT CAST(max(u) AS DOUBLE) AS r FROM '{s}'", .err = error.Unsigned64Operand },
    }) |tc| {
        const sql = try std.mem.replaceOwned(u8, a, tc.tmpl, "{s}", p);
        defer a.free(sql);
        try std.testing.expectError(tc.err, Helpers.runSpineJsonl(a, io, sql, 1));
    }
}

test "spine cli: post-agg u64 and round survive HAVING pushdown, windows, HAVING conditions, QUALIFY, and CASE" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const writeRg = struct {
        fn go(
            alloc: std.mem.Allocator,
            io_: std.Io,
            dir: std.Io.Dir,
            name: []const u8,
            schema: spine.contract.Schema,
            tile: spine.contract.Tile,
        ) !void {
            const ps = try spine.parquet.ParquetSink.init(alloc, schema, null);
            defer ps.deinit();
            const sink = ps.sink();
            try sink.write(sink.ctx, .{ .tile = tile });
            try sink.commit(sink.ctx);
            var f = try dir.createFile(io_, name, .{ .truncate = true });
            defer f.close(io_);
            try f.writeStreamingAll(io_, ps.committed);
        }
    }.go;

    const schema1: spine.contract.Schema = &.{
        .{ .name = "u", .meaning = spine.contract.Meaning.uint64, .nullable = false },
        .{ .name = "i", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
    };
    const u_row = [_]i128{10};
    const i_row = [_]i64{16};
    const g_row = [_]i64{1};
    try writeRg(a, io, tmp.dir, "t.parquet", schema1, .{
        .len = 1,
        .columns = &.{
            .{ .data = .{ .wide = @constCast(&u_row) } },
            .{ .data = .{ .int = @constCast(&i_row) } },
            .{ .data = .{ .int = @constCast(&g_row) } },
        },
    });
    const t = try std.fmt.allocPrint(a, "{s}/t.parquet", .{dir_path});
    defer a.free(t);

    const schema2: spine.contract.Schema = &.{
        .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "u", .meaning = spine.contract.Meaning.uint64, .nullable = true },
    };
    const g_edge = [_]i64{ 0, 1 };
    const u_edge = [_]i128{ 0, std.math.maxInt(u64) };
    const v_edge = [_]u64{0b10};
    try writeRg(a, io, tmp.dir, "edge.parquet", schema2, .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = @constCast(&g_edge) } },
            .{ .valid = &v_edge, .data = .{ .wide = @constCast(&u_edge) } },
        },
    });
    const edge = try std.fmt.allocPrint(a, "{s}/edge.parquet", .{dir_path});
    defer a.free(edge);

    const Helpers = struct {
        fn runSpineJsonl(alloc: std.mem.Allocator, io_: std.Io, sql: []const u8, workers: usize) ![]u8 {
            return runSpineJsonlScan(alloc, io_, sql, workers, false);
        }

        fn runSpineJsonlScan(alloc: std.mem.Allocator, io_: std.Io, sql: []const u8, workers: usize, scan_all: bool) ![]u8 {
            var tr: spine.Transport = .{ .gpa = alloc, .io = io_, .env = .empty };
            defer tr.deinit();
            var q: spine.Query = undefined;
            var dg: zpq.core.diag.Diag = .{};
            try q.initSource(alloc, .{ .sql = sql }, null, .{ .workers = workers, .scan_all = scan_all }, &tr, &dg);
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = spine.jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return aw.toOwnedSlice();
        }
    };

    const Case = struct { tmpl: []const u8, want: []const u8, path: []const u8 };
    const ok_cases = [_]Case{
        // All 6 HAVING orders for Astra #1 (`max(u) - 1`).
        .{ .tmpl = "SELECT max(u)-1 AS r FROM '{s}' GROUP BY g HAVING count(*)>0 AND g>0 AND max(i)>0", .want = "{\"r\":9}\n", .path = t },
        .{ .tmpl = "SELECT max(u)-1 AS r FROM '{s}' GROUP BY g HAVING count(*)>0 AND max(i)>0 AND g>0", .want = "{\"r\":9}\n", .path = t },
        .{ .tmpl = "SELECT max(u)-1 AS r FROM '{s}' GROUP BY g HAVING g>0 AND count(*)>0 AND max(i)>0", .want = "{\"r\":9}\n", .path = t },
        .{ .tmpl = "SELECT max(u)-1 AS r FROM '{s}' GROUP BY g HAVING g>0 AND max(i)>0 AND count(*)>0", .want = "{\"r\":9}\n", .path = t },
        .{ .tmpl = "SELECT max(u)-1 AS r FROM '{s}' GROUP BY g HAVING max(i)>0 AND count(*)>0 AND g>0", .want = "{\"r\":9}\n", .path = t },
        .{ .tmpl = "SELECT max(u)-1 AS r FROM '{s}' GROUP BY g HAVING max(i)>0 AND g>0 AND count(*)>0", .want = "{\"r\":9}\n", .path = t },
        // All 6 HAVING orders for Astra #2 (`round(max(i), -1)`).
        .{ .tmpl = "SELECT round(max(i),-1) AS r FROM '{s}' GROUP BY g HAVING count(*)>0 AND g>0 AND max(i)>0", .want = "{\"r\":20}\n", .path = t },
        .{ .tmpl = "SELECT round(max(i),-1) AS r FROM '{s}' GROUP BY g HAVING count(*)>0 AND max(i)>0 AND g>0", .want = "{\"r\":20}\n", .path = t },
        .{ .tmpl = "SELECT round(max(i),-1) AS r FROM '{s}' GROUP BY g HAVING g>0 AND count(*)>0 AND max(i)>0", .want = "{\"r\":20}\n", .path = t },
        .{ .tmpl = "SELECT round(max(i),-1) AS r FROM '{s}' GROUP BY g HAVING g>0 AND max(i)>0 AND count(*)>0", .want = "{\"r\":20}\n", .path = t },
        .{ .tmpl = "SELECT round(max(i),-1) AS r FROM '{s}' GROUP BY g HAVING max(i)>0 AND count(*)>0 AND g>0", .want = "{\"r\":20}\n", .path = t },
        .{ .tmpl = "SELECT round(max(i),-1) AS r FROM '{s}' GROUP BY g HAVING max(i)>0 AND g>0 AND count(*)>0", .want = "{\"r\":20}\n", .path = t },
        // Astra #3 & #5: windows beside post-agg expression.
        .{ .tmpl = "SELECT max(u)-1 AS r, row_number() OVER () AS n FROM '{s}'", .want = "{\"r\":9,\"n\":1}\n", .path = t },
        .{ .tmpl = "SELECT round(max(i),-1) AS r, row_number() OVER () AS n FROM '{s}'", .want = "{\"r\":20,\"n\":1}\n", .path = t },
        // Astra #4 & #6: post-agg expressions in HAVING (alone and reordered with key/agg filters).
        .{ .tmpl = "SELECT max(u) AS m FROM '{s}' HAVING max(u)-1>0", .want = "{\"m\":10}\n", .path = t },
        .{ .tmpl = "SELECT max(u) AS m FROM '{s}' HAVING max(u)-1>9", .want = "", .path = t },
        .{ .tmpl = "SELECT max(u) AS m FROM '{s}' GROUP BY g HAVING g>0 AND max(u)-1>0", .want = "{\"m\":10}\n", .path = t },
        .{ .tmpl = "SELECT max(u) AS m FROM '{s}' GROUP BY g HAVING max(u)-1>0 AND g>0", .want = "{\"m\":10}\n", .path = t },
        .{ .tmpl = "SELECT max(u) AS m FROM '{s}' GROUP BY g HAVING count(*)>0 AND max(u)-1>0 AND g>0", .want = "{\"m\":10}\n", .path = t },
        .{ .tmpl = "SELECT round(max(i),-1) AS r FROM '{s}' HAVING round(max(i),-1)=20", .want = "{\"r\":20}\n", .path = t },
        .{ .tmpl = "SELECT round(max(i),-1) AS r FROM '{s}' HAVING round(max(i),-1)=10", .want = "", .path = t },
        .{ .tmpl = "SELECT round(max(i),-1) AS r FROM '{s}' GROUP BY g HAVING g>0 AND round(max(i),-1)=20", .want = "{\"r\":20}\n", .path = t },
        .{ .tmpl = "SELECT round(max(i),-1) AS r FROM '{s}' GROUP BY g HAVING round(max(i),-1)=20 AND g>0", .want = "{\"r\":20}\n", .path = t },
        .{ .tmpl = "SELECT round(max(i),-1) AS r FROM '{s}' GROUP BY g HAVING count(*)>0 AND round(max(i),-1)=20 AND g>0", .want = "{\"r\":20}\n", .path = t },
        // Negation, IN, IS NOT NULL, decimal promotion, and NULL handling.
        .{ .tmpl = "SELECT max(u) AS m FROM '{s}' HAVING NOT (max(u)-1<5)", .want = "{\"m\":10}\n", .path = t },
        .{ .tmpl = "SELECT max(u) AS m FROM '{s}' HAVING (max(u)-1) IN (8, 9)", .want = "{\"m\":10}\n", .path = t },
        .{ .tmpl = "SELECT max(u) AS m FROM '{s}' HAVING (max(u)-1) IS NOT NULL", .want = "{\"m\":10}\n", .path = t },
        .{ .tmpl = "SELECT max(u) AS m FROM '{s}' HAVING max(u)-1.5>0", .want = "{\"m\":10}\n", .path = t },
        .{ .tmpl = "SELECT max(u) AS m FROM '{s}' WHERE g=0 GROUP BY g HAVING NOT (max(u)-1<5)", .want = "", .path = edge },
        // QUALIFY and CASE WHEN.
        .{ .tmpl = "SELECT max(u) AS m, row_number() OVER () AS n FROM '{s}' QUALIFY max(u)-1>0", .want = "{\"m\":10,\"n\":1}\n", .path = t },
        .{ .tmpl = "SELECT max(i) AS m, row_number() OVER () AS n FROM '{s}' QUALIFY round(max(i),-1)=20", .want = "{\"m\":16,\"n\":1}\n", .path = t },
        .{ .tmpl = "SELECT CASE WHEN max(u)-1>0 THEN 1 ELSE 0 END AS c FROM '{s}'", .want = "{\"c\":1}\n", .path = t },
        .{ .tmpl = "SELECT CASE WHEN round(max(i),-1)=20 THEN 1 ELSE 0 END AS c FROM '{s}'", .want = "{\"c\":1}\n", .path = t },
    };
    for (ok_cases) |tc| {
        const sql = try std.mem.replaceOwned(u8, a, tc.tmpl, "{s}", tc.path);
        defer a.free(sql);
        const got = try Helpers.runSpineJsonl(a, io, sql, 1);
        defer a.free(got);
        try std.testing.expectEqualStrings(tc.want, got);
    }

    // Overflow in HAVING (`maxInt(u64) + 1`).
    {
        const sql = try std.fmt.allocPrint(a, "SELECT max(u) AS m FROM '{s}' WHERE g=1 GROUP BY g HAVING max(u)+1>0", .{edge});
        defer a.free(sql);
        try std.testing.expectError(error.IntegerOverflowAdd, Helpers.runSpineJsonl(a, io, sql, 1));
    }

    // A comparison with a bare NULL is NULL whatever stands beside it, so that isn't worked out and can't fail, in HAVING,
    // WHERE and FILTER alike. Beside a value, or a NULL with a type, it is worked out, and does (workers 1 and 3, scan_all).
    {
        const null_cmp_schema: spine.contract.Schema = &.{
            .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
            .{ .name = "u", .meaning = spine.contract.Meaning.uint64, .nullable = false },
        };
        const ng = [_]i64{ 1, 2 };
        const nu = [_]i128{ 10, std.math.maxInt(u64) };
        try writeRg(a, io, tmp.dir, "null_cmp.parquet", null_cmp_schema, .{
            .len = 2,
            .columns = &.{
                .{ .data = .{ .int = @constCast(&ng) } },
                .{ .data = .{ .wide = @constCast(&nu) } },
            },
        });
        const null_cmp = try std.fmt.allocPrint(a, "{s}/null_cmp.parquet", .{dir_path});
        defer a.free(null_cmp);

        for ([_][]const u8{
            "SELECT g FROM '{s}' GROUP BY g HAVING max(u)+1 = CAST(NULL AS BIGINT)",
            "SELECT g FROM '{s}' GROUP BY g HAVING (max(u)+1) IN (11, NULL)",
            "SELECT g FROM '{s}' GROUP BY g HAVING (max(u)+1) NOT IN (11, NULL)",
            "SELECT g FROM '{s}' GROUP BY g HAVING NOT ((max(u)+1) IN (1, NULL))",
            "SELECT g FROM '{s}' WHERE g + 9223372036854775807 IN (1, NULL)",
            "SELECT count(*) FILTER (WHERE g + 9223372036854775807 IN (1, NULL)) AS n FROM '{s}'",
        }) |tmpl| {
            const sql = try std.mem.replaceOwned(u8, a, tmpl, "{s}", null_cmp);
            defer a.free(sql);
            for ([_]usize{ 1, 3 }) |workers| {
                try std.testing.expectError(error.IntegerOverflowAdd, Helpers.runSpineJsonlScan(a, io, sql, workers, true));
            }
        }

        for ([_]struct { tmpl: []const u8, want: []const u8 }{
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING max(u)+1 = NULL OR g=2", .want = "{\"g\":2}\n" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING max(u)+1 = NULL", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING NULL = max(u)+1", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING NOT (max(u)+1 = NULL)", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING (CASE WHEN max(u)+1>0 THEN 'a' ELSE 'b' END) LIKE NULL", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING (max(u)+1) IN (NULL)", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING (max(u)+1) NOT IN (NULL)", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING NULL IN (max(u)+1)", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING max(g) + 9223372036854775807 = NULL OR g=2", .want = "{\"g\":2}\n" },
            .{ .tmpl = "SELECT g FROM '{s}' WHERE g + 9223372036854775807 = NULL OR g=2", .want = "{\"g\":2}\n" },
            .{ .tmpl = "SELECT g FROM '{s}' WHERE g + 9223372036854775807 NOT IN (NULL)", .want = "" },
            .{ .tmpl = "SELECT count(*) FILTER (WHERE g + 9223372036854775807 = NULL OR g=2) AS n FROM '{s}'", .want = "{\"n\":1}\n" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING max(u)-1 = NULL", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING NULL = max(u)-1", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING NOT (max(u)-1 = NULL)", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING max(u)-1 = NULL OR g=2", .want = "{\"g\":2}\n" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING (CASE WHEN max(u)-1>0 THEN 'a' ELSE 'b' END) LIKE NULL", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING (max(u)-1) IN (NULL)", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING (max(u)-1) NOT IN (NULL)", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING (max(u)-1) IN (9, NULL)", .want = "{\"g\":1}\n" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING (max(u)-1) NOT IN (9, NULL)", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING NOT ((max(u)-1) IN (9, NULL))", .want = "" },
        }) |tc| {
            const sql = try std.mem.replaceOwned(u8, a, tc.tmpl, "{s}", null_cmp);
            defer a.free(sql);
            for ([_]usize{ 1, 3 }) |workers| {
                const got = try Helpers.runSpineJsonlScan(a, io, sql, workers, true);
                defer a.free(got);
                try std.testing.expectEqualStrings(tc.want, got);
            }
        }
    }

    // Beside a FLOAT an integer is a FLOAT, as in DuckDB and in WHERE: 16777217 rounds to 16777216. Beside a DOUBLE it isn't.
    // Beside a number a BOOLEAN is 1 or 0.
    {
        const f32_schema: spine.contract.Schema = &.{
            .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
            .{ .name = "u", .meaning = spine.contract.Meaning.uint64, .nullable = false },
            .{ .name = "f", .meaning = spine.contract.Meaning.float32, .nullable = false },
        };
        const fg = [_]i64{1};
        const fu = [_]i128{16777218};
        const ff = [_]f64{16777216.0};
        try writeRg(a, io, tmp.dir, "f32_cmp.parquet", f32_schema, .{
            .len = 1,
            .columns = &.{
                .{ .data = .{ .int = @constCast(&fg) } },
                .{ .data = .{ .wide = @constCast(&fu) } },
                .{ .data = .{ .double = @constCast(&ff) } },
            },
        });
        const f32_cmp = try std.fmt.allocPrint(a, "{s}/f32_cmp.parquet", .{dir_path});
        defer a.free(f32_cmp);

        for ([_]struct { tmpl: []const u8, want: []const u8 }{
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING max(u)-1 = max(f)", .want = "{\"g\":1}\n" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING max(f) = max(u)-1", .want = "{\"g\":1}\n" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING max(u)-1 > max(f)", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING max(f) < max(u)-1", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING (max(u)-1) IN (max(f), 1)", .want = "{\"g\":1}\n" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING max(u)-1 = coalesce(max(f), max(f))", .want = "{\"g\":1}\n" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING max(u)-1 > coalesce(max(f), max(f))", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING max(u)-1 > CAST(max(f) AS DOUBLE)", .want = "{\"g\":1}\n" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING max(u)-1 = true", .want = "" },
            .{ .tmpl = "SELECT g FROM '{s}' GROUP BY g HAVING max(u)-16777217 = true", .want = "{\"g\":1}\n" },
        }) |tc| {
            const sql = try std.mem.replaceOwned(u8, a, tc.tmpl, "{s}", f32_cmp);
            defer a.free(sql);
            const got = try Helpers.runSpineJsonl(a, io, sql, 1);
            defer a.free(got);
            try std.testing.expectEqualStrings(tc.want, got);
        }
    }
    // Negative tests: window outputs, group keys, and derived-table columns are never marked `from_agg`.
    for ([_]struct { tmpl: []const u8, err: anyerror }{
        .{ .tmpl = "SELECT max(u) OVER () - 1 AS r FROM '{s}'", .err = error.Unsigned64Operand },
        .{ .tmpl = "SELECT round(max(i) OVER (), -1) AS r FROM '{s}'", .err = error.TypeMismatch },
        .{ .tmpl = "SELECT max(u) AS m, max(max(u)) OVER () - 1 AS r FROM '{s}'", .err = error.Unsigned64Operand },
        .{ .tmpl = "SELECT round(max(i), -1) AS a, round(sum(max(i)) OVER (), -1) AS b FROM '{s}'", .err = error.TypeMismatch },
        .{ .tmpl = "SELECT u, count(*) AS c FROM '{s}' GROUP BY u HAVING u - 1 > 0", .err = error.Unsigned64Operand },
        .{ .tmpl = "SELECT g, count(*) AS c FROM '{s}' GROUP BY g HAVING round(g, -1) > 0", .err = error.TypeMismatch },
        .{ .tmpl = "SELECT * FROM (SELECT max(u) AS m FROM '{s}') sub WHERE m - 1 > 0", .err = error.Unsigned64Operand },
        .{ .tmpl = "SELECT * FROM (SELECT max(i) AS m FROM '{s}') sub WHERE round(m, -1) > 0", .err = error.TypeMismatch },
    }) |tc| {
        const sql = try std.mem.replaceOwned(u8, a, tc.tmpl, "{s}", t);
        defer a.free(sql);
        try std.testing.expectError(tc.err, Helpers.runSpineJsonl(a, io, sql, 1));
    }
}

test "spine cli: twelve written Parquet queries match today's engine metadata field by field" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    // Build a multi-type input Parquet file with custom root name `"duckdb_schema"`, INT_32 (required & optional),
    // local TIMESTAMP_MICROS, UTC TIMESTAMP_MICROS, DATE, UTF8 STRING, DOUBLE, DECIMAL(12,2), and BOOLEAN.
    const in_name = "meta_src.parquet";
    const in_path = try std.fs.path.join(a, &.{ dir_path, in_name });
    defer a.free(in_path);
    {
        const n: usize = 200;
        const S = zpq.core.schema;
        const elems = [_]S.SchemaElement{
            .{ .type = null, .type_length = null, .repetition_type = null, .name = "duckdb_schema", .num_children = 9, .scale = null, .precision = null, .field_id = null },
            .{ .type = .INT32, .type_length = null, .repetition_type = .REQUIRED, .name = "i32_col", .num_children = null, .converted_type = .INT_32, .logical_type = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = true } }, .scale = null, .precision = null, .field_id = null },
            .{ .type = .INT32, .type_length = null, .repetition_type = .OPTIONAL, .name = "i32_opt", .num_children = null, .converted_type = .INT_32, .logical_type = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = true } }, .scale = null, .precision = null, .field_id = null },
            .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "ts_local", .num_children = null, .converted_type = .TIMESTAMP_MICROS, .logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = .{ .MICROS = .{} } } }, .scale = null, .precision = null, .field_id = null },
            .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "ts_utc", .num_children = null, .converted_type = .TIMESTAMP_MICROS, .logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } }, .scale = null, .precision = null, .field_id = null },
            .{ .type = .INT32, .type_length = null, .repetition_type = .REQUIRED, .name = "d", .num_children = null, .converted_type = .DATE, .logical_type = .{ .DATE = .{} }, .scale = null, .precision = null, .field_id = null },
            .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "s", .num_children = null, .converted_type = .UTF8, .logical_type = .{ .STRING = .{} }, .scale = null, .precision = null, .field_id = null },
            .{ .type = .DOUBLE, .type_length = null, .repetition_type = .REQUIRED, .name = "f", .num_children = null, .scale = null, .precision = null, .field_id = null },
            .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "dec", .num_children = null, .converted_type = .DECIMAL, .logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = 12 } }, .scale = 2, .precision = 12, .field_id = null },
            .{ .type = .BOOLEAN, .type_length = null, .repetition_type = .REQUIRED, .name = "b", .num_children = null, .scale = null, .precision = null, .field_id = null },
        };
        const out_schema: spine.contract.Schema = &.{
            .{ .name = "i32_col", .meaning = .{ .int = .{ .bits = 32, .signed = true } }, .nullable = false },
            .{ .name = "i32_opt", .meaning = .{ .int = .{ .bits = 32, .signed = true } }, .nullable = true },
            .{ .name = "ts_local", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } }, .nullable = false },
            .{ .name = "ts_utc", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = true } }, .nullable = false },
            .{ .name = "d", .meaning = .date, .nullable = false },
            .{ .name = "s", .meaning = .text, .nullable = false },
            .{ .name = "f", .meaning = spine.contract.Meaning.float64, .nullable = false },
            .{ .name = "dec", .meaning = .{ .decimal = .{ .precision = 12, .scale = 2 } }, .nullable = false },
            .{ .name = "b", .meaning = .boolean, .nullable = false },
        };
        const leaves = [_]spine.parquet.Layout.Leaf{
            .{ .slot = 0, .element = 1, .path = &.{"i32_col"}, .nullable = false },
            .{ .slot = 1, .element = 2, .path = &.{"i32_opt"}, .nullable = true },
            .{ .slot = 2, .element = 3, .path = &.{"ts_local"}, .nullable = false },
            .{ .slot = 3, .element = 4, .path = &.{"ts_utc"}, .nullable = false },
            .{ .slot = 4, .element = 5, .path = &.{"d"}, .nullable = false },
            .{ .slot = 5, .element = 6, .path = &.{"s"}, .nullable = false },
            .{ .slot = 6, .element = 7, .path = &.{"f"}, .nullable = false },
            .{ .slot = 7, .element = 8, .path = &.{"dec"}, .nullable = false },
            .{ .slot = 8, .element = 9, .path = &.{"b"}, .nullable = false },
        };
        var i32s: [n]i64 = undefined;
        var i32_opts: [n]i64 = undefined;
        var valid_opt: [(n + 63) / 64]u64 = @splat(0);
        var ts_loc: [n]i64 = undefined;
        var ts_u: [n]i64 = undefined;
        var ds: [n]i64 = undefined;
        var ss: [n][]const u8 = undefined;
        var fs: [n]f64 = undefined;
        var decs: [n]i64 = undefined;
        var bs: [n]bool = undefined;
        const cats = [_][]const u8{ "alpha", "beta", "gamma", "delta" };
        for (0..n) |i| {
            i32s[i] = @intCast(i % 20);
            i32_opts[i] = @intCast(i);
            if (i % 5 != 0) valid_opt[i / 64] |= @as(u64, 1) << @intCast(i % 64);
            ts_loc[i] = 1_700_000_000_000_000 + @as(i64, @intCast(i)) * 1_000_000;
            ts_u[i] = 1_700_000_000_000_000 + @as(i64, @intCast(i)) * 1_000_000;
            ds[i] = 19_000 + @as(i64, @intCast(i % 30));
            ss[i] = cats[i % cats.len];
            fs[i] = @as(f64, @floatFromInt(i)) * 0.5;
            decs[i] = @as(i64, @intCast(i)) * 100 + 25;
            bs[i] = (i % 2) == 0;
        }
        const ps = try spine.parquet.ParquetSink.init(a, out_schema, .{ .elements = &elems, .leaves = &leaves });
        defer ps.deinit();
        ps.options.dictionary_bloom = false;
        const s = ps.sink();
        try s.write(s.ctx, .{ .tile = .{
            .len = n,
            .columns = &.{
                .{ .data = .{ .int = &i32s } },
                .{ .valid = &valid_opt, .data = .{ .int = &i32_opts } },
                .{ .data = .{ .int = &ts_loc } },
                .{ .data = .{ .int = &ts_u } },
                .{ .data = .{ .int = &ds } },
                .{ .data = .{ .bytes = &ss } },
                .{ .data = .{ .double = &fs } },
                .{ .data = .{ .int = &decs } },
                .{ .data = .{ .boolean = &bs } },
            },
        } });
        try s.commit(s.ctx);
        var f = try tmp.dir.createFile(io, in_name, .{ .truncate = true });
        defer f.close(io);
        try f.writeStreamingAll(io, ps.committed);
    }

    // Also write a small CSV fixture with local & UTC timestamps, date, integer, and string for CSV->Parquet parity.
    const csv_name = "meta_src.csv";
    const csv_path = try std.fs.path.join(a, &.{ dir_path, csv_name });
    defer a.free(csv_path);
    try tmp.dir.writeFile(io, .{
        .sub_path = csv_name,
        .data = "id,ts_local,ts_utc,d,s\n1,2024-01-02 03:04:05,2024-01-02T03:04:05Z,2024-01-02,alpha\n2,2024-06-15 12:30:00,2024-06-15T12:30:00Z,2024-06-15,beta\n",
    });

    const Case = struct {
        label: []const u8,
        sql: ?[]const u8 = null,
        use_csv: bool = false,
        columns: ?[]const []const u8 = null,
        codec: ?zpq.core.schema.CompressionCodec = null,
        bloom_filters_enabled: bool = true,
        bloom_filters: []const zpq.engine.BloomSpec = &.{},
    };
    const col_subset = [_][]const u8{ "i32_col", "ts_local", "s" };
    const bf_i32 = [_]zpq.engine.BloomSpec{.{ .column = "i32_col", .fpp = 0.05 }};
    const cases = [_]Case{
        .{ .label = "01_plain_copy", .sql = "SELECT * FROM '{s}'" },
        .{ .label = "02_recompress_zstd", .sql = "SELECT * FROM '{s}'", .codec = .ZSTD },
        .{ .label = "03_projected_columns", .columns = &col_subset },
        .{ .label = "04_filtered_rows", .sql = "SELECT * FROM '{s}' WHERE i32_col >= 10" },
        .{ .label = "05_literals_and_exprs", .sql = "SELECT 'a' AS tag, 1 AS n, 1.5 AS x, true AS flag, NULL AS nil, i32_col + 1 AS plus1, i32_opt + 1 AS opt_plus1, date_trunc('hour', ts_local) AS trunc_ts FROM '{s}'" },
        .{ .label = "06_group_by_int32_key", .sql = "SELECT i32_col, i32_opt, count(*) AS n, min(ts_local) AS min_ts, max(s) AS max_s FROM '{s}' GROUP BY i32_col, i32_opt" },
        .{ .label = "07_scalar_aggregate", .sql = "SELECT count(*) AS n, sum(i32_col) AS total, min(d) AS first_d, max(ts_utc) AS last_ts FROM '{s}'" },
        .{ .label = "08_explicit_select", .sql = "SELECT i32_col, ts_local, ts_utc, d, s, dec, b FROM '{s}'" },
        .{ .label = "09_csv_to_parquet", .sql = "SELECT * FROM '{s}'", .use_csv = true },
        .{ .label = "10_coalesce_and_case", .sql = "SELECT COALESCE(i32_opt, 0) AS filled, CASE WHEN b THEN 'yes' ELSE 'no' END AS yn FROM '{s}'" },
        .{ .label = "11_no_bloom_filters", .sql = "SELECT i32_col, s, ts_local FROM '{s}'", .bloom_filters_enabled = false },
        .{ .label = "12_explicit_bloom_copy", .sql = "SELECT * FROM '{s}'", .bloom_filters = &bf_i32 },
    };

    var transport: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer transport.deinit();

    var diffs: usize = 0;
    for (cases) |c| {
        const today_name = try std.fmt.allocPrint(a, "{s}_today.parquet", .{c.label});
        defer a.free(today_name);
        const spine_name = try std.fmt.allocPrint(a, "{s}_spine.parquet", .{c.label});
        defer a.free(spine_name);
        const today_path = try std.fs.path.join(a, &.{ dir_path, today_name });
        defer a.free(today_path);
        const spine_path = try std.fs.path.join(a, &.{ dir_path, spine_name });
        defer a.free(spine_path);

        const src_file = if (c.use_csv) csv_path else in_path;
        const sql_opt: ?[]u8 = if (c.sql) |tmpl| try std.mem.replaceOwned(u8, a, tmpl, "{s}", src_file) else null;
        defer if (sql_opt) |s| a.free(s);

        // Run today's engine.
        {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const aa = arena.allocator();
            var dg: zpq.core.diag.Diag = .{};
            const ctx: zpq.engine.Context = .{ .gpa = a, .env = .empty, .io = io };
            const inputs = [_][]const u8{src_file};
            var args: zpq.engine.QueryArgs = .{
                .inputs = &inputs,
                .output = today_path,
                .typed_answer = true,
                .codec = c.codec,
                .bloom_filters_enabled = c.bloom_filters_enabled,
                .bloom_filters = c.bloom_filters,
                .parallelism = 1,
                .diag = &dg,
            };
            if (sql_opt) |sql| {
                const pq = try zpq.core.expr.sql_parser.parseSqlPlan(aa, sql);
                defer pq.deinit(aa);
                if (!c.use_csv) {
                    args.plan_source = try zpq.engine.meaning_plan.sqlSource(aa, pq.syntax.?, pq.result_order);
                    args.select_cols = pq.select_cols;
                    args.row_order = .of(pq.result_order);
                }
            } else if (c.columns) |cols| {
                args.columns = cols;
            }
            var res = try zpq.engine.runQuery(ctx, args);
            res.deinit(a);
        }

        // Run spine engine.
        {
            var dg: zpq.core.diag.Diag = .{};
            const inputs = [_][]const u8{src_file};
            const cols_csv: ?[]u8 = if (c.columns) |cols| try std.mem.join(a, ",", cols) else null;
            defer if (cols_csv) |s| a.free(s);
            try run(a, io, .{
                .sql = sql_opt,
                .flags = if (sql_opt == null) .{ .inputs = &inputs, .columns = cols_csv } else null,
                .output = spine_path,
                .format = .parquet,
                .codec = c.codec,
                .bloom_filters_enabled = c.bloom_filters_enabled,
                .bloom_filters = c.bloom_filters,
                .fsync = false,
                .workers = 1,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &transport, &dg);
        }

        const tb = try tmp.dir.readFileAlloc(io, today_name, a, .limited(16 << 20));
        defer a.free(tb);
        const sb = try tmp.dir.readFileAlloc(io, spine_name, a, .limited(16 << 20));
        defer a.free(sb);
        var tm = try zpq.core.parquet.metadata.open(a, tb);
        defer tm.deinit(a);
        var sm = try zpq.core.parquet.metadata.open(a, sb);
        defer sm.deinit(a);

        if (tm.version != sm.version) {
            std.debug.print("DIFF {s} version: today={d} spine={d}\n", .{ c.label, tm.version, sm.version });
            diffs += 1;
        }
        if (tm.num_rows != sm.num_rows) {
            std.debug.print("DIFF {s} num_rows: today={d} spine={d}\n", .{ c.label, tm.num_rows, sm.num_rows });
            diffs += 1;
        }
        if (tm.schema.items.len != sm.schema.items.len) {
            std.debug.print("DIFF {s} schema.len: today={d} spine={d}\n", .{ c.label, tm.schema.items.len, sm.schema.items.len });
            diffs += 1;
        } else {
            for (tm.schema.items, sm.schema.items, 0..) |te, se, idx| {
                if (!std.mem.eql(u8, te.name, se.name)) {
                    std.debug.print("DIFF {s} schema[{d}].name: today=\"{s}\" spine=\"{s}\"\n", .{ c.label, idx, te.name, se.name });
                    diffs += 1;
                }
                if (te.type != se.type) {
                    std.debug.print("DIFF {s} schema[{d}]({s}).type: today={any} spine={any}\n", .{ c.label, idx, te.name, te.type, se.type });
                    diffs += 1;
                }
                if (te.type_length != se.type_length) {
                    std.debug.print("DIFF {s} schema[{d}]({s}).type_length: today={any} spine={any}\n", .{ c.label, idx, te.name, te.type_length, se.type_length });
                    diffs += 1;
                }
                if (te.repetition_type != se.repetition_type) {
                    // Remaining intentional difference (1): GROUP BY on a REQUIRED input column keeps REQUIRED in
                    // spine while today's grouped writer always widened group keys to OPTIONAL (nullable `i32_opt`
                    // stays OPTIONAL in both).
                    const expected_tighter_key = std.mem.eql(u8, c.label, "06_group_by_int32_key") and
                        std.mem.eql(u8, te.name, "i32_col") and
                        te.repetition_type == .OPTIONAL and se.repetition_type == .REQUIRED;
                    if (!expected_tighter_key) {
                        std.debug.print("DIFF {s} schema[{d}]({s}).rep: today={any} spine={any}\n", .{ c.label, idx, te.name, te.repetition_type, se.repetition_type });
                        diffs += 1;
                    }
                }
                if (te.num_children != se.num_children) {
                    // Remaining intentional difference (2): parquet.thrift defines SchemaElement.num_children as
                    // optional for group nodes only; spine omits it (null) on leaves whereas today's re-encoder wrote 0.
                    const leaf_num_children = te.type != null and te.num_children == @as(?i32, 0) and se.num_children == null;
                    if (!leaf_num_children) {
                        std.debug.print("DIFF {s} schema[{d}]({s}).num_children: today={any} spine={any}\n", .{ c.label, idx, te.name, te.num_children, se.num_children });
                        diffs += 1;
                    }
                }
                if (te.converted_type != se.converted_type) {
                    // Remaining intentional difference (4): computed local TIMESTAMP_MICROS (`date_trunc`) carries
                    // legacy ConvertedType.TIMESTAMP_MICROS in spine (matching CSV->Parquet and Parquet compatibility),
                    // whereas today's expression builder left it null for non-UTC computed timestamps.
                    const computed_local_ts = std.mem.eql(u8, c.label, "05_literals_and_exprs") and
                        std.mem.eql(u8, te.name, "trunc_ts") and
                        te.converted_type == null and se.converted_type == .TIMESTAMP_MICROS;
                    if (!computed_local_ts) {
                        std.debug.print("DIFF {s} schema[{d}]({s}).converted_type: today={any} spine={any}\n", .{ c.label, idx, te.name, te.converted_type, se.converted_type });
                        diffs += 1;
                    }
                }
                if (!std.meta.eql(te.logical_type, se.logical_type)) {
                    std.debug.print("DIFF {s} schema[{d}]({s}).logical_type: today={any} spine={any}\n", .{ c.label, idx, te.name, te.logical_type, se.logical_type });
                    diffs += 1;
                }
                if (te.scale != se.scale or te.precision != se.precision) {
                    std.debug.print("DIFF {s} schema[{d}]({s}).dec: today={any}/{any} spine={any}/{any}\n", .{ c.label, idx, te.name, te.precision, te.scale, se.precision, se.scale });
                    diffs += 1;
                }
            }
        }
        if (tm.row_groups.items.len != sm.row_groups.items.len) {
            std.debug.print("DIFF {s} rgs: today={d} spine={d}\n", .{ c.label, tm.row_groups.items.len, sm.row_groups.items.len });
            diffs += 1;
        } else {
            for (tm.row_groups.items, sm.row_groups.items, 0..) |trg, srg, ri| {
                if (trg.num_rows != srg.num_rows or trg.columns.items.len != srg.columns.items.len) {
                    std.debug.print("DIFF {s} rg[{d}]: today=({d},{d}) spine=({d},{d})\n", .{ c.label, ri, trg.num_rows, trg.columns.items.len, srg.num_rows, srg.columns.items.len });
                    diffs += 1;
                    continue;
                }
                for (trg.columns.items, srg.columns.items, 0..) |tc, sc, ci| {
                    if (tc.meta_data.?.codec != sc.meta_data.?.codec) {
                        std.debug.print("DIFF {s} rg[{d}].col[{d}].codec: today={any} spine={any}\n", .{ c.label, ri, ci, tc.meta_data.?.codec, sc.meta_data.?.codec });
                        diffs += 1;
                    }
                    if ((tc.meta_data.?.bloom_filter_offset != null) != (sc.meta_data.?.bloom_filter_offset != null)) {
                        std.debug.print("DIFF {s} rg[{d}].col[{d}].bloom: today={} spine={}\n", .{ c.label, ri, ci, tc.meta_data.?.bloom_filter_offset != null, sc.meta_data.?.bloom_filter_offset != null });
                        diffs += 1;
                    }
                    // Remaining intentional difference (3): spine writes ColumnIndex/OffsetIndex for aggregate
                    // Parquet outputs too, whereas today's separate aggregate writer omitted page indexes.
                    const agg_case = std.mem.eql(u8, c.label, "06_group_by_int32_key") or std.mem.eql(u8, c.label, "07_scalar_aggregate");
                    if ((tc.column_index_offset != null) != (sc.column_index_offset != null)) {
                        if (!(agg_case and tc.column_index_offset == null and sc.column_index_offset != null)) {
                            std.debug.print("DIFF {s} rg[{d}].col[{d}].col_idx: today={} spine={}\n", .{ c.label, ri, ci, tc.column_index_offset != null, sc.column_index_offset != null });
                            diffs += 1;
                        }
                    }
                    if ((tc.offset_index_offset != null) != (sc.offset_index_offset != null)) {
                        if (!(agg_case and tc.offset_index_offset == null and sc.offset_index_offset != null)) {
                            std.debug.print("DIFF {s} rg[{d}].col[{d}].off_idx: today={} spine={}\n", .{ c.label, ri, ci, tc.offset_index_offset != null, sc.offset_index_offset != null });
                            diffs += 1;
                        }
                    }
                }
            }
        }
        const t_ord = if (tm.column_orders) |o| o.items else &.{};
        const s_ord = if (sm.column_orders) |o| o.items else &.{};
        if (!std.mem.eql(i16, t_ord, s_ord)) {
            std.debug.print("DIFF {s} column_orders: today={any} spine={any}\n", .{ c.label, t_ord, s_ord });
            diffs += 1;
        }
    }
    try t.expectEqual(@as(usize, 0), diffs);
}

test "spine cli: --row-group-size, --row-group-bytes, --parquet-version, and --compress-priority match today" {
    if (comptime !@import("build_options").enable_sql) return error.SkipZigTest;
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const src_path = "ci/fixtures/parquet/bloom_keys.parquet";
    var transport: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer transport.deinit();

    // 1. --row-group-size 1000 on re-encode (4,000 rows -> 4 row groups of 1,000 rows), byte-identical across -j1/-j4
    //    and matching today's row group boundaries.
    {
        const sql = "SELECT id, s, cat, id + 1 AS v FROM '" ++ src_path ++ "'";
        const p_today = try std.fs.path.join(a, &.{ dir_path, "rgs_today.parquet" });
        defer a.free(p_today);
        const p_j1 = try std.fs.path.join(a, &.{ dir_path, "rgs_j1.parquet" });
        defer a.free(p_j1);
        const p_j4 = try std.fs.path.join(a, &.{ dir_path, "rgs_j4.parquet" });
        defer a.free(p_j4);

        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const aa = arena.allocator();
        const pq = try zpq.core.expr.sql_parser.parseSqlPlan(aa, sql);
        defer pq.deinit(aa);
        var dg: zpq.core.diag.Diag = .{};
        var res = try zpq.engine.runQuery(.{ .gpa = a, .env = .empty, .io = io }, .{
            .inputs = &.{src_path},
            .plan_source = try zpq.engine.meaning_plan.sqlSource(aa, pq.syntax.?, pq.result_order),
            .output = p_today,
            .typed_answer = true,
            .row_group = .{ .rows = 1000 },
            .parallelism = 1,
            .diag = &dg,
        });
        res.deinit(a);

        for ([_]struct { path: []const u8, w: usize }{ .{ .path = p_j1, .w = 1 }, .{ .path = p_j4, .w = 4 } }) |w| {
            try run(a, io, .{
                .sql = sql,
                .output = w.path,
                .format = .parquet,
                .row_group = .{ .rows = 1000 },
                .fsync = false,
                .workers = w.w,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &transport, &dg);
        }

        const bt = try tmp.dir.readFileAlloc(io, "rgs_today.parquet", a, .limited(16 << 20));
        defer a.free(bt);
        const b1 = try tmp.dir.readFileAlloc(io, "rgs_j1.parquet", a, .limited(16 << 20));
        defer a.free(b1);
        const b4 = try tmp.dir.readFileAlloc(io, "rgs_j4.parquet", a, .limited(16 << 20));
        defer a.free(b4);
        try t.expectEqualSlices(u8, b1, b4);

        var mt = try zpq.core.parquet.metadata.open(a, bt);
        defer mt.deinit(a);
        var ms = try zpq.core.parquet.metadata.open(a, b1);
        defer ms.deinit(a);
        try t.expectEqual(@as(usize, 4), ms.row_groups.items.len);
        try t.expectEqual(mt.row_groups.items.len, ms.row_groups.items.len);
        for (mt.row_groups.items, ms.row_groups.items) |trg, srg| {
            try t.expectEqual(trg.num_rows, srg.num_rows);
        }
    }

    // 2. --row-group-size 1 on plain copy prevents coalescing small source row groups (8 RGs preserved verbatim).
    {
        const sql = "SELECT * FROM '" ++ src_path ++ "'";
        const p_out = try std.fs.path.join(a, &.{ dir_path, "rgs1_copy.parquet" });
        defer a.free(p_out);
        var dg: zpq.core.diag.Diag = .{};
        try run(a, io, .{
            .sql = sql,
            .output = p_out,
            .format = .parquet,
            .row_group = .{ .rows = 1 },
            .fsync = false,
            .workers = 2,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &dg);
        const bytes = try tmp.dir.readFileAlloc(io, "rgs1_copy.parquet", a, .limited(16 << 20));
        defer a.free(bytes);
        var m = try zpq.core.parquet.metadata.open(a, bytes);
        defer m.deinit(a);
        try t.expectEqual(@as(usize, 8), m.row_groups.items.len);
    }

    // 3. --row-group-bytes 16384 cuts re-encoded output into multiple row groups, identical across -j1/-j4.
    {
        const sql = "SELECT id, s, cat FROM '" ++ src_path ++ "'";
        const p_j1 = try std.fs.path.join(a, &.{ dir_path, "rgb_j1.parquet" });
        defer a.free(p_j1);
        const p_j4 = try std.fs.path.join(a, &.{ dir_path, "rgb_j4.parquet" });
        defer a.free(p_j4);
        var dg: zpq.core.diag.Diag = .{};
        for ([_]struct { path: []const u8, w: usize }{ .{ .path = p_j1, .w = 1 }, .{ .path = p_j4, .w = 4 } }) |w| {
            try run(a, io, .{
                .sql = sql,
                .output = w.path,
                .format = .parquet,
                .row_group = .{ .bytes = 16384 },
                .fsync = false,
                .workers = w.w,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &transport, &dg);
        }
        const b1 = try tmp.dir.readFileAlloc(io, "rgb_j1.parquet", a, .limited(16 << 20));
        defer a.free(b1);
        const b4 = try tmp.dir.readFileAlloc(io, "rgb_j4.parquet", a, .limited(16 << 20));
        defer a.free(b4);
        try t.expectEqualSlices(u8, b1, b4);
        var m = try zpq.core.parquet.metadata.open(a, b1);
        defer m.deinit(a);
        try t.expect(m.row_groups.items.len > 1);
        try t.expectEqual(@as(i64, 4000), m.num_rows);
    }

    // 4. --parquet-version v1 writes footer version=1 and v1 encodings (no RLE_DICTIONARY / DELTA_*), matching today.
    {
        const sql = "SELECT id, s, cat FROM '" ++ src_path ++ "'";
        const p_today = try std.fs.path.join(a, &.{ dir_path, "v1_today.parquet" });
        defer a.free(p_today);
        const p_spine = try std.fs.path.join(a, &.{ dir_path, "v1_spine.parquet" });
        defer a.free(p_spine);
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const aa = arena.allocator();
        const pq = try zpq.core.expr.sql_parser.parseSqlPlan(aa, sql);
        defer pq.deinit(aa);
        var dg: zpq.core.diag.Diag = .{};
        var res = try zpq.engine.runQuery(.{ .gpa = a, .env = .empty, .io = io }, .{
            .inputs = &.{src_path},
            .plan_source = try zpq.engine.meaning_plan.sqlSource(aa, pq.syntax.?, pq.result_order),
            .output = p_today,
            .typed_answer = true,
            .parquet_version = .v1,
            .parallelism = 1,
            .diag = &dg,
        });
        res.deinit(a);
        try run(a, io, .{
            .sql = sql,
            .output = p_spine,
            .format = .parquet,
            .parquet_version = .v1,
            .fsync = false,
            .workers = 2,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &transport, &dg);
        const bt = try tmp.dir.readFileAlloc(io, "v1_today.parquet", a, .limited(16 << 20));
        defer a.free(bt);
        const bs = try tmp.dir.readFileAlloc(io, "v1_spine.parquet", a, .limited(16 << 20));
        defer a.free(bs);
        var mt = try zpq.core.parquet.metadata.open(a, bt);
        defer mt.deinit(a);
        var ms = try zpq.core.parquet.metadata.open(a, bs);
        defer ms.deinit(a);
        try t.expectEqual(@as(i32, 1), ms.version);
        try t.expectEqual(mt.version, ms.version);
        for (mt.row_groups.items, ms.row_groups.items) |trg, srg| {
            for (trg.columns.items, srg.columns.items) |tc, sc| {
                try t.expectEqualSlices(zpq.core.schema.Encoding, tc.meta_data.?.encodings.items, sc.meta_data.?.encodings.items);
                for (sc.meta_data.?.encodings.items) |enc| {
                    try t.expect(enc != .RLE_DICTIONARY and enc != .DELTA_BINARY_PACKED and enc != .DELTA_LENGTH_BYTE_ARRAY and enc != .DELTA_BYTE_ARRAY);
                }
            }
        }
    }

    // The same from a file with other encodings, whose row groups could be copied: v1 is asked for, so they aren't.
    {
        const p_v2 = try std.fs.path.join(a, &.{ dir_path, "asked_v2.parquet" });
        defer a.free(p_v2);
        const p_v1 = try std.fs.path.join(a, &.{ dir_path, "asked_v1.parquet" });
        defer a.free(p_v1);
        const again = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{p_v2});
        defer a.free(again);
        var newer = [_]usize{ 0, 0 };
        for ([_][]const u8{ "SELECT id, s, cat FROM '" ++ src_path ++ "'", again }, [_][]const u8{ p_v2, p_v1 }, &newer, 0..) |sql, out, *n, i| {
            var dg: zpq.core.diag.Diag = .{};
            try run(a, io, .{
                .sql = sql,
                .output = out,
                .format = .parquet,
                .parquet_version = if (i == 0) .v2 else .v1,
                .fsync = false,
                .workers = 2,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &transport, &dg);
            const bytes = try tmp.dir.readFileAlloc(io, std.fs.path.basename(out), a, .limited(16 << 20));
            defer a.free(bytes);
            var meta = try zpq.core.parquet.metadata.open(a, bytes);
            defer meta.deinit(a);
            for (meta.row_groups.items) |rg| for (rg.columns.items) |col| for (col.meta_data.?.encodings.items) |enc| {
                if (enc == .RLE_DICTIONARY or enc == .DELTA_BINARY_PACKED) n.* += 1;
            };
        }
        try t.expect(newer[0] > 0);
        try t.expectEqual(0, newer[1]);
    }

    // 5. --compress-priority speed vs size with --codec zstd produces valid ZSTD output matching today's compressed sizes.
    {
        const sql = "SELECT id, s, cat FROM '" ++ src_path ++ "'";
        const p_today_sp = try std.fs.path.join(a, &.{ dir_path, "zstd_today_speed.parquet" });
        defer a.free(p_today_sp);
        const p_spine_sp1 = try std.fs.path.join(a, &.{ dir_path, "zstd_spine_speed1.parquet" });
        defer a.free(p_spine_sp1);
        const p_spine_sp4 = try std.fs.path.join(a, &.{ dir_path, "zstd_spine_speed4.parquet" });
        defer a.free(p_spine_sp4);
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const aa = arena.allocator();
        const pq = try zpq.core.expr.sql_parser.parseSqlPlan(aa, sql);
        defer pq.deinit(aa);
        var dg: zpq.core.diag.Diag = .{};
        var res = try zpq.engine.runQuery(.{ .gpa = a, .env = .empty, .io = io }, .{
            .inputs = &.{src_path},
            .plan_source = try zpq.engine.meaning_plan.sqlSource(aa, pq.syntax.?, pq.result_order),
            .output = p_today_sp,
            .typed_answer = true,
            .codec = .ZSTD,
            .compress_priority = .speed,
            .parallelism = 1,
            .diag = &dg,
        });
        res.deinit(a);
        for ([_]struct { path: []const u8, w: usize }{ .{ .path = p_spine_sp1, .w = 1 }, .{ .path = p_spine_sp4, .w = 4 } }) |w| {
            try run(a, io, .{
                .sql = sql,
                .output = w.path,
                .format = .parquet,
                .codec = .ZSTD,
                .compress_priority = .speed,
                .fsync = false,
                .workers = w.w,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &transport, &dg);
        }
        const bt = try tmp.dir.readFileAlloc(io, "zstd_today_speed.parquet", a, .limited(16 << 20));
        defer a.free(bt);
        const b1 = try tmp.dir.readFileAlloc(io, "zstd_spine_speed1.parquet", a, .limited(16 << 20));
        defer a.free(b1);
        const b4 = try tmp.dir.readFileAlloc(io, "zstd_spine_speed4.parquet", a, .limited(16 << 20));
        defer a.free(b4);
        try t.expectEqualSlices(u8, b1, b4);
        var mt = try zpq.core.parquet.metadata.open(a, bt);
        defer mt.deinit(a);
        var ms = try zpq.core.parquet.metadata.open(a, b1);
        defer ms.deinit(a);
        try t.expectEqual(mt.row_groups.items.len, ms.row_groups.items.len);
        for (mt.row_groups.items, ms.row_groups.items) |trg, srg| {
            for (trg.columns.items, srg.columns.items) |tc, sc| {
                try t.expectEqual(zpq.core.schema.CompressionCodec.ZSTD, sc.meta_data.?.codec);
                try t.expectEqual(tc.meta_data.?.total_compressed_size, sc.meta_data.?.total_compressed_size);
            }
        }
    }
}

test "spine cli: --profile and --profile-summary cover SQL, pruning, Parquet, CSV, explain, and failure" {
    if (!zpq.profile.enabled) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    const schema: spine.contract.Schema = &.{
        .{ .name = "g", .meaning = spine.contract.Meaning.int32, .nullable = false },
        .{ .name = "x", .meaning = spine.contract.Meaning.int64, .nullable = false },
    };
    const gs = [_]i64{ 0, 0, 1, 2, 3, 3 };
    const xs = [_]i64{ 10, 20, 30, 40, 50, 60 };
    const pq_in = try std.fmt.allocPrint(a, "{s}/prof.parquet", .{dir_path});
    defer a.free(pq_in);
    {
        const ps = try spine.parquet.ParquetSink.init(a, schema, null);
        defer ps.deinit();
        ps.options.cuts.rows = 2;
        const sink = ps.sink();
        try sink.write(sink.ctx, .{ .tile = .{
            .len = gs.len,
            .columns = &.{
                .{ .data = .{ .int = @constCast(&gs) } },
                .{ .data = .{ .int = @constCast(&xs) } },
            },
        } });
        try sink.commit(sink.ctx);
        var f = try tmp.dir.createFile(io, "prof.parquet", .{ .truncate = true });
        defer f.close(io);
        try f.writeStreamingAll(io, ps.committed);
    }

    // 1. Profile-only SQL aggregate with WHERE row-group pruning (RG 0 skipped, RG 1 filtered, RG 2 full match).
    {
        const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n, sum(x) AS s FROM '{s}' WHERE g >= 2", .{pq_in});
        defer a.free(sql);
        const p = try zpq.profile.Profiler.create(a, .{ .sample_interval_ns = 0 }, .{ .engine = "spine", .parallelism = 2, .query = sql });
        defer p.destroy();
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var dg: zpq.core.diag.Diag = .{};
        const q_span = zpq.profile.Span.begin(zpq.profile.threadOf(p, .main));
        var q: spine.Query = undefined;
        try q.initSourceProfiled(a, .{ .sql = sql }, null, .{ .workers = 2, .memory = 1 << 24, .all_workers = true }, &tr, &dg, p);
        defer q.deinit();
        var aw: std.Io.Writer.Allocating = .init(a);
        defer aw.deinit();
        const ran = try runTextToWriter(a, &q, .jsonl, &aw.writer, &dg, false, p);
        q_span.end(.query, zpq.profile.args(.{}));
        p.finish();

        try std.testing.expectEqualStrings("{\"n\":3,\"s\":150}\n", aw.written());
        try std.testing.expect(ran.timed);

        var trace_aw: std.Io.Writer.Allocating = .init(a);
        defer trace_aw.deinit();
        try p.writeTrace(a, &trace_aw.writer);
        const trace = try std.json.parseFromSlice(std.json.Value, a, trace_aw.written(), .{});
        defer trace.deinit();
        try std.testing.expectEqualStrings("spine", trace.value.object.get("otherData").?.object.get("engine").?.string);
        try std.testing.expect(std.mem.indexOf(u8, trace_aw.written(), "\"name\":\"parse_query\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, trace_aw.written(), "\"name\":\"plan\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, trace_aw.written(), "\"name\":\"scan\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, trace_aw.written(), "\"name\":\"scan_worker\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, trace_aw.written(), "\"name\":\"decode\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, trace_aw.written(), "\"name\":\"aggregate\"") != null);

        const sum = try zpq.profile_summary.compute(a, p);
        var json_aw: std.Io.Writer.Allocating = .init(a);
        defer json_aw.deinit();
        try zpq.profile_summary.writeJson(sum, p, &json_aw.writer);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, json_aw.written(), .{});
        defer parsed.deinit();
        const obj = parsed.value.object;
        try std.testing.expectEqualStrings("spine", obj.get("meta").?.object.get("engine").?.string);
        try std.testing.expect(obj.get("meta").?.object.get("s3_preconnect_ns") == null);
        try std.testing.expect(obj.get("meta").?.object.get("s3_preconnect_opened") == null);
        try std.testing.expect(obj.get("cpu").?.object.get("ledger_peak").?.integer > 0);
        try std.testing.expect(obj.get("workers").?.object.get("count").?.integer > 0);
        const prune = obj.get("prune").?.object;
        try std.testing.expectEqual(@as(i64, 3), prune.get("row_groups").?.integer);
        try std.testing.expectEqual(@as(i64, 1), prune.get("skipped").?.integer);
        try std.testing.expectEqual(@as(i64, 1), prune.get("full_match").?.integer);
        for ([_][]const u8{ "chunks", "chunk_ns", "top_chunks", "io", "peak_buffered_bytes" }) |k| {
            try std.testing.expect(obj.get(k) == null);
        }
        try std.testing.expect(obj.get("engine").?.object.get("read_ns") == null);
        for ([_][]const u8{ "filtered", "pages", "pages_skipped", "stats_answered", "skipped_by" }) |k| {
            try std.testing.expect(prune.get(k) == null);
        }

        var text_aw: std.Io.Writer.Allocating = .init(a);
        defer text_aw.deinit();
        try zpq.profile_summary.writeText(sum, p, &text_aw.writer);
        try std.testing.expect(std.mem.indexOf(u8, text_aw.written(), "io ") == null);
        try std.testing.expect(std.mem.indexOf(u8, text_aw.written(), "pages") == null);
        try std.testing.expect(std.mem.indexOf(u8, text_aw.written(), "filtered") == null);
        try std.testing.expect(std.mem.indexOf(u8, text_aw.written(), "engine read") == null);
        var lines = std.mem.splitScalar(u8, text_aw.written(), '\n');
        while (lines.next()) |line| try std.testing.expect(line.len <= 80);
    }

    // 2. Parquet write (multi-worker keeper and single-worker encodeRows).
    for ([_]usize{ 1, 2 }) |workers| {
        const sql = try std.fmt.allocPrint(a, "SELECT g, x + 1 AS y FROM '{s}'", .{pq_in});
        defer a.free(sql);
        const pq_out = try std.fmt.allocPrint(a, "{s}/out_{d}.parquet", .{ dir_path, workers });
        defer a.free(pq_out);
        const p = try zpq.profile.Profiler.create(a, .{ .sample_interval_ns = 0 }, .{ .engine = "spine", .parallelism = workers, .query = sql });
        defer p.destroy();
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var dg: zpq.core.diag.Diag = .{};
        var q: spine.Query = undefined;
        try q.initSourceProfiled(a, .{ .sql = sql }, null, .{ .workers = workers, .copies = true, .all_workers = true }, &tr, &dg, p);
        defer q.deinit();
        const fd = try zpq.local_fs.createNewFile(pq_out);
        defer zpq.local_fs.close(fd);
        const ran = try parquetTo(a, &q, .{}, .{ .fd = fd, .seekable = true }, false, p, null);
        p.finish();

        var trace_aw: std.Io.Writer.Allocating = .init(a);
        defer trace_aw.deinit();
        try p.writeTrace(a, &trace_aw.writer);
        try std.testing.expect(std.mem.indexOf(u8, trace_aw.written(), "\"name\":\"encode\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, trace_aw.written(), "\"name\":\"sink_write\"") != null);
        try std.testing.expect(std.mem.indexOf(u8, trace_aw.written(), "\"name\":\"footer_write\"") != null);
        const sum = try zpq.profile_summary.compute(a, p);
        try std.testing.expectEqual(ran.state.summary.encode_ns, sum.reconcile.encode_ns);
    }

    // 3. CSV input omits `prune` in both text and JSON.
    {
        var f = try tmp.dir.createFile(io, "tiny.csv", .{ .truncate = true });
        defer f.close(io);
        try f.writeStreamingAll(io, "g,x\n0,1\n1,2\n");
        const csv_in = try std.fmt.allocPrint(a, "{s}/tiny.csv", .{dir_path});
        defer a.free(csv_in);
        const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}'", .{csv_in});
        defer a.free(sql);
        const p = try zpq.profile.Profiler.create(a, .{ .sample_interval_ns = 0 }, .{ .engine = "spine", .parallelism = 1, .query = sql });
        defer p.destroy();
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var dg: zpq.core.diag.Diag = .{};
        var q: spine.Query = undefined;
        try q.initSourceProfiled(a, .{ .sql = sql }, null, .{ .workers = 1 }, &tr, &dg, p);
        defer q.deinit();
        var aw: std.Io.Writer.Allocating = .init(a);
        defer aw.deinit();
        _ = try runTextToWriter(a, &q, .jsonl, &aw.writer, &dg, false, p);
        p.finish();
        const sum = try zpq.profile_summary.compute(a, p);
        var json_aw: std.Io.Writer.Allocating = .init(a);
        defer json_aw.deinit();
        try zpq.profile_summary.writeJson(sum, p, &json_aw.writer);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, json_aw.written(), .{});
        defer parsed.deinit();
        try std.testing.expect(parsed.value.object.get("prune") == null);
        var text_aw: std.Io.Writer.Allocating = .init(a);
        defer text_aw.deinit();
        try zpq.profile_summary.writeText(sum, p, &text_aw.writer);
        try std.testing.expect(std.mem.indexOf(u8, text_aw.written(), "prune") == null);
    }

    // 4. `--explain` with profiling invokes `before_summary`, creates no output file, and omits workers/prune.
    {
        const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}'", .{pq_in});
        defer a.free(sql);
        const untouched = try std.fmt.allocPrint(a, "{s}/must_not_exist.parquet", .{dir_path});
        defer a.free(untouched);
        const p = try zpq.profile.Profiler.create(a, .{ .sample_interval_ns = 0 }, .{ .engine = "spine", .parallelism = 2, .query = sql });
        defer p.destroy();
        var called = false;
        const Hook = struct {
            flag: *bool,
            fn call(raw: *anyopaque) anyerror!void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                self.flag.* = true;
            }
        };
        var hook_ctx: Hook = .{ .flag = &called };
        var explain_aw: std.Io.Writer.Allocating = .init(a);
        defer explain_aw.deinit();
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var dg: zpq.core.diag.Diag = .{};
        try run(a, io, .{
            .sql = sql,
            .output = untouched,
            .format = .parquet,
            .workers = 2,
            .memory = null,
            .explain = true,
            .explain_out = &explain_aw.writer,
            .summary = false,
            .profiler = p,
            .before_summary = .{ .ctx = &hook_ctx, .call = Hook.call },
        }, &tr, &dg);
        p.finish();
        try std.testing.expect(called);
        try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "must_not_exist.parquet", .{}));
        const sum = try zpq.profile_summary.compute(a, p);
        var json_aw: std.Io.Writer.Allocating = .init(a);
        defer json_aw.deinit();
        try zpq.profile_summary.writeJson(sum, p, &json_aw.writer);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, json_aw.written(), .{});
        defer parsed.deinit();
        try std.testing.expect(parsed.value.object.get("workers") == null);
        try std.testing.expect(parsed.value.object.get("prune") == null);
    }

    // 5. Failed query does not fire `before_summary`.
    {
        const bad_sql = try std.fmt.allocPrint(a, "SELECT missing_col FROM '{s}'", .{pq_in});
        defer a.free(bad_sql);
        const p = try zpq.profile.Profiler.create(a, .{ .sample_interval_ns = 0 }, .{ .engine = "spine", .parallelism = 1, .query = bad_sql });
        defer p.destroy();
        var called = false;
        const Hook = struct {
            flag: *bool,
            fn call(raw: *anyopaque) anyerror!void {
                const self: *@This() = @ptrCast(@alignCast(raw));
                self.flag.* = true;
            }
        };
        var hook_ctx: Hook = .{ .flag = &called };
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var dg: zpq.core.diag.Diag = .{};
        try std.testing.expectError(error.UnknownColumn, run(a, io, .{
            .sql = bad_sql,
            .output = null,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
            .profiler = p,
            .before_summary = .{ .ctx = &hook_ctx, .call = Hook.call },
        }, &tr, &dg));
        try std.testing.expect(!called);
    }

    // 6. Two-copy UNION ALL GROUP BY matches Summary clocks (including group drain) and omits fabricated trace args.
    {
        const t1_bytes = try zpq.local_fs.readFile(a, "packaging/fixtures/tiny.parquet");
        defer a.free(t1_bytes);
        try tmp.dir.writeFile(io, .{ .sub_path = "t1.parquet", .data = t1_bytes });
        try tmp.dir.writeFile(io, .{ .sub_path = "t2.parquet", .data = t1_bytes });
        const t1 = try std.fmt.allocPrint(a, "{s}/t1.parquet", .{dir_path});
        defer a.free(t1);
        const t2 = try std.fmt.allocPrint(a, "{s}/t2.parquet", .{dir_path});
        defer a.free(t2);
        const sql = try std.fmt.allocPrint(a, "SELECT id, count(*) AS n FROM (SELECT id FROM '{s}' UNION ALL SELECT id FROM '{s}') WHERE id > 0 GROUP BY id ORDER BY id", .{ t1, t2 });
        defer a.free(sql);
        const p = try zpq.profile.Profiler.create(a, .{ .sample_interval_ns = 0 }, .{ .engine = "spine", .parallelism = 1, .query = sql });
        defer p.destroy();
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var dg: zpq.core.diag.Diag = .{};
        var q: spine.Query = undefined;
        try q.initSourceProfiled(a, .{ .sql = sql }, null, .{ .workers = 1, .all_workers = true, .scan_all = true }, &tr, &dg, p);
        defer q.deinit();
        var aw: std.Io.Writer.Allocating = .init(a);
        defer aw.deinit();
        const ran = try runTextToWriter(a, &q, .jsonl, &aw.writer, &dg, false, p);
        p.finish();

        const sum = try zpq.profile_summary.compute(a, p);
        try std.testing.expectEqual(ran.summary.decode_ns, sum.reconcile.decode_ns);
        try std.testing.expectEqual(ran.summary.filter_ns, sum.reconcile.eval_ns);
        try std.testing.expectEqual(ran.summary.fold_ns, sum.reconcile.agg_ns);
        try std.testing.expectEqual(ran.summary.encode_ns, sum.reconcile.encode_ns);

        var trace_aw: std.Io.Writer.Allocating = .init(a);
        defer trace_aw.deinit();
        try p.writeTrace(a, &trace_aw.writer);
        const trace = try std.json.parseFromSlice(std.json.Value, a, trace_aw.written(), .{});
        defer trace.deinit();
        var saw_plan = false;
        for (trace.value.object.get("traceEvents").?.array.items) |item| {
            const obj = item.object;
            if (!std.mem.eql(u8, obj.get("ph").?.string, "X")) continue;
            const name = obj.get("name").?.string;
            const ev_args = obj.get("args").?.object;
            if (std.mem.eql(u8, name, "decode") or std.mem.eql(u8, name, "filter") or std.mem.eql(u8, name, "aggregate")) {
                for ([_][]const u8{ "file", "file_name", "rg", "columns", "rows", "selected", "calls" }) |k| {
                    try std.testing.expect(ev_args.get(k) == null);
                }
            } else if (std.mem.eql(u8, name, "plan")) {
                saw_plan = true;
                try std.testing.expect(ev_args.get("work_items") == null);
                try std.testing.expect(ev_args.get("attempts") != null);
            }
        }
        try std.testing.expect(saw_plan);
    }

    // 7. Arrow IPC profiling records final flush bytes summing to `ran.bytes_out`.
    {
        const sql = try std.fmt.allocPrint(a, "SELECT g, x FROM '{s}'", .{pq_in});
        defer a.free(sql);
        const out_arrow = try std.fmt.allocPrint(a, "{s}/out.arrow", .{dir_path});
        defer a.free(out_arrow);
        const p = try zpq.profile.Profiler.create(a, .{ .sample_interval_ns = 0 }, .{ .engine = "spine", .parallelism = 1, .query = sql });
        defer p.destroy();
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var dg: zpq.core.diag.Diag = .{};
        var q: spine.Query = undefined;
        try q.initSourceProfiled(a, .{ .sql = sql }, null, .{ .workers = 1 }, &tr, &dg, p);
        defer q.deinit();
        const fd = try zpq.local_fs.createNewFile(out_arrow);
        defer zpq.local_fs.close(fd);
        const ran = try arrowTo(a, &q, fd, &dg, false, p);
        p.finish();
        try std.testing.expect(ran.bytes_out > 0);
        try std.testing.expect(ran.state.summary.sink_ns > 0);

        var trace_aw: std.Io.Writer.Allocating = .init(a);
        defer trace_aw.deinit();
        try p.writeTrace(a, &trace_aw.writer);
        const trace = try std.json.parseFromSlice(std.json.Value, a, trace_aw.written(), .{});
        defer trace.deinit();
        var total_bytes: u64 = 0;
        for (trace.value.object.get("traceEvents").?.array.items) |item| {
            const obj = item.object;
            if (!std.mem.eql(u8, obj.get("ph").?.string, "X")) continue;
            if (std.mem.eql(u8, obj.get("name").?.string, "sink_write")) {
                total_bytes += @intCast(obj.get("args").?.object.get("bytes").?.integer);
            }
        }
        try std.testing.expectEqual(ran.bytes_out, total_bytes);
    }

    // 8. `--profile` refuses collisions with flag inputs, SQL globs, and absent or existing `-o` aliases.
    {
        try tmp.dir.createDir(io, "sql", .default_dir);
        const orig = try zpq.local_fs.readFile(a, pq_in);
        defer a.free(orig);
        try tmp.dir.writeFile(io, .{ .sub_path = "sql/spine.parquet", .data = orig });
        const sql_glob = try std.fmt.allocPrint(a, "SELECT g FROM '{s}/sql/spine*.parquet'", .{dir_path});
        defer a.free(sql_glob);
        const sql_alias = try std.fmt.allocPrint(a, "{s}/sql/./spine.parquet", .{dir_path});
        defer a.free(sql_alias);
        const pq_alias = try std.fmt.allocPrint(a, "{s}/./prof.parquet", .{dir_path});
        defer a.free(pq_alias);
        const out_absent = try std.fmt.allocPrint(a, "{s}/absent.parquet", .{dir_path});
        defer a.free(out_absent);
        const out_alias = try std.fmt.allocPrint(a, "{s}/./absent.parquet", .{dir_path});
        defer a.free(out_alias);
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var dg: zpq.core.diag.Diag = .{};

        try std.testing.expectError(error.BadArgs, run(a, io, .{
            .flags = .{ .inputs = &.{pq_in} },
            .output = null,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
            .profile_path = pq_alias,
        }, &tr, &dg));
        try std.testing.expectError(error.BadArgs, run(a, io, .{
            .sql = sql_glob,
            .output = null,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
            .profile_path = sql_alias,
        }, &tr, &dg));
        try std.testing.expectError(error.BadArgs, run(a, io, .{
            .flags = .{ .inputs = &.{pq_in} },
            .output = out_absent,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
            .profile_path = out_alias,
        }, &tr, &dg));
        try std.testing.expectError(error.BadArgs, run(a, io, .{
            .flags = .{ .inputs = &.{pq_in} },
            .output = pq_in,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
            .profile_path = pq_alias,
        }, &tr, &dg));
        const after = try zpq.local_fs.readFile(a, pq_in);
        defer a.free(after);
        try std.testing.expectEqualSlices(u8, orig, after);
        const sql_after = try zpq.local_fs.readFile(a, sql_alias);
        defer a.free(sql_after);
        try std.testing.expectEqualSlices(u8, orig, sql_after);
        try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "absent.parquet", .{}));
    }

    // 9. One-worker slow-sink GZIP recompression matches file.encode_ns while keeping nested encode/write spans.
    {
        const sql = "SELECT * FROM 'packaging/fixtures/tiny.parquet'";
        const p = try zpq.profile.Profiler.create(a, .{ .sample_interval_ns = 0 }, .{ .engine = "spine", .parallelism = 1, .query = sql });
        defer p.destroy();
        var q: spine.Query = undefined;
        try q.initSourceProfiled(a, .{ .sql = sql }, null, .{ .workers = 1, .all_workers = true, .copies = true }, null, null, p);
        defer q.deinit();
        const Slow = struct {
            io: std.Io,
            a: std.mem.Allocator,
            bytes: std.ArrayList(u8) = .empty,
            fn write(ctx: *anyopaque, bytes: []const u8) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                try std.Io.sleep(self.io, .fromMilliseconds(10), .awake);
                try self.bytes.appendSlice(self.a, bytes);
            }
        };
        var target: Slow = .{ .io = io, .a = a };
        defer target.bytes.deinit(a);
        var file = spine.parquet.ParquetSink.initTarget(q.schema(), q.parquetLayout(), .{ .ctx = &target, .write = Slow.write });
        defer file.deinit();
        file.options.codec = .GZIP;
        file.timed = true;
        file.profiler = p;
        const began = monoNs();
        _ = try q.runIntoProfiled(a, file.sink(), true, p);
        const elapsed: u64 = @intCast(monoNs() - began);
        p.finish();

        try std.testing.expect(file.chunks_recompressed > 0);
        try std.testing.expect(file.encode_ns > 0);
        try std.testing.expect(file.encode_ns + file.sink_ns <= elapsed);
        const sum = try zpq.profile_summary.compute(a, p);
        try std.testing.expectEqual(file.encode_ns, sum.reconcile.encode_ns);
        try std.testing.expect(sum.phases[@backingInt(zpq.profile.Phase.encode)].spans > 0);
        try std.testing.expect(sum.phases[@backingInt(zpq.profile.Phase.write)].spans > 0);

        var trace_aw: std.Io.Writer.Allocating = .init(a);
        defer trace_aw.deinit();
        try p.writeTrace(a, &trace_aw.writer);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, trace_aw.written(), .{});
        defer parsed.deinit();
        for (parsed.value.object.get("traceEvents").?.array.items) |item| {
            const obj = item.object;
            if (!std.mem.eql(u8, obj.get("ph").?.string, "X")) continue;
            if (std.mem.eql(u8, obj.get("name").?.string, "encode")) {
                try std.testing.expect(obj.get("args").?.object.get("rows") == null);
            }
        }
    }
}

test "regression: spine cli: standard output goes on behind what the file already holds" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const t = std.testing;
    const io = t.io;
    const system = std.posix.system;
    const from = " FROM 'ci/fixtures/parquet/filtered_records_indexed.parquet'";
    const Shell = struct {
        dir: std.Io.Dir,

        /// What a file holds after `{ echo before; zpq …; zpq …; echo after; } > file`, or `>> file` when it had a line.
        fn block(s: @This(), a: std.mem.Allocator, sql: []const u8, twice: bool, format: @FieldType(Options, "format"), explain: bool, append: bool) ![]const u8 {
            const file = try s.dir.createFile(io, "out", .{ .read = true });
            defer file.close(io);
            if (append) {
                try zpq.local_fs.writeAll(file.handle, "had\n");
                const flags = system.fcntl(file.handle, std.posix.F.GETFL, @as(c_int, 0));
                const more: c_int = @intCast(@as(u32, @bitCast(std.posix.O{ .APPEND = true })));
                try t.expect(system.fcntl(file.handle, std.posix.F.SETFL, @as(c_int, @intCast(flags)) | more) == 0);
            }
            {
                const own = system.dup(1);
                try t.expect(own >= 0);
                defer _ = system.close(own);
                try t.expect(system.dup2(file.handle, 1) == 1);
                defer _ = system.dup2(own, 1);
                try zpq.local_fs.writeAll(1, "before\n");
                for (0..@as(usize, 1) + @intFromBool(twice)) |_| {
                    var transport: spine.Transport = .{ .gpa = t.allocator, .io = io, .env = .empty };
                    defer transport.deinit();
                    var diag: zpq.core.diag.Diag = .{};
                    const failed = if (run(t.allocator, io, .{
                        .sql = sql,
                        .output = null,
                        .format = format,
                        .workers = 2,
                        .memory = 1 << 30, // --explain prints it, and free memory changes between two runs
                        .explain = explain,
                        .summary = false,
                    }, &transport, &diag)) false else |_| true;
                    try t.expectEqual(!twice, failed);
                }
                try zpq.local_fs.writeAll(1, "after\n");
            }
            const got = try a.alloc(u8, try zpq.local_fs.fileSize(file.handle));
            return got[0..try file.readPositionalAll(io, got, 0)];
        }
    };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const shell: Shell = .{ .dir = tmp.dir };
    for ([_]bool{ false, true }) |append| {
        const begin = if (append) "had\nbefore\n" else "before\n";
        // Few rows, and more than a buffer holds.
        for ([_][]const u8{ "SELECT max(b) AS b" ++ from, "SELECT *" ++ from }) |sql| {
            inline for (.{ .jsonl, .csv, .parquet, .arrow }) |format| for ([_]bool{ false, true }) |explain| {
                errdefer std.debug.print("{t}, append {}, explain {}: {s}\n", .{ @as(@FieldType(Options, "format"), format), append, explain, sql });
                const got = try shell.block(a, sql, true, format, explain, append);
                try t.expect(std.mem.startsWith(u8, got, begin) and std.mem.endsWith(u8, got, "after\n"));
                const both = got[begin.len .. got.len - "after\n".len];
                try t.expect(both.len > 0 and both.len % 2 == 0);
                try t.expectEqualSlices(u8, both[0 .. both.len / 2], both[both.len / 2 ..]);
            };
        }
        // A query that fails leaves alone what was there, whether it fails before it reads or while it does.
        for ([_][]const u8{ "SELECT nowhere" ++ from, "SELECT CAST('x' || CAST(k AS VARCHAR) AS BIGINT) AS n" ++ from }) |sql| {
            inline for (.{ .jsonl, .csv, .parquet, .arrow }) |format| {
                errdefer std.debug.print("{t}, append {}: {s}\n", .{ @as(@FieldType(Options, "format"), format), append, sql });
                const got = try shell.block(a, sql, false, format, false, append);
                try t.expect(std.mem.startsWith(u8, got, begin) and std.mem.endsWith(u8, got, "after\n"));
            }
        }
    }
}

test "spine cli: -o to S3 and Azure writes atomically, matches local bytes across -j, counts part memory, and aborts on failure" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    // Build a multi-row-group Parquet input (~100 KB, 8000 rows across 4 row groups of 2000 rows)
    // so multipart uploads with small part sizes span multiple parts and multiple row groups.
    const in_path = try std.fs.path.join(a, &.{ dir_path, "in.parquet" });
    defer a.free(in_path);
    {
        const n: usize = 8000;
        const fields = [_]spine.contract.Field{
            .{ .name = "id", .meaning = .int64 },
            .{ .name = "val", .meaning = .text },
        };
        const ids = try a.alloc(i64, n);
        defer a.free(ids);
        const vals = try a.alloc(spine.contract.Text, n);
        defer a.free(vals);
        var txt_arena = std.heap.ArenaAllocator.init(a);
        defer txt_arena.deinit();
        for (0..n) |i| {
            ids[i] = @intCast(i);
            vals[i] = try std.fmt.allocPrint(txt_arena.allocator(), "payload-{d:0>6}-abcdefghijklmnop", .{i});
        }
        const made = try spine.parquet.ParquetSink.init(a, &fields, null);
        defer made.deinit();
        made.options.codec = .UNCOMPRESSED;
        made.options.cuts = .{ .rows = 2000 };
        const to = made.sink();
        try to.write(to.ctx, .{ .tile = .{
            .len = n,
            .columns = &.{ .{ .data = .{ .int = ids } }, .{ .data = .{ .bytes = vals } } },
        } });
        try to.commit(to.ctx);
        try tmp.dir.writeFile(io, .{ .sub_path = "in.parquet", .data = made.committed });
    }

    const sql = try std.fmt.allocPrint(a, "SELECT id, val FROM '{s}' WHERE id >= 0", .{in_path});
    defer a.free(sql);

    // Reference local output produced by spine.
    const local_ref = try std.fs.path.join(a, &.{ dir_path, "local_ref.parquet" });
    defer a.free(local_ref);
    {
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var dg: zpq.core.diag.Diag = .{};
        try run(a, io, .{
            .sql = sql,
            .output = local_ref,
            .format = .parquet,
            .fsync = false,
            .workers = 2,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &tr, &dg);
    }
    const ref_bytes = try tmp.dir.readFileAlloc(io, "local_ref.parquet", a, .limited(16 << 20));
    defer a.free(ref_bytes);
    try t.expect(ref_bytes.len > 16384); // spans >4 parts at 4096 B

    // 1. S3: PutObject, multi-part (-j1 and -j4), UploadPart error, mid-query failure abort,
    // --max-memory accounting for parts, and staged retry reset.
    {
        var fake: zpq.io.fake_s3.FakeS3 = undefined;
        try fake.start(a);
        defer fake.deinit();
        const ep = try std.fmt.allocPrintSentinel(a, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{fake.port}, 0);
        defer a.free(ep);
        const env_lines = [_:null]?[*:0]const u8{
            ep,
            "AWS_ACCESS_KEY_ID=fake-access",
            "AWS_SECRET_ACCESS_KEY=sk",
            "AWS_REGION=us-east-1",
            "ZPQ_S3_PATH_STYLE=1",
        };
        const env: std.process.Environ = .{ .block = .{ .slice = &env_lines } };
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = env };
        defer tr.deinit();
        var dg: zpq.core.diag.Diag = .{};

        // 1a. Single-object PutObject (default 8 MiB part size > ref_bytes.len).
        try run(a, io, .{
            .sql = sql,
            .output = "s3://bkt/single.parquet",
            .format = .parquet,
            .fsync = false,
            .workers = 2,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &tr, &dg);
        try t.expectEqual(@as(usize, 0), fake.uploads.items.len);
        try t.expectEqual(@as(u32, 0), fake.creates);
        try t.expectEqual(@as(usize, 1), fake.objects.items.len);
        try t.expectEqualStrings("single.parquet", fake.objects.items[0].key);
        try t.expectEqual(ref_bytes.len, fake.objects.items[0].len);

        // Compute the exact S3 multipart ETag for `ref_bytes` split into 4096-byte parts.
        const want_mp_etag = blk: {
            var outer = std.crypto.hash.Md5.init(.{});
            var pos: usize = 0;
            var parts: usize = 0;
            while (pos < ref_bytes.len) {
                const end = @min(pos + 4096, ref_bytes.len);
                var part_md5: [std.crypto.hash.Md5.digest_length]u8 = undefined;
                std.crypto.hash.Md5.hash(ref_bytes[pos..end], &part_md5, .{});
                outer.update(&part_md5);
                pos = end;
                parts += 1;
            }
            var digest: [std.crypto.hash.Md5.digest_length]u8 = undefined;
            outer.final(&digest);
            break :blk try std.fmt.allocPrint(a, "{x}-{d}", .{ digest, parts });
        };
        defer a.free(want_mp_etag);

        // 1b. Multi-part upload at -j1 and -j4 (4 KiB part size): exact multipart ETag match, no open uploads.
        for ([_]struct { key: []const u8, w: usize }{
            .{ .key = "multi_j1.parquet", .w = 1 },
            .{ .key = "multi_j4.parquet", .w = 4 },
        }) |case| {
            const url = try std.fmt.allocPrint(a, "s3://bkt/{s}", .{case.key});
            defer a.free(url);
            try run(a, io, .{
                .sql = sql,
                .output = url,
                .format = .parquet,
                .remote_part_size = 4096,
                .fsync = false,
                .workers = case.w,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &tr, &dg);
            try t.expectEqual(@as(usize, 0), fake.uploads.items.len);
            const last = fake.objects.items[fake.objects.items.len - 1];
            try t.expectEqualStrings(case.key, last.key);
            try t.expectEqualStrings(want_mp_etag, last.etag);
        }
        try t.expectEqual(@as(u32, 2), fake.creates);
        const objs_before_fail = fake.objects.items.len;

        // 1c. UploadPart failure aborts the upload, leaves zero partial object, and never retries twice.
        fake.fail = "PUT /bkt/aborted.parquet";
        fake.fail_status = 403;
        fake.fail_code = "AccessDenied";
        fake.fails_left = 100;
        try t.expectError(error.AccessDenied, run(a, io, .{
            .sql = sql,
            .output = "s3://bkt/aborted.parquet",
            .format = .parquet,
            .remote_part_size = 4096,
            .fsync = false,
            .workers = 2,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &tr, &dg));
        try t.expectEqual(@as(usize, 0), fake.uploads.items.len);
        try t.expectEqual(objs_before_fail, fake.objects.items.len);
        try t.expectEqual(@as(u32, 3), fake.creates);
        fake.fail = null;
        fake.fails_left = 0;

        // 1d. Part memory counts under `--max-memory` (SharedBudget): staging and part buffers draw from
        // the attempt budget, refuse with ExceededMemoryBudget when over limit, still abort already-sent
        // parts while the budget is exhausted, and release every counted byte back to zero.
        {
            const creates_before = fake.creates;
            var budget: zpq.core.memory.SharedBudget = .{ .limit = 48 * 1024 };
            var charged: zpq.core.memory.Charged = .{ .child = a, .budget = &budget };
            var dst: spine.output_remote.Target = .{};
            try dst.open(a, io, env, "s3://bkt/over_budget.parquet", .{
                .memory = 48 * 1024,
                .target_part_size = 4096,
            });
            defer dst.deinit();
            const tgt = dst.target();
            try tgt.begin.?(tgt.ctx, charged.allocator());
            try tgt.write(tgt.ctx, ref_bytes[0..9000]); // sends 2 parts, opens multipart upload
            try t.expect(budget.peak.load(.monotonic) >= 4096);
            try t.expect(fake.creates > creates_before);
            try t.expectEqual(@as(usize, 1), fake.uploads.items.len);
            // Force budget exhaustion with a write larger than the remaining budget.
            const big = try a.alloc(u8, 64 * 1024);
            defer a.free(big);
            @memset(big, 'x');
            // Pin remaining budget so the next part allocation is refused by SharedBudget.
            const pinned = budget.available();
            if (pinned > 2048) _ = budget.drawExact(pinned - 2048);
            const write_err = tgt.write(tgt.ctx, big);
            if (write_err) |_| return error.TestUnexpectedResult else |e| {
                try t.expectEqual(error.ExceededMemoryBudget, charged.refusal(e));
            }
            // Abort must still succeed with AbortMultipartUpload even while the budget is exhausted.
            tgt.abort.?(tgt.ctx);
            if (pinned > 2048) budget.release(pinned - 2048);
            try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
            try t.expectEqual(@as(usize, 0), fake.uploads.items.len);
            try t.expectEqual(objs_before_fail, fake.objects.items.len);
        }

        // 1e. End-to-end mid-query failure AFTER parts were already sent to S3:
        // RG 0 flushes multiple 4 KiB parts (CreateMultipartUpload + UploadPart), then a later row hits
        // DivisionByZero; spine aborts the open multipart upload and leaves no object behind.
        {
            const creates_before = fake.creates;
            const fail_sql = try std.fmt.allocPrint(
                a,
                "SELECT id, 1000 // (id - 7999) AS q, val FROM '{s}'",
                .{in_path},
            );
            defer a.free(fail_sql);
            try t.expectError(error.DivisionByZero, run(a, io, .{
                .sql = fail_sql,
                .output = "s3://bkt/mid_query_abort.parquet",
                .format = .parquet,
                .row_group = .{ .rows = 2000 },
                .remote_part_size = 4096,
                .fsync = false,
                .workers = 1,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &tr, &dg));
            try t.expect(fake.creates > creates_before); // parts really were sent before failure
            try t.expectEqual(@as(usize, 0), fake.uploads.items.len); // already-sent parts aborted
            try t.expectEqual(objs_before_fail, fake.objects.items.len); // zero object visible
        }

        // 1f. Spine retry (`reset` + `begin`) after bytes were staged aborts the prior upload,
        // keeps zero objects visible until `commit()`, and publishes exact bytes once (never doubled).
        {
            var dst: spine.output_remote.Target = .{};
            try dst.open(a, io, env, "s3://bkt/retried.parquet", .{ .target_part_size = 4096 });
            defer dst.deinit();
            const tgt = dst.target();
            try tgt.begin.?(tgt.ctx, a);
            try tgt.write(tgt.ctx, ref_bytes[0..@min(ref_bytes.len, 5000)]);
            try t.expectEqual(objs_before_fail, fake.objects.items.len);
            try tgt.reset.?(tgt.ctx);
            try t.expectEqual(@as(usize, 0), fake.uploads.items.len);
            try t.expectEqual(objs_before_fail, fake.objects.items.len);
            try tgt.begin.?(tgt.ctx, a);
            try tgt.write(tgt.ctx, ref_bytes);
            try tgt.commit.?(tgt.ctx);
            try t.expectEqual(@as(usize, 0), fake.uploads.items.len);
            try t.expectEqual(objs_before_fail + 1, fake.objects.items.len);
            const last = fake.objects.items[fake.objects.items.len - 1];
            try t.expectEqualStrings("retried.parquet", last.key);
            try t.expectEqualStrings(want_mp_etag, last.etag);
        }
    }

    // 2. Azure: PutBlob (SharedKey), multi-block PutBlock+PutBlockList (SAS) across -j1 and -j4
    // with exact byte-for-byte equality, read-back integrity, failure leaves no blob, and refusals.
    {
        var fake: zpq.io.fake_azure.FakeAzure = undefined;
        try fake.start(a);
        defer fake.deinit();
        const key_b64 = "dGVzdC1zaGFyZWQta2V5LWJ5dGVzLTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDEyMzQ1Njc4OTA=";
        const sas = "sv=2023-11-03&ss=b&srt=o&sp=rcw&se=2099-01-01T00:00:00Z&spr=https,http&sig=REMOTEOUTSIG";
        fake.expected_shared_key = key_b64;
        fake.expected_sas = sas;

        const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
        defer a.free(ep);
        const az_key_env_lines = [_:null]?[*:0]const u8{
            ep,
            "AZURE_STORAGE_ACCOUNT=testacct",
            "AZURE_STORAGE_KEY=" ++ key_b64,
        };
        const az_sas_env_lines = [_:null]?[*:0]const u8{
            ep,
            "AZURE_STORAGE_ACCOUNT=testacct",
        };
        const az_key_env: std.process.Environ = .{ .block = .{ .slice = &az_key_env_lines } };
        const az_sas_env: std.process.Environ = .{ .block = .{ .slice = &az_sas_env_lines } };

        // 2a. Single-blob PutBlob via SharedKey -> exact byte equality with local reference.
        {
            var tr: spine.Transport = .{ .gpa = a, .io = io, .env = az_key_env };
            defer tr.deinit();
            var dg: zpq.core.diag.Diag = .{};
            try run(a, io, .{
                .sql = sql,
                .output = "az://ctr/single.parquet",
                .format = .parquet,
                .fsync = false,
                .workers = 2,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &tr, &dg);
            try t.expectEqual(@as(u32, 1), fake.puts);
            try t.expectEqual(@as(usize, 1), fake.blobs.items.len);
            try t.expectEqualStrings("single.parquet", fake.blobs.items[0].name);
            try t.expectEqualSlices(u8, ref_bytes, fake.blobs.items[0].data);
        }

        // 2b. Multi-block PutBlock + PutBlockList via SAS at -j1 and -j4 -> byte-for-byte identical
        // to each other and to local reference, plus readable back through spine.
        {
            var tr: spine.Transport = .{ .gpa = a, .io = io, .env = az_sas_env };
            defer tr.deinit();
            var dg: zpq.core.diag.Diag = .{};
            for ([_]struct { name: []const u8, w: usize }{
                .{ .name = "multi_j1.parquet", .w = 1 },
                .{ .name = "multi_j4.parquet", .w = 4 },
            }) |case| {
                const url = try std.fmt.allocPrint(a, "https://testacct.blob.core.windows.net/ctr/{s}?{s}", .{ case.name, sas });
                defer a.free(url);
                try run(a, io, .{
                    .sql = sql,
                    .output = url,
                    .format = .parquet,
                    .remote_part_size = 4096,
                    .fsync = false,
                    .workers = case.w,
                    .memory = null,
                    .explain = false,
                    .summary = false,
                }, &tr, &dg);
                const last = fake.blobs.items[fake.blobs.items.len - 1];
                try t.expectEqualStrings(case.name, last.name);
                try t.expectEqualSlices(u8, ref_bytes, last.data);
            }
            try t.expect(fake.put_blocks >= 4);
            try t.expectEqual(@as(u32, 2), fake.put_block_lists);

            // Read back the uploaded blob through spine to verify round-trip integrity.
            const rb_out = try std.fs.path.join(a, &.{ dir_path, "rb_count.jsonl" });
            defer a.free(rb_out);
            try run(a, io, .{
                .sql = "SELECT count(*) AS n FROM 'https://testacct.blob.core.windows.net/ctr/multi_j4.parquet?" ++ sas ++ "'",
                .output = rb_out,
                .format = .jsonl,
                .fsync = false,
                .workers = 2,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &tr, &dg);
            const got_count = try tmp.dir.readFileAlloc(io, "rb_count.jsonl", a, .limited(1024));
            defer a.free(got_count);
            try t.expectEqualStrings("{\"n\":8000}\n", got_count);
        }

        // 2c. Failure during upload leaves NO visible blob in FakeAzure.
        {
            var tr: spine.Transport = .{ .gpa = a, .io = io, .env = az_key_env };
            defer tr.deinit();
            var dg: zpq.core.diag.Diag = .{};
            const blobs_before = fake.blobs.items.len;
            fake.fail_next_status = 403;
            fake.fail_next_code = "AuthorizationFailure";
            fake.fail_next_count = 100;
            try t.expectError(error.AccessDenied, run(a, io, .{
                .sql = sql,
                .output = "az://ctr/never_visible.parquet",
                .format = .parquet,
                .remote_part_size = 4096,
                .fsync = false,
                .workers = 2,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &tr, &dg));
            try t.expectEqual(blobs_before, fake.blobs.items.len);
            fake.fail_next_count = 0;
        }

        // 2d. Refusals: text format to remote URL -> BadArgs; ?snapshot= on -o -> BadOutputUrl; damaged SAS -> DamagedAzureSas.
        {
            var tr: spine.Transport = .{ .gpa = a, .io = io, .env = az_key_env };
            defer tr.deinit();
            var dg: zpq.core.diag.Diag = .{};
            try t.expectError(error.BadArgs, run(a, io, .{
                .sql = sql,
                .output = "az://ctr/out.jsonl",
                .format = .jsonl,
                .fsync = false,
                .workers = 1,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &tr, &dg));
            try t.expectError(error.BadOutputUrl, run(a, io, .{
                .sql = sql,
                .output = "https://testacct.blob.core.windows.net/ctr/out.parquet?snapshot=2024-01-01T00:00:00.0000000Z",
                .format = .parquet,
                .fsync = false,
                .workers = 1,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &tr, &dg));
            try t.expectError(error.DamagedAzureSas, run(a, io, .{
                .sql = sql,
                .output = "az://ctr/out.parquet?sv=2023-11-03&sig=bad/raw=",
                .format = .parquet,
                .fsync = false,
                .workers = 1,
                .memory = null,
                .explain = false,
                .summary = false,
            }, &tr, &dg));

            // 2e. InputOutputSame: direct, join, CTE, UNION arm, and cross-scheme Azure URLs are refused,
            // while historical ?snapshot= inputs targeting the live blob are allowed.
            try t.expectError(error.InputOutputSame, spine.output_remote.checkNotInput(a, az_key_env, "s3://bkt/a.parquet", &.{"s3://bkt/a.parquet"}));
            try t.expectError(error.InputOutputSame, spine.output_remote.checkNotInput(a, az_key_env, "s3://bkt/dir/b.parquet", &.{ "s3://bkt/dir/a.parquet", "s3://bkt/dir/b.parquet" }));
            try t.expectError(
                error.InputOutputSame,
                spine.output_remote.checkNotInput(a, az_key_env, "az://ctr/single.parquet", &.{"https://testacct.blob.core.windows.net/ctr/single.parquet?" ++ sas}),
            );
            try spine.output_remote.checkNotInput(
                a,
                az_key_env,
                "az://ctr/single.parquet",
                &.{"https://testacct.blob.core.windows.net/ctr/single.parquet?snapshot=2024-01-01T00:00:00.0000000Z"},
            );
            for ([_][]const u8{
                "SELECT id FROM 'az://ctr/single.parquet'",
                "SELECT a.id FROM 'az://ctr/multi_j1.parquet' a JOIN 'az://ctr/single.parquet' b ON a.id = b.id",
                "WITH t AS (SELECT id FROM 'az://ctr/single.parquet') SELECT * FROM t",
                "SELECT id FROM 'az://ctr/multi_j1.parquet' UNION ALL SELECT id FROM 'az://ctr/single.parquet'",
            }) |same_sql| {
                try t.expectError(error.InputOutputSame, run(a, io, .{
                    .sql = same_sql,
                    .output = "https://testacct.blob.core.windows.net/ctr/single.parquet?" ++ sas,
                    .format = .parquet,
                    .fsync = false,
                    .workers = 1,
                    .memory = null,
                    .explain = false,
                    .summary = false,
                }, &tr, &dg));
            }
        }
    }
}

test "spine cli: remote S3 write at 40 MB with 8 workers handles slow out-of-order and 500/503 parts" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    const Md5 = std.crypto.hash.Md5;
    var tmp = t.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    // Build an ~11 MB multi-row-group Parquet input (8 RGs x 13,000 rows of 100-byte incompressible text)
    // so 8 workers encode concurrently under `--max-memory 40MB` and produce multiple multipart chunks.
    const schema = [_]spine.contract.Field{
        .{ .name = "id", .meaning = spine.contract.Meaning.int64, .nullable = false },
        .{ .name = "payload", .meaning = .text, .nullable = false },
    };
    const rgs: usize = 8;
    const rg_rows: usize = 13_000;
    const text_len: usize = 96;
    const in_path = try std.fs.path.join(a, &.{ dir_path, "big_in.parquet" });
    defer a.free(in_path);
    {
        const ps = try spine.parquet.ParquetSink.init(a, &schema, null);
        defer ps.deinit();
        ps.options.cuts = .{ .rows = rg_rows, .bytes = 64 << 20 };
        const sink = ps.sink();

        const ids = try a.alloc(i64, rg_rows);
        defer a.free(ids);
        const texts = try a.alloc(spine.contract.Text, rg_rows);
        defer a.free(texts);
        const buf = try a.alloc(u8, rg_rows * text_len);
        defer a.free(buf);
        const alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ-_";
        var rng: u64 = 0x9e3779b97f4a7c15;
        for (0..rgs) |rg| {
            for (0..rg_rows) |i| {
                ids[i] = @intCast(rg * rg_rows + i);
                const slot = buf[i * text_len ..][0..text_len];
                for (slot) |*ch| {
                    rng ^= rng >> 12;
                    rng ^= rng << 25;
                    rng ^= rng >> 27;
                    ch.* = alphabet[@intCast((rng *% 0x2545f4914f6cdd1d) >> 58)];
                }
                texts[i] = slot;
            }
            try sink.write(sink.ctx, .{ .tile = .{
                .len = rg_rows,
                .columns = &.{
                    .{ .data = .{ .int = ids } },
                    .{ .data = .{ .bytes = texts } },
                },
            } });
        }
        try sink.commit(sink.ctx);
        var file = try tmp.dir.createFile(io, "big_in.parquet", .{ .truncate = true });
        defer file.close(io);
        try file.writeStreamingAll(io, ps.committed);
    }

    // Re-encode through the full 8-worker keeper (SELECT id + 1 prevents raw copy) so encoder and
    // part buffers share the 40 MB budget. Capture the exact local reference bytes first.
    const sql = try std.fmt.allocPrint(a, "SELECT id + 1 AS id, payload FROM '{s}'", .{in_path});
    defer a.free(sql);
    const ref_path = try std.fs.path.join(a, &.{ dir_path, "big_ref.parquet" });
    defer a.free(ref_path);
    {
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
        defer tr.deinit();
        var dg: zpq.core.diag.Diag = .{};
        try run(a, io, .{
            .sql = sql,
            .output = ref_path,
            .format = .parquet,
            .fsync = false,
            .workers = 1,
            .memory = 40 * 1024 * 1024,
            .explain = false,
            .summary = false,
        }, &tr, &dg);
    }
    const ref_bytes = try tmp.dir.readFileAlloc(io, "big_ref.parquet", a, .limited(32 << 20));
    defer a.free(ref_bytes);
    try t.expect(ref_bytes.len > 9 * 1024 * 1024);

    const multipartEtag = struct {
        fn compute(alloc: std.mem.Allocator, data: []const u8, part_size: usize) ![]u8 {
            var h = Md5.init(.{});
            var off: usize = 0;
            var nparts: usize = 0;
            while (off < data.len) : (off += part_size) {
                var pmd5: [Md5.digest_length]u8 = undefined;
                Md5.hash(data[off..@min(data.len, off + part_size)], &pmd5, .{});
                h.update(&pmd5);
                nparts += 1;
            }
            var d: [Md5.digest_length]u8 = undefined;
            h.final(&d);
            return std.fmt.allocPrint(alloc, "{x}-{d}", .{ d, nparts });
        }
    }.compute;

    const want_etag_2m = try multipartEtag(a, ref_bytes, 2 * 1024 * 1024);
    defer a.free(want_etag_2m);
    const want_etag_8m = try multipartEtag(a, ref_bytes, 8 * 1024 * 1024);
    defer a.free(want_etag_8m);

    var fake: zpq.io.fake_s3.FakeS3 = undefined;
    try fake.start(a);
    defer fake.deinit();

    const ep = try std.fmt.allocPrintSentinel(a, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{fake.port}, 0);
    defer a.free(ep);
    const env_lines = [_:null]?[*:0]const u8{
        ep,
        "AWS_REGION=us-east-1",
        "AWS_ACCESS_KEY_ID=fake-access",
        "AWS_SECRET_ACCESS_KEY=sk",
    };
    const env: std.process.Environ = .{ .block = .{ .slice = &env_lines } };

    // 1. 40 MB budget, 8 workers, 2 MiB parts (2 in flight): odd parts take 2 s, even parts 50 ms ->
    //    parts complete out of order under backpressure without deadlocking or starving partWorker.
    {
        fake.part_delay_odd_ms = 2000;
        fake.part_delay_even_ms = 50;
        fake.max_part_completed = 0;
        fake.part_out_of_order = 0;
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = env };
        defer tr.deinit();
        var dg: zpq.core.diag.Diag = .{};
        try run(a, io, .{
            .sql = sql,
            .output = "s3://bkt/slow_ooo_2m.parquet",
            .format = .parquet,
            .remote_part_size = 2 * 1024 * 1024,
            .fsync = false,
            .workers = 8,
            .memory = 40 * 1024 * 1024,
            .explain = false,
            .summary = false,
        }, &tr, &dg);
        try t.expectEqual(@as(usize, 0), fake.uploads.items.len);
        try t.expect(fake.part_out_of_order > 0);
        const obj = fake.object("slow_ooo_2m.parquet") orelse return error.TestUnexpectedResult;
        try t.expectEqualStrings(want_etag_2m, obj.etag);
    }

    // 2. 40 MB budget, 8 workers, default 8 MiB parts (1 in flight): slow 2 s first part while
    //    8 workers share the 40 MB budget -> finishes cleanly with exact multipart ETag.
    {
        fake.part_delay_odd_ms = 2000;
        fake.part_delay_even_ms = 50;
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = env };
        defer tr.deinit();
        var dg: zpq.core.diag.Diag = .{};
        try run(a, io, .{
            .sql = sql,
            .output = "s3://bkt/slow_8m.parquet",
            .format = .parquet,
            .fsync = false,
            .workers = 8,
            .memory = 40 * 1024 * 1024,
            .explain = false,
            .summary = false,
        }, &tr, &dg);
        try t.expectEqual(@as(usize, 0), fake.uploads.items.len);
        const obj = fake.object("slow_8m.parquet") orelse return error.TestUnexpectedResult;
        try t.expectEqualStrings(want_etag_8m, obj.etag);
    }

    // 3. 40 MB budget, 8 workers, 500/503 on every 3rd part PUT -> retries cleanly under budget
    //    with zero open uploads and exact multipart ETag.
    {
        fake.part_delay_odd_ms = 0;
        fake.part_delay_even_ms = 0;
        fake.fail_every_nth_part = 3;
        fake.part_puts_seen = 0;
        fake.part_5xx_sent = 0;
        var tr: spine.Transport = .{ .gpa = a, .io = io, .env = env };
        defer tr.deinit();
        var dg: zpq.core.diag.Diag = .{};
        try run(a, io, .{
            .sql = sql,
            .output = "s3://bkt/retry_5xx.parquet",
            .format = .parquet,
            .remote_part_size = 2 * 1024 * 1024,
            .fsync = false,
            .workers = 8,
            .memory = 40 * 1024 * 1024,
            .explain = false,
            .summary = false,
        }, &tr, &dg);
        try t.expect(fake.part_5xx_sent >= 2);
        try t.expectEqual(@as(usize, 0), fake.uploads.items.len);
        const obj = fake.object("retry_5xx.parquet") orelse return error.TestUnexpectedResult;
        try t.expectEqualStrings(want_etag_2m, obj.etag);
    }
}

test "spine cli: zero-copy coalescing produces identical bytes across -j1/-j8, 40MB, --columns, and S3 input" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);

    // Build a 16-RG x 2,000-row SNAPPY Parquet input (32,000 rows, 3 columns: INT64, dict-coded BYTE_ARRAY, DOUBLE)
    // so coalescing merges small groups across -j1, -j8, 40 MB, --columns projections, and S3 input.
    const schema = [_]spine.contract.Field{
        .{ .name = "id", .meaning = spine.contract.Meaning.int64, .nullable = false },
        .{ .name = "cat", .meaning = .text, .nullable = false },
        .{ .name = "val", .meaning = .{ .float = .f64 }, .nullable = false },
    };
    const rgs: usize = 16;
    const rg_rows: usize = 2_000;
    const in_path = try std.fs.path.join(a, &.{ dir_path, "coal16.parquet" });
    defer a.free(in_path);
    {
        const ps = try spine.parquet.ParquetSink.init(a, &schema, null);
        defer ps.deinit();
        ps.options.cuts = .{ .rows = rg_rows, .bytes = 64 << 20 };
        const sink = ps.sink();

        const ids = try a.alloc(i64, rg_rows);
        defer a.free(ids);
        const cats = try a.alloc(spine.contract.Text, rg_rows);
        defer a.free(cats);
        const vals = try a.alloc(f64, rg_rows);
        defer a.free(vals);
        const cat_buf = try a.alloc(u8, rg_rows * 10);
        defer a.free(cat_buf);

        for (0..rgs) |rg| {
            for (0..rg_rows) |i| {
                const row = rg * rg_rows + i;
                ids[i] = @intCast(row);
                const slot = cat_buf[i * 10 ..][0..10];
                _ = std.fmt.bufPrint(slot, "cat_{d:0>6}", .{(row % 250) + (rg % 5) * 50}) catch unreachable;
                cats[i] = slot;
                vals[i] = @as(f64, @floatFromInt(row % 97)) * 0.25;
            }
            try sink.write(sink.ctx, .{ .tile = .{
                .len = rg_rows,
                .columns = &.{
                    .{ .data = .{ .int = ids } },
                    .{ .data = .{ .bytes = cats } },
                    .{ .data = .{ .double = vals } },
                },
            } });
        }
        try sink.commit(sink.ctx);
        var f = try tmp.dir.createFile(io, "coal16.parquet", .{ .truncate = true });
        defer f.close(io);
        try f.writeStreamingAll(io, ps.committed);
    }
    const in_bytes = try tmp.dir.readFileAlloc(io, "coal16.parquet", a, .limited(32 << 20));
    defer a.free(in_bytes);

    const runCopy = struct {
        fn go(
            alloc: std.mem.Allocator,
            io_: std.Io,
            dir: std.Io.Dir,
            base_dir: []const u8,
            name: []const u8,
            opts: Options,
            tr: *spine.Transport,
        ) ![]u8 {
            const out_path = try std.fs.path.join(alloc, &.{ base_dir, name });
            defer alloc.free(out_path);
            var o = opts;
            o.output = out_path;
            o.format = .parquet;
            o.fsync = false;
            var dg: zpq.core.diag.Diag = .{};
            try run(alloc, io_, o, tr, &dg);
            return dir.readFileAlloc(io_, name, alloc, .limited(32 << 20));
        }
    }.go;

    var local_tr: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer local_tr.deinit();

    const sql_all = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{in_path});
    defer a.free(sql_all);

    // 1. Unlimited whole copy: -j1 and -j8 coalesce 16 RGs -> 1 RG with identical bytes.
    const whole_j1 = try runCopy(a, io, tmp.dir, dir_path, "whole_j1.parquet", .{
        .sql = sql_all,
        .output = null,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &local_tr);
    defer a.free(whole_j1);
    const whole_j8 = try runCopy(a, io, tmp.dir, dir_path, "whole_j8.parquet", .{
        .sql = sql_all,
        .output = null,
        .workers = 8,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &local_tr);
    defer a.free(whole_j8);
    try t.expectEqualSlices(u8, whole_j1, whole_j8);
    {
        var meta = try zpq.core.parquet.metadata.open(a, whole_j1);
        defer meta.deinit(a);
        try t.expectEqual(@as(usize, 1), meta.row_groups.items.len);
        try t.expectEqual(@as(i64, @intCast(rgs * rg_rows)), meta.num_rows);
    }

    // 2. Bounded at --max-memory 40MB: -j1 and -j8 produce identical bytes.
    const mem40_j1 = try runCopy(a, io, tmp.dir, dir_path, "mem40_j1.parquet", .{
        .sql = sql_all,
        .output = null,
        .workers = 1,
        .memory = 40 * 1024 * 1024,
        .explain = false,
        .summary = false,
    }, &local_tr);
    defer a.free(mem40_j1);
    const mem40_j8 = try runCopy(a, io, tmp.dir, dir_path, "mem40_j8.parquet", .{
        .sql = sql_all,
        .output = null,
        .workers = 8,
        .memory = 40 * 1024 * 1024,
        .explain = false,
        .summary = false,
    }, &local_tr);
    defer a.free(mem40_j8);
    try t.expectEqualSlices(u8, mem40_j1, mem40_j8);

    // 3. Projected `--columns` (both single-column zero-copy and two-column packed paths): -j1 == -j8.
    const inputs_local = [_][]const u8{in_path};
    const cols1 = [_][]const u8{"cat"};
    const cols2 = [_][]const u8{ "id", "val" };
    const col1_j1 = try runCopy(a, io, tmp.dir, dir_path, "col1_j1.parquet", .{
        .flags = .{ .inputs = &inputs_local, .names = &cols1 },
        .output = null,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &local_tr);
    defer a.free(col1_j1);
    const col1_j8 = try runCopy(a, io, tmp.dir, dir_path, "col1_j8.parquet", .{
        .flags = .{ .inputs = &inputs_local, .names = &cols1 },
        .output = null,
        .workers = 8,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &local_tr);
    defer a.free(col1_j8);
    try t.expectEqualSlices(u8, col1_j1, col1_j8);

    const col2_j1 = try runCopy(a, io, tmp.dir, dir_path, "col2_j1.parquet", .{
        .flags = .{ .inputs = &inputs_local, .names = &cols2 },
        .output = null,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &local_tr);
    defer a.free(col2_j1);
    const col2_j8 = try runCopy(a, io, tmp.dir, dir_path, "col2_j8.parquet", .{
        .flags = .{ .inputs = &inputs_local, .names = &cols2 },
        .output = null,
        .workers = 8,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &local_tr);
    defer a.free(col2_j8);
    try t.expectEqualSlices(u8, col2_j1, col2_j8);

    // 4. S3 input via FakeS3: whole copy and `--columns` at -j1 and -j8 produce the exact same bytes as local input.
    {
        var fake: zpq.io.fake_s3.FakeS3 = undefined;
        try fake.start(a);
        defer fake.deinit();
        try fake.serveBytes("in16.parquet", in_bytes);

        const ep = try std.fmt.allocPrintSentinel(a, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{fake.port}, 0);
        defer a.free(ep);
        const env_lines = [_:null]?[*:0]const u8{
            ep,
            "AWS_REGION=us-east-1",
            "AWS_ACCESS_KEY_ID=fake-access",
            "AWS_SECRET_ACCESS_KEY=sk",
        };
        const env: std.process.Environ = .{ .block = .{ .slice = &env_lines } };
        var s3_tr: spine.Transport = .{ .gpa = a, .io = io, .env = env };
        defer s3_tr.deinit();

        const s3_whole_j1 = try runCopy(a, io, tmp.dir, dir_path, "s3_whole_j1.parquet", .{
            .sql = "SELECT * FROM 's3://bkt/in16.parquet'",
            .output = null,
            .workers = 1,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &s3_tr);
        defer a.free(s3_whole_j1);
        const s3_whole_j8 = try runCopy(a, io, tmp.dir, dir_path, "s3_whole_j8.parquet", .{
            .sql = "SELECT * FROM 's3://bkt/in16.parquet'",
            .output = null,
            .workers = 8,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &s3_tr);
        defer a.free(s3_whole_j8);
        try t.expectEqualSlices(u8, whole_j1, s3_whole_j1);
        try t.expectEqualSlices(u8, whole_j1, s3_whole_j8);

        const inputs_s3 = [_][]const u8{"s3://bkt/in16.parquet"};
        const s3_col1 = try runCopy(a, io, tmp.dir, dir_path, "s3_col1.parquet", .{
            .flags = .{ .inputs = &inputs_s3, .names = &cols1 },
            .output = null,
            .workers = 8,
            .memory = null,
            .explain = false,
            .summary = false,
        }, &s3_tr);
        defer a.free(s3_col1);
        try t.expectEqualSlices(u8, col1_j1, s3_col1);
    }
}
