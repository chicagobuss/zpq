//! `zpq query --spine`: the query through src/spine. The help doesn't mention it: until the new path answers everything
//! the old one does, it is there to compare the two.

const std = @import("std");
const zpq = @import("zpq");
const spine = zpq.spine;

pub const Format = enum { jsonl, json, csv, parquet };

pub const Options = struct {
    sql: ?[]const u8 = null,
    flags: ?spine.Query.FlagQuery = null,
    limit: ?usize = null,
    /// A destination path, or `null` / `"-"` for standard output.
    output: ?[]const u8,
    format: Format = .jsonl,
    fsync: bool = zpq.output_publication.default_fsync,
    scan_all: bool = false,
    workers: usize,
    memory: ?usize,
    admit: ?spine.Admit = .{},
    /// Print what the query means and how it would run, and stop there.
    explain: bool,
    /// `--summary=json`: say on standard error which attempt of the plan gave the answer.
    summary: bool,
};

pub fn run(
    gpa: std.mem.Allocator,
    io: std.Io,
    options: Options,
    transport: *spine.Transport,
    diag: *zpq.core.diag.Diag,
) !void {
    const to_stdout = options.output == null or std.mem.eql(u8, options.output.?, "-");
    if (to_stdout and options.format == .parquet and !options.explain and try std.Io.File.stdout().isTty(io)) {
        std.debug.print("zpq query: refusing to write Parquet to a terminal\n", .{});
        return error.BadArgs;
    }

    const source: spine.Query.Source = if (options.sql) |sql|
        .{ .sql = sql }
    else if (options.flags) |fq|
        .{ .flags = fq }
    else
        return error.BadArgs;

    var q: spine.Query = undefined;
    q.initSource(gpa, source, options.limit, .{
        .workers = options.workers,
        .memory = options.memory,
        .copies = options.format == .parquet,
        .scan_all = options.scan_all,
        .admit = options.admit,
    }, transport, diag) catch |err| {
        if (err == error.LimitConflict) {
            std.debug.print("zpq query: --limit conflicts with SQL LIMIT\n", .{});
            return error.BadArgs;
        }
        return err;
    };
    defer q.deinit();

    if (options.explain) {
        var buffer: [4096]u8 = undefined;
        var out = std.Io.File.stdout().writer(io, &buffer);
        const explain: spine.Explain = .{ .out = &out.interface, .programs = &q.programs };
        try explain.meaning(q.bound);
        try explain.planned(q.plan);
        return out.interface.flush();
    }
    const attempt = if (to_stdout)
        try toStdout(gpa, &q, options.format, diag)
    else
        try toFile(gpa, io, &q, options.output.?, options.format, options.fsync, diag);
    if (options.summary) std.debug.print("{{\"attempt\":{d}}}\n", .{attempt});
}

const FdWriter = struct {
    fd: zpq.local_fs.fd_t,
    interface: std.Io.Writer,
    err: ?anyerror = null,

    fn init(fd: zpq.local_fs.fd_t, buf: []u8) FdWriter {
        return .{
            .fd = fd,
            .interface = .{
                .vtable = &.{ .drain = drain },
                .buffer = buf,
            },
        };
    }

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *FdWriter = @fieldParentPtr("interface", w);
        if (w.end > 0) {
            zpq.local_fs.writeAll(self.fd, w.buffer[0..w.end]) catch |e| {
                self.err = e;
                return error.WriteFailed;
            };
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
        return consumed;
    }
};

fn runTextToWriter(gpa: std.mem.Allocator, q: *const spine.Query, format: Format, writer: *std.Io.Writer, diag: *zpq.core.diag.Diag) !usize {
    return switch (format) {
        .jsonl => blk: {
            var out = spine.jsonl.Sink.init(q.schema(), writer);
            break :blk q.run(gpa, out.sink());
        },
        .json => blk: {
            var out = spine.json.Sink.init(q.schema(), writer, diag);
            break :blk q.run(gpa, out.sink());
        },
        .csv => blk: {
            var out = spine.csv.Sink.init(q.schema(), writer, diag);
            break :blk q.run(gpa, out.sink());
        },
        .parquet => unreachable,
    };
}

const FdTarget = struct {
    fd: zpq.local_fs.fd_t,
    seekable: bool,

    fn target(self: *FdTarget) spine.parquet.Target {
        return .{
            .ctx = self,
            .write = write,
            .reset = if (self.seekable) reset else null,
        };
    }

    fn write(ctx: *anyopaque, bytes: []const u8) anyerror!void {
        const self: *FdTarget = @ptrCast(@alignCast(ctx));
        try zpq.local_fs.writeAll(self.fd, bytes);
    }

    fn reset(ctx: *anyopaque) anyerror!void {
        const self: *FdTarget = @ptrCast(@alignCast(ctx));
        try zpq.local_fs.truncateToStart(self.fd);
    }
};

fn toStdout(gpa: std.mem.Allocator, q: *const spine.Query, format: Format, diag: *zpq.core.diag.Diag) !usize {
    switch (format) {
        .jsonl => {
            var out: spine.jsonl.Stdout = .{};
            return q.run(gpa, out.open(q.schema()));
        },
        .json => {
            var out: spine.json.Stdout = .{};
            return q.run(gpa, out.open(q.schema(), diag));
        },
        .csv => {
            var out: spine.csv.Stdout = .{};
            return q.run(gpa, out.open(q.schema(), diag));
        },
        .parquet => {
            var dst: FdTarget = .{ .fd = std.Io.File.stdout().handle, .seekable = false };
            var file = spine.parquet.ParquetSink.initTarget(q.schema(), dst.target());
            defer file.deinit();
            return q.run(gpa, file.sink());
        },
    }
}

fn collectInputs(gpa: std.mem.Allocator, sources: anytype) !std.ArrayList([]const u8) {
    var list: std.ArrayList([]const u8) = .empty;
    errdefer list.deinit(gpa);
    for (sources) |src| {
        if (src.paths.len == 0) {
            try list.append(gpa, src.name);
        } else {
            try list.appendSlice(gpa, src.paths);
        }
    }
    return list;
}

/// The file is there in full or not at all.
fn toFile(
    gpa: std.mem.Allocator,
    io: std.Io,
    q: *const spine.Query,
    path: []const u8,
    format: Format,
    fsync: bool,
    diag: *zpq.core.diag.Diag,
) !usize {
    var inputs = try collectInputs(gpa, q.bound.sources);
    defer inputs.deinit(gpa);
    var publication: zpq.output_publication.OutputPublication = .{ .fsync = fsync };
    defer publication.abort();
    _ = publication.prepare(io, path, inputs.items) catch |err| {
        switch (err) {
            error.InputOutputSame => std.debug.print("zpq query: input and output must be different files\n", .{}),
            error.OutputNotRegular => std.debug.print("zpq query: output must be a regular file\n", .{}),
            else => {},
        }
        return err;
    };
    const fd = publication.fd orelse return error.BadOutputUrl;
    const attempt = if (format == .parquet) blk: {
        var dst: FdTarget = .{ .fd = fd, .seekable = true };
        var file = spine.parquet.ParquetSink.initTarget(q.schema(), dst.target());
        defer file.deinit();
        break :blk try q.run(gpa, file.sink());
    } else blk: {
        var buf: [4096]u8 = undefined;
        var fw = FdWriter.init(fd, &buf);
        const att = runTextToWriter(gpa, q, format, &fw.interface, diag) catch |err| {
            return if (err == error.WriteFailed) fw.err orelse err else err;
        };
        break :blk att;
    };
    try publication.commit(io);
    return attempt;
}

test "spine cli: collectInputs uses name when paths is empty" {
    const FakeSource = struct { name: []const u8, paths: []const []const u8 = &.{} };
    const sources = [_]FakeSource{
        .{ .name = "one.parquet" },
        .{ .name = "*.parquet", .paths = &.{ "a.parquet", "b.parquet" } },
    };
    var got = try collectInputs(std.testing.allocator, &sources);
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
            try std.testing.expect(st.op.read.filter == null);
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

    const sql_comma3 = try std.fmt.allocPrint(a, "SELECT * FROM '{s}' a, '{s}' b, '{s}' c WHERE a.ax = c.cx AND c.cy = b.bx ORDER BY a.ax", .{ a_path, b_path, c_path });
    defer a.free(sql_comma3);
    const out_comma3 = try runQuery(a, io, &tmp, dir_path, sql_comma3, &transport, &diag);
    defer a.free(out_comma3);
    try std.testing.expectEqualStrings(
        "{\"ax\":10,\"k\":1,\"av\":\"x\",\"bx\":100,\"k_1\":1,\"bv\":\"b1\",\"cx\":10,\"cy\":100,\"cv\":\"c1\"}\n" ++
            "{\"ax\":40,\"k\":1,\"av\":\"x\",\"bx\":100,\"k_1\":1,\"bv\":\"b1\",\"cx\":40,\"cy\":100,\"cv\":\"c2\"}\n",
        out_comma3,
    );

    const sql_cartesian = try std.fmt.allocPrint(a, "SELECT a.ax FROM '{s}' a, '{s}' b WHERE a.ax = 10", .{ a_path, b_path });
    defer a.free(sql_cartesian);
    try std.testing.expectError(error.UnsupportedQuery, runQuery(a, io, &tmp, dir_path, sql_cartesian, &transport, &diag));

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

    // 4. Flags-only behaviors: --columns file-order dedup, bare-word filter, VARCHAR vs number, --limit 0 scalar agg,
    //    and --group-by with empty --aggregate "".
    try run(a, io, .{ .flags = .{ .inputs = &.{p1}, .columns = "v,k,v", .filter = "s = hi" }, .output = out_a, .format = .jsonl, .fsync = false, .workers = 1, .memory = null, .explain = false, .summary = false }, &transport, &diag);
    const got_cols = try tmp.dir.readFileAlloc(io, "out_a", a, .limited(1 << 20));
    defer a.free(got_cols);
    try std.testing.expectEqualStrings("{\"k\":1,\"v\":10}\n", got_cols);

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
