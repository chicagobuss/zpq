//! What an error says of the file that it is about, for whoever has to find out which of a thousand it was.
const std = @import("std");
const t = std.testing;
const c = @import("contract.zig");
const drive = @import("drive.zig");
const query = @import("query.zig");
const read = @import("read.zig");
const work = @import("work.zig");
const parquet_out = @import("output/parquet.zig");
const metadata = @import("../core/parquet/metadata.zig");
const schema = @import("../core/schema.zig");
const thrift = @import("../core/thrift.zig");
const Diag = @import("../core/diag.zig").Diag;
const Settings = @import("choose.zig").Settings;

const io = std.Io.Threaded.global_single_threaded.io();
const fixture = "ci/fixtures/parquet/full_match.parquet";

/// What a query writes. If it fails, `diag` says why.
fn answer(a: std.mem.Allocator, sql: []const u8, settings: Settings, diag: *Diag) ![]const u8 {
    var q: query.Query = undefined;
    try q.initSource(t.allocator, .{ .sql = sql }, null, settings, null, diag);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return out.written();
}

/// A folder with two files alike. In the second, the one data page of column `column` in row group `group` is damaged.
const Folder = struct {
    tmp: t.TmpDir,
    path: []const u8,

    fn init(a: std.mem.Allocator, group: usize, column: usize) !Folder {
        var tmp = t.tmpDir(.{});
        errdefer tmp.cleanup();
        const bytes = try std.Io.Dir.cwd().readFileAlloc(io, fixture, a, .unlimited);
        try tmp.dir.writeFile(io, .{ .sub_path = "a.parquet", .data = bytes });
        const meta = try metadata.open(a, bytes);
        const page = bytes[@intCast(meta.row_groups.items[group].columns.items[column].meta_data.?.data_page_offset)..];
        var header: thrift.Reader = .init(page);
        const size = (try schema.PageHeader.read(&header)).compressed_page_size;
        @memset(page[header.pos..][0..@intCast(size)], 0xff);
        try tmp.dir.writeFile(io, .{ .sub_path = "b.parquet", .data = bytes });
        return .{ .tmp = tmp, .path = try tmp.dir.realPathFileAlloc(io, ".", a) };
    }
};

test "engine errors: a damaged page is named by its file, row group, column and page, whoever comes to it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Column `x` is the fourth of ts, b, s, x, n and u. Its page 0 is the dictionary.
    var folder: Folder = try .init(a, 5, 3);
    defer folder.tmp.cleanup();
    const damaged = try std.fs.path.join(a, &.{ folder.path, "b.parquet" });
    for ([_][]const u8{
        "SELECT x FROM $",
        "SELECT u, x, ts FROM $",
        "SELECT ts, n FROM $ WHERE x > 5",
        "SELECT sum(x) AS s, max(n) AS n FROM $",
        "SELECT x, count(*) AS n FROM $ GROUP BY x",
        "SELECT s, sum(x) AS x FROM $ GROUP BY s ORDER BY s",
        // The best row groups are read first.
        "SELECT ts, x FROM $ ORDER BY ts DESC LIMIT 900",
        "SELECT sum(r.x) AS x FROM (SELECT DISTINCT b AS k FROM $) l JOIN $ r ON l.k = r.b",
    }) |words| for ([_]usize{ 1, 8 }) |workers| for ([_]?usize{ null, 64 << 20 }) |memory| {
        const files = try std.fmt.allocPrint(a, "'{s}/*.parquet'", .{folder.path});
        const sql = try std.mem.replaceOwned(u8, a, words, "$", files);
        var diag: Diag = .{};
        errdefer std.debug.print("{s}, {d} workers: {any}\n", .{ words, workers, diag.detail });
        const settings: Settings = .{ .workers = workers, .all_workers = true, .memory = memory };
        try t.expectError(error.DecompressionFailed, answer(a, sql, settings, &diag));
        try t.expectEqualStrings(damaged, diag.input.?);
        const at = diag.detail.decode;
        try t.expectEqualStrings(damaged, at.input);
        try t.expectEqual(5, at.row_group);
        try t.expectEqualStrings("x", at.column.get());
        try t.expectEqual(1, at.page);
    };
}

test "engine errors: what nobody needs leaves no trace, whatever is the matter with it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var folder: Folder = try .init(a, 0, 3);
    defer folder.tmp.cleanup();
    for ([_]struct { []const u8, usize }{
        // The first file alone has 1600 rows, and other workers are in the second one by then.
        .{ "SELECT x FROM $ LIMIT 1500", 1500 },
        .{ "SELECT ts FROM $ WHERE x IS NOT NULL LIMIT 1", 1 },
        // Its damaged row group has only smaller values.
        .{ "SELECT ts, x FROM $ ORDER BY ts DESC LIMIT 20", 20 },
        .{ "SELECT x FROM $ WHERE ts > 1000 LIMIT 5000", 1198 },
    }) |case| for ([_]usize{ 1, 8 }) |workers| {
        const files = try std.fmt.allocPrint(a, "'{s}/*.parquet'", .{folder.path});
        const sql = try std.mem.replaceOwned(u8, a, case[0], "$", files);
        errdefer std.debug.print("{s}, {d} workers\n", .{ case[0], workers });
        var diag: Diag = .{};
        const got = try answer(a, sql, .{ .workers = workers, .all_workers = true }, &diag);
        try t.expectEqual(case[1], std.mem.countScalar(u8, got, '\n'));
        try t.expect(diag.input == null and diag.detail == .none);
    };
}

/// A reader of files one of which changes while a worker has the first rows of segment `n` of it.
const Changing = struct {
    file: std.Io.File,
    n: usize,
    /// The segment that each worker is in.
    at: [4]usize = undefined,
    changed: std.atomic.Value(bool) = .init(false),
    inner: c.Reader = undefined,
    vtable: c.Reader.VTable = undefined,

    fn open(ctx: ?*anyopaque, lease: c.Lease, source: c.Source, plan: c.ReadPlan, workers: usize, cuts: []const c.Cut, evaluator: c.Evaluator, lent: c.Lent) !c.Reader {
        const r = of(ctx.?);
        r.inner = try read.open(null, lease, source, plan, workers, cuts, evaluator, lent);
        r.vtable = .{ .segment = segment, .nextTile = nextTile, .close = close, .deinit = deinit };
        return .{ .ctx = r, .vtable = &r.vtable };
    }
    fn of(ctx: *anyopaque) *Changing {
        return @ptrCast(@alignCast(ctx));
    }
    fn segment(ctx: *anyopaque, worker: usize, n: usize) !bool {
        const r = of(ctx);
        r.at[worker] = n;
        return r.inner.segment(worker, n);
    }
    fn nextTile(ctx: *anyopaque, worker: usize, feedback: c.Feedback) !?c.Next {
        const r = of(ctx);
        const next = try r.inner.nextTile(worker, feedback) orelse return null;
        if (next == .offer and r.at[worker] == r.n and !r.changed.swap(true, .acq_rel)) {
            try std.Io.sleep(t.io, .fromMilliseconds(20), .awake); // or the time of the change may look the same
            try r.file.writePositionalAll(t.io, "P", 0);
        }
        return next;
    }
    fn close(ctx: *anyopaque) void {
        of(ctx).inner.close();
    }
    fn deinit(ctx: *anyopaque) void {
        of(ctx).inner.deinit();
    }
};

test "engine errors: a file that changes under the last rows of a LIMIT, or under a step that fails, is named" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const names = [_][]const u8{ "a.parquet", "b.parquet" };
    // Each has eight row groups of 500 rows.
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, "ci/fixtures/parquet/bloom_keys.parquet", a, .unlimited);
    for (names) |name| try tmp.dir.writeFile(io, .{ .sub_path = name, .data = bytes });
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    for ([_]struct { []const u8, usize, usize }{
        .{ "SELECT * FROM '{s}/*.parquet' LIMIT 4200", 8, 1 },
        .{ "SELECT 1 / (id - 16) AS v FROM '{s}/*.parquet'", 0, 0 },
    }) |case| for ([_]usize{ 1, 4 }) |workers| {
        errdefer std.debug.print("{s}, {d} workers\n", .{ case[0], workers });
        const file = try tmp.dir.openFile(t.io, names[case[2]], .{ .mode = .read_write });
        defer file.close(t.io);
        var changing: Changing = .{ .file = file, .n = case[1] };
        var q: query.Query = undefined;
        const sql = try std.mem.replaceOwned(u8, a, case[0], "{s}", dir);
        try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true }, null, null);
        defer q.deinit();
        var out: std.Io.Writer.Allocating = .init(a);
        var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
        var state: c.Run = .{ .plan = &q.plan };
        const host: drive.Host = .{
            .allocator = t.allocator,
            .held = q.keeps(),
            .open = Changing.open,
            .transport = &changing,
            .start = work.start,
        };
        try t.expectError(error.SourceChanged, drive.run(host, &state, sink.sink()));
        try t.expectEqual(case[2], state.failed.?.at.file);
    };
}

test "engine errors: an error of a step after the reader says nothing of a file" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_]usize{ 1, 8 }) |workers| {
        var diag: Diag = .{};
        const sql = "SELECT CAST(s AS BIGINT) AS i FROM '" ++ fixture ++ "'";
        const settings: Settings = .{ .workers = workers, .all_workers = true };
        if (answer(arena.allocator(), sql, settings, &diag)) |_| return error.TestUnexpectedResult else |_| {}
        try t.expect(diag.input == null and diag.detail != .decode);
    }
}

test "engine errors: a file that can't be opened or isn't one is named, and so is a pattern without files" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    try tmp.dir.writeFile(io, .{ .sub_path = "empty.parquet", .data = "" });
    try tmp.dir.writeFile(io, .{ .sub_path = "short.parquet", .data = "PAR1" });
    try tmp.dir.writeFile(io, .{ .sub_path = "text.parquet", .data = "What is this? It has no footer." });
    const good = try std.Io.Dir.cwd().readFileAlloc(io, fixture, a, .unlimited);
    try tmp.dir.writeFile(io, .{ .sub_path = "0.parquet", .data = good });
    // Its footer begins with something else.
    @memset(good[good.len - 8 - std.mem.readInt(u32, good[good.len - 8 ..][0..4], .little) ..][0..16], 0xff);
    try tmp.dir.writeFile(io, .{ .sub_path = "footer.parquet", .data = good });
    for ([_]struct { []const u8, []const u8, anyerror, ?anyerror }{
        .{ "none.parquet", "none.parquet", error.OpenFailed, error.FileNotFound },
        .{ "none*.parquet", "none*.parquet", error.NoFiles, null },
        .{ "empty.parquet", "empty.parquet", error.EmptyFile, error.EmptyFile },
        .{ "short.parquet", "short.parquet", error.NotParquet, error.TooSmall },
        .{ "text.parquet", "text.parquet", error.NotParquet, error.BadMagic },
        .{ "footer.parquet", "footer.parquet", error.NotParquet, null },
        // The first that is no good, among others.
        .{ "*.parquet", "empty.parquet", error.EmptyFile, error.EmptyFile },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var diag: Diag = .{};
        const target = try std.fs.path.join(a, &.{ dir, case[0] });
        const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{target});
        try t.expectError(case[2], answer(a, sql, .{}, &diag));
        try t.expectEqualStrings(try std.fs.path.join(a, &.{ dir, case[1] }), diag.input.?);
        if (case[3]) |cause| try t.expectEqual(cause, diag.cause.?);
    }
}

test "engine errors: a CSV file is named with the line where it goes wrong" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    var text: std.Io.Writer.Allocating = .init(a);
    try text.writer.writeAll("k,n\n");
    for (0..5000) |i| try text.writer.print("{d},{d}.5\n", .{ i, i });
    for ([_]struct { []const u8, anyerror, []const u8 }{
        .{ "1\n", error.CsvFieldCount, "n" },
        .{ "1,2.5,3\n", error.CsvFieldCount, "column2" },
        .{ "1,\"2.5\"3\n", error.CsvMalformed, "n" },
    }) |case| for ([_]usize{ 1, 8 }) |workers| for ([_][]const u8{ "sum(n)", "count(*)" }) |sum| {
        errdefer std.debug.print("{s}, {s}, {d} workers\n", .{ case[0], sum, workers });
        try tmp.dir.writeFile(io, .{ .sub_path = "f.csv", .data = try std.mem.concat(a, u8, &.{ text.written(), case[0], "1,2.5\n" }) });
        var diag: Diag = .{};
        const target = try std.fs.path.join(a, &.{ dir, "f.csv" });
        const sql = try std.fmt.allocPrint(a, "SELECT {s} AS s FROM '{s}'", .{ sum, target });
        try t.expectError(case[1], answer(a, sql, .{ .workers = workers, .all_workers = true }, &diag));
        try t.expectEqualStrings(try std.fs.path.join(a, &.{ dir, "f.csv" }), diag.input.?);
        try t.expectEqual(5002, diag.detail.csv.line);
        try t.expectEqualStrings(case[2], diag.column.get());
    };
}

test "engine errors: files that don't fit together are named, with what differs" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    for ([_]struct { []const u8, []const u8 }{
        .{ "a1", "id,v\n1,10\n" },
        .{ "a2", "id,v\n1,10\n" },
        .{ "a3", "id,w\n1,10\n" },
        .{ "b1", "id,v\n1,10\n" },
        .{ "b2", "id\n1\n" },
        .{ "c1", "id,v\n1,10\n" },
        .{ "c2", "id,v\n2,20\n" },
        .{ "c3", "id,v\n3,hello\n" },
    }) |file| try tmp.dir.writeFile(io, .{ .sub_path = try std.mem.concat(a, u8, &.{ file[0], ".csv" }), .data = file[1] });
    for ([_]struct { []const u8, usize, []const u8, []const u8 }{
        .{ "a", 2, "v", "w" },
        .{ "b", 1, "v", "no more columns" },
        .{ "c", 2, "v", "VARCHAR" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var diag: Diag = .{};
        const pattern = try std.fs.path.join(a, &.{ dir, try std.fmt.allocPrint(a, "{s}*.csv", .{case[0]}) });
        const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{pattern});
        try t.expectError(error.SchemaMismatch, answer(a, sql, .{}, &diag));
        const want_in = try std.fs.path.join(a, &.{ dir, try std.fmt.allocPrint(a, "{s}{d}.csv", .{ case[0], case[1] + 1 }) });
        try t.expectEqualStrings(want_in, diag.input.?);
        try t.expectEqualStrings(case[2], diag.column.get());
        const first, const other = switch (diag.detail) {
            .schema_mismatch => |*m| .{ m.first_input, m.other.get() },
            .column_types => |*types| .{ types.first_input, types.other_type.get() },
            else => return error.TestUnexpectedResult,
        };
        const want_first = try std.fs.path.join(a, &.{ dir, try std.fmt.allocPrint(a, "{s}1.csv", .{case[0]}) });
        try t.expectEqualStrings(want_first, first);
        try t.expectEqualStrings(case[3], other);
    }
    // Only what is so is given as the reason.
    for ([_][5][]const u8{
        .{ "1.5", "100.125", "DECIMAL(2,1)", "DECIMAL(6,3)", "types" },
        .{ "1.5", "10", "DECIMAL(2,1)", "BIGINT", "types" },
        .{ "0.0000000000000000000000000000001", "1234567890.5", "DECIMAL(31,31)", "DECIMAL(11,1)", "too_many_digits" },
    }) |case| {
        errdefer std.debug.print("{s}, {s}\n", .{ case[0], case[1] });
        for ([_][]const u8{ "d1.csv", "d2.csv" }, [_][]const u8{ case[0], case[1] }) |name, value|
            try tmp.dir.writeFile(io, .{ .sub_path = name, .data = try std.mem.concat(a, u8, &.{ "v\n", value, "\n" }) });
        var diag: Diag = .{};
        try t.expectError(error.SchemaMismatch, answer(a, try std.fmt.allocPrint(a, "SELECT v FROM '{s}/d*.csv'", .{dir}), .{}, &diag));
        const its = &diag.detail.column_types;
        try t.expectEqualStrings(case[2], its.first_type.get());
        try t.expectEqualStrings(case[3], its.other_type.get());
        try t.expectEqualStrings(case[4], @tagName(its.why));
    }
    // Nobody asks for the column that they disagree on.
    var diag: Diag = .{};
    const sql = try std.fmt.allocPrint(a, "SELECT id, count(v) AS n FROM '{s}/c*.csv' GROUP BY id ORDER BY id", .{dir});
    try t.expectEqualStrings(
        \\{"id":1,"n":1}
        \\{"id":2,"n":1}
        \\{"id":3,"n":1}
        \\
    , try answer(a, sql, .{}, &diag));
}

test "engine errors: two sides of a UNION ALL that don't fit are told apart" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    const file = try std.fs.path.join(a, &.{ dir, "one.csv" });
    try tmp.dir.writeFile(io, .{ .sub_path = "one.csv", .data = "id,name\n1,x\n" });
    const general = "; zpq combines equal types, signed integers of any width, and a signed integer with a DOUBLE";
    const rule = general ++ "; CAST one or both sides to match)";
    const null_rule = "a NULL takes the other side's type only for signed integers, DOUBLE, VARCHAR, DECIMAL, " ++
        "DATE, TIMESTAMP(micros) and BOOLEAN";
    for ([_]struct { []const u8, []const u8, anyerror, []const u8 }{
        .{ "id, name", "id", error.SetOperationColumns, "the two sides of a set operation have 2 and 1 columns" },
        .{ "id, id AS two", "id, name", error.SetOperationTypes, "column 2 of the set operation has different types on its two sides (BIGINT and VARCHAR" ++ rule },
        .{
            "CAST(id AS DECIMAL(9, 2))",
            "CAST(id AS DECIMAL(9, 3))",
            error.SetOperationTypes,
            "column 1 of the set operation has different types on its two sides (DECIMAL(9, 2) and DECIMAL(9, 3)" ++ rule,
        },
        .{
            "NULL",
            "f FROM 'ci/fixtures/parquet/nullable_mix.parquet' UNION ALL SELECT NULL",
            error.SetOperationTypes,
            "column 1 of the set operation has different types on its two sides (NULL and FLOAT; " ++
                null_rule ++ "; CAST the other side)",
        },
    }) |case| {
        errdefer std.debug.print("{s} | {s}\n", .{ case[0], case[1] });
        var diag: Diag = .{};
        const sql = try std.fmt.allocPrint(a, "SELECT {s} FROM '{s}' UNION ALL SELECT {s} FROM '{s}'", .{ case[0], file, case[1], file });
        try t.expectError(case[2], answer(a, sql, .{}, &diag));
        try t.expectEqualStrings(case[3], diag.detail.refused.get());
    }

    // Write small variable-length BLOB and fixed-length BLOB(4) Parquet files to verify binary formatting and hints.
    for ([_]struct { []const u8, c.Meaning, []const u8 }{
        .{ "blob.parquet", c.Meaning.bytes, "hi" },
        .{ "flba4.parquet", .{ .binary = .{ .fixed_len = 4 } }, "abcd" },
    }) |spec| {
        const fields = [_]c.Field{.{ .name = "b", .meaning = spec[1] }};
        const ps = try parquet_out.ParquetSink.init(t.allocator, &fields, null);
        defer ps.deinit();
        const s = ps.sink();
        const vals = [_]c.Text{spec[2]};
        try s.write(s.ctx, .{ .tile = .{ .len = 1, .columns = &.{.{ .data = .{ .bytes = &vals } }} } });
        try s.commit(s.ctx);
        try tmp.dir.writeFile(io, .{ .sub_path = spec[0], .data = ps.committed });
    }
    const blob = try std.fs.path.join(a, &.{ dir, "blob.parquet" });
    const flba4 = try std.fs.path.join(a, &.{ dir, "flba4.parquet" });
    {
        const fields = [_]c.Field{.{ .name = "u64", .meaning = c.Meaning.uint64 }};
        const ps = try parquet_out.ParquetSink.init(t.allocator, &fields, null);
        defer ps.deinit();
        const s = ps.sink();
        const vals = [_]i128{1};
        try s.write(s.ctx, .{ .tile = .{ .len = 1, .columns = &.{.{ .data = .{ .wide = &vals } }} } });
        try s.commit(s.ctx);
        try tmp.dir.writeFile(io, .{ .sub_path = "u64.parquet", .data = ps.committed });
    }
    const u64_file = try std.fs.path.join(a, &.{ dir, "u64.parquet" });
    const bson = "ci/fixtures/parquet/format_bson.parquet";
    const geom = "ci/fixtures/parquet/format_geometry.parquet";
    const null_col = "ci/fixtures/parquet/mixed_null_type.parquet";
    const int96 = "ci/fixtures/parquet/mixed_int96.parquet";
    const tsns = "ci/fixtures/parquet/sql_ts_ns_clocks.parquet";
    const iv = "ci/fixtures/parquet/format_interval.parquet";
    const mix = "ci/fixtures/parquet/nullable_mix.parquet";

    for ([_]struct { []const u8, []const u8 }{
        .{
            try std.fmt.allocPrint(a, "SELECT b FROM '{s}' UNION ALL SELECT b FROM '{s}'", .{ blob, flba4 }),
            "column 1 of the set operation has different types on its two sides (BLOB and BLOB(4); " ++
                "zpq requires matching binary widths; use CAST(x AS VARCHAR) on both sides, or decode(x) for UTF-8)",
        },
        .{
            try std.fmt.allocPrint(a, "SELECT b FROM '{s}' UNION ALL SELECT v FROM '{s}'", .{ blob, bson }),
            "column 1 of the set operation has different types on its two sides (BLOB and BLOB (base64); " ++
                "zpq requires matching binary types; use CAST(x AS VARCHAR) on both sides)",
        },
        .{
            "SELECT v FROM '" ++ geom ++ "' UNION ALL SELECT id FROM '" ++ tsns ++ "'",
            "column 1 of the set operation has different types on its two sides (BLOB (base64) and INTEGER" ++ rule,
        },
        .{
            try std.fmt.allocPrint(a, "SELECT b FROM '{s}' UNION ALL SELECT v FROM '{s}'", .{ blob, geom }),
            "column 1 of the set operation has different types on its two sides (BLOB and BLOB (base64); " ++
                "zpq requires matching binary types; use CAST(x AS VARCHAR) on both sides)",
        },
        .{
            "SELECT h FROM '" ++ int96 ++ "' UNION ALL SELECT t FROM '" ++ tsns ++ "'",
            "column 1 of the set operation has different types on its two sides (INT96 and TIMESTAMP(nanos); " ++
                "zpq requires matching temporal types; " ++
                "write epoch_ns(x) in each SELECT for exact nanoseconds as BIGINT, if they fit)",
        },
        .{
            "SELECT NULL FROM '" ++ int96 ++ "' UNION ALL SELECT t FROM '" ++ tsns ++ "'",
            "column 1 of the set operation has different types on its two sides (NULL and TIMESTAMP(nanos); " ++
                null_rule ++ "; use epoch_ns(x) if values fit)",
        },
        .{
            "SELECT h FROM '" ++ null_col ++ "' UNION ALL SELECT t FROM '" ++ tsns ++ "'",
            "column 1 of the set operation has different types on its two sides (NULL and TIMESTAMP(nanos)" ++ rule,
        },
        .{
            "SELECT h FROM '" ++ null_col ++ "' UNION ALL SELECT id FROM '" ++ tsns ++ "'",
            "column 1 of the set operation has different types on its two sides (NULL and INTEGER" ++ rule,
        },
        .{
            "SELECT NULL FROM '" ++ tsns ++ "' UNION ALL SELECT h FROM '" ++ null_col ++ "'",
            "column 1 of the set operation has different types on its two sides (written NULL and NULL column; " ++
                null_rule ++ "; CAST the NULL column)",
        },
        .{
            "SELECT h FROM '" ++ null_col ++ "' UNION ALL SELECT NULL FROM '" ++ tsns ++ "'",
            "column 1 of the set operation has different types on its two sides (NULL column and written NULL; " ++
                null_rule ++ "; CAST the NULL column)",
        },
        .{
            "SELECT DATE '2024-01-01' FROM '" ++ tsns ++ "' UNION ALL SELECT z FROM '" ++ tsns ++ "'",
            "column 1 of the set operation has different types on its two sides (DATE and TIMESTAMP(micros, UTC); " ++
                "zpq requires matching temporal types; " ++
                "use CAST(x AS TIMESTAMP) for microseconds, or CAST(x AS VARCHAR))",
        },
        .{
            "SELECT u FROM '" ++ tsns ++ "' UNION ALL SELECT h FROM '" ++ int96 ++ "'",
            "column 1 of the set operation has different types on its two sides " ++
                "(TIMESTAMP(nanos, UTC) and INT96" ++ rule,
        },
        .{
            "SELECT id FROM '" ++ mix ++ "' UNION ALL SELECT u32 FROM '" ++ mix ++ "'",
            "column 1 of the set operation has different types on its two sides (BIGINT and UINTEGER" ++ rule,
        },
        .{
            "SELECT NULL FROM '" ++ iv ++ "' UNION ALL SELECT v FROM '" ++ iv ++ "'",
            "column 1 of the set operation has different types on its two sides (NULL and INTERVAL; " ++
                null_rule ++ ")",
        },
        .{
            try std.fmt.allocPrint(a, "SELECT id FROM '{s}' UNION ALL SELECT v FROM '{s}'", .{ file, iv }),
            "column 1 of the set operation has different types on its two sides (BIGINT and INTERVAL" ++ general ++ ")",
        },
        .{
            try std.fmt.allocPrint(a, "SELECT NULL FROM '{s}' UNION ALL SELECT u64 FROM '{s}'", .{ file, u64_file }),
            "column 1 of the set operation has different types on its two sides (NULL and UBIGINT; " ++
                null_rule ++ ")",
        },
        .{
            try std.fmt.allocPrint(a, "SELECT id FROM '{s}' UNION ALL SELECT u64 FROM '{s}'", .{ file, u64_file }),
            "column 1 of the set operation has different types on its two sides (BIGINT and UBIGINT" ++ general ++ ")",
        },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var diag: Diag = .{};
        try t.expectError(error.SetOperationTypes, answer(a, case[0], .{}, &diag));
        try t.expectEqualStrings(case[1], diag.detail.refused.get());
    }

    // Every query suggested by the messages above succeeds.
    for ([_][]const u8{
        try std.fmt.allocPrint(
            a,
            "SELECT CAST(b AS VARCHAR) FROM '{s}' UNION ALL SELECT CAST(b AS VARCHAR) FROM '{s}'",
            .{ blob, flba4 },
        ),
        try std.fmt.allocPrint(
            a,
            "SELECT decode(b) FROM '{s}' UNION ALL SELECT decode(b) FROM '{s}'",
            .{ blob, flba4 },
        ),
        try std.fmt.allocPrint(
            a,
            "SELECT CAST(b AS VARCHAR) FROM '{s}' UNION ALL SELECT CAST(v AS VARCHAR) FROM '{s}'",
            .{ blob, bson },
        ),
        try std.fmt.allocPrint(
            a,
            "SELECT CAST(b AS VARCHAR) FROM '{s}' UNION ALL SELECT CAST(v AS VARCHAR) FROM '{s}'",
            .{ blob, geom },
        ),
        "SELECT CAST(v AS VARCHAR) FROM '" ++ geom ++
            "' UNION ALL SELECT CAST(id AS VARCHAR) FROM '" ++ tsns ++ "' WHERE id = 0",
        "SELECT epoch_ns(h) FROM '" ++ int96 ++
            "' UNION ALL SELECT epoch_ns(t) FROM '" ++ tsns ++ "' WHERE id = 0",
        "SELECT NULL FROM '" ++ int96 ++
            "' UNION ALL SELECT epoch_ns(t) FROM '" ++ tsns ++ "' WHERE id = 0",
        "SELECT CAST(h AS BIGINT) FROM '" ++ null_col ++
            "' UNION ALL SELECT id FROM '" ++ tsns ++ "' WHERE id = 0",
        "SELECT CAST(h AS VARCHAR) FROM '" ++ null_col ++
            "' UNION ALL SELECT CAST(t AS VARCHAR) FROM '" ++ tsns ++ "' WHERE id = 0",
        "SELECT NULL FROM '" ++ tsns ++ "' WHERE id = 0 UNION ALL SELECT CAST(h AS BIGINT) FROM '" ++ null_col ++ "'",
        "SELECT CAST(h AS BIGINT) FROM '" ++ null_col ++ "' UNION ALL SELECT NULL FROM '" ++ tsns ++ "' WHERE id = 0",
        "SELECT CAST(DATE '2024-01-01' AS TIMESTAMP) FROM '" ++ tsns ++
            "' WHERE id = 0 UNION ALL SELECT CAST(z AS TIMESTAMP) FROM '" ++ tsns ++ "' WHERE id = 0",
        "SELECT CAST(u AS VARCHAR) FROM '" ++ tsns ++
            "' WHERE id = 0 UNION ALL SELECT CAST(h AS VARCHAR) FROM '" ++ int96 ++ "'",
        "SELECT id FROM '" ++ mix ++ "' UNION ALL SELECT CAST(u32 AS BIGINT) FROM '" ++ mix ++ "'",
        "SELECT NULL FROM '" ++ mix ++ "' UNION ALL SELECT CAST(f AS DOUBLE) FROM '" ++ mix ++ "'",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        var diag: Diag = .{};
        const out = try answer(a, sql, .{}, &diag);
        try t.expect(out.len > 0);
    }
}

test "engine errors: what a condition from outside leaves out can fail or not, but never because of a footer" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // The even ids from 0 to 7998, in eight row groups. In each query one row fails, that of 4 or the last one, and the
    // condition outside asks for another. If there's no such row, the footer rules out all row groups.
    const table = "'ci/fixtures/parquet/bloom_keys.parquet'";
    const Case = struct { []const u8, enum { fails, answers } };
    var wrong: usize = 0;
    for ([_]Case{
        // A WHERE inside that can fail is asked of every row, whatever comes after it.
        .{ "SELECT id FROM (SELECT id FROM {t} WHERE 1 // (id - 4) < 9) s WHERE id = {x}", .fails },
        .{ "SELECT count(*) AS n FROM (SELECT id FROM {t} WHERE 1 // (id - 4) < 9) s WHERE id = {x}", .fails },
        .{ "SELECT id FROM (SELECT id FROM {t} WHERE 1 // (id - 4) < 9) s WHERE id = {x} AND id + 1 < 9000", .fails },
        .{ "SELECT id FROM (SELECT id FROM {t} WHERE 1 // (id - 4) < 9) s WHERE id = (SELECT max(id) FROM {t} WHERE id = {x})", .fails },
        .{ "SELECT id FROM (SELECT id FROM {t} WHERE 1 // (id - 4) < 9) s WHERE id IN (SELECT id FROM {t} WHERE id = {x})", .fails },
        .{ "SELECT id FROM (SELECT id FROM (SELECT id FROM {t} WHERE 1 // (id - 4) < 9) r WHERE id > -9) s WHERE id = {x}", .fails },
        .{ "SELECT id FROM (SELECT id FROM {t} WHERE 1 // (id - 4) < 9 UNION ALL SELECT id FROM {t}) s WHERE id = {x}", .fails },
        .{ "SELECT id FROM (SELECT id FROM {t} UNION ALL SELECT id FROM {t} WHERE 1 // (id - 4) < 9) s WHERE id = {x}", .fails },
        .{ "SELECT id FROM (SELECT DISTINCT id FROM {t} WHERE 1 // (id - 4) < 9) s WHERE id = {x}", .fails },
        .{ "SELECT id FROM (SELECT id, count(*) AS n FROM {t} WHERE 1 // (id - 4) < 9 GROUP BY id) s WHERE id = {x}", .fails },
        .{ "SELECT id FROM (SELECT id, count(*) AS n FROM {t} GROUP BY id HAVING 1 // (id - 4) < 9) s WHERE id = {x}", .fails },
        .{ "SELECT id FROM (SELECT id, count(*) OVER (PARTITION BY id) AS n FROM {t} WHERE 1 // (id - 4) < 9) s WHERE id = {x}", .fails },
        .{ "SELECT id FROM (SELECT id FROM {t} WHERE 1 // (id - 4) < 9 ORDER BY id) s WHERE id = {x}", .fails },
        .{ "SELECT s.id FROM (SELECT id FROM {t} WHERE 1 // (id - 4) < 9) s JOIN {t} b ON s.id = b.id WHERE s.id = {x}", .fails },
        .{ "SELECT s.id FROM {t} b JOIN (SELECT id FROM {t} WHERE 1 // (id - 4) < 9) s ON s.id = b.id WHERE b.id = {x}", .fails },
        .{ "WITH r AS (SELECT id FROM {t} WHERE 1 // (id - 4) < 9) SELECT r.id FROM r JOIN r AS q ON r.id = q.id WHERE r.id = {x}", .fails },
        .{ "SELECT s.id FROM (SELECT id FROM {t} WHERE 1 // (id - 4) < 9) s JOIN {t} b ON s.id = b.id AND s.id = {x}", .fails },
        .{ "SELECT b.id FROM {t} b LEFT JOIN (SELECT id FROM {t} WHERE 1 // (id - 4) < 9) s ON s.id = b.id AND s.id = {x}", .fails },
        // Nor is it passed over by a read that needs only the first rows.
        .{ "SELECT id FROM (SELECT id FROM {t} WHERE 1 // (id - 7998) < 9) s ORDER BY id LIMIT 1", .fails },
        .{ "SELECT id, count(*) AS n FROM (SELECT id FROM {t} WHERE 1 // (id - 7998) < 9) s GROUP BY id ORDER BY id LIMIT 1", .fails },
        // What an ORDER BY with a LIMIT inside chooses from is all of the rows.
        .{ "SELECT id FROM (SELECT id FROM {t} ORDER BY 1 // (id - 4), id LIMIT 3) s WHERE id = {x}", .fails },
        // Without an order it takes the first ones, and a row behind them can't fail. The id 4 is in row 1,001.
        .{ "SELECT id FROM (SELECT id, 1 // (id - 4) AS z FROM {t} LIMIT 1001) s WHERE id = {x}", .fails },
        .{ "SELECT id FROM (SELECT id, 1 // (id - 4) AS z FROM {t} LIMIT 9) s WHERE id = {x}", .answers },
        // A window without the column in its PARTITION BY needs all rows too.
        .{ "SELECT id FROM (SELECT id, sum(1 // (id - 4)) OVER () AS n FROM {t}) s WHERE id = {x}", .fails },
        // Values that are only worked out go by the rows that are left.
        .{ "SELECT id, z FROM (SELECT id, 1 // (id - 4) AS z FROM {t}) s WHERE id = {x}", .answers },
        .{ "SELECT id, n FROM (SELECT id, sum(1 // (id - 4)) AS n FROM {t} GROUP BY id) s WHERE id = {x}", .answers },
        .{ "SELECT id, z FROM (SELECT DISTINCT id, 1 // (id - 4) AS z FROM {t}) s WHERE id = {x}", .answers },
        .{ "SELECT id, n FROM (SELECT id, sum(1 // (id - 4)) OVER (PARTITION BY id) AS n FROM {t}) s WHERE id = {x}", .answers },
        .{ "SELECT id, z FROM (SELECT id, 1 // (id - 4) AS z FROM {t} UNION ALL SELECT id, id AS z FROM {t}) s WHERE id = {x}", .answers },
        // The rows that a WHERE inside leaves out don't come to a condition outside that can fail.
        .{ "SELECT id FROM (SELECT id FROM {t} WHERE id = {x}) s WHERE 1 // (id - 4) < 9", .answers },
        .{ "SELECT id FROM (SELECT id, count(*) AS n FROM {t} WHERE id = {x} GROUP BY id) s WHERE 1 // (id - 4) < 9", .answers },
        // And the conditions of one WHERE or HAVING have no order.
        .{ "SELECT id FROM {t} WHERE 1 // (id - 4) < 9 AND id = {x}", .answers },
        .{ "SELECT id FROM {t} WHERE id = {x} AND 1 // (id - 4) < 9", .answers },
        .{ "SELECT id, count(*) AS n FROM {t} GROUP BY id HAVING 1 // (id - 4) < 9 AND id = {x}", .answers },
    }) |case| for ([_][]const u8{ "-5", "2", "4002", "4001", "999999" }) |x| {
        const sql = try std.mem.replaceOwned(u8, a, try std.mem.replaceOwned(u8, a, case[0], "{t}", table), "{x}", x);
        var want: ?[]const u8 = null;
        for ([_]bool{ true, false }) |scan_all| for ([_]usize{ 1, 8 }) |workers| {
            var diag: Diag = .{};
            var failed: ?anyerror = null;
            const got = answer(a, sql, .{ .workers = workers, .all_workers = true, .scan_all = scan_all }, &diag) catch |err| failure: {
                failed = err;
                break :failure @errorName(err);
            };
            if (want == null) want = got;
            const as_said = switch (case[1]) {
                .fails => if (failed) |err| err == error.DivisionByZero else false,
                .answers => failed == null,
            };
            if (as_said and std.mem.eql(u8, want.?, got)) continue;
            std.debug.print("{s}\n  {d} workers{s}: {s}, not {t} or as at first: {s}\n", .{ sql, workers, if (scan_all) ", --scan-all" else "", got, case[1], want.? });
            wrong += 1;
        };
    };
    try t.expectEqual(0, wrong);
}

test "engine errors: a subquery used as a value says that it has too many rows" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_]usize{ 1, 8 }) |workers| {
        var diag: Diag = .{};
        const sql = "SELECT count(*) AS n FROM '" ++ fixture ++ "' WHERE ts > (SELECT ts FROM '" ++ fixture ++ "')";
        try t.expectError(error.SubqueryRows, answer(arena.allocator(), sql, .{ .workers = workers, .all_workers = true }, &diag));
        try t.expectEqualStrings("a subquery used as a value gives more than one row", diag.detail.refused.get());
    }
}

test "engine errors: a column's name may be in capitals in one file and not in another" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    try tmp.dir.writeFile(io, .{ .sub_path = "1.csv", .data = "id,Airport_fee\n1,2.5\n" });
    try tmp.dir.writeFile(io, .{ .sub_path = "2.csv", .data = "ID,airport_fee\n2,3.5\n" });
    var diag: Diag = .{};
    const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}/*.csv' ORDER BY id", .{dir});
    try t.expectEqualStrings(
        \\{"id":1,"Airport_fee":2.5}
        \\{"id":2,"Airport_fee":3.5}
        \\
    , try answer(a, sql, .{}, &diag));
}

test "engine errors: a column has its own name in what is said of an expression" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var diag: Diag = .{};
    const sql = "SELECT count(*) AS n FROM '" ++ fixture ++ "' WHERE s ILIKE 'é%'";
    try t.expectError(error.IlikePatternNotAscii, answer(arena.allocator(), sql, .{}, &diag));
    try t.expectEqualStrings("s", diag.column.get());
}

test "engine errors: a long name is cut off, and one with a signature loses it" {
    var diag: Diag = .{};
    const long: [5000]u8 = @splat('n');
    Diag.keepInput(&diag, &long, null);
    try t.expectEqualStrings(long[0..1024], diag.input.?);
    Diag.keepInput(&diag, "https://account.blob.core.windows.net/c/x.parquet?sig=secret", error.NoSuchKey);
    try t.expectEqualStrings("https://account.blob.core.windows.net/c/x.parquet", diag.input.?);
}
