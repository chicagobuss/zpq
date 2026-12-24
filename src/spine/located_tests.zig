//! What an error says of the file that it is about, for whoever has to find out which of a thousand it was.
const std = @import("std");
const t = std.testing;
const c = @import("contract.zig");
const drive = @import("drive.zig");
const query = @import("query.zig");
const read = @import("read.zig");
const work = @import("work.zig");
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

test "spine errors: a damaged page is named by its file, row group, column and page, whoever comes to it" {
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

test "spine errors: what nobody needs leaves no trace, whatever is the matter with it" {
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

test "spine errors: a file that changes under the last rows of a LIMIT, or under a step that fails, is named" {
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

test "spine errors: an error of a step after the reader says nothing of a file" {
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

test "spine errors: a file that can't be opened or isn't one is named, and so is a pattern without files" {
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
        const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}/{s}'", .{ dir, case[0] });
        try t.expectError(case[2], answer(a, sql, .{}, &diag));
        try t.expectEqualStrings(try std.fs.path.join(a, &.{ dir, case[1] }), diag.input.?);
        if (case[3]) |cause| try t.expectEqual(cause, diag.cause.?);
    }
}

test "spine errors: a CSV file is named with the line where it goes wrong" {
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
        if (std.mem.eql(u8, sum, "count(*)") and case[1] == error.CsvMalformed) continue;
        errdefer std.debug.print("{s}, {s}, {d} workers\n", .{ case[0], sum, workers });
        try tmp.dir.writeFile(io, .{ .sub_path = "f.csv", .data = try std.mem.concat(a, u8, &.{ text.written(), case[0], "1,2.5\n" }) });
        var diag: Diag = .{};
        const sql = try std.fmt.allocPrint(a, "SELECT {s} AS s FROM '{s}/f.csv'", .{ sum, dir });
        try t.expectError(case[1], answer(a, sql, .{ .workers = workers, .all_workers = true }, &diag));
        try t.expectEqualStrings(try std.fs.path.join(a, &.{ dir, "f.csv" }), diag.input.?);
        try t.expectEqual(5002, diag.detail.csv.line);
        try t.expectEqualStrings(case[2], diag.column.get());
    };
}

test "spine errors: files that don't fit together are named, with what differs" {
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
        const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}/{s}*.csv'", .{ dir, case[0] });
        try t.expectError(error.SchemaMismatch, answer(a, sql, .{}, &diag));
        try t.expectEqualStrings(try std.fmt.allocPrint(a, "{s}/{s}{d}.csv", .{ dir, case[0], case[1] + 1 }), diag.input.?);
        try t.expectEqualStrings(case[2], diag.column.get());
        const first, const other = switch (diag.detail) {
            .schema_mismatch => |*m| .{ m.first_input, m.other.get() },
            .column_types => |types| .{ types.first_input, types.other_type },
            else => return error.TestUnexpectedResult,
        };
        try t.expectEqualStrings(try std.fmt.allocPrint(a, "{s}/{s}1.csv", .{ dir, case[0] }), first);
        try t.expectEqualStrings(case[3], other);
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

test "spine errors: two sides of a UNION ALL that don't fit are told apart" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const file = try std.fs.path.join(a, &.{ try tmp.dir.realPathFileAlloc(io, ".", a), "one.csv" });
    try tmp.dir.writeFile(io, .{ .sub_path = "one.csv", .data = "id,name\n1,x\n" });
    const rule = "; zpq combines equal types, integers of any width, and an integer with a DOUBLE)";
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
            "h FROM 'ci/fixtures/parquet/mixed_float16.parquet' UNION ALL SELECT NULL",
            error.SetOperationTypes,
            "column 1 of the set operation has different types on its two sides (NULL and FLOAT; a NULL takes the other side's type " ++
                "only for integers, DOUBLE, VARCHAR, DECIMAL, DATE, TIMESTAMP and BOOLEAN)",
        },
    }) |case| {
        errdefer std.debug.print("{s} | {s}\n", .{ case[0], case[1] });
        var diag: Diag = .{};
        const sql = try std.fmt.allocPrint(a, "SELECT {s} FROM '{s}' UNION ALL SELECT {s} FROM '{s}'", .{ case[0], file, case[1], file });
        try t.expectError(case[2], answer(a, sql, .{}, &diag));
        try t.expectEqualStrings(case[3], diag.detail.refused.get());
    }
}

test "spine errors: a condition from outside doesn't hide what fails before it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Ids from 0 to 7998 in eight row groups, so the footer rules all of them out for -5. But the rows that come before the
    // condition do fail, and nobody may leave those unread.
    const file = "'ci/fixtures/parquet/bloom_keys.parquet'";
    for ([_][]const u8{
        "SELECT id FROM (SELECT id FROM " ++ file ++ " WHERE id // 0 > 0) s WHERE id = -5",
        "SELECT count(*) AS n FROM (SELECT id FROM " ++ file ++ " WHERE id // 0 > 0) s WHERE id = -5",
        "SELECT id FROM (SELECT id FROM " ++ file ++ " WHERE id // 0 > 0) s WHERE id > (SELECT max(id) FROM " ++ file ++ ")",
        "SELECT id FROM (SELECT id FROM " ++ file ++ " WHERE id // 0 > 0) s WHERE id = -5 AND id + 1 < 9",
        "SELECT z FROM (SELECT id, id // 0 AS z FROM " ++ file ++ ") s WHERE id = -5 AND id + 1 < 9",
        "SELECT id FROM (SELECT id FROM " ++ file ++ " WHERE id // 0 > 0 UNION ALL SELECT id FROM " ++ file ++ ") s WHERE id = -5",
        "SELECT s.id FROM (SELECT id FROM " ++ file ++ " WHERE id // 0 > 0) s JOIN " ++ file ++ " b ON s.id = b.id WHERE s.id = -5",
    }) |sql| for ([_]usize{ 1, 8 }) |workers| for ([_]bool{ false, true }) |scan_all| {
        errdefer std.debug.print("{s}\n", .{sql});
        var diag: Diag = .{};
        try t.expectError(error.DivisionByZero, answer(a, sql, .{ .workers = workers, .all_workers = true, .scan_all = scan_all }, &diag));
    };
    // Conditions of one WHERE have no order, and what nobody asks for can't fail.
    for ([_][]const u8{
        "SELECT id FROM " ++ file ++ " WHERE id // 0 > 0 AND id = -5",
        "SELECT id // 0 AS z FROM " ++ file ++ " WHERE id = -5",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        var diag: Diag = .{};
        try t.expectEqualStrings("", try answer(a, sql, .{ .workers = 1 }, &diag));
    }
}

test "spine errors: a subquery used as a value says that it has too many rows" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_]usize{ 1, 8 }) |workers| {
        var diag: Diag = .{};
        const sql = "SELECT count(*) AS n FROM '" ++ fixture ++ "' WHERE ts > (SELECT ts FROM '" ++ fixture ++ "')";
        try t.expectError(error.SubqueryRows, answer(arena.allocator(), sql, .{ .workers = workers, .all_workers = true }, &diag));
        try t.expectEqualStrings("a subquery used as a value gives more than one row", diag.detail.refused.get());
    }
}

test "spine errors: a column's name may be in capitals in one file and not in another" {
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

test "spine errors: a column has its own name in what is said of an expression" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var diag: Diag = .{};
    const sql = "SELECT count(*) AS n FROM '" ++ fixture ++ "' WHERE s ILIKE 'é%'";
    try t.expectError(error.IlikePatternNotAscii, answer(arena.allocator(), sql, .{}, &diag));
    try t.expectEqualStrings("s", diag.column.get());
}

test "spine errors: a long name is cut off, and one with a signature loses it" {
    var diag: Diag = .{};
    const long: [5000]u8 = @splat('n');
    Diag.keepInput(&diag, &long, null);
    try t.expectEqualStrings(long[0..1024], diag.input.?);
    Diag.keepInput(&diag, "https://account.blob.core.windows.net/c/x.parquet?sig=secret", error.NoSuchKey);
    try t.expectEqualStrings("https://account.blob.core.windows.net/c/x.parquet", diag.input.?);
}
