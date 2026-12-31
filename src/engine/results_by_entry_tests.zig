//! Queries with an expression over one column, which is worked out once for each entry of a dictionary, say what they say
//! if it is worked out for each row. A second column in the expression, which changes nothing, sees to that.
const std = @import("std");
const c = @import("contract.zig");
const parquet = @import("output/parquet.zig");
const query = @import("query.zig");
const scratch = @import("../test_scratch.zig");
const shapes = @import("shapes.zig");
const t = std.testing;

const Row = struct { s: ?[]const u8, i: ?i64 };
const schema: c.Schema = &.{
    .{ .name = "n", .meaning = c.Meaning.int64 },
    .{ .name = "s", .meaning = .text, .nullable = true },
    .{ .name = "i", .meaning = c.Meaning.int64, .nullable = true },
    .{ .name = "never", .meaning = c.Meaning.int64 },
};

/// Rows with their numbers in `n`, which a query calls `$`.
const File = struct {
    tmp: scratch.TmpDir,
    arena: std.heap.ArenaAllocator,
    path: []const u8,

    fn init(rows: []const Row, group: usize) !File {
        var file: File = .{ .tmp = scratch.tmpDir(.{}), .arena = .init(t.allocator), .path = "" };
        errdefer file.deinit();
        const a = file.arena.allocator();
        const numbers = try a.alloc(i64, rows.len);
        const texts = try a.alloc(c.Text, rows.len);
        const ints = try a.alloc(i64, rows.len);
        const words = (rows.len + 63) / 64;
        const some_text = try a.alloc(u64, words);
        const some_int = try a.alloc(u64, words);
        @memset(some_text, 0);
        @memset(some_int, 0);
        for (rows, 0..) |row, n| {
            numbers[n] = @intCast(n);
            texts[n] = row.s orelse "";
            ints[n] = row.i orelse 0;
            some_text[n / 64] |= @as(u64, @intFromBool(row.s != null)) << @intCast(n % 64);
            some_int[n / 64] |= @as(u64, @intFromBool(row.i != null)) << @intCast(n % 64);
        }
        const out = try parquet.ParquetSink.init(a, schema, null);
        defer out.deinit();
        out.options.cuts.rows = group;
        const sink = out.sink();
        try sink.write(sink.ctx, .{ .tile = .{ .len = rows.len, .columns = &.{
            .{ .data = .{ .int = numbers } },
            .{ .valid = some_text, .data = .{ .bytes = texts } },
            .{ .valid = some_int, .data = .{ .int = ints } },
            .{ .data = .{ .int = ints } },
        } } });
        try sink.commit(sink.ctx);
        try file.tmp.dir.writeFile(t.io, .{ .sub_path = "f.parquet", .data = out.committed });
        file.path = try std.fmt.allocPrint(a, "'{s}/f.parquet'", .{file.tmp.path});
        return file;
    }

    fn deinit(file: *File) void {
        file.arena.deinit();
        file.tmp.cleanup();
    }

    /// `[s]` and `[i]` in `sql` are the columns, or with `by_row` something that is the same but reads `n` too.
    fn answer(file: *File, sql: []const u8, by_row: bool, workers: usize) ![]const u8 {
        const a = file.arena.allocator();
        var text = try std.mem.replaceOwned(u8, a, sql, "$", file.path);
        text = try std.mem.replaceOwned(u8, a, text, "[s]", if (by_row) "CASE WHEN n >= 0 THEN s END" else "s");
        text = try std.mem.replaceOwned(u8, a, text, "[i]", if (by_row) "CASE WHEN n >= 0 THEN i END" else "i");
        errdefer std.debug.print("{s}\n", .{text});
        var q: query.Query = undefined;
        try q.init(t.allocator, text, .{ .workers = workers, .all_workers = true }, null, null);
        defer q.deinit();
        var out: std.Io.Writer.Allocating = .init(a);
        var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
        _ = q.run(t.allocator, sink.sink()) catch |err| return @errorName(err);
        return out.written();
    }

    /// How many rows had their result by entry with one worker.
    fn expectSame(file: *File, sql: []const u8) !u64 {
        errdefer std.debug.print("{s}\n", .{sql});
        const want = try file.answer(sql, true, 1);
        var rows: u64 = 0;
        for ([_]usize{ 1, 4 }) |workers| {
            try t.expectEqualStrings(want, try file.answer(sql, false, workers));
            if (workers == 1) rows = shapes.rowsBy(.eval_by_entry);
        }
        return rows;
    }

    fn expect(file: *File, sql: []const u8, want: []const u8) !void {
        for ([_]usize{ 1, 4 }) |workers| try t.expectEqualStrings(want, try file.answer(sql, false, workers));
    }
};

const text_programs = [_][]const u8{
    "upper([s])",
    "lower([s])",
    "coalesce([s], 'none')",
    "[s] || '!'",
    "substr([s], 1, 1)",
    "CASE WHEN [s] LIKE 'a%' THEN NULL ELSE [s] END",
    "CAST([i] AS VARCHAR)",
    "CASE WHEN [i] > 2 THEN 'many' WHEN [i] IS NULL THEN 'none' END",
};
const int_programs = [_][]const u8{
    "[i] + 1",
    "[i] % 3",
    "coalesce([i], 7)",
    "length([s])",
    "TRY_CAST([s] AS BIGINT)",
    "CAST([s] AS BIGINT)",
    "10 // [i]",
    "[i] / 4",
    "CAST([i] AS DECIMAL(30, 2)) * 3",
    "CASE WHEN [i] = 3 THEN NULL ELSE [i] END",
};
/// `T` and `I` stand for one of each.
const queries = [_][]const u8{
    "SELECT n, T AS a, I AS b FROM $ ORDER BY n",
    "SELECT n, T AS a, I AS b FROM $ WHERE n % 5 = 1 ORDER BY n",
    "SELECT T AS a, count(*) AS n, sum(I) AS b FROM $ GROUP BY T ORDER BY a, n",
    "SELECT T AS a, I AS b, count(*) AS n FROM $ GROUP BY T, I ORDER BY a, b, n",
    "SELECT min(T) AS a, max(T) AS b, count(DISTINCT T) AS d, count(I) AS n, avg(I) AS m, sum(I) AS p FROM $",
    "SELECT sum(I) FILTER (WHERE n % 3 = 0) AS a, sum(I) FILTER (WHERE n % 3 = 1) AS b, max(T) FILTER (WHERE I > 1) AS d FROM $",
    "SELECT upper(a) AS u, sum(b + 1) AS p FROM (SELECT T AS a, I AS b FROM $) x GROUP BY upper(a) ORDER BY u, p",
    "SELECT n, T AS a FROM $ WHERE T >= 'b' AND I < 4 ORDER BY n",
    "SELECT n, T AS a, I AS b FROM $ ORDER BY a, n LIMIT 9",
    "SELECT DISTINCT T AS a FROM $ ORDER BY a",
    "SELECT count(DISTINCT T) AS a, count(DISTINCT I) AS b, count(*) FILTER (WHERE [s] = 'a') AS d FROM $",
};

test "entries: a query says the same as if its expressions were worked out for each row" {
    var rng: std.Random.DefaultPrng = .init(t.random_seed);
    const random = rng.random();
    const few = [_]?[]const u8{ "a", "A", "ab", "b", "", null, "12", "7" };
    const numbers = [_]?[]const u8{ "3", "12", "-7", null };
    var by_entry: [queries.len]u64 = @splat(0);
    // One deterministic dictionary-sized file ensures every query reaches `eval_by_entry` regardless of seed
    // (random rounds can draw groups under the 64-value dictionary floor or erroring / empty-filter pairs).
    {
        var fixed: [256]Row = undefined;
        for (&fixed, 0..) |*row, idx| row.* = .{
            .s = few[idx % few.len],
            .i = if (idx % 5 == 0) null else @intCast(1 + (idx % 6)),
        };
        var file: File = try .init(&fixed, 128);
        defer file.deinit();
        const a = file.arena.allocator();
        for (queries, &by_entry) |sql, *n| {
            n.* += try file.expectSame(try fill(a, sql, "lower([s])", "[i] + 1"));
        }
    }
    for (0..6) |round| {
        const rows = try t.allocator.alloc(Row, random.intRangeAtMost(usize, 1, 700));
        defer t.allocator.free(rows);
        for (rows) |*row| row.* = .{
            .s = if (round % 2 == 0) few[random.uintLessThan(usize, few.len)] else numbers[random.uintLessThan(usize, numbers.len)],
            .i = if (random.uintLessThan(u32, 5) == 0) null else random.intRangeAtMost(i64, if (round % 3 == 0) 0 else 1, 6),
        };
        var file: File = try .init(rows, random.intRangeAtMost(usize, 50, 400));
        defer file.deinit();
        const a = file.arena.allocator();
        for (queries, &by_entry) |sql, *n| for (0..4) |_| {
            const text = text_programs[random.uintLessThan(usize, text_programs.len)];
            const int = int_programs[random.uintLessThan(usize, int_programs.len)];
            n.* += try file.expectSame(try fill(a, sql, text, int));
        };
    }
    for (queries, by_entry) |sql, n| if (n == 0) {
        std.debug.print("no row by entry: {s}\n", .{sql});
        return error.TestUnexpectedResult;
    };
}

/// `T` and `I` as words of their own.
fn fill(a: std.mem.Allocator, sql: []const u8, text: []const u8, int: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    for (sql, 0..) |char, i| {
        const alone = (i == 0 or !std.ascii.isAlphanumeric(sql[i - 1])) and
            (i + 1 == sql.len or !std.ascii.isAlphanumeric(sql[i + 1]));
        if (alone and char == 'T') try out.appendSlice(a, text) else if (alone and char == 'I') try out.appendSlice(a, int) else try out.append(a, char);
    }
    return out.items;
}

test "entries: only one that a wanted row has can fail" {
    const four = [_]Row{ .{ .s = "1000001", .i = 1 }, .{ .s = "x", .i = 0 }, .{ .s = "1000002", .i = 2 }, .{ .s = null, .i = null } };
    var rows: [4000]Row = undefined;
    for (&rows, 0..) |*row, n| row.* = four[n % 4];
    // The writer makes no dictionary of texts for fewer than 64 values in a row group.
    var file: File = try .init(&rows, 2000);
    defer file.deinit();
    try file.expect("SELECT sum(CAST(s AS BIGINT)) AS a, sum(10 // i) AS b FROM $ WHERE n % 4 <> 1",
        \\{"a":2000003000,"b":15000}
        \\
    );
    try file.expect("SELECT CAST(s AS BIGINT) AS a, count(*) AS n FROM $ WHERE s <> 'x' GROUP BY CAST(s AS BIGINT) ORDER BY a",
        \\{"a":1000001,"n":1000}
        \\{"a":1000002,"n":1000}
        \\
    );
    try t.expect(try file.expectSame("SELECT sum(CAST([s] AS BIGINT)) AS a FROM $ WHERE n % 4 <> 1") > 0);
    // One that is wanted does, and says so as it would by row.
    _ = try file.expectSame("SELECT sum(CAST([s] AS BIGINT)) AS a FROM $");
    _ = try file.expectSame("SELECT CAST([s] AS BIGINT) AS a FROM $ WHERE n > 2");
}

test "entries: a column that is never NULL can become another type for a set operation" {
    var rows: [300]Row = undefined;
    for (&rows, 0..) |*row, n| row.* = .{ .s = "a", .i = @intCast(n % 3) };
    var file: File = try .init(&rows, 300);
    defer file.deinit();
    try file.expect("SELECT v, count(*) AS n FROM (SELECT never AS v FROM $ UNION ALL SELECT never / 2 AS v FROM $) x GROUP BY v ORDER BY v",
        \\{"v":0,"n":200}
        \\{"v":0.5,"n":100}
        \\{"v":1,"n":200}
        \\{"v":2,"n":100}
        \\
    );
}

test "entries: a NULL that comes late, and one that becomes a value" {
    var rows: [300]Row = undefined;
    for (&rows, 0..) |*row, n| row.* = .{ .s = if (n == 290) null else if (n % 2 == 0) "a" else "b", .i = @intCast(n % 3) };
    var file: File = try .init(&rows, 300);
    defer file.deinit();
    try file.expect("SELECT coalesce(s, 'none') AS a, count(*) AS n FROM $ GROUP BY coalesce(s, 'none') ORDER BY a",
        \\{"a":"a","n":149}
        \\{"a":"b","n":150}
        \\{"a":"none","n":1}
        \\
    );
    try file.expect("SELECT nullif(s, 'a') AS a, count(*) AS n, count(upper(s)) AS u FROM $ GROUP BY nullif(s, 'a') ORDER BY u",
        \\{"a":null,"n":150,"u":149}
        \\{"a":"b","n":150,"u":150}
        \\
    );
}
