//! Calls that add something to the same column are read from one total. What they say, and which of them may fail, is
//! what it would be if each had its own.
const std = @import("std");
const c = @import("contract.zig");
const choose = @import("choose.zig");
const parquet = @import("output/parquet.zig");
const query = @import("query.zig");
const scratch = @import("../test_scratch.zig");
const t = std.testing;

const most32 = std.math.maxInt(i32);
const most64 = std.math.maxInt(i64);
const Row = struct { g: ?i64 = 1, i: ?i64 = 0, l: ?i64 = 0, s: ?i64 = 0, u: ?i64 = 0, y: ?i64 = 1 };
const schema: c.Schema = &.{
    .{ .name = "g", .meaning = c.Meaning.int64, .nullable = true },
    .{ .name = "i", .meaning = c.Meaning.int32, .nullable = true },
    .{ .name = "l", .meaning = c.Meaning.int64, .nullable = true },
    .{ .name = "s", .meaning = c.Meaning.int16, .nullable = true },
    .{ .name = "u", .meaning = c.Meaning.uint32, .nullable = true },
    .{ .name = "y", .meaning = c.Meaning.int32, .nullable = true },
};

/// A file with these rows, two to a row group, and queries over it, where it is called `$`.
const File = struct {
    tmp: scratch.TmpDir,
    arena: std.heap.ArenaAllocator,
    path: []const u8,

    fn init(rows: []const Row) !File {
        var file: File = .{ .tmp = scratch.tmpDir(.{}), .arena = .init(t.allocator), .path = "" };
        errdefer file.deinit();
        const a = file.arena.allocator();
        var columns: [schema.len]c.Column = undefined;
        inline for (&columns, @typeInfo(Row).@"struct".field_names) |*column, name| {
            const values = try a.alloc(i64, rows.len);
            const valid = try a.alloc(u64, (rows.len + 63) / 64);
            @memset(valid, 0);
            for (rows, values, 0..) |row, *value, n| {
                value.* = @field(row, name) orelse 0;
                valid[n / 64] |= @as(u64, @intFromBool(@field(row, name) != null)) << @intCast(n % 64);
            }
            column.* = .{ .valid = valid, .data = .{ .int = values } };
        }
        const out = try parquet.ParquetSink.init(a, schema, null);
        defer out.deinit();
        out.options.cuts.rows = 2;
        const sink = out.sink();
        if (rows.len > 0) try sink.write(sink.ctx, .{ .tile = .{ .len = rows.len, .columns = &columns } });
        try sink.commit(sink.ctx);
        try file.tmp.dir.writeFile(t.io, .{ .sub_path = "f.parquet", .data = out.committed });
        file.path = try std.fmt.allocPrint(a, "'{s}/f.parquet'", .{file.tmp.path});
        return file;
    }

    fn deinit(file: *File) void {
        file.arena.deinit();
        file.tmp.cleanup();
    }

    /// The same at any number of workers and under a limit.
    fn expect(file: *File, sql: []const u8, want: anyerror![]const u8) !void {
        errdefer std.debug.print("{s}\n", .{sql});
        const text = try std.mem.replaceOwned(u8, file.arena.allocator(), sql, "$", file.path);
        for ([_]usize{ 1, 3, 8 }) |workers| for ([_]?usize{ null, 8 << 20 }) |memory| {
            var q: query.Query = undefined;
            try q.init(t.allocator, text, .{ .workers = workers, .all_workers = true, .memory = memory }, null, null);
            defer q.deinit();
            var out: std.Io.Writer.Allocating = .init(t.allocator);
            defer out.deinit();
            var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
            const ended = q.run(t.allocator, sink.sink());
            if (want) |rows| {
                _ = try ended;
                try t.expectEqualStrings(rows, out.written());
            } else |failure| try t.expectError(failure, ended);
        };
    }

    /// What it says with one worker.
    fn says(file: *File, sql: []const u8) ![]const u8 {
        const a = file.arena.allocator();
        var q: query.Query = undefined;
        try q.init(t.allocator, try std.mem.replaceOwned(u8, a, sql, "$", file.path), .{}, null, null);
        defer q.deinit();
        var out: std.Io.Writer.Allocating = .init(a);
        var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
        _ = try q.run(t.allocator, sink.sink());
        return out.written();
    }

    /// How many totals a query's groups keep.
    fn expectTotals(file: *File, sql: []const u8, want: usize) !void {
        errdefer std.debug.print("{s}\n", .{sql});
        const text = try std.mem.replaceOwned(u8, file.arena.allocator(), sql, "$", file.path);
        var q: query.Query = undefined;
        try q.init(t.allocator, text, .{}, null, null);
        defer q.deinit();
        for (q.plan.attempts) |attempt| {
            const totals = for (attempt.steps) |step| {
                if (step.op == .group) break step.op.group.totals.len;
            } else return error.NoGroups;
            try t.expectEqual(want, totals);
        }
    }
};

test "shifted: calls over one column are read from one sum and one count" {
    var file: File = try .init(&.{
        .{ .g = 1, .i = 10, .s = 7 },
        .{ .g = 2, .i = null, .s = 1 },
        .{ .g = 1, .i = -3, .s = null },
        .{ .g = 2, .i = null, .s = 2 },
        .{ .g = 1, .i = 4, .s = -5 },
    });
    defer file.deinit();
    const calls = "sum(i) AS a, sum(i + 1) AS b, sum(2 + i) AS c, sum(i - 3) AS d, sum(i - -4) AS e, sum(i + 3000000000) AS f, " ++
        "avg(i) AS h, avg(i + 3000000000) AS j, avg(i - 3000000001) AS k, count(i) AS n";
    try file.expect("SELECT " ++ calls ++ " FROM $",
        \\{"a":11,"b":14,"c":17,"d":2,"e":23,"f":9000000011,"h":3.6666666666666665,"j":3000000003.6666665,"k":-2999999997.3333335,"n":3}
        \\
    );
    // A group with nothing but NULLs has no sum, whatever is added.
    try file.expect("SELECT g, " ++ calls ++ " FROM $ GROUP BY g ORDER BY g",
        \\{"g":1,"a":11,"b":14,"c":17,"d":2,"e":23,"f":9000000011,"h":3.6666666666666665,"j":3000000003.6666665,"k":-2999999997.3333335,"n":3}
        \\{"g":2,"a":null,"b":null,"c":null,"d":null,"e":null,"f":null,"h":null,"j":null,"k":null,"n":0}
        \\
    );
    try file.expect("SELECT sum(i + 1) AS a, avg(i + 3000000000) AS b FROM $ WHERE g > 5", "{\"a\":null,\"b\":null}\n");
    // A coarser group adds up the totals, and what is added to each value is added only then.
    try file.expect("SELECT g, s, sum(i + 1) AS a, sum(i + 2) AS b FROM $ WHERE g = 1 GROUP BY ROLLUP (g, s) ORDER BY g, s",
        \\{"g":1,"s":-5,"a":5,"b":6}
        \\{"g":1,"s":7,"a":11,"b":12}
        \\{"g":1,"s":null,"a":-2,"b":-1}
        \\{"g":1,"s":null,"a":14,"b":17}
        \\{"g":null,"s":null,"a":14,"b":17}
        \\
    );
    // Each FILTER has its own, and DISTINCT adds up other values.
    try file.expect(
        "SELECT sum(i + 1) FILTER (WHERE s > 0) AS a, sum(i + 2) FILTER (WHERE s > 0) AS b, sum(i + 1) AS c, sum(i + 2) AS d, " ++
            "sum(DISTINCT s + 1) AS e, sum(s + 1) AS f FROM $",
        "{\"a\":11,\"b\":12,\"c\":14,\"d\":17,\"e\":9,\"f\":9}\n",
    );
    try file.expect("SELECT g FROM $ GROUP BY g HAVING sum(i + 1) > 13 AND sum(i + 2) = 17 ORDER BY sum(i + 3)", "{\"g\":1}\n");
    try file.expect("SELECT i, sum(i + 1) OVER () AS a, sum(i + 2) OVER () AS b FROM $ WHERE i > 0 ORDER BY i",
        \\{"i":4,"a":16,"b":18}
        \\{"i":10,"a":16,"b":18}
        \\
    );

    try file.expectTotals("SELECT " ++ calls ++ " FROM $", 2);
    try file.expectTotals("SELECT sum(i + 1), sum(i + 2) FILTER (WHERE s > 0), sum(i + 3) FILTER (WHERE s > 0) FROM $", 4);
    // Alone, with nothing that could be too large, a count would be one total more.
    try file.expectTotals("SELECT sum(i + 3000000000) FROM $", 1);
    try file.expectTotals("SELECT sum(i) FROM $", 1);
}

test "shifted: the answer of a subquery is no column" {
    var file: File = try .init(&.{ .{ .i = 10 }, .{ .i = null }, .{ .i = -3 }, .{ .g = 2, .i = 4 }, .{ .g = 2, .i = null } });
    defer file.deinit();
    const most = "(SELECT max(i) FROM $)";
    try file.expect("SELECT sum(" ++ most ++ " + 1) AS a FROM $", "{\"a\":55}\n");
    try file.expect("SELECT sum(1 + " ++ most ++ ") AS a, sum(" ++ most ++ " - 1) AS b FROM $", "{\"a\":55,\"b\":45}\n");
    try file.expect(
        "SELECT sum(" ++ most ++ " + 1) FILTER (WHERE i > 3) AS a, sum(i + 1) AS b, avg(" ++ most ++ " + 1) AS c, avg(i) AS d FROM $",
        "{\"a\":22,\"b\":14,\"c\":11,\"d\":3.6666666666666665}\n",
    );
    try file.expect("SELECT g, sum(" ++ most ++ " + 1) AS a, sum(i + 1) AS b FROM $ GROUP BY g ORDER BY g",
        \\{"g":1,"a":33,"b":9}
        \\{"g":2,"a":22,"b":5}
        \\
    );
}

test "shifted: an empty file has no sum" {
    var file: File = try .init(&.{});
    defer file.deinit();
    try file.expect("SELECT sum(i + 1) AS a, sum(i - 1) AS b, avg(i + 3000000000) AS c, count(i) AS n FROM $", "{\"a\":null,\"b\":null,\"c\":null,\"n\":0}\n");
    try file.expect("SELECT g, sum(i + 1) AS a, sum(i - 1) AS b FROM $ GROUP BY g", "");
}

test "shifted: SUM over up to 32 bits has room for what is too large for the column's type" {
    var file: File = try .init(&.{
        .{ .i = most32, .s = 32767, .u = 4294967295 },
        .{ .i = -most32 - 1, .s = -32768, .u = 0 },
        .{ .i = most32, .s = 32767, .u = 0 },
        .{ .i = null, .s = null, .u = null },
    });
    defer file.deinit();
    // Alone and with others, and through a subquery.
    try file.expect("SELECT sum(i + 1) AS a FROM $", "{\"a\":2147483649}\n");
    try file.expect("SELECT sum(1 + s) AS a FROM $", "{\"a\":32769}\n");
    try file.expect("SELECT sum(i - 1) AS a, sum(i + 1) AS b, sum(s - 1) AS c, sum(u - 1) AS d, sum(u + 1) AS e FROM $",
        \\{"a":2147483643,"b":2147483649,"c":32763,"d":4294967292,"e":4294967298}
        \\
    );
    try file.expect("SELECT y, sum(x + 1) AS a FROM (SELECT y, i AS x FROM $) AS q GROUP BY y", "{\"y\":1,\"a\":2147483649}\n");
    try file.expect("SELECT sum(i + 4611686018427387904) AS a FROM $", "{\"a\":13835058057429647358}\n");
    // An average, a window and any other expression look at the type.
    try file.expect("SELECT avg(i + 1) AS a FROM $", error.IntegerOverflowAdd);
    try file.expect("SELECT sum(i + 1) AS a, avg(i + 1) AS b FROM $", error.IntegerOverflowAdd);
    try file.expect("SELECT avg(u - 1) AS a, sum(u - 1) AS b FROM $", error.IntegerOverflowSub);
    try file.expect("SELECT sum(i + 1) OVER () AS a FROM $", error.IntegerOverflowAdd);
    try file.expect("SELECT sum(i + 1 + 1) AS a FROM $", error.IntegerOverflowAdd);
    try file.expect("SELECT sum(i + y) AS a FROM $", error.IntegerOverflowAdd);
    try file.expect("SELECT sum(1 - i) AS a FROM $", error.IntegerOverflowSub);
    // So does SUM if that much is added.
    try file.expect("SELECT sum(i + 9223372036854775807) AS a FROM $", error.IntegerOverflowAdd);
}

test "shifted: of the calls that can fail, the first one at the first row does" {
    var file: File = try .init(&.{ .{ .l = 1 }, .{ .l = null }, .{ .l = most64 - 1, .y = 0 }, .{ .l = most64, .y = 0 }, .{ .l = -most64 - 1 } });
    defer file.deinit();
    // 1 // y stands between the two, and the first of them still fits in that row.
    try file.expect("SELECT sum(l + 1) AS a, sum(1 // y) AS b, sum(l + 2) AS c FROM $", error.DivisionByZero);
    try file.expect("SELECT sum(l + 1) AS a, sum(1 // y) AS b, sum(l + 2) AS c FROM $ WHERE l > 9223372036854775806 OR l < 0", error.IntegerOverflowAdd);
    try file.expect("SELECT sum(l + 2) AS a, sum(1 // y) AS b, sum(l + 1) AS c FROM $", error.IntegerOverflowAdd);
    try file.expect("SELECT sum(l - 1) AS a, sum(l + 1) AS b FROM $ WHERE l < 0", error.IntegerOverflowSub);
    try file.expect("SELECT avg(l - 1) AS a, sum(l + 1) AS b FROM $ WHERE l > 1", error.IntegerOverflowAdd);
    // Rows that nobody adds up can't fail.
    try file.expect("SELECT sum(l + 1) AS a, sum(l + 2) AS b, avg(l - 1) AS c FROM $ WHERE l < 5 AND l > 0", "{\"a\":2,\"b\":3,\"c\":0}\n");
    try file.expect("SELECT sum(l + 1) FILTER (WHERE l = 1) AS a, sum(l + 2) FILTER (WHERE l = 1) AS b, sum(l) AS c FROM $", "{\"a\":2,\"b\":3,\"c\":9223372036854775806}\n");
    // Each of them still has its own total.
    try file.expectTotals("SELECT sum(l + 1), sum(l + 2), sum(l) FROM $", 3);
}

test "shifted: the least and the largest date of a column of days are read from the column" {
    var file: File = try .init(&.{
        .{ .g = 1, .i = most32, .s = 32767 },
        .{ .g = 1, .i = null, .s = -32768 },
        .{ .g = 2, .i = -most32 - 1, .s = null, .y = 15888 },
        .{ .g = 2, .i = 0, .s = 0, .y = 15917 },
        .{ .g = 3, .i = null, .s = null, .y = null },
    });
    defer file.deinit();
    for ([_][2][]const u8{
        .{ "min(make_date(y)) AS a, max(make_date(y)) AS b", "min(y) AS a, max(y) AS b" },
        .{ "min(make_date(i)) AS a, max(make_date(i)) AS b", "min(i) AS a, max(i) AS b" },
        .{ "max(DISTINCT make_date(s)) AS a, min(make_date(s)) FILTER (WHERE g > 1) AS b", "max(s) AS a, min(s) FILTER (WHERE g > 1) AS b" },
    }) |calls| for ([_][]const u8{ "", " WHERE g < 3", " WHERE g = 3", " GROUP BY g ORDER BY g" }) |rest| {
        const a = file.arena.allocator();
        const key = if (std.mem.startsWith(u8, rest, " GROUP")) "g, " else "";
        const sql = try std.fmt.allocPrint(a, "SELECT {s}{s} FROM ${s}", .{ key, calls[0], rest });
        errdefer std.debug.print("{s}\n", .{sql});
        // A date is written as its days.
        try file.expect(sql, try file.says(try std.fmt.allocPrint(a, "SELECT {s}{s} FROM ${s}", .{ key, calls[1], rest })));
    };
    // The answer is a date all the same.
    try file.expect("SELECT CAST(min(make_date(y)) AS VARCHAR) AS a, date_part('year', max(make_date(y))) AS b FROM $",
        \\{"a":"1970-01-02","b":2013}
        \\
    );
    try file.expectTotals("SELECT min(make_date(i)) AS a, min(i) AS b, max(make_date(i)) AS c, min(make_date(i)) AS d FROM $", 2);
    try file.expectTotals("SELECT min(make_date(i + 1)) AS a, min(i) AS b FROM $", 2);
    // What a subquery says is no column, whether the rest reads one or not.
    try file.expect("SELECT min(make_date((SELECT max(y) FROM $))) AS a FROM $", "{\"a\":15917}\n");
    try file.expect("SELECT max(make_date((SELECT max(y) FROM $))) FILTER (WHERE g = 1) AS a, min(g) AS b FROM $", "{\"a\":15917,\"b\":1}\n");
    try file.expect("SELECT min(make_date(i + 1)) AS a FROM $", error.IntegerOverflowAdd);
}
