//! Which side a join reads where nobody can see the order of its rows, and that the answer is the same then.

const std = @import("std");
const lp = @import("liteparser_c");
const c = @import("contract.zig");
const bind = @import("meaning/bind.zig");
const joins = @import("meaning/joins.zig");
const unseen = @import("meaning/unseen.zig");
const parquet = @import("output/parquet.zig");
const query = @import("query.zig");
const scratch = @import("../test_scratch.zig");
const claim = @import("read/best_tests.zig").claim;
const Programs = @import("meaning/programs.zig").Programs;
const t = std.testing;

const fields: c.Schema = &.{
    .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
    .{ .name = "v", .meaning = .{ .int = .{} } },
    .{ .name = "d", .meaning = .{ .float = .f64 }, .nullable = true },
    .{ .name = "s", .meaning = .text, .nullable = true },
};

fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
    return .{ .name = name, .schema = fields };
}

/// Whether nobody can see the order of the first inner join's rows, and none can fail.
fn isFree(sql: []const u8) !bool {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    var programs: Programs = .{ .arena = a, .parse = parse };
    const bound = try bind.bind(a, &programs, .{ .describe = describe }, sql, .{});
    const free = try unseen.of(a, &programs, &bound);
    const failing = try unseen.failing(a, &programs, &bound);
    for (bound.relations, free, failing) |relation, nobody, fails| {
        if (relation.does == .join and relation.does.join.kind == .inner) return nobody and !fails;
    }
    return error.NoJoin;
}

const ab = " FROM a JOIN b ON a.k = b.k ";

test "unseen: one row of totals and groups in a full order don't show how the rows came" {
    for ([_][]const u8{
        "SELECT count(*), count(a.s), count(DISTINCT b.d), sum(a.v), sum(a.d), avg(b.d), avg(a.v)" ++ ab,
        "SELECT min(a.d), max(b.d), min(a.s), max(b.s), min(a.v), sum(DISTINCT a.v)" ++ ab ++
            "WHERE a.v > 3 AND b.s LIKE 'x%'",
        "SELECT sum(a.v) FILTER (WHERE b.v < 3)" ++ ab,
        "SELECT a.k, a.s, sum(b.d)" ++ ab ++ "GROUP BY a.k, a.s ORDER BY a.s DESC, a.k",
        "SELECT sum(b.d) AS x, a.s, a.k" ++ ab ++ "GROUP BY a.k, a.s ORDER BY x, a.k, a.s LIMIT 3 OFFSET 1",
        "SELECT a.k, count(*) AS n" ++ ab ++ "GROUP BY a.k HAVING count(*) > 2 ORDER BY 1",
        "SELECT DISTINCT a.s" ++ ab ++ "ORDER BY a.s",
        "SELECT a.d, sum(DISTINCT b.d), avg(DISTINCT a.d)" ++ ab ++ "GROUP BY a.d ORDER BY a.d",
        // The groups inside come in some order, but they are only counted.
        "SELECT count(*), max(n) FROM (SELECT a.k, count(*) AS n" ++ ab ++ "GROUP BY a.k)",
        "SELECT count(*) FROM (SELECT a.v" ++ ab ++ "UNION ALL SELECT v FROM c)",
        // The rows of `c` show their order, and those asked whether a key is there don't.
        "SELECT c.v FROM c WHERE c.k IN (SELECT a.v" ++ ab ++ ")",
        "SELECT (SELECT max(a.v)" ++ ab ++ ") AS m, c.v FROM c",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        try t.expect(try isFree(sql));
    }
}

test "unseen: what shows the order of the rows, or may" {
    for ([_][]const u8{
        "SELECT a.v" ++ ab,
        "SELECT a.v" ++ ab ++ "LIMIT 3",
        // Rows with the same `v` stay as they came.
        "SELECT a.v, b.v AS w" ++ ab ++ "ORDER BY a.v",
        "SELECT a.k, count(*)" ++ ab ++ "GROUP BY a.k",
        "SELECT a.k, count(*)" ++ ab ++ "GROUP BY a.k LIMIT 3",
        "SELECT a.k, a.s, count(*)" ++ ab ++ "GROUP BY a.k, a.s ORDER BY a.k",
        "SELECT a.k, count(*) AS n" ++ ab ++ "GROUP BY a.k ORDER BY n DESC",
        "SELECT a.k, count(*) AS n" ++ ab ++ "GROUP BY a.k ORDER BY n DESC LIMIT 3",
        // Something made of a key may be the same for two of them.
        "SELECT a.k, count(*) AS n" ++ ab ++ "GROUP BY a.k ORDER BY a.k % 2",
        "SELECT arg_min(a.v, b.v)" ++ ab,
        "SELECT arg_max(a.v, b.v)" ++ ab,
        "SELECT string_agg(a.s, ',')" ++ ab,
        "SELECT count(*), string_agg(a.s, ',')" ++ ab,
        "SELECT approx_count_distinct(a.v)" ++ ab,
        "SELECT quantile_cont(a.d, 0.5)" ++ ab,
        "SELECT var_samp(a.d)" ++ ab,
        "SELECT stddev_pop(a.d)" ++ ab,
        "SELECT sum(r) FROM (SELECT row_number() OVER () AS r" ++ ab ++ ")",
        "SELECT sum(v) FROM (SELECT a.v" ++ ab ++ "LIMIT 3)",
        "SELECT (SELECT a.v" ++ ab ++ "LIMIT 1) AS m, c.v FROM c",
        "SELECT (SELECT a.v" ++ ab ++ ") AS m, c.v FROM c",
        // The first row that fails is in the message.
        "SELECT sum(a.v / b.v)" ++ ab,
        "SELECT count(*)" ++ ab ++ "WHERE CAST(a.s AS INTEGER) > 3",
        "SELECT count(*) FROM a JOIN b ON CAST(a.s AS INTEGER) = b.k",
        "SELECT count(*) FROM (SELECT CAST(s AS INTEGER) AS k FROM a) a JOIN b ON a.k = b.k",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        try t.expect(!try isFree(sql));
    }
}

test "unseen: every aggregate shows the order but those that are known not to" {
    const known = [_]@FieldType(c.Call, "kind"){ .count, .sum, .min, .max, .avg };
    for (std.enums.values(@FieldType(c.Call, "kind"))) |kind| {
        errdefer std.debug.print("{t}\n", .{kind});
        const want = std.mem.indexOfScalar(@TypeOf(kind), &known, kind) == null;
        try t.expectEqual(want, unseen.minds(kind));
    }
}

/// Two tables with row groups of 100 rows. `a` has 6000 rows in the order of `v`, and `b` 2500. Their keys are there
/// several times in both, some only in one, and some are NULL. Doubles of all sizes come to other sums if they aren't
/// added up exactly.
const Tables = struct {
    tmp: scratch.TmpDir,
    arena: std.heap.ArenaAllocator,

    fn init() !Tables {
        var tables: Tables = .{ .tmp = scratch.tmpDir(.{}), .arena = .init(t.allocator) };
        errdefer tables.deinit();
        try tables.write("a", 6000, 1100, 7);
        try tables.write("b", 2500, 900, 3);
        return tables;
    }

    fn deinit(tables: *Tables) void {
        tables.arena.deinit();
        tables.tmp.cleanup();
    }

    fn write(tables: *Tables, name: []const u8, n: usize, keys: usize, seed: u64) !void {
        const a = tables.arena.allocator();
        var prng: std.Random.DefaultPrng = .init(seed);
        const random = prng.random();
        const k = try a.alloc(i64, n);
        const v = try a.alloc(i64, n);
        const d = try a.alloc(f64, n);
        const s = try a.alloc(c.Text, n);
        const valid = try a.alloc(u64, (n + 63) / 64);
        for (valid) |*word| word.* = random.int(u64) | random.int(u64) | random.int(u64);
        for (k, v, d, s, 0..) |*key, *value, *double, *text, i| {
            key.* = random.uintLessThan(u16, @intCast(keys));
            value.* = @intCast(i);
            double.* = (random.float(f64) - 0.5) * std.math.pow(f64, 10, @floatFromInt(random.uintLessThan(u8, 30)));
            if (i % 50 == 0) double.* = if (i % 100 == 0) 0.0 else -0.0;
            text.* = try std.fmt.allocPrint(a, "text {d}", .{random.uintLessThan(u8, 40)});
        }
        const out = try parquet.ParquetSink.init(a, fields, null);
        defer out.deinit();
        out.options.cuts.rows = 100;
        const sink = out.sink();
        try sink.write(sink.ctx, .{ .tile = .{ .len = n, .columns = &.{
            .{ .valid = valid, .data = .{ .int = k } },
            .{ .data = .{ .int = v } },
            .{ .valid = valid, .data = .{ .double = d } },
            .{ .valid = valid, .data = .{ .bytes = s } },
        } } });
        try sink.commit(sink.ctx);
        const file = try std.fmt.allocPrint(a, "{s}.parquet", .{name});
        try tables.tmp.dir.writeFile(t.io, .{ .sub_path = file, .data = out.committed });
    }

    /// `$a` and `$b` stand for the files, and `$c` for that of `b` once more.
    fn sql(tables: *Tables, text: []const u8) ![]const u8 {
        const a = tables.arena.allocator();
        var out = text;
        for ([_][]const u8{ "a", "b", "c" }, [_][]const u8{ "a", "b", "b" }) |name, file| {
            const path = try std.fmt.allocPrint(a, "'{s}/{s}.parquet' {s}", .{ tables.tmp.path, file, name });
            out = try std.mem.replaceOwned(u8, a, out, try std.fmt.allocPrint(a, "${s}", .{name}), path);
        }
        return out;
    }
};

const How = struct {
    workers: usize = 1,
    memory: ?usize = null,
    largest_read: bool = false,
    scan_all: bool = false,
    /// What the footer of the second table says of the first column in each of its row groups, instead of the truth.
    claims: []const [2]i64 = &.{},
};

/// The answer, and what the first join says about the table it reads.
fn run(sql: []const u8, how: How) !struct { []u8, @FieldType(c.Join, "instead") } {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{
        .workers = how.workers,
        .all_workers = true,
        .memory = how.memory,
        .largest_read = how.largest_read,
        .scan_all = how.scan_all,
    }, null, null);
    defer q.deinit();
    if (how.claims.len > 0) try claim(null, q.arena.allocator(), q.bound.sources[1], 0, how.claims);
    var out: std.Io.Writer.Allocating = .init(t.allocator);
    errdefer out.deinit();
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    const instead = for (q.bound.relations) |relation| {
        if (relation.does == .join and relation.does.join.instead != null) break relation.does.join.instead;
    } else null;
    return .{ try out.toOwnedSlice(), instead };
}

test "unseen: every query says the same whichever side it reads, at any number of workers and limit" {
    var tables: Tables = try .init();
    defer tables.deinit();
    const joined = " FROM $a JOIN $b ON a.k = b.k WHERE a.v < 100 ";
    for ([_][]const u8{
        "SELECT count(*) AS n, count(a.s) AS m, count(DISTINCT b.d) AS o, sum(b.v) AS p, sum(a.d) AS q, " ++
            "sum(b.d) AS r, avg(a.d) AS s, avg(b.v) AS t" ++ joined,
        "SELECT min(a.d) AS a, max(b.d) AS b, min(a.s) AS c, max(b.s) AS d, min(b.v) AS e, max(a.v) AS f" ++ joined,
        "SELECT count(DISTINCT a.s) AS a, sum(DISTINCT b.v) AS b, sum(b.d) FILTER (WHERE a.s < b.s) AS c" ++ joined,
        "SELECT a.k, count(*) AS n, sum(b.d) AS x, avg(a.d) AS y" ++ joined ++ "GROUP BY a.k ORDER BY a.k",
        "SELECT b.s, a.s AS t, count(*) AS n, sum(a.d) AS x" ++ joined ++ "GROUP BY b.s, a.s ORDER BY a.s DESC, b.s",
        "SELECT b.k, b.s, max(b.d) AS x, count(*) AS n" ++ joined ++
            "GROUP BY b.k, b.s ORDER BY n DESC, b.s, b.k LIMIT 30",
        "SELECT a.s, count(*) AS n" ++ joined ++ "GROUP BY a.s HAVING count(*) > 5 ORDER BY 1",
        "SELECT DISTINCT b.s" ++ joined ++ "ORDER BY b.s",
        // Zeros of both signs are one key and one value.
        "SELECT a.d, b.d AS e, count(*) AS n" ++ joined ++ "GROUP BY a.d, b.d ORDER BY a.d, b.d",
        "SELECT a.s, sum(DISTINCT b.d) AS x, avg(DISTINCT a.d) AS y, count(DISTINCT a.d) AS n" ++ joined ++
            "GROUP BY a.s ORDER BY a.s",
        "SELECT DISTINCT a.d" ++ joined ++ "AND a.d = 0 ORDER BY a.d",
        "SELECT count(*) AS n, max(n) AS m, sum(x) AS x FROM (SELECT b.k, count(*) AS n, sum(a.d) AS x" ++ joined ++
            "GROUP BY b.k)",
        "SELECT c.v FROM $c WHERE c.k IN (SELECT a.v" ++ joined ++ ")",
    }) |text| {
        const from = try tables.sql(text);
        errdefer std.debug.print("{s}\n", .{text});
        const want, _ = try run(from, .{ .largest_read = true });
        defer t.allocator.free(want);
        for ([_]usize{ 1, 3, 8 }) |workers| for ([_]?usize{ null, 8 << 20 }) |memory| for (0..2) |way| {
            const how: How = .{ .workers = workers, .memory = memory, .largest_read = way == 1 };
            errdefer std.debug.print("{}\n", .{how});
            const got, const instead = try run(from, how);
            defer t.allocator.free(got);
            // `a` lies in the order of `v`, so the footers tell how many rows are left.
            if (how.largest_read) try t.expectEqual(null, instead) else {
                try t.expectEqual(100, instead.?.largest);
                try t.expectEqual(2500, instead.?.read);
            }
            try t.expectEqualStrings(want, got);
        };
    }
}

test "unseen: whose false footer is believed goes by the side that is read, and --scan-all believes none" {
    var tables: Tables = try .init();
    defer tables.deinit();
    const from = try tables.sql("SELECT count(*) AS n FROM $a JOIN $b ON a.k = b.k WHERE a.v < 100");
    const nowhere: [25][2]i64 = @splat(.{ 1000000, 2000000 });
    for ([_]usize{ 1, 3, 8 }) |workers| for ([_]?usize{ null, 8 << 20 }) |memory| {
        for ([_]struct { How, []const u8 }{
            .{ .{}, "{\"n\":162}\n" },
            // No held key can be where `b` says that all of its keys are, so none of it is read.
            .{ .{ .claims = &nowhere }, "{\"n\":0}\n" },
            // Nobody asks a table that is held where its keys are.
            .{ .{ .claims = &nowhere, .largest_read = true }, "{\"n\":162}\n" },
            .{ .{ .claims = &nowhere, .scan_all = true }, "{\"n\":162}\n" },
        }) |case| {
            var how, const want = case;
            how.workers = workers;
            how.memory = memory;
            errdefer std.debug.print("{}\n", .{how});
            const got, const instead = try run(from, how);
            defer t.allocator.free(got);
            try t.expectEqual(!how.largest_read and !how.scan_all, instead != null);
            try t.expectEqualStrings(want, got);
        }
    };
}

test "unseen: the largest table is held if the footers are certain that few of its rows are" {
    var tables: Tables = try .init();
    defer tables.deinit();
    const Case = struct { []const u8, ?struct { u64, u64 } };
    for ([_]Case{
        // Row groups that may have such rows count in full, and there are 16 times as many in `b`.
        .{ "a.v < 60", .{ 100, 2500 } },
        .{ "a.v = 77", .{ 100, 2500 } },
        .{ "a.v < 100 AND a.s = 'text 3'", .{ 100, 2500 } },
        .{ "a.v < 0", .{ 0, 2500 } },
        .{ "a.v BETWEEN 95 AND 105", null },
        .{ "a.v IN (3, 4000)", null },
        // There may be this value in every row, and no footer says how many there are.
        .{ "a.k = 5", null },
        .{ "a.k = 5 OR a.k IS NULL", null },
        .{ "a.s = 'text 3'", null },
        .{ "a.v % 100 = 3", null },
        // Of the other table only those row groups count whose rows all pass, and none if a condition isn't about the
        // values of one column.
        .{ "a.v < 60 AND b.v < 1600", .{ 100, 1600 } },
        .{ "a.v < 60 AND b.v < 1599", null },
        .{ "a.v < 60 AND b.v >= 900", .{ 100, 1600 } },
        .{ "a.v < 60 AND b.v % 100 < 100", null },
        .{ "a.v < 60 AND b.s <> 'text 3'", null },
        .{ "a.v < 60 AND b.s LIKE '%3'", null },
        .{ "a.v < 60 AND b.k <= b.v", null },
        .{ "a.v < 60 AND (b.v < 1700 OR b.s = 'x')", null },
        .{ "a.v < 60 AND (b.v < 1700 OR b.v IS NULL)", .{ 100, 1700 } },
        .{ "a.v < 60 AND b.v < (SELECT max(v) FROM $c)", null },
    }) |case| {
        const condition, const want = case;
        errdefer std.debug.print("{s}\n", .{condition});
        const text = try std.fmt.allocPrint(
            tables.arena.allocator(),
            "SELECT count(*) AS n FROM $a JOIN $b ON a.k = b.k WHERE {s}",
            .{condition},
        );
        const got, const instead = try run(try tables.sql(text), .{});
        t.allocator.free(got);
        if (want) |rows| {
            try t.expectEqual(rows[0], instead.?.largest);
            try t.expectEqual(rows[1], instead.?.read);
        } else try t.expectEqual(null, instead);
    }
    // A LEFT JOIN holds the other side, however large it is. And the documented order stays where it shows, or where
    // some row could make the query fail.
    for ([_][]const u8{
        "SELECT count(b.v) AS n FROM $a LEFT JOIN $b ON a.k = b.k WHERE a.v < 60",
        "SELECT b.v FROM $a JOIN $b ON a.k = b.k WHERE a.v < 60",
        "SELECT count(*) AS n FROM $a JOIN $b ON CAST(a.k AS VARCHAR) = b.s WHERE a.v < 60",
        "SELECT count(*) AS n FROM $a JOIN $b ON a.k = b.k WHERE a.v < 60 AND CAST(b.v AS VARCHAR) <> 'x'",
    }) |text| {
        const got, const instead = try run(try tables.sql(text), .{});
        t.allocator.free(got);
        try t.expectEqual(null, instead);
    }
}
