//! A query that many workers answer together, as one of them is asked and answers.

const std = @import("std");
const t = std.testing;
const service = @import("handler.zig");
const zpq = @import("zpq");
const engine = zpq.engine;
const partial = engine.partial;

const file = "ci/fixtures/parquet/census_topk.parquet"; // 8 row groups
const round = "\"round\":\"00000000000000000000000000000000\",";
const program = round ++ "\"program\":\"" ++ zpq.program ++ "\"";
const start = "{\"operation\":\"partial\",\"partial_version\":1," ++ program ++ ",";

const Worker = struct {
    arena: std.heap.ArenaAllocator,
    pool: service.PersistentPool,

    fn init() Worker {
        return .{ .arena = .init(t.allocator), .pool = .sized(256 << 20) };
    }
    fn deinit(w: *Worker) void {
        w.pool.deinit();
        w.arena.deinit();
    }
    fn ask(w: *Worker, body: []const u8) ![]u8 {
        return service.handle(t.io, w.arena.allocator(), .empty, body, &w.pool);
    }
    fn refused(w: *Worker, comptime body: []const u8, reason: []const u8, said: []const u8) ![]u8 {
        const got = try w.ask(body);
        errdefer std.debug.print("{s}\n{s}\n", .{ body, got });
        try t.expect(std.mem.indexOf(u8, got, try std.fmt.allocPrint(w.arena.allocator(), "\"reason\":\"{s}\"", .{reason})) != null);
        try t.expect(std.mem.indexOf(u8, got, said) != null);
        return got;
    }
};

const Reply = struct { partial_version: u32, groups: []const u8, files_in: u64, rows_in: u64, row_groups_in: u64, bytes_in: u64 };

test "the parts of a query that workers answer make its answer" {
    var w: Worker = .init();
    defer w.deinit();
    const a = w.arena.allocator();
    const flags: engine.FlagQuery = .{ .inputs = &.{"t"}, .aggregate = "count(*) as n,sum(u) as a", .filter = "u > 300000000000", .group_by = "u % 3 as k", .names_by_text = true };
    const sql = "SELECT u % 3 AS k, count(*) AS n, sum(u) AS a FROM t WHERE u > 300000000000 GROUP BY 1";
    for ([_]struct { []const u8, partial.Text }{
        .{ "\"sql\":\"" ++ sql ++ "\"", .{ .sql = sql } },
        .{ "\"flags\":{\"aggregate\":\"count(*) as n,sum(u) as a\",\"filter\":\"u > 300000000000\",\"group_by\":\"u % 3 as k\"}", .{ .flags = flags } },
    }) |case| {
        const question: partial.Question = .{ .text = case[1], .split = "t", .program = zpq.program };
        var q: engine.Query = undefined;
        try q.initCut(t.allocator, question, &.{file}, .{}, null, null);
        defer q.deinit();
        var merger: partial.Merger = undefined;
        try merger.init(.{ .allocator = t.allocator, .bytes = 1 << 30 }, &q.cut.?, zpq.program);
        defer merger.deinit();
        var rows: u64 = 0;
        for ([_]u32{ 2, 0, 1 }) |i| {
            const got = try w.ask(try std.fmt.allocPrint(a, "{s}{s},\"parallelism\":2,\"split\":{{\"name\":\"t\",\"files\":[\"{s}\"],\"row_groups\":[[{d},{d},3]],\"share\":[{d},3]}}}}", .{ start, case[0], file, i, i + 1, i }));
            errdefer std.debug.print("{s}\n", .{got[0..@min(got.len, 1000)]});
            const reply = try std.json.parseFromSliceLeaky(Reply, a, got, .{ .ignore_unknown_fields = true });
            const bytes = try a.alloc(u8, try std.base64.standard.Decoder.calcSizeForSlice(reply.groups));
            try std.base64.standard.Decoder.decode(bytes, reply.groups);
            try merger.add(&.{ .round = @splat(0), .index = i, .of = 3, .files = &.{.{ .path = file, .span = .{ .start = i, .end = i + 1, .of = 3 } }} }, bytes);
            rows += reply.rows_in;
            try t.expect(reply.partial_version == 1 and reply.files_in == 1 and reply.bytes_in > 0);
        }
        try t.expectEqual(8000, rows);
        const groups = (try merger.finish()).mergeable;
        const tile = try groups.view.gather(groups.view.ctx, &.{ 0, 1, 2 }, .{ .allocator = a, .bytes = 1 << 30 });
        try t.expectEqual(3, groups.view.len);
        const want = try w.ask("{\"sql\":\"SELECT u % 3 AS k, count(*) AS n, sum(u) AS a FROM '" ++ file ++ "' WHERE u > 300000000000 GROUP BY 1\"}");
        for (0..3) |i| {
            const line = try std.fmt.allocPrint(a, "{{\\\"k\\\":{d},\\\"n\\\":{d},", .{ tile.columns[0].data.int[i], tile.columns[1].data.int[i] });
            try t.expect(std.mem.indexOf(u8, want, line) != null);
        }
    }
}

test "a file that a worker gets is the one of that name, even if it looks like a pattern" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest; // no file there has such a name
    var w: Worker = .init();
    defer w.deinit();
    const a = w.arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{ "st*r.parquet", "star.parquet" }) |name| try std.Io.Dir.cwd().copyFile(file, tmp.dir, name, t.io, .{});
    const folder = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    const got = try w.ask(try std.fmt.allocPrint(a, "{s}\"sql\":\"SELECT count(*) FROM t\",\"split\":{{\"name\":\"t\",\"files\":[\"{s}/st*r.parquet\"]}}}}", .{ start, folder }));
    errdefer std.debug.print("{s}\n", .{got});
    try t.expectEqual(1, (try std.json.parseFromSliceLeaky(Reply, a, got, .{ .ignore_unknown_fields = true })).files_in);
}

test "a worker says why it can't answer its part, and what its files store if that may be the reason" {
    var w: Worker = .init();
    defer w.deinit();
    const a = w.arena.allocator();
    const split = ",\"split\":{\"name\":\"t\",\"files\":[\"" ++ file ++ "\"]}}";
    const count = "\"sql\":\"SELECT count(*) FROM t\"";
    _ = try w.refused("{\"operation\":\"partial\",\"partial_version\":1," ++ round ++ "\"program\":\"other\"," ++ count ++ split, "OtherProgram", "");
    const plain = try w.refused(start ++ "\"sql\":\"SELECT s FROM t\"" ++ split, "CannotSplit", "no aggregate");
    try t.expect(std.mem.indexOf(u8, plain, "\"schema\"") == null);
    _ = try w.refused(start ++ "\"sql\":\"SELECT count(*) FROM t JOIN '" ++ file ++ "' x ON t.u = x.u\"" ++ split, "NotPrepared", "");
    _ = try w.refused(start ++ count ++ ",\"versions\":[\"bm9uZQ==\"]" ++ split, "SourceChanged", "");
    _ = try w.refused(start ++ "\"sql\":\"SELECT s, u, count(*) FROM t GROUP BY s, u\",\"max_result_bytes\":20000" ++ split, "AnswerTooLarge", "bytes that its answer may have");
    _ = try w.refused(start ++ "\"sql\":\"SELECT count(nobody) FROM t\"" ++ split, "UnknownColumn", "\"schema\":\"");

    // The largest INTEGER and one more. Beside a file with BIGINTs that is no error.
    const small = "ci/fixtures/parquet/limit_before_overflow.parquet";
    const over = try w.refused(start ++ "\"sql\":\"SELECT max(p + 1) AS a FROM t\",\"split\":{\"name\":\"t\",\"files\":[\"" ++ small ++ "\"]}}", "IntegerOverflowAdd", "\"message\"");
    const got = try std.json.parseFromSliceLeaky(struct { schema: []const u8 }, a, over, .{ .ignore_unknown_fields = true });
    const bytes = try a.alloc(u8, try std.base64.standard.Decoder.calcSizeForSlice(got.schema));
    try std.base64.standard.Decoder.decode(bytes, got.schema);
    try t.expect(try partial.sameTypes(a, null, bytes, try partial.typesOf(a, null, &.{.{ .path = small }}, null)));
}

test "a worker joins in the order that the preparation says, and refuses one that can't be its answer" {
    var w: Worker = .init();
    defer w.deinit();
    const a = w.arena.allocator();
    // The third table waits for the second one.
    const sql = "\"sql\":\"SELECT count(*) AS n, min(y.s) AS s FROM t JOIN '" ++ file ++ "' x ON t.u = x.u " ++
        "LEFT JOIN '" ++ file ++ "' y ON x.u = y.u\",\"split\":{\"name\":\"t\",\"files\":[\"" ++ file ++ "\"]";
    const asks = "{\"operation\":\"prepare_partial\",\"partial_version\":1," ++ program ++ "," ++ sql;
    const prepared = try w.ask(asks ++ "}}");
    errdefer std.debug.print("{s}\n", .{prepared});
    const Prepared = struct { schema: []const u8, joined: []const usize };
    const said = try std.json.parseFromSliceLeaky(Prepared, a, prepared, .{ .ignore_unknown_fields = true });
    try t.expectEqualSlices(usize, &.{ 0, 1, 2 }, said.joined);
    for ([_][2][]const u8{
        .{ "[0,1,2]", "\"groups\"" },
        .{ "null", "NotPrepared" },
        .{ "[]", "NotPrepared" },
        .{ "[0,1]", "NotPrepared" },
        .{ "[0,1,1]", "NotPrepared" },
        .{ "[0,1,3]", "NotPrepared" },
        .{ "[0,1,2,0]", "NotPrepared" },
        .{ "[0,2,1]", "NotPrepared" },
        .{ "[2,1,0]", "NotPrepared" },
        .{ "[1,0,2]", "CannotSplit" },
        .{ "[0,-1,2]", "\"field\":\"split\"" },
        .{ "\"0,1,2\"", "\"field\":\"split\"" },
    }) |case| {
        const body = try std.fmt.allocPrint(a, "{s}{s},\"schema\":\"{s}\",\"joined\":{s}}}}}", .{ start, sql, said.schema, case[0] });
        const got = try w.ask(body);
        errdefer std.debug.print("{s}: {s}\n", .{ case[0], got[0..@min(got.len, 1000)] });
        try t.expect(std.mem.indexOf(u8, got, case[1]) != null);
    }
    _ = try w.refused(asks ++ ",\"joined\":[0,1,2]}}", "BadFieldType", "\"split\"");
}

test "a worker asks for a preparation only where there is an order of joins" {
    var w: Worker = .init();
    defer w.deinit();
    const split = "\"split\":{\"name\":\"t\",\"files\":[\"" ++ file ++ "\"]";
    const groups = "\"sql\":\"WITH g AS (SELECT u % 7 AS k, count(*) AS n FROM t GROUP BY 1) ";
    inline for (.{
        "\"sql\":\"SELECT u % 7 AS k, count(*) AS n FROM t GROUP BY 1 HAVING count(*) > 1 ORDER BY 2 LIMIT 3\",",
        "\"sql\":\"SELECT s, u FROM t ORDER BY u LIMIT 3\",",
        groups ++ "SELECT k FROM g WHERE k IN (SELECT n % 7 FROM g)\",",
    }) |sql| {
        const got = try w.ask(start ++ sql ++ split ++ "}}");
        errdefer std.debug.print("{s}\n{s}\n", .{ sql, got[0..@min(got.len, 1000)] });
        try t.expect(std.mem.indexOf(u8, got, "\"groups\"") != null);
        _ = try w.refused(start ++ sql ++ split ++ ",\"joined\":[0]}}", "NotPrepared", "");
    }
    _ = try w.refused(start ++ groups ++ "SELECT x.k, y.n FROM g x JOIN g y ON x.k = y.n % 7\"," ++ split ++ "}}", "NotPrepared", "");
}

test "a part that isn't asked for rightly is refused with the name of the field" {
    var w: Worker = .init();
    defer w.deinit();
    const count = "\"sql\":\"SELECT count(*) FROM t\"";
    const flags = "\"flags\":{\"aggregate\":\"count(*)\"";
    const prepare = "{\"operation\":\"prepare_partial\",\"partial_version\":1," ++ program ++ ",";
    const range = "\"split\":{\"name\":\"t\",\"files\":[\"a\"],\"range\":{}}}";
    const by_key = "\"split\":{\"name\":\"t\",\"files\":[\"a\"],\"by_key\":{\"workers\":2,\"must\":false}}}";
    inline for (.{
        .{ "{\"operation\":\"partial\",\"partial_version\":1}", "round" },
        .{ "{\"operation\":\"prepare_partial\",\"partial_version\":1,\"round\":\"12\"}", "round" },
        .{ "{\"operation\":\"partial\",\"partial_version\":1,\"round\":\"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\"}", "round" },
        .{ start ++ count ++ "}", "MissingField" },
        .{ start ++ "\"split\":{\"name\":\"t\",\"files\":[\"a\"]}}", "MissingField" },
        .{ start ++ count ++ ",\"split\":{\"name\":\"t\",\"files\":[]}}", "split" },
        .{ start ++ count ++ ",\"split\":{\"name\":\"t\",\"files\":[\"a\"],\"share\":[1,1]}}", "split" },
        .{ start ++ count ++ ",\"split\":{\"name\":\"t\",\"files\":[\"a\"],\"row_groups\":[[1,3,2]]}}", "split" },
        .{ start ++ count ++ ",\"split\":{\"name\":\"t\",\"files\":[\"a\"],\"schema\":\"?\"}}", "split" },
        .{ start ++ count ++ ",\"split\":{\"name\":\"t\",\"files\":[\"a\"],\"other\":1}}", "split" },
        // A range of a join's key, where there is no join. One that is null is none.
        .{ start ++ flags ++ "}," ++ range, "split" },
        .{ start ++ flags ++ ",\"join\":null}," ++ range, "split" },
        .{ prepare ++ flags ++ "}," ++ by_key, "split" },
        .{ prepare ++ flags ++ ",\"join\":null}," ++ by_key, "split" },
        .{ start ++ count ++ ",\"versions\":[\"AA==\",\"AA==\"],\"split\":{\"name\":\"t\",\"files\":[\"a\"]}}", "versions" },
        .{ start ++ count ++ ",\"output_url\":\"b\",\"split\":{\"name\":\"t\",\"files\":[\"a\"]}}", "output_url" },
        .{ "{\"operation\":\"partial\",\"partial_version\":2," ++ program ++ "," ++ count ++ ",\"split\":{\"name\":\"t\",\"files\":[\"a\"]}}", "UnsupportedPlanVersion" },
    }) |case| {
        const got = try w.ask(case[0]);
        errdefer std.debug.print("{s}\n{s}\n", .{ case[0], got });
        try t.expectStringStartsWith(got, "{\"error\":\"bad_json\"");
        try t.expect(std.mem.indexOf(u8, got, "\"" ++ case[1] ++ "\"") != null);
    }
}

test "whoever has prepared a query hands the workers what they need for it" {
    var w: Worker = .init();
    defer w.deinit();
    const a = w.arena.allocator();
    const small = "ci/fixtures/parquet/nullable_mix.parquet";
    const query = "\"sql\":\"SELECT x.g, count(*) AS n, sum(u) AS a FROM t JOIN '" ++ small ++ "' x ON t.n = x.id GROUP BY x.g\"";
    const prepare = "{\"operation\":\"prepare_partial\",\"partial_version\":1," ++ program ++ "," ++ query ++ ",\"split\":{\"name\":\"t\",\"files\":[\"ci/fixtures/parquet/census_top*.parquet\"]}}";
    const got = try w.ask(prepare);
    errdefer std.debug.print("{s}\n", .{got});
    const Prepared = struct { inputs: []const []const u8, row_group_counts: []const u64, read_bytes: []const u64, versions: []const []const u8, schema: []const u8, joined: []const usize };
    const ready = try std.json.parseFromSliceLeaky(Prepared, a, got, .{ .ignore_unknown_fields = true });
    try t.expectEqual(1, ready.inputs.len);
    try t.expectEqualStrings(file, ready.inputs[0]);
    try t.expectEqual(8, ready.row_group_counts[0]);
    try t.expect(ready.read_bytes[0] > 0);
    for (0..2) |i| {
        const answer = try w.ask(try std.fmt.allocPrint(a, "{s}{s},\"versions\":[\"{s}\"],\"split\":{{\"name\":\"t\",\"files\":[\"{s}\"],\"row_groups\":[[{d},{d},2]],\"schema\":\"{s}\",\"joined\":{f},\"share\":[{d},2]}}}}", .{ start, query, ready.versions[0], ready.inputs[0], i, i + 1, ready.schema, std.json.fmt(ready.joined, .{}), i }));
        errdefer std.debug.print("{s}\n", .{answer});
        try t.expectStringStartsWith(answer, "{\"partial_version\":1,\"groups\":\"");
    }

    // It also finds the table, if nobody says which.
    const unnamed = try w.ask("{\"operation\":\"prepare_partial\",\"partial_version\":1," ++ program ++ ",\"sql\":\"SELECT count(*) FROM '" ++ small ++ "' x JOIN 'ci/fixtures/parquet/census_top*.parquet' t ON t.n = x.id\"}");
    errdefer std.debug.print("{s}\n", .{unnamed});
    const found = try std.json.parseFromSliceLeaky(struct { split: []const u8, inputs: []const []const u8 }, a, unnamed, .{ .ignore_unknown_fields = true });
    try t.expectEqualStrings("ci/fixtures/parquet/census_top*.parquet", found.split);
    try t.expectEqualStrings(file, found.inputs[0]);
}
