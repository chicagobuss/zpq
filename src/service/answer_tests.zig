//! Service request answers, checked against saved 0.6 responses.

const std = @import("std");
const t = std.testing;
const service = @import("handler.zig");
const zpq = @import("zpq");

const f = "'ci/fixtures/parquet/nullable_mix.parquet'";
const k = "'ci/fixtures/parquet/group_order.parquet'";

fn ask(a: std.mem.Allocator, pool: *service.PersistentPool, body: []const u8) ![]u8 {
    return service.handle(t.io, a, .empty, body, pool);
}

test "a SQL request returns the saved answer" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    for ([_]struct { body: []const u8, want: []const u8 }{
        .{
            .body = "{\"sql\":\"SELECT id, a, b, g FROM " ++ f ++ " ORDER BY id\"}",
            .want = "{\"ok\":true,\"ndjson\":\"{\\\"id\\\":1,\\\"a\\\":1,\\\"b\\\":10,\\\"g\\\":1}\\n{\\\"id\\\":2,\\\"a\\\":null,\\\"b\\\":20,\\\"g\\\":1}\\n{\\\"id\\\":3,\\\"a\\\":null,\\\"b\\\":null,\\\"g\\\":2}\\n{\\\"id\\\":4,\\\"a\\\":4,\\\"b\\\":null,\\\"g\\\":2}\\n{\\\"id\\\":5,\\\"a\\\":null,\\\"b\\\":null,\\\"g\\\":3}\\n{\\\"id\\\":6,\\\"a\\\":6,\\\"b\\\":60,\\\"g\\\":3}\\n\"}",
        },
        .{
            .body = "{\"sql\":\"SELECT id FROM " ++ f ++ " WHERE id < 0\"}",
            .want = "{\"ok\":true,\"ndjson\":\"\"}",
        },
        .{
            .body = "{\"sql\":\"SELECT count(*) AS n FROM " ++ f ++ "\",\"parallelism\":3}",
            .want = "{\"ok\":true,\"ndjson\":\"{\\\"n\\\":6}\\n\"}",
        },
        .{
            .body = "{\"sql\":\"SELECT CAST(id AS DECIMAL(9,2)) AS d, id, CAST(b AS DECIMAL(20,3)) AS \\\"e \\\\\\\"f\\\" FROM " ++ f ++ " ORDER BY id\"}",
            .want = "{\"error\":\"engine\",\"reason\":\"SqlParseError\",\"message\":\"sql parse error: 1:76: near \\\"f\\\": syntax error\\ninvalid SQL\"}",
        },
        .{
            .body = "{\"sql\":\"SELECT k, count(*) AS n FROM " ++ k ++ " GROUP BY k ORDER BY k\",\"scan_all\":true}",
            .want = "{\"ok\":true,\"ndjson\":\"{\\\"k\\\":\\\"alpha\\\",\\\"n\\\":2233}\\n{\\\"k\\\":\\\"beta\\\",\\\"n\\\":1067}\\n{\\\"k\\\":\\\"kappa\\\",\\\"n\\\":668}\\n{\\\"k\\\":\\\"mu\\\",\\\"n\\\":3233}\\n{\\\"k\\\":\\\"omega\\\",\\\"n\\\":1566}\\n{\\\"k\\\":\\\"zeta\\\",\\\"n\\\":3233}\\n\"}",
        },
        .{
            .body = "{\"sql\":\"SELECT min(i) AS a, max(i) AS b, count(k) AS n FROM " ++ k ++ "\",\"trust_stats\":true}",
            .want = "{\"ok\":true,\"ndjson\":\"{\\\"a\\\":199,\\\"b\\\":498,\\\"n\\\":12000}\\n\"}",
        },
        .{
            .body = "{\"sql\":\"SELECT i, count(*) AS n FROM " ++ k ++ " GROUP BY i ORDER BY i\",\"max_memory\":\"32MB\",\"parallelism\":4}",
            .want = "{\"ok\":true,\"ndjson\":\"{\\\"i\\\":199,\\\"n\\\":3233}\\n{\\\"i\\\":396,\\\"n\\\":1067}\\n{\\\"i\\\":400,\\\"n\\\":3233}\\n{\\\"i\\\":495,\\\"n\\\":668}\\n{\\\"i\\\":497,\\\"n\\\":1566}\\n{\\\"i\\\":498,\\\"n\\\":2233}\\n\"}",
        },
        .{
            .body = "{\"sql\":\"SELECT k FROM " ++ k ++ "\",\"max_result_bytes\":1000}",
            .want = "{\"error\":\"result_too_large\",\"reason\":\"ResultTooLarge\",\"max_result_bytes\":1000,\"hint\":\"raise the request's max_result_bytes (a byte count) past this answer\"}",
        },
        .{
            .body = "{\"sql\":\"SELECT\"}",
            .want = "{\"error\":\"engine\",\"reason\":\"SqlParseError\",\"message\":\"sql parse error: 1:7: incomplete input\\ninvalid SQL\"}",
        },
        .{
            .body = "{\"sql\":\"SELECT 1; SELECT 2\"}",
            .want = "{\"error\":\"engine\",\"reason\":\"MultipleStatements\",\"message\":\"sql: only a single statement is supported (found 2)\\nMultipleStatements\"}",
        },
    }) |case| {
        const got = try ask(a, &pool, case.body);
        errdefer std.debug.print("{s}\n", .{case.body});
        try t.expectEqualStrings(case.want, got);
    }
    // An unknown column error names the missing column in both `column` and `message`.
    const nobody = "{\"sql\":\"SELECT nobody FROM " ++ f ++ "\"}";
    try t.expectEqualStrings("{\"error\":\"engine\",\"reason\":\"UnknownColumn\",\"column\":\"nobody\",\"message\":\"unknown column `nobody`\"}", try ask(a, &pool, nobody));
}

test "aggregates and groups write to output_url, and refusals leave no file" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    const out = try std.fs.path.join(a, &.{ dir, "out.parquet" });
    const tot = try std.fs.path.join(a, &.{ dir, "tot.parquet" });
    const bad = try std.fs.path.join(a, &.{ dir, "bad.parquet" });
    const same = try std.fs.path.join(a, &.{ dir, "same.parquet" });
    const src = try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/nullable_mix.parquet", a, .unlimited);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "same.parquet", .data = src });
    const grp = "\"inputs\":[\"ci/fixtures/parquet/group_order.parquet\"],\"group_by\":\"k\",\"aggregate\":\"count(*) AS n\"";
    for ([_]struct { body: []const u8, path: []const u8, want: []const u8 }{
        .{ .body = try std.fmt.allocPrint(a, "{{{s},\"output_url\":\"{s}\"}}", .{ grp, out }), .path = out, .want = "\"g\":6,\"n\":12000" },
        .{ .body = try std.fmt.allocPrint(a, "{{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],\"aggregate\":\"count(*) AS n\",\"output_url\":\"{s}\"}}", .{tot}), .path = tot, .want = "\"g\":1,\"n\":6" },
    }) |case| {
        const got = try said(a, &pool, case.body);
        try t.expect(got.get("ok").?.bool and got.get("output") != null and got.get("agg") == null);
        const back = try ask(a, &pool, try std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}\"],\"aggregate\":\"count(*) AS g, sum(n) AS n\"}}", .{case.path}));
        try t.expect(std.mem.indexOf(u8, back, case.want) != null);
    }
    for ([_]struct { []const u8, []const u8 }{
        .{ try std.fmt.allocPrint(a, "{{\"inputs\":[\"a.parquet\"],\"plan_version\":1,\"plan\":{{}},\"output_url\":\"{s}\"}}", .{bad}), "AggregateOutputUrlConflict" },
        .{ try std.fmt.allocPrint(a, "{{\"sql\":\"SELECT 1\",\"output_url\":\"{s}\"}}", .{bad}), "ConflictingSqlFields" },
        .{ try std.fmt.allocPrint(a, "{{{s},\"bloom_filters\":[\"k\"],\"output_url\":\"{s}\"}}", .{ grp, bad }), "BloomFilterNeedsRows" },
        .{ try std.fmt.allocPrint(a, "{{{s},\"max_result_bytes\":50,\"output_url\":\"{s}\"}}", .{ grp, bad }), "ResultTooLarge" },
        .{ try std.fmt.allocPrint(a, "{{{s},\"max_memory\":\"1KB\",\"output_url\":\"{s}\"}}", .{ grp, bad }), "ExceededMemoryBudget" },
    }) |case| {
        try t.expectEqualStrings(case[1], (try said(a, &pool, case[0])).get("reason").?.string);
        try t.expectError(error.FileNotFound, tmp.dir.access(t.io, "bad.parquet", .{}));
    }
    const overlap = try said(a, &pool, try std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}\"],\"aggregate\":\"count(*) AS n\",\"output_url\":\"{s}\"}}", .{ same, same }));
    try t.expectEqualStrings("InputOutputSame", overlap.get("reason").?.string);
    try t.expectEqualSlices(u8, src, try tmp.dir.readFileAlloc(t.io, "same.parquet", a, .unlimited));
    const inline_big = try ask(a, &pool, "{\"inputs\":[\"ci/fixtures/parquet/group_order.parquet\"],\"group_by\":\"k\",\"max_result_bytes\":100}");
    try t.expect(std.mem.indexOf(u8, inline_big, "or write the answer to output_url") != null);
}

test "a request that asks for a profile gets its profile beside its answer" {
    if (!zpq.profile.enabled) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const out = try std.fs.path.join(a, &.{ try tmp.dir.realPathFileAlloc(t.io, ".", a), "out.parquet" });
    const written = try std.fmt.allocPrint(a, "{{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],\"output_url\":\"{s}\",\"parallelism\":2,\"profile\":true}}", .{out});
    const bodies = [_][]const u8{
        "{\"sql\":\"SELECT id FROM " ++ f ++ "\",\"parallelism\":2,\"profile\":true}",
        "{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],\"aggregate\":\"sum(id) AS s\",\"parallelism\":2,\"profile\":true}",
        written,
    };
    for (bodies, [_][]const u8{ "ndjson", "agg", "output" }) |body, answer| {
        const got = try said(a, &pool, body);
        try t.expect(got.get("ok").?.bool and got.get(answer) != null);
        const profile = got.get("profile").?.object;
        const meta = profile.get("meta").?.object;
        try t.expectEqualStrings("2", meta.get("parallelism").?.number_string);
        try t.expect(profile.get("phases").?.object.get("decode") != null);
        try t.expect(!std.mem.eql(u8, "0", profile.get("cpu").?.object.get("ledger_peak").?.number_string));
    }
    // An error has one too.
    const refused = try said(a, &pool, "{\"sql\":\"SELECT nobody FROM " ++ f ++ "\",\"profile\":true}");
    try t.expect(refused.get("error") != null and refused.get("profile") != null);
}

/// A response as JSON.
fn said(a: std.mem.Allocator, pool: *service.PersistentPool, body: []const u8) !std.json.ObjectMap {
    const text = try ask(a, pool, body);
    errdefer std.debug.print("{s}\n{s}\n", .{ body, text });
    return (try std.json.parseFromSliceLeaky(std.json.Value, a, text, .{ .parse_numbers = false })).object;
}

fn json(a: std.mem.Allocator, value: ?std.json.Value) ![]const u8 {
    return std.json.Stringify.valueAlloc(a, value orelse return "nothing", .{});
}

test "an aggregate without SQL returns the saved answer, names and counts" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const mixed = "{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],";
    const groups = "{\"inputs\":[\"ci/fixtures/parquet/group_order.parquet\"],";
    const ok_keys = [_][]const u8{
        "ok",            "files_in",          "rows_in",               "rows_scanned",     "rows_matched",
        "row_groups_in", "row_groups_pruned", "row_groups_full_match", "cols_stat_pruned", "bytes_in",
        "agg",           "total_ms",          "wall_ms",               "worker_ms",        "membership",
        "pool",
    };
    const Case = struct {
        body: []const u8,
        ok: []const u8 = "nothing",
        err: []const u8 = "nothing",
        reason: []const u8 = "nothing",
        field: []const u8 = "nothing",
        decimal: []const u8 = "nothing",
        files_in: []const u8 = "nothing",
        rows_in: []const u8 = "nothing",
        rows_scanned: []const u8 = "nothing",
        rows_matched: []const u8 = "nothing",
        row_groups_in: []const u8 = "nothing",
        row_groups_pruned: []const u8 = "nothing",
        agg: []const u8 = "nothing",
    };
    for ([_]Case{
        .{
            .body = mixed ++ "\"aggregate\":\"count(*) AS n, sum(id) AS s, avg(id) AS m\"}",
            .ok = "true",
            .files_in = "1",
            .rows_in = "6",
            .rows_scanned = "6",
            .rows_matched = "6",
            .row_groups_in = "2",
            .row_groups_pruned = "0",
            .agg = "{\"n\":6,\"s\":21,\"m\":3.5}",
        },
        .{
            .body = mixed ++ "\"aggregate\":\"count(*) AS n, sum(b) AS s, min(a) AS lo\",\"filter\":\"id < 0\"}",
            .ok = "true",
            .files_in = "1",
            .rows_in = "6",
            .rows_scanned = "0",
            .rows_matched = "0",
            .row_groups_in = "2",
            .row_groups_pruned = "2",
            .agg = "{\"n\":0,\"s\":null,\"lo\":null}",
        },
        .{
            .body = mixed ++ "\"aggregate\":\"avg_state(id) AS st, count(*) AS n\"}",
            .ok = "true",
            .files_in = "1",
            .rows_in = "6",
            .rows_scanned = "6",
            .rows_matched = "6",
            .row_groups_in = "2",
            .row_groups_pruned = "0",
            .agg = "{\"st\":{\"sum\":21,\"count\":6},\"n\":6}",
        },
        .{
            .body = mixed ++ "\"aggregate\":\"avg_state(d18) AS st, sum(d18) AS s, count(d18) AS n\"}",
            .ok = "true",
            .decimal = "[\"st\",\"s\"]",
            .files_in = "1",
            .rows_in = "6",
            .rows_scanned = "6",
            .rows_matched = "6",
            .row_groups_in = "2",
            .row_groups_pruned = "0",
            .agg = "{\"st\":{\"sum\":27021597764222986,\"count\":6},\"s\":27021597764222986,\"n\":6}",
        },
        .{
            // Empty grouped response ("agg":[]).
            .body = mixed ++ "\"aggregate\":\"count(*) AS n\",\"group_by\":\"g\",\"filter\":\"id < 0\"}",
            .ok = "true",
            .files_in = "1",
            .rows_in = "6",
            .rows_scanned = "0",
            .rows_matched = "0",
            .row_groups_in = "2",
            .row_groups_pruned = "2",
            .agg = "[]",
        },
        .{
            .body = mixed ++ "\"aggregate\":\"avg_state(id) AS \\\"a \\\\ b\\\"\",\"group_by\":\"g\"}",
            .ok = "true",
            .files_in = "1",
            .rows_in = "6",
            .rows_scanned = "6",
            .rows_matched = "6",
            .row_groups_in = "2",
            .row_groups_pruned = "0",
            .agg = "[{\"g\":1,\"a \\\\ b\":{\"sum\":3,\"count\":2}},{\"g\":2,\"a \\\\ b\":{\"sum\":7,\"count\":2}},{\"g\":3,\"a \\\\ b\":{\"sum\":11,\"count\":2}}]",
        },
        .{
            .body = groups ++ "\"aggregate\":\"count(*) AS n\",\"group_by\":\"k\"}",
            .ok = "true",
            .files_in = "1",
            .rows_in = "12000",
            .rows_scanned = "12000",
            .rows_matched = "12000",
            .row_groups_in = "24",
            .row_groups_pruned = "0",
            .agg = "[{\"k\":\"alpha\",\"n\":2233},{\"k\":\"beta\",\"n\":1067},{\"k\":\"kappa\",\"n\":668},{\"k\":\"mu\",\"n\":3233},{\"k\":\"omega\",\"n\":1566},{\"k\":\"zeta\",\"n\":3233}]",
        },
        .{
            .body = groups ++ "\"group_by\":\"i\",\"parallelism\":3,\"max_memory\":\"32MB\"}",
            .ok = "true",
            .files_in = "1",
            .rows_in = "12000",
            .rows_scanned = "12000",
            .rows_matched = "12000",
            .row_groups_in = "24",
            .row_groups_pruned = "0",
            .agg = "[{\"i\":199},{\"i\":396},{\"i\":400},{\"i\":495},{\"i\":497},{\"i\":498}]",
        },
        .{ .body = groups ++ "\"group_by\":\"k\",\"max_result_bytes\":100}", .err = "\"result_too_large\"", .reason = "\"ResultTooLarge\"" },
        .{ .body = mixed ++ "\"aggregate\":\"count(*) AS n\",\"group_by\":\"\"}", .err = "\"engine\"", .reason = "\"EmptyExpr\"" },
        .{ .body = mixed ++ "\"aggregate\":\"sum(nobody) AS n\"}", .err = "\"engine\"", .reason = "\"UnknownColumn\"" },
        .{ .body = mixed ++ "\"aggregate\":\"\"}", .err = "\"engine\"", .reason = "\"EmptyAggregate\"" },
        .{ .body = "{\"inputs\":[],\"aggregate\":\"count(*) AS n\"}", .err = "\"engine\"", .reason = "\"NoInputs\"" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case.body});
        const new = try said(a, &pool, case.body);
        for ([_][2][]const u8{
            .{ "ok", case.ok },
            .{ "error", case.err },
            .{ "reason", case.reason },
            .{ "field", case.field },
            .{ "decimal", case.decimal },
            .{ "files_in", case.files_in },
            .{ "rows_in", case.rows_in },
            .{ "rows_scanned", case.rows_scanned },
            .{ "rows_matched", case.rows_matched },
            .{ "row_groups_in", case.row_groups_in },
            .{ "row_groups_pruned", case.row_groups_pruned },
        }) |pair| try t.expectEqualStrings(pair[1], try json(a, new.get(pair[0])));
        // Groups come in any order.
        if (new.get("agg")) |rows| if (rows == .array)
            std.mem.sort(std.json.Value, rows.array.items, a, byText);
        try t.expectEqualStrings(case.agg, try json(a, new.get("agg")));
        if (new.contains("ok")) for (ok_keys) |name| try t.expect(new.contains(name));
    }
}

fn byText(a: std.mem.Allocator, x: std.json.Value, y: std.json.Value) bool {
    return std.mem.lessThan(u8, json(a, x) catch return false, json(a, y) catch return false);
}

test "a DECIMAL among the answers is named as one, and so is the state of its average" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const body = "{\"sql\":\"SELECT avg_state(CAST(id AS DECIMAL(9,2))) AS st, sum(CAST(id AS DECIMAL(9,2))) AS s, count(*) AS n FROM " ++ f ++ "\"}";
    const want = "{\"ok\":true,\"ndjson\":\"{\\\"st\\\":{\\\"sum\\\":21.00,\\\"count\\\":6},\\\"s\\\":21.00,\\\"n\\\":6}\\n\",\"decimal\":[\"st\",\"s\"]}";
    try t.expectEqualStrings(want, try ask(a, &pool, body));
}

test "writes produce the saved rows, report the saved counts, and leave an earlier file alone when they fail" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    var tmp = t.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    const input = "{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],";
    const write_keys = [_][]const u8{
        "ok",        "output",     "files_in",      "rows_in",         "rows_scanned", "rows_matched",
        "bytes_in",  "bytes_out",  "row_groups_in", "row_groups_kept", "total_ms",     "wall_ms",
        "worker_ms", "meta_cache", "membership",    "pool",
    };
    const path = try std.fmt.allocPrint(a, "{s}/out.parquet", .{dir});
    for ([_]struct { start: []const u8, rows_matched: []const u8, ndjson: []const u8 }{
        .{
            .start = input,
            .rows_matched = "6",
            .ndjson = "\"{\\\"id\\\":1,\\\"a\\\":1,\\\"b\\\":10,\\\"s\\\":\\\"x\\\",\\\"t\\\":\\\"p\\\",\\\"u32\\\":1,\\\"u32r\\\":1,\\\"d18\\\":9007199254740993,\\\"f\\\":16777216,\\\"i32n\\\":1,\\\"g\\\":1}\\n{\\\"id\\\":2,\\\"a\\\":null,\\\"b\\\":20,\\\"s\\\":null,\\\"t\\\":\\\"q\\\",\\\"u32\\\":3000000000,\\\"u32r\\\":3000000000,\\\"d18\\\":9007199254740992,\\\"f\\\":0.1,\\\"i32n\\\":null,\\\"g\\\":1}\\n{\\\"id\\\":3,\\\"a\\\":null,\\\"b\\\":null,\\\"s\\\":null,\\\"t\\\":null,\\\"u32\\\":null,\\\"u32r\\\":2,\\\"d18\\\":1,\\\"f\\\":1,\\\"i32n\\\":3,\\\"g\\\":2}\\n{\\\"id\\\":4,\\\"a\\\":4,\\\"b\\\":null,\\\"s\\\":\\\"y\\\",\\\"t\\\":null,\\\"u32\\\":4000000000,\\\"u32r\\\":4000000000,\\\"d18\\\":2,\\\"f\\\":2,\\\"i32n\\\":null,\\\"g\\\":2}\\n{\\\"id\\\":5,\\\"a\\\":null,\\\"b\\\":null,\\\"s\\\":null,\\\"t\\\":null,\\\"u32\\\":5,\\\"u32r\\\":5,\\\"d18\\\":3,\\\"f\\\":3,\\\"i32n\\\":5,\\\"g\\\":3}\\n{\\\"id\\\":6,\\\"a\\\":6,\\\"b\\\":60,\\\"s\\\":\\\"z\\\",\\\"t\\\":\\\"r\\\",\\\"u32\\\":6,\\\"u32r\\\":6,\\\"d18\\\":9007199254740995,\\\"f\\\":16777218,\\\"i32n\\\":6,\\\"g\\\":3}\\n\"",
        },
        .{
            .start = input ++ "\"columns\":[\"b\",\"id\"],\"filter\":\"id > 3\",",
            .rows_matched = "3",
            .ndjson = "\"{\\\"id\\\":4,\\\"b\\\":null}\\n{\\\"id\\\":5,\\\"b\\\":null}\\n{\\\"id\\\":6,\\\"b\\\":60}\\n\"",
        },
        .{
            .start = input ++ "\"select\":\"id + 1 AS next, a\",\"output_codec\":\"zstd\",\"fsync\":false,",
            .rows_matched = "6",
            .ndjson = "\"{\\\"next\\\":2,\\\"a\\\":1}\\n{\\\"next\\\":3,\\\"a\\\":null}\\n{\\\"next\\\":4,\\\"a\\\":null}\\n{\\\"next\\\":5,\\\"a\\\":4}\\n{\\\"next\\\":6,\\\"a\\\":null}\\n{\\\"next\\\":7,\\\"a\\\":6}\\n\"",
        },
        .{
            .start = input ++ "\"filter\":\"id < 0\",\"max_memory\":\"64MB\",\"parallelism\":3,",
            .rows_matched = "0",
            .ndjson = "\"\"",
        },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case.start});
        const response = try said(a, &pool, try std.fmt.allocPrint(a, "{s}\"output_url\":\"{s}\"}}", .{ case.start, path }));
        try t.expectEqualStrings(path, response.get("output").?.string);
        const size = (try tmp.dir.statFile(t.io, "out.parquet", .{})).size;
        try t.expectEqualStrings(try std.fmt.allocPrint(a, "{d}", .{size}), response.get("bytes_out").?.number_string);
        const read_back = try said(a, &pool, try std.fmt.allocPrint(a, "{{\"sql\":\"SELECT * FROM '{s}'\"}}", .{path}));
        try t.expect(read_back.get("ok").?.bool);
        try t.expectEqualStrings(case.ndjson, try json(a, read_back.get("ndjson")));
        for ([_][2][]const u8{
            .{ "files_in", "1" },
            .{ "rows_in", "6" },
            .{ "rows_matched", case.rows_matched },
            .{ "row_groups_in", "2" },
        }) |pair| try t.expectEqualStrings(pair[1], try json(a, response.get(pair[0])));
        for (write_keys) |name| try t.expect(response.contains(name));
    }

    const before = try tmp.dir.readFileAlloc(t.io, "out.parquet", a, .unlimited);
    const refused = try said(a, &pool, try std.fmt.allocPrint(a, "{s}\"select\":\"1000 // (id - 3) AS n\",\"output_url\":\"{s}\"}}", .{ input, path }));
    try t.expect(refused.contains("error"));
    try t.expectEqualSlices(u8, before, try tmp.dir.readFileAlloc(t.io, "out.parquet", a, .unlimited));
    var files: usize = 0;
    var all = tmp.dir.iterate();
    while (try all.next(t.io)) |_| files += 1;
    try t.expectEqual(1, files);
}

test "gives the requested columns a Bloom filter, and refuses the rest" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    const Case = struct {
        file: []const u8 = "bloom_keys",
        select: []const u8 = "cat, id + 1 AS next",
        options: []const u8,
        filters: ?[]const u8 = null,
        wrong: []const u8 = "",
    };
    for ([_]Case{
        .{ .options = "", .filters = "cat" },
        .{ .options = "\"bloom_filters_enabled\":false,", .filters = "" },
        .{ .options = "\"bloom_filters_enabled\":false,\"bloom_filters\":[\"next:0.001\"],", .filters = "next" },
        .{ .options = "\"bloom_filters\":[\"NEXT\"],", .filters = "cat next" },
        .{ .options = "\"bloom_filters\":[\"nobody\"],", .wrong = "UnknownColumn" },
        .{ .file = "nullable_mix", .select = "d18", .options = "\"bloom_filters\":[\"d18\"],", .wrong = "BloomFilterUnsupportedColumn" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case.options});
        const path = try std.fmt.allocPrint(a, "{s}/out.parquet", .{dir});
        tmp.dir.deleteFile(t.io, "out.parquet") catch {};
        const got = try said(a, &pool, try std.fmt.allocPrint(a, "{{\"inputs\":[\"ci/fixtures/parquet/{s}.parquet\"]," ++
            "\"select\":\"{s}\",{s}\"output_url\":\"{s}\"}}", .{ case.file, case.select, case.options, path }));
        const want = case.filters orelse {
            try t.expectEqualStrings(case.wrong, got.get("reason").?.string);
            try t.expectError(error.FileNotFound, tmp.dir.access(t.io, "out.parquet", .{}));
            continue;
        };
        try t.expectEqualStrings("", if (got.get("reason")) |reason| reason.string else "");
        const file = try zpq.core.parquet.metadata.open(a, try tmp.dir.readFileAlloc(t.io, "out.parquet", a, .unlimited));
        var names: std.ArrayList([]const u8) = .empty;
        for (file.row_groups.items[0].columns.items) |column| if (column.meta_data.?.bloom_filter_offset != null)
            try names.append(a, column.meta_data.?.path_in_schema.items[0]);
        try t.expectEqualStrings(want, try std.mem.join(a, " ", names.items));
    }
    try t.expectStringStartsWith(
        try ask(a, &pool, "{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],\"aggregate\":\"count(*) AS n\",\"bloom_filters\":[\"id\"]}"),
        "{\"error\":\"engine\",\"reason\":\"BloomFilterNeedsRows\"",
    );
}

test "a file is cut and packed as its request says" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    var plain: []const u8 = "";
    for ([_]struct { options: []const u8, want: []const u8 }{
        .{ .options = "", .want = "version 2, 8000 rows in 41680 59007 30242" },
        .{ .options = "\"row_group_size\":1000,", .want = "version 2, 1000 rows in 5253 6646 3787, 1000 rows in 5255 6628 3832, 1000 rows in 5258 6622 3847, 1000 rows in 5272 6637 3877, 1000 rows in 5258 6615 3914, 1000 rows in 5256 6634 3938, 1000 rows in 5257 6629 3772, 1000 rows in 5261 6635 3764" },
        .{ .options = "\"row_group_bytes\":30000,", .want = "version 2, 770 rows in 4054 5130 2904, 770 rows in 4054 5090 2904, 770 rows in 4054 5119 2998, 770 rows in 4054 5084 3002, 770 rows in 4054 5108 2945, 770 rows in 4054 5099 3018, 770 rows in 4054 5108 3043, 770 rows in 4054 5090 3043, 770 rows in 4054 5109 2864, 770 rows in 4054 5095 2921, 300 rows in 1620 2158 1181" },
        .{ .options = "\"parquet_version\":\"v1\",", .want = "version 1, 8000 rows in 47884 59738 33678" },
        .{ .options = "\"compress_priority\":\"speed\",", .want = "version 2, 8000 rows in 41680 49898 30242" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case.options});
        tmp.dir.deleteFile(t.io, "out.parquet") catch {};
        const got = try said(a, &pool, try std.fmt.allocPrint(a, "{{\"inputs\":[\"ci/fixtures/parquet/census_topk.parquet\"]," ++
            "\"select\":\"u, s, t + 1 AS next\",\"output_codec\":\"zstd\",{s}\"output_url\":\"{s}/out.parquet\"}}", .{ case.options, dir }));
        try t.expectEqualStrings("", if (got.get("reason")) |reason| reason.string else "");
        const file = try zpq.core.parquet.metadata.open(a, try tmp.dir.readFileAlloc(t.io, "out.parquet", a, .unlimited));
        var out: std.Io.Writer.Allocating = .init(a);
        try out.writer.print("version {d}", .{file.version});
        for (file.row_groups.items) |group| {
            try out.writer.print(", {d} rows in", .{group.num_rows});
            for (group.columns.items) |column| try out.writer.print(" {d}", .{column.meta_data.?.total_compressed_size});
        }
        try t.expectEqualStrings(case.want, out.written());
        // Each option does something to this file.
        if (case.options.len == 0) plain = out.written() else try t.expect(!std.mem.eql(u8, plain, out.written()));
    }

    // Plain copy (no select / filter): typed row_group_size / row_group_bytes split source row groups and keep source
    // codec; unrewritable columns refuse with their column name populated.
    for ([_]struct {
        input: []const u8,
        options: []const u8,
        rows: i64,
        min_groups: usize,
        each: ?i64,
        codec: zpq.core.schema.CompressionCodec,
    }{
        .{ .input = "ci/fixtures/parquet/census_topk.parquet", .options = "", .rows = 8000, .min_groups = 1, .each = 8000, .codec = .SNAPPY },
        .{ .input = "ci/fixtures/parquet/census_topk.parquet", .options = "\"row_group_size\":1000,", .rows = 8000, .min_groups = 8, .each = 1000, .codec = .SNAPPY },
        .{ .input = "ci/fixtures/parquet/census_topk.parquet", .options = "\"row_group_bytes\":30000,", .rows = 8000, .min_groups = 2, .each = null, .codec = .SNAPPY },
        .{ .input = "ci/fixtures/parquet/dictionary_fallback.parquet", .options = "\"row_group_size\":2000,", .rows = 6000, .min_groups = 3, .each = 2000, .codec = .ZSTD },
        .{ .input = "ci/fixtures/parquet/alp_extended.zstd.parquet", .options = "\"row_group_size\":2000,", .rows = 9032, .min_groups = 5, .each = null, .codec = .UNCOMPRESSED },
    }) |case| {
        errdefer std.debug.print("plain {s} {s}\n", .{ case.input, case.options });
        tmp.dir.deleteFile(t.io, "out.parquet") catch {};
        const got = try said(a, &pool, try std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}\"],{s}\"output_url\":\"{s}/out.parquet\"}}", .{ case.input, case.options, dir }));
        try t.expectEqualStrings("", if (got.get("reason")) |reason| reason.string else "");
        const file = try zpq.core.parquet.metadata.open(a, try tmp.dir.readFileAlloc(t.io, "out.parquet", a, .unlimited));
        try t.expectEqual(case.rows, file.num_rows);
        try t.expectEqual(case.codec, file.row_groups.items[0].columns.items[0].meta_data.?.codec);
        if (case.each) |rows| {
            try t.expectEqual(case.min_groups, file.row_groups.items.len);
            for (file.row_groups.items) |group| try t.expectEqual(rows, group.num_rows);
        } else try t.expect(file.row_groups.items.len >= case.min_groups);
    }
    const refused = try said(a, &pool, try std.fmt.allocPrint(a, "{{\"inputs\":[\"ci/fixtures/parquet/int96_from_spark.parquet\"],\"row_group_size\":1,\"output_url\":\"{s}/no.parquet\"}}", .{dir}));
    try t.expectEqualStrings("UnsupportedColumn", refused.get("reason").?.string);
    try t.expectEqualStrings("a", refused.get("column").?.string);
}

/// The columns of an answer by name, and how many rows there are.
const Taken = struct {
    arena: std.mem.Allocator,
    names: []const u8 = "",
    rows: usize = 0,
    room: usize = std.math.maxInt(usize),

    fn columns(taken: *Taken) service.Columns {
        return .{ .out = .{ .ctx = taken, .schema = begin, .batch = more } };
    }

    fn begin(ctx: *anyopaque, schema: zpq.engine.contract.Schema) anyerror!void {
        const taken: *Taken = @ptrCast(@alignCast(ctx));
        var names: std.ArrayList([]const u8) = .empty;
        for (schema) |field| try names.append(taken.arena, field.name);
        taken.names = try std.mem.join(taken.arena, " ", names.items);
    }

    fn more(ctx: *anyopaque, batch: zpq.engine.arrow.Batch) anyerror!void {
        const taken: *Taken = @ptrCast(@alignCast(ctx));
        if (batch.rows > taken.room - taken.rows) return error.ResultTooLarge;
        taken.rows += batch.rows;
    }
};

test "an answer in columns that is too large hears nothing of a file" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    var taken: Taken = .{ .arena = a, .room = 1 };
    const body = "{\"sql\":\"SELECT id FROM " ++ f ++ "\"}";
    const got = try service.handleWithColumns(t.io, a, .empty, body, &pool, null, taken.columns());
    try t.expectStringEndsWith(got, "\"hint\":\"raise the request's max_result_bytes (a byte count) " ++
        "past this answer\"}");
}

test "whoever takes columns is told how large they may be, and only ordinary queries have them" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    pool.query_memory = 3 << 30;
    for ([_]struct { []const u8, usize }{
        .{ "", 3 << 30 },
        .{ ",\"max_memory\":null", 3 << 30 },
        .{ ",\"max_memory\":\"64MB\"", 1 << 30 },
        .{ ",\"max_memory\":2147483648.0", 2 << 30 },
        .{ ",\"max_memory\":\"64MB\",\"max_result_bytes\":1", 1 },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var taken: Taken = .{ .arena = a };
        var limit: usize = 0;
        var columns = taken.columns();
        columns.limit = &limit;
        const body = try std.fmt.allocPrint(a, "{{\"sql\":\"SELECT id FROM {s}\"{s}}}", .{ f, case[0] });
        try t.expectEqualStrings("{}", try service.handleWithColumns(t.io, a, .empty, body, &pool, null, columns));
        try t.expectEqual(case[1], limit);
        try t.expect(taken.rows > 0);
    }
    const share = "\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],\"aggregate\":\"count(*) AS n\"";
    for ([_]struct { []const u8, []const u8 }{
        .{ "{\"operation\":\"capabilities\"}", "operation" },
        .{ "{\"operation\":\"prepare_aggregate\",\"plan_version\":1," ++ share ++ "}", "operation" },
        .{ "{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{" ++ share ++ "}}", "operation" },
        .{ worker_part ++ "}", "operation" },
        .{ prepare_part ++ "}", "operation" },
        .{ "{\"plan\":{},\"plan_version\":1,\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"]}", "plan" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var taken: Taken = .{ .arena = a };
        const refusal = "{{\"error\":\"bad_request\",\"reason\":\"ArrowOperationConflict\",\"field\":\"{s}\"}}";
        try t.expectEqualStrings(
            try std.fmt.allocPrint(a, refusal, .{case[1]}),
            try service.handleWithColumns(t.io, a, .empty, case[0], &pool, null, taken.columns()),
        );
        try t.expectEqual(0, taken.names.len);
    }
}

test "answers in columns without SQL too" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const input = "{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"]";
    for ([_]struct { []const u8, []const u8, []const u8 }{
        .{ "}", "SELECT * FROM " ++ f, "" },
        .{ ",\"columns\":[\"b\",\"id\"],\"filter\":\"id > 3\"}", "SELECT id, b FROM " ++ f ++ " WHERE id > 3", "id b" },
        .{ ",\"select\":\"id, id + 1 AS next\"}", "SELECT id, id + 1 AS next FROM " ++ f, "id next" },
        .{ ",\"group_by\":\"g\",\"aggregate\":\"count(*) AS n\"}", "SELECT g, count(*) AS n FROM " ++ f ++ " GROUP BY g", "g n" },
        .{ ",\"aggregate\":\"count(*) AS n\"}", "SELECT count(*) AS n FROM " ++ f, "n" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var got: [2]Taken = @splat(.{ .arena = a });
        const by_sql = try std.fmt.allocPrint(a, "{{\"sql\":\"{s}\"}}", .{case[1]});
        for ([_][]const u8{ by_sql, try std.mem.concat(a, u8, &.{ input, case[0] }) }, &got) |body, *taken|
            try t.expectEqualStrings("{}", try service.handleWithColumns(t.io, a, .empty, body, &pool, null, taken.columns()));
        try t.expect(got[0].rows > 0);
        try t.expectEqualDeep(got[0], got[1]);
        // Whoever takes columns gets no profile, since there is no answer to put it into, and no error for asking.
        var beside: Taken = .{ .arena = a };
        const profiled = try std.fmt.allocPrint(a, "{{\"profile\":true,{s}", .{by_sql[1..]});
        try t.expectEqualStrings("{}", try service.handleWithColumns(t.io, a, .empty, profiled, &pool, null, beside.columns()));
        try t.expectEqualDeep(got[0], beside);
        if (case[2].len > 0) try t.expectEqualStrings(case[2], got[1].names);
    }
}

/// A store with one file that can be replaced, and what a query says of either version.
const Replaced = struct {
    server: zpq.io.fake_s3.FakeS3,
    pool: service.PersistentPool,
    versions: [2][]const u8,
    answers: [2][]const u8,
    body: []const u8,
    env: [5:null]?[*:0]const u8,

    const query = "SELECT count(*) AS n, sum(k) AS k, sum(f) AS f FROM ";
    const remote = "{\"sql\":\"" ++ query ++ "'s3://bkt/one.parquet'\",\"parallelism\":2}";
    const saved = [2][]const u8{
        "{\"ok\":true,\"ndjson\":\"{\\\"n\\\":20496,\\\"k\\\":69952512,\\\"f\\\":17568}\\n\"}",
        "{\"ok\":true,\"ndjson\":\"{\\\"n\\\":32768,\\\"k\\\":-230697534,\\\"f\\\":-2}\\n\"}",
    };

    fn start(r: *Replaced, a: std.mem.Allocator) !void {
        r.pool = .sized(256 << 20);
        r.body = remote;
        errdefer r.pool.deinit();
        for ([_][]const u8{ "filtered_records_ordered", "count_certificate_plain" }, &r.versions, &r.answers, saved) |name, *bytes, *answer, want| {
            const path = try std.fmt.allocPrint(a, "ci/fixtures/parquet/{s}.parquet", .{name});
            bytes.* = try std.Io.Dir.cwd().readFileAlloc(t.io, path, a, .unlimited);
            const local = try std.fmt.allocPrint(a, "{{\"sql\":\"" ++ query ++ "'{s}'\"}}", .{path});
            answer.* = try ask(a, &r.pool, local);
            try t.expectEqualStrings(want, answer.*);
        }
        try t.expect(!std.mem.eql(u8, r.answers[0], r.answers[1]));
        try r.server.start(t.allocator);
        errdefer r.server.deinit();
        r.env = .{
            "AWS_ACCESS_KEY_ID=fake-access",
            "AWS_SECRET_ACCESS_KEY=sk",
            "AWS_REGION=us-east-1",
            try std.fmt.allocPrintSentinel(a, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{r.server.port}, 0),
            // The usual first request, for the last MiB, would bring these files whole and leave nothing to ask for.
            "ZPQ_S3_FOOTER_PROBE=65536",
        };
        try r.server.serveBytes("one.parquet", r.versions[0]);
    }

    fn deinit(r: *Replaced) void {
        r.pool.deinit();
        r.server.deinit();
    }

    fn askRemote(r: *Replaced, a: std.mem.Allocator) ![]u8 {
        return service.handle(t.io, a, .{ .block = .{ .slice = &r.env } }, r.body, &r.pool);
    }

    /// Four ask at the same time, and the file is replaced over and over. In the end it has its first version.
    fn askWhileReplaced(r: *Replaced) !void {
        var asked: [4]Asked = @splat(.{});
        var threads: [4]std.Thread = undefined;
        var started: usize = 0;
        var done: std.atomic.Value(bool) = .init(false);
        {
            defer for (threads[0..started]) |thread| thread.join();
            defer done.store(true, .release);
            for (&threads, &asked) |*thread, *own| {
                thread.* = try std.Thread.spawn(.{}, askOften, .{ r, own, &done });
                started += 1;
            }
            for (0..20) |n| {
                std.Io.sleep(t.io, .fromMilliseconds(5), .awake) catch {};
                try r.server.serveBytes("one.parquet", r.versions[(n + 1) % 2]);
            }
        }
        for (asked) |own| {
            try t.expectEqual(0, own.failed);
            try t.expect(own.total >= 12);
            try t.expectEqual(own.total, own.answers[0] + own.answers[1] + own.changed);
        }
    }

    const Asked = struct { total: u32 = 0, answers: [2]u32 = @splat(0), changed: u32 = 0, failed: u32 = 0 };

    fn askOften(r: *Replaced, asked: *Asked, done: *const std.atomic.Value(bool)) void {
        while (asked.total < 12 or !done.load(.acquire)) {
            asked.total += 1;
            const got = r.askRemote(t.allocator) catch {
                asked.failed += 1;
                continue;
            };
            defer t.allocator.free(got);
            if (std.mem.eql(u8, got, r.answers[0])) {
                asked.answers[0] += 1;
            } else if (std.mem.eql(u8, got, r.answers[1])) {
                asked.answers[1] += 1;
            } else if (std.mem.indexOf(u8, got, "\"reason\":\"SourceChanged\"") != null) {
                asked.changed += 1;
            } else {
                std.debug.print("{s}\n", .{got});
                asked.failed += 1;
            }
        }
    }
};

test "a second query on the same pool reads a remote file's footer only if the file changed" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var r: Replaced = undefined;
    try r.start(a);
    defer r.deinit();
    const tail = 64 << 10;
    for (r.versions, r.answers) |bytes, answer| {
        try r.server.serveBytes("one.parquet", bytes);
        var sent: [2]u64 = undefined;
        var gets: [2]u32 = undefined;
        for (&sent, &gets) |*b, *n| {
            const before = .{ r.server.get_bytes, r.server.gets };
            try t.expectEqualStrings(answer, try r.askRemote(a));
            b.* = r.server.get_bytes - before[0];
            n.* = r.server.gets - before[1];
        }
        try t.expectEqual(gets[0], gets[1]);
        try t.expectEqual(tail, sent[0] - sent[1]);
    }
    try t.expectEqual(2, r.pool.metaCache().?.snapshotStats().revalidations);
}

test "scan_all keeps a request off a page index that is false, whatever the request asks for" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const out = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    var r: Replaced = undefined;
    try r.start(a);
    defer r.deinit();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/false_rows.parquet", a, .unlimited);
    // See docs/statistics-trust.md. The file has v = 10 * x.
    const by_default, const right = .{ "100010", "100000" };
    for ([_][]const u8{
        "\"sql\":\"SELECT v FROM 's3://bkt/{s}' WHERE x = 10000\"",
        "\"sql\":\"SELECT sum(v) AS v FROM 's3://bkt/{s}' WHERE x = 10000\"",
        "\"inputs\":[\"s3://bkt/{s}\"],\"aggregate\":\"sum(v) AS v\",\"filter\":\"x = 10000\"",
        "\"inputs\":[\"s3://bkt/{s}\"],\"select\":\"v\",\"filter\":\"x = 10000\",\"output_url\":\"OUT\"",
    }, 0..) |shape, i| for ([_][]const u8{ "", ",\"scan_all\":false", ",\"scan_all\":true" }, 0..) |setting, j| {
        // A name of its own, since the index comes along only with a footer that nobody has read before.
        const key = try std.fmt.allocPrint(a, "false{d}{d}.parquet", .{ i, j });
        try r.server.serveBytes(key, bytes);
        const path = try std.fmt.allocPrint(a, "{s}/{s}", .{ out, key });
        const named = try std.mem.replaceOwned(u8, a, shape, "{s}", key);
        const body = try std.mem.concat(a, u8, &.{ "{", try std.mem.replaceOwned(u8, a, named, "OUT", path), setting, "}" });
        const env: std.process.Environ = .{ .block = .{ .slice = &r.env } };
        var got: []const u8 = try service.handle(t.io, a, env, body, &r.pool);
        errdefer std.debug.print("{s}\n{s}\n", .{ body, got });
        try t.expectStringStartsWith(got, "{\"ok\":true");
        if (std.mem.indexOf(u8, shape, "OUT") != null)
            got = try ask(a, &r.pool, try std.fmt.allocPrint(a, "{{\"sql\":\"SELECT v FROM '{s}'\"}}", .{path}));
        const wanted, const other = if (j == 2) .{ right, by_default } else .{ by_default, right };
        try t.expect(std.mem.indexOf(u8, got, wanted) != null);
        try t.expect(std.mem.indexOf(u8, got, other) == null);
    };
}

test "queries that overlap with a file's replacement answer for one version of it or refuse" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var r: Replaced = undefined;
    try r.start(arena.allocator());
    defer r.deinit();
    try r.askWhileReplaced();
    try t.expectEqualStrings(r.answers[0], try r.askRemote(arena.allocator()));
}

test "Bloom filters are kept for queries that overlap, of the file's own version, within both limits" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    var r: Replaced = undefined;
    try r.start(a);
    defer r.deinit();
    r.env[4] = "ZPQ_S3_FOOTER_PROBE=8";
    // One version has 16 and not 17, and the other one 17 and not 16. So the filters of either rule out the answer that
    // the other one has.
    const asks = "\"sql\":\"SELECT count(*) AS n, sum(id) AS id FROM '{s}' WHERE id IN (16, 17)\",\"parallelism\":2";
    for (&r.versions, &r.answers, [_][]const u8{ "id", "id + 1" }) |*bytes, *answer, id| {
        const path = try std.fmt.allocPrint(a, "{s}/{d}.parquet", .{ dir, id.len });
        const write = "{{\"inputs\":[\"ci/fixtures/parquet/bloom_keys.parquet\"],\"select\":\"{s} AS id, s\"," ++
            "\"bloom_filters\":[\"id\"],\"row_group_size\":500,\"output_url\":\"{s}\"}}";
        const written = try ask(a, &r.pool, try std.fmt.allocPrint(a, write, .{ id, path }));
        try t.expectStringStartsWith(written, "{\"ok\":true");
        bytes.* = try std.Io.Dir.cwd().readFileAlloc(t.io, path, a, .unlimited);
        answer.* = try ask(a, &r.pool, try std.fmt.allocPrint(a, "{{" ++ asks ++ "}}", .{path}));
    }
    try t.expect(!std.mem.eql(u8, r.answers[0], r.answers[1]));
    const body = try std.fmt.allocPrint(a, "{{" ++ asks, .{"s3://bkt/one.parquet"});
    // The least that this query is answered with at its first attempt, so that whatever it copies has to fit into it too.
    // With a little less the answer is the same, but its row group is read twice.
    const step = 16 << 10;
    const least = for (1..16) |n| {
        r.body = try std.fmt.allocPrint(a, "{s},\"max_memory\":{d}}}", .{ body, n * step });
        try r.server.serveBytes("one.parquet", r.versions[0]);
        if (!std.mem.eql(u8, r.answers[0], try r.askRemote(a))) continue;
        const before = r.server.gets;
        try t.expectEqualStrings(r.answers[0], try r.askRemote(a));
        if (r.server.gets - before == 2) break n * step;
    } else return error.NeedsTooMuch;
    errdefer std.debug.print("answered from {d} bytes on\n", .{least});

    // The cache has room for all that is known of this file, for all but the last filter, or not even for its footer.
    const cache = r.pool.metaCache().?;
    const all = cache.size();
    try t.expect(all > 0);
    for ([_]usize{ cache.budget, all - 1, 1 }, 0..) |budget, i| {
        errdefer std.debug.print("room for {d} of {d} bytes\n", .{ budget, all });
        cache.budget = budget;
        // Replace once under the new budget so what was held before cannot survive by escaping eviction.
        try r.server.serveBytes("one.parquet", r.versions[1]);
        try t.expectEqualStrings(r.answers[1], try r.askRemote(a));
        try t.expect(cache.size() <= budget);
        try r.askWhileReplaced();
        try t.expect(cache.size() <= budget);
        try t.expectEqualStrings(r.answers[0], try r.askRemote(a));
        const held = cache.size();
        for (0..2) |_| {
            const before = r.server.gets;
            try t.expectEqualStrings(r.answers[0], try r.askRemote(a));
            // Whether the file has changed, and the row group that is left. Then a filter, or all eight and the footer.
            try t.expectEqual(([_]u32{ 2, 3, 11 })[i], r.server.gets - before);
        }
        try t.expectEqual(held, cache.size());
        try t.expectEqual(i == 0, held == all);
        try t.expectEqual(i == 2, held == 0);
    }
}

/// Requests at the same time on one context, over a store that says nothing more once their footer is there.
const Silent = struct {
    r: Replaced,
    /// What each of them is told, and what one is told once the store answers again.
    told: [3][]const u8 = @splat(""),
    after: []const u8 = "",

    const reason = "\"reason\":\"";

    fn run(s: *Silent, a: std.mem.Allocator) !void {
        try s.r.start(a);
        defer s.r.deinit();
        const env = [_:null]?[*:0]const u8{
            "ZPQ_S3_FIRST_BYTE_TIMEOUT_MS=50", "ZPQ_S3_IDLE_TIMEOUT_MS=50",
        } ++ s.r.env;
        const environ: std.process.Environ = .{ .block = .{ .slice = &env } };
        s.r.server.lock();
        s.r.server.stall = "GET /bkt/one.parquet";
        s.r.server.stall_at = .mid_body;
        s.r.server.stall_min_len = 1024; // the end is asked for without a length
        s.r.server.stalls_left = std.math.maxInt(u32);
        s.r.server.unlock();
        {
            var threads: [s.told.len]std.Thread = undefined;
            var started: usize = 0;
            defer for (threads[0..started]) |thread| thread.join();
            for (&threads, &s.told) |*thread, *told| {
                thread.* = try .spawn(.{}, askOnce, .{ s, environ, a, told });
                started += 1;
            }
        }
        s.r.server.lock();
        s.r.server.stall = null;
        s.r.server.unlock();
        s.askOnce(environ, a, &s.after);
        if (!std.mem.eql(u8, s.after, s.r.answers[0])) return error.UnlikeBefore;
    }

    fn askOnce(s: *Silent, env: std.process.Environ, a: std.mem.Allocator, told: *[]const u8) void {
        const got = service.handle(t.io, a, env, Replaced.remote, &s.r.pool) catch |err| {
            told.* = @errorName(err);
            return;
        };
        told.* = got;
    }

    fn reasonOf(told: []const u8) []const u8 {
        const from = (std.mem.indexOf(u8, told, reason) orelse return told) + reason.len;
        return told[from..std.mem.indexOfScalarPos(u8, told, from, '"').?];
    }
};

test "requests over a store that goes silent end with ReadTimeout, and the context goes on" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var one: Silent = .{ .r = undefined };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    try one.run(arena.allocator());
    errdefer std.debug.print("{s}\n{s}\n", .{ one.told[0], one.after });
    for (one.told) |told| try t.expectEqualStrings("ReadTimeout", Silent.reasonOf(told));
}

test "a request over a store that goes silent makes one round of attempts" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var r: Replaced = undefined;
    try r.start(a);
    defer r.deinit();
    // 24 row groups, so that there is more to ask for when the first requests fail.
    const many = try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/skew_filter.parquet", a, .unlimited);
    try r.server.serveBytes("many.parquet", many);
    r.server.lock();
    r.server.stall = "GET /bkt/many.parquet";
    r.server.stall_at = .before_headers;
    r.server.stall_min_len = 1024; // the end is asked for without a length
    r.server.stalls_left = std.math.maxInt(u32);
    r.server.unlock();
    const env = [_:null]?[*:0]const u8{ "ZPQ_S3_IN_FLIGHT=8", "ZPQ_S3_FIRST_BYTE_TIMEOUT_MS=50", "ZPQ_S3_IDLE_TIMEOUT_MS=50" } ++ r.env;
    const body = "{\"sql\":\"SELECT sum(k) AS s FROM 's3://bkt/many.parquet'\",\"parallelism\":8}";
    const told = try service.handle(t.io, a, .{ .block = .{ .slice = &env } }, body, &r.pool);
    errdefer std.debug.print("{s}\n{d} requests\n", .{ told, r.server.stalled });
    try t.expectEqualStrings("FirstByteTimeout", Silent.reasonOf(told));
    // At most eight requests are under way.
    try t.expect(r.server.stalled > 0);
    try t.expect(r.server.stalled <= 8 * @as(u32, zpq.io.retry.max_attempts));
}

test "service arrow refuses colliding avg_state names while NDJSON succeeds" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();

    const sql_text = "SELECT avg_state(id) AS a, max(id) AS a__count FROM " ++ f;
    const ndjson = try ask(a, &pool, "{\"sql\":\"" ++ sql_text ++ "\"}");
    try t.expectStringStartsWith(ndjson, "{\"ok\":true");
    try t.expect(std.mem.indexOf(u8, ndjson, "\\\"a\\\":{\\\"sum\\\":") != null);
    try t.expect(std.mem.indexOf(u8, ndjson, "\\\"a__count\\\":") != null);

    const Never = struct {
        called: bool = false,
        fn schema(ctx: *anyopaque, _: zpq.engine.contract.Schema) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.called = true;
            return error.UnexpectedSchema;
        }
        fn batch(ctx: *anyopaque, _: zpq.engine.arrow.Batch) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.called = true;
            return error.UnexpectedBatch;
        }
    };
    var never: Never = .{};
    const got = try service.handleWithColumns(t.io, a, .empty, "{\"sql\":\"" ++ sql_text ++ "\"}", &pool, null, .{ .out = .{ .ctx = &never, .schema = Never.schema, .batch = Never.batch } });
    errdefer std.debug.print("{s}\n", .{got});
    try t.expect(!never.called);
    try t.expect(std.mem.indexOf(u8, got, "\"reason\":\"DuplicateOutputColumn\"") != null);
    try t.expect(std.mem.indexOf(u8, got, "\"column\":\"a__count\"") != null);
}

test "a request writes output_url to S3 and Azure, and leaves no object on failure" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);

    // 1. S3 output_url: succeeds matching engine's local output, refuses InputOutputSame,
    // preserves pre-existing object when max_result_bytes rejects before publish, and leaves no object on failure.
    {
        var r: Replaced = undefined;
        try r.start(a);
        defer r.deinit();
        const bytes = try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/nullable_mix.parquet", a, .unlimited);
        try r.server.serveBytes("in.parquet", bytes);
        try r.server.serveBytes("other.parquet", bytes);
        const env_engine = r.env;

        // Engine local reference for exact byte-length comparison.
        const local_path = try std.fmt.allocPrint(a, "{s}/ref_engine.parquet", .{dir});
        const req_local = try std.fmt.allocPrint(
            a,
            "{{\"inputs\":[\"s3://bkt/in.parquet\"],\"filter\":\"id > 3\",\"output_url\":\"{s}\",\"parallelism\":2}}",
            .{local_path},
        );
        const resp_local = try service.handle(t.io, a, .{ .block = .{ .slice = &env_engine } }, req_local, &r.pool);
        try t.expectStringStartsWith(resp_local, "{\"ok\":true");
        const local_bytes = try tmp.dir.readFileAlloc(t.io, "ref_engine.parquet", a, .unlimited);

        const req_engine = "{\"inputs\":[\"s3://bkt/in.parquet\"],\"filter\":\"id > 3\",\"output_url\":\"s3://bkt/out_engine.parquet\",\"parallelism\":2}";
        const resp_engine = try service.handle(t.io, a, .{ .block = .{ .slice = &env_engine } }, req_engine, &r.pool);
        try t.expectStringStartsWith(resp_engine, "{\"ok\":true,\"output\":\"s3://bkt/out_engine.parquet\"");
        try t.expectEqual(@as(usize, 0), r.server.uploads.items.len);
        const uploaded = r.server.object("out_engine.parquet") orelse return error.TestUnexpectedResult;
        try t.expectEqual(local_bytes.len, uploaded.len);
        var local_md5: [std.crypto.hash.Md5.digest_length]u8 = undefined;
        std.crypto.hash.Md5.hash(local_bytes, &local_md5, .{});
        try t.expectEqualStrings(try std.fmt.allocPrint(a, "{x}", .{local_md5}), uploaded.etag);

        // max_result_bytes=1 must fail BEFORE replacing the pre-existing 4,999-byte `other.parquet`.
        const too_large = try service.handle(
            t.io,
            a,
            .{ .block = .{ .slice = &env_engine } },
            "{\"inputs\":[\"s3://bkt/in.parquet\"],\"filter\":\"id > 3\",\"output_url\":\"s3://bkt/other.parquet\",\"max_result_bytes\":1,\"parallelism\":2}",
            &r.pool,
        );
        try t.expectEqualStrings("{\"error\":\"result_too_large\",\"reason\":\"ResultTooLarge\"," ++
            "\"max_result_bytes\":1,\"hint\":\"the limit is for this response, not for the file, " ++
            "which wasn't written: raise the request's max_result_bytes (a byte count) or leave it out\"}", too_large);
        try t.expectEqual(@as(usize, 0), r.server.uploads.items.len);
        const kept = r.server.object("other.parquet") orelse return error.TestUnexpectedResult;
        try t.expectEqual(bytes.len, kept.len);

        // Near the limit the numbers that change with the last request decide nothing: the write is refused and the
        // object stays, or it is there and the response is JSON that keeps within the limit.
        for (0..12) |n| {
            const key = try std.fmt.allocPrint(a, "near{d}.parquet", .{n});
            const limit = resp_engine.len - 40 + 8 * n;
            const near = try service.handle(t.io, a, .{ .block = .{ .slice = &env_engine } }, try std.fmt.allocPrint(
                a,
                "{{\"inputs\":[\"s3://bkt/in.parquet\"],\"filter\":\"id > 3\",\"output_url\":\"s3://bkt/{s}\",\"max_result_bytes\":{d}}}",
                .{ key, limit },
            ), &r.pool);
            errdefer std.debug.print("{d}: {s}\n", .{ limit, near });
            const told = (try std.json.parseFromSliceLeaky(std.json.Value, a, near, .{})).object;
            const there = told.get("ok") != null;
            try t.expectEqual(there, r.server.object(key) != null);
            if (there) try t.expect(near.len <= limit) else try t.expectEqualStrings("result_too_large", told.get("error").?.string);
        }

        // Input == output is refused before opening the upload.
        const same = try service.handle(
            t.io,
            a,
            .{ .block = .{ .slice = &env_engine } },
            "{\"inputs\":[\"s3://bkt/in.parquet\"],\"output_url\":\"s3://bkt/in.parquet\"}",
            &r.pool,
        );
        try t.expect(std.mem.indexOf(u8, same, "\"reason\":\"InputOutputSame\"") != null);
        try t.expectEqual(bytes.len, r.server.object("in.parquet").?.len);

        // Failure on PutObject returns an error response and leaves no object behind.
        r.server.lock();
        r.server.fail = "PUT /bkt/failed.parquet";
        r.server.fail_status = 403;
        r.server.fail_code = "AccessDenied";
        r.server.fails_left = 10;
        r.server.unlock();
        const failed = try service.handle(
            t.io,
            a,
            .{ .block = .{ .slice = &env_engine } },
            "{\"inputs\":[\"s3://bkt/in.parquet\"],\"output_url\":\"s3://bkt/failed.parquet\"}",
            &r.pool,
        );
        try t.expect(std.mem.indexOf(u8, failed, "\"error\":") != null);
        try t.expect(r.server.object("failed.parquet") == null);
    }

    // 2. Azure output_url with SAS: hides SAS in response, writes exact bytes, preserves pre-existing
    // blob when max_result_bytes rejects before publish, refuses InputOutputSame, and leaves no blob on error.
    {
        var fake: zpq.io.fake_azure.FakeAzure = undefined;
        try fake.start(a);
        defer fake.deinit();
        const sas = "sv=2023-11-03&ss=b&srt=o&sp=rcw&se=2099-01-01T00:00:00Z&spr=https,http&sig=SVCSASMARKER";
        fake.expected_sas = sas;
        const src_bytes = try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/nullable_mix.parquet", a, .unlimited);
        try fake.putBlob("ctr", "in.parquet", src_bytes, null);
        try fake.putBlob("ctr", "other.parquet", src_bytes, null);

        const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
        const env_az = [_:null]?[*:0]const u8{
            ep,
            "AZURE_STORAGE_ACCOUNT=testacct",
        };
        var pool: service.PersistentPool = .sized(256 << 20);
        defer pool.deinit();
        const resp = try service.handle(t.io, a, .{ .block = .{ .slice = &env_az } }, "{\"inputs\":[\"https://testacct.blob.core.windows.net/ctr/in.parquet?" ++ sas ++ "\"],\"filter\":\"id > 3\",\"output_url\":\"https://testacct.blob.core.windows.net/ctr/out.parquet?" ++ sas ++ "\",\"parallelism\":2}", &pool);
        try t.expectStringStartsWith(resp, "{\"ok\":true,\"output\":\"https://testacct.blob.core.windows.net/ctr/out.parquet\"");
        try t.expect(std.mem.indexOf(u8, resp, "SVCSASMARKER") == null);
        // Read back the uploaded blob to verify its decoded rows.
        const readback = try service.handle(t.io, a, .{ .block = .{ .slice = &env_az } }, "{\"sql\":\"SELECT count(*) AS n FROM 'https://testacct.blob.core.windows.net/ctr/out.parquet?" ++ sas ++ "'\"}", &pool);
        try t.expect(std.mem.indexOf(u8, readback, "{\\\"n\\\":") != null);

        // max_result_bytes=1 must reject BEFORE replacing pre-existing `other.parquet`.
        const too_large = try service.handle(t.io, a, .{ .block = .{ .slice = &env_az } }, "{\"inputs\":[\"https://testacct.blob.core.windows.net/ctr/in.parquet?" ++ sas ++ "\"],\"filter\":\"id > 3\",\"output_url\":\"https://testacct.blob.core.windows.net/ctr/other.parquet?" ++ sas ++ "\",\"max_result_bytes\":1,\"parallelism\":2}", &pool);
        try t.expect(std.mem.indexOf(u8, too_large, "\"error\":\"result_too_large\"") != null);
        var found_other: ?[]const u8 = null;
        for (fake.blobs.items) |b| if (std.mem.eql(u8, b.name, "other.parquet")) {
            found_other = b.data;
        };
        try t.expectEqualSlices(u8, src_bytes, found_other.?);

        // Cross-scheme InputOutputSame (`az://ctr/in.parquet` vs `https://testacct.../ctr/in.parquet?...`).
        const same = try service.handle(t.io, a, .{ .block = .{ .slice = &env_az } }, "{\"inputs\":[\"https://testacct.blob.core.windows.net/ctr/in.parquet?" ++ sas ++ "\"],\"output_url\":\"az://ctr/in.parquet?" ++ sas ++ "\"}", &pool);
        try t.expect(std.mem.indexOf(u8, same, "\"reason\":\"InputOutputSame\"") != null);

        const traced = try service.handle(t.io, a, .{ .block = .{ .slice = &env_az } }, "{\"inputs\":[\"https://testacct.blob.core.windows.net/ctr/i%6e.parquet?" ++ sas ++ "\"],\"aggregate\":\"count(*) AS n\",\"profile_url\":\"az://ctr/in.parquet?" ++ sas ++ "\"}", &pool);
        if (zpq.profile.enabled) try t.expectEqualStrings("{\"error\":\"bad_request\",\"reason\":\"ProfileUrlConflict\",\"field\":\"profile_url\"}", traced);

        const blobs_before = fake.blobs.items.len;
        fake.fail_next_status = 403;
        fake.fail_next_code = "AuthorizationFailure";
        fake.fail_next_count = 10;
        const failed = try service.handle(t.io, a, .{ .block = .{ .slice = &env_az } }, "{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],\"output_url\":\"https://testacct.blob.core.windows.net/ctr/fail.parquet?" ++ sas ++ "\"}", &pool);
        try t.expect(std.mem.indexOf(u8, failed, "\"error\":") != null);
        try t.expect(std.mem.indexOf(u8, failed, "SVCSASMARKER") == null);
        try t.expectEqual(blobs_before, fake.blobs.items.len);

        // Slash-bearing SAS in `sig` works for SQL, remote write, and errors without leaking any slash piece.
        fake.fail_next_count = 0;
        const slash_sig = "Hd4/vTnYq/Wm9RzKc/Pf6LsXb/Gj2QtNe8/UwBoZaVE=";
        const slash_sas = "sv=2023-11-03&sp=rcw&sig=" ++ slash_sig;
        fake.expected_sas = slash_sas;
        const slash_in = "https://testacct.blob.core.windows.net/ctr/other.parquet?" ++ slash_sas;
        const slash_out = "az://ctr/slash_out.parquet?" ++ slash_sas;
        const slash_write = try service.handle(
            t.io,
            a,
            .{ .block = .{ .slice = &env_az } },
            "{\"inputs\":[\"" ++ slash_in ++ "\"],\"output_url\":\"" ++ slash_out ++ "\",\"profile\":true}",
            &pool,
        );
        try t.expectStringStartsWith(slash_write, "{\"ok\":true,\"output\":\"az://ctr/slash_out.parquet\"");
        const slash_amb = try service.handle(
            t.io,
            a,
            .{ .block = .{ .slice = &env_az } },
            "{\"sql\":\"SELECT id FROM '" ++ slash_in ++ "' JOIN '" ++ slash_out ++ "' ON other.id = slash_out.id\"}",
            &pool,
        );
        try t.expect(std.mem.indexOf(u8, slash_amb, "\"reason\":\"AmbiguousColumn\"") != null);
        try t.expect(std.mem.indexOf(u8, slash_amb, "other.id") != null);
        try t.expect(std.mem.indexOf(u8, slash_amb, "slash_out.id") != null);
        var pieces = std.mem.splitScalar(u8, slash_sig, '/');
        while (pieces.next()) |piece| {
            if (piece.len < 3) continue;
            try t.expect(std.mem.indexOf(u8, slash_write, piece) == null);
            try t.expect(std.mem.indexOf(u8, slash_amb, piece) == null);
        }
    }
}

/// Both kinds of request answer inline. A trace is the only file either can write.
fn partRequest(comptime op: []const u8, comptime path: []const u8) []const u8 {
    return "{\"operation\":\"" ++ op ++ "\",\"partial_version\":1,\"program\":\"" ++ zpq.program ++
        "\",\"round\":\"00000000000000000000000000000000\",\"sql\":\"SELECT count(*) AS n FROM t\"," ++
        "\"split\":{\"name\":\"t\",\"files\":[\"" ++ path ++ "\"]}";
}

const worker_part = partRequest("partial", "s3://bkt/in.parquet");
const prepare_part = partRequest("prepare_partial", "s3://bkt/in.parquet");

test "the trace of a request never replaces what the query reads or writes" {
    if (!zpq.profile.enabled) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var r: Replaced = undefined;
    try r.start(a);
    defer r.deinit();
    const bytes = try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/nullable_mix.parquet", a, .unlimited);
    const released: std.process.Environ = .{ .block = .{ .slice = &r.env } };

    const conflict = "{\"error\":\"bad_request\",\"reason\":\"ProfileUrlConflict\",\"field\":\"profile_url\"";
    const unknown = "\"profile_trace\":{\"url\":\"s3://bkt/in.parquet\",\"error\":\"InputsUnknown\"}";
    const uploaded = "\"profile_trace\":{\"url\":\"s3://bkt/trace.json\",\"bytes\":";
    const one = "\"inputs\":[\"s3://bkt/in.parquet\"],";
    const some = "\"inputs\":[\"s3://bkt/i*.parquet\"],";
    const count = "\"aggregate\":\"count(*) AS n\",";
    const over = "\"profile_url\":\"s3://bkt/in.parquet\"}";
    const beside = "\"profile_url\":\"s3://bkt/trace.json\"}";
    const joined = "{\"operation\":\"partial_join_aggregate\",\"plan_version\":1,\"partial\":{\"inputs\":[\"s3://bkt/one.parquet\"],\"row_groups\":[[0,1,1]]," ++
        "\"aggregate\":\"count(*) AS n\",\"join\":{\"kind\":\"inner\",\"fk\":\"k\",\"build\":{\"path\":\"s3://bkt/in.parquet\",\"key\":\"id\"}}},";
    for ([_][2][]const u8{
        .{ worker_part ++ "," ++ over, conflict },
        .{ prepare_part ++ "," ++ over, conflict },
        .{ (comptime partRequest("prepare_partial", "s3://bkt/i*.parquet")) ++ "," ++ over, conflict },
        // Named outright, by either way of asking.
        .{ "{" ++ one ++ count ++ over, conflict },
        .{ "{" ++ one ++ "\"output_url\":\"s3://bkt/in.parquet\"," ++ over, conflict },
        .{ "{" ++ one ++ "\"output_url\":\"s3://bkt/out.parquet\",\"profile_url\":\"s3://bkt/out.parquet\"}", conflict },
        // Known once the query is bound: a text, a table of a subquery, patterns.
        .{ "{\"sql\":\"SELECT count(*) AS n FROM 's3://bkt/in.parquet'\"," ++ over, conflict },
        .{ "{\"sql\":\"SELECT count(*) AS n FROM 's3://bkt/one.parquet' WHERE k IN (SELECT id FROM 's3://bkt/in.parquet')\"," ++ over, conflict },
        .{ "{\"sql\":\"SELECT count(*) AS n FROM 's3://bkt/i*.parquet'\"," ++ over, conflict },
        .{ "{" ++ some ++ count ++ over, conflict },
        .{ "{" ++ some ++ "\"output_url\":\"s3://bkt/out.parquet\"," ++ over, conflict },
        // Failed before that.
        .{ "{\"sql\":\"SELECT nope FROM 's3://bkt/in.parquet'\"," ++ over, unknown },
        .{ "{\"sql\":\"SELECT count(*) AS n FROM 's3://bkt/none.parquet' a, 's3://bkt/in.parquet' b\"," ++ over, unknown },
        .{ "{" ++ some ++ "\"aggregate\":\"sum(nope) AS n\"," ++ over, unknown },
        // An input that is a part of its file, a pattern beside a part, and the table of a join.
        .{ "{" ++ one ++ "\"row_groups\":[[0,1]]," ++ count ++ over, conflict },
        .{ "{" ++ some ++ "\"row_groups\":[[0,1]]," ++ count ++ over, unknown },
        .{ joined ++ over, conflict },
        // And with a place of its own a trace gets there, also from a query that fails while it runs.
        .{ worker_part ++ "," ++ beside, uploaded },
        .{ prepare_part ++ "," ++ beside, uploaded },
        .{ "{" ++ one ++ count ++ beside, uploaded },
        .{ "{" ++ some ++ count ++ beside, uploaded },
        .{ "{\"sql\":\"SELECT 1 // (id - id) AS x FROM 's3://bkt/in.parquet'\"," ++ beside, uploaded },
        .{ "{" ++ one ++ "\"row_groups\":[[0,1]]," ++ count ++ beside, uploaded },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        try r.server.serveBytes("in.parquet", bytes);
        const before = try a.dupe(u8, r.server.object("in.parquet").?.etag);
        const got = try service.handle(t.io, a, released, case[0], &r.pool);
        errdefer std.debug.print("{s}\n", .{got});
        try t.expect(std.mem.indexOf(u8, got, case[1]) != null);
        const input = r.server.object("in.parquet").?;
        try t.expectEqualStrings(before, input.etag);
        try t.expectEqualSlices(u8, bytes, input.data orelse return error.TestUnexpectedResult);
        try t.expect(r.server.object("out.parquet") == null);
        const trace = r.server.object("trace.json");
        if (case[1].ptr != uploaded.ptr) {
            try t.expect(trace == null);
            continue;
        }
        try t.expect(trace.?.len > 0);
        try r.server.serveBytes("trace.json", "");
    }
}

test "a request writes the file that it names, or is refused and leaves that alone" {
    if (!zpq.profile.enabled) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var r: Replaced = undefined;
    try r.start(a);
    defer r.deinit();
    const released: std.process.Environ = .{ .block = .{ .slice = &r.env } };
    try r.server.serveBytes("in.parquet", try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/nullable_mix.parquet", a, .unlimited));
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const local = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/there.parquet", .{tmp.sub_path});

    const in = "\"inputs\":[\"s3://bkt/in.parquet\"]";
    const count = "\"aggregate\":\"count(*) AS n\"";
    const join = "\"join\":{\"kind\":\"inner\",\"fk\":\"id\",\"build\":{\"path\":\"s3://bkt/in.parquet\",\"key\":\"id\"}}";
    const prepare = "{\"operation\":\"prepare_aggregate\"," ++ in ++ "," ++ count;
    // What the preparation of an aligned join gives its worker.
    const prepared = try service.handle(t.io, a, released, prepare ++ ",\"plan_version\":1,\"workers\":1," ++ join ++ "}", &r.pool);
    errdefer std.debug.print("{s}\n", .{prepared});
    const selection = (try std.json.parseFromSliceLeaky(std.json.Value, a, prepared, .{})).object.get("selections").?.array.items[0].object;
    const aligned = try std.mem.concat(a, u8, &.{
        "{\"operation\":\"partial_aligned_join_aggregate\",\"plan_version\":1,\"partial\":{" ++ in ++ "," ++ count ++ "," ++ join ++ ",\"row_groups\":",
        try std.json.Stringify.valueAlloc(a, selection.get("row_groups").?, .{}),
        ",\"alignment\":",
        try std.json.Stringify.valueAlloc(a, selection.get("alignment").?, .{}),
        "}",
    });

    // Whether each answers as it stands, and which of the two files it writes. `over`: it answers with a `profile_url` too,
    // but writes nothing there.
    const Kind = struct { []const u8, struct { answers: bool = true, rows: bool = false, to_file: bool = false, trace: bool = false, over: bool = false } };
    const marker = "what was there before";
    for ([_]Kind{
        .{ "{\"operation\":\"capabilities\"", .{ .over = true } },
        .{ "{" ++ in, .{ .rows = true } },
        .{ "{" ++ in ++ ",\"select\":\"id\",\"filter\":\"id > 2\"", .{ .rows = true } },
        .{ "{" ++ in ++ ",\"row_groups\":[[0,1]]", .{ .rows = true } },
        .{ "{" ++ in ++ "," ++ join, .{ .answers = false } },
        .{ "{\"sql\":\"SELECT id FROM 's3://bkt/in.parquet'\"", .{ .trace = true } },
        .{ "{" ++ in ++ "," ++ count, .{ .to_file = true, .trace = true } },
        .{ "{" ++ in ++ ",\"group_by\":\"id\"", .{ .to_file = true, .trace = true } },
        .{ "{" ++ in ++ "," ++ count ++ ",\"group_by\":\"id\"", .{ .to_file = true, .trace = true } },
        .{ "{" ++ in ++ "," ++ count ++ ",\"row_groups\":[[0,1]]", .{ .to_file = true, .trace = true } },
        .{ "{" ++ in ++ ",\"plan_version\":1,\"plan\":{\"aggregate\":true,\"calls\":[{\"func\":\"sum\",\"arg\":{\"column\":\"id\"},\"where\":null,\"alias\":\"_a0\",\"default_name\":null}]}", .{ .trace = true } },
        .{ prepare ++ ",\"plan_version\":1", .{ .over = true } },
        .{ prepare ++ ",\"plan_version\":1,\"workers\":1," ++ join, .{ .over = true } },
        .{ "{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{" ++ in ++ "," ++ count ++ "}", .{ .trace = true } },
        .{ "{\"operation\":\"partial_join_aggregate\",\"plan_version\":1,\"partial\":{" ++ in ++ ",\"row_groups\":[[0,1]]," ++ count ++ "," ++ join ++ "}", .{ .trace = true } },
        .{ aligned, .{ .trace = true } },
        .{ worker_part, .{ .trace = true } },
        .{ prepare_part, .{ .trace = true } },
    }) |kind| {
        errdefer std.debug.print("{s}\n", .{kind[0]});
        const plain = try service.handle(t.io, a, released, try std.mem.concat(a, u8, &.{ kind[0], "}" }), &r.pool);
        errdefer std.debug.print("{s}\n", .{plain});
        // Rows have to have somewhere to go.
        try t.expectEqual(kind[1].answers and !kind[1].rows, !std.mem.startsWith(u8, plain, "{\"error\""));
        for ([_]struct { []const u8, []const u8, bool }{
            .{ "output_url", local, kind[1].rows or kind[1].to_file },
            .{ "output_url", "s3://bkt/there.parquet", kind[1].rows or kind[1].to_file },
            .{ "profile_url", "s3://bkt/there.parquet", kind[1].trace },
        }) |target| for ([_][]const u8{ "", ",\"max_result_bytes\":10" }) |small| for ([_]bool{ false, true }) |columns| {
            try tmp.dir.writeFile(t.io, .{ .sub_path = "there.parquet", .data = marker });
            try r.server.serveBytes("there.parquet", marker);
            const before = try a.dupe(u8, r.server.object("there.parquet").?.etag);
            const body = try std.fmt.allocPrint(a, "{s},\"{s}\":\"{s}\"{s}}}", .{ kind[0], target[0], target[1], small });
            const over = kind[1].over and target[0][0] == 'p';
            var taken: Taken = .{ .arena = a };
            const got = try service.handleWithColumns(t.io, a, released, body, &r.pool, null, if (columns) taken.columns() else null);
            errdefer std.debug.print("{s}\n{s}\n", .{ body, got });
            const answered = !std.mem.startsWith(u8, got, "{\"error\"");
            if (columns) try t.expect(!answered) else if (small.len == 0) try t.expectEqual(target[2] or over, answered);
            const wrote = answered and !over;
            const after = r.server.object("there.parquet").?;
            const kept = try tmp.dir.readFileAlloc(t.io, "there.parquet", a, .unlimited);
            const is_local = target[1].ptr == local.ptr;
            try t.expectEqual(!(wrote and is_local), std.mem.eql(u8, marker, kept));
            try t.expectEqual(!(wrote and !is_local), std.mem.eql(u8, before, after.etag));
        };
    }
}

test "an answer is never longer with its profile than the request allows" {
    if (!zpq.profile.enabled) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var r: Replaced = undefined;
    try r.start(a);
    defer r.deinit();
    const released: std.process.Environ = .{ .block = .{ .slice = &r.env } };
    try r.server.serveBytes("in.parquet", try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/nullable_mix.parquet", a, .unlimited));

    const in = "{\"inputs\":[\"s3://bkt/in.parquet\"],";
    for ([_]struct { []const u8, ?[]const u8 }{
        .{ in ++ "\"aggregate\":\"count(*) AS n\",\"group_by\":\"id\",\"profile\":true", null },
        .{ in ++ "\"aggregate\":\"count(*) AS n\",\"profile_url\":\"s3://bkt/trace.json\"", "trace.json" },
        .{ in ++ "\"output_url\":\"s3://bkt/out.parquet\",\"profile\":true", "out.parquet" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        // The whole profile, only that there is one, the bare answer, and no answer.
        var seen: [4]u32 = @splat(0);
        var cap: usize = 200;
        while (cap <= 6000) : (cap += if (cap < 2000) 20 else 200) {
            if (case[1]) |name| try r.server.serveBytes(name, "before");
            const body = try std.fmt.allocPrint(a, "{s},\"max_result_bytes\":{d}}}", .{ case[0], cap });
            const got = try service.handle(t.io, a, released, body, &r.pool);
            errdefer std.debug.print("{d}: {s}\n", .{ cap, got });
            const answer = (try std.json.parseFromSliceLeaky(std.json.Value, a, got, .{})).object;
            const answered = answer.get("error") == null;
            if (answered) try t.expect(got.len <= cap) else try t.expectEqualStrings("result_too_large", answer.get("error").?.string);
            const which: usize = if (!answered) 3 else if (answer.get("profile") != null) 0 else if (answer.get("profile_omitted") != null) 1 else 2;
            seen[which] += 1;
            const name = case[1] orelse continue;
            const replaced = r.server.object(name).?.len != "before".len;
            try t.expectEqual(if (std.mem.eql(u8, name, "trace.json")) answer.get("profile_trace") != null else answered, replaced);
        }
        errdefer std.debug.print("{any}\n", .{seen});
        for (seen) |n| try t.expect(n > 0);
    }
}

test "with an endpoint of one's own, no other Azure address of a file is written either" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var fake: zpq.io.fake_azure.FakeAzure = undefined;
    try fake.start(a);
    defer fake.deinit();
    fake.path_prefix = "/testacct";
    const bytes = try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/nullable_mix.parquet", a, .unlimited);
    const endpoint = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}/testacct", .{fake.port}, 0);
    const unnamed = [_:null]?[*:0]const u8{ endpoint, "AZURE_STORAGE_ANONYMOUS=1" };
    const misnamed = [_:null]?[*:0]const u8{ endpoint, "AZURE_STORAGE_ANONYMOUS=1", "AZURE_STORAGE_ACCOUNT=another" };
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();

    const short = "az://ctr/in.parquet";
    const web = "https://testacct.blob.core.windows.net/ctr/in.parquet";
    const local = "ci/fixtures/parquet/nullable_mix.parquet";
    const traced = "{\"error\":\"bad_request\",\"reason\":\"ProfileUrlConflict\",\"field\":\"profile_url\"}";
    const written = "{\"error\":\"engine\",\"reason\":\"InputOutputSame\"";
    // Without a variable that names an account, and with one that names another.
    for ([_][:null]const ?[*:0]const u8{ &unnamed, &misnamed }) |lines| for ([_][2][]const u8{ .{ short, web }, .{ web, short } }) |pair| for ([_][]const u8{ "", ",\"row_groups\":[[0,1]]" }) |sliced| {
        for ([_]struct { []const u8, []const u8 }{
            .{ try std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}\"]{s},\"aggregate\":\"count(*)\",\"profile_url\":\"{s}\"}}", .{ pair[0], sliced, pair[1] }), traced },
            .{ try std.fmt.allocPrint(a, "{{\"inputs\":[\"" ++ local ++ "\"]{s},\"output_url\":\"{s}\",\"profile_url\":\"{s}\"}}", .{ sliced, pair[0], pair[1] }), traced },
            .{ try std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}\"]{s},\"output_url\":\"{s}\"}}", .{ pair[0], sliced, pair[1] }), written },
        }) |case| {
            errdefer std.debug.print("{s}\n", .{case[0]});
            try fake.putBlob("ctr", "in.parquet", bytes, null);
            try t.expectStringStartsWith(try service.handle(t.io, a, .{ .block = .{ .slice = lines } }, case[0], &pool), case[1]);
            try t.expectEqualSlices(u8, bytes, (try fake.getBlobCopy(a, "ctr", "in.parquet")).?);
        }
    };
}

test "scan_all strips carried Parquet metadata claims on service write requests" {
    const schema = zpq.core.schema;
    const thrift = zpq.core.thrift;
    const page_index = zpq.core.writer.page_index;
    const bloom = zpq.core.parquet.bloom;
    const fastpath = zpq.core.writer.fastpath;
    const encoder = zpq.core.writer.encoder;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);

    // Build an out2a-style UTF8 file with deprecated signed min/max, page-header stats, CI/OI, and carried Bloom.
    const vals = [_][]const u8{ "a", "\xc3\xa9" };
    var body: std.ArrayList(u8) = .empty;
    for (vals) |v| {
        var lb: [4]u8 = undefined;
        std.mem.writeInt(u32, &lb, @intCast(v.len), .little);
        try body.appendSlice(a, &lb);
        try body.appendSlice(a, v);
    }
    const bad_st: schema.Statistics = .{ .min = "\xc3\xa9", .max = "a", .null_count = 0, .distinct_count = 2 };
    var hw = thrift.Writer.init(a);
    hw.writeStructBegin();
    try hw.writeFieldI32(1, @backingInt(schema.PageType.DATA_PAGE));
    try hw.writeFieldI32(2, @intCast(body.items.len));
    try hw.writeFieldI32(3, @intCast(body.items.len));
    try hw.writeFieldBegin(.Struct, 5);
    hw.writeStructBegin();
    try hw.writeFieldI32(1, 2);
    try hw.writeFieldI32(2, @backingInt(schema.Encoding.PLAIN));
    try hw.writeFieldI32(3, @backingInt(schema.Encoding.RLE));
    try hw.writeFieldI32(4, @backingInt(schema.Encoding.RLE));
    try hw.writeFieldBegin(.Struct, 5);
    try bad_st.write(&hw);
    try hw.writeStructEnd();
    try hw.writeStructEnd();
    const page = try std.mem.concat(a, u8, &.{ hw.bytes(), body.items });

    const root: schema.SchemaElement = .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 1, .scale = null, .precision = null, .field_id = null };
    const s_elem: schema.SchemaElement = .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "s", .num_children = null, .scale = null, .precision = null, .field_id = null, .logical_type = .{ .STRING = .{} }, .converted_type = .UTF8 };
    const pgs = [_]encoder.PageInfo{.{ .offset = 0, .size = @intCast(page.len), .first_row = 0, .rows = 2, .null_count = 0, .min = "a", .max = "a" }};
    var ci_w = thrift.Writer.init(a);
    try (try page_index.columnIndex(a, &pgs, &s_elem)).?.write(&ci_w);
    var oi_w = thrift.Writer.init(a);
    try (try page_index.offsetIndex(a, &pgs, 4)).write(&oi_w);
    var bf_b = try bloom.Builder.init(a, 2, 0.01);
    defer bf_b.deinit(a);
    bf_b.insert(bloom.hashBytes("a"));
    bf_b.insert(bloom.hashBytes("\xc3\xa9"));
    const bf_bytes = try bf_b.serialize(a);

    var buf: std.ArrayList(u8) = .empty;
    try buf.appendSlice(a, "PAR1");
    try buf.appendSlice(a, page);
    const ci_off: i64 = @intCast(buf.items.len);
    try buf.appendSlice(a, ci_w.bytes());
    const oi_off: i64 = @intCast(buf.items.len);
    try buf.appendSlice(a, oi_w.bytes());
    const bf_off: i64 = @intCast(buf.items.len);
    try buf.appendSlice(a, bf_bytes);
    var path_list: schema.StringList = .empty;
    try path_list.append(a, "s");
    var encs: schema.EncodingList = .empty;
    try encs.append(a, .PLAIN);
    var cols: std.ArrayList(schema.ColumnChunk) = .empty;
    try cols.append(a, .{
        .file_path = null,
        .file_offset = 4,
        .column_index_offset = ci_off,
        .column_index_length = @intCast(ci_w.bytes().len),
        .offset_index_offset = oi_off,
        .offset_index_length = @intCast(oi_w.bytes().len),
        .meta_data = .{
            .type = .BYTE_ARRAY,
            .encodings = encs,
            .path_in_schema = path_list,
            .codec = .UNCOMPRESSED,
            .num_values = 2,
            .total_uncompressed_size = @intCast(page.len),
            .total_compressed_size = @intCast(page.len),
            .data_page_offset = 4,
            .index_page_offset = null,
            .dictionary_page_offset = null,
            .statistics = bad_st,
            .bloom_filter_offset = bf_off,
            .bloom_filter_length = @intCast(bf_bytes.len),
        },
    });
    var rgs: std.ArrayList(schema.RowGroup) = .empty;
    try rgs.append(a, .{ .columns = cols, .total_byte_size = @intCast(page.len), .num_rows = 2 });
    var elems: std.ArrayList(schema.SchemaElement) = .empty;
    try elems.appendSlice(a, &.{ root, s_elem });
    var co: std.ArrayList(i16) = .empty;
    try co.append(a, schema.COLUMN_ORDER_TYPE_DEFINED);
    const fmd: schema.FileMetaData = .{ .version = 1, .schema = elems, .num_rows = 2, .created_by = "parquet-cpp-arrow version 26.0.0", .row_groups = rgs, .column_orders = co };
    var fw = thrift.Writer.init(a);
    try fmd.write(&fw);
    try buf.appendSlice(a, fw.bytes());
    var len_le: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_le, @intCast(fw.bytes().len), .little);
    try buf.appendSlice(a, &len_le);
    try buf.appendSlice(a, "PAR1");
    try tmp.dir.writeFile(t.io, .{ .sub_path = "damaged.parquet", .data = buf.items });
    const in_path = try std.fmt.allocPrint(a, "{s}/damaged.parquet", .{dir});

    {
        const out_name = "repaired.parquet";
        const out_path = try std.fmt.allocPrint(a, "{s}/{s}", .{ dir, out_name });
        const req = try std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}\"],\"scan_all\":true,\"output_url\":\"{s}\"}}", .{ in_path, out_path });
        const resp = try said(a, &pool, req);
        try t.expect(resp.get("ok").?.bool);
        const out_bytes = try tmp.dir.readFileAlloc(t.io, out_name, a, .unlimited);
        var meta = try zpq.core.parquet.metadata.open(a, out_bytes);
        defer meta.deinit(a);
        if (meta.column_orders) |orders| for (orders.items) |ord| try t.expect(ord != 0);
        const ch = meta.row_groups.items[0].columns.items[0];
        const cm = ch.meta_data.?;
        try t.expect(cm.statistics == null);
        try t.expect(ch.column_index_offset == null);
        try t.expect(cm.bloom_filter_offset == null);
        const range = fastpath.chunkRange(&cm, out_bytes.len).?;
        const cb = out_bytes[range.start..][0..range.len];
        var pos: usize = 0;
        while (pos < cb.len) {
            var pr = thrift.Reader.init(cb[pos..]);
            const h = try schema.PageHeader.read(&pr);
            const csz: usize = @intCast(h.compressed_page_size);
            if (h.type == .DATA_PAGE or h.type == .DATA_PAGE_V2) {
                const want_id: i16 = if (h.type == .DATA_PAGE) 5 else 8;
                var hr = thrift.Reader.init(cb[pos..][0..pr.pos]);
                hr.readStructBegin();
                while (true) {
                    const fld = try hr.readFieldBegin();
                    if (fld.type == .Stop) break;
                    if (fld.id == want_id and fld.type == .Struct) {
                        const saved = hr.last_field_id;
                        hr.last_field_id = 0;
                        hr.readStructBegin();
                        while (true) {
                            const inner = try hr.readFieldBegin();
                            if (inner.type == .Stop) break;
                            try t.expect(inner.id != want_id);
                            try hr.skip(inner.type);
                        }
                        hr.last_field_id = saved;
                    } else try hr.skip(fld.type);
                }
            }
            pos += pr.pos + csz;
        }
        const check_sql = try std.fmt.allocPrint(a, "{{\"sql\":\"SELECT count(*) AS n FROM '{s}' WHERE s = 'é'\"}}", .{out_path});
        const got = try ask(a, &pool, check_sql);
        try t.expect(std.mem.indexOf(u8, got, "{\\\"n\\\":1}") != null);
    }
}

test "service reports helpful Azure and gs:// error messages with typed address and SAS redacted" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const empty_env: std.process.Environ = .empty;
    const local = "ci/fixtures/parquet/nullable_mix.parquet";
    const secret = "SERVICE_SAS_SECRET_42";

    // 1. Missing Azure account on az:// (aggregate, SQL, output_url, and SAS-bearing URL).
    for ([_]struct { body: []const u8, reason: []const u8, addr: []const u8 }{
        .{ .body = "{\"inputs\":[\"az://my-container/file.parquet\"],\"aggregate\":\"count(*)\"}", .reason = "BadS3Url", .addr = "az://my-container/file.parquet" },
        .{ .body = "{\"sql\":\"SELECT * FROM 'az://my-container/file.parquet'\"}", .reason = "BadS3Url", .addr = "az://my-container/file.parquet" },
        .{ .body = "{\"inputs\":[\"" ++ local ++ "\"],\"output_url\":\"az://my-container/out.parquet\"}", .reason = "BadOutputUrl", .addr = "az://my-container/out.parquet" },
        .{ .body = "{\"inputs\":[\"az://my-container/file.parquet?sv=2022-11-02&sig=" ++ secret ++ "\"],\"aggregate\":\"count(*)\"}", .reason = "BadS3Url", .addr = "az://my-container/file.parquet" },
    }) |case| {
        const resp = try service.handle(t.io, a, empty_env, case.body, &pool);
        errdefer std.debug.print("az bad url resp: {s}\n", .{resp});
        const obj = (try std.json.parseFromSliceLeaky(std.json.Value, a, resp, .{})).object;
        try t.expectEqualStrings(case.reason, obj.get("reason").?.string);
        const msg = obj.get("message").?.string;
        try t.expect(std.mem.indexOf(u8, msg, "invalid Azure URL '") != null);
        try t.expect(std.mem.indexOf(u8, msg, case.addr) != null);
        try t.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_ACCOUNT") != null);
        try t.expect(std.mem.indexOf(u8, resp, secret) == null);
    }

    // 2. Missing Azure credentials on abfss:// via loopback FakeAzure + unreachable loopback IMDS (no live network).
    {
        var fake: zpq.io.fake_azure.FakeAzure = undefined;
        try fake.start(a);
        defer fake.deinit();
        fake.path_prefix = "/acct";
        const endpoint = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}/acct", .{fake.port}, 0);
        const imds_down: [:0]const u8 = "AZURE_IMDS_ENDPOINT=http://127.0.0.1:1/imds";
        const lines = [_:null]?[*:0]const u8{ endpoint, imds_down };
        const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
        const resp = try service.handle(t.io, a, env, "{\"inputs\":[\"abfss://c@acct.dfs.core.windows.net/file.parquet\"],\"aggregate\":\"count(*)\"}", &pool);
        errdefer std.debug.print("abfss no creds resp: {s}\n", .{resp});
        const obj = (try std.json.parseFromSliceLeaky(std.json.Value, a, resp, .{})).object;
        try t.expectEqualStrings("NoCredentials", obj.get("reason").?.string);
        try t.expect(obj.get("s3") == null);
        const msg = obj.get("message").?.string;
        try t.expect(std.mem.indexOf(u8, msg, "Azure credentials are missing for abfss://c@acct.dfs.core.windows.net/file.parquet;") != null);
        try t.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_KEY") != null);
        try t.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_ANONYMOUS=1") != null);
        try t.expect(std.mem.indexOf(u8, msg, "failed after the request was sent") == null);
        try t.expect(std.mem.indexOf(u8, msg, "az://c/file.parquet") == null);
    }

    // 3. Azure DnsFailed on a nonexistent RFC 2606 .invalid endpoint (no live account).
    {
        const lines = [_:null]?[*:0]const u8{
            "AZURE_STORAGE_ACCOUNT=nonexistent",
            "AZURE_STORAGE_ENDPOINT=http://nonexistent.invalid",
            "AZURE_STORAGE_ANONYMOUS=1",
        };
        const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
        const resp = try service.handle(t.io, a, env, "{\"inputs\":[\"az://my-container/file.parquet\"],\"aggregate\":\"count(*)\"}", &pool);
        errdefer std.debug.print("az dns resp: {s}\n", .{resp});
        const obj = (try std.json.parseFromSliceLeaky(std.json.Value, a, resp, .{})).object;
        try t.expectEqualStrings("DnsFailed", obj.get("reason").?.string);
        const msg = obj.get("message").?.string;
        try t.expect(std.mem.indexOf(u8, msg, "could not resolve the Azure storage host for az://my-container/file.parquet (DnsFailed)") != null);
        try t.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_ACCOUNT") != null);
        try t.expect(std.mem.indexOf(u8, msg, "AZURE_STORAGE_ENDPOINT") != null);
    }

    // 4. gs:// URLs (aggregate, SQL, glob, and output_url).
    for ([_]struct { body: []const u8, addr: []const u8 }{
        .{ .body = "{\"inputs\":[\"gs://my-bucket/file.parquet\"],\"aggregate\":\"count(*)\"}", .addr = "gs://my-bucket/file.parquet" },
        .{ .body = "{\"sql\":\"SELECT * FROM 'gs://my-bucket/file.parquet'\"}", .addr = "gs://my-bucket/file.parquet" },
        .{ .body = "{\"inputs\":[\"gs://my-bucket/*.parquet\"],\"aggregate\":\"count(*)\"}", .addr = "gs://my-bucket/*.parquet" },
        .{ .body = "{\"inputs\":[\"" ++ local ++ "\"],\"output_url\":\"gs://my-bucket/out.parquet\"}", .addr = "gs://my-bucket/out.parquet" },
    }) |case| {
        const resp = try service.handle(t.io, a, empty_env, case.body, &pool);
        errdefer std.debug.print("gs resp: {s}\n", .{resp});
        const obj = (try std.json.parseFromSliceLeaky(std.json.Value, a, resp, .{})).object;
        const msg = obj.get("message").?.string;
        try t.expect(std.mem.indexOf(u8, msg, "gs:// URLs are not supported directly (") != null);
        try t.expect(std.mem.indexOf(u8, msg, case.addr) != null);
        try t.expect(std.mem.indexOf(u8, msg, "S3_ENDPOINT_URL=https://storage.googleapis.com") != null);
        try t.expect(std.mem.indexOf(u8, msg, "S3_REGION=auto") != null);
        try t.expect(std.mem.indexOf(u8, msg, "S3_ACCESS_KEY_ID / S3_SECRET_ACCESS_KEY") != null);
    }
}

test "row_groups matches saved answers across aggregates, writes, Arrow, duplicates, and S3" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    const full = "ci/fixtures/parquet/full_match.parquet";
    const full_in = "{\"inputs\":[\"" ++ full ++ "\"],";
    const dup_in = "{\"inputs\":[\"" ++ full ++ "\",\"" ++ full ++ "\"],";
    const agg = "\"aggregate\":\"count(*) AS c, count(n) AS cn, sum(n) AS sn, min(n) AS mn, max(n) AS xn\"";

    // Top-level row_groups includes profile metadata when requested.
    {
        const resp = try service.handle(t.io, a, .empty, full_in ++ "\"row_groups\":[[0,2]]," ++ agg ++ ",\"profile\":true}", &pool);
        const obj = (try std.json.parseFromSliceLeaky(std.json.Value, a, resp, .{ .parse_numbers = false })).object;
        try t.expect(obj.get("ok").?.bool);
        try t.expect(obj.get("profile") != null);
    }

    // Scalar and grouped aggregate answers (values and counters) at 1 and 3 workers.
    for ([_]struct {
        body: []const u8,
        files_in: []const u8,
        rows_in: []const u8,
        rows_scanned: []const u8,
        rows_matched: []const u8,
        row_groups_in: []const u8,
        bytes_in: []const u8,
        agg: []const u8,
    }{
        .{ .body = full_in ++ "\"row_groups\":[[0,8]]," ++ agg ++ "}", .files_in = "1", .rows_in = "1600", .rows_scanned = "1600", .rows_matched = "1600", .row_groups_in = "8", .bytes_in = "43092", .agg = "{\"c\":1600,\"cn\":1280,\"sn\":3502800,\"mn\":3,\"xn\":4797}" },
        .{ .body = full_in ++ "\"row_groups\":[[0,3]]," ++ agg ++ "}", .files_in = "1", .rows_in = "600", .rows_scanned = "600", .rows_matched = "600", .row_groups_in = "3", .bytes_in = "43092", .agg = "{\"c\":600,\"cn\":320,\"sn\":288000,\"mn\":3,\"xn\":1797}" },
        .{ .body = full_in ++ "\"row_groups\":[[3,7]]," ++ agg ++ ",\"parallelism\":3}", .files_in = "1", .rows_in = "800", .rows_scanned = "800", .rows_matched = "800", .row_groups_in = "4", .bytes_in = "43092", .agg = "{\"c\":800,\"cn\":760,\"sn\":2315100,\"mn\":1803,\"xn\":4197}" },
        .{ .body = full_in ++ "\"row_groups\":[[3,3]]," ++ agg ++ "}", .files_in = "1", .rows_in = "0", .rows_scanned = "0", .rows_matched = "0", .row_groups_in = "0", .bytes_in = "43092", .agg = "{\"c\":0,\"cn\":0,\"sn\":null,\"mn\":null,\"xn\":null}" },
        .{ .body = full_in ++ "\"row_groups\":[[8,8]]," ++ agg ++ "}", .files_in = "1", .rows_in = "0", .rows_scanned = "0", .rows_matched = "0", .row_groups_in = "0", .bytes_in = "43092", .agg = "{\"c\":0,\"cn\":0,\"sn\":null,\"mn\":null,\"xn\":null}" },
        .{ .body = full_in ++ "\"row_groups\":[[1,3,4]]," ++ agg ++ ",\"filter\":\"n > 100\"}", .files_in = "1", .rows_in = "800", .rows_scanned = "800", .rows_matched = "720", .row_groups_in = "4", .bytes_in = "43092", .agg = "{\"c\":720,\"cn\":720,\"sn\":1775400,\"mn\":1203,\"xn\":3597}" },
        .{ .body = full_in ++ "\"row_groups\":[[0,4]]," ++ agg ++ ",\"trust_stats\":true}", .files_in = "1", .rows_in = "800", .rows_scanned = "800", .rows_matched = "800", .row_groups_in = "4", .bytes_in = "43092", .agg = "{\"c\":800,\"cn\":480,\"sn\":624000,\"mn\":3,\"xn\":2397}" },
        .{ .body = full_in ++ "\"row_groups\":[[0,4]]," ++ agg ++ ",\"scan_all\":true,\"filter\":\"n > 100\"}", .files_in = "1", .rows_in = "800", .rows_scanned = "800", .rows_matched = "453", .row_groups_in = "4", .bytes_in = "43092", .agg = "{\"c\":453,\"cn\":453,\"sn\":622632,\"mn\":102,\"xn\":2397}" },
        .{ .body = full_in ++ "\"row_groups\":null," ++ agg ++ "}", .files_in = "1", .rows_in = "1600", .rows_scanned = "1600", .rows_matched = "1600", .row_groups_in = "8", .bytes_in = "43092", .agg = "{\"c\":1600,\"cn\":1280,\"sn\":3502800,\"mn\":3,\"xn\":4797}" },
        .{ .body = full_in ++ "\"row_groups\":[null]," ++ agg ++ "}", .files_in = "1", .rows_in = "1600", .rows_scanned = "1600", .rows_matched = "1600", .row_groups_in = "8", .bytes_in = "43092", .agg = "{\"c\":1600,\"cn\":1280,\"sn\":3502800,\"mn\":3,\"xn\":4797}" },
        .{ .body = full_in ++ "\"row_groups\":[[0,3]],\"group_by\":\"b\",\"aggregate\":\"count(*) AS c, sum(n) AS sn\"}", .files_in = "1", .rows_in = "600", .rows_scanned = "600", .rows_matched = "600", .row_groups_in = "3", .bytes_in = "43092", .agg = "[{\"b\":0,\"c\":100,\"sn\":12000},{\"b\":1,\"c\":100,\"sn\":36000},{\"b\":2,\"c\":100,\"sn\":null},{\"b\":3,\"c\":100,\"sn\":null},{\"b\":4,\"c\":100,\"sn\":108000},{\"b\":5,\"c\":100,\"sn\":132000}]" },
        .{ .body = full_in ++ "\"row_groups\":[[3,3]],\"group_by\":\"b\",\"aggregate\":\"count(*) AS c, sum(n) AS sn\"}", .files_in = "1", .rows_in = "0", .rows_scanned = "0", .rows_matched = "0", .row_groups_in = "0", .bytes_in = "43092", .agg = "[]" },
        .{ .body = dup_in ++ "\"row_groups\":[[0,2],[5,8]]," ++ agg ++ "}", .files_in = "2", .rows_in = "1000", .rows_scanned = "1000", .rows_matched = "1000", .row_groups_in = "5", .bytes_in = "86184", .agg = "{\"c\":1000,\"cn\":760,\"sn\":2387100,\"mn\":3,\"xn\":4797}" },
        .{ .body = dup_in ++ "\"row_groups\":[[0,3],[2,5]]," ++ agg ++ ",\"parallelism\":3}", .files_in = "2", .rows_in = "1200", .rows_scanned = "1200", .rows_matched = "1200", .row_groups_in = "6", .bytes_in = "86184", .agg = "{\"c\":1200,\"cn\":840,\"sn\":1403700,\"mn\":3,\"xn\":2997}" },
        .{ .body = dup_in ++ "\"row_groups\":[null,[0,1]]," ++ agg ++ "}", .files_in = "2", .rows_in = "1800", .rows_scanned = "1800", .rows_matched = "1800", .row_groups_in = "9", .bytes_in = "86184", .agg = "{\"c\":1800,\"cn\":1440,\"sn\":3550800,\"mn\":3,\"xn\":4797}" },
    }) |case| {
        errdefer std.debug.print("agg body: {s}\n", .{case.body});
        const new = try said(a, &pool, case.body);
        for ([_][2][]const u8{
            .{ "ok", "true" },
            .{ "files_in", case.files_in },
            .{ "rows_in", case.rows_in },
            .{ "rows_scanned", case.rows_scanned },
            .{ "rows_matched", case.rows_matched },
            .{ "row_groups_in", case.row_groups_in },
            .{ "row_groups_pruned", "0" },
            .{ "bytes_in", case.bytes_in },
        }) |pair| try t.expectEqualStrings(pair[1], try json(a, new.get(pair[0])));
        if (new.get("agg")) |rows| if (rows == .array)
            std.mem.sort(std.json.Value, rows.array.items, a, byText);
        try t.expectEqualStrings(case.agg, try json(a, new.get("agg")));
    }

    // Union of disjoint slices (whole-group and fractional) equals the whole file.
    const whole_agg = (try said(a, &pool, full_in ++ agg ++ "}")).get("agg").?.object;
    for ([_][]const []const u8{
        &.{ "[0,2]", "[2,5]", "[5,8]" },
        &.{ "[0,1,3]", "[1,2,3]", "[2,3,3]" },
    }) |slices| {
        var total_c: i64 = 0;
        var total_cn: i64 = 0;
        var total_sn: i64 = 0;
        for (slices) |slice| {
            const body = try std.fmt.allocPrint(a, "{s}\"row_groups\":[{s}],{s}}}", .{ full_in, slice, agg });
            const got = (try said(a, &pool, body)).get("agg").?.object;
            total_c += try std.fmt.parseInt(i64, got.get("c").?.number_string, 10);
            total_cn += try std.fmt.parseInt(i64, got.get("cn").?.number_string, 10);
            if (got.get("sn").? == .number_string) total_sn += try std.fmt.parseInt(i64, got.get("sn").?.number_string, 10);
        }
        try t.expectEqual(try std.fmt.parseInt(i64, whole_agg.get("c").?.number_string, 10), total_c);
        try t.expectEqual(try std.fmt.parseInt(i64, whole_agg.get("cn").?.number_string, 10), total_cn);
        try t.expectEqual(try std.fmt.parseInt(i64, whole_agg.get("sn").?.number_string, 10), total_sn);
    }

    // Write checks (plain copy, filtered, columns, select, empty slice, duplicate input) against saved read-back digests.
    for ([_]struct {
        spec: []const u8,
        files_in: []const u8,
        rows_in: []const u8,
        rows_matched: []const u8,
        row_groups_in: []const u8,
        bytes_in: []const u8,
        ndjson_len: usize,
        ndjson_sha256: []const u8,
    }{
        .{ .spec = "\"row_groups\":[[0,3]]", .files_in = "1", .rows_in = "600", .rows_matched = "600", .row_groups_in = "3", .bytes_in = "43092", .ndjson_len = 47676, .ndjson_sha256 = "fa9e83ea9fc446810f41334ce67f03d2a0803f0996d1960bc22fef45e21a6380" },
        .{ .spec = "\"row_groups\":[[1,4]],\"filter\":\"n > 100\"", .files_in = "1", .rows_in = "600", .rows_matched = "320", .row_groups_in = "3", .bytes_in = "43092", .ndjson_len = 25648, .ndjson_sha256 = "8a21b2cb4c8126ea534d435fd8edfdc37307424a42f1f78acc10326b81b02be0" },
        .{ .spec = "\"row_groups\":[[2,6]],\"columns\":[\"n\",\"b\"]", .files_in = "1", .rows_in = "800", .rows_matched = "800", .row_groups_in = "4", .bytes_in = "43092", .ndjson_len = 13800, .ndjson_sha256 = "84c5d372abeb4bcfda803ac06a3ec5427f8fb32cdc2d3d1d3f7cd9732a8b44c1" },
        .{ .spec = "\"row_groups\":[[0,2]],\"select\":\"n, n + 1 AS m\"", .files_in = "1", .rows_in = "400", .rows_matched = "400", .row_groups_in = "2", .bytes_in = "43092", .ndjson_len = 7622, .ndjson_sha256 = "75dc093246ca7b11d51caa4625b6ddbe3b0e5e43d88c078e74e637f1ccdd1cbb" },
        .{ .spec = "\"row_groups\":[[3,3]]", .files_in = "1", .rows_in = "0", .rows_matched = "0", .row_groups_in = "0", .bytes_in = "43092", .ndjson_len = 0, .ndjson_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" },
        .{ .spec = "\"row_groups\":[[0,2],[6,8]]", .files_in = "2", .rows_in = "800", .rows_matched = "800", .row_groups_in = "4", .bytes_in = "86184", .ndjson_len = 64905, .ndjson_sha256 = "28b1f9a94d114beec01c733236655b2caf4ff1bcd5c458d13378af439749f7c5" },
    }, 0..) |case, idx| {
        const prefix = if (idx == 5) dup_in else full_in;
        const out_path = try std.fs.path.join(a, &.{ dir, try std.fmt.allocPrint(a, "rg-{d}.parquet", .{idx}) });
        const body = try std.fmt.allocPrint(a, "{s}{s},\"output_url\":\"{s}\"}}", .{ prefix, case.spec, out_path });
        const rep = try said(a, &pool, body);
        const read_back = try said(a, &pool, try std.fmt.allocPrint(a, "{{\"sql\":\"SELECT * FROM '{s}'\"}}", .{out_path}));
        errdefer std.debug.print("write spec: {s}\n", .{case.spec});
        for ([_][2][]const u8{
            .{ "ok", "true" },
            .{ "files_in", case.files_in },
            .{ "rows_in", case.rows_in },
            .{ "rows_matched", case.rows_matched },
            .{ "row_groups_in", case.row_groups_in },
            .{ "bytes_in", case.bytes_in },
        }) |pair| try t.expectEqualStrings(pair[1], try json(a, rep.get(pair[0])));
        try t.expect(rep.contains("row_groups_kept"));
        const scanned = try std.fmt.parseInt(u64, rep.get("rows_scanned").?.number_string, 10);
        const matched = try std.fmt.parseInt(u64, rep.get("rows_matched").?.number_string, 10);
        const total = try std.fmt.parseInt(u64, rep.get("rows_in").?.number_string, 10);
        try t.expect(matched <= scanned and scanned <= total);
        const ndjson_str = read_back.get("ndjson").?.string;
        try t.expectEqual(case.ndjson_len, ndjson_str.len);
        var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(ndjson_str, &digest, .{});
        try t.expectEqualStrings(case.ndjson_sha256, try std.fmt.allocPrint(a, "{x}", .{digest}));
    }

    // Written union check: concatenate [0,2], [2,5], [5,8] row counts via a 0-RG output file test too.
    const empty_out = try std.fs.path.join(a, &.{ dir, "rg-empty.parquet" });
    _ = try said(a, &pool, try std.fmt.allocPrint(a, "{s}\"row_groups\":[[3,3]],\"output_url\":\"{s}\"}}", .{ full_in, empty_out }));
    var slice_paths: [3][]const u8 = undefined;
    for ([_][]const u8{ "[0,2]", "[2,5]", "[5,8]" }, &slice_paths, 0..) |slice, *sp, i| {
        sp.* = try std.fs.path.join(a, &.{ dir, try std.fmt.allocPrint(a, "rg-part-{d}.parquet", .{i}) });
        const body = try std.fmt.allocPrint(a, "{s}\"row_groups\":[{s}],\"output_url\":\"{s}\"}}", .{ full_in, slice, sp.* });
        _ = try said(a, &pool, body);
    }
    const union_sql = try std.fmt.allocPrint(a, "{{\"sql\":\"SELECT count(*) AS c, sum(n) AS sn FROM '{s}/rg-part-*.parquet'\"}}", .{dir});
    const union_got = (try std.json.parseFromSliceLeaky(std.json.Value, a, try ask(a, &pool, union_sql), .{ .parse_numbers = false })).object;
    const union_row = (try std.json.parseFromSliceLeaky(std.json.Value, a, union_got.get("ndjson").?.string, .{ .parse_numbers = false })).object;
    try t.expectEqualStrings(whole_agg.get("c").?.number_string, union_row.get("c").?.number_string);
    try t.expectEqualStrings(whole_agg.get("sn").?.number_string, union_row.get("sn").?.number_string);

    // Arrow columnar checks (row scan, grouped aggregate, empty slice), plus union of slices.
    for ([_]struct { body: []const u8, rows: usize, names: []const u8 }{
        .{ .body = full_in ++ "\"row_groups\":[[0,3]],\"columns\":[\"n\",\"b\"],\"filter\":\"n > 100\"}", .rows = 293, .names = "b n" },
        .{ .body = full_in ++ "\"row_groups\":[[1,4]],\"group_by\":\"b\",\"aggregate\":\"count(*) AS c\"}", .rows = 6, .names = "b c" },
        .{ .body = full_in ++ "\"row_groups\":[[3,3]],\"columns\":[\"n\"]}", .rows = 0, .names = "n" },
        .{ .body = dup_in ++ "\"row_groups\":[[0,2],[5,8]],\"columns\":[\"n\"]}", .rows = 1000, .names = "n" },
    }) |case| {
        errdefer std.debug.print("arrow body: {s}\n", .{case.body});
        var new_taken: Taken = .{ .arena = a };
        try t.expectEqualStrings("{}", try service.handleWithColumns(t.io, a, .empty, case.body, &pool, null, new_taken.columns()));
        try t.expectEqual(case.rows, new_taken.rows);
        try t.expectEqualStrings(case.names, new_taken.names);
    }
    var arrow_union: usize = 0;
    for ([_][]const u8{ "[0,2]", "[2,5]", "[5,8]" }) |slice| {
        var taken: Taken = .{ .arena = a };
        const body = try std.fmt.allocPrint(a, "{s}\"row_groups\":[{s}],\"columns\":[\"n\"]}}", .{ full_in, slice });
        try t.expectEqualStrings("{}", try service.handleWithColumns(t.io, a, .empty, body, &pool, null, taken.columns()));
        arrow_union += taken.rows;
    }
    try t.expectEqual(@as(usize, 1600), arrow_union);

    // Out-of-range row_groups (including 0-RG file and second input) report RowGroupOutOfRange naming input.
    for ([_]struct { body: []const u8, input: []const u8 }{
        .{ .body = full_in ++ "\"row_groups\":[[6,9]]," ++ agg ++ "}", .input = full },
        .{ .body = full_in ++ "\"row_groups\":[[9,9]]," ++ agg ++ "}", .input = full },
        .{ .body = try std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}\"],\"row_groups\":[[0,1]],{s}}}", .{ empty_out, agg }), .input = empty_out },
        .{ .body = dup_in ++ "\"row_groups\":[[0,2],[0,9]]," ++ agg ++ "}", .input = full },
    }) |case| {
        const new = try said(a, &pool, case.body);
        try t.expectEqualStrings("RowGroupOutOfRange", new.get("reason").?.string);
        try t.expectEqualStrings(case.input, new.get("input").?.string);
    }

    // Local glob beside row_groups is opened literally (not expanded), matching 0.6.4.
    const local_glob = try std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}/rg-part-*.parquet\"],\"row_groups\":[[0,1]],{s}}}", .{ dir, agg });
    const new_glob = try said(a, &pool, local_glob);
    try t.expectEqualStrings("OpenFailed", new_glob.get("reason").?.string);

    // S3 checks: slice, duplicate URL with different ranges, out-of-range, output_url, and literal pattern.
    var s3_srv: zpq.io.fake_s3.FakeS3 = undefined;
    try s3_srv.start(t.allocator);
    defer s3_srv.deinit();
    const full_bytes = try std.Io.Dir.cwd().readFileAlloc(t.io, full, a, .unlimited);
    try s3_srv.serveBytes("full.parquet", full_bytes);
    const ep = try std.fmt.allocPrintSentinel(a, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{s3_srv.port}, 0);
    const s3_url = "s3://bkt/full.parquet";
    const s3_in = "{\"inputs\":[\"" ++ s3_url ++ "\"],";
    const s3_dup = "{\"inputs\":[\"" ++ s3_url ++ "\",\"" ++ s3_url ++ "\"],";
    const S3Case = struct {
        body: []const u8,
        ok: []const u8 = "nothing",
        reason: []const u8 = "nothing",
        input: []const u8 = "nothing",
        files_in: []const u8 = "nothing",
        rows_in: []const u8 = "nothing",
        rows_scanned: ?[]const u8 = null,
        rows_matched: []const u8 = "nothing",
        row_groups_in: []const u8 = "nothing",
        bytes_in: []const u8 = "nothing",
        agg: ?[]const u8 = null,
    };
    const s3_env = [_:null]?[*:0]const u8{ "AWS_ACCESS_KEY_ID=fake", "AWS_SECRET_ACCESS_KEY=sk", "AWS_REGION=us-east-1", ep };
    for ([_]S3Case{
        .{ .body = s3_in ++ "\"row_groups\":[[0,3]]," ++ agg ++ "}", .ok = "true", .files_in = "1", .rows_in = "600", .rows_scanned = "600", .rows_matched = "600", .row_groups_in = "3", .bytes_in = "43092", .agg = "{\"c\":600,\"cn\":320,\"sn\":288000,\"mn\":3,\"xn\":1797}" },
        .{ .body = s3_dup ++ "\"row_groups\":[[0,2],[5,8]]," ++ agg ++ "}", .ok = "true", .files_in = "2", .rows_in = "1000", .rows_scanned = "1000", .rows_matched = "1000", .row_groups_in = "5", .bytes_in = "86184", .agg = "{\"c\":1000,\"cn\":760,\"sn\":2387100,\"mn\":3,\"xn\":4797}" },
        .{ .body = s3_in ++ "\"row_groups\":[[3,3]]," ++ agg ++ "}", .ok = "true", .files_in = "1", .rows_in = "0", .rows_scanned = "0", .rows_matched = "0", .row_groups_in = "0", .bytes_in = "43092", .agg = "{\"c\":0,\"cn\":0,\"sn\":null,\"mn\":null,\"xn\":null}" },
        .{
            // S3 writes report the full input object size in bytes_in (43092), matching local writes and aggregates.
            .body = s3_in ++ "\"row_groups\":[[0,2]],\"output_url\":\"s3://bkt/out.parquet\"}",
            .ok = "true",
            .files_in = "1",
            .rows_in = "400",
            .rows_matched = "400",
            .row_groups_in = "2",
            .bytes_in = "43092",
        },
        .{ .body = s3_in ++ "\"row_groups\":[[6,9]]," ++ agg ++ "}", .reason = "\"RowGroupOutOfRange\"", .input = "\"s3://bkt/full.parquet\"" },
        .{
            // With row_groups, a wildcard S3 URL is opened literally and NoSuchKey names that URL in `input`.
            .body = "{\"inputs\":[\"s3://bkt/f*.parquet\"],\"row_groups\":[[0,1]]," ++ agg ++ "}",
            .reason = "\"NoSuchKey\"",
            .input = "\"s3://bkt/f*.parquet\"",
        },
    }) |case| {
        errdefer std.debug.print("s3 body: {s}\n", .{case.body});
        const new_raw = try service.handle(t.io, a, .{ .block = .{ .slice = &s3_env } }, case.body, &pool);
        const new = (try std.json.parseFromSliceLeaky(std.json.Value, a, new_raw, .{ .parse_numbers = false })).object;
        for ([_][2][]const u8{
            .{ "ok", case.ok },
            .{ "reason", case.reason },
            .{ "input", case.input },
            .{ "files_in", case.files_in },
            .{ "rows_in", case.rows_in },
            .{ "rows_matched", case.rows_matched },
            .{ "row_groups_in", case.row_groups_in },
            .{ "bytes_in", case.bytes_in },
        }) |pair| try t.expectEqualStrings(pair[1], try json(a, new.get(pair[0])));
        if (case.rows_scanned) |rs| try t.expectEqualStrings(rs, try json(a, new.get("rows_scanned")));
        if (case.agg) |want_agg| try t.expectEqualStrings(want_agg, try json(a, new.get("agg")));
    }

    // S3 Piece.version mismatch returns SourceChanged naming the S3 URL.
    {
        var tr: zpq.engine.Transport = .{
            .gpa = t.allocator,
            .io = t.io,
            .env = .{ .block = .{ .slice = &s3_env } },
            .known = pool.metaCache(),
        };
        defer tr.deinit();
        var diag: zpq.core.diag.Diag = .{};
        var q: zpq.engine.Query = undefined;
        try t.expectError(error.SourceChanged, q.initSource(t.allocator, .{ .flags = .{
            .inputs = &.{s3_url},
            .aggregate = "count(*) AS c",
            .pieces = &.{.{ .path = s3_url, .span = .{ .start = 0, .end = 2, .of = null }, .version = "\"wrong-etag\"" }},
        } }, null, .{}, &tr, &diag));
        try t.expectEqualStrings(s3_url, diag.input.?);
    }
}

test "a request with column_order but no groups is answered as if it had none" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const folder = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const in = "{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],\"column_order\":\"b,id\",";
    for ([_][]const u8{
        in ++ "\"aggregate\":\"count(*) AS n, sum(id) AS s\"}",
        try std.mem.concat(a, u8, &.{ in ++ "\"columns\":[\"id\",\"b\"],\"output_url\":\"", folder, "/out.parquet\"}" }),
    }) |body| {
        const env = [_:null]?[*:0]const u8{};
        const text = try service.handle(t.io, a, .{ .block = .{ .slice = &env } }, body, &pool);
        errdefer std.debug.print("{s}\n{s}\n", .{ body, text });
        try t.expectStringStartsWith(text, "{\"ok\":true");
    }
}
