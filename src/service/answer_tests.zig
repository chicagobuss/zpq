//! The same requests on both engines: what a program gets back doesn't show which one it was. Only a program built for
//! tests says it, so `ask` can prove that it was the right one.

const std = @import("std");
const t = std.testing;
const service = @import("handler.zig");
const zpq = @import("zpq");
const spine = zpq.spine;

const f = "'ci/fixtures/parquet/nullable_mix.parquet'";
const k = "'ci/fixtures/parquet/group_order.parquet'";

fn ask(a: std.mem.Allocator, pool: *service.PersistentPool, engine: [*:0]const u8, body: []const u8) ![]u8 {
    const env = [1:null]?[*:0]const u8{engine};
    return asIfReleased(a, engine, try service.handle(t.io, a, .{ .block = .{ .slice = &env } }, body, pool, null));
}

/// The response without the engine's name, which has to be the one that was asked for. Errors have none.
fn asIfReleased(a: std.mem.Allocator, engine: [*:0]const u8, response: []u8) ![]u8 {
    if (!std.mem.startsWith(u8, response, "{\"ok\":true")) return response;
    defer a.free(response);
    const name = try std.fmt.allocPrint(a, ",\"engine\":\"{s}\"", .{std.mem.span(engine)["ZPQ_ENGINE=".len..]});
    defer a.free(name);
    errdefer std.debug.print("{s} answered {s}\n", .{ engine, response });
    try t.expectEqual(1, std.mem.count(u8, response, name));
    const at = std.mem.indexOf(u8, response, name).?;
    return std.mem.concat(a, u8, &.{ response[0..at], response[at + name.len ..] });
}

test "a SQL request gets the same response from both engines" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    for ([_][]const u8{
        "{\"sql\":\"SELECT id, a, b, g FROM " ++ f ++ " ORDER BY id\"}",
        "{\"sql\":\"SELECT id FROM " ++ f ++ " WHERE id < 0\"}",
        "{\"sql\":\"SELECT count(*) AS n FROM " ++ f ++ "\",\"parallelism\":3}",
        "{\"sql\":\"SELECT CAST(id AS DECIMAL(9,2)) AS d, id, CAST(b AS DECIMAL(20,3)) AS \\\"e \\\\\\\"f\\\" FROM " ++ f ++ " ORDER BY id\"}",
        "{\"sql\":\"SELECT k, count(*) AS n FROM " ++ k ++ " GROUP BY k ORDER BY k\",\"scan_all\":true}",
        "{\"sql\":\"SELECT min(i) AS a, max(i) AS b, count(k) AS n FROM " ++ k ++ "\",\"trust_stats\":true}",
        "{\"sql\":\"SELECT i, count(*) AS n FROM " ++ k ++ " GROUP BY i ORDER BY i\",\"max_memory\":\"32MB\",\"parallelism\":4}",
        "{\"sql\":\"SELECT k FROM " ++ k ++ "\",\"max_result_bytes\":1000}",
        "{\"sql\":\"SELECT\"}",
        "{\"sql\":\"SELECT 1; SELECT 2\"}",
    }) |body| {
        const today = try ask(a, &pool, "ZPQ_ENGINE=today", body);
        const new = try ask(a, &pool, "ZPQ_ENGINE=spine", body);
        errdefer std.debug.print("{s}\n", .{body});
        try t.expectEqualStrings(today, new);
    }
    // The new engine says which column it is that nobody has.
    const nobody = "{\"sql\":\"SELECT nobody FROM " ++ f ++ "\"}";
    try t.expectStringStartsWith(try ask(a, &pool, "ZPQ_ENGINE=today", nobody), "{\"error\":\"engine\",\"reason\":\"UnknownColumn\",");
    try t.expectEqualStrings("{\"error\":\"engine\",\"reason\":\"UnknownColumn\",\"column\":\"nobody\",\"message\":\"unknown column `nobody`\"}", try ask(a, &pool, "ZPQ_ENGINE=spine", nobody));
}

test "what the new engine can't do of a request is refused by name" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const to_file = "{\"inputs\":[\"a.parquet\"],\"aggregate\":\"count(*)\",\"output_url\":\"b.parquet\"}";
    try t.expectEqualStrings("{\"error\":\"bad_request\",\"reason\":\"AggregateOutputUrlConflict\",\"field\":\"output_url\"}", try service.handle(t.io, a, .empty, to_file, &pool, null));
    const part = "{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{\"inputs\":[\"a\"],\"aggregate\":\"count(*) AS n\"}}";
    try t.expect(std.mem.indexOf(u8, try ask(a, &pool, "ZPQ_ENGINE=spine", part), "for a part of an aggregate can't") != null);
    const unknown = try ask(a, &pool, "ZPQ_ENGINE=other", "{\"sql\":\"SELECT id FROM " ++ f ++ "\"}");
    try t.expectEqualStrings("{\"error\":\"engine\",\"reason\":\"UnknownEngine\"}", unknown);
}

test "a request that asks for a profile gets the new engine's beside its answer" {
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
        const got = try said(a, &pool, "ZPQ_ENGINE=spine", body);
        try t.expect(got.get("ok").?.bool and got.get(answer) != null);
        const profile = got.get("profile").?.object;
        const meta = profile.get("meta").?.object;
        try t.expectEqualStrings("spine", meta.get("engine").?.string);
        try t.expectEqualStrings("2", meta.get("parallelism").?.number_string);
        try t.expect(profile.get("phases").?.object.get("decode") != null);
        try t.expect(!std.mem.eql(u8, "0", profile.get("cpu").?.object.get("ledger_peak").?.number_string));
    }
    // An error has one too.
    const refused = try said(a, &pool, "ZPQ_ENGINE=spine", "{\"sql\":\"SELECT nobody FROM " ++ f ++ "\",\"profile\":true}");
    try t.expect(refused.get("error") != null and refused.get("profile") != null);
}

/// A response as JSON.
fn said(a: std.mem.Allocator, pool: *service.PersistentPool, engine: [*:0]const u8, body: []const u8) !std.json.ObjectMap {
    const text = try ask(a, pool, engine, body);
    errdefer std.debug.print("{s}\n{s}\n", .{ body, text });
    return (try std.json.parseFromSliceLeaky(std.json.Value, a, text, .{ .parse_numbers = false })).object;
}

fn json(a: std.mem.Allocator, value: ?std.json.Value) ![]const u8 {
    return std.json.Stringify.valueAlloc(a, value orelse return "nothing", .{});
}

test "an aggregate without SQL has the same answer, names and counts from both engines" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const mixed = "{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],";
    const groups = "{\"inputs\":[\"ci/fixtures/parquet/group_order.parquet\"],";
    for ([_][]const u8{
        mixed ++ "\"aggregate\":\"count(*) AS n, sum(id) AS s, avg(id) AS m\"}",
        mixed ++ "\"aggregate\":\"count(*) AS n, sum(b) AS s, min(a) AS lo\",\"filter\":\"id < 0\"}",
        mixed ++ "\"aggregate\":\"avg_state(id) AS st, count(*) AS n\"}",
        mixed ++ "\"aggregate\":\"avg_state(d18) AS st, sum(d18) AS s, count(d18) AS n\"}",
        mixed ++ "\"aggregate\":\"count(*) AS n\",\"group_by\":\"g\",\"filter\":\"id < 0\"}",
        mixed ++ "\"aggregate\":\"avg_state(id) AS \\\"a \\\\ b\\\"\",\"group_by\":\"g\"}",
        groups ++ "\"aggregate\":\"count(*) AS n\",\"group_by\":\"k\"}",
        groups ++ "\"group_by\":\"i\",\"parallelism\":3,\"max_memory\":\"32MB\"}",
        groups ++ "\"group_by\":\"k\",\"max_result_bytes\":100}",
        mixed ++ "\"aggregate\":\"count(*) AS n\",\"group_by\":\"\"}",
        mixed ++ "\"aggregate\":\"sum(nobody) AS n\"}",
        mixed ++ "\"aggregate\":\"\"}",
        "{\"inputs\":[],\"aggregate\":\"count(*) AS n\"}",
    }) |body| {
        errdefer std.debug.print("{s}\n", .{body});
        const today = try said(a, &pool, "ZPQ_ENGINE=today", body);
        const new = try said(a, &pool, "ZPQ_ENGINE=spine", body);
        for ([_][]const u8{
            "ok",           "error",         "reason",            "field",
            "decimal",      "files_in",      "rows_in",           "rows_scanned",
            "rows_matched", "row_groups_in", "row_groups_pruned",
        }) |name| try t.expectEqualStrings(try json(a, today.get(name)), try json(a, new.get(name)));
        // Groups come in any order.
        for ([_]std.json.ObjectMap{ today, new }) |one| if (one.get("agg")) |rows| if (rows == .array)
            std.mem.sort(std.json.Value, rows.array.items, a, byText);
        try t.expectEqualStrings(try json(a, today.get("agg")), try json(a, new.get("agg")));
        if (new.contains("ok")) for (today.keys()) |name| try t.expect(new.contains(name));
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
    const today = try ask(a, &pool, "ZPQ_ENGINE=today", body);
    try t.expect(std.mem.indexOf(u8, today, "\"decimal\":[\"st\",\"s\"]") != null);
    try t.expectEqualStrings(today, try ask(a, &pool, "ZPQ_ENGINE=spine", body));
}

test "both engines write the same rows, say the same of them, and leave an earlier file alone when they fail" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    var tmp = t.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    const input = "{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],";
    for ([_][]const u8{
        input,
        input ++ "\"columns\":[\"b\",\"id\"],\"filter\":\"id > 3\",",
        input ++ "\"select\":\"id + 1 AS next, a\",\"output_codec\":\"zstd\",\"fsync\":false,",
        input ++ "\"filter\":\"id < 0\",\"max_memory\":\"64MB\",\"parallelism\":3,",
    }) |start| {
        errdefer std.debug.print("{s}\n", .{start});
        var rows: [2][]const u8 = undefined;
        var responses: [2]std.json.ObjectMap = undefined;
        for ([_][*:0]const u8{ "ZPQ_ENGINE=today", "ZPQ_ENGINE=spine" }, &rows, &responses, 0..) |engine, *read, *response, i| {
            const path = try std.fmt.allocPrint(a, "{s}/{d}.parquet", .{ dir, i });
            response.* = try said(a, &pool, engine, try std.fmt.allocPrint(a, "{s}\"output_url\":\"{s}\"}}", .{ start, path }));
            try t.expectEqualStrings(path, response.get("output").?.string);
            const size = (try tmp.dir.statFile(t.io, std.fs.path.basename(path), .{})).size;
            try t.expectEqualStrings(try std.fmt.allocPrint(a, "{d}", .{size}), response.get("bytes_out").?.number_string);
            read.* = try ask(a, &pool, "ZPQ_ENGINE=today", try std.fmt.allocPrint(a, "{{\"sql\":\"SELECT * FROM '{s}'\"}}", .{path}));
            try t.expectStringStartsWith(read.*, "{\"ok\":true");
        }
        try t.expectEqualStrings(rows[0], rows[1]);
        for ([_][]const u8{ "files_in", "rows_in", "rows_matched", "row_groups_in" }) |name|
            try t.expectEqualStrings(try json(a, responses[0].get(name)), try json(a, responses[1].get(name)));
        for (responses[0].keys()) |name| try t.expect(responses[1].contains(name));
    }

    const path = try std.fmt.allocPrint(a, "{s}/1.parquet", .{dir});
    const before = try tmp.dir.readFileAlloc(t.io, "1.parquet", a, .unlimited);
    const refused = try said(a, &pool, "ZPQ_ENGINE=spine", try std.fmt.allocPrint(a, "{s}\"select\":\"1000 // (id - 3) AS n\",\"output_url\":\"{s}\"}}", .{ input, path }));
    try t.expect(refused.contains("error"));
    try t.expectEqualSlices(u8, before, try tmp.dir.readFileAlloc(t.io, "1.parquet", a, .unlimited));
    var files: usize = 0;
    var all = tmp.dir.iterate();
    while (try all.next(t.io)) |_| files += 1;
    try t.expectEqual(2, files);
}

test "both engines give the same columns of a file a Bloom filter, and refuse the same ones" {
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
    }) |case| for ([_][*:0]const u8{ "ZPQ_ENGINE=today", "ZPQ_ENGINE=spine" }) |engine| {
        errdefer std.debug.print("{s} {s}\n", .{ engine, case.options });
        const path = try std.fmt.allocPrint(a, "{s}/out.parquet", .{dir});
        tmp.dir.deleteFile(t.io, "out.parquet") catch {};
        const got = try said(a, &pool, engine, try std.fmt.allocPrint(a, "{{\"inputs\":[\"ci/fixtures/parquet/{s}.parquet\"]," ++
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
    };
    for ([_][*:0]const u8{ "ZPQ_ENGINE=today", "ZPQ_ENGINE=spine" }) |engine| try t.expectStringStartsWith(
        try ask(a, &pool, engine, "{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],\"aggregate\":\"count(*) AS n\",\"bloom_filters\":[\"id\"]}"),
        "{\"error\":\"engine\",\"reason\":\"BloomFilterNeedsRows\"",
    );
}

test "a file is cut and packed as its request says, as today's engine does it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    var plain: []const u8 = "";
    for ([_][]const u8{
        "",
        "\"row_group_size\":1000,",
        "\"row_group_bytes\":30000,",
        "\"parquet_version\":\"v1\",",
        "\"compress_priority\":\"speed\",",
    }) |options| {
        errdefer std.debug.print("{s}\n", .{options});
        var said_of: [2][]const u8 = undefined;
        for (&said_of, [_][*:0]const u8{ "ZPQ_ENGINE=today", "ZPQ_ENGINE=spine" }) |*is, engine| {
            tmp.dir.deleteFile(t.io, "out.parquet") catch {};
            const got = try said(a, &pool, engine, try std.fmt.allocPrint(a, "{{\"inputs\":[\"ci/fixtures/parquet/census_topk.parquet\"]," ++
                "\"select\":\"u, s, t + 1 AS next\",\"output_codec\":\"zstd\",{s}\"output_url\":\"{s}/out.parquet\"}}", .{ options, dir }));
            try t.expectEqualStrings("", if (got.get("reason")) |reason| reason.string else "");
            const file = try zpq.core.parquet.metadata.open(a, try tmp.dir.readFileAlloc(t.io, "out.parquet", a, .unlimited));
            var out: std.Io.Writer.Allocating = .init(a);
            try out.writer.print("version {d}", .{file.version});
            for (file.row_groups.items) |group| {
                try out.writer.print(", {d} rows in", .{group.num_rows});
                for (group.columns.items) |column| try out.writer.print(" {d}", .{column.meta_data.?.total_compressed_size});
            }
            is.* = out.written();
        }
        try t.expectEqualStrings(said_of[0], said_of[1]);
        // Each option does something to this file.
        if (options.len == 0) plain = said_of[1] else try t.expect(!std.mem.eql(u8, plain, said_of[1]));
    }
}

/// The columns of an answer by name, and how many rows there are.
const Taken = struct {
    arena: std.mem.Allocator,
    names: []const u8 = "",
    rows: usize = 0,

    fn columns(taken: *Taken) service.Columns {
        return .{ .today = undefined, .spine = .{ .ctx = taken, .schema = begin, .batch = more } };
    }

    fn begin(ctx: *anyopaque, schema: spine.contract.Schema) anyerror!void {
        const taken: *Taken = @ptrCast(@alignCast(ctx));
        var names: std.ArrayList([]const u8) = .empty;
        for (schema) |field| try names.append(taken.arena, field.name);
        taken.names = try std.mem.join(taken.arena, " ", names.items);
    }

    fn more(ctx: *anyopaque, batch: spine.arrow.Batch) anyerror!void {
        const taken: *Taken = @ptrCast(@alignCast(ctx));
        taken.rows += batch.rows;
    }
};

test "the new engine answers in columns without SQL too" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const env = [1:null]?[*:0]const u8{"ZPQ_ENGINE=spine"};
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
            try t.expectEqualStrings("{}", try service.handleWithColumns(t.io, a, .{ .block = .{ .slice = &env } }, body, &pool, null, null, taken.columns()));
        try t.expect(got[0].rows > 0);
        try t.expectEqualDeep(got[0], got[1]);
        // Whoever takes columns gets no profile, since there is no answer to put it into, and no error for asking.
        var beside: Taken = .{ .arena = a };
        const profiled = try std.fmt.allocPrint(a, "{{\"profile\":true,{s}", .{by_sql[1..]});
        try t.expectEqualStrings("{}", try service.handleWithColumns(t.io, a, .{ .block = .{ .slice = &env } }, profiled, &pool, null, null, beside.columns()));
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
    env: [6:null]?[*:0]const u8,

    const query = "SELECT count(*) AS n, sum(k) AS k, sum(f) AS f FROM ";
    const remote = "{\"sql\":\"" ++ query ++ "'s3://bkt/one.parquet'\",\"parallelism\":2}";

    fn start(r: *Replaced, a: std.mem.Allocator) !void {
        r.pool = .sized(256 << 20);
        errdefer r.pool.deinit();
        for ([_][]const u8{ "filtered_records_ordered", "count_certificate_plain" }, &r.versions, &r.answers) |name, *bytes, *answer| {
            const path = try std.fmt.allocPrint(a, "ci/fixtures/parquet/{s}.parquet", .{name});
            bytes.* = try std.Io.Dir.cwd().readFileAlloc(t.io, path, a, .unlimited);
            const local = try std.fmt.allocPrint(a, "{{\"sql\":\"" ++ query ++ "'{s}'\"}}", .{path});
            answer.* = try ask(a, &r.pool, "ZPQ_ENGINE=today", local);
            try t.expectStringStartsWith(answer.*, "{\"ok\":true");
        }
        try t.expect(!std.mem.eql(u8, r.answers[0], r.answers[1]));
        try r.server.start(t.allocator);
        errdefer r.server.deinit();
        r.env = .{
            "ZPQ_ENGINE=spine",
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
        return asIfReleased(a, r.env[0].?, try service.handle(t.io, a, .{ .block = .{ .slice = &r.env } }, remote, &r.pool, null));
    }

    const Asked = struct { answers: [2]u32 = @splat(0), changed: u32 = 0, failed: u32 = 0 };

    fn askOften(r: *Replaced, asked: *Asked) void {
        for (0..12) |_| {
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
        var got: []const u8 = try service.handle(t.io, a, env, body, &r.pool, null);
        errdefer std.debug.print("{s}\n{s}\n", .{ body, got });
        try t.expectStringStartsWith(got, "{\"ok\":true");
        if (std.mem.indexOf(u8, shape, "OUT") != null)
            got = try ask(a, &r.pool, "ZPQ_ENGINE=spine", try std.fmt.allocPrint(a, "{{\"sql\":\"SELECT v FROM '{s}'\"}}", .{path}));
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
    var asked: [4]Replaced.Asked = @splat(.{});
    var threads: [4]std.Thread = undefined;
    var started: usize = 0;
    {
        defer for (threads[0..started]) |thread| thread.join();
        for (&threads, &asked) |*thread, *own| {
            thread.* = try std.Thread.spawn(.{}, Replaced.askOften, .{ &r, own });
            started += 1;
        }
        for (0..20) |n| {
            std.Io.sleep(t.io, .fromMilliseconds(5), .awake) catch {};
            try r.server.serveBytes("one.parquet", r.versions[(n + 1) % 2]);
        }
    }
    for (asked) |own| {
        try t.expectEqual(0, own.failed);
        try t.expectEqual(12, own.answers[0] + own.answers[1] + own.changed);
    }
    try t.expectEqualStrings(r.answers[0], try r.askRemote(arena.allocator()));
}

/// Requests at the same time on one context, over a store that says nothing more once their footer is there.
const Silent = struct {
    r: Replaced,
    engine: [*:0]const u8,
    /// What each of them is told, and what one is told once the store answers again.
    told: [3][]const u8 = @splat(""),
    after: []const u8 = "",
    failure: ?anyerror = null,

    const reason = "\"reason\":\"";

    fn run(s: *Silent, a: std.mem.Allocator) !void {
        try s.r.start(a);
        defer s.r.deinit();
        const env = [_:null]?[*:0]const u8{
            s.engine, "ZPQ_S3_FIRST_BYTE_TIMEOUT_MS=50", "ZPQ_S3_IDLE_TIMEOUT_MS=50",
        } ++ s.r.env[1..].*;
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
        const got = service.handle(t.io, a, env, Replaced.remote, &s.r.pool, null) catch |err| {
            told.* = @errorName(err);
            return;
        };
        told.* = asIfReleased(a, s.engine, got) catch |err| @errorName(err);
    }

    fn runBeside(s: *Silent, a: std.mem.Allocator) void {
        s.run(a) catch |err| {
            s.failure = err;
        };
    }

    fn reasonOf(told: []const u8) []const u8 {
        const from = (std.mem.indexOf(u8, told, reason) orelse return told) + reason.len;
        return told[from..std.mem.indexOfScalarPos(u8, told, from, '"').?];
    }
};

test "requests over a store that goes silent end with today's reason, and the context goes on" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var both: [2]Silent = .{ .{ .r = undefined, .engine = "ZPQ_ENGINE=spine" }, .{ .r = undefined, .engine = "ZPQ_ENGINE=today" } };
    var arenas: [2]std.heap.ArenaAllocator = @splat(.init(t.allocator));
    defer for (&arenas) |*arena| arena.deinit();
    {
        const other = try std.Thread.spawn(.{}, Silent.runBeside, .{ &both[1], arenas[1].allocator() });
        defer other.join();
        both[0].runBeside(arenas[0].allocator());
    }
    for (both) |one| {
        errdefer std.debug.print("{s}\n{s}\n{s}\n", .{ one.engine, one.told[0], one.after });
        try t.expectEqual(null, one.failure);
        for (one.told) |told| try t.expectEqualStrings("ReadTimeout", Silent.reasonOf(told));
    }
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
    const told = try service.handle(t.io, a, .{ .block = .{ .slice = &env } }, body, &r.pool, null);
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
    const ndjson = try ask(a, &pool, "ZPQ_ENGINE=spine", "{\"sql\":\"" ++ sql_text ++ "\"}");
    try t.expectStringStartsWith(ndjson, "{\"ok\":true");
    try t.expect(std.mem.indexOf(u8, ndjson, "\\\"a\\\":{\\\"sum\\\":") != null);
    try t.expect(std.mem.indexOf(u8, ndjson, "\\\"a__count\\\":") != null);

    const Never = struct {
        called: bool = false,
        fn schema(ctx: *anyopaque, _: spine.contract.Schema) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.called = true;
            return error.UnexpectedSchema;
        }
        fn batch(ctx: *anyopaque, _: spine.arrow.Batch) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.called = true;
            return error.UnexpectedBatch;
        }
        fn todaySchema(ctx: *anyopaque, _: []const zpq.core.expr.agg.OutputCol) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.called = true;
            return error.UnexpectedSchema;
        }
        fn todayBatch(ctx: *anyopaque, _: []const zpq.core.expr.agg.OutputCol, _: usize, _: usize) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.called = true;
            return error.UnexpectedBatch;
        }
    };
    var never: Never = .{};
    const env = [1:null]?[*:0]const u8{"ZPQ_ENGINE=spine"};
    const got = try service.handleWithColumns(t.io, a, .{ .block = .{ .slice = &env } }, "{\"sql\":\"" ++ sql_text ++ "\"}", &pool, null, null, .{
        .today = .{ .ctx = &never, .schema_fn = Never.todaySchema, .batch_fn = Never.todayBatch },
        .spine = .{ .ctx = &never, .schema = Never.schema, .batch = Never.batch },
    });
    errdefer std.debug.print("{s}\n", .{got});
    try t.expect(!never.called);
    try t.expect(std.mem.indexOf(u8, got, "\"reason\":\"DuplicateOutputColumn\"") != null);
    try t.expect(std.mem.indexOf(u8, got, "\"column\":\"a__count\"") != null);
}

test "a request writes output_url to S3 and Azure on the new engine, and leaves no object on failure" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);

    // 1. S3 output_url: succeeds matching spine's local output, refuses InputOutputSame,
    // preserves pre-existing object when max_result_bytes rejects before publish, and leaves no object on failure.
    {
        var r: Replaced = undefined;
        try r.start(a);
        defer r.deinit();
        const bytes = try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/nullable_mix.parquet", a, .unlimited);
        try r.server.serveBytes("in.parquet", bytes);
        try r.server.serveBytes("other.parquet", bytes);
        const env_spine = [_:null]?[*:0]const u8{"ZPQ_ENGINE=spine"} ++ r.env;

        // Spine local reference for exact byte-length comparison.
        const local_path = try std.fmt.allocPrint(a, "{s}/ref_spine.parquet", .{dir});
        const req_local = try std.fmt.allocPrint(
            a,
            "{{\"inputs\":[\"s3://bkt/in.parquet\"],\"filter\":\"id > 3\",\"output_url\":\"{s}\",\"parallelism\":2}}",
            .{local_path},
        );
        const resp_local = try service.handle(t.io, a, .{ .block = .{ .slice = &env_spine } }, req_local, &r.pool, null);
        try t.expectStringStartsWith(resp_local, "{\"ok\":true");
        const local_bytes = try tmp.dir.readFileAlloc(t.io, "ref_spine.parquet", a, .unlimited);

        const req_spine = "{\"inputs\":[\"s3://bkt/in.parquet\"],\"filter\":\"id > 3\",\"output_url\":\"s3://bkt/out_spine.parquet\",\"parallelism\":2}";
        const resp_spine = try service.handle(t.io, a, .{ .block = .{ .slice = &env_spine } }, req_spine, &r.pool, null);
        try t.expectStringStartsWith(resp_spine, "{\"ok\":true,\"output\":\"s3://bkt/out_spine.parquet\"");
        try t.expectEqual(@as(usize, 0), r.server.uploads.items.len);
        const uploaded = r.server.object("out_spine.parquet") orelse return error.TestUnexpectedResult;
        try t.expectEqual(local_bytes.len, uploaded.len);
        var local_md5: [std.crypto.hash.Md5.digest_length]u8 = undefined;
        std.crypto.hash.Md5.hash(local_bytes, &local_md5, .{});
        try t.expectEqualStrings(try std.fmt.allocPrint(a, "{x}", .{local_md5}), uploaded.etag);

        // max_result_bytes=1 must fail BEFORE replacing the pre-existing 4,999-byte `other.parquet`.
        const too_large = try service.handle(
            t.io,
            a,
            .{ .block = .{ .slice = &env_spine } },
            "{\"inputs\":[\"s3://bkt/in.parquet\"],\"filter\":\"id > 3\",\"output_url\":\"s3://bkt/other.parquet\",\"max_result_bytes\":1,\"parallelism\":2}",
            &r.pool,
            null,
        );
        try t.expect(std.mem.indexOf(u8, too_large, "\"error\":\"result_too_large\"") != null);
        try t.expectEqual(@as(usize, 0), r.server.uploads.items.len);
        const kept = r.server.object("other.parquet") orelse return error.TestUnexpectedResult;
        try t.expectEqual(bytes.len, kept.len);

        // Near the limit the numbers that change with the last request decide nothing: the write is refused and the
        // object stays, or it is there and the response is JSON that keeps within the limit.
        for (0..12) |n| {
            const key = try std.fmt.allocPrint(a, "near{d}.parquet", .{n});
            const limit = resp_spine.len - 40 + 8 * n;
            const near = try service.handle(t.io, a, .{ .block = .{ .slice = &env_spine } }, try std.fmt.allocPrint(
                a,
                "{{\"inputs\":[\"s3://bkt/in.parquet\"],\"filter\":\"id > 3\",\"output_url\":\"s3://bkt/{s}\",\"max_result_bytes\":{d}}}",
                .{ key, limit },
            ), &r.pool, null);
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
            .{ .block = .{ .slice = &env_spine } },
            "{\"inputs\":[\"s3://bkt/in.parquet\"],\"output_url\":\"s3://bkt/in.parquet\"}",
            &r.pool,
            null,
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
            .{ .block = .{ .slice = &env_spine } },
            "{\"inputs\":[\"s3://bkt/in.parquet\"],\"output_url\":\"s3://bkt/failed.parquet\"}",
            &r.pool,
            null,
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
            "ZPQ_ENGINE=spine",
            ep,
            "AZURE_STORAGE_ACCOUNT=testacct",
        };
        var pool: service.PersistentPool = .sized(256 << 20);
        defer pool.deinit();
        const resp = try service.handle(
            t.io,
            a,
            .{ .block = .{ .slice = &env_az } },
            "{\"inputs\":[\"https://testacct.blob.core.windows.net/ctr/in.parquet?" ++ sas ++ "\"],\"filter\":\"id > 3\",\"output_url\":\"https://testacct.blob.core.windows.net/ctr/out.parquet?" ++ sas ++ "\",\"parallelism\":2}",
            &pool,
            null,
        );
        try t.expectStringStartsWith(resp, "{\"ok\":true,\"output\":\"https://testacct.blob.core.windows.net/ctr/out.parquet\"");
        try t.expect(std.mem.indexOf(u8, resp, "SVCSASMARKER") == null);
        // Read back the uploaded blob to verify its decoded rows.
        const readback = try service.handle(
            t.io,
            a,
            .{ .block = .{ .slice = &env_az } },
            "{\"sql\":\"SELECT count(*) AS n FROM 'https://testacct.blob.core.windows.net/ctr/out.parquet?" ++ sas ++ "'\"}",
            &pool,
            null,
        );
        try t.expect(std.mem.indexOf(u8, readback, "{\\\"n\\\":") != null);

        // max_result_bytes=1 must reject BEFORE replacing pre-existing `other.parquet`.
        const too_large = try service.handle(
            t.io,
            a,
            .{ .block = .{ .slice = &env_az } },
            "{\"inputs\":[\"https://testacct.blob.core.windows.net/ctr/in.parquet?" ++ sas ++ "\"],\"filter\":\"id > 3\",\"output_url\":\"https://testacct.blob.core.windows.net/ctr/other.parquet?" ++ sas ++ "\",\"max_result_bytes\":1,\"parallelism\":2}",
            &pool,
            null,
        );
        try t.expect(std.mem.indexOf(u8, too_large, "\"error\":\"result_too_large\"") != null);
        var found_other: ?[]const u8 = null;
        for (fake.blobs.items) |b| if (std.mem.eql(u8, b.name, "other.parquet")) {
            found_other = b.data;
        };
        try t.expectEqualSlices(u8, src_bytes, found_other.?);

        // Cross-scheme InputOutputSame (`az://ctr/in.parquet` vs `https://testacct.../ctr/in.parquet?...`).
        const same = try service.handle(
            t.io,
            a,
            .{ .block = .{ .slice = &env_az } },
            "{\"inputs\":[\"https://testacct.blob.core.windows.net/ctr/in.parquet?" ++ sas ++ "\"],\"output_url\":\"az://ctr/in.parquet?" ++ sas ++ "\"}",
            &pool,
            null,
        );
        try t.expect(std.mem.indexOf(u8, same, "\"reason\":\"InputOutputSame\"") != null);

        const traced = try service.handle(
            t.io,
            a,
            .{ .block = .{ .slice = &env_az } },
            "{\"inputs\":[\"https://testacct.blob.core.windows.net/ctr/i%6e.parquet?" ++ sas ++ "\"],\"aggregate\":\"count(*) AS n\",\"profile_url\":\"az://ctr/in.parquet?" ++ sas ++ "\"}",
            &pool,
            null,
        );
        if (zpq.profile.enabled) try t.expectEqualStrings("{\"error\":\"bad_request\",\"reason\":\"ProfileUrlConflict\",\"field\":\"profile_url\"}", traced);

        const blobs_before = fake.blobs.items.len;
        fake.fail_next_status = 403;
        fake.fail_next_code = "AuthorizationFailure";
        fake.fail_next_count = 10;
        const failed = try service.handle(
            t.io,
            a,
            .{ .block = .{ .slice = &env_az } },
            "{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],\"output_url\":\"https://testacct.blob.core.windows.net/ctr/fail.parquet?" ++ sas ++ "\"}",
            &pool,
            null,
        );
        try t.expect(std.mem.indexOf(u8, failed, "\"error\":") != null);
        try t.expect(std.mem.indexOf(u8, failed, "SVCSASMARKER") == null);
        try t.expectEqual(blobs_before, fake.blobs.items.len);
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
    const released: std.process.Environ = .{ .block = .{ .slice = r.env[1..] } };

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
        // Today's engine: an input, a pattern that it opens by itself, and the table of a join.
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
        const got = try service.handle(t.io, a, released, case[0], &r.pool, null);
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

/// The oldest kind of request, as the Lambda has it.
fn oldest(gpa: std.mem.Allocator, _: std.process.Environ, _: ?[]const u8, _: ?[]const u8, _: []const u8) anyerror![]u8 {
    return gpa.dupe(u8, "{\"ok\":true}");
}

test "a request writes the file that it names, or is refused and leaves that alone" {
    if (!zpq.profile.enabled) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var r: Replaced = undefined;
    try r.start(a);
    defer r.deinit();
    const released: std.process.Environ = .{ .block = .{ .slice = r.env[1..] } };
    try r.server.serveBytes("in.parquet", try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/nullable_mix.parquet", a, .unlimited));
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const local = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/there.parquet", .{tmp.sub_path});

    const in = "\"inputs\":[\"s3://bkt/in.parquet\"]";
    const count = "\"aggregate\":\"count(*) AS n\"";
    const join = "\"join\":{\"kind\":\"inner\",\"fk\":\"id\",\"build\":{\"path\":\"s3://bkt/in.parquet\",\"key\":\"id\"}}";
    const prepare = "{\"operation\":\"prepare_aggregate\"," ++ in ++ "," ++ count;
    // What the preparation of an aligned join gives its worker.
    const prepared = try service.handle(t.io, a, released, prepare ++ ",\"plan_version\":1,\"workers\":1," ++ join ++ "}", &r.pool, null);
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
    const Kind = struct { []const u8, struct { answers: bool = true, rows: bool = false, trace: bool = false, over: bool = false } };
    const marker = "what was there before";
    for ([_]Kind{
        .{ "{\"operation\":\"capabilities\"", .{ .over = true } },
        .{ "{" ++ in, .{ .rows = true } },
        .{ "{" ++ in ++ ",\"select\":\"id\",\"filter\":\"id > 2\"", .{ .rows = true } },
        .{ "{" ++ in ++ ",\"row_groups\":[[0,1]]", .{ .rows = true } },
        .{ "{" ++ in ++ "," ++ join, .{ .answers = false } },
        .{ "{\"sql\":\"SELECT id FROM 's3://bkt/in.parquet'\"", .{ .trace = true } },
        .{ "{" ++ in ++ "," ++ count, .{ .trace = true } },
        .{ "{" ++ in ++ ",\"group_by\":\"id\"", .{ .trace = true } },
        .{ "{" ++ in ++ "," ++ count ++ ",\"group_by\":\"id\"", .{ .trace = true } },
        .{ "{" ++ in ++ "," ++ count ++ ",\"row_groups\":[[0,1]]", .{ .trace = true } },
        .{ "{" ++ in ++ ",\"plan_version\":1,\"plan\":{\"aggregate\":true,\"calls\":[{\"func\":\"sum\",\"arg\":{\"column\":\"id\"},\"where\":null,\"alias\":\"_a0\",\"default_name\":null}]}", .{ .trace = true } },
        .{ "{" ++ in ++ ",\"plan_version\":2,\"plan\":{\"aggregate\":true,\"nodes\":[[\"col\",\"id\"]],\"calls\":[{\"func\":\"sum\",\"arg\":0,\"alias\":\"_a0\"}]}", .{ .trace = true } },
        .{ prepare ++ ",\"plan_version\":1", .{ .over = true } },
        .{ prepare ++ ",\"plan_version\":2", .{ .over = true } },
        .{ prepare ++ ",\"plan_version\":1,\"workers\":1," ++ join, .{ .over = true } },
        .{ "{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{" ++ in ++ "," ++ count ++ "}", .{ .trace = true } },
        .{ "{\"operation\":\"partial_join_aggregate\",\"plan_version\":1,\"partial\":{" ++ in ++ ",\"row_groups\":[[0,1]]," ++ count ++ "," ++ join ++ "}", .{ .trace = true } },
        .{ aligned, .{ .trace = true } },
        .{ worker_part, .{ .trace = true } },
        .{ prepare_part, .{ .trace = true } },
    }) |kind| {
        errdefer std.debug.print("{s}\n", .{kind[0]});
        const plain = try service.handle(t.io, a, released, try std.mem.concat(a, u8, &.{ kind[0], "}" }), &r.pool, oldest);
        errdefer std.debug.print("{s}\n", .{plain});
        try t.expectEqual(kind[1].answers, !std.mem.startsWith(u8, plain, "{\"error\""));
        for ([_]struct { []const u8, []const u8, bool }{
            .{ "output_url", local, kind[1].rows },
            .{ "output_url", "s3://bkt/there.parquet", kind[1].rows },
            .{ "profile_url", "s3://bkt/there.parquet", kind[1].trace },
        }) |target| for ([_][]const u8{ "", ",\"max_result_bytes\":10" }) |small| for ([_]bool{ false, true }) |columns| {
            try tmp.dir.writeFile(t.io, .{ .sub_path = "there.parquet", .data = marker });
            try r.server.serveBytes("there.parquet", marker);
            const before = try a.dupe(u8, r.server.object("there.parquet").?.etag);
            const body = try std.fmt.allocPrint(a, "{s},\"{s}\":\"{s}\"{s}}}", .{ kind[0], target[0], target[1], small });
            const over = kind[1].over and target[0][0] == 'p';
            var taken: Taken = .{ .arena = a };
            const got = try service.handleWithColumns(t.io, a, released, body, &r.pool, oldest, null, if (columns) taken.columns() else null);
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
    const released: std.process.Environ = .{ .block = .{ .slice = r.env[1..] } };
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
            const got = try service.handle(t.io, a, released, body, &r.pool, null);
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
            try t.expectStringStartsWith(try service.handle(t.io, a, .{ .block = .{ .slice = lines } }, case[0], &pool, null), case[1]);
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

    for ([_][*:0]const u8{ "ZPQ_ENGINE=today", "ZPQ_ENGINE=spine" }, 0..) |engine, idx| {
        const out_name = try std.fmt.allocPrint(a, "repaired_{d}.parquet", .{idx});
        const out_path = try std.fmt.allocPrint(a, "{s}/{s}", .{ dir, out_name });
        const req = try std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}\"],\"scan_all\":true,\"output_url\":\"{s}\"}}", .{ in_path, out_path });
        const resp = try said(a, &pool, engine, req);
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
        const got = try ask(a, &pool, engine, check_sql);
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
        const resp = try service.handle(t.io, a, empty_env, case.body, &pool, null);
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
        const resp = try service.handle(t.io, a, env, "{\"inputs\":[\"abfss://c@acct.dfs.core.windows.net/file.parquet\"],\"aggregate\":\"count(*)\"}", &pool, null);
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
        const resp = try service.handle(t.io, a, env, "{\"inputs\":[\"az://my-container/file.parquet\"],\"aggregate\":\"count(*)\"}", &pool, null);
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
        const resp = try service.handle(t.io, a, empty_env, case.body, &pool, null);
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

/// Columnar sink matching `today`'s `engine.ColumnarSink` for row-group parity checks.
const TodayTaken = struct {
    arena: std.mem.Allocator,
    names: []const u8 = "",
    rows: usize = 0,

    fn sink(self: *TodayTaken) zpq.engine.ColumnarSink {
        return .{ .ctx = self, .schema_fn = onSchema, .batch_fn = onBatch };
    }

    fn onSchema(ctx: *anyopaque, cols: []const zpq.core.expr.agg.OutputCol) anyerror!void {
        const self: *TodayTaken = @ptrCast(@alignCast(ctx));
        var names: std.ArrayList([]const u8) = .empty;
        for (cols) |col| try names.append(self.arena, try self.arena.dupe(u8, col.name));
        self.names = try std.mem.join(self.arena, " ", names.items);
    }

    fn onBatch(ctx: *anyopaque, _: []const zpq.core.expr.agg.OutputCol, lo: usize, hi: usize) anyerror!void {
        const self: *TodayTaken = @ptrCast(@alignCast(ctx));
        self.rows += hi - lo;
    }
};

test "row_groups routes to the new engine with parity across aggregates, writes, Arrow, duplicates, and S3" {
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

    // Default engine (no ZPQ_ENGINE) now serves top-level row_groups on spine.
    {
        const resp = try service.handle(t.io, a, .empty, full_in ++ "\"row_groups\":[[0,2]]," ++ agg ++ ",\"profile\":true}", &pool, null);
        const obj = (try std.json.parseFromSliceLeaky(std.json.Value, a, resp, .{ .parse_numbers = false })).object;
        try t.expect(obj.get("ok").?.bool);
        try t.expectEqualStrings("spine", obj.get("profile").?.object.get("meta").?.object.get("engine").?.string);
    }

    // Scalar and grouped aggregate parity (values and counters) at 1 and 3 workers, plus union of slices == whole file.
    for ([_][]const u8{
        full_in ++ "\"row_groups\":[[0,8]]," ++ agg ++ "}",
        full_in ++ "\"row_groups\":[[0,3]]," ++ agg ++ "}",
        full_in ++ "\"row_groups\":[[3,7]]," ++ agg ++ ",\"parallelism\":3}",
        full_in ++ "\"row_groups\":[[3,3]]," ++ agg ++ "}",
        full_in ++ "\"row_groups\":[[8,8]]," ++ agg ++ "}",
        full_in ++ "\"row_groups\":[[1,3,4]]," ++ agg ++ ",\"filter\":\"n > 100\"}",
        full_in ++ "\"row_groups\":[[0,4]]," ++ agg ++ ",\"trust_stats\":true}",
        full_in ++ "\"row_groups\":[[0,4]]," ++ agg ++ ",\"scan_all\":true,\"filter\":\"n > 100\"}",
        full_in ++ "\"row_groups\":null," ++ agg ++ "}",
        full_in ++ "\"row_groups\":[null]," ++ agg ++ "}",
        full_in ++ "\"row_groups\":[[0,3]],\"group_by\":\"b\",\"aggregate\":\"count(*) AS c, sum(n) AS sn\"}",
        full_in ++ "\"row_groups\":[[3,3]],\"group_by\":\"b\",\"aggregate\":\"count(*) AS c, sum(n) AS sn\"}",
        dup_in ++ "\"row_groups\":[[0,2],[5,8]]," ++ agg ++ "}",
        dup_in ++ "\"row_groups\":[[0,3],[2,5]]," ++ agg ++ ",\"parallelism\":3}",
        dup_in ++ "\"row_groups\":[null,[0,1]]," ++ agg ++ "}",
    }) |body| {
        errdefer std.debug.print("agg body: {s}\n", .{body});
        const old = try said(a, &pool, "ZPQ_ENGINE=today", body);
        const new = try said(a, &pool, "ZPQ_ENGINE=spine", body);
        for ([_][]const u8{
            "ok",           "files_in",      "rows_in",           "rows_scanned",
            "rows_matched", "row_groups_in", "row_groups_pruned", "bytes_in",
        }) |field| try t.expectEqualStrings(try json(a, old.get(field)), try json(a, new.get(field)));
        for ([_]std.json.ObjectMap{ old, new }) |one| if (one.get("agg")) |rows| if (rows == .array)
            std.mem.sort(std.json.Value, rows.array.items, a, byText);
        try t.expectEqualStrings(try json(a, old.get("agg")), try json(a, new.get("agg")));
    }

    // Union of disjoint slices (whole-group and fractional) equals the whole file.
    const whole_agg = (try said(a, &pool, "ZPQ_ENGINE=spine", full_in ++ agg ++ "}")).get("agg").?.object;
    for ([_][]const []const u8{
        &.{ "[0,2]", "[2,5]", "[5,8]" },
        &.{ "[0,1,3]", "[1,2,3]", "[2,3,3]" },
    }) |slices| {
        var total_c: i64 = 0;
        var total_cn: i64 = 0;
        var total_sn: i64 = 0;
        for (slices) |slice| {
            const body = try std.fmt.allocPrint(a, "{s}\"row_groups\":[{s}],{s}}}", .{ full_in, slice, agg });
            const got = (try said(a, &pool, "ZPQ_ENGINE=spine", body)).get("agg").?.object;
            total_c += try std.fmt.parseInt(i64, got.get("c").?.number_string, 10);
            total_cn += try std.fmt.parseInt(i64, got.get("cn").?.number_string, 10);
            if (got.get("sn").? == .number_string) total_sn += try std.fmt.parseInt(i64, got.get("sn").?.number_string, 10);
        }
        try t.expectEqual(try std.fmt.parseInt(i64, whole_agg.get("c").?.number_string, 10), total_c);
        try t.expectEqual(try std.fmt.parseInt(i64, whole_agg.get("cn").?.number_string, 10), total_cn);
        try t.expectEqual(try std.fmt.parseInt(i64, whole_agg.get("sn").?.number_string, 10), total_sn);
    }

    // Write parity (plain copy, filtered, columns, select, empty slice, duplicate input) and union of written slices.
    for ([_][]const u8{
        "\"row_groups\":[[0,3]]",
        "\"row_groups\":[[1,4]],\"filter\":\"n > 100\"",
        "\"row_groups\":[[2,6]],\"columns\":[\"n\",\"b\"]",
        "\"row_groups\":[[0,2]],\"select\":\"n, n + 1 AS m\"",
        "\"row_groups\":[[3,3]]",
        "\"row_groups\":[[0,2],[6,8]]",
    }, 0..) |spec, idx| {
        const prefix = if (idx == 5) dup_in else full_in;
        var rows: [2][]u8 = undefined;
        var replies: [2]std.json.ObjectMap = undefined;
        for ([_][*:0]const u8{ "ZPQ_ENGINE=today", "ZPQ_ENGINE=spine" }, &rows, &replies, 0..) |eng, *row_out, *rep, ei| {
            const out_path = try std.fs.path.join(a, &.{ dir, try std.fmt.allocPrint(a, "rg-{d}-{d}.parquet", .{ idx, ei }) });
            const body = try std.fmt.allocPrint(a, "{s}{s},\"output_url\":\"{s}\"}}", .{ prefix, spec, out_path });
            rep.* = try said(a, &pool, eng, body);
            row_out.* = try ask(a, &pool, "ZPQ_ENGINE=spine", try std.fmt.allocPrint(a, "{{\"sql\":\"SELECT * FROM '{s}'\"}}", .{out_path}));
        }
        errdefer std.debug.print("write spec: {s}\n", .{spec});
        for ([_][]const u8{
            "ok",           "files_in",      "rows_in",
            "rows_matched", "row_groups_in", "bytes_in",
        }) |field| try t.expectEqualStrings(try json(a, replies[0].get(field)), try json(a, replies[1].get(field)));
        try t.expect(replies[1].contains("row_groups_kept"));
        const scanned = try std.fmt.parseInt(u64, replies[1].get("rows_scanned").?.number_string, 10);
        const matched = try std.fmt.parseInt(u64, replies[1].get("rows_matched").?.number_string, 10);
        const total = try std.fmt.parseInt(u64, replies[1].get("rows_in").?.number_string, 10);
        try t.expect(matched <= scanned and scanned <= total);
        try t.expectEqualStrings(rows[0], rows[1]);
    }

    // Written union check: concatenate [0,2], [2,5], [5,8] row counts via a 0-RG output file test too.
    const empty_out = try std.fs.path.join(a, &.{ dir, "rg-empty.parquet" });
    _ = try said(a, &pool, "ZPQ_ENGINE=spine", try std.fmt.allocPrint(a, "{s}\"row_groups\":[[3,3]],\"output_url\":\"{s}\"}}", .{ full_in, empty_out }));
    var slice_paths: [3][]const u8 = undefined;
    for ([_][]const u8{ "[0,2]", "[2,5]", "[5,8]" }, &slice_paths, 0..) |slice, *sp, i| {
        sp.* = try std.fs.path.join(a, &.{ dir, try std.fmt.allocPrint(a, "rg-part-{d}.parquet", .{i}) });
        const body = try std.fmt.allocPrint(a, "{s}\"row_groups\":[{s}],\"output_url\":\"{s}\"}}", .{ full_in, slice, sp.* });
        _ = try said(a, &pool, "ZPQ_ENGINE=spine", body);
    }
    const union_sql = try std.fmt.allocPrint(a, "{{\"sql\":\"SELECT count(*) AS c, sum(n) AS sn FROM '{s}/rg-part-*.parquet'\"}}", .{dir});
    const union_got = (try std.json.parseFromSliceLeaky(std.json.Value, a, try ask(a, &pool, "ZPQ_ENGINE=spine", union_sql), .{ .parse_numbers = false })).object;
    const union_row = (try std.json.parseFromSliceLeaky(std.json.Value, a, union_got.get("ndjson").?.string, .{ .parse_numbers = false })).object;
    try t.expectEqualStrings(whole_agg.get("c").?.number_string, union_row.get("c").?.number_string);
    try t.expectEqualStrings(whole_agg.get("sn").?.number_string, union_row.get("sn").?.number_string);

    // Arrow columnar parity (row scan, grouped aggregate, empty slice) and union of slices == whole file.
    for ([_][]const u8{
        full_in ++ "\"row_groups\":[[0,3]],\"columns\":[\"n\",\"b\"],\"filter\":\"n > 100\"}",
        full_in ++ "\"row_groups\":[[1,4]],\"group_by\":\"b\",\"aggregate\":\"count(*) AS c\"}",
        full_in ++ "\"row_groups\":[[3,3]],\"columns\":[\"n\"]}",
        dup_in ++ "\"row_groups\":[[0,2],[5,8]],\"columns\":[\"n\"]}",
    }) |body| {
        errdefer std.debug.print("arrow body: {s}\n", .{body});
        var old_taken: TodayTaken = .{ .arena = a };
        var new_taken: Taken = .{ .arena = a };
        const old_env = [1:null]?[*:0]const u8{"ZPQ_ENGINE=today"};
        const new_env = [1:null]?[*:0]const u8{"ZPQ_ENGINE=spine"};
        try t.expectEqualStrings("{}", try service.handleWithColumns(t.io, a, .{ .block = .{ .slice = &old_env } }, body, &pool, null, null, .{ .today = old_taken.sink(), .spine = undefined }));
        try t.expectEqualStrings("{}", try service.handleWithColumns(t.io, a, .{ .block = .{ .slice = &new_env } }, body, &pool, null, null, new_taken.columns()));
        try t.expectEqual(old_taken.rows, new_taken.rows);
        try t.expectEqualStrings(old_taken.names, new_taken.names);
    }
    var arrow_union: usize = 0;
    for ([_][]const u8{ "[0,2]", "[2,5]", "[5,8]" }) |slice| {
        var taken: Taken = .{ .arena = a };
        const env = [1:null]?[*:0]const u8{"ZPQ_ENGINE=spine"};
        const body = try std.fmt.allocPrint(a, "{s}\"row_groups\":[{s}],\"columns\":[\"n\"]}}", .{ full_in, slice });
        try t.expectEqualStrings("{}", try service.handleWithColumns(t.io, a, .{ .block = .{ .slice = &env } }, body, &pool, null, null, taken.columns()));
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
        const old = try said(a, &pool, "ZPQ_ENGINE=today", case.body);
        const new = try said(a, &pool, "ZPQ_ENGINE=spine", case.body);
        try t.expectEqualStrings(old.get("reason").?.string, new.get("reason").?.string);
        try t.expectEqualStrings("RowGroupOutOfRange", new.get("reason").?.string);
        try t.expectEqualStrings(case.input, new.get("input").?.string);
    }

    // Local glob beside row_groups is opened literally (not expanded), matching 0.6.4.
    const local_glob = try std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}/rg-part-*.parquet\"],\"row_groups\":[[0,1]],{s}}}", .{ dir, agg });
    const old_glob = try said(a, &pool, "ZPQ_ENGINE=today", local_glob);
    const new_glob = try said(a, &pool, "ZPQ_ENGINE=spine", local_glob);
    try t.expectEqualStrings(old_glob.get("reason").?.string, new_glob.get("reason").?.string);
    try t.expectEqualStrings("OpenFailed", new_glob.get("reason").?.string);

    // S3 parity: slice, duplicate URL with different ranges, out-of-range, output_url, and literal pattern.
    var s3_srv: zpq.io.fake_s3.FakeS3 = undefined;
    try s3_srv.start(t.allocator);
    defer s3_srv.deinit();
    const full_bytes = try std.Io.Dir.cwd().readFileAlloc(t.io, full, a, .unlimited);
    try s3_srv.serveBytes("full.parquet", full_bytes);
    const ep = try std.fmt.allocPrintSentinel(a, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{s3_srv.port}, 0);
    const s3_url = "s3://bkt/full.parquet";
    const s3_in = "{\"inputs\":[\"" ++ s3_url ++ "\"],";
    const s3_dup = "{\"inputs\":[\"" ++ s3_url ++ "\",\"" ++ s3_url ++ "\"],";
    const s3_cases = [_][]const u8{
        s3_in ++ "\"row_groups\":[[0,3]]," ++ agg ++ "}",
        s3_dup ++ "\"row_groups\":[[0,2],[5,8]]," ++ agg ++ "}",
        s3_in ++ "\"row_groups\":[[3,3]]," ++ agg ++ "}",
        s3_in ++ "\"row_groups\":[[0,2]],\"output_url\":\"s3://bkt/out.parquet\"}",
        s3_in ++ "\"row_groups\":[[6,9]]," ++ agg ++ "}",
        "{\"inputs\":[\"s3://bkt/f*.parquet\"],\"row_groups\":[[0,1]]," ++ agg ++ "}",
    };
    for (s3_cases) |body| {
        errdefer std.debug.print("s3 body: {s}\n", .{body});
        const old_env = [_:null]?[*:0]const u8{ "ZPQ_ENGINE=today", "AWS_ACCESS_KEY_ID=fake", "AWS_SECRET_ACCESS_KEY=sk", "AWS_REGION=us-east-1", ep };
        const new_env = [_:null]?[*:0]const u8{ "ZPQ_ENGINE=spine", "AWS_ACCESS_KEY_ID=fake", "AWS_SECRET_ACCESS_KEY=sk", "AWS_REGION=us-east-1", ep };
        const old_raw = try service.handle(t.io, a, .{ .block = .{ .slice = &old_env } }, body, &pool, null);
        const new_raw = try service.handle(t.io, a, .{ .block = .{ .slice = &new_env } }, body, &pool, null);
        const old = (try std.json.parseFromSliceLeaky(std.json.Value, a, old_raw, .{ .parse_numbers = false })).object;
        const new = (try std.json.parseFromSliceLeaky(std.json.Value, a, new_raw, .{ .parse_numbers = false })).object;
        const is_s3_write = std.mem.indexOf(u8, body, "\"output_url\"") != null;
        for ([_][]const u8{ "ok", "reason", "files_in", "rows_in", "rows_matched", "row_groups_in" }) |field|
            try t.expectEqualStrings(try json(a, old.get(field)), try json(a, new.get(field)));
        if (old.get("input") != null) {
            try t.expectEqualStrings(try json(a, old.get("input")), try json(a, new.get("input")));
        } else if (new.get("reason") != null) {
            try t.expectEqualStrings("s3://bkt/f*.parquet", new.get("input").?.string);
        }
        if (!is_s3_write) {
            try t.expectEqualStrings(try json(a, old.get("bytes_in")), try json(a, new.get("bytes_in")));
            try t.expectEqualStrings(try json(a, old.get("rows_scanned")), try json(a, new.get("rows_scanned")));
        } else {
            try t.expectEqualStrings(try std.fmt.allocPrint(a, "{d}", .{full_bytes.len}), new.get("bytes_in").?.number_string);
        }
        if (old.get("agg") != null) try t.expectEqualStrings(try json(a, old.get("agg")), try json(a, new.get("agg")));
    }

    // S3 Piece.version mismatch returns SourceChanged naming the S3 URL.
    {
        const s3_env = [_:null]?[*:0]const u8{
            "AWS_ACCESS_KEY_ID=fake",
            "AWS_SECRET_ACCESS_KEY=sk",
            "AWS_REGION=us-east-1",
            ep,
        };
        var tr: spine.Transport = .{
            .gpa = t.allocator,
            .io = t.io,
            .env = .{ .block = .{ .slice = &s3_env } },
            .known = pool.metaCache(),
        };
        defer tr.deinit();
        var diag: zpq.core.diag.Diag = .{};
        var q: spine.Query = undefined;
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
        const text = try service.handle(t.io, a, .{ .block = .{ .slice = &env } }, body, &pool, null);
        errdefer std.debug.print("{s}\n{s}\n", .{ body, text });
        try t.expectStringStartsWith(text, "{\"ok\":true");
    }
}
