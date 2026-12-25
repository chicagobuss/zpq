//! What a coordinator of zpq 0.6 asks, and that it gets the answer that 0.6.4 gave.

const std = @import("std");
const t = std.testing;
const service = @import("handler.zig");
const zpq = @import("zpq");

/// The answer without what no two runs have in common, its rows in an order of their own.
fn ask(a: std.mem.Allocator, pool: *service.PersistentPool, engine: [*:0]const u8, body: []const u8) !std.json.Value {
    return askIn(a, pool, &[1:null]?[*:0]const u8{engine}, body);
}
fn askIn(a: std.mem.Allocator, pool: *service.PersistentPool, env: [:null]const ?[*:0]const u8, body: []const u8) !std.json.Value {
    const engine = env[0].?;
    const text = try service.handle(t.io, a, .{ .block = .{ .slice = env } }, body, pool, null);
    errdefer std.debug.print("{s} {s}\n", .{ engine, text });
    var value = try std.json.parseFromSliceLeaky(std.json.Value, a, text, .{ .parse_numbers = false });
    if (value.object.get("ok") != null) try t.expectEqualStrings(std.mem.span(engine)["ZPQ_ENGINE=".len..], value.object.get("engine").?.string);
    for ([_][]const u8{ "engine", "profile" }) |name| _ = value.object.orderedRemove(name);
    for (value.object.keys(), value.object.values()) |name, *one| if (std.mem.endsWith(u8, name, "_ns") or std.mem.endsWith(u8, name, "_ms")) {
        one.* = .null;
    };
    if (value.object.getPtr("membership")) |told| try told.object.put(a, "us", .null);
    if (value.object.get("agg")) |rows| if (rows == .array) std.mem.sort(std.json.Value, rows.array.items, a, byText);
    return value;
}
fn byText(a: std.mem.Allocator, x: std.json.Value, y: std.json.Value) bool {
    return std.mem.lessThan(u8, json(a, x) catch return false, json(a, y) catch return false);
}
fn json(a: std.mem.Allocator, value: std.json.Value) ![]const u8 {
    return std.json.Stringify.valueAlloc(a, value, .{});
}

/// What 0.6.4 answered to all kinds of requests that its coordinators send, and to damaged ones. One a line: the request,
/// and the answer without times and counts of work.
const recorded = "ci/fixtures/lambda/worker_requests_064.jsonl";

test "requests of a 0.6 coordinator have the answers that 0.6.4 gave" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    var lines = std.mem.tokenizeScalar(u8, try std.Io.Dir.cwd().readFileAlloc(t.io, recorded, a, .unlimited), '\n');
    var unlike: u32 = 0;
    while (lines.next()) |line| {
        const case = (try std.json.parseFromSliceLeaky(std.json.Value, a, line, .{ .parse_numbers = false })).array.items;
        const new = (try ask(a, &pool, "ZPQ_ENGINE=spine", try json(a, case[0]))).object;
        const old = case[1].object;
        const same = for (old.keys(), old.values()) |name, *value| {
            if (std.mem.eql(u8, name, "agg") and value.* == .array) std.mem.sort(std.json.Value, value.array.items, a, byText);
            if (!std.mem.eql(u8, try json(a, value.*), try json(a, new.get(name) orelse break false))) break false;
        } else new.contains("error") == old.contains("error");
        if (same) continue;
        unlike += 1;
        std.debug.print("{s}\nnow {s}\n", .{ line, try json(a, .{ .object = new }) });
    }
    try t.expectEqual(0, unlike);
}

test "what a part asks for counts towards the memory that it may have, but not the versions of its files" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const start = "\"plan_version\":1,\"operation\":\"partial_aggregate\",\"partial\":{\"inputs\":[\"ci/fixtures/parquet/full_match.parquet\"],\"aggregate\":\"count(*) AS n\",";
    var versions: std.Io.Writer.Allocating = .init(a);
    try versions.writer.writeAll(start ++ "\"source_snapshots\":{\"k\":{\"etag\":\"\",\"size\":0}");
    for (0..60_000) |i| try versions.writer.print(",\"k{d}\":{{\"etag\":\"e{d}\",\"size\":{d}}}", .{ i, i, i });
    try versions.writer.writeAll("}}}");
    var filter: std.Io.Writer.Allocating = .init(a);
    try filter.writer.writeAll(start ++ "\"filter\":\"n >= 0 OR n IN (0");
    for (1..60_000) |i| try filter.writer.print(",{d}", .{i});
    try filter.writer.writeAll(")\"}}");
    // The first is one reference to a request that is there anyway: a map of its own would take 2.6 MB more.
    for ([_]struct { usize, []const u8, []const u8, []const u8 }{
        .{ 2 << 20, versions.written(), "agg", "{\"_a0\":1600}" },
        .{ 2 << 20, filter.written(), "reason", "\"ExceededMemoryBudget\"" },
        .{ 64 << 20, filter.written(), "agg", "{\"_a0\":1280}" },
    }) |case| {
        const got = try ask(a, &pool, "ZPQ_ENGINE=spine", try std.fmt.allocPrint(a, "{{\"max_memory\":{d},{s}", .{ case[0], case[1] }));
        errdefer std.debug.print("{s}\n", .{json(a, got) catch ""});
        try t.expectEqualStrings(case[3], try json(a, got.object.get(case[2]) orelse return error.Missing));
    }
}

test "a file in a store has to be the one that the preparation saw" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var server: zpq.io.fake_s3.FakeS3 = undefined;
    try server.start(t.allocator);
    defer server.deinit();
    const env = [_:null]?[*:0]const u8{
        "ZPQ_ENGINE=spine",                                                                           "AWS_ACCESS_KEY_ID=fake-access",
        "AWS_REGION=us-east-1",                                                                       "AWS_SECRET_ACCESS_KEY=sk",
        try std.fmt.allocPrintSentinel(a, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{server.port}, 0),
    };
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const path = "s3://bkt/one.parquet";
    try server.serveBytes("one.parquet", try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/filtered_records_ordered.parquet", a, .unlimited));
    const inputs = "\"plan_version\":1,\"inputs\":[\"" ++ path ++ "\"]";
    const made = (try askIn(a, &pool, &env, "{\"operation\":\"prepare_aggregate\"," ++ inputs ++ ",\"aggregate\":\"count(*) AS n, sum(k) AS s\"}")).object;
    const plan = try json(a, made.get("plan").?);
    const seen = try json(a, made.get("source_snapshots").?);
    const version = made.get("source_snapshots").?.object.get(path).?.object;
    const etag = version.get("etag").?.string;
    try t.expect(etag.len > 0 and std.mem.indexOfScalar(u8, etag, '"') == null);

    const changed = "{\"error\":\"engine\",\"reason\":\"InputChanged\",\"input\":\"" ++ path ++ "\",\"cause\":\"InputChanged\"}";
    const other_size = try std.fmt.allocPrint(a, "{{\"" ++ path ++ "\":{{\"etag\":\"{s}\",\"size\":5}}}}", .{etag});
    const any = "{\"" ++ path ++ "\":{\"etag\":\"\",\"size\":0}}";
    for ([_]struct { []const u8, ?[]const u8 }{
        .{ seen, null },
        .{ any, null },
        .{ "{}", changed },
        .{ other_size, changed },
        .{ "[]", "{\"error\":\"bad_json\",\"reason\":\"BadFieldType\",\"field\":\"source_snapshots\"}" },
    }) |case| {
        const got = try askIn(a, &pool, &env, try std.fmt.allocPrint(a, "{{{s},\"plan\":{s},\"source_snapshots\":{s}}}", .{ inputs, plan, case[0] }));
        if (case[1]) |refusal| {
            try t.expectEqualStrings(refusal, try json(a, got));
        } else try t.expect(got.object.get("source_snapshots_checked").?.bool);
    }
    // Without versions a part says which ones it read.
    const part = try askIn(a, &pool, &env, "{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{\"inputs\":[\"" ++ path ++ "\"],\"aggregate\":\"count(*) AS n\"}}");
    try t.expectEqualStrings(seen, try json(a, part.object.get("source_snapshots").?));

    try server.serveBytes("one.parquet", try std.Io.Dir.cwd().readFileAlloc(t.io, "ci/fixtures/parquet/count_certificate_plain.parquet", a, .unlimited));
    const late = try askIn(a, &pool, &env, try std.fmt.allocPrint(a, "{{{s},\"plan\":{s},\"source_snapshots\":{s}}}", .{ inputs, plan, seen }));
    try t.expectEqualStrings(changed, try json(a, late));
}

test "workers agree on the types of files that store a column as different ones" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const folder = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    const engine = "ZPQ_ENGINE=spine";
    var files: [2][]const u8 = undefined;
    for (&files, [_][]const u8{ "id AS k", "id * 1.5 AS k" }, 0..) |*file, select, i| {
        file.* = try std.fmt.allocPrint(a, "{s}/{d}.parquet", .{ folder, i });
        const wrote = try ask(a, &pool, engine, try std.fmt.allocPrint(a, "{{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],\"select\":\"{s}\",\"output_url\":\"{s}\"}}", .{ select, file.* }));
        try t.expect(wrote.object.contains("ok"));
    }
    const fold = "\"aggregate\":\"count(*) AS n\",\"group_by\":\"k\"";
    const made = (try ask(a, &pool, engine, try std.fmt.allocPrint(a, "{{\"operation\":\"prepare_aggregate\",\"plan_version\":1,\"inputs\":[\"{s}/*.parquet\"],{s}}}", .{ folder, fold }))).object;
    try t.expectEqual(2, made.get("inputs").?.array.items.len);
    const plan = made.get("plan").?;
    try t.expect(plan.object.contains("settled"));
    // Each of a worker that knows one file only, and still their keys are numbers of one kind.
    for (files) |file| {
        const got = try ask(a, &pool, engine, try std.fmt.allocPrint(a, "{{\"inputs\":[\"{s}\"],\"plan_version\":1,\"plan\":{s}}}", .{ file, try json(a, plan) }));
        errdefer std.debug.print("{s}\n", .{json(a, got) catch ""});
        const rows = got.object.get("agg").?.array.items;
        try t.expectEqual(6, rows.len);
        for (rows) |row| try t.expect(std.mem.indexOfScalar(u8, row.object.get("_g0").?.number_string, '.') != null);
    }
}

test "parts by keys of two kinds go together only if equal values are written alike" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var pool: service.PersistentPool = .sized(256 << 20);
    defer pool.deinit();
    // What 0.6.4 writes for each of them, always with this fingerprint. A coordinator compares only these two things.
    const of_064 = "215865bb";
    const seconds = [_][]const u8{ "[0,1000,2000]", "[0,1000000,2000000]", "[0,1000000000,2000000000]" };
    const Case = struct { []const u8, []const u8 };
    const cases = [_]Case{
        .{ "i32", "[0,1,2]" },                   .{ "i64", "[0,1,2]" },                .{ "u8", "[0,1,2]" },
        .{ "f32", "[0,0.10000000149011612,1]" }, .{ "f64", "[0,0.1,1]" },              .{ "boolean", "[false,null,true]" },
        .{ "date", "[0,1,2]" },                  .{ "text", "[\"0\",\"1\",\"1.0\"]" }, .{ "ts_ms", seconds[0] },
        .{ "ts_us", seconds[1] },                .{ "ts_ns", seconds[2] },             .{ "utc_ms", seconds[0] },
        .{ "utc_us", seconds[1] },               .{ "time_ms", seconds[0] },           .{ "time_us", seconds[1] },
        .{ "time_ns", seconds[2] },
    };
    var prints: [cases.len][]const u8 = undefined;
    for (cases, &prints) |case, *print| {
        const got = try ask(a, &pool, "ZPQ_ENGINE=spine", try std.fmt.allocPrint(a, "{{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{{\"inputs\":[\"ci/fixtures/parquet/key_kinds.parquet\"],\"aggregate\":\"count(*)\",\"group_by\":\"{s} AS k\"}}}}", .{case[0]}));
        errdefer std.debug.print("{s}: {s}\n", .{ case[0], json(a, got) catch "" });
        var keys: std.json.Array = .init(a);
        for (got.object.get("agg").?.array.items) |row| try keys.append(row.object.get("_g0").?);
        std.mem.sort(std.json.Value, keys.items, a, byText);
        try t.expectEqualStrings(case[1], try json(a, .{ .array = keys }));
        print.* = got.object.get("schema_fingerprint").?.string;
    }
    // One moment is another number in each unit, so times never go together with anything of another kind.
    const times = 8;
    for (prints[0..times]) |print| try t.expectStringStartsWith(print, of_064);
    for (prints[times..], times..) |print, i| for (prints[0..i]) |other| try t.expect(!std.mem.eql(u8, print, other));

    // Columns that are a DECIMAL differ already, by the scale too.
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const whole = try std.fmt.allocPrint(a, "{s}/whole.parquet", .{try tmp.dir.realPathFileAlloc(t.io, ".", a)});
    const wrote = try ask(a, &pool, "ZPQ_ENGINE=spine", try std.fmt.allocPrint(a, "{{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],\"select\":\"id AS value\",\"output_url\":\"{s}\"}}", .{whole}));
    try t.expect(wrote.object.contains("ok"));
    var others: [3][]const u8 = undefined;
    for ([_][]const u8{ whole, "ci/fixtures/parquet/legacy_decimal_s2.parquet", "ci/fixtures/parquet/legacy_decimal_s4.parquet" }, &others, 0..) |file, *print, i| {
        const got = try ask(a, &pool, "ZPQ_ENGINE=spine", try std.fmt.allocPrint(a, "{{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{{\"inputs\":[\"{s}\"],\"aggregate\":\"count(*)\",\"group_by\":\"value\"}}}}", .{file}));
        print.* = got.object.get("schema_fingerprint").?.string;
        for (others[0..i]) |other| try t.expect(!std.mem.eql(u8, print.*, other));
    }
}
