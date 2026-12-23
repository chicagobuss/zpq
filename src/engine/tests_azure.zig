//! End-to-end tests for native Azure Blob Storage support in zpq.

const std = @import("std");
const engine = @import("../engine.zig");
const frontend = @import("../frontend.zig");
const s3 = @import("../io/s3.zig");
const multipart_sink = @import("../io/multipart_sink.zig");
const meta_cache_mod = @import("../io/meta_cache.zig");
const fake_azure = @import("../io/fake_azure.zig");
const schema = @import("../core/schema.zig");
const thrift = @import("../core/thrift.zig");
const encoder = @import("../core/writer/encoder.zig");
const diag_mod = @import("../core/diag.zig");
const test_skip = @import("../test_skip.zig");
const test_query = @import("test_query.zig");
const types = @import("types.zig");

const testing = std.testing;

fn aggInt(v: anytype) i128 {
    return switch (v) {
        .i => |x| x,
        .dec => |d| d.v,
        else => unreachable,
    };
}

/// Build a valid multi-row-group Parquet file in memory with columns `id: INT64` and `grp: INT64`.
fn makeTestParquet(a: std.mem.Allocator, row_groups: usize, rows_per_rg: usize, id_offset: i64) ![]u8 {
    const id_elem: schema.SchemaElement = .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "id",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    const grp_elem: schema.SchemaElement = .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "grp",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    var root = id_elem;
    root.type = null;
    root.repetition_type = null;
    root.name = "root";
    root.num_children = 2;

    var meta: schema.FileMetaData = .{
        .version = 1,
        .schema = .empty,
        .num_rows = @intCast(row_groups * rows_per_rg),
        .row_groups = .empty,
        .created_by = null,
    };
    try meta.schema.append(a, root);
    try meta.schema.append(a, id_elem);
    try meta.schema.append(a, grp_elem);

    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(a, "PAR1");

    var cursor: i64 = id_offset;
    for (0..row_groups) |_| {
        const ids = try a.alloc(i64, rows_per_rg);
        const grps = try a.alloc(i64, rows_per_rg);
        for (0..rows_per_rg) |i| {
            ids[i] = cursor;
            grps[i] = @mod(cursor, 4);
            cursor += 1;
        }
        const id_enc = try encoder.encodeColumn(a, .{
            .values = .{ .i64 = .{ .values = ids } },
            .schema_elem = &id_elem,
            .path_in_schema = &.{"id"},
            .codec = .UNCOMPRESSED,
        });
        const grp_enc = try encoder.encodeColumn(a, .{
            .values = .{ .i64 = .{ .values = grps } },
            .schema_elem = &grp_elem,
            .path_in_schema = &.{"grp"},
            .codec = .UNCOMPRESSED,
        });

        var rg: schema.RowGroup = .{
            .columns = .empty,
            .total_byte_size = 0,
            .num_rows = @intCast(rows_per_rg),
        };
        const id_off = out.items.len;
        try out.appendSlice(a, id_enc.bytes);
        var id_cm = id_enc.meta;
        id_cm.path_in_schema = .empty;
        try id_cm.path_in_schema.append(a, "id");
        id_cm.data_page_offset += @intCast(id_off);
        try rg.columns.append(a, .{ .file_path = null, .file_offset = id_cm.data_page_offset, .meta_data = id_cm });
        rg.total_byte_size += id_cm.total_uncompressed_size;

        const grp_off = out.items.len;
        try out.appendSlice(a, grp_enc.bytes);
        var grp_cm = grp_enc.meta;
        grp_cm.path_in_schema = .empty;
        try grp_cm.path_in_schema.append(a, "grp");
        grp_cm.data_page_offset += @intCast(grp_off);
        try rg.columns.append(a, .{ .file_path = null, .file_offset = grp_cm.data_page_offset, .meta_data = grp_cm });
        rg.total_byte_size += grp_cm.total_uncompressed_size;

        try meta.row_groups.append(a, rg);
    }

    var footer: thrift.Writer = .init(a);
    try meta.write(&footer);
    try out.appendSlice(a, footer.bytes());
    var len_buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_buf, @intCast(footer.bytes().len), .little);
    try out.appendSlice(a, &len_buf);
    try out.appendSlice(a, "PAR1");
    return out.items;
}

test "Azure Blob: SharedKey auth, HEAD+bounded-range footer, aggregate and filter query" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const gpa = testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const pq = try makeTestParquet(a, 3, 100, 1); // ids 1..300, sum = 45150
    var fake: fake_azure.FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.account = "myacct";
    fake.auth_mode = .shared_key;
    fake.expected_shared_key = "dGVzdC1zaGFyZWQta2V5LWF6dXJlLTMxNDE1OTI2";
    try fake.putBlob("data", "dir/sample.parquet", pq, null);

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{
        ep,
        "AZURE_STORAGE_ACCOUNT=myacct",
        "AZURE_STORAGE_KEY=dGVzdC1zaGFyZWQta2V5LWF6dXJlLTMxNDE1OTI2",
    };
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
    const ctx: types.Context = .{ .gpa = gpa, .env = env, .io = testing.io };

    const args = try test_query.queryArgs(a, .{
        .inputs = &.{"az://data/dir/sample.parquet"},
        .aggregate = "count(*) AS n, sum(id) AS total",
        .filter = "id > 100",
    });
    var res = try engine.runQuery(ctx, args);
    defer res.deinit(gpa);
    try testing.expectEqual(@as(i128, 200), aggInt(res.aggregate.output.aggs[0].value));
    // sum(101..300) = 200 * 401 / 2 = 40100
    try testing.expectEqual(@as(i128, 40100), aggInt(res.aggregate.output.aggs[1].value));
    // Must NEVER send suffix range `bytes=-N` to Azure Blob Storage.
    try testing.expectEqual(@as(u32, 0), fake.suffix_rejections);
    try testing.expect(fake.heads >= 1);
    try testing.expect(fake.gets >= 1);
}

test "Azure Blob: IMDS Managed Identity token exchange and caching across queries" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const gpa = testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const pq = try makeTestParquet(a, 2, 50, 1); // 100 rows
    var fake: fake_azure.FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.auth_mode = .bearer;
    fake.expected_bearer = "imds-cached-bearer-token";
    fake.imds_token = "imds-cached-bearer-token";
    try fake.putBlob("ctr", "f.parquet", pq, null);

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const imds = try std.fmt.allocPrintSentinel(a, "AZURE_IMDS_ENDPOINT=http://127.0.0.1:{d}/metadata/identity/oauth2/token", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{
        ep,
        imds,
        "AZURE_STORAGE_ACCOUNT=testacct",
    };
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
    const ctx: types.Context = .{ .gpa = gpa, .env = env, .io = testing.io };

    for (0..2) |_| {
        const args = try test_query.queryArgs(a, .{
            .inputs = &.{"az://ctr/f.parquet"},
            .aggregate = "count(*) AS n",
        });
        var res = try engine.runQuery(ctx, args);
        defer res.deinit(gpa);
        try testing.expectEqual(@as(i128, 100), aggInt(res.aggregate.output.aggs[0].value));
    }
    // Cached process-wide: two full queries hit IMDS only once.
    try testing.expectEqual(@as(u32, 1), fake.imds_calls);
}

test "Azure Blob: MetaCache 304 HEAD revalidation and invalidation on overwrite" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const gpa = testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const pq1 = try makeTestParquet(a, 1, 40, 1);
    const pq2 = try makeTestParquet(a, 1, 60, 1);

    var fake: fake_azure.FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.auth_mode = .bearer;
    fake.expected_bearer = "static-bearer";
    try fake.putBlob("ctr", "cached.parquet", pq1, "\"0xETAG1\"");

    var cache: meta_cache_mod.MetaCache = undefined;
    cache.init(gpa, 16);
    defer cache.deinit();

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{
        ep,
        "AZURE_STORAGE_ACCOUNT=testacct",
        "AZURE_STORAGE_ACCESS_TOKEN=static-bearer",
    };
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
    const ctx: types.Context = .{ .gpa = gpa, .env = env, .io = testing.io, .meta_cache = &cache };

    // 1st query: cold HEAD + tail GET, inserts into MetaCache.
    const args1 = try test_query.queryArgs(a, .{ .inputs = &.{"az://ctr/cached.parquet"}, .aggregate = "count(*) AS n" });
    {
        var r1 = try engine.runQuery(ctx, args1);
        defer r1.deinit(gpa);
        try testing.expectEqual(@as(i128, 40), aggInt(r1.aggregate.output.aggs[0].value));
    }
    const gets_after_first = fake.gets;

    // 2nd query: HEAD If-None-Match -> 304 Not Modified, zero additional GETs for footer/count(*)!
    const args2 = try test_query.queryArgs(a, .{ .inputs = &.{"az://ctr/cached.parquet"}, .aggregate = "count(*) AS n" });
    {
        var r2 = try engine.runQuery(ctx, args2);
        defer r2.deinit(gpa);
        try testing.expectEqual(@as(i128, 40), aggInt(r2.aggregate.output.aggs[0].value));
    }
    try testing.expectEqual(@as(u32, 1), fake.not_modifieds);
    try testing.expectEqual(gets_after_first, fake.gets);

    // Overwrite blob with new ETag: HEAD If-None-Match returns 200 -> invalidates cache -> fetches new 60-row file.
    try fake.putBlob("ctr", "cached.parquet", pq2, "\"0xETAG2\"");
    const args3 = try test_query.queryArgs(a, .{ .inputs = &.{"az://ctr/cached.parquet"}, .aggregate = "count(*) AS n" });
    {
        var r3 = try engine.runQuery(ctx, args3);
        defer r3.deinit(gpa);
        try testing.expectEqual(@as(i128, 60), aggInt(r3.aggregate.output.aggs[0].value));
    }
}

test "Azure Blob: paginated List Blobs glob expansion preserves SAS and Azurite connection string" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const gpa = testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const pq = try makeTestParquet(a, 1, 10, 1);
    var fake: fake_azure.FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.account = "devstoreaccount1";
    fake.path_prefix = "/devstoreaccount1";
    fake.auth_mode = .shared_key;
    fake.expected_shared_key = "RWJ5OHZkTTAyeE5PY3F6bG9xZDJxQQ==";
    fake.list_page_size = 2;
    try fake.putBlob("bucket", "parts/p1.parquet", pq, null);
    try fake.putBlob("bucket", "parts/p2.parquet", pq, null);
    try fake.putBlob("bucket", "parts/p3.parquet", pq, null);
    try fake.putBlob("bucket", "parts/sub/nested.parquet", pq, null);
    try fake.putBlob("bucket", "parts/ignore.txt", "hi", null);

    const cs = try std.fmt.allocPrintSentinel(
        a,
        "AZURE_STORAGE_CONNECTION_STRING=DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=RWJ5OHZkTTAyeE5PY3F6bG9xZDJxQQ==;BlobEndpoint=http://127.0.0.1:{d}/devstoreaccount1;",
        .{fake.port},
        0,
    );
    const lines = [_:null]?[*:0]const u8{cs};
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };

    const expanded = try frontend.expandGlob(a, testing.io, "az://bucket/parts/*.parquet", env, null);
    try testing.expectEqual(@as(usize, 3), expanded.len);
    try testing.expectEqualStrings("az://bucket/parts/p1.parquet", expanded[0]);
    try testing.expectEqualStrings("az://bucket/parts/p2.parquet", expanded[1]);
    try testing.expectEqualStrings("az://bucket/parts/p3.parquet", expanded[2]);
    // 5 objects under prefix with page size 2 requires 3 List Blobs calls.
    try testing.expectEqual(@as(u32, 3), fake.lists);

    // Query across all expanded Azurite URLs via SharedKey connection string.
    const ctx: types.Context = .{ .gpa = gpa, .env = env, .io = testing.io };
    const args = try test_query.queryArgs(a, .{
        .inputs = expanded,
        .aggregate = "count(*) AS n",
    });
    var res = try engine.runQuery(ctx, args);
    defer res.deinit(gpa);
    try testing.expectEqual(@as(i128, 30), aggInt(res.aggregate.output.aggs[0].value));
}

test "Azure Blob: inline HTTPS SAS URL glob and read, plus Put Blob and Put Block + Put Block List" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const gpa = testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const pq = try makeTestParquet(a, 2, 25, 1); // 50 rows
    var fake: fake_azure.FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.auth_mode = .sas;
    fake.expected_sas = "sv=2023-11-03&sig=testsecret";
    try fake.putBlob("ctr", "in/a.parquet", pq, null);

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=testacct" };
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
    const ctx: types.Context = .{ .gpa = gpa, .env = env, .io = testing.io };

    // 1. Expand glob on native HTTPS URL with inline SAS and verify SAS is preserved on matches.
    const pat = "https://testacct.blob.core.windows.net/ctr/in/*.parquet?sv=2023-11-03&sig=testsecret";
    const matches = try frontend.expandGlob(a, testing.io, pat, env, null);
    try testing.expectEqual(@as(usize, 1), matches.len);
    try testing.expectEqualStrings("https://testacct.blob.core.windows.net/ctr/in/a.parquet?sv=2023-11-03&sig=testsecret", matches[0]);

    // 2. Write filtered Parquet directly to Azure Blob (small single Put Blob).
    const out_url = "https://testacct.blob.core.windows.net/ctr/out/small.parquet?sv=2023-11-03&sig=testsecret";
    const wargs = try test_query.queryArgs(a, .{
        .inputs = matches,
        .filter = "id <= 20",
        .output = out_url,
    });
    var wres = try engine.runQuery(ctx, wargs);
    defer wres.deinit(gpa);
    try testing.expectEqual(@as(i64, 20), wres.write.rows_matched);
    try testing.expectEqual(@as(u32, 1), fake.puts);

    // Read back the newly written Parquet blob.
    const rargs = try test_query.queryArgs(a, .{ .inputs = &.{out_url}, .aggregate = "count(*) AS n, sum(id) AS s" });
    var rres = try engine.runQuery(ctx, rargs);
    defer rres.deinit(gpa);
    try testing.expectEqual(@as(i128, 20), aggInt(rres.aggregate.output.aggs[0].value));
    try testing.expectEqual(@as(i128, 210), aggInt(rres.aggregate.output.aggs[1].value));

    // 3. Multi-block streaming upload via MultipartSink (Put Block + Put Block List) with 1 KiB blocks.
    const mp_url = try s3.Url.parse("https://testacct.blob.core.windows.net/ctr/out/multi.bin?sv=2023-11-03&sig=testsecret");
    const creds = try s3.Credentials.fromEnvForUrl(a, env, mp_url);
    const criteria = try s3.poolCriteria(a, creds, mp_url.bucket);
    var pool: s3.Pool(8) = undefined;
    try pool.init(gpa);
    defer pool.deinit();

    var sink = multipart_sink.MultipartSink.init(testing.io, gpa, a, creds, mp_url, &pool, criteria, .{
        .target_part_size = 1024,
        .max_bytes_in_flight = 4096,
    });
    defer sink.deinit();

    const payload = try a.alloc(u8, 3500);
    for (payload, 0..) |*b, i| b.* = @truncate(i * 31 + 7);
    try sink.push(payload[0..1500]);
    try sink.push(payload[1500..]);
    try sink.close();

    try testing.expectEqual(@as(u32, 4), fake.put_blocks);
    try testing.expectEqual(@as(u32, 1), fake.put_block_lists);
    const stored = (try fake.getBlobCopy(gpa, "ctr", "out/multi.bin")).?;
    defer gpa.free(stored);
    try testing.expectEqualSlices(u8, payload, stored);
}

test "Azure Blob: retries 503 ServerBusy, maps BlobNotFound, and redacts Azure secrets" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const gpa = testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const pq = try makeTestParquet(a, 1, 12, 1);
    var fake: fake_azure.FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.auth_mode = .bearer;
    fake.expected_bearer = "super-secret-azure-token-999";
    try fake.putBlob("ctr", "ok.parquet", pq, null);
    fake.fail_next_status = 503;
    fake.fail_next_code = "ServerBusy";
    fake.fail_next_count = 1;

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{
        ep,
        "AZURE_STORAGE_ACCOUNT=testacct",
        "AZURE_STORAGE_ACCESS_TOKEN=super-secret-azure-token-999",
    };
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
    const ctx: types.Context = .{ .gpa = gpa, .env = env, .io = testing.io };

    // Transient 503 ServerBusy is retried automatically and succeeds.
    const ok_args = try test_query.queryArgs(a, .{ .inputs = &.{"az://ctr/ok.parquet"}, .aggregate = "count(*) AS n" });
    {
        var ok_res = try engine.runQuery(ctx, ok_args);
        defer ok_res.deinit(gpa);
        try testing.expectEqual(@as(i128, 12), aggInt(ok_res.aggregate.output.aggs[0].value));
    }

    // Missing blob maps Azure `BlobNotFound` to `error.NoSuchKey` and formats `az://` diagnostic.
    var diag: diag_mod.Diag = .{};
    const miss_args = try test_query.queryArgs(a, .{ .inputs = &.{"az://ctr/missing.parquet"}, .aggregate = "count(*) AS n", .diag = &diag });
    try testing.expectError(error.NoSuchKey, engine.runQuery(ctx, miss_args));
    try testing.expect(diag.detail == .s3_request);
    const formatted = try std.fmt.allocPrint(a, "{f}", .{diag.detail.s3_request});
    try testing.expect(std.mem.indexOf(u8, formatted, "az://ctr/missing.parquet") != null);
    try testing.expect(std.mem.indexOf(u8, formatted, "BlobNotFound") != null);

    // Verify secret redaction in `s3.refusal` for Azure Bearer tokens and SAS signatures.
    const url = try s3.Url.parse("az://ctr/secret.parquet");
    const creds = try s3.Credentials.fromEnvForUrl(a, env, url);
    const r = s3.refusal(.GetObject, "ctr", "secret.parquet", .{
        .status = 403,
        .headers = &.{.{ .name = "x-ms-error-code", .value = "AuthenticationFailed" }},
        .body = "<Error><Code>AuthenticationFailed</Code><Message>bad Bearer super-secret-azure-token-999 sig=mysecret</Message></Error>",
    }, creds);
    try testing.expectEqual(error.AccessDenied, r.err);
    try testing.expect(std.mem.indexOf(u8, r.failure.message.get(), "super-secret-azure-token-999") == null);
    try testing.expect(std.mem.indexOf(u8, r.failure.message.get(), "mysecret") == null);
}

test "Azure Blob: concurrent writers to one blob never mix blocks (P0-2)" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const gpa = testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var fake: fake_azure.FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.auth_mode = .bearer;
    fake.expected_bearer = "tok";

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{
        ep,
        "AZURE_STORAGE_ACCOUNT=testacct",
        "AZURE_STORAGE_ACCESS_TOKEN=tok",
    };
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
    const url = try s3.Url.parse("az://ctr/out/raced.bin");
    const creds = try s3.Credentials.fromEnvForUrl(a, env, url);
    const criteria = try s3.poolCriteria(a, creds, url.bucket);

    var pool: s3.Pool(8) = undefined;
    try pool.init(gpa);
    defer pool.deinit();

    var sink_a = multipart_sink.MultipartSink.init(testing.io, gpa, a, creds, url, &pool, criteria, .{
        .target_part_size = 1024,
        .max_bytes_in_flight = 4096,
    });
    defer sink_a.deinit();
    var sink_b = multipart_sink.MultipartSink.init(testing.io, gpa, a, creds, url, &pool, criteria, .{
        .target_part_size = 1024,
        .max_bytes_in_flight = 4096,
    });
    defer sink_b.deinit();

    const body_a = try a.alloc(u8, 2048);
    @memset(body_a, 'A');
    const body_b = try a.alloc(u8, 2048);
    @memset(body_b, 'B');

    // A stages both blocks, B stages its first block to the same blob before A commits.
    try sink_a.push(body_a);
    try sink_b.push(body_b[0..1024]);
    while (true) {
        fake.lock();
        const staged_blocks = fake.put_blocks;
        fake.unlock();
        if (staged_blocks >= 3) break;
        std.atomic.spinLoopHint();
    }
    try sink_a.close();

    // A's committed blob must contain only A's bytes (never B's first block mixed with A's second).
    const stored = (try fake.getBlobCopy(gpa, "ctr", "out/raced.bin")).?;
    defer gpa.free(stored);
    try testing.expectEqualSlices(u8, body_a, stored);

    // B's earlier uncommitted block was discarded by A's commit, so B fails visibly instead of committing a mix.
    try sink_b.push(body_b[1024..]);
    try testing.expectError(error.CompleteMultipartFailed, sink_b.close());
}

test "Azure Blob: inline SAS stripped from Diag, Profiler trace, and mismatched per-file SAS refused (P1-1)" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const gpa = testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const sas_url = "https://testacct.blob.core.windows.net/ctr/f.parquet?sv=2023-11-03&spr=https,http&sig=LEAK_CHECK_SAS_SECRET";
    const clean_url = "https://testacct.blob.core.windows.net/ctr/f.parquet";

    // Diag.setInput strips the SAS query string.
    var diag: diag_mod.Diag = .{};
    diag_mod.Diag.setInput(&diag, sas_url, error.OpenFailed);
    try testing.expectEqualStrings(clean_url, diag.input.?);

    // Profiler.setFiles + Chrome trace JSON omit the SAS query string.
    const profile_mod = @import("../profile.zig");
    if (profile_mod.enabled) {
        const prof = try profile_mod.Profiler.create(gpa, .{ .sample_interval_ns = 0, .max_events = 64 }, .{});
        defer prof.destroy();
        prof.setFiles(&.{sas_url});
        try testing.expectEqualStrings(clean_url, prof.fileName(0));
        const t = prof.thread(.main).?;
        profile_mod.record(t, .open_file, 1, 2, profile_mod.args(.{ @as(u64, 0), @as(u64, 128) }));
        prof.finish();
        var trace_aw: std.Io.Writer.Allocating = .init(gpa);
        defer trace_aw.deinit();
        _ = try prof.writeTraceCapped(gpa, &trace_aw.writer, 1 << 20);
        const trace = trace_aw.written();
        try testing.expect(std.mem.indexOf(u8, trace, clean_url) != null);
        try testing.expect(std.mem.indexOf(u8, trace, "LEAK_CHECK_SAS_SECRET") == null);
    }

    // Two inputs with different per-file SAS tokens must be refused rather than silently reusing the first SAS.
    const pq = try makeTestParquet(a, 1, 10, 1);
    var fake: fake_azure.FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    try fake.putBlob("ctr", "a.parquet", pq, null);
    try fake.putBlob("ctr", "b.parquet", pq, null);

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=testacct" };
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
    const ctx: types.Context = .{ .gpa = gpa, .env = env, .io = testing.io };

    const args = try test_query.queryArgs(a, .{
        .inputs = &.{
            "https://testacct.blob.core.windows.net/ctr/a.parquet?sv=2023-11-03&sig=SAS_ONE",
            "https://testacct.blob.core.windows.net/ctr/b.parquet?sv=2023-11-03&sig=SAS_TWO",
        },
        .aggregate = "count(*) AS n",
    });
    try testing.expectError(error.CrossBucketNotSupported, engine.runQuery(ctx, args));
}

test "Azure Blob: percent-encoded HTTPS blob names, literal `?` in az:// names, and HEAD-to-GET replacement" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX environment fixture");
    const gpa = testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const decoy_pq = try makeTestParquet(a, 1, 5, 100); // sum = 510
    const target_pq = try makeTestParquet(a, 1, 10, 1); // sum = 55
    const alt_pq = try makeTestParquet(a, 1, 12, 1000); // different bytes + ETag

    var fake: fake_azure.FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.auth_mode = .sas;
    fake.expected_sas = "sv=2023-11-03&sig=testsecret";

    // 1. Percent-encoded HTTPS URL (like one copied from the Azure portal): spaces, `+`, `%`, and `?` are not double-encoded.
    try fake.putBlob("ctr", "my dir/file +100%?v.parquet", target_pq, null);
    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=testacct" };
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
    const ctx: types.Context = .{ .gpa = gpa, .env = env, .io = testing.io };

    const https_enc = "https://testacct.blob.core.windows.net/ctr/my%20dir/file%20%2B100%25%3Fv.parquet?sv=2023-11-03&sig=testsecret";
    {
        const args = try test_query.queryArgs(a, .{ .inputs = &.{https_enc}, .aggregate = "count(*) AS n, sum(id) AS s" });
        var res = try engine.runQuery(ctx, args);
        defer res.deinit(gpa);
        try testing.expectEqual(@as(i128, 10), aggInt(res.aggregate.output.aggs[0].value));
        try testing.expectEqual(@as(i128, 55), aggInt(res.aggregate.output.aggs[1].value));
    }

    // HTTPS glob over a percent-encoded prefix returns percent-encoded URLs that read cleanly without double-encoding.
    const glob_matches = try frontend.expandGlob(
        a,
        testing.io,
        "https://testacct.blob.core.windows.net/ctr/my%20dir/file%20*.parquet?sv=2023-11-03&sig=testsecret",
        env,
        null,
    );
    try testing.expectEqual(@as(usize, 1), glob_matches.len);
    try testing.expectEqualStrings(https_enc, glob_matches[0]);

    // Writing to a percent-encoded HTTPS destination stores the decoded blob name (no `%20` in the stored name).
    const https_out = "https://testacct.blob.core.windows.net/ctr/out%20dir/copy%201.parquet?sv=2023-11-03&sig=testsecret";
    {
        const wargs = try test_query.queryArgs(a, .{ .inputs = glob_matches, .output = https_out });
        var wres = try engine.runQuery(ctx, wargs);
        defer wres.deinit(gpa);
        try testing.expectEqual(@as(i64, 10), wres.write.rows_matched);
    }
    const stored_out = (try fake.getBlobCopy(gpa, "ctr", "out dir/copy 1.parquet")) orelse return error.TestUnexpectedResult;
    defer gpa.free(stored_out);
    try testing.expect(stored_out.len > 12);

    // 2. Literal `?` in an `az://` blob name opens that exact blob, never a truncated decoy blob.
    try fake.putBlob("ctr", "report", decoy_pq, null);
    try fake.putBlob("ctr", "report?v2.parquet", target_pq, null);
    try fake.putBlob("ctr", "report?version=2.parquet", target_pq, null);
    fake.auth_mode = .any;
    const anon_lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=testacct", "AZURE_STORAGE_ANONYMOUS=1" };
    const anon_ctx: types.Context = .{ .gpa = gpa, .env = .{ .block = .{ .slice = &anon_lines } }, .io = testing.io };
    for ([_][]const u8{ "az://ctr/report?v2.parquet", "az://ctr/report?version=2.parquet" }) |az_q| {
        const args = try test_query.queryArgs(a, .{ .inputs = &.{az_q}, .aggregate = "count(*) AS n, sum(id) AS s" });
        var res = try engine.runQuery(anon_ctx, args);
        defer res.deinit(gpa);
        try testing.expectEqual(@as(i128, 10), aggInt(res.aggregate.output.aggs[0].value));
        try testing.expectEqual(@as(i128, 55), aggInt(res.aggregate.output.aggs[1].value));
    }
    // `az://` blob with a literal `?` AND an inline SAS authenticates and opens the right blob.
    fake.auth_mode = .sas;
    {
        const az_both = "az://ctr/report?v2.parquet?sv=2023-11-03&sig=testsecret";
        const args = try test_query.queryArgs(a, .{ .inputs = &.{az_both}, .aggregate = "count(*) AS n, sum(id) AS s" });
        var res = try engine.runQuery(ctx, args);
        defer res.deinit(gpa);
        try testing.expectEqual(@as(i128, 10), aggInt(res.aggregate.output.aggs[0].value));
        try testing.expectEqual(@as(i128, 55), aggInt(res.aggregate.output.aggs[1].value));
    }

    // 3. Replacing a blob between HEAD and the first GET is detected instead of mixing metadata and bytes.
    fake.auth_mode = .any;
    try fake.putBlob("ctr", "raced.parquet", target_pq, null);
    fake.replace_after_head = .{ .container = "ctr", .name = "raced.parquet", .data = alt_pq };
    {
        const args = try test_query.queryArgs(a, .{ .inputs = &.{"az://ctr/raced.parquet"}, .aggregate = "count(*) AS n" });
        try testing.expectError(error.InputChanged, engine.runQuery(anon_ctx, args));
    }

    // 4. Damaged SAS queries (unencoded `/`, trailing `&`, `&&`, empty value, `sig=` without `sv`) are refused
    //    without touching Azure, and every output surface (error diagnostic, --explain, profile meta.query) prints
    //    the clean address and omits the marker.
    const marker = "DAMAGED_SAS_MARKER_991";
    const clean = "az://ctr/f.parquet";
    const damaged_urls = [_][]const u8{
        clean ++ "?sv=2023-11-03&sig=ab/cd=" ++ marker,
        clean ++ "?sv=2023-11-03&sig=" ++ marker ++ "&",
        clean ++ "?sv=2023-11-03&&sig=" ++ marker,
        clean ++ "?sv=2023-11-03&sp=&sig=" ++ marker,
        clean ++ "?sig=" ++ marker,
    };

    const Capture = struct {
        var buf: [4096]u8 = undefined;
        var len: usize = 0;
        fn write(msg: []const u8) void {
            const n = @min(msg.len, buf.len - len);
            @memcpy(buf[len..][0..n], msg[0..n]);
            len += n;
        }
    };
    const saved_diag_fn = frontend.diagnostic_fn;
    frontend.diagnostic_fn = Capture.write;
    defer frontend.diagnostic_fn = saved_diag_fn;

    const base_exp = try engine.explainAggregate(
        anon_ctx,
        a,
        try test_query.queryArgs(a, .{ .inputs = &.{"az://ctr/report"}, .aggregate = "count(*) AS n" }),
    );
    const heads_before = fake.heads;
    const gets_before = fake.gets;
    const lists_before = fake.lists;
    const puts_before = fake.puts;

    const profile_mod = @import("../profile.zig");
    for (damaged_urls) |bad_url| {
        // Input open refuses with DamagedAzureSas and names only the clean address in the diagnostic.
        var diag: diag_mod.Diag = .{};
        const rargs = try test_query.queryArgs(a, .{ .inputs = &.{bad_url}, .aggregate = "count(*) AS n", .diag = &diag });
        try testing.expectError(error.DamagedAzureSas, engine.runQuery(anon_ctx, rargs));
        Capture.len = 0;
        frontend.queryError(error.DamagedAzureSas, &diag);
        const msg = Capture.buf[0..Capture.len];
        try testing.expect(std.mem.indexOf(u8, msg, "damaged Azure SAS") != null);
        try testing.expect(std.mem.indexOf(u8, msg, clean) != null);
        try testing.expect(std.mem.indexOf(u8, msg, marker) == null);

        // Output open also refuses with DamagedAzureSas before issuing any PUT.
        var wdiag: diag_mod.Diag = .{};
        const wargs = try test_query.queryArgs(a, .{ .inputs = &.{"az://ctr/report"}, .output = bad_url, .diag = &wdiag });
        try testing.expectError(error.DamagedAzureSas, engine.runQuery(anon_ctx, wargs));
        Capture.len = 0;
        frontend.queryError(error.DamagedAzureSas, &wdiag);
        try testing.expect(std.mem.indexOf(u8, Capture.buf[0..Capture.len], clean) != null);
        try testing.expect(std.mem.indexOf(u8, Capture.buf[0..Capture.len], marker) == null);

        // Glob expansion refuses with DamagedAzureSas before issuing any ListBlobs.
        Capture.len = 0;
        try testing.expectError(error.DamagedAzureSas, frontend.expandGlob(a, testing.io, bad_url, anon_ctx.env, null));
        try testing.expect(std.mem.indexOf(u8, Capture.buf[0..Capture.len], clean) != null);
        try testing.expect(std.mem.indexOf(u8, Capture.buf[0..Capture.len], marker) == null);

        // Join --explain JSON strips the damaged SAS while keeping the clean address.
        var exp_aw: std.Io.Writer.Allocating = .init(gpa);
        defer exp_aw.deinit();
        var exp = base_exp;
        exp.join = .{
            .kind = .inner,
            .main = .{
                .kind = .inner,
                .fk = "id",
                .input = bad_url,
                .key = "id",
                .structure = "hash",
                .keys = 1,
                .bytes = 64,
                .columns = &.{},
                .semis = &.{},
                .dims = &.{},
            },
            .semis = &.{},
            .dims = &.{},
            .group = null,
            .charged = 64,
        };
        try engine.writeAggregateExplanationJson(&exp_aw.writer, exp);
        try testing.expect(std.mem.indexOf(u8, exp_aw.written(), "\"input\":\"" ++ clean ++ "\"") != null);
        try testing.expect(std.mem.indexOf(u8, exp_aw.written(), marker) == null);

        // Profile meta.query and file list strip the damaged SAS while keeping the clean address.
        if (profile_mod.enabled) {
            const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{bad_url});
            const prof = try profile_mod.Profiler.create(gpa, .{ .sample_interval_ns = 0, .max_events = 16 }, .{ .query = sql });
            defer prof.destroy();
            prof.setFiles(&.{bad_url});
            prof.finish();
            var tr_aw: std.Io.Writer.Allocating = .init(gpa);
            defer tr_aw.deinit();
            _ = try prof.writeTraceCapped(gpa, &tr_aw.writer, 1 << 20);
            try testing.expect(std.mem.indexOf(u8, tr_aw.written(), clean) != null);
            try testing.expect(std.mem.indexOf(u8, tr_aw.written(), marker) == null);
        }
    }

    // Zero network requests were sent for any of the five damaged SAS forms — including damaged `-o`, which
    // must be refused before opening or reading any input.
    try testing.expectEqual(heads_before, fake.heads);
    try testing.expectEqual(gets_before, fake.gets);
    try testing.expectEqual(lists_before, fake.lists);
    try testing.expectEqual(puts_before, fake.puts);
}

test "azure https snapshot and versionid queries are forwarded and signed with key, token, and SAS" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX loopback fake Azure");
    const gpa = testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var fake: fake_azure.FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.account = "exampleaccount";

    // Distinct data for current blob (sum=15), snapshot (sum=515), and versionid (sum=1015) so dropping the query
    // parameter would immediately return the wrong sum.
    const cur_bytes = try makeTestParquet(a, 1, 5, 1);
    const snap_bytes = try makeTestParquet(a, 1, 5, 101);
    const ver_bytes = try makeTestParquet(a, 1, 5, 201);
    const snap_ts = "2026-01-01T00:00:00.0000000Z";
    const ver_ts = "2026-01-02T00:00:00.0000000Z";
    try fake.putBlob("ctr", "dir/plain.parquet", cur_bytes, null);
    try fake.putBlob("ctr", "dir/plain.parquet?snapshot=" ++ snap_ts, snap_bytes, null);
    try fake.putBlob("ctr", "dir/plain.parquet?versionid=" ++ ver_ts, ver_bytes, null);

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const base_url = "https://exampleaccount.blob.core.windows.net/ctr/dir/plain.parquet";
    const snap_url = base_url ++ "?snapshot=" ++ snap_ts;
    const ver_url = base_url ++ "?versionid=" ++ ver_ts;

    // 1. SharedKey: forwards and signs `snapshot=` and `versionid=`.
    fake.auth_mode = .shared_key;
    fake.expected_shared_key = "dGVzdGtleQ==";
    {
        const env_lines = [_:null]?[*:0]const u8{
            ep,
            "AZURE_STORAGE_ACCOUNT=exampleaccount",
            "AZURE_STORAGE_KEY=dGVzdGtleQ==",
        };
        const ctx: types.Context = .{ .gpa = gpa, .env = .{ .block = .{ .slice = &env_lines } }, .io = testing.io };
        var r_snap = try engine.runQuery(ctx, try test_query.queryArgs(a, .{ .inputs = &.{snap_url}, .aggregate = "sum(id) AS total" }));
        defer r_snap.deinit(gpa);
        try testing.expectEqual(@as(i128, 515), aggInt(r_snap.aggregate.output.aggs[0].value));

        var r_ver = try engine.runQuery(ctx, try test_query.queryArgs(a, .{ .inputs = &.{ver_url}, .aggregate = "sum(id) AS total" }));
        defer r_ver.deinit(gpa);
        try testing.expectEqual(@as(i128, 1015), aggInt(r_ver.aggregate.output.aggs[0].value));

        // Writing or globbing with a snapshot query is refused instead of silently dropping it.
        try testing.expectError(
            error.BadOutputUrl,
            engine.runQuery(ctx, try test_query.queryArgs(a, .{ .inputs = &.{base_url}, .output = snap_url })),
        );
        try testing.expectError(
            error.BadS3Url,
            frontend.expandGlob(a, testing.io, "https://exampleaccount.blob.core.windows.net/ctr/dir/*.parquet?snapshot=" ++ snap_ts, ctx.env, null),
        );
    }

    // 2. Bearer token: forwards `snapshot=` and `versionid=` with `Authorization: Bearer`.
    fake.auth_mode = .bearer;
    fake.expected_bearer = "snap-bearer-token";
    {
        const env_lines = [_:null]?[*:0]const u8{
            ep,
            "AZURE_STORAGE_ACCOUNT=exampleaccount",
            "AZURE_STORAGE_ACCESS_TOKEN=snap-bearer-token",
        };
        const ctx: types.Context = .{ .gpa = gpa, .env = .{ .block = .{ .slice = &env_lines } }, .io = testing.io };
        var r_snap = try engine.runQuery(ctx, try test_query.queryArgs(a, .{ .inputs = &.{snap_url}, .aggregate = "sum(id) AS total" }));
        defer r_snap.deinit(gpa);
        try testing.expectEqual(@as(i128, 515), aggInt(r_snap.aggregate.output.aggs[0].value));

        var r_ver = try engine.runQuery(ctx, try test_query.queryArgs(a, .{ .inputs = &.{ver_url}, .aggregate = "sum(id) AS total" }));
        defer r_ver.deinit(gpa);
        try testing.expectEqual(@as(i128, 1015), aggInt(r_ver.aggregate.output.aggs[0].value));
    }

    // 3. Inline SAS signature alongside `snapshot=` (and env SAS alongside `snapshot=`): forwards both.
    fake.auth_mode = .sas;
    fake.expected_sas = "sv=2023-11-03&sig=SNAPSAS";
    {
        const env_lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=exampleaccount" };
        const ctx: types.Context = .{ .gpa = gpa, .env = .{ .block = .{ .slice = &env_lines } }, .io = testing.io };
        const snap_sas_url = snap_url ++ "&sv=2023-11-03&sig=SNAPSAS";
        var r_snap = try engine.runQuery(ctx, try test_query.queryArgs(a, .{ .inputs = &.{snap_sas_url}, .aggregate = "sum(id) AS total" }));
        defer r_snap.deinit(gpa);
        try testing.expectEqual(@as(i128, 515), aggInt(r_snap.aggregate.output.aggs[0].value));
    }
    {
        const env_lines = [_:null]?[*:0]const u8{
            ep,
            "AZURE_STORAGE_ACCOUNT=exampleaccount",
            "AZURE_STORAGE_SAS_TOKEN=sv=2023-11-03&sig=SNAPSAS",
        };
        const ctx: types.Context = .{ .gpa = gpa, .env = .{ .block = .{ .slice = &env_lines } }, .io = testing.io };
        var r_snap = try engine.runQuery(ctx, try test_query.queryArgs(a, .{ .inputs = &.{snap_url}, .aggregate = "sum(id) AS total" }));
        defer r_snap.deinit(gpa);
        try testing.expectEqual(@as(i128, 515), aggInt(r_snap.aggregate.output.aggs[0].value));
    }

    // 4. Failed write to a signed URL reports its cause (403 / AuthenticationFailed) while hiding the signature.
    fake.auth_mode = .sas;
    fake.expected_sas = "sv=2023-11-03&sig=RIGHT_SIG";
    {
        const marker = "WRITE_FAIL_MARKER_777";
        const env_lines = [_:null]?[*:0]const u8{
            ep,
            "AZURE_STORAGE_ACCOUNT=exampleaccount",
            "AZURE_STORAGE_ANONYMOUS=1",
        };
        const ctx: types.Context = .{ .gpa = gpa, .env = .{ .block = .{ .slice = &env_lines } }, .io = testing.io };
        const Capture = struct {
            var buf: [4096]u8 = undefined;
            var len: usize = 0;
            fn write(s: []const u8) void {
                const n = @min(s.len, buf.len - len);
                @memcpy(buf[len..][0..n], s[0..n]);
                len += n;
            }
        };
        const saved_fn = frontend.diagnostic_fn;
        frontend.diagnostic_fn = Capture.write;
        defer frontend.diagnostic_fn = saved_fn;

        // Read from local fixture, write to Azure with wrong SAS -> 403 AuthenticationFailed.
        var wdiag: diag_mod.Diag = .{};
        const bad_write_url = "az://ctr/fail.parquet?sv=2023-11-03&spr=https,http&sig=" ++ marker;
        const err = if (engine.runQuery(ctx, try test_query.queryArgs(a, .{
            .inputs = &.{"ci/fixtures/parquet/full_match.parquet"},
            .output = bad_write_url,
            .diag = &wdiag,
        }))) |_| return error.TestUnexpectedResult else |e| e;
        Capture.len = 0;
        frontend.queryError(err, &wdiag);
        const msg = Capture.buf[0..Capture.len];
        try testing.expect(std.mem.indexOf(u8, msg, "az://ctr/fail.parquet") != null);
        try testing.expect(std.mem.indexOf(u8, msg, "403") != null);
        try testing.expect(std.mem.indexOf(u8, msg, "AuthenticationFailed") != null);
        try testing.expect(std.mem.indexOf(u8, msg, marker) == null);
    }
}

test "Azure Blob: MetaCache isolates same-blob snapshots and current version even with identical ETag and SAS" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX loopback fake Azure");
    const gpa = testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const snap1_ts = "2026-01-01T00:00:00.0000000Z";
    const snap2_ts = "2026-01-02T00:00:00.0000000Z";
    const sas = "sv=2023-11-03&sp=rl&spr=https,http&sig=METACACHE_SNAP_MARKER";
    const base = "https://exampleaccount.blob.core.windows.net/ctr/dir/plain.parquet";

    // Build distinct blobs with different row counts (`cur`: 1 row id=1, `snap1`: 2 rows id=7..8,
    // `snap2`: 3 rows id=13..15) sharing the exact same ETag — simulating a snapshot whose ETag matches
    // the base blob so MetaCache footer lookup would return the wrong `count(*)` if keys collide.
    const cur_bytes = try makeTestParquet(a, 1, 1, 1);
    const snap1_bytes = try makeTestParquet(a, 1, 2, 7);
    const snap2_bytes = try makeTestParquet(a, 1, 3, 13);

    var fake: fake_azure.FakeAzure = undefined;
    try fake.start(gpa);
    defer fake.deinit();
    fake.account = "exampleaccount";
    try fake.putBlob("ctr", "dir/plain.parquet", cur_bytes, "\"0xSAME_ETAG\"");
    try fake.putBlob("ctr", "dir/plain.parquet?snapshot=" ++ snap1_ts, snap1_bytes, "\"0xSAME_ETAG\"");
    try fake.putBlob("ctr", "dir/plain.parquet?snapshot=" ++ snap2_ts, snap2_bytes, "\"0xSAME_ETAG\"");

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);

    for ([_]bool{ true, false }) |use_sas| {
        var cache: meta_cache_mod.MetaCache = undefined;
        cache.init(gpa, 16);
        defer cache.deinit();

        const sas_env = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=exampleaccount" };
        const key_env = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=exampleaccount", "AZURE_STORAGE_KEY=dGVzdGtleQ==" };
        if (use_sas) {
            fake.auth_mode = .sas;
            fake.expected_sas = sas;
        } else {
            fake.auth_mode = .shared_key;
            fake.expected_shared_key = "dGVzdGtleQ==";
        }
        const ctx: types.Context = .{
            .gpa = gpa,
            .env = .{ .block = .{ .slice = if (use_sas) &sas_env else &key_env } },
            .io = testing.io,
            .meta_cache = &cache,
        };

        const cur_url = if (use_sas) base ++ "?" ++ sas else base;
        const snap1_url = if (use_sas) base ++ "?snapshot=" ++ snap1_ts ++ "&" ++ sas else base ++ "?snapshot=" ++ snap1_ts;
        const snap2_url = if (use_sas) base ++ "?snapshot=" ++ snap2_ts ++ "&" ++ sas else base ++ "?snapshot=" ++ snap2_ts;

        // Read snap1 -> cur -> snap2 -> snap1 on the SAME MetaCache; none may reuse another's footer/stats.
        const seq = [_]struct { url: []const u8, rows: i128, sum: i128 }{
            .{ .url = snap1_url, .rows = 2, .sum = 15 },
            .{ .url = cur_url, .rows = 1, .sum = 1 },
            .{ .url = snap2_url, .rows = 3, .sum = 42 },
            .{ .url = snap1_url, .rows = 2, .sum = 15 },
        };
        for (seq) |step| {
            var res = try engine.runQuery(ctx, try test_query.queryArgs(a, .{
                .inputs = &.{step.url},
                .aggregate = "count(*) AS n, sum(id) AS total",
            }));
            defer res.deinit(gpa);
            try testing.expectEqual(step.rows, aggInt(res.aggregate.output.aggs[0].value));
            try testing.expectEqual(step.sum, aggInt(res.aggregate.output.aggs[1].value));
        }
    }

    // Two refreshed SAS links to the same blob (different expiry and signature) must share ONE MetaCache entry
    // (304 Not Modified, zero additional GETs), while different snapshots or versionids never share an entry.
    {
        const sas_a = "sv=2023-11-03&se=2026-01-01T00:00:00Z&sp=r&sig=SIG_ALPHA";
        const sas_b = "sv=2023-11-03&se=2026-01-02T00:00:00Z&sp=r&sig=SIG_BETA";
        const url_a = base ++ "?" ++ sas_a;
        const url_b = base ++ "?" ++ sas_b;
        const snap1_sas_a = base ++ "?snapshot=" ++ snap1_ts ++ "&" ++ sas_a;
        const snap2_sas_b = base ++ "?snapshot=" ++ snap2_ts ++ "&" ++ sas_b;

        var b1: [512]u8 = undefined;
        var b2: [512]u8 = undefined;
        var b3: [512]u8 = undefined;
        var b4: [512]u8 = undefined;
        try testing.expectEqualStrings((try s3.Url.parse(url_a)).cacheBucket(&b1), (try s3.Url.parse(url_b)).cacheBucket(&b2));
        try testing.expect(!std.mem.eql(u8, (try s3.Url.parse(url_a)).cacheBucket(&b1), (try s3.Url.parse(snap1_sas_a)).cacheBucket(&b3)));
        try testing.expect(!std.mem.eql(u8, (try s3.Url.parse(snap1_sas_a)).cacheBucket(&b3), (try s3.Url.parse(snap2_sas_b)).cacheBucket(&b4)));
        try testing.expectEqualStrings(
            (try s3.Url.parse(base ++ "?snapshot=" ++ snap1_ts)).cacheBucket(&b1),
            (try s3.Url.parse(snap1_sas_a)).cacheBucket(&b2),
        );

        var cache: meta_cache_mod.MetaCache = undefined;
        cache.init(gpa, 16);
        defer cache.deinit();
        const sas_env = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=exampleaccount" };
        const ctx: types.Context = .{
            .gpa = gpa,
            .env = .{ .block = .{ .slice = &sas_env } },
            .io = testing.io,
            .meta_cache = &cache,
        };

        fake.auth_mode = .sas;
        fake.expected_sas = sas_a;
        {
            var r1 = try engine.runQuery(ctx, try test_query.queryArgs(a, .{
                .inputs = &.{url_a},
                .aggregate = "count(*) AS n",
            }));
            defer r1.deinit(gpa);
            try testing.expectEqual(@as(i128, 1), aggInt(r1.aggregate.output.aggs[0].value));
        }
        const gets_after_first = fake.gets;
        const not_mod_before = fake.not_modifieds;

        fake.expected_sas = sas_b;
        {
            var r2 = try engine.runQuery(ctx, try test_query.queryArgs(a, .{
                .inputs = &.{url_b},
                .aggregate = "count(*) AS n",
            }));
            defer r2.deinit(gpa);
            try testing.expectEqual(@as(i128, 1), aggInt(r2.aggregate.output.aggs[0].value));
        }
        try testing.expectEqual(not_mod_before + 1, fake.not_modifieds);
        try testing.expectEqual(gets_after_first, fake.gets);
    }
}
