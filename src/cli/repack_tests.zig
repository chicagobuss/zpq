//! Tests for `zpq inspect` findings, metadata loss notes, and `zpq repack`.
const std = @import("std");
const zpq = @import("zpq");
const inspect_mod = @import("inspect.zig");
const cli_query = @import("query.zig");
const schema = zpq.core.schema;
const thrift = zpq.core.thrift;
const encoder = zpq.core.writer.encoder;
const compression = zpq.core.parquet.compression;
const metadata = zpq.core.parquet.metadata;
const engine = zpq.engine;
const Diag = zpq.core.diag.Diag;
const A = std.mem.Allocator;

fn writeFile(a: A, dir: std.Io.Dir, name: []const u8, bytes: []const u8) ![]const u8 {
    try dir.writeFile(std.testing.io, .{ .sub_path = name, .data = bytes });
    return dir.realPathFileAlloc(std.testing.io, name, a);
}

fn se(
    name: []const u8,
    ty: ?schema.Type,
    rep: ?schema.FieldRepetitionType,
    kids: ?i32,
    lt: ?schema.LogicalType,
    ct: ?schema.ConvertedType,
) schema.SchemaElement {
    return .{
        .name = name,
        .type = ty,
        .type_length = null,
        .repetition_type = rep,
        .num_children = kids,
        .logical_type = lt,
        .converted_type = ct,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
}

fn kvBytes(a: A, pairs: []const struct { []const u8, []const u8 }) ![]const u8 {
    var w = thrift.Writer.init(a);
    try w.writeListBegin(.Struct, pairs.len);
    for (pairs) |kv| {
        w.writeStructBegin();
        try w.writeFieldString(1, kv[0]);
        try w.writeFieldString(2, kv[1]);
        try w.writeStructEnd();
    }
    return w.bytes();
}

fn finishParquet(a: A, body: []const u8, meta: *const schema.FileMetaData) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(a, body);
    var fw = thrift.Writer.init(a);
    try meta.writeWithNotes(&fw, meta.key_values orelse "");
    const fbytes = fw.bytes();
    try out.appendSlice(a, fbytes);
    var len_buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_buf, @intCast(fbytes.len), .little);
    try out.appendSlice(a, &len_buf);
    try out.appendSlice(a, "PAR1");
    return out.items;
}

fn makePage(a: A, v2: bool, codec: schema.CompressionCodec, payload: []const u8, nvals: i32) ![]const u8 {
    const comp = try compression.compressPage(a, payload, codec, .{});
    var hw = thrift.Writer.init(a);
    const hdr: schema.PageHeader = if (v2) .{
        .type = .DATA_PAGE_V2,
        .uncompressed_page_size = @intCast(payload.len),
        .compressed_page_size = @intCast(comp.len),
        .crc = null,
        .data_page_header = null,
        .dictionary_page_header = null,
        .data_page_header_v2 = .{
            .num_values = nvals,
            .num_nulls = 0,
            .num_rows = nvals,
            .encoding = .PLAIN,
            .definition_levels_byte_length = 0,
            .repetition_levels_byte_length = 0,
            .is_compressed = codec != .UNCOMPRESSED,
        },
    } else .{
        .type = .DATA_PAGE,
        .uncompressed_page_size = @intCast(payload.len),
        .compressed_page_size = @intCast(comp.len),
        .crc = null,
        .data_page_header = .{
            .num_values = nvals,
            .encoding = .PLAIN,
            .definition_level_encoding = .RLE,
            .repetition_level_encoding = .RLE,
        },
        .dictionary_page_header = null,
        .data_page_header_v2 = null,
    };
    try hdr.write(&hw);
    return std.mem.concat(a, u8, &.{ hw.bytes(), comp });
}

const Synth = struct {
    created_by: ?[]const u8 = "parquet-cpp-arrow version 22.0.0",
    orig_by: ?[]const u8 = null,
    v2: bool = false,
    lying_v1_stats: bool = false,
    codec: schema.CompressionCodec = .SNAPPY,
    uncomp: i64 = 33 << 20,
    with_oi: bool = false,
    rgs: usize = 1,
    large_rgs: usize = 1,
    two_cols: bool = false,
    extra_ts: bool = false,
    contra_ts: bool = false,
    finite_vector: bool = false,
    list_stats: bool = false,
    ext_path: ?[]const u8 = null,
    unk_enc: bool = false,
};

fn makeSynth(a: A, o: Synth) ![]u8 {
    var body: std.ArrayList(u8) = .empty;
    try body.appendSlice(a, "PAR1");
    var elems: std.ArrayList(schema.SchemaElement) = .empty;
    const n_top: i32 = @as(i32, if (o.two_cols) 2 else 1) + @intFromBool(o.extra_ts);
    try elems.append(a, se("root", null, null, n_top, null, null));
    if (o.extra_ts) try elems.append(a, se(
        "ts",
        .INT64,
        .OPTIONAL,
        null,
        .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } },
        .TIMESTAMP_MICROS,
    ));
    const names: []const []const u8 = if (o.two_cols) &.{ "emb1", "emb2" } else &.{"emb"};
    for (names) |nm| {
        const lt: schema.LogicalType = if (o.finite_vector)
            .{ .FINITE_VECTOR = .{ .num_elements = 4 } }
        else
            .{ .LIST = .{} };
        try elems.append(a, se(nm, null, .OPTIONAL, 1, lt, .LIST));
        try elems.append(a, se("list", null, .REPEATED, 1, null, null));
        try elems.append(a, se("element", .FLOAT, if (o.finite_vector) .REQUIRED else .OPTIONAL, null, null, null));
    }
    const raw_f = [_]f32{ 1.0, 2.0, 3.0, 4.0 };
    const pcodec: schema.CompressionCodec = if (o.codec == .LZO or o.codec == .BROTLI) .UNCOMPRESSED else o.codec;
    const page = try makePage(a, o.v2, pcodec, std.mem.sliceAsBytes(&raw_f), 4);
    var lo8: [8]u8 = undefined;
    var hi8: [8]u8 = undefined;
    std.mem.writeInt(i64, &lo8, 100, .little);
    std.mem.writeInt(i64, &hi8, 200, .little);
    var flo: [4]u8 = undefined;
    var fhi: [4]u8 = undefined;
    std.mem.writeInt(u32, &flo, @bitCast(@as(f32, 1.0)), .little);
    std.mem.writeInt(u32, &fhi, @bitCast(@as(f32, 4.0)), .little);

    var rgs: std.ArrayList(schema.RowGroup) = .empty;
    for (0..o.rgs) |ri| {
        var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = 1 };
        if (o.extra_ts) {
            const off: i64 = @intCast(body.items.len);
            const tp = try makePage(a, false, pcodec, &lo8, 1);
            try body.appendSlice(a, tp);
            var p: std.ArrayList([]const u8) = .empty;
            try p.append(a, "ts");
            var encs: std.ArrayList(schema.Encoding) = .empty;
            try encs.append(a, .PLAIN);
            try rg.columns.append(a, .{
                .file_path = null,
                .file_offset = off,
                .meta_data = .{
                    .type = .INT64,
                    .encodings = encs,
                    .path_in_schema = p,
                    .codec = o.codec,
                    .num_values = 1,
                    .total_uncompressed_size = @intCast(tp.len),
                    .total_compressed_size = @intCast(tp.len),
                    .data_page_offset = off,
                    .index_page_offset = null,
                    .dictionary_page_offset = null,
                    .statistics = .{
                        .min_value = if (o.contra_ts) &hi8 else &lo8,
                        .max_value = if (o.contra_ts) &lo8 else &hi8,
                        .null_count = 0,
                    },
                },
            });
        }
        for (names) |nm| {
            const off: i64 = @intCast(body.items.len);
            try body.appendSlice(a, page);
            var p: std.ArrayList([]const u8) = .empty;
            try p.appendSlice(a, &.{ nm, "list", "element" });
            var encs: std.ArrayList(schema.Encoding) = .empty;
            try encs.append(a, if (o.unk_enc) @fromBackingInt(31) else .PLAIN);
            var es: ?std.ArrayList(schema.PageEncodingStats) = null;
            if (o.lying_v1_stats) {
                var list: std.ArrayList(schema.PageEncodingStats) = .empty;
                try list.append(a, .{ .page_type = 0, .encoding = 0, .count = 1 });
                es = list;
            }
            var oi_off: ?i64 = null;
            var oi_len: ?i32 = null;
            if (o.with_oi) {
                var ow = thrift.Writer.init(a);
                var locs: std.ArrayList(schema.PageLocation) = .empty;
                try locs.append(a, .{
                    .offset = off,
                    .compressed_page_size = @intCast(page.len),
                    .first_row_index = 0,
                });
                const oi: schema.OffsetIndex = .{ .page_locations = locs };
                try oi.write(&ow);
                oi_off = @intCast(body.items.len);
                oi_len = @intCast(ow.bytes().len);
                try body.appendSlice(a, ow.bytes());
            }
            const uncomp = if (ri < o.large_rgs) o.uncomp else 1024;
            try rg.columns.append(a, .{
                .file_path = o.ext_path,
                .file_offset = off,
                .offset_index_offset = oi_off,
                .offset_index_length = oi_len,
                .meta_data = .{
                    .type = .FLOAT,
                    .encodings = encs,
                    .path_in_schema = p,
                    .codec = o.codec,
                    .num_values = 4,
                    .total_uncompressed_size = uncomp,
                    .total_compressed_size = @intCast(page.len),
                    .data_page_offset = off,
                    .index_page_offset = null,
                    .dictionary_page_offset = null,
                    .encoding_stats = es,
                    .statistics = if (o.list_stats)
                        .{ .min_value = &flo, .max_value = &fhi, .null_count = 0 }
                    else
                        null,
                },
            });
            rg.total_byte_size += uncomp;
        }
        try rgs.append(a, rg);
    }
    const meta: schema.FileMetaData = .{
        .version = if (o.v2) 2 else 1,
        .schema = elems,
        .num_rows = @intCast(o.rgs),
        .row_groups = rgs,
        .key_values = if (o.orig_by) |ob| try kvBytes(a, &.{.{ "original.created.by", ob }}) else null,
        .created_by = o.created_by,
    };
    return finishParquet(a, body.items, &meta);
}

fn readCol(comptime T: type, a: A, bytes: []const u8, meta: *const schema.FileMetaData, ci: usize) !struct {
    values: []T,
    defs: []u32,
    reps: []u32,
} {
    const cm = meta.row_groups.items[0].columns.items[ci].meta_data.?;
    const lv = meta.storedLevels(cm.leaf).?;
    const elem = meta.storedSchema(cm.leaf).?.element;
    const off0 = if (cm.dictionary_page_offset) |d| @min(d, cm.data_page_offset) else cm.data_page_offset;
    const start: usize = @intCast(off0);
    var r = zpq.core.parquet.column.ColumnChunkReader(T).init(
        bytes[start..][0..@intCast(cm.total_compressed_size)],
        cm.codec,
        lv,
        a,
    );
    if (elem.type == .FIXED_LEN_BYTE_ARRAY) r.type_length = @intCast(elem.type_length.?);
    const n: usize = @intCast(cm.num_values);
    const vals = try a.alloc(T, n);
    const defs = try a.alloc(u32, n);
    const reps = try a.alloc(u32, n);
    const got = if (lv.max_rep > 0)
        try r.decodeWithRepLevels(vals, defs, reps)
    else if (lv.max_def > 0)
        try r.decodeWithLevels(vals, defs)
    else
        try r.decode(vals);
    try std.testing.expectEqual(n, got);
    return .{ .values = vals, .defs = defs, .reps = reps };
}

fn runRepack(
    a: A,
    env: std.process.Environ,
    in_path: []const u8,
    out_path: []const u8,
    codec: ?schema.CompressionCodec,
    workers: usize,
) !cli_query.Outcome {
    const check = try inspect_mod.checkRepack(a, env, in_path);
    if (check.blocked != null) return error.BadArgs;
    var tr: engine.Transport = .{
        .gpa = std.testing.allocator,
        .io = std.testing.io,
        .env = env,
        .input_format = .parquet,
    };
    defer tr.deinit();
    var diag: Diag = .{};
    var out: cli_query.Outcome = .{};
    try cli_query.run(std.testing.allocator, std.testing.io, .{
        .flags = .{ .inputs = &.{in_path}, .pieces = &.{.{ .path = in_path }} },
        .output = out_path,
        .format = .parquet,
        .codec = codec,
        .parquet_version = .v1,
        .row_group = .{ .bytes = inspect_mod.repack_row_group_bytes },
        .fsync = false,
        .scan_all = true,
        .repack = true,
        .outcome = &out,
        .workers = workers,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &tr, &diag);
    return out;
}

test "inspect findings and unrepackable checks across real fixtures and synthetic shapes" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const Case = struct {
        fixture: ?[]const u8 = null,
        synth: ?Synth = null,
        kind: []const u8,
        summary_has: []const u8,
        detail_has: ?[]const u8 = null,
        action: ?[]const u8 = null,
        cmd_has: ?[]const u8 = null,
        cmd_lacks: ?[]const u8 = null,
        blocked_has: ?[]const u8 = null,
        pages: ?[]const u8 = null,
    };
    const cases = [_]Case{
        // Real fixtures: writer-table bad stats, self-contradicted stats, repeated list stats ignored, unrepackable.
        .{
            .fixture = "ci/fixtures/parquet/parquet_net_511_stats.parquet",
            .kind = "bad_statistics",
            .summary_has = "The stored minimum and maximum of 4 columns (`ts_ms`, `ts_us`, ...) can't be trusted.",
            .action = "Write a copy with correct ones:",
            .cmd_lacks = "--codec snappy",
        },
        .{
            .fixture = "ci/fixtures/parquet/pyarrow_500_dict_nulls.parquet",
            .kind = "bad_statistics",
            .summary_has = "The stored NULL count of `c` can't be trusted.",
            .detail_has = "zpq ignores it. Other programs may use it and give incorrect answers.",
            .action = "Write a copy with a correct one:",
        },
        .{
            .fixture = "ci/fixtures/parquet/polars_200_nan_stats.parquet",
            .kind = "bad_statistics",
            .summary_has = "The stored minimum, maximum and NULL count of `fs` can't be trusted.",
            .action = "Write a copy with correct ones:",
        },
        .{
            .fixture = "ci/fixtures/parquet/hyparquet_offset_indexed.parquet",
            .kind = "bad_statistics",
            .summary_has = "The stored minimum and maximum of `content` can't be trusted.",
            .action = "Write a copy with correct ones:",
        },
        .{
            .fixture = "ci/fixtures/parquet/dsnp_parquetjs_stats.parquet",
            .kind = "bad_statistics",
            .summary_has = "The stored minimum and maximum of 5 columns (`id`, `big`, ...) can't be trusted.",
            .action = "Write a copy with correct ones:",
        },
        .{
            .fixture = "ci/fixtures/parquet/parquet_js_stats.parquet",
            .kind = "bad_statistics",
            .summary_has = "The stored minimum and maximum of 5 columns (`id`, `big`, ...) can't be trusted.",
            .action = "Write a copy with correct ones:",
        },
        .{
            .fixture = "ci/fixtures/parquet/parquets_stats.parquet",
            .kind = "bad_statistics",
            .summary_has = "The stored minimum and maximum of 5 columns (`id`, `big`, ...) can't be trusted.",
            .action = "Write a copy with correct ones:",
        },
        .{
            .fixture = "ci/fixtures/parquet/php_parquet_stats.parquet",
            .kind = "bad_statistics",
            .summary_has = "The stored minimum and maximum of 5 columns (`id`, `dt`, ...) can't be trusted.",
            .action = "Write a copy with correct ones:",
        },
        .{
            .fixture = "ci/fixtures/parquet/zpq_071_copy_dsnp.parquet",
            .kind = "bad_statistics",
            .summary_has = "The stored minimum, maximum and NULL count of 5 columns (`id`, `big`, ...) can't be trusted.",
            .action = "Write a copy with correct ones:",
        },
        .{
            .fixture = "ci/fixtures/parquet/zpq_071_copy_php.parquet",
            .kind = "bad_statistics",
            .summary_has = "The stored minimum, maximum and NULL count of 5 columns (`id`, `dt`, ...) can't be trusted.",
            .action = "Write a copy with correct ones:",
        },
        .{
            .synth = .{ .extra_ts = true, .contra_ts = true, .uncomp = 1024 },
            .kind = "bad_statistics",
            .summary_has = "The stored statistics of `ts` contradict themselves.",
            .action = "Write a copy with correct ones:",
        },
        .{
            .fixture = "ci/fixtures/parquet/polars_020_list_short_rle.parquet",
            .kind = "none",
            .summary_has = "Found nothing to improve in the statistics or the embeddings.",
        },
        .{
            .fixture = "ci/fixtures/parquet/int96_from_spark.parquet",
            .kind = "none",
            .summary_has = "Found nothing to improve",
            .blocked_has = "INT96",
        },
        .{
            .fixture = "ci/fixtures/parquet/list_int64.parquet",
            .kind = "none",
            .summary_has = "Found nothing to improve",
            .blocked_has = "(LIST)",
        },
        .{
            .fixture = "ci/fixtures/parquet/format_encrypted_columns.parquet",
            .kind = "none",
            .summary_has = "Found nothing to improve",
            .blocked_has = "encrypted",
        },
        // Synthetic embeddings: Snappy, Zstd, Gzip, 1-of-2 RGs, 2-of-2 RGs, 2 cols in 1 RG.
        .{
            .synth = .{ .codec = .SNAPPY },
            .kind = "unsplit_embeddings",
            .summary_has = "All of `emb` is in one row group, and only one worker can read it at a time.",
            .detail_has = "In smaller groups, several can share a search.",
            .action = "Write a better copy:",
            .cmd_lacks = "--codec snappy",
            .pages = "v1",
        },
        .{
            .synth = .{ .codec = .ZSTD },
            .kind = "unsplit_embeddings",
            .summary_has = "All of `emb` is in one row group",
            .detail_has = "Snappy unpacks faster than Zstd and takes more space.",
            .action = "Write a better copy:",
            .cmd_has = " --codec snappy -o ",
        },
        .{
            .synth = .{ .codec = .GZIP },
            .kind = "unsplit_embeddings",
            .summary_has = "All of `emb` is in one row group",
            .detail_has = "Snappy unpacks faster than Gzip and takes more space.",
            .action = "Write a better copy:",
            .cmd_has = " --codec snappy -o ",
        },
        .{
            .synth = .{ .rgs = 2, .large_rgs = 1 },
            .kind = "unsplit_embeddings",
            .summary_has = "One row group of `emb` is large, and only one worker can read it at a time.",
            .action = "Write a better copy:",
        },
        .{
            .synth = .{ .rgs = 2, .large_rgs = 2 },
            .kind = "unsplit_embeddings",
            .summary_has = "2 row groups of `emb` are large, and only one worker can read each at a time.",
            .action = "Write a better copy:",
        },
        .{
            .synth = .{ .two_cols = true },
            .kind = "unsplit_embeddings",
            .summary_has = "All of `emb1` and `emb2` is in one row group, and only one worker can read it at a time.",
            .action = "Write a better copy:",
        },
        // Silent exclusions: V2 with lying V1 encoding_stats (PyArrow 27 bug), trusted OI, uncompressed, <= 32 MiB.
        .{
            .synth = .{ .created_by = "parquet-cpp-arrow version 27.0.0", .v2 = true, .lying_v1_stats = true },
            .kind = "none",
            .summary_has = "Found nothing to improve",
            .pages = "v2",
        },
        .{ .synth = .{ .with_oi = true }, .kind = "none", .summary_has = "Found nothing to improve" },
        .{ .synth = .{ .codec = .UNCOMPRESSED }, .kind = "none", .summary_has = "Found nothing to improve" },
        .{ .synth = .{ .uncomp = 32 << 20 }, .kind = "none", .summary_has = "Found nothing to improve" },
        // Untrusted OI (parquet-rs 40) fires; bad_statistics beats embeddings; repeated list stats do not mask it.
        .{
            .synth = .{ .created_by = "parquet-rs version 40.0.0", .with_oi = true },
            .kind = "unsplit_embeddings",
            .summary_has = "All of `emb` is in one row group",
            .action = "Write a better copy:",
        },
        .{
            .synth = .{ .created_by = "Parquet.Net version 5.1.1", .extra_ts = true },
            .kind = "bad_statistics",
            .summary_has = "minimum and maximum of `ts`",
            .action = "Write a copy with correct ones:",
        },
        .{
            .synth = .{
                .created_by = "parquet-mr version 1.13.1",
                .orig_by = "Parquet.Net version 5.1.1",
                .extra_ts = true,
            },
            .kind = "bad_statistics",
            .summary_has = "minimum and maximum of `ts`",
            .action = "Write a copy with correct ones:",
        },
        .{
            .synth = .{ .created_by = "Polars (python) version 2.0.0", .list_stats = true },
            .kind = "unsplit_embeddings",
            .summary_has = "All of `emb` is in one row group",
            .action = "Write a better copy:",
        },
        // Unknown writer (Photon): inspect does not warn as defective; zpq < 0.7.2 is defective and warns.
        .{
            .synth = .{
                .created_by = "parquet-mr compatible Photon version 0.2 (build 19.2)",
                .uncomp = 1024,
                .extra_ts = true,
            },
            .kind = "none",
            .summary_has = "Found nothing to improve",
        },
        .{
            .synth = .{ .created_by = "zpq version 0.7.1", .uncomp = 1024, .extra_ts = true },
            .kind = "bad_statistics",
            .summary_has = "minimum, maximum and NULL count of `ts`",
            .action = "Write a copy with correct ones:",
        },
        // Unrepackable synthetic cases: FINITE_VECTOR (finding fires, command null), BROTLI, unknown encoding.
        .{
            .synth = .{ .finite_vector = true },
            .kind = "unsplit_embeddings",
            .summary_has = "All of `emb` is in one row group",
            .blocked_has = "FINITE_VECTOR",
        },
        .{
            .synth = .{ .codec = .BROTLI, .uncomp = 1024 },
            .kind = "none",
            .summary_has = "Found nothing to improve",
            .blocked_has = "BROTLI",
        },
        .{
            .synth = .{ .unk_enc = true, .uncomp = 1024 },
            .kind = "none",
            .summary_has = "Found nothing to improve",
            .blocked_has = "UNKNOWN(31)",
        },
        .{
            .synth = .{ .ext_path = "other.parquet", .uncomp = 1024 },
            .kind = "none",
            .summary_has = "Found nothing to improve",
            .blocked_has = "external column",
        },
    };
    for (cases, 0..) |c, i| {
        const path = c.fixture orelse blk: {
            const name = try std.fmt.allocPrint(a, "c{d}.parquet", .{i});
            break :blk try writeFile(a, tmp.dir, name, try makeSynth(a, c.synth.?));
        };
        const rep = try inspect_mod.inspect(a, .empty, path, false);
        try t.expectEqualStrings(c.kind, rep.finding.kind);
        try t.expect(std.mem.indexOf(u8, rep.finding.summary, c.summary_has) != null);
        if (c.detail_has) |d| try t.expect(std.mem.indexOf(u8, rep.finding.detail.?, d) != null);
        if (c.pages) |p| try t.expectEqualStrings(p, rep.data_pages);
        const chk = try inspect_mod.checkRepack(a, .empty, path);
        if (c.blocked_has) |why| {
            try t.expect(std.mem.indexOf(u8, rep.finding.repack_blocked.?, why) != null);
            try t.expect(std.mem.indexOf(u8, chk.blocked.?, why) != null);
            try t.expectEqual(@as(?[]const u8, null), rep.finding.command);
            try t.expectEqual(@as(?[]const u8, null), rep.finding.action);
        } else {
            try t.expectEqual(@as(?[]const u8, null), rep.finding.repack_blocked);
            try t.expectEqual(@as(?[]const u8, null), chk.blocked);
            if (c.action) |act| {
                try t.expectEqualStrings(act, rep.finding.action.?);
                try t.expect(rep.finding.command != null);
            } else try t.expectEqual(@as(?[]const u8, null), rep.finding.command);
        }
        if (c.cmd_has) |sub| try t.expect(std.mem.indexOf(u8, rep.finding.command.?, sub) != null);
        if (c.cmd_lacks) |sub| try t.expect(std.mem.indexOf(u8, rep.finding.command.?, sub) == null);
    }

    // Duplicate path and encrypted footer fixtures refuse cleanly.
    const dup_chk = try inspect_mod.checkRepack(a, .empty, "ci/fixtures/parquet/same_path.parquet");
    try t.expect(std.mem.indexOf(u8, dup_chk.blocked.?, "appears more than once") != null);
    try t.expectError(
        error.EncryptedFile,
        inspect_mod.checkRepack(a, .empty, "ci/fixtures/parquet/format_encrypted_footer.parquet"),
    );

    // Text inspect omits `sorting_columns: unsupported` (while JSON keeps it), and UNCOMPRESSED chunks do not emit
    // the "compression saves no bytes" hint.
    const uncomp_path = try writeFile(a, tmp.dir, "uncomp.parquet", try makeSynth(a, .{ .codec = .UNCOMPRESSED, .uncomp = 1024 }));
    const uncomp_rep = try inspect_mod.inspect(a, .empty, uncomp_path, false);
    try t.expectEqualStrings("unsupported", uncomp_rep.row_groups[0].sorting_columns);
    for (uncomp_rep.row_groups) |rg| for (rg.columns) |col| for (col.hints) |h|
        try t.expect(std.mem.indexOf(u8, h, "compression saves no bytes") == null);
    var txt: std.Io.Writer.Allocating = .init(a);
    try @import("main.zig").writeInspectText(&txt.writer, "uncomp.parquet", uncomp_rep);
    try t.expect(std.mem.indexOf(u8, txt.written(), "sorting_columns: unsupported") == null);
}

test "inspect suggested command quotes shell metacharacters including backticks and newlines" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const raw = try makeSynth(a, .{});
    const names = [_][]const u8{
        "x`{touch,RAN}`y.parquet",
        "line1\nline2.parquet",
        "~#a![1].parquet",
        "my 'emb' file.parquet",
    };
    for (names) |name| {
        const path = try writeFile(a, tmp.dir, name, raw);
        const rep = try inspect_mod.inspect(a, .empty, path, false);
        const cmd = rep.finding.command.?;
        try t.expect(std.mem.startsWith(u8, cmd, "zpq repack '"));
        try t.expect(std.mem.indexOf(u8, cmd, "' -o '") != null);
        try t.expect(std.mem.endsWith(u8, cmd, ".repacked.parquet'"));
        if (std.mem.indexOfScalar(u8, name, '\'') != null)
            try t.expect(std.mem.indexOf(u8, cmd, "'\\''emb'\\''") != null);
    }
}

test "notes.lossNote lists every dropped note together without stopping at dictionaries" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var elems: std.ArrayList(schema.SchemaElement) = .empty;
    try elems.append(a, se("root", null, null, 1, null, null));
    try elems.append(a, se("x", .INT64, .OPTIONAL, null, null, null));
    var meta: schema.FileMetaData = .{
        .version = 1,
        .schema = elems,
        .num_rows = 0,
        .row_groups = .empty,
        .created_by = null,
    };

    // Arrow + pandas + custom note all appear in one plain list.
    meta.key_values = try kvBytes(a, &.{
        .{ "ARROW:schema", "bad" },
        .{ "pandas", "{}" },
        .{ "__MONGODB_SCHEMA__", "{}" },
    });
    try t.expectEqualStrings(
        "The copy loses: Arrow type details, if any (categories, time zones, durations, list sizes), " ++
            "pandas index and types, file notes (__MONGODB_SCHEMA__).",
        (try engine.notes.lossNote(a, &meta, false)).?,
    );

    // Only original.created.by -> silent.
    meta.key_values = try kvBytes(a, &.{.{ "original.created.by", "Polars" }});
    try t.expectEqual(@as(?[]const u8, null), try engine.notes.lossNote(a, &meta, false));

    // Valid Spark kept unless force_drop or unknown org.apache.spark.* key is present.
    const good_spark =
        "{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}";
    meta.key_values = try kvBytes(a, &.{.{ "org.apache.spark.sql.parquet.row.metadata", good_spark }});
    try t.expectEqual(@as(?[]const u8, null), try engine.notes.lossNote(a, &meta, false));
    try t.expectEqualStrings("The copy loses: Spark schema.", (try engine.notes.lossNote(a, &meta, true)).?);
    meta.key_values = try kvBytes(a, &.{
        .{ "org.apache.spark.sql.parquet.row.metadata", good_spark },
        .{ "org.apache.spark.custom", "1" },
    });
    try t.expectEqualStrings(
        "The copy loses: Spark schema, file notes (org.apache.spark.custom).",
        (try engine.notes.lossNote(a, &meta, false)).?,
    );
}

test "repack preserves values, FLOAT16, 3-level LIST, decimal field_id, codec, determinism, and cures stats" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);

    // 1. Repack real fixtures: cures bad stats, keeps ZSTD, deterministic across -j 1 and -j 4, keeps FLOAT16.
    const polars_in = "ci/fixtures/parquet/polars_200_nan_stats.parquet";
    const p1 = try std.fs.path.join(a, &.{ dir, "p1.parquet" });
    const p4 = try std.fs.path.join(a, &.{ dir, "p4.parquet" });
    const ps = try std.fs.path.join(a, &.{ dir, "ps.parquet" });
    const res1 = try runRepack(a, .empty, polars_in, p1, null, 1);
    _ = try runRepack(a, .empty, polars_in, p4, null, 4);
    _ = try runRepack(a, .empty, polars_in, ps, .SNAPPY, 1);
    try t.expectEqual(@as(u64, 1200), res1.rows);
    try t.expectEqualSlices(u8, try zpq.local_fs.readFile(a, p1), try zpq.local_fs.readFile(a, p4));
    const rep1 = try inspect_mod.inspect(a, .empty, p1, false);
    try t.expectEqual(@as(i32, 1), rep1.parquet_version);
    try t.expectEqualStrings("none", rep1.finding.kind);
    try t.expectEqualStrings(zpq.core.schema.ZPQ_CREATED_BY, rep1.created_by.?);
    for (rep1.row_groups[0].columns) |c| try t.expectEqualStrings("ZSTD", c.codec);
    for ((try inspect_mod.inspect(a, .empty, ps, false)).row_groups[0].columns) |c|
        try t.expectEqualStrings("SNAPPY", c.codec);

    // Repacking a defective pre-0.7.2 zpq file recomputes statistics under zpq 0.7.2.
    const z071_in = blk: {
        const raw = try zpq.local_fs.readFile(a, "ci/fixtures/parquet/parquet_net_511_stats.parquet");
        const old_f = try metadata.footerOf(raw);
        var fm = try metadata.openFooter(a, old_f);
        fm.created_by = "zpq version 0.7.1";
        var fw = thrift.Writer.init(a);
        try fm.write(&fw);
        const flen = std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(fw.bytes().len)));
        const bytes = try std.mem.concat(a, u8, &.{ raw[0 .. raw.len - old_f.len - 8], fw.bytes(), &flen, "PAR1" });
        break :blk try writeFile(a, tmp.dir, "z071_in.parquet", bytes);
    };
    const z071_out = try std.fs.path.join(a, &.{ dir, "z071_out.parquet" });
    const z071_rep = try inspect_mod.inspect(a, .empty, z071_in, false);
    try t.expectEqualStrings("bad_statistics", z071_rep.finding.kind);
    try t.expect(!z071_rep.row_groups[0].columns[0].bounds_usable);
    try t.expect(!z071_rep.row_groups[0].columns[1].bounds_usable);
    try t.expect(!z071_rep.row_groups[0].columns[4].bounds_usable);
    _ = try runRepack(a, .empty, z071_in, z071_out, null, 1);
    const z072_rep = try inspect_mod.inspect(a, .empty, z071_out, false);
    try t.expectEqualStrings("none", z072_rep.finding.kind);
    try t.expect(z072_rep.row_groups[0].columns[0].bounds_usable);
    try t.expect(z072_rep.row_groups[0].columns[1].bounds_usable);
    try t.expect(z072_rep.row_groups[0].columns[4].bounds_usable);
    try t.expectEqualStrings(zpq.core.schema.ZPQ_CREATED_BY, z072_rep.created_by.?);

    // Repacking a defective hyparquet file recomputes full text bounds under zpq 0.7.2.
    const hy_out = try std.fs.path.join(a, &.{ dir, "hy_out.parquet" });
    _ = try runRepack(a, .empty, "ci/fixtures/parquet/hyparquet_offset_indexed.parquet", hy_out, null, 1);
    const hy_rep = try inspect_mod.inspect(a, .empty, hy_out, false);
    try t.expectEqualStrings("none", hy_rep.finding.kind);
    try t.expect(hy_rep.row_groups[0].columns[1].bounds_usable);
    try t.expectEqualStrings(zpq.core.schema.ZPQ_CREATED_BY, hy_rep.created_by.?);

    // Repacking defective @dsnp/parquetjs and php-parquet files recomputes accurate bounds under zpq 0.7.2.
    for ([_]struct { in: []const u8, out: []const u8 }{
        .{ .in = "ci/fixtures/parquet/dsnp_parquetjs_stats.parquet", .out = "dsnp_out.parquet" },
        .{ .in = "ci/fixtures/parquet/php_parquet_stats.parquet", .out = "php_out.parquet" },
    }) |pair| {
        const out_path = try std.fs.path.join(a, &.{ dir, pair.out });
        _ = try runRepack(a, .empty, pair.in, out_path, null, 1);
        const rep = try inspect_mod.inspect(a, .empty, out_path, false);
        try t.expectEqualStrings("none", rep.finding.kind);
        for (rep.row_groups[0].columns) |col| try t.expect(col.bounds_usable);
        try t.expectEqualStrings(zpq.core.schema.ZPQ_CREATED_BY, rep.created_by.?);
    }

    // FLOAT16 fixture keeps FIXED_LEN_BYTE_ARRAY + FLOAT16; signed_zero keeps -0.0/+0.0; struct_fields keeps levels.
    const f16_out = try std.fs.path.join(a, &.{ dir, "f16.parquet" });
    _ = try runRepack(a, .empty, "ci/fixtures/parquet/float16_rows.parquet", f16_out, null, 2);
    const f16_rep = try inspect_mod.inspect(a, .empty, f16_out, false);
    var saw_f16 = false;
    for (f16_rep.schema) |l| if (l.logical_type != null and l.logical_type.? == .FLOAT16) {
        try t.expectEqualStrings("FIXED_LEN_BYTE_ARRAY", l.physical_type);
        saw_f16 = true;
    };
    try t.expect(saw_f16);

    // 2. 3-level LIST (`list.item`, REQUIRED) + BYTE_ARRAY decimal with field_id=42 + OPTIONAL STRUCT [2, 1, 0].
    var body: std.ArrayList(u8) = .empty;
    try body.appendSlice(a, "PAR1");
    var e_dec = se("d", .BYTE_ARRAY, .OPTIONAL, null, .{ .DECIMAL = .{ .scale = 2, .precision = 6 } }, .DECIMAL);
    e_dec.precision = 6;
    e_dec.scale = 2;
    e_dec.field_id = 42;
    const e_st = se("st", null, .OPTIONAL, 1, null, null);
    const e_a = se("a", .INT64, .OPTIONAL, null, null, null);
    const e_emb = se("emb", null, .OPTIONAL, 1, .{ .LIST = .{} }, .LIST);
    const e_mid = se("list", null, .REPEATED, 1, null, null);
    const e_item = se("item", .FLOAT, .REQUIRED, null, null, null);
    var elems: std.ArrayList(schema.SchemaElement) = .empty;
    try elems.appendSlice(a, &.{ se("my_root", null, null, 3, null, null), e_dec, e_st, e_a, e_emb, e_mid, e_item });
    const dec_bytes = [_][]const u8{ "\x04\xd2", "", "\xfb\x2e" }; // 1234, NULL, -1234
    const dec_defs = [_]u32{ 1, 0, 1 };
    const st_vals = [_]i64{ 10, 0, 0 };
    const st_defs = [_]u32{ 2, 1, 0 };
    const v0 = [_]f32{ -0.0, 1.5 };
    const emb_rows = [_][]const u8{ std.mem.sliceAsBytes(&v0), "", "" };
    const emb_defs = [_]u32{ 1, 1, 0 };
    const encs = [_]encoder.EncodedColumn{
        try encoder.encodeColumn(a, .{
            .values = .{ .string = .{
                .values = &dec_bytes,
                .def_levels = &dec_defs,
                .max_def = 1,
                .has_nulls = true,
            } },
            .schema_elem = &e_dec,
            .path_in_schema = &.{"d"},
            .codec = .SNAPPY,
        }),
        try encoder.encodeColumn(a, .{
            .values = .{ .i64 = .{ .values = &st_vals, .def_levels = &st_defs, .max_def = 2, .has_nulls = true } },
            .schema_elem = &e_a,
            .path_in_schema = &.{ "st", "a" },
            .in_optional_group = true,
            .codec = .SNAPPY,
        }),
        try encoder.encodeColumn(a, .{
            .values = .{ .string = .{ .values = &emb_rows, .def_levels = &emb_defs, .max_def = 1, .has_nulls = true } },
            .schema_elem = &e_item,
            .path_in_schema = &.{ "emb", "list", "item" },
            .in_optional_group = true,
            .codec = .SNAPPY,
            .float_list = .f32,
        }),
    };
    var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = 3 };
    for (encs) |enc| {
        const off: i64 = @intCast(body.items.len);
        try body.appendSlice(a, enc.bytes);
        var cm = enc.meta;
        cm.data_page_offset += off;
        if (cm.dictionary_page_offset) |*d| d.* += off;
        rg.total_byte_size += cm.total_uncompressed_size;
        try rg.columns.append(a, .{ .file_path = null, .file_offset = off, .meta_data = cm });
    }
    var rgs: std.ArrayList(schema.RowGroup) = .empty;
    try rgs.append(a, rg);
    const meta: schema.FileMetaData = .{
        .version = 2,
        .schema = elems,
        .num_rows = 3,
        .row_groups = rgs,
        .created_by = null,
    };
    const in_rich = try writeFile(a, tmp.dir, "rich.parquet", try finishParquet(a, body.items, &meta));
    const out_rich = try std.fs.path.join(a, &.{ dir, "rich_out.parquet" });
    _ = try runRepack(a, .empty, in_rich, out_rich, null, 2);

    const rb = try zpq.local_fs.readFile(a, out_rich);
    const fm = try metadata.open(a, rb);
    try t.expectEqualStrings("my_root", fm.schema.items[0].name);
    try t.expectEqual(@as(?i32, 42), fm.schema.items[1].field_id);
    try t.expectEqualStrings("item", fm.schema.items[6].name);
    try t.expectEqual(schema.FieldRepetitionType.REQUIRED, fm.schema.items[6].repetition_type.?);
    const got_st = try readCol(i64, a, rb, &fm, 1);
    try t.expectEqualSlices(u32, &.{ 2, 1, 0 }, got_st.defs);
    const got_emb = try readCol(f32, a, rb, &fm, 2);
    try t.expectEqualSlices(u32, &.{ 2, 2, 1, 0 }, got_emb.defs);
    try t.expectEqual(@as(u32, @bitCast(@as(f32, -0.0))), @as(u32, @bitCast(got_emb.values[0])));
}

test "repack preserves private file permissions without widening, and remote S3/Azure inspect and repack work" {
    if (comptime zpq.test_skip.lacks(.posix))
        return zpq.test_skip.skipNeeding(.posix, "POSIX mode bits and loopback S3");
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);

    // 1. Private 0600 input -> 0600 new output AND 0600 replacing existing 0644 target; 0755 input -> never executable.
    const tiny = try zpq.local_fs.readFile(a, "packaging/fixtures/tiny.parquet");
    const priv_in = try writeFile(a, tmp.dir, "priv.parquet", tiny);
    const exec_in = try writeFile(a, tmp.dir, "exec.parquet", tiny);
    const wide_existing = try writeFile(a, tmp.dir, "wide.parquet", "placeholder");
    for ([_]struct { []const u8, std.posix.mode_t }{
        .{ "priv.parquet", 0o600 },
        .{ "exec.parquet", 0o755 },
        .{ "wide.parquet", 0o644 },
    }) |m| {
        const f = try tmp.dir.openFile(t.io, m[0], .{});
        defer f.close(t.io);
        try f.setPermissions(t.io, .fromMode(m[1]));
    }

    const priv_out = try std.fs.path.join(a, &.{ dir, "priv_out.parquet" });
    const exec_out = try std.fs.path.join(a, &.{ dir, "exec_out.parquet" });
    _ = try runRepack(a, .empty, priv_in, priv_out, null, 1);
    _ = try runRepack(a, .empty, priv_in, wide_existing, null, 1);
    _ = try runRepack(a, .empty, exec_in, exec_out, null, 1);
    const m_priv: u32 = @intCast((try tmp.dir.statFile(t.io, "priv_out.parquet", .{})).permissions.toMode() & 0o777);
    const m_wide: u32 = @intCast((try tmp.dir.statFile(t.io, "wide.parquet", .{})).permissions.toMode() & 0o777);
    const m_exec: u32 = @intCast((try tmp.dir.statFile(t.io, "exec_out.parquet", .{})).permissions.toMode() & 0o111);
    try t.expectEqual(@as(u32, 0o600), m_priv);
    try t.expectEqual(@as(u32, 0o600), m_wide);
    try t.expectEqual(@as(u32, 0), m_exec);

    // 2. Remote S3 inspect (bounded requests) + S3 -> local repack + same-object refusal + Azure SAS stripping.
    const emb_bytes = try makeSynth(a, .{ .codec = .ZSTD });
    var fake: zpq.io.fake_s3.FakeS3 = undefined;
    try fake.start(t.allocator);
    defer fake.deinit();
    try fake.serveBytes("data/emb.parquet", emb_bytes);
    try fake.serveBytes("data/tiny.parquet", tiny);
    const ep = try std.fmt.allocPrintSentinel(a, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{
        ep,
        "AWS_REGION=us-east-1",
        "AWS_ACCESS_KEY_ID=ak",
        "AWS_SECRET_ACCESS_KEY=sk",
    };
    const env = zpq.core.system.testEnv(&lines);

    const url = "s3://bkt/data/emb.parquet";
    const rep = try inspect_mod.inspect(a, env, url, false);
    try t.expect(rep.io.range_requests <= 5);
    try t.expectEqualStrings("unsplit_embeddings", rep.finding.kind);
    try t.expectEqualStrings(
        "zpq repack s3://bkt/data/emb.parquet --codec snappy -o emb.repacked.parquet",
        rep.finding.command.?,
    );
    try t.expectError(error.InputOutputSame, engine.output_remote.checkNotInput(t.allocator, env, url, &.{url}));
    const s3_out = try std.fs.path.join(a, &.{ dir, "from_s3.parquet" });
    try t.expect((try runRepack(a, env, "s3://bkt/data/tiny.parquet", s3_out, null, 2)).rows > 0);

    var fake_az: zpq.io.fake_azure.FakeAzure = undefined;
    try fake_az.start(t.allocator);
    defer fake_az.deinit();
    const secret = "REPACK_SAS_SECRET_42";
    const sas = "sv=2023-11-03&sp=rl&sig=" ++ secret;
    fake_az.auth_mode = .sas;
    fake_az.expected_sas = sas;
    try fake_az.putBlob("ctr", "dir/emb.parquet", emb_bytes, "\"e1\"");
    const az_ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake_az.port}, 0);
    const az_lines = [_:null]?[*:0]const u8{ az_ep, "AZURE_STORAGE_ACCOUNT=acct" };
    const az_rep = try inspect_mod.inspect(
        a,
        zpq.core.system.testEnv(&az_lines),
        "https://acct.blob.core.windows.net/ctr/dir/emb.parquet?" ++ sas,
        false,
    );
    try t.expect(std.mem.indexOf(u8, az_rep.path, secret) == null);
    try t.expect(std.mem.indexOf(u8, az_rep.finding.command.?, secret) == null);
}
