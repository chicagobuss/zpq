//! End-to-end tests for the engine Types Foundation (`Lane` vs `Meaning`, `INT32` width,
//! expression booleans, drifted globs & raw copy, and 192-bit wide DECIMAL sums).
const std = @import("std");
const C = @import("contract.zig");
const Query = @import("query.zig").Query;
const lp = @import("liteparser_c");
const bind = @import("meaning/bind.zig");
const shapes = @import("shapes.zig");
const Programs = @import("meaning/programs.zig").Programs;
const drive = @import("drive.zig");
const read = @import("read.zig");
const work = @import("work.zig");
const jsonl = @import("output/jsonl.zig");
const parquet_out = @import("output/parquet.zig");
const metadata = @import("../core/parquet/metadata.zig");
const schema = @import("../core/schema.zig");
const decimal = @import("../core/parquet/decimal.zig");
const dec_sum = @import("../core/dec_sum.zig");
const fastpath = @import("../core/writer/fastpath.zig");
const frame = @import("../core/parquet/frame.zig");
const Diag = @import("../core/diag.zig").Diag;

const futex_io = std.Io.Threaded.global_single_threaded.io();

/// The first column of SELECT `expr` over the rows `keep` has of `columns`, as text: its type and its values, or
/// the name of the error.
fn shown(
    a: std.mem.Allocator,
    parse: *lp.arena_t,
    fields: C.Schema,
    columns: []const C.Column,
    keep: u64,
    expr: []const u8,
) ![]const u8 {
    const Table = struct {
        fn describe(at: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            const schema_of: *const C.Schema = @ptrCast(@alignCast(at));
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = schema_of.* };
        }
    };
    var table = fields;
    const sql = try std.fmt.allocPrint(a, "SELECT {s} AS r FROM t", .{expr});
    var p: Programs = .{ .arena = a, .parse = parse };
    const bound = try bind.bind(a, &p, .{ .ctx = @ptrCast(&table), .describe = Table.describe }, sql, .{});
    const pid = bound.relations[1].does.rows.project.?[0];
    const reads = bound.relations[0].does.source.columns;
    const tile = try a.alloc(C.Column, reads.len);
    for (reads, tile) |read_col, *dst| dst.* = columns[read_col.column.id.index()];
    var out: std.Io.Writer.Allocating = .init(a);
    const w = &out.writer;
    try w.print("{f}", .{p.of(pid).field.meaning});
    const col = p.evaluator().eval(pid, .{ .len = 4, .keep = &.{keep}, .columns = tile }, .{ .allocator = a, .bytes = 1 << 20 }) catch |err| {
        try w.print(" {s}", .{@errorName(err)});
        return out.written();
    };
    for (0..4) |row| {
        if (keep >> @intCast(row) & 1 == 0) continue;
        const value = @import("work/rows.zig").value(col, row) orelse {
            try w.writeAll(" NULL");
            continue;
        };
        switch (value) {
            .bytes => |text| if (std.unicode.Utf8View.init(text)) |view| {
                try w.writeAll(" '");
                var points = view.iterator();
                while (points.nextCodepointSlice()) |point| switch (std.unicode.utf8Decode(point) catch unreachable) {
                    0xa0, 0x3000 => |space| try w.print("\\u{{{x}}}", .{space}),
                    else => try w.writeAll(point),
                };
                try w.writeAll("'");
            } else |_| try w.print(" x'{x}'", .{text}),
            .double => |v| if (std.math.isNan(v)) try w.writeAll(" nan") else try w.print(" {any}", .{v}),
            inline else => |v| try w.print(" {any}", .{v}),
        }
    }
    return out.written();
}

/// `table` has a line for each expression: EXPRESSION => what `shown` says of it.
fn expectShown(
    a: std.mem.Allocator,
    parse: *lp.arena_t,
    fields: C.Schema,
    columns: []const C.Column,
    keep: u64,
    table: []const u8,
) !void {
    var lines = std.mem.splitScalar(u8, table, '\n');
    while (lines.next()) |line| {
        errdefer std.debug.print("{s}\n", .{line});
        const at = std.mem.lastIndexOf(u8, line, " => ").?;
        try std.testing.expectEqualStrings(line[at + 4 ..], try shown(a, parse, fields, columns, keep, line[0..at]));
    }
}

pub fn writeParquetFile(a: std.mem.Allocator, dir: std.Io.Dir, name: []const u8, fields: C.Schema, tile: C.Tile) !void {
    const ps = try parquet_out.ParquetSink.init(a, fields, null);
    defer ps.deinit();
    const s = ps.sink();
    try s.write(s.ctx, .{ .tile = tile });
    try s.commit(s.ctx);
    var file = try dir.createFile(futex_io, name, .{ .truncate = true });
    defer file.close(futex_io);
    try file.writeStreamingAll(futex_io, ps.committed);
}

fn runJsonl(a: std.mem.Allocator, sql: []const u8, workers: usize) ![]u8 {
    return runJsonlWith(a, sql, .{ .workers = workers, .all_workers = true });
}

fn runJsonlWith(a: std.mem.Allocator, sql: []const u8, settings: @import("choose.zig").Settings) ![]u8 {
    var q: Query = undefined;
    try q.init(a, sql, settings, null, null);
    defer q.deinit();
    var aw: std.Io.Writer.Allocating = .init(a);
    errdefer aw.deinit();
    var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
    _ = try q.run(a, sink.sink());
    return try aw.toOwnedSlice();
}

fn runParquet(a: std.mem.Allocator, sql: []const u8, copies: bool, workers: usize) !struct {
    bytes: []u8,
    raw_rgs: usize,
    tile_rgs: usize,
} {
    var q: Query = undefined;
    try q.init(a, sql, .{ .workers = workers, .all_workers = true, .copies = copies }, null, null);
    defer q.deinit();
    const ps = try parquet_out.ParquetSink.init(a, q.schema(), q.parquetLayout());
    defer ps.deinit();
    _ = try q.run(a, ps.sink());
    return .{
        .bytes = try a.dupe(u8, ps.committed),
        .raw_rgs = ps.raw_rgs_copied,
        .tile_rgs = ps.tile_rgs_encoded,
    };
}

test "engine types: INT32 overflow on sum(p + r) and p * r, plus INT32 preserved in Parquet output" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const fields = [_]C.Field{
        .{ .name = "p", .meaning = C.Meaning.int32 },
        .{ .name = "r", .meaning = C.Meaning.int32 },
    };
    const ps = [_]i64{ std.math.maxInt(i32), 10 };
    const rs = [_]i64{ 2, 3 };
    try writeParquetFile(a, tmp.dir, "i32.parquet", &fields, .{
        .len = 2,
        .columns = &.{ .{ .data = .{ .int = &ps } }, .{ .data = .{ .int = &rs } } },
    });

    const path = try tmp.dir.realPathFileAlloc(futex_io, "i32.parquet", a);
    defer a.free(path);

    // sum(p + r) and p * r must refuse on 32-bit overflow rather than widening to INT64.
    const sql_sum = try std.fmt.allocPrint(a, "SELECT sum(p + r) AS s FROM '{s}'", .{path});
    defer a.free(sql_sum);
    try t.expectError(error.IntegerOverflowAdd, runJsonl(a, sql_sum, 1));

    const sql_mul = try std.fmt.allocPrint(a, "SELECT p * r AS m FROM '{s}'", .{path});
    defer a.free(sql_mul);
    try t.expectError(error.IntegerOverflowMul, runJsonl(a, sql_mul, 1));

    // Selecting p, r into Parquet (decoded tiles, not raw copy) preserves physical INT32!
    const sql_sel = try std.fmt.allocPrint(a, "SELECT p, r FROM '{s}'", .{path});
    defer a.free(sql_sel);
    const out = try runParquet(a, sql_sel, false, 1);
    defer a.free(out.bytes);
    var meta = try metadata.open(a, out.bytes);
    defer meta.deinit(a);
    try t.expectEqual(@as(usize, 3), meta.schema.items.len);
    try t.expectEqual(schema.Type.INT32, meta.schema.items[1].type.?);
    try t.expectEqual(schema.Type.INT32, meta.schema.items[2].type.?);
}

test "engine types: nullable INT32 x, x > 0 boolean, and numeric 0/1 through JSONL and Parquet" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const fields = [_]C.Field{
        .{ .name = "x", .meaning = C.Meaning.int32, .nullable = true },
    };
    const xs = [_]i64{ -5, 0, 7, 0 };
    const xv = [_]u64{0b0111}; // row 3 is NULL
    try writeParquetFile(a, tmp.dir, "bools.parquet", &fields, .{
        .len = 4,
        .columns = &.{.{ .valid = &xv, .data = .{ .int = &xs } }},
    });

    const path = try tmp.dir.realPathFileAlloc(futex_io, "bools.parquet", a);
    defer a.free(path);

    const sql = try std.fmt.allocPrint(
        a,
        "SELECT x, CASE WHEN x > 0 THEN TRUE WHEN x <= 0 THEN FALSE END AS pos, CASE WHEN x > 0 THEN 1 ELSE 0 END AS flag, TRUE AS t FROM '{s}'",
        .{path},
    );
    defer a.free(sql);

    const got = try runJsonl(a, sql, 2);
    defer a.free(got);
    const want =
        "{\"x\":-5,\"pos\":false,\"flag\":0,\"t\":true}\n" ++
        "{\"x\":0,\"pos\":false,\"flag\":0,\"t\":true}\n" ++
        "{\"x\":7,\"pos\":true,\"flag\":1,\"t\":true}\n" ++
        "{\"x\":null,\"pos\":null,\"flag\":0,\"t\":true}\n";
    try t.expectEqualStrings(want, got);

    // Round-trip through Parquet output: verify physical types AND read back via JSONL.
    const pq = try runParquet(a, sql, false, 2);
    defer a.free(pq.bytes);
    {
        var meta = try metadata.open(a, pq.bytes);
        defer meta.deinit(a);
        try t.expectEqual(schema.Type.INT32, meta.schema.items[1].type.?);
        try t.expectEqual(schema.Type.BOOLEAN, meta.schema.items[2].type.?);
        try t.expectEqual(schema.Type.BOOLEAN, meta.schema.items[4].type.?);
    }
    var f_out = try tmp.dir.createFile(futex_io, "bools_out.parquet", .{ .truncate = true });
    defer f_out.close(futex_io);
    try f_out.writeStreamingAll(futex_io, pq.bytes);
    const out_path = try tmp.dir.realPathFileAlloc(futex_io, "bools_out.parquet", a);
    defer a.free(out_path);
    const roundtrip_sql = try std.fmt.allocPrint(a, "SELECT x, pos, flag, t FROM '{s}'", .{out_path});
    defer a.free(roundtrip_sql);
    const rt = try runJsonl(a, roundtrip_sql, 1);
    defer a.free(rt);
    try t.expectEqualStrings(want, rt);
}

test "engine types: drifted DECIMAL glob (1.0 vs 1.00) in cuts, JOIN, and SELECT * -o in both file orders" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const schema_a = [_]C.Field{
        .{ .name = "k", .meaning = C.Meaning.int64 },
        .{ .name = "d", .meaning = .{ .decimal = .{ .precision = 9, .scale = 1 } } },
    };
    const schema_b = [_]C.Field{
        .{ .name = "k", .meaning = C.Meaning.int64 },
        .{ .name = "d", .meaning = .{ .decimal = .{ .precision = 10, .scale = 2 } } },
    };
    const ka = [_]i64{ 1, 2 };
    const da = [_]i64{ 10, 25 }; // 1.0, 2.5
    const kb = [_]i64{ 3, 4 };
    const db = [_]i64{ 100, 325 }; // 1.00, 3.25

    // Order 1: A (scale 1, converted) then B (scale 2, raw-copyable)
    try tmp.dir.createDir(futex_io, "ord1", .default_dir);
    var d1 = try tmp.dir.openDir(futex_io, "ord1", .{});
    defer d1.close(futex_io);
    try writeParquetFile(a, d1, "0_a.parquet", &schema_a, .{ .len = 2, .columns = &.{ .{ .data = .{ .int = &ka } }, .{ .data = .{ .int = &da } } } });
    try writeParquetFile(a, d1, "1_b.parquet", &schema_b, .{ .len = 2, .columns = &.{ .{ .data = .{ .int = &kb } }, .{ .data = .{ .int = &db } } } });

    // Order 2: B (scale 2, raw-copyable) then A (scale 1, converted)
    try tmp.dir.createDir(futex_io, "ord2", .default_dir);
    var d2 = try tmp.dir.openDir(futex_io, "ord2", .{});
    defer d2.close(futex_io);
    try writeParquetFile(a, d2, "0_b.parquet", &schema_b, .{ .len = 2, .columns = &.{ .{ .data = .{ .int = &kb } }, .{ .data = .{ .int = &db } } } });
    try writeParquetFile(a, d2, "1_a.parquet", &schema_a, .{ .len = 2, .columns = &.{ .{ .data = .{ .int = &ka } }, .{ .data = .{ .int = &da } } } });

    const p1_dir = try tmp.dir.realPathFileAlloc(futex_io, "ord1", a);
    defer a.free(p1_dir);
    const p2_dir = try tmp.dir.realPathFileAlloc(futex_io, "ord2", a);
    defer a.free(p2_dir);

    // 1. Filter WHERE d = 1.00 across drifted glob must keep BOTH file A's 1.0 and file B's 1.00!
    const sql_cut = try std.fmt.allocPrint(a, "SELECT k, d FROM '{s}/*.parquet' WHERE d = 1.00 ORDER BY k", .{p1_dir});
    defer a.free(sql_cut);
    const cut_out = try runJsonl(a, sql_cut, 2);
    defer a.free(cut_out);
    try t.expectEqualStrings("{\"k\":1,\"d\":1.00}\n{\"k\":3,\"d\":1.00}\n", cut_out);

    // 2. Cross-scale JOIN (1.0 = 1.00) via binder scale coercion.
    const sql_join = try std.fmt.allocPrint(
        a,
        "SELECT a.k AS ak, a.d AS ad, b.k AS bk, b.d AS bd FROM '{s}/0_a.parquet' a JOIN '{s}/1_b.parquet' b ON a.d = b.d",
        .{ p1_dir, p1_dir },
    );
    defer a.free(sql_join);
    const join_out = try runJsonl(a, sql_join, 2);
    defer a.free(join_out);
    try t.expectEqualStrings("{\"ak\":1,\"ad\":1.0,\"bk\":3,\"bd\":1.00}\n", join_out);

    // 3. SELECT * -o on drifted glob in BOTH file orders: mixes tiles from converted A and raw frames from B!
    for ([_][]const u8{ p1_dir, p2_dir }, [_][]const u8{
        "{\"k\":1,\"d\":1.00}\n{\"k\":2,\"d\":2.50}\n{\"k\":3,\"d\":1.00}\n{\"k\":4,\"d\":3.25}\n",
        "{\"k\":3,\"d\":1.00}\n{\"k\":4,\"d\":3.25}\n{\"k\":1,\"d\":1.00}\n{\"k\":2,\"d\":2.50}\n",
    }, 0..) |dir_path, want_jsonl, idx| {
        const sql_copy = try std.fmt.allocPrint(a, "SELECT * FROM '{s}/*.parquet'", .{dir_path});
        defer a.free(sql_copy);
        const pq = try runParquet(a, sql_copy, true, 2);
        defer a.free(pq.bytes);
        // File B matches settled DECIMAL(10, 2) -> raw copied; File A was DECIMAL(9, 1) -> decoded tile!
        try t.expectEqual(@as(usize, 1), pq.raw_rgs);
        try t.expectEqual(@as(usize, 1), pq.tile_rgs);

        var meta = try metadata.open(a, pq.bytes);
        defer meta.deinit(a);
        const dk = decimal.kindFromSchema(&meta.schema.items[2]).?;
        try t.expectEqual(@as(i32, 10), dk.precision);
        try t.expectEqual(@as(i32, 2), dk.scale);

        const out_name = if (idx == 0) "merged1.parquet" else "merged2.parquet";
        var f_out = try tmp.dir.createFile(futex_io, out_name, .{ .truncate = true });
        defer f_out.close(futex_io);
        try f_out.writeStreamingAll(futex_io, pq.bytes);
        const out_path = try tmp.dir.realPathFileAlloc(futex_io, out_name, a);
        defer a.free(out_path);
        const check_sql = try std.fmt.allocPrint(a, "SELECT k, d FROM '{s}'", .{out_path});
        defer a.free(check_sql);
        const got = try runJsonl(a, check_sql, 1);
        defer a.free(got);
        try t.expectEqualStrings(want_jsonl, got);
    }

    // 4. ParquetSink rejects an incompatible raw frame (DECIMAL(9, 1) frame fed to DECIMAL(10, 2) sink).
    {
        const a_bytes = try d1.readFileAlloc(futex_io, "0_a.parquet", a, .limited(1 << 20));
        defer a.free(a_bytes);
        var a_meta = try metadata.open(a, a_bytes);
        defer a_meta.deinit(a);
        const rg = &a_meta.row_groups.items[0];
        const span = (try fastpath.rowGroupByteRange(rg, a_bytes.len)).?;
        const desc: frame.RawRowGroup = .{ .meta = &a_meta, .rg = rg, .byte_origin = span.start };
        const ps = try parquet_out.ParquetSink.init(a, &schema_b, null);
        defer ps.deinit();
        const s = ps.sink();
        try t.expectError(error.SchemaMismatch, s.write(s.ctx, .{ .frame = .{
            .rows = @intCast(rg.num_rows),
            .format = frame.format,
            .metadata = &desc,
            .bytes = a_bytes[span.start .. span.start + span.len],
            .retain = undefined,
        } }));
    }
}

test "engine types: whole row groups are copied between filtered ones, in order and under any limit" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    // File n holds 1000n to 1000n + 499, in one row group.
    const fields = [_]C.Field{
        .{ .name = "id", .meaning = C.Meaning.int64, .nullable = false },
        .{ .name = "s", .meaning = .text, .nullable = false },
    };
    var ids: [500]i64 = undefined;
    var texts: [500]C.Text = undefined;
    var letters: [600]u8 = undefined;
    var random: std.Random.DefaultPrng = .init(7);
    for (&letters) |*letter| letter.* = random.random().intRangeAtMost(u8, 'a', 'z');
    for (0..7) |n| {
        for (&ids, &texts, 0..) |*id, *text, i| {
            id.* = @intCast(1000 * n + i);
            text.* = letters[i..][0..100];
        }
        var name: [16]u8 = undefined;
        try writeParquetFile(a, tmp.dir, try std.fmt.bufPrint(&name, "{d}.parquet", .{n}), &fields, .{
            .len = ids.len,
            .columns = &.{ .{ .data = .{ .int = &ids } }, .{ .data = .{ .bytes = &texts } } },
        });
    }
    const dir = try tmp.dir.realPathFileAlloc(futex_io, ".", a);
    defer a.free(dir);

    // The first is left out, the second and the last give a part, and those between are copied.
    const sql = try std.fmt.allocPrint(
        a,
        "SELECT * FROM '{s}/*.parquet' WHERE id > 1398 AND id <= 6002",
        .{dir},
    );
    defer a.free(sql);
    var done: usize = 0;
    for ([_]usize{ 1, 3, 8 }) |workers| for (0..40) |step| {
        // From far too little to more than enough.
        const limit: ?usize = if (step == 0) null else step * (24 << 10);
        var q: Query = undefined;
        q.init(a, sql, .{ .workers = workers, .all_workers = true, .copies = true, .memory = limit }, null, null) catch |err| {
            try t.expectEqual(error.ExceededMemoryBudget, err);
            continue;
        };
        defer q.deinit();
        const ps = try parquet_out.ParquetSink.init(a, q.schema(), q.parquetLayout());
        defer ps.deinit();
        _ = q.run(a, ps.sink()) catch |err| {
            try t.expectEqual(error.ExceededMemoryBudget, err);
            try t.expect(limit != null);
            continue;
        };
        done += 1;
        try t.expectEqual(4, ps.raw_rgs_copied);
        try t.expectEqual(2, ps.tile_rgs_encoded);
        var meta = try metadata.open(a, ps.committed);
        defer meta.deinit(a);
        const counts = [_]i64{ 101, 500, 500, 500, 500, 3 };
        try t.expectEqual(counts.len, meta.row_groups.items.len);
        for (counts, meta.row_groups.items, 1..) |count, rg, n| {
            try t.expectEqual(count, rg.num_rows);
            const stats = rg.columns.items[0].meta_data.?.statistics.?;
            const first: i64 = @intCast(if (n == 1) 1399 else 1000 * n);
            try t.expectEqual(first, std.mem.readInt(i64, stats.min_value.?[0..8], .little));
        }
    };
    try t.expect(done > 60 and done < 120);
}

test "engine types: wide DECIMAL(38,0) 192-bit SUM recovery, overflow, narrow DECIMAL(18,2) SUM, and window SUM" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const fields = [_]C.Field{
        .{ .name = "k", .meaning = .text },
        .{ .name = "d18", .meaning = .{ .decimal = .{ .precision = 18, .scale = 2 } } },
        .{ .name = "d38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 0 } } },
    };
    const m: i128 = 9 * dec_sum.pow10(37); // 9e37: M + M > maxInt(i128), M + M - M = M!
    const ks = [_]C.Text{ "ok", "ok", "ok", "over", "over" };
    const d18s = [_]i64{ 5_000_000_000_000_000_00, 5_000_000_000_000_000_00, 123_45, 100, 200 };
    const d38s = [_]i128{ m, m, -m, m, m };
    try writeParquetFile(a, tmp.dir, "dec.parquet", &fields, .{
        .len = 5,
        .columns = &.{
            .{ .data = .{ .bytes = &ks } },
            .{ .data = .{ .int = &d18s } },
            .{ .data = .{ .wide = &d38s } },
        },
    });

    const path = try tmp.dir.realPathFileAlloc(futex_io, "dec.parquet", a);
    defer a.free(path);

    // 1. SUM(d38) over (M, M, -M) recovers to M via 192-bit DecSum; SUM(d18) widens past i64 to DECIMAL(38, 2)!
    const sql_ok = try std.fmt.allocPrint(a, "SELECT k, count(*) AS n, sum(d18) AS s18, sum(d38) AS s38 FROM '{s}' WHERE k = 'ok' GROUP BY k", .{path});
    defer a.free(sql_ok);
    const got_ok = try runJsonl(a, sql_ok, 2);
    defer a.free(got_ok);
    try t.expectEqualStrings(
        "{\"k\":\"ok\",\"n\":3,\"s18\":10000000000000123.45,\"s38\":90000000000000000000000000000000000000}\n",
        got_ok,
    );

    // Verify Parquet output writes DECIMAL(38, 2) and DECIMAL(38, 0) as 16-byte FLBA.
    const pq_ok = try runParquet(a, sql_ok, false, 2);
    defer a.free(pq_ok.bytes);
    {
        var meta = try metadata.open(a, pq_ok.bytes);
        defer meta.deinit(a);
        const k18 = decimal.kindFromSchema(&meta.schema.items[3]).?;
        const k38 = decimal.kindFromSchema(&meta.schema.items[4]).?;
        try t.expectEqual(@as(i32, 38), k18.precision);
        try t.expectEqual(@as(i32, 2), k18.scale);
        try t.expectEqual(@as(i32, 38), k38.precision);
        try t.expectEqual(@as(i32, 0), k38.scale);
    }

    // 2. SUM(d38) over (M, M) overflows 38 digits cleanly with error.DecimalOverflow.
    const sql_over = try std.fmt.allocPrint(a, "SELECT k, sum(d38) AS s FROM '{s}' WHERE k = 'over' GROUP BY k", .{path});
    defer a.free(sql_over);
    try t.expectError(error.DecimalOverflow, runJsonl(a, sql_over, 2));

    // 3. Window SUM(d38) OVER (PARTITION BY k) shares the same 192-bit DecSum.
    const sql_win = try std.fmt.allocPrint(a, "SELECT k, sum(d38) OVER (PARTITION BY k) AS w38 FROM '{s}' WHERE k = 'ok'", .{path});
    defer a.free(sql_win);
    const got_win = try runJsonl(a, sql_win, 2);
    defer a.free(got_win);
    try t.expectEqualStrings(
        "{\"k\":\"ok\",\"w38\":90000000000000000000000000000000000000}\n" ++
            "{\"k\":\"ok\",\"w38\":90000000000000000000000000000000000000}\n" ++
            "{\"k\":\"ok\",\"w38\":90000000000000000000000000000000000000}\n",
        got_win,
    );
}

test "engine types: a DECIMAL that a file holds but its type doesn't allow is refused or answered, never wrapped" {
    const t = std.testing;
    const encoder = @import("../core/writer/encoder.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const n38: *const [38]u8 = &@splat('9');
    const n32 = n38[0..32];
    const z38: *const [38]u8 = &@splat('0');
    const z32 = z38[0..32];
    // Row by row: usual, the largest and the smallest that the type allows, the first beyond each, the lane's smallest.
    // The writer refuses a wide one that its type doesn't allow. So those are handed over as 16 bytes, without bounds.
    const File = struct {
        const nines = @as(i64, @intCast(dec_sum.pow10(18))) - 1;
        const nines_wide = dec_sum.pow10(38) - 1;
        const narrow = [_]i64{ -125, nines, -nines, nines + 1, -nines - 1, std.math.minInt(i64) };
        const wide = [_]i128{ -125, nines_wide, -nines_wide, nines_wide + 1, -nines_wide - 1, std.math.minInt(i128) };

        fn decimalOf(name: []const u8, precision: i32, scale: i32) schema.SchemaElement {
            return .{ .type = if (precision > 18) .FIXED_LEN_BYTE_ARRAY else .INT64, .type_length = if (precision > 18) 16 else null, .repetition_type = .REQUIRED, .name = name, .num_children = null, .converted_type = .DECIMAL, .logical_type = .{ .DECIMAL = .{ .scale = scale, .precision = precision } }, .scale = scale, .precision = precision, .field_id = null };
        }

        const elems = [_]schema.SchemaElement{
            .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 5, .scale = null, .precision = null, .field_id = null },
            .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null },
            decimalOf("d18", 18, 2),
            decimalOf("d38", 38, 0),
            decimalOf("d38s6", 38, 6),
            decimalOf("less_one", 38, 0),
        };

        fn chunk(aa: std.mem.Allocator, _: usize, n: usize, ci: usize, elem: *const schema.SchemaElement) !encoder.EncodedColumn {
            const path = try aa.dupe([]const u8, &.{elem.name});
            const ints = try aa.alloc(i64, n);
            const bytes = try aa.alloc([]const u8, n);
            for (ints, bytes, 0..) |*int, *one, i| {
                int.* = if (ci == 0) @intCast(i % few) else narrow[i % few];
                const big = std.mem.nativeToBig(i128, if (ci == 4) -1 else wide[i % few]);
                one.* = try aa.dupe(u8, std.mem.asBytes(&big));
            }
            var made = if (ci < 2)
                try encoder.encodeColumn(aa, .{ .values = .{ .i64 = .{ .values = ints } }, .schema_elem = elem, .path_in_schema = path, .dictionary_bloom = false })
            else
                try encoder.encodeColumn(aa, .{ .values = .{ .string = .{ .values = bytes } }, .schema_elem = elem, .path_in_schema = path, .dictionary_bloom = false });
            made.meta.statistics = null;
            return made;
        }

        const few = narrow.len;
    };
    const few = File.few;
    // In many rows that repeat a column can have a dictionary.
    for ([_][]const u8{ "few.parquet", "many.parquet" }, [_]usize{ few, 700 * few }) |name, n| {
        try writeCustomParquet(a, tmp.dir, name, &File.elems, 1, n, File.chunk);
        const path = try tmp.dir.realPathFileAlloc(futex_io, name, a);

        const refused = error.DecimalOverflow;
        const Want = anyerror![]const u8;
        for ([_]struct { []const u8, [few]Want }{
            .{ "-d18", .{ "1.25", "-9999999999999999.99", "9999999999999999.99", "-10000000000000000.00", "10000000000000000.00", refused } },
            .{ "-d38", .{ "125", "-" ++ n38, n38, "-1" ++ z38, "1" ++ z38, refused } },
            .{ "abs(d18)", .{ "1.25", "9999999999999999.99", "9999999999999999.99", "10000000000000000.00", "10000000000000000.00", refused } },
            .{ "abs(d38)", .{ "125", n38, n38, "1" ++ z38, "1" ++ z38, refused } },
            .{ "ceil(d18)", .{ "-1", "10000000000000000", "-9999999999999999", "10000000000000000", "-10000000000000000", "-92233720368547758" } },
            .{ "ceil(d38s6)", .{ "0", "1" ++ z32, "-" ++ n32, "1" ++ z32, "-1" ++ z32, "-170141183460469231731687303715884" } },
            .{ "ceil(d38)", .{ "-125", n38, "-" ++ n38, refused, refused, refused } },
            .{ "d38 % less_one", .{ "0", "0", "0", "0", "0", "0" } },
            // What stays in a lane beneath a NULL isn't a value.
            .{ "-nullif(d18, d18)", @splat("null") },
            .{ "abs(nullif(d38, d38))", @splat("null") },
        }) |case| {
            const what, const wants = case;
            for (wants, 0..) |want, id| {
                errdefer std.debug.print("{s} of row {d} in {s}\n", .{ what, id, name });
                const sql = try std.fmt.allocPrint(a, "SELECT DISTINCT {s} AS x FROM '{s}' WHERE id = {d}", .{ what, path, id });
                const text = want catch |err| {
                    try t.expectError(err, runJsonl(a, sql, 1));
                    continue;
                };
                try t.expectEqualStrings(try std.fmt.allocPrint(a, "{{\"x\":{s}}}\n", .{text}), try runJsonl(a, sql, 1));
            }
        }

        // Rows that nobody asks for aren't in the way.
        for ([_][]const u8{ "-d18", "abs(d18)", "-d38", "abs(d38)" }) |what| {
            const sql = try std.fmt.allocPrint(a, "SELECT max(CASE WHEN id = 0 THEN {s} END) AS x FROM '{s}'", .{ what, path });
            const want = if (std.mem.endsWith(u8, std.mem.trimEnd(u8, what, ")"), "d18")) "{\"x\":1.25}\n" else "{\"x\":125}\n";
            try t.expectEqualStrings(want, try runJsonl(a, sql, 1));
        }
    }
}

test "engine types: wide BIGINT sum answers in JSONL and refuses AggIntTooWide in Parquet" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const fields = [_]C.Field{.{ .name = "v", .meaning = C.Meaning.int64 }};
    const vs = [_]i64{
        3_000_000_000_000_000_000, 3_000_000_000_000_000_000,
        3_000_000_000_000_000_000, 3_000_000_000_000_000_000,
        3_000_000_000_000_000_000, 3_000_000_000_000_000_000,
        3_000_000_000_000_000_000, 3_000_000_000_000_000_000,
    };
    try writeParquetFile(a, tmp.dir, "wide.parquet", &fields, .{ .len = 8, .columns = &.{.{ .data = .{ .int = &vs } }} });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "wide.parquet", a);
    defer a.free(path);

    const sql = try std.fmt.allocPrint(a, "SELECT sum(v) AS s FROM '{s}'", .{path});
    defer a.free(sql);

    const got = try runJsonl(a, sql, 2);
    defer a.free(got);
    try t.expectEqualStrings("{\"s\":24000000000000000000}\n", got);

    try t.expectError(error.AggIntTooWide, runParquet(a, sql, false, 2));

    // `sum(i32) + 1` stays an integer (INT64 in Parquet), NOT DECIMAL(38,0), whereas `CAST(sum(i32) AS DECIMAL(10,0))` stays DECIMAL.
    {
        const s32 = [_]C.Field{.{ .name = "x", .meaning = C.Meaning.int32 }};
        const xs = [_]i64{ 10, 20, 30 };
        try writeParquetFile(a, tmp.dir, "sum_i32_expr.parquet", &s32, .{
            .len = 3,
            .columns = &.{.{ .data = .{ .int = &xs } }},
        });
        const p32 = try tmp.dir.realPathFileAlloc(futex_io, "sum_i32_expr.parquet", a);
        defer a.free(p32);

        const sql_int = try std.fmt.allocPrint(
            a,
            "SELECT sum(x) + 1 AS s1, CAST(sum(x) AS DECIMAL(10, 0)) AS sd FROM '{s}'",
            .{p32},
        );
        defer a.free(sql_int);
        const pq_int = try runParquet(a, sql_int, false, 1);
        defer a.free(pq_int.bytes);
        var meta = try metadata.open(a, pq_int.bytes);
        defer meta.deinit(a);
        try t.expectEqual(schema.Type.INT64, meta.schema.items[1].type.?);
        try t.expect(decimal.kindFromSchema(&meta.schema.items[1]) == null);
        try t.expect(decimal.kindFromSchema(&meta.schema.items[2]) != null);
    }
}

test "engine types: AVG of a DECIMAL refuses a mean that its type has no room for" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    // The type allows 14 digits, and the mean has four more.
    const fields = [_]C.Field{
        .{ .name = "k", .meaning = C.Meaning.int64 },
        .{ .name = "d", .meaning = .{ .decimal = .{ .precision = 14, .scale = 2 } } },
    };
    const nines = 99_999_999_999_999;
    try writeParquetFile(a, tmp.dir, "mean.parquet", &fields, .{ .len = 6, .columns = &.{
        .{ .data = .{ .int = &.{ 0, 0, 1, 1, 2, 2 } } },
        .{ .data = .{ .int = &.{ nines, nines, std.math.maxInt(i64), 7, std.math.minInt(i64), std.math.minInt(i64) } } },
    } });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "mean.parquet", a);
    for ([_][]const u8{
        "SELECT avg(d) AS m FROM '{s}' WHERE k = {d}",
        "SELECT avg(d) AS m FROM '{s}' WHERE k = {d} GROUP BY k",
        "SELECT DISTINCT avg(d) OVER () AS m FROM '{s}' WHERE k = {d}",
        "SELECT DISTINCT avg(d) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS m FROM '{s}' WHERE k = {d}",
    }) |form| for (0..3) |k| {
        const of_file = try std.mem.replaceOwned(u8, a, form, "{s}", path);
        const sql = try std.mem.replaceOwned(u8, a, of_file, "{d}", &.{'0' + @as(u8, @intCast(k))});
        errdefer std.debug.print("{s}\n", .{sql});
        if (k == 0) {
            try t.expectEqualStrings("{\"m\":999999999999.990000}\n", try runJsonl(a, sql, 1));
        } else try t.expectError(error.DecimalOverflow, runJsonl(a, sql, 1));
    };
}

test "engine types: drifted INT32 + nullable DOUBLE glob settles to DOUBLE, inexact INT64 refuses IntegerNotDouble" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    // 1. INT32 + nullable DOUBLE -> settles to nullable DOUBLE and answers cleanly.
    {
        try tmp.dir.createDir(futex_io, "i32_f64", .default_dir);
        var d = try tmp.dir.openDir(futex_io, "i32_f64", .{});
        defer d.close(futex_io);
        const s0 = [_]C.Field{.{ .name = "v", .meaning = C.Meaning.int32 }};
        const s1 = [_]C.Field{.{ .name = "v", .meaning = C.Meaning.float64, .nullable = true }};
        const v0 = [_]i64{ 10, -2 };
        const v1 = [_]f64{ 1.5, 0.0 };
        const v1_valid = [_]u64{0b01};
        try writeParquetFile(a, d, "0.parquet", &s0, .{ .len = 2, .columns = &.{.{ .data = .{ .int = &v0 } }} });
        try writeParquetFile(a, d, "1.parquet", &s1, .{ .len = 2, .columns = &.{.{ .valid = &v1_valid, .data = .{ .double = &v1 } }} });
        const dir_path = try tmp.dir.realPathFileAlloc(futex_io, "i32_f64", a);
        defer a.free(dir_path);
        const sql = try std.fmt.allocPrint(a, "SELECT v FROM '{s}/*.parquet'", .{dir_path});
        defer a.free(sql);
        const got = try runJsonl(a, sql, 2);
        defer a.free(got);
        try t.expectEqualStrings("{\"v\":10}\n{\"v\":-2}\n{\"v\":1.5}\n{\"v\":null}\n", got);
    }

    // 2. INT64 holding (1 << 53) + 1 + nullable DOUBLE -> refuses with error.IntegerNotDouble.
    {
        try tmp.dir.createDir(futex_io, "i64x_f64", .default_dir);
        var d = try tmp.dir.openDir(futex_io, "i64x_f64", .{});
        defer d.close(futex_io);
        const s0 = [_]C.Field{.{ .name = "v", .meaning = C.Meaning.int64 }};
        const s1 = [_]C.Field{.{ .name = "v", .meaning = C.Meaning.float64, .nullable = true }};
        const v0 = [_]i64{(@as(i64, 1) << 53) + 1};
        const v1 = [_]f64{1.5};
        try writeParquetFile(a, d, "0.parquet", &s0, .{ .len = 1, .columns = &.{.{ .data = .{ .int = &v0 } }} });
        try writeParquetFile(a, d, "1.parquet", &s1, .{ .len = 1, .columns = &.{.{ .data = .{ .double = &v1 } }} });
        const dir_path = try tmp.dir.realPathFileAlloc(futex_io, "i64x_f64", a);
        defer a.free(dir_path);
        const sql = try std.fmt.allocPrint(a, "SELECT v FROM '{s}/*.parquet'", .{dir_path});
        defer a.free(sql);
        try t.expectError(error.IntegerNotDouble, runJsonl(a, sql, 1));

        // 3. In a dictionary it is an error only for a query that gets as far as its row.
        var many: [8193]i64 = @splat(1);
        many[many.len - 1] = v0[0];
        try writeParquetFile(a, d, "0.parquet", &s0, .{ .len = many.len, .columns = &.{.{ .data = .{ .int = &many } }} });
        for ([_][]const u8{ " LIMIT 1", "" }) |limit| {
            const filtered = try std.fmt.allocPrint(a, "SELECT v FROM '{s}/*.parquet' WHERE v+1>0{s}", .{ dir_path, limit });
            defer a.free(filtered);
            if (limit.len == 0) {
                try t.expectError(error.IntegerNotDouble, runJsonl(a, filtered, 1));
                continue;
            }
            const got = try runJsonl(a, filtered, 1);
            defer a.free(got);
            try t.expectEqualStrings("{\"v\":1}\n", got);
        }
    }
}

test "engine types: a value that the common type has no place for is an error, though its row loses" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    // File 0 has one row, which comes last in every query below. Its integer isn't a DOUBLE, and the other file has DOUBLEs.
    const n = 20_000;
    const k = C.Field{ .name = "k", .meaning = C.Meaning.int64 };
    const name = C.Field{ .name = "name", .meaning = .text };
    const s0 = [_]C.Field{ k, .{ .name = "v", .meaning = C.Meaning.int64 }, name };
    const s1 = [_]C.Field{ k, .{ .name = "v", .meaning = C.Meaning.float64, .nullable = true }, name };
    const ks = try a.alloc(i64, n);
    for (ks, 0..) |*one, i| one.* = @intCast(i);
    const vs = try a.alloc(f64, n);
    @memset(vs, 1.5);
    const names = try a.alloc(C.Text, n);
    @memset(names, "somebody");
    try tmp.dir.createDir(futex_io, "all", .default_dir);
    var d = try tmp.dir.openDir(futex_io, "all", .{});
    defer d.close(futex_io);
    try writeParquetFile(a, d, "0.parquet", &s0, .{ .len = 1, .columns = &.{
        .{ .data = .{ .int = &.{n + 1} } },
        .{ .data = .{ .int = &.{(1 << 53) + 1} } },
        .{ .data = .{ .bytes = &.{"nobody"} } },
    } });
    try writeParquetFile(a, d, "1.parquet", &s1, .{ .len = n, .columns = &.{
        .{ .data = .{ .int = ks } },
        .{ .data = .{ .double = vs } },
        .{ .data = .{ .bytes = names } },
    } });
    // With more rows than the folder, so that this one is what a join holds.
    const asked = try a.alloc(i64, 2 * n);
    for (asked, 0..) |*one, i| one.* = ([_]i64{ 5, 6, n + 1 })[i % 3];
    try writeParquetFile(a, tmp.dir, "asks.parquet", &.{k}, .{ .len = asked.len, .columns = &.{.{ .data = .{ .int = asked } }} });
    const dir = try tmp.dir.realPathFileAlloc(futex_io, "all", a);
    const asks = try tmp.dir.realPathFileAlloc(futex_io, "asks.parquet", a);

    for ([_]struct { []const u8, ?[]const u8 }{
        .{ try std.fmt.allocPrint(a, "SELECT v FROM '{s}/*.parquet' ORDER BY k + 1 LIMIT 1", .{dir}), null },
        .{ try std.fmt.allocPrint(a, "SELECT v, name FROM '{s}/*.parquet' ORDER BY k + 1 LIMIT 1", .{dir}), null },
        .{ try std.fmt.allocPrint(a, "SELECT x.w FROM (SELECT k, v AS w FROM '{s}/*.parquet') x ORDER BY x.k + 1 LIMIT 1", .{dir}), null },
        .{ try std.fmt.allocPrint(a, "SELECT y.v, y.name FROM '{s}' x JOIN '{s}/*.parquet' y ON x.k = y.k ORDER BY x.k + 1 LIMIT 1", .{ asks, dir }), null },
        // Nobody asks for the value.
        .{ try std.fmt.allocPrint(a, "SELECT name FROM '{s}/*.parquet' ORDER BY k + 1 LIMIT 1", .{dir}), "{\"name\":\"somebody\"}\n" },
    }) |case| {
        const sql, const want = case;
        errdefer std.debug.print("in {s}\n", .{sql});
        for ([_]usize{ 1, 3 }) |workers| for ([_][2]bool{ .{ true, false }, .{ false, false }, .{ false, true } }) |how| {
            const one_form, const scan_all = how;
            errdefer std.debug.print("{d} workers, one form: {}, all rows: {}\n", .{ workers, one_form, scan_all });
            var q: Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true, .one_form = one_form, .scan_all = scan_all }, null, null);
            defer q.deinit();
            var out: std.Io.Writer.Allocating = .init(a);
            var sink = jsonl.Sink.init(q.schema(), &out.writer, null);
            if (want) |text| {
                _ = try q.run(t.allocator, sink.sink());
                try t.expectEqualStrings(text, out.written());
            } else try t.expectError(error.IntegerNotDouble, q.run(t.allocator, sink.sink()));
        };
    }
}

test "engine types: a value that the common type has no place for is an error in both forms of a join" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    // One table in two files. The first has one row, which no query below shows, and its integer isn't a DOUBLE. The
    // other has DOUBLEs.
    const n = 20_000;
    const k = C.Field{ .name = "k", .meaning = C.Meaning.int64 };
    const name = C.Field{ .name = "name", .meaning = .text };
    const s0 = [_]C.Field{ k, .{ .name = "v", .meaning = C.Meaning.int64 }, name };
    const s1 = [_]C.Field{ k, .{ .name = "v", .meaning = C.Meaning.float64, .nullable = true }, name };
    const ks = try a.alloc(i64, 2 * n);
    for (ks, 0..) |*one, i| one.* = @intCast(i);
    const vs = try a.alloc(f64, n);
    @memset(vs, 1.5);
    const names = try a.alloc(C.Text, n);
    @memset(names, "somebody");
    try tmp.dir.createDir(futex_io, "held", .default_dir);
    var d = try tmp.dir.openDir(futex_io, "held", .{});
    defer d.close(futex_io);
    try writeParquetFile(a, d, "0.parquet", &s0, .{ .len = 1, .columns = &.{
        .{ .data = .{ .int = &.{n + 1} } },
        .{ .data = .{ .int = &.{(1 << 53) + 1} } },
        .{ .data = .{ .bytes = &.{"nobody"} } },
    } });
    try writeParquetFile(a, d, "1.parquet", &s1, .{ .len = n, .columns = &.{
        .{ .data = .{ .int = ks[0..n] } },
        .{ .data = .{ .double = vs } },
        .{ .data = .{ .bytes = names } },
    } });
    // With more rows than that table it is the one that is read.
    try writeParquetFile(a, tmp.dir, "many.parquet", &.{k}, .{ .len = 2 * n, .columns = &.{.{ .data = .{ .int = ks } }} });
    try writeParquetFile(a, tmp.dir, "few.parquet", &.{k}, .{ .len = 3, .columns = &.{.{ .data = .{ .int = &.{ 5, 6, 7 } } }} });
    const held = try tmp.dir.realPathFileAlloc(futex_io, "held", a);
    const many = try tmp.dir.realPathFileAlloc(futex_io, "many.parquet", a);
    const few = try tmp.dir.realPathFileAlloc(futex_io, "few.parquet", a);

    for ([_]struct { []const u8, ?[]const u8 }{
        // The names are read for the last row alone, but the numbers beside them for all.
        .{ try std.fmt.allocPrint(a, "SELECT y.v, y.name FROM '{s}' x JOIN '{s}/*.parquet' y ON x.k = y.k ORDER BY x.k LIMIT 1", .{ many, held }), null },
        .{ try std.fmt.allocPrint(a, "SELECT y.v, y.name FROM '{s}' x LEFT JOIN '{s}/*.parquet' y ON x.k = y.k ORDER BY x.k LIMIT 1", .{ few, held }), null },
        // Nobody reads this key of the groups, and yet it can't be left out.
        .{ try std.fmt.allocPrint(a, "SELECT y.name, count(*) AS n FROM '{s}' x JOIN '{s}/*.parquet' y ON x.k = y.k GROUP BY y.k, y.name, y.v ORDER BY n, y.k LIMIT 1", .{ many, held }), null },
        // Nobody asks for the number.
        .{ try std.fmt.allocPrint(a, "SELECT y.name FROM '{s}' x JOIN '{s}/*.parquet' y ON x.k = y.k ORDER BY x.k LIMIT 1", .{ many, held }), "{\"name\":\"somebody\"}\n" },
    }) |case| {
        const sql, const want = case;
        errdefer std.debug.print("in {s}\n", .{sql});
        for ([_]usize{ 1, 3 }) |workers| for ([_]bool{ true, false }) |one_form| {
            errdefer std.debug.print("{d} workers, one form: {}\n", .{ workers, one_form });
            var q: Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true, .one_form = one_form }, null, null);
            defer q.deinit();
            try t.expectEqual(one_form, q.bound.quicker == null);
            var out: std.Io.Writer.Allocating = .init(a);
            var sink = jsonl.Sink.init(q.schema(), &out.writer, null);
            if (want) |text| {
                _ = try q.run(t.allocator, sink.sink());
                try t.expectEqualStrings(text, out.written());
            } else try t.expectError(error.IntegerNotDouble, q.run(t.allocator, sink.sink()));
        };
    }
}

test "engine types: whether a table of WITH is kept doesn't decide if a value without a place in its type is met" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const double = [_]C.Field{.{ .name = "v", .meaning = C.Meaning.float64 }};
    const int = [_]C.Field{.{ .name = "v", .meaning = C.Meaning.int64 }};
    const odd = [_]i64{(1 << 53) + 1};
    for ([_][]const u8{ "last", "first" }, [_][2][]const u8{ .{ "0", "1" }, .{ "1", "0" } }) |dir, names| {
        try tmp.dir.createDir(futex_io, dir, .default_dir);
        var d = try tmp.dir.openDir(futex_io, dir, .{});
        defer d.close(futex_io);
        const name = try std.fmt.allocPrint(a, "{s}.parquet", .{names[0]});
        const other = try std.fmt.allocPrint(a, "{s}.parquet", .{names[1]});
        try writeParquetFile(a, d, name, &double, .{ .len = 1, .columns = &.{.{ .data = .{ .double = &.{1.5} } }} });
        try writeParquetFile(a, d, other, &int, .{ .len = 1, .columns = &.{.{ .data = .{ .int = &odd } }} });
    }
    // A sample doesn't get as far as the word.
    const many: [20_000][3]u8 = @splat("42\n".*);
    const word = try std.mem.concat(a, u8, &.{ "v\n", std.mem.asBytes(&many), "x\n" });
    const at = "2023-01-01 00:00:00.123456";
    const times: [2000][at.len + 1]u8 = @splat((at ++ "\n").*);
    const time = try std.mem.concat(a, u8, &.{ "v\n", std.mem.asBytes(&times), at ++ "789\n" });
    for ([_][2][]const u8{
        .{ "word.csv", word },
        .{ "time.csv", time },
        .{ "numbers.csv", "v\n1\n2\n" },
        .{ "bytes.csv", try std.mem.concat(a, u8, &.{ "v\n", std.mem.asBytes(&many), "x\n\xff\n" }) },
        .{ "early.csv", try std.mem.concat(a, u8, &.{ "v\nx\n", std.mem.asBytes(&many), "\xff\n" }) },
    }) |file| try tmp.dir.writeFile(futex_io, .{ .sub_path = file[0], .data = file[1] });

    const Options = @FieldType(read.Transport, "csv");
    const Case = struct {
        files: []const u8,
        csv: Options = .{},
        select: []const u8 = "v",
        /// The first row, or why there is none.
        want: anyerror![]const u8,
    };
    const as_int: Options = .{ .types = &.{.{ .column = "v", .type = .{ .kind = .int64 } }} };
    const as_text: Options = .{ .types = &.{.{ .column = "v", .type = .{ .kind = .string } }} };
    const sampled: Options = .{ .strict = true, .sample_bytes = 100 };
    for ([_]Case{
        // Whoever keeps the table meets the value wherever it is, and whoever reads it again could be through before.
        .{ .files = "last/*.parquet", .want = error.IntegerNotDouble },
        .{ .files = "first/*.parquet", .want = error.IntegerNotDouble },
        .{ .files = "word.csv", .csv = as_int, .want = error.CsvPinnedType },
        .{ .files = "word.csv", .csv = sampled, .want = error.CsvTypeChanged },
        .{ .files = "time.csv", .csv = sampled, .want = error.CsvTypeChanged },
        // In a CSV file that is so too for whoever only asks whether there is a value, and for a text that isn't UTF-8.
        .{ .files = "word.csv", .csv = as_int, .select = "1 AS v", .want = error.CsvPinnedType },
        .{ .files = "word.csv", .csv = sampled, .select = "1 AS v", .want = error.CsvTypeChanged },
        .{ .files = "bytes.csv", .csv = as_text, .want = error.CsvPinnedType },
        .{ .files = "bytes.csv", .csv = as_text, .select = "1 AS v", .want = error.CsvPinnedType },
        .{ .files = "early.csv", .csv = sampled, .want = error.CsvTypeChanged },
        .{ .files = "early.csv", .csv = sampled, .select = "1 AS v", .want = error.CsvTypeChanged },
        // In a Parquet file, whether there is a value doesn't depend on its type. Anything in UTF-8 is a text.
        .{ .files = "last/*.parquet", .select = "1 AS v", .want = "{\"v\":1}\n" },
        .{ .files = "first/*.parquet", .select = "1 AS v", .want = "{\"v\":1}\n" },
        .{ .files = "word.csv", .csv = as_text, .want = "{\"v\":\"42\"}\n" },
        .{ .files = "word.csv", .want = "{\"v\":\"42\"}\n" },
        .{ .files = "word.csv", .select = "1 AS v", .want = "{\"v\":1}\n" },
        .{ .files = "numbers.csv", .csv = sampled, .want = "{\"v\":1}\n" },
    }) |case| for ([_]usize{ 1, 3 }) |workers| {
        const root = try tmp.dir.realPathFileAlloc(futex_io, ".", a);
        const sql = try std.fmt.allocPrint(a, "WITH x AS (SELECT {s} FROM '{s}/{s}' WHERE v IS NOT NULL) " ++
            "SELECT v FROM x UNION ALL SELECT v FROM x LIMIT 1", .{ case.select, root, case.files });
        const again = if (case.want) |_| true else |_| false;
        var attempts: usize = 1;
        var n: usize = 0;
        while (n < attempts) : (n += 1) {
            errdefer std.debug.print("in {s}, {d} workers, attempt {d}\n", .{ sql, workers, n });
            var transport: read.Transport = .{ .gpa = t.allocator, .io = futex_io, .env = .empty, .csv = case.csv };
            defer transport.deinit();
            var q: Query = undefined;
            try q.init(t.allocator, sql, .{
                .workers = workers,
                .memory = 64 << 20,
                .all_workers = true,
            }, &transport, null);
            defer q.deinit();
            attempts = q.plan.attempts.len;
            try t.expectEqual(@as(usize, if (again) 4 else 2), attempts);
            try t.expectEqual(again, q.plan.attempts[attempts - 1].reads_again);
            // This one alone.
            const one = try a.dupe(C.Attempt, q.plan.attempts[n..][0..1]);
            one[0].edges = &.{};
            q.plan.attempts = one;
            var out: std.Io.Writer.Allocating = .init(a);
            var sink = jsonl.Sink.init(q.schema(), &out.writer, null);
            const ran = q.run(t.allocator, sink.sink());
            if (case.want) |text| {
                _ = try ran;
                try t.expectEqualStrings(text, out.written());
            } else |err| try t.expectError(err, ran);
        }
    };
}

test "engine types: every value of a CSV column whose type was given or sampled is looked at, whatever a query asks" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const good = "1,hello,10\n2,\"a\"\"b\",\n";
    const many: [2000][good.len]u8 = @splat(good.*);
    const records = std.mem.asBytes(&many);
    const head = "id,raw,v\n";
    for ([_][2][]const u8{
        .{ "bad.csv", try std.mem.concat(a, u8, &.{ head, records, "3,\"\"\"\xff\",x\n", good }) },
        // The one record that is looked at before anybody knows whether it is one.
        .{ "headless.csv", try std.mem.concat(a, u8, &.{ "0,\xff,1\n", good }) },
        .{ "one.good.csv", try std.mem.concat(a, u8, &.{ head, good }) },
    }) |file| try tmp.dir.writeFile(futex_io, .{ .sub_path = file[0], .data = file[1] });
    const root = try tmp.dir.realPathFileAlloc(futex_io, ".", a);

    const Options = @FieldType(read.Transport, "csv");
    const given: Options = .{ .types = &.{
        .{ .column = "raw", .type = .{ .kind = .string } },
        .{ .column = "v", .type = .{ .kind = .int64 } },
    } };
    const sampled: Options = .{ .strict = true, .sample_bytes = 100 };
    const headless: Options = .{
        .header = false,
        .types = &.{.{ .column = "column1", .type = .{ .kind = .string } }},
    };
    const Case = struct { csv: Options, files: []const u8, line: u64 = 4002, want: anyerror };
    for ([_]Case{
        .{ .csv = given, .files = "bad.csv", .want = error.CsvPinnedType },
        .{ .csv = given, .files = "*d.csv", .want = error.CsvPinnedType },
        .{ .csv = sampled, .files = "bad.csv", .want = error.CsvTypeChanged },
        .{ .csv = headless, .files = "headless.csv", .line = 1, .want = error.CsvPinnedType },
        // Nobody has given a type or stopped at a sample, so each column has one that holds all of its values.
        .{ .csv = .{}, .files = "bad.csv", .want = error.None },
    }) |case| for ([_][]const u8{
        "SELECT # FROM @",
        "SELECT count(#) AS n FROM @",
        "SELECT 1 AS n FROM @ WHERE # IS NULL",
        "SELECT count(*) AS n FROM @ WHERE # IS NOT NULL",
        "SELECT count(DISTINCT #) AS n FROM @",
        "SELECT sum(CASE WHEN # IS NULL THEN 1 ELSE 0 END) AS n FROM @",
        "SELECT x.id FROM @ x JOIN $ y ON x.id = y.id WHERE x.# IS NULL",
        "SELECT count(*) AS n FROM @",
    }, 0..) |form, i| for ([_]bool{ true, false }) |is_text| for ([_]usize{ 1, 3 }) |workers| {
        const has_header = case.csv.header orelse true;
        if (!has_header and (!is_text or i == 6)) continue;
        const name = if (!has_header) "column1" else if (is_text) "raw" else "v";
        const file = try std.fmt.allocPrint(a, "'{s}/{s}'", .{ root, case.files });
        const named = try std.mem.replaceOwned(u8, a, form, "#", name);
        const both = try std.mem.replaceOwned(u8, a, named, "@", file);
        const sql = try std.mem.replaceOwned(u8, a, both, "$", try std.fmt.allocPrint(a, "'{s}/one.good.csv'", .{root}));
        errdefer std.debug.print("{s}, {d} workers\n", .{ sql, workers });
        var transport: read.Transport = .{ .gpa = t.allocator, .io = futex_io, .env = .empty, .csv = case.csv };
        defer transport.deinit();
        var diag: Diag = .{};
        var q: Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = workers, .memory = 64 << 20, .all_workers = true }, &transport, &diag);
        defer q.deinit();
        var out: std.Io.Writer.Allocating = .init(a);
        var sink = jsonl.Sink.init(q.schema(), &out.writer, null);
        const ran = q.run(t.allocator, sink.sink());
        // Which records there are doesn't go by any value.
        if (i == 7 or case.want == error.None) {
            _ = try ran;
            continue;
        }
        try t.expectError(case.want, ran);
        try t.expectEqual(case.line, diag.detail.csv.line);
        try t.expectEqualStrings(name, diag.column.get());
    };
}

test "engine types: FLOAT keeps f32 semantics in WHERE f = i, JSONL output, and CAST(f AS VARCHAR)" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const fields = [_]C.Field{
        .{ .name = "f", .meaning = C.Meaning.float32 },
        .{ .name = "i", .meaning = C.Meaning.int64 },
    };
    const tenth: f32 = 0.1;
    const big: i64 = 16_777_217; // 2^24 + 1: rounds to 16777216.0 in f32, exact in f64!
    const f_big: f32 = @floatFromInt(big);
    const fs = [_]f64{ tenth, f_big };
    const is = [_]i64{ 0, big };
    try writeParquetFile(a, tmp.dir, "flt.parquet", &fields, .{
        .len = 2,
        .columns = &.{ .{ .data = .{ .double = &fs } }, .{ .data = .{ .int = &is } } },
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "flt.parquet", a);
    defer a.free(path);

    // 1. JSONL prints f32 0.1 as "0.1" (not 0.10000000149011612) and CAST(f AS VARCHAR) gives "0.1".
    const sql_txt = try std.fmt.allocPrint(a, "SELECT f, CAST(f AS VARCHAR) AS s FROM '{s}' WHERE i = 0", .{path});
    defer a.free(sql_txt);
    const got_txt = try runJsonl(a, sql_txt, 1);
    defer a.free(got_txt);
    try t.expectEqualStrings("{\"f\":0.1,\"s\":\"0.1\"}\n", got_txt);

    // 2. A FLOAT compared with a BIGINT rounds it to a FLOAT, as DuckDB does: 16777217 equals 16777216.0. A join of
    // the two says the same; UNION ALL refuses FLOAT with BIGINT with SetOperationTypes (matching 0.6.4).
    for ([_][2][]const u8{
        .{ "SELECT i FROM '{s}' WHERE f = i", "{\"i\":16777217}\n" },
        .{ "SELECT y.i FROM '{s}' AS x JOIN '{s}' AS y ON x.f = y.i", "{\"i\":16777217}\n" },
        .{ "SELECT y.i FROM '{s}' AS x JOIN '{s}' AS y ON y.i = x.f", "{\"i\":16777217}\n" },
    }) |case| {
        const sql = try std.mem.replaceOwned(u8, a, case[0], "{s}", path);
        defer a.free(sql);
        const got = try runJsonl(a, sql, 1);
        defer a.free(got);
        try t.expectEqualStrings(case[1], got);
    }
    {
        const sql = try std.mem.replaceOwned(u8, a, "SELECT f AS v FROM '{s}' WHERE i = 0 UNION ALL SELECT i FROM '{s}' WHERE i > 0", "{s}", path);
        defer a.free(sql);
        try t.expectError(error.SetOperationTypes, runJsonl(a, sql, 1));
    }
}

test "engine types: UINT8/16/32/64 order, filter cuts, GROUP BY/SUM, JOIN/UNION, Parquet round-trip, and drift" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const fields = [_]C.Field{
        .{ .name = "u8", .meaning = C.Meaning.uint8, .nullable = true },
        .{ .name = "u16", .meaning = C.Meaning.uint16 },
        .{ .name = "u32", .meaning = C.Meaning.uint32 },
        .{ .name = "u64", .meaning = C.Meaning.uint64, .nullable = true },
    };
    const u8s = [_]i64{ 0, 200, 255, 0 };
    const u8v = [_]u64{0b0111}; // row 3 NULL
    const u16s = [_]i64{ 0, 40_000, 65_535, 1 };
    const u32s = [_]i64{ 0, 100, std.math.maxInt(u32), 42 };
    const hi63: i128 = @as(i128, 1) << 63; // 9223372036854775808 (would be negative as signed i64!)
    const u64_max: i128 = std.math.maxInt(u64); // 18446744073709551615
    const u64s = [_]i128{ hi63, 0, u64_max, 0 };
    const u64v = [_]u64{0b0111}; // row 3 NULL
    try writeParquetFile(a, tmp.dir, "uints.parquet", &fields, .{
        .len = 4,
        .columns = &.{
            .{ .valid = &u8v, .data = .{ .int = &u8s } },
            .{ .data = .{ .int = &u16s } },
            .{ .data = .{ .int = &u32s } },
            .{ .valid = &u64v, .data = .{ .wide = &u64s } },
        },
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "uints.parquet", a);
    defer a.free(path);

    // 1. ORDER BY u64 LIMIT 1 with {2^63, 0, 2^64-1, NULL}: ASC gives 0 (NOT 2^63!), DESC gives 2^64-1!
    const sql_asc = try std.fmt.allocPrint(a, "SELECT u64 FROM '{s}' ORDER BY u64 ASC NULLS LAST LIMIT 1", .{path});
    defer a.free(sql_asc);
    const got_asc = try runJsonl(a, sql_asc, 2);
    defer a.free(got_asc);
    try t.expectEqualStrings("{\"u64\":0}\n", got_asc);

    const sql_desc = try std.fmt.allocPrint(a, "SELECT u64 FROM '{s}' ORDER BY u64 DESC NULLS LAST LIMIT 1", .{path});
    defer a.free(sql_desc);
    const got_desc = try runJsonl(a, sql_desc, 2);
    defer a.free(got_desc);
    try t.expectEqualStrings("{\"u64\":18446744073709551615}\n", got_desc);

    // 2. WHERE u32 = 4294967295 and WHERE u64 >= 9223372036854775808 (filter cuts + evaluation).
    const sql_u32 = try std.fmt.allocPrint(a, "SELECT u8, u16, u32, u64 FROM '{s}' WHERE u32 = 4294967295", .{path});
    defer a.free(sql_u32);
    const got_u32 = try runJsonl(a, sql_u32, 2);
    defer a.free(got_u32);
    try t.expectEqualStrings("{\"u8\":255,\"u16\":65535,\"u32\":4294967295,\"u64\":18446744073709551615}\n", got_u32);

    const sql_u64 = try std.fmt.allocPrint(a, "SELECT count(*) AS n, sum(u64) AS s FROM '{s}' WHERE u64 >= 9223372036854775808", .{path});
    defer a.free(sql_u64);
    const got_u64 = try runJsonl(a, sql_u64, 2);
    defer a.free(got_u64);
    try t.expectEqualStrings("{\"n\":2,\"s\":27670116110564327423}\n", got_u64);

    // 3. GROUP BY u64 (wide lane) with COUNT(*) and SUM(u32).
    const sql_grp = try std.fmt.allocPrint(a, "SELECT u64, count(*) AS n, sum(u32) AS s FROM '{s}' GROUP BY u64 ORDER BY u64 ASC NULLS LAST", .{path});
    defer a.free(sql_grp);
    const got_grp = try runJsonl(a, sql_grp, 2);
    defer a.free(got_grp);
    try t.expectEqualStrings(
        "{\"u64\":0,\"n\":1,\"s\":100}\n" ++
            "{\"u64\":9223372036854775808,\"n\":1,\"s\":0}\n" ++
            "{\"u64\":18446744073709551615,\"n\":1,\"s\":4294967295}\n" ++
            "{\"u64\":null,\"n\":1,\"s\":42}\n",
        got_grp,
    );

    // 4. Cross-width JOIN (u32 = u64) coerces via commonMeaning; cross-width unsigned UNION ALL refuses with
    // SetOperationTypes while same-width unsigned UNION ALL succeeds.
    const sql_join = try std.fmt.allocPrint(
        a,
        "SELECT a.u32, b.u64 FROM '{s}' a JOIN '{s}' b ON a.u32 = b.u64",
        .{ path, path },
    );
    defer a.free(sql_join);
    const got_join = try runJsonl(a, sql_join, 2);
    defer a.free(got_join);
    try t.expectEqualStrings("{\"u32\":0,\"u64\":0}\n", got_join);

    const sql_union_diff = try std.fmt.allocPrint(
        a,
        "SELECT u32 AS v FROM '{s}' WHERE u32 = 4294967295 UNION ALL SELECT u64 AS v FROM '{s}' WHERE u64 = 18446744073709551615",
        .{ path, path },
    );
    defer a.free(sql_union_diff);
    try t.expectError(error.SetOperationTypes, runJsonl(a, sql_union_diff, 2));

    const sql_union_same = try std.fmt.allocPrint(
        a,
        "SELECT u32 AS v FROM '{s}' WHERE u32 = 4294967295 UNION ALL SELECT u32 AS v FROM '{s}' WHERE u32 = 100",
        .{ path, path },
    );
    defer a.free(sql_union_same);
    const got_union_same = try runJsonl(a, sql_union_same, 2);
    defer a.free(got_union_same);
    try t.expectEqualStrings("{\"v\":4294967295}\n{\"v\":100}\n", got_union_same);

    // A BIGINT and a UBIGINT have only a wider type in common.
    const signed = try std.mem.replaceOwned(u8, a,
        \\SELECT b.u64 FROM (SELECT CAST(u32 AS BIGINT) AS n FROM '{s}') AS a JOIN '{s}' AS b ON a.n = b.u64
    , "{s}", path);
    defer a.free(signed);
    const got_signed = try runJsonl(a, signed, 2);
    defer a.free(got_signed);
    try t.expectEqualStrings("{\"u64\":0}\n", got_signed);

    // 5. Parquet output preserves exact unsigned logical + legacy converted types (UINT_8/16/32/64).
    const sql_pq = try std.fmt.allocPrint(a, "SELECT u8, u16, u32, u64 FROM '{s}'", .{path});
    defer a.free(sql_pq);
    const pq = try runParquet(a, sql_pq, false, 2);
    defer a.free(pq.bytes);
    {
        var meta = try metadata.open(a, pq.bytes);
        defer meta.deinit(a);
        try t.expect(schema.isUnsignedIntTo32(meta.schema.items[1]));
        try t.expect(schema.isUnsignedIntTo32(meta.schema.items[2]));
        try t.expect(schema.isUnsignedIntTo32(meta.schema.items[3]));
        try t.expect(schema.isUnsignedInt64(meta.schema.items[4]));
        try t.expectEqual(schema.ConvertedType.UINT_8, meta.schema.items[1].converted_type.?);
        try t.expectEqual(schema.ConvertedType.UINT_16, meta.schema.items[2].converted_type.?);
        try t.expectEqual(schema.ConvertedType.UINT_32, meta.schema.items[3].converted_type.?);
        try t.expectEqual(schema.ConvertedType.UINT_64, meta.schema.items[4].converted_type.?);
    }

    // 6. Files with other integer types beside a UINT64: only their types decide, not the maximum in a footer, which can
    // be false. Beside a UINT32 the column is a UINT64, beside an INT64 a BIGINT, with every value checked.
    const large: u64 = 10_000_000_000_000_000_000;
    for ([_]C.Meaning{ .uint32, .int64 }, [_][]const u8{ "beside_u32", "beside_i64" }) |narrow, folder| {
        try tmp.dir.createDir(futex_io, folder, .default_dir);
        var d = try tmp.dir.openDir(futex_io, folder, .{});
        defer d.close(futex_io);
        try writeParquetFile(a, d, "0.parquet", &.{.{ .name = "v", .meaning = narrow }}, .{ .len = 1, .columns = &.{.{ .data = .{ .int = &.{5} } }} });
        try writeParquetFile(a, d, "1.parquet", &.{.{ .name = "v", .meaning = C.Meaning.uint64 }}, .{ .len = 2, .columns = &.{.{ .data = .{ .wide = &.{ 10, large } } }} });
        const where = try tmp.dir.realPathFileAlloc(futex_io, folder, a);
        defer a.free(where);
        for ([_]bool{ false, true }) |lies| {
            if (lies) {
                const bytes = try d.readFileAlloc(futex_io, "1.parquet", a, .unlimited);
                defer a.free(bytes);
                const footer = bytes[bytes.len - 8 - std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little) ..];
                try t.expect(std.mem.replace(u8, footer, &std.mem.toBytes(large), &std.mem.toBytes(@as(u64, 100)), footer) > 0);
                try d.writeFile(futex_io, .{ .sub_path = "1.parquet", .data = bytes });
            }
            for ([_]bool{ false, true }) |scan_all| for ([_]struct { []const u8, []const u8 }{
                .{ "SELECT v FROM '{s}/*.parquet' ORDER BY v", "{\"v\":5}\n{\"v\":10}\n{\"v\":10000000000000000000}\n" },
                .{ "SELECT sum(v) AS v FROM '{s}/*.parquet'", "{\"v\":10000000000000000015}\n" },
                .{ "SELECT count(*) AS v FROM '{s}/*.parquet'", "{\"v\":3}\n" },
            }, 0..) |case, i| {
                const sql = try std.mem.replaceOwned(u8, a, case[0], "{s}", where);
                defer a.free(sql);
                errdefer std.debug.print("{s}, false maximum: {}, scan_all: {}\n", .{ sql, lies, scan_all });
                const got = runJsonlWith(a, sql, .{ .workers = 2, .all_workers = true, .scan_all = scan_all }) catch |err| {
                    try t.expect(narrow.eql(.int64) and i < 2);
                    try t.expectEqual(error.IntegerNotBigint, err);
                    continue;
                };
                defer a.free(got);
                try t.expect(narrow.eql(.uint32) or i == 2);
                try t.expectEqualStrings(case[1], got);
            };
        }
    }
}

test "engine types: DATE, TIME, and TIMESTAMP order, cuts, expressions, GROUP BY, JOIN, Parquet round-trip" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const ts_us_utc: C.Meaning = .{ .timestamp = .{ .unit = .micros, .utc = true } };
    const ts_ms_local: C.Meaning = .{ .timestamp = .{ .unit = .millis, .utc = false } };
    const time_ms_local: C.Meaning = .{ .time = .{ .unit = .millis, .utc = false } };
    const time_us_utc: C.Meaning = .{ .time = .{ .unit = .micros, .utc = true } };

    const fields = [_]C.Field{
        .{ .name = "d", .meaning = .date, .nullable = true },
        .{ .name = "ts_u", .meaning = ts_us_utc, .nullable = true },
        .{ .name = "ts_m", .meaning = ts_ms_local, .nullable = false },
        .{ .name = "t_ms", .meaning = time_ms_local, .nullable = false },
        .{ .name = "t_us", .meaning = time_us_utc, .nullable = false },
    };
    // 19723 = 2024-01-01, 19724 = 2024-01-02, 19725 = 2024-01-03
    // 1704067200000000 us = 2024-01-01 00:00:00Z
    // 1704153600000000 us = 2024-01-02 00:00:00Z
    // 3723456 ms = 01:02:03.456
    const ds = [_]i64{ 19725, 19723, 0, 19724 };
    const d_valid = [_]u64{0b1011};
    const tsu = [_]i64{ 1_704_240_000_000_000, 1_704_067_200_000_000, 1_704_153_600_000_000, 0 };
    const tsu_valid = [_]u64{0b0111};
    const tsm = [_]i64{ 1_704_240_000_000, 1_704_067_200_000, 1_704_153_600_000, 1_704_153_600_000 };
    const tms = [_]i64{ 3_723_456, 1_000, 3_723_456, 86_399_000 };
    const tus = [_]i64{ 3_723_456_000, 1_000_000, 3_723_456_000, 86_399_000_000 };

    try writeParquetFile(a, tmp.dir, "temporal.parquet", &fields, .{
        .len = 4,
        .columns = &.{
            .{ .valid = &d_valid, .data = .{ .int = &ds } },
            .{ .valid = &tsu_valid, .data = .{ .int = &tsu } },
            .{ .data = .{ .int = &tsm } },
            .{ .data = .{ .int = &tms } },
            .{ .data = .{ .int = &tus } },
        },
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "temporal.parquet", a);
    defer a.free(path);

    // 1. ORDER BY DATE + filter cut using ISO literal on DATE and TIME(MILLIS).
    const sql_cut = try std.fmt.allocPrint(
        a,
        "SELECT d, t_ms FROM '{s}' WHERE d >= '2024-01-02' AND t_ms = '01:02:03.456' ORDER BY d",
        .{path},
    );
    defer a.free(sql_cut);
    const got_cut = try runJsonl(a, sql_cut, 2);
    defer a.free(got_cut);
    try t.expectEqualStrings("{\"d\":19725,\"t_ms\":3723456}\n", got_cut);

    // 2. TIMESTAMP filter cut + YEAR / DATE_TRUNC / CAST AS VARCHAR expressions.
    const sql_expr = try std.fmt.allocPrint(
        a,
        "SELECT YEAR(d) AS y, CAST(d AS VARCHAR) AS ds, DATE_TRUNC('day', ts_u) AS day_ts FROM '{s}' WHERE ts_u >= '2024-01-02 00:00:00' ORDER BY ts_u",
        .{path},
    );
    defer a.free(sql_expr);
    const got_expr = try runJsonl(a, sql_expr, 2);
    defer a.free(got_expr);
    try t.expectEqualStrings(
        "{\"y\":null,\"ds\":null,\"day_ts\":1704153600000000}\n" ++
            "{\"y\":2024,\"ds\":\"2024-01-03\",\"day_ts\":1704240000000000}\n",
        got_expr,
    );

    // 3. GROUP BY TIME(MILLIS) and self-JOIN on DATE.
    const sql_grp = try std.fmt.allocPrint(
        a,
        "SELECT t_ms, count(*) AS c FROM '{s}' GROUP BY t_ms ORDER BY t_ms",
        .{path},
    );
    defer a.free(sql_grp);
    const got_grp = try runJsonl(a, sql_grp, 2);
    defer a.free(got_grp);
    try t.expectEqualStrings(
        "{\"t_ms\":1000,\"c\":1}\n{\"t_ms\":3723456,\"c\":2}\n{\"t_ms\":86399000,\"c\":1}\n",
        got_grp,
    );

    const sql_join = try std.fmt.allocPrint(
        a,
        "SELECT a.d, b.ts_m FROM '{s}' a JOIN '{s}' b ON a.d = b.d ORDER BY a.d",
        .{ path, path },
    );
    defer a.free(sql_join);
    const got_join = try runJsonl(a, sql_join, 2);
    defer a.free(got_join);
    try t.expectEqualStrings(
        "{\"d\":19723,\"ts_m\":1704067200000}\n" ++
            "{\"d\":19724,\"ts_m\":1704153600000}\n" ++
            "{\"d\":19725,\"ts_m\":1704240000000}\n",
        got_join,
    );

    // 4. SUM over DATE is refused (TypeMismatch).
    const sql_bad_sum = try std.fmt.allocPrint(a, "SELECT SUM(d) AS s FROM '{s}'", .{path});
    defer a.free(sql_bad_sum);
    try t.expectError(error.TypeMismatch, runJsonl(a, sql_bad_sum, 1));

    // 5. Parquet output preserves DATE, TIME (unit + UTC), and TIMESTAMP (unit + UTC) — both raw-copy and tile-encoded.
    const sql_raw = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{path});
    defer a.free(sql_raw);
    const raw_pq = try runParquet(a, sql_raw, true, 2);
    defer a.free(raw_pq.bytes);
    try t.expectEqual(@as(usize, 1), raw_pq.raw_rgs);

    const sql_enc = try std.fmt.allocPrint(
        a,
        "SELECT d, ts_u, ts_m, t_ms, t_us FROM '{s}' WHERE d IS NOT NULL ORDER BY d",
        .{path},
    );
    defer a.free(sql_enc);
    const enc_pq = try runParquet(a, sql_enc, false, 2);
    defer a.free(enc_pq.bytes);
    try t.expectEqual(@as(usize, 1), enc_pq.tile_rgs);
    {
        var meta = try metadata.open(a, enc_pq.bytes);
        defer meta.deinit(a);
        try t.expectEqual(schema.Type.INT32, meta.schema.items[1].type.?);
        try t.expect(meta.schema.items[1].effectiveLogicalType().? == .DATE);
        const lt_tsu = meta.schema.items[2].effectiveLogicalType().?.TIMESTAMP;
        try t.expect(lt_tsu.isAdjustedToUTC and lt_tsu.unit == .MICROS);
        const lt_tsm = meta.schema.items[3].effectiveLogicalType().?.TIMESTAMP;
        try t.expect(!lt_tsm.isAdjustedToUTC and lt_tsm.unit == .MILLIS);
        const lt_tms = meta.schema.items[4].effectiveLogicalType().?.TIME;
        try t.expect(meta.schema.items[4].type.? == .INT32 and !lt_tms.isAdjustedToUTC and lt_tms.unit == .MILLIS);
        const lt_tus = meta.schema.items[5].effectiveLogicalType().?.TIME;
        try t.expect(meta.schema.items[5].type.? == .INT64 and lt_tus.isAdjustedToUTC and lt_tus.unit == .MICROS);
    }
}

test "engine types: a TIME far outside a day compares by its value with a TIME in another unit" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const least = std.math.minInt(i64);
    const most = std.math.maxInt(i64);
    const last: i64 = @divTrunc(most, 1000); // The last microsecond that nanoseconds have room for.
    const usual = [_][3]i64{ .{ 1, 1_000, 1_000_000 }, .{ 2, 1_999, 2_000_001 }, .{ 86_399_999, 86_399_999_999, 86_399_999_999_999 } };
    const far = [_][3]i64{
        .{ 0, most, most },
        .{ 0, least, least },
        .{ 0, most, least },
        .{ 0, least, most },
        .{ 0, last, last * 1000 },
        .{ 0, -last, -last * 1000 },
        .{ 0, last + 1, (last + 1) *% 1000 },
        .{ 0, -last - 1, (-last - 1) *% 1000 },
        .{ std.math.maxInt(i32), last + 1, most },
        .{ std.math.minInt(i32), -last - 1, least },
    };
    // The far ones follow more than 64 usual rows and one that is NULL.
    const len = 150;
    const from = 100;
    var ids: [len]i64 = undefined;
    var ms: [len]i64 = undefined;
    var us: [len]i64 = undefined;
    var ns: [len]i64 = undefined;
    for (0..len) |i| {
        const row = if (i >= from and i < from + far.len) far[i - from] else usual[i % usual.len];
        ids[i] = @intCast(i);
        ms[i], us[i], ns[i] = row;
    }
    const gone = from - 1;
    us[gone] = most;
    var valid: [3]u64 = @splat(~@as(u64, 0));
    valid[gone / 64] &= ~(@as(u64, 1) << gone % 64);
    valid[2] = (1 << len - 128) - 1;

    const fields = [_]C.Field{
        .{ .name = "id", .meaning = C.Meaning.int64 },
        .{ .name = "ms", .meaning = .{ .time = .{ .unit = .millis, .utc = false } } },
        .{ .name = "us", .meaning = .{ .time = .{ .unit = .micros, .utc = false } }, .nullable = true },
        .{ .name = "ns", .meaning = .{ .time = .{ .unit = .nanos, .utc = false } } },
    };
    try writeParquetFile(a, tmp.dir, "times.parquet", &fields, .{ .len = len, .columns = &.{
        .{ .data = .{ .int = &ids } },
        .{ .data = .{ .int = &ms } },
        .{ .valid = &valid, .data = .{ .int = &us } },
        .{ .data = .{ .int = &ns } },
    } });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "times.parquet", a);

    const Side = struct { name: []const u8, vals: *const [len]i64, factor: i128 };
    const sides = [_]Side{
        .{ .name = "ms", .vals = &ms, .factor = 1_000_000 },
        .{ .name = "us", .vals = &us, .factor = 1_000 },
        .{ .name = "ns", .vals = &ns, .factor = 1 },
    };
    for (sides) |l| for (sides) |r| for ([_][]const u8{ "=", "<>", "<", "<=", ">", ">=" }) |op| {
        // Once with all rows, once with the usual ones alone.
        for ([_][]const u8{ "", " AND id < 100" }, [_]usize{ len, from }) |also, end| {
            var want: std.ArrayList(u8) = .empty;
            for (0..end) |i| {
                const nullable = std.mem.eql(u8, l.name, "us") or std.mem.eql(u8, r.name, "us");
                if (nullable and i == gone) continue;
                const order = std.math.order(l.vals[i] * l.factor, r.vals[i] * r.factor);
                const holds = switch (order) {
                    .eq => std.mem.indexOfScalar(u8, op, '=') != null,
                    .lt => op[0] == '<',
                    .gt => op[op.len - 1] == '>' or op[0] == '>',
                };
                if (holds) try want.print(a, "{{\"id\":{d}}}\n", .{i});
            }
            const sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE {s} {s} {s}{s}", .{ path, l.name, op, r.name, also });
            errdefer std.debug.print("{s}\n", .{sql});
            try t.expectEqualStrings(want.items, try runJsonl(a, sql, 1));
        }
    };

    // Also where the values come from elsewhere: a text that needs nanoseconds, groups, a CASE.
    for ([_][2][]const u8{
        .{ "SELECT count(*) AS n FROM '{s}' WHERE id >= 100 AND id < 110 AND us > '00:00:00.0000005'", "{\"n\":5}\n" },
        .{ "SELECT count(*) AS n FROM (SELECT id FROM '{s}' GROUP BY id HAVING max(us) > min(ns)) q WHERE id >= 100 AND id < 110", "{\"n\":4}\n" },
        .{ "SELECT sum(CASE WHEN us > ns THEN 1 ELSE 0 END) AS n FROM '{s}' WHERE id >= 100 AND id < 110", "{\"n\":4}\n" },
    }) |case| {
        const sql = try std.mem.replaceOwned(u8, a, case[0], "{s}", path);
        errdefer std.debug.print("{s}\n", .{sql});
        try t.expectEqualStrings(case[1], try runJsonl(a, sql, 1));
    }
}

test "engine types: NULL (null_only), INT96, and FLOAT16 end-to-end" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    // 1. NULL (null_only): standalone SELECT, WHERE IS NULL, GROUP BY, Parquet round-trip, and glob drift with INT64.
    {
        const s_null = [_]C.Field{
            .{ .name = "k", .meaning = C.Meaning.int64, .nullable = false },
            .{ .name = "n", .meaning = .null_only, .nullable = true },
        };
        const ks = [_]i64{ 1, 2 };
        const n_valid = [_]u64{0};
        const ns = [_]bool{ false, false };
        try writeParquetFile(a, tmp.dir, "null_only.parquet", &s_null, .{
            .len = 2,
            .columns = &.{
                .{ .data = .{ .int = &ks } },
                .{ .valid = &n_valid, .data = .{ .boolean = &ns } },
            },
        });
        const path = try tmp.dir.realPathFileAlloc(futex_io, "null_only.parquet", a);
        defer a.free(path);

        const sql = try std.fmt.allocPrint(a, "SELECT k, n FROM '{s}' WHERE n IS NULL ORDER BY k", .{path});
        defer a.free(sql);
        const got = try runJsonl(a, sql, 2);
        defer a.free(got);
        try t.expectEqualStrings("{\"k\":1,\"n\":null}\n{\"k\":2,\"n\":null}\n", got);

        const sql_grp = try std.fmt.allocPrint(a, "SELECT n, count(*) AS c FROM '{s}' GROUP BY n", .{path});
        defer a.free(sql_grp);
        const got_grp = try runJsonl(a, sql_grp, 2);
        defer a.free(got_grp);
        try t.expectEqualStrings("{\"n\":null,\"c\":2}\n", got_grp);

        const pq = try runParquet(a, sql, false, 2);
        defer a.free(pq.bytes);
        var meta = try metadata.open(a, pq.bytes);
        defer meta.deinit(a);
        try t.expect(meta.schema.items[2].isNullType());

        // Drifted glob: null_only + INT64 settles to nullable INT64.
        try tmp.dir.createDir(futex_io, "null_i64", .default_dir);
        var d = try tmp.dir.openDir(futex_io, "null_i64", .{});
        defer d.close(futex_io);
        try writeParquetFile(a, d, "0.parquet", &s_null, .{
            .len = 2,
            .columns = &.{
                .{ .data = .{ .int = &ks } },
                .{ .valid = &n_valid, .data = .{ .boolean = &ns } },
            },
        });
        const s_i64 = [_]C.Field{
            .{ .name = "k", .meaning = C.Meaning.int64, .nullable = false },
            .{ .name = "n", .meaning = C.Meaning.int64, .nullable = false },
        };
        const ks2 = [_]i64{3};
        const ns2 = [_]i64{42};
        try writeParquetFile(a, d, "1.parquet", &s_i64, .{
            .len = 1,
            .columns = &.{
                .{ .data = .{ .int = &ks2 } },
                .{ .data = .{ .int = &ns2 } },
            },
        });
        const dir_path = try tmp.dir.realPathFileAlloc(futex_io, "null_i64", a);
        defer a.free(dir_path);
        const sql_drift = try std.fmt.allocPrint(a, "SELECT k, n FROM '{s}/*.parquet' ORDER BY k", .{dir_path});
        defer a.free(sql_drift);
        const got_drift = try runJsonl(a, sql_drift, 2);
        defer a.free(got_drift);
        try t.expectEqualStrings("{\"k\":1,\"n\":null}\n{\"k\":2,\"n\":null}\n{\"k\":3,\"n\":42}\n", got_drift);
    }

    // 2. INT96: real fixture (mixed_int96.parquet) — SELECT, WHERE, GROUP BY, ORDER BY, raw-copy & tile-encoded Parquet.
    {
        const sql_sel = "SELECT h, g FROM 'ci/fixtures/parquet/mixed_int96.parquet' ORDER BY h, g";
        const got_sel = try runJsonl(a, sql_sel, 2);
        defer a.free(got_sel);
        try t.expect(got_sel.len > 0);
        // Same answer at 1 worker and 2 workers, and GROUP BY on INT96 works.
        const got_sel_1 = try runJsonl(a, sql_sel, 1);
        defer a.free(got_sel_1);
        try t.expectEqualStrings(got_sel_1, got_sel);

        const sql_grp = "SELECT h, count(*) AS c FROM 'ci/fixtures/parquet/mixed_int96.parquet' GROUP BY h ORDER BY h";
        const got_grp = try runJsonl(a, sql_grp, 2);
        defer a.free(got_grp);
        try t.expect(got_grp.len > 0);

        // INT96 stays what it is where all rows are copied. Rows in another order are written with INT64 TIMESTAMP(NANOS).
        const raw_pq = try runParquet(a, "SELECT * FROM 'ci/fixtures/parquet/mixed_int96.parquet'", true, 2);
        defer a.free(raw_pq.bytes);
        try t.expectEqual(@as(usize, 1), raw_pq.raw_rgs);
        try t.expectEqual(@as(usize, 0), raw_pq.tile_rgs);
        {
            var meta = try metadata.open(a, raw_pq.bytes);
            defer meta.deinit(a);
            try t.expectEqual(schema.Type.INT96, meta.schema.items[1].type.?);
        }
        // So it is beside decimals, and in several files alike. This one has a time that INT64 nanoseconds can't hold.
        const year1 = try std.Io.Dir.cwd().readFileAlloc(futex_io, "ci/fixtures/parquet/int96_year1.parquet", a, .limited(1 << 20));
        defer a.free(year1);
        for ([_][]const u8{ "year1-a.parquet", "year1-b.parquet" }) |name|
            try tmp.dir.writeFile(futex_io, .{ .sub_path = name, .data = year1 });
        const folder = try tmp.dir.realPathFileAlloc(futex_io, ".", a);
        defer a.free(folder);
        for ([_]usize{ 1, 2 }, [_][]const u8{ "year1-a", "year1-*" }) |files, name| {
            const all = try std.fmt.allocPrint(a, "SELECT * FROM '{s}/{s}.parquet'", .{ folder, name });
            defer a.free(all);
            const copied = try runParquet(a, all, true, 2);
            defer a.free(copied.bytes);
            try t.expectEqual(files, copied.raw_rgs);
            try t.expectEqual(@as(usize, 0), copied.tile_rgs);
            var meta = try metadata.open(a, copied.bytes);
            defer meta.deinit(a);
            try t.expectEqual(schema.Type.INT96, meta.schema.items[4].type.?);
            const in_order = try std.mem.concat(a, u8, &.{ all, " ORDER BY d1" });
            defer a.free(in_order);
            try t.expectError(error.Int96OutOfRange, runParquet(a, in_order, true, 2));
        }
        const enc_pq = try runParquet(a, "SELECT h, g FROM 'ci/fixtures/parquet/mixed_int96.parquet' ORDER BY g", false, 2);
        defer a.free(enc_pq.bytes);
        try t.expectEqual(@as(usize, 1), enc_pq.tile_rgs);
        {
            var meta = try metadata.open(a, enc_pq.bytes);
            defer meta.deinit(a);
            try t.expectEqual(schema.Type.INT64, meta.schema.items[1].type.?);
            const lt = meta.schema.items[1].effectiveLogicalType().?.TIMESTAMP;
            try t.expect(!lt.isAdjustedToUTC and lt.unit == .NANOS);
        }
    }

    // 3. FLOAT16: real fixture (`float16_rows.parquet`) — SELECT, WHERE, GROUP BY, raw-copy FLOAT16,
    //    decoded tiles as DOUBLE, and FLOAT16+DOUBLE drift.
    {
        const fix = "ci/fixtures/parquet/float16_rows.parquet";
        const got_f = try runJsonl(a, "SELECT id, h FROM '" ++ fix ++ "' WHERE h > 8 ORDER BY id", 2);
        defer a.free(got_f);
        try t.expectEqualStrings("{\"id\":8,\"h\":8.5}\n{\"id\":9,\"h\":9.5}\n", got_f);

        const got_g = try runJsonl(a, "SELECT h, count(*) AS c, sum(h) AS s FROM '" ++ fix ++ "' WHERE id < 2 GROUP BY h ORDER BY h", 2);
        defer a.free(got_g);
        try t.expectEqualStrings("{\"h\":0.5,\"c\":1,\"s\":0.5}\n{\"h\":1.5,\"c\":1,\"s\":1.5}\n", got_g);

        // A query takes it for a DOUBLE wherever it asks for the type.
        const first = "SELECT h FROM '" ++ fix ++ "' WHERE id < 1 ";
        const halves = " SELECT CAST(id AS DOUBLE) + 0.5 FROM '" ++ fix ++ "' WHERE id < 2 ORDER BY h";
        for ([_][2][]const u8{
            .{ "SELECT CAST(h AS VARCHAR) AS c, TRY_CAST(h AS VARCHAR) AS d FROM '" ++ fix ++ "' WHERE id = 1", "{\"c\":\"1.5\",\"d\":\"1.5\"}\n" },
            .{ "SELECT median(h) AS m, quantile_cont(h, 0.5) AS q FROM '" ++ fix ++ "'", "{\"m\":5,\"q\":5}\n" },
            .{ first ++ "UNION ALL" ++ halves, "{\"h\":0.5}\n{\"h\":0.5}\n{\"h\":1.5}\n" },
            .{ first ++ "UNION" ++ halves, "{\"h\":0.5}\n{\"h\":1.5}\n" },
            .{ first ++ "INTERSECT" ++ halves, "{\"h\":0.5}\n" },
            .{ first ++ "EXCEPT" ++ halves, "" },
            .{ first ++ "UNION ALL SELECT id FROM '" ++ fix ++ "' WHERE id < 1 ORDER BY h", "{\"h\":0}\n{\"h\":0.5}\n" },
        }) |case| {
            const got = try runJsonl(a, case[0], 2);
            defer a.free(got);
            try t.expectEqualStrings(case[1], got);
        }

        // Only a condition tells it from a DOUBLE. As beside a FLOAT, 1.50000001 is 1.5, and a DOUBLE stays what it is.
        const table = "(SELECT id, h, lag(h) OVER (ORDER BY id) AS p FROM '" ++ fix ++ "') q ";
        for ([_][2][]const u8{
            .{ "WHERE h = 1.50000001", "{\"n\":1}\n" },
            .{ "WHERE h = 1.50000001e0", "{\"n\":0}\n" },
            .{ "WHERE h = CAST(1.50000001 AS DECIMAL(9,8))", "{\"n\":1}\n" },
            .{ "WHERE h < 1.50000001 OR p IN (1.50000001, 4)", "{\"n\":2}\n" },
            .{ "WHERE CASE WHEN h BETWEEN 1.50000001 AND 1.6 THEN id END = 1", "{\"n\":1}\n" },
            .{ "WHERE (SELECT max(h) FROM '" ++ fix ++ "') = 9.50000001", "{\"n\":10}\n" },
            .{ "HAVING arg_max(h, id) = 9.50000001 AND min(h) = 0.50000001", "{\"n\":10}\n" },
            .{ "JOIN '" ++ fix ++ "' b ON q.id = b.id AND b.h <> 1.50000001", "{\"n\":9}\n" },
        }) |case| {
            const sql = try std.mem.concat(a, u8, &.{ "SELECT count(*) AS n FROM ", table, case[0] });
            defer a.free(sql);
            const got = try runJsonl(a, sql, 2);
            defer a.free(got);
            try t.expectEqualStrings(case[1], got);
        }
        // Together with a DOUBLE or an integer it is a DOUBLE, also where another column has to be converted;
        // beside a bare NULL literal it stays FLOAT16.
        for ([_][3][]const u8{
            .{ "h", "h", "{\"n\":2}\n" },
            .{ "h", "NULL", "{\"n\":1}\n" },
            .{ "h", "id", "{\"n\":0}\n" },
            .{ "h", "CAST(id AS DOUBLE) + 0.5", "{\"n\":0}\n" },
            .{ "h, id", "CAST(id AS DOUBLE) + 0.5, 1.5e0", "{\"n\":0}\n" },
        }) |case| {
            const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM (SELECT {s} FROM '{s}' UNION ALL SELECT {s} FROM '{s}') q WHERE h = 1.50000001", .{ case[0], fix, case[1], fix });
            defer a.free(sql);
            const got = try runJsonl(a, sql, 2);
            defer a.free(got);
            try t.expectEqualStrings(case[2], got);
        }

        // Decoded FLOAT16 is written as DOUBLE, and copied row groups keep FLOAT16.
        const pq = try runParquet(a, "SELECT id, h FROM '" ++ fix ++ "' WHERE h > 3 ORDER BY id", false, 2);
        defer a.free(pq.bytes);
        var meta = try metadata.open(a, pq.bytes);
        defer meta.deinit(a);
        try t.expectEqual(schema.Type.DOUBLE, meta.schema.items[2].type.?);
        try t.expect(meta.schema.items[2].logical_type == null);

        const pq_raw = try runParquet(a, "SELECT id, h FROM '" ++ fix ++ "'", true, 2);
        defer a.free(pq_raw.bytes);
        try t.expectEqual(@as(usize, 2), pq_raw.raw_rgs);
        var meta_raw = try metadata.open(a, pq_raw.bytes);
        defer meta_raw.deinit(a);
        try t.expect(schema.isFloat16(meta_raw.schema.items[2]));

        // LIMIT and filtered SELECT * over FLOAT16 write DOUBLE, even with copies=true.
        for ([_][]const u8{
            "SELECT * FROM '" ++ fix ++ "' LIMIT 3",
            "SELECT * FROM '" ++ fix ++ "' WHERE id > 2",
            "SELECT * FROM '" ++ fix ++ "' WHERE id < 7",
        }) |sql_widen| {
            const pq_w = try runParquet(a, sql_widen, true, 2);
            defer a.free(pq_w.bytes);
            try t.expectEqual(@as(usize, 0), pq_w.raw_rgs);
            var mw = try metadata.open(a, pq_w.bytes);
            defer mw.deinit(a);
            try t.expectEqual(schema.Type.DOUBLE, mw.schema.items[2].type.?);
            try t.expect(mw.schema.items[2].logical_type == null);
        }

        // Two FLOAT16 files where one has to be decoded and the second can be copied, in both orders:
        // (a) filtered copy (`WHERE id > 2`): DOUBLE in both orders.
        // (b) unfiltered copy with a drifted non-FLOAT16 column (`INT32` vs `INT64`): mixes decoded tile and
        //     raw FLOAT16 frame without SchemaMismatch in both orders.
        const s_f16_i64 = [_]C.Field{
            .{ .name = "id", .meaning = C.Meaning.int64, .nullable = false },
            .{ .name = "h", .meaning = C.Meaning.float16, .nullable = false },
        };
        const s_f16_i32 = [_]C.Field{
            .{ .name = "id", .meaning = C.Meaning.int32, .nullable = false },
            .{ .name = "h", .meaning = C.Meaning.float16, .nullable = false },
        };
        const lo_ids = [_]i64{ 0, 1, 2, 3, 4 };
        const lo_hs = [_]f64{ 0.5, 1.5, 2.5, 3.5, 4.5 };
        const hi_ids = [_]i64{ 5, 6, 7, 8, 9 };
        const hi_hs = [_]f64{ 5.5, 6.5, 7.5, 8.5, 9.5 };
        for ([_]bool{ false, true }) |swap_order| {
            const dir_f = if (swap_order) "f16_filt_ba" else "f16_filt_ab";
            try tmp.dir.createDir(futex_io, dir_f, .default_dir);
            var df = try tmp.dir.openDir(futex_io, dir_f, .{});
            defer df.close(futex_io);
            try writeParquetFile(a, df, if (swap_order) "1.parquet" else "0.parquet", &s_f16_i64, .{
                .len = 5,
                .columns = &.{ .{ .data = .{ .int = &lo_ids } }, .{ .data = .{ .double = &lo_hs } } },
            });
            try writeParquetFile(a, df, if (swap_order) "0.parquet" else "1.parquet", &s_f16_i64, .{
                .len = 5,
                .columns = &.{ .{ .data = .{ .int = &hi_ids } }, .{ .data = .{ .double = &hi_hs } } },
            });
            const df_path = try tmp.dir.realPathFileAlloc(futex_io, dir_f, a);
            defer a.free(df_path);
            const sql_mf = try std.fmt.allocPrint(a, "SELECT * FROM '{s}/*.parquet' WHERE id > 2", .{df_path});
            defer a.free(sql_mf);
            const pq_mf = try runParquet(a, sql_mf, true, 2);
            defer a.free(pq_mf.bytes);
            try t.expectEqual(@as(usize, 0), pq_mf.raw_rgs);
            var mmf = try metadata.open(a, pq_mf.bytes);
            defer mmf.deinit(a);
            try t.expectEqual(schema.Type.DOUBLE, mmf.schema.items[2].type.?);
            try t.expectEqual(@as(i64, 7), mmf.num_rows);

            const dir_m = if (swap_order) "f16_mix_ba" else "f16_mix_ab";
            try tmp.dir.createDir(futex_io, dir_m, .default_dir);
            var dm = try tmp.dir.openDir(futex_io, dir_m, .{});
            defer dm.close(futex_io);
            try writeParquetFile(a, dm, if (swap_order) "1.parquet" else "0.parquet", &s_f16_i32, .{
                .len = 2,
                .columns = &.{ .{ .data = .{ .int = lo_ids[0..2] } }, .{ .data = .{ .double = lo_hs[0..2] } } },
            });
            try writeParquetFile(a, dm, if (swap_order) "0.parquet" else "1.parquet", &s_f16_i64, .{
                .len = 2,
                .columns = &.{ .{ .data = .{ .int = hi_ids[0..2] } }, .{ .data = .{ .double = hi_hs[0..2] } } },
            });
            const dm_path = try tmp.dir.realPathFileAlloc(futex_io, dir_m, a);
            defer a.free(dm_path);
            const sql_mm = try std.fmt.allocPrint(a, "SELECT * FROM '{s}/*.parquet'", .{dm_path});
            defer a.free(sql_mm);
            const pq_mm = try runParquet(a, sql_mm, true, 2);
            defer a.free(pq_mm.bytes);
            try t.expectEqual(@as(usize, 1), pq_mm.raw_rgs);
            try t.expectEqual(@as(usize, 1), pq_mm.tile_rgs);
            var mmm = try metadata.open(a, pq_mm.bytes);
            defer mmm.deinit(a);
            try t.expect(schema.isFloat16(mmm.schema.items[2]));
            try t.expectEqual(@as(i64, 4), mmm.num_rows);
            // Round-trip check: the mixed-output Parquet file reads back with exact values.
            const out_name = if (swap_order) "mix_ba_out.parquet" else "mix_ab_out.parquet";
            var out_f = try tmp.dir.createFile(futex_io, out_name, .{ .truncate = true });
            defer out_f.close(futex_io);
            try out_f.writeStreamingAll(futex_io, pq_mm.bytes);
            const out_p = try tmp.dir.realPathFileAlloc(futex_io, out_name, a);
            defer a.free(out_p);
            const sql_rt = try std.fmt.allocPrint(a, "SELECT id, h FROM '{s}' ORDER BY id", .{out_p});
            defer a.free(sql_rt);
            const got_rt = try runJsonl(a, sql_rt, 2);
            defer a.free(got_rt);
            try t.expectEqualStrings("{\"id\":0,\"h\":0.5}\n{\"id\":1,\"h\":1.5}\n{\"id\":5,\"h\":5.5}\n{\"id\":6,\"h\":6.5}\n", got_rt);
        }

        // Drifted glob: FLOAT16 + DOUBLE settles to DOUBLE.
        try tmp.dir.createDir(futex_io, "f16_f64", .default_dir);
        var d = try tmp.dir.openDir(futex_io, "f16_f64", .{});
        defer d.close(futex_io);
        const f16_bytes = try std.Io.Dir.cwd().readFileAlloc(futex_io, fix, a, .unlimited);
        defer a.free(f16_bytes);
        try d.writeFile(futex_io, .{ .sub_path = "0.parquet", .data = f16_bytes });
        const s_f64 = [_]C.Field{
            .{ .name = "id", .meaning = C.Meaning.int64, .nullable = false },
            .{ .name = "h", .meaning = C.Meaning.float64, .nullable = false },
        };
        const ids2 = [_]i64{99};
        const hs2 = [_]f64{0.125};
        try writeParquetFile(a, d, "1.parquet", &s_f64, .{
            .len = 1,
            .columns = &.{
                .{ .data = .{ .int = &ids2 } },
                .{ .data = .{ .double = &hs2 } },
            },
        });
        const dir_path = try tmp.dir.realPathFileAlloc(futex_io, "f16_f64", a);
        defer a.free(dir_path);
        const sql_d = try std.fmt.allocPrint(a, "SELECT id, h FROM '{s}/*.parquet' WHERE id IN (0, 99) ORDER BY id", .{dir_path});
        defer a.free(sql_d);
        const got_d = try runJsonl(a, sql_d, 2);
        defer a.free(got_d);
        try t.expectEqualStrings("{\"id\":0,\"h\":0.5}\n{\"id\":99,\"h\":0.125}\n", got_d);
    }
}

test "engine types: keys of two types are equal where a condition says so, and others are refused in its words" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    // `most` has 38 digits, so with the two decimals of `few` it has more than any DECIMAL.
    const most: i128 = 99_999_999_999_999_999_999_999_999_999_999_999_999;
    try writeParquetFile(a, tmp.dir, "a.parquet", &.{
        .{ .name = "n", .meaning = C.Meaning.int64 },
        .{ .name = "name", .meaning = .text, .nullable = true },
        .{ .name = "large", .meaning = .{ .decimal = .{ .precision = 38, .scale = 0 } }, .nullable = true },
        .{ .name = "at", .meaning = .{ .timestamp = .{ .unit = .millis, .utc = false } } },
        .{ .name = "flag", .meaning = .boolean },
    }, .{ .len = 5, .columns = &.{
        .{ .data = .{ .int = &.{ 1, 2, 3, 4, 5 } } },
        .{ .valid = &.{0b10111}, .data = .{ .bytes = &.{ "aa", "bb", "b", "", "aa" } } },
        .{ .valid = &.{0b10111}, .data = .{ .wide = &.{ most, 5, -7, 0, -most } } },
        .{ .data = .{ .int = &.{ 1, 2, 3, 4, 5 } } },
        .{ .data = .{ .boolean = &.{ true, false, true, false, true } } },
    } });
    try writeParquetFile(a, tmp.dir, "b.parquet", &.{
        .{ .name = "n", .meaning = C.Meaning.int64 },
        .{ .name = "raw", .meaning = .{ .binary = .{} } },
        .{ .name = "fixed", .meaning = .{ .binary = .{ .fixed_len = 2 } } },
        .{ .name = "few", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } } },
        .{ .name = "at", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } } },
    }, .{ .len = 3, .columns = &.{
        .{ .data = .{ .int = &.{ 1, 2, 3 } } },
        .{ .data = .{ .bytes = &.{ "bb", "b", "\xff" } } },
        .{ .data = .{ .bytes = &.{ "zz", "aa", "bb" } } },
        .{ .data = .{ .int = &.{ 500, 550, -700 } } },
        .{ .data = .{ .int = &.{ 1, 2, 3 } } },
    } });
    const dir = try tmp.dir.realPathFileAlloc(futex_io, ".", a);
    const Case = struct { sql: []const u8, want: []const u8 };
    for ([_]Case{
        .{ .sql = "SELECT a.n, b.n AS m FROM $a a JOIN $b b ON a.name = b.raw", .want = "2:1 3:2 " },
        .{ .sql = "SELECT a.n, b.n AS m FROM $a a LEFT JOIN $b b ON b.fixed = a.name", .want = "1:2 2:3 3:null 4:null 5:2 " },
        .{ .sql = "SELECT n, n AS m FROM $a WHERE name NOT IN (SELECT raw FROM $b)", .want = "1:1 5:5 " },
        .{ .sql = "SELECT a.n, b.n AS m FROM $a a JOIN $b b ON a.large = b.few", .want = "2:1 3:3 " },
        .{ .sql = "SELECT a.n, b.n AS m FROM $a a LEFT JOIN $b b ON a.large = b.few", .want = "1:null 2:1 3:3 4:null 5:null " },
        // Too many digits is not unknown: `most` is certainly not among them, on either side.
        .{ .sql = "SELECT n, n AS m FROM $a WHERE large NOT IN (SELECT few FROM $b)", .want = "1:1 5:5 " },
        .{ .sql = "SELECT n, n AS m FROM $b WHERE few NOT IN (SELECT large FROM $a WHERE large IS NOT NULL)", .want = "2:2 " },
        .{ .sql = "SELECT n, n AS m FROM $b WHERE few IN (SELECT large FROM $a)", .want = "1:1 3:3 " },
    }) |case| for ([_]usize{ 1, 4 }) |workers| {
        errdefer std.debug.print("{s}\n", .{case.sql});
        const got = try runJsonl(a, try inDir(a, dir, case.sql), workers);
        var pairs: std.ArrayList(u8) = .empty;
        var lines = std.mem.tokenizeScalar(u8, got, '\n');
        while (lines.next()) |line| {
            const row = try std.json.parseFromSliceLeaky(struct { n: ?i64, m: ?i64 }, a, line, .{});
            try pairs.print(a, "{?d}:{?d} ", .{ row.n, row.m });
        }
        try t.expectEqualStrings(case.want, pairs.items);
    };

    const Refusal = struct { sql: []const u8, column: []const u8, what: []const u8, hint: []const u8 = "" };
    for ([_]Refusal{
        .{ .sql = "SELECT count(*) AS c FROM $a a JOIN $b b ON a.n = b.raw", .column = "n", .what = "BIGINT = BLOB" },
        .{ .sql = "SELECT count(*) AS c FROM $a WHERE name IN (SELECT few FROM $b)", .column = "name", .what = "VARCHAR = DECIMAL(9,2)" },
        .{
            .sql = "SELECT count(*) AS c FROM $a a WHERE NOT EXISTS (SELECT 1 FROM $b b WHERE a.at = b.at)",
            .column = "at",
            .what = "TIMESTAMP_MS = TIMESTAMP",
            .hint = "times compare only in one unit; cast both sides to DATE or both to TIMESTAMP",
        },
        .{
            .sql = "SELECT count(*) AS c FROM $a a JOIN $b b ON a.flag = b.n",
            .column = "flag",
            .what = "BOOLEAN = BIGINT",
            .hint = "for the BOOLEAN, write CASE WHEN x THEN 1 WHEN NOT x THEN 0 END",
        },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case.sql});
        var diag: Diag = .{};
        var q: Query = undefined;
        try t.expectError(error.JoinKeyTypeMismatch, q.init(a, try inDir(a, dir, case.sql), .{ .workers = 1 }, null, &diag));
        try t.expectEqualStrings(case.column, diag.column.get());
        try t.expectEqualStrings(case.what, diag.detail.type_mismatch.what.get());
        try t.expectEqualStrings(case.hint, diag.detail.type_mismatch.hint);
    }
}

test "engine types: a correlated subquery's rows are grouped as its equality compares their keys" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    try writeParquetFile(a, tmp.dir, "a.parquet", &.{
        .{ .name = "n", .meaning = C.Meaning.int64 },
        .{ .name = "f", .meaning = C.Meaning.float32 },
        .{ .name = "name", .meaning = .text },
        .{ .name = "d", .meaning = .{ .decimal = .{ .precision = 12, .scale = 2 } } },
    }, .{ .len = 2, .columns = &.{
        .{ .data = .{ .int = &.{ 1, 2 } } },
        .{ .data = .{ .double = &.{ 16777216, 5 } } },
        .{ .data = .{ .bytes = &.{ "x", "y" } } },
        .{ .data = .{ .int = &.{ 1677721600, 550 } } },
    } });
    try writeParquetFile(a, tmp.dir, "b.parquet", &.{
        .{ .name = "k", .meaning = C.Meaning.int64 },
        .{ .name = "raw", .meaning = .{ .binary = .{} } },
        .{ .name = "v", .meaning = C.Meaning.int64 },
    }, .{ .len = 8, .columns = &.{
        .{ .data = .{ .int = &.{ 16777216, 16777217, 5, 6, 6, 6, 6, 6 } } },
        .{ .data = .{ .bytes = &.{ "x", "x", "z", "z", "z", "z", "z", "z" } } },
        .{ .data = .{ .int = &.{ 1, 2, 40, 50, 50, 50, 50, 50 } } },
    } });
    const dir = try tmp.dir.realPathFileAlloc(futex_io, ".", a);
    // As FLOATs two of the keys are the same. They are one group then, or the row would come twice. If `a` has a
    // condition, only the groups of its keys are asked for, as far as they are the keys that the groups have.
    for ([_]struct { where: []const u8, want: []const u8, asks: usize }{
        .{ .where = "(SELECT sum(b.v) FROM $b b WHERE b.k = a.f) = 3", .want = "{\"n\":1}\n", .asks = 1 },
        .{ .where = "(SELECT count(*) FROM $b b WHERE a.f = b.k) = 2", .want = "{\"n\":1}\n", .asks = 1 },
        .{ .where = "(SELECT sum(b.v) FROM $b b WHERE b.raw = a.name) = 3", .want = "{\"n\":1}\n", .asks = 0 },
        .{ .where = "(SELECT count(*) FROM $b b WHERE b.raw = a.name) = 0", .want = "{\"n\":2}\n", .asks = 0 },
        .{ .where = "(SELECT sum(b.v) FROM $b b WHERE b.k = a.d) = 1", .want = "{\"n\":1}\n", .asks = 0 },
    }) |case| for ([_][]const u8{ "", "a.n < 9 AND " }) |condition| {
        const sql = try inDir(a, dir, try std.mem.concat(a, u8, &.{ "SELECT a.n FROM $a a WHERE ", condition, case.where }));
        errdefer std.debug.print("{s}\n", .{sql});
        for ([_]usize{ 1, 4 }) |workers| try t.expectEqualStrings(case.want, try runJsonl(a, sql, workers));
        var q: Query = undefined;
        try q.init(a, sql, .{ .workers = 1 }, null, null);
        defer q.deinit();
        try t.expectEqual(if (condition.len > 0) case.asks else 0, @import("correlated_tests.zig").keepsOf(&q));
    };
}

/// `sql` with `$a` and `$b` as the files of that name in `dir`.
/// Two tables whose columns `=` compares in a condition, though keys can't have their types. Of the rows with the same
/// `n`, each of these equalities holds for 1 and 3 but not for 2.
const no_keys = struct {
    const equalities = [_]struct { is: []const u8, column: []const u8, what: []const u8, hint: []const u8, instead: []const u8 }{
        .{
            .is = "a.ts = b.tz",
            .column = "ts",
            .what = "TIMESTAMP = TIMESTAMP WITH TIME ZONE",
            .hint = "cast both sides to TIMESTAMP",
            .instead = "CAST(a.ts AS TIMESTAMP) = CAST(b.tz AS TIMESTAMP)",
        },
        .{
            .is = "b.us = a.ms",
            .column = "ms",
            .what = "TIME (milliseconds) = TIME",
            .hint = "cast both sides to VARCHAR",
            .instead = "CAST(a.ms AS VARCHAR) = CAST(b.us AS VARCHAR)",
        },
        .{
            .is = "a.here = b.zoned",
            .column = "here",
            .what = "TIME = TIME WITH TIME ZONE",
            .hint = "in place of x = y, write x <= y AND x >= y",
            .instead = "a.here <= b.zoned AND a.here >= b.zoned",
        },
        .{
            .is = "a.flag = b.num",
            .column = "flag",
            .what = "BOOLEAN = BIGINT",
            .hint = "for the BOOLEAN, write CASE WHEN x THEN 1 WHEN NOT x THEN 0 END",
            .instead = "CASE WHEN a.flag THEN 1 WHEN NOT a.flag THEN 0 END = b.num",
        },
        .{
            .is = "a.f = b.d",
            .column = "f",
            .what = "FLOAT = DECIMAL(9,2)",
            .hint = "cast the FLOAT to DOUBLE",
            .instead = "CAST(a.f AS DOUBLE) = b.d",
        },
        .{
            .is = "a.nano = b.nano_tz",
            .column = "nano",
            .what = "TIMESTAMP_NS = TIMESTAMP_NS WITH TIME ZONE",
            .hint = "in place of x = y, write x <= y AND x >= y",
            .instead = "a.nano <= b.nano_tz AND a.nano >= b.nano_tz",
        },
        .{
            .is = "a.ms = b.ns",
            .column = "ms",
            .what = "TIME (milliseconds) = TIME_NS",
            .hint = "cast both sides to VARCHAR",
            .instead = "CAST(a.ms AS VARCHAR) = CAST(b.ns AS VARCHAR)",
        },
    };

    /// An INT96 column and the same times as TIMESTAMPs. zpq reads that type but doesn't write it.
    const old_times = "SELECT count(*) AS n FROM 'ci/fixtures/parquet/mixed_int96.parquet' a JOIN " ++
        "(SELECT g, CAST(h AS TIMESTAMP) AS at FROM 'ci/fixtures/parquet/mixed_int96.parquet') b ";

    fn write(a: std.mem.Allocator, dir: std.Io.Dir) ![]const u8 {
        const micros: C.Meaning = .{ .time = .{ .unit = .micros, .utc = false } };
        try writeParquetFile(a, dir, "a.parquet", &.{
            .{ .name = "n", .meaning = C.Meaning.int64 },
            .{ .name = "ts", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } }, .nullable = true },
            .{ .name = "ms", .meaning = .{ .time = .{ .unit = .millis, .utc = false } } },
            .{ .name = "here", .meaning = micros },
            .{ .name = "flag", .meaning = .boolean, .nullable = true },
            .{ .name = "f", .meaning = C.Meaning.float32 },
            .{ .name = "half", .meaning = C.Meaning.float16 },
            .{ .name = "nano", .meaning = .{ .timestamp = .{ .unit = .nanos, .utc = false } } },
        }, .{ .len = 4, .columns = &.{
            .{ .data = .{ .int = &.{ 1, 2, 3, 4 } } },
            .{ .valid = &.{0b0111}, .data = .{ .int = &.{ 100, 200, 300, 0 } } },
            .{ .data = .{ .int = &.{ 1, 2, 3, 4 } } },
            .{ .data = .{ .int = &.{ 10, 20, 30, 40 } } },
            .{ .valid = &.{0b0111}, .data = .{ .boolean = &.{ true, false, true, false } } },
            .{ .data = .{ .double = &.{ 0.5, 1.25, 2.5, 3 } } },
            .{ .data = .{ .double = &.{ 0.5, 1.25, 2.5, 3 } } },
            .{ .data = .{ .int = &.{ 1000, 2000, 3000, 4000 } } },
        } });
        try writeParquetFile(a, dir, "b.parquet", &.{
            .{ .name = "n", .meaning = C.Meaning.int64 },
            .{ .name = "tz", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = true } } },
            .{ .name = "us", .meaning = micros },
            .{ .name = "zoned", .meaning = .{ .time = .{ .unit = .micros, .utc = true } } },
            .{ .name = "num", .meaning = C.Meaning.int64 },
            .{ .name = "d", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } } },
            .{ .name = "nano_tz", .meaning = .{ .timestamp = .{ .unit = .nanos, .utc = true } } },
            .{ .name = "ns", .meaning = .{ .time = .{ .unit = .nanos, .utc = false } } },
        }, .{ .len = 4, .columns = &.{
            .{ .data = .{ .int = &.{ 1, 2, 3, 5 } } },
            .{ .data = .{ .int = &.{ 100, 999, 300, 500 } } },
            .{ .data = .{ .int = &.{ 1000, 2001, 3000, 5000 } } },
            .{ .data = .{ .int = &.{ 10, 21, 30, 50 } } },
            .{ .data = .{ .int = &.{ 1, 1, 1, 0 } } },
            .{ .data = .{ .int = &.{ 50, 126, 250, 0 } } },
            .{ .data = .{ .int = &.{ 1000, 9000, 3000, 5000 } } },
            .{ .data = .{ .int = &.{ 1_000_000, 2_000_001, 3_000_000, 5_000_000 } } },
        } });
        return dir.realPathFileAlloc(futex_io, ".", a);
    }

    fn expectPairs(a: std.mem.Allocator, dir: []const u8, sql: []const u8, want: []const u8) !void {
        errdefer std.debug.print("{s}\n", .{sql});
        for ([_]usize{ 1, 4 }) |workers| {
            const got = try runJsonl(a, try inDir(a, dir, sql), workers);
            var pairs: std.ArrayList(u8) = .empty;
            var lines = std.mem.tokenizeScalar(u8, got, '\n');
            while (lines.next()) |line| {
                const row = try std.json.parseFromSliceLeaky(struct { n: ?i64, m: ?i64 }, a, line, .{});
                try pairs.print(a, "{?d}:{?d} ", .{ row.n, row.m });
            }
            try std.testing.expectEqualStrings(want, pairs.items);
        }
    }
};

test "engine types: keys of types that only a condition compares are refused with their whole names, and what to write instead works" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try no_keys.write(a, tmp.dir);

    for (no_keys.equalities) |one| {
        for ([_][]const u8{
            "SELECT a.n FROM $a a JOIN $b b ON {s}",
            "SELECT a.n FROM $a a, $b b WHERE {s}",
            "SELECT a.n FROM $a a WHERE EXISTS (SELECT 1 FROM $b b WHERE {s})",
        }) |form| {
            const sql = try std.mem.replaceOwned(u8, a, form, "{s}", one.is);
            errdefer std.debug.print("{s}\n", .{sql});
            var diag: Diag = .{};
            var q: Query = undefined;
            try t.expectError(error.JoinKeyTypeMismatch, q.init(a, try inDir(a, dir, sql), .{ .workers = 1 }, null, &diag));
            try t.expectEqualStrings(one.column, diag.column.get());
            try t.expectEqualStrings(one.what, diag.detail.type_mismatch.what.get());
            try t.expectEqualStrings(one.hint, diag.detail.type_mismatch.hint);
        }
        const sql = try std.fmt.allocPrint(a, "SELECT a.n, b.n AS m FROM $a a JOIN $b b ON {s} WHERE a.n = b.n ORDER BY 1", .{one.instead});
        try no_keys.expectPairs(a, dir, sql, "1:1 3:3 ");
    }
    // A FLOAT16 is a DOUBLE in a query, and that can be a key beside a DECIMAL.
    try no_keys.expectPairs(a, dir, "SELECT a.n, b.n AS m FROM $a a JOIN $b b ON a.half = b.d ORDER BY 1", "1:1 3:3 ");
    try no_keys.expectPairs(a, dir, "SELECT a.n, b.n AS m FROM $a a LEFT JOIN $b b ON a.n = b.n AND a.half = b.d ORDER BY 1", "1:1 2:null 3:3 4:null ");

    var diag: Diag = .{};
    var q: Query = undefined;
    try t.expectError(error.JoinKeyTypeMismatch, q.init(a, no_keys.old_times ++ "ON a.h = b.at", .{ .workers = 1 }, null, &diag));
    try t.expectEqualStrings("INT96 = TIMESTAMP", diag.detail.type_mismatch.what.get());
    try t.expectEqualStrings("cast both sides to TIMESTAMP", diag.detail.type_mismatch.hint);
    // One time is there in two rows, another in one.
    try t.expectEqualStrings("{\"n\":5}\n", try runJsonl(a, no_keys.old_times ++ "ON CAST(a.h AS TIMESTAMP) = CAST(b.at AS TIMESTAMP)", 1));
}

test "engine types: an equality of types that keys can't have is tested on each pair that agrees in another key" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try no_keys.write(a, tmp.dir);

    for (no_keys.equalities) |one| for ([_][2][]const u8{
        .{ "SELECT a.n, b.n AS m FROM $a a JOIN $b b ON a.n = b.n AND {s}", "1:1 3:3 " },
        .{ "SELECT a.n, b.n AS m FROM $a a JOIN $b b ON {s} AND b.n = a.n", "1:1 3:3 " },
        .{ "SELECT a.n, b.n AS m FROM $a a, $b b WHERE a.n = b.n AND {s}", "1:1 3:3 " },
        .{ "SELECT a.n, b.n AS m FROM $a a LEFT JOIN $b b ON a.n = b.n AND {s}", "1:1 2:null 3:3 4:null " },
        .{ "SELECT a.n, b.n AS m FROM $a a RIGHT JOIN $b b ON a.n = b.n AND {s}", "1:1 null:2 3:3 null:5 " },
        .{ "SELECT n, n AS m FROM $a a WHERE EXISTS (SELECT 1 FROM $b b WHERE a.n = b.n AND {s})", "1:1 3:3 " },
        .{ "SELECT n, n AS m FROM $a a WHERE NOT EXISTS (SELECT 1 FROM $b b WHERE a.n = b.n AND {s})", "2:2 4:4 " },
    }) |form| try no_keys.expectPairs(a, dir, try std.mem.replaceOwned(u8, a, form[0], "{s}", one.is), form[1]);

    try t.expectEqualStrings("{\"n\":5}\n", try runJsonl(a, no_keys.old_times ++ "ON a.g = b.g AND a.h = b.at", 2));
    // Types that a condition can't compare either are refused as keys, beside another one too.
    var q: Query = undefined;
    const sql = try inDir(a, dir, "SELECT a.n FROM $a a JOIN $b b ON a.n = b.n AND a.ts = b.num");
    try t.expectError(error.JoinKeyTypeMismatch, q.init(a, sql, .{ .workers = 1 }, null, null));
}

test "engine types: a UUID equals a BLOB with the same 16 bytes, and a BLOB of any other length equals none" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const one: []const u8 = "\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\xfe\xff";
    const two: []const u8 = "\x10\x11\x12\x13\x14\x15\x16\x17\x18\x19\x1a\x1b\x1c\x1d\x1e\x1f";
    const fields = [_]C.Field{
        .{ .name = "n", .meaning = C.Meaning.int64 },
        .{ .name = "u", .meaning = .uuid, .nullable = true },
        .{ .name = "blob", .meaning = C.Meaning.bytes, .nullable = true },
        .{ .name = "fixed", .meaning = .{ .binary = .{ .fixed_len = 16 } } },
        .{ .name = "s", .meaning = .text },
    };
    // Row by row: the same, another, one byte less, one more, none at all, and a NULL on each side.
    const us = [_]C.Text{ one, one, one, one, one, "", two };
    const blobs = [_]C.Text{ one, two, one[0..15], one ++ "\x00", "", one, "" };
    const fixed = [_]C.Text{ one, two, one, two, one, one, two };
    const u_there: u8 = 0b1011111;
    const blob_there: u8 = 0b0111111;
    // Many rows that repeat get a dictionary, a few don't.
    for ([_]usize{ 1, 300 }) |times| {
        const n = times * us.len;
        const ids = try a.alloc(i64, n);
        const cols = [_][]C.Text{ try a.alloc(C.Text, n), try a.alloc(C.Text, n), try a.alloc(C.Text, n), try a.alloc(C.Text, n) };
        const u_valid = try a.alloc(u64, (n + 63) / 64);
        const blob_valid = try a.alloc(u64, u_valid.len);
        @memset(u_valid, 0);
        @memset(blob_valid, 0);
        for (ids, 0..) |*id, i| {
            const at: u3 = @intCast(i % us.len);
            id.* = @intCast(i);
            for (cols, [_][]const C.Text{ &us, &blobs, &fixed, &@as([7]C.Text, @splat("00010203-0405-0607-0809-0a0b0c0dfeff")) }) |col, from| col[i] = from[at];
            u_valid[i / 64] |= @as(u64, (u_there >> at) & 1) << @intCast(i % 64);
            blob_valid[i / 64] |= @as(u64, (blob_there >> at) & 1) << @intCast(i % 64);
        }
        const name = if (times == 1) "few.parquet" else "many.parquet";
        try writeParquetFile(a, tmp.dir, name, &fields, .{ .len = n, .columns = &.{
            .{ .data = .{ .int = ids } },
            .{ .valid = u_valid, .data = .{ .bytes = cols[0] } },
            .{ .valid = blob_valid, .data = .{ .bytes = cols[1] } },
            .{ .data = .{ .bytes = cols[2] } },
            .{ .data = .{ .bytes = cols[3] } },
        } });
        const file = try std.fmt.allocPrint(a, "'{s}'", .{try tmp.dir.realPathFileAlloc(futex_io, name, a)});
        // Of each seven rows, how many are left.
        for ([_]struct { []const u8, usize }{
            .{ "$f WHERE u = blob", 1 },
            .{ "$f WHERE blob = u", 1 },
            .{ "$f WHERE u <> blob", 4 },
            .{ "$f WHERE NOT (u = blob)", 4 },
            .{ "$f WHERE u = fixed", 4 },
            .{ "$f WHERE fixed <> u", 2 },
            .{ "$f WHERE u = blob OR blob IS NULL", 2 },
            .{ "$f a JOIN $f b ON a.n = b.n AND a.u = b.blob", 1 },
            .{ "$f a JOIN $f b ON a.n = b.n AND b.fixed = a.u", 4 },
            .{ "$f a, $f b WHERE a.n = b.n AND a.u = b.blob", 1 },
            .{ "$f a JOIN $f b ON a.n = b.n AND a.u <> b.blob", 4 },
            .{ "$f a LEFT JOIN $f b ON a.n = b.n AND a.u = b.blob", 7 },
            .{ "$f a WHERE NOT EXISTS (SELECT 1 FROM $f b WHERE a.n = b.n AND a.u = b.blob)", 6 },
        }) |case| for ([_]usize{ 1, 4 }) |workers| {
            errdefer std.debug.print("{s} in {s}\n", .{ case[0], name });
            const from = try std.mem.replaceOwned(u8, a, case[0], "$f", file);
            const got = try runJsonl(a, try std.fmt.allocPrint(a, "SELECT count(*) AS c FROM {s}", .{from}), workers);
            try t.expectEqualStrings(try std.fmt.allocPrint(a, "{{\"c\":{d}}}\n", .{case[1] * times}), got);
        };
        // A text isn't its bytes, and bytes have no order that a UUID shares.
        for ([_][]const u8{ "u = s", "u <> s", "u < blob", "blob >= u" }) |condition| {
            errdefer std.debug.print("{s}\n", .{condition});
            const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS c FROM {s} WHERE {s}", .{ file, condition });
            try t.expectError(error.TypeMismatch, runJsonl(a, sql, 1));
        }
        // By itself it is no key, and the message says what is a condition.
        var diag: Diag = .{};
        var q: Query = undefined;
        const alone = try std.fmt.allocPrint(a, "SELECT count(*) AS c FROM {s} a JOIN {s} b ON a.u = b.blob", .{ file, file });
        try t.expectError(error.JoinKeyTypeMismatch, q.init(a, alone, .{ .workers = 1 }, null, &diag));
        try t.expectEqualStrings("UUID = BLOB", diag.detail.type_mismatch.what.get());
        try t.expectEqualStrings("in place of x = y, write NOT (x <> y)", diag.detail.type_mismatch.hint);
    }
    const few = try tmp.dir.realPathFileAlloc(futex_io, "few.parquet", a);
    // `one` is a UUID in five rows and a BLOB in two.
    const pairs = try std.fmt.allocPrint(a, "SELECT count(*) AS c FROM '{s}' a JOIN '{s}' b ON NOT (a.u <> b.blob)", .{ few, few });
    try t.expectEqualStrings("{\"c\":11}\n", try runJsonl(a, pairs, 1));
}

fn inDir(a: std.mem.Allocator, dir: []const u8, sql: []const u8) ![]u8 {
    const first = try std.mem.replaceOwned(u8, a, sql, "$a", try std.fmt.allocPrint(a, "'{s}/a.parquet'", .{dir}));
    return std.mem.replaceOwned(u8, a, first, "$b", try std.fmt.allocPrint(a, "'{s}/b.parquet'", .{dir}));
}

test "engine types: a BLOB beside a number is refused by that name, and what to write instead works" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try writeParquetFile(a, tmp.dir, "blob.parquet", &.{
        .{ .name = "id", .meaning = C.Meaning.int64 },
        .{ .name = "b", .meaning = C.Meaning.bytes },
        .{ .name = "f", .meaning = .{ .binary = .{ .fixed_len = 1 } } },
    }, .{ .len = 3, .columns = &.{
        .{ .data = .{ .int = &.{ 1, 2, 3 } } },
        .{ .data = .{ .bytes = &.{ "1", "7", "x" } } },
        .{ .data = .{ .bytes = &.{ "1", "7", "x" } } },
    } });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "blob.parquet", a);
    const from = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE ", .{path});
    const cast = "TRY_CAST(decode(x) AS BIGINT)";
    for ([_][]const u8{ "b", "f" }) |column| {
        for ([_][3][]const u8{
            .{ "x < 5", "BLOB compared with a number", cast },
            .{ "x = 5.5", "BLOB compared with a number", cast },
            .{ "x BETWEEN 1 AND 5", "BLOB compared with a number", cast },
            .{ "x = 5", "CAST(BLOB AS BIGINT)", cast },
            .{ "x IN (1, 2.5)", "CAST(BLOB AS BIGINT)", cast },
            .{ "TRY_CAST(x AS BIGINT) < 5", "TRY_CAST(BLOB AS BIGINT)", cast },
            .{ "x = TRUE", "BLOB compared with a boolean", "'true'" },
        }) |case| {
            const sql = try std.mem.concat(a, u8, &.{ from, try std.mem.replaceOwned(u8, a, case[0], "x", column) });
            errdefer std.debug.print("{s}\n", .{sql});
            var diag: Diag = .{};
            var q: Query = undefined;
            try t.expectError(error.TypeMismatch, q.init(a, sql, .{ .workers = 1 }, null, &diag));
            try t.expectEqualStrings(case[1], diag.detail.type_mismatch.what.get());
            try t.expect(std.mem.indexOf(u8, diag.detail.type_mismatch.hint, case[2]) != null);
        }
        for ([_][]const u8{ "x < '5'", cast ++ " < 5", "x < 'true' AND x = '1'" }) |instead| {
            const sql = try std.mem.concat(a, u8, &.{ from, try std.mem.replaceOwned(u8, a, instead, "x", column) });
            try t.expectEqualStrings("{\"id\":1}\n", try runJsonl(a, sql, 1));
        }
    }
}

test "engine types: BINARY, BSON, FLBA, UUID, INTERVAL — JSONL, cuts, GROUP BY, JOIN, Parquet, drift" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const uuid_a: []const u8 = "\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\xfe\xff";
    const uuid_b: []const u8 = "\x10\x11\x12\x13\x14\x15\x16\x17\x18\x19\x1a\x1b\x1c\x1d\x1e\x1f";
    var iv1_buf: [12]u8 = undefined;
    std.mem.writeInt(u32, iv1_buf[0..4], 2, .little);
    std.mem.writeInt(u32, iv1_buf[4..8], 5, .little);
    std.mem.writeInt(u32, iv1_buf[8..12], 1000, .little);
    var iv2_buf: [12]u8 = undefined;
    std.mem.writeInt(u32, iv2_buf[0..4], 0, .little);
    std.mem.writeInt(u32, iv2_buf[4..8], 1, .little);
    std.mem.writeInt(u32, iv2_buf[8..12], 0, .little);

    const fields = [_]C.Field{
        .{ .name = "k", .meaning = C.Meaning.int64, .nullable = false },
        .{ .name = "bin", .meaning = C.Meaning.bytes, .nullable = true },
        .{ .name = "bson", .meaning = .{ .binary = .{ .always_base64 = true } }, .nullable = false },
        .{ .name = "flba", .meaning = .{ .binary = .{ .fixed_len = 4 } }, .nullable = false },
        .{ .name = "u", .meaning = .uuid, .nullable = true },
        .{ .name = "iv", .meaning = .interval, .nullable = true },
    };
    const ks = [_]i64{ 1, 2, 3 };
    const bins = [_]C.Text{ "hi", "\xff", "" };
    const bin_valid = [_]u64{0b011};
    const bsons = [_]C.Text{ "ab", "ab", "abc" };
    const flbas = [_]C.Text{ "zzzz", "aaaa", "\x00\xff\x01\x02" };
    const us = [_]C.Text{ uuid_b, uuid_a, "" };
    const u_valid = [_]u64{0b011};
    const ivs = [_]C.Text{ &iv1_buf, &iv2_buf, "" };
    const iv_valid = [_]u64{0b011};

    try writeParquetFile(a, tmp.dir, "bytes_all.parquet", &fields, .{
        .len = 3,
        .columns = &.{
            .{ .data = .{ .int = &ks } },
            .{ .valid = &bin_valid, .data = .{ .bytes = &bins } },
            .{ .data = .{ .bytes = &bsons } },
            .{ .data = .{ .bytes = &flbas } },
            .{ .valid = &u_valid, .data = .{ .bytes = &us } },
            .{ .valid = &iv_valid, .data = .{ .bytes = &ivs } },
        },
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "bytes_all.parquet", a);
    defer a.free(path);

    // 1. JSONL formatting: valid UTF-8 binary as string, non-UTF-8 as base64, BSON always base64,
    //    UUID as canonical 8-4-4-4-12, INTERVAL as {"months":..,"days":..,"millis":..}.
    const sql_all = try std.fmt.allocPrint(a, "SELECT k, bin, bson, flba, u, iv FROM '{s}' ORDER BY k", .{path});
    defer a.free(sql_all);
    const got_all = try runJsonl(a, sql_all, 2);
    defer a.free(got_all);
    try t.expectEqualStrings(
        "{\"k\":1,\"bin\":\"hi\",\"bson\":{\"base64\":\"YWI=\"},\"flba\":\"zzzz\",\"u\":\"10111213-1415-1617-1819-1a1b1c1d1e1f\",\"iv\":{\"months\":2,\"days\":5,\"millis\":1000}}\n" ++
            "{\"k\":2,\"bin\":{\"base64\":\"/w==\"},\"bson\":{\"base64\":\"YWI=\"},\"flba\":\"aaaa\",\"u\":\"00010203-0405-0607-0809-0a0b0c0dfeff\",\"iv\":{\"months\":0,\"days\":1,\"millis\":0}}\n" ++
            "{\"k\":3,\"bin\":null,\"bson\":{\"base64\":\"YWJj\"},\"flba\":{\"base64\":\"AP8BAg==\"},\"u\":null,\"iv\":null}\n",
        got_all,
    );

    // 2. UUID filter cut, ORDER BY UUID, GROUP BY FLBA/BSON, self-JOIN on UUID.
    const sql_u = try std.fmt.allocPrint(
        a,
        "SELECT k, u FROM '{s}' WHERE u = '00010203-0405-0607-0809-0a0b0c0dfeff'",
        .{path},
    );
    defer a.free(sql_u);
    const got_u = try runJsonl(a, sql_u, 2);
    defer a.free(got_u);
    try t.expectEqualStrings("{\"k\":2,\"u\":\"00010203-0405-0607-0809-0a0b0c0dfeff\"}\n", got_u);

    const sql_join = try std.fmt.allocPrint(
        a,
        "SELECT a.k, b.u FROM '{s}' a JOIN '{s}' b ON a.u = b.u ORDER BY a.u",
        .{ path, path },
    );
    defer a.free(sql_join);
    const got_join = try runJsonl(a, sql_join, 2);
    defer a.free(got_join);
    try t.expectEqualStrings(
        "{\"k\":2,\"u\":\"00010203-0405-0607-0809-0a0b0c0dfeff\"}\n" ++
            "{\"k\":1,\"u\":\"10111213-1415-1617-1819-1a1b1c1d1e1f\"}\n",
        got_join,
    );

    // 3. ORDER BY INTERVAL is refused (unordered).
    const sql_iv_ord = try std.fmt.allocPrint(a, "SELECT k FROM '{s}' ORDER BY iv", .{path});
    defer a.free(sql_iv_ord);
    try t.expectError(error.TypeMismatch, runJsonl(a, sql_iv_ord, 1));

    // 4. Parquet output preserves BINARY, BSON, FLBA(4), UUID(16), INTERVAL(12) — both raw-copy and tile-encoded.
    const sql_raw = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{path});
    defer a.free(sql_raw);
    const raw_pq = try runParquet(a, sql_raw, true, 2);
    defer a.free(raw_pq.bytes);
    try t.expectEqual(@as(usize, 1), raw_pq.raw_rgs);

    const enc_pq = try runParquet(a, sql_all, false, 2);
    defer a.free(enc_pq.bytes);
    try t.expectEqual(@as(usize, 1), enc_pq.tile_rgs);
    {
        var meta = try metadata.open(a, enc_pq.bytes);
        defer meta.deinit(a);
        try t.expectEqual(schema.Type.BYTE_ARRAY, meta.schema.items[2].type.?);
        try t.expect(meta.schema.items[2].effectiveLogicalType() == null);
        try t.expect(meta.schema.items[3].effectiveLogicalType().? == .BSON);
        try t.expectEqual(schema.Type.FIXED_LEN_BYTE_ARRAY, meta.schema.items[4].type.?);
        try t.expectEqual(@as(?i32, 4), meta.schema.items[4].type_length);
        try t.expect(meta.schema.items[5].effectiveLogicalType().? == .UUID);
        try t.expectEqual(schema.ConvertedType.INTERVAL, meta.schema.items[6].converted_type.?);
    }

    // 5. Drifted glob: STRING + BINARY settles to BINARY.
    {
        try tmp.dir.createDir(futex_io, "str_bin", .default_dir);
        var d = try tmp.dir.openDir(futex_io, "str_bin", .{});
        defer d.close(futex_io);
        const s0 = [_]C.Field{.{ .name = "v", .meaning = .text }};
        const s1 = [_]C.Field{.{ .name = "v", .meaning = C.Meaning.bytes }};
        const v0 = [_]C.Text{"ok"};
        const v1 = [_]C.Text{"\xff"};
        try writeParquetFile(a, d, "0.parquet", &s0, .{ .len = 1, .columns = &.{.{ .data = .{ .bytes = &v0 } }} });
        try writeParquetFile(a, d, "1.parquet", &s1, .{ .len = 1, .columns = &.{.{ .data = .{ .bytes = &v1 } }} });
        const dir_path = try tmp.dir.realPathFileAlloc(futex_io, "str_bin", a);
        defer a.free(dir_path);
        const sql = try std.fmt.allocPrint(a, "SELECT v FROM '{s}/*.parquet' ORDER BY v", .{dir_path});
        defer a.free(sql);
        const got = try runJsonl(a, sql, 2);
        defer a.free(got);
        try t.expectEqualStrings("{\"v\":\"ok\"}\n{\"v\":{\"base64\":\"/w==\"}}\n", got);
    }
}

test "engine types: unused conflicting column, post-agg intdiv/overflow, and computed integer Parquet width" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    // 1. Glob with an unused conflicting column (DECIMAL(9,2) vs BOOLEAN) still answers `count(*)` + `sum(v)`.
    {
        try tmp.dir.createDir(futex_io, "conflict", .default_dir);
        var d = try tmp.dir.openDir(futex_io, "conflict", .{});
        defer d.close(futex_io);
        const s0 = [_]C.Field{
            .{ .name = "h", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } } },
            .{ .name = "v", .meaning = C.Meaning.int64 },
        };
        const s1 = [_]C.Field{
            .{ .name = "h", .meaning = .boolean },
            .{ .name = "v", .meaning = C.Meaning.int64 },
        };
        const h0 = [_]i64{ 123, 456 };
        const v0 = [_]i64{ 10, 20 };
        const h1 = [_]bool{ true, false };
        const v1 = [_]i64{ 30, 40 };
        try writeParquetFile(a, d, "0.parquet", &s0, .{ .len = 2, .columns = &.{ .{ .data = .{ .int = &h0 } }, .{ .data = .{ .int = &v0 } } } });
        try writeParquetFile(a, d, "1.parquet", &s1, .{ .len = 2, .columns = &.{ .{ .data = .{ .boolean = &h1 } }, .{ .data = .{ .int = &v1 } } } });
        const dir_path = try tmp.dir.realPathFileAlloc(futex_io, "conflict", a);
        defer a.free(dir_path);

        const sql_ok = try std.fmt.allocPrint(a, "SELECT count(*) AS c, sum(v) AS s FROM '{s}/*.parquet'", .{dir_path});
        defer a.free(sql_ok);
        const got = try runJsonl(a, sql_ok, 2);
        defer a.free(got);
        try t.expectEqualStrings("{\"c\":4,\"s\":100}\n", got);

        const sql_bad = try std.fmt.allocPrint(a, "SELECT h FROM '{s}/*.parquet'", .{dir_path});
        defer a.free(sql_bad);
        try t.expectError(error.SchemaMismatch, runJsonl(a, sql_bad, 1));
    }

    // 2. Post-aggregate `sum(n) // 2` is integer division (6513, not 6513.5), `sum(w) * 3` overflows i64,
    //    `sum(w) + 1` writes INT64 in Parquet (not DECIMAL(38,0)), and computed narrow integers write INT64.
    {
        const fields = [_]C.Field{
            .{ .name = "k", .meaning = C.Meaning.int32 },
            .{ .name = "n", .meaning = C.Meaning.int64 },
            .{ .name = "w", .meaning = C.Meaning.int64 },
            .{ .name = "s", .meaning = .text },
        };
        const ks = [_]i64{ 1, 1, 2 };
        const ns = [_]i64{ 10000, 3027, 0 };
        const ws = [_]i64{ 4_611_686_018_427_387_900, 7, 3 };
        const ss = [_]C.Text{ "12", "-5", "42" };
        try writeParquetFile(a, tmp.dir, "post.parquet", &fields, .{
            .len = 3,
            .columns = &.{
                .{ .data = .{ .int = &ks } },
                .{ .data = .{ .int = &ns } },
                .{ .data = .{ .int = &ws } },
                .{ .data = .{ .bytes = &ss } },
            },
        });
        const path = try tmp.dir.realPathFileAlloc(futex_io, "post.parquet", a);
        defer a.free(path);

        const sql_div = try std.fmt.allocPrint(a, "SELECT sum(n) // 2 AS a FROM '{s}'", .{path});
        defer a.free(sql_div);
        const got_div = try runJsonl(a, sql_div, 2);
        defer a.free(got_div);
        try t.expectEqualStrings("{\"a\":6513}\n", got_div);

        const sql_ovf = try std.fmt.allocPrint(
            a,
            "SELECT sum(x * 3) AS t FROM (SELECT k, sum(w) AS x FROM '{s}' GROUP BY k) t",
            .{path},
        );
        defer a.free(sql_ovf);
        // INT128 keeps wide sums exact across piped expressions (matching DuckDB); Parquet writer still refuses.
        const got_wide_mul = try runJsonl(a, sql_ovf, 2);
        defer a.free(got_wide_mul);
        try t.expectEqualStrings("{\"t\":13835058055282163730}\n", got_wide_mul);
        try t.expectError(error.AggIntTooWide, runParquet(a, sql_ovf, false, 2));

        // Plain BIGINT arithmetic still enforces 64-bit overflow.
        const sql_i64_ovf = try std.fmt.allocPrint(a, "SELECT w * 3 AS t FROM '{s}'", .{path});
        defer a.free(sql_i64_ovf);
        try t.expectError(error.IntegerOverflowMul, runJsonl(a, sql_i64_ovf, 2));

        const sql_pa_pq = try std.fmt.allocPrint(a, "SELECT sum(n) + 1 AS s FROM '{s}'", .{path});
        defer a.free(sql_pa_pq);
        const pa_pq = try runParquet(a, sql_pa_pq, false, 1);
        defer a.free(pa_pq.bytes);
        {
            var meta = try metadata.open(a, pa_pq.bytes);
            defer meta.deinit(a);
            try t.expectEqual(schema.Type.INT64, meta.schema.items[1].type.?);
            try t.expect(meta.schema.items[1].converted_type == null);
            try t.expect(meta.schema.items[1].logical_type == null);
        }

        const sql_casts = try std.fmt.allocPrint(
            a,
            "SELECT k, TRY_CAST(s AS TINYINT) AS a, TRY_CAST(s AS SMALLINT) AS b, TRY_CAST(s AS INTEGER) AS c, k // 2 AS d FROM '{s}' ORDER BY k",
            .{path},
        );
        defer a.free(sql_casts);
        const cast_pq = try runParquet(a, sql_casts, false, 1);
        defer a.free(cast_pq.bytes);
        {
            var meta = try metadata.open(a, cast_pq.bytes);
            defer meta.deinit(a);
            // Bare column `k` keeps INT32; all computed narrow integer expressions write INT64.
            try t.expectEqual(schema.Type.INT32, meta.schema.items[1].type.?);
            for (meta.schema.items[2..6]) |elem| {
                try t.expectEqual(schema.Type.INT64, elem.type.?);
                try t.expect(elem.converted_type == null);
                try t.expect(elem.logical_type == null);
            }
        }
    }
}
test "engine types: a column of nothing but NULL beside a file with any other type" {
    const t = std.testing;
    const a = t.allocator;
    const null_file: C.Schema = &.{
        .{ .name = "h", .meaning = .null_only, .nullable = true },
        .{ .name = "g", .meaning = C.Meaning.int64, .nullable = true },
    };
    const nulls: C.Tile = .{ .len = 2, .columns = &.{
        .{ .valid = &.{0}, .data = .{ .boolean = &.{ false, false } } },
        .{ .data = .{ .int = &.{ -2, -1 } } },
    } };
    const int96 = try std.Io.Dir.cwd().readFileAlloc(futex_io, "ci/fixtures/parquet/mixed_int96.parquet", a, .limited(1 << 20));
    defer a.free(int96);
    const utc: C.Meaning.Clock = .{ .unit = .micros };
    for ([_]C.Meaning{
        .null_only,                                       .boolean,                            C.Meaning.int8,                                  C.Meaning.int16,
        C.Meaning.int32,                                  C.Meaning.int64,                     C.Meaning.uint8,                                 C.Meaning.uint16,
        C.Meaning.uint32,                                 C.Meaning.uint64,                    C.Meaning.float16,                               C.Meaning.float32,
        C.Meaning.float64,                                .date,                               .{ .time = utc },                                .{ .timestamp = utc },
        .int96,                                           .text,                               .{ .binary = .{} },                              .uuid,
        .interval,                                        .{ .binary = .{ .fixed_len = 16 } }, .{ .decimal = .{ .precision = 9, .scale = 2 } }, .{ .decimal = .{ .precision = 18, .scale = 2 } },
        .{ .decimal = .{ .precision = 38, .scale = 2 } },
    }) |meaning| for (0..2) |first| {
        errdefer std.debug.print("{t}, the file of NULLs is number {}\n", .{ meaning, first });
        var tmp = t.tmpDir(.{});
        defer tmp.cleanup();
        const names = [_][]const u8{ "0.parquet", "1.parquet" };
        try writeParquetFile(a, tmp.dir, names[first], null_file, nulls);
        if (meaning == .int96) {
            try tmp.dir.writeFile(futex_io, .{ .sub_path = names[1 - first], .data = int96 });
        } else try writeParquetFile(a, tmp.dir, names[1 - first], &.{
            .{ .name = "h", .meaning = meaning, .nullable = true },
            null_file[1],
        }, .{ .len = 1, .columns = &.{
            switch (meaning.lane()) {
                .boolean => .{ .valid = &.{@intFromBool(meaning != .null_only)}, .data = .{ .boolean = &.{true} } },
                .int => .{ .data = .{ .int = &.{7} } },
                .wide => .{ .data = .{ .wide = &.{7} } },
                .double => .{ .data = .{ .double = &.{7} } },
                .bytes => .{ .data = .{ .bytes = &.{if (meaning == .interval) "0123456789ab" else "0123456789abcdef"} } },
            },
            .{ .data = .{ .int = &.{1} } },
        } });
        const dir = try tmp.dir.realPathFileAlloc(futex_io, ".", a);
        defer a.free(dir);
        const rows = try std.fmt.allocPrint(a, "SELECT h, g FROM '{s}/*.parquet' ORDER BY g", .{dir});
        defer a.free(rows);
        const got = try runJsonl(a, rows, 2);
        defer a.free(got);
        try t.expect(std.mem.startsWith(u8, got, "{\"h\":null,\"g\":-2}\n{\"h\":null,\"g\":-1}\n{\"h\":"));
        const groups = try std.fmt.allocPrint(a, "SELECT h, count(*) AS n FROM '{s}/*.parquet' WHERE g < 0 GROUP BY h", .{dir});
        defer a.free(groups);
        if (meaning == .interval) {
            try t.expectError(error.TypeMismatch, runJsonl(a, groups, 2));
        } else {
            const grouped = try runJsonl(a, groups, 2);
            defer a.free(grouped);
            try t.expectEqualStrings("{\"h\":null,\"n\":2}\n", grouped);
        }
    };
}

test "engine types: no program reads a lane that the tile leaves out" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const opened = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                .{ .name = "i32", .meaning = .{ .int = .{ .bits = 32 } } },
                .{ .name = "u32", .meaning = .{ .int = .{ .bits = 32, .signed = false } } },
                .{ .name = "u64", .meaning = .{ .int = .{ .bits = 64, .signed = false } } },
                .{ .name = "day", .meaning = .date },
                .{ .name = "big", .meaning = .{ .int = .{} } },
                .{ .name = "d", .meaning = .{ .decimal = .{ .precision = 18, .scale = 2 } } },
                .{ .name = "x", .meaning = .{ .float = .f64 } },
                .{ .name = "word", .meaning = .text, .nullable = true },
            } };
        }
    };
    var programs: Programs = .{ .arena = a, .parse = parse };
    const bound = try bind.bind(a, &programs, .{ .describe = opened.describe },
        \\SELECT i32 + 1, u32 + 1, big + 1, big * i32 + big, big % 2 + 1, UPPER(word), LENGTH(word), d * d, x / big FROM t
        \\WHERE i32 = 1 AND u32 = 1 AND u64 = 1 AND day = '1970-01-02' AND word LIKE 'x%'
        \\  AND big + 1 = 2 AND big * i32 + big = 2 AND i32 + 1 = 2 AND d + d > 0 AND UPPER(word) = 'XY' AND x / big > 0
    , .{});
    // The second lane is no value of its column's type, and its code is in no dictionary.
    const far = std.math.maxInt(u32);
    const tile: C.Tile = .{ .len = 2, .keep = &.{0b01}, .columns = &.{
        .{ .data = .{ .int = &.{ 1, std.math.maxInt(i64) } } },
        .{ .data = .{ .dictionary = .{ .values = .{ .int = &.{1} }, .codes = &.{ 0, far } } } },
        .{ .data = .{ .wide = &.{ 1, -1 } } },
        .{ .data = .{ .int = &.{ 1, std.math.minInt(i64) } } },
        .{ .data = .{ .int = &.{ 1, std.math.maxInt(i64) } } },
        .{ .data = .{ .int = &.{ 100, std.math.maxInt(i64) } } },
        .{ .data = .{ .double = &.{ 1, std.math.nan(f64) } } },
        .{ .valid = &.{0b11}, .data = .{ .dictionary = .{ .values = .{ .bytes = &.{"xy"} }, .codes = &.{ 0, far } } } },
    } };
    const scratch: C.Lease = .{ .allocator = a, .bytes = 1 << 20 };
    const eval = programs.evaluator();
    const passes = try eval.eval(bound.relations[1].does.rows.filter.?, tile, scratch);
    try std.testing.expectEqualSlices(bool, &.{ true, false }, passes.data.boolean);
    // Two of the columns are only for the filter, which doesn't hand them on.
    var left = tile;
    left.columns = tile.columns[0..2] ++ tile.columns[4..];
    const projected = bound.relations[2].does.rows.project.?;
    for (projected[0..5]) |program| {
        const out_col = try eval.eval(program, left, scratch);
        const got_i64: i64 = switch (out_col.data) {
            .int => |vs| vs[0],
            .dictionary => |d| d.values.int[d.codes[0]],
            else => return error.TestUnexpectedResult,
        };
        try std.testing.expectEqual(@as(i64, 2), got_i64);
    }
    {
        const out_col = try eval.eval(projected[5], left, scratch);
        const got_s: []const u8 = switch (out_col.data) {
            .bytes => |vs| vs[0],
            .dictionary => |d| d.values.bytes[d.codes[0]],
            else => return error.TestUnexpectedResult,
        };
        try std.testing.expectEqualStrings("XY", got_s);
    }
    {
        const out_col = try eval.eval(projected[6], left, scratch);
        const got_i: i64 = switch (out_col.data) {
            .int => |vs| vs[0],
            .dictionary => |d| d.values.int[d.codes[0]],
            else => return error.TestUnexpectedResult,
        };
        try std.testing.expectEqual(@as(i64, 2), got_i);
    }
    for (projected[7..]) |program| _ = try eval.eval(program, left, scratch);
}

test "engine types: INT128 expressions, comparisons, DECIMAL boundary, and masks" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    // 1. End-to-end SUM over [INT64_MAX, 2]: HAVING > 2^63, COALESCE(SUM, 0) + 1, both operand orders, //, %,
    //    sum + INT64_MAX (postagg ints:3 shape), unary negate, and empty-input NULL handling.
    {
        const s_i64 = [_]C.Field{
            .{ .name = "g", .meaning = C.Meaning.int64, .nullable = false },
            .{ .name = "a", .meaning = C.Meaning.int64, .nullable = false },
        };
        const gs = [_]i64{ 1, 1, 2, 2 };
        const as = [_]i64{ std.math.maxInt(i64), 2, 10, 20 };
        try writeParquetFile(a, tmp.dir, "wide_sum.parquet", &s_i64, .{
            .len = 4,
            .columns = &.{
                .{ .data = .{ .int = &gs } },
                .{ .data = .{ .int = &as } },
            },
        });
        const path = try tmp.dir.realPathFileAlloc(futex_io, "wide_sum.parquet", a);
        defer a.free(path);

        const sql_having = try std.fmt.allocPrint(
            a,
            "SELECT g, SUM(a) AS s, COALESCE(SUM(a), 0) + 1 AS c, 1 + SUM(a) AS q, SUM(a) // 2 AS d, SUM(a) % 2 AS r, -SUM(a) AS neg " ++
                "FROM '{s}' GROUP BY g HAVING SUM(a) > 9223372036854775808",
            .{path},
        );
        defer a.free(sql_having);
        const got_having = try runJsonl(a, sql_having, 2);
        defer a.free(got_having);
        try t.expectEqualStrings(
            "{\"g\":1,\"s\":9223372036854775809,\"c\":9223372036854775810,\"q\":9223372036854775810," ++
                "\"d\":4611686018427387904,\"r\":1,\"neg\":-9223372036854775809}\n",
            got_having,
        );

        const sql_postagg = try std.fmt.allocPrint(
            a,
            "SELECT SUM(a) + 9223372036854775807 AS x FROM '{s}' WHERE g = 2",
            .{path},
        );
        defer a.free(sql_postagg);
        const got_postagg = try runJsonl(a, sql_postagg, 2);
        defer a.free(got_postagg);
        try t.expectEqualStrings("{\"x\":9223372036854775837}\n", got_postagg);

        const sql_empty = try std.fmt.allocPrint(
            a,
            "SELECT SUM(a) AS s, COALESCE(SUM(a), 0) + 1 AS c FROM '{s}' WHERE g = 99",
            .{path},
        );
        defer a.free(sql_empty);
        const got_empty = try runJsonl(a, sql_empty, 2);
        defer a.free(got_empty);
        try t.expectEqualStrings("{\"s\":null,\"c\":1}\n", got_empty);
    }

    // 2. Direct Programs evaluation over an INT128 column: minInt // -1, minInt % -1, abs(minInt),
    //    10^37 + 0.0 and 10^38 * 0.0 (DecimalOverflow), CASE/keep masked overflow.
    {
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        const aa = arena.allocator();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        const opened = struct {
            fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
                return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                    .{ .name = "x", .meaning = C.Meaning.int128, .nullable = true },
                    .{ .name = "flag", .meaning = .boolean, .nullable = false },
                } };
            }
        };
        const scratch: C.Lease = .{ .allocator = aa, .bytes = 1 << 20 };
        const min128 = std.math.minInt(i128);
        const ten37: i128 = 10_000_000_000_000_000_000_000_000_000_000_000_000;
        const ten38: i128 = ten37 * 10;

        // minInt % -1 == 0, CASE WHEN flag THEN x // -1 ELSE 7 END avoids fault on false row.
        var p_ok: Programs = .{ .arena = aa, .parse = parse };
        const b_ok = try bind.bind(aa, &p_ok, .{ .describe = opened.describe }, "SELECT x % -1 AS m, CASE WHEN flag THEN x // -1 ELSE 7 END AS c, COALESCE(x, 0) + 1 AS p FROM t", .{});
        const eval_ok = p_ok.evaluator();
        const tile_ok: C.Tile = .{ .len = 2, .columns = &.{
            .{ .valid = &.{0b01}, .data = .{ .wide = &.{ min128, 0 } } },
            .{ .data = .{ .boolean = &.{ false, false } } },
        } };
        const proj_ok = b_ok.relations[1].does.rows.project.?;
        try t.expectEqual(@as(i128, 0), (try eval_ok.eval(proj_ok[0], tile_ok, scratch)).data.wide[0]);
        try t.expectEqual(@as(i128, 7), (try eval_ok.eval(proj_ok[1], tile_ok, scratch)).data.wide[0]);
        try t.expectEqual(@as(i128, 1), (try eval_ok.eval(proj_ok[2], tile_ok, scratch)).data.wide[1]);

        // Unmasked minInt // -1 -> IntegerOverflowDiv; masked by tile.keep -> succeeds.
        var p_div: Programs = .{ .arena = aa, .parse = parse };
        const b_div = try bind.bind(aa, &p_div, .{ .describe = opened.describe }, "SELECT x // -1 AS d FROM t", .{});
        const eval_div = p_div.evaluator();
        const tile_div_all: C.Tile = .{ .len = 2, .columns = &.{
            .{ .data = .{ .wide = &.{ min128, 10 } } },
            .{ .data = .{ .boolean = &.{ true, true } } },
        } };
        try t.expectError(error.IntegerOverflowDiv, eval_div.eval(b_div.relations[1].does.rows.project.?[0], tile_div_all, scratch));
        const tile_div_masked: C.Tile = .{ .len = 2, .keep = &.{0b10}, .columns = tile_div_all.columns };
        try t.expectEqual(@as(i128, -10), (try eval_div.eval(b_div.relations[1].does.rows.project.?[0], tile_div_masked, scratch)).data.wide[1]);

        // abs(minInt(i128)) -> IntegerOverflowAbs.
        var p_abs: Programs = .{ .arena = aa, .parse = parse };
        const b_abs = try bind.bind(aa, &p_abs, .{ .describe = opened.describe }, "SELECT abs(x) AS a FROM t", .{});
        try t.expectError(error.IntegerOverflowAbs, p_abs.evaluator().eval(b_abs.relations[1].does.rows.project.?[0], tile_div_all, scratch));

        // 10^37 + 0.0 -> DecimalOverflow (rescaling to scale 1 reaches 10^38).
        var p_dec1: Programs = .{ .arena = aa, .parse = parse };
        const b_dec1 = try bind.bind(aa, &p_dec1, .{ .describe = opened.describe }, "SELECT x + 0.0 AS s FROM t", .{});
        const tile_37: C.Tile = .{ .len = 1, .columns = &.{
            .{ .data = .{ .wide = &.{ten37} } },
            .{ .data = .{ .boolean = &.{true} } },
        } };
        try t.expectError(error.DecimalOverflow, p_dec1.evaluator().eval(b_dec1.relations[1].does.rows.project.?[0], tile_37, scratch));

        // 10^38 * 0.0 -> DecimalOverflow (39-digit integer exceeds DECIMAL(38,0) precision).
        var p_dec2: Programs = .{ .arena = aa, .parse = parse };
        const b_dec2 = try bind.bind(aa, &p_dec2, .{ .describe = opened.describe }, "SELECT x * 0.0 AS m FROM t", .{});
        const tile_38: C.Tile = .{ .len = 1, .columns = &.{
            .{ .data = .{ .wide = &.{ten38} } },
            .{ .data = .{ .boolean = &.{true} } },
        } };
        try t.expectError(error.DecimalOverflow, p_dec2.evaluator().eval(b_dec2.relations[1].does.rows.project.?[0], tile_38, scratch));
    }
}

test "engine types: local reads pruning translates predicate slots correctly" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    // SELECT a FROM t WHERE b = 5 on [a=[0,1], b=[5,6]]: predicate's local index 0 is slot 1 (b), never slot 0 (a).
    const s = [_]C.Field{
        .{ .name = "a", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "b", .meaning = C.Meaning.int64, .nullable = true },
    };
    const col_a = [_]i64{ 0, 1 };
    const col_b = [_]i64{ 5, 6 };
    try writeParquetFile(a, tmp.dir, "ab.parquet", &s, .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &col_a } },
            .{ .data = .{ .int = &col_b } },
        },
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "ab.parquet", a);
    defer a.free(path);

    inline for ([_][]const u8{
        "SELECT a FROM '{s}' WHERE b = 5",
        "SELECT a FROM '{s}' WHERE b IN (5, 7)",
        "SELECT a FROM '{s}' WHERE b IS NOT NULL AND b < 6",
    }) |tmpl| {
        const sql = try std.fmt.allocPrint(a, tmpl, .{path});
        defer a.free(sql);
        const got = try runJsonl(a, sql, 2);
        defer a.free(got);
        try t.expectEqualStrings("{\"a\":0}\n", got);
    }

    // Verify Programs.demands reports slot 1 (b), not local 0.
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const opened = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                .{ .name = "a", .meaning = C.Meaning.int64, .nullable = true },
                .{ .name = "b", .meaning = C.Meaning.int64, .nullable = true },
            } };
        }
    };
    var programs: Programs = .{ .arena = aa, .parse = parse };
    const bound = try bind.bind(aa, &programs, .{ .describe = opened.describe }, "SELECT a FROM t WHERE b = 5", .{});
    const demands = try programs.demands(aa, bound.relations[1].does.rows.filter.?);
    try t.expect(demands.exact);
    try t.expectEqual(@as(usize, 1), demands.list.items.len);
    try t.expectEqual(@as(usize, 1), demands.list.items[0].slot);
}

test "engine types: poisoned dictionary entry faults only when a kept non-NULL row consumes it" {
    const t = std.testing;
    const a = t.allocator;
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const opened = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                .{ .name = "x", .meaning = C.Meaning.int32, .nullable = true },
                .{ .name = "keep", .meaning = .boolean, .nullable = false },
            } };
        }
    };
    const scratch: C.Lease = .{ .allocator = aa, .bytes = 1 << 20 };

    // Dictionary holds [INT32_MAX, 5]; rows are (poisoned, keep=false), (5, keep=true), (NULL with code 0, keep=true).
    const dict_vals = [_]i64{ std.math.maxInt(i32), 5 };
    const codes = [_]u32{ 0, 1, 0 };
    const valid = [_]u64{0b011}; // row 2 is NULL even though its code points at INT32_MAX
    const keeps = [_]bool{ false, true, true };
    const cols = [_]C.Column{
        .{ .valid = &valid, .data = .{ .dictionary = .{ .values = .{ .int = &dict_vals }, .codes = &codes } } },
        .{ .data = .{ .boolean = &keeps } },
    };

    var p1: Programs = .{ .arena = aa, .parse = parse };
    const b1 = try bind.bind(aa, &p1, .{ .describe = opened.describe }, "SELECT x + 1 FROM t WHERE keep", .{});
    const eval1 = p1.evaluator();
    // With keep mask excluding row 0, row 1 evaluates to 6 and NULL row 2 stays NULL without overflowing.
    const masked_tile: C.Tile = .{ .len = 3, .keep = &.{0b110}, .columns = &cols };
    const out1 = try eval1.eval(b1.relations[2].does.rows.project.?[0], masked_tile, scratch);
    try t.expectEqual(@as(i64, 6), out1.data.int[1]);
    try t.expect(!C.isSet(out1.valid, 2));

    // Without keep mask, row 0 consumes INT32_MAX + 1 -> IntegerOverflowAdd.
    const full_tile: C.Tile = .{ .len = 3, .columns = &cols };
    try t.expectError(error.IntegerOverflowAdd, eval1.eval(b1.relations[2].does.rows.project.?[0], full_tile, scratch));

    // CASE WHEN keep THEN x + 1 ELSE 0 END over all rows avoids poisoned row 0 and handles NULL row 2.
    var p2: Programs = .{ .arena = aa, .parse = parse };
    const b2 = try bind.bind(aa, &p2, .{ .describe = opened.describe }, "SELECT CASE WHEN keep THEN x + 1 ELSE 0 END AS c FROM t", .{});
    const out2 = try p2.evaluator().eval(b2.relations[1].does.rows.project.?[0], full_tile, scratch);
    try t.expectEqual(@as(i64, 0), out2.data.int[0]);
    try t.expectEqual(@as(i64, 6), out2.data.int[1]);
    try t.expect(!C.isSet(out2.valid, 2));
}

test "engine types: filters on dictionary codes and mixed AND short-circuit" {
    const t = std.testing;
    const a = t.allocator;
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const opened = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                .{ .name = "y", .meaning = C.Meaning.int32, .nullable = true },
                .{ .name = "s", .meaning = .text, .nullable = true },
                .{ .name = "x", .meaning = C.Meaning.int64, .nullable = true },
            } };
        }
    };
    const scratch: C.Lease = .{ .allocator = aa, .bytes = 1 << 20 };

    const n: usize = 130;
    const dict_y = [_]i64{ 0, 2, 10, 15, 20, 99 };
    const dict_s = [_]C.Text{ "Alpha", "beta", "alphabet", "gamma" };
    const codes_y = try aa.alloc(u32, n);
    const codes_s = try aa.alloc(u32, n);
    const xs = try aa.alloc(i64, n);
    const valid_y = try aa.alloc(u64, (n + 63) / 64);
    @memset(valid_y, ~@as(u64, 0));
    for (0..n) |i| {
        codes_y[i] = @intCast(i % dict_y.len);
        codes_s[i] = @intCast(i % dict_s.len);
        xs[i] = @intCast(i);
    }
    // Row 1 is NULL in y with a poisoned out-of-range code; tile.keep also excludes row 7.
    valid_y[0] &= ~@as(u64, 1 << 1);
    codes_y[1] = std.math.maxInt(u32);
    const keep = try aa.alloc(u64, (n + 63) / 64);
    @memset(keep, ~@as(u64, 0));
    keep[0] &= ~@as(u64, 1 << 7);
    codes_y[7] = std.math.maxInt(u32);

    const tile: C.Tile = .{
        .len = n,
        .keep = keep,
        .columns = &.{
            .{ .valid = valid_y, .data = .{ .dictionary = .{ .values = .{ .int = &dict_y }, .codes = codes_y } } },
            .{ .data = .{ .dictionary = .{ .values = .{ .bytes = &dict_s }, .codes = codes_s } } },
            .{ .data = .{ .int = xs } },
        },
    };

    const Case = struct { sql: []const u8, expected: *const fn (usize, i64, C.Text, i64) bool };
    const cases = [_]Case{
        .{ .sql = "SELECT y, s, x FROM t WHERE y = 2", .expected = struct {
            fn f(i: usize, y: i64, _: C.Text, _: i64) bool {
                return i != 1 and i != 7 and y == 2;
            }
        }.f },
        .{ .sql = "SELECT y, s, x FROM t WHERE y BETWEEN 10 AND 20 AND s LIKE 'alpha%'", .expected = struct {
            fn f(i: usize, y: i64, s: C.Text, _: i64) bool {
                return i != 1 and i != 7 and y >= 10 and y <= 20 and std.mem.startsWith(u8, s, "alpha");
            }
        }.f },
        .{ .sql = "SELECT y, s, x FROM t WHERE y IN (2, 20) OR s = 'gamma'", .expected = struct {
            fn f(i: usize, y: i64, s: C.Text, _: i64) bool {
                if (i == 7) return false;
                const left = i != 1 and (y == 2 or y == 20);
                return left or std.mem.eql(u8, s, "gamma");
            }
        }.f },
        .{ .sql = "SELECT y, s, x FROM t WHERE y IS NULL", .expected = struct {
            fn f(i: usize, _: i64, _: C.Text, _: i64) bool {
                return i == 1;
            }
        }.f },
        // Mixed AND: y = 2 narrows before evaluating x + 1 > 20.
        .{ .sql = "SELECT y, s, x FROM t WHERE y = 2 AND x + 1 > 20", .expected = struct {
            fn f(i: usize, y: i64, _: C.Text, x: i64) bool {
                return i != 1 and i != 7 and y == 2 and x + 1 > 20;
            }
        }.f },
        // A conjunct that is false for all rows short-circuits before x // 0 can fault.
        .{ .sql = "SELECT y, s, x FROM t WHERE y = 999 AND x // 0 > 0", .expected = struct {
            fn f(_: usize, _: i64, _: C.Text, _: i64) bool {
                return false;
            }
        }.f },
    };

    for (cases) |tc| {
        var programs: Programs = .{ .arena = aa, .parse = parse };
        const bound = try bind.bind(aa, &programs, .{ .describe = opened.describe }, tc.sql, .{});
        const filter_id = bound.relations[1].does.rows.filter.?;
        const out = try programs.evaluator().eval(filter_id, tile, scratch);
        try t.expectEqual(@as(usize, 0), out.valid.len);
        for (0..n) |i| {
            const y = dict_y[i % dict_y.len];
            const s = dict_s[i % dict_s.len];
            try t.expectEqual(tc.expected(i, y, s, xs[i]), out.data.boolean[i]);
        }
    }

    // Pin BOTH orders of an overflowing/div-by-zero predicate AND a rejecting comparison.
    // `conditions.join` orders `.fixed` (`y = 999`) before `.like_search` (`x // 0 > 0`), so both orders of
    // `y = 999` with `x // 0 > 0` drop all rows without faulting. For two `.like_search` predicates
    // (`x // 0 > 0` and `s LIKE '%zzz%'`), `conditions.join` preserves input order, so they
    // are tested in the order of the query:
    //   - `s LIKE '%zzz%' AND x // 0 > 0` -> the leading leaf drops all rows (no error),
    //   - `x // 0 > 0 AND s LIKE '%zzz%'` -> computed predicate stays first -> `DivisionByZero` at lane 0.
    {
        var p_yfirst: Programs = .{ .arena = aa, .parse = parse };
        const b_yfirst = try bind.bind(aa, &p_yfirst, .{ .describe = opened.describe }, "SELECT y, s, x FROM t WHERE x // 0 > 0 AND y = 999", .{});
        const out_yfirst = try p_yfirst.evaluator().eval(b_yfirst.relations[1].does.rows.filter.?, tile, scratch);
        for (out_yfirst.data.boolean) |v| try t.expect(!v);

        var p_like_first: Programs = .{ .arena = aa, .parse = parse };
        const b_like_first = try bind.bind(aa, &p_like_first, .{ .describe = opened.describe }, "SELECT y, s, x FROM t WHERE s LIKE '%zzz%' AND x // 0 > 0", .{});
        const out_lf = try p_like_first.evaluator().eval(b_like_first.relations[1].does.rows.filter.?, tile, scratch);
        for (out_lf.data.boolean) |v| try t.expect(!v);

        var p_div_first: Programs = .{ .arena = aa, .parse = parse };
        const b_div_first = try bind.bind(aa, &p_div_first, .{ .describe = opened.describe }, "SELECT y, s, x FROM t WHERE x // 0 > 0 AND s LIKE '%zzz%'", .{});
        const f_df = b_div_first.relations[1].does.rows.filter.?;
        try t.expectError(error.DivisionByZero, p_div_first.evaluator().eval(f_df, tile, scratch));
        const fail = (try p_div_first.firstFailure(f_df, tile, scratch)).?;
        try t.expectEqual(@as(usize, 0), fail.row);
        try t.expectEqual(error.DivisionByZero, fail.err);
    }
}

test "engine types: firstFailure resolves multi-item WHERE and SELECT failures in lane order" {
    const t = std.testing;
    const a = t.allocator;
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    // Multi-item fault ordering across 12 rows.
    // WHERE `w_den != 0` / `100 // w_den > 0` fails at lane 9 (w_den[9] = 0),
    // SELECT item 1 (`a + 1`) fails at lane 7 (a[7] = INT64_MAX),
    // SELECT item 2 (`b - 1`) fails at lane 3 (b[3] = INT64_MIN).
    const opened = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                .{ .name = "w_den", .meaning = C.Meaning.int64, .nullable = false },
                .{ .name = "a", .meaning = C.Meaning.int64, .nullable = false },
                .{ .name = "b", .meaning = C.Meaning.int64, .nullable = false },
                .{ .name = "flag", .meaning = C.Meaning.int64, .nullable = false },
            } };
        }
    };
    const scratch: C.Lease = .{ .allocator = aa, .bytes = 1 << 20 };

    var w_den: [12]i64 = @splat(1);
    var col_a: [12]i64 = @splat(10);
    var col_b: [12]i64 = @splat(10);
    var flag: [12]i64 = @splat(1);
    w_den[9] = 0; // WHERE fails at lane 9
    col_a[7] = std.math.maxInt(i64); // item 1 fails at lane 7
    col_b[3] = std.math.minInt(i64); // item 2 fails at lane 3

    var programs: Programs = .{ .arena = aa, .parse = parse };
    const bound = try bind.bind(aa, &programs, .{ .describe = opened.describe }, "SELECT a + 1 AS p1, b - 1 AS p2 FROM t WHERE flag = 1 AND 100 // w_den > 0", .{});
    const filter_id = bound.relations[1].does.rows.filter.?;
    const proj = bound.relations[2].does.rows.project.?;
    const full_tile: C.Tile = .{
        .len = 12,
        .columns = &.{
            .{ .data = .{ .int = &w_den } },
            .{ .data = .{ .int = &col_a } },
            .{ .data = .{ .int = &col_b } },
            .{ .data = .{ .int = &flag } },
        },
    };

    // Step 1: WHERE fails at lane 9.
    const wf = (try programs.firstFailure(filter_id, full_tile, scratch)).?;
    try t.expectEqual(@as(usize, 9), wf.row);
    try t.expectEqual(error.DivisionByZero, wf.err);

    // Step 2: Replay filter on [0, 9), then probe each SELECT item strictly before the earliest failure so far.
    var prefix_keep = [_]u64{(@as(u64, 1) << 9) - 1};
    var prefix_tile = full_tile;
    prefix_tile.keep = &prefix_keep;
    const f_prefix = try programs.evaluator().eval(filter_id, prefix_tile, scratch);
    var passing: u64 = 0;
    for (0..9) |r| if (f_prefix.data.boolean[r]) {
        passing |= @as(u64, 1) << @intCast(r);
    };

    // Probe item 1 over passing prefix [0, 9) -> fails at lane 7.
    var earliest_row: usize = wf.row;
    var earliest_err: anyerror = wf.err;
    var item_keep = [_]u64{passing};
    // The filter hands on `a` and `b` only.
    var item_tile = full_tile;
    item_tile.columns = full_tile.columns[1..3];
    item_tile.keep = &item_keep;
    if (try programs.firstFailure(proj[0], item_tile, scratch)) |f1| {
        try t.expectEqual(@as(usize, 7), f1.row);
        try t.expectEqual(error.IntegerOverflowAdd, f1.err);
        if (f1.row < earliest_row) {
            earliest_row = f1.row;
            earliest_err = f1.err;
        }
    }
    // Probe item 2 strictly before earliest_row (lanes [0, 7)) -> fails at lane 3 (wins over 7 and 9!).
    item_keep[0] = passing & ((@as(u64, 1) << @intCast(earliest_row)) - 1);
    if (try programs.firstFailure(proj[1], item_tile, scratch)) |f2| {
        try t.expectEqual(@as(usize, 3), f2.row);
        try t.expectEqual(error.IntegerOverflowSub, f2.err);
        if (f2.row < earliest_row) {
            earliest_row = f2.row;
            earliest_err = f2.err;
        }
    }
    try t.expectEqual(@as(usize, 3), earliest_row); // LIMIT 3 succeeds, LIMIT 4 reports item 2 at lane 3
    try t.expectEqual(error.IntegerOverflowSub, earliest_err);

    // Step 3: Filtering out lane 3 (`flag[3] = 0`) exposes lane 7 as the earliest failure!
    flag[3] = 0;
    const f_prefix2 = try programs.evaluator().eval(filter_id, prefix_tile, scratch);
    var passing2: u64 = 0;
    for (0..9) |r| if (f_prefix2.data.boolean[r]) {
        passing2 |= @as(u64, 1) << @intCast(r);
    };
    earliest_row = wf.row;
    earliest_err = wf.err;
    item_keep[0] = passing2;
    if (try programs.firstFailure(proj[0], item_tile, scratch)) |f1| {
        if (f1.row < earliest_row) {
            earliest_row = f1.row;
            earliest_err = f1.err;
        }
    }
    item_keep[0] = passing2 & ((@as(u64, 1) << @intCast(earliest_row)) - 1);
    try t.expectEqual(@as(?Programs.Failure, null), try programs.firstFailure(proj[1], item_tile, scratch));
    try t.expectEqual(@as(usize, 7), earliest_row);
    try t.expectEqual(error.IntegerOverflowAdd, earliest_err);
}

test "engine types: DATE, TIMESTAMP, and INTERVAL literals filter and project" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const day_2024_01_01: i64 = 19723;
    const us_per_day: i64 = 86_400_000_000;
    const cols: C.Schema = &.{
        .{ .name = "d", .meaning = .date },
        .{ .name = "ts_u", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } } },
    };
    try writeParquetFile(a, tmp.dir, "lit.parquet", cols, .{
        .len = 3,
        .columns = &.{
            .{ .data = .{ .int = &.{ day_2024_01_01, day_2024_01_01 + 1, day_2024_01_01 + 31 } } },
            .{ .data = .{ .int = &.{
                day_2024_01_01 * us_per_day,
                (day_2024_01_01 + 1) * us_per_day - 1_000_000,
                (day_2024_01_01 + 31) * us_per_day,
            } } },
        },
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "lit.parquet", a);
    defer a.free(path);

    const q1 = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE d <= DATE '2024-01-02'", .{path});
    try t.expectEqualStrings("{\"n\":2}\n", try runJsonl(a, q1, 2));

    const q2 = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE d < DATE '2024-01-01' + INTERVAL '1' DAY", .{path});
    try t.expectEqualStrings("{\"n\":1}\n", try runJsonl(a, q2, 2));

    const q3 = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE d <= date '2024-04-01' - interval '90' day (3)", .{path});
    try t.expectEqualStrings("{\"n\":2}\n", try runJsonl(a, q3, 2));

    const q4 = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE ts_u >= TIMESTAMP '2024-01-02 00:00:00' - INTERVAL '1.5' SECOND", .{path});
    try t.expectEqualStrings("{\"n\":2}\n", try runJsonl(a, q4, 2));

    const q5 = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE d < DATE '2024-03-31' - INTERVAL '1' MONTH + INTERVAL '1' DAY", .{path});
    try t.expectEqualStrings("{\"n\":3}\n", try runJsonl(a, q5, 2));

    const q6 = try std.fmt.allocPrint(a, "SELECT DATE '1994-01-01' + INTERVAL '1' YEAR AS next_yr FROM '{s}' LIMIT 1", .{path});
    try t.expectEqualStrings("{\"next_yr\":788918400000000}\n", try runJsonl(a, q6, 1));
}

test "engine types: ILIKE and NOT ILIKE filter Parquet rows" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const cols: C.Schema = &.{
        .{ .name = "s", .meaning = .text },
    };
    try writeParquetFile(a, tmp.dir, "ilike.parquet", cols, .{
        .len = 4,
        .columns = &.{
            .{ .data = .{ .bytes = &.{ "Alice", "ab", "A_B", "bz" } } },
        },
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "ilike.parquet", a);
    defer a.free(path);

    const q1 = try std.fmt.allocPrint(a, "SELECT s FROM '{s}' WHERE s ILIKE 'a%' ORDER BY s", .{path});
    try t.expectEqualStrings("{\"s\":\"A_B\"}\n{\"s\":\"Alice\"}\n{\"s\":\"ab\"}\n", try runJsonl(a, q1, 2));

    const q2 = try std.fmt.allocPrint(a, "SELECT s FROM '{s}' WHERE s NOT ILIKE '%z' ORDER BY s", .{path});
    try t.expectEqualStrings("{\"s\":\"A_B\"}\n{\"s\":\"Alice\"}\n{\"s\":\"ab\"}\n", try runJsonl(a, q2, 2));

    const q3 = try std.fmt.allocPrint(a, "SELECT s FROM '{s}' WHERE s ILIKE 'a_b'", .{path});
    try t.expectEqualStrings("{\"s\":\"A_B\"}\n", try runJsonl(a, q3, 2));

    const q3_lit = try std.fmt.allocPrint(a, "SELECT s FROM '{s}' WHERE s ILIKE 'a\\_b'", .{path});
    try t.expectEqualStrings("", try runJsonl(a, q3_lit, 2));

    const q4 = try std.fmt.allocPrint(a, "SELECT s FROM '{s}' WHERE lower(s) || '!' ILIKE 'ab!'", .{path});
    try t.expectEqualStrings("{\"s\":\"ab\"}\n", try runJsonl(a, q4, 2));
}

test "engine types: :: casts run end-to-end on Parquet" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const cols: C.Schema = &.{
        .{ .name = "i", .meaning = C.Meaning.int64 },
    };
    try writeParquetFile(a, tmp.dir, "cast.parquet", cols, .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &.{ 7, 42 } } },
        },
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "cast.parquet", a);
    defer a.free(path);

    const q = try std.fmt.allocPrint(
        a,
        "SELECT '2024-01-02'::DATE AS d, '2020-05-15'::TIMESTAMP - INTERVAL 10 DAY AS ts, i::DECIMAL(10, 2) AS dec, i::INT::VARCHAR AS v, i::DOUBLE PRECISION b, (-1)::VARCHAR AS neg FROM '{s}' ORDER BY i",
        .{path},
    );
    try t.expectEqualStrings(
        "{\"d\":19724,\"ts\":1588636800000000,\"dec\":7.00,\"v\":\"7\",\"b\":7,\"neg\":\"-1\"}\n{\"d\":19724,\"ts\":1588636800000000,\"dec\":42.00,\"v\":\"42\",\"b\":42,\"neg\":\"-1\"}\n",
        try runJsonl(a, q, 2),
    );
}

test "engine types: GROUP BY ALL runs end-to-end on Parquet" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const cols: C.Schema = &.{
        .{ .name = "g", .meaning = .text },
        .{ .name = "n", .meaning = C.Meaning.int64 },
    };
    try writeParquetFile(a, tmp.dir, "gba.parquet", cols, .{
        .len = 4,
        .columns = &.{
            .{ .data = .{ .bytes = &.{ "a", "b", "a", "a" } } },
            .{ .data = .{ .int = &.{ 10, 5, 20, 30 } } },
        },
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "gba.parquet", a);
    defer a.free(path);

    const q1 = try std.fmt.allocPrint(a, "SELECT g, count(*) AS c, sum(n) AS s FROM '{s}' GROUP BY ALL ORDER BY g", .{path});
    try t.expectEqualStrings("{\"g\":\"a\",\"c\":3,\"s\":60}\n{\"g\":\"b\",\"c\":1,\"s\":5}\n", try runJsonl(a, q1, 2));

    const q2 = try std.fmt.allocPrint(a, "SELECT count(*) AS c, sum(n) AS s FROM '{s}' GROUP BY ALL", .{path});
    try t.expectEqualStrings("{\"c\":4,\"s\":65}\n", try runJsonl(a, q2, 2));

    const q3 = try std.fmt.allocPrint(a, "SELECT 1 AS one, g, sum(n) AS s FROM '{s}' GROUP BY ALL ORDER BY g", .{path});
    try t.expectEqualStrings("{\"one\":1,\"g\":\"a\",\"s\":60}\n{\"one\":1,\"g\":\"b\",\"s\":5}\n", try runJsonl(a, q3, 2));

    const q4 = try std.fmt.allocPrint(a, "SELECT 1 AS one FROM '{s}' GROUP BY ALL", .{path});
    try t.expectEqualStrings("{\"one\":1}\n{\"one\":1}\n{\"one\":1}\n{\"one\":1}\n", try runJsonl(a, q4, 2));

    const q5 = try std.fmt.allocPrint(a, "SELECT 1 AS one FROM '{s}' WHERE n < 0 GROUP BY ALL", .{path});
    try t.expectEqualStrings("", try runJsonl(a, q5, 2));

    const q6 = try std.fmt.allocPrint(a, "SELECT g, count(*) AS c FROM '{s}' GROUP BY ALL HAVING count(*) > 1 ORDER BY c DESC", .{path});
    try t.expectEqualStrings("{\"g\":\"a\",\"c\":3}\n", try runJsonl(a, q6, 2));
}

test "engine types: derived-table and CTE column aliases run end-to-end on Parquet" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const cols: C.Schema = &.{
        .{ .name = "g", .meaning = .text },
        .{ .name = "id", .meaning = C.Meaning.int64 },
    };
    try writeParquetFile(a, tmp.dir, "alias.parquet", cols, .{
        .len = 3,
        .columns = &.{
            .{ .data = .{ .bytes = &.{ "b", "a", "a" } } },
            .{ .data = .{ .int = &.{ 2, 1, 3 } } },
        },
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "alias.parquet", a);
    defer a.free(path);

    const q1 = try std.fmt.allocPrint(a, "SELECT a, b FROM (SELECT g, sum(id) FROM '{s}' GROUP BY g) t(a, b) ORDER BY a", .{path});
    try t.expectEqualStrings("{\"a\":\"a\",\"b\":4}\n{\"a\":\"b\",\"b\":2}\n", try runJsonl(a, q1, 2));

    const q2 = try std.fmt.allocPrint(a, "SELECT x FROM (SELECT g FROM '{s}' WHERE id <= 2) AS t (x) ORDER BY x", .{path});
    try t.expectEqualStrings("{\"x\":\"a\"}\n{\"x\":\"b\"}\n", try runJsonl(a, q2, 2));

    const q3 = try std.fmt.allocPrint(a, "WITH c(k, tot) AS (SELECT g, sum(id) FROM '{s}' GROUP BY g) SELECT k, tot FROM c ORDER BY tot DESC", .{path});
    try t.expectEqualStrings("{\"k\":\"a\",\"tot\":4}\n{\"k\":\"b\",\"tot\":2}\n", try runJsonl(a, q3, 2));

    const q4 = try std.fmt.allocPrint(a, "WITH c(k) AS (SELECT g, count(*) AS n FROM '{s}' GROUP BY g) SELECT k, n FROM c ORDER BY k", .{path});
    try t.expectEqualStrings("{\"k\":\"a\",\"n\":2}\n{\"k\":\"b\",\"n\":1}\n", try runJsonl(a, q4, 2));

    const q5 = try std.fmt.allocPrint(a, "WITH c(k, n, unused) AS (SELECT g, count(*) FROM '{s}' GROUP BY g) SELECT k, n FROM c ORDER BY k", .{path});
    try t.expectEqualStrings("{\"k\":\"a\",\"n\":2}\n{\"k\":\"b\",\"n\":1}\n", try runJsonl(a, q5, 2));

    const q6 = try std.fmt.allocPrint(a, "WITH c(\"Key One\", \"n\") AS (SELECT g, count(*) FROM '{s}' GROUP BY g) SELECT \"Key One\", n FROM c ORDER BY 1", .{path});
    try t.expectEqualStrings("{\"Key One\":\"a\",\"n\":2}\n{\"Key One\":\"b\",\"n\":1}\n", try runJsonl(a, q6, 2));
}

test "engine types: DECIMAL + across all five lane shapes, cross-lane promotion, overflow, and lazy dict" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const opened1 = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
                .{ .name = "d18", .meaning = .{ .decimal = .{ .precision = 18, .scale = 2 } }, .nullable = true },
                .{ .name = "d20", .meaning = .{ .decimal = .{ .precision = 20, .scale = 3 } }, .nullable = true },
                .{ .name = "bi", .meaning = C.Meaning.int64, .nullable = true },
                .{ .name = "fl", .meaning = C.Meaning.float64, .nullable = true },
            } };
        }
    };
    const opened2 = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                .{ .name = "d38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 1 } }, .nullable = true },
                .{ .name = "d38s38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 38 } }, .nullable = true },
                .{ .name = "bi", .meaning = C.Meaning.int64, .nullable = true },
                .{ .name = "hi", .meaning = C.Meaning.int128, .nullable = true },
            } };
        }
    };
    const scratch: C.Lease = .{ .allocator = aa, .bytes = 1 << 20 };

    // 1. All 5 legal DECIMAL + lane signatures + literal + NULL + negative guards (DOUBLE / `/`).
    var p: Programs = .{ .arena = aa, .parse = parse };
    const b = try bind.bind(aa, &p, .{ .describe = opened1.describe }, "SELECT d9 + d9 AS narrow, d18 + bi AS cross_lane, d20 + bi AS wl, bi + d20 AS wr, d20 + d20 AS ww, d18 + 1.25 AS lit, d18 + NULL AS nul, d18 + fl AS flt, d18 / bi AS div_fallback FROM t", .{});
    const proj = b.relations[1].does.rows.project.?;
    // All 9 are programs for tiles (including DECIMAL + DOUBLE and DECIMAL / BIGINT).
    for (0..9) |i| {
        const prog = p.of(proj[i]);
        try t.expect(prog.does == .value);
    }

    // Cross-lane check: DECIMAL(18,2) + BIGINT -> DECIMAL(22,2) in `.wide` while both inputs are `.int`.
    try t.expectEqual(C.Meaning{ .decimal = .{ .precision = 10, .scale = 2 } }, p.of(proj[0]).field.meaning);
    try t.expectEqual(C.Meaning{ .decimal = .{ .precision = 22, .scale = 2 } }, p.of(proj[1]).field.meaning);
    try t.expectEqual(C.Lane.wide, p.of(proj[1]).field.meaning.lane());

    const max_i64: i64 = std.math.maxInt(i64);
    const d18_max: i64 = 999_999_999_999_999_999; // 10^18 - 1 (9999999999999999.99)
    const tile: C.Tile = .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &.{ 125, -50 } } }, // d9: 1.25, -0.50
            .{ .data = .{ .int = &.{ d18_max, 50 } } }, // d18
            .{ .data = .{ .wide = &.{ 1000, -250 } } }, // d20: 1.000, -0.250
            .{ .data = .{ .int = &.{ max_i64, -10 } } }, // bi
            .{ .data = .{ .double = &.{ 1.5, 2.5 } } }, // fl
        },
    };
    const ev = p.evaluator();
    const out_narrow = try ev.eval(proj[0], tile, scratch);
    try t.expectEqual(@as(i64, 250), out_narrow.data.int[0]);
    try t.expectEqual(@as(i64, -100), out_narrow.data.int[1]);

    const out_cross = try ev.eval(proj[1], tile, scratch);
    try t.expectEqual(@as(i128, d18_max) + @as(i128, max_i64) * 100, out_cross.data.wide[0]);
    try t.expectEqual(@as(i128, 50 + (-10) * 100), out_cross.data.wide[1]);

    const out_wl = try ev.eval(proj[2], tile, scratch);
    try t.expectEqual(@as(i128, 1000) + @as(i128, max_i64) * 1000, out_wl.data.wide[0]);
    const out_wr = try ev.eval(proj[3], tile, scratch);
    try t.expectEqual(out_wl.data.wide[0], out_wr.data.wide[0]);
    const out_ww = try ev.eval(proj[4], tile, scratch);
    try t.expectEqual(@as(i128, 2000), out_ww.data.wide[0]);
    const out_lit = try ev.eval(proj[5], tile, scratch);
    try t.expectEqual(@as(i128, d18_max) + 125, out_lit.data.wide[0]);
    const out_nul = try ev.eval(proj[6], tile, scratch);
    try t.expect(!C.isSet(out_nul.valid, 0));

    // 2. Overflow boundaries: DECIMAL(38,1) + 1.0, INT128(10^37) + 0.0, INT64(1) + DECIMAL(38,38),
    //    plus lazy row-order dict eval and firstFailure with earlier masked/NULL poison + dirty validity tail.
    var p_ov: Programs = .{ .arena = aa, .parse = parse };
    const b_ov = try bind.bind(aa, &p_ov, .{ .describe = opened2.describe }, "SELECT d38 + 1.0 AS a, hi + 0.0 AS b, bi + d38s38 AS c FROM t", .{});
    const ov_proj = b_ov.relations[1].does.rows.project.?;
    try t.expectEqual(@as(usize, 3), ov_proj.len);

    const ten37: i128 = 10_000_000_000_000_000_000_000_000_000_000_000_000;
    const max38: i128 = ten37 * 10 - 1; // 10^38 - 1

    // Dictionary with poisoned max38 at code 1: unused by kept rows -> succeeds; used at lane 2 -> firstFailure = 2.
    const dict_vals = [_]i128{ 50, max38 };
    const dict_codes_ok = [_]u32{ 1, 0, 0, 1 };
    const keep_ok = [_]u64{0b0110}; // lanes 1, 2 kept; lanes 0, 3 masked out
    const valid_dirty = [_]u64{~@as(u64, 0) ^ @as(u64, 1 << 0)}; // lane 0 NULL, dirty bits 4..63 set!
    const tile_ov_ok: C.Tile = .{
        .len = 4,
        .keep = &keep_ok,
        .columns = &.{
            .{ .valid = &valid_dirty, .data = .{ .dictionary = .{ .values = .{ .wide = &dict_vals }, .codes = &dict_codes_ok } } },
            .{ .data = .{ .wide = &.{ 0, 0, 0, 0 } } },
            .{ .data = .{ .int = &.{ 1, 0, 0, 1 } } }, // lane 0 = 1 (masked), lanes 1,2 = 0 (ok with d38s38)
            .{ .data = .{ .wide = &.{ ten37, 5, 6, ten37 } } }, // lane 0,3 = 10^37 (masked), lanes 1,2 ok
        },
    };
    const ev_ov = p_ov.evaluator();
    const res_a = try ev_ov.eval(ov_proj[0], tile_ov_ok, scratch);
    try t.expectEqual(@as(i128, 60), res_a.data.dictionary.values.wide[0]);
    const res_b = try ev_ov.eval(ov_proj[1], tile_ov_ok, scratch);
    try t.expectEqual(@as(i128, 50), res_b.data.wide[1]);
    const res_c = try ev_ov.eval(ov_proj[2], tile_ov_ok, scratch);
    try t.expectEqual(@as(i128, 0), res_c.data.wide[1]);

    // Expose lane 2 as poisoned on all three expressions -> DecimalOverflow, firstFailure reports lane 2!
    const dict_codes_bad = [_]u32{ 1, 0, 1, 0 };
    const tile_ov_bad: C.Tile = .{
        .len = 4,
        .keep = &keep_ok,
        .columns = &.{
            .{ .valid = &valid_dirty, .data = .{ .dictionary = .{ .values = .{ .wide = &dict_vals }, .codes = &dict_codes_bad } } },
            .{ .data = .{ .wide = &.{ 0, 0, 0, 0 } } },
            .{ .data = .{ .int = &.{ 1, 0, 1, 0 } } }, // lane 2 = 1 + d38s38 -> DecimalOverflow
            .{ .data = .{ .wide = &.{ ten37, 5, ten37, 0 } } }, // lane 2 = 10^37 + 0.0 -> DecimalOverflow
        },
    };
    for (0..3) |i| {
        try t.expectError(error.DecimalOverflow, ev_ov.eval(ov_proj[i], tile_ov_bad, scratch));
        const fail = (try p_ov.firstFailure(ov_proj[i], tile_ov_bad, scratch)).?;
        try t.expectEqual(@as(usize, 2), fail.row);
        try t.expectEqual(error.DecimalOverflow, fail.err);
    }

    // 3. DECIMAL `-`: non-commutative sign check across all 5 lanes, `0 - d18`, and negative overflow.
    var p_sub: Programs = .{ .arena = aa, .parse = parse };
    const b_sub = try bind.bind(aa, &p_sub, .{ .describe = opened1.describe }, "SELECT d9 - d9 AS n, d18 - bi AS l_minus_r, bi - d18 AS r_minus_l, d20 - bi AS wl, bi - d20 AS wr, 0 - d18 AS zero_minus, d20 - d20 AS ww FROM t", .{});
    const sub_proj = b_sub.relations[1].does.rows.project.?;
    const ev_sub = p_sub.evaluator();
    try t.expectEqual(@as(i64, 0), (try ev_sub.eval(sub_proj[0], tile, scratch)).data.int[0]);
    const lr = (try ev_sub.eval(sub_proj[1], tile, scratch)).data.wide[1];
    const rl = (try ev_sub.eval(sub_proj[2], tile, scratch)).data.wide[1];
    try t.expectEqual(@as(i128, 50 - (-10) * 100), lr);
    try t.expectEqual(-lr, rl);
    try t.expectEqual(@as(i128, -250 - (-10) * 1000), (try ev_sub.eval(sub_proj[3], tile, scratch)).data.wide[1]);
    try t.expectEqual(@as(i128, (-10) * 1000 - (-250)), (try ev_sub.eval(sub_proj[4], tile, scratch)).data.wide[1]);
    try t.expectEqual(@as(i128, -d18_max), (try ev_sub.eval(sub_proj[5], tile, scratch)).data.wide[0]);
    try t.expectEqual(@as(i128, 0), (try ev_sub.eval(sub_proj[6], tile, scratch)).data.wide[0]);

    var p_sub_ov: Programs = .{ .arena = aa, .parse = parse };
    const b_sub_ov = try bind.bind(aa, &p_sub_ov, .{ .describe = opened2.describe }, "SELECT d38 - 1.0 AS s FROM t", .{});
    const sub_ov_id = b_sub_ov.relations[1].does.rows.project.?[0];
    const neg_dict = [_]i128{ 50, -max38 };
    const tile_sub_bad: C.Tile = .{
        .len = 4,
        .keep = &keep_ok,
        .columns = &.{
            .{ .valid = &valid_dirty, .data = .{ .dictionary = .{ .values = .{ .wide = &neg_dict }, .codes = &dict_codes_bad } } },
            .{ .data = .{ .wide = &.{ 0, 0, 0, 0 } } },
            .{ .data = .{ .int = &.{ 0, 0, 0, 0 } } },
            .{ .data = .{ .wide = &.{ 0, 0, 0, 0 } } },
        },
    };
    try t.expectError(error.DecimalOverflow, p_sub_ov.evaluator().eval(sub_ov_id, tile_sub_bad, scratch));
    const sub_fail = (try p_sub_ov.firstFailure(sub_ov_id, tile_sub_bad, scratch)).?;
    try t.expectEqual(@as(usize, 2), sub_fail.row);
    try t.expectEqual(error.DecimalOverflow, sub_fail.err);

    // 4. DECIMAL `*`: all 5 lane shapes (`d9*d9 -> DEC(18,4)` narrow, `d18*bi -> DEC(37,2)` cross-lane wide,
    //    `d20*bi`, `bi*d20`, `d20*d20`), `10^38 * 0.0 -> DecimalOverflow` (INT128 check_38), and lazy dict overflow.
    var p_mul: Programs = .{ .arena = aa, .parse = parse };
    const b_mul = try bind.bind(aa, &p_mul, .{ .describe = opened1.describe }, "SELECT d9 * d9 AS narrow, d18 * bi AS cross_lane, d20 * bi AS wl, bi * d20 AS wr, d20 * d20 AS ww FROM t", .{});
    const mul_proj = b_mul.relations[1].does.rows.project.?;
    try t.expectEqual(C.Meaning{ .decimal = .{ .precision = 18, .scale = 4 } }, p_mul.of(mul_proj[0]).field.meaning);
    try t.expectEqual(C.Meaning{ .decimal = .{ .precision = 37, .scale = 2 } }, p_mul.of(mul_proj[1]).field.meaning);
    try t.expectEqual(C.Lane.wide, p_mul.of(mul_proj[1]).field.meaning.lane());

    const ev_mul = p_mul.evaluator();
    try t.expectEqual(@as(i64, 125 * 125), (try ev_mul.eval(mul_proj[0], tile, scratch)).data.int[0]);
    try t.expectEqual(@as(i64, -50 * -50), (try ev_mul.eval(mul_proj[0], tile, scratch)).data.int[1]);
    try t.expectEqual(@as(i128, d18_max) * @as(i128, max_i64), (try ev_mul.eval(mul_proj[1], tile, scratch)).data.wide[0]);
    try t.expectEqual(@as(i128, 1000) * @as(i128, max_i64), (try ev_mul.eval(mul_proj[2], tile, scratch)).data.wide[0]);
    try t.expectEqual(@as(i128, 1000) * @as(i128, max_i64), (try ev_mul.eval(mul_proj[3], tile, scratch)).data.wide[0]);
    try t.expectEqual(@as(i128, 1000 * 1000), (try ev_mul.eval(mul_proj[4], tile, scratch)).data.wide[0]);

    const opened_mul = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                .{ .name = "d38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 1 } }, .nullable = true },
                .{ .name = "hi", .meaning = C.Meaning.int128, .nullable = true },
            } };
        }
    };
    var p_mul_ov: Programs = .{ .arena = aa, .parse = parse };
    const b_mul_ov = try bind.bind(aa, &p_mul_ov, .{ .describe = opened_mul.describe }, "SELECT d38 * 2.0 AS a, hi * 0.0 AS b FROM t", .{});
    const mul_ov_proj = b_mul_ov.relations[1].does.rows.project.?;
    const ten38: i128 = ten37 * 10;
    const tile_mul_bad: C.Tile = .{
        .len = 4,
        .keep = &keep_ok,
        .columns = &.{
            .{ .valid = &valid_dirty, .data = .{ .dictionary = .{ .values = .{ .wide = &dict_vals }, .codes = &dict_codes_bad } } },
            .{ .data = .{ .wide = &.{ ten38, 5, ten38, 0 } } }, // lane 2: 10^38 * 0.0 -> DecimalOverflow!
        },
    };
    for (0..2) |i| {
        try t.expectError(error.DecimalOverflow, p_mul_ov.evaluator().eval(mul_ov_proj[i], tile_mul_bad, scratch));
        const fail = (try p_mul_ov.firstFailure(mul_ov_proj[i], tile_mul_bad, scratch)).?;
        try t.expectEqual(@as(usize, 2), fail.row);
        try t.expectEqual(error.DecimalOverflow, fail.err);
    }
}

fn writeCustomParquet(
    a: std.mem.Allocator,
    dir: std.Io.Dir,
    name: []const u8,
    elems: []const schema.SchemaElement,
    num_rgs: usize,
    rows_per_rg: usize,
    buildChunk: anytype,
) !void {
    const thrift = @import("../core/thrift.zig");
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();

    const magic = [_]u8{ 'P', 'A', 'R', '1' };
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    try out.appendSlice(a, &magic);

    const n_cols = elems.len - 1;
    var rgs: std.ArrayList(schema.RowGroup) = .empty;
    var total_rows: i64 = 0;
    for (0..num_rgs) |rg_i| {
        const chunks = try aa.alloc(schema.ColumnChunk, n_cols);
        for (0..n_cols) |ci| {
            const enc = try buildChunk(aa, rg_i, rows_per_rg, ci, &elems[ci + 1]);
            const pos: i64 = @intCast(out.items.len);
            try out.appendSlice(a, enc.bytes);
            var cm = enc.meta;
            cm.data_page_offset += pos;
            if (cm.dictionary_page_offset) |*d| d.* += pos;
            chunks[ci] = .{ .file_path = null, .file_offset = pos, .meta_data = cm };
        }
        try rgs.append(aa, .{
            .columns = std.ArrayList(schema.ColumnChunk).fromOwnedSlice(chunks),
            .total_byte_size = fastpath.uncompressedBytes(chunks),
            .num_rows = @intCast(rows_per_rg),
        });
        total_rows += @intCast(rows_per_rg);
    }

    const owned_elems = try aa.dupe(schema.SchemaElement, elems);
    const fmd: schema.FileMetaData = .{
        .version = 2,
        .schema = std.ArrayList(schema.SchemaElement).fromOwnedSlice(owned_elems),
        .num_rows = total_rows,
        .created_by = schema.ZPQ_CREATED_BY,
        .row_groups = rgs,
    };
    var tw = thrift.Writer.init(aa);
    defer tw.deinit();
    try fmd.write(&tw);
    var len_le: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_le, @intCast(tw.bytes().len), .little);
    try out.appendSlice(a, tw.bytes());
    try out.appendSlice(a, &len_le);
    try out.appendSlice(a, &magic);

    var file = try dir.createFile(futex_io, name, .{ .truncate = true });
    defer file.close(futex_io);
    try file.writeStreamingAll(futex_io, out.items);
}

fn encodePlainPage(
    aa: std.mem.Allocator,
    elem: *const schema.SchemaElement,
    num_values: usize,
    payload: []const u8,
) !@import("../core/writer/encoder.zig").EncodedColumn {
    const thrift = @import("../core/thrift.zig");
    var tw = thrift.Writer.init(aa);
    defer tw.deinit();
    const hdr: schema.PageHeader = .{
        .type = .DATA_PAGE,
        .uncompressed_page_size = @intCast(payload.len),
        .compressed_page_size = @intCast(payload.len),
        .crc = null,
        .dictionary_page_header = null,
        .data_page_header_v2 = null,
        .data_page_header = .{
            .num_values = @intCast(num_values),
            .encoding = .PLAIN,
            .definition_level_encoding = .RLE,
            .repetition_level_encoding = .RLE,
        },
    };
    try hdr.write(&tw);
    const bytes = try std.mem.concat(aa, u8, &.{ tw.bytes(), payload });
    const path = try aa.alloc([]const u8, 1);
    path[0] = elem.name;
    var encs = std.ArrayList(schema.Encoding).empty;
    try encs.append(aa, .PLAIN);
    return .{
        .bytes = bytes,
        .meta = .{
            .type = elem.type.?,
            .encodings = encs,
            .path_in_schema = std.ArrayList([]const u8).fromOwnedSlice(path),
            .codec = .UNCOMPRESSED,
            .num_values = @intCast(num_values),
            .total_uncompressed_size = @intCast(bytes.len),
            .total_compressed_size = @intCast(bytes.len),
            .data_page_offset = 0,
            .dictionary_page_offset = null,
            .index_page_offset = null,
            .statistics = null,
            .encoding_stats = null,
        },
        .bloom = &.{},
        .pages = &.{},
    };
}

test "engine types: Parquet layout fixes names, annotations, and storage before first row" {
    const t = std.testing;
    const a = t.allocator;
    const encoder = @import("../core/writer/encoder.zig");
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    // 1. Renamed raw copy across two files updates both footer schema names and row-group path_in_schema.
    {
        try tmp.dir.createDir(futex_io, "rename_two", .default_dir);
        var d = try tmp.dir.openDir(futex_io, "rename_two", .{});
        defer d.close(futex_io);
        const s = [_]C.Field{
            .{ .name = "t", .meaning = .text, .nullable = false },
            .{ .name = "v", .meaning = C.Meaning.int64, .nullable = false },
        };
        try writeParquetFile(a, d, "a.parquet", &s, .{
            .len = 2,
            .columns = &.{ .{ .data = .{ .bytes = &.{ "one", "two" } } }, .{ .data = .{ .int = &.{ 1, 2 } } } },
        });
        try writeParquetFile(a, d, "b.parquet", &s, .{
            .len = 2,
            .columns = &.{ .{ .data = .{ .bytes = &.{ "three", "four" } } }, .{ .data = .{ .int = &.{ 3, 4 } } } },
        });
        const dir_path = try tmp.dir.realPathFileAlloc(futex_io, "rename_two", a);
        defer a.free(dir_path);
        const sql = try std.fmt.allocPrint(a, "SELECT t AS new_t, v AS new_v FROM '{s}/*.parquet'", .{dir_path});
        defer a.free(sql);
        const pq = try runParquet(a, sql, true, 2);
        defer a.free(pq.bytes);
        try t.expectEqual(@as(usize, 2), pq.raw_rgs);
        try t.expectEqual(@as(usize, 0), pq.tile_rgs);

        var meta = try metadata.open(a, pq.bytes);
        defer meta.deinit(a);
        try t.expectEqualStrings("new_t", meta.schema.items[1].name);
        try t.expectEqualStrings("new_v", meta.schema.items[2].name);
        for (meta.row_groups.items) |rg| {
            try t.expectEqualStrings("new_t", rg.columns.items[0].meta_data.?.path_in_schema.items[0]);
            try t.expectEqualStrings("new_v", rg.columns.items[1].meta_data.?.path_in_schema.items[0]);
        }

        try d.writeFile(futex_io, .{ .sub_path = "out.parquet", .data = pq.bytes });
        const out_path = try d.realPathFileAlloc(futex_io, "out.parquet", a);
        defer a.free(out_path);
        const rt_sql = try std.fmt.allocPrint(a, "SELECT new_t, new_v FROM '{s}' ORDER BY new_v", .{out_path});
        defer a.free(rt_sql);
        const got = try runJsonl(a, rt_sql, 2);
        defer a.free(got);
        try t.expectEqualStrings(
            "{\"new_t\":\"one\",\"new_v\":1}\n{\"new_t\":\"two\",\"new_v\":2}\n{\"new_t\":\"three\",\"new_v\":3}\n{\"new_t\":\"four\",\"new_v\":4}\n",
            got,
        );
    }

    // 2. Copy vs non-copy parity across GEOMETRY, text, int64, FLBA(5) DECIMAL(9,2), and TIMESTAMP(MICROS), all renamed.
    {
        const geom_bytes = try std.Io.Dir.cwd().readFileAlloc(futex_io, "ci/fixtures/parquet/format_geometry.parquet", a, .limited(1 << 20));
        defer a.free(geom_bytes);
        var geom_meta = try metadata.open(a, geom_bytes);
        defer geom_meta.deinit(a);
        const geom_raw_lt = geom_meta.schema.items[1].logical_type_raw;
        try t.expectEqual(schema.SchemaElement.RawLogicalType.GEOMETRY, geom_meta.schema.items[1].rawLogicalType().?);

        const elems = [_]schema.SchemaElement{
            .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 5, .scale = null, .precision = null, .field_id = null },
            .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "geom", .num_children = null, .logical_type = .{ .UNKNOWN = .{} }, .logical_type_raw = geom_raw_lt, .scale = null, .precision = null, .field_id = null },
            .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "txt", .num_children = null, .converted_type = .UTF8, .logical_type = .{ .STRING = .{} }, .scale = null, .precision = null, .field_id = null },
            .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "num", .num_children = null, .scale = null, .precision = null, .field_id = null },
            .{ .type = .FIXED_LEN_BYTE_ARRAY, .type_length = 5, .repetition_type = .REQUIRED, .name = "dec", .num_children = null, .converted_type = .DECIMAL, .logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = 9 } }, .scale = 2, .precision = 9, .field_id = null },
            .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "ts", .num_children = null, .converted_type = .TIMESTAMP_MICROS, .logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } }, .scale = null, .precision = null, .field_id = null },
        };
        const Builder = struct {
            fn go(aa: std.mem.Allocator, _: usize, rows_n: usize, ci: usize, elem: *const schema.SchemaElement) !encoder.EncodedColumn {
                const path = try aa.alloc([]const u8, 1);
                path[0] = elem.name;
                return switch (ci) {
                    0, 1 => encoder.encodeColumn(aa, .{
                        .values = .{ .string = .{ .values = &.{ "ab", "cd", "ef" } } },
                        .schema_elem = elem,
                        .path_in_schema = path,
                        .dictionary_bloom = false,
                    }),
                    2 => encoder.encodeColumn(aa, .{
                        .values = .{ .i64 = .{ .values = &.{ 1, 2, 3 } } },
                        .schema_elem = elem,
                        .path_in_schema = path,
                        .dictionary_bloom = false,
                    }),
                    3 => blk: {
                        const vals = try aa.alloc(i128, rows_n);
                        vals[0] = 12345;
                        vals[1] = -678;
                        vals[2] = 0;
                        break :blk encoder.encodeColumn(aa, .{
                            .values = .{ .i128 = .{ .values = vals } },
                            .schema_elem = elem,
                            .path_in_schema = path,
                            .dictionary_bloom = false,
                        });
                    },
                    4 => encoder.encodeColumn(aa, .{
                        .values = .{ .i64 = .{ .values = &.{ 1_700_000_000_000_000, 1_700_000_000_000_001, 1_700_000_000_000_002 } } },
                        .schema_elem = elem,
                        .path_in_schema = path,
                        .dictionary_bloom = false,
                    }),
                    else => unreachable,
                };
            }
        };
        try writeCustomParquet(a, tmp.dir, "parity.parquet", &elems, 1, 3, Builder.go);
        const path = try tmp.dir.realPathFileAlloc(futex_io, "parity.parquet", a);
        defer a.free(path);

        const sql_raw = try std.fmt.allocPrint(a, "SELECT geom AS g2, txt AS t2, num AS n2, dec AS d2, ts AS ts2 FROM '{s}'", .{path});
        defer a.free(sql_raw);
        const sql_enc = try std.fmt.allocPrint(a, "SELECT geom AS g2, txt AS t2, num AS n2, dec AS d2, ts AS ts2 FROM '{s}' WHERE num + 0 >= 0", .{path});
        defer a.free(sql_enc);

        const raw_pq = try runParquet(a, sql_raw, true, 2);
        defer a.free(raw_pq.bytes);
        const enc_pq = try runParquet(a, sql_enc, true, 2);
        defer a.free(enc_pq.bytes);
        try t.expectEqual(@as(usize, 1), raw_pq.raw_rgs);
        try t.expectEqual(@as(usize, 0), raw_pq.tile_rgs);
        try t.expectEqual(@as(usize, 0), enc_pq.raw_rgs);
        try t.expectEqual(@as(usize, 1), enc_pq.tile_rgs);

        var rm = try metadata.open(a, raw_pq.bytes);
        defer rm.deinit(a);
        var em = try metadata.open(a, enc_pq.bytes);
        defer em.deinit(a);
        try t.expectEqual(rm.schema.items.len, em.schema.items.len);
        for (rm.schema.items[1..], em.schema.items[1..]) |re, ee| {
            try t.expectEqualStrings(re.name, ee.name);
            try t.expectEqual(re.type, ee.type);
            try t.expectEqual(re.repetition_type, ee.repetition_type);
            try t.expectEqual(re.type_length, ee.type_length);
            try t.expectEqual(re.precision, ee.precision);
            try t.expectEqual(re.scale, ee.scale);
            try t.expectEqual(re.converted_type, ee.converted_type);
            try t.expectEqualDeep(re.logical_type, ee.logical_type);
            try t.expectEqualSlices(u8, re.logical_type_raw, ee.logical_type_raw);
        }
        try t.expectEqual(schema.SchemaElement.RawLogicalType.GEOMETRY, em.schema.items[1].rawLogicalType().?);

        // Real fixture `format_geometry.parquet` renamed with and without LIMIT 2.
        const g_raw = try runParquet(a, "SELECT v AS renamed FROM 'ci/fixtures/parquet/format_geometry.parquet'", true, 1);
        defer a.free(g_raw.bytes);
        const g_lim = try runParquet(a, "SELECT v AS renamed FROM 'ci/fixtures/parquet/format_geometry.parquet' LIMIT 2", true, 1);
        defer a.free(g_lim.bytes);
        try t.expectEqual(@as(usize, 1), g_raw.raw_rgs);
        try t.expectEqual(@as(usize, 0), g_lim.raw_rgs);
        var grm = try metadata.open(a, g_raw.bytes);
        defer grm.deinit(a);
        var glm = try metadata.open(a, g_lim.bytes);
        defer glm.deinit(a);
        try t.expectEqualStrings("renamed", grm.schema.items[1].name);
        try t.expectEqualStrings("renamed", glm.schema.items[1].name);
        try t.expectEqual(schema.SchemaElement.RawLogicalType.GEOMETRY, grm.schema.items[1].rawLogicalType().?);
        try t.expectEqual(schema.SchemaElement.RawLogicalType.GEOMETRY, glm.schema.items[1].rawLogicalType().?);
    }

    // 3. Mixed cut + copied RGs for FLBA-backed DECIMAL(9,2), DECIMAL(18,2), and INT96 (all 4 filter shapes, 1 & 4 workers).
    {
        for ([_]struct { name: []const u8, prec: i32, width: i32 }{
            .{ .name = "dec9_flba.parquet", .prec = 9, .width = 4 },
            .{ .name = "dec18_flba.parquet", .prec = 18, .width = 8 },
        }) |dc| {
            const elems = [_]schema.SchemaElement{
                .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 2, .scale = null, .precision = null, .field_id = null },
                .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "i", .num_children = null, .scale = null, .precision = null, .field_id = null },
                .{ .type = .FIXED_LEN_BYTE_ARRAY, .type_length = dc.width, .repetition_type = .REQUIRED, .name = "c", .num_children = null, .converted_type = .DECIMAL, .logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = dc.prec } }, .scale = 2, .precision = dc.prec, .field_id = null },
            };
            const Builder = struct {
                fn go(aa: std.mem.Allocator, rg_i: usize, rows_n: usize, ci: usize, elem: *const schema.SchemaElement) !encoder.EncodedColumn {
                    const path = try aa.alloc([]const u8, 1);
                    path[0] = elem.name;
                    if (ci == 0) {
                        const vals = try aa.alloc(i64, rows_n);
                        for (vals, 0..) |*v, r| v.* = @intCast(rg_i * rows_n + r);
                        return encoder.encodeColumn(aa, .{ .values = .{ .i64 = .{ .values = vals } }, .schema_elem = elem, .path_in_schema = path, .dictionary_bloom = false });
                    }
                    const vals = try aa.alloc(i128, rows_n);
                    for (vals, 0..) |*v, r| v.* = @intCast((rg_i * rows_n + r) * 25);
                    return encoder.encodeColumn(aa, .{ .values = .{ .i128 = .{ .values = vals } }, .schema_elem = elem, .path_in_schema = path, .dictionary_bloom = false });
                }
            };
            try writeCustomParquet(a, tmp.dir, dc.name, &elems, 4, 10, Builder.go);
            const path = try tmp.dir.realPathFileAlloc(futex_io, dc.name, a);
            defer a.free(path);
            for ([_]struct { where: []const u8, want_rows: i64 }{
                .{ .where = "WHERE i >= 15", .want_rows = 25 },
                .{ .where = "WHERE i < 25", .want_rows = 25 },
                .{ .where = "WHERE i >= 0", .want_rows = 40 },
                .{ .where = "WHERE i >= 1000", .want_rows = 0 },
            }) |wc| {
                const sql = try std.fmt.allocPrint(a, "SELECT i, c FROM '{s}' {s}", .{ path, wc.where });
                defer a.free(sql);
                for ([_]usize{ 1, 4 }) |workers| {
                    const pq = try runParquet(a, sql, true, workers);
                    defer a.free(pq.bytes);
                    var meta = try metadata.open(a, pq.bytes);
                    defer meta.deinit(a);
                    try t.expectEqual(wc.want_rows, meta.num_rows);
                    try t.expectEqual(schema.Type.FIXED_LEN_BYTE_ARRAY, meta.schema.items[2].type.?);
                    try t.expectEqual(@as(?i32, dc.width), meta.schema.items[2].type_length);
                }
            }
        }

        // INT96: 4 row groups x 10 rows. Under a filter all are written as INT64 TIMESTAMP(NANOS, utc=false), whole ones too.
        const int96_elems = [_]schema.SchemaElement{
            .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 2, .scale = null, .precision = null, .field_id = null },
            .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "i", .num_children = null, .scale = null, .precision = null, .field_id = null },
            .{ .type = .INT96, .type_length = null, .repetition_type = .REQUIRED, .name = "c", .num_children = null, .scale = null, .precision = null, .field_id = null },
        };
        const Int96Builder = struct {
            fn go(aa: std.mem.Allocator, rg_i: usize, rows_n: usize, ci: usize, elem: *const schema.SchemaElement) !encoder.EncodedColumn {
                if (ci == 0) {
                    const buf = try aa.alloc(u8, rows_n * 8);
                    for (0..rows_n) |r| {
                        std.mem.writeInt(i64, buf[r * 8 ..][0..8], @intCast(rg_i * rows_n + r), .little);
                    }
                    return encodePlainPage(aa, elem, rows_n, buf);
                }
                const buf = try aa.alloc(u8, rows_n * 12);
                for (0..rows_n) |r| {
                    const row_id: i64 = @intCast(rg_i * rows_n + r);
                    std.mem.writeInt(i64, buf[r * 12 ..][0..8], row_id * 1_000_000_000, .little);
                    std.mem.writeInt(i32, buf[r * 12 + 8 ..][0..4], 2440588, .little);
                }
                return encodePlainPage(aa, elem, rows_n, buf);
            }
        };
        try writeCustomParquet(a, tmp.dir, "int96_4rg.parquet", &int96_elems, 4, 10, Int96Builder.go);
        const i96_path = try tmp.dir.realPathFileAlloc(futex_io, "int96_4rg.parquet", a);
        defer a.free(i96_path);
        for ([_]struct { where: []const u8, want_rows: i64 }{
            .{ .where = "WHERE i >= 15", .want_rows = 25 },
            .{ .where = "WHERE i < 25", .want_rows = 25 },
            .{ .where = "WHERE i >= 0", .want_rows = 40 },
            .{ .where = "WHERE i >= 1000", .want_rows = 0 },
        }) |wc| {
            const sql = try std.fmt.allocPrint(a, "SELECT i, c FROM '{s}' {s}", .{ i96_path, wc.where });
            defer a.free(sql);
            for ([_]usize{ 1, 4 }) |workers| {
                const pq = try runParquet(a, sql, true, workers);
                defer a.free(pq.bytes);
                try t.expectEqual(@as(usize, 0), pq.raw_rgs);
                var meta = try metadata.open(a, pq.bytes);
                defer meta.deinit(a);
                try t.expectEqual(wc.want_rows, meta.num_rows);
                try t.expectEqual(schema.Type.INT64, meta.schema.items[2].type.?);
                const lt = meta.schema.items[2].effectiveLogicalType().?.TIMESTAMP;
                try t.expect(!lt.isAdjustedToUTC and lt.unit == .NANOS);
            }
        }
    }

    // 4. BYTE_ARRAY-backed DECIMAL(9,2) falls back to tile encoding (never refuses) and preserves exact values.
    {
        const ba_elems = [_]schema.SchemaElement{
            .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 2, .scale = null, .precision = null, .field_id = null },
            .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "i", .num_children = null, .scale = null, .precision = null, .field_id = null },
            .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "d", .num_children = null, .converted_type = .DECIMAL, .logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = 9 } }, .scale = 2, .precision = 9, .field_id = null },
        };
        const BaBuilder = struct {
            fn go(aa: std.mem.Allocator, _: usize, rows_n: usize, ci: usize, elem: *const schema.SchemaElement) !encoder.EncodedColumn {
                if (ci == 0) {
                    const buf = try aa.alloc(u8, rows_n * 8);
                    for (0..rows_n) |r| std.mem.writeInt(i64, buf[r * 8 ..][0..8], @intCast(r + 1), .little);
                    return encodePlainPage(aa, elem, rows_n, buf);
                }
                var body: std.ArrayList(u8) = .empty;
                // 12.34 (0x04d2) and -0.01 (0xff)
                const raw0 = [_]u8{ 0x04, 0xd2 };
                const raw1 = [_]u8{0xff};
                for ([_][]const u8{ &raw0, &raw1 }) |bytes| {
                    var len_le: [4]u8 = undefined;
                    std.mem.writeInt(u32, &len_le, @intCast(bytes.len), .little);
                    try body.appendSlice(aa, &len_le);
                    try body.appendSlice(aa, bytes);
                }
                return encodePlainPage(aa, elem, rows_n, body.items);
            }
        };
        try writeCustomParquet(a, tmp.dir, "ba_dec.parquet", &ba_elems, 1, 2, BaBuilder.go);
        const ba_path = try tmp.dir.realPathFileAlloc(futex_io, "ba_dec.parquet", a);
        defer a.free(ba_path);
        const sql = try std.fmt.allocPrint(a, "SELECT i, d FROM '{s}'", .{ba_path});
        defer a.free(sql);
        const pq = try runParquet(a, sql, true, 2);
        defer a.free(pq.bytes);
        try t.expectEqual(@as(usize, 0), pq.raw_rgs);
        try t.expectEqual(@as(usize, 1), pq.tile_rgs);
        try tmp.dir.writeFile(futex_io, .{ .sub_path = "ba_dec_out.parquet", .data = pq.bytes });
        const out_p = try tmp.dir.realPathFileAlloc(futex_io, "ba_dec_out.parquet", a);
        defer a.free(out_p);
        const rt_sql = try std.fmt.allocPrint(a, "SELECT i, d FROM '{s}' ORDER BY i", .{out_p});
        defer a.free(rt_sql);
        const got = try runJsonl(a, rt_sql, 1);
        defer a.free(got);
        try t.expectEqualStrings("{\"i\":1,\"d\":12.34}\n{\"i\":2,\"d\":-0.01}\n", got);

        // An INT96 beside it is encoded too, since the row group can't be copied.
        const beside = [_]schema.SchemaElement{ ba_elems[0], .{ .type = .INT96, .type_length = null, .repetition_type = .REQUIRED, .name = "t", .num_children = null, .scale = null, .precision = null, .field_id = null }, ba_elems[2] };
        const Beside = struct {
            fn go(aa: std.mem.Allocator, rg_i: usize, rows_n: usize, ci: usize, elem: *const schema.SchemaElement) !encoder.EncodedColumn {
                if (ci == 1) return BaBuilder.go(aa, rg_i, rows_n, ci, elem);
                const buf = try aa.alloc(u8, rows_n * 12);
                for (0..rows_n) |r| {
                    std.mem.writeInt(i64, buf[r * 12 ..][0..8], @intCast(r), .little);
                    std.mem.writeInt(i32, buf[r * 12 + 8 ..][0..4], 2440588, .little);
                }
                return encodePlainPage(aa, elem, rows_n, buf);
            }
        };
        try writeCustomParquet(a, tmp.dir, "ba_dec_int96.parquet", &beside, 1, 2, Beside.go);
        const beside_path = try tmp.dir.realPathFileAlloc(futex_io, "ba_dec_int96.parquet", a);
        defer a.free(beside_path);
        const beside_sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{beside_path});
        defer a.free(beside_sql);
        const made = try runParquet(a, beside_sql, true, 2);
        defer a.free(made.bytes);
        try t.expectEqual(@as(usize, 0), made.raw_rgs);
        var made_meta = try metadata.open(a, made.bytes);
        defer made_meta.deinit(a);
        try t.expectEqual(schema.Type.INT64, made_meta.schema.items[1].type.?);
    }
}

test "engine types: untrusted multi-RG raw copy succeeds slightly above one row group budget" {
    const t = std.testing;
    const a = t.allocator;
    const thrift = @import("../core/thrift.zig");
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const num_rgs = 4;
    const rows_per_rg = 25_000;
    const val = "0123456789abcdef"; // 16 bytes -> 20 bytes/row -> ~500 KiB payload per RG

    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();

    var payload: std.ArrayList(u8) = .empty;
    for (0..rows_per_rg) |_| {
        var len_le: [4]u8 = undefined;
        std.mem.writeInt(u32, &len_le, @intCast(val.len), .little);
        try payload.appendSlice(aa, &len_le);
        try payload.appendSlice(aa, val);
    }

    var hdr_w = thrift.Writer.init(aa);
    hdr_w.writeStructBegin();
    try hdr_w.writeFieldI32(1, @backingInt(schema.PageType.DATA_PAGE));
    try hdr_w.writeFieldI32(2, @intCast(payload.items.len));
    try hdr_w.writeFieldI32(3, @intCast(payload.items.len));
    try hdr_w.writeFieldBegin(.Struct, 5);
    hdr_w.writeStructBegin();
    try hdr_w.writeFieldI32(1, rows_per_rg);
    try hdr_w.writeFieldI32(2, @backingInt(schema.Encoding.PLAIN));
    try hdr_w.writeFieldI32(3, @backingInt(schema.Encoding.RLE));
    try hdr_w.writeFieldI32(4, @backingInt(schema.Encoding.RLE));
    try hdr_w.writeFieldBegin(.Struct, 5);
    hdr_w.writeStructBegin();
    try hdr_w.writeFieldString(1, "zzz");
    try hdr_w.writeFieldString(2, "aaa");
    try hdr_w.writeStructEnd();
    try hdr_w.writeStructEnd();
    try hdr_w.writeStructEnd();
    const chunk = try std.mem.concat(aa, u8, &.{ hdr_w.bytes(), payload.items });

    const magic = [_]u8{ 'P', 'A', 'R', '1' };
    var file_buf: std.ArrayList(u8) = .empty;
    defer file_buf.deinit(a);
    try file_buf.appendSlice(a, &magic);

    const elems = try aa.alloc(schema.SchemaElement, 2);
    elems[0] = .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 1, .scale = null, .precision = null, .field_id = null };
    elems[1] = .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "s", .num_children = null, .converted_type = .UTF8, .logical_type = .{ .STRING = .{} }, .scale = null, .precision = null, .field_id = null };

    var rgs = std.ArrayList(schema.RowGroup).empty;
    for (0..num_rgs) |_| {
        const pos: i64 = @intCast(file_buf.items.len);
        try file_buf.appendSlice(a, chunk);
        const path = try aa.alloc([]const u8, 1);
        path[0] = "s";
        var encs = std.ArrayList(schema.Encoding).empty;
        try encs.append(aa, .PLAIN);
        const chunks = try aa.alloc(schema.ColumnChunk, 1);
        chunks[0] = .{
            .file_path = null,
            .file_offset = pos,
            .meta_data = .{
                .type = .BYTE_ARRAY,
                .encodings = encs,
                .path_in_schema = std.ArrayList([]const u8).fromOwnedSlice(path),
                .codec = .UNCOMPRESSED,
                .num_values = rows_per_rg,
                .total_uncompressed_size = @intCast(chunk.len),
                .total_compressed_size = @intCast(chunk.len),
                .data_page_offset = pos,
                .dictionary_page_offset = null,
                .index_page_offset = null,
                .statistics = .{ .min = "aaa", .max = "zzz" },
                .encoding_stats = null,
            },
        };
        try rgs.append(aa, .{
            .columns = std.ArrayList(schema.ColumnChunk).fromOwnedSlice(chunks),
            .total_byte_size = @intCast(chunk.len),
            .num_rows = rows_per_rg,
        });
    }
    const fmd: schema.FileMetaData = .{
        .version = 2,
        .schema = std.ArrayList(schema.SchemaElement).fromOwnedSlice(elems),
        .num_rows = num_rgs * rows_per_rg,
        .created_by = "parquet-mr version 1.6.0",
        .row_groups = rgs,
    };
    var tw = thrift.Writer.init(aa);
    try fmd.write(&tw);
    var len_le: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_le, @intCast(tw.bytes().len), .little);
    try file_buf.appendSlice(a, tw.bytes());
    try file_buf.appendSlice(a, &len_le);
    try file_buf.appendSlice(a, &magic);

    try tmp.dir.writeFile(futex_io, .{ .sub_path = "untrusted_4rg.parquet", .data = file_buf.items });
    const in_path = try tmp.dir.realPathFileAlloc(futex_io, "untrusted_4rg.parquet", a);
    defer a.free(in_path);
    const sql = try std.fmt.allocPrint(a, "SELECT s FROM '{s}'", .{in_path});
    defer a.free(sql);

    const Memory = struct {
        bytes: std.ArrayList(u8) = .empty,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.bytes.appendSlice(t.allocator, bytes);
        }
    };
    var target: Memory = .{};
    defer target.bytes.deinit(a);

    // Budget slightly above 1 row group (~500 KiB) and strictly below 2 row groups (~1 MiB).
    const limit = chunk.len + 256 * 1024;
    try t.expect(limit < 2 * chunk.len);
    var q: Query = undefined;
    try q.init(a, sql, .{ .workers = 1, .all_workers = true, .copies = true, .memory = limit }, null, null);
    defer q.deinit();
    var ps = parquet_out.ParquetSink.initTarget(q.schema(), q.parquetLayout(), .{ .ctx = &target, .write = Memory.write });
    defer ps.deinit();
    _ = try q.run(a, ps.sink());

    try t.expectEqual(@as(usize, num_rgs), ps.raw_rgs_copied);
    try t.expectEqual(@as(usize, 0), ps.tile_rgs_encoded);

    var dm = try metadata.open(a, target.bytes.items);
    defer dm.deinit(a);
    try t.expectEqual(@as(usize, num_rgs), dm.row_groups.items.len);
    try t.expectEqual(@as(i64, num_rgs * rows_per_rg), dm.num_rows);
    for (0..num_rgs) |rg_i| {
        const cm = dm.row_groups.items[rg_i].columns.items[0].meta_data.?;
        try t.expect(cm.statistics == null);
        const rng = fastpath.chunkRange(&cm, target.bytes.items.len).?;
        const out_chunk = target.bytes.items[rng.start .. rng.start + rng.len];
        var hdr_r = thrift.Reader.init(out_chunk);
        _ = try schema.PageHeader.read(&hdr_r);
        try t.expect(hdr_r.pos < hdr_w.bytes().len);
    }

    try tmp.dir.writeFile(futex_io, .{ .sub_path = "untrusted_4rg_out.parquet", .data = target.bytes.items });
    const out_path = try tmp.dir.realPathFileAlloc(futex_io, "untrusted_4rg_out.parquet", a);
    defer a.free(out_path);
    const count_sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}'", .{out_path});
    defer a.free(count_sql);
    const got = try runJsonl(a, count_sql, 1);
    defer a.free(got);
    try t.expectEqualStrings("{\"n\":100000}\n", got);
}

test "engine types: BoundExpr CASE, COALESCE, LEAST/GREATEST, booleans, precision & unchosen-branch faults" {
    const t = std.testing;
    const rows_mod = @import("work/rows.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const scratch: C.Lease = .{ .allocator = aa, .bytes = 1 << 20 };

    const opened = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                .{ .name = "x", .meaning = C.Meaning.int32, .nullable = true },
                .{ .name = "bi", .meaning = C.Meaning.int64, .nullable = true },
                .{ .name = "u", .meaning = C.Meaning.uint64, .nullable = true },
                .{ .name = "f4", .meaning = C.Meaning.float32, .nullable = true },
                .{ .name = "f8", .meaning = C.Meaning.float64, .nullable = true },
                .{ .name = "d4", .meaning = .{ .decimal = .{ .precision = 4, .scale = 1 } }, .nullable = true },
                .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
                .{ .name = "d18", .meaning = .{ .decimal = .{ .precision = 18, .scale = 2 } }, .nullable = true },
                .{ .name = "d20", .meaning = .{ .decimal = .{ .precision = 20, .scale = 3 } }, .nullable = true },
                .{ .name = "flag", .meaning = .boolean, .nullable = true },
                .{ .name = "s", .meaning = .text, .nullable = true },
            } };
        }
    };

    // 1. BoundExpr binding + precision checks:
    //    - narrow decimal round trips (d4/d9 -> DEC(9,2) .int, d4/1.25 -> DEC(5,2) .int, d18/bi -> DEC(22,2) .wide)
    //    - unary -d18 stays DEC(18,2) (.int), -d20 stays DEC(20,3) (.wide)
    //    - FLOAT32 rounding preserved in CASE(f4, f4), widened in CASE(f4, 1.1)
    //    - BOOLEAN literals and CASE returning BOOLEAN
    //    - nested UINT64 > 2^63 via CASE/COALESCE wrapping CAST(u AS DECIMAL(38,0))
    var p: Programs = .{ .arena = aa, .parse = parse };
    const b = try bind.bind(aa, &p, .{ .describe = opened.describe },
        \\SELECT
        \\  CASE WHEN flag THEN d4 ELSE d9 END AS dec_narrow,
        \\  COALESCE(d4, 1.25) AS dec_coal,
        \\  CASE WHEN flag THEN d18 ELSE bi END AS dec_wide,
        \\  -d18 AS neg_d18,
        \\  -d20 AS neg_d20,
        \\  CASE WHEN flag THEN f4 ELSE f4 END AS f32_keep,
        \\  CASE WHEN flag THEN f4 ELSE 1.1 END AS f64_widen,
        \\  CASE WHEN x > 0 THEN TRUE ELSE flag END AS b_case,
        \\  CASE WHEN flag THEN CAST(u AS DECIMAL(38, 0)) ELSE 0 END AS u64_case,
        \\  COALESCE(CAST(u AS DECIMAL(38, 0)), 1) AS u64_coal,
        \\  LEAST(f8, 1.5) AS least_f8,
        \\  GREATEST(f8, 1.5) AS greatest_f8
        \\FROM t
    , .{});
    const proj = b.relations[1].does.rows.project.?;

    try t.expect(p.of(proj[8]).does.value == .case_);
    try t.expect(p.of(proj[9]).does.value == .coalesce);

    try t.expectEqual(C.Meaning{ .decimal = .{ .precision = 9, .scale = 2 } }, p.of(proj[0]).field.meaning);
    try t.expectEqual(C.Meaning{ .decimal = .{ .precision = 5, .scale = 2 } }, p.of(proj[1]).field.meaning);
    try t.expectEqual(C.Meaning{ .decimal = .{ .precision = 21, .scale = 2 } }, p.of(proj[2]).field.meaning);
    try t.expectEqual(C.Meaning{ .decimal = .{ .precision = 18, .scale = 2 } }, p.of(proj[3]).field.meaning);
    try t.expectEqual(C.Meaning{ .decimal = .{ .precision = 20, .scale = 3 } }, p.of(proj[4]).field.meaning);
    try t.expectEqual(C.Meaning.float32, p.of(proj[5]).field.meaning);
    try t.expectEqual(C.Meaning.float64, p.of(proj[6]).field.meaning);
    try t.expectEqual(C.Meaning.boolean, p.of(proj[7]).field.meaning);
    try t.expectEqual(C.Meaning{ .decimal = .{ .precision = 38, .scale = 0 } }, p.of(proj[8]).field.meaning);

    const big_u64: i128 = @as(i128, std.math.maxInt(u64));
    const mid_u64: i128 = (@as(i128, 1) << 63) + 42;
    const v_u = [_]u64{0b0011}; // row 0,1 valid; row 2 NULL
    const v_d4 = [_]u64{0b0101}; // row 0,2 valid; row 1 NULL
    const nan = std.math.nan(f64);
    const inf = std.math.inf(f64);
    const tile: C.Tile = .{
        .len = 3,
        .columns = &.{
            .{ .data = .{ .int = &.{ 5, -1, 0 } } }, // x
            .{ .data = .{ .int = &.{ 10, -20, 30 } } }, // bi
            .{ .valid = &v_u, .data = .{ .wide = &.{ big_u64, mid_u64, 0 } } }, // u (> 2^63)
            .{ .data = .{ .double = &.{ 1.5, 16_777_216.0, -0.5 } } }, // f4
            .{ .data = .{ .double = &.{ nan, inf, -0.0 } } }, // f8
            .{ .valid = &v_d4, .data = .{ .int = &.{ 123, 0, -45 } } }, // d4: 12.3, NULL, -4.5
            .{ .data = .{ .int = &.{ 999, -50, 25 } } }, // d9: 9.99, -0.50, 0.25
            .{ .data = .{ .int = &.{ 999_999_999_999_999_999, -100, 0 } } }, // d18
            .{ .data = .{ .wide = &.{ 12345678901234567890, -500, 0 } } }, // d20
            .{ .data = .{ .boolean = &.{ true, false, true } } }, // flag
            .{ .data = .{ .bytes = &.{ "alpha", "beta", "gamma" } } }, // s
        },
    };
    const ev = p.evaluator();
    const dec_narrow = try ev.eval(proj[0], tile, scratch);
    try t.expectEqual(@as(i64, 1230), dec_narrow.data.int[0]); // 12.3 -> 12.30
    try t.expectEqual(@as(i64, -50), dec_narrow.data.int[1]);
    try t.expectEqual(@as(i64, -450), dec_narrow.data.int[2]);

    const dec_coal = try ev.eval(proj[1], tile, scratch);
    try t.expectEqual(@as(i64, 1230), dec_coal.data.int[0]);
    try t.expectEqual(@as(i64, 125), dec_coal.data.int[1]); // fell through NULL d4 to 1.25

    const dec_wide = try ev.eval(proj[2], tile, scratch);
    try t.expectEqual(@as(i128, 999_999_999_999_999_999), dec_wide.data.wide[0]);
    try t.expectEqual(@as(i128, -2000), dec_wide.data.wide[1]);

    try t.expectEqual(@as(i64, -999_999_999_999_999_999), (try ev.eval(proj[3], tile, scratch)).data.int[0]);
    try t.expectEqual(@as(i128, -12345678901234567890), (try ev.eval(proj[4], tile, scratch)).data.wide[0]);

    const b_case = try ev.eval(proj[7], tile, scratch);
    try t.expectEqual(true, b_case.data.boolean[0]);
    try t.expectEqual(false, b_case.data.boolean[1]);
    try t.expectEqual(true, b_case.data.boolean[2]);

    const u64_case = try ev.eval(proj[8], tile, scratch);
    try t.expectEqual(big_u64, u64_case.data.wide[0]);
    try t.expectEqual(@as(i128, 0), u64_case.data.wide[1]);
    try t.expect(!C.isSet(u64_case.valid, 2));

    const u64_coal = try ev.eval(proj[9], tile, scratch);
    try t.expectEqual(big_u64, u64_coal.data.wide[0]);
    try t.expectEqual(mid_u64, u64_coal.data.wide[1]);
    try t.expectEqual(@as(i128, 1), u64_coal.data.wide[2]);

    // Total float order in LEAST/GREATEST: NaN > +inf > 1.5 > -0.0.
    const least_f8 = try ev.eval(proj[10], tile, scratch);
    const greatest_f8 = try ev.eval(proj[11], tile, scratch);
    try t.expectEqual(@as(f64, 1.5), least_f8.data.double[0]); // NaN > 1.5
    try t.expectEqual(@as(f64, 1.5), least_f8.data.double[1]); // +inf > 1.5
    try t.expectEqual(@as(f64, -0.0), least_f8.data.double[2]);
    try t.expect(std.math.isNan(greatest_f8.data.double[0])); // NaN > 1.5
    try t.expectEqual(inf, greatest_f8.data.double[1]);
    try t.expectEqual(@as(f64, 1.5), greatest_f8.data.double[2]);

    // 2. Unchosen-branch faults + CASE consuming row on NULL THEN + COALESCE skipping later faults + LEAST raising.
    var p_flt: Programs = .{ .arena = aa, .parse = parse };
    const b_flt = try bind.bind(aa, &p_flt, .{ .describe = opened.describe },
        \\SELECT
        \\  CASE WHEN x > 0 THEN NULL WHEN x > 0 THEN 1 // 0 ELSE 99 END AS case_null_consumes,
        \\  CASE WHEN x > 0 THEN x ELSE 1 // 0 END AS case_const_div0,
        \\  CASE WHEN x > 0 THEN x ELSE bi + 1 END AS case_ov,
        \\  CASE WHEN x > 0 THEN x ELSE CAST(s AS INT) END AS case_bad_cast,
        \\  COALESCE(x, 1 // 0) AS coal_skip_fault,
        \\  LEAST(x, 1 // 0) AS least_must_fault
        \\FROM t
    , .{});
    const fproj = b_flt.relations[1].does.rows.project.?;
    const dict_x_vals = [_]i64{ 7, -3 };
    const dict_x_codes = [_]u32{ 1, 0, 0, 1 }; // lanes 0,3 have x=-3; lanes 1,2 have x=7
    const keep_mid = [_]u64{0b0110}; // only lanes 1,2 kept -> x > 0 on all kept lanes!
    const valid_x_ok = [_]u64{0b0110}; // dropped lanes 0,3 are NULL; kept lanes 1,2 non-NULL
    const tile_safe: C.Tile = .{
        .len = 4,
        .keep = &keep_mid,
        // `b_flt` scans only the 3 referenced columns in schema order: [x, bi, s].
        .columns = &.{
            .{ .valid = &valid_x_ok, .data = .{ .dictionary = .{ .values = .{ .int = &dict_x_vals }, .codes = &dict_x_codes } } },
            .{ .data = .{ .int = &.{ std.math.maxInt(i64), std.math.maxInt(i64), std.math.maxInt(i64), std.math.maxInt(i64) } } },
            .{ .data = .{ .bytes = &.{ "bad", "bad", "bad", "bad" } } },
        },
    };
    const ev_flt = p_flt.evaluator();
    // CASE consumes row on NULL THEN (lanes 1,2 yield NULL, never hit 1 // 0).
    const c_null = try ev_flt.eval(fproj[0], tile_safe, scratch);
    try t.expectEqual(@as(?rows_mod.Value, null), rows_mod.value(c_null, 1));
    try t.expectEqual(@as(?rows_mod.Value, null), rows_mod.value(c_null, 2));
    // All four unchosen-branch faults succeed because kept rows never enter ELSE / 2nd arg.
    for (1..5) |i| {
        const col = try ev_flt.eval(fproj[i], tile_safe, scratch);
        try t.expectEqual(@as(i64, 7), rows_mod.value(col, 1).?.int);
        try t.expectEqual(@as(i64, 7), rows_mod.value(col, 2).?.int);
        try t.expectEqual(@as(?@import("meaning/eval_tile.zig").Failure, null), try p_flt.firstFailure(fproj[i], tile_safe, scratch));
    }
    // LEAST still evaluates later args and faults at the first kept row (lane 1).
    try t.expectError(error.DivisionByZero, ev_flt.eval(fproj[5], tile_safe, scratch));
    const least_fail = (try p_flt.firstFailure(fproj[5], tile_safe, scratch)).?;
    try t.expectEqual(@as(usize, 1), least_fail.row);
    try t.expectEqual(error.DivisionByZero, least_fail.err);

    // Expose lane 2 as failing (x = -3 for CASE, x = NULL for COALESCE) -> exact row 2 failures.
    const dict_x_bad = [_]u32{ 1, 0, 1, 1 };
    const valid_x_bad = [_]u64{0b0010}; // lane 2 NULL for COALESCE
    const tile_bad_case: C.Tile = .{
        .len = 4,
        .keep = &keep_mid,
        .columns = &.{
            .{ .valid = &valid_x_ok, .data = .{ .dictionary = .{ .values = .{ .int = &dict_x_vals }, .codes = &dict_x_bad } } },
            tile_safe.columns[1],
            tile_safe.columns[2],
        },
    };
    const expected_errs = [_]anyerror{ error.DivisionByZero, error.IntegerOverflowAdd, error.ConversionInvalid };
    for (expected_errs, 1..) |want_err, i| {
        try t.expectError(want_err, ev_flt.eval(fproj[i], tile_bad_case, scratch));
        const fail = (try p_flt.firstFailure(fproj[i], tile_bad_case, scratch)).?;
        try t.expectEqual(@as(usize, 2), fail.row);
        try t.expectEqual(want_err, fail.err);
    }
    const tile_bad_coal: C.Tile = .{
        .len = 4,
        .keep = &keep_mid,
        .columns = &.{
            .{ .valid = &valid_x_bad, .data = .{ .dictionary = .{ .values = .{ .int = &dict_x_vals }, .codes = &dict_x_codes } } },
            tile_safe.columns[1],
            tile_safe.columns[2],
        },
    };
    try t.expectError(error.DivisionByZero, ev_flt.eval(fproj[4], tile_bad_coal, scratch));
    const coal_fail = (try p_flt.firstFailure(fproj[4], tile_bad_coal, scratch)).?;
    try t.expectEqual(@as(usize, 2), coal_fail.row);
    try t.expectEqual(error.DivisionByZero, coal_fail.err);

    // 3. FLOAT32-vs-INT32 filter comparison rounds INT32 to f32 (16_777_217 -> 16_777_216.0 == f4)
    //    and the `.expr_in` filter `(x + 1) IN (16777218, 10)`.
    var p_cmp: Programs = .{ .arena = aa, .parse = parse };
    const b_cmp = try bind.bind(aa, &p_cmp, .{ .describe = opened.describe }, "SELECT x FROM t WHERE f4 = x AND (x + 1) IN (16777218, 10)", .{});
    const cmp_flt = b_cmp.relations[1].does.rows.filter.?;
    try t.expect(p_cmp.of(cmp_flt).does == .condition);
    const tile_f32: C.Tile = .{
        .len = 2,
        // `b_cmp` scans only the 2 referenced columns in schema order: [x, f4].
        .columns = &.{
            .{ .data = .{ .int = &.{ 16_777_217, 9 } } }, // x: 16777217 rounds to 16777216.0 in f32!
            .{ .data = .{ .double = &.{ 16_777_216.0, 10.0 } } }, // f4
        },
    };
    const cmp_out = try p_cmp.evaluator().eval(cmp_flt, tile_f32, scratch);
    try t.expectEqual(true, cmp_out.data.boolean[0]);
    try t.expectEqual(false, cmp_out.data.boolean[1]);
}

test "engine types: the width of an integer is its limit in every operator, and around ABS, CAST, COALESCE and CASE" {
    const t = std.testing;

    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const fields: C.Schema = &.{
        .{ .name = "i8_max", .meaning = C.Meaning.int8, .nullable = true },
        .{ .name = "i8_min", .meaning = C.Meaning.int8, .nullable = true },
        .{ .name = "i16_max", .meaning = C.Meaning.int16, .nullable = true },
        .{ .name = "i16_min", .meaning = C.Meaning.int16, .nullable = true },
        .{ .name = "i32_max", .meaning = C.Meaning.int32, .nullable = true },
        .{ .name = "i32_min", .meaning = C.Meaning.int32, .nullable = true },
        .{ .name = "i64_max", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "i64_min", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "u8_max", .meaning = C.Meaning.uint8, .nullable = true },
        .{ .name = "u8_zero", .meaning = C.Meaning.uint8, .nullable = true },
        .{ .name = "u16_max", .meaning = C.Meaning.uint16, .nullable = true },
        .{ .name = "u16_zero", .meaning = C.Meaning.uint16, .nullable = true },
        .{ .name = "u32_max", .meaning = C.Meaning.uint32, .nullable = true },
        .{ .name = "u32_zero", .meaning = C.Meaning.uint32, .nullable = true },
        .{ .name = "z", .meaning = C.Meaning.int32, .nullable = true },
    };
    const vals = [_]i64{
        std.math.maxInt(i8),
        std.math.minInt(i8),
        std.math.maxInt(i16),
        std.math.minInt(i16),
        std.math.maxInt(i32),
        std.math.minInt(i32),
        std.math.maxInt(i64),
        std.math.minInt(i64),
        std.math.maxInt(u8),
        0,
        std.math.maxInt(u16),
        0,
        std.math.maxInt(u32),
        0,
        0,
    };

    var columns: [fields.len]C.Column = undefined;
    for (vals, &columns) |v, *column| column.* = .{ .data = .{ .int = try aa.dupe(i64, &.{ v, v, v, v }) } };
    try expectShown(aa, parse, fields, &columns, 0b0001,
        \\i8_max + 1 => BIGINT IntegerOverflowAdd
        \\i8_min - 1 => BIGINT IntegerOverflowSub
        \\i8_max * 2 => BIGINT IntegerOverflowMul
        \\i8_min // -1 => BIGINT IntegerOverflowDiv
        \\i8_min % -1 => BIGINT 0
        \\-i8_min => BIGINT IntegerOverflowSub
        \\i16_max + 1 => BIGINT IntegerOverflowAdd
        \\i16_min - 1 => BIGINT IntegerOverflowSub
        \\i16_max * 2 => BIGINT IntegerOverflowMul
        \\i16_min // -1 => BIGINT IntegerOverflowDiv
        \\i16_min % -1 => BIGINT 0
        \\-i16_min => BIGINT IntegerOverflowSub
        \\i32_max + 1 => BIGINT IntegerOverflowAdd
        \\i32_min - 1 => BIGINT IntegerOverflowSub
        \\i32_max * 2 => BIGINT IntegerOverflowMul
        \\i32_min // -1 => BIGINT IntegerOverflowDiv
        \\i32_min % -1 => BIGINT 0
        \\-i32_min => BIGINT IntegerOverflowSub
        \\i64_max + 1 => BIGINT IntegerOverflowAdd
        \\i64_min - 1 => BIGINT IntegerOverflowSub
        \\i64_max * 2 => BIGINT IntegerOverflowMul
        \\i64_min // -1 => BIGINT IntegerOverflowDiv
        \\i64_min % -1 => BIGINT 0
        \\-i64_min => BIGINT IntegerOverflowSub
        \\u8_max + 1 => BIGINT IntegerOverflowAdd
        \\u8_zero - 1 => BIGINT IntegerOverflowSub
        \\u8_max * 2 => BIGINT IntegerOverflowMul
        \\u8_max // 1 => BIGINT 255
        \\u8_max % 2 => BIGINT 1
        \\u16_max + 1 => BIGINT IntegerOverflowAdd
        \\u16_zero - 1 => BIGINT IntegerOverflowSub
        \\u16_max * 2 => BIGINT IntegerOverflowMul
        \\u16_max // 1 => BIGINT 65535
        \\u16_max % 2 => BIGINT 1
        \\u32_max + 1 => BIGINT IntegerOverflowAdd
        \\u32_zero - 1 => BIGINT IntegerOverflowSub
        \\u32_max * 2 => BIGINT IntegerOverflowMul
        \\u32_max // 1 => BIGINT 4294967295
        \\u32_max % 2 => BIGINT 1
        \\ABS(i8_max) => BIGINT 127
        \\ABS(i8_min) => BIGINT IntegerOverflowAbs
        \\ABS(i8_max) + 1 => BIGINT IntegerOverflowAdd
        \\ABS(i16_max) + 1 => BIGINT IntegerOverflowAdd
        \\ABS(i32_max) + 1 => BIGINT IntegerOverflowAdd
        \\CAST(127 AS TINYINT) => BIGINT 127
        \\CAST(127 AS TINYINT) + 1 => BIGINT IntegerOverflowAdd
        \\TRY_CAST(127 AS TINYINT) => BIGINT 127
        \\TRY_CAST(127 AS TINYINT) + 1 => BIGINT IntegerOverflowAdd
        \\TRY_CAST('bad' AS TINYINT) + 1 => BIGINT NULL
        \\CAST(32767 AS SMALLINT) + 1 => BIGINT IntegerOverflowAdd
        \\CAST(2147483647 AS INTEGER) + 1 => BIGINT IntegerOverflowAdd
        \\COALESCE(CAST(i8_max AS TINYINT), 0) + 1 => BIGINT IntegerOverflowAdd
        \\COALESCE(TRY_CAST(i8_max AS TINYINT), 0) + 1 => BIGINT IntegerOverflowAdd
        \\CASE WHEN z = 0 THEN CAST(i8_max AS TINYINT) ELSE 0 END + 1 => BIGINT IntegerOverflowAdd
        \\CASE WHEN z = 0 THEN TRY_CAST(i8_max AS TINYINT) ELSE 0 END + 1 => BIGINT IntegerOverflowAdd
        \\CASE WHEN z = 0 THEN ABS(i8_max) ELSE 0 END + 1 => BIGINT IntegerOverflowAdd
    );
}

test "engine types: strict NULL propagation evaluates faulting siblings, pins row 64, and LIMIT 64 succeeds" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const scratch: C.Lease = .{ .allocator = aa, .bytes = 1 << 20 };

    const opened = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                .{ .name = "x", .meaning = C.Meaning.int32, .nullable = true },
                .{ .name = "i", .meaning = C.Meaning.int32, .nullable = true },
            } };
        }
    };

    // 1. Both addend orders inside COALESCE with typed NULL sibling must still raise DivisionByZero.
    const strict_cases = [_][]const u8{
        "SELECT COALESCE((i + NULL) + (1 // i), 77) AS z FROM t",
        "SELECT COALESCE((1 // i) + (i + NULL), 77) AS z FROM t",
        "SELECT COALESCE(NULL + (1 // i), 77) AS z FROM t",
        "SELECT COALESCE((1 // i) + NULL, 77) AS z FROM t",
    };
    const one_zero: C.Tile = .{
        .len = 1,
        .columns = &.{.{ .data = .{ .int = &.{0} } }},
    };
    for (strict_cases) |sql| {
        var p: Programs = .{ .arena = aa, .parse = parse };
        const b = try bind.bind(aa, &p, .{ .describe = opened.describe }, sql, .{});
        const pid = b.relations[1].does.rows.project.?[0];
        try t.expectError(error.DivisionByZero, p.evaluator().eval(pid, one_zero, scratch));
        const fail = (try p.firstFailure(pid, one_zero, scratch)).?;
        try t.expectEqual(@as(usize, 0), fail.row);
        try t.expectEqual(error.DivisionByZero, fail.err);
    }

    // 2. 65-row tile: rows 0..63 safe (`x = 1, i = 1`), row 64 has `x = NULL, i = 0`.
    //    `x + (1 // i)` must fail with DivisionByZero, `firstFailure` pins row 64, and `LIMIT 64` succeeds!
    var xs: [65]i64 = undefined;
    var is: [65]i64 = undefined;
    for (0..64) |r| {
        xs[r] = 1;
        is[r] = 1;
    }
    xs[64] = 0;
    is[64] = 0;
    const valid_x = [_]u64{ ~@as(u64, 0), 0 }; // rows 0..63 valid, row 64 NULL
    const tile65: C.Tile = .{
        .len = 65,
        .columns = &.{
            .{ .valid = &valid_x, .data = .{ .int = &xs } },
            .{ .data = .{ .int = &is } },
        },
    };
    var p65: Programs = .{ .arena = aa, .parse = parse };
    const b65 = try bind.bind(aa, &p65, .{ .describe = opened.describe }, "SELECT x + (1 // i) AS z FROM t", .{});
    const pid65 = b65.relations[1].does.rows.project.?[0];
    try t.expectError(error.DivisionByZero, p65.evaluator().eval(pid65, tile65, scratch));
    const fail65 = (try p65.firstFailure(pid65, tile65, scratch)).?;
    try t.expectEqual(@as(usize, 64), fail65.row);
    try t.expectEqual(error.DivisionByZero, fail65.err);

    // End-to-end Parquet test: full query fails with DivisionByZero, `LIMIT 64` succeeds!
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const file_schema: C.Schema = &.{
        .{ .name = "x", .meaning = C.Meaning.int32, .nullable = true },
        .{ .name = "i", .meaning = C.Meaning.int32, .nullable = true },
    };
    try writeParquetFile(aa, tmp.dir, "null_div.parquet", file_schema, tile65);
    const dir_path = try tmp.dir.realPathFileAlloc(futex_io, ".", aa);
    const path = try std.fs.path.join(aa, &.{ dir_path, "null_div.parquet" });
    const q_all = try std.fmt.allocPrint(aa, "SELECT x + (1 // i) AS z FROM '{s}'", .{path});
    const q_lim = try std.fmt.allocPrint(aa, "SELECT x + (1 // i) AS z FROM '{s}' LIMIT 64", .{path});
    try t.expectError(error.DivisionByZero, runJsonl(aa, q_all, 1));
    const out_lim = try runJsonl(aa, q_lim, 1);
    try t.expectEqual(@as(usize, 64), std.mem.count(u8, out_lim, "{\"z\":2}\n"));
}

test "engine types: an expression reads no dictionary codes past tile.len" {
    const t = std.testing;
    const rows_mod = @import("work/rows.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const scratch: C.Lease = .{ .allocator = aa, .bytes = 1 << 20 };

    const opened = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                .{ .name = "s", .meaning = .text, .nullable = true },
            } };
        }
    };
    var p: Programs = .{ .arena = aa, .parse = parse };
    const b = try bind.bind(aa, &p, .{ .describe = opened.describe }, "SELECT CASE WHEN s IS NOT NULL THEN strlen(s) ELSE 0 END AS z FROM t", .{});
    const pid = b.relations[1].does.rows.project.?[0];
    try t.expect(p.of(pid).does == .value);

    const dict_vals = [_]C.Text{"a"};
    var codes: [129]u32 = @splat(0);
    // Unused trailing codes past tile.len = 65 carry out-of-range indices; keep is absent so `taken` has 2 words.
    for (codes[65..]) |*cd| cd.* = std.math.maxInt(u32);
    const tile: C.Tile = .{
        .len = 65,
        .columns = &.{.{ .data = .{ .dictionary = .{ .values = .{ .bytes = &dict_vals }, .codes = &codes } } }},
    };
    const out = try p.evaluator().eval(pid, tile, scratch);
    for (0..65) |row| try t.expectEqual(@as(i64, 1), rows_mod.value(out, row).?.int);
}

test "engine types: numeric functions, and /, // and % of a DECIMAL" {
    const t = std.testing;

    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const scratch: C.Lease = .{ .allocator = aa, .bytes = 1 << 20 };

    const fields: C.Schema = &.{
        .{ .name = "i8_v", .meaning = C.Meaning.int8, .nullable = true },
        .{ .name = "i32_v", .meaning = C.Meaning.int32, .nullable = true },
        .{ .name = "i64_v", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "i128_v", .meaning = C.Meaning.int128, .nullable = true },
        .{ .name = "f4_v", .meaning = C.Meaning.float32, .nullable = true },
        .{ .name = "f8_v", .meaning = C.Meaning.float64, .nullable = true },
        .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
        .{ .name = "d18", .meaning = .{ .decimal = .{ .precision = 18, .scale = 0 } }, .nullable = true },
        .{ .name = "d20", .meaning = .{ .decimal = .{ .precision = 20, .scale = 3 } }, .nullable = true },
        .{ .name = "d38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 1 } }, .nullable = true },
    };
    const opened = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = fields };
        }
    };

    const max18: i64 = 999_999_999_999_999_999; // 10^18 - 1 (ROUND(d18, -1) crosses into DECIMAL(19, 0) .wide!)
    const max38: i128 = 10_000_000_000_000_000_000_000_000_000_000_000_000 * 10 - 1;
    const tile_all = [_]C.Column{
        .{ .data = .{ .int = &.{ -127, -128, 0, 5 } } }, // i8_v
        .{ .data = .{ .int = &.{ -7, 13, 0, -2 } } }, // i32_v
        .{ .data = .{ .int = &.{ -100, 3, 0, 7 } } }, // i64_v
        .{ .data = .{ .wide = &.{ -50, 9, 0, 4 } } }, // i128_v
        .{ .data = .{ .double = &.{ -2.5, 3.25, -0.0, 1.5 } } }, // f4_v
        .{ .data = .{ .double = &.{ -2.5, 0.5, 0.0, std.math.nan(f64) } } }, // f8_v
        .{ .data = .{ .int = &.{ -1235, 250, 0, 999 } } }, // d9: -12.35, 2.50, 0.00, 9.99
        .{ .data = .{ .int = &.{ max18, -99, 0, 55 } } }, // d18 (scale 0)
        .{ .data = .{ .wide = &.{ -12550, 4000, 0, 1500 } } }, // d20: -12.550, 4.000, 0.000, 1.500
        .{ .data = .{ .wide = &.{ max38, -25, 0, 15 } } }, // d38 (scale 1)
    };
    const keep_all = [_]u64{0b1111};

    try expectShown(aa, parse, fields, &tile_all, 0b0001,
        \\d9 / 2 => DOUBLE -6.175
        \\d9 // 2 => DOUBLE -6.175
        \\d9 % 2.50 => DECIMAL(9, 2) -235
        \\d20 % d9 => DECIMAL(20, 3) -200
        \\d9 + f8_v => DOUBLE -14.85
        \\f8_v - d20 => DOUBLE 10.05
        \\d9 * f8_v => DOUBLE 30.875
        \\d9 % f8_v => DOUBLE -2.3499999999999996
        \\d38 % 0.01 => DOUBLE 0.0023748712803793003
        \\ABS(i8_v) => BIGINT 127
        \\ABS(i32_v) => BIGINT 7
        \\ABS(i64_v) => BIGINT 100
        \\ABS(i128_v) => HUGEINT 50
        \\ABS(f4_v) => FLOAT 2.5
        \\ABS(f8_v) => DOUBLE 2.5
        \\ABS(d9) => DECIMAL(9, 2) 1235
        \\ABS(d20) => DECIMAL(20, 3) 12550
        \\FLOOR(f4_v) => FLOAT -3
        \\CEIL(f4_v) => FLOAT -2
        \\FLOOR(i32_v) => DOUBLE -7
        \\CEIL(i128_v) => DOUBLE -50
        \\FLOOR(d9) => DECIMAL(9, 0) -13
        \\CEIL(d9) => DECIMAL(9, 0) -12
        \\FLOOR(d20) => DECIMAL(20, 0) -13
        \\CEIL(d20) => DECIMAL(20, 0) -12
        \\TRUNC(i32_v) => BIGINT -7
        \\TRUNC(f8_v) => DOUBLE -2
        \\TRUNC(d9) => DECIMAL(9, 0) -12
        \\TRUNC(d20) => DECIMAL(20, 0) -12
        \\ROUND(i32_v) => BIGINT -7
        \\ROUND(i32_v, 2) => BIGINT -7
        \\ROUND(i8_v) + ROUND(1, 4) => BIGINT -126
        \\COALESCE(ROUND(1, 0), d9) => DECIMAL(21, 2) 100
        \\ROUND(i8_v, 20) * d20 => DECIMAL(38, 3) 1593850
        \\ROUND(f4_v, 1) => DOUBLE -2.5
        \\ROUND(f8_v, 0) => DOUBLE -3
        \\ROUND(f8_v, -1) => DOUBLE -0
        \\ROUND(d9) => DECIMAL(9, 0) -12
        \\ROUND(d9, 1) => DECIMAL(9, 1) -124
        \\ROUND(d9, -1) => DECIMAL(9, 0) -10
        \\ROUND(d18, -1) => DECIMAL(19, 0) 1000000000000000000
        \\ROUND(d20, 1) => DECIMAL(20, 1) -126
        \\ROUND(d20, -1) => DECIMAL(20, 0) -10
        \\ROUND(d38, 0) => DECIMAL(38, 0) 10000000000000000000000000000000000000
        \\SQRT(9) => DOUBLE 3
        \\SQRT(ABS(d9)) => DOUBLE 3.5142566781611158
        \\SQRT(ABS(d20)) => DOUBLE 3.5425979167836705
        \\SQRT(f8_v) => DOUBLE nan
        \\SIGN(i8_v) => BIGINT -1
        \\SIGN(i128_v) => BIGINT -1
        \\SIGN(d9) => BIGINT -1
        \\SIGN(d20) => BIGINT -1
        \\SIGN(f8_v) => BIGINT -1
        \\DEGREES(f8_v) => DOUBLE -143.2394487827058
        \\RADIANS(d9) => DOUBLE -0.2155481626212997
        \\FLOOR(NULL) => DOUBLE NULL
        \\ROUND(NULL, 2) => BIGINT NULL
        \\SQRT(NULL) => DOUBLE NULL
        \\SIGN(NULL) => BIGINT NULL
        \\ATAN2(NULL, d9) => DOUBLE NULL
    );

    // The last bit of these is the C library's own, and glibc, musl and macOS don't round alike. Nor does the compiler,
    // which works them out itself if it knows the arguments. So it only gets to see `late` ones.
    const libm = struct {
        extern "c" fn cbrt(x: f64) f64;
        extern "c" fn asin(x: f64) f64;
        extern "c" fn acos(x: f64) f64;
        extern "c" fn atan(x: f64) f64;
        extern "c" fn sinh(x: f64) f64;
        extern "c" fn cosh(x: f64) f64;
        extern "c" fn tanh(x: f64) f64;
        extern "c" fn atan2(y: f64, x: f64) f64;
        fn late(x: f64) f64 {
            const at: *const volatile f64 = &x;
            return at.*;
        }
    };
    const library_cases = [_]struct { []const u8, f64 }{
        .{ "CBRT(d9)", libm.cbrt(libm.late(-12.35)) },
        .{ "ASIN(0.5)", libm.asin(libm.late(0.5)) },
        .{ "ACOS(0.5)", libm.acos(libm.late(0.5)) },
        .{ "ATAN(d9)", libm.atan(libm.late(-12.35)) },
        .{ "SINH(0.5)", libm.sinh(libm.late(0.5)) },
        .{ "COSH(0.5)", libm.cosh(libm.late(0.5)) },
        .{ "TANH(d9)", libm.tanh(libm.late(-12.35)) },
        .{ "ATAN2(d9, d20)", libm.atan2(libm.late(-12.35), libm.late(-12.55)) },
        .{ "ATAN2(i32_v, f8_v)", libm.atan2(libm.late(-7), libm.late(-2.5)) },
    };
    for (library_cases) |case| {
        const line = try std.fmt.allocPrint(aa, "{s} => DOUBLE {any}", case);
        try expectShown(aa, parse, fields, &tile_all, 0b0001, line);
    }

    // ABS(NULL) refuses with TypeMismatch (matching 0.6.4).
    var p_abs_null: Programs = .{ .arena = aa, .parse = parse };
    try t.expectError(error.TypeMismatch, bind.bind(aa, &p_abs_null, .{ .describe = opened.describe }, "SELECT ABS(NULL) FROM t", .{}));

    // Verify row-exact faults on row 1 (ABS(-128) for TINYINT) and row 2 (d9 // 0 and d9 % 0).
    const fault_cases = [_]struct { sql: []const u8, row: usize, err: anyerror }{
        .{ .sql = "SELECT ABS(i8_v) AS r FROM t", .row = 1, .err = error.IntegerOverflowAbs },
        .{ .sql = "SELECT 1.0 // d9 AS r FROM t", .row = 2, .err = error.DivisionByZero },
        .{ .sql = "SELECT 1.0 % d9 AS r FROM t", .row = 2, .err = error.DivisionByZero },
        .{ .sql = "SELECT ATAN2(NULL, 1 // i32_v) AS r FROM t", .row = 2, .err = error.DivisionByZero },
    };
    for (fault_cases) |fc| {
        var p: Programs = .{ .arena = aa, .parse = parse };
        const b = try bind.bind(aa, &p, .{ .describe = opened.describe }, fc.sql, .{});
        const pid = b.relations[1].does.rows.project.?[0];
        const scan_cols = b.relations[0].does.source.columns;
        const tile_cols = try aa.alloc(C.Column, scan_cols.len);
        for (scan_cols, tile_cols) |cid, *dst| dst.* = tile_all[cid.column.id.index()];
        const tile: C.Tile = .{ .len = 4, .keep = &keep_all, .columns = tile_cols };
        try t.expectError(fc.err, p.evaluator().eval(pid, tile, scratch));
        const fail = (try p.firstFailure(pid, tile, scratch)).?;
        try t.expectEqual(fc.row, fail.row);
        try t.expectEqual(fc.err, fail.err);
    }
}

test "engine types: an expression may be as deep as the limit, and not one deeper" {
    const t = std.testing;

    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const fields: C.Schema = &.{
        .{ .name = "a", .meaning = C.Meaning.int32 },
        .{ .name = "s", .meaning = .text },
    };
    const opened = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = fields };
        }
    };

    const checkBorder = struct {
        fn run(
            a: std.mem.Allocator,
            p_arena: *lp.arena_t,
            expr_sql: []const u8,
            expect_err: ?anyerror,
        ) !void {
            const sql = try std.fmt.allocPrint(a, "SELECT {s} AS r FROM t", .{expr_sql});
            var p: Programs = .{ .arena = a, .parse = p_arena };
            const engine_res = bind.bind(a, &p, .{ .describe = opened.describe }, sql, .{});
            if (expect_err) |want| try t.expectError(want, engine_res) else _ = try engine_res;
        }
    }.run;

    const max_depth = @import("../core/limits.zig").default.expression_depth;

    // 1. Left-linear addition chain: max_depth - 1 adds (height max_depth) answers; max_depth adds refuses.
    //    Check projection, WHERE filter, and GROUP BY key.
    {
        var ok_buf: std.ArrayList(u8) = .empty;
        try ok_buf.appendSlice(aa, "a");
        for (0..max_depth - 1) |_| try ok_buf.appendSlice(aa, " + 1");
        try checkBorder(aa, parse, ok_buf.items, null);

        var bad_buf: std.ArrayList(u8) = .empty;
        try bad_buf.appendSlice(aa, ok_buf.items);
        try bad_buf.appendSlice(aa, " + 1");
        try checkBorder(aa, parse, bad_buf.items, error.ExpressionTooDeep);

        // Filter & GROUP BY key at the same boundary.
        for ([_][]const u8{
            try std.fmt.allocPrint(aa, "SELECT a FROM t WHERE ({s}) > 0", .{ok_buf.items}),
            try std.fmt.allocPrint(aa, "SELECT ({s}) AS k, COUNT(*) FROM t GROUP BY ({s})", .{ ok_buf.items, ok_buf.items }),
        }) |sql| {
            var p: Programs = .{ .arena = aa, .parse = parse };
            _ = try bind.bind(aa, &p, .{ .describe = opened.describe }, sql, .{});
        }
        for ([_][]const u8{
            try std.fmt.allocPrint(aa, "SELECT a FROM t WHERE ({s}) > 0", .{bad_buf.items}),
            try std.fmt.allocPrint(aa, "SELECT ({s}) AS k, COUNT(*) FROM t GROUP BY ({s})", .{ bad_buf.items, bad_buf.items }),
        }) |sql| {
            var p: Programs = .{ .arena = aa, .parse = parse };
            try t.expectError(error.ExpressionTooDeep, bind.bind(aa, &p, .{ .describe = opened.describe }, sql, .{}));
        }
    }

    // 2. Nested CASE with AND / OR conditions:
    //    - bare leaf `a` (height 1): max_depth - 1 CASEs answers; max_depth CASEs refuses.
    //    - binary leaf `a + 1` (height 2): max_depth - 2 CASEs answers; max_depth - 1 CASEs refuses.
    for ([_][]const u8{ "AND", "OR" }) |op_word| {
        var expr: []const u8 = "a";
        for (0..max_depth - 1) |_| {
            expr = try std.fmt.allocPrint(aa, "CASE WHEN a > 0 {s} a < 100 THEN {s} ELSE 0 END", .{ op_word, expr });
        }
        try checkBorder(aa, parse, expr, null);
        const too_deep = try std.fmt.allocPrint(aa, "CASE WHEN a > 0 {s} a < 100 THEN {s} ELSE 0 END", .{ op_word, expr });
        try checkBorder(aa, parse, too_deep, error.ExpressionTooDeep);

        var expr2: []const u8 = "a + 1";
        for (0..max_depth - 2) |_| {
            expr2 = try std.fmt.allocPrint(aa, "CASE WHEN a > 0 {s} a < 100 THEN {s} ELSE 0 END", .{ op_word, expr2 });
        }
        try checkBorder(aa, parse, expr2, null);
        const too_deep2 = try std.fmt.allocPrint(aa, "CASE WHEN a > 0 {s} a < 100 THEN {s} ELSE 0 END", .{ op_word, expr2 });
        try checkBorder(aa, parse, too_deep2, error.ExpressionTooDeep);
    }

    // 3. NULLIF lowering (`CASE WHEN x = v THEN NULL ELSE x END`):
    //    - max_depth - 2 adds inside NULLIF answers; max_depth - 1 refuses.
    //    - Nested NULLIF through WHEN condition: max_depth levels answer; max_depth + 1 refuse.
    {
        var inner_ok: std.ArrayList(u8) = .empty;
        try inner_ok.appendSlice(aa, "a");
        for (0..max_depth - 2) |_| try inner_ok.appendSlice(aa, " + 1");
        try checkBorder(aa, parse, try std.fmt.allocPrint(aa, "NULLIF({s}, 0)", .{inner_ok.items}), null);
        try inner_ok.appendSlice(aa, " + 1");
        try checkBorder(aa, parse, try std.fmt.allocPrint(aa, "NULLIF({s}, 0)", .{inner_ok.items}), error.ExpressionTooDeep);

        var expr: []const u8 = "a";
        for (0..max_depth) |k| {
            expr = try std.fmt.allocPrint(aa, "NULLIF({d}, {s})", .{ k + 1, expr });
        }
        try checkBorder(aa, parse, expr, null);
        const too_deep = try std.fmt.allocPrint(aa, "NULLIF(99, {s})", .{expr});
        try checkBorder(aa, parse, too_deep, error.ExpressionTooDeep);
    }

    // 4. `strlen(s)` (height 2) inside arithmetic (`+ 1`) and `COALESCE`:
    //    max_depth - 2 wrapping levels answer; max_depth - 1 refuse.
    {
        var add_ok: std.ArrayList(u8) = .empty;
        try add_ok.appendSlice(aa, "strlen(s)");
        for (0..max_depth - 2) |_| try add_ok.appendSlice(aa, " + 1");
        try checkBorder(aa, parse, add_ok.items, null);
        try add_ok.appendSlice(aa, " + 1");
        try checkBorder(aa, parse, add_ok.items, error.ExpressionTooDeep);

        var coal: []const u8 = "strlen(s)";
        for (0..max_depth - 2) |_| coal = try std.fmt.allocPrint(aa, "COALESCE(a, {s})", .{coal});
        try checkBorder(aa, parse, coal, null);
        const coal_deep = try std.fmt.allocPrint(aa, "COALESCE(a, {s})", .{coal});
        try checkBorder(aa, parse, coal_deep, error.ExpressionTooDeep);
    }

    // 5. Expression (`a + 1 + ...`) inside outer call (`upper(CAST(... AS VARCHAR))`):
    //    max_depth - 3 adds inside CAST+upper answers; max_depth - 2 refuses.
    //    Also pin `CAST(a + 1 + ... AS VARCHAR)` directly (max_depth - 2 ok / max_depth - 1 refused).
    {
        var inner: std.ArrayList(u8) = .empty;
        try inner.appendSlice(aa, "a");
        for (0..max_depth - 3) |_| try inner.appendSlice(aa, " + 1");
        const ok_leg = try std.fmt.allocPrint(aa, "upper(CAST({s} AS VARCHAR))", .{inner.items});
        try checkBorder(aa, parse, ok_leg, null);
        try inner.appendSlice(aa, " + 1");
        const bad_leg = try std.fmt.allocPrint(aa, "upper(CAST({s} AS VARCHAR))", .{inner.items});
        try checkBorder(aa, parse, bad_leg, error.ExpressionTooDeep);

        const ok_cast = try std.fmt.allocPrint(aa, "CAST({s} AS VARCHAR)", .{inner.items});
        try checkBorder(aa, parse, ok_cast, null);
        try inner.appendSlice(aa, " + 1");
        const bad_cast = try std.fmt.allocPrint(aa, "CAST({s} AS VARCHAR)", .{inner.items});
        try checkBorder(aa, parse, bad_cast, error.ExpressionTooDeep);
    }
}

test "engine types: two parts that share the depth limit are answered up to it, and refused one level deeper" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var ints = [_]i64{ 1, 2 };
    var texts = [_][]const u8{ "s", "x" };
    const fields: C.Schema = &.{ .{ .name = "a", .meaning = .int64 }, .{ .name = "s", .meaning = .text } };
    try writeParquetFile(a, tmp.dir, "t.parquet", fields, .{
        .len = 2,
        .columns = &.{ .{ .data = .{ .int = &ints } }, .{ .data = .{ .bytes = &texts } } },
    });
    const dir = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});

    const limit = @import("../core/limits.zig").default.expression_depth;
    const count = "SELECT count(*) AS v FROM '{s}/t.parquet' WHERE ";
    // `before`, then `lead` as often as it goes, `value`, `tail` as often, and `after`.
    const Shape = struct {
        before: []const u8 = "SELECT ",
        lead: []const u8 = "a + (",
        value: []const u8,
        tail: []const u8 = ")",
        after: []const u8 = " AS v FROM '{s}/t.parquet' ORDER BY a DESC LIMIT 1",
        most: usize,
        want: []const u8,

        /// A sum of `value`s that ends the condition `before` begins.
        fn sum(before: []const u8, after: []const u8, want: []const u8) @This() {
            return .{
                .before = before,
                .lead = "a + ",
                .value = "a",
                .tail = "",
                .after = after,
                .most = limit - 1,
                .want = want,
            };
        }
        /// 1 or 0 below arithmetic, by a condition that is `deep` levels itself.
        fn when(comptime condition: []const u8, deep: usize, want: []const u8) @This() {
            return .{ .value = "CASE WHEN " ++ condition ++ " THEN 1 ELSE 0 END", .most = limit - deep, .want = want };
        }
    };
    for ([_]Shape{
        // A flat condition beside a comparison of an expression: neither side takes a level from the other.
        .sum(count ++ "a > 0 AND ", " > 0", "2"),
        .sum(count ++ "a > 9 OR ", " > 0", "2"),
        .sum(count ++ "a > 9 OR (a > 1 AND ", " > 0)", "1"),
        .{
            .before = count ++ "a > 0 AND starts_with(",
            .lead = "s || ",
            .value = "s",
            .tail = "",
            .after = ", 's')",
            .most = limit - 2,
            .want = "1",
        },
        // A CASE, or what is one: an AND or an OR in its condition takes no level.
        .when("a > 1 AND a > 2", 2, "62"),
        .when("a > 1 OR a > 2", 2, "63"),
        .{ .value = "nullif(a, 1)", .most = limit - 2, .want = "64" },
        .{ .value = "strlen(nullif(s, 's'))", .most = limit - 3, .want = "61" },
        // A CASE inside the condition of another.
        .when("starts_with(CASE WHEN a > 1 AND a > 2 THEN 's' ELSE 'b' END, 's')", 4, "58"),
        .when("starts_with(CASE WHEN a > 1 OR a > 2 THEN 's' ELSE 'b' END, 's')", 4, "59"),
        .when("starts_with(CAST(nullif(a, 1) AS VARCHAR), '2')", 5, "57"),
        .when("starts_with(nullif(s, 'y'), 's')", 4, "58"),
        // Three levels for each: the condition, the call, the call's argument.
        .{
            .lead = "CASE WHEN starts_with(",
            .value = "s",
            .tail = ", 's') THEN 's' ELSE 'b' END",
            .most = limit / 3,
            .want = "\"b\"",
        },
    }) |shape| for ([_]usize{ shape.most, shape.most + 1 }) |times| {
        var sql: std.ArrayList(u8) = .empty;
        try sql.appendSlice(a, shape.before);
        for (0..times) |_| try sql.appendSlice(a, shape.lead);
        try sql.appendSlice(a, shape.value);
        for (0..times) |_| try sql.appendSlice(a, shape.tail);
        try sql.appendSlice(a, shape.after);
        const text = try std.mem.replaceOwned(u8, a, sql.items, "{s}", dir);
        errdefer std.debug.print("{s}\n", .{text});
        if (times > shape.most) {
            try t.expectError(error.ExpressionTooDeep, runJsonl(a, text, 1));
        } else {
            const want = try std.fmt.allocPrint(a, "{{\"v\":{s}}}\n", .{shape.want});
            try t.expectEqualStrings(want, try runJsonl(a, text, 1));
        }
    };
}

test "engine types: uncorrelated scalar subqueries cover all lanes, cardinality, order, cuts, retries, and TPC-H shapes" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const Run = struct {
        fn mem(alloc: std.mem.Allocator, sql: []const u8, workers: usize, memory: ?usize, scan_all: bool) ![]u8 {
            var q: Query = undefined;
            try q.init(alloc, sql, .{ .workers = workers, .all_workers = true, .memory = memory, .scan_all = scan_all }, null, null);
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return try aw.toOwnedSlice();
        }
    };

    const main_schema: C.Schema = &.{
        .{ .name = "id", .meaning = C.Meaning.int64, .nullable = false },
        .{ .name = "flag", .meaning = .boolean, .nullable = true },
        .{ .name = "dbl", .meaning = C.Meaning.float64, .nullable = true },
        .{ .name = "txt", .meaning = .text, .nullable = true },
        .{ .name = "dt", .meaning = .date, .nullable = true },
        .{ .name = "dec", .meaning = .{ .decimal = .{ .precision = 10, .scale = 2 } }, .nullable = true },
    };
    const dec_vals = [_]i64{ 1000, 2000, 3000 };
    try writeParquetFile(a, tmp.dir, "sc_main.parquet", main_schema, .{
        .len = 3,
        .columns = &.{
            .{ .data = .{ .int = &.{ 10, 20, 30 } } },
            .{ .data = .{ .boolean = &.{ true, false, true } } },
            .{ .data = .{ .double = &.{ 1.5, 2.5, 3.5 } } },
            .{ .data = .{ .bytes = &.{ "alpha", "beta", "gamma" } } },
            .{ .data = .{ .int = &.{ 19000, 19001, 19002 } } },
            .{ .data = .{ .int = &dec_vals } },
        },
    });
    try writeParquetFile(a, tmp.dir, "sc_empty.parquet", main_schema, .{
        .len = 0,
        .columns = &.{
            .{ .data = .{ .int = &.{} } },
            .{ .data = .{ .boolean = &.{} } },
            .{ .data = .{ .double = &.{} } },
            .{ .data = .{ .bytes = &.{} } },
            .{ .data = .{ .int = &.{} } },
            .{ .data = .{ .int = &.{} } },
        },
    });
    try writeParquetFile(a, tmp.dir, "sc_one.parquet", &.{.{ .name = "k", .meaning = C.Meaning.int64 }}, .{
        .len = 1,
        .columns = &.{.{ .data = .{ .int = &.{2} } }},
    });
    // Two rows across two files so multi-worker scalar seal hits total > 1 across workers.
    try tmp.dir.createDir(futex_io, "sc_two", .default_dir);
    var two_dir = try tmp.dir.openDir(futex_io, "sc_two", .{});
    defer two_dir.close(futex_io);
    try writeParquetFile(a, two_dir, "p0.parquet", &.{.{ .name = "k", .meaning = C.Meaning.int64 }}, .{
        .len = 1,
        .columns = &.{.{ .data = .{ .int = &.{1} } }},
    });
    try writeParquetFile(a, two_dir, "p1.parquet", &.{.{ .name = "k", .meaning = C.Meaning.int64 }}, .{
        .len = 1,
        .columns = &.{.{ .data = .{ .int = &.{0} } }},
    });

    const main_p = try tmp.dir.realPathFileAlloc(futex_io, "sc_main.parquet", a);
    defer a.free(main_p);
    const empty_p = try tmp.dir.realPathFileAlloc(futex_io, "sc_empty.parquet", a);
    defer a.free(empty_p);
    const one_p = try tmp.dir.realPathFileAlloc(futex_io, "sc_one.parquet", a);
    defer a.free(one_p);
    const two_dir_p = try tmp.dir.realPathFileAlloc(futex_io, "sc_two", a);
    defer a.free(two_dir_p);

    // 1. All 5 lanes (bool, int, wide via sum(id), double, bytes) + date + mixed decimal scale, across workers 1/3/8.
    {
        const q = try std.fmt.allocPrint(a,
            \\SELECT
            \\  id,
            \\  (SELECT bool_and(flag) FROM '{s}') AS sb,
            \\  (SELECT max(id) FROM '{s}') AS si,
            \\  (SELECT sum(id) FROM '{s}') AS sw,
            \\  (SELECT max(dbl) FROM '{s}') AS sd,
            \\  (SELECT max(txt) FROM '{s}') AS st,
            \\  (SELECT max(dt) FROM '{s}') AS sdt
            \\FROM '{s}'
            \\WHERE dec >= (SELECT avg(dec) FROM '{s}')
            \\ORDER BY id
        , .{ main_p, main_p, main_p, main_p, main_p, main_p, main_p, main_p });
        defer a.free(q);
        const want = "{\"id\":20,\"sb\":false,\"si\":30,\"sw\":60,\"sd\":3.5,\"st\":\"gamma\",\"sdt\":19002}\n" ++
            "{\"id\":30,\"sb\":false,\"si\":30,\"sw\":60,\"sd\":3.5,\"st\":\"gamma\",\"sdt\":19002}\n";
        for ([_]usize{ 1, 3, 8 }) |w| {
            const got = try Run.mem(a, q, w, null, false);
            defer a.free(got);
            try t.expectEqualStrings(want, got);
        }
    }

    // 2. Zero rows yields typed NULL across all lanes; LIMIT 1 OFFSET 1 selects the single second row.
    {
        const q_null = try std.fmt.allocPrint(a,
            \\SELECT
            \\  (SELECT flag FROM '{s}') AS sb,
            \\  (SELECT id FROM '{s}') AS si,
            \\  (SELECT sum(id) FROM '{s}') AS sw,
            \\  (SELECT dbl FROM '{s}') AS sd,
            \\  (SELECT txt FROM '{s}') AS st
            \\FROM '{s}'
        , .{ empty_p, empty_p, empty_p, empty_p, empty_p, one_p });
        defer a.free(q_null);
        for ([_]usize{ 1, 3, 8 }) |w| {
            const got = try Run.mem(a, q_null, w, null, false);
            defer a.free(got);
            try t.expectEqualStrings("{\"sb\":null,\"si\":null,\"sw\":null,\"sd\":null,\"st\":null}\n", got);
        }

        const q_off = try std.fmt.allocPrint(a,
            \\SELECT (SELECT id FROM '{s}' ORDER BY id LIMIT 1 OFFSET 1) AS mid FROM '{s}'
        , .{ main_p, one_p });
        defer a.free(q_off);
        for ([_]usize{ 1, 3, 8 }) |w| {
            const got = try Run.mem(a, q_off, w, null, false);
            defer a.free(got);
            try t.expectEqualStrings("{\"mid\":20}\n", got);
        }
    }

    // 3. Cardinality (>1 row -> SubqueryRows) across workers, LIMIT 0, unused CASE arm, and error precedence.
    {
        const q_two = try std.fmt.allocPrint(a, "SELECT k FROM '{s}' WHERE k > (SELECT k FROM '{s}/*.parquet')", .{ one_p, two_dir_p });
        defer a.free(q_two);
        const q_lim0 = try std.fmt.allocPrint(a, "SELECT k, (SELECT k FROM '{s}/*.parquet') AS s FROM '{s}' LIMIT 0", .{ two_dir_p, one_p });
        defer a.free(q_lim0);
        const q_case = try std.fmt.allocPrint(a, "SELECT CASE WHEN false THEN (SELECT k FROM '{s}/*.parquet') ELSE 1 END AS v FROM '{s}'", .{ two_dir_p, one_p });
        defer a.free(q_case);
        const q_inner_err = try std.fmt.allocPrint(a, "SELECT (SELECT 10 // k FROM '{s}/*.parquet') AS v FROM '{s}'", .{ two_dir_p, one_p });
        defer a.free(q_inner_err);
        const q_outer_err = try std.fmt.allocPrint(a, "SELECT k FROM '{s}' WHERE 10 // (k - 2) = 1 AND k > (SELECT k FROM '{s}/*.parquet')", .{ one_p, two_dir_p });
        defer a.free(q_outer_err);
        const q_sib_sel_first = try std.fmt.allocPrint(a, "SELECT (SELECT k FROM '{s}/*.parquet') AS v FROM '{s}' WHERE k > (SELECT 10 // (k - 2) FROM '{s}')", .{ two_dir_p, one_p, one_p });
        defer a.free(q_sib_sel_first);
        for ([_]usize{ 1, 3, 8 }) |w| {
            try t.expectError(error.SubqueryRows, Run.mem(a, q_two, w, null, false));
            try t.expectError(error.SubqueryRows, Run.mem(a, q_lim0, w, null, false));
            try t.expectError(error.SubqueryRows, Run.mem(a, q_case, w, null, false));
            try t.expectError(error.DivisionByZero, Run.mem(a, q_inner_err, w, null, false));
            try t.expectError(error.SubqueryRows, Run.mem(a, q_outer_err, w, null, false));
            try t.expectError(error.SubqueryRows, Run.mem(a, q_sib_sel_first, w, null, false));
        }
    }

    // 4. Nested scalar, shared CTE (TPC-H Q15 shape), HAVING (TPC-H Q11 shape), JOIN ON residual, scalar_cmp cut.
    {
        const q_nested = try std.fmt.allocPrint(a,
            \\SELECT id FROM '{s}'
            \\WHERE id = (SELECT id FROM '{s}' WHERE id = (SELECT max(id) FROM '{s}'))
        , .{ main_p, main_p, main_p });
        defer a.free(q_nested);
        const q_cte = try std.fmt.allocPrint(a,
            \\WITH rev AS (SELECT txt, sum(id) AS total FROM '{s}' GROUP BY txt)
            \\SELECT rev.txt, rev.total FROM rev
            \\WHERE rev.total = (SELECT max(total) FROM rev)
        , .{main_p});
        defer a.free(q_cte);
        const q_having = try std.fmt.allocPrint(a,
            \\SELECT txt, sum(id) AS total FROM '{s}'
            \\GROUP BY txt
            \\HAVING sum(id) > (SELECT sum(id) * 0.4 FROM '{s}')
            \\ORDER BY txt
        , .{ main_p, main_p });
        defer a.free(q_having);
        const q_join_on = try std.fmt.allocPrint(a,
            \\SELECT a.id FROM '{s}' a JOIN '{s}' b ON a.id = b.id AND a.dbl > (SELECT avg(dbl) FROM '{s}')
            \\ORDER BY a.id
        , .{ main_p, main_p, main_p });
        defer a.free(q_join_on);
        const q_cut = try std.fmt.allocPrint(a,
            \\SELECT id FROM '{s}' WHERE id >= (SELECT max(id) FROM '{s}')
        , .{ main_p, main_p });
        defer a.free(q_cut);
        for ([_]usize{ 1, 3, 8 }) |w| {
            const g1 = try Run.mem(a, q_nested, w, null, false);
            defer a.free(g1);
            try t.expectEqualStrings("{\"id\":30}\n", g1);
            const g2 = try Run.mem(a, q_cte, w, null, false);
            defer a.free(g2);
            try t.expectEqualStrings("{\"txt\":\"gamma\",\"total\":30}\n", g2);
            const g3 = try Run.mem(a, q_having, w, null, false);
            defer a.free(g3);
            try t.expectEqualStrings("{\"txt\":\"gamma\",\"total\":30}\n", g3);
            const g4 = try Run.mem(a, q_join_on, w, null, false);
            defer a.free(g4);
            try t.expectEqualStrings("{\"id\":30}\n", g4);
            const g5 = try Run.mem(a, q_cut, w, null, false);
            defer a.free(g5);
            const g5_all = try Run.mem(a, q_cut, w, null, true);
            defer a.free(g5_all);
            try t.expectEqualStrings("{\"id\":30}\n", g5);
            try t.expectEqualStrings(g5, g5_all);
        }
    }

    // 5. Tight memory retry on a text scalar subquery: succeeds or refuses cleanly with budget.used == 0.
    {
        const q_txt = try std.fmt.allocPrint(a,
            \\SELECT id, (SELECT max(txt) FROM '{s}') AS s FROM '{s}' ORDER BY id
        , .{ main_p, main_p });
        defer a.free(q_txt);
        const ok = try Run.mem(a, q_txt, 3, 1 << 20, false);
        defer a.free(ok);
        try t.expectEqualStrings(
            "{\"id\":10,\"s\":\"gamma\"}\n{\"id\":20,\"s\":\"gamma\"}\n{\"id\":30,\"s\":\"gamma\"}\n",
            ok,
        );
        try t.expectError(error.ExceededMemoryBudget, Run.mem(a, q_txt, 3, 1024, false));
    }
}

test "engine types: scalar subqueries match DuckDB on census_topk and handle standalone/agg/firstFailure edge cases" {
    const t = std.testing;
    const a = t.allocator;
    const fixture = "ci/fixtures/parquet/census_topk.parquet";

    const Run = struct {
        fn mem(alloc: std.mem.Allocator, sql: []const u8, workers: usize) ![]u8 {
            var q: Query = undefined;
            try q.init(alloc, sql, .{ .workers = workers, .all_workers = true, .scan_all = false }, null, null);
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return try aw.toOwnedSlice();
        }
    };

    const Case = struct { sql: []const u8, want: []const u8 };
    const cases = [_]Case{
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE (SELECT max(t) FROM '{s}') > 5", .want = "{\"n\":8000}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE (SELECT max(t) FROM '{s}') < 0", .want = "{\"n\":0}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE (SELECT max(t) FROM '{s}') = 1", .want = "{\"n\":0}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE (SELECT max(t) FROM '{s}' WHERE t < 0) IS NULL", .want = "{\"n\":8000}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE (SELECT max(t) FROM '{s}') IS NOT NULL", .want = "{\"n\":8000}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE (SELECT max(s) FROM '{s}') = 'z_none'", .want = "{\"n\":0}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE (SELECT max(s) FROM '{s}') = (SELECT max(s) FROM '{s}')", .want = "{\"n\":8000}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE t > 5 AND (SELECT max(t) FROM '{s}') IN (1, 2, 3)", .want = "{\"n\":0}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE t = (SELECT min(t) FROM '{s}') OR (SELECT max(t) FROM '{s}') < 0", .want = "{\"n\":1}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE t = (SELECT min(t) FROM '{s}') OR (SELECT max(t) FROM '{s}' WHERE t < 0) IS NULL", .want = "{\"n\":8000}\n" },
        .{ .sql = "SELECT t % 3 AS m, max((SELECT min(u) FROM '{s}')) AS x FROM '{s}' GROUP BY t % 3 ORDER BY m", .want = "{\"m\":0,\"x\":49758785}\n{\"m\":1,\"x\":49758785}\n{\"m\":2,\"x\":49758785}\n" },
        .{ .sql = "SELECT t % 3 AS m, sum(u + (SELECT max(t) FROM '{s}')) AS x FROM '{s}' GROUP BY t % 3 ORDER BY m", .want = "{\"m\":0,\"x\":1379801744218104}\n{\"m\":1,\"x\":1332306224642348}\n{\"m\":2,\"x\":1304353506467215}\n" },
        .{ .sql = "SELECT count(*) FILTER (WHERE t > (SELECT avg(t) FROM '{s}')) AS n FROM '{s}'", .want = "{\"n\":3174}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE (SELECT max(t) FROM '{s}') > t", .want = "{\"n\":7997}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE t > (SELECT max(t) FROM '{s}' WHERE t < 0)", .want = "{\"n\":0}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE t BETWEEN (SELECT min(t) FROM '{s}') AND (SELECT avg(t) FROM '{s}')", .want = "{\"n\":4826}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE t IN ((SELECT min(t) FROM '{s}'), (SELECT max(t) FROM '{s}'))", .want = "{\"n\":4}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE t = (SELECT min(t) FROM '{s}') OR t = (SELECT max(t) FROM '{s}')", .want = "{\"n\":4}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE NOT (t > (SELECT min(t) FROM '{s}'))", .want = "{\"n\":1}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' WHERE s = (SELECT min(s) FROM '{s}')", .want = "{\"n\":1}\n" },
        .{ .sql = "SELECT t, (SELECT max(u) FROM '{s}') - u AS d FROM '{s}' ORDER BY t LIMIT 2", .want = "{\"t\":28533,\"d\":781969854984}\n{\"t\":40711,\"d\":139866967530}\n" },
        .{ .sql = "SELECT t FROM '{s}' ORDER BY t - (SELECT max(t) FROM '{s}') LIMIT 2", .want = "{\"t\":28533}\n{\"t\":40711}\n" },
        .{ .sql = "SELECT t % 3 AS m, sum(u) + (SELECT count(*) FROM '{s}') AS x FROM '{s}' GROUP BY t % 3 ORDER BY m", .want = "{\"m\":0,\"x\":1374409744196448}\n{\"m\":1,\"x\":1326980224621055}\n{\"m\":2,\"x\":1299071506446164}\n" },
        .{ .sql = "SELECT count(*) AS n FROM (SELECT t, (SELECT max(t) FROM '{s}') AS m FROM '{s}') WHERE t = m", .want = "{\"n\":3}\n" },
        .{ .sql = "WITH x AS (SELECT max(t) AS m FROM '{s}') SELECT count(*) AS n FROM '{s}' WHERE t = (SELECT m FROM x)", .want = "{\"n\":3}\n" },
        .{ .sql = "SELECT coalesce((SELECT max(t) FROM '{s}' WHERE t < 0), 7) AS c FROM '{s}' LIMIT 1", .want = "{\"c\":7}\n" },
        .{ .sql = "SELECT (SELECT max(t) FROM '{s}' WHERE t < 0) AS c FROM '{s}' LIMIT 1", .want = "{\"c\":null}\n" },
        .{ .sql = "SELECT (SELECT s FROM '{s}' ORDER BY s LIMIT 1) || '!' AS c FROM '{s}' LIMIT 1", .want = "{\"c\":\"key-000000049758785!\"}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' a JOIN '{s}' b ON a.t = b.t + (SELECT count(*) FROM '{s}') - 8000", .want = "{\"n\":8152}\n" },
        .{ .sql = "SELECT count(*) AS n FROM '{s}' a LEFT JOIN '{s}' b ON a.t = b.t AND b.u > (SELECT avg(u) FROM '{s}') WHERE b.t IS NULL", .want = "{\"n\":3964}\n" },
        .{ .sql = "SELECT (SELECT max(t) FROM '{s}') AS a, (SELECT max(t) FROM '{s}') AS b FROM '{s}' LIMIT 1", .want = "{\"a\":2000000011,\"b\":2000000011}\n" },
        .{ .sql = "SELECT t % 3 AS m, count(*) AS n FROM '{s}' GROUP BY t % 3 HAVING count(*) > (SELECT count(*) / 3 FROM '{s}') ORDER BY m", .want = "{\"m\":0,\"n\":2696}\n" },
        .{ .sql = "SELECT (SELECT t FROM '{s}' ORDER BY t LIMIT 1 OFFSET 1) AS second_t FROM '{s}' LIMIT 1", .want = "{\"second_t\":40711}\n" },
        .{ .sql = "SELECT (SELECT t FROM '{s}' LIMIT 1 OFFSET 99999) AS c FROM '{s}' LIMIT 1", .want = "{\"c\":null}\n" },
        .{ .sql = "SELECT t, (SELECT t FROM '{s}' ORDER BY t LIMIT 1 OFFSET 1) AS ok FROM '{s}' LIMIT 0", .want = "" },
    };

    for (cases) |case| {
        const sql = try std.mem.replaceOwned(u8, a, case.sql, "{s}", fixture);
        defer a.free(sql);
        for ([_]usize{ 1, 8 }) |w| {
            errdefer std.debug.print("failed ({d}w): {s}\n", .{ w, sql });
            const got = try Run.mem(a, sql, w);
            defer a.free(got);
            try t.expectEqualStrings(case.want, got);
        }
    }

    const err_cases = [_][]const u8{
        "SELECT CASE WHEN t < 0 THEN (SELECT t FROM '{s}') ELSE 1 END AS c FROM '{s}' LIMIT 1",
        "SELECT t, (SELECT t FROM '{s}' LIMIT 2 OFFSET 1) AS unused FROM '{s}' LIMIT 0",
    };
    for (err_cases) |tmpl| {
        const sql = try std.mem.replaceOwned(u8, a, tmpl, "{s}", fixture);
        defer a.free(sql);
        for ([_]usize{ 1, 8 }) |w| {
            try t.expectError(error.SubqueryRows, Run.mem(a, sql, w));
        }
    }

    // Direct unit check for Programs.firstFailure / firstFailureWith (Crash #3).
    {
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        const aa = arena.allocator();
        const parse = lp.arena_create(16 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        const cat = struct {
            fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
                return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                    .{ .name = "i", .meaning = C.Meaning.int64, .nullable = false },
                } };
            }
        };
        var p_val: Programs = .{ .arena = aa, .parse = parse };
        const b_val = try bind.bind(aa, &p_val, .{ .describe = cat.describe }, "SELECT 10 // (i - (SELECT max(i) FROM u)) AS q FROM t", .{});
        const pid_val = b_val.relations[b_val.root.index()].does.rows.project.?[0];

        var p_cond: Programs = .{ .arena = aa, .parse = parse };
        const b_cond = try bind.bind(aa, &p_cond, .{ .describe = cat.describe }, "SELECT i FROM t WHERE 10 // (i - (SELECT max(i) FROM u)) > 0", .{});
        var pid_cond: ?C.ProgramId = null;
        for (b_cond.relations) |rel| if (rel.does == .rows) if (rel.does.rows.filter) |fid| {
            pid_cond = fid;
            break;
        };

        const vals = [_]i64{ 1, 5, 3 };
        const tile: C.Tile = .{ .len = vals.len, .columns = &.{.{ .data = .{ .int = &vals } }} };
        const scratch: C.Lease = .{ .allocator = aa, .bytes = 1 << 20 };

        for ([_]struct { *const Programs, C.ProgramId }{
            .{ &p_val, pid_val },
            .{ &p_cond, pid_cond.? },
        }) |pair| {
            const prog, const pid = pair;
            try t.expectError(error.ScalarNotReady, prog.firstFailure(pid, tile, scratch));
            const fail = (try prog.firstFailureWith(&.{.{ .int = 5 }}, pid, tile, scratch)).?;
            try t.expectEqual(@as(usize, 1), fail.row);
            try t.expectEqual(error.DivisionByZero, fail.err);
            try t.expectEqual(@as(?Programs.Failure, null), try prog.firstFailureWith(&.{.{ .int = 9 }}, pid, tile, scratch));
        }
    }
}

test "engine types: scalar subquery cut skips row groups and tiles identically to literal" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const rg_rows: usize = 24_576;
    const num_rgs: usize = 4;
    const total_rows: usize = rg_rows * num_rgs;
    const a_schema: C.Schema = &.{
        .{ .name = "d", .meaning = .date, .nullable = false },
        .{ .name = "v", .meaning = C.Meaning.int64, .nullable = false },
    };
    {
        const ps = try parquet_out.ParquetSink.init(a, a_schema, null);
        defer ps.deinit();
        ps.options.cuts.rows = rg_rows;
        const s = ps.sink();
        const ds = try a.alloc(i64, rg_rows);
        defer a.free(ds);
        const vs = try a.alloc(i64, rg_rows);
        defer a.free(vs);
        for (0..num_rgs) |rg| {
            for (0..rg_rows) |i| {
                const row: i64 = @intCast(rg * rg_rows + i);
                ds[i] = 18267 - @divFloor(@as(i64, @intCast(total_rows - 1)) - row, 8);
                vs[i] = row;
            }
            try s.write(s.ctx, .{ .tile = .{ .len = rg_rows, .columns = &.{
                .{ .data = .{ .int = ds } },
                .{ .data = .{ .int = vs } },
            } } });
        }
        try s.commit(s.ctx);
        try t.expectEqual(@as(usize, 4), ps.tile_rgs_encoded);
        var file = try tmp.dir.createFile(futex_io, "a.parquet", .{ .truncate = true });
        defer file.close(futex_io);
        try file.writeStreamingAll(futex_io, ps.committed);
    }
    try writeParquetFile(a, tmp.dir, "b.parquet", &.{
        .{ .name = "d", .meaning = .date, .nullable = false },
        .{ .name = "v", .meaning = C.Meaning.int64, .nullable = false },
    }, .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &.{ 10000, 18262 } } },
            .{ .data = .{ .int = &.{ 0, 98262 } } },
        },
    });

    const a_path = try tmp.dir.realPathFileAlloc(futex_io, "a.parquet", a);
    defer a.free(a_path);
    const b_path = try tmp.dir.realPathFileAlloc(futex_io, "b.parquet", a);
    defer a.free(b_path);

    const Counter = struct {
        offers: usize = 0,
        passed: usize = 0,
        rows_handed: usize = 0,
    };
    const CountingOpen = struct {
        inner: C.Reader,
        vtable: C.Reader.VTable,
        counter: *Counter,

        fn open(
            ctx: ?*anyopaque,
            lease: C.Lease,
            source: C.Source,
            plan: C.ReadPlan,
            workers: usize,
            cuts: []const C.Cut,
            evaluator: C.Evaluator,
            lent: C.Lent,
        ) !C.Reader {
            const inner = try read.open(null, lease, source, plan, workers, cuts, evaluator, lent);
            if (!std.mem.endsWith(u8, source.name, "a.parquet")) return inner;
            const r = try t.allocator.create(@This());
            errdefer t.allocator.destroy(r);
            r.* = .{
                .inner = inner,
                .counter = @ptrCast(@alignCast(ctx.?)),
                .vtable = .{
                    .segment = segment,
                    .nextTile = nextTile,
                    .close = close,
                    .deinit = deinit,
                    .rest = if (inner.vtable.rest == null) null else rest,
                },
            };
            return .{ .ctx = r, .vtable = &r.vtable, .promising = inner.promising };
        }

        fn get(ctx: *anyopaque) *@This() {
            return @ptrCast(@alignCast(ctx));
        }
        fn segment(ctx: *anyopaque, worker: usize, n: usize) !bool {
            return get(ctx).inner.segment(worker, n);
        }
        fn nextTile(ctx: *anyopaque, worker: usize, feedback: C.Feedback) !?C.Next {
            const r = get(ctx);
            const next = try r.inner.nextTile(worker, feedback) orelse return null;
            switch (next) {
                .offer => |offer| {
                    r.counter.offers += 1;
                    switch (offer) {
                        .tile => |tile| {
                            const n: usize = if (tile.keep.len > 0) blk: {
                                var count: usize = 0;
                                for (tile.keep) |w| count += @popCount(w);
                                break :blk count;
                            } else tile.len;
                            r.counter.rows_handed += n;
                        },
                        .frame => |f| r.counter.rows_handed += @intCast(f.rows),
                    }
                },
                .passed => r.counter.passed += 1,
                .values => {},
                .counted => |counted| {
                    r.counter.offers += 1;
                    r.counter.rows_handed += @intCast(counted.rows);
                },
            }
            return next;
        }
        fn rest(ctx: *anyopaque, n: usize) C.Rest {
            const inner = get(ctx).inner;
            return inner.vtable.rest.?(inner.ctx, n);
        }
        fn close(ctx: *anyopaque) void {
            get(ctx).inner.close();
        }
        fn deinit(ctx: *anyopaque) void {
            const r = get(ctx);
            r.inner.deinit();
            t.allocator.destroy(r);
        }
    };

    const RunCount = struct {
        fn run(alloc: std.mem.Allocator, sql: []const u8, workers: usize, scan_all: bool) !struct { out: []u8, c: Counter } {
            var q: Query = undefined;
            try q.init(alloc, sql, .{ .workers = workers, .all_workers = true, .scan_all = scan_all }, null, null);
            defer q.deinit();
            var counter: Counter = .{};
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
            var state: C.Run = .{ .plan = &q.plan };
            const host: drive.Host = .{
                .allocator = alloc,
                .held = q.keeps(),
                .open = CountingOpen.open,
                .transport = &counter,
                .start = work.start,
            };
            try drive.run(host, &state, sink.sink());
            return .{ .out = try aw.toOwnedSlice(), .c = counter };
        }
    };

    const pairs = [_][2][]const u8{
        .{
            try std.fmt.allocPrint(a, "SELECT count(*) AS n, sum(v) AS s FROM '{s}' WHERE d >= DATE '2020-01-01'", .{a_path}),
            try std.fmt.allocPrint(a, "SELECT count(*) AS n, sum(v) AS s FROM '{s}' WHERE d >= (SELECT max(d) FROM '{s}')", .{ a_path, b_path }),
        },
        .{
            try std.fmt.allocPrint(a, "SELECT count(*) AS n, sum(v) AS s FROM '{s}' WHERE v >= 98256", .{a_path}),
            try std.fmt.allocPrint(a, "SELECT count(*) AS n, sum(v) AS s FROM '{s}' WHERE v >= (SELECT max(v) - 6 FROM '{s}')", .{ a_path, b_path }),
        },
    };
    defer for (pairs) |p| {
        a.free(p[0]);
        a.free(p[1]);
    };

    const want = "{\"n\":48,\"s\":4717416}\n";
    for (pairs) |p| {
        const lit = try RunCount.run(a, p[0], 1, false);
        defer a.free(lit.out);
        const sub = try RunCount.run(a, p[1], 1, false);
        defer a.free(sub.out);
        const full = try RunCount.run(a, p[1], 1, true);
        defer a.free(full.out);
        const sub8 = try RunCount.run(a, p[1], 8, false);
        defer a.free(sub8.out);

        try t.expectEqualStrings(want, lit.out);
        try t.expectEqualStrings(want, sub.out);
        try t.expectEqualStrings(want, full.out);
        try t.expectEqualStrings(want, sub8.out);
        try t.expectEqual(lit.c.rows_handed, sub.c.rows_handed);
        try t.expectEqual(lit.c.offers, sub.c.offers);
        try t.expectEqual(lit.c.passed, sub.c.passed);
        try t.expect(sub.c.passed >= 1);
        // Under --scan-all all rows are looked at, but only those that pass are handed on. So both compare with the table.
        try t.expect(sub.c.rows_handed < total_rows / 4);
        try t.expect(full.c.offers + full.c.passed > sub.c.offers + sub.c.passed);
    }
}

test "engine types: scalar subquery shares memory budget and releases inner memory before outer opens" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const total_rows: usize = 40_000;
    const rg_rows: usize = 10_000;
    const tbl_schema: C.Schema = &.{
        .{ .name = "k", .meaning = .text, .nullable = false },
        .{ .name = "v", .meaning = C.Meaning.int64, .nullable = false },
    };
    const writeTable = struct {
        fn write(alloc: std.mem.Allocator, dir: std.Io.Dir, name: []const u8) ![:0]u8 {
            const ps = try parquet_out.ParquetSink.init(alloc, tbl_schema, null);
            defer ps.deinit();
            ps.options.cuts.rows = rg_rows;
            const s = ps.sink();
            const ks = try alloc.alloc(C.Text, rg_rows);
            defer alloc.free(ks);
            const bufs = try alloc.alloc([32]u8, rg_rows);
            defer alloc.free(bufs);
            const vs = try alloc.alloc(i64, rg_rows);
            defer alloc.free(vs);
            var off: usize = 0;
            while (off < total_rows) : (off += rg_rows) {
                for (0..rg_rows) |i| {
                    const row = off + i;
                    ks[i] = try std.fmt.bufPrint(&bufs[i], "key-shared-{d:0>21}", .{row});
                    vs[i] = @intCast(row + 1);
                }
                try s.write(s.ctx, .{ .tile = .{ .len = rg_rows, .columns = &.{
                    .{ .data = .{ .bytes = ks } },
                    .{ .data = .{ .int = vs } },
                } } });
            }
            try s.commit(s.ctx);
            var file = try dir.createFile(futex_io, name, .{ .truncate = true });
            defer file.close(futex_io);
            try file.writeStreamingAll(futex_io, ps.committed);
            return try dir.realPathFileAlloc(futex_io, name, alloc);
        }
    }.write;

    const inner_p = try writeTable(a, tmp.dir, "inner.parquet");
    defer a.free(inner_p);
    const outer_p = try writeTable(a, tmp.dir, "outer.parquet");
    defer a.free(outer_p);

    const measurePeak = struct {
        fn run(alloc: std.mem.Allocator, sql: []const u8) !struct { peak: usize, out: []u8 } {
            var q: Query = undefined;
            try q.init(alloc, sql, .{ .workers = 1, .memory = 1 << 30 }, null, null);
            defer q.deinit();
            var attempts = [_]C.Attempt{q.plan.attempts[q.plan.attempts.len - 1]};
            attempts[0].edges = &.{};
            attempts[0].budget.peak = std.math.maxInt(usize);
            const plan: C.Plan = .{ .bound = q.plan.bound, .attempts = &attempts };
            var state: C.Run = .{ .plan = &plan };
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
            const host: drive.Host = .{
                .allocator = alloc,
                .held = q.keeps(),
                .open = read.open,
                .start = work.start,
            };
            try drive.run(host, &state, sink.sink());
            return .{ .peak = state.peak, .out = try aw.toOwnedSlice() };
        }
    }.run;

    const runWithLimit = struct {
        fn run(alloc: std.mem.Allocator, sql: []const u8, workers: usize, limit: usize) ![]u8 {
            var q: Query = undefined;
            try q.init(alloc, sql, .{ .workers = workers, .all_workers = true, .memory = limit }, null, null);
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return try aw.toOwnedSlice();
        }
    }.run;

    const q_inner = try std.fmt.allocPrint(a, "SELECT max(s) AS m FROM (SELECT k, sum(v) AS s FROM '{s}' GROUP BY k)", .{inner_p});
    defer a.free(q_inner);
    const q_sub = try std.fmt.allocPrint(
        a,
        "SELECT count(*) AS n FROM (SELECT k, sum(v) AS s FROM '{s}' GROUP BY k HAVING sum(v) >= (SELECT max(s) FROM (SELECT k, sum(v) AS s FROM '{s}' GROUP BY k)))",
        .{ outer_p, inner_p },
    );
    defer a.free(q_sub);
    const q_join = try std.fmt.allocPrint(
        a,
        "SELECT count(*) AS n FROM (SELECT k, sum(v) AS s FROM '{s}' GROUP BY k) o JOIN (SELECT k, sum(v) AS s FROM '{s}' GROUP BY k) i ON o.k = i.k",
        .{ outer_p, inner_p },
    );
    defer a.free(q_join);

    const inner_m = try measurePeak(a, q_inner);
    defer a.free(inner_m.out);
    const sub_m = try measurePeak(a, q_sub);
    defer a.free(sub_m.out);
    const join_m = try measurePeak(a, q_join);
    defer a.free(join_m.out);

    try t.expectEqualStrings("{\"n\":1}\n", sub_m.out);
    try t.expect(sub_m.peak + (512 << 10) < join_m.peak);

    const tight = sub_m.peak + (256 << 10);
    for ([_]usize{ 1, 4 }) |w| {
        const got = try runWithLimit(a, q_sub, w, tight);
        defer a.free(got);
        try t.expectEqualStrings(sub_m.out, got);
    }
    try t.expectError(error.ExceededMemoryBudget, runWithLimit(a, q_join, 1, tight));
    try t.expectError(error.ExceededMemoryBudget, runWithLimit(a, q_sub, 1, inner_m.peak / 2));
}

test "engine types: SUM error ordering is independent of memory limit and worker count (row then expression order)" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const n: usize = 5000;
    const as = try a.alloc(i64, n);
    defer a.free(as);
    const bs = try a.alloc(i64, n);
    defer a.free(bs);
    @memset(as, 1);
    @memset(bs, 1);
    as[64] = -128; // ABS(-128) overflows TINYINT at row 64
    bs[4097] = 0; // 1 // 0 divides by zero at row 4097

    const fields = [_]C.Field{
        .{ .name = "a", .meaning = C.Meaning.int8 },
        .{ .name = "b", .meaning = C.Meaning.int32 },
    };
    try writeParquetFile(a, tmp.dir, "sum_order.parquet", &fields, .{
        .len = n,
        .columns = &.{ .{ .data = .{ .int = as } }, .{ .data = .{ .int = bs } } },
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "sum_order.parquet", a);
    defer a.free(path);

    const runWithMem = struct {
        fn go(alloc: std.mem.Allocator, sql: []const u8, mem: usize, workers: usize) !void {
            var q: Query = undefined;
            try q.init(alloc, sql, .{ .workers = workers, .all_workers = true, .memory = mem }, null, null);
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            defer aw.deinit();
            var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
        }
    }.go;

    const sql_multi_arg = try std.fmt.allocPrint(a, "SELECT sum(atan2(1 // b, abs(a))) AS r FROM '{s}'", .{path});
    defer a.free(sql_multi_arg);
    const sql_multi_tot = try std.fmt.allocPrint(a, "SELECT sum(1 // b) AS x, sum(abs(a)) AS y FROM '{s}'", .{path});
    defer a.free(sql_multi_tot);
    const sql_windows = try std.fmt.allocPrint(a, "SELECT sum(1 // b) OVER () AS x, sum(abs(a)) OVER () AS y FROM '{s}'", .{path});
    defer a.free(sql_windows);

    for ([_]usize{ 256 * 1024, 8 * 1024 * 1024 }) |mem| {
        for ([_]usize{ 1, 8 }) |workers| {
            try t.expectError(error.IntegerOverflowAbs, runWithMem(a, sql_multi_arg, mem, workers));
            try t.expectError(error.IntegerOverflowAbs, runWithMem(a, sql_multi_tot, mem, workers));
            // A window keeps all rows, so it needs more.
            try t.expectError(error.IntegerOverflowAbs, runWithMem(a, sql_windows, mem + (4 << 20), workers));
        }
    }

    // Same-row tie at row 64: left-to-right expression order picks `1 // b` (DivisionByZero) before `abs(a)`.
    bs[64] = 0;
    try writeParquetFile(a, tmp.dir, "sum_tie.parquet", &fields, .{
        .len = n,
        .columns = &.{ .{ .data = .{ .int = as } }, .{ .data = .{ .int = bs } } },
    });
    const tie_path = try tmp.dir.realPathFileAlloc(futex_io, "sum_tie.parquet", a);
    defer a.free(tie_path);
    const sql_tie_arg = try std.fmt.allocPrint(a, "SELECT sum(atan2(1 // b, abs(a))) AS r FROM '{s}'", .{tie_path});
    defer a.free(sql_tie_arg);
    const sql_tie_tot = try std.fmt.allocPrint(a, "SELECT sum(1 // b) AS x, sum(abs(a)) AS y FROM '{s}'", .{tie_path});
    defer a.free(sql_tie_tot);
    try t.expectError(error.DivisionByZero, runWithMem(a, sql_tie_arg, 8 * 1024 * 1024, 1));
    try t.expectError(error.DivisionByZero, runWithMem(a, sql_tie_tot, 8 * 1024 * 1024, 1));
    const sql_tie_windows = try std.fmt.allocPrint(a, "SELECT sum(1 // b) OVER () AS x, sum(abs(a)) OVER () AS y FROM '{s}'", .{tie_path});
    defer a.free(sql_tie_windows);
    try t.expectError(error.DivisionByZero, runWithMem(a, sql_tie_windows, 8 * 1024 * 1024, 1));
}

test "engine types: hoisted window expressions keep parity and error order" {
    const t = std.testing;
    const distance = @import("meaning/distance.zig");
    const Float = @import("../core/float_list.zig").Float;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const runQuery = struct {
        fn go(alloc: std.mem.Allocator, sql: []const u8, workers: usize, scan_all: bool) ![]u8 {
            return runJsonlWith(alloc, sql, .{ .workers = workers, .all_workers = true, .scan_all = scan_all });
        }
    }.go;

    // 1. Error & GROUP BY guards: unordered ORDER BY, RANGE .to overflow, Sends.plan tie & earlier row, post-QUALIFY.
    const ids = [_]i64{ 0, 1 };
    const ps = [_]i64{ 1, 1 };
    const bs_ok = [_]i64{ 1, 0 };
    const as_tie = [_]i64{ -128, 1 };
    const xs = [_]i64{ 10, 20 };
    const w_hi = [_]i64{ std.math.maxInt(i64) - 5, 1 };
    const w_one = [_]i64{ 1, 0 };
    const ds = [_]f64{ 1.24, 2.76 };
    const gfields = [_]C.Field{
        .{ .name = "id", .meaning = .int64 },
        .{ .name = "p", .meaning = .int64 },
        .{ .name = "b", .meaning = .int64 },
        .{ .name = "a", .meaning = .int8 },
        .{ .name = "x", .meaning = .int64 },
        .{ .name = "hi", .meaning = .int64 },
        .{ .name = "one", .meaning = .int64 },
        .{ .name = "d", .meaning = .float64 },
        .{ .name = "wide", .meaning = .text },
    };
    const wides_ok = [_]C.Text{ "alpha", "" };
    const wides_tie = [_]C.Text{ "", "alpha" };
    try writeParquetFile(a, tmp.dir, "win_guards.parquet", &gfields, .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &ids } },
            .{ .data = .{ .int = &ps } },
            .{ .data = .{ .int = &bs_ok } },
            .{ .data = .{ .int = &as_tie } },
            .{ .data = .{ .int = &xs } },
            .{ .data = .{ .int = &w_hi } },
            .{ .data = .{ .int = &w_one } },
            .{ .data = .{ .double = &ds } },
            .{ .data = .{ .bytes = &wides_ok } },
        },
    });
    const gpath = try tmp.dir.realPathFileAlloc(futex_io, "win_guards.parquet", a);

    // Unordered whole-partition ORDER BY must not be evaluated or hoisted into SELECT.
    const sql_unord = try std.fmt.allocPrint(
        a,
        "SELECT id, CASE WHEN id = 0 THEN 1 // strlen(wide) ELSE 0 END AS v, " ++
            "sum(x) OVER (PARTITION BY p ORDER BY 1 // strlen(wide) " ++
            "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS s " ++
            "FROM '{s}' ORDER BY id",
        .{gpath},
    );
    try t.expectEqualStrings(
        "{\"id\":0,\"v\":0,\"s\":30}\n{\"id\":1,\"v\":0,\"s\":30}\n",
        try runQuery(a, sql_unord, 1, false),
    );

    // Same-row tie: earlier fallible PARTITION BY (abs(a)) blocks later hoistable ORDER BY (1 // strlen(wide)).
    const ps_tie = [_]i64{ 0, 1 };
    const as_row1 = [_]i64{ -128, -128 };
    try writeParquetFile(a, tmp.dir, "win_tie.parquet", &gfields, .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &ids } },
            .{ .data = .{ .int = &ps_tie } },
            .{ .data = .{ .int = &bs_ok } },
            .{ .data = .{ .int = &as_row1 } },
            .{ .data = .{ .int = &xs } },
            .{ .data = .{ .int = &w_hi } },
            .{ .data = .{ .int = &w_one } },
            .{ .data = .{ .double = &ds } },
            .{ .data = .{ .bytes = &wides_tie } },
        },
    });
    const tpath = try tmp.dir.realPathFileAlloc(futex_io, "win_tie.parquet", a);
    // RANGE offset overflow keeps WindowRangeOverflow before a sibling call's hoisted DivisionByZero.
    const sql_range = try std.fmt.allocPrint(
        a,
        "SELECT 1 // strlen(wide) AS z, " ++
            "sum(x) OVER (ORDER BY hi + strlen(wide) RANGE BETWEEN CURRENT ROW AND 10 FOLLOWING) AS w, " ++
            "sum(1 // strlen(wide)) OVER (ORDER BY hi + strlen(wide)) AS s FROM '{s}'",
        .{tpath},
    );
    try t.expectError(error.WindowRangeOverflow, runQuery(a, sql_range, 1, false));
    const sql_tie = try std.fmt.allocPrint(
        a,
        "SELECT 1 // strlen(wide) AS v, " ++
            "row_number() OVER (PARTITION BY abs(a) ORDER BY 1 // strlen(wide)) AS r FROM '{s}'",
        .{tpath},
    );
    try t.expectError(error.IntegerOverflowAbs, runQuery(a, sql_tie, 1, false));

    // Earlier row wins: row 0 fails ORDER BY (abs(a)) while row 1 fails PARTITION BY (1 // strlen(wide)).
    const sql_early = try std.fmt.allocPrint(
        a,
        "SELECT 1 // strlen(wide) AS v, " ++
            "row_number() OVER (PARTITION BY 1 // strlen(wide) ORDER BY abs(a)) AS r FROM '{s}'",
        .{gpath},
    );
    try t.expectError(error.IntegerOverflowAbs, runQuery(a, sql_early, 1, false));

    // Post-QUALIFY expression is not evaluated on dropped rows (DESC picks row 0 with b = 1, dropping row 1 with b = 0).
    const sql_post_q = try std.fmt.allocPrint(
        a,
        "SELECT id, 1 // b AS q, strlen(wide) AS n FROM '{s}' QUALIFY row_number() OVER (ORDER BY strlen(wide) DESC, id) <= 1",
        .{gpath},
    );
    try t.expectEqualStrings("{\"id\":0,\"q\":1,\"n\":5}\n", try runQuery(a, sql_post_q, 1, false));

    // End-to-end answers for literal ORDER BY and GROUP BY from_agg mixing a wide input.
    const sql_lit = try std.fmt.allocPrint(
        a,
        "SELECT id, round(d, 1) AS r, row_number() OVER (ORDER BY 1, id) AS rn FROM '{s}' ORDER BY id",
        .{gpath},
    );
    try t.expectEqualStrings("{\"id\":0,\"r\":1.2,\"rn\":1}\n{\"id\":1,\"r\":2.8,\"rn\":2}\n", try runQuery(a, sql_lit, 1, false));
    const sql_agg = try std.fmt.allocPrint(
        a,
        "SELECT p, round(strlen(min(wide)) + sum(x), -1) AS r, " ++
            "row_number() OVER (ORDER BY strlen(min(wide)) + sum(x)) AS rn FROM '{s}' GROUP BY p",
        .{gpath},
    );
    try t.expectEqualStrings("{\"p\":1,\"r\":30,\"rn\":1}\n", try runQuery(a, sql_agg, 1, false));

    // 2. Inline QUALIFY vs precomputed subquery parity on f16/f32/f64 lists with ties, NULL list, NaN, and -0.0/+0.0.
    inline for ([_]Float{ .f16, .f32, .f64 }) |elem| {
        const lfields = [_]C.Field{
            .{ .name = "id", .meaning = .int64 },
            .{ .name = "v", .meaning = .{ .float_list = elem }, .nullable = true },
        };
        const lids = [_]i64{ 0, 1, 2, 3, 4 };
        const vecs = [_]C.Text{
            try distance.parseLiteral(a, "[1, 0]", elem),
            try distance.parseLiteral(a, "[1, -0.0]", elem), // tie with row 0
            try distance.parseLiteral(a, "[0, 1]", elem),
            try distance.parseLiteral(a, "[nan, 0]", elem), // NaN distance
            "", // NULL via valid bitmap
        };
        const valid = [_]u64{0b01111};
        const fname = try std.fmt.allocPrint(a, "win_vec_{s}.parquet", .{@tagName(elem)});
        try writeParquetFile(a, tmp.dir, fname, &lfields, .{
            .len = 5,
            .columns = &.{
                .{ .data = .{ .int = &lids } },
                .{ .data = .{ .bytes = &vecs }, .valid = &valid },
            },
        });
        const vpath = try tmp.dir.realPathFileAlloc(futex_io, fname, a);
        const sql_inline = try std.fmt.allocPrint(
            a,
            "SELECT q.id AS qid, d.id AS did, cosine_distance(q.v, d.v) AS dist " ++
                "FROM '{s}' q CROSS JOIN '{s}' d " ++
                "QUALIFY row_number() OVER (PARTITION BY q.id ORDER BY cosine_distance(q.v, d.v), d.id) <= 3 " ++
                "ORDER BY qid, dist, did",
            .{ vpath, vpath },
        );
        const sql_sub = try std.fmt.allocPrint(
            a,
            "SELECT qid, did, dist FROM (" ++
                "SELECT q.id AS qid, d.id AS did, cosine_distance(q.v, d.v) AS dist FROM '{s}' q CROSS JOIN '{s}' d" ++
                ") s QUALIFY row_number() OVER (PARTITION BY qid ORDER BY dist, did) <= 3 ORDER BY qid, dist, did",
            .{ vpath, vpath },
        );
        const want = try runQuery(a, sql_sub, 1, false);
        for ([_]usize{ 1, 8 }) |workers| for ([_]bool{ false, true }) |scan_all| {
            try t.expectEqualStrings(want, try runQuery(a, sql_inline, workers, scan_all));
        };
    }

    // 3. FLOAT arithmetic shared with a window stays refused in CASE comparison, CAST to VARCHAR, and QUALIFY.
    const f_fields = [_]C.Field{
        .{ .name = "id", .meaning = .int64 },
        .{ .name = "f", .meaning = C.Meaning.float32 },
        .{ .name = "h", .meaning = C.Meaning.float32 },
        .{ .name = "txt", .meaning = .text },
    };
    const f_ids = [_]i64{ 0, 1 };
    const f_fs = [_]f64{ 10.3, 14.0 };
    const f_hs = [_]f64{ 4.4, 0.7 };
    const f_txts = [_]C.Text{ "hello", "world!" };
    try writeParquetFile(a, tmp.dir, "win_flt.parquet", &f_fields, .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &f_ids } },
            .{ .data = .{ .double = &f_fs } },
            .{ .data = .{ .double = &f_hs } },
            .{ .data = .{ .bytes = &f_txts } },
        },
    });
    const fpath = try tmp.dir.realPathFileAlloc(futex_io, "win_flt.parquet", a);
    for ([_]struct { []const u8, anyerror }{
        .{
            "SELECT sum(c) FROM (SELECT CASE WHEN f + h <= 14.699999809265137 THEN 1 ELSE 0 END AS c, " ++
                "row_number() OVER (ORDER BY f + h, id) AS w FROM '{s}') z",
            error.FloatArithmeticComparison,
        },
        .{
            "SELECT CAST(f + h AS VARCHAR) AS x, row_number() OVER (ORDER BY f + h, id) AS w FROM '{s}'",
            error.TypeMismatch,
        },
        .{
            "SELECT id, row_number() OVER (ORDER BY f + h, id) AS w FROM '{s}' QUALIFY f + h <= 14.699999809265137",
            error.FloatArithmeticComparison,
        },
        .{
            "SELECT sum(c) FROM (SELECT CASE WHEN f + strlen(txt) <= 15.300000190734863 THEN 1 ELSE 0 END AS c, " ++
                "row_number() OVER (ORDER BY f + strlen(txt), id) AS w FROM '{s}') z",
            error.FloatArithmeticComparison,
        },
        .{
            "SELECT CAST(f + strlen(txt) AS VARCHAR) AS x, " ++
                "row_number() OVER (ORDER BY f + strlen(txt), id) AS w FROM '{s}'",
            error.TypeMismatch,
        },
        .{
            "SELECT CAST(f + CAST(strlen(txt) AS DOUBLE) AS VARCHAR) AS x, " ++
                "row_number() OVER (ORDER BY f + CAST(strlen(txt) AS DOUBLE), id) AS w FROM '{s}'",
            error.TypeMismatch,
        },
        .{
            "SELECT id, row_number() OVER (ORDER BY f + strlen(txt), id) AS w FROM '{s}' " ++
                "QUALIFY f + strlen(txt) <= 15.300000190734863",
            error.FloatArithmeticComparison,
        },
        .{
            "SELECT id, (SELECT f + h FROM '{s}' LIMIT 1) + strlen(txt) AS s FROM '{s}' " ++
                "QUALIFY row_number() OVER (ORDER BY s, id) <= 2 AND s <= 20.0",
            error.FloatArithmeticComparison,
        },
    }) |case| {
        const sql = try std.mem.replaceOwned(u8, a, case[0], "{s}", fpath);
        try t.expectError(case[1], runQuery(a, sql, 1, false));
    }
}

test "engine types: DECIMAL modulo follows result type on zero divisor (exact raises, >38 digits DOUBLE gives -nan)" {
    const t = std.testing;
    const rows_mod = @import("work/rows.zig");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const scratch: C.Lease = .{ .allocator = aa, .bytes = 1 << 20 };

    const fields: C.Schema = &.{
        .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } } },
        .{ .name = "d38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 1 } } },
        .{ .name = "d20", .meaning = .{ .decimal = .{ .precision = 20, .scale = 3 } } },
    };
    const opened = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = fields };
        }
    };
    const tile_all = [_]C.Column{
        .{ .data = .{ .int = &.{0} } }, // d9 = 0.00
        .{ .data = .{ .wide = &.{125} } }, // d38 = 12.5
        .{ .data = .{ .wide = &.{0} } }, // d20 = 0.000
    };

    // 1. Exact DECIMAL(9,2) % DECIMAL(9,2) on zero raises DivisionByZero.
    {
        var p: Programs = .{ .arena = aa, .parse = parse };
        const b = try bind.bind(aa, &p, .{ .describe = opened.describe }, "SELECT (1.50 % d9) AS r FROM t", .{});
        const pid = b.relations[1].does.rows.project.?[0];
        try t.expectEqual(C.Meaning{ .decimal = .{ .precision = 9, .scale = 2 } }, p.of(pid).field.meaning);
        const scan_cols = b.relations[0].does.source.columns;
        const tile_cols = try aa.alloc(C.Column, scan_cols.len);
        for (scan_cols, tile_cols) |cid, *dst| dst.* = tile_all[cid.column.id.index()];
        try t.expectError(error.DivisionByZero, p.evaluator().eval(pid, .{ .len = 1, .columns = tile_cols }, scratch));
    }

    // 2. DECIMAL(38,1) % DECIMAL(20,3) passes 38 digits -> binds as DOUBLE -> zero divisor yields -nan.
    {
        var p: Programs = .{ .arena = aa, .parse = parse };
        const b = try bind.bind(aa, &p, .{ .describe = opened.describe }, "SELECT (d38 % d20) AS r FROM t", .{});
        const pid = b.relations[1].does.rows.project.?[0];
        try t.expectEqual(C.Meaning.float64, p.of(pid).field.meaning);
        const scan_cols = b.relations[0].does.source.columns;
        const tile_cols = try aa.alloc(C.Column, scan_cols.len);
        for (scan_cols, tile_cols) |cid, *dst| dst.* = tile_all[cid.column.id.index()];
        const col = try p.evaluator().eval(pid, .{ .len = 1, .columns = tile_cols }, scratch);
        const got = rows_mod.value(col, 0).?.double;
        try t.expect(std.math.isNan(got));
        try t.expect(std.math.signbit(got));
    }
}

test "engine types: CAST and TRY_CAST to every type, what they refuse, and OOM" {
    const t = std.testing;
    const rows_mod = @import("work/rows.zig");

    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const scratch: C.Lease = .{ .allocator = aa, .bytes = 1 << 20 };

    const fields: C.Schema = &.{
        .{ .name = "i32_v", .meaning = C.Meaning.int32, .nullable = true },
        .{ .name = "i64_v", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "u64_v", .meaning = C.Meaning.uint64, .nullable = true },
        .{ .name = "f4_v", .meaning = C.Meaning.float32, .nullable = true },
        .{ .name = "f8_v", .meaning = C.Meaning.float64, .nullable = true },
        .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
        .{ .name = "d20", .meaning = .{ .decimal = .{ .precision = 20, .scale = 3 } }, .nullable = true },
        .{ .name = "b_v", .meaning = .boolean, .nullable = true },
        .{ .name = "s_v", .meaning = .text, .nullable = true },
        .{ .name = "blob_v", .meaning = .{ .binary = .{} }, .nullable = true },
        .{ .name = "uuid_v", .meaning = .uuid, .nullable = true },
        .{ .name = "dt_v", .meaning = .date, .nullable = true },
        .{ .name = "ts_ms", .meaning = .{ .timestamp = .{ .unit = .millis, .utc = false } }, .nullable = true },
        .{ .name = "ts_us", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } }, .nullable = true },
        .{ .name = "ts_ns", .meaning = .{ .timestamp = .{ .unit = .nanos, .utc = false } }, .nullable = true },
        .{ .name = "ts_ns_utc", .meaning = .{ .timestamp = .{ .unit = .nanos, .utc = true } }, .nullable = true },
        .{ .name = "tm_us", .meaning = .{ .time = .{ .unit = .micros, .utc = false } }, .nullable = true },
        .{ .name = "i96_v", .meaning = .int96, .nullable = true },
    };
    const opened = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = fields };
        }
    };

    const big_u64: i128 = @as(i128, std.math.maxInt(u64)); // 18446744073709551615 > maxInt(i64)
    const uuid_bytes: []const u8 = &.{ 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x10, 0x32, 0x54, 0x76, 0x98, 0xba, 0xdc, 0xfe };
    const blob_bytes: []const u8 = &.{ 'A', 0x00, 0xff, 'z' };
    const i96_ok: i128 = @as(i128, 1_700_000_000) * std.time.ns_per_s + 123_456_789;
    const i96_oob: i128 = @as(i128, std.math.maxInt(i64)) * std.time.ns_per_us + std.time.ns_per_us;

    const tile_all = [_]C.Column{
        .{ .data = .{ .int = &.{ 42, 300, -129, 0 } } }, // i32_v
        .{ .data = .{ .int = &.{ -123456, 70000, 0, 1 } } }, // i64_v
        .{ .data = .{ .wide = &.{ big_u64, 42, 0, big_u64 } } }, // u64_v
        .{ .data = .{ .double = &.{ 2.5, 3.5, -1.25, std.math.nan(f64) } } }, // f4_v
        .{ .data = .{ .double = &.{ 2.5, 3.5, 1e30, std.math.nan(f64) } } }, // f8_v
        .{ .data = .{ .int = &.{ -1255, 250, 99999999, 0 } } }, // d9 (-12.55, 2.50, ...)
        .{ .data = .{ .wide = &.{ -12550, 4500, 999999999999, 0 } } }, // d20 (-12.550, 4.500, ...)
        .{ .data = .{ .boolean = &.{ true, false, true, false } } }, // b_v
        .{ .data = .{ .bytes = &.{ "  +42 ", "-12.5", "not_a_num", "999" } } }, // s_v
        .{ .data = .{ .bytes = &.{ blob_bytes, "hi", "", blob_bytes } } }, // blob_v
        .{ .data = .{ .bytes = &.{ uuid_bytes, uuid_bytes, uuid_bytes, uuid_bytes } } }, // uuid_v
        .{ .data = .{ .int = &.{ 19723, std.math.maxInt(i32), -std.math.maxInt(i32), 0 } } }, // dt_v
        .{ .data = .{ .int = &.{ 1_700_000_000_123, std.math.maxInt(i64) - 1, 0, -500 } } }, // ts_ms
        .{ .data = .{ .int = &.{ 1_700_000_000_123_456, std.math.maxInt(i64), 0, -1 } } }, // ts_us
        .{ .data = .{ .int = &.{ 1_700_000_000_123_456_789, 500, -500, 0 } } }, // ts_ns
        .{ .data = .{ .int = &.{ 1_700_000_000_123_456_789, -1, 0, 86_400_000_000_000 } } }, // ts_ns_utc
        .{ .data = .{ .int = &.{ 3_661_000_500, 0, 123, 456 } } }, // tm_us
        .{ .data = .{ .wide = &.{ i96_ok, i96_oob, 0, i96_ok } } }, // i96_v
    };
    const keep_row0 = [_]u64{0b0001};

    try expectShown(aa, parse, fields, &tile_all, 0b0001,
        \\CAST(i32_v AS TINYINT) => BIGINT 42
        \\CAST(i32_v AS SMALLINT) => BIGINT 42
        \\CAST(i32_v AS INTEGER) => BIGINT 42
        \\CAST(i32_v AS BIGINT) => BIGINT 42
        \\CAST(i32_v AS DOUBLE) => DOUBLE 42
        \\CAST(i32_v AS DECIMAL(10, 2)) => DECIMAL(10, 2) 4200
        \\CAST(i32_v AS DECIMAL(22, 3)) => DECIMAL(22, 3) 42000
        \\CAST(i32_v AS VARCHAR) => VARCHAR '42'
        \\CAST(i64_v AS INTEGER) => BIGINT -123456
        \\CAST(i64_v AS DECIMAL(20, 2)) => DECIMAL(20, 2) -12345600
        \\CAST(i64_v AS VARCHAR) => VARCHAR '-123456'
        \\CAST(u64_v AS DECIMAL(20, 0)) => DECIMAL(20, 0) 18446744073709551615
        \\CAST(u64_v AS DECIMAL(22, 2)) => DECIMAL(22, 2) 1844674407370955161500
        \\TRY_CAST(u64_v AS DECIMAL(10, 0)) => DECIMAL(10, 0) NULL
        \\CAST(f4_v AS INTEGER) => BIGINT 2
        \\CAST(f4_v AS DOUBLE) => DOUBLE 2.5
        \\CAST(f4_v AS DECIMAL(10, 2)) => DECIMAL(10, 2) 250
        \\CAST(f4_v AS VARCHAR) => VARCHAR '2.5'
        \\CAST(f8_v AS TINYINT) => BIGINT 2
        \\CAST(f8_v AS BIGINT) => BIGINT 2
        \\CAST(f8_v AS DECIMAL(10, 2)) => DECIMAL(10, 2) 250
        \\CAST(f8_v AS DECIMAL(25, 4)) => DECIMAL(25, 4) 25000
        \\CAST(f8_v AS VARCHAR) => VARCHAR '2.5'
        \\CAST(d9 AS TINYINT) => BIGINT -13
        \\CAST(d9 AS BIGINT) => BIGINT -13
        \\CAST(d9 AS DOUBLE) => DOUBLE -12.55
        \\CAST(d9 AS DECIMAL(10, 1)) => DECIMAL(10, 1) -126
        \\CAST(d9 AS DECIMAL(22, 4)) => DECIMAL(22, 4) -125500
        \\CAST(d9 AS VARCHAR) => VARCHAR '-12.55'
        \\CAST(d20 AS INTEGER) => BIGINT -13
        \\CAST(d20 AS DOUBLE) => DOUBLE -12.55
        \\CAST(d20 AS DECIMAL(10, 1)) => DECIMAL(10, 1) -126
        \\CAST(d20 AS DECIMAL(24, 5)) => DECIMAL(24, 5) -1255000
        \\CAST(d20 AS VARCHAR) => VARCHAR '-12.550'
        \\CAST(b_v AS BOOLEAN) => BOOLEAN true
        \\CAST(b_v AS VARCHAR) => VARCHAR 'true'
        \\CAST(s_v AS TINYINT) => BIGINT 42
        \\CAST(s_v AS BIGINT) => BIGINT 42
        \\CAST(s_v AS DOUBLE) => DOUBLE 42
        \\CAST(s_v AS VARCHAR) => VARCHAR '  +42 '
        \\TRY_CAST(s_v AS INTEGER) => BIGINT 42
        \\TRY_CAST(s_v AS DOUBLE) => DOUBLE 42
        \\CAST(blob_v AS VARCHAR) => VARCHAR 'A\x00\xFFz'
        \\CAST(uuid_v AS VARCHAR) => VARCHAR '01234567-89ab-cdef-1032-547698badcfe'
        \\CAST(dt_v AS DATE) => DATE 19723
        \\CAST(dt_v AS TIMESTAMP) => TIMESTAMP(micros) 1704067200000000
        \\CAST(dt_v AS VARCHAR) => VARCHAR '2024-01-01'
        \\CAST(ts_ms AS DATE) => DATE 19675
        \\CAST(ts_ms AS TIMESTAMP) => TIMESTAMP(micros) 1700000000123000
        \\CAST(ts_ms AS VARCHAR) => VARCHAR '2023-11-14 22:13:20.123'
        \\CAST(ts_us AS DATE) => DATE 19675
        \\CAST(ts_us AS TIMESTAMP) => TIMESTAMP(micros) 1700000000123456
        \\CAST(ts_us AS VARCHAR) => VARCHAR '2023-11-14 22:13:20.123456'
        \\CAST(ts_ns AS DATE) => DATE 19675
        \\CAST(ts_ns AS TIMESTAMP) => TIMESTAMP(micros) 1700000000123457
        \\CAST(ts_ns AS VARCHAR) => VARCHAR '2023-11-14 22:13:20.123456789'
        \\CAST(ts_ns_utc AS DATE) => DATE 19675
        \\CAST(ts_ns_utc AS VARCHAR) => VARCHAR '2023-11-14 22:13:20.123456789+00'
        \\CAST(tm_us AS VARCHAR) => VARCHAR '01:01:01.0005'
        \\CAST(i96_v AS DATE) => DATE 19675
        \\CAST(i96_v AS TIMESTAMP) => TIMESTAMP(micros) 1700000000123456
        \\CAST(i96_v AS VARCHAR) => VARCHAR '2023-11-14 22:13:20.123456'
        \\CAST(NULL AS TINYINT) => BIGINT NULL
        \\CAST(NULL AS DOUBLE) => DOUBLE NULL
        \\CAST(NULL AS DECIMAL(10, 2)) => DECIMAL(10, 2) NULL
        \\CAST(NULL AS DATE) => DATE NULL
        \\CAST(NULL AS TIMESTAMP) => TIMESTAMP(micros) NULL
        \\CAST(NULL AS BOOLEAN) => BOOLEAN NULL
        \\CAST(NULL AS VARCHAR) => VARCHAR NULL
        \\CAST(CAST(f4_v AS DOUBLE) AS VARCHAR) => VARCHAR '2.5'
    );

    // Bind-time refusals preserved identically (FLOAT expression -> VARCHAR, TIMESTAMPTZ_NS -> TIMESTAMP, UINT64 -> BIGINT).
    for ([_][]const u8{
        "SELECT CAST(f4_v + 1 AS VARCHAR) AS r FROM t",
        "SELECT CAST(ts_ns_utc AS TIMESTAMP) AS r FROM t",
        "SELECT CAST(s_v AS DECIMAL(9, 2)) AS r FROM t",
    }) |bad_sql| {
        var p: Programs = .{ .arena = aa, .parse = parse };
        try t.expectError(error.TypeMismatch, bind.bind(aa, &p, .{ .describe = opened.describe }, bad_sql, .{}));
    }
    {
        var p: Programs = .{ .arena = aa, .parse = parse };
        try t.expectError(error.Unsigned64Operand, bind.bind(aa, &p, .{ .describe = opened.describe }, "SELECT CAST(u64_v AS BIGINT) AS r FROM t", .{}));
    }

    // Row-level errors for CAST vs NULL for TRY_CAST on row 1/2/3, including INT96 out-of-range and text parse failures.
    const fault_cases = [_]struct { cast_sql: []const u8, try_sql: []const u8, row: usize, err: anyerror }{
        .{ .cast_sql = "SELECT CAST(i32_v AS TINYINT) AS r FROM t", .try_sql = "SELECT TRY_CAST(i32_v AS TINYINT) AS r FROM t", .row = 1, .err = error.ConversionOutOfRange },
        .{ .cast_sql = "SELECT CAST(s_v AS TINYINT) AS r FROM t", .try_sql = "SELECT TRY_CAST(s_v AS TINYINT) AS r FROM t", .row = 2, .err = error.ConversionInvalid },
        .{ .cast_sql = "SELECT CAST(s_v AS DOUBLE) AS r FROM t", .try_sql = "SELECT TRY_CAST(s_v AS DOUBLE) AS r FROM t", .row = 2, .err = error.ConversionInvalid },
        .{ .cast_sql = "SELECT CAST(i96_v AS TIMESTAMP) AS r FROM t", .try_sql = "SELECT TRY_CAST(i96_v AS TIMESTAMP) AS r FROM t", .row = 1, .err = error.Int96CastTimestampOutOfRange },
        .{ .cast_sql = "SELECT CAST(i96_v AS VARCHAR) AS r FROM t", .try_sql = "SELECT TRY_CAST(i96_v AS VARCHAR) AS r FROM t", .row = 1, .err = error.Int96CastVarcharOutOfRange },
    };
    const keep_all = [_]u64{0b1111};
    for (fault_cases) |fc| {
        var pc: Programs = .{ .arena = aa, .parse = parse };
        const bc = try bind.bind(aa, &pc, .{ .describe = opened.describe }, fc.cast_sql, .{});
        const pid_c = bc.relations[1].does.rows.project.?[0];
        const sc_c = bc.relations[0].does.source.columns;
        const tc_c = try aa.alloc(C.Column, sc_c.len);
        for (sc_c, tc_c) |cid, *dst| dst.* = tile_all[cid.column.id.index()];
        try t.expectError(fc.err, pc.evaluator().eval(pid_c, .{ .len = 4, .keep = &keep_all, .columns = tc_c }, scratch));
        const fail = (try pc.firstFailure(pid_c, .{ .len = 4, .keep = &keep_all, .columns = tc_c }, scratch)).?;
        try t.expectEqual(fc.row, fail.row);
        try t.expectEqual(fc.err, fail.err);

        var pt: Programs = .{ .arena = aa, .parse = parse };
        const bt = try bind.bind(aa, &pt, .{ .describe = opened.describe }, fc.try_sql, .{});
        const pid_t = bt.relations[1].does.rows.project.?[0];
        const sc_t = bt.relations[0].does.source.columns;
        const tc_t = try aa.alloc(C.Column, sc_t.len);
        for (sc_t, tc_t) |cid, *dst| dst.* = tile_all[cid.column.id.index()];
        const tcol = try pt.evaluator().eval(pid_t, .{ .len = 4, .keep = &keep_all, .columns = tc_t }, scratch);
        try t.expect(rows_mod.value(tcol, 0) != null);
        try t.expectEqual(@as(?rows_mod.Value, null), rows_mod.value(tcol, fc.row));
    }

    // TRY_CAST(text AS DOUBLE) must propagate OutOfMemory from inside the kernel rather than returning NULL.
    {
        var pt: Programs = .{ .arena = aa, .parse = parse };
        const bt = try bind.bind(aa, &pt, .{ .describe = opened.describe }, "SELECT TRY_CAST(s_v AS DOUBLE) AS r FROM t", .{});
        const pid_t = bt.relations[1].does.rows.project.?[0];
        var failing = std.testing.FailingAllocator.init(aa, .{ .fail_index = 3 });
        const sc_t = bt.relations[0].does.source.columns;
        const tc_t = try aa.alloc(C.Column, sc_t.len);
        for (sc_t, tc_t) |cid, *dst| dst.* = tile_all[cid.column.id.index()];
        try t.expectError(error.OutOfMemory, pt.evaluator().eval(
            pid_t,
            .{ .len = 4, .keep = &keep_row0, .columns = tc_t },
            .{ .allocator = failing.allocator(), .bytes = 1024 },
        ));
    }
}

test "engine types: scalar subquery filter specialization hits SIMD and dictionary fast loops across all lanes and edge cases" {
    const t = std.testing;
    const a = t.allocator;

    const Run = struct {
        fn mem(alloc: std.mem.Allocator, sql: []const u8, workers: usize, scan_all: bool) ![]u8 {
            var q: Query = undefined;
            try q.init(alloc, sql, .{ .workers = workers, .all_workers = true, .scan_all = scan_all }, null, null);
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return try aw.toOwnedSlice();
        }
    };

    // 1. Real-file fast-loop reach checks (with reader cuts off and on).
    for ([_]bool{ false, true }) |scan_all| {
        const q_vec = "SELECT count(*) AS n FROM 'ci/fixtures/parquet/census_topk.parquet' WHERE t > (SELECT min(t) FROM 'ci/fixtures/parquet/census_topk.parquet')";
        const got_vec = try Run.mem(a, q_vec, 1, scan_all);
        defer a.free(got_vec);
        try t.expectEqualStrings("{\"n\":7999}\n", got_vec);
        try t.expect(shapes.rowsBy(.eval_tile_vec) >= 8000);

        // A single-column conjunct inside AND is asked per dictionary entry by the reader whenever the reader has the
        // filter (including under --scan-all once filter pushdown runs there); an OR spanning two columns stays on
        // eval_tile's dictionary subtree and single-code loop in either case.
        const q_dict_eq = "SELECT k, count(*) AS n FROM 'ci/fixtures/parquet/group_order.parquet' WHERE k = (SELECT min(k) FROM 'ci/fixtures/parquet/group_order.parquet') AND x > -1e300 GROUP BY k";
        _ = @import("read/counts.zig").take(.entries_asked);
        const got_eq = try Run.mem(a, q_dict_eq, 1, scan_all);
        defer a.free(got_eq);
        try t.expectEqualStrings("{\"k\":\"alpha\",\"n\":2233}\n", got_eq);
        const asked_eq = @import("read/counts.zig").take(.entries_asked);
        if (scan_all and asked_eq == 0) {
            try t.expect(shapes.rowsBy(.eval_tile_dict_subtree) >= 12_000);
            try t.expect(shapes.rowsBy(.eval_tile_dict_single_code) >= 10_000 and shapes.rowsBy(.eval_tile_dict_single_code) < 12_000);
        } else {
            try t.expect(asked_eq > 0);
        }
        const q_dict_or = "SELECT k, count(*) AS n FROM 'ci/fixtures/parquet/group_order.parquet' WHERE k = (SELECT min(k) FROM 'ci/fixtures/parquet/group_order.parquet') OR (i < 0 AND i > 0) GROUP BY k";
        const got_or = try Run.mem(a, q_dict_or, 1, scan_all);
        defer a.free(got_or);
        try t.expectEqualStrings("{\"k\":\"alpha\",\"n\":2233}\n", got_or);
        try t.expect(shapes.rowsBy(.eval_tile_dict_subtree) >= 12_000);
        try t.expect(shapes.rowsBy(.eval_tile_dict_single_code) >= 10_000 and shapes.rowsBy(.eval_tile_dict_single_code) < 12_000);

        const q_dict_in = "SELECT k, count(*) AS n FROM 'ci/fixtures/parquet/group_order.parquet' WHERE k IN ((SELECT min(k) FROM 'ci/fixtures/parquet/group_order.parquet'), (SELECT max(k) FROM 'ci/fixtures/parquet/group_order.parquet')) AND x > -1e300 GROUP BY k ORDER BY k";
        _ = @import("read/counts.zig").take(.entries_asked);
        const got_in = try Run.mem(a, q_dict_in, 1, scan_all);
        defer a.free(got_in);
        try t.expectEqualStrings("{\"k\":\"alpha\",\"n\":2233}\n{\"k\":\"zeta\",\"n\":3233}\n", got_in);
        const asked_in = @import("read/counts.zig").take(.entries_asked);
        if (scan_all and asked_in == 0) {
            try t.expect(shapes.rowsBy(.eval_tile_dict_subtree) >= 12_000);
        } else {
            try t.expect(asked_in > 0);
        }
        const q_dict_in_or = "SELECT k, count(*) AS n FROM 'ci/fixtures/parquet/group_order.parquet' WHERE k IN ((SELECT min(k) FROM 'ci/fixtures/parquet/group_order.parquet'), (SELECT max(k) FROM 'ci/fixtures/parquet/group_order.parquet')) OR (i < 0 AND i > 0) GROUP BY k ORDER BY k";
        const got_in_or = try Run.mem(a, q_dict_in_or, 1, scan_all);
        defer a.free(got_in_or);
        try t.expectEqualStrings("{\"k\":\"alpha\",\"n\":2233}\n{\"k\":\"zeta\",\"n\":3233}\n", got_in_or);
        try t.expect(shapes.rowsBy(.eval_tile_dict_subtree) >= 12_000);
    }

    // 2. All lanes and edge cases via synthetic fixtures (including NULLs, reversed operands, BETWEEN, mixed AND, and standalone IS [NOT] NULL).
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const nan = std.math.nan(f64);
    const inf = std.math.inf(f64);
    const schema_all: C.Schema = &.{
        .{ .name = "id", .meaning = C.Meaning.int32, .nullable = true },
        .{ .name = "b", .meaning = .boolean, .nullable = true },
        .{ .name = "i64", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "u64", .meaning = C.Meaning.uint64, .nullable = true },
        .{ .name = "dec", .meaning = .{ .decimal = .{ .precision = 10, .scale = 2 } }, .nullable = true },
        .{ .name = "f32", .meaning = C.Meaning.float32, .nullable = true },
        .{ .name = "f64", .meaning = C.Meaning.float64, .nullable = true },
        .{ .name = "d", .meaning = .date, .nullable = true },
        .{ .name = "ts", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = true } }, .nullable = true },
        .{ .name = "s", .meaning = .text, .nullable = true },
    };
    const big_u64: i128 = @as(i128, std.math.maxInt(i64)) + 10;
    const valid_last_null = [_]u64{0b01111};
    try writeParquetFile(a, tmp.dir, "all.parquet", schema_all, .{
        .len = 5,
        .columns = &.{
            .{ .data = .{ .int = &.{ 1, 2, 3, 4, 0 } }, .valid = &valid_last_null },
            .{ .data = .{ .boolean = &.{ false, true, false, true, false } }, .valid = &valid_last_null },
            .{ .data = .{ .int = &.{ -10, 0, 10, 20, 0 } }, .valid = &valid_last_null },
            .{ .data = .{ .wide = &.{ 0, 5, 100, big_u64, 0 } }, .valid = &valid_last_null },
            .{ .data = .{ .int = &.{ 100, 250, 500, 750, 0 } }, .valid = &valid_last_null },
            .{ .data = .{ .double = &.{ -inf, -0.0, 0.0, nan, 0.0 } }, .valid = &valid_last_null },
            .{ .data = .{ .double = &.{ -inf, -0.0, 0.0, inf, nan } } },
            .{ .data = .{ .int = &.{ 19000, 19001, 19002, 19003, 0 } }, .valid = &valid_last_null },
            .{ .data = .{ .int = &.{ 1000, 2000, 3000, 4000, 0 } }, .valid = &valid_last_null },
            .{ .data = .{ .bytes = &.{ "aa", "bb", "cc", "dd", "" } }, .valid = &valid_last_null },
        },
    });
    try writeParquetFile(a, tmp.dir, "empty.parquet", &.{.{ .name = "x", .meaning = C.Meaning.int64, .nullable = true }}, .{
        .len = 0,
        .columns = &.{.{ .data = .{ .int = &.{} } }},
    });
    try writeParquetFile(a, tmp.dir, "one_u64.parquet", &.{.{ .name = "u", .meaning = C.Meaning.uint64 }}, .{
        .len = 1,
        .columns = &.{.{ .data = .{ .wide = &.{big_u64} } }},
    });
    try writeParquetFile(a, tmp.dir, "three_pos.parquet", &.{.{ .name = "x", .meaning = C.Meaning.int64 }}, .{
        .len = 3,
        .columns = &.{.{ .data = .{ .int = &.{ std.math.maxInt(i64), std.math.maxInt(i64), std.math.maxInt(i64) } } }},
    });
    try writeParquetFile(a, tmp.dir, "two_neg.parquet", &.{.{ .name = "x", .meaning = C.Meaning.int64 }}, .{
        .len = 2,
        .columns = &.{.{ .data = .{ .int = &.{ std.math.minInt(i64), std.math.minInt(i64) } } }},
    });
    try writeParquetFile(a, tmp.dir, "one_f64_zero.parquet", &.{.{ .name = "f", .meaning = C.Meaning.float64 }}, .{
        .len = 1,
        .columns = &.{.{ .data = .{ .double = &.{-0.0} } }},
    });
    try writeParquetFile(a, tmp.dir, "one_f64_nan.parquet", &.{.{ .name = "f", .meaning = C.Meaning.float64 }}, .{
        .len = 1,
        .columns = &.{.{ .data = .{ .double = &.{nan} } }},
    });

    const all_p = try tmp.dir.realPathFileAlloc(futex_io, "all.parquet", a);
    defer a.free(all_p);
    const empty_p = try tmp.dir.realPathFileAlloc(futex_io, "empty.parquet", a);
    defer a.free(empty_p);
    const one_u64_p = try tmp.dir.realPathFileAlloc(futex_io, "one_u64.parquet", a);
    defer a.free(one_u64_p);
    const three_pos_p = try tmp.dir.realPathFileAlloc(futex_io, "three_pos.parquet", a);
    defer a.free(three_pos_p);
    const two_neg_p = try tmp.dir.realPathFileAlloc(futex_io, "two_neg.parquet", a);
    defer a.free(two_neg_p);
    const one_zero_p = try tmp.dir.realPathFileAlloc(futex_io, "one_f64_zero.parquet", a);
    defer a.free(one_zero_p);
    const one_nan_p = try tmp.dir.realPathFileAlloc(futex_io, "one_f64_nan.parquet", a);
    defer a.free(one_nan_p);

    const Check = struct { sql: []const u8, want: []const u8 };
    const cases = [_]Check{
        // boolean, int32, int64 (forward & reversed), decimal(10,2) vs sum(dec) decimal(38,2), date, timestamp, text
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE b = (SELECT bool_and(b) FROM '{s}')", .{ all_p, all_p }), .want = "{\"n\":2}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE (SELECT max(id) FROM '{s}') > id", .{ all_p, all_p }), .want = "{\"n\":3}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE i64 >= (SELECT min(i64) FROM '{s}') AND i64 < (SELECT max(i64) FROM '{s}')", .{ all_p, all_p, all_p }), .want = "{\"n\":3}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE i64 BETWEEN (SELECT min(i64) FROM '{s}') AND (SELECT max(i64) FROM '{s}')", .{ all_p, all_p, all_p }), .want = "{\"n\":4}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE dec < (SELECT sum(dec) FROM '{s}')", .{ all_p, all_p }), .want = "{\"n\":4}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE d >= (SELECT max(d) FROM '{s}')", .{ all_p, all_p }), .want = "{\"n\":1}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE ts <= (SELECT min(ts) FROM '{s}')", .{ all_p, all_p }), .want = "{\"n\":1}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE s != (SELECT max(s) FROM '{s}')", .{ all_p, all_p }), .want = "{\"n\":3}\n" },
        // uint64 / int128 out of i64 range against INT64 and UINT64 (NULL row must stay excluded)
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE i64 < (SELECT u FROM '{s}')", .{ all_p, one_u64_p }), .want = "{\"n\":4}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE i64 = (SELECT sum(x) FROM '{s}')", .{ all_p, three_pos_p }), .want = "{\"n\":0}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE i64 != (SELECT sum(x) FROM '{s}')", .{ all_p, three_pos_p }), .want = "{\"n\":4}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE i64 < (SELECT sum(x) FROM '{s}')", .{ all_p, three_pos_p }), .want = "{\"n\":4}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE i64 > (SELECT sum(x) FROM '{s}')", .{ all_p, two_neg_p }), .want = "{\"n\":4}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE u64 = (SELECT u FROM '{s}')", .{ all_p, one_u64_p }), .want = "{\"n\":1}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE u64 < (SELECT sum(x) FROM '{s}')", .{ all_p, three_pos_p }), .want = "{\"n\":4}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE u64 > (SELECT sum(x) FROM '{s}')", .{ all_p, two_neg_p }), .want = "{\"n\":4}\n" },
        // float32 / float64 total order: -0.0 == +0.0, NaN == NaN and NaN > +inf
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE f32 = (SELECT f FROM '{s}')", .{ all_p, one_zero_p }), .want = "{\"n\":2}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE f64 = (SELECT f FROM '{s}')", .{ all_p, one_nan_p }), .want = "{\"n\":1}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE f64 < (SELECT f FROM '{s}')", .{ all_p, one_nan_p }), .want = "{\"n\":4}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE f64 > (SELECT f FROM '{s}')", .{ all_p, one_nan_p }), .want = "{\"n\":0}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE f64 >= (SELECT f FROM '{s}')", .{ all_p, one_nan_p }), .want = "{\"n\":1}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE f64 <= (SELECT f FROM '{s}')", .{ all_p, one_nan_p }), .want = "{\"n\":5}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE f64 != (SELECT f FROM '{s}')", .{ all_p, one_nan_p }), .want = "{\"n\":4}\n" },
        // NULL scalar (=, !=, NOT (=), OR) and standalone IS [NOT] NULL
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE i64 = (SELECT x FROM '{s}')", .{ all_p, empty_p }), .want = "{\"n\":0}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE i64 != (SELECT x FROM '{s}')", .{ all_p, empty_p }), .want = "{\"n\":0}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE NOT (i64 = (SELECT x FROM '{s}'))", .{ all_p, empty_p }), .want = "{\"n\":0}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE i64 = 10 OR i64 = (SELECT x FROM '{s}')", .{ all_p, empty_p }), .want = "{\"n\":1}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE (SELECT x FROM '{s}') IS NULL", .{ all_p, empty_p }), .want = "{\"n\":5}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE (SELECT x FROM '{s}') IS NOT NULL", .{ all_p, empty_p }), .want = "{\"n\":0}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE (SELECT u FROM '{s}') IS NOT NULL", .{ all_p, one_u64_p }), .want = "{\"n\":5}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE (SELECT u FROM '{s}') IS NULL", .{ all_p, one_u64_p }), .want = "{\"n\":0}\n" },
        // Mixed AND where leading scalar leaf drops rows before a faulting RHS
        .{ .sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE i64 > (SELECT max(i64) FROM '{s}') AND 10 // (i64 - i64) = 1", .{ all_p, all_p }), .want = "{\"n\":0}\n" },
    };
    defer for (cases) |tc| a.free(tc.sql);
    for (cases) |tc| {
        for ([_]usize{ 1, 3 }) |w| {
            const got = try Run.mem(a, tc.sql, w, false);
            defer a.free(got);
            try t.expectEqualStrings(tc.want, got);
        }
    }

    // 3. Direct shapes.Ways coverage across tiles/dictionaries/keep masks + unsealed ScalarNotReady (including tile.len == 0).
    {
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        const aa = arena.allocator();
        const parse = lp.arena_create(65536) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        const cat = struct {
            fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
                return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                    .{ .name = "i", .meaning = C.Meaning.int64, .nullable = true },
                } };
            }
        };
        var progs: Programs = .{ .arena = aa, .parse = parse };
        const bound = try bind.bind(aa, &progs, .{ .describe = cat.describe }, "SELECT i FROM t WHERE i >= (SELECT max(i) FROM u)", .{});
        var cond_id: ?C.ProgramId = null;
        for (bound.relations) |rel| if (rel.does == .rows) if (rel.does.rows.filter) |fid| {
            cond_id = fid;
            break;
        };
        try t.expect(cond_id != null);

        const eval_empty = try progs.evaluator().bind(progs.evaluator(), aa, &.{});
        const empty_tile: C.Tile = .{ .len = 0, .columns = &.{.{ .data = .{ .int = &.{} } }} };
        try t.expectError(error.ScalarNotReady, eval_empty.evaluate(eval_empty.ctx, cond_id.?, empty_tile, .{ .allocator = aa, .bytes = 1 << 20 }));

        const eval_null = try progs.evaluator().bind(progs.evaluator(), aa, &.{.null_});
        const eval_ten = try progs.evaluator().bind(progs.evaluator(), aa, &.{.{ .int = 10 }});
        const base_tile: C.Tile = .{
            .len = 4,
            .columns = &.{
                .{ .data = .{ .int = &.{ 5, 10, 15, 0 } }, .valid = &.{0b0111} },
            },
        };
        var ways: shapes.Ways = try .init(a, base_tile);
        defer ways.deinit();
        while (ways.next()) |way| {
            var got_ten: std.ArrayList(bool) = .empty;
            defer got_ten.deinit(a);
            var got_null: std.ArrayList(bool) = .empty;
            defer got_null.deinit(a);
            while (try way.next()) |tile| {
                const c1 = try eval_ten.evaluate(eval_ten.ctx, cond_id.?, tile, .{ .allocator = aa, .bytes = 1 << 20 });
                const c2 = try eval_null.evaluate(eval_null.ctx, cond_id.?, tile, .{ .allocator = aa, .bytes = 1 << 20 });
                for (0..tile.len) |row| if (C.isSet(tile.keep, row)) {
                    try got_ten.append(a, c1.data.boolean[row]);
                    try got_null.append(a, c2.data.boolean[row]);
                };
            }
            try t.expectEqualSlices(bool, &.{ false, true, true, false }, got_ten.items);
            try t.expectEqualSlices(bool, &.{ false, false, false, false }, got_null.items);
        }
    }
}

test "engine types: scalar subquery IN and BETWEEN honor promoted float type with and without scan_all" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const fields: C.Schema = &.{
        .{ .name = "id", .meaning = C.Meaning.int32, .nullable = false },
        .{ .name = "xi64", .meaning = C.Meaning.int64, .nullable = false },
        .{ .name = "ai64", .meaning = C.Meaning.int64, .nullable = false },
        .{ .name = "bd", .meaning = C.Meaning.float64, .nullable = false },
        .{ .name = "xi32", .meaning = C.Meaning.int32, .nullable = false },
        .{ .name = "ai32", .meaning = C.Meaning.int32, .nullable = false },
        .{ .name = "bf", .meaning = C.Meaning.float32, .nullable = false },
    };
    const two53: i64 = 1 << 53;
    const two24: i64 = 1 << 24;
    try writeParquetFile(a, tmp.dir, "sc_float.parquet", fields, .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &.{ 160, 150 } } },
            .{ .data = .{ .int = &.{ two53, 0 } } },
            .{ .data = .{ .int = &.{ two53 + 1, 0 } } },
            .{ .data = .{ .double = &.{ 0.0, 0.0 } } },
            .{ .data = .{ .int = &.{ two24, two24 } } },
            .{ .data = .{ .int = &.{ two24 + 1, two24 + 1 } } },
            .{ .data = .{ .double = &.{ @as(f32, @floatFromInt(two24 + 1)), @as(f32, @floatFromInt(two24 + 1)) } } },
        },
    });
    const path = try tmp.dir.realPathFileAlloc(std.testing.io, "sc_float.parquet", a);
    defer a.free(path);

    const Run = struct {
        fn mem(alloc: std.mem.Allocator, sql: []const u8, scan_all: bool) ![]u8 {
            var q: Query = undefined;
            try q.init(alloc, sql, .{ .workers = 1, .all_workers = true, .scan_all = scan_all }, null, null);
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return try aw.toOwnedSlice();
        }
    };

    const cases = [_]struct { sql: []u8, want: []const u8 }{
        .{ .sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE id=160 AND xi64 IN ((SELECT max(ai64) FROM '{s}' WHERE id=160), bd)", .{ path, path }), .want = "{\"id\":160}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE id=160 AND xi64 NOT IN ((SELECT max(ai64) FROM '{s}' WHERE id=160), bd)", .{ path, path }), .want = "" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE id=160 AND (SELECT max(ai64) FROM '{s}' WHERE id=160) IN (xi64, bd)", .{ path, path }), .want = "{\"id\":160}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE id=150 AND xi32 BETWEEN (SELECT max(ai32) FROM '{s}' WHERE id=150) AND bf", .{ path, path }), .want = "{\"id\":150}\n" },
        .{ .sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE id=150 AND xi32 NOT BETWEEN (SELECT max(ai32) FROM '{s}' WHERE id=150) AND bf", .{ path, path }), .want = "" },
        // Without id=150, row-group min/max stats on xi32 (max = 2^24) would wrongly prune against scalar 2^24+1 if scalar demands ignored float_cmp.
        .{ .sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE xi32 BETWEEN (SELECT max(ai32) FROM '{s}' WHERE id=150) AND bf ORDER BY id", .{ path, path }), .want = "{\"id\":150}\n{\"id\":160}\n" },
    };
    defer for (cases) |tc| a.free(tc.sql);
    for (cases) |tc| {
        for ([_]bool{ false, true }) |scan_all| {
            errdefer std.debug.print("scan_all={} sql={s}\n", .{ scan_all, tc.sql });
            const got = try Run.mem(a, tc.sql, scan_all);
            defer a.free(got);
            try t.expectEqualStrings(tc.want, got);
        }
    }

    // Verify scalar pruning demand is suppressed when float_cmp promotes an integer column, and kept otherwise.
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(65536) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const cat = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                .{ .name = "xi32", .meaning = C.Meaning.int32, .nullable = false },
                .{ .name = "bf", .meaning = C.Meaning.float32, .nullable = false },
            } };
        }
    };
    for ([_]struct { []const u8, usize }{
        .{ "SELECT xi32 FROM t WHERE xi32 BETWEEN (SELECT max(xi32) FROM u) AND bf", 0 },
        .{ "SELECT xi32 FROM t WHERE xi32 >= (SELECT max(xi32) FROM u)", 1 },
    }) |check| {
        var progs: Programs = .{ .arena = aa, .parse = parse };
        const bound = try bind.bind(aa, &progs, .{ .describe = cat.describe }, check[0], .{});
        var cond_id: ?C.ProgramId = null;
        for (bound.relations) |rel| if (rel.does == .rows) if (rel.does.rows.filter) |fid| {
            cond_id = fid;
            break;
        };
        const d = try progs.demands(aa, cond_id.?);
        try t.expectEqual(check[1], d.scalars.items.len);
    }
}

test "engine types: UNION ALL bare NULL adopts sibling type and strict type pairs refuse with SetOperationTypes" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const dec10_2: C.Meaning = .{ .decimal = .{ .precision = 10, .scale = 2 } };
    const dec9_2: C.Meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } };
    const dec18_6: C.Meaning = .{ .decimal = .{ .precision = 18, .scale = 6 } };
    const ts_loc: C.Meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } };
    const ts_utc: C.Meaning = .{ .timestamp = .{ .unit = .micros, .utc = true } };
    const tm_utc: C.Meaning = .{ .time = .{ .unit = .micros, .utc = true } };
    const tm_loc: C.Meaning = .{ .time = .{ .unit = .micros, .utc = false } };
    const fields = [_]C.Field{
        .{ .name = "id", .meaning = C.Meaning.int64 },
        .{ .name = "i32", .meaning = C.Meaning.int32 },
        .{ .name = "u8", .meaning = .{ .int = .{ .bits = 8, .signed = false } } },
        .{ .name = "u32", .meaning = .{ .int = .{ .bits = 32, .signed = false } } },
        .{ .name = "fl", .meaning = C.Meaning.float32 },
        .{ .name = "db", .meaning = C.Meaning.float64 },
        .{ .name = "dc", .meaning = dec10_2 },
        .{ .name = "d92", .meaning = dec9_2 },
        .{ .name = "d186", .meaning = dec18_6 },
        .{ .name = "s", .meaning = .text },
        .{ .name = "js", .meaning = .json },
        .{ .name = "flag", .meaning = .boolean },
        .{ .name = "dt", .meaning = .date },
        .{ .name = "ts", .meaning = ts_loc },
        .{ .name = "ts_utc", .meaning = ts_utc },
        .{ .name = "tm_utc", .meaning = tm_utc },
        .{ .name = "tm_loc", .meaning = tm_loc },
    };
    const ids = [_]i64{ 1, 2 };
    const i32s = [_]i64{ 10, 20 };
    const u8s = [_]i64{ 3, 4 };
    const u32s = [_]i64{ 30, 40 };
    const fls = [_]f64{ 1.5, 2.5 };
    const dbs = [_]f64{ 3.5, 4.5 };
    const dcs = [_]i64{ 1234, -5678 };
    const d92s = [_]i64{ 100, 200 };
    const d186s = [_]i64{ 1000000, 2000000 };
    const ss = [_]C.Text{ "alpha", "beta" };
    const jss = [_]C.Text{ "{\"a\":1}", "{\"b\":2}" };
    const flags = [_]bool{ true, false };
    const dts = [_]i64{ 19723, 19724 }; // 2024-01-01, 2024-01-02
    const tss = [_]i64{ 1_704_067_200_000_000, 1_704_153_600_000_000 };
    const tms = [_]i64{ 3_600_000_000, 7_200_000_000 };
    try writeParquetFile(a, tmp.dir, "setops.parquet", &fields, .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &ids } },
            .{ .data = .{ .int = &i32s } },
            .{ .data = .{ .int = &u8s } },
            .{ .data = .{ .int = &u32s } },
            .{ .data = .{ .double = &fls } },
            .{ .data = .{ .double = &dbs } },
            .{ .data = .{ .int = &dcs } },
            .{ .data = .{ .int = &d92s } },
            .{ .data = .{ .int = &d186s } },
            .{ .data = .{ .bytes = &ss } },
            .{ .data = .{ .bytes = &jss } },
            .{ .data = .{ .boolean = &flags } },
            .{ .data = .{ .int = &dts } },
            .{ .data = .{ .int = &tss } },
            .{ .data = .{ .int = &tss } },
            .{ .data = .{ .int = &tms } },
            .{ .data = .{ .int = &tms } },
        },
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "setops.parquet", a);
    defer a.free(path);

    // 1. Bare NULL first/middle/last with DECIMAL(10, 2) must write DECIMAL(10, 2), NOT DECIMAL(21, 2).
    const dec_queries = [_][]const u8{
        "SELECT id, 0 AS b, NULL AS x FROM '{s}' UNION ALL SELECT id, 1 AS b, dc AS x FROM '{s}' UNION ALL SELECT id, 2 AS b, dc AS x FROM '{s}' ORDER BY id, b",
        "SELECT id, 0 AS b, dc AS x FROM '{s}' UNION ALL SELECT id, 1 AS b, NULL AS x FROM '{s}' UNION ALL SELECT id, 2 AS b, dc AS x FROM '{s}' ORDER BY id, b",
        "SELECT id, 0 AS b, dc AS x FROM '{s}' UNION ALL SELECT id, 1 AS b, dc AS x FROM '{s}' UNION ALL SELECT id, 2 AS b, NULL AS x FROM '{s}' ORDER BY id, b",
    };
    inline for (dec_queries) |tmpl| {
        const sql = try std.fmt.allocPrint(a, tmpl, .{ path, path, path });
        defer a.free(sql);
        const out = try runParquet(a, sql, false, 1);
        defer a.free(out.bytes);
        var meta = try metadata.open(a, out.bytes);
        defer meta.deinit(a);
        const x_col = meta.schema.items[3];
        try t.expectEqualStrings("x", x_col.name);
        try t.expectEqual(schema.FieldRepetitionType.OPTIONAL, x_col.repetition_type.?);
        const dk = decimal.kindFromSchema(&x_col).?;
        try t.expectEqual(@as(i32, 10), dk.precision);
        try t.expectEqual(@as(i32, 2), dk.scale);
    }

    // 2. Bare NULL adopts VARCHAR, BOOLEAN, DATE, TIMESTAMP (first/last/3-way/empty-branch/CTE).
    {
        const sql = try std.fmt.allocPrint(a,
            \\SELECT id, 0 AS b, NULL AS x FROM '{s}'
            \\UNION ALL SELECT id, 1 AS b, NULL AS x FROM '{s}'
            \\UNION ALL SELECT id, 2 AS b, s AS x FROM '{s}'
            \\ORDER BY id, b
        , .{ path, path, path });
        defer a.free(sql);
        const out = try runJsonl(a, sql, 2);
        defer a.free(out);
        try t.expect(std.mem.indexOf(u8, out, "\"x\":null") != null);
        try t.expect(std.mem.indexOf(u8, out, "\"x\":\"alpha\"") != null);
        try t.expect(std.mem.indexOf(u8, out, "\"x\":\"beta\"") != null);
    }
    {
        const sql = try std.fmt.allocPrint(a,
            \\SELECT count(*) AS n FROM (
            \\  SELECT NULL AS v FROM '{s}' WHERE id < 0
            \\  UNION ALL SELECT flag AS v FROM '{s}'
            \\) WHERE CAST(v AS VARCHAR) = 'true'
        , .{ path, path });
        defer a.free(sql);
        const out = try runJsonl(a, sql, 1);
        defer a.free(out);
        try t.expectEqualStrings("{\"n\":1}\n", out);
    }
    {
        const sql = try std.fmt.allocPrint(a,
            \\SELECT id, 0 AS b, NULL AS x FROM '{s}'
            \\UNION ALL SELECT id, 1 AS b, dt AS x FROM '{s}'
            \\ORDER BY id, b
        , .{ path, path });
        defer a.free(sql);
        const out = try runParquet(a, sql, false, 1);
        defer a.free(out.bytes);
        var meta = try metadata.open(a, out.bytes);
        defer meta.deinit(a);
        try t.expect(meta.schema.items[3].effectiveLogicalType().? == .DATE);
    }
    {
        const sql = try std.fmt.allocPrint(a,
            \\SELECT id, 0 AS b, NULL AS x FROM '{s}'
            \\UNION ALL SELECT id, 1 AS b, NULL AS x FROM '{s}'
            \\UNION ALL SELECT id, 2 AS b, ts AS x FROM '{s}'
            \\ORDER BY id, b
        , .{ path, path, path });
        defer a.free(sql);
        const out = try runParquet(a, sql, false, 1);
        defer a.free(out.bytes);
        var meta = try metadata.open(a, out.bytes);
        defer meta.deinit(a);
        const lt = meta.schema.items[3].effectiveLogicalType().?;
        try t.expect(lt == .TIMESTAMP);
        try t.expectEqual(false, lt.TIMESTAMP.isAdjustedToUTC);
    }
    {
        // Bare NULL preserved through CTE into UNION ALL.
        const sql = try std.fmt.allocPrint(a,
            \\WITH n AS (SELECT id, NULL AS x FROM '{s}')
            \\SELECT id, x FROM n UNION ALL SELECT id, s AS x FROM '{s}'
        , .{ path, path });
        defer a.free(sql);
        const out = try runParquet(a, sql, false, 1);
        defer a.free(out.bytes);
        var meta = try metadata.open(a, out.bytes);
        defer meta.deinit(a);
        try t.expect(meta.schema.items[2].effectiveLogicalType().? == .STRING);
    }
    {
        // All-NULL UNION ALL stays BIGINT (INT64).
        const sql = try std.fmt.allocPrint(a, "SELECT NULL AS x FROM '{s}' UNION ALL SELECT NULL AS x FROM '{s}'", .{ path, path });
        defer a.free(sql);
        const out = try runParquet(a, sql, false, 1);
        defer a.free(out.bytes);
        var meta = try metadata.open(a, out.bytes);
        defer meta.deinit(a);
        try t.expectEqual(schema.Type.INT64, meta.schema.items[1].type.?);
    }

    // A sum of integers has 128 bits, and meets a DOUBLE as every other integer does.
    inline for (.{
        .{ "SELECT avg(id) AS v FROM '{s}' UNION ALL SELECT sum(id) AS v FROM '{s}'", "{\"v\":1.5}\n{\"v\":3}\n" },
        .{ "SELECT sum(id) AS v FROM '{s}' UNION ALL SELECT avg(id) AS v FROM '{s}'", "{\"v\":3}\n{\"v\":1.5}\n" },
        .{ "SELECT sum(id) AS v FROM '{s}' UNION SELECT avg(id) * 2 AS v FROM '{s}'", "{\"v\":3}\n" },
        .{ "SELECT avg(id) * 2 AS v FROM '{s}' INTERSECT SELECT sum(id) AS v FROM '{s}'", "{\"v\":3}\n" },
        .{ "SELECT sum(id) AS v FROM '{s}' EXCEPT SELECT avg(id) AS v FROM '{s}'", "{\"v\":3}\n" },
    }) |case| {
        const sql = try std.fmt.allocPrint(a, case[0], .{ path, path });
        defer a.free(sql);
        const out = try runJsonl(a, sql, 2);
        defer a.free(out);
        try t.expectEqualStrings(case[1], out);
    }

    // 3. Column-count mismatch refuses with SetOperationColumns.
    {
        const sql = try std.fmt.allocPrint(a, "SELECT id, s FROM '{s}' UNION ALL SELECT id FROM '{s}'", .{ path, path });
        defer a.free(sql);
        try t.expectError(error.SetOperationColumns, runJsonl(a, sql, 1));
    }

    // 4. Mismatched UNION ALL column type pairs refuse with SetOperationTypes.
    const bad_pairs = [_][]const u8{
        "SELECT NULL AS v FROM '{s}' UNION ALL SELECT fl AS v FROM '{s}'",
        "SELECT CAST(NULL AS INTEGER) AS v FROM '{s}' WHERE id < 0 UNION ALL SELECT flag AS v FROM '{s}'",
        "SELECT flag AS v FROM '{s}' UNION ALL SELECT CAST(NULL AS INTEGER) AS v FROM '{s}' WHERE id < 0",
        "SELECT id AS v FROM '{s}' WHERE id < 0 UNION ALL SELECT flag AS v FROM '{s}'",
        "SELECT flag AS v FROM '{s}' UNION ALL SELECT id AS v FROM '{s}' WHERE id < 0",
        "SELECT id AS v FROM '{s}' WHERE id < 0 UNION ALL SELECT dt AS v FROM '{s}'",
        "SELECT id AS v FROM '{s}' WHERE id < 0 UNION ALL SELECT ts AS v FROM '{s}'",
        "SELECT fl AS v FROM '{s}' UNION ALL SELECT db AS v FROM '{s}'",
        "SELECT d92 AS v FROM '{s}' UNION ALL SELECT d186 AS v FROM '{s}'",
        "SELECT 999999 AS v FROM '{s}' UNION ALL SELECT dc AS v FROM '{s}'",
        "SELECT u8 AS v FROM '{s}' UNION ALL SELECT u32 AS v FROM '{s}'",
        "SELECT u32 AS v FROM '{s}' UNION ALL SELECT i32 AS v FROM '{s}'",
        "SELECT s AS v FROM '{s}' UNION ALL SELECT js AS v FROM '{s}'",
        "SELECT ts_utc AS v FROM '{s}' UNION ALL SELECT ts AS v FROM '{s}'",
        "SELECT tm_utc AS v FROM '{s}' UNION ALL SELECT tm_loc AS v FROM '{s}'",
        "SELECT dt AS v FROM '{s}' UNION ALL SELECT id AS v FROM '{s}'",
        "SELECT dt AS v FROM '{s}' UNION ALL SELECT ts AS v FROM '{s}'",
        "SELECT s AS v FROM '{s}' UNION ALL SELECT id AS v FROM '{s}'",
    };
    inline for (bad_pairs) |tmpl| {
        const sql = try std.fmt.allocPrint(a, tmpl, .{ path, path });
        defer a.free(sql);
        try t.expectError(error.SetOperationTypes, runJsonl(a, sql, 1));
    }
    // 3-way: bare NULL + empty typed INT locks column to INT, then BOOLEAN refuses with SetOperationTypes.
    {
        const sql = try std.fmt.allocPrint(a,
            \\SELECT NULL AS v FROM '{s}'
            \\UNION ALL SELECT id AS v FROM '{s}' WHERE id < 0
            \\UNION ALL SELECT flag AS v FROM '{s}'
        , .{ path, path, path });
        defer a.free(sql);
        try t.expectError(error.SetOperationTypes, runJsonl(a, sql, 1));
    }

    // 5. JSON logical type preserved across UNION ALL on v1/v2/dual fixtures, and text vs JSON refused.
    for ([_][2][]const u8{
        .{ "ci/fixtures/parquet/union_ann_v1.parquet", "ci/fixtures/parquet/union_ann_v2.parquet" },
        .{ "ci/fixtures/parquet/union_ann_v2_dual.parquet", "ci/fixtures/parquet/union_ann_v1.parquet" },
    }) |pair| {
        const sql = try std.fmt.allocPrint(a,
            \\SELECT id, ts_us, ts_ms, tm_us, tm_ms, u32, u8, js FROM '{s}'
            \\UNION ALL SELECT id, ts_us, ts_ms, tm_us, tm_ms, u32, u8, js FROM '{s}'
            \\ORDER BY id
        , .{ pair[0], pair[1] });
        defer a.free(sql);
        const out = try runParquet(a, sql, false, 1);
        defer a.free(out.bytes);
        var meta = try metadata.open(a, out.bytes);
        defer meta.deinit(a);
        const js_col = meta.schema.items[8];
        try t.expectEqualStrings("js", js_col.name);
        try t.expect(js_col.effectiveLogicalType().? == .JSON);
        try t.expectEqual(schema.ConvertedType.JSON, js_col.converted_type.?);
    }
    // COALESCE(js, js), COALESCE(js, 'x'), and CAST(js AS VARCHAR) all yield STRING (matching shipping).
    {
        const sql = try std.fmt.allocPrint(a, "SELECT COALESCE(js, js) AS j, COALESCE(js, 'x') AS t1, CAST(js AS VARCHAR) AS t2 FROM '{s}'", .{path});
        defer a.free(sql);
        const out = try runParquet(a, sql, false, 1);
        defer a.free(out.bytes);
        var meta = try metadata.open(a, out.bytes);
        defer meta.deinit(a);
        try t.expect(meta.schema.items[1].effectiveLogicalType().? == .STRING);
        try t.expect(meta.schema.items[2].effectiveLogicalType().? == .STRING);
        try t.expect(meta.schema.items[3].effectiveLogicalType().? == .STRING);
    }
    {
        const sql = try std.fmt.allocPrint(
            a,
            "SELECT s AS v FROM '{s}' UNION ALL SELECT js FROM 'ci/fixtures/parquet/union_ann_v2_dual.parquet'",
            .{path},
        );
        defer a.free(sql);
        try t.expectError(error.SetOperationTypes, runJsonl(a, sql, 1));
    }

    // 6. Folded all-NULL calls (COALESCE/LEAST/GREATEST) are NOT bare SQL NULL literals and refuse SetOperationTypes,
    //    while actual bare NULL succeeds.
    const folded_nulls = [_][]const u8{
        "SELECT COALESCE(NULL, NULL) AS v FROM '{s}' UNION ALL SELECT flag AS v FROM '{s}'",
        "SELECT flag AS v FROM '{s}' UNION ALL SELECT COALESCE(NULL, NULL) AS v FROM '{s}'",
        "SELECT LEAST(NULL, NULL) AS v FROM '{s}' UNION ALL SELECT flag AS v FROM '{s}'",
        "SELECT flag AS v FROM '{s}' UNION ALL SELECT LEAST(NULL, NULL) AS v FROM '{s}'",
        "SELECT GREATEST(NULL, NULL) AS v FROM '{s}' UNION ALL SELECT flag AS v FROM '{s}'",
        "SELECT flag AS v FROM '{s}' UNION ALL SELECT GREATEST(NULL, NULL) AS v FROM '{s}'",
    };
    inline for (folded_nulls) |tmpl| {
        const sql = try std.fmt.allocPrint(a, tmpl, .{ path, path });
        defer a.free(sql);
        try t.expectError(error.SetOperationTypes, runJsonl(a, sql, 1));
    }

    // 7. Empty and filled signed-integer branches get the same bind-time SetOperationTypes refusal against VARCHAR
    //    and DECIMAL, while explicit CAST succeeds with and without rows.
    const empty_or_filled_refuse = [_][]const u8{
        "SELECT id AS v FROM '{s}' WHERE id < 0 UNION ALL SELECT s AS v FROM '{s}'",
        "SELECT id AS v FROM '{s}' UNION ALL SELECT s AS v FROM '{s}'",
        "SELECT id AS v FROM '{s}' WHERE id < 0 UNION ALL SELECT dc AS v FROM '{s}'",
        "SELECT id AS v FROM '{s}' UNION ALL SELECT dc AS v FROM '{s}'",
    };
    inline for (empty_or_filled_refuse) |tmpl| {
        const sql = try std.fmt.allocPrint(a, tmpl, .{ path, path });
        defer a.free(sql);
        try t.expectError(error.SetOperationTypes, runJsonl(a, sql, 1));
    }
    const empty_or_filled_cast = [_][]const u8{
        "SELECT CAST(id AS VARCHAR) AS v FROM '{s}' WHERE id < 0 UNION ALL SELECT s AS v FROM '{s}'",
        "SELECT CAST(id AS VARCHAR) AS v FROM '{s}' UNION ALL SELECT s AS v FROM '{s}'",
        "SELECT CAST(id AS DECIMAL(10, 2)) AS v FROM '{s}' WHERE id < 0 UNION ALL SELECT dc AS v FROM '{s}'",
        "SELECT CAST(id AS DECIMAL(10, 2)) AS v FROM '{s}' UNION ALL SELECT dc AS v FROM '{s}'",
    };
    inline for (empty_or_filled_cast) |tmpl| {
        const sql = try std.fmt.allocPrint(a, tmpl, .{ path, path });
        defer a.free(sql);
        const got = try runJsonl(a, sql, 1);
        defer a.free(got);
        try t.expect(got.len > 0);
    }

    // 8. JSON columns participate in --filter column-name clash rejection (`js = id`, `js IN (id)`, `js BETWEEN id AND id`)
    //    while single-quoted `js = 'id'` is accepted.
    for ([_][]const u8{ "js = id", "js IN (id)", "js BETWEEN id AND id" }) |flt| {
        var q: Query = undefined;
        try t.expectError(error.BadValue, q.initSource(
            a,
            .{ .flags = .{ .inputs = &.{"ci/fixtures/parquet/union_ann_v2_dual.parquet"}, .filter = flt } },
            null,
            .{ .workers = 1 },
            null,
            null,
        ));
    }
    {
        var q: Query = undefined;
        try q.initSource(
            a,
            .{ .flags = .{ .inputs = &.{"ci/fixtures/parquet/union_ann_v2_dual.parquet"}, .filter = "js = 'id'" } },
            null,
            .{ .workers = 1 },
            null,
            null,
        );
        defer q.deinit();
        var aw: std.Io.Writer.Allocating = .init(a);
        defer aw.deinit();
        var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
        _ = try q.run(a, sink.sink());
    }

    // 9. A column that has NULL on one side only is nullable, of whatever type, and signed INT8..64 widen to BIGINT
    //    (INT64) both in written Parquet schema and in outer arithmetic.
    {
        const req_fields = [_]C.Field{
            .{ .name = "i8", .meaning = C.Meaning.int8, .nullable = false },
            .{ .name = "i16", .meaning = C.Meaning.int16, .nullable = false },
            .{ .name = "i32", .meaning = C.Meaning.int32, .nullable = false },
            .{ .name = "fl", .meaning = C.Meaning.float32, .nullable = false },
            .{ .name = "u32", .meaning = C.Meaning.uint32, .nullable = false },
            .{ .name = "js", .meaning = .json, .nullable = false },
        };
        const opt_fields = [_]C.Field{
            .{ .name = "i8", .meaning = C.Meaning.int8, .nullable = true },
            .{ .name = "i16", .meaning = C.Meaning.int16, .nullable = true },
            .{ .name = "i32", .meaning = C.Meaning.int32, .nullable = true },
            .{ .name = "fl", .meaning = C.Meaning.float32, .nullable = true },
            .{ .name = "u32", .meaning = C.Meaning.uint32, .nullable = true },
            .{ .name = "js", .meaning = .json, .nullable = true },
        };
        const v_i8 = [_]i64{7};
        const v_i16 = [_]i64{300};
        const v_i32 = [_]i64{std.math.maxInt(i32)};
        const v_fl = [_]f64{1.5};
        const v_u32 = [_]i64{42};
        const v_js = [_]C.Text{"{\"ok\":true}"};
        const one_tile: C.Tile = .{
            .len = 1,
            .columns = &.{
                .{ .data = .{ .int = &v_i8 } },
                .{ .data = .{ .int = &v_i16 } },
                .{ .data = .{ .int = &v_i32 } },
                .{ .data = .{ .double = &v_fl } },
                .{ .data = .{ .int = &v_u32 } },
                .{ .data = .{ .bytes = &v_js } },
            },
        };
        try writeParquetFile(a, tmp.dir, "setops_req.parquet", &req_fields, one_tile);
        try writeParquetFile(a, tmp.dir, "setops_opt.parquet", &opt_fields, one_tile);
        const req_path = try tmp.dir.realPathFileAlloc(futex_io, "setops_req.parquet", a);
        defer a.free(req_path);
        const opt_path = try tmp.dir.realPathFileAlloc(futex_io, "setops_opt.parquet", a);
        defer a.free(opt_path);
        const null_tile: C.Tile = .{ .len = 1, .columns = &.{
            .{ .valid = &.{0}, .data = .{ .int = &.{0} } },
            .{ .valid = &.{0}, .data = .{ .int = &.{0} } },
            .{ .valid = &.{0}, .data = .{ .int = &.{0} } },
            .{ .valid = &.{0}, .data = .{ .double = &.{0} } },
            .{ .valid = &.{0}, .data = .{ .int = &.{0} } },
            .{ .valid = &.{0}, .data = .{ .bytes = &.{""} } },
        } };
        try writeParquetFile(a, tmp.dir, "setops_null.parquet", &opt_fields, null_tile);
        const null_path = try tmp.dir.realPathFileAlloc(futex_io, "setops_null.parquet", a);
        defer a.free(null_path);

        inline for ([_][]const u8{
            "SELECT fl FROM '{s}' UNION ALL SELECT fl FROM '{s}'",
            "SELECT u32 FROM '{s}' UNION ALL SELECT u32 FROM '{s}'",
            "SELECT js FROM '{s}' UNION ALL SELECT js FROM '{s}'",
        }) |tmpl| {
            for ([_][2][]const u8{ .{ req_path, req_path }, .{ req_path, null_path }, .{ null_path, req_path } }) |sides| {
                const sql = try std.fmt.allocPrint(a, tmpl, .{ sides[0], sides[1] });
                defer a.free(sql);
                const rows = try runJsonl(a, sql, 1);
                defer a.free(rows);
                const has_null = sides[0].ptr == null_path.ptr or sides[1].ptr == null_path.ptr;
                try t.expectEqual(@intFromBool(has_null), std.mem.count(u8, rows, "null"));
                try t.expectEqual(2, std.mem.count(u8, rows, "\n"));
                const out = try runParquet(a, sql, false, 1);
                defer a.free(out.bytes);
                var meta = try metadata.open(a, out.bytes);
                defer meta.deinit(a);
                try t.expectEqual(@as(schema.FieldRepetitionType, if (has_null) .OPTIONAL else .REQUIRED), meta.schema.items[1].repetition_type.?);
            }
        }

        // Signed INT8..64 widen to INT64 (BIGINT) in -o schema and outer arithmetic (no i32 overflow).
        inline for ([_][]const u8{
            "SELECT i32 AS x FROM '{s}' UNION ALL SELECT i32 AS x FROM '{s}'",
            "SELECT i16 AS x FROM '{s}' UNION ALL SELECT i8 AS x FROM '{s}'",
            "SELECT NULL AS x FROM '{s}' UNION ALL SELECT i8 AS x FROM '{s}'",
        }) |tmpl| {
            const sql = try std.fmt.allocPrint(a, tmpl, .{ req_path, opt_path });
            defer a.free(sql);
            const out = try runParquet(a, sql, false, 1);
            defer a.free(out.bytes);
            var meta = try metadata.open(a, out.bytes);
            defer meta.deinit(a);
            try t.expectEqual(schema.Type.INT64, meta.schema.items[1].type.?);
        }
        {
            const sql = try std.fmt.allocPrint(
                a,
                "SELECT x + 1 AS ans FROM (SELECT i32 AS x FROM '{s}' UNION ALL SELECT i32 AS x FROM '{s}') t",
                .{ req_path, opt_path },
            );
            defer a.free(sql);
            const got = try runJsonl(a, sql, 1);
            defer a.free(got);
            try t.expectEqualStrings("{\"ans\":2147483648}\n{\"ans\":2147483648}\n", got);
        }
    }
}

test "engine types: a frame that reaches past the last finite DATE only holds at infinity" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const inf = std.math.maxInt(i32);
    const fields: C.Schema = &.{
        .{ .name = "k", .meaning = C.Meaning.int64 },
        .{ .name = "d", .meaning = .date },
    };
    try writeParquetFile(a, tmp.dir, "days.parquet", fields, .{ .len = 4, .columns = &.{
        .{ .data = .{ .int = &.{ 1, 2, 3, 4 } } },
        .{ .data = .{ .int = &.{ -inf, inf, inf, inf - 1 } } },
    } });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "days.parquet", a);
    const sql = try std.fmt.allocPrint(a, "SELECT count(*) OVER (ORDER BY d RANGE BETWEEN 0 PRECEDING AND 1 FOLLOWING) AS n FROM '{s}'", .{path});
    const ends = try std.mem.concat(a, u8, &.{ sql, " WHERE k < 4 ORDER BY d" });
    try t.expectEqualStrings("{\"n\":1}\n{\"n\":2}\n{\"n\":2}\n", try runJsonl(a, ends, 1));
    try t.expectError(error.WindowRangeOverflow, runJsonl(a, sql, 1));

    try writeParquetFile(a, tmp.dir, "early.parquet", fields, .{ .len = 3, .columns = &.{
        .{ .data = .{ .int = &.{ 1, 2, 3 } } },
        .{ .data = .{ .int = &.{ -inf - 1, -inf, -inf + 1 } } },
    } });
    const early = try tmp.dir.realPathFileAlloc(futex_io, "early.parquet", a);
    const following = "SELECT count(*) OVER (ORDER BY d RANGE BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING) FROM '{s}'";
    try t.expectError(error.WindowRangeOverflow, runJsonl(a, try std.fmt.allocPrint(a, following, .{early}), 1));
}

test "engine types: functions of time, DATE +/- int, Column +/- INTERVAL, and INT96" {
    const t = std.testing;
    const a = t.allocator;
    const eval_table = @import("meaning/eval_table.zig");
    const calendar = @import("../core/expr/calendar.zig");
    const rows_mod = @import("work/rows.zig");

    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(512 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const ts_us_m: C.Meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } };
    const ts_utc_m: C.Meaning = .{ .timestamp = .{ .unit = .micros, .utc = true } };
    const ts_ms_m: C.Meaning = .{ .timestamp = .{ .unit = .millis, .utc = false } };
    const ts_ns_m: C.Meaning = .{ .timestamp = .{ .unit = .nanos, .utc = false } };
    const ts_ns_utc_m: C.Meaning = .{ .timestamp = .{ .unit = .nanos, .utc = true } };
    const fields = [_]C.Field{
        .{ .name = "d", .meaning = .date, .nullable = true },
        .{ .name = "d2", .meaning = .date, .nullable = true },
        .{ .name = "ts", .meaning = ts_us_m, .nullable = true },
        .{ .name = "tz", .meaning = ts_utc_m, .nullable = true },
        .{ .name = "ts_ms", .meaning = ts_ms_m, .nullable = true },
        .{ .name = "ts_ns", .meaning = ts_ns_m, .nullable = true },
        .{ .name = "tz_ns", .meaning = ts_ns_utc_m, .nullable = true },
        .{ .name = "i96", .meaning = .int96, .nullable = true },
        .{ .name = "i32_v", .meaning = C.Meaning.int32, .nullable = true },
        .{ .name = "i64_v", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "yr", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "mo", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "dy", .meaning = C.Meaning.int64, .nullable = true },
    };
    const Opened = struct {
        fn describe(_: ?*anyopaque, alloc: std.mem.Allocator, _: []const u8) anyerror!C.Source {
            return .{ .name = "t", .schema = try alloc.dupe(C.Field, &fields), .versions = &.{"1"}, .replayable = true };
        }
    };

    // Row 0: 2020-01-31 / 2020-01-31 12:34:56.789012 (finite leap year)
    // Row 1: 2000-02-29 / pre-epoch -1 us / -500 ns (edge + leap day)
    // Row 2: +infinity DATE/TIMESTAMP, out-of-range INT96
    // Row 3: NULL in every column
    const d_2020_01_31 = try calendar.makeDate(2020, 1, 31);
    const d_2000_02_29 = try calendar.makeDate(2000, 2, 29);
    const ts_2020_01_31: i64 = d_2020_01_31 * std.time.us_per_day + (12 * 3600 + 34 * 60 + 56) * std.time.us_per_s + 789_012;
    const ts_ms_0: i64 = @divFloor(ts_2020_01_31, 1000);
    const ts_ns_0: i64 = ts_2020_01_31 * 1000 + 345;
    const i96_0: i128 = @as(i128, ts_2020_01_31) * 1000 + 678;
    const i96_oor: i128 = @as(i128, std.math.maxInt(i64)) * 2000;

    var d_vals = [_]i64{ d_2020_01_31, d_2000_02_29, std.math.maxInt(i32), 0 };
    var d2_vals = [_]i64{ d_2020_01_31 + 10, d_2000_02_29 - 3, -std.math.maxInt(i32), 0 };
    var ts_vals = [_]i64{ ts_2020_01_31, -1, std.math.maxInt(i64), 0 };
    var tz_vals = [_]i64{ ts_2020_01_31, -1, -std.math.maxInt(i64), 0 };
    var ts_ms_vals = [_]i64{ ts_ms_0, -1, std.math.maxInt(i64), 0 };
    var ts_ns_vals = [_]i64{ ts_ns_0, -500, std.math.maxInt(i64), 0 };
    var tz_ns_vals = [_]i64{ ts_ns_0, -1, std.math.maxInt(i64), 0 };
    var i96_vals = [_]i128{ i96_0, i96_0 - 1_000_000_000, i96_oor, 0 };
    var i32_vals = [_]i64{ 18292, -1, 0, 0 };
    var i64_vals = [_]i64{ 1_580_474_096_789, -1, 0, 0 };
    var yr_vals = [_]i64{ 2020, 2000, 2021, 0 };
    var mo_vals = [_]i64{ 1, 2, 2, 0 };
    var dy_vals = [_]i64{ 31, 29, 29, 0 }; // row 2: invalid 2021-02-29
    const v3 = [_]u64{0b0111};
    const tile_all = [_]C.Column{
        .{ .valid = &v3, .data = .{ .int = &d_vals } },
        .{ .valid = &v3, .data = .{ .int = &d2_vals } },
        .{ .valid = &v3, .data = .{ .int = &ts_vals } },
        .{ .valid = &v3, .data = .{ .int = &tz_vals } },
        .{ .valid = &v3, .data = .{ .int = &ts_ms_vals } },
        .{ .valid = &v3, .data = .{ .int = &ts_ns_vals } },
        .{ .valid = &v3, .data = .{ .int = &tz_ns_vals } },
        .{ .valid = &v3, .data = .{ .wide = &i96_vals } },
        .{ .valid = &v3, .data = .{ .int = &i32_vals } },
        .{ .valid = &v3, .data = .{ .int = &i64_vals } },
        .{ .valid = &v3, .data = .{ .int = &yr_vals } },
        .{ .valid = &v3, .data = .{ .int = &mo_vals } },
        .{ .valid = &v3, .data = .{ .int = &dy_vals } },
    };

    const keep_01 = [_]u64{0b1011}; // rows 0, 1, 3 (skips row 2 invalid make_date/INT96 oor)
    const keep_all = [_]u64{0b1111};
    const scratch: C.Lease = .{ .allocator = aa, .bytes = 1 << 20 };

    // 1. The values of rows 0 to 3, and of all but row 2 where that is an error.
    try expectShown(aa, parse, &fields, &tile_all, 0b1111,
        \\DATE '2024-02-29' => DATE 19782 19782 19782 19782
        \\TIMESTAMP '2024-02-29 12:34:56.789012' => TIMESTAMP(micros) 1709210096789012 1709210096789012 1709210096789012 1709210096789012
        \\TRY_CAST('not-a-date' AS DATE) => DATE NULL NULL NULL NULL
        \\TRY_CAST('not-a-ts' AS TIMESTAMP) => TIMESTAMP(micros) NULL NULL NULL NULL
        \\make_date(i32_v) => DATE 18292 -1 0 NULL
        \\make_date(2024, 2, 29) => DATE 19782 19782 19782 19782
        \\make_date(yr, NULL, dy) => DATE NULL NULL NULL NULL
        \\epoch_ms(i64_v) => TIMESTAMP(micros) 1580474096789000 -1000 0 NULL
        \\epoch(d) => DOUBLE 1580428800 951782400 NULL NULL
        \\epoch(ts) => DOUBLE 1580474096.789012 -0.000001 NULL NULL
        \\epoch(tz) => DOUBLE 1580474096.789012 -0.0000009999999999999159 NULL NULL
        \\epoch(ts_ms) => DOUBLE 1580474096.789 -0.001 NULL NULL
        \\epoch(ts_ns) => DOUBLE 1580474096.789012 -0.000001 NULL NULL
        \\epoch_ms(d) => BIGINT 1580428800000 951782400000 NULL NULL
        \\epoch_us(d) => BIGINT 1580428800000000 951782400000000 NULL NULL
        \\epoch_ns(d) => BIGINT 1580428800000000000 951782400000000000 NULL NULL
        \\epoch_ms(ts_ns) => BIGINT 1580474096789 0 NULL NULL
        \\epoch_us(ts_ns) => BIGINT 1580474096789012 -1 NULL NULL
        \\epoch_ns(ts_ns) => BIGINT 1580474096789012345 -500 NULL NULL
        \\date_part('year', d) => BIGINT 2020 2000 NULL NULL
        \\date_part('epoch', tz) => DOUBLE 1580474096.789012 -0.0000009999999999999159 NULL NULL
        \\year(ts) => BIGINT 2020 1969 NULL NULL
        \\EXTRACT(week FROM d) => BIGINT 5 9 NULL NULL
        \\date_part('nanosecond', ts_ns) => BIGINT 56789012345 59999999500 NULL NULL
        \\date_part('nanosecond', i96) => BIGINT 56789012678 55789012678 49551614000 NULL
        \\date_part('microsecond', ts_ns) => BIGINT 56789012 59999999 NULL NULL
        \\date_trunc('month', d) => TIMESTAMP(micros) 1577836800000000 949363200000000 9223372036854775807 NULL
        \\date_trunc('week', ts) => TIMESTAMP(micros) 1580083200000000 -259200000000 9223372036854775807 NULL
        \\date_trunc('hour', tz) => TIMESTAMP(micros, UTC) 1580472000000000 -3600000000 -9223372036854775807 NULL
        \\date_trunc('second', ts_ns) => TIMESTAMP(micros) 1580474096000000 -1000000 9223372036854775807 NULL
        \\date_diff('day', d, d2) => BIGINT 10 -3 NULL NULL
        \\date_diff('month', d, ts) => BIGINT 0 -362 NULL NULL
        \\date_diff('second', ts, ts_ns) => BIGINT 0 0 NULL NULL
        \\dayname(d) => VARCHAR 'Friday' 'Tuesday' NULL NULL
        \\monthname(ts) => VARCHAR 'January' 'December' NULL NULL
        \\last_day(d) => DATE 18292 11016 NULL NULL
        \\last_day(tz) => DATE 18292 -1 NULL NULL
        \\strftime(d, '%Y-%m-%d %a %B %V %G') => VARCHAR '2020-01-31 Fri January 05 2020' '2000-02-29 Tue February 09 2000' 'infinity' NULL
        \\strftime(tz, '%Y-%m-%d %H:%M:%S.%f %Z') => VARCHAR '2020-01-31 12:34:56.789012 UTC' '1969-12-31 23:59:59.999999 UTC' '-infinity' NULL
        \\d + 5 => BIGINT 18297 11021 2147483652 NULL
        \\5 + d => BIGINT 18297 11021 2147483652 NULL
        \\d - 5 => BIGINT 18287 11011 2147483642 NULL
        \\d2 - d => BIGINT 10 -3 -4294967294 NULL
        \\d + NULL => BIGINT NULL NULL NULL NULL
    );
    try expectShown(aa, parse, &fields, &tile_all, 0b1011,
        \\make_date(yr, mo, dy) => DATE 18292 11016 NULL
        \\epoch(i96) => DOUBLE 1580474096.789012 1580474095.789012 NULL
        \\epoch_ms(i96) => BIGINT 1580474096789 1580474095789 NULL
        \\epoch_us(i96) => BIGINT 1580474096789012 1580474095789012 NULL
        \\epoch_ns(i96) => BIGINT 1580474096789012678 1580474095789012678 NULL
        \\date_part('doy', i96) => BIGINT 31 31 NULL
        \\date_trunc('day', i96) => TIMESTAMP(micros) 1580428800000000 1580428800000000 NULL
        \\date_diff('hour', i96, ts) => BIGINT 0 -439021 NULL
        \\dayname(i96) => VARCHAR 'Friday' 'Friday' NULL
        \\last_day(i96) => DATE 18292 18292 NULL
        \\strftime(i96, '%Y-%m-%d %T.%n') => VARCHAR '2020-01-31 12:34:56.789012678' '2020-01-31 12:34:55.789012678' NULL
    );

    // 2. Column ± INTERVAL (DuckDB calendar semantics: months clamped, leap days, infinities, UTC/NS preserved).
    {
        const iv_cases = [_]struct { sql: []const u8, want_m: C.Meaning, r0: i64, r1: i64, r2: i64 }{
            .{
                .sql = "SELECT d + INTERVAL '1' MONTH AS r FROM t",
                .want_m = ts_us_m,
                .r0 = (try calendar.makeDate(2020, 2, 29)) * std.time.us_per_day,
                .r1 = (try calendar.makeDate(2000, 3, 29)) * std.time.us_per_day,
                .r2 = std.math.maxInt(i64),
            },
            .{
                .sql = "SELECT INTERVAL '1' MONTH + d AS r FROM t",
                .want_m = ts_us_m,
                .r0 = (try calendar.makeDate(2020, 2, 29)) * std.time.us_per_day,
                .r1 = (try calendar.makeDate(2000, 3, 29)) * std.time.us_per_day,
                .r2 = std.math.maxInt(i64),
            },
            .{
                .sql = "SELECT d + INTERVAL '1' YEAR - INTERVAL '1' DAY AS r FROM t",
                .want_m = ts_us_m,
                .r0 = (try calendar.makeDate(2021, 1, 30)) * std.time.us_per_day,
                .r1 = (try calendar.makeDate(2001, 2, 27)) * std.time.us_per_day,
                .r2 = std.math.maxInt(i64),
            },
            .{
                .sql = "SELECT ts - INTERVAL '1.5' SECOND AS r FROM t",
                .want_m = ts_us_m,
                .r0 = ts_2020_01_31 - 1_500_000,
                .r1 = -1_500_001,
                .r2 = std.math.maxInt(i64),
            },
            .{
                .sql = "SELECT tz + INTERVAL '1' MONTH AS r FROM t",
                .want_m = ts_utc_m,
                .r0 = (try calendar.makeDate(2020, 2, 29)) * std.time.us_per_day + (12 * 3600 + 34 * 60 + 56) * std.time.us_per_s + 789_012,
                .r1 = (try calendar.makeDate(1970, 1, 31)) * std.time.us_per_day + (23 * 3600 + 59 * 60 + 59) * std.time.us_per_s + 999_999,
                .r2 = -std.math.maxInt(i64),
            },
            .{
                .sql = "SELECT ts_ns + INTERVAL '1' DAY AS r FROM t",
                .want_m = ts_ns_m,
                .r0 = ts_ns_0 + calendar.ns_per_day,
                .r1 = -500 + calendar.ns_per_day,
                .r2 = std.math.maxInt(i64),
            },
        };
        for (iv_cases) |ic| {
            var p: Programs = .{ .arena = aa, .parse = parse };
            const bound = try bind.bind(aa, &p, .{ .describe = Opened.describe }, ic.sql, .{});
            const pid = bound.relations[1].does.rows.project.?[0];
            const prog = p.of(pid);
            try t.expect(prog.field.meaning.eql(ic.want_m));

            const src_cols = bound.relations[0].does.source.columns;
            const tile_cols = try aa.alloc(C.Column, src_cols.len);
            for (src_cols, tile_cols) |cid, *dst| dst.* = tile_all[cid.column.id.index()];
            const scol = try p.evaluator().eval(pid, .{ .len = 4, .keep = &keep_all, .columns = tile_cols }, scratch);
            try t.expectEqual(ic.r0, rows_mod.value(scol, 0).?.int);
            try t.expectEqual(ic.r1, rows_mod.value(scol, 1).?.int);
            try t.expectEqual(ic.r2, rows_mod.value(scol, 2).?.int);
            try t.expectEqual(@as(?rows_mod.Value, null), rows_mod.value(scol, 3));
        }
    }

    // 3. Direct eval_table.bindBinOp contract for window RANGE bounds (DATE/TIMESTAMP ± INTERVAL, DATE ± integer).
    {
        const b_iv = eval_table.bindBinOp(.add, .{ .meaning = .date }, .{
            .meaning = .interval,
            .interval_lit = .{ .months = 1, .days = 0, .micros = 0 },
        }).?;
        try t.expect(b_iv.meaning.eql(ts_us_m));
        const b_di = eval_table.bindBinOp(.add, .{ .meaning = .date }, .{ .meaning = C.Meaning.int64 }).?;
        try t.expect(b_di.meaning.eql(eval_table.date_arith_result_meaning));
    }

    // 4. Bind-time and row-level refusals (invalid intervals, invalid dates, INT96 out of range, TIMESTAMPTZ_NS).
    for ([_][]const u8{
        "SELECT INTERVAL '1' DAY AS r FROM t",
        "SELECT i64_v + INTERVAL '1' DAY AS r FROM t",
        "SELECT INTERVAL '1' DAY - d AS r FROM t",
        "SELECT tz_ns + INTERVAL '1' DAY AS r FROM t",
    }) |bad_iv| {
        var p: Programs = .{ .arena = aa, .parse = parse };
        try t.expectError(error.IntervalNotSupported, bind.bind(aa, &p, .{ .describe = Opened.describe }, bad_iv, .{}));
    }
    for ([_][]const u8{
        "SELECT 5 - d AS r FROM t",
        "SELECT make_date(i64_v) AS r FROM t",
        "SELECT make_date(CAST(i32_v AS BIGINT)) AS r FROM t",
        "SELECT date_part('year', tz_ns) AS r FROM t",
        "SELECT date_trunc('day', tz_ns) AS r FROM t",
        "SELECT epoch(tz_ns) AS r FROM t",
        "SELECT strftime(ts_ns, '%Y') AS r FROM t",
        "SELECT -d AS r FROM t",
        "SELECT -ts AS r FROM t",
        "SELECT -DATE '1970-01-02' AS r FROM t",
        "SELECT -CAST('1970-01-02' AS DATE) AS r FROM t",
        "SELECT -TIMESTAMP '2020-01-31 12:34:56' AS r FROM t",
        "SELECT -TRY_CAST('bad' AS DATE) AS r FROM t",
        "SELECT -TRY_CAST('bad' AS TIMESTAMP) AS r FROM t",
        "SELECT -(d + INTERVAL '1' DAY) AS r FROM t",
    }) |bad_ty| {
        var p: Programs = .{ .arena = aa, .parse = parse };
        try t.expectError(error.TypeMismatch, bind.bind(aa, &p, .{ .describe = Opened.describe }, bad_ty, .{}));
    }
    {
        var p: Programs = .{ .arena = aa, .parse = parse };
        try t.expectError(error.UnknownFunction, bind.bind(aa, &p, .{ .describe = Opened.describe }, "SELECT make_timestamp(0) AS r FROM t", .{}));
    }
    // OOM during strftime format compilation must propagate OutOfMemory, never fall back to IntervalNotSupported.
    {
        const sql = "SELECT strftime(d + INTERVAL '1' DAY, '%Y-%m-%d') AS r FROM t";
        var probe: std.testing.FailingAllocator = .init(t.allocator, .{});
        {
            var arena_probe: std.heap.ArenaAllocator = .init(probe.allocator());
            defer arena_probe.deinit();
            var p: Programs = .{ .arena = arena_probe.allocator(), .parse = parse };
            _ = try bind.bind(arena_probe.allocator(), &p, .{ .describe = Opened.describe }, sql, .{});
        }
        const total_allocs = probe.alloc_index;
        var saw_oom = false;
        for (0..total_allocs) |fail_at| {
            var fa: std.testing.FailingAllocator = .init(t.allocator, .{ .fail_index = fail_at });
            var arena_fa: std.heap.ArenaAllocator = .init(fa.allocator());
            defer arena_fa.deinit();
            var p: Programs = .{ .arena = arena_fa.allocator(), .parse = parse };
            const res = bind.bind(arena_fa.allocator(), &p, .{ .describe = Opened.describe }, sql, .{});
            if (res) |_| {} else |err| {
                try t.expectEqual(error.OutOfMemory, err);
                saw_oom = true;
            }
        }
        try t.expect(saw_oom);
    }
    // Row 2 faults on make_date(2021, 2, 29) and INT96 out-of-range; masked out on keep_01.
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "SELECT make_date(yr, mo, dy) AS r FROM t", .err = error.DateOutOfRange },
        .{ .sql = "SELECT date_part('year', i96) AS r FROM t", .err = error.Int96DatePartOutOfRange },
        .{ .sql = "SELECT date_trunc('day', i96) AS r FROM t", .err = error.Int96DateTruncOutOfRange },
        .{ .sql = "SELECT strftime(i96, '%Y') AS r FROM t", .err = error.Int96StrftimeOutOfRange },
        .{ .sql = "SELECT date_diff('day', i96, d) AS r FROM t", .err = error.Int96DateDiffOutOfRange },
        .{ .sql = "SELECT dayname(i96) AS r FROM t", .err = error.Int96DateNameOutOfRange },
        .{ .sql = "SELECT epoch(i96) AS r FROM t", .err = error.Int96EpochOutOfRange },
        .{ .sql = "SELECT epoch_ns(i96) AS r FROM t", .err = error.Int96EpochNsOutOfRange },
    }) |fc| {
        var p: Programs = .{ .arena = aa, .parse = parse };
        const bound = try bind.bind(aa, &p, .{ .describe = Opened.describe }, fc.sql, .{});
        const pid = bound.relations[1].does.rows.project.?[0];
        const src_cols = bound.relations[0].does.source.columns;
        const tile_cols = try aa.alloc(C.Column, src_cols.len);
        for (src_cols, tile_cols) |cid, *dst| dst.* = tile_all[cid.column.id.index()];
        _ = try p.evaluator().eval(pid, .{ .len = 4, .keep = &keep_01, .columns = tile_cols }, scratch);
        try t.expectError(fc.err, p.evaluator().eval(pid, .{ .len = 4, .keep = &keep_all, .columns = tile_cols }, scratch));
        const fail = (try p.firstFailure(pid, .{ .len = 4, .keep = &keep_all, .columns = tile_cols }, scratch)).?;
        try t.expectEqual(@as(usize, 2), fail.row);
        try t.expectEqual(fc.err, fail.err);
    }

    // 5. Shared `calendar.temporalCast` edge vectors (infinities, TIMESTAMPTZ_NS floor vs TIMESTAMP_NS round, overflows).
    try t.expectEqual(@as(i64, std.math.maxInt(i32)), try calendar.temporalCast(true, .ts_us, null, false, std.math.maxInt(i64)));
    try t.expectEqual(@as(i64, -std.math.maxInt(i64)), try calendar.temporalCast(false, .date, null, false, -std.math.maxInt(i32)));
    try t.expectEqual(@as(i64, -1), try calendar.temporalCast(true, .ts_ns, null, true, -1)); // TIMESTAMPTZ_NS floors -1 ns -> 1969-12-31
    try t.expectEqual(@as(i64, 0), try calendar.temporalCast(true, .ts_ns, null, false, -1)); // TIMESTAMP_NS rounds -1 ns -> 0 us -> 1970-01-01
    try t.expectError(error.ConversionOutOfRange, calendar.temporalCast(false, .ts_ms, null, false, std.math.maxInt(i64) - 1));
}

test "types: coalesce takes the first value that is there, in the type of all, and works out no more than it needs" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const fields = [_]C.Field{
        .{ .name = "u32", .meaning = .uint32, .nullable = true },
        .{ .name = "i32", .meaning = .int32, .nullable = true },
        .{ .name = "i64", .meaning = .int64, .nullable = true },
        .{ .name = "f64", .meaning = .float64, .nullable = true },
        .{ .name = "z", .meaning = .int64, .nullable = true },
        .{ .name = "s", .meaning = .text, .nullable = true },
        .{ .name = "s2", .meaning = .text, .nullable = true },
    };
    const columns = [_]C.Column{
        .{ .valid = &.{0b0101}, .data = .{ .int = &.{ std.math.maxInt(u32), 9, 7, 9 } } },
        .{ .valid = &.{0b0011}, .data = .{ .int = &.{ 1, -5, 9, 9 } } },
        .{ .valid = &.{0b0110}, .data = .{ .int = &.{ 9, 10, -3, 9 } } },
        .{ .valid = &.{0b0101}, .data = .{ .double = &.{ 1.5, 9, std.math.nan(f64), 9 } } },
        .{ .valid = &.{0b0111}, .data = .{ .int = &.{ 0, 0, 2, 9 } } },
        .{ .valid = &.{0b0101}, .data = .{ .bytes = &.{ "a", "no", "", "no" } } },
        .{ .valid = &.{0b0110}, .data = .{ .bytes = &.{ "no", "b", "c", "no" } } },
    };
    // As DuckDB answers.
    try expectShown(arena.allocator(), parse, &fields, &columns, 0b1111,
        \\coalesce(i32, i64) => BIGINT 1 -5 -3 NULL
        \\coalesce(i64, i32) => BIGINT 1 10 -3 NULL
        \\coalesce(i64, 0) => BIGINT 0 10 -3 0
        \\coalesce(u32, i64) => BIGINT 4294967295 10 7 NULL
        \\coalesce(u32, i32) => BIGINT 4294967295 -5 7 NULL
        \\coalesce(i64, i32, u32) => BIGINT 1 10 -3 NULL
        \\coalesce(u32, f64) => DOUBLE 4294967295 NULL 7 NULL
        \\coalesce(f64, u32) => DOUBLE 1.5 NULL nan NULL
        \\coalesce(u32, 0.5e0) => DOUBLE 4294967295 0.5 7 0.5
        \\coalesce(f64, 1.5) => DOUBLE 1.5 1.5 nan 1.5
        \\coalesce(s, s2) => VARCHAR 'a' 'b' '' NULL
        \\coalesce(s2, s) => VARCHAR 'a' 'b' 'c' NULL
        \\coalesce(s, 'x') => VARCHAR 'a' 'x' '' 'x'
        \\coalesce(i32, 10 // z) => BIGINT 1 -5 5 NULL
        \\u32 + i64 => BIGINT NULL NULL 4 NULL
        \\u32 * 0.5e0 => DOUBLE 2147483647.5 NULL 3.5 NULL
    );
}

test "engine types: functions of text and regex, dictionary memoization, refusals, firstFailure, and OOM propagation" {
    const t = std.testing;
    const rows_mod = @import("work/rows.zig");

    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(256 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const fields = [_]C.Field{
        .{ .name = "s", .meaning = .text, .nullable = true },
        .{ .name = "s2", .meaning = .text, .nullable = true },
        .{ .name = "b", .meaning = .{ .binary = .{} }, .nullable = true },
        .{ .name = "j", .meaning = .json, .nullable = true },
        .{ .name = "u", .meaning = .uuid, .nullable = true },
        .{ .name = "cp", .meaning = C.Meaning.int32, .nullable = true },
        .{ .name = "i64_v", .meaning = C.Meaning.int64, .nullable = true },
    };
    const Opened = struct {
        fn describe(_: ?*anyopaque, alloc: std.mem.Allocator, _: []const u8) anyerror!C.Source {
            return .{ .name = "t", .schema = try alloc.dupe(C.Field, &fields), .versions = &.{"1"}, .replayable = true };
        }
    };

    var s_vals = [_]C.Text{ "  héllo wörld  ", "foo_123_bar", "\u{a0}straße\u{3000}", "" };
    var s2_vals = [_]C.Text{ "a,b,c", "日本語😀", "ȺȺ", "" };
    var b_vals = [_]C.Text{ "hello", "é日本", "\xff\x80", "" }; // row 2: invalid UTF-8
    var j_vals = [_]C.Text{ "{\"a\":1}", "[]", "null", "" };
    var u_vals = [_]C.Text{ "0123456789abcdef", "0123456789abcdef", "0123456789abcdef", "" };
    var cp_vals = [_]i64{ 65, 0x20AC, 0xD800, 0 }; // row 2: invalid surrogate
    var i64_vals = [_]i64{ 65, 66, 67, 0 };
    const v3 = [_]u64{0b0111};
    const dict_codes = [_]u32{ 0, 1, 2, 0 };
    const tile_all = [_]C.Column{
        .{ .valid = &v3, .data = .{ .dictionary = .{ .values = .{ .bytes = &s_vals }, .codes = &dict_codes } } },
        .{ .valid = &v3, .data = .{ .bytes = &s2_vals } },
        .{ .valid = &v3, .data = .{ .bytes = &b_vals } },
        .{ .valid = &v3, .data = .{ .bytes = &j_vals } },
        .{ .valid = &v3, .data = .{ .bytes = &u_vals } },
        .{ .valid = &v3, .data = .{ .int = &cp_vals } },
        .{ .valid = &v3, .data = .{ .int = &i64_vals } },
    };
    const keep_01 = [_]u64{0b1011};
    const keep_all = [_]u64{0b1111};
    const scratch: C.Lease = .{ .allocator = aa, .bytes = 1 << 20 };

    // 1. The values of rows 0 to 3, and of all but row 2 where that is an error.
    try expectShown(aa, parse, &fields, &tile_all, 0b1111,
        \\s || '-' || s2 => VARCHAR '  héllo wörld  -a,b,c' 'foo_123_bar-日本語😀' '\u{a0}straße\u{3000}-ȺȺ' NULL
        \\j || s => VARCHAR '{"a":1}  héllo wörld  ' '[]foo_123_bar' 'null\u{a0}straße\u{3000}' NULL
        \\concat_ws('|', s, s2, 'end') => VARCHAR '  héllo wörld  |a,b,c|end' 'foo_123_bar|日本語😀|end' '\u{a0}straße\u{3000}|ȺȺ|end' 'end'
        \\concat_ws(',', CAST(NULL AS VARCHAR), s) => VARCHAR '  héllo wörld  ' 'foo_123_bar' '\u{a0}straße\u{3000}' ''
        \\strlen(s) => BIGINT 17 11 12 NULL
        \\strlen(b) => BIGINT 5 8 2 NULL
        \\length(s) => BIGINT 15 11 8 NULL
        \\length(s2) => BIGINT 5 4 2 NULL
        \\ascii(s2) => BIGINT 97 26085 570 NULL
        \\chr(ascii(s2)) => VARCHAR 'a' '日' 'Ⱥ' NULL
        \\decode(NULL) => VARCHAR NULL NULL NULL NULL
        \\strpos(s, 'ö') => BIGINT 10 0 0 NULL
        \\instr(s2, '日本') => BIGINT 0 1 0 NULL
        \\strpos(s, NULL) => BIGINT NULL NULL NULL NULL
        \\strpos(NULL, 'a') => BIGINT NULL NULL NULL NULL
        \\strpos(NULL, NULL) => BIGINT NULL NULL NULL NULL
        \\starts_with(s, '  h') => BOOLEAN true false false NULL
        \\prefix(s, 'foo') => BOOLEAN false true false NULL
        \\ends_with(s, 'bar') => BOOLEAN false true false NULL
        \\suffix(s2, 'c') => BOOLEAN true false false NULL
        \\contains(s, '123') => BOOLEAN false true false NULL
        \\starts_with(NULL, NULL) => BOOLEAN NULL NULL NULL NULL
        \\contains(s, NULL) => BOOLEAN NULL NULL NULL NULL
        \\substring(s, 3, 5) => VARCHAR 'héllo' 'o_123' 'traße' NULL
        \\substr(s, -5, -2) => VARCHAR 'wö' '12' 'st' NULL
        \\substring(s2, 2) => VARCHAR ',b,c' '本語😀' 'Ⱥ' NULL
        \\left(s2, 2) => VARCHAR 'a,' '日本' 'ȺȺ' NULL
        \\left(s2, -2) => VARCHAR 'a,b' '日本' '' NULL
        \\right(s2, 2) => VARCHAR ',c' '語😀' 'ȺȺ' NULL
        \\right(s2, -1) => VARCHAR ',b,c' '本語😀' 'Ⱥ' NULL
        \\upper(s) => VARCHAR '  HÉLLO WÖRLD  ' 'FOO_123_BAR' '\u{a0}STRAẞE\u{3000}' NULL
        \\ucase(s2) => VARCHAR 'A,B,C' '日本語😀' 'ȺȺ' NULL
        \\lower(s2) => VARCHAR 'a,b,c' '日本語😀' 'ⱥⱥ' NULL
        \\lcase(s) => VARCHAR '  héllo wörld  ' 'foo_123_bar' '\u{a0}straße\u{3000}' NULL
        \\trim(s) => VARCHAR 'héllo wörld' 'foo_123_bar' 'straße' NULL
        \\ltrim(s) => VARCHAR 'héllo wörld  ' 'foo_123_bar' 'straße\u{3000}' NULL
        \\rtrim(s) => VARCHAR '  héllo wörld' 'foo_123_bar' '\u{a0}straße' NULL
        \\replace(s, 'l', 'LL') => VARCHAR '  héLLLLo wörLLd  ' 'foo_123_bar' '\u{a0}straße\u{3000}' NULL
        \\lpad(s2, 8, '*-') => VARCHAR '*-*a,b,c' '*-*-日本語😀' '*-*-*-ȺȺ' NULL
        \\rpad(s2, 8, '日本') => VARCHAR 'a,b,c日本日' '日本語😀日本日本' 'ȺȺ日本日本日本' NULL
        \\split_part(s2, ',', 2) => VARCHAR 'b' '' '' NULL
        \\split_part(s2, '', -1) => VARCHAR 'c' '😀' 'Ⱥ' NULL
        \\repeat(s2, 2) => VARCHAR 'a,b,ca,b,c' '日本語😀日本語😀' 'ȺȺȺȺ' NULL
        \\repeat(s2, 0) => VARCHAR '' '' '' NULL
        \\regexp_replace(s, '[0-9]+', 'NUM', 'g') => VARCHAR '  héllo wörld  ' 'foo_NUM_bar' '\u{a0}straße\u{3000}' NULL
        \\regexp_replace(s, '([a-z]+)_([0-9]+)', '\2-\1') => VARCHAR '  héllo wörld  ' '123-foo_bar' '\u{a0}straße\u{3000}' NULL
        \\regexp_extract(s, '([a-z]+)_([0-9]+)', 2) => VARCHAR '' '123' '' NULL
        \\regexp_extract(s, 'HELLO', 0, 'i') => VARCHAR '' '' '' NULL
        \\regexp_matches(s, '[0-9]+') => BOOLEAN false true false NULL
        \\regexp_matches(s, 'foo|BAR', 'i') => BOOLEAN false true false NULL
        \\CAST(NULL AS VARCHAR) || s => VARCHAR NULL NULL NULL NULL
        \\s || CAST(NULL AS VARCHAR) => VARCHAR NULL NULL NULL NULL
    );
    try expectShown(aa, parse, &fields, &tile_all, 0b1011,
        \\chr(cp) => VARCHAR 'A' '€' NULL
        \\decode(b) => VARCHAR 'hello' 'é日本' NULL
    );

    // 2. Bind-time refusals (NULL || ..., UUID || s, contains(NULL, NULL), chr(i64), decode(text), concat_ws(NULL), invalid regex).
    for ([_][]const u8{
        "SELECT NULL || s AS r FROM t",
        "SELECT s || NULL AS r FROM t",
        "SELECT NULL || 1 AS r FROM t",
        "SELECT 1 || NULL AS r FROM t",
        "SELECT NULL || NULL AS r FROM t",
        "SELECT NULL || 1e0 AS r FROM t",
        "SELECT NULL || i64_v AS r FROM t",
        "SELECT i64_v || NULL AS r FROM t",
        "SELECT u || s AS r FROM t",
        "SELECT strlen(u) AS r FROM t",
        "SELECT contains(NULL, NULL) AS r FROM t",
        "SELECT chr(i64_v) AS r FROM t",
        "SELECT chr(NULL) AS r FROM t",
        "SELECT decode(s) AS r FROM t",
        "SELECT concat_ws(',', NULL, s) AS r FROM t",
        "SELECT regexp_extract(s, 'a', 10) AS r FROM t",
    }) |bad_ty| {
        var p: Programs = .{ .arena = aa, .parse = parse };
        try t.expectError(error.TypeMismatch, bind.bind(aa, &p, .{ .describe = Opened.describe }, bad_ty, .{}));
    }
    {
        var p: Programs = .{ .arena = aa, .parse = parse };
        try t.expectError(error.InvalidRegex, bind.bind(aa, &p, .{ .describe = Opened.describe }, "SELECT regexp_matches(s, '[unclosed') AS r FROM t", .{}));
    }
    for ([_][]const u8{
        "SELECT regexp_extract(s, 'HÉLLO', 0, 'i') AS r FROM t",
        "SELECT regexp_matches(s, 'STRASSE|STRAẞE', 'i') AS r FROM t",
    }) |non_ascii_re| {
        var p: Programs = .{ .arena = aa, .parse = parse };
        try t.expectError(error.UnsupportedRegex, bind.bind(aa, &p, .{ .describe = Opened.describe }, non_ascii_re, .{}));
    }

    // 3. Row-level faults & firstFailure row order (decode invalid UTF-8, chr invalid surrogate, lpad empty pad, repeat overflow).
    for ([_]struct { sql: []const u8, err: anyerror, row: usize }{
        .{ .sql = "SELECT decode(b) AS r FROM t", .err = error.DecodeInvalidUtf8, .row = 2 },
        .{ .sql = "SELECT chr(cp) AS r FROM t", .err = error.ConversionOutOfRange, .row = 2 },
        .{ .sql = "SELECT lpad(s2, 10, '') AS r FROM t", .err = error.InsufficientPadding, .row = 0 },
        .{ .sql = "SELECT repeat(s2, 2147483647) AS r FROM t", .err = error.ConversionOutOfRange, .row = 0 },
    }) |fc| {
        var p: Programs = .{ .arena = aa, .parse = parse };
        const bound = try bind.bind(aa, &p, .{ .describe = Opened.describe }, fc.sql, .{});
        const pid = bound.relations[1].does.rows.project.?[0];
        const src_cols = bound.relations[0].does.source.columns;
        const tile_cols = try aa.alloc(C.Column, src_cols.len);
        for (src_cols, tile_cols) |cid, *dst| dst.* = tile_all[cid.column.id.index()];
        if (fc.row == 2) {
            _ = try p.evaluator().eval(pid, .{ .len = 4, .keep = &keep_01, .columns = tile_cols }, scratch);
        }
        try t.expectError(fc.err, p.evaluator().eval(pid, .{ .len = 4, .keep = &keep_all, .columns = tile_cols }, scratch));
        const fail = (try p.firstFailure(pid, .{ .len = 4, .keep = &keep_all, .columns = tile_cols }, scratch)).?;
        try t.expectEqual(fc.row, fail.row);
        try t.expectEqual(fc.err, fail.err);
    }

    // 4. OOM during regex compilation must propagate OutOfMemory.
    for ([_][]const u8{
        "SELECT regexp_replace(s, '([a-z]+)_([0-9]+)', '\\2-\\1', 'g') AS r FROM t",
        "SELECT regexp_extract(s, '([a-z]+)_([0-9]+)', 1) AS r FROM t",
        "SELECT regexp_matches(s, '[a-z]+_[0-9]+') AS r FROM t",
    }) |re_sql| {
        var probe: std.testing.FailingAllocator = .init(t.allocator, .{});
        {
            var arena_probe: std.heap.ArenaAllocator = .init(probe.allocator());
            defer arena_probe.deinit();
            var p: Programs = .{ .arena = arena_probe.allocator(), .parse = parse };
            _ = try bind.bind(arena_probe.allocator(), &p, .{ .describe = Opened.describe }, re_sql, .{});
        }
        var saw_oom = false;
        for (0..probe.alloc_index) |fail_at| {
            var fa: std.testing.FailingAllocator = .init(t.allocator, .{ .fail_index = fail_at });
            var arena_fa: std.heap.ArenaAllocator = .init(fa.allocator());
            defer arena_fa.deinit();
            var p: Programs = .{ .arena = arena_fa.allocator(), .parse = parse };
            const res = bind.bind(arena_fa.allocator(), &p, .{ .describe = Opened.describe }, re_sql, .{});
            if (res) |_| {} else |err| {
                try t.expectEqual(error.OutOfMemory, err);
                saw_oom = true;
            }
        }
        try t.expect(saw_oom);
    }

    // 5. Pike-VM regex scratch is reused across all rows of a tile (never allocated per lane on the tile arena).
    //    1,024 distinct plain strings of 400 'x's + suffix against 'x{800}' would blow past 62 MiB if allocated per row;
    //    reusing one regex.Scratch per tile keeps all three regex functions well inside a 4 MiB scratch budget.
    {
        const n_rows: usize = 1024;
        const big_s = try aa.alloc(C.Text, n_rows);
        const prefix: [400]u8 = @splat('x');
        for (0..n_rows) |i| big_s[i] = try std.fmt.allocPrint(aa, "{s}_{d}", .{ &prefix, i });
        const big_keep: [n_rows / 64]u64 = @splat(~@as(u64, 0));
        const big_cols = [_]C.Column{.{ .data = .{ .bytes = big_s } }};
        const big_tile: C.Tile = .{ .len = n_rows, .keep = &big_keep, .columns = &big_cols };
        const budget = try t.allocator.alloc(u8, 4 * 1024 * 1024);
        defer t.allocator.free(budget);

        for ([_][]const u8{
            "SELECT regexp_matches(s, 'x{800}') AS r FROM t",
            "SELECT regexp_extract(s, 'x{800}') AS r FROM t",
            "SELECT regexp_replace(s, 'x{800}', 'Y') AS r FROM t",
        }) |sql_pike| {
            var p: Programs = .{ .arena = aa, .parse = parse };
            const bound = try bind.bind(aa, &p, .{ .describe = Opened.describe }, sql_pike, .{});
            const pid = bound.relations[1].does.rows.project.?[0];
            var fba = std.heap.FixedBufferAllocator.init(budget);
            const fba_lease: C.Lease = .{ .allocator = fba.allocator(), .bytes = budget.len };
            const out_col = try p.evaluator().eval(pid, big_tile, fba_lease);
            try t.expect(fba.end_index < 2 * 1024 * 1024);
            for (0..n_rows) |i| {
                const v = rows_mod.value(out_col, i).?;
                if (std.mem.indexOf(u8, sql_pike, "regexp_matches") != null) {
                    try t.expectEqual(false, v.boolean);
                } else if (std.mem.indexOf(u8, sql_pike, "regexp_extract") != null) {
                    try t.expectEqualStrings("", v.bytes);
                } else {
                    try t.expectEqualStrings(big_s[i], v.bytes);
                }
            }
        }
    }
}

test "engine types: predicate pushdown avoids errors in dropped groups, preserves CTEs, float keys, keyless HAVING, LIMIT, and join row order" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const fields = [_]C.Field{
        .{ .name = "k", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "v", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "s", .meaning = .text, .nullable = true },
        .{ .name = "f", .meaning = C.Meaning.float64, .nullable = true },
    };
    const ks = [_]i64{ 0, 7, 7, 2 };
    const vs = [_]i64{ 0, 2, 5, 1 };
    const ss = [_]C.Text{ "not_a_number", "10", "20", "30" };
    const fs = [_]f64{ 0.0, -0.0, 0.0, 1.5 };
    try writeParquetFile(a, tmp.dir, "t.parquet", &fields, .{
        .len = 4,
        .columns = &.{
            .{ .data = .{ .int = &ks } },
            .{ .data = .{ .int = &vs } },
            .{ .data = .{ .bytes = &ss } },
            .{ .data = .{ .double = &fs } },
        },
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "t.parquet", a);
    defer a.free(path);

    const dim_fields = [_]C.Field{
        .{ .name = "k", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "tag", .meaning = .text, .nullable = true },
    };
    const dks = [_]i64{ 7, 2 };
    const tags = [_]C.Text{ "seven", "two" };
    try writeParquetFile(a, tmp.dir, "d.parquet", &dim_fields, .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &dks } },
            .{ .data = .{ .bytes = &tags } },
        },
    });
    const dpath = try tmp.dir.realPathFileAlloc(futex_io, "d.parquet", a);
    defer a.free(dpath);

    // 1. Two error cases: division by zero and failing CAST in group k=0 must NOT fault when outer WHERE or HAVING keeps k=7.
    inline for ([_][]const u8{
        "SELECT * FROM (SELECT k, sum(10 // v) AS q FROM '{s}' GROUP BY k) sub WHERE k = 7",
        "SELECT k, sum(10 // v) AS q FROM '{s}' GROUP BY k HAVING k = 7",
    }) |tmpl| {
        const sql = try std.fmt.allocPrint(a, tmpl, .{path});
        defer a.free(sql);
        const got = try runJsonl(a, sql, 2);
        defer a.free(got);
        try t.expectEqualStrings("{\"k\":7,\"q\":7}\n", got);
    }
    inline for ([_][]const u8{
        "SELECT * FROM (SELECT k, sum(CAST(s AS INTEGER)) AS total FROM '{s}' GROUP BY k) sub WHERE k = 7",
        "SELECT k, sum(CAST(s AS INTEGER)) AS total FROM '{s}' GROUP BY k HAVING k = 7",
    }) |tmpl| {
        const sql = try std.fmt.allocPrint(a, tmpl, .{path});
        defer a.free(sql);
        const got = try runJsonl(a, sql, 2);
        defer a.free(got);
        try t.expectEqualStrings("{\"k\":7,\"total\":30}\n", got);
    }

    // 2. Shared CTE read twice with different filters: each consumer sees its own rows without cross-contamination.
    {
        const sql = try std.fmt.allocPrint(
            a,
            "WITH c AS (SELECT k, sum(v) AS sv FROM '{s}' GROUP BY k) " ++
                "SELECT k, sv FROM c WHERE k = 7 UNION ALL SELECT k, sv FROM c WHERE k = 2 ORDER BY k",
            .{path},
        );
        defer a.free(sql);
        const got = try runJsonl(a, sql, 2);
        defer a.free(got);
        try t.expectEqualStrings("{\"k\":2,\"sv\":1}\n{\"k\":7,\"sv\":7}\n", got);
    }

    // 3. Floating-point group key: 0.0 and -0.0 merge into ONE group (count = 3); predicate on f must stay above GROUP BY.
    {
        const sql = try std.fmt.allocPrint(
            a,
            "SELECT * FROM (SELECT f, count(*) AS n FROM '{s}' GROUP BY f) sub WHERE f = 0.0",
            .{path},
        );
        defer a.free(sql);
        const got = try runJsonl(a, sql, 1);
        defer a.free(got);
        try t.expectEqualStrings("{\"f\":0,\"n\":3}\n", got);
    }

    // 4. Keyless aggregate with HAVING false returns 0 rows (never pushed below aggregate).
    {
        const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' HAVING false", .{path});
        defer a.free(sql);
        const got = try runJsonl(a, sql, 1);
        defer a.free(got);
        try t.expectEqualStrings("", got);
    }

    // 5. LIMIT barrier: k = 7 must stay above LIMIT 1 (first row ordered by k is k = 0, so result is empty).
    {
        const sql = try std.fmt.allocPrint(
            a,
            "SELECT * FROM (SELECT k, sum(v) AS sv FROM '{s}' GROUP BY k ORDER BY k LIMIT 1) sub WHERE k = 7",
            .{path},
        );
        defer a.free(sql);
        const got = try runJsonl(a, sql, 1);
        defer a.free(got);
        try t.expectEqualStrings("", got);
    }

    // 6. Window PARTITION BY pushdown and UNION ALL pushdown give exact results (and skip k=0 error in window).
    {
        const sql = try std.fmt.allocPrint(
            a,
            "SELECT * FROM (SELECT k, sum(v) OVER (PARTITION BY k) AS ps FROM '{s}') sub WHERE k = 7",
            .{path},
        );
        defer a.free(sql);
        const got = try runJsonl(a, sql, 2);
        defer a.free(got);
        try t.expectEqualStrings("{\"k\":7,\"ps\":7}\n{\"k\":7,\"ps\":7}\n", got);
    }
    {
        const sql = try std.fmt.allocPrint(
            a,
            "SELECT * FROM (SELECT k, 10 // v AS q FROM '{s}' UNION ALL SELECT k, 10 // v AS q FROM '{s}') u WHERE k = 7 ORDER BY q",
            .{ path, path },
        );
        defer a.free(sql);
        const got = try runJsonl(a, sql, 2);
        defer a.free(got);
        try t.expectEqualStrings("{\"k\":7,\"q\":2}\n{\"k\":7,\"q\":2}\n{\"k\":7,\"q\":5}\n{\"k\":7,\"q\":5}\n", got);
    }

    // 7. Join row order (`Size.of`) with LIMIT 1 over a filtered UNION ALL and a filtered grouping.
    {
        const sql_u = try std.fmt.allocPrint(
            a,
            "SELECT u.k, d.tag FROM (SELECT k FROM '{s}' UNION ALL SELECT k FROM '{s}') u JOIN '{s}' d ON u.k = d.k WHERE u.k = 7 LIMIT 1",
            .{ path, path, dpath },
        );
        defer a.free(sql_u);
        const got_u = try runJsonl(a, sql_u, 1);
        defer a.free(got_u);
        try t.expectEqualStrings("{\"k\":7,\"tag\":\"seven\"}\n", got_u);

        const sql_g = try std.fmt.allocPrint(
            a,
            "SELECT g.k, g.sv, d.tag FROM (SELECT k, sum(v) AS sv FROM '{s}' GROUP BY k) g JOIN '{s}' d ON g.k = d.k WHERE g.k = 7 LIMIT 1",
            .{ path, dpath },
        );
        defer a.free(sql_g);
        const got_g = try runJsonl(a, sql_g, 1);
        defer a.free(got_g);
        try t.expectEqualStrings("{\"k\":7,\"sv\":7,\"tag\":\"seven\"}\n", got_g);
    }

    // 8. Earlier fallible filter stays a barrier against later LIKE/key pushdown on projections and HAVING
    //    (including cumulative can_fail across a middle non-pushable true term).
    {
        const f1 = [_]C.Field{
            .{ .name = "x", .meaning = C.Meaning.int64, .nullable = true },
            .{ .name = "s", .meaning = .text, .nullable = true },
        };
        const xs = [_]i64{1};
        const s1 = [_]C.Text{"abc"};
        try writeParquetFile(a, tmp.dir, "ord.parquet", &f1, .{
            .len = 1,
            .columns = &.{
                .{ .data = .{ .int = &xs } },
                .{ .data = .{ .bytes = &s1 } },
            },
        });
        const opath = try tmp.dir.realPathFileAlloc(futex_io, "ord.parquet", a);
        defer a.free(opath);

        // Derived projection: div-by-zero first must fault; LIKE first returns empty.
        const sql_p_err = try std.fmt.allocPrint(a, "SELECT x FROM (SELECT x, s FROM '{s}') q WHERE x // 0 > 0 AND s LIKE '%zzz%'", .{opath});
        defer a.free(sql_p_err);
        try t.expectError(error.DivisionByZero, runJsonl(a, sql_p_err, 1));

        const sql_p_ok = try std.fmt.allocPrint(a, "SELECT x FROM (SELECT x, s FROM '{s}') q WHERE s LIKE '%zzz%' AND x // 0 > 0", .{opath});
        defer a.free(sql_p_ok);
        const got_p = try runJsonl(a, sql_p_ok, 1);
        defer a.free(got_p);
        try t.expectEqualStrings("", got_p);

        // HAVING: div-by-zero first must fault (both directly and across a middle non-pushable true term); LIKE first returns empty.
        const sql_h_err = try std.fmt.allocPrint(a, "SELECT s, x FROM '{s}' GROUP BY s, x HAVING x // 0 > 0 AND s LIKE '%zzz%'", .{opath});
        defer a.free(sql_h_err);
        try t.expectError(error.DivisionByZero, runJsonl(a, sql_h_err, 1));

        const sql_h_mid = try std.fmt.allocPrint(a, "SELECT s, x, sum(x) AS sx FROM '{s}' GROUP BY s, x HAVING x // 0 > 0 AND sum(x) > 0 AND s LIKE '%zzz%'", .{opath});
        defer a.free(sql_h_mid);
        try t.expectError(error.DivisionByZero, runJsonl(a, sql_h_mid, 1));

        const sql_h_ok = try std.fmt.allocPrint(a, "SELECT s, x FROM '{s}' GROUP BY s, x HAVING s LIKE '%zzz%' AND x // 0 > 0", .{opath});
        defer a.free(sql_h_ok);
        const got_h = try runJsonl(a, sql_h_ok, 1);
        defer a.free(got_h);
        try t.expectEqualStrings("", got_h);

        // Derived INNER JOIN with inner fallible WHERE: outer LIKE must not jump past inner `a.x // 0 > 0`
        // onto either side of the join; reverse order (inner LIKE, outer `x // 0 > 0`) returns empty.
        const sql_jl_err = try std.fmt.allocPrint(
            a,
            "SELECT s FROM (SELECT a.s FROM '{s}' a JOIN '{s}' b ON a.x = b.x WHERE a.x // 0 > 0) q WHERE s LIKE '%zzz%'",
            .{ opath, opath },
        );
        defer a.free(sql_jl_err);
        try t.expectError(error.DivisionByZero, runJsonl(a, sql_jl_err, 1));

        const sql_jr_err = try std.fmt.allocPrint(
            a,
            "SELECT s FROM (SELECT b.s FROM '{s}' a JOIN '{s}' b ON a.x = b.x WHERE a.x // 0 > 0) q WHERE s LIKE '%zzz%'",
            .{ opath, opath },
        );
        defer a.free(sql_jr_err);
        try t.expectError(error.DivisionByZero, runJsonl(a, sql_jr_err, 1));

        const sql_jl_ok = try std.fmt.allocPrint(
            a,
            "SELECT x FROM (SELECT a.x FROM '{s}' a JOIN '{s}' b ON a.x = b.x WHERE a.s LIKE '%zzz%') q WHERE x // 0 > 0",
            .{ opath, opath },
        );
        defer a.free(sql_jl_ok);
        const got_jl = try runJsonl(a, sql_jl_ok, 1);
        defer a.free(got_jl);
        try t.expectEqualStrings("", got_jl);

        const sql_jr_ok = try std.fmt.allocPrint(
            a,
            "SELECT x FROM (SELECT a.x FROM '{s}' a JOIN '{s}' b ON a.x = b.x WHERE b.s LIKE '%zzz%') q WHERE x // 0 > 0",
            .{ opath, opath },
        );
        defer a.free(sql_jr_ok);
        const got_jr = try runJsonl(a, sql_jr_ok, 1);
        defer a.free(got_jr);
        try t.expectEqualStrings("", got_jr);
    }

    // 9. Single-use CTE, derived GROUP BY, HAVING, and UNION ALL key pushdown skip faulting expressions in
    //    eliminated groups (matching 0.6.4 and DuckDB).
    {
        const fg = [_]C.Field{
            .{ .name = "tenant_shard", .meaning = C.Meaning.int64, .nullable = false },
            .{ .name = "row_seq", .meaning = C.Meaning.int64, .nullable = false },
            .{ .name = "zero_denom", .meaning = C.Meaning.int64, .nullable = false },
            .{ .name = "bad_text", .meaning = .text, .nullable = false },
        };
        const n_g: usize = 120;
        var ts: [n_g]i64 = undefined;
        var rs: [n_g]i64 = undefined;
        var zd: [n_g]i64 = undefined;
        var bt: [n_g]C.Text = undefined;
        for (0..n_g) |i| {
            ts[i] = @intCast(i % 12);
            rs[i] = @intCast(i);
            zd[i] = if (i % 25 == 0) 0 else 5;
            bt[i] = if (i == 10) "notint" else "123";
        }
        try writeParquetFile(a, tmp.dir, "gate.parquet", &fg, .{
            .len = n_g,
            .columns = &.{
                .{ .data = .{ .int = &ts } },
                .{ .data = .{ .int = &rs } },
                .{ .data = .{ .int = &zd } },
                .{ .data = .{ .bytes = &bt } },
            },
        });
        const gpath = try tmp.dir.realPathFileAlloc(futex_io, "gate.parquet", a);
        defer a.free(gpath);

        const q_group = try std.fmt.allocPrint(a, "SELECT k, m FROM (SELECT tenant_shard AS k, avg(1000 // zero_denom) AS m FROM '{s}' GROUP BY tenant_shard) s WHERE k = 7 ORDER BY k", .{gpath});
        defer a.free(q_group);
        const r_group = try runJsonl(a, q_group, 1);
        defer a.free(r_group);
        try t.expectEqualStrings("{\"k\":7,\"m\":200}\n", r_group);

        const q_cte = try std.fmt.allocPrint(a, "WITH s AS (SELECT tenant_shard AS k, max(CAST(bad_text AS BIGINT)) AS m FROM '{s}' GROUP BY tenant_shard) SELECT k, m FROM s WHERE k = 7 ORDER BY k", .{gpath});
        defer a.free(q_cte);
        const r_cte = try runJsonl(a, q_cte, 1);
        defer a.free(r_cte);
        try t.expectEqualStrings("{\"k\":7,\"m\":123}\n", r_cte);

        const q_hav = try std.fmt.allocPrint(a, "SELECT k, c FROM (SELECT tenant_shard AS k, count(*) AS c, avg(1000 // zero_denom) AS m FROM '{s}' GROUP BY tenant_shard HAVING count(*) > 0) s WHERE k = 7 ORDER BY k", .{gpath});
        defer a.free(q_hav);
        const r_hav = try runJsonl(a, q_hav, 1);
        defer a.free(r_hav);
        try t.expectEqualStrings("{\"k\":7,\"c\":10}\n", r_hav);

        const q_uni = try std.fmt.allocPrint(a, "SELECT k, count(*) AS n FROM (SELECT tenant_shard AS k, 1000 // zero_denom AS q FROM '{s}' UNION ALL SELECT tenant_shard AS k, CAST(bad_text AS BIGINT) AS q FROM '{s}') u WHERE k = 7 GROUP BY k ORDER BY k", .{ gpath, gpath });
        defer a.free(q_uni);
        const r_uni = try runJsonl(a, q_uni, 1);
        defer a.free(r_uni);
        try t.expectEqualStrings("{\"k\":7,\"n\":20}\n", r_uni);

        const q_win = try std.fmt.allocPrint(a, "SELECT seq_key, org_bucket, q_val, rn FROM (SELECT tenant_shard AS org_bucket, row_seq AS seq_key, 1000 // zero_denom AS q_val, row_number() OVER (PARTITION BY tenant_shard ORDER BY row_seq) AS rn FROM '{s}') AS s WHERE org_bucket = 7 ORDER BY seq_key LIMIT 2", .{gpath});
        defer a.free(q_win);
        const r_win = try runJsonl(a, q_win, 1);
        defer a.free(r_win);
        try t.expectEqualStrings("{\"seq_key\":7,\"org_bucket\":7,\"q_val\":200,\"rn\":1}\n{\"seq_key\":19,\"org_bucket\":7,\"q_val\":200,\"rn\":2}\n", r_win);

        // 10. ROLLUP must NOT push HAVING or outer WHERE below grouping sets (grand total must stay over all 120 rows).
        const q_rh_null = try std.fmt.allocPrint(a, "SELECT tenant_shard AS k, count(*) AS c FROM '{s}' GROUP BY ROLLUP (tenant_shard) HAVING tenant_shard IS NULL", .{gpath});
        defer a.free(q_rh_null);
        const r_rh_null = try runJsonl(a, q_rh_null, 1);
        defer a.free(r_rh_null);
        try t.expectEqualStrings("{\"k\":null,\"c\":120}\n", r_rh_null);

        const q_rh_eq = try std.fmt.allocPrint(a, "SELECT tenant_shard AS k, count(*) AS c FROM '{s}' GROUP BY ROLLUP (tenant_shard) HAVING tenant_shard = 7", .{gpath});
        defer a.free(q_rh_eq);
        const r_rh_eq = try runJsonl(a, q_rh_eq, 1);
        defer a.free(r_rh_eq);
        try t.expectEqualStrings("{\"k\":7,\"c\":10}\n", r_rh_eq);

        const q_rw_null = try std.fmt.allocPrint(a, "SELECT k, c FROM (SELECT tenant_shard AS k, count(*) AS c FROM '{s}' GROUP BY ROLLUP (tenant_shard)) sub WHERE k IS NULL", .{gpath});
        defer a.free(q_rw_null);
        const r_rw_null = try runJsonl(a, q_rw_null, 1);
        defer a.free(r_rw_null);
        try t.expectEqualStrings("{\"k\":null,\"c\":120}\n", r_rw_null);

        const q_rw_eq = try std.fmt.allocPrint(a, "SELECT k, c FROM (SELECT tenant_shard AS k, count(*) AS c FROM '{s}' GROUP BY ROLLUP (tenant_shard)) sub WHERE k = 7", .{gpath});
        defer a.free(q_rw_eq);
        const r_rw_eq = try runJsonl(a, q_rw_eq, 1);
        defer a.free(r_rw_eq);
        try t.expectEqualStrings("{\"k\":7,\"c\":10}\n", r_rw_eq);
    }

    // 11. Scalar subquery reading an outer single-use CTE with pending merged HAVING/WHERE must not clone pre-floor
    // relations while b.filters is detached (both term orders, fallible first term, and UNION ALL CTE).
    {
        const s_fields = [_]C.Field{.{ .name = "k", .meaning = C.Meaning.int64, .nullable = false }};
        const sks = [_]i64{7};
        try writeParquetFile(a, tmp.dir, "one.parquet", &s_fields, .{
            .len = 1,
            .columns = &.{.{ .data = .{ .int = &sks } }},
        });
        const spath = try tmp.dir.realPathFileAlloc(futex_io, "one.parquet", a);
        defer a.free(spath);

        inline for ([_][]const u8{
            "WITH c AS (SELECT k, count(*) AS n FROM '{s}' GROUP BY k HAVING count(*) > 1 AND count(*) < 10) SELECT (SELECT count(*) FROM c WHERE k = 7) AS got FROM '{s}' LIMIT 1",
            "WITH c AS (SELECT k, count(*) AS n FROM '{s}' GROUP BY k HAVING count(*) < 10 AND count(*) > 1) SELECT (SELECT count(*) FROM c WHERE k = 7) AS got FROM '{s}' LIMIT 1",
            "WITH c AS (SELECT k FROM '{s}' WHERE k > 10 AND k < 20 UNION ALL SELECT k FROM '{s}' WHERE k > 10 AND k < 20) SELECT (SELECT count(*) FROM c WHERE k = 7) AS got FROM '{s}' LIMIT 1",
        }) |tmpl| {
            const sql = try std.mem.replaceOwned(u8, a, tmpl, "{s}", spath);
            defer a.free(sql);
            const got = try runJsonl(a, sql, 1);
            defer a.free(got);
            try t.expectEqualStrings("{\"got\":0}\n", got);
        }

        const q_fall = try std.mem.replaceOwned(
            u8,
            a,
            "WITH c AS (SELECT k, count(*) AS n FROM '{s}' GROUP BY k HAVING k // 0 > 0 AND count(*) < 10) SELECT (SELECT count(*) FROM c WHERE k = 7) AS got FROM '{s}' LIMIT 1",
            "{s}",
            spath,
        );
        defer a.free(q_fall);
        try t.expectError(error.DivisionByZero, runJsonl(a, q_fall, 1));
    }
}

test "engine types: UNION, INTERSECT, EXCEPT semantics, DuckDB precedence, parenthesized arms, NULLs, and refusals" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const fields = [_]C.Field{
        .{ .name = "id", .meaning = C.Meaning.int64, .nullable = false },
        .{ .name = "g", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "s", .meaning = .text, .nullable = true },
        .{ .name = "d", .meaning = .{ .decimal = .{ .precision = 38, .scale = 2 } }, .nullable = true },
        .{ .name = "dt", .meaning = .date, .nullable = true },
        .{ .name = "b", .meaning = .boolean, .nullable = true },
    };
    const ids = [_]i64{ 0, 1, 2, 3, 4, 5, 6, 7 };
    const gs = [_]i64{ 1, 2, 2, 0, 3, 2, 0, 4 };
    const ss = [_]C.Text{ "a", "b", "b", "", "c", "b", "", "d" };
    const ds = [_]i128{ 100, 200, 200, 0, 300, 200, 0, 400 };
    const dts = [_]i64{ 10, 20, 20, 0, 30, 20, 0, 40 };
    const bs = [_]bool{ true, false, false, false, true, false, false, true };
    const valid_n = [_]u64{0b10110111}; // rows 3 and 6 are NULL
    try writeParquetFile(a, tmp.dir, "setops.parquet", &fields, .{
        .len = 8,
        .columns = &.{
            .{ .data = .{ .int = &ids } },
            .{ .valid = &valid_n, .data = .{ .int = &gs } },
            .{ .valid = &valid_n, .data = .{ .bytes = &ss } },
            .{ .valid = &valid_n, .data = .{ .wide = &ds } },
            .{ .valid = &valid_n, .data = .{ .int = &dts } },
            .{ .valid = &valid_n, .data = .{ .boolean = &bs } },
        },
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "setops.parquet", a);
    defer a.free(path);

    const cases = [_]struct { sql: []const u8, want: []const u8 }{
        // UNION / UNION DISTINCT deduplicates duplicates and NULLs (NULL = NULL).
        .{
            .sql = "SELECT g FROM '{s}' WHERE id < 4 UNION SELECT g FROM '{s}' WHERE id >= 2 AND id < 7 ORDER BY g NULLS FIRST",
            .want = "{\"g\":null}\n{\"g\":1}\n{\"g\":2}\n{\"g\":3}\n",
        },
        .{
            .sql = "SELECT g FROM '{s}' WHERE id < 4 UNION DISTINCT SELECT g FROM '{s}' WHERE id >= 2 AND id < 7 ORDER BY g NULLS FIRST",
            .want = "{\"g\":null}\n{\"g\":1}\n{\"g\":2}\n{\"g\":3}\n",
        },
        // INTERSECT / INTERSECT DISTINCT keeps only rows on both sides (including NULL present on both).
        .{
            .sql = "SELECT g FROM '{s}' WHERE id < 4 INTERSECT SELECT g FROM '{s}' WHERE id >= 4 ORDER BY g NULLS FIRST",
            .want = "{\"g\":null}\n{\"g\":2}\n",
        },
        .{
            .sql = "SELECT g FROM '{s}' WHERE id < 4 INTERSECT DISTINCT SELECT g FROM '{s}' WHERE id >= 4 ORDER BY g NULLS FIRST",
            .want = "{\"g\":null}\n{\"g\":2}\n",
        },
        // EXCEPT / EXCEPT DISTINCT keeps rows only on the left (NULL on both sides is removed).
        .{
            .sql = "SELECT g FROM '{s}' WHERE id < 4 EXCEPT SELECT g FROM '{s}' WHERE id >= 4 ORDER BY g NULLS FIRST",
            .want = "{\"g\":1}\n",
        },
        .{
            .sql = "SELECT g FROM '{s}' WHERE id < 4 EXCEPT DISTINCT SELECT g FROM '{s}' WHERE id >= 4 ORDER BY g NULLS FIRST",
            .want = "{\"g\":1}\n",
        },
        // Empty sides and both-empty.
        .{
            .sql = "SELECT g FROM '{s}' WHERE id < 0 UNION SELECT g FROM '{s}' WHERE id < 0",
            .want = "",
        },
        .{
            .sql = "SELECT g FROM '{s}' WHERE id < 4 INTERSECT SELECT g FROM '{s}' WHERE id < 0",
            .want = "",
        },
        .{
            .sql = "SELECT g FROM '{s}' WHERE id < 2 EXCEPT SELECT g FROM '{s}' WHERE id < 0 ORDER BY g",
            .want = "{\"g\":1}\n{\"g\":2}\n",
        },
        // Wide DECIMAL(38,2), DATE, TEXT, BOOLEAN across INTERSECT / EXCEPT.
        .{
            .sql = "SELECT s, d, dt, b FROM '{s}' WHERE id < 4 INTERSECT SELECT s, d, dt, b FROM '{s}' WHERE id >= 4 ORDER BY s NULLS FIRST",
            .want = "{\"s\":null,\"d\":null,\"dt\":null,\"b\":null}\n{\"s\":\"b\",\"d\":2.00,\"dt\":20,\"b\":false}\n",
        },
        // DuckDB precedence: INTERSECT binds tighter than UNION:
        // {1,2} UNION ({2,3} INTERSECT {3,4}) = {1,2} UNION {3} = {1,2,3}, NOT ({1,2,3} INTERSECT {3,4}) = {3}.
        .{
            .sql = "SELECT g FROM '{s}' WHERE id < 2 UNION SELECT g FROM '{s}' WHERE id IN (4, 5) INTERSECT SELECT g FROM '{s}' WHERE id IN (4, 7) ORDER BY g",
            .want = "{\"g\":1}\n{\"g\":2}\n{\"g\":3}\n",
        },
        // Parentheses override precedence: ({1,2} UNION {3,2}) INTERSECT {3,4} = {3}.
        .{
            .sql = "(SELECT g FROM '{s}' WHERE id < 2 UNION SELECT g FROM '{s}' WHERE id IN (4, 5)) INTERSECT SELECT g FROM '{s}' WHERE id IN (4, 7) ORDER BY g",
            .want = "{\"g\":3}\n",
        },
        // Left-associative EXCEPT: ({1,2,3,4} EXCEPT {1}) EXCEPT {2} = {3,4}.
        .{
            .sql = "SELECT g FROM '{s}' WHERE g IS NOT NULL EXCEPT SELECT g FROM '{s}' WHERE g = 1 EXCEPT SELECT g FROM '{s}' WHERE g = 2 ORDER BY g",
            .want = "{\"g\":3}\n{\"g\":4}\n",
        },
        // Parenthesized arms with their own ORDER BY / LIMIT + outer ORDER BY / OFFSET / LIMIT.
        .{
            .sql = "(SELECT g AS first_name FROM '{s}' WHERE g IS NOT NULL ORDER BY id LIMIT 2) UNION ALL (SELECT g FROM '{s}' WHERE g IS NOT NULL ORDER BY id DESC LIMIT 2) ORDER BY first_name DESC OFFSET 1 LIMIT 2",
            .want = "{\"first_name\":2}\n{\"first_name\":2}\n",
        },
        // WITH CTE across compound set operation.
        .{
            .sql = "WITH base AS (SELECT id, g FROM '{s}' WHERE g IS NOT NULL) SELECT g FROM base WHERE id < 2 UNION SELECT g FROM base WHERE id = 7 ORDER BY g",
            .want = "{\"g\":1}\n{\"g\":2}\n{\"g\":4}\n",
        },
        // Bare NULL across UNION followed by UNION ALL adopting TEXT type.
        .{
            .sql = "SELECT id, NULL AS x FROM '{s}' WHERE id < 2 UNION SELECT id, NULL AS x FROM '{s}' WHERE id < 2 UNION ALL SELECT id, s AS x FROM '{s}' WHERE id < 2 ORDER BY id, x NULLS LAST",
            .want = "{\"id\":0,\"x\":\"a\"}\n{\"id\":0,\"x\":null}\n{\"id\":1,\"x\":\"b\"}\n{\"id\":1,\"x\":null}\n",
        },
        // Explicit SELECT * FROM (compound LIMIT) is a derived subquery, not a parenthesized arm, so it must NOT refuse SetOperationNesting.
        .{
            .sql = "SELECT * FROM (SELECT g FROM '{s}' WHERE id < 2 UNION SELECT g FROM '{s}' WHERE id = 7 ORDER BY g LIMIT 1) UNION SELECT g FROM '{s}' WHERE id = 4 ORDER BY g",
            .want = "{\"g\":1}\n{\"g\":3}\n",
        },
        // Parenthesized arm with LIMIT after UNION/INTERSECT/EXCEPT DISTINCT.
        .{
            .sql = "SELECT g FROM '{s}' WHERE id = 0 UNION DISTINCT (SELECT g FROM '{s}' WHERE g IS NOT NULL ORDER BY id DESC LIMIT 1) ORDER BY g",
            .want = "{\"g\":1}\n{\"g\":4}\n",
        },
        .{
            .sql = "SELECT g FROM '{s}' WHERE g IS NOT NULL INTERSECT DISTINCT (SELECT g FROM '{s}' WHERE g IS NOT NULL ORDER BY id LIMIT 1) ORDER BY g",
            .want = "{\"g\":1}\n",
        },
        .{
            .sql = "SELECT g FROM '{s}' WHERE id < 2 EXCEPT DISTINCT (SELECT g FROM '{s}' WHERE g IS NOT NULL ORDER BY id LIMIT 1) ORDER BY g",
            .want = "{\"g\":2}\n",
        },
        // Expression identity in bind.factored: (A UNION B) INTERSECT C (empty -> NULL) and A UNION B INTERSECT C (1)
        // must print distinctly so branch deduplication does not collapse S1 and S2 in either order.
        .{
            .sql = "SELECT id FROM '{s}' WHERE (id = 1 AND (SELECT g FROM '{s}' WHERE id = 0 UNION SELECT g FROM '{s}' WHERE id = 1 INTERSECT SELECT g FROM '{s}' WHERE id = 4) = 1 AND ((SELECT g FROM '{s}' WHERE id = 0 UNION SELECT g FROM '{s}' WHERE id = 1) INTERSECT SELECT g FROM '{s}' WHERE id = 4) = 1) OR (id = 1 AND id = 4)",
            .want = "",
        },
        .{
            .sql = "SELECT id FROM '{s}' WHERE (id = 1 AND ((SELECT g FROM '{s}' WHERE id = 0 UNION SELECT g FROM '{s}' WHERE id = 1) INTERSECT SELECT g FROM '{s}' WHERE id = 4) = 1 AND (SELECT g FROM '{s}' WHERE id = 0 UNION SELECT g FROM '{s}' WHERE id = 1 INTERSECT SELECT g FROM '{s}' WHERE id = 4) = 1) OR (id = 1 AND id = 4)",
            .want = "",
        },
    };

    for (cases) |tc| {
        const sql = try std.mem.replaceOwned(u8, a, tc.sql, "{s}", path);
        defer a.free(sql);
        for ([_]usize{ 1, 3 }) |workers| {
            const got = try runJsonl(a, sql, workers);
            defer a.free(got);
            try t.expectEqualStrings(tc.want, got);
        }
    }

    // Documented refusals (SetOperationAll, SetOperationByName, SetOperationOrder, SetOperationNesting).
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "SELECT g FROM '{s}' INTERSECT ALL SELECT g FROM '{s}'", .err = error.SetOperationAll },
        .{ .sql = "SELECT g FROM '{s}' EXCEPT ALL SELECT g FROM '{s}'", .err = error.SetOperationAll },
        .{ .sql = "SELECT g FROM '{s}' UNION BY NAME SELECT g FROM '{s}'", .err = error.SetOperationByName },
        .{ .sql = "SELECT g FROM '{s}' UNION ALL BY NAME SELECT g FROM '{s}'", .err = error.SetOperationByName },
        .{ .sql = "SELECT g FROM '{s}' ORDER BY g UNION ALL SELECT g FROM '{s}'", .err = error.SetOperationOrder },
        .{ .sql = "(SELECT g FROM '{s}' UNION SELECT g FROM '{s}' LIMIT 1) UNION ALL SELECT g FROM '{s}'", .err = error.SetOperationNesting },
        .{ .sql = "(SELECT g FROM '{s}' UNION SELECT g FROM '{s}') LIMIT 1 UNION ALL SELECT g FROM '{s}'", .err = error.SetOperationNesting },
    }) |rc| {
        const sql = try std.mem.replaceOwned(u8, a, rc.sql, "{s}", path);
        defer a.free(sql);
        try t.expectError(rc.err, runJsonl(a, sql, 1));
    }

    // Round-trip lp_to_sql for compound precedence: UNION/EXCEPT left child of INTERSECT (including ALL)
    // must print parenthesized and re-parse to the exact same compound tree.
    {
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        const rt_cases = [_]struct { sql: [:0]const u8, root_op: c_uint, left_op: ?c_uint }{
            .{ .sql = "(SELECT 1 FROM t UNION SELECT 2 FROM t) INTERSECT SELECT 3 FROM t", .root_op = lp.LP_COMPOUND_INTERSECT, .left_op = lp.LP_COMPOUND_UNION },
            .{ .sql = "(SELECT 1 FROM t UNION ALL SELECT 2 FROM t) INTERSECT SELECT 3 FROM t", .root_op = lp.LP_COMPOUND_INTERSECT, .left_op = lp.LP_COMPOUND_UNION_ALL },
            .{ .sql = "(SELECT 1 FROM t EXCEPT SELECT 2 FROM t) INTERSECT SELECT 3 FROM t", .root_op = lp.LP_COMPOUND_INTERSECT, .left_op = lp.LP_COMPOUND_EXCEPT },
            .{ .sql = "(SELECT 1 FROM t EXCEPT ALL SELECT 2 FROM t) INTERSECT ALL SELECT 3 FROM t", .root_op = lp.LP_COMPOUND_INTERSECT_ALL, .left_op = lp.LP_COMPOUND_EXCEPT_ALL },
            .{ .sql = "SELECT 1 FROM t UNION SELECT 2 FROM t INTERSECT SELECT 3 FROM t", .root_op = lp.LP_COMPOUND_UNION, .left_op = null },
        };
        var printed_paren: []const u8 = "";
        var printed_bare: []const u8 = "";
        for (rt_cases, 0..) |rtc, idx| {
            var err_msg: [*c]const u8 = null;
            var err_code: c_int = 0;
            const l1 = lp.lp_parse_all_forms(rtc.sql.ptr, parse, lp.LP_ALL_FORMS, &err_msg, &err_code) orelse return error.ParseFailed;
            try t.expectEqual(@as(c_int, 1), l1.*.count);
            const n1: *lp.LpNode = l1.*.items[0] orelse return error.ParseFailed;
            try t.expectEqual(@as(c_uint, lp.LP_COMPOUND_SELECT), n1.kind);
            try t.expectEqual(rtc.root_op, n1.u.compound.op);
            const s1_c = lp.lp_ast_to_sql(n1, parse) orelse return error.OutOfMemory;
            const s1 = std.mem.span(s1_c);
            if (idx == 0) printed_paren = s1;
            if (idx == 4) printed_bare = s1;
            const l2 = lp.lp_parse_all_forms(s1_c, parse, lp.LP_ALL_FORMS, &err_msg, &err_code) orelse return error.ParseFailed;
            try t.expectEqual(@as(c_int, 1), l2.*.count);
            const n2: *lp.LpNode = l2.*.items[0] orelse return error.ParseFailed;
            try t.expectEqual(@as(c_uint, lp.LP_COMPOUND_SELECT), n2.kind);
            try t.expectEqual(rtc.root_op, n2.u.compound.op);
            if (rtc.left_op) |lo| {
                const nl: *lp.LpNode = n2.u.compound.left orelse return error.ParseFailed;
                try t.expectEqual(@as(c_uint, lp.LP_COMPOUND_SELECT), nl.kind);
                try t.expectEqual(lo, nl.u.compound.op);
            } else {
                const nl: *lp.LpNode = n2.u.compound.left orelse return error.ParseFailed;
                try t.expectEqual(@as(c_uint, lp.LP_STMT_SELECT), nl.kind);
            }
        }
        try t.expect(!std.mem.eql(u8, printed_paren, printed_bare));
    }
}

test "engine types: deep UNION, INTERSECT, EXCEPT, and UNION ALL chains bind and plan on a 1 MiB stack" {
    const t = std.testing;
    const a = t.allocator;
    const choose_mod = @import("choose.zig");

    const Opened = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !C.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
                .{ .name = "g", .meaning = C.Meaning.int64, .nullable = false },
            } };
        }
    };

    const Worker = struct {
        err: ?anyerror = null,
        sql: []const u8,
        fn run(self: *@This()) void {
            self.runInner() catch |e| {
                self.err = e;
            };
        }
        fn runInner(self: *@This()) !void {
            var arena = std.heap.ArenaAllocator.init(t.allocator);
            defer arena.deinit();
            const aa = arena.allocator();
            const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
            defer lp.arena_destroy(parse);
            var p: Programs = .{ .arena = aa, .parse = parse };
            const bound = try bind.bind(aa, &p, .{ .describe = Opened.describe }, self.sql, .{});
            const plan = try choose_mod.choose(aa, &bound, &p, .{ .workers = 1 });
            try t.expect(plan.attempts.len > 0);
        }
    };

    inline for ([_][]const u8{ "UNION ALL", "UNION", "INTERSECT", "EXCEPT" }) |op| {
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(a);
        try buf.appendSlice(a, "WITH t AS (SELECT g FROM 's.parquet') SELECT g FROM t");
        for (0..1200) |_| {
            try buf.appendSlice(a, " ");
            try buf.appendSlice(a, op);
            try buf.appendSlice(a, " SELECT g FROM t");
        }
        try buf.appendSlice(a, " LIMIT 1");

        var w: Worker = .{ .sql = buf.items };
        const th = try std.Thread.spawn(.{ .stack_size = 1 << 20 }, Worker.run, .{&w});
        th.join();
        if (w.err) |e| return e;
    }
}

test "engine types: OR cuts prune row groups, preserve errors vs --scan-all, NULL/NaN, multi-page arms, and filtered Parquet copy" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const runQuery = struct {
        fn run(alloc: std.mem.Allocator, sql: []const u8, scan_all: bool) ![]u8 {
            var q: Query = undefined;
            try q.init(alloc, sql, .{ .workers = 1, .all_workers = true, .scan_all = scan_all }, null, null);
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return try aw.toOwnedSlice();
        }

        fn keptGroups(alloc: std.mem.Allocator, sql: []const u8, scan_all: bool) !usize {
            var q: Query = undefined;
            try q.init(alloc, sql, .{ .workers = 1, .all_workers = true, .scan_all = scan_all }, null, null);
            defer q.deinit();
            const rplan = for (q.plan.attempts[0].steps) |step| {
                if (step.op == .read) break step.op.read;
            } else return error.MissingRead;
            const src = q.bound.sources[rplan.source.index()];
            const reader = try read.open(
                null,
                .{ .allocator = alloc, .bytes = 16 << 20 },
                src,
                rplan,
                1,
                rplan.cuts,
                q.programs.evaluator(),
                .{},
            );
            defer reader.deinit();
            var kept_groups: usize = 0;
            var seg: usize = 0;
            while (try reader.segment(0, seg)) : (seg += 1) {
                var saw_any = false;
                while (try reader.nextTile(0, .{})) |_| saw_any = true;
                if (saw_any) kept_groups += 1;
            }
            return kept_groups;
        }
    };

    // 1. Multi-row-group sorted file (5 row groups x 4 rows = 20 rows):
    // RG0: a=[0..3], RG1: a=[100..103], RG2: a=[200..203] (with NULL in row 10), RG3: a=[300..303], RG4: a=[1000..1003].
    const fields = [_]C.Field{
        .{ .name = "id", .meaning = C.Meaning.int64, .nullable = false },
        .{ .name = "a", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "b", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "f", .meaning = C.Meaning.float64, .nullable = true },
    };
    const ids = [_]i64{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19 };
    const as = [_]i64{ 0, 1, 2, 3, 100, 101, 102, 103, 200, 201, 0, 203, 300, 301, 302, 303, 1000, 1001, 1002, 1003 };
    const bs = [_]i64{ 10, 11, 12, 13, 20, 21, 22, 23, 30, 31, 32, 33, 40, 41, 42, 43, 50, 51, 52, 53 };
    const fs = [_]f64{
        -5.0,  -0.0,              1.0,   2.0,
        10.0,  20.0,              30.0,  40.0,
        50.0,  std.math.nan(f64), 0.0,   60.0,
        70.0,  80.0,              90.0,  95.0,
        110.0, 120.0,             130.0, 140.0,
    };
    // Row 10 has a = NULL and f = NULL.
    const valid_a = [_]u64{((@as(u64, 1) << 20) - 1) & ~(@as(u64, 1) << 10)};
    {
        const ps = try parquet_out.ParquetSink.init(a, &fields, null);
        defer ps.deinit();
        ps.options.cuts.rows = 4;
        const s = ps.sink();
        try s.write(s.ctx, .{ .tile = .{
            .len = 20,
            .columns = &.{
                .{ .data = .{ .int = &ids } },
                .{ .valid = &valid_a, .data = .{ .int = &as } },
                .{ .data = .{ .int = &bs } },
                .{ .valid = &valid_a, .data = .{ .double = &fs } },
            },
        } });
        try s.commit(s.ctx);
        var file = try tmp.dir.createFile(futex_io, "or_cuts.parquet", .{ .truncate = true });
        defer file.close(futex_io);
        try file.writeStreamingAll(futex_io, ps.committed);
    }
    const path = try tmp.dir.realPathFileAlloc(futex_io, "or_cuts.parquet", a);
    defer a.free(path);

    // Every OR / NOT BETWEEN / compound / OR UNKNOWN / float NaN query must match --scan-all identically,
    // and integer range / compound / OR IS NULL / OR UNKNOWN queries must prune the 3 non-matching row groups directly.
    for ([_]struct { sql: []const u8, expect_groups: usize }{
        .{ .sql = "SELECT id, a FROM '{s}' WHERE a < 10 OR a > 999 ORDER BY id", .expect_groups = 2 },
        .{ .sql = "SELECT id, a FROM '{s}' WHERE a NOT BETWEEN 10 AND 999 ORDER BY id", .expect_groups = 2 },
        .{ .sql = "SELECT id, a, b FROM '{s}' WHERE (a = 1 AND b = 11) OR (a = 1002 AND b = 52) ORDER BY id", .expect_groups = 2 },
        .{ .sql = "SELECT id, a FROM '{s}' WHERE a < 2 OR a IS NULL ORDER BY id", .expect_groups = 2 },
        .{ .sql = "SELECT id, a FROM '{s}' WHERE a < 10 OR a > 999 OR CAST(NULL AS BOOLEAN) ORDER BY id", .expect_groups = 2 },
        .{ .sql = "SELECT id, a FROM '{s}' WHERE a < 10 OR a > 999 OR a = NULL ORDER BY id", .expect_groups = 2 },
        .{ .sql = "SELECT id, f FROM '{s}' WHERE f < 0.0 OR f > 100.0 ORDER BY id", .expect_groups = 3 },
        .{ .sql = "SELECT id, f FROM '{s}' WHERE f < 0.0 OR f IS NULL ORDER BY id", .expect_groups = 2 },
    }) |tc| {
        const sql = try std.mem.replaceOwned(u8, a, tc.sql, "{s}", path);
        defer a.free(sql);
        const fast = try runQuery.run(a, sql, false);
        defer a.free(fast);
        const full = try runQuery.run(a, sql, true);
        defer a.free(full);
        try t.expectEqualStrings(full, fast);
        const fast_groups = try runQuery.keptGroups(a, sql, false);
        const full_groups = try runQuery.keptGroups(a, sql, true);
        try t.expectEqual(@as(usize, 5), full_groups);
        try t.expectEqual(tc.expect_groups, fast_groups);
    }

    // 2. Mixed filtered Parquet output (copies = true): RG0 & RG4 all-pass, RG1-RG3 pruned -> exact match vs --scan-all.
    {
        const sql = try std.fmt.allocPrint(a, "SELECT id, a FROM '{s}' WHERE a < 10 OR a > 999", .{path});
        defer a.free(sql);
        const pq = try runParquet(a, sql, true, 1);
        defer a.free(pq.bytes);
        var out_file = try tmp.dir.createFile(futex_io, "or_out.parquet", .{ .truncate = true });
        defer out_file.close(futex_io);
        try out_file.writeStreamingAll(futex_io, pq.bytes);
        const opath = try tmp.dir.realPathFileAlloc(futex_io, "or_out.parquet", a);
        defer a.free(opath);
        const readback_sql = try std.fmt.allocPrint(a, "SELECT id, a FROM '{s}' ORDER BY id", .{opath});
        defer a.free(readback_sql);
        const got = try runJsonl(a, readback_sql, 1);
        defer a.free(got);
        const exp_sql = try std.fmt.allocPrint(a, "SELECT id, a FROM '{s}' WHERE a < 10 OR a > 999 ORDER BY id", .{path});
        defer a.free(exp_sql);
        const exp = try runQuery.run(a, exp_sql, true);
        defer a.free(exp);
        try t.expectEqualStrings(exp, got);
    }

    // 3. Error safety vs --scan-all on z=a=b=0 (a nullable, null_count=0):
    // Earlier fallible projection `1 // z AS v` must never be hidden by an outer OR or collapsed `OR IS NULL` cut.
    {
        const z_fields = [_]C.Field{
            .{ .name = "z", .meaning = C.Meaning.int64, .nullable = false },
            .{ .name = "a", .meaning = C.Meaning.int64, .nullable = true },
            .{ .name = "b", .meaning = C.Meaning.int64, .nullable = false },
        };
        const z0 = [_]i64{0};
        const valid_one = [_]u64{1};
        try writeParquetFile(a, tmp.dir, "z0.parquet", &z_fields, .{
            .len = 1,
            .columns = &.{
                .{ .data = .{ .int = &z0 } },
                .{ .valid = &valid_one, .data = .{ .int = &z0 } },
                .{ .data = .{ .int = &z0 } },
            },
        });
        const zpath = try tmp.dir.realPathFileAlloc(futex_io, "z0.parquet", a);
        defer a.free(zpath);

        inline for ([_][]const u8{
            "SELECT a, v FROM (SELECT a, 1 // z AS v FROM '{s}') s WHERE 1 // v > 0 AND (a = 1 OR a IS NULL)",
            "SELECT a, v FROM (SELECT a, 1 // z AS v FROM '{s}') s WHERE 1 // v > 0 AND (a < 0 OR a IS NULL)",
            "SELECT a, v FROM (SELECT a, b, 1 // z AS v FROM '{s}') s WHERE 1 // v > 0 AND (a = 1 OR b = 2)",
            "SELECT a, v FROM (SELECT a, b, 1 // z AS v FROM '{s}') s WHERE (1 // v > 0 AND a = 1) OR b = 2",
        }) |tmpl| {
            const sql = try std.fmt.allocPrint(a, tmpl, .{zpath});
            defer a.free(sql);
            try t.expectError(error.DivisionByZero, runQuery.run(a, sql, false));
            try t.expectError(error.DivisionByZero, runQuery.run(a, sql, true));
        }

        // Plain `v > 0` is infallible so `a = 1 OR a IS NULL` pushes below the projection in both modes.
        {
            const sql = try std.fmt.allocPrint(a, "SELECT a, v FROM (SELECT a, 1 // z AS v FROM '{s}') s WHERE v > 0 AND (a = 1 OR a IS NULL)", .{zpath});
            defer a.free(sql);
            const fast = try runQuery.run(a, sql, false);
            defer a.free(fast);
            const full = try runQuery.run(a, sql, true);
            defer a.free(full);
            try t.expectEqualStrings("", fast);
            try t.expectEqualStrings("", full);
        }

        inline for ([_][]const u8{
            "SELECT a FROM '{s}' WHERE (1 // z > 0 AND a = 1) OR b = 2",
            "SELECT a FROM '{s}' WHERE 1 // z > 0 AND (a = 1 OR b = 2)",
        }) |tmpl| {
            const sql = try std.fmt.allocPrint(a, tmpl, .{zpath});
            defer a.free(sql);
            const fast = runQuery.run(a, sql, false);
            const full = runQuery.run(a, sql, true);
            if (full) |exp| {
                defer a.free(exp);
                const got = try fast;
                defer a.free(got);
                try t.expectEqualStrings(exp, got);
            } else |err| {
                try t.expectError(err, fast);
            }
        }
    }

    // 4. Multi-page page-indexed fixtures where a page is excluded by only one arm of an OR (plus NULL/NaN pages):
    // answers must match --scan-all identically.
    for ([_][]const u8{
        "SELECT count(*) AS n, sum(id) AS s FROM 'ci/fixtures/parquet/decimal_int96_page_index.parquet' WHERE id < 40 OR d18 < 0.1",
        "SELECT count(*) AS n, sum(id) AS s FROM 'ci/fixtures/parquet/null_pages.parquet' WHERE v >= 900 OR v IS NULL",
        "SELECT count(*) AS n, sum(id) AS s FROM 'ci/fixtures/parquet/null_pages.parquet' WHERE id BETWEEN 250 AND 260 OR v = 900",
        "SELECT count(*) AS n, sum(id) AS s FROM 'ci/fixtures/parquet/nan_pages.parquet' WHERE d < 2 OR d > 50",
        "SELECT count(*) AS n, sum(id) AS s FROM 'ci/fixtures/parquet/nan_pages.parquet' WHERE d >= 100 OR d IS NULL",
    }) |sql| {
        const fast = try runQuery.run(a, sql, false);
        defer a.free(fast);
        const full = try runQuery.run(a, sql, true);
        defer a.free(full);
        try t.expectEqualStrings(full, fast);
    }
}

test "engine types: BoundFilter, eval_and_null, mixed temporal/INT96/f16, and direct refusals" {
    const t = std.testing;
    const rows_mod = @import("work/rows.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(128 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const scratch: C.Lease = .{ .allocator = aa, .bytes = 1 << 20 };

    const dec9_m: C.Meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } };
    const dec18_m: C.Meaning = .{ .decimal = .{ .precision = 18, .scale = 4 } };
    const ts_ms_m: C.Meaning = .{ .timestamp = .{ .unit = .millis, .utc = false } };
    const ts_us_m: C.Meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } };
    const time_ms_m: C.Meaning = .{ .time = .{ .unit = .millis, .utc = false } };
    const time_us_m: C.Meaning = .{ .time = .{ .unit = .micros, .utc = false } };
    const fields = [_]C.Field{
        .{ .name = "i", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "s", .meaning = .text, .nullable = true },
        .{ .name = "blob", .meaning = .{ .binary = .{} }, .nullable = true },
        .{ .name = "d", .meaning = .date, .nullable = true },
        .{ .name = "ts_ms", .meaning = ts_ms_m, .nullable = true },
        .{ .name = "ts_us", .meaning = ts_us_m, .nullable = true },
        .{ .name = "t_ms", .meaning = time_ms_m, .nullable = true },
        .{ .name = "t_us", .meaning = time_us_m, .nullable = true },
        .{ .name = "i96", .meaning = .int96, .nullable = true },
        .{ .name = "dec9", .meaning = dec9_m, .nullable = true },
        .{ .name = "dec18", .meaning = dec18_m, .nullable = true },
        .{ .name = "b1", .meaning = .boolean, .nullable = true },
        .{ .name = "b2", .meaning = .boolean, .nullable = true },
        .{ .name = "f32", .meaning = C.Meaning.float32, .nullable = true },
        .{ .name = "f16", .meaning = C.Meaning.float16, .nullable = true },
        .{ .name = "f64", .meaning = C.Meaning.float64, .nullable = true },
        .{ .name = "u64", .meaning = C.Meaning.uint64, .nullable = true },
    };
    const Opened = struct {
        fn describe(_: ?*anyopaque, alloc: std.mem.Allocator, _: []const u8) anyerror!C.Source {
            return .{ .name = "t", .schema = try alloc.dupe(C.Field, &fields), .versions = &.{"1"}, .replayable = true };
        }
    };

    // 4 rows: row 0 = alpha (i=2, 2024-01-02), row 1 = beta9 (i=0, 2023-06-01), row 2 = gamma (i=5, 2024-03-01), row 3 = NULLs.
    var i_vals = [_]i64{ 2, 0, 5, 0 };
    var s_dict = [_]C.Text{ "alpha", "beta9", "gamma" };
    var s_codes = [_]u32{ 0, 1, 2, 0 };
    var blob_vals = [_]C.Text{ "ok", "\xff\x80", "ok2", "" };
    var d_vals = [_]i64{ 19724, 19509, 19783, 0 }; // 2024-01-02, 2023-06-01, 2024-03-01
    var ts_ms_vals = [_]i64{ 1_000, 2_000, 3_000, 0 };
    var ts_us_vals = [_]i64{ 5_000_000, 6_000_000, 7_000_000, 0 };
    var t_ms_vals = [_]i64{ 12, 34, 56, 0 };
    var t_us_vals = [_]i64{ 12_500, 34_500, 56_500, 0 };
    var i96_vals = [_]i128{ 9_000_000_000, 10_000_000_000, 11_000_000_000, 0 };
    var dec9_vals = [_]i64{ 150, 250, 350, 0 }; // 1.50, 2.50, 3.50
    var dec18_vals = [_]i64{ 25000, 25000, 45000, 0 }; // 2.5000, 2.5000, 4.5000
    var b1_vals = [_]bool{ true, false, true, false };
    var b2_vals = [_]bool{ true, true, false, false };
    var f32_vals = [_]f64{ 1.5, 2.5, 3.5, 0.0 };
    var f16_vals = [_]f64{ 0.5, 1.5, 2.5, 0.0 };
    var f64_vals = [_]f64{ 10.0, 20.0, 30.0, 0.0 };
    var u64_vals = [_]i128{ 1, 2, 3, 0 };
    const v3 = [_]u64{0b0111};
    const v_null0 = [_]u64{0b0110};
    const tile_all = [_]C.Column{
        .{ .valid = &v3, .data = .{ .int = &i_vals } },
        .{ .valid = &v3, .data = .{ .dictionary = .{ .values = .{ .bytes = &s_dict }, .codes = &s_codes } } },
        .{ .valid = &v3, .data = .{ .bytes = &blob_vals } },
        .{ .valid = &v3, .data = .{ .int = &d_vals } },
        .{ .valid = &v3, .data = .{ .int = &ts_ms_vals } },
        .{ .valid = &v3, .data = .{ .int = &ts_us_vals } },
        .{ .valid = &v_null0, .data = .{ .int = &t_ms_vals } },
        .{ .valid = &v3, .data = .{ .int = &t_us_vals } },
        .{ .valid = &v_null0, .data = .{ .wide = &i96_vals } },
        .{ .valid = &v3, .data = .{ .int = &dec9_vals } },
        .{ .valid = &v3, .data = .{ .int = &dec18_vals } },
        .{ .valid = &v3, .data = .{ .boolean = &b1_vals } },
        .{ .valid = &v3, .data = .{ .boolean = &b2_vals } },
        .{ .valid = &v3, .data = .{ .double = &f32_vals } },
        .{ .valid = &v_null0, .data = .{ .double = &f16_vals } },
        .{ .valid = &v3, .data = .{ .double = &f64_vals } },
        .{ .valid = &v3, .data = .{ .wide = &u64_vals } },
    };

    const evalFilterSql = struct {
        fn run(alloc: std.mem.Allocator, p_arena: *lp.arena_t, sql: []const u8, cols: []const C.Column, keep: []const u64, sc: C.Lease) ![4]bool {
            var p: Programs = .{ .arena = alloc, .parse = p_arena };
            const bound = try bind.bind(alloc, &p, .{ .describe = Opened.describe }, sql, .{});
            const flt = bound.relations[1].does.rows.filter.?;
            const scan_cols = bound.relations[0].does.source.columns;
            const tile_cols = try alloc.alloc(C.Column, scan_cols.len);
            for (scan_cols, tile_cols) |cid, *dst| dst.* = cols[cid.column.id.index()];
            const out = try p.evaluator().eval(flt, .{ .len = 4, .keep = keep, .columns = tile_cols }, sc);
            return .{ out.data.boolean[0], out.data.boolean[1], out.data.boolean[2], out.data.boolean[3] };
        }
    };

    // 1. BoundFilter evaluation across text/regex/temporal/decimal/boolean expression leaves.
    const filter_cases = [_]struct { sql: []const u8, want: [4]bool }{
        .{ .sql = "SELECT i FROM t WHERE upper(s) = 'ALPHA'", .want = .{ true, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE length(s) = 5 AND lower(s) LIKE 'al%'", .want = .{ true, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE upper(s) IN ('ALPHA', 'GAMMA')", .want = .{ true, false, true, false } },
        .{ .sql = "SELECT i FROM t WHERE upper(s) NOT IN ('ALPHA')", .want = .{ false, true, true, false } },
        .{ .sql = "SELECT i FROM t WHERE substring(s, 1, 2) IS NULL", .want = .{ false, false, false, true } },
        .{ .sql = "SELECT i FROM t WHERE substring(s, 1, 2) IS NOT NULL", .want = .{ true, true, true, false } },
        .{ .sql = "SELECT i FROM t WHERE date_part('year', d) = 2024", .want = .{ true, false, true, false } },
        .{ .sql = "SELECT i FROM t WHERE dec9 + 1.00 = dec18", .want = .{ true, false, true, false } },
        .{ .sql = "SELECT i FROM t WHERE dec9 < dec18", .want = .{ true, false, true, false } },
        .{ .sql = "SELECT i FROM t WHERE b1 = b2", .want = .{ true, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE regexp_matches(s, '[0-9]+')", .want = .{ false, true, false, false } },
        .{ .sql = "SELECT i FROM t WHERE s = 'alpha' AND 1 // i > 0", .want = .{ false, false, false, false } },
        // Mixed numeric-vs-boolean comparisons use numeric 0/1 semantics (never truthiness) in both orders.
        .{ .sql = "SELECT i FROM t WHERE i + 1 = true", .want = .{ false, true, false, false } },
        .{ .sql = "SELECT i FROM t WHERE true = i + 1", .want = .{ false, true, false, false } },
        .{ .sql = "SELECT i FROM t WHERE i / 2 = true", .want = .{ true, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE true = i / 2", .want = .{ true, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE i - 2 = false", .want = .{ true, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE dec9 - 0.50 = true", .want = .{ true, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE true = dec9 - 0.50", .want = .{ true, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE CAST(i AS DECIMAL(22, 0)) - 1 = true", .want = .{ true, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE true = CAST(i AS DECIMAL(22, 0)) - 1", .want = .{ true, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE coalesce(f32, f32) > true", .want = .{ true, true, true, false } },
        .{ .sql = "SELECT i FROM t WHERE true < coalesce(f32, f32)", .want = .{ true, true, true, false } },
        .{ .sql = "SELECT i FROM t WHERE f64 - 9.0 = true", .want = .{ true, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE true = f64 - 9.0", .want = .{ true, false, false, false } },
        // Boolean expressions probed against numeric IN sets (.f64 / .f32 / .i64 / .dec) use 0/1 semantics.
        .{ .sql = "SELECT i FROM t WHERE contains(s, 'e') IN (1e0, 2e0)", .want = .{ false, true, false, false } },
        .{ .sql = "SELECT i FROM t WHERE contains(s, 'e') IN (0e0, 2e0)", .want = .{ true, false, true, false } },
        .{ .sql = "SELECT i FROM t WHERE contains(s, 'e') NOT IN (1e0, 2e0)", .want = .{ true, false, true, false } },
        .{ .sql = "SELECT i FROM t WHERE coalesce(f32, f32) IN (1.5, 2.5)", .want = .{ true, true, false, false } },
        .{ .sql = "SELECT i FROM t WHERE contains(s, 'e') IN (1, 2)", .want = .{ false, true, false, false } },
        .{ .sql = "SELECT i FROM t WHERE contains(s, 'e') IN (1.0, 2.0)", .want = .{ false, true, false, false } },
        // High-scale decimal compare and NULL decimal overflow agree with projection.
        .{ .sql = "SELECT i FROM t WHERE ascii(s) > 1.2345678901234567890123456789012345678", .want = .{ true, true, true, false } },
        .{ .sql = "SELECT i FROM t WHERE CAST(NULL AS DECIMAL(9, 3)) + 99999999999999999999999999999999999999 IS NULL", .want = .{ true, true, true, true } },
        // Mixed BOOLEAN + numeric branches in CASE and COALESCE promote BOOLEAN as 0/1 (matching 0.6.4, including DOUBLE/DECIMAL).
        .{ .sql = "SELECT i FROM t WHERE coalesce(b1, i) IS NULL", .want = .{ false, false, false, true } },
        .{ .sql = "SELECT i FROM t WHERE coalesce(i, b1) IS NULL", .want = .{ false, false, false, true } },
        .{ .sql = "SELECT i FROM t WHERE coalesce(i + 1, true) IS NULL", .want = .{ false, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE coalesce(true, i + 1) IS NULL", .want = .{ false, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE coalesce(1, b1) IS NULL", .want = .{ false, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE coalesce(1, b1) = 1", .want = .{ true, true, true, true } },
        .{ .sql = "SELECT i FROM t WHERE coalesce(i, true) = 1", .want = .{ false, false, false, true } },
        .{ .sql = "SELECT i FROM t WHERE coalesce(b1, 1) = 1", .want = .{ true, false, true, true } },
        .{ .sql = "SELECT i FROM t WHERE coalesce(i + 1, b1) = 1", .want = .{ false, true, false, false } },
        .{ .sql = "SELECT i FROM t WHERE coalesce(b1, f64) IS NULL", .want = .{ false, false, false, true } },
        .{ .sql = "SELECT i FROM t WHERE coalesce(f64, true) = 1", .want = .{ false, false, false, true } },
        .{ .sql = "SELECT i FROM t WHERE coalesce(1.5, b1) = 1.5", .want = .{ true, true, true, true } },
        .{ .sql = "SELECT i FROM t WHERE coalesce(1e0, b1) = 1", .want = .{ true, true, true, true } },
        .{ .sql = "SELECT i FROM t WHERE CASE WHEN b1 THEN b2 ELSE i END IS NULL", .want = .{ false, false, false, true } },
        .{ .sql = "SELECT i FROM t WHERE CASE WHEN b1 THEN i ELSE b2 END IS NULL", .want = .{ false, false, false, true } },
        .{ .sql = "SELECT i FROM t WHERE CASE WHEN b1 THEN b2 ELSE i END = 1", .want = .{ true, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE CASE WHEN b1 THEN i ELSE b2 END = 1", .want = .{ false, true, false, false } },
        .{ .sql = "SELECT i FROM t WHERE CASE WHEN b1 THEN 1 ELSE b2 END = 1", .want = .{ true, true, true, false } },
        .{ .sql = "SELECT i FROM t WHERE CASE WHEN b1 THEN b2 ELSE 1 END = 1", .want = .{ true, true, false, true } },
        .{ .sql = "SELECT i FROM t WHERE CASE WHEN b1 THEN true ELSE i + 1 END = 1", .want = .{ true, true, true, false } },
        .{ .sql = "SELECT i FROM t WHERE CASE WHEN b1 THEN i + 1 ELSE true END IS NULL", .want = .{ false, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE CASE WHEN b1 THEN f64 ELSE b2 END = 1", .want = .{ false, true, false, false } },
        .{ .sql = "SELECT i FROM t WHERE CASE WHEN b1 THEN b2 ELSE f64 END = 1", .want = .{ true, false, false, false } },
        .{ .sql = "SELECT i FROM t WHERE CASE WHEN b1 THEN b2 ELSE dec9 END = 1", .want = .{ true, false, false, false } },
        // Mixed BOOLEAN + narrow integer promotes to BIGINT (no TINYINT/INTEGER overflow on arithmetic).
        .{ .sql = "SELECT i FROM t WHERE coalesce(b1, CAST(0 AS TINYINT)) + 127 = 128", .want = .{ true, false, true, false } },
        .{ .sql = "SELECT i FROM t WHERE (CASE WHEN b1 THEN b2 ELSE 0 END) + 2147483647 = 2147483648", .want = .{ true, false, false, false } },
    };
    for (filter_cases) |fc| {
        errdefer std.debug.print("filter case failed: {s}\n", .{fc.sql});
        const got = try evalFilterSql.run(aa, parse, fc.sql, &tile_all, &.{}, scratch);
        try t.expectEqual(fc.want, got);
    }

    // Left-to-right fault preservation on `s = 'beta9' AND 1 // i > 0` (row 1 has s='beta9' and i=0).
    {
        var p: Programs = .{ .arena = aa, .parse = parse };
        const bound = try bind.bind(aa, &p, .{ .describe = Opened.describe }, "SELECT i FROM t WHERE s = 'beta9' AND 1 // i > 0", .{});
        const flt = bound.relations[1].does.rows.filter.?;
        const scan_cols = bound.relations[0].does.source.columns;
        const tile_cols = try aa.alloc(C.Column, scan_cols.len);
        for (scan_cols, tile_cols) |cid, *dst| dst.* = tile_all[cid.column.id.index()];
        const tile: C.Tile = .{ .len = 4, .columns = tile_cols };
        try t.expectError(error.DivisionByZero, p.evaluator().eval(flt, tile, scratch));
        const fail = (try p.firstFailure(flt, tile, scratch)).?;
        try t.expectEqual(@as(usize, 1), fail.row);
        try t.expectEqual(error.DivisionByZero, fail.err);
    }

    // 2. `eval_and_null`: NULL combined with a faulting non-trivial expression must still raise on kept rows.
    for ([_]struct { sql: []const u8, err: anyerror, row: usize }{
        .{ .sql = "SELECT NULL + (1 // i) AS r FROM t", .err = error.DivisionByZero, .row = 1 },
        .{ .sql = "SELECT atan2(NULL, 1 // i) AS r FROM t", .err = error.DivisionByZero, .row = 1 },
        .{ .sql = "SELECT make_date(NULL, 1 // i, 1) AS r FROM t", .err = error.DivisionByZero, .row = 1 },
        .{ .sql = "SELECT strpos(decode(blob), NULL) AS r FROM t", .err = error.DecodeInvalidUtf8, .row = 1 },
    }) |tc| {
        var p: Programs = .{ .arena = aa, .parse = parse };
        const bound = try bind.bind(aa, &p, .{ .describe = Opened.describe }, tc.sql, .{});
        const pid = bound.relations[1].does.rows.project.?[0];
        const scan_cols = bound.relations[0].does.source.columns;
        const tile_cols = try aa.alloc(C.Column, scan_cols.len);
        for (scan_cols, tile_cols) |cid, *dst| dst.* = tile_all[cid.column.id.index()];
        const tile: C.Tile = .{ .len = 4, .columns = tile_cols };
        try t.expectError(tc.err, p.evaluator().eval(pid, tile, scratch));
        const fail = (try p.firstFailure(pid, tile, scratch)).?;
        try t.expectEqual(tc.row, fail.row);
        try t.expectEqual(tc.err, fail.err);
    }

    // 3. Mixed temporal / INT96 / FLOAT16 promotion in CASE & COALESCE, plus CASE WHEN expression filter.
    {
        var p: Programs = .{ .arena = aa, .parse = parse };
        const bound = try bind.bind(aa, &p, .{ .describe = Opened.describe },
            \\SELECT
            \\  CASE WHEN b1 THEN d ELSE ts_us END AS c_date_ts,
            \\  CASE WHEN b1 THEN ts_ms ELSE ts_us END AS c_ms_us,
            \\  COALESCE(t_ms, t_us) AS c_time,
            \\  COALESCE(i96, ts_us) AS c_i96_ts,
            \\  COALESCE(f16, f64) AS c_f16,
            \\  CASE WHEN upper(s) = 'ALPHA' THEN 10 WHEN date_part('year', d) = 2024 THEN 20 ELSE 0 END AS c_expr_when,
            \\  CASE WHEN i + 1 = true THEN 1 WHEN true = i / 2 THEN 2 ELSE 0 END AS c_bool_num
            \\FROM t
        , .{});
        const proj = bound.relations[1].does.rows.project.?;
        try t.expect(p.of(proj[0]).field.meaning.eql(ts_us_m));
        try t.expect(p.of(proj[1]).field.meaning.eql(ts_us_m));
        try t.expect(p.of(proj[2]).field.meaning.eql(time_us_m));
        try t.expect(p.of(proj[3]).field.meaning.eql(.int96));
        try t.expect(p.of(proj[4]).field.meaning.eql(C.Meaning.float64));

        const scan_cols = bound.relations[0].does.source.columns;
        const tile_cols = try aa.alloc(C.Column, scan_cols.len);
        for (scan_cols, tile_cols) |cid, *dst| dst.* = tile_all[cid.column.id.index()];
        const tile: C.Tile = .{ .len = 4, .columns = tile_cols };
        const ev = p.evaluator();

        const c_date_ts = try ev.eval(proj[0], tile, scratch);
        try t.expectEqual(@as(i64, 19724 * std.time.us_per_day), rows_mod.value(c_date_ts, 0).?.int);
        try t.expectEqual(@as(i64, 6_000_000), rows_mod.value(c_date_ts, 1).?.int);

        const c_ms_us = try ev.eval(proj[1], tile, scratch);
        try t.expectEqual(@as(i64, 1_000_000), rows_mod.value(c_ms_us, 0).?.int);
        try t.expectEqual(@as(i64, 6_000_000), rows_mod.value(c_ms_us, 1).?.int);

        const c_time = try ev.eval(proj[2], tile, scratch);
        try t.expectEqual(@as(i64, 12_500), rows_mod.value(c_time, 0).?.int);
        try t.expectEqual(@as(i64, 34_000), rows_mod.value(c_time, 1).?.int);

        const c_i96_ts = try ev.eval(proj[3], tile, scratch);
        try t.expectEqual(@as(i128, 5_000_000 * std.time.ns_per_us), rows_mod.value(c_i96_ts, 0).?.wide);
        try t.expectEqual(@as(i128, 10_000_000_000), rows_mod.value(c_i96_ts, 1).?.wide);

        const c_f16 = try ev.eval(proj[4], tile, scratch);
        try t.expectEqual(@as(f64, 10.0), rows_mod.value(c_f16, 0).?.double);
        try t.expectEqual(@as(f64, 1.5), rows_mod.value(c_f16, 1).?.double);

        const c_expr_when = try ev.eval(proj[5], tile, scratch);
        try t.expectEqual(@as(i64, 10), rows_mod.value(c_expr_when, 0).?.int);
        try t.expectEqual(@as(i64, 0), rows_mod.value(c_expr_when, 1).?.int);
        try t.expectEqual(@as(i64, 20), rows_mod.value(c_expr_when, 2).?.int);
        try t.expectEqual(@as(i64, 0), rows_mod.value(c_expr_when, 3).?.int);

        const c_bool_num = try ev.eval(proj[6], tile, scratch);
        try t.expectEqual(@as(i64, 2), rows_mod.value(c_bool_num, 0).?.int);
        try t.expectEqual(@as(i64, 1), rows_mod.value(c_bool_num, 1).?.int);
        try t.expectEqual(@as(i64, 0), rows_mod.value(c_bool_num, 2).?.int);
        try t.expectEqual(@as(i64, 0), rows_mod.value(c_bool_num, 3).?.int);
    }

    // 3b. Mixed BOOLEAN + numeric promotion in SELECT for CASE & COALESCE (int, DOUBLE, DECIMAL, boolean literals).
    {
        var p: Programs = .{ .arena = aa, .parse = parse };
        const bound = try bind.bind(aa, &p, .{ .describe = Opened.describe },
            \\SELECT
            \\  CASE WHEN b1 THEN b2 ELSE i END AS case_bi,
            \\  CASE WHEN b1 THEN i ELSE b2 END AS case_ib,
            \\  CASE WHEN b1 THEN f64 ELSE b2 END AS case_db,
            \\  CASE WHEN b1 THEN b2 ELSE dec9 END AS case_bdec,
            \\  COALESCE(1, b1) AS coal_1b,
            \\  COALESCE(i + 1, b1) AS coal_ib,
            \\  COALESCE(i + 1, true) AS coal_it,
            \\  COALESCE(f64, true) AS coal_dt,
            \\  COALESCE(1.5, b1) AS coal_decb,
            \\  COALESCE(1e0, b1) AS coal_f64b,
            \\  COALESCE(b1, i) AS coal_bi,
            \\  COALESCE(b1, CAST(0 AS TINYINT)) + 127 AS coal_bi_add,
            \\  (CASE WHEN b1 THEN b2 ELSE 0 END) + 2147483647 AS case_bi_add
            \\FROM t
        , .{});
        const proj = bound.relations[1].does.rows.project.?;
        try t.expect(p.of(proj[4]).field.meaning.eql(C.Meaning.int64));
        try t.expect(p.of(proj[11]).field.meaning.eql(C.Meaning.int64));
        try t.expect(p.of(proj[12]).field.meaning.eql(C.Meaning.int64));
        const scan_cols = bound.relations[0].does.source.columns;
        const tile_cols = try aa.alloc(C.Column, scan_cols.len);
        for (scan_cols, tile_cols) |cid, *dst| dst.* = tile_all[cid.column.id.index()];
        const tile: C.Tile = .{ .len = 4, .columns = tile_cols };
        const ev = p.evaluator();

        const case_bi = try ev.eval(proj[0], tile, scratch);
        try t.expectEqual(@as(i64, 1), rows_mod.value(case_bi, 0).?.int);
        try t.expectEqual(@as(i64, 0), rows_mod.value(case_bi, 1).?.int);
        try t.expectEqual(@as(i64, 0), rows_mod.value(case_bi, 2).?.int);
        try t.expectEqual(@as(?rows_mod.Value, null), rows_mod.value(case_bi, 3));

        const case_ib = try ev.eval(proj[1], tile, scratch);
        try t.expectEqual(@as(i64, 2), rows_mod.value(case_ib, 0).?.int);
        try t.expectEqual(@as(i64, 1), rows_mod.value(case_ib, 1).?.int);
        try t.expectEqual(@as(i64, 5), rows_mod.value(case_ib, 2).?.int);
        try t.expectEqual(@as(?rows_mod.Value, null), rows_mod.value(case_ib, 3));

        const case_db = try ev.eval(proj[2], tile, scratch);
        try t.expectEqual(@as(f64, 10.0), rows_mod.value(case_db, 0).?.double);
        try t.expectEqual(@as(f64, 1.0), rows_mod.value(case_db, 1).?.double);
        try t.expectEqual(@as(f64, 30.0), rows_mod.value(case_db, 2).?.double);
        try t.expectEqual(@as(?rows_mod.Value, null), rows_mod.value(case_db, 3));

        const case_bdec = try ev.eval(proj[3], tile, scratch);
        try t.expectEqual(@as(i64, 100), rows_mod.value(case_bdec, 0).?.int);
        try t.expectEqual(@as(i64, 250), rows_mod.value(case_bdec, 1).?.int);
        try t.expectEqual(@as(i64, 0), rows_mod.value(case_bdec, 2).?.int);
        try t.expectEqual(@as(?rows_mod.Value, null), rows_mod.value(case_bdec, 3));

        const coal_1b = try ev.eval(proj[4], tile, scratch);
        for (0..4) |r| try t.expectEqual(@as(i64, 1), rows_mod.value(coal_1b, r).?.int);

        const coal_ib = try ev.eval(proj[5], tile, scratch);
        try t.expectEqual(@as(i64, 3), rows_mod.value(coal_ib, 0).?.int);
        try t.expectEqual(@as(i64, 1), rows_mod.value(coal_ib, 1).?.int);
        try t.expectEqual(@as(i64, 6), rows_mod.value(coal_ib, 2).?.int);
        try t.expectEqual(@as(?rows_mod.Value, null), rows_mod.value(coal_ib, 3));

        const coal_it = try ev.eval(proj[6], tile, scratch);
        try t.expectEqual(@as(i64, 3), rows_mod.value(coal_it, 0).?.int);
        try t.expectEqual(@as(i64, 1), rows_mod.value(coal_it, 1).?.int);
        try t.expectEqual(@as(i64, 6), rows_mod.value(coal_it, 2).?.int);
        try t.expectEqual(@as(i64, 1), rows_mod.value(coal_it, 3).?.int);

        const coal_dt = try ev.eval(proj[7], tile, scratch);
        try t.expectEqual(@as(f64, 10.0), rows_mod.value(coal_dt, 0).?.double);
        try t.expectEqual(@as(f64, 1.0), rows_mod.value(coal_dt, 3).?.double);

        const coal_decb = try ev.eval(proj[8], tile, scratch);
        for (0..4) |r| try t.expectEqual(@as(i64, 15), rows_mod.value(coal_decb, r).?.int);

        const coal_f64b = try ev.eval(proj[9], tile, scratch);
        for (0..4) |r| try t.expectEqual(@as(f64, 1.0), rows_mod.value(coal_f64b, r).?.double);

        const coal_bi = try ev.eval(proj[10], tile, scratch);
        try t.expectEqual(@as(i64, 1), rows_mod.value(coal_bi, 0).?.int);
        try t.expectEqual(@as(i64, 0), rows_mod.value(coal_bi, 1).?.int);
        try t.expectEqual(@as(i64, 1), rows_mod.value(coal_bi, 2).?.int);
        try t.expectEqual(@as(?rows_mod.Value, null), rows_mod.value(coal_bi, 3));

        const coal_bi_add = try ev.eval(proj[11], tile, scratch);
        try t.expectEqual(@as(i64, 128), rows_mod.value(coal_bi_add, 0).?.int);
        try t.expectEqual(@as(i64, 127), rows_mod.value(coal_bi_add, 1).?.int);
        try t.expectEqual(@as(i64, 128), rows_mod.value(coal_bi_add, 2).?.int);
        try t.expectEqual(@as(i64, 127), rows_mod.value(coal_bi_add, 3).?.int);

        const case_bi_add = try ev.eval(proj[12], tile, scratch);
        try t.expectEqual(@as(i64, 2147483648), rows_mod.value(case_bi_add, 0).?.int);
        try t.expectEqual(@as(i64, 2147483647), rows_mod.value(case_bi_add, 1).?.int);
        try t.expectEqual(@as(i64, 2147483647), rows_mod.value(case_bi_add, 2).?.int);
        try t.expectEqual(@as(i64, 2147483647), rows_mod.value(case_bi_add, 3).?.int);
    }

    // 4. Bind-time refusals.
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "SELECT unknown_fn(i) AS r FROM t", .err = error.UnknownFunction },
        .{ .sql = "SELECT abs(i, 2) AS r FROM t", .err = error.WrongArity },
        .{ .sql = "SELECT CAST(f32 + 1 AS VARCHAR) AS r FROM t", .err = error.TypeMismatch },
        .{ .sql = "SELECT +s AS r FROM t", .err = error.TypeMismatch },
        .{ .sql = "SELECT -u64 AS r FROM t", .err = error.Unsigned64Operand },
        .{ .sql = "SELECT CASE WHEN b1 THEN NULL ELSE NULL END AS r FROM t", .err = error.UnsupportedCase },
        .{ .sql = "SELECT date_trunc('dow', ts_us) AS r FROM t", .err = error.UnsupportedDatePart },
        .{ .sql = "SELECT i FROM t WHERE least(b1, i) IS NULL", .err = error.TypeMismatch },
        .{ .sql = "SELECT i FROM t WHERE greatest(i, b1) IS NULL", .err = error.TypeMismatch },
        .{ .sql = "SELECT i FROM t WHERE least(i + 1, true) IS NULL", .err = error.TypeMismatch },
        .{ .sql = "SELECT i FROM t WHERE greatest(true, i + 1) IS NULL", .err = error.TypeMismatch },
        .{ .sql = "SELECT least(b1, i) AS r FROM t", .err = error.TypeMismatch },
        .{ .sql = "SELECT greatest(1, b1) AS r FROM t", .err = error.TypeMismatch },
        .{ .sql = "SELECT i FROM t WHERE coalesce(b1, s) IS NULL", .err = error.TypeMismatch },
        .{ .sql = "SELECT i FROM t WHERE CASE WHEN b1 THEN b2 ELSE s END IS NULL", .err = error.UnsupportedCase },
        .{ .sql = "SELECT i FROM t WHERE coalesce(b1, d) IS NULL", .err = error.TypeMismatch },
    }) |rc| {
        var p: Programs = .{ .arena = aa, .parse = parse };
        try t.expectError(rc.err, bind.bind(aa, &p, .{ .describe = Opened.describe }, rc.sql, .{}));
    }
}

test "engine types: EXISTS and NOT EXISTS with GROUP BY and HAVING" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    // Outer table: duplicate keys, NULL key, key with no inner match, key failing HAVING, key passing HAVING.
    const o_fields = [_]C.Field{
        .{ .name = "dup_id", .meaning = C.Meaning.int64, .nullable = false },
        .{ .name = "k", .meaning = C.Meaning.int64, .nullable = true },
    };
    const o_dup = [_]i64{ 1, 2, 3, 4, 5, 6 };
    const o_k = [_]i64{ 10, 10, 20, 30, 0, 40 };
    const o_valid = [_]u64{0b101111}; // row 4 has NULL k
    try writeParquetFile(a, tmp.dir, "o.parquet", &o_fields, .{
        .len = 6,
        .columns = &.{
            .{ .data = .{ .int = &o_dup } },
            .{ .valid = &o_valid, .data = .{ .int = &o_k } },
        },
    });

    // Inner table:
    //   k=10 -> m=1: v=20+20=40 (>35), m=2: v=5 (<=35)
    //   k=20 -> m=1: v=10+15=25 (<=35)
    //   k=30 -> m=1: v=40 (>35)
    //   k=NULL -> m=1: v=100 (>35, must never match o.k = NULL)
    const s_fields = [_]C.Field{
        .{ .name = "k", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "m", .meaning = C.Meaning.int64, .nullable = false },
        .{ .name = "v", .meaning = C.Meaning.int64, .nullable = false },
    };
    const s_k = [_]i64{ 10, 10, 10, 20, 20, 30, 0 };
    const s_m = [_]i64{ 1, 1, 2, 1, 1, 1, 1 };
    const s_v = [_]i64{ 20, 20, 5, 10, 15, 40, 100 };
    const s_valid = [_]u64{0b0111111}; // row 6 has NULL k
    try writeParquetFile(a, tmp.dir, "s.parquet", &s_fields, .{
        .len = 7,
        .columns = &.{
            .{ .valid = &s_valid, .data = .{ .int = &s_k } },
            .{ .data = .{ .int = &s_m } },
            .{ .data = .{ .int = &s_v } },
        },
    });

    const po = try tmp.dir.realPathFileAlloc(futex_io, "o.parquet", a);
    defer a.free(po);
    const ps = try tmp.dir.realPathFileAlloc(futex_io, "s.parquet", a);
    defer a.free(ps);
    try writeParquetFile(a, tmp.dir, "u.parquet", &.{
        .{ .name = "id", .meaning = C.Meaning.int64, .nullable = false },
        .{ .name = "u", .meaning = C.Meaning.uint64, .nullable = false },
    }, .{ .len = 2, .columns = &.{ .{ .data = .{ .int = &.{ 1, 2 } } }, .{ .data = .{ .wide = &.{ 11, 21 } } } } });
    const pu = try tmp.dir.realPathFileAlloc(futex_io, "u.parquet", a);
    defer a.free(pu);

    const cases = [_]struct { sql: []const u8, want: []const u8 }{
        // Exact `sql_unnest:1c:exists-grouped-having` shape: k=10 (sum=45>35) and k=30 (sum=40>35).
        .{
            .sql = "SELECT o.dup_id, o.k FROM '{o}' o WHERE EXISTS (SELECT 1 FROM '{s}' s WHERE s.k = o.k GROUP BY s.k HAVING sum(s.v) > 35) ORDER BY o.dup_id",
            .want = "{\"dup_id\":1,\"k\":10}\n{\"dup_id\":2,\"k\":10}\n{\"dup_id\":4,\"k\":30}\n",
        },
        // NOT EXISTS with GROUP BY and HAVING: k=20, k=NULL, k=40.
        .{
            .sql = "SELECT o.dup_id, o.k FROM '{o}' o WHERE NOT EXISTS (SELECT 1 FROM '{s}' s WHERE s.k = o.k GROUP BY s.k HAVING sum(s.v) > 35) ORDER BY o.dup_id",
            .want = "{\"dup_id\":3,\"k\":20}\n{\"dup_id\":5,\"k\":null}\n{\"dup_id\":6,\"k\":40}\n",
        },
        // Multi-key GROUP BY (s.k, s.m): k=10 has (10,1) with sum=40>35 and (10,2) with sum=5; k=30 has (30,1) with sum=40>35.
        .{
            .sql = "SELECT o.dup_id FROM '{o}' o WHERE EXISTS (SELECT 1 FROM '{s}' s WHERE s.k = o.k GROUP BY s.k, s.m HAVING sum(s.v) > 35) ORDER BY o.dup_id",
            .want = "{\"dup_id\":1}\n{\"dup_id\":2}\n{\"dup_id\":4}\n",
        },
        // Extra inner WHERE predicate beside correlation.
        .{
            .sql = "SELECT o.dup_id FROM '{o}' o WHERE EXISTS (SELECT 1 FROM '{s}' s WHERE s.k = o.k AND s.m = 2 GROUP BY s.k HAVING sum(s.v) > 0) ORDER BY o.dup_id",
            .want = "{\"dup_id\":1}\n{\"dup_id\":2}\n",
        },
        // Uncorrelated EXISTS with GROUP BY + HAVING (true and false).
        .{
            .sql = "SELECT o.dup_id FROM '{o}' o WHERE EXISTS (SELECT 1 FROM '{s}' s GROUP BY s.k HAVING sum(s.v) > 40) ORDER BY o.dup_id",
            .want = "{\"dup_id\":1}\n{\"dup_id\":2}\n{\"dup_id\":3}\n{\"dup_id\":4}\n{\"dup_id\":5}\n{\"dup_id\":6}\n",
        },
        .{
            .sql = "SELECT o.dup_id FROM '{o}' o WHERE EXISTS (SELECT 1 FROM '{s}' s GROUP BY s.k HAVING sum(s.v) > 500) ORDER BY o.dup_id",
            .want = "",
        },
        // A key by its position in the SELECT list. All rows as one group would have a sum of 210.
        .{
            .sql = "SELECT o.dup_id FROM '{o}' o WHERE EXISTS (SELECT s.k FROM '{s}' s GROUP BY 1 HAVING sum(s.v) > 100)",
            .want = "",
        },
        .{
            .sql = "SELECT o.dup_id FROM '{o}' o WHERE EXISTS (SELECT 1, s.k FROM '{s}' s WHERE s.k = o.k GROUP BY 2 HAVING sum(s.v) > 35) ORDER BY o.dup_id",
            .want = "{\"dup_id\":1}\n{\"dup_id\":2}\n{\"dup_id\":4}\n",
        },
        // Uncorrelated EXISTS with HAVING without GROUP BY.
        .{
            .sql = "SELECT o.dup_id FROM '{o}' o WHERE EXISTS (SELECT 1 FROM '{s}' s HAVING sum(s.v) > 100) ORDER BY o.dup_id",
            .want = "{\"dup_id\":1}\n{\"dup_id\":2}\n{\"dup_id\":3}\n{\"dup_id\":4}\n{\"dup_id\":5}\n{\"dup_id\":6}\n",
        },
    };
    for (cases) |tc| {
        const s1 = try std.mem.replaceOwned(u8, a, tc.sql, "{o}", po);
        defer a.free(s1);
        const sql = try std.mem.replaceOwned(u8, a, s1, "{s}", ps);
        defer a.free(sql);
        for ([_]usize{ 1, 4 }) |workers| {
            const got = try runJsonl(a, sql, workers);
            defer a.free(got);
            try t.expectEqualStrings(tc.want, got);
        }
    }

    // Refusals: count-bug shape (correlated HAVING without GROUP BY), correlation on non-key column, outer column in HAVING.
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{
            .sql = "SELECT o.dup_id FROM '{o}' o WHERE EXISTS (SELECT 1 FROM '{s}' s WHERE s.k = o.k HAVING count(*) = 0)",
            .err = error.UnsupportedQuery,
        },
        .{
            .sql = "SELECT o.dup_id FROM '{o}' o WHERE EXISTS (SELECT 1 FROM '{s}' s WHERE s.v = o.k GROUP BY s.k HAVING sum(s.v) > 35)",
            .err = error.UnsupportedQuery,
        },
        .{
            .sql = "SELECT o.dup_id FROM '{o}' o WHERE EXISTS (SELECT 1 FROM '{s}' s WHERE s.k = o.k GROUP BY s.k HAVING sum(s.v) > o.dup_id)",
            .err = error.UnknownColumn,
        },
        .{
            .sql = "SELECT o.dup_id FROM '{o}' o WHERE EXISTS (SELECT * FROM '{s}' s GROUP BY 1 HAVING sum(s.v) > 100)",
            .err = error.UnsupportedQuery,
        },
        .{
            .sql = "SELECT o.dup_id FROM '{o}' o WHERE EXISTS (SELECT s.k FROM '{s}' s GROUP BY 2 HAVING sum(s.v) > 100)",
            .err = error.UnknownColumn,
        },
        // Without a group, HAVING would be one more condition on the rows, and no row has to be there for the one group.
        .{ .sql = "SELECT o.dup_id FROM '{o}' o WHERE EXISTS (SELECT 1 FROM '{s}' s HAVING 1 = 1)", .err = error.HavingNotSupported },
        .{ .sql = "SELECT s.k FROM '{s}' s HAVING s.v > 10", .err = error.HavingNotSupported },
        .{ .sql = "SELECT 1 AS one FROM '{s}' s HAVING 1 = 1", .err = error.HavingNotSupported },
        // The outer `u` is where the inner sum is among the groups, and no aggregate for that.
        .{
            .sql = "SELECT w.id FROM '{u}' w WHERE EXISTS (SELECT 1 FROM '{s}' s WHERE s.k = w.u - 1 GROUP BY s.k HAVING sum(s.v) > 35)",
            .err = error.Unsigned64Operand,
        },
    }) |rc| {
        const s1 = try std.mem.replaceOwned(u8, a, rc.sql, "{o}", po);
        defer a.free(s1);
        const s2 = try std.mem.replaceOwned(u8, a, s1, "{u}", pu);
        defer a.free(s2);
        const sql = try std.mem.replaceOwned(u8, a, s2, "{s}", ps);
        defer a.free(sql);
        try t.expectError(rc.err, runJsonl(a, sql, 1));
    }
}

test "engine types: deepest allowed expressions (33 levels) run on a 1 MiB stack and 34 refuses ExpressionTooDeep" {
    const t = std.testing;
    const a = t.allocator;
    const max_depth = @import("../core/limits.zig").default.expression_depth;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const fields = [_]C.Field{
        .{ .name = "a", .meaning = C.Meaning.int64, .nullable = false },
    };
    const vals = [_]i64{ 1, 2 };
    try writeParquetFile(a, tmp.dir, "ec.parquet", &fields, .{
        .len = 2,
        .columns = &.{.{ .data = .{ .int = &vals } }},
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "ec.parquet", a);
    defer a.free(path);

    const Runner = struct {
        path: []const u8,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.runInner() catch |e| {
                self.err = e;
            };
        }

        fn sumTerms(alloc: std.mem.Allocator, term: []const u8, count: usize) ![]u8 {
            var out: std.ArrayList(u8) = .empty;
            for (0..count) |i| {
                if (i != 0) try out.appendSlice(alloc, " + ");
                try out.appendSlice(alloc, term);
            }
            return out.toOwnedSlice(alloc);
        }

        fn runInner(self: *@This()) !void {
            const alloc = std.testing.allocator;
            // 1. Post-agg sum(a) added 33 times (ec0:depth-postagg:33) at the full limit.
            {
                const expr = try sumTerms(alloc, "sum(a)", max_depth);
                defer alloc.free(expr);
                const sql = try std.fmt.allocPrint(alloc, "SELECT {s} AS v FROM '{s}'", .{ expr, self.path });
                defer alloc.free(sql);
                const got = try runJsonl(alloc, sql, 1);
                defer alloc.free(got);
                const want = try std.fmt.allocPrint(alloc, "{{\"v\":{d}}}\n", .{3 * max_depth});
                defer alloc.free(want);
                try std.testing.expectEqualStrings(want, got);
            }
            // 2. Projection and WHERE filter at full limit (33 terms).
            {
                const expr = try sumTerms(alloc, "a", max_depth);
                defer alloc.free(expr);
                const sql = try std.fmt.allocPrint(alloc, "SELECT {s} AS v FROM '{s}' WHERE {s} > 0 ORDER BY v", .{ expr, self.path, expr });
                defer alloc.free(sql);
                const got = try runJsonl(alloc, sql, 1);
                defer alloc.free(got);
                const want = try std.fmt.allocPrint(alloc, "{{\"v\":{d}}}\n{{\"v\":{d}}}\n", .{ max_depth, 2 * max_depth });
                defer alloc.free(want);
                try std.testing.expectEqualStrings(want, got);
            }
            // 3. One past the limit (34 terms) refuses with ExpressionTooDeep in both post-agg and filter.
            {
                const post = try sumTerms(alloc, "sum(a)", max_depth + 1);
                defer alloc.free(post);
                const sql_post = try std.fmt.allocPrint(alloc, "SELECT {s} AS v FROM '{s}'", .{ post, self.path });
                defer alloc.free(sql_post);
                try std.testing.expectError(error.ExpressionTooDeep, runJsonl(alloc, sql_post, 1));

                const filt = try sumTerms(alloc, "a", max_depth + 1);
                defer alloc.free(filt);
                const sql_filt = try std.fmt.allocPrint(alloc, "SELECT count(*) AS n FROM '{s}' WHERE {s} > 0", .{ self.path, filt });
                defer alloc.free(sql_filt);
                try std.testing.expectError(error.ExpressionTooDeep, runJsonl(alloc, sql_filt, 1));
            }
        }
    };

    var r: Runner = .{ .path = path };
    const th = try std.Thread.spawn(.{ .stack_size = 1 << 20 }, Runner.run, .{&r});
    th.join();
    if (r.err) |e| return e;
}

test "types: every error that an evaluation raises is one of a row, or one of the engine or the machine" {
    const of_a_row = [_][]const u8{
        "DivisionByZero",             "DecimalOverflow",          "IntegerOverflowAdd",      "IntegerOverflowSub",
        "IntegerOverflowMul",         "IntegerOverflowDiv",       "IntegerOverflowAbs",      "IntegerOverflowRound",
        "InsufficientPadding",        "ConversionInvalid",        "ConversionOutOfRange",    "DecodeInvalidUtf8",
        "InvalidBinaryValue",         "ListNullElement",          "ListLengthMismatch",      "DateOutOfRange",
        "TimestampOutOfRange",        "InfiniteDate",             "Int96CastDateOutOfRange", "Int96CastTimestampOutOfRange",
        "Int96CastVarcharOutOfRange", "Int96DateTruncOutOfRange", "Int96DatePartOutOfRange", "Int96StrftimeOutOfRange",
        "Int96DateDiffOutOfRange",    "Int96DateNameOutOfRange",  "Int96EpochOutOfRange",    "Int96EpochNsOutOfRange",
        "InvalidRegex",               "UnsupportedRegex",         "RegexTooBig",
    };
    // The format of `strftime` is compiled when a query is bound.
    const others = [_][]const u8{ "TypeMismatch", "UnsupportedType", "ColumnNotRead", "InvalidFormat", "InvalidVectorLiteral", "OutOfMemory", "Canceled" };
    const programs: Programs = .{ .arena = std.testing.allocator, .parse = undefined, .diag = null };
    inline for (of_a_row) |name| try std.testing.expect(programs.evaluator().row_error(@field(anyerror, name)));
    // Raised where a column's values are read, `core/parquet/int96.zig`.
    try std.testing.expect(programs.evaluator().row_error(error.Int96OutOfRange));
    inline for (others) |name| try std.testing.expect(!programs.evaluator().row_error(@field(anyerror, name)));

    // A new name fails here until somebody has said which of the two it is.
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const known = of_a_row ++ others;
    var met: [known.len]bool = @splat(false);
    var unknown: usize = 0;
    for ([_][]const u8{
        "src/engine/meaning/eval_arith.zig", "src/engine/meaning/eval_table.zig", "src/engine/meaning/eval_tile.zig",
        "src/core/expr/calendar.zig",        "src/core/expr/text_ops.zig",        "src/core/expr/regex.zig",
        "src/core/expr/text_format.zig",     "src/engine/meaning/distance.zig",
    }) |path| {
        // The sources lie beside the tests wherever these are built. A machine that only runs them has none.
        const text = std.Io.Dir.cwd().readFileAlloc(futex_io, path, arena.allocator(), .limited(16 << 20)) catch |err|
            return if (err == error.FileNotFound) error.SkipZigTest else err;
        var in_test = false;
        var lines = std.mem.splitScalar(u8, text, '\n');
        while (lines.next()) |line| {
            if (std.mem.startsWith(u8, line, "test \"")) in_test = true;
            defer if (std.mem.startsWith(u8, line, "}")) {
                in_test = false;
            };
            if (in_test) continue;
            const code = line[0 .. std.mem.indexOf(u8, line, "//") orelse line.len];
            var from: usize = 0;
            while (std.mem.indexOfPos(u8, code, from, "error.")) |at| {
                from = at + "error.".len;
                var end = from;
                while (end < code.len and std.ascii.isAlphanumeric(code[end])) end += 1;
                const name = code[from..end];
                for (known, &met) |one, *seen| {
                    if (!std.mem.eql(u8, one, name)) continue;
                    seen.* = true;
                    break;
                } else {
                    unknown += 1;
                    std.debug.print("{s} names error.{s}: put it into `of_a_row` or `others`\n", .{ path, name });
                }
            }
        }
    }
    for (known, met) |name, seen| {
        if (!seen) std.debug.print("no evaluation names error.{s} any more\n", .{name});
        try std.testing.expect(seen);
    }
    try std.testing.expectEqual(0, unknown);
}

test "engine: multi-file FLOAT16 re-encode preserves numeric bounds and filter rows" {
    const t = std.testing;
    const encoder = @import("../core/writer/encoder.zig");
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDirPath(futex_io, "in");
    var in_dir = try tmp.dir.openDir(futex_io, "in", .{});
    defer in_dir.close(futex_io);
    const f16_elem: schema.SchemaElement = .{
        .type = .FIXED_LEN_BYTE_ARRAY,
        .type_length = 2,
        .repetition_type = .OPTIONAL,
        .name = "h",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
        .logical_type = .{ .FLOAT16 = .{} },
    };
    const root2: schema.SchemaElement = .{
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .name = "schema",
        .num_children = 2,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    const encF16 = struct {
        fn bytes(alloc: std.mem.Allocator, v: f16) ![]const u8 {
            const b = try alloc.alloc(u8, 2);
            std.mem.writeInt(u16, b[0..2], @bitCast(v), .little);
            return b;
        }
    }.bytes;

    const s0 = [_]schema.SchemaElement{
        root2,
        .{ .type = .INT32, .type_length = null, .repetition_type = .OPTIONAL, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null },
        f16_elem,
    };
    try writeCustomParquet(a, in_dir, "0.parquet", &s0, 1, 3, struct {
        fn go(aa: std.mem.Allocator, _: usize, _: usize, ci: usize, elem: *const schema.SchemaElement) !encoder.EncodedColumn {
            const path = try aa.alloc([]const u8, 1);
            path[0] = elem.name;
            return if (ci == 0)
                encoder.encodeColumn(aa, .{ .values = .{ .i32 = .{ .values = &.{ 0, 1, 2 } } }, .schema_elem = elem, .path_in_schema = path, .dictionary_bloom = false })
            else
                encoder.encodeColumn(aa, .{
                    .values = .{ .string = .{ .values = &.{ try encF16(aa, 1.0009765625), try encF16(aa, 2.0), try encF16(aa, 4.00390625) } } },
                    .schema_elem = elem,
                    .path_in_schema = path,
                    .dictionary_bloom = false,
                });
        }
    }.go);

    const s1 = [_]schema.SchemaElement{
        root2,
        .{ .type = .INT64, .type_length = null, .repetition_type = .OPTIONAL, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null },
        f16_elem,
    };
    try writeCustomParquet(a, in_dir, "1.parquet", &s1, 1, 2, struct {
        fn go(aa: std.mem.Allocator, _: usize, _: usize, ci: usize, elem: *const schema.SchemaElement) !encoder.EncodedColumn {
            const path = try aa.alloc([]const u8, 1);
            path[0] = elem.name;
            return if (ci == 0)
                encoder.encodeColumn(aa, .{ .values = .{ .i64 = .{ .values = &.{ 5, 6 } } }, .schema_elem = elem, .path_in_schema = path, .dictionary_bloom = false })
            else
                encoder.encodeColumn(aa, .{
                    .values = .{ .string = .{ .values = &.{ try encF16(aa, 5.5), try encF16(aa, 6.5) } } },
                    .schema_elem = elem,
                    .path_in_schema = path,
                    .dictionary_bloom = false,
                });
        }
    }.go);

    const dir_abs = try tmp.dir.realPathFileAlloc(futex_io, "in", a);
    const sql_write = try std.fmt.allocPrint(a, "SELECT * FROM '{s}/*.parquet'", .{dir_abs});
    const out = try runParquet(a, sql_write, true, 1);
    const meta = try metadata.open(a, out.bytes);
    try t.expectEqualSlices(i16, &.{ schema.COLUMN_ORDER_TYPE_DEFINED, schema.COLUMN_ORDER_TYPE_DEFINED }, meta.column_orders.?.items);
    const h_chunk = meta.row_groups.items[0].columns.items[1];
    const h_st = h_chunk.meta_data.?.statistics.?;
    try t.expect(h_st.min == null and h_st.max == null);
    try t.expectEqualSlices(u8, &.{ 0x01, 0x3c }, h_st.min_value.?);
    try t.expectEqualSlices(u8, &.{ 0x01, 0x44 }, h_st.max_value.?);
    try t.expectEqual(@as(?i64, 0), h_st.nan_count);
    try t.expect(h_chunk.column_index_offset != null);

    try tmp.dir.writeFile(futex_io, .{ .sub_path = "out.parquet", .data = out.bytes });
    const out_abs = try tmp.dir.realPathFileAlloc(futex_io, "out.parquet", a);
    const sql_read = try std.fmt.allocPrint(a, "SELECT id, h FROM '{s}' WHERE h < 1.5", .{out_abs});
    const pruned = try runJsonl(a, sql_read, 1);
    try t.expectEqualStrings("{\"id\":0,\"h\":1.0009765625}\n", pruned);
}

test "engine: re-encoded unordered and raw-byte types emit truthful bounds, column_orders, and Bloom refusals" {
    const t = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    for ([_]struct { path: []const u8, expect_order: i16, expect_bounds: bool, expect_bloom_ok: bool }{
        .{ .path = "ci/fixtures/parquet/format_interval.parquet", .expect_order = schema.COLUMN_ORDER_TYPE_DEFINED, .expect_bounds = false, .expect_bloom_ok = false },
        .{ .path = "ci/fixtures/parquet/format_geometry.parquet", .expect_order = schema.COLUMN_ORDER_TYPE_DEFINED, .expect_bounds = false, .expect_bloom_ok = false },
        .{ .path = "ci/fixtures/parquet/format_bson.parquet", .expect_order = schema.COLUMN_ORDER_TYPE_DEFINED, .expect_bounds = true, .expect_bloom_ok = true },
    }) |case| {
        const sql = try std.fmt.allocPrint(a, "SELECT v FROM '{s}' LIMIT 2", .{case.path});
        const out = try runParquet(a, sql, true, 1);
        const meta = try metadata.open(a, out.bytes);
        try t.expectEqualSlices(i16, &.{case.expect_order}, meta.column_orders.?.items);
        const chunk = meta.row_groups.items[0].columns.items[0];
        if (chunk.meta_data.?.statistics) |st| {
            try t.expectEqual(case.expect_bounds, st.min_value != null and st.max_value != null);
            try t.expect(st.min == null and st.max == null);
        } else {
            try t.expect(!case.expect_bounds);
        }
        try t.expectEqual(case.expect_bounds, chunk.column_index_offset != null);

        var q: Query = undefined;
        try q.init(a, sql, .{ .copies = true }, null, null);
        defer q.deinit();
        const Spec = struct { column: []const u8, fpp: f64 = 0.01 };
        const res = parquet_out.resolveBlooms(a, q.schema(), q.parquetLayout(), &[_]Spec{.{ .column = "v" }}, null);
        if (case.expect_bloom_ok) {
            _ = try res;
        } else {
            try t.expectError(error.BloomFilterUnsupportedColumn, res);
        }
    }
}

test "engine: raw copy preserves foreign column_orders across projection and strips mixed orders" {
    const t = std.testing;
    const thrift = @import("../core/thrift.zig");
    const encoder = @import("../core/writer/encoder.zig");
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const writeWithOrders = struct {
        fn go(aa: std.mem.Allocator, dir: std.Io.Dir, name: []const u8, orders: []const i16, codec: schema.CompressionCodec, s_vals: []const []const u8, ids: []const i64, s_min: []const u8, s_max: []const u8, with_page_stats: bool) ![]u8 {
            const root: schema.SchemaElement = .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 2, .scale = null, .precision = null, .field_id = null };
            const s_elem: schema.SchemaElement = .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "s", .num_children = null, .scale = null, .precision = null, .field_id = null, .logical_type = .{ .STRING = .{} }, .converted_type = .UTF8 };
            const id_elem: schema.SchemaElement = .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null };
            var s_bytes: []const u8 = undefined;
            var sm: schema.ColumnMetaData = undefined;
            if (with_page_stats) {
                var body: std.ArrayList(u8) = .empty;
                for (s_vals) |v| {
                    var lb: [4]u8 = undefined;
                    std.mem.writeInt(u32, &lb, @intCast(v.len), .little);
                    try body.appendSlice(aa, &lb);
                    try body.appendSlice(aa, v);
                }
                var hw = thrift.Writer.init(aa);
                hw.writeStructBegin();
                try hw.writeFieldI32(1, @backingInt(schema.PageType.DATA_PAGE));
                try hw.writeFieldI32(2, @intCast(body.items.len));
                try hw.writeFieldI32(3, @intCast(body.items.len));
                try hw.writeFieldBegin(.Struct, 5);
                hw.writeStructBegin();
                try hw.writeFieldI32(1, @intCast(s_vals.len));
                try hw.writeFieldI32(2, @backingInt(schema.Encoding.PLAIN));
                try hw.writeFieldI32(3, @backingInt(schema.Encoding.RLE));
                try hw.writeFieldI32(4, @backingInt(schema.Encoding.RLE));
                try hw.writeFieldBegin(.Struct, 5);
                try (schema.Statistics{ .min_value = s_min, .max_value = s_max, .null_count = 0 }).write(&hw);
                try hw.writeStructEnd();
                try hw.writeStructEnd();
                s_bytes = try std.mem.concat(aa, u8, &.{ hw.bytes(), body.items });
                var path: schema.StringList = .empty;
                try path.append(aa, "s");
                var encs: schema.EncodingList = .empty;
                try encs.append(aa, .PLAIN);
                sm = .{
                    .type = .BYTE_ARRAY,
                    .encodings = encs,
                    .path_in_schema = path,
                    .codec = .UNCOMPRESSED,
                    .num_values = @intCast(s_vals.len),
                    .total_uncompressed_size = @intCast(s_bytes.len),
                    .total_compressed_size = @intCast(s_bytes.len),
                    .data_page_offset = 0,
                    .index_page_offset = null,
                    .dictionary_page_offset = null,
                    .statistics = .{ .min_value = s_min, .max_value = s_max, .null_count = 0 },
                };
            } else {
                const s_enc = try encoder.encodeColumn(aa, .{ .values = .{ .string = .{ .values = s_vals } }, .schema_elem = &s_elem, .path_in_schema = &.{"s"}, .codec = codec, .distinct = true, .dictionary_bloom = false });
                s_bytes = s_enc.bytes;
                sm = s_enc.meta;
                sm.statistics = .{ .min_value = s_min, .max_value = s_max, .null_count = 0 };
            }
            const id_enc = try encoder.encodeColumn(aa, .{ .values = .{ .i64 = .{ .values = ids } }, .schema_elem = &id_elem, .path_in_schema = &.{"id"}, .codec = codec, .distinct = true, .dictionary_bloom = false });
            var buf: std.ArrayList(u8) = .empty;
            try buf.appendSlice(aa, "PAR1");
            const s_off: i64 = @intCast(buf.items.len);
            try buf.appendSlice(aa, s_bytes);
            const id_off: i64 = @intCast(buf.items.len);
            try buf.appendSlice(aa, id_enc.bytes);
            sm.data_page_offset += s_off;
            var im = id_enc.meta;
            im.data_page_offset += id_off;
            var cols: std.ArrayList(schema.ColumnChunk) = .empty;
            try cols.appendSlice(aa, &.{
                .{ .file_path = null, .file_offset = s_off, .meta_data = sm },
                .{ .file_path = null, .file_offset = id_off, .meta_data = im },
            });
            var rgs: std.ArrayList(schema.RowGroup) = .empty;
            try rgs.append(aa, .{ .columns = cols, .total_byte_size = sm.total_uncompressed_size + im.total_uncompressed_size, .num_rows = @intCast(ids.len) });
            var elems: std.ArrayList(schema.SchemaElement) = .empty;
            try elems.appendSlice(aa, &.{ root, s_elem, id_elem });
            var co: std.ArrayList(i16) = .empty;
            try co.appendSlice(aa, orders);
            const fmd: schema.FileMetaData = .{ .version = 1, .schema = elems, .num_rows = @intCast(ids.len), .created_by = "custom", .row_groups = rgs, .column_orders = co };
            var tw = thrift.Writer.init(aa);
            try fmd.write(&tw);
            try buf.appendSlice(aa, tw.bytes());
            var len_le: [4]u8 = undefined;
            std.mem.writeInt(u32, &len_le, @intCast(tw.bytes().len), .little);
            try buf.appendSlice(aa, &len_le);
            try buf.appendSlice(aa, "PAR1");
            try dir.writeFile(futex_io, .{ .sub_path = name, .data = buf.items });
            return try dir.realPathFileAlloc(futex_io, name, aa);
        }
    }.go;

    const p99 = try writeWithOrders(a, tmp.dir, "p99.parquet", &.{ 99, 1 }, .UNCOMPRESSED, &.{ "a", "B", "c" }, &.{ 1, 2, 3 }, "a", "c", true);

    // 1. Pure copy preserves [99, 1]; reordered projection re-encodes with [1, 1].
    const out_pure = try runParquet(a, try std.fmt.allocPrint(a, "SELECT s, id FROM '{s}'", .{p99}), true, 1);
    const meta_pure = try metadata.open(a, out_pure.bytes);
    try t.expectEqual(@as(usize, 1), out_pure.raw_rgs);
    try t.expectEqualSlices(i16, &.{ 99, 1 }, meta_pure.column_orders.?.items);
    try tmp.dir.writeFile(futex_io, .{ .sub_path = "pure.parquet", .data = out_pure.bytes });
    const pure_abs = try tmp.dir.realPathFileAlloc(futex_io, "pure.parquet", a);
    const got_pure = try runJsonl(a, try std.fmt.allocPrint(a, "SELECT s FROM '{s}' WHERE s = 'B'", .{pure_abs}), 1);
    try t.expectEqualStrings("{\"s\":\"B\"}\n", got_pure);

    const out_reord = try runParquet(a, try std.fmt.allocPrint(a, "SELECT id, s FROM '{s}'", .{p99}), true, 1);
    const meta_reord = try metadata.open(a, out_reord.bytes);
    try t.expectEqual(@as(usize, 1), out_reord.tile_rgs);
    try t.expectEqualSlices(i16, &.{ 1, 1 }, meta_reord.column_orders.?.items);

    try tmp.dir.createDirPath(futex_io, "mix_co");
    var mix_dir = try tmp.dir.openDir(futex_io, "mix_co", .{});
    defer mix_dir.close(futex_io);
    _ = try writeWithOrders(a, mix_dir, "0.parquet", &.{ 99, 1 }, .UNCOMPRESSED, &.{ "a", "B", "c" }, &.{ 1, 2, 3 }, "a", "c", true);
    _ = try writeWithOrders(a, mix_dir, "1.parquet", &.{ 1, 1 }, .SNAPPY, &.{ "d", "e", "f" }, &.{ 4, 5, 6 }, "d", "f", false);
    const mix_dir_abs = try tmp.dir.realPathFileAlloc(futex_io, "mix_co", a);

    // 2. Mixed raw-copied [99, 1] + [1, 1] strips s bounds + page-header stats and emits [1, 1] (never empty union 0).
    const out_mix = try runParquet(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}/*.parquet'", .{mix_dir_abs}), true, 1);
    try verifyWrittenClaims(a, out_mix.bytes);
    const meta_mix = try metadata.open(a, out_mix.bytes);
    try t.expectEqual(@as(usize, 2), out_mix.raw_rgs);
    try t.expectEqualSlices(i16, &.{ 1, 1 }, meta_mix.column_orders.?.items);
    for (meta_mix.row_groups.items) |rg| {
        if (rg.columns.items[0].meta_data.?.statistics) |st| {
            try t.expect(st.min_value == null and st.max_value == null);
        }
    }
    try tmp.dir.writeFile(futex_io, .{ .sub_path = "mix.parquet", .data = out_mix.bytes });
    const mix_abs = try tmp.dir.realPathFileAlloc(futex_io, "mix.parquet", a);
    const got_mix = try runJsonl(a, try std.fmt.allocPrint(a, "SELECT s FROM '{s}' WHERE s = 'B'", .{mix_abs}), 1);
    try t.expectEqualStrings("{\"s\":\"B\"}\n", got_mix);

    // 3. Incoming empty union [0, 1] strips chunk bounds, ColumnIndex, and page-header stats and emits [1, 1].
    const p0 = try writeWithOrders(a, tmp.dir, "p0.parquet", &.{ 0, 1 }, .UNCOMPRESSED, &.{ "a", "B", "c" }, &.{ 1, 2, 3 }, "a", "c", true);
    const out_ord0 = try runParquet(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{p0}), true, 1);
    try verifyWrittenClaims(a, out_ord0.bytes);
    const meta_ord0 = try metadata.open(a, out_ord0.bytes);
    try t.expectEqualSlices(i16, &.{ 1, 1 }, meta_ord0.column_orders.?.items);
    try t.expect(meta_ord0.row_groups.items[0].columns.items[0].meta_data.?.statistics == null);
    try tmp.dir.writeFile(futex_io, .{ .sub_path = "ord0.parquet", .data = out_ord0.bytes });
    const ord0_abs = try tmp.dir.realPathFileAlloc(futex_io, "ord0.parquet", a);
    try t.expectEqualStrings("{\"s\":\"B\"}\n", try runJsonl(a, try std.fmt.allocPrint(a, "SELECT s FROM '{s}' WHERE s = 'B'", .{ord0_abs}), 1));

    // 4. SELECT NULL FROM file emits non-empty column_orders [1].
    const out_null = try runParquet(a, try std.fmt.allocPrint(a, "SELECT NULL AS n FROM '{s}'", .{p99}), true, 1);
    const meta_null = try metadata.open(a, out_null.bytes);
    try t.expectEqualSlices(i16, &.{schema.COLUMN_ORDER_TYPE_DEFINED}, meta_null.column_orders.?.items);

    // 5. Coalesced BYTE_ARRAY DECIMAL(9, 2) emits column_orders [1] with readable bounds.
    try tmp.dir.createDirPath(futex_io, "dec_ba");
    var db_dir = try tmp.dir.openDir(futex_io, "dec_ba", .{});
    defer db_dir.close(futex_io);
    const d_root: schema.SchemaElement = .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 1, .scale = null, .precision = null, .field_id = null };
    const d_elem: schema.SchemaElement = .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "d", .num_children = null, .scale = 2, .precision = 9, .field_id = null, .logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = 9 } }, .converted_type = .DECIMAL };
    for ([_]struct { name: []const u8, lo: []const u8, hi: []const u8 }{
        .{ .name = "0.parquet", .lo = "\x01", .hi = "\x02" },
        .{ .name = "1.parquet", .lo = "\x03", .hi = "\x04" },
    }) |item| {
        const vals = [_][]const u8{ item.lo, item.hi };
        var body: std.ArrayList(u8) = .empty;
        for (vals) |v| {
            var lb: [4]u8 = undefined;
            std.mem.writeInt(u32, &lb, @intCast(v.len), .little);
            try body.appendSlice(a, &lb);
            try body.appendSlice(a, v);
        }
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
        try hw.writeStructEnd();
        try hw.writeStructEnd();
        const chunk_bytes = try std.mem.concat(a, u8, &.{ hw.bytes(), body.items });
        var buf: std.ArrayList(u8) = .empty;
        try buf.appendSlice(a, "PAR1");
        try buf.appendSlice(a, chunk_bytes);
        var path: schema.StringList = .empty;
        try path.append(a, "d");
        var encs: schema.EncodingList = .empty;
        try encs.append(a, .PLAIN);
        var cols: std.ArrayList(schema.ColumnChunk) = .empty;
        try cols.append(a, .{
            .file_path = null,
            .file_offset = 4,
            .meta_data = .{
                .type = .BYTE_ARRAY,
                .encodings = encs,
                .path_in_schema = path,
                .codec = .UNCOMPRESSED,
                .num_values = 2,
                .total_uncompressed_size = @intCast(chunk_bytes.len),
                .total_compressed_size = @intCast(chunk_bytes.len),
                .data_page_offset = 4,
                .index_page_offset = null,
                .dictionary_page_offset = null,
                .statistics = .{ .min_value = item.lo, .max_value = item.hi, .null_count = 0 },
            },
        });
        var rgs: std.ArrayList(schema.RowGroup) = .empty;
        try rgs.append(a, .{ .columns = cols, .total_byte_size = @intCast(chunk_bytes.len), .num_rows = 2 });
        var elems: std.ArrayList(schema.SchemaElement) = .empty;
        try elems.appendSlice(a, &.{ d_root, d_elem });
        var co: std.ArrayList(i16) = .empty;
        try co.append(a, schema.COLUMN_ORDER_TYPE_DEFINED);
        const fmd: schema.FileMetaData = .{ .version = 1, .schema = elems, .num_rows = 2, .created_by = "custom", .row_groups = rgs, .column_orders = co };
        var fw = thrift.Writer.init(a);
        try fmd.write(&fw);
        try buf.appendSlice(a, fw.bytes());
        var len_le: [4]u8 = undefined;
        std.mem.writeInt(u32, &len_le, @intCast(fw.bytes().len), .little);
        try buf.appendSlice(a, &len_le);
        try buf.appendSlice(a, "PAR1");
        try db_dir.writeFile(futex_io, .{ .sub_path = item.name, .data = buf.items });
    }
    const db_abs = try tmp.dir.realPathFileAlloc(futex_io, "dec_ba", a);
    const out_db = try runParquet(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}/*.parquet'", .{db_abs}), true, 1);
    try verifyWrittenClaims(a, out_db.bytes);
    const meta_db = try metadata.open(a, out_db.bytes);
    try t.expectEqualSlices(i16, &.{schema.COLUMN_ORDER_TYPE_DEFINED}, meta_db.column_orders.?.items);
    try t.expect(@import("../core/parquet/statistics.zig").boundsReadable(&meta_db.row_groups.items[0], 0, &meta_db));
    // canCopyMeta refuses raw-copying BYTE_ARRAY DECIMAL, so SELECT * re-encodes DECIMAL(9, 2) as INT32 LE.
    try t.expectEqualSlices(u8, &.{ 1, 0, 0, 0 }, meta_db.row_groups.items[0].columns.items[0].meta_data.?.statistics.?.min_value.?);

    // 6. Rewriting mixed_null_type.parquet emits column_orders [1, 1] (never empty union 0).
    const out_mn = try runParquet(a, "SELECT * FROM 'ci/fixtures/parquet/mixed_null_type.parquet' WHERE g >= 0", true, 1);
    try verifyWrittenClaims(a, out_mn.bytes);
    const meta_mn = try metadata.open(a, out_mn.bytes);
    try t.expectEqualSlices(i16, &.{ schema.COLUMN_ORDER_TYPE_DEFINED, schema.COLUMN_ORDER_TYPE_DEFINED }, meta_mn.column_orders.?.items);
}

test "engine: copy and policy rewrite drop orphan ColumnIndex when OffsetIndex is absent" {
    const t = std.testing;
    const thrift = @import("../core/thrift.zig");
    const encoder = @import("../core/writer/encoder.zig");
    const page_index = @import("../core/writer/page_index.zig");
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const makeOrphan = struct {
        fn go(aa: std.mem.Allocator, dir: std.Io.Dir, name: []const u8, created_by: []const u8) ![]u8 {
            const root: schema.SchemaElement = .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 2, .scale = null, .precision = null, .field_id = null };
            const x_elem: schema.SchemaElement = .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "x", .num_children = null, .scale = null, .precision = null, .field_id = null };
            const y_elem: schema.SchemaElement = .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "y", .num_children = null, .scale = null, .precision = null, .field_id = null };
            const xe = try encoder.encodeColumn(aa, .{ .values = .{ .i64 = .{ .values = &.{ 1, 2 } } }, .schema_elem = &x_elem, .path_in_schema = &.{"x"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
            const ye = try encoder.encodeColumn(aa, .{ .values = .{ .i64 = .{ .values = &.{ 3, 4 } } }, .schema_elem = &y_elem, .path_in_schema = &.{"y"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
            var buf: std.ArrayList(u8) = .empty;
            try buf.appendSlice(aa, "PAR1");
            const xo: i64 = @intCast(buf.items.len);
            try buf.appendSlice(aa, xe.bytes);
            const yo: i64 = @intCast(buf.items.len);
            try buf.appendSlice(aa, ye.bytes);
            var xm = xe.meta;
            xm.data_page_offset += xo;
            var ym = ye.meta;
            ym.data_page_offset += yo;
            var cols: std.ArrayList(schema.ColumnChunk) = .empty;
            try cols.appendSlice(aa, &.{
                .{ .file_path = null, .file_offset = xo, .meta_data = xm },
                .{ .file_path = null, .file_offset = yo, .meta_data = ym },
            });
            // Write ColumnIndex only, omitting OffsetIndex.
            const ci = (try page_index.columnIndex(aa, xe.pages, &x_elem)).?;
            var cw = thrift.Writer.init(aa);
            try ci.write(&cw);
            cols.items[0].column_index_offset = @intCast(buf.items.len);
            cols.items[0].column_index_length = @intCast(cw.bytes().len);
            try buf.appendSlice(aa, cw.bytes());
            var rgs: std.ArrayList(schema.RowGroup) = .empty;
            try rgs.append(aa, .{ .columns = cols, .total_byte_size = xm.total_uncompressed_size + ym.total_uncompressed_size, .num_rows = 2 });
            var elems: std.ArrayList(schema.SchemaElement) = .empty;
            try elems.appendSlice(aa, &.{ root, x_elem, y_elem });
            var co: std.ArrayList(i16) = .empty;
            try co.appendSlice(aa, &.{ schema.COLUMN_ORDER_TYPE_DEFINED, schema.COLUMN_ORDER_TYPE_DEFINED });
            const fmd: schema.FileMetaData = .{ .version = 1, .schema = elems, .num_rows = 2, .created_by = created_by, .row_groups = rgs, .column_orders = co };
            var fw = thrift.Writer.init(aa);
            try fmd.write(&fw);
            try buf.appendSlice(aa, fw.bytes());
            var len_le: [4]u8 = undefined;
            std.mem.writeInt(u32, &len_le, @intCast(fw.bytes().len), .little);
            try buf.appendSlice(aa, &len_le);
            try buf.appendSlice(aa, "PAR1");
            try dir.writeFile(futex_io, .{ .sub_path = name, .data = buf.items });
            return try dir.realPathFileAlloc(futex_io, name, aa);
        }
    }.go;

    const p_trust = try makeOrphan(a, tmp.dir, "orphan_trust.parquet", "zpq test");
    const p_old = try makeOrphan(a, tmp.dir, "orphan_old.parquet", "parquet-mr version 1.9.0 (build 1)");
    for ([_][]const u8{
        try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{p_trust}), // whole_run
        try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{p_old}), // policy_rewrite
        try std.fmt.allocPrint(a, "SELECT x FROM '{s}'", .{p_trust}), // re-encoded subset: paired CI+OI
    }) |sql| {
        const out = try runParquet(a, sql, true, 1);
        const meta = try metadata.open(a, out.bytes);
        const ch = meta.row_groups.items[0].columns.items[0];
        if (out.raw_rgs > 0) {
            try t.expect(ch.column_index_offset == null);
            try t.expect(ch.offset_index_offset == null);
        } else {
            try t.expect((ch.column_index_offset == null) or (ch.offset_index_offset != null));
        }
    }
}

fn verifyWrittenClaims(a: std.mem.Allocator, bytes: []const u8) !void {
    const t = std.testing;
    const thrift = @import("../core/thrift.zig");
    const thrift_patch = @import("../core/writer/thrift_patch.zig");
    const page_index = @import("../core/writer/page_index.zig");
    const statistics = @import("../core/parquet/statistics.zig");
    const bloom = @import("../core/parquet/bloom.zig");
    const compression = @import("../core/parquet/compression.zig");
    const column_mod = @import("../core/parquet/column.zig");
    const fastpath_mod = @import("../core/writer/fastpath.zig");

    var meta = try metadata.open(a, bytes);
    defer meta.deinit(a);
    const is_zpq = if (meta.created_by) |cb| std.mem.startsWith(u8, cb, "zpq version ") else false;

    var leaves: std.ArrayList(schema.LeafIterator.Leaf) = .empty;
    var it: schema.LeafIterator = .init(meta.schema.items);
    while (it.next()) |lf| try leaves.append(a, .{
        .index = lf.index,
        .element = lf.element,
        .top = lf.top,
        .max_def = lf.max_def,
        .max_rep = lf.max_rep,
        .path = try a.dupe([]const u8, lf.path),
    });

    if (meta.column_orders) |co| {
        try t.expectEqual(leaves.items.len, co.items.len);
        for (leaves.items, co.items) |lf, ord| {
            try t.expect(ord != 0);
            if (is_zpq and !lf.element.boundOrder().hasOrder()) try t.expectEqual(schema.COLUMN_ORDER_TYPE_DEFINED, ord);
        }
    }

    for (meta.row_groups.items) |*rg| {
        const nrows: usize = @intCast(rg.num_rows);
        for (rg.columns.items, 0..) |ch, j| {
            const cm = ch.meta_data orelse continue;
            const elem = leaves.items[j].element.*;
            const ord = elem.boundOrder();
            const levels = meta.storedLevels(cm.leaf).?;

            // Paired page indexes.
            if (ch.column_index_offset != null) {
                try t.expect(ch.offset_index_offset != null);
                try t.expect(ch.column_index_length != null and ch.column_index_length.? > 0);
                try t.expect(ch.offset_index_length != null and ch.offset_index_length.? > 0);
            }

            const chunk_has_bounds = if (cm.statistics) |cs|
                cs.min_value != null or cs.max_value != null or cs.min != null or cs.max != null
            else
                false;

            // Dictionary RLE bit width >= 1 for every data page with present values, and page-header statistics invariants.
            const range = fastpath_mod.chunkRange(&cm, bytes.len) orelse return error.InvalidColumnOffsets;
            const chunk_bytes = bytes[range.start..][0..range.len];
            {
                var pos: usize = 0;
                while (pos < chunk_bytes.len) {
                    var pr = thrift.Reader.init(chunk_bytes[pos..]);
                    const h = try schema.PageHeader.read(&pr);
                    const csz: usize = @intCast(h.compressed_page_size);
                    const usz: usize = @intCast(h.uncompressed_page_size);
                    const payload = chunk_bytes[pos + pr.pos ..][0..csz];
                    if (h.type == .DATA_PAGE or h.type == .DATA_PAGE_V2) {
                        const fields = try thrift_patch.fieldsOf(a, chunk_bytes[pos..][0..pr.pos]);
                        if (thrift_patch.find(fields, if (h.type == .DATA_PAGE) 5 else 8)) |dh| {
                            const inner = try thrift_patch.fieldsOf(a, dh.raw);
                            if (thrift_patch.find(inner, if (h.type == .DATA_PAGE) 5 else 8)) |raw| {
                                var sr = thrift.Reader.init(raw.raw);
                                const pg_st = try schema.Statistics.read(&sr);
                                if (!chunk_has_bounds and (!is_zpq or !ord.hasOrder() or !statistics.boundsReadable(rg, j, &meta))) {
                                    try t.expect(pg_st.min_value == null and pg_st.max_value == null and pg_st.min == null and pg_st.max == null);
                                }
                                if (is_zpq and !ord.hasOrder()) {
                                    try t.expect(pg_st.min_value == null and pg_st.max_value == null and pg_st.min == null and pg_st.max == null);
                                }
                                if (is_zpq and !elem.deprecatedOrderIsTypeOrder()) {
                                    if (pg_st.min) |mn| try t.expect(pg_st.min_value != null and std.mem.eql(u8, mn, pg_st.min_value.?));
                                    if (pg_st.max) |mx| try t.expect(pg_st.max_value != null and std.mem.eql(u8, mx, pg_st.max_value.?));
                                }
                                if (statistics.boundsReadable(rg, j, &meta)) {
                                    if (pg_st.min_value) |lo| if (pg_st.max_value) |hi| {
                                        try t.expect(page_index.compare(&elem, lo, hi).? != .gt);
                                    };
                                }
                            }
                        }
                        const enc = if (h.data_page_header) |d| d.encoding else h.data_page_header_v2.?.encoding;
                        if (enc == .RLE_DICTIONARY or enc == .PLAIN_DICTIONARY) {
                            const rle = @import("../core/parquet/encoding/hybrid_rle.zig");
                            const enc_mod = @import("../core/writer/encoder.zig");
                            var present: usize = 0;
                            const values = if (h.data_page_header) |dh| blk: {
                                const plain = try compression.decompress(a, payload, cm.codec, usz);
                                present = @intCast(dh.num_values);
                                var off: usize = 0;
                                if (levels.max_def > 0) {
                                    const ll = std.mem.readInt(u32, plain[0..4], .little);
                                    var d = rle.HybridRleDecoder.init(plain[4..][0..ll], enc_mod.bitWidthFor(@intCast(levels.max_def)));
                                    present = try d.countPresentLevels(@intCast(levels.max_def), present);
                                    off = 4 + ll;
                                }
                                break :blk plain[off..];
                            } else blk: {
                                const dh = h.data_page_header_v2.?;
                                const ll: usize = @intCast(dh.definition_levels_byte_length);
                                present = @intCast(dh.num_values - dh.num_nulls);
                                if (present == 0) break :blk &[_]u8{};
                                break :blk if (dh.is_compressed) try compression.decompress(a, payload[ll..], cm.codec, usz - ll) else payload[ll..];
                            };
                            if (present > 0 and values.len > 0) {
                                try t.expect(values[0] >= 1);
                            }
                        }
                    }
                    pos += pr.pos + csz;
                }
            }

            // Decode actual values as raw PLAIN bytes + present mask.
            const raw_vals = try a.alloc([]const u8, nrows);
            const is_present = try a.alloc(bool, nrows);
            @memset(is_present, true);
            const Check = struct {
                fn decode(comptime T: type, aa: std.mem.Allocator, cb: []const u8, codec: schema.CompressionCodec, lv: schema.Levels, n: usize, width: usize, out_raw: [][]const u8, out_pres: []bool) !void {
                    var rdr = column_mod.ColumnChunkReader(T).init(cb, codec, lv, aa);
                    if (T == []const u8 and width > 0) rdr.type_length = width;
                    const got = try rdr.readAll(n);
                    for (0..n) |i| {
                        if (got.def_levels) |defs| {
                            if (defs[i] < lv.max_def) {
                                out_pres[i] = false;
                                out_raw[i] = &.{};
                                continue;
                            }
                        }
                        out_pres[i] = true;
                        out_raw[i] = if (T == []const u8)
                            got.values[i]
                        else if (T == bool)
                            if (got.values[i]) "\x01" else "\x00"
                        else blk: {
                            const b = try aa.alloc(u8, @sizeOf(T));
                            const U = @Int(.unsigned, @bitSizeOf(T));
                            std.mem.writeInt(U, b[0..@sizeOf(T)], @bitCast(got.values[i]), .little);
                            break :blk b;
                        };
                    }
                }
            };
            switch (cm.type) {
                .BOOLEAN => try Check.decode(bool, a, chunk_bytes, cm.codec, levels, nrows, 0, raw_vals, is_present),
                .INT32 => try Check.decode(i32, a, chunk_bytes, cm.codec, levels, nrows, 0, raw_vals, is_present),
                .INT64 => try Check.decode(i64, a, chunk_bytes, cm.codec, levels, nrows, 0, raw_vals, is_present),
                .FLOAT => try Check.decode(f32, a, chunk_bytes, cm.codec, levels, nrows, 0, raw_vals, is_present),
                .DOUBLE => try Check.decode(f64, a, chunk_bytes, cm.codec, levels, nrows, 0, raw_vals, is_present),
                .BYTE_ARRAY => try Check.decode([]const u8, a, chunk_bytes, cm.codec, levels, nrows, 0, raw_vals, is_present),
                .FIXED_LEN_BYTE_ARRAY => try Check.decode([]const u8, a, chunk_bytes, cm.codec, levels, nrows, @intCast(elem.type_length.?), raw_vals, is_present),
                .INT96 => try Check.decode([]const u8, a, chunk_bytes, cm.codec, levels, nrows, 12, raw_vals, is_present),
            }

            const isNan = struct {
                fn go(o: schema.SchemaElement.BoundOrder, raw: []const u8) bool {
                    return switch (o) {
                        .f16 => std.math.isNan(@as(f16, @bitCast(std.mem.readInt(u16, raw[0..2], .little)))),
                        .f32 => std.math.isNan(@as(f32, @bitCast(std.mem.readInt(u32, raw[0..4], .little)))),
                        .f64 => std.math.isNan(@as(f64, @bitCast(std.mem.readInt(u64, raw[0..8], .little)))),
                        else => false,
                    };
                }
            }.go;

            var total_nulls: i64 = 0;
            var total_nans: i64 = 0;
            for (0..nrows) |i| {
                if (!is_present[i]) total_nulls += 1 else if (isNan(ord, raw_vals[i])) total_nans += 1;
            }

            // Statistics invariants.
            if (cm.statistics) |st| {
                if (is_zpq) {
                    if (st.min) |mn| try t.expect(st.min_value != null and std.mem.eql(u8, mn, st.min_value.?));
                    if (st.max) |mx| try t.expect(st.max_value != null and std.mem.eql(u8, mx, st.max_value.?));
                    if (!ord.hasOrder()) {
                        try t.expect(st.min == null and st.max == null and st.min_value == null and st.max_value == null);
                        try t.expect(ch.column_index_offset == null);
                    }
                }
                if (st.null_count) |nc| try t.expectEqual(total_nulls, nc);
                if (ord.isFloat()) {
                    if (st.nan_count) |nc| try t.expectEqual(total_nans, nc);
                }
                if (statistics.boundsReadable(rg, j, &meta)) {
                    if (st.min_value) |lo| for (0..nrows) |i| {
                        if (!is_present[i] or isNan(ord, raw_vals[i])) continue;
                        try t.expect(page_index.compare(&elem, lo, raw_vals[i]).? != .gt);
                    };
                    if (st.max_value) |hi| for (0..nrows) |i| {
                        if (!is_present[i] or isNan(ord, raw_vals[i])) continue;
                        try t.expect(page_index.compare(&elem, hi, raw_vals[i]).? != .lt);
                    };
                }
            } else if (is_zpq and !ord.hasOrder()) {
                try t.expect(ch.column_index_offset == null);
            }

            // ColumnIndex + OffsetIndex invariants.
            if (ch.column_index_offset) |cio| {
                const cil: usize = @intCast(ch.column_index_length.?);
                const oio: usize = @intCast(ch.offset_index_offset.?);
                const oil: usize = @intCast(ch.offset_index_length.?);
                var cr = thrift.Reader.init(bytes[@intCast(cio)..][0..cil]);
                var ci = try schema.ColumnIndex.read(a, &cr);
                defer ci.null_pages.deinit(a);
                defer ci.min_values.deinit(a);
                defer ci.max_values.deinit(a);
                var ordr = thrift.Reader.init(bytes[oio..][0..oil]);
                var oi = try schema.OffsetIndex.read(a, &ordr);
                defer oi.page_locations.deinit(a);

                const np = oi.page_locations.items.len;
                try t.expectEqual(np, ci.null_pages.items.len);
                try t.expectEqual(np, ci.min_values.items.len);
                try t.expectEqual(np, ci.max_values.items.len);
                var prev_p: ?usize = null;
                var asc = true;
                var desc = true;
                for (0..np) |p| {
                    const r0: usize = @intCast(oi.page_locations.items[p].first_row_index);
                    const r1: usize = if (p + 1 < np) @intCast(oi.page_locations.items[p + 1].first_row_index) else nrows;
                    var p_nulls: i64 = 0;
                    var p_nans: i64 = 0;
                    for (r0..r1) |i| {
                        if (!is_present[i]) p_nulls += 1 else if (isNan(ord, raw_vals[i])) p_nans += 1;
                    }
                    if (ci.null_counts) |nc| try t.expectEqual(p_nulls, nc.items[p]);
                    if (ord.isFloat()) if (ci.nan_counts) |nc| try t.expectEqual(p_nans, nc.items[p]);
                    if (ci.null_pages.items[p]) {
                        try t.expectEqual(@as(i64, @intCast(r1 - r0)), p_nulls);
                        continue;
                    }
                    if (statistics.boundsReadable(rg, j, &meta)) {
                        const lo = ci.min_values.items[p];
                        const hi = ci.max_values.items[p];
                        try t.expect(page_index.compare(&elem, lo, hi).? != .gt);
                        for (r0..r1) |i| {
                            if (!is_present[i] or isNan(ord, raw_vals[i])) continue;
                            try t.expect(page_index.compare(&elem, lo, raw_vals[i]).? != .gt);
                            try t.expect(page_index.compare(&elem, hi, raw_vals[i]).? != .lt);
                        }
                        if (prev_p) |pp| {
                            const clo = page_index.compare(&elem, ci.min_values.items[pp], lo).?;
                            const chi = page_index.compare(&elem, ci.max_values.items[pp], hi).?;
                            if (clo == .gt or chi == .gt) asc = false;
                            if (clo == .lt or chi == .lt) desc = false;
                        }
                        prev_p = p;
                    }
                }
                if (statistics.boundsReadable(rg, j, &meta)) {
                    if (ci.boundary_order == .ASCENDING) try t.expect(asc);
                    if (ci.boundary_order == .DESCENDING) try t.expect(desc);
                }
            }

            // Bloom filter containment.
            if (cm.bloom_filter_offset) |bfo| {
                const start: usize = @intCast(bfo);
                const slice = if (cm.bloom_filter_length) |bfl| bytes[start..][0..@intCast(bfl)] else bytes[start..];
                if (bloom.bitset(slice)) |bits| {
                    for (0..nrows) |i| {
                        if (!is_present[i]) continue;
                        try t.expect(bloom.mightContainScalar(bits, bloom.hashBytes(raw_vals[i])));
                    }
                }
            }
        }
    }
}

fn expectUpdateRows(a: std.mem.Allocator, source: []const u8, output: []const u8, where: []const u8, mark: []const u8, saved: ?[]const u8) !void {
    const t = std.testing;
    const update = @import("update.zig");
    errdefer std.debug.print("WHERE {s}\n", .{where});
    const select = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE {s} ORDER BY id", .{ source, where });
    const expected = try runJsonl(a, select, 1);
    if (saved) |rows| try t.expectEqualStrings(rows, expected);
    var problem: update.Problem = .{};
    const result = try update.testRun(t.allocator, futex_io, .{
        .target = source,
        .where = where,
        .set = mark,
        .output = output,
    }, &problem);
    try t.expectEqual(std.mem.countScalar(u8, expected, '\n'), result.rows_matched);
    try t.expectEqual(result.rows_matched, result.values_changed);
    const written = if (result.unchanged) source else output;
    const check = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE {s} ORDER BY id", .{ written, mark });
    try t.expectEqualStrings(expected, try runJsonl(a, check, 1));
}

test "UPDATE changes exactly the rows that SELECT finds for each column type" {
    const t = std.testing;
    const update = @import("update.zig");
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const ints: C.Column = .{ .data = .{ .int = &.{ 1, 2, 3, 4 } } };
    const wide: C.Column = .{ .data = .{ .wide = &.{ 1, 2, 3, 4 } } };
    const floats: C.Column = .{ .data = .{ .double = &.{ 1.25, 2, 3, 4 } } };
    const bytes: C.Column = .{ .data = .{ .bytes = &.{ "\x03\xfc", "ab", "01", "" } } };
    const cases = [_]struct { []const u8, C.Meaning, C.Column, []const u8 }{
        .{ "bin", C.Meaning.bytes, bytes, "CAST(bin AS VARCHAR) < 'K'" },
        .{ "fixed", .{ .binary = .{ .fixed_len = 2 } }, bytes, "CAST(fixed AS VARCHAR) < 'K'" },
        .{ "txt", .text, .{ .data = .{ .bytes = &.{ "ABC", "ab", "01", "" } } }, "CAST(txt AS VARCHAR) < 'K'" },
        .{ "bson", .{ .binary = .{ .always_base64 = true } }, bytes, "bson IS NULL" },
        .{ "js", .json, .{ .data = .{ .bytes = &.{ "1", "2", "3", "" } } }, "js IS NOT NULL" },
        .{ "uid", .uuid, .{ .data = .{ .bytes = &.{ "aaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbb", "cccccccccccccccc", "" } } }, "uid IS NULL" },
        .{ "iv", .interval, .{ .data = .{ .bytes = &.{ "000000000000", "111111111111", "222222222222", "" } } }, "iv IS NULL" },
        .{ "flag", .boolean, .{ .data = .{ .boolean = &.{ true, false, true, false } } }, "flag = true" },
        .{ "i8", C.Meaning.int8, ints, "i8 = 1" },
        .{ "i16", C.Meaning.int16, ints, "i16 != 1" },
        .{ "i32", C.Meaning.int32, ints, "i32 IN (1, 3)" },
        .{ "i64", C.Meaning.int64, ints, "i64 >= 2" },
        .{ "u8", C.Meaning.uint8, ints, "u8 < 2" },
        .{ "u16", C.Meaning.uint16, ints, "u16 <= 2" },
        .{ "u32", C.Meaning.uint32, ints, "u32 > 2" },
        .{ "u64", C.Meaning.uint64, wide, "u64 = 2" },
        .{ "f16", C.Meaning.float16, floats, "f16 > 1.5" },
        .{ "f32", C.Meaning.float32, floats, "f32 = 1.25" },
        .{ "f64", C.Meaning.float64, floats, "f64 < 2.5" },
        .{ "d9", .{ .decimal = .{ .precision = 9, .scale = 2 } }, ints, "d9 >= 0.02" },
        .{ "d18", .{ .decimal = .{ .precision = 18, .scale = 2 } }, ints, "d18 = 0.02" },
        .{ "d38", .{ .decimal = .{ .precision = 38, .scale = 2 } }, wide, "d38 < 0.03" },
        .{ "day_col", .date, ints, "day_col >= DATE '1970-01-03'" },
        .{ "clock_col", .{ .time = .{ .unit = .micros } }, ints, "clock_col IS NOT NULL" },
        .{ "ts", .{ .timestamp = .{ .unit = .micros } }, ints, "ts IS NULL" },
        .{ "absent", .null_only, .{ .data = .{ .boolean = &.{ false, false, false, false } } }, "absent IS NULL" },
    };
    var fields: [cases.len + 3]C.Field = undefined;
    var columns: [fields.len]C.Column = undefined;
    fields[0] = .{ .name = "id", .meaning = C.Meaning.int64 };
    columns[0] = ints;
    fields[1] = .{ .name = "marker", .meaning = C.Meaning.int64 };
    columns[1] = .{ .data = .{ .int = &.{ 0, 0, 0, 0 } } };
    // Some writers store text without a STRING annotation. Pin the 0.6.4 answers too.
    fields[2] = .{ .name = "raw", .meaning = C.Meaning.bytes };
    columns[2] = .{ .data = .{ .bytes = &.{ "abc", "x", "B", "z" } } };
    for (cases, fields[3..], columns[3..]) |case, *field, *col| {
        field.* = .{ .name = case[0], .meaning = case[1], .nullable = true };
        col.* = case[2];
        col.valid = if (case[1] == .null_only) &.{0} else &.{0b0111};
    }
    try writeParquetFile(a, tmp.dir, "source.parquet", &fields, .{ .len = 4, .columns = &columns });
    const source = try tmp.dir.realPathFileAlloc(futex_io, "source.parquet", a);
    const output = try std.fmt.allocPrint(a, "{s}.out.parquet", .{source});
    const more = [_][]const u8{
        "CAST(bin AS VARCHAR) = '\\x03\\xFC'",
        "length(CAST(bin AS VARCHAR)) = 8",
        "CAST(coalesce(bin, 'a') AS VARCHAR) < 'K'",
        "bin::VARCHAR LIKE '%x03%'",
        "bin = 'ab'",
        "bin IN ('ab', '01')",
        "bin LIKE 'a%'",
        "fixed = 'ab'",
        "txt LIKE 'a%'",
    };
    const quoted = [_]struct { where: []const u8, rows: []const u8 }{
        .{ .where = "raw = 'abc'", .rows = "{\"id\":1}\n" },
        .{ .where = "raw < 'K'", .rows = "{\"id\":3}\n" },
        .{ .where = "raw IN ('abc', 'x')", .rows = "{\"id\":1}\n{\"id\":2}\n" },
        .{ .where = "raw LIKE 'a%'", .rows = "{\"id\":1}\n" },
    };
    const mark = "marker = 1";
    for (cases) |case| try expectUpdateRows(a, source, output, case[3], mark, null);
    for (more) |where| try expectUpdateRows(a, source, output, where, mark, null);
    for (quoted) |case| try expectUpdateRows(a, source, output, case.where, mark, case.rows);

    // The writer emits TIMESTAMP as INT64. Use a file from another writer for INT96.
    try std.Io.Dir.cwd().copyFile("ci/fixtures/parquet/decimal_int96_page_index.parquet", tmp.dir, "ts.parquet", futex_io, .{});
    const temporal = try tmp.dir.realPathFileAlloc(futex_io, "ts.parquet", a);
    try expectUpdateRows(a, temporal, output, "tso IS NULL", "d9 = 12345.67", null);
    for ([_][]const u8{ "st.a = 3", "a = 3", "\"st\".\"a\" = 3", "\"st.a\" = 3", "\"a\" = 3" }) |where| {
        errdefer std.debug.print("WHERE {s}\n", .{where});
        const nested = "ci/fixtures/parquet/struct_fields.parquet";
        var problem: update.Problem = .{};
        _ = try update.testRun(t.allocator, futex_io, .{ .target = nested, .where = where, .set = "id = 1000", .output = output }, &problem);
        const changed = try std.fmt.allocPrint(a, "SELECT st.a AS v FROM '{s}' WHERE id = 1000", .{output});
        try t.expectEqualStrings("{\"v\":3}\n", try runJsonl(a, changed, 1));
    }

    for ([_][]const u8{
        "bin = 1",
        "bin < 5",
        "bin IN (1, 2)",
        "CAST(bin AS BIGINT) = 1",
        "CAST(bin AS DOUBLE) = 1.0",
        "TRY_CAST(bin AS BIGINT) IS NULL",
        "TRY_CAST(bin AS DOUBLE) < 5",
        "decode(bin) < 'K'",
    }) |where| {
        errdefer std.debug.print("WHERE {s}\n", .{where});
        const select = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE {s}", .{ source, where });
        const refusal = if (runJsonl(a, select, 1)) |_| return error.TestExpectedError else |err| err;
        var problem: update.Problem = .{};
        try t.expectError(refusal, update.testRun(t.allocator, futex_io, .{
            .target = source,
            .where = where,
            .set = "marker = 1",
            .output = output,
        }, &problem));
    }
}

test "UPDATE leaves the file as it was if a SELECT from it reads another column by that name" {
    const t = std.testing;
    const update = @import("update.zig");
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Its `id` tells which column was 1. The file is called like its struct.
    try std.Io.Dir.cwd().copyFile("ci/fixtures/parquet/clashing_names.parquet", tmp.dir, "a.parquet", futex_io, .{});
    const file = try tmp.dir.realPathFileAlloc(futex_io, "a.parquet", a);
    const output = try std.fmt.allocPrint(a, "{s}.out.parquet", .{file});
    const before = try tmp.dir.readFileAlloc(futex_io, "a.parquet", a, .unlimited);
    const none = [2][]const u8{ "", "" };
    for ([_]struct { []const u8, anyerror, [2][]const u8, [2][]const u8 }{
        .{ "a.v", error.AmbiguousColumn, .{ "\"v\"", "\"a.v\"" }, .{ "{\"id\":1}\n", "{\"id\":7}\n" } },
        .{ "\"a\".\"v\"", error.AmbiguousColumn, .{ "\"v\"", "\"a.v\"" }, .{ "{\"id\":1}\n", "{\"id\":7}\n" } },
        .{ "a.u", error.AmbiguousColumn, .{ "\"u\"", "\"a.u\"" }, .{ "{\"id\":2}\n", "{\"id\":3}\n" } },
        .{ "a.y", error.AmbiguousColumn, .{ "\"a\".\"y\"", "\"a.y\"" }, .{ "{\"id\":9}\n", "{\"id\":4}\n" } },
        // UPDATE has no other name for this field.
        .{ "\"a\".\"u\"", error.AmbiguousColumn, none, none },
        .{ "a.w", error.NestedColumnSelected, none, none },
    }) |case| {
        const name, const refusal, const others, const rows = case;
        errdefer std.debug.print("{s}\n", .{name});
        const sql = try std.fmt.allocPrint(a, "UPDATE '{s}' SET mark = 1 WHERE mark = 0 AND {s} = 1", .{ file, name });
        var diag: @import("../core/diag.zig").Diag = .{};
        var problem: update.Problem = .{};
        var stmt: update.Statement = undefined;
        try t.expect(try stmt.init(t.allocator, sql, .{}));
        defer stmt.deinit();
        stmt.programs.diag = &diag;
        try t.expectError(refusal, update.run(&stmt, futex_io, .{}, &problem));
        try t.expectEqualSlices(u8, before, try tmp.dir.readFileAlloc(futex_io, "a.parquet", a, .unlimited));
        if (others[0].len == 0) {
            const told = diag.detail == .refused and std.mem.indexOf(u8, diag.detail.refused.get(), "can't tell the columns") != null;
            try t.expectEqual(refusal == error.AmbiguousColumn, told);
            continue;
        }
        try t.expectEqualStrings(name, diag.column.get());
        try t.expectEqualStrings(others[0], diag.detail.ambiguous_column.one.get());
        try t.expectEqualStrings(others[1], diag.detail.ambiguous_column.other.get());
        for (others, rows) |other, row|
            try expectUpdateRows(a, file, output, try std.fmt.allocPrint(a, "{s} = 1", .{other}), "mark = 1", row);
    }
    for ([_][2][]const u8{ .{ "\"a.w\"", "{\"id\":5}\n" }, .{ "a.w.x", "{\"id\":6}\n" }, .{ "\"a\".\"w\".\"x\"", "{\"id\":10}\n" } }) |case|
        try expectUpdateRows(a, file, output, try std.fmt.allocPrint(a, "{s} = 1", .{case[0]}), "mark = 1", case[1]);
    // An unknown column in WHERE names the column, as SELECT does.
    {
        const sql = try std.fmt.allocPrint(a, "UPDATE '{s}' SET mark = 1 WHERE zz = 2", .{file});
        var diag: @import("../core/diag.zig").Diag = .{};
        var problem: update.Problem = .{};
        var stmt: update.Statement = undefined;
        try t.expect(try stmt.init(t.allocator, sql, .{}));
        defer stmt.deinit();
        stmt.programs.diag = &diag;
        try t.expectError(error.UnknownColumn, update.run(&stmt, futex_io, .{}, &problem));
        try t.expectEqualStrings("zz", diag.column.get());
    }
}

test "engine: written claims match decoded values across encoded, copied, coalesced, recompressed, and updated paths" {
    const t = std.testing;
    const thrift = @import("../core/thrift.zig");
    const encoder = @import("../core/writer/encoder.zig");
    const page_index = @import("../core/writer/page_index.zig");
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const runWithCodec = struct {
        fn go(aa: std.mem.Allocator, sql: []const u8, copies: bool, codec: ?schema.CompressionCodec) ![]u8 {
            var q: Query = undefined;
            try q.init(aa, sql, .{ .workers = 1, .all_workers = true, .copies = copies }, null, null);
            defer q.deinit();
            const ps = try parquet_out.ParquetSink.init(aa, q.schema(), q.parquetLayout());
            defer ps.deinit();
            ps.options.codec = codec;
            _ = try q.run(aa, ps.sink());
            return try aa.dupe(u8, ps.committed);
        }
    }.go;

    const writeRaw = struct {
        fn go(
            aa: std.mem.Allocator,
            dir: std.Io.Dir,
            name: []const u8,
            elems: []const schema.SchemaElement,
            col_chunks: []const schema.ColumnChunk,
            col_bytes: []const []const u8,
            num_rows: i64,
            created_by: ?[]const u8,
            orders: ?[]const i16,
            write_ci: bool,
            ci_pages: []const encoder.PageInfo,
            write_oi: bool,
            ci_col: usize,
        ) ![]u8 {
            var buf: std.ArrayList(u8) = .empty;
            try buf.appendSlice(aa, "PAR1");
            var cols: std.ArrayList(schema.ColumnChunk) = .empty;
            var total_uncomp: i64 = 0;
            for (col_chunks, col_bytes, 0..) |cc, cb, idx| {
                var c = cc;
                const off: i64 = @intCast(buf.items.len);
                try buf.appendSlice(aa, cb);
                c.file_offset = off;
                var cm = c.meta_data.?;
                if (cm.dictionary_page_offset) |*doff| doff.* += off;
                cm.data_page_offset += off;
                total_uncomp += cm.total_uncompressed_size;
                c.meta_data = cm;
                try cols.append(aa, c);
                if (idx == ci_col and write_ci) {
                    const ci = (try page_index.columnIndex(aa, ci_pages, &elems[idx + 1])).?;
                    var cw = thrift.Writer.init(aa);
                    try ci.write(&cw);
                    cols.items[idx].column_index_offset = @intCast(buf.items.len);
                    cols.items[idx].column_index_length = @intCast(cw.bytes().len);
                    try buf.appendSlice(aa, cw.bytes());
                }
                if (idx == ci_col and write_oi) {
                    const oi = try page_index.offsetIndex(aa, ci_pages, @intCast(off));
                    var ow = thrift.Writer.init(aa);
                    try oi.write(&ow);
                    cols.items[idx].offset_index_offset = @intCast(buf.items.len);
                    cols.items[idx].offset_index_length = @intCast(ow.bytes().len);
                    try buf.appendSlice(aa, ow.bytes());
                }
            }
            var rgs: std.ArrayList(schema.RowGroup) = .empty;
            try rgs.append(aa, .{ .columns = cols, .total_byte_size = total_uncomp, .num_rows = num_rows });
            var el_list: std.ArrayList(schema.SchemaElement) = .empty;
            try el_list.appendSlice(aa, elems);
            var co_list: ?std.ArrayList(i16) = null;
            if (orders) |o| {
                var l: std.ArrayList(i16) = .empty;
                try l.appendSlice(aa, o);
                co_list = l;
            }
            const fmd: schema.FileMetaData = .{
                .version = 1,
                .schema = el_list,
                .num_rows = num_rows,
                .created_by = created_by,
                .row_groups = rgs,
                .column_orders = co_list,
            };
            var fw = thrift.Writer.init(aa);
            try fmd.write(&fw);
            try buf.appendSlice(aa, fw.bytes());
            var len_le: [4]u8 = undefined;
            std.mem.writeInt(u32, &len_le, @intCast(fw.bytes().len), .little);
            try buf.appendSlice(aa, &len_le);
            try buf.appendSlice(aa, "PAR1");
            try dir.writeFile(futex_io, .{ .sub_path = name, .data = buf.items });
            return try dir.realPathFileAlloc(futex_io, name, aa);
        }
    }.go;

    const root1: schema.SchemaElement = .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 1, .scale = null, .precision = null, .field_id = null };
    const root2: schema.SchemaElement = .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 2, .scale = null, .precision = null, .field_id = null };

    // 1. Encoded path: mixed copy+re-encode FLOAT16, non-copy INTERVAL, GEOMETRY, BSON, and DOUBLE with -0.0/NaN.
    try tmp.dir.createDirPath(futex_io, "enc_f16");
    var f16_dir = try tmp.dir.openDir(futex_io, "enc_f16", .{});
    defer f16_dir.close(futex_io);
    const f16_elem: schema.SchemaElement = .{ .type = .FIXED_LEN_BYTE_ARRAY, .type_length = 2, .repetition_type = .OPTIONAL, .name = "h", .num_children = null, .scale = null, .precision = null, .field_id = null, .logical_type = .{ .FLOAT16 = .{} } };
    const f16Raw = struct {
        fn go(aa: std.mem.Allocator, v: f16) ![]const u8 {
            const b = try aa.alloc(u8, 2);
            std.mem.writeInt(u16, b[0..2], @bitCast(v), .little);
            return b;
        }
    }.go;
    {
        const e0_id: schema.SchemaElement = .{ .type = .INT32, .type_length = null, .repetition_type = .OPTIONAL, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null };
        const e1_id: schema.SchemaElement = .{ .type = .INT64, .type_length = null, .repetition_type = .OPTIONAL, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null };
        const id0 = try encoder.encodeColumn(a, .{ .values = .{ .i32 = .{ .values = &.{ 0, 1, 2, 3, 4 } } }, .schema_elem = &e0_id, .path_in_schema = &.{"id"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
        const h0 = try encoder.encodeColumn(a, .{ .values = .{ .string = .{ .values = &.{ try f16Raw(a, 1.0009765625), try f16Raw(a, 2.0), try f16Raw(a, 4.00390625), try f16Raw(a, -0.0), try f16Raw(a, std.math.nan(f16)) } } }, .schema_elem = &f16_elem, .path_in_schema = &.{"h"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
        _ = try writeRaw(a, f16_dir, "0.parquet", &.{ root2, e0_id, f16_elem }, &.{ .{ .file_path = null, .file_offset = 0, .meta_data = id0.meta }, .{ .file_path = null, .file_offset = 0, .meta_data = h0.meta } }, &.{ id0.bytes, h0.bytes }, 5, "zpq test", &.{ 1, 1 }, false, &.{}, false, 0);
        const id1 = try encoder.encodeColumn(a, .{ .values = .{ .i64 = .{ .values = &.{ 5, 6 } } }, .schema_elem = &e1_id, .path_in_schema = &.{"id"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
        const h1 = try encoder.encodeColumn(a, .{ .values = .{ .string = .{ .values = &.{ try f16Raw(a, -3.5), try f16Raw(a, 0.0) } } }, .schema_elem = &f16_elem, .path_in_schema = &.{"h"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
        _ = try writeRaw(a, f16_dir, "1.parquet", &.{ root2, e1_id, f16_elem }, &.{ .{ .file_path = null, .file_offset = 0, .meta_data = id1.meta }, .{ .file_path = null, .file_offset = 0, .meta_data = h1.meta } }, &.{ id1.bytes, h1.bytes }, 2, "zpq test", &.{ 1, 1 }, false, &.{}, false, 0);
    }
    const f16_abs = try tmp.dir.realPathFileAlloc(futex_io, "enc_f16", a);
    try verifyWrittenClaims(a, try runWithCodec(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}/*.parquet'", .{f16_abs}), true, null));
    for ([_][]const u8{
        "SELECT v FROM 'ci/fixtures/parquet/format_interval.parquet'",
        "SELECT v FROM 'ci/fixtures/parquet/format_geometry.parquet'",
        "SELECT v FROM 'ci/fixtures/parquet/format_bson.parquet'",
    }) |sql| {
        try verifyWrittenClaims(a, try runWithCodec(a, sql, false, null));
    }

    // 2. Copied + 4. Recompressed paths (foreign column_orders=[99] & orphan ColumnIndex).
    const s_elem: schema.SchemaElement = .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "s", .num_children = null, .scale = null, .precision = null, .field_id = null, .logical_type = .{ .STRING = .{} }, .converted_type = .UTF8 };
    const i_elem: schema.SchemaElement = .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null };
    const se99 = try encoder.encodeColumn(a, .{ .values = .{ .string = .{ .values = &.{ "a", "B", "c" } } }, .schema_elem = &s_elem, .path_in_schema = &.{"s"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
    const ie99 = try encoder.encodeColumn(a, .{ .values = .{ .i64 = .{ .values = &.{ 1, 2, 3 } } }, .schema_elem = &i_elem, .path_in_schema = &.{"id"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
    var sm99 = se99.meta;
    sm99.statistics = .{ .min_value = "a", .max_value = "c", .null_count = 0 };
    const p_co99 = try writeRaw(a, tmp.dir, "c99.parquet", &.{ root2, s_elem, i_elem }, &.{ .{ .file_path = null, .file_offset = 0, .meta_data = sm99 }, .{ .file_path = null, .file_offset = 0, .meta_data = ie99.meta } }, &.{ se99.bytes, ie99.bytes }, 3, "custom", &.{ 99, 1 }, true, se99.pages, false, 0);
    try verifyWrittenClaims(a, try runWithCodec(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{p_co99}), true, null));
    try verifyWrittenClaims(a, try runWithCodec(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{p_co99}), true, .ZSTD));

    // 3. Coalesced path: deprecated signed STRING min/max + duplicate 1-entry dict [42, 42] + [42].
    try tmp.dir.createDirPath(futex_io, "coal_s");
    var cs_dir = try tmp.dir.openDir(futex_io, "coal_s", .{});
    defer cs_dir.close(futex_io);
    const csa = try encoder.encodeColumn(a, .{ .values = .{ .string = .{ .values = &.{ "a", "é" } } }, .schema_elem = &s_elem, .path_in_schema = &.{"s"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
    const csb = try encoder.encodeColumn(a, .{ .values = .{ .string = .{ .values = &.{ "b", "m" } } }, .schema_elem = &s_elem, .path_in_schema = &.{"s"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
    var cm_a = csa.meta;
    cm_a.statistics = .{ .min = "\xc3\xa9", .max = "a", .null_count = 0 };
    var cm_b = csb.meta;
    cm_b.statistics = .{ .min = "b", .max = "m", .null_count = 0 };
    _ = try writeRaw(a, cs_dir, "0.parquet", &.{ root1, s_elem }, &.{.{ .file_path = null, .file_offset = 0, .meta_data = cm_a }}, &.{csa.bytes}, 2, null, null, false, &.{}, false, 0);
    _ = try writeRaw(a, cs_dir, "1.parquet", &.{ root1, s_elem }, &.{.{ .file_path = null, .file_offset = 0, .meta_data = cm_b }}, &.{csb.bytes}, 2, null, null, false, &.{}, false, 0);
    const cs_abs = try tmp.dir.realPathFileAlloc(futex_io, "coal_s", a);
    try verifyWrittenClaims(a, try runWithCodec(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}/*.parquet'", .{cs_abs}), true, null));

    // 5. Updated path (only on POSIX where UPDATE locking works).
    if (comptime !@import("../test_skip.zig").lacks(.posix)) {
        const update = @import("update.zig");
        const local_fs = @import("../local_fs.zig");
        const s_opt: schema.SchemaElement = .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .OPTIONAL, .name = "s", .num_children = null, .scale = null, .precision = null, .field_id = null, .logical_type = .{ .STRING = .{} }, .converted_type = .UTF8 };
        const defs = [_]u32{ 1, 1 };
        const ue_s = try encoder.encodeColumn(a, .{ .values = .{ .string = .{ .values = &.{ "", "hello" }, .def_levels = &defs, .max_def = 1, .has_nulls = false } }, .schema_elem = &s_opt, .path_in_schema = &.{"s"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
        const ue_id = try encoder.encodeColumn(a, .{ .values = .{ .i64 = .{ .values = &.{ 1, 2 } } }, .schema_elem = &i_elem, .path_in_schema = &.{"id"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
        const u_in = try writeRaw(a, tmp.dir, "upd_in.parquet", &.{ root2, i_elem, s_opt }, &.{ .{ .file_path = null, .file_offset = 0, .meta_data = ue_id.meta }, .{ .file_path = null, .file_offset = 0, .meta_data = ue_s.meta } }, &.{ ue_id.bytes, ue_s.bytes }, 2, "zpq test", &.{ 1, 1 }, true, ue_s.pages, true, 1);
        const u_out = try std.fmt.allocPrint(a, "{s}.out.parquet", .{u_in});
        var max_utf8: [68]u8 = undefined;
        for (0..17) |k| @memcpy(max_utf8[k * 4 ..][0..4], "\xf4\x8f\xbf\xbf");
        const set_sql = try std.fmt.allocPrint(a, "s = '{s}'", .{max_utf8});
        var prob: update.Problem = .{};
        _ = try update.testRun(t.allocator, futex_io, .{
            .target = u_in,
            .output = u_out,
            .where = "id = 2",
            .set = set_sql,
        }, &prob);
        try verifyWrittenClaims(a, try local_fs.readFile(a, u_out));
    }
}

test "engine: scan_all drops carried claims, page headers strip unordered and deprecated bounds, and all four column_orders shapes succeed" {
    const t = std.testing;
    const thrift = @import("../core/thrift.zig");
    const thrift_patch = @import("../core/writer/thrift_patch.zig");
    const encoder = @import("../core/writer/encoder.zig");
    const page_index = @import("../core/writer/page_index.zig");
    const bloom = @import("../core/parquet/bloom.zig");
    const fastpath_mod = @import("../core/writer/fastpath.zig");
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    const RunOpts = struct {
        copies: bool = true,
        encodes: bool = false,
        scan_all: bool = false,
        codec: ?schema.CompressionCodec = null,
        version: schema.ParquetVersion = .v2,
        workers: usize = 1,
        bloom_fpp: []const ?f64 = &.{},
    };
    const runOpts = struct {
        fn go(aa: std.mem.Allocator, sql: []const u8, opts: RunOpts) ![]u8 {
            var q: Query = undefined;
            try q.init(aa, sql, .{
                .workers = opts.workers,
                .all_workers = true,
                .copies = opts.copies,
                .encodes = opts.encodes,
                .scan_all = opts.scan_all,
            }, null, null);
            defer q.deinit();
            const ps = try parquet_out.ParquetSink.init(aa, q.schema(), q.parquetLayout());
            defer ps.deinit();
            ps.options.codec = opts.codec;
            ps.options.parquet_version = opts.version;
            ps.options.bloom_fpp = opts.bloom_fpp;
            ps.options.strip_carried_claims = opts.scan_all;
            _ = try q.run(aa, ps.sink());
            return try aa.dupe(u8, ps.committed);
        }
    }.go;

    const expectNoCarriedClaims = struct {
        fn go(aa: std.mem.Allocator, bytes: []const u8, allow_bloom: bool) !void {
            var meta = try metadata.open(aa, bytes);
            defer meta.deinit(aa);
            if (meta.column_orders) |co| for (co.items) |ord| try t.expect(ord != 0);
            try t.expect(meta.created_by != null and std.mem.startsWith(u8, meta.created_by.?, "zpq version "));
            for (meta.row_groups.items) |*rg| {
                for (rg.columns.items) |ch| {
                    const cm = ch.meta_data orelse continue;
                    try t.expect(cm.statistics == null);
                    try t.expect(ch.column_index_offset == null);
                    try t.expect(ch.offset_index_offset == null);
                    if (!allow_bloom) try t.expect(cm.bloom_filter_offset == null);
                    const range = fastpath_mod.chunkRange(&cm, bytes.len) orelse return error.InvalidColumnOffsets;
                    const cb = bytes[range.start..][0..range.len];
                    var pos: usize = 0;
                    while (pos < cb.len) {
                        var pr = thrift.Reader.init(cb[pos..]);
                        const h = try schema.PageHeader.read(&pr);
                        const csz: usize = @intCast(h.compressed_page_size);
                        if (h.type == .DATA_PAGE or h.type == .DATA_PAGE_V2) {
                            const fields = try thrift_patch.fieldsOf(aa, cb[pos..][0..pr.pos]);
                            if (thrift_patch.find(fields, if (h.type == .DATA_PAGE) 5 else 8)) |dh| {
                                const inner = try thrift_patch.fieldsOf(aa, dh.raw);
                                try t.expect(thrift_patch.find(inner, if (h.type == .DATA_PAGE) 5 else 8) == null);
                            }
                        }
                        pos += pr.pos + csz;
                    }
                }
            }
        }
    }.go;

    const makePlainV1PageWithStats = struct {
        fn go(aa: std.mem.Allocator, body: []const u8, num_values: i32, st: schema.Statistics) ![]u8 {
            var hw = thrift.Writer.init(aa);
            hw.writeStructBegin();
            try hw.writeFieldI32(1, @backingInt(schema.PageType.DATA_PAGE));
            try hw.writeFieldI32(2, @intCast(body.len));
            try hw.writeFieldI32(3, @intCast(body.len));
            try hw.writeFieldBegin(.Struct, 5);
            hw.writeStructBegin();
            try hw.writeFieldI32(1, num_values);
            try hw.writeFieldI32(2, @backingInt(schema.Encoding.PLAIN));
            try hw.writeFieldI32(3, @backingInt(schema.Encoding.RLE));
            try hw.writeFieldI32(4, @backingInt(schema.Encoding.RLE));
            try hw.writeFieldBegin(.Struct, 5);
            try st.write(&hw);
            try hw.writeStructEnd();
            try hw.writeStructEnd();
            return try std.mem.concat(aa, u8, &.{ hw.bytes(), body });
        }
    }.go;

    const makeBaBody = struct {
        fn go(aa: std.mem.Allocator, vals: []const []const u8) ![]u8 {
            var body: std.ArrayList(u8) = .empty;
            for (vals) |v| {
                var lb: [4]u8 = undefined;
                std.mem.writeInt(u32, &lb, @intCast(v.len), .little);
                try body.appendSlice(aa, &lb);
                try body.appendSlice(aa, v);
            }
            return body.items;
        }
    }.go;

    const writeFile = struct {
        fn go(
            aa: std.mem.Allocator,
            dir: std.Io.Dir,
            name: []const u8,
            elems: []const schema.SchemaElement,
            rgs_in: []const struct {
                num_rows: i64,
                chunks: []const struct {
                    bytes: []const u8,
                    meta: schema.ColumnMetaData,
                    ci: ?[]const u8 = null,
                    oi: ?[]const u8 = null,
                    bf: ?[]const u8 = null,
                },
            },
            created_by: ?[]const u8,
            orders: ?[]const i16,
        ) ![]u8 {
            var buf: std.ArrayList(u8) = .empty;
            try buf.appendSlice(aa, "PAR1");
            var rgs: std.ArrayList(schema.RowGroup) = .empty;
            var total_rows: i64 = 0;
            for (rgs_in) |rg_spec| {
                var cols: std.ArrayList(schema.ColumnChunk) = .empty;
                var rg_uncomp: i64 = 0;
                for (rg_spec.chunks) |ch_spec| {
                    const off: i64 = @intCast(buf.items.len);
                    try buf.appendSlice(aa, ch_spec.bytes);
                    var cm = ch_spec.meta;
                    cm.data_page_offset += off;
                    if (cm.dictionary_page_offset) |*doff| doff.* += off;
                    rg_uncomp += cm.total_uncompressed_size;
                    var col: schema.ColumnChunk = .{ .file_path = null, .file_offset = off, .meta_data = cm };
                    if (ch_spec.ci) |ci_b| {
                        col.column_index_offset = @intCast(buf.items.len);
                        col.column_index_length = @intCast(ci_b.len);
                        try buf.appendSlice(aa, ci_b);
                    }
                    if (ch_spec.oi) |oi_b| {
                        col.offset_index_offset = @intCast(buf.items.len);
                        col.offset_index_length = @intCast(oi_b.len);
                        try buf.appendSlice(aa, oi_b);
                    }
                    if (ch_spec.bf) |bf_b| {
                        col.meta_data.?.bloom_filter_offset = @intCast(buf.items.len);
                        col.meta_data.?.bloom_filter_length = @intCast(bf_b.len);
                        try buf.appendSlice(aa, bf_b);
                    }
                    try cols.append(aa, col);
                }
                try rgs.append(aa, .{ .columns = cols, .total_byte_size = rg_uncomp, .num_rows = rg_spec.num_rows });
                total_rows += rg_spec.num_rows;
            }
            var el_list: std.ArrayList(schema.SchemaElement) = .empty;
            try el_list.appendSlice(aa, elems);
            var co_list: ?std.ArrayList(i16) = null;
            if (orders) |o| {
                var l: std.ArrayList(i16) = .empty;
                try l.appendSlice(aa, o);
                co_list = l;
            }
            const fmd: schema.FileMetaData = .{ .version = 1, .schema = el_list, .num_rows = total_rows, .created_by = created_by, .row_groups = rgs, .column_orders = co_list };
            var fw = thrift.Writer.init(aa);
            try fmd.write(&fw);
            try buf.appendSlice(aa, fw.bytes());
            var len_le: [4]u8 = undefined;
            std.mem.writeInt(u32, &len_le, @intCast(fw.bytes().len), .little);
            try buf.appendSlice(aa, &len_le);
            try buf.appendSlice(aa, "PAR1");
            try dir.writeFile(futex_io, .{ .sub_path = name, .data = buf.items });
            return try dir.realPathFileAlloc(futex_io, name, aa);
        }
    }.go;

    const root1: schema.SchemaElement = .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 1, .scale = null, .precision = null, .field_id = null };
    const root2: schema.SchemaElement = .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 2, .scale = null, .precision = null, .field_id = null };
    const s_elem: schema.SchemaElement = .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "s", .num_children = null, .scale = null, .precision = null, .field_id = null, .logical_type = .{ .STRING = .{} }, .converted_type = .UTF8 };
    const i_elem: schema.SchemaElement = .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null };
    const iv_elem: schema.SchemaElement = .{ .type = .FIXED_LEN_BYTE_ARRAY, .type_length = 12, .repetition_type = .REQUIRED, .name = "v", .num_children = null, .scale = null, .precision = null, .field_id = null, .logical_type = null, .converted_type = .INTERVAL };

    // 1. out2a-style damaged UTF8 file: deprecated signed min/max + page-header stats + CI/OI + Bloom.
    const utf8_body = try makeBaBody(a, &.{ "a", "\xc3\xa9" });
    const utf8_bad_st: schema.Statistics = .{ .min = "\xc3\xa9", .max = "a", .null_count = 0, .distinct_count = 2 };
    const utf8_page = try makePlainV1PageWithStats(a, utf8_body, 2, utf8_bad_st);
    var bf_b = try bloom.Builder.init(a, 2, 0.01);
    defer bf_b.deinit(a);
    bf_b.insert(bloom.hashBytes("a"));
    bf_b.insert(bloom.hashBytes("\xc3\xa9"));
    const bf_bytes = try bf_b.serialize(a);
    var s_path: schema.StringList = .empty;
    try s_path.append(a, "s");
    var plain_enc: schema.EncodingList = .empty;
    try plain_enc.append(a, .PLAIN);
    const utf8_meta: schema.ColumnMetaData = .{
        .type = .BYTE_ARRAY,
        .encodings = plain_enc,
        .path_in_schema = s_path,
        .codec = .UNCOMPRESSED,
        .num_values = 2,
        .total_uncompressed_size = @intCast(utf8_page.len),
        .total_compressed_size = @intCast(utf8_page.len),
        .data_page_offset = 0,
        .index_page_offset = null,
        .dictionary_page_offset = null,
        .statistics = utf8_bad_st,
    };
    const fake_pgs = [_]encoder.PageInfo{.{ .offset = 0, .size = @intCast(utf8_page.len), .first_row = 0, .rows = 2, .null_count = 0, .min = "a", .max = "\xc3\xa9" }};
    var ci_buf = thrift.Writer.init(a);
    try (try page_index.columnIndex(a, &fake_pgs, &s_elem)).?.write(&ci_buf);
    var oi_buf = thrift.Writer.init(a);
    try (try page_index.offsetIndex(a, &fake_pgs, 4)).write(&oi_buf);

    const out2a_path = try writeFile(a, tmp.dir, "out2a.parquet", &.{ root1, s_elem }, &.{.{
        .num_rows = 2,
        .chunks = &.{.{ .bytes = utf8_page, .meta = utf8_meta, .ci = ci_buf.bytes(), .oi = oi_buf.bytes(), .bf = bf_bytes }},
    }}, "parquet-cpp-arrow version 26.0.0", &.{1});

    // Without --scan-all, carried stats and Bloom remain.
    const out2a_keep = try runOpts(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{out2a_path}), .{});
    const keep_m = try metadata.open(a, out2a_keep);
    try t.expect(keep_m.row_groups.items[0].columns.items[0].meta_data.?.statistics != null);
    try t.expect(keep_m.row_groups.items[0].columns.items[0].meta_data.?.bloom_filter_offset != null);

    // With --scan-all: single copy, multi-RG coalesce (with and without explicit Bloom), and ZSTD recompress (1 & 2 workers).
    const out2a_strip = try runOpts(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{out2a_path}), .{ .scan_all = true });
    try expectNoCarriedClaims(a, out2a_strip, false);
    try verifyWrittenClaims(a, out2a_strip);
    try tmp.dir.writeFile(futex_io, .{ .sub_path = "out2a_strip.parquet", .data = out2a_strip });
    const out2a_strip_abs = try tmp.dir.realPathFileAlloc(futex_io, "out2a_strip.parquet", a);
    try t.expectEqualStrings("{\"s\":\"é\"}\n", try runJsonl(a, try std.fmt.allocPrint(a, "SELECT s FROM '{s}' WHERE s = 'é'", .{out2a_strip_abs}), 1));

    try tmp.dir.createDirPath(futex_io, "out2a_coal");
    var o2c_dir = try tmp.dir.openDir(futex_io, "out2a_coal", .{});
    defer o2c_dir.close(futex_io);
    _ = try writeFile(a, o2c_dir, "0.parquet", &.{ root1, s_elem }, &.{.{
        .num_rows = 2,
        .chunks = &.{.{ .bytes = utf8_page, .meta = utf8_meta, .ci = ci_buf.bytes(), .oi = oi_buf.bytes(), .bf = bf_bytes }},
    }}, "parquet-cpp-arrow version 26.0.0", &.{1});
    _ = try writeFile(a, o2c_dir, "1.parquet", &.{ root1, s_elem }, &.{.{
        .num_rows = 2,
        .chunks = &.{.{ .bytes = utf8_page, .meta = utf8_meta, .ci = ci_buf.bytes(), .oi = oi_buf.bytes(), .bf = bf_bytes }},
    }}, "parquet-cpp-arrow version 26.0.0", &.{1});
    const o2c_abs = try tmp.dir.realPathFileAlloc(futex_io, "out2a_coal", a);
    const out2a_coal = try runOpts(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}/*.parquet'", .{o2c_abs}), .{ .scan_all = true });
    try expectNoCarriedClaims(a, out2a_coal, false);
    const out2a_coal_bf = try runOpts(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}/*.parquet'", .{o2c_abs}), .{ .scan_all = true, .bloom_fpp = &.{0.01} });
    try expectNoCarriedClaims(a, out2a_coal_bf, true);
    try t.expect((try metadata.open(a, out2a_coal_bf)).row_groups.items[0].columns.items[0].meta_data.?.bloom_filter_offset != null);
    const out2a_copy_bf = try runOpts(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{out2a_path}), .{ .scan_all = true, .bloom_fpp = &.{0.01} });
    try expectNoCarriedClaims(a, out2a_copy_bf, true);
    try t.expect((try metadata.open(a, out2a_copy_bf)).row_groups.items[0].columns.items[0].meta_data.?.bloom_filter_offset != null);

    for ([_]usize{ 1, 2 }) |w| {
        const out2a_zstd = try runOpts(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{out2a_path}), .{ .scan_all = true, .codec = .ZSTD, .workers = w });
        try expectNoCarriedClaims(a, out2a_zstd, false);
        try verifyWrittenClaims(a, out2a_zstd);
        // Also without scan_all: recompressing foreign UTF8 strips unmirrored deprecated page-header stats.
        const out2a_recomp = try runOpts(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{out2a_path}), .{ .codec = .ZSTD, .workers = w });
        try verifyWrittenClaims(a, out2a_recomp);
    }

    // 2. out4a-style damaged file: poisoned max_value + ColumnIndex.
    const o4_body = try makeBaBody(a, &.{ "a", "hello" });
    const o4_bad_st: schema.Statistics = .{ .min_value = "a", .max_value = "b", .null_count = 0, .distinct_count = 2 };
    const o4_page = try makePlainV1PageWithStats(a, o4_body, 2, o4_bad_st);
    const o4_meta: schema.ColumnMetaData = .{
        .type = .BYTE_ARRAY,
        .encodings = plain_enc,
        .path_in_schema = s_path,
        .codec = .UNCOMPRESSED,
        .num_values = 2,
        .total_uncompressed_size = @intCast(o4_page.len),
        .total_compressed_size = @intCast(o4_page.len),
        .data_page_offset = 0,
        .index_page_offset = null,
        .dictionary_page_offset = null,
        .statistics = o4_bad_st,
    };
    const out4a_path = try writeFile(a, tmp.dir, "out4a.parquet", &.{ root1, s_elem }, &.{.{
        .num_rows = 2,
        .chunks = &.{.{ .bytes = o4_page, .meta = o4_meta, .ci = ci_buf.bytes(), .oi = oi_buf.bytes() }},
    }}, "zpq version 0.6.4", &.{1});
    const out4a_strip = try runOpts(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{out4a_path}), .{ .scan_all = true });
    try expectNoCarriedClaims(a, out4a_strip, false);
    try tmp.dir.writeFile(futex_io, .{ .sub_path = "out4a_strip.parquet", .data = out4a_strip });
    const out4a_strip_abs = try tmp.dir.realPathFileAlloc(futex_io, "out4a_strip.parquet", a);
    try t.expectEqualStrings("{\"s\":\"hello\"}\n", try runJsonl(a, try std.fmt.allocPrint(a, "SELECT s FROM '{s}' WHERE s > 'hello' OR s = 'hello'", .{out4a_strip_abs}), 1));

    // 3. Nested struct, FLOAT16, and INT96 with --scan-all drop carried claims and never emit column_orders 0.
    const nested_strip = try runOpts(a, "SELECT * FROM 'ci/fixtures/parquet/struct_fields.parquet'", .{ .scan_all = true });
    try expectNoCarriedClaims(a, nested_strip, false);
    const int96_strip = try runOpts(a, "SELECT * FROM 'ci/fixtures/parquet/mixed_int96.parquet'", .{ .scan_all = true });
    try expectNoCarriedClaims(a, int96_strip, false);
    try verifyWrittenClaims(a, int96_strip);

    const f16_elem: schema.SchemaElement = .{ .type = .FIXED_LEN_BYTE_ARRAY, .type_length = 2, .repetition_type = .REQUIRED, .name = "h", .num_children = null, .scale = null, .precision = null, .field_id = null, .logical_type = .{ .FLOAT16 = .{} } };
    const f16_enc = try encoder.encodeColumn(a, .{ .values = .{ .string = .{ .values = &.{ "\x00\x3c", "\x00\x40" } } }, .schema_elem = &f16_elem, .path_in_schema = &.{"h"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
    const f16_path = try writeFile(a, tmp.dir, "f16_sa.parquet", &.{ root1, f16_elem }, &.{.{
        .num_rows = 2,
        .chunks = &.{.{ .bytes = f16_enc.bytes, .meta = f16_enc.meta }},
    }}, "zpq test", &.{1});
    const f16_strip = try runOpts(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{f16_path}), .{ .scan_all = true });
    try expectNoCarriedClaims(a, f16_strip, false);
    try verifyWrittenClaims(a, f16_strip);

    // 4. INTERVAL with fake DataPageHeader.statistics: recompress strips page-header stats, and filtered output
    // copying RG 0 beside an encoded RG 1 drops ColumnIndex and never emits column_orders 0.
    const iv_vals: [24]u8 = @splat(0);
    const iv_bad_st: schema.Statistics = .{ .min_value = iv_vals[0..12], .max_value = iv_vals[12..24], .null_count = 0 };
    const iv_page = try makePlainV1PageWithStats(a, &iv_vals, 2, iv_bad_st);
    var iv_path_list: schema.StringList = .empty;
    try iv_path_list.append(a, "v");
    const iv_meta: schema.ColumnMetaData = .{
        .type = .FIXED_LEN_BYTE_ARRAY,
        .encodings = plain_enc,
        .path_in_schema = iv_path_list,
        .codec = .UNCOMPRESSED,
        .num_values = 2,
        .total_uncompressed_size = @intCast(iv_page.len),
        .total_compressed_size = @intCast(iv_page.len),
        .data_page_offset = 0,
        .index_page_offset = null,
        .dictionary_page_offset = null,
        .statistics = iv_bad_st,
    };
    const id_hi = try encoder.encodeColumn(a, .{ .values = .{ .i64 = .{ .values = &.{ 10, 20 } } }, .schema_elem = &i_elem, .path_in_schema = &.{"id"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
    const id_mix = try encoder.encodeColumn(a, .{ .values = .{ .i64 = .{ .values = &.{ 0, 20 } } }, .schema_elem = &i_elem, .path_in_schema = &.{"id"}, .codec = .UNCOMPRESSED, .distinct = true, .dictionary_bloom = false });
    var iv_ci_buf = thrift.Writer.init(a);
    try (schema.ColumnIndex{
        .null_pages = .fromOwnedSlice(try a.dupe(bool, &.{false})),
        .min_values = .fromOwnedSlice(try a.dupe([]const u8, &.{iv_vals[0..12]})),
        .max_values = .fromOwnedSlice(try a.dupe([]const u8, &.{iv_vals[12..24]})),
        .boundary_order = .UNORDERED,
    }).write(&iv_ci_buf);
    const iv_oi_pgs = [_]encoder.PageInfo{.{ .offset = 0, .size = @intCast(iv_page.len), .first_row = 0, .rows = 2, .null_count = 0 }};
    var iv_oi_buf = thrift.Writer.init(a);
    try (try page_index.offsetIndex(a, &iv_oi_pgs, @intCast(4 + id_hi.bytes.len))).write(&iv_oi_buf);

    const iv_file = try writeFile(a, tmp.dir, "iv_bad.parquet", &.{ root2, i_elem, iv_elem }, &.{
        .{ .num_rows = 2, .chunks = &.{ .{ .bytes = id_hi.bytes, .meta = id_hi.meta }, .{ .bytes = iv_page, .meta = iv_meta, .ci = iv_ci_buf.bytes(), .oi = iv_oi_buf.bytes() } } },
        .{ .num_rows = 2, .chunks = &.{ .{ .bytes = id_mix.bytes, .meta = id_mix.meta }, .{ .bytes = iv_page, .meta = iv_meta } } },
    }, "custom", &.{ 1, 1 });

    // Copying INTERVAL without -c zstd or --scan-all still strips fake DataPageHeader.statistics bounds.
    const iv_copy = try runOpts(a, try std.fmt.allocPrint(a, "SELECT v FROM '{s}'", .{iv_file}), .{});
    try verifyWrittenClaims(a, iv_copy);
    {
        const ivm = try metadata.open(a, iv_copy);
        const cm = ivm.row_groups.items[0].columns.items[0].meta_data.?;
        const range = fastpath_mod.chunkRange(&cm, iv_copy.len).?;
        const cb = iv_copy[range.start..][0..range.len];
        var pos: usize = 0;
        while (pos < cb.len) {
            var pr = thrift.Reader.init(cb[pos..]);
            const h = try schema.PageHeader.read(&pr);
            if (h.type == .DATA_PAGE or h.type == .DATA_PAGE_V2) {
                const fields = try thrift_patch.fieldsOf(a, cb[pos..][0..pr.pos]);
                if (thrift_patch.find(fields, if (h.type == .DATA_PAGE) 5 else 8)) |dh| {
                    const inner = try thrift_patch.fieldsOf(a, dh.raw);
                    try t.expect(thrift_patch.find(inner, if (h.type == .DATA_PAGE) 5 else 8) == null);
                }
            }
            pos += pr.pos + @as(usize, @intCast(h.compressed_page_size));
        }
    }
    for ([_]usize{ 1, 2 }) |w| {
        const iv_zstd = try runOpts(a, try std.fmt.allocPrint(a, "SELECT v FROM '{s}'", .{iv_file}), .{ .codec = .ZSTD, .workers = w });
        try verifyWrittenClaims(a, iv_zstd);
    }

    const iv_filtered = try runOpts(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}' WHERE id > 5", .{iv_file}), .{});
    try verifyWrittenClaims(a, iv_filtered);
    const iv_flt_meta = try metadata.open(a, iv_filtered);
    for (iv_flt_meta.row_groups.items) |rg| {
        try t.expect(rg.columns.items[1].column_index_offset == null);
    }
    if (iv_flt_meta.column_orders) |co| for (co.items) |ord| try t.expect(ord != 0);

    // 5. Column-order merging across non-coalesced inputs, INT96, and INTERVAL:
    // Non-coalesced merge of column_orders [1, 1] (SNAPPY) and [1, 99] (ZSTD) yields [1, 1].
    try tmp.dir.createDirPath(futex_io, "nc_mix");
    var nc_dir = try tmp.dir.openDir(futex_io, "nc_mix", .{});
    defer nc_dir.close(futex_io);
    const id_sn = try encoder.encodeColumn(a, .{ .values = .{ .i64 = .{ .values = &.{ 1, 2 } } }, .schema_elem = &i_elem, .path_in_schema = &.{"id"}, .codec = .SNAPPY, .distinct = true, .dictionary_bloom = false });
    const s_sn = try encoder.encodeColumn(a, .{ .values = .{ .string = .{ .values = &.{ "a", "B" } } }, .schema_elem = &s_elem, .path_in_schema = &.{"s"}, .codec = .SNAPPY, .distinct = true, .dictionary_bloom = false });
    const id_zs = try encoder.encodeColumn(a, .{ .values = .{ .i64 = .{ .values = &.{ 3, 4 } } }, .schema_elem = &i_elem, .path_in_schema = &.{"id"}, .codec = .ZSTD, .distinct = true, .dictionary_bloom = false });
    const s_zs = try encoder.encodeColumn(a, .{ .values = .{ .string = .{ .values = &.{ "c", "d" } } }, .schema_elem = &s_elem, .path_in_schema = &.{"s"}, .codec = .ZSTD, .distinct = true, .dictionary_bloom = false });
    _ = try writeFile(a, nc_dir, "0.parquet", &.{ root2, i_elem, s_elem }, &.{.{ .num_rows = 2, .chunks = &.{ .{ .bytes = id_sn.bytes, .meta = id_sn.meta }, .{ .bytes = s_sn.bytes, .meta = s_sn.meta } } }}, "custom", &.{ 1, 1 });
    _ = try writeFile(a, nc_dir, "1.parquet", &.{ root2, i_elem, s_elem }, &.{.{ .num_rows = 2, .chunks = &.{ .{ .bytes = id_zs.bytes, .meta = id_zs.meta }, .{ .bytes = s_zs.bytes, .meta = s_zs.meta } } }}, "foreign", &.{ 1, 99 });
    const nc_abs = try tmp.dir.realPathFileAlloc(futex_io, "nc_mix", a);
    const out_nc = try runOpts(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}/*.parquet'", .{nc_abs}), .{});
    try verifyWrittenClaims(a, out_nc);
    const m_nc = try metadata.open(a, out_nc);
    try t.expectEqualSlices(i16, &.{ 1, 1 }, m_nc.column_orders.?.items);

    // INT96 multi-RG copy and --parquet-version v1 yield [1, 1].
    const out_i96_m = try runOpts(a, "SELECT * FROM 'ci/fixtures/parquet/mixed_int96.parquet' UNION ALL SELECT * FROM 'ci/fixtures/parquet/mixed_int96.parquet'", .{});
    try verifyWrittenClaims(a, out_i96_m);
    try t.expectEqualSlices(i16, &.{ 1, 1 }, (try metadata.open(a, out_i96_m)).column_orders.?.items);
    const out_i96_v1 = try runOpts(a, "SELECT * FROM 'ci/fixtures/parquet/mixed_int96.parquet'", .{ .encodes = true, .version = .v1 });
    try verifyWrittenClaims(a, out_i96_v1);
    try t.expectEqualSlices(i16, &.{ 1, 1 }, (try metadata.open(a, out_i96_v1)).column_orders.?.items);

    // INTERVAL with --parquet-version v1 yields [1].
    const out_iv_v1 = try runOpts(a, "SELECT * FROM 'ci/fixtures/parquet/format_interval.parquet'", .{ .encodes = true, .version = .v1 });
    try verifyWrittenClaims(a, out_iv_v1);
    try t.expectEqualSlices(i16, &.{1}, (try metadata.open(a, out_iv_v1)).column_orders.?.items);

    // 6. A footer that says every page is dictionary-encoded where the second one is PLAIN and has a value (9) that the
    // dictionary (7, 8) lacks. Nothing in a copy with --scan-all may repeat that, in either way a footer can say it.
    var fell: std.ArrayList(u8) = .empty;
    var starts: [3]usize = undefined;
    const numbers = std.mem.sliceAsBytes(&[_]i64{ 7, 8, 7, 9 });
    const data = [_]struct { type: schema.PageType, body: []const u8, encoding: schema.Encoding }{
        .{ .type = .DICTIONARY_PAGE, .body = numbers[0..16], .encoding = .PLAIN },
        .{ .type = .DATA_PAGE, .body = &.{ 1, 2 << 1, 0 }, .encoding = .PLAIN_DICTIONARY }, // one bit; 7 twice
        .{ .type = .DATA_PAGE, .body = numbers[16..32], .encoding = .PLAIN },
    };
    for (data, &starts) |page, *start| {
        start.* = fell.items.len;
        var hw = thrift.Writer.init(a);
        try (schema.PageHeader{
            .type = page.type,
            .compressed_page_size = @intCast(page.body.len),
            .uncompressed_page_size = @intCast(page.body.len),
            .crc = null,
            .data_page_header = if (page.type == .DATA_PAGE) .{ .num_values = 2, .encoding = page.encoding, .definition_level_encoding = .RLE, .repetition_level_encoding = .RLE } else null,
            .data_page_header_v2 = null,
            .dictionary_page_header = if (page.type == .DICTIONARY_PAGE) .{ .num_values = 2, .encoding = page.encoding, .is_sorted = null } else null,
        }).write(&hw);
        try fell.appendSlice(a, hw.bytes());
        try fell.appendSlice(a, page.body);
    }
    var said: std.ArrayList(schema.PageEncodingStats) = .empty;
    try said.append(a, .{ .page_type = @backingInt(schema.PageType.DICTIONARY_PAGE), .encoding = @backingInt(schema.Encoding.PLAIN), .count = 1 });
    try said.append(a, .{ .page_type = @backingInt(schema.PageType.DATA_PAGE), .encoding = @backingInt(schema.Encoding.PLAIN_DICTIONARY), .count = 2 });
    for ([_]?std.ArrayList(schema.PageEncodingStats){ said, null }, [_][]const u8{ "said", "listed" }) |stats, way| {
        var id_path: schema.StringList = .empty;
        try id_path.append(a, "id");
        var listed: schema.EncodingList = .empty;
        try listed.appendSlice(a, &.{ .PLAIN_DICTIONARY, .RLE });
        const cm: schema.ColumnMetaData = .{
            .type = .INT64,
            .encodings = listed,
            .path_in_schema = id_path,
            .codec = .UNCOMPRESSED,
            .num_values = 4,
            .total_uncompressed_size = @intCast(fell.items.len),
            .total_compressed_size = @intCast(fell.items.len),
            .data_page_offset = @intCast(starts[1]),
            .index_page_offset = null,
            .dictionary_page_offset = 0,
            .statistics = null,
            .encoding_stats = stats,
        };
        for ([_]usize{ 1, 2 }) |groups| {
            const name = try std.fmt.allocPrint(a, "{s}{d}.parquet", .{ way, groups });
            const damaged = if (groups == 1)
                try writeFile(a, tmp.dir, name, &.{ root1, i_elem }, &.{.{ .num_rows = 4, .chunks = &.{.{ .bytes = fell.items, .meta = cm }} }}, "custom", null)
            else
                try writeFile(a, tmp.dir, name, &.{ root1, i_elem }, &.{ .{ .num_rows = 4, .chunks = &.{.{ .bytes = fell.items, .meta = cm }} }, .{ .num_rows = 4, .chunks = &.{.{ .bytes = fell.items, .meta = cm }} } }, "custom", null);
            const where = "SELECT count(*) AS n FROM '{s}' WHERE id = 9";
            // The false claim is believed in the file itself, or this would test nothing.
            try t.expectEqualStrings("{\"n\":0}\n", try runJsonl(a, try std.fmt.allocPrint(a, where, .{damaged}), 1));
            for ([_]?schema.CompressionCodec{ null, .ZSTD }) |codec| {
                errdefer std.debug.print("{s}, codec {?}\n", .{ name, codec });
                const copy = try runOpts(a, try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{damaged}), .{ .scan_all = true, .codec = codec });
                try expectNoCarriedClaims(a, copy, false);
                const copied = try std.fmt.allocPrint(a, "copy_{s}", .{name});
                try tmp.dir.writeFile(futex_io, .{ .sub_path = copied, .data = copy });
                const at = try tmp.dir.realPathFileAlloc(futex_io, copied, a);
                const want = try std.fmt.allocPrint(a, "{{\"n\":{d}}}\n", .{groups});
                try t.expectEqualStrings(want, try runJsonl(a, try std.fmt.allocPrint(a, where, .{at}), 1));
            }
        }
    }
}

test "engine: tracked fixture regressions (V2 miscounted nulls, empty-first multi-file, DBA budgets/lengths, dict decimals, INT96 root names)" {
    const t = std.testing;
    const a = t.allocator;
    const dir = "ci/fixtures/parquet/";
    std.Io.Dir.cwd().access(t.io, dir ++ "v2_num_nulls_lies.parquet", .{}) catch return error.SkipZigTest;

    const runFlags = struct {
        fn jsonlOut(alloc: std.mem.Allocator, flags: @import("query.zig").FlagQuery, workers: usize, mem: ?usize) ![]u8 {
            var q: Query = undefined;
            try q.initSource(alloc, .{ .flags = flags }, null, .{ .workers = workers, .all_workers = true, .memory = mem }, null, null);
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return try aw.toOwnedSlice();
        }
        fn parquetOut(alloc: std.mem.Allocator, flags: @import("query.zig").FlagQuery) ![]u8 {
            var q: Query = undefined;
            try q.initSource(alloc, .{ .flags = flags }, null, .{ .workers = 1, .all_workers = true, .copies = true }, null, null);
            defer q.deinit();
            const ps = try parquet_out.ParquetSink.init(alloc, q.schema(), q.parquetLayout());
            defer ps.deinit();
            _ = try q.run(alloc, ps.sink());
            return try alloc.dupe(u8, ps.committed);
        }
    };

    // 1. V2 page header miscounting nulls reads by its definition levels (core/parquet/column.zig).
    // Use scan_all plus sum(i64) and PLAIN BOOLEAN decoding so footer null_counts cannot answer the query.
    {
        var q: Query = undefined;
        try q.init(a, "SELECT count(i64) AS c64, sum(i64) AS s64, count(b) AS cb, sum(CASE WHEN b THEN 1 ELSE 0 END) AS bt FROM '" ++ dir ++ "v2_num_nulls_lies.parquet'", .{ .workers = 1, .all_workers = true, .scan_all = true }, null, null);
        defer q.deinit();
        var aw: std.Io.Writer.Allocating = .init(a);
        defer aw.deinit();
        var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
        _ = try q.run(a, sink.sink());
        try t.expectEqualStrings("{\"c64\":271,\"s64\":878400061488,\"cb\":271,\"bt\":139}\n", aw.written());
    }

    // 2. Empty-first multi-file filtered copy keeps re-encode guards for LIST and FLOAT16 inputs behind it.
    {
        var tmp = t.tmpDir(.{});
        defer tmp.cleanup();
        try t.expectError(error.NestedReencodeNotSupported, runFlags.parquetOut(a, .{
            .inputs = &.{ dir ++ "empty_first.parquet", dir ++ "empty_first_list.parquet" },
            .filter = "id > 2",
        }));
        const f16_pq = try runFlags.parquetOut(a, .{
            .inputs = &.{ dir ++ "empty_first_f16.parquet", dir ++ "float16_rows.parquet" },
            .filter = "id > 2",
        });
        defer a.free(f16_pq);
        try tmp.dir.writeFile(t.io, .{ .sub_path = "f16_out.parquet", .data = f16_pq });
        const out_path = try tmp.dir.realPathFileAlloc(t.io, "f16_out.parquet", a);
        defer a.free(out_path);
        const sum_sql = try std.fmt.allocPrint(a, "SELECT sum(h) AS s FROM '{s}'", .{out_path});
        defer a.free(sum_sql);
        const got_sum = try runJsonl(a, sum_sql, 1);
        defer a.free(got_sum);
        try t.expectEqualStrings("{\"s\":45.5}\n", got_sum);
    }

    // 3. DELTA_BYTE_ARRAY budget charging (`dba_pages`, `dba_expand`) and inflate cap (`page_bomb`).
    {
        for ([_]usize{ 1, 3 }) |w| {
            for ([_]usize{ 2 << 20, 8 << 20 }) |mem| {
                const counted = try runFlags.jsonlOut(a, .{
                    .inputs = &.{dir ++ "dba_pages.parquet"},
                    .aggregate = "count(s) AS n",
                }, w, mem);
                defer a.free(counted);
                try t.expectEqualStrings("{\"n\":1500}\n", counted);
            }
            if (runFlags.jsonlOut(a, .{
                .inputs = &.{dir ++ "dba_pages.parquet"},
                .aggregate = "count(*) AS n",
                .filter = "s = 'x'",
            }, w, 2 << 20)) |ok| {
                a.free(ok);
                return error.TestUnexpectedResult;
            } else |err| try t.expect(err == error.DecodeExceededBudget or err == error.ExceededMemoryBudget);

            // 1500 x 100 kB = 150 MB decoded; 128 MiB is below a whole-chunk decode, proving the column streams instead of buffering every row.
            const ok_big = try runFlags.jsonlOut(a, .{
                .inputs = &.{dir ++ "dba_pages.parquet"},
                .aggregate = "count(*) AS n",
                .filter = "s = 'x'",
            }, w, 128 << 20);
            defer a.free(ok_big);
            try t.expectEqualStrings("{\"n\":0}\n", ok_big);
        }

        for ([_]?usize{ 16 << 20, null }) |mem| {
            try t.expectError(error.PageLargerThanChunk, runFlags.jsonlOut(a, .{
                .inputs = &.{dir ++ "page_bomb.parquet"},
                .aggregate = "count(*) AS n",
                .filter = "x = 1",
            }, 1, mem));
        }

        // Compressed files from hyparquet-writer <= 0.16.13 write total_uncompressed_size = total_compressed_size;
        // both flat and list chunks must still read cleanly.
        {
            const flat = "'" ++ dir ++ "hyparquet_01613_flat_snappy.parquet'";
            const got_flat = try runJsonl(a, "SELECT count(*) AS n, sum(id) AS si, sum(v) AS sv FROM " ++ flat, 2);
            defer a.free(got_flat);
            try t.expectEqualStrings("{\"n\":200000,\"si\":19999900000,\"sv\":1599970}\n", got_flat);

            const list = "'" ++ dir ++ "hyparquet_01613_list_snappy.parquet'";
            const got_list = try runJsonl(a, "SELECT count(*) AS n, count(emb) AS m FROM " ++ list, 2);
            defer a.free(got_list);
            try t.expectEqualStrings("{\"n\":12000,\"m\":11999}\n", got_list);

            const got_rows = try runJsonl(
                a,
                "SELECT id, len(emb) AS n FROM " ++ list ++ " WHERE id < 4 ORDER BY id",
                1,
            );
            defer a.free(got_rows);
            try t.expectEqualStrings(
                \\{"id":0,"n":32}
                \\{"id":1,"n":null}
                \\{"id":2,"n":0}
                \\{"id":3,"n":32}
                \\
            , got_rows);
        }

        // Parquet.Net's default DELTA_BINARY_PACKED uses 32 miniblocks per 1024-value block.
        {
            const pnet = "'" ++ dir ++ "parquet_net_511_delta.parquet'";
            const got = try runJsonl(
                a,
                "SELECT count(*) AS n, sum(id) AS si, count(v32) AS c32, min(v32) AS lo32, max(v32) AS hi32, " ++
                    "sum(v32) AS s32, count(v64) AS c64, min(v64) AS lo64, max(v64) AS hi64, sum(v64) AS s64 " ++
                    "FROM " ++ pnet,
                2,
            );
            defer a.free(got);
            try t.expectEqualStrings(
                "{\"n\":150,\"si\":11175,\"c32\":136,\"lo32\":-2147483648,\"hi32\":2147483647," ++
                    "\"s32\":-1124001,\"c64\":141,\"lo64\":-9223372036854775808," ++
                    "\"hi64\":9223372036854775807,\"s64\":10498999999999}\n",
                got,
            );
        }

        // arrow2 / Polars 0.19 omits trailing padding bytes from the final bit-packed group of RLE_DICTIONARY.
        {
            const p019 = "'" ++ dir ++ "polars_019_short_rle.parquet'";
            const got = try runJsonl(
                a,
                "SELECT count(*) AS n, count(i8) AS ci8, sum(i8) AS si8, count(u8) AS cu8, sum(u8) AS su8, " ++
                    "count(bin) AS cb, count(DISTINCT bin) AS db FROM " ++ p019,
                2,
            );
            defer a.free(got);
            try t.expectEqualStrings(
                "{\"n\":355,\"ci8\":334,\"si8\":-945,\"cu8\":327,\"su8\":32531,\"cb\":339,\"db\":253}\n",
                got,
            );
        }

        // xitongsys/parquet-go ("parquet-go version latest") writes false null counts on dict and plain
        // chunks, corrupt float bounds on NaN, and malformed ColumnIndex; default and --trust-stats must
        // match --scan-all across counts, IS NULL, min/max, GROUP BY, and joins.
        {
            const xit = "'" ++ dir ++ "xitongsys_162_stats.parquet'";
            const queries = [_][]const u8{
                "SELECT count(*) AS n, count(s) AS cs, count(always_null) AS ca FROM " ++ xit,
                "SELECT count(*) AS n FROM " ++ xit ++ " WHERE s IS NULL",
                "SELECT count(*) AS n FROM " ++ xit ++ " WHERE s IS NOT NULL",
                "SELECT count(*) AS n FROM " ++ xit ++ " WHERE first_null IS NULL",
                "SELECT count(*) AS n FROM " ++ xit ++ " WHERE f < 0",
                "SELECT min(s) AS lo, max(s) AS hi, min(f) AS flo, max(f) AS fhi FROM " ++ xit,
                "SELECT s, count(*) AS n FROM " ++ xit ++ " GROUP BY s ORDER BY s",
                "SELECT count(*) AS n FROM " ++ xit ++ " a JOIN " ++ xit ++ " b ON a.s = b.s",
            };
            const wants = [_][]const u8{
                "{\"n\":40,\"cs\":33,\"ca\":0}\n",
                "{\"n\":7}\n",
                "{\"n\":33}\n",
                "{\"n\":1}\n",
                "{\"n\":1}\n",
                "{\"lo\":\"alpha\",\"hi\":\"gamma\",\"flo\":\"-Infinity\",\"fhi\":\"NaN\"}\n",
                "{\"s\":\"alpha\",\"n\":12}\n{\"s\":\"beta\",\"n\":11}\n" ++
                    "{\"s\":\"gamma\",\"n\":10}\n{\"s\":null,\"n\":7}\n",
                "{\"n\":365}\n",
            };
            for (queries, wants) |sql, want| {
                for ([_]@import("choose.zig").Settings{
                    .{ .workers = 2, .all_workers = true },
                    .{ .workers = 2, .all_workers = true, .trust_stats = true },
                    .{ .workers = 2, .all_workers = true, .scan_all = true },
                }) |settings| {
                    const got = try runJsonlWith(a, sql, settings);
                    defer a.free(got);
                    try t.expectEqualStrings(want, got);
                }
            }
        }

        // Parquet.Net writes ToUtc().ToUnixMilliseconds() into all TIMESTAMP bounds and compares STRING bounds in
        // UTF-16 order; default and --trust-stats must match --scan-all across all TIMESTAMP units.
        {
            const pns = "'" ++ dir ++ "parquet_net_511_stats.parquet'";
            const queries = [_][]const u8{
                "SELECT count(*) AS n FROM " ++ pns ++ " WHERE ts_us >= TIMESTAMP '2025-01-01 00:00:00'",
                "SELECT count(*) AS n FROM " ++ pns ++ " WHERE ts_ns >= TIMESTAMP '2025-01-01 00:00:00'",
                "SELECT count(*) AS n FROM " ++ pns ++ " WHERE ts_ms >= TIMESTAMP '2025-01-01 00:00:00'",
                "SELECT count(*) AS n FROM " ++ pns ++ " WHERE s = '\xf0\x9f\x9a\x80'",
                "SELECT count(*) AS n, count(ts_us) AS c, min(ts_us) AS lo, max(ts_us) AS hi FROM " ++ pns,
                "SELECT ts_us, count(*) AS n FROM " ++ pns ++ " GROUP BY ts_us ORDER BY ts_us",
                "SELECT count(*) AS n FROM " ++ pns ++ " a JOIN " ++ pns ++ " b ON a.ts_us = b.ts_us",
            };
            const wants = [_][]const u8{
                "{\"n\":2}\n",
                "{\"n\":2}\n",
                "{\"n\":2}\n",
                "{\"n\":1}\n",
                "{\"n\":4,\"c\":3,\"lo\":1577836800000100,\"hi\":1798761599000999}\n",
                "{\"ts_us\":1577836800000100,\"n\":1}\n" ++
                    "{\"ts_us\":1749988800000500,\"n\":1}\n" ++
                    "{\"ts_us\":1798761599000999,\"n\":1}\n{\"ts_us\":null,\"n\":1}\n",
                "{\"n\":3}\n",
            };
            for (queries, wants) |sql, want| {
                for ([_]@import("choose.zig").Settings{
                    .{ .workers = 2, .all_workers = true },
                    .{ .workers = 2, .all_workers = true, .trust_stats = true },
                    .{ .workers = 2, .all_workers = true, .scan_all = true },
                }) |settings| {
                    const got = try runJsonlWith(a, sql, settings);
                    defer a.free(got);
                    try t.expectEqualStrings(want, got);
                }
            }
        }

        // Polars 0.20.5 list columns with NULL and empty lists also cut short the final bit-packed group of
        // definition levels; default and --scan-all must decode all rows cleanly.
        {
            const pl_list = "'" ++ dir ++ "polars_020_list_short_rle.parquet'";
            const sql = "SELECT count(*) AS n, count(emb) AS ne, sum(len(emb)) AS s FROM " ++ pl_list;
            const want = "{\"n\":61,\"ne\":54,\"s\":94}\n";
            for ([_]@import("choose.zig").Settings{
                .{ .workers = 2, .all_workers = true },
                .{ .workers = 2, .all_workers = true, .scan_all = true },
            }) |settings| {
                const got = try runJsonlWith(a, sql, settings);
                defer a.free(got);
                try t.expectEqualStrings(want, got);
            }
        }

        // Real-writer statistics table regressions (Polars bare & < 2.1.0, Arrow2, PyArrow <= 3.0 / <= 5.0,
        // bare DuckDB, parquet-mr < 1.10.0, Segment parquet-go < 0.28.0): default and --trust-stats match --scan-all.
        {
            const cases = [_]struct { sql: []const u8, want: []const u8 }{
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "polars_117_dec_flba.parquet' WHERE dec_flba < 0",
                    .want = "{\"n\":148}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "polars_019_dict_nulls.parquet' WHERE s IS NULL",
                    .want = "{\"n\":18}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "polars_019_dict_nulls.parquet' WHERE s = 'zzz'",
                    .want = "{\"n\":0}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "polars_200_nan_stats.parquet' WHERE fs < -90",
                    .want = "{\"n\":199}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "polars_200_uint_stats.parquet' " ++
                        "WHERE u32 = 3000000000",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "polars_200_uint_stats.parquet' " ++
                        "WHERE u64 = 9223372036854775813",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "arrow2_018_dict_nulls.parquet' WHERE s IS NULL",
                    .want = "{\"n\":23}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "arrow2_018_dict_nulls.parquet' WHERE f < 0",
                    .want = "{\"n\":49}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "pyarrow_300_flba_decimal.parquet' " ++
                        "WHERE d = 25.000000",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "pyarrow_500_dict_nulls.parquet' WHERE c IS NULL",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "duckdb_092_nulls.parquet' WHERE x IS NOT NULL",
                    .want = "{\"n\":2048}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n, count(x) AS cx FROM '" ++ dir ++ "duckdb_092_nulls.parquet'",
                    .want = "{\"n\":4096,\"cx\":2048}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "parquet_mr_190_float_nan.parquet' WHERE x = 205.0",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "parquet_go_025_float_nan.parquet' WHERE x = -100.0",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "parquet_net_425_ts_ms.parquet' " ++
                        "WHERE \"A\" = TIMESTAMP '2021-01-01 12:00:00'",
                    .want = "{\"n\":5}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n, count(u32) AS cu, count(s) AS cs FROM '" ++ dir ++
                        "polars_144_dict_nulls.parquet'",
                    .want = "{\"n\":400,\"cu\":200,\"cs\":200}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++
                        "polars_144_dict_nulls.parquet' WHERE u32 IS NOT NULL",
                    .want = "{\"n\":200}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "polars_144_dict_nulls.parquet' WHERE s IS NOT NULL",
                    .want = "{\"n\":200}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++
                        "hyparquet_offset_indexed.parquet' WHERE content > 'the dolor the ju'",
                    .want = "{\"n\":3}\n",
                },
                .{
                    .sql = "SELECT id FROM '" ++ dir ++
                        "hyparquet_offset_indexed.parquet' WHERE content > 'the dolor the ju' ORDER BY id",
                    .want = "{\"id\":3}\n{\"id\":169}\n{\"id\":181}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "hyparquet_offset_indexed.parquet' WHERE id = 150",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "dsnp_parquetjs_stats.parquet' WHERE big = 200",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++
                        "dsnp_parquetjs_stats.parquet' WHERE txt = '\xf0\x9f\x98\x80smile'",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++
                        "dsnp_parquetjs_stats.parquet' WHERE j = '{\"a\":2}'",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "dsnp_parquetjs_stats.parquet' WHERE nul IS NOT NULL",
                    .want = "{\"n\":4}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "parquet_js_stats.parquet' WHERE big = 200",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++
                        "parquet_js_stats.parquet' WHERE txt = '\xf0\x9f\x98\x80smile'",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "parquet_js_stats.parquet' WHERE j = '{\"a\":2}'",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "parquets_stats.parquet' WHERE txt = 'beta'",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++
                        "php_parquet_stats.parquet' WHERE dt = DATE '1970-01-01'",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++
                        "php_parquet_stats.parquet' WHERE ts = TIMESTAMP '1970-01-10 00:00:00'",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "php_parquet_stats.parquet' WHERE f64 = 1.0",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "php_parquet_stats.parquet' WHERE txt = 'beta'",
                    .want = "{\"n\":1}\n",
                },
                .{
                    .sql = "SELECT count(*) AS n FROM '" ++ dir ++ "php_parquet_stats.parquet' WHERE id = 2",
                    .want = "{\"n\":1}\n",
                },
            };
            for (cases) |tc| {
                for ([_]@import("choose.zig").Settings{
                    .{ .workers = 2, .all_workers = true },
                    .{ .workers = 2, .all_workers = true, .trust_stats = true },
                    .{ .workers = 2, .all_workers = true, .scan_all = true },
                }) |settings| {
                    const got = try runJsonlWith(a, tc.sql, settings);
                    defer a.free(got);
                    try t.expectEqualStrings(tc.want, got);
                }
            }

            // Pre-0.7.2 zpq copies carry false foreign bounds under `zpq version 0.7.1`: default and --scan-all
            // ignore them (returning 1), while --trust-stats explicitly overrides `zpq < 0.7.2` and prunes to 0.
            const old_zpq_cases = [_][]const u8{
                "SELECT count(*) AS n FROM '" ++ dir ++ "zpq_071_copy_dsnp.parquet' WHERE big = 200",
                "SELECT count(*) AS n FROM '" ++ dir ++ "zpq_071_copy_php.parquet' WHERE dt = DATE '1970-01-01'",
            };
            for (old_zpq_cases) |sql| {
                for ([_]struct { settings: @import("choose.zig").Settings, want: []const u8 }{
                    .{ .settings = .{ .workers = 2, .all_workers = true }, .want = "{\"n\":1}\n" },
                    .{ .settings = .{ .workers = 2, .all_workers = true, .trust_stats = true }, .want = "{\"n\":0}\n" },
                    .{ .settings = .{ .workers = 2, .all_workers = true, .scan_all = true }, .want = "{\"n\":1}\n" },
                }) |tc| {
                    const got = try runJsonlWith(a, sql, tc.settings);
                    defer a.free(got);
                    try t.expectEqualStrings(tc.want, got);
                }
            }

            // Java ParquetRewriter copies bad statistics under a modern created_by and stores the original writer in
            // key_value_metadata["original.created.by"]; reading that copy must still distrust the bad bounds.
            const thrift = @import("../core/thrift.zig");
            const src_bytes = try @import("../local_fs.zig").readFile(a, dir ++ "pyarrow_300_flba_decimal.parquet");
            defer a.free(src_bytes);
            const old_footer = try metadata.footerOf(src_bytes);
            var rw_meta = try metadata.openFooter(a, old_footer);
            defer rw_meta.deinit(a);
            rw_meta.created_by = "parquet-mr version 1.15.2 (build rewriter)";
            var kv = thrift.Writer.init(a);
            defer kv.deinit();
            try kv.writeListBegin(.Struct, 1);
            kv.writeStructBegin();
            try kv.writeFieldString(1, "original.created.by");
            try kv.writeFieldString(2, "parquet-cpp version 1.5.1-SNAPSHOT");
            try kv.writeStructEnd();
            var fw = thrift.Writer.init(a);
            defer fw.deinit();
            try rw_meta.writeWithNotes(&fw, kv.bytes());
            const body = src_bytes[0 .. src_bytes.len - old_footer.len - 8];
            const flen = std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(fw.bytes().len)));
            const rewritten = try std.mem.concat(a, u8, &.{ body, fw.bytes(), &flen, "PAR1" });
            defer a.free(rewritten);
            var tmp_rw = @import("../test_scratch.zig").tmpDir(.{});
            defer tmp_rw.cleanup();
            try tmp_rw.dir.writeFile(futex_io, .{ .sub_path = "rewritten.parquet", .data = rewritten });
            const rw_path = try tmp_rw.dir.realPathFileAlloc(futex_io, "rewritten.parquet", a);
            defer a.free(rw_path);
            const rw_sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE d = 25.000000", .{rw_path});
            defer a.free(rw_sql);
            for ([_]@import("choose.zig").Settings{
                .{ .workers = 1 },
                .{ .workers = 1, .trust_stats = true },
                .{ .workers = 1, .scan_all = true },
            }) |settings| {
                const got = try runJsonlWith(a, rw_sql, settings);
                defer a.free(got);
                try t.expectEqualStrings("{\"n\":1}\n", got);
            }

            // Polars 1.44.2 dictionary columns inflate null_count across pages (null_count == num_rows here).
            // Copying or UPDATE-ing must drop that count when stripping bounds, never leaving an all-null file.
            {
                const p144 = dir ++ "polars_144_dict_nulls.parquet";
                const copied = try runParquet(a, "SELECT * FROM '" ++ p144 ++ "'", true, 1);
                defer a.free(copied.bytes);
                try t.expectEqual(@as(usize, 1), copied.raw_rgs);
                var cp_meta = try metadata.open(a, copied.bytes);
                defer cp_meta.deinit(a);
                const cp_cols = cp_meta.row_groups.items[0].columns.items;
                try t.expect(cp_cols[1].meta_data.?.statistics == null);
                try t.expect(cp_cols[1].column_index_offset == null);
                try t.expect(cp_cols[2].meta_data.?.statistics.?.null_count == null);
                try t.expect(cp_cols[2].column_index_offset == null);
                try tmp_rw.dir.writeFile(futex_io, .{ .sub_path = "p144_copy.parquet", .data = copied.bytes });
                const cp_path = try tmp_rw.dir.realPathFileAlloc(futex_io, "p144_copy.parquet", a);
                defer a.free(cp_path);

                const upd = @import("update.zig");
                try std.Io.Dir.cwd().copyFile(p144, tmp_rw.dir, "p144_in.parquet", futex_io, .{});
                const in_path = try tmp_rw.dir.realPathFileAlloc(futex_io, "p144_in.parquet", a);
                defer a.free(in_path);
                const dir_path = std.fs.path.dirname(in_path).?;
                const upd_s = try std.fmt.allocPrint(a, "{s}/p144_upd_s.parquet", .{dir_path});
                defer a.free(upd_s);
                const upd_u = try std.fmt.allocPrint(a, "{s}/p144_upd_u.parquet", .{dir_path});
                defer a.free(upd_u);
                var prob: upd.Problem = .{};
                _ = try upd.testRun(a, futex_io, .{
                    .target = in_path,
                    .set = "s = 'q'",
                    .where = "id = 5",
                    .output = upd_s,
                }, &prob);
                _ = try upd.testRun(a, futex_io, .{
                    .target = in_path,
                    .set = "u32 = 7",
                    .where = "id = 5",
                    .output = upd_u,
                }, &prob);

                for ([_][]const u8{ cp_path, upd_s, upd_u }) |out_path| {
                    inline for ([_]struct { tmpl: []const u8, want: []const u8 }{
                        .{ .tmpl = "SELECT count(*) AS n FROM '{s}' WHERE u32 IS NOT NULL", .want = "{\"n\":200}\n" },
                        .{ .tmpl = "SELECT count(*) AS n FROM '{s}' WHERE s IS NOT NULL", .want = "{\"n\":200}\n" },
                        .{
                            .tmpl = "SELECT count(u32) AS cu, count(s) AS cs FROM '{s}'",
                            .want = "{\"cu\":200,\"cs\":200}\n",
                        },
                    }) |q| {
                        const sql = try std.fmt.allocPrint(a, q.tmpl, .{out_path});
                        defer a.free(sql);
                        for ([_]@import("choose.zig").Settings{
                            .{ .workers = 1 },
                            .{ .workers = 1, .trust_stats = true },
                            .{ .workers = 1, .scan_all = true },
                        }) |settings| {
                            const got = try runJsonlWith(a, sql, settings);
                            defer a.free(got);
                            try t.expectEqualStrings(q.want, got);
                        }
                    }
                }
                const check_s = try std.fmt.allocPrint(a, "SELECT s FROM '{s}' WHERE id = 5", .{upd_s});
                defer a.free(check_s);
                const got_s = try runJsonlWith(a, check_s, .{ .workers = 1 });
                defer a.free(got_s);
                try t.expectEqualStrings("{\"s\":\"q\"}\n", got_s);
                const check_u = try std.fmt.allocPrint(a, "SELECT u32 FROM '{s}' WHERE id = 5", .{upd_u});
                defer a.free(check_u);
                const got_u = try runJsonlWith(a, check_u, .{ .workers = 1 });
                defer a.free(got_u);
                try t.expectEqualStrings("{\"u32\":7}\n", got_u);
            }

            // hyparquet (unversioned): copy strips truncated BYTE_ARRAY bounds (keeping INT64 bounds), and
            // INT32 DECIMAL stats serialized with DataView.setFloat32 (<= 0.16.8) are declined even when equal.
            {
                const hy = dir ++ "hyparquet_offset_indexed.parquet";
                const copied = try runParquet(a, "SELECT * FROM '" ++ hy ++ "'", true, 1);
                defer a.free(copied.bytes);
                var cp_meta = try metadata.open(a, copied.bytes);
                defer cp_meta.deinit(a);
                const cp_cols = cp_meta.row_groups.items[0].columns.items;
                try t.expect(cp_cols[0].meta_data.?.statistics.?.min_value != null);
                try t.expect(cp_cols[1].meta_data.?.statistics == null);
                try tmp_rw.dir.writeFile(futex_io, .{ .sub_path = "hy_copy.parquet", .data = copied.bytes });
                const cp_path = try tmp_rw.dir.realPathFileAlloc(futex_io, "hy_copy.parquet", a);
                defer a.free(cp_path);
                const cp_sql = try std.fmt.allocPrint(
                    a,
                    "SELECT count(*) AS n FROM '{s}' WHERE content > 'the dolor the ju'",
                    .{cp_path},
                );
                defer a.free(cp_sql);
                const got_cp = try runJsonlWith(a, cp_sql, .{ .workers = 1 });
                defer a.free(got_cp);
                try t.expectEqualStrings("{\"n\":3}\n", got_cp);

                const dec_src = try runParquet(
                    a,
                    "SELECT CAST(1.00 AS DECIMAL(9, 2)) AS d FROM '" ++ hy ++ "' WHERE id = 1",
                    false,
                    1,
                );
                defer a.free(dec_src.bytes);
                const old_f = try metadata.footerOf(dec_src.bytes);
                var fm = try metadata.openFooter(a, old_f);
                defer fm.deinit(a);
                const cm = &fm.row_groups.items[0].columns.items[0].meta_data.?;
                try t.expectEqual(schema.Type.INT32, cm.type);
                // hyparquet-writer <= 0.16.8 wrote Float32 bits (100.0f = 0x42c80000) into INT32 DECIMAL stats.
                const f32_bytes = std.mem.toBytes(@as(f32, 100.0));
                cm.statistics.?.min_value = &f32_bytes;
                cm.statistics.?.max_value = &f32_bytes;
                cm.statistics.?.min = null;
                cm.statistics.?.max = null;
                fm.created_by = "hyparquet";
                var hy_fw = thrift.Writer.init(a);
                defer hy_fw.deinit();
                try fm.write(&hy_fw);
                const hy_flen = std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(hy_fw.bytes().len)));
                const dec_body = dec_src.bytes[0 .. dec_src.bytes.len - old_f.len - 8];
                const hy_dec = try std.mem.concat(a, u8, &.{ dec_body, hy_fw.bytes(), &hy_flen, "PAR1" });
                defer a.free(hy_dec);
                try tmp_rw.dir.writeFile(futex_io, .{ .sub_path = "hy_dec.parquet", .data = hy_dec });
                const dec_path = try tmp_rw.dir.realPathFileAlloc(futex_io, "hy_dec.parquet", a);
                defer a.free(dec_path);
                const dec_sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}' WHERE d = 1.00", .{dec_path});
                defer a.free(dec_sql);
                for ([_]@import("choose.zig").Settings{
                    .{ .workers = 1 },
                    .{ .workers = 1, .trust_stats = true },
                    .{ .workers = 1, .scan_all = true },
                }) |settings| {
                    const got = try runJsonlWith(a, dec_sql, settings);
                    defer a.free(got);
                    try t.expectEqualStrings("{\"n\":1}\n", got);
                }
            }

            // JS parquetjs family and php-parquet: copies drop all bounds and ColumnIndex (keeping accurate
            // answers), and a multi-page ColumnIndex with a false null_pages flag is dropped under --trust-stats
            // even when its OffsetIndex is valid.
            {
                for ([_]struct { src: []const u8, name: []const u8, where: []const u8, want: []const u8 }{
                    .{
                        .src = dir ++ "dsnp_parquetjs_stats.parquet",
                        .name = "dsnp_cp.parquet",
                        .where = "big = 200",
                        .want = "{\"n\":1}\n",
                    },
                    .{
                        .src = dir ++ "parquet_js_stats.parquet",
                        .name = "pjs_cp.parquet",
                        .where = "j = '{\"a\":2}'",
                        .want = "{\"n\":1}\n",
                    },
                    .{
                        .src = dir ++ "parquets_stats.parquet",
                        .name = "pqs_cp.parquet",
                        .where = "txt = 'beta'",
                        .want = "{\"n\":1}\n",
                    },
                    .{
                        .src = dir ++ "php_parquet_stats.parquet",
                        .name = "php_cp.parquet",
                        .where = "dt = DATE '1970-01-01'",
                        .want = "{\"n\":1}\n",
                    },
                }) |tc| {
                    const sel = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{tc.src});
                    defer a.free(sel);
                    const copied = try runParquet(a, sel, true, 1);
                    defer a.free(copied.bytes);
                    var cp_meta = try metadata.open(a, copied.bytes);
                    defer cp_meta.deinit(a);
                    for (cp_meta.row_groups.items[0].columns.items) |col| {
                        try t.expect(col.column_index_offset == null);
                        if (col.meta_data.?.statistics) |st| {
                            try t.expect(st.min_value == null and st.max_value == null);
                            try t.expect(st.min == null and st.max == null);
                        }
                    }
                    try tmp_rw.dir.writeFile(futex_io, .{ .sub_path = tc.name, .data = copied.bytes });
                    const cp_path = try tmp_rw.dir.realPathFileAlloc(futex_io, tc.name, a);
                    defer a.free(cp_path);
                    const q = try std.fmt.allocPrint(
                        a,
                        "SELECT count(*) AS n FROM '{s}' WHERE {s}",
                        .{ cp_path, tc.where },
                    );
                    defer a.free(q);
                    const got = try runJsonlWith(a, q, .{ .workers = 1, .trust_stats = true });
                    defer a.free(got);
                    try t.expectEqualStrings(tc.want, got);
                }

                // Multi-page ColumnIndex with false null_pages=[true, ...] and a valid OffsetIndex (2,000 rows,
                // 1,350 non-null): under a proven name pages.zig skips every page (0 rows); under
                // "@dsnp/parquetjs" the index is dropped even with --trust-stats (1,350 rows).
                const np_raw = try @import("../local_fs.zig").readFile(a, dir ++ "null_pages.parquet");
                defer a.free(np_raw);
                const np_old_f = try metadata.footerOf(np_raw);
                const np_body = np_raw[0 .. np_raw.len - np_old_f.len - 8];
                var np_fm = try metadata.openFooter(a, np_old_f);
                defer np_fm.deinit(a);
                var extra_ci: std.ArrayList(u8) = .empty;
                defer extra_ci.deinit(a);
                for (np_fm.row_groups.items) |*rg| {
                    const col = &rg.columns.items[1]; // v
                    const ci_off: usize = @intCast(col.column_index_offset.?);
                    const ci_len: usize = @intCast(col.column_index_length.?);
                    var ci_r = thrift.Reader.init(np_raw[ci_off..][0..ci_len]);
                    var ci = try schema.ColumnIndex.read(a, &ci_r);
                    defer {
                        ci.null_pages.deinit(a);
                        ci.min_values.deinit(a);
                        ci.max_values.deinit(a);
                        if (ci.null_counts) |*nc| nc.deinit(a);
                        if (ci.nan_counts) |*nc| nc.deinit(a);
                    }
                    try t.expect(ci.null_pages.items.len >= 2);
                    for (ci.null_pages.items, ci.min_values.items, ci.max_values.items) |*np, *lo, *hi| {
                        np.* = true;
                        lo.* = "";
                        hi.* = "";
                    }
                    if (ci.null_counts) |*nc| {
                        nc.deinit(a);
                        ci.null_counts = null;
                    }
                    if (ci.nan_counts) |*nc| {
                        nc.deinit(a);
                        ci.nan_counts = null;
                    }
                    var ci_w = thrift.Writer.init(a);
                    defer ci_w.deinit();
                    try ci.write(&ci_w);
                    col.meta_data.?.statistics = null;
                    col.column_index_offset = @intCast(np_body.len + extra_ci.items.len);
                    col.column_index_length = @intCast(ci_w.bytes().len);
                    try extra_ci.appendSlice(a, ci_w.bytes());
                }

                for ([_]struct { by: []const u8, name: []const u8, want: []const u8 }{
                    .{ .by = "parquet-cpp-arrow version 25.0.1", .name = "np_trusted.parquet", .want = "{\"n\":0}\n" },
                    .{ .by = "@dsnp/parquetjs", .name = "np_dsnp.parquet", .want = "{\"n\":1350}\n" },
                }) |tc| {
                    np_fm.created_by = tc.by;
                    var np_fw = thrift.Writer.init(a);
                    defer np_fw.deinit();
                    try np_fm.write(&np_fw);
                    const np_flen = std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(np_fw.bytes().len)));
                    const np_bytes = try std.mem.concat(
                        a,
                        u8,
                        &.{ np_body, extra_ci.items, np_fw.bytes(), &np_flen, "PAR1" },
                    );
                    defer a.free(np_bytes);
                    try tmp_rw.dir.writeFile(futex_io, .{ .sub_path = tc.name, .data = np_bytes });
                    const np_path = try tmp_rw.dir.realPathFileAlloc(futex_io, tc.name, a);
                    defer a.free(np_path);
                    const np_sql = try std.fmt.allocPrint(
                        a,
                        "SELECT count(*) AS n FROM '{s}' WHERE v IS NOT NULL",
                        .{np_path},
                    );
                    defer a.free(np_sql);
                    for ([_]@import("choose.zig").Settings{
                        .{ .workers = 1 },
                        .{ .workers = 1, .trust_stats = true },
                    }) |settings| {
                        const got = try runJsonlWith(a, np_sql, settings);
                        defer a.free(got);
                        try t.expectEqualStrings(tc.want, got);
                    }
                }
            }
        }

        if (runFlags.jsonlOut(a, .{
            .inputs = &.{dir ++ "dba_expand.parquet"},
            .aggregate = "count(*) AS n",
            .filter = "s = 'x'",
        }, 1, 1 << 20)) |ok| {
            a.free(ok);
            return error.TestUnexpectedResult;
        } else |err| try t.expect(err == error.DecodeExceededBudget or err == error.ExceededMemoryBudget);

        const dba_ok = try runFlags.jsonlOut(a, .{
            .inputs = &.{dir ++ "dba_expand.parquet"},
            .aggregate = "count(*) AS n",
            .filter = "s = 'x'",
        }, 1, null);
        defer a.free(dba_ok);
        try t.expectEqualStrings("{\"n\":0}\n", dba_ok);
    }

    // 4. DELTA_BYTE_ARRAY value length mismatch against FLBA(4) is refused.
    try t.expectError(error.UnexpectedPage, runFlags.jsonlOut(a, .{
        .inputs = &.{dir ++ "dba_flba_len6.parquet"},
        .aggregate = "count(*) AS n",
        .filter = "fb != 'abcd'",
    }, 1, null));

    // 5. Dictionary-encoded INT32/INT64 DECIMAL grouping (coded and uncoded paths agree with exact answers).
    {
        const f = "'" ++ dir ++ "decimal_int_dictionary.parquet'";
        const got_p4 = try runJsonl(a, "SELECT p4s4, count(*) AS n, sum(p9s2) AS s FROM " ++ f ++ " GROUP BY p4s4 ORDER BY p4s4", 2);
        defer a.free(got_p4);
        try t.expectEqualStrings(
            \\{"p4s4":-0.9999,"n":1230,"s":-156520.91}
            \\{"p4s4":-0.0001,"n":1162,"s":-142547.98}
            \\{"p4s4":0.0000,"n":1212,"s":-153394.64}
            \\{"p4s4":0.0001,"n":1195,"s":-143510.20}
            \\{"p4s4":0.9999,"n":1201,"s":-126015.61}
            \\
        , got_p4);

        const got_p18 = try runJsonl(a, "SELECT p18s4, count(*) AS n, sum(p9s2) AS s FROM " ++ f ++ " GROUP BY p18s4 ORDER BY p18s4", 2);
        defer a.free(got_p18);
        try t.expectEqualStrings(
            \\{"p18s4":-9999999999999.9999,"n":796,"s":-92832.90}
            \\{"p18s4":-900719925474.0993,"n":835,"s":-84932.59}
            \\{"p18s4":-0.0005,"n":769,"s":-120957.20}
            \\{"p18s4":0.0000,"n":804,"s":-103642.38}
            \\{"p18s4":0.0005,"n":828,"s":-90311.50}
            \\{"p18s4":900719925474.0993,"n":837,"s":-106578.99}
            \\{"p18s4":9999999999999.9999,"n":815,"s":-84257.90}
            \\{"p18s4":null,"n":316,"s":-38475.88}
            \\
        , got_p18);

        // Filtered p9s2 grouping: coded path (`GROUP BY p9s2`) matches uncoded expression path (`GROUP BY p9s2 + 0`).
        const coded_p9 = try runJsonl(a, "SELECT p9s2 AS k, count(*) AS n, sum(p9s2) AS s FROM " ++ f ++ " WHERE id > 100 GROUP BY p9s2 ORDER BY k", 2);
        defer a.free(coded_p9);
        const plain_p9 = try runJsonl(a, "SELECT p9s2 + 0 AS k, count(*) AS n, sum(p9s2) AS s FROM " ++ f ++ " WHERE id > 100 GROUP BY p9s2 + 0 ORDER BY k", 2);
        defer a.free(plain_p9);
        try t.expectEqualStrings(plain_p9, coded_p9);
        try t.expectStringStartsWith(coded_p9, "{\"k\":-1005.01,\"n\":247,\"s\":-248237.47}\n");
    }

    // 6. INT96 files with different root element names (`spark_schema` vs `schema`) read together cleanly.
    {
        const got = try runFlags.jsonlOut(a, .{
            .inputs = &.{ dir ++ "int96_from_spark.parquet", dir ++ "int96_pyarrow_root.parquet" },
            .aggregate = "count(*) AS n, count(a) AS m",
        }, 2, null);
        defer a.free(got);
        try t.expectEqualStrings("{\"n\":8,\"m\":6}\n", got);
    }
}

test "engine types: LIKE, ILIKE, and string_agg share one text rule across bare and computed expressions" {
    const t = std.testing;
    const update = @import("update.zig");
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // UUID with raw byte 0x2d ('-') in row 1 so a raw-byte LIKE '%-%' would return a row if not refused.
    const fields = [_]C.Field{
        .{ .name = "id", .meaning = C.Meaning.int64 },
        .{ .name = "s", .meaning = .text, .nullable = true },
        .{ .name = "js", .meaning = .json, .nullable = true },
        .{ .name = "bin", .meaning = C.Meaning.bytes, .nullable = true },
        .{ .name = "bson", .meaning = .{ .binary = .{ .always_base64 = true } }, .nullable = true },
        .{ .name = "flba", .meaning = .{ .binary = .{ .fixed_len = 4 } }, .nullable = true },
        .{ .name = "u", .meaning = .uuid, .nullable = true },
        .{ .name = "iv", .meaning = .interval, .nullable = true },
        .{ .name = "f16", .meaning = C.Meaning.float16, .nullable = true },
    };
    const ids = [_]i64{ 1, 2 };
    const strs = [_]C.Text{ "a-10", "b-20" };
    const jsons = [_]C.Text{ "{\"k\":10}", "{\"k\":20}" };
    const bins = [_]C.Text{ "a-10", "b_20" };
    const bsons = [_]C.Text{ "a-10", "b_20" };
    const flbas = [_]C.Text{ "a-10", "b_20" };
    const uuids = [_]C.Text{
        "\x2d\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01",
        "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02",
    };
    const ivs = [_]C.Text{
        "\x2d\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01",
        "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02",
    };
    const f16s = [_]f64{ 0.5, 1.5 };
    try writeParquetFile(a, tmp.dir, "like_rule.parquet", &fields, .{ .len = 2, .columns = &.{
        .{ .data = .{ .int = &ids } },
        .{ .data = .{ .bytes = &strs } },
        .{ .data = .{ .bytes = &jsons } },
        .{ .data = .{ .bytes = &bins } },
        .{ .data = .{ .bytes = &bsons } },
        .{ .data = .{ .bytes = &flbas } },
        .{ .data = .{ .bytes = &uuids } },
        .{ .data = .{ .bytes = &ivs } },
        .{ .data = .{ .double = &f16s } },
    } });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "like_rule.parquet", a);

    // 1. UUID, FLBA(4), INTERVAL, and FLOAT16 refuse LIKE/ILIKE bare and computed across every SQL clause.
    const refused = [_][]const u8{
        "SELECT id FROM '{s}' WHERE u LIKE '%-%'",
        "SELECT id FROM '{s}' WHERE coalesce(u, u) LIKE '%-%'",
        "SELECT id FROM '{s}' WHERE coalesce(u, u) NOT LIKE '%-%'",
        "SELECT id FROM '{s}' WHERE coalesce(u, u) ILIKE '%-%'",
        "SELECT id FROM '{s}' WHERE nullif(u, NULL) LIKE '%-%'",
        "SELECT id FROM '{s}' WHERE (CASE WHEN true THEN u END) LIKE '%-%'",
        "SELECT id, CASE WHEN coalesce(u, u) LIKE '%-%' THEN 1 ELSE 0 END AS c FROM '{s}'",
        "SELECT id FROM (SELECT id, coalesce(u, u) AS u2 FROM '{s}') t WHERE u2 LIKE '%-%'",
        "SELECT id FROM '{s}' GROUP BY id, u HAVING coalesce(u, u) LIKE '%-%'",
        "SELECT count(*) FILTER (WHERE coalesce(u, u) LIKE '%-%') AS n FROM '{s}'",
        "SELECT id FROM '{s}' WHERE flba LIKE '%-%'",
        "SELECT id FROM '{s}' WHERE coalesce(flba, flba) LIKE '%-%'",
        "SELECT id FROM '{s}' WHERE nullif(flba, NULL) ILIKE '%a%'",
        "SELECT id FROM '{s}' WHERE (CASE WHEN true THEN flba END) LIKE '%-%'",
        "SELECT id FROM '{s}' WHERE iv LIKE '%-%'",
        "SELECT id FROM '{s}' WHERE nullif(iv, NULL) LIKE '%-%'",
        "SELECT id FROM '{s}' WHERE nullif(iv, NULL) NOT LIKE '%-%'",
        "SELECT id FROM '{s}' WHERE f16 LIKE '%0%'",
        "SELECT id FROM '{s}' WHERE coalesce(f16, f16) LIKE '%0%'",
    };
    inline for (refused) |tmpl| {
        const sql = try std.fmt.allocPrint(a, tmpl, .{path});
        errdefer std.debug.print("expected UnsupportedType: {s}\n", .{sql});
        try t.expectError(error.UnsupportedType, runJsonl(a, sql, 1));
    }
    // UPDATE WHERE refuses bare and computed UUID/FLBA LIKE alike without rewriting the file.
    for ([_][]const u8{ "u LIKE '%-%'", "coalesce(u, u) LIKE '%-%'", "coalesce(flba, flba) LIKE '%-%'" }) |where| {
        const sql = try std.fmt.allocPrint(a, "UPDATE '{s}' SET id = 99 WHERE {s}", .{ path, where });
        var stmt: update.Statement = undefined;
        try t.expect(try stmt.init(t.allocator, sql, .{}));
        defer stmt.deinit();
        var problem: update.Problem = .{};
        try t.expectError(error.UnsupportedType, update.run(&stmt, futex_io, .{}, &problem));
    }

    // 2. JSON, VARCHAR, free BYTE_ARRAY, and BSON work bare and computed, including --filter and string_agg.
    const same = [_]struct { []const u8, []const u8, []const u8 }{
        .{ "js LIKE '%10%'", "coalesce(js, js) LIKE '%10%'", "{\"id\":1}\n" },
        .{ "js ILIKE '%K\":10%'", "nullif(js, NULL) ILIKE '%K\":10%'", "{\"id\":1}\n" },
        .{ "s LIKE '%10%'", "coalesce(s, s) LIKE '%10%'", "{\"id\":1}\n" },
        .{ "bin LIKE '%-%'", "coalesce(bin, bin) LIKE '%-%'", "{\"id\":1}\n" },
        .{ "bson LIKE '%-%'", "coalesce(bson, bson) LIKE '%-%'", "{\"id\":1}\n" },
        .{
            "CAST(u AS VARCHAR) LIKE '%-%'",
            "coalesce(CAST(u AS VARCHAR), '') LIKE '%-%'",
            "{\"id\":1}\n{\"id\":2}\n",
        },
    };
    for (same) |pair| {
        const qa = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE {s} ORDER BY id", .{ path, pair[0] });
        const qb = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE {s} ORDER BY id", .{ path, pair[1] });
        const got_a = try runJsonl(a, qa, 1);
        const got_b = try runJsonl(a, qb, 1);
        try t.expectEqualStrings(pair[2], got_a);
        try t.expectEqualStrings(pair[2], got_b);
    }
    const agg_js = try runJsonl(a, try std.fmt.allocPrint(a, "SELECT string_agg(js, ';') AS x FROM '{s}'", .{path}), 1);
    try t.expectEqualStrings("{\"x\":\"{\\\"k\\\":10};{\\\"k\\\":20}\"}\n", agg_js);

    // Flag --filter accepts JSON LIKE just like SQL.
    var fq: Query = undefined;
    try fq.initSource(a, .{ .flags = .{
        .inputs = &.{path},
        .filter = "js LIKE '%10%'",
        .aggregate = "count(*) AS n",
    } }, null, .{ .workers = 1 }, null, null);
    defer fq.deinit();
    var aw: std.Io.Writer.Allocating = .init(a);
    var sink = jsonl.Sink.init(fq.schema(), &aw.writer, null);
    _ = try fq.run(a, sink.sink());
    try t.expectEqualStrings("{\"n\":1}\n", aw.written());
}

test "hinted rewrites for make_date, lag/lead with interior NULLs, and FLOAT 0.1 return the right rows" {
    const t = std.testing;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const fields = [_]C.Field{
        .{ .name = "id", .meaning = C.Meaning.int64 },
        .{ .name = "days", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "d", .meaning = .date, .nullable = true },
        .{ .name = "b", .meaning = .boolean, .nullable = true },
        .{ .name = "f", .meaning = C.Meaning.float32, .nullable = true },
    };
    // Rows: id=1 (days=-1, d=2020-01-01, b=false, f=0.1),
    //       id=2 (days=0, d=NULL, b=NULL, f=0.3),
    //       id=3 (days=19782, d=2020-01-03, b=true, f=1.5).
    const f_vals = [_]f64{ @as(f32, 0.1), @as(f32, 0.3), @as(f32, 1.5) };
    try writeParquetFile(a, tmp.dir, "hints.parquet", &fields, .{ .len = 3, .columns = &.{
        .{ .data = .{ .int = &.{ 1, 2, 3 } } },
        .{ .data = .{ .int = &.{ -1, 0, 19782 } }, .valid = &.{0b111} },
        .{ .data = .{ .int = &.{ 18262, 0, 18264 } }, .valid = &.{0b101} },
        .{ .data = .{ .boolean = &.{ false, false, true } }, .valid = &.{0b101} },
        .{ .data = .{ .double = &f_vals }, .valid = &.{0b111} },
    } });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "hints.parquet", a);

    // 1. make_date hint produces a real DATE (formats as YYYY-MM-DD and compares with DATE literals).
    const md_text = try std.fmt.allocPrint(
        a,
        "SELECT id, CAST(CAST(epoch_ms(CAST(days AS BIGINT) * 86400000) AS DATE) AS VARCHAR) AS s " ++
            "FROM '{s}' ORDER BY id",
        .{path},
    );
    try t.expectEqualStrings(
        "{\"id\":1,\"s\":\"1969-12-31\"}\n{\"id\":2,\"s\":\"1970-01-01\"}\n{\"id\":3,\"s\":\"2024-02-29\"}\n",
        try runJsonl(a, md_text, 1),
    );
    const md_cmp = try std.fmt.allocPrint(
        a,
        "SELECT id FROM '{s}' WHERE CAST(epoch_ms(CAST(days AS BIGINT) * 86400000) AS DATE) > DATE '1970-01-02'",
        .{path},
    );
    try t.expectEqualStrings("{\"id\":3}\n", try runJsonl(a, md_cmp, 1));

    // 2. lag/lead CASE hint substitutes only where there is no row, preserving interior NULLs.
    const lag_d = try std.fmt.allocPrint(
        a,
        "SELECT id, CAST(CASE WHEN lag(1, 1) OVER (ORDER BY id) IS NULL THEN DATE '2000-01-01' " ++
            "ELSE lag(d, 1) OVER (ORDER BY id) END AS VARCHAR) AS s FROM '{s}' ORDER BY id",
        .{path},
    );
    try t.expectEqualStrings(
        "{\"id\":1,\"s\":\"2000-01-01\"}\n{\"id\":2,\"s\":\"2020-01-01\"}\n{\"id\":3,\"s\":null}\n",
        try runJsonl(a, lag_d, 1),
    );
    const lead_d = try std.fmt.allocPrint(
        a,
        "SELECT id, CAST(CASE WHEN lead(1, 1) OVER (ORDER BY id) IS NULL THEN DATE '2000-01-01' " ++
            "ELSE lead(d, 1) OVER (ORDER BY id) END AS VARCHAR) AS s FROM '{s}' ORDER BY id",
        .{path},
    );
    try t.expectEqualStrings(
        "{\"id\":1,\"s\":null}\n{\"id\":2,\"s\":\"2020-01-03\"}\n{\"id\":3,\"s\":\"2000-01-01\"}\n",
        try runJsonl(a, lead_d, 1),
    );
    const lag_b = try std.fmt.allocPrint(
        a,
        "SELECT id, CASE WHEN lag(1, 1) OVER (ORDER BY id) IS NULL THEN TRUE " ++
            "ELSE lag(b, 1) OVER (ORDER BY id) END AS x FROM '{s}' ORDER BY id",
        .{path},
    );
    try t.expectEqualStrings(
        "{\"id\":1,\"x\":true}\n{\"id\":2,\"x\":false}\n{\"id\":3,\"x\":null}\n",
        try runJsonl(a, lag_b, 1),
    );

    // 3. FLOAT filter hint: plain 0.1 matches FLOAT 0.1, whereas 0.1e0 does not.
    const f_plain = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE f = 0.1", .{path});
    try t.expectEqualStrings("{\"id\":1}\n", try runJsonl(a, f_plain, 1));
    const f_sci = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE f = 0.1e0", .{path});
    try t.expectEqualStrings("", try runJsonl(a, f_sci, 1));
}

test "engine types: lag and lead defaults on FLOAT and FLOAT16 round to f32 and refuse overflow" {
    const t = std.testing;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const f_vals = [_]f64{ @as(f32, 0.1), @as(f32, 0.1) };
    const h_vals = [_]f64{ @as(f16, 0.1), @as(f16, 0.1) };
    try writeParquetFile(a, tmp.dir, "lagf.parquet", &.{
        .{ .name = "id", .meaning = C.Meaning.int64 },
        .{ .name = "f", .meaning = C.Meaning.float32, .nullable = true },
        .{ .name = "h", .meaning = C.Meaning.float16, .nullable = true },
        .{ .name = "d", .meaning = C.Meaning.float64, .nullable = true },
    }, .{ .len = 2, .columns = &.{
        .{ .data = .{ .int = &.{ 1, 2 } } },
        .{ .data = .{ .double = &f_vals }, .valid = &.{0b11} },
        .{ .data = .{ .double = &h_vals }, .valid = &.{0b11} },
        .{ .data = .{ .double = &.{ 0.1, 0.1 } }, .valid = &.{0b11} },
    } });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "lagf.parquet", a);
    const two = "{\"id\":1}\n{\"id\":2}\n";
    const zeros = "{\"id\":1,\"d\":0}\n{\"id\":2,\"d\":0}\n";
    for ([_][2][]const u8{
        .{ "SELECT id, lag(f, 1, 0.1) $o - f AS d FROM '$f' ORDER BY id", zeros },
        .{ "SELECT id, lead(f, 1, 0.1) $o - f AS d FROM '$f' ORDER BY id", zeros },
        .{ "SELECT id, lag(f, 1, 1e-1) $o - f AS d FROM '$f' ORDER BY id", zeros },
        .{ "SELECT id, lag(f, 1, 16777217) $o - 16777216 AS w FROM '$f' WHERE id = 1", "{\"id\":1,\"w\":0}\n" },
        .{ "SELECT id, lead(f, 1, 16777217.0) $o - 16777216 AS w FROM '$f' WHERE id = 2", "{\"id\":2,\"w\":0}\n" },
        .{ "SELECT id, lag(f, 1, 1_000) $o AS w FROM '$f' WHERE id = 1", "{\"id\":1,\"w\":1000}\n" },
        .{ "SELECT id FROM (SELECT id, lag(f, 1, 0.1) $o AS w FROM '$f') WHERE w = 0.1 ORDER BY id", two },
        .{ "SELECT id FROM (SELECT id, lag(h, 1, 0.1) $o AS w FROM '$f') WHERE w = 0.1 ORDER BY id", "{\"id\":1}\n" },
        .{
            "SELECT w, count(*) AS n FROM (SELECT lag(f, 1, 0.1) $o AS w FROM '$f') GROUP BY w",
            "{\"w\":0.1,\"n\":2}\n",
        },
        .{ "SELECT id FROM '$f' QUALIFY lag(f, 1, 0.1) $o = f ORDER BY id", two },
        .{
            "SELECT a.id FROM (SELECT id, lag(f, 1, 0.1) $o AS w FROM '$f') a " ++
                "JOIN '$f' b ON a.id = b.id AND a.w = b.f ORDER BY 1",
            two,
        },
        .{ "SELECT id, lag(d, 1, 0.1) $o - d AS d FROM '$f' ORDER BY id", zeros },
    }) |case| {
        const s1 = try std.mem.replaceOwned(u8, a, case[0], "$o", "OVER (ORDER BY id)");
        const sql = try std.mem.replaceOwned(u8, a, s1, "$f", path);
        errdefer std.debug.print("{s}\n", .{sql});
        try t.expectEqualStrings(case[1], try runJsonl(a, sql, 1));
    }
    for ([_][]const u8{
        "SELECT lag(f, 1, 1e40) OVER (ORDER BY id) AS w FROM '$f'",
        "SELECT lead(f, 1, -1e40) OVER (ORDER BY id) AS w FROM '$f'",
        "SELECT lag(h, 1, 1e40) OVER (ORDER BY id) AS w FROM '$f'",
    }) |bad| {
        const sql = try std.mem.replaceOwned(u8, a, bad, "$f", path);
        try t.expectError(error.WindowDefaultType, runJsonl(a, sql, 1));
    }
}

test "engine types: FLOAT16 unioned with INTEGER or BIGINT compares as DOUBLE" {
    const t = std.testing;
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const h_vals = [_]f64{ 1.0, 2.5 };
    try writeParquetFile(a, tmp.dir, "f16.parquet", &.{
        .{ .name = "x", .meaning = C.Meaning.float16, .nullable = false },
    }, .{ .len = 2, .columns = &.{.{ .data = .{ .double = &h_vals } }} });
    try writeParquetFile(a, tmp.dir, "i32.parquet", &.{
        .{ .name = "x", .meaning = C.Meaning.int32, .nullable = false },
    }, .{ .len = 2, .columns = &.{.{ .data = .{ .int = &.{ 16777216, 16777217 } } }} });
    try writeParquetFile(a, tmp.dir, "i64.parquet", &.{
        .{ .name = "x", .meaning = C.Meaning.int64, .nullable = false },
    }, .{ .len = 3, .columns = &.{.{ .data = .{ .int = &.{ 16777216, 16777217, 999999999999999 } } }} });
    const f16_p = try tmp.dir.realPathFileAlloc(futex_io, "f16.parquet", a);
    const i32_p = try tmp.dir.realPathFileAlloc(futex_io, "i32.parquet", a);
    const i64_p = try tmp.dir.realPathFileAlloc(futex_io, "i64.parquet", a);

    // FLOAT16 with INTEGER or BIGINT in both orders, UNION ALL and UNION: =, <, IN, HAVING.
    for ([_]struct { left: []const u8, right: []const u8, has_big: bool }{
        .{ .left = f16_p, .right = i32_p, .has_big = false },
        .{ .left = i32_p, .right = f16_p, .has_big = false },
        .{ .left = f16_p, .right = i64_p, .has_big = true },
        .{ .left = i64_p, .right = f16_p, .has_big = true },
    }) |pair| {
        for ([_][]const u8{ "UNION ALL", "UNION" }) |op| {
            const sub = try std.fmt.allocPrint(a, "(SELECT x FROM '{s}' {s} SELECT x FROM '{s}') s", .{
                pair.left, op, pair.right,
            });
            for ([_][2][]const u8{
                .{ "SELECT x FROM $s WHERE x = 16777217", "{\"x\":16777217}\n" },
                .{ "SELECT x FROM $s WHERE x < 16777217 ORDER BY x", "{\"x\":1}\n{\"x\":2.5}\n{\"x\":16777216}\n" },
                .{ "SELECT x FROM $s WHERE x IN (16777217, 2.5) ORDER BY x", "{\"x\":2.5}\n{\"x\":16777217}\n" },
                .{ "SELECT x FROM $s GROUP BY x HAVING x = 16777217", "{\"x\":16777217}\n" },
            }) |case| {
                const sql = try std.mem.replaceOwned(u8, a, case[0], "$s", sub);
                errdefer std.debug.print("{s}\n", .{sql});
                try t.expectEqualStrings(case[1], try runJsonl(a, sql, 1));
            }
            if (pair.has_big) {
                for ([_][]const u8{
                    "SELECT x FROM $s WHERE x = 999999999999999",
                    "SELECT x FROM $s WHERE x IN (999999999999999)",
                    "SELECT x FROM $s GROUP BY x HAVING x = 999999999999999",
                }) |q| {
                    const sql = try std.mem.replaceOwned(u8, a, q, "$s", sub);
                    try t.expectEqualStrings("{\"x\":999999999999999}\n", try runJsonl(a, sql, 1));
                }
            }
        }
    }
    // EXCEPT, 3-way union, and bare NULL + FLOAT16 + BIGINT also widen to DOUBLE.
    for ([_][]const u8{
        "SELECT x FROM (SELECT x FROM '$i' EXCEPT SELECT x FROM '$h') s WHERE x = 16777217",
        "SELECT x FROM (SELECT x FROM '$h' UNION ALL SELECT x FROM '$h' UNION ALL SELECT x FROM '$i') s " ++
            "WHERE x = 16777217",
        "SELECT x FROM (SELECT NULL AS x FROM '$h' UNION ALL SELECT x FROM '$h' UNION ALL SELECT x FROM '$i') s " ++
            "WHERE x = 16777217",
    }) |tpl| {
        const s1 = try std.mem.replaceOwned(u8, a, tpl, "$h", f16_p);
        const sql = try std.mem.replaceOwned(u8, a, s1, "$i", i64_p);
        try t.expectEqualStrings("{\"x\":16777217}\n", try runJsonl(a, sql, 1));
    }
}

test "engine types: isnan across types, clauses, refusals, and FLOAT16 row-group pruning" {
    const t = std.testing;
    const footer_tools = @import("read/footer_tools.zig");
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const pnan = std.math.nan(f64);
    const nnan = -std.math.nan(f64);
    const pinf = std.math.inf(f64);
    const ninf = -std.math.inf(f64);
    // 6 rows: finite, +nan, -nan, +inf, -inf, NULL (bit 5 cleared).
    const valid: u64 = 0b011111;
    const fields = [_]C.Field{
        .{ .name = "id", .meaning = .int64, .nullable = false },
        .{ .name = "f", .meaning = C.Meaning.float32, .nullable = true },
        .{ .name = "d", .meaning = C.Meaning.float64, .nullable = true },
        .{ .name = "h", .meaning = C.Meaning.float16, .nullable = true },
        .{ .name = "i", .meaning = C.Meaning.int32, .nullable = true },
        .{ .name = "u", .meaning = C.Meaning.uint64, .nullable = true },
        .{ .name = "dec", .meaning = .{ .decimal = .{ .precision = 10, .scale = 2 } }, .nullable = true },
        .{ .name = "s", .meaning = .text, .nullable = true },
        .{ .name = "b", .meaning = .boolean, .nullable = true },
        .{ .name = "dt", .meaning = .date, .nullable = true },
    };
    const ids = [_]i64{ 0, 1, 2, 3, 4, 5 };
    const flts = [_]f64{ 1.5, pnan, nnan, pinf, ninf, 0.0 };
    const ints = [_]i64{ 1, 2, 3, 4, 5, 0 };
    const u64s = [_]i128{ 1, 2, 3, 4, 5, 0 };
    const decs = [_]i64{ 150, 250, 350, 450, 550, 0 };
    const strs = [_]C.Text{ "a", "nan", "-nan", "inf", "1.0", "" };
    const bools = [_]bool{ true, false, true, false, true, false };
    const dts = [_]i64{ 19000, 19001, 19002, 19003, 19004, 0 };
    try writeParquetFile(a, tmp.dir, "isnan.parquet", &fields, .{
        .len = 6,
        .columns = &.{
            .{ .data = .{ .int = &ids } },
            .{ .data = .{ .double = &flts }, .valid = &.{valid} },
            .{ .data = .{ .double = &flts }, .valid = &.{valid} },
            .{ .data = .{ .double = &flts }, .valid = &.{valid} },
            .{ .data = .{ .int = &ints }, .valid = &.{valid} },
            .{ .data = .{ .wide = &u64s }, .valid = &.{valid} },
            .{ .data = .{ .int = &decs }, .valid = &.{valid} },
            .{ .data = .{ .bytes = &strs }, .valid = &.{valid} },
            .{ .data = .{ .boolean = &bools }, .valid = &.{valid} },
            .{ .data = .{ .int = &dts }, .valid = &.{valid} },
        },
    });
    const path = try tmp.dir.realPathFileAlloc(futex_io, "isnan.parquet", a);

    for ([_][2][]const u8{
        // SELECT across FLOAT, DOUBLE, FLOAT16, INT, UBIGINT, DECIMAL, NULL literal.
        .{
            "SELECT id, isnan(f) AS nf, isnan(d) AS nd, isnan(h) AS nh, isnan(i) AS ni, " ++
                "isnan(u) AS nu, isnan(dec) AS nc, isnan(NULL) AS nn FROM '$p' ORDER BY id",
            "{\"id\":0,\"nf\":false,\"nd\":false,\"nh\":false,\"ni\":false,\"nu\":false,\"nc\":false,\"nn\":null}\n" ++
                "{\"id\":1,\"nf\":true,\"nd\":true,\"nh\":true,\"ni\":false,\"nu\":false,\"nc\":false,\"nn\":null}\n" ++
                "{\"id\":2,\"nf\":true,\"nd\":true,\"nh\":true,\"ni\":false,\"nu\":false,\"nc\":false,\"nn\":null}\n" ++
                "{\"id\":3,\"nf\":false,\"nd\":false,\"nh\":false,\"ni\":false,\"nu\":false,\"nc\":false,\"nn\":null}\n" ++
                "{\"id\":4,\"nf\":false,\"nd\":false,\"nh\":false,\"ni\":false,\"nu\":false,\"nc\":false,\"nn\":null}\n" ++
                "{\"id\":5,\"nf\":null,\"nd\":null,\"nh\":null,\"ni\":null,\"nu\":null,\"nc\":null,\"nn\":null}\n",
        },
        // WHERE isnan / WHERE NOT isnan across FLOAT, DOUBLE, FLOAT16, INT, UBIGINT, DECIMAL.
        .{ "SELECT id FROM '$p' WHERE isnan(f) ORDER BY id", "{\"id\":1}\n{\"id\":2}\n" },
        .{ "SELECT id FROM '$p' WHERE isnan(d) ORDER BY id", "{\"id\":1}\n{\"id\":2}\n" },
        .{ "SELECT id FROM '$p' WHERE isnan(h) ORDER BY id", "{\"id\":1}\n{\"id\":2}\n" },
        .{ "SELECT id FROM '$p' WHERE NOT isnan(d) ORDER BY id", "{\"id\":0}\n{\"id\":3}\n{\"id\":4}\n" },
        .{ "SELECT id FROM '$p' WHERE isnan(d) = false ORDER BY id", "{\"id\":0}\n{\"id\":3}\n{\"id\":4}\n" },
        .{ "SELECT id FROM '$p' WHERE isnan(i) ORDER BY id", "" },
        .{ "SELECT id FROM '$p' WHERE NOT isnan(i) ORDER BY id", "{\"id\":0}\n{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n{\"id\":4}\n" },
        .{ "SELECT id FROM '$p' WHERE NOT isnan(u) ORDER BY id", "{\"id\":0}\n{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n{\"id\":4}\n" },
        .{ "SELECT id FROM '$p' WHERE NOT isnan(dec) ORDER BY id", "{\"id\":0}\n{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n{\"id\":4}\n" },
        // CASE, aggregates, FILTER (WHERE ...), GROUP BY, HAVING, QUALIFY, and JOIN.
        .{
            "SELECT sum(CASE WHEN isnan(d) THEN 1 ELSE 0 END) AS n_case, " ++
                "count(*) FILTER (WHERE isnan(f)) AS n_filt, " ++
                "bool_or(isnan(h)) AS any_nan, bool_and(isnan(h)) AS all_nan FROM '$p'",
            "{\"n_case\":2,\"n_filt\":2,\"any_nan\":true,\"all_nan\":false}\n",
        },
        .{
            "SELECT isnan(d) AS k, count(*) AS n FROM '$p' GROUP BY isnan(d) ORDER BY k NULLS LAST",
            "{\"k\":false,\"n\":3}\n{\"k\":true,\"n\":2}\n{\"k\":null,\"n\":1}\n",
        },
        .{
            "SELECT id % 2 AS g FROM '$p' GROUP BY id % 2 HAVING isnan(avg(d)) ORDER BY g",
            "{\"g\":0}\n{\"g\":1}\n",
        },
        .{
            "SELECT id FROM '$p' QUALIFY row_number() OVER (ORDER BY id) <= 4 AND NOT isnan(d) ORDER BY id",
            "{\"id\":0}\n{\"id\":3}\n",
        },
        .{
            "SELECT a.id FROM '$p' a JOIN '$p' b ON a.id = b.id AND isnan(a.d) ORDER BY a.id",
            "{\"id\":1}\n{\"id\":2}\n",
        },
        .{
            "SELECT a.id, b.id AS bid FROM '$p' a JOIN '$p' b ON isnan(a.d) = isnan(b.h) " ++
                "WHERE a.id = 1 AND b.id <= 2 ORDER BY b.id",
            "{\"id\":1,\"bid\":1}\n{\"id\":1,\"bid\":2}\n",
        },
    }) |case| {
        const sql = try std.mem.replaceOwned(u8, a, case[0], "$p", path);
        errdefer std.debug.print("{s}\n", .{sql});
        try t.expectEqualStrings(case[1], try runJsonl(a, sql, 2));
    }

    // Refused non-numeric types and bad arity (matching DuckDB 2.0.1).
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "SELECT isnan(s) FROM '$p'", .err = error.TypeMismatch },
        .{ .sql = "SELECT isnan('nan') FROM '$p'", .err = error.TypeMismatch },
        .{ .sql = "SELECT isnan(b) FROM '$p'", .err = error.TypeMismatch },
        .{ .sql = "SELECT isnan(dt) FROM '$p'", .err = error.TypeMismatch },
        .{ .sql = "SELECT isnan(CAST(NULL AS VARCHAR)) FROM '$p'", .err = error.TypeMismatch },
        .{ .sql = "SELECT id FROM '$p' WHERE isnan(s)", .err = error.TypeMismatch },
        .{ .sql = "SELECT isnan(d, f) FROM '$p'", .err = error.WrongArity },
        .{ .sql = "SELECT isnan() FROM '$p'", .err = error.WrongArity },
    }) |bad| {
        const sql = try std.mem.replaceOwned(u8, a, bad.sql, "$p", path);
        try t.expectError(bad.err, runJsonl(a, sql, 1));
    }

    // FLOAT16 row-group pruning: missing nan_count with finite [min, max] must NOT skip a NaN row group,
    // while nan_count = 0 skips on WHERE isnan(h) and all-NULL skips on both.
    const h_fields = [_]C.Field{
        .{ .name = "id", .meaning = .int64, .nullable = false },
        .{ .name = "h", .meaning = C.Meaning.float16, .nullable = true },
    };
    const ps = try parquet_out.ParquetSink.init(a, &h_fields, null);
    defer ps.deinit();
    ps.options.cuts = .{ .rows = 2 };
    const sink = ps.sink();
    // RG 0: no NaN (nan_count = 0); RG 1: 3.0 and -nan (nan_count stripped to null); RG 2: all NULL.
    try sink.write(sink.ctx, .{ .tile = .{ .len = 2, .columns = &.{
        .{ .data = .{ .int = &.{ 10, 11 } } },
        .{ .data = .{ .double = &.{ 1.0, 2.0 } }, .valid = &.{0b11} },
    } } });
    try sink.write(sink.ctx, .{ .tile = .{ .len = 2, .columns = &.{
        .{ .data = .{ .int = &.{ 20, 21 } } },
        .{ .data = .{ .double = &.{ 3.0, nnan } }, .valid = &.{0b11} },
    } } });
    try sink.write(sink.ctx, .{ .tile = .{ .len = 2, .columns = &.{
        .{ .data = .{ .int = &.{ 30, 31 } } },
        .{ .data = .{ .double = &.{ 0.0, 0.0 } }, .valid = &.{0b00} },
    } } });
    try sink.commit(sink.ctx);
    var meta = try metadata.open(a, ps.committed);
    try t.expectEqual(@as(usize, 3), meta.row_groups.items.len);
    meta.row_groups.items[0].columns.items[1].meta_data.?.statistics.?.nan_count = 0;
    meta.row_groups.items[1].columns.items[1].meta_data.?.statistics.?.nan_count = null;
    const h_bytes = try footer_tools.refooted(a, ps.committed, "", &meta);
    try tmp.dir.writeFile(futex_io, .{ .sub_path = "f16_rg.parquet", .data = h_bytes });
    const h_path = try tmp.dir.realPathFileAlloc(futex_io, "f16_rg.parquet", a);

    // WHERE isnan(h) skips RG 0 (nan_count = 0) and RG 2 (all-NULL), scans only RG 1 (2 rows), finds id = 21 (also with --trust-stats).
    for ([_]bool{ false, true }) |trust_stats| {
        var q: Query = undefined;
        const sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE isnan(h) ORDER BY id", .{h_path});
        try q.init(t.allocator, sql, .{ .workers = 1, .trust_stats = trust_stats }, null, null);
        defer q.deinit();
        var out = std.Io.Writer.Allocating.init(a);
        var js = jsonl.Sink.init(q.schema(), &out.writer, null);
        const ran = try q.runInto(t.allocator, js.sink(), true);
        try t.expectEqualStrings("{\"id\":21}\n", out.written());
        try t.expectEqual(@as(u64, 2), ran.summary.rows_scanned);
    }
    // WHERE NOT isnan(h) skips only RG 2 (all-NULL), finds 10, 11, 20.
    {
        var q: Query = undefined;
        const sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE NOT isnan(h) ORDER BY id", .{h_path});
        try q.init(t.allocator, sql, .{ .workers = 1 }, null, null);
        defer q.deinit();
        var out = std.Io.Writer.Allocating.init(a);
        var js = jsonl.Sink.init(q.schema(), &out.writer, null);
        const ran = try q.runInto(t.allocator, js.sink(), true);
        try t.expectEqualStrings("{\"id\":10}\n{\"id\":11}\n{\"id\":20}\n", out.written());
        try t.expectEqual(@as(u64, 4), ran.summary.rows_scanned);
    }
}

test "engine types: three-state writer trust (unknown vs defective zpq < 0.7.2, --trust-stats, copy)" {
    const t = std.testing;
    const thrift = @import("../core/thrift.zig");
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Base file with 2 rows (row 0 present, row 1 NULL) across signed int, date, float, uint32, text.
    try writeParquetFile(a, tmp.dir, "base.parquet", &.{
        .{ .name = "i", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "d", .meaning = .date, .nullable = true },
        .{ .name = "f", .meaning = C.Meaning.float64, .nullable = true },
        .{ .name = "u", .meaning = .{ .int = .{ .bits = 32, .signed = false } }, .nullable = true },
        .{ .name = "s", .meaning = .text, .nullable = true },
    }, .{ .len = 2, .columns = &.{
        .{ .data = .{ .int = &.{ 10, 0 } }, .valid = &.{0b01} },
        .{ .data = .{ .int = &.{ 100, 0 } }, .valid = &.{0b01} },
        .{ .data = .{ .double = &.{ 1.5, 0.0 } }, .valid = &.{0b01} },
        .{ .data = .{ .int = &.{ 10, 0 } }, .valid = &.{0b01} },
        .{ .data = .{ .bytes = &.{ "alpha", "" } }, .valid = &.{0b01} },
    } });
    const base_p = try tmp.dir.realPathFileAlloc(futex_io, "base.parquet", a);
    const base_bytes = try @import("../local_fs.zig").readFile(a, base_p);
    const old_footer = try metadata.footerOf(base_bytes);
    const body = base_bytes[0 .. base_bytes.len - old_footer.len - 8];

    // Lying bounds outside row 0 and lying null_count = 0 (with nan_count = 0 on f).
    const lie_i = std.mem.toBytes(std.mem.nativeToLittle(i64, 100));
    const lie_d = std.mem.toBytes(std.mem.nativeToLittle(i32, 200));
    const lie_f = std.mem.toBytes(std.mem.nativeToLittle(u64, @bitCast(@as(f64, 9.0))));
    const lie_u = std.mem.toBytes(std.mem.nativeToLittle(u32, 99));
    const stamp = struct {
        fn write(
            aa: std.mem.Allocator,
            dir: std.Io.Dir,
            name: []const u8,
            b: []const u8,
            f_bytes: []const u8,
            by: []const u8,
            li: []const u8,
            ld: []const u8,
            lf: []const u8,
            lu: []const u8,
        ) ![]u8 {
            var m = try metadata.openFooter(aa, f_bytes);
            m.created_by = by;
            const cols = m.row_groups.items[0].columns.items;
            const lies = [_][]const u8{ li, ld, lf, lu, "zzz" };
            for (cols, lies, 0..) |*col, lie, idx| {
                col.meta_data.?.statistics = .{
                    .min_value = lie,
                    .max_value = lie,
                    .null_count = 0,
                    .nan_count = if (idx == 2) 0 else null,
                };
            }
            var fw = thrift.Writer.init(aa);
            try m.write(&fw);
            const flen = std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(fw.bytes().len)));
            const out = try std.mem.concat(aa, u8, &.{ b, fw.bytes(), &flen, "PAR1" });
            try dir.writeFile(futex_io, .{ .sub_path = name, .data = out });
            return try dir.realPathFileAlloc(futex_io, name, aa);
        }
    }.write;

    const unk_p = try stamp(
        a,
        tmp.dir,
        "photon.parquet",
        body,
        old_footer,
        "parquet-mr compatible Photon version 0.2 (build 19.2)",
        &lie_i,
        &lie_d,
        &lie_f,
        &lie_u,
    );
    const old_p = try stamp(
        a,
        tmp.dir,
        "zpq071.parquet",
        body,
        old_footer,
        "zpq version 0.7.1",
        &lie_i,
        &lie_d,
        &lie_f,
        &lie_u,
    );

    const def: @import("choose.zig").Settings = .{ .workers = 1 };
    const trust: @import("choose.zig").Settings = .{ .workers = 1, .trust_stats = true };
    const scan: @import("choose.zig").Settings = .{ .workers = 1, .scan_all = true };
    const Case = struct { q: []const u8, unk: [3][]const u8, old: [3][]const u8 };
    const z0 = "{\"n\":0}\n";
    const z1 = "{\"n\":1}\n";
    const cases = [_]Case{
        // Signed int and date: believed on unknown; ignored by default on zpq 0.7.1, believed under --trust-stats.
        .{ .q = "SELECT count(*) AS n FROM '$f' WHERE i = 10", .unk = .{ z0, z0, z1 }, .old = .{ z1, z0, z1 } },
        .{
            .q = "SELECT count(*) AS n FROM '$f' WHERE d = DATE '1970-04-11'",
            .unk = .{ z0, z0, z1 },
            .old = .{ z1, z0, z1 },
        },
        // Float: ignored by default on unknown and zpq 0.7.1, believed under --trust-stats.
        .{ .q = "SELECT count(*) AS n FROM '$f' WHERE f = 1.5", .unk = .{ z1, z0, z1 }, .old = .{ z1, z0, z1 } },
        // Unsigned int and string: believed on unknown; ignored by default on zpq 0.7.1, believed under --trust-stats.
        .{ .q = "SELECT count(*) AS n FROM '$f' WHERE u = 10", .unk = .{ z0, z0, z1 }, .old = .{ z1, z0, z1 } },
        .{ .q = "SELECT count(*) AS n FROM '$f' WHERE s = 'alpha'", .unk = .{ z0, z0, z1 }, .old = .{ z1, z0, z1 } },
        // NULL counts: ignored by default on unknown and zpq 0.7.1, believed under --trust-stats.
        .{ .q = "SELECT count(*) AS n FROM '$f' WHERE i IS NULL", .unk = .{ z1, z0, z1 }, .old = .{ z1, z0, z1 } },
        .{ .q = "SELECT count(*) AS n FROM '$f' WHERE f IS NULL", .unk = .{ z1, z0, z1 }, .old = .{ z1, z0, z1 } },
    };
    for (cases) |c| {
        for ([_]struct { path: []const u8, wants: [3][]const u8 }{
            .{ .path = unk_p, .wants = c.unk },
            .{ .path = old_p, .wants = c.old },
        }) |file| {
            const sql = try std.mem.replaceOwned(u8, a, c.q, "$f", file.path);
            for ([_]@import("choose.zig").Settings{ def, trust, scan }, file.wants) |set, want| {
                try t.expectEqualStrings(want, try runJsonlWith(a, sql, set));
            }
        }
    }

    // Two writers in one query, whichever comes first: each file goes by its own rules, and each query by its settings.
    for ([_][2][]const u8{ .{ unk_p, "one-1" }, .{ old_p, "one-2" }, .{ old_p, "two-1" }, .{ unk_p, "two-2" } }) |f| {
        const bytes = try @import("../local_fs.zig").readFile(a, f[0]);
        try tmp.dir.writeFile(futex_io, .{ .sub_path = f[1], .data = bytes });
    }
    const dir = try tmp.dir.realPathFileAlloc(futex_io, ".", a);
    for ([_][]const u8{ "one-*", "two-*" }) |names| for (cases) |c| {
        const sql = try std.mem.replaceOwned(u8, a, c.q, "$f", try std.fs.path.join(a, &.{ dir, names }));
        for ([_]usize{ 0, 1, 0, 2, 1 }) |i| {
            const set = ([_]@import("choose.zig").Settings{ def, trust, scan })[i];
            var n: usize = 0;
            for ([_][3][]const u8{ c.unk, c.old }) |wants| n += @intFromBool(std.mem.eql(u8, wants[i], z1));
            const want = try std.fmt.allocPrint(a, "{{\"n\":{d}}}\n", .{n});
            try t.expectEqualStrings(want, try runJsonlWith(a, sql, set));
        }
    };

    // Copying an unknown writer (even under --trust-stats) or zpq 0.7.1 must never launder unproven/defective stats.
    // A plain single-source copy without recompression keeps the original writer's name and its bounds on unknown
    // writers; recompression under zpq version 0.7.2 strips all carried claims from non-proven chunks (even with
    // --trust-stats), and zpq 0.7.1 strips all columns everywhere.
    for ([_]struct { path: []const u8, by: []const u8, plain_keeps_bounds: bool }{
        .{ .path = unk_p, .by = "parquet-mr compatible Photon version 0.2 (build 19.2)", .plain_keeps_bounds = true },
        .{ .path = old_p, .by = "zpq version 0.7.1", .plain_keeps_bounds = false },
    }) |cp| {
        for ([_]?schema.CompressionCodec{ null, .ZSTD }) |codec| {
            const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{cp.path});
            var q: Query = undefined;
            try q.init(a, sql, .{ .workers = 1, .copies = true, .trust_stats = true }, null, null);
            defer q.deinit();
            const ps = try parquet_out.ParquetSink.init(a, q.schema(), q.parquetLayout());
            defer ps.deinit();
            ps.options.codec = codec;
            _ = try q.run(a, ps.sink());
            var out_meta = try metadata.open(a, ps.committed);
            defer out_meta.deinit(a);
            try t.expectEqualStrings(if (codec == null) cp.by else schema.ZPQ_CREATED_BY, out_meta.created_by.?);
            const cols = out_meta.row_groups.items[0].columns.items;
            const keeps = codec == null and cp.plain_keeps_bounds;
            for (cols, 0..) |col, ci| {
                try t.expect(col.column_index_offset == null);
                if (keeps and ci != 2) {
                    try t.expect(col.meta_data.?.statistics != null);
                    try t.expect(col.meta_data.?.statistics.?.null_count == null);
                } else {
                    try t.expect(col.meta_data.?.statistics == null);
                    if (codec != null) try t.expect(col.meta_data.?.encoding_stats == null);
                }
            }
        }
    }

    // Merging an unknown writer or zpq 0.7.1 with a proven writer signs zpq version 0.7.2, stripping all carried
    // claims from the non-proven row group (even under --trust-stats) while keeping the proven row group's intact.
    const pro_p = try stamp(
        a,
        tmp.dir,
        "arrow27.parquet",
        body,
        old_footer,
        "parquet-cpp-arrow version 27.0.0",
        &lie_i,
        &lie_d,
        &lie_f,
        &lie_u,
    );
    for ([_][]const u8{ unk_p, old_p }) |first_p| {
        var q: Query = undefined;
        try q.initSource(
            a,
            .{ .flags = .{ .inputs = &.{ first_p, pro_p } } },
            null,
            .{ .workers = 1, .copies = true, .trust_stats = true },
            null,
            null,
        );
        defer q.deinit();
        const ps = try parquet_out.ParquetSink.init(a, q.schema(), q.parquetLayout());
        defer ps.deinit();
        _ = try q.run(a, ps.sink());
        var out_meta = try metadata.open(a, ps.committed);
        defer out_meta.deinit(a);
        try t.expectEqualStrings(schema.ZPQ_CREATED_BY, out_meta.created_by.?);
        try t.expectEqual(@as(usize, 2), out_meta.row_groups.items.len);
        for (out_meta.row_groups.items[0].columns.items) |col| {
            try t.expect(col.meta_data.?.statistics == null);
            try t.expect(col.meta_data.?.encoding_stats == null);
            try t.expect(col.column_index_offset == null);
        }
        for (out_meta.row_groups.items[1].columns.items) |col| {
            try t.expect(col.meta_data.?.statistics != null);
        }
    }

    // Filtered whole-RG copy of zpq 0.7.1 under --trust-stats (where `i >= 0` matches the lying bounds [100, 200]
    // so the row group passes whole) strips all carried claims so no filtered output can carry old zpq stats under
    // zpq 0.7.2's name (even if another row group in the same query were encoded).
    {
        const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}' WHERE i >= 0", .{old_p});
        var q: Query = undefined;
        try q.init(a, sql, .{ .workers = 1, .copies = true, .trust_stats = true }, null, null);
        defer q.deinit();
        const ps = try parquet_out.ParquetSink.init(a, q.schema(), q.parquetLayout());
        defer ps.deinit();
        _ = try q.run(a, ps.sink());
        var out_meta = try metadata.open(a, ps.committed);
        defer out_meta.deinit(a);
        try t.expectEqualStrings("zpq version 0.7.1", out_meta.created_by.?);
        for (out_meta.row_groups.items[0].columns.items) |col| {
            try t.expect(col.meta_data.?.statistics == null);
            try t.expect(col.meta_data.?.encoding_stats == null);
            try t.expect(col.column_index_offset == null);
        }
    }
}
