//! Row groups that are passed over because their floating-point values were looked through for a NaN.
const std = @import("std");
const t = std.testing;
const C = @import("../contract.zig");
const query = @import("../query.zig");
const parquet = @import("../output/parquet.zig");
const schema = @import("../../core/schema.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const thrift = @import("../../core/thrift.zig");
const tools = @import("footer_tools.zig");
const counts = @import("counts.zig");

const Bits = @FieldType(@import("../../core/types.zig").Meaning, "float");
const Codec = schema.CompressionCodec;
const each = 1000;
/// The values of three row groups: low ones, low ones with a NaN at the end, and high ones. Every third is NULL if any
/// may be. With few different ones they are in a dictionary.
fn value(n: usize, few: bool) f64 {
    if (n == 2 * each - 1) return -std.math.nan(f64);
    const low: f64 = @floatFromInt(if (few) n % 7 else n % each);
    return if (n < 2 * each) low else low + 5000;
}

fn write(a: std.mem.Allocator, bits: Bits, nullable: bool, few: bool, codec: Codec, counted: bool) ![]const u8 {
    const field: C.Field = .{ .name = "d", .meaning = .{ .float = bits }, .nullable = nullable };
    const made = try parquet.ParquetSink.init(a, &.{field}, null);
    made.options = .{ .codec = codec, .cuts = .{ .rows = each } };
    const sink = made.sink();
    for (0..3) |group| {
        var values: [each]f64 = undefined;
        var valid: [(each + 63) / 64]u64 = @splat(0);
        for (&values, group * each..) |*one, n| one.* = value(n, few);
        for (0..each) |i| valid[i / 64] |= @as(u64, @intFromBool(i % 3 != 1)) << @intCast(i % 64);
        const column: C.Column = .{ .data = .{ .double = &values }, .valid = if (nullable) &valid else &.{} };
        try sink.write(sink.ctx, .{ .tile = .{ .len = each, .columns = &.{column} } });
    }
    try sink.commit(sink.ctx);
    // Most writers don't count them.
    var meta = try metadata.open(a, made.committed);
    try t.expectEqual(3, meta.row_groups.items.len);
    if (!counted) for (meta.row_groups.items) |*rg| {
        rg.columns.items[0].meta_data.?.statistics.?.nan_count = null;
    };
    return tools.refooted(a, made.committed, "", &meta);
}

/// Give the file at `path` these `bytes`. Asking it for high values has to fail as reading everything does: its first row
/// group has low ones and some damage, which isn't to be passed over as free of NaN.
fn expectDamageSeen(a: std.mem.Allocator, dir: std.Io.Dir, path: []const u8, bytes: []const u8) !void {
    try dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = bytes });
    const sql = try std.fmt.allocPrint(a, "SELECT count(*) FROM '{s}' WHERE d > 2000", .{path});
    var errs: [2]?anyerror = @splat(null);
    for (&errs, [_]bool{ false, true }) |*err, all| {
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 1, .scan_all = all }, null, null);
        defer q.deinit();
        var out: std.Io.Writer.Allocating = .init(a);
        var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        _ = q.run(t.allocator, sink.sink()) catch |e| {
            err.* = e;
        };
    }
    try t.expect(errs[1] != null);
    try t.expectEqual(errs[1], errs[0]);
}

test "engine read: values that aren't all there are no proof that none is a NaN" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/x.parquet", .{tmp.sub_path});
    for ([_]enum { footer, page, codes, last_code }{ .footer, .page, .codes, .last_code }) |short| {
        errdefer std.debug.print("{t}\n", .{short});
        const coded = short == .codes or short == .last_code;
        const bytes = try a.dupe(u8, try write(a, .f64, false, coded, .UNCOMPRESSED, false));
        var meta = try metadata.open(a, bytes);
        const rg = &meta.row_groups.items[0];
        const chunk = &rg.columns.items[0];
        const cm = &chunk.meta_data.?;
        inline for (.{ "offset_index_offset", "offset_index_length", "column_index_offset", "column_index_length" }) |name| {
            @field(chunk, name) = null;
        }
        // Without it nobody looks at the dictionary alone.
        cm.encoding_stats = null;
        const page = bytes[@intCast(cm.data_page_offset)..];
        var in: thrift.Reader = .init(page);
        var header: schema.PageHeader = try .read(&in);
        switch (short) {
            // The footer says one row more than there are, and then the page says so too.
            .footer, .page => {
                meta.num_rows += 1;
                rg.num_rows += 1;
                cm.num_values += 1;
                if (short == .page) {
                    if (header.data_page_header) |*h| h.num_values += 1;
                    if (header.data_page_header_v2) |*h| {
                        h.num_values += 1;
                        h.num_rows += 1;
                    }
                }
            },
            // The last byte of the codes is missing.
            .codes => {
                header.compressed_page_size -= 1;
                header.uncompressed_page_size -= 1;
                cm.total_compressed_size -= 1;
                cm.total_uncompressed_size -= 1;
            },
            // Seven values take three bits, so there is a code too many.
            .last_code => {
                try t.expectEqual(3, page[in.pos]);
                page[in.pos + 3] = 0xff;
            },
        }
        var out: thrift.Writer = .init(a);
        try header.write(&out);
        try t.expectEqual(in.pos, out.bytes().len);
        @memcpy(page[0..in.pos], out.bytes());
        try expectDamageSeen(a, tmp.dir, path, try tools.refooted(a, bytes, "", &meta));
    }
}

test "engine read: a row group is passed over once it is seen that no NaN is in it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/x.parquet", .{tmp.sub_path});
    const Case = struct { where: []const u8, spared: u64 };
    const cases = [_]Case{
        // The NaN is above every number, so it stays with its row group.
        .{ .where = "d > 2000", .spared = 1 },
        .{ .where = "d >= 2000 AND d IS NOT NULL", .spared = 1 },
        .{ .where = "d > 9000", .spared = 2 },
        .{ .where = "isnan(d)", .spared = 2 },
        .{ .where = "NOT isnan(d)", .spared = 0 },
        // Here the footer is enough.
        .{ .where = "d < -1", .spared = 0 },
        .{ .where = "d < 2000", .spared = 0 },
        .{ .where = "d > -1", .spared = 0 },
    };
    for ([_]Bits{ .f64, .f32 }) |bits| for ([_]bool{ false, true }) |nullable| for ([_]bool{ false, true }) |few| {
        for ([_]Codec{ .UNCOMPRESSED, .SNAPPY }) |codec| for ([_]bool{ false, true }) |counted| {
            const bytes = try write(a, bits, nullable, few, codec, counted);
            try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = bytes });
            for (cases) |case| {
                const how = .{ bits, nullable, few, codec, counted, case.where };
                errdefer std.debug.print("{t} nullable {} few {} {t} counted {}: {s}\n", how);
                var rows: [2]u64 = undefined;
                for (&rows, [_]bool{ false, true }) |*n, all| {
                    var q: query.Query = undefined;
                    const select = "SELECT count(*) AS n, sum(d) AS s FROM '{s}' WHERE {s}";
                    const sql = try std.fmt.allocPrint(a, select, .{ path, case.where });
                    try q.init(t.allocator, sql, .{ .workers = 2, .scan_all = all }, null, null);
                    defer q.deinit();
                    var out: std.Io.Writer.Allocating = .init(a);
                    var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
                    _ = counts.take(.ruled_out_by_nan);
                    const scanned = (try q.runInto(t.allocator, sink.sink(), true)).summary.rows_scanned;
                    n.* = std.hash.Wyhash.hash(0, out.written());
                    const looks = !all and !counted and codec == .UNCOMPRESSED;
                    const spared: u64 = if (looks) case.spared else 0;
                    try t.expectEqual(spared, counts.take(.ruled_out_by_nan));
                    // Nobody goes through their rows after that.
                    try t.expect(scanned <= (3 - spared) * each);
                }
                try t.expectEqual(rows[1], rows[0]);
            }
        };
    };
}

const Fixture = @import("remote_tests.zig").Fixture;
const read = @import("../read.zig");
const remote = @import("remote.zig");
const none = @import("tiles_tests.zig").none;
const groups = 12;

/// Row groups as above, over and over: `d`, and `v` with values that don't pack.
fn writeTwo(a: std.mem.Allocator, bits: Bits, nullable: bool, few: bool, codec: Codec) ![]const u8 {
    const fields = [_]C.Field{
        .{ .name = "d", .meaning = .{ .float = bits }, .nullable = nullable },
        .{ .name = "v", .meaning = .int64, .nullable = false },
    };
    const made = try parquet.ParquetSink.init(a, &fields, null);
    made.options = .{ .codec = codec, .cuts = .{ .rows = each } };
    const sink = made.sink();
    var random: std.Random.DefaultPrng = .init(7);
    for (0..groups) |group| {
        var values: [each]f64 = undefined;
        var others: [each]i64 = undefined;
        var valid: [(each + 63) / 64]u64 = @splat(0);
        for (&values, &others, group % 3 * each..) |*one, *other, n| {
            one.* = value(n, few);
            other.* = random.random().int(i32);
        }
        for (0..each) |i| valid[i / 64] |= @as(u64, @intFromBool(i % 3 != 1)) << @intCast(i % 64);
        const columns = [_]C.Column{
            .{ .data = .{ .double = &values }, .valid = if (nullable) &valid else &.{} },
            .{ .data = .{ .int = &others }, .valid = &.{} },
        };
        try sink.write(sink.ctx, .{ .tile = .{ .len = each, .columns = &columns } });
    }
    try sink.commit(sink.ctx);
    var meta = try metadata.open(a, made.committed);
    try t.expectEqual(groups, meta.row_groups.items.len);
    for (meta.row_groups.items) |*rg| rg.columns.items[0].meta_data.?.statistics.?.nan_count = null;
    return tools.refooted(a, made.committed, "", &meta);
}

const Took = struct { text: []const u8, gets: u32, bytes: u64 };

/// What `sql` says of the object. With `least` as large as can be, everything is asked for at once.
fn ask(a: std.mem.Allocator, f: *Fixture, sql: []const u8, least: usize, workers: usize, memory: usize) !Took {
    remote.least_spared_here = least;
    defer remote.least_spared_here = 64 << 10;
    const gets, const bytes = .{ f.server.gets, f.server.get_bytes };
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true, .memory = memory }, &f.transport, null);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return .{ .text = out.written(), .gets = f.server.gets - gets, .bytes = f.server.get_bytes - bytes };
}
const off = std.math.maxInt(usize);
/// A plan without requests ahead of time never looks at a column first.
const window: C.Window = .{ .bytes = 64 << 10, .segments = 8, .jobs = 2 };

test "engine read: of a remote row group that only a NaN can save the filter's column comes first" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const third = groups / 3;
    const Case = struct { where: []const u8, first: u64, spared: u64 };
    const cases = [_]Case{
        .{ .where = "d > 2000", .first = 2 * third, .spared = third },
        .{ .where = "d >= 2000 AND v > 0", .first = 2 * third, .spared = third },
        .{ .where = "d > 9000", .first = groups, .spared = 2 * third },
        .{ .where = "isnan(d)", .first = groups, .spared = 2 * third },
        .{ .where = "NOT isnan(d)", .first = 0, .spared = 0 },
        // Here the footer is enough, or it leaves rows whatever is in them.
        .{ .where = "d < -1", .first = 0, .spared = 0 },
        .{ .where = "d < 2000", .first = 0, .spared = 0 },
        .{ .where = "d > -1", .first = 0, .spared = 0 },
        .{ .where = "v > 2000", .first = 0, .spared = 0 },
    };
    for ([_]Bits{ .f64, .f32 }) |bits| for ([_]bool{ false, true }) |nullable| for ([_]bool{ false, true }) |few| {
        for ([_]Codec{ .UNCOMPRESSED, .SNAPPY }) |codec| {
            var f: Fixture = undefined;
            try f.serve("ci/fixtures/parquet/bloom_keys.parquet");
            defer f.deinit();
            try f.server.serveBytes("obj", try writeTwo(a, bits, nullable, few, codec));
            for (cases) |case| for ([_]usize{ 1, 3 }) |workers| {
                const how = .{ bits, nullable, few, codec, case.where, workers };
                errdefer std.debug.print("{t} nullable {} few {} {t}: {s}, {d} workers\n", how);
                const select = "SELECT count(*) AS n, sum(v) AS s, max(d) AS d FROM 's3://bkt/obj' WHERE {s}";
                const sql = try std.fmt.allocPrint(a, select, .{case.where});
                const whole = try ask(a, &f, sql, off, workers, 64 << 20);
                try t.expectEqual(0, counts.take(.column_first));
                _ = counts.take(.ruled_out_by_nan);
                _ = counts.take(.column_undecided);
                const got = try ask(a, &f, sql, 1, workers, 64 << 20);
                try t.expectEqualStrings(whole.text, got.text);
                try t.expectEqual(case.first, counts.take(.column_first));
                try t.expectEqual(case.spared, counts.take(.ruled_out_by_nan));
                try t.expectEqual(case.first - case.spared, counts.take(.column_undecided));
                // Whoever has nothing to look at asks for what he always did.
                if (case.first == 0) try t.expectEqualDeep(whole, got);
            };
        }
    };
}

test "engine read: whoever looks for a NaN first asks a store for less, and never a second time without one" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/bloom_keys.parquet");
    defer f.deinit();
    const bytes = try writeTwo(a, .f64, false, false, .UNCOMPRESSED);
    // Without the row groups that have one.
    var meta = try metadata.open(a, bytes);
    var kept: usize = 0;
    var spared: u64 = 0;
    for (meta.row_groups.items, 0..) |rg, i| if (i % 3 != 1) {
        meta.row_groups.items[kept] = rg;
        kept += 1;
        spared += @intCast(rg.columns.items[1].meta_data.?.total_compressed_size);
    };
    meta.row_groups.items.len = kept;
    meta.num_rows = @intCast(kept * each);
    try f.server.serveBytes("obj", try tools.refooted(a, bytes, "", &meta));
    const sql = "SELECT sum(v) AS s FROM 's3://bkt/obj' WHERE d > 5999.5";
    _ = counts.take(.column_undecided);
    const whole = try ask(a, &f, sql, off, 1, 64 << 20);
    const got = try ask(a, &f, sql, 1, 1, 64 << 20);
    try t.expectEqualStrings("{\"s\":null}\n", got.text);
    try t.expectEqualStrings(whole.text, got.text);
    try t.expectEqual(0, counts.take(.column_undecided));
    // Each kept row group's filter column is fetched once (2 footer GETs + 1 per group); `whole` joins touching groups.
    try t.expectEqual(2 + kept, got.gets);
    try t.expect(whole.gets < got.gets);
    try t.expectEqual(whole.bytes - spared, got.bytes);

    // Whoever wants no other column, or hardly more, asks for all at once.
    _ = counts.take(.column_first);
    const alone = "SELECT count(*) AS n FROM 's3://bkt/obj' WHERE d > 5999.5";
    try t.expectEqualDeep(try ask(a, &f, alone, off, 1, 64 << 20), try ask(a, &f, alone, 1, 1, 64 << 20));
    try t.expectEqualDeep(whole, try ask(a, &f, sql, @intCast(spared / kept + 1), 1, 64 << 20));
    try t.expectEqual(0, counts.take(.column_first));
}

test "engine read: a row group with a NaN comes whole however full the window is, and memory is no reason to lose it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/bloom_keys.parquet");
    defer f.deinit();
    try f.server.serveBytes("obj", try writeTwo(a, .f64, true, false, .SNAPPY));
    const sql = "SELECT count(*) AS n, sum(v) AS s FROM 's3://bkt/obj' WHERE d > 5500";
    const want = (try ask(a, &f, sql, off, 1, 64 << 20)).text;
    _ = counts.take(.column_undecided);
    for ([_][*:0]const u8{ "ZPQ_S3_WINDOW_KIB=8", "ZPQ_S3_WINDOW_KIB=24", "ZPQ_S3_WINDOW_KIB=40" }) |kib| {
        var env: [5:null]?[*:0]const u8 = .{ f.env[0], f.env[1], f.env[2], f.env[3], kib };
        f.transport.env = @import("../../core/system.zig").testEnv(&env);
        defer f.transport.env = @import("../../core/system.zig").testEnv(&f.env);
        for ([_]usize{ 1, 3 }) |workers| {
            errdefer std.debug.print("{s}, {d} workers\n", .{ kib, workers });
            try t.expectEqualStrings(want, (try ask(a, &f, sql, 1, workers, 64 << 20)).text);
        }
    }
    try t.expect(counts.take(.column_undecided) > 0);
    var refused: usize = 0;
    var answered: usize = 0;
    // Whether the usual way had enough with the limit before this one. At the least limit that will do, either way is
    // refused now and then, by what happens to be there at the same time, so the two aren't compared at one limit.
    var enough = false;
    var memory: usize = 16 << 10;
    while (memory <= 4 << 20) : (memory += memory / 2) {
        errdefer std.debug.print("{d} bytes\n", .{memory});
        const before = enough;
        enough = if (ask(a, &f, sql, off, 1, memory)) |_| true else |_| false;
        const got = ask(a, &f, sql, 1, 1, memory) catch |err| {
            try t.expect(!before and (err == error.ExceededMemoryBudget or err == error.OutOfMemory));
            refused += 1;
            continue;
        };
        try t.expectEqualStrings(want, got.text);
        answered += 1;
    }
    try t.expect(refused > 0 and answered > 0);
}

test "engine read: an object that is replaced between a column and the others is refused" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    remote.least_spared_here = 1;
    defer remote.least_spared_here = 64 << 10;
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/bloom_keys.parquet");
    defer f.deinit();
    const bytes = try writeTwo(a, .f64, false, false, .UNCOMPRESSED);
    try f.server.serveBytes("obj", bytes);
    const some: C.KeySet = .{ .range = .{ .double = .{ .lower = 5500, .upper = null } } };
    const cuts = [_]C.Cut{.{ .column = .{ .id = .of(0), .set = some, .keep_null = false } }};
    const p: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), .of(1) }, .window = window };
    for ([_]bool{ false, true }) |replaced| {
        const src = try read.describe(&f.transport, a, t.allocator, &f.endings, "s3://bkt/obj");
        const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 64 << 20 };
        const r = try read.open(&f.transport, lease, src, p, 1, &cuts, none, .{});
        defer r.deinit();
        defer r.close();
        // The first has no NaN, and by then all of these columns may be here. The second has one.
        try t.expect(try r.segment(0, 0));
        try t.expectEqual(null, try r.nextTile(0, .{}));
        if (replaced) try f.server.serveVersion("obj", bytes, "another");
        try t.expect(try r.segment(0, 1));
        if (replaced) {
            try t.expectError(error.SourceChanged, r.nextTile(0, .{}));
        } else try t.expect(try r.nextTile(0, .{}) != null);
    }
}

test "engine read: a look for a NaN that runs out of memory at any point says so and gives all of it back" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    remote.least_spared_here = 1;
    defer remote.least_spared_here = 64 << 10;
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/bloom_keys.parquet");
    defer f.deinit();
    try f.server.serveBytes("obj", try writeTwo(a, .f64, true, false, .SNAPPY));
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, "s3://bkt/obj");
    const some: C.KeySet = .{ .range = .{ .double = .{ .lower = 5500, .upper = null } } };
    const cuts = [_]C.Cut{.{ .column = .{ .id = .of(0), .set = some, .keep_null = false } }};
    const p: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), .of(1) }, .window = window };
    _ = counts.take(.column_undecided);
    var after: usize = 0;
    while (true) : (after += 1) {
        var short: std.testing.FailingAllocator = .init(t.allocator, .{ .fail_index = after });
        const failed: ?anyerror = if (tilesOf(&f, short.allocator(), src, p, &cuts)) null else |err| err;
        if (!short.has_induced_failure) {
            try t.expectEqual(null, failed);
            break;
        }
        if (failed) |err| try t.expectEqual(error.OutOfMemory, err);
    }
    try t.expect(after > 10 and counts.take(.column_undecided) > 0);
    // With fixed sizes, the last attempt, the memory it takes may not depend on the values.
    _ = counts.take(.column_first);
    try tilesOf(&f, t.allocator, src, .{ .source = p.source, .columns = p.columns, .window = .{} }, &cuts);
    try t.expectEqual(0, counts.take(.column_first));
}

fn tilesOf(f: *Fixture, a: std.mem.Allocator, src: C.Source, p: C.ReadPlan, cuts: []const C.Cut) !void {
    const r = try read.open(&f.transport, .{ .allocator = a, .bytes = 64 << 20 }, src, p, 1, cuts, none, .{});
    defer r.deinit();
    defer r.close();
    var i: usize = 0;
    while (try r.segment(0, i)) : (i += 1) while (try r.nextTile(0, .{})) |_| {};
}

test "engine read: whoever fetches ahead stays as long as a NaN may ask for more, and no longer" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    remote.least_spared_here = 1;
    defer remote.least_spared_here = 64 << 10;
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/bloom_keys.parquet");
    defer f.deinit();
    try f.server.serveBytes("obj", try writeTwo(a, .f64, false, false, .UNCOMPRESSED));
    const src = try read.describe(&f.transport, a, t.allocator, &f.endings, "s3://bkt/obj");
    const some: C.KeySet = .{ .range = .{ .double = .{ .lower = 5500, .upper = null } } };
    const cuts = [_]C.Cut{.{ .column = .{ .id = .of(0), .set = some, .keep_null = false } }};
    const all_at_once: C.Window = .{ .bytes = 1 << 20, .segments = 16, .jobs = 1 };
    const p: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), .of(1) }, .window = all_at_once };
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 64 << 20 };
    const r = try read.open(&f.transport, lease, src, p, 1, &cuts, none, .{});
    defer r.deinit();
    const before = f.server.gets;
    var left: std.atomic.Value(bool) = .init(false);
    const pump = try std.Thread.spawn(.{}, struct {
        fn run(reader: C.Reader, gone: *std.atomic.Value(bool)) void {
            reader.pump();
            gone.store(true, .release);
        }
    }.run, .{ r, &left });
    {
        errdefer {
            r.close();
            pump.join();
        }
        // Until something is asked for of each row group. Then nothing is left to do but for those with a NaN.
        for (0..5000) |_| {
            if (@atomicLoad(u32, &f.server.gets, .monotonic) - before == groups) break;
            try std.Io.sleep(t.io, .fromMilliseconds(1), .awake);
        } else return error.NotAskedFor;
        try std.Io.sleep(t.io, .fromMilliseconds(20), .awake);
        try t.expect(!left.load(.acquire));
        var i: usize = 0;
        while (try r.segment(0, i)) : (i += 1) while (try r.nextTile(0, .{})) |_| {};
        try t.expectEqual(groups, i);
    }
    pump.join(); // it leaves by itself once all is decided
    try t.expectEqual(groups + groups / 3, f.server.gets - before);
    r.close();
}

test "engine read: damage in a column that came first is reported as if it had come with the others" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: Fixture = undefined;
    try f.serve("ci/fixtures/parquet/bloom_keys.parquet");
    defer f.deinit();
    const bytes = try a.dupe(u8, try writeTwo(a, .f64, false, false, .UNCOMPRESSED));
    const meta = try metadata.open(a, bytes);
    // The header of the first page is gone.
    const cm = meta.row_groups.items[0].columns.items[0].meta_data.?;
    @memset(bytes[@intCast(cm.data_page_offset)..][0..8], 0xff);
    try f.server.serveBytes("obj", bytes);
    const sql = "SELECT sum(v) AS s FROM 's3://bkt/obj' WHERE d > 5500";
    _ = counts.take(.column_undecided);
    var errs: [2]?anyerror = @splat(null);
    for (&errs, [_]usize{ off, 1 }) |*err, least| {
        if (ask(a, &f, sql, least, 1, 64 << 20)) |_| {} else |e| err.* = e;
    }
    try t.expect(errs[0] != null and counts.take(.column_undecided) > 0);
    try t.expectEqual(errs[0], errs[1]);
}
