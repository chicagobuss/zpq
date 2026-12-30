//! A large row group read as several segments gives what it gives as one: the same rows in the same order, the same
//! errors about the same places, and the same number of row groups.
const std = @import("std");
const t = std.testing;
const C = @import("../contract.zig");
const query = @import("../query.zig");
const read = @import("../read.zig");
const split = @import("split.zig");
const counts = @import("counts.zig");
const none = @import("tiles_tests.zig").none;
const rows = @import("../work/rows.zig");
const encoder = @import("../../core/writer/encoder.zig");
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const Diag = @import("../../core/diag.zig").Diag;
const Settings = @import("../choose.zig").Settings;
const A = std.mem.Allocator;

const io = std.Io.Threaded.global_single_threaded.io();

/// What the columns are: `id` counts, in some pages. `k` has NULLs and few numbers, in one page. `s` is another text in
/// every row, in many pages. `d` has NULLs and few texts, in some pages.
const names = [_][]const u8{ "id", "k", "s", "d" };
const page_rows = [_]usize{ 30_000, 1 << 20, 3001, 40_000 };

const File = struct {
    bytes: std.ArrayList(u8) = .empty,
    meta: schema.FileMetaData,

    fn init(a: A, first: usize, groups: []const usize) !File {
        const root: schema.SchemaElement = .{
            .name = "schema",
            .type = null,
            .type_length = null,
            .repetition_type = null,
            .num_children = names.len,
            .scale = null,
            .precision = null,
            .field_id = null,
        };
        var f: File = .{ .meta = .{
            .version = 1,
            .schema = .empty,
            .num_rows = 0,
            .created_by = schema.ZPQ_CREATED_BY,
            .row_groups = .empty,
        } };
        try f.meta.schema.append(a, root);
        for (names, 0..) |name, i| {
            var leaf = root;
            leaf.name = name;
            leaf.num_children = null;
            leaf.type = if (i < 2) .INT64 else .BYTE_ARRAY;
            leaf.repetition_type = if (i % 2 == 0) .REQUIRED else .OPTIONAL;
            if (i >= 2) leaf.converted_type = .UTF8;
            try f.meta.schema.append(a, leaf);
        }
        try f.bytes.appendSlice(a, "PAR1");
        var from = first;
        for (groups) |n| {
            try f.add(a, from, n);
            from += n;
        }
        return f;
    }

    fn add(f: *File, a: A, from: usize, n: usize) !void {
        const ids = try a.alloc(i64, n);
        const ks = try a.alloc(i64, n);
        const texts = try a.alloc([]const u8, n);
        const words = try a.alloc([]const u8, n);
        const k_levels = try a.alloc(u32, n);
        const d_levels = try a.alloc(u32, n);
        for (0..n) |lane| {
            const i = from + lane;
            ids[lane] = @intCast(i);
            ks[lane] = @intCast(i % 37);
            k_levels[lane] = @intFromBool(i % 17 != 0);
            texts[lane] = try std.fmt.allocPrint(a, "text {d:0>36}", .{i});
            words[lane] = try std.fmt.allocPrint(a, "word {d}", .{i / 7 % 500});
            d_levels[lane] = @intFromBool(i % 11 != 0);
        }
        var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = @intCast(n) };
        for (names, page_rows, 0..) |name, most, i| {
            const path = try a.dupe([]const u8, &.{name});
            const encoded = try encoder.encodeColumn(a, .{
                .schema_elem = &f.meta.schema.items[1 + i],
                .path_in_schema = path,
                .page_rows = most,
                .page_bytes = 1 << 30,
                .dictionary_bloom = false,
                // So that a number can be damaged by itself.
                .codec = if (i == 1) .UNCOMPRESSED else .SNAPPY,
                .values = switch (i) {
                    0 => .{ .i64 = .{ .values = ids, .def_levels = null, .max_def = 0, .has_nulls = false } },
                    1 => .{ .i64 = .{ .values = ks, .def_levels = k_levels, .max_def = 1, .has_nulls = true } },
                    2 => .{ .string = .{ .values = texts, .def_levels = null, .max_def = 0, .has_nulls = false } },
                    else => .{ .string = .{ .values = words, .def_levels = d_levels, .max_def = 1, .has_nulls = true } },
                },
            });
            var cm = encoded.meta;
            const at: i64 = @intCast(f.bytes.items.len);
            cm.data_page_offset += at;
            if (cm.dictionary_page_offset) |*offset| offset.* += at;
            cm.leaf = .of(i);
            try rg.columns.append(a, .{ .file_path = null, .file_offset = 0, .meta_data = cm });
            rg.total_byte_size += cm.total_uncompressed_size;
            try f.bytes.appendSlice(a, encoded.bytes);
        }
        f.meta.num_rows += @intCast(n);
        try f.meta.row_groups.append(a, rg);
    }

    fn write(f: File, a: A, dir: std.Io.Dir, name: []const u8) !void {
        var footer: thrift.Writer = .init(a);
        try f.meta.write(&footer);
        var ending: [8]u8 = "0000PAR1".*;
        std.mem.writeInt(u32, ending[0..4], @intCast(footer.bytes().len), .little);
        const all = try std.mem.concat(a, u8, &.{ f.bytes.items, footer.bytes(), &ending });
        try dir.writeFile(io, .{ .sub_path = name, .data = all });
    }

    /// The payload of page `n` of a chunk, counting its dictionary.
    fn page(f: File, group: usize, column: usize, n: usize) ![]u8 {
        const cm = f.meta.row_groups.items[group].columns.items[column].meta_data.?;
        var at: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
        for (0..n + 1) |i| {
            var header: thrift.Reader = .init(f.bytes.items[at..]);
            const size: usize = @intCast((try schema.PageHeader.read(&header)).compressed_page_size);
            at += header.pos;
            if (i == n) return f.bytes.items[at..][0..size];
            at += size;
        }
        unreachable;
    }
};

/// The least work in a part, so that the small files here are divided.
const small = 512 << 10;

const Answer = struct {
    text: []const u8,
    failed: ?anyerror = null,
    diag: Diag = .{},
    divided: usize,
    /// Some columns are read by the positions of the rows that were found.
    late: bool = false,
    /// How many row groups there are, of these by footer or dictionary left out, by dictionary alone, and all of whose
    /// rows pass. Then how many rows were looked at, and how many passed.
    said: [6]u64 = @splat(0),
};

/// `least`: see `split.tested`.
fn answer(a: A, sql: []const u8, settings: Settings, least: ?u64) !Answer {
    const usual = split.tested;
    split.tested = least;
    defer split.tested = usual;
    _ = counts.take(.divided);
    var got: Answer = .{ .text = "", .divided = 0 };
    var q: query.Query = undefined;
    try q.initSource(t.allocator, .{ .sql = sql }, null, settings, null, &got.diag);
    defer q.deinit();
    for (q.plan.attempts[0].steps) |step| if (step.op == .read) for (step.op.read.cuts) |cut| {
        if (cut == .keys_of and cut.keys_of.at == .position) got.late = true;
    };
    var out: std.Io.Writer.Allocating = .init(a);
    var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
    if (q.runInto(t.allocator, sink.sink(), true)) |run| {
        const s = run.summary;
        got.said = .{ s.row_groups_in, s.row_groups_pruned, s.dict_pruned, s.row_groups_full_match, s.rows_scanned, s.rows_matched };
    } else |err| got.failed = err;
    got.text = out.written();
    got.divided = counts.take(.divided);
    return got;
}

const Folder = struct {
    arena: std.heap.ArenaAllocator,
    tmp: t.TmpDir,
    path: []const u8,

    fn init(f: *Folder) !void {
        f.arena = .init(t.allocator);
        errdefer f.arena.deinit();
        f.tmp = t.tmpDir(.{});
        errdefer f.tmp.cleanup();
        f.path = try f.tmp.dir.realPathFileAlloc(io, ".", f.arena.allocator());
    }
    fn deinit(f: *Folder) void {
        f.tmp.cleanup();
        f.arena.deinit();
    }
    fn with(f: *Folder, words: []const u8, name: []const u8) ![]const u8 {
        const a = f.arena.allocator();
        return std.mem.replaceOwned(u8, a, words, "$", try std.fmt.allocPrint(a, "'{s}/{s}'", .{ f.path, name }));
    }
};

test "engine read: parts of row groups keep count of the row groups, and of their own rows" {
    var folder: Folder = undefined;
    try folder.init();
    defer folder.deinit();
    const a = folder.arena.allocator();
    // The cut leaves out the first two row groups, and one after the first file's end.
    try (try File.init(a, 0, &.{ 3000, 2000, 150_000 })).write(a, folder.tmp.dir, "a.parquet");
    try (try File.init(a, 1000, &.{ 100, 50 })).write(a, folder.tmp.dir, "b.parquet");
    try (try File.init(a, 200_000, &.{ 200_000, 200 })).write(a, folder.tmp.dir, "c.parquet");
    const paths = [_][]const u8{
        try std.fs.path.join(a, &.{ folder.path, "a.parquet" }),
        try std.fs.path.join(a, &.{ folder.path, "b.parquet" }),
        try std.fs.path.join(a, &.{ folder.path, "c.parquet" }),
    };
    const sizes = [_]usize{ 0, 0, 150_000, 0, 0, 200_000, 200 };
    const firsts = [_]i64{ 0, 0, 5000, 0, 0, 200_000, 400_000 };
    const cut: C.Cut = .{ .column = .{
        .id = .of(0),
        .set = .{ .range = .{ .int = .{ .lower = 5000 } } },
        .keep_null = false,
    } };
    const plan: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), .of(2), .position }, .cuts = &.{cut} };
    // How many rows come before each row group, wanted or not.
    const before = [_]i64{ 0, 3000, 5000, 155_000, 155_100, 155_150, 355_150 };
    const src: C.Source = .{ .name = paths[0], .schema = &.{}, .paths = &paths };
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 1 << 30 };
    const usual = split.tested;
    split.tested = small;
    defer split.tested = usual;
    // One worker doesn't divide a row group.
    {
        const r = try read.open(null, lease, src, plan, 1, &.{cut}, none, .{});
        defer r.deinit();
        defer r.close();
        try t.expectEqual(0, r.groups_before.len);
    }
    // Two workers take turns, so each comes to parts that the other one began, and one worker goes through all.
    defer split.absent = false;
    var parts: ?usize = null;
    for ([_]usize{ 1, 2, 2 }, 0..) |readers, round| {
        // The pages of a column are alike here, but for its last one, so the first one says it all.
        split.absent = round == 2;
        const r = try read.open(null, lease, src, plan, 3, &.{cut}, none, .{});
        defer r.deinit();
        defer r.close();
        var seen: [sizes.len]usize = @splat(0);
        var n: usize = 0;
        while (try r.segment(n % readers, n)) : (n += 1) {
            const group: usize = @intCast(r.groups_before[n]);
            var own: usize = 0;
            while (try r.nextTile(n % readers, .{})) |came| {
                const tile = came.offer.tile;
                try t.expectEqual(n, tile.segment);
                try t.expectEqual(own, tile.first);
                const ids = tile.columns[0].data.int;
                for (ids[0..tile.len], 0..) |id, i| {
                    const want = firsts[group] + @as(i64, @intCast(seen[group] + i));
                    try t.expectEqual(want, id);
                }
                for (tile.columns[2].data.int[0..tile.len], seen[group]..) |at, i|
                    try t.expectEqual(before[group] + @as(i64, @intCast(i)), at);
                var room: [64]u8 = undefined;
                const last = tile.len - 1;
                const want = try std.fmt.bufPrint(&room, "text {d:0>36}", .{@as(u64, @intCast(ids[last]))});
                try t.expectEqualStrings(want, rows.value(tile.columns[1], last).?.bytes);
                own += tile.len;
                seen[group] += tile.len;
            }
        }
        try t.expectEqualSlices(usize, &sizes, &seen);
        try t.expectEqual(n, r.groups_before.len);
        try t.expect(n > sizes.len + 2);
        try t.expectEqual(parts orelse n, n);
        parts = n;
        try t.expect(std.sort.isSorted(u64, r.groups_before, {}, std.sort.asc(u64)));
    }
    // Whoever asks for a few rows by their positions gets those. Only the pages that have one are work, and with so few of
    // them nothing is divided.
    const some = [_]i64{ 5000, 154_999, 155_149, 155_150, 260_001, 355_349 };
    const ids = [_]i64{ 5000, 154_999, 1149, 200_000, 304_851, 400_199 };
    const found: C.Cut = .{ .positions = &some };
    const again: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), .position }, .cuts = &.{found} };
    const r = try read.open(null, lease, src, again, 1, &.{found}, none, .{});
    defer r.deinit();
    defer r.close();
    var got: usize = 0;
    var n: usize = 0;
    while (try r.segment(0, n)) : (n += 1) while (try r.nextTile(0, .{})) |came| {
        if (came != .offer) continue;
        const tile = came.offer.tile;
        for (0..tile.len) |i| if (tile.keep.len == 0 or tile.keep[i / 64] >> @intCast(i % 64) & 1 != 0) {
            try t.expectEqual(some[got], tile.columns[1].data.int[i]);
            try t.expectEqual(ids[got], tile.columns[0].data.int[i]);
            got += 1;
        };
    };
    try t.expectEqual(some.len, got);
    try t.expectEqual(sizes.len, n);
}

test "engine read: a join on texts whose row groups are divided, with the same dictionary in another order" {
    var folder: Folder = undefined;
    try folder.init();
    defer folder.deinit();
    const a = folder.arena.allocator();
    const all = 300_000;
    try (try File.init(a, 0, &.{ all / 2, all / 2 })).write(a, folder.tmp.dir, "a.parquet");
    var words: std.Io.Writer.Allocating = .init(a);
    try words.writer.writeAll("d\n");
    for (0..500) |n| if (n % 60 == 0) try words.writer.print("word {d}\n", .{n});
    try folder.tmp.dir.writeFile(io, .{ .sub_path = "b.csv", .data = words.written() });
    var n: usize = 0;
    var sum: usize = 0;
    for (0..all) |i| if (i % 11 != 0 and i / 7 % 500 % 60 == 0) {
        n += 1;
        sum += i;
    };
    const want = try std.fmt.allocPrint(a, "{{\"n\":{d},\"s\":{d}}}\n", .{ n, sum });
    const form = "SELECT count(*) AS n, sum(a.id) AS s FROM $ a JOIN {b} b ON a.d = b.d";
    const joined = try folder.with(form, "a.parquet");
    const sql = try std.mem.replaceOwned(u8, a, joined, "{b}", try folder.with("$", "b.csv"));
    for ([_]usize{ 1, 3, 8 }) |workers| for ([_]?u64{ null, small / 8 }) |least| {
        errdefer std.debug.print("{d} workers\n", .{workers});
        _ = counts.take(.dictionary_matched);
        const got = try answer(a, sql, .{ .workers = workers, .all_workers = true }, least);
        try t.expectEqual(null, got.failed);
        try t.expectEqualStrings(want, got.text);
        try t.expectEqual(least != null and workers > 1, got.divided > 0);
        // Whoever goes on with the next part still has the dictionary.
        const matched = counts.take(.dictionary_matched);
        if (least == null or workers == 1) try t.expectEqual(2, matched) else try t.expect(matched >= 2);
    };
}

test "engine read: a late column of a divided row group is read from the row that was found" {
    var folder: Folder = undefined;
    try folder.init();
    defer folder.deinit();
    const a = folder.arena.allocator();
    var both: usize = 0;
    // The WHERE leaves out the first row group of either file.
    try (try File.init(a, 0, &.{ 3000, 150_000 })).write(a, folder.tmp.dir, "a.parquet");
    try (try File.init(a, 1000, &.{ 100, 150_000 })).write(a, folder.tmp.dir, "b.parquet");
    for ([_][]const u8{
        // Rows of both files, then of the second one alone.
        "SELECT * FROM $ WHERE id >= 3000 ORDER BY id % 1009, id LIMIT 30",
        "SELECT s, d FROM $ WHERE id > 1200 ORDER BY 0 - id LIMIT 12",
        "SELECT s FROM $ WHERE id >= 152000 AND k + 1 > 20 ORDER BY k * 2 DESC, id DESC LIMIT 40",
        "SELECT id, s, d FROM $ WHERE id > 151000 ORDER BY k + 1 NULLS FIRST LIMIT 25",
        // Rows from everywhere: with `k`, which has one large page, that isn't divided, and without it is.
        "SELECT * FROM $ WHERE id >= 3000 ORDER BY id * 7919 % 100003, id LIMIT 3000",
        "SELECT id, s FROM $ WHERE id >= 3000 ORDER BY id * 7919 % 100003, id LIMIT 3000",
    }) |words| {
        const sql = try folder.with(words, "*.parquet");
        // Read at once, and then late without being divided.
        const right = try answer(a, sql, .{ .workers = 1, .one_form = true }, null);
        try t.expect(right.failed == null and !right.late);
        const want = try answer(a, sql, .{ .workers = 1 }, null);
        try t.expect(want.late);
        try t.expectEqual(0, want.divided);
        try t.expectEqualStrings(right.text, want.text);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            errdefer std.debug.print("{s}, {d} workers\n", .{ words, workers });
            const got = try answer(a, sql, .{ .workers = workers, .all_workers = true }, small / 8);
            try t.expectEqual(null, got.failed);
            // The first read, and the late one if its rows are worth it.
            try t.expect(got.late);
            if (workers == 1)
                try t.expectEqual(0, got.divided)
            else {
                try t.expect(got.divided == 1 or got.divided == 2);
                both += @intFromBool(got.divided == 2);
            }
            try t.expectEqualStrings(want.text, got.text);
            try t.expectEqual(want.said, got.said);
        }
    }
    try t.expect(both > 0);
}

test "engine read: a divided row group gives the same answers" {
    var folder: Folder = undefined;
    try folder.init();
    defer folder.deinit();
    const a = folder.arena.allocator();
    try (try File.init(a, 0, &.{ 5000, 100_000, 3000 })).write(a, folder.tmp.dir, "x.parquet");
    for ([_][]const u8{
        "SELECT id, k, s, d FROM $ WHERE id % 1000 = 7",
        "SELECT id, s FROM $ WHERE k IS NULL LIMIT 4000",
        "SELECT s FROM $ WHERE id % 3 = 0 LIMIT 5 OFFSET 30000",
        // Equal values stay in the order of the file.
        "SELECT k, id, s FROM $ WHERE id % 50 = 1 ORDER BY k",
        "SELECT k, id FROM $ ORDER BY k NULLS FIRST, d DESC LIMIT 40",
        "SELECT k, count(*) AS n, sum(id) AS i, min(s) AS s, max(d) AS d FROM $ GROUP BY k ORDER BY k",
        "SELECT d, count(*) AS n, count(DISTINCT k) AS k FROM $ GROUP BY d ORDER BY d",
        "SELECT count(*) AS n, count(d) AS d, sum(k) AS k, max(s) AS s FROM $ WHERE d <> 'word 7'",
        "SELECT count(*) AS n FROM $ WHERE s = 'no such text'",
        // The dictionary rules out the row group before any row is looked at, or once the WHERE is known for all of it.
        "SELECT count(*) AS n, max(s) AS s, sum(id) AS i FROM $ WHERE d = 'word 1x'",
        "SELECT count(*) AS n, max(s) AS s, sum(id) AS i FROM $ WHERE upper(d) = 'no such word'",
        "SELECT count(*) AS n, max(s) AS s, sum(id) AS i FROM $ WHERE id >= 0",
        "SELECT id, d FROM $ WHERE d = 'word 499' AND id > 50000",
        "SELECT count(*) AS n, sum(l.id) AS s FROM $ l JOIN $ r ON l.id = r.id WHERE r.d = 'word 3'",
        "SELECT id, lag(id) OVER (ORDER BY id) AS l FROM $ WHERE id % 20000 < 2",
    }) |words| {
        const sql = try folder.with(words, "x.parquet");
        const want = try answer(a, sql, .{ .workers = 1 }, null);
        try t.expectEqual(null, want.failed);
        try t.expectEqual(0, want.divided);
        for ([_]usize{ 1, 3, 8 }) |workers| {
            errdefer std.debug.print("{s}, {d} workers\n", .{ words, workers });
            const got = try answer(a, sql, .{ .workers = workers, .all_workers = true }, small);
            try t.expectEqual(null, got.failed);
            try t.expectEqualStrings(want.text, got.text);
            // What is read beyond a LIMIT goes by the workers.
            if (std.mem.indexOf(u8, words, "$ WHERE") == null or std.mem.indexOf(u8, words, "LIMIT") == null)
                try t.expectEqual(want.said, got.said);
        }
        // Rows with few bytes in all aren't worth it, and nor are the best few that a sort looks for.
    }
    const some = try folder.with("SELECT max(s) AS s, max(d) AS d, sum(id) AS i FROM $", "x.parquet");
    try t.expectEqual(0, (try answer(a, some, .{ .workers = 1 }, small)).divided);
    try t.expect((try answer(a, some, .{ .workers = 3, .all_workers = true }, small)).divided > 0);
}

test "engine read: damage in a divided row group is found at the same row, in the same place" {
    var folder: Folder = undefined;
    try folder.init();
    defer folder.deinit();
    const a = folder.arena.allocator();
    const good = try File.init(a, 0, &.{ 5000, 100_000, 3000 });
    // Of `s` a page in the first part, one in the middle, and the last. Of `k` some numbers in the middle of its only
    // page, which every part has to pass over, then the page's beginning, and its dictionary.
    const Harm = struct { column: usize, page: usize, from: f64 = 0, len: usize = std.math.maxInt(usize) };
    for ([_]Harm{
        .{ .column = 2, .page = 2 },
        .{ .column = 2, .page = 17 },
        .{ .column = 2, .page = 33 },
        .{ .column = 1, .page = 1, .from = 0.5, .len = 40 },
        .{ .column = 1, .page = 1, .from = 0, .len = 40 },
        .{ .column = 3, .page = 0 },
        .{ .column = 3, .page = 2 },
        .{ .column = 3, .page = 3 },
        .{ .column = 0, .page = 0 },
    }, 0..) |harm, nth| {
        var file = good;
        file.bytes = try good.bytes.clone(a);
        const page = try file.page(1, harm.column, harm.page);
        const from: usize = @intFromFloat(harm.from * @as(f64, @floatFromInt(page.len)));
        @memset(page[from..][0..@min(harm.len, page.len - from)], 0xff);
        const name = try std.fmt.allocPrint(a, "{d}.parquet", .{nth});
        try file.write(a, folder.tmp.dir, name);
        for ([_][]const u8{
            "SELECT id, k, s, d FROM $ WHERE id % 1000 = 7",
            // Often there are enough before the damage.
            "SELECT id, k, s, d FROM $ WHERE id % 1000 = 7 LIMIT 5",
            "SELECT id, k, s, d FROM $ WHERE id % 1000 = 7 LIMIT 40",
            // No row before the last third is wanted, but its columns pass over the damage.
            "SELECT id, k, s, d FROM $ WHERE id > 95000 AND id % 100 = 3",
            "SELECT max(s) AS s, sum(k) AS k, max(d) AS d, sum(id) AS i FROM $",
            // The dictionary has nothing for it, so all but the first rows are left unread.
            "SELECT s, id FROM $ WHERE upper(d) = 'no such word'",
            "SELECT count(*) AS n, max(s) AS s FROM $ WHERE k * 2 = 73",
        }) |words| {
            const sql = try folder.with(words, name);
            const want = try answer(a, sql, .{ .workers = 1 }, null);
            for ([_]usize{ 1, 3, 8 }) |workers| {
                errdefer std.debug.print("{any}: {s}, {d} workers\n", .{ harm, words, workers });
                split.absent = workers == 3;
                defer split.absent = false;
                const got = try answer(a, sql, .{ .workers = workers, .all_workers = true }, small);
                try t.expectEqual(want.failed, got.failed);
                // How much is written before an error goes by the workers, whether anything is divided or not.
                if (want.failed == null or workers == 1)
                    try t.expectEqualStrings(want.text, got.text)
                else
                    try t.expectStringStartsWith(want.text, got.text);
                try t.expectEqual(want.diag.detail == .decode, got.diag.detail == .decode);
                if (want.diag.detail != .decode) continue;
                const x, const y = .{ want.diag.detail.decode, got.diag.detail.decode };
                try t.expectEqual(x.row_group, y.row_group);
                try t.expectEqualStrings(x.column.get(), y.column.get());
                try t.expectEqual(x.page, y.page);
            }
        }
    }
}

/// Writes a small multi-page file with `k`, `id` and `x` (`f64`) whose row groups have `sizes` rows each.
fn writeFloats(a: A, dir: std.Io.Dir, name: []const u8, sizes: []const usize) !void {
    const col_names = [_][]const u8{ "k", "id", "x" };
    const col_types = [_]schema.Type{ .INT64, .INT64, .DOUBLE };
    const root: schema.SchemaElement = .{
        .name = "schema",
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .num_children = col_names.len,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    var bytes: std.ArrayList(u8) = .empty;
    var meta: schema.FileMetaData = .{
        .version = 1,
        .schema = .empty,
        .num_rows = 0,
        .created_by = schema.ZPQ_CREATED_BY,
        .row_groups = .empty,
    };
    try meta.schema.append(a, root);
    for (col_names, col_types) |col_name, col_type| {
        var leaf = root;
        leaf.name = col_name;
        leaf.num_children = null;
        leaf.type = col_type;
        leaf.repetition_type = .REQUIRED;
        try meta.schema.append(a, leaf);
    }
    try bytes.appendSlice(a, "PAR1");
    var row: usize = 0;
    for (sizes) |n| {
        const ks = try a.alloc(i64, n);
        const ids = try a.alloc(i64, n);
        const xs = try a.alloc(f64, n);
        for (0..n) |i| {
            const idx = row + i;
            ks[i] = @intCast(idx % 13);
            ids[i] = @intCast(idx);
            // Magnitudes that would lose low digits if summed out of order, and enough distinct values to stay PLAIN.
            xs[i] = switch (idx % 3) {
                0 => 1e15,
                1 => -1e15,
                else => @as(f64, @floatFromInt(idx)) * 1e-6 + 1e-9,
            };
        }
        var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = @intCast(n) };
        for (col_names, 0..) |col_name, i| {
            const path = try a.dupe([]const u8, &.{col_name});
            const encoded = try encoder.encodeColumn(a, .{
                .schema_elem = &meta.schema.items[1 + i],
                .path_in_schema = path,
                .page_rows = 8192,
                .page_bytes = 1 << 30,
                .dictionary_bloom = false,
                .codec = .SNAPPY,
                .values = switch (i) {
                    0 => .{ .i64 = .{ .values = ks, .def_levels = null, .max_def = 0, .has_nulls = false } },
                    1 => .{ .i64 = .{ .values = ids, .def_levels = null, .max_def = 0, .has_nulls = false } },
                    else => .{ .f64 = .{ .values = xs, .def_levels = null, .max_def = 0, .has_nulls = false } },
                },
            });
            var cm = encoded.meta;
            const at: i64 = @intCast(bytes.items.len);
            cm.data_page_offset += at;
            if (cm.dictionary_page_offset) |*offset| offset.* += at;
            cm.leaf = .of(i);
            try rg.columns.append(a, .{ .file_path = null, .file_offset = 0, .meta_data = cm });
            rg.total_byte_size += cm.total_uncompressed_size;
            try bytes.appendSlice(a, encoded.bytes);
        }
        meta.num_rows += @intCast(n);
        try meta.row_groups.append(a, rg);
        row += n;
    }
    var footer: thrift.Writer = .init(a);
    try meta.write(&footer);
    var ending: [8]u8 = "0000PAR1".*;
    std.mem.writeInt(u32, ending[0..4], @intCast(footer.bytes().len), .little);
    const all = try std.mem.concat(a, u8, &.{ bytes.items, footer.bytes(), &ending });
    try dir.writeFile(io, .{ .sub_path = name, .data = all });
}

test "engine read: balanced row groups stay whole, and unbalanced or dominant ones are divided" {
    var folder: Folder = undefined;
    try folder.init();
    defer folder.deinit();
    const a = folder.arena.allocator();
    // 25 equal large row groups: whole for 1, 8 and 16 workers; pruning one leaves 24 (divided for 16).
    // 10 equal large row groups: whole for 4 workers; pruning one leaves 9 (divided for 4).
    const rg_rows: usize = 34_000;
    const eq25 = try a.alloc(usize, 25);
    @memset(eq25, rg_rows);
    try writeFloats(a, folder.tmp.dir, "eq25.parquet", eq25);
    const eq10 = eq25[0..10];
    try writeFloats(a, folder.tmp.dir, "eq10.parquet", eq10);
    const eq25_all = try folder.with("SELECT sum(id) AS s, sum(x) AS f FROM $", "eq25.parquet");
    const eq25_24 = try folder.with("SELECT sum(id) AS s, sum(x) AS f FROM $ WHERE id >= 34000", "eq25.parquet");
    const eq10_all = try folder.with("SELECT sum(id) AS s, sum(x) AS f FROM $", "eq10.parquet");
    const eq10_9 = try folder.with("SELECT sum(id) AS s, sum(x) AS f FROM $ WHERE id >= 34000", "eq10.parquet");
    try t.expectEqual(0, (try answer(a, eq25_all, .{ .workers = 1, .all_workers = true }, 1 << 10)).divided);
    try t.expectEqual(0, (try answer(a, eq25_all, .{ .workers = 8, .all_workers = true }, 1 << 10)).divided);
    try t.expectEqual(0, (try answer(a, eq25_all, .{ .workers = 16, .all_workers = true }, 1 << 10)).divided);
    try t.expectEqual(1, (try answer(a, eq25_24, .{ .workers = 16, .all_workers = true }, 1 << 10)).divided);
    try t.expectEqual(0, (try answer(a, eq10_all, .{ .workers = 4, .all_workers = true }, 1 << 10)).divided);
    try t.expectEqual(1, (try answer(a, eq10_9, .{ .workers = 4, .all_workers = true }, 1 << 10)).divided);
    // 17 equal row groups on 8 workers (3 waves vs 2.125 ideal = 1.41x): divided.
    try writeFloats(a, folder.tmp.dir, "eq17.parquet", eq25[0..17]);
    const eq17_all = try folder.with("SELECT sum(id) AS s, sum(x) AS f FROM $", "eq17.parquet");
    try t.expectEqual(1, (try answer(a, eq17_all, .{ .workers = 8, .all_workers = true }, 1 << 10)).divided);
    // 35 tiny row groups beside one large one: divided for every multi-worker count, whole for 1 worker.
    var uneven: [36]usize = @splat(20);
    uneven[35] = 150_000;
    try (try File.init(a, 0, &uneven)).write(a, folder.tmp.dir, "uneven.parquet");
    const uneven_q = try folder.with("SELECT max(s) AS s, sum(id) AS i FROM $", "uneven.parquet");
    try t.expectEqual(0, (try answer(a, uneven_q, .{ .workers = 1, .all_workers = true }, small)).divided);
    for ([_]usize{ 4, 8, 16 }) |workers| {
        try t.expectEqual(1, (try answer(a, uneven_q, .{ .workers = workers, .all_workers = true }, small)).divided);
    }
}

test "engine read: worker count changes division, never output bytes" {
    var folder: Folder = undefined;
    try folder.init();
    defer folder.deinit();
    const a = folder.arena.allocator();
    // 21 equal row groups: undivided for 1 and 7 workers (exact 21 and 3 waves), divided for 16 (2 vs 1.3125 = 1.52x).
    var sizes: [21]usize = @splat(34_000);
    try writeFloats(a, folder.tmp.dir, "floats.parquet", &sizes);
    for ([_][]const u8{
        "SELECT sum(x) AS s FROM $",
        "SELECT k, sum(x) AS s, count(*) AS c FROM $ GROUP BY k ORDER BY c DESC LIMIT 5",
        "SELECT k, id, x FROM $ WHERE id % 50 = 1 ORDER BY k",
    }) |words| {
        const sql = try folder.with(words, "floats.parquet");
        const want = try answer(a, sql, .{ .workers = 1 }, null);
        try t.expectEqual(null, want.failed);
        for ([_]usize{ 1, 7, 16 }) |workers| {
            errdefer std.debug.print("{s}, {d} workers\n", .{ words, workers });
            const got = try answer(a, sql, .{ .workers = workers, .all_workers = true }, 1 << 10);
            try t.expectEqual(null, got.failed);
            try t.expectEqual(workers == 16, got.divided > 0);
            try t.expectEqualStrings(want.text, got.text);
        }
    }
}

const ListGroup = struct { rows: usize, dim: usize };

fn writeWideList(a: A, dir: std.Io.Dir, name: []const u8, codec: schema.CompressionCodec) !void {
    return writeListGroups(a, dir, name, codec, &.{.{ .rows = 1024, .dim = 1536 }});
}

fn writeListGroups(
    a: A,
    dir: std.Io.Dir,
    name: []const u8,
    codec: schema.CompressionCodec,
    groups: []const ListGroup,
) !void {
    const compression = @import("../../core/parquet/compression.zig");
    var buf: std.ArrayList(u8) = .empty;
    try buf.appendSlice(a, "PAR1");

    var items: std.ArrayList(schema.SchemaElement) = .empty;
    try items.append(a, .{
        .type = null, .type_length = null, .repetition_type = null, .name = "schema",
        .num_children = 2, .scale = null, .precision = null, .field_id = null,
    });
    try items.append(a, .{
        .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "id",
        .num_children = null, .scale = null, .precision = null, .field_id = null,
    });
    try items.append(a, .{
        .type = null, .type_length = null, .repetition_type = .OPTIONAL, .name = "emb",
        .num_children = 1, .logical_type = .{ .LIST = .{} }, .converted_type = .LIST,
        .scale = null, .precision = null, .field_id = null,
    });
    try items.append(a, .{
        .type = null, .type_length = null, .repetition_type = .REPEATED, .name = "list",
        .num_children = 1, .scale = null, .precision = null, .field_id = null,
    });
    try items.append(a, .{
        .type = .FLOAT, .type_length = null, .repetition_type = .REQUIRED, .name = "element",
        .num_children = null, .scale = null, .precision = null, .field_id = null,
    });

    var meta: schema.FileMetaData = .{
        .version = 1, .schema = items, .num_rows = 0, .created_by = null, .row_groups = .empty,
    };
    var base_row: usize = 0;
    for (groups) |grp| {
        const n_rows = grp.rows;
        const dim = grp.dim;
        const total_vals = n_rows * dim;
        const ids = try a.alloc(i64, n_rows);
        for (ids, 0..) |*v, i| v.* = @intCast(base_row + i);
        const id_off: i64 = @intCast(buf.items.len);
        const id_raw = std.mem.sliceAsBytes(ids);
        const id_hdr: schema.PageHeader = .{
            .type = .DATA_PAGE,
            .uncompressed_page_size = @intCast(id_raw.len),
            .compressed_page_size = @intCast(id_raw.len),
            .crc = null,
            .dictionary_page_header = null,
            .data_page_header_v2 = null,
            .data_page_header = .{
                .num_values = @intCast(n_rows),
                .encoding = .PLAIN,
                .definition_level_encoding = .RLE,
                .repetition_level_encoding = .RLE,
            },
        };
        var id_hw: thrift.Writer = .init(a);
        try id_hdr.write(&id_hw);
        try buf.appendSlice(a, id_hw.bytes());
        try buf.appendSlice(a, id_raw);
        const id_sz: i64 = @intCast(buf.items.len - @as(usize, @intCast(id_off)));

        // Build 1-page V1 list: rep levels (0, 1*(dim-1)) per row, all-present def levels (RLE=1), PLAIN floats.
        const n_groups = (total_vals + 7) / 8;
        var rep_stream: std.ArrayList(u8) = .empty;
        var hdr_u = (n_groups << 1) | 1;
        while (true) {
            const b: u8 = @intCast(hdr_u & 0x7f);
            hdr_u >>= 7;
            try rep_stream.append(a, if (hdr_u != 0) b | 0x80 else b);
            if (hdr_u == 0) break;
        }
        const packed_rep = try a.alloc(u8, n_groups);
        @memset(packed_rep, 0xff);
        for (0..n_rows) |r_i| {
            const bit = r_i * dim;
            packed_rep[bit / 8] &= ~(@as(u8, 1) << @intCast(bit % 8));
        }
        try rep_stream.appendSlice(a, packed_rep);
        var def_stream: std.ArrayList(u8) = .empty;
        var def_u = total_vals << 1;
        while (true) {
            const b: u8 = @intCast(def_u & 0x7f);
            def_u >>= 7;
            try def_stream.append(a, if (def_u != 0) b | 0x80 else b);
            if (def_u == 0) break;
        }
        try def_stream.append(a, 2);

        const floats = try a.alloc(f32, total_vals);
        for (0..n_rows) |r_i| {
            for (0..dim) |d_i| {
                floats[r_i * dim + d_i] = @floatFromInt((((base_row + r_i) * 7 + d_i) % 13) + 1);
            }
        }
        var payload: std.ArrayList(u8) = .empty;
        var len_le: [4]u8 = undefined;
        std.mem.writeInt(u32, &len_le, @intCast(rep_stream.items.len), .little);
        try payload.appendSlice(a, &len_le);
        try payload.appendSlice(a, rep_stream.items);
        std.mem.writeInt(u32, &len_le, @intCast(def_stream.items.len), .little);
        try payload.appendSlice(a, &len_le);
        try payload.appendSlice(a, def_stream.items);
        try payload.appendSlice(a, std.mem.sliceAsBytes(floats));
        const stored = try compression.compress(a, payload.items, codec);

        const emb_off: i64 = @intCast(buf.items.len);
        const emb_hdr: schema.PageHeader = .{
            .type = .DATA_PAGE,
            .uncompressed_page_size = @intCast(payload.items.len),
            .compressed_page_size = @intCast(stored.len),
            .crc = null,
            .dictionary_page_header = null,
            .data_page_header_v2 = null,
            .data_page_header = .{
                .num_values = @intCast(total_vals),
                .encoding = .PLAIN,
                .definition_level_encoding = .RLE,
                .repetition_level_encoding = .RLE,
            },
        };
        var emb_hw: thrift.Writer = .init(a);
        try emb_hdr.write(&emb_hw);
        try buf.appendSlice(a, emb_hw.bytes());
        try buf.appendSlice(a, stored);
        const emb_sz: i64 = @intCast(buf.items.len - @as(usize, @intCast(emb_off)));

        var c0: schema.ColumnMetaData = .{
            .type = .INT64, .encodings = .empty, .path_in_schema = .empty, .codec = .UNCOMPRESSED,
            .num_values = @intCast(n_rows), .total_uncompressed_size = id_sz, .total_compressed_size = id_sz,
            .data_page_offset = id_off, .index_page_offset = null, .dictionary_page_offset = null, .leaf = .of(0),
        };
        try c0.path_in_schema.append(a, "id");
        var c1: schema.ColumnMetaData = .{
            .type = .FLOAT, .encodings = .empty, .path_in_schema = .empty, .codec = codec,
            .num_values = @intCast(total_vals),
            .total_uncompressed_size = @intCast(emb_hw.bytes().len + payload.items.len),
            .total_compressed_size = emb_sz,
            .data_page_offset = emb_off, .index_page_offset = null, .dictionary_page_offset = null, .leaf = .of(1),
        };
        try c1.path_in_schema.appendSlice(a, &.{ "emb", "list", "element" });
        var rg: schema.RowGroup = .{
            .columns = .empty,
            .total_byte_size = id_sz + c1.total_uncompressed_size,
            .num_rows = @intCast(n_rows),
        };
        try rg.columns.append(a, .{ .file_path = null, .file_offset = id_off, .meta_data = c0 });
        try rg.columns.append(a, .{ .file_path = null, .file_offset = emb_off, .meta_data = c1 });
        try meta.row_groups.append(a, rg);
        base_row += n_rows;
    }
    meta.num_rows = @intCast(base_row);
    var fw: thrift.Writer = .init(a);
    try meta.write(&fw);
    try buf.appendSlice(a, fw.bytes());
    var len_le: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_le, @intCast(fw.bytes().len), .little);
    try buf.appendSlice(a, &len_le);
    try buf.appendSlice(a, "PAR1");
    try dir.writeFile(io, .{ .sub_path = name, .data = buf.items });
}

test "engine read: wide list under 32768 rows divides when uncompressed plain, not when compressed or unread" {
    var folder: Folder = undefined;
    try folder.init();
    defer folder.deinit();
    const a = folder.arena.allocator();
    try writeWideList(a, folder.tmp.dir, "plain.parquet", .UNCOMPRESSED);
    try writeWideList(a, folder.tmp.dir, "snappy.parquet", .SNAPPY);
    const list_q = try folder.with(
        "SELECT id, cosine_distance(emb, (SELECT emb FROM $ WHERE id = 0)) AS d FROM $ ORDER BY d, id LIMIT 5",
        "plain.parquet",
    );
    const sim_q = try folder.with(
        "SELECT id, cosine_similarity(emb, (SELECT emb FROM $ WHERE id = 0)) AS s FROM $ ORDER BY s DESC, id LIMIT 5",
        "plain.parquet",
    );
    const raw_q = try folder.with(
        "SELECT id, emb FROM $ WHERE id IN (0, 255, 256, 512, 1023) ORDER BY id",
        "plain.parquet",
    );
    const id_q = try folder.with("SELECT id FROM $ ORDER BY id LIMIT 5", "plain.parquet");
    const snappy_q = try folder.with(
        "SELECT id, cosine_distance(emb, (SELECT emb FROM $ WHERE id = 0)) AS d FROM $ ORDER BY d, id LIMIT 5",
        "snappy.parquet",
    );
    defer split.absent = false;
    for ([_][]const u8{ list_q, sim_q, raw_q }) |sql| {
        const want = try answer(a, sql, .{ .workers = 1 }, null);
        try t.expectEqual(null, want.failed);
        for ([_]bool{ false, true }) |abs| {
            split.absent = abs;
            const got = try answer(a, sql, .{ .workers = 4, .all_workers = true }, 1 << 20);
            try t.expectEqual(null, got.failed);
            try t.expect(got.divided > 0);
            try t.expectEqualStrings(want.text, got.text);
        }
    }
    split.absent = false;
    const id_got = try answer(a, id_q, .{ .workers = 4, .all_workers = true }, 1 << 20);
    try t.expectEqual(null, id_got.failed);
    try t.expectEqual(0, id_got.divided);
    const sn_want = try answer(a, snappy_q, .{ .workers = 1 }, null);
    const sn_got = try answer(a, snappy_q, .{ .workers = 4, .all_workers = true }, 1 << 20);
    try t.expectEqual(null, sn_got.failed);
    try t.expectEqual(0, sn_got.divided);
    try t.expectEqualStrings(sn_want.text, sn_got.text);
}

test "engine read: bogus footer row count on wide list caps split allocation and fails ShortDecode" {
    const metadata = @import("../../core/parquet/metadata.zig");
    var folder: Folder = undefined;
    try folder.init();
    defer folder.deinit();
    const a = folder.arena.allocator();
    try writeWideList(a, folder.tmp.dir, "plain.parquet", .UNCOMPRESSED);
    const raw = try folder.tmp.dir.readFileAlloc(io, "plain.parquet", a, .unlimited);
    var meta = try metadata.open(a, raw);
    const fake_rows: i64 = 1_000_000_000_000;
    meta.num_rows = fake_rows;
    for (meta.row_groups.items) |*group| {
        group.num_rows = fake_rows;
        group.columns.items[0].meta_data.?.num_values = fake_rows;
        group.columns.items[1].meta_data.?.num_values = fake_rows;
        group.columns.items[1].meta_data.?.total_uncompressed_size = 1_000_000_000_000_000;
    }
    var out_meta: thrift.Writer = .init(a);
    try meta.write(&out_meta);
    const kept = raw[0 .. raw.len - 8 - std.mem.readInt(u32, raw[raw.len - 8 ..][0..4], .little)];
    var len_buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_buf, @intCast(out_meta.bytes().len), .little);
    const data = try std.mem.concat(a, u8, &.{ kept, out_meta.bytes(), &len_buf, "PAR1" });
    try folder.tmp.dir.writeFile(io, .{ .sub_path = "fake.parquet", .data = data });
    const sql = try folder.with(
        "SELECT id, cosine_distance(emb, (SELECT emb FROM $ WHERE id = 0)) AS d FROM $ ORDER BY d LIMIT 3",
        "fake.parquet",
    );
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, .{ .workers = 4, .all_workers = true, .memory = 64 << 20 }, null, null);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    try t.expectError(error.ShortDecode, q.run(t.allocator, sink.sink()));
    try t.expect(q.held.peak.load(.monotonic) <= 32 << 20);
}

test "engine read: one wide list row group does not shrink tiles of short list row groups" {
    var folder: Folder = undefined;
    try folder.init();
    defer folder.deinit();
    const a = folder.arena.allocator();
    const cases = [_]struct { name: []const u8, groups: []const ListGroup, lens: []const usize }{
        .{
            .name = "wide_first.parquet",
            .groups = &.{ .{ .rows = 2, .dim = 600_000 }, .{ .rows = 4096, .dim = 4 } },
            .lens = &.{ 1, 1, 4096 },
        },
        .{
            .name = "short_first.parquet",
            .groups = &.{ .{ .rows = 4096, .dim = 4 }, .{ .rows = 2, .dim = 600_000 } },
            .lens = &.{ 4096, 1, 1 },
        },
    };
    for (cases) |c| {
        try writeListGroups(a, folder.tmp.dir, c.name, .UNCOMPRESSED, c.groups);
        const path = try std.fs.path.join(a, &.{ folder.path, c.name });
        const plan: C.ReadPlan = .{ .source = .of(0), .columns = &.{ .of(0), .of(1) } };
        const src: C.Source = .{ .name = path, .schema = &.{}, .paths = &.{path} };
        const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 1 << 30 };
        const r = try read.open(null, lease, src, plan, 1, &.{}, none, .{});
        defer r.deinit();
        defer r.close();
        var got_lens: std.ArrayList(usize) = .empty;
        var seg: usize = 0;
        while (try r.segment(0, seg)) : (seg += 1) {
            while (try r.nextTile(0, .{})) |came| try got_lens.append(a, came.offer.tile.len);
        }
        try t.expectEqualSlices(usize, c.lens, got_lens.items);

        const sql = try folder.with(
            "SELECT id, inner_product(emb, emb) AS d FROM $ ORDER BY d DESC, id LIMIT 5",
            c.name,
        );
        const want = try answer(a, sql, .{ .workers = 1 }, null);
        try t.expectEqual(null, want.failed);
        const got = try answer(a, sql, .{ .workers = 4, .all_workers = true }, 1 << 20);
        try t.expectEqual(null, got.failed);
        try t.expectEqualStrings(want.text, got.text);
    }
}

const IxKind = enum { v1_list, v2_list, v2_dict, flat };
const IxDmg = enum { none, swapped, outside, rows, v2_lie, cross };
fn ixSe(name: []const u8, ty: ?schema.Type, rep: ?schema.FieldRepetitionType, kids: ?i32,
    lt: ?schema.LogicalType, ct: ?schema.ConvertedType) schema.SchemaElement {
    return .{ .name = name, .type = ty, .type_length = null, .repetition_type = rep, .num_children = kids,
        .logical_type = lt, .converted_type = ct, .scale = null, .precision = null, .field_id = null };
}
fn ixPage(a: A, buf: *std.ArrayList(u8), codec: schema.CompressionCodec, enc: schema.Encoding,
    raw: []const u8, v2: ?schema.DataPageHeaderV2, nvals: usize, dict_n: ?i32, first: usize) !schema.PageLocation {
    const compression = @import("../../core/parquet/compression.zig");
    const start: i64 = @intCast(buf.items.len);
    const body = if (v2) |h| blk: {
        const l: usize = @intCast(h.repetition_levels_byte_length + h.definition_levels_byte_length);
        const c = try compression.compress(a, raw[l..], codec);
        break :blk try std.mem.concat(a, u8, &.{ raw[0..l], c });
    } else try compression.compress(a, raw, codec);
    const hdr: schema.PageHeader = if (dict_n) |dn| .{ .type = .DICTIONARY_PAGE,
        .uncompressed_page_size = @intCast(raw.len), .compressed_page_size = @intCast(body.len), .crc = null,
        .dictionary_page_header = .{ .num_values = dn, .encoding = .PLAIN, .is_sorted = null },
        .data_page_header = null, .data_page_header_v2 = null }
    else if (v2) |h| .{ .type = .DATA_PAGE_V2, .uncompressed_page_size = @intCast(raw.len),
        .compressed_page_size = @intCast(body.len), .crc = null, .dictionary_page_header = null,
        .data_page_header = null, .data_page_header_v2 = h }
    else .{ .type = .DATA_PAGE, .uncompressed_page_size = @intCast(raw.len),
        .compressed_page_size = @intCast(body.len), .crc = null, .dictionary_page_header = null,
        .data_page_header_v2 = null, .data_page_header = .{ .num_values = @intCast(nvals),
            .encoding = enc, .definition_level_encoding = .RLE, .repetition_level_encoding = .RLE } };
    var hw: thrift.Writer = .init(a);
    try hdr.write(&hw);
    try buf.appendSlice(a, hw.bytes());
    try buf.appendSlice(a, body);
    return .{ .offset = start, .compressed_page_size = @intCast(@as(i64, @intCast(buf.items.len)) - start),
        .first_row_index = @intCast(first) };
}
fn ixPack(a: A, vals: []const u32, bw: u5) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    var x = ((vals.len + 7) / 8 << 1) | 1;
    while (true) : (x >>= 7) {
        try out.append(a, @as(u8, @intCast(x & 0x7f)) | @as(u8, if (x > 0x7f) 0x80 else 0));
        if (x <= 0x7f) break;
    }
    const buf = try out.addManyAsSlice(a, (vals.len + 7) / 8 * bw);
    @memset(buf, 0);
    for (vals, 0..) |v, i| for (0..bw) |b| {
        const bit = (i / 8) * bw * 8 + (i % 8) * bw + b;
        buf[bit / 8] |= @as(u8, @intCast((v >> @intCast(b)) & 1)) << @intCast(bit % 8);
    };
    return out.items;
}
fn ixLenStr(a: A, out: *std.ArrayList(u8), s: []const u8) !void {
    try out.appendSlice(a, &std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(s.len))));
    try out.appendSlice(a, s);
}
fn ixChunk(a: A, rg: *schema.RowGroup, ty: schema.Type, path: []const []const u8,
    encs: []const schema.Encoding, codec: schema.CompressionCodec, nvals: usize, doff: i64, end: usize,
    dict_off: ?i64, unp: i64, locs: []schema.PageLocation, with_oi: bool, buf: *std.ArrayList(u8)) !void {
    const sz: i64 = @intCast(@as(i64, @intCast(end)) - (dict_off orelse doff));
    var ow: thrift.Writer = .init(a);
    if (with_oi) try (schema.OffsetIndex{ .page_locations = .fromOwnedSlice(locs) }).write(&ow);
    try rg.columns.append(a, .{ .file_path = null, .file_offset = 0,
        .offset_index_offset = if (with_oi) @intCast(buf.items.len) else null,
        .offset_index_length = if (with_oi) @intCast(ow.bytes().len) else null,
        .meta_data = .{ .type = ty, .encodings = .fromOwnedSlice(try a.dupe(schema.Encoding, encs)),
            .path_in_schema = .fromOwnedSlice(try a.dupe([]const u8, path)), .codec = codec,
            .num_values = @intCast(nvals), .total_uncompressed_size = unp, .total_compressed_size = sz,
            .data_page_offset = doff, .index_page_offset = null, .dictionary_page_offset = dict_off } });
    if (with_oi) try buf.appendSlice(a, ow.bytes());
}
fn writeIndexedSplit(a: A, dir: std.Io.Dir, name: []const u8, kind: IxKind, dmg: IxDmg) !void {
    return writeSplitFile(a, dir, name, kind, dmg, .ZSTD, true, false, "parquet-cpp-arrow version 24.0.0");
}
fn writeIndexedSplitAs(
    a: A, dir: std.Io.Dir, name: []const u8, kind: IxKind, dmg: IxDmg, created_by: ?[]const u8,
) !void {
    return writeSplitFile(a, dir, name, kind, dmg, .ZSTD, true, false, created_by);
}
fn writeSplitFile(a: A, dir: std.Io.Dir, name: []const u8, kind: IxKind, dmg: IxDmg,
    codec: schema.CompressionCodec, with_oi: bool, varlen: bool, created_by: ?[]const u8) !void {
    const pages = 8;
    const per: usize = if (kind == .v2_dict) 32 else 8;
    const nrows = pages * per;
    const dim = 16_384;
    var buf: std.ArrayList(u8) = .empty;
    try buf.appendSlice(a, "PAR1");
    var items: std.ArrayList(schema.SchemaElement) = .empty;
    const is_list = kind != .flat;
    if (is_list) try items.appendSlice(a, &.{
        ixSe("schema", null, null, 2, null, null),
        ixSe("id", .INT64, .REQUIRED, null, null, null),
        ixSe("emb", null, .OPTIONAL, 1, .{ .LIST = .{} }, .LIST),
        ixSe("list", null, .REPEATED, 1, null, null),
        ixSe("element", .FLOAT, .OPTIONAL, null, null, null),
    }) else try items.appendSlice(a, &.{
        ixSe("schema", null, null, 3, null, null),
        ixSe("id", .INT64, .REQUIRED, null, null, null),
        ixSe("tag", .BYTE_ARRAY, .REQUIRED, null, .{ .STRING = .{} }, .UTF8),
        ixSe("body", .BYTE_ARRAY, .REQUIRED, null, .{ .STRING = .{} }, .UTF8),
    });
    var rg: schema.RowGroup = .{ .columns = .empty, .num_rows = @intCast(nrows), .total_byte_size = 0 };
    const id_off: i64 = @intCast(buf.items.len);
    var id_raw: std.ArrayList(u8) = .empty;
    for (0..nrows) |r| try id_raw.appendSlice(a, &std.mem.toBytes(std.mem.nativeToLittle(i64, @intCast(r))));
    const id_loc = try ixPage(a, &buf, codec, .PLAIN, id_raw.items, null, nrows, null, 0);
    const id_end = buf.items.len;
    const id_locs = try a.dupe(schema.PageLocation, &.{id_loc});
    try ixChunk(a, &rg, .INT64, &.{"id"}, &.{.PLAIN}, codec, nrows, id_off, id_end, null,
        @intCast(id_raw.items.len), id_locs, with_oi, &buf);
    if (kind == .flat) {
        const tag_dict: i64 = @intCast(buf.items.len);
        var dp: std.ArrayList(u8) = .empty;
        for ([_][]const u8{ "k0", "k1" }) |s| try ixLenStr(a, &dp, s);
        _ = try ixPage(a, &buf, .ZSTD, .PLAIN, dp.items, null, 0, 2, 0);
        const tag_off: i64 = @intCast(buf.items.len);
        const tlocs = try a.alloc(schema.PageLocation, pages);
        var tunp: i64 = @intCast(dp.items.len);
        for (0..pages) |pg| {
            const ix = try a.alloc(u32, per);
            for (ix, 0..) |*v, r| v.* = @intCast((pg * per + r) % 2);
            const pay = try std.mem.concat(a, u8, &[_][]const u8{ &.{1}, try ixPack(a, ix, 1) });
            tunp += @intCast(pay.len);
            tlocs[pg] = try ixPage(a, &buf, .ZSTD, .RLE_DICTIONARY, pay, null, per, null, pg * per);
        }
        try ixChunk(a, &rg, .BYTE_ARRAY, &.{"tag"}, &.{.RLE_DICTIONARY}, codec, nrows, tag_off, buf.items.len,
            tag_dict, tunp, tlocs, with_oi, &buf);
        const body_off: i64 = @intCast(buf.items.len);
        const blocs = try a.alloc(schema.PageLocation, pages);
        var bunp: i64 = 0;
        const pad = try a.alloc(u8, dim * 4);
        @memset(pad, 'a');
        for (0..pages) |pg| {
            var pay: std.ArrayList(u8) = .empty;
            for (0..per) |r| {
                pad[0] = @intCast('A' + ((pg * per + r) % 26));
                try ixLenStr(a, &pay, pad);
            }
            bunp += @intCast(pay.items.len);
            blocs[pg] = try ixPage(a, &buf, .ZSTD, .PLAIN, pay.items, null, per, null, pg * per);
        }
        if (dmg == .swapped) std.mem.swap(schema.PageLocation, &blocs[0], &blocs[1]);
        if (dmg == .outside) blocs[pages - 1].compressed_page_size += 1024;
        if (dmg == .rows) blocs[5].first_row_index += 1;
        try ixChunk(a, &rg, .BYTE_ARRAY, &.{"body"}, &.{.PLAIN}, codec, nrows, body_off, buf.items.len, null,
            bunp, blocs, with_oi, &buf);
    } else {
        const is_dict = kind == .v2_dict;
        const emb_dict: ?i64 = if (is_dict) @intCast(buf.items.len) else null;
        var eunp: i64 = 0;
        if (is_dict) {
            var dp: std.ArrayList(u8) = .empty;
            for (0..17) |k| {
                const fv: f32 = @floatFromInt(k + 1);
                try dp.appendSlice(a, &std.mem.toBytes(std.mem.nativeToLittle(u32, @bitCast(fv))));
            }
            _ = try ixPage(a, &buf, codec, .PLAIN, dp.items, null, 0, 17, 0);
            eunp += @intCast(dp.items.len);
        }
        const emb_off: i64 = @intCast(buf.items.len);
        const elocs = try a.alloc(schema.PageLocation, pages);
        var nvals: usize = 0;
        for (0..pages) |pg| {
            var reps: std.ArrayList(u32) = .empty;
            var defs: std.ArrayList(u32) = .empty;
            var vals: std.ArrayList(u8) = .empty;
            var dix: std.ArrayList(u32) = .empty;
            var nulls: i32 = 0;
            if (dmg == .cross and pg == 1) for (dim / 2..dim) |d| {
                try reps.append(a, 1);
                try defs.append(a, 3);
                const fv: f32 = @floatFromInt(((per - 1) * 7 + d) % 17 + 1);
                try vals.appendSlice(a, &std.mem.toBytes(std.mem.nativeToLittle(u32, @bitCast(fv))));
            };
            for (0..per) |r| if (r == 0 or r == 1) {
                try reps.append(a, 0);
                try defs.append(a, @intFromBool(r == 1));
                nulls += 1;
            } else for (0..if (dmg == .cross and pg == 0 and r == per - 1)
                dim / 2
            else if (varlen and r == 3)
                dim - 2
            else
                dim) |d| {
                try reps.append(a, @intFromBool(d > 0));
                if (r == 2 and d == 1) {
                    try defs.append(a, 2);
                    nulls += 1;
                } else {
                    try defs.append(a, 3);
                    const idx: u32 = @intCast(((pg * per + r) * 7 + d) % 17);
                    if (is_dict) {
                        try dix.append(a, idx);
                    } else {
                        const fv: f32 = @floatFromInt(idx + 1);
                        try vals.appendSlice(a, &std.mem.toBytes(std.mem.nativeToLittle(u32, @bitCast(fv))));
                    }
                }
            };
            const rb = try ixPack(a, reps.items, 1);
            const db = try ixPack(a, defs.items, 2);
            var pay: std.ArrayList(u8) = .empty;
            const v2 = kind == .v2_list or is_dict;
            if (v2) try pay.appendSlice(a, rb) else try ixLenStr(a, &pay, rb);
            if (v2) try pay.appendSlice(a, db) else try ixLenStr(a, &pay, db);
            if (is_dict) {
                try pay.append(a, 5);
                try pay.appendSlice(a, try ixPack(a, dix.items, 5));
            } else {
                try pay.appendSlice(a, vals.items);
            }
            const nr: i32 = @intCast(if (dmg == .v2_lie and pg == 2)
                per + 1
            else if (dmg == .v2_lie and pg == 6)
                per - 1
            else
                per);
            const enc: schema.Encoding = if (is_dict) .RLE_DICTIONARY else .PLAIN;
            const v2h: ?schema.DataPageHeaderV2 = if (v2) .{ .num_values = @intCast(reps.items.len),
                .num_nulls = nulls, .num_rows = nr, .encoding = enc,
                .repetition_levels_byte_length = @intCast(rb.len), .definition_levels_byte_length = @intCast(db.len),
                .is_compressed = codec != .UNCOMPRESSED } else null;
            eunp += @intCast(pay.items.len);
            elocs[pg] = try ixPage(a, &buf, codec, enc, pay.items, v2h, reps.items.len, null, pg * per);
            nvals += reps.items.len;
        }
        if (dmg == .swapped) std.mem.swap(schema.PageLocation, &elocs[0], &elocs[1]);
        if (dmg == .outside) elocs[pages - 1].compressed_page_size += 1024;
        if (dmg == .rows) elocs[5].first_row_index += 1;
        const encs: []const schema.Encoding = if (is_dict) &.{ .RLE_DICTIONARY, .RLE } else &.{ .PLAIN, .RLE };
        try ixChunk(a, &rg, .FLOAT, &.{ "emb", "list", "element" }, encs, codec, nvals, emb_off,
            buf.items.len, emb_dict, eunp, elocs, with_oi, &buf);
    }
    var meta: schema.FileMetaData = .{ .version = if (kind == .v2_list or kind == .v2_dict) 2 else 1, .schema = items,
        .num_rows = @intCast(nrows), .created_by = created_by, .row_groups = .empty };
    try meta.row_groups.append(a, rg);
    var fw: thrift.Writer = .init(a);
    try meta.write(&fw);
    try buf.appendSlice(a, fw.bytes());
    try buf.appendSlice(a, &std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(fw.bytes().len))));
    try buf.appendSlice(a, "PAR1");
    try dir.writeFile(io, .{ .sub_path = name, .data = buf.items });
}

test "engine read: compressed OffsetIndex splits V1/V2 lists and flat chunks and checks damaged indexes" {
    var folder: Folder = undefined;
    try folder.init();
    defer folder.deinit();
    const a = folder.arena.allocator();
    defer split.absent = false;
    for ([_]IxKind{ .v1_list, .v2_list, .v2_dict, .flat }) |kind| {
        const name = @tagName(kind);
        try writeIndexedSplit(a, folder.tmp.dir, name, kind, .none);
        const sql = try folder.with(if (kind == .flat)
            "SELECT id, tag, length(body) AS n FROM $ WHERE tag = 'k0' OR id % 8 = 3 ORDER BY id"
        else
            "SELECT id, emb FROM $ ORDER BY id", name);
        const want = try answer(a, sql, .{ .workers = 1 }, null);
        try t.expectEqual(null, want.failed);
        for ([_]usize{ 4, 16 }) |w| {
            const got = try answer(a, sql, .{ .workers = w, .all_workers = true }, 1 << 10);
            try t.expect(got.failed == null and got.divided > 0);
            try t.expectEqualStrings(want.text, got.text);
        }
        const sa = try answer(a, sql, .{ .workers = 4, .all_workers = true, .scan_all = true }, 1 << 10);
        try t.expect(sa.failed == null);
        if (kind != .flat) try t.expectEqual(0, sa.divided);
        try t.expectEqualStrings(want.text, sa.text);
        if (kind == .flat) {
            split.absent = true;
            const cold = try answer(a, sql, .{ .workers = 4, .all_workers = true }, 1 << 10);
            split.absent = false;
            try t.expect(cold.failed == null and cold.divided > 0);
            try t.expectEqualStrings(want.text, cold.text);
            const miss = try folder.with("SELECT id FROM $ WHERE tag = 'nope'", name);
            const mg = try answer(a, miss, .{ .workers = 4, .all_workers = true }, 1 << 10);
            try t.expect(mg.failed == null and mg.text.len == 0);
        }
        for ([_]IxDmg{ .swapped, .outside }) |dmg| {
            try writeIndexedSplit(a, folder.tmp.dir, "bad", kind, dmg);
            const bsql = try folder.with(if (kind == .flat)
                "SELECT id, tag, length(body) AS n FROM $ WHERE tag = 'k0' OR id % 8 = 3 ORDER BY id"
            else
                "SELECT id, emb FROM $ ORDER BY id", "bad");
            const bg = try answer(a, bsql, .{ .workers = 4, .all_workers = true }, 1 << 10);
            try t.expect(bg.failed == null);
            try t.expectEqualStrings(want.text, bg.text);
        }
        try writeIndexedSplit(a, folder.tmp.dir, "rows", kind, .rows);
        const rsql = try folder.with(if (kind == .flat)
            "SELECT id, tag, length(body) AS n FROM $ WHERE tag = 'k0' OR id % 8 = 3 ORDER BY id"
        else
            "SELECT id, emb FROM $ ORDER BY id", "rows");
        const rg = try answer(a, rsql, .{ .workers = 4, .all_workers = true }, 1 << 10);
        split.absent = true;
        const rc = try answer(a, rsql, .{ .workers = 4, .all_workers = true }, 1 << 10);
        split.absent = false;
        if (kind == .flat) {
            try t.expect(rg.failed == null and rc.failed == null);
            try t.expectEqualStrings(want.text, rg.text);
            try t.expectEqualStrings(want.text, rc.text);
        } else if (kind == .v1_list) {
            try t.expectEqual(@as(?anyerror, error.IndexDisagrees), rg.failed);
            try t.expectEqual(@as(?anyerror, error.IndexDisagrees), rc.failed);
        } else {
            try t.expect(rg.failed == null and rg.divided == 0);
            try t.expectEqualStrings(want.text, rg.text);
            try t.expectEqual(@as(?anyerror, error.IndexDisagrees), rc.failed);
        }
        const rs = try answer(a, rsql, .{ .workers = 4, .all_workers = true, .scan_all = true }, 1 << 10);
        try t.expect(rs.failed == null);
        try t.expectEqualStrings(want.text, rs.text);
    }
    try writeIndexedSplit(a, folder.tmp.dir, "v2lie", .v2_list, .v2_lie);
    const lsql = try folder.with("SELECT id, emb FROM $ ORDER BY id", "v2lie");
    const lg = try answer(a, lsql, .{ .workers = 4, .all_workers = true }, 1 << 10);
    try t.expectEqual(@as(?anyerror, error.UnexpectedPage), lg.failed);
    split.absent = true;
    const lc = try answer(a, lsql, .{ .workers = 4, .all_workers = true }, 1 << 10);
    split.absent = false;
    try t.expectEqual(@as(?anyerror, error.IndexDisagrees), lc.failed);
    const ls = try answer(a, lsql, .{ .workers = 4, .all_workers = true, .scan_all = true }, 1 << 10);
    try t.expectEqual(@as(?anyerror, error.UnexpectedPage), ls.failed);
    // Unlisted, versionless, and pre-41 parquet-rs list OffsetIndexes are ignored locally too.
    for ([_]?[]const u8{ "parquet-rs version 40.0.0", "parquet-go version latest", null }) |writer| {
        try writeIndexedSplitAs(a, folder.tmp.dir, "untrusted", .v1_list, .cross, writer);
        for ([_][]const u8{ "SELECT id, emb FROM $ WHERE id = 7", "SELECT id, emb FROM $ ORDER BY id" }) |tmpl| {
            const sql = try folder.with(tmpl, "untrusted");
            const want = try answer(a, sql, .{ .workers = 1 }, null);
            try t.expectEqual(null, want.failed);
            if (tmpl[tmpl.len - 1] == '7') try t.expectEqual(@as(usize, 16_384), std.mem.count(u8, want.text, ","));
            for ([_]usize{ 4, 16 }) |w| {
                const got = try answer(a, sql, .{ .workers = w, .all_workers = true }, 1 << 10);
                try t.expect(got.failed == null and got.divided == 0);
                try t.expectEqualStrings(want.text, got.text);
            }
            const sa = try answer(a, sql, .{ .workers = 16, .all_workers = true, .scan_all = true }, 1 << 10);
            try t.expect(sa.failed == null and sa.divided == 0);
            try t.expectEqualStrings(want.text, sa.text);
        }
    }
}

test "engine read: V2 lists without OffsetIndex split when rep levels match and reject lying headers" {
    var folder: Folder = undefined;
    try folder.init();
    defer folder.deinit();
    const a = folder.arena.allocator();
    defer split.absent = false;
    for ([_]IxKind{ .v2_list, .v2_dict }) |kind| {
        const name = @tagName(kind);
        try writeSplitFile(a, folder.tmp.dir, name, kind, .none, .ZSTD, false, true, null);
        const sql = try folder.with("SELECT id, emb FROM $ ORDER BY id", name);
        const want = try answer(a, sql, .{ .workers = 1 }, null);
        try t.expectEqual(null, want.failed);
        for ([_]usize{ 4, 16 }) |w| {
            const got = try answer(a, sql, .{ .workers = w, .all_workers = true }, 1 << 10);
            try t.expect(got.failed == null and got.divided > 0);
            try t.expectEqualStrings(want.text, got.text);
        }
        const fsql = try folder.with("SELECT id, emb FROM $ WHERE id >= 24 ORDER BY id", name);
        const fwant = try answer(a, fsql, .{ .workers = 1 }, null);
        const fgot = try answer(a, fsql, .{ .workers = 4, .all_workers = true }, 1 << 10);
        try t.expect(fwant.failed == null and fgot.failed == null and fgot.divided > 0);
        try t.expectEqualStrings(fwant.text, fgot.text);
        const sa = try answer(a, sql, .{ .workers = 4, .all_workers = true, .scan_all = true }, 1 << 10);
        try t.expect(sa.failed == null and sa.divided == 0);
        try t.expectEqualStrings(want.text, sa.text);
        split.absent = true;
        const cold = try answer(a, sql, .{ .workers = 4, .all_workers = true }, 1 << 10);
        split.absent = false;
        try t.expect(cold.failed == null and cold.divided == 0);
        try t.expectEqualStrings(want.text, cold.text);
    }
    for ([_]schema.CompressionCodec{ .ZSTD, .UNCOMPRESSED }) |codec| {
        try writeSplitFile(a, folder.tmp.dir, "v2lie_nooi", .v2_list, .v2_lie, codec, false, true, null);
        for ([_][]const u8{
            "SELECT id, emb FROM $ ORDER BY id",
            "SELECT id, emb FROM $ WHERE id >= 24 ORDER BY id",
        }) |tmpl| {
            const lsql = try folder.with(tmpl, "v2lie_nooi");
            const lg = try answer(a, lsql, .{ .workers = 4, .all_workers = true }, 1 << 10);
            try t.expectEqual(0, lg.divided);
            try t.expectEqual(@as(?anyerror, error.UnexpectedPage), lg.failed);
            split.absent = true;
            const lc = try answer(a, lsql, .{ .workers = 4, .all_workers = true }, 1 << 10);
            split.absent = false;
            try t.expectEqual(@as(?anyerror, error.UnexpectedPage), lc.failed);
            const ls = try answer(a, lsql, .{ .workers = 4, .all_workers = true, .scan_all = true }, 1 << 10);
            if (codec != .UNCOMPRESSED) try t.expectEqual(0, ls.divided);
            try t.expectEqual(@as(?anyerror, error.UnexpectedPage), ls.failed);
        }
    }
    try writeSplitFile(a, folder.tmp.dir, "v1_nooi", .v1_list, .none, .ZSTD, false, true, null);
    const v1sql = try folder.with("SELECT id, emb FROM $ ORDER BY id", "v1_nooi");
    const v1want = try answer(a, v1sql, .{ .workers = 1 }, null);
    const v1got = try answer(a, v1sql, .{ .workers = 4, .all_workers = true }, 1 << 10);
    try t.expect(v1want.failed == null and v1got.failed == null and v1got.divided == 0);
    try t.expectEqualStrings(v1want.text, v1got.text);
    // Unlisted writers with V2 pages and an OffsetIndex fall back to proven rep-level splits.
    try writeSplitFile(a, folder.tmp.dir, "hy_ok", .v2_list, .none, .ZSTD, true, true, "hyparquet");
    const hsql = try folder.with("SELECT id, emb FROM $ ORDER BY id", "hy_ok");
    const hwant = try answer(a, hsql, .{ .workers = 1 }, null);
    for ([_]usize{ 4, 16 }) |w| {
        const hgot = try answer(a, hsql, .{ .workers = w, .all_workers = true }, 1 << 10);
        try t.expect(hwant.failed == null and hgot.failed == null and hgot.divided > 0);
        try t.expectEqualStrings(hwant.text, hgot.text);
    }
    try writeSplitFile(a, folder.tmp.dir, "hy_bad", .v2_list, .v2_lie, .ZSTD, true, false, "hyparquet");
    const bsql = try folder.with("SELECT id, emb FROM $ ORDER BY id", "hy_bad");
    const bgot = try answer(a, bsql, .{ .workers = 4, .all_workers = true }, 1 << 10);
    try t.expectEqual(@as(usize, 0), bgot.divided);
    try t.expectEqual(@as(?anyerror, error.UnexpectedPage), bgot.failed);
    try writeSplitFile(a, folder.tmp.dir, "hy_cross", .v2_list, .cross, .ZSTD, true, false, "hyparquet");
    for ([_][]const u8{ "SELECT id, emb FROM $ WHERE id = 7", "SELECT id, emb FROM $ ORDER BY id" }) |tmpl| {
        const csql = try folder.with(tmpl, "hy_cross");
        const cwant = try answer(a, csql, .{ .workers = 1 }, null);
        try t.expect(cwant.failed == null and cwant.divided == 0);
        if (tmpl[tmpl.len - 1] == '7') try t.expectEqual(@as(usize, 16_384), std.mem.count(u8, cwant.text, ","));
        for ([_]usize{ 4, 16 }) |w| {
            const cgot = try answer(a, csql, .{ .workers = w, .all_workers = true }, 1 << 10);
            try t.expect(cgot.failed == null and cgot.divided == 0);
            try t.expectEqualStrings(cwant.text, cgot.text);
        }
        const csa = try answer(a, csql, .{ .workers = 16, .all_workers = true, .scan_all = true }, 1 << 10);
        try t.expect(csa.failed == null and csa.divided == 0);
        try t.expectEqualStrings(cwant.text, csa.text);
    }
}
