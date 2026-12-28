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
            .created_by = "zpq",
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
        .created_by = "zpq",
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
