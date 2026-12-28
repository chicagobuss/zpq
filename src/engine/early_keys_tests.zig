//! A reader that asks a join's other side in the place of the probe: the same rows as from one that can't, and no key is
//! asked for twice.
const std = @import("std");
const t = std.testing;
const query = @import("query.zig");
const choose = @import("choose.zig");
const shapes = @import("shapes.zig");
const counts = @import("read/counts.zig");
const value = @import("work/rows.zig").value;
const parquet = @import("output/parquet.zig");
const read = @import("read.zig");
const C = @import("contract.zig");

const file = "ci/fixtures/parquet/dictionary_fallback.parquet";
const rows = 6000;

/// `k` in row `id` of the file: in the first of two row groups partly in plain pages, in the second all in a dictionary.
fn kOf(id: usize) ?usize {
    if (id % 7 == 0) return null;
    return 2 * (if (id < 3000) id else id % 50);
}

const Case = struct {
    /// After SELECT id, k FROM {s} WHERE. `{k}` is the Parquet file, also where the other side is read from.
    where: []const u8,
    first: *const fn (usize) bool,
    /// What each probe lets through of the rows it is asked for, in order.
    probes: []const *const fn (usize) bool,
    /// With no key at all there is no row group to read.
    unread: bool = false,
};

const Of = struct {
    fn all(_: usize) bool {
        return true;
    }
    fn none(_: usize) bool {
        return false;
    }
    fn after100(id: usize) bool {
        return id > 100;
    }
    /// The even numbers below 1000 but for those of multiples of 7: `k` of the first 500 rows.
    fn early(id: usize) bool {
        const k = kOf(id) orelse return false;
        return k < 1000 and k / 2 % 7 != 0;
    }
    fn notEarly(id: usize) bool {
        return kOf(id) != null and !early(id);
    }
    fn missing(id: usize) bool {
        return !early(id);
    }
    fn lowOfFive(id: usize) bool {
        return id % 5 < 3;
    }
};

fn run(a: std.mem.Allocator, sql: []const u8, workers: usize, memory: ?usize) ![]const u8 {
    return runWith(a, sql, .{ .workers = workers, .memory = memory, .all_workers = true });
}

fn runWith(a: std.mem.Allocator, sql: []const u8, settings: choose.Settings) ![]const u8 {
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, settings, null, null);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return out.written();
}

test "engine read: a probe that the reader asked for isn't asked again, and any other is" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // The same rows from a reader that can't ask for keys.
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var text: std.Io.Writer.Allocating = .init(a);
    try text.writer.writeAll("id,k\n");
    for (0..rows) |id| {
        if (kOf(id)) |k| try text.writer.print("{d},{d}\n", .{ id, k }) else try text.writer.print("{d},\n", .{id});
    }
    try tmp.dir.writeFile(t.io, .{ .sub_path = "f.csv", .data = text.written() });
    const csv = try tmp.dir.realPathFileAlloc(t.io, "f.csv", a);

    for ([_]Case{
        // The second key is worked out, so the reader can ask only for the first.
        .{
            .where = "id > 100 AND k IN (SELECT k FROM {k} WHERE id < 500) " ++
                "AND id % 5 IN (SELECT id FROM {k} WHERE id < 3)",
            .first = Of.after100,
            .probes = &.{ Of.early, Of.lowOfFive },
        },
        .{ .where = "k IN (SELECT k FROM {k} WHERE id < 500)", .first = Of.all, .probes = &.{Of.early} },
        .{ .where = "k IN (SELECT id FROM {k} WHERE id < 0)", .first = Of.all, .probes = &.{Of.none}, .unread = true },
        // A NULL among the others leaves every answer open, and with no others at all even NULL isn't among them.
        .{ .where = "k NOT IN (SELECT k FROM {k} WHERE id < 500)", .first = Of.all, .probes = &.{Of.none} },
        .{ .where = "k NOT IN (SELECT id FROM {k} WHERE id < 0)", .first = Of.all, .probes = &.{Of.all} },
        .{
            .where = "k NOT IN (SELECT k FROM {k} WHERE id < 500 AND k IS NOT NULL)",
            .first = Of.all,
            .probes = &.{Of.notEarly},
        },
        .{
            .where = "id > 100 AND NOT EXISTS (SELECT 1 FROM {k} b WHERE b.k = a.k AND b.id < 500)",
            .first = Of.after100,
            .probes = &.{Of.missing},
        },
    }) |case| for ([_][]const u8{ file, csv }) |path| {
        const other = try std.fmt.allocPrint(a, "'{s}'", .{file});
        const where = try std.mem.replaceOwned(u8, a, case.where, "{k}", other);
        const sql = try std.fmt.allocPrint(a, "SELECT id, k FROM '{s}' a WHERE {s} ORDER BY id", .{ path, where });
        errdefer std.debug.print("{s}\n", .{sql});
        var want: std.Io.Writer.Allocating = .init(a);
        var asked: usize = 0;
        for (0..rows) |id| {
            if (!case.first(id)) continue;
            const stays = for (case.probes) |lets| {
                asked += 1;
                if (!lets(id)) break false;
            } else true;
            if (!stays) continue;
            // `k` was asked for and goes out too: as codes at first, then from plain pages, and with NULLs.
            if (kOf(id)) |k| {
                try want.writer.print("{{\"id\":{d},\"k\":{d}}}\n", .{ id, k });
            } else try want.writer.print("{{\"id\":{d},\"k\":null}}\n", .{id});
        }
        for ([_]usize{ 1, 4 }) |workers| for ([_]?usize{ null, 64 << 20 }) |memory| {
            _ = counts.take(.keys_asked);
            try t.expectEqualStrings(want.written(), try run(a, sql, workers, memory));
            try t.expectEqual(path.ptr == csv.ptr or case.unread, counts.take(.keys_asked) == 0);
            // NOT IN knows without looking what becomes of a NULL, and of any row if there is nothing or a NULL.
            const looked = shapes.rowsBy(.join_passes_on);
            const all = !case.unread and std.mem.indexOf(u8, sql, "NOT IN") == null;
            if (all) try t.expectEqual(asked, looked) else try t.expect(looked <= asked);
        };
    };
}

test "engine read: a dictionary without any of a join's keys rules its row group out, whoever asks for them" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    // No `k` is odd. Only the second row group has all of them in its dictionary.
    const sql = "SELECT id, k FROM '" ++ file ++ "' WHERE k IN (SELECT id FROM '" ++ file ++ "' WHERE id < 90 AND id % 2 = 1)";
    for ([_]usize{ 1, 4 }) |workers| {
        _ = counts.take(.ruled_out_by_dictionary);
        _ = counts.take(.keys_asked);
        try t.expectEqualStrings("", try run(arena.allocator(), sql, workers, null));
        try t.expectEqual(1, counts.take(.ruled_out_by_dictionary));
        try t.expect(counts.take(.keys_asked) > 0);
    }
}

test "engine read: a footer without any of a join's keys rules its row group out" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // In row group 1 every `k` is <= 98, so the footer rules it out for build keys in (500, 600).
    const sql = "SELECT id, k FROM '" ++ file ++
        "' WHERE k IN (SELECT id FROM '" ++ file ++ "' WHERE id > 500 AND id < 600) ORDER BY id";
    var want: std.Io.Writer.Allocating = .init(a);
    for (0..rows) |id| if (kOf(id)) |k| if (k > 500 and k < 600) {
        try want.writer.print("{{\"id\":{d},\"k\":{d}}}\n", .{ id, k });
    };
    for ([_]usize{ 1, 4 }) |workers| {
        _ = counts.take(.ruled_out_by_dictionary);
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true }, null, null);
        defer q.deinit();
        var out: std.Io.Writer.Allocating = .init(a);
        var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        const got = (try q.runInto(t.allocator, sink.sink(), true)).summary;
        try t.expectEqualStrings(want.written(), out.written());
        try t.expectEqual(@as(usize, 0), counts.take(.ruled_out_by_dictionary));
        try t.expectEqual(@as(u64, 0), got.dict_pruned);
        try t.expectEqual(@as(u64, 2), got.row_groups_pruned);
    }
}

test "engine read: each arm of a UNION ALL asks with its own lookup" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const sql = "SELECT count(*) AS n, sum(k) AS s FROM (SELECT id, k FROM '" ++ file ++ "' UNION ALL SELECT k, id FROM '" ++
        file ++ "') u (id, k) WHERE k IN (SELECT id FROM '" ++ file ++ "' WHERE id < 90)";
    var n: usize = 0;
    var sum: usize = 0;
    for (0..rows) |id| {
        if (kOf(id)) |k| if (k < 90) {
            n += 1;
            sum += k;
        };
        if (id < 90) {
            n += 1;
            sum += id;
        }
    }
    const want = try std.fmt.allocPrint(a, "{{\"n\":{d},\"s\":{d}}}\n", .{ n, sum });
    for ([_]usize{ 1, 4 }) |workers| try t.expectEqualStrings(want, try run(a, sql, workers, null));
}

test "engine read: a row that a join leaves out still fails where a step before the join does" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // `x` can't be worked out for row 4000, and that row has no partner.
    for ([_][]const u8{ "x", "id" }) |key| {
        const sql = try std.fmt.allocPrint(a, "SELECT id FROM (SELECT id, 1 // (id - 4000) AS x FROM '{s}') a " ++
            "WHERE {s} IN (SELECT id FROM '{s}' WHERE id < 3)", .{ file, key, file });
        errdefer std.debug.print("{s}\n", .{sql});
        _ = counts.take(.keys_asked);
        const got = run(a, sql, 1, null);
        if (std.mem.eql(u8, key, "x")) try t.expectError(error.DivisionByZero, got) else _ = got catch {};
        try t.expectEqual(0, counts.take(.keys_asked));
    }
}

test "engine read: a probe that isn't asked again still passes on only the columns that are needed" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const first = "k IN (SELECT k FROM '" ++ file ++ "' WHERE id < 500)";
    const Shown = struct { sql: []const u8, few: bool = false };
    for ([_]Shown{
        // Nobody needs `k` after its probe, so the second probe finds `id` where `k` was.
        .{ .sql = "SELECT id FROM '" ++ file ++ "' a WHERE " ++ first ++ " AND id IN (SELECT id FROM '" ++ file ++ "')" },
        // A join stands in between. It leaves so few rows that they go on without gaps.
        .{ .few = true, .sql = "SELECT a.id FROM '" ++ file ++ "' a JOIN (SELECT id AS i FROM '" ++ file ++
            "' WHERE id % 50 = 3) b ON a.id = b.i WHERE a." ++ first },
    }) |shown| {
        errdefer std.debug.print("{s}\n", .{shown.sql});
        var want: std.Io.Writer.Allocating = .init(a);
        for (0..rows) |id| {
            if (Of.early(id) and (!shown.few or id % 50 == 3)) try want.writer.print("{{\"id\":{d}}}\n", .{id});
        }
        for ([_]usize{ 1, 4 }) |workers| for ([_]?usize{ null, 64 << 20 }) |memory| {
            _ = counts.take(.keys_asked);
            try t.expectEqualStrings(want.written(), try run(a, shown.sql, workers, memory));
            try t.expect(counts.take(.keys_asked) > 0);
        };
    }
}

test "engine read: of several joins the one that leaves the fewest rows is asked first, wherever it stands" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const half = " JOIN (SELECT id AS i FROM '" ++ file ++ "' WHERE id % 2 = 1) b ON a.id = b.i";
    const few = " JOIN (SELECT id AS i FROM '" ++ file ++ "' WHERE id % 50 = 2) c ON a.k = c.i";
    var want: std.Io.Writer.Allocating = .init(a);
    var both: usize = 0;
    var one: usize = 0;
    for (0..rows) |id| {
        const k = kOf(id) orelse continue;
        if (k % 50 != 2) continue;
        one += 1;
        if (id % 2 != 1) continue;
        both += 1;
        try want.writer.print("{{\"id\":{d},\"k\":{d}}}\n", .{ id, k });
    }
    for ([_][]const u8{ half ++ few, few ++ half }) |joins| for ([_]usize{ 1, 4 }) |workers| {
        const sql = try std.fmt.allocPrint(a, "SELECT a.id, a.k FROM '{s}' a{s} ORDER BY a.id", .{ file, joins });
        errdefer std.debug.print("{s}\n", .{sql});
        _ = shapes.rowsBy(.join_passes_on);
        try t.expectEqualStrings(want.written(), try run(a, sql, workers, null));
        // The one with few keys is asked for all rows: by the read, or by its join if that is the first. The other one
        // only sees what is left, and then a join after the read's question asks again.
        try t.expect(shapes.rowsBy(.join_passes_on) <= rows + one + both);
    };
}

test "engine read: a join that pairs rows is asked only for what it surely drops" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const of = "FROM '" ++ file ++ "' ";
    // The first join of all looks the keys up right after the read, so nobody asks for those. This one drops no row.
    const all_of = "a JOIN '" ++ file ++ "' c ON c.id = a.id ";
    const from = "SELECT a.id, a.k, b.id AS other " ++ of ++ all_of;
    const some = "(SELECT id, k, id % 50 AS low " ++ of ++ "WHERE id > 2900 AND id < 3100) b ";
    for ([_]struct { []const u8, bool }{
        .{ "SELECT a.id, a.k, b.id AS other " ++ of ++ "a JOIN " ++ some ++ "ON a.id = b.id", false },
        .{ "SELECT a.id, a.k, b.id AS other " ++ of ++ "a JOIN '" ++ file ++ "' c ON c.id = a.k JOIN " ++ some ++ "ON a.id = b.id", true },
        // Many have the same key, and some have none, on both sides.
        .{ from ++ "JOIN " ++ some ++ "ON a.k = b.k", true },
        .{ from ++ "JOIN " ++ some ++ "ON a.k = b.k AND b.id < a.id", true },
        .{ from ++ "JOIN " ++ some ++ "ON a.id = b.id AND a.k = b.k", true },
        .{ "SELECT a.id, a.k " ++ of ++ all_of ++ "WHERE EXISTS (SELECT 1 FROM " ++ some ++ "WHERE a.k = b.k AND b.id < a.id)", true },
        // Nothing is held, so nothing is read.
        .{ "SELECT a.id, a.k, b.id AS other " ++ of ++ "a JOIN " ++ some ++ "ON a.id = b.id AND b.id < 0", false },
        // What finds nothing goes on.
        .{ from ++ "LEFT JOIN " ++ some ++ "ON a.id = b.id", false },
        .{ "SELECT a.id, a.k " ++ of ++ all_of ++ "WHERE NOT EXISTS (SELECT 1 FROM " ++ some ++ "WHERE a.k = b.k AND b.id < a.id)", false },
        // A key that is worked out isn't there yet.
        .{ from ++ "JOIN " ++ some ++ "ON a.id % 50 = b.low", false },
        // All rows are there, so there is nothing to spare.
        .{ from ++ "JOIN '" ++ file ++ "' b ON a.id = b.id", false },
        // Row 3000 has no key, for which the join fails if a row comes to it.
        .{ from ++ "JOIN (SELECT id, k " ++ of ++ "WHERE id > 2900) b ON a.id = 1 // (b.id - 3000)", false },
    }) |case| {
        const sql, const asks = case;
        errdefer std.debug.print("{s}\n", .{sql});
        const want = runWith(a, sql, .{ .workers = 1, .scan_all = true });
        for ([_]usize{ 1, 4 }) |workers| for ([_]?usize{ null, 64 << 20 }) |memory| {
            _ = counts.take(.keys_asked);
            const got = run(a, sql, workers, memory);
            if (want) |all| try t.expectEqualStrings(all, try got) else |err| try t.expectError(err, got);
            try t.expectEqual(asks, counts.take(.keys_asked) > 0);
        };
    }
}

/// Three row groups with the same number of texts each. Most of them are in all three, but in none by the same code.
const Repeated = struct {
    const rows_a_group = 40_000;
    const texts = 300;

    fn number(id: usize, column: usize) ?usize {
        const at = id % rows_a_group;
        if (at % 11 == column) return null;
        // Both columns have the same dictionary, and mostly another entry of it in a row.
        return (at / (1 + column * 7) * 13) % texts + id / rows_a_group * 100;
    }

    fn write(a: std.mem.Allocator, dir: std.Io.Dir) !void {
        var text: std.Io.Writer.Allocating = .init(a);
        try text.writer.writeAll("id,k,l\n");
        for (0..3 * rows_a_group) |id| {
            try text.writer.print("{d}", .{id});
            for (0..2) |column| {
                try text.writer.writeAll(",");
                if (number(id, column)) |n| try text.writer.print("key-{d:0>4}", .{n});
            }
            try text.writer.writeAll("\n");
        }
        try dir.writeFile(t.io, .{ .sub_path = "a.csv", .data = text.written() });
        const path = try dir.realPathFileAlloc(t.io, "a.csv", a);
        const sql = try std.fmt.allocPrint(a, "SELECT id, k, l FROM '{s}'", .{path});
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = 1 }, null, null);
        defer q.deinit();
        const out = try parquet.ParquetSink.init(a, q.schema(), null);
        defer out.deinit();
        out.options.cuts.rows = rows_a_group;
        _ = try q.run(t.allocator, out.sink());
        try dir.writeFile(t.io, .{ .sub_path = "a.parquet", .data = out.committed });
        for ([_]usize{ 2, 75, 125 }) |every| {
            text = .init(a);
            try text.writer.writeAll("k\n");
            var n: usize = 0;
            while (n < 2 * texts) : (n += every) try text.writer.print("key-{d:0>4}\n", .{n});
            const name = try std.fmt.allocPrint(a, "every-{d}.csv", .{every});
            try dir.writeFile(t.io, .{ .sub_path = name, .data = text.written() });
        }
    }
};

test "engine read: a dictionary is compared with a join's keys once, and never taken for the one before it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try Repeated.write(a, tmp.dir);
    // One join, two of one column with other keys each, and two of columns whose dictionaries are the same. With half
    // of the texts among the keys the probe is left to look them up. Two joins of one column ask only for the keys that
    // both have, so each row group holds one of those: without any it isn't read at all.
    const Join = struct { column: usize, every: usize };
    for ([_][]const Join{
        &.{.{ .column = 0, .every = 75 }},
        &.{ .{ .column = 0, .every = 75 }, .{ .column = 0, .every = 125 } },
        &.{ .{ .column = 0, .every = 125 }, .{ .column = 1, .every = 75 } },
        &.{ .{ .column = 0, .every = 75 }, .{ .column = 1, .every = 75 } },
        &.{.{ .column = 1, .every = 2 }},
    }) |joins| {
        var text: std.Io.Writer.Allocating = .init(a);
        try text.writer.writeAll("SELECT count(*) AS n, sum(a.id) AS s FROM '$/a.parquet' a");
        for (joins, 0..) |join, i| {
            const own = if (join.column == 0) "k" else "l";
            try text.writer.print(" JOIN '$/every-{d}.csv' b{d} ON b{d}.k = a.{s}", .{ join.every, i, i, own });
        }
        const sql = try std.mem.replaceOwned(u8, a, text.written(), "$", try tmp.dir.realPathFileAlloc(t.io, ".", a));
        errdefer std.debug.print("{s}\n", .{sql});
        var n: usize = 0;
        var sum: usize = 0;
        for (0..3 * Repeated.rows_a_group) |id| {
            for (joins) |join| {
                if ((Repeated.number(id, join.column) orelse break) % join.every != 0) break;
            } else {
                n += 1;
                sum += id;
            }
        }
        const want = try std.fmt.allocPrint(a, "{{\"n\":{d},\"s\":{d}}}\n", .{ n, sum });
        for ([_]usize{ 1, 2, 5 }) |workers| for ([_]?usize{ null, 64 << 20 }) |memory| {
            _ = counts.take(.dictionary_matched);
            try t.expectEqualStrings(want, try run(a, sql, workers, memory));
            // Each row group has three tiles.
            const asks: usize = if (joins[0].every == 2) 0 else 3 * joins.len;
            try t.expectEqual(asks, counts.take(.dictionary_matched));
        };
    }
}

test "engine read: what a dictionary has of the keys says nothing of the plain pages after it, nor of another cut" {
    const waits: C.Cut = .{ .keys_of = .{ .producer = .of(0), .at = .{ .column = .of(1) } } };
    const plan: C.ReadPlan = .{
        .source = .of(0),
        .columns = &.{ .of(0), .of(1) },
        .cuts = &.{ waits, waits },
        .mode = .codes,
    };
    var by_six: [rows]i64 = undefined;
    for (&by_six, 0..) |*key, i| key.* = @intCast(6 * i);
    var by_ten: [rows]i64 = undefined;
    for (&by_ten, 0..) |*key, i| key.* = @intCast(10 * i);
    for ([_]bool{ false, true }) |keep_null| for ([_]usize{ 64, 512, C.Lease.most_rows }) |most| {
        const six: C.KeySet = .{ .keys = .{ .int = &by_six } };
        const ten: C.KeySet = .{ .keys = .{ .int = &by_ten } };
        const cuts = [_]C.Cut{
            .{ .column = .{ .id = .of(1), .set = six, .keep_null = keep_null, .seen = true } },
            .{ .column = .{ .id = .of(1), .set = ten, .keep_null = true, .seen = true } },
        };
        const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 16 << 20, .rows = most };
        _ = counts.take(.dictionary_matched);
        const none = @import("read/tiles_tests.zig").none;
        const r = try read.open(null, lease, .{ .name = file, .schema = &.{} }, plan, 1, &cuts, none, .{});
        defer r.deinit();
        defer r.close();
        var stays: [rows]bool = @splat(false);
        var in_codes: usize = 0;
        var plain: usize = 0;
        var n: usize = 0;
        while (try r.segment(0, n)) : (n += 1) while (try r.nextTile(0, .{})) |came| {
            const tile = came.offer.tile;
            if (tile.columns[1].data == .dictionary) in_codes += 1 else plain += 1;
            for (0..tile.len) |i| if (C.isSet(tile.keep, i)) {
                stays[@intCast(value(tile.columns[0], i).?.int)] = true;
            };
        };
        for (stays, 0..) |stayed, id| {
            const want = if (kOf(id)) |k| k % 30 == 0 else keep_null;
            try t.expectEqual(want, stayed);
        }
        try t.expect(plain > 0 and in_codes > 0);
        if (most < 512) try t.expect(in_codes > 2 * n);
        // Each cut asks once for each dictionary. A tile with plain pages in it has no codes, and with the largest
        // tiles one of those is all of the first row group.
        const dictionaries: usize = if (most < 3000) 2 else 1;
        try t.expectEqual(cuts.len * dictionaries, counts.take(.dictionary_matched));
    };
}

test "engine read: a value that has no place in its type is an error, whoever drops its row" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // Two files with `n` from 0 to 9. In the second one `v` is a UBIGINT, and where `n` is 5 it is larger than any BIGINT.
    for ([_][]const u8{ "f-0.parquet", "f-1.parquet" }, 0..) |name, i| {
        const out = try parquet.ParquetSink.init(a, &.{
            .{ .name = "n", .meaning = .int64 },
            .{ .name = "v", .meaning = if (i == 0) .int64 else .{ .int = .{ .bits = 64, .signed = false } } },
        }, null);
        defer out.deinit();
        var ns: [10]i64 = undefined;
        var wide: [10]i128 = undefined;
        for (&ns, &wide, 0..) |*n, *v, at| {
            n.* = @intCast(at);
            v.* = if (at == 5) std.math.maxInt(u64) else at;
        }
        try out.sink().write(out, .{ .tile = .{ .len = ns.len, .columns = &.{
            .{ .data = .{ .int = &ns } },
            .{ .data = if (i == 0) .{ .int = &ns } else .{ .wide = &wide } },
        } } });
        try out.sink().commit(out);
        try tmp.dir.writeFile(t.io, .{ .sub_path = name, .data = out.committed });
    }
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    const some = "(SELECT id FROM '" ++ file ++ "' WHERE id < 3)";
    for ([_][]const u8{
        "SELECT sum(o.v) AS s FROM {o} o WHERE o.n IN " ++ some,
        "SELECT sum(o.v) AS s FROM {o} o WHERE NOT EXISTS (SELECT 1 FROM '" ++ file ++ "' b WHERE b.id = o.n AND b.id > 2)",
        "SELECT sum(o.v) AS s FROM {o} o JOIN " ++ some ++ " b ON b.id = o.n",
        // Here `o` is held, and `b` is asked before.
        "SELECT sum(o.v) AS s FROM '" ++ file ++ "' l JOIN {o} o ON l.k = o.v JOIN " ++ some ++ " b ON b.id = o.n",
    }) |text| {
        errdefer std.debug.print("{s}\n", .{text});
        const sql = try std.mem.replaceOwned(u8, a, text, "{o}", try std.fmt.allocPrint(a, "'{s}/f-*.parquet'", .{dir}));
        for ([_]bool{ true, false }) |scan_all| for ([_]usize{ 1, 4 }) |workers| {
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true, .scan_all = scan_all }, null, null);
            defer q.deinit();
            var out: std.Io.Writer.Allocating = .init(a);
            var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
            try t.expectError(error.IntegerNotBigint, q.run(t.allocator, sink.sink()));
        };
    }
}
