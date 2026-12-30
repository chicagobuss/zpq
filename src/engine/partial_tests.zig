//! Queries that many programs answer together. Here: where they are cut, and what both sides have to agree on.
const std = @import("std");
const c = @import("contract.zig");
const lp = @import("liteparser_c");
const Diag = @import("../core/diag.zig").Diag;
const partial = @import("partial.zig");
const query = @import("query.zig");
const read = @import("read.zig");
const Query = query.Query;
const Programs = @import("meaning/programs.zig").Programs;
const Settings = @import("choose.zig").Settings;
const ledger = @import("../core/memory.zig");
const scratch = @import("../test_scratch.zig");
const t = std.testing;

const schema: c.Schema = &.{
    .{ .name = "k", .meaning = .int64 },
    .{ .name = "a", .meaning = .int64 },
    .{ .name = "b", .meaning = .int64 },
    .{ .name = "s", .meaning = .text },
};
/// Files of the same table that another worker has: they say nothing of NULLs, and how many rows they have.
const others: c.Schema = &.{
    .{ .name = "k", .meaning = .int64, .nullable = true },
    .{ .name = "a", .meaning = .int64, .nullable = true },
    .{ .name = "b", .meaning = .int64 },
    .{ .name = "s", .meaning = .text, .nullable = true },
};
const wider: c.Schema = &.{
    .{ .name = "k", .meaning = .int32 },
    .{ .name = "a", .meaning = .int64 },
    .{ .name = "b", .meaning = .int64 },
    .{ .name = "s", .meaning = .text },
};
const small: c.Schema = &.{ .{ .name = "id", .meaning = .int64 }, .{ .name = "name", .meaning = .text } };

fn describing(comptime split: c.Source) *const fn (?*anyopaque, std.mem.Allocator, []const u8) anyerror!c.Source {
    return struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "t")) return split;
            if (std.mem.eql(u8, name, "small")) return .{ .name = "small", .schema = small };
            return error.NoFiles;
        }
    }.describe;
}
const usual = describing(.{ .name = "t", .schema = schema });

/// What a query is bound in.
const Room = struct {
    arena: std.heap.ArenaAllocator,
    programs: Programs,
    diag: Diag = .{},

    fn init(r: *Room) !void {
        r.* = .{ .arena = .init(t.allocator), .programs = undefined };
        const parse = lp.arena_create(16 * 1024) orelse return error.OutOfMemory;
        r.programs = .{ .arena = r.arena.allocator(), .parse = parse, .diag = &r.diag };
    }
    fn deinit(r: *Room) void {
        lp.arena_destroy(r.programs.parse);
        r.arena.deinit();
    }
    fn bind(r: *Room, describe: @TypeOf(usual), question: partial.Question) !partial.Cut {
        return partial.bind(r.arena.allocator(), &r.programs, .{ .describe = describe }, question);
    }
};

fn asked(sql: []const u8) partial.Question {
    return .{ .text = .{ .sql = sql }, .split = "t", .program = "1" };
}
fn printOf(describe: @TypeOf(usual), question: partial.Question) ![32]u8 {
    var room: Room = undefined;
    try room.init();
    defer room.deinit();
    return (try room.bind(describe, question)).fingerprint;
}

test "partial: a query is cut at the first GROUP BY above the split table" {
    const Keep = @FieldType(c.Total, "keep");
    for ([_]struct { []const u8, usize, []const Keep }{
        .{ "SELECT count(*) FROM t", 0, &.{.count} },
        .{ "SELECT k, avg(a), sum(a), max(s) FROM t WHERE b > 1 GROUP BY k HAVING count(*) > 1 ORDER BY 2 LIMIT 3", 1, &.{ .int, .count, .max_bytes, .count } },
        .{ "SELECT k, row_number() OVER (ORDER BY sum(a)) FROM t GROUP BY k", 1, &.{.int} },
        // What comes after may be grouped again, and may read the groups twice.
        .{ "SELECT count(*), max(n) FROM (SELECT k, s, count(*) AS n FROM t GROUP BY k, s)", 2, &.{.count} },
        .{ "WITH g AS (SELECT k, sum(a) AS n FROM t GROUP BY k) SELECT x.k FROM g x JOIN g y ON x.k = y.k", 1, &.{.int} },
        .{ "SELECT k, s, sum(a) FROM t GROUP BY ROLLUP (k, s)", 2, &.{.int} },
        // The binder makes groups of the different values, and those can be split.
        .{ "SELECT count(DISTINCT a) FROM t", 1, &.{} },
        .{ "SELECT k, count(DISTINCT a), sum(DISTINCT a) FROM t WHERE b > 1 GROUP BY k", 2, &.{} },
        // Each worker reads the other tables whole, on either side of a join, and in a subquery.
        .{ "SELECT name, sum(a) FROM t JOIN small ON k = id GROUP BY name", 1, &.{.int} },
        .{ "SELECT name, sum(a) FROM small JOIN t ON k = id GROUP BY name", 1, &.{.int} },
        .{ "SELECT name, sum(a) FROM t LEFT JOIN small ON k = id GROUP BY name", 1, &.{.int} },
        .{ "SELECT count(*) FROM t WHERE k IN (SELECT id FROM small)", 0, &.{.count} },
        .{ "SELECT count(*) FROM t WHERE k NOT IN (SELECT id FROM small)", 0, &.{.count} },
        .{ "SELECT count(*) FROM t WHERE a > (SELECT max(id) FROM small)", 0, &.{.count} },
    }) |case| {
        const sql, const keys, const keeps = case;
        errdefer std.debug.print("{s}\n", .{sql});
        var room: Room = undefined;
        try room.init();
        defer room.deinit();
        const cut = try room.bind(usual, asked(sql));
        try t.expectEqual(keys, cut.grouping().keys.len);
        try t.expectEqual(cut.grouping().calls.len, cut.answers.len);
        try t.expectEqualStrings("t", cut.bound.sources[cut.split.index()].name);
        try t.expect(cut.bound.quicker == null);
        var got: [4]Keep = undefined;
        for (cut.totals, got[0..cut.totals.len]) |total, *keep| keep.* = total.keep;
        try t.expectEqualSlices(Keep, keeps, got[0..cut.totals.len]);
    }
}

test "partial: rows are cut at the first ORDER BY with a LIMIT, and have no more columns than somebody needs" {
    for ([_]struct { []const u8, []const []const u8 }{
        .{ "SELECT * FROM t ORDER BY a LIMIT 3", &.{ "k", "a", "b", "s" } },
        // What the order is made of is worked out by the workers, and the column that it is made of stays there.
        .{ "SELECT k, length(s) AS n FROM t WHERE b > 1 ORDER BY n DESC LIMIT 3 OFFSET 2", &.{ "k", "n" } },
        .{ "SELECT s FROM t ORDER BY a LIMIT 3", &.{ "s", "" } },
        .{ "SELECT max(k) FROM (SELECT * FROM t ORDER BY a LIMIT 3)", &.{ "k", "a" } },
        .{ "SELECT name FROM t JOIN small ON k = id ORDER BY a LIMIT 3", &.{ "name", "" } },
        .{ "SELECT a FROM (SELECT * FROM t ORDER BY k LIMIT 9) ORDER BY b LIMIT 3", &.{ "k", "a", "b" } },
    }) |case| {
        const sql, const names = case;
        errdefer std.debug.print("{s}\n", .{sql});
        var room: Room = undefined;
        try room.init();
        defer room.deinit();
        const cut = try room.bind(usual, asked(sql));
        try t.expect(cut.ofRows());
        try t.expectEqual(names.len, cut.schema().len);
        for (names, cut.schema()) |name, field| if (name.len > 0) try t.expectEqualStrings(name, field.name);
    }
    // Both sides have to mean the same number of rows.
    const sql = "SELECT k FROM t ORDER BY a LIMIT ";
    try t.expect(!std.mem.eql(u8, &try printOf(usual, asked(sql ++ "3")), &try printOf(usual, asked(sql ++ "4"))));
}

test "partial: a query that can't be cut is refused with the reason" {
    for ([_][2][]const u8{
        .{ "SELECT k FROM t", "no aggregate" },
        .{ "SELECT k FROM t ORDER BY k", "no aggregate" },
        .{ "SELECT k FROM t LIMIT 3", "no ORDER BY with a LIMIT" },
        .{ "SELECT count(*) FROM (SELECT k FROM t ORDER BY k OFFSET 5)", "unless it is both" },
        .{ "SELECT k, row_number() OVER (ORDER BY a) AS n FROM t ORDER BY n LIMIT 3", "a window" },
        .{ "SELECT k FROM t UNION ALL SELECT id FROM small ORDER BY 1 LIMIT 3", "UNION" },
        .{ "SELECT x.k FROM t x JOIN t y ON x.k = y.a ORDER BY 1 LIMIT 3", "more than once" },
        .{ "SELECT k FROM t WHERE a < (SELECT max(b) FROM t) ORDER BY 1 LIMIT 3", "subquery" },
        .{ "SELECT k, name FROM (SELECT k FROM t ORDER BY k LIMIT 3) JOIN small ON k = id", "reads small after the LIMIT" },
        .{ "SELECT k + (SELECT max(id) FROM small) AS n FROM (SELECT k FROM t ORDER BY k LIMIT 3)", "subquery after the LIMIT" },
        .{ "SELECT count(*) FROM small", "doesn't read t" },
        .{ "SELECT k, count(DISTINCT a), count(DISTINCT b) FROM t GROUP BY k", "beside an aggregate of other values" },
        .{ "SELECT count(DISTINCT a), count(*) FROM t", "beside an aggregate of other values" },
        .{ "SELECT count(DISTINCT a) FILTER (WHERE b > 1) FROM t", "has a FILTER" },
        .{ "SELECT k, median(a) FROM t GROUP BY k", "median" },
        .{ "SELECT k, string_agg(s, ',') FROM t GROUP BY k", "string_agg" },
        .{ "SELECT count(*) FROM (SELECT k FROM t LIMIT 5)", "ORDER BY or LIMIT before" },
        .{ "SELECT count(*) FROM (SELECT row_number() OVER (ORDER BY k) AS n FROM t) WHERE n < 3", "a window" },
        .{ "SELECT count(*) FROM (SELECT k FROM t UNION ALL SELECT id FROM small)", "UNION" },
        .{ "SELECT count(*) FROM t x JOIN t y ON x.k = y.a", "more than once" },
        .{ "WITH r AS (SELECT k, a FROM t WHERE b > 1) SELECT count(*) FROM r x JOIN r y ON x.k = y.a", "more than once" },
        .{ "WITH r AS (SELECT k, a FROM t WHERE b > 1) SELECT * FROM (SELECT k, count(*) AS n FROM r GROUP BY k) x JOIN (SELECT a, count(*) AS m FROM r GROUP BY a) y ON x.k = y.a", "more than once" },
        .{ "SELECT name, sum(a) FROM small LEFT JOIN t ON k = id GROUP BY name", "looked up" },
        .{ "SELECT count(*) FROM small WHERE id IN (SELECT k FROM t)", "looked up" },
        .{ "SELECT count(*) FROM small WHERE id > (SELECT max(a) FROM t)", "subquery" },
        // Whoever puts the groups together has no files.
        .{ "SELECT k, sum(a) FROM t GROUP BY k HAVING sum(a) > (SELECT max(id) FROM small)", "uses a subquery after" },
        .{ "SELECT name, n FROM (SELECT k, count(*) AS n FROM t GROUP BY k) JOIN small ON k = id", "reads small after" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var room: Room = undefined;
        try room.init();
        defer room.deinit();
        try t.expectError(error.CannotSplit, room.bind(usual, asked(case[0])));
        const said = room.diag.detail.refused.get();
        errdefer std.debug.print("{s}\n", .{said});
        try t.expect(std.mem.indexOf(u8, said, case[1]) != null);
    }
}

test "partial: two sides agree if they mean the same, whatever their files say of the rows" {
    const sql = "SELECT s, sum(a), sum(b), count(a) FROM t GROUP BY s";
    const want = try printOf(usual, asked(sql));
    for ([_]@TypeOf(usual){
        describing(.{ .name = "t", .schema = others }),
        describing(.{ .name = "t", .schema = schema, .versions = &.{"2"}, .facts = .{ .rows = 7, .segments = 1 } }),
        // It doesn't use that column.
        describing(.{ .name = "t", .schema = wider }),
    }) |describe| try t.expectEqualSlices(u8, &want, &try printOf(describe, asked(sql)));

    try t.expect(!std.mem.eql(u8, &want, &try printOf(usual, asked("SELECT s, sum(b), sum(a), count(a) FROM t GROUP BY s"))));
    var question = asked(sql);
    question.program = "2";
    try t.expect(!std.mem.eql(u8, &want, &try printOf(usual, question)));
    question = asked(sql);
    question.limit = 3;
    try t.expect(!std.mem.eql(u8, &want, &try printOf(usual, question)));

    const by_key = "SELECT k, count(*) FROM t GROUP BY k";
    const wide = try printOf(usual, asked(by_key));
    try t.expect(!std.mem.eql(u8, &wide, &try printOf(describing(.{ .name = "t", .schema = wider }), asked(by_key))));
}

test "partial: flags are cut like a text" {
    var room: Room = undefined;
    try room.init();
    defer room.deinit();
    const cut = try room.bind(usual, .{
        .text = .{ .flags = .{ .inputs = &.{"t"}, .group_by = "k", .aggregate = "sum(a) as n,count(*) as m" } },
        .split = "t",
        .program = "1",
    });
    try t.expectEqual(1, cut.grouping().keys.len);
    try t.expectEqual(2, cut.totals.len);
}

test "partial: whoever asks finds out what there is to split, and nothing of it is left behind" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const one = try std.fs.path.join(a, &.{ "ci", "fixtures", "parquet", "group_order.parquet" });
    const glob = try std.fs.path.join(a, &.{ "ci", "fixtures", "parquet", "group_ord*.parquet" });
    var q: Query = undefined;
    var question = asked("SELECT k, count(*) AS n FROM t GROUP BY k");
    // The name in the text needn't be that of a file: what the table is made of is said beside it.
    try q.initCut(t.allocator, question, &.{ one, glob }, .{}, null, null);
    {
        defer q.deinit();
        const source = q.bound.sources[q.cut.?.split.index()];
        try t.expectEqual(2, source.paths.len);
        for (source.paths) |path| try t.expectEqualStrings(one, path);
        try t.expectEqual(2, source.versions.len);
    }
    var diag: Diag = .{};
    question.text.sql = "SELECT k FROM t";
    try t.expectError(error.CannotSplit, q.initCut(t.allocator, question, &.{one}, .{}, null, &diag));
    try t.expect(std.mem.indexOf(u8, diag.detail.refused.get(), "no aggregate") != null);
    question.text.sql = "SELECT count(*) FROM t";
    try t.expectError(error.OpenFailed, q.initCut(t.allocator, question, &.{"no such file.parquet"}, .{}, null, &diag));
}

/// A table in several files, with columns of all types that a group can keep something of.
const Table = struct {
    arena: std.heap.ArenaAllocator,
    tmp: @TypeOf(scratch.tmpDir(.{})),
    paths: [files][]const u8,
    all: []const u8,
    side: []const u8,

    const files = 5;

    /// `columns` of a table with the numbers `u`, which decide the file, and the texts `s`. `#` in a query stands for
    /// another table that has fewer rows than all of the files, and more than any one of them.
    fn init(f: *Table, columns: []const u8) !void {
        f.* = .{ .arena = .init(t.allocator), .tmp = scratch.tmpDir(.{}), .paths = undefined, .all = undefined, .side = undefined };
        errdefer f.deinit();
        const a = f.arena.allocator();
        const io = std.Io.Threaded.global_single_threaded.io();
        const dir = try f.tmp.dir.realPathFileAlloc(io, ".", a);
        for (&f.paths, 0..) |*path, i| {
            const sql = try std.fmt.allocPrint(a, "SELECT {s} FROM 'ci/fixtures/parquet/census_topk.parquet' WHERE u % 7 % {d} = {d}", .{ columns, files, i });
            const name = try std.fmt.allocPrint(a, "{d}.parquet", .{i});
            path.* = try std.fs.path.join(a, &.{ dir, name });
            try f.write(name, sql);
        }
        f.all = try std.fs.path.join(a, &.{ dir, "*.parquet" });
        f.side = try std.fs.path.join(a, &.{ dir, "side.parq" });
        try f.write("side.parq", "SELECT u AS w, u % 500 AS id, s AS name FROM 'ci/fixtures/parquet/census_topk.parquet' WHERE u % 8 < 3");
    }
    fn write(f: *Table, name: []const u8, sql: []const u8) !void {
        var q: Query = undefined;
        try q.init(t.allocator, sql, .{}, null, null);
        defer q.deinit();
        const sink = try query.parquet.ParquetSink.init(t.allocator, q.schema(), q.parquetLayout());
        defer sink.deinit();
        _ = try q.run(t.allocator, sink.sink());
        try f.tmp.dir.writeFile(std.Io.Threaded.global_single_threaded.io(), .{ .sub_path = name, .data = sink.committed });
    }
    /// The query `sql` over the table that is called `name`.
    fn over(f: *Table, sql: []const u8, name: []const u8) ![]const u8 {
        const a = f.arena.allocator();
        const beside = try std.mem.replaceOwned(u8, a, sql, "#", try std.fmt.allocPrint(a, "'{s}'", .{f.side}));
        return std.mem.replaceOwned(u8, a, beside, "$", name);
    }
    fn deinit(f: *Table) void {
        f.tmp.cleanup();
        f.arena.deinit();
    }

    /// What one program answers. The text calls the table `$`.
    fn alone(f: *Table, sql: []const u8) ![]const u8 {
        return f.aloneOver(f.all, sql);
    }
    fn aloneOver(f: *Table, which: []const u8, sql: []const u8) ![]const u8 {
        const a = f.arena.allocator();
        var q: Query = undefined;
        try q.init(t.allocator, try f.over(sql, try std.fmt.allocPrint(a, "'{s}'", .{which})), .{ .workers = 2 }, null, null);
        defer q.deinit();
        var out: std.Io.Writer.Allocating = .init(a);
        var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
        _ = try q.run(t.allocator, sink.sink());
        return out.written();
    }

    /// The groups that several programs come to, each with some of the files, if the answers come in this order.
    fn together(f: *Table, sql: []const u8, shares: []const []const usize, order: []const usize, settings: Settings) ![]const u8 {
        const question = try f.prepared(asked(try f.over(sql, "t")), shares);
        const answers = try f.answered(question, shares, settings);
        return f.merged(question, answers, order);
    }

    /// The question for these files, once somebody has looked at all of them.
    fn prepared(f: *Table, question: partial.Question, shares: []const []const usize) !partial.Question {
        const a = f.arena.allocator();
        var names: std.ArrayList([]const u8) = .empty;
        for (shares) |share| for (share) |n| try names.append(a, f.paths[n]);
        var q: Query = undefined;
        try q.initCut(t.allocator, question, names.items, .{}, null, null);
        defer q.deinit();
        var out = question;
        out.settled = try partial.settled(&q, a);
        out.joined = if (q.cut.?.joined) |joined| try a.dupe(usize, joined) else null;
        return out;
    }

    const Answer = struct { share: partial.Share, bytes: []const u8 };

    fn answered(f: *Table, question: partial.Question, shares: []const []const usize, settings: Settings) ![]Answer {
        const a = f.arena.allocator();
        const all = try a.alloc([]const read.Piece, shares.len);
        for (shares, all) |share, *pieces| {
            const own = try a.alloc(read.Piece, share.len);
            for (share, own) |n, *file| file.* = .{ .path = f.paths[n] };
            pieces.* = own;
        }
        return f.answeredBy(question, all, settings);
    }
    fn answeredBy(f: *Table, question: partial.Question, shares: []const []const read.Piece, settings: Settings) ![]Answer {
        const a = f.arena.allocator();
        const answers = try a.alloc(Answer, shares.len);
        for (shares, answers, 0..) |own, *answer, i| {
            answer.share = .{ .round = @splat(0), .index = @intCast(i), .of = @intCast(shares.len), .files = own };
            var q: Query = undefined;
            try q.initSource(t.allocator, .{ .part = .{ .question = question, .files = own } }, null, settings, null, null);
            defer q.deinit();
            const bytes, _ = try partial.answer(&q, t.allocator, &answer.share, question.program, 6 << 20, false);
            defer t.allocator.free(bytes);
            answer.bytes = try a.dupe(u8, bytes);
        }
        return answers;
    }

    /// The answer to the whole query, by somebody who has no files and so much memory.
    fn gathered(f: *Table, question: partial.Question, answers: []const Answer, order: []const usize, memory: usize) ![]const u8 {
        const a = f.arena.allocator();
        var budget: ledger.SharedBudget = .{ .limit = memory };
        var charged: ledger.Charged = .{ .budget = &budget, .child = t.allocator };
        const schemas: partial.Schemas = try .of(a, answers[order[0]].bytes);
        var gather: query.Gather = undefined;
        try gather.init(&charged, question, schemas.catalog(), &.{}, null);
        defer gather.deinit();
        var merger: partial.Merger = undefined;
        try merger.init(.{ .allocator = charged.allocator(), .bytes = memory }, &gather.cut, question.program);
        defer merger.deinit();
        for (order) |i| {
            const bytes = try t.allocator.dupe(u8, answers[i].bytes);
            defer t.allocator.free(bytes);
            merger.add(&answers[i].share, bytes) catch |err| return charged.refusal(err);
            @memset(bytes, 0xaa);
        }
        var out: std.Io.Writer.Allocating = .init(a);
        try gather.finish(try merger.finish(), &out.writer);
        return out.written();
    }
    /// The same answer from one program that has all of the files.
    fn wanted(f: *Table, which: []const u8, sql: []const u8) ![]const u8 {
        const a = f.arena.allocator();
        var q: Query = undefined;
        try q.init(t.allocator, try f.over(sql, try std.fmt.allocPrint(a, "'{s}'", .{which})), .{ .workers = 2 }, null, null);
        defer q.deinit();
        var out: std.Io.Writer.Allocating = .init(a);
        var sink = query.json.Sink.initShape(q.schema(), q.shape(), &out.writer, null);
        _ = try q.run(t.allocator, sink.sink());
        return out.written();
    }

    /// What the answers come to, for somebody without files.
    fn merged(f: *Table, question: partial.Question, answers: []const Answer, order: []const usize) ![]const u8 {
        const a = f.arena.allocator();
        var room: Room = undefined;
        try room.init();
        defer room.deinit();
        const schemas: partial.Schemas = try .of(room.arena.allocator(), answers[order[0]].bytes);
        const cut = try partial.bind(room.arena.allocator(), &room.programs, schemas.catalog(), question);
        var merger: partial.Merger = undefined;
        try merger.init(.{ .allocator = t.allocator, .bytes = 1 << 30 }, &cut, question.program);
        defer merger.deinit();
        for (order) |i| {
            const bytes = try t.allocator.dupe(u8, answers[i].bytes);
            defer {
                @memset(bytes, 0xaa);
                t.allocator.free(bytes);
            }
            try merger.add(&answers[i].share, bytes);
        }
        const groups = (try merger.finish()).mergeable;
        const lines = try a.dupe(c.Field, cut.schema());
        for (lines, cut.bound.relations[cut.bound.root.index()].schema) |*field, said| field.name = said.name;
        var out: std.Io.Writer.Allocating = .init(a);
        var lines_sink = query.jsonl.Sink.init(lines, &out.writer, null);
        const sink = lines_sink.sink();
        const lease: c.Lease = .{ .allocator = a, .bytes = 1 << 30 };
        if (sink.begin) |begin| try begin(sink.ctx, lease);
        var from: usize = 0;
        while (from < groups.view.len) {
            var some: [100]usize = undefined;
            const n = @min(some.len, groups.view.len - from);
            for (some[0..n], from..) |*one, i| one.* = i;
            try sink.write(sink.ctx, .{ .tile = try groups.view.gather(groups.view.ctx, some[0..n], lease) });
            from += n;
        }
        try sink.commit(sink.ctx);
        return out.written();
    }
};

const everything = "u, s, CASE WHEN u % 3 = 0 THEN NULL ELSE u % 40 END AS k, CASE WHEN u % 2 = 0 THEN TRUE ELSE FALSE END AS yes, t AS big, " ++
    "CAST(u AS DOUBLE) / 7 AS d, CASE WHEN u % 5 = 0 THEN CAST('1e300' AS DOUBLE) ELSE CAST('1e-300' AS DOUBLE) END AS far, CAST(u AS DECIMAL(38, 2)) AS money, " ++
    "CAST(u % 90 AS DECIMAL(9, 2)) AS small, DATE '2020-01-01' AS day, CASE WHEN u % 11 = 0 THEN '' ELSE s END AS text";

test "partial: groups from several programs are those of one, in the same order, whatever comes first" {
    var table: Table = undefined;
    try table.init(everything);
    defer table.deinit();
    for ([_][]const u8{
        "SELECT count(*) AS n, sum(u) AS a, avg(big) AS b FROM $",
        "SELECT k, count(*) AS n, count(k) AS m, sum(u) AS a, sum(u + 3) AS b, avg(big) AS e FROM $ GROUP BY k",
        "SELECT s, k, yes, count(*) AS n FROM $ GROUP BY s, k, yes",
        "SELECT money, d, day, max(s) AS m FROM $ GROUP BY money, d, day",
        "SELECT text, min(text) AS a, max(s) AS b, min(k) AS e, max(k) AS f, min(d) AS g, max(far) AS h, min(yes) AS i, max(yes) AS j, min(money) AS l, max(money) AS m FROM $ GROUP BY text",
        "SELECT k, sum(d) AS a, avg(d) AS b, sum(far) AS e, avg(far) AS f FROM $ GROUP BY k",
        "SELECT k, sum(money) AS a, avg(money) AS b, sum(small) AS e, avg(small) AS f FROM $ GROUP BY k",
        "SELECT k, arg_min(s, d) AS a, arg_max(u, s) AS b, arg_min(text, k) AS e, arg_max(day, u) AS f, arg_min(d, day) AS g FROM $ GROUP BY k",
        "SELECT k, var_samp(d) AS a, stddev_pop(far) AS b, var_pop(CAST(u AS DOUBLE)) AS e FROM $ GROUP BY k",
        "SELECT yes, approx_count_distinct(s) AS a, approx_count_distinct(u) AS b, approx_count_distinct(d) AS e FROM $ GROUP BY yes",
        "SELECT k, count(*) FILTER (WHERE yes) AS n, sum(u) FILTER (WHERE d > 100) AS a FROM $ WHERE u % 13 < 9 GROUP BY k",
        // No row at all, with and without keys.
        "SELECT count(*) AS n, sum(u) AS a, min(s) AS b FROM $ WHERE u < 0",
        "SELECT k, count(*) AS n FROM $ WHERE u < 0 GROUP BY k",
        // The other table is larger than the files that some workers have, and smaller than those of others. Of rows
        // that are as good as each other the first has to win in all of them.
        "SELECT name, count(*) AS n, min(w) AS a FROM $ JOIN # ON u % 500 = id GROUP BY name",
        "SELECT k, arg_min(w, day) AS a, arg_max(u, day) AS b, sum(w) AS e FROM # JOIN $ ON id = u % 500 GROUP BY k",
        "SELECT k, arg_min(x.w, day) AS a, arg_max(y.w, day) AS b, count(*) AS n FROM # x JOIN $ ON x.id = u % 500 JOIN # y ON y.w = u GROUP BY k",
        // Every row of the split table has several matches in both of the others.
        "SELECT k, arg_min(x.w, day) AS a, arg_max(y.name, day) AS b, count(*) AS n FROM $ JOIN # x ON x.id = u % 500 JOIN # y ON y.id = u % 500 GROUP BY k",
        // Before `x` is held, `y` is asked which of its rows are of use.
        "SELECT k, arg_min(x.name, day) AS a, count(*) AS n FROM $ JOIN # x ON x.id = u % 500 JOIN # y ON y.w = x.w WHERE y.id % 7 = 3 GROUP BY k",
        // Only unmatched rows have a second key that cannot be cast.
        "SELECT k, count(*) AS n FROM $ JOIN # ON u = w AND CAST(CASE WHEN u % 8 < 3 THEN '1' ELSE 'bad' END AS INT) = w % 8 GROUP BY k",
        // A later join has nothing to look in, so the one before it doesn't fail on a pair.
        "SELECT k, count(*) AS n FROM $ JOIN # x ON x.id = u % 500 AND CAST(CASE WHEN u % 8 < 3 THEN '1' ELSE 'bad' END AS INT) = x.w % 8 JOIN (SELECT id FROM # WHERE w < 0) y ON y.id = u % 7 GROUP BY k",
        "SELECT k, count(*) AS n FROM $ JOIN # x ON x.id = u % 500 AND CAST(CASE WHEN u % 8 < 3 THEN '1' ELSE 'bad' END AS INT) = x.w % 8 WHERE u % 7 IN (SELECT id FROM # WHERE w < 0) GROUP BY k",
        "SELECT k, count(*) AS n FROM $ WHERE EXISTS (SELECT 1 FROM # x WHERE x.id = u % 500 AND CAST(CASE WHEN u % 8 < 3 THEN '1' ELSE 'bad' END AS INT) = x.w % 8) AND EXISTS (SELECT 1 FROM # y WHERE y.w < 0 AND y.id = u % 7 AND y.w = u) GROUP BY k",
        "SELECT z.k AS k, count(*) AS n FROM (SELECT k, u, x.id AS id FROM $ LEFT JOIN # x ON x.id = u % 500 AND CAST(CASE WHEN u % 8 < 3 THEN '1' ELSE 'bad' END AS INT) = x.w % 8) z JOIN (SELECT id, w FROM # WHERE w < 0) y ON y.id = z.id AND y.w = z.u GROUP BY z.k",
        "SELECT k, count(name) AS n, count(*) AS m FROM $ LEFT JOIN # ON w = u GROUP BY k",
        "SELECT k, count(*) AS n FROM $ WHERE u IN (SELECT w FROM #) GROUP BY k",
        "SELECT k, count(*) AS n FROM $ WHERE u > (SELECT max(id) FROM #) AND NOT EXISTS (SELECT 1 FROM # WHERE w = u) GROUP BY k",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        const want = try table.alone(sql);
        for ([_]usize{ 1, 3 }) |workers| {
            const settings: Settings = .{ .workers = workers, .all_workers = true };
            try t.expectEqualStrings(want, try table.together(sql, &.{&.{ 0, 1, 2, 3, 4 }}, &.{0}, settings));
            try t.expectEqualStrings(want, try table.together(sql, &.{ &.{0}, &.{ 1, 2 }, &.{3}, &.{4} }, &.{ 2, 0, 3, 1 }, settings));
        }
    }
}

test "partial: the best rows from several programs are those of one, and equal ones stay in the order of the input" {
    var table: Table = undefined;
    try table.init(everything);
    defer table.deinit();
    for ([_][]const u8{
        "SELECT * FROM $ ORDER BY u LIMIT 10",
        // Hardly any row differs in what they are sorted by, or none does.
        "SELECT u, s FROM $ ORDER BY yes, day LIMIT 700 OFFSET 30",
        "SELECT u, k FROM $ ORDER BY k NULLS FIRST LIMIT 1500",
        "SELECT u, k FROM $ ORDER BY k DESC NULLS LAST LIMIT 9 OFFSET 990",
        "SELECT u FROM $ ORDER BY day LIMIT 5000",
        // Two rows that are the same are two rows.
        "SELECT yes, day FROM $ ORDER BY yes DESC LIMIT 40",
        "SELECT u AS k, k AS u FROM $ ORDER BY k % 10, s DESC LIMIT 20",
        "SELECT text, d + u AS e FROM $ WHERE u % 13 < 9 ORDER BY length(text) DESC, money LIMIT 25",
        "SELECT far, small FROM $ ORDER BY far DESC, small LIMIT 33",
        // Fewer rows than wanted, or none.
        "SELECT * FROM $ WHERE u % 97 = 3 ORDER BY d DESC LIMIT 4000",
        "SELECT * FROM $ WHERE u < 0 ORDER BY d LIMIT 7",
        "SELECT u FROM $ ORDER BY s LIMIT 0",
        "SELECT u FROM $ ORDER BY s LIMIT 5 OFFSET 1000000",
        // More comes after them.
        "SELECT k, count(*) AS n, min(s) AS a FROM (SELECT * FROM $ ORDER BY s LIMIT 300) GROUP BY k",
        "SELECT u, row_number() OVER (ORDER BY u) AS n, sum(u) OVER () AS a FROM (SELECT * FROM $ ORDER BY s, yes LIMIT 50) ORDER BY n DESC LIMIT 6",
        "WITH b AS (SELECT u, k FROM $ ORDER BY day LIMIT 60) SELECT x.u, y.k FROM b x JOIN b y ON x.u = y.u WHERE x.k > 5",
        "SELECT name, count(*) AS n, max(s) AS a FROM (SELECT s, name FROM $ JOIN # ON u % 500 = id ORDER BY day LIMIT 200) GROUP BY name ORDER BY n DESC LIMIT 4",
        // The other table is larger than the files that some workers have, and rows have several partners.
        "SELECT u, name, w FROM $ JOIN # ON u % 500 = id ORDER BY day LIMIT 200",
        "SELECT u, w FROM # JOIN $ ON id = u % 500 WHERE u % 3 = 1 ORDER BY k DESC LIMIT 100 OFFSET 7",
        "SELECT u, name FROM $ LEFT JOIN # ON w = u ORDER BY name NULLS FIRST LIMIT 90",
        "SELECT * FROM $ WHERE u IN (SELECT w FROM #) ORDER BY yes, k LIMIT 45",
        "SELECT u, s FROM $ WHERE u > (SELECT max(id) FROM #) AND NOT EXISTS (SELECT 1 FROM # WHERE w = u) ORDER BY day LIMIT 45",
        "SELECT u, x.w FROM $ JOIN # x ON x.id = u % 500 AND CAST(CASE WHEN u % 8 < 3 THEN '1' ELSE 'bad' END AS INT) = x.w % 8 JOIN (SELECT id FROM # WHERE w < 0) y ON y.id = u % 7 ORDER BY day LIMIT 5",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        const want = try table.wanted(table.all, sql);
        for ([_][]const []const usize{ &.{&.{ 0, 1, 2, 3, 4 }}, &.{ &.{0}, &.{ 1, 2 }, &.{3}, &.{4} } }, [_][]const usize{ &.{0}, &.{ 2, 0, 3, 1 } }) |shares, order| {
            const question = try table.prepared(asked(try table.over(sql, "t")), shares);
            for ([_]Settings{ .{ .workers = 1 }, .{ .workers = 3, .all_workers = true }, .{ .workers = 2, .scan_all = true } }) |settings|
                try t.expectEqualStrings(want, try table.gathered(question, try table.answered(question, shares, settings), order, 64 << 20));
        }
    }
}

test "partial: whoever has a share joins its tables in the order of one that has all of it" {
    // In all files together `b` has more different values than `a`, and in any one of them fewer. Neither of the other
    // tables has a column for its key, so how many rows each finds is guessed by these, and each finds several.
    var table: Table = undefined;
    try table.init("u, u % 100 AS a, u % 7 % 5 * 1000 + u % 50 AS b");
    defer table.deinit();
    const from = " FROM $ JOIN # x ON a = x.id + 0 JOIN # y ON b = y.id % 5 * 1000 + y.id % 50 ";
    for ([_][]const u8{
        "SELECT u % 10 AS g, arg_min(x.w, u % 3) AS p, arg_min(y.w, u % 3) AS q" ++ from ++
            "WHERE (x.w + y.w) % 7 = 3 GROUP BY u % 10",
        "SELECT u, x.w AS p, y.w AS q" ++ from ++ "ORDER BY u % 3 LIMIT 50",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        const want = try table.wanted(table.all, sql);
        const shares: []const []const usize = &.{ &.{0}, &.{ 1, 2 }, &.{3}, &.{4} };
        const question = try table.prepared(asked(try table.over(sql, "t")), shares);
        const answers = try table.answered(question, shares, .{ .workers = 2 });
        try t.expectEqualStrings(want, try table.gathered(question, answers, &.{ 2, 0, 3, 1 }, 64 << 20));
    }
}

test "partial: the best rows of a file's row groups, also if there are more workers than row groups or one finds nothing" {
    var table: Table = undefined;
    try table.init("u");
    defer table.deinit();
    const lists = "ci/fixtures/parquet/embedding_ties.parquet"; // 4 row groups, each distance many times
    for ([_][2][]const u8{
        .{ "ci/fixtures/parquet/census_topk.parquet", "SELECT * FROM $ ORDER BY u % 5 LIMIT 40 OFFSET 3" },
        // All of these stand in one row group.
        .{ "ci/fixtures/parquet/full_match.parquet", "SELECT * FROM $ WHERE n > 1500 ORDER BY n % 3 LIMIT 12" },
        .{ "ci/fixtures/parquet/struct_fields.parquet", "SELECT q.s, q.a FROM $ q ORDER BY q.x DESC LIMIT 7" },
        .{ lists, "SELECT id, cosine_distance(v, [1, 2, 0, 1]) AS d FROM $ ORDER BY d LIMIT 10" },
        .{ lists, "SELECT id, cosine_similarity(v, [1, 2, 0, 1]) AS s FROM $ ORDER BY s DESC LIMIT 10" },
        .{ lists, "SELECT id, v, title FROM $ WHERE id % 4 <> 1 ORDER BY cosine_distance(v, [1, 2, 0, 1]) DESC NULLS FIRST LIMIT 20 OFFSET 2" },
    }) |case| {
        const file, const sql = case;
        errdefer std.debug.print("{s}\n", .{sql});
        const question = asked(try table.over(sql, "t"));
        const want = try table.wanted(file, sql);
        for ([_]u32{ 1, 3, 11 }) |of| {
            const a = table.arena.allocator();
            const shares = try a.alloc([]const read.Piece, of);
            const order = try a.alloc(usize, of);
            for (shares, order, 0..) |*share, *place, i| {
                const at: u32 = @intCast(i);
                share.* = try a.dupe(read.Piece, &.{.{ .path = file, .span = .{ .start = at, .end = at + 1, .of = of } }});
                place.* = of - 1 - i;
            }
            const answers = try table.answeredBy(question, shares, .{ .workers = 2 });
            try t.expectEqualStrings(want, try table.gathered(question, answers, order, 64 << 20));
        }
    }
}

test "partial: rows that take too much room are refused, by the worker and by whoever puts them together" {
    var table: Table = undefined;
    try table.init(everything);
    defer table.deinit();
    const shares: []const []const usize = &.{ &.{0}, &.{ 1, 2 }, &.{ 3, 4 } };
    const question = asked("SELECT * FROM t ORDER BY day LIMIT 2000");
    const answers = try table.answered(question, shares, .{ .workers = 1 });
    // The limit counts the rows of all shares, not only those of the answer.
    try t.expectError(error.ExceededMemoryBudget, table.gathered(question, answers, &.{ 0, 1, 2 }, 512 << 10));
    _ = try table.gathered(question, answers, &.{ 0, 1, 2 }, 64 << 20);

    const files: []const read.Piece = &.{.{ .path = table.paths[0] }};
    const share: partial.Share = .{ .round = @splat(0), .files = files };
    var diag: Diag = .{};
    var q: Query = undefined;
    try q.initSource(t.allocator, .{ .part = .{ .question = question, .files = files } }, null, .{ .workers = 2 }, null, &diag);
    defer q.deinit();
    try t.expectError(error.AnswerTooLarge, partial.answer(&q, t.allocator, &share, question.program, 10_000, false));
    try t.expect(std.mem.indexOf(u8, diag.detail.refused.get(), "rows take more than the 10000 bytes") != null);
}

test "partial: a sum may leave the range of its type in a share, but not in the end" {
    var table: Table = undefined;
    // Two rows of the first file and one of the next.
    try table.init("u, CASE WHEN u = 209948877 THEN CAST(99999999999999999999999999999999999999 AS DECIMAL(38, 0)) " ++
        "WHEN u = 502489301200 THEN CAST(1 AS DECIMAL(38, 0)) WHEN u = 49758785 THEN CAST(-1 AS DECIMAL(38, 0)) END AS x");
    defer table.deinit();
    const settings: Settings = .{ .workers = 2 };
    const shares: []const []const usize = &.{ &.{0}, &.{1} };
    for ([_][]const usize{ &.{ 0, 1 }, &.{ 1, 0 } }) |order| {
        const sql = "SELECT sum(x) AS a, count(x) AS n FROM $";
        const want = try table.alone(sql);
        try t.expectEqualStrings("{\"a\":99999999999999999999999999999999999999,\"n\":3}\n", want);
        try t.expectEqualStrings(want, try table.together(sql, shares, order, settings));
        const too_large = "SELECT sum(x) AS a FROM $ WHERE u <> 49758785";
        const err = if (table.alone(too_large)) |_| return error.TestUnexpectedResult else |err| err;
        try t.expectError(err, table.together(too_large, shares, order, settings));
    }
}

test "partial: answers that don't belong together are refused" {
    var table: Table = undefined;
    try table.init("u, s, CASE WHEN u % 3 = 0 THEN NULL ELSE u % 40 END AS k");
    defer table.deinit();
    const a = table.arena.allocator();
    const plain = asked(try table.over("SELECT k, count(*) AS n, max(name) AS m FROM $ JOIN # ON u = w GROUP BY k", "t"));
    const shares: []const []const usize = &.{ &.{0}, &.{1}, &.{2} };
    try t.expectError(error.NotPrepared, table.answered(plain, shares, .{ .workers = 1 }));
    const question = try table.prepared(plain, shares);
    const own = try table.answered(question, shares, .{ .workers = 1 });
    _ = try table.merged(question, own, &.{ 0, 1, 2 });

    try t.expectError(error.ShareMissing, table.merged(question, own, &.{ 0, 2 }));
    try t.expectError(error.OtherShare, table.merged(question, own, &.{ 0, 1, 1 }));
    // Another worker's answer, or one for other files of the same number.
    for ([_]partial.Share{ own[2].share, .{ .round = @splat(0), .index = 1, .of = 3, .files = own[2].share.files }, .{ .round = @splat(0), .index = 1, .of = 4, .files = own[1].share.files } }) |share| {
        const mixed = try a.dupe(Table.Answer, own);
        mixed[1].share = share;
        try t.expectError(error.OtherShare, table.merged(question, mixed, &.{ 0, 1 }));
    }
    var other = question;
    other.program = "2";
    try t.expectError(error.OtherProgram, table.merged(other, own, &.{ 0, 1, 2 }));
    other = question;
    other.text.sql = try table.over("SELECT k, count(*) AS n, min(name) AS m FROM $ JOIN # ON u = w GROUP BY k", "t");
    try t.expectError(error.OtherQuery, table.merged(other, own, &.{ 0, 1, 2 }));

    // The other table has become another between two workers.
    try table.write("side.parq", "SELECT u AS w, s AS name FROM 'ci/fixtures/parquet/census_topk.parquet' WHERE u % 8 < 2");
    const later = try table.answered(question, shares, .{ .workers = 1 });
    try t.expectError(error.SourceChanged, table.merged(question, &.{ own[0], later[1], own[2] }, &.{ 0, 1, 2 }));

    // One of the files has a column that the query uses as another type, or one that it doesn't use.
    const few = asked("SELECT k, count(*) AS n FROM t GROUP BY k");
    try table.write("1.parquet", "SELECT u, 1 AS s, CASE WHEN u % 3 = 0 THEN NULL ELSE u % 40 END AS k FROM 'ci/fixtures/parquet/census_topk.parquet'");
    _ = try table.merged(few, try table.answered(few, shares, .{ .workers = 1 }), &.{ 0, 1, 2 });
    try table.write("1.parquet", "SELECT u, s, CAST(u AS DOUBLE) AS k FROM 'ci/fixtures/parquet/census_topk.parquet'");
    try t.expectError(error.SplitTypesDiffer, table.merged(few, try table.answered(few, shares, .{ .workers = 1 }), &.{ 0, 1, 2 }));
}

test "partial: an answer that got damaged is an error, whatever is wrong with it" {
    var table: Table = undefined;
    try table.init("s, u % 9 AS k, CAST(u AS DOUBLE) AS d");
    defer table.deinit();
    for ([_][]const u8{
        "SELECT k, max(s) AS m, sum(d) AS a, arg_min(s, d) AS b, count(*) AS n FROM t GROUP BY k",
        "SELECT CASE WHEN k > 3 THEN s END AS m, k, d, CASE WHEN k = 2 THEN TRUE END AS yes, CAST(k AS DECIMAL(30, 2)) AS w FROM t ORDER BY d LIMIT 9",
    }) |sql| try damaged(&table, asked(sql));
}
fn damaged(table: *Table, question: partial.Question) !void {
    const a = table.arena.allocator();
    const own = try table.answered(question, &.{&.{0}}, .{ .workers = 1 });
    const bytes = own[0].bytes;
    for ([_]usize{ 0, 7, 8, 15, 16, bytes.len / 2, bytes.len - 1 }) |len|
        try t.expectError(error.DamagedGroups, table.gathered(question, &.{.{ .share = own[0].share, .bytes = bytes[0..len] }}, &.{0}, 64 << 20));
    const wrong = try a.dupe(u8, bytes);
    // The first Zstd frame follows the decoded and compressed lengths. Even with a
    // recomputed checksum an impossible decoded size must fail before allocation.
    const frame = std.mem.indexOf(u8, bytes, "\x28\xb5\x2f\xfd") orelse return error.MissingFrame;
    std.mem.writeInt(u64, wrong[frame - 16 ..][0..8], std.math.maxInt(u64), .little);
    std.mem.writeInt(u64, wrong[bytes.len - 8 ..][0..8], std.hash.XxHash64.hash(0, wrong[0 .. bytes.len - 8]), .little);
    try t.expectError(error.DamagedGroups, table.gathered(question, &.{.{ .share = own[0].share, .bytes = wrong }}, &.{0}, 64 << 20));
    @memcpy(wrong, bytes);
    for (0..bytes.len) |at| {
        wrong[at] ^= 0xff;
        defer wrong[at] = bytes[at];
        try t.expectError(error.DamagedGroups, table.gathered(question, &.{.{ .share = own[0].share, .bytes = wrong }}, &.{0}, 64 << 20));
        if (at >= bytes.len - 8) continue;
        // With a sum that fits it may even be groups, but never leads out of the bytes.
        std.mem.writeInt(u64, wrong[bytes.len - 8 ..][0..8], std.hash.XxHash64.hash(0, wrong[0 .. bytes.len - 8]), .little);
        defer @memcpy(wrong[bytes.len - 8 ..], bytes[bytes.len - 8 ..]);
        _ = table.gathered(question, &.{.{ .share = own[0].share, .bytes = wrong }}, &.{0}, 64 << 20) catch {};
    }
}

test "partial: groups that take more than an answer may have are refused with the reason" {
    var table: Table = undefined;
    try table.init("s");
    defer table.deinit();
    const question = asked("SELECT s, count(*) AS n FROM t GROUP BY s");
    var diag: Diag = .{};
    var q: Query = undefined;
    try q.initSource(t.allocator, .{ .part = .{ .question = question, .files = &.{.{ .path = table.paths[0] }} } }, null, .{ .workers = 2 }, null, &diag);
    defer q.deinit();
    const share: partial.Share = .{ .round = @splat(0), .files = &.{.{ .path = table.paths[0] }} };
    try t.expectError(error.AnswerTooLarge, partial.answer(&q, t.allocator, &share, question.program, 10_000, false));
    try t.expect(std.mem.indexOf(u8, diag.detail.refused.get(), "10000 bytes") != null);
}

test "partial: a table that one program would only look rows up in can't be split" {
    var table: Table = undefined;
    try table.init("u");
    defer table.deinit();
    const row = " FROM 'ci/fixtures/parquet/census_topk.parquet' WHERE u = 49758785";
    try table.write("0.parquet", "SELECT 1 AS k" ++ row ++ " UNION ALL SELECT 2 AS k" ++ row);
    try table.write("side.parq", "SELECT 2 AS id, 7 AS score" ++ row ++ " UNION ALL SELECT 1 AS id, 7 AS score" ++ row ++ " UNION ALL SELECT 3 AS id, 7 AS score" ++ row);
    // Both rows are as good, and the larger table has the other one first.
    const sql = "SELECT arg_min(k, score) AS a FROM $ JOIN # ON k = id";
    try t.expectEqualStrings("{\"a\":2}\n", try table.aloneOver(table.paths[0], sql));
    var diag: Diag = .{};
    var q: Query = undefined;
    const question = asked(try table.over(sql, "t"));
    try t.expectError(error.CannotSplit, q.initCut(t.allocator, question, table.paths[0..1], .{}, null, &diag));
    const why = diag.detail.refused.get();
    try t.expect(std.mem.indexOf(u8, why, "begin with another one") != null);
    try t.expectStringStartsWith(why, table.side);
    try t.expectStringStartsWith(why[table.side.len..], " can be split instead: ");
}

test "partial: of the tables that can be split the largest is, if none is named" {
    var table: Table = undefined;
    try table.init("u, s");
    defer table.deinit();
    const large = "'ci/fixtures/parquet/census_topk.parquet'"; // as many rows as $, and more than #
    const Case = struct { []const u8, enum { large, all, side, none }, []const u8 };
    for ([_]Case{
        .{ "SELECT count(*) FROM $", .all, "" },
        .{ "SELECT count(*) FROM # JOIN $ ON id = u", .all, "" },
        .{ "SELECT count(*) FROM # JOIN " ++ large ++ " x ON id = x.u", .large, "" },
        // Of two that are as large, the first.
        .{ "SELECT count(*) FROM $ x JOIN " ++ large ++ " y ON x.u = y.u JOIN # ON id = x.u", .all, "" },
        .{ "SELECT count(*) FROM " ++ large ++ " x JOIN $ y ON x.u = y.u JOIN # ON id = x.u", .large, "" },
        // The largest is read twice, or as a whole.
        .{ "SELECT count(*) FROM " ++ large ++ " x JOIN " ++ large ++ " y ON x.u = y.u JOIN # ON id = x.u", .none, "more than once" },
        .{ "SELECT count(*) FROM # WHERE w < (SELECT max(u) FROM " ++ large ++ ")", .side, "" },
        .{ "SELECT max(n) FROM (SELECT id, count(*) AS n FROM # GROUP BY id) x", .side, "" },
        .{ "SELECT u FROM $", .none, "no aggregate" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        const a = table.arena.allocator();
        var question = asked(try table.over(case[0], try std.fmt.allocPrint(a, "'{s}'", .{table.all})));
        question.split = null;
        var diag: Diag = .{};
        var q: Query = undefined;
        const got = q.initCut(t.allocator, question, &.{}, .{}, null, &diag);
        if (case[1] == .none) {
            try t.expectError(error.CannotSplit, got);
            try t.expect(std.mem.indexOf(u8, diag.detail.refused.get(), case[2]) != null);
            continue;
        }
        try got;
        defer q.deinit();
        try t.expectEqualStrings(switch (case[1]) {
            .large => large[1 .. large.len - 1],
            .all => table.all,
            .side => table.side,
            .none => unreachable,
        }, q.cut.?.tables[q.cut.?.split.index()].name);
        // Named, it is the same.
        question.split = q.cut.?.tables[q.cut.?.split.index()].name;
        var again: Query = undefined;
        try again.initCut(t.allocator, question, &.{question.split.?}, .{}, null, &diag);
        defer again.deinit();
        try t.expectEqualSlices(u8, &q.cut.?.fingerprint, &again.cut.?.fingerprint);
    }
}

test "partial: a file can be split by its row groups" {
    var table: Table = undefined;
    try table.init("u");
    defer table.deinit();
    const flat = "ci/fixtures/parquet/census_topk.parquet"; // 8 row groups
    for ([_][2][]const u8{
        .{ flat, "SELECT count(*) AS n, sum(u) AS a FROM $" },
        .{ flat, "SELECT u % 100 AS k, count(*) AS n, min(s) AS a, arg_min(u, n) AS b FROM $ GROUP BY 1" },
        .{ flat, "SELECT s, max(u) AS a FROM $ WHERE u % 3 = 0 GROUP BY s" },
        .{ "ci/fixtures/parquet/struct_fields.parquet", "SELECT q.s, sum(q.a) AS n FROM $ q WHERE q.x > 9 GROUP BY q.s" },
    }) |case| {
        const file, const sql = case;
        errdefer std.debug.print("{s}\n", .{sql});
        const question = asked(try table.over(sql, "t"));
        const want = try table.aloneOver(file, sql);
        for ([_]u32{ 1, 3, 8, 11 }) |of| {
            const a = table.arena.allocator();
            const shares = try a.alloc([]const read.Piece, of);
            const order = try a.alloc(usize, of);
            for (shares, order, 0..) |*share, *place, i| {
                const at: u32 = @intCast(i);
                share.* = try a.dupe(read.Piece, &.{.{ .path = file, .span = .{ .start = at, .end = at + 1, .of = of } }});
                place.* = of - 1 - i;
            }
            const answers = try table.answeredBy(question, shares, .{ .workers = 2 });
            try t.expectEqualStrings(want, try table.merged(question, answers, order));
        }
    }
    const beyond: []const read.Piece = &.{.{ .path = flat, .span = .{ .start = 2, .end = 4, .of = 3 } }};
    try t.expectError(error.InvalidPlan, table.answeredBy(asked("SELECT count(*) FROM t"), &.{beyond}, .{ .workers = 1 }));
}

test "partial: files that store a column as different types are read as the one that suits all" {
    var table: Table = undefined;
    try table.init("u, s, CAST(u % 1000 AS BIGINT) AS x, CAST(u % 9 AS DECIMAL(4, 1)) AS m");
    defer table.deinit();
    const from = " FROM 'ci/fixtures/parquet/census_topk.parquet' WHERE u % 7 % 5 = ";
    try table.write("1.parquet", "SELECT u, s, CAST(u % 1000 AS DOUBLE) AS x, CAST(u % 9 AS DECIMAL(12, 3)) AS m" ++ from ++ "1");
    try table.write("3.parquet", "SELECT u, s, CAST(u % 1000 AS BIGINT) AS x, CAST(u % 9 AS DECIMAL(4, 1)) AS m" ++ from ++ "3");
    const shares: []const []const usize = &.{ &.{0}, &.{ 1, 2 }, &.{3}, &.{4} };
    for ([_][]const u8{
        "SELECT x, count(*) AS n, sum(x) AS a, max(x) AS b FROM $ GROUP BY x",
        "SELECT m, sum(m) AS a, avg(m) AS b FROM $ GROUP BY m",
        "SELECT max(x + 1) AS a, min(x) AS b, sum(m) AS e FROM $",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        const plain = asked(try table.over(sql, "t"));
        try t.expectError(error.SplitTypesDiffer, table.merged(plain, try table.answered(plain, shares, .{ .workers = 1 }), &.{ 0, 1, 2, 3 }));
        try t.expectEqualStrings(try table.alone(sql), try table.together(sql, shares, &.{ 3, 1, 0, 2 }, .{ .workers = 2 }));
    }
}

test "partial: a worker reads the version of a file that it is told to, or nothing" {
    var table: Table = undefined;
    try table.init("u, s");
    defer table.deinit();
    const question = asked("SELECT count(*) AS n FROM t");
    var q: Query = undefined;
    try q.initCut(t.allocator, question, table.paths[0..1], .{}, null, null);
    const seen = try table.arena.allocator().dupe(u8, q.bound.sources[0].versions[0]);
    q.deinit();
    const pinned: []const read.Piece = &.{.{ .path = table.paths[0], .version = seen }};
    _ = try table.answeredBy(question, &.{pinned}, .{ .workers = 1 });
    try table.write("0.parquet", "SELECT u, 1 AS s FROM 'ci/fixtures/parquet/census_topk.parquet'");
    try t.expectError(error.SourceChanged, table.answeredBy(question, &.{pinned}, .{ .workers = 1 }));
}

test "partial: a star in the name of a file that a pattern has found is only a star" {
    const test_skip = @import("../test_skip.zig");
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "asterisk in filename");
    var f: Table = undefined;
    try f.init("u");
    defer f.deinit();
    // Read as a pattern, the first name stands for both. Their contents are the same, so in a store their versions are too.
    for ([_][]const u8{ "a*.parq", "ab.parq" }) |name| try f.write(name, "SELECT u FROM 'ci/fixtures/parquet/census_topk.parquet'");
    const pattern = try std.mem.replaceOwned(u8, f.arena.allocator(), f.side, "side.parq", "a*.parq");
    const sql = "SELECT count(*) AS n, sum(u) AS total FROM $";
    const question = asked(try f.over(sql, "t"));
    var q: Query = undefined;
    try q.initCut(t.allocator, question, &.{pattern}, .{}, null, null);
    defer q.deinit();
    const found = q.bound.sources[q.cut.?.split.index()].paths;
    try t.expectEqual(2, found.len);
    const answers = try f.answeredBy(question, &.{ &.{.{ .path = found[0] }}, &.{.{ .path = found[1] }} }, .{});
    try t.expectEqualStrings(try f.aloneOver(pattern, sql), try f.merged(question, answers, &.{ 0, 1 }));
}

test "partial: groups to be sent can only be handed over, and nobody reads their answers" {
    const Taking = struct {
        err: ?anyerror = null,
        fn groups(ctx: *anyopaque, given: c.MergeableGroups, lease: c.Lease) !void {
            const taking: *@This() = @ptrCast(@alignCast(ctx));
            try t.expect(given.view.len > 0);
            if (given.view.gather(given.view.ctx, &.{0}, lease)) |_| {} else |err| taking.err = err;
        }
        fn write(_: *anyopaque, _: c.Offer) !void {}
        fn commit(_: *anyopaque) !void {}
        fn abort(_: *anyopaque) void {}
    };
    var q: Query = undefined;
    const question = asked("SELECT s, sum(u) AS a FROM t GROUP BY s");
    try q.initSource(t.allocator, .{ .part = .{ .question = question, .files = &.{.{ .path = "ci/fixtures/parquet/census_topk.parquet" }} } }, null, .{ .workers = 1 }, null, null);
    defer q.deinit();
    var taking: Taking = .{};
    var sink: c.Sink = .{ .ctx = &taking, .mode = .staged, .groups = Taking.groups, .write = Taking.write, .commit = Taking.commit, .abort = Taking.abort };
    _ = try q.run(t.allocator, sink);
    try t.expectEqual(error.AnswersNotWorkedOut, taking.err.?);
    sink.mode = .irreversible;
    try t.expectError(error.InvalidPlan, q.run(t.allocator, sink));
    sink.mode = .staged;
    sink.groups = null;
    try t.expectError(error.AnswerNotHandedOut, q.run(t.allocator, sink));
    var whole: Query = undefined;
    try whole.init(t.allocator, "SELECT count(*) FROM 'ci/fixtures/parquet/census_topk.parquet'", .{ .workers = 1 }, null, null);
    defer whole.deinit();
    sink.groups = Taking.groups;
    try t.expectError(error.AnswerNotHandedOut, whole.run(t.allocator, sink));
}

test "partial: a query that fails on one file's type is no failure if all files settle on another" {
    var table: Table = undefined;
    try table.init("u AS k");
    defer table.deinit();
    // Up to the largest INTEGER, then BIGINT, and one without a sign.
    try table.write("0.parquet", "SELECT p AS k FROM 'ci/fixtures/parquet/limit_before_overflow.parquet'");
    try table.write("2.parquet", "SELECT u AS k FROM 'ci/fixtures/parquet/full_match.parquet'");
    const shares: []const []const usize = &.{ &.{0}, &.{1}, &.{2}, &.{ 3, 4 } };
    const sql = "SELECT max(k + 1) AS a, min(k) AS b, count(*) AS n FROM $";
    const plain = asked(try table.over(sql, "t"));
    try t.expectError(error.IntegerOverflowAdd, table.answered(plain, shares[0..1], .{ .workers = 1 }));
    // So the types are what to ask it for then.
    const a = table.arena.allocator();
    const one = try partial.typesOf(a, null, &.{.{ .path = table.paths[0] }}, null);
    const other = try partial.typesOf(a, null, &.{.{ .path = table.paths[1] }}, null);
    try t.expect(try partial.sameTypes(a, null, one, one));
    try t.expect(!try partial.sameTypes(a, null, one, other));
    try t.expectEqualStrings(try table.alone(sql), try table.together(sql, shares, &.{ 3, 0, 2, 1 }, .{ .workers = 1 }));
    const by_key = "SELECT k, count(*) AS n FROM $ GROUP BY k";
    try t.expectEqualStrings(try table.alone(by_key), try table.together(by_key, shares, &.{ 1, 0, 2, 3 }, .{ .workers = 2 }));
}

test "partial: a worker needn't care for what is made of the groups" {
    const file = "ci/fixtures/parquet/group_order.parquet";
    for ([_][]const u8{
        "SELECT k, sum(i) + 1 AS s FROM t GROUP BY k HAVING count(*) > 1 ORDER BY s DESC, k LIMIT 5",
        "SELECT k, sum(i) AS a, max(i) AS b, sum(i) + max(i) AS e, sum(i) - max(i) AS f, 1 AS g FROM t GROUP BY k",
        "SELECT count(*) AS n FROM (SELECT k, sum(i) AS a, max(i) AS b FROM t GROUP BY k)",
        "SELECT DISTINCT k FROM t",
        "SELECT count(DISTINCT k) AS n FROM t",
        "SELECT k, sum(i) AS a FROM t GROUP BY ROLLUP (k)",
        "SELECT k, sum(i) AS a, row_number() OVER (ORDER BY sum(i)) AS n, rank() OVER (ORDER BY k) AS m FROM t GROUP BY k",
        "SELECT k, sum(i) AS a FROM t GROUP BY k LIMIT 0",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        const question = asked(sql);
        const files: []const read.Piece = &.{.{ .path = file }};
        var q: Query = undefined;
        try q.initSource(t.allocator, .{ .part = .{ .question = question, .files = files } }, null, .{ .workers = 2 }, null, null);
        defer q.deinit();
        const share: partial.Share = .{ .round = @splat(0), .files = files };
        const bytes, _ = try partial.answer(&q, t.allocator, &share, question.program, 1 << 20, false);
        defer t.allocator.free(bytes);
        var room: Room = undefined;
        try room.init();
        defer room.deinit();
        const schemas: partial.Schemas = try .of(room.arena.allocator(), bytes);
        const cut = try partial.bind(room.arena.allocator(), &room.programs, schemas.catalog(), question);
        var merger: partial.Merger = undefined;
        try merger.init(.{ .allocator = t.allocator, .bytes = 1 << 30 }, &cut, question.program);
        defer merger.deinit();
        try merger.add(&share, bytes);
        try t.expectEqual(6, (try merger.finish()).mergeable.view.len);
    }
}

test "partial: files may disagree on a type if the query only asks which rows have a value" {
    var table: Table = undefined;
    try table.init("NULLIF(u % 7, 3) AS h, u AS g");
    defer table.deinit();
    try table.write("1.parquet", "SELECT CASE WHEN u % 3 = 0 THEN s END AS h, u AS g FROM 'ci/fixtures/parquet/census_topk.parquet' WHERE u % 7 % 5 = 1");
    // Its bytes: what a query makes of a FLOAT16 is written as a DOUBLE.
    try std.Io.Dir.cwd().copyFile("ci/fixtures/parquet/mixed_float16.parquet", table.tmp.dir, "4.parquet", std.Io.Threaded.global_single_threaded.io(), .{});
    const shares: []const []const usize = &.{ &.{0}, &.{ 1, 2 }, &.{3}, &.{4} };
    for ([_][]const u8{
        "SELECT count(*) AS n, count(h) AS a FROM $",
        "SELECT g % 10 AS k, count(*) AS n, count(h) AS a FROM $ GROUP BY 1",
        "SELECT CASE WHEN h IS NULL THEN 1 ELSE 2 END AS k, count(*) AS n, sum(g) AS a FROM $ GROUP BY 1",
        "SELECT g % 10 AS k, sum(g) AS a FROM $ WHERE h IS NOT NULL GROUP BY 1",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        const want = try table.alone(sql);
        // Nobody has to look at all files first.
        const plain = asked(try table.over(sql, "t"));
        try t.expectEqualStrings(want, try table.merged(plain, try table.answered(plain, shares, .{ .workers = 1 }), &.{ 2, 0, 3, 1 }));
        try t.expectEqualStrings(want, try table.together(sql, shares, &.{ 3, 1, 0, 2 }, .{ .workers = 2 }));
    }
    // Its values are another matter: no type suits all files.
    var q: Query = undefined;
    const question = asked("SELECT max(h) AS a FROM t");
    try t.expectError(error.SplitTypesDiffer, table.merged(question, try table.answered(question, &.{ &.{0}, &.{1} }, .{ .workers = 1 }), &.{ 0, 1 }));
    try t.expectError(error.SchemaMismatch, q.initCut(t.allocator, question, &table.paths, .{}, null, null));
}

test "partial: a disagreement on types never hides a broken or foreign answer in any order" {
    var table: Table = undefined;
    try table.init("CAST(u % 7 AS INTEGER) AS k");
    defer table.deinit();
    try table.write("1.parquet", "SELECT CAST(u AS BIGINT) AS k FROM 'ci/fixtures/parquet/census_topk.parquet'");
    const question = asked("SELECT max(k) AS biggest FROM t");
    const shares: []const []const usize = &.{ &.{0}, &.{1}, &.{0} };
    const parts = try table.answered(question, shares, .{ .workers = 1 });
    var foreign = question;
    foreign.program = "another";
    const other = try table.answered(foreign, shares, .{ .workers = 1 });
    try table.write("0.parquet", "SELECT CAST(u % 3 AS INTEGER) AS k FROM 'ci/fixtures/parquet/census_topk.parquet'");
    const later = try table.answered(question, shares, .{ .workers = 1 });
    const Case = enum { damaged, program, round, share, version };
    for ([_][3]usize{ .{ 0, 1, 2 }, .{ 0, 2, 1 }, .{ 1, 0, 2 }, .{ 1, 2, 0 }, .{ 2, 0, 1 }, .{ 2, 1, 0 } }) |order| {
        for ([_]Case{ .damaged, .program, .round, .share, .version }) |case| {
            var room: Room = undefined;
            try room.init();
            defer room.deinit();
            const arena = room.arena.allocator();
            const schemas: partial.Schemas = try .of(arena, parts[order[0]].bytes);
            const cut = try partial.bind(arena, &room.programs, schemas.catalog(), question);
            var merger: partial.Merger = undefined;
            try merger.init(.{ .allocator = t.allocator, .bytes = 1 << 30 }, &cut, question.program);
            defer merger.deinit();
            var discarded = false;
            const failure = for (order) |i| {
                var part = parts[i];
                if (i == 2) switch (case) {
                    .damaged => part.bytes = part.bytes[0 .. part.bytes.len - 3],
                    .program => part = other[i],
                    .round => part.share.round = @splat(1),
                    .share => part.share.index = 0,
                    .version => part = later[i],
                };
                const result = if (discarded) merger.check(&part.share, part.bytes) else merger.add(&part.share, part.bytes);
                result catch |err| {
                    if (err != error.SplitTypesDiffer) break err;
                    discarded = true;
                };
            } else return error.MissingFailure;
            const want: anyerror = switch (case) {
                .damaged => error.DamagedGroups,
                .program => error.OtherProgram,
                .round, .share => error.OtherShare,
                .version => error.SourceChanged,
            };
            try t.expectEqual(want, failure);
        }
    }
}
