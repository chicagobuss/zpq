//! The joins of a request in JSON (`syntax.Join`), as flags with other tables beside the inputs.
const std = @import("std");
const c = @import("contract.zig");
const query = @import("query.zig");
const partial = @import("partial.zig");
const Settings = @import("choose.zig").Settings;
const syntax_json = @import("../core/expr/syntax_json.zig");
const Diag = @import("../core/diag.zig").Diag;
const metadata = @import("../core/parquet/metadata.zig");
const tools = @import("read/footer_tools.zig");
const Files = @import("enough_tests.zig").Files;
const t = std.testing;

const whole: c.Meaning = .{ .int = .{} };
const tables = [_][]const u8{ "facts", "names", "twice", "pairs", "places", "many", "left", "right", "twins", "none", "narrow" };

fn write(f: *Files) !void {
    // Each `v` is another power of two, so a sum says which rows are in it.
    try f.write("facts", &.{ "k", "g", "v" }, &.{ whole, whole, whole }, .{
        &[_]?i64{ 1, 2, 2, 3, null, 5 },
        &[_]?i64{ 1, 1, 2, 2, 1, null },
        &[_]?i64{ 1, 2, 4, 8, 16, 32 },
    }, 2);
    // Its `k` is another column than the one of `facts`.
    try f.write("names", &.{ "id", "name", "k" }, &.{ whole, .text, whole }, .{
        &[_]?i64{ 1, 2, 3, null },
        &[_]?c.Text{ "a", "b", null, "z" },
        &[_]?i64{ 10, 20, 30, 40 },
    }, 3);
    try f.write("twice", &.{ "id", "name" }, &.{ whole, .text }, .{
        &[_]?i64{ 1, 2, 2, 5 },
        &[_]?c.Text{ "p", "q", "again", "r" },
    }, 4);
    try f.write("pairs", &.{ "a", "b", "w" }, &.{ whole, whole, whole }, .{
        &[_]?i64{ 1, 2, 3, 2 },
        &[_]?i64{ 1, 1, 2, 2 },
        &[_]?i64{ 100, 200, 300, 400 },
    }, 4);
    try f.write("places", &.{ "k", "place" }, &.{ whole, .text }, .{ &[_]?i64{ 10, 20 }, &[_]?c.Text{ "x", "y" } }, 4);
    // So many more rows than `facts` that any other join would hold those. Its last key was there before.
    var many: [3000]?i64 = undefined;
    for (&many, 0..) |*key, i| key.* = if (i == many.len - 1) 7 else @intCast(i);
    try f.write("many", &.{"id"}, &.{whole}, .{&many}, 1000);
}

const Asked = struct {
    inputs: []const u8 = "facts",
    range: ?*const query.key_ranges.Range = null,
    pieces: @FieldType(query.FlagQuery, "pieces") = null,
    settled: ?[]const u8 = null,
    aggregate: []const u8 = "sum(v) as s,count(*) as n",
    by: ?[]const u8 = null,
    filter: ?[]const u8 = null,
    limits: Settings,
    diag: ?*Diag = null,
};

/// In `form` each `{name}` is a file.
fn joinOf(f: *Files, form: []const u8) !query.FlagJoin {
    const a = f.arena.allocator();
    var text = form;
    for (tables) |name| {
        const path = try std.json.Stringify.valueAlloc(a, try f.path(name), .{});
        text = try std.mem.replaceOwned(u8, a, text, try std.fmt.allocPrint(a, "{{{s}}}", .{name}), path);
    }
    return syntax_json.join(a, try std.json.parseFromSliceLeaky(std.json.Value, a, text, .{}));
}

fn ask(f: *Files, form: []const u8, asked: Asked) ![]const u8 {
    const a = f.arena.allocator();
    const join = try joinOf(f, form);
    var q: query.Query = undefined;
    try q.initSource(t.allocator, .{ .flags = .{
        .inputs = &.{try f.path(asked.inputs)},
        .aggregate = asked.aggregate,
        .group_by = asked.by,
        .filter = asked.filter,
        .join = &join,
        .range = asked.range,
        .pieces = asked.pieces,
        .settled = asked.settled,
    } }, null, asked.limits, null, asked.diag);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return out.written();
}

test "engine: a join in JSON means what SQL would say" {
    var f: Files = .empty();
    defer f.deinit();
    try write(&f);

    const names = "\"build\":{\"path\":{names},\"key\":\"id\"";
    const twice = "\"build\":{\"path\":{twice},\"key\":\"id\"";
    const pairs = "\"fk\":\"k\",\"fk_more\":[\"g\"],\"build\":{\"path\":{pairs},\"key\":\"a\",\"key_more\":[\"b\"]";
    // The table that is joined to this one publishes a `k` that is none of the inputs'.
    const through = "\"fk\":\"k\"," ++ names ++ ",\"columns\":[\"k\"],\"columns_as\":[\"other\"],\"dims\":[{\"fk\":\"k\",\"build\":{\"path\":{places},\"key\":\"k\",\"columns\":[\"k\"]}}]}";
    const there = "{\"null_check\":{\"column\":\"id\",\"is_not\":true}}";
    const Case = struct { []const u8, ?[]const u8, ?[]const u8, anyerror![]const u8 };
    const cases = [_]Case{
        // The four kinds. A NULL in the table leaves NOT IN no row, and matters to nothing else.
        .{ "{\"kind\":\"inner\",\"fk\":\"k\"," ++ names ++ "}}", null, null, "{\"s\":15,\"n\":4}\n" },
        .{ "{\"kind\":\"left\",\"fk\":\"k\"," ++ names ++ ",\"columns\":[\"name\"]}}", null, "name", "{\"name\":\"a\",\"s\":1,\"n\":1}\n{\"name\":\"b\",\"s\":6,\"n\":2}\n{\"name\":null,\"s\":56,\"n\":3}\n" },
        .{ "{\"kind\":\"semi\",\"fk\":\"k\"," ++ names ++ "}}", null, null, "{\"s\":15,\"n\":4}\n" },
        .{ "{\"kind\":\"anti\",\"fk\":\"k\"," ++ names ++ "}}", null, null, "{\"s\":null,\"n\":0}\n" },
        .{ "{\"kind\":\"anti\",\"fk\":\"k\"," ++ names ++ ",\"filter\":" ++ there ++ "}}", null, null, "{\"s\":32,\"n\":1}\n" },
        .{ "{\"kind\":\"anti\",\"not_exists\":true,\"fk\":\"k\"," ++ names ++ "}}", null, null, "{\"s\":48,\"n\":2}\n" },

        // A key that is there twice: no matter to SEMI, else refused, unless the table's own filter leaves one of them.
        .{ "{\"kind\":\"semi\",\"fk\":\"k\"," ++ twice ++ "}}", null, null, "{\"s\":39,\"n\":4}\n" },
        .{ "{\"kind\":\"inner\",\"fk\":\"k\"," ++ twice ++ "}}", null, null, error.DuplicateBuildKey },
        .{ "{\"kind\":\"left\",\"fk\":\"k\"," ++ twice ++ "}}", null, null, error.DuplicateBuildKey },
        .{ "{\"kind\":\"inner\",\"fk\":\"k\"," ++ names ++ "},\"semis\":[{\"unique\":true,\"fk\":\"g\"," ++ twice ++ "}}]}", null, null, error.DuplicateBuildKey },
        .{ "{\"kind\":\"inner\",\"fk\":\"k\"," ++ twice ++ ",\"filter\":{\"comparison\":{\"operand\":{\"column\":\"name\"},\"op\":\"NotEq\",\"value\":\"'again'\"}}}}", null, null, "{\"s\":39,\"n\":4}\n" },
        .{ "{\"kind\":\"inner\",\"fk\":\"k\",\"build\":{\"path\":{many},\"key\":\"id\"}}", null, null, error.DuplicateBuildKey },

        // The query's own condition comes after that: it can't leave one of them.
        .{ "{\"kind\":\"inner\",\"fk\":\"k\"," ++ twice ++ ",\"columns\":[\"name\"]}}", "name <> 'again'", null, error.DuplicateBuildKey },
        .{ "{\"kind\":\"inner\",\"fk\":\"k\"," ++ names ++ "},\"dims\":[{\"fk\":\"g\"," ++ twice ++ ",\"columns\":[\"name\"]}}]}", "name = 'p'", null, error.DuplicateBuildKey },

        // Keys of two columns.
        .{ "{\"kind\":\"inner\"," ++ pairs ++ ",\"columns\":[\"w\"]}}", "w > 100", null, "{\"s\":14,\"n\":3}\n" },
        .{ "{\"kind\":\"anti\",\"not_exists\":true," ++ pairs ++ "}}", null, null, "{\"s\":48,\"n\":2}\n" },
        .{ "{\"kind\":\"anti\"," ++ pairs ++ "}}", null, null, error.JoinNotInComposite },

        // A name means the inputs' column, unless the join gives it to a table's.
        .{ "{\"kind\":\"inner\",\"fk\":\"k\"," ++ names ++ ",\"columns\":[\"k\"],\"columns_as\":[\"other\"]}}", "k < 3 and other > 10", "other", "{\"other\":20,\"s\":6,\"n\":2}\n" },

        // A key is of the table that the join says, whatever others publish. A name in the query's own texts may be of any.
        .{ "{\"kind\":\"inner\",\"fk\":\"k\"," ++ names ++ ",\"columns\":[\"k\"]}}", null, null, "{\"s\":15,\"n\":4}\n" },
        .{ "{\"kind\":\"inner\",\"fk\":\"k\"," ++ names ++ ",\"columns\":[\"k\"]}}", "k = 1", null, error.AmbiguousColumn },
        .{ "{\"kind\":\"inner\",\"fk\":\"k\"," ++ names ++ ",\"columns\":[\"id\"],\"columns_as\":[\"g\"]},\"dims\":[{\"fk\":\"g\"," ++ names ++ "}}],\"semis\":[{\"fk\":\"g\"," ++ names ++ "}}]}", null, null, "{\"s\":15,\"n\":4}\n" },
        .{ "{\"kind\":\"inner\",\"fk\":\"other\"," ++ names ++ ",\"columns\":[\"k\"],\"columns_as\":[\"other\"]}}", null, null, error.UnknownColumn },
        .{ "{\"kind\":\"semi\"," ++ through ++ "}", null, null, "{\"s\":7,\"n\":3}\n" },
        .{ "{\"kind\":\"anti\"," ++ through ++ "}", null, null, "{\"s\":40,\"n\":2}\n" },
        .{ "{\"kind\":\"anti\",\"not_exists\":true," ++ through ++ "}", null, null, "{\"s\":56,\"n\":3}\n" },
        .{ "{\"kind\":\"inner\"," ++ through ++ "}", null, null, "{\"s\":7,\"n\":3}\n" },
        .{ "{\"kind\":\"inner\",\"fk\":\"\\\"k\\\"\"," ++ names ++ ",\"columns\":[\"\\\"name\\\"\"]}}", "name = 'a'", null, "{\"s\":1,\"n\":1}\n" },

        // Tables that stand beside, or are joined to, or thin out another one.
        .{ "{\"kind\":\"semi\",\"fk\":\"k\"," ++ names ++ "},\"dims\":[{\"fk\":\"g\"," ++ names ++ ",\"columns\":[\"name\"]}}]}", null, "name", "{\"name\":\"a\",\"s\":3,\"n\":2}\n{\"name\":\"b\",\"s\":12,\"n\":2}\n" },
        .{ "{\"kind\":\"semi\",\"fk\":\"k\"," ++ names ++ "},\"dims\":[{\"left\":true,\"fk\":\"g\",\"build\":{\"path\":{places},\"key\":\"k\",\"columns\":[\"place\"]}}]}", "place IS NULL", null, "{\"s\":15,\"n\":4}\n" },
        .{ "{\"kind\":\"inner\",\"fk\":\"k\"," ++ names ++ ",\"columns\":[\"k\"],\"columns_as\":[\"other\"],\"dims\":[{\"fk\":\"k\",\"build\":{\"path\":{places},\"key\":\"k\",\"columns\":[\"place\"]}}]}}", null, "place", "{\"place\":\"x\",\"s\":1,\"n\":1}\n{\"place\":\"y\",\"s\":6,\"n\":2}\n" },
        .{ "{\"kind\":\"semi\",\"fk\":\"k\"," ++ names ++ ",\"semis\":[{\"fk\":\"k\",\"build\":{\"path\":{places},\"key\":\"k\"}}]}}", null, null, "{\"s\":7,\"n\":3}\n" },

        // The inputs may be such a table as well.
        .{ "{\"kind\":\"semi\",\"fk\":\"k\",\"build\":{\"path\":{facts},\"key\":\"g\"}}", null, null, "{\"s\":7,\"n\":3}\n" },
    };
    for (cases) |case| for ([_]usize{ 1, 3 }) |workers| for ([_]bool{ false, true }) |scan_all| {
        errdefer std.debug.print("{s} filter {?s} by {?s}, {d} workers\n", .{ case[0], case[1], case[2], workers });
        const got = ask(&f, case[0], .{ .filter = case[1], .by = case[2], .limits = .{ .workers = workers, .scan_all = scan_all } });
        if (case[3]) |want| try t.expectEqualStrings(want, try got) else |err| try t.expectError(err, got);
    };
}

test "engine: which row groups of the inputs count, and as which types, is nothing to a joined table" {
    var f: Files = .empty();
    defer f.deinit();
    try write(&f);
    const path = try f.path("facts");
    const settled = try partial.typesOf(f.arena.allocator(), null, &.{.{ .path = path }}, null);
    for ([_][]const u8{
        // It has fewer columns, so the inputs' types can't be those of its own.
        "{\"kind\":\"semi\",\"fk\":\"k\",\"build\":{\"path\":{twice},\"key\":\"id\"}}",
        // The same file: its first row group alone has no 2 in `g`.
        "{\"kind\":\"semi\",\"fk\":\"k\",\"build\":{\"path\":{facts},\"key\":\"g\"}}",
    }) |form| try t.expectEqualStrings("{\"s\":3,\"n\":2}\n", try ask(&f, form, .{
        .pieces = &.{.{ .path = path, .span = .{ .start = 0, .end = 1, .of = 3 } }},
        .settled = settled,
        .limits = .{},
    }));
}

test "engine: a joined table that is too large is refused while it is read, within the memory" {
    var f: Files = .empty();
    defer f.deinit();
    try write(&f);
    const a = f.arena.allocator();
    const rows = 200_000;
    const ids = try a.alloc(?i64, rows);
    const labels = try a.alloc(?c.Text, rows);
    for (ids, labels, 0..) |*id, *label, i| {
        id.* = @intCast(i);
        label.* = try std.fmt.allocPrint(a, "a label that is too long to be held in place {d}", .{i});
    }
    try f.write("places", &.{ "k", "place" }, &.{ whole, .text }, .{ ids, labels }, 10_000);
    const join = "{\"kind\":\"inner\",\"fk\":\"k\",\"build\":{\"path\":{places},\"key\":\"k\",\"columns\":[\"place\"]}}";
    try t.expectEqualStrings("{\"s\":47,\"n\":5}\n", try ask(&f, join, .{ .aggregate = "sum(v) as s,count(place) as n", .limits = .{} }));
    for ([_]usize{ 1, 4 }) |workers| {
        var diag: Diag = .{};
        const memory = 6 << 20;
        try t.expectError(error.ExceededMemoryBudget, ask(&f, join, .{ .aggregate = "max(place) as p", .limits = .{ .workers = workers, .memory = memory }, .diag = &diag }));
        const stop = diag.detail.memory;
        try t.expect(stop.join_table and stop.held <= memory);
    }
}

test "engine: shares of a join by its key come to the answer of the whole" {
    var f: Files = .empty();
    defer f.deinit();
    const least = std.math.minInt(i64);
    const most = std.math.maxInt(i64);
    // Two rows each row group, so that a key is on both sides of an end, or has several row groups for itself.
    var values: [14]?i64 = undefined;
    for (&values, 0..) |*v, i| v.* = @as(i64, 1) << @intCast(i);
    try f.write("left", &.{ "k", "v" }, &.{ whole, whole }, .{
        &[_]?i64{ least, -7, -7, 0, 2, 2, 2, 2, 2, 5, 6, 9, 40, most }, &values,
    }, 2);
    try f.write("right", &.{ "id", "w" }, &.{ whole, whole }, .{
        &[_]?i64{ least, -100, -7, 1, 2, 5, 9, 11, 50, 60, 70, most }, values[0..12],
    }, 3);
    try f.write("twins", &.{ "id", "w" }, &.{ whole, whole }, .{ &[_]?i64{ -7, 1, 2, 11, 11 }, values[0..5] }, 2);
    // The ends of a range don't fit in this one's type.
    try f.write("narrow", &.{ "id", "w" }, &.{ .{ .int = .{ .bits = 32 } }, whole }, .{
        &[_]?i64{ std.math.minInt(i32), -7, 2, 9, std.math.maxInt(i32) }, values[0..5],
    }, 2);
    try f.write("none", &.{ "id", "w" }, &.{ whole, whole }, .{ &[_]?i64{}, values[0..0] }, 2);
    const a = f.arena.allocator();
    var shared: usize = 0;
    for ([_][]const u8{ "right", "none", "left", "twins", "narrow" }) |table| for ([_][]const u8{
        "{\"kind\":\"inner\",\"fk\":\"k\",\"build\":{\"path\":{t},\"key\":\"id\"}}",
        "{\"kind\":\"left\",\"fk\":\"k\",\"build\":{\"path\":{t},\"key\":\"id\"}}",
        // Its key is called as the inputs' is.
        "{\"kind\":\"left\",\"fk\":\"k\",\"build\":{\"path\":{t},\"key\":\"id\",\"columns\":[\"id\"],\"columns_as\":[\"k\"]}}",
        "{\"kind\":\"semi\",\"fk\":\"k\",\"build\":{\"path\":{t},\"key\":\"id\"}}",
        "{\"kind\":\"anti\",\"fk\":\"k\",\"build\":{\"path\":{t},\"key\":\"id\"}}",
        "{\"kind\":\"anti\",\"not_exists\":true,\"fk\":\"k\",\"build\":{\"path\":{t},\"key\":\"id\"}}",
        "{\"kind\":\"left\",\"fk\":\"k\",\"build\":{\"path\":{t},\"key\":\"id\",\"filter\":{\"comparison\":{\"operand\":{\"column\":\"w\"},\"op\":\"Gt\",\"value\":\"4\"}}},\"dims\":[{\"fk\":\"k\",\"build\":{\"path\":{t},\"key\":\"id\"}}]}",
    }) |form| for ([_]bool{ false, true }) |scan_all| {
        // The inputs' own file as the joined table: its keys are there more than once.
        const itself = std.mem.eql(u8, table, "left");
        if (itself and std.mem.indexOf(u8, form, "semi") == null and std.mem.indexOf(u8, form, "anti") == null) continue;
        var text = try std.mem.replaceOwned(u8, a, form, "{t}", try std.fmt.allocPrint(a, "{{{s}}}", .{table}));
        if (itself) text = try std.mem.replaceOwned(u8, a, text, "\"id\"", "\"k\"");
        const limits: Settings = .{ .scan_all = scan_all };
        const want = ask(&f, text, .{ .inputs = "left", .limits = limits });
        const join = try joinOf(&f, text);
        for ([_]usize{ 1, 2, 3, 5, 9 }) |workers| {
            errdefer std.debug.print("{s}, {d} workers, scan_all {}\n", .{ text, workers, scan_all });
            const shares = try sharesOf(&f, &join, workers, scan_all) orelse return error.NotShared;
            shared += 1;
            var sum: ?i64 = null;
            var rows: i64 = 0;
            var refused = false;
            for (shares) |*share| {
                const got = ask(&f, text, .{ .inputs = "left", .limits = limits, .range = &share.range }) catch |err| {
                    try t.expectEqual(error.DuplicateBuildKey, err);
                    refused = true;
                    continue;
                };
                const some = try std.json.parseFromSliceLeaky(struct { s: ?i64, n: i64 }, a, std.mem.trimEnd(u8, got, "\n"), .{});
                if (some.s) |s| sum = (sum orelse 0) + s;
                rows += some.n;
            }
            if (refused) {
                try t.expectError(error.DuplicateBuildKey, want);
            } else try t.expectEqualStrings(try want, try std.fmt.allocPrint(a, "{{\"s\":{?d},\"n\":{d}}}\n", .{ sum, rows }));
        }
    };
    try t.expect(shared > 200);
}

/// The table's footer says other things of the row groups' first column than what is in them.
fn lie(f: *Files, name: []const u8, said: []const [2]i64) !void {
    const a = f.arena.allocator();
    const sub_path = try std.fmt.allocPrint(a, "{s}.parquet", .{name});
    const bytes = try f.tmp.dir.readFileAlloc(t.io, sub_path, a, .unlimited);
    var meta = try metadata.open(a, bytes);
    try t.expectEqual(said.len, meta.row_groups.items.len);
    for (meta.row_groups.items, said) |*group, *ends| {
        const statistics = &group.columns.items[0].meta_data.?.statistics.?;
        statistics.min_value = std.mem.asBytes(&ends[0]);
        statistics.max_value = std.mem.asBytes(&ends[1]);
        statistics.null_count = 0;
    }
    try f.tmp.dir.writeFile(t.io, .{ .sub_path = sub_path, .data = try tools.refooted(a, bytes, "", &meta) });
}

test "engine: shares of a join are right under scan_all whatever the footers say" {
    var f: Files = .empty();
    defer f.deinit();
    const a = f.arena.allocator();
    var values: [8]?i64 = undefined;
    for (&values, 0..) |*v, i| v.* = @as(i64, 1) << @intCast(i);
    // Neither is sorted. Keys lie outside of what is said, and NULLs where there are said to be none.
    try f.write("left", &.{ "k", "v" }, &.{ whole, whole }, .{ &[_]?i64{ 1, 70, null, 50, 6, -9, 9, null }, &values }, 2);
    try lie(&f, "left", &.{ .{ 1, 2 }, .{ 3, 4 }, .{ 6, 6 }, .{ 9, 20 } });
    try f.write("right", &.{"id"}, &.{whole}, .{&[_]?i64{ 50, 6, -9, 11, 80 }}, 2);
    try lie(&f, "right", &.{ .{ 2, 4 }, .{ 5, 7 }, .{ 12, 13 } });
    try f.write("none", &.{"id"}, &.{whole}, .{&[_]?i64{ 50, null, 9 }}, 2);
    try lie(&f, "none", &.{ .{ 2, 3 }, .{ 9, 9 } });
    const Case = struct { []const u8, []const u8, i64, i64 };
    for ([_]Case{
        .{ "\"inner\"", "right", 8 + 16 + 32, 3 },
        .{ "\"left\"", "right", 255, 8 },
        .{ "\"semi\"", "right", 8 + 16 + 32, 3 },
        .{ "\"anti\"", "right", 1 + 2 + 64, 3 },
        .{ "\"anti\",\"not_exists\":true", "right", 1 + 2 + 4 + 64 + 128, 5 },
        .{ "\"inner\"", "none", 8 + 64, 2 },
        .{ "\"left\"", "none", 255, 8 },
        .{ "\"anti\"", "none", 0, 0 },
        .{ "\"anti\",\"not_exists\":true", "none", 255 - 8 - 64, 6 },
    }) |case| {
        const form = try std.fmt.allocPrint(a, "{{\"kind\":{s},\"fk\":\"k\",\"build\":{{\"path\":{{{s}}},\"key\":\"id\"}}}}", .{ case[0], case[1] });
        const join = try joinOf(&f, form);
        for ([_]usize{ 1, 2, 4 }) |workers| {
            errdefer std.debug.print("{s}, {d} workers\n", .{ form, workers });
            const shares = try sharesOf(&f, &join, workers, true) orelse return error.NotShared;
            try t.expectEqual(workers, shares.len);
            var sum: i64 = 0;
            var rows: i64 = 0;
            for (shares) |*share| {
                const got = try ask(&f, form, .{ .inputs = "left", .limits = .{ .scan_all = true }, .range = &share.range });
                const some = try std.json.parseFromSliceLeaky(struct { s: ?i64, n: i64 }, a, std.mem.trimEnd(u8, got, "\n"), .{});
                sum += some.s orelse 0;
                rows += some.n;
            }
            try t.expectEqual(case[2], sum);
            try t.expectEqual(case[3], rows);
        }
    }
}

fn sharesOf(f: *Files, join: *const query.FlagJoin, workers: usize, scan_all: bool) !?[]const query.key_ranges.Share {
    const a = f.arena.allocator();
    var q: query.Query = undefined;
    try q.initCut(t.allocator, .{
        .text = .{ .flags = .{ .inputs = &.{query.joined_inputs}, .aggregate = "sum(v) as s,count(*) as n", .join = join } },
        .split = query.joined_inputs,
        .program = "1",
    }, &.{try f.path("left")}, .{}, null, null);
    defer q.deinit();
    const files = try q.splitFiles(q.cut.?.split, .{ .join = join, .workers = workers, .must = true, .scan_all = scan_all });
    const shares = try a.dupe(query.key_ranges.Share, files.shares orelse return null);
    for (shares) |*share| share.files = try a.dupe([3]u32, share.files);
    return shares;
}
