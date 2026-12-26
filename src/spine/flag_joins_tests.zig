//! The joins of a request in JSON (`syntax.Join`), as flags with other tables beside the inputs.
const std = @import("std");
const c = @import("contract.zig");
const query = @import("query.zig");
const Settings = @import("choose.zig").Settings;
const syntax_json = @import("../core/expr/syntax_json.zig");
const Diag = @import("../core/diag.zig").Diag;
const Files = @import("enough_tests.zig").Files;
const t = std.testing;

const whole: c.Meaning = .{ .int = .{} };
const tables = [_][]const u8{ "facts", "names", "twice", "pairs", "places", "many" };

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
    aggregate: []const u8 = "sum(v) as s,count(*) as n",
    by: ?[]const u8 = null,
    filter: ?[]const u8 = null,
    limits: Settings,
    diag: ?*Diag = null,
};

/// `form` is the join, in which each `{name}` is a file.
fn ask(f: *Files, form: []const u8, asked: Asked) ![]const u8 {
    const a = f.arena.allocator();
    var text = form;
    for (tables) |name| {
        const path = try std.json.Stringify.valueAlloc(a, try f.path(name), .{});
        text = try std.mem.replaceOwned(u8, a, text, try std.fmt.allocPrint(a, "{{{s}}}", .{name}), path);
    }
    const join = try syntax_json.join(a, try std.json.parseFromSliceLeaky(std.json.Value, a, text, .{}));
    var q: query.Query = undefined;
    try q.initSource(t.allocator, .{ .flags = .{
        .inputs = &.{try f.path("facts")},
        .aggregate = asked.aggregate,
        .group_by = asked.by,
        .filter = asked.filter,
        .join = &join,
    } }, null, asked.limits, null, asked.diag);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    return out.written();
}

test "spine: a join in JSON means what SQL would say" {
    var f: Files = .empty();
    defer f.deinit();
    try write(&f);

    const names = "\"build\":{\"path\":{names},\"key\":\"id\"";
    const twice = "\"build\":{\"path\":{twice},\"key\":\"id\"";
    const pairs = "\"fk\":\"k\",\"fk_more\":[\"g\"],\"build\":{\"path\":{pairs},\"key\":\"a\",\"key_more\":[\"b\"]";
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

        // Keys of two columns.
        .{ "{\"kind\":\"inner\"," ++ pairs ++ ",\"columns\":[\"w\"]}}", "w > 100", null, "{\"s\":14,\"n\":3}\n" },
        .{ "{\"kind\":\"anti\",\"not_exists\":true," ++ pairs ++ "}}", null, null, "{\"s\":48,\"n\":2}\n" },
        .{ "{\"kind\":\"anti\"," ++ pairs ++ "}}", null, null, error.JoinNotInComposite },

        // A name means the inputs' column, unless the join gives it to a table's.
        .{ "{\"kind\":\"inner\",\"fk\":\"k\"," ++ names ++ ",\"columns\":[\"k\"],\"columns_as\":[\"other\"]}}", "k < 3 and other > 10", "other", "{\"other\":20,\"s\":6,\"n\":2}\n" },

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

test "spine: a joined table that is too large is refused while it is read, within the memory" {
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
