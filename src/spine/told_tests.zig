//! `--trust-stats`: totals that the footers answer. They have to be those that reading everything gives, and what the
//! footers don't settle is read.
const std = @import("std");
const c = @import("contract.zig");
const query = @import("query.zig");
const parquet = @import("output/parquet.zig");
const schema = @import("../core/schema.zig");
const thrift = @import("../core/thrift.zig");
const metadata = @import("../core/parquet/metadata.zig");
const tools = @import("read/footer_tools.zig");
const t = std.testing;

const each = 1000;
const groups = 3;
const Field = struct { []const u8, c.Meaning };
/// By column: what its values are.
const fields = [_]Field{
    .{ "n", .int64 }, //                                       all different
    .{ "seven", .int64 }, //                                   7, and some NULL
    .{ "by_group", .int64 }, //                                one number in each row group
    .{ "unset", .int64 }, //                                 NULL
    .{ "half", .float64 }, //                                  1.5, and some NULL
    .{ "tenth", .float64 }, //                                 0.1
    .{ "zero", .float64 }, //                                  0.0 and -0.0
    .{ "x", .float32 }, //                                     different ones
    .{ "money", .{ .decimal = .{ .precision = 9, .scale = 2 } } }, //   12.34
    .{ "much", .{ .decimal = .{ .precision = 38, .scale = 0 } } }, // 3,000 of them have 39 digits, and fit in 128 bits
    .{ "day", .date },
    .{ "at", .{ .timestamp = .{ .unit = .micros } } },
    .{ "small", .uint32 },
    .{ "s", .text },
    .{ "yes", .boolean },
    .{ "nan", .float64 }, //                                   a NaN in the last row group
};
const id = struct {
    fn of(comptime name: []const u8) usize {
        return for (fields, 0..) |field, i| {
            if (std.mem.eql(u8, field[0], name)) break i;
        } else unreachable;
    }
}.of;

const File = struct {
    arena: std.heap.ArenaAllocator,
    tmp: @TypeOf(@import("../test_scratch.zig").tmpDir(.{})),
    bytes: []const u8,

    fn init(f: *File) !void {
        f.arena = .init(t.allocator);
        errdefer f.arena.deinit();
        const a = f.arena.allocator();
        f.tmp = @import("../test_scratch.zig").tmpDir(.{});
        errdefer f.tmp.cleanup();
        var own: [fields.len]c.Field = undefined;
        for (&own, fields) |*one, field| one.* = .{ .name = field[0], .meaning = field[1], .nullable = true };
        const made = try parquet.ParquetSink.init(a, &own, null);
        defer made.deinit();
        made.options = .{ .cuts = .{ .rows = each } };
        const sink = made.sink();
        for (0..groups) |group| {
            var columns: [fields.len]c.Column = undefined;
            for (&columns, fields, 0..) |*column, field, i| {
                const valid = try a.alloc(u64, (each + 63) / 64);
                @memset(valid, 0);
                for (0..each) |row| {
                    const some = i == id("seven") or i == id("half");
                    const there = i != id("unset") and (!some or row % 3 != 1);
                    valid[row / 64] |= @as(u64, @intFromBool(there)) << @intCast(row % 64);
                }
                column.* = .{ .valid = valid, .data = switch (field[1].lane()) {
                    .int => ints: {
                        const values = try a.alloc(i64, each);
                        for (values, 0..) |*v, row| v.* = switch (i) {
                            id("seven") => 7,
                            id("by_group") => @intCast(group + 1),
                            id("money") => 1234,
                            else => @intCast(group * each + row + 5),
                        };
                        break :ints .{ .int = values };
                    },
                    .wide => wides: {
                        const values = try a.alloc(i128, each);
                        @memset(values, 40_000_000_000_000_000_000_000_000_000_000_000);
                        break :wides .{ .wide = values };
                    },
                    .double => doubles: {
                        const values = try a.alloc(f64, each);
                        for (values, 0..) |*v, row| v.* = switch (i) {
                            id("half") => 1.5,
                            id("tenth") => 0.1,
                            id("zero") => if (row % 2 == 0) 0.0 else -0.0,
                            id("nan") => if (group * each + row == each * groups - 17)
                                std.math.nan(f64)
                            else
                                @floatFromInt(row % 9 + 1),
                            else => @as(f64, @floatFromInt(group * each + row)) + 0.25,
                        };
                        break :doubles .{ .double = values };
                    },
                    .bytes => texts: {
                        const values = try a.alloc(c.Text, each);
                        @memset(values, "same");
                        break :texts .{ .bytes = values };
                    },
                    .boolean => booleans: {
                        const values = try a.alloc(bool, each);
                        @memset(values, true);
                        break :booleans .{ .boolean = values };
                    },
                } };
            }
            try sink.write(sink.ctx, .{ .tile = .{ .len = each, .columns = &columns } });
        }
        try sink.commit(sink.ctx);
        f.bytes = try a.dupe(u8, made.committed);
        try f.put(f.bytes);
    }

    fn deinit(f: *File) void {
        f.tmp.cleanup();
        f.arena.deinit();
    }

    fn put(f: *File, bytes: []const u8) !void {
        try f.tmp.dir.writeFile(t.io, .{ .sub_path = "f.parquet", .data = bytes });
    }

    /// The same pages with other statistics of one column, in row group `group` or in all.
    fn say(f: *File, column: usize, group: ?usize, change: *const fn (*schema.Statistics) void) !void {
        const a = f.arena.allocator();
        var meta = try metadata.open(a, f.bytes);
        try t.expectEqual(groups, meta.row_groups.items.len);
        for (meta.row_groups.items, 0..) |*rg, n| if (group == null or group == n)
            change(&rg.columns.items[column].meta_data.?.statistics.?);
        try f.put(try tools.refooted(a, f.bytes, "", &meta));
    }

    const Got = struct {
        said: []const u8,
        /// Of the first grouping: how many calls are made.
        calls: usize,
        /// Columns that any source gives.
        columns: usize,
    };

    /// `f` in the query is the file.
    fn run(f: *File, form: []const u8, settings: @import("choose.zig").Settings) !Got {
        const a = f.arena.allocator();
        const path = try std.fmt.allocPrint(a, "'{s}'", .{try std.fs.path.join(a, &.{ f.tmp.path, "f.parquet" })});
        var q: query.Query = undefined;
        try q.init(t.allocator, try std.mem.replaceOwned(u8, a, form, "{f}", path), settings, null, null);
        defer q.deinit();
        var out: std.Io.Writer.Allocating = .init(a);
        var lines: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
        _ = try q.run(t.allocator, lines.sink());
        var got: Got = .{ .said = out.written(), .calls = 0, .columns = 0 };
        var first = true;
        for (q.bound.relations) |relation| switch (relation.does) {
            .group => |group| if (first) {
                got.calls = group.calls.len;
                first = false;
            },
            .source => |source| got.columns += source.columns.len,
            else => {},
        };
        return got;
    }

    /// The query gives what it does without any statistics, and makes this many calls and reads this many columns.
    fn expect(f: *File, form: []const u8, calls: usize, columns: usize) !void {
        errdefer std.debug.print("{s}\n", .{form});
        const all = try f.run(form, .{ .workers = 2, .all_workers = true, .scan_all = true });
        for ([_]usize{ 1, 3 }) |workers| {
            const got = try f.run(form, .{ .workers = workers, .all_workers = true, .trust_stats = true });
            try t.expectEqualStrings(all.said, got.said);
            try t.expectEqual(calls, got.calls);
            try t.expectEqual(columns, got.columns);
        }
        // Without the option nothing is taken from the footers, nor if everything is to be read.
        const usual = try f.run(form, .{ .workers = 2 });
        try t.expectEqualStrings(all.said, usual.said);
        const both = try f.run(form, .{ .workers = 2, .scan_all = true, .trust_stats = true });
        try t.expectEqualStrings(all.said, both.said);
        try t.expectEqual(all.calls, both.calls);
        try t.expectEqual(all.columns, both.columns);
    }
};

test "trusted footers: totals that they settle aren't worked out, and the others are" {
    var f: File = undefined;
    try f.init();
    defer f.deinit();
    // One call stays, count(*), if there is nothing else to do.
    try f.expect("SELECT min(n), max(n) FROM {f}", 1, 0);
    try f.expect("SELECT max(n) AS a, count(*) AS b, min(n) AS c FROM {f}", 1, 0);
    try f.expect("SELECT min(day), max(day), min(at), max(at), min(money), max(money) FROM {f}", 1, 0);
    try f.expect("SELECT min(x), max(x), min(half), max(half), min(much), max(much) FROM {f}", 1, 0);
    try f.expect("SELECT count(n), count(seven), count(unset), count(s), count(yes), count(half) FROM {f}", 1, 0);
    try f.expect("SELECT min(unset), max(unset), sum(unset), count(unset) FROM {f}", 1, 0);
    try f.expect("SELECT sum(seven), sum(money), sum(half) FROM {f}", 1, 0);
    // One number in each row group isn't one number.
    try f.expect("SELECT sum(by_group) FROM {f}", 1, 1);
    try f.expect("SELECT sum(by_group), max(by_group), sum(seven), sum(n), count(s) FROM {f}", 2, 2);
    // Adding these up rounds.
    try f.expect("SELECT sum(tenth), max(tenth) FROM {f}", 1, 1);
    // More than 38 digits is an error, and the same one.
    const much = "SELECT sum(much) FROM {f}";
    const usual = if (f.run(much, .{})) |_| return error.TestUnexpectedResult else |err| err;
    try t.expectError(usual, f.run(much, .{ .trust_stats = true }));
    // A footer has no word on which zero it is.
    try f.expect("SELECT min(zero) FROM {f}", 1, 1);
    try f.expect("SELECT max(zero), sum(zero), max(n) FROM {f}", 2, 1);
    // There is a NaN, which is the greatest.
    try f.expect("SELECT max(nan) FROM {f}", 1, 1);
    try f.expect("SELECT min(nan), count(nan) FROM {f}", 1, 0);
    // Not even asked.
    try f.expect("SELECT min(small), max(s), min(yes) FROM {f}", 3, 3);
    try f.expect("SELECT max(n + 1), max(n) FROM {f}", 1, 1);
    try f.expect("SELECT max(n) FILTER (WHERE n < 100), count(DISTINCT seven), avg(seven) FROM {f}", 3, 2);
    try f.expect("SELECT max(n) FROM {f} WHERE n < 2000", 1, 1);
    try f.expect("SELECT seven, max(n) FROM {f} GROUP BY seven ORDER BY 1", 1, 2);
    try f.expect("SELECT max(n) FROM (SELECT n FROM {f} LIMIT 10)", 1, 1);
}

test "trusted footers: whatever stands above the totals finds them in their places" {
    var f: File = undefined;
    try f.init();
    defer f.deinit();
    try f.expect("SELECT min(n) FROM {f} HAVING max(n) > 5", 1, 0);
    try f.expect("SELECT min(n) FROM {f} HAVING max(n) < 5 AND sum(n) > 0", 1, 1);
    try f.expect("SELECT max(n) - min(n) AS span, sum(n) FROM {f}", 1, 1);
    try f.expect("SELECT max(m) FROM (SELECT n AS m, s FROM {f})", 1, 0);
    try f.expect("SELECT count(*) FROM {f} WHERE n = (SELECT max(n) FROM {f})", 1, 1);
    try f.expect("SELECT max(n) FROM {f} UNION ALL SELECT min(n) FROM {f} ORDER BY 1", 1, 0);
    try f.expect("SELECT a.n FROM {f} a JOIN (SELECT max(n) AS m FROM {f}) b ON a.n = b.m", 1, 1);
}

fn forgetNulls(st: *schema.Statistics) void {
    st.null_count = null;
}
fn forgetNans(st: *schema.Statistics) void {
    st.nan_count = null;
}
fn cutShort(st: *schema.Statistics) void {
    st.is_max_value_exact = false;
}
fn allNull(st: *schema.Statistics) void {
    st.null_count = each;
}
/// All NULL, but there is a bound that nobody can read.
fn nullBesideOldBounds(st: *schema.Statistics) void {
    st.* = .{ .null_count = each, .min = st.min_value, .max = st.max_value };
}
fn nullBesideOneBound(st: *schema.Statistics) void {
    st.* = .{ .null_count = each, .min_value = st.min_value };
}
fn nullBesideNan(st: *schema.Statistics) void {
    st.* = .{ .null_count = each, .nan_count = 1 };
}
fn moreNansThanValues(st: *schema.Statistics) void {
    st.nan_count = each - st.null_count.? + 1;
}
fn fewerNansThanNone(st: *schema.Statistics) void {
    st.nan_count = -1;
}
fn onlyNans(st: *schema.Statistics) void {
    st.nan_count = each - st.null_count.?;
}
fn forgetBounds(st: *schema.Statistics) void {
    st.* = .{ .null_count = st.null_count };
}

test "trusted footers: one that leaves something open, or contradicts itself, answers nothing" {
    var f: File = undefined;
    try f.init();
    defer f.deinit();
    try f.say(id("seven"), 1, forgetNulls);
    try f.expect("SELECT count(seven) FROM {f}", 1, 1);
    try f.expect("SELECT sum(seven), max(seven) FROM {f}", 1, 1);
    try f.say(id("n"), 2, cutShort);
    try f.expect("SELECT max(n) FROM {f}", 1, 1);
    try f.expect("SELECT min(n) FROM {f}", 1, 0);
    try f.say(id("seven"), 0, cutShort);
    try f.expect("SELECT sum(seven) FROM {f}", 1, 1);
    try f.say(id("n"), 1, allNull);
    try f.expect("SELECT count(n), min(n), max(n), sum(n) FROM {f}", 4, 1);
    for ([_]*const fn (*schema.Statistics) void{ nullBesideOldBounds, nullBesideOneBound }) |change| {
        try f.say(id("n"), 0, change);
        try f.expect("SELECT count(n), min(n), sum(n) FROM {f}", 3, 1);
        try f.say(id("s"), 0, change);
        try f.expect("SELECT count(s) FROM {f}", 1, 1);
    }
    for ([_]*const fn (*schema.Statistics) void{
        nullBesideOneBound, nullBesideNan, moreNansThanValues, fewerNansThanNone,
    }) |change| {
        try f.say(id("half"), 0, change);
        try f.expect("SELECT count(half), sum(half), min(half), max(half) FROM {f}", 4, 1);
    }
    try f.say(id("half"), 0, onlyNans);
    try f.expect("SELECT count(half), min(half), max(half) FROM {f}", 2, 1);
    // An order that says nothing about whole numbers, so their bounds can't be read.
    {
        var meta = try metadata.open(f.arena.allocator(), f.bytes);
        meta.row_groups.items[0].columns.items[id("n")].meta_data.?.statistics.?.null_count = each;
        const orders = try f.arena.allocator().dupe(@TypeOf(meta.column_orders.?.items[0]), meta.column_orders.?.items);
        orders[id("n")] = 2;
        meta.column_orders = .fromOwnedSlice(orders);
        try f.put(try tools.refooted(f.arena.allocator(), f.bytes, "", &meta));
        try f.expect("SELECT count(n), min(n) FROM {f}", 2, 1);
    }
    try f.say(id("n"), 0, forgetBounds);
    try f.expect("SELECT min(n), max(n), count(n) FROM {f}", 2, 1);
    // No count of NaN: the least value is still known, and nothing else.
    try f.say(id("half"), null, forgetNans);
    try f.expect("SELECT max(half), sum(half), min(half), count(half) FROM {f}", 2, 1);
}

/// One byte more than the value has, at the end where the value itself still reads the same or as another one.
fn longLeast(st: *schema.Statistics) void {
    st.min_value = "\xf7\xff\xff\xff\xff\xff\xff\xff\x7f";
}
fn longGreatest(st: *schema.Statistics) void {
    st.max_value = "\xff\xff\xff\x7e\xff\xff\xff\x7e\x00";
}
/// The same for a column that takes 16 bytes, highest first.
fn longWide(st: *schema.Statistics) void {
    st.min_value = &(@as([16]u8, @splat(0)) ++ "\x01".*);
}

test "trusted footers: a bound of another size than a value isn't one, and nothing beside it is believed" {
    var f: File = undefined;
    try f.init();
    defer f.deinit();
    const schemas = (try metadata.open(f.arena.allocator(), f.bytes)).schema.items;
    try t.expectEqual(.FIXED_LEN_BYTE_ARRAY, schemas[1 + id("much")].type.?);
    try t.expectEqual(16, schemas[1 + id("much")].type_length.?);
    try t.expectEqual(.INT32, schemas[1 + id("money")].type.?);
    for ([_]*const fn (*schema.Statistics) void{ longLeast, longGreatest }) |change| {
        try f.say(id("n"), 0, change);
        try f.expect("SELECT min(n), max(n), count(n) FROM {f}", 3, 1);
        try f.say(id("money"), 0, change);
        try f.expect("SELECT min(money), max(money), sum(money), count(money) FROM {f}", 4, 1);
        try f.say(id("day"), 0, change);
        try f.expect("SELECT min(day), max(day) FROM {f}", 2, 1);
    }
    try f.say(id("much"), 0, longWide);
    try f.expect("SELECT min(much), max(much), count(much) FROM {f}", 3, 1);
}

/// Bounds with one byte more than a value has, whose first bytes say 1.
fn longOnes(st: *schema.Statistics) void {
    st.min_value = "\x01\x00\x00\x00\x00\x00\x00\x00\x00";
    st.max_value = st.min_value;
}
/// The same highest first.
fn longWideOnes(st: *schema.Statistics) void {
    st.min_value = "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x00";
    st.max_value = st.min_value;
}

test "footers: a bound longer than a value rules nothing out, in filters, joins and orders" {
    var f: File = undefined;
    try f.init();
    defer f.deinit();
    const Case = struct { []const u8, []const u8 };
    for ([_]Case{
        .{ "n", "SELECT count(*), sum(n) FROM {f} WHERE n = 50" },
        .{ "n", "SELECT count(*), sum(n) FROM {f} WHERE n > 900 AND n <= 1003" },
        .{ "n", "SELECT count(*), sum(n) FROM {f} WHERE n IN (7, 70, 700, 2700)" },
        .{ "n", "SELECT count(*) FROM {f} a JOIN {f} b ON a.n = b.n" },
        .{ "n", "SELECT count(*) FROM {f} WHERE n IN (SELECT n FROM {f} WHERE n < 400)" },
        .{ "n", "SELECT n FROM {f} ORDER BY n DESC LIMIT 3" },
        .{ "n", "SELECT n FROM {f} WHERE n > 20 ORDER BY n LIMIT 3" },
        .{ "n", "SELECT count(DISTINCT n), min(n), max(n) FROM {f}" },
        .{ "by_group", "SELECT by_group, count(*) FROM {f} GROUP BY by_group ORDER BY by_group" },
        .{ "money", "SELECT count(*) FROM {f} WHERE money = 12.34" },
        .{ "money", "SELECT count(*) FROM {f} WHERE money > 1" },
        .{ "much", "SELECT count(*) FROM {f} WHERE much > 5" },
        .{ "much", "SELECT count(*) FROM {f} WHERE much = 40000000000000000000000000000000000" },
        .{ "day", "SELECT count(*), max(day) FROM {f} WHERE day > DATE '1970-02-01'" },
        .{ "at", "SELECT count(*), max(at) FROM {f} WHERE at > TIMESTAMP '1970-01-01 00:00:00.002'" },
        .{ "small", "SELECT count(*), sum(small) FROM {f} WHERE small = 50" },
        .{ "half", "SELECT count(*), sum(half) FROM {f} WHERE half = 1.5" },
        .{ "x", "SELECT count(*), sum(x) FROM {f} WHERE x >= 100" },
        .{ "yes", "SELECT count(*) FROM {f} WHERE yes" },
    }) |case| {
        errdefer std.debug.print("{s}: {s}\n", .{ case[0], case[1] });
        const column = for (fields, 0..) |field, i| {
            if (std.mem.eql(u8, field[0], case[0])) break i;
        } else unreachable;
        const change: *const fn (*schema.Statistics) void = if (column == id("much")) longWideOnes else longOnes;
        try f.put(f.bytes);
        const right = try f.run(case[1], .{ .workers = 2, .scan_all = true });
        for ([_]?usize{ null, 0, 2 }) |group| {
            try f.say(column, group, change);
            for ([_]bool{ false, true }) |trusted| for ([_]usize{ 1, 3 }) |workers| {
                const got = try f.run(case[1], .{ .workers = workers, .all_workers = true, .trust_stats = trusted });
                try t.expectEqualStrings(right.said, got.said);
            };
        }
    }
}

test "page indexes: a bound longer than a value rules no page out" {
    var f: File = undefined;
    try f.init();
    defer f.deinit();
    const a = f.arena.allocator();
    for ([_]struct { []const u8, []const u8, []const u8, []const u8 }{
        .{ "n", "SELECT count(*), sum(n), sum(x) FROM {f} WHERE n = 50", "\x01\x00\x00\x00\x00\x00\x00\x00", "\x00" },
        .{ "n", "SELECT count(*) FROM {f} a JOIN {f} b ON a.n = b.n WHERE b.n > 20", "\x01\x00\x00\x00\x00\x00\x00\x00", "\x00" },
        .{ "day", "SELECT count(*), max(day) FROM {f} WHERE day > DATE '1970-02-01'", "\x01\x00\x00\x00", "\x00" },
        .{ "money", "SELECT count(*), sum(n) FROM {f} WHERE money > 1", "\x01\x00\x00\x00", "\x00" },
        .{ "much", "SELECT count(*), sum(n) FROM {f} WHERE much > 5", "\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01", "\x00" },
        .{ "x", "SELECT count(*), sum(x) FROM {f} WHERE x < 0.5", "\x00\x00\x80\x3f", "\x00" },
    }) |case| {
        errdefer std.debug.print("{s}: {s}\n", .{ case[0], case[1] });
        const column = for (fields, 0..) |field, i| {
            if (std.mem.eql(u8, field[0], case[0])) break i;
        } else unreachable;
        try f.put(f.bytes);
        const right = try f.run(case[1], .{ .workers = 2, .scan_all = true });
        for ([_][]const u8{ "", case[3] }) |more_bytes| {
            var meta = try metadata.open(a, f.bytes);
            const end = f.bytes.len - 8 - std.mem.readInt(u32, f.bytes[f.bytes.len - 8 ..][0..4], .little);
            var more: thrift.Writer = .init(a);
            for (meta.row_groups.items) |*rg| {
                const chunk = &rg.columns.items[column];
                var reader: thrift.Reader = .init(f.bytes[@intCast(chunk.column_index_offset.?)..]);
                var index = try schema.ColumnIndex.read(a, &reader);
                const false_one = try std.mem.concat(a, u8, &.{ case[2], more_bytes });
                for (index.min_values.items, index.max_values.items) |*min, *max| {
                    min.* = false_one;
                    max.* = false_one;
                }
                const from = more.bytes().len;
                try index.write(&more);
                chunk.column_index_offset = @intCast(end + from);
                chunk.column_index_length = @intCast(more.bytes().len - from);
                // The page index alone has to decide.
                chunk.meta_data.?.statistics = null;
            }
            try f.put(try tools.refooted(a, f.bytes, more.bytes(), &meta));
            for ([_]usize{ 1, 3 }) |workers| {
                const got = try f.run(case[1], .{ .workers = workers, .all_workers = true });
                // False ones as long as a value are believed, so this file's index is what decides.
                try t.expectEqual(more_bytes.len > 0, std.mem.eql(u8, right.said, got.said));
            }
        }
    }
}

test "trusted footers: a missing count of NaN is none when rows are ruled out" {
    var f: File = undefined;
    try f.init();
    defer f.deinit();
    try f.say(id("nan"), null, forgetNans);
    const sql = "SELECT count(*) AS n FROM {f} WHERE nan > 100";
    try t.expectEqualStrings("{\"n\":1}\n", (try f.run(sql, .{})).said);
    try t.expectEqualStrings("{\"n\":1}\n", (try f.run(sql, .{ .trust_stats = true, .scan_all = true })).said);
    // This is what whoever trusts them takes the risk of.
    try t.expectEqualStrings("{\"n\":0}\n", (try f.run(sql, .{ .trust_stats = true })).said);
    // The count is there, and says that there is one.
    try f.put(f.bytes);
    try t.expectEqualStrings("{\"n\":1}\n", (try f.run(sql, .{ .trust_stats = true })).said);
}

test "trusted footers: false ones are believed, but not if everything is to be read" {
    var f: File = undefined;
    try f.init();
    defer f.deinit();
    try f.say(id("n"), 0, struct {
        fn change(st: *schema.Statistics) void {
            st.min_value = &comptime std.mem.toBytes(std.mem.nativeToLittle(i64, -9));
        }
    }.change);
    const sql = "SELECT min(n) AS n FROM {f}";
    try t.expectEqualStrings("{\"n\":-9}\n", (try f.run(sql, .{ .trust_stats = true })).said);
    try t.expectEqualStrings("{\"n\":5}\n", (try f.run(sql, .{})).said);
    try t.expectEqualStrings("{\"n\":5}\n", (try f.run(sql, .{ .trust_stats = true, .scan_all = true })).said);
}

test "trusted footers: several files answer together, or not at all" {
    var f: File = undefined;
    try f.init();
    defer f.deinit();
    const a = f.arena.allocator();
    // `b` goes on where `a` ends, has another number throughout, and another scale of the DECIMAL.
    for ([_][]const u8{ "a", "b" }, 0..) |name, file| {
        const money: c.Meaning = .{ .decimal = .{ .precision = 9, .scale = if (file == 0) 2 else 1 } };
        const own = [_]c.Field{
            .{ .name = "n", .meaning = .int64, .nullable = true },
            .{ .name = "same", .meaning = .int64, .nullable = true },
            .{ .name = "other", .meaning = .int64, .nullable = true },
            .{ .name = "money", .meaning = money, .nullable = true },
        };
        const made = try parquet.ParquetSink.init(a, &own, null);
        defer made.deinit();
        const sink = made.sink();
        const valid = [_]u64{0b0111};
        const n: i64 = @intCast(file);
        const values = [_][4]i64{ .{ n * 9 - 4, n, 100 + n, 0 }, @splat(7), @splat(7 + n), @splat(120 + n) };
        var columns: [own.len]c.Column = undefined;
        for (&columns, &values) |*column, *some| column.* = .{ .valid = &valid, .data = .{ .int = some } };
        try sink.write(sink.ctx, .{ .tile = .{ .len = 4, .columns = &columns } });
        try sink.commit(sink.ctx);
        const to = try std.fmt.allocPrint(a, "two-{s}.parquet", .{name});
        try f.tmp.dir.writeFile(t.io, .{ .sub_path = to, .data = made.committed });
    }
    const both = try std.fmt.allocPrint(a, "'{s}'", .{try std.fs.path.join(a, &.{ f.tmp.path, "two-*.parquet" })});
    for ([_]struct { []const u8, usize, usize }{
        .{ "SELECT min(n), max(n), count(n), sum(same) FROM {two}", 1, 0 },
        .{ "SELECT sum(other), max(other) FROM {two}", 1, 1 },
        // A value may have no place in the type that both are read as, so each is looked at.
        .{ "SELECT max(money), count(money) FROM {two}", 2, 1 },
    }) |case| try f.expect(try std.mem.replaceOwned(u8, a, case[0], "{two}", both), case[1], case[2]);
}

test "trusted footers: a file that can't have NULLs and counts some answers nothing" {
    var f: File = undefined;
    try f.init();
    defer f.deinit();
    const a = f.arena.allocator();
    // One of two files says that each row has a value, by its schema alone.
    for ([_]bool{ false, true }) |nullable| {
        const own = [_]c.Field{.{ .name = "n", .meaning = .int64, .nullable = nullable }};
        const made = try parquet.ParquetSink.init(a, &own, null);
        defer made.deinit();
        const sink = made.sink();
        const values = [_]i64{ 5, 6, 7, 8 };
        const column: c.Column = .{ .data = .{ .int = &values }, .valid = if (nullable) &.{0b0111} else &.{} };
        try sink.write(sink.ctx, .{ .tile = .{ .len = 4, .columns = &.{column} } });
        try sink.commit(sink.ctx);
        for ([_]?i64{ null, 0, 4, 1, -1 }) |claimed| {
            var meta = try metadata.open(a, made.committed);
            const st = &meta.row_groups.items[0].columns.items[0].meta_data.?.statistics.?;
            const contradicts = !nullable and claimed != null and claimed != 0;
            if (!nullable) st.null_count = claimed;
            if (contradicts) st.min_value = &comptime std.mem.toBytes(std.mem.nativeToLittle(i64, -9));
            const name = if (nullable) "may.parquet" else "must.parquet";
            const file = try tools.refooted(a, made.committed, "", &meta);
            try f.tmp.dir.writeFile(t.io, .{ .sub_path = name, .data = file });
            if (nullable) break;
            const path = try std.fs.path.join(a, &.{ f.tmp.path, name });
            const sql = try std.fmt.allocPrint(a, "SELECT min(n), max(n), count(n) FROM '{s}'", .{path});
            try f.expect(sql, if (contradicts) 3 else 1, if (contradicts) 1 else 0);
        }
    }
    const both = try std.fs.path.join(a, &.{ f.tmp.path, "m*.parquet" });
    const sql = try std.fmt.allocPrint(a, "SELECT min(n), max(n), count(n), sum(n) FROM '{s}'", .{both});
    // The last claim is still there.
    try f.expect(sql, 4, 1);
    var meta = try metadata.open(a, try f.tmp.dir.readFileAlloc(t.io, "must.parquet", a, .unlimited));
    const st = &meta.row_groups.items[0].columns.items[0].meta_data.?.statistics.?;
    st.* = .{ .min_value = &comptime std.mem.toBytes(std.mem.nativeToLittle(i64, 5)), .max_value = st.max_value };
    const bytes = try f.tmp.dir.readFileAlloc(t.io, "must.parquet", a, .unlimited);
    try f.tmp.dir.writeFile(t.io, .{ .sub_path = "must.parquet", .data = try tools.refooted(a, bytes, "", &meta) });
    try f.expect(sql, 1, 1);
}
