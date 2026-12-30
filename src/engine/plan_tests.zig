//! SQL in, meaning and plan out, as `--explain` prints them. The tables are made up: nothing is opened or read.

const std = @import("std");
const c = @import("contract.zig");
const lp = @import("liteparser_c");
const Diag = @import("../core/diag.zig").Diag;
const bind = @import("meaning/bind.zig");
const joins = @import("meaning/joins.zig");
const Programs = @import("meaning/programs.zig").Programs;
const Place = @import("meaning/programs.zig").Place;
const choose = @import("choose.zig");
const Explain = @import("explain.zig").Explain;
const expr_parser = @import("../core/expr/parser.zig");
const filter_parser = @import("../core/filter/parser.zig");
const t = std.testing;

const columns: c.Schema = &.{
    .{ .name = "a", .meaning = .{ .int = .{} }, .nullable = true },
    .{ .name = "b", .meaning = .text, .nullable = true },
    .{ .name = "d", .meaning = .{ .float = .f64 }, .nullable = true },
    .{ .name = "f", .meaning = .boolean, .nullable = true },
};
const dim: c.Schema = &.{
    .{ .name = "k", .meaning = .{ .int = .{} } },
    .{ .name = "name", .meaning = .text },
    .{ .name = "rate", .meaning = .{ .float = .f64 }, .nullable = true },
};
const tables = [_]c.Source{
    .{ .name = "t", .schema = columns, .versions = &.{"1"}, .replayable = true },
    .{ .name = "dim", .schema = dim, .versions = &.{"1"}, .replayable = true },
    .{ .name = "many", .schema = columns, .versions = &.{"1"}, .replayable = true, .facts = .{ .rows = 1 << 30 } },
    .{ .name = "far", .schema = columns, .versions = &.{"1"}, .replayable = true, .remote = true },
    .{ .name = "unpinned", .schema = columns, .replayable = true },
    .{ .name = "once", .schema = columns },
    .{ .name = "few", .schema = columns, .versions = &.{"1"}, .replayable = true, .facts = .{
        .segments = 100,
        .about = known(&.{ .{}, .{ .distinct_upper = 40 }, .{}, .{} }),
    } },
    .{ .name = "small", .schema = dim, .versions = &.{"1"}, .replayable = true, .facts = sized(1000, 4, 9000) },
    .{ .name = "large", .schema = dim, .versions = &.{"1"}, .replayable = true, .facts = sized(1 << 20, 40, 9 << 20) },
    .{ .name = "one", .schema = dim, .versions = &.{"1"}, .replayable = true, .facts = sized(1 << 20, 1, 9 << 20) },
    .{ .name = "three", .schema = dim, .versions = &.{"1"}, .replayable = true, .facts = .{ .segments = 3 } },
    .{ .name = "sizes", .schema = dim, .versions = &.{"1"}, .replayable = true, .facts = .{
        .unpacked = sized(1, 1, 9 << 20).unpacked,
    } },
    // A million rows. The footers say how much room each column takes, and how much of that its dictionaries.
    .{ .name = "visits", .versions = &.{"1"}, .replayable = true, .schema = &.{
        .{ .name = "region", .meaning = .int32 },
        .{ .name = "device", .meaning = .text },
        .{ .name = "place", .meaning = .int32 },
        .{ .name = "person", .meaning = .int64 },
        .{ .name = "visit", .meaning = .int64 },
        .{ .name = "address", .meaning = .int32 },
        .{ .name = "page", .meaning = .text },
        .{ .name = "plain", .meaning = .int32 },
    }, .facts = .{
        .rows = 1_000_000,
        .segments = 10,
        .unpacked = &.{ 900_000, 200_000, 2_500_000, 3_100_000, 8_600_000, 2_000_001, 3_000_000, 4_000_000 },
        .dictionaries = &.{ 60_000, 4000, 1_200_000, 1_500_000, 2_400_000, 800_000, 1_000_000, null },
    } },
    // Three of four rows have no `v`. A row group has 1,500 different values of `few`, and 30,000 of `many`.
    .{ .name = "sparse", .versions = &.{"1"}, .replayable = true, .schema = &.{
        .{ .name = "few", .meaning = .int64 },
        .{ .name = "many", .meaning = .int64 },
        .{ .name = "v", .meaning = .int64, .nullable = true },
    }, .facts = .{
        .rows = 1_000_000,
        .segments = 10,
        .unpacked = &.{ 900_000, 2_500_000, 8_600_000 },
        .dictionaries = &.{ 60_000, 1_200_000, 2_400_000 },
        .about = known(&.{ .{}, .{}, .{ .nulls = 750_000 } }),
    } },
    // Half a byte of dictionary for each row, and one byte more.
    .{ .name = "coded", .versions = &.{"1"}, .replayable = true, .schema = &.{
        .{ .name = "name", .meaning = .text },
        .{ .name = "other", .meaning = .text },
    }, .facts = .{ .rows = 1000, .dictionaries = &.{ 500, 501 } } },
    .{ .name = "coded_far", .versions = &.{"1"}, .replayable = true, .remote = true, .schema = &.{
        .{ .name = "name", .meaning = .text },
        .{ .name = "other", .meaning = .text },
    }, .facts = .{ .rows = 1000, .dictionaries = &.{ 500, 501 } } },
    .{ .name = "odd", .versions = &.{"1"}, .replayable = true, .schema = &.{
        .{ .name = "id", .meaning = .{ .int = .{} } },
        .{ .name = "price", .meaning = .text },
        .{ .name = "tags.list.element", .meaning = .text, .nullable = true },
        .{ .name = "after", .meaning = .text },
        .{ .name = "st.a", .meaning = .text, .nullable = true },
    }, .unsupported = &.{
        .{ .column = .of(1), .type = "DECIMAL(9, 2)" },
        .{ .column = .of(2), .type = "LIST" },
        .{ .column = .of(4), .type = "STRUCT" },
    } },
};

/// TPC-H at scale factor 1, as far as three of its queries read it. The last number is how many values the footers
/// leave room for: a key's range, or the rows of its table if there are fewer.
const tpch = [_]c.Source{
    keyed("lineitem", 6_001_215, &.{
        .{ "l_orderkey", .int64, 6_000_000 },
        .{ "l_partkey", .int64, 200_000 },
        .{ "l_suppkey", .int64, 10_000 },
        .{ "l_quantity", money, null },
        .{ "l_extendedprice", money, null },
        .{ "l_discount", money, null },
    }),
    keyed("orders", 1_500_000, &.{
        .{ "o_orderkey", .int64, 1_500_000 },
        .{ "o_custkey", .int64, 149_999 },
        .{ "o_orderdate", .date, 2406 },
    }),
    keyed("partsupp", 800_000, &.{
        .{ "ps_partkey", .int64, 200_000 },
        .{ "ps_suppkey", .int64, 10_000 },
        .{ "ps_supplycost", money, null },
    }),
    keyed("part", 200_000, &.{ .{ "p_partkey", .int64, 200_000 }, .{ "p_name", .text, null }, .{ "p_type", .text, null } }),
    keyed("customer", 150_000, &.{ .{ "c_custkey", .int64, 150_000 }, .{ "c_nationkey", .int32, 25 } }),
    keyed("supplier", 10_000, &.{ .{ "s_suppkey", .int64, 10_000 }, .{ "s_nationkey", .int32, 25 } }),
    keyed("nation", 25, &.{ .{ "n_nationkey", .int32, 25 }, .{ "n_name", .text, null }, .{ "n_regionkey", .int32, 5 } }),
    keyed("region", 5, &.{ .{ "r_regionkey", .int32, 5 }, .{ "r_name", .text, null } }),
};

/// Every row belongs to one of a few tenants, by name and by a number that can be any. Each row group says how many it
/// has. Of `region` and `tier`, which have few values too, only the room they take is known, and of `slug` nothing.
const tenants = [_]c.Source{
    ofTenant("lines", 1_500_000, "order_id", 300_000, "amount", 100),
    ofTenant("bought", 300_000, "id", 300_000, "buyer_id", 60_000),
    ofTenant("buyers", 60_000, "id", 60_000, "kind", 7),
    ofTenant("calls", 100_000, "order_id", 70_000, "seconds", 100),
};

fn ofTenant(comptime name: []const u8, comptime rows: u64, comptime key: []const u8, comptime keys: u64, comptime other: []const u8, comptime others: u64) c.Source {
    const own = struct {
        const facts: []const c.ColumnFacts = &.{
            // One row has no key.
            .{ .distinct_upper = keys - 1, .nulls = 1, .bounds = .{ .lo = 0, .hi = keys - 2 }, .room = rows },
            .{ .distinct_upper = others, .bounds = .{ .lo = 0, .hi = others - 1 } },
            .{ .distinct_upper = rows, .room = 100 },
            .{ .distinct_upper = rows, .bounds = .{ .lo = 0, .hi = std.math.maxInt(i64) }, .room = 40 },
            .{ .distinct_upper = rows, .room = rows / 6 },
            .{ .distinct_upper = rows, .bounds = .{ .lo = 0, .hi = std.math.maxInt(i64) }, .room = rows / 12 },
            .{ .distinct_upper = rows - 1, .nulls = 1 },
            .{ .distinct_upper = rows, .room = rows * 5 },
        };
    };
    return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = &.{
        .{ .name = key, .meaning = .int64 },
        .{ .name = other, .meaning = .int64 },
        .{ .name = "tenant", .meaning = .text },
        .{ .name = "wide", .meaning = .int64 },
        .{ .name = "region", .meaning = .text },
        .{ .name = "tier", .meaning = .int64 },
        .{ .name = "slug", .meaning = .text },
        .{ .name = "code", .meaning = .text },
    }, .facts = .{ .rows = rows, .segments = 1, .about = known(own.facts) } };
}

const money: c.Meaning = .{ .decimal = .{ .precision = 15, .scale = 2 } };

fn keyed(
    comptime name: []const u8,
    comptime rows: u64,
    comptime list: []const struct { []const u8, c.Meaning, ?u64 },
) c.Source {
    comptime var schema: [list.len]c.Field = undefined;
    comptime var facts: [list.len]c.ColumnFacts = undefined;
    inline for (list, &schema, &facts) |one, *field, *fact| {
        field.* = .{ .name = one[0], .meaning = one[1] };
        fact.* = .{ .distinct_upper = one[2], .bounds = if (one[2]) |n| .{ .lo = 0, .hi = n - 1 } else null };
    }
    const fields = schema;
    const columns_ = facts;
    return .{
        .name = name,
        .schema = &fields,
        .versions = &.{"1"},
        .replayable = true,
        .facts = .{
            .rows = rows,
            .segments = rows / 122_880 + 1,
            .unpacked = &@as([list.len]?u64, @splat(rows * 8)),
            .about = known(&columns_),
        },
    };
}

/// Footers that say this of the values of each column.
fn known(columns_: []const c.ColumnFacts) c.Facts.About {
    const Of = struct {
        fn column(ctx: *anyopaque, id: c.ColumnId) error{OutOfMemory}!c.ColumnFacts {
            const all: [*]const c.ColumnFacts = @ptrCast(@alignCast(ctx));
            return all[id.index()];
        }
    };
    return .{ .ctx = @constCast(columns_.ptr), .column = Of.column };
}

/// Footers of files with three columns that take `unpacked` bytes each.
fn sized(comptime rows: u64, comptime segments: u64, comptime unpacked: u64) c.Facts {
    const each: [3]?u64 = @splat(unpacked);
    return .{ .rows = rows, .segments = segments, .unpacked = &each };
}

fn describe(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
    for (tables ++ tpch ++ tenants) |table| if (std.mem.eql(u8, table.name, name)) return table;
    return error.NoFiles;
}

fn explained(arena: std.mem.Allocator, parse: *lp.arena_t, sql: []const u8, settings: choose.Settings) ![]const u8 {
    var programs: Programs = .{ .arena = arena, .parse = parse };
    const written = try bind.bind(arena, &programs, .{ .describe = describe }, sql, .{});
    const bound = try joins.ordered(arena, &programs, written);
    var out: std.Io.Writer.Allocating = .init(arena);
    const explain: Explain = .{ .out = &out.writer, .programs = &programs };
    try explain.meaning(bound);
    try explain.planned(try choose.choose(arena, &bound, &programs, settings));
    return out.written();
}

fn expect(sql: []const u8, settings: choose.Settings, want: []const u8) !void {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    try t.expectEqualStrings(want, try explained(arena.allocator(), parse, sql, settings));
}

/// The joins of a query in the order they are made in, one to a line.
fn expectJoins(sql: []const u8, want: []const u8) !void {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    var found: std.ArrayList(u8) = .empty;
    var lines = std.mem.splitScalar(u8, try explained(arena.allocator(), parse, sql, .{}), '\n');
    while (lines.next()) |line| {
        if (std.mem.startsWith(u8, line, "attempt")) break;
        if (std.mem.indexOf(u8, line, " join on ") == null) continue;
        const at = std.mem.indexOf(u8, line, "-> ").? + 3;
        try found.print(arena.allocator(), "{s}\n", .{line[at..]});
    }
    try t.expectEqualStrings(want, found.items);
}

test "plan: a table waits for its own key if the one it can be joined by now has few values" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Joined to the lines by their tenant, each line would meet a twentieth of all buyers.
    const all = "tenant, wide, region, tier, slug, code";
    for ([_][]const u8{
        "buyers",
        "(SELECT * FROM buyers WHERE kind = 3)",
        "(SELECT * FROM buyers WHERE kind IN (SELECT amount FROM lines))",
        "(SELECT * FROM buyers AS x WHERE EXISTS (SELECT 1 FROM bought WHERE buyer_id = x.id))",
        "(SELECT DISTINCT id, " ++ all ++ " FROM buyers)",
        "(SELECT id, " ++ all ++ ", max(kind) AS most FROM buyers GROUP BY id, " ++ all ++ ")",
        "(SELECT *, row_number() OVER (PARTITION BY id ORDER BY kind) AS n FROM buyers)",
        "(SELECT * FROM buyers WHERE kind < 3 UNION ALL SELECT * FROM buyers WHERE kind >= 3)",
        "(SELECT id, lower(tenant) AS tenant, wide + 0 AS wide, region, tier, slug, code FROM buyers)",
        "(SELECT x.* FROM buyers AS x JOIN bought AS y ON y.buyer_id = x.id)",
    }, 0..) |buyers, n| for ([_][]const []const u8{
        &.{"tenant"}, &.{"wide"}, &.{ "tenant", "wide" }, &.{"slug"}, &.{"region"}, &.{ "region", "tier" },
    }, 0..) |keys, k| for ([_][]const u8{
        "bought",
        "(SELECT * FROM bought WHERE id IN (SELECT order_id FROM lines WHERE amount = 1))",
        "(SELECT * FROM bought WHERE id < 9 UNION ALL SELECT * FROM bought WHERE id >= 9)",
    }, 0..) |bought, m| for ([_][2][]const u8{
        // By the texts of `code` as well, which may all be different.
        .{ "o.id = l.order_id", "c.id = o.buyer_id" },
        .{ "o.code = l.code", "c.code = o.code" },
    }, 0..) |ids, by| for ([_]bool{ false, true }) |both| {
        // Where the files say as little of the one as of the other, the smaller one is first.
        if (k == 3 and (by == 1 or m > 0) or k > 3 and (n > 1 or m == 2)) continue;
        var few: [2][]const u8 = .{ "", "" };
        for (&few, "oc") |*on, table| for (keys) |key| {
            on.* = try std.fmt.allocPrint(a, "{s} AND {c}.{s} = l.{s}", .{ on.*, table, key, key });
        };
        const sql = try std.fmt.allocPrint(a, "SELECT sum(l.amount) AS s FROM lines AS l JOIN {s} AS o ON {s}{s} JOIN {s} AS c ON {s}{s}", .{
            bought, ids[0], if (both) few[0] else "", buyers, ids[1], few[1],
        });
        errdefer std.debug.print("{s}\n", .{sql});
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        const plan = try explained(a, parse, sql, .{});
        var n_joins: usize = 0;
        var lines = std.mem.splitScalar(u8, plan, '\n');
        while (lines.next()) |line| if (std.mem.indexOf(u8, line, "inner join on ")) |at| {
            n_joins += 1;
            const has_own = for ([_][]const u8{ "id = ", "code = " }) |own| {
                if (std.mem.indexOf(u8, line[at..], own) != null) break true;
            } else false;
            try t.expect(has_own);
        };
        try t.expect(n_joins >= 2);
    };
}

test "plan: more rows than a key can have values don't pass for one row each" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    // Three calls for two orders, and any number for a code: the smaller table is first.
    const plan = try explained(a, parse, "SELECT count(*) AS n FROM lines AS l JOIN calls AS v ON v.order_id = l.order_id JOIN buyers AS c ON c.code = l.code", .{});
    const code = std.mem.indexOf(u8, plan, "inner join on code = code") orelse return error.TestExpectedEqual;
    try t.expect(code < std.mem.indexOf(u8, plan, "inner join on order_id = order_id").?);
}

/// What a query means, before how it will run.
fn expectMeaning(sql: []const u8, want: []const u8) !void {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const all = try explained(arena.allocator(), parse, sql, .{});
    try t.expectEqualStrings(want, all[0..std.mem.indexOf(u8, all, "attempt").?]);
}

/// The steps with windows, one to a line.
fn expectWindows(sql: []const u8, want: []const u8) !void {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    var found: std.ArrayList(u8) = .empty;
    var lines = std.mem.splitScalar(u8, try explained(arena.allocator(), parse, sql, .{}), '\n');
    while (lines.next()) |line| {
        if (std.mem.startsWith(u8, line, "attempt")) break;
        const at = std.mem.indexOf(u8, line, "-> ") orelse continue;
        if (std.mem.indexOf(u8, line, " over") == null or std.mem.startsWith(u8, line[at + 3 ..], "select ")) continue;
        try found.print(arena.allocator(), "{s}\n", .{line[at + 3 ..]});
    }
    try t.expectEqualStrings(want, found.items);
}

/// What is said about a query that is refused with `want`.
fn refusal(sql: []const u8, want: anyerror) !Diag {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    var diag: Diag = .{};
    var programs: Programs = .{ .arena = arena.allocator(), .parse = parse, .diag = &diag };
    try t.expectError(want, bind.bind(arena.allocator(), &programs, .{ .describe = describe }, sql, .{}));
    return diag;
}

test "plan: a join holds of its other side what is read later, and a key as the side that is read has it" {
    const Side = std.meta.Tag(c.ProbePlan.From);
    const none: ?usize = null;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_]struct { []const u8, []const []const u8, []const ?usize, []const Side }{
        // Nothing of a row is read, only how many there are. One CAST changes values and the other doesn't, but both are
        // worked out.
        .{
            "SELECT count(*) AS n FROM far JOIN t ON far.d = t.d AND far.a = CAST(t.d AS BIGINT) AND far.d = CAST(t.d AS DOUBLE)",
            &.{},
            &.{ none, none, none },
            &.{},
        },
        // 0.0 is as good a key as -0.0, but it isn't the same.
        .{
            "SELECT t.d FROM far JOIN t ON far.d = t.d AND far.a = CAST(t.d AS BIGINT) AND far.d = CAST(t.d AS DOUBLE)",
            &.{"d"},
            &.{ 0, none, none },
            &.{.held},
        },
        .{ "SELECT dim.k, dim.name FROM t JOIN dim ON t.a = dim.k", &.{"name"}, &.{none}, &.{ .this, .held } },
        // Without a match there is no k, whatever a says.
        .{ "SELECT dim.k, dim.name FROM t LEFT JOIN dim ON t.a = dim.k", &.{ "k", "name" }, &.{0}, &.{ .held, .held } },
        // What only the rest of the condition reads is held for that and goes no further.
        .{ "SELECT t.a FROM t LEFT JOIN dim ON t.a = dim.k AND t.d < dim.rate", &.{"rate"}, &.{none}, &.{.this} },
        .{ "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM dim WHERE k = t.a AND rate < t.d)", &.{"rate"}, &.{none}, &.{.this} },
    }) |case| {
        const sql, const holds, const key_slots, const out = case;
        errdefer std.debug.print("{s}\n", .{sql});
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const written = try bind.bind(arena.allocator(), &programs, .{ .describe = describe }, sql, .{});
        const bound = try joins.ordered(arena.allocator(), &programs, written);
        const plan = try choose.choose(arena.allocator(), &bound, &programs, .{});
        for (plan.attempts) |attempt| {
            if (attempt.on_pairs) break; // there an equality that is no key reads its columns
            const probe = for (attempt.steps) |step| {
                if (step.op == .probe) break step.op.probe;
            } else return error.NoProbe;
            const build = attempt.steps[probe.held().index()];
            try t.expectEqual(holds.len, build.op.build.holds.len);
            for (holds, build.op.build.holds) |name, slot| try t.expectEqualStrings(name, build.schema[slot].name);
            try t.expectEqualSlices(?usize, key_slots, build.op.build.key_slots);
            try t.expectEqual(out.len, probe.out.len);
            for (out, probe.out) |side, from| try t.expectEqual(side, std.meta.activeTag(from));
        }
    }
}

test "plan: every comparison with a constant is a cut, on any type" {
    try expect(
        "SELECT a FROM t WHERE a >= 5 AND a < 9 AND b IN ('x', 'c', 'x') AND d > 0.5 AND f AND d IS NOT NULL",
        .{},
        \\0: t (a, b, d, f)
        \\1: 0 -> where a >= 5 AND a < 9 AND b IN ('x', 'c', 'x') AND d > 0.5 AND f AND d IS NOT NULL select a
        \\2: 1 -> select a
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, b, d, f), a >= 5, a < 9, d > 0.5, f = true, d is not null, b one of 2 values; the filter asks no more than this
        \\    [1] where a >= 5 AND a < 9 AND b IN ('x', 'c', 'x') AND d > 0.5 AND f AND d IS NOT NULL select a
        \\    [2] select a
        \\    =>    [3] in input order
        \\
        ,
    );
}

test "plan: a cut says less than the filter where it must, and then the filter stays" {
    // `<>` and an OR over two columns say nothing exact. The reader still knows what can't match.
    try expect(
        "SELECT a FROM t WHERE b <> 'x' AND (a = 1 OR a = 2 OR a = 1) AND b IS NULL AND (a = 1 OR d = 2.0)",
        .{},
        \\0: t (a, b, d)
        \\1: 0 -> where b != 'x' AND (a = 1 OR a = 2 OR a = 1) AND b IS NULL AND (a = 1 OR d = 2.0) select a
        \\2: 1 -> select a
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, b, d), a one of 2 values, b is null, b is not null, any of 2 branches
        \\    [1] where b != 'x' AND (a = 1 OR a = 2 OR a = 1) AND b IS NULL AND (a = 1 OR d = 2.0) select a
        \\    [2] select a
        \\    =>    [3] in input order
        \\
        ,
    );
}

test "plan: a condition that no row can pass says so, and IS NULL is not one" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    // Both are cuts without a single value. Only one of them keeps the rows without one.
    for ([_][2][]const u8{
        .{ "a > NULL", "from [0] t (a), no row can pass; the filter asks no more than this" },
        .{ "a IN (NULL)", "from [0] t (a), no row can pass; the filter asks no more than this" },
        .{ "a = 5 AND b = NULL", "from [0] t (a, b), no row can pass; the filter asks no more than this" },
        .{ "a IS NULL", "from [0] t (a), a is null; the filter asks no more than this" },
    }) |case| {
        const sql = try std.fmt.allocPrint(arena.allocator(), "SELECT a FROM t WHERE {s}", .{case[0]});
        errdefer std.debug.print("{s}\n", .{sql});
        var lines = std.mem.splitScalar(u8, try explained(arena.allocator(), parse, sql, .{}), '\n');
        const read = while (lines.next()) |line| {
            const from = std.mem.trimStart(u8, line, " ");
            if (std.mem.startsWith(u8, from, "from [0]")) break from;
        } else return error.NoRead;
        try t.expectEqualStrings(case[1], read);
    }
}

test "plan: a condition from outside is no cut if a step that comes before it can fail" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    for ([_][2][]const u8{
        .{ "SELECT a FROM (SELECT a FROM t WHERE 1 // (a - 4) < 9) s WHERE a = 999999", "from [0] t (a)\n" },
        .{ "SELECT a FROM (SELECT DISTINCT a FROM t WHERE 1 // (a - 4) < 9) s WHERE a = 999999", "from [0] t (a)\n" },
        .{ "SELECT a FROM (SELECT a, count(*) OVER (PARTITION BY a) AS n FROM t WHERE 1 // (a - 4) < 9) s WHERE a = 999999", "from [0] t (a)\n" },
        .{ "SELECT a FROM (SELECT a FROM t WHERE 1 // (a - 4) < 9 ORDER BY a) s WHERE a = 999999", "from [0] t (a)\n" },
        .{ "SELECT a FROM (SELECT a FROM t WHERE 1 // (a - 4) < 9 UNION ALL SELECT a FROM t) s WHERE a = 999999", "from [0] t (a)\nfrom [4] t (a), a = 999999; the filter asks no more than this\n" },
        // With only values to work out it goes below them, and conditions of one WHERE are asked together.
        .{ "SELECT a FROM (SELECT a, 1 // (a - 4) AS z FROM t) s WHERE a = 999999", "from [0] t (a), a = 999999; the filter asks no more than this\n" },
        .{ "SELECT a FROM t WHERE 1 // (a - 4) < 9 AND a = 999999", "from [0] t (a), a = 999999\n" },
    }) |case| {
        var reads: std.ArrayList(u8) = .empty;
        var lines = std.mem.splitScalar(u8, try explained(a, parse, case[0], .{}), '\n');
        // Those of the table, not of what an earlier phase holds.
        while (lines.next()) |line| if (std.mem.indexOf(u8, line, "] t (") != null) try reads.print(a, "{s}\n", .{line[4..]});
        try t.expectEqualStrings(case[1], reads.items);
    }
}

test "plan: where values are to be encoded anew, only what can't be is copied" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const admit = @import("meaning/admit.zig");
    const Files = struct {
        const id: c.Field = .{ .name = "id", .meaning = c.Meaning.int64 };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            var source: c.Source = .{ .name = "", .schema = &.{ id, .{ .name = "s", .meaning = .text } }, .versions = &.{"1"}, .replayable = true, .copies_all = true };
            if (std.mem.eql(u8, name, "old")) source.schema = &.{ id, .{ .name = "at", .meaning = .int96 } };
            if (std.mem.eql(u8, name, "half")) source.schema = &.{ id, .{ .name = "f", .meaning = c.Meaning.float16 } };
            if (std.mem.eql(u8, name, "lists")) source.unsupported = &.{.{ .column = .of(1), .type = "LIST", .reason = .copy_only }};
            source.name = name;
            return source;
        }
    };
    for ([_]struct { []const u8, bool }{ .{ "plain", false }, .{ "old", true }, .{ "half", true }, .{ "lists", true } }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        for ([_]bool{ false, true }) |encodes| {
            var programs: Programs = .{ .arena = a, .parse = parse, .diag = null };
            const sql = try std.fmt.allocPrint(a, "SELECT * FROM {s}", .{case[0]});
            const bound = try a.create(c.Bound);
            bound.* = try bind.bindNode(a, &programs, .{ .describe = Files.desc }, try admit.parseOne(a, parse, sql, .{}), null, true);
            const plan = try choose.choose(a, bound, &programs, .{ .copies = true, .encodes = encodes });
            for (plan.attempts) |attempt| for (attempt.steps) |step| if (step.op == .read)
                try t.expectEqual(case[1] or !encodes, step.op.read.mode == .raw);
        }
    }
}

test "bind: types that don't go together are named, the innermost first" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const Files = struct {
        const schema: c.Schema = &.{
            .{ .name = "i", .meaning = c.Meaning.int32 },
            .{ .name = "s", .meaning = .text },
            .{ .name = "b", .meaning = .{ .binary = .{} } },
            .{ .name = "u", .meaning = .uuid },
            .{ .name = "d", .meaning = .date },
            .{ .name = "tm", .meaning = .{ .time = .{ .unit = .micros, .utc = false } } },
            .{ .name = "ts", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } } },
            .{ .name = "t96", .meaning = .int96 },
            .{ .name = "js", .meaning = .json },
            .{ .name = "nil", .meaning = .null_only, .nullable = true },
            .{ .name = "ms", .meaning = .{ .timestamp = .{ .unit = .millis, .utc = false } } },
            .{ .name = "ns", .meaning = .{ .timestamp = .{ .unit = .nanos, .utc = true } } },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
            return .{ .name = "f", .schema = schema, .versions = &.{"1"}, .replayable = true };
        }
    };
    var diag: Diag = .{};
    var programs: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
    for ([_][3][]const u8{
        .{ "d + d", "DATE + DATE", "a DATE takes only" },
        .{ "1 + (2 * (d + d))", "DATE + DATE", "a DATE takes only" },
        .{ "tm - tm", "TIME - TIME", "a TIME takes no arithmetic" },
        .{ "d - ts", "DATE - TIMESTAMP", "DuckDB gives an INTERVAL" },
        .{ "s + 1", "VARCHAR + INTEGER", "" },
        .{ "i || 'x'", "INTEGER || 'x'", "|| joins text" },
        .{ "-tm", "-TIME", "a TIME takes no arithmetic" },
        .{ "-s", "-VARCHAR", "" },
        .{ "+d", "+DATE", "a DATE takes only" },
        .{ "+(+'a')", "+'a'", "" },
        .{ "CAST(s AS DATE)", "CAST(VARCHAR AS DATE)", "only a DATE" },
        .{ "TRY_CAST(d AS BIGINT)", "TRY_CAST(DATE AS BIGINT)", "" },
        .{ "CAST(b AS INTEGER)", "CAST(BLOB AS INTEGER)", "the file doesn't mark these bytes as text" },
        .{ "TRY_CAST(b AS DOUBLE)", "TRY_CAST(BLOB AS DOUBLE)", "the file doesn't mark these bytes as text" },
        .{ "CASE WHEN b = 10 THEN 1 END", "CAST(BLOB AS BIGINT)", "the file doesn't mark these bytes as text" },
        .{ "TRY_CAST(s AS DECIMAL(10, 2))", "TRY_CAST(VARCHAR AS DECIMAL)", "" },
        .{ "CAST('abc' AS DATE)", "CAST('abc' AS DATE)", "the text is not a valid date" },
        .{ "upper(lower(i))", "lower(INTEGER)", "" },
        .{ "upper(u)", "upper(UUID)", "does not take UUID" },
        .{ "coalesce(u, s)", "coalesce(UUID, VARCHAR)", "UUID does not mix" },
        .{ "date_diff('day', '2024-01-01', d)", "date_diff('day', '2024-01-01', DATE)", "a constant time is typed" },
        .{ "last_day('2024-01-01')", "last_day('2024-01-01')", "a constant time is typed" },
        .{ "CASE WHEN i > 1 THEN u ELSE s END", "CASE mixes UUID with another type", "use CAST" },
        .{ "CASE WHEN i > 1 THEN NULL WHEN i > 0 THEN d ELSE tm END", "CASE branches have different temporal types", "" },
        .{ "CASE WHEN i > 1 THEN t96 ELSE i END", "CASE mixes INT96 and INTEGER", "" },
        .{ "CASE WHEN i > 1 THEN d + d ELSE d END", "DATE + DATE", "a DATE takes only" },
        .{ "sum(d + d)", "DATE + DATE", "a DATE takes only" },
    }) |case| for ([_][2][]const u8{ .{ "SELECT ", " AS v FROM f" }, .{ "SELECT i FROM f WHERE (", ") IS NULL" } }, 0..) |around, i| {
        if (i == 1 and std.mem.startsWith(u8, case[0], "sum(")) continue;
        errdefer std.debug.print("{s}\n", .{case[0]});
        diag = .{};
        const sql = try std.mem.concat(a, u8, &.{ around[0], case[0], around[1] });
        try t.expectError(error.TypeMismatch, bind.bind(a, &programs, .{ .describe = Files.desc }, sql, .{}));
        try t.expect(diag.detail == .type_mismatch);
        try t.expectEqualStrings(case[1], diag.detail.type_mismatch.what.get());
        const hint = diag.detail.type_mismatch.hint;
        try t.expect(if (case[2].len == 0) hint.len == 0 else std.mem.startsWith(u8, hint, case[2]));
    };
    for ([_][]const u8{ "i + INTERVAL 1 DAY", "INTERVAL 1 DAY", "-(INTERVAL 1 DAY)" }) |expr| {
        errdefer std.debug.print("{s}\n", .{expr});
        diag = .{};
        const sql = try std.fmt.allocPrint(a, "SELECT {s} AS v FROM f", .{expr});
        try t.expectError(error.IntervalNotSupported, bind.bind(a, &programs, .{ .describe = Files.desc }, sql, .{}));
        try t.expect(std.mem.startsWith(u8, diag.detail.refused.get(), "INTERVAL is supported only"));
    }
    const join = "SELECT x.i FROM f x JOIN f y ON ";
    for ([_][3][]const u8{
        .{ "x.s = y.js", "cast the JSON key to VARCHAR", "x.s = CAST(y.js AS VARCHAR)" },
        .{ "x.js = y.b", "cast the JSON key to VARCHAR", "CAST(x.js AS VARCHAR) = y.b" },
        .{ "x.nil = y.i", "an equality join cannot match a NULL key", "" },
        .{ "x.d = y.ns", "to compare calendar dates, cast both sides to DATE", "CAST(x.d AS DATE) = CAST(y.ns AS DATE)" },
        .{ "x.ns = y.ms", "to compare calendar dates, cast both sides to DATE", "CAST(x.ns AS DATE) = CAST(y.ms AS DATE)" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        diag = .{};
        const sql = try std.mem.concat(a, u8, &.{ join, case[0] });
        try t.expectError(error.JoinKeyTypeMismatch, bind.bind(a, &programs, .{ .describe = Files.desc }, sql, .{}));
        try t.expect(diag.detail == .type_mismatch);
        try t.expectEqualStrings(case[1], diag.detail.type_mismatch.hint);
        if (case[2].len > 0) _ = try bind.bind(a, &programs, .{ .describe = Files.desc }, try std.mem.concat(a, u8, &.{ join, case[2] }), .{});
    }
}

test "plan: row groups are copied undecoded only if the cuts are the whole filter" {
    try expect(
        "SELECT * FROM t WHERE a = 5 AND b > 'k'",
        .{ .copies = true },
        \\0: t (a, b, d, f)
        \\1: 0 -> where a = 5 AND b > 'k'
        \\2: 1 -> select a, b, d, f
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, b, d, f) as raw, a = 5, b > 'k'; the filter asks no more than this
        \\    [1] where a = 5 AND b > 'k'
        \\    [2] select a, b, d, f
        \\    =>    [3] in input order
        \\
        ,
    );
    // If nothing may be left out unread, the read isn't told of the filter, and a copy would have every row.
    try expect(
        "SELECT * FROM t WHERE a = 5",
        .{ .copies = true, .scan_all = true },
        \\0: t (a, b, d, f)
        \\1: 0 -> where a = 5
        \\2: 1 -> select a, b, d, f
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, b, d, f)
        \\    [1] where a = 5
        \\    [2] select a, b, d, f
        \\    =>    [3] in input order
        \\
        ,
    );
    try expect(
        "SELECT * FROM t WHERE a <> 5",
        .{ .copies = true },
        \\0: t (a, b, d, f)
        \\1: 0 -> where a != 5
        \\2: 1 -> select a, b, d, f
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, b, d, f), a is not null
        \\    [1] where a != 5
        \\    [2] select a, b, d, f
        \\    =>    [3] in input order
        \\
        ,
    );
    // Of some columns only if they were asked for as such, in the order that the file has them in.
    try expect(
        "SELECT a, d AS e FROM t",
        .{ .copies = true },
        \\0: t (a, d)
        \\1: 0 -> select a, d
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, d)
        \\    [1] select a, d
        \\    =>    [2] in input order
        \\
        ,
    );
    try expect(
        "SELECT a, d AS e FROM t",
        .{ .copies = true, .some_columns = true },
        \\0: t (a, d)
        \\1: 0 -> select a, d
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, d) as raw
        \\    [1] select a, d
        \\    =>    [2] in input order
        \\
        ,
    );
    try expect(
        "SELECT d, a FROM t",
        .{ .copies = true, .some_columns = true },
        \\0: t (a, d)
        \\1: 0 -> select d, a
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, d)
        \\    [1] select d, a
        \\    =>    [2] in input order
        \\
        ,
    );
    try expect(
        "SELECT * FROM t LIMIT 3",
        .{ .copies = true },
        \\0: t (a, b, d, f)
        \\1: 0 -> select a, b, d, f
        \\2: 1 -> in input order, limit 3
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, b, d, f)
        \\    [1] select a, b, d, f
        \\    =>    [2] in input order, limit 3
        \\
        ,
    );
}

test "plan: unfiltered same-codec raw copy stays on one worker" {
    const Local = struct {
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            const facts = sized(1 << 20, 40, 9 << 20);
            if (std.mem.eql(u8, name, "copy_local"))
                return .{ .name = name, .schema = dim, .versions = &.{"1"}, .replayable = true, .copies_all = true, .facts = facts };
            if (std.mem.eql(u8, name, "copy_remote"))
                return .{ .name = name, .schema = dim, .versions = &.{"1"}, .replayable = true, .copies_all = true, .remote = true, .facts = facts };
            if (std.mem.eql(u8, name, "no_copy"))
                return .{ .name = name, .schema = dim, .versions = &.{"1"}, .replayable = true, .copies_all = false, .facts = facts };
            return error.NoFiles;
        }
        fn workersFor(sql: []const u8, settings: choose.Settings) !usize {
            var arena: std.heap.ArenaAllocator = .init(t.allocator);
            defer arena.deinit();
            const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
            defer lp.arena_destroy(parse);
            var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
            const written = try bind.bind(arena.allocator(), &programs, .{ .describe = desc }, sql, .{});
            const bound = try joins.ordered(arena.allocator(), &programs, written);
            const plan = try choose.choose(arena.allocator(), &bound, &programs, settings);
            return plan.attempts[0].phases[0].workers;
        }
    };
    const base: choose.Settings = .{ .workers = 8, .copies = true, .recompresses = false };
    try t.expectEqual(@as(usize, 1), try Local.workersFor("SELECT * FROM copy_local", base));
    try t.expectEqual(@as(usize, 1), try Local.workersFor("SELECT k, rate AS r FROM copy_local", .{
        .workers = 8,
        .copies = true,
        .recompresses = false,
        .some_columns = true,
    }));
    try t.expect((try Local.workersFor("SELECT * FROM copy_local", .{ .workers = 8, .copies = true, .recompresses = true })) > 1);
    try t.expect((try Local.workersFor("SELECT * FROM copy_local", .{ .workers = 8, .copies = true, .recompresses = false, .encodes = true })) > 1);
    try t.expect((try Local.workersFor("SELECT * FROM copy_local WHERE k = 5", base)) > 1);
    try t.expect((try Local.workersFor("SELECT * FROM no_copy", base)) > 1);
    try t.expectEqual(@as(usize, 1), try Local.workersFor("SELECT * FROM copy_remote", base));
}

test "plan: a join hands its keys to the read of the other side, and one worker is the way out" {
    try expect(
        "SELECT name, sum(a) AS s FROM t JOIN dim ON t.a = dim.k WHERE rate > 1.0 AND d < 3.0 GROUP BY name",
        .{ .workers = 3, .memory = 1 << 20 },
        \\0: t (a, d)
        \\1: dim (k, name, rate)
        \\2: 1 -> where rate > 1.0 select k, name
        \\3: 0 -> where d < 3.0 select a
        \\4: 3, 2 -> inner join on a = k
        \\5: 4 -> group by name: sum(a)
        \\6: 5 -> select name, sum(a)
        \\attempt 0: 3 workers, 1 MiB in all, then attempt 1 if memory runs out
        \\  phase 0
        \\    from [0] dim (k, name, rate), rate > 1; the filter asks no more than this
        \\    [1] where rate > 1.0 select k, name
        \\    =>    [2] table of k with name
        \\  phase 1
        \\    from [3] t (a, d) as codes, d < 3, a only as found in [2]; the filter asks no more than this; may ask for the keys of [5] itself
        \\    [4] where d < 3.0 select a
        \\    [5] inner join with [2] on a
        \\    =>    [6] group by name: sum(a), coded loop
        \\  phase 2, 1 worker or more, as what it reads is worth
        \\    from [6] what it holds
        \\    [7] select name, sum(a)
        \\    =>    [8] in input order
        \\attempt 1: as attempt 0 with the smallest sizes, 1 worker, 1 MiB in all
        \\
        ,
    );
}

test "plan: a left join keeps rows without a match, so the read gets only what the WHERE says" {
    try expect(
        "SELECT a, name FROM far LEFT JOIN dim ON far.a = dim.k AND rate > 1.0 WHERE b = 'x'",
        .{},
        \\0: far (a, b)
        \\1: dim (k, name, rate)
        \\2: 1 -> where rate > 1.0 select k, name
        \\3: 0 -> where b = 'x' select a
        \\4: 3, 2 -> left join on a = k
        \\5: 4 -> select a, name
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] dim (k, name, rate), rate > 1; the filter asks no more than this
        \\    [1] where rate > 1.0 select k, name
        \\    =>    [2] table of k with name
        \\  phase 1
        \\    from [3] far (a, b), b = 'x'; the filter asks no more than this
        \\    [4] where b = 'x' select a
        \\    [5] left join with [2] on a
        \\    [6] select a, name
        \\    =>    [7] in input order
        \\
        ,
    );
}

test "plan: of the tables that inner joins connect the largest is read, and then the smallest connected ones are held" {
    // As written, all pairs of x and y would be made before the first row of f is read.
    try expect(
        "SELECT x.name, f.rate FROM small AS x JOIN small AS y ON x.rate < y.rate JOIN large AS f ON x.k = f.k AND y.name = f.name",
        .{},
        \\0: small (k, name, rate)
        \\1: small (name, rate)
        \\2: large (k, name, rate)
        \\3: 2, 0 -> inner join on k = k
        \\4: 3, 1 -> inner join on name = name
        \\5: 4 -> where rate < rate
        \\6: 5 -> select name, rate
        \\7: 6 -> select name, rate
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] small (name, rate)
        \\    =>    [1] table of name with rate
        \\  phase 1
        \\    from [2] small (k, name, rate)
        \\    =>    [3] table of k with name, rate
        \\  phase 2
        \\    from [4] large (k, name, rate), k only as found in [3], name only as found in [1]
        \\    [5] inner join with [3] on k
        \\    [6] inner join with [1] on name
        \\    [7] where rate < rate
        \\    [8] select name, rate
        \\    [9] select name, rate
        \\    joins, if some have several rows for each key: with [1], [3]
        \\    =>    [10] in input order
        \\
        ,
    );
    // A grouping has no more rows than what it reads. So the file is at least as large, and it is read.
    try expect(
        "SELECT s.n, large.k FROM (SELECT k, count(*) AS n FROM large GROUP BY k) AS s JOIN large ON s.k = large.k",
        .{},
        \\0: large (k)
        \\1: 0 -> group by k: count(*)
        \\2: 1 -> select k, count(*)
        \\3: large (k)
        \\4: 3, 2 -> inner join on k = k
        \\5: 4 -> select n, k
        \\6: 5 -> select n, k
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] large (k) as codes
        \\    =>    [1] group by k: count(*), coded loop, in any order
        \\  phase 1
        \\    from [1] what it holds
        \\    [2] select k, count(*)
        \\    =>    [3] table of k with n
        \\  phase 2
        \\    from [4] large (k), k only as found in [3]
        \\    [5] inner join with [3] on k
        \\    [6] select n, k
        \\    [7] select n, k
        \\    =>    [8] in input order
        \\
        ,
    );
    // Beside a smaller file it may turn out to be the larger one, and all stays as it is written.
    try expect(
        "SELECT s.n, small.k FROM (SELECT k, count(*) AS n FROM large GROUP BY k) AS s JOIN small ON s.k = small.k",
        .{},
        \\0: large (k)
        \\1: 0 -> group by k: count(*)
        \\2: 1 -> select k, count(*)
        \\3: small (k)
        \\4: 2, 3 -> inner join on k = k
        \\5: 4 -> select n, k
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] small (k)
        \\    =>    [1] table of k
        \\  phase 1
        \\    from [2] large (k) as codes
        \\    =>    [3] group by k: count(*), coded loop
        \\  phase 2
        \\    from [3] what it holds
        \\    [4] select k, count(*)
        \\    [5] inner join with [1] on k
        \\    [6] select n, k
        \\    =>    [7] in input order
        \\
        ,
    );
    // Without the rows of every table none is known to be the largest.
    try expect(
        "SELECT small.k FROM small JOIN dim ON small.k = dim.k JOIN large ON small.k = large.k",
        .{},
        \\0: small (k)
        \\1: dim (k)
        \\2: large (k)
        \\3: 0, 2 -> inner join on k = k
        \\4: 3, 1 -> inner join on k = k
        \\5: 4 -> select k
        \\6: 5 -> select k
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] dim (k)
        \\    =>    [1] table of k
        \\  phase 1
        \\    from [2] large (k)
        \\    =>    [3] table of k
        \\  phase 2
        \\    from [4] small (k), k only as found in [3], k only as found in [1]
        \\    [5] inner join with [3] on k
        \\    [6] inner join with [1] on k
        \\    [7] select k
        \\    [8] select k
        \\    joins, if some have several rows for each key: with [1], [3]
        \\    =>    [9] in input order
        \\
        ,
    );
}

test "plan: a table that would multiply the rows waits until something else connects it" {
    // TPC-H 5. Customers are fewer than orders, and the nation of a supplier connects them. But 6000 come from each.
    try expectJoins(
        \\SELECT n_name, sum(l_extendedprice * (1 - l_discount)) AS revenue
        \\FROM customer, orders, lineitem, supplier, nation, region
        \\WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND l_suppkey = s_suppkey
        \\  AND c_nationkey = s_nationkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey
        \\  AND r_name = 'ASIA' AND o_orderdate >= '1994-01-01' AND o_orderdate < '1995-01-01'
        \\GROUP BY n_name ORDER BY revenue DESC
    ,
        \\inner join on l_suppkey = s_suppkey
        \\inner join on s_nationkey = n_nationkey
        \\inner join on n_regionkey = r_regionkey
        \\inner join on l_orderkey = o_orderkey
        \\inner join on o_custkey = c_custkey and s_nationkey = c_nationkey
        \\
    );
    // TPC-H 8. One of the two nations is the supplier's, the other the customer's.
    try expectJoins(
        \\SELECT o_year, sum(CASE WHEN nation = 'BRAZIL' THEN volume ELSE 0 END) / sum(volume) AS mkt_share
        \\FROM (
        \\  SELECT extract(year FROM o_orderdate) AS o_year, l_extendedprice * (1 - l_discount) AS volume,
        \\    n2.n_name AS nation
        \\  FROM part, supplier, lineitem, orders, customer, nation AS n1, nation AS n2, region
        \\  WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey AND l_orderkey = o_orderkey
        \\    AND o_custkey = c_custkey AND c_nationkey = n1.n_nationkey AND n1.n_regionkey = r_regionkey
        \\    AND r_name = 'AMERICA' AND s_nationkey = n2.n_nationkey
        \\    AND o_orderdate BETWEEN '1995-01-01' AND '1996-12-31' AND p_type = 'ECONOMY ANODIZED STEEL'
        \\) AS all_nations
        \\GROUP BY o_year ORDER BY o_year
    ,
        \\inner join on l_suppkey = s_suppkey
        \\inner join on s_nationkey = n_nationkey
        \\inner join on l_partkey = p_partkey
        \\inner join on l_orderkey = o_orderkey
        \\inner join on o_custkey = c_custkey
        \\inner join on c_nationkey = n_nationkey
        \\inner join on n_regionkey = r_regionkey
        \\
    );
    // TPC-H 9. A part has four suppliers and a supplier eighty parts, and both together have one row.
    try expectJoins(
        \\SELECT nation, o_year, sum(amount) AS sum_profit
        \\FROM (
        \\  SELECT n_name AS nation, extract(year FROM o_orderdate) AS o_year,
        \\    l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
        \\  FROM part, supplier, lineitem, partsupp, orders, nation
        \\  WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey AND ps_partkey = l_partkey AND p_partkey = l_partkey
        \\    AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey AND p_name LIKE '%green%'
        \\) AS profit
        \\GROUP BY nation, o_year ORDER BY nation, o_year DESC
    ,
        \\inner join on l_suppkey = s_suppkey
        \\inner join on s_nationkey = n_nationkey
        \\inner join on l_partkey = p_partkey
        \\inner join on l_suppkey = ps_suppkey and l_partkey = ps_partkey
        \\inner join on l_orderkey = o_orderkey
        \\
    );
}

test "plan: NOT IN and EXISTS are joins, and only EXISTS can narrow the read" {
    try expect(
        "SELECT a FROM t WHERE a NOT IN (SELECT k FROM dim) AND EXISTS (SELECT 1 FROM dim WHERE name = t.b)",
        .{},
        \\0: t (a, b)
        \\1: dim (k)
        \\2: 1 -> select k
        \\3: 0, 2 -> not_in join on a = k
        \\4: dim (name)
        \\5: 3, 4 -> semi join on b = name
        \\6: 5 -> select a
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] dim (name)
        \\    =>    [1] which name there are
        \\  phase 1
        \\    from [2] dim (k)
        \\    [3] select k
        \\    =>    [4] which k there are
        \\  phase 2
        \\    from [5] t (a, b), b only as found in [1]; may ask for the keys of [6] itself; may ask for the keys of [7] itself
        \\    [6] not_in join with [4] on a
        \\    [7] semi join with [1] on b
        \\    [8] select a
        \\    =>    [9] in input order
        \\
        ,
    );
}

test "plan: a join holds the other side's rows only if it reads them or has to compare every part of a key" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_]struct { []const u8, std.meta.Tag(c.ProbePlan.Does) }{
        .{ "SELECT a FROM t WHERE a IN (SELECT k FROM dim)", .keep },
        .{ "SELECT a FROM t WHERE a NOT IN (SELECT k FROM dim)", .keep },
        .{ "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM dim WHERE k = t.a AND name = t.b)", .keep },
        .{ "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM dim WHERE k = t.a AND rate < t.d)", .keep_if },
        .{ "SELECT a FROM t JOIN dim ON a = k", .pair },
        .{ "SELECT a FROM t LEFT JOIN dim ON a = k", .pair },
    }) |case| {
        const sql, const want = case;
        errdefer std.debug.print("{s}\n", .{sql});
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const written = try bind.bind(arena.allocator(), &programs, .{ .describe = describe }, sql, .{});
        const bound = try joins.ordered(arena.allocator(), &programs, written);
        const plan = try choose.choose(arena.allocator(), &bound, &programs, .{});
        const steps = plan.attempts[0].steps;
        const probe = for (steps) |step| {
            if (step.op == .probe) break step;
        } else return error.NoProbe;
        try t.expectEqual(want, std.meta.activeTag(probe.op.probe.does));
        const held = steps[probe.op.probe.held().index()];
        try t.expectEqual(want == .keep, held.op == .keys);
        try t.expect(std.mem.indexOfScalar(c.StepId, probe.inputs, probe.op.probe.held()) != null);
    }
}

test "plan: keys get their bits while they are read only if the footers say they lie close together" {
    const Case = struct { rows: u64, bounds: ?c.KeysPlan.Span, meaning: c.Meaning = .int64, key: []const u8 = "k", scan_all: bool = false, want: ?c.KeysPlan.Span = null };
    const least = std.math.minInt(i64);
    const span = struct {
        fn of(lo: i64, hi: i64) c.KeysPlan.Span {
            return .{ .lo = lo, .hi = hi };
        }
    }.of;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_]Case{
        .{ .rows = 10, .bounds = span(-5, 90), .want = .{ .lo = -5, .hi = 90 } },
        // A bit for each value takes 1 MiB, and one more value than that.
        .{ .rows = 10, .bounds = span(least, least + (8 << 20)), .want = .{ .lo = least, .hi = least + (8 << 20) } },
        .{ .rows = 10, .bounds = span(0, (8 << 20) + 8) },
        // Or a byte for each row of the file.
        .{ .rows = 4 << 20, .bounds = span(0, 32 << 20), .want = .{ .lo = 0, .hi = 32 << 20 } },
        .{ .rows = 4 << 20, .bounds = span(0, (32 << 20) + 8) },
        .{ .rows = 10, .bounds = span(least, std.math.maxInt(i64)) },
        .{ .rows = 10, .bounds = null },
        .{ .rows = 10, .bounds = null, .meaning = .float64 },
        // What is worked out can lie anywhere, and with --scan-all no footer is believed.
        .{ .rows = 10, .bounds = span(1, 2), .key = "k + 1" },
        .{ .rows = 10, .bounds = span(1, 2), .scan_all = true },
    }, 0..) |case, i| {
        errdefer std.debug.print("case {d}\n", .{i});
        const facts: [1]c.ColumnFacts = .{.{ .bounds = case.bounds }};
        const field: c.Schema = &.{.{ .name = "k", .meaning = case.meaning }};
        const sources: []const c.Source = &.{
            .{ .name = "big", .schema = field },
            .{ .name = "list", .schema = field, .facts = .{ .rows = case.rows, .about = known(&facts) } },
        };
        const column = struct {
            fn of(id: usize) c.Bound.Relation {
                return .{ .inputs = &.{}, .schema = &.{}, .does = .{ .source = .{ .id = .of(id), .columns = &.{.of(0)} } } };
            }
        }.of;
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const key = try programs.column(field, 0);
        const right = if (std.mem.eql(u8, case.key, "k")) key else try programs.coerce(key, .float64);
        var relations = [_]c.Bound.Relation{ column(0), column(1), undefined };
        for (relations[0..2]) |*relation| relation.schema = field;
        relations[2] = .{ .inputs = &.{ .of(0), .of(1) }, .schema = field, .does = .{ .join = .{
            .kind = .semi,
            .left_keys = &.{key},
            .right_keys = &.{right},
            .out = &.{0},
        } } };
        const bound: c.Bound = .{ .sources = sources, .relations = &relations, .evaluator = undefined, .root = .of(2) };
        const plan = try choose.choose(arena.allocator(), &bound, &programs, .{ .scan_all = case.scan_all });
        const keys = for (plan.attempts[0].steps) |step| {
            if (step.op == .keys) break step.op.keys;
        } else return error.NoKeys;
        try t.expectEqual(case.want, keys.span);
    }
}

test "plan: a count of distinct numbers has a bit for each only if the footers say that these are little beside the column" {
    const Case = struct { rows: u64, unpacked: u64, bounds: ?c.KeysPlan.Span, sql: []const u8 = "SELECT count(DISTINCT k) AS n FROM s", scan_all: bool = false, bits: bool = false };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const near: c.KeysPlan.Span = .{ .lo = -5, .hi = (512 << 10) - 5 };
    for ([_]Case{
        // Bits of 64 KiB are always little.
        .{ .rows = 10, .unpacked = 80, .bounds = near, .bits = true },
        .{ .rows = 10, .unpacked = 80, .bounds = .{ .lo = -5, .hi = near.hi + 8 } },
        // So is a sixteenth of what the column takes, or of two bytes for each row if it is packed into less.
        .{ .rows = 10, .unpacked = 4 << 20, .bounds = .{ .lo = 0, .hi = 2 << 20 }, .bits = true },
        .{ .rows = 10, .unpacked = 4 << 20, .bounds = .{ .lo = 0, .hi = (2 << 20) + 8 } },
        .{ .rows = 2 << 20, .unpacked = 80, .bounds = .{ .lo = 0, .hi = 2 << 20 }, .bits = true },
        .{ .rows = 10, .unpacked = 80, .bounds = .{ .lo = std.math.minInt(i64), .hi = std.math.maxInt(i64) } },
        .{ .rows = 10, .unpacked = 80, .bounds = null },
        // Not if anything else is asked of them, or if no footer is believed.
        .{ .rows = 10, .unpacked = 80, .bounds = near, .sql = "SELECT k, count(*) AS n FROM s GROUP BY k" },
        .{ .rows = 10, .unpacked = 80, .bounds = near, .scan_all = true },
    }, 0..) |case, i| {
        errdefer std.debug.print("case {d}\n", .{i});
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        const facts: [1]c.ColumnFacts = .{.{ .bounds = case.bounds }};
        const unpacked: [1]?u64 = .{case.unpacked};
        var source: c.Source = .{ .name = "s", .schema = &.{.{ .name = "k", .meaning = .int64 }}, .replayable = true, .facts = .{
            .rows = case.rows,
            .segments = 1,
            .unpacked = &unpacked,
            .about = known(&facts),
        } };
        const describe_ = struct {
            fn one(ctx: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
                return @as(*const c.Source, @ptrCast(@alignCast(ctx.?))).*;
            }
        }.one;
        var programs: Programs = .{ .arena = a, .parse = parse };
        const bound = try bind.bind(a, &programs, .{ .ctx = &source, .describe = describe_ }, case.sql, .{});
        const plan = try choose.choose(a, &bound, &programs, .{ .scan_all = case.scan_all });
        var had: ?c.KeysPlan.Span = null;
        for (plan.attempts[0].steps) |one| if (one.op == .group) if (one.op.group.numbers) |its| {
            had = its.span;
        };
        try t.expectEqual(if (case.bits) case.bounds else null, had);
    }
}

test "plan: the largest counts of a text column are looked for by dictionary code first" {
    try expect(
        "SELECT b, count(*) AS n FROM t WHERE a > 1 GROUP BY b ORDER BY n DESC, b LIMIT 5 OFFSET 2",
        .{ .workers = 2 },
        \\0: t (a, b)
        \\1: 0 -> where a > 1 select b
        \\2: 1 -> group by b: count(*)
        \\3: 2 -> select b, count(*)
        \\4: 3 -> order by n desc nulls last, b asc nulls last, limit 5, offset 2
        \\attempt 0: 2 workers, no memory limit, then attempt 1 if the quick way turns out not to be allowed, then attempt 1 if memory runs out, or attempt 2 if rows are out by then
        \\  phase 0
        \\    from [2] t (a, b) as codes, a > 1; the filter asks no more than this
        \\    [3] where a > 1 select b
        \\    =>    [4] group by b: count(*), only candidates for the 7 largest
        \\  phase 1
        \\    from [0] t (a, b) as codes, a > 1, b only as found in [4]; the filter asks no more than this
        \\    [1] where a > 1 select b
        \\    =>    [5] group by b: count(*), general loop, in any order
        \\  phase 2, 1 worker or more, as what it reads is worth
        \\    from [5] what it holds
        \\    [6] select b, count(*)
        \\    =>    [7] order by n desc nulls last, b asc nulls last, limit 5, offset 2
        \\  phase 3, 1 worker or more, as what it reads is worth
        \\    from [7] what it holds
        \\    =>    [8] in input order
        \\attempt 1: 2 workers, no memory limit, then attempt 2 if memory runs out
        \\  phase 0
        \\    from [0] t (a, b), a > 1; the filter asks no more than this
        \\    [1] where a > 1 select b
        \\    =>    [2] group by b: count(*), general loop, in any order
        \\  phase 1, 1 worker or more, as what it reads is worth
        \\    from [2] what it holds
        \\    [3] select b, count(*)
        \\    =>    [4] order by n desc nulls last, b asc nulls last, limit 5, offset 2
        \\  phase 2, 1 worker or more, as what it reads is worth
        \\    from [4] what it holds
        \\    =>    [5] in input order
        \\attempt 2: as attempt 0 with the smallest sizes, 1 worker, no memory limit, then attempt 3 if the quick way turns out not to be allowed, then attempt 3 if memory runs out
        \\attempt 3: 1 worker, no memory limit, then attempt 4 if the quick way turns out not to be allowed, then attempt 4 if memory runs out
        \\  phase 0
        \\    from [2] t (a, b) as codes, a > 1; the filter asks no more than this
        \\    [3] where a > 1 select b
        \\    =>    [4] about how many rows there are of each b, in at most 64 MiB
        \\  phase 1
        \\    from [0] t (a, b), a > 1; the filter asks no more than this
        \\    [1] where a > 1 select b
        \\    =>    [5] group by b: count(*), general loop, in any order, only what can be of the 7 largest by [4]
        \\  phase 2
        \\    from [5] what it holds
        \\    [6] select b, count(*)
        \\    =>    [7] order by n desc nulls last, b asc nulls last, limit 5, offset 2
        \\  phase 3
        \\    from [7] what it holds
        \\    =>    [8] in input order
        \\attempt 4: 1 worker, no memory limit, then attempt 5 if the quick way turns out not to be allowed, then attempt 5 if memory runs out
        \\  phase 0
        \\    from [2] t (a, b) as codes, a > 1; the filter asks no more than this
        \\    [3] where a > 1 select b
        \\    =>    [4] about how many rows there are of each b, in at most 16 MiB
        \\  phase 1
        \\    from [0] t (a, b), a > 1; the filter asks no more than this
        \\    [1] where a > 1 select b
        \\    =>    [5] group by b: count(*), general loop, in any order, only what can be of the 7 largest by [4]
        \\  phase 2
        \\    from [5] what it holds
        \\    [6] select b, count(*)
        \\    =>    [7] order by n desc nulls last, b asc nulls last, limit 5, offset 2
        \\  phase 3
        \\    from [7] what it holds
        \\    =>    [8] in input order
        \\attempt 5: as attempt 1 with the smallest sizes, 1 worker, no memory limit
        \\
        ,
    );
}

test "plan: what a group keeps for a sum goes by what is added, not by the type of the answer" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const a = arena.allocator();
    var programs: Programs = .{ .arena = a, .parse = parse };
    const sql = "SELECT b, count(*) AS n, count(a) AS m, sum(a) AS s, sum(d) AS u FROM few GROUP BY b";
    const written = try bind.bind(a, &programs, .{ .describe = describe }, sql, .{});
    const bound = try joins.ordered(a, &programs, written);
    const plan = try choose.choose(a, &bound, &programs, .{});
    const calls = for (bound.relations) |relation| {
        if (relation.does == .group) break relation.does.group.calls;
    } else return error.NoGroup;
    var seen: usize = 0;
    for (plan.attempts) |attempt| for (attempt.steps) |step| if (step.op == .group) {
        seen += 1;
        const group = step.op.group;
        try t.expect(group.loop == .coded);
        try t.expectEqualDeep(c.Meaning.int128, step.schema[3].meaning);
        for ([_]@FieldType(c.Total, "keep"){ .count, .count, .int, .double }, group.totals, calls) |keep, total, call| {
            try t.expectEqual(keep, total.keep);
            try t.expectEqual(call.arg, total.arg);
        }
    };
    try t.expect(seen > 0);
}

test "plan: a first look at the counts goes through the joins too, and `one` has to ask first there as well" {
    // `small` can't be held before `large`, since its condition can fail. So `one` isn't either, and it asks `small`.
    const sql = "SELECT many.b, count(*) AS n FROM many JOIN one ON one.k = many.a " ++
        "JOIN (SELECT * FROM small WHERE lower(name) = 'green') s ON s.name = one.name " ++
        "JOIN large ON large.k = many.a GROUP BY many.b ORDER BY n DESC LIMIT 5";
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    var programs: Programs = undefined;
    const plan = try planOf(arena.allocator(), parse, &programs, sql, 1 << 30);
    var most: usize = 0;
    for (plan.attempts) |attempt| {
        var times: usize = 0;
        for (attempt.phases) |phase| for (phase.arms) |arm| {
            const read = attempt.steps[arm.read.index()].op;
            if (attempt.steps[phase.into.index()].op != .build or read != .read) continue;
            if (!std.mem.eql(u8, plan.bound.sources[read.read.source.index()].name, "one")) continue;
            times += 1;
            var asks: usize = 0;
            for (arm.steps) |id| asks += @intFromBool(attempt.steps[id.index()].op == .probe);
            try t.expectEqual(1, asks);
        };
        most = @max(most, times);
    }
    try t.expectEqual(2, most);
}

test "plan: few keys, an unpinned source or a HAVING rule the first look out" {
    try expect(
        "SELECT b, count(*) AS n FROM few GROUP BY b ORDER BY n DESC LIMIT 10",
        .{},
        \\0: few (b)
        \\1: 0 -> group by b: count(*)
        \\2: 1 -> select b, count(*)
        \\3: 2 -> order by n desc nulls last, limit 10
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] few (b) as codes
        \\    =>    [1] group by b: count(*), coded loop, in any order and with their places
        \\  phase 1
        \\    from [1] what it holds
        \\    [2] select b, count(*)
        \\    =>    [3] order by n desc nulls last, limit 10
        \\  phase 2
        \\    from [3] what it holds
        \\    =>    [4] in input order
        \\
        ,
    );
    try expect(
        "SELECT b, count(*) AS n FROM unpinned GROUP BY b ORDER BY n DESC LIMIT 10",
        .{},
        \\0: unpinned (b)
        \\1: 0 -> group by b: count(*)
        \\2: 1 -> select b, count(*)
        \\3: 2 -> order by n desc nulls last, limit 10
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] unpinned (b)
        \\    =>    [1] group by b: count(*), general loop, in any order and with their places
        \\  phase 1
        \\    from [1] what it holds
        \\    [2] select b, count(*)
        \\    =>    [3] order by n desc nulls last, limit 10
        \\  phase 2
        \\    from [3] what it holds
        \\    =>    [4] in input order
        \\
        ,
    );
    try expect(
        "SELECT b, count(*) AS n FROM t GROUP BY b HAVING count(*) < 7 ORDER BY n DESC LIMIT 10",
        .{},
        \\0: t (b)
        \\1: 0 -> group by b: count(*)
        \\2: 1 -> where "count(*)" < 7
        \\3: 2 -> select b, count(*)
        \\4: 3 -> order by n desc nulls last, limit 10
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (b)
        \\    =>    [1] group by b: count(*), general loop, in any order and with their places
        \\  phase 1
        \\    from [1] what it holds
        \\    [2] where "count(*)" < 7
        \\    [3] select b, count(*)
        \\    =>    [4] order by n desc nulls last, limit 10
        \\  phase 2
        \\    from [4] what it holds
        \\    =>    [5] in input order
        \\
        ,
    );
}

test "plan: what two read is worked out once" {
    try expect(
        "WITH x AS (SELECT a, sum(d) AS s FROM t GROUP BY a) SELECT x.a, y.s AS s FROM x JOIN x AS y ON x.a = y.a",
        .{},
        \\0: t (a, d)
        \\1: 0 -> group by a: sum(d)
        \\2: 1 -> select a, sum(d)
        \\3: 2, 2 -> inner join on a = a
        \\4: 3 -> select a, s
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, d)
        \\    =>    [1] group by a: sum(d), general loop
        \\  phase 1
        \\    from [1] what it holds
        \\    [2] select a, sum(d)
        \\    =>    [3] in input order
        \\  phase 2
        \\    from [3] what it holds
        \\    =>    [4] table of a with s
        \\  phase 3
        \\    from [3] what it holds
        \\    [5] inner join with [4] on a
        \\    [6] select a, s
        \\    =>    [7] in input order
        \\
        ,
    );
}

test "plan: UNION ALL is one phase with two arms" {
    try expect(
        "SELECT a FROM t WHERE a > 3 UNION ALL SELECT k FROM dim",
        .{},
        \\0: t (a)
        \\1: 0 -> where a > 3
        \\2: 1 -> select a
        \\3: dim (k)
        \\4: 3 -> select k
        \\5: 2, 4 -> union all
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a), a > 3; the filter asks no more than this
        \\    [1] where a > 3
        \\    [2] select a
        \\    from [3] dim (k)
        \\    [4] select k
        \\    =>    [5] in input order
        \\
        ,
    );
}

test "plan: ROLLUP and CUBE read the rows once, and other sets no more often than they have to" {
    try expectMeaning("SELECT a, b, sum(d) AS s FROM t GROUP BY ROLLUP (a, b)",
        \\0: t (a, b, d)
        \\1: 0 -> group by a, b: sum(d)
        \\2: 1 -> regroup by a
        \\3: 2 -> regroup
        \\4: 1 -> select a, b, sum(d)
        \\5: 2 -> select a, NULL, sum(d)
        \\6: 4, 5 -> union all
        \\7: 3 -> select NULL, NULL, sum(d)
        \\8: 6, 7 -> union all
        \\9: 8 -> select a, b, sum(d)
        \\
    );
    // Neither of the two has the other's key. The last one takes the first there is, as all have one key.
    try expectMeaning("SELECT GROUPING(a, b) AS g, count(*) AS n FROM t WHERE a > 1 GROUP BY GROUPING SETS (a, b, ())",
        \\0: t (a)
        \\1: 0 -> where a > 1
        \\2: 1 -> group by a: count(*)
        \\3: t (a, b)
        \\4: 3 -> where a > 1 select b
        \\5: 4 -> group by b: count(*)
        \\6: 2 -> regroup
        \\7: 2 -> select 1, count(*)
        \\8: 5 -> select 2, count(*)
        \\9: 7, 8 -> union all
        \\10: 6 -> select 3, count(*)
        \\11: 9, 10 -> union all
        \\12: 11 -> select GROUPING, count(*)
        \\
    );
    // The same set twice, from groups that are there once.
    try expectMeaning("SELECT a, count(DISTINCT b) AS n FROM t GROUP BY a, GROUPING SETS (a, ()) HAVING a > 1 ORDER BY a",
        \\0: t (a, b)
        \\1: 0 -> group by a: count(distinct b)
        \\2: 1 -> select a, count(DISTINCT b)
        \\3: 1 -> select a, count(DISTINCT b)
        \\4: 2, 3 -> union all
        \\5: 4 -> where a > 1
        \\6: 5 -> select a, count(DISTINCT b)
        \\7: 6 -> order by a asc nulls last
        \\
    );
}

test "plan: what several sets are made of is read once if it could change" {
    try expectMeaning("SELECT a, b, count(*) AS n FROM unpinned GROUP BY GROUPING SETS (a, b)",
        \\0: unpinned (a, b)
        \\1: 0 -> all rows
        \\2: 1 -> group by a: count(*)
        \\3: 1 -> group by b: count(*)
        \\4: 2 -> select a, NULL, count(*)
        \\5: 3 -> select NULL, b, count(*)
        \\6: 4, 5 -> union all
        \\7: 6 -> select a, b, count(*)
        \\
    );
    try expect("SELECT count(*) AS n FROM unpinned WHERE a > 1 GROUP BY GROUPING SETS (a, b)", .{},
        \\0: unpinned (a, b)
        \\1: 0 -> where a > 1
        \\2: 1 -> group by a: count(*)
        \\3: 1 -> group by b: count(*)
        \\4: 2 -> select count(*)
        \\5: 3 -> select count(*)
        \\6: 4, 5 -> union all
        \\7: 6 -> select count(*)
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] unpinned (a, b), a > 1; the filter asks no more than this
        \\    [1] where a > 1
        \\    =>    [2] in input order
        \\  phase 1
        \\    from [2] what it holds
        \\    =>    [3] group by a: count(*), general loop
        \\  phase 2
        \\    from [2] what it holds
        \\    =>    [5] group by b: count(*), general loop
        \\  phase 3
        \\    from [3] what it holds
        \\    [4] select count(*)
        \\    [7] select count(*)
        \\    from [5] what it holds
        \\    [6] select count(*)
        \\    [8] select count(*)
        \\    =>    [9] in input order
        \\
    );
    // One set has all keys, so nobody else needs the rows.
    try expectMeaning("SELECT count(*) AS n FROM unpinned GROUP BY CUBE (a, b)",
        \\0: unpinned (a, b)
        \\1: 0 -> group by a, b: count(*)
        \\2: 1 -> regroup by b
        \\3: 1 -> regroup by a
        \\4: 2 -> regroup
        \\5: 1 -> select count(*)
        \\6: 2 -> select count(*)
        \\7: 5, 6 -> union all
        \\8: 3 -> select count(*)
        \\9: 7, 8 -> union all
        \\10: 4 -> select count(*)
        \\11: 9, 10 -> union all
        \\12: 11 -> select count(*)
        \\
    );
}

test "plan: the sets of a GROUP BY multiply, and each comes out in its turn" {
    for ([_][3][]const u8{
        .{ "a", "GROUPING SETS ((a),)", "a; " },
        .{ "a", "GROUPING SETS ((a,))", "a; " },
        .{ "a, b", "GROUPING SETS (a, b,)", "a; b; " },
        .{ "a", "ROLLUP (a,)", "a; -; " },
        .{ "a", "GROUPING SETS ((a), ())", "a; -; " },
        .{ "a", "ROLLUP (a),", "a; -; " },
        .{ "a", "cube (a),", "a; -; " },
        .{ "a, b", "ROLLUP (a), b,", "a b; b; " },
        .{ "a", "GROUPING SETS ((a), ()),", "a; -; " },
        .{ "a, b", "ROLLUP (a, b)", "a b; a; -; " },
        .{ "a, b", "CUBE (a, b)", "a b; b; a; -; " },
        .{ "a, b, d", "a, ROLLUP (b, d)", "a b d; a b; a; " },
        .{ "a, b", "ROLLUP (a), ROLLUP (b)", "a b; a; b; -; " },
        .{ "a, b, d", "rollup (a, (b, d,), a)", "a b d; a b d; a; -; " },
        .{ "a, b", "GROUPING SETS ((a, b), a, ())", "a b; a; -; " },
        .{ "a, b, d, f", "GROUPING SETS (ROLLUP (a), CUBE (b, d), GROUPING SETS (f))", "a; -; b d; d; b; -; f; " },
        .{ "a, b", "a, GROUPING SETS ((a), (b, a))", "a; a b; " },
        .{ "a, b", "1, CUBE (2)", "a b; a; " },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[1]});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        const sql = try std.fmt.allocPrint(a, "SELECT {s} FROM t GROUP BY {s}", .{ case[0], case[1] });
        const all = try explained(a, parse, sql, .{});
        // Every set is one of these lines, and after them comes the SELECT list.
        var got: std.ArrayList(u8) = .empty;
        var last: usize = 0;
        var lines = std.mem.splitSequence(u8, all[0..std.mem.indexOf(u8, all, "attempt").?], "-> select ");
        _ = lines.next();
        while (lines.next()) |line| {
            last = got.items.len;
            var names = std.mem.splitSequence(u8, line[0..std.mem.indexOfScalar(u8, line, '\n').?], ", ");
            while (names.next()) |name| if (!std.mem.eql(u8, name, "NULL")) try got.print(a, "{s} ", .{name});
            if (got.items.len == last) try got.appendSlice(a, "- ");
            got.items[got.items.len - 1] = ';';
            try got.append(a, ' ');
        }
        try t.expectEqualStrings(case[2], got.items[0..last]);
    }
}

test "plan: only a list with grouping sets allows a final comma in GROUP BY" {
    for ([_][]const u8{
        "GROUPING SETS ()",
        "GROUPING SETS ((a),,(b))",
        "GROUPING SETS (,(a))",
        "GROUPING SETS ((,a))",
        "ROLLUP ()",
        "CUBE ()",
        "ROLLUP (a,,b)",
        "ROLLUP (,a)",
        "ROLLUP (a),,",
        "a,",
        "abs(a),",
    }) |group| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        const sql = try std.fmt.allocPrint(a, "SELECT a, count(*) FROM t GROUP BY {s}", .{group});
        try t.expectError(error.SqlParseError, explained(a, parse, sql, .{}));
    }
}

test "plan: a window sees all rows first" {
    try expect(
        "SELECT a, rank() OVER (PARTITION BY b ORDER BY d DESC) AS r FROM t",
        .{},
        \\0: t (a, b, d)
        \\1: 0 -> rank over partition by b order by d desc nulls last; keeps a
        \\2: 1 -> select a, rank
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, b, d)
        \\    =>    [1] rank over partition by b order by d desc nulls last; keeps a
        \\  phase 1
        \\    from [1] what it holds
        \\    [2] select a, rank
        \\    =>    [3] in input order
        \\
        ,
    );
    // Over one partition, every row still goes to the same step, which cuts it into pieces if it has to.
    try expect(
        "SELECT row_number() OVER (ORDER BY d) AS n, sum(a) OVER () AS s FROM t",
        .{},
        \\0: t (a, d)
        \\1: 0 -> row_number, sum(a) over order by d asc nulls last
        \\2: 1 -> select row_number, sum(a) over
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, d)
        \\    =>    [1] row_number, sum(a) over order by d asc nulls last
        \\  phase 1
        \\    from [1] what it holds
        \\    [2] select row_number, sum(a) over
        \\    =>    [3] in input order
        \\
        ,
    );
}

test "plan: every window function and frame is read as it is written" {
    try expectWindows(
        "SELECT dense_rank() OVER (ORDER BY a) AS x, percent_rank() OVER (ORDER BY a) AS y, CUME_DIST() OVER (ORDER BY a) AS z, " ++
            "ntile(4) OVER (ORDER BY a) AS n FROM t",
        "dense_rank, percent_rank, cume_dist, ntile(4) over order by a asc nulls last\n",
    );
    try expectWindows(
        "SELECT lag(a) OVER (ORDER BY d) AS x, lead(b, 3) OVER (ORDER BY d) AS y, lag(a, 2, -1) OVER (ORDER BY d) AS z, " ++
            "lead(b, 0, 'none') OVER (ORDER BY d) AS n, lag(a, 1, NULL) OVER (ORDER BY d) AS u FROM t",
        "a 1 rows before, b 3 rows after, a 2 rows before or -1, b 0 rows after or 'none', a 1 rows before over " ++
            "order by d asc nulls last\n",
    );
    try expectWindows(
        "SELECT first_value(a) OVER (PARTITION BY b) AS x, last_value(a) OVER (PARTITION BY b ORDER BY d) AS y, " ++
            "nth_value(a, 3) OVER (PARTITION BY b ORDER BY d ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS z FROM t",
        // All rows are peers where there is no order, and it still matters which one came first.
        "a in row 1 from the end of values from edge to here, a in row 3 of rows from here to edge over partition by b order by d asc nulls last; keeps a, b\n" ++
            "a in row 1 over partition by b; keeps last_value, nth_value\n",
    );
    try expectWindows(
        "SELECT count(*) OVER (ORDER BY a) AS n, sum(a) OVER (ORDER BY a ROWS 2 PRECEDING) AS s, " ++
            "avg(d) OVER (ORDER BY a ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING) AS m, " ++
            "min(b) OVER (ORDER BY a RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS l, " ++
            "max(f) OVER (ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE NO OTHERS) AS h FROM t",
        "count(*) of values from edge to here, sum(a) of rows from 2 before to here, avg(d) of rows from 3 before to 1 after, " ++
            "min(b) of values from here to edge, max(f) over order by a asc nulls last\n",
    );
    // A distance from the key, whichever way the order goes.
    try expectWindows(
        "SELECT sum(a) OVER (ORDER BY a RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) AS x, " ++
            "count(*) OVER (ORDER BY a RANGE BETWEEN 1 FOLLOWING AND 1.5 FOLLOWING) AS y FROM t",
        "sum(a) of values from a - 2 to here, count(*) of values from a + 1 to a + 1.5 over order by a asc nulls last\n",
    );
    try expectWindows(
        "SELECT count(*) OVER (ORDER BY a DESC RANGE BETWEEN 3 PRECEDING AND 4 FOLLOWING) AS n FROM t",
        "count(*) of values from a + 3 to a - 4 over order by a desc nulls last\n",
    );
    try expectWindows(
        "SELECT count(*) OVER (ORDER BY o_orderdate RANGE 30 PRECEDING) AS n FROM orders",
        "count(*) of values from o_orderdate - 30 to here over order by o_orderdate asc nulls last\n",
    );
    try expectWindows(
        "SELECT count(*) OVER (ORDER BY o_orderdate RANGE BETWEEN INTERVAL 1 MONTH PRECEDING " ++
            "AND INTERVAL '12' HOUR FOLLOWING) AS n FROM orders",
        "count(*) of values from o_orderdate - INTERVAL 1 MONTH to o_orderdate + INTERVAL '12' HOUR " ++
            "over order by o_orderdate asc nulls last\n",
    );
    // What a call is over: a sum over all rows doesn't care about the order, and one up to the row does.
    try expectWindows(
        "SELECT sum(a) OVER (PARTITION BY b) AS x, sum(a) OVER (PARTITION BY b ORDER BY d) AS y, rank() OVER (PARTITION BY b ORDER BY d, a) AS z FROM t",
        "sum(a), rank over partition by b order by d asc nulls last, a asc nulls last; keeps a, b, d\n" ++
            "sum(a) of values from edge to here over partition by b order by d asc nulls last; keeps sum(a) over, rank\n",
    );
    // Whoever says the same gets the same column.
    try expectWindows(
        "SELECT rank() OVER (ORDER BY a) AS x, rank() OVER (ORDER BY a) + 1 AS y FROM t ORDER BY rank() OVER (ORDER BY a)",
        "rank over order by a asc nulls last\n",
    );
    try expectWindows(
        "SELECT DISTINCT b, rank() OVER (ORDER BY a) AS x FROM t ORDER BY x, b LIMIT 3",
        "rank over order by a asc nulls last; keeps b\n",
    );
    // What nobody reads later doesn't stay, wherever that is seen.
    try expectWindows(
        "SELECT max(n) AS m, count(d) AS c FROM (SELECT *, row_number() OVER (ORDER BY a) AS n FROM t)",
        "row_number over order by a asc nulls last; keeps d\n",
    );
    // Over groups, and with an expression in every place.
    try expectWindows(
        "SELECT b, rank() OVER (ORDER BY sum(a) DESC) AS r, sum(count(*)) OVER () AS n FROM t GROUP BY b",
        "rank, sum(count(*)) over order by sum(a) desc nulls last; keeps b\n",
    );
}

test "plan: QUALIFY leaves rows out once the windows are known" {
    try expect(
        "SELECT a, rank() OVER (ORDER BY d) AS r FROM t WHERE f QUALIFY r <= 2 AND row_number() OVER (ORDER BY d) > 1 AND b = 'x'",
        .{},
        \\0: t (a, b, d, f)
        \\1: 0 -> where f select a, b, d
        \\2: 1 -> rank, row_number over order by d asc nulls last; keeps a, b
        \\3: 2 -> where rank <= 2 AND row_number > 1 AND b = 'x'
        \\4: 3 -> select a, rank
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, b, d, f), f = true; the filter asks no more than this
        \\    [1] where f select a, b, d
        \\    =>    [2] rank, row_number over order by d asc nulls last; keeps a, b
        \\  phase 1
        \\    from [2] what it holds
        \\    [3] where rank <= 2 AND row_number > 1 AND b = 'x'
        \\    [4] select a, rank
        \\    =>    [5] in input order
        \\
        ,
    );
}

test "plan: a column, an alias and a table may be called qualify, without quotes" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    for ([_][]const u8{
        "SELECT 'qualify' FROM (SELECT a AS 'qualify' FROM t) x WHERE 'qualify' > 1",
        "SELECT x.'qualify' FROM (SELECT a 'qualify' FROM t) x ORDER BY 'qualify' DESC NULLS LAST, x.'qualify'",
        "SELECT 'qualify', sum('qualify') AS s FROM (SELECT a AS 'qualify' FROM t) GROUP BY 'qualify' ORDER BY 'qualify'",
        "SELECT 'qualify'.a FROM t AS 'qualify'",
        "SELECT 'qualify'.a FROM t 'qualify' LEFT JOIN far ON 'qualify'.a = far.a WHERE 'qualify'.b = 'x'",
        "SELECT 'qualify', rank() OVER (ORDER BY 'qualify') AS r FROM (SELECT a AS 'qualify' FROM t) QUALIFY r = 1 AND 'qualify' > 1",
        "SELECT 'qualify'.a FROM t AS 'qualify' QUALIFY rank() OVER (PARTITION BY 'qualify'.b ORDER BY 'qualify'.a) = 1",
        "SELECT 'qualify'.a FROM t 'qualify' QUALIFY rank() OVER (ORDER BY 'qualify'.a) = 1",
        "SELECT 'qualify' FROM (SELECT a AS 'qualify' FROM t) x QUALIFY 'qualify' - 1 < rank() OVER (ORDER BY 'qualify')",
        "SELECT 'qualify' FROM (SELECT a AS 'qualify' FROM t) GROUP BY 'qualify' QUALIFY rank() OVER (ORDER BY 'qualify') = 1",
        "WITH 'qualify' ('qualify') AS (SELECT a FROM t) SELECT 'qualify' FROM 'qualify' QUALIFY NOT rank() OVER (ORDER BY 'qualify') = 1",
    }) |sql| {
        const plain = try std.mem.replaceOwned(u8, arena.allocator(), sql, "'qualify'", "qualify");
        const quoted = try std.mem.replaceOwned(u8, arena.allocator(), sql, "'qualify'", "\"qualify\"");
        try expect(plain, .{}, try explained(arena.allocator(), parse, quoted, .{}));
    }
    _ = try refusal("SELECT a FROM t ORDER BY a QUALIFY a > 1", error.SqlParseError);
    _ = try refusal("SELECT a FROM t LIMIT 1 QUALIFY a > 1", error.SqlParseError);
}

test "plan: what a window can't be asked for says so" {
    const NotSupported = error.WindowNotSupported;
    for ([_]struct { []const u8, anyerror, []const u8 }{
        .{ "sum(DISTINCT a) OVER ()", NotSupported, "DISTINCT in a window function is not supported" },
        .{ "sum(a) FILTER (WHERE f) OVER ()", NotSupported, "FILTER on a window function is not supported" },
        .{ "median(a) OVER ()", NotSupported, "the window function median is not supported" },
        .{ "rank() OVER w", NotSupported, "a named window is not supported" },
        .{ "rank(a) OVER (ORDER BY a)", NotSupported, "rank takes no arguments" },
        .{ "sum(*) OVER ()", NotSupported, "sum(*) is not supported" },
        .{ "ntile(0) OVER (ORDER BY a)", NotSupported, "the number of buckets of ntile must be at least 1" },
        .{ "ntile(a) OVER (ORDER BY a)", NotSupported, "must be a whole number written in the query" },
        .{ "nth_value(a, 0) OVER (ORDER BY a)", NotSupported, "the n of nth_value must be at least 1" },
        .{ "lag(a, d) OVER (ORDER BY a)", NotSupported, "the offset of lag / lead must be a whole number" },
        .{ "lag(a, 1, a) OVER (ORDER BY a)", NotSupported, "the default of lag / lead must be a literal" },
        .{
            "lag(a, 1, CAST(a AS INTEGER)) OVER (ORDER BY a)",
            NotSupported,
            "the default of lag / lead must be a literal",
        },
        .{
            "lag(a, 1, DATE '2000-01-01') OVER (ORDER BY a)",
            NotSupported,
            "plain integer literal without a CAST, such as 0",
        },
        .{
            "lag(b, 1, CAST('q' AS VARCHAR)) OVER (ORDER BY a)",
            NotSupported,
            "plain string literal without a CAST, such as 'none'",
        },
        .{
            "lag(f, 1, TRUE) OVER (ORDER BY a)",
            NotSupported,
            "CASE WHEN lag(1, n) OVER (...) IS NULL THEN x ELSE lag(col, n) OVER (...) END",
        },
        .{
            "lead(f, 1, FALSE) OVER (ORDER BY a)",
            NotSupported,
            "CASE WHEN lead(1, n) OVER (...) IS NULL THEN x ELSE lead(col, n) OVER (...) END",
        },
        .{ "lag(a, 1, 99999999999999999999) OVER (ORDER BY a)", error.WindowDefaultType, "" },
        .{ "lag(a, 1, 1.5) OVER (ORDER BY a)", error.WindowDefaultType, "" },
        .{ "lag(b, 1, 2) OVER (ORDER BY a)", error.WindowDefaultType, "" },
        .{ "ntile(3) OVER (ORDER BY a ROWS 1 PRECEDING)", NotSupported, "a frame on ntile is not supported" },
        .{ "sum(a) OVER (ORDER BY a GROUPS 1 PRECEDING)", NotSupported, "GROUPS frames are not supported" },
        .{ "sum(a) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES)", NotSupported, "EXCLUDE in a window frame" },
        .{ "sum(a) OVER (ORDER BY a ROWS BETWEEN 1 FOLLOWING AND 1 PRECEDING)", NotSupported, "starts after it ends" },
        .{ "sum(a) OVER (ORDER BY a ROWS BETWEEN a PRECEDING AND CURRENT ROW)", NotSupported, "a frame offset must be a whole number" },
        .{ "sum(a) OVER (ORDER BY a, d RANGE 1 PRECEDING)", NotSupported, "exactly one ORDER BY key" },
        .{ "sum(a) OVER (RANGE 1 PRECEDING)", NotSupported, "exactly one ORDER BY key" },
        .{ "sum(a) OVER (ORDER BY a RANGE -1 PRECEDING)", NotSupported, "a negative RANGE offset" },
        .{ "sum(a) OVER (ORDER BY a RANGE NULL PRECEDING)", NotSupported, "a RANGE offset must be a number" },
        .{ "sum(a) OVER (ORDER BY a RANGE d PRECEDING)", NotSupported, "a RANGE offset must be a number" },
        .{ "sum(a) OVER (ORDER BY a RANGE 1e5 PRECEDING)", NotSupported, "floating-point" },
        .{ "rank() OVER (ORDER BY a RANGE 1 PRECEDING)", NotSupported, "a frame on rank is not supported" },
        .{ "sum(a) OVER (ORDER BY a RANGE INTERVAL 1 DAY PRECEDING)", error.WindowRangeKey, "" },
        .{ "sum(a) OVER (ORDER BY b RANGE 1 PRECEDING)", error.WindowRangeKey, "" },
        .{ "sum(b) OVER ()", error.WindowArgumentType, "" },
    }) |case| {
        const sql = try std.fmt.allocPrint(t.allocator, "SELECT {s} AS x FROM t", .{case[0]});
        defer t.allocator.free(sql);
        errdefer std.debug.print("{s}\n", .{sql});
        const diag = try refusal(sql, case[1]);
        if (case[2].len > 0) try t.expect(std.mem.indexOf(u8, diag.detail.refused.get(), case[2]) != null);
    }
    inline for (.{ "'-1' DAY", "'1 month -3 days'" }) |by| {
        const over = "(ORDER BY o_orderdate RANGE INTERVAL " ++ by ++ " PRECEDING)";
        const diag = try refusal("SELECT count(*) OVER " ++ over ++ " AS n FROM orders", error.BadInterval);
        try t.expect(std.mem.indexOf(u8, diag.detail.refused.get(), "cannot be negative") != null);
    }
    for ([_][2][]const u8{
        .{ "SELECT sum(a) OVER w AS s FROM t WINDOW w AS (PARTITION BY b)", "a WINDOW clause is not supported" },
        .{ "SELECT a FROM t WHERE rank() OVER (ORDER BY a) = 1", "a window function in WHERE" },
        .{ "SELECT count(*) AS n FROM t GROUP BY b HAVING rank() OVER (ORDER BY b) = 1", "in HAVING" },
        .{ "SELECT count(*) AS n FROM t GROUP BY rank() OVER (ORDER BY b)", "in GROUP BY" },
        .{ "SELECT sum(rank() OVER (ORDER BY a)) OVER () AS s FROM t", "in this place" },
        .{ "SELECT t.a FROM t JOIN dim ON t.a = dim.k AND rank() OVER (ORDER BY dim.k) = 1", "in this place" },
        .{ "SELECT a FROM t QUALIFY a > 1", "must appear in the select list or in QUALIFY" },
        .{ "SELECT a FROM t QUALIFY rank() OVER (ORDER BY a) IN (SELECT 1)", "a subquery in QUALIFY" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        const diag = try refusal(case[0], NotSupported);
        try t.expect(std.mem.indexOf(u8, diag.detail.refused.get(), case[1]) != null);
    }
    const ungrouped = try refusal("SELECT b, a + 1 AS x, rank() OVER (ORDER BY b) AS r FROM t GROUP BY b", error.ColumnMustBeGrouped);
    try t.expectEqualStrings("column 'a' must be in the GROUP BY list or aggregated (in a + 1)", ungrouped.detail.refused.get());
}

test "plan: lag and lead defaults on FLOAT and FLOAT16 round to f32 and check range" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const FltWin = struct {
        const s: c.Schema = &.{
            .{ .name = "id", .meaning = c.Meaning.int64 },
            .{ .name = "f", .meaning = c.Meaning.float32, .nullable = true },
            .{ .name = "h", .meaning = c.Meaning.float16, .nullable = true },
            .{ .name = "d", .meaning = c.Meaning.float64, .nullable = true },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
            return .{ .name = "fw", .schema = s, .versions = &.{"1"}, .replayable = true };
        }
    };
    const cases = [_]struct { []const u8, ?f64 }{
        .{ "0.1", @as(f32, 0.1) },                             .{ "-0.1", -@as(f32, 0.1) },
        .{ "0.", 0.0 },                                        .{ "1e-1", @as(f32, 0.1) },
        .{ "16777217", @as(f32, 16777216.0) },                 .{ "16777217.0", @as(f32, 16777216.0) },
        .{ "16777217.000000000000001", @as(f32, 16777218.0) }, .{ "1_000", @as(f32, 1000.0) },
        .{ "1e-50", 0.0 },                                     .{ "-1e-50", -0.0 },
        .{ "-0.0", 0.0 },                                      .{ "-0.0e0", -0.0 },
        .{ "3.4028234663852886e38", std.math.floatMax(f32) },  .{ "3.4028235e38", std.math.floatMax(f32) },
        .{ "NULL", null },
    };
    const tpl = "SELECT {s}({s}, 1, {s}) OVER (ORDER BY id) AS w FROM fw";
    for ([_][]const u8{ "lag", "lead" }) |func| {
        for ([_]struct { []const u8, c.Meaning }{ .{ "f", c.Meaning.float32 }, .{ "h", c.Meaning.float64 } }) |col| {
            for (cases) |case| {
                const sql = try std.fmt.allocPrint(a, tpl, .{ func, col[0], case[0] });
                var p: Programs = .{ .arena = a, .parse = parse };
                const bound = try bind.bind(a, &p, .{ .describe = FltWin.desc }, sql, .{});
                const other = for (bound.relations) |rel| {
                    if (rel.does == .window) break rel.does.window.calls[0].what.away.other;
                } else unreachable;
                if (case[1]) |want| {
                    const got = p.of(other.?);
                    try t.expect(got.field.meaning.eql(col[1]));
                    const bits: u64 = @bitCast(got.does.value.literal.val.double_const);
                    try t.expectEqual(@as(u64, @bitCast(want)), bits);
                } else try t.expectEqual(@as(?c.ProgramId, null), other);
            }
            for ([_]struct { []const u8, anyerror }{
                .{ "1e40", error.WindowDefaultType },         .{ "-1e40", error.WindowDefaultType },
                .{ "3.4028236e38", error.WindowDefaultType }, .{ "'x'", error.WindowDefaultType },
                .{ "0x10", error.BadNumber },
            }) |bad| {
                const sql = try std.fmt.allocPrint(a, tpl, .{ func, col[0], bad[0] });
                var p: Programs = .{ .arena = a, .parse = parse };
                try t.expectError(bad[1], bind.bind(a, &p, .{ .describe = FltWin.desc }, sql, .{}));
            }
        }
    }
    for ([_][]const u8{ "0.1", "1e40" }) |lit| {
        var p: Programs = .{ .arena = a, .parse = parse };
        const sql = try std.fmt.allocPrint(a, "SELECT lag(d, 1, {s}) OVER (ORDER BY id) AS w FROM fw", .{lit});
        _ = try bind.bind(a, &p, .{ .describe = FltWin.desc }, sql, .{});
    }
}

test "plan: LIMIT 0 reads nothing, and any other LIMIT keeps the input order" {
    try expect(
        "SELECT a FROM far LIMIT 0",
        .{},
        \\0: far (a)
        \\1: 0 -> select a
        \\2: 1 -> in input order, limit 0
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    nothing to read
        \\    =>    [0] in input order, limit 0
        \\
        ,
    );
    try expect(
        "SELECT a FROM far LIMIT 4",
        .{},
        \\0: far (a)
        \\1: 0 -> select a
        \\2: 1 -> in input order, limit 4
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] far (a)
        \\    [1] select a
        \\    =>    [2] in input order, limit 4
        \\
        ,
    );
}

test "plan: a column of a type that can't be read yet refuses only a query that uses it" {
    try expect("SELECT count(*) AS n FROM odd", .{},
        \\0: odd ()
        \\1: 0 -> group: count(*)
        \\2: 1 -> select count(*)
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] odd ()
        \\    =>    [1] group: count(*), general loop
        \\  phase 1
        \\    from [1] what it holds
        \\    [2] select count(*)
        \\    =>    [3] in input order
        \\
    );
    try expect("SELECT after, id AS price FROM odd WHERE id > 3 ORDER BY price", .{},
        \\0: odd (id, after)
        \\1: 0 -> where id > 3
        \\2: 1 -> select after, id
        \\3: 2 -> order by price asc nulls last
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] odd (id, after), id > 3; the filter asks no more than this
        \\    [1] where id > 3
        \\    [2] select after, id
        \\    =>    [3] order by price asc nulls last
        \\  phase 1
        \\    from [3] what it holds
        \\    =>    [4] in input order
        \\
    );
    const Case = struct { []const u8, []const u8, []const u8 };
    for ([_]Case{
        .{ "SELECT * FROM odd", "price", "DECIMAL(9, 2)" },
        .{ "SELECT o.* FROM t JOIN odd AS o ON t.a = o.id", "price", "DECIMAL(9, 2)" },
        .{ "SELECT id FROM odd WHERE price > 3", "price", "DECIMAL(9, 2)" },
        .{ "SELECT id FROM odd ORDER BY price", "price", "DECIMAL(9, 2)" },
        .{ "SELECT count(PRICE) AS n FROM odd", "price", "DECIMAL(9, 2)" },
        .{ "SELECT t.a FROM t JOIN odd AS o ON t.b = o.price", "price", "DECIMAL(9, 2)" },
        .{ "SELECT \"tags.list.element\" FROM odd", "tags.list.element", "LIST" },
        .{ "SELECT st.a FROM odd", "st.a", "STRUCT" },
    }) |case| {
        const diag = try refusal(case[0], error.UnsupportedColumn);
        try t.expectEqualStrings(case[1], diag.column.get());
        try t.expectEqualStrings(case[2], diag.detail.unsupported_type.get());
    }
    // Which column is meant comes first.
    _ = try refusal("SELECT price FROM odd JOIN odd AS o ON odd.id = o.id", error.AmbiguousColumn);
    // A dot between names is not a dot in a name.
    _ = try refusal("SELECT tags.element FROM odd", error.UnknownColumn);
}

test "plan: the best row groups come first where the first key is a column and nothing can fail on a row" {
    try expect(
        "SELECT b, a FROM t WHERE a < 9 ORDER BY a DESC, b LIMIT 5 OFFSET 2",
        .{},
        \\0: t (a, b)
        \\1: 0 -> where a < 9
        \\2: 1 -> select b, a
        \\3: 2 -> order by a desc nulls last, b asc nulls last, limit 5, offset 2
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, b), a < 9; largest a first; the filter asks no more than this
        \\    [1] where a < 9
        \\    [2] select b, a
        \\    =>    [3] order by a desc nulls last, b asc nulls last, limit 5, offset 2
        \\  phase 1
        \\    from [3] what it holds
        \\    =>    [4] in input order
        \\
        ,
    );
    try expect("SELECT t.a, name FROM t JOIN dim ON t.a = dim.k ORDER BY d LIMIT 5", .{},
        \\0: t (a, d)
        \\1: dim (k, name)
        \\2: 0, 1 -> inner join on a = k
        \\3: 2 -> select a, name, d
        \\4: 3 -> order by d asc nulls last, limit 5
        \\5: 4 -> select a, name
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] dim (k, name)
        \\    =>    [1] table of k with name
        \\  phase 1
        \\    from [2] t (a, d), a only as found in [1]; smallest d first
        \\    [3] inner join with [1] on a
        \\    [4] select a, name, d
        \\    =>    [5] order by d asc nulls last, limit 5
        \\  phase 2
        \\    from [5] what it holds
        \\    [6] select a, name
        \\    =>    [7] in input order
        \\
    );
    // A second key that divides can fail on a row that would never be read.
    try expect("SELECT a FROM t ORDER BY a, 7 / a LIMIT 5", .{},
        \\0: t (a)
        \\1: 0 -> select a, 7 / a
        \\2: 1 -> order by a asc nulls last, 7 / a asc nulls last, limit 5
        \\3: 2 -> select a
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a)
        \\    [1] select a, 7 / a
        \\    =>    [2] order by a asc nulls last, 7 / a asc nulls last, limit 5
        \\  phase 1
        \\    from [2] what it holds
        \\    [3] select a
        \\    =>    [4] in input order
        \\
    );
    // As many rows as this would have to be held for every segment that is read at once.
    try expect("SELECT a FROM t ORDER BY a LIMIT 4097", .{},
        \\0: t (a)
        \\1: 0 -> select a
        \\2: 1 -> order by a asc nulls last, limit 4097
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a)
        \\    [1] select a
        \\    =>    [2] order by a asc nulls last, limit 4097
        \\  phase 1
        \\    from [2] what it holds
        \\    =>    [3] in input order
        \\
    );
}

test "plan: WITH, ORDER BY and LIMIT around UNION ALL are about all of it" {
    try expect("WITH x AS (SELECT a FROM t) SELECT a FROM x UNION ALL SELECT a FROM x ORDER BY a LIMIT 4 /* a /* b */ */", .{},
        \\0: t (a)
        \\1: 0 -> select a
        \\2: 1 -> select a
        \\3: 1 -> select a
        \\4: 2, 3 -> union all
        \\5: 4 -> select a
        \\6: 5 -> order by a asc nulls last, limit 4
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a)
        \\    [1] select a
        \\    =>    [2] in input order
        \\  phase 1
        \\    from [2] what it holds
        \\    [3] select a
        \\    [5] select a
        \\    from [2] what it holds
        \\    [4] select a
        \\    [6] select a
        \\    =>    [7] order by a asc nulls last, limit 4
        \\  phase 2
        \\    from [7] what it holds
        \\    =>    [8] in input order
        \\
    );
    const early = try refusal("SELECT a FROM t LIMIT 1 UNION ALL SELECT a FROM t", error.SetOperationOrder);
    try t.expect(std.mem.indexOf(u8, early.detail.refused.get(), "parentheses") != null);
    // Where that takes too much memory, the last attempt holds nothing that it can read again.
    const twice = "WITH x AS (SELECT a FROM t) SELECT a FROM x UNION ALL SELECT a FROM x";
    try expect(twice, .{ .workers = 3, .memory = 1 << 20 },
        \\0: t (a)
        \\1: 0 -> select a
        \\2: 1 -> select a
        \\3: 1 -> select a
        \\4: 2, 3 -> union all
        \\5: 4 -> select a
        \\attempt 0: 3 workers, 1 MiB in all, then attempt 1 if memory runs out, or attempt 2 if nothing may be read again
        \\  phase 0
        \\    from [0] t (a)
        \\    [1] select a
        \\    =>    [2] in input order
        \\  phase 1, 1 worker or more, as what it reads is worth
        \\    from [2] what it holds
        \\    [3] select a
        \\    [5] select a
        \\    from [2] what it holds
        \\    [4] select a
        \\    [6] select a
        \\    =>    [7] in input order
        \\attempt 1: reads again what it can, 3 workers, 1 MiB in all, then attempt 2 if memory runs out
        \\  phase 0
        \\    from [0] t (a)
        \\    [1] select a
        \\    [2] select a
        \\    [6] select a
        \\    from [3] t (a)
        \\    [4] select a
        \\    [5] select a
        \\    [7] select a
        \\    =>    [8] in input order
        \\attempt 2: as attempt 0 with the smallest sizes, 1 worker, 1 MiB in all, then attempt 3 if memory runs out
        \\attempt 3: as attempt 1 with the smallest sizes, 1 worker, 1 MiB in all
        \\
    );
}

/// The plan of `sql` for three workers.
fn planOf(arena: std.mem.Allocator, parse: *lp.arena_t, programs: *Programs, sql: []const u8, memory: usize) !c.Plan {
    programs.* = .{ .arena = arena, .parse = parse };
    const bound = try arena.create(c.Bound);
    const written = try bind.bind(arena, programs, .{ .describe = describe }, sql, .{});
    bound.* = try joins.ordered(arena, programs, written);
    return choose.choose(arena, bound, programs, .{ .workers = 3, .memory = memory, .copies = true });
}

test "plan: a table of WITH is kept first unless the footers say that it is too large" {
    const twice = " SELECT o_custkey FROM x UNION ALL SELECT o_custkey FROM x";
    const all = "WITH x AS (SELECT o_custkey FROM orders)" ++ twice;
    const size = 1_500_000 * @sizeOf(i64);
    for ([_]struct { []const u8, usize, []const bool }{
        .{ all, 2 * size, &.{ false, true, false, true } },
        .{ all, 2 * size - 2, &.{ true, false, true } },
        // Nobody knows how many rows this leaves.
        .{ "WITH x AS (SELECT o_custkey FROM orders WHERE o_orderkey > 9)" ++ twice, 1 << 20, &.{ false, true, false, true } },
        // There is nothing to read again if only one reads it, or if it is worked out.
        .{ "WITH x AS (SELECT o_custkey FROM orders) SELECT o_custkey FROM x", 1 << 20, &.{ false, false } },
        .{ "WITH x AS (SELECT DISTINCT o_custkey FROM orders)" ++ twice, 1 << 20, &.{ false, false } },
    }) |case| {
        const sql, const memory, const again = case;
        errdefer std.debug.print("{s}, {d}\n", .{ sql, memory });
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = undefined;
        const plan = try planOf(arena.allocator(), parse, &programs, sql, memory);
        try t.expectEqual(again.len, plan.attempts.len);
        const last = again.len - 1;
        for (plan.attempts, again, 0..) |attempt, reads_again, i| {
            try t.expectEqual(reads_again, attempt.reads_again);
            const fixed = i > 0 and !(i == 1 and again.len == 4);
            try t.expectEqual(fixed, attempt.budget.fixed);
            try t.expectEqual(@as(usize, if (fixed) 1 else 3), attempt.workers);
            // Whoever may not read again still has somewhere to go, and all of them have the same rows.
            var goes_on = i == last;
            for (attempt.edges) |edge| {
                try t.expect(edge.reason == .capacity and edge.same_rows);
                if (!plan.attempts[edge.target].reads_again or i == last - 1) goes_on = true;
            }
            try t.expect(goes_on);
        }
    }
}

test "plan: whoever may not read a table of WITH again goes on with the next way" {
    const sql = "WITH x AS (SELECT a FROM t) SELECT b, count(*) AS n FROM t " ++
        "WHERE a > (SELECT min(a) AS m FROM x) AND a < (SELECT max(a) AS m FROM x) GROUP BY b ORDER BY n DESC LIMIT 5";
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    var programs: Programs = undefined;
    const plan = try planOf(arena.allocator(), parse, &programs, sql, 1 << 30);
    // The quick way, the usual one, which keeps the table, and the same reading again. All workers count in cells after
    // that, since nobody knows whether it costs little to read twice. Then the same with fixed sizes, and with those reading again.
    const large: ?c.CellsPlan.How = .{ .in_cells = 64 << 20 };
    const small: ?c.CellsPlan.How = .{ .in_cells = 16 << 20 };
    const Sizes = enum { free, fixed };
    const want = [_]struct { Sizes, bool, ?c.CellsPlan.How }{
        .{ .free, false, null },   .{ .free, false, null },   .{ .free, true, null },
        .{ .free, false, large },  .{ .free, false, small },  .{ .fixed, false, null },
        .{ .fixed, false, large }, .{ .fixed, false, small }, .{ .fixed, false, null },
        .{ .fixed, true, null },   .{ .fixed, true, large },  .{ .fixed, true, small },
        .{ .fixed, true, null },
    };
    try t.expectEqual(want.len, plan.attempts.len);
    for (want, plan.attempts, 0..) |one, attempt, i| {
        errdefer std.debug.print("attempt {d}\n", .{i});
        const sizes, const again, const how = one;
        try t.expectEqual(sizes, if (attempt.budget.fixed) Sizes.fixed else .free);
        try t.expectEqual(again, attempt.reads_again);
        const got: ?c.CellsPlan.How = for (attempt.steps) |step| {
            if (step.op == .cells) break step.op.cells.how;
        } else null;
        try t.expectEqual(how, got);
    }
    // Who keeps the table reads it again next, or counts in cells if nobody may do that.
    try t.expectEqualDeep(@as([]const c.Edge, &.{
        .{ .reason = .capacity, .target = 2, .same_rows = true },
        .{ .reason = .capacity, .target = 3 },
        .{ .reason = .capacity, .target = 5, .same_rows = true },
    }), plan.attempts[1].edges);
    // If the cells prove nothing, neither do fewer. The next ones are those with fixed sizes.
    const none: c.Edge = .{ .reason = .proof, .target = 5, .same_rows = true };
    const fixed: c.Edge = .{ .reason = .capacity, .target = 5, .same_rows = true };
    try t.expectEqualDeep(@as([]const c.Edge, &.{ none, .{ .reason = .capacity, .target = 4 }, fixed }), plan.attempts[3].edges);
    try t.expectEqualDeep(@as([]const c.Edge, &.{ none, fixed }), plan.attempts[4].edges);
}

test "plan: a table of WITH is kept first, however large, if a key of a join can fail" {
    // With a filter, whoever reads the table again asks it twice. That isn't what the two forms are compared by.
    inline for (.{ "", " WHERE o_orderkey > 9" }) |filter| {
        const sql = "WITH x AS (SELECT o_custkey FROM orders" ++ filter ++ ") SELECT o_custkey FROM x UNION ALL SELECT o_custkey FROM x " ++
            "UNION ALL SELECT p_partkey FROM part JOIN supplier ON p_partkey = s_suppkey AND CAST(p_name AS INT) = s_nationkey";
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = undefined;
        const plan = try planOf(arena.allocator(), parse, &programs, sql, 1 << 20);
        try t.expect(plan.bound.on_pairs != null);
        try t.expect(!plan.attempts[0].reads_again and !plan.attempts[0].on_pairs);
        try t.expect(plan.attempts[1].reads_again and !plan.attempts[1].budget.fixed);
    }
}

test "plan: whoever reads a table of WITH again leaves out the columns that only others look at" {
    const x = "WITH x AS (SELECT a, b, d FROM t WHERE d > 0) ";
    for ([_]struct { []const u8, []const []const usize }{
        // By the order of the reads: the columns of `t` that aren't read there. It has a, b and d here.
        .{ x ++ "SELECT a FROM x UNION ALL SELECT a FROM x WHERE b = 'x'", &.{ &.{1}, &.{} } },
        .{ x ++ "SELECT p.a, length(p.b) AS l FROM x p JOIN (SELECT a, count(*) AS n FROM x GROUP BY a) q ON p.a = q.a", &.{ &.{1}, &.{} } },
        // What only the rest of a join's condition asks for is looked at too.
        .{
            x ++ "SELECT p.a FROM x p JOIN (SELECT a, min(b) AS m FROM x GROUP BY a) q ON p.a = q.a AND p.b < q.m",
            &.{ &.{}, &.{} },
        },
        .{ x ++ "SELECT count(*) AS n FROM x UNION ALL SELECT min(a) AS n FROM x WHERE b = 'x'", &.{ &.{ 0, 1 }, &.{} } },
        .{ x ++ "SELECT a FROM (SELECT a, b FROM x) UNION ALL SELECT a FROM (SELECT * FROM x ORDER BY b, d LIMIT 3)", &.{ &.{1}, &.{} } },
        // The filter is asked wherever the table is read. A value that is worked out for nobody needs its columns too.
        .{ x ++ "SELECT a FROM (SELECT a, length(b) AS l FROM x) UNION ALL SELECT a FROM x WHERE a > 1", &.{ &.{}, &.{1} } },
    }) |case| {
        const sql, const left_out = case;
        errdefer std.debug.print("{s}\n", .{sql});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = undefined;
        const plan = try planOf(arena.allocator(), parse, &programs, sql, 1 << 20);
        try t.expect(plan.attempts[plan.attempts.len - 1].reads_again);
        for (plan.attempts) |attempt| {
            var n: usize = 0;
            for (attempt.steps) |step| if (step.op == .read) {
                const read = step.op.read;
                defer n += 1;
                const want: []const usize = if (attempt.reads_again) left_out[n] else &.{};
                try t.expectEqual(want.len, read.unread.len);
                for (want, read.unread) |slot, column| try t.expect(read.columns[slot].reads(column));
            };
            try t.expectEqual(@as(usize, if (attempt.reads_again) 2 else 1), n);
        }
    }
}

test "plan: whoever reads a table of WITH again tells the read no more than where the table is kept" {
    // Else only one of the two would believe a wrong footer, and memory would decide between their answers.
    for ([_][]const u8{
        "WITH x AS (SELECT a, b, d FROM t WHERE d > 0) " ++
            "SELECT a FROM x WHERE a > 5 UNION ALL SELECT a FROM x WHERE b = 'x'",
        "WITH x AS (SELECT a FROM t) SELECT x.a FROM x JOIN dim ON x.a = dim.k UNION ALL SELECT a FROM x",
        "WITH x AS (SELECT a FROM t) SELECT a FROM x WHERE a IN (SELECT k FROM dim) UNION ALL SELECT a FROM x",
        "WITH x AS (SELECT a, b FROM t) SELECT b, count(*) AS n FROM x GROUP BY b " ++
            "UNION ALL SELECT b, count(*) AS n FROM x WHERE a > 3 GROUP BY b",
        "WITH x AS (SELECT a FROM t) SELECT a FROM x WHERE a > (SELECT min(a) AS m FROM x) ORDER BY a LIMIT 3",
        "WITH x AS (SELECT * FROM t) SELECT * FROM x WHERE (SELECT min(a) AS m FROM x) > 3",
        "WITH x AS (SELECT a, b FROM t WHERE a > 1), y AS (SELECT a FROM x WHERE b = 'x') " ++
            "SELECT a FROM y WHERE a > 5 UNION ALL SELECT a FROM y UNION ALL SELECT a FROM x WHERE a < 5",
    }) |sql| {
        errdefer std.debug.print("in {s}\n", .{sql});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const written = try bind.bind(arena.allocator(), &programs, .{ .describe = describe }, sql, .{});
        const bound = try joins.ordered(arena.allocator(), &programs, written);
        const settings: choose.Settings = .{ .workers = 3, .memory = 1 << 20, .copies = true };
        const plan = try choose.choose(arena.allocator(), &bound, &programs, settings);
        try t.expectEqual(4, plan.attempts.len);
        var reads: [4]usize = @splat(0);
        var kept: c.Step = undefined;
        for (plan.attempts, &reads, 0..) |attempt, *n, i| {
            try t.expectEqual(i % 2 == 1, attempt.reads_again);
            for (attempt.steps) |step| if (step.op == .read) {
                const source = bound.sources[step.op.read.source.index()];
                if (!std.mem.eql(u8, source.name, "t")) continue;
                n.* += 1;
                if (!attempt.reads_again) {
                    kept = step;
                    continue;
                }
                var again = step;
                again.op.read.unread = &.{}; // that is about columns, which no footer decides
                try t.expectEqualDeep(kept, again);
            };
        }
        for (reads, 0..) |n, i| try t.expect(if (i % 2 == 1) n > 1 else n == 1);
    }
}

test "plan: a form of SQL that says something in another way means the same" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    for ([_][2][]const u8{
        .{ "SELECT a FROM t ORDER BY a OFFSET 2 LIMIT 3", "SELECT a FROM t ORDER BY a LIMIT 3 OFFSET 2" },
        .{ "SELECT a offset FROM t offset OFFSET 1", "SELECT a AS \"offset\" FROM t AS \"offset\" OFFSET 1" },
        .{ "SELECT sum(a,) AS s FROM t WHERE a IN (1, 2,)", "SELECT sum(a) AS s FROM t WHERE a IN (1, 2)" },
        .{
            "SELECT a FROM t WHERE NOT (EXISTS (SELECT 1 FROM dim WHERE k = t.a) OR b = 'x')",
            "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM dim WHERE k = t.a) AND NOT b = 'x'",
        },
        .{
            "SELECT a FROM t WHERE NOT (a NOT IN (SELECT k FROM dim) OR NOT EXISTS (SELECT 1 FROM far WHERE far.a = t.a))",
            "SELECT a FROM t WHERE NOT a NOT IN (SELECT k FROM dim) AND EXISTS (SELECT 1 FROM far WHERE far.a = t.a)",
        },
        // Stars
        .{ "SELECT * EXCLUDE (A, d,) FROM t", "SELECT b, f FROM t" },
        .{ "SELECT a, * EXCLUDE a FROM t", "SELECT a, b, d, f FROM t" },
        .{
            "SELECT x.* EXCLUDE (x.a, b), k FROM t x JOIN dim ON x.a = dim.k",
            "SELECT x.d, x.f, k FROM t x JOIN dim ON x.a = dim.k",
        },
        .{
            "SELECT * EXCLUDE (a, b) FROM t JOIN far USING (a)",
            "SELECT t.d, t.f, far.d AS d_1, far.f AS f_1 FROM t JOIN far USING (a)",
        },
        .{ "SELECT COLUMNS('^[ab]$'), 1 AS one FROM t", "SELECT a, b, 1 AS one FROM t" },
        .{ "SELECT max(COLUMNS(* EXCLUDE (b, f))) + 1 FROM t", "SELECT max(a) + 1 AS a, max(d) + 1 AS d FROM t" },
        .{ "SELECT b, max(columns('(?i)^A')) FROM t GROUP BY b", "SELECT b, max(a) AS a FROM t GROUP BY b" },
        .{ "SELECT COLUMNS('^d$') + 1 AS more FROM t ORDER BY more", "SELECT d + 1 AS more FROM t ORDER BY more" },
        .{
            \\SELECT COLUMNS('^x') FROM (SELECT a AS "x""""y" FROM t) AS s
            ,
            \\SELECT "x""""y" FROM (SELECT a AS "x""""y" FROM t) AS s
        },
        .{ "SELECT COLUMNS('^a$'), 'COLUMNS(*)' AS b FROM t", "SELECT a, 'COLUMNS(*)' AS b FROM t" },
        // One SELECT in parentheses keeps what belongs to it.
        .{ "(SELECT a FROM t) UNION ALL (SELECT k FROM dim)", "SELECT a FROM t UNION ALL SELECT k FROM dim" },
        .{ "(SELECT a FROM t) ORDER BY a LIMIT 1", "SELECT * FROM (SELECT a FROM t) ORDER BY a LIMIT 1" },
        .{
            "(SELECT a FROM t LIMIT 1) UNION ALL (SELECT k FROM dim)",
            "SELECT * FROM (SELECT a FROM t LIMIT 1) UNION ALL SELECT k FROM dim",
        },
        .{
            "SELECT a FROM t UNION ALL (SELECT k FROM dim ORDER BY k LIMIT 1) ORDER BY a LIMIT 2",
            "SELECT * FROM (SELECT a FROM t UNION ALL SELECT * FROM (SELECT k FROM dim ORDER BY k LIMIT 1)) ORDER BY a LIMIT 2",
        },
        .{
            "SELECT a FROM t UNION ALL (SELECT k FROM dim UNION ALL SELECT a FROM far)",
            "SELECT a FROM t UNION ALL SELECT k FROM dim UNION ALL SELECT a FROM far",
        },
        .{
            "(WITH x AS (SELECT a FROM t WHERE a > 1) SELECT a FROM x) UNION ALL (SELECT k FROM dim)",
            "SELECT * FROM (SELECT a FROM (SELECT a FROM t WHERE a > 1) x) UNION ALL SELECT k FROM dim",
        },
        .{
            "WITH x AS (SELECT a FROM t) (SELECT a FROM x) UNION ALL (SELECT a FROM x)",
            "WITH x AS (SELECT a FROM t) SELECT a FROM x UNION ALL SELECT a FROM x",
        },
    }) |pair| {
        errdefer std.debug.print("{s}\n", .{pair[0]});
        try expect(pair[0], .{}, try explained(arena.allocator(), parse, pair[1], .{}));
    }
}

test "plan: a form of SQL that can't be run says which one it is" {
    for ([_]struct { []const u8, anyerror, []const u8 }{
        .{ "SELECT DISTINCT ON (a) a, b FROM t", error.DistinctNotSupported, "DISTINCT ON" },
        .{ "SELECT string_agg(DISTINCT b) FROM t", error.DistinctNotSupported, "string_agg does not support DISTINCT" },
        .{ "SELECT median(DISTINCT a) FROM t", error.DistinctNotSupported, "median does not support DISTINCT" },
        .{ "SELECT var_samp(DISTINCT d) FROM t", error.DistinctNotSupported, "var_samp does not support DISTINCT" },
        .{ "SELECT arg_min(DISTINCT a, d) FROM t", error.DistinctNotSupported, "arg_min does not support DISTINCT" },
        .{ "SELECT arg_max(DISTINCT a, d) FROM t", error.DistinctNotSupported, "arg_max does not support DISTINCT" },
        .{ "SELECT approx_count_distinct(DISTINCT a) FROM t", error.DistinctNotSupported, "approx_count_distinct does not support DISTINCT" },
        .{ "SELECT a FROM t WHERE a IS DISTINCT FROM 1", error.BadOperator, "IS DISTINCT FROM" },
        .{ "SELECT a FROM t WHERE a IS NOT DISTINCT FROM 1", error.BadOperator, "IS NOT DISTINCT FROM" },
        .{ "WITH RECURSIVE x AS (SELECT a FROM t) SELECT a FROM x", error.CteRecursive, "WITH RECURSIVE" },
        .{ "SELECT a FROM t LIMIT -1", error.LimitNotSupported, "LIMIT and OFFSET" },
        .{ "SELECT a FROM t LIMIT 1 + 1", error.LimitNotSupported, "LIMIT and OFFSET" },
        .{ "SELECT a FROM (SELECT a FROM t LIMIT 1 OFFSET a) AS s", error.LimitNotSupported, "LIMIT and OFFSET" },
        .{ "SELECT x.v FROM t, LATERAL (SELECT t.a AS v FROM dim) x", error.LateralNotSupported, "LATERAL" },
        .{ "SELECT a FROM t INTERSECT ALL SELECT a FROM t", error.SetOperationAll, "INTERSECT ALL" },
        .{ "SELECT a FROM t UNION BY NAME SELECT a FROM t", error.SetOperationByName, "UNION BY NAME" },
        .{ "SELECT a FROM t UNION ALL BY NAME SELECT a FROM t", error.SetOperationByName, "UNION BY NAME" },
        .{ "SELECT ROLLUP(a) AS r FROM t", error.UnsupportedQuery, "ROLLUP" },
        .{ "SELECT a FROM t GROUP BY a HAVING CUBE(a) > 0", error.UnsupportedQuery, "CUBE" },
        .{ "SELECT count(*) AS n FROM t GROUP BY ROLLUP (a, CUBE (b))", error.GroupingSetsNesting, "but not here" },
        .{ "SELECT count(*) AS n FROM t GROUP BY ROLLUP ()", error.SqlParseError, "needs at least one key" },
        .{ "SELECT count(*) AS n FROM t GROUP BY CUBE (a, b, d, f, a + 1, a + 2, a + 3)", error.GroupingSetsTooMany, "at most 64 grouping sets" },
        .{ "SELECT GROUPING(b) AS g FROM t GROUP BY ROLLUP (a)", error.GroupingSetsGrouping, "GROUPING takes keys" },
        .{ "SELECT b FROM t GROUP BY ROLLUP (a)", error.ColumnMustBeGrouped, "column 'b' must be in the GROUP BY list" },
        .{ "SELECT * REPLACE (a + 1 AS a) FROM t", error.UnsupportedQuery, "REPLACE" },
        .{ "SELECT * EXCLUDE a RENAME (b AS c) FROM t", error.UnsupportedQuery, "RENAME" },
        .{ "SELECT * EXCLUDE (t.a) FROM t JOIN far USING (a)", error.UnsupportedQuery, "EXCLUDE of one table's column that USING joins" },
        .{ "SELECT * EXCLUDE (far.a) FROM t JOIN far USING (a)", error.UnsupportedQuery, "EXCLUDE of one table's column that USING joins" },
        .{ "SELECT * EXCLUDE (a, nope) FROM t", error.ColumnsExcludeMissing, "a column in the EXCLUDE list is not found: nope" },
        .{ "SELECT x.* EXCLUDE (k) FROM t x JOIN dim ON x.a = k", error.ColumnsExcludeMissing, "is not found: k" },
        .{ "SELECT * EXCLUDE (a, b, d, f) FROM t", error.ColumnsNoMatch, "no column is left" },
        .{ "SELECT COLUMNS(* EXCLUDE (nope)) FROM t", error.ColumnsExcludeMissing, "is not found: nope" },
        .{ "SELECT COLUMNS('^z') FROM t", error.ColumnsNoMatch, "no column matches COLUMNS(...)" },
        .{ "SELECT COLUMNS('(') FROM t", error.InvalidRegex, "" },
        .{ "SELECT max(COLUMNS('^a')) + min(COLUMNS('^a')) FROM t", error.ColumnsNotSupported, "once in each" },
        .{ "SELECT max(COLUMNS(['a', 'b'])) FROM t", error.ColumnsNotSupported, "COLUMNS(...) is supported" },
        .{ "SELECT COLUMNS(* RENAME (a AS c)) FROM t", error.ColumnsNotSupported, "COLUMNS(...) is supported" },
        .{ "SELECT a FROM t WHERE COLUMNS(*) > 0", error.ColumnsNotSupported, "COLUMNS(...) is supported" },
        .{ "SELECT a FROM t ORDER BY COLUMNS('^a')", error.ColumnsNotSupported, "COLUMNS(...) is supported" },
        .{ "SELECT count(* EXCLUDE a) FROM t", error.SqlParseError, "" },
        .{ "SELECT max(COLUMNS('^[ad]$')) AS m FROM t", error.DuplicateOutputColumn, "" },
        // The two conditions aren't the same, so the second isn't answered with the first.
        .{ "SELECT a FROM t WHERE NOT (a IS NULL) AND d > 0 OR (NOT a) IS NULL AND d < 9", error.UnexpectedChar, "" },
        .{ "SELECT count(*) FILTER (WHERE NOT (a IS NULL)) AS n, count(*) FILTER (WHERE (NOT a) IS NULL) AS m FROM t", error.UnexpectedChar, "" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        const diag = try refusal(case[0], case[1]);
        if (case[2].len == 0) continue;
        const said = switch (diag.detail) {
            .refused, .unsupported => |text| text,
            else => return error.NoReason,
        };
        try t.expect(std.mem.indexOf(u8, said.get(), case[2]) != null);
    }
}

test "plan: what is said about an expression is what is wrong with it" {
    for ([_]struct { []const u8, anyerror, []const u8 }{
        .{ "SELECT yeer(a) FROM t", error.UnknownFunction, "zpq has no function yeer" },
        .{ "SELECT a FROM t WHERE abs(yeer(a)) > 1", error.UnknownFunction, "zpq has no function yeer" },
        .{ "SELECT a FROM t WHERE isinf(d)", error.UnknownFunction, "zpq has no function isinf" },
        .{ "SELECT a FROM t WHERE foo(d)", error.UnknownFunction, "zpq has no function foo" },
        .{ "SELECT sum(CASE WHEN isinf(d) THEN 1 ELSE 0 END) AS n FROM t", error.UnknownFunction, "zpq has no function isinf" },
        .{ "SELECT jaccard_similarity([1.0,2.0],[2.0,1.0]) AS x FROM t", error.UnknownFunction, "zpq has no function jaccard_similarity" },
        .{ "SELECT row_number() FROM t", error.WindowNotSupported, "row_number is a window function and needs OVER (...)" },
        .{ "SELECT lag(a) FROM t", error.WindowNotSupported, "lag is a window function and needs OVER (...)" },
        .{ "SELECT sum(yeer(a)) AS s FROM t", error.UnknownFunction, "zpq has no function yeer" },
        .{ "SELECT a::TINYINT2 AS x FROM t", error.UnknownFunction, "zpq has no CAST to TINYINT2" },
        .{ "SELECT a = b FROM t", error.UnexpectedChar, "`a = b` is a condition" },
        .{ "SELECT a IS NULL AS x FROM t", error.UnexpectedChar, "`a IS NULL` is a condition" },
        .{ "SELECT CASE WHEN a = 1 THEN a > 2 ELSE FALSE END AS x FROM t", error.UnexpectedChar, "`a > 2` is a condition" },
        .{ "SELECT a FROM t WHERE sum(a) > 1", error.AggregateInWhere, "aggregates are not allowed in WHERE" },
        .{ "SELECT * FROM t GROUP BY ALL", error.ColumnMustBeGrouped, "GROUP BY ALL can't have SELECT *" },
        .{ "SELECT 1 AS one, count(*) AS n FROM t GROUP BY ALL", error.MixedSelectNotSupported, "a constant beside an aggregate" },
        .{ "WITH x AS (SELECT a FROM t), X AS (SELECT b FROM t) SELECT * FROM x", error.CteDuplicate, "two CTEs of one WITH have the same name" },
        .{ "SELECT * FROM read_parquet('t.parquet')", error.UnsupportedQuery, "and not by read_parquet(...)" },
        .{ "SELECT 1", error.UnsupportedQuery, "a SELECT needs a FROM" },
        .{ "SELECT t.a FROM t FULL JOIN far ON t.a = far.a", error.UnsupportedJoin, "zpq has no FULL JOIN" },
        .{ "SELECT t.a FROM t NATURAL JOIN far", error.UnsupportedJoin, "zpq has no NATURAL JOIN; name the columns" },
        .{ "SELECT t.a FROM t RIGHT JOIN far USING (a)", error.UnsupportedJoin, "write the condition with ON" },
        .{ "SELECT quantile_cont(a, 2) FROM t", error.UnsupportedAggType, "has to be a number from 0 to 1" },
        .{ "SELECT string_agg(b, a) FROM t", error.UnsupportedAggType, "separator of string_agg has to be a text" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        const diag = try refusal(case[0], case[1]);
        try t.expect(diag.detail == .refused);
        try t.expect(std.mem.indexOf(u8, diag.detail.refused.get(), case[2]) != null);
    }
    // An alias is asked for only where one helps.
    _ = try refusal("SELECT CASE WHEN a > 1 THEN 1 ELSE 0 END, b FROM t", error.SelectAliasRequired);
}

test "plan: a part of a query that nobody reads is refused by its name" {
    for ([_][2][]const u8{
        .{ "SELECT a FROM main.t", "SCHEMA" },
        .{ "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM t AS s WHERE s.a = t.a HAVING count(*) > 2)", "HAVING" },
        .{
            "SELECT a FROM t WHERE EXISTS (SELECT count(*) FROM t AS s WHERE s.a = t.a)",
            "an expression in the SELECT list of EXISTS",
        },
    }) |case| {
        const said = try refusal(case[0], error.UnsupportedQuery);
        try t.expectEqualStrings(case[1], said.detail.unsupported.get());
    }
}

test "plan: every attempt leads to those with fixed sizes, and only the same reads can go on after rows that are out" {
    const E = c.Edge;
    const usual: []const []const E = &.{ &.{.{ .reason = .capacity, .target = 1, .same_rows = true }}, &.{} };
    const quick: []const []const E = &.{
        &.{
            .{ .reason = .proof, .target = 1, .same_rows = true },
            .{ .reason = .capacity, .target = 1 },
            .{ .reason = .capacity, .target = 2, .same_rows = true },
        },
        &.{.{ .reason = .capacity, .target = 2, .same_rows = true }},
        &.{
            .{ .reason = .proof, .target = 3, .same_rows = true },
            .{ .reason = .capacity, .target = 3, .same_rows = true },
        },
        &.{},
    };
    // Neither the way by cells nor the one by candidates asks the footers anything about the keys, so their rows are
    // those of the usual one. That can go on even if they prove nothing after an earlier one has handed out some.
    // If there may be many rows, there is a second with fewer cells, and everything that ends the first leads there.
    const counted: []const []const E = &.{
        &.{.{ .reason = .capacity, .target = 1, .same_rows = true }},
        &.{
            .{ .reason = .proof, .target = 2, .same_rows = true },
            .{ .reason = .capacity, .target = 2, .same_rows = true },
        },
        &.{
            .{ .reason = .proof, .target = 3, .same_rows = true },
            .{ .reason = .capacity, .target = 3, .same_rows = true },
        },
        &.{},
    };
    const both: []const []const E = &.{
        quick[0],
        quick[1],
        quick[2],
        &.{
            .{ .reason = .proof, .target = 4, .same_rows = true },
            .{ .reason = .capacity, .target = 4, .same_rows = true },
        },
        &.{.{ .reason = .capacity, .target = 5, .same_rows = true }},
        &.{},
    };
    const both_of_many: []const []const E = &.{
        quick[0],
        quick[1],
        quick[2],
        both[3],
        &.{
            .{ .reason = .proof, .target = 5, .same_rows = true },
            .{ .reason = .capacity, .target = 5, .same_rows = true },
        },
        &.{},
    };
    // Where the dictionaries say that it is as well to count all at once, that comes first.
    const at_once: []const []const E = &.{
        &.{.{ .reason = .capacity, .target = 1, .same_rows = true }},
        &.{
            .{ .reason = .proof, .target = 2, .same_rows = true },
            .{ .reason = .capacity, .target = 2, .same_rows = true },
        },
        &.{
            .{ .reason = .proof, .target = 3, .same_rows = true },
            .{ .reason = .capacity, .target = 3, .same_rows = true },
        },
        &.{.{ .reason = .capacity, .target = 4, .same_rows = true }},
        &.{},
    };
    // Where it costs little to read twice, all groups are made only if that takes less. Otherwise their rows are
    // counted by all workers before.
    const twice: []const []const E = &.{
        &.{
            .{ .reason = .proof, .target = 1, .same_rows = true },
            .{ .reason = .capacity, .target = 1 },
            .{ .reason = .capacity, .target = 3, .same_rows = true },
        },
        &.{
            .{ .reason = .proof, .target = 2, .same_rows = true },
            .{ .reason = .capacity, .target = 2 },
            .{ .reason = .capacity, .target = 3, .same_rows = true },
        },
        &.{.{ .reason = .capacity, .target = 3, .same_rows = true }},
        &.{
            .{ .reason = .proof, .target = 4, .same_rows = true },
            .{ .reason = .capacity, .target = 4, .same_rows = true },
        },
        &.{
            .{ .reason = .proof, .target = 5, .same_rows = true },
            .{ .reason = .capacity, .target = 5, .same_rows = true },
        },
        &.{},
    };
    // With little memory a look at the candidates still comes before a look at all keys.
    const twice_both: []const []const E = &.{
        twice[0],
        twice[1],
        twice[2],
        twice[3],
        twice[4],
        &.{
            .{ .reason = .proof, .target = 6, .same_rows = true },
            .{ .reason = .capacity, .target = 6, .same_rows = true },
        },
        &.{},
    };
    // Where the footers may decide which groups there are, too little memory doesn't lead to a way that asks no footer.
    const first: []const []const E = &.{
        &.{ .{ .reason = .proof, .target = 1 }, .{ .reason = .capacity, .target = 2, .same_rows = true } },
        &.{.{ .reason = .capacity, .target = 3, .same_rows = true }},
        &.{.{ .reason = .proof, .target = 3 }},
        &.{},
    };
    // If there can be too little memory, all workers count in cells as well: after they couldn't write down the rows, but
    // before the usual way, or after it where it costs much to read twice. If the cells prove nothing, all the others
    // with cells that come before those with fixed sizes are left out.
    const both_of_many_limited: []const []const E = &.{
        &.{
            .{ .reason = .proof, .target = 1, .same_rows = true },
            .{ .reason = .capacity, .target = 1 },
            .{ .reason = .capacity, .target = 4, .same_rows = true },
        },
        &.{ .{ .reason = .capacity, .target = 2 }, .{ .reason = .capacity, .target = 4, .same_rows = true } },
        &.{
            .{ .reason = .proof, .target = 4, .same_rows = true },
            .{ .reason = .capacity, .target = 3 },
            .{ .reason = .capacity, .target = 4, .same_rows = true },
        },
        &.{ .{ .reason = .proof, .target = 4, .same_rows = true }, .{ .reason = .capacity, .target = 4, .same_rows = true } },
        &.{ .{ .reason = .proof, .target = 5, .same_rows = true }, .{ .reason = .capacity, .target = 5, .same_rows = true } },
        &.{ .{ .reason = .proof, .target = 6, .same_rows = true }, .{ .reason = .capacity, .target = 6, .same_rows = true } },
        &.{ .{ .reason = .proof, .target = 7, .same_rows = true }, .{ .reason = .capacity, .target = 7, .same_rows = true } },
        &.{},
    };
    const at_once_limited: []const []const E = &.{
        &.{ .{ .reason = .capacity, .target = 1 }, .{ .reason = .capacity, .target = 2, .same_rows = true } },
        &.{ .{ .reason = .proof, .target = 2, .same_rows = true }, .{ .reason = .capacity, .target = 2, .same_rows = true } },
        &.{ .{ .reason = .proof, .target = 3, .same_rows = true }, .{ .reason = .capacity, .target = 3, .same_rows = true } },
        &.{ .{ .reason = .proof, .target = 4, .same_rows = true }, .{ .reason = .capacity, .target = 4, .same_rows = true } },
        &.{.{ .reason = .capacity, .target = 5, .same_rows = true }},
        &.{},
    };
    const both_limited: []const []const E = &.{
        &.{
            .{ .reason = .proof, .target = 1, .same_rows = true },
            .{ .reason = .capacity, .target = 1 },
            .{ .reason = .capacity, .target = 3, .same_rows = true },
        },
        &.{ .{ .reason = .capacity, .target = 2 }, .{ .reason = .capacity, .target = 3, .same_rows = true } },
        &.{ .{ .reason = .proof, .target = 3, .same_rows = true }, .{ .reason = .capacity, .target = 3, .same_rows = true } },
        &.{ .{ .reason = .proof, .target = 4, .same_rows = true }, .{ .reason = .capacity, .target = 4, .same_rows = true } },
        &.{ .{ .reason = .proof, .target = 5, .same_rows = true }, .{ .reason = .capacity, .target = 5, .same_rows = true } },
        &.{.{ .reason = .capacity, .target = 6, .same_rows = true }},
        &.{},
    };
    const twice_both_limited: []const []const E = &.{
        &.{
            .{ .reason = .proof, .target = 1, .same_rows = true },
            .{ .reason = .capacity, .target = 1 },
            .{ .reason = .capacity, .target = 4, .same_rows = true },
        },
        &.{
            .{ .reason = .proof, .target = 2, .same_rows = true },
            .{ .reason = .capacity, .target = 2 },
            .{ .reason = .capacity, .target = 4, .same_rows = true },
        },
        &.{
            .{ .reason = .proof, .target = 3, .same_rows = true },
            .{ .reason = .capacity, .target = 3 },
            .{ .reason = .capacity, .target = 4, .same_rows = true },
        },
        &.{.{ .reason = .capacity, .target = 4, .same_rows = true }},
        &.{ .{ .reason = .proof, .target = 5, .same_rows = true }, .{ .reason = .capacity, .target = 5, .same_rows = true } },
        &.{ .{ .reason = .proof, .target = 6, .same_rows = true }, .{ .reason = .capacity, .target = 6, .same_rows = true } },
        &.{ .{ .reason = .proof, .target = 7, .same_rows = true }, .{ .reason = .capacity, .target = 7, .same_rows = true } },
        &.{},
    };
    const twice_limited: []const []const E = &.{
        &.{
            .{ .reason = .proof, .target = 1, .same_rows = true },
            .{ .reason = .capacity, .target = 1 },
            .{ .reason = .capacity, .target = 4, .same_rows = true },
        },
        &.{
            .{ .reason = .proof, .target = 2, .same_rows = true },
            .{ .reason = .capacity, .target = 2 },
            .{ .reason = .capacity, .target = 4, .same_rows = true },
        },
        &.{
            .{ .reason = .proof, .target = 3, .same_rows = true },
            .{ .reason = .capacity, .target = 3 },
            .{ .reason = .capacity, .target = 4, .same_rows = true },
        },
        &.{.{ .reason = .capacity, .target = 4, .same_rows = true }},
        &.{ .{ .reason = .proof, .target = 5, .same_rows = true }, .{ .reason = .capacity, .target = 5, .same_rows = true } },
        &.{ .{ .reason = .proof, .target = 6, .same_rows = true }, .{ .reason = .capacity, .target = 6, .same_rows = true } },
        &.{},
    };
    const counted_limited: []const []const E = &.{
        &.{ .{ .reason = .capacity, .target = 1 }, .{ .reason = .capacity, .target = 3, .same_rows = true } },
        &.{
            .{ .reason = .proof, .target = 3, .same_rows = true },
            .{ .reason = .capacity, .target = 2 },
            .{ .reason = .capacity, .target = 3, .same_rows = true },
        },
        &.{ .{ .reason = .proof, .target = 3, .same_rows = true }, .{ .reason = .capacity, .target = 3, .same_rows = true } },
        &.{ .{ .reason = .proof, .target = 4, .same_rows = true }, .{ .reason = .capacity, .target = 4, .same_rows = true } },
        &.{ .{ .reason = .proof, .target = 5, .same_rows = true }, .{ .reason = .capacity, .target = 5, .same_rows = true } },
        &.{},
    };
    // For each query, what there is without a limit and with one, and how many of those have free sizes.
    const Ways = struct { usize, []const []const E };
    for ([_]struct { []const u8, Ways, Ways }{
        .{ "SELECT a FROM t WHERE b = 'x'", .{ 1, usual }, .{ 1, usual } },
        .{ "SELECT t.a FROM t JOIN dim ON t.a = dim.k ORDER BY t.a", .{ 1, usual }, .{ 1, usual } },
        .{ "SELECT x.b, count(*) FROM t AS x LEFT JOIN dim ON x.a = dim.k GROUP BY 1 ORDER BY 2 DESC LIMIT 5", .{ 2, quick }, .{ 2, quick } },
        .{ "SELECT b, count(*) AS n FROM t GROUP BY b ORDER BY n DESC LIMIT 5", .{ 2, both_of_many }, .{ 4, both_of_many_limited } },
        // Of a table that is far away, the one before the last still reads ahead.
        .{ "SELECT name, count(*) AS n FROM coded_far GROUP BY name ORDER BY n DESC LIMIT 5", .{ 1, at_once }, .{ 2, at_once_limited } },
        .{ "SELECT other, count(*) AS n FROM coded_far GROUP BY other ORDER BY n DESC LIMIT 5", .{ 2, both }, .{ 3, both_limited } },
        .{ "SELECT name, count(*) AS n FROM coded GROUP BY name ORDER BY n DESC LIMIT 5", .{ 3, twice_both }, .{ 4, twice_both_limited } },
        .{ "SELECT other, count(*) AS n FROM coded GROUP BY other ORDER BY n DESC LIMIT 5", .{ 3, twice_both }, .{ 4, twice_both_limited } },
        .{ "SELECT o_custkey, count(*), min(o_orderkey) FROM orders GROUP BY 1 ORDER BY 2 DESC LIMIT 5", .{ 3, twice }, .{ 4, twice_limited } },
        .{ "SELECT a, count(*) AS n, min(d) AS m FROM t GROUP BY a ORDER BY n DESC LIMIT 5", .{ 1, counted }, .{ 3, counted_limited } },
        .{ "SELECT a FROM t ORDER BY a LIMIT 5", .{ 1, usual }, .{ 1, usual } }, // where a best-first read stops is just as certain
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a ORDER BY a LIMIT 5", .{ 2, first }, .{ 2, first } },
    }) |case| for ([_]choose.Settings{
        .{ .workers = 3, .memory = 1 << 30 },
        .{ .workers = 1, .memory = 1 << 30 },
        .{ .workers = 3 },
        .{ .workers = 1 },
    }) |settings| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const written = try bind.bind(arena.allocator(), &programs, .{ .describe = describe }, case[0], .{});
        const bound = try joins.ordered(arena.allocator(), &programs, written);
        const plan = try choose.choose(arena.allocator(), &bound, &programs, settings);
        const free, const want = if (settings.memory == null) case[1] else case[2];
        // With one worker and no limit there is nothing that could go better another time.
        const once = settings.workers == 1 and settings.memory == null;
        try t.expectEqual(if (once) free else want.len, plan.attempts.len);
        for (plan.attempts, 0..) |attempt, i| {
            const fixed = i >= free;
            try t.expectEqual(fixed, attempt.budget.fixed);
            try t.expectEqual(if (fixed) 1 else settings.workers, attempt.workers);
            if (!once) try t.expectEqualDeep(want[i], attempt.edges);
        }
    };
}

test "plan: the last attempt asks a store for one row group at a time, and as much at every limit" {
    for ([_]?usize{ null, 64 << 10, 1 << 30 }) |memory| for ([_]usize{ 1, 8 }) |workers| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const written = try bind.bind(arena.allocator(), &programs, .{ .describe = describe }, "SELECT a FROM far", .{});
        const bound = try joins.ordered(arena.allocator(), &programs, written);
        const plan = try choose.choose(arena.allocator(), &bound, &programs, .{ .workers = workers, .memory = memory });
        // The one before it has the same small sizes, but reads ahead like the first.
        const sizes: []const bool = if (workers == 1 and memory == null) &.{false} else &.{ false, true, true };
        try t.expectEqual(sizes.len, plan.attempts.len);
        for (plan.attempts, sizes, 0..) |attempt, fixed, i| {
            const window = attempt.steps[0].op.read.window;
            try t.expectEqual(fixed, attempt.budget.fixed);
            if (i == 2) {
                try t.expectEqual(c.Window{ .jobs = 0, .segments = 1, .bytes = 1 << 20 }, window);
            } else {
                try t.expect(window.jobs >= 8 and window.jobs <= 64);
                try t.expect(window.segments > attempt.workers and window.bytes >= 1 << 20);
            }
        }
        const said = try explained(arena.allocator(), parse, "SELECT a FROM far", .{ .workers = workers, .memory = memory });
        try t.expectEqual(sizes.len / 2, std.mem.count(u8, said, "with the smallest sizes, reading ahead, 1 worker"));
    };
}

test "plan: a store is asked for as much at once as the memory allows, and the workers have no say in it" {
    const mib = 1 << 20;
    const Case = struct { memory: ?usize, far: choose.Settings.Far, bytes: usize, part: usize, jobs: usize = 64 };
    for ([_]Case{
        .{ .memory = 1, .far = .{}, .bytes = mib, .part = mib, .jobs = 8 },
        .{ .memory = 40 * mib, .far = .{}, .bytes = 20 * mib, .part = mib, .jobs = 20 },
        .{ .memory = 200 * mib, .far = .{}, .bytes = 64 * mib, .part = mib },
        .{ .memory = 1024 * mib, .far = .{}, .bytes = 256 * mib, .part = 4 * mib },
        .{ .memory = 8192 * mib, .far = .{}, .bytes = 2048 * mib, .part = 8 * mib },
        // Without a limit the machine's memory is one.
        .{ .memory = null, .far = .{ .memory = 1024 * mib }, .bytes = 256 * mib, .part = 4 * mib },
        .{ .memory = 1024 * mib, .far = .{ .memory = 200 * mib }, .bytes = 64 * mib, .part = mib },
        // Whoever says how much gets that much.
        .{ .memory = 1024 * mib, .far = .{ .window = 5000 }, .bytes = 5000, .part = mib, .jobs = 8 },
        .{ .memory = 1024 * mib, .far = .{ .requests = 5 }, .bytes = 256 * mib, .part = 8 * mib, .jobs = 5 },
        .{ .memory = 1, .far = .{ .requests = 5 }, .bytes = mib, .part = mib, .jobs = 5 },
        .{ .memory = 1, .far = .{ .requests = 50, .exactly = true }, .bytes = mib, .part = mib, .jobs = 50 },
    }) |case| for ([_]usize{ 1, 8 }) |workers| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const catalog: bind.Catalog = .{ .describe = describe };
        const written = try bind.bind(arena.allocator(), &programs, catalog, "SELECT a FROM far", .{});
        const bound = try joins.ordered(arena.allocator(), &programs, written);
        const settings: choose.Settings = .{ .workers = workers, .memory = case.memory, .far = case.far };
        const plan = try choose.choose(arena.allocator(), &bound, &programs, settings);
        try t.expectEqual(c.Window{
            .bytes = case.bytes,
            .segments = workers + case.jobs,
            .jobs = case.jobs,
            .part = case.part,
        }, plan.attempts[0].steps[0].op.read.window);
    };
}

test "plan: a read is told how many rows may be enough only if a LIMIT without an order takes its own" {
    const W = c.ReadPlan.Wanted;
    // For each read, in the order of the steps.
    for ([_]struct { []const u8, []const ?W }{
        .{ "SELECT a FROM t", &.{null} },
        .{ "SELECT a FROM t LIMIT 4", &.{.{ .rows = 4 }} },
        .{ "SELECT a + 1 AS n FROM far LIMIT 4 OFFSET 3", &.{.{ .rows = 7 }} },
        .{ "SELECT a FROM t OFFSET 3", &.{null} },
        .{ "SELECT a FROM t UNION ALL SELECT a FROM far LIMIT 4", &.{ .{ .rows = 4 }, .{ .rows = 4 } } },
        // Not every row counts: local filtered/joined reads probe the first surviving segment's first tile;
        // remote reads stay segment-bounded.
        .{ "SELECT a FROM t WHERE a > 1 LIMIT 4", &.{.{ .rows = 4, .keeps_all = false, .first_tile = true }} },
        .{ "SELECT a FROM far WHERE a > 1 LIMIT 4", &.{.{ .rows = 4, .keeps_all = false }} },
        .{ "SELECT t.a FROM t JOIN dim ON t.a = dim.k LIMIT 4", &.{ null, .{ .rows = 4, .keeps_all = false, .first_tile = true } } },
        // The other side of a join, or what is grouped or put in order, is read whole.
        .{ "SELECT far.a FROM far JOIN dim ON far.a = dim.k LIMIT 4", &.{ null, .{ .rows = 4, .keeps_all = false } } },
        .{ "SELECT a, count(*) AS n FROM far GROUP BY a LIMIT 4", &.{null} },
        .{ "SELECT a FROM far ORDER BY a LIMIT 4", &.{null} },
        // A LIMIT inside a subquery counts for its own read, whatever takes its rows.
        .{ "SELECT a FROM (SELECT a FROM far LIMIT 9) LIMIT 4", &.{.{ .rows = 9 }} },
    }) |case| {
        const sql, const want = case;
        errdefer std.debug.print("in {s}\n", .{sql});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const written = try bind.bind(arena.allocator(), &programs, .{ .describe = describe }, sql, .{});
        const bound = try joins.ordered(arena.allocator(), &programs, written);
        const plan = try choose.choose(arena.allocator(), &bound, &programs, .{ .workers = 3, .memory = 1 << 30 });
        for (plan.attempts) |attempt| {
            var n: usize = 0;
            for (attempt.steps) |step| if (step.op == .read) {
                const read = step.op.read;
                // Some attempts read a source once more.
                try t.expectEqual(want[@min(n, want.len - 1)], read.wanted);
                try t.expect(read.wanted == null or read.best_first == null and read.first_rows == null);
                n += 1;
            };
            try t.expect(n >= want.len);
        }
    }
}

test "plan: exact first_rows keeps wanted when a join, filter, or UNION ALL arm can meet an outer LIMIT early" {
    const W = c.ReadPlan.Wanted;
    const F = c.ReadPlan.FirstRows;
    for ([_]struct { []const u8, ?W }{
        // Bare exact reads with no outer LIMIT or an outer LIMIT >= n always read every row in the prefix.
        .{ "SELECT name FROM (SELECT name FROM coded_far LIMIT 100)", null },
        .{ "SELECT name FROM (SELECT name FROM coded_far LIMIT 100) LIMIT 100", null },
        // A tighter outer LIMIT, multiplying join, filter, or UNION ALL arm can still stop early.
        .{ "SELECT name FROM (SELECT name FROM coded_far LIMIT 100) LIMIT 10", .{ .rows = 10 } },
        .{
            "SELECT s.name, dim.k FROM (SELECT name FROM coded_far LIMIT 100) s" ++
                " LEFT JOIN dim ON s.name = dim.name LIMIT 100",
            .{ .rows = 100, .keeps_all = false },
        },
        .{
            "SELECT count(*) FROM (SELECT s.name FROM (SELECT name FROM coded_far LIMIT 100) s" ++
                " LEFT JOIN dim ON s.name = dim.name LIMIT 100)",
            .{ .rows = 100, .keeps_all = false },
        },
        .{
            "SELECT name FROM coded UNION ALL" ++
                " SELECT name FROM (SELECT name FROM coded_far LIMIT 100) LIMIT 100",
            .{ .rows = 100 },
        },
        .{
            "SELECT name FROM (SELECT name FROM coded_far LIMIT 100) WHERE name > 'a' LIMIT 100",
            .{ .rows = 100, .keeps_all = false },
        },
    }) |case| {
        const sql, const want = case;
        errdefer std.debug.print("in {s}\n", .{sql});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const written = try bind.bind(arena.allocator(), &programs, .{ .describe = describe }, sql, .{});
        const bound = try joins.ordered(arena.allocator(), &programs, written);
        const plan = try choose.choose(arena.allocator(), &bound, &programs, .{ .workers = 3, .memory = 1 << 30 });
        for (plan.attempts) |attempt| {
            var saw = false;
            for (attempt.steps) |step| if (step.op == .read) {
                const read = step.op.read;
                if (!std.mem.eql(u8, bound.sources[read.source.index()].name, "coded_far")) continue;
                saw = true;
                try t.expectEqual(@as(?F, .{ .exact = 100 }), read.first_rows);
                try t.expectEqual(want, read.wanted);
            };
            try t.expect(saw);
        }
    }
}

test "plan: how much memory there is doesn't decide whether a file is read best first" {
    // With a wrong footer the two have different rows.
    const best = "SELECT a FROM t ORDER BY a LIMIT 5";
    const beside = "SELECT s.a FROM t JOIN (" ++ best ++ ") AS s ON t.a = s.a";
    for ([_][]const u8{
        best,
        beside, // here another file is read while rows go out
        beside ++ " ORDER BY s.a",
        "SELECT d FROM t WHERE a = (SELECT a FROM t ORDER BY a LIMIT 1)",
        "SELECT d FROM t WHERE a = (SELECT a FROM t GROUP BY a ORDER BY a LIMIT 1)",
    }) |sql| for ([_]?usize{ null, 1 << 20 }) |memory| {
        errdefer std.debug.print("in {s}\n", .{sql});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const written = try bind.bind(arena.allocator(), &programs, .{ .describe = describe }, sql, .{});
        const bound = try joins.ordered(arena.allocator(), &programs, written);
        const plan = try choose.choose(arena.allocator(), &bound, &programs, .{ .workers = 3, .memory = memory });
        // What memory leads to from the first attempt on.
        var at: ?usize = 0;
        while (at) |i| {
            const attempt = plan.attempts[i];
            try t.expect(for (attempt.steps) |step| {
                if (step.op == .read and step.op.read.best_first != null) break true;
            } else false);
            at = for (attempt.edges) |edge| {
                if (edge.reason == .capacity) break edge.target;
            } else null;
        }
    };
}

test "plan: a phase gets no more workers than its files are worth" {
    const all = std.math.maxInt(usize);
    for ([_]struct { []const u8, []const usize }{
        .{ "SELECT k FROM small", &.{1} },
        .{ "SELECT count(*) AS n FROM large", &.{ 1, 1 } }, // it reads no column
        .{ "SELECT k FROM one", &.{1} },
        // 9 MiB in the file. As values, 8 MiB of k would be less and 16 MiB of texts more.
        .{ "SELECT k FROM large", &.{5} },
        .{ "SELECT name FROM large", &.{8} },
        .{ "SELECT name, k FROM large", &.{13} },
        .{ "SELECT k FROM small UNION ALL SELECT k FROM large", &.{5} },
        .{ "SELECT large.k FROM large JOIN small ON large.k = small.k ORDER BY large.k", &.{ 1, 5, 1 } },
        .{ "SELECT large.k FROM small JOIN large ON large.k = small.k ORDER BY large.k", &.{ 1, 5, 1 } },
        .{ "SELECT k FROM dim", &.{all} }, // nothing is known
        .{ "SELECT k FROM three", &.{3} }, // how many row groups, but not how large
        .{ "SELECT k FROM sizes", &.{5} }, // the other way round
        .{ "SELECT k FROM small UNION ALL SELECT k FROM dim", &.{all} },
    }) |case| for ([_]bool{ false, true }) |all_workers| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const written = try bind.bind(arena.allocator(), &programs, .{ .describe = describe }, case[0], .{});
        const bound = try joins.ordered(arena.allocator(), &programs, written);
        const settings: choose.Settings = .{ .workers = 32, .all_workers = all_workers };
        const plan = try choose.choose(arena.allocator(), &bound, &programs, settings);
        for (plan.attempts) |attempt| {
            try t.expectEqual(case[1].len, attempt.phases.len);
            for (attempt.phases, case[1]) |phase, want| {
                try t.expectEqual(if (all_workers) all else want, phase.workers);
            }
        }
    };
}

test "plan: beside a star, a column whose name is taken gets one of its own" {
    for ([_]struct { []const u8, []const u8 }{
        .{ "SELECT * FROM dim AS x JOIN dim AS y ON x.k = y.k", "k name rate k_1 name_1 rate_1" },
        .{ "SELECT * FROM dim AS x JOIN dim AS y ON x.k = y.k ORDER BY k_1, x.k", "k name rate k_1 name_1 rate_1" },
        .{ "SELECT x.k, y.* FROM dim AS x JOIN dim AS y ON x.k = y.k ORDER BY y.k", "k k_1 name rate" },
        .{ "SELECT x.name AS k, y.* FROM dim AS x JOIN dim AS y ON x.k = y.k ORDER BY k", "k k_1 name rate" },
        .{ "SELECT y.*, x.rate AS k_1, x.k FROM dim AS x JOIN dim AS y ON x.k = y.k", "k name rate k_1 k_2" },
        .{ "SELECT *, * FROM dim", "k name rate k_1 name_1 rate_1" },
        .{ "SELECT s.k_1 FROM (SELECT * FROM dim AS x JOIN dim AS y ON x.k = y.k) AS s", "k_1" },
        .{ "SELECT * FROM (SELECT k, name AS K_1 FROM dim) AS x JOIN dim AS y ON x.k = y.k", "k K_1 k_2 name rate" },
    }) |case| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const bound = try bind.bind(arena.allocator(), &programs, .{ .describe = describe }, case[0], .{});
        var names: std.ArrayList([]const u8) = .empty;
        for (bound.relations[bound.root.index()].schema) |field| try names.append(arena.allocator(), field.name);
        try t.expectEqualStrings(case[1], try std.mem.join(arena.allocator(), " ", names.items));
    }
}

test "plan: names and positions that mean nothing, or two things, are refused" {
    for ([_]struct { []const u8, anyerror, []const u8 }{
        .{ "SELECT a FROM t ORDER BY 2", error.UnknownColumn, "2" },
        .{ "SELECT a FROM t ORDER BY 99999999999999999999999", error.UnknownColumn, "99999999999999999999999" },
        .{ "SELECT count(*) AS n FROM t GROUP BY 0", error.UnknownColumn, "0" },
        .{ "SELECT a FROM t WHERE EXISTS (SELECT nope FROM t AS s WHERE s.a = t.a)", error.UnknownColumn, "nope" },
        .{ "SELECT a, b AS A FROM t", error.DuplicateOutputColumn, "a" },
        .{ "SELECT x.k, y.k FROM dim AS x JOIN dim AS y ON x.k = y.k", error.DuplicateOutputColumn, "k" },
        .{ "SELECT *, rate AS k FROM dim", error.DuplicateOutputColumn, "k" },
        .{ "SELECT * FROM (SELECT k, k FROM dim) AS x", error.DuplicateOutputColumn, "k" },
        .{ "WITH x AS (SELECT k, name AS K FROM dim) SELECT count(*) AS n FROM x", error.DuplicateOutputColumn, "k" },
        .{ "SELECT k, name FROM dim UNION ALL SELECT k, k FROM dim", error.DuplicateOutputColumn, "k" },
        .{ "SELECT * FROM dim AS x JOIN dim AS y ON x.k = y.k ORDER BY k", error.AmbiguousColumn, "k" },
        .{ "SELECT no_such_col FROM t", error.UnknownColumn, "no_such_col" },
        .{ "SELECT zz.a FROM t", error.UnknownColumn, "zz.a" },
        .{ "SELECT x.k FROM dim AS x JOIN t AS y ON x.k = zz.a", error.UnknownColumn, "zz.a" },
        .{ "SELECT x.k.a FROM dim AS x", error.UnknownColumn, "x.k.a" },
        .{ "WITH x AS (SELECT a FROM t), X AS (SELECT b FROM t) SELECT * FROM x", error.CteDuplicate, "" },
        .{ "SELECT count(a, b) AS n FROM t", error.WrongArity, "" },
        // The condition would belong to a join, and there is none.
        .{ "SELECT a FROM t ON a = 1", error.SqlParseError, "" },
        .{ "SELECT s.a FROM (SELECT a FROM t) AS s USING (a)", error.SqlParseError, "" },
        .{ "SELECT a FROM t /* open", error.SqlParseError, "" },
        .{ "SELECT a FROM t /* one /* two */", error.SqlParseError, "" },
    }) |case| {
        const said = try refusal(case[0], case[1]);
        try t.expect(std.ascii.eqlIgnoreCase(case[2], said.column.get()));
    }
    // An inner WITH may use a name again, and a list of the same column twice is one list for EXISTS.
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    _ = try explained(arena.allocator(), parse,
        \\WITH x AS (SELECT a FROM t) SELECT a FROM (WITH x AS (SELECT a, b FROM t) SELECT a FROM x) AS y
        \\WHERE EXISTS (SELECT s.a, y.a FROM t AS s WHERE s.a = y.a)
    , .{});
    // A CTE reading itself (directly, inside a subquery, nested WITH, case-insensitively, double-quoted, or shadowing
    // an outer CTE) reports CteCircular; a single-quoted table name is always a file path, and a forward reference
    // still resolves as a file path.
    for ([_][]const u8{
        "WITH c AS (SELECT * FROM c) SELECT * FROM c",
        "WITH c AS (SELECT * FROM (SELECT * FROM c) s) SELECT * FROM c",
        "WITH c AS (SELECT a FROM t WHERE a = (SELECT max(a) FROM c)) SELECT * FROM c",
        "WITH c AS (SELECT a FROM t) SELECT * FROM (WITH c AS (SELECT * FROM c) SELECT * FROM c) s",
        "WITH a AS (WITH b AS (SELECT a FROM a) SELECT a FROM b) SELECT * FROM a",
        "WITH c AS (SELECT * FROM C) SELECT * FROM c",
        "WITH c AS (SELECT * FROM \"c\") SELECT * FROM c",
    }) |sql| {
        const said = try refusal(sql, error.CteCircular);
        try t.expect(std.mem.indexOf(u8, said.detail.refused.get(), "reads itself") != null);
    }
    _ = try refusal("WITH c AS (SELECT * FROM 'c') SELECT * FROM c", error.NoFiles);
    _ = try refusal("WITH a AS (SELECT * FROM b), b AS (SELECT a FROM t) SELECT * FROM a", error.NoFiles);
}

test "plan: admission enforces depth, memory budget, and single statement" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    // Build a nested expression deeper than 8 levels (`abs(abs(...))` adds one AST node per level).
    var deep: std.ArrayList(u8) = .empty;
    try deep.appendSlice(a, "SELECT ");
    for (0..12) |_| try deep.appendSlice(a, "abs(");
    try deep.appendSlice(a, "a");
    for (0..12) |_| try deep.appendSlice(a, ")");
    try deep.appendSlice(a, " AS x FROM t");

    var p1: Programs = .{ .arena = a, .parse = parse };
    try t.expectError(error.QueryTooDeep, bind.bind(a, &p1, .{ .describe = describe }, deep.items, .{ .limits = .{ .max_expression_depth = 8 } }));
    var p2: Programs = .{ .arena = a, .parse = parse };
    _ = try bind.bind(a, &p2, .{ .describe = describe }, deep.items, .{ .limits = .{ .max_expression_depth = 32 } });

    // Default Settings enforces DuckDB's 1000-level expression depth limit.
    const default_settings: choose.Settings = .{};
    try t.expect(default_settings.admit != null);
    try t.expectEqual(@as(u32, 1000), default_settings.admit.?.limits.max_expression_depth);

    // Parse memory budget refuses before building the tree.
    var p3: Programs = .{ .arena = a, .parse = parse };
    try t.expectError(error.ExceededMemoryBudget, bind.bind(a, &p3, .{ .describe = describe }, "SELECT a FROM t", .{ .max_memory = 16 }));

    // Multi-statement SQL is refused.
    var p4: Programs = .{ .arena = a, .parse = parse };
    try t.expectError(error.MultipleStatements, bind.bind(a, &p4, .{ .describe = describe }, "SELECT a FROM t; SELECT a FROM t", .{}));
}

test "plan: bind describes each table reference once and prunes unused columns after full expansion" {
    const Counter = struct {
        calls: usize = 0,
        fn desc(ctx: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.calls += 1;
            return describe(null, undefined, name);
        }
    };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    // Single describe per table reference.
    var counter: Counter = .{};
    var programs: Programs = .{ .arena = a, .parse = parse };
    const bound = try bind.bind(a, &programs, .{ .ctx = &counter, .describe = Counter.desc }, "SELECT a FROM (SELECT a, b FROM t) AS s", .{});
    try t.expectEqual(@as(usize, 1), counter.calls);
    try t.expectEqual(@as(usize, 1), bound.relations[0].schema.len);
    try t.expectEqualStrings("a", bound.relations[0].schema[0].name);

    // Zero-column projection over filtered input: drops unused `b`, reads only `a`, emits `select ()`.
    const zero = try explained(a, parse, "SELECT count(*) AS n FROM (SELECT b FROM t WHERE a = 1) AS s", .{});
    try t.expect(std.mem.indexOf(u8, zero, "0: t (a)\n") != null);
    try t.expect(std.mem.indexOf(u8, zero, "-> select ()\n") != null);
    try t.expect(std.mem.indexOf(u8, zero, "(a, b)") == null);

    // Shared CTE read twice with different columns: drops `d`, keeps `a` and `b`.
    const cte_clean = try bind.bind(a, &programs, .{ .describe = describe }, "WITH x AS (SELECT a, b, d FROM t) SELECT x.a, y.b FROM x JOIN x AS y ON x.a = y.a", .{});
    try t.expectEqual(@as(usize, 2), cte_clean.relations[0].schema.len);
    try t.expectEqualStrings("a", cte_clean.relations[0].schema[0].name);
    try t.expectEqualStrings("b", cte_clean.relations[0].schema[1].name);

    // Shared CTE read twice with an unread failing expression: keeps `7 / a` so errors are never suppressed.
    const cte_fault = try explained(a, parse, "WITH x AS (SELECT a, b, 7 / a AS bad FROM t) SELECT x.a, y.b FROM x JOIN x AS y ON x.a = y.a", .{});
    try t.expect(std.mem.indexOf(u8, cte_fault, "select a, b, 7 / a\n") != null);
    try t.expect(std.mem.indexOf(u8, cte_fault, "-> select a, b\n") != null);

    // Hidden sort key with originally shared schema backing: `a` dropped, `d` kept for sort only, `b` output.
    const hidden = try bind.bind(a, &programs, .{ .describe = describe }, "WITH x AS (SELECT a, b FROM t ORDER BY d LIMIT 2) SELECT b FROM x", .{});
    try t.expectEqual(@as(usize, 2), hidden.relations[0].schema.len);
    try t.expectEqualStrings("b", hidden.relations[0].schema[0].name);
    try t.expectEqualStrings("d", hidden.relations[0].schema[1].name);
    const out_schema = hidden.relations[hidden.root.index()].schema;
    try t.expectEqual(@as(usize, 1), out_schema.len);
    try t.expectEqualStrings("b", out_schema[0].name);
    // Compact schemas must not share backing slices across project / sort / final-project.
    for (hidden.relations, 0..) |r1, i| {
        if (r1.schema.len == 0) continue;
        for (hidden.relations[i + 1 ..]) |r2| {
            if (r2.schema.len == 0) continue;
            try t.expect(r1.schema.ptr != r2.schema.ptr);
        }
    }

    // UNION ALL pruning keeps only `a` on both arms.
    const ubound = try bind.bind(a, &programs, .{ .describe = describe }, "SELECT a FROM (SELECT a, b FROM t UNION ALL SELECT a, b FROM t) AS u", .{});
    var source_count: usize = 0;
    for (ubound.relations) |rel| if (rel.does == .source) {
        source_count += 1;
        try t.expectEqual(@as(usize, 1), rel.schema.len);
        try t.expectEqualStrings("a", rel.schema[0].name);
    };
    try t.expectEqual(@as(usize, 2), source_count);

    // Unused unsupported column named in a subquery must still be refused.
    _ = try refusal("SELECT id FROM (SELECT id, price FROM odd) AS s", error.UnsupportedColumn);
}

test "plan: long flat AND and UNION ALL chains stay iterative through bind and choose" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(8 * 1024 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    var and_sql: std.ArrayList(u8) = .empty;
    try and_sql.appendSlice(a, "SELECT a FROM t WHERE a = 1");
    for (0..2500) |_| try and_sql.appendSlice(a, " AND a = 1");
    var p1: Programs = .{ .arena = a, .parse = parse };
    const b1 = try bind.bind(a, &p1, .{ .describe = describe }, and_sql.items, .{});
    _ = try choose.choose(a, &b1, &p1, .{});
    // Bound again with every condition that comes, or listed for the read again, they would take a hundred times this.
    try t.expect(arena.queryCapacity() < 32 << 20);

    var union_sql: std.ArrayList(u8) = .empty;
    try union_sql.appendSlice(a, "SELECT a FROM t");
    for (0..2500) |_| try union_sql.appendSlice(a, " UNION ALL SELECT a FROM t");
    var p2: Programs = .{ .arena = a, .parse = parse };
    const b2 = try bind.bind(a, &p2, .{ .describe = describe }, union_sql.items, .{});
    _ = try choose.choose(a, &b2, &p2, .{});

    // Outer filter pushed into a 2,500-branch UNION ALL chain must also stay iterative on a small stack.
    var pushed_sql: std.ArrayList(u8) = .empty;
    try pushed_sql.appendSlice(a, "SELECT * FROM (SELECT a FROM t");
    for (0..2500) |_| try pushed_sql.appendSlice(a, " UNION ALL SELECT a FROM t");
    try pushed_sql.appendSlice(a, ") u WHERE a = 7");
    const SmallStack = struct {
        sql: []const u8,
        err: ?anyerror = null,
        pushed_sources: usize = 0,
        fn run(self: *@This()) void {
            var local_arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
            defer local_arena.deinit();
            const la = local_arena.allocator();
            const lp_a = lp.arena_create(16 * 1024 * 1024) orelse {
                self.err = error.OutOfMemory;
                return;
            };
            defer lp.arena_destroy(lp_a);
            var p3: Programs = .{ .arena = la, .parse = lp_a };
            const b3 = bind.bind(la, &p3, .{ .describe = describe }, self.sql, .{}) catch |e| {
                self.err = e;
                return;
            };
            _ = choose.choose(la, &b3, &p3, .{}) catch |e| {
                self.err = e;
                return;
            };
            for (b3.relations) |rel| {
                if (rel.does == .rows and rel.does.rows.filter != null and
                    b3.relations[rel.inputs[0].index()].does == .source)
                {
                    self.pushed_sources += 1;
                }
            }
        }
    };
    var small: SmallStack = .{ .sql = pushed_sql.items };
    const th = try std.Thread.spawn(.{ .stack_size = 1 << 20 }, SmallStack.run, .{&small});
    th.join();
    if (small.err) |e| return e;
    try t.expectEqual(@as(usize, 2501), small.pushed_sources);
}

test "plan: what is wrong with one condition is said before that all of them together are too deep" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // An OR takes one level more beside another condition than by itself.
    const levels = @import("../core/limits.zig").default.filter_group_depth;
    const open: [levels]["NOT (a = 6 AND ".len]u8 = @splat("NOT (a = 6 AND ".*);
    const close: [levels]u8 = @splat(')');
    const deep = try std.fmt.allocPrint(a, "SELECT a FROM t WHERE a > 0 AND ({s}a = 4{s} OR a = 5)", .{ std.mem.asBytes(&open), close });
    _ = try refusal(try std.mem.concat(a, u8, &.{ deep, " AND bad = 1" }), error.UnknownColumn);
    _ = try refusal(deep, error.FilterTooDeep);
    // Nobody reads this one.
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    var programs: Programs = .{ .arena = a, .parse = parse };
    const sql = try std.fmt.allocPrint(a, "WITH x AS ({s}) SELECT a FROM t", .{deep});
    _ = try bind.bind(a, &programs, .{ .describe = describe }, sql, .{});
}

test "plan: the memory for a plan grows with the columns of the table, not with their square" {
    const Wide = struct {
        fn describe(ctx: ?*anyopaque, _: std.mem.Allocator, _: []const u8) anyerror!c.Source {
            const fields: *const c.Schema = @ptrCast(@alignCast(ctx.?));
            return .{ .name = "wide", .schema = fields.*, .versions = &.{"1"}, .replayable = true };
        }
    };
    var took: [2]usize = undefined;
    for (&took, [_]usize{ 400, 800 }) |*bytes, n| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const fields = try a.alloc(c.Field, n + 1);
        var sql: std.ArrayList(u8) = .empty;
        // The first one isn't asked for, so all others move.
        fields[0] = .{ .name = "id", .meaning = .int64 };
        for (fields[1..], 0..) |*field, i| {
            field.* = .{ .name = try std.fmt.allocPrint(a, "c{d}", .{i}), .meaning = .int64, .nullable = true };
            try sql.print(a, "{s} (c{d} + 1) AS x{d}", .{ if (i == 0) "SELECT" else ",", i, i });
        }
        try sql.appendSlice(a, " FROM wide LIMIT 10");
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var counted: t.FailingAllocator = .init(a, .{});
        var programs: Programs = .{ .arena = counted.allocator(), .parse = parse };
        var schema: c.Schema = fields;
        _ = try bind.bind(counted.allocator(), &programs, .{ .ctx = @ptrCast(&schema), .describe = Wide.describe }, sql.items, .{});
        bytes.* = counted.allocated_bytes;
    }
    errdefer std.debug.print("{d} bytes, and {d} for twice the columns\n", .{ took[0], took[1] });
    try t.expect(took[1] < took[0] * 5 / 2);
}

test "plan: Programs.remap rewrites expressions, IN/null_member, CASE WHEN, coerce, join residual, and memoizes" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    var programs: Programs = .{ .arena = a, .parse = parse };
    const b = try bind.bind(a, &programs, .{ .describe = describe },
        \\SELECT
        \\  a + 10 AS plus10,
        \\  CASE WHEN b = 'x' AND a IN (1, 2) THEN d ELSE 0.0 END AS picked
        \\FROM t
        \\WHERE a IN (1, 2, 3) AND b LIKE 'x%'
    , .{});
    // Relation 0: t (a=0, b=1, d=2); Relation 1: WHERE filter; Relation 2: SELECT project.
    const cond_id = b.relations[1].does.rows.filter.?;
    const proj = b.relations[2].does.rows.project.?;
    try t.expectEqual(@as(usize, 2), proj.len);
    const coerce_id = try programs.coerce(proj[0], c.Meaning.float64);

    // Also bind `NOT IN (1, NULL)` to verify `Composite.null_member` survives remapping.
    const b_null = try bind.bind(a, &programs, .{ .describe = describe }, "SELECT a FROM t WHERE a NOT IN (1, NULL)", .{});
    const not_in_null_id = b_null.relations[1].does.rows.filter.?;

    var cache: Programs.RemapCache = .{};
    const map1 = [_]?Place{ .{ .slot = 2 }, .{ .slot = 0 }, .{ .slot = 1 } };
    const map2 = [_]?Place{ .{ .slot = 2 }, .{ .slot = 0 }, .{ .slot = 1 } };
    const r0 = try programs.remap(&cache, proj[0], &map1);
    const r0_again = try programs.remap(&cache, proj[0], &map2);
    try t.expectEqual(r0, r0_again);
    // What becomes of a slot that it doesn't read makes no difference, and each place of its own has one program.
    const map3 = [_]?Place{ .{ .slot = 2 }, null, .{ .slot = 7, .presence = true } };
    const map4 = [_]?Place{ .{ .slot = 1 }, .{ .slot = 0 }, .{ .slot = 2 } };
    const map5 = [_]?Place{ .{ .slot = 2, .presence = true }, .{ .slot = 0 }, .{ .slot = 1 } };
    try t.expectEqual(r0, try programs.remap(&cache, proj[0], &map3));
    const r4 = try programs.remap(&cache, proj[0], &map4);
    const r5 = try programs.remap(&cache, proj[0], &map5);
    try t.expect(r4 != r0 and r5 != r0 and r5 != r4);
    try t.expectEqualSlices(usize, &.{1}, programs.of(r4).reads);
    for ([_][]const ?Place{ &map1, &map4, &map5 }, [_]c.ProgramId{ r0, r4, r5 }) |map, want|
        try t.expectEqual(want, try programs.remap(&cache, proj[0], map));
    const r_coerce = try programs.remap(&cache, coerce_id, &map1);
    const r_case = try programs.remap(&cache, proj[1], &map1);
    const r_cond = try programs.remap(&cache, cond_id, &map1);
    const r_not_in_null = try programs.remap(&cache, not_in_null_id, &[_]?Place{.{ .slot = 2 }});

    // Permuted tile matching map1: slot 0 = b, slot 1 = d, slot 2 = a.
    const tile: c.Tile = .{
        .len = 3,
        .columns = &.{
            .{ .data = .{ .bytes = &.{ "x", "x", "y" } } },
            .{ .data = .{ .double = &.{ 9.5, 4.0, 2.0 } } },
            .{ .data = .{ .int = &.{ 1, 5, 2 } } },
        },
    };
    const scratch: c.Lease = .{ .allocator = a, .bytes = 1 << 20 };
    const eval = programs.evaluator();
    try t.expectEqualSlices(i64, &.{ 11, 15, 12 }, (try eval.eval(r0, tile, scratch)).data.int);
    try t.expectEqualSlices(f64, &.{ 11.0, 15.0, 12.0 }, (try eval.eval(r_coerce, tile, scratch)).data.double);
    try t.expectEqualSlices(f64, &.{ 9.5, 0.0, 0.0 }, (try eval.eval(r_case, tile, scratch)).data.double);
    // Row 0: a=1 in (1,2,3) & b='x' LIKE 'x%' -> true; Row 1: a=5 -> false; Row 2: b='y' -> false.
    try t.expectEqualSlices(bool, &.{ true, false, false }, (try eval.eval(r_cond, tile, scratch)).data.boolean);
    // Without `null_member`, a=5 would pass `NOT IN (1)`. With it, all rows evaluate false.
    try t.expectEqualSlices(bool, &.{ false, false, false }, (try eval.eval(r_not_in_null, tile, scratch)).data.boolean);

    // Join residual after pruning `t.b`, `t.f`, `dim.name`: `t.d` shifts 2->1, `dim.rate` shifts 2->1 (pair slot 2).
    var pj: Programs = .{ .arena = a, .parse = parse };
    const bj = try bind.bind(a, &pj, .{ .describe = describe }, "SELECT t.a FROM t JOIN dim ON t.a = dim.k AND t.d > dim.rate", .{});
    const join_rel = for (bj.relations) |rel| {
        if (rel.does == .join) break rel;
    } else return error.TestUnexpectedResult;
    const res_id = join_rel.does.join.residual.?;
    const join_tile: c.Tile = .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &.{ 1, 2 } } },
            .{ .data = .{ .double = &.{ 5.0, 1.0 } } },
            .{ .data = .{ .int = &.{ 1, 2 } } },
            .{ .data = .{ .double = &.{ 3.0, 4.0 } } },
        },
    };
    const res_col = try pj.evaluator().eval(res_id, join_tile, scratch);
    try t.expectEqualSlices(bool, &.{ true, false }, res_col.data.boolean);
}

test "plan: chooser deduplicates shared totals across SUM, COUNT, AVG and picks MIN/MAX keeps" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const a = arena.allocator();
    var programs: Programs = .{ .arena = a, .parse = parse };

    const src_schema: c.Schema = &.{
        .{ .name = "k", .meaning = .text },
        .{ .name = "i", .meaning = c.Meaning.int64 },
        .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } } },
        .{ .name = "d38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 0 } } },
        .{ .name = "b", .meaning = .boolean },
    };
    const p_k = try programs.column(src_schema, 0);
    const p_i = try programs.column(src_schema, 1);
    const p_d9 = try programs.column(src_schema, 2);
    const p_d38 = try programs.column(src_schema, 3);
    const p_b = try programs.column(src_schema, 4);

    const out_schema: c.Schema = &.{
        .{ .name = "k", .meaning = .text },
        .{ .name = "si", .meaning = c.Meaning.int128, .nullable = true },
        .{ .name = "ai", .meaning = c.Meaning.float64, .nullable = true },
        .{ .name = "ci", .meaning = c.Meaning.int64 },
        .{ .name = "ad9", .meaning = .{ .decimal = .{ .precision = 13, .scale = 6 } }, .nullable = true },
        .{ .name = "ad38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 0 } }, .nullable = true },
        .{ .name = "minb", .meaning = .boolean, .nullable = true },
        .{ .name = "maxk", .meaning = .text, .nullable = true },
    };
    const sources = [_]c.Source{.{ .name = "t", .schema = src_schema, .versions = &.{"1"}, .replayable = true }};
    const rels = [_]c.Bound.Relation{
        .{ .inputs = &.{}, .schema = src_schema, .does = .{ .source = .{ .id = .of(0), .columns = &.{ .of(0), .of(1), .of(2), .of(3), .of(4) } } } },
        .{
            .inputs = &.{.of(0)},
            .schema = out_schema,
            .does = .{ .group = .{
                .keys = &.{p_k},
                .calls = &.{
                    .{ .kind = .sum, .arg = p_i },
                    .{ .kind = .avg, .arg = p_i },
                    .{ .kind = .count, .arg = p_i },
                    .{ .kind = .avg, .arg = p_d9 },
                    .{ .kind = .avg, .arg = p_d38 },
                    .{ .kind = .min, .arg = p_b },
                    .{ .kind = .max, .arg = p_k },
                },
            } },
        },
    };
    const bound: c.Bound = .{ .sources = &sources, .relations = &rels, .evaluator = programs.evaluator(), .root = .of(1) };
    const plan = try choose.choose(a, &bound, &programs, .{});
    const gp = for (plan.attempts[0].steps) |step| {
        if (step.op == .group) break step.op.group;
    } else return error.NoGroup;

    // 7 calls deduplicate to 7 totals? Wait: SUM(i)+AVG(i)+COUNT(i) share 2 totals (int, count);
    // AVG(d9) adds 2 totals (int, count); AVG(d38) adds 1 (wide); MIN(b) adds 1; MAX(k) adds 1 -> 7 totals total,
    // with SUM/AVG/COUNT on `i` sharing totals 0 and 1!
    try t.expectEqual(@as(usize, 7), gp.totals.len);
    try t.expectEqual(@as(usize, 7), gp.answers.len);
    // SUM(i) and AVG(i) share total 0 (.int); AVG(i) and COUNT(i) share total 1 (.count).
    try t.expectEqual(@as(u32, 0), gp.answers[0].of);
    try t.expectEqual(@as(u32, 0), gp.answers[1].of);
    try t.expectEqual(@as(?u32, 1), gp.answers[1].count);
    try t.expectEqual(@as(u32, 1), gp.answers[2].of);
    // AVG(d9) -> dec_mean(shift=4, narrow=true); AVG(d38) -> dec_mean(shift=0, narrow=false, count=null).
    try t.expectEqualDeep(c.Answer{ .of = 2, .count = 3, .as = .{ .dec_mean = .{ .shift = 4, .narrow = true } } }, gp.answers[3]);
    try t.expectEqualDeep(c.Answer{ .of = 4, .count = null, .as = .{ .dec_mean = .{ .shift = 0, .narrow = false } } }, gp.answers[4]);
    try t.expectEqual(@FieldType(c.Total, "keep").min_bool, gp.totals[5].keep);
    try t.expectEqual(@FieldType(c.Total, "keep").max_bytes, gp.totals[6].keep);
}

test "plan: the first groups by a key are made only once it is known which keys those are" {
    try expect(
        "SELECT a, b, sum(d) AS s FROM t WHERE a > 1 GROUP BY a, b ORDER BY a DESC NULLS LAST, b LIMIT 3 OFFSET 2",
        .{ .workers = 2 },
        \\0: t (a, b, d)
        \\1: 0 -> where a > 1
        \\2: 1 -> group by a, b: sum(d)
        \\3: 2 -> select a, b, sum(d)
        \\4: 3 -> order by a desc nulls last, b asc nulls last, limit 3, offset 2
        \\attempt 0: 2 workers, no memory limit, then attempt 1 if the quick way turns out not to be allowed, then attempt 2 if memory runs out
        \\  phase 0
        \\    from [2] t (a), a > 1; largest a first; the filter asks no more than this
        \\    [3] where a > 1
        \\    =>    [4] group by a, only the largest 5
        \\  phase 1
        \\    from [0] t (a, b, d), a > 1, a only as found in [4]; the filter asks no more than this
        \\    [1] where a > 1
        \\    =>    [5] group by a, b: sum(d), general loop, in any order
        \\  phase 2, 1 worker or more, as what it reads is worth
        \\    from [5] what it holds
        \\    [6] select a, b, sum(d)
        \\    =>    [7] order by a desc nulls last, b asc nulls last, limit 3, offset 2
        \\  phase 3, 1 worker or more, as what it reads is worth
        \\    from [7] what it holds
        \\    =>    [8] in input order
        \\attempt 1: 2 workers, no memory limit, then attempt 3 if memory runs out
        \\  phase 0
        \\    from [0] t (a, b, d), a > 1; the filter asks no more than this
        \\    [1] where a > 1
        \\    =>    [2] group by a, b: sum(d), general loop, in any order
        \\  phase 1, 1 worker or more, as what it reads is worth
        \\    from [2] what it holds
        \\    [3] select a, b, sum(d)
        \\    =>    [4] order by a desc nulls last, b asc nulls last, limit 3, offset 2
        \\  phase 2, 1 worker or more, as what it reads is worth
        \\    from [4] what it holds
        \\    =>    [5] in input order
        \\attempt 2: as attempt 0 with the smallest sizes, 1 worker, no memory limit, then attempt 3 if the quick way turns out not to be allowed
        \\attempt 3: as attempt 1 with the smallest sizes, 1 worker, no memory limit
        \\
        ,
    );
}

test "plan: groups are only numbered for who goes by that, and nobody who could fail reads them share by share" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_]struct { []const u8, c.GroupPlan.Order }{
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a", .appearance },
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a ORDER BY s LIMIT 5", .told },
        // Many rows are put in order where they lie, and equal ones stay as they came.
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a ORDER BY s", .appearance },
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a ORDER BY s LIMIT 5000", .appearance },
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a ORDER BY s, a LIMIT 5000", .any },
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a ORDER BY s, a", .any },
        .{ "SELECT a, b, sum(d) AS s FROM t GROUP BY a, b ORDER BY s, a LIMIT 5", .told },
        .{ "SELECT a, b, sum(d) AS s FROM t GROUP BY a, b ORDER BY b, s, a", .any },
        // The key isn't in the list, so only the sort sees it.
        .{ "SELECT sum(d) AS s FROM t GROUP BY a ORDER BY s, a", .any },
        // Arithmetic could fail, so all groups are there before the first is handed on.
        .{ "SELECT d * 2 AS x, sum(a) AS s FROM t GROUP BY d ORDER BY s, x LIMIT 5", .appearance },
        .{ "SELECT a + 1 AS x, sum(d) AS s FROM t GROUP BY a ORDER BY s, a", .appearance },
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a HAVING sum(d) > 1 ORDER BY s LIMIT 5", .told },
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a HAVING 1 // a > 0 ORDER BY s", .appearance },
        .{ "SELECT a, 1 // a AS x FROM t GROUP BY a ORDER BY a", .appearance },
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a ORDER BY 1 // a", .appearance },
        .{ "SELECT count(*) AS n FROM (SELECT DISTINCT a FROM t) AS x", .any },
        .{ "SELECT max(s) AS m FROM (SELECT a, sum(d) AS s FROM t GROUP BY a) AS x", .any },
        .{ "SELECT max(1 // a) AS m FROM (SELECT a, sum(d) AS s FROM t GROUP BY a) AS x", .appearance },
        // The next groups begin where the first of these did that they are made of.
        .{ "SELECT n, count(*) AS m FROM (SELECT a, count(*) AS n FROM t GROUP BY a) AS x GROUP BY n", .told },
        .{ "SELECT 1 // a AS n, count(*) AS m FROM (SELECT DISTINCT a FROM t) AS x GROUP BY 1 // a", .appearance },
        // So that is only of use if somebody asks for it.
        .{ "SELECT n, count(*) AS m FROM (SELECT a, count(*) AS n FROM t GROUP BY a) AS x GROUP BY n ORDER BY m LIMIT 5", .told },
        .{ "SELECT n, count(*) AS m FROM (SELECT a, count(*) AS n FROM t GROUP BY a) AS x GROUP BY n ORDER BY n", .any },
        .{ "SELECT max(m) AS m FROM (SELECT n, count(*) AS m FROM (SELECT DISTINCT a, b AS n FROM t) AS x GROUP BY n) AS y", .any },
        .{ "SELECT count(DISTINCT a) AS n FROM t", .any },
        .{ "SELECT b, count(DISTINCT a) AS n FROM t GROUP BY b", .told },
        .{ "SELECT b, count(DISTINCT a) AS n FROM t GROUP BY b ORDER BY n DESC, b", .any },
        .{ "SELECT x.a FROM (SELECT DISTINCT a FROM t) AS x JOIN dim ON x.a = dim.k", .appearance },
        // A join has the other side's rows by their keys, and those with the same ones in the order they came.
        .{ "SELECT dim.k, x.s FROM dim JOIN (SELECT a, sum(d) AS s FROM t GROUP BY a) AS x ON dim.k = x.a", .any },
        .{ "SELECT dim.k, x.s FROM dim LEFT JOIN (SELECT a, b, sum(d) AS s FROM t GROUP BY a, b) AS x ON dim.k = x.a", .appearance },
        .{ "SELECT k FROM dim WHERE k IN (SELECT a FROM t GROUP BY a HAVING sum(d) > 1)", .any },
        .{ "SELECT k FROM dim WHERE k IN (SELECT a FROM t GROUP BY a, b)", .any },
        .{ "SELECT k FROM dim WHERE k IN (SELECT 1 // a FROM t GROUP BY a)", .appearance },
        .{ "WITH x AS (SELECT DISTINCT a FROM t) SELECT a FROM x UNION ALL SELECT max(a) AS a FROM x", .appearance },
    }) |case| {
        const sql, const want = case;
        errdefer std.debug.print("{s}\n", .{sql});
        try t.expectEqual(want, (try firstGrouping(arena.allocator(), sql, .usual)).order);
    }
}

test "plan: the last attempt has no place for each group's first row if one worker gets the rows in order" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_]struct { []const u8, c.GroupPlan.Order }{
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a", .kept },
        .{ "SELECT a + 1 AS x, sum(d) AS s FROM t WHERE d > 1 GROUP BY a + 1 ORDER BY s LIMIT 5", .kept },
        .{ "SELECT b, count(DISTINCT a) AS n FROM t GROUP BY b", .kept },
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a ORDER BY s, a", .any },
        // The groups below come in that order too, and then those that are made of them.
        .{ "SELECT n, count(*) AS m FROM (SELECT a, count(*) AS n FROM t GROUP BY a) AS x GROUP BY n", .kept },
        // What comes out of a join or of several tables says itself where it stood.
        .{ "SELECT x.b, count(*) AS n FROM t AS x JOIN dim ON x.a = dim.k GROUP BY x.b", .appearance },
        .{ "SELECT a, count(*) AS n FROM (SELECT a FROM t UNION ALL SELECT k FROM dim) AS x GROUP BY a", .appearance },
        // Finer groups are put together by where each of them began.
        .{ "SELECT a, b, sum(d) AS s FROM t GROUP BY ROLLUP (a, b)", .appearance },
    }) |case| {
        const sql, const want = case;
        errdefer std.debug.print("{s}\n", .{sql});
        try t.expectEqual(want, (try firstGrouping(arena.allocator(), sql, .last)).order);
        try t.expect((try firstGrouping(arena.allocator(), sql, .usual)).order != .kept);
    }
}

test "plan: groups in no order are looked for in the first rows, and that is all if they are nothing but keys" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const a = arena.allocator();
    const by_two = "SELECT a, b, sum(d) AS s FROM t GROUP BY a, b LIMIT 3 OFFSET 2";
    const some = try explained(a, parse, by_two, .{ .workers = 2 });
    try expectBegins(some, "attempt 0",
        \\attempt 0: 2 workers, no memory limit, then attempt 1 if the quick way turns out not to be allowed, then attempt 2 if memory runs out
        \\  phase 0, 1 worker
        \\    from [1] t (a), about the first 131072 rows
        \\    =>    [2] group by a, only the first 5 to appear
        \\  phase 1
        \\    from [0] t (a, b, d), a only as found in [2]
        \\    =>    [3] group by a, b: sum(d), general loop
        \\
    );
    const all = try explained(a, parse, "SELECT DISTINCT a, b FROM t WHERE a > 1 LIMIT 3", .{ .workers = 2 });
    try expectBegins(all, "attempt 0",
        \\attempt 0: 2 workers, no memory limit, then attempt 1 if the quick way turns out not to be allowed, then attempt 2 if memory runs out
        \\  phase 0, 1 worker
        \\    from [0] t (a, b) as codes, about the first 131072 rows, a > 1; the filter asks no more than this
        \\    [1] where a > 1
        \\    =>    [2] group by a, b, only the first 3 to appear
        \\  phase 1, 1 worker or more, as what it reads is worth
        \\    from [2] what it holds
        \\
    );
}

/// What is said from the line that begins with `from` on.
fn expectBegins(said: []const u8, from: []const u8, want: []const u8) !void {
    const got = said[std.mem.indexOf(u8, said, from).?..];
    try t.expectEqualStrings(want, got[0..@min(want.len, got.len)]);
}

/// Whether the plan first looks for which groups there can be: by their key, or by their count.
fn quickLoop(sql: []const u8) !std.meta.Tag(c.GroupPlan.Loop) {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    return (try firstGrouping(arena.allocator(), sql, .quick)).loop;
}

/// The first grouping of the quick way, of the usual one, or of the one that everything else falls back on.
fn firstGrouping(a: std.mem.Allocator, sql: []const u8, way: Way) !c.GroupPlan {
    return firstGroupingWith(a, sql, way, null);
}

const Way = enum { quick, tried, usual, last };
const Wait = c.GroupPlan.Wait;

fn firstGroupingWith(a: std.mem.Allocator, sql: []const u8, way: Way, memory: ?usize) !c.GroupPlan {
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    var programs: Programs = .{ .arena = a, .parse = parse };
    const written = try bind.bind(a, &programs, .{ .describe = describe }, sql, .{});
    const bound = try joins.ordered(a, &programs, written);
    const plan = try choose.choose(a, &bound, &programs, .{ .workers = 2, .memory = memory });
    // As many attempts as come before the usual way do so once more with the smallest sizes, and then that itself.
    const n = switch (way) {
        .quick => 0,
        // The one before the usual way in which DISTINCT values wait, if there is one.
        .tried => if (withoutBits(plan.attempts) % 2 == 1) 0 else usualIn(plan.attempts),
        .usual => usualIn(plan.attempts),
        .last => plan.attempts.len - 1,
    };
    return for (plan.attempts[n].steps) |step| {
        if (step.op == .group) break step.op.group;
    } else error.NoGroup;
}

/// Before it there can be one in which DISTINCT values wait, which has none with the smallest sizes.
fn usualIn(attempts: []const c.Attempt) usize {
    const len = withoutBits(attempts);
    return len % 2 + len / 2 - 1;
}

/// How many attempts there are but for the one with the smallest sizes in which DISTINCT values have bits all the same.
fn withoutBits(attempts: []const c.Attempt) usize {
    var len = attempts.len;
    for (attempts) |attempt| if (attempt.budget.fixed) for (attempt.steps) |step| {
        if (step.op != .group or step.op.group.values_within.len == 0) continue;
        len -= 1;
        break;
    };
    return len;
}

fn triesToWait(attempt: c.Attempt) bool {
    return for (attempt.steps) |step| {
        if (step.op == .group and step.op.group.values_wait == .unless_uneven) break true;
    } else false;
}

test "plan: DISTINCT values that needn't wait do so first where the rows can be read twice for little" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const visits = for (tables) |table| {
        if (std.mem.eql(u8, table.name, "visits")) break table;
    } else unreachable;
    const far = "SELECT place, count(DISTINCT address) AS n FROM visits GROUP BY place";
    var remote = visits;
    remote.remote = true;
    var once = visits;
    once.replayable = false;
    var unknown = visits;
    unknown.facts = null;
    for ([_]struct { []const u8, c.Source, choose.Settings, bool }{
        .{ far, visits, .{ .workers = 2 }, true },
        .{ far, visits, .{ .workers = 2, .scan_all = true }, true },
        .{ far, visits, .{ .workers = 2, .memory = 1 << 30 }, true },
        .{ "SELECT place, count(DISTINCT address) AS n, count(*) AS m FROM visits GROUP BY place", visits, .{ .workers = 2 }, true },
        .{ "SELECT visit + 1 AS k, count(DISTINCT address) AS n FROM visits WHERE region > 3 GROUP BY k", visits, .{ .workers = 2 }, true },
        // No group has DISTINCT values.
        .{ "SELECT place, count(*) AS n FROM visits GROUP BY place", visits, .{ .workers = 2 }, false },
        // More than a read would have to be done again, or that takes long, or can't be done.
        .{ "SELECT x.place, count(DISTINCT x.address) AS n FROM visits x JOIN visits y ON x.visit = y.visit GROUP BY x.place", visits, .{ .workers = 2 }, false },
        .{ far, remote, .{ .workers = 2 }, false },
        .{ far, once, .{ .workers = 2 }, false },
        .{ far, unknown, .{ .workers = 2 }, false },
    }) |case| {
        const sql, const source, const settings, const tries = case;
        errdefer std.debug.print("{s}, {}\n", .{ sql, settings });
        const Of = struct {
            fn describe(ctx: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
                return @as(*const c.Source, @ptrCast(@alignCast(ctx.?))).*;
            }
        };
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = a, .parse = parse };
        const written = try bind.bind(a, &programs, .{ .ctx = @constCast(&source), .describe = Of.describe }, sql, .{});
        const bound = try joins.ordered(a, &programs, written);
        const plan = try choose.choose(a, &bound, &programs, settings);
        try t.expectEqual(tries, triesToWait(plan.attempts[0]));
        // Nothing leads back to it, and there is no other like it.
        for (plan.attempts[1..]) |one| try t.expect(!triesToWait(one));
        if (!tries) continue;
        // Uneven rows and too little memory both lead to the usual way with all workers, which goes on where this one ended.
        var led: std.EnumSet(c.Reason) = .empty;
        for (plan.attempts[0].edges) |edge| {
            try t.expect(edge.target > 0);
            if (led.contains(edge.reason)) continue;
            led.insert(edge.reason);
            try t.expectEqual(1, edge.target);
            try t.expect(edge.same_rows);
        }
        try t.expect(led.contains(.proof) and led.contains(.capacity));
        try t.expect(!plan.attempts[1].budget.fixed);
        // With too little room for the other way it doesn't give way before that runs out, but hardly anything else changes.
        var small = settings;
        small.memory = 30 << 20;
        var large = settings;
        large.memory = 1 << 30;
        const with = [2]c.Plan{ try choose.choose(a, &bound, &programs, small), try choose.choose(a, &bound, &programs, large) };
        try t.expectEqual(with[1].attempts.len, with[0].attempts.len);
        for (with[0].attempts, 0..) |one, n| {
            // Values that are groups with the other calls' totals go to sets first instead, and the other way comes after.
            const swapped = std.mem.find(u8, sql, "count(*) AS m") != null and (n == 1 or n == 2);
            const other = with[1].attempts[if (swapped) 3 - n else n];
            try t.expectEqual(other.steps.len, one.steps.len);
            for (one.steps, other.steps) |x, y| if (x.op == .group) {
                try t.expectEqual(y.op.group.keys.len, x.op.group.keys.len);
                try t.expectEqual(if (n == 0) Wait.always else .no, x.op.group.values_wait);
                try t.expectEqual(if (n == 0) Wait.unless_uneven else .no, y.op.group.values_wait);
            };
        }
    }
}

test "plan: the different values of each group wait for each other, or go to sets with little memory, where that is the same" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_]struct { []const u8, usize, bool }{
        .{ "SELECT b, count(DISTINCT a) AS n FROM many GROUP BY b", 1, true },
        .{ "SELECT b, count(DISTINCT a) AS n FROM many GROUP BY b ORDER BY b LIMIT 5", 1, true },
        .{ "SELECT b, avg(DISTINCT a) AS n, max(a) AS m FROM many GROUP BY b", 1, true },
        .{ "SELECT b, a, sum(DISTINCT d) AS n FROM many GROUP BY b, a", 2, true },
        // One group has the values of all rows, and they take no more room as groups.
        .{ "SELECT count(DISTINCT a) AS n FROM many", 1, false },
        // This counts a NULL too, and these go by something else than the value.
        .{ "SELECT b, count(*) AS n FROM (SELECT DISTINCT b, a FROM many) AS x GROUP BY b", 2, false },
        .{ "SELECT b, sum(a + 1) AS n FROM (SELECT DISTINCT b, a FROM many) AS x GROUP BY b", 2, false },
        // The values have a list of their own.
        .{ "SELECT b, sum(a) AS n FROM (SELECT DISTINCT b, a FROM many) AS x GROUP BY b", 2, false },
        .{ "SELECT a, count(b) AS n FROM (SELECT DISTINCT b, a FROM many) AS x GROUP BY a", 2, false },
    }) |case| {
        const sql, const keys, const sets = case;
        errdefer std.debug.print("{s}\n", .{sql});
        // So many rows have no room for that, but if the memory has no limit they are groups with the value as one more key.
        const free = try firstGrouping(arena.allocator(), sql, .usual);
        if (sets) try t.expectEqual(keys + 1, free.keys.len);
        try t.expectEqual(.no, free.values_wait);
        inline for (.{ .tried, .last }) |which| {
            const grouping = try firstGroupingWith(arena.allocator(), sql, which, 1 << 30);
            try t.expectEqual(keys, grouping.keys.len);
            try t.expectEqual(if (sets and which == .tried) Wait.always else .no, grouping.values_wait);
            for (grouping.totals) |total| {
                try t.expectEqual(sets and total.keep != .max_int, total.distinct != null);
            }
        }
    }
}

test "plan: values that repeat wait only if there is room for all rows, and otherwise go to sets at once" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    // Up to 32 bytes for each of a million rows are three quarters of the memory.
    for ([_]struct { []const u8, ?usize, Wait }{
        .{ "SELECT region, count(DISTINCT person) AS n FROM visits GROUP BY region", null, .unless_uneven },
        .{ "SELECT region, count(DISTINCT person) AS n FROM visits GROUP BY region", 42_666_667, .unless_uneven },
        .{ "SELECT region, count(DISTINCT person) AS n FROM visits GROUP BY region", 42_666_666, .no },
        // Nearly every value is a new one.
        .{ "SELECT region, count(DISTINCT visit) AS n FROM visits GROUP BY region", 42_666_667, .unless_uneven },
        .{ "SELECT region, count(DISTINCT visit) AS n FROM visits GROUP BY region", 42_666_666, .always },
        // Rows without a value need no room, unless there are too many groups for each worker to have them all.
        .{ "SELECT few, count(DISTINCT v) AS n FROM sparse GROUP BY few", 10_666_667, .unless_uneven },
        .{ "SELECT few, count(DISTINCT v) AS n FROM sparse GROUP BY few", 10_666_666, .always },
        .{ "SELECT many, count(DISTINCT v) AS n FROM sparse GROUP BY many", 42_666_667, .unless_uneven },
        .{ "SELECT many, count(DISTINCT v) AS n FROM sparse GROUP BY many", 42_666_666, .always },
    }) |case| {
        const sql, const memory, const wait = case;
        errdefer std.debug.print("{s}, {?d}\n", .{ sql, memory });
        try t.expectEqual(wait, (try firstGroupingWith(arena.allocator(), sql, .quick, memory)).values_wait);
    }
    // Above a join nobody finds out how many repeat, so there it doesn't take a limit. After another step it does.
    for ([_]struct { []const u8, []const u8, bool }{
        .{ "person", "JOIN visits y ON x.visit = y.visit", true },
        .{ "visit", "JOIN visits y ON x.visit = y.visit", false },
        .{ "person", "WHERE x.visit > (SELECT visit FROM visits LIMIT 1)", false },
    }) |case| {
        const value, const from, const sets = case;
        const sql = try std.fmt.allocPrint(arena.allocator(), "SELECT x.region, count(DISTINCT x.{s}) AS n " ++
            "FROM visits x {s} GROUP BY x.region", .{ value, from });
        const grouping = try firstGroupingWith(arena.allocator(), sql, .usual, null);
        try t.expectEqual(.no, grouping.values_wait);
        try t.expectEqual(sets, grouping.keys.len == 1 and grouping.totals[0].distinct != null);
    }
}

test "plan: rows are counted before the different values of the largest groups if that takes little" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_]struct { []const u8, []const u8, bool }{
        .{ "region", "count(DISTINCT person)", true },
        .{ "region", "sum(place), avg(address), count(DISTINCT visit)", true },
        .{ "region", "count(DISTINCT page), count(DISTINCT visit)", true },
        // All groups are quick to make.
        .{ "region", "sum(person)", false },
        // Many rows have a key of their own in a dictionary, or there is none.
        .{ "place", "count(DISTINCT visit)", false },
        .{ "plain", "count(DISTINCT visit)", false },
        // To read the keys takes longer than the values.
        .{ "address", "count(DISTINCT region)", false },
        // Nobody knows how much is left of the rows, or how large a value is.
        .{ "region", "count(DISTINCT person) FILTER (WHERE visit > 3), count(DISTINCT visit + 1)", false },
    }) |case| {
        const key, const calls, const first = case;
        for ([_]?usize{ null, 64 << 20, 8 << 20 }) |memory| {
            errdefer std.debug.print("{s}: {s}, {?d}\n", .{ key, calls, memory });
            const sql = try std.fmt.allocPrint(arena.allocator(), "SELECT {s}, count(*) AS n, {s} FROM visits GROUP BY {s} ORDER BY n DESC LIMIT 10", .{ key, calls, key });
            const grouping = try firstGroupingWith(arena.allocator(), sql, .quick, memory);
            try t.expectEqual(first, grouping.loop == .candidates);
        }
    }
}

test "plan: the different values of each group are groups first, or go to sets where they can't be" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    // All workers make the groups, or fill the sets.
    const Values = enum { sets, groups };
    for ([_]struct { []const u8, Values }{
        .{ "SELECT region, count(DISTINCT person) AS n FROM visits GROUP BY region", .groups },
        .{ "SELECT device, count(DISTINCT person) AS n FROM visits WHERE device <> '' GROUP BY device", .groups },
        .{ "SELECT device, avg(DISTINCT region) AS n, max(region) AS m FROM visits GROUP BY device", .groups },
        .{ "SELECT device, region, count(DISTINCT person) AS n FROM visits GROUP BY device, region", .groups },
        .{ "SELECT place, count(DISTINCT person) AS n FROM visits GROUP BY place", .groups },
        .{ "SELECT plain, count(DISTINCT person) AS n FROM visits GROUP BY plain", .groups },
        .{ "SELECT region + 1 AS r, count(DISTINCT person) AS n FROM visits GROUP BY r", .groups },
        .{ "SELECT region, count(DISTINCT visit) AS n FROM visits GROUP BY region", .groups },
        .{ "SELECT region, count(DISTINCT address) AS n FROM visits GROUP BY region", .groups },
        .{ "SELECT region, count(DISTINCT person + 1) AS n FROM visits GROUP BY region", .groups },
        .{ "SELECT region, count(DISTINCT page) AS n FROM visits GROUP BY region", .groups },
        // Then other calls are put together from what these groups have of them.
        .{ "SELECT region, count(DISTINCT visit) AS n, count(*) AS m FROM visits GROUP BY region", .groups },
        .{ "SELECT region, count(DISTINCT visit) AS n, max(visit) AS l, sum(person) AS m FROM visits GROUP BY region", .groups },
        // Not if they would take much more room than the values, or if there are different ones.
        .{ "SELECT region, count(DISTINCT visit) AS n, max(page) AS m FROM visits GROUP BY region", .sets },
        .{ "SELECT region, count(DISTINCT visit) FILTER (WHERE person > 3) AS n FROM visits GROUP BY region", .sets },
        .{ "SELECT region, count(DISTINCT visit) AS n, count(DISTINCT address) AS m FROM visits GROUP BY region", .sets },
        .{ "SELECT place, count(DISTINCT visit) AS n, count(*) AS m FROM visits GROUP BY place", .groups },
        // Texts never have bits.
        .{ "SELECT place, count(DISTINCT address) AS n FROM visits GROUP BY place", .groups },
        .{ "SELECT plain, count(DISTINCT address) AS n, count(*) AS m FROM visits GROUP BY plain", .groups },
    }) |case| {
        const sql, const values = case;
        errdefer std.debug.print("{s}\n", .{sql});
        const first = try firstGrouping(arena.allocator(), sql, .usual);
        try t.expectEqual(.no, first.values_wait);
        if (values == .sets) try t.expect(first.totals[0].distinct != null) else for (first.totals) |total| {
            try t.expectEqual(null, total.distinct);
        }
        const last = try firstGrouping(arena.allocator(), sql, .last);
        try t.expect(last.totals[0].distinct != null and last.values_wait == .no);
    }
    // To make the groups takes up to 32 bytes for each of the million rows, and three quarters of the memory are for that.
    const sql = "SELECT region, count(DISTINCT visit) AS n FROM visits GROUP BY region";
    for ([_]struct { usize, bool }{ .{ 42_666_667, false }, .{ 42_666_666, true } }) |case| {
        const memory, const waits = case;
        const grouping = try firstGroupingWith(arena.allocator(), sql, .tried, memory);
        try t.expectEqual(if (waits) Wait.always else .unless_uneven, grouping.values_wait);
        try t.expectEqual(1, grouping.keys.len);
        try t.expectEqual(2, (try firstGroupingWith(arena.allocator(), sql, .usual, memory)).keys.len);
    }
    // What else is asked takes up to 8 bytes more for a count and 24 for a sum. Without room for that, sets take it all in.
    const beside = "SELECT region, count(DISTINCT visit) AS n, count(*) AS m, sum(person) AS s FROM visits GROUP BY region";
    for ([_]struct { usize, usize }{ .{ 85_333_334, 2 }, .{ 85_333_333, 1 } }) |case| {
        const memory, const keys = case;
        const grouping = try firstGroupingWith(arena.allocator(), beside, .usual, memory);
        try t.expectEqual(keys, grouping.keys.len);
        try t.expectEqual(.no, grouping.values_wait);
    }
    // Each key more takes 8 bytes more.
    const two_keys = "SELECT region, plain, count(DISTINCT visit) AS n FROM visits GROUP BY region, plain";
    for ([_]struct { usize, bool }{ .{ 53_333_334, false }, .{ 53_333_333, true } }) |case| {
        const memory, const waits = case;
        try t.expectEqual(if (waits) Wait.always else .unless_uneven, (try firstGroupingWith(arena.allocator(), two_keys, .tried, memory)).values_wait);
    }
    // Texts come on top, and those that are worked out are taken to be as long as all that they are made of: three million
    // bytes here, and 16 for each row.
    const worked_out = "SELECT CASE WHEN region = 3 THEN '' ELSE page END AS k, count(DISTINCT visit) AS n FROM visits GROUP BY k";
    for ([_]struct { usize, bool }{ .{ 68_000_000, false }, .{ 67_999_999, true } }) |case| {
        const memory, const waits = case;
        try t.expectEqual(if (waits) Wait.always else .unless_uneven, (try firstGroupingWith(arena.allocator(), worked_out, .tried, memory)).values_wait);
    }
    // Rows that have come through something else count as well as those of a file, here the million again.
    for ([_][]const u8{
        "SELECT y.region, count(DISTINCT x.visit) AS n FROM visits x JOIN visits y ON x.visit = y.visit GROUP BY y.region",
        "SELECT region, count(DISTINCT v) AS n FROM (SELECT region, visit + 1 AS v FROM visits WHERE place > 3) AS x WHERE v > 9 GROUP BY region",
        "SELECT region, count(DISTINCT visit) AS n FROM visits WHERE place IN (SELECT plain FROM visits) GROUP BY region",
    }) |through| for ([_]struct { usize, bool }{ .{ 42_666_667, false }, .{ 42_666_666, true } }) |case| {
        const memory, const waits = case;
        errdefer std.debug.print("{s}\n", .{through});
        try t.expectEqual(if (waits) Wait.always else .no, (try firstGroupingWith(arena.allocator(), through, .usual, memory)).values_wait);
    };
    // Of a window's columns only `page` is a text, of three million bytes, wherever it stands.
    const windowed = "SELECT page, count(DISTINCT visit) AS n FROM (SELECT page, visit, row_number() OVER (PARTITION BY region ORDER BY visit) AS r FROM visits) AS x WHERE r > 1 GROUP BY page";
    for ([_]struct { usize, bool }{ .{ 46_666_667, false }, .{ 46_666_666, true } }) |case| {
        const memory, const waits = case;
        try t.expectEqual(if (waits) Wait.always else .no, (try firstGroupingWith(arena.allocator(), windowed, .usual, memory)).values_wait);
    }
    // UNION ALL has both, and what nobody knows is no reason to wait, however little memory there is.
    const both = "SELECT region, count(DISTINCT visit) AS n FROM (SELECT * FROM visits UNION ALL SELECT * FROM visits) AS x GROUP BY region";
    try t.expectEqual(.no, (try firstGroupingWith(arena.allocator(), both, .usual, 85_333_334)).values_wait);
    try t.expectEqual(.always, (try firstGroupingWith(arena.allocator(), both, .usual, 85_333_333)).values_wait);
    try t.expectEqual(.no, (try firstGroupingWith(arena.allocator(), "SELECT b, count(DISTINCT a) AS n FROM t GROUP BY b", .usual, 1 << 20)).values_wait);
    // For the values of two calls it takes twice as much.
    const two = "SELECT region, count(DISTINCT visit) AS n, count(DISTINCT person + 1) AS m FROM visits GROUP BY region";
    for ([_]struct { usize, bool }{ .{ 85_333_334, false }, .{ 85_333_333, true } }) |case| {
        const memory, const waits = case;
        try t.expectEqual(if (waits) Wait.always else .unless_uneven, (try firstGroupingWith(arena.allocator(), two, .tried, memory)).values_wait);
    }
}

test "plan: values get a bit each only if the footers say that few groups have numbers that lie close together" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const visits = for (tables) |table| {
        if (std.mem.eql(u8, table.name, "visits")) break table;
    } else unreachable;
    const By = enum { region, plain };
    // A region is one of 1,500, and nobody knows of how many places `plain` is one. There are a million rows.
    for ([_]struct { By, i64, bool, bool, bool }{
        // Where the keys are few, a byte for each row is enough for the bits of all groups, or some of the values wait.
        .{ .region, 5327, false, true, false },
        .{ .region, 5328, false, true, true },
        // Where they may be many the values wait, but not those of very frequent keys, which can still have bits.
        .{ .plain, 5328, false, true, true },
        // If the numbers lie far apart, all workers make the groups of keys and values.
        .{ .plain, 1 << 40, false, false, false },
        .{ .region, 1 << 40, false, false, false },
        // With --scan-all nobody asks the footers.
        .{ .region, 5327, true, false, false },
        .{ .plain, 5328, true, false, false },
    }) |case| {
        const by, const last, const scan_all, const bits, const wait = case;
        errdefer std.debug.print("{t}, to {d}, scan_all {}\n", .{ by, last, scan_all });
        var facts: [8]c.ColumnFacts = @splat(.{});
        facts[4].bounds = .{ .lo = 0, .hi = last };
        var source = visits;
        source.facts.?.about = known(&facts);
        const Of = struct {
            fn describe(ctx: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
                return @as(*const c.Source, @ptrCast(@alignCast(ctx.?))).*;
            }
        };
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = a, .parse = parse };
        for ([_][]const u8{ "", ", count(DISTINCT address) AS m" }) |more| {
            const sql = try std.fmt.allocPrint(a, "SELECT {t}, count(DISTINCT visit) AS n{s} FROM visits GROUP BY {t}", .{ by, more, by });
            const bound = try joins.ordered(a, &programs, try bind.bind(a, &programs, .{ .ctx = &source, .describe = Of.describe }, sql, .{}));
            const plan = try choose.choose(a, &bound, &programs, .{ .workers = 2, .scan_all = scan_all });
            const grouping = for (plan.attempts[usualIn(plan.attempts)].steps) |step| {
                if (step.op == .group) break step.op.group;
            } else return error.NoGroup;
            // If another call's values have no bits, all of them wait, or none.
            if (more.len > 0) {
                try t.expectEqual(.no, grouping.values_wait);
                continue;
            }
            try t.expectEqual(if (wait) Wait.always else .no, grouping.values_wait);
            try t.expectEqual(@as(usize, if (bits or wait) 1 else 2), grouping.keys.len);
            try t.expectEqual(bits, grouping.values_within.len > 0);
            if (bits) try t.expectEqual(c.KeysPlan.Span{ .lo = 0, .hi = last }, grouping.values_within[0].?);
        }
    }
}

test "plan: a key that was joined to the rows has as many groups as all row groups of its table" {
    const Of = struct {
        last: i64,

        fn describe(ctx: ?*anyopaque, a: std.mem.Allocator, name: []const u8) !c.Source {
            const of: *const @This() = @ptrCast(@alignCast(ctx.?));
            const sold = std.mem.eql(u8, name, "sold");
            const facts = try a.dupe(c.ColumnFacts, &.{ .{ .bounds = .{ .lo = 0, .hi = if (sold) of.last else 999 } }, .{} });
            return .{
                .name = name,
                .versions = &.{"1"},
                .replayable = true,
                .schema = &.{
                    .{ .name = "id", .meaning = .int64 },
                    .{ .name = "place", .meaning = .text },
                },
                .facts = .{
                    .rows = if (sold) 1_000_000 else 1000,
                    .segments = 10,
                    .unpacked = if (sold) &.{ 8_000_000, 1_000_000 } else &.{ 8000, 4000 },
                    // Ten places in each row group, as far as anybody can tell.
                    .dictionaries = &.{ null, 400 },
                    .about = known(facts),
                },
            };
        }
    };
    const joined = "SELECT shops.place, count(DISTINCT sold.id) AS n FROM sold JOIN shops ON sold.id = shops.id GROUP BY shops.place";
    const left = "SELECT shops.place, count(DISTINCT sold.id) AS n FROM sold LEFT JOIN shops ON sold.id = shops.id GROUP BY shops.place";
    const own = "SELECT sold.place, count(DISTINCT sold.id) AS n FROM sold JOIN shops ON sold.id = shops.id GROUP BY sold.place";
    // A byte for each of a million rows is enough for the bits of all groups, or some of the values wait.
    for ([_]struct { []const u8, i64, bool, bool }{
        .{ joined, 79_999, false, true },
        .{ joined, 80_000, true, true },
        .{ left, 79_999, false, true },
        .{ left, 80_000, true, true },
        // If the rows that are read have the key, only those of a row group count.
        .{ own, 799_999, false, true },
        .{ own, 800_000, false, false },
    }) |case| {
        const sql, const last, const wait, const bits = case;
        errdefer std.debug.print("{s}, to {d}\n", .{ sql, last });
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = a, .parse = parse };
        var of: Of = .{ .last = last };
        const bound = try joins.ordered(a, &programs, try bind.bind(a, &programs, .{ .ctx = &of, .describe = Of.describe }, sql, .{}));
        const plan = try choose.choose(a, &bound, &programs, .{ .workers = 2 });
        const grouping = for (plan.attempts[usualIn(plan.attempts)].steps) |step| {
            if (step.op == .group) break step.op.group;
        } else return error.NoGroup;
        try t.expectEqual(if (wait) Wait.always else .no, grouping.values_wait);
        const within = if (grouping.values_within.len > 0) grouping.values_within[0] else null;
        try t.expectEqual(if (bits) c.KeysPlan.Span{ .lo = 0, .hi = last } else null, within);
    }
}

test "plan: rows that are kept for several others are looked at as they are, and a file by its codes" {
    // What several read is kept, unless there is so little memory that each of them reads the file once more.
    const x = "WITH x AS (SELECT b FROM t WHERE a > 1) ";
    const top = "SELECT * FROM (SELECT b, count(*) AS n FROM x GROUP BY b ORDER BY n DESC LIMIT 5) q ";
    const more = "UNION ALL SELECT b, CAST(1 AS BIGINT) FROM x ";
    for ([_]struct { []const u8, bool }{
        .{ x ++ top, true },
        .{ x ++ top ++ more, false },
        .{ x ++ top ++ more ++ more, false },
        .{ x ++ "SELECT * FROM (SELECT b, count(*) AS n FROM t GROUP BY b ORDER BY n DESC LIMIT 5) q " ++ more ++ more, true },
    }) |case| {
        const sql, const from_file = case;
        errdefer std.debug.print("in {s}\n", .{sql});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = a, .parse = parse };
        const written = try bind.bind(a, &programs, .{ .describe = describe }, sql, .{});
        const bound = try joins.ordered(a, &programs, written);
        const plan = try choose.choose(a, &bound, &programs, .{ .workers = 2, .memory = 20 << 20 });
        var looks: usize = 0;
        for (plan.attempts) |attempt| for (attempt.phases) |phase| for (phase.arms) |arm| {
            const last = attempt.steps[phase.into.index()];
            if (last.op != .group or last.op.group.loop != .candidates) continue;
            looks += 1;
            const from = attempt.steps[arm.read.index()];
            if (from_file) try t.expect(from.op == .read);
            if (from.op == .read) try t.expectEqual(.codes, from.op.read.mode);
        };
        try t.expect(looks > 0);
    }
}

test "plan: groups are left out only where nobody can tell" {
    for ([_]struct { []const u8, std.meta.Tag(c.GroupPlan.Loop) }{
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a ORDER BY a LIMIT 5", .first },
        .{ "SELECT DISTINCT b FROM t ORDER BY b LIMIT 5", .first },
        .{ "SELECT b, count(*) AS n FROM t GROUP BY b ORDER BY n DESC LIMIT 5", .candidates },
        // The limit on how many there are, and too few values for it to be worth it.
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a ORDER BY a LIMIT 4096", .first },
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a ORDER BY a LIMIT 4097", .general },
        .{ "SELECT b, sum(d) AS s FROM few GROUP BY b ORDER BY b LIMIT 9", .first },
        // The same for those that appear first. With several keys, one that has enough values does.
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a LIMIT 5", .first },
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a LIMIT 4097", .general },
        .{ "SELECT b, sum(d) AS s FROM few GROUP BY b LIMIT 9", .first },
        .{ "SELECT b, sum(d) AS s FROM few GROUP BY b LIMIT 10", .coded },
        .{ "SELECT b, a, sum(d) AS s FROM few GROUP BY b, a LIMIT 10", .first },
        .{ "SELECT a + 1 AS k, sum(d) AS s FROM t GROUP BY a + 1 LIMIT 5", .general },
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a HAVING sum(d) > 1 LIMIT 5", .general },
        .{ "SELECT a, sum(d) AS s FROM unpinned GROUP BY a LIMIT 5", .general },
        .{ "SELECT a, sum(d) AS s FROM t WHERE 1 // a > 0 GROUP BY a LIMIT 5", .general },
        .{ "SELECT a, 1 // a AS x FROM t GROUP BY a LIMIT 5", .general },
        // Nothing but keys: there is no second read that the first has to agree with.
        .{ "SELECT DISTINCT b, a FROM t LIMIT 5", .first },
        .{ "SELECT DISTINCT a + 1 AS x FROM t LIMIT 5", .general },
        .{ "SELECT DISTINCT a FROM unpinned LIMIT 5", .first },
        .{ "SELECT DISTINCT a FROM unpinned ORDER BY a LIMIT 5", .first },
        // But if there are too few, the rows are read again from the beginning.
        .{ "SELECT DISTINCT a FROM once LIMIT 5", .general },
        .{ "SELECT DISTINCT a FROM once ORDER BY a LIMIT 5", .general },
        .{ "SELECT a FROM once GROUP BY a LIMIT 5", .general },
        .{ "SELECT DISTINCT a FROM t WHERE 1 // a > 0 LIMIT 5", .general },
        .{ "SELECT DISTINCT b FROM few LIMIT 40", .first },
        .{ "SELECT DISTINCT b FROM few LIMIT 41", .coded },
        // The key isn't a column of the file, or others need the groups too, or some of them drop out.
        .{ "SELECT a + 1 AS k, sum(d) AS s FROM t GROUP BY a + 1 ORDER BY k LIMIT 5", .general },
        .{ "SELECT a, sum(d) AS s FROM t GROUP BY a HAVING sum(d) > 1 ORDER BY a LIMIT 5", .general },
        .{ "SELECT a, sum(d) AS s FROM unpinned GROUP BY a ORDER BY a LIMIT 5", .general },
        // Something could fail for a group that isn't wanted.
        .{ "SELECT a, 1 // a AS x FROM t GROUP BY a ORDER BY a DESC LIMIT 1", .general },
        .{ "SELECT a FROM t GROUP BY a ORDER BY a DESC, 1 // a LIMIT 1", .general },
        .{ "SELECT a, sum(a * a) AS s FROM t GROUP BY a ORDER BY a LIMIT 5", .general },
        .{ "SELECT b, count(*) AS n, 1 // count(*) AS x FROM t GROUP BY b ORDER BY n DESC LIMIT 5", .general },
    }) |case| {
        errdefer std.debug.print("in {s}\n", .{case[0]});
        try t.expectEqual(case[1], try quickLoop(case[0]));
    }
}

test "plan: rows are counted before they are grouped only where nobody can tell" {
    for ([_]struct { []const u8, bool }{
        .{ "SELECT a, count(*) AS n FROM t GROUP BY a ORDER BY n DESC LIMIT 5", true },
        .{ "SELECT a, b, min(d), count(*) FROM t WHERE a > 1 GROUP BY a, b ORDER BY 4 DESC, 3 LIMIT 5 OFFSET 2", true },
        .{ "SELECT a, count(*) AS n FROM t GROUP BY a ORDER BY n DESC, a LIMIT 5", true },
        .{ "SELECT b, sum(d) AS s FROM t GROUP BY b ORDER BY count(*) DESC LIMIT 5", true },
        .{ "SELECT a, count(*) AS n, count(DISTINCT b) AS m FROM t GROUP BY a ORDER BY n DESC LIMIT 5", true },
        // What fails below the groups fails for all rows, and in either read for the same one first.
        .{ "SELECT a, count(*) AS n FROM t WHERE 1 // a > 0 GROUP BY a ORDER BY n DESC LIMIT 5", true },
        .{ "SELECT o_custkey, count(*), sum(o_orderkey) FROM orders GROUP BY 1 ORDER BY 2 DESC LIMIT 5", true },
        // So do keys, whether they are counted or follow from those that are: the look works them out for all rows.
        .{ "SELECT 1 // a AS k, count(*) AS n FROM t GROUP BY 1 // a ORDER BY n DESC LIMIT 5", true },
        .{ "SELECT a, a - 1 AS b, 1 // a AS c, count(*) AS n FROM t GROUP BY a, a - 1, 1 // a ORDER BY n DESC LIMIT 5", true },
        .{ "SELECT o_custkey - 1 AS k, count(*) AS n FROM orders GROUP BY o_custkey - 1 ORDER BY n DESC LIMIT 5", true },
        // Something could fail for a group that isn't wanted, or for a row of one.
        .{ "SELECT a, count(*) AS n, sum(a::DECIMAL(38, 0)) AS s FROM t GROUP BY a ORDER BY n DESC LIMIT 1", false },
        .{ "SELECT a, count(*) AS n, sum(1 // a) AS s FROM t GROUP BY a ORDER BY n DESC LIMIT 5", false },
        .{ "SELECT a, count(*) AS n, 1 // count(*) AS x FROM t GROUP BY a ORDER BY n DESC LIMIT 5", false },
        // Another order, or another count.
        .{ "SELECT a, count(*) AS n FROM t GROUP BY a ORDER BY n LIMIT 5", false },
        .{ "SELECT a, count(*) AS n FROM t GROUP BY a ORDER BY n DESC", false },
        .{ "SELECT a, count(*) AS n FROM t GROUP BY a ORDER BY n DESC LIMIT 0", false },
        .{ "SELECT a, count(b) AS n FROM t GROUP BY a ORDER BY n DESC LIMIT 5", false },
        .{ "SELECT a, count(*) FILTER (WHERE d > 1) AS n FROM t GROUP BY a ORDER BY n DESC LIMIT 5", false },
        .{ "SELECT a, count(*) AS n, sum(d) AS s FROM t GROUP BY a ORDER BY s DESC, n DESC LIMIT 5", false },
        // Some that are counted drop out later, or there are few, or the rows may be others the next time.
        .{ "SELECT a, count(*) AS n FROM t GROUP BY a HAVING count(*) < 9 ORDER BY n DESC LIMIT 5", false },
        .{ "SELECT b, count(*) AS n FROM few GROUP BY b ORDER BY n DESC LIMIT 10", false },
        .{ "SELECT a, count(*) AS n FROM unpinned GROUP BY a ORDER BY n DESC LIMIT 5", false },
        .{ "SELECT a, count(*) AS n FROM once GROUP BY a ORDER BY n DESC LIMIT 5", false },
    }) |case| {
        errdefer std.debug.print("in {s}\n", .{case[0]});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const written = try bind.bind(arena.allocator(), &programs, .{ .describe = describe }, case[0], .{});
        const bound = try joins.ordered(arena.allocator(), &programs, written);
        const plan = try choose.choose(arena.allocator(), &bound, &programs, .{ .workers = 2 });
        // With fixed sizes always, and before that where it costs little to read twice, if the groups aren't few.
        const quickly = std.mem.indexOf(u8, case[0], "FROM orders") != null;
        const looks: []const ?c.CellsPlan.How = if (quickly)
            &.{ null, .written, null, .{ .in_cells = 64 << 20 }, .written, null }
        else // nobody knows how many rows there are
            &.{ .{ .in_cells = 64 << 20 }, .{ .in_cells = 16 << 20 }, null };
        for (plan.attempts, 0..) |attempt, i| {
            const counted = for (attempt.steps) |step| {
                if (step.op == .cells) break step.op.cells;
            } else null;
            const here = counted != null;
            const after = plan.attempts.len - 1 - i;
            const look: ?c.CellsPlan.How = if (case[1] and after < looks.len) looks[looks.len - 1 - after] else null;
            try t.expectEqual(look, if (counted) |one| one.how else null);
            for (attempt.steps) |step| if (step.op == .group) {
                const few = step.op.group.few;
                try t.expectEqual(case[1] and quickly and i == 0, few != null);
                // What it goes by is what the look goes by.
                if (few) |tries| for (plan.attempts) |other| for (other.steps) |later| if (later.op == .group) if (later.op.group.only) |only| {
                    try t.expectEqual(only.wanted, tries.wanted);
                    try t.expectEqual(only.total, tries.total);
                };
            };
            const only = for (attempt.steps) |step| {
                if (step.op == .group and step.op.group.only != null) break step;
            } else null;
            try t.expectEqual(here, only != null);
            if (!here) continue;
            const fixed = !quickly or i > 1;
            try t.expectEqual(fixed, attempt.budget.fixed);
            try t.expectEqual(@as(usize, if (fixed) 1 else 2), attempt.workers);
            const group = only.?.op.group;
            const total = group.totals[group.only.?.total];
            try t.expectEqual(c.Total{ .keep = .count }, total);
            try t.expect(std.mem.indexOfScalar(c.StepId, only.?.inputs, group.only.?.cells.step) != null);
            // Among equal ones the first are wanted, unless the sort has a second key.
            const alone = std.mem.indexOf(u8, case[0], "DESC, ") == null;
            const ties: c.GroupPlan.Only.Ties = if (alone) .by_position else .open;
            try t.expectEqual(ties, group.only.?.ties);
            try t.expectEqual(!alone, counted.?.must_repeat);
            try t.expectEqual(group.only.?.wanted, counted.?.wanted);
            if (alone) try t.expectEqual(@as(c.GroupPlan.Order, if (fixed) .kept else .told), group.order);
        }
    }
}

test "plan: the look at the keys says which of them can fail" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const sql = "SELECT a, a - 1 AS b, count(*) AS n FROM t GROUP BY a, a - 1 ORDER BY n DESC LIMIT 5";
    const said = try explained(arena.allocator(), parse, sql, .{ .workers = 2 });
    try t.expect(std.mem.indexOf(u8, said, "about how many rows there are of each a, in at most 64 MiB, unless a row fails in a - 1\n") != null);
}

test "plan: rows are written down only if there can be room for all of them" {
    const huge = comptime huge: {
        var source = keyed("huge", 1, &.{ .{ "k", .int64, null }, .{ "v", .int64, null } });
        source.facts.?.rows = 1 << 62;
        break :huge source;
    };
    // Rows are counted, but there are no row groups, so none of them has a dictionary.
    const plain = comptime plain: {
        var source = keyed("plain", 1_500_000, &.{.{ "k", .int64, null }});
        source.facts.?.segments = null;
        break :plain source;
    };
    // Most values of the key come from dictionaries, so all that is stored of it takes so few bytes.
    const listed = comptime listed: {
        var source = keyed("listed", 1_500_000, &.{.{ "k", .int64, null }});
        source.facts.?.unpacked = &.{100_000};
        source.facts.?.dictionaries = &.{50_000};
        break :listed source;
    };
    // As few bytes, but they are differences, and each row has another value.
    const rising = comptime rising: {
        var source = keyed("rising", 1_500_000, &.{.{ "k", .int64, null }});
        source.facts.?.unpacked = &.{100_000};
        source.facts.?.dictionaries = &.{null};
        break :rising source;
    };
    const Of = struct {
        fn describe_(ctx: ?*anyopaque, a: std.mem.Allocator, name: []const u8) !c.Source {
            for ([_]c.Source{ huge, plain, listed, rising }) |source| if (std.mem.eql(u8, name, source.name)) return source;
            return describe(ctx, a, name);
        }
    };
    const all = 1_500_000 * @sizeOf(u64);
    const two = "SELECT o_custkey, o_orderdate, count(*) AS n FROM orders GROUP BY o_custkey, o_orderdate ORDER BY n DESC LIMIT 10";
    for ([_]struct { []const u8, ?usize, usize }{
        // With two keys each row is written down by itself.
        .{ two, null, 2 },
        .{ two, 2 * all, 2 },
        // Only one worker does where all of them may need more than there is.
        .{ two, 2 * all - 1, 1 },
        .{ two, all, 1 },
        .{ two, all - 1, 0 },
        .{ "SELECT k, d, count(*) AS n FROM (SELECT o_custkey AS k, o_orderdate AS d FROM orders) GROUP BY k, d " ++
            "ORDER BY n DESC LIMIT 10", all - 1, 0 },
        .{ "SELECT k, count(*) AS n FROM plain GROUP BY k ORDER BY n DESC LIMIT 10", all, 1 },
        .{ "SELECT k, count(*) AS n FROM plain GROUP BY k ORDER BY n DESC LIMIT 10", all - 1, 0 },
        .{ "SELECT k, count(*) AS n FROM listed GROUP BY k ORDER BY n DESC LIMIT 10", 400_000, 2 },
        .{ "SELECT k, count(*) AS n FROM listed GROUP BY k ORDER BY n DESC LIMIT 10", 400_000 - 1, 1 },
        .{ "SELECT k, count(*) AS n FROM rising GROUP BY k ORDER BY n DESC LIMIT 10", 400_000, 1 },
        // One key can come in codes, and then once for many rows. So can one that the other keys follow from.
        .{ "SELECT o_custkey, count(*) AS n FROM orders GROUP BY o_custkey ORDER BY n DESC LIMIT 10", 1 << 20, 1 },
        .{ "SELECT k, count(*) AS n FROM (SELECT o_custkey AS k FROM orders) GROUP BY k ORDER BY n DESC LIMIT 10", 1 << 20, 1 },
        .{ "SELECT k, l, count(*) AS n FROM (SELECT o_custkey AS k, o_custkey AS l FROM orders) GROUP BY k, l " ++
            "ORDER BY n DESC LIMIT 10", 1 << 20, 1 },
        // Nobody knows how many are left of these.
        .{ "SELECT o_custkey, o_orderdate, count(*) AS n FROM orders WHERE o_orderkey > 9 GROUP BY o_custkey, o_orderdate " ++
            "ORDER BY n DESC LIMIT 10", 1 << 20, 1 },
        // More bytes than there are addresses.
        .{ "SELECT k, v, count(*) AS n FROM huge GROUP BY k, v ORDER BY n DESC LIMIT 10", 1 << 30, 0 },
    }) |case| {
        const sql, const memory, const writes = case;
        errdefer std.debug.print("{s}, {?d}\n", .{ sql, memory });
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const written = try bind.bind(arena.allocator(), &programs, .{ .describe = Of.describe_ }, sql, .{});
        const bound = try joins.ordered(arena.allocator(), &programs, written);
        const plan = try choose.choose(arena.allocator(), &bound, &programs, .{ .workers = 2, .memory = memory });
        var looks: std.EnumArray(std.meta.Tag(c.CellsPlan.How), usize) = .initFill(0);
        var few: usize = 0;
        for (plan.attempts, 0..) |attempt, i| {
            for (attempt.steps) |step| switch (step.op) {
                .cells => |cells| looks.getPtr(cells.how).* += 1,
                .group => |group| few += @intFromBool(group.few != null),
                else => {},
            };
            // Whatever is left out, each leads to the next one that is there.
            if (i + 1 < plan.attempts.len) {
                const next = for (attempt.edges) |edge| {
                    if (edge.reason == .capacity) break edge.target;
                } else return error.NoEdge;
                try t.expectEqual(i + 1, next);
            }
        }
        // First as many cells as there may be, and then fewer if the rows can need more than those. All workers count in
        // them too if there can be too little memory.
        const sizes: usize = if (std.mem.indexOf(u8, sql, "huge") != null) 2 else 1;
        try t.expectEqual(sizes * @as(usize, if (memory == null) 1 else 2), looks.get(.in_cells));
        try t.expectEqual(writes, looks.get(.written));
        try t.expectEqual(1, few);
        // Fewer cells hardly tell more apart, so the usual way comes before them if these don't.
        const usual = for (plan.attempts, 0..) |attempt, i| {
            if (attempt.budget.fixed) break i - 1;
        } else unreachable;
        for (plan.attempts, 0..) |attempt, i| for (attempt.steps) |step| if (step.op == .cells) for (attempt.edges) |edge| {
            const jumps = i < usual and step.op.cells.how == .in_cells;
            if (edge.reason == .proof) try t.expectEqual(if (jumps) usual else i + 1, edge.target);
        };
    }
}

test "plan: groups aren't made to see whether they are few if the values of count(DISTINCT x) can be groups too" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]struct { []const u8, bool }{
        .{ "SELECT place, count(DISTINCT visit) AS n, count(*) AS m FROM visits GROUP BY place ORDER BY m DESC LIMIT 10", true },
        .{ "SELECT place, count(DISTINCT address) AS n, count(*) AS m, sum(person) AS s FROM visits GROUP BY place ORDER BY m DESC, place LIMIT 10", true },
        // Nothing is told apart here, or an average can't be put together, or there are values of two kinds.
        .{ "SELECT place, count(*) AS m FROM visits GROUP BY place ORDER BY m DESC LIMIT 10", false },
        .{ "SELECT place, count(DISTINCT visit) AS n, count(*) AS m, avg(person) AS s FROM visits GROUP BY place ORDER BY m DESC LIMIT 10", false },
        .{ "SELECT place, count(DISTINCT visit) AS n, count(DISTINCT address) AS o, count(*) AS m FROM visits GROUP BY place ORDER BY m DESC LIMIT 10", false },
    }) |case| for ([_]?usize{ null, 1 << 30, 1 << 20 }) |memory| {
        const sql, const splits = case;
        errdefer std.debug.print("{s}, {?d}\n", .{ sql, memory });
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = a, .parse = parse };
        const written = try bind.bind(a, &programs, .{ .describe = describe }, sql, .{});
        const bound = try joins.ordered(a, &programs, written);
        const plan = try choose.choose(a, &bound, &programs, .{ .workers = 2, .memory = memory });
        const Of = struct {
            fn cells(one: c.Attempt) bool {
                return for (one.steps) |step| {
                    if (step.op == .cells) break true;
                } else false;
            }
            fn group(one: c.Attempt) c.GroupPlan {
                return for (one.steps) |step| {
                    if (step.op == .group) break step.op.group;
                } else unreachable;
            }
        };
        const first = plan.attempts[0];
        try t.expectEqual(!splits, Of.group(first).few != null);
        try t.expectEqual(splits, Of.cells(first));
        if (!splits) continue;
        // If the counts leave too many keys, nobody counts once more.
        const next = for (first.edges) |edge| {
            if (edge.reason == .proof) break plan.attempts[edge.target];
        } else unreachable;
        try t.expect(!Of.cells(next) and !next.budget.fixed);
        // Nor does one worker get most of the rows that are left, if there is room for the other way.
        try t.expectEqual(if (memory == 1 << 20) Wait.always else .unless_uneven, Of.group(first).values_wait);
        if (memory != 1 << 20) try t.expectEqual(2, Of.group(next).keys.len);
    };
}

test "plan: rows are counted once more in fewer cells only if these have no room for all that they can need" {
    for ([_]struct { ?u64, []const usize }{
        .{ 0, &.{64 << 10} },
        .{ 1024, &.{64 << 10} },
        .{ 1025, &.{ 64 << 10, 8 << 10 } },
        .{ 1 << 62, &.{ 64 << 10, 8 << 10 } },
        .{ null, &.{ 64 << 10, 8 << 10 } },
    }) |case| for ([_]?usize{ null, 1 << 20, 1 << 30 }) |memory| for ([_]?u64{ 1, null }) |segments| {
        errdefer std.debug.print("{?d} rows, {?d} row groups, {?d} bytes\n", .{ case[0], segments, memory });
        const Of = struct {
            rows: ?u64,
            segments: ?u64,
            fn describe_(ctx: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
                const of: *const @This() = @ptrCast(@alignCast(ctx.?));
                var source = keyed("some", 1, &.{ .{ "k", .int64, null }, .{ "v", .int64, null } });
                source.facts.?.rows = of.rows;
                source.facts.?.segments = of.segments;
                return source;
            }
        };
        var of: Of = .{ .rows = case[0], .segments = segments };
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const sql = "SELECT k, v, count(*) AS n FROM some GROUP BY k, v ORDER BY n DESC LIMIT 10";
        const written = try bind.bind(arena.allocator(), &programs, .{ .ctx = &of, .describe = Of.describe_ }, sql, .{});
        const bound = try joins.ordered(arena.allocator(), &programs, written);
        const plan = try choose.choose(arena.allocator(), &bound, &programs, .{
            .workers = 2,
            .memory = memory,
            .cells = .{ 64 << 10, 8 << 10 },
        });
        var sizes: std.ArrayList(usize) = .empty;
        for (plan.attempts) |attempt| for (attempt.steps) |step| if (step.op == .cells and step.op.cells.how == .in_cells) {
            try sizes.append(arena.allocator(), step.op.cells.how.in_cells);
            // An attempt that doesn't know the rows takes all the cells it may, and then the other one is missed.
            try t.expectEqual(case[0], step.op.cells.rows);
        };
        // Once with all workers, if there can be too little memory, and once with fixed sizes.
        const times: usize = if (memory != null) 2 else 1;
        try t.expectEqual(times * case[1].len, sizes.items.len);
        for (0..times) |n| try t.expectEqualSlices(usize, case[1], sizes.items[n * case[1].len ..][0..case[1].len]);
    };
}

test "plan: chooser shares DISTINCT totals, strips DISTINCT on MIN/MAX, and skips candidates on FILTER" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    const a = arena.allocator();
    var programs: Programs = .{ .arena = a, .parse = parse };

    const src_schema: c.Schema = &.{
        .{ .name = "k", .meaning = .text },
        .{ .name = "i", .meaning = c.Meaning.int64 },
        .{ .name = "p", .meaning = .boolean },
    };
    const p_k = try programs.column(src_schema, 0);
    const p_i = try programs.column(src_schema, 1);
    const p_p = try programs.column(src_schema, 2);

    const out_schema: c.Schema = &.{
        .{ .name = "k", .meaning = .text },
        .{ .name = "sdi", .meaning = c.Meaning.int128, .nullable = true },
        .{ .name = "adi", .meaning = c.Meaning.float64, .nullable = true },
        .{ .name = "cdi", .meaning = c.Meaning.int64 },
        .{ .name = "sdif", .meaning = c.Meaning.int128, .nullable = true },
        .{ .name = "mini", .meaning = c.Meaning.int64, .nullable = true },
        .{ .name = "mindi", .meaning = c.Meaning.int64, .nullable = true },
    };
    const sources = [_]c.Source{.{ .name = "t", .schema = src_schema, .versions = &.{"1"}, .replayable = true }};
    const rels = [_]c.Bound.Relation{
        .{ .inputs = &.{}, .schema = src_schema, .does = .{ .source = .{ .id = .of(0), .columns = &.{ .of(0), .of(1), .of(2) } } } },
        .{
            .inputs = &.{.of(0)},
            .schema = out_schema,
            .does = .{ .group = .{
                .keys = &.{p_k},
                .calls = &.{
                    .{ .kind = .sum, .arg = p_i, .distinct = true },
                    .{ .kind = .avg, .arg = p_i, .distinct = true },
                    .{ .kind = .count, .arg = p_i, .distinct = true },
                    .{ .kind = .sum, .arg = p_i, .filter = p_p, .distinct = true },
                    .{ .kind = .min, .arg = p_i },
                    .{ .kind = .min, .arg = p_i, .distinct = true },
                },
            } },
        },
    };
    const bound: c.Bound = .{ .sources = &sources, .relations = &rels, .evaluator = programs.evaluator(), .root = .of(1) };
    const plan = try choose.choose(a, &bound, &programs, .{});
    const gp = for (plan.attempts[0].steps) |step| {
        if (step.op == .group) break step.op.group;
    } else return error.NoGroup;

    // 6 calls collapse to 4 totals:
    //   0: sum(distinct i) [.int, distinct=.int]   -- shared by calls 0 and 1
    //   1: count(distinct i) [.count, distinct=.int] -- shared by calls 1 and 2
    //   2: sum(distinct i) filter p [.int, filter=p, distinct=.int]
    //   3: min(i) [.min_int, distinct=null]        -- shared by calls 4 and 5 (DISTINCT stripped)
    try t.expectEqual(@as(usize, 4), gp.totals.len);
    try t.expectEqual(@as(?c.Lane, .int), gp.totals[0].distinct);
    try t.expectEqual(@as(?c.Lane, .int), gp.totals[1].distinct);
    try t.expectEqual(@as(?c.ProgramId, p_p), gp.totals[2].filter);
    try t.expectEqual(@as(?c.Lane, null), gp.totals[3].distinct);
    try t.expectEqual(@as(u32, 0), gp.answers[0].of);
    try t.expectEqual(@as(u32, 0), gp.answers[1].of);
    try t.expectEqual(@as(?u32, 1), gp.answers[1].count);
    try t.expectEqual(@as(u32, 1), gp.answers[2].of);
    try t.expectEqual(@as(u32, 3), gp.answers[4].of);
    try t.expectEqual(@as(u32, 3), gp.answers[5].of);

    // Filtered count(*) + ORDER BY DESC LIMIT must not pick the `.candidates` two-pass plan.
    const rels_cand = [_]c.Bound.Relation{
        .{ .inputs = &.{}, .schema = src_schema, .does = .{ .source = .{ .id = .of(0), .columns = &.{ .of(0), .of(1), .of(2) } } } },
        .{
            .inputs = &.{.of(0)},
            .schema = &.{
                .{ .name = "k", .meaning = .text },
                .{ .name = "n", .meaning = c.Meaning.int64 },
            },
            .does = .{ .group = .{
                .keys = &.{p_k},
                .calls = &.{.{ .kind = .count, .filter = p_p }},
            } },
        },
        .{
            .inputs = &.{.of(1)},
            .schema = &.{
                .{ .name = "k", .meaning = .text },
                .{ .name = "n", .meaning = c.Meaning.int64 },
            },
            .does = .{ .sort = .{
                .keys = &.{.{ .expr = try programs.column(&.{
                    .{ .name = "k", .meaning = .text },
                    .{ .name = "n", .meaning = c.Meaning.int64 },
                }, 1), .direction = .desc, .nulls = .last }},
                .limit = 5,
            } },
        },
    };
    const bound_cand: c.Bound = .{ .sources = &sources, .relations = &rels_cand, .evaluator = programs.evaluator(), .root = .of(2) };
    const plan_cand = try choose.choose(a, &bound_cand, &programs, .{ .workers = 2 });
    for (plan_cand.attempts[0].steps) |step| {
        if (step.op == .group) try t.expect(step.op.group.loop != .candidates);
    }
}

test "plan: SELECT DISTINCT groups by selected expressions with zero calls" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    // Single-column DISTINCT binds to a single-key grouping with zero calls.
    const single = try explained(a, parse, "SELECT DISTINCT a FROM t", .{});
    try t.expect(std.mem.indexOf(u8, single, "-> group by a\n") != null);
    var p_single: Programs = .{ .arena = a, .parse = parse };
    const b_single = try bind.bind(a, &p_single, .{ .describe = describe }, "SELECT DISTINCT a FROM t", .{});
    try t.expectEqual(@as(usize, 1), b_single.relations[b_single.root.index()].schema.len);
    try t.expectEqualStrings("a", b_single.relations[b_single.root.index()].schema[0].name);

    // Plain DISTINCT with ORDER BY and LIMIT.
    const plain = try explained(a, parse, "SELECT DISTINCT a, b FROM t ORDER BY b DESC, a LIMIT 5", .{});
    try t.expect(std.mem.indexOf(u8, plain, "-> group by a, b\n") != null);
    try t.expect(std.mem.indexOf(u8, plain, "order by b desc nulls last, a asc nulls last, limit 5") != null);

    // DISTINCT over expression and alias ORDER BY.
    const expr = try explained(a, parse, "SELECT DISTINCT a + 1 AS x FROM t ORDER BY x DESC", .{});
    try t.expect(std.mem.indexOf(u8, expr, "-> group by a + 1\n") != null);

    // DISTINCT over an aggregate result: GROUP BY runs first, DISTINCT groups the aggregate outputs.
    const over_agg = try explained(a, parse, "SELECT DISTINCT count(*) AS c FROM t GROUP BY a ORDER BY c", .{});
    const g1 = std.mem.indexOf(u8, over_agg, "-> group by a: count(*)\n") orelse return error.TestUnexpectedResult;
    const g2 = std.mem.indexOfPos(u8, over_agg, g1, "-> group by count(*)\n") orelse return error.TestUnexpectedResult;
    try t.expect(g2 > g1);

    // SELECT DISTINCT * expands all columns as group keys.
    const star = try explained(a, parse, "SELECT DISTINCT * FROM t", .{});
    try t.expect(std.mem.indexOf(u8, star, "-> group by a, b, d, f\n") != null);

    // Duplicate select expression deduplicates the grouping key list.
    var p_dup: Programs = .{ .arena = a, .parse = parse };
    const b_dup = try bind.bind(a, &p_dup, .{ .describe = describe }, "SELECT DISTINCT a, a AS a2 FROM t", .{});
    const dup_grp = for (b_dup.relations) |rel| {
        if (rel.does == .group) break rel.does.group;
    } else return error.TestUnexpectedResult;
    try t.expectEqual(@as(usize, 1), dup_grp.keys.len);
    try t.expectEqual(@as(usize, 0), dup_grp.calls.len);
    try t.expectEqual(@as(usize, 2), b_dup.relations[b_dup.root.index()].schema.len);

    // ORDER BY expression over distinct columns keeps literals as literals.
    const expr_ord = try explained(a, parse, "SELECT DISTINCT a, 1 AS one, b FROM t ORDER BY a + 1, CASE WHEN b LIKE 'x%' THEN 0 ELSE 1 END", .{});
    try t.expect(std.mem.indexOf(u8, expr_ord, "-> group by a, 1, b\n") != null);
    try t.expect(std.mem.indexOf(u8, expr_ord, "a + 1") != null);
    try t.expect(std.mem.indexOf(u8, expr_ord, "LIKE 'x%'") != null);

    // Unselected ORDER BY column is refused.
    for ([_][2][]const u8{
        .{ "SELECT DISTINCT a FROM t ORDER BY b", "ORDER BY b must be in the SELECT DISTINCT list" },
        .{ "SELECT DISTINCT a FROM t ORDER BY a, a + b DESC", "ORDER BY a + b must be in the SELECT DISTINCT list" },
        .{ "SELECT DISTINCT a + 1 AS x FROM t ORDER BY x, a", "ORDER BY a must be in the SELECT DISTINCT list" },
    }) |case| {
        const diag = try refusal(case[0], error.ColumnMustBeGrouped);
        try t.expectEqualStrings(case[1], diag.detail.refused.get());
    }
    _ = try refusal("SELECT a, count(*) FROM t GROUP BY b", error.ColumnMustBeGrouped);
}

test "plan: JOIN USING handles inner, left, chained, star visibility, and refusals" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const Extra = struct {
        const l_schema: c.Schema = &.{
            .{ .name = "ax", .meaning = .{ .int = .{} } },
            .{ .name = "k", .meaning = .{ .int = .{} } },
            .{ .name = "av", .meaning = .text },
        };
        const r_schema: c.Schema = &.{
            .{ .name = "bx", .meaning = .{ .int = .{} } },
            .{ .name = "k", .meaning = .{ .int = .{} } },
            .{ .name = "bv", .meaning = .text },
        };
        const c_schema: c.Schema = &.{
            .{ .name = "k", .meaning = .{ .int = .{} } },
            .{ .name = "ax", .meaning = .{ .int = .{} } },
            .{ .name = "cv", .meaning = .text },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "la")) return .{ .name = "la", .schema = l_schema, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "lb")) return .{ .name = "lb", .schema = r_schema, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "lc")) return .{ .name = "lc", .schema = c_schema, .versions = &.{"1"}, .replayable = true };
            return describe(null, undefined, name);
        }
        fn bindOne(alloc: std.mem.Allocator, pr: *lp.arena_t, sql: []const u8) !c.Bound {
            var programs: Programs = .{ .arena = alloc, .parse = pr };
            return bind.bind(alloc, &programs, .{ .describe = desc }, sql, .{});
        }
    };

    // SELECT * hides right USING key.
    const b_star = try Extra.bindOne(a, parse, "SELECT * FROM la JOIN lb USING (k)");
    const star_cols = b_star.relations[b_star.root.index()].schema;
    try t.expectEqual(@as(usize, 5), star_cols.len);
    for (star_cols, [_][]const u8{ "ax", "k", "av", "bx", "bv" }) |f, want| {
        try t.expectEqualStrings(want, f.name);
    }

    // SELECT b.*, a.* keeps both qualified sides' keys.
    const b_qual = try Extra.bindOne(a, parse, "SELECT lb.*, la.* FROM la JOIN lb USING (k)");
    const qual_cols = b_qual.relations[b_qual.root.index()].schema;
    try t.expectEqual(@as(usize, 6), qual_cols.len);
    for (qual_cols, [_][]const u8{ "bx", "k", "bv", "ax", "k_1", "av" }) |f, want| {
        try t.expectEqualStrings(want, f.name);
    }

    // The parser leaves the quotes on here.
    const quoted = try Extra.bindOne(a, parse, "SELECT * FROM la JOIN lb USING (\"k\")");
    try t.expectEqualDeep(b_star.relations[b_star.root.index()].schema, quoted.relations[quoted.root.index()].schema);

    // LEFT JOIN USING keeps unqualified k bound to left, and qualified la.k / lb.k distinct.
    const b_left = try Extra.bindOne(a, parse, "SELECT k, la.k AS ak, lb.k AS bk FROM la LEFT JOIN lb USING (k)");
    try t.expectEqual(@as(usize, 3), b_left.relations[b_left.root.index()].schema.len);
    try t.expect(!b_left.relations[b_left.root.index()].schema[0].nullable);
    try t.expect(!b_left.relations[b_left.root.index()].schema[1].nullable);
    try t.expect(b_left.relations[b_left.root.index()].schema[2].nullable);

    // Chained multi-key USING and same-file-twice USING.
    const b_chain = try Extra.bindOne(a, parse, "SELECT * FROM la JOIN lb USING (k) JOIN lc USING (k, ax)");
    const chain_cols = b_chain.relations[b_chain.root.index()].schema;
    try t.expectEqual(@as(usize, 6), chain_cols.len);
    for (chain_cols, [_][]const u8{ "ax", "k", "av", "bx", "bv", "cv" }) |f, want| {
        try t.expectEqualStrings(want, f.name);
    }
    const b_self = try Extra.bindOne(a, parse, "SELECT count(*) AS n FROM lb AS x JOIN lb AS y USING (k)");
    try t.expectEqual(@as(usize, 1), b_self.relations[b_self.root.index()].schema.len);

    // Duplicate column in USING and RIGHT JOIN USING refuse.
    var p_t: Programs = .{ .arena = a, .parse = parse };
    const b_t_using = try bind.bind(a, &p_t, .{ .describe = Extra.desc }, "SELECT a FROM t JOIN t AS s USING (a)", .{});
    var saw_t_join = false;
    for (b_t_using.relations) |rel| if (rel.does == .join) {
        saw_t_join = true;
    };
    try t.expect(saw_t_join);
    try t.expectEqual(@as(usize, 1), b_t_using.relations[b_t_using.root.index()].schema.len);
    try t.expectEqualStrings("a", b_t_using.relations[b_t_using.root.index()].schema[0].name);

    var p_err: Programs = .{ .arena = a, .parse = parse };
    try t.expectError(error.AmbiguousColumn, bind.bind(a, &p_err, .{ .describe = Extra.desc }, "SELECT * FROM la JOIN lb USING (k, k)", .{}));
    try t.expectError(error.UnsupportedJoin, bind.bind(a, &p_err, .{ .describe = Extra.desc }, "SELECT * FROM la RIGHT JOIN lb USING (k)", .{}));
}

test "plan: comma joins bind in FROM order with WHERE equalities attached when the second table arrives" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const Extra = struct {
        const s_a: c.Schema = &.{
            .{ .name = "ax", .meaning = .{ .int = .{} } },
            .{ .name = "av", .meaning = .text },
        };
        const s_b: c.Schema = &.{
            .{ .name = "bx", .meaning = .{ .int = .{} } },
            .{ .name = "by", .meaning = .{ .int = .{} } },
            .{ .name = "bv", .meaning = .text },
        };
        const s_c: c.Schema = &.{
            .{ .name = "cx", .meaning = .{ .int = .{} } },
            .{ .name = "cy", .meaning = .{ .int = .{} } },
            .{ .name = "cz", .meaning = .{ .int = .{} } },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "ja")) return .{ .name = "ja", .schema = s_a, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "jb")) return .{ .name = "jb", .schema = s_b, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "jc")) return .{ .name = "jc", .schema = s_c, .versions = &.{"1"}, .replayable = true };
            return describe(null, undefined, name);
        }
        fn bindOne(alloc: std.mem.Allocator, pr: *lp.arena_t, sql: []const u8) !c.Bound {
            var programs: Programs = .{ .arena = alloc, .parse = pr };
            return bind.bind(alloc, &programs, .{ .describe = desc }, sql, .{});
        }
    };

    // 2-table comma join with single-table predicate pushed down.
    var p1: Programs = .{ .arena = a, .parse = parse };
    const b2 = try bind.bind(a, &p1, .{ .describe = Extra.desc }, "SELECT ja.ax, jb.bv FROM ja, jb WHERE ja.ax = jb.bx AND jb.by > 2", .{});
    var saw_join = false;
    for (b2.relations) |rel| if (rel.does == .join) {
        saw_join = true;
        try t.expectEqual(c.Join.Kind.inner, rel.does.join.kind);
        try t.expectEqual(@as(usize, 1), rel.does.join.left_keys.len);
    };
    try t.expect(saw_join);

    // 3-table out-of-order comma join stays in FROM order with no reordering projection so joins.ordered sees the chain.
    const b3 = try Extra.bindOne(a, parse, "SELECT * FROM ja, jb, jc WHERE ja.ax = jc.cx AND jc.cy = jb.by");
    const cols3 = b3.relations[b3.root.index()].schema;
    try t.expectEqual(@as(usize, 8), cols3.len);
    for (cols3, [_][]const u8{ "ax", "av", "bx", "by", "bv", "cx", "cy", "cz" }) |f, want| {
        try t.expectEqualStrings(want, f.name);
    }
    var j3_count: usize = 0;
    for (b3.relations) |rel| if (rel.does == .join) {
        try t.expectEqual(c.Join.Kind.inner, rel.does.join.kind);
        if (j3_count == 0) {
            try t.expectEqual(@as(usize, 0), rel.does.join.left_keys.len);
            try t.expectEqual(@as(usize, 0), rel.does.join.right_keys.len);
            try t.expectEqual(@as(?c.ProgramId, null), rel.does.join.residual);
            // Second join consumes the first directly with no reordering projection in between.
        } else {
            try t.expectEqual(@as(usize, 2), rel.does.join.left_keys.len);
            try t.expectEqual(@as(usize, 2), rel.does.join.right_keys.len);
            try t.expect(b3.relations[rel.inputs[0].index()].does == .join);
        }
        j3_count += 1;
    };
    try t.expectEqual(@as(usize, 2), j3_count);

    // Expression-side WHERE equality where each side reads one table becomes a join key.
    const b_expr = try Extra.bindOne(a, parse, "SELECT ja.ax, jb.bx FROM ja, jb WHERE ja.ax + 1 = jb.bx * 2");
    var saw_expr_key = false;
    for (b_expr.relations) |rel| if (rel.does == .join) {
        saw_expr_key = true;
        try t.expectEqual(@as(usize, 1), rel.does.join.left_keys.len);
    };
    try t.expect(saw_expr_key);

    // Equality whose side reads two tables stays as a filter above the last join.
    const b_multi = try Extra.bindOne(a, parse, "SELECT ja.ax, jc.cz FROM ja, jb, jc WHERE ja.ax + jb.bx = jc.cx");
    var saw_multi_filter = false;
    var last_join_idx: usize = 0;
    for (b_multi.relations, 0..) |rel, idx| {
        if (rel.does == .join) {
            try t.expectEqual(@as(usize, 0), rel.does.join.left_keys.len);
            last_join_idx = idx;
        } else if (rel.does == .rows and rel.does.rows.filter != null and idx > last_join_idx) {
            saw_multi_filter = true;
        }
    }
    try t.expect(saw_multi_filter);

    // Equality touching the nullable side of a LEFT JOIN stays as a filter above the join,
    // while equality touching the preserved side becomes a join key.
    const b_outer_opt = try Extra.bindOne(a, parse, "SELECT ja.ax, jc.cz FROM ja LEFT JOIN jb ON ja.ax = jb.bx, jc WHERE jb.by = jc.cy");
    var outer_joins: usize = 0;
    var outer_filter_after = false;
    var outer_last_join: usize = 0;
    for (b_outer_opt.relations, 0..) |rel, idx| {
        if (rel.does == .join) {
            outer_joins += 1;
            if (outer_joins == 2) try t.expectEqual(@as(usize, 0), rel.does.join.left_keys.len);
            outer_last_join = idx;
        } else if (rel.does == .rows and rel.does.rows.filter != null and idx > outer_last_join) {
            outer_filter_after = true;
        }
    }
    try t.expectEqual(@as(usize, 2), outer_joins);
    try t.expect(outer_filter_after);

    const b_outer_kept = try Extra.bindOne(a, parse, "SELECT ja.ax, jc.cz FROM ja LEFT JOIN jb ON ja.ax = jb.bx, jc WHERE ja.ax = jc.cx");
    var kept_joins: usize = 0;
    for (b_outer_kept.relations) |rel| if (rel.does == .join) {
        kept_joins += 1;
        if (kept_joins == 2) try t.expectEqual(@as(usize, 1), rel.does.join.left_keys.len);
    };
    try t.expectEqual(@as(usize, 2), kept_joins);

    // Mixed INNER JOIN + comma and comma + EXISTS.
    _ = try Extra.bindOne(a, parse, "SELECT ja.ax, jc.cz FROM ja JOIN jb ON ja.ax = jb.bx, jc WHERE jb.by = jc.cy");
    // An equality that every branch of an OR has is the key, whichever side it is written from.
    const swapped = try Extra.bindOne(a, parse, "SELECT ja.ax FROM ja, jb WHERE (ja.ax = jb.bx AND jb.by = 1) OR (jb.bx = ja.ax AND jb.by = 2)");
    var joins_seen: usize = 0;
    for (swapped.relations) |relation| if (relation.does == .join) {
        joins_seen += 1;
        try t.expectEqual(1, relation.does.join.left_keys.len);
    };
    try t.expectEqual(1, joins_seen);

    _ = try Extra.bindOne(a, parse, "SELECT ja.ax FROM ja, jb WHERE ja.ax = jb.bx AND EXISTS (SELECT 1 FROM jc WHERE jc.cx = ja.ax)");

    // Unconnected comma joins leave bind without a key. joins.ordered gives them one that all rows share.
    for ([_][]const u8{
        "SELECT * FROM ja, jb WHERE ja.ax = 1",
        "SELECT * FROM ja, jb",
    }) |sql| {
        const bu = try Extra.bindOne(a, parse, sql);
        var saw_empty = false;
        for (bu.relations) |rel| if (rel.does == .join) {
            saw_empty = true;
            try t.expectEqual(c.Join.Kind.inner, rel.does.join.kind);
            try t.expectEqual(@as(usize, 0), rel.does.join.left_keys.len);
            try t.expectEqual(@as(usize, 0), rel.does.join.right_keys.len);
            try t.expectEqual(@as(?c.ProgramId, null), rel.does.join.residual);
        };
        try t.expect(saw_empty);
    }
}

test "plan: INTERVAL is refused as a key, including in windows" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const Iv = struct {
        const schema: c.Schema = &.{
            .{ .name = "id", .meaning = .{ .int = .{} } },
            .{ .name = "iv", .meaning = .interval, .nullable = true },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "ivs")) return .{ .name = "ivs", .schema = schema, .versions = &.{"1"}, .replayable = true };
            return describe(null, undefined, name);
        }
    };
    var diag: Diag = .{};
    var programs: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
    for ([_]struct { []const u8, []const u8 }{
        .{ "SELECT id, iv FROM ivs ORDER BY iv", "ORDER BY INTERVAL" },
        .{ "SELECT iv FROM ivs ORDER BY 1", "ORDER BY INTERVAL" },
        .{ "SELECT iv, count(*) AS n FROM ivs GROUP BY iv", "GROUP BY INTERVAL" },
        .{ "SELECT DISTINCT iv FROM ivs", "DISTINCT on INTERVAL" },
        .{ "SELECT count(DISTINCT iv) FROM ivs", "count_distinct(INTERVAL)" },
        .{ "SELECT approx_count_distinct(iv) FROM ivs", "approx_count_distinct(INTERVAL)" },
        .{ "SELECT arg_min(iv, id) FROM ivs", "arg_min(INTERVAL, BIGINT)" },
        .{ "SELECT arg_max(id, iv) FROM ivs", "arg_max(BIGINT, INTERVAL)" },
        .{ "SELECT id FROM ivs WHERE iv IN ('x', 'y')", "INTERVAL comparison" },
        .{ "SELECT id FROM ivs QUALIFY count(*) OVER () > 0 AND iv = iv", "INTERVAL = INTERVAL" },
        .{ "SELECT rank() OVER (ORDER BY iv) FROM ivs", "ORDER BY INTERVAL" },
        .{ "SELECT count(*) OVER (PARTITION BY iv) FROM ivs", "PARTITION BY INTERVAL" },
        .{ "SELECT id FROM ivs QUALIFY rank() OVER (ORDER BY id, iv DESC) = 1", "ORDER BY INTERVAL" },
        .{ "SELECT id FROM ivs QUALIFY row_number() OVER (PARTITION BY id, iv) = 1", "PARTITION BY INTERVAL" },
        .{ "SELECT rank() OVER (ORDER BY (SELECT iv FROM ivs LIMIT 1)) AS r FROM ivs", "ORDER BY INTERVAL" },
        .{ "SELECT count(*) OVER (PARTITION BY (SELECT iv FROM ivs LIMIT 1)) AS n FROM ivs", "PARTITION BY INTERVAL" },
        // A whole partition can share another call's order, but its own keys must still bind.
        .{ "SELECT rank() OVER (ORDER BY id), count(*) OVER (ORDER BY iv ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM ivs", "ORDER BY INTERVAL" },
    }) |case| {
        diag = .{};
        try t.expectError(error.TypeMismatch, bind.bind(a, &programs, .{ .describe = Iv.desc }, case[0], .{}));
        try t.expectEqualStrings(case[1], diag.detail.type_mismatch.what.get());
        try t.expectEqualStrings("INTERVAL values can only be selected, counted, or checked for NULL", diag.detail.type_mismatch.hint);
    }
    for ([_][]const u8{
        "SELECT x.id FROM ivs AS x JOIN ivs AS y ON x.iv = y.iv",
        "SELECT id FROM ivs WHERE iv IN (SELECT iv FROM ivs)",
    }) |sql| {
        diag = .{};
        try t.expectError(error.JoinKeyType, bind.bind(a, &programs, .{ .describe = Iv.desc }, sql, .{}));
        try t.expectEqualStrings("iv", diag.column.get());
    }
    for ([_][2][]const u8{
        .{ "SELECT rank() OVER w FROM ivs WINDOW w AS (ORDER BY iv)", "a WINDOW clause is not supported" },
        .{ "SELECT count(DISTINCT iv) OVER () FROM ivs", "DISTINCT in a window function is not supported" },
    }) |case| {
        diag = .{};
        try t.expectError(error.WindowNotSupported, bind.bind(a, &programs, .{ .describe = Iv.desc }, case[0], .{}));
        try t.expectEqualStrings(case[1], diag.detail.refused.get());
    }
    _ = try bind.bind(a, &programs, .{ .describe = Iv.desc }, "SELECT iv, count(*) OVER (), count(iv) OVER (ORDER BY id) FROM ivs QUALIFY iv IS NULL", .{});
}

test "plan: multi-file type conflict is deferred until referenced as SchemaMismatch" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const Mix = struct {
        const schema: c.Schema = &.{
            .{ .name = "id", .meaning = .{ .int = .{} } },
            .{ .name = "conflict", .meaning = .text, .nullable = true },
            .{ .name = "bad", .meaning = .text, .nullable = true },
        };
        const unsup: []const c.Source.Unsupported = &.{
            .{ .column = .of(1), .reason = .{ .mismatch = .{ .type = .text, .other = 1, .other_type = .int64 } } },
            .{ .column = .of(2), .type = "MAP" },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "mix")) {
                return .{ .name = "mix", .schema = schema, .unsupported = unsup, .versions = &.{"1"}, .replayable = true };
            }
            return describe(null, undefined, name);
        }
    };
    var diag: Diag = .{};
    var programs: Programs = .{ .arena = a, .parse = parse, .diag = &diag };

    _ = try bind.bind(a, &programs, .{ .describe = Mix.desc }, "SELECT id FROM mix", .{});
    _ = try bind.bind(a, &programs, .{ .describe = Mix.desc }, "SELECT count(*) AS n FROM mix", .{});

    diag = .{};
    try t.expectError(error.UnsupportedColumn, bind.bind(a, &programs, .{ .describe = Mix.desc }, "SELECT bad FROM mix", .{}));
    try t.expect(diag.detail == .unsupported_type);

    for ([_][]const u8{
        "SELECT conflict FROM mix",
        "SELECT id FROM mix WHERE conflict = 1",
        "SELECT count(conflict) AS n, max(conflict) AS m FROM mix",
        "SELECT v FROM (SELECT conflict AS v FROM mix) q",
    }) |sql| {
        diag = .{};
        try t.expectError(error.SchemaMismatch, bind.bind(a, &programs, .{ .describe = Mix.desc }, sql, .{}));
        try t.expectEqual(std.meta.Tag(@TypeOf(diag.detail)).none, std.meta.activeTag(diag.detail));
        try t.expectEqualStrings("conflict", diag.column.get());
    }
    for ([_][]const u8{ "SELECT * FROM mix", "SELECT count(bad) AS n FROM mix", "SELECT id FROM mix WHERE bad IS NULL" }) |sql|
        try t.expectError(error.UnsupportedColumn, bind.bind(a, &programs, .{ .describe = Mix.desc }, sql, .{}));

    // Whether there is a value is no question of the type. The slot is a BOOLEAN wherever it is passed on.
    const b = try bind.bind(a, &programs, .{ .describe = Mix.desc }, "SELECT count(v) AS n FROM " ++
        "(SELECT id, conflict AS v FROM mix ORDER BY id LIMIT 2) q WHERE v IS NOT NULL", .{});
    try t.expectEqualDeep(&[_]c.ReadSlot{ .of(0), .{ .column = .{ .id = .of(1), .wants = .presence } } }, b.relations[0].does.source.columns);
    var passed: usize = 0;
    for (b.relations) |relation| for (relation.schema) |field| if (field.nullable) {
        try t.expect(field.meaning == .boolean);
        passed += 1;
    };
    try t.expect(passed > 2);
    // A type that is known makes no difference, and one use of the value is enough to read it.
    for ([_]struct { []const u8, c.ReadSlot.Wants }{
        .{ "SELECT count(b) AS n FROM t WHERE b IS NOT NULL", .presence },
        .{ "SELECT count(b) AS n FROM t WHERE b IS NOT NULL AND b = 'x'", .value },
        .{ "SELECT count(DISTINCT b) AS n FROM t", .value },
        .{ "SELECT count(v) AS n FROM (SELECT DISTINCT b AS v FROM t) q", .value },
        .{ "SELECT count(v) AS n, max(r) AS m FROM (SELECT b AS v, rank() OVER (ORDER BY a) AS r FROM t) q", .presence },
        .{ "SELECT count(v) AS n, max(l) AS m FROM (SELECT b AS v, lag(b) OVER (ORDER BY a) AS l FROM t) q", .value },
        .{ "WITH q AS (SELECT a, b FROM t) SELECT count(x.b) AS n, max(y.b) AS m FROM q x JOIN q y ON x.a = y.a", .value },
    }) |case| {
        const one = try bind.bind(a, &programs, .{ .describe = Mix.desc }, case[0], .{});
        const read_slots = one.relations[0].does.source.columns;
        try t.expectEqual(case[1], read_slots[read_slots.len - 1].column.wants);
    }
}

test "plan: flag queries build LP_STMT_SELECT directly and follow Rules.flags" {
    const flags = @import("meaning/flags.zig");
    const admit = @import("meaning/admit.zig");
    const tree = @import("meaning/tree.zig");
    const Rules = @import("../core/rules.zig").Rules;

    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const FlagTbl = struct {
        const schema: c.Schema = &.{
            .{ .name = "id", .meaning = .{ .int = .{} } },
            .{ .name = "s", .meaning = .text, .nullable = true },
            .{ .name = "t_col", .meaning = .text, .nullable = true },
            .{ .name = "f32", .meaning = .{ .float = .f32 }, .nullable = true },
            .{ .name = "d", .meaning = .date, .nullable = true },
            .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = true },
            .{ .name = "bad", .meaning = .text, .nullable = true },
            .{ .name = "conflict", .meaning = .text, .nullable = true },
            .{ .name = "day_i32", .meaning = .{ .int = .{ .bits = 32, .signed = true } }, .nullable = true },
        };
        const unsup: []const c.Source.Unsupported = &.{
            .{ .column = .of(6), .type = "MAP" },
            .{ .column = .of(7), .reason = .{ .mismatch = .{ .type = .text, .other = 1, .other_type = .int64 } } },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "ft")) {
                return .{ .name = "ft", .schema = schema, .unsupported = unsup, .versions = &.{"1"}, .replayable = true };
            }
            return describe(null, undefined, name);
        }
    };

    const runFlags = struct {
        fn go(alloc: std.mem.Allocator, mem: *lp.arena_t, fq: flags.FlagQuery, dg: *Diag) !struct { bound: c.Bound, programs: Programs } {
            var p: Programs = .{ .arena = alloc, .parse = mem, .diag = dg, .rules = Rules.flags };
            const built = try flags.build(alloc, mem, fq, dg);
            const bound = try bind.bindNode(alloc, &p, .{ .describe = FlagTbl.desc }, built.node, built.column_set, false);
            return .{ .bound = bound, .programs = p };
        }
    }.go;

    var diag: Diag = .{};

    // 1. --columns keeps file order, deduplicates, and defers unsupported/mismatched columns until named.
    const cols_res = try runFlags(a, parse, .{ .inputs = &.{"ft"}, .columns = "v,id,v,s" }, &diag);
    const cols_schema = cols_res.bound.relations[cols_res.bound.root.index()].schema;
    try t.expectEqual(@as(usize, 3), cols_schema.len);
    try t.expectEqualStrings("id", cols_schema[0].name);
    try t.expectEqualStrings("s", cols_schema[1].name);
    try t.expectEqualStrings("v", cols_schema[2].name);

    diag = .{};
    try t.expectError(error.UnsupportedColumn, runFlags(a, parse, .{ .inputs = &.{"ft"}, .columns = "bad" }, &diag));
    try t.expect(diag.detail == .unsupported_type);
    diag = .{};
    try t.expectError(error.SchemaMismatch, runFlags(a, parse, .{ .inputs = &.{"ft"}, .columns = "conflict" }, &diag));
    try t.expectEqualStrings("conflict", diag.column.get());

    // 2. --select requires alias on computed expressions.
    diag = .{};
    try t.expectError(error.SelectAliasRequired, runFlags(a, parse, .{ .inputs = &.{"ft"}, .select = "id + 1" }, &diag));
    _ = try runFlags(a, parse, .{ .inputs = &.{"ft"}, .select = "v, id + 1 AS x" }, &diag);

    // 3. --filter supports bare words, quoted strings, VARCHAR vs int, FLOAT32 rounding, DATE raw ticks, make_date(i32),
    //    and refuses make_date(i64) as well as unquoted/double-quoted RHS matching a column name on text columns.
    _ = try runFlags(a, parse, .{ .inputs = &.{"ft"}, .columns = "id", .filter = "s = foo AND s != 123 AND d >= 19000 AND make_date(day_i32) >= '2022-01-09'" }, &diag);
    diag = .{};
    try t.expectError(error.UnsupportedType, runFlags(a, parse, .{ .inputs = &.{"ft"}, .columns = "id", .filter = "make_date(id) >= '2022-01-09'" }, &diag));

    const f32_res = try runFlags(a, parse, .{ .inputs = &.{"ft"}, .columns = "id", .filter = "f32 = 0.1" }, &diag);
    var saw_f32_leaf = false;
    for (f32_res.programs.list.items) |prog| {
        if (prog.does == .condition and prog.does.condition == .float) {
            saw_f32_leaf = true;
            try t.expectEqual(@as(f32, 0.1), prog.does.condition.float.value);
        }
    }
    try t.expect(saw_f32_leaf);

    for ([_][]const u8{ "s = t_col", "s = \"t_col\"" }) |bad_cmp| {
        diag = .{};
        try t.expectError(error.BadValue, runFlags(a, parse, .{ .inputs = &.{"ft"}, .columns = "id", .filter = bad_cmp }, &diag));
        try t.expect(diag.detail == .non_literal_value);
    }

    // 4. SQL refuses DATE raw ticks and sum(DATE); flags accept both.
    {
        var p_sql: Programs = .{ .arena = a, .parse = parse, .diag = &diag, .rules = Rules.sql };
        try t.expectError(error.TypeMismatch, bind.bind(a, &p_sql, .{ .describe = FlagTbl.desc }, "SELECT id FROM ft WHERE d >= 19000", .{}));
        try t.expectError(error.TypeMismatch, bind.bind(a, &p_sql, .{ .describe = FlagTbl.desc }, "SELECT sum(d) FROM ft", .{}));
    }
    const date_sum = try runFlags(a, parse, .{ .inputs = &.{"ft"}, .aggregate = "sum(d)" }, &diag);
    const date_sum_schema = date_sum.bound.relations[date_sum.bound.root.index()].schema;
    try t.expectEqual(@as(usize, 1), date_sum_schema.len);
    try t.expectEqualStrings("sum", date_sum_schema[0].name);
    try t.expect(date_sum_schema[0].meaning.eql(c.Meaning.int128));

    // 5. --group-by + --aggregate default names, empty --aggregate "", --column-order, AmbiguousOutputColumn.
    const agg_dup = try runFlags(a, parse, .{ .inputs = &.{"ft"}, .group_by = "id", .aggregate = "sum(id), sum(v)" }, &diag);
    const agg_dup_s = agg_dup.bound.relations[agg_dup.bound.root.index()].schema;
    try t.expectEqualStrings("id", agg_dup_s[0].name);
    try t.expectEqualStrings("sum(id)", agg_dup_s[1].name);
    try t.expectEqualStrings("sum(v)", agg_dup_s[2].name);

    const agg_empty = try runFlags(a, parse, .{ .inputs = &.{"ft"}, .group_by = "id", .aggregate = "" }, &diag);
    try t.expectEqual(@as(usize, 1), agg_empty.bound.relations[agg_empty.bound.root.index()].schema.len);

    const co = try runFlags(a, parse, .{ .inputs = &.{"ft"}, .group_by = "id AS k", .aggregate = "count(*) AS n", .column_order = "n, id" }, &diag);
    const co_s = co.bound.relations[co.bound.root.index()].schema;
    try t.expectEqual(@as(usize, 2), co_s.len);
    try t.expectEqualStrings("n", co_s[0].name);
    try t.expectEqualStrings("k", co_s[1].name);

    diag = .{};
    try t.expectError(error.AmbiguousOutputColumn, runFlags(a, parse, .{ .inputs = &.{"ft"}, .group_by = "id", .aggregate = "count(*) AS id", .column_order = "id" }, &diag));
    diag = .{};
    try t.expectError(error.GroupKeyAliasRequired, runFlags(a, parse, .{ .inputs = &.{"ft"}, .group_by = "id + 1", .aggregate = "count(*)" }, &diag));
    const by_text = try runFlags(a, parse, .{ .inputs = &.{"ft"}, .group_by = " id  + 1 , id, abs(id) AS k", .aggregate = "count(*), sum( v )", .names_by_text = true }, &diag);
    for ([_][]const u8{ "id  + 1", "id", "k", "count(*)", "sum( v )" }, by_text.bound.relations[by_text.bound.root.index()].schema) |want, column|
        try t.expectEqualStrings(want, column.name);

    // What somebody parsed before means the same as its text, and a key keeps the name that it was given.
    const calls = try expr_parser.parseAggSyntax(a, "avg_state(v) AS _a0, count(*) AS _a1");
    const keys = try expr_parser.parseSelectSyntax(a, "id + 1 AS _g0");
    const condition = try filter_parser.parseSyntax(a, "id > 1 AND v IS NOT NULL");
    const from_text = try runFlags(a, parse, .{ .inputs = &.{"ft"}, .group_by = "id + 1 AS _g0", .aggregate = "avg_state(v) AS _a0, count(*) AS _a1", .filter = "id > 1 AND v IS NOT NULL" }, &diag);
    const from_syntax = try runFlags(a, parse, .{ .inputs = &.{"ft"}, .parsed = .{ .calls = calls, .keys = keys, .filter = condition } }, &diag);
    try t.expectEqualDeep(from_text.bound.relations[from_text.bound.root.index()].schema, from_syntax.bound.relations[from_syntax.bound.root.index()].schema);
    try t.expectEqual(from_text.bound.relations.len, from_syntax.bound.relations.len);

    // 6. Variance and stddev bind via flags as nullable float64.
    for ([_][]const u8{
        "var_samp(v)",
        "stddev_pop(v)",
    }) |agg_spec| {
        diag = .{};
        const vb = try runFlags(a, parse, .{ .inputs = &.{"ft"}, .aggregate = agg_spec }, &diag);
        const vs = vb.bound.relations[vb.bound.root.index()].schema;
        try t.expectEqual(@as(usize, 1), vs.len);
        try t.expect(vs[0].meaning.eql(c.Meaning.float64));
        try t.expect(vs[0].nullable);
    }

    // 7. --limit attaches LP_LIMIT to SQL and reports LimitConflict when SQL already has LIMIT.
    const sql_no_lim = try admit.parseOne(a, parse, "SELECT id FROM ft", .{});
    try tree.attachLimit(a, parse, sql_no_lim, 3);
    var p_lim: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
    const b_lim = try bind.bindNode(a, &p_lim, .{ .describe = FlagTbl.desc }, sql_no_lim, null, false);
    var saw_sort_lim = false;
    for (b_lim.relations) |rel| {
        if (rel.does == .sort and rel.does.sort.limit == 3) saw_sort_lim = true;
    }
    try t.expect(saw_sort_lim);
    const sql_with_lim = try admit.parseOne(a, parse, "SELECT id FROM ft LIMIT 2", .{});
    try t.expectError(error.LimitConflict, tree.attachLimit(a, parse, sql_with_lim, 3));
}

test "plan: MIN, MAX, AVG, bool_and, bool_or, FILTER, DISTINCT bind types, names, HAVING, and ORDER BY" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const Tbl = struct {
        const schema: c.Schema = &.{
            .{ .name = "g", .meaning = .text },
            .{ .name = "i", .meaning = c.Meaning.int64, .nullable = true },
            .{ .name = "u", .meaning = c.Meaning.uint64, .nullable = true },
            .{ .name = "f", .meaning = c.Meaning.float64, .nullable = true },
            .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
            .{ .name = "d18", .meaning = .{ .decimal = .{ .precision = 18, .scale = 4 } }, .nullable = true },
            .{ .name = "d38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 10 } }, .nullable = true },
            .{ .name = "dt", .meaning = .date, .nullable = true },
            .{ .name = "b", .meaning = .boolean, .nullable = true },
            .{ .name = "iv", .meaning = .interval, .nullable = true },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "tbl")) return .{ .name = "tbl", .schema = schema, .versions = &.{"1"}, .replayable = true };
            return describe(null, undefined, name);
        }
    };

    var diag: Diag = .{};
    var programs: Programs = .{ .arena = a, .parse = parse, .diag = &diag };

    // Result types and ungrouped single names.
    const b_types = try bind.bind(a, &programs, .{ .describe = Tbl.desc },
        \\SELECT min(i), max(u), avg(i), avg(d9) AS ad9, avg(d18) AS ad18, avg(d38) AS ad38, bool_and(b), bool_or(b), count(DISTINCT i), sum(i) FILTER (WHERE b) FROM tbl
    , .{});
    const ts = b_types.relations[b_types.root.index()].schema;
    try t.expectEqualStrings("min", ts[0].name);
    try t.expect(ts[0].meaning.eql(c.Meaning.int64));
    try t.expectEqualStrings("max", ts[1].name);
    try t.expect(ts[1].meaning.eql(c.Meaning.uint64));
    try t.expectEqualStrings("avg", ts[2].name);
    try t.expect(ts[2].meaning.eql(c.Meaning.float64));
    try t.expect(ts[3].meaning.eql(.{ .decimal = .{ .precision = 13, .scale = 6 } }));
    try t.expect(ts[4].meaning.eql(.{ .decimal = .{ .precision = 22, .scale = 8 } }));
    try t.expect(ts[5].meaning.eql(.{ .decimal = .{ .precision = 38, .scale = 10 } }));
    try t.expectEqualStrings("bool_and", ts[6].name);
    try t.expect(ts[6].meaning.eql(.boolean));
    try t.expectEqualStrings("bool_or", ts[7].name);
    try t.expect(ts[7].meaning.eql(.boolean));
    try t.expectEqualStrings("count", ts[8].name);
    try t.expect(ts[8].meaning.eql(c.Meaning.int64));
    try t.expectEqualStrings("sum", ts[9].name);
    try t.expect(ts[9].meaning.eql(c.Meaning.int128));

    // avg over DECIMAL(p, s) is DECIMAL(min(38, p + 4), s + that widening). Never fewer digits before the point than
    // its argument, so no mean overflows.
    for ([_][4]u8{
        .{ 9, 2, 13, 6 },    .{ 34, 0, 38, 4 }, .{ 34, 33, 38, 37 }, .{ 35, 0, 38, 3 },   .{ 35, 34, 38, 37 },
        .{ 36, 35, 38, 37 }, .{ 38, 0, 38, 0 }, .{ 38, 37, 38, 37 }, .{ 38, 38, 38, 38 },
    }) |of| {
        const text = "SELECT avg(CAST(d9 AS DECIMAL({d}, {d}))) AS m FROM tbl";
        const sql = try std.fmt.allocPrintSentinel(a, text, .{ of[0], of[1] }, 0);
        const b_avg = try bind.bind(a, &programs, .{ .describe = Tbl.desc }, sql, .{});
        const got = b_avg.relations[b_avg.root.index()].schema[0].meaning;
        try t.expect(got.eql(.{ .decimal = .{ .precision = of[2], .scale = @intCast(of[3]) } }));
    }

    // Ungrouped name collision falls back to call text; grouped always uses call text.
    const b_coll = try bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT count(*), count(i), min(i) + 1 FROM tbl", .{});
    const cs = b_coll.relations[b_coll.root.index()].schema;
    try t.expectEqualStrings("count(*)", cs[0].name);
    try t.expectEqualStrings("count(i)", cs[1].name);
    try t.expectEqualStrings("min(i) + 1", cs[2].name);

    const b_grp = try bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT g, min(i), max(i) AS hi, min(i) AS lo FROM tbl GROUP BY g HAVING bool_and(b) ORDER BY hi - lo", .{});
    const gs = b_grp.relations[b_grp.root.index()].schema;
    try t.expectEqualStrings("g", gs[0].name);
    try t.expectEqualStrings("min(i)", gs[1].name);
    try t.expectEqualStrings("hi", gs[2].name);
    try t.expectEqualStrings("lo", gs[3].name);

    // Type and arity refusals.
    for ([_]struct { []const u8, anyerror }{
        .{ "SELECT bool_and(i) FROM tbl", error.TypeMismatch },
        .{ "SELECT bool_or(g) FROM tbl", error.TypeMismatch },
        .{ "SELECT avg(g) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT avg(dt) FROM tbl", error.TypeMismatch },
        .{ "SELECT min(iv) FROM tbl", error.TypeMismatch },
        .{ "SELECT max(iv) FROM tbl", error.TypeMismatch },
        .{ "SELECT count(DISTINCT iv) FROM tbl", error.TypeMismatch },
        .{ "SELECT count(DISTINCT *) FROM tbl", error.SqlParseError },
        .{ "SELECT min(i, i) FROM tbl", error.WrongArity },
        .{ "SELECT sum(*) FROM tbl", error.WrongArity },
        .{ "SELECT min(*) FROM tbl", error.WrongArity },
        .{ "SELECT sum(count(i)) FROM tbl", error.UnsupportedQuery },
        .{ "SELECT count(*) FILTER (WHERE sum(i) > 0) FROM tbl", error.UnsupportedQuery },
    }) |case| {
        diag = .{};
        try t.expectError(case[1], bind.bind(a, &programs, .{ .describe = Tbl.desc }, case[0], .{}));
    }

    // Two results that don't compare are named by their types.
    for ([_][3][]const u8{
        .{ "min(i) < max(dt)", "BIGINT < DATE", "compare a DATE or TIMESTAMP with one of its own type" },
        .{ "max(dt) <> max(d9)", "DATE <> DECIMAL(9,2)", "compare a DATE or TIMESTAMP with one of its own type" },
        .{ "min(g) IN (count(*))", "VARCHAR = BIGINT", "" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        diag = .{};
        const sql = try std.fmt.allocPrint(a, "SELECT g FROM tbl GROUP BY g HAVING {s}", .{case[0]});
        try t.expectError(error.TypeMismatch, bind.bind(a, &programs, .{ .describe = Tbl.desc }, sql, .{}));
        try t.expectEqualStrings(case[1], diag.detail.type_mismatch.what.get());
        try t.expect(std.mem.startsWith(u8, diag.detail.type_mismatch.hint, case[2]));
    }

    // So is what an aggregate doesn't take, with what to write instead where that helps.
    for ([_][3][]const u8{
        .{ "sum(g)", "sum(VARCHAR)", "CAST the text to a number" },
        .{ "avg(g)", "avg(VARCHAR)", "CAST the text to a number" },
        .{ "stddev(g)", "stddev_samp(VARCHAR)", "CAST the text to a number" },
        .{ "median(d9)", "quantile_cont(DECIMAL(9,2))", "CAST the DECIMAL to DOUBLE" },
        .{ "string_agg(dt, ',')", "string_agg(DATE)", "CAST the value to VARCHAR" },
        .{ "arg_max(i, b)", "arg_max(BIGINT, BOOLEAN)", "" },
        .{ "approx_count_distinct(i + 1)", "approx_count_distinct(BIGINT)", "it takes a column, not an expression" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        diag = .{};
        const sql = try std.fmt.allocPrint(a, "SELECT {s} AS x FROM tbl", .{case[0]});
        try t.expectError(error.UnsupportedAggType, bind.bind(a, &programs, .{ .describe = Tbl.desc }, sql, .{}));
        try t.expectEqualStrings(case[1], diag.detail.type_mismatch.what.get());
        try t.expectEqualStrings(case[2], diag.detail.type_mismatch.hint);
    }
}

test "plan: a DECIMAL is rounded half away from zero to fewer decimals" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    var programs: Programs = .{ .arena = a, .parse = parse };
    const nines = 99999999999999999999999999999999999999;
    const fields = [_]c.Field{.{ .name = "x", .meaning = .{ .decimal = .{ .precision = 38, .scale = 2 } } }};
    const whole = try programs.coerce(
        try programs.column(&fields, 0),
        .{ .decimal = .{ .precision = 38, .scale = 0 } },
    );
    const tile: c.Tile = .{ .len = 7, .columns = &.{
        .{ .data = .{ .wide = &.{ 549, 550, -549, -550, 0, nines, -nines } } },
    } };
    const got = try programs.evaluator().eval(whole, tile, .{ .allocator = a, .bytes = 0 });
    const large = (nines + 1) / 100;
    try t.expectEqualSlices(i128, &.{ 5, 6, -5, -6, 0, large, -large }, got.data.wide);
}

test "plan: a number becomes a DATE or a UINT64 only if there is one" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    var programs: Programs = .{ .arena = a, .parse = parse };
    const fields = [_]c.Field{
        .{ .name = "days", .meaning = .int64 },
        .{ .name = "size", .meaning = .{ .decimal = .{ .precision = 21, .scale = 0 } } },
    };
    const day = try programs.coerce(try programs.column(&fields, 0), .date);
    const size = try programs.coerce(try programs.column(&fields, 1), .uint64);
    const last = std.math.maxInt(i32) - 1;
    const most = std.math.maxInt(u64);
    const lease: c.Lease = .{ .allocator = a, .bytes = 0 };
    for ([_]struct { days: i64, size: i128, day_fits: bool, size_fits: bool }{
        .{ .days = last, .size = most, .day_fits = true, .size_fits = true },
        .{ .days = -last, .size = 0, .day_fits = true, .size_fits = true },
        .{ .days = last + 1, .size = most + 1, .day_fits = false, .size_fits = false },
        .{ .days = -last - 1, .size = -1, .day_fits = false, .size_fits = false },
    }) |case| {
        const tile: c.Tile = .{ .len = 2, .columns = &.{
            .{ .data = .{ .int = &.{ 1, case.days } } },
            .{ .data = .{ .wide = &.{ 1, case.size } } },
        } };
        const evaluator = programs.evaluator();
        if (case.day_fits)
            try t.expectEqualSlices(i64, &.{ 1, case.days }, (try evaluator.eval(day, tile, lease)).data.int)
        else
            try t.expectError(error.DateOutOfRange, evaluator.eval(day, tile, lease));
        if (case.size_fits)
            try t.expectEqualSlices(i128, &.{ 1, case.size }, (try evaluator.eval(size, tile, lease)).data.wide)
        else
            try t.expectError(error.Unsigned64OutOfRange, evaluator.eval(size, tile, lease));
        // A row that nobody kept can hold anything.
        var kept = tile;
        kept.keep = &.{1};
        _ = try evaluator.eval(day, kept, lease);
        _ = try evaluator.eval(size, kept, lease);
    }
}

test "plan: admit.parseOne reports redacted syntax errors, IN subquery coerces keys, and unaliased aggs/exprs use exact error tags" {
    const admit = @import("meaning/admit.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const Capture = struct {
        var bytes: [8192]u8 = undefined;
        var len: usize = 0;
        fn record(_: ?*anyopaque, text: []const u8) void {
            const n = @min(text.len, bytes.len - len);
            @memcpy(bytes[len..][0..n], text[0..n]);
            len += n;
        }
        fn get() []const u8 {
            return bytes[0..len];
        }
    };

    // 1. Parser error includes line:col and offending token.
    Capture.len = 0;
    try t.expectError(error.SqlParseError, admit.parseOne(a, parse, "SELEC id FROM 'f'", .{ .report = .{ .write = Capture.record } }));
    try t.expectEqualStrings("sql parse error: 1:1: near \"SELEC\": syntax error\n", Capture.get());

    // Without a statement there is nothing to point at.
    for ([_][]const u8{ "", "  \n", ";", "-- nothing" }) |sql| {
        Capture.len = 0;
        try t.expectError(error.SqlParseError, admit.parseOne(a, parse, sql, .{ .report = .{ .write = Capture.record } }));
        try t.expectEqualStrings("sql: the query is empty\n", Capture.get());
    }

    // 2. Quoted URL containing a comma-bearing SAS signature is redacted before reporting.
    const marker = "SAS_MARKER_DO_NOT_PRINT";
    const sas_sql = "SELECT * 'https://exampleaccount.blob.core.windows.net/c/a.parquet?sv=2023-11-03&spr=https,http&sig=" ++ marker ++ "'";
    var raw_msg: [*c]const u8 = null;
    var raw_code: c_int = -1;
    try t.expectEqual(@as([*c]lp.LpNodeList, null), lp.lp_parse_all_code(sas_sql, parse, &raw_msg, &raw_code));
    try t.expect(raw_msg != null);
    try t.expect(std.mem.indexOf(u8, std.mem.span(raw_msg), marker) != null);

    Capture.len = 0;
    try t.expectError(error.SqlParseError, admit.parseOne(a, parse, sas_sql, .{ .report = .{ .write = Capture.record } }));
    const redacted = Capture.get();
    try t.expect(std.mem.startsWith(u8, redacted, "sql parse error: 1:10: "));
    try t.expect(std.mem.indexOf(u8, redacted, "https://exampleaccount.blob.core.windows.net/c/a.parquet") != null);
    try t.expect(std.mem.indexOf(u8, redacted, marker) == null);
    try t.expect(std.mem.indexOf(u8, redacted, "sig=") == null);

    // 3. Unaliased sum(<text>) and unaliased unnameable SELECT items report exact error tags (not Unnameable).
    var programs: Programs = .{ .arena = a, .parse = parse };
    try t.expectError(error.UnsupportedAggType, bind.bind(a, &programs, .{ .describe = describe }, "SELECT sum(b) FROM t", .{}));
    try t.expectError(error.SelectAliasRequired, bind.bind(a, &programs, .{ .describe = describe }, "SELECT CASE WHEN a > 1 THEN 1 ELSE 0 END FROM t", .{}));
    try t.expectError(error.SelectAliasRequired, bind.bind(a, &programs, .{ .describe = describe }, "SELECT t.a + 1 FROM t", .{}));
    try t.expectError(error.SqlParseError, bind.bind(a, &programs, .{ .describe = describe }, "SELECT CAST(a AS ) FROM t", .{}));
    try t.expectError(error.BadOperator, bind.bind(a, &programs, .{ .describe = describe }, "SELECT a FROM t WHERE abs(a) IN ()", .{}));

    // BOOLEAN supports sum/avg/avg_state in aggregates (matching 0.6.4), while window sum/avg refuse.
    var p_bool: Programs = .{ .arena = a, .parse = parse };
    const b_bool = try bind.bind(a, &p_bool, .{ .describe = describe }, "SELECT sum(f) AS s, avg(f) AS m FROM t", .{});
    const out_bool = b_bool.relations[b_bool.relations.len - 1].schema;
    try t.expectEqual(c.Meaning.int128, out_bool[0].meaning);
    try t.expectEqual(c.Meaning.float64, out_bool[1].meaning);
    try t.expectError(error.WindowArgumentType, bind.bind(a, &p_bool, .{ .describe = describe }, "SELECT sum(f) OVER () AS s FROM t", .{}));
    try t.expectError(error.WindowArgumentType, bind.bind(a, &p_bool, .{ .describe = describe }, "SELECT avg(f) OVER () AS m FROM t", .{}));

    // 4. IN / NOT IN (SELECT ...) coerces keys through shared alignKeys / commonMeaning.
    const Sub = struct {
        const s_narrow: c.Schema = &.{.{ .name = "a", .meaning = .{ .int = .{ .bits = 32, .signed = true } } }};
        const s_wide: c.Schema = &.{.{ .name = "k", .meaning = c.Meaning.int64 }};
        const s_i64: c.Schema = &.{.{ .name = "a", .meaning = c.Meaning.int64 }};
        const s_u64: c.Schema = &.{.{ .name = "u", .meaning = c.Meaning.uint64 }};
        const s_dec: c.Schema = &.{.{ .name = "d", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } } }};
        const s_date: c.Schema = &.{.{ .name = "dt", .meaning = .date }};
        const s_ts: c.Schema = &.{.{ .name = "ts", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } } }};
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "narrow")) return .{ .name = "narrow", .schema = s_narrow, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "wide")) return .{ .name = "wide", .schema = s_wide, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "signed64")) return .{ .name = "signed64", .schema = s_i64, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "wide_u64")) return .{ .name = "wide_u64", .schema = s_u64, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "dec9")) return .{ .name = "dec9", .schema = s_dec, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "dates")) return .{ .name = "dates", .schema = s_date, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "stamps")) return .{ .name = "stamps", .schema = s_ts, .versions = &.{"1"}, .replayable = true };
            return describe(null, undefined, name);
        }
    };
    var p_in: Programs = .{ .arena = a, .parse = parse };
    const b_in = try bind.bind(a, &p_in, .{ .describe = Sub.desc }, "SELECT a FROM narrow WHERE a IN (SELECT k FROM wide)", .{});
    var saw_semi = false;
    for (b_in.relations) |rel| if (rel.does == .join and rel.does.join.kind == .semi) {
        saw_semi = true;
        try t.expectEqual(c.Lane.int, p_in.of(rel.does.join.left_keys[0]).field.meaning.lane());
        try t.expectEqual(c.Lane.int, p_in.of(rel.does.join.right_keys[0]).field.meaning.lane());
    };
    try t.expect(saw_semi);

    var p_nin: Programs = .{ .arena = a, .parse = parse };
    const b_nin = try bind.bind(a, &p_nin, .{ .describe = Sub.desc }, "SELECT a FROM signed64 WHERE a NOT IN (SELECT u FROM wide_u64)", .{});
    var saw_nin = false;
    for (b_nin.relations) |rel| if (rel.does == .join and rel.does.join.kind == .not_in) {
        saw_nin = true;
        try t.expect(p_nin.of(rel.does.join.left_keys[0]).field.meaning.eql(c.Meaning.int128));
        try t.expectEqual(c.Lane.wide, p_nin.of(rel.does.join.left_keys[0]).field.meaning.lane());
        try t.expect(p_nin.of(rel.does.join.right_keys[0]).field.meaning.eql(c.Meaning.uint64));
        try t.expectEqual(c.Lane.wide, p_nin.of(rel.does.join.right_keys[0]).field.meaning.lane());
    };
    try t.expect(saw_nin);

    // INT32 vs DECIMAL(9, 2) coerces both keys to DECIMAL(12, 2).
    const want_dec: c.Meaning = .{ .decimal = .{ .precision = 12, .scale = 2 } };
    var p_dec: Programs = .{ .arena = a, .parse = parse };
    const b_dec = try bind.bind(a, &p_dec, .{ .describe = Sub.desc }, "SELECT a FROM narrow WHERE a NOT IN (SELECT d FROM dec9)", .{});
    var saw_dec = false;
    for (b_dec.relations) |rel| if (rel.does == .join and rel.does.join.kind == .not_in) {
        saw_dec = true;
        try t.expect(p_dec.of(rel.does.join.left_keys[0]).field.meaning.eql(want_dec));
        try t.expect(p_dec.of(rel.does.join.right_keys[0]).field.meaning.eql(.{ .decimal = .{ .precision = 9, .scale = 2 } }));
        try t.expectEqual(c.Lane.int, p_dec.of(rel.does.join.right_keys[0]).field.meaning.lane());
    };
    try t.expect(saw_dec);

    // DATE vs TIMESTAMP has no commonMeaning and is refused cleanly at bind time.
    var p_dt: Programs = .{ .arena = a, .parse = parse };
    try t.expectError(error.JoinKeyTypeMismatch, bind.bind(a, &p_dt, .{ .describe = Sub.desc }, "SELECT dt FROM dates WHERE dt IN (SELECT ts FROM stamps)", .{}));
}

test "plan: FLOAT arithmetic in join keys, semi-joins, and scalar subqueries refuses with FloatArithmeticComparison" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(256 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const S = struct {
        const cols: c.Schema = &.{
            .{ .name = "id", .meaning = c.Meaning.int32 },
            .{ .name = "x", .meaning = c.Meaning.float32 },
            .{ .name = "k", .meaning = c.Meaning.int32 },
            .{ .name = "g", .meaning = .text },
            .{ .name = "d", .meaning = c.Meaning.float64 },
            .{ .name = "dc", .meaning = .{ .decimal = .{ .precision = 10, .scale = 2 } } },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            return .{ .name = name, .schema = cols, .versions = &.{"1"}, .replayable = true };
        }
    };

    const refused = [_][]const u8{
        "SELECT a.id FROM t a JOIN t b ON a.x + 1 = b.x",
        "SELECT a.id FROM t a JOIN t b ON round(a.x, 1) = b.x",
        "SELECT a.id FROM t a LEFT JOIN t b ON a.x + 1 = b.x",
        "SELECT a.id FROM t a JOIN (SELECT id, x + 1 AS v FROM t) b ON b.v = a.x",
        "SELECT a.id FROM t a JOIN (SELECT id, x + 1 AS v FROM t) b ON b.v + 0 = a.x",
        "SELECT a.id FROM t a WHERE EXISTS (SELECT 1 FROM t b WHERE a.x + 1 = b.x)",
        "SELECT a.id FROM t a WHERE NOT EXISTS (SELECT 1 FROM t b WHERE a.x + 1 = b.x)",
        "SELECT id FROM t WHERE x IN (SELECT x + 1 FROM t)",
        "SELECT id FROM t WHERE x NOT IN (SELECT x + 1 FROM t)",
        "SELECT id FROM t WHERE x + 1 IN (SELECT x FROM t)",
        "SELECT id FROM t WHERE x = (SELECT min(x) + 1 FROM t)",
        "SELECT id FROM t WHERE (SELECT min(x) + 1 FROM t) = 1.1",
        "SELECT id FROM t WHERE x IN ((SELECT min(x) + 1 FROM t), 0.1)",
        "SELECT id FROM t WHERE x BETWEEN (SELECT min(x) + 1 FROM t) AND 10",
        "SELECT id FROM t WHERE x = (SELECT min(x + 1) FROM t)",
        "SELECT a.id FROM t a WHERE a.x = (SELECT min(b.x) + 1 FROM t b WHERE b.k = a.k)",
        "SELECT a.id FROM t a WHERE a.x = (SELECT min(b.x + 1) FROM t b WHERE b.k = a.k)",
        "SELECT a.id FROM t a WHERE (SELECT min(b.x + 1) FROM t b WHERE b.k = a.k) = 1.1",
        "SELECT id, CASE WHEN x = (SELECT min(x) + 1 FROM t) THEN 1 ELSE 0 END AS c FROM t",
        "SELECT g FROM t GROUP BY g HAVING max(x) = (SELECT min(x) + 1 FROM t)",
        "SELECT a.id FROM t a JOIN t b ON a.k = b.k AND a.x = (SELECT min(x) + 1 FROM t)",
        "SELECT id FROM t WHERE x = (SELECT sum(x + 1) FROM t WHERE id = 1)",
        "SELECT id FROM t WHERE x = (SELECT avg(x + 1) FROM t WHERE id = 1)",
        "SELECT id FROM t WHERE x = (SELECT sum(DISTINCT x + 1) FROM t WHERE id = 1)",
        "SELECT id FROM t WHERE x = (SELECT sum(CASE WHEN id = 1 THEN x + 1 ELSE 0 END) FROM t)",
        "SELECT id FROM t WHERE x = (SELECT sum(x + 1) FILTER (WHERE id = 1) FROM t)",
        "SELECT id FROM t WHERE x = (SELECT stddev_pop(x + 1) FROM t)",
        "SELECT id FROM t WHERE id = (SELECT count(DISTINCT x + 16777216) FROM t)",
        "SELECT id FROM t WHERE id = (SELECT arg_min(id, x + 1) FROM t)",
        "SELECT id FROM t WHERE x IN (SELECT sum(x + 1) FROM t WHERE id = 1)",
        "SELECT id FROM t WHERE x IN (SELECT sum(x + 1) OVER (PARTITION BY id) FROM t WHERE id = 1)",
        "SELECT id FROM t WHERE x = (SELECT sum(x + 1) OVER () FROM t WHERE id = 1)",
        "SELECT a.id FROM t a JOIN (SELECT sum(x + 1) AS v FROM t WHERE id = 1) b ON a.x = b.v",
        "SELECT a.id FROM t a WHERE a.x = (SELECT avg(b.x + 1) FROM t b WHERE b.k = a.k)",
        "SELECT a.id FROM t a WHERE a.x = (SELECT avg(b.x + 1) FILTER (WHERE b.id = 1) FROM t b WHERE b.k = a.k)",
        "SELECT a.id FROM t a WHERE a.id = (SELECT count(DISTINCT b.x + 16777216) FROM t b WHERE b.k = a.k)",
        "SELECT a.id FROM t a JOIN (SELECT avg_state(x + 1) AS s FROM t WHERE id = 1) b ON a.x = b.s__sum",
        "SELECT id FROM t WHERE x = (SELECT s__sum FROM (SELECT avg_state(x + 1) AS s FROM t WHERE id = 1) q)",
        "SELECT id FROM t WHERE id = (SELECT s__count FROM (SELECT avg_state(DISTINCT x + 16777216) AS s FROM t) q)",
        "SELECT a.id FROM t a JOIN (SELECT avg_state(DISTINCT x + 16777216) AS s FROM t) b ON a.id = b.s__count",
        "SELECT a.id FROM t a JOIN (SELECT g, sum(x + 1) AS v FROM t GROUP BY ROLLUP(g)) b ON a.x = b.v",
    };
    for (refused) |sql| {
        errdefer std.debug.print("expected refusal: {s}\n", .{sql});
        var progs: Programs = .{ .arena = a, .parse = parse };
        try t.expectError(error.FloatArithmeticComparison, bind.bind(a, &progs, .{ .describe = S.desc }, sql, .{}));
    }

    // Incompatible type error still takes precedence over FloatArithmeticComparison on join keys.
    {
        var progs: Programs = .{ .arena = a, .parse = parse };
        try t.expectError(error.JoinKeyTypeMismatch, bind.bind(a, &progs, .{ .describe = S.desc }, "SELECT a.id FROM t a JOIN t b ON a.x + 1 = b.g", .{}));
    }

    // Allowed forms must keep binding cleanly (no regressions vs 0.6.4 or 979f332af).
    const allowed = [_][]const u8{
        "SELECT a.id FROM t a JOIN t b ON a.x = b.x",
        "SELECT a.id FROM t a JOIN t b ON abs(a.x) = b.x",
        "SELECT a.id FROM t a JOIN t b ON CAST(a.x AS DOUBLE) + 1 = b.d",
        "SELECT a.id FROM t a JOIN t b ON a.k + 1 = b.k",
        "SELECT a.id FROM t a JOIN t b ON a.d + 1 = b.d",
        "SELECT a.id FROM t a JOIN t b ON a.dc + 1 = b.dc",
        "SELECT id FROM t WHERE x > (SELECT avg(x) FROM t)",
        "SELECT id FROM t WHERE x = (SELECT min(x) FROM t)",
        "SELECT id FROM t WHERE (SELECT min(x) + 1 FROM t) IS NOT NULL",
        "SELECT id, (SELECT min(x + 1) FROM t) AS s FROM t",
        "SELECT a.id FROM t a WHERE (SELECT min(b.x + 1) FROM t b WHERE b.k = a.k) IS NOT NULL",
        "SELECT id FROM (SELECT id, x + 1 AS v FROM t) WHERE v > 5",
        "SELECT id FROM (SELECT id, x + 1 AS v FROM t) WHERE v = 1.1",
        "SELECT id FROM (SELECT id, x + 1 AS v FROM t) WHERE v + 0 = 1.1",
        "SELECT id, CASE WHEN v = 1.1 THEN 1 ELSE 0 END AS c FROM (SELECT id, x + 1 AS v FROM t)",
        "SELECT id, nullif(v, 1.1) AS n FROM (SELECT id, x + 1 AS v FROM t)",
        "SELECT id FROM (SELECT id, coalesce(x, 0) AS v FROM t) WHERE v = 0.1",
        "SELECT g FROM (SELECT g, coalesce(min(x), 0) AS v FROM t GROUP BY g) q WHERE v = 0.1",
        "SELECT x + 1 AS v, count(*) AS n FROM t GROUP BY x + 1",
        "SELECT id FROM t WHERE x = (SELECT sum(x) FROM t WHERE id = 1)",
        "SELECT id FROM t WHERE x = (SELECT avg(x) FROM t WHERE id = 1)",
        "SELECT id FROM t WHERE x = (SELECT sum(DISTINCT x) FROM t WHERE id = 1)",
        "SELECT id FROM t WHERE id = (SELECT count(DISTINCT x) FROM t)",
        "SELECT a.id FROM t a JOIN (SELECT sum(x) AS v FROM t) b ON a.x = b.v",
        "SELECT a.id FROM t a JOIN (SELECT avg(x) AS v FROM t) b ON a.x = b.v",
        "SELECT a.id FROM t a JOIN (SELECT sum(DISTINCT x) AS v FROM t) b ON a.x = b.v",
        "SELECT a.id FROM t a JOIN (SELECT count(DISTINCT x) AS n FROM t) b ON a.id = b.n",
        "SELECT id FROM t WHERE x = (SELECT sum(CAST(x AS DOUBLE) + 1) FROM t WHERE id = 1)",
        "SELECT id FROM t WHERE id = (SELECT count(x + 1) FROM t)",
        "SELECT id FROM t WHERE id = (SELECT count(x + 1) OVER (PARTITION BY id) FROM t WHERE id = 1)",
        "SELECT a.id FROM t a WHERE a.id = (SELECT count(b.x + 1) FROM t b WHERE b.k = a.k)",
        "SELECT a.id FROM t a JOIN (SELECT avg_state(x + 1) AS s FROM t) b ON a.id = b.s__count",
        "SELECT id FROM t WHERE id = (SELECT s__count FROM (SELECT avg_state(x + 1) AS s FROM t) q)",
        "SELECT a.id FROM t a JOIN (SELECT avg_state(x) AS s FROM t) b ON a.x = b.s__sum",
        "SELECT g FROM t GROUP BY g HAVING sum(x + 1) > 1",
        "SELECT g FROM t GROUP BY g HAVING count(DISTINCT x + 1) > 1",
        "SELECT id FROM t QUALIFY sum(x + 1) OVER (PARTITION BY id) > 1",
        "SELECT v FROM (SELECT sum(x + 1) AS v FROM t) WHERE v > 1",
        "SELECT sum(x + 1) AS s, avg(x + 1) AS a, count(DISTINCT x + 1) AS c, stddev_pop(x + 1) AS sd FROM t",
        "SELECT id, sum(x + 1) OVER (PARTITION BY id) AS w FROM t",
        "SELECT avg_state(x + 1) AS s FROM t",
    };
    for (allowed) |sql| {
        errdefer std.debug.print("unexpected failure: {s}\n", .{sql});
        var progs: Programs = .{ .arena = a, .parse = parse };
        _ = try bind.bind(a, &progs, .{ .describe = S.desc }, sql, .{});
    }
}

test "plan: typed literals and INTERVAL parse with DuckDB rules and keep keywords usable as names" {
    const admit = @import("meaning/admit.zig");
    const tree = @import("meaning/tree.zig");

    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    // 1. Lookahead skips spaces, newlines, and nested comments and builds CAST('...' AS <UPPER>).
    for ([_]struct { sql: []const u8, ty: []const u8, val: []const u8, alias: ?[]const u8 }{
        .{ .sql = "SELECT DATE /* x */ '2024-01-01' FROM t", .ty = "DATE", .val = "2024-01-01", .alias = null },
        .{ .sql = "SELECT DATE\n -- c\n '2024-01-01' d FROM t", .ty = "DATE", .val = "2024-01-01", .alias = "d" },
        .{ .sql = "SELECT TIMESTAMP /* /* nested */ */ '2024-01-01 10:00:00' FROM t", .ty = "TIMESTAMP", .val = "2024-01-01 10:00:00", .alias = null },
        .{ .sql = "SELECT TIME '12:34:56' FROM t", .ty = "TIME", .val = "12:34:56", .alias = null },
        .{ .sql = "SELECT TIMESTAMPTZ '2024-01-01 12:34:56+00' FROM t", .ty = "TIMESTAMPTZ", .val = "2024-01-01 12:34:56+00", .alias = null },
        .{ .sql = "SELECT date'1994-01-01' AS d FROM t", .ty = "DATE", .val = "1994-01-01", .alias = "d" },
    }) |case| {
        const root = try admit.parseOne(a, parse, case.sql, .{});
        const rc = tree.list(root.u.select.result_columns)[0];
        const expr: *tree.Node = rc.u.result_column.expr;
        try t.expectEqual(@as(lp.LpNodeKind, lp.LP_EXPR_CAST), expr.kind);
        try t.expectEqual(@as(c_int, 0), expr.u.cast.is_try);
        try t.expectEqualStrings(case.ty, std.mem.span(expr.u.cast.type_name));
        const lit: *tree.Node = expr.u.cast.expr;
        try t.expectEqual(@as(lp.LpNodeKind, lp.LP_EXPR_LITERAL_STRING), lit.kind);
        try t.expectEqualStrings(case.val, std.mem.span(lit.u.literal.value));
        if (case.alias) |want| {
            try t.expect(rc.u.result_column.alias != null);
            try t.expectEqualStrings(want, try tree.unquoted(a, rc.u.result_column.alias));
        } else try t.expect(rc.u.result_column.alias == null);
    }

    // 2. Dot guard: `t.date 'x'` remains a qualified column reference with alias `'x'`.
    {
        const root = try admit.parseOne(a, parse, "SELECT t.date 'x' FROM t", .{});
        const rc = tree.list(root.u.select.result_columns)[0];
        const expr: *tree.Node = rc.u.result_column.expr;
        try t.expectEqual(@as(lp.LpNodeKind, lp.LP_EXPR_COLUMN_REF), expr.kind);
        try t.expectEqualStrings("t", std.mem.span(expr.u.column_ref.table));
        try t.expectEqualStrings("date", std.mem.span(expr.u.column_ref.column));
        try t.expect(rc.u.result_column.alias != null);
        try t.expectEqualStrings("x", try tree.unquoted(a, rc.u.result_column.alias));
    }

    // 3. Keywords stay usable as column names, table names, function calls, and aliases (lower and upper case).
    for ([_][]const u8{
        "SELECT date, time, timestamp, timestamptz, interval, day, year, month, second FROM date",
        "SELECT DATE, TIME, TIMESTAMP, TIMESTAMPTZ, INTERVAL, DAY, YEAR, MONTH, SECOND FROM INTERVAL",
        "SELECT 1 date, 2 time, 3 timestamp, 4 timestamptz, 5 interval, 6 day, 7 year FROM time",
        "SELECT 1 AS DATE, 2 AS TIME, 3 AS TIMESTAMP, 4 AS INTERVAL FROM timestamp",
        "SELECT day(d), year(d), extract(day FROM d), interval - 5, interval + 5, t.interval, interval.a FROM interval",
    }) |sql| {
        _ = try admit.parseOne(a, parse, sql, .{});
    }

    // 4. INTERVAL forms matching DuckDB 2.0.1 (+ TPC-H Q1 `DAY (3)` precision).
    for ([_]struct { sql: []const u8, amt_kind: lp.LpNodeKind, amt: ?[]const u8, unit: ?[]const u8, alias: ?[]const u8 }{
        .{ .sql = "SELECT INTERVAL '1 day' d FROM t", .amt_kind = lp.LP_EXPR_LITERAL_STRING, .amt = "1 day", .unit = null, .alias = "d" },
        .{ .sql = "SELECT INTERVAL '1 day' AS d FROM t", .amt_kind = lp.LP_EXPR_LITERAL_STRING, .amt = "1 day", .unit = null, .alias = "d" },
        .{ .sql = "SELECT INTERVAL '1' day FROM t", .amt_kind = lp.LP_EXPR_LITERAL_STRING, .amt = "1", .unit = "day", .alias = null },
        .{ .sql = "SELECT INTERVAL '1' day d FROM t", .amt_kind = lp.LP_EXPR_LITERAL_STRING, .amt = "1", .unit = "day", .alias = "d" },
        .{ .sql = "SELECT INTERVAL '1' days FROM t", .amt_kind = lp.LP_EXPR_LITERAL_STRING, .amt = "1", .unit = "days", .alias = null },
        .{ .sql = "SELECT INTERVAL '90' day (3) FROM t", .amt_kind = lp.LP_EXPR_LITERAL_STRING, .amt = "90", .unit = "day", .alias = null },
        .{ .sql = "SELECT INTERVAL 1 day FROM t", .amt_kind = lp.LP_EXPR_LITERAL_INT, .amt = "1", .unit = "day", .alias = null },
        .{ .sql = "SELECT INTERVAL 1 day d FROM t", .amt_kind = lp.LP_EXPR_LITERAL_INT, .amt = "1", .unit = "day", .alias = "d" },
        .{ .sql = "SELECT INTERVAL 1.5 second FROM t", .amt_kind = lp.LP_EXPR_LITERAL_FLOAT, .amt = "1.5", .unit = "second", .alias = null },
        .{ .sql = "SELECT INTERVAL 1_000 second FROM t", .amt_kind = lp.LP_EXPR_LITERAL_INT, .amt = "1000", .unit = "second", .alias = null },
        .{ .sql = "SELECT INTERVAL '-1' day FROM t", .amt_kind = lp.LP_EXPR_LITERAL_STRING, .amt = "-1", .unit = "day", .alias = null },
        .{ .sql = "SELECT INTERVAL '+1' day FROM t", .amt_kind = lp.LP_EXPR_LITERAL_STRING, .amt = "+1", .unit = "day", .alias = null },
        .{ .sql = "SELECT INTERVAL '1 year 2 months 3 days' FROM t", .amt_kind = lp.LP_EXPR_LITERAL_STRING, .amt = "1 year 2 months 3 days", .unit = null, .alias = null },
        .{ .sql = "SELECT INTERVAL (1 + 1) day FROM t", .amt_kind = lp.LP_EXPR_BINARY_OP, .amt = null, .unit = "day", .alias = null },
    }) |case| {
        const root = try admit.parseOne(a, parse, case.sql, .{});
        const rc = tree.list(root.u.select.result_columns)[0];
        const expr: *tree.Node = rc.u.result_column.expr;
        try t.expectEqual(@as(lp.LpNodeKind, lp.LP_EXPR_INTERVAL), expr.kind);
        const amt: *tree.Node = expr.u.interval.amount;
        try t.expectEqual(case.amt_kind, amt.kind);
        if (case.amt) |want_amt| try t.expectEqualStrings(want_amt, std.mem.span(amt.u.literal.value));
        if (case.unit) |want_unit| {
            try t.expect(expr.u.interval.unit != null);
            try t.expectEqualStrings(want_unit, std.mem.span(expr.u.interval.unit));
        } else try t.expect(expr.u.interval.unit == null);
        if (case.alias) |want_alias| {
            try t.expect(rc.u.result_column.alias != null);
            try t.expectEqualStrings(want_alias, try tree.unquoted(a, rc.u.result_column.alias));
        } else try t.expect(rc.u.result_column.alias == null);
    }

    // 5. Typed literals and INTERVAL arithmetic bind.
    const Lit = struct {
        const schema: c.Schema = &.{
            .{ .name = "id", .meaning = c.Meaning.int64 },
            .{ .name = "d", .meaning = .date, .nullable = true },
            .{ .name = "ts_u", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } }, .nullable = true },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "lit")) return .{ .name = "lit", .schema = schema, .versions = &.{"1"}, .replayable = true };
            return describe(null, undefined, name);
        }
    };
    for ([_][]const u8{
        "SELECT id FROM lit WHERE d <= DATE '1998-09-02'",
        "SELECT id FROM lit WHERE d < DATE '1994-01-01' + INTERVAL '1' YEAR",
        "SELECT id FROM lit WHERE d <= date '1998-12-01' - interval '90' day (3)",
        "SELECT id FROM lit WHERE d < DATE '2020-03-31' - INTERVAL '1' MONTH + INTERVAL '1' DAY",
        "SELECT id FROM lit WHERE ts_u >= TIMESTAMP '2020-01-01 00:00:00' - INTERVAL '1.5' SECOND",
        "SELECT id FROM lit WHERE d BETWEEN DATE '2020-03-01' AND DATE '2020-03-01' + INTERVAL '3' MONTH",
        "SELECT CASE WHEN d < DATE '2020-06-01' THEN 1 ELSE 0 END AS bucket FROM lit",
        "SELECT DATE '1994-01-01' + INTERVAL '1' YEAR AS next_yr FROM lit",
        "SELECT id FROM lit WHERE d >= DATE /* comment */ '1994-01-01' AND d < DATE '1994-01-01' + INTERVAL 1 YEAR",
        "SELECT id FROM lit WHERE ts_u < ts_u + INTERVAL '1' DAY",
        "SELECT id FROM lit WHERE CAST(d AS TIMESTAMP) < d + INTERVAL '1' DAY",
    }) |sql| {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        _ = try bind.bind(a, &p, .{ .describe = Lit.desc }, sql, .{});
    }

    // 6. Invalid literals, unsupported interval uses, and TIME/TIMESTAMPTZ literals refuse cleanly (never mis-lowered).
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "SELECT id FROM lit WHERE d < DATE '2020-13-01'", .err = error.BadValue },
        .{ .sql = "SELECT id FROM lit WHERE ts_u < TIMESTAMP '2020-01-01 25:00:00'", .err = error.BadValue },
        .{ .sql = "SELECT id FROM lit WHERE d < DATE '9999-12-31' + INTERVAL '2000000' YEAR", .err = error.BadValue },
        .{ .sql = "SELECT id FROM lit WHERE ts_u > INTERVAL '1' DAY", .err = error.IntervalNotSupported },
        // A DATE and a TIMESTAMP compare only after a CAST.
        .{ .sql = "SELECT id FROM lit WHERE d < d + INTERVAL '1' DAY", .err = error.TypeMismatch },
        .{ .sql = "SELECT id FROM lit WHERE d < DATE '2020-01-01' + INTERVAL '1.5' DAY", .err = error.BadInterval },
        .{ .sql = "SELECT id FROM lit WHERE d < DATE '2020-01-01' + INTERVAL '5'", .err = error.BadInterval },
        .{ .sql = "SELECT id FROM lit WHERE d < DATE '2020-01-01' + INTERVAL (1 + 1) DAY", .err = error.IntervalNotSupported },
        .{ .sql = "SELECT INTERVAL '1' DAY AS iv FROM lit", .err = error.IntervalNotSupported },
        .{ .sql = "SELECT TIME '12:34:56' AS x FROM lit", .err = error.UnknownFunction },
        .{ .sql = "SELECT TIMESTAMPTZ '2024-01-01 12:34:56+00' AS x FROM lit", .err = error.UnknownFunction },
        .{ .sql = "SELECT id FROM lit WHERE d = TIME '12:34:56'", .err = error.BadValue },
        .{ .sql = "SELECT id FROM lit WHERE ts_u = TIMESTAMPTZ '2024-01-01 12:34:56+00'", .err = error.BadValue },
        .{ .sql = "SELECT INTERVAL '1 day' year AS iv FROM lit", .err = error.BadInterval },
    }) |case| {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        try t.expectError(case.err, bind.bind(a, &p, .{ .describe = Lit.desc }, case.sql, .{}));
    }

    // 7. Actionable messages for filter CAST('NaN'/'Inf' AS DOUBLE), TIMESTAMPTZ literals, and make_date(CAST(...)).
    const ReportBuf = struct {
        buf: [512]u8 = undefined,
        len: usize = 0,
        fn write(ctx: ?*anyopaque, msg: []const u8) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            const n = @min(msg.len, self.buf.len - self.len);
            @memcpy(self.buf[self.len..][0..n], msg[0..n]);
            self.len += n;
        }
        fn report(self: *@This()) @import("../core/remote_url.zig").Report {
            return .{ .context = self, .write = write };
        }
    };
    for ([_]struct { sql: []const u8, want: []const u8, forbid: ?[]const u8 = null }{
        .{
            .sql = "SELECT id FROM lit WHERE id = CAST('NaN' AS DOUBLE)",
            .want = "col > 1e400 or --filter 'col = nan'",
            .forbid = "CAST(col AS VARCHAR)",
        },
        .{
            .sql = "SELECT id FROM lit WHERE id = CAST('Inf' AS DOUBLE)",
            .want = "1e400 or -1e400",
        },
        .{
            .sql = "SELECT id FROM lit WHERE id = CAST(1.5 AS DOUBLE)",
            .want = "write a number literal such as 1.5e0",
        },
        .{
            .sql = "SELECT id FROM lit WHERE id = CAST(0.1 AS FLOAT)",
            .want = "compare a FLOAT column with the plain number, such as 0.1",
        },
        .{
            .sql = "SELECT id FROM lit WHERE id = CAST(0.1 AS REAL)",
            .want = "compare a FLOAT column with the plain number, such as 0.1",
        },
        .{
            .sql = "SELECT id FROM lit WHERE id = CAST(0.1 AS FLOAT4)",
            .want = "compare a FLOAT column with the plain number, such as 0.1",
        },
        .{
            .sql = "SELECT id FROM lit WHERE ts_u > TIMESTAMPTZ '2024-01-05 00:00:00+00'",
            .want = "UTC TIMESTAMP without an offset",
        },
    }) |case| {
        var rb: ReportBuf = .{};
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag, .report = rb.report() };
        try t.expectError(error.BadValue, bind.bind(a, &p, .{ .describe = Lit.desc }, case.sql, .{}));
        try t.expect(std.mem.indexOf(u8, rb.buf[0..rb.len], case.want) != null);
        if (case.forbid) |bad| try t.expect(std.mem.indexOf(u8, rb.buf[0..rb.len], bad) == null);
    }
    // Speculative folding in `IS NULL` must not emit a diagnostic when the query succeeds.
    {
        var rb: ReportBuf = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .report = rb.report() };
        const q = "SELECT id FROM lit WHERE CAST('NaN' AS DOUBLE) IS NULL";
        _ = try bind.bind(a, &p, .{ .describe = Lit.desc }, q, .{});
        try t.expectEqual(@as(usize, 0), rb.len);
    }
    // 1-arg make_date on CAST/BIGINT and date literals explains what to write instead; VARCHAR columns do not.
    for ([_][]const u8{
        "SELECT make_date(CAST(id AS INTEGER)) AS x FROM lit",
        "SELECT make_date(id) AS x FROM lit",
    }) |sql| {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        try t.expectError(error.TypeMismatch, bind.bind(a, &p, .{ .describe = Lit.desc }, sql, .{}));
        const want = "CAST(epoch_ms(CAST(days AS BIGINT) * 86400000) AS DATE)";
        try t.expect(std.mem.indexOf(u8, diag.detail.type_mismatch.hint, want) != null);
    }
    {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        const sql = "SELECT make_date('2024-01-01') AS x FROM lit";
        try t.expectError(error.TypeMismatch, bind.bind(a, &p, .{ .describe = Lit.desc }, sql, .{}));
        try t.expect(std.mem.indexOf(u8, diag.detail.type_mismatch.hint, "DATE 'YYYY-MM-DD'") != null);
    }
    // lag/lead typed default hints follow the column type (DATE/TIMESTAMP/BOOLEAN vs NULL-only vs numbers/text).
    const WinTypes = struct {
        const s: c.Schema = &.{
            .{ .name = "id", .meaning = c.Meaning.int64 },
            .{ .name = "d", .meaning = .date, .nullable = true },
            .{ .name = "ts", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } }, .nullable = true },
            .{ .name = "ts_ns", .meaning = .{ .timestamp = .{ .unit = .nanos, .utc = false } }, .nullable = true },
            .{ .name = "tz", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = true } }, .nullable = true },
            .{ .name = "u", .meaning = .uuid, .nullable = true },
            .{ .name = "js", .meaning = .json, .nullable = true },
            .{ .name = "f", .meaning = c.Meaning.float32, .nullable = true },
            .{ .name = "dec", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
            return .{ .name = "wt", .schema = s, .versions = &.{"1"}, .replayable = true };
        }
    };
    for ([_]struct { sql: []const u8, want: []const u8, forbid: ?[]const u8 = null }{
        .{
            .sql = "SELECT lag(d, 1, DATE '2000-01-01') OVER (ORDER BY id) AS x FROM wt",
            .want = "CASE WHEN lag(1, n) OVER (...) IS NULL THEN x ELSE lag(col, n) OVER (...) END",
        },
        .{
            .sql = "SELECT lead(ts, 1, TIMESTAMP '2000-01-01 00:00:00') OVER (ORDER BY id) AS x FROM wt",
            .want = "CASE WHEN lead(1, n) OVER (...) IS NULL THEN x ELSE lead(col, n) OVER (...) END",
        },
        .{
            .sql = "SELECT lag(tz, 1, DATE '2000-01-01') OVER (ORDER BY id) AS x FROM wt",
            .want = "can only be NULL for a column of this type",
        },
        .{
            .sql = "SELECT lag(ts_ns, 1, TIMESTAMP '2000-01-01 00:00:00') OVER (ORDER BY id) AS x FROM wt",
            .want = "can only be NULL for a column of this type",
        },
        .{
            .sql = "SELECT lag(u, 1, DATE '2000-01-01') OVER (ORDER BY id) AS x FROM wt",
            .want = "can only be NULL for a column of this type",
        },
        .{
            .sql = "SELECT lag(js, 1, TRUE) OVER (ORDER BY id) AS x FROM wt",
            .want = "can only be NULL for a column of this type",
        },
        .{
            .sql = "SELECT lag(f, 1, CAST(1.5 AS DOUBLE)) OVER (ORDER BY id) AS x FROM wt",
            .want = "plain number literal without a CAST, such as 0.0",
        },
        .{
            .sql = "SELECT lag(dec, 1, CAST(1.1 AS DECIMAL(9, 2))) OVER (ORDER BY id) AS x FROM wt",
            .want = "plain number literal without a CAST",
        },
    }) |case| {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        try t.expectError(error.WindowNotSupported, bind.bind(a, &p, .{ .describe = WinTypes.desc }, case.sql, .{}));
        try t.expect(std.mem.indexOf(u8, diag.detail.refused.get(), case.want) != null);
    }
    // CAST(FLOAT expression AS VARCHAR) names FLOAT as the reason and suggests CAST(... AS DOUBLE).
    const Flt = struct {
        const s: c.Schema = &.{
            .{ .name = "f", .meaning = c.Meaning.float32, .nullable = true },
            .{ .name = "s", .meaning = .text, .nullable = true },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
            return .{ .name = "flt", .schema = s, .versions = &.{"1"}, .replayable = true };
        }
    };
    {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        const sql = "SELECT make_date(s) AS x FROM flt";
        try t.expectError(error.TypeMismatch, bind.bind(a, &p, .{ .describe = Flt.desc }, sql, .{}));
        try t.expectEqualStrings("", diag.detail.type_mismatch.hint);
    }
    for ([_][]const u8{
        "SELECT CAST(f + 1.0 AS VARCHAR) AS x FROM flt",
        "SELECT CAST(round(f, 1) AS VARCHAR) AS x FROM flt",
        "SELECT CAST(f * 2 AS VARCHAR) AS x FROM flt",
        "SELECT CAST(abs(f) AS VARCHAR) AS x FROM flt",
        "SELECT CAST(coalesce(f, 0.0) AS VARCHAR) AS x FROM flt",
        "SELECT TRY_CAST(f + 1.0 AS VARCHAR) AS x FROM flt",
    }) |sql| {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        try t.expectError(error.TypeMismatch, bind.bind(a, &p, .{ .describe = Flt.desc }, sql, .{}));
        try t.expect(std.mem.indexOf(u8, diag.detail.type_mismatch.what.get(), "FLOAT expression") != null);
        const hint = diag.detail.type_mismatch.hint;
        try t.expect(std.mem.indexOf(u8, hint, "CAST the FLOAT to DOUBLE first") != null);
    }
    for ([_][]const u8{
        "SELECT CAST(f AS VARCHAR) AS x FROM flt",
        "SELECT CAST(CAST(f AS DOUBLE) + 1.0 AS VARCHAR) AS x FROM flt",
    }) |sql| {
        var p: Programs = .{ .arena = a, .parse = parse };
        _ = try bind.bind(a, &p, .{ .describe = Flt.desc }, sql, .{});
    }
}

test "plan: unaliased join expressions use sql_names.ofJoin while single-table qualified expressions require alias" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const J = struct {
        const s_f: c.Schema = &.{
            .{ .name = "id", .meaning = c.Meaning.int64 },
            .{ .name = "fk", .meaning = c.Meaning.int64 },
            .{ .name = "price", .meaning = c.Meaning.int64 },
        };
        const s_d: c.Schema = &.{
            .{ .name = "pk", .meaning = c.Meaning.int64 },
            .{ .name = "k", .meaning = c.Meaning.int64 },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "f")) return .{ .name = "f", .schema = s_f, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "d")) return .{ .name = "d", .schema = s_d, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "ja")) return .{ .name = "ja", .schema = &.{
                .{ .name = "id", .meaning = c.Meaning.int64 },
                .{ .name = "k", .meaning = c.Meaning.int64 },
                .{ .name = "price", .meaning = c.Meaning.int64 },
            }, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "jb")) return .{ .name = "jb", .schema = s_d, .versions = &.{"1"}, .replayable = true };
            return describe(null, undefined, name);
        }
    };

    var p: Programs = .{ .arena = a, .parse = parse };
    const b1 = try bind.bind(a, &p, .{ .describe = J.desc }, "SELECT f.id + 1 FROM f JOIN d ON f.fk = d.pk", .{});
    const s1 = b1.relations[b1.root.index()].schema;
    try t.expectEqual(@as(usize, 1), s1.len);
    try t.expectEqualStrings("(f.id + 1)", s1[0].name);

    const b2 = try bind.bind(a, &p, .{ .describe = J.desc }, "SELECT a.price + 1, price + 1, a.id FROM ja a JOIN jb b ON a.k = b.k", .{});
    const s2 = b2.relations[b2.root.index()].schema;
    try t.expectEqual(@as(usize, 3), s2.len);
    try t.expectEqualStrings("(a.price + 1)", s2[0].name);
    try t.expectEqualStrings("(price + 1)", s2[1].name);
    try t.expectEqualStrings("id", s2[2].name);

    const b3 = try bind.bind(a, &p, .{ .describe = J.desc }, "SELECT f.id + 1 FROM f, d WHERE f.fk = d.pk", .{});
    const s3 = b3.relations[b3.root.index()].schema;
    try t.expectEqual(@as(usize, 1), s3.len);
    try t.expectEqualStrings("(f.id + 1)", s3[0].name);

    try t.expectError(error.SelectAliasRequired, bind.bind(a, &p, .{ .describe = J.desc }, "SELECT f.id + 1 FROM f", .{}));
    try t.expectError(error.SelectAliasRequired, bind.bind(a, &p, .{ .describe = J.desc }, "SELECT CASE WHEN f.id > 1 THEN 1 ELSE 0 END FROM f JOIN d ON f.fk = d.pk", .{}));
}

test "plan: ILIKE and NOT ILIKE parse, bind, keep ilike usable as name, and refuse bad forms" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const admit = @import("meaning/admit.zig");
    // 1. AST + unparse for ILIKE and NOT ILIKE.
    const r1 = try admit.parseOne(a, parse, "SELECT s FROM t WHERE s ILIKE 'foo%'", .{});
    const w1: *const lp.LpNode = r1.u.select.where orelse return error.TestUnexpectedResult;
    try t.expect(w1.kind == lp.LP_EXPR_BINARY_OP);
    try t.expect(w1.u.binary.op == lp.LP_OP_ILIKE);
    try t.expectEqualStrings("ILIKE", std.mem.span(lp.lp_binop_name(lp.LP_OP_ILIKE)));
    try t.expectEqualStrings("SELECT s FROM t WHERE s ILIKE 'foo%'", std.mem.span(lp.lp_ast_to_sql(r1, parse)));

    const r2 = try admit.parseOne(a, parse, "SELECT s FROM t WHERE s NOT ILIKE 'bar_'", .{});
    const w2: *const lp.LpNode = r2.u.select.where orelse return error.TestUnexpectedResult;
    try t.expect(w2.kind == lp.LP_EXPR_UNARY_OP);
    try t.expect(w2.u.unary.op == lp.LP_UOP_NOT);
    const inner2: *const lp.LpNode = w2.u.unary.operand orelse return error.TestUnexpectedResult;
    try t.expect(inner2.u.binary.op == lp.LP_OP_ILIKE);
    try t.expectEqualStrings("SELECT s FROM t WHERE NOT s ILIKE 'bar_'", std.mem.span(lp.lp_ast_to_sql(r2, parse)));

    // 2. Bind through engine, plus `ilike` / `ILIKE` as column name, table alias, and column alias.
    var flag_diag: Diag = .{};
    try t.expectError(error.BadOperator, filter_parser.parseSyntaxWithDiag(a, "s ILIKE 'a%'", &flag_diag));
    try t.expect(flag_diag.detail == .refused);
    try t.expectEqualStrings("--filter does not support ILIKE. For an ASCII pattern, use ILIKE in a SQL WHERE clause with -q", flag_diag.detail.refused.get());
    const Il = struct {
        const schema: c.Schema = &.{
            .{ .name = "s", .meaning = .text },
            .{ .name = "g", .meaning = .text },
            .{ .name = "n", .meaning = c.Meaning.int64 },
            .{ .name = "ilike", .meaning = .text },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
            return .{ .name = "t", .schema = schema, .versions = &.{"1"}, .replayable = true };
        }
    };

    for ([_][]const u8{
        "SELECT s FROM t WHERE s ILIKE 'a%'",
        "SELECT s FROM t WHERE s NOT ILIKE 'b%'",
        "SELECT s FROM t WHERE n IS DISTINCT FROM NULL",
        "SELECT s FROM t WHERE n IS NOT DISTINCT FROM NULL",
        "SELECT s FROM t WHERE upper(s) ILIKE 'a%'",
        "SELECT s FROM t WHERE CASE WHEN s ILIKE 'a%' THEN 1 ELSE 0 END = 1",
        "SELECT ilike AS ILIKE FROM t ilike WHERE ilike = 'x'",
        "SELECT s AS ilike FROM t",
    }) |sql| {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        _ = try bind.bind(a, &p, .{ .describe = Il.desc }, sql, .{});
    }

    // 3. Refusals: non-string-literal RHS, non-ASCII pattern, non-string LHS, ESCAPE clauses.
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "SELECT s FROM t WHERE s ILIKE g", .err = error.BadValue },
        .{ .sql = "SELECT s FROM t WHERE s ILIKE 123", .err = error.BadValue },
        .{ .sql = "SELECT s FROM t WHERE s ILIKE NULL", .err = error.BadValue },
        .{ .sql = "SELECT s FROM t WHERE s ILIKE 'é%'", .err = error.IlikePatternNotAscii },
        .{ .sql = "SELECT s FROM t WHERE n ILIKE '1%'", .err = error.UnsupportedType },
        .{ .sql = "SELECT s FROM t WHERE s ILIKE 'a%' ESCAPE '!'", .err = error.BadValue },
        .{ .sql = "SELECT s FROM t WHERE s LIKE 'a%' ESCAPE 'zpq:ilike'", .err = error.BadValue },
    }) |case| {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        try t.expectError(case.err, bind.bind(a, &p, .{ .describe = Il.desc }, case.sql, .{}));
    }
}

test "plan: :: cast respects unary precedence, DOUBLE PRECISION, params, and INTERVAL '5' FORTNIGHT" {
    const admit = @import("meaning/admit.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    // 1. `-1::VARCHAR` parses as `-(1::VARCHAR)`, matching DuckDB 2.0.1; `(-1)::VARCHAR` casts -1.
    const r_neg = try admit.parseOne(a, parse, "SELECT -1::VARCHAR AS x", .{});
    const rc_neg: *const lp.LpNode = r_neg.u.select.result_columns.items[0] orelse return error.TestUnexpectedResult;
    const e_neg: *const lp.LpNode = rc_neg.u.result_column.expr orelse return error.TestUnexpectedResult;
    try t.expect(e_neg.kind == lp.LP_EXPR_UNARY_OP);
    try t.expect(e_neg.u.unary.op == lp.LP_UOP_MINUS);
    const e_neg_inner: *const lp.LpNode = e_neg.u.unary.operand orelse return error.TestUnexpectedResult;
    try t.expect(e_neg_inner.kind == lp.LP_EXPR_CAST);
    try t.expectEqualStrings("VARCHAR", std.mem.span(e_neg_inner.u.cast.type_name));

    const r_paren = try admit.parseOne(a, parse, "SELECT (-1)::VARCHAR AS x", .{});
    const rc_paren: *const lp.LpNode = r_paren.u.select.result_columns.items[0] orelse return error.TestUnexpectedResult;
    const e_paren: *const lp.LpNode = rc_paren.u.result_column.expr orelse return error.TestUnexpectedResult;
    try t.expect(e_paren.kind == lp.LP_EXPR_CAST);
    try t.expectEqualStrings("VARCHAR", std.mem.span(e_paren.u.cast.type_name));
    const e_paren_inner: *const lp.LpNode = e_paren.u.cast.expr orelse return error.TestUnexpectedResult;
    try t.expect(e_paren_inner.kind == lp.LP_EXPR_UNARY_OP);
    try t.expect(e_paren_inner.u.unary.op == lp.LP_UOP_MINUS);

    // 2. Chained `::` is left-associative, `+` is looser than `::`, and `:param` stays untouched.
    const r_chain = try admit.parseOne(a, parse, "SELECT a::INT::VARCHAR AS v", .{});
    const e_chain: *const lp.LpNode = r_chain.u.select.result_columns.items[0].*.u.result_column.expr orelse return error.TestUnexpectedResult;
    try t.expect(e_chain.kind == lp.LP_EXPR_CAST);
    try t.expectEqualStrings("VARCHAR", std.mem.span(e_chain.u.cast.type_name));
    const e_chain_in: *const lp.LpNode = e_chain.u.cast.expr orelse return error.TestUnexpectedResult;
    try t.expect(e_chain_in.kind == lp.LP_EXPR_CAST);
    try t.expectEqualStrings("INT", std.mem.span(e_chain_in.u.cast.type_name));

    const r_add = try admit.parseOne(a, parse, "SELECT 1 + a::INT AS s", .{});
    const e_add: *const lp.LpNode = r_add.u.select.result_columns.items[0].*.u.result_column.expr orelse return error.TestUnexpectedResult;
    try t.expect(e_add.kind == lp.LP_EXPR_BINARY_OP);
    try t.expect(e_add.u.binary.op == lp.LP_OP_ADD);
    try t.expect(e_add.u.binary.right.*.kind == lp.LP_EXPR_CAST);

    const r_param = try admit.parseOne(a, parse, "SELECT :param, :param::INT AS p", .{});
    const p0: *const lp.LpNode = r_param.u.select.result_columns.items[0].*.u.result_column.expr orelse return error.TestUnexpectedResult;
    try t.expect(p0.kind == lp.LP_EXPR_VARIABLE);
    try t.expectEqualStrings(":param", std.mem.span(p0.u.variable.name));
    const p1: *const lp.LpNode = r_param.u.select.result_columns.items[1].*.u.result_column.expr orelse return error.TestUnexpectedResult;
    try t.expect(p1.kind == lp.LP_EXPR_CAST);
    try t.expect(p1.u.cast.expr.*.kind == lp.LP_EXPR_VARIABLE);
    try t.expectEqualStrings(":param", std.mem.span(p1.u.cast.expr.*.u.variable.name));
    try t.expectEqualStrings("INT", std.mem.span(p1.u.cast.type_name));

    // 3. `INTERVAL '1 day' d` still parses `d` as alias (not an interval unit).
    const r_iv = try admit.parseOne(a, parse, "SELECT INTERVAL '1 day' d FROM t", .{});
    const rc_iv: *const lp.LpNode = r_iv.u.select.result_columns.items[0] orelse return error.TestUnexpectedResult;
    try t.expect(rc_iv.u.result_column.expr.*.kind == lp.LP_EXPR_INTERVAL);
    try t.expectEqualStrings("d", std.mem.span(rc_iv.u.result_column.alias));

    // 4. Binding checks: aliases, DOUBLE PRECISION (with comment), precision as name, DECIMAL, CASE, DATE 'lbl'.
    const CastTbl = struct {
        const schema: c.Schema = &.{
            .{ .name = "a", .meaning = c.Meaning.int64 },
            .{ .name = "n", .meaning = c.Meaning.int64 },
            .{ .name = "d", .meaning = .date },
            .{ .name = "precision", .meaning = c.Meaning.int64 },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
            return .{ .name = "t", .schema = schema, .versions = &.{"1"}, .replayable = true };
        }
    };

    const Check = struct {
        sql: []const u8,
        name: []const u8,
        meaning: ?c.Meaning = null,
    };
    for ([_]Check{
        .{ .sql = "SELECT (-1)::VARCHAR AS x FROM t", .name = "x", .meaning = .text },
        .{ .sql = "SELECT a::INT b FROM t", .name = "b", .meaning = c.Meaning.int64 },
        .{ .sql = "SELECT a::DOUBLE PRECISION b FROM t", .name = "b", .meaning = c.Meaning.float64 },
        .{ .sql = "SELECT a::DOUBLE /* c */ PRECISION b FROM t", .name = "b", .meaning = c.Meaning.float64 },
        .{ .sql = "SELECT a::INT precision FROM t", .name = "precision", .meaning = c.Meaning.int64 },
        .{ .sql = "SELECT precision FROM t", .name = "precision", .meaning = c.Meaning.int64 },
        .{ .sql = "SELECT 1 AS precision FROM t", .name = "precision" },
        .{ .sql = "SELECT a::DECIMAL(10, 2) AS dec FROM t", .name = "dec", .meaning = .{ .decimal = .{ .precision = 10, .scale = 2 } } },
        .{ .sql = "SELECT a::VARCHAR(10) AS v10 FROM t", .name = "v10", .meaning = .text },
        .{ .sql = "SELECT a::INT::VARCHAR AS v FROM t", .name = "v", .meaning = .text },
        .{ .sql = "SELECT d::DATE 'lbl' FROM t", .name = "lbl", .meaning = .date },
        .{ .sql = "SELECT 1 + a::INT AS s FROM t", .name = "s", .meaning = c.Meaning.int64 },
        .{ .sql = "SELECT CASE WHEN n = 1 THEN 1 ELSE 2 END::BIGINT AS c FROM t", .name = "c", .meaning = c.Meaning.int64 },
    }) |chk| {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        const b = try bind.bind(a, &p, .{ .describe = CastTbl.desc }, chk.sql, .{});
        const out_schema = b.relations[b.root.index()].schema;
        try t.expectEqual(@as(usize, 1), out_schema.len);
        try t.expectEqualStrings(chk.name, out_schema[0].name);
        if (chk.meaning) |m| try t.expect(out_schema[0].meaning.eql(m));
    }

    // 5. Refusals: `-1::VARCHAR`, unsupported cast targets, `INTERVAL '5' FORTNIGHT`, and `INTERVAL '1 day' d`.
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "SELECT -1::VARCHAR AS x FROM t", .err = error.TypeMismatch },
        .{ .sql = "SELECT a::DATE 'lbl' FROM t", .err = error.TypeMismatch },
        .{ .sql = "SELECT a::TIMESTAMPTZ AS x FROM t", .err = error.UnknownFunction },
        .{ .sql = "SELECT a::TINYINT2 AS x FROM t", .err = error.UnknownFunction },
        .{ .sql = "SELECT n FROM t WHERE d < DATE '2020-01-01' + INTERVAL '5' FORTNIGHT", .err = error.BadInterval },
        .{ .sql = "SELECT INTERVAL '1 day' d FROM t", .err = error.IntervalNotSupported },
    }) |case| {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        try t.expectError(case.err, bind.bind(a, &p, .{ .describe = CastTbl.desc }, case.sql, .{}));
    }
}

test "plan: GROUP BY ALL parses, unparses, binds, and refuses star and constant-with-aggregate" {
    const admit = @import("meaning/admit.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    // 1. AST + unparse.
    const parsed = try admit.parseOne(a, parse, "SELECT g, count(*) AS c FROM t GROUP BY ALL ORDER BY g", .{});
    try t.expect(parsed.u.select.group_by_all == 1);
    try t.expectEqual(@as(c_int, 0), parsed.u.select.group_by.count);
    try t.expectEqualStrings(
        "SELECT g, count(*) AS c FROM t GROUP BY ALL ORDER BY g",
        std.mem.span(lp.lp_ast_to_sql(parsed, parse)),
    );

    const G = struct {
        const schema: c.Schema = &.{
            .{ .name = "g", .meaning = .text },
            .{ .name = "id", .meaning = c.Meaning.int64 },
            .{ .name = "n", .meaning = c.Meaning.int64 },
            .{ .name = "__zpq_group_all", .meaning = .text },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
            return .{ .name = "t", .schema = schema, .versions = &.{"1"}, .replayable = true };
        }
    };

    // 2. Bind cases: keys+agg, expr key, agg-only, constant+key, marker column, CASE key, post-agg division.
    for ([_][]const u8{
        "SELECT g, count(*) AS c FROM t GROUP BY ALL ORDER BY g",
        "SELECT g, n - 1 AS m, sum(id) AS tot FROM t GROUP BY ALL ORDER BY g, m",
        "SELECT count(*) AS c, sum(n) AS s FROM t GROUP BY ALL",
        "SELECT 1 AS one, g, sum(n) AS tot FROM t GROUP BY ALL ORDER BY g",
        "SELECT __zpq_group_all, count(*) AS n FROM t GROUP BY ALL",
        "SELECT CASE WHEN n = 1 THEN 'a' ELSE 'a' END AS a, count(*) AS c FROM t GROUP BY ALL",
        "SELECT g, sum(n) / count(*) AS r FROM t GROUP BY ALL ORDER BY g",
    }) |sql| {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        const b = try bind.bind(a, &p, .{ .describe = G.desc }, sql, .{});
        var saw_group = false;
        for (b.relations) |rel| {
            if (rel.does == .group) saw_group = true;
        }
        try t.expect(saw_group);
    }

    // 3. Constant-only GROUP BY ALL creates NO group relation (keeps every input row).
    {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        const b = try bind.bind(a, &p, .{ .describe = G.desc }, "SELECT 1 AS one FROM t GROUP BY ALL", .{});
        for (b.relations) |rel| try t.expect(rel.does != .group);
    }

    // 4. Refusals: SELECT * and constant beside aggregate.
    for ([_]struct { sql: []const u8, err: anyerror }{
        .{ .sql = "SELECT * FROM t GROUP BY ALL", .err = error.ColumnMustBeGrouped },
        .{ .sql = "SELECT 1 AS one, count(*) AS n FROM t GROUP BY ALL", .err = error.MixedSelectNotSupported },
    }) |case| {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        try t.expectError(case.err, bind.bind(a, &p, .{ .describe = G.desc }, case.sql, .{}));
    }
}

test "plan: derived-table and CTE column aliases parse, unparse, and rename columns" {
    const admit = @import("meaning/admit.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    // 1. AST + unparse for derived-table column aliases.
    const r1 = try admit.parseOne(a, parse, "SELECT a, b FROM (SELECT g, sum(id) FROM cf GROUP BY g) t(a, b) ORDER BY a", .{});
    const sub1: *const lp.LpNode = r1.u.select.from orelse return error.TestUnexpectedResult;
    try t.expect(sub1.kind == lp.LP_FROM_SUBQUERY);
    try t.expectEqualStrings("t", std.mem.span(sub1.u.from_subquery.alias));
    try t.expectEqual(@as(c_int, 2), sub1.u.from_subquery.columns.count);
    try t.expectEqualStrings(
        "SELECT a, b FROM (SELECT g, sum(id) FROM cf GROUP BY g) AS t(a, b) ORDER BY a",
        std.mem.span(lp.lp_ast_to_sql(r1, parse)),
    );

    const C = struct {
        const schema: c.Schema = &.{
            .{ .name = "g", .meaning = .text },
            .{ .name = "id", .meaning = c.Meaning.int64 },
        };
        const ord_schema: c.Schema = &.{
            .{ .name = "o_custkey", .meaning = c.Meaning.int64 },
            .{ .name = "o_comment", .meaning = .text },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "ord")) return .{ .name = "ord", .schema = ord_schema, .versions = &.{"1"}, .replayable = true };
            return .{ .name = "cf", .schema = schema, .versions = &.{"1"}, .replayable = true };
        }
    };

    const Case = struct { sql: []const u8, cols: []const []const u8 };
    for ([_]Case{
        .{ .sql = "SELECT a, b FROM (SELECT g, sum(id) FROM cf GROUP BY g) t(a, b) ORDER BY a", .cols = &.{ "a", "b" } },
        .{ .sql = "SELECT x FROM (SELECT g FROM cf WHERE id <= 3) AS t (x) ORDER BY x", .cols = &.{"x"} },
        .{ .sql = "SELECT c_count, count(*) AS custdist FROM (SELECT o_custkey, count(*) FROM ord WHERE o_comment NOT LIKE '%special%requests%' GROUP BY o_custkey) AS c_orders (c_custkey, c_count) GROUP BY c_count", .cols = &.{ "c_count", "custdist" } },
        .{ .sql = "WITH c(k, tot) AS (SELECT g, sum(id) FROM cf GROUP BY g) SELECT * FROM c", .cols = &.{ "k", "tot" } },
        .{ .sql = "WITH c(k) AS (SELECT g, count(*) AS n FROM cf GROUP BY g) SELECT * FROM c", .cols = &.{ "k", "n" } },
        .{ .sql = "WITH c(k, n, unused) AS (SELECT g, count(*) FROM cf GROUP BY g) SELECT * FROM c", .cols = &.{ "k", "n" } },
        .{ .sql = "WITH c(\"Key One\", \"n\") AS (SELECT g, count(*) FROM cf GROUP BY g) SELECT \"Key One\", n FROM c ORDER BY 1", .cols = &.{ "Key One", "n" } },
    }) |case| {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        const b = try bind.bind(a, &p, .{ .describe = C.desc }, case.sql, .{});
        const out_schema = b.relations[b.root.index()].schema;
        try t.expectEqual(case.cols.len, out_schema.len);
        for (case.cols, out_schema) |want, got| try t.expectEqualStrings(want, got.name);
    }

    // 2b. Former refusal case now answers with the renamed column.
    {
        var diag: Diag = .{};
        var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
        const b = try bind.bind(a, &p, .{ .describe = describe }, "WITH x(z) AS (SELECT a FROM t) SELECT z FROM x", .{});
        const out_schema = b.relations[b.root.index()].schema;
        try t.expectEqual(@as(usize, 1), out_schema.len);
        try t.expectEqualStrings("z", out_schema[0].name);
        try t.expect(out_schema[0].meaning.eql(c.Meaning.int64));
    }

    // 3. Column alias list without a table alias is a syntax error.
    try t.expectError(error.SqlParseError, admit.parseOne(a, parse, "SELECT a FROM (SELECT g FROM cf) (a)", .{}));
}

test "plan: a comparison of two columns of one table comes before the joins, and one that can fail comes after them" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_]struct { []const u8, bool }{
        .{ "l_partkey < l_suppkey", true },
        .{ "l_partkey < l_suppkey AND l_suppkey <> l_orderkey", true },
        .{ "l_partkey < 10 // l_suppkey", false },
        .{ "l_partkey < o_custkey", false },
    }) |case| {
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        const sql = try std.fmt.allocPrint(arena.allocator(), "SELECT l_orderkey FROM lineitem, orders " ++
            "WHERE l_orderkey = o_orderkey AND {s}", .{case[0]});
        const plan = try explained(arena.allocator(), parse, sql, .{});
        errdefer std.debug.print("{s}\n{s}", .{ sql, plan });
        const join = std.mem.indexOf(u8, plan, "] inner join").?;
        const where = std.mem.indexOf(u8, plan, "] where") orelse plan.len;
        try t.expectEqual(case[1], where < join);
    }
}

test "plan: a condition in every branch of an OR stands before it, as a key or for the read" {
    // The key of a join, as in query 19 of TPC-H. What the branches say of each table is asked there, and all of it above.
    try expect("SELECT a, name FROM far, dim WHERE (a = k AND b = 'x' AND rate > 1.0) OR (b = 'y' AND a = k AND rate > 2.0)", .{},
        \\0: far (a, b)
        \\1: dim (k, name, rate)
        \\2: 0 -> where b = 'x' OR b = 'y'
        \\3: 1 -> where rate > 1.0 OR rate > 2.0
        \\4: 2, 3 -> inner join on a = k
        \\5: 4 -> where b = 'x' AND rate > 1.0 OR b = 'y' AND rate > 2.0
        \\6: 5 -> select a, name
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] dim (k, name, rate), any of 2 branches; the filter asks no more than this
        \\    [1] where rate > 1.0 OR rate > 2.0
        \\    =>    [2] table of k with name, rate
        \\  phase 1
        \\    from [3] far (a, b), b one of 2 values, a only as found in [2], any of 2 branches; the filter asks no more than this; may ask for the keys of [5] itself
        \\    [4] where b = 'x' OR b = 'y'
        \\    [5] inner join with [2] on a
        \\    [6] where b = 'x' AND rate > 1.0 OR b = 'y' AND rate > 2.0
        \\    [7] select a, name
        \\    =>    [8] in input order
        \\
    );
    // Two branches that say the same of a table ask it once.
    try expect("SELECT a, name FROM far JOIN dim ON a = k WHERE (b = 'x' AND rate = 1.0) OR (b = 'x' AND rate = 2.0) OR (b = 'y' AND rate = 2.0)", .{},
        \\0: far (a, b)
        \\1: dim (k, name, rate)
        \\2: 0 -> where b = 'x' OR b = 'y'
        \\3: 1 -> where rate = 1.0 OR rate = 2.0
        \\4: 2, 3 -> inner join on a = k
        \\5: 4 -> where b = 'x' AND rate = 1.0 OR b = 'x' AND rate = 2.0 OR b = 'y' AND rate = 2.0
        \\6: 5 -> select a, name
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] dim (k, name, rate), rate one of 2 values; the filter asks no more than this
        \\    [1] where rate = 1.0 OR rate = 2.0
        \\    =>    [2] table of k with name, rate
        \\  phase 1
        \\    from [3] far (a, b), b one of 2 values, a only as found in [2], any of 3 branches; the filter asks no more than this; may ask for the keys of [5] itself
        \\    [4] where b = 'x' OR b = 'y'
        \\    [5] inner join with [2] on a
        \\    [6] where b = 'x' AND rate = 1.0 OR b = 'x' AND rate = 2.0 OR b = 'y' AND rate = 2.0
        \\    [7] select a, name
        \\    =>    [8] in input order
        \\
    );
    // Without a join it cuts what is read. Alternatives inside a branch are looked through as well.
    try expect("SELECT a FROM t WHERE (a = 1 AND b = 'x') OR ((a = 1 AND b = 'y') OR (a = 1 AND d > 2.0))", .{},
        \\0: t (a, b, d)
        \\1: 0 -> where a = 1 AND (b = 'x' OR b = 'y' OR d > 2.0) select a
        \\2: 1 -> select a
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, b, d), a = 1, any of 3 branches; the filter asks no more than this
        \\    [1] where a = 1 AND (b = 'x' OR b = 'y' OR d > 2.0) select a
        \\    [2] select a
        \\    =>    [3] in input order
        \\
    );
    // One branch asks for nothing else: the read is cut, and the others are still looked at.
    try expect("SELECT a FROM t WHERE (a = 1 AND b = 'x') OR a = 1", .{},
        \\0: t (a, b)
        \\1: 0 -> where a = 1 AND (a = 1 AND b = 'x' OR a = 1) select a
        \\2: 1 -> select a
        \\attempt 0: 1 worker, no memory limit
        \\  phase 0
        \\    from [0] t (a, b), a = 1, any of 2 branches; the filter asks no more than this
        \\    [1] where a = 1 AND (a = 1 AND b = 'x' OR a = 1) select a
        \\    [2] select a
        \\    =>    [3] in input order
        \\
    );
    // Once they are apart, each table is asked for its own part before the join.
    try expectJoins(
        "SELECT a, name FROM far JOIN dim ON a = k AND ((a = 4 AND rate > 1.0) OR (a = 4 AND name = 'n'))",
        "inner join on a = k\n",
    );
    // What can fail stays where only matches are asked, and so does a condition that one of the branches doesn't have.
    inline for (.{
        "a * 2 = 4 AND rate > 1.0 OR a * 2 = 4 AND name = 'n'",
        "b = 'x' AND rate > 1.0 OR b = 'x' AND rate < 0.5 OR rate = 7.0",
    }) |either| try expectJoins(
        "SELECT a, name FROM far JOIN dim ON a = k AND (" ++ either ++ ")",
        "inner join on a = k and " ++ either ++ "\n",
    );
}

test "plan: flag quoted and dotted column names match SQL and never misread a twin column" {
    const Query = @import("query.zig").Query;
    const jsonl = @import("output/jsonl.zig");
    const parquet_out = @import("output/parquet.zig");
    const io = std.Io.Threaded.global_single_threaded.io();
    const a = t.allocator;

    const Helpers = struct {
        fn runFlags(alloc: std.mem.Allocator, fq: @import("meaning/flags.zig").FlagQuery, diag: ?*Diag) ![]u8 {
            var q: Query = undefined;
            try q.initSource(alloc, .{ .flags = fq }, null, .{ .workers = 1 }, null, diag);
            defer q.deinit();
            var aw: std.Io.Writer.Allocating = .init(alloc);
            errdefer aw.deinit();
            var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
            _ = try q.run(alloc, sink.sink());
            return aw.toOwnedSlice();
        }
        fn writeFile(alloc: std.mem.Allocator, io_: std.Io, dir: std.Io.Dir, name: []const u8, fields: c.Schema, tile: c.Tile) ![:0]u8 {
            const ps = try parquet_out.ParquetSink.init(alloc, fields, null);
            defer ps.deinit();
            const s = ps.sink();
            try s.write(s.ctx, .{ .tile = tile });
            try s.commit(s.ctx);
            try dir.writeFile(io_, .{ .sub_path = name, .data = ps.committed });
            return dir.realPathFileAlloc(io_, name, alloc);
        }
    };

    // 1. `a.b` in dotted_twin.parquet is the top-level column. nested_tests.zig has the field `"a"."b"` beside it.
    {
        const twin = "ci/fixtures/parquet/dotted_twin.parquet";
        const ok = try Helpers.runFlags(a, .{ .inputs = &.{twin}, .columns = "a.b" }, null);
        defer a.free(ok);
        try t.expectEqualStrings("{\"a.b\":1}\n{\"a.b\":null}\n{\"a.b\":3}\n", ok);

        const ok_sel = try Helpers.runFlags(a, .{ .inputs = &.{twin}, .select = "\"a.b\"" }, null);
        defer a.free(ok_sel);
        try t.expectEqualStrings("{\"a.b\":1}\n{\"a.b\":null}\n{\"a.b\":3}\n", ok_sel);

        var diag: Diag = .{};
        try t.expectError(error.UnknownColumn, Helpers.runFlags(a, .{ .inputs = &.{twin}, .columns = "\"a\".\"c\"" }, &diag));
        try t.expectEqualStrings("\"a\".\"c\"", diag.column.get());
    }

    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();

    // An operator in a filter's name is part of the name if a column is called so. Else the filter is about an
    // expression, and says that, unless the name is in quotes.
    {
        const p = try Helpers.writeFile(a, io, tmp.dir, "operators.parquet", &.{
            .{ .name = "v", .meaning = c.Meaning.int64 },
            .{ .name = "v % 3", .meaning = c.Meaning.int64 },
            .{ .name = "unit price", .meaning = c.Meaning.int64 },
        }, .{ .len = 2, .columns = &.{
            .{ .data = .{ .int = &.{ 1, 2 } } },
            .{ .data = .{ .int = &.{ 3, 4 } } },
            .{ .data = .{ .int = &.{ 5, 6 } } },
        } });
        defer a.free(p);
        for ([_][]const u8{ "v % 3 = 4", "\"v % 3\" = 4", "unit price > 5", "V % 3 IN (4, 5) AND \"unit price\" IS NOT NULL" }) |filter| {
            const got = try Helpers.runFlags(a, .{ .inputs = &.{p}, .columns = "v", .filter = filter }, null);
            defer a.free(got);
            try t.expectEqualStrings("{\"v\":2}\n", got);
        }
        for ([_]struct { []const u8, anyerror, []const u8 }{
            .{ "v % 20 = 10", error.ModuloNotSupported, "v % 20" },
            .{ "v = 1 OR NOT (v%2 BETWEEN 0 AND 1)", error.ModuloNotSupported, "v%2" },
            .{ "v // 10 = 2", error.ExpressionInPredicate, "v // 10" },
            .{ "\"v\" + \"v\" IS NULL", error.ExpressionInPredicate, "\"v\" + \"v\"" },
            .{ "\"v % 20\" = 10", error.UnknownColumn, "v % 20" },
            .{ "w = 10", error.UnknownColumn, "w" },
        }) |case| {
            var diag: Diag = .{};
            try t.expectError(case[1], Helpers.runFlags(a, .{ .inputs = &.{p}, .columns = "v", .filter = case[0] }, &diag));
            try t.expectEqualStrings(case[2], diag.column.get());
        }
    }

    // 2. Literal-quoted top-level names beside plain and dotted names (`odd_names` shape).
    {
        const fields: c.Schema = &.{
            .{ .name = "\"x\"", .meaning = c.Meaning.int64 },
            .{ .name = "\"a\".\"b\"", .meaning = c.Meaning.int64 },
            .{ .name = "x", .meaning = c.Meaning.int64 },
            .{ .name = "a.b", .meaning = c.Meaning.int64 },
        };
        const p = try Helpers.writeFile(a, io, tmp.dir, "odd_names.parquet", fields, .{
            .len = 2,
            .columns = &.{
                .{ .data = .{ .int = &.{ 1, 2 } } },
                .{ .data = .{ .int = &.{ 3, 4 } } },
                .{ .data = .{ .int = &.{ 5, 6 } } },
                .{ .data = .{ .int = &.{ 99, 100 } } },
            },
        });
        defer a.free(p);

        const qx = try Helpers.runFlags(a, .{ .inputs = &.{p}, .columns = "\"x\"" }, null);
        defer a.free(qx);
        try t.expectEqualStrings("{\"\\\"x\\\"\":1}\n{\"\\\"x\\\"\":2}\n", qx);

        const qab = try Helpers.runFlags(a, .{ .inputs = &.{p}, .columns = "\"a\".\"b\"" }, null);
        defer a.free(qab);
        try t.expectEqualStrings("{\"\\\"a\\\".\\\"b\\\"\":3}\n{\"\\\"a\\\".\\\"b\\\"\":4}\n", qab);

        const px = try Helpers.runFlags(a, .{ .inputs = &.{p}, .columns = "x" }, null);
        defer a.free(px);
        try t.expectEqualStrings("{\"x\":5}\n{\"x\":6}\n", px);
    }

    // 3. Flat file with only `a.b`: `"a"."b"` refuses as UnknownColumn, while `"a.b"` reads `a.b`.
    {
        const fields: c.Schema = &.{.{ .name = "a.b", .meaning = c.Meaning.int64 }};
        const p = try Helpers.writeFile(a, io, tmp.dir, "flat_dot.parquet", fields, .{
            .len = 2,
            .columns = &.{.{ .data = .{ .int = &.{ 7, 8 } } }},
        });
        defer a.free(p);

        try t.expectError(error.UnknownColumn, Helpers.runFlags(a, .{ .inputs = &.{p}, .columns = "\"a\".\"b\"" }, null));
        try t.expectError(error.UnknownColumn, Helpers.runFlags(a, .{ .inputs = &.{p}, .select = "\"a\".\"b\"" }, null));

        const c_ok = try Helpers.runFlags(a, .{ .inputs = &.{p}, .columns = "\"a.b\"" }, null);
        defer a.free(c_ok);
        try t.expectEqualStrings("{\"a.b\":7}\n{\"a.b\":8}\n", c_ok);

        const s_ok = try Helpers.runFlags(a, .{ .inputs = &.{p}, .select = "\"a.b\"" }, null);
        defer a.free(s_ok);
        try t.expectEqualStrings("{\"a.b\":7}\n{\"a.b\":8}\n", s_ok);
    }
}

test "plan: WHERE conditions push below joins regardless of order while keeping failing conditions and CTEs intact" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    // 1. All 6 permutations of 3 infallible conditions give byte-for-byte identical plans.
    {
        const perms = [_][3][]const u8{
            .{ "d < 3.0", "rate > 1.0", "(b = 'x' OR name = 'y')" },
            .{ "d < 3.0", "(b = 'x' OR name = 'y')", "rate > 1.0" },
            .{ "rate > 1.0", "d < 3.0", "(b = 'x' OR name = 'y')" },
            .{ "rate > 1.0", "(b = 'x' OR name = 'y')", "d < 3.0" },
            .{ "(b = 'x' OR name = 'y')", "d < 3.0", "rate > 1.0" },
            .{ "(b = 'x' OR name = 'y')", "rate > 1.0", "d < 3.0" },
        };
        var first: ?[]const u8 = null;
        for (perms) |p| {
            const sql = try std.fmt.allocPrint(aa, "SELECT a, name FROM far, dim WHERE a = k AND {s} AND {s} AND {s}", .{ p[0], p[1], p[2] });
            const got = try explained(aa, parse, sql, .{});
            const phys_idx = std.mem.indexOf(u8, got, "attempt 0:") orelse return error.TestUnexpectedResult;
            const phys = got[phys_idx..];
            if (first) |want| {
                try t.expectEqualStrings(want, phys);
            } else {
                first = phys;
                try t.expect(std.mem.indexOf(u8, got, "from [0] dim (k, name, rate), rate > 1") != null);
                try t.expect(std.mem.indexOf(u8, got, "from [3] far (a, b, d), d < 3") != null);
                try t.expect(std.mem.indexOf(u8, got, "-> where b = 'x' OR name = 'y'") != null);
            }
        }
    }

    // 2. All 6 permutations including one condition that can fail:
    // (a) `d < 3.0`, `rate > 1.0`, `a * 2 > 10` give byte-for-byte identical physical plans;
    // (b) `d < 3.0`, `(b = 'x' OR name = 'y')`, `a * 2 > 10` push `d < 3` onto `far` in every order
    // while keeping both above-join conditions merged in one `where` step.
    {
        const perms_a = [_][3][]const u8{
            .{ "d < 3.0", "rate > 1.0", "a * 2 > 10" },
            .{ "d < 3.0", "a * 2 > 10", "rate > 1.0" },
            .{ "rate > 1.0", "d < 3.0", "a * 2 > 10" },
            .{ "rate > 1.0", "a * 2 > 10", "d < 3.0" },
            .{ "a * 2 > 10", "d < 3.0", "rate > 1.0" },
            .{ "a * 2 > 10", "rate > 1.0", "d < 3.0" },
        };
        var first_a: ?[]const u8 = null;
        for (perms_a) |p| {
            const sql = try std.fmt.allocPrint(aa, "SELECT a, name FROM far, dim WHERE a = k AND {s} AND {s} AND {s}", .{ p[0], p[1], p[2] });
            const got = try explained(aa, parse, sql, .{});
            const phys_idx = std.mem.indexOf(u8, got, "attempt 0:") orelse return error.TestUnexpectedResult;
            const phys = got[phys_idx..];
            if (first_a) |want| {
                try t.expectEqualStrings(want, phys);
            } else {
                first_a = phys;
                try t.expect(std.mem.indexOf(u8, phys, "dim (k, name, rate), rate > 1") != null);
                try t.expect(std.mem.indexOf(u8, phys, "far (a, d), d < 3") != null);
                const join_pos = std.mem.indexOf(u8, got, "-> inner join") orelse return error.TestUnexpectedResult;
                const fail_pos = std.mem.indexOf(u8, got, "-> where a * 2 > 10") orelse return error.TestUnexpectedResult;
                try t.expect(join_pos < fail_pos);
            }
        }

        const perms_b = [_][3][]const u8{
            .{ "d < 3.0", "(b = 'x' OR name = 'y')", "a * 2 > 10" },
            .{ "d < 3.0", "a * 2 > 10", "(b = 'x' OR name = 'y')" },
            .{ "(b = 'x' OR name = 'y')", "d < 3.0", "a * 2 > 10" },
            .{ "(b = 'x' OR name = 'y')", "a * 2 > 10", "d < 3.0" },
            .{ "a * 2 > 10", "d < 3.0", "(b = 'x' OR name = 'y')" },
            .{ "a * 2 > 10", "(b = 'x' OR name = 'y')", "d < 3.0" },
        };
        for (perms_b) |p| {
            const sql = try std.fmt.allocPrint(aa, "SELECT a, name FROM far, dim WHERE a = k AND {s} AND {s} AND {s}", .{ p[0], p[1], p[2] });
            const got = try explained(aa, parse, sql, .{});
            const phys_idx = std.mem.indexOf(u8, got, "attempt 0:") orelse return error.TestUnexpectedResult;
            const phys = got[phys_idx..];
            try t.expect(std.mem.indexOf(u8, phys, "far (a, b, d), d < 3") != null);
            const join_pos = std.mem.indexOf(u8, got, "-> inner join") orelse return error.TestUnexpectedResult;
            const after_join = got[join_pos..phys_idx];
            const where_idx = std.mem.indexOf(u8, after_join, "-> where ") orelse return error.TestUnexpectedResult;
            const rest = after_join[where_idx..];
            const nl = std.mem.indexOfScalar(u8, rest, '\n') orelse rest.len;
            const where_line = rest[0..nl];
            try t.expect(std.mem.indexOf(u8, where_line, "b = 'x' OR name = 'y'") != null);
            try t.expect(std.mem.indexOf(u8, where_line, "a * 2 > 10") != null);
            try t.expect(std.mem.indexOf(u8, rest[nl..], "-> where ") == null);
        }
    }

    // 3. LEFT JOIN: right-side WHERE stays above the join regardless of order; left-side pushes down.
    {
        const p1 = try explained(aa, parse, "SELECT a, name FROM far LEFT JOIN dim ON far.a = dim.k WHERE rate > 1.0 AND b = 'x'", .{});
        const p2 = try explained(aa, parse, "SELECT a, name FROM far LEFT JOIN dim ON far.a = dim.k WHERE b = 'x' AND rate > 1.0", .{});
        try t.expectEqualStrings(p1, p2);
        try t.expect(std.mem.indexOf(u8, p1, "-> where b = 'x'") != null);
        const join_pos = std.mem.indexOf(u8, p1, "-> left join") orelse return error.TestUnexpectedResult;
        const rate_pos = std.mem.indexOf(u8, p1, "-> where rate > 1.0") orelse return error.TestUnexpectedResult;
        try t.expect(join_pos < rate_pos);
    }

    // 4. Shared CTE: outer WHERE stops above the shared CTE relation instead of pushing into it.
    {
        const sql =
            \\WITH s AS (SELECT a, b FROM t)
            \\SELECT x.a, y.a AS y FROM s x JOIN s y ON x.a = y.a
            \\WHERE (x.b = 'p' OR y.b = 'q') AND x.a > 5
        ;
        const got = try explained(aa, parse, sql, .{});
        const cte_pos = std.mem.indexOf(u8, got, "1: 0 -> select a, b") orelse return error.TestUnexpectedResult;
        const push_pos = std.mem.indexOf(u8, got, "2: 1 -> where a > 5") orelse return error.TestUnexpectedResult;
        try t.expect(cte_pos < push_pos);
        try t.expect(std.mem.indexOf(u8, got, "-> inner join on a = a") != null);
        try t.expect(std.mem.indexOf(u8, got, "2, 1 -> inner join") != null);
    }

    // 5. TPC-H Q7 6-table join shape: date filter written after cross-table OR still pushes directly onto `orders`.
    {
        const sql =
            \\SELECT n1.n_name AS n1_name, n2.n_name AS n2_name
            \\FROM supplier, lineitem, orders, customer, nation n1, nation n2
            \\WHERE s_suppkey = l_suppkey
            \\  AND o_orderkey = l_orderkey
            \\  AND c_custkey = o_custkey
            \\  AND s_nationkey = n1.n_nationkey
            \\  AND c_nationkey = n2.n_nationkey
            \\  AND ((n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY')
            \\       OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE'))
            \\  AND o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
        ;
        const got = try explained(aa, parse, sql, .{});
        const phys_idx = std.mem.indexOf(u8, got, "attempt 0:") orelse return error.TestUnexpectedResult;
        const phys = got[phys_idx..];
        const orders_line = std.mem.indexOf(u8, phys, "orders (") orelse return error.TestUnexpectedResult;
        const rest = phys[orders_line..];
        const nl = std.mem.indexOfScalar(u8, rest, '\n') orelse return error.TestUnexpectedResult;
        const cut_line = rest[0..nl];
        try t.expect(std.mem.indexOf(u8, cut_line, "o_orderdate >=") != null);
        try t.expect(std.mem.indexOf(u8, cut_line, "o_orderdate <=") != null);
    }
}

test "plan: uncorrelated scalar subqueries bind typed slots, show in explain, and refuse correlated" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    // 1. Typed nullable slot, scalar phase before consumer, scalar_cmp cut keeping filter, and explain without execution.
    {
        var programs: Programs = .{ .arena = aa, .parse = parse };
        const bound = try bind.bind(aa, &programs, .{ .describe = describe }, "SELECT a FROM t WHERE a > (SELECT max(k) FROM dim)", .{});
        try t.expectEqual(@as(usize, 1), bound.scalars.len);
        try t.expect(bound.scalars[0].field.nullable);
        try t.expect(bound.scalars[0].field.meaning.eql(c.Meaning.int64));
        const plan = try choose.choose(aa, &bound, &programs, .{});
        const att = plan.attempts[0];
        try t.expect(att.phases.len >= 3);
        const sc_step = att.phases[1].into;
        try t.expectEqual(c.ScalarId.of(0), att.steps[sc_step.index()].op.scalar);
        const read_step = att.steps[att.phases[att.phases.len - 1].arms[0].read.index()];
        try t.expect(read_step.op.read.cuts.len == 1);
        try t.expect(read_step.op.read.cuts[0] == .scalar_cmp);
        try t.expectEqual(sc_step, read_step.op.read.cuts[0].scalar_cmp.producer);
        try t.expect(std.mem.indexOfScalar(c.StepId, read_step.inputs, sc_step) != null);
        // Exact filter step remains on the arm.
        const filter_step = att.steps[att.phases[att.phases.len - 1].arms[0].steps[0].index()];
        try t.expect(filter_step.op == .rows and filter_step.op.rows.filter != null);
        try t.expect(std.mem.indexOfScalar(c.StepId, filter_step.inputs, sc_step) != null);

        const text = try explained(aa, parse, "SELECT a FROM t WHERE a > (SELECT max(k) FROM dim)", .{});
        try t.expect(std.mem.indexOf(u8, text, "scalar 0:") != null);
        try t.expect(std.mem.indexOf(u8, text, "scalar #0") != null);
        try t.expect(std.mem.indexOf(u8, text, "a > scalar from [") != null);
    }

    // 2. LIMIT 0 still schedules the independent scalar phase eagerly before the 0-arm limit phase.
    {
        var programs: Programs = .{ .arena = aa, .parse = parse };
        const written = try bind.bind(aa, &programs, .{ .describe = describe }, "SELECT a, (SELECT max(k) FROM dim) AS m FROM t LIMIT 0", .{});
        const bound = try joins.ordered(aa, &programs, written);
        const plan = try choose.choose(aa, &bound, &programs, .{});
        const att = plan.attempts[0];
        try t.expectEqual(@as(usize, 1), bound.scalars.len);
        try t.expect(att.phases.len >= 2);
        try t.expect(att.steps[att.phases[att.phases.len - 2].into.index()].op == .scalar);
        try t.expectEqual(@as(usize, 0), att.phases[att.phases.len - 1].arms.len);
    }

    // 3. Shared CTE across outer comma join and scalar subquery (TPC-H Q15 shape) stays shared and remapped cleanly.
    {
        var programs: Programs = .{ .arena = aa, .parse = parse };
        const sql =
            \\WITH rev AS (
            \\  SELECT k AS supplier_no, sum(rate) AS total_revenue FROM small GROUP BY k
            \\)
            \\SELECT large.k, rev.total_revenue
            \\FROM large, rev
            \\WHERE large.k = rev.supplier_no
            \\  AND rev.total_revenue = (SELECT max(total_revenue) FROM rev)
        ;
        const bound = try bind.bind(aa, &programs, .{ .describe = describe }, sql, .{});
        const ordered = try joins.ordered(aa, &programs, bound);
        const plan = try choose.choose(aa, &ordered, &programs, .{});
        try t.expectEqual(@as(usize, 1), ordered.scalars.len);
        try t.expect(plan.attempts[0].phases.len >= 3);
    }

    // 4. Error cases: correlated (qualified & unqualified), genuine UnknownColumn, unaliased SELECT, multi-column subquery.
    {
        var diag: Diag = .{};
        var p1: Programs = .{ .arena = aa, .parse = parse, .diag = &diag };
        try t.expectError(error.SubqueryNotSupported, bind.bind(aa, &p1, .{ .describe = describe }, "SELECT a FROM t WHERE a > (SELECT max(k) FROM dim WHERE k < t.a)", .{}));
        try t.expect(std.mem.indexOf(u8, diag.detail.unsupported.get(), "correlated") != null);

        diag = .{};
        var p2: Programs = .{ .arena = aa, .parse = parse, .diag = &diag };
        try t.expectError(error.SubqueryNotSupported, bind.bind(aa, &p2, .{ .describe = describe }, "SELECT a FROM t WHERE a > (SELECT max(k) FROM dim WHERE k < a)", .{}));
        try t.expect(std.mem.indexOf(u8, diag.detail.unsupported.get(), "correlated") != null);

        // One whose rows are found by `=` is answered, and leaves no word of a refusal.
        diag = .{};
        var p6: Programs = .{ .arena = aa, .parse = parse, .diag = &diag };
        _ = try bind.bind(aa, &p6, .{ .describe = describe }, "SELECT a FROM t WHERE a > (SELECT max(k) FROM dim WHERE k = t.a)", .{});
        try t.expect(diag.detail == .none);

        diag = .{};
        var p3: Programs = .{ .arena = aa, .parse = parse, .diag = &diag };
        try t.expectError(error.UnknownColumn, bind.bind(aa, &p3, .{ .describe = describe }, "SELECT a FROM t WHERE a > (SELECT max(no_such_col) FROM dim)", .{}));
        try t.expectEqualStrings("no_such_col", diag.column.get());

        var p4: Programs = .{ .arena = aa, .parse = parse };
        try t.expectError(error.SelectAliasRequired, bind.bind(aa, &p4, .{ .describe = describe }, "SELECT (SELECT max(k) FROM dim) FROM t", .{}));

        diag = .{};
        var p5: Programs = .{ .arena = aa, .parse = parse, .diag = &diag };
        try t.expectError(error.SubqueryNotSupported, bind.bind(aa, &p5, .{ .describe = describe }, "SELECT a FROM t WHERE a > (SELECT k, name FROM dim LIMIT 1)", .{}));
        try t.expect(std.mem.endsWith(u8, diag.detail.refused.get(), "must have one column, and this one has 2"));
    }
}

test "plan: --columns preserves user order for ordered_columns sources and file order otherwise" {
    const flags = @import("meaning/flags.zig");
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(16 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const isOrdered = struct {
        fn yes(_: ?*anyopaque, _: c.Source) bool {
            return true;
        }
        fn no(_: ?*anyopaque, _: c.Source) bool {
            return false;
        }
    };
    const cases = [_]struct {
        ordered: ?*const fn (?*anyopaque, c.Source) bool,
        filter: ?[]const u8,
        want: [2][]const u8,
    }{
        .{ .ordered = null, .filter = null, .want = .{ "a", "b" } },
        .{ .ordered = null, .filter = "a > 0", .want = .{ "a", "b" } },
        .{ .ordered = isOrdered.no, .filter = null, .want = .{ "a", "b" } },
        .{ .ordered = isOrdered.no, .filter = "a > 0", .want = .{ "a", "b" } },
        .{ .ordered = isOrdered.yes, .filter = null, .want = .{ "b", "a" } },
        .{ .ordered = isOrdered.yes, .filter = "a > 0", .want = .{ "b", "a" } },
    };
    for (cases) |case| {
        var programs: Programs = .{ .arena = aa, .parse = parse, .rules = Programs.Rules.flags };
        const built = try flags.build(aa, parse, .{
            .inputs = &.{"t"},
            .columns = "b,a,b",
            .filter = case.filter,
        }, null);
        const bound = try bind.bindNode(aa, &programs, .{
            .describe = describe,
            .ordered_columns = case.ordered,
        }, built.node, built.column_set, false);
        const schema = bound.relations[bound.root.index()].schema;
        try t.expectEqual(@as(usize, 2), schema.len);
        try t.expectEqualStrings(case.want[0], schema[0].name);
        try t.expectEqualStrings(case.want[1], schema[1].name);
    }
}

test "plan: arg_max and arg_min bind aliases, share totals, prune arg2, explain, and enforce refusals" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const Tbl = struct {
        const schema: c.Schema = &.{
            .{ .name = "g", .meaning = .text },
            .{ .name = "i", .meaning = c.Meaning.int64, .nullable = true },
            .{ .name = "u", .meaning = c.Meaning.uint64, .nullable = true },
            .{ .name = "fl", .meaning = c.Meaning.float32, .nullable = true },
            .{ .name = "f", .meaning = c.Meaning.float64, .nullable = true },
            .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
            .{ .name = "b", .meaning = .boolean, .nullable = true },
            .{ .name = "iv", .meaning = .interval, .nullable = true },
            .{ .name = "t96", .meaning = .int96, .nullable = true },
        };
        const conflict_schema: c.Schema = &.{
            .{ .name = "id", .meaning = c.Meaning.int64 },
            .{ .name = "bad", .meaning = .text },
        };
        const conflict_u: []const c.Source.Unsupported = &.{
            .{ .column = .of(1), .reason = .{ .mismatch = .{ .type = .text, .other = 1, .other_type = .int64 } } },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "tbl")) return .{ .name = "tbl", .schema = schema, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "cf")) return .{ .name = "cf", .schema = conflict_schema, .unsupported = conflict_u, .versions = &.{"1"}, .replayable = true };
            return describe(null, undefined, name);
        }
    };

    var diag: Diag = .{};
    var programs: Programs = .{ .arena = a, .parse = parse, .diag = &diag };

    // Bind aliases, preserve arg meaning, and deduplicate identical SQL call text.
    const sql =
        \\SELECT arg_max(g, i), arg_max(g, i) AS dup, max_by(g, i), argmax(fl, t96) AS af, arg_min(i, d9) AS ai, argmin(i, u) AS au, min_by(CAST(fl AS DOUBLE), fl) AS cd FROM tbl
    ;
    var bound = try bind.bind(a, &programs, .{ .describe = Tbl.desc }, sql, .{});
    const out_s = bound.relations[bound.root.index()].schema;
    try t.expectEqual(@as(usize, 7), out_s.len);
    try t.expectEqualStrings("arg_max", out_s[0].name);
    try t.expectEqualStrings("dup", out_s[1].name);
    try t.expectEqualStrings("max_by", out_s[2].name);
    try t.expect(out_s[0].meaning.eql(.text));
    try t.expect(out_s[3].meaning.eql(c.Meaning.float32));
    try t.expect(out_s[4].meaning.eql(c.Meaning.int64));
    try t.expect(out_s[5].meaning.eql(c.Meaning.int64));
    try t.expect(out_s[6].meaning.eql(c.Meaning.float64));

    const planned = try choose.choose(a, &bound, &programs, .{ .workers = 1 });
    var found_group: ?c.GroupPlan = null;
    for (planned.attempts[0].steps) |step| {
        if (step.op == .group) found_group = step.op.group;
    }
    const gp = found_group.?;
    // `arg_max(g, i)` and `dup` share one SQL call slot, and `max_by(g, i)` shares the same `(arg, arg2)` ProgramIds via `arg_cache`.
    try t.expectEqual(@as(usize, 6), gp.answers.len);
    try t.expectEqual(@as(usize, 5), gp.totals.len);
    try t.expectEqual(gp.answers[0].of, gp.answers[1].of);
    try t.expect(gp.answers[3].of != gp.answers[4].of);

    // Direct `choose.choose` check: `addTotal` shares totals only when `(keep, arg, arg2, filter, distinct)` all match.
    const col_g = try programs.column(Tbl.schema, 0);
    const col_i = try programs.column(Tbl.schema, 1);
    const col_d9 = try programs.column(Tbl.schema, 3);
    const synth_calls = [_]c.Call{
        .{ .kind = .arg_max, .arg = col_g, .arg2 = col_i },
        .{ .kind = .arg_max, .arg = col_g, .arg2 = col_i },
        .{ .kind = .arg_max, .arg = col_g, .arg2 = col_d9 },
    };
    const synth_sources = [_]c.Source{.{ .name = "tbl", .schema = Tbl.schema, .versions = &.{"1"}, .replayable = true }};
    const synth_cols = [_]c.ReadSlot{
        .of(0),
        .of(1),
        .of(3),
    };
    const synth_out = [_]c.Field{
        .{ .name = "a0", .meaning = .text, .nullable = true },
        .{ .name = "a1", .meaning = .text, .nullable = true },
        .{ .name = "a2", .meaning = .text, .nullable = true },
    };
    const synth_rels = [_]c.Bound.Relation{
        .{ .inputs = &.{}, .schema = Tbl.schema, .does = .{ .source = .{ .id = .of(0), .columns = &synth_cols } } },
        .{ .inputs = &.{.of(0)}, .schema = &synth_out, .does = .{ .group = .{ .keys = &.{}, .calls = &synth_calls } } },
    };
    const synth_bound: c.Bound = .{ .sources = &synth_sources, .relations = &synth_rels, .root = .of(1), .evaluator = bound.evaluator };
    const synth_plan = try choose.choose(a, &synth_bound, &programs, .{ .workers = 1 });
    var synth_gp: ?c.GroupPlan = null;
    for (synth_plan.attempts[0].steps) |step| {
        if (step.op == .group) synth_gp = step.op.group;
    }
    try t.expectEqual(@as(usize, 3), synth_gp.?.answers.len);
    try t.expectEqual(@as(usize, 2), synth_gp.?.totals.len);
    try t.expectEqual(synth_gp.?.answers[0].of, synth_gp.?.answers[1].of);
    try t.expect(synth_gp.?.answers[2].of != synth_gp.?.answers[0].of);

    // Explain prints arg_max(arg, arg2).
    var aw: std.Io.Writer.Allocating = .init(a);
    defer aw.deinit();
    const exp: Explain = .{ .out = &aw.writer, .programs = &programs };
    try exp.planned(planned);
    try t.expect(std.mem.indexOf(u8, aw.written(), "arg_max(g, i)") != null);

    // Flag binding works for arg_max/max_by/arg_min/min_by.
    const flags = @import("meaning/flags.zig");
    const fb = try flags.build(a, parse, .{ .inputs = &.{"tbl"}, .aggregate = "arg_max(g, i), min_by(i, d9)" }, &diag);
    const fb_bound = try bind.bindNode(a, &programs, .{ .describe = Tbl.desc }, fb.node, fb.column_set, false);
    const fb_s = fb_bound.relations[fb_bound.root.index()].schema;
    try t.expectEqualStrings("arg_max", fb_s[0].name);
    try t.expectEqualStrings("min_by", fb_s[1].name);

    // `prune` demands `.value` on `arg2`, so a conflicting column in `arg2` fails with SchemaMismatch.
    diag = .{};
    try t.expectError(error.SchemaMismatch, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT arg_max(id, bad) FROM cf", .{}));

    // Refusals for invalid arg_max/arg_min arity, DISTINCT, and argument types.
    for ([_]struct { []const u8, anyerror }{
        .{ "SELECT arg_max(i) FROM tbl", error.WrongArity },
        .{ "SELECT arg_max(i, f, g) FROM tbl", error.WrongArity },
        .{ "SELECT arg_max(*) FROM tbl", error.WrongArity },
        .{ "SELECT arg_max(*, i) FROM tbl", error.SqlParseError },
        .{ "SELECT arg_max(i, *) FROM tbl", error.SqlParseError },
        .{ "SELECT arg_max(DISTINCT i, f) FROM tbl", error.DistinctNotSupported },
        .{ "SELECT arg_min(DISTINCT i, f) FROM tbl", error.DistinctNotSupported },
        .{ "SELECT arg_max(iv, i) FROM tbl", error.TypeMismatch },
        .{ "SELECT arg_max(i, iv) FROM tbl", error.TypeMismatch },
        .{ "SELECT arg_max(t96, i) FROM tbl", error.TypeMismatch },
        .{ "SELECT arg_min(t96, g) FROM tbl", error.TypeMismatch },
        .{ "SELECT arg_max(b, i) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT arg_max(i, b) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT arg_max(d9, i) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT arg_max(u, i) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT arg_max(fl + fl, i) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT arg_max(abs(fl), i) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT arg_max(coalesce(fl, fl), i) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT arg_max(CASE WHEN i > 0 THEN fl ELSE fl END, i) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT arg_max(sum(i), i) FROM tbl", error.UnsupportedQuery },
        .{ "SELECT arg_max(i, sum(i)) FROM tbl", error.UnsupportedQuery },
    }) |case| {
        diag = .{};
        try t.expectError(case[1], bind.bind(a, &programs, .{ .describe = Tbl.desc }, case[0], .{}));
    }
    // INT96 diagnostic names the function and type.
    diag = .{};
    try t.expectError(error.TypeMismatch, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT arg_min(t96, g) FROM tbl", .{}));
    try t.expectEqualStrings("arg_min(INT96)", diag.detail.type_mismatch.what.get());
    // Check INTERVAL diagnostic contains INTERVAL.
    diag = .{};
    try t.expectError(error.TypeMismatch, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT arg_max(i, iv) FROM tbl", .{}));
    try t.expect(std.mem.indexOf(u8, diag.detail.type_mismatch.what.get(), "INTERVAL") != null);
}

test "plan: approx_count_distinct binds meanings to hll kinds, explains, and enforces refusals" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(8 * 1024 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const Tbl = struct {
        const schema: c.Schema = &.{
            .{ .name = "b", .meaning = .boolean, .nullable = true },
            .{ .name = "i8", .meaning = c.Meaning.int8, .nullable = true },
            .{ .name = "i32", .meaning = c.Meaning.int32, .nullable = true },
            .{ .name = "i64", .meaning = c.Meaning.int64, .nullable = true },
            .{ .name = "u64", .meaning = c.Meaning.uint64, .nullable = true },
            .{ .name = "i128", .meaning = c.Meaning.int128, .nullable = true },
            .{ .name = "f32", .meaning = c.Meaning.float32, .nullable = true },
            .{ .name = "f64", .meaning = c.Meaning.float64, .nullable = true },
            .{ .name = "f16", .meaning = c.Meaning.float16, .nullable = true },
            .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
            .{ .name = "d18", .meaning = .{ .decimal = .{ .precision = 18, .scale = 3 } }, .nullable = true },
            .{ .name = "d38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 6 } }, .nullable = true },
            .{ .name = "dt", .meaning = .date, .nullable = true },
            .{ .name = "tms", .meaning = .{ .timestamp = .{ .unit = .millis, .utc = true } }, .nullable = true },
            .{ .name = "tus", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } }, .nullable = true },
            .{ .name = "tns", .meaning = .{ .timestamp = .{ .unit = .nanos, .utc = true } }, .nullable = true },
            .{ .name = "t96", .meaning = .int96, .nullable = true },
            .{ .name = "s", .meaning = .text, .nullable = true },
            .{ .name = "bin", .meaning = c.Meaning.bytes, .nullable = true },
            .{ .name = "tm", .meaning = .{ .time = .{ .unit = .micros, .utc = false } }, .nullable = true },
            .{ .name = "uu", .meaning = .uuid, .nullable = true },
            .{ .name = "iv", .meaning = .interval, .nullable = true },
            .{ .name = "nl", .meaning = .null_only, .nullable = true },
        };
        const conflict_schema: c.Schema = &.{
            .{ .name = "id", .meaning = c.Meaning.int32, .nullable = false },
            .{ .name = "bad", .meaning = c.Meaning.int32, .nullable = true },
        };
        const conflict_u: []const c.Source.Unsupported = &.{
            .{ .column = .of(1), .reason = .{ .mismatch = .{ .type = .int32, .other = 1, .other_type = .text } } },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "tbl")) return .{ .name = "tbl", .schema = schema, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "cf")) return .{ .name = "cf", .schema = conflict_schema, .unsupported = conflict_u, .versions = &.{"1"}, .replayable = true };
            return describe(null, undefined, name);
        }
    };

    var diag: Diag = .{};
    var programs: Programs = .{ .arena = a, .parse = parse, .diag = &diag };

    // Bind every supported Meaning (including INT32 and BIGINT in one query) and verify exact `Total.keep`.
    const sql =
        \\SELECT
        \\  approx_count_distinct(b) AS kb,
        \\  approx_count_distinct(i8) AS ki8,
        \\  approx_count_distinct(i32) AS ki32,
        \\  approx_count_distinct(i64) AS ki64,
        \\  approx_count_distinct(u64) AS ku64,
        \\  approx_count_distinct(i128) AS ki128,
        \\  approx_count_distinct(f32) AS kf32,
        \\  approx_count_distinct(f64) AS kf64,
        \\  approx_count_distinct(f16) AS kf16,
        \\  approx_count_distinct(d9) AS kd9,
        \\  approx_count_distinct(d18) AS kd18,
        \\  approx_count_distinct(d38) AS kd38,
        \\  approx_count_distinct(dt) AS kdt,
        \\  approx_count_distinct(tms) AS ktms,
        \\  approx_count_distinct(tus) AS ktus,
        \\  approx_count_distinct(tns) AS ktns,
        \\  approx_count_distinct(t96) AS kt96,
        \\  approx_count_distinct(s) AS ks,
        \\  approx_count_distinct(bin) AS kbin
        \\FROM tbl
    ;
    var bound = try bind.bind(a, &programs, .{ .describe = Tbl.desc }, sql, .{});
    const out_s = bound.relations[bound.root.index()].schema;
    const want_keeps = [_]@FieldType(c.Total, "keep"){
        .hll_bool,
        .hll_w32,
        .hll_w32,
        .hll_w64,
        .hll_u64,
        .hll_w128,
        .hll_f32,
        .hll_f64,
        .hll_f64,
        .hll_w32,
        .hll_w64,
        .hll_w128,
        .hll_w32,
        .hll_ts_ms,
        .hll_w64,
        .hll_w64,
        .hll_w128,
        .hll_bytes,
        .hll_bytes,
    };
    try t.expectEqual(want_keeps.len, out_s.len);
    for (out_s) |f| {
        try t.expect(f.meaning.eql(c.Meaning.int64));
        try t.expect(!f.nullable);
    }

    const planned = try choose.choose(a, &bound, &programs, .{ .workers = 1 });
    var found_group: ?c.GroupPlan = null;
    for (planned.attempts[0].steps) |step| {
        if (step.op == .group) found_group = step.op.group;
    }
    const gp = found_group.?;
    try t.expectEqual(want_keeps.len, gp.totals.len);
    for (want_keeps, gp.totals) |wk, total| try t.expectEqual(wk, total.keep);

    // Explain names `approx_count_distinct(...)`.
    var aw: std.Io.Writer.Allocating = .init(a);
    defer aw.deinit();
    const exp: Explain = .{ .out = &aw.writer, .programs = &programs };
    try exp.planned(planned);
    try t.expect(std.mem.indexOf(u8, aw.written(), "approx_count_distinct(i32)") != null);
    try t.expect(std.mem.indexOf(u8, aw.written(), "approx_count_distinct(i64)") != null);

    // `TIMESTAMP(MS)` makes `firstKeys` refuse to skip rows because `hll_ts_ms` can fail with `ConversionOutOfRange`.
    var b_ts = try bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT s, approx_count_distinct(tms) AS n FROM tbl GROUP BY s ORDER BY s LIMIT 2", .{});
    const p_ts = try choose.choose(a, &b_ts, &programs, .{ .workers = 1 });
    for (p_ts.attempts) |att| {
        for (att.steps) |step| {
            if (step.op == .group) try t.expect(step.op.group.loop != .first);
        }
    }

    // Flags binding works for `--aggregate approx_count_distinct(...)`.
    const flags = @import("meaning/flags.zig");
    const fb = try flags.build(a, parse, .{ .inputs = &.{"tbl"}, .aggregate = "approx_count_distinct(i32), approx_count_distinct(i64) AS n64" }, &diag);
    const fb_bound = try bind.bindNode(a, &programs, .{ .describe = Tbl.desc }, fb.node, fb.column_set, false);
    const fb_s = fb_bound.relations[fb_bound.root.index()].schema;
    try t.expectEqualStrings("approx_count_distinct", fb_s[0].name);
    try t.expectEqualStrings("n64", fb_s[1].name);
    try t.expect(!fb_s[0].nullable);

    // `prune` demands `.value`, so a conflicting column triggers SchemaMismatch.
    diag = .{};
    try t.expectError(error.SchemaMismatch, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT approx_count_distinct(bad) FROM cf", .{}));

    // Refusals for invalid approx_count_distinct arity, DISTINCT, and argument types.
    for ([_]struct { []const u8, anyerror }{
        .{ "SELECT approx_count_distinct(*) FROM tbl", error.StarOnlyValidInCount },
        .{ "SELECT approx_count_distinct() FROM tbl", error.WrongArity },
        .{ "SELECT approx_count_distinct(i32, i64) FROM tbl", error.WrongArity },
        .{ "SELECT approx_count_distinct(DISTINCT i32) FROM tbl", error.DistinctNotSupported },
        .{ "SELECT approx_count_distinct(iv) FROM tbl", error.TypeMismatch },
        .{ "SELECT approx_count_distinct(i32 + 1) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT approx_count_distinct(1) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT approx_count_distinct(NULL) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT approx_count_distinct(tm) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT approx_count_distinct(uu) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT approx_count_distinct(nl) FROM tbl", error.UnsupportedAggType },
    }) |case| {
        diag = .{};
        try t.expectError(case[1], bind.bind(a, &programs, .{ .describe = Tbl.desc }, case[0], .{}));
    }
    diag = .{};
    try t.expectError(error.TypeMismatch, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT approx_count_distinct(iv) FROM tbl", .{}));
    try t.expectEqualStrings("approx_count_distinct(INTERVAL)", diag.detail.type_mismatch.what.get());
}

test "plan: median and quantile_cont share one sorted total per argument and filter, and enforce refusals" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(8 * 1024 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const Tbl = struct {
        const schema: c.Schema = &.{
            .{ .name = "id", .meaning = c.Meaning.int32, .nullable = false },
            .{ .name = "sm", .meaning = c.Meaning.int16, .nullable = true },
            .{ .name = "ub", .meaning = c.Meaning.uint64, .nullable = true },
            .{ .name = "v", .meaning = c.Meaning.float64, .nullable = true },
            .{ .name = "fl", .meaning = c.Meaning.float32, .nullable = true },
            .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
            .{ .name = "dt", .meaning = .date, .nullable = true },
            .{ .name = "t96", .meaning = .int96, .nullable = true },
            .{ .name = "b", .meaning = .boolean, .nullable = true },
            .{ .name = "s", .meaning = .text, .nullable = true },
            .{ .name = "iv", .meaning = .interval, .nullable = true },
        };
        const conflict_schema: c.Schema = &.{
            .{ .name = "id", .meaning = c.Meaning.int32, .nullable = false },
            .{ .name = "bad", .meaning = c.Meaning.int32, .nullable = true },
        };
        const conflict_u: []const c.Source.Unsupported = &.{
            .{ .column = .of(1), .reason = .{ .mismatch = .{ .type = .int32, .other = 1, .other_type = .text } } },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "tbl")) return .{ .name = "tbl", .schema = schema, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "cf")) return .{ .name = "cf", .schema = conflict_schema, .unsupported = conflict_u, .versions = &.{"1"}, .replayable = true };
            return describe(null, undefined, name);
        }
    };

    var diag: Diag = .{};
    var programs: Programs = .{ .arena = a, .parse = parse, .diag = &diag };

    // 9 calls on `sm` share 1 sorted total; `sm + 1` twice shares 1 total; filtered `sm` gets its own total.
    const sql =
        \\SELECT
        \\  median(sm) AS m,
        \\  quantile_cont(sm, 0) AS q0,
        \\  quantile_cont(sm, 0.1) AS q1,
        \\  quantile_cont(sm, 0.25) AS q2,
        \\  quantile_cont(sm, 0.5) AS q3,
        \\  quantile_cont(sm, 0.75) AS q4,
        \\  quantile_cont(sm, 0.9) AS q5,
        \\  quantile_cont(sm, 1) AS q6,
        \\  quantile_cont(sm, 0.3333) AS q7,
        \\  median(sm + 1) AS e0,
        \\  quantile_cont(sm + 1, 0.25) AS e1,
        \\  median(sm) FILTER (WHERE id > 0) AS f0
        \\FROM tbl
    ;
    var bound = try bind.bind(a, &programs, .{ .describe = Tbl.desc }, sql, .{});
    const out_s = bound.relations[bound.root.index()].schema;
    try t.expectEqual(@as(usize, 12), out_s.len);
    for (out_s) |f| {
        try t.expect(f.meaning.eql(c.Meaning.float64));
        try t.expect(f.nullable);
    }

    const planned = try choose.choose(a, &bound, &programs, .{ .workers = 1 });
    var found_group: ?c.GroupPlan = null;
    for (planned.attempts[0].steps) |step| {
        if (step.op == .group) found_group = step.op.group;
    }
    const gp = found_group.?;
    try t.expectEqual(@as(usize, 12), gp.answers.len);
    try t.expectEqual(@as(usize, 3), gp.totals.len);
    for (0..9) |i| try t.expectEqual(@as(u32, 0), gp.answers[i].of);
    try t.expectEqual(@as(u32, 1), gp.answers[9].of);
    try t.expectEqual(@as(u32, 1), gp.answers[10].of);
    try t.expectEqual(@as(u32, 2), gp.answers[11].of);
    try t.expectEqual(@as(f64, 0.5), gp.answers[0].as.quantile);
    try t.expectEqual(@as(f64, 0.3333), gp.answers[8].as.quantile);

    // Explain prints `quantile_cont(..., q)`.
    var aw: std.Io.Writer.Allocating = .init(a);
    defer aw.deinit();
    const exp: Explain = .{ .out = &aw.writer, .programs = &programs };
    try exp.planned(planned);
    try t.expect(std.mem.indexOf(u8, aw.written(), "quantile_cont(sm, 0.25)") != null);

    // Flags binding works for both median and quantile_cont.
    const flags = @import("meaning/flags.zig");
    const fb = try flags.build(a, parse, .{ .inputs = &.{"tbl"}, .aggregate = "median(id), quantile_cont(id, 0.25)" }, &diag);
    const fb_bound = try bind.bindNode(a, &programs, .{ .describe = Tbl.desc }, fb.node, fb.column_set, false);
    const fb_s = fb_bound.relations[fb_bound.root.index()].schema;
    try t.expectEqualStrings("median", fb_s[0].name);
    try t.expectEqualStrings("quantile_cont", fb_s[1].name);
    try t.expect(fb_s[0].meaning.eql(c.Meaning.float64));

    // `prune` demands `.value`, so a conflicting column triggers SchemaMismatch.
    diag = .{};
    try t.expectError(error.SchemaMismatch, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT median(bad) FROM cf", .{}));

    // Refusals for invalid median and quantile_cont arguments.
    for ([_]struct { []const u8, anyerror }{
        .{ "SELECT median(*) FROM tbl", error.StarOnlyValidInCount },
        .{ "SELECT quantile_cont(*) FROM tbl", error.StarOnlyValidInCount },
        .{ "SELECT median(sm, 0.5) FROM tbl", error.WrongArity },
        .{ "SELECT quantile_cont(sm) FROM tbl", error.WrongArity },
        .{ "SELECT quantile_cont(sm, -0.25) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT quantile_cont(sm, 1.5) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT quantile_cont(sm, id) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT quantile_cont(sm, 'a') FROM tbl", error.UnsupportedAggType },
        .{ "SELECT median(fl) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT median(fl + fl) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT median(d9) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT median(dt) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT median(b) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT median(s) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT median(DISTINCT sm) FROM tbl", error.DistinctNotSupported },
        .{ "SELECT median(t96) FROM tbl", error.TypeMismatch },
        .{ "SELECT quantile_cont(t96, 0.5) FROM tbl", error.TypeMismatch },
        .{ "SELECT median(iv) FROM tbl", error.TypeMismatch },
    }) |case| {
        diag = .{};
        try t.expectError(case[1], bind.bind(a, &programs, .{ .describe = Tbl.desc }, case[0], .{}));
    }
    diag = .{};
    try t.expectError(error.TypeMismatch, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT median(t96) FROM tbl", .{}));
    try t.expectEqualStrings("quantile_cont(INT96)", diag.detail.type_mismatch.what.get());
    diag = .{};
    try t.expectError(error.TypeMismatch, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT median(iv) FROM tbl", .{}));
    try t.expectEqualStrings("quantile_cont(INTERVAL)", diag.detail.type_mismatch.what.get());
}

test "plan: string_agg, group_concat, and listagg share one text_list total, clear FLBA fixed_len, and enforce refusals" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(8 * 1024 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const Tbl = struct {
        const schema: c.Schema = &.{
            .{ .name = "id", .meaning = c.Meaning.int32, .nullable = false },
            .{ .name = "s", .meaning = .text, .nullable = true },
            .{ .name = "js", .meaning = .json, .nullable = true },
            .{ .name = "bin", .meaning = c.Meaning.bytes, .nullable = true },
            .{ .name = "bson", .meaning = .{ .binary = .{ .always_base64 = true } }, .nullable = true },
            .{ .name = "flba", .meaning = .{ .binary = .{ .fixed_len = 4 } }, .nullable = true },
            .{ .name = "u", .meaning = .uuid, .nullable = true },
            .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
            .{ .name = "dt", .meaning = .date, .nullable = true },
            .{ .name = "t96", .meaning = .int96, .nullable = true },
            .{ .name = "b", .meaning = .boolean, .nullable = true },
            .{ .name = "iv", .meaning = .interval, .nullable = true },
        };
        const conflict_schema: c.Schema = &.{
            .{ .name = "id", .meaning = c.Meaning.int32, .nullable = false },
            .{ .name = "bad", .meaning = .text, .nullable = true },
        };
        const conflict_u: []const c.Source.Unsupported = &.{
            .{ .column = .of(1), .reason = .{ .mismatch = .{ .type = .text, .other = 1, .other_type = .int64 } } },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "tbl")) return .{ .name = "tbl", .schema = schema, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "cf")) return .{ .name = "cf", .schema = conflict_schema, .unsupported = conflict_u, .versions = &.{"1"}, .replayable = true };
            return describe(null, undefined, name);
        }
    };

    var diag: Diag = .{};
    var programs: Programs = .{ .arena = a, .parse = parse, .diag = &diag };

    const sql =
        \\SELECT
        \\  string_agg(s) AS dflt,
        \\  string_agg(s, '|') AS piped,
        \\  group_concat(s, '') AS empty_sep,
        \\  listagg(s, '''') AS quote_sep,
        \\  string_agg(upper(s), '+') AS up,
        \\  string_agg(s, '|') FILTER (WHERE id > 0) AS filt,
        \\  string_agg(js, ';') AS j_out,
        \\  string_agg(bin, ',') AS b_out,
        \\  string_agg(bson, ',') AS bs_out,
        \\  string_agg(flba, ',') AS f_out
        \\FROM tbl
    ;
    var bound = try bind.bind(a, &programs, .{ .describe = Tbl.desc }, sql, .{});
    const out_s = bound.relations[bound.root.index()].schema;
    try t.expectEqual(@as(usize, 10), out_s.len);
    for (out_s[0..7]) |f| {
        try t.expect(f.meaning.eql(.text));
        try t.expect(f.nullable);
    }
    try t.expect(out_s[7].meaning == .binary and out_s[7].meaning.binary.fixed_len == null and out_s[7].nullable);
    try t.expect(out_s[8].meaning == .binary and out_s[8].meaning.binary.fixed_len == null and
        out_s[8].meaning.binary.always_base64 and out_s[8].nullable);
    try t.expect(out_s[9].meaning == .binary and out_s[9].meaning.binary.fixed_len == null and out_s[9].nullable);

    const planned = try choose.choose(a, &bound, &programs, .{ .workers = 1 });
    var found_group: ?c.GroupPlan = null;
    for (planned.attempts[0].steps) |step| {
        if (step.op == .group) found_group = step.op.group;
    }
    const gp = found_group.?;
    try t.expectEqual(@as(usize, 10), gp.answers.len);
    try t.expectEqual(@as(usize, 7), gp.totals.len);
    for (0..4) |i| try t.expectEqual(@as(u32, 0), gp.answers[i].of);
    try t.expectEqual(@as(u32, 1), gp.answers[4].of);
    try t.expectEqual(@as(u32, 2), gp.answers[5].of);
    try t.expectEqual(@as(u32, 3), gp.answers[6].of);
    try t.expectEqual(@as(u32, 4), gp.answers[7].of);
    try t.expectEqual(@as(u32, 5), gp.answers[8].of);
    try t.expectEqual(@as(u32, 6), gp.answers[9].of);
    try t.expectEqualStrings(",", gp.answers[0].as.joined);
    try t.expectEqualStrings("|", gp.answers[1].as.joined);
    try t.expectEqualStrings("", gp.answers[2].as.joined);
    try t.expectEqualStrings("'", gp.answers[3].as.joined);

    var aw: std.Io.Writer.Allocating = .init(a);
    defer aw.deinit();
    const exp: Explain = .{ .out = &aw.writer, .programs = &programs };
    try exp.planned(planned);
    try t.expect(std.mem.indexOf(u8, aw.written(), "string_agg(s, '|')") != null);

    const flags = @import("meaning/flags.zig");
    const fb = try flags.build(a, parse, .{ .inputs = &.{"tbl"}, .aggregate = "string_agg(s), string_agg(s, '|')" }, &diag);
    const fb_bound = try bind.bindNode(a, &programs, .{ .describe = Tbl.desc }, fb.node, fb.column_set, false);
    const fb_s = fb_bound.relations[fb_bound.root.index()].schema;
    try t.expectEqual(@as(usize, 2), fb_s.len);
    try t.expect(fb_s[0].meaning.eql(.text) and fb_s[1].meaning.eql(.text));

    diag = .{};
    try t.expectError(error.SchemaMismatch, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT string_agg(bad, ',') FROM cf", .{}));

    for ([_]struct { []const u8, anyerror }{
        .{ "SELECT string_agg(*) FROM tbl", error.StarOnlyValidInCount },
        .{ "SELECT string_agg() FROM tbl", error.WrongArity },
        .{ "SELECT string_agg(s, ',', 'x') FROM tbl", error.WrongArity },
        .{ "SELECT string_agg(s, s) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT string_agg(s, 1) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT string_agg(s, NULL) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT string_agg(DISTINCT s, ',') FROM tbl", error.DistinctNotSupported },
        .{ "SELECT string_agg(id, ',') FROM tbl", error.UnsupportedAggType },
        .{ "SELECT string_agg(d9, ',') FROM tbl", error.UnsupportedAggType },
        .{ "SELECT string_agg(dt, ',') FROM tbl", error.UnsupportedAggType },
        .{ "SELECT string_agg(b, ',') FROM tbl", error.UnsupportedAggType },
        .{ "SELECT string_agg(u, ',') FROM tbl", error.UnsupportedAggType },
        .{ "SELECT string_agg(t96, ',') FROM tbl", error.TypeMismatch },
        .{ "SELECT string_agg(iv, ',') FROM tbl", error.TypeMismatch },
        .{ "SELECT quantile_cont(js, 0.5) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT var_samp(js) FROM tbl", error.UnsupportedAggType },
    }) |case| {
        diag = .{};
        try t.expectError(case[1], bind.bind(a, &programs, .{ .describe = Tbl.desc }, case[0], .{}));
    }
    diag = .{};
    const var_js = "SELECT var_samp(js) FROM tbl";
    try t.expectError(error.UnsupportedAggType, bind.bind(a, &programs, .{ .describe = Tbl.desc }, var_js, .{}));
    try t.expectEqualStrings("CAST the text to a number", diag.detail.type_mismatch.hint);
    diag = .{};
    try t.expectError(error.TypeMismatch, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT string_agg(t96, ',') FROM tbl", .{}));
    try t.expectEqualStrings("string_agg(INT96)", diag.detail.type_mismatch.what.get());
    diag = .{};
    try t.expectError(error.TypeMismatch, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT string_agg(iv, ',') FROM tbl", .{}));
    try t.expectEqualStrings("string_agg(INTERVAL)", diag.detail.type_mismatch.what.get());
}

test "plan: avg_state uses Bound.Shape.is.avg_state, shares totals with avg, keeps SQL references on mean, and enforces refusals" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(8 * 1024 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const Tbl = struct {
        const schema: c.Schema = &.{
            .{ .name = "g", .meaning = c.Meaning.int32, .nullable = false },
            .{ .name = "x", .meaning = c.Meaning.int64, .nullable = true },
            .{ .name = "v", .meaning = c.Meaning.float64, .nullable = true },
            .{ .name = "d0", .meaning = .{ .decimal = .{ .precision = 38, .scale = 0 } }, .nullable = true },
            .{ .name = "d2", .meaning = .{ .decimal = .{ .precision = 10, .scale = 2 } }, .nullable = true },
            .{ .name = "dt", .meaning = .date, .nullable = true },
            .{ .name = "t96", .meaning = .int96, .nullable = true },
            .{ .name = "tsns", .meaning = .{ .timestamp = .{ .unit = .nanos, .utc = true } }, .nullable = true },
            .{ .name = "s", .meaning = .text, .nullable = true },
            .{ .name = "b", .meaning = .boolean, .nullable = true },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "tbl")) return .{ .name = "tbl", .schema = schema, .versions = &.{"1"}, .replayable = true };
            return describe(null, undefined, name);
        }
    };

    var diag: Diag = .{};
    var programs: Programs = .{ .arena = a, .parse = parse, .diag = &diag };

    // Both text (groups=false) and Parquet (groups=true) emit Bound.Shape.is.avg_state, with scale 0 distinct from null.
    const sql =
        \\SELECT g, avg_state(x) AS sx, avg(x) AS mx, avg_state(d0) AS sd0, avg_state(d2) AS sd2
        \\FROM tbl
        \\GROUP BY g
        \\HAVING avg_state(d2) > 1
        \\ORDER BY sd0 DESC, sx ASC
    ;
    for ([_]bool{ false, true }) |groups_mode| {
        const admit = @import("meaning/admit.zig");
        const root = try admit.parseOne(a, parse, sql, .{});
        var bound = try bind.bindNode(a, &programs, .{ .describe = Tbl.desc }, root, null, groups_mode);
        const sh = bound.shape.?;
        try t.expectEqual(@as(usize, 5), sh.len);
        try t.expect(sh[0].is == .column);
        try t.expectEqualStrings("sx", sh[1].name);
        try t.expectEqual(@as(?i8, null), sh[1].is.avg_state.decimal_scale);
        try t.expect(sh[2].is == .column);
        try t.expectEqualStrings("sd0", sh[3].name);
        try t.expectEqual(@as(?i8, 0), sh[3].is.avg_state.decimal_scale);
        try t.expectEqualStrings("sd2", sh[4].name);
        try t.expectEqual(@as(?i8, 2), sh[4].is.avg_state.decimal_scale);

        // avg_state(x) and avg(x) share totals (no duplicate int/count totals).
        const planned = try choose.choose(a, &bound, &programs, .{ .workers = 1 });
        var gp: ?c.GroupPlan = null;
        for (planned.attempts[0].steps) |st| {
            if (st.op == .group) gp = st.op.group;
        }
        var x_int_totals: usize = 0;
        var x_cnt_totals: usize = 0;
        for (gp.?.totals) |tot| {
            if (tot.arg) |aid| {
                const f = programs.of(aid).field;
                if (std.mem.eql(u8, f.name, "x")) {
                    if (tot.keep == .int) x_int_totals += 1;
                    if (tot.keep == .count) x_cnt_totals += 1;
                }
            }
        }
        try t.expectEqual(@as(usize, 1), x_int_totals);
        try t.expectEqual(@as(usize, 1), x_cnt_totals);
    }

    // Subquery avg_state expands into ordinary __sum and __count columns (no nested shape on outer SELECT).
    {
        diag = .{};
        try t.expectError(error.UnknownColumn, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT q.m FROM (SELECT avg_state(x) AS m FROM tbl) q", .{}));
        try t.expectEqualStrings("q.m", diag.column.get());

        const sub_bound = try bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT * FROM (SELECT avg_state(x) AS m FROM tbl) q", .{});
        try t.expect(sub_bound.shape == null);
        const sub_schema = sub_bound.relations[sub_bound.root.index()].schema;
        try t.expectEqual(@as(usize, 2), sub_schema.len);
        try t.expectEqualStrings("m__sum", sub_schema[0].name);
        try t.expect(sub_schema[0].meaning.eql(c.Meaning.float64));
        try t.expectEqualStrings("m__count", sub_schema[1].name);
        try t.expect(sub_schema[1].meaning.eql(c.Meaning.int64));

        const dec_bound = try bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT * FROM (SELECT avg_state(d2) AS m FROM tbl) q", .{});
        try t.expect(dec_bound.shape == null);
        const dec_schema = dec_bound.relations[dec_bound.root.index()].schema;
        try t.expectEqual(@as(usize, 2), dec_schema.len);
        try t.expectEqualStrings("m__sum", dec_schema[0].name);
        try t.expect(dec_schema[0].meaning.eql(.{ .decimal = .{ .precision = 38, .scale = 2 } }));
        try t.expectEqualStrings("m__count", dec_schema[1].name);
        try t.expect(dec_schema[1].meaning.eql(c.Meaning.int64));

        diag = .{};
        try t.expectError(error.DuplicateOutputColumn, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT * FROM (SELECT avg_state(x) AS m, max(x) AS m__count FROM tbl) q", .{}));
        try t.expectEqualStrings("m__count", diag.column.get());

        diag = .{};
        try t.expectError(error.SubqueryNotSupported, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT (SELECT avg_state(x) FROM tbl) AS s FROM tbl LIMIT 1", .{}));
    }

    // avg_state cannot stand inside SELECT expressions or scalar subqueries (correlated or not).
    for ([_][]const u8{
        "SELECT avg_state(v) + 1 AS ev FROM tbl",
        "SELECT CAST(avg_state(x) AS VARCHAR) AS s FROM tbl",
        "SELECT o.x FROM tbl o WHERE o.x < (SELECT avg_state(x) + 0 FROM tbl)",
        "SELECT o.x FROM tbl o WHERE o.x < (SELECT avg_state(i.x) + 0 FROM tbl i WHERE i.g = o.g)",
        "SELECT o.x FROM tbl o WHERE o.x = (SELECT avg_state(i.x) + 0 FROM tbl i WHERE i.g = o.g)",
    }) |bad_sql| {
        diag = .{};
        try t.expectError(error.TypeMismatch, bind.bind(a, &programs, .{ .describe = Tbl.desc }, bad_sql, .{}));
        try t.expectEqualStrings("avg_state gives a sum and a count and can't stand in an expression; use avg", diag.detail.refused.get());
    }
    for ([_]struct { []const u8, []const u8 }{
        .{ "SELECT o.x FROM tbl o WHERE o.x < (SELECT avg_state(x) FROM tbl)", "must have one column, and this one has 2" },
        .{ "SELECT o.x FROM tbl o WHERE o.x < (SELECT avg_state(i.x) FROM tbl i WHERE i.g = o.g)", "must have one column, and this one has 2" },
        .{ "SELECT o.x FROM tbl o WHERE o.x = (SELECT avg_state(i.x) FROM tbl i WHERE i.g = o.g)", "must have one column, and this one has 2" },
    }) |bad_sub| {
        diag = .{};
        try t.expectError(error.SubqueryNotSupported, bind.bind(a, &programs, .{ .describe = Tbl.desc }, bad_sub[0], .{}));
        try t.expect(std.mem.indexOf(u8, diag.detail.refused.get(), bad_sub[1]) != null);
    }
    // Bare avg_state stays allowed in HAVING comparisons (even via shadowed alias) and bare ORDER BY.
    _ = try bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT g, avg_state(x) AS x FROM tbl GROUP BY g HAVING x > 1", .{});
    _ = try bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT g, sum(x) AS s FROM tbl GROUP BY g ORDER BY avg_state(x)", .{});

    // Temporal avg_state refusals report avg(...) in the diagnostic.
    for ([_]struct { []const u8, []const u8 }{
        .{ "SELECT avg_state(dt) AS m FROM tbl", "avg(DATE)" },
        .{ "SELECT avg_state(t96) AS m FROM tbl", "avg(INT96)" },
        .{ "SELECT avg_state(tsns) AS m FROM tbl", "avg(TIMESTAMP_NS WITH TIME ZONE)" },
    }) |case| {
        diag = .{};
        try t.expectError(error.TypeMismatch, bind.bind(a, &programs, .{ .describe = Tbl.desc }, case[0], .{}));
        try t.expectEqualStrings(case[1], diag.detail.type_mismatch.what.get());
    }
    diag = .{};
    try t.expectError(error.UnsupportedAggType, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT avg_state(s) AS m FROM tbl", .{}));
    // BOOLEAN avg_state produces integer sum/count (non-decimal shape), matching 0.6.4.
    {
        const b_bound = try bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT avg_state(b) AS m FROM tbl", .{});
        try t.expect(b_bound.shape != null);
        try t.expect(b_bound.shape.?[0].is == .avg_state);
        try t.expectEqual(@as(?i8, null), b_bound.shape.?[0].is.avg_state.decimal_scale);
    }
    diag = .{};
    try t.expectError(error.UnsupportedQuery, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT DISTINCT avg_state(x) AS m FROM tbl", .{}));
}

test "plan: variance and stddev bind, share one total, coerce ints and decimals, and enforce refusals" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(8 * 1024 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const Tbl = struct {
        const schema: c.Schema = &.{
            .{ .name = "id", .meaning = c.Meaning.int32, .nullable = false },
            .{ .name = "u", .meaning = .{ .int = .{ .bits = 64, .signed = false } }, .nullable = true },
            .{ .name = "v", .meaning = c.Meaning.float64, .nullable = true },
            .{ .name = "fl", .meaning = .{ .float = .f32 }, .nullable = true },
            .{ .name = "d9", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
            .{ .name = "d38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 6 } }, .nullable = true },
            .{ .name = "dt", .meaning = .date, .nullable = true },
            .{ .name = "tm", .meaning = .{ .time = .{ .unit = .micros, .utc = false } }, .nullable = true },
            .{ .name = "ts", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } }, .nullable = true },
            .{ .name = "t96", .meaning = .int96, .nullable = true },
            .{ .name = "iv", .meaning = .interval, .nullable = true },
            .{ .name = "b", .meaning = .boolean, .nullable = true },
            .{ .name = "s", .meaning = .text, .nullable = true },
            .{ .name = "bin", .meaning = .{ .binary = .{} }, .nullable = true },
            .{ .name = "uu", .meaning = .uuid, .nullable = true },
            .{ .name = "nl", .meaning = .null_only, .nullable = true },
        };
        const cf_schema: c.Schema = &.{.{ .name = "bad", .meaning = .int64, .nullable = true }};
        const cf_u: []const c.Source.Unsupported = &.{
            .{ .column = .of(0), .reason = .{ .mismatch = .{ .type = .int64, .other = 1, .other_type = .text } } },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            if (std.mem.eql(u8, name, "tbl")) return .{ .name = "tbl", .schema = schema, .versions = &.{"1"}, .replayable = true };
            if (std.mem.eql(u8, name, "cf")) return .{
                .name = "cf",
                .schema = cf_schema,
                .versions = &.{ "1", "2" },
                .replayable = true,
                .paths = &.{ "a.parquet", "b.parquet" },
                .unsupported = cf_u,
            };
            return describe(null, undefined, name);
        }
    };

    var diag: Diag = .{};
    var programs: Programs = .{ .arena = a, .parse = parse, .diag = &diag };

    // All 6 SQL names on v share 1 total; id (coerced int) shares 1 total; d9 (coerced decimal) shares 1 total;
    // filtered v gets its own total; null_only coerces cleanly to float64.
    const sql =
        \\SELECT
        \\  var_samp(v) AS vs,
        \\  variance(v) AS vr,
        \\  var_pop(v) AS vp,
        \\  stddev_samp(v) AS ss,
        \\  stddev(v) AS sd,
        \\  stddev_pop(v) AS sp,
        \\  var_samp(id) AS ivs,
        \\  stddev_pop(id) AS isp,
        \\  var_pop(d9) AS dvp,
        \\  stddev(d9) AS dsd,
        \\  var_samp(v) FILTER (WHERE id > 0) AS fvs,
        \\  var_pop(nl) AS nvp
        \\FROM tbl
    ;
    var bound = try bind.bind(a, &programs, .{ .describe = Tbl.desc }, sql, .{});
    const out_s = bound.relations[bound.root.index()].schema;
    try t.expectEqual(@as(usize, 12), out_s.len);
    for (out_s) |f| {
        try t.expect(f.meaning.eql(c.Meaning.float64));
        try t.expect(f.nullable);
    }
    const planned = try choose.choose(a, &bound, &programs, .{ .workers = 1 });
    var gp: ?c.GroupPlan = null;
    for (planned.attempts[0].steps) |st| {
        if (st.op == .group) gp = st.op.group;
    }
    try t.expectEqual(@as(usize, 12), gp.?.answers.len);
    try t.expectEqual(@as(usize, 5), gp.?.totals.len);
    for (0..6) |i| try t.expectEqual(@as(u32, 0), gp.?.answers[i].of);
    try t.expectEqual(@as(u32, 1), gp.?.answers[6].of);
    try t.expectEqual(@as(u32, 1), gp.?.answers[7].of);
    try t.expectEqual(@as(u32, 2), gp.?.answers[8].of);
    try t.expectEqual(@as(u32, 2), gp.?.answers[9].of);
    try t.expectEqual(@as(u32, 3), gp.?.answers[10].of);
    try t.expectEqual(@as(u32, 4), gp.?.answers[11].of);

    // Flags binding works.
    const flags = @import("meaning/flags.zig");
    const fb = try flags.build(a, parse, .{ .inputs = &.{"tbl"}, .aggregate = "var_samp(id), variance(d38), stddev(fl), stddev_pop(u)" }, &diag);
    const fb_bound = try bind.bindNode(a, &programs, .{ .describe = Tbl.desc }, fb.node, fb.column_set, false);
    const fb_s = fb_bound.relations[fb_bound.root.index()].schema;
    try t.expectEqual(@as(usize, 4), fb_s.len);
    for (fb_s) |f| {
        try t.expect(f.meaning.eql(c.Meaning.float64));
        try t.expect(f.nullable);
    }

    // `prune` demands `.value`, so conflicting column triggers SchemaMismatch.
    diag = .{};
    try t.expectError(error.SchemaMismatch, bind.bind(a, &programs, .{ .describe = Tbl.desc }, "SELECT var_pop(bad) FROM cf", .{}));

    // Refusals for invalid variance and stddev arguments.
    for ([_]struct { []const u8, anyerror }{
        .{ "SELECT var_pop(*) FROM tbl", error.StarOnlyValidInCount },
        .{ "SELECT stddev(*) FROM tbl", error.StarOnlyValidInCount },
        .{ "SELECT var_samp(v, id) FROM tbl", error.WrongArity },
        .{ "SELECT var_samp(DISTINCT v) FROM tbl", error.DistinctNotSupported },
        .{ "SELECT stddev(dt) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT var_samp(tm) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT var_pop(ts) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT var_pop(b) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT stddev_samp(s) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT stddev_pop(bin) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT var_samp(uu) FROM tbl", error.UnsupportedAggType },
        .{ "SELECT var_samp(t96) FROM tbl", error.TypeMismatch },
        .{ "SELECT stddev_pop(t96) FROM tbl", error.TypeMismatch },
        .{ "SELECT var_pop(iv) FROM tbl", error.TypeMismatch },
    }) |case| {
        diag = .{};
        try t.expectError(case[1], bind.bind(a, &programs, .{ .describe = Tbl.desc }, case[0], .{}));
    }
}

test "plan: predicate pushdown moves infallible key filters below GROUP BY, DISTINCT, HAVING, window, UNION ALL, and stops at barriers" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const Tbl = struct {
        const schema: c.Schema = &.{
            .{ .name = "k", .meaning = c.Meaning.int64, .nullable = true },
            .{ .name = "v", .meaning = c.Meaning.int64, .nullable = true },
            .{ .name = "f", .meaning = c.Meaning.float64, .nullable = true },
            .{ .name = "s", .meaning = .text, .nullable = true },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
            return .{ .name = "t", .schema = schema, .versions = &.{"1"}, .replayable = true };
        }
        fn hasFilterOverSource(bound: c.Bound) usize {
            var n: usize = 0;
            for (bound.relations) |rel| {
                if (rel.does == .rows and rel.does.rows.filter != null and
                    bound.relations[rel.inputs[0].index()].does == .source)
                {
                    n += 1;
                }
            }
            return n;
        }
        fn hasFilterAbove(bound: c.Bound, tag: std.meta.Tag(@FieldType(c.Bound.Relation, "does"))) bool {
            for (bound.relations) |rel| {
                if (rel.does == .rows and rel.does.rows.filter != null) {
                    var cur = rel.inputs[0];
                    while (true) {
                        const child = bound.relations[cur.index()];
                        if (std.meta.activeTag(child.does) == tag) return true;
                        if (child.does == .rows and child.inputs.len == 1) {
                            cur = child.inputs[0];
                            continue;
                        }
                        break;
                    }
                }
            }
            return false;
        }
    };

    // 1. Pushed onto source: derived GROUP BY, HAVING key-only conjunct, DISTINCT, window PARTITION BY, unbounded ORDER BY.
    for ([_][]const u8{
        "SELECT * FROM (SELECT k, sum(v) AS sv FROM t GROUP BY k) sub WHERE k = 7",
        "SELECT k, sum(v) AS sv FROM t GROUP BY k HAVING k = 7 AND sum(v) > 10",
        "SELECT * FROM (SELECT DISTINCT k, v FROM t) sub WHERE k = 7",
        "SELECT * FROM (SELECT k, v, rank() OVER (PARTITION BY k ORDER BY v) AS rk FROM t) sub WHERE k = 7",
        "SELECT * FROM (SELECT k, sum(v) AS sv FROM t GROUP BY k ORDER BY sv DESC) sub WHERE k = 7",
    }) |sql| {
        var programs: Programs = .{ .arena = aa, .parse = parse };
        const bound = try bind.bind(aa, &programs, .{ .describe = Tbl.desc }, sql, .{});
        try t.expectEqual(@as(usize, 1), Tbl.hasFilterOverSource(bound));
    }

    // 2. UNION ALL pushes filter into BOTH branches' sources.
    {
        var programs: Programs = .{ .arena = aa, .parse = parse };
        const bound = try bind.bind(
            aa,
            &programs,
            .{ .describe = Tbl.desc },
            "SELECT * FROM (SELECT k, v FROM t UNION ALL SELECT k, v FROM t) u WHERE k = 7",
            .{},
        );
        try t.expectEqual(@as(usize, 2), Tbl.hasFilterOverSource(bound));
    }

    // 3. Barriers where filters must NOT push onto source:
    //    - LIMIT in between
    //    - zero-key aggregate (`HAVING false`)
    //    - floating-point group key / PARTITION BY key (`0.0` vs `-0.0` collapse)
    //    - aggregate-only predicate (`sv > 10`)
    //    - non-partition window column (`v = 7` over `PARTITION BY k`)
    //    - failing predicate (`1 // k = 1`)
    //    - shared CTE read twice with different filters
    //    - ROLLUP / CUBE / GROUPING SETS (HAVING and outer WHERE)
    for ([_][]const u8{
        "SELECT * FROM (SELECT k, sum(v) AS sv FROM t GROUP BY k ORDER BY k LIMIT 5) sub WHERE k = 7",
        "SELECT count(*) AS n FROM t HAVING false",
        "SELECT * FROM (SELECT f, count(*) AS n FROM t GROUP BY f) sub WHERE f = 0.0",
        "SELECT * FROM (SELECT f, v, rank() OVER (PARTITION BY f ORDER BY v) AS rk FROM t) sub WHERE f = 0.0",
        "SELECT * FROM (SELECT k, sum(v) AS sv FROM t GROUP BY k) sub WHERE sv > 10",
        "SELECT * FROM (SELECT k, v, rank() OVER (PARTITION BY k ORDER BY v) AS rk FROM t) sub WHERE v = 7",
        "SELECT * FROM (SELECT k, sum(v) AS sv FROM t GROUP BY k) sub WHERE 1 // k = 1",
        "WITH c AS (SELECT k, sum(v) AS sv FROM t GROUP BY k) SELECT k, sv FROM c WHERE k = 1 UNION ALL SELECT k, sv FROM c WHERE k = 2",
        "SELECT k, count(*) AS n FROM t GROUP BY ROLLUP (k) HAVING k IS NULL",
        "SELECT k, count(*) AS n FROM t GROUP BY ROLLUP (k) HAVING k = 7",
        "SELECT k, n FROM (SELECT k, count(*) AS n FROM t GROUP BY ROLLUP (k)) sub WHERE k IS NULL",
        "SELECT k, n FROM (SELECT k, count(*) AS n FROM t GROUP BY ROLLUP (k)) sub WHERE k = 7",
    }) |sql| {
        var programs: Programs = .{ .arena = aa, .parse = parse };
        const bound = try bind.bind(aa, &programs, .{ .describe = Tbl.desc }, sql, .{});
        try t.expectEqual(@as(usize, 0), Tbl.hasFilterOverSource(bound));
    }

    // HAVING split: key conjunct pushes below group, aggregate conjunct stays above group.
    {
        var programs: Programs = .{ .arena = aa, .parse = parse };
        const bound = try bind.bind(aa, &programs, .{ .describe = Tbl.desc }, "SELECT k, sum(v) AS sv FROM t GROUP BY k HAVING k = 7 AND sum(v) > 10", .{});
        try t.expectEqual(@as(usize, 1), Tbl.hasFilterOverSource(bound));
        try t.expect(Tbl.hasFilterAbove(bound, .group));
    }
}

test "plan: OR cuts build Cut.any, keep single-column KeySet where possible, guard canFail, and cap leaves" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const readCuts = struct {
        const schema: c.Schema = &.{
            .{ .name = "a", .meaning = c.Meaning.int64, .nullable = true },
            .{ .name = "b", .meaning = c.Meaning.int64, .nullable = true },
            .{ .name = "tag", .meaning = .text, .nullable = true },
        };
        fn desc(_: ?*anyopaque, _: std.mem.Allocator, name: []const u8) !c.Source {
            return .{ .name = name, .versions = &.{"1"}, .replayable = true, .schema = schema };
        }
        fn of(alloc: std.mem.Allocator, p: *lp.arena_t, sql: []const u8) !c.ReadPlan {
            var programs: Programs = .{ .arena = alloc, .parse = p };
            const bound = try bind.bind(alloc, &programs, .{ .describe = desc }, sql, .{});
            const plan = try choose.choose(alloc, &bound, &programs, .{});
            const att = plan.attempts[0];
            for (att.steps) |st| {
                if (st.op == .read) return st.op.read;
            }
            return error.NoReadStep;
        }
    };

    // 1. Two ranges on one column and NOT BETWEEN install Cut.any with 2 branches.
    inline for ([_][]const u8{
        "SELECT a FROM t WHERE a < 100 OR a > 1000",
        "SELECT a FROM t WHERE a NOT BETWEEN 100 AND 1000",
        "SELECT a FROM t WHERE (a = 1 AND b = 2) OR (a = 3 AND b = 4)",
    }) |sql| {
        const rp = try readCuts.of(aa, parse, sql);
        try t.expectEqual(@as(usize, 1), rp.cuts.len);
        try t.expect(rp.cuts[0] == .any);
        try t.expectEqual(@as(usize, 2), rp.cuts[0].any.len);
        try t.expect(rp.filter != null and rp.filter.?.implied);
    }

    // 2. Single-column `a < 100 OR a IS NULL` and `a = 1 OR a = 2 OR a IS NULL` collapse to a single `.column` cut.
    {
        const rp1 = try readCuts.of(aa, parse, "SELECT a FROM t WHERE a < 100 OR a IS NULL");
        try t.expectEqual(@as(usize, 1), rp1.cuts.len);
        try t.expect(rp1.cuts[0] == .column);
        try t.expect(rp1.cuts[0].column.keep_null);
        try t.expect(rp1.cuts[0].column.set == .range);

        const rp2 = try readCuts.of(aa, parse, "SELECT a FROM t WHERE a = 1 OR a = 2 OR a IS NULL");
        try t.expectEqual(@as(usize, 1), rp2.cuts.len);
        try t.expect(rp2.cuts[0] == .column);
        try t.expect(rp2.cuts[0].column.keep_null);
        try t.expect(rp2.cuts[0].column.set == .keys);
    }

    // 3. Fallible filter (canFail) must NOT install Cut.any or newly collapsed OR IS NULL cuts.
    inline for ([_][]const u8{
        "SELECT a FROM t WHERE (1 // b > 0 AND a = 1) OR b = 2",
        "SELECT a FROM t WHERE 1 // b > 0 AND (a = 1 OR b = 2)",
        "SELECT a FROM t WHERE 1 // b > 0 AND (a = 1 OR a IS NULL)",
        "SELECT a FROM t WHERE 1 // b > 0 AND (a < 0 OR a IS NULL)",
    }) |sql| {
        const rp = try readCuts.of(aa, parse, sql);
        try t.expectEqual(@as(usize, 0), rp.cuts.len);
        try t.expect(rp.filter == null or !rp.filter.?.implied);
    }

    // 4. Unconstrained opaque branch drops the entire Cut.any.
    {
        const rp = try readCuts.of(aa, parse, "SELECT a FROM t WHERE a = 1 OR upper(tag) = 'X'");
        try t.expectEqual(@as(usize, 0), rp.cuts.len);
        try t.expect(rp.filter == null or !rp.filter.?.implied);
    }

    // 5. Over leaf cap (> 64 leaves) drops the entire Cut.any and clears implied.
    {
        var buf: std.ArrayList(u8) = .empty;
        try buf.appendSlice(aa, "SELECT a FROM t WHERE (a = 0 AND b = 0)");
        for (1..40) |i| {
            try buf.appendSlice(aa, try std.fmt.allocPrint(aa, " OR (a = {d} AND b = {d})", .{ i, i }));
        }
        const rp = try readCuts.of(aa, parse, buf.items);
        try t.expectEqual(@as(usize, 0), rp.cuts.len);
        try t.expect(rp.filter == null or !rp.filter.?.implied);
    }
}

test "fanout: groups of the workers' groups are made from those, not from the tables below" {
    for ([_][]const u8{
        "SELECT a, count(DISTINCT b) AS n FROM t GROUP BY a",
        "SELECT t.a, count(DISTINCT t.b) AS n FROM t JOIN far ON t.a = far.a GROUP BY t.a",
        "SELECT t.b, sum(DISTINCT t.a) AS n FROM t LEFT JOIN far ON t.a = far.a GROUP BY t.b ORDER BY n DESC LIMIT 1",
    }) |sql| {
        errdefer std.debug.print("{s}\n", .{sql});
        const ledger = @import("../core/ledger.zig");
        var budget: ledger.SharedBudget = .{ .limit = 16 << 20 };
        var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
        defer std.debug.assert(budget.used.load(.monotonic) == 0);
        var gathered: @import("query.zig").Gather = undefined;
        try gathered.init(&charged, .{ .text = .{ .sql = sql }, .split = "t", .program = "test" }, .{ .describe = describe }, &.{}, null);
        defer gathered.deinit();
        const attempt = gathered.plan.attempts[0];
        try t.expectEqual(gathered.cut.at, attempt.borrowed.?);
        var groups: usize = 0;
        for (attempt.steps) |s| {
            try t.expect(s.op != .read);
            groups += @intFromBool(s.op == .group);
        }
        try t.expectEqual(2, groups);
    }
}

test "fanout borrowed groups run HAVING, windows, order and LIMIT without reading scalar inputs" {
    const drive = @import("drive.zig");
    const json = @import("output/json.zig");
    const Given = struct {
        fn trap(_: ?*anyopaque, _: c.Lease, _: c.Source, _: c.ReadPlan, _: usize, _: []const c.Cut, _: c.Evaluator, _: c.Lent) anyerror!c.Reader {
            return error.UnexpectedFileRead;
        }

        fn gather(_: *const anyopaque, indices: []const usize, _: c.Lease) !c.Tile {
            try t.expectEqualSlices(usize, &.{ 0, 1, 2 }, indices);
            return .{ .columns = &.{
                .{ .data = .{ .int = &.{ 9, 7, 6 } } },
                .{ .data = .{ .int = &.{ 1, 3, 4 } } },
            }, .len = indices.len };
        }
    };
    for ([_]usize{ 0, 1, 3 }, [_][]const u8{
        "[]\n",
        "[{\"a\":6,\"n\":5,\"pos\":2}]\n",
        "[{\"a\":6,\"n\":5,\"pos\":2},{\"a\":7,\"n\":4,\"pos\":1}]\n",
    }) |limit, want| {
        var arena = std.heap.ArenaAllocator.init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const ledger = @import("../core/ledger.zig");
        var budget: ledger.SharedBudget = .{ .limit = 16 << 20 };
        var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
        defer std.debug.assert(budget.used.load(.monotonic) == 0);
        const sql = try std.fmt.allocPrint(a, "SELECT a, count(*)+1 AS n, row_number() OVER (ORDER BY a DESC) AS pos " ++
            "FROM t WHERE a > (SELECT max(k) FROM dim) GROUP BY a HAVING count(*)>1 ORDER BY n DESC LIMIT {d}", .{limit});
        var gathered: @import("query.zig").Gather = undefined;
        try gathered.init(&charged, .{ .text = .{ .sql = sql }, .split = "t", .program = "test" }, .{ .describe = describe }, &.{}, null);
        defer gathered.deinit();
        const bound = gathered.cut.bound;
        try t.expect(bound.scalars.len > 0);
        const id = gathered.cut.at;
        const plan = gathered.plan;
        try t.expectEqual(1, plan.attempts.len);
        const attempt = plan.attempts[0];
        try t.expectEqual(id, attempt.borrowed.?);
        for (attempt.steps) |s| try t.expect(s.op != .read and s.op != .scalar);
        var out = std.Io.Writer.Allocating.init(a);
        var sink = json.Sink.init(bound.relations[bound.root.index()].schema, &out.writer, null);
        var host: drive.Host = .{ .allocator = t.allocator, .open = Given.trap, .start = @import("work.zig").start };
        var run: c.Run = .{ .plan = &plan };
        try t.expectError(error.ProductMissing, drive.run(host, &run, sink.sink()));
        const view: c.GroupTable = .{ .ctx = &bound, .len = 3, .gather = Given.gather };
        host.borrowed = .{ .schema = attempt.steps[0].schema, .product = .{ .groups = view } };
        try t.expectError(error.UnexpectedProduct, drive.run(host, &run, sink.sink()));
        host.borrowed.?.product = .{ .mergeable = .{ .view = view, .state = @ptrCast(&bound) } };
        host.borrowed.?.schema = &.{};
        try t.expectError(error.UnexpectedProduct, drive.run(host, &run, sink.sink()));
        try gathered.finish(host.borrowed.?.product, &out.writer);
        try t.expectEqualStrings(want, out.written());
    }
}

test "plan: rows are counted for the most different values where neither they nor the values fit, unless that can't tell" {
    const Of = struct {
        rows: u64,
        /// At most so many different ones.
        k: ?u64 = null,
        v: ?u64 = null,
        /// The values are between zero and one less than that, and each row group has a dictionary of all keys.
        near: bool = false,

        fn describe_(ctx: ?*anyopaque, a: std.mem.Allocator, _: []const u8) !c.Source {
            const of: *const @This() = @ptrCast(@alignCast(ctx.?));
            var source = keyed("some", 1, &.{ .{ "k", .int64, null }, .{ "v", .int64, null } });
            const own = try a.alloc(c.ColumnFacts, 2);
            own[0] = .{ .distinct_upper = of.k };
            own[1] = .{ .distinct_upper = of.v };
            if (of.near) own[1].bounds = .{ .lo = 0, .hi = @intCast(of.v.? - 1) };
            source.facts.?.rows = of.rows;
            source.facts.?.unpacked = try a.dupe(?u64, &.{ of.rows * 8, of.rows * 8 });
            if (of.near) source.facts.?.dictionaries = try a.dupe(?u64, &.{ of.k.? * 8, null });
            source.facts.?.about = known(own);
            return source;
        }
    };
    const rows = 1_500_000;
    const fits = rows * 32 / 3 * 4; // for groups of all values, in three quarters of the memory
    const First = enum { cells, all, only_all };
    for ([_]struct { Of, ?usize, First }{
        .{ .{ .rows = rows }, fits - 1, .cells },
        .{ .{ .rows = rows }, fits, .all },
        .{ .{ .rows = rows }, null, .all },
        // Each group has more rows than there are values, on average at least.
        .{ .{ .rows = rows, .k = 1000, .v = 1500 }, fits - 1, .cells },
        .{ .{ .rows = rows, .k = 1000, .v = 1499 }, fits - 1, .only_all },
        // Bits for all values of all groups take 12,500 bytes for each of these, and may take a part of the memory.
        .{ .{ .rows = 30_000_000, .k = 1000, .v = 100_000, .near = true }, c.GroupPlan.bits_part * 12_500_000, .all },
        .{ .{ .rows = 30_000_000, .k = 1000, .v = 100_000, .near = true }, c.GroupPlan.bits_part * 12_500_000 - 1, .cells },
        .{ .{ .rows = 30_000_000, .k = 1000, .v = 100_000 }, c.GroupPlan.bits_part * 12_500_000, .cells },
        // So few groups that they have bits for more values than if nobody knew how many there are.
        .{ .{ .rows = 1_000_000, .k = 4, .v = 1_000_000, .near = true }, c.GroupPlan.bits_part * 500_000, .only_all },
    }) |case| for ([_][]const u8{
        "SELECT k, count(DISTINCT v) AS d FROM some GROUP BY k ORDER BY d DESC LIMIT 10",
        "SELECT k, count(DISTINCT v) AS d, count(*) AS n FROM some GROUP BY k ORDER BY d DESC, k LIMIT 10",
    }) |sql| {
        var of, const memory, const first = case;
        errdefer std.debug.print("{any}, {?d}, {s}\n", .{ of, memory, sql });
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
        defer lp.arena_destroy(parse);
        var programs: Programs = .{ .arena = arena.allocator(), .parse = parse };
        const written = try bind.bind(arena.allocator(), &programs, .{ .ctx = &of, .describe = Of.describe_ }, sql, .{});
        const bound = try joins.ordered(arena.allocator(), &programs, written);
        const plan = try choose.choose(arena.allocator(), &bound, &programs, .{ .workers = 2, .memory = memory });
        // With fixed sizes the bits come first, and then all that can be answered without them still is.
        if (of.near) for (plan.attempts[plan.attempts.len - 2 ..], [_]bool{ true, false }) |attempt, bits| {
            try t.expect(attempt.budget.fixed);
            for (attempt.steps) |step| if (step.op == .group) try t.expectEqual(bits, step.op.group.values_within.len > 0);
        };
        var counts: usize = 0;
        for (plan.attempts, 0..) |attempt, i| for (attempt.steps) |step| switch (step.op) {
            .cells => |cells| {
                counts += 1;
                try t.expect(i > 0 or first == .cells);
                try t.expectEqual(1, cells.keys.len); // not the value, by which the rows may be grouped first
                try t.expectEqual(of.v orelse std.math.maxInt(u64), cells.values.?);
                try t.expect(cells.how == .in_cells and cells.must_repeat);
            },
            .group => |group| {
                try t.expectEqual(null, group.few);
                if (i == 0) try t.expectEqual(first == .cells, group.only != null);
                const only = group.only orelse continue;
                try t.expectEqual(c.Total{ .keep = .count, .arg = group.totals[only.total].arg, .distinct = .int }, group.totals[only.total]);
                try t.expectEqual(.open, only.ties);
            },
            else => {},
        };
        try t.expectEqual(first == .only_all, counts == 0);
    };
}

test "plan: grammar forms, digit separators, HAVING literals, and string-literal case in group keys" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(128 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    // 1. Grammar forms: //, TRY_CAST, POSITION(... IN ...), EXTRACT(... FROM ...), SUBSTRING(... FROM/FOR ...),
    //    and keyword names without `(` stay column names.
    for ([_][2][]const u8{
        .{ "SELECT a // 7 AS q FROM t", "SELECT a // 7 AS q FROM t" },
        .{ "SELECT position('a' IN b) AS p FROM t", "SELECT strpos(b, 'a') AS p FROM t" },
        .{ "SELECT substring(b FROM 2 FOR 3) AS s FROM t", "SELECT substring(b, 2, 3) AS s FROM t" },
        .{ "SELECT substring(b FROM 2) AS s FROM t", "SELECT substring(b, 2) AS s FROM t" },
        .{ "SELECT substring(b FOR 4) AS s FROM t", "SELECT substring(b, 1, 4) AS s FROM t" },
        .{ "SELECT TRY_CAST(a + 1 AS DOUBLE) AS y FROM t", "SELECT try_cast(a + 1 AS DOUBLE) AS y FROM t" },
        .{ "SELECT a FROM t WHERE a < 1_000", "SELECT a FROM t WHERE a < 1000" },
        .{ "SELECT a FROM t WHERE d < 1_0.5 AND d < 1_000e1_0 AND d > .5_5", "SELECT a FROM t WHERE d < 10.5 AND d < 1000e10 AND d > .55" },
    }) |pair| {
        errdefer std.debug.print("pair: {s}\n", .{pair[0]});
        try expect(pair[0], .{}, try explained(a, parse, pair[1], .{}));
    }
    // Malformed grammar forms and misplaced digit separators fail cleanly without printing to stderr.
    for ([_][]const u8{
        "SELECT a // FROM t",
        "SELECT // 2 FROM t",
        "SELECT try_cast(a) FROM t",
        "SELECT a / / 2 FROM t",
        "SELECT position(b) FROM t",
        "SELECT position('a', b) FROM t",
        "SELECT extract(a) FROM t",
        "SELECT substring(b FROM) FROM t",
        "SELECT a FROM t WHERE a < 1__0",
        "SELECT a FROM t WHERE a < 1_",
        "SELECT a FROM t WHERE a < 1_.5",
        "SELECT a FROM t WHERE a < 1._5",
        "SELECT a FROM t WHERE a < 0x1_F",
    }) |sql| {
        errdefer std.debug.print("expected SqlParseError for: {s}\n", .{sql});
        _ = try refusal(sql, error.SqlParseError);
    }
    // Grammar form keywords without `(` remain plain column names.
    {
        const Kw = struct {
            const fields = [_]c.Field{
                .{ .name = "position", .meaning = c.Meaning.int64 },
                .{ .name = "extract", .meaning = c.Meaning.int64 },
                .{ .name = "substring", .meaning = c.Meaning.int64 },
                .{ .name = "try_cast", .meaning = c.Meaning.int64 },
            };
            fn desc(_: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
                return .{ .name = "kw", .schema = &fields, .versions = &.{"1"}, .replayable = true };
            }
        };
        var p_kw: Programs = .{ .arena = a, .parse = parse };
        const b_kw = try bind.bind(a, &p_kw, .{ .describe = Kw.desc }, "SELECT position, extract, substring, try_cast FROM kw WHERE position = 1", .{});
        try t.expectEqual(@as(usize, 4), b_kw.relations[b_kw.root.index()].schema.len);
    }

    // 2. Constant integer expressions keep DuckDB's width, a signed one after its sign.
    {
        const scratch: c.Lease = .{ .allocator = a, .bytes = 1 << 20 };
        const cell = [_]i64{0};
        const tile: c.Tile = .{ .len = 1, .columns = &.{.{ .data = .{ .int = &cell } }} };
        for ([_][]const u8{
            "SELECT -2147483648 - 1 AS v FROM t",
            "SELECT 2147483647 + 1 AS v FROM t",
            "SELECT -9223372036854775808 - 1 AS v FROM t",
            "SELECT 9223372036854775807 + 1 AS v FROM t",
            "SELECT 3037000500 * 3037000500 AS v FROM t",
            "SELECT 170141183460469231731687303715884105727 + 1 AS v FROM t",
        }) |sql| {
            errdefer std.debug.print("expected overflow for: {s}\n", .{sql});
            var diag: Diag = .{};
            var p: Programs = .{ .arena = a, .parse = parse, .diag = &diag };
            const bound = bind.bind(a, &p, .{ .describe = describe }, sql, .{}) catch continue;
            const pid = bound.relations[bound.root.index()].does.rows.project.?[0];
            if (p.evaluator().eval(pid, tile, scratch)) |_| return error.TestExpectedError else |_| {}
        }
        for ([_][]const u8{
            "SELECT -2147483647 - 1 AS v FROM t",
            "SELECT 2147483648 - 1 AS v FROM t",
            "SELECT -9223372036854775807 - 1 AS v FROM t",
            "SELECT 9223372036854775808 - 1 AS v FROM t",
            "SELECT -2147483648 AS v FROM t",
        }) |sql| {
            errdefer std.debug.print("expected success for: {s}\n", .{sql});
            var p: Programs = .{ .arena = a, .parse = parse };
            const bound = try bind.bind(a, &p, .{ .describe = describe }, sql, .{});
            const pid = bound.relations[bound.root.index()].does.rows.project.?[0];
            _ = try p.evaluator().eval(pid, tile, scratch);
        }
    }

    // 3. Regression: a HAVING literal operand is a literal value, never a SELECT column position.
    for ([_][]const u8{
        "SELECT b, count(*) AS c FROM t GROUP BY b HAVING 1 BETWEEN 2 AND 3",
        "SELECT b, count(*) AS c FROM t GROUP BY b HAVING 1 IN (2, 3)",
        "SELECT b, count(*) AS c FROM t GROUP BY b HAVING 9 IS NULL",
    }) |sql| {
        var p: Programs = .{ .arena = a, .parse = parse };
        const bound = try bind.bind(a, &p, .{ .describe = describe }, sql, .{});
        // `b` (col 0, text) must not be compared as an integer position — the HAVING binds against the integer literal.
        try t.expectEqual(@as(usize, 2), bound.relations[bound.root.index()].schema.len);
    }

    // 3. String-literal case distinguishes GROUP BY / DISTINCT expressions, while SQL keyword/column case folds.
    {
        var p_diff: Programs = .{ .arena = a, .parse = parse };
        const b_diff = try bind.bind(a, &p_diff, .{ .describe = describe }, "SELECT DISTINCT CASE WHEN a = 1 THEN 'a' ELSE 'a' END AS x, CASE WHEN a = 1 THEN 'a' ELSE 'A' END AS y FROM t", .{});
        var keys_diff: usize = 0;
        for (b_diff.relations) |rel| if (rel.does == .group) {
            keys_diff = rel.does.group.keys.len;
        };
        try t.expectEqual(@as(usize, 2), keys_diff);

        var p_same: Programs = .{ .arena = a, .parse = parse };
        const b_same = try bind.bind(a, &p_same, .{ .describe = describe }, "SELECT DISTINCT CASE WHEN a = 1 THEN 'a' END AS x, case when A = 1 then 'a' end AS y FROM t", .{});
        var keys_same: usize = 0;
        for (b_same.relations) |rel| if (rel.does == .group) {
            keys_same = rel.does.group.keys.len;
        };
        try t.expectEqual(@as(usize, 1), keys_same);
    }
}

test "regression: deep expression chains bind or refuse without overflowing a small stack" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "thread stack-size hints do not set distinct Windows reservation sizes");
    const builtin = @import("builtin");
    if (!builtin.link_libc or (builtin.os.tag != .linux and !builtin.os.tag.isDarwin())) return error.SkipZigTest;
    const Runner = struct {
        shape: usize,
        depth: usize,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
            defer arena.deinit();
            const la = arena.allocator();
            const head = [_][]const u8{
                "SELECT count(*) AS n FROM t WHERE a < 1",
                "SELECT count(*) AS n FROM t WHERE a = 1",
                "SELECT count(*) AS n FROM t WHERE a < 1",
                "SELECT 1",
                "SELECT count(*) AS n FROM t WHERE b",
            };
            const link = [_][]const u8{ " + 1", " OR a = 1", " + a", " + 1", " COLLATE nocase" };
            const tail = [_][]const u8{ "", "", "", " AS x FROM t", " = 'a'" };
            var sql: std.ArrayList(u8) = .empty;
            sql.appendSlice(la, head[self.shape]) catch |e| {
                self.err = e;
                return;
            };
            for (0..self.depth) |_| sql.appendSlice(la, link[self.shape]) catch |e| {
                self.err = e;
                return;
            };
            sql.appendSlice(la, tail[self.shape]) catch |e| {
                self.err = e;
                return;
            };
            const lp_a = lp.arena_create(16 * 1024 * 1024) orelse {
                self.err = error.OutOfMemory;
                return;
            };
            defer lp.arena_destroy(lp_a);
            var p: Programs = .{ .arena = la, .parse = lp_a };
            _ = bind.bind(la, &p, .{ .describe = describe }, sql.items, .{ .limits = .{ .max_expression_depth = std.math.maxInt(u32) } }) catch |e| switch (e) {
                error.ExpressionTooDeep, error.FilterTooDeep, error.QueryTooDeep => {},
                error.UnexpectedChar, error.UnsupportedQuery, error.UnsupportedSyntax => if (self.shape != 4) {
                    self.err = e;
                },
                else => self.err = e,
            };
        }
    };
    const depth: usize = if (builtin.mode == .debug) 3_000 else 40_000;
    for (0..5) |shape| {
        var r: Runner = .{ .shape = shape, .depth = depth };
        const th = try std.Thread.spawn(.{ .stack_size = 8 << 20 }, Runner.run, .{&r});
        th.join();
        if (r.err) |e| return e;
    }
}

test "plan: reused window expressions are hoisted before window so unused inputs drop" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    // 1. ORDER BY, PARTITION BY, window arg, derived SELECT expr, and two windows sharing an expression all drop `b`.
    for ([_]struct { []const u8, []const u8 }{
        .{
            "SELECT a, strlen(b) AS n, row_number() OVER (PARTITION BY a ORDER BY strlen(b)) AS r FROM t",
            "row_number over partition by a order by strlen(b) asc nulls last; keeps a, strlen(b)\n",
        },
        .{
            "SELECT a, strlen(b) AS n, row_number() OVER (PARTITION BY strlen(b) ORDER BY d) AS r FROM t",
            "row_number over partition by strlen(b) order by d asc nulls last; keeps a, strlen(b)\n",
        },
        .{
            "SELECT a, strlen(b) AS n, sum(strlen(b)) OVER (PARTITION BY a) AS s FROM t",
            "sum(strlen(b)) over partition by a; keeps a, strlen(b)\n",
        },
        .{
            "SELECT a, 1 + strlen(b) AS n FROM t QUALIFY row_number() OVER (PARTITION BY a ORDER BY strlen(b)) <= 1",
            "row_number over partition by a order by strlen(b) asc nulls last; keeps a, strlen(b)\n",
        },
        .{
            "SELECT a, row_number() OVER (PARTITION BY a ORDER BY strlen(b), d) AS r1, " ++
                "row_number() OVER (PARTITION BY f ORDER BY strlen(b)) AS r2 FROM t",
            "row_number over partition by a order by strlen(b) asc nulls last, d asc nulls last; keeps a, f, strlen(b)\n" ++
                "row_number over partition by f order by strlen(b) asc nulls last; keeps a, row_number\n",
        },
    }) |case| try expectWindows(case[0], case[1]);

    // 2. Inline QUALIFY cosine_distance and cosine_similarity DESC drop both embedding columns from window.kept and compute once.
    const Vecs = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
            return .{ .name = "vecs", .versions = &.{"1"}, .replayable = true, .schema = &.{
                .{ .name = "id", .meaning = .int64 },
                .{ .name = "emb", .meaning = .{ .float_list = .f32 }, .nullable = true },
            } };
        }
    };
    for ([_][2][]const u8{
        .{
            "cosine_distance",
            "SELECT q.id, d.id AS did, cosine_distance(q.emb, d.emb) AS dist " ++
                "FROM vecs q CROSS JOIN vecs d " ++
                "QUALIFY row_number() OVER (PARTITION BY q.id ORDER BY cosine_distance(q.emb, d.emb)) <= 2",
        },
        .{
            "cosine_similarity",
            "SELECT q.id, d.id AS did, cosine_similarity(q.emb, d.emb) AS sim " ++
                "FROM vecs q CROSS JOIN vecs d " ++
                "QUALIFY row_number() OVER (PARTITION BY q.id ORDER BY cosine_similarity(q.emb, d.emb) DESC) <= 2",
        },
    }) |case| {
        var programs: Programs = .{ .arena = a, .parse = parse };
        const bound = try bind.bind(a, &programs, .{ .describe = Vecs.describe }, case[1], .{});
        var saw_window = false;
        var dist_progs: usize = 0;
        for (bound.relations) |rel| switch (rel.does) {
            .window => |w| {
                saw_window = true;
                for (rel.schema[0..w.kept.len]) |field| try t.expect(field.meaning != .float_list);
            },
            .rows => |rp| if (rp.project) |proj| for (proj) |pid| {
                if (programs.of(pid).does == .value and
                    std.mem.indexOf(u8, programs.of(pid).field.name, case[0]) != null)
                {
                    dist_progs += 1;
                }
            },
            else => {},
        };
        try t.expect(saw_window);
        try t.expectEqual(@as(usize, 1), dist_progs);
    }

    // 3. Guards: column-only, non-reused, byte-lane output, and numeric-only expressions add no pre-window projection.
    for ([_][]const u8{
        "SELECT b, row_number() OVER (PARTITION BY b ORDER BY d) AS r FROM t",
        "SELECT a, row_number() OVER (PARTITION BY b ORDER BY a + d) AS r FROM t",
        "SELECT a, lower(b) AS n, row_number() OVER (PARTITION BY lower(b) ORDER BY d) AS r FROM t",
        "SELECT a, b || b AS u FROM t QUALIFY row_number() OVER (PARTITION BY a ORDER BY b || b) <= 1",
        "SELECT a, a + d AS s, row_number() OVER (PARTITION BY a ORDER BY a + d) AS r FROM t",
    }) |sql| {
        var programs: Programs = .{ .arena = a, .parse = parse };
        const bound = try bind.bind(a, &programs, .{ .describe = describe }, sql, .{});
        for (bound.relations) |rel| if (rel.does == .window) {
            try t.expectEqual(c.RelationId.of(0), rel.inputs[0]);
        };
    }

    // 4. Guards: literal and GROUP BY from_agg mixing a wide input must not be hoisted.
    for ([_][]const u8{
        "SELECT round(d, 1) AS r, row_number() OVER (ORDER BY 1) AS rn FROM t",
        "SELECT b, round(strlen(min(b)) + sum(a), -1) AS r, " ++
            "row_number() OVER (ORDER BY strlen(min(b)) + sum(a)) AS rn FROM t GROUP BY b",
    }) |sql| {
        var programs: Programs = .{ .arena = a, .parse = parse };
        _ = try bind.bind(a, &programs, .{ .describe = describe }, sql, .{});
    }

    // 5. Guard: FLOAT arithmetic stays unhoisted so comparison and CAST-to-text refusals still fire.
    const Flt = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
            return .{ .name = "flt", .versions = &.{"1"}, .replayable = true, .schema = &.{
                .{ .name = "id", .meaning = .int64 },
                .{ .name = "f", .meaning = c.Meaning.float32 },
                .{ .name = "h", .meaning = c.Meaning.float32 },
                .{ .name = "txt", .meaning = .text },
            } };
        }
    };
    for ([_]struct { []const u8, anyerror }{
        .{
            "SELECT sum(c) FROM (SELECT CASE WHEN f + h <= 14.699999809265137 THEN 1 ELSE 0 END AS c, " ++
                "row_number() OVER (ORDER BY f + h, id) AS w FROM flt) z",
            error.FloatArithmeticComparison,
        },
        .{
            "SELECT CAST(f + h AS VARCHAR) AS x, row_number() OVER (ORDER BY f + h, id) AS w FROM flt",
            error.TypeMismatch,
        },
        .{
            "SELECT id, row_number() OVER (ORDER BY f + h, id) AS w FROM flt QUALIFY f + h <= 14.699999809265137",
            error.FloatArithmeticComparison,
        },
        .{
            "SELECT sum(c) FROM (SELECT CASE WHEN f + strlen(txt) <= 15.300000190734863 THEN 1 ELSE 0 END AS c, " ++
                "row_number() OVER (ORDER BY f + strlen(txt), id) AS w FROM flt) z",
            error.FloatArithmeticComparison,
        },
        .{
            "SELECT CAST(f + strlen(txt) AS VARCHAR) AS x, " ++
                "row_number() OVER (ORDER BY f + strlen(txt), id) AS w FROM flt",
            error.TypeMismatch,
        },
        .{
            "SELECT CAST(f + CAST(strlen(txt) AS DOUBLE) AS VARCHAR) AS x, " ++
                "row_number() OVER (ORDER BY f + CAST(strlen(txt) AS DOUBLE), id) AS w FROM flt",
            error.TypeMismatch,
        },
        .{
            "SELECT id, row_number() OVER (ORDER BY f + strlen(txt), id) AS w FROM flt " ++
                "QUALIFY f + strlen(txt) <= 15.300000190734863",
            error.FloatArithmeticComparison,
        },
        .{
            "SELECT id, (SELECT f + h FROM flt LIMIT 1) + strlen(txt) AS s FROM flt " ++
                "QUALIFY row_number() OVER (ORDER BY s, id) <= 2 AND s <= 20.0",
            error.FloatArithmeticComparison,
        },
    }) |case| {
        var programs: Programs = .{ .arena = a, .parse = parse };
        try t.expectError(case[1], bind.bind(a, &programs, .{ .describe = Flt.describe }, case[0], .{}));
    }
}

test "plan: cosine_similarity DESC LIMIT uses the same late-reading plan as cosine_distance LIMIT, and isnan cuts safely" {
    const joins_mod = @import("meaning/joins.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const parse = lp.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);

    const Emb = struct {
        fn describe(_: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
            return .{
                .name = "emb",
                .versions = &.{"1"},
                .replayable = true,
                .facts = .{
                    .rows = 100_000,
                    .segments = 4,
                    .unpacked = &.{ 800_000, 12_000_000, 64_000_000 },
                },
                .schema = &.{
                    .{ .name = "id", .meaning = .int64 },
                    .{ .name = "body", .meaning = .text, .nullable = true },
                    .{ .name = "v", .meaning = .{ .float_list = .f32 }, .nullable = true },
                },
            };
        }
    };
    const queries = [_][]const u8{
        "SELECT id, body, cosine_distance(v, [0.1, 0.2, 0.3]) AS score FROM emb ORDER BY score LIMIT 10",
        "SELECT id, body, cosine_similarity(v, [0.1, 0.2, 0.3]) AS score FROM emb ORDER BY score DESC LIMIT 10",
    };
    var plans: [2][]const u8 = undefined;
    for (queries, &plans) |sql, *dst| {
        var programs: Programs = .{ .arena = a, .parse = parse };
        const raw = try bind.bind(a, &programs, .{ .describe = Emb.describe }, sql, .{});
        const bound = try joins_mod.ordered(a, &programs, raw);
        var out: std.Io.Writer.Allocating = .init(a);
        const explain: Explain = .{ .out = &out.writer, .programs = &programs };
        try explain.planned(try choose.choose(a, &bound, &programs, .{}));
        dst.* = out.written();
    }
    // Plans differ only in the function name and asc/desc direction; late-reading of `body` is identical.
    try t.expect(std.mem.indexOf(u8, plans[0], "rows only as found in [") != null);
    try t.expect(std.mem.indexOf(u8, plans[1], "rows only as found in [") != null);
    const norm0 = try std.mem.replaceOwned(u8, a, plans[0], "cosine_distance", "F");
    const norm1a = try std.mem.replaceOwned(u8, a, plans[1], "cosine_similarity", "F");
    const norm1 = try std.mem.replaceOwned(u8, a, norm1a, " desc ", " asc ");
    try t.expectEqualStrings(norm0, norm1);

    // WHERE isnan(d) cuts with d = nan; WHERE NOT isnan(d) keeps non-null rows without bypassing the filter.
    const pos = try explained(a, parse, "SELECT a FROM t WHERE isnan(d)", .{});
    try t.expect(std.mem.indexOf(u8, pos, "d = nan") != null);
    const neg = try explained(a, parse, "SELECT a FROM t WHERE NOT isnan(d)", .{});
    try t.expect(std.mem.indexOf(u8, neg, "d is not null") != null);
    try t.expect(std.mem.indexOf(u8, neg, "the filter asks no more than this") == null);
}
