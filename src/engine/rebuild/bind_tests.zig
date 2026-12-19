//! Bind the seven-query family to plans. Files come from Runtime's sources.zig.

const std = @import("std");
const bind = @import("bind.zig");
const plan = @import("plan.zig");
const sources = @import("sources.zig");
const schema = @import("../../core/schema.zig");
const ast = @import("../../core/expr/ast.zig");
const agg = @import("../../core/expr/agg.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const bound_key = @import("../../core/join/bound_key.zig");
const scan = @import("../../core/scan.zig");
const result_program = @import("../../core/result_program.zig");
const testing = std.testing;

const testdata = "src/engine/rebuild/testdata";

const returns_netted =
    \\WITH s AS (SELECT ss_store_sk AS k, ss_sold_date_sk AS d, ss_ext_sales_price AS sale, CAST(0 AS DECIMAL(7,2)) AS ret FROM 'store_sales.parquet' UNION ALL SELECT sr_store_sk AS k, sr_returned_date_sk AS d, CAST(0 AS DECIMAL(7,2)) AS sale, sr_return_amt AS ret FROM 'store_returns.parquet') SELECT st.s_store_id, sum(s.sale) AS sales, sum(s.ret) AS returned, sum(s.sale - s.ret) AS net FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk JOIN 'store.parquet' st ON s.k = st.s_store_sk WHERE dd.d_year = 2000 AND dd.d_moy = 8 GROUP BY st.s_store_id ORDER BY st.s_store_id LIMIT 100
;

fn resolveSql(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var out = sql;
    inline for (.{ "store_sales", "store_returns", "web_sales", "catalog_sales", "date_dim", "item", "store" }) |name| {
        out = try std.mem.replaceOwned(u8, a, out, "'" ++ name ++ ".parquet'", "'" ++ testdata ++ "/" ++ name ++ ".parquet'");
    }
    return out;
}

fn bindFamily(arena: std.mem.Allocator, sql: []const u8, files: *sources.Sources, counts: *bind.Counts) !plan.Plan {
    var why: ?bind.Decline = null;
    const resolved = try resolveSql(arena, sql);
    return bind.bindPlan(arena, resolved, files.interface(), &why, counts) catch |err| {
        if (err == error.RebuildDeclined) std.debug.print("declined {s}\n", .{@tagName(why.?)});
        return err;
    };
}

test "rebuild bind: returns_netted prints the A5 plan" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    const p = try bindFamily(arena.allocator(), returns_netted, &files, &counts);
    try testing.expectEqual(@as(usize, 1), counts.parses);
    try testing.expectEqual(@as(usize, 4), files.interface().file_opens());
    try testing.expectEqual(@as(usize, 4), files.interface().footer_reads());

    var buf: std.Io.Writer.Allocating = .init(testing.allocator);
    defer buf.deinit();
    try printPlan(&p, &buf.writer, files.interface(), arena.allocator());
    const got = buf.written();
    const want =
        \\relations
        \\  s   (Rel 0, fact)  names k, d, sale, ret   types BIGINT, BIGINT, DECIMAL(7,2), DECIMAL(7,2)
        \\      arm 0  store_sales.parquet    leaf ss_store_sk, leaf ss_sold_date_sk, leaf ss_ext_sales_price, constant 0.00
        \\      arm 1  store_returns.parquet    leaf sr_store_sk, leaf sr_returned_date_sk, constant 0.00, leaf sr_return_amt
        \\  dd   (Rel 1)  names d_date_sk, d_year, d_moy   types BIGINT, BIGINT, BIGINT
        \\      one arm, date_dim.parquet    leaf d_date_sk, leaf d_year, leaf d_moy   filter d_year = 2000 AND d_moy = 8
        \\  st   (Rel 2)  names s_store_sk, s_store_id   types BIGINT, VARCHAR
        \\      one arm, store.parquet    leaf s_store_sk, leaf s_store_id
        \\joins  s.d = dd.d_date_sk (selective), s.k = st.s_store_sk (selective); BIGINT, op .column
        \\group  st.s_store_id (VARCHAR)
        \\aggs   sum(s.sale), sum(s.ret), sum(s.sale - s.ret)      inner type DECIMAL(8,2)
        \\outputs s_store_id VARCHAR, sales DECIMAL(38,2), returned DECIMAL(38,2), net DECIMAL(38,2)
        \\order  s_store_id ascending; limit 100; order_total = true
        \\
    ;
    try testing.expectEqualStrings(want, got);
}

const family = [_]struct { name: []const u8, sql: []const u8 }{
    .{ .name = "ds5_two_arms", .sql = "WITH s AS (SELECT ss_sold_date_sk AS d, ss_store_sk AS k, CAST(ss_ext_sales_price AS DECIMAL(12,4)) AS v FROM 'store_sales.parquet' UNION ALL SELECT ws_sold_date_sk, ws_web_site_sk, CAST(ws_ext_sales_price AS DECIMAL(12,4)) FROM 'web_sales.parquet') SELECT s.k, sum(s.v) AS total, avg(s.v) * 2 AS twice_avg, count(*) AS n FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk WHERE dd.d_year = 2000 AND dd.d_moy = 8 GROUP BY s.k ORDER BY total DESC, s.k LIMIT 20" },
    .{ .name = "empty_arm_sets_type", .sql = "WITH s AS (SELECT ss_sold_date_sk AS d, ss_net_profit AS v FROM 'store_sales.parquet' UNION ALL SELECT ws_sold_date_sk AS d, ws_net_profit AS v FROM 'web_sales.parquet' WHERE ws_item_sk < 0) SELECT dd.d_moy, sum(s.v) AS total, avg(s.v) AS mean, min(s.v) AS lo FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk WHERE dd.d_year = 2001 GROUP BY dd.d_moy ORDER BY dd.d_moy" },
    .{ .name = "three_arms_tag", .sql = "WITH s AS (SELECT 'store' AS ch, ss_sold_date_sk AS d, ss_ext_sales_price AS v FROM 'store_sales.parquet' WHERE ss_quantity > 50 UNION ALL SELECT 'web' AS ch, ws_sold_date_sk AS d, ws_ext_sales_price AS v FROM 'web_sales.parquet' WHERE ws_quantity > 50 UNION ALL SELECT 'catalog' AS ch, cs_sold_date_sk AS d, cs_ext_sales_price AS v FROM 'catalog_sales.parquet' WHERE cs_quantity > 50) SELECT s.ch, dd.d_qoy, sum(s.v) AS total, sum(s.v) / count(*) AS per_row FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk WHERE dd.d_year = 1999 GROUP BY s.ch, dd.d_qoy ORDER BY s.ch, dd.d_qoy" },
    .{ .name = "two_joins_having", .sql = "WITH s AS (SELECT ss_sold_date_sk AS d, ss_item_sk AS i, ss_net_paid AS v FROM 'store_sales.parquet' UNION ALL SELECT ws_sold_date_sk, ws_item_sk, ws_net_paid FROM 'web_sales.parquet') SELECT it.i_category, sum(s.v) AS total, avg(s.v) AS mean FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk JOIN 'item.parquet' it ON s.i = it.i_item_sk WHERE dd.d_year = 2000 AND dd.d_moy = 12 AND it.i_current_price > 50 GROUP BY it.i_category HAVING sum(s.v) > 1000 ORDER BY total DESC" },
    .{ .name = "no_rows", .sql = "WITH s AS (SELECT ss_sold_date_sk AS d, ss_net_paid AS v FROM 'store_sales.parquet' UNION ALL SELECT ws_sold_date_sk, ws_net_paid FROM 'web_sales.parquet') SELECT sum(s.v) AS total, avg(s.v) + 1 AS mean1, count(*) AS n FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk WHERE dd.d_year = 1776" },
    .{ .name = "int_widens", .sql = "WITH s AS (SELECT ss_sold_date_sk AS d, ss_quantity AS v FROM 'store_sales.parquet' WHERE ss_item_sk < 0 UNION ALL SELECT ws_sold_date_sk, CAST(ws_quantity AS BIGINT) FROM 'web_sales.parquet') SELECT dd.d_moy, sum(s.v) AS total, max(s.v) AS hi, count(*) AS n FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk WHERE dd.d_year = 2001 GROUP BY dd.d_moy ORDER BY dd.d_moy" },
};

const family_want = [_][]const u8{
    \\relations
    \\  s   (Rel 0, fact)  names d, k, v   types BIGINT, BIGINT, DECIMAL(12,4)
    \\      arm 0  store_sales.parquet    leaf ss_sold_date_sk, leaf ss_store_sk, cast leaf ss_ext_sales_price to DECIMAL(12,4)
    \\      arm 1  web_sales.parquet    leaf ws_sold_date_sk, leaf ws_web_site_sk, cast leaf ws_ext_sales_price to DECIMAL(12,4)
    \\  dd   (Rel 1)  names d_date_sk, d_year, d_moy   types BIGINT, BIGINT, BIGINT
    \\      one arm, date_dim.parquet    leaf d_date_sk, leaf d_year, leaf d_moy   filter d_year = 2000 AND d_moy = 8
    \\joins  s.d = dd.d_date_sk (selective); BIGINT, op .column
    \\group  s.k (BIGINT)
    \\aggs   sum(s.v), count(*), avg(s.v)
    \\outputs k BIGINT, total DECIMAL(38,4), twice_avg DECIMAL(18,8), n BIGINT
    \\order  total descending, k ascending; limit 20; order_total = true
    \\
    ,
    \\relations
    \\  s   (Rel 0, fact)  names d, v   types BIGINT, DECIMAL(7,2)
    \\      arm 0  store_sales.parquet    leaf ss_sold_date_sk, leaf ss_net_profit
    \\      arm 1  web_sales.parquet    leaf ws_sold_date_sk, leaf ws_net_profit   filter ws_item_sk < 0
    \\  dd   (Rel 1)  names d_date_sk, d_year, d_moy   types BIGINT, BIGINT, BIGINT
    \\      one arm, date_dim.parquet    leaf d_date_sk, leaf d_year, leaf d_moy   filter d_year = 2001
    \\joins  s.d = dd.d_date_sk (selective); BIGINT, op .column
    \\group  dd.d_moy (BIGINT)
    \\aggs   sum(s.v), avg(s.v), min(s.v)
    \\outputs d_moy BIGINT, total DECIMAL(38,2), mean DECIMAL(11,6), lo DECIMAL(7,2)
    \\order  d_moy ascending; order_total = true
    \\
    ,
    \\relations
    \\  s   (Rel 0, fact)  names ch, d, v   types VARCHAR, BIGINT, DECIMAL(7,2)
    \\      arm 0  store_sales.parquet    constant 'store', leaf ss_sold_date_sk, leaf ss_ext_sales_price   filter ss_quantity > 50
    \\      arm 1  web_sales.parquet    constant 'web', leaf ws_sold_date_sk, leaf ws_ext_sales_price   filter ws_quantity > 50
    \\      arm 2  catalog_sales.parquet    constant 'catalog', leaf cs_sold_date_sk, leaf cs_ext_sales_price   filter cs_quantity > 50
    \\  dd   (Rel 1)  names d_date_sk, d_year, d_qoy   types BIGINT, BIGINT, BIGINT
    \\      one arm, date_dim.parquet    leaf d_date_sk, leaf d_year, leaf d_qoy   filter d_year = 1999
    \\joins  s.d = dd.d_date_sk (selective); BIGINT, op .column
    \\group  s.ch (VARCHAR), dd.d_qoy (BIGINT)
    \\aggs   sum(s.v), sum(s.v), count(*)
    \\outputs ch VARCHAR, d_qoy BIGINT, total DECIMAL(38,2), per_row DOUBLE
    \\order  ch ascending, d_qoy ascending; order_total = true
    \\
    ,
    \\relations
    \\  s   (Rel 0, fact)  names d, i, v   types BIGINT, BIGINT, DECIMAL(7,2)
    \\      arm 0  store_sales.parquet    leaf ss_sold_date_sk, leaf ss_item_sk, leaf ss_net_paid
    \\      arm 1  web_sales.parquet    leaf ws_sold_date_sk, leaf ws_item_sk, leaf ws_net_paid
    \\  dd   (Rel 1)  names d_date_sk, d_year, d_moy   types BIGINT, BIGINT, BIGINT
    \\      one arm, date_dim.parquet    leaf d_date_sk, leaf d_year, leaf d_moy   filter d_year = 2000 AND d_moy = 12
    \\  it   (Rel 2)  names i_item_sk, i_current_price, i_category   types BIGINT, DECIMAL(7,2), VARCHAR
    \\      one arm, item.parquet    leaf i_item_sk, leaf i_current_price, leaf i_category   filter i_current_price > 5000
    \\joins  s.d = dd.d_date_sk (selective), s.i = it.i_item_sk (selective); BIGINT, op .column
    \\group  it.i_category (VARCHAR)
    \\aggs   sum(s.v), avg(s.v)
    \\outputs i_category VARCHAR, total DECIMAL(38,2), mean DECIMAL(11,6)
    \\order  total descending; order_total = false
    \\having col1 gt 1000
    \\
    ,
    \\relations
    \\  s   (Rel 0, fact)  names d, v   types BIGINT, DECIMAL(7,2)
    \\      arm 0  store_sales.parquet    leaf ss_sold_date_sk, leaf ss_net_paid
    \\      arm 1  web_sales.parquet    leaf ws_sold_date_sk, leaf ws_net_paid
    \\  dd   (Rel 1)  names d_date_sk, d_year   types BIGINT, BIGINT
    \\      one arm, date_dim.parquet    leaf d_date_sk, leaf d_year   filter d_year = 1776
    \\joins  s.d = dd.d_date_sk (selective); BIGINT, op .column
    \\group  (none)
    \\aggs   sum(s.v), count(*), avg(s.v)
    \\outputs total DECIMAL(38,2), mean1 DECIMAL(17,6), n BIGINT
    \\order  (none); order_total = false
    \\
    ,
    \\relations
    \\  s   (Rel 0, fact)  names d, v   types BIGINT, BIGINT
    \\      arm 0  store_sales.parquet    leaf ss_sold_date_sk, leaf ss_quantity   filter ss_item_sk < 0
    \\      arm 1  web_sales.parquet    leaf ws_sold_date_sk, cast leaf ws_quantity to BIGINT
    \\  dd   (Rel 1)  names d_date_sk, d_year, d_moy   types BIGINT, BIGINT, BIGINT
    \\      one arm, date_dim.parquet    leaf d_date_sk, leaf d_year, leaf d_moy   filter d_year = 2001
    \\joins  s.d = dd.d_date_sk (selective); BIGINT, op .column
    \\group  dd.d_moy (BIGINT)
    \\aggs   sum(s.v), max(s.v), count(*)
    \\outputs d_moy BIGINT, total BIGINT, hi BIGINT, n BIGINT
    \\order  d_moy ascending; order_total = true
    \\
    ,
};

test "rebuild bind: the other six print their plans" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    for (family, family_want) |q, want| {
        var files: sources.Sources = .{ .arena = arena.allocator() };
        defer files.deinit();
        var counts: bind.Counts = .{};
        const p = try bindFamily(arena.allocator(), q.sql, &files, &counts);
        try testing.expectEqual(@as(usize, 1), counts.parses);
        try testing.expectEqual(files.file_opens, files.footer_reads);
        var buf: std.Io.Writer.Allocating = .init(testing.allocator);
        defer buf.deinit();
        try printPlan(&p, &buf.writer, files.interface(), arena.allocator());
        try testing.expectEqualStrings(want, buf.written());
    }
}

fn printType(t: plan.Type, w: *std.Io.Writer) !void {
    switch (t) {
        .int => |v| try w.writeAll(switch (v) {
            .i8 => "TINYINT",
            .i16 => "SMALLINT",
            .i32 => "INTEGER",
            .i64 => "BIGINT",
            .i128 => "HUGEINT",
            .u8 => "UTINYINT",
            .u16 => "USMALLINT",
            .u32 => "UINTEGER",
            .u64 => "UBIGINT",
        }),
        .decimal => |d| try w.print("DECIMAL({d},{d})", .{ d.precision, d.scale }),
        .text => try w.writeAll("VARCHAR"),
        .double => try w.writeAll("DOUBLE"),
    }
}

fn printConst(c: plan.Const, w: *std.Io.Writer) !void {
    switch (c) {
        .int => |v| try w.print("{d}", .{v}),
        .decimal => |d| {
            const scale = d.spec.scale;
            const pow: u128 = @intCast(ast.pow10(scale));
            if (d.unscaled < 0) try w.writeByte('-');
            const mag: u128 = @abs(d.unscaled);
            if (scale == 0) try w.print("{d}", .{mag}) else {
                try w.print("{d}.", .{mag / pow});
                var frac = mag % pow;
                var digits: u8 = scale;
                var div = pow / 10;
                while (digits > 0) : (digits -= 1) {
                    try w.print("{d}", .{frac / div});
                    frac %= div;
                    if (div > 1) div /= 10;
                }
            }
        },
        .text => |t| try w.print("'{s}'", .{t}),
        .null => try w.writeAll("NULL"),
    }
}

fn printPlan(p: *const plan.Plan, w: *std.Io.Writer, src: plan.Sources, arena: std.mem.Allocator) !void {
    try w.writeAll("relations\n");
    for (p.relations) |rel| {
        try w.print("  {s}   (Rel {d}", .{ rel.qualifier, plan.relIndex(rel.id) });
        if (rel.id == p.fact) try w.writeAll(", fact");
        try w.writeAll(")  names ");
        for (rel.names, 0..) |n, i| {
            if (i != 0) try w.writeAll(", ");
            try w.writeAll(n);
        }
        try w.writeAll("   types ");
        for (rel.types, 0..) |t, i| {
            if (i != 0) try w.writeAll(", ");
            try printType(t, w);
        }
        try w.writeByte('\n');
        if (rel.arms.len == 1) {
            try w.print("      one arm, {s}    ", .{std.fs.path.basename(rel.arms[0].path)});
            for (rel.arms[0].values, 0..) |v, j| {
                if (j != 0) try w.writeAll(", ");
                try printValue(w, v, src.meta(rel.arms[0].source));
            }
            if (rel.arms[0].empty) try w.writeAll("   empty");
            if (rel.arms[0].filter) |f| {
                try w.writeAll("   filter ");
                try printFilter(w, f, src.meta(rel.arms[0].source));
            }
            try w.writeByte('\n');
        } else {
            for (rel.arms, 0..) |arm, i| {
                try w.print("      arm {d}  {s}    ", .{ i, std.fs.path.basename(arm.path) });
                for (arm.values, 0..) |v, j| {
                    if (j != 0) try w.writeAll(", ");
                    try printValue(w, v, src.meta(arm.source));
                }
                if (arm.empty) try w.writeAll("   empty");
                if (arm.filter) |f| {
                    try w.writeAll("   filter ");
                    try printFilter(w, f, src.meta(arm.source));
                }
                try w.writeByte('\n');
            }
        }
    }
    try w.writeAll("joins  ");
    for (p.joins, 0..) |j, i| {
        if (i != 0) try w.writeAll(", ");
        try printBinding(w, p, j.probe);
        try w.writeAll(" = ");
        try printBinding(w, p, j.build);
        if (j.selective) try w.writeAll(" (selective)");
    }
    if (p.joins.len != 0) {
        try w.writeAll("; ");
        try printType(p.relations[@backingInt(p.joins[0].probe.producer)].types[p.joins[0].probe.col_idx], w);
        try w.writeAll(", op .column");
    }
    try w.writeByte('\n');
    try w.writeAll("group  ");
    if (p.keys.len == 0) try w.writeAll("(none)") else {
        for (p.keys, 0..) |k, i| {
            if (i != 0) try w.writeAll(", ");
            try printExpr(w, p, k);
            try w.writeAll(" (");
            try printType(switch (k.typeOf()) {
                .str => .text,
                .f64 => .double,
                .dec => .{ .decimal = k.decSpec().? },
                .i64 => .{ .int = .i64 },
            }, w);
            try w.writeByte(')');
        }
    }
    try w.writeByte('\n');
    try w.writeAll("aggs   ");
    for (p.aggregate.calls, 0..) |call, i| {
        if (i != 0) try w.writeAll(", ");
        try w.writeAll(@tagName(call.func));
        try w.writeByte('(');
        if (call.arg) |arg| try printExpr(w, p, arg) else try w.writeByte('*');
        try w.writeByte(')');
        if (call.arg) |arg| if (arg.typeOf() == .dec) if (arg.decSpec()) |d| if (call.func == .sum or call.func == .avg or call.func == .min or call.func == .max) {
            if (arg == .binop) try w.print("      inner type DECIMAL({d},{d})", .{ d.precision, d.scale });
        };
    }
    try w.writeByte('\n');
    try w.writeAll("outputs ");
    const types = try outputTypes(p, arena);
    for (p.select, types, 0..) |sc, ty, i| {
        if (i != 0) try w.writeAll(", ");
        try w.print("{s} ", .{sc.alias orelse sc.expr});
        try printType(ty, w);
    }
    try w.writeByte('\n');
    try w.writeAll("order  ");
    if (p.result_order.keys.len == 0) try w.writeAll("(none)") else {
        for (p.result_order.keys, 0..) |k, i| {
            if (i != 0) try w.writeAll(", ");
            const sc = p.select[k.column];
            try w.print("{s} {s}", .{ sc.alias orelse sc.expr, if (k.descending) "descending" else "ascending" });
        }
    }
    if (p.result_order.limit) |n| try w.print("; limit {d}", .{n});
    try w.print("; order_total = {s}\n", .{if (p.order_total) "true" else "false"});
    if (p.result_order.having) |h| {
        try w.writeAll("having ");
        try printHaving(w, h.*);
        try w.writeByte('\n');
    }
}

fn outputTypes(p: *const plan.Plan, arena: std.mem.Allocator) ![]plan.Type {
    const out = try arena.alloc(plan.Type, p.select.len);
    var raw: std.ArrayList(scan.GroupColType) = .empty;
    var calls: std.ArrayList(agg.AggCall) = .empty;
    var agg_srcs: std.ArrayList(?schema.SchemaElement) = .empty;
    var call_i: usize = 0;
    for (p.select) |sc| {
        if (sc.role == .derived) continue;
        if (sc.role == .agg) {
            try calls.append(arena, p.aggregate.calls[call_i]);
            try agg_srcs.append(arena, p.agg_sources[call_i]);
            try raw.append(arena, scan.GroupColType.ofAgg(p.aggregate.calls[call_i], p.agg_sources[call_i]));
            call_i += 1;
        } else try raw.append(arena, keyLane(sc.bound_expr.?));
    }
    for (p.result_order.hidden) |_| {
        try calls.append(arena, p.aggregate.calls[call_i]);
        try agg_srcs.append(arena, p.agg_sources[call_i]);
        try raw.append(arena, scan.GroupColType.ofAgg(p.aggregate.calls[call_i], p.agg_sources[call_i]));
        call_i += 1;
    }
    const pp = try result_program.PostPlan.init(arena, p.select, p.result_order, raw.items, calls.items, agg_srcs.items);
    call_i = 0;
    for (p.select, out, 0..) |sc, *ty, i| {
        if (sc.role == .derived) {
            ty.* = switch (pp.programs[i].?.ty) {
                .int => |t| .{ .int = t },
                .dec => |d| .{ .decimal = d },
                .float => .double,
            };
        } else if (sc.role == .agg) {
            const call = p.aggregate.calls[call_i];
            ty.* = switch (call.result) {
                .dec, .avg_dec => .{ .decimal = agg.resultDec(call) },
                .f64, .avg_f64 => .double,
                .bytes => .text,
                .i64 => .{ .int = .i64 },
            };
            call_i += 1;
        } else ty.* = switch (sc.bound_expr.?.typeOf()) {
            .str => .text,
            .f64 => .double,
            .dec => .{ .decimal = sc.bound_expr.?.decSpec().? },
            .i64 => .{ .int = .i64 },
        };
    }
    return out;
}

fn keyLane(e: ast.Expr) scan.GroupColType {
    return switch (e.typeOf()) {
        .str => .{ .lane = .string, .nullable = true },
        .f64 => .{ .lane = .f64, .nullable = true },
        .dec => .{ .lane = .dec, .dec = e.decSpec(), .nullable = true },
        .i64 => .{ .lane = .i64, .nullable = true },
    };
}

fn printValue(w: *std.Io.Writer, v: plan.Value, meta: *const schema.FileMetaData) !void {
    switch (v) {
        .leaf => |leaf| try w.print("leaf {s}", .{leafName(meta, leaf)}),
        .constant => |c| {
            try w.writeAll("constant ");
            try printConst(c, w);
        },
        .cast => |c| {
            try w.print("cast leaf {s} to ", .{leafName(meta, c.leaf)});
            try printType(c.to, w);
        },
    }
}

fn leafName(meta: *const schema.FileMetaData, leaf: u32) []const u8 {
    var walk: schema.LeafIterator = undefined;
    const got = meta.leafAt(leaf, &walk) orelse return "?";
    return got.path[got.path.len - 1];
}

fn printBinding(w: *std.Io.Writer, p: *const plan.Plan, b: bound_key.Binding) !void {
    const rel = p.relations[@backingInt(b.producer)];
    try w.print("{s}.{s}", .{ rel.qualifier, rel.names[b.col_idx] });
    switch (b.op) {
        .column => {},
        .add => |k| try w.print(" + {d}", .{k}),
        .sub => |k| try w.print(" - {d}", .{k}),
    }
}

fn printExpr(w: *std.Io.Writer, p: *const plan.Plan, e: ast.Expr) !void {
    switch (e) {
        .col_ref => |c_ref| try w.writeAll(leafName(p.row, @intCast(c_ref.col_idx))),
        .literal => |l| switch (l) {
            .i64 => |v| try w.print("{d}", .{v}),
            .dec => |d| try printConst(.{ .decimal = .{ .unscaled = d.unscaled, .spec = d.spec } }, w),
            .str => |s| try w.print("'{s}'", .{s}),
            else => try w.writeAll("lit"),
        },
        .binop => |b| {
            try printExpr(w, p, b.left.*);
            try w.writeAll(switch (b.op) {
                .add => " + ",
                .sub => " - ",
                .mul => " * ",
                .div => " / ",
                else => " ? ",
            });
            try printExpr(w, p, b.right.*);
        },
        .call => try w.writeAll("call"),
        .case_ => try w.writeAll("case"),
    }
}

fn printFilter(w: *std.Io.Writer, f: filter_ast.Filter, meta: *const schema.FileMetaData) !void {
    switch (f) {
        .and_filter => |c| {
            for (c.children, 0..) |child, i| {
                if (i != 0) try w.writeAll(" AND ");
                try printFilter(w, child, meta);
            }
        },
        .or_filter => |c| {
            for (c.children, 0..) |child, i| {
                if (i != 0) try w.writeAll(" OR ");
                try printFilter(w, child, meta);
            }
        },
        .int64 => |l| try w.print("{s} {s} {d}", .{ leafName(meta, @intCast(l.col_idx)), opName(l.op), l.value }),
        .int32 => |l| try w.print("{s} {s} {d}", .{ leafName(meta, @intCast(l.col_idx)), opName(l.op), l.value }),
        .decimal => |l| try w.print("{s} {s} {d}", .{ leafName(meta, @intCast(l.col_idx)), opName(l.op), l.value }),
        else => try w.writeAll("pred"),
    }
}

fn opName(op: filter_ast.Operator) []const u8 {
    return switch (op) {
        .Eq => "=",
        .NotEq => "<>",
        .Lt => "<",
        .LtEq => "<=",
        .Gt => ">",
        .GtEq => ">=",
    };
}

fn printHaving(w: *std.Io.Writer, h: ast.Having) !void {
    switch (h) {
        .cmp => |c| {
            try w.print("col{d} {s} ", .{ c.column, @tagName(c.op) });
            switch (c.literal) {
                .number => |n| try w.writeAll(n),
                else => try w.writeAll("lit"),
            }
        },
        else => try w.writeAll("having"),
    }
}

test "rebuild bind: int_widens fixture widens INTEGER beside BIGINT" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var why: ?bind.Decline = null;
    const resolved = try resolvePrefixed(arena.allocator(), family[5].sql, "int_widens_");
    const p = try bind.bindPlan(arena.allocator(), resolved, files.interface(), &why, &counts);
    try testing.expectEqual(@as(usize, 1), counts.parses);
    try testing.expectEqual(@as(usize, 3), files.file_opens);
    try testing.expectEqual(@as(usize, 3), files.footer_reads);
    try testing.expect(p.relations[0].types[1] == .int and p.relations[0].types[1].int == .i64);
    try testing.expect(p.relations[0].arms[0].values[1] == .leaf);
    try testing.expect(p.relations[0].arms[1].values[1] == .cast);
}

fn resolvePrefixed(a: std.mem.Allocator, sql: []const u8, prefix: []const u8) ![]const u8 {
    var out = sql;
    inline for (.{ "store_sales", "web_sales", "date_dim" }) |name| {
        const from = "'" ++ name ++ ".parquet'";
        const to = try std.fmt.allocPrint(a, "'{s}/{s}{s}.parquet'", .{ testdata, prefix, name });
        out = try std.mem.replaceOwned(u8, a, out, from, to);
    }
    return out;
}

test "rebuild bind: plan strings survive parser destroy" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    const having = try bindFamily(arena.allocator(), family[3].sql, &files, &counts);
    const lit = having.result_order.having.?.cmp.literal;
    try testing.expect(lit == .number);
    try testing.expectEqualStrings("1000", lit.number);
    const hidden_avg = try bindFamily(arena.allocator(), family[0].sql, &files, &counts);
    try testing.expect(hidden_avg.result_order.hidden.len != 0);
    try testing.expectEqualStrings("avg", hidden_avg.result_order.hidden[0].expr);
    const tagged = try bindFamily(arena.allocator(), family[2].sql, &files, &counts);
    try testing.expectEqual(@as(usize, 2), tagged.result_order.hidden.len);
    try testing.expectEqualStrings("sum", tagged.result_order.hidden[0].expr);
    try testing.expectEqualStrings("count", tagged.result_order.hidden[1].expr);
    try testing.expect(tagged.relations[0].arms[0].values[0] == .constant);
    try testing.expectEqualStrings("store", tagged.relations[0].arms[0].values[0].constant.text);
    try testing.expectEqualStrings("s", tagged.relations[0].qualifier);
    try testing.expectEqualStrings("total", tagged.select[2].alias.?);
}

// frozen CLI DATE-key join:
// {"d_date":11170,"n":4}
// The rebuild cannot run DATE keys, so it declines by name and the old path answers.
test "rebuild bind: a DATE-key join declines by name" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var why: ?bind.Decline = null;
    const sql = try resolveSql(arena.allocator(),
        \\SELECT dd.d_date, count(*) AS n
        \\FROM 'store.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.s_rec_start_date = dd.d_date
        \\GROUP BY dd.d_date
    );
    try testing.expectError(error.RebuildDeclined, bind.bindPlan(arena.allocator(), sql, files.interface(), &why, &counts));
    try testing.expectEqual(@as(?bind.Decline, .column_type), why);
}

// frozen CLI DATE vs BIGINT:
// zpq query: the join compares s_rec_start_date with a key of another SQL type; a join's keys must share one
test "rebuild bind: a DATE key against BIGINT keeps today's mismatch" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var why: ?bind.Decline = null;
    const sql = try resolveSql(arena.allocator(),
        \\SELECT count(*) FROM 'store.parquet' s
        \\JOIN 'date_dim.parquet' dd ON s.s_rec_start_date = dd.d_date_sk
    );
    try testing.expectError(error.JoinKeyTypeMismatch, bind.bindPlan(arena.allocator(), sql, files.interface(), &why, &counts));
}

test "rebuild bind: a wrong column and a wrong type keep today's error names" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var why: ?bind.Decline = null;
    const bad_col = try resolveSql(arena.allocator(), "WITH s AS (SELECT ss_sold_date_sk AS d, ss_no_such AS v FROM 'store_sales.parquet' UNION ALL SELECT ws_sold_date_sk, ws_net_paid FROM 'web_sales.parquet') SELECT sum(s.v) FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk");
    // frozen CLI: zpq query: unknown column referenced in expression
    try testing.expectError(error.UnknownColumn, bind.bindPlan(arena.allocator(), bad_col, files.interface(), &why, &counts));
    const bad_ty = try resolveSql(arena.allocator(), "WITH s AS (SELECT ss_sold_date_sk AS d, ss_net_paid AS v FROM 'store_sales.parquet' UNION ALL SELECT ws_sold_date_sk, ws_net_paid FROM 'web_sales.parquet') SELECT sum(s.v) FROM s JOIN 'store.parquet' st ON s.d = st.s_store_id");
    // frozen CLI: zpq query: the join compares d with a key of another SQL type; a join's keys must share one
    try testing.expectError(error.JoinKeyTypeMismatch, bind.bindPlan(arena.allocator(), bad_ty, files.interface(), &why, &counts));
    // Fixture tables have no FLOAT, DOUBLE, BOOLEAN or INT96 column, so there is no unkeyable join key to run.
}

test "rebuild bind: returns_netted keeps sale and ret on their arms" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    const p = try bindFamily(arena.allocator(), returns_netted, &files, &counts);
    try testing.expect(p.relations[0].arms[0].values[2] == .leaf);
    try testing.expect(p.relations[0].arms[0].values[3] == .constant);
    try testing.expect(p.relations[0].arms[1].values[2] == .constant);
    try testing.expect(p.relations[0].arms[1].values[3] == .leaf);
}

test "rebuild bind: empty_arm still settles DECIMAL types" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    const p = try bindFamily(arena.allocator(), family[1].sql, &files, &counts);
    try testing.expect(p.relations[0].types[1] == .decimal);
    try testing.expectEqual(@as(u8, 7), p.relations[0].types[1].decimal.precision);
    try testing.expectEqual(@as(u8, 2), p.relations[0].types[1].decimal.scale);
    try testing.expect(p.relations[0].arms[1].filter != null);
}

test "rebuild bind: empty arm still widens INTEGER to BIGINT" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var why: ?bind.Decline = null;
    const sql = "WITH s AS (SELECT ss_sold_date_sk AS d, ss_net_profit AS v FROM 'store_sales.parquet' UNION ALL SELECT ws_sold_date_sk AS d, ws_net_profit AS v FROM 'web_sales.parquet' WHERE ws_item_sk < 0) SELECT dd.d_moy, sum(s.v) AS total FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk WHERE dd.d_year = 2001 GROUP BY dd.d_moy";
    const resolved = try resolvePrefixed(arena.allocator(), sql, "empty_widen_");
    const p = try bind.bindPlan(arena.allocator(), resolved, files.interface(), &why, &counts);
    try testing.expect(p.relations[0].types[1] == .int and p.relations[0].types[1].int == .i64);
    try testing.expect(p.relations[0].arms[1].filter != null);
}

const k_plus_shapes = [_][]const u8{
    "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk + 1 = dd.d_date_sk GROUP BY dd.d_moy",
    "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON 1 + s.ss_sold_date_sk = dd.d_date_sk GROUP BY dd.d_moy",
    "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk - 1 = dd.d_date_sk GROUP BY dd.d_moy",
};

test "rebuild bind: family k + 1 join shapes bind through bindPlan" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const want_ops = [_]bound_key.Op{ .{ .add = 1 }, .{ .add = 1 }, .{ .sub = 1 } };
    for (k_plus_shapes, want_ops) |sql, op| {
        var files: sources.Sources = .{ .arena = arena.allocator() };
        defer files.deinit();
        var counts: bind.Counts = .{};
        const p = try bindFamily(arena.allocator(), sql, &files, &counts);
        try testing.expectEqual(@as(usize, 1), p.joins.len);
        try testing.expectEqualDeep(op, p.joins[0].probe.op);
        try testing.expectEqualDeep(bound_key.Op.column, p.joins[0].build.op);
    }
}

// frozen CLI DECIMAL(8,4):
// {"d_moy":10,"total":1.0000}
// {"d_moy":11,"total":1.0000}
// DECIMAL(7,2) has five whole digits; DECIMAL(8,4) has four. castWidens declines by name.
test "rebuild bind: DECIMAL(7,2) to DECIMAL(8,4) declines by name" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var why: ?bind.Decline = null;
    const sql = try resolveSql(arena.allocator(),
        \\WITH s AS (
        \\  SELECT ss_sold_date_sk AS d, CAST(ss_ext_sales_price AS DECIMAL(8,4)) AS v
        \\  FROM 'store_sales.parquet'
        \\)
        \\SELECT dd.d_moy, sum(s.v) AS total
        \\FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk
        \\GROUP BY dd.d_moy
    );
    try testing.expectError(error.RebuildDeclined, bind.bindPlan(arena.allocator(), sql, files.interface(), &why, &counts));
    try testing.expectEqual(@as(?bind.Decline, .column_type), why);
}

fn expectWidenDecline(sql: []const u8) !void {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var why: ?bind.Decline = null;
    const resolved = try resolveSql(arena.allocator(), sql);
    try testing.expectError(error.RebuildDeclined, bind.bindPlan(arena.allocator(), resolved, files.interface(), &why, &counts));
    try testing.expectEqual(@as(?bind.Decline, .column_type), why);
}

// frozen CLI CAST BIGINT AS INTEGER:
// {"d_moy":10,"total":10}
// {"d_moy":11,"total":11}
// BIGINT has 19 digits; INTEGER holds 10. castWidens declines by name.
// frozen CLI CAST DECIMAL(7,2) AS DECIMAL(7,1):
// {"d_moy":10,"total":1.0}
// {"d_moy":11,"total":1.0}
// Scale 2 does not fit scale 1. castWidens declines by name.
// frozen CLI CAST INTEGER AS DECIMAL(4,2):
// {"d_moy":10,"total":10.00}
// {"d_moy":11,"total":11.00}
// INTEGER has 10 digits; DECIMAL(4,2) has 2 whole digits. castWidens declines by name.
// frozen CLI CAST text AS INTEGER:
// zpq query: a CAST text is no number of the type it casts to (TRY_CAST makes it NULL)
test "rebuild bind: castWidens declines the bindRel cases by name" {
    try expectWidenDecline(
        \\WITH s AS (SELECT ss_sold_date_sk AS d, CAST(ss_quantity AS INTEGER) AS v FROM 'store_sales.parquet')
        \\SELECT dd.d_moy, sum(s.v) AS total FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk GROUP BY dd.d_moy
    );
    try expectWidenDecline(
        \\WITH s AS (SELECT ss_sold_date_sk AS d, CAST(ss_ext_sales_price AS DECIMAL(7,1)) AS v FROM 'store_sales.parquet')
        \\SELECT dd.d_moy, sum(s.v) AS total FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk GROUP BY dd.d_moy
    );
    {
        var arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena.deinit();
        var files: sources.Sources = .{ .arena = arena.allocator() };
        defer files.deinit();
        var counts: bind.Counts = .{};
        var why: ?bind.Decline = null;
        const sql = try resolvePrefixed(arena.allocator(),
            \\WITH s AS (SELECT ss_sold_date_sk AS d, CAST(ss_quantity AS DECIMAL(4,2)) AS v FROM 'store_sales.parquet')
            \\SELECT dd.d_moy, sum(s.v) AS total FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk GROUP BY dd.d_moy
        , "int_widens_");
        try testing.expectError(error.RebuildDeclined, bind.bindPlan(arena.allocator(), sql, files.interface(), &why, &counts));
        try testing.expectEqual(@as(?bind.Decline, .column_type), why);
    }
    try expectWidenDecline(
        \\WITH s AS (SELECT s_store_sk AS d, CAST(s_store_id AS INTEGER) AS v FROM 'store.parquet')
        \\SELECT dd.d_moy, sum(s.v) AS total FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk GROUP BY dd.d_moy
    );
}

// frozen CLI CAST INTEGER AS DECIMAL(12,2):
// {"d_moy":10,"total":10.00}
// {"d_moy":11,"total":11.00}
test "rebuild bind: INTEGER digits fit DECIMAL(12,2)" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var why: ?bind.Decline = null;
    const sql = try resolvePrefixed(arena.allocator(),
        \\WITH s AS (SELECT ss_sold_date_sk AS d, CAST(ss_quantity AS DECIMAL(12,2)) AS v FROM 'store_sales.parquet')
        \\SELECT dd.d_moy, sum(s.v) AS total FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk GROUP BY dd.d_moy
    , "int_widens_");
    const p = try bind.bindPlan(arena.allocator(), sql, files.interface(), &why, &counts);
    try testing.expect(p.relations[0].types[1] == .decimal);
    try testing.expectEqual(@as(u8, 12), p.relations[0].types[1].decimal.precision);
    try testing.expectEqual(@as(u8, 2), p.relations[0].types[1].decimal.scale);
    try testing.expect(p.relations[0].arms[0].values[1] == .cast);
}

// frozen CLI UNION DECIMAL(7,2) with DECIMAL(8,2):
// zpq query: SetOperationTypes
// Same scale, more whole digits: the bare DECIMAL(7,2) leaf widens to DECIMAL(8,2).
test "rebuild bind: a bare DECIMAL leaf widens to the settled arm type" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var why: ?bind.Decline = null;
    const sql = try resolveSql(arena.allocator(),
        \\WITH s AS (
        \\  SELECT ss_sold_date_sk AS d, ss_ext_sales_price AS v FROM 'store_sales.parquet'
        \\  UNION ALL
        \\  SELECT ws_sold_date_sk, CAST(ws_ext_sales_price AS DECIMAL(8,2)) FROM 'web_sales.parquet'
        \\)
        \\SELECT dd.d_moy, sum(s.v) AS total FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk GROUP BY dd.d_moy
    );
    const p = try bind.bindPlan(arena.allocator(), sql, files.interface(), &why, &counts);
    try testing.expect(p.relations[0].types[1] == .decimal);
    try testing.expectEqual(@as(u8, 8), p.relations[0].types[1].decimal.precision);
    try testing.expectEqual(@as(u8, 2), p.relations[0].types[1].decimal.scale);
    try testing.expect(p.relations[0].arms[0].values[1] == .leaf);
    try testing.expect(p.relations[0].arms[1].values[1] == .cast);
}

fn expectPlanDecline(want: bind.Decline, sql: []const u8) !void {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var why: ?bind.Decline = null;
    const resolved = try resolveSql(arena.allocator(), sql);
    try testing.expectError(error.RebuildDeclined, bind.bindPlan(arena.allocator(), resolved, files.interface(), &why, &counts));
    try testing.expectEqual(@as(?bind.Decline, want), why);
}

// Old bind() declined these by name; bindPlan still does.
test "rebuild bind: bindPlan declines the old slice's named cases" {
    const head = "SELECT dd.d_moy, count(*) FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk ";
    try expectPlanDecline(.not_one_select, "select from");
    try expectPlanDecline(.from, "SELECT dd.d_moy, count(*) FROM 'date_dim.parquet' dd GROUP BY dd.d_moy");
    try expectPlanDecline(.join_kind, "SELECT dd.d_moy, count(*) FROM 'store_sales.parquet' s LEFT JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk GROUP BY dd.d_moy");
    try expectPlanDecline(.join_kind, "SELECT dd.d_moy, count(*) FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd USING (d_date_sk) GROUP BY dd.d_moy");
    try expectPlanDecline(.join_condition, "SELECT dd.d_moy, count(*) FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk < dd.d_date_sk GROUP BY dd.d_moy");
    try expectPlanDecline(.join_condition, "SELECT dd.d_moy, count(*) FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = s.ss_item_sk GROUP BY dd.d_moy");
    try expectPlanDecline(.key_expression, "SELECT dd.d_moy, count(*) FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk * 2 = dd.d_date_sk GROUP BY dd.d_moy");
    try expectPlanDecline(.key_expression, "SELECT dd.d_moy, count(*) FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON 1 - s.ss_sold_date_sk = dd.d_date_sk GROUP BY dd.d_moy");
    try expectPlanDecline(.key_expression, "SELECT dd.d_moy, count(*) FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk + 1 + 1 = dd.d_date_sk GROUP BY dd.d_moy");
    try expectPlanDecline(.relation, "SELECT dd.d_moy, count(*) FROM store_sales s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk GROUP BY dd.d_moy");
    try expectPlanDecline(.cte, "WITH s AS (SELECT * FROM 'store_sales.parquet'), S AS (SELECT * FROM 'date_dim.parquet') SELECT dd.d_moy, count(*) FROM s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk GROUP BY dd.d_moy");
    try expectPlanDecline(.cte, "WITH s AS (SELECT * FROM 'store_sales.parquet') SELECT dd.d_moy, count(*) FROM s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk GROUP BY dd.d_moy");
    try expectPlanDecline(.cte, "WITH s AS (SELECT * FROM 'store_sales.parquet' UNION SELECT * FROM 'store_sales.parquet') SELECT dd.d_moy, count(*) FROM s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk GROUP BY dd.d_moy");
    try expectPlanDecline(.group_by, "SELECT dd.d_year, count(*) FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk GROUP BY dd.d_moy");
    try expectPlanDecline(.column, head ++ "GROUP BY z.d_moy");
}

test "rebuild bind: returns_netted WHERE stays on date_dim" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    const p = try bindFamily(arena.allocator(), returns_netted, &files, &counts);
    try testing.expect(p.relations[1].arms[0].filter != null);
    try testing.expect(p.relations[0].arms[0].filter == null);
    try testing.expect(p.relations[2].arms[0].filter == null);
}
