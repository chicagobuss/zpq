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
const sql_parser = @import("../../core/expr/sql_parser.zig");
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
        \\  s   (Rel 0)  names k, d, sale, ret   types BIGINT, BIGINT, DECIMAL(7,2), DECIMAL(7,2)
        \\      arm 0  store_sales.parquet    leaf ss_store_sk, leaf ss_sold_date_sk, leaf ss_ext_sales_price, constant 0.00
        \\      arm 1  store_returns.parquet    leaf sr_store_sk, leaf sr_returned_date_sk, constant 0.00, leaf sr_return_amt
        \\  dd   (Rel 1)  names d_date_sk, d_year, d_moy   types BIGINT, BIGINT, BIGINT
        \\      one arm, date_dim.parquet    leaf d_date_sk, leaf d_year, leaf d_moy   filter d_year = 2000 AND d_moy = 8
        \\  st   (Rel 2)  names s_store_sk, s_store_id   types BIGINT, VARCHAR
        \\      one arm, store.parquet    leaf s_store_sk, leaf s_store_id
        \\joins  s.d = dd.d_date_sk, s.k = st.s_store_sk; BIGINT, op .column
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
    \\  s   (Rel 0)  names d, k, v   types BIGINT, BIGINT, DECIMAL(12,4)
    \\      arm 0  store_sales.parquet    leaf ss_sold_date_sk, leaf ss_store_sk, cast leaf ss_ext_sales_price to DECIMAL(12,4)
    \\      arm 1  web_sales.parquet    leaf ws_sold_date_sk, leaf ws_web_site_sk, cast leaf ws_ext_sales_price to DECIMAL(12,4)
    \\  dd   (Rel 1)  names d_date_sk, d_year, d_moy   types BIGINT, BIGINT, BIGINT
    \\      one arm, date_dim.parquet    leaf d_date_sk, leaf d_year, leaf d_moy   filter d_year = 2000 AND d_moy = 8
    \\joins  s.d = dd.d_date_sk; BIGINT, op .column
    \\group  s.k (BIGINT)
    \\aggs   sum(s.v), count(*), avg(s.v)
    \\outputs k BIGINT, total DECIMAL(38,4), twice_avg DECIMAL(18,8), n BIGINT
    \\order  total descending, k ascending; limit 20; order_total = true
    \\
    ,
    \\relations
    \\  s   (Rel 0)  names d, v   types BIGINT, DECIMAL(7,2)
    \\      arm 0  store_sales.parquet    leaf ss_sold_date_sk, leaf ss_net_profit
    \\      arm 1  web_sales.parquet    leaf ws_sold_date_sk, leaf ws_net_profit   filter ws_item_sk < 0
    \\  dd   (Rel 1)  names d_date_sk, d_year, d_moy   types BIGINT, BIGINT, BIGINT
    \\      one arm, date_dim.parquet    leaf d_date_sk, leaf d_year, leaf d_moy   filter d_year = 2001
    \\joins  s.d = dd.d_date_sk; BIGINT, op .column
    \\group  dd.d_moy (BIGINT)
    \\aggs   sum(s.v), avg(s.v), min(s.v)
    \\outputs d_moy BIGINT, total DECIMAL(38,2), mean DECIMAL(11,6), lo DECIMAL(7,2)
    \\order  d_moy ascending; order_total = true
    \\
    ,
    \\relations
    \\  s   (Rel 0)  names ch, d, v   types VARCHAR, BIGINT, DECIMAL(7,2)
    \\      arm 0  store_sales.parquet    constant 'store', leaf ss_sold_date_sk, leaf ss_ext_sales_price   filter ss_quantity > 50
    \\      arm 1  web_sales.parquet    constant 'web', leaf ws_sold_date_sk, leaf ws_ext_sales_price   filter ws_quantity > 50
    \\      arm 2  catalog_sales.parquet    constant 'catalog', leaf cs_sold_date_sk, leaf cs_ext_sales_price   filter cs_quantity > 50
    \\  dd   (Rel 1)  names d_date_sk, d_year, d_qoy   types BIGINT, BIGINT, BIGINT
    \\      one arm, date_dim.parquet    leaf d_date_sk, leaf d_year, leaf d_qoy   filter d_year = 1999
    \\joins  s.d = dd.d_date_sk; BIGINT, op .column
    \\group  s.ch (VARCHAR), dd.d_qoy (BIGINT)
    \\aggs   sum(s.v), sum(s.v), count(*)
    \\outputs ch VARCHAR, d_qoy BIGINT, total DECIMAL(38,2), per_row DOUBLE
    \\order  ch ascending, d_qoy ascending; order_total = true
    \\
    ,
    \\relations
    \\  s   (Rel 0)  names d, i, v   types BIGINT, BIGINT, DECIMAL(7,2)
    \\      arm 0  store_sales.parquet    leaf ss_sold_date_sk, leaf ss_item_sk, leaf ss_net_paid
    \\      arm 1  web_sales.parquet    leaf ws_sold_date_sk, leaf ws_item_sk, leaf ws_net_paid
    \\  dd   (Rel 1)  names d_date_sk, d_year, d_moy   types BIGINT, BIGINT, BIGINT
    \\      one arm, date_dim.parquet    leaf d_date_sk, leaf d_year, leaf d_moy   filter d_year = 2000 AND d_moy = 12
    \\  it   (Rel 2)  names i_item_sk, i_current_price, i_category   types BIGINT, DECIMAL(7,2), VARCHAR
    \\      one arm, item.parquet    leaf i_item_sk, leaf i_current_price, leaf i_category   filter i_current_price > 5000
    \\joins  s.d = dd.d_date_sk, s.i = it.i_item_sk; BIGINT, op .column
    \\group  it.i_category (VARCHAR)
    \\aggs   sum(s.v), avg(s.v)
    \\outputs i_category VARCHAR, total DECIMAL(38,2), mean DECIMAL(11,6)
    \\order  total descending; order_total = false
    \\having col1 gt 1000
    \\
    ,
    \\relations
    \\  s   (Rel 0)  names d, v   types BIGINT, DECIMAL(7,2)
    \\      arm 0  store_sales.parquet    leaf ss_sold_date_sk, leaf ss_net_paid
    \\      arm 1  web_sales.parquet    leaf ws_sold_date_sk, leaf ws_net_paid
    \\  dd   (Rel 1)  names d_date_sk, d_year   types BIGINT, BIGINT
    \\      one arm, date_dim.parquet    leaf d_date_sk, leaf d_year   filter d_year = 1776
    \\joins  s.d = dd.d_date_sk; BIGINT, op .column
    \\group  (none)
    \\aggs   sum(s.v), count(*), avg(s.v)
    \\outputs total DECIMAL(38,2), mean1 DECIMAL(17,6), n BIGINT
    \\order  (none); order_total = false
    \\
    ,
    \\relations
    \\  s   (Rel 0)  names d, v   types BIGINT, BIGINT
    \\      arm 0  store_sales.parquet    leaf ss_sold_date_sk, leaf ss_quantity   filter ss_item_sk < 0
    \\      arm 1  web_sales.parquet    leaf ws_sold_date_sk, cast leaf ws_quantity to BIGINT
    \\  dd   (Rel 1)  names d_date_sk, d_year, d_moy   types BIGINT, BIGINT, BIGINT
    \\      one arm, date_dim.parquet    leaf d_date_sk, leaf d_year, leaf d_moy   filter d_year = 2001
    \\joins  s.d = dd.d_date_sk; BIGINT, op .column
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
        .temporal => |src| try w.writeAll(@tagName(src.effectiveLogicalType().?)),
        .binary => |src| try w.writeAll(@tagName(@import("../text_types.zig").TextKind.of(src.*))),
        .boolean => try w.writeAll("BOOLEAN"),
        .float => try w.writeAll("FLOAT"),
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
        .double => |v| try w.print("{d}", .{v}),
        .boolean => |v| try w.writeAll(if (v) "TRUE" else "FALSE"),
        .null => try w.writeAll("NULL"),
    }
}

fn printPlan(p: *const plan.Plan, w: *std.Io.Writer, src: plan.Sources, arena: std.mem.Allocator) !void {
    try w.writeAll("relations\n");
    for (p.relations) |rel| {
        try w.print("  {s}   (Rel {d}", .{ rel.qualifier, plan.relIndex(rel.id) });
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
        try printBinding(w, p, j.left);
        try w.writeAll(" = ");
        try printBinding(w, p, j.right);
    }
    if (p.joins.len != 0) {
        try w.writeAll("; ");
        try printType(p.relations[@backingInt(p.joins[0].left.producer)].types[p.joins[0].left.col_idx], w);
        try w.writeAll(", op .column");
    }
    try w.writeByte('\n');
    try w.writeAll("group  ");
    if (p.keys.len == 0) try w.writeAll("(none)") else {
        for (p.keys, 0..) |k, i| {
            if (i != 0) try w.writeAll(", ");
            try printExpr(w, p, k);
            try w.writeAll(" (");
            try printType(keyType(p, k), w);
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

fn keyType(p: *const plan.Plan, key: ast.Expr) plan.Type {
    var col = key.col_ref.col_idx;
    for (p.relations) |rel| {
        if (col < rel.types.len) return rel.types[col];
        col -= rel.types.len;
    }
    unreachable;
}

fn outputTypes(p: *const plan.Plan, arena: std.mem.Allocator) ![]plan.Type {
    const out = try arena.alloc(plan.Type, p.select.len);
    const calls = p.aggregate.calls;
    const raw = try scan.scan_binding.groupColTypes(arena, p.aggregate.outputs.?, p.keys, calls, p.agg_sources, p.row);
    const pp = try result_program.PostPlan.init(arena, p.select, p.result_order, raw, calls, p.agg_sources);
    var call_i: usize = 0;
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
        } else ty.* = keyType(p, sc.bound_expr.?);
    }
    return out;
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

fn printBinding(w: *std.Io.Writer, p: *const plan.Plan, b: plan.Key) !void {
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
test "rebuild bind: DATE survives both join operands, grouping and output" {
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
    const p = try bind.bindPlan(arena.allocator(), sql, files.interface(), &why, &counts);
    for ([_]plan.Key{ p.joins[0].left, p.joins[0].right }) |key| {
        try testing.expect(key.sql == .temporal);
        try testing.expect(key.sql.temporal.effectiveLogicalType().? == .DATE);
        try testing.expect(key.sql.eql(p.relations[@backingInt(key.producer)].types[key.col_idx]));
        try testing.expect(!key.sql.eql(.{ .int = .i32 }));
    }
    try testing.expect(p.keys[0].temporal() == .date);
    try testing.expect(p.select[0].bound_expr.?.temporal() == .date);
}

test "rebuild bind: TIMESTAMP keys must match in unit and UTC adjustment" {
    // Frozen CLI for both: the join compares ts with a key of another SQL type; a join's keys must share one
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var why: ?bind.Decline = null;
    inline for (.{ "tz", "tns" }) |name| {
        const sql = "select count(*) as n from '" ++ testdata ++ "/types_many.parquet' a join '" ++
            testdata ++ "/types_once.parquet' b on a.ts = b." ++ name;
        const result = bind.bindPlan(arena.allocator(), sql, files.interface(), &why, &counts);
        try testing.expectError(error.JoinKeyTypeMismatch, result);
    }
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
        try testing.expectEqualDeep(op, p.joins[0].left.op);
        try testing.expectEqualDeep(bound_key.Op.column, p.joins[0].right.op);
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
    // An ON that reads one table is that table's filter, so this join has no key.
    try expectPlanDecline(.join_shape, "SELECT dd.d_moy, count(*) FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = s.ss_item_sk GROUP BY dd.d_moy");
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

var distinct_diag_seen = false;
fn captureDistinctDiagnostic(_: []const u8) void {
    distinct_diag_seen = true;
}

test "rebuild bind: SELECT DISTINCT binds as zero-agg GROUP BY and deduplicates structurally" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    const p = try bindFamily(
        arena.allocator(),
        "SELECT DISTINCT dd.d_year, dd.d_qoy FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk ORDER BY dd.d_year, dd.d_qoy LIMIT 3 OFFSET 2",
        &files,
        &counts,
    );
    try testing.expectEqual(@as(usize, 0), p.aggregate.calls.len);
    try testing.expectEqual(@as(usize, 2), p.keys.len);
    try testing.expectEqual(@as(?u64, 3), p.result_order.limit);
    try testing.expectEqual(@as(u64, 2), p.result_order.offset);
    try testing.expect(p.order_total);

    inline for (.{
        "SELECT DISTINCT dd.d_qoy AS a, DD.d_qoy AS b FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 ORDER BY a",
        "SELECT DISTINCT dd.d_qoy AS a, \"dd\".\"d_qoy\" AS b FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 ORDER BY a",
        "SELECT DISTINCT d_moy, dd.d_moy AS m2 FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON ss_sold_date_sk = d_date_sk WHERE d_year = 2000 AND d_moy < 4 ORDER BY d_moy",
    }) |sql| {
        const dup = try bindFamily(arena.allocator(), sql, &files, &counts);
        try testing.expectEqual(@as(usize, 0), dup.aggregate.calls.len);
        try testing.expectEqual(@as(usize, 1), dup.keys.len);
        try testing.expectEqual(@as(usize, 2), dup.select.len);
        const outs = dup.aggregate.outputs.?;
        try testing.expectEqual(@as(usize, 2), outs.len);
        try testing.expectEqualDeep(scan.scan_types.ColSource{ .key = 0 }, outs[0].source);
        try testing.expectEqualDeep(scan.scan_types.ColSource{ .key = 0 }, outs[1].source);
        try testing.expect(dup.order_total);
    }

    const grouped = try bindFamily(
        arena.allocator(),
        "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 GROUP BY dd.d_moy ORDER BY dd.d_moy LIMIT 3 OFFSET 2",
        &files,
        &counts,
    );
    try testing.expectEqual(@as(?u64, 3), grouped.result_order.limit);
    try testing.expectEqual(@as(u64, 2), grouped.result_order.offset);
}

test "rebuild bind: refused DISTINCT shapes and scalar aggregate OFFSET decline without diagnostics" {
    distinct_diag_seen = false;
    const saved = sql_parser.diagnostic_fn;
    sql_parser.diagnostic_fn = captureDistinctDiagnostic;
    defer sql_parser.diagnostic_fn = saved;

    const from = " FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk ";
    try expectPlanDecline(.clause, "SELECT DISTINCT *" ++ from);
    try expectPlanDecline(.clause, "SELECT DISTINCT dd.*" ++ from);
    try expectPlanDecline(.clause, "SELECT DISTINCT dd.d_moy" ++ from ++ "GROUP BY dd.d_moy");
    try expectPlanDecline(.clause, "SELECT DISTINCT dd.d_moy" ++ from ++ "HAVING count(*) > 0");
    try expectPlanDecline(.clause, "SELECT DISTINCT count(*) AS n" ++ from);
    try expectPlanDecline(.clause, "SELECT DISTINCT sum(s.ss_net_paid) + 1 AS x" ++ from);
    try expectPlanDecline(.clause, "SELECT DISTINCT row_number() OVER () AS rn" ++ from);
    try expectPlanDecline(.clause, "SELECT DISTINCT EXISTS (SELECT 1 FROM 'store.parquet') AS e" ++ from);
    try expectPlanDecline(.clause, "SELECT DISTINCT dd.d_moy IN (SELECT s_store_sk FROM 'store.parquet') AS b" ++ from);
    try expectPlanDecline(.clause, "SELECT DISTINCT (SELECT max(d_year) FROM 'date_dim.parquet') AS m" ++ from);
    try expectPlanDecline(.not_one_select, "SELECT DISTINCT ON (dd.d_moy) dd.d_moy" ++ from);
    try expectPlanDecline(.select_item, "SELECT DISTINCT dd.d_qoy, dd.d_qoy" ++ from ++ "WHERE dd.d_year = 2000 ORDER BY dd.d_qoy");
    try expectPlanDecline(.group_by, "SELECT DISTINCT dd.d_moy" ++ from ++ "ORDER BY dd.d_year");
    try expectPlanDecline(.clause, "SELECT DISTINCT dd.d_moy" ++ from ++ "ORDER BY dd.d_moy LIMIT 1 OFFSET -1");
    try expectPlanDecline(.clause, "SELECT count(*) AS n" ++ from ++ "LIMIT 1 OFFSET 1");
    try expectPlanDecline(.clause, "SELECT count(*) AS n" ++ from ++ "LIMIT 1 OFFSET 0");
    try expectPlanDecline(.select_item, "SELECT DISTINCT dd.d_moy + 1 AS m" ++ from ++ "ORDER BY m");
    try expectPlanDecline(.select_item, "SELECT DISTINCT 1 AS one" ++ from);
    try testing.expect(!distinct_diag_seen);
}

test "rebuild bind: single-relation predicates, CASE/LIKE/IS NULL refs, and zero-agg GROUP BY" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};

    // Every single-relation predicate form pushes into the owning relation's arm filter.
    inline for (.{
        .{ 1, "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 AND dd.d_moy BETWEEN 2 AND 2 + 2 GROUP BY dd.d_moy" },
        .{ 1, "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 AND dd.d_moy NOT BETWEEN 2 AND 11 GROUP BY dd.d_moy" },
        .{ 1, "SELECT it.i_category, count(*) AS n FROM 'store_sales.parquet' s JOIN 'item.parquet' it ON s.ss_item_sk = it.i_item_sk WHERE it.i_category IN ('cat-1', 'cat-3') GROUP BY it.i_category" },
        .{ 1, "SELECT it.i_category, count(*) AS n FROM 'store_sales.parquet' s JOIN 'item.parquet' it ON s.ss_item_sk = it.i_item_sk WHERE it.i_category NOT IN ('cat-1', NULL) GROUP BY it.i_category" },
        .{ 1, "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 AND ((dd.d_moy = 1 AND dd.d_qoy = 1) OR (dd.d_moy = 7 AND dd.d_qoy = 3)) GROUP BY dd.d_moy" },
        .{ 1, "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk WHERE dd.d_year = 2000 AND NOT (dd.d_moy = 1 OR dd.d_moy > 3) GROUP BY dd.d_moy" },
        .{ 1, "SELECT it.i_category, count(*) AS n FROM 'store_sales.parquet' s JOIN 'item.parquet' it ON s.ss_item_sk = it.i_item_sk WHERE it.i_category LIKE 'cat-1%' OR it.i_category ILIKE 'CAT-3' GROUP BY it.i_category" },
        .{ 1, "SELECT it.i_category, count(*) AS n FROM 'store_sales.parquet' s JOIN 'item.parquet' it ON s.ss_item_sk = it.i_item_sk WHERE it.i_category NOT ILIKE 'CAT-1' GROUP BY it.i_category" },
        .{ 1, "SELECT count(*) AS n FROM 'store_sales.parquet' s JOIN 'item.parquet' it ON s.ss_item_sk = it.i_item_sk WHERE it.i_category IS NULL" },
        .{ 1, "SELECT it.i_category, count(*) AS n FROM 'store_sales.parquet' s JOIN 'item.parquet' it ON s.ss_item_sk = it.i_item_sk WHERE it.i_category IS NOT NULL GROUP BY it.i_category" },
        .{ 0, "SELECT count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk WHERE s.ss_net_paid > s.ss_ext_sales_price / 2" },
        .{ 1, "SELECT it.i_category, count(*) AS n FROM 'store_sales.parquet' s JOIN 'item.parquet' it ON s.ss_item_sk = it.i_item_sk WHERE upper(it.i_category) LIKE 'CAT-2%' GROUP BY it.i_category" },
        .{ 1, "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk WHERE (dd.d_moy + 1) IN (2, 4) GROUP BY dd.d_moy" },
        .{ 1, "SELECT dd.d_moy, count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk AND dd.d_moy BETWEEN 1 AND 2 GROUP BY dd.d_moy" },
    }) |case| {
        const p = try bindFamily(arena.allocator(), case[1], &files, &counts);
        try testing.expect(p.relations[case[0]].arms[0].filter != null);
    }

    // Bare boolean and expr_null_check on types_many.parquet.
    inline for (.{
        "SELECT count(*) AS n FROM 'src/engine/rebuild/testdata/types_many.parquet' a JOIN 'src/engine/rebuild/testdata/types_once.parquet' b ON a.k = b.k WHERE a.b",
        "SELECT count(*) AS n FROM 'src/engine/rebuild/testdata/types_many.parquet' a JOIN 'src/engine/rebuild/testdata/types_once.parquet' b ON a.k = b.k WHERE NOT a.b",
        "SELECT count(*) AS n FROM 'src/engine/rebuild/testdata/types_many.parquet' a JOIN 'src/engine/rebuild/testdata/types_once.parquet' b ON a.k = b.k WHERE (a.de + 1) IS NULL",
    }) |sql| {
        const p = try bindFamily(arena.allocator(), sql, &files, &counts);
        try testing.expect(p.relations[0].arms[0].filter != null);
    }

    // Cross-table NOT (a OR b) pushes both single-relation conjuncts after De Morgan.
    const cross = try bindFamily(
        arena.allocator(),
        "SELECT count(*) AS n FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk WHERE NOT (dd.d_year <> 2000 OR s.ss_quantity <= 90)",
        &files,
        &counts,
    );
    try testing.expect(cross.relations[0].arms[0].filter != null);
    try testing.expect(cross.relations[1].arms[0].filter != null);

    // Unqualified column references inside CASE, LIKE, ILIKE, and IS NULL bind through sql_join.columnRefs.
    const walked = try bindFamily(
        arena.allocator(),
        "SELECT dd.d_moy, sum(CASE WHEN i_category LIKE 'cat-1%' THEN ss_net_paid ELSE 0 END) AS c1, " ++
            "sum(CASE WHEN i_category IS NULL THEN 1 ELSE 0 END) AS cnull, " ++
            "sum(CASE WHEN i_category ILIKE 'CAT-2' THEN 1 ELSE 0 END) AS c2 " ++
            "FROM 'store_sales.parquet' s, 'date_dim.parquet' dd, 'item.parquet' it " ++
            "WHERE ss_sold_date_sk = d_date_sk AND ss_item_sk = i_item_sk GROUP BY dd.d_moy",
        &files,
        &counts,
    );
    try testing.expectEqual(@as(usize, 3), walked.aggregate.calls.len);

    // Zero-aggregate GROUP BY over joins binds with calls.len == 0 and keys.len == 2.
    const zg = try bindFamily(
        arena.allocator(),
        "SELECT it.i_category, dd.d_qoy FROM 'store_sales.parquet' s " ++
            "JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk " ++
            "JOIN 'item.parquet' it ON s.ss_item_sk = it.i_item_sk " ++
            "WHERE dd.d_year = 2000 AND dd.d_qoy IN (1, 2) AND it.i_current_price BETWEEN 10 AND 50 " ++
            "GROUP BY it.i_category, dd.d_qoy ORDER BY it.i_category NULLS FIRST, dd.d_qoy",
        &files,
        &counts,
    );
    try testing.expectEqual(@as(usize, 0), zg.aggregate.calls.len);
    try testing.expectEqual(@as(usize, 2), zg.keys.len);
}

test "rebuild bind: explicit subquery refusals, CTE constant/cast guards, and missing ref in OR" {
    const from = " FROM 'store_sales.parquet' s JOIN 'date_dim.parquet' dd ON s.ss_sold_date_sk = dd.d_date_sk ";
    // Every subquery shape must decline explicitly as .clause.
    try expectPlanDecline(.clause, "SELECT count(*) AS n" ++ from ++ "WHERE s.ss_item_sk IN (SELECT i_item_sk FROM 'item.parquet')");
    try expectPlanDecline(.clause, "SELECT count(*) AS n" ++ from ++ "WHERE s.ss_item_sk NOT IN (SELECT i_item_sk FROM 'item.parquet')");
    try expectPlanDecline(.clause, "SELECT count(*) AS n" ++ from ++ "WHERE EXISTS (SELECT 1 FROM 'item.parquet' it WHERE it.i_item_sk = s.ss_item_sk)");
    try expectPlanDecline(.clause, "SELECT count(*) AS n" ++ from ++ "WHERE NOT EXISTS (SELECT 1 FROM 'item.parquet' it WHERE it.i_item_sk = s.ss_item_sk)");
    try expectPlanDecline(.clause, "SELECT count(*) AS n" ++ from ++ "WHERE dd.d_year = (SELECT max(d_year) FROM 'date_dim.parquet')");
    try expectPlanDecline(.clause, "SELECT (SELECT max(d_year) FROM 'date_dim.parquet') AS y, count(*) AS n" ++ from);
    try expectPlanDecline(.clause, "SELECT dd.d_year, count(*) AS n" ++ from ++ "GROUP BY dd.d_year HAVING count(*) > (SELECT count(*) FROM 'item.parquet')");
    try expectPlanDecline(.clause, "SELECT sum(CASE WHEN EXISTS (SELECT 1 FROM 'item.parquet' it WHERE it.i_item_sk = s.ss_item_sk) THEN 1 ELSE 0 END) AS n" ++ from);
    try expectPlanDecline(.clause, "WITH u AS (SELECT ss_sold_date_sk AS d FROM 'store_sales.parquet' WHERE ss_item_sk IN (SELECT i_item_sk FROM 'item.parquet')) SELECT count(*) AS n FROM u JOIN 'date_dim.parquet' dd ON u.d = dd.d_date_sk");

    // Unqualified missing column inside a single-relation OR declines .column.
    try expectPlanDecline(.column, "SELECT count(*) AS n" ++ from ++ "WHERE dd.d_moy = 1 OR no_such_col = 2");

    // CTE arm constant/cast guards.
    const tmany = "'src/engine/rebuild/testdata/types_many.parquet'";
    const tonce = "'src/engine/rebuild/testdata/types_once.parquet'";
    try expectPlanDecline(.predicate, "WITH u AS (SELECT k, 7 AS x FROM " ++ tmany ++ " UNION ALL SELECT k, 7 AS x FROM " ++ tonce ++
        ") SELECT count(*) AS n FROM u JOIN " ++ tonce ++ " b ON u.k = b.k WHERE make_date(u.x) IN (DATE '1970-01-08')");
    try expectPlanDecline(.predicate, "WITH u AS (SELECT k, 7 AS x FROM " ++ tmany ++ " UNION ALL SELECT k, 7 AS x FROM " ++ tonce ++
        ") SELECT count(*) AS n FROM u JOIN " ++ tonce ++ " b ON u.k = b.k WHERE make_date(u.x) BETWEEN DATE '1970-01-01' AND DATE '1970-01-10'");
    try expectPlanDecline(.predicate, "WITH u AS (SELECT k, CAST(i1 AS BIGINT) AS x FROM " ++ tmany ++ " UNION ALL SELECT k, CAST(i1 AS BIGINT) AS x FROM " ++ tonce ++
        ") SELECT count(*) AS n FROM u JOIN " ++ tonce ++ " b ON u.k = b.k WHERE make_date(u.x) < DATE '1970-01-10'");
    try expectPlanDecline(.where_scope, "WITH u AS (SELECT k, CAST(i1 AS DECIMAL(12,2)) AS v FROM " ++ tmany ++ " UNION ALL SELECT k, CAST(i1 AS DECIMAL(12,2)) AS v FROM " ++ tonce ++
        ") SELECT count(*) AS n FROM u JOIN " ++ tonce ++ " b ON u.k = b.k WHERE u.v / 2 > 5");

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    const folded = try bindFamily(
        arena.allocator(),
        "WITH u AS (SELECT k, 1 AS tag, id FROM " ++ tmany ++ " UNION ALL SELECT k, 2 AS tag, id FROM " ++ tonce ++
            ") SELECT u.tag, count(*) AS n FROM u JOIN " ++ tonce ++ " b ON u.k = b.k WHERE NOT (u.tag = 2) AND (u.tag = 9 OR u.id < 5) GROUP BY u.tag ORDER BY u.tag",
        &files,
        &counts,
    );
    try testing.expect(!folded.relations[0].arms[0].empty);
    try testing.expect(folded.relations[0].arms[1].empty);
}

test "rebuild bind: FLOAT stays distinct from DOUBLE and rejects post-agg arithmetic" {
    // Frozen CLI: max(a.f) + 1 fails ("arithmetic on the min or max of an expression or of a FLOAT column");
    // max(a.d) + 1 returns {"m":"NaN"}.
    const m = testdata ++ "/types_many.parquet";
    const o = testdata ++ "/types_once.parquet";
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var why: ?bind.Decline = null;
    const ok = try bind.bindPlan(
        arena.allocator(),
        "select max(a.f) as mf, max(a.d) + 1 as md from '" ++ m ++ "' a join '" ++ o ++ "' b on a.k = b.k",
        files.interface(),
        &why,
        &counts,
    );
    try testing.expectEqual(plan.Type.float, ok.relations[0].types[1]);
    try testing.expectEqual(plan.Type.double, ok.relations[0].types[2]);
    try testing.expectError(
        error.RebuildDeclined,
        bind.bindPlan(
            arena.allocator(),
            "select max(a.f) + 1 as m from '" ++ m ++ "' a join '" ++ o ++ "' b on a.k = b.k",
            files.interface(),
            &why,
            &counts,
        ),
    );
    try testing.expectEqual(@as(?bind.Decline, .select_item), why);
}

test "rebuild bind: numeric and boolean cast widening and UNION ALL rules match shipping" {
    const m = testdata ++ "/types_many.parquet";
    const o = testdata ++ "/types_once.parquet";
    // Frozen CLI answers each widening cast below; rejects u8->i64/double (Unsigned64Operand),
    // CAST(... AS UINTEGER/UBIGINT) (unknown scalar function), and mismatched UNION ALL (SetOperationTypes).
    const ok_sqls = [_][]const u8{
        "with u as (select k, cast(u1 as smallint) as x from '" ++ m ++ "') select sum(u.x) as s from u join '" ++ o ++ "' b on u.k = b.k",
        "with u as (select k, cast(u1 as bigint) as x from '" ++ m ++ "') select sum(u.x) as s from u join '" ++ o ++ "' b on u.k = b.k",
        "with u as (select k, cast(u1 as double) as x from '" ++ m ++ "') select sum(u.x) as s from u join '" ++ o ++ "' b on u.k = b.k",
        "with u as (select k, cast(u8 as decimal(20,0)) as x from '" ++ m ++ "') select sum(u.x) as s from u join '" ++ o ++ "' b on u.k = b.k",
        "with u as (select k, cast(f as double) as x from '" ++ m ++ "') select min(u.x) as lo from u join '" ++ o ++ "' b on u.k = b.k",
        "with u as (select k, cast(i1 as double) as x from '" ++ m ++ "') select sum(u.x) as s from u join '" ++ o ++ "' b on u.k = b.k",
        "with u as (select k, cast(b as boolean) as x from '" ++ m ++ "') select u.x, count(*) as n from u join '" ++ o ++ "' b on u.k = b.k group by u.x",
    };
    const bad_casts = [_]struct { sql: []const u8, want: bind.Decline }{
        // parser.bindSyntax raises Unsigned64Operand, which bindArmItem declines as .select_item.
        .{ .sql = "with u as (select k, cast(u8 as bigint) as x from '" ++ m ++ "') select sum(u.x) as s from u join '" ++ o ++ "' b on u.k = b.k", .want = .select_item },
        .{ .sql = "with u as (select k, cast(u8 as double) as x from '" ++ m ++ "') select sum(u.x) as s from u join '" ++ o ++ "' b on u.k = b.k", .want = .select_item },
        // constItem declines unsigned typed_int constants as .column_type.
        .{ .sql = "with u as (select k, cast(18446744073709551615 as ubigint) as x from '" ++ m ++ "') select min(u.x) as lo from u join '" ++ o ++ "' b on u.k = b.k", .want = .column_type },
        .{ .sql = "with u as (select k, cast(4000000000 as uinteger) as x from '" ++ m ++ "') select min(u.x) as lo from u join '" ++ o ++ "' b on u.k = b.k", .want = .column_type },
    };
    const bad_unions = [_][]const u8{
        "with u as (select k, u1 as x from '" ++ m ++ "' union all select k, i1 as x from '" ++ o ++ "') select min(u.x) as lo from u join '" ++ o ++ "' b on u.k = b.k",
        "with u as (select k, u1 as x from '" ++ m ++ "' union all select k, u8 as x from '" ++ o ++ "') select min(u.x) as lo from u join '" ++ o ++ "' b on u.k = b.k",
        "with u as (select k, f as x from '" ++ m ++ "' union all select k, d as x from '" ++ o ++ "') select min(u.x) as lo from u join '" ++ o ++ "' b on u.k = b.k",
    };
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    var why: ?bind.Decline = null;
    for (ok_sqls) |sql| _ = try bind.bindPlan(arena.allocator(), sql, files.interface(), &why, &counts);
    for (bad_casts) |case| {
        try testing.expectError(error.RebuildDeclined, bind.bindPlan(arena.allocator(), case.sql, files.interface(), &why, &counts));
        try testing.expectEqual(@as(?bind.Decline, case.want), why);
    }
    for (bad_unions) |sql| {
        try testing.expectError(error.RebuildDeclined, bind.bindPlan(arena.allocator(), sql, files.interface(), &why, &counts));
        try testing.expectEqual(@as(?bind.Decline, .arm_types), why);
    }
}

test "rebuild bind: row-returning joins bridge ORDER BY and pick repeat vs direct mode" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    const m = testdata ++ "/types_many.parquet";
    const o = testdata ++ "/types_once.parquet";

    // Unordered row join -> direct mode (.rows), no repeat, no order keys.
    counts = .{};
    const unord = try bindFamily(
        arena.allocator(),
        "SELECT a.id, b.id AS j FROM '" ++ m ++ "' a JOIN '" ++ o ++ "' b ON a.k = b.k",
        &files,
        &counts,
    );
    try testing.expectEqual(plan.Mode.rows, unord.mode);
    try testing.expectEqual(@as(?usize, null), unord.result_order.repeat);
    try testing.expectEqual(@as(usize, 0), unord.result_order.keys.len);
    try testing.expectEqual(@as(usize, 1), counts.parses);

    // Eligible ordered non-float row join -> ResultOrder.repeat semantics with one count(*) and NO second parse.
    counts = .{};
    const ord = try bindFamily(
        arena.allocator(),
        "SELECT a.b AS flag FROM '" ++ m ++ "' a JOIN '" ++ o ++ "' b ON a.k = b.k ORDER BY b.id DESC, flag NULLS FIRST LIMIT 4 OFFSET 1",
        &files,
        &counts,
    );
    try testing.expectEqual(plan.Mode.aggregate, ord.mode);
    try testing.expectEqual(@as(?usize, 2), ord.result_order.repeat);
    try testing.expectEqual(@as(usize, 1), ord.aggregate.calls.len);
    try testing.expectEqual(@import("../../core/expr/agg.zig").AggFunc.count, ord.aggregate.calls[0].func);
    try testing.expectEqual(@as(usize, 1), counts.parses);
    try testing.expectEqual(@as(usize, 2), ord.result_order.keys.len);
    try testing.expectEqual(@as(usize, 1), ord.result_order.keys[0].column);
    try testing.expect(ord.result_order.keys[0].descending);
    try testing.expectEqual(@as(usize, 0), ord.result_order.keys[1].column);
    try testing.expect(ord.result_order.keys[1].nulls_first);

    // Positional and quoted qualified ORDER BY terms bridge through resultOrder(false).
    const pos_ord = try bindFamily(
        arena.allocator(),
        "SELECT a.id, b.u1 FROM '" ++ m ++ "' a JOIN '" ++ o ++ "' b ON a.k = b.k ORDER BY 2 DESC, \"a\".\"id\"",
        &files,
        &counts,
    );
    try testing.expectEqual(plan.Mode.aggregate, pos_ord.mode);
    try testing.expectEqual(@as(usize, 1), pos_ord.result_order.keys[0].column);
    try testing.expect(pos_ord.result_order.keys[0].descending);
    try testing.expectEqual(@as(usize, 0), pos_ord.result_order.keys[1].column);

    // DOUBLE in SELECT or FLOAT/DOUBLE in hidden ORDER BY stays on direct mode (.rows).
    inline for (.{
        "SELECT a.id, a.d FROM '" ++ m ++ "' a JOIN '" ++ o ++ "' b ON a.k = b.k ORDER BY a.id",
        "SELECT a.id FROM '" ++ m ++ "' a JOIN '" ++ o ++ "' b ON a.k = b.k ORDER BY a.d LIMIT 3",
        "SELECT a.id FROM '" ++ m ++ "' a JOIN '" ++ o ++ "' b ON a.k = b.k ORDER BY a.f LIMIT 3",
    }) |sql| {
        const flt = try bindFamily(arena.allocator(), sql, &files, &counts);
        try testing.expectEqual(plan.Mode.rows, flt.mode);
        try testing.expectEqual(@as(?usize, null), flt.result_order.repeat);
        try testing.expectEqual(@as(usize, 1), flt.result_order.keys.len);
    }

    // Visible row-output FLOAT columns decline by name (DOUBLE remains allowed).
    try expectPlanDecline(.column_type, "SELECT a.id, a.f FROM '" ++ m ++ "' a JOIN '" ++ o ++ "' b ON a.k = b.k");
    try expectPlanDecline(.column_type, "SELECT a.id, a.f FROM '" ++ m ++ "' a JOIN '" ++ o ++ "' b ON a.k = b.k ORDER BY a.id");

    // Unsupported row-returning shapes and scalar aggregate OFFSET stay declined by name.
    try expectPlanDecline(.select_item, "SELECT * FROM '" ++ m ++ "' a JOIN '" ++ o ++ "' b ON a.k = b.k");
    try expectPlanDecline(.select_item, "SELECT a.id + 1 AS x FROM '" ++ m ++ "' a JOIN '" ++ o ++ "' b ON a.k = b.k");
    try expectPlanDecline(.select_item, "SELECT a.id, b.id FROM '" ++ m ++ "' a JOIN '" ++ o ++ "' b ON a.k = b.k");
    try expectPlanDecline(.order_key, "SELECT a.id FROM '" ++ m ++ "' a JOIN '" ++ o ++ "' b ON a.k = b.k ORDER BY a.id + b.id");
    try expectPlanDecline(.clause, "SELECT count(*) AS n FROM '" ++ m ++ "' a JOIN '" ++ o ++ "' b ON a.k = b.k LIMIT 1 OFFSET 0");
    try expectPlanDecline(.clause, "SELECT count(*) AS n FROM '" ++ m ++ "' a JOIN '" ++ o ++ "' b ON a.k = b.k LIMIT 1 OFFSET 1");
}

test "rebuild bind: rewritePred short-circuits constant AND to false and OR to true per arm" {
    const tmany = "'src/engine/rebuild/testdata/types_many.parquet'";
    const tonce = "'src/engine/rebuild/testdata/types_once.parquet'";
    const prefix = "WITH u AS (SELECT k, 1 AS tag, id FROM " ++ tmany ++ " UNION ALL SELECT k, 2 AS tag, id FROM " ++ tonce ++
        ") SELECT u.tag, count(*) AS n FROM u JOIN " ++ tonce ++ " b ON u.k = b.k WHERE ";
    const suffix = " GROUP BY u.tag ORDER BY u.tag";

    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};

    const p_and = try bindFamily(arena.allocator(), prefix ++ "(u.tag = 2 AND u.id < 5) OR u.id = 10" ++ suffix, &files, &counts);
    try testing.expect(!p_and.relations[0].arms[0].empty);
    try testing.expect(p_and.relations[0].arms[0].filter != null);
    try testing.expect(!p_and.relations[0].arms[1].empty);
    try testing.expect(p_and.relations[0].arms[1].filter != null);

    const p_and_empty = try bindFamily(arena.allocator(), prefix ++ "(u.tag = 2 AND u.id < 5) OR (u.tag = 3 AND u.id > 10)" ++ suffix, &files, &counts);
    try testing.expect(p_and_empty.relations[0].arms[0].empty);
    try testing.expect(!p_and_empty.relations[0].arms[1].empty);
    try testing.expect(p_and_empty.relations[0].arms[1].filter != null);

    const p_or = try bindFamily(arena.allocator(), prefix ++ "u.tag = 1 OR u.id < 5" ++ suffix, &files, &counts);
    try testing.expect(!p_or.relations[0].arms[0].empty);
    try testing.expect(p_or.relations[0].arms[0].filter == null);
    try testing.expect(!p_or.relations[0].arms[1].empty);
    try testing.expect(p_or.relations[0].arms[1].filter != null);
}

test "rebuild bind: glob order, settled types and one open for overlapping inputs" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    // Frozen db97b030: {"ss_quantity":10,"profit":3.00,"n":3}
    //                  {"ss_quantity":11,"profit":3.00,"n":3}
    const sql = "select s.ss_quantity, sum(s.ss_net_profit) as profit, count(*) as n from '" ++
        testdata ++ "/*store_sales.parquet' s join '" ++ testdata ++ "/int_widens_store_sales.parquet' d" ++
        " on s.ss_quantity = d.ss_quantity group by s.ss_quantity";
    const p = try bindFamily(arena.allocator(), sql, &files, &counts);
    const s = p.relations[0];
    const d = p.relations[1];
    try testing.expectEqual(1, counts.parses);
    try testing.expectEqual(3, files.file_opens);
    try testing.expectEqual(3, files.footer_reads);
    try testing.expectEqual(3, s.arms.len);
    try testing.expectEqualStrings(testdata ++ "/empty_widen_store_sales.parquet", s.arms[0].path);
    try testing.expectEqual(d.arms[0].source, s.arms[1].source);
    try testing.expectEqualStrings(testdata ++ "/store_sales.parquet", s.arms[2].path);
    try testing.expectEqual(.i64, s.types[0].int);
    try testing.expectEqual(.i32, d.types[0].int);
    try testing.expectEqual(2, s.types[1].decimal.scale);
}

test "rebuild bind: a glob's DECIMAL comparison binds once per arm at the settled scale" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var files: sources.Sources = .{ .arena = arena.allocator() };
    defer files.deinit();
    var counts: bind.Counts = .{};
    // Frozen db97b030: {"p":6.00,"n":6}
    const sql = "select sum(s.ss_net_profit) as p, count(*) as n from '" ++ testdata ++
        "/*store_sales.parquet' s join '" ++ testdata ++ "/int_widens_store_sales.parquet' d" ++
        " on s.ss_quantity = d.ss_quantity where s.ss_net_profit > 0.50";
    const p = try bindFamily(arena.allocator(), sql, &files, &counts);
    for (p.relations[0].arms) |arm| {
        const pred = arm.filter orelse return error.TestUnexpectedResult;
        try testing.expect(pred == .decimal);
        try testing.expectEqual(50, pred.decimal.value);
    }
    try testing.expect(p.relations[1].arms[0].filter == null);
}
