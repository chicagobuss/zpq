//! Bind the seven-query family to plans. Sources here is the test stand-in until Runtime's sources.zig lands.

const std = @import("std");
const bind = @import("bind.zig");
const plan = @import("plan.zig");
const local_fs = @import("../../local_fs.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const schema = @import("../../core/schema.zig");
const testing = std.testing;

const sf10 = "/home/userzpq-test-work/070-join-sql/sf10";

const returns_netted =
    \\WITH s AS (SELECT ss_store_sk AS k, ss_sold_date_sk AS d, ss_ext_sales_price AS sale, CAST(0 AS DECIMAL(7,2)) AS ret FROM 'store_sales.parquet' UNION ALL SELECT sr_store_sk AS k, sr_returned_date_sk AS d, CAST(0 AS DECIMAL(7,2)) AS sale, sr_return_amt AS ret FROM 'store_returns.parquet') SELECT st.s_store_id, sum(s.sale) AS sales, sum(s.ret) AS returned, sum(s.sale - s.ret) AS net FROM s JOIN 'date_dim.parquet' dd ON s.d = dd.d_date_sk JOIN 'store.parquet' st ON s.k = st.s_store_sk WHERE dd.d_year = 2000 AND dd.d_moy = 8 GROUP BY st.s_store_id ORDER BY st.s_store_id LIMIT 100
;

const File = struct { mapped: local_fs.Mapped, meta: schema.FileMetaData, stamp: local_fs.Stamp };

const StandIn = struct {
    arena: std.mem.Allocator,
    files: std.ArrayList(File) = .empty,
    n_opens: usize = 0,
    n_footers: usize = 0,

    fn deinit(s: *StandIn) void {
        for (s.files.items) |*f| f.mapped.unmap();
    }

    fn sources(s: *StandIn) plan.Sources {
        return .{
            .ptr = s,
            .identity_fn = identity,
            .meta_fn = meta,
            .opens_fn = opens,
            .footers_fn = footers,
        };
    }

    fn identity(ptr: *anyopaque, path: []const u8) anyerror!plan.Source {
        const s: *StandIn = @ptrCast(@alignCast(ptr));
        const stamp = try local_fs.pathStamp(path);
        for (s.files.items, 0..) |f, i| if (std.meta.eql(f.stamp, stamp)) return @fromBackingInt(@intCast(i));
        const mapped = try local_fs.mapFile(path);
        errdefer mapped.unmap();
        s.n_opens += 1;
        const meta_ = try metadata.open(s.arena, mapped.bytes);
        s.n_footers += 1;
        try s.files.append(s.arena, .{ .mapped = mapped, .meta = meta_, .stamp = stamp });
        return @fromBackingInt(@intCast(s.files.items.len - 1));
    }

    fn meta(ptr: *anyopaque, id: plan.Source) *const schema.FileMetaData {
        const s: *StandIn = @ptrCast(@alignCast(ptr));
        return &s.files.items[@backingInt(id)].meta;
    }

    fn opens(ptr: *anyopaque) usize {
        const s: *StandIn = @ptrCast(@alignCast(ptr));
        return s.n_opens;
    }

    fn footers(ptr: *anyopaque) usize {
        const s: *StandIn = @ptrCast(@alignCast(ptr));
        return s.n_footers;
    }
};

fn resolveSql(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var out = sql;
    inline for (.{ "store_sales", "store_returns", "web_sales", "catalog_sales", "date_dim", "item", "store" }) |name| {
        out = try std.mem.replaceOwned(u8, a, out, "'" ++ name ++ ".parquet'", "'" ++ sf10 ++ "/" ++ name ++ ".parquet'");
    }
    return out;
}

fn bindFamily(arena: std.mem.Allocator, sql: []const u8, stand: *StandIn, counts: *bind.Counts) !plan.Plan {
    var why: ?bind.Decline = null;
    const resolved = try resolveSql(arena, sql);
    return bind.bindPlan(arena, resolved, stand.sources(), &why, counts) catch |err| {
        if (err == error.RebuildDeclined) std.debug.print("declined {s}\n", .{@tagName(why.?)});
        return err;
    };
}

test "rebuild bind: returns_netted prints the A5 plan" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    var stand: StandIn = .{ .arena = arena.allocator() };
    defer stand.deinit();
    var counts: bind.Counts = .{};
    const p = try bindFamily(arena.allocator(), returns_netted, &stand, &counts);
    try testing.expectEqual(@as(usize, 1), counts.parses);
    try testing.expectEqual(@as(usize, 4), stand.sources().file_opens());
    try testing.expectEqual(@as(usize, 4), stand.sources().footer_reads());

    var buf: std.Io.Writer.Allocating = .init(testing.allocator);
    defer buf.deinit();
    try plan.print(&p, &buf.writer, stand.sources());
    const got = buf.written();
    const want =
        \\relations
        \\  s   (Rel 0, fact)  names k, d, sale, ret   types BIGINT, BIGINT, DECIMAL(7,2), DECIMAL(7,2)
        \\      arm 0  store_sales.parquet    leaf ss_store_sk, leaf ss_sold_date_sk, leaf ss_ext_sales_price, constant 0.00
        \\      arm 1  store_returns.parquet    leaf sr_store_sk, leaf sr_returned_date_sk, constant 0.00, leaf sr_return_amt
        \\  dd   (Rel 1)  names d_date_sk, d_year, d_moy   types BIGINT, BIGINT, BIGINT
        \\      one arm, date_dim.parquet   filter d_year = 2000 AND d_moy = 8
        \\  st   (Rel 2)  names s_store_sk, s_store_id   types BIGINT, VARCHAR
        \\      one arm, store.parquet
        \\joins  s.d = dd.d_date_sk (selective), s.k = st.s_store_sk (selective); BIGINT, op .column
        \\group  st.s_store_id (VARCHAR)
        \\aggs   sum(s.sale), sum(s.ret), sum(s.sale - s.ret)      inner type DECIMAL(8,2)
        \\outputs s_store_id VARCHAR, sales DECIMAL(38,2), returned DECIMAL(38,2), net DECIMAL(38,2)
        \\order  s_store_id ascending; limit 100; order_total = true
        \\
    ;
    try testing.expectEqualStrings(want, got);
}
