//! What the footers of all files together establish for the planner. Whatever one row group leaves open stays unknown:
//! a fact here may choose a plan, so none is an estimate. Which statistics count is `statistics.zig`'s decision.
const std = @import("std");
const C = @import("../contract.zig");
const schema = @import("../../core/schema.zig");
const stats = @import("../../core/parquet/statistics.zig");
const prune = @import("../../core/filter/prune.zig");
const chunkRange = @import("../../core/writer/fastpath.zig").chunkRange;
const A = std.mem.Allocator;

/// `metas` holds one footer per path. Text bounds are copied into `a`. Of a column in `unsupported` only the size is
/// known: its statistics are in an order that we don't know either.
pub fn from(
    a: A,
    metas: []const schema.FileMetaData,
    fields: C.Schema,
    unsupported: []const ?[]const u8,
) !C.Facts {
    const columns = try a.alloc(C.ColumnFacts, fields.len);
    var rows: u64 = 0;
    var bytes: u64 = 0;
    for (metas) |*m| for (m.row_groups.items) |rg| {
        rows = try std.math.add(u64, rows, std.math.cast(u64, rg.num_rows) orelse return error.BadMetadata);
        if (rg.columns.items.len != fields.len) return error.BadMetadata;
    };
    for (columns, fields, 0..) |*out, field, id| {
        out.* = try column(a, metas, field, id, rows);
        if (unsupported[id] != null) out.* = .{ .bytes = out.bytes };
        bytes = try std.math.add(u64, bytes, out.bytes.?);
    }
    return .{ .rows = rows, .bytes = bytes, .columns = columns };
}

fn column(a: A, metas: []const schema.FileMetaData, field: C.Field, id: usize, rows: u64) !C.ColumnFacts {
    var bytes: u64 = 0;
    var nulls: ?u64 = 0;
    var bounds: Bounds = .none;
    var nan: enum { no, unknown, yes } = .no;
    for (metas) |*m| for (m.row_groups.items) |*rg| {
        const cm = rg.columns.items[id].meta_data orelse return error.BadMetadata;
        const size = (chunkRange(&cm, std.math.maxInt(usize)) orelse return error.InvalidColumnOffsets).len;
        bytes = try std.math.add(u64, bytes, size);
        if (rg.num_rows == 0) continue;
        const st = stats.chunkStats(rg, id, m, .corroborated);
        // A column that can't be NULL needs no count.
        const missing: ?i64 = if (field.nullable) st.null_count else 0;
        nulls = if (nulls != null and missing != null) nulls.? + @as(u64, @intCast(missing.?)) else null;
        // A chunk of nothing but NULLs has no bounds and no NaN, and takes nothing away from the others'.
        if (missing == rg.num_rows) continue;
        bounds.widen(range(field.ty, rg, id, m, st));
        if (field.ty == .double and nan != .yes) {
            const count: ?i64 = if (rg.columns.items[id].nan_free) 0 else if (cm.statistics) |s| s.nan_count else null;
            if (count == null or count.? < 0) nan = .unknown else if (count.? > 0) nan = .yes;
        }
    };
    const out: ?C.Range = switch (bounds) {
        .none, .unknown => null,
        .is => |r| switch (r) {
            // The footer these point into may go before the query does.
            .text => |x| .{ .text = .{ .lower = try a.dupe(u8, x.lower.?), .upper = try a.dupe(u8, x.upper.?) } },
            else => r,
        },
    };
    return .{
        .bytes = bytes,
        .null_count = nulls,
        .distinct_upper = distinct(field.ty, out, rows - (nulls orelse 0)),
        .bounds = out,
        .has_nan = switch (nan) {
            .no => false,
            .unknown => null,
            .yes => true,
        },
    };
}

const Bounds = union(enum) {
    none,
    unknown,
    is: C.Range,

    fn widen(b: *Bounds, more: ?C.Range) void {
        const r = more orelse {
            b.* = .unknown;
            return;
        };
        switch (b.*) {
            .unknown => {},
            .none => b.* = .{ .is = r },
            .is => |*have| switch (have.*) {
                inline else => |*x, tag| {
                    const y = @field(r, @tagName(tag));
                    if (less(y.lower.?, x.lower.?)) x.lower = y.lower;
                    if (less(x.upper.?, y.upper.?)) x.upper = y.upper;
                },
            },
        }
    }
    fn less(x: anytype, y: @TypeOf(x)) bool {
        return if (@TypeOf(x) == C.Text) std.mem.lessThan(u8, x, y) else x < y;
    }
};

fn range(
    ty: C.Type,
    rg: *const schema.RowGroup,
    id: usize,
    m: *const schema.FileMetaData,
    st: stats.ChunkStats,
) ?C.Range {
    const b = st.bounds orelse return null;
    const cm = rg.columns.items[id].meta_data.?;
    switch (ty) {
        .boolean => return null,
        .int => {
            const r = prune.integerRange(rg, id, m) orelse return null;
            return .{ .int = .{ .lower = r[0], .upper = r[1] } };
        },
        .double => {
            const lo = number(cm.type, b.min) orelse return null;
            const hi = number(cm.type, b.max) orelse return null;
            if (std.math.isNan(lo) or std.math.isNan(hi)) return null;
            return .{ .double = .{ .lower = lo, .upper = hi } };
        },
        .text => return .{ .text = .{ .lower = b.min, .upper = b.max } },
    }
}

fn number(ty: schema.Type, v: []const u8) ?f64 {
    return switch (ty) {
        .FLOAT => if (v.len == 4) @as(f32, @bitCast(std.mem.readInt(u32, v[0..4], .little))) else null,
        .DOUBLE => if (v.len == 8) @bitCast(std.mem.readInt(u64, v[0..8], .little)) else null,
        else => null,
    };
}

/// No more distinct values than rows that have one, nor than the bounds have room for.
fn distinct(ty: C.Type, bounds: ?C.Range, present: u64) u64 {
    const room: u64 = switch (ty) {
        .boolean => 2,
        .int => if (bounds) |b| (@as(u64, @bitCast(b.int.upper.? -% b.int.lower.?)) +| 1) else return present,
        .double, .text => return present,
    };
    return @min(room, present);
}
