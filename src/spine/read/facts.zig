//! What the footers of all files together establish for the planner. Whatever one row group leaves open stays unknown:
//! a fact here may choose a plan, so none is an estimate. Which statistics count is `statistics.zig`'s decision.
const std = @import("std");
const C = @import("../contract.zig");
const schema = @import("../../core/schema.zig");
const dec_sum = @import("../../core/dec_sum.zig");
const decimal = @import("../../core/parquet/decimal.zig");
const stats = @import("../../core/parquet/statistics.zig");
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
    var segments: u64 = 0;
    var bytes: u64 = 0;
    for (metas) |*m| for (m.row_groups.items) |rg| {
        segments += 1;
        rows = try std.math.add(u64, rows, std.math.cast(u64, rg.num_rows) orelse return error.BadMetadata);
        if (rg.columns.items.len != fields.len) return error.BadMetadata;
    };
    for (columns, fields, 0..) |*out, field, id| {
        out.* = try column(a, metas, field, id, rows);
        if (unsupported[id] != null) out.* = .{ .bytes = out.bytes, .unpacked = out.unpacked };
        bytes = try std.math.add(u64, bytes, out.bytes.?);
    }
    return .{ .rows = rows, .segments = segments, .bytes = bytes, .columns = columns };
}

fn column(a: A, metas: []const schema.FileMetaData, field: C.Field, id: usize, rows: u64) !C.ColumnFacts {
    var bytes: u64 = 0;
    var unpacked: ?u64 = 0;
    var nulls: ?u64 = 0;
    var bounds: Bounds = .none;
    var nan: enum { no, unknown, yes } = .no;
    for (metas) |*m| for (m.row_groups.items) |*rg| {
        const cm = rg.columns.items[id].meta_data orelse return error.BadMetadata;
        const size = (chunkRange(&cm, std.math.maxInt(usize)) orelse return error.InvalidColumnOffsets).len;
        bytes = try std.math.add(u64, bytes, size);
        const plain = std.math.cast(u64, cm.total_uncompressed_size);
        unpacked = if (unpacked != null and plain != null) unpacked.? +| plain.? else null;
        if (rg.num_rows == 0) continue;
        const one = chunk(m, rg, id, field).?;
        const missing = one.nulls;
        nulls = if (nulls != null and missing != null) nulls.? + missing.? else null;
        // A chunk of nothing but NULLs has no bounds and no NaN, and takes nothing away from the others'.
        if (missing == @as(u64, @intCast(rg.num_rows))) continue;
        bounds.widen(one.bounds);
        if (field.lane() == .double and nan != .yes) {
            if (one.nans) |count| {
                if (count > 0) nan = .yes;
            } else nan = .unknown;
        }
    };
    const out: ?C.Range = switch (bounds) {
        .none, .unknown => null,
        .is => |r| switch (r) {
            // The footer these point into may go before the query does.
            .bytes => |x| .{ .bytes = .{ .lower = try a.dupe(u8, x.lower.?), .upper = try a.dupe(u8, x.upper.?) } },
            else => r,
        },
    };
    return .{
        .bytes = bytes,
        .unpacked = unpacked,
        .null_count = nulls,
        .distinct_upper = distinct(field.lane(), out, rows - (nulls orelse 0)),
        .bounds = out,
        .has_nan = switch (nan) {
            .no => false,
            .unknown => null,
            .yes => true,
        },
    };
}

/// What a footer says about one column of one row group. Null for what it leaves open.
pub const Chunk = struct { nulls: ?u64, nans: ?u64, bounds: ?C.Range };

pub fn chunk(m: *const schema.FileMetaData, rg: *const schema.RowGroup, id: usize, field: C.Field) ?Chunk {
    if (id >= rg.columns.items.len) return null;
    const cm = rg.columns.items[id].meta_data orelse return null;
    const st = stats.chunkStats(rg, id, m, .corroborated);
    // A column that can't be NULL needs no count.
    const nulls: ?i64 = if (field.nullable) st.null_count else 0;
    const nans: ?i64 = if (rg.columns.items[id].nan_free) 0 else if (cm.statistics) |s| s.nan_count else null;
    return .{
        .nulls = if (nulls) |n| std.math.cast(u64, n) else null,
        .nans = if (nans) |n| std.math.cast(u64, n) else null,
        .bounds = range(field.meaning, rg, id, m, st),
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

/// Trusted exact bounds of chunk `id` in settled integer/decimal units, carrying source-to-settled scaling and
/// widening (e.g. DECIMAL(9,1) raw `10` -> settled scale-2 `100`, unsigned INT32/INT64 using modern bounds only).
/// Returns null whenever physical bounds are absent or cannot prove settled lane order.
pub fn exactRange(
    rg: *const schema.RowGroup,
    id: usize,
    m: *const schema.FileMetaData,
    st: stats.ChunkStats,
) ?[2]i128 {
    if (id >= rg.columns.items.len) return null;
    const cm = rg.columns.items[id].meta_data orelse return null;
    const b = st.bounds orelse blk: {
        if (m.stored == null) return null;
        const own = m.asStored();
        break :blk stats.chunkStats(rg, id, &own, .corroborated).bounds orelse return null;
    };
    const path = cm.path_in_schema.items;
    const settled_elem = m.settledSchema(path) orelse return null;
    const stored = m.storedSchema(path) orelse return null;
    const raw = storedExactRange(cm, stored.element, b) orelse return null;

    if (decimal.kindFromSchema(&settled_elem)) |to_dec| {
        const from_scale: i32 = if (decimal.kindFromSchema(&stored.element)) |from_dec| from_dec.scale else 0;
        if (to_dec.scale < from_scale or to_dec.scale - from_scale > dec_sum.max_precision) return null;
        const shift: u8 = @intCast(to_dec.scale - from_scale);
        if (shift == 0) return raw;
        const factor = dec_sum.pow10(shift);
        const lo = std.math.mul(i128, raw[0], factor) catch return null;
        const hi = std.math.mul(i128, raw[1], factor) catch return null;
        return .{ lo, hi };
    }
    return raw;
}

fn storedExactRange(cm: schema.ColumnMetaData, elem: schema.SchemaElement, b: stats.Bounds) ?[2]i128 {
    if (decimal.kindFromSchema(&elem)) |k| {
        const lo = decimal.statToI128(b.min, k) orelse return null;
        const hi = decimal.statToI128(b.max, k) orelse return null;
        return .{ lo, hi };
    }
    if (schema.isUnsignedInt(elem)) {
        // Ignore deprecated signed min/max on unsigned columns: only modern min_value/max_value use unsigned order.
        const s = cm.statistics orelse return null;
        if (s.min_value == null or s.max_value == null) return null;
        return switch (cm.type) {
            .INT32 => if (b.min.len >= 4 and b.max.len >= 4) .{
                std.mem.readInt(u32, b.min[0..4], .little),
                std.mem.readInt(u32, b.max[0..4], .little),
            } else null,
            .INT64 => if (b.min.len >= 8 and b.max.len >= 8) .{
                std.mem.readInt(u64, b.min[0..8], .little),
                std.mem.readInt(u64, b.max[0..8], .little),
            } else null,
            else => null,
        };
    }
    if (!stats.signedIntOrder(elem)) return null;
    return switch (cm.type) {
        .INT32 => if (b.min.len >= 4 and b.max.len >= 4) .{
            std.mem.readInt(i32, b.min[0..4], .little),
            std.mem.readInt(i32, b.max[0..4], .little),
        } else null,
        .INT64 => if (b.min.len >= 8 and b.max.len >= 8) .{
            std.mem.readInt(i64, b.min[0..8], .little),
            std.mem.readInt(i64, b.max[0..8], .little),
        } else null,
        else => null,
    };
}

fn range(
    meaning: C.Meaning,
    rg: *const schema.RowGroup,
    id: usize,
    m: *const schema.FileMetaData,
    st: stats.ChunkStats,
) ?C.Range {
    const cm = rg.columns.items[id].meta_data.?;
    switch (meaning.lane()) {
        .boolean => return null,
        .int => {
            const r = exactRange(rg, id, m, st) orelse return null;
            const lo = std.math.cast(i64, r[0]) orelse return null;
            const hi = std.math.cast(i64, r[1]) orelse return null;
            return .{ .int = .{ .lower = lo, .upper = hi } };
        },
        .wide => {
            const r = exactRange(rg, id, m, st) orelse return null;
            return .{ .wide = .{ .lower = r[0], .upper = r[1] } };
        },
        .double => {
            const b = st.bounds orelse return null;
            const stored = m.storedSchema(cm.path_in_schema.items);
            const is_f16 = stored != null and schema.isFloat16(stored.?.element);
            const lo = number(cm.type, is_f16, b.min) orelse return null;
            const hi = number(cm.type, is_f16, b.max) orelse return null;
            if (std.math.isNan(lo) or std.math.isNan(hi)) return null;
            return .{ .double = .{ .lower = lo, .upper = hi } };
        },
        .bytes => {
            const b = st.bounds orelse return null;
            if (m.widened(cm.path_in_schema.items) != null) return null;
            return .{ .bytes = .{ .lower = b.min, .upper = b.max } };
        },
    }
}

fn number(ty: schema.Type, is_f16: bool, v: []const u8) ?f64 {
    return switch (ty) {
        .FLOAT => if (v.len == 4) @as(f32, @bitCast(std.mem.readInt(u32, v[0..4], .little))) else null,
        .DOUBLE => if (v.len == 8) @bitCast(std.mem.readInt(u64, v[0..8], .little)) else null,
        .FIXED_LEN_BYTE_ARRAY => if (is_f16 and v.len == 2)
            @floatCast(@as(f16, @bitCast(std.mem.readInt(u16, v[0..2], .little))))
        else
            null,
        else => null,
    };
}

/// No more distinct values than rows that have one, nor than the bounds have room for.
fn distinct(lane: C.Lane, bounds: ?C.Range, present: u64) u64 {
    const room: u64 = switch (lane) {
        .boolean => 2,
        .int => if (bounds) |b| (@as(u64, @bitCast(b.int.upper.? -% b.int.lower.?)) +| 1) else return present,
        .wide => if (bounds) |b| blk: {
            const span: u128 = @bitCast(b.wide.upper.? -% b.wide.lower.?);
            if (span >= std.math.maxInt(u64)) return present;
            break :blk @as(u64, @intCast(span)) +| 1;
        } else return present,
        .double, .bytes => return present,
    };
    return @min(room, present);
}
