//! A row group is a source tile. Its bytes and any dictionary share the same lifetime.
const std = @import("std");
const C = @import("../contract.zig");
const schema = @import("../../core/schema.zig");
const stats = @import("../../core/parquet/statistics.zig");
const frame = @import("../../core/parquet/frame.zig");
const prune = @import("../../core/filter/prune.zig");
const Filter = @import("../../core/filter/ast.zig").Filter;
const decode = @import("../../core/consumer/column.zig");
const fast = @import("../../core/writer/fastpath.zig");
const A = std.mem.Allocator;

pub const Group = struct {
    meta: *const schema.FileMetaData,
    rg: *const schema.RowGroup,
    bytes: fast.ByteRange,

    pub fn init(meta: *const schema.FileMetaData, rg: *const schema.RowGroup, len: usize, plan: C.ReadPlan) !Group {
        var lo = len;
        var hi: usize = 0;
        if (plan.mode == .raw) {
            const span = try fast.rowGroupByteRange(rg, len) orelse return error.InvalidColumnOffsets;
            lo = span.start;
            hi = lo + span.len;
        } else for (plan.columns) |id| {
            if (id >= rg.columns.items.len) return error.BadColumn;
            const cm = rg.columns.items[id].meta_data orelse return error.BadMetadata;
            const span = fast.chunkRange(&cm, len) orelse return error.InvalidColumnOffsets;
            lo = @min(lo, span.start);
            hi = @max(hi, span.start + span.len);
        }
        return .{ .meta = meta, .rg = rg, .bytes = .{ .start = lo, .len = hi -| lo } };
    }

    pub fn skip(g: Group, key: ?C.Id, fb: C.Feedback) bool {
        const id = key orelse return false;
        if (id >= g.rg.columns.items.len) return false;
        const cm = g.rg.columns.items[id].meta_data orelse return false;
        const elem = g.meta.storedSchema(cm.path_in_schema.items) orelse return false;
        if (!stats.signedIntOrder(elem.element)) return false;
        const b = stats.chunkStats(g.rg, id, g.meta, .corroborated).bounds orelse return false;
        const lo = int(cm.type, b.min) orelse return false;
        const hi = int(cm.type, b.max) orelse return false;
        if (fb.lower) |min| if (hi < min) return true;
        if (fb.upper) |max| if (lo > max) return true;
        if (fb.membership) |m| return !m.mayContain(lo, hi);
        return false;
    }
    fn int(t: schema.Type, v: []const u8) ?i64 {
        return switch (t) {
            .INT32 => if (v.len == 4) std.mem.readInt(i32, v[0..4], .little) else null,
            .INT64 => if (v.len == 8) std.mem.readInt(i64, v[0..8], .little) else null,
            else => null,
        };
    }

    // Skipping needs only disjoint bounds. Bypassing the filter needs the
    // existing full-match proof, including a known zero null count.
    fn covers(g: Group, key: ?C.Id, fb: C.Feedback) bool {
        if (fb.membership != null or fb.text_keys != null) return false;
        if (fb.lower == null and fb.upper == null) return true;
        const id = key orelse return false;
        if (id >= g.rg.columns.items.len) return false;
        const cm = g.rg.columns.items[id].meta_data orelse return false;
        switch (cm.type) {
            inline .INT32, .INT64 => |ty| {
                const T = if (ty == .INT32) i32 else i64;
                const tag = if (ty == .INT32) "int32" else "int64";
                if (fb.lower) |lo| {
                    const v = std.math.cast(T, @max(lo, std.math.minInt(T))) orelse return false;
                    const f = @unionInit(Filter, tag, .{ .col_idx = id, .op = .GtEq, .value = v });
                    if (prune.pruneRowGroup(g.rg, f, g.meta) != .always_match) return false;
                }
                if (fb.upper) |hi| {
                    const v = std.math.cast(T, @min(hi, std.math.maxInt(T))) orelse return false;
                    const f = @unionInit(Filter, tag, .{ .col_idx = id, .op = .LtEq, .value = v });
                    if (prune.pruneRowGroup(g.rg, f, g.meta) != .always_match) return false;
                }
                return true;
            },
            else => return false,
        }
    }

    pub fn offer(
        g: Group,
        a: A,
        plan: C.ReadPlan,
        buf: []const u8,
        ordinal: usize,
        from: usize,
        initial: C.Feedback,
        fb: C.Feedback,
    ) !C.Offer {
        const n: usize = @intCast(g.rg.num_rows);
        if (from >= n) return error.BadCursor;
        if (plan.mode == .raw and from == 0 and g.covers(plan.key, initial) and g.covers(plan.key, fb)) {
            const desc = try a.create(frame.RawRowGroup);
            desc.* = .{ .meta = g.meta, .rg = g.rg, .byte_origin = g.bytes.start };
            const chunks = try a.alloc([]const u8, g.rg.columns.items.len);
            for (chunks, g.rg.columns.items) |*dst, col| {
                const cm = col.meta_data orelse return error.BadMetadata;
                const span = fast.chunkRange(&cm, g.bytes.start + buf.len) orelse return error.BadRange;
                dst.* = buf[span.start - g.bytes.start ..][0..span.len];
            }
            return .{ .frame = .{ .format = frame.format, .metadata = desc, .bytes = buf, .chunks = chunks, .ordinal = ordinal, .rows = n } };
        }
        const cols = try a.alloc(C.Column, plan.columns.len);
        for (cols, plan.columns) |*out, id| {
            const physical = try decode.decodeWriteColumnMaybeCoded(a, g.rg, g.meta, .{ .bytes = buf, .byte_origin = g.bytes.start }, id, .{ .encoded = plan.mode == .codes, .any_dictionary = plan.mode == .codes }, null);
            const slice = try physical.sliceRows(from, n - from);
            switch (slice) {
                inline else => |col, tag| {
                    if (col.max_rep != 0) return error.UnsupportedColumn;
                    const valid = try validity(a, col.def_levels, col.max_def, n - from);
                    out.* = .{ .valid = valid, .data = if (col.codes) |codes|
                        .{ .dictionary = .{ .values = try plain(a, tag, col.dict, &.{}), .codes = codes } }
                    else switch (try plain(a, tag, col.values, valid)) {
                        inline else => |values, t| @unionInit(@TypeOf(out.data), @tagName(t), values),
                    } };
                },
            }
        }
        var tile = C.Tile{ .columns = cols, .len = n - from, .first = from };
        const cut = if (fb.text_keys != null) fb else initial;
        if (cut.text_keys) |keys| {
            const key = plan.key orelse return error.BadColumn;
            const i = std.mem.indexOfScalar(C.Id, plan.columns, key) orelse return error.BadColumn;
            tile.keep = try candidates(a, cols[i], tile.len, keys, cut.keep_null);
        }
        return .{ .tile = tile };
    }
};

fn validity(a: A, levels: ?[]const u32, present: u32, n: usize) ![]const u64 {
    const def = levels orelse return &.{};
    if (def.len != n) return error.BadColumn;
    const bits = try a.alloc(u64, (n + 63) / 64);
    @memset(bits, 0);
    for (def, 0..) |d, i| if (d >= present) {
        bits[i / 64] |= @as(u64, 1) << @intCast(i % 64);
    };
    return bits;
}

fn plain(a: A, comptime tag: anytype, values: anytype, valid: []const u64) !C.Plain {
    return switch (tag) {
        .i64 => .{ .int = values },
        .f64 => .{ .double = values },
        .string => .{ .text = values },
        .boolean => .{ .boolean = values },
        .i32, .f32 => blk: {
            const wide = try a.alloc(if (tag == .i32) i64 else f64, values.len);
            for (wide, 0..) |*v, i| if (valid.len == 0 or valid[i / 64] & (@as(u64, 1) << @intCast(i % 64)) != 0) {
                v.* = values[i];
            };
            break :blk if (tag == .i32) .{ .int = wide } else .{ .double = wide };
        },
        else => error.UnsupportedColumn,
    };
}

// Preserve physical row offsets, even when no candidate survived.
fn candidates(a: A, c: C.Column, n: usize, keys: []const C.Text, keep_null: bool) ![]const u64 {
    const bits = try a.alloc(u64, (n + 63) / 64);
    @memset(bits, 0);
    for (0..n) |i| {
        const mask = @as(u64, 1) << @intCast(i % 64);
        if (c.valid.len != 0 and c.valid[i / 64] & mask == 0) {
            if (keep_null) bits[i / 64] |= mask;
            continue;
        }
        const value = switch (c.data) {
            .text => |v| v[i],
            .dictionary => |d| switch (d.values) {
                .text => |v| v[d.codes[i]],
                else => return error.BadColumn,
            },
            else => return error.BadColumn,
        };
        for (keys) |key| if (std.mem.eql(u8, value, key)) {
            bits[i / 64] |= mask;
            break;
        };
    }
    return bits;
}
