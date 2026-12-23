//! A row group is a source tile. Its bytes and any dictionary share the same lifetime.
const std = @import("std");
const C = @import("../contract.zig");
const schema = @import("../../core/schema.zig");
const frame = @import("../../core/parquet/frame.zig");
const Segment = @import("cuts.zig").Segment;
const forFilterOnly = @import("cuts.zig").forFilterOnly;
const lanesKept = @import("cuts.zig").lanesKept;
const decode = @import("../../core/consumer/column.zig");
const DecodeOptions = @import("../../core/parquet/column.zig").DecodeOptions;
const RGSrc = @import("../../core/consumer/types.zig").RGSrc;
const fast = @import("../../core/writer/fastpath.zig");
const A = std.mem.Allocator;

pub const Group = struct {
    meta: *const schema.FileMetaData,
    rg: *const schema.RowGroup,
    segment: Segment,
    /// The filter every row is known to pass. The columns only it needs are then neither fetched nor decoded.
    passed: ?C.ProgramId = null,
    bytes: fast.ByteRange,

    pub fn init(
        meta: *const schema.FileMetaData,
        n: usize,
        rg: *const schema.RowGroup,
        len: usize,
        plan: C.ReadPlan,
    ) !Group {
        const rows = std.math.cast(usize, rg.num_rows) orelse return error.BadMetadata;
        const segment: Segment = .{ .n = n, .rows = rows, .footer = .{ .meta = meta, .rg = rg } };
        const passed = segment.passes(plan);
        var lo = len;
        var hi: usize = 0;
        if (plan.mode == .raw) {
            const span = try fast.rowGroupByteRange(rg, len) orelse return error.InvalidColumnOffsets;
            lo = span.start;
            hi = lo + span.len;
        } else for (plan.columns) |id| {
            if (id.index() >= rg.columns.items.len) return error.BadColumn;
            if (passed != null and forFilterOnly(plan, id)) continue;
            const cm = rg.columns.items[id.index()].meta_data orelse return error.BadMetadata;
            const span = fast.chunkRange(&cm, len) orelse return error.InvalidColumnOffsets;
            lo = @min(lo, span.start);
            hi = @max(hi, span.start + span.len);
        }
        return .{
            .meta = meta,
            .rg = rg,
            .segment = segment,
            .passed = passed,
            .bytes = .{ .start = lo, .len = hi -| lo },
        };
    }

    pub fn offer(
        g: Group,
        a: A,
        plan: C.ReadPlan,
        buf: []const u8,
        from: usize,
        cuts: []const C.Cut,
    ) !C.Offer {
        const n = g.segment.rows;
        if (from >= n) return error.BadCursor;
        if (plan.mode == .raw and from == 0 and g.segment.judge(cuts) == .every) {
            const desc = try a.create(frame.RawRowGroup);
            desc.* = .{ .meta = g.meta, .rg = g.rg, .byte_origin = g.bytes.start };
            const chunks = try a.alloc([]const u8, g.rg.columns.items.len);
            for (chunks, g.rg.columns.items) |*dst, col| {
                const cm = col.meta_data orelse return error.BadMetadata;
                const span = fast.chunkRange(&cm, g.bytes.start + buf.len) orelse return error.BadRange;
                dst.* = buf[span.start - g.bytes.start ..][0..span.len];
            }
            return .{ .frame = .{
                .format = frame.format,
                .metadata = desc,
                .bytes = buf,
                .chunks = chunks,
                .ordinal = g.segment.n,
                .rows = n,
            } };
        }
        const cols = try a.alloc(C.Column, plan.columns.len);
        for (cols, plan.columns) |*out, id| out.* = try g.column(a, plan, buf, id, from, n - from);
        const keep = try lanesKept(a, plan, cols, n - from, cuts);
        return .{ .tile = .{
            .columns = cols,
            .len = n - from,
            .first = from,
            .keep = keep,
            .passed_filter = g.passed,
        } };
    }

    pub fn omits(g: Group, plan: C.ReadPlan, id: C.ColumnId) bool {
        return g.passed != null and forFilterOnly(plan, id);
    }

    /// Rows `from` to `from + n` of one column, out of the row group's bytes from `g.bytes.start` on.
    pub fn column(g: Group, a: A, plan: C.ReadPlan, buf: []const u8, id: C.ColumnId, from: usize, n: usize) !C.Column {
        if (g.omits(plan, id)) return .{ .data = .omitted };
        const codes = plan.mode == .codes;
        const options: DecodeOptions = .{ .encoded = codes, .any_dictionary = codes };
        const src: RGSrc = .{ .bytes = buf, .byte_origin = g.bytes.start };
        const all = try decode.decodeWriteColumnMaybeCoded(a, g.rg, g.meta, src, id.index(), options, null);
        switch (try all.sliceRows(from, n)) {
            inline else => |col, tag| {
                if (col.max_rep != 0) return error.UnsupportedColumn;
                const valid = try validity(a, col.def_levels, col.max_def, n);
                const data: @FieldType(C.Column, "data") = if (col.codes) |list|
                    .{ .dictionary = .{ .values = try plain(a, tag, col.dict, &.{}), .codes = list } }
                else switch (try plain(a, tag, col.values, valid)) {
                    inline else => |values, t| @unionInit(@FieldType(C.Column, "data"), @tagName(t), values),
                };
                return .{ .valid = valid, .data = data };
            },
        }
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
