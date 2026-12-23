//! A row group is a source tile. Its bytes and any dictionary share the same lifetime.
const std = @import("std");
const C = @import("../contract.zig");
const schema = @import("../../core/schema.zig");
const column_types = @import("../../core/parquet/column_types.zig");
const decimal = @import("../../core/parquet/decimal.zig");
const int96 = @import("../../core/parquet/int96.zig");
const frame = @import("../../core/parquet/frame.zig");
const filter_eval = @import("../../core/filter/eval.zig");
const Segment = @import("cuts.zig").Segment;
const lanesKept = @import("cuts.zig").lanesKept;
const forFilterOnly = @import("cuts.zig").forFilterOnly;
const decode = @import("../../core/consumer/column.zig");
const column_mod = @import("../../core/parquet/column.zig");
const DecodeOptions = column_mod.DecodeOptions;
const RGSrc = @import("../../core/consumer/types.zig").RGSrc;
const fast = @import("../../core/writer/fastpath.zig");
const A = std.mem.Allocator;

pub const Span = fast.ByteRange;

pub const RowGroup = struct {
    meta: *const schema.FileMetaData,
    rg: *const schema.RowGroup,
    segment: Segment,
    /// The filter every row is known to pass. The columns only it needs are then neither fetched nor decoded.
    passed: ?C.ProgramId = null,
    /// The parts of the file that hold what the plan wants, by offset: at first each column's chunk by itself. A reader
    /// that pays for each request joins some of them (remote.zig). A raw copy wants the row group in one piece.
    spans: []const Span,

    pub fn init(
        a: A,
        meta: *const schema.FileMetaData,
        n: usize,
        rg: *const schema.RowGroup,
        len: usize,
        plan: C.ReadPlan,
    ) !RowGroup {
        const rows = std.math.cast(usize, rg.num_rows) orelse return error.BadMetadata;
        const segment: Segment = .{ .n = n, .rows = rows, .footer = .{ .meta = meta, .rg = rg } };
        const passed = segment.passes(plan);
        var g: RowGroup = .{ .meta = meta, .rg = rg, .segment = segment, .passed = passed, .spans = &.{} };
        if (plan.mode == .raw) {
            const all = try fast.rowGroupByteRange(rg, len) orelse return error.InvalidColumnOffsets;
            g.spans = try a.dupe(Span, &.{all});
            return g;
        }
        var spans: std.ArrayList(Span) = try .initCapacity(a, plan.columns.len);
        for (plan.columns) |id| {
            const span = try g.chunk(plan, id, len) orelse continue;
            if (span.len > 0) spans.appendAssumeCapacity(span);
        }
        std.mem.sort(Span, spans.items, {}, struct {
            fn before(_: void, x: Span, y: Span) bool {
                return x.start < y.start;
            }
        }.before);
        g.spans = spans.items;
        return g;
    }

    /// Where the file of `len` bytes holds a column. Null when nobody will read it.
    pub fn chunk(g: RowGroup, plan: C.ReadPlan, id: C.ColumnId, len: usize) !?Span {
        if (id.index() >= g.rg.columns.items.len) return error.BadColumn;
        if (g.omits(plan, id)) return null;
        const cm = g.rg.columns.items[id.index()].meta_data orelse return error.BadMetadata;
        return fast.chunkRange(&cm, len) orelse error.InvalidColumnOffsets;
    }

    pub fn size(g: RowGroup) usize {
        var n: usize = 0;
        for (g.spans) |span| n +|= span.len;
        return n;
    }

    /// About how much memory the wanted columns take once decoded: their pages, decompressed, and a value for each row.
    pub fn decoded(g: RowGroup, plan: C.ReadPlan) usize {
        var n: usize = 0;
        for (plan.columns) |id| {
            if (g.omits(plan, id) or id.index() >= g.rg.columns.items.len) continue;
            const cm = g.rg.columns.items[id.index()].meta_data orelse continue;
            const se = g.meta.settledSchema(cm.path_in_schema.items);
            const value: usize = if (se != null and decimal.kindFromSchema(&se.?) != null) blk: {
                const k = decimal.kindFromSchema(&se.?).?;
                const narrow = k.precision <= 18;
                const dst: usize = if (narrow) 8 else @sizeOf(i128);
                if (g.meta.widened(cm.path_in_schema.items) != null) {
                    // Widened/rescaled decimals go through decodeWriteColumnMaybeCoded (f64 view + exact + tile).
                    break :blk 8 + @sizeOf(i128) + dst;
                }
                break :blk switch (cm.type) {
                    .INT32 => 4 + dst,
                    .INT64 => if (narrow) 8 else 8 + dst,
                    .FIXED_LEN_BYTE_ARRAY => if (narrow) @as(usize, @sizeOf(i128) + 8) else @sizeOf(i128),
                    .BYTE_ARRAY => @sizeOf(C.Text) + if (narrow) @as(usize, @sizeOf(i128) + 8) else @sizeOf(i128),
                    else => @sizeOf(i128),
                };
            } else switch (cm.type) {
                .BOOLEAN => 1,
                .INT32, .FLOAT => 4 + 8, // as it is stored, then widened
                .INT64 => if (se != null and schema.isUnsignedInt64(se.?)) 8 + @sizeOf(i128) else 8,
                .DOUBLE => 8,
                .INT96 => @sizeOf(i128),
                .FIXED_LEN_BYTE_ARRAY => blk: {
                    const width: usize = if (se) |e| if (e.type_length) |l| if (l > 0) @intCast(l) else 0 else 0 else 0;
                    break :blk @max(@sizeOf(i128), @sizeOf(C.Text) +| width);
                },
                else => @sizeOf(C.Text),
            };
            const level = 4; // whether it is NULL
            n +|= std.math.lossyCast(usize, cm.total_uncompressed_size) +| g.segment.rows *| (value + level);
        }
        return n;
    }

    /// About how much a worker holds of it at a time: a tile of at most `rows` rows, and a page of each column.
    pub fn held(g: RowGroup, plan: C.ReadPlan, rows: usize) usize {
        const all = g.decoded(plan);
        if (g.segment.rows <= rows) return all;
        var pages: usize = 0;
        for (plan.columns) |id| {
            if (g.omits(plan, id) or id.index() >= g.rg.columns.items.len) continue;
            const cm = g.rg.columns.items[id.index()].meta_data orelse continue;
            pages +|= @min(1 << 20, std.math.lossyCast(usize, cm.total_uncompressed_size));
        }
        return @min(all, pages +| @as(usize, @intCast(@as(u128, all) * rows / g.segment.rows)));
    }

    /// For a raw copy: the row group as it is in the file, if every row of it is wanted. `bytes` are those of its span.
    pub fn whole(g: RowGroup, a: A, bytes: []const u8, from: usize, cuts: []const C.Cut) !?C.Offer {
        if (from != 0 or g.segment.judge(cuts) != .every or column_types.converted(g.meta, null)) return null;
        const raw = try a.create(frame.RawRowGroup);
        raw.* = .{ .meta = g.meta, .rg = g.rg, .byte_origin = g.spans[0].start };
        return .{ .frame = .{
            .segment = g.segment.n,
            .rows = g.segment.rows,
            .format = frame.format,
            .metadata = raw,
            .bytes = bytes,
            .retain = retain,
        } };
    }

    /// `parts` are the bytes of `spans`, one for one.
    pub fn offer(
        g: RowGroup,
        a: A,
        plan: C.ReadPlan,
        parts: []const []const u8,
        from: usize,
        cuts: []const C.Cut,
    ) !C.Offer {
        const n = g.segment.rows;
        if (from >= n) return error.BadCursor;
        if (plan.mode == .raw) if (try g.whole(a, parts[0], from, cuts)) |f| return f;
        const cols = try a.alloc(C.Column, plan.columns.len);
        for (cols, plan.columns) |*out, id| out.* = try g.column(a, plan, parts, id, from, n - from);
        const keep = try lanesKept(a, plan, cols, n - from, cuts);
        return .{ .tile = .{
            .columns = cols,
            .len = n - from,
            .segment = g.segment.n,
            .first = from,
            .keep = keep,
            .passed_filter = g.passed,
        } };
    }

    pub fn omits(g: RowGroup, plan: C.ReadPlan, id: C.ColumnId) bool {
        return g.passed != null and forFilterOnly(plan, id);
    }

    /// Rows `from` to `from + n` of one column, counted from where the bytes begin. That can be inside the segment
    /// (strip.zig), and then `rg` says how many rows they hold.
    pub fn column(
        g: RowGroup,
        a: A,
        plan: C.ReadPlan,
        parts: []const []const u8,
        id: C.ColumnId,
        from: usize,
        n: usize,
    ) !C.Column {
        if (g.omits(plan, id)) return .{ .data = .omitted };
        const cm = g.rg.columns.items[id.index()].meta_data orelse return error.BadMetadata;
        const settled = g.meta.settledSchema(cm.path_in_schema.items) orelse return error.BadMetadata;
        const meaning = @import("describe.zig").meaningOf(&settled) orelse return error.UnsupportedColumn;
        return as(meaning, try g.decodeColumn(a, plan, parts, id, from, n));
    }

    fn decodeColumn(
        g: RowGroup,
        a: A,
        plan: C.ReadPlan,
        parts: []const []const u8,
        id: C.ColumnId,
        from: usize,
        n: usize,
    ) !C.Column {
        const codes = plan.mode == .codes;
        const options: DecodeOptions = .{ .encoded = codes, .any_dictionary = codes };
        const want = try g.chunk(plan, id, std.math.maxInt(usize)) orelse return error.BadColumn;
        const src: RGSrc = for (g.spans, parts) |span, bytes| {
            if (span.start > want.start or want.start - span.start + want.len > span.len) continue;
            break .{ .bytes = bytes, .byte_origin = span.start };
        } else return error.BadRange;
        const cm = g.rg.columns.items[id.index()].meta_data orelse return error.BadMetadata;
        const settled_elem = g.meta.settledSchema(cm.path_in_schema.items);
        // Its type says nothing about the values, since there are none: they are NULLs of the type all files agree on.
        if (g.meta.storedSchema(cm.path_in_schema.items)) |own| if (own.element.isNullType()) {
            const settled = settled_elem orelse return error.BadMetadata;
            const meaning = @import("describe.zig").meaningOf(&settled) orelse return error.UnsupportedColumn;
            const all = try decode.decodeWriteColumnMaybeCoded(a, g.rg, g.meta, src, id.index(), options, null);
            switch (try all.sliceRows(from, n)) {
                inline else => |col| {
                    if (col.max_rep != 0) return error.UnsupportedColumn;
                    const levels = col.def_levels orelse return error.UnexpectedPage;
                    if (levels.len != n) return error.BadColumn;
                    for (levels) |level| if (level >= col.max_def) return error.UnexpectedPage;
                },
            }
            return nulls(a, meaning.lane(), n);
        };
        if (cm.type == .INT96) {
            const chunk_opts = column_mod.chunkOptions(options, g.meta, cm);
            const buf_off = want.start - @as(usize, @intCast(src.byte_origin));
            if (buf_off + want.len > src.bytes.len) return error.BadRange;
            const levels = g.meta.storedLevels(cm.path_in_schema.items);
            const n_leaves: usize = std.math.cast(usize, cm.num_values) orelse return error.BadMetadata;
            var col = try int96.decodeColumnAsI128Nanos(a, src.bytes[buf_off..][0..want.len], cm.codec, levels, n_leaves, chunk_opts.page_bytes_limit);
            if (g.meta.widened(cm.path_in_schema.items)) |w| col = try decode.liftLevels(a, col, w.lift);
            if (col.max_rep != 0 or col.values.len != g.rg.num_rows) return error.UnsupportedColumn;
            const sliced_col = try (filter_eval.Batch.Column{ .i128 = col }).sliceRows(from, n);
            const c128 = sliced_col.i128;
            const valid = try validity(a, c128.def_levels, c128.max_def, n);
            return .{ .valid = valid, .data = .{ .wide = c128.values } };
        }
        if (settled_elem) |se| if (decimal.kindFromSchema(&se)) |k| {
            const narrow = k.precision <= 18;
            if (g.meta.widened(cm.path_in_schema.items) == null) {
                // Exact-only decode: skip the unused f64 view altogether.
                const chunk_opts = column_mod.chunkOptions(.{
                    .encoded = codes,
                    .any_dictionary = codes,
                    .decimal_exact_only = true,
                }, g.meta, cm);
                const buf_off = want.start - @as(usize, @intCast(src.byte_origin));
                if (buf_off + want.len > src.bytes.len) return error.BadRange;
                const raw_chunk = src.bytes[buf_off..][0..want.len];
                const levels = g.meta.storedLevels(cm.path_in_schema.items);
                if (levels.max_rep != 0) return error.UnsupportedColumn;
                const n_leaves: usize = std.math.cast(usize, cm.num_values) orelse return error.BadMetadata;
                const exact_col: filter_eval.Batch.Column = switch (k.physical) {
                    .INT32 => (if (codes) try decode.codedOrValues(i32, .i32, a, raw_chunk, cm, levels, n_leaves, chunk_opts, null) else null) orelse
                        try decimal.decodeAggregateColumn(a, raw_chunk, cm.codec, levels, n_leaves, k, chunk_opts, null),
                    .INT64 => (if (codes) try decode.codedOrValues(i64, .i64, a, raw_chunk, cm, levels, n_leaves, chunk_opts, null) else null) orelse
                        try decimal.decodeAggregateColumn(a, raw_chunk, cm.codec, levels, n_leaves, k, chunk_opts, null),
                    .FIXED_LEN_BYTE_ARRAY, .BYTE_ARRAY => .{
                        .i128 = try decimal.decodeColumnAsI128WithOptions(a, raw_chunk, cm.codec, levels, n_leaves, k, chunk_opts),
                    },
                    else => return error.UnsupportedColumn,
                };
                const exact_rows = switch (exact_col) {
                    inline else => |c| c.rowCount(),
                };
                if (exact_rows != g.rg.num_rows) return error.ColumnRowCountMismatch;
                const exact_sliced = try exact_col.sliceRows(from, n);
                return switch (exact_sliced) {
                    inline .i32, .i64, .i128 => |col, tag| blk: {
                        const valid = try validity(a, col.def_levels, col.max_def, n);
                        if (col.codes) |list| {
                            const d = @unionInit(filter_eval.Exact, @tagName(tag), col.dict);
                            break :blk .{ .valid = valid, .data = .{ .dictionary = .{
                                .values = try decimalPlain(a, narrow, d, &.{}),
                                .codes = list,
                            } } };
                        }
                        const v = @unionInit(filter_eval.Exact, @tagName(tag), col.values);
                        break :blk .{ .valid = valid, .data = switch (try decimalPlain(a, narrow, v, valid)) {
                            .int => |vals| .{ .int = vals },
                            .wide => |vals| .{ .wide = vals },
                            else => unreachable,
                        } };
                    },
                    else => return error.UnsupportedColumn,
                };
            }
        };
        const all = try decode.decodeWriteColumnMaybeCoded(a, g.rg, g.meta, src, id.index(), options, null);
        const sliced = try all.sliceRows(from, n);
        if (settled_elem) |se| if (decimal.kindFromSchema(&se)) |k| {
            const col = switch (sliced) {
                .f64 => |c| c,
                else => return error.UnsupportedColumn,
            };
            if (col.max_rep != 0) return error.UnsupportedColumn;
            const valid = try validity(a, col.def_levels, col.max_def, n);
            const narrow = k.precision <= 18;
            if (col.codes) |list| {
                const du = col.dict_unscaled orelse return error.UnsupportedColumn;
                return .{ .valid = valid, .data = .{ .dictionary = .{
                    .values = try decimalPlain(a, narrow, du, &.{}),
                    .codes = list,
                } } };
            }
            const u = col.unscaled orelse return error.UnsupportedColumn;
            return .{ .valid = valid, .data = switch (try decimalPlain(a, narrow, u, valid)) {
                .int => |v| .{ .int = v },
                .wide => |v| .{ .wide = v },
                else => unreachable,
            } };
        };
        const unsigned_32 = if (settled_elem) |se| schema.isUnsignedIntTo32(se) else false;
        const unsigned_64 = if (settled_elem) |se| schema.isUnsignedInt64(se) else false;
        switch (sliced) {
            inline else => |col, tag| {
                if (col.max_rep != 0) return error.UnsupportedColumn;
                const valid = try validity(a, col.def_levels, col.max_def, n);
                const data: @FieldType(C.Column, "data") = if (col.codes) |list|
                    .{ .dictionary = .{ .values = try plain(a, tag, col.dict, &.{}, unsigned_32, unsigned_64), .codes = list } }
                else switch (try plain(a, tag, col.values, valid, unsigned_32, unsigned_64)) {
                    inline else => |values, t| @unionInit(@FieldType(C.Column, "data"), @tagName(t), values),
                };
                return .{ .valid = valid, .data = data };
            },
        }
    }
};

/// The steps go by the lane that a column's meaning has, and read no other. So none leaves the reader in another one.
fn as(meaning: C.Meaning, col: C.Column) !C.Column {
    const lane: C.Lane = switch (col.data) {
        .dictionary => |d| std.meta.activeTag(d.values),
        .omitted => return error.BadColumn,
        inline else => |_, tag| @field(C.Lane, @tagName(tag)),
    };
    return if (lane == meaning.lane()) col else error.BadColumn;
}

/// `n` rows that are all NULL.
pub fn nulls(a: A, lane: C.Lane, n: usize) !C.Column {
    const valid = try a.alloc(u64, (n + 63) / 64);
    @memset(valid, 0);
    switch (lane) {
        inline else => |tag| {
            const values = try a.alloc(@typeInfo(@FieldType(C.Plain, @tagName(tag))).pointer.child, n);
            @memset(values, switch (tag) {
                .boolean => false,
                .bytes => "",
                else => 0,
            });
            return .{ .valid = valid, .data = @unionInit(@FieldType(C.Column, "data"), @tagName(tag), values) };
        },
    }
}

/// A raw row group that needs neither the file nor the reader any more.
pub fn retain(f: C.Frame, a: A) !C.Frame {
    const raw: *const frame.RawRowGroup = @ptrCast(@alignCast(f.metadata orelse return error.BadMetadata));
    const own = try a.create(frame.RawRowGroup);
    own.* = try raw.clone(a);
    var kept = f;
    kept.metadata = own;
    kept.bytes = try a.dupe(u8, f.bytes);
    return kept;
}

/// The levels of most columns that may be NULL say that no row is. Then nobody needs bits.
pub fn validity(a: A, levels: ?[]const u32, present: u32, n: usize) ![]const u64 {
    const def = levels orelse return &.{};
    if (def.len != n) return error.BadColumn;
    if (n == 0 or std.mem.min(u32, def) >= present) return &.{};
    const bits = try a.alloc(u64, (n + 63) / 64);
    for (bits, 0..) |*word, k| {
        word.* = 0;
        for (def[k * 64 .. @min(n, (k + 1) * 64)], 0..) |d, i| {
            word.* |= @as(u64, @intFromBool(d >= present)) << @intCast(i);
        }
    }
    return bits;
}

fn decimalPlain(a: A, narrow: bool, exact: filter_eval.Exact, valid: []const u64) !C.Plain {
    if (narrow) {
        return switch (exact) {
            .i64 => |vals| .{ .int = vals },
            .i32 => |vals| blk: {
                const out = try a.alloc(i64, vals.len);
                for (out, vals, 0..) |*dst, v, i| if (C.isSet(valid, i)) {
                    dst.* = v;
                } else {
                    dst.* = 0;
                };
                break :blk .{ .int = out };
            },
            .i128 => |vals| blk: {
                const out = try a.alloc(i64, vals.len);
                for (out, vals, 0..) |*dst, v, i| if (C.isSet(valid, i)) {
                    dst.* = std.math.cast(i64, v) orelse return error.Overflow;
                } else {
                    dst.* = 0;
                };
                break :blk .{ .int = out };
            },
        };
    }
    return switch (exact) {
        .i128 => |vals| .{ .wide = vals },
        inline .i32, .i64 => |vals| blk: {
            const out = try a.alloc(i128, vals.len);
            for (out, vals, 0..) |*dst, v, i| if (C.isSet(valid, i)) {
                dst.* = v;
            } else {
                dst.* = 0;
            };
            break :blk .{ .wide = out };
        },
    };
}

fn plain(a: A, comptime tag: anytype, values: anytype, valid: []const u64, unsigned_32: bool, unsigned_64: bool) !C.Plain {
    return switch (tag) {
        .i64 => if (unsigned_64) blk: {
            const wide = try a.alloc(i128, values.len);
            for (wide, values, 0..) |*dst, v, i| dst.* = if (C.isSet(valid, i)) @as(u64, @bitCast(v)) else 0;
            break :blk .{ .wide = wide };
        } else .{ .int = values },
        .i128 => .{ .wide = values },
        .f64 => .{ .double = values },
        .string => .{ .bytes = values },
        .boolean => .{ .boolean = values },
        .i32 => blk: {
            const wide = try a.alloc(i64, values.len);
            for (wide, values, 0..) |*dst, v, i| {
                if (!C.isSet(valid, i)) {
                    dst.* = 0;
                } else if (unsigned_32) {
                    dst.* = @as(u32, @bitCast(v));
                } else {
                    dst.* = v;
                }
            }
            break :blk .{ .int = wide };
        },
        .f32 => blk: {
            const wide = try a.alloc(f64, values.len);
            for (wide, values, 0..) |*dst, v, i| dst.* = if (C.isSet(valid, i)) v else 0;
            break :blk .{ .double = wide };
        },
    };
}

test "spine read: a column gets bits only if one of its rows is NULL" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var levels: [130]u32 = @splat(2);
    for ([_]usize{ 0, 1, 63, 64, 65, 130 }) |n| {
        try t.expectEqual(0, (try validity(arena.allocator(), levels[0..n], 2, n)).len);
        for (0..n) |absent| {
            levels[absent] = @intCast(absent % 2); // NULL itself, or something around it is
            defer levels[absent] = 2;
            const bits = try validity(arena.allocator(), levels[0..n], 2, n);
            try t.expectEqual((n + 63) / 64, bits.len);
            for (0..n) |i| try t.expectEqual(i != absent, C.isSet(bits, i));
        }
    }
    try t.expectError(error.BadColumn, validity(arena.allocator(), &levels, 2, 129));
}

test "spine read: a column leaves the reader only in the lane of its type" {
    const t = std.testing;
    const int: C.Column = .{ .data = .{ .int = &.{1} } };
    const codes: C.Column = .{ .data = .{ .dictionary = .{ .values = .{ .int = &.{1} }, .codes = &.{0} } } };
    for ([_]C.Column{ int, codes }) |col| {
        try t.expectEqual(col, try as(.date, col));
        try t.expectError(error.BadColumn, as(.int96, col));
        try t.expectError(error.BadColumn, as(.text, col));
    }
}
