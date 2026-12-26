const std = @import("std");
const decimal_mod = @import("../parquet/decimal.zig");
const page_mod = @import("../parquet/page.zig");
const schema = @import("../schema.zig");
const column_view = @import("../parquet/column_view.zig");
const column_mod = @import("../parquet/column.zig");
const DecodeOptions = column_mod.DecodeOptions;
pub fn defaultVal(comptime T: type) T {
    return switch (T) {
        i32, i64 => 0,
        f32, f64 => 0.0,
        bool => false,
        []const u8 => "",
        else => unreachable,
    };
}

pub fn decodeColumnT(
    comptime T: type,
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
) !column_view.ColumnT(T) {
    return decodeColumnTWithOptions(T, arena, chunk, codec, levels, num_leaves, .{});
}

pub fn decodeColumnTWithOptions(
    comptime T: type,
    arena: std.mem.Allocator,
    chunk: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    num_leaves: usize,
    decode_options: DecodeOptions,
) !column_view.ColumnT(T) {
    var reader = column_mod.ColumnChunkReader(T).initWithOptions(chunk, codec, levels, arena, decode_options, null);
    return decodeWithReader(T, &reader, num_leaves);
}

/// Fixed byte width of a FIXED_LEN_BYTE_ARRAY chunk from its file's element
/// (0 if absent). Used to drive `decodeFlbaColumn`.
pub fn flbaWidth(se: ?schema.StoredElement) usize {
    if (se) |s| if (s.element.type_length) |t| return @intCast(t);
    return 0;
}

fn decodeWithReader(
    comptime T: type,
    reader: *column_mod.ColumnChunkReader(T),
    num_leaves: usize,
) !column_view.ColumnT(T) {
    const leaves = try reader.readAll(num_leaves);
    return .{
        .values = leaves.values,
        .def_levels = leaves.def_levels,
        .max_def = @intCast(reader.levels.max_def),
        .rep_levels = leaves.rep_levels,
        .max_rep = @intCast(reader.levels.max_rep),
        .has_nulls = leaves.has_nulls,
    };
}

pub fn valuesCol(comptime T: type, v: anytype, levels: schema.Levels) column_view.ColumnT(T) {
    return .{
        .values = v.values,
        .def_levels = v.def_levels,
        .max_def = @intCast(levels.max_def),
        .has_nulls = v.has_nulls,
    };
}

pub fn codedCol(comptime T: type, c: anytype, dict: []const T, levels: schema.Levels) column_view.ColumnT(T) {
    return .{
        .values = &.{},
        .codes = c.codes,
        .dict = dict,
        .def_levels = c.def_levels,
        .max_def = @intCast(levels.max_def),
        .has_nulls = c.has_nulls,
    };
}

/// `col`, decoded as its file's own element `w.from` says, with the values of the type its column was settled at
/// (`FileMetaData.widened`, which gives `w`).
pub fn widen(
    a: std.mem.Allocator,
    col: column_view.Column,
    w: schema.FileMetaData.Widened,
) !column_view.Column {
    if (col.levelsOnly()) return col;
    const wide = if (w.converts()) try widenType(a, col, w) else col;
    switch (wide) {
        inline else => |c, tag| return @unionInit(
            column_view.Column,
            @tagName(tag),
            try liftLevels(a, c, w.lift),
        ),
    }
}

/// `c`, read by its file's levels, with the levels of the schema its columns were settled at.
pub fn liftLevels(a: std.mem.Allocator, c: anytype, lift: ?schema.FileMetaData.Lift) !@TypeOf(c) {
    const l = lift orelse return c;
    var out = c;
    out.max_def = l.max_def;
    if (c.def_levels) |levels| {
        const lifted = try a.alloc(u32, levels.len);
        for (lifted, levels) |*o, d| o.* = l.map[d];
        out.def_levels = lifted;
    }
    return out;
}

fn widenType(
    a: std.mem.Allocator,
    col: column_view.Column,
    w: schema.FileMetaData.Widened,
) !column_view.Column {
    const from = w.from.element;
    if (from.isNullType()) return nullsOf(a, col, w.to);
    if (decimal_mod.kindFromSchema(&w.to)) |k| return .{ .f64 = switch (k.physical) {
        .INT32 => try toDecimal(i32, a, col, from, k.scale),
        .INT64 => try toDecimal(i64, a, col, from, k.scale),
        else => try toDecimal(i128, a, col, from, k.scale),
    } };
    const unsigned = schema.isUnsignedIntTo32(from);
    return switch (col) {
        .i32 => |c| if (w.to.type == .DOUBLE)
            .{ .f64 = try widenLanes(f64, a, c, unsigned) }
        else
            .{ .i64 = try widenLanes(i64, a, c, unsigned) },
        // An unsigned column these decoders widened already.
        .i64 => |c| if (w.to.type == .DOUBLE)
            .{ .f64 = try exactDoubles(a, c, schema.isUnsignedInt64(from)) }
        else if (schema.isUnsignedInt64(from)) .{ .i64 = try checkBigints(c) } else col,
        .f32 => |c| if (w.to.type == .DOUBLE) .{ .f64 = try widenLanes(f64, a, c, false) } else col,
        // A FLOAT16 is read into DOUBLEs; a FLOAT holds each exactly.
        .f64 => |c| if (w.to.type == .FLOAT) .{ .f32 = try widenLanes(f32, a, c, false) } else col,
        else => col,
    };
}

/// The rows of `col`, a null type's column, as NULLs of the type `to`.
fn nullsOf(a: std.mem.Allocator, col: column_view.Column, to: schema.SchemaElement) !column_view.Column {
    const rows, const levels, const max_def, const rep, const max_rep = switch (col) {
        inline else => |c| .{ c.rowCount(), c.def_levels, c.max_def, c.rep_levels, c.max_rep },
    };
    // The format has no value for it to hold.
    for (levels orelse if (rows == 0) &.{} else return error.UnexpectedPage) |d| {
        if (d == max_def) return error.UnexpectedPage;
    }
    const as: struct {
        a: std.mem.Allocator,
        rows: usize,
        shape: column_view.ColumnT(bool),

        fn of(self: @This(), comptime T: type) !column_view.ColumnT(T) {
            const values = try self.a.alloc(T, self.rows);
            @memset(values, defaultVal(T));
            return withValues(T, self.shape, values, &.{});
        }

        fn exact(self: @This(), comptime T: type) !column_view.Exact {
            const ints = try self.a.alloc(T, self.rows);
            @memset(ints, 0);
            return @unionInit(column_view.Exact, @typeName(T), ints);
        }
    } = .{ .a = a, .rows = rows, .shape = .{
        .values = &.{},
        .def_levels = levels,
        .max_def = max_def,
        .rep_levels = rep,
        .max_rep = max_rep,
        .has_nulls = rows != 0,
    } };
    if (decimal_mod.exactKind(&to)) |k| {
        var c = try as.of(f64);
        c.unscaled = switch (k.physical) {
            .INT32 => try as.exact(i32),
            .INT64, .INT96 => try as.exact(i64),
            else => try as.exact(i128),
        };
        return .{ .f64 = c };
    }
    if (schema.isFloat16(to)) return .{ .f64 = try as.of(f64) };
    return switch (to.type orelse return error.TypeMismatch) {
        .BOOLEAN => .{ .boolean = try as.of(bool) },
        .INT32 => .{ .i32 = try as.of(i32) },
        .INT64, .INT96 => .{ .i64 = try as.of(i64) },
        .FLOAT => .{ .f32 = try as.of(f32) },
        .DOUBLE => .{ .f64 = try as.of(f64) },
        .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => .{ .string = try as.of([]const u8) },
    };
}

fn widenLanes(comptime To: type, a: std.mem.Allocator, c: anytype, unsigned: bool) !column_view.ColumnT(To) {
    return withValues(To, c, try widenValues(To, a, c.values, unsigned), try widenValues(To, a, c.dict, unsigned));
}

/// `c`'s 64-bit integers as DOUBLEs, or an error at the first one a DOUBLE would round.
fn exactDoubles(a: std.mem.Allocator, c: column_view.ColumnT(i64), unsigned: bool) !column_view.ColumnT(f64) {
    const def: ?[]const u32 = if (c.codes == null) c.def_levels else null;
    var out: [2][]f64 = undefined;
    for ([_][]const i64{ c.values, c.dict }, &out, 0..) |ints, *doubles, of| {
        doubles.* = try a.alloc(f64, ints.len);
        for (ints, doubles.*, 0..) |v, *d, i| {
            const exact: i128 = if (unsigned) @as(u64, @bitCast(v)) else v;
            d.* = @floatFromInt(exact);
            if (@as(i128, @intFromFloat(d.*)) == exact) continue;
            // A NULL's lane holds anything.
            if (of == 0) if (def) |levels| if (levels[i] < c.max_def) continue;
            page_mod.last_value = exact;
            return error.IntegerNotDouble;
        }
    }
    return withValues(f64, c, out[0], out[1]);
}

/// `c`, a UBIGINT column's lanes, or an error at the first value past the BIGINT maximum.
fn checkBigints(c: column_view.ColumnT(i64)) !column_view.ColumnT(i64) {
    const def: ?[]const u32 = if (c.codes == null) c.def_levels else null;
    for ([_][]const i64{ c.values, c.dict }, 0..) |ints, of| {
        var past: u64 = 0;
        for (ints) |v| past |= @bitCast(v);
        if (past >> 63 == 0) continue;
        for (ints, 0..) |v, i| {
            if (v >= 0) continue;
            // A NULL's lane holds anything.
            if (of == 0) if (def) |levels| if (levels[i] < c.max_def) continue;
            page_mod.last_value = @as(u64, @bitCast(v));
            return error.IntegerNotBigint;
        }
    }
    return c;
}

/// `c`'s rows, levels and codes over other values.
fn withValues(comptime To: type, c: anytype, values: []const To, dict: []const To) column_view.ColumnT(To) {
    return .{
        .values = values,
        .def_levels = c.def_levels,
        .max_def = c.max_def,
        .rep_levels = c.rep_levels,
        .max_rep = c.max_rep,
        .has_nulls = c.has_nulls,
        .codes = c.codes,
        .dict = dict,
        .levels_only_rows = c.levels_only_rows,
        .hist = c.hist,
        .hist_first = c.hist_first,
    };
}

fn widenValues(comptime To: type, a: std.mem.Allocator, values: anytype, unsigned: bool) ![]const To {
    if (values.len == 0) return &.{};
    const out = try a.alloc(To, values.len);
    if (@TypeOf(values[0]) == i32 and unsigned) {
        for (out, values) |*o, v| {
            const u: u32 = @bitCast(v);
            o.* = if (@typeInfo(To) == .float) @floatFromInt(u) else u;
        }
    } else for (out, values) |*o, v| o.* = switch (@typeInfo(@TypeOf(v))) {
        .int => if (@typeInfo(To) == .float) @floatFromInt(v) else v,
        else => @floatCast(v),
    };
    return out;
}

/// `col`, a DECIMAL or an integer, as a DECIMAL of `scale` whose exact integers are `T`s, beside their DOUBLE view as
/// `decimal.decodeColumnExact` gives a DECIMAL column.
fn toDecimal(
    comptime T: type,
    a: std.mem.Allocator,
    col: column_view.Column,
    from: schema.SchemaElement,
    scale: i32,
) !column_view.ColumnT(f64) {
    const up = decimal_mod.pow10(scale - if (decimal_mod.kindFromSchema(&from)) |k| k.scale else 0);
    switch (col) {
        inline .i32, .i64, .f64 => |c, tag| {
            const Exact = column_view.Exact;
            const ints: ?Exact = if (tag == .f64) null else @unionInit(Exact, @tagName(tag), c.values);
            const entries: ?Exact = if (tag == .f64) null else @unionInit(Exact, @tagName(tag), c.dict);
            // The lanes of an unsigned integer hold its bits.
            const unsigned = switch (tag) {
                .i32 => schema.isUnsignedIntTo32(from),
                .i64 => schema.isUnsignedInt64(from),
                else => false,
            };
            const def: ?[]const u32 = if (c.codes == null) c.def_levels else null;
            const exact = if (c.unscaled orelse ints) |x| try scaleUp(T, a, x, up, unsigned, def, c.max_def) else null;
            const dict = if (c.dict_unscaled orelse entries) |x| try scaleUp(T, a, x, up, unsigned, null, 0) else null;
            // A DECIMAL in a LIST decodes to its DOUBLE view alone, which is the same at every scale.
            const kept: column_view.ColumnT(f64) = if (tag == .f64) c else .{ .values = &.{} };
            var out = withValues(
                f64,
                c,
                if (exact) |x| try view(T, a, x, scale) else kept.values,
                if (dict) |x| try view(T, a, x, scale) else kept.dict,
            );
            // A coded column has no values yet, and an empty list would pass for them.
            if (exact) |x| if (c.codes == null) {
                out.unscaled = @unionInit(Exact, @typeName(T), x);
            };
            if (dict) |x| if (x.len != 0) {
                out.dict_unscaled = @unionInit(Exact, @typeName(T), x);
            };
            return out;
        },
        else => return error.TypeMismatch,
    }
}

fn view(comptime T: type, a: std.mem.Allocator, exact: []const T, scale: i32) ![]const f64 {
    const out = try a.alloc(f64, exact.len);
    decimal_mod.applyScaleSimd(T, exact, scale, out);
    return out;
}

/// `x * up` in `T`. The settled type holds every value its file's type does; a value past that type is refused.
fn scaleUp(
    comptime T: type,
    a: std.mem.Allocator,
    x: column_view.Exact,
    up: i128,
    unsigned: bool,
    def_levels: ?[]const u32,
    max_def: u32,
) ![]const T {
    switch (x) {
        inline else => |vs| {
            const V = @TypeOf(vs[0]);
            if (T == V and up == 1 and !unsigned) return vs;
            const out = try a.alloc(T, vs.len);
            for (vs, out, 0..) |v, *o, i| {
                const exact: i128 = if (unsigned and V != i128) @as(@Int(.unsigned, @bitSizeOf(V)), @bitCast(v)) else v;
                const scaled: ?i128 = std.math.mul(i128, exact, up) catch null;
                o.* = (if (scaled) |s| std.math.cast(T, s) else null) orelse o: {
                    // A NULL's lane holds anything.
                    if (def_levels) |d| if (d[i] < max_def) break :o 0;
                    return error.DecimalOverflow;
                };
            }
            return out;
        },
    }
}

test "a widened column keeps every value, or names the first it cannot" {
    var state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const expectEqualSlices = std.testing.expectEqualSlices;
    const plain: schema.SchemaElement = .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "h",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    var ubigint = plain;
    ubigint.logical_type = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = false } };
    var double = plain;
    double.type = .DOUBLE;
    const most = 1 << 53;
    const defs = [_]u32{ 1, 0, 1 };
    // The NULL's lane holds a value no DOUBLE does.
    const fits: column_view.ColumnT(i64) = .{
        .values = &.{ most, most + 1, -most },
        .def_levels = &defs,
        .max_def = 1,
        .has_nulls = true,
    };
    const f = (try widen(a, .{ .i64 = fits }, .{ .from = .{ .element = plain }, .to = double })).f64;
    try std.testing.expectEqual(@as(f64, most), f.values[0]);
    try std.testing.expectEqual(@as(f64, -most), f.values[2]);
    const past: column_view.ColumnT(i64) = .{ .values = &.{ 1, most + 1, most + 3 } };
    const rounds: schema.FileMetaData.Widened = .{ .from = .{ .element = plain }, .to = double };
    try std.testing.expectError(error.IntegerNotDouble, widen(a, .{ .i64 = past }, rounds));
    try std.testing.expectEqual(@as(?i128, most + 1), page_mod.last_value);
    const top: column_view.ColumnT(i64) = .{ .values = &.{}, .codes = &.{ 0, 0 }, .dict = &.{std.math.minInt(i64)} };
    // A NULL's lane past the BIGINT maximum is no value; a value past it is an error.
    var ids: column_view.ColumnT(i64) = .{ .values = &.{ most, -1, 7 }, .def_levels = &defs, .max_def = 1 };
    const checked: schema.FileMetaData.Widened = .{ .from = .{ .element = ubigint }, .to = plain };
    try std.testing.expect(checked.converts());
    try expectEqualSlices(i64, ids.values, (try widen(a, .{ .i64 = ids }, checked)).i64.values);
    ids.def_levels = null;
    try std.testing.expectError(error.IntegerNotBigint, widen(a, .{ .i64 = ids }, checked));
    try std.testing.expectEqual(@as(?i128, std.math.maxInt(u64)), page_mod.last_value);
    const u = (try widen(a, .{ .i64 = top }, .{ .from = .{ .element = ubigint }, .to = double })).f64;
    try expectEqualSlices(f64, &.{9223372036854775808}, u.dict);

    var dec9 = plain;
    dec9.type = .INT32;
    dec9.logical_type = .{ .DECIMAL = .{ .precision = 9, .scale = 2 } };
    var dec22 = plain;
    dec22.type = .FIXED_LEN_BYTE_ARRAY;
    dec22.type_length = 16;
    dec22.logical_type = .{ .DECIMAL = .{ .precision = 22, .scale = 3 } };
    const cents: column_view.ColumnT(f64) = .{ .values = &.{ 1.25, -0.5 }, .unscaled = .{ .i32 = &.{ 125, -50 } } };
    const d = (try widen(a, .{ .f64 = cents }, .{ .from = .{ .element = dec9 }, .to = dec22 })).f64;
    try expectEqualSlices(i128, &.{ 1250, -500 }, d.unscaled.?.i128);
    try expectEqualSlices(f64, &.{ 1.25, -0.5 }, d.values);
    const whole = (try widen(a, .{ .i64 = top }, .{ .from = .{ .element = ubigint }, .to = dec22 })).f64;
    try expectEqualSlices(i128, &.{9223372036854775808000}, whole.dict_unscaled.?.i128);
    // Its rows are still codes: no list of values, not an empty one.
    try std.testing.expect(whole.unscaled == null and whole.codes != null);

    // A null type's column holds no value, whatever its physical type shares with the settled one.
    var nothing = plain;
    nothing.type = .INT32;
    nothing.logical_type = .{ .UNKNOWN = .{} };
    var date = nothing;
    date.logical_type = .{ .DATE = .{} };
    const empty: schema.FileMetaData.Widened = .{ .from = .{ .element = nothing }, .to = date };
    const days: column_view.ColumnT(i32) = .{ .values = &.{ 0, 0 }, .def_levels = &.{ 0, 0 }, .max_def = 1 };
    try std.testing.expectEqual(2, (try widen(a, .{ .i32 = days }, empty)).i32.values.len);
    const held: column_view.ColumnT(i32) = .{ .values = &.{ 0, 19723 }, .def_levels = &.{ 0, 1 }, .max_def = 1 };
    try std.testing.expectError(error.UnexpectedPage, widen(a, .{ .i32 = held }, empty));

    // A value past the DECIMAL's lane: an error, unless it is a NULL's.
    var dec10 = plain;
    dec10.logical_type = .{ .DECIMAL = .{ .precision = 18, .scale = 17 } };
    const wide: column_view.ColumnT(i64) = .{ .values = &.{ 1, 1000 }, .def_levels = &.{ 1, 0 }, .max_def = 1 };
    const scaled: schema.FileMetaData.Widened = .{ .from = .{ .element = plain }, .to = dec10 };
    _ = try widen(a, .{ .i64 = wide }, scaled);
    const bad: column_view.ColumnT(i64) = .{ .values = &.{1000} };
    try std.testing.expectError(error.DecimalOverflow, widen(a, .{ .i64 = bad }, scaled));
    // So is one past what the widest lane holds.
    const huge: column_view.Exact = .{ .i128 = &.{std.math.maxInt(i128) / 10} };
    try expectEqualSlices(i128, &.{std.math.maxInt(i128) / 10 * 10}, try scaleUp(i128, a, huge, 10, false, null, 0));
    try std.testing.expectError(error.DecimalOverflow, scaleUp(i128, a, huge, 100, false, null, 0));
    try expectEqualSlices(i128, &.{0}, try scaleUp(i128, a, huge, 100, false, &.{0}, 1));
}

fn testPageBytes(arena: std.mem.Allocator, header: schema.PageHeader, body: []const u8) ![]u8 {
    const thrift = @import("../thrift.zig");
    var w = thrift.Writer.init(arena);
    try header.write(&w);
    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(arena, w.bytes());
    try out.appendSlice(arena, body);
    return out.items;
}

const fl_test_elem = schema.SchemaElement{
    .type = .INT32,
    .type_length = null,
    .repetition_type = .OPTIONAL,
    .name = "v",
    .num_children = 0,
    .converted_type = null,
    .logical_type = null,
    .scale = null,
    .precision = null,
    .field_id = null,
};

fn flEncodePage(arena: std.mem.Allocator, values: []const i32, def: ?[]const u32) ![]u8 {
    const encoder = @import("../writer/encoder.zig");
    const enc = try encoder.encodeColumn(arena, .{
        .values = .{ .i32 = .{ .values = values, .def_levels = def, .max_def = 1 } },
        .schema_elem = &fl_test_elem,
        .path_in_schema = &[_][]const u8{"v"},
        .codec = .UNCOMPRESSED,
    });
    return enc.bytes;
}

const fl_levels = schema.Levels{ .max_def = 1, .max_rep = 0 };

test "a page claiming more values than its chunk is rejected before sizing buffers from the claim" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const claimed: u32 = 1 << 24;
    var body: std.ArrayList(u8) = .empty;
    var run: [8]u8 = undefined; // ULEB128 run header (claimed << 1), then the 1-byte value
    var n: u32 = claimed << 1;
    var len: usize = 0;
    while (true) : (len += 1) {
        run[len] = @truncate(n & 0x7f);
        n >>= 7;
        if (n == 0) break;
        run[len] |= 0x80;
    }
    len += 1;
    run[len] = 1;
    len += 1;
    var prefix: [4]u8 = undefined;
    std.mem.writeInt(u32, &prefix, @intCast(len), .little);
    try body.appendSlice(a, &prefix);
    try body.appendSlice(a, run[0..len]);
    try body.appendSlice(a, &[_]u8{ 42, 0, 0, 0 });
    const page = try testPageBytes(a, .{
        .type = .DATA_PAGE,
        .uncompressed_page_size = @intCast(body.items.len),
        .compressed_page_size = @intCast(body.items.len),
        .crc = null,
        .data_page_header = .{ .num_values = claimed, .encoding = .PLAIN, .definition_level_encoding = .RLE, .repetition_level_encoding = .RLE },
        .dictionary_page_header = null,
        .data_page_header_v2 = null,
    }, body.items);
    const optional: schema.Levels = .{ .max_def = 1, .max_rep = 0 };
    try testing.expectError(error.PageValueCountExceedsChunk, decodeColumnT(i32, a, page, .UNCOMPRESSED, optional, 1));

    const dict_body = [_]u8{ 1, 0, 0, 0, 'a' };
    const dict_page = try testPageBytes(a, .{
        .type = .DICTIONARY_PAGE,
        .uncompressed_page_size = dict_body.len,
        .compressed_page_size = dict_body.len,
        .crc = null,
        .data_page_header = null,
        .dictionary_page_header = .{ .num_values = 1 << 20, .encoding = .PLAIN, .is_sorted = null },
        .data_page_header_v2 = null,
    }, &dict_body);
    const required: schema.Levels = .{ .max_def = 0, .max_rep = 0 };
    try testing.expectError(error.DictionaryLargerThanPage, decodeColumnT([]const u8, a, dict_page, .UNCOMPRESSED, required, 1));
}

test "a required row gate skips an unread page and defaults the unselected slots of a partial page" {
    const testing = std.testing;
    const encoder = @import("../writer/encoder.zig");
    const filter_selection = @import("../filter/selection.zig");
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const levels = schema.Levels{ .max_def = 0, .max_rep = 0 };

    const req_f64 = schema.SchemaElement{
        .type = .DOUBLE,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "v",
        .num_children = 0,
        .converted_type = null,
        .logical_type = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    var one_page: [32]f64 = undefined;
    for (&one_page, 0..) |*v, i| v.* = @floatFromInt(i + 1);
    const whole = try encoder.encodeColumn(arena, .{
        .values = .{ .f64 = .{ .values = &one_page } },
        .schema_elem = &req_f64,
        .path_in_schema = &.{"v"},
        .codec = .UNCOMPRESSED,
        .dictionary_bloom = false,
        .distinct = true,
        .page_rows = 64,
    });
    var saw_plain = false;
    for (whole.meta.encodings.items) |enc_kind| {
        if (enc_kind == .PLAIN) saw_plain = true;
        try testing.expect(enc_kind != .RLE_DICTIONARY and enc_kind != .PLAIN_DICTIONARY);
    }
    try testing.expect(saw_plain);
    const full = try decodeColumnT(f64, arena, whole.bytes, .UNCOMPRESSED, levels, one_page.len);
    var odds_off = try filter_selection.SelectionVector.init(arena, one_page.len);
    for (0..one_page.len) |i| if (i % 2 == 1) odds_off.set(i, false);
    const gathered = try decodeColumnTWithOptions(f64, arena, whole.bytes, .UNCOMPRESSED, levels, one_page.len, .{
        .row_gate = &odds_off,
    });
    for (full.values, gathered.values, 0..) |want, got, i| {
        try testing.expectEqual(if (i % 2 == 0) want else 0, got);
    }

    const req_i32 = schema.SchemaElement{
        .type = .INT32,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "v",
        .num_children = 0,
        .converted_type = null,
        .logical_type = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    var paged: [32]i32 = undefined;
    for (&paged, 0..) |*v, i| v.* = @intCast(i + 1);
    const pages = try encoder.encodeColumn(arena, .{
        .values = .{ .i32 = .{ .values = &paged } },
        .schema_elem = &req_i32,
        .path_in_schema = &.{"v"},
        .codec = .UNCOMPRESSED,
        .dictionary_bloom = false,
        .distinct = true,
        .page_rows = 16,
    });
    const clean = try decodeColumnT(i32, arena, pages.bytes, .UNCOMPRESSED, levels, paged.len);
    var corrupt = try arena.dupe(u8, pages.bytes);
    var walker = page_mod.PageReader.init(corrupt, .UNCOMPRESSED, arena);
    const first = (try walker.peek()) orelse return error.UnexpectedPage;
    const header_len = first.size - @as(usize, @intCast(first.header.compressed_page_size));
    try testing.expect(first.header.compressed_page_size > 4);
    corrupt[walker.pos + header_len + 4] ^= 0xff;
    const page_rows: usize = @intCast(first.header.data_page_header.?.num_values);
    var tail = try filter_selection.SelectionVector.init(arena, paged.len);
    for (0..page_rows) |i| tail.set(i, false);
    const skipped = try decodeColumnTWithOptions(i32, arena, corrupt, .UNCOMPRESSED, levels, paged.len, .{
        .row_gate = &tail,
    });
    for (clean.values, skipped.values, 0..) |want, got, i| {
        try testing.expectEqual(if (i < page_rows) 0 else want, got);
    }
}

test "fast-levels: all-present OPTIONAL column decodes identically with the flag on" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var vals: [512]i32 = undefined;
    for (&vals, 0..) |*v, i| v.* = @intCast(i * 7919);
    const chunk = try flEncodePage(arena, &vals, null);

    const off = try decodeColumnT(i32, arena, chunk, .UNCOMPRESSED, fl_levels, vals.len);
    const on = try decodeColumnTWithOptions(i32, arena, chunk, .UNCOMPRESSED, fl_levels, vals.len, .{ .fast_levels = true });

    try testing.expectEqualSlices(i32, &vals, off.values);
    try testing.expectEqualSlices(i32, &vals, on.values);
    try testing.expect(off.def_levels != null);
    for (off.def_levels.?) |d| try testing.expectEqual(@as(u32, 1), d);
    try testing.expect(on.def_levels == null);
    try testing.expectEqual(@as(u32, 1), on.max_def);
    try testing.expect(!on.has_nulls);
}

test "fast-levels: a page with real nulls still decodes through the ordinary path" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const n = 300;
    var vals: [n]i32 = undefined;
    var def: [n]u32 = undefined;
    for (0..n) |i| {
        const is_null = (i % 5) == 0;
        def[i] = if (is_null) 0 else 1;
        vals[i] = if (is_null) 0 else @intCast(i * 31 + 1);
    }
    const chunk = try flEncodePage(arena, &vals, &def);

    const off = try decodeColumnT(i32, arena, chunk, .UNCOMPRESSED, fl_levels, n);
    const on = try decodeColumnTWithOptions(i32, arena, chunk, .UNCOMPRESSED, fl_levels, n, .{ .fast_levels = true });

    try testing.expectEqualSlices(i32, &vals, off.values);
    try testing.expectEqualSlices(i32, &vals, on.values);
    try testing.expect(on.def_levels != null);
    try testing.expectEqualSlices(u32, &def, on.def_levels.?);
    try testing.expect(on.has_nulls);
}

test "fast-levels: chunk that turns null part-way hands back to the level path" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const per_page = 256;
    var p1: [per_page]i32 = undefined;
    for (&p1, 0..) |*v, i| v.* = @intCast(i * 7919 + 3);

    var p2: [per_page]i32 = undefined;
    var p2_def: [per_page]u32 = undefined;
    for (0..per_page) |i| {
        const is_null = (i % 2) == 1;
        p2_def[i] = if (is_null) 0 else 1;
        p2[i] = if (is_null) 0 else @intCast(1_000_000 + i * 13);
    }

    const page1 = try flEncodePage(arena, &p1, null);
    const page2 = try flEncodePage(arena, &p2, &p2_def);
    const chunk = try arena.alloc(u8, page1.len + page2.len);
    @memcpy(chunk[0..page1.len], page1);
    @memcpy(chunk[page1.len..], page2);

    const total = per_page * 2;
    var want_vals: [total]i32 = undefined;
    var want_def: [total]u32 = undefined;
    @memcpy(want_vals[0..per_page], &p1);
    @memcpy(want_vals[per_page..], &p2);
    @memset(want_def[0..per_page], 1);
    @memcpy(want_def[per_page..], &p2_def);

    const off = try decodeColumnT(i32, arena, chunk, .UNCOMPRESSED, fl_levels, total);
    const on = try decodeColumnTWithOptions(i32, arena, chunk, .UNCOMPRESSED, fl_levels, total, .{ .fast_levels = true });

    try testing.expectEqualSlices(i32, &want_vals, off.values);
    try testing.expectEqualSlices(i32, &want_vals, on.values);
    try testing.expect(on.def_levels != null);
    try testing.expectEqualSlices(u32, &want_def, on.def_levels.?);
    try testing.expect(on.has_nulls);
}

test "fast-levels: all-present pages on both sides of a null page" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const per_page = 128;
    var present: [per_page]i32 = undefined;
    for (&present, 0..) |*v, i| v.* = @intCast(i * 104729 + 5);

    var mid: [per_page]i32 = undefined;
    var mid_def: [per_page]u32 = undefined;
    for (0..per_page) |i| {
        const is_null = i < 4;
        mid_def[i] = if (is_null) 0 else 1;
        mid[i] = if (is_null) 0 else @intCast(500 + i);
    }

    const pages = [_][]u8{
        try flEncodePage(arena, &present, null),
        try flEncodePage(arena, &mid, &mid_def),
        try flEncodePage(arena, &present, null),
    };
    var total_len: usize = 0;
    for (pages) |p| total_len += p.len;
    const chunk = try arena.alloc(u8, total_len);
    var at: usize = 0;
    for (pages) |p| {
        @memcpy(chunk[at .. at + p.len], p);
        at += p.len;
    }

    const total = per_page * 3;
    const off = try decodeColumnT(i32, arena, chunk, .UNCOMPRESSED, fl_levels, total);
    const on = try decodeColumnTWithOptions(i32, arena, chunk, .UNCOMPRESSED, fl_levels, total, .{ .fast_levels = true });

    try testing.expectEqualSlices(i32, off.values, on.values);
    try testing.expectEqualSlices(u32, off.def_levels.?, on.def_levels.?);
    try testing.expectEqualSlices(i32, &present, on.values[per_page * 2 ..]);
    for (on.def_levels.?[per_page * 2 ..]) |d| try testing.expectEqual(@as(u32, 1), d);
}
