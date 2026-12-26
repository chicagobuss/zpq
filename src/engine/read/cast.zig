//! From the values a file stores to the lane its column has in the query. Exact, or an error: nothing goes by way of a
//! DOUBLE that isn't one.
const std = @import("std");
const C = @import("../contract.zig");
const schema = @import("../../core/schema.zig");
const decimal = @import("../../core/parquet/decimal.zig");
const int96 = @import("../../core/parquet/int96.zig");
const page = @import("../../core/parquet/page.zig");
const A = std.mem.Allocator;

pub const Cast = struct {
    lane: C.Lane,
    /// The file's type has no values. The column's is the one that the other files agree on.
    null_type: bool,
    /// What the stored bytes of a value are.
    bytes: enum { text, decimal, int96, float16 },
    /// Whether a stored integer's bits are those of an unsigned one.
    unsigned: bool,
    /// What a stored integer is multiplied by: a DECIMAL can have more digits after the point here than in the file.
    up: i128 = 1,
    /// An integer has to lie between the two.
    least: i128 = std.math.minInt(i128),
    most: i128 = std.math.maxInt(i128),
    outside: error{ Overflow, DecimalOverflow, IntegerNotBigint } = error.Overflow,

    /// `own` is the column's type in its file, and `settled` the one the query reads.
    pub fn init(own: *const schema.SchemaElement, settled: *const schema.SchemaElement) !Cast {
        const meaning = @import("describe.zig").meaningOf(settled) orelse return error.UnsupportedColumn;
        const converts = own.converts(settled);
        const e = if (converts) own else settled;
        const kind = decimal.kindFromSchema(own);
        var out: Cast = .{
            .lane = meaning.lane(),
            .null_type = own.isNullType(),
            .bytes = if (kind != null) .decimal else if (own.type == .INT96) .int96 else if (schema.isFloat16(own.*)) .float16 else .text,
            .unsigned = schema.isUnsignedIntTo32(e.*) or schema.isUnsignedInt64(e.*),
        };
        if (out.lane == .int) {
            out.least = std.math.minInt(i64);
            out.most = std.math.maxInt(i64);
        }
        if (converts and !out.null_type) if (decimal.kindFromSchema(settled)) |to| {
            out.up = decimal.pow10(to.scale - if (kind) |k| k.scale else 0);
            out.outside = error.DecimalOverflow;
            if (to.physical == .INT32) {
                out.least = std.math.minInt(i32);
                out.most = std.math.maxInt(i32);
            }
        } else if (schema.isUnsignedInt64(own.*)) {
            out.outside = error.IntegerNotBigint;
        };
        return out;
    }

    /// Whether a value that `own` allows can have no place in the lane. `own` is what `c` was made from.
    pub fn canFail(c: Cast, own: *const schema.SchemaElement) bool {
        if (c.null_type) return false;
        const bytes = own.type_length orelse std.math.maxInt(i32);
        return switch (c.lane) {
            .boolean, .bytes => false,
            .double => switch (own.type orelse return true) {
                .INT32, .FLOAT, .DOUBLE => false,
                else => c.bytes != .float16,
            },
            .int, .wide => c.up != 1 or switch (own.type orelse return true) {
                .INT32 => false,
                .INT64 => c.unsigned and c.lane == .int,
                .FIXED_LEN_BYTE_ARRAY => if (c.lane == .wide)
                    bytes > 16
                else
                    bytes > 8 or c.least > std.math.minInt(i64),
                else => true,
            },
        };
    }

    /// The lane of `values`, which are as the file has them. It is `values` itself where nothing changes. What a row
    /// without a value gets has no meaning, but it is set.
    pub fn of(c: Cast, a: A, values: anytype, valid: []const u64) !C.Plain {
        const T = @TypeOf(values[0]);
        switch (c.lane) {
            .boolean => if (T == bool) return .{ .boolean = values },
            .bytes => if (T == C.Text and c.bytes == .text) return .{ .bytes = values },
            .double => return .{ .double = try c.doubles(a, values, valid) },
            .int => {
                if (T == i64 and c.up == 1 and !c.unsigned) return .{ .int = values };
                return .{ .int = try c.integers(i64, a, values, valid) };
            },
            .wide => return .{ .wide = try c.integers(i128, a, values, valid) },
        }
        return error.UnsupportedColumn;
    }

    /// The same for the entries of a dictionary. Null if one of them has no place in the lane: that is an error only for
    /// a row that has it, and there may be none.
    pub fn entries(c: Cast, a: A, values: anytype) error{OutOfMemory}!?C.Plain {
        const last = page.last_value;
        return c.of(a, values, &.{}) catch |err| {
            if (err == error.OutOfMemory) return error.OutOfMemory;
            page.last_value = last;
            return null;
        };
    }

    fn integers(c: Cast, comptime To: type, a: A, values: anytype, valid: []const u64) ![]const To {
        const T = @TypeOf(values[0]);
        if (T == bool or T == f32 or T == f64) return error.UnsupportedColumn;
        const out = try a.alloc(To, values.len);
        // The common ones can't fail, and a loop without a test in it does several at a time.
        if (T != C.Text and c.up == 1) if (@bitSizeOf(To) > @bitSizeOf(T)) {
            const U = @Int(.unsigned, @bitSizeOf(T));
            if (c.unsigned) {
                for (out, values) |*o, v| o.* = @as(U, @bitCast(v));
            } else for (out, values) |*o, v| o.* = v;
            return out;
        };
        for (out, values, 0..) |*o, v, i| {
            if (!C.isSet(valid, i)) {
                o.* = 0; // it may be loaded along with others
                continue;
            }
            const exact = try c.integer(v);
            const scaled = std.math.mul(i128, exact, c.up) catch return c.outside;
            if (scaled < c.least or scaled > c.most) {
                page.last_value = exact;
                return c.outside;
            }
            o.* = @intCast(scaled);
        }
        return out;
    }

    fn doubles(c: Cast, a: A, values: anytype, valid: []const u64) ![]const f64 {
        const T = @TypeOf(values[0]);
        if (T == f64) return values;
        if (T == bool or (T == C.Text and c.bytes != .float16)) return error.UnsupportedColumn;
        const out = try a.alloc(f64, values.len);
        if (T == f32) {
            for (out, values) |*o, v| o.* = v;
        } else for (out, values, 0..) |*o, v, i| {
            if (!C.isSet(valid, i)) {
                o.* = 0; // it may be loaded along with others
                continue;
            }
            if (T == C.Text) {
                if (v.len != 2) return error.BadColumn;
                o.* = @as(f16, @bitCast(std.mem.readInt(u16, v[0..2], .little)));
                continue;
            }
            const exact = try c.integer(v);
            o.* = @floatFromInt(exact);
            if (@as(i128, @intFromFloat(o.*)) == exact) continue;
            page.last_value = exact;
            return error.IntegerNotDouble;
        }
        return out;
    }

    fn integer(c: Cast, v: anytype) !i128 {
        const T = @TypeOf(v);
        if (T == i128) return v;
        if (T != C.Text) return if (c.unsigned) @as(@Int(.unsigned, @bitSizeOf(T)), @bitCast(v)) else v;
        switch (c.bytes) {
            .decimal => {
                if (v.len > decimal.MAX_FLBA_BYTE_WIDTH) return error.DecimalByteWidthTooLarge;
                return decimal.flbaToI128(v);
            },
            .int96 => {
                if (v.len != int96.INT96_WIDTH) return error.BadColumn;
                return int96.int96ToNanos(v);
            },
            .text, .float16 => return error.UnsupportedColumn,
        }
    }
};

test "engine read: which types have values that may not fit" {
    const t = std.testing;
    const E = schema.SchemaElement;
    const plain = struct {
        fn of(ty: schema.Type) E {
            return .{ .type = ty, .type_length = null, .repetition_type = .OPTIONAL, .name = "v", .num_children = null, .scale = null, .precision = null, .field_id = null };
        }
        fn dec(ty: schema.Type, length: ?i32, digits: i32, scale: i32) E {
            var e = of(ty);
            e.type_length = length;
            e.converted_type = .DECIMAL;
            e.precision = digits;
            e.scale = scale;
            return e;
        }
    };
    var unsigned = plain.of(.INT64);
    unsigned.converted_type = .UINT_64;
    for ([_]struct { E, E, bool }{
        .{ plain.of(.INT32), plain.of(.INT32), false },
        .{ plain.of(.INT32), plain.of(.INT64), false },
        .{ plain.of(.INT32), plain.of(.DOUBLE), false },
        .{ plain.of(.FLOAT), plain.of(.DOUBLE), false },
        .{ plain.of(.DOUBLE), plain.of(.DOUBLE), false },
        .{ plain.of(.INT64), plain.of(.INT64), false },
        .{ plain.of(.INT64), plain.of(.DOUBLE), true },
        .{ unsigned, plain.of(.INT64), true },
        .{ unsigned, plain.of(.DOUBLE), true },
        .{ plain.of(.INT96), plain.of(.INT96), true },
        .{ plain.of(.BYTE_ARRAY), plain.of(.BYTE_ARRAY), false },
        .{ plain.dec(.INT64, null, 15, 2), plain.dec(.INT64, null, 15, 2), false },
        .{ plain.dec(.INT64, null, 15, 2), plain.dec(.INT64, null, 17, 4), true },
        .{ plain.dec(.FIXED_LEN_BYTE_ARRAY, 7, 15, 2), plain.dec(.FIXED_LEN_BYTE_ARRAY, 7, 15, 2), false },
        .{ plain.dec(.FIXED_LEN_BYTE_ARRAY, 16, 38, 2), plain.dec(.FIXED_LEN_BYTE_ARRAY, 16, 38, 2), false },
        .{ plain.dec(.FIXED_LEN_BYTE_ARRAY, 16, 15, 2), plain.dec(.FIXED_LEN_BYTE_ARRAY, 16, 15, 2), true },
        .{ plain.dec(.BYTE_ARRAY, null, 15, 2), plain.dec(.BYTE_ARRAY, null, 15, 2), true },
    }, 0..) |case, i| {
        errdefer std.debug.print("case {d}\n", .{i});
        const own, const settled, const can = case;
        try t.expectEqual(can, (try Cast.init(&own, &settled)).canFail(&own));
    }
}

test "engine read: converting a lane without a value leaves one that can be loaded" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    // The first lane has no value, and what is stored there would not fit.
    const valid: []const u64 = &.{0b10};
    var cast: Cast = .{ .lane = .int, .null_type = false, .bytes = .text, .unsigned = false, .up = 100, .most = 500 };
    const ints = try cast.of(arena.allocator(), @as([]const i64, &.{ 77, 5 }), valid);
    try t.expectEqualSlices(i64, &.{ 0, 500 }, ints.int);
    cast = .{ .lane = .double, .null_type = false, .bytes = .text, .unsigned = false };
    const doubles_of = try cast.of(arena.allocator(), @as([]const i64, &.{ std.math.maxInt(i64), 5 }), valid);
    try t.expectEqualSlices(f64, &.{ 0, 5 }, doubles_of.double);
}
