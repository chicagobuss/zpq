//! Parquet `SchemaElement` to `core/types.Meaning` adapter, shared by `core/resolver.zig` and `engine/read/`.
const types = @import("../types.zig");
const schema = @import("../schema.zig");
const decimal = @import("decimal.zig");

pub fn meaningOf(e: *const schema.SchemaElement) ?types.Meaning {
    if (e.isNullType()) return .null_only;
    if (schema.isFloat16(e.*)) return types.Meaning.float16;
    if (decimal.kindFromSchema(e)) |k| {
        if (k.precision < 1 or k.precision > 38 or k.scale < 0 or k.scale > k.precision) return null;
        switch (k.physical) {
            .INT32, .INT64, .BYTE_ARRAY => {},
            .FIXED_LEN_BYTE_ARRAY => if (k.byte_width == 0 or k.byte_width > decimal.MAX_FLBA_BYTE_WIDTH) return null,
            else => return null,
        }
        return .{ .decimal = .{ .precision = @intCast(k.precision), .scale = @intCast(k.scale) } };
    }
    if (e.effectiveLogicalType()) |lt| return switch (lt) {
        .STRING, .ENUM => if (e.type == .BYTE_ARRAY) .text else null,
        .JSON => if (e.type == .BYTE_ARRAY) .json else null,
        .BSON => if (e.type == .BYTE_ARRAY) .{ .binary = .{ .always_base64 = true } } else null,
        .UUID => if (e.type == .FIXED_LEN_BYTE_ARRAY and e.type_length == 16) .uuid else null,
        .UNKNOWN => blk: {
            const raw = e.rawLogicalType() orelse break :blk null;
            if (raw == .GEOMETRY or raw == .GEOGRAPHY)
                break :blk if (e.type == .BYTE_ARRAY) .{ .binary = .{ .always_base64 = true } } else null;
            const plain = withoutUnknown(e) orelse break :blk null;
            break :blk meaningOf(&plain);
        },
        .INTEGER => |i| switch (e.type orelse return null) {
            .INT32 => if (i.bitWidth == 8 or i.bitWidth == 16 or i.bitWidth == 32)
                .{ .int = .{ .bits = @intCast(i.bitWidth), .signed = i.isSigned } }
            else
                null,
            .INT64 => .{ .int = .{ .bits = 64, .signed = i.isSigned } },
            else => null,
        },
        .DATE => if (e.type == .INT32) .date else null,
        .TIME => |t| switch (e.type orelse return null) {
            .INT32 => if (t.unit == .MILLIS) .{ .time = .{ .unit = .millis, .utc = t.isAdjustedToUTC } } else null,
            .INT64 => switch (t.unit) {
                .MICROS => .{ .time = .{ .unit = .micros, .utc = t.isAdjustedToUTC } },
                .NANOS => .{ .time = .{ .unit = .nanos, .utc = t.isAdjustedToUTC } },
                .MILLIS => null,
            },
            else => null,
        },
        .TIMESTAMP => |t| if (e.type == .INT64) .{ .timestamp = .{
            .unit = switch (t.unit) {
                .MILLIS => .millis,
                .MICROS => .micros,
                .NANOS => .nanos,
            },
            .utc = t.isAdjustedToUTC,
        } } else null,
        else => null,
    };
    if (e.converted_type == .INTERVAL) {
        return if (e.type == .FIXED_LEN_BYTE_ARRAY and e.type_length == 12) .interval else null;
    }
    if (e.converted_type != null) return null;
    return switch (e.type orelse return null) {
        .BOOLEAN => .boolean,
        .INT32 => types.Meaning.int32,
        .INT64 => types.Meaning.int64,
        .FLOAT => types.Meaning.float32,
        .DOUBLE => types.Meaning.float64,
        .INT96 => .int96,
        .BYTE_ARRAY => types.Meaning.bytes,
        .FIXED_LEN_BYTE_ARRAY => if (e.type_length) |len| if (len > 0)
            .{ .binary = .{ .fixed_len = @intCast(len) } }
        else
            null else null,
    };
}

/// The format has added annotations before, and a file with one newer than this reader still has values. They are read
/// as if it weren't there, by the older annotation beside it or else as they are stored. Null if `e` has no such one.
pub fn withoutUnknown(e: *const schema.SchemaElement) ?schema.SchemaElement {
    const lt = e.logical_type orelse return null;
    if (lt != .UNKNOWN or e.isNullType()) return null;
    const raw = e.rawLogicalType() orelse return null;
    if (raw == .GEOMETRY or raw == .GEOGRAPHY) return null;
    var plain = e.*;
    plain.logical_type = null;
    plain.logical_type_raw = &.{};
    return plain;
}

test "an annotation that nobody knows yet leaves a column as it is stored, or as its older annotation says" {
    const t = @import("std").testing;
    var e: schema.SchemaElement = .{
        .type = .BYTE_ARRAY,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "v",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
        .logical_type = .{ .UNKNOWN = .{} },
        .logical_type_raw = &.{ 0x0c, 0xc8, 0x01, 0x00, 0x00 },
    };
    try t.expectEqual(types.Meaning.bytes, meaningOf(&e).?);
    e.converted_type = .UTF8;
    try t.expectEqual(types.Meaning.text, meaningOf(&e).?);
    e.converted_type = null;
    e.type = .INT64;
    try t.expectEqual(types.Meaning.int64, meaningOf(&e).?);
    e.converted_type = .DATE; // which an INT64 can't be
    try t.expectEqual(null, meaningOf(&e));
    // The type that has nothing but NULLs is one that the format knows, whatever is stored.
    e.logical_type_raw = &.{};
    try t.expectEqual(types.Meaning.null_only, meaningOf(&e).?);
}
