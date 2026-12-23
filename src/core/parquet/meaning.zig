//! Parquet `SchemaElement` to `core/types.Meaning` adapter, shared by `core/resolver.zig` and `spine/read/`.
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
            if (e.type != .BYTE_ARRAY) break :blk null;
            const raw = e.rawLogicalType() orelse break :blk null;
            break :blk switch (raw) {
                .GEOMETRY, .GEOGRAPHY => .{ .binary = .{ .always_base64 = true } },
                else => null,
            };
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
