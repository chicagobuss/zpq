//! What a value looks like as text, by what it means. JSON and CSV differ only in how they write floats and texts:
//! a `Style` has `float(w, value)`, for f32 and f64, and `text(w, bytes)`.
const std = @import("std");
const c = @import("../contract.zig");
const json_string = @import("../../engine/json_string.zig");

/// The value in `row`, which must not be NULL.
pub fn write(comptime Style: type, w: *std.Io.Writer, meaning: c.Meaning, column: c.Column, row: usize) !void {
    switch (column.data) {
        .dictionary => |d| try one(Style, w, meaning, d.values, d.codes[row]),
        .omitted => return error.ColumnNotRead,
        inline else => |values, lane| try one(Style, w, meaning, @unionInit(c.Plain, @tagName(lane), values), row),
    }
}

fn one(comptime Style: type, w: *std.Io.Writer, meaning: c.Meaning, values: c.Plain, i: usize) !void {
    if (values != meaning.lane()) return error.SchemaMismatch;
    switch (meaning) {
        .boolean, .null_only => try w.writeAll(if (values.boolean[i]) "true" else "false"),
        .int => switch (values) {
            inline .int, .wide => |list| try w.print("{d}", .{list[i]}),
            else => unreachable,
        },
        .decimal => |d| switch (values) {
            inline .int, .wide => |list| try json_string.writeDecimal(w, list[i], d.scale),
            else => unreachable,
        },
        // 0.1 as a FLOAT is "0.1", though the DOUBLE it is kept as has more digits.
        .float => |width| if (width == .f32)
            try Style.float(w, @as(f32, @floatCast(values.double[i])))
        else
            try Style.float(w, values.double[i]),
        .date => try Style.temporal(w, .{ .kind = .date }, values.int[i]),
        .time => |cl| try Style.temporal(w, .{ .kind = .time, .unit = unitOf(cl.unit), .utc = cl.utc }, values.int[i]),
        .timestamp => |cl| try Style.temporal(w, .{ .kind = .timestamp, .unit = unitOf(cl.unit), .utc = cl.utc }, values.int[i]),
        .int96 => try Style.temporal(w, .{ .kind = .timestamp, .unit = .ns, .int96 = true }, values.wide[i]),
        .text => try Style.bytes(w, values.bytes[i], .utf8),
        .binary => |b| try Style.bytes(w, values.bytes[i], if (b.always_base64) .base64 else .bytes),
        .uuid => try Style.bytes(w, values.bytes[i], .uuid),
        .interval => try Style.bytes(w, values.bytes[i], .interval),
    }
}

fn unitOf(u: c.Meaning.TimeUnit) @FieldType(json_string.TemporalSpec, "unit") {
    return switch (u) {
        .millis => .ms,
        .micros => .us,
        .nanos => .ns,
    };
}

pub const Json = struct {
    pub fn float(w: *std.Io.Writer, value: anytype) !void {
        try json_string.writeJsonFloat(w, value);
    }

    pub fn bytes(w: *std.Io.Writer, value: c.Text, kind: json_string.BytesKind) !void {
        try json_string.writeBytesJson(w, value, kind);
    }

    pub fn temporal(w: *std.Io.Writer, _: json_string.TemporalSpec, value: i128) !void {
        try w.print("{d}", .{value});
    }
};
