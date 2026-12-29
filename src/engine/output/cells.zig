//! What a value looks like as text, by what it means. JSON and CSV differ only in how they write floats and texts:
//! a `Style` has `float(w, value)`, for f32 and f64, and `text(w, bytes)`.
const std = @import("std");
const c = @import("../contract.zig");
const Diag = @import("../../core/diag.zig").Diag;
const dec_sum = @import("../../core/dec_sum.zig");
const float_list = @import("../../core/float_list.zig");
const json_string = @import("../../core/json_string.zig");

/// Read a non-NULL byte slice from a `.bytes` or dictionary-encoded `.bytes` column.
pub fn bytesAt(column: c.Column, row: usize) !c.Text {
    return switch (column.data) {
        .bytes => |vals| vals[row],
        .dictionary => |d| switch (d.values) {
            .bytes => |vals| vals[d.codes[row]],
            else => error.SchemaMismatch,
        },
        .omitted => error.ColumnNotRead,
        else => error.SchemaMismatch,
    };
}

/// The value in `row`, which must not be NULL. If it can't be written, `diag` gets the column's name.
pub fn write(
    comptime Style: type,
    w: *std.Io.Writer,
    field: c.Field,
    column: c.Column,
    row: usize,
    diag: ?*Diag,
) !void {
    const written = switch (column.data) {
        .dictionary => |d| one(Style, w, field.meaning, d.values, d.codes[row]),
        .omitted => return error.ColumnNotRead,
        inline else => |values, lane| one(Style, w, field.meaning, @unionInit(c.Plain, @tagName(lane), values), row),
    };
    written catch |err| {
        switch (@as(anyerror, err)) {
            error.InvalidUtf8, error.InvalidBinaryValue => Diag.setColumn(diag, field.name),
            error.InvalidTimeValue => Diag.set(diag, field.name, .{ .invalid_time = .{ .value = integerAt(column, row) } }),
            else => {},
        }
        return err;
    };
}

/// What a date or time is stored as.
fn integerAt(column: c.Column, row: usize) i64 {
    return switch (column.data) {
        .int => |values| values[row],
        .dictionary => |d| if (d.values == .int) d.values.int[d.codes[row]] else 0,
        else => 0,
    };
}

/// A row as a JSON object.
pub fn object(w: *std.Io.Writer, schema: c.Schema, shape: ?[]const c.Bound.Shape, tile: c.Tile, row: usize, diag: ?*Diag) !void {
    try w.writeByte('{');
    if (shape) |all| {
        for (all, 0..) |item, i| {
            if (i > 0) try w.writeByte(',');
            try w.writeByte('"');
            try json_string.writeJsonString(w, item.name);
            try w.writeAll("\":");
            switch (item.is) {
                .column => |col| {
                    const field = schema[col.slot];
                    const column = tile.columns[col.slot];
                    if (c.isSet(column.valid, row)) try write(Json, w, field, column, row, diag) else try w.writeAll("null");
                },
                .avg_state => |as| {
                    const sum_col = tile.columns[as.sum];
                    const cnt_col = tile.columns[as.count];
                    try w.writeAll("{\"sum\":");
                    if (c.isSet(sum_col.valid, row)) {
                        if (as.decimal_scale) |scale| {
                            const wide = try dec_sum.readI192Le(try bytesAt(sum_col, row));
                            try json_string.writeDecimal(w, wide, scale);
                        } else {
                            try write(Json, w, schema[as.sum], sum_col, row, diag);
                        }
                    } else {
                        try w.writeAll("null");
                    }
                    try w.writeAll(",\"count\":");
                    if (c.isSet(cnt_col.valid, row)) try write(Json, w, schema[as.count], cnt_col, row, diag) else try w.writeAll("null");
                    try w.writeByte('}');
                },
                .group => return error.SchemaMismatch,
            }
        }
    } else {
        for (schema, tile.columns, 0..) |field, column, i| {
            if (i > 0) try w.writeByte(',');
            try w.writeByte('"');
            try json_string.writeJsonString(w, field.name);
            try w.writeAll("\":");
            if (c.isSet(column.valid, row)) try write(Json, w, field, column, row, diag) else try w.writeAll("null");
        }
    }
    try w.writeByte('}');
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
        .text, .json => try Style.bytes(w, values.bytes[i], .utf8),
        .binary => |b| try Style.bytes(w, values.bytes[i], if (b.always_base64) .base64 else .bytes),
        .uuid => try Style.bytes(w, values.bytes[i], .uuid),
        .interval => try Style.bytes(w, values.bytes[i], .interval),
        .float_list => |elem| try Style.floatList(w, elem, values.bytes[i]),
    }
}

fn unitOf(u: c.Meaning.TimeUnit) @FieldType(json_string.TemporalSpec, "unit") {
    return switch (u) {
        .millis => .ms,
        .micros => .us,
        .nanos => .ns,
    };
}

const Json = struct {
    pub fn float(w: *std.Io.Writer, value: anytype) !void {
        try json_string.writeJsonFloat(w, value);
    }

    pub fn bytes(w: *std.Io.Writer, value: c.Text, kind: json_string.BytesKind) !void {
        try json_string.writeBytesJson(w, value, kind);
    }

    pub fn temporal(w: *std.Io.Writer, _: json_string.TemporalSpec, value: i128) !void {
        try w.print("{d}", .{value});
    }

    pub const floatList = float_list.writeJson;
};
