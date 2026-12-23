//! Shared answer annotations, below query contracts and formatting.
const std = @import("std");
const schema = @import("../core/schema.zig");
const expr_ast = @import("../core/expr/ast.zig");
const json_string = @import("json_string.zig");

/// How a byte value is written as JSON text, from its column's annotation (`docs/binary-output.md`). Every form is
/// lossless and no two values print alike: a string is never equal to an object. An answer column also marks a
/// BOOLEAN source, whose lane holds 0/1.
pub const TextKind = enum {
    /// STRING, ENUM or JSON: the text. A value that is not UTF-8 is an invalid file, not a value to print.
    utf8,
    /// No annotation: text when the bytes are UTF-8, else `{"base64":...}`.
    bytes,
    /// Bytes that are never text (BSON, GEOMETRY, GEOGRAPHY): always `{"base64":...}`.
    base64,
    /// Canonical lowercase 8-4-4-4-12.
    uuid,
    /// The legacy FLBA(12) INTERVAL as `{"months":m,"days":d,"millis":ms}`.
    interval,
    /// A BOOLEAN answer column (a key, min or max): `true` / `false`. It holds no bytes.
    boolean,

    /// An annotation this reader does not interpret falls back to the legacy one beside it, as the format allows.
    pub fn of(elem: schema.SchemaElement) TextKind {
        if (elem.logical_type) |lt| switch (lt) {
            .STRING, .ENUM, .JSON => return .utf8,
            .UUID => return .uuid,
            .BSON => return .base64,
            .UNKNOWN => if (elem.rawLogicalType()) |raw| switch (raw) {
                .GEOMETRY, .GEOGRAPHY => return .base64,
                else => {},
            },
            else => {},
        };
        if (elem.converted_type) |ct| switch (ct) {
            .UTF8, .ENUM, .JSON => return .utf8,
            .BSON => return .base64,
            .INTERVAL => return .interval,
            else => {},
        };
        return .bytes;
    }

    /// A value whose source column is known; a computed string (no source) is text.
    pub fn ofSource(source: ?schema.SchemaElement) TextKind {
        const src = source orelse return .utf8;
        return if (src.type == .BOOLEAN) .boolean else of(src);
    }
};

/// How a CSV cell prints an integer column that SQL types DATE, TIME or TIMESTAMP: as ISO text, not its stored
/// count of days or units. INT96 is a TIMESTAMP in nanoseconds; a UTC-adjusted TIME or TIMESTAMP ends in `Z`.
pub const Temporal = struct {
    kind: enum { date, time, timestamp },
    unit: enum { ms, us, ns } = .us,
    utc: bool = false,
    /// An INT96 holds no infinity: its every value is an instant.
    int96: bool = false,

    pub fn of(elem: schema.SchemaElement) ?Temporal {
        if (elem.type == .INT96) return .{ .kind = .timestamp, .unit = .ns, .int96 = true };
        if (elem.type != .INT32 and elem.type != .INT64) return null;
        const lt = elem.effectiveLogicalType() orelse return null;
        return switch (lt) {
            .DATE => .{ .kind = .date },
            .TIME => |t| .{ .kind = .time, .unit = unitOf(t.unit), .utc = t.isAdjustedToUTC },
            .TIMESTAMP => |t| .{ .kind = .timestamp, .unit = unitOf(t.unit), .utc = t.isAdjustedToUTC },
            else => null,
        };
    }

    fn unitOf(u: schema.TimeUnit) @FieldType(Temporal, "unit") {
        return switch (u) {
            .MILLIS => .ms,
            .MICROS => .us,
            .NANOS => .ns,
        };
    }

    /// `v` (days, or units since midnight or the epoch) as `YYYY-MM-DD`, `HH:MM:SS.fff` or `YYYY-MM-DD HH:MM:SS.fff`,
    /// every fractional digit of the unit printed.
    pub fn write(self: Temporal, writer: anytype, v: i128) !void {
        return json_string.writeTemporal(writer, .{
            .kind = switch (self.kind) {
                .date => .date,
                .time => .time,
                .timestamp => .timestamp,
            },
            .unit = switch (self.unit) {
                .ms => .ms,
                .us => .us,
                .ns => .ns,
            },
            .utc = self.utc,
            .int96 = self.int96,
        }, v);
    }
};

/// What an answer column needs besides its `TextKind` to print as CSV: DATE/TIME/TIMESTAMP text, and an avg_state
/// split into `<name>__sum` and `<name>__count` cells, as `-o` writes it; and whether it is DECIMAL (an exact sum,
/// min/max or average of a DECIMAL, or a DECIMAL key), whose text a reader may want to parse exactly.
pub const AnswerType = struct {
    temporal: ?Temporal = null,
    avg: bool = false,
    decimal: bool = false,
    /// An avg_state pair over a DECIMAL: the argument's type, which its sum is at and its mean's (`Dec.avg`) follows.
    avg_arg: ?expr_ast.Dec = null,
};

/// Names of DECIMAL output columns, as `QueryArgs.decimal_columns` collects them.
pub const DecimalColumns = struct {
    gpa: std.mem.Allocator,
    names: std.ArrayList([]const u8) = .empty,

    pub fn deinit(self: *DecimalColumns) void {
        for (self.names.items) |n| self.gpa.free(n);
        self.names.deinit(self.gpa);
    }
};
