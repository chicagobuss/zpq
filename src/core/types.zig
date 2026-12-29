//! Shared column vocabulary across `core/` and `engine/`.
//!
//! Separates two concerns:
//! - `Lane`: physical storage layout in tiles and row sets (all `work/` sees).
//! - `Meaning`: logical SQL/Parquet type carried on `Field` for readers, binders, evaluators, and writers.
const std = @import("std");

/// Storage lane: all `work/` ever sees. Five physical layouts in tiles and row sets.
pub const Lane = enum {
    boolean,
    int,
    wide,
    double,
    bytes,

    /// How many bytes a decoded value takes, not counting a text itself.
    pub fn width(lane: Lane) usize {
        return switch (lane) {
            .boolean => @sizeOf(bool),
            .int => @sizeOf(i64),
            .wide => @sizeOf(i128),
            .double => @sizeOf(f64),
            .bytes => @sizeOf([]const u8),
        };
    }
};

/// The most days from the epoch DuckDB's DATE holds either way (5881580-07-10 and -5877641-06-25); one more is infinity.
pub const max_date_days: i64 = std.math.maxInt(i32) - 1;

/// Logical SQL/Parquet meaning of a column, carried on `Field` for `read/`, `meaning/`, `core/expr/`, `core/filter/`, and `output/`.
pub const Meaning = union(enum) {
    boolean,
    int: Int,
    float: Float,
    decimal: Decimal,
    date,
    time: Clock,
    timestamp: Clock,
    int96,
    text,
    json,
    binary: Binary,
    uuid,
    interval,
    float_list: Float,
    null_only,

    pub const Int = struct { bits: u8 = 64, signed: bool = true };
    pub const Float = enum { f16, f32, f64 };
    pub const Decimal = struct { precision: u8, scale: i8 };
    pub const TimeUnit = enum { millis, micros, nanos };
    pub const Clock = struct { unit: TimeUnit, utc: bool = true };
    pub const Binary = struct { fixed_len: ?u32 = null, always_base64: bool = false };

    pub const int8: Meaning = .{ .int = .{ .bits = 8, .signed = true } };
    pub const int16: Meaning = .{ .int = .{ .bits = 16, .signed = true } };
    pub const int32: Meaning = .{ .int = .{ .bits = 32, .signed = true } };
    pub const int64: Meaning = .{ .int = .{ .bits = 64, .signed = true } };
    pub const int128: Meaning = .{ .int = .{ .bits = 128, .signed = true } };
    pub const uint8: Meaning = .{ .int = .{ .bits = 8, .signed = false } };
    pub const uint16: Meaning = .{ .int = .{ .bits = 16, .signed = false } };
    pub const uint32: Meaning = .{ .int = .{ .bits = 32, .signed = false } };
    pub const uint64: Meaning = .{ .int = .{ .bits = 64, .signed = false } };
    pub const float16: Meaning = .{ .float = .f16 };
    pub const float32: Meaning = .{ .float = .f32 };
    pub const float64: Meaning = .{ .float = .f64 };
    pub const bytes: Meaning = .{ .binary = .{} };

    /// What SQL calls it, without its parameters.
    pub fn name(m: Meaning) []const u8 {
        return switch (m) {
            .boolean => "BOOLEAN",
            .int => |i| if (i.signed) switch (i.bits) {
                8 => "TINYINT",
                16 => "SMALLINT",
                32 => "INTEGER",
                64 => "BIGINT",
                else => "HUGEINT",
            } else switch (i.bits) {
                8 => "UTINYINT",
                16 => "USMALLINT",
                32 => "UINTEGER",
                64 => "UBIGINT",
                else => "UHUGEINT",
            },
            .float => |f| switch (f) {
                .f16 => "FLOAT16",
                .f32 => "FLOAT",
                .f64 => "DOUBLE",
            },
            .decimal => "DECIMAL",
            .date => "DATE",
            .time => "TIME",
            .timestamp => "TIMESTAMP",
            .int96 => "INT96",
            .text => "VARCHAR",
            .json => "JSON",
            .binary => "BLOB",
            .uuid => "UUID",
            .interval => "INTERVAL",
            .float_list => |f| switch (f) {
                .f16 => "FLOAT16[]",
                .f32 => "FLOAT[]",
                .f64 => "DOUBLE[]",
            },
            .null_only => "NULL",
        };
    }

    /// Its name with the parameters, for a sentence about two types that may have the same one.
    pub fn format(m: Meaning, w: *std.Io.Writer) std.Io.Writer.Error!void {
        try w.writeAll(m.name());
        switch (m) {
            .decimal => |d| try w.print("({d}, {d})", .{ d.precision, d.scale }),
            .time, .timestamp => |clock| try w.print("({t}{s})", .{ clock.unit, if (clock.utc) ", UTC" else "" }),
            .binary => |b| if (b.fixed_len) |n|
                try w.print("({d}{s})", .{ n, if (b.always_base64) ", base64" else "" })
            else if (b.always_base64)
                try w.writeAll(" (base64)"),
            else => {},
        }
    }

    pub fn lane(m: Meaning) Lane {
        return switch (m) {
            .boolean, .null_only => .boolean,
            .int => |i| if (i.bits > 64 or (!i.signed and i.bits == 64)) .wide else .int,
            .float => .double,
            .decimal => |d| if (d.precision <= 18) .int else .wide,
            .date, .time, .timestamp => .int,
            .int96 => .wide,
            .text, .json, .binary, .uuid, .interval, .float_list => .bytes,
        };
    }

    /// Whether `m` is UTF-8 text (`VARCHAR`, `ENUM`, or `JSON`).
    pub fn isText(m: Meaning) bool {
        return m == .text or m == .json;
    }

    /// Whether text functions and `string_agg` read `m`'s bytes directly (`VARCHAR`, `ENUM`, `JSON`, `BLOB`, `BSON`),
    /// never structured fixed-width types (`UUID`, `INTERVAL`).
    pub fn isTextOrBytes(m: Meaning) bool {
        return m.isText() or m == .binary;
    }

    /// Whether `LIKE` and `ILIKE` may read `m`: text (`VARCHAR`, `ENUM`, `JSON`) or free-length `BYTE_ARRAY`
    /// (`BLOB`, `BSON`), never `FIXED_LEN_BYTE_ARRAY`, `UUID`, or `INTERVAL`.
    pub fn allowsLike(m: Meaning) bool {
        return switch (m) {
            .binary => |b| b.fixed_len == null,
            else => m.isTextOrBytes(),
        };
    }

    pub fn isOpaque(m: Meaning) bool {
        return m == .interval or m == .float_list;
    }

    pub fn eql(a: Meaning, b: Meaning) bool {
        return std.meta.eql(a, b);
    }
};

pub const Field = struct {
    name: []const u8,
    meaning: Meaning,
    nullable: bool = false,
    /// A FLOAT16 in the file. It's a DOUBLE to the query, but a condition rounds a decimal number beside it to a FLOAT:
    /// DuckDB reads it as one.
    half: bool = false,
    /// Computed from FLOAT arithmetic in DOUBLE where SQL rounds each step to FLOAT.
    /// `.table` refuses as a join or semi-join key; `.scalar` (a scalar subquery) also refuses in conditions.
    computed_float: ComputedFloat = .none,

    pub const ComputedFloat = enum {
        none,
        table,
        scalar,

        pub fn combine(a: ComputedFloat, b: ComputedFloat) ComputedFloat {
            return @enumFromInt(@max(@intFromEnum(a), @intFromEnum(b)));
        }
    };

    pub fn lane(f: Field) Lane {
        return f.meaning.lane();
    }
};

pub const Schema = []const Field;
