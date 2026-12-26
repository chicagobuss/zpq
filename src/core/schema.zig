const std = @import("std");
const thrift = @import("thrift.zig");
const limits = @import("limits.zig");

/// Capacity worth reserving before a thrift list has been validated.
///
/// The compact-protocol count is attacker-controlled. Bounding it only by
/// input bytes still lets a malformed footer turn (for example) 4 MiB of
/// remaining input into hundreds of MiB of `RowGroup` or `SchemaElement`
/// storage before parsing the first item. Keep the initial allocation no
/// larger than the unread input; valid larger lists continue growing as
/// elements are successfully decoded.
fn safeListReserve(comptime T: type, declared: usize, remaining: usize) usize {
    return @min(declared, remaining / @max(1, @sizeOf(T)));
}

/// Writer value-encoding profile; copied chunks retain their source encodings.
pub const ParquetVersion = enum {
    v1,
    v2,

    pub fn footer(self: ParquetVersion) i32 {
        return switch (self) {
            .v1 => 1,
            .v2 => 2,
        };
    }
};

pub const Type = enum(i32) {
    BOOLEAN = 0,
    INT32 = 1,
    INT64 = 2,
    INT96 = 3,
    FLOAT = 4,
    DOUBLE = 5,
    BYTE_ARRAY = 6,
    FIXED_LEN_BYTE_ARRAY = 7,
};

pub const ConvertedType = enum(i32) {
    UTF8 = 0,
    MAP = 1,
    MAP_KEY_VALUE = 2,
    LIST = 3,
    ENUM = 4,
    DECIMAL = 5,
    DATE = 6,
    TIME_MILLIS = 7,
    TIME_MICROS = 8,
    TIMESTAMP_MILLIS = 9,
    TIMESTAMP_MICROS = 10,
    UINT_8 = 11,
    UINT_16 = 12,
    UINT_32 = 13,
    UINT_64 = 14,
    INT_8 = 15,
    INT_16 = 16,
    INT_32 = 17,
    INT_64 = 18,
    JSON = 19,
    BSON = 20,
    INTERVAL = 21,
};

pub const TimeUnit = union(enum) {
    MILLIS: struct {},
    MICROS: struct {},
    NANOS: struct {},

    pub fn read(reader: *thrift.Reader) !TimeUnit {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;

        var unit: TimeUnit = .{ .MILLIS = .{} };
        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;
            switch (field.id) {
                1 => {
                    try reader.skip(.Struct);
                    unit = .{ .MILLIS = .{} };
                },
                2 => {
                    try reader.skip(.Struct);
                    unit = .{ .MICROS = .{} };
                },
                3 => {
                    try reader.skip(.Struct);
                    unit = .{ .NANOS = .{} };
                },
                else => try reader.skip(field.type),
            }
        }
        return unit;
    }

    pub fn write(self: TimeUnit, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        switch (self) {
            .MILLIS => {
                try writer.writeFieldBegin(.Struct, 1);
                writer.writeStructBegin();
                try writer.writeStructEnd();
            },
            .MICROS => {
                try writer.writeFieldBegin(.Struct, 2);
                writer.writeStructBegin();
                try writer.writeStructEnd();
            },
            .NANOS => {
                try writer.writeFieldBegin(.Struct, 3);
                writer.writeStructBegin();
                try writer.writeStructEnd();
            },
        }
        try writer.writeStructEnd();
    }
};

pub const IntType = struct { bitWidth: i8, isSigned: bool };
pub const DecimalType = struct { scale: i32, precision: i32 };
pub const TimestampType = struct { isAdjustedToUTC: bool, unit: TimeUnit };
pub const TimeType = struct { isAdjustedToUTC: bool, unit: TimeUnit };

pub const LogicalType = union(enum) {
    STRING: struct {},
    MAP: struct {},
    LIST: struct {},
    ENUM: struct {},
    DECIMAL: DecimalType,
    DATE: struct {},
    TIME: TimeType,
    TIMESTAMP: TimestampType,
    INTEGER: IntType,
    UNKNOWN: struct {},
    JSON: struct {},
    BSON: struct {},
    UUID: struct {},
    FLOAT16: struct {},

    pub fn read(reader: *thrift.Reader) !LogicalType {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;

        var lt: LogicalType = .{ .UNKNOWN = .{} };
        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;
            switch (field.id) {
                1 => {
                    try reader.skip(.Struct);
                    lt = .{ .STRING = .{} };
                },
                2 => {
                    try reader.skip(.Struct);
                    lt = .{ .MAP = .{} };
                },
                3 => {
                    try reader.skip(.Struct);
                    lt = .{ .LIST = .{} };
                },
                4 => {
                    try reader.skip(.Struct);
                    lt = .{ .ENUM = .{} };
                },
                5 => lt = .{ .DECIMAL = try readDecimal(reader) },
                6 => {
                    try reader.skip(.Struct);
                    lt = .{ .DATE = .{} };
                },
                7 => lt = .{ .TIME = try readTime(reader) },
                8 => lt = .{ .TIMESTAMP = try readTimestamp(reader) },
                10 => lt = .{ .INTEGER = try readInteger(reader) },
                11 => {
                    try reader.skip(.Struct);
                    lt = .{ .UNKNOWN = .{} };
                },
                12 => {
                    try reader.skip(.Struct);
                    lt = .{ .JSON = .{} };
                },
                13 => {
                    try reader.skip(.Struct);
                    lt = .{ .BSON = .{} };
                },
                14 => {
                    try reader.skip(.Struct);
                    lt = .{ .UUID = .{} };
                },
                15 => {
                    try reader.skip(.Struct);
                    lt = .{ .FLOAT16 = .{} };
                },
                else => try reader.skip(field.type),
            }
        }
        return lt;
    }

    fn readDecimal(reader: *thrift.Reader) !DecimalType {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;
        var res: DecimalType = .{ .scale = 0, .precision = 0 };
        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;
            switch (field.id) {
                1 => res.scale = try reader.readZigZag(i32),
                2 => res.precision = try reader.readZigZag(i32),
                else => try reader.skip(field.type),
            }
        }
        return res;
    }

    fn readTime(reader: *thrift.Reader) !TimeType {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;
        var adjusted = false;
        // Required by the format. Left unset it would be an undefined union tag that a later footer write
        // switches on, so a footer without it is rejected here.
        var unit: ?TimeUnit = null;
        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;
            switch (field.id) {
                1 => adjusted = (field.type == .True),
                2 => unit = try TimeUnit.read(reader),
                else => try reader.skip(field.type),
            }
        }
        return .{ .isAdjustedToUTC = adjusted, .unit = unit orelse return error.MissingTimeUnit };
    }

    fn readTimestamp(reader: *thrift.Reader) !TimestampType {
        const res = try readTime(reader);
        return TimestampType{
            .isAdjustedToUTC = res.isAdjustedToUTC,
            .unit = res.unit,
        };
    }

    fn readInteger(reader: *thrift.Reader) !IntType {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;
        var res: IntType = .{ .bitWidth = 0, .isSigned = false };
        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;
            switch (field.id) {
                1 => res.bitWidth = if (field.type == .Byte)
                    @as(i8, @bitCast(try reader.readByte()))
                else
                    std.math.cast(i8, try reader.readZigZag(i16)) orelse return error.InvalidBitWidth,
                2 => res.isSigned = (field.type == .True),
                else => try reader.skip(field.type),
            }
        }
        return res;
    }

    pub fn write(self: LogicalType, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        switch (self) {
            .STRING => {
                try writer.writeFieldBegin(.Struct, 1);
                writer.writeStructBegin();
                try writer.writeStructEnd();
            },
            .MAP => {
                try writer.writeFieldBegin(.Struct, 2);
                writer.writeStructBegin();
                try writer.writeStructEnd();
            },
            .LIST => {
                try writer.writeFieldBegin(.Struct, 3);
                writer.writeStructBegin();
                try writer.writeStructEnd();
            },
            .ENUM => {
                try writer.writeFieldBegin(.Struct, 4);
                writer.writeStructBegin();
                try writer.writeStructEnd();
            },
            .DECIMAL => |d| {
                try writer.writeFieldBegin(.Struct, 5);
                writer.writeStructBegin();
                try writer.writeFieldI32(1, d.scale);
                try writer.writeFieldI32(2, d.precision);
                try writer.writeStructEnd();
            },
            .DATE => {
                try writer.writeFieldBegin(.Struct, 6);
                writer.writeStructBegin();
                try writer.writeStructEnd();
            },
            .TIME => |t| {
                try writer.writeFieldBegin(.Struct, 7);
                writer.writeStructBegin();
                try writer.writeFieldBool(1, t.isAdjustedToUTC);
                try writer.writeFieldBegin(.Struct, 2);
                try t.unit.write(writer);
                try writer.writeStructEnd();
            },
            .TIMESTAMP => |t| {
                try writer.writeFieldBegin(.Struct, 8);
                writer.writeStructBegin();
                try writer.writeFieldBool(1, t.isAdjustedToUTC);
                try writer.writeFieldBegin(.Struct, 2);
                try t.unit.write(writer);
                try writer.writeStructEnd();
            },
            .INTEGER => |i| {
                try writer.writeFieldBegin(.Struct, 10);
                writer.writeStructBegin();
                try writer.writeFieldI8(1, i.bitWidth);
                try writer.writeFieldBool(2, i.isSigned);
                try writer.writeStructEnd();
            },
            .UNKNOWN => {
                try writer.writeFieldBegin(.Struct, 11);
                writer.writeStructBegin();
                try writer.writeStructEnd();
            },
            .JSON => {
                try writer.writeFieldBegin(.Struct, 12);
                writer.writeStructBegin();
                try writer.writeStructEnd();
            },
            .BSON => {
                try writer.writeFieldBegin(.Struct, 13);
                writer.writeStructBegin();
                try writer.writeStructEnd();
            },
            .UUID => {
                try writer.writeFieldBegin(.Struct, 14);
                writer.writeStructBegin();
                try writer.writeStructEnd();
            },
            .FLOAT16 => {
                try writer.writeFieldBegin(.Struct, 15);
                writer.writeStructBegin();
                try writer.writeStructEnd();
            },
        }
        try writer.writeStructEnd();
    }
};

pub const Encoding = enum(i32) {
    PLAIN = 0,
    PLAIN_DICTIONARY = 2,
    RLE = 3,
    BIT_PACKED = 4,
    DELTA_BINARY_PACKED = 5,
    DELTA_LENGTH_BYTE_ARRAY = 6,
    DELTA_BYTE_ARRAY = 7,
    RLE_DICTIONARY = 8,
    BYTE_STREAM_SPLIT = 9,
    ALP = 10,
    _,
};

pub const CompressionCodec = enum(i32) {
    UNCOMPRESSED = 0,
    SNAPPY = 1,
    GZIP = 2,
    LZO = 3,
    BROTLI = 4,
    LZ4 = 5,
    ZSTD = 6,
    LZ4_RAW = 7,
};

pub const PageType = enum(i32) {
    DATA_PAGE = 0,
    INDEX_PAGE = 1,
    DICTIONARY_PAGE = 2,
    DATA_PAGE_V2 = 3,
};

// Aliases for ArrayLists
pub const EncodingList = std.ArrayList(Encoding);
pub const StringList = std.ArrayList([]const u8);

pub const FieldRepetitionType = enum(i32) {
    REQUIRED = 0,
    OPTIONAL = 1,
    REPEATED = 2,
};

pub const SchemaElement = struct {
    type: ?Type,
    type_length: ?i32,
    repetition_type: ?FieldRepetitionType,
    name: []const u8,
    num_children: ?i32,
    converted_type: ?ConvertedType = null,
    logical_type: ?LogicalType = null,
    /// Borrowed complete LogicalType struct, including fields this reader does not interpret.
    logical_type_raw: []const u8 = &.{},
    scale: ?i32,
    precision: ?i32,
    field_id: ?i32,

    /// parquet.thrift's LogicalType union arms this reader keeps only as `logical_type_raw`.
    pub const RawLogicalType = enum(i16) { VARIANT = 16, GEOMETRY = 17, GEOGRAPHY = 18, _ };

    /// The logical type this element's values have: its recognized logical type, or the legacy ConvertedType's
    /// equivalent when it has none, so writers of either generation describe one column alike. INTERVAL and
    /// MAP_KEY_VALUE have no logical equivalent; an annotation this reader does not interpret stays `.UNKNOWN`.
    pub fn effectiveLogicalType(self: *const SchemaElement) ?LogicalType {
        if (self.logical_type) |lt| return lt;
        const ct = self.converted_type orelse return null;
        const int = struct {
            fn of(bits: i8, signed: bool) LogicalType {
                return .{ .INTEGER = .{ .bitWidth = bits, .isSigned = signed } };
            }
        };
        return switch (ct) {
            .UTF8 => .{ .STRING = .{} },
            .MAP => .{ .MAP = .{} },
            .LIST => .{ .LIST = .{} },
            .ENUM => .{ .ENUM = .{} },
            .DECIMAL => .{ .DECIMAL = .{ .scale = self.scale orelse 0, .precision = self.precision orelse 0 } },
            .DATE => .{ .DATE = .{} },
            // The format defines the legacy TIME and TIMESTAMP types as UTC-adjusted.
            .TIME_MILLIS => .{ .TIME = .{ .isAdjustedToUTC = true, .unit = .{ .MILLIS = .{} } } },
            .TIME_MICROS => .{ .TIME = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } },
            .TIMESTAMP_MILLIS => .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MILLIS = .{} } } },
            .TIMESTAMP_MICROS => .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } },
            .UINT_8 => int.of(8, false),
            .UINT_16 => int.of(16, false),
            .UINT_32 => int.of(32, false),
            .UINT_64 => int.of(64, false),
            .INT_8 => int.of(8, true),
            .INT_16 => int.of(16, true),
            .INT_32 => int.of(32, true),
            .INT_64 => int.of(64, true),
            .JSON => .{ .JSON = .{} },
            .BSON => .{ .BSON = .{} },
            .MAP_KEY_VALUE, .INTERVAL => null,
        };
    }

    /// Whether `a` and `b` annotate their values alike however each writer spelled it: recognized logical types as
    /// parsed (Thrift fields may come in any order and either header form), a legacy ConvertedType as its logical
    /// equivalent. An annotation this reader does not interpret is compared byte for byte, and its legacy fallback
    /// must be the same too: that fallback is how the values are read and printed (the same arm over UTF8 and over
    /// plain bytes is text in one file and binary in the other). Beside a recognized type, a legacy annotation either
    /// file leaves out is implied by it; two that are both present must agree. DECIMAL scale and precision are left
    /// to the caller, which compares them as resolved (`decimal.kindFromSchema`).
    pub fn sameAnnotation(a: *const SchemaElement, b: *const SchemaElement) bool {
        if ((a.converted_type == .INTERVAL) != (b.converted_type == .INTERVAL)) return false;
        const la = a.effectiveLogicalType() orelse return b.effectiveLogicalType() == null;
        const lb = b.effectiveLogicalType() orelse return false;
        if (std.meta.activeTag(la) != std.meta.activeTag(lb)) return false;
        if (la == .UNKNOWN) {
            return a.converted_type == b.converted_type and std.mem.eql(u8, a.logical_type_raw, b.logical_type_raw);
        }
        if (a.converted_type) |x| if (b.converted_type) |y| if (x != y) return false;
        return la == .DECIMAL or std.meta.eql(la, lb);
    }

    /// Whether this is the format's null type: a column that holds nothing but NULLs.
    pub fn isNullType(self: *const SchemaElement) bool {
        const lt = self.logical_type orelse return false;
        if (lt != .UNKNOWN) return false;
        // An annotation this reader does not interpret reads as UNKNOWN too.
        return @backingInt(self.rawLogicalType() orelse return true) == 11;
    }

    /// Whether a chunk of this element holds other bits than one of `to` would for the same values.
    pub fn converts(from: *const SchemaElement, to: *const SchemaElement) bool {
        // Its physical type says nothing, and a value in it is an error.
        if (from.isNullType()) return !to.isNullType();
        if (from.type != to.type or from.type_length != to.type_length) return true;
        const kind = @import("parquet/decimal.zig").kindFromSchema;
        const a = kind(from) orelse {
            // An integer is no DECIMAL's unscaled value. To another integer type its bits stay, unless it is a
            // UBIGINT past the BIGINT maximum: those are checked.
            return kind(to) != null or (isUnsignedInt64(from.*) and !isUnsignedInt64(to.*));
        };
        return a.scale != (kind(to) orelse return true).scale;
    }

    /// The statistics order zpq computes for a column of this element, or `.none` when zpq writes no bounds.
    /// Switches exhaustively over `Type`, `LogicalType`, and `ConvertedType` so a newly added type starts with
    /// no bounds until its order is explicitly added here.
    pub const BoundOrder = enum {
        none,
        boolean,
        i32,
        u32,
        i64,
        u64,
        f16,
        f32,
        f64,
        unsigned_bytes,
        decimal_bytes,

        pub fn hasOrder(self: BoundOrder) bool {
            return self != .none;
        }

        pub fn isFloat(self: BoundOrder) bool {
            return self == .f16 or self == .f32 or self == .f64;
        }
    };

    pub fn boundOrder(self: *const SchemaElement) BoundOrder {
        const phys = self.type orelse return .none;
        // INTERVAL has no LogicalType equivalent and has undefined sort order in the Parquet spec.
        if (self.converted_type == .INTERVAL) return .none;
        return switch (phys) {
            .BOOLEAN => if (self.logical_type == null and self.converted_type == null) .boolean else .none,
            .FLOAT => if (self.logical_type == null and self.converted_type == null) .f32 else .none,
            .DOUBLE => if (self.logical_type == null and self.converted_type == null) .f64 else .none,
            .INT96 => .none,
            .INT32 => if (self.logical_type) |lt| switch (lt) {
                .INTEGER => |it| if (it.bitWidth == 8 or it.bitWidth == 16 or it.bitWidth == 32)
                    (if (it.isSigned) .i32 else .u32)
                else
                    .none,
                .DATE, .DECIMAL => .i32,
                .TIME => |tm| if (tm.unit == .MILLIS) .i32 else .none,
                .STRING, .MAP, .LIST, .ENUM, .TIMESTAMP, .UNKNOWN, .JSON, .BSON, .UUID, .FLOAT16 => .none,
            } else if (self.converted_type) |ct| switch (ct) {
                .INT_8, .INT_16, .INT_32, .DATE, .TIME_MILLIS, .DECIMAL => .i32,
                .UINT_8, .UINT_16, .UINT_32 => .u32,
                .UTF8,
                .MAP,
                .MAP_KEY_VALUE,
                .LIST,
                .ENUM,
                .TIME_MICROS,
                .TIMESTAMP_MILLIS,
                .TIMESTAMP_MICROS,
                .UINT_64,
                .INT_64,
                .JSON,
                .BSON,
                .INTERVAL,
                => .none,
            } else .i32,
            .INT64 => if (self.logical_type) |lt| switch (lt) {
                .INTEGER => |it| if (it.bitWidth == 64)
                    (if (it.isSigned) .i64 else .u64)
                else
                    .none,
                .DECIMAL, .TIMESTAMP => .i64,
                .TIME => |tm| if (tm.unit == .MICROS or tm.unit == .NANOS) .i64 else .none,
                .STRING, .MAP, .LIST, .ENUM, .DATE, .UNKNOWN, .JSON, .BSON, .UUID, .FLOAT16 => .none,
            } else if (self.converted_type) |ct| switch (ct) {
                .INT_64, .TIME_MICROS, .TIMESTAMP_MILLIS, .TIMESTAMP_MICROS, .DECIMAL => .i64,
                .UINT_64 => .u64,
                .UTF8,
                .MAP,
                .MAP_KEY_VALUE,
                .LIST,
                .ENUM,
                .DATE,
                .TIME_MILLIS,
                .UINT_8,
                .UINT_16,
                .UINT_32,
                .INT_8,
                .INT_16,
                .INT_32,
                .JSON,
                .BSON,
                .INTERVAL,
                => .none,
            } else .i64,
            .BYTE_ARRAY => if (self.logical_type) |lt| switch (lt) {
                .STRING, .ENUM, .JSON, .BSON => .unsigned_bytes,
                .DECIMAL => .decimal_bytes,
                .MAP, .LIST, .DATE, .TIME, .TIMESTAMP, .INTEGER, .UNKNOWN, .UUID, .FLOAT16 => .none,
            } else if (self.converted_type) |ct| switch (ct) {
                .UTF8, .ENUM, .JSON, .BSON => .unsigned_bytes,
                .DECIMAL => .decimal_bytes,
                .MAP,
                .MAP_KEY_VALUE,
                .LIST,
                .DATE,
                .TIME_MILLIS,
                .TIME_MICROS,
                .TIMESTAMP_MILLIS,
                .TIMESTAMP_MICROS,
                .UINT_8,
                .UINT_16,
                .UINT_32,
                .UINT_64,
                .INT_8,
                .INT_16,
                .INT_32,
                .INT_64,
                .INTERVAL,
                => .none,
            } else .unsigned_bytes,
            .FIXED_LEN_BYTE_ARRAY => blk: {
                const len = self.type_length orelse break :blk .none;
                if (len <= 0) break :blk .none;
                break :blk if (self.logical_type) |lt| switch (lt) {
                    .UUID => if (len == 16) .unsigned_bytes else .none,
                    .FLOAT16 => if (len == 2) .f16 else .none,
                    .DECIMAL => .decimal_bytes,
                    .STRING, .MAP, .LIST, .ENUM, .DATE, .TIME, .TIMESTAMP, .INTEGER, .UNKNOWN, .JSON, .BSON => .none,
                } else if (self.converted_type) |ct| switch (ct) {
                    .DECIMAL => .decimal_bytes,
                    .UTF8,
                    .MAP,
                    .MAP_KEY_VALUE,
                    .LIST,
                    .ENUM,
                    .DATE,
                    .TIME_MILLIS,
                    .TIME_MICROS,
                    .TIMESTAMP_MILLIS,
                    .TIMESTAMP_MICROS,
                    .UINT_8,
                    .UINT_16,
                    .UINT_32,
                    .UINT_64,
                    .INT_8,
                    .INT_16,
                    .INT_32,
                    .INT_64,
                    .JSON,
                    .BSON,
                    .INTERVAL,
                    => .none,
                } else .unsigned_bytes;
            },
        };
    }

    /// The `ColumnOrder` union member zpq declares for a column it encodes itself: 0 (empty union) when zpq
    /// writes no bounds for this element.
    /// Whether the deprecated `Statistics.min`/`max` pair uses the same order as this column's type-defined order.
    pub fn deprecatedOrderIsTypeOrder(self: *const SchemaElement) bool {
        return switch (self.boundOrder()) {
            .boolean, .i32, .i64, .f32, .f64 => blk: {
                const phys = self.type orelse break :blk false;
                const dec_prec: ?i32 = if (self.logical_type) |lt| switch (lt) {
                    .DECIMAL => |d| d.precision,
                    else => if (self.converted_type == .DECIMAL) self.precision else null,
                } else if (self.converted_type == .DECIMAL) self.precision else null;
                const is_dec = (if (self.logical_type) |lt| lt == .DECIMAL else false) or self.converted_type == .DECIMAL;
                if (is_dec) {
                    const prec = dec_prec orelse break :blk false;
                    const max_prec: i32 = if (phys == .INT32) 9 else if (phys == .INT64) 18 else break :blk false;
                    if (prec <= 0 or prec > max_prec) break :blk false;
                }
                break :blk true;
            },
            .u32, .u64, .f16, .unsigned_bytes, .decimal_bytes, .none => false,
        };
    }

    /// Whether zpq writes or accepts a split-block Bloom filter for a column of this element.
    pub fn supportsBloom(self: *const SchemaElement) bool {
        return switch (self.boundOrder()) {
            .none, .boolean, .decimal_bytes => false,
            .i32, .u32, .i64, .u64, .f16, .f32, .f64, .unsigned_bytes => true,
        };
    }

    /// The union arm `logical_type_raw` holds, when it holds one.
    pub fn rawLogicalType(self: *const SchemaElement) ?RawLogicalType {
        if (self.logical_type_raw.len == 0) return null;
        var reader = thrift.Reader.init(self.logical_type_raw);
        const field = reader.readFieldBegin() catch return null;
        if (field.type == .Stop) return null;
        return @fromBackingInt(@intCast(field.id));
    }

    pub fn read(reader: *thrift.Reader) !SchemaElement {
        const saved_id = reader.last_field_id;
        defer reader.last_field_id = saved_id;

        var elem = SchemaElement{
            .type = null,
            .type_length = null,
            .repetition_type = null,
            .name = "",
            .num_children = null,
            .converted_type = null,
            .logical_type = null,
            .scale = null,
            .precision = null,
            .field_id = null,
        };

        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;

            switch (field.id) {
                1 => elem.type = (std.enums.fromInt(Type, try reader.readZigZag(i32)) orelse return error.InvalidEnumValue),
                2 => elem.type_length = try reader.readZigZag(i32),
                3 => elem.repetition_type = (std.enums.fromInt(FieldRepetitionType, try reader.readZigZag(i32)) orelse return error.InvalidEnumValue),
                4 => elem.name = try reader.readString(),
                5 => elem.num_children = try reader.readZigZag(i32),
                6 => elem.converted_type = (std.enums.fromInt(ConvertedType, try reader.readZigZag(i32)) orelse return error.InvalidEnumValue),
                7 => elem.scale = try reader.readZigZag(i32),
                8 => elem.precision = try reader.readZigZag(i32),
                9 => elem.field_id = try reader.readZigZag(i32),
                10 => {
                    if (field.type != .Struct) return error.InvalidThriftType;
                    const start = reader.pos;
                    elem.logical_type = try LogicalType.read(reader);
                    elem.logical_type_raw = reader.data[start..reader.pos];
                },
                else => try reader.skip(field.type),
            }
        }
        return elem;
    }

    pub fn write(self: *const SchemaElement, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        if (self.type) |t| try writer.writeFieldI32(1, @backingInt(t));
        if (self.type_length) |v| try writer.writeFieldI32(2, v);
        if (self.repetition_type) |rt| try writer.writeFieldI32(3, @backingInt(rt));
        try writer.writeFieldString(4, self.name);
        if (self.num_children) |v| try writer.writeFieldI32(5, v);
        if (self.converted_type) |ct| try writer.writeFieldI32(6, @backingInt(ct));
        if (self.scale) |v| try writer.writeFieldI32(7, v);
        if (self.precision) |v| try writer.writeFieldI32(8, v);
        if (self.field_id) |v| try writer.writeFieldI32(9, v);
        if (self.logical_type_raw.len != 0) {
            try writer.writeFieldBegin(.Struct, 10);
            try writer.writeBytes(self.logical_type_raw);
        } else if (self.logical_type) |*lt| {
            try writer.writeFieldBegin(.Struct, 10);
            try lt.write(writer);
        }
        try writer.writeStructEnd();
    }
};

/// True for an INT32-backed column annotated UNSIGNED at ≤32 bits
/// (`UINT_8/16/32` converted type, or `INTEGER{bitWidth<=32, isSigned=false}`).
/// Such a column's top bit is a value bit, not a sign bit, so decoding it — or
/// reading its `Statistics` min/max — as a signed `i32` turns `0xFFFFFFFF` into
/// `-1` and corrupts sum/min/max. Callers route these through the zero-extended
/// i64 lane instead. uint64 is excluded: a u64 can't zero-extend into i64, so
/// `isUnsignedInt64` gives it its own lane.
pub fn isUnsignedIntTo32(se: SchemaElement) bool {
    if (se.logical_type) |lt| switch (lt) {
        .INTEGER => |it| return !it.isSigned and it.bitWidth <= 32,
        else => {},
    };
    if (se.converted_type) |ct| switch (ct) {
        .UINT_8, .UINT_16, .UINT_32 => return true,
        else => {},
    };
    return false;
}

/// True for an unsigned 64-bit INT64 column (`UINT_64` converted type, or
/// `INTEGER{bitWidth=64, isSigned=false}`). Unlike ≤32-bit unsigned ints, a u64
/// can't zero-extend into the i64 lane, so it's carried as raw i64 bits and the
/// aggregate fold reinterprets them as u64 (widening to i128 for sum/min/max).
pub fn isUnsignedInt64(se: SchemaElement) bool {
    if (se.logical_type) |lt| switch (lt) {
        .INTEGER => |it| return !it.isSigned and it.bitWidth == 64,
        else => {},
    };
    if (se.converted_type) |ct| switch (ct) {
        .UINT_64 => return true,
        else => {},
    };
    return false;
}

/// Any unsigned integer column. Its statistics are unsigned-ordered, so the
/// signed stat fold and signed pruning must not read them; its values sit in
/// the signed physical lane as raw bits, so filters, output and the writer
/// treat them as unsigned.
pub fn isUnsignedInt(se: SchemaElement) bool {
    return isUnsignedIntTo32(se) or isUnsignedInt64(se);
}

/// FLOAT16 (IEEE half) column — physically FIXED_LEN_BYTE_ARRAY(2) annotated
/// with the FLOAT16 logical type. Decoded to f64 for numeric agg/filter/expr
/// (the same f64 lane decimals use), rather than left as raw bytes.
pub fn isFloat16(se: SchemaElement) bool {
    if (se.logical_type) |lt| return lt == .FLOAT16;
    return false;
}

pub const DataPageHeader = struct {
    num_values: i32,
    encoding: Encoding,
    definition_level_encoding: Encoding,
    repetition_level_encoding: Encoding,
    // Page-header statistics are not consumed by the current scan path.

    pub fn read(reader: *thrift.Reader) !DataPageHeader {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;

        var header = DataPageHeader{
            .num_values = 0,
            .encoding = .PLAIN,
            .definition_level_encoding = .PLAIN,
            .repetition_level_encoding = .PLAIN,
        };

        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;

            switch (field.id) {
                1 => header.num_values = try reader.readZigZag(i32),
                2 => header.encoding = (std.enums.fromInt(Encoding, try reader.readZigZag(i32)) orelse return error.InvalidEnumValue),
                3 => header.definition_level_encoding = (std.enums.fromInt(Encoding, try reader.readZigZag(i32)) orelse return error.InvalidEnumValue),
                4 => header.repetition_level_encoding = (std.enums.fromInt(Encoding, try reader.readZigZag(i32)) orelse return error.InvalidEnumValue),
                else => try reader.skip(field.type),
            }
        }
        return header;
    }

    pub fn write(self: *const DataPageHeader, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        try writer.writeFieldI32(1, self.num_values);
        try writer.writeFieldI32(2, @backingInt(self.encoding));
        try writer.writeFieldI32(3, @backingInt(self.definition_level_encoding));
        try writer.writeFieldI32(4, @backingInt(self.repetition_level_encoding));
        try writer.writeStructEnd();
    }
};

pub const DictionaryPageHeader = struct {
    num_values: i32,
    encoding: Encoding,
    is_sorted: ?bool,

    pub fn read(reader: *thrift.Reader) !DictionaryPageHeader {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;

        var header = DictionaryPageHeader{
            .num_values = 0,
            .encoding = .PLAIN,
            .is_sorted = null,
        };

        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;

            switch (field.id) {
                1 => header.num_values = try reader.readZigZag(i32),
                2 => header.encoding = (std.enums.fromInt(Encoding, try reader.readZigZag(i32)) orelse return error.InvalidEnumValue),
                3 => header.is_sorted = (field.type == .True),
                else => try reader.skip(field.type),
            }
        }
        return header;
    }

    pub fn write(self: *const DictionaryPageHeader, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        try writer.writeFieldI32(1, self.num_values);
        try writer.writeFieldI32(2, @backingInt(self.encoding));
        if (self.is_sorted) |v| try writer.writeFieldBool(3, v);
        try writer.writeStructEnd();
    }
};

/// Modern data page header (page_type == DATA_PAGE_V2). Differs from
/// V1 in three load-bearing ways:
///   1. Levels are stored UNCOMPRESSED in the page body, with their
///      lengths reported in this header (not as `<u32 LE>` prefixes
///      inside the compressed payload).
///   2. Only the values portion is optionally compressed (per
///      `is_compressed`); levels are never compressed.
///   3. The header distinguishes leaves (`num_values`) from logical
///      rows (`num_rows`), and reports `num_nulls` directly.
pub const DataPageHeaderV2 = struct {
    num_values: i32,
    num_nulls: i32,
    num_rows: i32,
    encoding: Encoding,
    definition_levels_byte_length: i32,
    repetition_levels_byte_length: i32,
    is_compressed: bool, // default true per spec
    // Page-header statistics are not consumed by the current scan path.

    pub fn read(reader: *thrift.Reader) !DataPageHeaderV2 {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;

        var header = DataPageHeaderV2{
            .num_values = 0,
            .num_nulls = 0,
            .num_rows = 0,
            .encoding = .PLAIN,
            .definition_levels_byte_length = 0,
            .repetition_levels_byte_length = 0,
            .is_compressed = true, // spec default
        };

        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;
            switch (field.id) {
                1 => header.num_values = try reader.readZigZag(i32),
                2 => header.num_nulls = try reader.readZigZag(i32),
                3 => header.num_rows = try reader.readZigZag(i32),
                4 => header.encoding = (std.enums.fromInt(Encoding, try reader.readZigZag(i32)) orelse return error.InvalidEnumValue),
                5 => header.definition_levels_byte_length = try reader.readZigZag(i32),
                6 => header.repetition_levels_byte_length = try reader.readZigZag(i32),
                7 => header.is_compressed = (field.type == .True),
                else => try reader.skip(field.type),
            }
        }
        return header;
    }

    pub fn write(self: *const DataPageHeaderV2, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        try writer.writeFieldI32(1, self.num_values);
        try writer.writeFieldI32(2, self.num_nulls);
        try writer.writeFieldI32(3, self.num_rows);
        try writer.writeFieldI32(4, @backingInt(self.encoding));
        try writer.writeFieldI32(5, self.definition_levels_byte_length);
        try writer.writeFieldI32(6, self.repetition_levels_byte_length);
        // is_compressed defaults to true; only emit when false.
        if (!self.is_compressed) try writer.writeFieldBool(7, false);
        try writer.writeStructEnd();
    }
};

pub const PageHeader = struct {
    type: PageType,
    uncompressed_page_size: i32,
    compressed_page_size: i32,
    crc: ?i32,
    data_page_header: ?DataPageHeader,
    dictionary_page_header: ?DictionaryPageHeader,
    data_page_header_v2: ?DataPageHeaderV2,

    pub fn read(reader: *thrift.Reader) !PageHeader {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;

        var header = PageHeader{
            .type = .DATA_PAGE,
            .uncompressed_page_size = 0,
            .compressed_page_size = 0,
            .crc = null,
            .data_page_header = null,
            .dictionary_page_header = null,
            .data_page_header_v2 = null,
        };

        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;

            switch (field.id) {
                1 => header.type = (std.enums.fromInt(PageType, try reader.readZigZag(i32)) orelse return error.InvalidEnumValue),
                2 => header.uncompressed_page_size = try reader.readZigZag(i32),
                3 => header.compressed_page_size = try reader.readZigZag(i32),
                4 => header.crc = try reader.readZigZag(i32),
                5 => header.data_page_header = try DataPageHeader.read(reader),
                7 => header.dictionary_page_header = try DictionaryPageHeader.read(reader),
                8 => header.data_page_header_v2 = try DataPageHeaderV2.read(reader),
                else => try reader.skip(field.type),
            }
        }
        return header;
    }

    pub fn write(self: *const PageHeader, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        try writer.writeFieldI32(1, @backingInt(self.type));
        try writer.writeFieldI32(2, self.uncompressed_page_size);
        try writer.writeFieldI32(3, self.compressed_page_size);
        if (self.crc) |v| try writer.writeFieldI32(4, v);
        if (self.data_page_header) |*dph| {
            try writer.writeFieldBegin(.Struct, 5);
            try dph.write(writer);
        }
        if (self.dictionary_page_header) |*dph| {
            try writer.writeFieldBegin(.Struct, 7);
            try dph.write(writer);
        }
        if (self.data_page_header_v2) |*dph| {
            try writer.writeFieldBegin(.Struct, 8);
            try dph.write(writer);
        }
        try writer.writeStructEnd();
    }
};

/// Compact protocol carries a bool struct field's value in the field header's type nibble.
fn boolField(t: thrift.Type) ?bool {
    return switch (t) {
        .True => true,
        .False => false,
        else => null,
    };
}

pub const Statistics = struct {
    max: ?[]const u8 = null,
    min: ?[]const u8 = null,
    null_count: ?i64 = null,
    distinct_count: ?i64 = null,
    max_value: ?[]const u8 = null,
    min_value: ?[]const u8 = null,
    /// False means `max_value` (`min_value`) is a cut bound rather than a value present in the chunk: it prunes but
    /// answers nothing. Written back, so a chunk copied byte for byte keeps what its writer said, and set by zpq's own
    /// writer wherever it writes a bound (`encoder.computeStats`).
    is_max_value_exact: ?bool = null,
    is_min_value_exact: ?bool = null,
    /// NaN values in a FLOAT/DOUBLE chunk, which its bounds leave out. The writer counts its own chunks' NaN, and a
    /// chunk copied byte for byte keeps its count. Missing means NaN may be present.
    nan_count: ?i64 = null,

    pub const TypedBounds = struct { min: []const u8, max: []const u8 };

    /// Clear all min/max bound fields and exactness flags while keeping counts.
    pub fn stripBounds(self: *Statistics) void {
        self.min = null;
        self.max = null;
        self.min_value = null;
        self.max_value = null;
        self.is_min_value_exact = null;
        self.is_max_value_exact = null;
    }

    /// Bounds guaranteed to be in `elem`'s type-defined order: `min_value`/`max_value` when both are present,
    /// else deprecated `min`/`max` only when that type's deprecated order equals its type-defined order.
    pub fn typeOrderedBounds(self: Statistics, elem: SchemaElement) ?TypedBounds {
        if (self.min_value) |lo| if (self.max_value) |hi| return .{ .min = lo, .max = hi };
        const lo = self.min orelse return null;
        const hi = self.max orelse return null;
        if (!elem.deprecatedOrderIsTypeOrder()) return null;
        return .{ .min = lo, .max = hi };
    }

    pub fn read(reader: *thrift.Reader) !Statistics {
        var stats: Statistics = .{};
        try readInto(reader, &stats);
        return stats;
    }

    /// `read` into `stats`, in place: the footer reads one per chunk, and a returned copy is what it stalled on.
    pub fn readInto(reader: *thrift.Reader, stats: *Statistics) !void {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;

        stats.* = .{};
        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;

            switch (field.id) {
                1 => stats.max = try reader.readString(),
                2 => stats.min = try reader.readString(),
                3 => stats.null_count = try reader.readZigZag(i64),
                4 => stats.distinct_count = try reader.readZigZag(i64),
                5 => stats.max_value = try reader.readString(),
                6 => stats.min_value = try reader.readString(),
                // A malformed (non-bool) flag is left unset, which callers read as "not known exact".
                7 => if (boolField(field.type)) |b| {
                    stats.is_max_value_exact = b;
                } else try reader.skip(field.type),
                8 => if (boolField(field.type)) |b| {
                    stats.is_min_value_exact = b;
                } else try reader.skip(field.type),
                9 => if (field.type == .I64) {
                    stats.nan_count = try reader.readZigZag(i64);
                } else try reader.skip(field.type),
                else => try reader.skip(field.type),
            }
        }
    }

    pub fn write(self: *const Statistics, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        if (self.max) |v| try writer.writeFieldString(1, v);
        if (self.min) |v| try writer.writeFieldString(2, v);
        if (self.null_count) |v| try writer.writeFieldI64(3, v);
        if (self.distinct_count) |v| try writer.writeFieldI64(4, v);
        if (self.max_value) |v| try writer.writeFieldString(5, v);
        if (self.min_value) |v| try writer.writeFieldString(6, v);
        if (self.is_max_value_exact) |v| try writer.writeFieldBool(7, v);
        if (self.is_min_value_exact) |v| try writer.writeFieldBool(8, v);
        if (self.nan_count) |v| try writer.writeFieldI64(9, v);
        try writer.writeStructEnd();
    }
};

/// One `PageEncodingStats` entry: how many pages of a type a chunk holds in an encoding. Kept as the raw values, so
/// a page type or encoding this reader does not know cannot fail the footer.
pub const PageEncodingStats = struct {
    page_type: i32,
    encoding: i32,
    count: i32,

    fn read(reader: *thrift.Reader) !PageEncodingStats {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;
        var s: PageEncodingStats = .{ .page_type = -1, .encoding = -1, .count = 0 };
        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;
            switch (field.id) {
                1 => s.page_type = try reader.readZigZag(i32),
                2 => s.encoding = try reader.readZigZag(i32),
                3 => s.count = try reader.readZigZag(i32),
                else => try reader.skip(field.type),
            }
        }
        return s;
    }

    fn write(self: *const PageEncodingStats, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        try writer.writeFieldI32(1, self.page_type);
        try writer.writeFieldI32(2, self.encoding);
        try writer.writeFieldI32(3, self.count);
        try writer.writeStructEnd();
    }
};

pub const ColumnMetaData = struct {
    /// Runtime source-writer policy. Copy/recompression preserves it; newly encoded columns start trusted.
    writer_stats: @import("parquet/writer_statistics.zig").Policy = .trust,
    type: Type,
    encodings: EncodingList,
    path_in_schema: StringList,
    codec: CompressionCodec,
    num_values: i64,
    total_uncompressed_size: i64,
    total_compressed_size: i64,
    data_page_offset: i64,
    index_page_offset: ?i64,
    dictionary_page_offset: ?i64,
    statistics: ?Statistics = null,
    /// Field 13: the chunk's pages by type and encoding. It is what tells a dictionary that covers every value from one
    /// a writer abandoned partway; a byte copy keeps the pages, so it keeps these too.
    encoding_stats: ?std.ArrayList(PageEncodingStats) = null,
    /// Fields 14/15: where the chunk's split-block Bloom filter (header and bitset) lies in the file. Older
    /// parquet-java leaves the length out. A copy that moves the chunk must move or drop these with it.
    bloom_filter_offset: ?i64 = null,
    bloom_filter_length: ?i32 = null,
    /// Field 16, of its parts the first: how many bytes all values of a BYTE_ARRAY chunk have, one that is there several
    /// times counted each time. Read only, and only some writers have it. A copy goes without it.
    byte_array_bytes: ?u64 = null,

    pub fn read(allocator: std.mem.Allocator, reader: *thrift.Reader) !ColumnMetaData {
        var meta: ColumnMetaData = undefined;
        try readInto(allocator, reader, &meta);
        return meta;
    }

    /// `read` into `meta`, in place, which it overwrites: a returned copy of this struct, per chunk, then copied
    /// again into its `ColumnChunk`, was most of a large footer's parse (store-forwarding stalls, not decode).
    pub fn readInto(allocator: std.mem.Allocator, reader: *thrift.Reader, meta: *ColumnMetaData) !void {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;

        meta.* = ColumnMetaData{
            .type = .INT32,
            .encodings = .empty,
            .path_in_schema = .empty,
            .codec = .UNCOMPRESSED,
            .num_values = 0,
            .total_uncompressed_size = 0,
            .total_compressed_size = 0,
            .data_page_offset = 0,
            .index_page_offset = null,
            .dictionary_page_offset = null,
            .statistics = null,
        };
        errdefer meta.encodings.deinit(allocator);
        errdefer meta.path_in_schema.deinit(allocator);
        errdefer if (meta.encoding_stats) |*es| es.deinit(allocator);

        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;

            switch (field.id) {
                1 => meta.type = (std.enums.fromInt(Type, try reader.readZigZag(i32)) orelse return error.InvalidEnumValue),
                2 => {
                    const header = try reader.readByte();
                    var size = @as(usize, header >> 4);
                    if (size == 0xF) size = try reader.readVarInt(usize);
                    try meta.encodings.ensureTotalCapacityPrecise(
                        allocator,
                        safeListReserve(Encoding, size, reader.remaining()),
                    );
                    var i: usize = 0;
                    while (i < size) : (i += 1) {
                        try meta.encodings.append(allocator, (std.enums.fromInt(Encoding, try reader.readZigZag(i32)) orelse return error.InvalidEnumValue));
                    }
                },
                3 => {
                    const header = try reader.readByte();
                    var size = @as(usize, header >> 4);
                    if (size == 0xF) size = try reader.readVarInt(usize);
                    try meta.path_in_schema.ensureTotalCapacityPrecise(
                        allocator,
                        safeListReserve([]const u8, size, reader.remaining()),
                    );
                    var i: usize = 0;
                    while (i < size) : (i += 1) {
                        try meta.path_in_schema.append(allocator, try reader.readString());
                    }
                },
                4 => meta.codec = (std.enums.fromInt(CompressionCodec, try reader.readZigZag(i32)) orelse return error.InvalidEnumValue),
                5 => meta.num_values = try reader.readZigZag(i64),
                6 => meta.total_uncompressed_size = try reader.readZigZag(i64),
                7 => meta.total_compressed_size = try reader.readZigZag(i64),
                8 => try reader.skip(field.type), // key_value_metadata is not needed by the engine
                9 => meta.data_page_offset = try reader.readZigZag(i64),
                10 => meta.index_page_offset = try reader.readZigZag(i64),
                11 => {
                    // A dictionary page can never legitimately start at offset 0
                    // (or any offset < 4): the file opens with the 4-byte "PAR1"
                    // magic, so the earliest a page can begin is offset 4. Some
                    // writers (see dict-page-offset-zero.parquet) emit a spurious
                    // dictionary_page_offset == 0 on chunks that have no dictionary
                    // at all. Treat that as absent so every downstream chunk-start
                    // computation falls back to data_page_offset instead of reading
                    // the magic bytes as a page header.
                    const dpo = try reader.readZigZag(i64);
                    if (dpo >= 4) meta.dictionary_page_offset = dpo else meta.dictionary_page_offset = null;
                },
                12 => {
                    meta.statistics = @as(Statistics, .{});
                    try Statistics.readInto(reader, &meta.statistics.?);
                },
                13 => {
                    const header = try reader.readByte();
                    var size = @as(usize, header >> 4);
                    if (size == 0xF) size = try reader.readVarInt(usize);
                    var list: std.ArrayList(PageEncodingStats) = .empty;
                    errdefer list.deinit(allocator);
                    try list.ensureTotalCapacityPrecise(
                        allocator,
                        safeListReserve(PageEncodingStats, size, reader.remaining()),
                    );
                    for (0..size) |_| try list.append(allocator, try PageEncodingStats.read(reader));
                    if (meta.encoding_stats) |*old| old.deinit(allocator);
                    meta.encoding_stats = list;
                },
                // A malformed location reads as no filter, never as a footer error.
                14 => if (field.type == .I64) {
                    meta.bloom_filter_offset = try reader.readZigZag(i64);
                } else try reader.skip(field.type),
                15 => if (field.type == .I32) {
                    meta.bloom_filter_length = try reader.readZigZag(i32);
                } else try reader.skip(field.type),
                16 => if (field.type == .Struct) {
                    meta.byte_array_bytes = try readByteArrayBytes(reader);
                } else try reader.skip(field.type),
                else => try reader.skip(field.type),
            }
        }
    }

    /// Of a `SizeStatistics`. As for a filter's place, what makes no sense isn't there, and is no error.
    fn readByteArrayBytes(reader: *thrift.Reader) !?u64 {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;
        var bytes: ?u64 = null;
        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) return bytes;
            if (field.id == 1 and field.type == .I64) {
                bytes = std.math.cast(u64, try reader.readZigZag(i64));
            } else try reader.skip(field.type);
        }
    }

    pub fn deinit(self: *ColumnMetaData, allocator: std.mem.Allocator) void {
        self.encodings.deinit(allocator);
        if (self.encoding_stats) |*es| es.deinit(allocator);
        // Note: strings in path_in_schema are slices into the footer buffer, not owned.
        self.path_in_schema.deinit(allocator);
    }

    pub fn write(self: *const ColumnMetaData, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        try writer.writeFieldI32(1, @backingInt(self.type));
        // Field 2: encodings list
        try writer.writeFieldListBegin(2, .I32, self.encodings.items.len);
        for (self.encodings.items) |enc| {
            try writer.writeZigZag(@as(i32, @backingInt(enc)));
        }
        // Field 3: path_in_schema list
        try writer.writeFieldListBegin(3, .Binary, self.path_in_schema.items.len);
        for (self.path_in_schema.items) |path| {
            try writer.writeString(path);
        }
        try writer.writeFieldI32(4, @backingInt(self.codec));
        try writer.writeFieldI64(5, self.num_values);
        try writer.writeFieldI64(6, self.total_uncompressed_size);
        try writer.writeFieldI64(7, self.total_compressed_size);
        try writer.writeFieldI64(9, self.data_page_offset);
        if (self.index_page_offset) |v| try writer.writeFieldI64(10, v);
        if (self.dictionary_page_offset) |v| try writer.writeFieldI64(11, v);
        if (self.statistics) |*s| {
            try writer.writeFieldBegin(.Struct, 12);
            try s.write(writer);
        }
        if (self.encoding_stats) |es| {
            try writer.writeFieldListBegin(13, .Struct, es.items.len);
            for (es.items) |*e| try e.write(writer);
        }
        if (self.bloom_filter_offset) |v| try writer.writeFieldI64(14, v);
        if (self.bloom_filter_length) |v| try writer.writeFieldI32(15, v);
        try writer.writeStructEnd();
    }
};

pub const ColumnChunk = struct {
    file_path: ?[]const u8,
    file_offset: i64,
    meta_data: ?ColumnMetaData,
    // Page index locations (for page-level filtering)
    offset_index_offset: ?i64 = null,
    offset_index_length: ?i32 = null,
    column_index_offset: ?i64 = null,
    column_index_length: ?i32 = null,
    /// Fields 8/9 (crypto_metadata, encrypted_column_metadata): the chunk is encrypted. Its Bloom filter is too, and is
    /// never read.
    encrypted: bool = false,
    /// Runtime only, per query, never serialized: the PLAIN bytes of the `=` literals this chunk's Bloom filter or
    /// dictionary proved absent. Written by `filter/membership.zig` before any row group is planned, read by
    /// `filter/prune.zig` at `=` leaves, so the S3 planner and the scan workers see the same answer.
    absent: []const []const u8 = &.{},
    /// Runtime only, per query, never serialized: `filter/nanprobe.zig` read this FLOAT/DOUBLE chunk and found no NaN.
    /// Read by `filter/prune.zig` as a NaN count of zero.
    nan_free: bool = false,
    /// Runtime only, write side: the Bloom filter (header and bitset) an output chunk carries, copied from its source
    /// or built for it. `fastpath.placeFilters` writes it after the row groups and points fields 14/15 at it.
    bloom_out: []const u8 = &.{},
    /// Runtime only, write side: the ColumnIndex and OffsetIndex an output chunk carries, serialized, the offsets in
    /// the OffsetIndex final. `page_index.placeCarried` writes them after the row groups and points fields 4-7 at them.
    column_index_out: []const u8 = &.{},
    offset_index_out: []const u8 = &.{},

    pub fn read(allocator: std.mem.Allocator, reader: *thrift.Reader) !ColumnChunk {
        var chunk: ColumnChunk = undefined;
        try readInto(allocator, reader, &chunk);
        return chunk;
    }

    /// `read` into `chunk`, in place, which it overwrites (see `ColumnMetaData.readInto`).
    pub fn readInto(allocator: std.mem.Allocator, reader: *thrift.Reader, chunk: *ColumnChunk) !void {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;

        chunk.* = .{ .file_path = null, .file_offset = 0, .meta_data = null };

        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;

            switch (field.id) {
                1 => chunk.file_path = try reader.readString(),
                2 => chunk.file_offset = try reader.readZigZag(i64),
                3 => {
                    // Repeated: the later one wins, and the earlier one is freed rather than leaked.
                    if (chunk.meta_data) |*old| old.deinit(allocator);
                    chunk.meta_data = @as(ColumnMetaData, undefined);
                    ColumnMetaData.readInto(allocator, reader, &chunk.meta_data.?) catch |err| {
                        chunk.meta_data = null;
                        return err;
                    };
                },
                4 => chunk.offset_index_offset = try reader.readZigZag(i64),
                5 => chunk.offset_index_length = try reader.readZigZag(i32),
                6 => chunk.column_index_offset = try reader.readZigZag(i64),
                7 => chunk.column_index_length = try reader.readZigZag(i32),
                8, 9 => {
                    chunk.encrypted = true;
                    try reader.skip(field.type);
                },
                else => try reader.skip(field.type),
            }
        }
    }

    pub fn deinit(self: *ColumnChunk, allocator: std.mem.Allocator) void {
        // file_path is a slice into footer buffer.
        if (self.meta_data) |*m| m.deinit(allocator);
    }

    pub fn write(self: *const ColumnChunk, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        if (self.file_path) |fp| try writer.writeFieldString(1, fp);
        try writer.writeFieldI64(2, self.file_offset);
        if (self.meta_data) |*md| {
            try writer.writeFieldBegin(.Struct, 3);
            try md.write(writer);
        }
        // Fields 4-7: page-index pointers. Emitted only when set — the
        // writer that lays the index blocks down in the output stream
        // fills these with the new absolute offsets.
        if (self.offset_index_offset) |v| try writer.writeFieldI64(4, v);
        if (self.offset_index_length) |v| try writer.writeFieldI32(5, v);
        if (self.column_index_offset) |v| try writer.writeFieldI64(6, v);
        if (self.column_index_length) |v| try writer.writeFieldI32(7, v);
        try writer.writeStructEnd();
    }
};

/// Parquet page-index structures (`OffsetIndex` / `ColumnIndex` /
/// `PageLocation`). These live in the file body between the row-group
/// data and the footer; `ColumnChunk` fields 4-7 point at them. Adding
/// read+write here lets the writer carry a source file's page index
/// forward (fast path) or synthesize one (encode path) instead of
/// dropping it — page-level pruning survives a compaction.
pub const BoundaryOrder = enum(i32) {
    UNORDERED = 0,
    ASCENDING = 1,
    DESCENDING = 2,
};

/// One page's location within a column chunk. `offset` is an absolute
/// file offset; it must be rebased when the chunk's bytes move.
pub const PageLocation = struct {
    offset: i64 = 0,
    compressed_page_size: i32 = 0,
    first_row_index: i64 = 0,

    pub fn read(reader: *thrift.Reader) !PageLocation {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;

        var p = PageLocation{};
        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;
            switch (field.id) {
                1 => p.offset = try reader.readZigZag(i64),
                2 => p.compressed_page_size = try reader.readZigZag(i32),
                3 => p.first_row_index = try reader.readZigZag(i64),
                else => try reader.skip(field.type),
            }
        }
        return p;
    }

    pub fn write(self: *const PageLocation, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        try writer.writeFieldI64(1, self.offset);
        try writer.writeFieldI32(2, self.compressed_page_size);
        try writer.writeFieldI64(3, self.first_row_index);
        try writer.writeStructEnd();
    }
};

pub const OffsetIndex = struct {
    page_locations: std.ArrayList(PageLocation) = .empty,

    pub fn read(allocator: std.mem.Allocator, reader: *thrift.Reader) !OffsetIndex {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;

        var oi = OffsetIndex{};
        errdefer oi.page_locations.deinit(allocator);

        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;
            switch (field.id) {
                1 => {
                    const header = try reader.readByte();
                    var size = @as(usize, header >> 4);
                    if (size == 0xF) size = try reader.readVarInt(usize);
                    try oi.page_locations.ensureTotalCapacityPrecise(
                        allocator,
                        safeListReserve(PageLocation, size, reader.remaining()),
                    );
                    var i: usize = 0;
                    while (i < size) : (i += 1) {
                        try oi.page_locations.append(allocator, try PageLocation.read(reader));
                    }
                },
                else => try reader.skip(field.type),
            }
        }
        return oi;
    }

    pub fn write(self: *const OffsetIndex, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        try writer.writeFieldListBegin(1, .Struct, self.page_locations.items.len);
        for (self.page_locations.items) |*pl| try pl.write(writer);
        try writer.writeStructEnd();
    }
};

pub const ColumnIndex = struct {
    /// One bool per page: whether the page holds only nulls.
    null_pages: std.ArrayList(bool) = .empty,
    /// Per-page min/max bytes (empty slice for a null page). Length
    /// matches `null_pages`.
    min_values: std.ArrayList([]const u8) = .empty,
    max_values: std.ArrayList([]const u8) = .empty,
    boundary_order: BoundaryOrder = .UNORDERED,
    /// Optional per-page null counts. Histograms (fields 6-7) skipped.
    null_counts: ?std.ArrayList(i64) = null,
    /// Optional per-page NaN counts of a FLOAT/DOUBLE column; missing means any page may hold NaN.
    nan_counts: ?std.ArrayList(i64) = null,

    pub fn read(allocator: std.mem.Allocator, reader: *thrift.Reader) !ColumnIndex {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;

        var ci = ColumnIndex{};
        errdefer {
            ci.null_pages.deinit(allocator);
            ci.min_values.deinit(allocator);
            ci.max_values.deinit(allocator);
            if (ci.null_counts) |*nc| nc.deinit(allocator);
            if (ci.nan_counts) |*nc| nc.deinit(allocator);
        }

        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;
            switch (field.id) {
                1 => {
                    const header = try reader.readByte();
                    var size = @as(usize, header >> 4);
                    if (size == 0xF) size = try reader.readVarInt(usize);
                    try ci.null_pages.ensureTotalCapacityPrecise(
                        allocator,
                        safeListReserve(bool, size, reader.remaining()),
                    );
                    var i: usize = 0;
                    // Compact protocol: a bool list element is a single
                    // byte (1 = true, 2 = false).
                    while (i < size) : (i += 1) {
                        try ci.null_pages.append(allocator, (try reader.readByte()) == 1);
                    }
                },
                2 => {
                    const header = try reader.readByte();
                    var size = @as(usize, header >> 4);
                    if (size == 0xF) size = try reader.readVarInt(usize);
                    try ci.min_values.ensureTotalCapacityPrecise(
                        allocator,
                        safeListReserve([]const u8, size, reader.remaining()),
                    );
                    var i: usize = 0;
                    while (i < size) : (i += 1) {
                        try ci.min_values.append(allocator, try reader.readString());
                    }
                },
                3 => {
                    const header = try reader.readByte();
                    var size = @as(usize, header >> 4);
                    if (size == 0xF) size = try reader.readVarInt(usize);
                    try ci.max_values.ensureTotalCapacityPrecise(
                        allocator,
                        safeListReserve([]const u8, size, reader.remaining()),
                    );
                    var i: usize = 0;
                    while (i < size) : (i += 1) {
                        try ci.max_values.append(allocator, try reader.readString());
                    }
                },
                4 => ci.boundary_order = (std.enums.fromInt(BoundaryOrder, try reader.readZigZag(i32)) orelse .UNORDERED),
                5 => {
                    if (ci.null_counts) |*old| old.deinit(allocator);
                    ci.null_counts = null;
                    ci.null_counts = try readI64List(allocator, reader);
                },
                8 => {
                    if (ci.nan_counts) |*old| old.deinit(allocator);
                    ci.nan_counts = null;
                    ci.nan_counts = try readI64List(allocator, reader);
                },
                else => try reader.skip(field.type),
            }
        }
        // NaN counts that are not one per page come from a broken writer: none of them is read as a count, so no zero
        // among them prunes a page and no copy writes them back.
        if (ci.nan_counts) |*nc| if (nc.items.len != ci.null_pages.items.len) {
            nc.deinit(allocator);
            ci.nan_counts = null;
        };
        return ci;
    }

    pub fn write(self: *const ColumnIndex, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        // Field 1: null_pages (list<bool>) — 1 = true, 2 = false.
        try writer.writeFieldListBegin(1, .True, self.null_pages.items.len);
        for (self.null_pages.items) |b| try writer.writeByte(if (b) 1 else 2);
        // Fields 2-3: min/max value bytes.
        try writer.writeFieldListBegin(2, .Binary, self.min_values.items.len);
        for (self.min_values.items) |v| try writer.writeString(v);
        try writer.writeFieldListBegin(3, .Binary, self.max_values.items.len);
        for (self.max_values.items) |v| try writer.writeString(v);
        try writer.writeFieldI32(4, @backingInt(self.boundary_order));
        if (self.null_counts) |nc| {
            try writer.writeFieldListBegin(5, .I64, nc.items.len);
            for (nc.items) |v| try writer.writeZigZag(v);
        }
        if (self.nan_counts) |nc| {
            try writer.writeFieldListBegin(8, .I64, nc.items.len);
            for (nc.items) |v| try writer.writeZigZag(v);
        }
        try writer.writeStructEnd();
    }
};

/// A `list<i64>` field's elements, the list header included.
fn readI64List(allocator: std.mem.Allocator, reader: *thrift.Reader) !std.ArrayList(i64) {
    const header = try reader.readByte();
    var size = @as(usize, header >> 4);
    if (size == 0xF) size = try reader.readVarInt(usize);
    var list: std.ArrayList(i64) = .empty;
    errdefer list.deinit(allocator);
    try list.ensureTotalCapacityPrecise(allocator, safeListReserve(i64, size, reader.remaining()));
    for (0..size) |_| try list.append(allocator, try reader.readZigZag(i64));
    return list;
}

pub const RowGroup = struct {
    columns: std.ArrayList(ColumnChunk),
    total_byte_size: i64,
    num_rows: i64,
    // sorting_columns skipped

    pub fn read(allocator: std.mem.Allocator, reader: *thrift.Reader) !RowGroup {
        return readNoting(allocator, reader, null);
    }

    /// `read`. Where each chunk's entry lies in `reader.data` is appended to `entries`.
    pub fn readNoting(
        allocator: std.mem.Allocator,
        reader: *thrift.Reader,
        entries: ?*std.ArrayList([]const u8),
    ) !RowGroup {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;

        var rg = RowGroup{
            .columns = .empty,
            .total_byte_size = 0,
            .num_rows = 0,
        };
        errdefer rg.columns.deinit(allocator);

        reader.readStructBegin();
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) break;

            switch (field.id) {
                1 => {
                    const header = try reader.readByte();
                    var size = @as(usize, header >> 4);
                    if (size == 0xF) size = try reader.readVarInt(usize);
                    try rg.columns.ensureTotalCapacityPrecise(
                        allocator,
                        safeListReserve(ColumnChunk, size, reader.remaining()),
                    );
                    var i: usize = 0;
                    while (i < size) : (i += 1) {
                        const col = try rg.columns.addOne(allocator);
                        const start = reader.pos;
                        ColumnChunk.readInto(allocator, reader, col) catch |err| {
                            rg.columns.items.len -= 1;
                            return err;
                        };
                        if (entries) |all| try all.append(allocator, reader.data[start..reader.pos]);
                    }
                },
                2 => rg.total_byte_size = try reader.readZigZag(i64),
                3 => rg.num_rows = try reader.readZigZag(i64),
                else => try reader.skip(field.type),
            }
        }
        return rg;
    }

    /// The chunk for leaf `col_idx`, or null when `col_idx` names a virtual joined column past this row group's chunks.
    pub inline fn columnChunk(self: *const RowGroup, col_idx: usize) ?*const ColumnChunk {
        return if (col_idx < self.columns.items.len) &self.columns.items[col_idx] else null;
    }

    /// The column metadata for leaf `col_idx`, or null when missing or virtual (a joined column).
    pub inline fn columnMeta(self: *const RowGroup, col_idx: usize) ?ColumnMetaData {
        return (self.columnChunk(col_idx) orelse return null).meta_data;
    }

    pub fn deinit(self: *RowGroup, allocator: std.mem.Allocator) void {
        for (self.columns.items) |*chunk| {
            chunk.deinit(allocator);
        }
        self.columns.deinit(allocator);
    }

    pub fn write(self: *const RowGroup, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        // Field 1: columns list
        try writer.writeFieldListBegin(1, .Struct, self.columns.items.len);
        for (self.columns.items) |*col| {
            try col.write(writer);
        }
        try writer.writeFieldI64(2, self.total_byte_size);
        try writer.writeFieldI64(3, self.num_rows);
        try writer.writeStructEnd();
    }
};

/// `ColumnOrder` union member id for TYPE_DEFINED_ORDER, the only order the full-match proof reads stats in.
pub const COLUMN_ORDER_TYPE_DEFINED: i16 = 1;
/// The `created_by` of every file whose column data zpq encodes, so readers apply no other writer's statistics
/// workarounds to it. A pure byte copy, or a recompression that keeps every page's values and every statistic as it
/// found them, keeps its source's string instead.
pub const ZPQ_CREATED_BY = "zpq version " ++ @import("build_options").version;

/// Drop a chunk's deprecated `min`/`max` unless they mirror its `min_value`/`max_value`, as zpq's writer always writes
/// them. For a chunk copied from another writer into a file `ZPQ_CREATED_BY` labels: readers trust or work around the
/// deprecated pair by `created_by` (some writers ordered it signed for byte arrays), and under zpq's name they would
/// trust it. `min_value`/`max_value` are ordered by the column order and kept.
pub fn dropForeignDeprecatedBounds(chunk: *ColumnChunk) void {
    const cm = &(chunk.meta_data orelse return);
    const st = &(cm.statistics orelse return);
    const mirrored = mirrors(st.min, st.min_value) and mirrors(st.max, st.max_value);
    if (mirrored) return;
    st.min = null;
    st.max = null;
}

/// Tracks declared `ColumnOrder` union members per output leaf across every row group written to a file.
pub const ColumnOrdersTracker = struct {
    pub const Entry = struct {
        kind: enum { none, undeclared, declared, mixed } = .none,
        member: i16 = 0,
        saw_undeclared: bool = false,
    };

    entries: []Entry = &.{},

    pub fn deinit(self: *ColumnOrdersTracker, allocator: std.mem.Allocator) void {
        if (self.entries.len > 0) allocator.free(self.entries);
        self.entries = &.{};
    }

    fn ensure(self: *ColumnOrdersTracker, allocator: std.mem.Allocator, n_leaves: usize) !void {
        if (self.entries.len == 0 and n_leaves > 0) {
            self.entries = try allocator.alloc(Entry, n_leaves);
            @memset(self.entries, .{});
        }
    }

    pub fn noteEncoded(self: *ColumnOrdersTracker, allocator: std.mem.Allocator, out_elems: []const SchemaElement, leaves: anytype) !void {
        _ = out_elems;
        try self.ensure(allocator, leaves.len);
        for (self.entries) |*e| {
            mergeEntry(e, .{ .kind = .declared, .member = COLUMN_ORDER_TYPE_DEFINED });
        }
    }

    pub fn noteUndeclared(self: *ColumnOrdersTracker, allocator: std.mem.Allocator, out_elems: []const SchemaElement, leaves: anytype) !void {
        _ = out_elems;
        try self.ensure(allocator, leaves.len);
        for (self.entries) |*e| {
            mergeEntry(e, .{ .kind = .undeclared, .saw_undeclared = true });
        }
    }

    pub fn noteDeclared(self: *ColumnOrdersTracker, allocator: std.mem.Allocator, out_elems: []const SchemaElement, leaves: anytype, orders: []const i16) !void {
        _ = out_elems;
        try self.ensure(allocator, leaves.len);
        for (self.entries, 0..) |*e, j| {
            const ord: i16 = if (j < orders.len) orders[j] else 0;
            // Thrift ColumnOrder is a union: member 0 is invalid (empty union), so strip bounds and emit TYPE_DEFINED.
            mergeEntry(e, if (ord == 0) .{ .kind = .mixed } else .{ .kind = .declared, .member = ord });
        }
    }

    fn mergeEntry(dst: *Entry, src: Entry) void {
        switch (dst.kind) {
            .none => dst.* = src,
            .mixed => {},
            .undeclared => switch (src.kind) {
                .none, .undeclared => {},
                .mixed => dst.kind = .mixed,
                .declared => {
                    if (src.member != COLUMN_ORDER_TYPE_DEFINED) {
                        dst.kind = .mixed;
                    } else {
                        dst.kind = .declared;
                        dst.member = src.member;
                        dst.saw_undeclared = true;
                    }
                },
            },
            .declared => switch (src.kind) {
                .none => {},
                .mixed => dst.kind = .mixed,
                .declared => {
                    if (dst.member != src.member) dst.kind = .mixed;
                },
                .undeclared => {
                    if (dst.member != COLUMN_ORDER_TYPE_DEFINED) {
                        dst.kind = .mixed;
                    } else {
                        dst.saw_undeclared = true;
                    }
                },
            },
        }
    }
};

/// Single gatekeeper before a Parquet file's page indexes and footer are written:
/// - On mixed or invalid (`0`) `ColumnOrder`s for a leaf across row groups, strips chunk bounds and `ColumnIndex`
///   across every row group and emits `COLUMN_ORDER_TYPE_DEFINED` (empty union `0` is invalid in Thrift).
/// - Under `ZPQ_CREATED_BY` (`zpq_writer == true`), drops unmirrored foreign deprecated `min`/`max`, and strips
///   bounds + `ColumnIndex` (emitting `COLUMN_ORDER_TYPE_DEFINED`) on leaves with no supported writer order.
/// - Clears `column_index_out` when `offset_index_out` is absent so no orphan `ColumnIndex` is written.
/// - Returns `null` only when every row group was a foreign copy without `column_orders`.
pub fn finalizeOutputClaims(
    allocator: std.mem.Allocator,
    out_elems: []const SchemaElement,
    leaves: anytype,
    rgs: []RowGroup,
    tracker: *const ColumnOrdersTracker,
    zpq_writer: bool,
) !?std.ArrayList(i16) {
    if (tracker.entries.len == 0) {
        return try FileMetaData.outputColumnOrdersForSchema(allocator, out_elems, null, &.{}, true);
    }
    var all_undeclared = !zpq_writer;
    for (tracker.entries) |e| {
        if (e.kind != .undeclared) all_undeclared = false;
    }
    var out: ?std.ArrayList(i16) = null;
    if (!all_undeclared) {
        var list: std.ArrayList(i16) = .empty;
        errdefer list.deinit(allocator);
        try list.ensureTotalCapacityPrecise(allocator, leaves.len);
        for (leaves, tracker.entries) |leaf, e| {
            const has_order = out_elems[leaf.element].boundOrder().hasOrder();
            const ord: i16 = if (e.kind == .mixed or (zpq_writer and !has_order) or e.kind != .declared or e.member == 0)
                COLUMN_ORDER_TYPE_DEFINED
            else
                e.member;
            list.appendAssumeCapacity(ord);
        }
        out = list;
    }
    for (rgs) |*rg| {
        for (leaves, tracker.entries, 0..) |leaf, e, j| {
            if (j >= rg.columns.items.len) continue;
            const chunk = &rg.columns.items[j];
            const has_order = out_elems[leaf.element].boundOrder().hasOrder();
            const drop_bounds = e.kind == .mixed or (zpq_writer and !has_order);
            if (zpq_writer) dropForeignDeprecatedBounds(chunk);
            if (drop_bounds) {
                if (chunk.meta_data) |*cm| {
                    if (cm.statistics) |*st| st.stripBounds();
                }
                chunk.column_index_out = &.{};
            }
            if (chunk.offset_index_out.len == 0) {
                chunk.column_index_out = &.{};
            }
        }
    }
    return out;
}

fn mirrors(deprecated: ?[]const u8, typed: ?[]const u8) bool {
    const d = deprecated orelse return true;
    const t = typed orelse return false;
    return std.mem.eql(u8, d, t);
}

/// `ColumnOrder` member id for IEEE_754_TOTAL_ORDER (FLOAT/DOUBLE/FLOAT16): bounds are the least and greatest non-NaN
/// values, NaN only for a chunk or page of nothing but NaN, and nan_count is mandatory.
pub const COLUMN_ORDER_IEEE_754_TOTAL: i16 = 2;
/// Chronological INT96 order: signed i32 Julian day, then signed i64 nanoseconds of day.
pub const COLUMN_ORDER_INT96_TIMESTAMP: i16 = 3;

/// A leaf as its own file declares it. What a file wrote, its pages, dictionaries, statistics and page indexes, is read
/// by this, and nothing else is accepted in its place: the element a query settled on (`SchemaElement`) may have
/// another type, width, scale or sign.
pub const StoredElement = struct { element: SchemaElement };

pub const FileMetaData = struct {
    version: i32,
    schema: std.ArrayList(SchemaElement),
    num_rows: i64,
    created_by: ?[]const u8,
    row_groups: std.ArrayList(RowGroup),
    /// Per leaf, the `ColumnOrder` union member the writer declared (0 = an empty union). Null when the footer has no
    /// column_orders. Written from `outputColumnOrders`.
    column_orders: ?std.ArrayList(i16) = null,
    /// Fields 8/9 (encryption_algorithm, footer_signing_key_metadata): a plaintext footer over encrypted columns.
    encrypted: bool = false,
    /// Each leaf's element and levels, and the first leaf of each path, from one schema walk at footer open
    /// (`indexLeaves`), so a chunk resolves its leaf by a hash probe: a walk over every leaf per column per row group
    /// made row output and re-encoded writes quadratic in the column count. Null on a footer built in memory; lookups
    /// then walk the schema. Indexed schemas must keep their shape.
    leaf_index: ?*const LeafIndex = null,
    /// The elements the file declares, when `schema` was settled with other files' (`parquet/column_types.zig`): a
    /// chunk is read by these and its values then widened to what `schema` says. Null when the two are the same.
    stored: ?[]const SchemaElement = null,
    /// `leaf_index` over `stored`, when the two schemas give a leaf other levels.
    stored_index: ?*const LeafIndex = null,
    /// `schema` as the footer spells it, so files written alike compare in one step (`sameSchemaBytes`). Empty once
    /// `schema` is edited.
    schema_bytes: []const u8 = &.{},
    /// The leaf of every path that is asked for, in `schema` and in `stored`: see `ofLeaf`.
    only: ?struct { settled: LeafIterator.Leaf, own: LeafIterator.Leaf } = null,

    /// This footer for somebody who asks for nothing but the leaf at `path`, and asks often: it is looked up here.
    pub fn ofLeaf(self: *const FileMetaData, path: []const []const u8) FileMetaData {
        var m = self.*;
        const settled = self.leafAtPath(path) orelse return m;
        const own = self.asStored().leafAtPath(path) orelse return m;
        m.only = .{ .settled = settled, .own = own };
        return m;
    }

    /// Whether the two footers spell their schemas alike. False says nothing: alike schemas can be spelled differently.
    pub fn sameSchemaBytes(self: *const FileMetaData, other: *const FileMetaData) bool {
        return self.schema_bytes.len != 0 and std.mem.eql(u8, self.schema_bytes, other.schema_bytes);
    }

    /// This file as it declares itself.
    pub fn asStored(self: *const FileMetaData) FileMetaData {
        var m = self.*;
        if (self.stored) |items| {
            m.schema = .fromOwnedSlice(@constCast(items));
            m.stored = null;
            if (self.stored_index) |ix| m.leaf_index = ix;
            m.stored_index = null;
            if (m.only) |*one| one.settled = one.own;
        }
        return m;
    }

    pub const Widened = struct {
        from: StoredElement,
        to: SchemaElement,
        /// What the file's definition levels are in the settled schema, when a field it requires is OPTIONAL there.
        lift: ?Lift = null,

        pub fn converts(w: *const Widened) bool {
            return w.from.element.converts(&w.to);
        }
    };

    pub const Lift = struct { max_def: u8, map: [max_schema_depth + 2]u8 };

    /// The file's own element of the leaf at `path` and the one it was settled at, when its values must convert from
    /// the one to the other (`SchemaElement.converts`) or its levels must.
    pub fn widened(self: *const FileMetaData, path: []const []const u8) ?Widened {
        if (self.stored == null) return null;
        const own = self.asStored();
        const to = self.leafAtPath(path) orelse return null;
        const from = own.leafAtPath(path) orelse return null;
        // Settling only ever makes a field OPTIONAL, so equal depths are equal levels.
        const lift = if (from.max_def == to.max_def) null else self.liftOf(from, to);
        if (lift == null and !from.element.converts(to.element)) return null;
        return .{ .from = .{ .element = from.element.* }, .to = to.element.*, .lift = lift };
    }

    fn liftOf(self: *const FileMetaData, from: LeafIterator.Leaf, to: LeafIterator.Leaf) Lift {
        var out: Lift = .{ .max_def = to.max_def, .map = @splat(0) };
        out.map[from.max_def] = to.max_def;
        if (from.max_def == 0) return out;
        var a: LeafIterator = .init(self.stored.?);
        var b: LeafIterator = .init(self.schema.items);
        while (a.next()) |x| {
            const y = b.next() orelse break;
            if (x.index != from.index) continue;
            // A value that ends above an OPTIONAL or REPEATED field of the file's holds every field before it.
            var above: [2]u8 = .{ 0, 0 };
            for (a.group_levels[0..a.depth], b.group_levels[0..a.depth]) |g, h| {
                if (g[0] > above[0]) out.map[above[0]] = above[1];
                above = .{ g[0], h[0] };
            }
            if (x.max_def > above[0]) out.map[above[0]] = above[1];
            std.debug.assert(y.max_def == to.max_def);
            break;
        }
        return out;
    }

    pub fn read(allocator: std.mem.Allocator, reader: *thrift.Reader) !FileMetaData {
        const saved_id = reader.last_field_id;
        reader.last_field_id = 0;
        defer reader.last_field_id = saved_id;

        var meta = FileMetaData{
            .version = 0,
            .schema = .empty,
            .num_rows = 0,
            .created_by = null,
            .row_groups = .empty,
        };
        errdefer meta.schema.deinit(allocator);
        errdefer meta.row_groups.deinit(allocator);
        errdefer if (meta.column_orders) |*co| co.deinit(allocator);

        reader.readStructBegin();
        while (try meta.readFields(allocator, reader)) {
            const size = try rowGroupCount(reader);
            try meta.row_groups.ensureTotalCapacityPrecise(
                allocator,
                safeListReserve(RowGroup, size, reader.remaining()),
            );
            var i: usize = 0;
            while (i < size) : (i += 1) {
                try meta.row_groups.append(allocator, try RowGroup.read(allocator, reader));
            }
        }
        // Modern files need no provenance walk. Older/unknown versions of known writers classify each chunk
        // through one leaf walk, before the lookup index exists (never a schema walk per chunk on wide files).
        const writers = @import("parquet/writer_statistics.zig");
        if (writers.policy(meta.created_by, .BYTE_ARRAY, null) != .trust) {
            var leaves = LeafIterator.init(meta.schema.items);
            while (leaves.next()) |leaf| {
                for (meta.row_groups.items) |*rg| {
                    if (leaf.index >= rg.columns.items.len) continue;
                    if (rg.columns.items[leaf.index].meta_data) |*cm|
                        cm.writer_stats = writers.policy(meta.created_by, cm.type, .{ .element = leaf.element.* });
                }
            }
        }
        return meta;
    }

    /// How many row groups follow, where `readFields` stopped.
    pub fn rowGroupCount(reader: *thrift.Reader) !usize {
        const header = try reader.readByte();
        const size = @as(usize, header >> 4);
        return if (size == 0xF) try reader.readVarInt(usize) else size;
    }

    /// Read fields up to a list of row groups, and return true there: the caller reads that and comes back for the
    /// fields after it. False at the footer's end.
    pub fn readFields(meta: *FileMetaData, allocator: std.mem.Allocator, reader: *thrift.Reader) !bool {
        while (true) {
            const field = try reader.readFieldBegin();
            if (field.type == .Stop) return false;

            switch (field.id) {
                1 => meta.version = try reader.readZigZag(i32),
                2 => {
                    const start = reader.pos;
                    const header = try reader.readByte();
                    var size = @as(usize, header >> 4);
                    if (size == 0xF) size = try reader.readVarInt(usize);
                    try meta.schema.ensureTotalCapacityPrecise(
                        allocator,
                        safeListReserve(SchemaElement, size, reader.remaining()),
                    );
                    var i: usize = 0;
                    while (i < size) : (i += 1) {
                        try meta.schema.append(allocator, try SchemaElement.read(reader));
                    }
                    // A footer that repeats the field appends to the list: these bytes are then not all of it.
                    meta.schema_bytes = if (meta.schema.items.len == size) reader.data[start..reader.pos] else &.{};
                },
                3 => meta.num_rows = try reader.readZigZag(i64),
                4 => return true,
                6 => meta.created_by = try reader.readString(),
                // A repeated field replaces the earlier one only once it has been read whole: freeing the old list
                // first left it to the errdefer above to free again when the new one failed.
                7 => if (field.type == .List) {
                    const orders = try readColumnOrders(allocator, reader);
                    if (meta.column_orders) |*co| co.deinit(allocator);
                    meta.column_orders = orders;
                } else try reader.skip(field.type),
                8, 9 => {
                    meta.encrypted = true;
                    try reader.skip(field.type);
                },
                else => try reader.skip(field.type),
            }
        }
    }

    fn readColumnOrders(allocator: std.mem.Allocator, reader: *thrift.Reader) !std.ArrayList(i16) {
        const header = try reader.readByte();
        var size = @as(usize, header >> 4);
        if (size == 0xF) size = try reader.readVarInt(usize);
        if (header & 0x0f != @backingInt(thrift.Type.Struct)) return error.InvalidThriftType;
        var orders: std.ArrayList(i16) = .empty;
        errdefer orders.deinit(allocator);
        try orders.ensureTotalCapacityPrecise(allocator, safeListReserve(i16, size, reader.remaining()));
        var i: usize = 0;
        while (i < size) : (i += 1) {
            const saved_id = reader.last_field_id;
            defer reader.last_field_id = saved_id;
            reader.readStructBegin();
            var member: i16 = 0;
            while (true) {
                const f = try reader.readFieldBegin();
                if (f.type == .Stop) break;
                if (member == 0) member = f.id;
                try reader.skip(f.type);
            }
            try orders.append(allocator, member);
        }
        return orders;
    }

    pub fn deinit(self: *FileMetaData, allocator: std.mem.Allocator) void {
        if (self.leaf_index) |ix| ix.destroy(allocator);
        if (self.column_orders) |*co| co.deinit(allocator);
        self.schema.deinit(allocator);
        for (self.row_groups.items) |*rg| {
            rg.deinit(allocator);
        }
        self.row_groups.deinit(allocator);
        // Note: created_by is a slice into the footer buffer.
    }

    pub fn write(self: *const FileMetaData, writer: *thrift.Writer) !void {
        writer.writeStructBegin();
        try writer.writeFieldI32(1, self.version);
        // Field 2: schema list
        try writer.writeFieldListBegin(2, .Struct, self.schema.items.len);
        for (self.schema.items) |*elem| {
            try elem.write(writer);
        }
        try writer.writeFieldI64(3, self.num_rows);
        // Field 4: row_groups list
        try writer.writeFieldListBegin(4, .Struct, self.row_groups.items.len);
        for (self.row_groups.items) |*rg| {
            try rg.write(writer);
        }
        if (self.created_by) |cb| try writer.writeFieldString(6, cb);
        // Field 7: column_orders, one ColumnOrder union per leaf. Each member zpq knows is an empty struct, so a member
        // id round-trips as itself; 0 writes an empty union, which declares no order.
        if (self.column_orders) |co| {
            try writer.writeFieldListBegin(7, .Struct, co.items.len);
            for (co.items) |member| {
                writer.writeStructBegin();
                if (member != 0) {
                    try writer.writeFieldBegin(.Struct, member);
                    writer.writeStructBegin();
                    try writer.writeStructEnd();
                }
                try writer.writeStructEnd();
            }
        }
        try writer.writeStructEnd();
    }

    /// Column orders for an output whose leaf `j` holds source leaf `kept[j]` (or `j` without projection), given the
    /// footers of the sources whose row groups were byte-copied into it. zpq's encoder writes every bound in
    /// TYPE_DEFINED_ORDER, so with nothing copied each leaf declares that. A copied chunk keeps its source's bounds and
    /// can only be declared what its source declared, so the copied sources must agree leaf by leaf, on an order the
    /// spec can express (an empty union is invalid). A source that declared no orders leaves the output undeclared,
    /// which only holds if every other source's kept leaves are type-defined too. Anything else is
    /// `error.ColumnOrderMismatch`: no single footer is truthful for every row group, so the caller must re-encode.
    pub fn outputColumnOrders(
        allocator: std.mem.Allocator,
        n_leaves: usize,
        kept: ?[]const usize,
        copied_from: []const *const FileMetaData,
    ) !?std.ArrayList(i16) {
        var undeclared = false;
        for (copied_from) |m| undeclared = undeclared or m.column_orders == null;
        var out: std.ArrayList(i16) = .empty;
        errdefer out.deinit(allocator);
        try out.ensureTotalCapacityPrecise(allocator, n_leaves);
        for (0..n_leaves) |j| {
            const src = if (kept) |k| k[j] else j;
            var member: ?i16 = null;
            for (copied_from) |m| {
                const co = (m.column_orders orelse continue).items;
                const declared: i16 = if (src < co.len) co[src] else 0;
                if (declared == 0 or (member != null and member.? != declared)) return error.ColumnOrderMismatch;
                member = declared;
            }
            const order = member orelse COLUMN_ORDER_TYPE_DEFINED;
            if (undeclared and order != COLUMN_ORDER_TYPE_DEFINED) return error.ColumnOrderMismatch;
            out.appendAssumeCapacity(order);
        }
        if (undeclared) {
            out.deinit(allocator);
            return null;
        }
        return out;
    }

    /// Column orders for `schema_items` given `copied_from` and whether any row group was encoded by zpq.
    /// Never emits empty union `0`; callers omit bounds separately via `boundOrder().hasOrder()`.
    pub fn outputColumnOrdersForSchema(
        allocator: std.mem.Allocator,
        schema_items: []const SchemaElement,
        kept: ?[]const usize,
        copied_from: []const *const FileMetaData,
        has_encoded: bool,
    ) !?std.ArrayList(i16) {
        return outputColumnOrdersForSchemaWith(allocator, schema_items, kept, copied_from, has_encoded, has_encoded);
    }

    /// Same as `outputColumnOrdersForSchema`, letting a mixed copy+coalesce writer (`has_encoded = false`,
    /// `strip_unordered = true`) emit `TYPE_DEFINED_ORDER` for unordered leaves whose bounds were stripped.
    pub fn outputColumnOrdersForSchemaWith(
        allocator: std.mem.Allocator,
        schema_items: []const SchemaElement,
        kept: ?[]const usize,
        copied_from: []const *const FileMetaData,
        has_encoded: bool,
        strip_unordered: bool,
    ) !?std.ArrayList(i16) {
        var out: std.ArrayList(i16) = .empty;
        errdefer out.deinit(allocator);
        if (copied_from.len == 0) {
            var it = LeafIterator.init(schema_items);
            while (it.next()) |_| try out.append(allocator, COLUMN_ORDER_TYPE_DEFINED);
            return out;
        }
        var undeclared = false;
        for (copied_from) |m| undeclared = undeclared or m.column_orders == null;
        var it = LeafIterator.init(schema_items);
        var j: usize = 0;
        while (it.next()) |leaf| : (j += 1) {
            const src = if (kept) |k| k[j] else j;
            if (strip_unordered and !leaf.element.boundOrder().hasOrder()) {
                try out.append(allocator, COLUMN_ORDER_TYPE_DEFINED);
                continue;
            }
            var member: ?i16 = null;
            for (copied_from) |m| {
                const co = (m.column_orders orelse continue).items;
                const declared: i16 = if (src < co.len) co[src] else 0;
                if (declared == 0 or (member != null and member.? != declared)) return error.ColumnOrderMismatch;
                member = declared;
            }
            const order = member orelse COLUMN_ORDER_TYPE_DEFINED;
            if ((has_encoded or undeclared) and order != COLUMN_ORDER_TYPE_DEFINED) return error.ColumnOrderMismatch;
            try out.append(allocator, order);
        }
        if (undeclared) {
            out.deinit(allocator);
            return null;
        }
        return out;
    }

    /// The declared `ColumnOrder` union member for the file's own leaf at `path`, or `null` when the file omits
    /// `column_orders` altogether (read as `TYPE_DEFINED_ORDER`). Returns `0` when the list is too short.
    pub fn columnOrderOf(self: *const FileMetaData, path: []const []const u8) ?i16 {
        const co = (self.column_orders orelse return null).items;
        const own = self.asStored();
        const leaf = own.leafAtPath(path) orelse return 0;
        return if (leaf.index < co.len) co[leaf.index] else 0;
    }

    /// Whether this file's bounds for the given leaves are in TYPE_DEFINED_ORDER, or undeclared (read as such), so its
    /// row groups can be byte-copied into an output whose re-encoded row groups declare that order.
    pub fn keptLeavesTypeDefined(self: *const FileMetaData, kept: []const bool) bool {
        const co = (self.column_orders orelse return true).items;
        for (kept, 0..) |k, i| {
            if (k and (i >= co.len or co[i] != COLUMN_ORDER_TYPE_DEFINED)) return false;
        }
        return true;
    }

    /// The file's own levels of the first leaf whose path is exactly `path`, or {0, 0} when no leaf has it.
    pub fn storedLevels(self: *const FileMetaData, path: []const []const u8) Levels {
        // Pages hold the file's own levels, whatever the schema was settled at.
        if (self.stored != null) if (self.asStored().leafAtPath(path)) |leaf|
            return .{ .max_def = leaf.max_def, .max_rep = leaf.max_rep };
        const alike = self.settledLevels(path);
        return .{ .max_def = alike.max_def, .max_rep = alike.max_rep };
    }

    /// The levels of `path` in `schema`, which a query's output declares.
    pub fn settledLevels(self: *const FileMetaData, path: []const []const u8) SettledLevels {
        const leaf = self.leafAtPath(path) orelse return .{ .max_def = 0, .max_rep = 0 };
        return .{ .max_def = leaf.max_def, .max_rep = leaf.max_rep };
    }

    /// The file's own element of the first leaf whose path is exactly `path`.
    pub fn storedSchema(self: *const FileMetaData, path: []const []const u8) ?StoredElement {
        const own = if (self.stored == null) self.settledSchema(path) else self.asStored().settledSchema(path);
        return .{ .element = own orelse return null };
    }

    /// What the query reads that leaf as: the type all its files settled on, or the file's own when they agree.
    pub fn settledSchema(self: *const FileMetaData, path: []const []const u8) ?SchemaElement {
        const leaf = self.leafAtPath(path) orelse return null;
        return leaf.element.*;
    }

    /// Build `leaf_index` over the current schema.
    pub fn indexLeaves(self: *FileMetaData, allocator: std.mem.Allocator) std.mem.Allocator.Error!void {
        const ix = try allocator.create(LeafIndex);
        ix.* = .{ .schema_len = self.schema.items.len };
        errdefer ix.destroy(allocator);
        var it: LeafIterator = .init(self.schema.items);
        while (it.next()) |leaf| {
            const path = try allocator.dupe([]const u8, leaf.path);
            ix.leaves.append(allocator, .{
                .element = @intCast(it.pos - 1),
                .top = @intCast(leaf.top),
                .max_def = leaf.max_def,
                .max_rep = leaf.max_rep,
                .path = path,
            }) catch |err| {
                allocator.free(path);
                return err;
            };
            const gop = try ix.first_by_path.getOrPut(allocator, path);
            if (!gop.found_existing) gop.value_ptr.* = @intCast(leaf.index);
        }
        self.leaf_index = ix;
    }

    /// Leaf `index` of the schema walk (the column chunk at that position in every row group), or null past the last.
    /// Without an index the schema is walked in `scratch`, whose names the leaf's path then borrows: it stays valid
    /// while `scratch` and the schema do.
    pub fn leafAt(self: *const FileMetaData, index: usize, scratch: *LeafIterator) ?LeafIterator.Leaf {
        if (self.leaf_index) |ix| if (ix.schema_len == self.schema.items.len) {
            if (index >= ix.leaves.items.len) return null;
            return ix.leaf(self, @intCast(index));
        };
        scratch.* = .init(self.schema.items);
        while (scratch.next()) |leaf| if (leaf.index == index) return leaf;
        return null;
    }

    /// The first leaf whose path is `path`. Callers read its element and levels only: without an index its path
    /// borrows a walk that ends here.
    fn leafAtPath(self: *const FileMetaData, path: []const []const u8) ?LeafIterator.Leaf {
        if (self.only) |one| return one.settled;
        if (self.leaf_index) |ix| if (ix.schema_len == self.schema.items.len) {
            return ix.leaf(self, ix.first_by_path.get(path) orelse return null);
        };
        var it: LeafIterator = .init(self.schema.items);
        while (it.next()) |leaf| {
            if (pathEql(leaf.path, path)) return leaf;
        }
        return null;
    }
};

/// `FileMetaData.leaf_index`: leaf `i` of the schema walk is `leaves[i]`; `first_by_path` maps a path to the first
/// leaf with it, as the walk would find it.
pub const LeafIndex = struct {
    schema_len: usize,
    leaves: std.ArrayList(Entry) = .empty,
    first_by_path: PathMap = .empty,

    const PathMap = std.HashMapUnmanaged([]const []const u8, u32, PathContext, std.hash_map.default_max_load_percentage);

    pub const Entry = struct {
        /// Schema index of the leaf's element.
        element: u32,
        top: u32,
        max_def: u8,
        max_rep: u8,
        /// Owned copy of the path; its names borrow the schema.
        path: []const []const u8,
    };

    const PathContext = struct {
        pub fn hash(_: PathContext, path: []const []const u8) u64 {
            var h: std.hash.Wyhash = .init(0);
            // Lengths first, so `a.b` and the field `b` of a group `a` hash apart.
            for (path) |name| {
                h.update(std.mem.asBytes(&name.len));
                h.update(name);
            }
            return h.final();
        }
        pub fn eql(_: PathContext, a: []const []const u8, b: []const []const u8) bool {
            return pathEql(a, b);
        }
    };

    fn leaf(self: *const LeafIndex, file: *const FileMetaData, i: u32) LeafIterator.Leaf {
        const e = self.leaves.items[i];
        return .{
            .index = i,
            .element = &file.schema.items[e.element],
            .path = e.path,
            .top = e.top,
            .max_def = e.max_def,
            .max_rep = e.max_rep,
        };
    }

    pub fn destroy(self: *const LeafIndex, allocator: std.mem.Allocator) void {
        var ix = self.*;
        for (ix.leaves.items) |e| allocator.free(e.path);
        ix.leaves.deinit(allocator);
        ix.first_by_path.deinit(allocator);
        allocator.destroy(self);
    }
};

/// Deepest group nesting a schema walk accepts. `LeafIterator` keeps the open groups in fixed arrays and counts levels
/// in a u8, so footer open rejects anything deeper (`metadata.checkFooterFields`). Real schemas stay far below.
pub const max_schema_depth = limits.default.schema_depth;

/// The primitive leaves of a flat schema list in column-chunk order, so leaf `index` is every row group's
/// `columns[index]`. The one schema walk behind leaf counting, path lookup, name resolution and labelling: each
/// applies its own policy to what this yields, and all of them agree on which element is leaf N and on its path.
///
/// A group is an element with children. The walk covers the root's children only, and stops at a group nested deeper
/// than `max_schema_depth`; footer open rejects a schema either rule would cut short.
pub const LeafIterator = struct {
    items: []const SchemaElement,
    pos: usize = 1,
    index: usize = 0,
    /// Open groups below the root.
    depth: usize = 0,
    /// Children still to visit: the root's at 0, open group `d`'s at `d + 1`.
    left: [max_schema_depth + 1]usize = undefined,
    /// Definition / repetition levels down to open group `d`, itself included.
    group_levels: [max_schema_depth][2]u8 = undefined,
    /// Schema index of the top-level field the open groups sit in.
    top: usize = 0,
    /// Names of the open groups, then of the leaf just yielded: what `Leaf.path` borrows.
    names: [max_schema_depth + 1][]const u8 = undefined,

    pub const Leaf = struct {
        /// Leaf ordinal: the column chunk's position in each row group.
        index: usize,
        element: *const SchemaElement,
        /// Names from the top-level field down to the leaf, root excluded. Borrows the iterator, so is valid until
        /// its next `next`.
        path: []const []const u8,
        /// Schema index of the top-level field the leaf sits in; its own for a top-level leaf.
        top: usize,
        max_def: u8,
        max_rep: u8,
    };

    pub fn init(items: []const SchemaElement) LeafIterator {
        var it: LeafIterator = .{ .items = items };
        it.left[0] = if (items.len == 0) 0 else childCount(items[0]);
        return it;
    }

    pub fn next(self: *LeafIterator) ?Leaf {
        while (self.pos < self.items.len) {
            while (self.left[self.depth] == 0) {
                if (self.depth == 0) return null;
                self.depth -= 1;
            }
            self.left[self.depth] -= 1;
            const schema_index = self.pos;
            const elem = &self.items[schema_index];
            self.pos += 1;
            if (self.depth == 0) self.top = schema_index;

            // Per Parquet, every non-REQUIRED element adds a definition level and every REPEATED one a repetition
            // level. A missing repetition type reads as REQUIRED.
            const rt = elem.repetition_type orelse .REQUIRED;
            const parent: [2]u8 = if (self.depth == 0) .{ 0, 0 } else self.group_levels[self.depth - 1];
            const def = parent[0] + @intFromBool(rt != .REQUIRED);
            const rep = parent[1] + @intFromBool(rt == .REPEATED);
            self.names[self.depth] = elem.name;

            const n = childCount(elem.*);
            if (n > 0) {
                if (self.depth == max_schema_depth) {
                    self.pos = self.items.len;
                    return null;
                }
                self.group_levels[self.depth] = .{ def, rep };
                self.depth += 1;
                self.left[self.depth] = n;
                continue;
            }
            defer self.index += 1;
            return .{
                .index = self.index,
                .element = elem,
                .path = self.names[0 .. self.depth + 1],
                .top = self.top,
                .max_def = def,
                .max_rep = rep,
            };
        }
        return null;
    }

    fn childCount(elem: SchemaElement) usize {
        return @intCast(@max(elem.num_children orelse 0, 0));
    }
};

/// Whether two schema paths name the same field, segment by segment. Never compare paths by a dot-joined form: a
/// top-level column named `a.b` and the field `b` of a group `a` join to the same string.
pub fn pathEql(a: []const []const u8, b: []const []const u8) bool {
    if (a.len != b.len) return false;
    for (a, b) |x, y| if (!std.mem.eql(u8, x, y)) return false;
    return true;
}

/// A leaf's greatest levels in its own file, which its pages are decoded by.
pub const Levels = struct {
    max_def: i32,
    max_rep: i32,
};

/// Those of the schema a query settled on, which a chunk's levels are converted to once decoded (`Lift`): a type apart,
/// so that no page is read by them.
pub const SettledLevels = struct {
    max_def: i32,
    max_rep: i32,
};

test "a footer that repeats column_orders, the second cut short, fails without freeing the first twice" {
    // Field 7 (column_orders): an empty list of structs; field 7 again (long form: type List, zigzag id 7): a list of
    // one struct, and then the input ends.
    const bytes = [_]u8{ 0x79, 0x0C, 0x09, 0x0E, 0x1C };
    var reader = thrift.Reader.init(&bytes);
    try std.testing.expect(std.meta.isError(FileMetaData.read(std.testing.allocator, &reader)));
}

test "logical-type fields a footer leaves out or overflows are rejected, not left undefined" {
    const a = std.testing.allocator;
    { // TIME with no unit: the union tag would stay undefined until a footer write switched on it.
        var w = thrift.Writer.init(a);
        defer w.deinit();
        w.writeStructBegin();
        try w.writeFieldBegin(.Struct, 7); // LogicalType.TIME
        w.writeStructBegin();
        try w.writeFieldBool(1, true); // isAdjustedToUTC, but no unit (field 2)
        try w.writeStructEnd();
        try w.writeStructEnd();
        var r = thrift.Reader.init(w.bytes());
        try std.testing.expectError(error.MissingTimeUnit, LogicalType.read(&r));
    }
    { // INTEGER bitWidth sent as an i16 that doesn't fit the i8 field.
        var w = thrift.Writer.init(a);
        defer w.deinit();
        w.writeStructBegin();
        try w.writeFieldBegin(.Struct, 10); // LogicalType.INTEGER
        w.writeStructBegin();
        try w.writeFieldBegin(.I16, 1);
        try w.writeZigZag(@as(i16, 300));
        try w.writeStructEnd();
        try w.writeStructEnd();
        var r = thrift.Reader.init(w.bytes());
        try std.testing.expectError(error.InvalidBitWidth, LogicalType.read(&r));
    }
}

test "safeListReserve caps initial allocation bytes" {
    try std.testing.expectEqual(@as(usize, 100), safeListReserve(u8, 100, 1000));
    try std.testing.expectEqual(@as(usize, 8), safeListReserve(u64, 100, 64));
    try std.testing.expectEqual(@as(usize, 0), safeListReserve(RowGroup, 100, @sizeOf(RowGroup) - 1));
}

test "isUnsignedIntTo32 — converted + logical, signed/unsigned, width boundary" {
    const base = SchemaElement{
        .type = .INT32,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "c",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    var e = base;

    // Converted types
    e.converted_type = .UINT_8;
    try std.testing.expect(isUnsignedIntTo32(e));
    e.converted_type = .UINT_32;
    try std.testing.expect(isUnsignedIntTo32(e));
    e.converted_type = .UINT_64; // u64 excluded — needs wider accumulator
    try std.testing.expect(!isUnsignedIntTo32(e));
    e.converted_type = .INT_32; // signed
    try std.testing.expect(!isUnsignedIntTo32(e));
    e.converted_type = null;

    // Logical INTEGER type
    e.logical_type = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } };
    try std.testing.expect(isUnsignedIntTo32(e));
    e.logical_type = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = false } }; // u64 excluded
    try std.testing.expect(!isUnsignedIntTo32(e));
    e.logical_type = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = true } }; // signed
    try std.testing.expect(!isUnsignedIntTo32(e));

    // No annotation → signed by default
    try std.testing.expect(!isUnsignedIntTo32(base));
}

test "schema element roundtrip" {
    const allocator = std.testing.allocator;

    const elem = SchemaElement{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "test_column",
        .num_children = null,
        .scale = 2,
        .precision = 10,
        .field_id = 42,
    };

    var writer = thrift.Writer.init(allocator);
    defer writer.deinit();
    try elem.write(&writer);

    var reader = thrift.Reader.init(writer.bytes());
    const decoded = try SchemaElement.read(&reader);

    try std.testing.expectEqual(elem.type, decoded.type);
    try std.testing.expectEqual(elem.repetition_type, decoded.repetition_type);
    try std.testing.expectEqualStrings(elem.name, decoded.name);
    try std.testing.expectEqual(elem.scale, decoded.scale);
    try std.testing.expectEqual(elem.precision, decoded.precision);
    try std.testing.expectEqual(elem.field_id, decoded.field_id);
}

test "page header roundtrip" {
    const allocator = std.testing.allocator;

    const header = PageHeader{
        .type = .DATA_PAGE,
        .uncompressed_page_size = 4096,
        .compressed_page_size = 2048,
        .crc = 0x12345678,
        .data_page_header = DataPageHeader{
            .num_values = 1000,
            .encoding = .RLE_DICTIONARY,
            .definition_level_encoding = .RLE,
            .repetition_level_encoding = .RLE,
        },
        .dictionary_page_header = null,
        .data_page_header_v2 = null,
    };

    var writer = thrift.Writer.init(allocator);
    defer writer.deinit();
    try header.write(&writer);

    var reader = thrift.Reader.init(writer.bytes());
    const decoded = try PageHeader.read(&reader);

    try std.testing.expectEqual(header.type, decoded.type);
    try std.testing.expectEqual(header.uncompressed_page_size, decoded.uncompressed_page_size);
    try std.testing.expectEqual(header.compressed_page_size, decoded.compressed_page_size);
    try std.testing.expectEqual(header.crc, decoded.crc);
    try std.testing.expect(decoded.data_page_header != null);
    try std.testing.expectEqual(header.data_page_header.?.num_values, decoded.data_page_header.?.num_values);
    try std.testing.expectEqual(header.data_page_header.?.encoding, decoded.data_page_header.?.encoding);
}

test "OffsetIndex roundtrip" {
    const allocator = std.testing.allocator;

    var oi = OffsetIndex{};
    defer oi.page_locations.deinit(allocator);
    try oi.page_locations.append(allocator, .{ .offset = 4, .compressed_page_size = 120, .first_row_index = 0 });
    try oi.page_locations.append(allocator, .{ .offset = 124, .compressed_page_size = 96, .first_row_index = 1000 });

    var writer = thrift.Writer.init(allocator);
    defer writer.deinit();
    try oi.write(&writer);

    var reader = thrift.Reader.init(writer.bytes());
    var decoded = try OffsetIndex.read(allocator, &reader);
    defer decoded.page_locations.deinit(allocator);

    try std.testing.expectEqual(@as(usize, 2), decoded.page_locations.items.len);
    try std.testing.expectEqual(@as(i64, 124), decoded.page_locations.items[1].offset);
    try std.testing.expectEqual(@as(i32, 96), decoded.page_locations.items[1].compressed_page_size);
    try std.testing.expectEqual(@as(i64, 1000), decoded.page_locations.items[1].first_row_index);
}

test "ColumnIndex roundtrip" {
    const allocator = std.testing.allocator;

    var ci = ColumnIndex{ .boundary_order = .ASCENDING };
    defer {
        ci.null_pages.deinit(allocator);
        ci.min_values.deinit(allocator);
        ci.max_values.deinit(allocator);
        if (ci.null_counts) |*nc| nc.deinit(allocator);
        if (ci.nan_counts) |*nc| nc.deinit(allocator);
    }
    try ci.null_pages.appendSlice(allocator, &[_]bool{ false, true });
    try ci.min_values.appendSlice(allocator, &[_][]const u8{ "\x01\x00\x00\x00", "" });
    try ci.max_values.appendSlice(allocator, &[_][]const u8{ "\xff\x00\x00\x00", "" });
    var nc: std.ArrayList(i64) = .empty;
    try nc.appendSlice(allocator, &[_]i64{ 0, 1000 });
    ci.null_counts = nc;
    var nans: std.ArrayList(i64) = .empty;
    try nans.appendSlice(allocator, &[_]i64{ 3, 0 });
    ci.nan_counts = nans;

    var writer = thrift.Writer.init(allocator);
    defer writer.deinit();
    try ci.write(&writer);

    var reader = thrift.Reader.init(writer.bytes());
    var decoded = try ColumnIndex.read(allocator, &reader);
    defer {
        decoded.null_pages.deinit(allocator);
        decoded.min_values.deinit(allocator);
        decoded.max_values.deinit(allocator);
        if (decoded.null_counts) |*d| d.deinit(allocator);
        if (decoded.nan_counts) |*d| d.deinit(allocator);
    }

    try std.testing.expectEqual(@as(usize, 2), decoded.null_pages.items.len);
    try std.testing.expectEqual(false, decoded.null_pages.items[0]);
    try std.testing.expectEqual(true, decoded.null_pages.items[1]);
    try std.testing.expectEqual(BoundaryOrder.ASCENDING, decoded.boundary_order);
    try std.testing.expectEqualSlices(u8, "\x01\x00\x00\x00", decoded.min_values.items[0]);
    try std.testing.expect(decoded.null_counts != null);
    try std.testing.expectEqual(@as(i64, 1000), decoded.null_counts.?.items[1]);
    try std.testing.expectEqualSlices(i64, &.{ 3, 0 }, decoded.nan_counts.?.items);

    // A list longer or shorter than the pages is no list of counts.
    for ([_][]const i64{ &.{ 0, 0, 0 }, &.{0} }) |bad| {
        ci.nan_counts.?.clearRetainingCapacity();
        try ci.nan_counts.?.appendSlice(allocator, bad);
        var w2 = thrift.Writer.init(allocator);
        defer w2.deinit();
        try ci.write(&w2);
        var r2 = thrift.Reader.init(w2.bytes());
        var back = try ColumnIndex.read(allocator, &r2);
        defer {
            back.null_pages.deinit(allocator);
            back.min_values.deinit(allocator);
            back.max_values.deinit(allocator);
            if (back.null_counts) |*d| d.deinit(allocator);
            if (back.nan_counts) |*d| d.deinit(allocator);
        }
        try std.testing.expect(back.nan_counts == null);
        try std.testing.expectEqual(@as(usize, 2), back.null_counts.?.items.len);
    }
}

test "Statistics write their nan_count, and read it back" {
    const allocator = std.testing.allocator;
    for ([_]?i64{ null, 0, 7 }) |nan_count| {
        const st: Statistics = .{ .null_count = 1, .min_value = "\x00\x00\x00\x00", .max_value = "\x00\x00\x80\x3f", .nan_count = nan_count };
        var writer = thrift.Writer.init(allocator);
        defer writer.deinit();
        try st.write(&writer);
        var reader = thrift.Reader.init(writer.bytes());
        const back = try Statistics.read(&reader);
        try std.testing.expectEqual(nan_count, back.nan_count);
        try std.testing.expectEqual(@as(?i64, 1), back.null_count);
    }
}

test "how many bytes a chunk's values have is read from its size statistics, and what makes no sense there isn't an error" {
    const gpa = std.testing.allocator;
    const Case = struct { bytes: ?i64, narrow: bool = false, wants: ?u64 };
    for ([_]Case{
        .{ .bytes = 12345, .wants = 12345 },
        .{ .bytes = 0, .wants = 0 },
        .{ .bytes = -1, .wants = null },
        .{ .bytes = 7, .narrow = true, .wants = null },
        .{ .bytes = null, .wants = null },
    }) |case| {
        var w = thrift.Writer.init(gpa);
        defer w.deinit();
        w.writeStructBegin();
        try w.writeFieldI64(5, 99);
        try w.writeFieldBegin(.Struct, 16);
        w.writeStructBegin();
        if (case.bytes) |n| if (case.narrow) try w.writeFieldI32(1, @intCast(n)) else try w.writeFieldI64(1, n);
        // How many values have which level, which nobody needs.
        try w.writeFieldListBegin(3, .I64, 2);
        for ([_]i64{ 90, 9 }) |n| try w.writeZigZag(n);
        try w.writeStructEnd();
        // What comes after it is read as before.
        try w.writeFieldI64(20, 1);
        try w.writeStructEnd();
        var r = thrift.Reader.init(w.bytes());
        var meta = try ColumnMetaData.read(gpa, &r);
        defer meta.deinit(gpa);
        try std.testing.expectEqual(case.wants, meta.byte_array_bytes);
        try std.testing.expectEqual(99, meta.num_values);
        try std.testing.expectEqual(0, r.remaining());
    }
}

test "ColumnChunk write emits page-index pointers" {
    const allocator = std.testing.allocator;

    const chunk = ColumnChunk{
        .file_path = null,
        .file_offset = 4,
        .meta_data = null,
        .offset_index_offset = 5000,
        .offset_index_length = 40,
        .column_index_offset = 5040,
        .column_index_length = 64,
    };

    var writer = thrift.Writer.init(allocator);
    defer writer.deinit();
    try chunk.write(&writer);

    var reader = thrift.Reader.init(writer.bytes());
    var decoded = try ColumnChunk.read(allocator, &reader);
    defer decoded.deinit(allocator);

    try std.testing.expectEqual(@as(?i64, 5000), decoded.offset_index_offset);
    try std.testing.expectEqual(@as(?i32, 40), decoded.offset_index_length);
    try std.testing.expectEqual(@as(?i64, 5040), decoded.column_index_offset);
    try std.testing.expectEqual(@as(?i32, 64), decoded.column_index_length);
}

test "FileMetaData writes column_orders and reads them back" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var orders: std.ArrayList(i16) = .empty;
    try orders.appendSlice(a, &.{ COLUMN_ORDER_TYPE_DEFINED, 3, 0 });
    const meta: FileMetaData = .{
        .version = 1,
        .schema = .empty,
        .num_rows = 0,
        .created_by = null,
        .row_groups = .empty,
        .column_orders = orders,
    };
    var w: thrift.Writer = .init(a);
    defer w.deinit();
    try meta.write(&w);
    var r = thrift.Reader.init(w.bytes());
    const back = try FileMetaData.read(a, &r);
    try std.testing.expectEqualSlices(i16, &.{ COLUMN_ORDER_TYPE_DEFINED, 3, 0 }, back.column_orders.?.items);
}

test "footers that spell their schemas alike compare by the bytes, and by nothing else" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var root = blankElement("schema");
    root.num_children = 1;
    var leaf = blankElement("h");
    leaf.type = .INT64;
    leaf.repetition_type = .OPTIONAL;
    var narrow = leaf;
    narrow.type = .INT32;
    var read: [3]FileMetaData = undefined;
    // The row counts differ, the schemas only in the third.
    for (&read, [_]SchemaElement{ leaf, leaf, narrow }, 0..) |*back, e, n| {
        var meta: FileMetaData = .{
            .version = 1,
            .schema = .empty,
            .num_rows = @intCast(n),
            .created_by = null,
            .row_groups = .empty,
        };
        try meta.schema.appendSlice(a, &.{ root, e });
        // Built in memory, it has no bytes to compare.
        try std.testing.expect(!meta.sameSchemaBytes(&meta));
        var w: thrift.Writer = .init(a);
        try meta.write(&w);
        var r = thrift.Reader.init(w.bytes());
        back.* = try FileMetaData.read(a, &r);
    }
    try std.testing.expect(read[0].sameSchemaBytes(&read[1]));
    try std.testing.expect(!read[0].sameSchemaBytes(&read[2]));
}

fn blankElement(name: []const u8) SchemaElement {
    return .{
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .name = name,
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
}

test "outputColumnOrders: zpq's own bounds are type-defined, copied bounds keep their source's order" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const td = COLUMN_ORDER_TYPE_DEFINED;
    var root3 = blankElement("root");
    root3.num_children = 3;
    var root2 = blankElement("root");
    root2.num_children = 2;
    var leaf = blankElement("c");
    leaf.type = .INT64;
    leaf.repetition_type = .OPTIONAL;
    const three_cols = [_]SchemaElement{ root3, leaf, leaf, leaf };
    const two_cols = [_]SchemaElement{ root2, leaf, leaf };

    const encoded = (try FileMetaData.outputColumnOrdersForSchemaWith(a, &three_cols, null, &.{}, false, false)).?;
    try std.testing.expectEqualSlices(i16, &.{ td, td, td }, encoded.items);

    const blank: FileMetaData = .{
        .version = 1,
        .schema = .empty,
        .num_rows = 0,
        .created_by = null,
        .row_groups = .empty,
    };
    var x = blank;
    x.column_orders = .empty;
    try x.column_orders.?.appendSlice(a, &.{ td, 3, td });
    var y = blank;
    y.column_orders = .empty;
    try y.column_orders.?.appendSlice(a, &.{ td, 3, 2 });

    const one = (try FileMetaData.outputColumnOrdersForSchemaWith(a, &three_cols, null, &.{&x}, false, false)).?;
    try std.testing.expectEqualSlices(i16, &.{ td, 3, td }, one.items);
    // Projection maps output leaves to source leaves; sources agreeing on every kept leaf can be declared.
    const agree = (try FileMetaData.outputColumnOrdersForSchemaWith(a, &two_cols, &.{ 0, 1 }, &.{ &x, &y }, false, false)).?;
    try std.testing.expectEqualSlices(i16, &.{ td, 3 }, agree.items);
    // Sources disagreeing on a leaf have no truthful declaration, and an empty union is never written.
    try std.testing.expectError(error.ColumnOrderMismatch, FileMetaData.outputColumnOrdersForSchemaWith(a, &three_cols, null, &.{ &x, &y }, false, false));
    var z = blank;
    z.column_orders = .empty;
    try z.column_orders.?.appendSlice(a, &.{ td, 0, td });
    try std.testing.expectError(error.ColumnOrderMismatch, FileMetaData.outputColumnOrdersForSchemaWith(a, &three_cols, null, &.{&z}, false, false));
    // A copied source that declared nothing leaves the output undeclared, which holds only beside type-defined leaves.
    try std.testing.expect((try FileMetaData.outputColumnOrdersForSchemaWith(a, &two_cols, &.{ 0, 2 }, &.{ &x, &blank }, false, false)) == null);
    const mixed = FileMetaData.outputColumnOrdersForSchemaWith(a, &three_cols, null, &.{ &x, &blank }, false, false);
    try std.testing.expectError(error.ColumnOrderMismatch, mixed);
}

test "schema preserves opaque logical annotations without replacing them with NullType" {
    const a = std.testing.allocator;
    // Geometry with a CRS, Variant with a version, and a future union arm with an unknown binary field.
    const payloads = [_][]const u8{
        &.{ 0x0c, 0x22, 0x18, 0x03, 'c', 'r', 's', 0x00, 0x00 },
        &.{ 0x0c, 0x20, 0x15, 0x02, 0x00, 0x00 },
        &.{ 0x0c, 0xc8, 0x01, 0x18, 0x02, 0xff, 0x00, 0x00, 0x00 },
    };
    for (payloads) |raw| {
        const elem: SchemaElement = .{
            .type = .BYTE_ARRAY,
            .type_length = null,
            .repetition_type = .OPTIONAL,
            .name = "value",
            .num_children = null,
            .scale = null,
            .precision = null,
            .field_id = null,
            .logical_type_raw = raw,
        };
        var w = thrift.Writer.init(a);
        defer w.deinit();
        try elem.write(&w);
        var r = thrift.Reader.init(w.bytes());
        var parsed = try SchemaElement.read(&r);
        try std.testing.expectEqualSlices(u8, raw, parsed.logical_type_raw);
        // A renamed projection must retain the inner struct independently of the outer field deltas.
        parsed.name = "projected";
        var projected = thrift.Writer.init(a);
        defer projected.deinit();
        try parsed.write(&projected);
        var rr = thrift.Reader.init(projected.bytes());
        const again = try SchemaElement.read(&rr);
        try std.testing.expectEqualSlices(u8, raw, again.logical_type_raw);
    }
}

test "sameAnnotation: one annotation however written, refusing genuinely different and opaque-but-different ones" {
    const base: SchemaElement = .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "v",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    var modern = base;
    modern.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } };
    var both = modern;
    both.converted_type = .TIMESTAMP_MICROS;
    var legacy = base;
    legacy.converted_type = .TIMESTAMP_MICROS;
    try std.testing.expect(SchemaElement.sameAnnotation(&modern, &both));
    try std.testing.expect(SchemaElement.sameAnnotation(&modern, &legacy));
    try std.testing.expect(SchemaElement.sameAnnotation(&legacy, &both));
    // The raw bytes of a recognized annotation are the writer's spelling, not its meaning.
    both.logical_type_raw = &.{ 0x8c, 0x1c, 0x12, 0x00, 0x00 };
    try std.testing.expect(SchemaElement.sameAnnotation(&modern, &both));

    var local = modern;
    local.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = .{ .MICROS = .{} } } };
    var millis = modern;
    millis.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MILLIS = .{} } } };
    var plain = base;
    try std.testing.expect(!SchemaElement.sameAnnotation(&modern, &local));
    try std.testing.expect(!SchemaElement.sameAnnotation(&legacy, &local));
    try std.testing.expect(!SchemaElement.sameAnnotation(&modern, &millis));
    try std.testing.expect(!SchemaElement.sameAnnotation(&modern, &plain));
    try std.testing.expect(SchemaElement.sameAnnotation(&plain, &plain));

    var geometry = base;
    geometry.logical_type = .{ .UNKNOWN = .{} };
    geometry.logical_type_raw = &.{ 0x0c, 0x22, 0x18, 0x03, 'c', 'r', 's', 0x00, 0x00 };
    var other_crs = geometry;
    other_crs.logical_type_raw = &.{ 0x0c, 0x22, 0x18, 0x03, 'x', 'y', 'z', 0x00, 0x00 };
    try std.testing.expect(SchemaElement.sameAnnotation(&geometry, &geometry));
    try std.testing.expect(!SchemaElement.sameAnnotation(&geometry, &other_crs));
    try std.testing.expect(!SchemaElement.sameAnnotation(&geometry, &plain));

    var interval = base;
    interval.converted_type = .INTERVAL;
    try std.testing.expect(!SchemaElement.sameAnnotation(&interval, &plain));

    // One future arm over a UTF8 fallback and over none: text in one file, bytes in the other.
    var future_text = base;
    future_text.type = .BYTE_ARRAY;
    future_text.logical_type = .{ .UNKNOWN = .{} };
    future_text.logical_type_raw = &.{ 0x0c, 0xc8, 0x01, 0x00, 0x00 };
    future_text.converted_type = .UTF8;
    var future_bytes = future_text;
    future_bytes.converted_type = null;
    try std.testing.expect(SchemaElement.sameAnnotation(&future_text, &future_text));
    try std.testing.expect(!SchemaElement.sameAnnotation(&future_text, &future_bytes));
    try std.testing.expect(!SchemaElement.sameAnnotation(&future_bytes, &future_text));
    // Two legacy annotations, both present, that disagree beside one recognized type.
    var signed = base;
    signed.logical_type = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = true } };
    signed.converted_type = .INT_64;
    var conflicting = signed;
    conflicting.converted_type = .UINT_64;
    var implied = signed;
    implied.converted_type = null;
    try std.testing.expect(SchemaElement.sameAnnotation(&signed, &implied));
    try std.testing.expect(!SchemaElement.sameAnnotation(&signed, &conflicting));
}

test "dropForeignDeprecatedBounds keeps a mirrored pair and drops one a foreign writer ordered its own way" {
    var path: StringList = .empty;
    defer path.deinit(std.testing.allocator);
    const Case = struct { st: Statistics, keep: bool };
    const cases = [_]Case{
        // zpq's own writer: the deprecated pair mirrors the typed one.
        .{ .st = .{ .min = "a", .max = "z", .min_value = "a", .max_value = "z" }, .keep = true },
        // An unsigned or DECIMAL chunk zpq wrote: no deprecated pair at all.
        .{ .st = .{ .min_value = "a", .max_value = "z" }, .keep = true },
        // A signed-ordered byte-array pair beside the typed one, and a deprecated pair alone.
        .{ .st = .{ .min = "\x80", .max = "z", .min_value = "a", .max_value = "\x80" }, .keep = false },
        .{ .st = .{ .min = "a", .max = "z" }, .keep = false },
    };
    for (cases) |c| {
        var chunk: ColumnChunk = .{ .file_path = null, .file_offset = 0, .meta_data = .{
            .type = .BYTE_ARRAY,
            .encodings = .empty,
            .path_in_schema = path,
            .codec = .UNCOMPRESSED,
            .num_values = 1,
            .total_uncompressed_size = 0,
            .total_compressed_size = 0,
            .data_page_offset = 4,
            .index_page_offset = null,
            .dictionary_page_offset = null,
            .statistics = c.st,
        } };
        dropForeignDeprecatedBounds(&chunk);
        const st = chunk.meta_data.?.statistics.?;
        try std.testing.expectEqual(c.keep, st.min != null or c.st.min == null);
        try std.testing.expectEqual(c.keep, st.max != null or c.st.max == null);
        // The typed pair is never touched.
        try std.testing.expectEqual(c.st.min_value, st.min_value);
        try std.testing.expectEqual(c.st.max_value, st.max_value);
    }
    try std.testing.expect(std.mem.startsWith(u8, ZPQ_CREATED_BY, "zpq version "));
}

test "ALP and unknown encoding ids survive metadata and every page header" {
    const a = std.testing.allocator;
    for ([_]i32{ 10, 12345, -17 }) |id| {
        const encoding = std.enums.fromInt(Encoding, id).?;
        var w = thrift.Writer.init(a);
        defer w.deinit();
        w.writeStructBegin();
        try w.writeFieldListBegin(2, .I32, 1);
        try w.writeZigZag(id);
        try w.writeStructEnd();
        var r = thrift.Reader.init(w.bytes());
        var cm = try ColumnMetaData.read(a, &r);
        defer cm.deinit(a);
        try std.testing.expectEqual(encoding, cm.encodings.items[0]);
        var round = thrift.Writer.init(a);
        defer round.deinit();
        try cm.write(&round);
        var rr = thrift.Reader.init(round.bytes());
        var again = try ColumnMetaData.read(a, &rr);
        defer again.deinit(a);
        try std.testing.expectEqual(id, @backingInt(again.encodings.items[0]));
        const d1 = DataPageHeader{
            .num_values = 1,
            .encoding = encoding,
            .definition_level_encoding = encoding,
            .repetition_level_encoding = encoding,
        };
        var v1 = thrift.Writer.init(a);
        defer v1.deinit();
        try d1.write(&v1);
        var r1 = thrift.Reader.init(v1.bytes());
        const h1 = try DataPageHeader.read(&r1);
        try std.testing.expectEqual(encoding, h1.encoding);
        try std.testing.expectEqual(encoding, h1.definition_level_encoding);
        try std.testing.expectEqual(encoding, h1.repetition_level_encoding);
        var dict = thrift.Writer.init(a);
        defer dict.deinit();
        try (DictionaryPageHeader{ .num_values = 1, .encoding = encoding, .is_sorted = null }).write(&dict);
        var rd = thrift.Reader.init(dict.bytes());
        try std.testing.expectEqual(encoding, (try DictionaryPageHeader.read(&rd)).encoding);
        var v2 = thrift.Writer.init(a);
        defer v2.deinit();
        v2.writeStructBegin();
        try v2.writeFieldI32(4, id);
        try v2.writeStructEnd();
        var r2 = thrift.Reader.init(v2.bytes());
        try std.testing.expectEqual(encoding, (try DataPageHeaderV2.read(&r2)).encoding);
    }
}

test "boundOrder, supportsBloom, and outputColumnOrdersForSchema cover every type" {
    const mk = struct {
        fn e(
            phys: ?Type,
            len: ?i32,
            lt: ?LogicalType,
            ct: ?ConvertedType,
        ) SchemaElement {
            const is_dec = (if (lt) |l| l == .DECIMAL else false) or (ct == .DECIMAL);
            return .{
                .type = phys,
                .type_length = len,
                .repetition_type = .OPTIONAL,
                .name = "c",
                .num_children = null,
                .scale = if (is_dec) 2 else null,
                .precision = if (is_dec) 9 else null,
                .field_id = null,
                .logical_type = lt,
                .converted_type = ct,
            };
        }
    }.e;
    const Case = struct {
        elem: SchemaElement,
        order: SchemaElement.BoundOrder,
        bloom: bool,
    };
    const td = COLUMN_ORDER_TYPE_DEFINED;
    const cases = [_]Case{
        .{ .elem = mk(.BOOLEAN, null, null, null), .order = .boolean, .bloom = false },
        .{ .elem = mk(.BOOLEAN, null, .{ .UNKNOWN = .{} }, null), .order = .none, .bloom = false },
        .{ .elem = mk(.INT32, null, null, null), .order = .i32, .bloom = true },
        .{ .elem = mk(.INT32, null, .{ .INTEGER = .{ .bitWidth = 8, .isSigned = true } }, .INT_8), .order = .i32, .bloom = true },
        .{ .elem = mk(.INT32, null, .{ .INTEGER = .{ .bitWidth = 16, .isSigned = false } }, .UINT_16), .order = .u32, .bloom = true },
        .{ .elem = mk(.INT32, null, .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } }, .UINT_32), .order = .u32, .bloom = true },
        .{ .elem = mk(.INT32, null, .{ .INTEGER = .{ .bitWidth = 64, .isSigned = true } }, null), .order = .none, .bloom = false },
        .{ .elem = mk(.INT32, null, .{ .DATE = .{} }, .DATE), .order = .i32, .bloom = true },
        .{ .elem = mk(.INT32, null, .{ .DECIMAL = .{ .scale = 2, .precision = 9 } }, .DECIMAL), .order = .i32, .bloom = true },
        .{ .elem = mk(.INT32, null, .{ .TIME = .{ .isAdjustedToUTC = true, .unit = .{ .MILLIS = .{} } } }, .TIME_MILLIS), .order = .i32, .bloom = true },
        .{ .elem = mk(.INT32, null, .{ .TIME = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } }, null), .order = .none, .bloom = false },
        .{ .elem = mk(.INT64, null, null, null), .order = .i64, .bloom = true },
        .{ .elem = mk(.INT64, null, .{ .INTEGER = .{ .bitWidth = 64, .isSigned = false } }, .UINT_64), .order = .u64, .bloom = true },
        .{ .elem = mk(.INT64, null, .{ .DECIMAL = .{ .scale = 2, .precision = 18 } }, .DECIMAL), .order = .i64, .bloom = true },
        .{ .elem = mk(.INT64, null, .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } }, .TIMESTAMP_MICROS), .order = .i64, .bloom = true },
        .{ .elem = mk(.INT64, null, .{ .TIME = .{ .isAdjustedToUTC = false, .unit = .{ .NANOS = .{} } } }, null), .order = .i64, .bloom = true },
        .{ .elem = mk(.INT64, null, .{ .TIME = .{ .isAdjustedToUTC = true, .unit = .{ .MILLIS = .{} } } }, null), .order = .none, .bloom = false },
        .{ .elem = mk(.INT96, null, null, null), .order = .none, .bloom = false },
        .{ .elem = mk(.FLOAT, null, null, null), .order = .f32, .bloom = true },
        .{ .elem = mk(.DOUBLE, null, null, null), .order = .f64, .bloom = true },
        .{ .elem = mk(.BYTE_ARRAY, null, null, null), .order = .unsigned_bytes, .bloom = true },
        .{ .elem = mk(.BYTE_ARRAY, null, .{ .STRING = .{} }, .UTF8), .order = .unsigned_bytes, .bloom = true },
        .{ .elem = mk(.BYTE_ARRAY, null, .{ .ENUM = .{} }, .ENUM), .order = .unsigned_bytes, .bloom = true },
        .{ .elem = mk(.BYTE_ARRAY, null, .{ .JSON = .{} }, .JSON), .order = .unsigned_bytes, .bloom = true },
        .{ .elem = mk(.BYTE_ARRAY, null, .{ .BSON = .{} }, .BSON), .order = .unsigned_bytes, .bloom = true },
        .{ .elem = mk(.BYTE_ARRAY, null, .{ .DECIMAL = .{ .scale = 2, .precision = 9 } }, .DECIMAL), .order = .decimal_bytes, .bloom = false },
        .{ .elem = mk(.BYTE_ARRAY, null, .{ .UNKNOWN = .{} }, null), .order = .none, .bloom = false },
        // Unknown LogicalType (GEOMETRY, GEOGRAPHY, VARIANT, future tag) overrides legacy UTF8.
        .{ .elem = mk(.BYTE_ARRAY, null, .{ .UNKNOWN = .{} }, .UTF8), .order = .none, .bloom = false },
        .{ .elem = mk(.FIXED_LEN_BYTE_ARRAY, 4, null, null), .order = .unsigned_bytes, .bloom = true },
        .{ .elem = mk(.FIXED_LEN_BYTE_ARRAY, 0, null, null), .order = .none, .bloom = false },
        .{ .elem = mk(.FIXED_LEN_BYTE_ARRAY, 16, .{ .UUID = .{} }, null), .order = .unsigned_bytes, .bloom = true },
        .{ .elem = mk(.FIXED_LEN_BYTE_ARRAY, 8, .{ .UUID = .{} }, null), .order = .none, .bloom = false },
        .{ .elem = mk(.FIXED_LEN_BYTE_ARRAY, 2, .{ .FLOAT16 = .{} }, null), .order = .f16, .bloom = true },
        .{ .elem = mk(.FIXED_LEN_BYTE_ARRAY, 4, .{ .FLOAT16 = .{} }, null), .order = .none, .bloom = false },
        .{ .elem = mk(.FIXED_LEN_BYTE_ARRAY, 16, .{ .DECIMAL = .{ .scale = 2, .precision = 38 } }, .DECIMAL), .order = .decimal_bytes, .bloom = false },
        .{ .elem = mk(.FIXED_LEN_BYTE_ARRAY, 20, .{ .DECIMAL = .{ .scale = 2, .precision = 38 } }, .DECIMAL), .order = .decimal_bytes, .bloom = false },
        .{ .elem = mk(.FIXED_LEN_BYTE_ARRAY, 12, null, .INTERVAL), .order = .none, .bloom = false },
        .{ .elem = mk(.FIXED_LEN_BYTE_ARRAY, 12, .{ .UNKNOWN = .{} }, null), .order = .none, .bloom = false },
        .{ .elem = mk(.INT32, null, .{ .UNKNOWN = .{} }, null), .order = .none, .bloom = false },
    };
    for (cases) |c| {
        try std.testing.expectEqual(c.order, c.elem.boundOrder());
        try std.testing.expectEqual(c.bloom, c.elem.supportsBloom());
    }

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const schema_items = [_]SchemaElement{
        .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 6, .scale = null, .precision = null, .field_id = null },
        mk(.INT32, null, null, null),
        mk(.FIXED_LEN_BYTE_ARRAY, 2, .{ .FLOAT16 = .{} }, null),
        mk(.FIXED_LEN_BYTE_ARRAY, 12, null, .INTERVAL),
        mk(.BYTE_ARRAY, null, .{ .UNKNOWN = .{} }, null),
        mk(.BYTE_ARRAY, null, .{ .DECIMAL = .{ .scale = 2, .precision = 9 } }, .DECIMAL),
        mk(.FIXED_LEN_BYTE_ARRAY, 16, .{ .DECIMAL = .{ .scale = 2, .precision = 38 } }, .DECIMAL),
    };
    const encoded = (try FileMetaData.outputColumnOrdersForSchema(a, &schema_items, null, &.{}, true)).?;
    try std.testing.expectEqualSlices(i16, &.{ td, td, td, td, td, td }, encoded.items);

    const copy_schema = [_]SchemaElement{
        .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 2, .scale = null, .precision = null, .field_id = null },
        mk(.INT32, null, null, null),
        mk(.INT96, null, null, null),
    };
    var src1: FileMetaData = .{ .version = 2, .schema = .empty, .num_rows = 1, .created_by = null, .row_groups = .empty, .column_orders = .empty };
    try src1.column_orders.?.appendSlice(a, &.{ td, COLUMN_ORDER_INT96_TIMESTAMP });
    const pure = (try FileMetaData.outputColumnOrdersForSchema(a, &copy_schema, null, &.{&src1}, false)).?;
    try std.testing.expectEqualSlices(i16, &.{ td, COLUMN_ORDER_INT96_TIMESTAMP }, pure.items);
    const mixed = (try FileMetaData.outputColumnOrdersForSchema(a, &copy_schema, null, &.{&src1}, true)).?;
    try std.testing.expectEqualSlices(i16, &.{ td, td }, mixed.items);
    var src99: FileMetaData = .{ .version = 2, .schema = .empty, .num_rows = 1, .created_by = null, .row_groups = .empty, .column_orders = .empty };
    try src99.column_orders.?.appendSlice(a, &.{ 99, COLUMN_ORDER_INT96_TIMESTAMP });
    const coal_mixed = (try FileMetaData.outputColumnOrdersForSchemaWith(a, &copy_schema, null, &.{&src99}, false, true)).?;
    try std.testing.expectEqualSlices(i16, &.{ 99, td }, coal_mixed.items);
    var empty_ord: FileMetaData = .{ .version = 2, .schema = .empty, .num_rows = 1, .created_by = null, .row_groups = .empty, .column_orders = .empty };
    try empty_ord.column_orders.?.appendSlice(a, &.{ 0, td });
    try std.testing.expectError(error.ColumnOrderMismatch, FileMetaData.outputColumnOrdersForSchema(a, &copy_schema, null, &.{&empty_ord}, false));
    var bad: FileMetaData = .{ .version = 2, .schema = .empty, .num_rows = 1, .created_by = null, .row_groups = .empty, .column_orders = .empty };
    try bad.column_orders.?.appendSlice(a, &.{ 2, COLUMN_ORDER_INT96_TIMESTAMP });
    try std.testing.expectError(error.ColumnOrderMismatch, FileMetaData.outputColumnOrdersForSchema(a, &copy_schema, null, &.{&bad}, true));
    var blank: FileMetaData = .{ .version = 2, .schema = .empty, .num_rows = 1, .created_by = null, .row_groups = .empty, .column_orders = null };
    try std.testing.expect((try FileMetaData.outputColumnOrdersForSchema(a, &copy_schema, null, &.{&blank}, false)) == null);
}

test "ColumnOrdersTracker and finalizeOutputClaims preserve foreign orders, strip conflicts, and pair indexes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Leaf = struct { element: usize };
    const elems = [_]SchemaElement{
        .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 2, .scale = null, .precision = null, .field_id = null },
        .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "s", .num_children = null, .scale = null, .precision = null, .field_id = null, .logical_type = .{ .STRING = .{} }, .converted_type = .UTF8 },
        .{ .type = .FIXED_LEN_BYTE_ARRAY, .type_length = 12, .repetition_type = .REQUIRED, .name = "iv", .num_children = null, .scale = null, .precision = null, .field_id = null, .converted_type = .INTERVAL },
    };
    const leaves = [_]Leaf{ .{ .element = 1 }, .{ .element = 2 } };
    const makeRg = struct {
        fn go(aa: std.mem.Allocator, has_oi: bool) !RowGroup {
            var cols: std.ArrayList(ColumnChunk) = .empty;
            for ([_]Type{ .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY }) |phys| {
                try cols.append(aa, .{
                    .file_path = null,
                    .file_offset = 0,
                    .column_index_out = "ci",
                    .offset_index_out = if (has_oi) "oi" else &.{},
                    .meta_data = .{
                        .type = phys,
                        .encodings = .empty,
                        .path_in_schema = .empty,
                        .codec = .UNCOMPRESSED,
                        .num_values = 1,
                        .total_uncompressed_size = 1,
                        .total_compressed_size = 1,
                        .data_page_offset = 0,
                        .index_page_offset = null,
                        .dictionary_page_offset = null,
                        .statistics = .{ .min = "z", .max = "a", .min_value = "a", .max_value = "c" },
                    },
                });
            }
            return .{ .columns = cols, .total_byte_size = 2, .num_rows = 1 };
        }
    }.go;

    // Pure copy with foreign order [99, 77] keeps orders and bounds when OffsetIndex is present.
    {
        var tr: ColumnOrdersTracker = .{};
        try tr.noteDeclared(a, &elems, &leaves, &.{ 99, 77 });
        var rgs = [_]RowGroup{try makeRg(a, true)};
        const co = (try finalizeOutputClaims(a, &elems, &leaves, &rgs, &tr, false)).?;
        try std.testing.expectEqualSlices(i16, &.{ 99, 77 }, co.items);
        try std.testing.expectEqualStrings("a", rgs[0].columns.items[0].meta_data.?.statistics.?.min_value.?);
        try std.testing.expectEqualStrings("ci", rgs[0].columns.items[0].column_index_out);
    }

    // Conflicting orders ([99, 1] + encoded [1, 1]) strip bounds + ColumnIndex and emit [1, 1] (never empty union 0).
    {
        var tr: ColumnOrdersTracker = .{};
        try tr.noteDeclared(a, &elems, &leaves, &.{ 99, 1 });
        try tr.noteEncoded(a, &elems, &leaves);
        var rgs = [_]RowGroup{ try makeRg(a, true), try makeRg(a, true) };
        const co = (try finalizeOutputClaims(a, &elems, &leaves, &rgs, &tr, true)).?;
        try std.testing.expectEqualSlices(i16, &.{ COLUMN_ORDER_TYPE_DEFINED, COLUMN_ORDER_TYPE_DEFINED }, co.items);
        for (rgs) |rg| for (rg.columns.items) |ch| {
            try std.testing.expect(ch.meta_data.?.statistics.?.min_value == null);
            try std.testing.expect(ch.meta_data.?.statistics.?.min == null);
            try std.testing.expectEqual(@as(usize, 0), ch.column_index_out.len);
        };
    }

    // Incoming empty union (0) is treated as mixed: strip bounds + ColumnIndex and emit TYPE_DEFINED_ORDER (1).
    {
        var tr: ColumnOrdersTracker = .{};
        try tr.noteDeclared(a, &elems, &leaves, &.{ 0, COLUMN_ORDER_TYPE_DEFINED });
        var rgs = [_]RowGroup{try makeRg(a, true)};
        const co = (try finalizeOutputClaims(a, &elems, &leaves, &rgs, &tr, false)).?;
        try std.testing.expectEqualSlices(i16, &.{ COLUMN_ORDER_TYPE_DEFINED, COLUMN_ORDER_TYPE_DEFINED }, co.items);
        try std.testing.expect(rgs[0].columns.items[0].meta_data.?.statistics.?.min_value == null);
        try std.testing.expectEqual(@as(usize, 0), rgs[0].columns.items[0].column_index_out.len);
        try std.testing.expectEqualStrings("a", rgs[0].columns.items[1].meta_data.?.statistics.?.min_value.?);
    }

    // Coalesced BYTE_ARRAY DECIMAL keeps its bounds + ColumnIndex with TYPE_DEFINED_ORDER (1).
    {
        const dec_elems = [_]SchemaElement{
            .{ .type = null, .type_length = null, .repetition_type = null, .name = "schema", .num_children = 1, .scale = null, .precision = null, .field_id = null },
            .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "d", .num_children = null, .scale = 2, .precision = 9, .field_id = null, .logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = 9 } }, .converted_type = .DECIMAL },
        };
        const dec_leaves = [_]Leaf{.{ .element = 1 }};
        var cols: std.ArrayList(ColumnChunk) = .empty;
        try cols.append(a, .{
            .file_path = null,
            .file_offset = 0,
            .column_index_out = "ci",
            .offset_index_out = "oi",
            .meta_data = .{
                .type = .BYTE_ARRAY,
                .encodings = .empty,
                .path_in_schema = .empty,
                .codec = .UNCOMPRESSED,
                .num_values = 1,
                .total_uncompressed_size = 1,
                .total_compressed_size = 1,
                .data_page_offset = 0,
                .index_page_offset = null,
                .dictionary_page_offset = null,
                .statistics = .{ .min_value = "\x01", .max_value = "\x02" },
            },
        });
        var rgs = [_]RowGroup{.{ .columns = cols, .total_byte_size = 1, .num_rows = 1 }};
        var tr: ColumnOrdersTracker = .{};
        try tr.noteEncoded(a, &dec_elems, &dec_leaves);
        const co = (try finalizeOutputClaims(a, &dec_elems, &dec_leaves, &rgs, &tr, true)).?;
        try std.testing.expectEqualSlices(i16, &.{COLUMN_ORDER_TYPE_DEFINED}, co.items);
        try std.testing.expectEqualStrings("\x01", rgs[0].columns.items[0].meta_data.?.statistics.?.min_value.?);
        try std.testing.expectEqualStrings("ci", rgs[0].columns.items[0].column_index_out);
    }

    // Pure undeclared copy returns null column_orders, still clears orphan ColumnIndex without OffsetIndex.
    {
        var tr: ColumnOrdersTracker = .{};
        try tr.noteUndeclared(a, &elems, &leaves);
        var rgs = [_]RowGroup{try makeRg(a, false)};
        try std.testing.expect((try finalizeOutputClaims(a, &elems, &leaves, &rgs, &tr, false)) == null);
        try std.testing.expectEqual(@as(usize, 0), rgs[0].columns.items[0].column_index_out.len);
    }
}
