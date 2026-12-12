const std = @import("std");
const limits = @import("limits.zig");
const readUleb128 = @import("bytes.zig").readUleb128;

pub const Type = enum(u8) {
    Stop = 0,
    True = 1,
    False = 2,
    Byte = 3,
    I16 = 4,
    I32 = 5,
    I64 = 6,
    Double = 7,
    Binary = 8,
    List = 9,
    Set = 10,
    Map = 11,
    Struct = 12,
};

pub const Reader = struct {
    data: []const u8,
    pos: usize,
    last_field_id: i16,

    pub fn init(data: []const u8) Reader {
        return Reader{
            .data = data,
            .pos = 0,
            .last_field_id = 0,
        };
    }

    pub fn readVarInt(self: *Reader, comptime T: type) !T {
        // Most footer varints (field deltas, enums, small counts) are one byte.
        const result: u64 = if (self.pos < self.data.len and self.data[self.pos] < 0x80) one: {
            self.pos += 1;
            break :one self.data[self.pos - 1];
        } else many: {
            const d = readUleb128(self.data[self.pos..]) catch |err| return switch (err) {
                error.Truncated => error.EndOfStream,
                error.Overflow => error.VarIntTooLong,
            };
            self.pos += d.len;
            break :many d.value;
        };

        // Check for overflow if T is smaller than u64?
        // For signed T, we just bitcast
        // But readVarInt is usually used for Unsigned or just generic "int"
        // If T is signed, we usually just cast.

        switch (@typeInfo(T)) {
            .int => |info| {
                if (info.signedness == .signed) {
                    return @as(T, @bitCast(@as(@Int(.unsigned, @bitSizeOf(T)), @truncate(result))));
                } else {
                    return @as(T, @truncate(result));
                }
            },
            else => return @as(T, @truncate(result)),
        }
    }

    pub fn readZigZag(self: *Reader, comptime T: type) !T {
        // Read as unsigned equivalent
        const UT = @Int(.unsigned, @bitSizeOf(T));
        const n = try self.readVarInt(UT);

        // (n >> 1) ^ -(n & 1)
        const shifted = n >> 1;
        if ((n & 1) == 0) {
            return @as(T, @bitCast(shifted));
        } else {
            // In two's complement, ^ -1 is bitwise NOT, which is what we want for negative
            // Wait, zig zag: 0=-1 -> 1, -1 -> 1? No.
            // 0 -> 0, -1 -> 1, 1 -> 2, -2 -> 3
            // decode: (n >> 1) ^ -(n & 1)
            // if n is odd (negative), n&1 is 1. -(1) is ... all ones.
            // x ^ all_ones is ~x.
            // Correct.
            return @as(T, @bitCast(shifted)) ^ -1;
        }
    }

    pub fn readByte(self: *Reader) !u8 {
        if (self.pos >= self.data.len) return error.EndOfStream;
        const b = self.data[self.pos];
        self.pos += 1;
        return b;
    }

    /// Bytes remaining from the cursor. The cursor never passes `data.len`,
    /// so this never underflows.
    pub fn remaining(self: *const Reader) usize {
        return self.data.len - self.pos;
    }

    /// Advance the cursor by `n`, erroring if that would run past the end.
    /// Compares against `remaining()` so `pos + n` can't overflow on a
    /// hostile length.
    fn advance(self: *Reader, n: usize) !void {
        if (n > self.remaining()) return error.EndOfStream;
        self.pos += n;
    }

    pub fn readFieldBegin(self: *Reader) !struct { type: Type, id: i16 } {
        const byte = try self.readByte();
        if (byte == 0) return .{ .type = .Stop, .id = 0 };

        const delta = (byte >> 4) & 0x0f;
        const type_id = byte & 0x0f;

        var field_id: i16 = 0;
        if (delta == 0) {
            field_id = try self.readZigZag(i16);
        } else {
            // Checked add: a hostile delta chain must not overflow i16.
            field_id = std.math.add(i16, self.last_field_id, @as(i16, delta)) catch return error.InvalidFieldId;
        }

        self.last_field_id = field_id;
        // type_id is a 4-bit nibble (0..15) but only 0..12 are valid wire
        // types; an out-of-range tag from a malformed/hostile stream must
        // become a clean error, never an invalid-enum @enumFromInt (UB
        // under ReleaseFast). Found by the decode fuzzer, 2026-06-12.
        const t = std.enums.fromInt(Type, type_id) orelse return error.InvalidThriftType;

        return .{ .type = t, .id = field_id };
    }

    pub fn readStructBegin(self: *Reader) void {
        self.last_field_id = 0;
    }

    pub fn readString(self: *Reader) ![]const u8 {
        const len = try self.readVarInt(usize);
        // `self.pos + len` could overflow on a hostile length; compare
        // against the remaining byte count instead.
        if (len > self.remaining()) return error.EndOfStream;
        const str = self.data[self.pos .. self.pos + len];
        self.pos += len;
        return str;
    }

    /// Cap on nested-container recursion. Parquet footers nest only a
    /// handful deep; this bounds a hostile, deeply-nested stream from
    /// blowing the stack.
    const max_skip_depth: u16 = limits.default.thrift_skip_depth;

    /// Compact Protocol encodes booleans differently by position: a struct field
    /// carries its value in the field-header nibble (0 payload bytes), whereas a
    /// list, set, or map element takes 1 byte.
    const ValueEncoding = enum { struct_field, container_elem };

    /// Skip the encoded payload of a struct field whose header type is `t`.
    pub fn skip(self: *Reader, t: Type) !void {
        return self.skipEncoded(t, .struct_field, 0);
    }

    fn skipEncoded(self: *Reader, t: Type, encoding: ValueEncoding, depth: u16) !void {
        if (depth > max_skip_depth) return error.NestingTooDeep;
        switch (t) {
            .Stop => return,
            .True, .False => switch (encoding) {
                .struct_field => return,
                .container_elem => _ = try self.readByte(),
            },
            .Byte => _ = try self.readByte(),
            .I16, .I32, .I64 => _ = try self.readZigZag(i64),
            .Double => try self.advance(8),
            .Binary => {
                const len = try self.readVarInt(usize);
                try self.advance(len);
            },
            .List, .Set => {
                const header = try self.readByte();
                var size = @as(usize, header >> 4);
                const elem_type = std.enums.fromInt(Type, header & 0x0f) orelse return error.InvalidThriftType;
                if (size == 0xF) {
                    size = try self.readVarInt(usize);
                }
                // A container can't hold more elements than there are bytes
                // left to encode them; reject absurd counts so a hostile
                // size can't spin on zero-width element types.
                if (size > self.remaining()) return error.InvalidLength;
                var i: usize = 0;
                while (i < size) : (i += 1) {
                    try self.skipEncoded(elem_type, .container_elem, depth + 1);
                }
            },
            .Map => {
                const count = try self.readVarInt(usize);
                if (count == 0) return;
                const types = try self.readByte();
                const key_type = std.enums.fromInt(Type, types >> 4) orelse return error.InvalidThriftType;
                const val_type = std.enums.fromInt(Type, types & 0x0f) orelse return error.InvalidThriftType;
                if (count > self.remaining()) return error.InvalidLength;
                var i: usize = 0;
                while (i < count) : (i += 1) {
                    try self.skipEncoded(key_type, .container_elem, depth + 1);
                    try self.skipEncoded(val_type, .container_elem, depth + 1);
                }
            },
            .Struct => {
                const saved_id = self.last_field_id;
                self.readStructBegin();
                while (true) {
                    const field = try self.readFieldBegin();
                    if (field.type == .Stop) break;
                    try self.skipEncoded(field.type, .struct_field, depth + 1);
                }
                self.last_field_id = saved_id;
            },
        }
    }
};

/// Thrift Compact Protocol Writer
pub const Writer = struct {
    buffer: std.ArrayList(u8),
    allocator: std.mem.Allocator,
    last_field_id: i16,
    /// When a struct is nested as a field within another struct, the
    /// inner struct must use its own delta-encoding namespace for field
    /// IDs (starting at 0), but the *outer* struct's `last_field_id`
    /// must be preserved across the nested write so the next outer
    /// field encodes correctly. We push on writeStructBegin and pop on
    /// writeStructEnd. Stack depth 8 is plenty for Parquet metadata.
    saved_stack: [8]i16 = undefined,
    saved_stack_pos: u8 = 0,

    pub fn init(allocator: std.mem.Allocator) Writer {
        return Writer{
            .buffer = .empty,
            .allocator = allocator,
            .last_field_id = 0,
        };
    }

    pub fn deinit(self: *Writer) void {
        self.buffer.deinit(self.allocator);
    }

    pub fn toOwnedSlice(self: *Writer) ![]u8 {
        return self.buffer.toOwnedSlice(self.allocator);
    }

    pub fn bytes(self: *const Writer) []const u8 {
        return self.buffer.items;
    }

    pub fn reset(self: *Writer) void {
        self.buffer.clearRetainingCapacity();
        self.last_field_id = 0;
        self.saved_stack_pos = 0;
    }

    pub fn writeByte(self: *Writer, b: u8) !void {
        try self.buffer.append(self.allocator, b);
    }

    pub fn writeBytes(self: *Writer, data: []const u8) !void {
        try self.buffer.appendSlice(self.allocator, data);
    }

    pub fn writeVarInt(self: *Writer, value: anytype) !void {
        var v: u64 = switch (@typeInfo(@TypeOf(value))) {
            .int => |info| blk: {
                if (info.signedness == .signed) {
                    break :blk @bitCast(@as(@Int(.unsigned, info.bits), @bitCast(value)));
                } else {
                    break :blk @intCast(value);
                }
            },
            .@"enum" => @intCast(@backingInt(value)),
            else => @compileError("writeVarInt requires int or enum"),
        };

        while (v >= 0x80) {
            try self.buffer.append(self.allocator, @as(u8, @truncate(v)) | 0x80);
            v >>= 7;
        }
        try self.buffer.append(self.allocator, @as(u8, @truncate(v)));
    }

    pub fn writeZigZag(self: *Writer, value: anytype) !void {
        const T = @TypeOf(value);
        const info = @typeInfo(T).int;
        const UT = @Int(.unsigned, info.bits);

        // ZigZag encoding: (n << 1) ^ (n >> (bits - 1))
        const v: UT = @bitCast(value);
        const encoded = (v << 1) ^ @as(UT, @bitCast(@as(T, @bitCast(v)) >> (info.bits - 1)));
        try self.writeVarInt(encoded);
    }

    pub fn writeString(self: *Writer, s: []const u8) !void {
        try self.writeVarInt(@as(u32, @intCast(s.len)));
        try self.buffer.appendSlice(self.allocator, s);
    }

    pub fn writeStructBegin(self: *Writer) void {
        if (self.saved_stack_pos < self.saved_stack.len) {
            self.saved_stack[self.saved_stack_pos] = self.last_field_id;
            self.saved_stack_pos += 1;
        }
        self.last_field_id = 0;
    }

    pub fn writeStructEnd(self: *Writer) !void {
        try self.writeByte(0); // Stop field
        if (self.saved_stack_pos > 0) {
            self.saved_stack_pos -= 1;
            self.last_field_id = self.saved_stack[self.saved_stack_pos];
        }
    }

    pub fn writeFieldBegin(self: *Writer, field_type: Type, field_id: i16) !void {
        const delta = field_id - self.last_field_id;

        if (delta > 0 and delta <= 15) {
            // Short form: delta in high nibble, type in low nibble
            try self.writeByte((@as(u8, @intCast(delta)) << 4) | @backingInt(field_type));
        } else {
            // Long form: 0 in high nibble, type in low nibble, then zigzag field id
            try self.writeByte(@backingInt(field_type));
            try self.writeZigZag(field_id);
        }
        self.last_field_id = field_id;
    }

    pub fn writeFieldI8(self: *Writer, field_id: i16, value: i8) !void {
        // Compact thrift i8/byte values are written as a single signed
        // byte — NOT zigzag, NOT varint. Strict readers (pyarrow,
        // parquet-mr, DuckDB) reject IntType.bitWidth and similar i8
        // fields when written with the I32 type marker.
        try self.writeFieldBegin(.Byte, field_id);
        try self.writeByte(@as(u8, @bitCast(value)));
    }

    pub fn writeFieldI32(self: *Writer, field_id: i16, value: i32) !void {
        try self.writeFieldBegin(.I32, field_id);
        try self.writeZigZag(value);
    }

    pub fn writeFieldI64(self: *Writer, field_id: i16, value: i64) !void {
        try self.writeFieldBegin(.I64, field_id);
        try self.writeZigZag(value);
    }

    pub fn writeFieldString(self: *Writer, field_id: i16, value: []const u8) !void {
        try self.writeFieldBegin(.Binary, field_id);
        try self.writeString(value);
    }

    pub fn writeFieldBool(self: *Writer, field_id: i16, value: bool) !void {
        try self.writeFieldBegin(if (value) .True else .False, field_id);
    }

    pub fn writeListBegin(self: *Writer, elem_type: Type, size: usize) !void {
        if (size < 15) {
            try self.writeByte((@as(u8, @intCast(size)) << 4) | @backingInt(elem_type));
        } else {
            try self.writeByte(0xF0 | @backingInt(elem_type));
            try self.writeVarInt(@as(u32, @intCast(size)));
        }
    }

    pub fn writeFieldListBegin(self: *Writer, field_id: i16, elem_type: Type, size: usize) !void {
        try self.writeFieldBegin(.List, field_id);
        try self.writeListBegin(elem_type, size);
    }
};

test "thrift varint decoding" {
    const data = [_]u8{ 0x85, 0x02 }; // 261 in varint
    var reader = Reader.init(&data);
    const val = try reader.readVarInt(u32);
    try std.testing.expectEqual(@as(u32, 261), val);
}

test "varints: maximum value, overflowing tenth byte, unterminated" {
    const max_u64 = @as([9]u8, @splat(0xff)) ++ [_]u8{0x01};
    const nine_cont: [9]u8 = @splat(0x80);

    var r = Reader.init(&max_u64);
    try std.testing.expectEqual(@as(u64, std.math.maxInt(u64)), try r.readVarInt(u64));
    try std.testing.expectEqual(max_u64.len, r.pos);
    // Zigzag extremes: 2^64 - 1 is minInt(i64), 2^64 - 2 is maxInt(i64); 2^32 - 1 is minInt(i32).
    r = Reader.init(&max_u64);
    try std.testing.expectEqual(@as(i64, std.math.minInt(i64)), try r.readZigZag(i64));
    r = Reader.init(&([_]u8{0xfe} ++ @as([8]u8, @splat(0xff)) ++ [_]u8{0x01}));
    try std.testing.expectEqual(@as(i64, std.math.maxInt(i64)), try r.readZigZag(i64));
    r = Reader.init(&[_]u8{ 0xff, 0xff, 0xff, 0xff, 0x0f });
    try std.testing.expectEqual(@as(i32, std.math.minInt(i32)), try r.readZigZag(i32));
    r = Reader.init(&[_]u8{ 0xfe, 0xff, 0xff, 0xff, 0x0f });
    try std.testing.expectEqual(@as(i32, std.math.maxInt(i32)), try r.readZigZag(i32));

    // 2^64 used to drop its top bit and read as 0: a zero-length string or list, not a corrupt footer.
    r = Reader.init(&(nine_cont ++ [_]u8{0x02}));
    try std.testing.expectError(error.VarIntTooLong, r.readVarInt(usize));
    r = Reader.init(&(nine_cont ++ [_]u8{0x02}));
    try std.testing.expectError(error.VarIntTooLong, r.readZigZag(i64));

    r = Reader.init(&nine_cont);
    try std.testing.expectError(error.EndOfStream, r.readVarInt(u64));
    r = Reader.init(&[_]u8{});
    try std.testing.expectError(error.EndOfStream, r.readZigZag(i32));
}

test "thrift writer varint encoding" {
    var writer = Writer.init(std.testing.allocator);
    defer writer.deinit();

    try writer.writeVarInt(@as(u32, 261));
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0x85, 0x02 }, writer.bytes());
}

test "thrift writer zigzag encoding" {
    var writer = Writer.init(std.testing.allocator);
    defer writer.deinit();

    // ZigZag: 0 -> 0, -1 -> 1, 1 -> 2, -2 -> 3
    try writer.writeZigZag(@as(i32, 0));
    try std.testing.expectEqualSlices(u8, &[_]u8{0}, writer.bytes());

    writer.reset();
    try writer.writeZigZag(@as(i32, -1));
    try std.testing.expectEqualSlices(u8, &[_]u8{1}, writer.bytes());

    writer.reset();
    try writer.writeZigZag(@as(i32, 1));
    try std.testing.expectEqualSlices(u8, &[_]u8{2}, writer.bytes());

    writer.reset();
    try writer.writeZigZag(@as(i32, -2));
    try std.testing.expectEqualSlices(u8, &[_]u8{3}, writer.bytes());
}

test "thrift writer roundtrip" {
    var writer = Writer.init(std.testing.allocator);
    defer writer.deinit();

    // Write a simple struct with fields
    writer.writeStructBegin();
    try writer.writeFieldI32(1, 42);
    try writer.writeFieldString(2, "hello");
    try writer.writeFieldI64(3, -12345);
    try writer.writeStructEnd();

    // Read it back
    var reader = Reader.init(writer.bytes());
    reader.readStructBegin();

    const f1 = try reader.readFieldBegin();
    try std.testing.expectEqual(@as(i16, 1), f1.id);
    try std.testing.expectEqual(Type.I32, f1.type);
    const v1 = try reader.readZigZag(i32);
    try std.testing.expectEqual(@as(i32, 42), v1);

    const f2 = try reader.readFieldBegin();
    try std.testing.expectEqual(@as(i16, 2), f2.id);
    try std.testing.expectEqual(Type.Binary, f2.type);
    const v2 = try reader.readString();
    try std.testing.expectEqualStrings("hello", v2);

    const f3 = try reader.readFieldBegin();
    try std.testing.expectEqual(@as(i16, 3), f3.id);
    try std.testing.expectEqual(Type.I64, f3.type);
    const v3 = try reader.readZigZag(i64);
    try std.testing.expectEqual(@as(i64, -12345), v3);

    const f4 = try reader.readFieldBegin();
    try std.testing.expectEqual(Type.Stop, f4.type);
}

test "thrift skip: bool takes 0 bytes in struct fields and 1 byte in list, set, and map containers" {
    const a = std.testing.allocator;
    const Helper = struct {
        fn expectSkipMatchesSentinel(bytes: []const u8) !void {
            var r = Reader.init(bytes);
            r.readStructBegin();
            var saw_sentinel = false;
            while (true) {
                const f = try r.readFieldBegin();
                if (f.type == .Stop) break;
                if (f.id == 50) {
                    try std.testing.expectEqual(Type.I32, f.type);
                    try std.testing.expectEqual(@as(i32, 999), try r.readZigZag(i32));
                    saw_sentinel = true;
                } else {
                    try r.skip(f.type);
                }
            }
            try std.testing.expect(saw_sentinel);
            try std.testing.expectEqual(bytes.len, r.pos);
        }
    };

    // 1. Struct bool fields (0 bytes), short list<bool> (both False=2 and True=1 element tags,
    //    starting with 0x00 which looks like STOP if left unread), long list<bool> (>=15 elems),
    //    set<bool>, map<bool,i32>, map<i32,bool>, map<bool,bool>, and empty map.
    {
        var w = Writer.init(a);
        defer w.deinit();
        w.writeStructBegin();
        try w.writeFieldBool(1, true);
        try w.writeFieldBool(2, false);
        // field 3: list<bool> (elem=False/2), [false, true, false]
        try w.writeFieldListBegin(3, .False, 3);
        try w.writeBytes(&.{ 0, 1, 0 });
        // field 4: list<bool> (elem=True/1), [false, true]
        try w.writeFieldListBegin(4, .True, 2);
        try w.writeBytes(&.{ 0, 1 });
        // field 5: long list<bool> (16 elems, header 0xF2 + varint 16)
        try w.writeFieldListBegin(5, .False, 16);
        try w.writeBytes(&[_]u8{ 0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 0, 1, 0, 0, 1, 0 });
        // field 6: set<bool> (elem=False/2), [false, true]
        try w.writeFieldBegin(.Set, 6);
        try w.writeListBegin(.False, 2);
        try w.writeBytes(&.{ 0, 1 });
        // field 7: map<bool, i32> = {false: 10, true: -20}
        try w.writeFieldBegin(.Map, 7);
        try w.writeVarInt(@as(u32, 2));
        try w.writeByte((@as(u8, @backingInt(Type.False)) << 4) | @backingInt(Type.I32));
        try w.writeByte(0);
        try w.writeZigZag(@as(i32, 10));
        try w.writeByte(1);
        try w.writeZigZag(@as(i32, -20));
        // field 8: map<i32, bool> = {1: false, 2: true}
        try w.writeFieldBegin(.Map, 8);
        try w.writeVarInt(@as(u32, 2));
        try w.writeByte((@as(u8, @backingInt(Type.I32)) << 4) | @backingInt(Type.False));
        try w.writeZigZag(@as(i32, 1));
        try w.writeByte(0);
        try w.writeZigZag(@as(i32, 2));
        try w.writeByte(1);
        // field 9: map<bool, bool> = {false: false, true: true}
        try w.writeFieldBegin(.Map, 9);
        try w.writeVarInt(@as(u32, 2));
        try w.writeByte((@as(u8, @backingInt(Type.False)) << 4) | @backingInt(Type.True));
        try w.writeBytes(&.{ 0, 0, 1, 1 });
        // field 10: empty map (count=0, no key/val type byte)
        try w.writeFieldBegin(.Map, 10);
        try w.writeVarInt(@as(u32, 0));
        // sentinel
        try w.writeFieldI32(50, 999);
        try w.writeStructEnd();
        try Helper.expectSkipMatchesSentinel(w.bytes());
    }

    // 2. Nested containers and structs:
    //    - list<list<bool>>
    //    - set<list<bool>>
    //    - map<bool, list<bool>>
    //    - list<map<bool, bool>>
    //    - struct { bool(true), bool(false), list<bool>, map<bool, bool> }
    //    - list<struct { bool(false), list<bool>, i32 }>
    //    - map<bool, struct { bool(true), set<bool> }>
    {
        var w = Writer.init(a);
        defer w.deinit();
        w.writeStructBegin();

        // field 1: list<list<bool>> = [[false, true], [false]]
        try w.writeFieldListBegin(1, .List, 2);
        try w.writeListBegin(.False, 2);
        try w.writeBytes(&.{ 0, 1 });
        try w.writeListBegin(.False, 1);
        try w.writeByte(0);

        // field 2: set<list<bool>> = {[false, false]}
        try w.writeFieldBegin(.Set, 2);
        try w.writeListBegin(.List, 1);
        try w.writeListBegin(.False, 2);
        try w.writeBytes(&.{ 0, 0 });

        // field 3: map<bool, list<bool>> = {false: [false, true]}
        try w.writeFieldBegin(.Map, 3);
        try w.writeVarInt(@as(u32, 1));
        try w.writeByte((@as(u8, @backingInt(Type.False)) << 4) | @backingInt(Type.List));
        try w.writeByte(0);
        try w.writeListBegin(.False, 2);
        try w.writeBytes(&.{ 0, 1 });

        // field 4: list<map<bool, bool>> = [{false: true}]
        try w.writeFieldListBegin(4, .Map, 1);
        try w.writeVarInt(@as(u32, 1));
        try w.writeByte((@as(u8, @backingInt(Type.False)) << 4) | @backingInt(Type.False));
        try w.writeBytes(&.{ 0, 1 });

        // field 5: nested struct mixing 0-byte struct bool fields and 1-byte container bools
        try w.writeFieldBegin(.Struct, 5);
        w.writeStructBegin();
        try w.writeFieldBool(1, true);
        try w.writeFieldBool(2, false);
        try w.writeFieldListBegin(3, .False, 2);
        try w.writeBytes(&.{ 0, 1 });
        try w.writeFieldBegin(.Map, 4);
        try w.writeVarInt(@as(u32, 1));
        try w.writeByte((@as(u8, @backingInt(Type.False)) << 4) | @backingInt(Type.False));
        try w.writeBytes(&.{ 0, 0 });
        try w.writeStructEnd();

        // field 6: list<struct { bool(false), list<bool>, i32 }> (container -> struct -> container)
        try w.writeFieldListBegin(6, .Struct, 2);
        for ([_]i32{ 11, 22 }) |n| {
            w.writeStructBegin();
            try w.writeFieldBool(1, false);
            try w.writeFieldListBegin(2, .False, 2);
            try w.writeBytes(&.{ 0, 1 });
            try w.writeFieldI32(3, n);
            try w.writeStructEnd();
        }

        // field 7: map<bool, struct { bool(true), set<bool> }>
        try w.writeFieldBegin(.Map, 7);
        try w.writeVarInt(@as(u32, 1));
        try w.writeByte((@as(u8, @backingInt(Type.False)) << 4) | @backingInt(Type.Struct));
        try w.writeByte(0);
        w.writeStructBegin();
        try w.writeFieldBool(1, true);
        try w.writeFieldBegin(.Set, 2);
        try w.writeListBegin(.False, 2);
        try w.writeBytes(&.{ 0, 1 });
        try w.writeStructEnd();

        // sentinel
        try w.writeFieldI32(50, 999);
        try w.writeStructEnd();
        try Helper.expectSkipMatchesSentinel(w.bytes());
    }

    // 3. Truncated bool list fails cleanly instead of succeeding at 0 bytes/elem.
    {
        var w = Writer.init(a);
        defer w.deinit();
        w.writeStructBegin();
        try w.writeFieldListBegin(1, .False, 3);
        try w.writeBytes(&.{ 0, 1 }); // only 2 of 3 elements present
        var r = Reader.init(w.bytes());
        r.readStructBegin();
        const f = try r.readFieldBegin();
        try std.testing.expectError(error.InvalidLength, r.skip(f.type));
    }
}
