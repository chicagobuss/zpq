//! Page-header rewriting without copying payloads or allocating page-sized scratch. Known writer defects apply
//! to the nested statistics record; compressed-size changes also drop the checksum over the old payload.

const std = @import("std");
const thrift = @import("../thrift.zig");
const schema = @import("../schema.zig");
const Policy = @import("../parquet/writer_statistics.zig").Policy;

const Kind = enum { page, v1, v2 };

pub fn write(out: anytype, header: []const u8, compressed_size: ?i32, policy: Policy) !void {
    try writeStruct(out, header, .page, compressed_size, policy);
}

/// Recompression already owns a gathered header. Copy paths stream it with `write` instead.
pub fn rewrite(a: std.mem.Allocator, header: []const u8, compressed_size: ?i32, policy: Policy) ![]const u8 {
    const Buffer = struct {
        a: std.mem.Allocator,
        bytes: std.ArrayList(u8) = .empty,
        pub fn write(b: *@This(), bytes: []const u8) !void {
            try b.bytes.appendSlice(b.a, bytes);
        }
    };
    var buffer: Buffer = .{ .a = a };
    errdefer buffer.bytes.deinit(a);
    try write(&buffer, header, compressed_size, policy);
    return buffer.bytes.toOwnedSlice(a);
}

fn writeStruct(out: anytype, bytes: []const u8, kind: Kind, compressed: ?i32, policy: Policy) !void {
    var reader = thrift.Reader.init(bytes);
    reader.readStructBegin();
    var previous: i16 = 0;
    while (true) {
        const field = try reader.readFieldBegin();
        if (field.type == .Stop) break;
        const start = reader.pos;
        try reader.skip(field.type);
        const payload = bytes[start..reader.pos];
        const stats_id: i16 = if (kind == .v1) 5 else 8;
        if (kind != .page and field.id == stats_id and !accepts(policy, field.type, payload)) continue;
        if (kind == .page and field.id == 4 and compressed != null) continue;
        const replacement = if (kind == .page and field.id == 3) compressed else null;
        try tag(out, field.type, field.id, &previous, replacement);
        if (replacement != null) continue;
        if (kind == .page and policy != .trust and field.type == .Struct and (field.id == 5 or field.id == 8)) {
            try writeStruct(out, payload, if (field.id == 5) .v1 else .v2, null, policy);
        } else {
            try out.write(payload);
        }
    }
    try out.write(&.{0});
}

fn accepts(policy: Policy, field_type: thrift.Type, bytes: []const u8) bool {
    switch (policy) {
        .trust => return true,
        .absent => return false,
        .equal_only => {},
    }
    if (field_type != .Struct) return false;
    var reader = thrift.Reader.init(bytes);
    const stats = schema.Statistics.read(&reader) catch return false;
    if (stats.min_value != null and stats.max_value != null) return policy.accepts(stats.min_value, stats.max_value);
    return policy.accepts(stats.min, stats.max);
}

fn tag(out: anytype, t: thrift.Type, id: i16, previous: *i16, replacement: ?i32) !void {
    // Compact field tag <=4 bytes, replacement i32 <=5 bytes. This buffer never grows or allocates.
    var bytes: [9]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&bytes);
    var w = thrift.Writer.init(fixed.allocator());
    w.buffer.items = bytes[0..0];
    w.buffer.capacity = bytes.len;
    const delta = @as(i32, id) - @as(i32, previous.*);
    if (delta > 0 and delta <= 15) {
        try w.writeByte((@as(u8, @intCast(delta)) << 4) | @backingInt(t));
    } else {
        try w.writeByte(@backingInt(t));
        try w.writeZigZag(id);
    }
    if (replacement) |n| try w.writeZigZag(n);
    try out.write(w.bytes());
    previous.* = id;
}
