//! Numbers and bytes on their way from one program to another. Whoever reads them has checked that they are what was
//! sent. Still nothing in them may lead out of them, so lengths are looked at again.

const std = @import("std");
const c = @import("../contract.zig");
const Allocator = std.mem.Allocator;

pub const Out = struct {
    a: Allocator,
    bytes: std.ArrayList(u8) = .empty,

    pub fn raw(out: *Out, some: []const u8) !void {
        try out.bytes.appendSlice(out.a, some);
    }
    pub fn text(out: *Out, some: []const u8) !void {
        try out.word(some.len);
        try out.raw(some);
    }
    pub fn word(out: *Out, x: u64) !void {
        try out.raw(std.mem.asBytes(&std.mem.nativeToLittle(u64, x)));
    }

    /// Numbers that are often close to each other, or small.
    pub fn column(out: *Out, all: []const u64) !void {
        var least: u64 = std.math.maxInt(u64);
        var most: u64 = 0;
        for (all) |x| {
            least = @min(least, x);
            most = @max(most, x);
        }
        const width: u8 = @intCast((64 - @clz(most - least) + 7) / 8);
        try out.word(least);
        try out.raw(&.{width});
        const to = try out.bytes.addManyAsSlice(out.a, all.len * width);
        for (all, 0..) |x, i| {
            const less = std.mem.nativeToLittle(u64, x - least);
            @memcpy(to[i * width ..][0..width], std.mem.asBytes(&less)[0..width]);
        }
    }
};

pub const In = struct {
    left: []const u8,
    /// For what has to lie somewhere until the block is through.
    brief: Allocator,
    /// Which part of the input the groups come from. All of its rows come after those of the parts before it.
    share: u32,

    pub fn raw(in: *In, n: usize) ![]const u8 {
        if (n > in.left.len) return error.DamagedGroups;
        defer in.left = in.left[n..];
        return in.left[0..n];
    }
    pub fn text(in: *In, len: u64) !c.Text {
        return in.raw(std.math.cast(usize, len) orelse return error.DamagedGroups);
    }
    /// Of things that take at least a byte each.
    pub fn count(in: *In) !usize {
        const n = try in.word();
        return if (n > in.left.len) error.DamagedGroups else @intCast(n);
    }
    pub fn word(in: *In) !u64 {
        return std.mem.readInt(u64, (try in.raw(8))[0..8], .little);
    }
    pub fn column(in: *In, n: usize) ![]u64 {
        const least = try in.word();
        const width = (try in.raw(1))[0];
        if (width > 8) return error.DamagedGroups;
        const from = try in.raw(n * width);
        const all = try in.brief.alloc(u64, n);
        for (all, 0..) |*x, i| {
            var less: u64 = 0;
            @memcpy(std.mem.asBytes(&less)[0..width], from[i * width ..][0..width]);
            x.* = std.math.add(u64, least, std.mem.littleToNative(u64, less)) catch return error.DamagedGroups;
        }
        return all;
    }

    /// So many bits of a segment's number say which share it is of.
    const share_bits = 24;

    /// Where a row of a share stands among those of all.
    pub fn position(in: *const In, segment: u64, row: u64) !c.Position {
        // No row, wherever.
        if (segment == std.math.maxInt(u64)) return .{ .segment = segment, .row = row };
        if (segment >> (64 - share_bits) != 0 or in.share >> share_bits != 0) return error.TooManySegments;
        return .{ .segment = @as(u64, in.share) << (64 - share_bits) | segment, .row = row };
    }
};

/// Small numbers of either sign as small ones.
pub fn zigzag(comptime T: type, x: T) @Int(.unsigned, @bitSizeOf(T)) {
    return @bitCast((x << 1) ^ (x >> (@bitSizeOf(T) - 1)));
}
pub fn unzigzag(comptime T: type, x: @Int(.unsigned, @bitSizeOf(T))) T {
    return @as(T, @bitCast(x >> 1)) ^ -%@as(T, @bitCast(x & 1));
}
