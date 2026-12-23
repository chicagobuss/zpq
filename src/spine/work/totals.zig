//! What is kept to answer an aggregate, and its rules: what a sum of NULLs is, when a decimal sum is too large, how
//! doubles are added up.
//!
//! Each kind says what it adds up (`Arg`), how it takes in one value, a block of values or another total of its kind,
//! and what it has come to. None depends on the order of its values. A grouping has them in its groups' records and a
//! window has one per partition, so neither knows any of these rules.

const std = @import("std");
const c = @import("../contract.zig");
const dec_sum = @import("../../core/dec_sum.zig");
const exact = @import("exact.zig");
const rows = @import("rows.zig");
const Allocator = std.mem.Allocator;

pub const Keep = @FieldType(c.Total, "keep");

pub fn Of(comptime keep: Keep) type {
    return switch (keep) {
        .count => Count,
        .int => Int,
        .wide => Wide,
        .double => Double,
    };
}

/// All rows, or those with a value.
pub const Count = struct {
    n: u64 = 0,

    pub const Arg = void;
    pub fn add(t: *Count, _: Allocator, _: void) !void {
        t.n += 1;
    }
    pub fn addAll(t: *Count, _: Allocator, values: []const void) !void {
        t.n += values.len;
    }
    pub fn merge(t: *Count, _: Allocator, more: *const Count) !void {
        t.n += more.n;
    }
    pub fn value(t: Count) !?rows.Value {
        return .{ .int = @intCast(t.n) };
    }
};

pub const Int = struct {
    /// Twice the sum, plus one if there were any values. A sum of as many integers as there can be rows leaves room for
    /// that, and a group's total stays small.
    twice: i128 align(8) = 0,

    pub const Arg = i64;
    pub fn add(t: *Int, _: Allocator, x: i64) !void {
        t.twice = t.twice + 2 * @as(i128, x) | 1;
    }
    pub fn addAll(t: *Int, _: Allocator, values: []const i64) !void {
        std.debug.assert(values.len <= rows.block);
        // Halves of so few can't overflow, and several of them are added in one instruction.
        var low: u64 = 0;
        var high: i64 = 0;
        for (values) |x| {
            low += @as(u32, @truncate(@as(u64, @bitCast(x))));
            high += x >> 32;
        }
        const sum = (@as(i128, high) << 32) + low;
        t.twice = t.twice + 2 * sum | @intFromBool(values.len > 0);
    }
    pub fn merge(t: *Int, _: Allocator, more: *const Int) !void {
        const any = (t.twice | more.twice) & 1;
        t.twice = (t.twice & ~@as(i128, 1)) + (more.twice & ~@as(i128, 1)) | any;
    }
    pub fn value(t: Int) !?rows.Value {
        return if (t.twice & 1 == 0) null else .{ .wide = t.twice >> 1 };
    }
};

/// Of decimals. Only the whole sum has to fit in 38 digits.
pub const Wide = struct {
    sum: dec_sum.DecSum align(8) = .{},

    pub const Arg = i128;
    pub fn add(t: *Wide, _: Allocator, x: i128) !void {
        t.addMany(x, 1);
    }
    pub fn addAll(t: *Wide, _: Allocator, values: []const i128) !void {
        for (values) |x| t.addMany(x, 1);
    }
    pub fn merge(t: *Wide, _: Allocator, more: *const Wide) !void {
        t.addMany(more.sum.get(), more.sum.n);
    }
    pub fn value(t: Wide) !?rows.Value {
        return if (try t.sum.result()) |sum| .{ .wide = sum } else null;
    }
    fn addMany(t: *Wide, x: i192, n: u64) void {
        var sum = t.sum;
        sum.add(x, n);
        t.sum = sum;
    }
};

pub const Double = struct {
    sum: exact.Sum = .{},

    pub const Arg = f64;
    pub fn deinit(t: *Double, a: Allocator) void {
        t.sum.deinit(a);
    }
    pub fn add(t: *Double, a: Allocator, x: f64) !void {
        try t.sum.add(a, x);
    }
    pub fn addAll(t: *Double, a: Allocator, values: []const f64) !void {
        try t.sum.addAll(a, values);
    }
    pub fn merge(t: *Double, a: Allocator, more: *const Double) !void {
        try t.sum.merge(a, more.sum);
    }
    pub fn value(t: Double) !?rows.Value {
        return if (t.sum.value()) |sum| .{ .double = sum } else null;
    }
};

/// The sum of one set of rows.
pub const Sum = union(enum) {
    int: Int,
    wide: Wide,
    double: Double,

    pub fn init(lane: c.Lane) error{UnsupportedAggregate}!Sum {
        return switch (lane) {
            .int => .{ .int = .{} },
            .wide => .{ .wide = .{} },
            .double => .{ .double = .{} },
            .boolean, .bytes => error.UnsupportedAggregate,
        };
    }

    pub fn deinit(s: *Sum, a: Allocator) void {
        if (s.* == .double) s.double.deinit(a);
    }

    pub fn add(s: *Sum, a: Allocator, value: ?rows.Value) !void {
        const x = value orelse return;
        switch (s.*) {
            inline else => |*total, tag| try total.add(a, @field(x, @tagName(tag))),
        }
    }

    pub fn finish(s: Sum) !?rows.Value {
        return switch (s) {
            inline else => |total| total.value(),
        };
    }
};
