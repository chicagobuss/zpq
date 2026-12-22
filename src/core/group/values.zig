//! A key's number by its value. The reader gives a key as codes into its chunk's dictionary wherever it can. Where a
//! filter leaves few rows of a row group, or skips pages of it, it reads just those rows and gives their values, and
//! each is looked up here.
const std = @import("std");
const blocking = @import("../blocking.zig");

/// One key's, for all workers: the first that needs it makes it, and the others wait for that.
pub const Values = struct {
    lock: std.Io.Mutex = .init,
    mem: []u32 = &.{},

    /// What it holds for so many values.
    pub fn bytes(values: usize) usize {
        return (placesFor(values) + values + 1) * @sizeOf(u32);
    }
    /// At most half are taken.
    fn placesFor(values: usize) usize {
        return std.math.ceilPowerOfTwoAssert(usize, @max(8, values * 2));
    }

    /// `values` by number, the same in every call.
    pub fn find(x: *Values, gpa: std.mem.Allocator, values: []const u64) !Found {
        x.lock.lockUncancelable(blocking.io);
        defer x.lock.unlock(blocking.io);
        const n = placesFor(values.len);
        if (x.mem.len == 0) {
            const mem = try gpa.alloc(u32, bytes(values.len) / @sizeOf(u32));
            const places = mem[0..n];
            @memset(places, 0);
            for (values, 1..) |v, next| {
                var at = home(v, n);
                while (places[at] != 0) at = (at + 1) & (n - 1);
                places[at] = @intCast(next);
            }
            for (mem[n..], 0..) |*m, i| m.* = @intCast(i);
            x.mem = mem;
        }
        return .{ .places = x.mem[0..n], .values = values, .same = x.mem[n..] };
    }
    pub fn deinit(x: *Values, gpa: std.mem.Allocator) void {
        gpa.free(x.mem);
        x.* = undefined;
    }

    fn home(v: u64, places: usize) usize {
        return @intCast(v *% 0x9e3779b97f4a7c15 >> @intCast(64 - @as(u7, @ctz(places))));
    }
};

pub const Found = struct {
    /// Each a number and one more, or 0: a value lies where its hash says or in one of the places after.
    places: []const u32,
    values: []const u64,
    /// Every number and that of NULL, each at its own place: the translation of codes that are numbers already.
    same: []const u32,

    pub inline fn number(f: *const Found, v: u64) ?u32 {
        var at = Values.home(v, f.places.len);
        while (f.places[at] != 0) : (at = (at + 1) & (f.places.len - 1)) {
            const x = f.places[at] - 1;
            if (f.values[x] == v) return x;
        }
        return null;
    }
};

test "a value has the number of its place in the list, and one not listed has none" {
    const gpa = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(3);
    const r = prng.random();
    for ([_]usize{ 0, 1, 3, 4, 5, 100, 5000 }) |n| for ([_]u6{ 0, 7, 40 }) |shift| {
        const values = try gpa.alloc(u64, n);
        defer gpa.free(values);
        // Far apart, or neighbours in their upper bits alone.
        for (values, 0..) |*v, i| v.* = @as(u64, i * 2 + 1) << shift;
        r.shuffle(u64, values);
        var x: Values = .{};
        defer x.deinit(gpa);
        const f = try x.find(gpa, values);
        try std.testing.expectEqual(Values.bytes(n), x.mem.len * @sizeOf(u32));
        try std.testing.expectEqual(f.places.ptr, (try x.find(gpa, values)).places.ptr);
        for (values, 0..) |v, i| try std.testing.expectEqual(@as(u32, @intCast(i)), f.number(v).?);
        for (0..n + 1) |i| try std.testing.expectEqual(null, f.number(@as(u64, i * 2) << shift));
        for (f.same, 0..) |s, i| try std.testing.expectEqual(i, s);
        try std.testing.expectEqual(n + 1, f.same.len);
    };
}
