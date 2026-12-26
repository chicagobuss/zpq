//! Some rows of one column, in the form they come in: what a loop gets to see of a column.
//!
//! A reader hands a column on as values or as the codes of a dictionary. A filter may have left out rows, and some may
//! be NULL. What such a lane holds can be anything, a code among it that no dictionary has. So there are four forms:
//!
//!                 every row has one, side by side     with gaps
//!     values      plain                               some_plain
//!     codes       coded                               some_coded
//!
//! Only a form without gaps has a slice with all the rows. The others hand them out one by one, NULL where nobody may
//! look. A loop that is quick with one form switches over all of them and has no `else`, so it can't forget one, nor be
//! handed another that it was never written for. A loop that does the same with each has `at`.
//!
//! What only works with codes asks for them first, tile by tile (`Codes.of`), and has to say what it does without.
const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");

/// `T` is what the values are. `void` is for those who only want to know which rows have one.
pub fn Block(comptime T: type) type {
    const lane = switch (T) {
        void => null,
        bool => "boolean",
        i64 => "int",
        i128 => "wide",
        f64 => "double",
        c.Text => "bytes",
        else => comptime unreachable,
    };
    return union(enum) {
        plain: All(T),
        some_plain: Some(T),
        coded: Decoded(T, All(u32)),
        some_coded: Decoded(T, Some(u32)),

        /// Row `i` is the one that `lanes` has there.
        pub fn of(column: c.Column, lanes: rows.Lanes) @This() {
            if (T != void) if (Codes.of(column)) |codes| {
                const values = @field(codes.dictionary.values, lane);
                return switch (codes.block(lanes)) {
                    .all => |all| .{ .coded = .{ .codes = all, .values = values } },
                    .some => |some| .{ .some_coded = .{ .codes = some, .values = values } },
                };
            };
            const of_lanes = if (T == void) nothing(lanes) else @field(column.data, lane);
            return switch (Rows(T).of(of_lanes, column.valid, lanes)) {
                .all => |all| .{ .plain = all },
                .some => |some| .{ .some_plain = some },
            };
        }
    };
}

/// A column that comes as codes.
pub const Codes = struct {
    dictionary: c.Dictionary,
    valid: []const u64,

    /// Null if it comes as values.
    pub fn of(column: c.Column) ?Codes {
        if (column.data != .dictionary) return null;
        return .{ .dictionary = column.data.dictionary, .valid = column.valid };
    }

    pub fn block(codes: Codes, lanes: rows.Lanes) Rows(u32) {
        return .of(codes.dictionary.codes, codes.valid, lanes);
    }

    /// How many values the dictionary has.
    pub fn len(codes: Codes) usize {
        return switch (codes.dictionary.values) {
            inline else => |values| values.len,
        };
    }

    /// Each row's code, and the place after the last one for NULL.
    pub fn places(codes: Codes, lanes: rows.Lanes, buffer: *[rows.block]u32) []const u32 {
        switch (codes.block(lanes)) {
            .all => |all| return all.each,
            .some => |some| {
                const none: u32 = @intCast(codes.len());
                const all = buffer[0..lanes.each.len];
                for (all, 0..) |*place, i| place.* = some.at(i) orelse none;
                return all;
            },
        }
    }
};

fn Rows(comptime T: type) type {
    return union(enum) {
        all: All(T),
        some: Some(T),

        fn of(of_lanes: []const T, valid: []const u64, lanes: rows.Lanes) @This() {
            const each = lanes.each;
            if (lanes.run and valid.len == 0) return .{ .all = .{ .each = of_lanes[each[0]..][0..each.len] } };
            return .{ .some = .{ .of_lanes = of_lanes, .lanes = each, .valid = valid } };
        }
    };
}

fn All(comptime T: type) type {
    return struct {
        each: []const T,

        pub inline fn at(all: @This(), i: usize) ?T {
            return all.each[i];
        }

        /// The values that are there, side by side: in `buffer`, unless they are already.
        pub fn present(all: @This(), _: *[rows.block]T) []const T {
            return all.each;
        }
    };
}

fn Some(comptime T: type) type {
    return struct {
        of_lanes: []const T,
        lanes: []const u32,
        valid: []const u64,

        pub inline fn at(some: @This(), i: usize) ?T {
            const lane = some.lanes[i];
            return if (c.isSet(some.valid, lane)) some.of_lanes[lane] else null;
        }

        pub fn present(some: @This(), buffer: *[rows.block]T) []const T {
            if (some.valid.len == 0) {
                for (buffer[0..some.lanes.len], some.lanes) |*to, lane| rows.move(T, to, &some.of_lanes[lane]);
                return buffer[0..some.lanes.len];
            }
            // Which rows have a value is hard to foresee, so each writes one, and the next one goes over it if it was none.
            var n: usize = 0;
            for (some.lanes) |lane| {
                rows.move(T, &buffer[n], &some.of_lanes[lane]);
                n += @intFromBool(c.isSet(some.valid, lane));
            }
            return buffer[0..n];
        }

        /// All of them side by side if no row lies in between. Where one is NULL there is some value or other, for a
        /// loop that is quicker if it needn't ask.
        pub fn loaded(some: @This()) ?[]const T {
            if (T == u32) @compileError("a row without a value may have a code that no dictionary has");
            const n = some.lanes.len;
            if (some.lanes[n - 1] - some.lanes[0] != n - 1) return null;
            return some.of_lanes[some.lanes[0]..][0..n];
        }
    };
}

fn Decoded(comptime T: type, comptime Of: type) type {
    return struct {
        codes: Of,
        /// By code.
        values: []const T,

        pub inline fn at(d: @This(), i: usize) ?T {
            return d.values[d.codes.at(i) orelse return null];
        }

        pub fn present(d: @This(), buffer: *[rows.block]T) []const T {
            if (Of == Some(u32) and d.codes.valid.len == 0) {
                const n = d.codes.lanes.len;
                for (buffer[0..n], d.codes.lanes) |*to, lane| rows.move(T, to, &d.values[d.codes.of_lanes[lane]]);
                return buffer[0..n];
            }
            var room: [rows.block]u32 = undefined;
            const codes = d.codes.present(&room);
            for (buffer[0..codes.len], codes) |*to, code| rows.move(T, to, &d.values[code]);
            return buffer[0..codes.len];
        }
    };
}

/// As many as there can be lanes up to the last one. They take no room.
fn nothing(lanes: rows.Lanes) []const void {
    const none: [*]const void = &.{};
    return none[0 .. @as(usize, lanes.each[lanes.each.len - 1]) + 1];
}

test "block: each form has the same rows, and what lies in between is never looked at" {
    const t = std.testing;
    const bad = std.math.maxInt(u32);
    const values: c.Plain = .{ .int = &.{ 9, 7, 8 } };
    const plain: c.Column = .{ .data = .{ .int = &.{ 7, 8, 7, 9 } } };
    const coded: c.Column = .{ .data = .{ .dictionary = .{ .values = values, .codes = &.{ 1, 2, 1, 0 } } } };
    var left_out = coded;
    left_out.data.dictionary.codes = &.{ 1, bad, 1, 0 };
    var with_null = left_out;
    with_null.valid = &.{0b1101};

    try t.expectEqualSlices(i64, &.{ 8, 7, 9 }, Block(i64).of(plain, .of(&.{ 1, 2, 3 })).plain.each);
    try t.expectEqualSlices(u32, &.{ 2, 1, 0 }, Block(i64).of(coded, .of(&.{ 1, 2, 3 })).coded.codes.each);
    try t.expect(Block(i64).of(left_out, .of(&.{ 0, 2, 3 })) == .some_coded);
    try t.expect(Block(i64).of(plain, .of(&.{ 0, 2, 3 })) == .some_plain);
    try t.expect(Codes.of(plain) == null);
    var hole = plain;
    hole.valid = &.{0b1011};
    try t.expectEqualSlices(i64, &.{ 8, 7, 9 }, Block(i64).of(hole, .of(&.{ 1, 2, 3 })).some_plain.loaded().?);
    try t.expect(Block(i64).of(hole, .of(&.{ 1, 3 })).some_plain.loaded() == null);

    for ([_]struct { c.Column, []const u32, []const ?i64 }{
        .{ plain, &.{ 0, 1, 2, 3 }, &.{ 7, 8, 7, 9 } },
        .{ coded, &.{ 0, 1, 2, 3 }, &.{ 7, 8, 7, 9 } },
        .{ plain, &.{ 1, 3 }, &.{ 8, 9 } },
        .{ left_out, &.{ 0, 2, 3 }, &.{ 7, 7, 9 } },
        .{ with_null, &.{ 0, 1, 2 }, &.{ 7, null, 7 } },
        .{ with_null, &.{ 1, 3 }, &.{ null, 9 } },
    }) |case| {
        const column, const lanes, const wanted = case;
        var there: [4]i64 = undefined;
        var n: usize = 0;
        for (wanted) |x| if (x) |value| {
            there[n] = value;
            n += 1;
        };
        switch (Block(i64).of(column, .of(lanes))) {
            inline else => |b| {
                for (wanted, 0..) |x, i| try t.expectEqual(x, b.at(i));
                var room: [rows.block]i64 = undefined;
                try t.expectEqualSlices(i64, there[0..n], b.present(&room));
            },
        }
        switch (Block(void).of(column, .of(lanes))) {
            inline else => |b| for (wanted, 0..) |x, i| try t.expectEqual(x != null, b.at(i) != null),
        }
    }
}
