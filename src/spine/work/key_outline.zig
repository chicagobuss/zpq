//! What a reader is told about the keys in a join's table, so that it leaves out what can't have a partner. It asks about
//! the values between two bounds, which a table can't answer. Few keys are listed in order. Of many whole numbers it is
//! known roughly where they are, and of many texts between which two they lie.
const std = @import("std");
const C = @import("../contract.zig");
const K = @import("keys.zig");
const R = @import("rows.zig");
const Table = @import("key_table.zig").Table;
const Allocator = std.mem.Allocator;

pub const Outline = struct {
    keys: C.Column,
    of: union(enum) { numbers: Cells, texts: []Ends },
    list: C.Plain = .{ .int = &.{} },

    /// So many are sorted before other workers would have started.
    const few = 1 << 14;

    /// Null if a reader can't be told anything about such keys. `bounds` are there if they are whole numbers.
    pub fn init(allocator: Allocator, keys: []const C.Column, bounds: ?K.Bounds, workers: usize) !?Outline {
        if (bounds) |all| return .{ .keys = keys[0], .of = .{ .numbers = try .init(allocator, all) } };
        if (keys.len != 1 or keys[0].data != .bytes) return null;
        const ends = try allocator.alloc(Ends, workers);
        @memset(ends, .{});
        return .{ .keys = keys[0], .of = .{ .texts = ends } };
    }

    pub fn deinit(o: *Outline, allocator: Allocator) void {
        switch (o.of) {
            .numbers => |cells| allocator.free(cells.words),
            .texts => |ends| allocator.free(ends),
        }
        switch (o.list) {
            inline else => |list| allocator.free(list),
        }
        o.* = undefined;
    }

    /// The first round.
    pub fn clear(o: *const Outline, share: K.Share) void {
        switch (o.of) {
            .numbers => |cells| {
                const from, const to = share.part(cells.words.len);
                @memset(cells.words[from..to], 0);
            },
            .texts => {},
        }
    }

    /// The second round: each worker adds the keys of its share of the rows.
    pub fn add(o: *const Outline, share: K.Share) void {
        switch (o.of) {
            .numbers => |cells| K.setBits(cells.words, cells.lo, cells.shift, o.keys, share),
            .texts => |ends| ends[share.n] = .of(o.keys, share),
        }
    }

    /// Once `table` and `rows` are filled.
    pub fn finish(o: *Outline, allocator: Allocator, table: *const Table, rows: *const K.Rows) !C.KeySet {
        const different = table.different();
        switch (o.of) {
            .numbers => |cells| {
                if (different > few) return .{ .membership = .{ .dense = .{ .base = cells.lo, .bits = cells.words, .shift = cells.shift } } };
                const sorted = try o.inOrder(.int, std.sort.asc(i64), allocator, different, table, rows);
                return .{ .membership = .{ .sorted = sorted } };
            },
            .texts => |ends| {
                if (different > few) {
                    var all: Ends = .{};
                    for (ends) |each| all = all.with(each);
                    return .{ .range = .{ .bytes = .{ .lower = all.lo, .upper = all.hi } } };
                }
                return .{ .keys = .{ .bytes = try o.inOrder(.bytes, C.textBefore, allocator, different, table, rows) } };
            },
        }
    }

    fn inOrder(
        o: *Outline,
        comptime lane: C.Lane,
        comptime before: fn (void, R.Of(lane), R.Of(lane)) bool,
        allocator: Allocator,
        different: usize,
        table: *const Table,
        rows: *const K.Rows,
    ) ![]const R.Of(lane) {
        const list = try allocator.alloc(R.Of(lane), different);
        o.list = @unionInit(C.Plain, @tagName(lane), list);
        const values = @field(o.keys.data, @tagName(lane));
        var held = table.held(rows);
        for (list) |*key| key.* = values[held.next().?];
        std.debug.assert(held.next() == null);
        std.mem.sortUnstable(R.Of(lane), list, {}, before);
        return list;
    }
};

/// Bits of which each stands for as many values as it takes to need few of them.
const Cells = struct {
    lo: i64,
    shift: u6,
    words: []u64,

    /// There are two or more for each key, so that most stay empty, and never fewer than this.
    const fewest = 1 << 16;

    fn init(allocator: Allocator, bounds: K.Bounds) !Cells {
        const last: u64 = @bitCast(bounds.hi -% bounds.lo);
        const cells = std.math.ceilPowerOfTwoAssert(u64, @max(fewest, 2 * @as(u64, bounds.rows)));
        const shift: u6 = @intCast((64 - @as(u7, @clz(last))) -| std.math.log2_int(u64, cells));
        return .{ .lo = bounds.lo, .shift = shift, .words = try allocator.alloc(u64, @intCast((last >> shift) / 64 + 1)) };
    }
};

/// The first and the last text.
const Ends = struct {
    lo: ?C.Text = null,
    hi: ?C.Text = null,

    fn of(keys: C.Column, share: K.Share) Ends {
        const texts = keys.data.bytes;
        const from, const to = share.part(texts.len);
        var ends: Ends = .{};
        for (texts[from..to], from..) |text, row| {
            if (R.valid(keys.valid, row)) ends = ends.with(.{ .lo = text, .hi = text });
        }
        return ends;
    }

    fn with(a: Ends, b: Ends) Ends {
        const b_lo = b.lo orelse return a;
        const b_hi = b.hi.?;
        const a_lo = a.lo orelse return b;
        const a_hi = a.hi.?;
        return .{
            .lo = if (C.textBefore({}, b_lo, a_lo)) b_lo else a_lo,
            .hi = if (C.textBefore({}, a_hi, b_hi)) b_hi else a_hi,
        };
    }
};

test "key outline: few keys are listed, and of many no reader leaves one out" {
    const t = std.testing;
    var arena_state: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // Each value comes twice. The last row has none.
    for ([_]usize{ 100, Outline.few + 1 }) |different| for ([_]i64{ 1_000_003, std.math.maxInt(i64) / Outline.few }) |step| {
        const len = 2 * different + 1;
        const valid = try a.alloc(u64, len / 64 + 1);
        @memset(valid, ~@as(u64, 0));
        valid[(len - 1) / 64] &= ~(@as(u64, 1) << @truncate(len - 1));
        const numbers = try a.alloc(i64, len);
        const texts = try a.alloc(C.Text, len);
        for (numbers, texts, 0..) |*number, *text, row| {
            const key = row * 7919 % different;
            number.* = @as(i64, @intCast(key)) * step - 5;
            text.* = try std.fmt.allocPrint(a, "{d:0>8}", .{key + 10});
        }
        texts[len - 1] = "";
        for ([_]C.Column{
            .{ .valid = valid, .data = .{ .int = numbers } },
            .{ .valid = valid, .data = .{ .bytes = texts } },
        }) |keys| {
            const whole = keys.data == .int;
            const workers = 3;
            var table: Table = try .init(a, &.{keys}, len, workers);
            var outline = (try Outline.init(a, &.{keys}, if (whole) .of(numbers, valid, 0, len) else null, workers)).?;
            for (0..5) |round| for (0..workers) |n| {
                const share: K.Share = .{ .n = n, .of = workers };
                switch (round) {
                    0 => table.clear(share),
                    1 => outline.clear(share),
                    2 => table.insert(share),
                    3 => outline.add(share),
                    else => table.count(share),
                }
            };
            // By their first rows, which is what the slots hold until the keys are numbered.
            const set = try outline.finish(a, &table, &.{});
            if (!whole) switch (set) {
                .keys => |list| {
                    try t.expectEqual(100, list.bytes.len);
                    for (list.bytes, 10..) |text, key| try t.expectEqual(key, std.fmt.parseInt(usize, text, 10));
                },
                .range => |range| {
                    try t.expect(different > Outline.few);
                    try t.expectEqualStrings("00000010", range.bytes.lower.?);
                    try t.expectEqual(different + 9, std.fmt.parseInt(usize, range.bytes.upper.?, 10));
                },
                else => return error.TestUnexpectedResult,
            } else {
                const members = set.membership;
                try t.expectEqual(different == 100, members == .sorted);
                for (numbers[0 .. len - 1]) |key| {
                    try t.expect(members.mayContain(key, key));
                    try t.expect(members.mayContain(key -| 2, key));
                    try t.expect(members.mayContain(key, key +| 2));
                    // From halfway to the next one on, so in the cell of neither.
                    const between = key +| @divTrunc(step, 2);
                    try t.expect(!members.mayContain(between, between +| @divTrunc(step, 8)));
                }
                try t.expect(!members.mayContain(std.math.minInt(i64), -6));
            }
        }
    };
}
