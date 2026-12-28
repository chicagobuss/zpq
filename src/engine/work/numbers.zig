//! Which whole numbers of a span have come: a bit for each, that all workers have in common. A group that is nothing but
//! such a key needs no more than that. So one that came in a row group of any worker is known to all, and at the end
//! there is nothing to put together.
//!
//! The span is what the footers say, and they can be incorrect. A number that has no bit is left to the caller, as is
//! NULL. Whether one has a bit depends on nothing but the number, so none is ever in both places.
const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const block = @import("block.zig");
const Block = block.Block;
const PerEntry = @import("../per_entry.zig").PerEntry;
const Near = @import("distinct.zig").Near;
const Allocator = std.mem.Allocator;

pub const Numbers = struct {
    near: Near,
    words: []std.atomic.Value(u64),

    /// So many words are a piece of what is handed out: a few tiles, if all their numbers are there.
    pub const at_once = 8 * c.Lease.most_rows / 64;

    /// Null if that would take more than `most_bytes`.
    pub fn init(a: Allocator, within: c.KeysPlan.Span, most_bytes: usize) !?Numbers {
        const near = Near.of(within, most_bytes) orelse return null;
        const words = try a.alloc(std.atomic.Value(u64), near.words());
        @memset(words, .init(0));
        return .{ .near = near, .words = words };
    }

    pub fn deinit(numbers: *Numbers, a: Allocator) void {
        a.free(numbers.words);
        numbers.* = undefined;
    }

    /// Take the numbers of a tile's rows. Those rows that have none with a bit are set in `left`, which was empty, and it
    /// returns whether there are any.
    pub fn take(numbers: *const Numbers, column: c.Column, input: c.Tile, left: []u64) bool {
        return numbers.each(false, column, input, left).?;
    }

    /// The entries of a dictionary whose numbers have been taken.
    pub const Taken = PerEntry(bool);

    /// The same for a column that comes as codes. A row whose entry has been taken needs no look at its number.
    pub fn takeCodes(numbers: *const Numbers, taken: *const Taken, codes: block.Codes, input: c.Tile, left: []u64) bool {
        const values = codes.dictionary.values.int;
        var any = false;
        var from: usize = 0;
        var lanes_buffer: [rows.block]u32 = undefined;
        var buffer: [rows.block]u32 = undefined;
        while (rows.nextBlock(input, &from, &lanes_buffer)) |lanes| for (codes.places(lanes, &buffer), lanes.each) |place, lane| {
            if (taken.of[place]) continue;
            if (place < values.len and numbers.set(values[place])) {
                taken.of[place] = true;
                continue;
            }
            left[lane / 64] |= @as(u64, 1) << @truncate(lane);
            any = true;
        };
        return any;
    }

    /// The same without taking any. Null if one that has a bit hasn't come yet.
    pub fn ask(numbers: *const Numbers, column: c.Column, input: c.Tile, left: []u64) ?bool {
        return numbers.each(true, column, input, left);
    }

    /// Take this number, or return false if it has no bit.
    pub inline fn set(numbers: *const Numbers, x: i64) bool {
        const at = numbers.near.bitOf(x) orelse return false;
        numbers.add(@intCast(at / 64), @as(u64, 1) << @truncate(at));
        return true;
    }

    inline fn add(numbers: *const Numbers, at: usize, bits: u64) void {
        const word = &numbers.words[at];
        // Most are there soon. To write to a word that others read takes it out of their caches.
        if (word.load(.monotonic) & bits != bits) _ = word.fetchOr(bits, .monotonic);
    }

    /// The same without taking it. Null if it has a bit but hasn't come yet.
    inline fn has(numbers: *const Numbers, x: i64) ?bool {
        const at = numbers.near.bitOf(x) orelse return false;
        return if (numbers.words[@intCast(at / 64)].load(.monotonic) >> @truncate(at) & 1 != 0) true else null;
    }

    fn each(numbers: *const Numbers, comptime asks: bool, column: c.Column, input: c.Tile, left: []u64) ?bool {
        var any = false;
        var from: usize = 0;
        var buffer: [rows.block]u32 = undefined;
        // Those of one word that come after each other, as in a sorted file, are added at once.
        var word: usize = 0;
        var bits: u64 = 0;
        while (rows.nextBlock(input, &from, &buffer)) |lanes| switch (Block(i64).of(column, lanes)) {
            inline else => |some| for (lanes.each, 0..) |lane, i| {
                if (some.at(i)) |x| if (asks) {
                    if (numbers.has(x) orelse return null) continue;
                } else if (numbers.near.bitOf(x)) |at| {
                    if (at / 64 != word) {
                        numbers.add(word, bits);
                        word, bits = .{ @intCast(at / 64), 0 };
                    }
                    bits |= @as(u64, 1) << @truncate(at);
                    continue;
                };
                left[lane / 64] |= @as(u64, 1) << @truncate(lane);
                any = true;
            },
        };
        if (!asks) numbers.add(word, bits);
        return any;
    }

    /// How many have come. Only once no more do, and so is `list`.
    pub fn count(numbers: *const Numbers) usize {
        var n: usize = 0;
        for (numbers.words) |*word| n += @popCount(word.raw);
        return n;
    }

    pub fn pieces(numbers: *const Numbers) usize {
        return std.math.divCeil(usize, numbers.words.len, at_once) catch unreachable;
    }

    /// The bits of piece `n`.
    pub fn piece(numbers: *const Numbers, n: usize) Bits {
        return .{ .from = n * at_once * 64, .end = @min((n + 1) * at_once, numbers.words.len) * 64 };
    }
    pub const Bits = struct { from: usize = 0, end: usize = 0 };

    /// The next numbers that have come, as many as there are in `bits` or fit into `to`. Those are no longer in `bits`.
    pub fn list(numbers: *const Numbers, bits: *Bits, to: []i64) []i64 {
        var n: usize = 0;
        while (bits.from < bits.end and n < to.len) {
            const at = bits.from / 64;
            var left = numbers.words[at].raw & ~@as(u64, 0) << @truncate(bits.from);
            const some = to[n..][0..@min(@popCount(left), to.len - n)];
            for (some) |*x| {
                x.* = numbers.near.valueAt(at, @intCast(@ctz(left)));
                left &= left - 1;
            }
            n += some.len;
            bits.from = at * 64 + @ctz(left);
        }
        return to[0..n];
    }
};

test "numbers: each is either a bit or left over, and comes out once" {
    const t = std.testing;
    const max, const min = .{ std.math.maxInt(i64), std.math.minInt(i64) };
    for ([_]c.KeysPlan.Span{
        .{ .lo = -70, .hi = 200 },
        .{ .lo = min, .hi = min + 100 },
        .{ .lo = max - 63, .hi = max },
        .{ .lo = 5, .hi = 5 },
    }) |span| {
        var numbers = (try Numbers.init(t.allocator, span, 64)).?;
        defer numbers.deinit(t.allocator);
        const some = [_]i64{ span.lo, span.hi, span.lo +| 3, span.lo, span.hi -% 1, span.hi +% 1, span.lo -% 1, 0, min, max };
        // The last ones are left out, and one is NULL.
        const valid: u64 = ~(@as(u64, 1) << 2);
        const input: c.Tile = .{ .columns = &.{}, .len = some.len, .keep = &.{0b11_1111_0111} };
        const column: c.Column = .{ .valid = &.{valid}, .data = .{ .int = &some } };
        var left: [1]u64 = .{0};
        try t.expectEqual(null, numbers.ask(column, input, &left));
        left = .{0};
        // By codes the same rows are left, whether their entries have come before or not.
        var codes: [some.len]u32 = undefined;
        for (&codes, 0..) |*code, i| code.* = @intCast(some.len - 1 - i);
        var values = some;
        std.mem.reverse(i64, &values);
        const coded: c.Column = .{ .valid = column.valid, .data = .{ .dictionary = .{ .values = .{ .int = &values }, .codes = &codes, .id = 1 } } };
        var taken: Numbers.Taken = .{};
        defer taken.deinit(t.allocator);
        var by_code: [2][1]u64 = .{ .{0}, .{0} };
        for (&by_code) |*those| {
            _ = try taken.start(t.allocator, 0, coded.data.dictionary, 100, false);
            const any = numbers.takeCodes(&taken, block.Codes.of(coded).?, input, those);
            try t.expectEqual(those[0] != 0, any);
        }
        // Once the numbers are there already, and once not.
        if (span.lo == 5) @memset(std.mem.sliceAsBytes(numbers.words), 0);
        const any_left = numbers.take(column, input, &left);
        try t.expectEqual(left[0] != 0, any_left);
        for (by_code) |those| try t.expectEqual(left, those);
        var want: std.AutoArrayHashMapUnmanaged(i64, void) = .empty;
        defer want.deinit(t.allocator);
        for (some, 0..) |x, i| {
            const has = input.keep[0] >> @intCast(i) & 1 != 0;
            const within = x >= span.lo and x <= span.hi and valid >> @intCast(i) & 1 != 0;
            try t.expectEqual(has and !within, left[0] >> @intCast(i) & 1 != 0);
            if (has and within) try want.put(t.allocator, x, {});
        }
        var again: [1]u64 = .{0};
        try t.expectEqual(left[0] != 0, numbers.ask(column, input, &again).?);
        try t.expectEqual(left, again);
        try t.expectEqual(want.count(), numbers.count());
        for ([_]usize{ 1, 3, 64 }) |most| {
            var bits = numbers.piece(0);
            var before: ?i64 = null;
            var n: usize = 0;
            while (bits.from < bits.end) {
                var room: [64]i64 = undefined;
                for (numbers.list(&bits, room[0..most])) |x| {
                    try t.expect(want.contains(x) and (before == null or before.? < x));
                    before = x;
                    n += 1;
                }
            }
            try t.expectEqual(want.count(), n);
        }
    }
    try t.expectEqual(null, try Numbers.init(t.allocator, .{ .lo = min, .hi = max }, max));
    try t.expectEqual(null, try Numbers.init(t.allocator, .{ .lo = 0, .hi = 64 }, 8));
}
