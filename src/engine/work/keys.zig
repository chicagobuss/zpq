//! The keys of a join's held side: which there are, and which rows have them. Each key has a number. `Bits` gives whole
//! numbers theirs, counted from the smallest key on, `key_table.zig` any other key, and `Rows` says which rows a number
//! stands for.
//!
//! All workers fill both, in rounds. A round may begin when every worker is through with the one before.
const std = @import("std");
const C = @import("../contract.zig");
const R = @import("rows.zig");
const Block = @import("block.zig").Block;
const Table = @import("key_table.zig").Table;
const Wants = @import("key_index.zig").KeyIndex.Wants;
const Allocator = std.mem.Allocator;

/// The number of a key that isn't there.
pub const none: u32 = std.math.maxInt(u32);

/// How many lanes ahead of its use a loop asks for memory.
const ahead = 16;

/// One worker's part of a round.
pub const Share = struct {
    n: usize,
    of: usize,

    /// Where its part of `total` begins and ends. Two workers never have a part of the same 64.
    pub fn part(share: Share, total: usize) struct { usize, usize } {
        const each = std.math.divCeil(usize, total / 64 + 1, share.of) catch unreachable;
        return .{ @min(total, share.n * each * 64), @min(total, (share.n + 1) * each * 64) };
    }
};

/// What the rows of a key column have in common.
pub const Bounds = BoundsOf(i64);

pub fn BoundsOf(comptime T: type) type {
    return struct {
        const Own = @This();

        lo: T = std.math.maxInt(T),
        hi: T = std.math.minInt(T),
        /// How many rows have a key.
        rows: usize = 0,
        nulls: bool = false,
        /// No key is smaller than the one before it.
        rising: bool = true,

        pub fn of(keys: []const T, valid: []const u64, from: usize, to: usize) Own {
            var all: Own = .{};
            if (from == to) return all;
            if (valid.len == 0) {
                var before = keys[from];
                for (keys[from..to]) |key| {
                    all.lo = @min(all.lo, key);
                    all.hi = @max(all.hi, key);
                    all.rising = all.rising and before <= key;
                    before = key;
                }
                all.rows = to - from;
                return all;
            }
            var before: T = std.math.minInt(T);
            for (from..to) |row| if (R.valid(valid, row)) {
                const key = keys[row];
                all.lo = @min(all.lo, key);
                all.hi = @max(all.hi, key);
                all.rising = all.rising and before <= key;
                before = key;
                all.rows += 1;
            } else {
                all.nulls = true;
            };
            return all;
        }

        /// Of the rows of `a` and those of `b` after them.
        pub fn with(a: Own, b: Own) Own {
            return .{
                .lo = @min(a.lo, b.lo),
                .hi = @max(a.hi, b.hi),
                .rows = a.rows + b.rows,
                .nulls = a.nulls or b.nulls,
                .rising = a.rising and b.rising and (a.rows == 0 or b.rows == 0 or a.hi <= b.lo),
            };
        }

        /// Whether the rows lie in the order of their keys, with none in between that has no key.
        pub fn inOrder(b: Own) bool {
            return b.rising and !b.nulls;
        }
    };
}

/// Exact inclusive bounds of one plain integer key column over non-NULL rows.
pub const Range = struct {
    lo: i64 = std.math.maxInt(i64),
    hi: i64 = std.math.minInt(i64),

    pub fn with(a: Range, b: Range) Range {
        return .{ .lo = @min(a.lo, b.lo), .hi = @max(a.hi, b.hi) };
    }
};

/// Exact bounds of 2..`Pack.max_cols` plain integer keys over rows where every key is non-NULL.
pub const TupleBounds = struct {
    len: usize = 0,
    ranges: [Pack.max_cols]Range = @splat(.{}),
    first: [Pack.max_cols]i64 = undefined,
    last: [Pack.max_cols]i64 = undefined,
    rows: usize = 0,
    nulls: bool = false,
    /// No tuple is lexicographically smaller than the one before it, with no row missing a key in between.
    rising: bool = true,

    pub fn of(keys: []const C.Column, from: usize, to: usize) TupleBounds {
        var all: TupleBounds = .{ .len = keys.len };
        if (from == to) return all;
        const any_valid = for (keys) |k| {
            if (k.valid.len > 0) break true;
        } else false;
        if (!any_valid) {
            for (keys, 0..) |k, ci| {
                const vals = k.data.int;
                var lo = vals[from];
                var hi = vals[from];
                for (vals[from + 1 .. to]) |v| {
                    lo = @min(lo, v);
                    hi = @max(hi, v);
                }
                all.ranges[ci] = .{ .lo = lo, .hi = hi };
                all.first[ci] = vals[from];
                all.last[ci] = vals[to - 1];
            }
            all.rows = to - from;
            var row = from + 1;
            outer: while (row < to) : (row += 1) {
                for (keys) |k| {
                    const prev = k.data.int[row - 1];
                    const cur = k.data.int[row];
                    if (prev < cur) break;
                    if (prev > cur) {
                        all.rising = false;
                        break :outer;
                    }
                }
            }
            return all;
        }
        outer: for (from..to) |row| {
            for (keys) |k| if (!R.valid(k.valid, row)) {
                all.nulls = true;
                continue :outer;
            };
            if (all.rows == 0) {
                for (keys, 0..) |k, ci| {
                    const v = k.data.int[row];
                    all.ranges[ci] = .{ .lo = v, .hi = v };
                    all.first[ci] = v;
                    all.last[ci] = v;
                }
            } else {
                if (all.rising) {
                    for (keys, 0..) |k, ci| {
                        const prev = all.last[ci];
                        const cur = k.data.int[row];
                        if (prev < cur) break;
                        if (prev > cur) {
                            all.rising = false;
                            break;
                        }
                    }
                }
                for (keys, 0..) |k, ci| {
                    const v = k.data.int[row];
                    all.ranges[ci].lo = @min(all.ranges[ci].lo, v);
                    all.ranges[ci].hi = @max(all.ranges[ci].hi, v);
                    all.last[ci] = v;
                }
            }
            all.rows += 1;
        }
        return all;
    }

    pub fn with(a: TupleBounds, b: TupleBounds) TupleBounds {
        if (a.rows == 0) {
            var out = b;
            out.len = @max(a.len, b.len);
            out.nulls = a.nulls or b.nulls;
            return out;
        }
        if (b.rows == 0) {
            var out = a;
            out.len = @max(a.len, b.len);
            out.nulls = a.nulls or b.nulls;
            return out;
        }
        var out = a;
        for (0..a.len) |ci| out.ranges[ci] = a.ranges[ci].with(b.ranges[ci]);
        out.last = b.last;
        out.rows = a.rows + b.rows;
        out.nulls = a.nulls or b.nulls;
        out.rising = a.rising and b.rising and lexLe(a.last[0..a.len], b.first[0..a.len]);
        return out;
    }

    fn lexLe(a: []const i64, b: []const i64) bool {
        for (a, b) |x, y| {
            if (x < y) return true;
            if (x > y) return false;
        }
        return true;
    }
};

/// Lossless, order-preserving mixed-radix packing of 2..`max_cols` integer keys into one `u64`, or of a single one that
/// may not fit into 64 bits with a sign: UINT64, and DECIMAL from 19 digits on. Those rarely lie far apart.
/// Ranges come from the build rows actually read; a constant column gets weight 0 but is still range-checked on probe.
pub const Pack = struct {
    pub const max_cols = 8;

    len: usize,
    lo: [max_cols]i64 = undefined,
    max: [max_cols]u64 = undefined,
    weight: [max_cols]u64 = undefined,
    last: u64,
    /// The smallest key, if it is a single one.
    wide: i128 = undefined,

    pub fn init(ranges: []const Range) ?Pack {
        if (ranges.len < 2 or ranges.len > max_cols) return null;
        var p: Pack = .{ .len = ranges.len, .last = 0 };
        var total: u128 = 1;
        var i = ranges.len;
        while (i > 0) {
            i -= 1;
            const r = ranges[i];
            std.debug.assert(r.lo <= r.hi);
            const max_i: u64 = @bitCast(r.hi -% r.lo);
            p.lo[i] = r.lo;
            p.max[i] = max_i;
            if (max_i == 0) {
                p.weight[i] = 0;
                continue;
            }
            const span_i: u128 = @as(u128, max_i) + 1;
            const next = std.math.mul(u128, total, span_i) catch return null;
            if (next > (@as(u128, 1) << 64)) return null;
            p.weight[i] = @intCast(total);
            total = next;
        }
        p.last = @intCast(total - 1);
        return p;
    }

    /// Of a single key. Null if they lie too far apart.
    pub fn ofWide(lo: i128, hi: i128) ?Pack {
        std.debug.assert(lo <= hi);
        const last = std.math.cast(u64, @as(u128, @bitCast(hi -% lo))) orelse return null;
        return .{ .len = 1, .last = last, .wide = lo };
    }

    /// How far a single key is from the smallest. More than `last` if it lies outside of them.
    inline fn above(p: *const Pack, key: i128) u128 {
        return @bitCast(key -% p.wide);
    }

    /// How many rows the held columns have.
    pub fn rowsOf(p: *const Pack, cols: []const C.Column) usize {
        return if (p.len == 1) cols[0].data.wide.len else cols[0].data.int.len;
    }

    pub fn fitsSigned(p: *const Pack) bool {
        return p.last <= std.math.maxInt(i64);
    }

    /// Of the packed keys, from those of the columns they are made of. Null if some don't fit.
    pub fn bounds(p: *const Pack, all: anytype) ?Bounds {
        if (!p.fitsSigned()) return null;
        return .{ .lo = 0, .hi = @intCast(p.last), .rows = all.rows, .nulls = all.nulls, .rising = all.rising };
    }

    /// Packed key of a non-NULL plain build row.
    pub inline fn atPlain(p: *const Pack, cols: []const C.Column, row: usize) u64 {
        if (p.len == 2) {
            const d0: u64 = @bitCast(cols[0].data.int[row] -% p.lo[0]);
            const d1: u64 = @bitCast(cols[1].data.int[row] -% p.lo[1]);
            return d0 *% p.weight[0] +% d1 *% p.weight[1];
        }
        if (p.len == 1) return @truncate(p.above(cols[0].data.wide[row]));
        var sum: u64 = 0;
        for (0..p.len) |ci| {
            const d: u64 = @bitCast(cols[ci].data.int[row] -% p.lo[ci]);
            sum +%= d *% p.weight[ci];
        }
        return sum;
    }

    /// Packed key of a plain build row, or null if any key column is NULL.
    pub inline fn atBuild(p: *const Pack, cols: []const C.Column, row: usize) ?u64 {
        for (cols[0..p.len]) |col| if (!R.valid(col.valid, row)) return null;
        return p.atPlain(cols, row);
    }

    pub inline fn fetchBuild(p: *const Pack, cols: []const C.Column, row: usize) void {
        if (p.len == 1) return @prefetch(&cols[0].data.wide[row], .{});
        for (cols[0..p.len]) |col| @prefetch(&col.data.int[row], .{});
    }

    /// Pack contiguous plain build rows `[start .. start + n)`.
    pub fn packRange(p: *const Pack, cols: []const C.Column, start: usize, n: usize, out: []u64, whole: []bool) void {
        if (p.len == 1) {
            const valid = cols[0].valid;
            for (out[0..n], cols[0].data.wide[start..][0..n]) |*to, key| to.* = @truncate(p.above(key));
            if (valid.len == 0) return @memset(whole[0..n], true);
            for (whole[0..n], start..) |*ok, row| ok.* = R.valid(valid, row);
            return;
        }
        const vals0 = cols[0].data.int[start..][0..n];
        const valid0 = cols[0].valid;
        const lo0 = p.lo[0];
        const w0 = p.weight[0];
        if (valid0.len == 0) {
            @memset(whole[0..n], true);
            if (w0 == 0) {
                @memset(out[0..n], 0);
            } else if (w0 == 1) {
                for (out[0..n], vals0) |*to, v| to.* = @bitCast(v -% lo0);
            } else {
                for (out[0..n], vals0) |*to, v| to.* = @as(u64, @bitCast(v -% lo0)) *% w0;
            }
        } else {
            for (out[0..n], whole[0..n], vals0, start..) |*to, *ok, v, row| {
                ok.* = R.valid(valid0, row);
                to.* = @as(u64, @bitCast(v -% lo0)) *% w0;
            }
        }
        for (1..p.len) |ci| {
            const vals = cols[ci].data.int[start..][0..n];
            const valid = cols[ci].valid;
            const lo = p.lo[ci];
            const w = p.weight[ci];
            if (valid.len > 0) for (whole[0..n], start..) |*ok, row| {
                ok.* = ok.* and R.valid(valid, row);
            };
            if (w == 0) continue;
            if (w == 1) {
                for (out[0..n], vals) |*to, v| to.* +%= @bitCast(v -% lo);
            } else {
                for (out[0..n], vals) |*to, v| to.* +%= @as(u64, @bitCast(v -% lo)) *% w;
            }
        }
    }

    /// Pack probe lanes (plain or dictionary). Sets `ok[i] = false` on any NULL or out-of-range value.
    pub fn packBlock(p: *const Pack, cols: []const C.Column, lanes: R.Lanes, out: []u64, ok: []bool) void {
        if (p.len == 1) return p.packWide(cols[0], lanes, out, ok);
        packCol(true, cols[0], lanes, p.lo[0], p.max[0], p.weight[0], out, ok);
        for (1..p.len) |ci| packCol(false, cols[ci], lanes, p.lo[ci], p.max[ci], p.weight[ci], out, ok);
    }

    fn packWide(p: *const Pack, col: C.Column, lanes: R.Lanes, out: []u64, ok: []bool) void {
        switch (Block(i128).of(col, lanes)) {
            inline else => |some| for (out, ok, 0..) |*to, *good, i| {
                const far: u128 = if (some.at(i)) |key| p.above(key) else std.math.maxInt(u128);
                good.* = far <= p.last;
                to.* = @truncate(far);
            },
        }
    }

    fn packCol(
        comptime first: bool,
        col: C.Column,
        lanes: R.Lanes,
        lo: i64,
        max: u64,
        w: u64,
        out: []u64,
        ok: []bool,
    ) void {
        switch (Block(i64).of(col, lanes)) {
            .plain => |all| for (all.each, out, ok) |v, *to, *good| {
                const d: u64 = @bitCast(v -% lo);
                const in_range = d <= max;
                good.* = if (first) in_range else (@intFromBool(good.*) & @intFromBool(in_range)) != 0;
                to.* = if (first) d *% w else to.* +% d *% w;
            },
            .coded => |dec| for (dec.codes.each, out, ok) |code, *to, *good| {
                const d: u64 = @bitCast(dec.values[code] -% lo);
                const in_range = d <= max;
                good.* = if (first) in_range else (@intFromBool(good.*) & @intFromBool(in_range)) != 0;
                to.* = if (first) d *% w else to.* +% d *% w;
            },
            inline .some_plain, .some_coded => |some| for (out, ok, 0..) |*to, *good, i| {
                if (some.at(i)) |v| {
                    const d: u64 = @bitCast(v -% lo);
                    const in_range = d <= max;
                    good.* = if (first) in_range else (@intFromBool(good.*) & @intFromBool(in_range)) != 0;
                    to.* = if (first) d *% w else to.* +% d *% w;
                } else {
                    good.* = false;
                    if (first) to.* = 0;
                }
            },
        }
    }
};

/// One bit for each value from the smallest to the largest key, or for each `1 << shift` of them.
pub const Set = struct {
    lo: i64,
    /// How far the largest key is from the smallest.
    last: u64,
    shift: u6 = 0,
    words: []u64,
    /// The same again for each worker, one after another, until `merge`. Keys in no order hit the same few words from
    /// all sides, and then a worker mostly waits for the others' caches. Empty if they all add to `words`.
    own: []u64 = &.{},

    /// So many bytes stay near one core. Up to there bits find a key several times faster than a table, however little
    /// the table takes. The number is fixed, so that the choice is the same on every machine.
    pub const near = 1 << 20;

    /// Whether bits are the way to find these keys, if a table takes `table_bytes`. By the rows of all workers together,
    /// never by what one of them has seen or by the memory that is left.
    pub fn suits(bounds: Bounds, wants: Wants, table_bytes: u64) bool {
        const each: u64 = switch (wants) {
            .keys => @sizeOf(u64),
            .numbers => @sizeOf(u64) + @sizeOf(u32),
        };
        return wordsFor(@bitCast(bounds.hi -% bounds.lo), 0) * each <= @max(near, table_bytes);
    }

    fn wordsFor(last: u64, shift: u6) u64 {
        return (last >> shift) / 64 + 1;
    }

    pub fn init(allocator: Allocator, lo: i64, hi: i64) !Set {
        std.debug.assert(lo <= hi);
        const last: u64 = @bitCast(hi -% lo);
        return .{ .lo = lo, .last = last, .words = try allocator.alloc(u64, @intCast(wordsFor(last, 0))) };
    }

    /// With as many values to a bit as it takes to need no more than `most` bits, a power of two. So it says only that a
    /// key may be there.
    pub fn initCoarse(allocator: Allocator, lo: i64, hi: i64, most: u64) !Set {
        const last: u64 = @bitCast(hi -% lo);
        const shift: u6 = @intCast((64 - @as(u7, @clz(last))) -| std.math.log2_int(u64, most));
        return .{ .lo = lo, .last = last, .shift = shift, .words = try allocator.alloc(u64, @intCast(wordsFor(last, shift))) };
    }

    pub fn deinit(s: *Set, allocator: Allocator) void {
        s.dropOwn(allocator);
        allocator.free(s.words);
        s.* = undefined;
    }

    /// Before `clear`: each worker gets words of its own, if all of them take no more than `most` bytes.
    pub fn giveOwn(s: *Set, allocator: Allocator, workers: usize, most: u64) !void {
        if (workers == 1 or s.words.len > most / @sizeOf(u64) / workers) return;
        s.own = try allocator.alloc(u64, s.words.len * workers);
    }

    /// After `merge`.
    pub fn dropOwn(s: *Set, allocator: Allocator) void {
        allocator.free(s.own);
        s.own = &.{};
    }

    /// Where a worker adds its keys, and whether it is alone there.
    pub fn of(s: *const Set, share: Share) struct { Set, bool } {
        var mine = s.*;
        mine.own = &.{};
        if (share.of == 1 or s.own.len == 0) return .{ mine, share.of == 1 };
        mine.words = s.own[share.n * s.words.len ..][0..s.words.len];
        return .{ mine, true };
    }

    pub fn clear(s: *const Set, share: Share) void {
        const mine, const alone = s.of(share);
        const from, const to = if (alone) .{ 0, mine.words.len } else share.part(mine.words.len);
        @memset(mine.words[from..to], 0);
    }

    /// Once all keys are added: a worker's share of the words, from what each worker has.
    pub fn merge(s: *const Set, share: Share) void {
        if (share.of == 1 or s.own.len == 0) return;
        const from, const to = share.part(s.words.len);
        for (0..share.of) |n| {
            const theirs = s.own[n * s.words.len ..][from..to];
            if (n == 0) @memcpy(s.words[from..to], theirs) else s.addAll(theirs, from);
        }
    }

    /// Adds what is in `more`, the words from `from` on of a set with the same ends.
    pub fn addAll(s: *const Set, more: []const u64, from: usize) void {
        for (s.words[from..][0..more.len], more) |*word, bits| word.* |= bits;
    }

    /// Adds the keys of a worker's share of the rows.
    pub fn addShare(s: *const Set, keys: C.Column, share: Share) void {
        const from, const to = share.part(keys.data.int.len);
        const held: Held = .{ .keys = keys.data.int[from..], .valid = keys.valid, .from = from };
        const mine, const alone = s.of(share);
        _ = mine.add(held, to - from, alone) orelse unreachable; // the bounds are those of all these keys
    }

    /// Adds the packed multi-column keys of a worker's share of the rows.
    pub fn addPackedShare(s: *const Set, pack: *const Pack, keys: []const C.Column, share: Share) void {
        const from, const to = share.part(pack.rowsOf(keys));
        const mine, const alone = s.of(share);
        var vals: [R.block]u64 = undefined;
        var whole: [R.block]bool = undefined;
        var start = from;
        while (start < to) : (start += R.block) {
            const n = @min(R.block, to - start);
            pack.packRange(keys, start, n, vals[0..n], whole[0..n]);
            const HeldPacked = struct {
                vals: []const u64,
                whole: []const bool,

                inline fn at(h: @This(), i: usize) ?i64 {
                    return if (h.whole[i]) @intCast(h.vals[i]) else null;
                }
            };
            _ = mine.add(HeldPacked{ .vals = vals[0..n], .whole = whole[0..n] }, n, alone) orelse unreachable;
        }
    }

    const Held = struct {
        keys: []const i64,
        valid: []const u64,
        from: usize,

        inline fn at(h: Held, i: usize) ?i64 {
            return if (R.valid(h.valid, h.from + i)) h.keys[i] else null;
        }
    };

    /// Adds the `n` keys that `keys` has one after another, while other workers add theirs unless it is `alone`. A NULL is
    /// left out. How many there were, or null if one lies outside.
    pub fn add(s: *const Set, keys: anytype, n: usize, alone: bool) ?usize {
        var at: usize = 0;
        var new: u64 = 0;
        var there: usize = 0;
        for (0..n) |i| {
            const key = keys.at(i) orelse continue;
            const place: u64 = @bitCast(key -% s.lo);
            if (place > s.last) return null;
            there += 1;
            const bit = place >> s.shift;
            const word: usize = @intCast(bit / 64);
            if (word != at) {
                addBits(&s.words[at], new, alone);
                at = word;
                new = 0;
            }
            new |= @as(u64, 1) << @truncate(bit);
        }
        addBits(&s.words[at], new, alone);
        return there;
    }

    pub inline fn has(s: *const Set, key: i64) bool {
        // A key below the smallest one wraps around to beyond the largest.
        const place: u64 = @bitCast(key -% s.lo);
        const inside = place <= s.last;
        const bit = (if (inside) place else 0) >> s.shift;
        return inside and s.words[@intCast(bit / 64)] >> @truncate(bit) & 1 != 0;
    }

    /// For a reader, which may leave out what isn't in it.
    pub fn membership(s: *const Set) C.Membership {
        return .{ .dense = .{ .base = s.lo, .bits = s.words, .shift = s.shift } };
    }
};

/// The same, and for every 64 values how many keys come before. That gives each key a number.
pub const Bits = struct {
    set: Set,
    before: []u32,
    /// By worker, how many keys are in its share.
    counts: []usize,
    /// Of all shares. Known once every worker has counted.
    len: usize = 0,

    pub fn init(allocator: Allocator, bounds: Bounds, workers: usize) !Bits {
        var set: Set = try .init(allocator, bounds.lo, bounds.hi);
        errdefer set.deinit(allocator);
        // Rising keys keep the workers apart as it is. Otherwise the rows get a list, which needs as much later on.
        if (!bounds.rising) try set.giveOwn(allocator, workers, @sizeOf(u32) * bounds.rows);
        const before = try allocator.alloc(u32, set.words.len);
        errdefer allocator.free(before);
        return .{ .set = set, .before = before, .counts = try allocator.alloc(usize, workers) };
    }

    pub fn deinit(b: *Bits, allocator: Allocator) void {
        b.set.deinit(allocator);
        allocator.free(b.before);
        allocator.free(b.counts);
        b.* = undefined;
    }

    /// The first round after all keys are in the set.
    pub fn count(b: *const Bits, share: Share) void {
        b.set.merge(share);
        const from, const to = share.part(b.set.words.len);
        var n: usize = 0;
        for (b.set.words[from..to]) |word| n += @popCount(word);
        b.counts[share.n] = n;
        for (b.counts[share.of..]) |*rest| rest.* = 0;
    }

    pub fn total(b: *const Bits) usize {
        var n: usize = 0;
        for (b.counts) |each| n += each;
        return n;
    }

    /// The second one, after which `find` may be asked.
    pub fn number(b: *const Bits, share: Share) void {
        const from, const to = share.part(b.set.words.len);
        var n: usize = 0;
        for (b.counts[0..share.n]) |each| n += each;
        for (b.set.words[from..to], b.before[from..to]) |word, *before| {
            before.* = @intCast(n);
            n += @popCount(word);
        }
    }

    /// Of a key that is there.
    pub inline fn numberOf(b: *const Bits, key: i64) u32 {
        const place: u64 = @bitCast(key -% b.set.lo);
        const at: usize = @intCast(place / 64);
        const lower = (@as(u64, 1) << @truncate(place)) - 1;
        return b.before[at] + @popCount(b.set.words[at] & lower);
    }

    /// Soon `numberOf` will be asked for this one.
    pub inline fn fetch(b: *const Bits, key: i64) void {
        const place: u64 = @bitCast(key -% b.set.lo);
        if (place > b.set.last) return;
        @prefetch(&b.set.words[@intCast(place / 64)], .{});
        @prefetch(&b.before[@intCast(place / 64)], .{});
    }

    /// As the set's, but of keys without a gap only the ends.
    pub fn membership(b: *const Bits) C.Membership {
        const hi: i64 = b.set.lo +% @as(i64, @bitCast(b.set.last));
        return if (b.set.last == b.len - 1) .{ .range = .{ .lo = b.set.lo, .hi = hi } } else b.set.membership();
    }
};

/// Whether one worker can change 64 bits while others read them. For WebAssembly Zig has that only for 32.
pub const whole_words = @sizeOf(usize) >= 8;

/// Keys that come again and again are only read, or all workers would wait for the same few words.
pub inline fn addBits(word: *u64, new: u64, alone: bool) void {
    if (alone) {
        word.* |= new;
    } else if (!whole_words or @atomicLoad(u64, word, .monotonic) & new != new) {
        addShared(word, new);
    }
}

/// Others may be adding to the same word. Nobody may look at it before all bits are there: it can be that one half has
/// got its bits and the other one hasn't.
pub inline fn addShared(word: *u64, new: u64) void {
    if (whole_words) {
        _ = @atomicRmw(u64, word, .Or, new, .monotonic);
    } else {
        const halves: *[2]u32 = @ptrCast(word);
        for (halves, @as([2]u32, @bitCast(new))) |*half, bits| _ = @atomicRmw(u32, half, .Or, bits, .monotonic);
    }
}

/// Whether bit `at` of these words is there, while others may be adding some.
pub inline fn hasBit(words: []const u64, at: usize) bool {
    if (whole_words) return @atomicLoad(u64, &words[at / 64], .monotonic) >> @truncate(at) & 1 != 0;
    const halves: []const u32 = @ptrCast(words);
    return @atomicLoad(u32, &halves[at / 32], .monotonic) >> @truncate(at) & 1 != 0;
}

/// The rows of each key, by its number.
pub const Rows = struct {
    /// Where a key's rows begin, and where the last one's end. Empty if no key comes twice.
    first: []u32 = &.{},
    /// The rows, key by key, and each key's in the order of the input. Empty if all rows lie like that already: then
    /// the first row belongs to the first key, and so on.
    list: []u32 = &.{},

    pub fn deinit(r: *Rows, allocator: Allocator) void {
        allocator.free(r.first);
        allocator.free(r.list);
        r.* = .{};
    }

    /// Places in `Rows`, which `at` turns into rows.
    pub const Found = struct {
        first: usize = 0,
        len: usize = 0,
    };

    pub inline fn of(r: *const Rows, number: u32) Found {
        if (number == none) return .{};
        if (r.first.len == 0) return .{ .first = number, .len = 1 };
        const first = r.first[number];
        return .{ .first = first, .len = r.first[number + 1] - first };
    }

    pub inline fn at(r: *const Rows, place: usize) u32 {
        return if (r.list.len == 0) @intCast(place) else r.list[place];
    }

    /// The first row of a key that is there.
    pub inline fn firstOf(r: *const Rows, number: u32) u32 {
        return r.at(if (r.first.len == 0) number else r.first[number]);
    }

    pub inline fn fetch(r: *const Rows, number: u32) void {
        if (number == none) return;
        if (r.first.len > 0) @prefetch(&r.first[number], .{}) else if (r.list.len > 0) @prefetch(&r.list[number], .{});
    }
};

/// Who says which number the key of a held row has.
const From = union(enum) {
    bits: struct {
        bits: *const Bits,
        keys: []const i64,
        valid: []const u64,

        inline fn numberOf(b: @This(), row: usize) u32 {
            return if (R.valid(b.valid, row)) b.bits.numberOf(b.keys[row]) else none;
        }
        inline fn fetch(b: @This(), row: usize) void {
            b.bits.fetch(b.keys[row]);
        }
    },
    packed_bits: struct {
        bits: *const Bits,
        keys: []const C.Column,
        pack: Pack,

        // By reference: a copy of `pack` for each row takes longer than the rest.
        inline fn numberOf(b: *const @This(), row: usize) u32 {
            const pk = b.pack.atBuild(b.keys, row) orelse return none;
            return b.bits.numberOf(@intCast(pk));
        }
        inline fn fetch(b: *const @This(), row: usize) void {
            const pk = b.pack.atBuild(b.keys, row) orelse return;
            b.bits.fetch(@intCast(pk));
        }
    },
    table: *const Table,
};

/// Fills `Rows`. Rows that aren't in the order of their keys, with keys that come more than once, are first sorted into
/// parts of neighbouring numbers. Then one worker lays out each part.
pub const Sorting = struct {
    from: From,
    /// Of the rows, also those without a key.
    len: usize,
    how: enum { nothing, one_each, in_order, parts },
    shift: u5 = 0,
    parts: usize = 0,
    /// By worker and part: how many rows, and from the second round on where the next one goes. Every row changes one, so
    /// each worker's begin `stride` after those of the one before, in a cache line of their own.
    tally: []align(line) u32 = &.{},
    place: []align(line) u32 = &.{},
    stride: usize = 0,
    /// By place: the row, and what `shift` cuts off its key's number.
    moved: []u32 = &.{},
    rest: []u16 = &.{},
    next: std.atomic.Value(usize) = .init(0),

    const line = std.atomic.cache_line;

    /// Of numbers, so many bits at most tell the parts apart as long as the rest fits its type.
    const part_bits = 10;

    /// Makes room in `rows`, which stays the caller's also if this fails.
    pub fn byBits(allocator: Allocator, bits: *const Bits, keys: C.Column, bounds: Bounds, workers: usize, rows: *Rows) !Sorting {
        const from: From = .{ .bits = .{ .bits = bits, .keys = keys.data.int, .valid = keys.valid } };
        const unique = bits.len == bounds.rows;
        const in_order = bounds.inOrder();
        return .init(allocator, .{
            .from = from,
            .len = keys.data.int.len,
            .how = if (unique and in_order) .nothing else if (unique) .one_each else if (in_order) .in_order else .parts,
        }, bits.len, bounds.rows, workers, rows);
    }

    pub fn byPackedBits(
        allocator: Allocator,
        bits: *const Bits,
        keys: []const C.Column,
        pack: Pack,
        bounds: Bounds,
        workers: usize,
        rows: *Rows,
    ) !Sorting {
        const from: From = .{ .packed_bits = .{ .bits = bits, .keys = keys, .pack = pack } };
        const unique = bits.len == bounds.rows;
        const in_order = bounds.inOrder();
        return .init(allocator, .{
            .from = from,
            .len = pack.rowsOf(keys),
            .how = if (unique and in_order)
                .nothing
            else if (unique)
                .one_each
            else if (in_order)
                .in_order
            else
                .parts,
        }, bits.len, bounds.rows, workers, rows);
    }

    /// Only if a key has come twice. The table's numbers are in no order, and neither are the rows by them.
    pub fn byTable(allocator: Allocator, table: *const Table, workers: usize, rows: *Rows) !Sorting {
        const from: From = .{ .table = table };
        return .init(allocator, .{ .from = from, .len = table.len, .how = .parts }, table.different(), table.rowsWithKey(), workers, rows);
    }

    fn init(allocator: Allocator, as: Sorting, keys: usize, with_key: usize, workers: usize, rows: *Rows) !Sorting {
        var s = as;
        errdefer s.deinit(allocator);
        if (s.how == .in_order or s.how == .parts) {
            rows.first = try allocator.alloc(u32, keys + 1);
            rows.first[keys] = @intCast(with_key);
        }
        if (s.how == .one_each or s.how == .parts) rows.list = try allocator.alloc(u32, with_key);
        if (s.how != .parts) return s;
        const wide = std.math.log2_int_ceil(usize, keys);
        s.shift = @intCast(@min(@bitSizeOf(u16), wide -| part_bits));
        s.parts = ((keys - 1) >> s.shift) + 1;
        s.stride = std.mem.alignForward(usize, s.parts, line / @sizeOf(u32));
        s.tally = try allocator.alignedAlloc(u32, .fromByteUnits(line), workers * s.stride);
        s.place = try allocator.alignedAlloc(u32, .fromByteUnits(line), workers * s.stride);
        s.moved = try allocator.alloc(u32, with_key);
        s.rest = try allocator.alloc(u16, with_key);
        return s;
    }

    pub fn deinit(s: *Sorting, allocator: Allocator) void {
        allocator.free(s.tally);
        allocator.free(s.place);
        allocator.free(s.moved);
        allocator.free(s.rest);
        s.* = undefined;
    }

    /// One round. True if there is another.
    pub fn round(s: *Sorting, at: usize, share: Share, rows: *const Rows) bool {
        switch (s.how) {
            .nothing => return false,
            .one_each => {
                switch (s.from) {
                    inline else => |from| {
                        var each = s.numbers(from, share);
                        while (each.next()) |row| rows.list[row.number] = row.row;
                    },
                }
                return false;
            },
            .in_order => {
                s.inOrder(share, rows);
                return false;
            },
            .parts => switch (at) {
                0 => switch (s.from) {
                    inline else => |from| s.count(from, share),
                },
                1 => switch (s.from) {
                    inline else => |from| s.move(from, share),
                },
                else => {
                    while (true) {
                        const part = s.next.fetchAdd(1, .monotonic);
                        if (part >= s.parts) return false;
                        s.layOut(part, share.of, rows);
                    }
                },
            },
        }
        return true;
    }

    /// The first row of each key says where its rows begin.
    fn inOrder(s: *const Sorting, share: Share, rows: *const Rows) void {
        const from, const to = share.part(s.len);
        var number: ?u32 = null;
        switch (s.from) {
            .bits => |b| for (from..to) |row| {
                if (row > 0 and b.keys[row] == b.keys[row - 1]) continue;
                number = if (number) |before| before + 1 else b.bits.numberOf(b.keys[row]);
                rows.first[number.?] = @intCast(row);
            },
            .packed_bits => |*b| for (from..to) |row| {
                const key = b.pack.atPlain(b.keys, row);
                if (row > 0 and key == b.pack.atPlain(b.keys, row - 1)) continue;
                number = if (number) |before| before + 1 else b.bits.numberOf(@intCast(key));
                rows.first[number.?] = @intCast(row);
            },
            .table => unreachable,
        }
    }

    fn count(s: *const Sorting, from: anytype, share: Share) void {
        const tally = s.tally[share.n * s.stride ..][0..s.parts];
        @memset(tally, 0);
        var each = s.numbers(from, share);
        while (each.next()) |row| tally[row.number >> s.shift] += 1;
    }

    fn move(s: *const Sorting, from: anytype, share: Share) void {
        const place = s.place[share.n * s.stride ..][0..s.parts];
        var before: u32 = 0;
        for (place, 0..) |*mine, part| for (0..share.of) |worker| {
            if (worker == share.n) mine.* = before;
            before += s.tally[worker * s.stride + part];
        };
        var each = s.numbers(from, share);
        while (each.next()) |row| {
            const to = &place[row.number >> s.shift];
            s.moved[to.*] = row.row;
            s.rest[to.*] = @truncate(row.number & (@as(u32, 1) << s.shift) - 1);
            to.* += 1;
        }
    }

    fn layOut(s: *const Sorting, part: usize, workers: usize, rows: *const Rows) void {
        // The last worker's rows are the last ones of each part.
        const ends = s.place[(workers - 1) * s.stride ..][0..s.parts];
        const from = if (part == 0) 0 else ends[part - 1];
        const first = rows.first[part << s.shift .. @min(rows.first.len - 1, (part + 1) << s.shift)];
        @memset(first, 0);
        for (s.rest[from..ends[part]]) |key| first[key] += 1;
        var place: u32 = from;
        for (first) |*begin| {
            const n = begin.*;
            begin.* = place;
            place += n;
        }
        for (s.rest[from..ends[part]], s.moved[from..ends[part]]) |key, row| {
            rows.list[first[key]] = row;
            first[key] += 1;
        }
        // Each now stands where the next key's rows begin.
        std.mem.copyBackwards(u32, first[1..], first[0 .. first.len - 1]);
        first[0] = from;
    }

    fn numbers(s: *const Sorting, from: anytype, share: Share) Numbers(@TypeOf(from)) {
        const begin, const end = share.part(s.len);
        return .{ .from = from, .row = begin, .end = end };
    }

    /// The rows of a share that have a key, and its number.
    fn Numbers(comptime Source: type) type {
        return struct {
            from: Source,
            row: usize,
            end: usize,

            inline fn next(n: *@This()) ?struct { row: u32, number: u32 } {
                while (n.row < n.end) {
                    const row = n.row;
                    n.row += 1;
                    if (row + ahead < n.end) n.from.fetch(row + ahead);
                    const number = n.from.numberOf(row);
                    if (number != none) return .{ .row = @intCast(row), .number = number };
                }
                return null;
            }
        };
    }
};

/// All rounds, the workers one after another.
fn fillForTest(allocator: Allocator, column: C.Column, workers: usize) !struct { Bits, Rows } {
    const keys = column.data.int;
    var bounds: Bounds = .{};
    for (0..workers) |n| {
        const from, const to = (Share{ .n = n, .of = workers }).part(keys.len);
        bounds = bounds.with(.of(keys, column.valid, from, to));
    }
    var bits: Bits = try .init(allocator, bounds, workers);
    errdefer bits.deinit(allocator);
    for (0..4) |round| for (0..workers) |n| {
        const share: Share = .{ .n = n, .of = workers };
        switch (round) {
            0 => bits.set.clear(share),
            1 => bits.set.addShare(column, share),
            2 => bits.count(share),
            else => bits.number(share),
        }
    };
    bits.len = bits.total();
    var rows: Rows = .{};
    errdefer rows.deinit(allocator);
    var sorting: Sorting = try .byBits(allocator, &bits, column, bounds, workers, &rows);
    defer sorting.deinit(allocator);
    var at: usize = 0;
    var again = true;
    while (again) : (at += 1) {
        again = false;
        for (0..workers) |n| again = sorting.round(at, .{ .n = n, .of = workers }, &rows) or again;
    }
    return .{ bits, rows };
}

test "keys: every key finds its rows in the order of the input, whatever order they come in" {
    const t = std.testing;
    var arena_state: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var random: std.Random.DefaultPrng = .init(7);
    const Shape = struct { rows: usize, values: u64, sorted: bool = false, once: bool = false, nulls: bool = false };
    for ([_]Shape{
        .{ .rows = 1, .values = 1 },
        .{ .rows = 700, .values = 3 },
        .{ .rows = 700, .values = 3, .nulls = true },
        .{ .rows = 700, .values = 90, .sorted = true },
        .{ .rows = 700, .values = 90, .sorted = true, .nulls = true },
        .{ .rows = 5000, .values = 9000, .once = true },
        .{ .rows = 5000, .values = 9000, .once = true, .sorted = true },
        .{ .rows = 5000, .values = 9000, .once = true, .sorted = true, .nulls = true },
        // More keys than there are parts, so that a part holds several.
        .{ .rows = 40_000, .values = 30_000 },
        .{ .rows = 40_000, .values = 30_000, .nulls = true },
    }) |shape| for ([_]i64{ 0, -50, std.math.minInt(i64), std.math.maxInt(i64) - 9000 * 4 }) |lo| {
        _ = arena_state.reset(.retain_capacity);
        const keys = try arena.alloc(i64, shape.rows);
        if (shape.once) {
            const all = try arena.alloc(i64, shape.values);
            for (all, 0..) |*key, n| key.* = lo + @as(i64, @intCast(n));
            random.random().shuffle(i64, all);
            @memcpy(keys, all[0..keys.len]);
        } else for (keys) |*key| key.* = lo + @as(i64, @intCast(random.random().uintLessThan(u64, shape.values)));
        if (shape.sorted) std.mem.sort(i64, keys, {}, std.sort.asc(i64));
        const valid = try arena.alloc(u64, if (shape.nulls) keys.len / 64 + 1 else 0);
        random.random().bytes(std.mem.sliceAsBytes(valid));
        if (valid.len > 0) valid[0] |= 1;

        var want: std.AutoHashMapUnmanaged(i64, std.ArrayList(u32)) = .empty;
        for (keys, 0..) |key, row| if (R.valid(valid, row)) {
            const entry = try want.getOrPutValue(arena, key, .empty);
            try entry.value_ptr.append(arena, @intCast(row));
        };
        for ([_]usize{ 1, 3, 8, 32 }) |workers| {
            var bits, var rows = try fillForTest(t.allocator, .{ .valid = valid, .data = .{ .int = keys } }, workers);
            defer bits.deinit(t.allocator);
            defer rows.deinit(t.allocator);
            try t.expectEqual(want.count(), bits.len);
            const in_order = shape.rows == 1 or shape.sorted and !shape.nulls;
            try t.expectEqual(in_order, rows.list.len == 0);
            try t.expectEqual(shape.once or shape.rows == 1, rows.first.len == 0);
            var each = want.iterator();
            while (each.next()) |entry| {
                try t.expect(bits.set.has(entry.key_ptr.*));
                const found = rows.of(bits.numberOf(entry.key_ptr.*));
                try t.expectEqual(entry.value_ptr.items.len, found.len);
                for (entry.value_ptr.items, found.first..) |row, place| try t.expectEqual(row, rows.at(place));
                try t.expect(bits.membership().mayContain(entry.key_ptr.*, entry.key_ptr.*));
            }
            for ([_]i64{ lo -% 1, lo +% 200_000, std.math.minInt(i64), std.math.maxInt(i64), 0 }) |key| {
                if (want.contains(key)) continue;
                try t.expect(!bits.set.has(key));
                try t.expect(!bits.membership().mayContain(key, key));
            }
        }
    };
}

test "keys: a set says exactly which keys are there, and no key outside gets in" {
    const t = std.testing;
    const All = struct {
        keys: []const ?i64,
        fn at(all: @This(), i: usize) ?i64 {
            return all.keys[i];
        }
    };
    const least = std.math.minInt(i64);
    const most = std.math.maxInt(i64);
    for ([_][2]i64{ .{ least, least + 200 }, .{ -100, 100 }, .{ most - 200, most } }) |ends| {
        const lo, const hi = ends;
        var set: Set = try .init(t.allocator, lo, hi);
        defer set.deinit(t.allocator);
        set.clear(.{ .n = 0, .of = 1 });
        try t.expectEqual(4, set.add(All{ .keys = &.{ lo, null, lo + 64, lo + 65, hi } }, 5, false));
        for (0..201) |i| {
            const key = lo + @as(i64, @intCast(i));
            try t.expectEqual(i == 0 or i == 64 or i == 65 or i == 200, set.has(key));
        }
        for ([_]i64{ lo -% 1, hi +% 1, least + 1000, most - 1000, 5000 }) |key| {
            try t.expect(!set.has(key));
            try t.expectEqual(null, set.add(All{ .keys = &.{ lo, key } }, 2, true));
        }
    }
}

test "keys: workers that set bits in the same words lose none" {
    const t = std.testing;
    const keys = try t.allocator.alloc(i64, 1 << 16);
    defer t.allocator.free(keys);
    // Neighbouring values are far apart in the input, so every word belongs to all workers.
    for (keys, 0..) |*key, row| key.* = @intCast(row *% 40503 & 0xffff);
    var set: Set = try .init(t.allocator, 0, 0xffff);
    defer set.deinit(t.allocator);
    set.clear(.{ .n = 0, .of = 1 });
    var threads: [4]std.Thread = undefined;
    for (&threads, 0..) |*thread, n| thread.* = try .spawn(.{}, Set.addShare, .{ &set, C.Column{ .data = .{ .int = keys } }, Share{ .n = n, .of = 4 } });
    for (threads) |thread| thread.join();
    for (set.words) |word| try t.expectEqual(std.math.maxInt(u64), word);
}

test "keys: workers with words of their own find the same keys, and those that come twice" {
    const t = std.testing;
    const n = 1 << 14;
    var random: std.Random.DefaultPrng = .init(11);
    const keys = try t.allocator.alloc(i64, n);
    defer t.allocator.free(keys);
    const valid = try t.allocator.alloc(u64, n / 64);
    defer t.allocator.free(valid);
    for ([_]i64{ 0, -n / 2, std.math.minInt(i64), std.math.maxInt(i64) - n }) |lo| for ([_]bool{ false, true }) |twice| {
        for (keys, 0..) |*key, row| key.* = lo + @as(i64, @intCast(row));
        random.random().shuffle(i64, keys);
        @memset(valid, std.math.maxInt(u64));
        // The first worker and the last have the same key. Every hundredth row has none, whatever stands there.
        if (twice) keys[n - 1] = keys[0];
        for (0..n / 100) |i| valid[(i * 100 + 50) / 64] &= ~(@as(u64, 1) << @intCast((i * 100 + 50) % 64));
        const column: C.Column = .{ .valid = valid, .data = .{ .int = keys } };
        const bounds: Bounds = .of(keys, valid, 0, n);
        for ([_]usize{ 1, 2, 5, 8 }) |workers| {
            var bits: Bits = try .init(t.allocator, bounds, workers);
            defer bits.deinit(t.allocator);
            try t.expectEqual(workers > 1, bits.set.own.len > 0);
            @memset(bits.set.words, 0xaaaaaaaaaaaaaaaa);
            @memset(bits.set.own, 0x5555555555555555);
            var threads: [8]std.Thread = undefined;
            for (0..4) |round| {
                for (threads[0..workers], 0..) |*thread, w| thread.* = try .spawn(.{}, struct {
                    fn run(b: *const Bits, from: C.Column, at: usize, share: Share) void {
                        switch (at) {
                            0 => b.set.clear(share),
                            1 => b.set.addShare(from, share),
                            2 => b.count(share),
                            else => b.number(share),
                        }
                    }
                }.run, .{ &bits, column, round, Share{ .n = w, .of = workers } });
                for (threads[0..workers]) |thread| thread.join();
            }
            bits.set.dropOwn(t.allocator);
            try t.expectEqual(bounds.rows - @intFromBool(twice), bits.total());
            var there: std.StaticBitSet(n) = .empty;
            for (keys, 0..) |key, row| if (R.valid(valid, row)) there.set(@intCast(key - lo));
            var before: u32 = 0;
            for (0..n) |i| {
                const key = lo + @as(i64, @intCast(i));
                try t.expectEqual(there.isSet(i), bits.set.has(key));
                if (!there.isSet(i)) continue;
                try t.expectEqual(before, bits.numberOf(key));
                before += 1;
            }
        }
    };
}

test "keys: workers share the words if their own would take too much, or if the keys rise" {
    const t = std.testing;
    var keys: [1000]i64 = undefined;
    for (&keys, 0..) |*key, row| key.* = @intCast(row);
    for ([_]struct { last: i64, own: bool }{ .{ .last = 999, .own = false }, .{ .last = 500, .own = true }, .{ .last = 100_000, .own = false } }) |case| {
        keys[0] = if (case.last == 999) 0 else case.last;
        var bits: Bits = try .init(t.allocator, .of(&keys, &.{}, 0, keys.len), 4);
        defer bits.deinit(t.allocator);
        try t.expectEqual(case.own, bits.set.own.len > 0);
    }
}

test "keys: pack and tuple bounds handle edge ranges, constants, overflow, aliasing and dicts" {
    const t = std.testing;
    const min_i64 = std.math.minInt(i64);
    const max_i64 = std.math.maxInt(i64);
    const min_i32 = std.math.minInt(i32);
    const max_i32 = std.math.maxInt(i32);

    // Rejects < 2 or > max_cols.
    try t.expectEqual(null, Pack.init(&.{.{ .lo = 0, .hi = 1 }}));
    var too_many: [Pack.max_cols + 1]Range = @splat(.{ .lo = 0, .hi = 0 });
    try t.expectEqual(null, Pack.init(&too_many));

    // Full i32 x i32 product is exactly 2^64 (`last == maxInt(u64)`), does not fit signed.
    const full32 = Pack.init(&.{
        .{ .lo = min_i32, .hi = max_i32 },
        .{ .lo = min_i32, .hi = max_i32 },
    }).?;
    try t.expectEqual(std.math.maxInt(u64), full32.last);
    try t.expect(!full32.fitsSigned());

    // Overflow beyond 2^64 returns null: both exact 2^64 + 1 (274177 * 67280421310721) and wider tuples.
    const fermat_a: i64 = 274_177;
    const fermat_b: i64 = 67_280_421_310_721;
    comptime std.debug.assert(@as(u128, fermat_a) * @as(u128, fermat_b) == (@as(u128, 1) << 64) + 1);
    try t.expectEqual(null, Pack.init(&.{
        .{ .lo = 0, .hi = fermat_a - 1 },
        .{ .lo = 0, .hi = fermat_b - 1 },
    }));
    const just_under = Pack.init(&.{
        .{ .lo = 0, .hi = fermat_a - 1 },
        .{ .lo = 0, .hi = fermat_b - 2 },
    }).?;
    try t.expect(!just_under.fitsSigned());
    try t.expectEqual(null, Pack.init(&.{
        .{ .lo = min_i32, .hi = max_i32 },
        .{ .lo = min_i32, .hi = max_i32 },
        .{ .lo = 0, .hi = 1 },
    }));

    // Constant column paired with full-range i64 packs losslessly with weight 0.
    const with_const = Pack.init(&.{
        .{ .lo = 42, .hi = 42 },
        .{ .lo = min_i64, .hi = max_i64 },
    }).?;
    try t.expectEqual(@as(u64, 0), with_const.weight[0]);
    try t.expectEqual(@as(u64, 1), with_const.weight[1]);
    try t.expectEqual(std.math.maxInt(u64), with_const.last);
    try t.expect(!with_const.fitsSigned());
    var out_c: [3]u64 = undefined;
    var ok_c: [3]bool = undefined;
    with_const.packBlock(
        &.{
            .{ .data = .{ .int = &.{ 42, 41, 42 } } },
            .{ .data = .{ .int = &.{ min_i64, min_i64, max_i64 } } },
        },
        .of(&.{ 0, 1, 2 }),
        &out_c,
        &ok_c,
    );
    try t.expectEqualSlices(bool, &.{ true, false, true }, &ok_c);
    try t.expectEqual(@as(u64, 0), out_c[0]);
    try t.expectEqual(std.math.maxInt(u64), out_c[2]);

    // 3-column packing and anti-aliasing check: (0, 10) must not alias (1, 0).
    const p2 = Pack.init(&.{ .{ .lo = -5, .hi = 4 }, .{ .lo = 0, .hi = 9 } }).?;
    try t.expect(p2.fitsSigned());
    try t.expectEqual(@as(u64, 99), p2.last);
    var out2: [5]u64 = undefined;
    var ok2: [5]bool = undefined;
    p2.packBlock(
        &.{
            .{ .valid = &.{0b11011}, .data = .{ .int = &.{ -5, -5, 999, -4, -4 } } },
            .{
                .valid = &.{0b01111},
                .data = .{ .dictionary = .{
                    .values = .{ .int = &.{ 0, 10, max_i64 } },
                    .codes = &.{ 0, 1, 0, 0, 99 },
                } },
            },
        },
        .of(&.{ 0, 1, 2, 3, 4 }),
        &out2,
        &ok2,
    );
    try t.expectEqualSlices(bool, &.{ true, false, false, true, false }, &ok2);
    try t.expectEqual(@as(u64, 0), out2[0]);
    try t.expectEqual(@as(u64, 10), out2[3]);

    // Probes one below lo and one above hi never wrap into a neighbour's packed key, including at BIGINT limits.
    const edge_b0 = [_]i64{ 10, 10, 11, 11, 12 };
    const edge_b1 = [_]i64{ 0, 9, 0, 9, 5 };
    const edge_cols = [_]C.Column{ .{ .data = .{ .int = &edge_b0 } }, .{ .data = .{ .int = &edge_b1 } } };
    const edge_tb: TupleBounds = .of(&edge_cols, 0, edge_b0.len);
    const edge_pack = Pack.init(edge_tb.ranges[0..edge_tb.len]).?;
    var edge_out: [6]u64 = undefined;
    var edge_ok: [6]bool = undefined;
    edge_pack.packBlock(
        &.{
            .{ .data = .{ .int = &.{ 9, 13, 10, 11, 10, 11 } } },
            .{ .data = .{ .int = &.{ 5, 5, 10, -1, 0, 9 } } },
        },
        .of(&.{ 0, 1, 2, 3, 4, 5 }),
        &edge_out,
        &edge_ok,
    );
    try t.expectEqualSlices(bool, &.{ false, false, false, false, true, true }, &edge_ok);
    try t.expectEqual(@as(u64, 0), edge_out[4]);
    try t.expectEqual(@as(u64, 19), edge_out[5]);

    const near_min = Pack.init(&.{
        .{ .lo = min_i64, .hi = min_i64 + 5 },
        .{ .lo = min_i64, .hi = min_i64 + 3 },
    }).?;
    var nm_out: [3]u64 = undefined;
    var nm_ok: [3]bool = undefined;
    near_min.packBlock(
        &.{
            .{ .data = .{ .int = &.{ min_i64, min_i64 + 6, max_i64 } } },
            .{ .data = .{ .int = &.{ min_i64, min_i64, min_i64 } } },
        },
        .of(&.{ 0, 1, 2 }),
        &nm_out,
        &nm_ok,
    );
    try t.expectEqualSlices(bool, &.{ true, false, false }, &nm_ok);
    try t.expectEqual(@as(u64, 0), nm_out[0]);

    const near_max = Pack.init(&.{
        .{ .lo = max_i64 - 5, .hi = max_i64 },
        .{ .lo = max_i64 - 3, .hi = max_i64 },
    }).?;
    var nx_out: [3]u64 = undefined;
    var nx_ok: [3]bool = undefined;
    near_max.packBlock(
        &.{
            .{ .data = .{ .int = &.{ max_i64, max_i64 - 6, min_i64 } } },
            .{ .data = .{ .int = &.{ max_i64, max_i64, max_i64 } } },
        },
        .of(&.{ 0, 1, 2 }),
        &nx_out,
        &nx_ok,
    );
    try t.expectEqualSlices(bool, &.{ true, false, false }, &nx_ok);
    try t.expectEqual(near_max.last, nx_out[0]);

    // TupleBounds merges empty + NULL-only shares preserving `nulls` and `len`.
    const c0: C.Column = .{ .valid = &.{0b101}, .data = .{ .int = &.{ 10, min_i64, 20 } } };
    const c1: C.Column = .{ .valid = &.{0b111}, .data = .{ .int = &.{ 5, max_i64, 1 } } };
    const b_left: TupleBounds = .of(&.{ c0, c1 }, 0, 2);
    const b_right: TupleBounds = .of(&.{ c0, c1 }, 2, 3);
    const merged = b_left.with(b_right);
    try t.expectEqual(@as(usize, 2), merged.rows);
    try t.expect(merged.nulls);
    try t.expect(merged.rising);
    try t.expectEqual(@as(i64, 10), merged.ranges[0].lo);
    try t.expectEqual(@as(i64, 20), merged.ranges[0].hi);
    try t.expectEqual(@as(i64, 1), merged.ranges[1].lo);
    try t.expectEqual(@as(i64, 5), merged.ranges[1].hi);
    const null_only: TupleBounds = .of(&.{ c0, c1 }, 1, 2);
    try t.expectEqual(@as(usize, 0), null_only.rows);
    try t.expect(null_only.nulls);
    const with_null_only = null_only.with(.of(&.{ c0, c1 }, 0, 1));
    try t.expectEqual(@as(usize, 1), with_null_only.rows);
    try t.expect(with_null_only.nulls);
    try t.expectEqual(@as(usize, 2), with_null_only.len);

    // 3-column pack preserves exact round-trip for every combination.
    const p3 = Pack.init(&.{ .{ .lo = -2, .hi = 2 }, .{ .lo = 10, .hi = 13 }, .{ .lo = 0, .hi = 2 } }).?;
    var seen: [60]bool = @splat(false);
    var x: i64 = -2;
    while (x <= 2) : (x += 1) {
        var y: i64 = 10;
        while (y <= 13) : (y += 1) {
            var z: i64 = 0;
            while (z <= 2) : (z += 1) {
                const pk = p3.atPlain(&.{
                    .{ .data = .{ .int = &.{x} } },
                    .{ .data = .{ .int = &.{y} } },
                    .{ .data = .{ .int = &.{z} } },
                }, 0);
                try t.expect(pk <= p3.last);
                try t.expect(!seen[@intCast(pk)]);
                seen[@intCast(pk)] = true;
            }
        }
    }
}

test "keys: packed bits and sorting handle all four modes across worker counts" {
    const t = std.testing;
    var arena_state: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var random: std.Random.DefaultPrng = .init(19);
    const Shape = struct {
        rows: usize,
        k0_span: usize,
        k1_span: usize,
        sorted: bool = false,
        once: bool = false,
        nulls: bool = false,
    };
    for ([_]Shape{
        .{ .rows = 100, .k0_span = 10, .k1_span = 10, .once = true, .sorted = true },
        .{ .rows = 100, .k0_span = 10, .k1_span = 10, .once = true },
        .{ .rows = 200, .k0_span = 5, .k1_span = 4, .sorted = true },
        .{ .rows = 300, .k0_span = 6, .k1_span = 5, .nulls = true },
        .{ .rows = 4000, .k0_span = 60, .k1_span = 50, .nulls = true },
    }) |shape| {
        _ = arena_state.reset(.retain_capacity);
        const k0 = try arena.alloc(i64, shape.rows);
        const k1 = try arena.alloc(i64, shape.rows);
        if (shape.once) {
            for (k0, k1, 0..) |*a, *b, i| {
                a.* = @intCast(i / shape.k1_span);
                b.* = @intCast(i % shape.k1_span);
            }
            if (!shape.sorted) {
                const idx = try arena.alloc(usize, shape.rows);
                for (idx, 0..) |*p, i| p.* = i;
                random.random().shuffle(usize, idx);
                const s0 = try arena.dupe(i64, k0);
                const s1 = try arena.dupe(i64, k1);
                for (idx, 0..) |from, i| {
                    k0[i] = s0[from];
                    k1[i] = s1[from];
                }
            }
        } else {
            for (k0, k1) |*a, *b| {
                a.* = @intCast(random.random().uintLessThan(usize, shape.k0_span));
                b.* = @intCast(random.random().uintLessThan(usize, shape.k1_span));
            }
            if (shape.sorted) {
                const pairs = try arena.alloc([2]i64, shape.rows);
                for (pairs, k0, k1) |*p, a, b| p.* = .{ a, b };
                std.mem.sort([2]i64, pairs, {}, struct {
                    fn lt(_: void, x: [2]i64, y: [2]i64) bool {
                        return if (x[0] != y[0]) x[0] < y[0] else x[1] < y[1];
                    }
                }.lt);
                for (pairs, k0, k1) |p, *a, *b| {
                    a.* = p[0];
                    b.* = p[1];
                }
            }
        }
        const v0 = try arena.alloc(u64, if (shape.nulls) shape.rows / 64 + 1 else 0);
        const v1 = try arena.alloc(u64, if (shape.nulls) shape.rows / 64 + 1 else 0);
        if (shape.nulls) {
            random.random().bytes(std.mem.sliceAsBytes(v0));
            random.random().bytes(std.mem.sliceAsBytes(v1));
            v0[0] |= 1;
            v1[0] |= 1;
        }
        const cols = [_]C.Column{
            .{ .valid = v0, .data = .{ .int = k0 } },
            .{ .valid = v1, .data = .{ .int = k1 } },
        };
        for ([_]usize{ 1, 3, 8, 32 }) |workers| {
            var tb: TupleBounds = .{};
            for (0..workers) |n| {
                const from, const to = (Share{ .n = n, .of = workers }).part(shape.rows);
                tb = tb.with(.of(&cols, from, to));
            }
            const pack = Pack.init(tb.ranges[0..tb.len]).?;
            const bounds: Bounds = .{
                .lo = 0,
                .hi = @intCast(pack.last),
                .rows = tb.rows,
                .nulls = tb.nulls,
                .rising = tb.rising,
            };
            var bits: Bits = try .init(t.allocator, bounds, workers);
            defer bits.deinit(t.allocator);
            for (0..4) |round| for (0..workers) |n| {
                const share: Share = .{ .n = n, .of = workers };
                switch (round) {
                    0 => bits.set.clear(share),
                    1 => bits.set.addPackedShare(&pack, &cols, share),
                    2 => bits.count(share),
                    else => bits.number(share),
                }
            };
            bits.len = bits.total();
            var rows: Rows = .{};
            defer rows.deinit(t.allocator);
            var sorting: Sorting = try .byPackedBits(t.allocator, &bits, &cols, pack, bounds, workers, &rows);
            defer sorting.deinit(t.allocator);
            const expected_how: @TypeOf(sorting.how) = if (shape.once and shape.sorted)
                .nothing
            else if (shape.once)
                .one_each
            else if (shape.sorted and !shape.nulls)
                .in_order
            else
                .parts;
            try t.expectEqual(expected_how, sorting.how);
            var at: usize = 0;
            var again = true;
            while (again) : (at += 1) {
                again = false;
                for (0..workers) |n| again = sorting.round(at, .{ .n = n, .of = workers }, &rows) or again;
            }
            var want: std.AutoHashMapUnmanaged(u64, std.ArrayList(u32)) = .empty;
            for (0..shape.rows) |row| if (pack.atBuild(&cols, row)) |pk| {
                const entry = try want.getOrPutValue(arena, pk, .empty);
                try entry.value_ptr.append(arena, @intCast(row));
            };
            try t.expectEqual(want.count(), bits.len);
            var it = want.iterator();
            while (it.next()) |entry| {
                const key: i64 = @intCast(entry.key_ptr.*);
                try t.expect(bits.set.has(key));
                const found = rows.of(bits.numberOf(key));
                try t.expectEqual(entry.value_ptr.items.len, found.len);
                for (entry.value_ptr.items, found.first..) |row, place| try t.expectEqual(row, rows.at(place));
            }
        }
    }
}

test "keys: a single key that may not fit into 64 bits with a sign is packed by how far it is from the smallest" {
    const t = std.testing;
    const least: i128 = -(std.math.pow(i128, 10, 38) - 1);
    try t.expectEqual(null, Pack.ofWide(least, -least));
    try t.expectEqual(null, Pack.ofWide(0, 1 << 64));
    for ([_]i128{ 0, 1 << 63, -5, least, -least - std.math.maxInt(u64) }) |lo| {
        const keys = [_]i128{ lo + 3, lo, lo + std.math.maxInt(u64), 0, lo + 3 };
        const held: [1]C.Column = .{.{ .valid = &.{0b10111}, .data = .{ .wide = &keys } }};
        const all: BoundsOf(i128) = .of(&keys, held[0].valid, 0, keys.len);
        const pack = Pack.ofWide(all.lo, all.hi).?;
        try t.expectEqual(std.math.maxInt(u64), pack.last);
        try t.expectEqual(null, pack.bounds(all));
        try t.expectEqual(keys.len, pack.rowsOf(&held));
        var packed_keys: [5]u64 = undefined;
        var there: [5]bool = undefined;
        pack.packRange(&held, 0, keys.len, &packed_keys, &there);
        try t.expectEqualSlices(bool, &.{ true, true, true, false, true }, &there);
        for (packed_keys, 0..) |key, row| if (there[row]) try t.expectEqual(key, pack.atBuild(&held, row).?);
        try t.expectEqual(null, pack.atBuild(&held, 3));
        try t.expectEqual(3, packed_keys[0]);
        // Just outside of them on both sides, as far away as a number can be, and one of them that is NULL.
        const asked = [_]i128{ lo - 1, lo + (1 << 64), std.math.minInt(i128), std.math.maxInt(i128), lo + 7, lo + 7 };
        const other: [1]C.Column = .{.{ .valid = &.{0b011111}, .data = .{ .wide = &asked } }};
        var found: [6]u64 = undefined;
        var inside: [6]bool = undefined;
        pack.packBlock(&other, .of(&.{ 0, 1, 2, 3, 4, 5 }), &found, &inside);
        try t.expectEqualSlices(bool, &.{ false, false, false, false, true, false }, &inside);
        try t.expectEqual(7, found[4]);
    }
}
