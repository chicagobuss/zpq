//! DISTINCT in an aggregate: which values each group has had.
//!
//! A group and one of its values are a pair, and every pair is kept once. What is kept is the group's number and a hash
//! of the value and the group's key. That hash can be undone: with the hash of the key it gives the value back. So it is
//! all there is to a number, and a pair takes twelve bytes. What doesn't fit into 64 bits lies beside it: the upper half
//! of a wide number, and for a text the text itself. Two pairs are the same only if all of it is. Nothing rests on
//! different values having different hashes.
//!
//! The pairs lie in the order of their hashes, each as close as can be behind the place that its hash says. So a table
//! grows in the place where it stands, and the pairs of one set go into another like two sorted lists into one.
//!
//! Each worker has a set that is small enough to stay close by. When it is full its pairs go to sets that all workers
//! have in common, a pair's hash saying to which. The groups have no part in that, so one group with a million values
//! is as much work for many workers as a million groups. What the calls come to is added up when no more rows come and
//! every pair is there once.
//!
//! Where the values come as codes and few groups have a few of them, most rows bring nothing new. A worker's `Marks`
//! say so without a look at the value.

const std = @import("std");
const c = @import("../contract.zig");
const bytes = @import("../../core/bytes.zig");
const rows = @import("rows.zig");
const block = @import("block.zig");
const turns_of = @import("turns.zig");
const Allocator = std.mem.Allocator;

/// How many pairs and how much text a worker keeps to itself. They have to stay in a cache of its own. It is as many in
/// every attempt: else a query could need less in one that comes before the last, and which limit is enough was luck.
const most_own = 12 << 10;
const most_own_text = 512 << 10;
/// If hardly any pair comes twice before a worker's set is full, looking for it there is work for nothing. So the next
/// ones are only listed, so many times over. Then it is tried again, since the rows further on may be of another kind.
const times_listed = 15;

/// What a hash doesn't say of a value.
pub fn Rest(comptime lane: c.Lane) type {
    return switch (lane) {
        .boolean, .int, .double => void,
        .wide => u64,
        .bytes => c.Text,
    };
}

pub fn Hashed(comptime lane: c.Lane) type {
    return struct { hash: u64, rest: Rest(lane) };
}

/// `key` is the hash of the group's key, and `text` that of the value if it is a text.
pub inline fn hashed(comptime lane: c.Lane, x: rows.Of(lane), key: u64, text: u64) Hashed(lane) {
    const word: u64 = switch (lane) {
        .boolean => @intFromBool(x),
        .int => @bitCast(x),
        .double => rows.canonDoubleBits(x),
        .wide => {
            const upper: u64 = @truncate(@as(u128, @bitCast(x)) >> 64);
            const lower: u64 = @truncate(@as(u128, @bitCast(x)));
            return .{ .hash = mix(lower ^ mix(upper ^ key)), .rest = upper };
        },
        .bytes => return .{ .hash = mix(text ^ key), .rest = x },
    };
    return .{ .hash = mix(word ^ key), .rest = {} };
}

/// The value again. Of zeros and NaNs, which there are several of, it is always the same one.
pub inline fn valueOf(comptime lane: c.Lane, from: Hashed(lane), key: u64) rows.Of(lane) {
    const word = unmix(from.hash);
    return switch (lane) {
        .boolean => word ^ key != 0,
        .int, .double => @bitCast(word ^ key),
        .wide => @bitCast(@as(u128, from.rest) << 64 | (word ^ mix(from.rest ^ key))),
        .bytes => from.rest,
    };
}

/// Each word becomes another one, and any bit of it changes all of them.
inline fn mix(word: u64) u64 {
    var x = word;
    x = (x ^ x >> 30) *% 0xbf58_476d_1ce4_e5b9;
    x = (x ^ x >> 27) *% 0x94d0_49bb_1331_11eb;
    return x ^ x >> 31;
}

/// What `mix` made this of.
inline fn unmix(word: u64) u64 {
    var x = word;
    x = (x ^ x >> 31 ^ x >> 62) *% 0x3196_42b2_d24d_8ec3;
    x = (x ^ x >> 27 ^ x >> 54) *% 0x96de_1b17_3f11_9089;
    return x ^ x >> 30 ^ x >> 60;
}

/// Which codes of a dictionary each of a worker's groups has had, for one DISTINCT argument. A pair that is marked is
/// in a set already, so its other rows can go.
pub const Marks = struct {
    /// By group and then by code: not zero if it was there. There are none if they would take too much.
    had: std.ArrayList(u8) = .empty,
    /// How many codes there are, and in which dictionary. Null if that has no name, and so only one tile.
    codes: usize = 0,
    dictionary: ?struct { segment: u64, id: u64 } = null,
    /// How many bytes they may take. Then they stay in a cache that is the worker's own.
    most: usize,

    pub fn deinit(marks: *Marks, a: Allocator) void {
        marks.had.deinit(a);
        marks.* = .{ .most = 0 };
    }

    /// Get ready for a tile's argument.
    pub fn start(marks: *Marks, arg: ?c.Column, input: c.Tile) void {
        const dictionary = if (block.Codes.of(arg orelse return)) |codes| codes.dictionary else {
            marks.codes = 0;
            return;
        };
        if (dictionary.id) |id| if (marks.dictionary) |last|
            if (last.segment == input.segment and last.id == id) return;
        marks.dictionary = if (dictionary.id) |id| .{ .segment = input.segment, .id = id } else null;
        marks.had.clearRetainingCapacity();
        marks.codes = switch (dictionary.values) {
            inline else => |values| values.len,
        };
        // Clearing more than there are rows is no less work than what it saves.
        if (dictionary.id == null and marks.codes > input.len) marks.codes = 0;
    }

    /// Whether so many groups have marks, or can.
    pub fn have(marks: *Marks, a: Allocator, groups: usize) !bool {
        if (marks.codes == 0) return false;
        const want = std.math.mul(usize, groups, marks.codes) catch return false;
        if (want <= marks.had.items.len) return true;
        if (want > marks.most) return false;
        try marks.had.appendNTimes(a, 0, want - marks.had.items.len);
        return true;
    }

    /// Whether none of these codes is new to the first group.
    pub fn known(marks: *const Marks, codes: []const u32) bool {
        var all: u8 = 1;
        for (codes) |code| all &= marks.had.items[code];
        return all != 0;
    }

    /// Mark some rows' pairs. Those that weren't move to the front, and it returns how many there are.
    pub fn fresh(marks: *Marks, codes: []const u32, lanes: []u32, groups: []u32) usize {
        var n: usize = 0;
        for (lanes, groups) |lane, group| {
            const had = &marks.had.items[group * marks.codes + codes[lane]];
            lanes[n] = lane;
            groups[n] = group;
            n += @intFromBool(had.* == 0);
            had.* = 1;
        }
        return n;
    }
};

pub const Set = struct {
    /// By place. Where there is no pair the hash is the last there can be, and the group none.
    hashes: []align(line) u64 = &.{},
    groups: []align(line) u32 = &.{},
    /// Of a wide number the upper half, of a text where it stands. Empty for all others.
    rests: []u64 = &.{},
    text: std.ArrayList(u8) = .empty,
    /// The lists have as many places, or more if there was no room for all of them to grow.
    places: usize = 0,
    len: usize = 0,
    /// All hashes begin with the same bits, so many of them.
    alike: u6 = 0,
    /// Whether it is one worker's own, and takes only so much.
    own: bool = false,
    /// Whether to take as little memory as can be, as in `Lease.least`.
    least: bool = false,
    /// How often it is still to be filled with pairs as they come, side by side from the first place on. Then it isn't a
    /// set, but only what `Shared.take` is given.
    listed: u8 = 0,
    /// How many pairs came since it was empty, those included that were there.
    came: usize = 0,

    const none = std.math.maxInt(u32);
    const last = std.math.maxInt(u64);
    /// How many places are looked at in one step. Their hashes are one cache line, and their groups half of one.
    const wide = 8;
    const line = wide * @sizeOf(u64);
    const Hashes = @Vector(wide, u64);
    const Groups = @Vector(wide, u32);

    pub fn deinit(set: *Set, a: Allocator) void {
        a.free(set.hashes);
        a.free(set.groups);
        a.free(set.rests);
        set.text.deinit(a);
        set.* = .{ .alike = set.alike, .own = set.own, .least = set.least };
    }

    /// Forget the pairs, but not the room they had.
    fn empty(set: *Set) void {
        @memset(set.hashes[0..set.places], last);
        @memset(set.groups[0..set.places], none);
        set.text.clearRetainingCapacity();
        set.len = 0;
        set.came = 0;
    }

    /// The same once all pairs are with the others. Says how the next ones come in.
    fn given(set: *Set, comptime lane: c.Lane) void {
        // A text is copied once it isn't there, and that costs more than to look for it.
        const alone = lane != .bytes and set.len == most_own and set.came < 2 * set.len;
        const listed: u8 = if (set.listed > 0) set.listed - 1 else if (alone) times_listed else 0;
        if (listed > 0) {
            set.len = 0;
            set.came = 0;
        } else set.empty();
        set.listed = listed;
    }

    /// Add pairs that aren't there yet. How many of them it got through before one didn't fit, which only happens to a
    /// worker's own set.
    pub fn add(
        set: *Set,
        comptime lane: c.Lane,
        a: Allocator,
        hashes: []const u64,
        groups: []const u32,
        rests: []const Rest(lane),
    ) !usize {
        if (set.listed > 0) {
            const n = @min(hashes.len, most_own - set.len);
            @memcpy(set.hashes[set.len..][0..n], hashes[0..n]);
            @memcpy(set.groups[set.len..][0..n], groups[0..n]);
            if (lane == .wide) @memcpy(set.rests[set.len..][0..n], rests[0..n]);
            set.len += n;
            return n;
        }
        if (set.own) set.came += hashes.len;
        for (hashes, groups, rests, 0..) |hash, group, rest, i| {
            // By the time it is this one's turn, its places had better be here. They are asked for as if only to read
            // them: some processors take no notice if it is to write and the page isn't at hand.
            if (i + 16 < hashes.len and set.places > 0) {
                const at = set.home(hashes[i + 16]);
                @prefetch(&set.hashes[at], .{});
                @prefetch(&set.groups[at], .{});
            }
            if (!try set.put(lane, a, hash, group, rest)) {
                set.came -= hashes.len - i;
                return i;
            }
        }
        return hashes.len;
    }

    /// Whether the pair is there now. It isn't if this set may not take more.
    inline fn put(set: *Set, comptime lane: c.Lane, a: Allocator, hash: u64, group: u32, rest: Rest(lane)) !bool {
        while (true) {
            if (set.places > 0) {
                var at = set.placeOf(hash);
                while (set.hashes[at] == hash and set.groups[at] != none) : (at += 1) {
                    if (set.groups[at] == group and set.has(lane, at, rest)) return true;
                }
                if (set.own and set.len > 0) {
                    const full = if (lane == .bytes) set.text.items.len + rest.len > most_own_text else false;
                    if (full or set.len == most_own) return false;
                }
                const free = set.freeFrom(at);
                // The last few places stay empty.
                if (set.len < set.most() and free + wide < set.places) {
                    const word = try set.keep(lane, a, rest);
                    insert(u64, set.hashes, at, free, hash);
                    insert(u32, set.groups, at, free, group);
                    if (Rest(lane) != void) insert(u64, set.rests, at, free, word);
                    set.len += 1;
                    return true;
                }
            }
            try set.grow(Rest(lane) != void, a);
        }
    }

    /// The first empty place from this one on.
    inline fn freeFrom(set: *const Set, at: usize) usize {
        var first = at / wide * wide;
        var before: u8 = @truncate((@as(u16, 1) << @intCast(at % wide)) - 1);
        while (true) {
            const several: Groups = set.groups[first..][0..wide].*;
            const taken = @as(u8, @bitCast(several != @as(Groups, @splat(none)))) | before;
            if (taken != 0xff) return first + @ctz(~taken);
            before = 0;
            first += wide;
        }
    }

    /// Move what stands from `at` up to the empty place by one, and put `x` before it. `wide` places from `at` on are
    /// there. Mostly it is only a few that move, and nobody could foretell how many.
    inline fn insert(comptime T: type, list: []T, at: usize, free: usize, x: T) void {
        var from = free;
        while (from - at >= wide) {
            from -= wide - 1;
            const several: @Vector(wide - 1, T) = list[from..][0 .. wide - 1].*;
            list[from + 1 ..][0 .. wide - 1].* = several;
        }
        const V = @Vector(wide, T);
        const old: V = list[at..][0..wide].*;
        const moved = std.simd.shiftElementsRight(old, 1, x);
        const places: @Vector(wide, T) = std.simd.iota(T, wide);
        list[at..][0..wide].* = @select(T, places <= @as(V, @splat(@intCast(from - at))), moved, old);
    }

    /// Where a pair would stand if it had no others before it.
    inline fn home(set: *const Set, hash: u64) usize {
        return @intCast(@as(u128, hash << set.alike) * (set.places - tail(set.places)) >> 64);
    }

    /// The first place whose hash isn't smaller than this one. The last few are always empty, so there is one.
    inline fn placeOf(set: *const Set, hash: u64) usize {
        const from = set.home(hash);
        var first = from / wide * wide;
        // What stands before the place that the hash says is smaller, or nothing.
        var before: u8 = @truncate((@as(u16, 1) << @intCast(from % wide)) - 1);
        while (true) {
            const several: Hashes = set.hashes[first..][0..wide].*;
            const smaller = @as(u8, @bitCast(several < @as(Hashes, @splat(hash)))) | before;
            if (smaller != 0xff) return first + @ctz(~smaller);
            before = 0;
            first += wide;
        }
    }

    /// Behind the places that a hash can say come some for those that find theirs taken. More would hardly ever be used.
    /// If they aren't enough the table grows, and they with it.
    fn tail(places: usize) usize {
        return 32 + places / 64;
    }

    /// How many places come next. Twice as many would stand empty for long. If memory is short it goes in small steps.
    fn more(set: *const Set, places: usize) usize {
        if (places < 1024) return @max(128, 2 * places);
        return (places + places / @as(usize, if (set.least) 16 else 4)) / wide * wide;
    }

    /// With how many pairs it grows. The fuller it is, the more of them have to move for the next one. If memory is
    /// short it is about a hundred each time.
    inline fn most(set: *const Set) usize {
        const all = set.places - tail(set.places);
        return if (set.least) all / 16 * 15 else all / 4 * 3;
    }

    inline fn has(set: *const Set, comptime lane: c.Lane, at: usize, rest: Rest(lane)) bool {
        return switch (lane) {
            .boolean, .int, .double => true,
            .wide => set.rests[at] == rest,
            .bytes => set.rests[at] >> 40 == @min(rest.len, long) and bytes.keyEql(set.textAt(at), rest),
        };
    }

    inline fn restAt(set: *const Set, comptime lane: c.Lane, at: usize) Rest(lane) {
        return switch (lane) {
            .boolean, .int, .double => {},
            .wide => set.rests[at],
            .bytes => set.textAt(at),
        };
    }

    /// A text's length has the upper 24 bits, and where it begins the others. Of one that is too long for that the length
    /// stands in front of it.
    const long = (1 << 24) - 1;

    fn textAt(set: *const Set, at: usize) c.Text {
        const begin: usize = @intCast(set.rests[at] & (1 << 40) - 1);
        const short = set.rests[at] >> 40;
        const len = if (short < long) short else std.mem.readInt(u64, set.text.items[begin - 8 ..][0..8], .little);
        return set.text.items[begin..][0..@intCast(len)];
    }

    /// What stands beside the hash. The text itself is copied.
    inline fn keep(set: *Set, comptime lane: c.Lane, a: Allocator, rest: Rest(lane)) !u64 {
        if (lane == .wide) return rest;
        if (lane != .bytes) return 0;
        const list = &set.text;
        const front: usize = if (rest.len < long) 0 else 8;
        const needed = list.items.len + front + rest.len;
        if (needed >= 1 << 40) return error.OutOfMemory;
        if (needed > list.capacity) {
            var capacity = list.capacity;
            while (capacity < needed) capacity = if (capacity < 1024) capacity + 256 else capacity + capacity / 4;
            try list.ensureTotalCapacityPrecise(a, capacity);
        }
        if (front > 0) list.appendSliceAssumeCapacity(&std.mem.toBytes(std.mem.nativeToLittle(u64, rest.len)));
        const begin = list.items.len;
        list.appendSliceAssumeCapacity(rest);
        return @as(u64, @min(rest.len, long)) << 40 | begin;
    }

    /// More places for the same pairs, which hardly ever takes more than one step. An attempt that gets no room for them
    /// ends, and nobody looks at the set again.
    fn grow(set: *Set, with_rests: bool, a: Allocator) !void {
        while (true) {
            const places = set.more(set.places);
            set.hashes = try a.realloc(set.hashes, places);
            set.groups = try a.realloc(set.groups, places);
            if (with_rests) set.rests = try a.realloc(set.rests, places);
            // All pairs go to the end first, from the last one on. What is empty is written too, and then again.
            var to = places;
            var from = set.places;
            while (from > 0) {
                from -= 1;
                const group = set.groups[from];
                set.hashes[to - 1] = set.hashes[from];
                set.groups[to - 1] = group;
                if (with_rests) set.rests[to - 1] = set.rests[from];
                to -= @intFromBool(group != none);
            }
            set.places = places;
            if (set.spread(with_rests, to)) return;
        }
    }

    /// Bring the pairs from `first` on, which have no gaps, to their places. False if the last of them come too close to
    /// the end. Then they stand in their order somewhere.
    fn spread(set: *Set, with_rests: bool, first: usize) bool {
        const hashes = set.hashes[0..set.places];
        const groups = set.groups[0..set.places];
        var at: usize = 0;
        for (first..set.places) |from| {
            const hash = hashes[from];
            const group = groups[from];
            const to = @max(at, set.home(hash));
            const fits = to <= from and to + wide < set.places;
            const gap = if (fits) to - at else from - at;
            // Most gaps are short, and whoever asks how short is often wrong.
            if (from - at >= 4) {
                hashes[at..][0..4].* = @splat(last);
                groups[at..][0..4].* = @splat(none);
            }
            if (gap > 4 or from - at < 4) {
                @memset(hashes[at..][0..gap], last);
                @memset(groups[at..][0..gap], none);
            }
            if (!fits) return false;
            hashes[to] = hash;
            groups[to] = group;
            if (with_rests) set.rests[to] = set.rests[from];
            at = to + 1;
        }
        @memset(hashes[at..], last);
        @memset(groups[at..], none);
        return true;
    }

    /// Some of its pairs side by side.
    pub fn Some(comptime lane: c.Lane) type {
        return struct {
            hashes: [rows.block]u64 = undefined,
            groups: [rows.block]u32 = undefined,
            rests: [rows.block]Rest(lane) = undefined,
        };
    }

    /// The next pairs between two places, and how many they are. None if there are no more.
    pub fn next(set: *const Set, comptime lane: c.Lane, from: *usize, to: usize, some: *Some(lane)) usize {
        var n: usize = 0;
        var at = from.*;
        while (at < to and n < rows.block) : (at += 1) {
            some.hashes[n] = set.hashes[at];
            some.groups[n] = set.groups[at];
            const there = set.groups[at] != none;
            if (Rest(lane) != void and there) some.rests[n] = set.restAt(lane, at);
            n += @intFromBool(there);
        }
        from.* = at;
        return n;
    }
};

/// The sets that the workers have in common.
pub const Shared = struct {
    /// None until a worker brings pairs. If there are several workers they have to be there before.
    sets: []Set = &.{},
    locks: []turns_of.Lock = &.{},
    /// Whether to take as little memory as can be, as in `Lease.least`.
    least: bool = false,

    /// As many for any number of workers, so that the pairs take the same memory.
    const bits = 6;
    pub const count = 1 << bits;

    pub fn init(shared: *Shared, a: Allocator) !void {
        const locks = try a.alloc(turns_of.Lock, count);
        errdefer a.free(locks);
        shared.sets = try a.alloc(Set, count);
        shared.locks = locks;
        @memset(shared.sets, .{ .alike = bits, .least = shared.least });
        @memset(shared.locks, .{});
    }

    pub fn deinit(shared: *Shared, a: Allocator) void {
        for (shared.sets) |*set| set.deinit(a);
        a.free(shared.sets);
        a.free(shared.locks);
        shared.* = .{};
    }

    /// Move all pairs of a worker's own set here. `names` has what its groups are called here, if they aren't called the
    /// same. Workers do well to begin at different shares.
    pub fn take(shared: *Shared, comptime lane: c.Lane, a: Allocator, own: *Set, names: ?[]const u32, begin: usize) !void {
        if (shared.sets.len == 0) try shared.init(a);
        if (own.len == 0) return;
        const list: ?Listed = if (own.listed > 0) .of(own) else null;
        var left: [count]u32 = undefined;
        for (&left, begin..) |*share, n| share.* = @intCast(n % count);
        var turns: turns_of.Turns = .{ .locks = shared.locks, .left = &left };
        while (turns.next()) |share| {
            defer shared.locks[share].give();
            var from: usize, const to: usize = if (list) |by| .{ if (share == 0) 0 else by.ends[share - 1], by.ends[share] } else .{
                own.placeOf(@as(u64, share) << (64 - bits)),
                if (share + 1 == count) own.places else own.placeOf(@as(u64, share + 1) << (64 - bits)),
            };
            var some: Set.Some(lane) = undefined;
            while (true) {
                const n = if (list) |*by| by.next(lane, own, &from, to, &some) else own.next(lane, &from, to, &some);
                if (n == 0) break;
                if (names) |by_group| for (some.groups[0..n]) |*group| {
                    group.* = by_group[group.*];
                };
                const got = try shared.sets[share].add(lane, a, some.hashes[0..n], some.groups[0..n], some.rests[0..n]);
                std.debug.assert(got == n);
            }
        }
        own.given(lane);
    }

    /// Which of the pairs that a worker only listed go to which share.
    const Listed = struct {
        /// The pairs by number, those of the first share first, and where those of each end.
        pairs: [most_own]u16,
        ends: [count]u16,

        fn of(own: *const Set) Listed {
            var list: Listed = .{ .pairs = undefined, .ends = @splat(0) };
            for (own.hashes[0..own.len]) |hash| list.ends[@intCast(hash >> (64 - bits))] += 1;
            var begin: u16 = 0;
            for (&list.ends) |*end| {
                begin += end.*;
                end.* = begin - end.*;
            }
            for (own.hashes[0..own.len], 0..) |hash, pair| {
                const end = &list.ends[@intCast(hash >> (64 - bits))];
                list.pairs[end.*] = @intCast(pair);
                end.* += 1;
            }
            return list;
        }

        fn next(list: *const Listed, comptime lane: c.Lane, own: *const Set, from: *usize, to: usize, some: *Set.Some(lane)) usize {
            const pairs = list.pairs[from.*..@min(to, from.* + rows.block)];
            for (pairs, some.hashes[0..pairs.len], some.groups[0..pairs.len]) |pair, *hash, *group| {
                hash.* = own.hashes[pair];
                group.* = own.groups[pair];
            }
            if (Rest(lane) != void) for (pairs, some.rests[0..pairs.len]) |pair, *rest| {
                rest.* = own.restAt(lane, pair);
            };
            from.* += pairs.len;
            return pairs.len;
        }
    };
};

test "distinct: a value comes back from its hash" {
    const t = std.testing;
    var prng: std.Random.DefaultPrng = .init(1);
    const random = prng.random();
    try t.expectEqual(@as(u64, 0), unmix(mix(0)));
    for (0..2000) |i| {
        const key = random.int(u64);
        try t.expectEqual(key, unmix(mix(key)));
        const word: i64 = if (i < 100) @as(i64, @intCast(i)) - 50 else random.int(i64);
        try t.expectEqual(word, valueOf(.int, hashed(.int, word, key, 0), key));
        const wide = random.int(i128) >> @intCast(i % 128);
        try t.expectEqual(wide, valueOf(.wide, hashed(.wide, wide, key, 0), key));
        const double = @as(f64, @floatFromInt(word)) / 8;
        try t.expectEqual(double, valueOf(.double, hashed(.double, double, key, 0), key));
        try t.expectEqual(i % 2 == 0, valueOf(.boolean, hashed(.boolean, i % 2 == 0, key, 0), key));
    }
    const zero = valueOf(.double, hashed(.double, -0.0, 7, 0), 7);
    try t.expectEqual(@as(u64, 0), @as(u64, @bitCast(zero)));
    const other_nan: f64 = @bitCast(@as(u64, 0xfff8_0000_0000_0001));
    try t.expectEqual(hashed(.double, std.math.nan(f64), 7, 0), hashed(.double, other_nan, 7, 0));
}

/// A set's pairs have to stand in order, and at the end there have to be enough empty places.
fn expectOrder(set: *const Set) !void {
    const t = std.testing;
    var before: u64 = 0;
    var free: usize = 0; // where the next pair would stand if its hash let it
    var len: usize = 0;
    for (set.hashes[0..set.places], set.groups[0..set.places], 0..) |hash, group, at| {
        if (group == Set.none) {
            try t.expectEqual(@as(u64, Set.last), hash);
            continue;
        }
        try t.expect(before <= hash);
        try t.expectEqual(@max(free, set.home(hash)), at);
        before = hash;
        free = at + 1;
        len += 1;
    }
    try t.expectEqual(set.len, len);
    try t.expect(free + Set.wide <= set.places);
}

test "distinct: the workers' sets together have every pair once" {
    const t = std.testing;
    const a = t.allocator;
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const keys = [_]u64{ 0, 11, std.math.maxInt(u64) };
    // What the groups are called by each worker, and by all.
    const names = [_][3]u32{ .{ 700, 5, 9 }, .{ 5, 9, 700 } };
    const of_worker = [_][3]u32{ .{ 0, 1, 2 }, .{ 2, 0, 1 } };
    inline for (.{ .int, .wide, .bytes }) |lane| {
        const V = rows.Of(lane);
        var values: [30_000]V = undefined;
        for (&values, 0..) |*x, i| x.* = switch (lane) {
            .int => @as(i64, @intCast(i * i)) - 7,
            // Every four have the same lower half, and many the same upper one.
            .wide => @as(i128, @intCast(i % 4)) << 64 | @as(i128, @intCast(i / 4)),
            .bytes => try std.fmt.allocPrint(arena.allocator(), "{d}{s}", .{ i, "text"[0 .. i % 5] }),
            else => comptime unreachable,
        };
        var own: [2]Set = @splat(.{ .own = true });
        defer for (&own) |*set| set.deinit(a);
        var shared: Shared = .{};
        defer shared.deinit(a);
        var given: usize = 0;
        var listed: usize = 0;
        for (0..2) |_| for (&own, names, of_worker, 0..) |*set, called, groups, worker| for (values, 0..) |x, i| {
            if (i % 3 == worker) continue; // each has some that the other one hasn't
            const g = i % 2 + i % 7 / 6;
            const pair = hashed(lane, x, keys[g], if (lane == .bytes) std.hash.Wyhash.hash(0, x) else 0);
            while (try set.add(lane, a, &.{pair.hash}, &.{groups[g]}, &.{pair.rest}) == 0) {
                if (set.listed == 0) try expectOrder(set) else listed += 1;
                try shared.take(lane, a, set, &called, worker * 40);
                try t.expectEqual(0, set.len);
                given += 1;
            }
        };
        try t.expect(given >= 4);
        try t.expect((listed > 0) == (lane != .bytes));
        for (&own, names, 0..) |*set, called, worker| try shared.take(lane, a, set, &called, worker);
        var seen: [values.len]bool = @splat(false);
        var some: Set.Some(lane) = undefined;
        for (shared.sets, 0..) |*set, share| {
            try expectOrder(set);
            var from: usize = 0;
            while (true) {
                const n = set.next(lane, &from, set.places, &some);
                if (n == 0) break;
                for (some.hashes[0..n], some.groups[0..n], some.rests[0..n]) |hash, group, rest| {
                    try t.expectEqual(share, hash >> 58);
                    const g: usize = switch (group) {
                        700 => 0,
                        5 => 1,
                        9 => 2,
                        else => return error.UnknownGroup,
                    };
                    const x = valueOf(lane, .{ .hash = hash, .rest = rest }, keys[g]);
                    const i: usize = switch (lane) {
                        .int => std.math.sqrt(@as(u64, @intCast(x + 7))),
                        .wide => @intCast((x & std.math.maxInt(u64)) * 4 + (x >> 64)),
                        .bytes => try std.fmt.parseInt(usize, std.mem.trimEnd(u8, x, "tex"), 10),
                        else => comptime unreachable,
                    };
                    if (lane == .bytes) try t.expectEqualStrings(values[i], x) else try t.expectEqual(values[i], x);
                    try t.expect(!seen[i] and g == i % 2 + i % 7 / 6);
                    seen[i] = true;
                }
            }
        }
        for (seen) |one| try t.expect(one);
    }
}

test "distinct: a worker looks for its pairs only as long as it finds some" {
    const t = std.testing;
    const a = t.allocator;
    // How often each pair comes before the next one does, and in how many of the rounds they are only listed.
    for ([_]usize{ 1, 2, 3 }, [_]usize{ 2 * times_listed, 0, 0 }) |times, want| {
        var own: Set = .{ .own = true };
        defer own.deinit(a);
        var shared: Shared = .{};
        defer shared.deinit(a);
        var listed: usize = 0;
        var rounds: usize = 0;
        var pair: u64 = 0;
        while (rounds < 2 * (times_listed + 1)) : (pair += 1) for (0..times) |_| {
            while (try own.add(.int, a, &.{mix(pair)}, &.{3}, &.{{}}) == 0) {
                listed += @intFromBool(own.listed > 0);
                rounds += 1;
                try shared.take(.int, a, &own, null, 0);
            }
        };
        try t.expectEqual(want, listed);
        try shared.take(.int, a, &own, null, 0);
        var all: usize = 0;
        for (shared.sets) |*set| all += set.len;
        try t.expectEqual(pair, all);
    }
}

test "distinct: pairs whose hashes are equal stay apart, also where the table ends" {
    const t = std.testing;
    const a = t.allocator;
    for ([_]u64{ 0, 1 << 63, Set.last }) |hash| {
        var set: Set = .{};
        defer set.deinit(a);
        for (0..2) |_| for (0..300) |i| {
            const group: u32 = @intCast(i % 3);
            try t.expectEqual(1, try set.add(.wide, a, &.{hash}, &.{group}, &.{i / 3}));
            try t.expectEqual(1, try set.add(.wide, a, &.{hash - @intFromBool(hash > 0)}, &.{group}, &.{i / 3}));
        };
        try t.expectEqual(@as(usize, if (hash > 0) 600 else 300), set.len);
        try expectOrder(&set);
        var texts: Set = .{};
        defer texts.deinit(a);
        for (0..2) |_| for ([_]c.Text{ "", "a", "b", "ab", "a\x00" }) |x|
            try t.expectEqual(1, try texts.add(.bytes, a, &.{hash}, &.{4}, &.{x}));
        try t.expectEqual(5, texts.len);
    }
}

test "distinct: a text can be longer than its place says" {
    const t = std.testing;
    const a = t.allocator;
    const text = try a.alloc(u8, Set.long + 1);
    defer a.free(text);
    @memset(text, 'x');
    var set: Set = .{ .own = true };
    defer set.deinit(a);
    for ([_]usize{ Set.long + 1, Set.long, Set.long - 1 }) |len| {
        // Alone in it, one that is longer than all may be together still finds room.
        set.empty();
        for (0..2) |_| try t.expectEqual(1, try set.add(.bytes, a, &.{5}, &.{0}, &.{text[0..len]}));
        try t.expectEqual(1, set.len);
        try t.expectEqualStrings("yes", if (std.mem.eql(u8, text[0..len], set.textAt(set.home(5)))) "yes" else "no");
        try t.expectEqual(0, try set.add(.bytes, a, &.{5}, &.{0}, &.{"y"}));
    }
}
