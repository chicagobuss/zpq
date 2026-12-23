//! The keys of a join's held side: which there are, and which rows have them. Each key has a number. `Bits` gives whole
//! numbers theirs, counted from the smallest key on, `key_table.zig` any other key, and `Rows` says which rows a number
//! stands for.
//!
//! All workers fill both, in rounds. A round may begin when every worker is through with the one before.
const std = @import("std");
const C = @import("../contract.zig");
const R = @import("rows.zig");
const Table = @import("key_table.zig").Table;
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
pub const Bounds = struct {
    lo: i64 = std.math.maxInt(i64),
    hi: i64 = std.math.minInt(i64),
    /// How many rows have a key.
    rows: usize = 0,
    nulls: bool = false,
    /// No key is smaller than the one before it.
    rising: bool = true,

    pub fn of(keys: []const i64, valid: []const u64, from: usize, to: usize) Bounds {
        var all: Bounds = .{};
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
        var before: i64 = std.math.minInt(i64);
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
    pub fn with(a: Bounds, b: Bounds) Bounds {
        return .{
            .lo = @min(a.lo, b.lo),
            .hi = @max(a.hi, b.hi),
            .rows = a.rows + b.rows,
            .nulls = a.nulls or b.nulls,
            .rising = a.rising and b.rising and (a.rows == 0 or b.rows == 0 or a.hi <= b.lo),
        };
    }

    /// Whether the rows lie in the order of their keys, with none in between that has no key.
    pub fn inOrder(b: Bounds) bool {
        return b.rising and !b.nulls;
    }
};

/// One bit for each value from the smallest to the largest key, and for every 64 of them how many keys come before.
pub const Bits = struct {
    lo: i64,
    /// How far the largest key is from the smallest.
    last: u64,
    words: []u64,
    before: []u32,
    /// By worker, how many keys are in its share.
    counts: []usize,
    /// Of all shares. Known once every worker has counted.
    len: usize = 0,

    /// So many bytes stay near one core. Up to there bits find a key several times faster than a table, however little
    /// the table takes. The number is fixed, so that the choice is the same on every machine.
    const near = 1 << 20;

    /// Whether they are the way to find these keys, if a table takes `table_bytes`. By the rows of all workers together,
    /// never by what one of them has seen or by the memory that is left.
    pub fn suit(bounds: Bounds, table_bytes: u64) bool {
        return wordsFor(bounds) * (@sizeOf(u64) + @sizeOf(u32)) <= @max(near, table_bytes);
    }

    fn wordsFor(bounds: Bounds) u64 {
        std.debug.assert(bounds.rows > 0);
        return @as(u64, @bitCast(bounds.hi -% bounds.lo)) / 64 + 1;
    }

    pub fn init(allocator: Allocator, bounds: Bounds, workers: usize) !Bits {
        const n: usize = @intCast(wordsFor(bounds));
        const words = try allocator.alloc(u64, n);
        errdefer allocator.free(words);
        const before = try allocator.alloc(u32, n);
        errdefer allocator.free(before);
        return .{
            .lo = bounds.lo,
            .last = @bitCast(bounds.hi -% bounds.lo),
            .words = words,
            .before = before,
            .counts = try allocator.alloc(usize, workers),
        };
    }

    pub fn deinit(b: *Bits, allocator: Allocator) void {
        allocator.free(b.words);
        allocator.free(b.before);
        allocator.free(b.counts);
        b.* = undefined;
    }

    /// The first round.
    pub fn clear(b: *const Bits, share: Share) void {
        const from, const to = share.part(b.words.len);
        @memset(b.words[from..to], 0);
    }

    /// The second round: each worker sets the keys of its share of the rows.
    pub fn set(b: *const Bits, keys: C.Column, share: Share) void {
        setBits(b.words, b.lo, 0, keys, share);
    }

    /// The third round.
    pub fn count(b: *const Bits, share: Share) void {
        const from, const to = share.part(b.words.len);
        var n: usize = 0;
        for (b.words[from..to]) |word| n += @popCount(word);
        b.counts[share.n] = n;
        for (b.counts[share.of..]) |*rest| rest.* = 0;
    }

    pub fn total(b: *const Bits) usize {
        var n: usize = 0;
        for (b.counts) |each| n += each;
        return n;
    }

    /// The fourth round, after which `find` may be asked.
    pub fn number(b: *const Bits, share: Share) void {
        const from, const to = share.part(b.words.len);
        var n: usize = 0;
        for (b.counts[0..share.n]) |each| n += each;
        for (b.words[from..to], b.before[from..to]) |word, *before| {
            before.* = @intCast(n);
            n += @popCount(word);
        }
    }

    pub inline fn find(b: *const Bits, key: i64) u32 {
        // A key below the smallest one wraps around to beyond the largest.
        const place: u64 = @bitCast(key -% b.lo);
        if (place > b.last) return none;
        const at: usize = @intCast(place / 64);
        const word = b.words[at];
        const bit = @as(u64, 1) << @truncate(place);
        const n = b.before[at] + @popCount(word & (bit - 1));
        return if (word & bit != 0) n else none;
    }

    /// Soon `find` will be asked for this one.
    pub inline fn fetch(b: *const Bits, key: i64) void {
        const place: u64 = @bitCast(key -% b.lo);
        if (place > b.last) return;
        @prefetch(&b.words[@intCast(place / 64)], .{});
        @prefetch(&b.before[@intCast(place / 64)], .{});
    }

    /// For a reader, which may leave out what isn't in it.
    pub fn membership(b: *const Bits) C.Membership {
        const hi: i64 = b.lo +% @as(i64, @bitCast(b.last));
        if (b.last == b.len - 1) return .{ .range = .{ .lo = b.lo, .hi = hi } };
        return .{ .dense = .{ .base = b.lo, .bits = b.words } };
    }
};

/// Sets the bit of each key in a worker's share of the rows, one for `1 << shift` values from `lo` on.
pub fn setBits(words: []u64, lo: i64, shift: u6, column: C.Column, share: Share) void {
    const keys = column.data.int;
    const from, const to = share.part(keys.len);
    var at: usize = 0;
    var new: u64 = 0;
    for (keys[from..to], from..) |key, row| {
        if (!R.valid(column.valid, row)) continue;
        const place = @as(u64, @bitCast(key -% lo)) >> shift;
        const word: usize = @intCast(place / 64);
        if (word != at) {
            addBits(&words[at], new, share);
            at = word;
            new = 0;
        }
        new |= @as(u64, 1) << @truncate(place);
    }
    addBits(&words[at], new, share);
}

/// Keys that come again and again are only read, or all workers would wait for the same few words.
inline fn addBits(word: *u64, new: u64, share: Share) void {
    if (share.of == 1) {
        word.* |= new;
    } else if (@atomicLoad(u64, word, .monotonic) & new != new) {
        _ = @atomicRmw(u64, word, .Or, new, .monotonic);
    }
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
            return if (R.valid(b.valid, row)) b.bits.find(b.keys[row]) else none;
        }
        inline fn fetch(b: @This(), row: usize) void {
            b.bits.fetch(b.keys[row]);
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
    /// By worker and part: how many rows, and from the second round on where the next one goes.
    tally: []u32 = &.{},
    place: []u32 = &.{},
    /// By place: the row, and what `shift` cuts off its key's number.
    moved: []u32 = &.{},
    rest: []u16 = &.{},
    next: std.atomic.Value(usize) = .init(0),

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
        s.tally = try allocator.alloc(u32, workers * s.parts);
        s.place = try allocator.alloc(u32, workers * s.parts);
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
        const keys = s.from.bits.keys;
        const from, const to = share.part(s.len);
        var number: ?u32 = null;
        for (from..to) |row| {
            if (row > 0 and keys[row] == keys[row - 1]) continue;
            number = if (number) |before| before + 1 else s.from.bits.bits.find(keys[row]);
            rows.first[number.?] = @intCast(row);
        }
    }

    fn count(s: *const Sorting, from: anytype, share: Share) void {
        const tally = s.tally[share.n * s.parts ..][0..s.parts];
        @memset(tally, 0);
        var each = s.numbers(from, share);
        while (each.next()) |row| tally[row.number >> s.shift] += 1;
    }

    fn move(s: *const Sorting, from: anytype, share: Share) void {
        const place = s.place[share.n * s.parts ..][0..s.parts];
        var before: u32 = 0;
        for (place, 0..) |*mine, part| for (0..share.of) |worker| {
            if (worker == share.n) mine.* = before;
            before += s.tally[worker * s.parts + part];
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
        const ends = s.place[(workers - 1) * s.parts ..][0..s.parts];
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
            0 => bits.clear(share),
            1 => bits.set(column, share),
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
                const found = rows.of(bits.find(entry.key_ptr.*));
                try t.expectEqual(entry.value_ptr.items.len, found.len);
                for (entry.value_ptr.items, found.first..) |row, place| try t.expectEqual(row, rows.at(place));
                try t.expect(bits.membership().mayContain(entry.key_ptr.*, entry.key_ptr.*));
            }
            for ([_]i64{ lo -% 1, lo +% 200_000, std.math.minInt(i64), std.math.maxInt(i64), 0 }) |key| {
                if (want.contains(key)) continue;
                try t.expectEqual(none, bits.find(key));
                try t.expectEqual(0, rows.of(bits.find(key)).len);
                try t.expect(!bits.membership().mayContain(key, key));
            }
        }
    };
}

test "keys: workers that set bits in the same words lose none" {
    const t = std.testing;
    const keys = try t.allocator.alloc(i64, 1 << 16);
    defer t.allocator.free(keys);
    // Neighbouring values are far apart in the input, so every word belongs to all workers.
    for (keys, 0..) |*key, row| key.* = @intCast(row *% 40503 & 0xffff);
    const bounds: Bounds = .of(keys, &.{}, 0, keys.len);
    var bits: Bits = try .init(t.allocator, bounds, 4);
    defer bits.deinit(t.allocator);
    bits.clear(.{ .n = 0, .of = 1 });
    var threads: [4]std.Thread = undefined;
    for (&threads, 0..) |*thread, n| thread.* = try .spawn(.{}, Bits.set, .{ &bits, C.Column{ .data = .{ .int = keys } }, Share{ .n = n, .of = 4 } });
    for (threads) |thread| thread.join();
    for (bits.words) |word| try t.expectEqual(std.math.maxInt(u64), word);
}
