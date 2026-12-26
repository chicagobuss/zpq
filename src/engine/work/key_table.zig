//! Finds a join's keys by their hash, whatever they are: a text, numbers far apart, several columns.
//!
//! All workers put the rows of their shares into one table, so each row is hashed once. As long as no key has come
//! twice, a key's number is its row. If one has, the keys are counted and `Rows` says which rows each has.
const std = @import("std");
const C = @import("../contract.zig");
const K = @import("keys.zig");
const R = @import("rows.zig");
const bytes = @import("../../core/bytes.zig");
const Allocator = std.mem.Allocator;

const ahead = 16;

pub const Table = struct {
    /// Half of a key's hash, and under it one more than the key's number. A free slot is 0.
    slots: []u64,
    keys: []const C.Column,
    pack: ?K.Pack = null,
    len: usize,
    /// While it is filled: the slot of each row's key.
    slot_of: []u32,
    /// By worker: how many rows of its share have a key, and how many keys are in its share of the slots.
    with_key: []usize,
    counts: []usize,
    twice: std.atomic.Value(bool) = .init(false),

    const half: u64 = 0xffff_ffff_0000_0000;

    /// At least every other one stays free, so a search ends soon.
    fn slotsFor(rows: usize) u64 {
        return std.math.ceilPowerOfTwoAssert(u64, @max(8, 2 * @as(u64, rows)));
    }

    pub fn bytesFor(rows: usize) u64 {
        return slotsFor(rows) * @sizeOf(u64);
    }

    pub fn init(allocator: Allocator, keys: []const C.Column, pack: ?K.Pack, len: usize, workers: usize) !Table {
        // The next size would have a slot whose place is `none`.
        const most = 1 << 31;
        if (slotsFor(len) > most) return error.TooManyBuildRows;
        const slots = try allocator.alloc(u64, @intCast(slotsFor(len)));
        errdefer allocator.free(slots);
        const slot_of = try allocator.alloc(u32, len);
        errdefer allocator.free(slot_of);
        const with_key = try allocator.alloc(usize, workers);
        errdefer allocator.free(with_key);
        @memset(with_key, 0);
        const counts = try allocator.alloc(usize, workers);
        @memset(counts, 0);
        return .{
            .slots = slots,
            .keys = keys,
            .pack = pack,
            .len = len,
            .slot_of = slot_of,
            .with_key = with_key,
            .counts = counts,
        };
    }

    pub fn deinit(t: *Table, allocator: Allocator) void {
        allocator.free(t.slots);
        t.finish(allocator);
        allocator.free(t.with_key);
        allocator.free(t.counts);
        t.* = undefined;
    }

    /// Nobody asks for the number of a held row any more.
    pub fn finish(t: *Table, allocator: Allocator) void {
        allocator.free(t.slot_of);
        t.slot_of = &.{};
    }

    /// The first round.
    pub fn clear(t: *const Table, share: K.Share) void {
        const from, const to = share.part(t.slots.len);
        @memset(t.slots[from..to], 0);
    }

    /// The second round: each worker puts in the rows of its share. Without `whole_words` one has to do it for all.
    pub fn insert(t: *Table, share: K.Share) void {
        std.debug.assert(K.whole_words or share.of == 1);
        const from, const to = share.part(t.len);
        t.with_key[share.n] = if (t.pack) |*pack|
            t.insertPacked(pack, share.of == 1, from, to)
        else switch (Same.of(t.keys, t.keys)) {
            inline else => |same| t.insertAs(same, share.of == 1, from, to),
        };
    }

    fn insertPacked(t: *Table, pack: *const K.Pack, alone: bool, from: usize, to: usize) usize {
        const mask = t.slots.len - 1;
        var packed_keys: [R.block]u64 = undefined;
        var hashes: [R.block]u64 = undefined;
        var whole: [R.block]bool = undefined;
        var with_key: usize = 0;
        var twice = false;
        var start = from;
        while (start < to) : (start += R.block) {
            const n = @min(R.block, to - start);
            pack.packRange(t.keys, start, n, packed_keys[0..n], whole[0..n]);
            for (packed_keys[0..n], hashes[0..n]) |pk, *h| h.* = R.mix64(pk);
            for (packed_keys[0..n], hashes[0..n], whole[0..n], start.., 0..) |pk, hash, has_key, row, i| {
                if (i + ahead < n and whole[i + ahead]) {
                    @prefetch(&t.slots[@intCast(hashes[i + ahead] & mask)], .{ .rw = .write });
                }
                if (!has_key) {
                    t.slot_of[row] = K.none;
                    continue;
                }
                with_key += 1;
                const new = hash & half | row + 1;
                var at: usize = @intCast(hash & mask);
                while (true) : (at = (at + 1) & mask) {
                    var slot = if (!K.whole_words) t.slots[at] else @atomicLoad(u64, &t.slots[at], .monotonic);
                    if (slot == 0) {
                        if (!K.whole_words or alone) {
                            t.slots[at] = new;
                        } else slot = @cmpxchgStrong(u64, &t.slots[at], 0, new, .monotonic, .monotonic) orelse 0;
                        if (slot == 0) break;
                    }
                    if ((slot ^ hash) & half == 0 and pack.atPlain(t.keys, numberIn(slot)) == pk) {
                        twice = true;
                        break;
                    }
                }
                t.slot_of[row] = @intCast(at);
            }
        }
        if (twice) t.twice.store(true, .monotonic);
        return with_key;
    }

    fn insertAs(t: *Table, same: anytype, alone: bool, from: usize, to: usize) usize {
        const mask = t.slots.len - 1;
        var hashes: [R.block]u64 = undefined;
        var whole: [R.block]bool = undefined;
        var with_key: usize = 0;
        var twice = false;
        var start = from;
        while (start < to) : (start += R.block) {
            const n = @min(R.block, to - start);
            R.hash(.{ .columns = t.keys }, .{ .range = .{ .start = start, .len = n } }, .distinct, &hashes, &whole);
            for (hashes[0..n], whole[0..n], start.., 0..) |hash, has_key, row, i| {
                if (i + ahead < n) @prefetch(&t.slots[@intCast(hashes[i + ahead] & mask)], .{ .rw = .write });
                if (!has_key) {
                    t.slot_of[row] = K.none;
                    continue;
                }
                with_key += 1;
                const new = hash & half | row + 1;
                var at: usize = @intCast(hash & mask);
                while (true) : (at = (at + 1) & mask) {
                    var slot = if (!K.whole_words) t.slots[at] else @atomicLoad(u64, &t.slots[at], .monotonic);
                    if (slot == 0) {
                        if (!K.whole_words or alone) {
                            t.slots[at] = new;
                        } else slot = @cmpxchgStrong(u64, &t.slots[at], 0, new, .monotonic, .monotonic) orelse 0;
                        if (slot == 0) break;
                    }
                    if ((slot ^ hash) & half == 0 and same.equal(row, numberIn(slot))) {
                        twice = true;
                        break;
                    }
                }
                t.slot_of[row] = @intCast(at);
            }
        }
        if (twice) t.twice.store(true, .monotonic);
        return with_key;
    }

    inline fn numberIn(slot: u64) u32 {
        return @as(u32, @truncate(slot)) - 1;
    }

    pub fn rowsWithKey(t: *const Table) usize {
        var n: usize = 0;
        for (t.with_key) |each| n += each;
        return n;
    }

    /// How many different keys there are, known once `count` is through or if no key came twice.
    pub fn different(t: *const Table) usize {
        if (!t.twice.load(.monotonic)) return t.rowsWithKey();
        var n: usize = 0;
        for (t.counts) |each| n += each;
        return n;
    }

    /// The third round, only if a key has come twice.
    pub fn count(t: *const Table, share: K.Share) void {
        const from, const to = share.part(t.slots.len);
        var n: usize = 0;
        for (t.slots[from..to]) |slot| n += @intFromBool(slot != 0);
        t.counts[share.n] = n;
    }

    /// The fourth round: a number for each key in place of the row that came first.
    pub fn number(t: *const Table, share: K.Share) void {
        const from, const to = share.part(t.slots.len);
        var n: u64 = 1;
        for (t.counts[0..share.n]) |each| n += each;
        for (t.slots[from..to]) |*slot| if (slot.* != 0) {
            slot.* = slot.* & half | n;
            n += 1;
        };
    }

    /// For `Sorting`: the number of a held row's key.
    pub inline fn numberOf(t: *const Table, row: usize) u32 {
        const at = t.slot_of[row];
        return if (at == K.none) K.none else numberIn(t.slots[at]);
    }

    pub inline fn fetch(t: *const Table, row: usize) void {
        const at = t.slot_of[row];
        if (at != K.none) @prefetch(&t.slots[at], .{});
    }

    /// A row of each key, in no order.
    pub fn held(t: *const Table, rows: *const K.Rows) struct {
        slots: []const u64,
        rows: *const K.Rows,

        pub fn next(e: *@This()) ?u32 {
            for (e.slots, 1..) |slot, n| if (slot != 0) {
                e.slots = e.slots[n..];
                return e.rows.firstOf(numberIn(slot));
            };
            return null;
        }
    } {
        return .{ .slots = t.slots, .rows = rows };
    }

    /// The numbers of these lanes' keys, in their order, and `none` for a key that isn't there or has a NULL in it. They
    /// are at most a block.
    pub fn find(t: *const Table, rows: *const K.Rows, keys: []const C.Column, lanes: R.Lanes, numbers: []u32) void {
        if (t.pack) |*pack| {
            t.findPacked(pack, rows, keys, lanes, numbers);
            return;
        }
        switch (Same.of(keys, t.keys)) {
            inline else => |same| t.findAs(same, rows, keys, lanes, numbers),
        }
    }

    fn findPacked(
        t: *const Table,
        pack: *const K.Pack,
        rows: *const K.Rows,
        keys: []const C.Column,
        lanes: R.Lanes,
        numbers: []u32,
    ) void {
        const n = lanes.each.len;
        const mask = t.slots.len - 1;
        var packed_keys: [R.block]u64 = undefined;
        var hashes: [R.block]u64 = undefined;
        var whole: [R.block]bool = undefined;
        pack.packBlock(keys, lanes, packed_keys[0..n], whole[0..n]);
        for (packed_keys[0..n], hashes[0..n]) |pk, *h| h.* = R.mix64(pk);
        var found: [R.block]u32 = undefined;
        for (hashes[0..n], whole[0..n], found[0..n], 0..) |hash, has_key, *to, i| {
            if (i + ahead < n and whole[i + ahead]) @prefetch(&t.slots[@intCast(hashes[i + ahead] & mask)], .{});
            to.* = if (has_key) t.like(hash, @intCast(hash & mask)) else K.none;
            if (to.* != K.none) pack.fetchBuild(t.keys, rows.firstOf(numberIn(t.slots[to.*])));
        }
        for (numbers[0..n], packed_keys[0..n], hashes[0..n], found[0..n]) |*to, pk, hash, first| {
            var at = first;
            to.* = while (at != K.none) : (at = t.like(hash, (at + 1) & mask)) {
                const key = numberIn(t.slots[at]);
                if (pack.atPlain(t.keys, rows.firstOf(key)) == pk) break key;
            } else K.none;
        }
    }

    fn findAs(t: *const Table, same: anytype, rows: *const K.Rows, keys: []const C.Column, lanes: R.Lanes, numbers: []u32) void {
        const n = lanes.each.len;
        const mask = t.slots.len - 1;
        var hashes: [R.block]u64 = undefined;
        var whole: [R.block]bool = undefined;
        R.hash(.{ .columns = keys }, lanes.indices(), .distinct, hashes[0..n], whole[0..n]);
        // First the slots, then the held keys that they lead to, then the values: each is asked for before it is used.
        var found: [R.block]u32 = undefined;
        for (hashes[0..n], whole[0..n], found[0..n], 0..) |hash, has_key, *to, i| {
            if (i + ahead < n) @prefetch(&t.slots[@intCast(hashes[i + ahead] & mask)], .{});
            to.* = if (has_key) t.like(hash, @intCast(hash & mask)) else K.none;
            if (to.* != K.none) same.fetch(rows.firstOf(numberIn(t.slots[to.*])));
        }
        for (numbers[0..n], lanes.each, hashes[0..n], found[0..n]) |*to, lane, hash, first| {
            var at = first;
            to.* = while (at != K.none) : (at = t.like(hash, (at + 1) & mask)) {
                const key = numberIn(t.slots[at]);
                if (same.equal(lane, rows.firstOf(key))) break key;
            } else K.none;
        }
    }

    /// The next slot from `at` on with that half of the hash. `none` if a free one comes before.
    inline fn like(t: *const Table, hash: u64, from: usize) u32 {
        var at = from;
        while (true) : (at = (at + 1) & (t.slots.len - 1)) {
            const slot = t.slots[at];
            if (slot == 0) return K.none;
            if ((slot ^ hash) & half == 0) return @intCast(at);
        }
    }
};

/// Whether a key equals a held one. With a loop of its own for the keys that most joins have.
const Same = union(enum) {
    numbers: struct {
        a: []const i64,
        b: []const i64,
        inline fn equal(s: @This(), x: usize, y: usize) bool {
            return s.a[x] == s.b[y];
        }
        inline fn fetch(s: @This(), y: usize) void {
            @prefetch(&s.b[y], .{});
        }
    },
    texts: struct {
        a: []const C.Text,
        b: []const C.Text,
        inline fn equal(s: @This(), x: usize, y: usize) bool {
            return bytes.keyEql(s.a[x], s.b[y]);
        }
        inline fn fetch(s: @This(), y: usize) void {
            @prefetch(&s.b[y], .{});
        }
    },
    any: struct {
        match: R.Source.Matcher,
        inline fn equal(s: @This(), x: usize, y: usize) bool {
            return s.match.equal(x, y);
        }
        inline fn fetch(_: @This(), _: usize) void {}
    },

    fn of(a: []const C.Column, b: []const C.Column) Same {
        if (a.len == 1) {
            if (a[0].data == .int and b[0].data == .int) return .{ .numbers = .{ .a = a[0].data.int, .b = b[0].data.int } };
            if (a[0].data == .bytes and b[0].data == .bytes) return .{ .texts = .{ .a = a[0].data.bytes, .b = b[0].data.bytes } };
        }
        return .{ .any = .{ .match = .init(.{ .columns = a }, .{ .columns = b }, .distinct) } };
    }
};

/// All rounds. The workers go one after another, or as threads. Where only one can do them, it's one.
fn fillForTest(
    allocator: Allocator,
    keys: []const C.Column,
    pack: ?K.Pack,
    len: usize,
    wanted: usize,
    threads: bool,
) !struct { Table, K.Rows } {
    const workers = if (K.whole_words) wanted else 1;
    var table: Table = try .init(allocator, keys, pack, len, workers);
    errdefer table.deinit(allocator);
    var rows: K.Rows = .{};
    errdefer rows.deinit(allocator);
    inline for (.{ Table.clear, Table.insert, Table.count, Table.number }, 0..) |round, n_rounds| {
        if (n_rounds == 2 and !table.twice.load(.monotonic)) return .{ table, rows };
        if (threads) {
            var all: [8]std.Thread = undefined;
            for (all[0..workers], 0..) |*thread, n| thread.* = try .spawn(.{}, round, .{ &table, K.Share{ .n = n, .of = workers } });
            for (all[0..workers]) |thread| thread.join();
        } else for (0..workers) |n| round(&table, .{ .n = n, .of = workers });
    }
    var sorting: K.Sorting = try .byTable(allocator, &table, workers, &rows);
    defer sorting.deinit(allocator);
    var at: usize = 0;
    var again = true;
    while (again) : (at += 1) {
        again = false;
        for (0..workers) |n| again = sorting.round(at, .{ .n = n, .of = workers }, &rows) or again;
    }
    return .{ table, rows };
}

test "key table: workers that meet at the same keys lose no row and give each key one number" {
    const t = std.testing;
    const len = 1 << 16;
    const keys = try t.allocator.alloc(i64, len);
    defer t.allocator.free(keys);
    const numbers = try t.allocator.alloc(u32, len);
    defer t.allocator.free(numbers);
    // Neighbouring rows of all workers have the same few keys. In the last case no key comes twice.
    for ([_]usize{ 1, 3, 1000, len }) |different| for ([_]bool{ false, true }) |threads| {
        for (keys, 0..) |*key, row| key.* = @as(i64, @intCast(row % different)) *% 0x1234_5678_9abc_def1;
        const held: C.Column = .{ .data = .{ .int = keys } };
        var table, var rows = try fillForTest(t.allocator, &.{held}, null, len, 8, threads);
        defer table.deinit(t.allocator);
        defer rows.deinit(t.allocator);
        try t.expectEqual(different, table.different());
        try t.expectEqual(len, table.rowsWithKey());
        var tile: [R.block]u32 = undefined;
        var from: usize = 0;
        while (R.nextBlock(.{ .columns = &.{held}, .len = len }, &from, &tile)) |lanes| {
            table.find(&rows, &.{held}, lanes, numbers[lanes.each[0]..][0..lanes.each.len]);
        }
        for (0..different) |key| {
            const found = rows.of(numbers[key]);
            try t.expectEqual((len - key - 1) / different + 1, found.len);
            for (0..found.len) |i| try t.expectEqual(key + i * different, rows.at(found.first + i));
        }
        for (numbers, 0..) |number, row| try t.expectEqual(numbers[row % different], number);
    };
}

test "key table: lanes that are left out and NULLs find nothing" {
    const t = std.testing;
    const names: C.Plain = .{ .bytes = &.{ "tea", "", "coffee" } };
    const held: C.Column = .{ .valid = &.{0b01111}, .data = .{ .bytes = &.{ "", "coffee", "", "milk", "tea" } } };
    var table, var rows = try fillForTest(t.allocator, &.{held}, null, 5, 2, false);
    defer table.deinit(t.allocator);
    defer rows.deinit(t.allocator);
    try t.expectEqual(3, table.different());
    try t.expectEqual(4, table.rowsWithKey());
    // A code in a lane that is left out can be anything.
    const codes = [_]u32{ 0, 1, std.math.maxInt(u32), 2, 1 };
    const asked: C.Column = .{ .valid = &.{0b01111}, .data = .{ .dictionary = .{ .values = names, .codes = &codes } } };
    var numbers: [4]u32 = undefined;
    table.find(&rows, &.{asked}, .of(&.{ 0, 1, 3, 4 }), &numbers);
    try t.expectEqual(K.none, numbers[0]);
    try t.expectEqual(2, rows.of(numbers[1]).len);
    try t.expectEqual(1, rows.firstOf(numbers[2]));
    try t.expectEqual(K.none, numbers[3]);
}

test "key table: packed full i32 pairs, edge probes and wide unpacked pairs" {
    const t = std.testing;
    const min_i32: i64 = std.math.minInt(i32);
    const max_i32: i64 = std.math.maxInt(i32);
    const len = 64;
    var b0: [len]i64 = undefined;
    var b1: [len]i64 = undefined;
    for (&b0, &b1, 0..) |*x, *y, i| {
        const k: i64 = @intCast(i % 16);
        x.* = if (k == 0) min_i32 else if (k == 1) max_i32 else k - 8;
        y.* = if (@rem(k, 2) == 0) min_i32 else max_i32;
    }
    const valid: [1]u64 = .{std.math.maxInt(u64) & ~(@as(u64, 1) << 3)}; // row 3 has NULL in col 0
    const held = [_]C.Column{
        .{ .valid = &valid, .data = .{ .int = &b0 } },
        .{ .data = .{ .int = &b1 } },
    };
    const tb: K.TupleBounds = .of(&held, 0, len);
    const pack = K.Pack.init(tb.ranges[0..tb.len]).?;
    try t.expectEqual(std.math.maxInt(u64), pack.last);
    for ([_]bool{ false, true }) |threads| {
        var table, var rows = try fillForTest(t.allocator, &held, pack, len, 8, threads);
        defer table.deinit(t.allocator);
        defer rows.deinit(t.allocator);
        try t.expectEqual(@as(usize, len - 1), table.rowsWithKey());
        try t.expectEqual(@as(usize, 16), table.different());
        const probe = [_]C.Column{
            .{
                .valid = &.{0b110111},
                .data = .{ .int = &.{ min_i32, max_i32, min_i32, 999, 0, min_i32 } },
            },
            .{
                .valid = &.{0b011111},
                .data = .{ .dictionary = .{
                    .values = .{ .int = &.{ min_i32, max_i32, 12345 } },
                    .codes = &.{ 0, 1, 1, 0, 2, 99 },
                } },
            },
        };
        var numbers: [6]u32 = undefined;
        table.find(&rows, &probe, .of(&.{ 0, 1, 2, 3, 4, 5 }), &numbers);
        try t.expectEqual(@as(usize, 4), rows.of(numbers[0]).len);
        try t.expectEqual(@as(usize, 4), rows.of(numbers[1]).len);
        try t.expectEqual(K.none, numbers[2]); // (min_i32, max_i32) not in build
        try t.expectEqual(K.none, numbers[3]); // NULL probe in col 0
        try t.expectEqual(K.none, numbers[4]); // out-of-range value
        try t.expectEqual(K.none, numbers[5]); // NULL probe in col 1 with garbage code
    }

    // Packed Table rejects probes one below/above range that would otherwise wrap into a neighbour's key.
    const ab0 = [_]i64{ 10, 10, 11 };
    const ab1 = [_]i64{ 0, 10_000_000, 0 };
    const a_held = [_]C.Column{ .{ .data = .{ .int = &ab0 } }, .{ .data = .{ .int = &ab1 } } };
    const atb: K.TupleBounds = .of(&a_held, 0, ab0.len);
    const apack = K.Pack.init(atb.ranges[0..atb.len]).?;
    var atable, var arows = try fillForTest(t.allocator, &a_held, apack, ab0.len, 1, false);
    defer atable.deinit(t.allocator);
    defer arows.deinit(t.allocator);
    var anumbers: [5]u32 = undefined;
    atable.find(&arows, &.{
        .{ .data = .{ .int = &.{ 10, 11, 9, 12, 10 } } },
        .{ .data = .{ .int = &.{ 10_000_001, -1, 0, 0, 10_000_000 } } },
    }, .of(&.{ 0, 1, 2, 3, 4 }), &anumbers);
    try t.expectEqualSlices(u32, &.{ K.none, K.none, K.none, K.none }, anumbers[0..4]);
    try t.expectEqual(@as(u32, 1), arows.firstOf(anumbers[4]));

    // Wide two-int keys whose product exceeds 2^64 fall back to unpacked Table (`Same.any`).
    const step: i64 = @as(i64, 1) << 40;
    var w0: [len]i64 = undefined;
    var w1: [len]i64 = undefined;
    for (&w0, &w1, 0..) |*x, *y, i| {
        x.* = @as(i64, @intCast(i % 4)) * step;
        y.* = @as(i64, @intCast((i / 4) % 4)) * step;
    }
    const wide_held = [_]C.Column{
        .{ .valid = &valid, .data = .{ .int = &w0 } },
        .{ .data = .{ .int = &w1 } },
    };
    const wtb: K.TupleBounds = .of(&wide_held, 0, len);
    try t.expectEqual(null, K.Pack.init(wtb.ranges[0..wtb.len]));
    for ([_]bool{ false, true }) |threads| {
        var table, var rows = try fillForTest(t.allocator, &wide_held, null, len, 8, threads);
        defer table.deinit(t.allocator);
        defer rows.deinit(t.allocator);
        try t.expectEqual(@as(usize, len - 1), table.rowsWithKey());
        try t.expectEqual(@as(usize, 16), table.different());
        var numbers: [3]u32 = undefined;
        table.find(&rows, &.{
            .{ .valid = &.{0b011}, .data = .{ .int = &.{ 0, step, step } } },
            .{ .data = .{ .int = &.{ 0, step * 5, 0 } } },
        }, .of(&.{ 0, 1, 2 }), &numbers);
        try t.expectEqual(@as(usize, 4), rows.of(numbers[0]).len);
        try t.expectEqual(K.none, numbers[1]);
        try t.expectEqual(K.none, numbers[2]);
    }
}
