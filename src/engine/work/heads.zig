//! Rows put in the order of some keys, by heads.
//!
//! A head is a number made of a value: of two values, the one that comes first never has the higher one. So most rows
//! are put in order without looking at a value again. Where heads are equal and say all there is to say, the next key
//! decides. Where they don't, as with long texts, the values do.
//!
//! Rows that are equal in every key stay as they stood.
const std = @import("std");
const C = @import("../contract.zig");
const kept = @import("kept.zig");
const rows = @import("rows.zig");
const shapes = @import("../shapes.zig");

pub const Item = struct { head: u64, row: u32 };

/// A column of a set of rows, and which way it goes.
pub const Key = struct {
    column: usize,
    lane: C.Lane,
    desc: bool,
    nulls_first: bool,

    fn ofNull(key: Key) u64 {
        return if (key.nulls_first) 0 else std.math.maxInt(u64);
    }

    /// Whether all values with this head are the same one. A NULL can have it too.
    fn saysAll(key: Key, head: u64) bool {
        const up = if (key.desc) ~head else head;
        return switch (key.lane) {
            .boolean, .int, .double => true,
            .wide => up != 0 and up != std.math.maxInt(u64),
            .bytes => up & 0xff <= short,
        };
    }

    fn order(key: Key, of: *const kept.Rows, a: u32, in: *const kept.Rows, b: u32) std.math.Order {
        return rows.order(of.value(key.column, a), in.value(key.column, b), key.desc, key.nulls_first);
    }
};

/// So many bytes of a text go into its head, and then its length, or one more if it is longer than that.
const short = 7;

fn rising(comptime lane: C.Lane, x: rows.Of(lane)) u64 {
    const sign = 1 << 63;
    return switch (lane) {
        .boolean => @intFromBool(x),
        .int => @as(u64, @bitCast(x)) ^ sign,
        // Whatever is too large for this shares the last head there is.
        .wide => @as(u64, @bitCast(std.math.lossyCast(i64, x))) ^ sign,
        .double => {
            const bits = rows.canonDoubleBits(x);
            return if (bits & sign == 0) bits | sign else ~bits;
        },
        .bytes => {
            var first: [8]u8 = @splat(0);
            const n = @min(x.len, short);
            @memcpy(first[0..n], x[0..n]);
            first[short] = @intCast(@min(x.len, short + 1));
            return std.mem.readInt(u64, &first, .big);
        },
    };
}

/// Give each item the head that its row has in `key`.
pub fn fill(of: *const kept.Rows, key: Key, items: []Item) void {
    switch (key.lane) {
        inline else => |lane| {
            const cells = of.cells(lane, key.column);
            const flip: u64 = if (key.desc) std.math.maxInt(u64) else 0;
            if (!cells.nulls) {
                for (items) |*item| item.head = rising(lane, cells.at(item.row)) ^ flip;
            } else for (items) |*item| {
                item.head = if (cells.has(item.row)) rising(lane, cells.at(item.row)) ^ flip else key.ofNull();
            }
        },
    }
}

/// Whether heads alone tell the rows of `of` apart by all of `keys`.
pub fn sayAll(of: *const kept.Rows, keys: []const Key) bool {
    if (keys.len == 0) return true;
    return keys.len == 1 and !of.columns[keys[0].column].nulls and switch (keys[0].lane) {
        .boolean, .int, .double => true,
        .wide, .bytes => false,
    };
}

/// How two rows stand to each other in all of `keys`, whatever their heads are.
pub fn order(keys: []const Key, of: *const kept.Rows, a: u32, in: *const kept.Rows, b: u32) std.math.Order {
    return for (keys) |key| {
        const found = key.order(of, a, in, b);
        if (found != .eq) break found;
    } else .eq;
}

/// Put them in the order of `keys`. They have the heads of the first, and afterwards may have those of a later one. Equal
/// rows still have equal heads then. `room` is as long as `items`.
pub fn sort(of: *const kept.Rows, keys: []const Key, items: []Item, room: []Item) void {
    if (keys.len == 0 or items.len < 2) return;
    byHead(items, room);
    if (sayAll(of, keys)) return;
    var at: usize = 0;
    while (at < items.len) {
        var end = at + 1;
        while (end < items.len and items[end].head == items[at].head) end += 1;
        if (end - at > 1) sortEqual(of, keys, items[at..end], room[at..end]);
        at = end;
    }
}

/// The same for items whose heads are equal.
fn sortEqual(of: *const kept.Rows, keys: []const Key, items: []Item, room: []Item) void {
    const key = keys[0];
    const head = items[0].head;
    var values = items;
    if (of.columns[key.column].nulls and head == key.ofNull()) {
        // Values can have the head of a NULL. They go apart, and each side stays in its order.
        var n: usize = 0;
        var others: usize = 0;
        for (items) |item| if ((of.value(key.column, item.row) == null) == key.nulls_first) {
            items[n] = item;
            n += 1;
        } else {
            room[others] = item;
            others += 1;
        };
        @memcpy(items[n..], room[0..others]);
        const nulls = if (key.nulls_first) items[0..n] else items[n..];
        values = if (key.nulls_first) items[n..] else items[0..n];
        sortNext(of, keys, nulls, room[0..nulls.len]);
    }
    if (key.saysAll(head)) return sortNext(of, keys, values, room[0..values.len]);
    shapes.mark(.heads_compared, values.len);
    std.mem.sort(Item, values, Whole{ .of = of, .keys = keys }, Whole.before);
}

fn sortNext(of: *const kept.Rows, keys: []const Key, items: []Item, room: []Item) void {
    if (keys.len == 1 or items.len < 2) return;
    fill(of, keys[1], items);
    sort(of, keys[1..], items, room);
}

const Whole = struct {
    of: *const kept.Rows,
    keys: []const Key,

    fn before(by: Whole, a: Item, b: Item) bool {
        return order(by.keys, by.of, a.row, by.of, b.row) == .lt;
    }
};

const few = 32;
const most_bits = 11;

/// By their heads alone. Each round deals the items out by the highest bits in which any two of them differ.
fn byHead(items: []Item, room: []Item) void {
    if (items.len <= few) {
        for (1..items.len) |i| {
            const item = items[i];
            var to = i;
            while (to > 0 and items[to - 1].head > item.head) : (to -= 1) items[to] = items[to - 1];
            items[to] = item;
        }
        return;
    }
    var least = items[0].head;
    var highest = least;
    var in_order = true;
    for (items[0 .. items.len - 1], items[1..]) |one, next| {
        in_order = in_order and one.head <= next.head;
        least = @min(least, next.head);
        highest = @max(highest, next.head);
    }
    if (in_order) return;
    shapes.mark(.heads_dealt, items.len);
    // About four items for each place that they are dealt to. The first round takes no more places than caches have.
    const bits = std.math.clamp(std.math.log2_int(usize, items.len) - 2, 3, most_bits);
    const shift: u6 = @intCast(64 - @as(u7, @clz(highest - least)) -| bits);
    var ends: [1 << most_bits]u32 = undefined;
    const places: usize = @intCast((highest - least >> shift) + 1);
    @memset(ends[0..places], 0);
    for (items) |item| ends[@intCast(item.head - least >> shift)] += 1;
    var n: u32 = 0;
    for (ends[0..places]) |*end| {
        n += end.*;
        end.* = n;
    }
    // From the last to the first, each place's end moves down to where it begins.
    var i = items.len;
    while (i > 0) {
        i -= 1;
        const end = &ends[@intCast(items[i].head - least >> shift)];
        end.* -= 1;
        room[end.*] = items[i];
    }
    @memcpy(items, room);
    if (shift == 0) return;
    for (0..places) |place| {
        const from = ends[place];
        const to = if (place + 1 < places) ends[place + 1] else items.len;
        if (to - from > 1) byHead(items[from..to], room[from..to]);
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const t = std.testing;

/// Values that are next to each other in the order of their lane, or equal in it, and often the same head.
fn edgesOf(comptime lane: C.Lane) []const rows.Of(lane) {
    return switch (lane) {
        .boolean => &.{ false, true },
        .int => &.{ std.math.minInt(i64), std.math.minInt(i64) + 1, -300, -1, 0, 1, 255, std.math.maxInt(i64) - 1, std.math.maxInt(i64) },
        .wide => &.{
            std.math.minInt(i128),    std.math.minInt(i64) - 1, std.math.minInt(i64),     std.math.minInt(i64) + 1, -1,                    0, 1,
            std.math.maxInt(i64) - 1, std.math.maxInt(i64),     std.math.maxInt(i64) + 1, 1 << 70,                  std.math.maxInt(i128),
        },
        .double => &.{
            -std.math.inf(f64),         -std.math.floatMax(f64), -1.5,                   -std.math.floatTrueMin(f64), -0.0,              0.0,
            std.math.floatTrueMin(f64), 1.5,                     std.math.floatMax(f64), std.math.inf(f64),           std.math.nan(f64), -std.math.nan(f64),
        },
        .bytes => &.{
            "",        "\x00",     "\x00\x00",  "a",           "a\x00",   "a\x00\x00\x00\x00\x00\x00", "a\x00\x00\x00\x00\x00\x00\x00",
            "abcdefg", "abcdefgh", "abcdefghi", "abcdefg\x00", "abcdefh", "b",                         "\xff\xff\xff\xff\xff\xff\xff\xff",
        },
    };
}

test "engine heads: a head never says other than the values, and says when it doesn't say all" {
    inline for (comptime std.enums.values(C.Lane)) |lane| {
        const key: Key = .{ .column = 0, .lane = lane, .desc = false, .nulls_first = false };
        for (edgesOf(lane)) |x| for (edgesOf(lane)) |y| {
            errdefer std.debug.print("{t}: {any} and {any}\n", .{ lane, x, y });
            const a = @unionInit(rows.Value, @tagName(lane), x);
            const b = @unionInit(rows.Value, @tagName(lane), y);
            const by_head = std.math.order(rising(lane, x), rising(lane, y));
            const by_value = a.order(b);
            if (by_head != .eq) try t.expectEqual(by_value, by_head);
            if (by_head == .eq and key.saysAll(rising(lane, x))) try t.expectEqual(.eq, by_value);
            if (by_value == .eq) try t.expectEqual(.eq, by_head);
        };
    }
}

/// `n` rows of every lane, with few different values each or with many, and some of them NULL.
fn example(a: std.mem.Allocator, r: std.Random, n: usize, many: bool, nulls: bool) !C.Tile {
    const columns = try a.alloc(C.Column, 5);
    inline for (comptime std.enums.values(C.Lane), columns) |lane, *column| {
        const values = try a.alloc(rows.Of(lane), n);
        const edges = edgesOf(lane);
        for (values) |*x| x.* = if (!many or r.uintLessThan(u8, 8) == 0) edges[r.uintLessThan(usize, edges.len)] else switch (lane) {
            .boolean => r.boolean(),
            .int => r.int(i64) >> r.int(u6),
            .wide => r.int(i128) >> r.int(u7),
            .double => @bitCast(r.int(u64)),
            .bytes => text: {
                const text = try a.alloc(u8, r.uintLessThan(usize, 12));
                for (text) |*byte| byte.* = r.uintLessThan(u8, 3);
                break :text text;
            },
        };
        const valid = try a.alloc(u64, (n + 63) / 64);
        for (valid) |*word| word.* = r.int(u64) | r.int(u64);
        column.* = .{ .valid = if (nulls) valid else &.{}, .data = @unionInit(@FieldType(C.Column, "data"), @tagName(lane), values) };
    }
    return .{ .len = n, .columns = columns };
}

test "engine heads: rows come out as a plain stable sort has them, by any key and any two" {
    shapes.forget();
    var random: std.Random.DefaultPrng = .init(11);
    const r = random.random();
    for ([_]usize{ 0, 1, 2, few, few + 1, 300, 3000 }) |n| for ([_]bool{ false, true }) |many| for ([_]bool{ false, true }) |nulls| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const tile = try example(a, r, n, many, nulls);
        const lanes = try a.alloc(u32, n);
        for (lanes, 0..) |*lane, i| lane.* = @intCast(i);
        var all: kept.Rows = try .init(t.allocator, std.enums.values(C.Lane), 8);
        defer all.deinit();
        const numbers = try a.alloc(u32, n);
        if (n > 0) try all.append(tile, tile.columns, .of(lanes), numbers);
        const items = try a.alloc(Item, n);
        const want = try a.alloc(Item, n);
        const room = try a.alloc(Item, n);
        for (0..6) |first| for (0..6) |second| for (0..4) |way| {
            var keys: [2]Key = undefined;
            var count: usize = 0;
            for ([_]usize{ first, second }) |column| if (column < 5) {
                keys[count] = .{
                    .column = column,
                    .lane = @fromBackingInt(@as(u3, @intCast(column))),
                    .desc = (way >> 0 & 1 != 0) != (count == 1),
                    .nulls_first = way >> 1 & 1 != 0,
                };
                count += 1;
            };
            errdefer std.debug.print("{d} rows by {any}\n", .{ n, keys[0..count] });
            for (items, numbers) |*item, row| item.* = .{ .head = 0, .row = row };
            @memcpy(want, items);
            if (count > 0) fill(&all, keys[0], items);
            sort(&all, keys[0..count], items, room);
            std.mem.sort(Item, want, Whole{ .of = &all, .keys = keys[0..count] }, Whole.before);
            for (want, items) |one, got| try t.expectEqual(one.row, got.row);
            for (items[0..n -| 1], items[@min(n, 1)..]) |one, next| {
                if (order(keys[0..count], &all, one.row, &all, next.row) == .eq) try t.expectEqual(one.head, next.head);
            }
        };
    };
    for ([_]shapes.Path{ .heads_dealt, .heads_compared }) |path| try t.expect(shapes.rowsBy(path) > 0);
}
