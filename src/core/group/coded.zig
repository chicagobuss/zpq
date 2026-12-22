//! The key step for keys that come as a dictionary's codes, where the planner has numbered every key there can be.
//!
//! A group keeps one record for the whole scan, in its number's place. No key is looked up or stored: a row's place is
//! arithmetic on its code, the records are the answer, and whoever reads it has the keys.
const std = @import("std");
const R = @import("record.zig");
const huge_pages = @import("../huge_pages.zig");
const Allocator = std.mem.Allocator;
const Place = R.Place;
const Bytes = R.Bytes;
const tile = R.tile;
const words = tile / 64;
const none = R.Head.none;
const V = @Vector(8, u32);

/// Row i of a tile adds to copy i % 4 of its group's record, so rows of one group do not wait on each other's store.
/// The first is the record; the others are there only once a tile has a use for them.
const copies = 4;
/// As many bytes of records as every tile may use all copies of. Past them only a tile does in which neighbouring rows
/// often share a group: the copies cost others more misses than they save waits.
const small_bytes = 24 << 10;

pub const Table = struct {
    a: Allocator,
    l: *const R.Layout,
    /// Slot 0 is nowhere's, and slot k + 1 that of key number k. `copy` is a copy's size in 4-byte units.
    slots: usize,
    copy: u32,
    mem: []align(64) u8,
    base: Bytes,
    small: bool,
    /// The other copies are empty, not just memory; and they hold something.
    ready: bool = false,
    used: bool = false,
    /// There are so many rows to a slot that copies may pay.
    many: bool = false,
    /// How many slots have no first row, slot 0 aside. While there are none, and rows come in order, nobody looks.
    unmet: usize,
    /// The end of all rows so far.
    high: u64 = 0,

    /// The most bytes a table of `keys` numbers ever holds if no batch has more than `rows` rows, the memory it moves
    /// out of as it makes copies included.
    pub fn most(l: *const R.Layout, keys: usize, rows: usize) usize {
        const slots = keys +| 1;
        const one = bytesOf(l, slots, 1);
        return if (isSmall(l, slots) or enough(slots, rows)) one +| bytesOf(l, slots, copies) else one;
    }
    fn isSmall(l: *const R.Layout, slots: usize) bool {
        return bytesOf(l, slots, copies) <= small_bytes;
    }
    /// Whether so many rows at once may be worth copies of a table that is not small.
    fn enough(slots: usize, rows: usize) bool {
        return rows >= slots *| 8;
    }
    fn bytesOf(l: *const R.Layout, slots: usize, n: usize) usize {
        return slots *| l.bytes *| n;
    }

    /// `huge`: ask for huge pages, which only the whole query can tell the worth of (`huge_pages.worthAdvising`).
    pub fn init(a: Allocator, l: *const R.Layout, keys: usize, huge: bool) !Table {
        const slots = keys + 1;
        const one = bytesOf(l, slots, 1);
        // Places are 32-bit numbers of 4-byte units, over all copies.
        if (bytesOf(l, slots, copies) / 4 > std.math.maxInt(u32)) return error.OutOfMemory;
        const mem = try a.alignedAlloc(u8, .fromByteUnits(64), one);
        if (huge) huge_pages.adviseBlock(mem);
        const x: Table = .{
            .a = a,
            .l = l,
            .slots = slots,
            .copy = @intCast(one / 4),
            .mem = mem,
            .base = mem.ptr,
            .small = isSmall(l, slots),
            .unmet = keys,
        };
        for (0..slots) |s| l.clear(x.at(s, 0));
        return x;
    }
    pub fn deinit(x: *Table) void {
        x.a.free(x.mem);
        x.* = undefined;
    }
    inline fn at(x: *const Table, slot: usize, c: usize) Bytes {
        return @alignCast(x.base + slot * x.l.bytes + c * x.copy * 4);
    }
    inline fn head(x: *const Table, slot: usize) *align(4) R.Head {
        return x.l.head(x.at(slot, 0));
    }

    /// Whether there are other copies to add to. They only save time, so without memory for them there are none.
    fn use(x: *Table) bool {
        if (!x.ready) {
            const need = bytesOf(x.l, x.slots, copies);
            if (need > x.mem.len) {
                const more = x.a.alignedAlloc(u8, .fromByteUnits(64), need) catch return false;
                @memcpy(more[0..x.mem.len], x.mem);
                x.a.free(x.mem);
                x.mem = more;
                x.base = more.ptr;
            }
            x.ready = true;
            for (1..copies) |c| for (0..x.slots) |s| x.l.clear(x.at(s, c));
        }
        x.used = true;
        return true;
    }
    /// The copies into the first.
    fn settle(x: *Table) !void {
        if (!x.used) return;
        x.used = false;
        x.ready = false;
        for (1..copies) |c| {
            for (1..x.slots) |s| x.head(s).n += x.l.head(x.at(s, c)).n;
            try x.l.merge(x.at(1, 0), x.at(1, c), x.slots - 1);
        }
    }

    /// The rows of a batch that `mask` keeps, the first being row `row` of the input. A row's key has number
    /// `codes[r]`, or `numbers[codes[r]]` if there are `numbers`. A row the mask drops may have any code.
    pub fn batch(
        x: *Table,
        codes: []const u32,
        numbers: ?[]const u32,
        mask: []const u64,
        in: []const R.Input,
        row: u64,
    ) !void {
        if (mask.len != (codes.len + 63) / 64) return error.BadColumn;
        const over = codes.len % 64;
        if (over != 0 and mask[mask.len - 1] >> @intCast(over) != 0) return error.BadColumn;
        if (row > R.max_rows or codes.len > R.max_rows - row) return error.BadColumn;
        try x.l.check(in);
        var kept: usize = 0;
        for (mask) |w| kept += @popCount(w);
        if (kept == 0) return;
        const b: Batch = .{
            .codes = codes,
            .numbers = numbers,
            .mask = mask,
            .in = in,
            .ord = @intCast(row),
            .late = row < x.high,
        };
        x.high = @max(x.high, row + codes.len);
        x.many = enough(x.slots, kept);
        if (x.l.steps().len > 0) return x.tiles(&b);
        const small = x.small and x.use();
        switch (numbers != null) {
            inline else => |n| switch (small) {
                inline else => |s| x.countOnly(n, s, &b),
            },
        }
    }

    /// The same rows as a list, for a batch of `n` rows that a filter leaves few of: `rows[i]`, in order, has the key
    /// of number `numbers[i]`.
    pub fn picks(x: *Table, numbers: []const u32, rows: []const u32, in: []const R.Input, row: u64, n: usize) !void {
        if (row > R.max_rows or n > R.max_rows - row) return error.BadColumn;
        try x.l.check(in);
        if (rows.len == 0) return;
        const b: Batch = .{
            .codes = numbers,
            .numbers = null,
            .mask = &.{},
            .in = in,
            .ord = @intCast(row),
            .late = row < x.high,
        };
        x.high = @max(x.high, row + n);
        x.many = enough(x.slots, rows.len);
        if (x.l.steps().len == 0) {
            if (x.unmet > 0 or b.late) x.countList(true, &b, rows) else x.countList(false, &b, rows);
            return;
        }
        var slot: [tile]u32 align(32) = undefined;
        var i: usize = 0;
        while (i < rows.len) : (i += tile) {
            const some = rows[i..][0..@min(tile, rows.len - i)];
            for (slot[0..some.len], numbers[i..][0..some.len]) |*s, k| s.* = k + 1;
            try x.sendList(&b, &slot, some);
        }
    }
    fn countList(x: *Table, comptime note: bool, b: *const Batch, rows: []const u32) void {
        const heads: [*]align(4) R.Head = @ptrCast(@alignCast(x.at(1, 0)));
        for (b.codes[0..rows.len], rows) |k, r| {
            heads[k].n += 1;
            if (note) x.meet(&heads[k], b.ord + r);
        }
    }
    inline fn meet(x: *Table, h: *align(4) R.Head, here: u32) void {
        if (h.first <= here) return;
        x.unmet -= @intFromBool(h.first == none);
        h.first = here;
    }

    /// What `list` needs past the last row it lists.
    pub const list_room = 8;
    /// The `kept` rows that `mask` keeps, in order. No branch in here is one that a processor often guesses wrong.
    pub fn list(mask: []const u64, kept: usize, out: []u32) []const u32 {
        var have: usize = 0;
        // Most words keep nothing: whether one does is the only question.
        if (kept * 4 < mask.len) {
            for (mask, 0..) |bits, w| {
                var m = bits;
                while (m != 0) : (m &= m - 1) {
                    out[have] = @intCast(w * 64 + @ctz(m));
                    have += 1;
                }
            }
            return out[0..have];
        }
        // Eight at a time, and those past a word's last are written over: how many it keeps matters past eight only.
        for (mask, 0..) |bits, w| {
            var m = bits;
            var i = have;
            have += @popCount(m);
            while (true) {
                inline for (out[i..][0..list_room]) |*o| {
                    o.* = @as(u32, @intCast(w * 64)) + (@as(u32, @ctz(m)) & 63);
                    m &= m -% 1;
                }
                i += list_room;
                if (i >= have) break;
            }
        }
        return out[0..have];
    }

    const Batch = struct {
        codes: []const u32,
        numbers: ?[]const u32,
        mask: []const u64,
        in: []const R.Input,
        ord: u32,
        /// Some of its rows are before some that were here: a group that has a first row may get an earlier one.
        late: bool,
    };

    /// COUNT(*) alone needs no places: the records are nothing but heads.
    fn countOnly(x: *Table, comptime numbered: bool, comptime small: bool, b: *const Batch) void {
        std.debug.assert(x.l.bytes == @sizeOf(R.Head));
        for (b.mask, 0..) |bits, w| {
            if (x.unmet > 0 or b.late)
                x.countWord(numbered, small, true, b, bits, w * 64)
            else
                x.countWord(numbered, small, false, b, bits, w * 64);
        }
    }
    /// The rows of a word of the mask, from row `from` of the batch. `note`: some group may have its first row here.
    inline fn countWord(
        x: *Table,
        comptime numbered: bool,
        comptime small: bool,
        comptime note: bool,
        b: *const Batch,
        bits: u64,
        from: usize,
    ) void {
        // From key number 0's on: slot 0 is nobody's.
        const heads: [*]align(4) R.Head = @ptrCast(@alignCast(x.at(1, 0)));
        const numbers = if (numbered) b.numbers.?.ptr;
        const codes = b.codes.ptr;
        const apart: [copies]usize = if (small) .{ 0, x.slots, 2 * x.slots, 3 * x.slots } else @splat(0);
        var met: usize = 0;
        const one = struct {
            inline fn f(h: [*]align(4) R.Head, t: anytype, c: [*]const u32, ord: u32, new: *usize, copy: usize, r: usize) void {
                const k: usize = if (numbered) t[c[r]] else c[r];
                h[k + copy].n += 1;
                if (note) {
                    const here = ord + @as(u32, @intCast(r));
                    if (h[k].first <= here) return;
                    new.* += @intFromBool(h[k].first == none);
                    h[k].first = here;
                }
            }
        }.f;
        if (bits == std.math.maxInt(u64)) {
            var i = from;
            while (i < from + 64) : (i += 4) inline for (apart, 0..) |c, j| one(heads, numbers, codes, b.ord, &met, c, i + j);
        } else {
            var m = bits;
            var left = @popCount(bits);
            while (left >= 4) : (left -= 4) inline for (apart) |c| {
                one(heads, numbers, codes, b.ord, &met, c, from + @ctz(m));
                m &= m - 1;
            };
            while (m != 0) : (m &= m - 1) one(heads, numbers, codes, b.ord, &met, 0, from + @ctz(m));
        }
        if (note) x.unmet -= met;
    }

    /// Rows a tile drops go nowhere, unless the filter drops many: then the kept rows are listed, and read through the
    /// list.
    fn tiles(x: *Table, b: *const Batch) !void {
        var row: [tile + 64]u32 = undefined;
        var have: usize = 0;
        var w: usize = 0;
        while (w < b.mask.len) : (w += words) {
            const ws = b.mask[w..][0..@min(words, b.mask.len - w)];
            var kept: usize = 0;
            for (ws) |m| kept += @popCount(m);
            if (kept * 4 >= tile * 3 and w * 64 + tile <= b.codes.len) {
                // Rows listed before these come first: a group's first row is the first that it meets.
                if (have > 0) try x.listed(b, row[0..have]);
                have = 0;
                try x.whole(b, w * 64, if (kept == tile) null else ws[0..words]);
                continue;
            }
            for (ws, w..) |bits, k| {
                var m = bits;
                var i: usize = have;
                have += @popCount(m);
                while (m != 0) : (i += 4) inline for (0..4) |j| {
                    // Up to three past the last are of no row.
                    row[i + j] = @as(u32, @intCast(k * 64)) + (@as(u32, @ctz(m)) & 63);
                    m &= m -% 1;
                };
                if (have < tile) continue;
                try x.listed(b, row[0..tile]);
                have -= tile;
                @memcpy(row[0..64], row[tile..][0..64]);
            }
        }
        if (have > 0) try x.listed(b, row[0..have]);
    }

    fn listed(x: *Table, b: *const Batch, row: []const u32) !void {
        var slot: [tile]u32 align(32) = undefined;
        // Only of rows that are there: a code that was dropped may be anything.
        if (b.numbers) |t| {
            for (slot[0..row.len], row) |*s, r| s.* = t[b.codes[r]] + 1;
        } else {
            for (slot[0..row.len], row) |*s, r| s.* = b.codes[r] + 1;
        }
        try x.sendList(b, &slot, row);
    }
    fn sendList(x: *Table, b: *const Batch, slot: *align(32) const [tile]u32, row: []const u32) !void {
        var picked: R.Picked = undefined;
        const in = picked.of(b.in, row);
        var alike: @Vector(8, bool) = @splat(true);
        var i: usize = 0;
        while (i + 8 <= row.len) : (i += 8) alike &= @as(V, slot[i..][0..8].*) == @as(V, @splat(slot[0]));
        var same = @reduce(.And, alike);
        for (slot[i..row.len]) |s| same = same and s == slot[0];
        try x.send(b, slot, if (same) slot[0] else null, false, row.len, in, 0, row.ptr);
    }

    fn whole(x: *Table, b: *const Batch, from: usize, kept: ?*const [words]u64) !void {
        var codes = b.codes[from..][0..tile];
        var slot: [tile]u32 align(32) = undefined;
        if (b.numbers) |t| {
            // A row that is dropped has code 0 for this, which `numbers` always has.
            if (kept) |ws| {
                for (&slot, codes, 0..) |*s, c, r| s.* = t[c * @as(u32, @truncate(ws[r / 64] >> @intCast(r % 64) & 1))];
            } else for (&slot, codes) |*s, c| s.* = t[c];
            codes = &slot;
        }
        const next: V = @splat(1);
        var first = codes[0];
        var alike: @Vector(8, bool) = @splat(true);
        var i: usize = 0;
        if (kept) |ws| {
            var w: usize = words;
            while (w > 0) {
                w -= 1;
                if (ws[w] != 0) first = codes[w * 64 + @ctz(ws[w])];
            }
            const bytes: *const [tile / 8]u8 = @ptrCast(ws);
            const bit: V = .{ 1, 2, 4, 8, 16, 32, 64, 128 };
            while (i < tile) : (i += 8) {
                const c: V = codes[i..][0..8].*;
                const on = (@as(V, @splat(bytes[i / 8])) & bit) == bit;
                alike &= (c == @as(V, @splat(first))) | !on;
                slot[i..][0..8].* = @select(u32, on, c +% next, @as(V, @splat(0)));
            }
        } else while (i < tile) : (i += 8) {
            const c: V = codes[i..][0..8].*;
            alike &= c == @as(V, @splat(first));
            slot[i..][0..8].* = c +% next;
        }
        try x.send(b, &slot, if (@reduce(.And, alike)) first + 1 else null, kept != null, tile, b.in, from, null);
    }

    /// A tile's slots, made places, to every step. `holes`: slot 0 may be among them. The rows are those of `row`, or
    /// one after another from row `start` of the batch.
    fn send(
        x: *Table,
        b: *const Batch,
        slot: [*]align(32) const u32,
        only: ?u32,
        holes: bool,
        n: usize,
        in: []const R.Input,
        start: usize,
        row: ?[*]const u32,
    ) !void {
        var to: [tile]u32 align(32) = undefined;
        var apart: [tile]u32 align(32) = undefined;
        const units: u32 = x.l.bytes / 4;
        const spread = only == null and (x.small or (x.many and repeats(slot, n))) and x.use();
        const c = x.copy;
        const offsets: V = .{ 0, c, 2 * c, 3 * c, 0, c, 2 * c, 3 * c };
        if (only == null or holes) {
            var i: usize = 0;
            while (i < n) : (i += 8) {
                const p = @as(V, slot[i..][0..8].*) *% @as(V, @splat(units));
                to[i..][0..8].* = p;
                if (spread) apart[i..][0..8].* = p +% offsets;
            }
        }
        // What dropped rows add to slot 0 counts for nobody, but over a whole scan a sum of it could leave its type.
        if (holes) for (0..if (spread) copies else 1) |k| x.l.clear(x.at(0, k));
        if (x.unmet > 0 or b.late) {
            // A row that is nowhere is nobody's first.
            if (holes) x.head(0).first = 0;
            if (only != null and !holes) to[0] = only.? * units;
            for (to[0..if (only != null and !holes) 1 else n], 0..) |p, i| {
                const h = x.l.head(Place.at(p).in(x.base));
                const here = b.ord + if (row) |r| r[i] else @as(u32, @intCast(start + i));
                x.meet(h, here);
            }
        }
        const rows: R.Rows = .{ .n = n, .to = if (only) |s| one: {
            const it = Place.at(s * units);
            break :one if (holes) .{ .some = .{ .it = it, .to = @ptrCast(&to) } } else .{ .one = it };
        } else .{ .each = @ptrCast(if (spread) &apart else &to) } };
        try x.l.fold(x.base, &rows, in, start);
    }
    /// Whether one row in eight has its neighbour's group.
    fn repeats(slot: [*]const u32, n: usize) bool {
        var same: V = @splat(0);
        var i: usize = 0;
        while (i + 9 <= n) : (i += 8) {
            same += @intFromBool(@as(V, slot[i..][0..8].*) == @as(V, slot[i + 1 ..][0..8].*));
        }
        return @reduce(.Add, same) * 8 >= n;
    }

    /// Every total is final, for `group` to say and for `merge` to add up.
    pub fn finish(x: *Table) !void {
        try x.settle();
    }
    /// Another worker's groups `lo..hi`, by number, into this one's. Both tables are for the same query and finished.
    /// A number has the same place in both, so stretches that do not overlap may be merged at the same time.
    pub fn merge(x: *Table, y: *const Table, lo: usize, hi: usize) !void {
        std.debug.assert(x.l == y.l and x.slots == y.slots and hi < x.slots);
        std.debug.assert(!x.used and !y.used);
        for (lo + 1..hi + 1) |s| {
            const h = x.head(s);
            const o = y.head(s);
            h.first = @min(h.first, o.first);
            h.n += o.n;
        }
        try x.l.merge(x.at(lo + 1, 0), y.at(lo + 1, 0), hi - lo);
    }
    pub const Group = struct {
        l: *const R.Layout,
        rec: Bytes,

        pub fn first(g: Group) u32 {
            return g.l.head(g.rec).first;
        }
        pub fn rows(g: Group) u32 {
            return g.l.head(g.rec).n;
        }
        pub fn sum(g: Group, k: usize) ?i128 {
            return g.l.sum(g.rec, k);
        }
    };
    /// The planner's key number `k`, or null if it has no row.
    pub fn group(x: *const Table, k: usize) ?Group {
        const g: Group = .{ .l = x.l, .rec = x.at(k + 1, 0) };
        return if (g.rows() == 0) null else g;
    }
};

const testing = std.testing;

/// What a table must say of one key, worked out a row at a time.
const Expected = struct { first: u64 = std.math.maxInt(u64), n: u64 = 0, sum: [3]i128 = @splat(0), there: [3]u64 = @splat(0) };

/// Random batches of random shape, in and out of order and over one or more tables, against a sum a row at a time.
fn expectSame(seed: u64, op: R.Op, sums: usize, nullable: bool) !void {
    const a = testing.allocator;
    var prng = std.Random.DefaultPrng.init(seed);
    const r = prng.random();
    const keys = r.intRangeAtMost(usize, 1, if (r.boolean()) 6 else 900);
    var l: R.Layout = .init(nullable);
    l.add(op, ([_]u8{ 0, 1, 2 })[0..sums]);
    var want: [900]Expected = @splat(.{});
    var tables: [3]Table = undefined;
    const n_tables = r.intRangeAtMost(usize, 1, tables.len);
    for (tables[0..n_tables]) |*t| t.* = try .init(a, &l, keys, false);
    defer for (tables[0..n_tables]) |*t| t.deinit();

    const most = 1500;
    var codes: [most]u32 = undefined;
    var numbers: [900]u32 = undefined;
    for (numbers[0..keys], 0..) |*n, i| n.* = @intCast(i);
    r.shuffle(u32, numbers[0..keys]);
    var wide: [most]i64 = undefined;
    var narrow: [most]i32 = undefined;
    var dict: [7]i64 = undefined;
    var pick: [most]u32 = undefined;
    var levels: [3][most]u32 = undefined;
    var starts: [12]u64 = undefined;
    for (&starts, 0..) |*s, i| s.* = i * most;
    r.shuffle(u64, &starts);
    for (starts) |start| {
        const n = r.intRangeAtMost(usize, 1, most);
        const run = r.intRangeAtMost(usize, 1, if (r.boolean()) 700 else 2);
        const big: i64 = if (op == .sum128) std.math.maxInt(i64) else 1 << 40;
        for (0..n) |i| {
            codes[i] = if (i % run == 0) r.uintLessThan(u32, @intCast(keys)) else codes[i - 1];
            wide[i] = r.intRangeAtMost(i64, -big, big);
            narrow[i] = r.int(i32);
            pick[i] = r.uintLessThan(u32, dict.len);
            for (&levels) |*x| x[i] = @intFromBool(r.uintLessThan(u32, 10) != 0);
        }
        for (&dict) |*d| d.* = r.intRangeAtMost(i64, -big, big);
        const some_null = nullable and r.boolean();
        const in = [_]R.Input{
            .{ .at = @ptrCast(&wide), .bytes = 8, .levels = if (some_null) &levels[0] else null },
            .{ .at = @ptrCast(&narrow), .bytes = 4, .levels = if (some_null) &levels[1] else null },
            .{ .at = @ptrCast(&dict), .bytes = 8, .pick = &pick, .levels = if (some_null) &levels[2] else null },
        };
        var mask: [(most + 63) / 64]u64 = @splat(0);
        // In a thousand; one leaves most words of the mask empty.
        const drop = [_]u32{ 0, 10, 500, 950, 997, 1000 };
        const share = drop[r.uintLessThan(usize, drop.len)];
        for (0..n) |i| if (r.uintLessThan(u32, 1000) >= share) {
            mask[i / 64] |= @as(u64, 1) << @intCast(i % 64);
        };
        const through = r.boolean();
        for (0..n) |i| {
            if (mask[i / 64] >> @intCast(i % 64) & 1 == 0) {
                // Nothing may be asked of a row that is dropped, its code least of all.
                if (!through) codes[i] = r.int(u32);
                continue;
            }
            const w = &want[if (through) numbers[codes[i]] else codes[i]];
            w.first = @min(w.first, start + i);
            w.n += 1;
            for ([_]i64{ wide[i], narrow[i], dict[pick[i]] }, &w.sum, &w.there, levels) |v, *s, *there, x| {
                if (some_null and x[i] == 0) continue;
                s.* += v;
                there.* += 1;
            }
        }
        const t = &tables[r.uintLessThan(usize, n_tables)];
        const kept = mask[0 .. (n + 63) / 64];
        if (r.boolean()) {
            try t.batch(codes[0..n], if (through) numbers[0..keys] else null, kept, in[0..sums], start);
        } else {
            var room: [most + Table.list_room]u32 = undefined;
            var n_kept: usize = 0;
            for (kept) |w| n_kept += @popCount(w);
            const rows = Table.list(kept, n_kept, &room);
            var of: [most]u32 = undefined;
            for (of[0..rows.len], rows) |*o, i| o.* = if (through) numbers[codes[i]] else codes[i];
            try t.picks(of[0..rows.len], rows, in[0..sums], start, n);
        }
    }
    for (tables[0..n_tables]) |*t| try t.finish();
    const cut = r.uintAtMost(usize, keys);
    for (tables[1..n_tables]) |*t| {
        try tables[0].merge(t, cut, keys);
        try tables[0].merge(t, 0, cut);
    }
    for (want[0..keys], 0..) |w, k| {
        const g = tables[0].group(k) orelse {
            try testing.expectEqual(0, w.n);
            continue;
        };
        try testing.expectEqual(w.first, g.first());
        try testing.expectEqual(w.n, g.rows());
        for (w.sum[0..sums], w.there[0..sums], 0..) |s, there, j|
            try testing.expectEqual(if (there == 0) null else s, g.sum(j));
    }
}

test "a table by number says what a sum a row at a time says" {
    for (0..200) |seed| {
        for ([_]R.Op{ .sum64, .sum128 }) |op| for (0..4) |sums| for ([_]bool{ false, true }) |nullable| {
            errdefer std.debug.print("seed {d}, {t}, {d} sums, nullable {}\n", .{ seed, op, sums, nullable });
            try expectSame(seed, op, sums, nullable);
        };
    }
}

test "a 64-bit total that leaves its type ends the attempt, in a batch and in a merge" {
    const a = testing.allocator;
    var l: R.Layout = .init(false);
    l.add(.sum64, &.{0});
    const half: i64 = 1 << 62;
    const v = [_]i64{ half, half, -half, half };
    const in = [_]R.Input{.{ .at = @ptrCast(&v), .bytes = 8 }};
    var x: Table = try .init(a, &l, 1, false);
    defer x.deinit();
    try testing.expectError(error.NotProven, x.batch(&.{ 0, 0 }, null, &.{3}, &in, 0));
    var y: Table = try .init(a, &l, 1, false);
    defer y.deinit();
    var z: Table = try .init(a, &l, 1, false);
    defer z.deinit();
    try y.batch(&.{0}, null, &.{1}, &in, 0);
    try z.batch(&.{0}, null, &.{1}, &in, 1);
    try y.finish();
    try z.finish();
    try testing.expectError(error.NotProven, y.merge(&z, 0, 1));
}

test "a table without memory for copies does without" {
    var l: R.Layout = .init(false);
    l.add(.sum64, &.{0});
    var failing = testing.FailingAllocator.init(testing.allocator, .{ .fail_index = 1 });
    var x: Table = try .init(failing.allocator(), &l, 3, false);
    defer x.deinit();
    const v = [_]i64{ 1, 2, 3, 4, 5, 6, 7, 8 };
    try x.batch(&.{ 0, 1, 2, 0, 1, 2, 0, 1 }, null, &.{0xff}, &.{.{ .at = @ptrCast(&v), .bytes = 8 }}, 0);
    try x.finish();
    try testing.expect(failing.has_induced_failure);
    try testing.expectEqual(12, x.group(0).?.sum(0));
    try testing.expectEqual(15, x.group(1).?.sum(0));
    try testing.expectEqual(9, x.group(2).?.sum(0));
}
