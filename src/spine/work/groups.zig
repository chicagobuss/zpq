//! Groups in memory: a hash table from key to number, and for each number a record with the key and what the calls have
//! come to. Every loop of GROUP BY fills these.
//!
//! What a row needs of its group lies side by side. In arrays by group, one per column and total, each of them would
//! be a place of its own to fetch, and with many groups that is most of the work. For the same reason a record is as
//! small as it can be, and has no keys in it if the rows don't look at them.
//!
//! A result can be in several parts, but it is numbered as a whole: the group whose first row comes first is number 0.
//! So neither the answer's order nor what an ORDER BY does with ties depends on how many workers there were.

const std = @import("std");
const c = @import("../contract.zig");
const bytes = @import("../../core/bytes.zig");
const rows = @import("rows.zig");
const totals_of = @import("totals.zig");
const Allocator = std.mem.Allocator;

pub const Parts = struct {
    /// No two of them have a key in common.
    list: []Part = &.{},
    /// The keys, then the calls.
    schema: c.Schema,
    /// By number in the result.
    order: []Place = &.{},

    /// Make room for the numbers, once every part is finished.
    pub fn count(parts: *Parts, a: Allocator) !void {
        var len: usize = 0;
        for (parts.list) |part| len += part.sorted.len;
        parts.order = try a.alloc(Place, len);
    }

    /// Number the groups that begin in one piece of the input. All pieces can be done side by side.
    pub fn number(parts: *Parts, a: Allocator, piece: usize, pieces: usize) !void {
        const from = parts.cut(piece, pieces);
        const to = parts.cut(piece + 1, pieces);
        var at: usize = 0;
        var len: usize = 0;
        // The parts with groups in this piece, as a heap: none comes before the one that is half as far from the start.
        const heap = try a.alloc(Next, parts.list.len);
        defer a.free(heap);
        var n: usize = 0;
        for (parts.list, 0..) |*part, i| {
            const first = if (from) |position| part.startedBefore(position) else 0;
            const end = if (to) |position| part.startedBefore(position) else part.sorted.len;
            at += first;
            len += end - first;
            if (first == end) continue;
            heap[n] = .{ .at = part.start(first), .part = @intCast(i), .group = @intCast(first), .end = @intCast(end) };
            n += 1;
        }
        var i = n / 2;
        while (i > 0) : (i -= 1) sink(heap[0..n], i - 1);
        for (parts.order[at..][0..len]) |*place| {
            const first = &heap[0];
            const part = &parts.list[first.part];
            place.* = .{ .part = first.part, .group = part.sorted[first.group] };
            first.group += 1;
            if (first.group < first.end) first.at = part.start(first.group) else {
                n -= 1;
                first.* = heap[n];
            }
            sink(heap[0..n], 0);
        }
    }

    /// Where a piece begins, null for the first one's beginning and the last one's end. Which groups are in which part
    /// is chance, so what cuts one part evenly does so with all of them.
    fn cut(parts: *const Parts, piece: usize, pieces: usize) ?c.Position {
        if (piece == 0 or piece == pieces) return null;
        var most: *const Part = &parts.list[0];
        for (parts.list) |*part| if (part.sorted.len > most.sorted.len) {
            most = part;
        };
        return if (most.sorted.len == 0) null else most.start(most.sorted.len * piece / pieces);
    }

    /// Lend the numbered groups. The parts must stay where they are.
    pub fn table(parts: *const Parts) c.GroupTable {
        return .{ .ctx = parts, .len = parts.order.len, .gather = gather };
    }

    const Next = struct { at: c.Position, part: u32, group: u32, end: u32 };

    fn sink(heap: []Next, from: usize) void {
        var i = from;
        while (2 * i + 1 < heap.len) {
            var first = 2 * i + 1;
            if (first + 1 < heap.len and heap[first + 1].at.before(heap[first].at)) first += 1;
            if (!heap[first].at.before(heap[i].at)) return;
            std.mem.swap(Next, &heap[i], &heap[first]);
            i = first;
        }
    }

    pub fn deinit(parts: *Parts, a: Allocator) void {
        for (parts.list) |*part| part.deinit();
        a.free(parts.list);
        a.free(parts.order);
    }
};

const Place = struct { part: u32, group: u32 };

/// Some of the groups, as rows: the keys, then the calls.
fn gather(ctx: *const anyopaque, indices: []const usize, lease: c.Lease) anyerror!c.Tile {
    const parts: *const Parts = @ptrCast(@alignCast(ctx));
    const a = lease.allocator;
    const columns = try a.alloc(c.Column, parts.schema.len);
    for (columns, parts.schema, 0..) |*column, field, i| {
        const cells: Cells = .{ .parts = parts, .indices = indices, .column = i };
        column.* = try rows.columnFrom(a, field.lane(), indices.len, cells, false);
    }
    return .{ .columns = columns, .len = indices.len };
}

const Cells = struct {
    parts: *const Parts,
    indices: []const usize,
    column: usize,

    pub fn at(cells: Cells, i: usize) ?rows.Value {
        const place = cells.parts.order[cells.indices[i]];
        return cells.parts.list[place.part].value(cells.column, place.group);
    }
};

/// Where a group's keys and totals stand. They are made of whole words, in one record or in two.
pub const Layout = struct {
    keys: []const Key,
    totals: []const Total,
    answers: []const c.Answer,
    /// Shared distinct sets: one per unique `(arg, filter, lane)` among distinct totals.
    distinct: []const Distinct = &.{},
    /// For each total: its index in `distinct`, or null if not distinct. Empty when `distinct` is empty.
    total_distinct: []const ?u32 = &.{},
    /// How long a group's records are.
    words: [2]usize,

    const Key = struct { lane: c.Lane, in: Words };
    const Total = struct { keep: totals_of.Keep, in: Words };
    const Words = struct { record: u1, at: usize };

    pub const Distinct = struct {
        lane: c.Lane,
        /// Indices in `Layout.totals` fed by this distinct set (e.g. sum and count for `AVG(DISTINCT x)`).
        totals: []const u32,
        /// Representative index in `GroupPlan.totals` (supplies `arg` and `filter`).
        first_total: u32,
    };

    /// `apart`: the totals have a record of their own, for a loop that knows a row's group without its key.
    /// When `answers` is empty, each total produces one `.itself` answer in order.
    pub fn init(a: Allocator, keys: c.Schema, totals: []const c.Total, answers: []const c.Answer, apart: bool) !Layout {
        var words: [2]usize = .{ 0, 0 };
        const key_list = try a.alloc(Key, keys.len);
        errdefer a.free(key_list);
        for (key_list, keys) |*key, field| {
            key.* = .{ .lane = field.lane(), .in = .{ .record = 0, .at = words[0] } };
            words[0] += switch (key.lane) {
                .boolean, .int, .double => 1,
                .wide => 2,
                .bytes => 2, // its length, and where it begins in the part's text
            };
        }
        const total_list = try a.alloc(Total, totals.len);
        errdefer a.free(total_list);
        const record: u1 = @intFromBool(apart);
        var any_distinct = false;
        for (total_list, totals) |*kept, total| {
            kept.* = .{ .keep = total.keep, .in = .{ .record = record, .at = words[record] } };
            words[record] += switch (total.keep) {
                inline else => |keep| wordsOf(totals_of.Of(keep)),
            };
            if (total.distinct != null) any_distinct = true;
        }
        const answer_list = if (answers.len > 0)
            try a.dupe(c.Answer, answers)
        else blk: {
            const list = try a.alloc(c.Answer, totals.len);
            for (list, 0..) |*ans, i| ans.* = .{ .of = @intCast(i), .as = .itself };
            break :blk list;
        };
        errdefer a.free(answer_list);

        if (!any_distinct) {
            return .{ .keys = key_list, .totals = total_list, .answers = answer_list, .words = words };
        }

        const total_distinct = try a.alloc(?u32, totals.len);
        errdefer a.free(total_distinct);
        @memset(total_distinct, null);

        var specs: std.ArrayList(Distinct) = .empty;
        errdefer {
            for (specs.items) |spec| a.free(spec.totals);
            specs.deinit(a);
        }
        for (totals, 0..) |total, i| {
            const lane = total.distinct orelse continue;
            if (total_distinct[i] != null) continue;
            const ds_idx: u32 = @intCast(specs.items.len);
            var members: std.ArrayList(u32) = .empty;
            errdefer members.deinit(a);
            for (totals[i..], i..) |other, j| {
                if (other.distinct == lane and other.arg == total.arg and other.filter == total.filter) {
                    total_distinct[j] = ds_idx;
                    try members.append(a, @intCast(j));
                }
            }
            const owned = try members.toOwnedSlice(a);
            errdefer a.free(owned);
            try specs.append(a, .{
                .lane = lane,
                .totals = owned,
                .first_total = @intCast(i),
            });
        }
        const distinct_list = try specs.toOwnedSlice(a);
        return .{
            .keys = key_list,
            .totals = total_list,
            .answers = answer_list,
            .distinct = distinct_list,
            .total_distinct = total_distinct,
            .words = words,
        };
    }

    pub fn isDistinct(layout: *const Layout, which: usize) bool {
        return layout.total_distinct.len > 0 and layout.total_distinct[which] != null;
    }

    pub fn deinit(layout: Layout, a: Allocator) void {
        a.free(layout.keys);
        a.free(layout.totals);
        a.free(layout.answers);
        for (layout.distinct) |spec| a.free(spec.totals);
        a.free(layout.distinct);
        a.free(layout.total_distinct);
    }

    fn wordsOf(comptime T: type) usize {
        comptime std.debug.assert(@alignOf(T) <= @alignOf(u64) and @sizeOf(T) % @sizeOf(u64) == 0);
        return @sizeOf(T) / @sizeOf(u64);
    }
};

/// Per-part open-addressed hash set of `(group, value)` pairs for DISTINCT aggregates, with an intrusive
/// singly-linked list per group so `Part.take` iterates only that group's values.
const DistinctSet = struct {
    const none = std.math.maxInt(u32);

    /// Upper 32 bits of mixed `(group, val_hash)` | `(entry_idx + 1)`. Zero means empty.
    slots: []u64 = &.{},
    groups: std.ArrayList(u32) = .empty,
    /// Unmixed value hash so merging into another part re-mixes with the target group id without rehashing.
    val_hashes: std.ArrayList(u64) = .empty,
    next: std.ArrayList(u32) = .empty,
    heads: std.ArrayList(u32) = .empty,
    words: std.ArrayList(u64) = .empty,
    text: std.ArrayList(u8) = .empty,

    fn deinit(ds: *DistinctSet, a: Allocator) void {
        a.free(ds.slots);
        ds.groups.deinit(a);
        ds.val_hashes.deinit(a);
        ds.next.deinit(a);
        ds.heads.deinit(a);
        ds.words.deinit(a);
        ds.text.deinit(a);
        ds.* = .{};
    }

    fn size(ds: *const DistinctSet) usize {
        return ds.slots.len * @sizeOf(u64) +
            ds.groups.items.len * (@sizeOf(u32) * 2 + @sizeOf(u64)) +
            ds.heads.items.len * @sizeOf(u32) +
            ds.words.items.len * @sizeOf(u64) +
            ds.text.items.len;
    }

    inline fn wordWidth(comptime lane: c.Lane) usize {
        return switch (lane) {
            .boolean, .int, .double => 1,
            .wide, .bytes => 2,
        };
    }

    inline fn mixGroup(group: u32, val_hash: u64) u64 {
        var z = val_hash ^ (@as(u64, group) *% 0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)) *% 0xbf58_476d_1ce4_e5b9;
        z = (z ^ (z >> 27)) *% 0x94d0_49bb_1331_11eb;
        return z ^ (z >> 31);
    }

    inline fn holds(ds: *const DistinctSet, comptime lane: c.Lane, idx: usize, x: rows.Of(lane)) bool {
        const cell = ds.words.items.ptr + idx * wordWidth(lane);
        return switch (lane) {
            .boolean => cell[0] == @intFromBool(x),
            .int => cell[0] == @as(u64, @bitCast(x)),
            .double => cell[0] == rows.canonDoubleBits(x),
            .wide => @as(u128, cell[1]) << 64 | cell[0] == @as(u128, @bitCast(x)),
            .bytes => cell[0] == x.len and bytes.keyEql(ds.text.items[@intCast(cell[1])..][0..x.len], x),
        };
    }

    inline fn valueAt(ds: *const DistinctSet, comptime lane: c.Lane, idx: usize) rows.Of(lane) {
        const cell = ds.words.items.ptr + idx * wordWidth(lane);
        return switch (lane) {
            .boolean => cell[0] != 0,
            .int => @bitCast(cell[0]),
            .double => @bitCast(cell[0]),
            .wide => @bitCast(@as(u128, cell[1]) << 64 | cell[0]),
            .bytes => ds.text.items[@intCast(cell[1])..][0..@intCast(cell[0])],
        };
    }

    fn grow(ds: *DistinctSet, a: Allocator) !void {
        const slots = try twiceAsMany(a, &ds.slots, ds.groups.items.len);
        const mask = slots.len - 1;
        for (ds.groups.items, ds.val_hashes.items, 1..) |group, vh, number| {
            const h = mixGroup(group, vh);
            var slot: usize = @truncate(h);
            while (slots[slot & mask] != 0) slot +%= 1;
            slots[slot & mask] = h >> 32 << 32 | number;
        }
    }

    /// Insert `(group, x)` if absent. Returns true iff the value was not yet seen for `group`.
    fn insert(
        ds: *DistinctSet,
        a: Allocator,
        comptime lane: c.Lane,
        group: u32,
        x: rows.Of(lane),
        val_hash: u64,
    ) !bool {
        if (ds.groups.items.len * 2 >= ds.slots.len) try ds.grow(a);
        const h = mixGroup(group, val_hash);
        const mask = ds.slots.len - 1;
        var slot: usize = @truncate(h);
        while (ds.slots[slot & mask] != 0) : (slot +%= 1) {
            const entry = ds.slots[slot & mask];
            const idx = @as(u32, @truncate(entry)) - 1;
            if (entry >> 32 == h >> 32 and ds.groups.items[idx] == group and ds.holds(lane, idx, x)) {
                return false;
            }
        }
        const idx_usize = ds.groups.items.len;
        if (idx_usize + 1 >= std.math.maxInt(u32)) return error.TooManyGroups;
        const idx: u32 = @intCast(idx_usize);
        const w = wordWidth(lane);
        if (group >= ds.heads.items.len) {
            try ds.heads.appendNTimes(a, none, @as(usize, group) + 1 - ds.heads.items.len);
        }
        try ds.groups.ensureUnusedCapacity(a, 1);
        try ds.val_hashes.ensureUnusedCapacity(a, 1);
        try ds.next.ensureUnusedCapacity(a, 1);
        try ds.words.ensureUnusedCapacity(a, w);
        if (lane == .bytes) try ds.text.ensureUnusedCapacity(a, x.len);
        errdefer comptime unreachable;

        ds.groups.appendAssumeCapacity(group);
        ds.val_hashes.appendAssumeCapacity(val_hash);
        ds.next.appendAssumeCapacity(ds.heads.items[group]);
        ds.heads.items[group] = idx;
        const off = ds.words.items.len;
        ds.words.items.len += w;
        const cell = ds.words.items.ptr + off;
        switch (lane) {
            .boolean => cell[0] = @intFromBool(x),
            .int => cell[0] = @bitCast(x),
            .double => cell[0] = rows.canonDoubleBits(x),
            .wide => {
                const u: u128 = @bitCast(x);
                cell[0] = @truncate(u);
                cell[1] = @truncate(u >> 64);
            },
            .bytes => {
                cell[0] = x.len;
                cell[1] = ds.text.items.len;
                ds.text.appendSliceAssumeCapacity(x);
            },
        }
        ds.slots[slot & mask] = h >> 32 << 32 | (@as(u64, idx) + 1);
        return true;
    }
};

/// Empty slots for `len` entries and as many more. The old ones go first: everything in them is known without them, and
/// both together would be the most that a table ever holds. If there is no room for the new ones there are none, and
/// the next entry tries again.
fn twiceAsMany(a: Allocator, slots: *[]u64, len: usize) ![]u64 {
    a.free(slots.*);
    slots.* = &.{};
    slots.* = try a.alloc(u64, @max(64, try std.math.ceilPowerOfTwo(usize, 2 * len + 2)));
    @memset(slots.*, 0);
    return slots.*;
}

/// A part's groups, share by share.
pub const Shares = struct {
    first: []u32 = &.{},
    groups: []u32 = &.{},

    pub fn of(shares: Shares, n: usize) []const u32 {
        return shares.groups[shares.first[n]..shares.first[n + 1]];
    }

    pub fn deinit(shares: *Shares, a: Allocator) void {
        a.free(shares.first);
        a.free(shares.groups);
        shares.* = .{};
    }
};

/// A hash table of groups.
pub const Part = struct {
    a: Allocator,
    /// The same for all parts of a step, and theirs to read only.
    layout: *const Layout,
    /// By hash: its upper half, and below it the number of the group plus one. Zero where there is none.
    slots: []u64 = &.{},
    /// By group: its records, as the layout has them.
    records: [2]std.ArrayList(u64) = @splat(.empty),
    /// By group: a bit for each key that is NULL. Empty as long as none is, and then nobody needs to look.
    nulls: std.ArrayList(u64) = .empty,
    /// The text keys, one behind the other.
    text: std.ArrayList(u8) = .empty,
    hashes: std.ArrayList(u64) = .empty,
    /// Of each group's first row.
    positions: std.ArrayList(c.Position) = .empty,
    /// The last of them. Rows that come after it begin no group that is there.
    latest: c.Position = .{ .segment = 0, .row = 0 },
    /// The groups in order of first appearance, after `finish`.
    sorted: []u32 = &.{},
    /// Per-part distinct sets, lazily allocated to `layout.distinct.len` on first distinct insert.
    distinct: []DistinctSet = &.{},

    pub fn init(a: Allocator, layout: *const Layout) Part {
        return .{ .a = a, .layout = layout };
    }

    pub fn deinit(part: *Part) void {
        const a = part.a;
        for (part.layout.totals, 0..) |own, which| switch (own.keep) {
            inline else => |keep| if (@hasDecl(totals_of.Of(keep), "deinit")) {
                for (0..part.len()) |group| part.total(keep, which, group).deinit(a);
            },
        };
        part.freeDistinct();
        a.free(part.slots);
        for (&part.records) |*list| list.deinit(a);
        part.nulls.deinit(a);
        part.text.deinit(a);
        part.hashes.deinit(a);
        part.positions.deinit(a);
        a.free(part.sorted);
        part.* = .init(a, part.layout);
    }

    fn freeDistinct(part: *Part) void {
        for (part.distinct) |*ds| ds.deinit(part.a);
        part.a.free(part.distinct);
        part.distinct = &.{};
    }

    fn ensureDistinct(part: *Part) !void {
        if (part.distinct.len == 0 and part.layout.distinct.len > 0) {
            part.distinct = try part.a.alloc(DistinctSet, part.layout.distinct.len);
            @memset(part.distinct, .{});
        }
    }

    pub fn len(part: *const Part) usize {
        return part.hashes.items.len;
    }

    /// About how much memory the rows go to, all over it.
    pub fn size(part: *const Part) usize {
        const words = part.layout.words;
        var bytes_used = part.slots.len * @sizeOf(u64) + part.len() * (words[0] + words[1]) * @sizeOf(u64);
        for (part.distinct) |*ds| bytes_used += ds.size();
        return bytes_used;
    }

    /// A key that somebody lends: in a row, or of another part's group.
    pub const Lent = union(enum) {
        row: struct { columns: []const c.Column, lane: usize },
        group: struct { of: *const Part, n: usize },

        fn value(lent: Lent, key: usize) ?rows.Value {
            return switch (lent) {
                .row => |row| rows.value(row.columns[key], row.lane),
                .group => |group| group.of.value(key, group.n),
            };
        }
    };

    /// The groups of some rows of `input`, in their order. A key not seen before gets the next number.
    pub fn findAll(
        part: *Part,
        keys: []const c.Column,
        input: c.Tile,
        some: rows.Lanes,
        hashes: []const u64,
        groups: []u32,
    ) !void {
        const lanes = some.each;
        var buffer: [rows.block]bool = undefined;
        const found = buffer[0..lanes.len];
        @memset(found, false);
        // Most rows have a group that is there, in the first place where their hash fits. So that is looked at for all
        // of them, one step after the other, and only what is left goes the long way. There are no slots after a refusal,
        // and no groups if the first one was refused.
        if (part.slots.len > 0 and part.len() > 0) {
            const mask = part.slots.len - 1;
            for (hashes, groups, found) |hash, *group, *known| {
                var slot: usize = @truncate(hash);
                var entry = part.slots[slot & mask];
                while (entry != 0 and entry >> 32 != hash >> 32) {
                    slot +%= 1;
                    entry = part.slots[slot & mask];
                }
                const number: u32 = @truncate(entry);
                known.* = number != 0;
                group.* = number -| 1;
            }
            for (part.layout.keys, keys, 0..) |key, column, i| switch (key.lane) {
                inline else => |lane| if (part.nulls.items.len > 0 or column.valid.len > 0)
                    part.compare(lane, true, i, column, lanes, groups, found)
                else
                    part.compare(lane, false, i, column, lanes, groups, found),
            };
        }
        for (lanes, hashes, groups, found) |lane, hash, *group, known| if (!known) {
            const row: Lent = .{ .row = .{ .columns = keys, .lane = lane } };
            group.* = try part.find(row, hash, try input.position(lane));
        };
        if ((try input.position(lanes[0])).before(part.latest)) {
            for (lanes, groups) |lane, group| part.beginsBy(group, try input.position(lane));
        }
    }

    /// Take back what was `found` wherever one key is another in that group.
    fn compare(
        part: *const Part,
        comptime lane: c.Lane,
        comptime nulls: bool,
        key: usize,
        column: c.Column,
        lanes: []const u32,
        groups: []const u32,
        found: []bool,
    ) void {
        const cells = part.field(part.layout.keys[key].in);
        const values: rows.Values(rows.Of(lane)) = .of(column);
        switch (values) {
            inline else => |from| for (lanes, groups, found) |at, group, *known| {
                const none = nulls and !rows.valid(column.valid, at);
                const same = if (nulls and none != part.isNull(key, group))
                    false
                else
                    none or part.holds(lane, cells.in(group), from.at(at));
                known.* = known.* and same;
            },
        }
    }

    /// The group with this key. One not seen before gets the next number, and `at` as its first position.
    pub fn find(part: *Part, key: Lent, hash: u64, at: c.Position) !u32 {
        if (part.len() * 2 >= part.slots.len) try part.grow();
        const mask = part.slots.len - 1;
        var slot: usize = @truncate(hash);
        while (part.slots[slot & mask] != 0) : (slot +%= 1) {
            const entry = part.slots[slot & mask];
            const group = @as(u32, @truncate(entry)) - 1;
            if (entry >> 32 == hash >> 32 and part.has(group, key)) return group;
        }
        const number: u32 = @intCast(part.len() + 1);
        if (number == std.math.maxInt(u32)) return error.TooManyGroups;
        try part.add(key);
        errdefer comptime unreachable;
        part.hashes.appendAssumeCapacity(hash);
        part.positions.appendAssumeCapacity(at);
        if (part.latest.before(at)) part.latest = at;
        part.slots[slot & mask] = hash >> 32 << 32 | number;
        return number - 1;
    }

    fn has(part: *const Part, group: u32, key: Lent) bool {
        return for (part.layout.keys, 0..) |own, i| {
            const x = key.value(i) orelse if (part.isNull(i, group)) continue else break false;
            const same = !part.isNull(i, group) and switch (own.lane) {
                inline else => |lane| part.holds(lane, part.field(own.in).in(group), @field(x, @tagName(lane))),
            };
            if (!same) break false;
        } else true;
    }

    /// Whether a key that isn't NULL is this one. Zeros of both signs are one key, and so are all NaNs.
    inline fn holds(part: *const Part, comptime lane: c.Lane, cell: [*]const u64, x: rows.Of(lane)) bool {
        return switch (lane) {
            .boolean => cell[0] == @intFromBool(x),
            .int => cell[0] == @as(u64, @bitCast(x)),
            .double => cell[0] == rows.canonDoubleBits(x),
            .wide => @as(u128, cell[1]) << 64 | cell[0] == @as(u128, @bitCast(x)),
            .bytes => cell[0] == x.len and bytes.keyEql(part.text.items[@intCast(cell[1])..][0..x.len], x),
        };
    }

    inline fn isNull(part: *const Part, key: usize, group: usize) bool {
        const bits = part.nulls.items;
        return bits.len > 0 and bits[group * nullWords(part.layout.*) + key / 64] >> @intCast(key % 64) & 1 != 0;
    }

    inline fn nullWords(layout: Layout) usize {
        return (layout.keys.len + 63) / 64;
    }

    /// The same words in the record of every group.
    const Field = struct {
        first: [*]u64,
        words: usize,
        /// Of all groups together.
        end: usize,

        inline fn in(f: Field, group: usize) [*]u64 {
            // A number of another part's group would write into memory that belongs to somebody else.
            if (std.debug.runtime_safety) std.debug.assert((group + 1) * f.words <= f.end);
            return f.first + group * f.words;
        }
    };

    inline fn field(part: *const Part, place: Layout.Words) Field {
        const all = part.records[place.record].items;
        return .{ .first = all.ptr + place.at, .words = part.layout.words[place.record], .end = all.len };
    }

    /// Room for one more group, and its records: the key, and totals of nothing.
    fn add(part: *Part, key: Lent) !void {
        const a = part.a;
        const group = part.len();
        var text: usize = 0;
        var any_null = false;
        for (part.layout.keys, 0..) |_, i| {
            const x = key.value(i) orelse {
                any_null = true;
                continue;
            };
            if (x == .bytes) text += x.bytes.len;
        }
        try part.text.ensureUnusedCapacity(a, text);
        try part.hashes.ensureUnusedCapacity(a, 1);
        try part.positions.ensureUnusedCapacity(a, 1);
        for (&part.records, part.layout.words) |*list, words| try list.ensureUnusedCapacity(a, words);
        if (any_null or part.nulls.items.len > 0) {
            // All groups before the first NULL have none.
            const more = (group + 1) * nullWords(part.layout.*) - part.nulls.items.len;
            try part.nulls.appendNTimes(a, 0, more);
        }

        for (&part.records, part.layout.words) |*list, words| list.items.len += words;
        for (part.layout.keys, 0..) |own, i| {
            const cell = part.field(own.in).in(group);
            const x = key.value(i) orelse {
                part.nulls.items[group * nullWords(part.layout.*) + i / 64] |= @as(u64, 1) << @intCast(i % 64);
                cell[0] = 0;
                continue;
            };
            switch (x) {
                .boolean => |v| cell[0] = @intFromBool(v),
                .int => |v| cell[0] = @bitCast(v),
                .double => |v| cell[0] = rows.canonDoubleBits(v),
                .wide => |v| {
                    cell[0] = @truncate(@as(u128, @bitCast(v)));
                    cell[1] = @truncate(@as(u128, @bitCast(v)) >> 64);
                },
                .bytes => |v| {
                    cell[0] = v.len;
                    cell[1] = part.text.items.len;
                    part.text.appendSliceAssumeCapacity(v);
                },
            }
        }
        for (part.layout.totals, 0..) |own, which| switch (own.keep) {
            inline else => |keep| part.total(keep, which, group).* = .{},
        };
    }

    /// What `group` has in a column of the result: the keys, then the answers. Text is lent until the next `find`.
    pub fn value(part: *const Part, column: usize, group: usize) ?rows.Value {
        const keys = part.layout.keys;
        // `finish` has seen that every answer can be handed out.
        if (column >= keys.len) return part.answerValue(part.layout.answers[column - keys.len], group) catch unreachable;
        if (part.isNull(column, group)) return null;
        const cell = part.field(keys[column].in).in(group);
        return switch (keys[column].lane) {
            .boolean => .{ .boolean = cell[0] != 0 },
            .int => .{ .int = @bitCast(cell[0]) },
            .double => .{ .double = @bitCast(cell[0]) },
            .wide => .{ .wide = @bitCast(@as(u128, cell[1]) << 64 | cell[0]) },
            .bytes => .{ .bytes = part.text.items[@intCast(cell[1])..][0..@intCast(cell[0])] },
        };
    }

    fn answerValue(part: *const Part, answer: c.Answer, group: usize) !?rows.Value {
        const keep = part.layout.totals[answer.of].keep;
        return switch (answer.as) {
            .itself => switch (keep) {
                inline else => |k| part.total(k, answer.of, group).value(),
            },
            .mean => switch (keep) {
                .int => totals_of.meanInt(part.total(.int, answer.of, group).*, part.total(.count, answer.count.?, group).n),
                .wide => totals_of.meanWide(part.total(.wide, answer.of, group).*),
                .double => totals_of.meanDouble(part.total(.double, answer.of, group).*, part.total(.count, answer.count.?, group).n),
                else => unreachable,
            },
            .dec_mean => |dm| switch (keep) {
                .int => totals_of.decMeanInt(part.total(.int, answer.of, group).*, part.total(.count, answer.count.?, group).n, dm.shift, dm.narrow),
                .wide => totals_of.decMeanWide(part.total(.wide, answer.of, group).*, dm.shift, dm.narrow),
                else => unreachable,
            },
        };
    }

    pub inline fn total(
        part: *const Part,
        comptime keep: totals_of.Keep,
        which: usize,
        group: usize,
    ) *totals_of.Of(keep) {
        return @ptrCast(part.field(part.layout.totals[which].in).in(group));
    }

    /// Each lane of `arg` goes to one total of its group. Without an argument every row counts.
    pub fn fold(part: *Part, which: usize, groups: []const u32, lanes: rows.Lanes, arg: ?c.Column) !void {
        const own = part.layout.totals[which];
        const kept = part.field(own.in);
        switch (own.keep) {
            inline else => |keep| {
                const Total = totals_of.Of(keep);
                const values: rows.Values(Total.Arg) = .of(arg orelse .{ .data = .omitted });
                switch (values) {
                    inline else => |from| for (groups, lanes.each) |group, lane| if (rows.valid(from.valid, lane)) {
                        const into: *Total = @ptrCast(kept.in(group));
                        try into.add(part.a, from.at(lane));
                    },
                }
            },
        }
    }

    /// The same with one group for all lanes, of which there are some and at most a block.
    pub fn foldInto(part: *Part, which: usize, group: usize, lanes: rows.Lanes, arg: ?c.Column) !void {
        switch (part.layout.totals[which].keep) {
            inline else => |keep| {
                const Arg = totals_of.Of(keep).Arg;
                const values: rows.Values(Arg) = .of(arg orelse .{ .data = .omitted });
                const kept = part.total(keep, which, group);
                if (Arg != void and lanes.run and values == .plain and values.plain.valid.len == 0) {
                    return kept.addAll(part.a, values.plain.values[lanes.each[0]..][0..lanes.each.len]);
                }
                var buffer: [rows.block]Arg = undefined;
                var n: usize = 0;
                switch (values) {
                    inline else => |from| for (lanes.each) |lane| if (rows.valid(from.valid, lane)) {
                        buffer[n] = from.at(lane);
                        n += 1;
                    },
                }
                try kept.addAll(part.a, buffer[0..n]);
            },
        }
    }

    /// Fold a block of rows into every total sharing distinct set `ds_idx`.
    /// `groups` may be null when all lanes belong to group 0 (`keys.len == 0`).
    pub fn foldDistinct(
        part: *Part,
        ds_idx: usize,
        groups: ?[]const u32,
        lanes: rows.Lanes,
        arg: c.Column,
    ) !void {
        var lane_buf: [rows.block]u32 = undefined;
        var group_buf: [rows.block]u32 = undefined;
        var eff_lanes = lanes;
        var eff_groups: ?[]const u32 = groups;
        if (arg.valid.len > 0) {
            var m: usize = 0;
            for (lanes.each, 0..) |lane, i| if (rows.valid(arg.valid, lane)) {
                lane_buf[m] = lane;
                if (groups) |gs| group_buf[m] = gs[i];
                m += 1;
            };
            if (m == 0) return;
            eff_lanes = .of(lane_buf[0..m]);
            eff_groups = if (groups != null) group_buf[0..m] else null;
        }
        var hash_buf: [rows.block]u64 = undefined;
        const val_hashes = hash_buf[0..eff_lanes.each.len];
        const cols: [1]c.Column = .{arg};
        rows.hash(.{ .columns = &cols }, eff_lanes.indices(), .equal, val_hashes, null);
        try part.ensureDistinct();
        const spec = part.layout.distinct[ds_idx];
        const ds = &part.distinct[ds_idx];
        switch (spec.lane) {
            inline else => |lane| {
                const values: rows.Values(rows.Of(lane)) = .of(arg);
                switch (values) {
                    inline else => |from| for (eff_lanes.each, val_hashes, 0..) |at, vh, i| {
                        const group: u32 = if (eff_groups) |gs| gs[i] else 0;
                        std.debug.assert(group < part.len());
                        const x = from.at(at);
                        if (try ds.insert(part.a, lane, group, x, vh)) {
                            // Pass the canonicalized value that `DistinctSet` stored (e.g. +0.0 for -0.0) so
                            // 1-worker swap and multi-worker `take` produce identical bits for SUM/AVG DISTINCT.
                            const stored: rows.Of(lane) = if (lane == .double) @bitCast(rows.canonDoubleBits(x)) else x;
                            for (spec.totals) |which| try part.addDistinctValue(lane, which, group, stored);
                        }
                    },
                }
            },
        }
    }

    fn addDistinctValue(part: *Part, comptime lane: c.Lane, which: usize, group: usize, x: rows.Of(lane)) !void {
        switch (part.layout.totals[which].keep) {
            .count => try part.total(.count, which, group).add(part.a, {}),
            inline else => |keep| {
                const Total = totals_of.Of(keep);
                if (Total.Arg == rows.Of(lane)) {
                    try part.total(keep, which, group).add(part.a, x);
                } else unreachable;
            },
        }
    }

    /// Which of the `shares` a hash belongs to. Their number is a power of two.
    pub fn shareOf(hash: u64, shares: usize) usize {
        const bits = std.math.log2_int(usize, shares);
        return hash >> 1 >> @intCast(63 - bits);
    }

    /// The groups by share of their hash, for those who take them. Close by, they are taken in the order they stand in.
    pub fn share(part: *const Part, a: Allocator, shares: usize) !Shares {
        const first = try a.alloc(u32, shares + 1);
        errdefer a.free(first);
        const groups = try a.alloc(u32, part.len());
        @memset(first, 0);
        for (part.hashes.items) |hash| first[shareOf(hash, shares)] += 1;
        var n: u32 = 0;
        for (first) |*from| {
            n += from.*;
            from.* = n;
        }
        // From the last to the first, each share's end moves down to its beginning.
        var group = part.len();
        while (group > 0) {
            group -= 1;
            const from = &first[shareOf(part.hashes.items[group], shares)];
            from.* -= 1;
            groups[from.*] = @intCast(group);
        }
        return .{ .first = first, .groups = groups };
    }

    /// Add some of the groups of `other`.
    pub fn takeAll(part: *Part, other: *const Part, groups: []const u32) !void {
        for (groups, 0..) |group, i| {
            // They stand far apart, so by the time one is needed it had better be on its way.
            if (i + 8 < groups.len) other.fetch(groups[i + 8]);
            try part.take(other, group);
        }
    }

    fn fetch(part: *const Part, group: usize) void {
        @prefetch(&part.hashes.items[group], .{});
        @prefetch(&part.positions.items[group], .{});
        for (&part.records, part.layout.words) |*list, words| {
            if (words > 0) @prefetch(&list.items[group * words], .{});
        }
    }

    /// Add one of them.
    pub fn take(part: *Part, other: *const Part, group: usize) !void {
        const at = other.positions.items[group];
        const to = try part.find(.{ .group = .{ .of = other, .n = group } }, other.hashes.items[group], at);
        part.beginsBy(to, at);
        for (part.layout.totals, 0..) |own, which| {
            if (part.layout.isDistinct(which)) continue;
            switch (own.keep) {
                inline else => |keep| try part.total(keep, which, to).merge(part.a, other.total(keep, which, group)),
            }
        }
        if (other.distinct.len > 0) {
            try part.ensureDistinct();
            for (part.layout.distinct, 0..) |spec, ds_idx| {
                const src = &other.distinct[ds_idx];
                if (group >= src.heads.items.len) continue;
                var e = src.heads.items[group];
                while (e != DistinctSet.none) : (e = src.next.items[e]) {
                    switch (spec.lane) {
                        inline else => |lane| {
                            const x = src.valueAt(lane, e);
                            if (try part.distinct[ds_idx].insert(part.a, lane, to, x, src.val_hashes.items[e])) {
                                for (spec.totals) |which| try part.addDistinctValue(lane, which, to, x);
                            }
                        },
                    }
                }
            }
        }
    }

    /// `group` has a row at `at`, which may come before its first one so far.
    pub fn beginsBy(part: *Part, group: usize, at: c.Position) void {
        const first = &part.positions.items[group];
        if (at.before(first.*)) first.* = at;
    }

    /// No more rows or groups come. Fails if an answer can't be handed out (e.g. decimal SUM/AVG overflow).
    pub fn finish(part: *Part) !void {
        part.freeDistinct();
        part.sorted = try part.a.alloc(u32, part.len());
        for (part.sorted, 0..) |*group, i| group.* = @intCast(i);
        std.mem.sortUnstable(u32, part.sorted, part.positions.items, earlier);
        for (part.layout.answers) |answer| {
            const can_fail = answer.as == .dec_mean or
                (answer.as == .itself and part.layout.totals[answer.of].keep == .wide);
            if (can_fail) {
                for (0..part.len()) |group| _ = try part.answerValue(answer, group);
            }
        }
    }

    fn earlier(positions: []const c.Position, x: u32, y: u32) bool {
        return positions[x].before(positions[y]);
    }

    /// Where the group that is number `n` after sorting began.
    fn start(part: Part, n: usize) c.Position {
        return part.positions.items[part.sorted[n]];
    }

    /// How many of its groups began before `at`.
    fn startedBefore(part: *const Part, at: c.Position) usize {
        return std.sort.partitionPoint(u32, part.sorted, StartsBefore{ .part = part, .at = at }, StartsBefore.is);
    }

    const StartsBefore = struct {
        part: *const Part,
        at: c.Position,

        fn is(ctx: StartsBefore, group: u32) bool {
            return ctx.part.positions.items[group].before(ctx.at);
        }
    };

    fn grow(part: *Part) !void {
        const slots = try twiceAsMany(part.a, &part.slots, part.len());
        for (part.hashes.items, 1..) |hash, number| {
            var slot: usize = @truncate(hash);
            while (slots[slot & (slots.len - 1)] != 0) slot +%= 1;
            slots[slot & (slots.len - 1)] = hash >> 32 << 32 | number;
        }
    }
};

/// So many bytes, and no more.
const Room = struct {
    left: usize = std.math.maxInt(usize),

    fn allocator(room: *Room) Allocator {
        return .{ .ptr = room, .vtable = &.{
            .alloc = alloc,
            .resize = Allocator.noResize,
            .remap = Allocator.noRemap,
            .free = free,
        } };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const room: *Room = @ptrCast(@alignCast(ctx));
        if (len > room.left) return null;
        const block = std.testing.allocator.rawAlloc(len, alignment, ret) orelse return null;
        room.left -= len;
        return block;
    }

    fn free(ctx: *anyopaque, block: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const room: *Room = @ptrCast(@alignCast(ctx));
        std.testing.allocator.rawFree(block, alignment, ret);
        room.left += block.len;
    }
};

test "groups: a table grows in the room of its old slots and as much again, and goes on after there was none" {
    const t = std.testing;
    var room: Room = .{};
    const a = room.allocator();
    const layout: Layout = try .init(t.allocator, &.{.{ .name = "k", .meaning = .int64 }}, &.{}, &.{}, false);
    defer layout.deinit(t.allocator);
    var part: Part = .init(a, &layout);
    defer part.deinit();
    var ds: DistinctSet = .{};
    defer ds.deinit(a);
    var keys: [1500]i64 = undefined;
    var hashes: [keys.len]u64 = undefined;
    var lanes: [keys.len]u32 = undefined;
    for (&keys, &hashes, &lanes, 0..) |*key, *hash, *lane, i| {
        key.* = @intCast(i);
        hash.* = std.hash.int(@as(u64, i));
        lane.* = @intCast(i);
    }
    const columns: [1]c.Column = .{.{ .data = .{ .int = &keys } }};
    const input: c.Tile = .{ .columns = &columns, .len = keys.len };
    var groups: [100]u32 = undefined;
    var refused: usize = 0;
    // All keys twice, so the second time each is looked for in a table that grew after it came.
    for (0..2 * keys.len) |n| {
        const i = n % keys.len;
        const first = i - i % groups.len;
        const found = groups[0 .. i - first + 1];
        const some: rows.Lanes = .of(lanes[first .. i + 1]);
        const full = room.left;
        if (part.len() * 2 >= part.slots.len) {
            const more = @max(64, part.slots.len) * @sizeOf(u64);
            room.left = more - 1;
            try t.expectError(error.OutOfMemory, part.findAll(&columns, input, some, hashes[first .. i + 1], found));
            refused += 1;
            // The slots that were given up count as room now.
            room.left += 1;
            try part.grow();
            try t.expectEqual(0, room.left);
            room.left = full - more;
        }
        if (ds.groups.items.len * 2 >= ds.slots.len) {
            const more = @max(64, ds.slots.len) * @sizeOf(u64);
            const before = room.left;
            room.left = more;
            try ds.grow(a);
            try t.expectEqual(0, room.left);
            room.left = before - more;
        }
        try part.findAll(&columns, input, some, hashes[first .. i + 1], found);
        for (found, first..) |group, key| try t.expectEqual(key, group);
        try t.expectEqual(n < keys.len, try ds.insert(a, .int, @intCast(i % 7), keys[i], hashes[i]));
    }
    try t.expectEqual(keys.len, part.len());
    try t.expect(refused > 5);
}
