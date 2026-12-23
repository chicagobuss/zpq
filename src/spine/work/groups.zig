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
const dec_sum = @import("../../core/dec_sum.zig");
const distinct = @import("distinct.zig");
const hll = @import("hll.zig");
const rows = @import("rows.zig");
const Block = @import("block.zig").Block;
const totals_of = @import("totals.zig");
const Allocator = std.mem.Allocator;

pub const Parts = struct {
    /// No two of them have a key in common.
    list: []Part = &.{},
    /// The keys, then the calls.
    schema: c.Schema,
    /// By number in the result.
    order: []Place = &.{},
    /// What the groups keep, and by `Layout.distinct` the values that DISTINCT calls have had, a group being named as in
    /// `Part.nameOf`. Only for `mergeable`.
    totals: []const c.Total = &.{},
    values: []const distinct.Shared = &.{},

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

    /// The same for a step that puts the groups together. `totals` and `values` have to be there.
    pub fn mergeable(parts: *const Parts) c.MergeableGroups {
        const layout = parts.list[0].layout;
        std.debug.assert(parts.totals.len == layout.totals.len and parts.values.len == layout.distinct.len);
        return .{ .view = parts.table(), .state = @ptrCast(parts) };
    }

    /// The groups that `mergeable` has lent.
    pub fn of(groups: c.MergeableGroups) *const Parts {
        return @ptrCast(@alignCast(groups.state));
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
    keys: []Key,
    totals: []const Total,
    answers: []const c.Answer,
    /// Shared distinct sets: one per unique `(arg, filter, lane)` among distinct totals.
    distinct: []const Distinct = &.{},
    /// For each total: its index in `distinct`, or null if not distinct. Empty when `distinct` is empty.
    total_distinct: []const ?u32 = &.{},
    /// Number of HLL totals (`hll_*`), so `Part.size()` reflects their 1,024-byte sketches per group.
    hll_count: usize = 0,
    /// Number of `.joined` answers, and each answer's slot in `Part.joined` (empty when `joined_count == 0`).
    joined_count: usize = 0,
    joined_index: []const ?usize = &.{},
    /// Keep raw `text_list` buffers after `finish` so a coarser ROLLUP `regroup` step can merge them.
    for_regroup: bool = false,
    /// Number of `.dec_sum_bytes` answers, and each answer's slot in `Part.dec_sums`.
    dec_sum_count: usize = 0,
    dec_sum_index: []const ?usize = &.{},
    /// How long a group's records are.
    words: [2]usize,

    /// `follows`: from the others, so two groups that have those in common have this one too.
    const Key = struct { lane: c.Lane, in: Words, follows: bool = false };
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
        var hll_count: usize = 0;
        for (total_list, totals) |*kept, total| {
            kept.* = .{ .keep = total.keep, .in = .{ .record = record, .at = words[record] } };
            words[record] += switch (total.keep) {
                inline else => |keep| wordsOf(totals_of.Of(keep)),
            };
            switch (total.keep) {
                .hll_bool, .hll_w32, .hll_w64, .hll_u64, .hll_ts_ms, .hll_w128, .hll_f32, .hll_f64, .hll_bytes => hll_count += 1,
                else => {},
            }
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

        var joined_count: usize = 0;
        for (answer_list) |ans| if (ans.as == .joined) {
            joined_count += 1;
        };
        const joined_index: []const ?usize = if (joined_count == 0) &.{} else blk: {
            const idx = try a.alloc(?usize, answer_list.len);
            @memset(idx, null);
            var next: usize = 0;
            for (answer_list, idx) |ans, *slot| if (ans.as == .joined) {
                slot.* = next;
                next += 1;
            };
            break :blk idx;
        };
        errdefer if (joined_index.len > 0) a.free(joined_index);

        var dec_sum_count: usize = 0;
        for (answer_list) |ans| if (ans.as == .dec_sum_bytes) {
            dec_sum_count += 1;
        };
        const dec_sum_index: []const ?usize = if (dec_sum_count == 0) &.{} else blk: {
            const idx = try a.alloc(?usize, answer_list.len);
            @memset(idx, null);
            var next: usize = 0;
            for (answer_list, idx) |ans, *slot| if (ans.as == .dec_sum_bytes) {
                slot.* = next;
                next += 1;
            };
            break :blk idx;
        };
        errdefer if (dec_sum_index.len > 0) a.free(dec_sum_index);

        if (!any_distinct) {
            return .{
                .keys = key_list,
                .totals = total_list,
                .answers = answer_list,
                .hll_count = hll_count,
                .joined_count = joined_count,
                .joined_index = joined_index,
                .dec_sum_count = dec_sum_count,
                .dec_sum_index = dec_sum_index,
                .words = words,
            };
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
            .hll_count = hll_count,
            .joined_count = joined_count,
            .joined_index = joined_index,
            .dec_sum_count = dec_sum_count,
            .dec_sum_index = dec_sum_index,
            .words = words,
        };
    }

    /// From now on these keys alone tell the groups apart. Whoever hashes a key has to go by the same ones.
    pub fn onlyBy(layout: *Layout, enough: []const u32) void {
        for (layout.keys) |*key| key.follows = true;
        for (enough) |key| layout.keys[key].follows = false;
    }

    pub fn isDistinct(layout: *const Layout, which: usize) bool {
        return layout.total_distinct.len > 0 and layout.total_distinct[which] != null;
    }

    pub fn deinit(layout: Layout, a: Allocator) void {
        a.free(layout.keys);
        a.free(layout.totals);
        a.free(layout.answers);
        if (layout.joined_index.len > 0) a.free(layout.joined_index);
        if (layout.dec_sum_index.len > 0) a.free(layout.dec_sum_index);
        for (layout.distinct) |spec| a.free(spec.totals);
        a.free(layout.distinct);
        a.free(layout.total_distinct);
    }

    fn wordsOf(comptime T: type) usize {
        comptime std.debug.assert(@alignOf(T) <= @alignOf(u64) and @sizeOf(T) % @sizeOf(u64) == 0);
        return @sizeOf(T) / @sizeOf(u64);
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
    /// Extra heap bytes held by variable-length totals (e.g. `text_list`), so `size()` triggers handover early.
    extra_bytes: usize = 0,
    /// Materialized `string_agg` outputs indexed by `joined_idx * part.len() + group`, built once in `finish`.
    joined: []?[]u8 = &.{},
    /// Portable 24-byte signed LE two's-complement `i192` sums for `.dec_sum_bytes` answers, built in `finish`.
    dec_sums: [][24]u8 = &.{},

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
        for (part.joined) |maybe_s| if (maybe_s) |s| if (s.len > 0) a.free(s);
        if (part.joined.len > 0) a.free(part.joined);
        if (part.dec_sums.len > 0) a.free(part.dec_sums);
        a.free(part.slots);
        for (&part.records) |*list| list.deinit(a);
        part.nulls.deinit(a);
        part.text.deinit(a);
        part.hashes.deinit(a);
        part.positions.deinit(a);
        a.free(part.sorted);
        part.* = .init(a, part.layout);
    }

    pub fn len(part: *const Part) usize {
        return part.hashes.items.len;
    }

    /// About how much memory the rows go to, all over it.
    pub fn size(part: *const Part) usize {
        const words = part.layout.words;
        return part.slots.len * @sizeOf(u64) + part.len() * ((words[0] + words[1]) * @sizeOf(u64) + part.layout.hll_count * hll.registers) + part.extra_bytes;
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
            for (part.layout.keys, keys, 0..) |key, column, i| if (!key.follows) switch (key.lane) {
                inline else => |lane| if (part.nulls.items.len > 0 or column.valid.len > 0)
                    part.compare(lane, true, i, column, some, groups, found)
                else
                    part.compare(lane, false, i, column, some, groups, found),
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
        lanes: rows.Lanes,
        groups: []const u32,
        found: []bool,
    ) void {
        const cells = part.field(part.layout.keys[key].in);
        switch (Block(rows.Of(lane)).of(column, lanes)) {
            inline else => |from| for (groups, found, 0..) |group, *known, i| {
                const null_there = nulls and part.isNull(key, group);
                const same = if (from.at(i)) |x| !null_there and part.holds(lane, cells.in(group), x) else null_there;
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
            if (own.follows) continue;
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
        if (column >= keys.len) return part.answerValue(column - keys.len, group) catch unreachable;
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

    fn answerValue(part: *const Part, answer_idx: usize, group: usize) !?rows.Value {
        const answer = part.layout.answers[answer_idx];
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
            .quantile => |q| switch (keep) {
                .quantile_int => part.total(.quantile_int, answer.of, group).at(q),
                .quantile_wide => part.total(.quantile_wide, answer.of, group).at(q),
                .quantile_double => part.total(.quantile_double, answer.of, group).at(q),
                else => unreachable,
            },
            .joined => {
                const ji = part.layout.joined_index[answer_idx].?;
                const s = part.joined[ji * part.len() + group] orelse return null;
                return .{ .bytes = s };
            },
            .double_sum => switch (keep) {
                .int => totals_of.doubleSumInt(part.total(.int, answer.of, group).*, part.total(.count, answer.count.?, group).n),
                .wide => totals_of.doubleSumWide(part.total(.wide, answer.of, group).*),
                .double => totals_of.doubleSumDouble(part.total(.double, answer.of, group).*, part.total(.count, answer.count.?, group).n),
                else => unreachable,
            },
            .wide_count => switch (keep) {
                .wide => totals_of.wideCount(part.total(.wide, answer.of, group).*),
                else => unreachable,
            },
            .dec_sum_bytes => {
                const empty = switch (keep) {
                    .int => part.total(.count, answer.count.?, group).n == 0,
                    .wide => part.total(.wide, answer.of, group).sum.n == 0,
                    else => unreachable,
                };
                if (empty) return null;
                const di = part.layout.dec_sum_index[answer_idx].?;
                return .{ .bytes = &part.dec_sums[di * part.len() + group] };
            },
            .var_samp => part.total(.variance, answer.of, group).answer(.var_samp),
            .var_pop => part.total(.variance, answer.of, group).answer(.var_pop),
            .stddev_samp => part.total(.variance, answer.of, group).answer(.stddev_samp),
            .stddev_pop => part.total(.variance, answer.of, group).answer(.stddev_pop),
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

    /// Each lane of `arg` (and `arg2` for `arg_min`/`arg_max`) goes to one total of its group. Without an argument every row counts.
    pub fn fold(part: *Part, which: usize, groups: []const u32, lanes: rows.Lanes, arg: ?c.Column, arg2: ?c.Column, base: c.Position) !void {
        const own = part.layout.totals[which];
        const kept = part.field(own.in);
        switch (own.keep) {
            .arg_min => try part.foldArg(false, which, groups, lanes, arg orelse return, arg2 orelse return, base),
            .arg_max => try part.foldArg(true, which, groups, lanes, arg orelse return, arg2 orelse return, base),
            .text_list => try part.foldTextList(which, groups, lanes, arg orelse return, base),
            .variance => try part.foldVariance(which, groups, lanes, arg orelse return),
            inline else => |keep| {
                const Total = totals_of.Of(keep);
                switch (Block(Total.Arg).of(arg orelse .{ .data = .omitted }, lanes)) {
                    inline else => |from| for (groups, 0..) |group, i| if (from.at(i)) |x| {
                        const into: *Total = @ptrCast(kept.in(group));
                        try into.add(part.a, x);
                    },
                }
            },
        }
    }

    /// The same with one group for all lanes, of which there are some and at most a block.
    pub fn foldInto(part: *Part, which: usize, group: usize, lanes: rows.Lanes, arg: ?c.Column, arg2: ?c.Column, base: c.Position) !void {
        switch (part.layout.totals[which].keep) {
            .arg_min => try part.foldArgInto(false, which, group, lanes, arg orelse return, arg2 orelse return, base),
            .arg_max => try part.foldArgInto(true, which, group, lanes, arg orelse return, arg2 orelse return, base),
            .text_list => try part.foldTextListInto(which, group, lanes, arg orelse return, base),
            .variance => try part.foldVarianceInto(which, group, lanes, arg orelse return),
            inline else => |keep| {
                const Arg = totals_of.Of(keep).Arg;
                const kept = part.total(keep, which, group);
                switch (Block(Arg).of(arg orelse .{ .data = .omitted }, lanes)) {
                    .plain => |from| try kept.addAll(part.a, from.each),
                    inline else => |from| {
                        var buffer: [rows.block]Arg = undefined;
                        var n: usize = 0;
                        for (0..lanes.each.len) |i| if (from.at(i)) |x| {
                            buffer[n] = x;
                            n += 1;
                        };
                        try kept.addAll(part.a, buffer[0..n]);
                    },
                }
            },
        }
    }

    /// What finer groups have come to goes to those they belong to. Lane 0 is group `first` of `other`.
    pub fn merge(part: *Part, which: usize, groups: ?[]const u32, lanes: rows.Lanes, other: *const Part, first: usize) !void {
        switch (part.layout.totals[which].keep) {
            .text_list => for (lanes.each, 0..) |lane, i| {
                const into = part.total(.text_list, which, if (groups) |of| of[i] else 0);
                const donor = other.total(.text_list, which, first + lane);
                const before = into.byteSize();
                try into.merge(part.a, donor);
                part.extra_bytes +|= into.byteSize() -| before;
            },
            .variance => for (lanes.each, 0..) |lane, i| {
                const into = part.total(.variance, which, if (groups) |of| of[i] else 0);
                const before = into.extraBytes();
                try into.merge(part.a, other.total(.variance, which, first + lane));
                adjustExtraBytes(&part.extra_bytes, before, into.extraBytes());
            },
            inline else => |keep| for (lanes.each, 0..) |lane, i| {
                const into = part.total(keep, which, if (groups) |of| of[i] else 0);
                try into.merge(part.a, other.total(keep, which, first + lane));
            },
        }
    }

    fn foldArg(
        part: *Part,
        comptime is_max: bool,
        which: usize,
        groups: []const u32,
        lanes: rows.Lanes,
        arg_col: c.Column,
        val_col: c.Column,
        base: c.Position,
    ) !void {
        const Total = totals_of.ArgExtreme(is_max);
        const kept = part.field(part.layout.totals[which].in);
        switch (val_col.lane()) {
            inline else => |val_lane| switch (Block(rows.Of(val_lane)).of(val_col, lanes)) {
                inline else => |from| for (groups, lanes.each, 0..) |group, lane, i| {
                    if (!c.isSet(arg_col.valid, lane)) continue;
                    const v = from.at(i) orelse continue;
                    const pos: c.Position = .{ .segment = base.segment, .row = try std.math.add(u64, base.row, lane) };
                    const into: *Total = @ptrCast(kept.in(group));
                    if (!into.wouldBeat(val_lane, v, pos)) continue;
                    try replaceArgCell(Total, into, part.a, arg_col, val_lane, lane, v, pos);
                },
            },
        }
    }

    fn foldArgInto(
        part: *Part,
        comptime is_max: bool,
        which: usize,
        group: usize,
        lanes: rows.Lanes,
        arg_col: c.Column,
        val_col: c.Column,
        base: c.Position,
    ) !void {
        const Total = totals_of.ArgExtreme(is_max);
        const kept = part.total(if (is_max) .arg_max else .arg_min, which, group);
        switch (val_col.lane()) {
            inline else => |val_lane| {
                const ValT = rows.Of(val_lane);
                var best_lane: ?u32 = null;
                var best_val: ValT = undefined;
                var best_pos: c.Position = undefined;
                switch (Block(ValT).of(val_col, lanes)) {
                    inline else => |from| for (lanes.each, 0..) |lane, i| {
                        if (!c.isSet(arg_col.valid, lane)) continue;
                        const v = from.at(i) orelse continue;
                        const pos: c.Position = .{ .segment = base.segment, .row = try std.math.add(u64, base.row, lane) };
                        if (best_lane == null or Total.beatsVal(ValT, v, pos, best_val, best_pos)) {
                            best_lane = lane;
                            best_val = v;
                            best_pos = pos;
                        }
                    },
                }
                const win_lane = best_lane orelse return;
                if (!kept.wouldBeat(val_lane, best_val, best_pos)) return;
                try replaceArgCell(Total, kept, part.a, arg_col, val_lane, win_lane, best_val, best_pos);
            },
        }
    }

    fn replaceArgCell(
        comptime Total: type,
        into: *Total,
        a: Allocator,
        arg_col: c.Column,
        comptime val_lane: c.Lane,
        lane: u32,
        val: rows.Of(val_lane),
        pos: c.Position,
    ) !void {
        const av = rows.value(arg_col, lane).?;
        switch (av) {
            inline else => |x, arg_lane| try into.replace(a, arg_lane, val_lane, x, val, pos),
        }
    }

    fn foldTextList(
        part: *Part,
        which: usize,
        groups: []const u32,
        lanes: rows.Lanes,
        arg_col: c.Column,
        base: c.Position,
    ) !void {
        const kept = part.field(part.layout.totals[which].in);
        switch (Block(c.Text).of(arg_col, lanes)) {
            inline else => |from| for (groups, lanes.each, 0..) |group, lane, i| {
                const x = from.at(i) orelse continue;
                const pos: c.Position = .{ .segment = base.segment, .row = try std.math.add(u64, base.row, lane) };
                const into: *totals_of.TextList = @ptrCast(kept.in(group));
                try into.addPos(part.a, x, pos);
                part.extra_bytes +|= x.len + @sizeOf(totals_of.TextList.Entry);
            },
        }
    }

    fn foldTextListInto(
        part: *Part,
        which: usize,
        group: usize,
        lanes: rows.Lanes,
        arg_col: c.Column,
        base: c.Position,
    ) !void {
        const into = part.total(.text_list, which, group);
        switch (Block(c.Text).of(arg_col, lanes)) {
            inline else => |from| for (lanes.each, 0..) |lane, i| {
                const x = from.at(i) orelse continue;
                const pos: c.Position = .{ .segment = base.segment, .row = try std.math.add(u64, base.row, lane) };
                try into.addPos(part.a, x, pos);
                part.extra_bytes +|= x.len + @sizeOf(totals_of.TextList.Entry);
            },
        }
    }

    fn foldVariance(
        part: *Part,
        which: usize,
        groups: []const u32,
        lanes: rows.Lanes,
        arg_col: c.Column,
    ) !void {
        const kept = part.field(part.layout.totals[which].in);
        switch (Block(f64).of(arg_col, lanes)) {
            inline else => |from| for (groups, 0..) |group, i| if (from.at(i)) |x| {
                const into: *totals_of.Variance = @ptrCast(kept.in(group));
                const before = into.extraBytes();
                try into.add(part.a, x);
                adjustExtraBytes(&part.extra_bytes, before, into.extraBytes());
            },
        }
    }

    fn foldVarianceInto(
        part: *Part,
        which: usize,
        group: usize,
        lanes: rows.Lanes,
        arg_col: c.Column,
    ) !void {
        const into = part.total(.variance, which, group);
        const before = into.extraBytes();
        switch (Block(f64).of(arg_col, lanes)) {
            .plain => |from| try into.addAll(part.a, from.each),
            inline else => |from| {
                var buffer: [rows.block]f64 = undefined;
                var n: usize = 0;
                for (0..lanes.each.len) |i| if (from.at(i)) |x| {
                    buffer[n] = x;
                    n += 1;
                };
                try into.addAll(part.a, buffer[0..n]);
            },
        }
        adjustExtraBytes(&part.extra_bytes, before, into.extraBytes());
    }

    fn adjustExtraBytes(extra: *usize, before: usize, after: usize) void {
        if (after >= before) {
            extra.* +|= after - before;
        } else {
            extra.* -|= before - after;
        }
    }

    /// Values that their groups haven't had yet go to the totals of one DISTINCT argument.
    pub fn foldDistinct(
        part: *Part,
        comptime lane: c.Lane,
        spec: Layout.Distinct,
        groups: []const u32,
        hashes: []const u64,
        rests: []const distinct.Rest(lane),
    ) !void {
        for (spec.totals) |which| switch (part.layout.totals[which].keep) {
            .arg_min, .arg_max, .hll_bool, .hll_w32, .hll_w64, .hll_u64, .hll_ts_ms, .hll_w128, .hll_f32, .hll_f64, .hll_bytes, .quantile_int, .quantile_wide, .quantile_double, .text_list, .variance => unreachable,
            inline else => |keep| {
                const Arg = totals_of.Of(keep).Arg;
                if (Arg != void and Arg != rows.Of(lane)) unreachable;
                for (groups, hashes, rests, 0..) |group, hash, rest, i| {
                    // They stand far apart, as in `takeAll`.
                    if (i + 8 < groups.len) part.fetch(groups[i + 8]);
                    const x = if (Arg != void) distinct.valueOf(lane, .{ .hash = hash, .rest = rest }, part.hashes.items[group]);
                    try part.total(keep, which, group).add(part.a, x);
                }
            },
        };
    }

    /// Which of the `shares` a hash belongs to. Their number is a power of two.
    pub fn shareOf(hash: u64, shares: usize) usize {
        const bits: u6 = @intCast(std.math.log2_int(usize, shares));
        return @intCast(hash >> 1 >> (63 - bits));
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

    /// Add some of the groups of `other`, and say what they are called here to those who ask.
    pub fn takeAll(part: *Part, other: *const Part, groups: []const u32, names: ?Names) !void {
        for (groups, 0..) |group, i| {
            // They stand far apart, so by the time one is needed it had better be on its way.
            if (i + 8 < groups.len) other.fetch(groups[i + 8]);
            const number = try part.take(other, group);
            if (names) |to| to.by_group[group] = try nameOf(to.share, to.shares, number);
        }
    }

    /// By group of one part, what it is called among those of all shares.
    pub const Names = struct { by_group: []u32, share: usize, shares: usize };

    /// A group of share `n`, in one number that no group of another share has. It is never the largest there is, which
    /// stands for no group.
    pub fn nameOf(n: usize, shares: usize, group: u32) !u32 {
        const bits = std.math.log2_int(usize, shares);
        const name = @as(u64, group) << bits | n;
        return if (name < std.math.maxInt(u32)) @intCast(name) else error.TooManyGroups;
    }

    fn fetch(part: *const Part, group: usize) void {
        @prefetch(&part.hashes.items[group], .{});
        @prefetch(&part.positions.items[group], .{});
        for (&part.records, part.layout.words) |*list, words| {
            if (words > 0) @prefetch(&list.items[group * words], .{});
        }
    }

    /// Add one of them, and say which it is here.
    pub fn take(part: *Part, other: *const Part, group: usize) !u32 {
        const at = other.positions.items[group];
        const to = try part.find(.{ .group = .{ .of = other, .n = group } }, other.hashes.items[group], at);
        part.beginsBy(to, at);
        // Those of DISTINCT calls are all empty until every pair is there once.
        for (part.layout.totals, 0..) |own, which| switch (own.keep) {
            .text_list => {
                const donor = other.total(.text_list, which, group);
                try part.total(.text_list, which, to).merge(part.a, donor);
                part.extra_bytes +|= donor.byteSize();
            },
            .variance => {
                const dst = part.total(.variance, which, to);
                const before = dst.extraBytes();
                try dst.merge(part.a, other.total(.variance, which, group));
                adjustExtraBytes(&part.extra_bytes, before, dst.extraBytes());
            },
            inline else => |keep| try part.total(keep, which, to).merge(part.a, other.total(keep, which, group)),
        };
        return to;
    }

    pub inline fn shareIn(name: u32, shares: usize) usize {
        return name & (shares - 1);
    }

    pub inline fn groupIn(name: u32, shares: usize) u32 {
        return name >> @intCast(std.math.log2_int(usize, shares));
    }

    /// `group` has a row at `at`, which may come before its first one so far.
    pub fn beginsBy(part: *Part, group: usize, at: c.Position) void {
        const first = &part.positions.items[group];
        if (at.before(first.*)) first.* = at;
    }

    /// No more rows or groups come. Fails if an answer can't be handed out (e.g. decimal SUM/AVG overflow).
    pub fn finish(part: *Part) !void {
        part.sorted = try part.a.alloc(u32, part.len());
        for (part.sorted, 0..) |*group, i| group.* = @intCast(i);
        std.mem.sortUnstable(u32, part.sorted, part.positions.items, earlier);
        for (part.layout.totals, 0..) |own, which| switch (own.keep) {
            inline else => |keep| if (@hasDecl(totals_of.Of(keep), "finish")) {
                for (0..part.len()) |group| try part.total(keep, which, group).finish(part.a);
            },
        };
        if (part.layout.joined_count > 0 and part.len() > 0) {
            const total_slots = try std.math.mul(usize, part.layout.joined_count, part.len());
            const joined = try part.a.alloc(?[]u8, total_slots);
            @memset(joined, null);
            part.joined = joined;
            for (part.layout.answers, 0..) |answer, ai| if (answer.as == .joined) {
                const ji = part.layout.joined_index[ai].?;
                const base = ji * part.len();
                for (0..part.len()) |group| {
                    part.joined[base + group] = try part.total(.text_list, answer.of, group).join(part.a, answer.as.joined);
                }
            };
            // Free raw collected buffers once every `.joined` output is materialized, unless a coarser step will merge them.
            if (!part.layout.for_regroup) {
                for (part.layout.totals, 0..) |own, which| if (own.keep == .text_list) {
                    for (0..part.len()) |group| part.total(.text_list, which, group).deinit(part.a);
                };
                part.extra_bytes = 0;
            }
        }
        if (part.layout.dec_sum_count > 0 and part.len() > 0) {
            const total_slots = try std.math.mul(usize, part.layout.dec_sum_count, part.len());
            part.dec_sums = try part.a.alloc([24]u8, total_slots);
            for (part.layout.answers, 0..) |answer, ai| if (answer.as == .dec_sum_bytes) {
                const di = part.layout.dec_sum_index[ai].?;
                const base = di * part.len();
                const keep = part.layout.totals[answer.of].keep;
                for (0..part.len()) |group| {
                    const wide: ?i192 = switch (keep) {
                        .int => if (part.total(.count, answer.count.?, group).n == 0)
                            null
                        else
                            @as(i192, part.total(.int, answer.of, group).twice >> 1),
                        .wide => part.total(.wide, answer.of, group).sum.wide(),
                        else => unreachable,
                    };
                    if (wide) |v| dec_sum.writeI192Le(&part.dec_sums[base + group], v);
                }
            };
        }
        for (part.layout.answers, 0..) |answer, ai| {
            const can_fail = answer.as == .dec_mean or
                (answer.as == .itself and part.layout.totals[answer.of].keep == .wide);
            if (can_fail) {
                for (0..part.len()) |group| _ = try part.answerValue(ai, group);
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

test "groups: no group of any share is called what stands for none" {
    const t = std.testing;
    const none = std.math.maxInt(u32);
    for ([_]usize{ 1, 2, 128 }) |shares| {
        const last: u32 = @intCast(none / shares);
        try t.expectError(error.TooManyGroups, Part.nameOf(shares - 1, shares, last));
        try t.expectEqual(none - shares, try Part.nameOf(shares - 1, shares, last - 1));
        // The one before it in number is a group of another share.
        if (shares > 1) try t.expectEqual(none - 1, try Part.nameOf(shares - 2, shares, last));
        try t.expectError(error.TooManyGroups, Part.nameOf(0, shares, if (shares > 1) last + 1 else none));
    }
}

test "groups: a table grows in the room of its old slots and as much again, and goes on after there was none" {
    const t = std.testing;
    var room: Room = .{};
    const a = room.allocator();
    const layout: Layout = try .init(t.allocator, &.{.{ .name = "k", .meaning = .int64 }}, &.{}, &.{}, false);
    defer layout.deinit(t.allocator);
    var part: Part = .init(a, &layout);
    defer part.deinit();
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
        try part.findAll(&columns, input, some, hashes[first .. i + 1], found);
        for (found, first..) |group, key| try t.expectEqual(key, group);
    }
    try t.expectEqual(keys.len, part.len());
    try t.expect(refused > 5);
}
