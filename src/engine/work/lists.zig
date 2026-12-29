//! Rows that wait until all rows with the same hash bits, their share, are grouped at once.
//!
//! With many groups the next row's group is hardly ever in a cache. But to write a row to the end of its share's list
//! costs next to nothing, and later the rows of one share after another find their groups in a table that is small
//! enough. So every worker sorts its rows into lists of its own, and no two of them touch the same one.
//!
//! A row is a few words side by side (`Form`). It begins as the record of its group does, with the hash and the keys,
//! so a group that is new is made with one copy. A list is chunks of one size, the last one first. Where they lie says
//! where they end: at a multiple of that size. So to add a row takes no more than to know where the last one ended.

const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const Block = @import("block.zig").Block;
const Texts = @import("kept.zig").Texts;
const text_word = @import("text_word.zig");
const Layout = @import("group_table.zig").Layout;
const Part = @import("group_table.zig").Part;
const huge_pages = @import("../../core/huge_pages.zig");
const Allocator = std.mem.Allocator;

/// What a row has, in this order. All that isn't there is zero, and a row says what that is only once a worker has met
/// some: most files could have NULLs everywhere, and have none. So it is with a place that is too far for one word.
pub const Form = struct {
    /// So many words say whose row it is, as in the group's record: the hash and the keys.
    prefix: usize,
    /// What the calls take, each argument once for the same filter.
    values: []const Value,
    /// By total, the value it takes. Null for one that counts every row.
    of_total: []const ?u32,
    /// Where the row stands in the input, if anybody asks for that.
    position: ?usize,
    /// How many words that is, by how much a row says beyond it.
    words: std.EnumArray(More, usize),
    keys: usize,

    /// A row is nothing but the hash of its key.
    pub const hashes: Form = .{
        .prefix = 1,
        .values = &.{},
        .of_total = &.{},
        .position = null,
        .words = .initFill(1),
        .keys = 0,
    };

    pub const More = enum(u32) {
        nothing,
        /// Which keys and values are absent.
        absent,
        /// That, and what the word for its position has no room for.
        far,
    };

    pub const Value = struct {
        /// The total whose argument and filter it is.
        total: usize,
        /// Null if it only matters whether there is one.
        lane: ?c.Lane,
        at: usize,
    };

    pub fn init(a: Allocator, layout: *const Layout, totals: []const c.Total) !Form {
        const of_total = try a.alloc(?u32, totals.len);
        errdefer a.free(of_total);
        var values: std.ArrayList(Value) = .empty;
        errdefer values.deinit(a);
        for (totals, of_total, 0..) |total, *of, n| {
            of.* = null;
            if (total.arg == null and total.filter == null) continue;
            const lane: ?c.Lane = if (total.distinct) |lane| lane else switch (total.keep) {
                .count => null,
                .int, .min_int, .max_int => .int,
                .wide, .min_wide, .max_wide => .wide,
                .double, .min_double, .max_double => .double,
                .min_bool, .max_bool => .boolean,
                .min_bytes, .max_bytes => .bytes,
                else => unreachable, // `totals.isPlain`, or no row waits
            };
            const same = for (values.items, 0..) |*value, i| {
                const other = totals[value.total];
                if (other.arg == total.arg and other.filter == total.filter) break i;
            } else null;
            const i = same orelse values.items.len;
            if (same == null) try values.append(a, .{ .total = n, .lane = lane, .at = 0 });
            if (values.items[i].lane == null) values.items[i].lane = lane;
            of.* = @intCast(i);
        }
        var at = layout.prefix;
        for (values.items) |*value| {
            value.at = at;
            at += if (value.lane) |lane| Layout.wordsOf(lane) else 0;
        }
        const position: ?usize = if (layout.positions) at else null;
        at += @intFromBool(layout.positions);
        const absent = layout.null_words + (values.items.len + 63) / 64;
        return .{
            .prefix = layout.prefix,
            .values = try values.toOwnedSlice(a),
            .of_total = of_total,
            .position = position,
            .words = .init(.{ .nothing = at, .absent = at + absent, .far = at + absent + 1 }),
            .keys = layout.keys.len,
        };
    }

    pub fn deinit(form: Form, a: Allocator) void {
        a.free(form.values);
        a.free(form.of_total);
    }

    /// Where a row says that key or value `n` is absent.
    fn bitOf(form: *const Form, of: enum { key, value }, n: usize) struct { usize, u64 } {
        const first = form.words.get(.nothing) + if (of == .value) (form.keys + 63) / 64 else 0;
        return .{ first + n / 64, @as(u64, 1) << @truncate(n) };
    }
};

/// Where a row stands, in one word, and in another one what that has no room for. No file is so large that this isn't
/// zero, but an answer must not depend on that.
const Place = struct {
    near: u64,
    far: u64 = 0,

    const low = (1 << 40) - 1;

    fn of(at: c.Position) Place {
        return .{
            .near = at.segment << 40 | (at.row & low),
            .far = at.segment >> 24 << 24 | at.row >> 40,
        };
    }

    fn position(place: Place) c.Position {
        return .{
            .segment = place.far >> 24 << 24 | place.near >> 40,
            .row = place.far << 40 | (place.near & low),
        };
    }
};

/// One worker's rows, by share.
pub const Lists = struct {
    a: Allocator,
    form: *const Form,
    /// By share: where its next row goes. Zero if it has none yet, and a multiple of a chunk's size if that is full.
    ends: []usize,
    /// The same for the copies of its rows' texts. So who takes one row after the other finds their texts side by side
    /// too, and not each somewhere else.
    text_ends: []usize,
    /// How far down the bits of a hash are that say its share.
    shift: u6,
    /// How many bytes a chunk has.
    chunk: usize,
    /// What rows say from here on, beyond what all do.
    more: Form.More = .nothing,
    slabs: std.ArrayList([]align(largest) u8) = .empty,
    /// Those that take whole large pages.
    large: std.ArrayList([]align(huge_pages.huge_page_size) u8) = .empty,
    /// The most bytes to ask for at once, and how many come in all, as far as anybody knows.
    slab: usize,
    coming: u64,
    /// How many bytes this worker may keep before it has to consider giving rows away.
    waiting: usize = 0,
    /// Whether to ask the system for large pages. Null until there is enough for one.
    wants_large: ?bool = null,
    /// What the last slab still has room for.
    left: []u8 = &.{},
    /// Chunks that had rows once, each with the address of the next.
    spare: usize = 0,
    /// Texts that are too long for a chunk, and those of dictionaries, which many rows have in common.
    texts: Texts = .{},
    /// By text column, what it has in this list's own texts so far.
    seen: []Seen,
    /// How many chunks have rows, and how many rows.
    chunks: usize = 0,
    rows: usize = 0,
    /// How long all texts of these rows are, one that several have in common once for each.
    said: usize = 0,

    /// No chunk is larger. The system hands out memory in pieces of this size.
    pub const largest = 4 << 10;
    pub const smallest = 512;
    /// The least that a full slab has. With smaller ones there would be very many.
    const least_slab = 1 << 20;
    /// Larger ones are no better for the system.
    const most_slab = 32 * huge_pages.huge_page_size;

    const Header = extern struct {
        /// The address of the one with the rows before, or zero.
        before: usize align(@alignOf(u64)),
        /// Zero as long as rows can still come.
        rows: u32,
        more: Form.More,

        // The rows come right after it, and they are words of 64 bits.
        comptime {
            std.debug.assert(@sizeOf(Header) % @alignOf(u64) == 0);
        }
    };

    /// The texts of a dictionary are kept once, not once for each row.
    const Seen = struct {
        dictionary: ?struct { segment: u64, id: u64 } = null,
        /// By code: where it is, or zero.
        at: std.ArrayList(u64) = .empty,
    };

    pub const Plan = struct {
        shares: usize,
        chunk: usize,
        slab: usize = least_slab,
        /// How many bytes all workers' rows take, if that is known before they come.
        coming: u64 = 0,
    };

    /// Most lists a worker writes to at once in phase 0. Narrow rows (numbers and short texts) can split up to
    /// four times finer (capped at 2048) when per-worker memory allows `2 * largest` per open list; wide rows,
    /// small memory limits, or very many workers stay at `cache / 1024`.
    pub fn maxShares(cache: usize, memory: usize, workers: usize, narrow: bool) usize {
        const base = std.math.floorPowerOfTwo(usize, @max(256, cache / 1024));
        if (!narrow) return base;
        const by_cache = std.math.floorPowerOfTwo(usize, @max(256, @min(2048, cache / 256)));
        const by_memory = memory / 16 / @max(1, workers) / (2 * largest);
        const allowed = std.math.floorPowerOfTwo(usize, @max(1, by_memory));
        return @max(base, @min(by_cache, allowed));
    }

    /// Into how many shares to sort rows, if one worker's lists may take `bytes`: as many as have a few chunks each.
    /// Null if that is too little for it to be worth anything, or if a chunk would have too few rows.
    pub fn planned(form: *const Form, bytes: usize, least: usize, most: usize) ?Plan {
        const chunks = chunks_a_share;
        const small = smallestFor(form) orelse return null;
        if (bytes / small / chunks < least) return null;
        const shares = std.math.clamp(std.math.floorPowerOfTwo(usize, bytes / (chunks * largest / 2)), least, most);
        const chunk = std.math.clamp(std.math.floorPowerOfTwo(usize, bytes / (chunks * shares)), small, largest);
        return .{ .shares = shares, .chunk = chunk, .slab = slabFor(bytes) };
    }

    const chunks_a_share = 4;

    /// With fewer bytes than this there is no plan with so many shares.
    pub fn leastFor(form: *const Form, shares: usize) ?usize {
        return shares * chunks_a_share * (smallestFor(form) orelse return null);
    }

    fn smallestFor(form: *const Form) ?usize {
        const rows_a_chunk = 8;
        const row = form.words.get(.far) * @sizeOf(u64);
        const small = @max(smallest, std.math.ceilPowerOfTwo(usize, rows_a_chunk * row) catch return null);
        return if (small > largest) null else small;
    }

    /// The largest slab, if the rows may take `bytes`. No more than a quarter may be empty.
    fn slabFor(bytes: usize) usize {
        return std.math.clamp(std.math.floorPowerOfTwo(usize, bytes / 4), least_slab, most_slab);
    }

    /// The rows may take so much now. Then there are fewer slabs: to get one, or to give it back, a thread has to wait
    /// until no other one is getting memory.
    pub fn mayTake(l: *Lists, bytes: usize) void {
        l.slab = @max(l.slab, slabFor(bytes));
    }

    pub fn init(a: Allocator, form: *const Form, plan: Plan, columns: usize) !Lists {
        std.debug.assert(plan.shares > 1 and form.words.get(.far) * @sizeOf(u64) + @sizeOf(Header) <= plan.chunk);
        const ends = try a.alloc(usize, plan.shares);
        errdefer a.free(ends);
        @memset(ends, 0);
        const text_ends = try a.alloc(usize, plan.shares);
        errdefer a.free(text_ends);
        @memset(text_ends, 0);
        const seen = try a.alloc(Seen, columns);
        @memset(seen, .{});
        return .{
            .a = a,
            .form = form,
            .ends = ends,
            .text_ends = text_ends,
            .shift = @intCast(@as(u7, 64) - std.math.log2_int(usize, plan.shares)),
            .chunk = plan.chunk,
            .slab = plan.slab,
            .coming = plan.coming,
            .seen = seen,
        };
    }

    fn freeSlabs(l: *Lists) void {
        for (l.slabs.items) |some| l.a.free(some);
        for (l.large.items) |some| l.a.free(some);
    }

    pub fn deinit(l: *Lists) void {
        l.freeSlabs();
        l.slabs.deinit(l.a);
        l.large.deinit(l.a);
        l.texts.deinit(l.a);
        for (l.seen) |*seen| seen.at.deinit(l.a);
        l.a.free(l.seen);
        l.a.free(l.ends);
        l.a.free(l.text_ends);
        l.* = undefined;
    }

    /// How many bytes the rows take, with what their chunks have room for.
    pub fn size(l: *const Lists) usize {
        return l.chunks * l.chunk + l.texts.bytes;
    }

    /// How many the rows themselves take. With few of them nearly all of the chunks is empty, as each list has one.
    pub fn filled(l: *const Lists) usize {
        return l.rows *| (l.form.words.get(l.more) * @sizeOf(u64)) +| l.said;
    }

    /// How many bytes they would take at most as groups, if each were one. That can be more than there are addresses: any
    /// number of rows can have one text in common.
    pub fn asGroups(l: *const Lists, layout: *const Layout) usize {
        return l.rows *| layout.mostBytes() +| l.said;
    }

    /// Of how many rows how many have a key that none of the others has first. Of all rows with the same hash bits, or of
    /// the last ones of these if there are very many.
    pub const Sample = struct {
        rows: usize = 1,
        different: usize = 1,

        /// So much of `most`, which is for rows that all have another key.
        pub fn of(some: Sample, most: usize) usize {
            return @intCast(@min(std.math.maxInt(usize), std.math.mulWide(usize, most, some.different) / some.rows));
        }
    };

    /// How often a key comes again, by some of the lists. More rows can come to them after that.
    pub fn sample(l: *const Lists) Sample {
        var room: [4096]u64 = undefined;
        var n: usize = 0;
        for (l.ends) |end| {
            if (end == 0) continue;
            const before = n;
            var at = (end - 1) & ~(l.chunk - 1);
            while (at != 0) : (at = header(at).before) {
                const own = header(at);
                const words = l.form.words.get(own.more);
                const len = l.rowsIn(at, end);
                const first: [*]const u64 = @ptrFromInt(at + @sizeOf(Header));
                if (n + len > room.len) break;
                for (room[n..][0..len], 0..) |*hash, i| hash.* = first[i * words];
                n += len;
            }
            if (at == 0) continue;
            // Of part of a list it would be too many, so that is only for the first one.
            if (before > 0) n = before;
            break;
        }
        if (n == 0) return .{};
        std.mem.sortUnstable(u64, room[0..n], {}, std.sort.asc(u64));
        var different: usize = 1;
        for (room[0 .. n - 1], room[1..n]) |one, next| different += @intFromBool(one != next);
        return .{ .rows = n, .different = different };
    }

    /// And how many beside that, if each row brought every DISTINCT call a value that its set keeps.
    pub fn valuesInSets(l: *const Lists, layout: *const Layout) usize {
        const a_value = 3 * @sizeOf(u64); // a hash, a group, what the hash doesn't say, and some empty places
        return l.rows *| (layout.distinct.len * a_value);
    }

    /// How many rows wait in each list, beside those that were `before` there.
    pub fn countInto(l: *const Lists, before: []const usize, all: []std.atomic.Value(usize)) void {
        for (l.ends, before, all) |end, n, *to| {
            var len = n;
            var at = if (end == 0) 0 else (end - 1) & ~(l.chunk - 1);
            while (at != 0) : (at = header(at).before) len += l.rowsIn(at, end);
            to.store(len, .monotonic);
        }
    }

    /// Only the last chunk of a list, which rows still come to, doesn't say how many it has. They go to its `end`.
    fn rowsIn(l: *const Lists, at: usize, end: usize) usize {
        const own = header(at);
        if (own.rows > 0) return own.rows;
        return (end - at - @sizeOf(Header)) / @sizeOf(u64) / l.form.words.get(own.more);
    }

    /// The rows have gone into groups that have their own texts. The memory is kept for the next ones, unless these were to
    /// be all there are: then it is far more than the next ones may take, and the groups need it.
    pub fn clear(l: *Lists) void {
        if (l.chunks * l.chunk > 4 * l.waiting) {
            l.freeSlabs();
            l.slabs.clearRetainingCapacity();
            l.large.clearRetainingCapacity();
            l.left = &.{};
            l.spare = 0;
        } else for (0..l.ends.len) |share| for ([_]usize{ l.close(share), l.chunkOf(l.text_ends[share]) }) |last| {
            var at = last;
            while (at != 0) {
                const before = header(at).before;
                header(at).before = l.spare;
                l.spare = at;
                at = before;
            }
        };
        @memset(l.ends, 0);
        @memset(l.text_ends, 0);
        l.chunks = 0;
        l.rows = 0;
        l.said = 0;
        l.texts.deinit(l.a);
        for (l.seen) |*seen| {
            seen.dictionary = null;
            seen.at.clearRetainingCapacity();
        }
    }

    /// Add rows of `input`, each to the list that its hash belongs to, and return how many of them. That is all, unless
    /// their texts take more than `most_texts` bytes: many rows can have one long text, of which there'd be a copy for
    /// each. `args` and `filters` are by total. A total that has an argument comes without it if its filter leaves no
    /// row of the tile.
    pub fn add(
        l: *Lists,
        most_texts: usize,
        input: c.Tile,
        all: rows.Lanes,
        all_hashes: []const u64,
        layout: *const Layout,
        keys: []const c.Column,
        args: []const ?c.Column,
        filters: []const []const u64,
    ) !usize {
        const form = l.form;
        const count = try l.fitting(most_texts, input, all, layout, keys, args, filters);
        const lanes: rows.Lanes = if (count == all.each.len) all else .of(all.each[0..count]);
        const hashes = all_hashes[0..count];
        if (l.more == .nothing and l.anyAbsent(lanes, keys, args, filters)) l.say(.absent);
        if (form.position != null and l.more != .far and try anyFar(input, lanes)) l.say(.far);
        const words = form.words.get(l.more);
        var room: [rows.block][*]u64 = undefined;
        const places = room[0..hashes.len];
        try l.placeAll(hashes, words, places);
        l.rows += hashes.len;

        if (!layout.hashed) for (keys, layout.keys, 0..) |key, own, n|
            try l.writeAny(own.lane, true, key, &.{}, lanes, places, own.in.at, input, n);
        for (form.values, 0..) |value, n| {
            const lane = value.lane orelse continue;
            const mask = if (filters.len > 0) filters[value.total] else &.{};
            // Nobody has worked out the values of a tile if the filter leaves none of its rows.
            const arg = args[value.total] orelse {
                for (places) |place| @memset(place[value.at..][0..Layout.wordsOf(lane)], 0);
                continue;
            };
            try l.writeAny(lane, false, arg, mask, lanes, places, value.at, input, keys.len + n);
        }
        if (form.position) |at| for (places, lanes.each) |place, lane| {
            const own: Place = .of(try input.position(lane));
            place[at] = own.near;
            if (l.more == .far) place[words - 1] = own.far;
        };
        if (l.more == .nothing) return count;
        for (places) |place| @memset(place[form.words.get(.nothing)..form.words.get(.absent)], 0);
        for (keys, 0..) |key, n| if (key.valid.len > 0) {
            const at, const bit = form.bitOf(.key, n);
            for (places, lanes.each) |place, lane| place[at] |= if (c.isSet(key.valid, lane)) 0 else bit;
        };
        for (form.values, 0..) |value, n| {
            const at, const bit = form.bitOf(.value, n);
            const valid = if (args[value.total]) |arg| arg.valid else &.{};
            const mask = if (filters.len > 0) filters[value.total] else &.{};
            if (valid.len == 0 and mask.len == 0) continue;
            for (places, lanes.each) |place, lane| {
                place[at] |= if (c.isSet(valid, lane) and c.isSet(mask, lane)) 0 else bit;
            }
        }
        return count;
    }

    /// Add rows of which nothing is asked but their hash.
    pub fn addHashes(l: *Lists, hashes: []const u64) !void {
        var room: [rows.block][*]u64 = undefined;
        try l.placeAll(hashes, l.form.words.get(.nothing), room[0..hashes.len]);
        l.rows += hashes.len;
    }

    /// How many rows to add at once, at least one.
    fn fitting(
        l: *Lists,
        most_texts: usize,
        input: c.Tile,
        lanes: rows.Lanes,
        layout: *const Layout,
        keys: []const c.Column,
        args: []const ?c.Column,
        filters: []const []const u64,
    ) !usize {
        var count = lanes.each.len;
        while (true) : (count /= 2) {
            const each = lanes.each[0..count];
            var bytes: usize = 0;
            if (!layout.hashed) for (keys, layout.keys, l.seen[0..keys.len]) |key, own, *seen| if (own.lane == .bytes) {
                bytes +|= try l.roomFor(key, &.{}, each, input, seen);
            };
            for (l.form.values, l.seen[keys.len..]) |value, *seen| if (value.lane == .bytes) {
                const arg = args[value.total] orelse continue;
                bytes +|= try l.roomFor(arg, if (filters.len > 0) filters[value.total] else &.{}, each, input, seen);
            };
            if (bytes <= most_texts or count == 1) return count;
        }
    }

    /// How many bytes the texts of a column take, if each row gets a copy. It may be more than there are addresses, but
    /// for one row.
    fn roomFor(l: *Lists, column: c.Column, mask: []const u64, lanes: []const u32, input: c.Tile, seen: *Seen) !usize {
        if (try l.dictionaryOf(column, input, seen)) return 0;
        var bytes: usize = 0;
        switch (Block(c.Text).of(column, .of(lanes))) {
            inline else => |from| for (lanes, 0..) |lane, i| if (c.isSet(mask, lane)) if (from.at(i)) |text| {
                bytes +|= text_word.room(text.len);
            },
        }
        return bytes;
    }

    fn anyAbsent(
        l: *const Lists,
        lanes: rows.Lanes,
        keys: []const c.Column,
        args: []const ?c.Column,
        filters: []const []const u64,
    ) bool {
        for (keys) |key| if (lacks(key.valid, lanes)) return true;
        for (l.form.values) |value| {
            if (args[value.total]) |arg| if (lacks(arg.valid, lanes)) return true;
            if (filters.len > 0 and lacks(filters[value.total], lanes)) return true;
        }
        return false;
    }

    fn anyFar(input: c.Tile, lanes: rows.Lanes) !bool {
        // The last lane has the last row, unless each says for itself where that stands.
        const asked = if (input.positions.len > 0) lanes.each else lanes.each[lanes.each.len -| 1..];
        var far: u64 = 0;
        for (asked) |lane| far |= Place.of(try input.position(lane)).far;
        return far != 0;
    }

    fn lacks(bits: []const u64, lanes: rows.Lanes) bool {
        if (bits.len == 0) return false;
        for (lanes.each) |lane| if (!c.isSet(bits, lane)) return true;
        return false;
    }

    /// Where each row goes. Its hash is there already.
    fn placeAll(l: *Lists, hashes: []const u64, words: usize, to: [][*]u64) !void {
        const step = words * @sizeOf(u64);
        const inside = l.chunk - 1;
        // A row fits from right after the header up to here. An end that is full, or none, is before the header.
        const span = l.chunk - step - @sizeOf(Header);
        for (hashes, to) |hash, *place| {
            const share: usize = @intCast(hash >> l.shift);
            var at = l.ends[share];
            if ((at & inside) -% @sizeOf(Header) > span) at = try l.open(share);
            const row: [*]u64 = @ptrFromInt(at);
            row[0] = hash;
            place.* = row;
            l.ends[share] = at + step;
        }
    }

    /// Copy rows of another one that has the same form, each to the list that its hash in `by` belongs to. Their texts stay
    /// where they are.
    pub fn copy(l: *Lists, some: Some, by: []const u64) !void {
        const more: Form.More = if (some.far) .far else if (some.absent) .absent else .nothing;
        if (l.more != more) l.say(more);
        const step = some.words * @sizeOf(u64);
        const inside = l.chunk - 1;
        const span = l.chunk - step - @sizeOf(Header);
        for (by, 0..) |hash, i| {
            const share: usize = @intCast(hash >> l.shift);
            var at = l.ends[share];
            if ((at & inside) -% @sizeOf(Header) > span) at = try l.open(share);
            const row: [*]u64 = @ptrFromInt(at);
            @memcpy(row[0..some.words], some.row(i));
            l.ends[share] = at + step;
        }
        l.rows += by.len;
    }

    /// Forget the rows of one list, but not their texts.
    pub fn forget(l: *Lists, share: usize) void {
        l.ends[share] = 0;
    }

    /// A new chunk for this share, and where its first row goes.
    fn open(l: *Lists, share: usize) !usize {
        const new = try l.take();
        header(new).* = .{ .before = l.close(share), .rows = 0, .more = l.more };
        l.chunks += 1;
        return new + @sizeOf(Header);
    }

    /// The chunk that something ends in, or zero.
    fn chunkOf(l: *const Lists, end: usize) usize {
        return if (end == 0) 0 else (end - 1) & ~(l.chunk - 1);
    }

    /// Copy a text to where this share has its own.
    fn putText(l: *Lists, share: usize, text: c.Text) !u64 {
        if (text.len == 0) return 0;
        // No more than an eighth of a chunk is lost if one has no room.
        if (text.len > l.chunk / 8) {
            try l.makeTextRoom(text_word.room(text.len));
            return text_word.put(&l.texts, text);
        }
        const span = l.chunk - @sizeOf(Header) - text.len;
        var at = l.text_ends[share];
        if ((at & l.chunk - 1) -% @sizeOf(Header) > span) {
            const new = try l.take();
            header(new).* = .{ .before = l.chunkOf(at), .rows = 0, .more = .nothing };
            l.chunks += 1;
            at = new + @sizeOf(Header);
        }
        const to = @as([*]u8, @ptrFromInt(at))[0..text.len];
        @memcpy(to, text);
        l.text_ends[share] = at + text.len;
        return text_word.wordOf(text.len, to.ptr);
    }

    /// No row comes after those that this share has in its last chunk. Returns that chunk's address, or zero.
    fn close(l: *Lists, share: usize) usize {
        const end = l.ends[share];
        const at = l.chunkOf(end);
        if (at == 0) return 0;
        const own = header(at);
        if (own.rows == 0)
            own.rows = @intCast((end - at - @sizeOf(Header)) / @sizeOf(u64) / l.form.words.get(own.more));
        return at;
    }

    /// From the next row on they say this too. Those that are there had no need to.
    fn say(l: *Lists, more: Form.More) void {
        for (l.ends, 0..) |*end, share| {
            const at = l.close(share);
            if (at != 0) end.* = at + l.chunk;
        }
        l.more = more;
    }

    fn take(l: *Lists) !usize {
        if (l.spare != 0) {
            const at = l.spare;
            l.spare = header(at).before;
            return at;
        }
        if (l.left.len == 0) l.left = try l.newSlab();
        const at = @intFromPtr(l.left.ptr);
        l.left = l.left[l.chunk..];
        return at;
    }

    /// As much as there is already, so that few rows take little.
    fn newSlab(l: *Lists) ![]u8 {
        const bytes = std.math.clamp(l.chunks * l.chunk, 16 * largest, l.slab);
        const page = huge_pages.huge_page_size;
        // Otherwise the system works for every 4 KiB of the rows, which takes longer than to write them. And since the
        // next row goes to any of the lists, the processor would look up where a page is more often than it knows.
        if (bytes >= page and l.wantsLarge()) {
            try l.large.ensureUnusedCapacity(l.a, 1);
            const new = try l.a.alignedAlloc(u8, .fromByteUnits(page), std.mem.alignBackward(usize, bytes, page));
            huge_pages.adviseBlock(new);
            l.large.appendAssumeCapacity(new);
            return new;
        }
        try l.slabs.ensureUnusedCapacity(l.a, 1);
        const new = try l.a.alignedAlloc(u8, .fromByteUnits(largest), std.mem.alignForward(usize, bytes, largest));
        l.slabs.appendAssumeCapacity(new);
        return new;
    }

    fn wantsLarge(l: *Lists) bool {
        if (l.wants_large == null) l.wants_large = huge_pages.worthAdvising(l.coming);
        return l.wants_large.?;
    }

    fn header(at: usize) *Header {
        return @ptrFromInt(at);
    }

    /// A chunk can be anywhere, so it had better be on its way while the rows before it are taken.
    fn fetch(l: *const Lists, chunk: usize) void {
        if (chunk == 0) return;
        var line = chunk;
        while (line < chunk + l.chunk) : (line += std.atomic.cache_line) @prefetch(@as([*]const u8, @ptrFromInt(line)), .{});
    }

    /// The rows of one share, some at a time.
    pub fn of(l: *Lists, share: usize) Walk {
        return .{ .lists = l, .at = l.close(share) };
    }

    pub const Walk = struct {
        lists: *const Lists,
        at: usize,

        pub fn next(walk: *Walk) ?Some {
            if (walk.at == 0) return null;
            const own = header(walk.at);
            defer walk.at = own.before;
            walk.lists.fetch(own.before);
            return .{
                .first = @ptrFromInt(walk.at + @sizeOf(Header)),
                .len = own.rows,
                .words = walk.lists.form.words.get(own.more),
                .said = walk.lists.form.words.get(.nothing),
                .absent = own.more != .nothing,
                .far = own.more == .far,
            };
        }
    };

    fn writeAny(
        l: *Lists,
        lane: c.Lane,
        comptime key: bool,
        column: c.Column,
        mask: []const u64,
        lanes: rows.Lanes,
        to: []const [*]u64,
        at: usize,
        input: c.Tile,
        n: usize,
    ) !void {
        switch (lane) {
            .bytes => try l.writeTexts(column, mask, lanes, to, at, input, &l.seen[n]),
            inline else => |of_lane| switch (Block(rows.Of(of_lane)).of(column, lanes)) {
                inline else => |from| for (to, 0..) |place, i| {
                    const x = from.at(i) orelse std.mem.zeroes(rows.Of(of_lane));
                    if (of_lane == .double and !key) place[at] = @bitCast(x) else Part.writeKey(of_lane, place + at, x);
                },
            },
        }
    }

    fn writeTexts(
        l: *Lists,
        column: c.Column,
        mask: []const u64,
        lanes: rows.Lanes,
        to: []const [*]u64,
        at: usize,
        input: c.Tile,
        seen: *Seen,
    ) !void {
        const by_code = try l.dictionaryOf(column, input, seen);
        switch (Block(c.Text).of(column, lanes)) {
            inline else => |from| {
                for (to, lanes.each, 0..) |place, lane, i| {
                    const text = if (c.isSet(mask, lane)) from.at(i) orelse "" else "";
                    l.said +|= text_word.room(text.len);
                    if (by_code and text.len > 0) {
                        const own = &seen.at.items[column.data.dictionary.codes[lane]];
                        if (own.* == 0) {
                            try l.makeTextRoom(text_word.room(text.len));
                            own.* = text_word.put(&l.texts, text);
                        }
                        place[at] = own.*;
                    } else place[at] = try l.putText(@intCast(place[0] >> l.shift), text);
                }
            },
        }
    }

    /// The blocks of texts get longer with all that is there, and then they are worth large pages too.
    fn makeTextRoom(l: *Lists, bytes: usize) !void {
        const blocks = &l.texts.blocks;
        const before = blocks.items.len;
        try l.texts.makeRoom(l.a, bytes, false);
        if (blocks.items.len == before) return;
        const new = blocks.items[before];
        if (new.len >= 2 * huge_pages.huge_page_size and l.wantsLarge()) huge_pages.adviseBlock(new);
    }

    /// Whether to keep the texts of this column by their codes: only if the dictionary has a name, by which the next tile
    /// can say that it's the same one.
    fn dictionaryOf(l: *Lists, column: c.Column, input: c.Tile, seen: *Seen) !bool {
        if (column.data != .dictionary) return false;
        const dictionary = column.data.dictionary;
        const id = dictionary.id orelse return false;
        if (seen.dictionary) |last| if (last.segment == input.segment and last.id == id) return true;
        seen.dictionary = null;
        seen.at.clearRetainingCapacity();
        try seen.at.appendNTimes(l.a, 0, dictionary.values.bytes.len);
        seen.dictionary = .{ .segment = input.segment, .id = id };
        return true;
    }
};

/// Rows of one share side by side.
pub const Some = struct {
    first: [*]const u64,
    len: usize,
    /// In a row.
    words: usize,
    /// Whether they say what is absent in them, and from which word on.
    absent: bool,
    said: usize,
    /// Whether their last word is the rest of their position.
    far: bool,

    /// See `Part.findEach`.
    pub const stay = true;

    pub inline fn row(some: Some, i: usize) [*]const u64 {
        return some.first + i * some.words;
    }

    /// Which of a row's keys are NULL: a word of bits for 64 of them.
    pub inline fn nulls(some: Some, i: usize, word: usize) u64 {
        return if (some.absent) some.row(i)[some.said + word] else 0;
    }

    /// Where a row stands in the input. `at` is `Form.position`.
    pub fn position(some: Some, i: usize, at: usize) c.Position {
        const own = some.row(i);
        const place: Place = .{ .near = own[at], .far = if (some.far) own[some.words - 1] else 0 };
        return place.position();
    }

    pub fn part(some: Some, from: usize, len: usize) Some {
        var out = some;
        out.first = some.row(from);
        out.len = len;
        return out;
    }

    /// One of the values, for a loop that asks for it row by row. `T` is `void` for who only wants to know if it is
    /// there.
    pub fn values(some: Some, comptime T: type, form: *const Form, n: usize) union(enum) {
        all: Values(T, false),
        some: Values(T, true),
    } {
        const word, const bit = form.bitOf(.value, n);
        const at = form.values[n].at;
        return if (some.absent)
            .{ .some = .{ .of = some, .first = at, .word = word, .bit = bit } }
        else
            .{ .all = .{ .of = some, .first = at, .word = word, .bit = bit } };
    }
};

fn Values(comptime T: type, comptime absent: bool) type {
    return struct {
        of: Some,
        first: usize,
        word: usize,
        bit: u64,

        pub inline fn at(from: @This(), i: usize) ?T {
            const own = from.of.row(i);
            if (absent and own[from.word] & from.bit != 0) return null;
            const words = own + from.first;
            return switch (T) {
                void => {},
                bool => words[0] != 0,
                i64, f64 => @bitCast(words[0]),
                i128 => @bitCast(@as(u128, words[1]) << 64 | words[0]),
                c.Text => text_word.text(words[0]),
                else => comptime unreachable,
            };
        }
    };
}

test "lists: rows are all there with large pages and without" {
    const t = std.testing;
    const n = 3 * huge_pages.huge_page_size / @sizeOf(u64);
    // Huge-page advice is Linux-only, and Windows VirtualAlloc rejects 2 MiB alignment in std.testing.allocator.
    const modes: []const bool = if (comptime @import("builtin").target.os.tag == .linux) &.{ false, true } else &.{false};
    for (modes) |large| {
        const plan = Lists.planned(&.hashes, 64 << 20, 64, 64).?;
        try t.expect(plan.slab > 2 * huge_pages.huge_page_size);
        var l: Lists = try .init(t.allocator, &.hashes, plan, 0);
        defer l.deinit();
        l.wants_large = large;
        // The second time in the memory of the first, and the third time in new memory.
        for ([_]usize{ 64 << 20, 64 << 10, 64 << 20 }) |most| {
            l.waiting = most;
            var random: std.Random.DefaultPrng = .init(70);
            var room: [rows.block]u64 = undefined;
            var sums: [64]u64 = @splat(0);
            var from: usize = 0;
            while (from < n) : (from += room.len) {
                for (&room) |*hash| {
                    hash.* = random.random().int(u64);
                    sums[hash.* >> 58] +%= hash.* *% hash.*;
                }
                try l.addHashes(&room);
            }
            try t.expectEqual(large, l.large.items.len > 0);
            const slabs = l.slabs.items.len + l.large.items.len;
            var had: usize = 0;
            for (sums, 0..) |sum, share| {
                var got: u64 = 0;
                var walk = l.of(share);
                while (walk.next()) |some| for (0..some.len) |i| {
                    const hash = some.row(i)[0];
                    try t.expectEqual(share, hash >> 58);
                    got +%= hash *% hash;
                    had += 1;
                };
                try t.expectEqual(sum, got);
            }
            try t.expectEqual(n, had);
            l.clear();
            try t.expectEqual(if (most == 64 << 20) slabs else 0, l.slabs.items.len + l.large.items.len);
        }
    }
}

test "lists: a share has its rows' texts one after the other, and long ones too" {
    const t = std.testing;
    var form: Form = .hashes;
    form.words = .init(.{ .nothing = 2, .absent = 3, .far = 4 });
    const plan = Lists.planned(&form, 8 << 20, 64, 64).?;
    var l: Lists = try .init(t.allocator, &form, plan, 0);
    defer l.deinit();
    const least = l.chunk / 8;
    // What a text says follows from its row's hash.
    const letters = try t.allocator.alloc(u8, 4 * least);
    defer t.allocator.free(letters);
    for (letters, 0..) |*letter, i| letter.* = @truncate(i *% 7 +% i / 256);
    const Said = struct {
        fn of(all: []const u8, hash: u64) []const u8 {
            const short = all.len / 4;
            const len: usize = switch (hash % 16) {
                0 => 0,
                1 => short, // the longest that goes to the share's own
                2 => short + 1 + hash / 16 % (all.len - 2 * short),
                else => hash / 16 % 100,
            };
            return all[hash / 4096 % (all.len - len + 1) ..][0..len];
        }
    };
    var slabs: usize = 0;
    for (0..3) |round| {
        var random: std.Random.DefaultPrng = .init(70);
        var hashes: [rows.block]u64 = undefined;
        var places: [rows.block][*]u64 = undefined;
        var sums: [64]u64 = @splat(0);
        for (0..40) |_| {
            for (&hashes) |*hash| {
                hash.* = random.random().int(u64);
                sums[hash.* >> 58] +%= hash.*;
            }
            try l.placeAll(&hashes, 2, &places);
            for (hashes, places) |hash, place| place[1] = try l.putText(@intCast(hash >> 58), Said.of(letters, hash));
        }
        try t.expect(l.texts.bytes > 0 and l.size() > l.texts.bytes);
        var near: usize = 0;
        var far: usize = 0;
        for (sums, 0..) |sum, share| {
            var got: u64 = 0;
            var end: usize = 0;
            var walk = l.of(share);
            while (walk.next()) |some| for (0..some.len) |i| {
                const hash = some.row(i)[0];
                const text = text_word.text(some.row(i)[1]);
                try t.expectEqualStrings(Said.of(letters, hash), text);
                got +%= hash;
                if (text.len == 0 or text.len > least) continue;
                if (@intFromPtr(text.ptr) == end) near += 1 else far += 1;
                end = @intFromPtr(text.ptr) + text.len;
            };
            try t.expectEqual(sum, got);
        }
        try t.expect(near > 4 * far);
        l.clear();
        try t.expectEqual(0, l.size());
        if (round == 0) slabs = l.slabs.items.len;
        // Chunks of texts are used again as those of rows are.
        try t.expectEqual(slabs, l.slabs.items.len);
    }
}

test "lists: maxShares scales narrow rows up to 2048 and falls back on wide rows, low memory, or many workers" {
    const t = std.testing;
    // Wide rows always stay at cache / 1024.
    try t.expectEqual(256, Lists.maxShares(256 << 10, 3 << 30, 8, false));
    try t.expectEqual(512, Lists.maxShares(512 << 10, 3 << 30, 8, false));
    try t.expectEqual(1024, Lists.maxShares(1 << 20, 3 << 30, 8, false));
    // Narrow rows get up to 4x finer (capped at 2048) when memory per worker allows.
    try t.expectEqual(1024, Lists.maxShares(256 << 10, 2 << 30, 4, true));
    try t.expectEqual(2048, Lists.maxShares(512 << 10, 3 << 30, 8, true));
    try t.expectEqual(2048, Lists.maxShares(512 << 10, 2 << 30, 8, true));
    try t.expectEqual(2048, Lists.maxShares(1 << 20, 3 << 30, 8, true));
    // Small memory or very many workers drop back toward today's cap.
    try t.expectEqual(1024, Lists.maxShares(512 << 10, 2 << 30, 16, true));
    try t.expectEqual(512, Lists.maxShares(512 << 10, 1 << 30, 16, true));
    try t.expectEqual(1024, Lists.maxShares(512 << 10, 3 << 30, 24, true));
    try t.expectEqual(512, Lists.maxShares(512 << 10, 3 << 30, 128, true));
}
