//! A join by one key that comes in codes, where no row finds more than one: each entry of the dictionary is looked up
//! once, and then a row needs nothing but its code.
//!
//! What a row has found goes on in that same code. A held column becomes a dictionary with the entries that the key's
//! has, each with what its key found. So nothing is copied for a row, and whoever takes the column sees codes: a
//! grouping, or the next join by it, does its work once for an entry too. If every entry found a row, as in most joins
//! with a table that says more about a key, then no row has to be looked at here at all.
//!
//! An entry costs about as much as a row does otherwise. So this begins when as many rows have come as there are
//! entries: then it has never cost more than twice what the rows did, however few are left of them.
const std = @import("std");
const C = @import("../contract.zig");
const R = @import("rows.zig");
const block = @import("block.zig");
const find = @import("join_find.zig");
const Bits = @import("join_keep.zig").Bits;
const Allocator = std.mem.Allocator;

/// One worker's.
pub const Entries = struct {
    memory: std.heap.ArenaAllocator,
    /// How many bytes all that is known of a dictionary may take.
    most: usize,
    /// Whose entries have been looked up. A name holds only within a segment: the next arm of a UNION ALL can use it
    /// again.
    known: ?Name = null,
    /// Whose rows were counted last, and how many those are.
    waiting: ?Name = null,
    rows: usize = 0,
    /// By entry whether it found a row. Empty if each did.
    found: []const bool = &.{},
    /// By held column. Those that nobody wants are empty.
    held: []const Held = &.{},

    const Name = struct { segment: u64, id: u64 };

    /// What the entries' rows have in a column.
    pub const Held = struct {
        values: C.Plain = .{ .boolean = &.{} },
        /// By entry whether there is a value. Empty if each entry that found a row has one.
        there: []const bool = &.{},
    };

    /// What all workers know takes no more than an eighth of the memory.
    pub fn init(a: Allocator, workers: usize, memory: usize) Entries {
        return .{ .memory = .init(a), .most = memory / 8 / workers };
    }

    pub fn deinit(e: *Entries) void {
        e.memory.deinit();
        e.* = undefined;
    }

    /// The codes of `key`, if what each of its entries found is known, or now worth finding out. `n` rows of the tile are
    /// kept. `slots` are the held columns that are wanted, always the same.
    pub fn of(
        e: *Entries,
        key: C.Column,
        n: usize,
        segment: u64,
        finder: *find.Finder,
        hits: *find.Hits,
        columns: []const C.Column,
        slots: []const usize,
    ) !?block.Codes {
        const codes = block.Codes.of(key) orelse return null;
        const name: ?Name = if (codes.dictionary.id) |id| .{ .segment = segment, .id = id } else null;
        if (name != null and std.meta.eql(e.known, name)) return codes;

        if (name == null or !std.meta.eql(e.waiting, name)) e.rows = 0;
        e.waiting = name;
        // A dictionary that is too large stays here for as long as its segment goes on, and a join before this one can
        // make any number of rows out of that.
        e.rows +|= n;
        const entries = switch (codes.dictionary.values) {
            inline else => |values| values.len,
        };
        if (e.rows < entries or entries == 0) return null;
        var width: usize = @sizeOf(u32) * 2 + 1;
        for (slots) |slot| width += 1 + switch (R.columnType(columns[slot])) {
            inline else => |lane| @as(usize, @sizeOf(R.Of(lane))),
        };
        if (entries > e.most / width) return null;
        e.known = null;
        try e.look(codes.dictionary.values, entries, finder, hits, columns, slots);
        e.known = name;
        return codes;
    }

    fn look(
        e: *Entries,
        values: C.Plain,
        entries: usize,
        finder: *find.Finder,
        hits: *find.Hits,
        columns: []const C.Column,
        slots: []const usize,
    ) !void {
        _ = e.memory.reset(.retain_capacity);
        const a = e.memory.allocator();
        // The dictionary is a column too, and a code is a lane in it.
        const keys: [1]C.Column = .{.{ .data = switch (values) {
            inline else => |its, lane| @unionInit(@FieldType(C.Column, "data"), @tagName(lane), its),
        } }};
        const of_entry = try a.alloc(u32, entries);
        const rows_of = try a.alloc(u32, entries);
        var n: usize = 0;
        var room: [R.block]u32 = undefined;
        var from: usize = 0;
        while (R.nextBlock(.{ .columns = &keys, .len = entries }, &from, &room)) |some| {
            finder.findValues(&keys, some, hits);
            for (hits.lanes[0..hits.len], hits.numbers[0..hits.len]) |entry, number| {
                of_entry[n] = entry;
                rows_of[n] = finder.index.of_number.firstOf(number);
                n += 1;
            }
        }
        e.found = if (n == entries) &.{} else found: {
            const found = try a.alloc(bool, entries);
            @memset(found, false);
            for (of_entry[0..n]) |entry| found[entry] = true;
            break :found found;
        };
        const held = try a.alloc(Held, columns.len);
        @memset(held, .{});
        for (slots) |slot| held[slot] = try heldBy(a, columns[slot], entries, of_entry[0..n], rows_of[0..n]);
        e.held = held;
    }

    /// Entry `of_entry[i]` found row `rows_of[i]`. The others have some value or other.
    fn heldBy(a: Allocator, column: C.Column, entries: usize, of_entry: []const u32, rows_of: []const u32) !Held {
        var held: Held = .{};
        if (column.valid.len > 0) for (rows_of) |row| if (!R.valid(column.valid, row)) {
            const there = try a.alloc(bool, entries);
            @memset(there, false);
            for (of_entry, rows_of) |entry, its| there[entry] = R.valid(column.valid, its);
            held.there = there;
            break;
        };
        held.values = switch (R.columnType(column)) {
            inline else => |lane| values: {
                const T = R.Of(lane);
                const own = try a.alloc(T, entries);
                @memset(own, if (T == C.Text) "" else std.mem.zeroes(T));
                for (of_entry, rows_of) |entry, row| if (R.valid(column.valid, row)) {
                    own[entry] = switch (column.data) {
                        .omitted => unreachable,
                        .dictionary => |its| @field(its.values, @tagName(lane))[its.codes[row]],
                        else => @field(column.data, @tagName(lane))[row],
                    };
                };
                break :values @unionInit(C.Plain, @tagName(lane), own);
            },
        };
        return held;
    }

    /// The tile's rows that found one, by the codes of their key.
    pub fn rowsThatFound(e: *const Entries, a: Allocator, codes: block.Codes, t: C.Tile) !Bits {
        const bits: Bits = try .of(a, t);
        only(bits, codes, e.found);
        return bits;
    }

    /// Held column `slot` beside the tile. `found` are its rows that found one. The others are NULL if `nulls`, and
    /// otherwise nobody looks at them.
    pub fn beside(e: *const Entries, a: Allocator, slot: usize, codes: block.Codes, found: Bits, nulls: bool) !C.Column {
        const held = e.held[slot];
        const present: Bits = .{ .words = if (nulls or held.there.len > 0) try a.dupe(u64, found.words) else &.{} };
        if (held.there.len > 0) only(present, .{ .dictionary = codes.dictionary, .valid = &.{} }, held.there);
        return .{
            .valid = present.words,
            .data = .{
                .dictionary = .{
                    .values = held.values,
                    .codes = codes.dictionary.codes,
                    // These are other values than the key's, and the held rows themselves go by 0 as long as this isn't
                    // worth it. So the last name there is has none after it.
                    .id = if (codes.dictionary.id) |id| std.math.add(u64, id, 1) catch null else null,
                    .whole = codes.dictionary.whole,
                },
            },
        };
    }

    /// Leave only the lanes that have a code, and one that `these` says yes to, or any if it is empty.
    fn only(bits: Bits, codes: block.Codes, these: []const bool) void {
        if (codes.valid.len > 0) for (bits.words, codes.valid[0..bits.words.len]) |*word, valid| {
            word.* &= valid;
        };
        if (these.len == 0) return;
        const all = codes.dictionary.codes;
        for (bits.words, 0..) |*word, at| {
            const lanes = all[at * 64 ..];
            // A lane that isn't there can have any code. So only a full word can do without looking at each bit.
            if (word.* == std.math.maxInt(u64)) {
                var yes: u64 = 0;
                for (lanes[0..64], 0..) |code, i| yes |= @as(u64, @intFromBool(these[code])) << @intCast(i);
                word.* = yes;
                continue;
            }
            var left = word.*;
            while (left != 0) : (left &= left - 1) {
                const i = @ctz(left);
                if (!these[lanes[i]]) word.* &= ~(@as(u64, 1) << @intCast(i));
            }
        }
    }
};

test "join: the rows of a dictionary that is too large to look up can be any number" {
    const t = std.testing;
    var e: Entries = .init(t.allocator, 1, 0);
    defer e.deinit();
    const ten: C.Dictionary = .{ .values = .{ .int = &.{ 10, 20 } }, .codes = &.{ 1, 0 }, .id = 7 };
    const key: C.Column = .{ .data = .{ .dictionary = ten } };
    // Nothing is looked up, so nobody asks these.
    var finder: find.Finder = undefined;
    var hits: find.Hits = undefined;
    try t.expectEqual(null, try e.of(key, 2, 1, &finder, &hits, &.{}, &.{}));
    e.rows = std.math.maxInt(usize) - 1;
    for (0..2) |_| try t.expectEqual(null, try e.of(key, 2, 1, &finder, &hits, &.{}, &.{}));
    try t.expectEqual(std.math.maxInt(usize), e.rows);
}

test "join: what the entries of a dictionary found has a name that no other has, or none" {
    const t = std.testing;
    var e: Entries = .init(t.allocator, 1, 0);
    defer e.deinit();
    e.held = &.{.{ .values = .{ .int = &.{ 3, 4 } } }};
    const last = std.math.maxInt(u64);
    for ([_][2]?u64{ .{ null, null }, .{ 0, 1 }, .{ last - 1, last }, .{ last, null } }) |case| {
        const name, const want = case;
        const ten: C.Dictionary = .{ .values = .{ .int = &.{ 10, 20 } }, .codes = &.{ 1, 0 }, .id = name };
        const key: C.Column = .{ .data = .{ .dictionary = ten } };
        const held = try e.beside(t.allocator, 0, block.Codes.of(key).?, .{ .words = &.{} }, false);
        try t.expectEqual(want, held.data.dictionary.id);
        try t.expectEqualSlices(i64, &.{ 3, 4 }, held.data.dictionary.values.int);
    }
}
