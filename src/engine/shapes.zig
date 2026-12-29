//! The ways in which tiles can say the same rows, for the tests of whatever takes tiles; and what a tile must keep to,
//! for the driver to check in Debug. `contract.zig` has the rules.
//!
//!     var ways: shapes.Ways = try .init(gpa, plain);     // the rows as one plain tile
//!     defer ways.deinit();
//!     while (ways.next()) |way| {
//!         errdefer way.print();
//!         while (try way.next()) |tile| { ... }          // the tile before this one is gone now
//!     }
//!
//! Rows and their order are the same in every way, and so must be the answer. What is said differently: whether a
//! column comes in codes, whether bits are there that say nothing, whether lanes without a row lie in between, and
//! where tiles end. What nobody may look at holds what would be noticed in an answer.
const builtin = @import("builtin");
const std = @import("std");
const c = @import("contract.zig");
const A = std.mem.Allocator;

/// How a column says its values.
pub const Said = struct {
    data: Data,
    /// Whether bits come with it though every lane has a value. With NULLs they always do.
    bits: bool,

    pub const Data = union(enum) { plain, codes: Codes };
    /// Whether the dictionary has a name, values that no lane has, and some of its values twice.
    pub const Codes = struct { named: bool, unused: bool, twice: bool };

    /// All of them.
    pub const all: [18]Said = blk: {
        var out: [18]Said = undefined;
        for (0..9) |form| for ([_]bool{ false, true }, 0..) |bits, i| {
            const n = form -| 1;
            out[2 * form + i] = .{ .bits = bits, .data = if (form == 0) .plain else .{ .codes = .{
                .named = n & 1 != 0,
                .unused = n & 2 != 0,
                .twice = n & 4 != 0,
            } } };
        };
        break :blk out;
    };
};

/// What `keep` says. The lanes it drops are added between the rows.
pub const Keep = enum { absent, all, drops_values, drops_nulls };

/// How many lanes the tiles have, one after another and then from the start again. 1,024 is how many a loop takes.
pub const cuts = [_][]const usize{
    &.{ 1, 63, 64, 65 },
    &.{ 1023, 1 },
    &.{1024},
    &.{ 1025, 64 },
    &.{ 7, 2100 },
    &.{c.Lease.most_rows},
};

/// The rows of `plain`, in one way after another.
pub const Ways = struct {
    /// Every form of a column with every `keep`, all tiles alike. Then some in which each tile is said another way,
    /// plus one dedicated oversized-dictionary way (more dictionary entries and more codes than rows, with a poisoned
    /// unused entry and bad trailing codes).
    pub const uniform = Said.all.len * std.enums.values(Keep).len;
    pub const count = uniform + 7;
    /// How far apart in `Said.all` the forms of two columns that stand side by side are.
    pub const apart = 5;

    gpa: A,
    plain: c.Tile,
    /// By column: its different values, bit for bit, and which of them each row has.
    values: []const Different,
    arena: std.heap.ArenaAllocator,
    way: Way,
    at: usize = 0,

    const Different = struct { list: c.Plain, of: []const u32 };

    /// `plain` keeps all its lanes and has no codes. It must outlive this.
    pub fn init(gpa: A, plain: c.Tile) !Ways {
        std.debug.assert(plain.keep.len == 0);
        var arena: std.heap.ArenaAllocator = .init(gpa);
        errdefer arena.deinit();
        const values = try arena.allocator().alloc(Different, plain.columns.len);
        for (values, plain.columns) |*to, column| to.* = switch (column.data) {
            .dictionary, .omitted => unreachable,
            inline else => |from, tag| blk: {
                const lane = @field(c.Lane, @tagName(tag));
                break :blk try different(arena.allocator(), lane, from[0..plain.len], column.valid);
            },
        };
        return .{ .gpa = gpa, .plain = plain, .values = values, .arena = arena, .way = undefined };
    }

    pub fn deinit(w: *Ways) void {
        if (w.at > 0) w.way.free();
        w.arena.deinit();
    }

    /// Good until the next one.
    pub fn next(w: *Ways) ?*Way {
        if (w.at > 0) w.way.free();
        if (w.at == count) {
            w.at = 0;
            return null;
        }
        w.way = .{ .ways = w, .n = w.at };
        w.at += 1;
        return &w.way;
    }

    fn different(a: A, comptime lane: c.Lane, from: anytype, valid: []const u64) !Different {
        const T = @TypeOf(from[0]);
        const Key = switch (lane) {
            .bytes => []const u8,
            .double => u64,
            else => T,
        };
        var seen: if (lane == .bytes) std.StringHashMapUnmanaged(u32) else std.AutoHashMapUnmanaged(Key, u32) = .empty;
        var list: std.ArrayList(T) = .empty;
        const of = try a.alloc(u32, from.len);
        for (from, of, 0..) |x, *code, i| {
            if (!c.isSet(valid, i)) continue;
            const got = try seen.getOrPut(a, if (lane == .double) @bitCast(x) else x);
            if (!got.found_existing) {
                got.value_ptr.* = @intCast(list.items.len);
                try list.append(a, x);
            }
            code.* = got.value_ptr.*;
        }
        return .{ .list = @unionInit(c.Plain, @tagName(lane), list.items), .of = of };
    }
};

pub const Way = struct {
    ways: *const Ways,
    n: usize,
    /// How many tiles there were, and rows in them.
    tiles: usize = 0,
    rows: usize = 0,
    segment: u64 = 0,
    first: u64 = 0,
    /// Which row each lane of the last tile is.
    lanes: std.ArrayList(?usize) = .empty,
    /// Tiles are lent from these. In some ways each is where the last one was, in others the two take turns.
    rooms: [2][]align(16) u8 = .{ &.{}, &.{} },

    fn oversized(w: *const Way) bool {
        return w.n == Ways.uniform + 6;
    }
    /// How a tile says a column. In the last ways it changes from one tile to the next.
    pub fn said(w: *const Way, tile: usize, column: usize) Said {
        if (w.oversized()) return .{
            .bits = tile % 2 == 1,
            .data = .{ .codes = .{ .named = false, .unused = true, .twice = false } },
        };
        // Columns differ within a tile, and each comes in every form with every `keep`.
        return Said.all[(w.entry(tile) + Ways.apart * column) % Said.all.len];
    }
    pub fn keep(w: *const Way, tile: usize) Keep {
        if (w.oversized()) return if (tile % 2 == 0) .absent else .drops_values;
        return @fromBackingInt(@intCast(w.entry(tile) / Said.all.len));
    }
    fn entry(w: *const Way, tile: usize) usize {
        return if (w.n < Ways.uniform) w.n else (w.n * 13 + tile * 31) % Ways.uniform;
    }
    pub fn cut(w: *const Way) usize {
        if (w.oversized()) return 0;
        return (w.n % Said.all.len + 2 * (w.n / Said.all.len)) % cuts.len;
    }
    /// Whether arrays go on behind the last lane, and bits are set there.
    pub fn longer(w: *const Way) bool {
        if (w.oversized()) return true;
        return (w.n % Said.all.len / 2 + w.n / Said.all.len) % 2 != 0;
    }
    fn takesTurns(w: *const Way) bool {
        return (w.n % Said.all.len / 4 + w.n / (2 * Said.all.len)) % 2 != 0;
    }

    /// The row in that lane of the last tile, or null if it has none.
    pub fn row(w: *const Way, lane: usize) ?usize {
        return w.lanes.items[lane];
    }

    pub fn print(w: *const Way) void {
        std.debug.print("in way {d}, after tile {d} and {d} rows: keep {t}, tiles of {any}{s}\n", .{
            w.n,
            w.tiles -| 1,
            w.rows,
            w.keep(w.tiles -| 1),
            cuts[w.cut()],
            if (w.longer()) ", arrays that go on" else "",
        });
        for (0..w.ways.plain.columns.len) |column| {
            const how = w.said(w.tiles -| 1, column);
            std.debug.print("  column {d}: {any}, bits {}\n", .{ column, how.data, how.bits });
        }
    }

    /// The next tile. Null after the last one. What the tile before it was in is overwritten.
    pub fn next(w: *Way) !?c.Tile {
        const plain = w.ways.plain;
        const gpa = w.ways.gpa;
        const n = w.tiles;
        const drops = switch (w.keep(n)) {
            .absent, .all => false,
            .drops_values, .drops_nulls => true,
        };
        // Where lanes are dropped, every fourth tile has no row at all. Of no rows there are two such tiles.
        const nothing = drops and if (plain.len == 0) n < 2 else n % 4 == 1;
        if (w.rows == plain.len and !nothing) return null;

        const lengths = cuts[w.cut()];
        const most = lengths[n % lengths.len];
        var random: std.Random.DefaultPrng = .init(w.n << 32 | n);
        w.lanes.clearRetainingCapacity();
        var at = w.rows;
        while (w.lanes.items.len < most) {
            if (nothing) {
                if (w.lanes.items.len == 100) break;
                try w.lanes.append(gpa, null);
            } else if (drops and random.random().uintLessThan(u8, 3) == 0) {
                try w.lanes.append(gpa, null);
            } else if (at < plain.len) {
                try w.lanes.append(gpa, at);
                at += 1;
            } else break;
        }

        for (w.rooms) |room| @memset(room, 0xaa);
        const room = &w.rooms[if (w.takesTurns()) n % 2 else 0];
        const tile = while (true) {
            var fixed: std.heap.FixedBufferAllocator = .init(room.*);
            break w.build(fixed.allocator(), n) catch |err| switch (err) {
                error.OutOfMemory => {
                    const size = @max(4096, 2 * room.len);
                    gpa.free(room.*);
                    room.* = &.{};
                    room.* = try gpa.alignedAlloc(u8, .@"16", size);
                    continue;
                },
            };
        };
        w.rows = at;
        w.tiles += 1;
        // Three tiles to a segment, and every other segment has none.
        w.first += tile.len;
        if (w.tiles % 3 == 0) {
            w.segment += 2;
            w.first = 0;
        }
        return tile;
    }

    fn build(w: *const Way, a: A, n: usize) error{OutOfMemory}!c.Tile {
        const lanes = w.lanes.items;
        const how = w.keep(n);
        const words = std.math.divCeil(usize, lanes.len, 64) catch unreachable;
        var kept: []u64 = &.{};
        if (how != .absent) {
            kept = try a.alloc(u64, words);
            @memset(kept, 0);
            for (lanes, 0..) |from, i| if (from != null) set(kept, i);
        }
        const columns = try a.alloc(c.Column, w.ways.plain.columns.len);
        for (columns, w.ways.plain.columns, w.ways.values, 0..) |*to, from, values, id|
            to.* = try w.sayColumn(a, w.said(n, id), how, from.valid, values);
        return .{ .columns = columns, .len = lanes.len, .segment = w.segment, .first = w.first, .keep = kept };
    }

    fn sayColumn(
        w: *const Way,
        a: A,
        how: Said,
        dropping: Keep,
        valid: []const u64,
        values: Ways.Different,
    ) error{OutOfMemory}!c.Column {
        const lanes = w.lanes.items;
        const len = if (w.longer()) lanes.len + 70 else lanes.len;
        // When arrays extend past `tile.len`, alternate between a `valid` bitmap sized to `tile.len`
        // (shorter than `codes.len`/`values.len`) and one sized to `len`, catching loops that index `valid`
        // past `tile.len` as well as ones that assume `valid.len` matches `tile.len`.
        const bits_len = if (w.oversized() or (w.longer() and w.n % 2 == 0)) lanes.len else len;
        var bits = try a.alloc(u64, std.math.divCeil(usize, bits_len, 64) catch unreachable);
        // Behind the last lane they mean nothing.
        @memset(bits, if (w.longer()) std.math.maxInt(u64) else 0);
        var full = true;
        for (lanes, 0..) |from, i| {
            const has = if (from) |one| c.isSet(valid, one) else dropping != .drops_nulls;
            if (has) set(bits, i) else bits[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
            full = full and has;
        }
        if (full and !how.bits) bits = &.{};
        switch (values.list) {
            inline else => |list, lane| {
                const T = @TypeOf(list[0]);
                switch (how.data) {
                    .plain => {
                        const out = try a.alloc(T, len);
                        for (out, 0..) |*x, i| {
                            const from = if (i < lanes.len) lanes[i] else null;
                            const here = from != null and c.isSet(valid, from.?);
                            x.* = if (here) try own(a, list[values.of[from.?]]) else poison(T, i);
                        }
                        const data = @unionInit(@FieldType(c.Column, "data"), @tagName(lane), out);
                        return .{ .valid = bits, .data = data };
                    },
                    .codes => |codes| {
                        // Tiles of a segment have the same dictionary, and other segments have the values elsewhere.
                        // On the dedicated oversized-dictionary way, pad past a 65-row tile with unused entries
                        // including one poisoned value so dictionaries larger than the tile hit every step.
                        const before: usize = if (!codes.unused) 0 else if (w.oversized()) 70 else 2;
                        const times: usize = if (codes.twice) 2 else 1;
                        const turned = if (list.len == 0) 0 else w.segment / 2 % list.len;
                        const dictionary = try a.alloc(T, before + times * list.len);
                        for (dictionary[0..before], 0..) |*x, bi| x.* = if (w.oversized() and bi + 1 == before) poison(T, 0) else unused(T);
                        for (0..times) |time| for (0..list.len) |i| {
                            dictionary[before + time * list.len + (i + turned) % list.len] = try own(a, list[i]);
                        };
                        const out = try a.alloc(u32, len);
                        for (out, 0..) |*code, i| {
                            const from = if (i < lanes.len) lanes[i] else null;
                            // The one behind the last is what a step may have made its own place for NULL.
                            code.* = if (i % 2 == 0) std.math.maxInt(u32) else @intCast(dictionary.len);
                            if (from == null or !c.isSet(valid, from.?)) continue;
                            const time = i % times;
                            code.* = @intCast(before + time * list.len + (values.of[from.?] + turned) % list.len);
                        }
                        return .{
                            .valid = bits,
                            .data = .{
                                .dictionary = .{
                                    .values = @unionInit(c.Plain, @tagName(lane), dictionary),
                                    .codes = out,
                                    // Every column and segment uses the same names. Within one, a name has one mapping.
                                    .id = if (codes.named) 2 * before + times else null,
                                },
                            },
                        };
                    },
                }
            },
        }
    }

    fn free(w: *Way) void {
        w.lanes.deinit(w.ways.gpa);
        for (w.rooms) |room| w.ways.gpa.free(room);
        w.rooms = .{ &.{}, &.{} };
    }
};

fn set(bits: []u64, i: usize) void {
    bits[i / 64] |= @as(u64, 1) << @intCast(i % 64);
}
/// The tile has texts of its own, which go with it.
fn own(a: A, x: anytype) !@TypeOf(x) {
    return if (@TypeOf(x) == c.Text) a.dupe(u8, x) else x;
}
/// For lanes without a value.
fn poison(comptime T: type, i: usize) T {
    return switch (T) {
        bool => i % 2 == 0,
        f64 => if (i % 2 == 0) std.math.nan(f64) else 1e300,
        c.Text => if (i % 2 == 0) "" else "nobody may read this",
        else => if (i % 2 == 0) std.math.minInt(T) else std.math.maxInt(T),
    };
}
/// For values of a dictionary that no lane has. They are of the column's type, but no row's.
fn unused(comptime T: type) T {
    return switch (T) {
        bool => false,
        c.Text => "no row has this",
        else => 0,
    };
}

/// The loops that a step may choose between, by what it finds in a tile. Its test makes sure that each of them ran for
/// every shape it is meant for: a step that always takes the slow one gives the right answers too. And
/// `reached_tests.zig` has a query over a file for each, to show that such tiles come to the step at all.
pub const Path = enum {
    group_by_key,
    group_by_code,
    group_by_grid,
    group_by_pair,
    group_by_enough,
    group_by_run,
    group_by_number,
    group_left_out,
    group_counted,
    group_count_bits,
    group_counted_in_grid,
    group_settled,
    group_by_times,
    group_hands_over,
    group_begins_lists,
    group_waits,
    group_found_own,
    group_sets_aside,
    group_gives_rows,
    group_all_wait,
    group_spread,
    group_drops_repeats,
    group_drops_next,
    group_share_read,
    group_in_pieces,
    group_shared_by_key,
    group_shared_by_code,
    group_split,
    group_of_groups,
    group_of_values,
    group_leaves_out,
    cells_written,
    cells_by_code,
    distinct_shared,
    distinct_marked,
    distinct_waited,
    distinct_bits,
    distinct_bits_shared,
    limit_passes_on,
    limit_cuts_lanes,
    limit_cuts_kept,
    limit_waits_whole,
    limit_waits_kept,
    flat_run,
    flat_picked,
    flat_by_code,
    eval_tile_vec,
    eval_tile_dict_subtree,
    eval_tile_dict_single_code,
    eval_tile_dict_sparse,
    eval_arith_checked_vec,
    eval_arith_pure_vec,
    eval_arith_dict_lazy,
    eval_arith_gathered,
    /// Decimals so small that no row of a block can be out of bounds.
    eval_decimal_small,
    eval_decimal_half,
    eval_by_entry,
    sort_topk_bulk,
    sort_topk_dict,
    sort_topk_choose,
    first_keys_only,
    order_dealt,
    order_arranged,
    bar_passed,
    bar_dropped,
    kept_copied,
    kept_picked,
    kept_checked,
    heads_dealt,
    heads_compared,
    window_cut,
    window_cut_by_value,
    window_one_partition,
    window_many_partitions,
    window_other_part,
    window_part_taken,
    window_taken_back,
    window_new_middle,
    window_gone_back,
    hash_each_value,
    hash_through_codes,
    join_by_number,
    join_by_code,
    join_by_hash,
    join_by_entry,
    join_passes_on,
    join_marks,
    join_picks_few,
    join_hands_on_codes,
    join_pairs,
    join_sets_bits,
};

var taken: [std.enums.values(Path).len]std.atomic.Value(u64) = @splat(.init(0));

/// This loop takes so many rows, or values of a dictionary that stand for them. It counts in tests only.
pub inline fn mark(path: Path, count: usize) void {
    if (builtin.is_test) _ = taken[@backingInt(path)].fetchAdd(count, .monotonic);
}

/// After so many blocks of rows that wait with their DISTINCT values, `GroupPlan.Wait.unless_uneven` gives way to the
/// other one, or when the rows end if there are fewer, whatever they say. For tests only, and null outside of them.
pub inline fn givesUpAfter() ?usize {
    return if (builtin.is_test) gives_up_after else null;
}

pub var gives_up_after: ?usize = null;

/// Count from zero. Each attempt at a query does it, so what is left belongs to the one that gave the answer.
pub inline fn forget() void {
    if (builtin.is_test) for (&taken) |*count| count.store(0, .monotonic);
}

/// How many rows this loop has taken since.
pub fn rowsBy(path: Path) u64 {
    comptime std.debug.assert(builtin.is_test);
    return taken[@backingInt(path)].load(.monotonic);
}

pub const Illegal = error{
    EmptyTile,
    BitsOfKeep,
    BitsOfValid,
    TooFewColumns,
    TooFewLanes,
    IncorrectLane,
    CodeOutOfRange,
    OutsideType,
    ColumnNotRead,
};

/// Where a tile comes from if a reader made it: that says which types its columns have and which may be missing.
pub const Read = struct { schema: c.Schema, plan: c.ReadPlan };

/// Whether a tile is one that every step has to take. It looks at each lane, so it is for tests and Debug.
pub fn check(tile: c.Tile, read: ?Read) Illegal!void {
    return checkWith(tile, read, false);
}

/// The same for one that a step hands on. What its reader left out since no step looks at it, `gaps`, is still missing.
pub fn checkNext(tile: c.Tile, gaps: bool) Illegal!void {
    return checkWith(tile, null, gaps);
}

fn checkWith(tile: c.Tile, read: ?Read, gaps: bool) Illegal!void {
    if (tile.len == 0) return error.EmptyTile;
    if (tile.keep.len > 0) {
        if (tile.keep.len != (tile.len + 63) / 64) return error.BitsOfKeep;
        const rest = tile.len % 64;
        if (rest > 0 and tile.keep[tile.len / 64] >> @intCast(rest) != 0) return error.BitsOfKeep;
    }
    if (tile.positions.len > 0 and tile.positions.len < tile.len) return error.TooFewLanes;
    if (read) |from| if (from.plan.columns.len != tile.columns.len) return error.TooFewColumns;
    for (tile.columns, 0..) |column, id| {
        if (column.valid.len > 0 and column.valid.len * 64 < tile.len) return error.BitsOfValid;
        // A test's reader may do without a schema.
        const field: ?c.Field = field: {
            const from = read orelse break :field null;
            if (from.schema.len == 0) break :field null;
            const slot = from.plan.columns[id].physical() orelse break :field .{ .name = "", .meaning = .int64 };
            const field = from.schema[slot.id.index()];
            break :field if (slot.wants == .value) field else .{ .name = field.name, .meaning = .boolean };
        };
        switch (column.data) {
            .omitted => {
                // Nobody reads it, or only the filter does, and the tile says that this filter is settled.
                const from = read orelse if (gaps) continue else return error.ColumnNotRead;
                const slot = (from.plan.columns[id].physical() orelse return error.ColumnNotRead).id;
                if (std.mem.indexOfScalar(c.ColumnId, from.plan.unread, slot) != null) continue;
                const filter = from.plan.filter orelse return error.ColumnNotRead;
                if (tile.passed_filter != filter.program) return error.ColumnNotRead;
                if (std.mem.indexOfScalar(c.ColumnId, filter.only, slot) == null) return error.ColumnNotRead;
            },
            .dictionary => |d| {
                if (d.codes.len < tile.len) return error.TooFewLanes;
                switch (d.values) {
                    inline else => |values, lane| {
                        if (field) |f| if (f.lane() != lane) return error.IncorrectLane;
                        for (d.codes[0..tile.len], 0..) |code, i| {
                            if (!c.isSet(tile.keep, i) or !c.isSet(column.valid, i)) continue;
                            if (code >= values.len) return error.CodeOutOfRange;
                            if (field) |f| if (!holds(f.meaning, values[code])) return error.OutsideType;
                        }
                        for (values) |x| touch(x);
                    },
                }
            },
            inline else => |values, lane| {
                if (field) |f| if (f.lane() != @field(c.Lane, @tagName(lane))) return error.IncorrectLane;
                if (values.len < tile.len) return error.TooFewLanes;
                for (values[0..tile.len], 0..) |x, i| {
                    touch(x); // whether there is a value or not, there is something
                    if (!c.isSet(tile.keep, i) or !c.isSet(column.valid, i)) continue;
                    if (field) |f| if (!holds(f.meaning, x)) return error.OutsideType;
                }
            },
        }
    }
}

/// Reads what a text points to. Memory that isn't there ends the process here and not in some step.
fn touch(x: anytype) void {
    if (@TypeOf(x) != c.Text or x.len == 0) return;
    std.mem.doNotOptimizeAway(x[0]);
    std.mem.doNotOptimizeAway(x[x.len - 1]);
}

/// Whether a reader may hand on this number for a type. A DECIMAL may have more digits than its type: a file can hold
/// that, a reader hands it on as it is, and what works with it answers or refuses.
fn holds(meaning: c.Meaning, x: anytype) bool {
    switch (@TypeOf(x)) {
        i64, i128 => {},
        else => return true,
    }
    switch (meaning) {
        .int => |is| {
            if (is.signed and is.bits >= @bitSizeOf(@TypeOf(x))) return true;
            const top = @as(i128, 1) << @intCast(if (is.signed) is.bits - 1 else is.bits);
            return x < top and x >= (if (is.signed) -top else 0);
        },
        else => return true,
    }
}

const t = std.testing;

const Example = enum { all_there, some_null, all_null, empty };

fn example(a: A, which: Example, n: usize) !c.Tile {
    const len = if (which == .empty) 0 else n;
    const ints = try a.alloc(i64, len);
    const wides = try a.alloc(i128, len);
    const doubles = try a.alloc(f64, len);
    const texts = try a.alloc(c.Text, len);
    const yes = try a.alloc(bool, len);
    const bits = try a.alloc(u64, (len + 63) / 64);
    @memset(bits, 0);
    const special = [_]f64{ 0.0, -0.0, std.math.nan(f64), 1.5, std.math.inf(f64) };
    for (ints, wides, doubles, texts, yes, 0..) |*x, *w, *d, *text, *b, i| {
        x.* = @intCast(i % 11);
        w.* = @as(i128, @intCast(i)) << 64;
        d.* = special[i % special.len];
        text.* = ([_]c.Text{ "", "a", "somewhat longer than eight" })[i % 3];
        b.* = i % 2 == 0;
        if (which == .some_null and i % 7 != 3) set(bits, i);
    }
    const valid: []const u64 = if (which == .all_there) &.{} else bits;
    return .{ .len = len, .columns = try a.dupe(c.Column, &.{
        .{ .valid = valid, .data = .{ .int = ints } },
        .{ .valid = valid, .data = .{ .wide = wides } },
        .{ .data = .{ .double = doubles } },
        .{ .valid = valid, .data = .{ .bytes = texts } },
        .{ .valid = valid, .data = .{ .boolean = yes } },
    }) };
}

test "engine shapes: every way has the same rows, and no tile breaks a rule" {
    const rows = @import("work/rows.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for (std.enums.values(Example)) |which| {
        const plain = try example(arena.allocator(), which, 3300);
        var ways: Ways = try .init(t.allocator, plain);
        defer ways.deinit();
        var n: usize = 0;
        while (ways.next()) |way| : (n += 1) {
            errdefer way.print();
            var at: usize = 0;
            while (try way.next()) |tile| {
                try check(tile, null);
                for (0..tile.len) |lane| {
                    try t.expectEqual(way.row(lane) != null, c.isSet(tile.keep, lane));
                    const row = way.row(lane) orelse continue;
                    try t.expectEqual(at, row);
                    at += 1;
                    for (plain.columns, tile.columns) |want, got| {
                        const x = rows.value(want, row);
                        const y = rows.value(got, lane);
                        try t.expectEqual(x == null, y == null);
                        if (x) |value| if (value == .double) {
                            const other: u64 = @bitCast(y.?.double);
                            try t.expectEqual(@as(u64, @bitCast(value.double)), other);
                        } else try t.expect(value.equal(y.?));
                    }
                }
            }
            try t.expectEqual(plain.len, at);
        }
        try t.expectEqual(Ways.count, n);
    }
}

test "engine shapes: each form of a column comes with every keep, every length and both ways to end an array" {
    var ways: Ways = try .init(t.allocator, .{ .columns = &.{}, .len = 0 });
    defer ways.deinit();
    for (0..4) |column| {
        var keeps: [Said.all.len][4]bool = @splat(@splat(false));
        var lengths: [Said.all.len][cuts.len]bool = @splat(@splat(false));
        var ends: [Said.all.len][2]bool = @splat(@splat(false));
        var kept: [4][cuts.len]bool = @splat(@splat(false));
        for (0..Ways.uniform) |n| {
            const way: Way = .{ .ways = &ways, .n = n };
            const form = for (Said.all, 0..) |one, i| {
                if (std.meta.eql(one, way.said(0, column))) break i;
            } else unreachable;
            keeps[form][@backingInt(way.keep(0))] = true;
            // With four of each form and six ways to cut, two forms that only differ in their bits count as one.
            lengths[form & ~@as(usize, 1)][way.cut()] = true;
            ends[form][@intFromBool(way.longer())] = true;
            kept[@backingInt(way.keep(0))][way.cut()] = true;
        }
        for (keeps) |some| for (some) |one| try t.expect(one);
        for (lengths, 0..) |some, form| if (form % 2 == 0) for (some) |one| try t.expect(one);
        for (ends) |some| for (some) |one| try t.expect(one);
        for (kept) |some| for (some) |one| try t.expect(one);
    }
}

test "engine shapes: a tile that breaks a rule is told from one that only looks odd" {
    const field: c.Field = .{ .name = "x", .meaning = .{ .int = .{ .bits = 8, .signed = true } } };
    const Case = struct { ?Illegal, c.Tile };
    const texts: c.Plain = .{ .int = &.{ 5, 6 } };
    const cases = [_]Case{
        .{ error.EmptyTile, .{ .len = 0, .columns = &.{.{ .data = .{ .int = &.{} } }} } },
        .{ null, .{ .len = 2, .columns = &.{.{ .data = .{ .int = &.{ 1, 2, 999 } } }} } },
        .{ error.TooFewLanes, .{ .len = 2, .columns = &.{.{ .data = .{ .int = &.{1} } }} } },
        .{ error.BitsOfKeep, .{ .len = 1, .keep = &.{0b11}, .columns = &.{.{ .data = .{ .int = &.{1} } }} } },
        .{ error.BitsOfKeep, .{ .len = 1, .keep = &.{ 1, 0 }, .columns = &.{.{ .data = .{ .int = &.{1} } }} } },
        .{ null, .{ .len = 1, .columns = &.{.{ .valid = &.{ 0b11, 7 }, .data = .{ .int = &.{1} } }} } },
        .{ error.OutsideType, .{ .len = 1, .columns = &.{.{ .data = .{ .int = &.{128} } }} } },
        .{ null, .{ .len = 1, .keep = &.{0}, .columns = &.{.{ .data = .{ .int = &.{128} } }} } },
        .{ null, .{ .len = 1, .columns = &.{.{ .valid = &.{0}, .data = .{ .int = &.{128} } }} } },
        .{ error.IncorrectLane, .{ .len = 1, .columns = &.{.{ .data = .{ .double = &.{1} } }} } },
        .{ error.CodeOutOfRange, .{ .len = 1, .columns = &.{
            .{ .data = .{ .dictionary = .{ .values = texts, .codes = &.{2} } } },
        } } },
        // All its lanes have a value and none is kept, so nobody asks for the code.
        .{ null, .{ .len = 1, .keep = &.{0}, .columns = &.{
            .{ .data = .{ .dictionary = .{ .values = .{ .int = &.{} }, .codes = &.{0} } } },
        } } },
        .{ error.ColumnNotRead, .{ .len = 1, .columns = &.{.{ .data = .omitted }} } },
        .{ error.ColumnNotRead, .{ .len = 1, .passed_filter = .of(4), .columns = &.{.{ .data = .omitted }} } },
        .{ null, .{ .len = 1, .passed_filter = .of(3), .columns = &.{.{ .data = .omitted }} } },
    };
    var plan: c.ReadPlan = .{
        .source = .of(0),
        .columns = &.{.of(1)},
        .filter = .{ .program = .of(3), .reads = &.{.of(1)}, .only = &.{.of(1)}, .implied = false },
    };
    // The file has another column before the one that is read.
    const schema: c.Schema = &.{ .{ .name = "w", .meaning = .text }, field };
    for (cases, 0..) |case, i| {
        errdefer std.debug.print("case {d}\n", .{i});
        const got = check(case[1], .{ .schema = schema, .plan = plan });
        if (case[0]) |err| try t.expectError(err, got) else try got;
    }
    const missing: c.Tile = .{ .len = 1, .passed_filter = .of(3), .columns = &.{.{ .data = .omitted }} };
    plan.filter.?.only = &.{.of(0)};
    try t.expectError(error.ColumnNotRead, check(missing, .{ .schema = schema, .plan = plan }));
    try t.expectError(error.ColumnNotRead, check(missing, null)); // between steps every column is there
    try checkNext(missing, true); // unless nobody looks at it
}
