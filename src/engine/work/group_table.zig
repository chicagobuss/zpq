//! Groups in memory: a hash table from key to number, and for each number a record with the key and what the calls have
//! come to. Every loop of GROUP BY fills these.
//!
//! What a row needs of its group lies side by side. In arrays by group, one per column and total, each of them would
//! be a place of its own to fetch, and with many groups that is most of the work. For the same reason a record is as
//! small as it can be, and has no keys in it if the rows don't look at them.
//!
//! A result can be in several parts, but it is numbered as a whole: the group whose first row comes first is number 0.
//! So neither the answer's order nor what an ORDER BY does with ties depends on how many workers there were.

const builtin = @import("builtin");
const std = @import("std");
const c = @import("../contract.zig");
const dec_sum = @import("../../core/dec_sum.zig");
const distinct = @import("distinct.zig");
const hll = @import("hll.zig");
const rows = @import("rows.zig");
const Block = @import("block.zig").Block;
const lists = @import("lists.zig");
const Texts = @import("kept.zig").Texts;
const text_word = @import("text_word.zig");
const totals_of = @import("totals.zig");
const huge_pages = @import("../../core/huge_pages.zig");
const mark = @import("../shapes.zig").mark;
const Allocator = std.mem.Allocator;

pub const Parts = struct {
    /// No two of them have a key in common.
    list: []Part = &.{},
    /// The keys, then the calls.
    schema: c.Schema,
    /// By number in the result.
    order: []Place = &.{},
    /// The input in pieces whose groups are numbered by themselves.
    pieces: usize = 1,
    grid: Grid = .{},
    /// What the groups keep, and by `Layout.distinct` the values that DISTINCT calls have had, a group being named as in
    /// `Part.nameOf`. Only for `mergeable`.
    totals: []const c.Total = &.{},
    values: []const distinct.Shared = &.{},

    /// About how many groups begin in a piece of the input: so few that they are sorted in a worker's own cache.
    const piece_groups = 4 << 10;
    const most_pieces = 4 << 10;
    /// How many groups are asked where to cut, for each piece.
    const asked = 16;

    /// Once every part is finished: make room for the numbers, and cut the input into pieces in which about equally many
    /// groups begin.
    pub fn cut(parts: *Parts, a: Allocator) !void {
        var len: usize = 0;
        for (parts.list) |*part| len += part.len();
        parts.order = try a.alloc(Place, len);
        const each: usize = if (parts.list[0].layout.least) piece_groups / 4 else piece_groups;
        const wanted = std.math.clamp(len / each, 1, most_pieces);
        if (wanted == 1) return;
        mark(.group_in_pieces, len);
        // Parts of runs have groups from some row groups only, so all parts are asked.
        const some = try a.alloc(c.Position, @min(len, wanted * asked));
        defer a.free(some);
        var passed: usize = 0;
        var which: usize = 0;
        for (some, 0..) |*at, i| {
            const n: usize = @intCast(beginningOf(i, some.len, len));
            while (n - passed >= parts.list[which].len()) : (which += 1) passed += parts.list[which].len();
            at.* = parts.list[which].positions.items[n - passed];
        }
        std.mem.sortUnstable(c.Position, some, {}, struct {
            fn before(_: void, x: c.Position, y: c.Position) bool {
                return x.before(y);
            }
        }.before);
        parts.grid = try .init(a, some);
        var last: usize = 0;
        for (some, 0..) |at, i| {
            if (i == 0 or beginningOf(i, some.len, wanted) == beginningOf(i - 1, some.len, wanted)) continue;
            // A cell is one piece's, so several cuts in one are one.
            const cell = parts.grid.cellOf(at);
            if (cell == last) continue;
            @memset(parts.grid.piece[last..cell], @intCast(parts.pieces - 1));
            parts.pieces += 1;
            last = cell;
        }
        @memset(parts.grid.piece[last..], @intCast(parts.pieces - 1));
    }

    /// Where part `i` of `n` equal ones begins in `len`. With a million groups the product is already more than a
    /// length can say in a browser, where it has 32 bits.
    fn beginningOf(i: u64, n: u64, len: u64) u64 {
        return i * len / n;
    }

    /// The input from the first to the last of some positions in cells that are equally long, each with the piece it is
    /// in. To ask for a cell takes a few steps, where to look for the piece itself would take a dozen, each of which
    /// waits for the one before.
    const Grid = struct {
        piece: []u16 = &.{},
        segment: u64 = 0,
        /// As many in every segment, and those that come after them are in the segment's last cell.
        rows: u64 = 0,
        shift: u7 = 0,

        const cells = 1 << 16;

        comptime {
            std.debug.assert(most_pieces <= std.math.maxInt(u16));
        }

        fn init(a: Allocator, sorted: []const c.Position) !Grid {
            var grid: Grid = .{ .segment = sorted[0].segment };
            for (sorted) |at| grid.rows = @max(grid.rows, at.row);
            const len = 128 - @clz(grid.place(sorted[sorted.len - 1]));
            grid.shift = @intCast(len -| std.math.log2_int(usize, cells));
            grid.piece = try a.alloc(u16, cells);
            return grid;
        }

        /// As far from the beginning as its segment and its row say. What comes later is never closer.
        inline fn place(grid: *const Grid, at: c.Position) u128 {
            const row = if (at.segment < grid.segment) 0 else @min(at.row, grid.rows);
            return @as(u128, at.segment -| grid.segment) * grid.rows + row;
        }

        inline fn cellOf(grid: *const Grid, at: c.Position) usize {
            return @intCast(@min(grid.place(at) >> grid.shift, cells - 1));
        }
    };

    /// Sort the groups of part `n` by the piece they begin in. All parts can be done side by side, and all have to be
    /// before the first piece is numbered.
    pub fn deal(parts: *Parts, a: Allocator, n: usize) !void {
        const part = &parts.list[n];
        part.first = try a.alloc(u32, parts.pieces + 1);
        part.sorted = try a.alloc(u32, part.len());
        // As long as no piece is numbered there is room to write down each group's.
        var from: usize = 0;
        for (parts.list[0..n]) |*other| from += other.len();
        const known = parts.order[from..][0..part.len()];
        @memset(part.first, 0);
        for (known, part.positions.items) |*to, at| {
            to.part = if (parts.pieces > 1) parts.grid.piece[parts.grid.cellOf(at)] else 0;
            part.first[to.part + 1] += 1;
        }
        // Each piece's beginning moves up to its end.
        var before: u32 = 0;
        for (part.first[1..]) |*own| {
            const len = own.*;
            own.* = before;
            before += len;
        }
        for (known, 0..) |place, group| {
            const to = &part.first[place.part + 1];
            part.sorted[to.*] = @intCast(group);
            to.* += 1;
        }
    }

    /// Where one worker sorts. Pieces are about as long as each other, so the next one mostly fits where the last one
    /// was. Taken anew for each, every page of it would be a fault again.
    pub const Sorting = std.ArrayList(Beginning);

    /// Number the groups that begin in one piece of the input. All pieces can be done side by side.
    pub fn number(parts: *Parts, a: Allocator, sorting: *Sorting, piece: usize) !void {
        var from: usize = 0;
        var len: usize = 0;
        for (parts.list) |*part| {
            from += part.first[piece];
            len += part.first[piece + 1] - part.first[piece];
        }
        if (sorting.capacity < 2 * len) {
            sorting.clearAndFree(a);
            try sorting.ensureTotalCapacityPrecise(a, 2 * len);
        }
        const room = sorting.allocatedSlice();
        var n: usize = 0;
        for (parts.list, 0..) |*part, i| {
            const own = part.sorted[part.first[piece]..part.first[piece + 1]];
            for (own, 0..) |group, k| {
                if (k + 16 < own.len) @prefetch(&part.positions.items[own[k + 16]], .{});
                room[n] = .{ .at = part.positions.items[group], .place = .{ .part = @intCast(i), .group = group } };
                n += 1;
            }
        }
        const sorted = Beginning.sort(room[0..len], room[len..][0..len]);
        for (parts.order[from..][0..len], sorted) |*place, own| place.* = own.place;
    }

    /// All of that for who has finished the parts alone.
    pub fn numberAll(parts: *Parts, a: Allocator) !void {
        try parts.cut(a);
        for (0..parts.list.len) |n| try parts.deal(a, n);
        var sorting: Sorting = .empty;
        defer sorting.deinit(a);
        for (0..parts.pieces) |piece| try parts.number(a, &sorting, piece);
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

    pub fn deinit(parts: *Parts, a: Allocator) void {
        // A total says itself what it has apart, so that goes before the pages with the totals do.
        for (parts.list) |*part| {
            part.freeTotals();
            part.n = 0;
        }
        huge_pages.giveBack(Part, parts.list);
        for (parts.list) |*part| part.deinit();
        a.free(parts.list);
        parts.freeNumbers(a);
    }

    /// What `cut` has taken. For who has the parts themselves elsewhere.
    pub fn freeNumbers(parts: *Parts, a: Allocator) void {
        a.free(parts.order);
        a.free(parts.grid.piece);
    }
};

const Place = struct { part: u32, group: u32 };

/// A group and where it begins, to sort by that.
const Beginning = struct {
    at: c.Position,
    place: Place,

    /// By the bits in which they differ, a byte at a time and the last one first. Groups that begin close to each other
    /// differ in few. Returns which of the two has them in the end.
    fn sort(all: []Beginning, other: []Beginning) []Beginning {
        var from = all;
        var to = other;
        inline for (.{ "row", "segment" }) |word| {
            var any: u64 = 0;
            var every: u64 = std.math.maxInt(u64);
            for (all) |*one| {
                any |= @field(one.at, word);
                every &= @field(one.at, word);
            }
            var left = any & ~every;
            while (left != 0) {
                const shift: u6 = @intCast(@ctz(left));
                left &= ~(@as(u64, 0xff) << shift);
                var ends: [256]u32 = @splat(0);
                for (from) |*one| ends[@as(u8, @truncate(@field(one.at, word) >> shift))] += 1;
                var before: u32 = 0;
                for (&ends) |*end| {
                    const len = end.*;
                    end.* = before; // which moves to the end
                    before += len;
                }
                for (from) |*one| {
                    const end = &ends[@as(u8, @truncate(@field(one.at, word) >> shift))];
                    to[end.*] = one.*;
                    end.* += 1;
                }
                std.mem.swap([]Beginning, &from, &to);
            }
        }
        return from;
    }
};

/// After all there is.
const nowhere: c.Position = .{ .segment = std.math.maxInt(u64), .row = std.math.maxInt(u64) };

/// Some of the groups, as rows: the keys, then the calls.
fn gather(ctx: *const anyopaque, indices: []const usize, lease: c.Lease) anyerror!c.Tile {
    const parts: *const Parts = @ptrCast(@alignCast(ctx));
    if (parts.list.len > 0 and parts.list[0].layout.purpose == .sent) return error.AnswersNotWorkedOut;
    const a = lease.allocator;
    const places = try a.alloc(Place, indices.len);
    for (places, indices) |*place, index| {
        place.* = parts.order[index];
        // They are all over the memory, so all had better be on their way before the first is needed.
        parts.list[place.part].fetchRecords(place.group);
    }
    const spread: Spread = .{ .parts = parts.list, .places = places };
    return .{ .columns = try columnsOf(parts.list[0].layout, spread, a, parts.schema, indices.len), .len = indices.len };
}

/// The groups that the lanes of a tile are: some that follow each other in one part.
const Together = struct {
    part: *const Part,
    from: usize,

    inline fn at(own: Together, i: usize) struct { *const Part, usize } {
        return .{ own.part, own.from + i };
    }
};

/// Or any.
const Spread = struct {
    parts: []const Part,
    places: []const Place,

    inline fn at(own: Spread, i: usize) struct { *const Part, usize } {
        const place = own.places[i];
        return .{ &own.parts[place.part], place.group };
    }
};

/// Groups as rows of the result: the keys, then the answers. Texts are lent as long as the groups are there.
fn columnsOf(layout: *const Layout, groups: anytype, a: Allocator, schema: c.Schema, count: usize) ![]const c.Column {
    const columns = try a.alloc(c.Column, schema.len);
    for (columns, schema, 0..) |*column, field, i| {
        if (i < layout.keys.len) {
            column.* = try keyColumnOf(layout, groups, a, i, count);
            continue;
        }
        const answer = layout.answers[i - layout.keys.len];
        const whole = if (answer.as == .itself and answer.plus == 0) try totalColumnOf(layout, groups, a, answer.of, count) else null;
        const Cells = struct {
            of: @TypeOf(groups),
            column: usize,

            pub fn at(cells: @This(), lane: usize) ?rows.Value {
                const part, const group = cells.of.at(lane);
                return part.value(cells.column, group);
            }
        };
        column.* = whole orelse try rows.columnFrom(a, field.lane(), count, Cells{ .of = groups, .column = i }, false);
    }
    return columns;
}

/// A lane for each value, and which of them have one.
fn Filled(comptime lane: c.Lane) type {
    return struct {
        out: []rows.Of(lane),
        valid: []u64 = &.{},

        fn init(a: Allocator, count: usize) !@This() {
            return .{ .out = try a.alloc(rows.Of(lane), count) };
        }
        fn absent(own: *@This(), a: Allocator, i: usize) !void {
            if (own.valid.len == 0) {
                own.valid = try a.alloc(u64, (own.out.len + 63) / 64);
                @memset(own.valid, std.math.maxInt(u64));
            }
            own.valid[i / 64] &= ~(@as(u64, 1) << @intCast(i % 64));
            own.out[i] = if (lane == .bytes) "" else std.mem.zeroes(rows.Of(lane));
        }
        fn column(own: @This()) c.Column {
            return .{ .valid = own.valid, .data = @unionInit(@FieldType(c.Column, "data"), @tagName(lane), own.out) };
        }
    };
}

fn keyColumnOf(layout: *const Layout, groups: anytype, a: Allocator, key: usize, count: usize) !c.Column {
    const own = layout.keys[key];
    switch (own.lane) {
        inline else => |lane| {
            var filled: Filled(lane) = try .init(a, count);
            for (filled.out, 0..) |*to, i| {
                const part, const group = groups.at(i);
                const cell = part.field(own.in).in(group);
                if (lane == .bytes) text_word.fetch(cell[0]); // whoever gets the column reads them next
                to.* = part.keyIn(lane, cell);
            }
            for (0..count) |i| {
                const part, const group = groups.at(i);
                if (part.isNull(key, group)) try filled.absent(a, i);
            }
            return filled.column();
        },
    }
}

/// Null for totals that say it only one by one.
fn totalColumnOf(layout: *const Layout, groups: anytype, a: Allocator, which: usize, count: usize) !?c.Column {
    switch (layout.totals[which].keep) {
        inline else => |keep| {
            if (comptime !totals_of.isPlain(keep)) return null;
            const lane: c.Lane = comptime switch (keep) {
                .count, .min_int, .max_int => .int,
                .int, .wide, .min_wide, .max_wide => .wide,
                .double, .min_double, .max_double => .double,
                .min_bool, .max_bool => .boolean,
                .min_bytes, .max_bytes => .bytes,
                else => unreachable,
            };
            var filled: Filled(lane) = try .init(a, count);
            for (filled.out, 0..) |*to, i| {
                const part, const group = groups.at(i);
                // `finish` has seen that every answer can be handed out, or that none can fail.
                const x = part.total(keep, which, group).value() catch unreachable;
                if (x) |there| to.* = @field(there, @tagName(lane)) else try filled.absent(a, i);
            }
            return filled.column();
        },
    }
}

/// Without remap, limit the extra copy during growth to about an eighth of a wide group of similar totals.
const record_count = if (std.posix.MREMAP == void) 8 else 2;

/// Where a group's keys and totals stand. They are made of whole words, in one or more records.
pub const Layout = struct {
    keys: []Key,
    totals: []Total,
    answers: []const c.Answer,
    /// Shared distinct sets: one per unique `(arg, filter, lane)` among distinct totals.
    distinct: []Distinct = &.{},
    /// For each total: its index in `distinct`, or null if not distinct. Empty when `distinct` is empty.
    total_distinct: []const ?u32 = &.{},
    /// Number of HLL totals (`hll_*`), so `Part.size()` reflects their 1,024-byte sketches per group.
    hll_count: usize = 0,
    /// Number of `.joined` answers, and each answer's slot in `Part.joined` (empty when `joined_count == 0`).
    joined_count: usize = 0,
    joined_index: []const ?usize = &.{},
    /// Number of `.quantile` answers, and each answer's slot in `Part.quantiles` (empty when `quantile_count == 0`).
    quantile_count: usize = 0,
    quantile_index: []const ?usize = &.{},
    /// Unless it is for the answers, keep raw `text_list` and `quantile_*` buffers after `finish`: they are merged again.
    purpose: c.GroupPlan.Purpose = .answers,
    /// Number of `.dec_sum_bytes` answers, and each answer's slot in `Part.dec_sums`.
    dec_sum_count: usize = 0,
    dec_sum_index: []const ?usize = &.{},
    /// How long a group's records are.
    words: [record_count]usize,
    /// So many words at the beginning of the first one say which group it is: its hash, then the keys.
    prefix: usize,
    /// The hash says the only key there is, so that isn't there once more.
    hashed: bool,
    /// How many words it takes to say which of a group's keys are NULL.
    null_words: usize,
    /// The records of a group without rows, one after the other.
    nothing: []const u64,
    /// Whether to keep where each group's first row stands in the input.
    positions: bool = true,
    /// Whether to take as little memory as can be, as in `Lease.least`.
    least: bool = false,

    /// `follows`: from the others, so two groups that have those in common have this one too.
    const Key = struct { lane: c.Lane, in: Words, follows: bool = false };
    const Total = struct { keep: totals_of.Keep, in: Words };
    const Words = struct { record: std.math.IntFittingRange(0, record_count - 1), at: usize };

    pub const Distinct = struct {
        lane: c.Lane,
        /// Indices in `Layout.totals` fed by this distinct set (e.g. sum and count for `AVG(DISTINCT x)`).
        totals: []const u32,
        /// Representative index in `GroupPlan.totals` (supplies `arg` and `filter`).
        first_total: u32,
        /// Which values have a bit in groups that keep them so.
        near: ?distinct.Near = null,
    };

    /// `apart`: the totals have a record of their own, for a loop that knows a row's group without its key.
    /// When `answers` is empty, each total produces one `.itself` answer in order.
    pub fn init(a: Allocator, keys: c.Schema, totals: []const c.Total, answers: []const c.Answer, apart: bool) !Layout {
        var words: [record_count]usize = @splat(0);
        words[0] = 1;
        const hashed = keys.len == 1 and rows.saidByHash(keys[0].lane());
        const key_list = try a.alloc(Key, keys.len);
        errdefer a.free(key_list);
        for (key_list, keys) |*key, field| {
            key.* = .{ .lane = field.lane(), .in = .{ .record = 0, .at = if (hashed) 0 else words[0] } };
            if (!hashed) words[0] += wordsOf(key.lane);
        }
        const prefix = words[0];
        const total_list = try a.alloc(Total, totals.len);
        errdefer a.free(total_list);
        const record: u1 = @intFromBool(apart);
        var any_distinct = false;
        var hll_count: usize = 0;
        for (total_list, totals) |*kept, total| {
            kept.* = .{ .keep = total.keep, .in = .{ .record = record, .at = words[record] } };
            words[record] += switch (total.keep) {
                inline else => |keep| wordsIn(totals_of.Of(keep)),
            };
            switch (total.keep) {
                .hll_bool, .hll_w32, .hll_w64, .hll_u64, .hll_ts_ms, .hll_w128, .hll_f32, .hll_f64, .hll_bytes => hll_count += 1,
                else => {},
            }
            if (total.distinct != null) any_distinct = true;
        }
        const nothing = try a.alloc(u64, words[0] + words[1]);
        errdefer a.free(nothing);
        @memset(nothing, 0);
        for (total_list) |own| switch (own.keep) {
            inline else => |keep| {
                const none: *totals_of.Of(keep) = @ptrCast(&nothing[own.in.record * words[0] + own.in.at]);
                none.* = .{};
            },
        };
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

        var quantile_count: usize = 0;
        for (answer_list) |ans| if (ans.as == .quantile) {
            quantile_count += 1;
        };
        const quantile_index: []const ?usize = if (quantile_count == 0) &.{} else blk: {
            const idx = try a.alloc(?usize, answer_list.len);
            @memset(idx, null);
            var next: usize = 0;
            for (answer_list, idx) |ans, *slot| if (ans.as == .quantile) {
                slot.* = next;
                next += 1;
            };
            break :blk idx;
        };
        errdefer if (quantile_index.len > 0) a.free(quantile_index);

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

        const plain: Layout = .{
            .keys = key_list,
            .totals = total_list,
            .answers = answer_list,
            .hll_count = hll_count,
            .joined_count = joined_count,
            .joined_index = joined_index,
            .quantile_count = quantile_count,
            .quantile_index = quantile_index,
            .dec_sum_count = dec_sum_count,
            .dec_sum_index = dec_sum_index,
            .words = words,
            .prefix = prefix,
            .hashed = hashed,
            .null_words = (keys.len + 63) / 64,
            .nothing = nothing,
        };
        if (!any_distinct) return plain;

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
        var with_sets = plain;
        with_sets.distinct = try specs.toOwnedSlice(a);
        with_sets.total_distinct = total_distinct;
        return with_sets;
    }

    /// Without remap the ledger must fit both copies of a growing record. In the fixed attempt spread the
    /// totals over smaller records, keeping their order so the initial values in 'nothing' stay the same.
    pub fn balance(layout: *Layout) void {
        const target = (layout.nothing.len + record_count - 1) / record_count;
        var words: [record_count]usize = @splat(0);
        var record: usize = 0;
        var start: usize = 0;
        for (layout.totals) |*total| {
            const at = total.in.at + total.in.record * layout.words[0];
            if (at - start >= target and record + 1 < record_count) {
                words[record] = at - start;
                start = at;
                record += 1;
            }
            total.in = .{ .record = @intCast(record), .at = at - start };
        }
        words[record] = layout.nothing.len - start;
        layout.words = words;
    }

    /// From now on these keys alone tell the groups apart. Whoever hashes a key has to go by the same ones.
    pub fn onlyBy(layout: *Layout, enough: []const u32) void {
        for (layout.keys) |*key| key.follows = true;
        for (enough) |key| layout.keys[key].follows = false;
    }

    pub fn isDistinct(layout: *const Layout, which: usize) bool {
        return layout.total_distinct.len > 0 and layout.total_distinct[which] != null;
    }

    /// Whether there are groups for which this answer is too large for its type.
    pub fn canFail(layout: *const Layout, answer: c.Answer) bool {
        return answer.as == .dec_mean or (answer.as == .itself and layout.totals[answer.of].keep == .wide);
    }

    /// Whether something is left to do with a group once no more rows come, which is what `Part.finish` does.
    pub fn hasLast(layout: *const Layout) bool {
        for (layout.answers) |answer| switch (answer.as) {
            .joined, .quantile, .dec_sum_bytes => return true,
            .itself, .mean, .dec_mean, .double_sum, .wide_count, .counted, .var_samp, .var_pop, .stddev_samp, .stddev_pop => {},
        };
        return for (layout.totals) |own| switch (own.keep) {
            inline else => |keep| if (@hasDecl(totals_of.Of(keep), "finish")) break true,
        } else false;
    }

    /// The most that a group takes, but for texts.
    pub fn mostBytes(layout: *const Layout) usize {
        const words = layout.nothing.len + layout.null_words;
        const slots = 2; // of half a word, and right after there are twice as many
        return (words + slots) * @sizeOf(u64) + if (layout.positions) @as(usize, @sizeOf(c.Position)) else 0;
    }

    pub fn deinit(layout: Layout, a: Allocator) void {
        a.free(layout.keys);
        a.free(layout.totals);
        a.free(layout.answers);
        if (layout.joined_index.len > 0) a.free(layout.joined_index);
        if (layout.quantile_index.len > 0) a.free(layout.quantile_index);
        if (layout.dec_sum_index.len > 0) a.free(layout.dec_sum_index);
        for (layout.distinct) |spec| a.free(spec.totals);
        a.free(layout.distinct);
        a.free(layout.total_distinct);
        a.free(layout.nothing);
    }

    /// How many words a value takes.
    pub fn wordsOf(lane: c.Lane) usize {
        return switch (lane) {
            .boolean, .int, .double, .bytes => 1,
            .wide => 2,
        };
    }

    fn wordsIn(comptime T: type) usize {
        comptime std.debug.assert(@alignOf(T) <= @alignOf(u64) and @sizeOf(T) % @sizeOf(u64) == 0);
        return @sizeOf(T) / @sizeOf(u64);
    }
};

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

/// Groups that no row looks for any more, share by share.
pub const Aside = struct {
    part: Part,
    /// Whose memory the records and all other lists are in. What is a group's alone, and the texts, came with them.
    room: Allocator,
    /// By share, its first group, and at the end how many there are.
    first: []u32,
    /// How many bytes their totals have that aren't in the records.
    apart: usize,

    /// How many bytes they take, with their texts.
    pub fn size(aside: *const Aside) usize {
        const part = &aside.part;
        const each: usize = if (part.layout.positions) @sizeOf(c.Position) else 0;
        const words = part.nulls.items.len + part.len() * part.layout.nothing.len + aside.first.len / 2;
        return words * @sizeOf(u64) + part.len() * each + part.texts.bytes + aside.apart;
    }

    /// And how many they would take as groups that rows can look for.
    pub fn asGroups(aside: *const Aside) usize {
        return aside.part.len() *| aside.part.layout.mostBytes() +| aside.part.texts.bytes +| aside.apart;
    }

    pub fn deinit(aside: *Aside) void {
        aside.part.freeTotals();
        aside.part.texts.deinit(aside.part.a);
        freeLists(&aside.part, aside.room);
        aside.room.free(aside.first);
        aside.* = undefined;
    }

    fn freeLists(part: *Part, room: Allocator) void {
        for (&part.records) |*list| list.deinit(room);
        part.nulls.deinit(room);
        part.positions.deinit(room);
    }
};

/// A hash table of groups.
pub const Part = struct {
    a: Allocator,
    /// The same for all parts of a step, and theirs to read only.
    layout: *const Layout,
    /// By hash, whose first bits say where to begin: the group's number, counted from one, and above it as many of the
    /// hash's last bits as there is room for. Zero where there is none. So groups whose hashes begin alike are close to
    /// each other here.
    slots: []u32 = &.{},
    /// Only groups from this one on are in the slots. With `most` of these there have to be more slots before the next.
    base: usize = 0,
    most: usize = 0,
    /// So many bits at the beginning are the same in all hashes.
    skip: u6 = 0,
    /// How many groups there are.
    n: usize = 0,
    /// By group: its records, as the layout has them.
    records: [record_count]std.ArrayList(u64) = @splat(.empty),
    /// By group: a bit for each key that is NULL. Empty as long as none is, and then nobody needs to look.
    nulls: std.ArrayList(u64) = .empty,
    /// The text keys, unless it `borrows` them from someone who keeps them for as long, and the long texts of extremes.
    texts: Texts = .{},
    borrows: bool = false,
    /// Of each group's first row, if the layout says so.
    positions: std.ArrayList(c.Position) = .empty,
    /// The last of them. Rows that come after it begin no group that is there.
    latest: c.Position = .{ .segment = 0, .row = 0 },
    /// The groups by the piece of the input they begin in, and where each piece's begin here: see `Parts.deal`.
    sorted: []u32 = &.{},
    first: []u32 = &.{},
    /// Extra heap bytes held by variable-length totals (e.g. `text_list`), so `size()` triggers handover early.
    extra_bytes: usize = 0,
    /// Materialized `string_agg` outputs indexed by `joined_idx * part.len() + group`, built once in `finish`.
    joined: []?[]u8 = &.{},
    /// Materialized `median`/`quantile_cont` outputs indexed by `quantile_idx * part.len() + group`, built in `finish`.
    quantiles: []?f64 = &.{},
    /// Portable 24-byte signed LE two's-complement `i192` sums for `.dec_sum_bytes` answers, built in `finish`.
    dec_sums: [][24]u8 = &.{},
    /// By `Layout.distinct`, the values of the groups whose rows come now. None if they are kept somewhere else.
    seen: []distinct.Seen = &.{},
    /// By the same, the values that some groups had as bits before their other rows came. None if there are no such.
    bits: []distinct.ByGroup = &.{},

    /// Slot probes counted across `lookUp` and `findRow` in tests only.
    pub var test_probes: if (builtin.is_test) std.atomic.Value(u64) else void = if (builtin.is_test) .init(0) else {};

    pub fn resetTestProbes() void {
        if (comptime builtin.is_test) test_probes.store(0, .monotonic);
    }

    pub fn testProbes() u64 {
        return if (comptime builtin.is_test) test_probes.load(.monotonic) else 0;
    }

    const ProbeCounter = if (builtin.is_test) struct {
        n: u64 = 0,
        inline fn add(self: *@This()) void {
            self.n += 1;
        }
        inline fn flush(self: *const @This()) void {
            _ = Part.test_probes.fetchAdd(self.n, .monotonic);
        }
    } else struct {
        inline fn add(_: *@This()) void {}
        inline fn flush(_: *const @This()) void {}
    };

    pub fn init(a: Allocator, layout: *const Layout) Part {
        return .{ .a = a, .layout = layout };
    }

    pub fn deinit(part: *Part) void {
        const a = part.a;
        part.freeTotals();
        for (part.joined) |maybe_s| if (maybe_s) |s| if (s.len > 0) a.free(s);
        if (part.joined.len > 0) a.free(part.joined);
        if (part.quantiles.len > 0) a.free(part.quantiles);
        if (part.dec_sums.len > 0) a.free(part.dec_sums);
        a.free(part.slots);
        for (&part.records) |*list| list.deinit(a);
        part.nulls.deinit(a);
        part.texts.deinit(a);
        part.positions.deinit(a);
        a.free(part.sorted);
        a.free(part.first);
        part.dropSeen();
        part.dropBits();
        part.* = .init(a, part.layout);
    }

    /// Make room for other groups in the memory of these.
    pub fn clear(part: *Part) void {
        part.freeTotals();
        // One share can have far more groups than the others. Then this would be most of the work for all after it.
        if (part.n * 16 < part.slots.len) part.dropSlots();
        part.texts.deinit(part.a);
        part.dropBits();
        part.forget();
    }

    /// Have no groups any more. What theirs is alone, someone else has got or freed.
    fn forget(part: *Part) void {
        @memset(part.slots, 0);
        part.base = 0;
        for (&part.records) |*list| list.clearRetainingCapacity();
        part.nulls.clearRetainingCapacity();
        part.positions.clearRetainingCapacity();
        part.latest = .{ .segment = 0, .row = 0 };
        part.extra_bytes = 0;
        part.n = 0;
    }

    /// Move all groups out into memory of `a`, sorted by which of the `shares` they belong to. Others can then come into
    /// the memory of these, which is likely still in a cache. They may take about `room` bytes, so slots that would fill
    /// most of that go too: they are from when there was more, and would have to be emptied again for hardly any groups.
    pub fn setAside(part: *Part, a: Allocator, shares: usize, room: usize) !Aside {
        const layout = part.layout;
        const first = try a.alloc(u32, shares + 1);
        errdefer a.free(first);
        var out: Part = .init(part.a, layout);
        errdefer Aside.freeLists(&out, a); // it has no group until nothing can fail any more
        const all = part.len();
        const any_null = part.nulls.items.len > 0;
        // Others don't come to them, so they take no more than they need.
        for (&out.records, layout.words) |*list, words| try list.ensureTotalCapacityPrecise(a, all * words);
        for (&out.records, layout.words) |*list, words| list.items.len = all * words;
        if (any_null) {
            try out.nulls.ensureTotalCapacityPrecise(a, part.nulls.items.len);
            out.nulls.appendNTimesAssumeCapacity(0, part.nulls.items.len);
        }
        if (layout.positions) {
            try out.positions.ensureTotalCapacityPrecise(a, all);
            out.positions.items.len = all;
        }

        @memset(first, 0);
        for (0..all) |group| first[shareOf(part.hashOf(group), shares) + 1] += 1;
        for (first[1..], first[0..shares]) |*end, before| end.* += before;
        for (0..all) |group| {
            // Each share's beginning moves up to its end.
            const place = &first[shareOf(part.hashOf(group), shares)];
            const to = place.*;
            place.* += 1;
            for (&out.records, &part.records, layout.words) |*theirs, *own, words| {
                for (theirs.items[to * words ..][0..words], own.items[group * words ..][0..words]) |*x, y| x.* = y;
            }
            if (layout.positions) out.positions.items[to] = part.positions.items[group];
            if (any_null) for (0..layout.null_words) |word| out.addNulls(to, word, part.nullsOf(group, word));
        }
        std.mem.copyBackwards(u32, first[1..], first[0..shares]);
        first[0] = 0;
        out.n = all;
        std.mem.swap(Texts, &out.texts, &part.texts);
        if (part.slots.len * @sizeOf(u32) > room / 4 * 3) part.dropSlots();
        part.forget();
        return .{ .part = out, .room = a, .first = first, .apart = out.apart() };
    }

    fn freeTotals(part: *Part) void {
        for (part.layout.totals, 0..) |own, which| switch (own.keep) {
            inline else => |keep| if (@hasDecl(totals_of.Of(keep), "deinit")) {
                for (0..part.len()) |group| part.total(keep, which, group).deinit(part.a);
            },
        };
    }

    /// This group goes, and the last one takes its place. Only for a part without slots, NULLs and texts.
    pub fn drop(part: *Part, group: usize) void {
        std.debug.assert(part.slots.len == 0 and part.nulls.items.len == 0 and part.layout.hashed);
        for (part.layout.totals, 0..) |own, which| switch (own.keep) {
            inline else => |keep| if (@hasDecl(totals_of.Of(keep), "deinit")) part.total(keep, which, group).deinit(part.a),
        };
        part.n -= 1;
        for (&part.records, part.layout.words) |*list, words| {
            const last = part.n * words;
            if (group < part.n) @memcpy(list.items[group * words ..][0..words], list.items[last..][0..words]);
            list.items.len = last;
        }
        if (part.layout.positions) _ = part.positions.swapRemove(group);
    }

    /// The groups from `left` on go, and the room that they took. For the same parts as `drop`.
    pub fn dropFrom(part: *Part, left: usize) void {
        while (part.n > left) part.drop(part.n - 1);
        for (&part.records) |*list| list.shrinkAndFree(part.a, list.items.len);
        part.positions.shrinkAndFree(part.a, part.positions.items.len);
    }

    fn apart(part: *const Part) usize {
        var all: usize = 0;
        for (part.layout.totals, 0..) |own, which| switch (own.keep) {
            inline else => |keep| if (@hasDecl(totals_of.Of(keep), "apart")) {
                for (0..part.len()) |group| all += part.total(keep, which, group).apart();
            },
        };
        return all;
    }

    pub fn len(part: *const Part) usize {
        return part.n;
    }

    /// Where the first row of a group stands, or the first of all if nobody wants to know.
    pub fn startOf(part: *const Part, group: usize) c.Position {
        return if (part.layout.positions) part.positions.items[group] else .{ .segment = 0, .row = 0 };
    }

    /// No row will ask for its group any more.
    pub fn dropSlots(part: *Part) void {
        part.a.free(part.slots);
        part.slots = &.{};
        part.most = 0;
    }

    pub inline fn hashOf(part: *const Part, group: usize) u64 {
        return part.records[0].items[group * part.layout.words[0]];
    }

    /// The slots, for a loop over them.
    const Index = struct {
        slots: []u32,
        skip: u6,
        /// So many bits of a slot are for a group's number. The more there are of them, the fewer are left for its hash.
        bits: u6,

        inline fn first(all: Index, hash: u64) usize {
            return @intCast(@as(u128, hash << all.skip) * all.slots.len >> 64);
        }
        inline fn after(all: Index, slot: usize) usize {
            return if (slot + 1 == all.slots.len) 0 else slot + 1;
        }
        /// Whether the hash of a slot's group may be this one.
        inline fn like(all: Index, entry: u32, hash: u64) bool {
            return @as(u64, entry ^ all.entryOf(hash, 0)) >> all.bits == 0;
        }
        inline fn entryOf(all: Index, hash: u64, number: u32) u32 {
            return @as(u32, @truncate(hash << all.bits)) | number;
        }
        inline fn numberOf(all: Index, entry: u32) u32 {
            return entry & @as(u32, @truncate((@as(u64, 1) << all.bits) - 1));
        }
    };

    inline fn index(part: *const Part) Index {
        return .{ .slots = part.slots, .skip = part.skip, .bits = @intCast(std.math.log2_int(usize, part.most | 1) + 1) };
    }

    /// About how much memory the rows go to, all over it.
    pub fn size(part: *const Part) usize {
        return part.slots.len * @sizeOf(u32) + part.len() * part.each() + part.extra_bytes;
    }

    /// And how much it will be with so many groups, no fewer than there are, if the next ones are like these. Right
    /// after the slots have grown they are more for each group than they will be.
    pub fn sizeWith(part: *const Part, groups: usize) usize {
        const all = part.slotsFor(groups) catch return std.math.maxInt(usize);
        const slots = if (groups <= part.most) part.slots.len else all.slots;
        const extra = @as(u128, part.extra_bytes) * groups / @max(1, part.len());
        return slots *| @sizeOf(u32) +| groups *| part.each() +| std.math.lossyCast(usize, extra);
    }

    fn each(part: *const Part) usize {
        return part.layout.nothing.len * @sizeOf(u64) + part.layout.hll_count * hll.registers;
    }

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
        // Most rows have a group that is there, in the first place where their hash fits. So that is looked at for all
        // of them, one step after the other, and only what is left goes the long way.
        part.lookUp(keys, some, hashes, groups, found);
        const latest = part.latest;
        if (std.mem.indexOfScalar(bool, found, false) != null)
            try part.findLeft(keys, input, lanes, hashes, groups, found);
        try part.beginBy(input, lanes, groups, latest);
    }

    /// The groups of those that weren't `found`.
    fn findLeft(
        part: *Part,
        keys: []const c.Column,
        input: c.Tile,
        lanes: []const u32,
        hashes: []const u64,
        groups: []u32,
        found: []const bool,
    ) !void {
        var lane_room: [rows.block]u32 = undefined;
        var hash_room: [rows.block]u64 = undefined;
        var n: usize = 0;
        for (lanes, hashes, found) |lane, hash, known| {
            lane_room[n] = lane;
            hash_room[n] = hash;
            n += @intFromBool(!known);
        }
        var room: [rows.block]u32 = undefined;
        const left: rows.Lanes = .of(lane_room[0..n]);
        try part.makeRoom(n);
        try part.findRows(part.write(keys, left, hash_room[0..n]), room[0..n]);
        for (room[0..n], left.each) |group, lane| part.hasRowAt(group, try input.position(lane));
        var next: usize = 0;
        for (groups, found) |*group, known| if (!known) {
            group.* = room[next];
            next += 1;
        };
    }

    /// The group of the row in one lane of `keys`, which stands at `at`.
    pub fn findOne(part: *Part, keys: []const c.Column, lane: u32, hash: u64, at: c.Position) !u32 {
        const lanes = [1]u32{lane};
        var group: [1]u32 = undefined;
        try part.makeRoom(1);
        try part.findRows(part.write(keys, .of(&lanes), &.{hash}), &group);
        part.hasRowAt(group[0], at);
        return group[0];
    }

    /// These groups have rows of `input` in these lanes. Those that didn't begin with one of these had begun by `latest`.
    pub fn beginBy(part: *Part, input: c.Tile, lanes: []const u32, groups: []const u32, latest: c.Position) !void {
        if (!part.layout.positions or lanes.len == 0) return;
        if (input.positions.len == 0 and !(try input.position(lanes[0])).before(latest)) return;
        for (lanes, groups) |lane, group| part.beginsBy(group, try input.position(lane));
    }

    /// The groups of those rows that have one in the first place where their hash fits, which is nearly all that have
    /// one, and which rows these are.
    pub fn lookUp(
        part: *const Part,
        keys: []const c.Column,
        some: rows.Lanes,
        hashes: []const u64,
        groups: []u32,
        found: []bool,
    ) void {
        const lanes = some.each;
        @memset(found, false);
        // There are no slots after a refusal, and no groups if the first one was refused.
        if (part.slots.len > 0 and part.len() > 0) {
            const slots = part.index();
            const before = @as(u32, @intCast(part.base)) -% 1;
            const records = part.records[0].items.ptr;
            const words = part.layout.words[0];
            var probes: ProbeCounter = .{};
            for (hashes, groups, found) |hash, *group, *known| {
                var slot = slots.first(hash);
                var entry = slots.slots[slot];
                probes.add();
                while (entry != 0 and !slots.like(entry, hash)) {
                    slot = slots.after(slot);
                    entry = slots.slots[slot];
                    probes.add();
                }
                known.* = entry != 0;
                group.* = if (entry != 0) before +% slots.numberOf(entry) else 0;
                // By the time that all have their slot, the first ones have their record.
                @prefetch(records + group.* * words, .{});
            }
            probes.flush();
            if (part.layout.hashed) {
                part.compareHashes(keys[0].valid, lanes, hashes, groups, found);
            } else for (part.layout.keys, keys, 0..) |key, column, i| if (!key.follows) switch (key.lane) {
                inline else => |lane| if (part.nulls.items.len > 0 or column.valid.len > 0)
                    part.compare(lane, true, i, column, some, groups, found)
                else
                    part.compare(lane, false, i, column, some, groups, found),
            };
        }
    }

    /// Whether each of these rows has a group that is there. Unlike `lookUp`, this finds it wherever it is.
    pub fn hasAll(part: *Part, keys: []const c.Column, some: rows.Lanes, hashes: []const u64) !bool {
        if (part.slots.len == 0) return false;
        var group_room: [rows.block]u32 = undefined;
        var found_room: [rows.block]bool = undefined;
        const found = found_room[0..hashes.len];
        part.lookUp(keys, some, hashes, group_room[0..hashes.len], found);
        for (some.each, hashes, found) |lane, hash, known| {
            if (known) continue;
            try part.makeRecords(1);
            const row = part.write(keys, .of(&.{lane}), &.{hash});
            const there = switch (part.mindsNulls(row)) {
                inline else => |nulls| part.isThere(nulls, row),
            };
            if (!there) return false;
        }
        return true;
    }

    /// Whether the only one of `some` has a group.
    fn isThere(part: *const Part, comptime nulls: bool, some: Written) bool {
        const slots = part.index();
        const before = @as(u32, @intCast(part.base)) -% 1;
        const row = some.row(0);
        var slot = slots.first(row[0]);
        while (true) : (slot = slots.after(slot)) {
            const entry = slots.slots[slot];
            if (entry == 0) return false;
            if (slots.like(entry, row[0]) and part.hasRow(nulls, false, some, 0, row, before +% slots.numberOf(entry))) return true;
        }
    }

    /// Take back what was `found` wherever the only key, which the hash says, is another in that group.
    fn compareHashes(
        part: *const Part,
        valid: []const u64,
        lanes: []const u32,
        hashes: []const u64,
        groups: []const u32,
        found: []bool,
    ) void {
        const own = part.field(.{ .record = 0, .at = 0 });
        for (hashes, groups, found) |hash, group, *known| known.* = known.* and own.in(group)[0] == hash;
        if (valid.len == 0 and part.nulls.items.len == 0) return;
        for (lanes, groups, found) |lane, group, *known| {
            known.* = known.* and c.isSet(valid, lane) != part.isNull(0, group);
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
        // How long a text is says how it's compared, so the processor can't go on to the next row before it is there.
        if (lane == .bytes) for (groups) |group| text_word.fetch(cells.in(group)[0]);
        switch (Block(rows.Of(lane)).of(column, lanes)) {
            inline else => |from| for (groups, found, 0..) |group, *known, i| {
                const null_there = nulls and part.isNull(key, group);
                const same = if (from.at(i)) |x| !null_there and holds(lane, cells.in(group), x) else null_there;
                known.* = known.* and same;
            },
        }
    }

    /// A group for each of these rows, whose keys are all different and none of a group that is there. As long as no
    /// row looks for a group by its keys, there are no slots.
    pub fn addNew(part: *Part, keys: []const c.Column, input: c.Tile, lanes: []const u32, hashes: []const u64) !void {
        const first = part.len();
        if (part.slots.len > 0) try part.makeRoom(lanes.len) else try part.makeRecords(lanes.len);
        const new = part.write(keys, .of(lanes), hashes);
        if (part.slots.len > 0) {
            var room: [rows.block]u32 = undefined;
            try part.findRows(new, room[0..lanes.len]);
        } else switch (part.mindsNulls(new)) {
            inline else => |nulls| for (0..lanes.len) |i| try part.addRow(nulls, new, i, new.row(i)),
        }
        for (lanes, first..) |lane, group| part.hasRowAt(group, try input.position(lane));
    }

    /// Rows of a tile whose hashes and keys stand behind the groups, as in the records of those: each where its group
    /// comes to be if it and all before it make one. Those that do only move down to where the next one belongs.
    const Written = struct {
        first: [*]const u64,
        words: usize,
        keys: []const c.Column,
        lanes: []const u32,
        absent: bool,

        /// Whether all rows are still there once a group has been made.
        const stay = false;

        inline fn row(some: Written, i: usize) [*]const u64 {
            return some.first + i * some.words;
        }
        fn nulls(some: Written, i: usize, word: usize) u64 {
            if (!some.absent) return 0;
            var bits: u64 = 0;
            for (some.keys[word * 64 ..][0..@min(64, some.keys.len - word * 64)], 0..) |key, n|
                bits |= @as(u64, @intFromBool(!c.isSet(key.valid, some.lanes[i]))) << @intCast(n);
            return bits;
        }
    };

    /// There is room for all of them. They are lent until the next change, and long texts as long as `keys`.
    fn write(part: *Part, keys: []const c.Column, lanes: rows.Lanes, hashes: []const u64) Written {
        const layout = part.layout;
        const words = layout.words[0];
        const free = part.records[0].unusedCapacitySlice()[0 .. hashes.len * words];
        for (hashes, 0..) |hash, i| free[i * words] = hash;
        var absent = false;
        for (keys) |key| absent = absent or key.valid.len > 0;
        if (!layout.hashed) for (layout.keys, keys) |own, key| switch (own.lane) {
            inline else => |lane| switch (Block(rows.Of(lane)).of(key, lanes)) {
                inline else => |from| for (lanes.each, 0..) |at, i| {
                    const cell = free[i * words + own.in.at ..].ptr;
                    if (lane == .bytes) {
                        cell[0] = if (from.at(i)) |text| text_word.lent(text, key, at) else 0;
                    } else writeKey(lane, cell, from.at(i) orelse std.mem.zeroes(rows.Of(lane)));
                },
            },
        };
        return .{ .first = free.ptr, .words = words, .keys = keys, .lanes = lanes.each, .absent = absent };
    }

    /// Of equal keys with several forms all rows have the same.
    pub inline fn writeKey(comptime lane: c.Lane, cell: [*]u64, x: rows.Of(lane)) void {
        switch (lane) {
            .boolean => cell[0] = @intFromBool(x),
            .int => cell[0] = @bitCast(x),
            .double => cell[0] = rows.canonDoubleBits(x),
            .wide => {
                cell[0] = @truncate(@as(u128, @bitCast(x)));
                cell[1] = @truncate(@as(u128, @bitCast(x)) >> 64);
            },
            .bytes => comptime unreachable, // what its word says has to stay where it is
        }
    }

    /// No row looks for any of these groups again, so from here on the slots are for the next ones alone. That is so if
    /// what comes was sorted by its hashes: groups of different ranges differ, and a table for one range is small.
    pub fn beginRange(part: *Part) void {
        if ((part.len() - part.base) * 16 < part.slots.len) part.dropSlots() else @memset(part.slots, 0);
        part.base = part.len();
    }

    /// About so many groups come, sorted by their hashes. Slots for only those that are there would be full where the
    /// next ones belong, although not in other places.
    pub fn expect(part: *Part, groups: usize) !void {
        const all = part.len() - part.base + groups;
        if (all > part.most) try part.grow(all);
    }

    /// All rows of some groups come now, about so many. So their DISTINCT calls count a value as soon as it's new.
    /// `most`: how many bytes their tables may begin with.
    pub fn expectValues(part: *Part, coming: usize, most: usize) !void {
        const all = part.layout.distinct;
        if (part.seen.len == 0) {
            part.seen = try part.a.alloc(distinct.Seen, all.len);
            @memset(part.seen, .{});
        }
        for (part.seen, all) |*seen, spec| switch (spec.lane) {
            inline else => |lane| try seen.begin(lane, part.a, coming, most / all.len),
        };
    }

    fn haveBits(part: *Part) !void {
        if (part.bits.len > 0) return;
        part.bits = try part.a.alloc(distinct.ByGroup, part.layout.distinct.len);
        @memset(part.bits, .{});
    }

    /// Where the bits of a group are for one DISTINCT argument: `ByGroup.get`.
    pub fn bitsOf(part: *Part, which: usize, group: usize, room: *distinct.Room, must: bool) !?[*]u64 {
        try part.haveBits();
        return part.bits[which].get(part.a, group, part.layout.distinct[which].near.?.words(), room, must);
    }

    /// These groups are called here what they are there, and none has any bits here.
    pub fn giveBits(part: *Part, which: usize, all: *distinct.ByGroup) !void {
        try part.haveBits();
        std.debug.assert(part.bits[which].list.items.len == 0);
        std.mem.swap(distinct.ByGroup, &part.bits[which], all);
    }

    /// A worker's `group` has had the values of these bits, and is called `here` in this one.
    pub fn takeBits(part: *Part, which: usize, here: usize, words: []const u64, room: *distinct.Room) !void {
        distinct.unite((try part.bitsOf(which, here, room, true)).?, words);
    }

    fn dropBits(part: *Part) void {
        for (part.bits, part.layout.distinct[0..part.bits.len]) |*by, spec| if (spec.near) |near| by.deinit(part.a, near);
        part.a.free(part.bits);
        part.bits = &.{};
    }

    /// Whether the group has a bit for this value.
    pub inline fn hasBit(part: *const Part, which: usize, group: usize, x: i64) bool {
        if (part.bits.len == 0) return false;
        const words = part.bits[which].of(group) orelse return false;
        return part.layout.distinct[which].near.?.has(words, x);
    }

    /// All bits are here, so their values go to the totals.
    pub fn addBits(part: *Part) !void {
        for (part.bits, part.layout.distinct[0..part.bits.len]) |*by, spec| {
            const near = spec.near orelse continue;
            const only_counts = for (spec.totals) |of| {
                if (part.layout.totals[of].keep != .count) break false;
            } else true;
            for (by.list.items, 0..) |some, group| {
                const words = (some orelse continue)[0..near.words()];
                if (only_counts) {
                    var n: u64 = 0;
                    for (words) |word| n += @popCount(word);
                    for (spec.totals) |of| part.total(.count, of, group).n += n;
                } else try part.foldBits(spec, near, group, words);
            }
        }
    }

    fn foldBits(part: *Part, spec: Layout.Distinct, near: distinct.Near, group: usize, words: []const u64) !void {
        const key = part.hashOf(group);
        const groups: [rows.block]u32 = @splat(@intCast(group));
        var hashes: [rows.block]u64 = undefined;
        var rests: [rows.block]void = undefined;
        var n: usize = 0;
        for (words, 0..) |word, at| {
            if (n + 64 > rows.block) {
                try part.foldDistinct(.int, spec, groups[0..n], hashes[0..n], rests[0..n]);
                n = 0;
            }
            var left = word;
            while (left != 0) : (left &= left - 1) {
                hashes[n] = distinct.hashed(.int, near.valueAt(at, @intCast(@ctz(left))), key, 0).hash;
                n += 1;
            }
        }
        try part.foldDistinct(.int, spec, groups[0..n], hashes[0..n], rests[0..n]);
    }

    fn dropSeen(part: *Part) void {
        for (part.seen) |*seen| seen.deinit(part.a);
        part.a.free(part.seen);
        part.seen = &.{};
    }

    /// About so many groups there will be in all. Their records then have their place at once, and need not move again and
    /// again while they grow. That is in large pages if there are any: whoever reads groups in another order than they lie
    /// here would otherwise look for the page of nearly every one. `parts`: so many will ask for as much. There have to be
    /// enough large pages for all of them: for the first one that gets none, the system moves others' memory to make some,
    /// and meanwhile no worker gets any at all.
    ///
    /// How many come is a guess, and no query may fail by that. So nothing is taken for them if all that ask would have
    /// more than a quarter of `room`, which is what they may take together. Then the records grow with the groups.
    pub fn expectRecords(part: *Part, groups: usize, parts: usize, room: usize) !void {
        const layout = part.layout;
        if (layout.least or groups <= part.len()) return;
        var bytes: usize = if (layout.positions) groups *| @sizeOf(c.Position) else 0;
        for (layout.words) |words| bytes +|= groups *| words *| @sizeOf(u64);
        if (bytes *| parts > room / 4) return;
        const advise = bytes >= 2 * huge_pages.huge_page_size and huge_pages.worthAdvising(bytes * parts);
        for (&part.records, layout.words) |*list, words| {
            if (words == 0) continue;
            try list.ensureTotalCapacityPrecise(part.a, groups * words);
        }
        if (layout.positions) try part.positions.ensureTotalCapacityPrecise(part.a, groups);
        // Small pages come one at a time, as they are written. To ask for many at once takes less of the processor, but
        // the system gives them under the lock that every block taken or given back needs too, and with 16 workers up to
        // half of them stood there.
        if (advise) for (part.blocks()) |block| huge_pages.adviseBlock(block);
    }

    /// Where its groups lie, but for what each has apart.
    pub fn blocks(part: *const Part) [record_count + 1][]u8 {
        var out: [record_count + 1][]u8 = undefined;
        for (out[0..record_count], part.records) |*block, list| block.* = std.mem.sliceAsBytes(list.allocatedSlice());
        out[record_count] = std.mem.sliceAsBytes(part.positions.allocatedSlice());
        return out;
    }

    /// Rows will look for these groups by their keys.
    pub fn needSlots(part: *Part) !void {
        if (part.slots.len == 0 and part.len() > 0) try part.grow(part.len());
    }

    /// Whether a key that isn't NULL is this one. Zeros of both signs are one key, and so are all NaNs.
    inline fn holds(comptime lane: c.Lane, cell: [*]const u64, x: rows.Of(lane)) bool {
        return switch (lane) {
            .boolean => cell[0] == @intFromBool(x),
            .int => cell[0] == @as(u64, @bitCast(x)),
            .double => cell[0] == rows.canonDoubleBits(x),
            .wide => @as(u128, cell[1]) << 64 | cell[0] == @as(u128, @bitCast(x)),
            .bytes => text_word.is(cell[0], x),
        };
    }

    inline fn isNull(part: *const Part, key: usize, group: usize) bool {
        return part.nulls.items.len > 0 and c.isSet(part.nulls.items, group * part.layout.keys.len + key);
    }

    /// Which of a group's keys are NULL, up to 64 of them in one word.
    fn nullsOf(part: *const Part, group: usize, word: usize) u64 {
        const all = part.nulls.items;
        if (all.len == 0) return 0;
        const keys = part.layout.keys.len;
        const at = group * keys + word * 64;
        const n = @min(keys - word * 64, 64);
        const bit: u6 = @intCast(at % 64);
        var bits = all[at / 64] >> bit;
        if (bit + n > 64) bits |= all[at / 64 + 1] << @intCast(64 - @as(usize, bit));
        return bits & @as(u64, std.math.maxInt(u64)) >> @intCast(64 - n);
    }

    /// Say it of a group of which nobody has said anything yet.
    fn addNulls(part: *Part, group: usize, word: usize, bits: u64) void {
        if (bits == 0) return;
        const all = part.nulls.items;
        const at = group * part.layout.keys.len + word * 64;
        const bit: u6 = @intCast(at % 64);
        all[at / 64] |= bits << bit;
        const above = if (bit == 0) 0 else bits >> @intCast(64 - @as(usize, bit));
        if (above != 0) all[at / 64 + 1] |= above;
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

    /// Have bits for so many groups. All those before the first NULL have none.
    fn makeNulls(part: *Part, groups: usize) !void {
        const have = part.nulls.items.len;
        const want = std.math.divCeil(usize, groups * part.layout.keys.len, 64) catch unreachable;
        if (want <= have) return;
        try part.lengthen(&part.nulls, want - have);
        part.nulls.appendNTimesAssumeCapacity(0, want - have);
    }

    /// Room for so many more in one of its lists. It gets half as much again as it needs, so that it seldom has to
    /// move, or hardly more than that if memory is short.
    fn lengthen(part: *const Part, list: anytype, more: usize) !void {
        if (!part.layout.least) return list.ensureUnusedCapacity(part.a, more);
        if (list.capacity - list.items.len >= more) return;
        try list.ensureTotalCapacityPrecise(part.a, list.items.len + list.items.len / 16 + more);
    }

    /// Add rows that have waited in lists, each of which begins as its group's record does. `sets` gets the values of DISTINCT calls. It is void if all rows of these
    /// groups come one after the other, as `expectValues` was told.
    pub fn takeRows(part: *Part, form: *const lists.Form, waiting: lists.Some, sets: anytype) !void {
        var from: usize = 0;
        while (from < waiting.len) : (from += rows.block) {
            const some = waiting.part(from, @min(rows.block, waiting.len - from));
            var room: [rows.block]u32 = undefined;
            const groups = room[0..some.len];
            try part.makeRoom(some.len);
            try part.findRows(some, groups);
            if (form.position) |at| for (groups, 0..) |group, i| {
                part.hasRowAt(group, some.position(i, at));
            };
            for (part.layout.distinct) |spec| switch (spec.lane) {
                inline else => |lane| switch (some.values(rows.Of(lane), form, form.of_total[spec.first_total].?)) {
                    inline else => |values| try part.takeValues(lane, spec, groups, values, sets),
                },
            };
            for (part.layout.totals, form.of_total, 0..) |own, of, which| if (!part.layout.isDistinct(which)) switch (own.keep) {
                inline else => |keep| if (comptime !totals_of.isPlain(keep)) unreachable else {
                    const Arg = totals_of.Of(keep).Arg;
                    if (of) |n| switch (some.values(Arg, form, n)) {
                        inline else => |values| try part.addEach(keep, which, groups, values),
                    } else if (keep == .count)
                        try part.addEach(keep, which, groups, EveryRow{})
                    else
                        unreachable;
                },
            };
        }
    }

    /// Of rows that have waited, the values of one DISTINCT argument.
    fn takeValues(
        part: *Part,
        comptime lane: c.Lane,
        spec: Layout.Distinct,
        groups: []const u32,
        values: anytype,
        sets: anytype,
    ) !void {
        const which = part.layout.total_distinct[spec.first_total].?;
        var some: distinct.Set.Some(lane) = undefined;
        var n: usize = 0;
        for (groups, 0..) |group, i| {
            const x = values.at(i) orelse continue;
            if (lane == .int and @TypeOf(sets) == void and part.hasBit(which, group, x)) continue;
            const text = if (lane == .bytes) rows.hashText(x) else 0;
            const to = (if (@TypeOf(sets) == void) distinct.Seen.asked else distinct.hashed)(lane, x, part.hashOf(group), text);
            some.hashes[n] = to.hash;
            some.groups[n] = group;
            some.rests[n] = to.rest;
            n += 1;
        }
        if (@TypeOf(sets) != void) return sets.add(lane, spec, some.hashes[0..n], some.groups[0..n], some.rests[0..n]);
        const seen = &part.seen[which];
        n = try seen.fresh(lane, part.a, some.hashes[0..n], some.groups[0..n], some.rests[0..n]);
        try part.foldDistinct(lane, spec, some.groups[0..n], some.hashes[0..n], some.rests[0..n]);
    }

    const EveryRow = struct {
        inline fn at(_: EveryRow, _: usize) ?void {
            return {};
        }
    };

    /// Add those of `other` from one up to another.
    pub fn takeRange(part: *Part, other: *const Part, first: usize, end: usize) !void {
        var from = first;
        while (from < end) : (from += rows.block) {
            var room: [rows.block]u32 = undefined;
            const groups = room[0..@min(rows.block, end - from)];
            try part.takeSome(other, Range{ .first = from }, groups);
        }
    }

    const Range = struct {
        first: usize,

        inline fn at(range: Range, i: usize) usize {
            return range.first + i;
        }
        inline fn ahead(_: Range, _: *const Part, _: usize) void {}
    };
    const Listed = struct {
        groups: []const u32,

        inline fn at(listed: Listed, i: usize) usize {
            return listed.groups[i];
        }
        /// They stand far apart, so by the time one is needed it had better be on its way.
        inline fn ahead(listed: Listed, of: *const Part, i: usize) void {
            if (i + 8 < listed.groups.len) of.fetch(listed.groups[i + 8]);
        }
    };

    /// Groups of another part, which begin as a row in a list does: with the hash and the keys.
    fn Records(comptime Which: type) type {
        return struct {
            of: *const Part,
            which: Which,
            absent: bool,

            const stay = true;

            inline fn row(some: @This(), i: usize) [*]const u64 {
                some.which.ahead(some.of, i);
                return some.of.records[0].items[some.which.at(i) * some.of.layout.words[0] ..].ptr;
            }
            inline fn nulls(some: @This(), i: usize, word: usize) u64 {
                return if (some.absent) some.of.nullsOf(some.which.at(i), word) else 0;
            }
        };
    }

    /// Which groups those of `other` are here. As many as there is room to say it for.
    fn findSome(part: *Part, other: *const Part, which: anytype, groups: []u32) !void {
        try part.makeRoom(groups.len);
        const some: Records(@TypeOf(which)) = .{ .of = other, .which = which, .absent = other.nulls.items.len > 0 };
        try part.findRows(some, groups);
        for (groups, 0..) |group, i| part.hasRowAt(group, other.startOf(which.at(i)));
    }

    /// Which group one of `other` is here, with nothing added to it yet.
    pub fn findThat(part: *Part, other: *const Part, group: u32) !u32 {
        var here: [1]u32 = undefined;
        try part.findSome(other, Listed{ .groups = &.{group} }, &here);
        return here[0];
    }

    /// And add them.
    fn takeSome(part: *Part, other: *const Part, which: anytype, groups: []u32) !void {
        try part.findSome(other, which, groups);
        // Those of DISTINCT calls are all empty until every pair is there once.
        for (part.layout.totals, 0..) |own, of| switch (own.keep) {
            inline else => |keep| for (groups, 0..) |group, i|
                try part.mergeTotal(keep, of, group, other.total(keep, of, which.at(i))),
        };
    }

    /// Room for so many more groups, but for their texts and NULLs.
    fn makeRoom(part: *Part, more: usize) !void {
        const all = part.len() - part.base + more;
        if (all > part.most) try part.grow(all);
        try part.makeRecords(more);
    }

    fn makeRecords(part: *Part, more: usize) !void {
        if (part.len() + more >= std.math.maxInt(u32)) return error.TooManyGroups;
        for (&part.records, part.layout.words) |*list, words| try part.lengthen(list, more * words);
        if (part.layout.positions) try part.lengthen(&part.positions, more);
    }

    /// The groups of some rows, or of groups somewhere else. There is room for all.
    fn findRows(part: *Part, some: anytype, groups: []u32) !void {
        switch (part.mindsNulls(some)) {
            inline else => |nulls| try part.findEach(nulls, some, groups),
        }
    }

    /// Whether any key there or here can be NULL. Once one here is, there are bits for all groups, so the next ones get
    /// theirs too, although none of their own keys is NULL.
    fn mindsNulls(part: *const Part, some: anytype) bool {
        return some.absent or part.nulls.items.len > 0;
    }

    /// `nulls`: `mindsNulls`. To compare texts is to wait for two places in memory. So where the rows `stay`, that is done
    /// once all of them have a group that has everything but the text, and both texts are on their way. It is hardly ever
    /// the wrong one: their hashes are the same. If it is, the row looks for its own, and may make it after those of later
    /// rows.
    fn findEach(part: *Part, comptime nulls: bool, some: anytype, groups: []u32) !void {
        const by_text = @TypeOf(some).stay and groups.len > 1 and part.hasTexts();
        switch (by_text) {
            inline else => |later| for (groups, 0..) |*group, i| {
                const row = some.row(i);
                // Rows with the same key often come one after another, and then they do here too.
                group.* = if (i > 0 and part.hasRow(nulls, later, some, i, row, groups[i - 1]))
                    groups[i - 1]
                else
                    try part.findRow(nulls, later, some, i, row);
            },
        }
        if (by_text) for (groups, 0..) |*group, i| {
            const row = some.row(i);
            if (!part.hasTextsOf(row, group.*)) group.* = try part.findRow(nulls, false, some, i, row);
        };
    }

    /// Whether a text says more of a group than its hash.
    fn hasTexts(part: *const Part) bool {
        if (part.layout.hashed) return false;
        return for (part.layout.keys) |key| {
            if (key.lane == .bytes and !key.follows) break true;
        } else false;
    }

    /// The group of one row, or a new one. `later`: see `hasRow`.
    inline fn findRow(
        part: *Part,
        comptime nulls: bool,
        comptime later: bool,
        some: anytype,
        i: usize,
        row: [*]const u64,
    ) !u32 {
        const slots = part.index();
        const before = @as(u32, @intCast(part.base)) -% 1;
        var slot = slots.first(row[0]);
        var probes: ProbeCounter = .{};
        defer probes.flush();
        while (true) : (slot = slots.after(slot)) {
            probes.add();
            const entry = slots.slots[slot];
            if (entry == 0) {
                try part.addRow(nulls, some, i, row);
                slots.slots[slot] = slots.entryOf(row[0], @intCast(part.n - part.base));
                return @intCast(part.n - 1);
            }
            const known = before +% slots.numberOf(entry);
            if (slots.like(entry, row[0]) and part.hasRow(nulls, later, some, i, row, known)) return known;
        }
    }

    /// Whether `group` is that of number `i` of `some`, which begins with `row`. `later`: `hasTextsOf` has yet to say
    /// it of their texts, so of those only the lengths are compared, and they are fetched.
    inline fn hasRow(
        part: *const Part,
        comptime nulls: bool,
        comptime later: bool,
        some: anytype,
        i: usize,
        row: [*]const u64,
        group: u32,
    ) bool {
        const layout = part.layout;
        const own = part.records[0].items.ptr + group * layout.words[0];
        if (own[0] != row[0]) return false;
        if (nulls) for (0..layout.null_words) |word| if (part.nullsOf(group, word) != some.nulls(i, word)) return false;
        if (layout.hashed) return true;
        for (layout.keys) |key| {
            if (key.follows) continue;
            const mine = own + key.in.at;
            const theirs = row + key.in.at;
            const same = switch (key.lane) {
                .boolean, .int, .double => mine[0] == theirs[0],
                .wide => mine[0] == theirs[0] and mine[1] == theirs[1],
                .bytes => if (later) text_word.fetchBoth(mine[0], theirs[0]) else text_word.same(mine[0], theirs[0]),
            };
            if (!same) return false;
        }
        return true;
    }

    /// Whether `group` has the texts of the row that begins with `row`.
    inline fn hasTextsOf(part: *const Part, row: [*]const u64, group: u32) bool {
        const own = part.records[0].items.ptr + group * part.layout.words[0];
        for (part.layout.keys) |key| {
            if (key.lane == .bytes and !key.follows and !text_word.same(own[key.in.at], row[key.in.at])) return false;
        }
        return true;
    }

    fn addRow(part: *Part, comptime nulls: bool, some: anytype, i: usize, row: [*]const u64) !void {
        if (std.debug.runtime_safety) std.debug.assert(nulls == part.mindsNulls(some));
        const layout = part.layout;
        const group = part.n;
        var text: usize = 0;
        if (!part.borrows and !layout.hashed) {
            for (layout.keys) |key| if (key.lane == .bytes) {
                // Two keys can have one text, so it may be more than there are addresses.
                text = std.math.add(usize, text, text_word.room(text_word.text(row[key.in.at]).len)) catch
                    return error.OutOfMemory;
            };
            try part.texts.makeRoom(part.a, text, layout.least);
        }
        if (nulls) {
            try part.makeNulls(group + 1);
            for (0..layout.null_words) |word| part.addNulls(group, word, some.nulls(i, word));
        }
        // The row may stand in this very place, or further on.
        const new = part.records[0].addManyAsSliceAssumeCapacity(layout.words[0]);
        for (new[0..layout.prefix], row[0..layout.prefix]) |*to, word| to.* = word;
        for (new[layout.prefix..], layout.nothing[layout.prefix..layout.words[0]]) |*to, word| to.* = word;
        var at = layout.words[0];
        for (part.records[1..], layout.words[1..]) |*list, words| {
            if (words == 0) break;
            list.appendSliceAssumeCapacity(layout.nothing[at..][0..words]);
            at += words;
        }
        if (text > 0) {
            const own = part.records[0].items.ptr + group * layout.words[0];
            for (layout.keys) |key| if (key.lane == .bytes) {
                own[key.in.at] = text_word.put(&part.texts, text_word.text(own[key.in.at]));
            };
        }
        // Whoever adds rows says for each of them where it stands.
        if (layout.positions) part.positions.appendAssumeCapacity(nowhere);
        part.n = group + 1;
    }

    /// Some groups that follow each other, as rows of the result.
    pub fn tile(part: *const Part, a: Allocator, schema: c.Schema, from: usize, count: usize) !c.Tile {
        const columns = try columnsOf(part.layout, Together{ .part = part, .from = from }, a, schema, count);
        const starts = if (part.layout.positions) part.positions.items[from..][0..count] else &.{};
        return .{ .columns = columns, .len = count, .positions = starts };
    }

    /// One of the keys of some groups that follow each other.
    pub fn keyColumn(part: *const Part, a: Allocator, key: usize, from: usize, count: usize) !c.Column {
        return keyColumnOf(part.layout, Together{ .part = part, .from = from }, a, key, count);
    }

    inline fn keyIn(part: *const Part, comptime lane: c.Lane, cell: [*]const u64) rows.Of(lane) {
        return switch (lane) {
            .boolean, .int, .double => if (part.layout.hashed) rows.valueOfHash(lane, cell[0]) else switch (lane) {
                .boolean => cell[0] != 0,
                else => @bitCast(cell[0]),
            },
            .wide => @bitCast(@as(u128, cell[1]) << 64 | cell[0]),
            .bytes => text_word.text(cell[0]),
        };
    }

    /// What `group` has in a column of the result: the keys, then the answers. Text is lent as long as it is there.
    pub fn value(part: *const Part, column: usize, group: usize) ?rows.Value {
        const keys = part.layout.keys;
        // `finish` has seen that every answer can be handed out.
        if (column >= keys.len) return part.answerValue(column - keys.len, group) catch unreachable;
        if (part.isNull(column, group)) return null;
        const cell = part.field(keys[column].in).in(group);
        return switch (keys[column].lane) {
            inline else => |lane| @unionInit(rows.Value, @tagName(lane), part.keyIn(lane, cell)),
        };
    }

    fn answerValue(part: *const Part, answer_idx: usize, group: usize) !?rows.Value {
        const answer = part.layout.answers[answer_idx];
        const keep = part.layout.totals[answer.of].keep;
        return switch (answer.as) {
            .itself => switch (keep) {
                .int => part.wholeSum(answer, group).value(),
                inline else => |k| part.total(k, answer.of, group).value(),
            },
            .mean => switch (keep) {
                .int => totals_of.meanInt(part.wholeSum(answer, group), part.total(.count, answer.count.?, group).n),
                .wide => totals_of.meanWide(part.total(.wide, answer.of, group).*),
                .double => totals_of.meanDouble(part.total(.double, answer.of, group).*, part.total(.count, answer.count.?, group).n),
                else => unreachable,
            },
            .dec_mean => |dm| switch (keep) {
                .int => totals_of.decMeanInt(part.total(.int, answer.of, group).*, part.total(.count, answer.count.?, group).n, dm.shift, dm.narrow),
                .wide => totals_of.decMeanWide(part.total(.wide, answer.of, group).*, dm.shift, dm.narrow),
                else => unreachable,
            },
            .quantile => {
                const qi = part.layout.quantile_index[answer_idx].?;
                const v = part.quantiles[qi * part.len() + group] orelse return null;
                return .{ .double = v };
            },
            .joined => {
                const ji = part.layout.joined_index[answer_idx].?;
                const s = part.joined[ji * part.len() + group] orelse return null;
                return .{ .bytes = s };
            },
            .double_sum => switch (keep) {
                .int => totals_of.doubleSumInt(part.wholeSum(answer, group), part.total(.count, answer.count.?, group).n),
                .wide => totals_of.doubleSumWide(part.total(.wide, answer.of, group).*),
                .double => totals_of.doubleSumDouble(part.total(.double, answer.of, group).*, part.total(.count, answer.count.?, group).n),
                else => unreachable,
            },
            .wide_count => switch (keep) {
                .wide => totals_of.wideCount(part.total(.wide, answer.of, group).*),
                else => unreachable,
            },
            .counted => .{ .int = @intCast(part.total(.int, answer.of, group).twice >> 1) },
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

    /// A total of integers, with what the answer adds to each. The total itself stays, for others and for coarser groups.
    fn wholeSum(part: *const Part, answer: c.Answer, group: usize) totals_of.Int {
        const sum = part.total(.int, answer.of, group).*;
        return if (answer.plus == 0) sum else sum.plus(part.total(.count, answer.count.?, group).n, answer.plus);
    }

    pub inline fn total(
        part: *const Part,
        comptime keep: totals_of.Keep,
        which: usize,
        group: usize,
    ) *totals_of.Of(keep) {
        return @ptrCast(part.field(part.layout.totals[which].in).in(group));
    }

    /// Where a total has what isn't in its record. That of an extreme is a text, and goes back with all others.
    inline fn roomFor(part: *Part, comptime keep: totals_of.Keep) Allocator {
        return switch (keep) {
            .min_bytes, .max_bytes => .{ .ptr = part, .vtable = &.{
                .alloc = makeText,
                .resize = Allocator.noResize,
                .remap = Allocator.noRemap,
                .free = Allocator.noFree,
            } },
            else => part.a,
        };
    }

    fn makeText(ctx: *anyopaque, bytes: usize, _: std.mem.Alignment, _: usize) ?[*]u8 {
        const part: *Part = @ptrCast(@alignCast(ctx));
        part.texts.makeRoom(part.a, bytes, part.layout.least) catch return null;
        return part.texts.take(bytes).ptr;
    }

    /// Each lane of `arg` (and `arg2` for `arg_min`/`arg_max`) goes to one total of its group. Without an argument every row counts.
    pub fn fold(part: *Part, which: usize, groups: []const u32, lanes: rows.Lanes, arg: ?c.Column, arg2: ?c.Column, base: c.Position) !void {
        switch (part.layout.totals[which].keep) {
            .arg_min => try part.foldArg(false, which, groups, lanes, arg orelse return, arg2 orelse return, base),
            .arg_max => try part.foldArg(true, which, groups, lanes, arg orelse return, arg2 orelse return, base),
            .text_list => try part.foldTextList(which, groups, lanes, arg orelse return, base),
            .variance => try part.foldVariance(which, groups, lanes, arg orelse return),
            inline else => |keep| switch (Block(totals_of.Of(keep).Arg).of(arg orelse .{ .data = .omitted }, lanes)) {
                inline else => |from| try part.addEach(keep, which, groups, from),
            },
        }
    }

    /// `from.at(i)` goes to group `i` of `groups`, if there is anything.
    inline fn addEach(part: *Part, comptime keep: totals_of.Keep, which: usize, groups: []const u32, from: anytype) !void {
        const kept = part.field(part.layout.totals[which].in);
        for (groups, 0..) |group, i| if (from.at(i)) |x| {
            const into: *totals_of.Of(keep) = @ptrCast(kept.in(group));
            try into.add(part.roomFor(keep), x);
        };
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
                const step = if (@hasDecl(totals_of.Of(keep), "at_once")) totals_of.Of(keep).at_once else rows.block;
                var buffer: [rows.block]Arg = undefined;
                var from: usize = 0;
                while (from < lanes.each.len) : (from += step) {
                    const some: rows.Lanes = .{ .each = lanes.each[from..@min(from + step, lanes.each.len)], .run = lanes.run };
                    switch (Block(Arg).of(arg orelse .{ .data = .omitted }, some)) {
                        inline else => |values| try kept.addAll(part.roomFor(keep), values.present(&buffer)),
                    }
                }
            },
        }
    }

    /// Add so many rows to one total of a group, of which `from` says how often each value comes. No `from`: the total
    /// counts the rows.
    pub fn addCounted(part: *Part, which: usize, group: usize, all: u64, from: ?c.Counted.Counts) !void {
        switch (part.layout.totals[which].keep) {
            .count => part.total(.count, which, group).n += all - if (from) |column| column.absent else 0,
            inline .int, .wide, .double, .min_bool, .max_bool, .min_int, .max_int, .min_wide, .max_wide, .min_double, .max_double, .min_bytes, .max_bytes => |keep| {
                const Total = totals_of.Of(keep);
                const column = from orelse return error.UnexpectedCounts;
                const values = switch (column.values) {
                    inline else => |values| if (@TypeOf(values) == []const Total.Arg) values else return error.UnexpectedCounts,
                };
                const kept = part.total(keep, which, group);
                for (values, column.times) |x, times| if (@hasDecl(Total, "addTimes"))
                    try kept.addTimes(part.a, x, times)
                else if (times > 0)
                    try kept.add(part.roomFor(keep), x);
            },
            else => return error.UnexpectedCounts,
        }
    }

    /// What finer groups have come to goes to those they belong to. Lane 0 is group `first` of `other`.
    pub fn merge(part: *Part, which: usize, groups: ?[]const u32, lanes: rows.Lanes, other: *const Part, first: usize) !void {
        switch (part.layout.totals[which].keep) {
            inline else => |keep| for (lanes.each, 0..) |lane, i| {
                try part.mergeTotal(keep, which, if (groups) |of| of[i] else 0, other.total(keep, which, first + lane));
            },
        }
    }

    /// Add what some rows of a group have come to somewhere else, in one total. Whoever has that, only the part knows where
    /// its own total has what isn't in the record.
    pub inline fn mergeTotal(
        part: *Part,
        comptime keep: totals_of.Keep,
        which: usize,
        group: usize,
        more: *const totals_of.Of(keep),
    ) !void {
        const into = part.total(keep, which, group);
        if (!@hasDecl(totals_of.Of(keep), "extraBytes")) return into.merge(part.roomFor(keep), more);
        const before = into.extraBytes();
        try into.merge(part.a, more);
        adjustExtraBytes(&part.extra_bytes, before, into.extraBytes());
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
                    const x = if (Arg != void) distinct.valueOf(lane, .{ .hash = hash, .rest = rest }, part.hashOf(group));
                    try part.total(keep, which, group).add(part.roomFor(keep), x);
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
        for (0..part.len()) |i| first[shareOf(part.hashOf(i), shares)] += 1;
        var n: u32 = 0;
        for (first) |*from| {
            n += from.*;
            from.* = n;
        }
        // From the last to the first, each share's end moves down to its beginning.
        var group = part.len();
        while (group > 0) {
            group -= 1;
            const from = &first[shareOf(part.hashOf(group), shares)];
            from.* -= 1;
            groups[from.*] = @intCast(group);
        }
        return .{ .first = first, .groups = groups };
    }

    /// Add some of the groups of `other`, and say what they are called here to those who ask.
    pub fn takeAll(part: *Part, other: *const Part, groups: []const u32, names: ?Names) !void {
        var from: usize = 0;
        while (from < groups.len) {
            var room: [rows.block]u32 = undefined;
            const some = groups[from..@min(groups.len, from + rows.block)];
            from += some.len;
            const here = room[0..some.len];
            try part.takeSome(other, Listed{ .groups = some }, here);
            if (names) |to| for (some, here) |theirs, group| {
                to.by_group[theirs] = try nameOf(to.share, to.shares, group);
            };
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
        if (part.layout.positions) @prefetch(&part.positions.items[group], .{});
        part.fetchRecords(group);
    }

    fn fetchRecords(part: *const Part, group: usize) void {
        for (&part.records, part.layout.words) |*list, words| {
            if (words > 0) @prefetch(&list.items[group * words], .{});
        }
    }

    pub inline fn shareIn(name: u32, shares: usize) usize {
        return name & (shares - 1);
    }

    pub inline fn groupIn(name: u32, shares: usize) u32 {
        return name >> @intCast(std.math.log2_int(usize, shares));
    }

    /// `group` has a row at `at`, which may come before its first one so far.
    pub fn beginsBy(part: *Part, group: usize, at: c.Position) void {
        if (!part.layout.positions) return;
        const first = &part.positions.items[group];
        if (at.before(first.*)) first.* = at;
    }

    /// The same if it may be one that nobody has said this of before.
    fn hasRowAt(part: *Part, group: usize, at: c.Position) void {
        if (!part.layout.positions) return;
        part.beginsBy(group, at);
        if (part.latest.before(at)) part.latest = at;
    }

    /// No more rows or groups come. Fails if an answer can't be handed out (e.g. decimal SUM/AVG overflow).
    pub fn finish(part: *Part) !void {
        part.dropSlots();
        part.dropSeen();
        if (part.layout.purpose != .sent) try part.workOut();
    }

    /// The answers that take work, and whether all others can be handed out.
    fn workOut(part: *Part) !void {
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
            if (part.layout.purpose == .answers) {
                for (part.layout.totals, 0..) |own, which| if (own.keep == .text_list) {
                    for (0..part.len()) |group| part.total(.text_list, which, group).deinit(part.a);
                };
                part.extra_bytes = 0;
            }
        }
        if (part.layout.quantile_count > 0 and part.len() > 0) {
            const total_slots = try std.math.mul(usize, part.layout.quantile_count, part.len());
            const quantiles = try part.a.alloc(?f64, total_slots);
            @memset(quantiles, null);
            part.quantiles = quantiles;
            const n_groups = part.len();
            for (part.layout.totals, 0..) |own, which| switch (own.keep) {
                .quantile_int, .quantile_wide, .quantile_double => |keep| {
                    var count_q: usize = 0;
                    for (part.layout.answers) |answer| {
                        if (answer.as == .quantile and answer.of == which) count_q += 1;
                    }
                    if (count_q > 0) {
                        var qs_stack: [32]f64 = undefined;
                        var qi_stack: [32]usize = undefined;
                        var out_stack: [32]?f64 = undefined;
                        const qs = if (count_q <= qs_stack.len) qs_stack[0..count_q] else try part.a.alloc(f64, count_q);
                        defer if (count_q > qs_stack.len) part.a.free(qs);
                        const qis = if (count_q <= qi_stack.len) qi_stack[0..count_q] else try part.a.alloc(usize, count_q);
                        defer if (count_q > qi_stack.len) part.a.free(qis);
                        const out = if (count_q <= out_stack.len) out_stack[0..count_q] else try part.a.alloc(?f64, count_q);
                        defer if (count_q > out_stack.len) part.a.free(out);
                        var k: usize = 0;
                        for (part.layout.answers, 0..) |answer, ai| {
                            if (answer.as == .quantile and answer.of == which) {
                                qs[k] = answer.as.quantile;
                                qis[k] = part.layout.quantile_index[ai].?;
                                k += 1;
                            }
                        }
                        for (0..n_groups) |group| {
                            switch (keep) {
                                .quantile_int => part.total(.quantile_int, which, group).select(qs, out),
                                .quantile_wide => part.total(.quantile_wide, which, group).select(qs, out),
                                .quantile_double => part.total(.quantile_double, which, group).select(qs, out),
                                else => unreachable,
                            }
                            for (qis, out) |qi, val| part.quantiles[qi * n_groups + group] = val;
                        }
                    }
                    if (part.layout.purpose == .answers) {
                        for (0..n_groups) |group| switch (keep) {
                            .quantile_int => part.total(.quantile_int, which, group).deinit(part.a),
                            .quantile_wide => part.total(.quantile_wide, which, group).deinit(part.a),
                            .quantile_double => part.total(.quantile_double, which, group).deinit(part.a),
                            else => unreachable,
                        };
                    }
                },
                else => {},
            };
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
        for (part.layout.answers, 0..) |answer, i| if (part.layout.canFail(answer)) {
            for (0..part.len()) |group| _ = try part.answerValue(i, group);
        };
    }

    /// How many slots to make for so many groups, and for how many they are enough: for as many more, and half of them
    /// stay empty. If memory is short they are for a quarter more, and few stay empty.
    fn slotsFor(part: *const Part, groups: usize) !struct { most: usize, slots: usize } {
        const usual = try std.math.ceilPowerOfTwo(usize, 2 *| groups +| 2) / 2;
        const least = part.layout.least;
        const most = if (least) @max(56, groups + groups / 4) else @max(32, usual);
        return .{ .most = most, .slots = if (least) most + most / 7 else 2 * most };
    }

    /// Make slots for so many groups. After an error there are none until the next group tries again.
    fn grow(part: *Part, groups: usize) !void {
        const made = try part.slotsFor(groups);
        // The old ones go first: everything in them is known without them, and both together would be the most that a
        // table ever holds.
        part.dropSlots();
        part.slots = try part.a.alloc(u32, made.slots);
        part.most = made.most;
        @memset(part.slots, 0);
        const slots = part.index();
        for (part.base..part.len()) |group| {
            const hash = part.hashOf(group);
            var slot = slots.first(hash);
            while (slots.slots[slot] != 0) slot = slots.after(slot);
            slots.slots[slot] = slots.entryOf(hash, @intCast(group - part.base + 1));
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

test "groups: they are numbered by where they begin, however many there are and wherever that is" {
    const t = std.testing;
    const schema = [_]c.Field{
        .{ .name = "", .nullable = true, .meaning = .int64 },
        .{ .name = "", .nullable = false, .meaning = .int64 },
    };
    var prng: std.Random.DefaultPrng = .init(26);
    const rng = prng.random();
    for ([_]usize{ 0, 1, 300, 9_000, 50_000 }) |count| for ([_]usize{ 1, 8 }) |shares| for ([_]bool{ false, true }) |least| for ([_]bool{ false, true }) |far| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        errdefer std.debug.print("{d} groups in {d} parts, least {}, far {}\n", .{ count, shares, least, far });
        var layout: Layout = try .init(a, schema[0..1], &.{.{ .keep = .count }}, &.{}, false);
        layout.least = least;
        var parts: Parts = .{ .schema = &schema, .list = try t.allocator.alloc(Part, shares) };
        defer parts.deinit(t.allocator);
        for (parts.list) |*part| part.* = .init(t.allocator, &layout);
        // In a few segments one after the other, or some next to each other and others as far from there as can be.
        const starts = [_]c.Position{
            .{ .segment = 0, .row = 0 },
            .{ .segment = 0, .row = (1 << 32) - 7 },
            .{ .segment = 1 << 24, .row = 1 << 20 },
            .{ .segment = std.math.maxInt(u64), .row = std.math.maxInt(u64) - count },
        };
        const all = try a.alloc(struct { at: c.Position, key: ?i64 }, count);
        for (all, 0..) |*own, i| {
            const start = starts[rng.uintLessThan(usize, starts.len)];
            const at: c.Position = if (far)
                .{ .segment = start.segment, .row = start.row + i }
            else
                .{ .segment = 5 + i * 3 / count, .row = 1_000 + i % (count / 3 + 1) * 40 };
            // A NULL can only be there once.
            own.* = .{ .at = at, .key = if (i == count / 2) null else @intCast(i) };
        }
        rng.shuffle(@TypeOf(all[0]), all);
        for (all) |own| {
            const key: c.Column = .{ .data = .{ .int = &.{own.key orelse 0} }, .valid = if (own.key == null) &.{0} else &.{} };
            var hash: [1]u64 = undefined;
            rows.hash(.{ .columns = &.{key} }, rows.Lanes.of(&.{0}).indices(), .equal, &hash, null);
            const part = &parts.list[Part.shareOf(hash[0], shares)];
            const group = try part.findOne(&.{key}, 0, hash[0], own.at);
            part.total(.count, 0, group).n = own.at.row ^ own.at.segment;
        }
        for (parts.list) |*part| try part.finish();
        try parts.numberAll(t.allocator);
        // Far from each other nearly all are in one cell, and that is one piece's.
        const wanted = count / @as(usize, if (least) Parts.piece_groups / 4 else Parts.piece_groups);
        if (far) try t.expect(parts.pieces <= @max(1, wanted)) else {
            try t.expectEqual(@max(1, wanted), parts.pieces);
            for (0..parts.pieces) |piece| {
                var own: usize = 0;
                for (parts.list) |*part| own += part.first[piece + 1] - part.first[piece];
                try t.expect(own <= count / parts.pieces * 2);
            }
        }
        std.mem.sortUnstable(@TypeOf(all[0]), all, {}, struct {
            fn before(_: void, x: @TypeOf(all[0]), y: @TypeOf(all[0])) bool {
                return x.at.before(y.at);
            }
        }.before);
        const table = parts.table();
        try t.expectEqual(count, table.len);
        var from: usize = 0;
        while (from < count) : (from += 1000) {
            const some = all[from..@min(count, from + 1000)];
            const indices = try a.alloc(usize, some.len);
            for (indices, from..) |*index, i| index.* = i;
            const tile = try table.gather(table.ctx, indices, .{ .allocator = a, .bytes = 0 });
            for (some, 0..) |own, i| {
                try t.expectEqual(own.key == null, rows.value(tile.columns[0], i) == null);
                if (own.key) |key| try t.expectEqual(key, tile.columns[0].data.int[i]);
                try t.expectEqual(@as(i64, @bitCast(own.at.row ^ own.at.segment)), tile.columns[1].data.int[i]);
            }
        }
    };
}

test "groups: a table grows in the room of its old slots and what there are more, and goes on after an error" {
    for ([_]bool{ false, true }) |least| try expectGrowth(least);
}

fn expectGrowth(least: bool) !void {
    const t = std.testing;
    var room: Room = .{};
    const a = room.allocator();
    var layout: Layout = try .init(t.allocator, &.{.{ .name = "k", .meaning = .int64 }}, &.{}, &.{}, false);
    defer layout.deinit(t.allocator);
    layout.least = least;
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
    var said: usize = 0;
    // All keys twice, so the second time each is looked for in a table that grew after it came.
    for (0..2 * keys.len) |n| {
        const i = n % keys.len;
        const first = i - i % groups.len;
        const found = groups[0 .. i - first + 1];
        const some: rows.Lanes = .of(lanes[first .. i + 1]);
        const full = room.left;
        const had = part.slots.len;
        if (part.len() >= part.most) {
            const most = @max(56, part.len() + 1 + (part.len() + 1) / 4);
            const more = ((if (least) most + most / 7 else @max(64, 2 * had)) - had) * @sizeOf(u32);
            room.left = more - 1;
            try t.expectError(error.OutOfMemory, part.findAll(&columns, input, some, hashes[first .. i + 1], found));
            refused += 1;
            // The slots that were given up count as room now.
            room.left += 1;
            try part.grow(part.len() + 1);
            try t.expectEqual(0, room.left);
            room.left = full - more;
        }
        try part.findAll(&columns, input, some, hashes[first .. i + 1], found);
        for (found, first..) |group, key| try t.expectEqual(key, group);
        if (n == keys.len / 2) said = part.sizeWith(keys.len);
    }
    try t.expectEqual(keys.len, part.len());
    // If memory is short, how many slots there are depends on when they grew.
    if (!least) try t.expectEqual(part.size(), said);
    try t.expectEqual(part.size(), part.sizeWith(part.len()));
    try t.expect(refused > 5);
    try t.expect(if (least) part.slots.len < 2 * keys.len else part.slots.len > 2 * keys.len);
}

test "groups: the least and the largest text of each move with it and merge, whether they stand in the record or not" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const calls = [_]c.Total{ .{ .keep = .min_bytes, .arg = .of(1) }, .{ .keep = .max_bytes, .arg = .of(1) } };
    var layout: Layout = try .init(t.allocator, &.{.{ .name = "k", .meaning = .int64 }}, &calls, &.{}, false);
    defer layout.deinit(t.allocator);
    // 23 bytes have room in the record. Each group gets all of these in turn and begins with another than the next one.
    const lengths = [_]usize{ 23, 24, 3, 40, 22, 90, 1 };
    const rounds = 8;
    const at_once = 100;
    for ([_]bool{ false, true }) |turned| {
        var parts: [2]Part = @splat(.init(t.allocator, &layout));
        defer for (&parts) |*part| part.deinit();
        var want: [2][rounds * at_once][2]c.Text = undefined;
        for (&parts, &want, 0..) |*part, *texts_of, which_part| for (0..2 * rounds) |n| {
            const round = n / 2;
            // More groups come each time, so the records of those before have to move.
            for (0..round + 1) |some| {
                var keys: [at_once]i64 = undefined;
                var texts: [at_once]c.Text = undefined;
                var hashes: [at_once]u64 = undefined;
                var lanes: [at_once]u32 = undefined;
                var groups: [at_once]u32 = undefined;
                for (&keys, &texts, &lanes, 0..) |*key, *text, *lane, i| {
                    const k = some * at_once + i;
                    key.* = @intCast(k);
                    lane.* = @intCast(i);
                    const new = try arena.allocator().alloc(u8, lengths[(k + n + 3 * which_part) % lengths.len]);
                    @memset(new, 'x');
                    // Further out each time, once at the one end and once at the other.
                    new[0] = @intCast(if (n % 2 == 0) 100 + n + which_part else 99 - n - which_part);
                    text.* = new;
                    if (some == round and n % 2 == 0) texts_of[k] = .{ new, new };
                    texts_of[k][if (n % 2 == 0) 1 else 0] = new;
                }
                const columns: [2]c.Column = .{ .{ .data = .{ .int = &keys } }, .{ .data = .{ .bytes = &texts } } };
                const input: c.Tile = .{ .columns = &columns, .len = at_once };
                const all: rows.Lanes = .of(&lanes);
                rows.hash(.{ .columns = columns[0..1] }, all.indices(), .equal, &hashes, null);
                try part.findAll(columns[0..1], input, all, &hashes, &groups);
                const base: c.Position = .{ .segment = 0, .row = 0 };
                for (0..calls.len) |which| try part.fold(which, &groups, all, columns[1], null, base);
            }
        };
        for (&parts, &want) |*part, *texts_of| try expectTexts(part, texts_of);
        const into = &parts[@intFromBool(turned)];
        const other = &parts[@intFromBool(!turned)];
        try into.takeRange(other, 0, other.len());
        // Those of the second part are further out at both ends.
        try expectTexts(into, &want[1]);
        var aside = try into.setAside(t.allocator, 4, 1 << 20);
        defer aside.deinit();
        try aside.part.finish();
        try expectTexts(&aside.part, &want[1]);
        try expectTexts(other, &want[@intFromBool(!turned)]);
    }
}

fn expectTexts(part: *const Part, want: []const [2]c.Text) !void {
    const t = std.testing;
    try t.expectEqual(want.len, part.len());
    // All are lent before the first is looked at.
    const lent = try t.allocator.alloc([2]c.Text, part.len());
    defer t.allocator.free(lent);
    for (lent, 0..) |*texts, group| for (texts, 1..) |*text, column| {
        text.* = part.value(column, group).?.bytes;
    };
    for (lent, 0..) |texts, group| for (texts, want[@intCast(part.value(0, group).?.int)]) |got, text| {
        try t.expectEqualStrings(text, got);
    };
}

test "groups: texts of one length and one hash are told apart, wherever the first row of each stands in a block" {
    const t = std.testing;
    const layout: Layout = try .init(t.allocator, &.{
        .{ .name = "n", .meaning = .int64, .nullable = true },
        .{ .name = "s", .meaning = .text, .nullable = true },
    }, &.{}, &.{}, false);
    defer layout.deinit(t.allocator);
    // So few hashes that most rows first meet a group with another text. The number is in the text's end alone.
    const names = 40;
    var texts: [names][20]u8 = undefined;
    for (&texts, 0..) |*text, i| _ = std.fmt.bufPrint(text, "a long name, no. {d:0>3}", .{i}) catch unreachable;
    var prng: std.Random.DefaultPrng = .init(5);
    const random = prng.random();
    const n = 2 * rows.block + 100;
    var other: Part = .init(t.allocator, &layout);
    defer other.deinit();
    var one: Part = .init(t.allocator, &layout);
    defer one.deinit();
    var of: [n]u32 = undefined;
    // Every row is a group of its own in `other`.
    for (&of) |*own| {
        const which = random.uintLessThan(u32, 2 * names);
        own.* = which;
        const number: [1]i64 = .{which / names};
        const text: [1]c.Text = .{&texts[which % names]};
        const keys = [_]c.Column{ .{ .data = .{ .int = &number } }, .{ .data = .{ .bytes = &text } } };
        const input: c.Tile = .{ .len = 1, .columns = &keys };
        try other.addNew(&keys, input, &.{0}, &.{which % 3});
    }
    try t.expectEqual(n, other.len());
    var from: usize = 0;
    var here: [n]u32 = undefined;
    while (from < n) : (from += rows.block) {
        const some = here[from..@min(n, from + rows.block)];
        try one.findSome(&other, Part.Range{ .first = from }, some);
    }
    try t.expectEqual(2 * names, one.len());
    var name: [2 * names]?u32 = @splat(null);
    for (here, of) |group, which| {
        const own = &name[which];
        if (own.* == null) own.* = group;
        try t.expectEqual(own.*.?, group);
    }
    for (name, 0..) |group, i| for (name[0..i]) |before| try t.expect(group.? != before.?);
}

test "groups: which keys are NULL is said for each group alone, however many keys there are" {
    const t = std.testing;
    var prng: std.Random.DefaultPrng = .init(1);
    for ([_]usize{ 1, 3, 63, 64, 65, 130 }) |keys| {
        const fields = try t.allocator.alloc(c.Field, keys);
        defer t.allocator.free(fields);
        @memset(fields, .{ .name = "k", .meaning = .int64, .nullable = true });
        const layout: Layout = try .init(t.allocator, fields, &.{}, &.{}, false);
        defer layout.deinit(t.allocator);
        var part: Part = .init(t.allocator, &layout);
        defer part.deinit();
        const groups = 70;
        try part.makeNulls(groups);
        var said: [groups][3]u64 = @splat(@splat(0));
        // Not one after the other, as when groups are sorted.
        for (0..groups) |i| {
            const group = i * 37 % groups;
            for (said[group][0..layout.null_words], 0..) |*bits, word| {
                const n = @min(keys - word * 64, 64);
                bits.* = prng.random().int(u64) >> @intCast(64 - n);
                part.addNulls(group, word, bits.*);
            }
        }
        for (said, 0..) |bits, group| {
            for (bits[0..layout.null_words], 0..) |want, word| try t.expectEqual(want, part.nullsOf(group, word));
            for (0..keys) |key| try t.expectEqual(c.isSet(&bits, key), part.isNull(key, group));
        }
    }
}

test "numbering: where a part of so many groups begins, though the product needs more than 32 bits" {
    const t = std.testing;
    const most = std.math.maxInt(u32);
    try t.expectEqual(0, Parts.beginningOf(0, 1 << 16, most));
    try t.expectEqual(most - (1 << 16), Parts.beginningOf((1 << 16) - 1, 1 << 16, most));
    // As many as are asked where to cut two million groups.
    try t.expectEqual((1 << 21) - 256, Parts.beginningOf((1 << 13) - 1, 1 << 13, 1 << 21));
}

test "records: a guess gets its room only if all that ask can have it" {
    const t = std.testing;
    const key: c.Field = .{ .name = "k", .meaning = .int64, .nullable = false };
    var layout: Layout = try .init(t.allocator, &.{key}, &.{.{ .keep = .count }}, &.{}, false);
    defer layout.deinit(t.allocator);
    const room = 64 << 20;
    const Case = struct { groups: usize, parts: usize, taken: bool };
    for ([_]Case{
        .{ .groups = 10_000, .parts = 8, .taken = true },
        .{ .groups = 10_000, .parts = 1 << 10, .taken = false },
        .{ .groups = 10_000_000, .parts = 1, .taken = false },
        // Its bytes, and those of all together, are more than a length can say.
        .{ .groups = std.math.maxInt(usize) / 2, .parts = 8, .taken = false },
        .{ .groups = std.math.maxInt(usize) / 64, .parts = 1 << 10, .taken = false },
    }) |case| {
        errdefer std.debug.print("{any}\n", .{case});
        var part: Part = .init(t.allocator, &layout);
        defer part.deinit();
        try part.expectRecords(case.groups, case.parts, room);
        var bytes: usize = 0;
        for (part.blocks()) |block| bytes += block.len;
        if (case.taken) try t.expect(bytes >= case.groups * @sizeOf(u64)) else try t.expectEqual(0, bytes);
    }
}

test "groups: what begins later is never in an earlier cell, also if it is before or after all that the grid was made from" {
    const t = std.testing;
    var prng: std.Random.DefaultPrng = .init(27);
    const rng = prng.random();
    const most = std.math.maxInt(u64);
    for (0..60) |round| {
        const from: u64 = if (round % 3 == 0) 0 else if (round % 3 == 1) 1_000 else most - 40;
        const segments: u64 = if (round % 4 == 0) 1 else 40;
        const len: u64 = if (round % 5 == 0) most else @as(u64, 1) << rng.uintAtMost(u6, 40);
        var all: [2_000]c.Position = undefined;
        for (&all) |*at| at.* = .{ .segment = from + rng.uintLessThan(u64, segments), .row = rng.uintAtMost(u64, len) };
        // The last rows of a segment and the first ones of the next.
        for (all[0..100], 0..) |*at, i| at.* = .{ .segment = from + rng.uintLessThan(u64, segments), .row = if (i % 2 == 0) len else 0 };
        std.mem.sortUnstable(c.Position, &all, {}, struct {
            fn before(_: void, x: c.Position, y: c.Position) bool {
                return x.before(y);
            }
        }.before);
        const first = rng.uintLessThan(usize, 900);
        const grid: Parts.Grid = try .init(t.allocator, all[first..][0 .. 1 + rng.uintLessThan(usize, 1_000)]);
        defer t.allocator.free(grid.piece);
        var last: usize = 0;
        for (all) |at| {
            const cell = grid.cellOf(at);
            try t.expect(cell >= last and cell < grid.piece.len);
            last = cell;
        }
    }
}
