//! The last row that a LIMIT can still ask for, as far as anyone can tell before all rows are in.
//!
//! Now and then a worker puts rows that it holds in order and shows a few of them, spread evenly. Each of those stands
//! for the rows from the one before it on, itself included. Once all that are shown up to some row stand for as many
//! rows as are wanted, none after it is wanted: that row is the bar. It only ever moves to the front.
//!
//! Where the bar is at some moment depends on how quick each worker is, and so does which rows are dropped. The answer
//! doesn't: each row that is dropped has as many before it as are wanted. That goes for rows that are equal in every
//! key too, since those stand in the order of the input.
const std = @import("std");
const C = @import("../contract.zig");
const cmp = @import("../../core/cmp.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const shapes = @import("../shapes.zig");
const heads = @import("heads.zig");
const kept = @import("kept.zig");
const rows = @import("rows.zig");
const sort = @import("sort.zig");
const Allocator = std.mem.Allocator;
const io = std.Io.Threaded.global_single_threaded.io();

/// So many rows are shown of those that are put in order at once.
const shown_at_once = 16;

/// A copy of a row, and where it belongs among all others.
const Shown = struct {
    head: u64,
    /// The row's place may be counted too low, see `Part.show`.
    at: C.Position,
    row: u32,
    stands_for: u32,
};

pub const Bar = struct {
    a: Allocator,
    keys: []const heads.Key,
    /// The same keys as the query has them.
    asked: []const C.SortKey,
    /// So many rows are wanted, those that OFFSET skips included.
    wanted: usize,
    /// So many rows are put in order at once.
    block: usize,
    workers: usize,
    /// How many rows were let in so far.
    let_in: std.atomic.Value(usize) = .init(0),
    /// How often the bar has moved.
    moves: std.atomic.Value(u32) = .init(0),

    lock: std.Io.Mutex = .init,
    /// In order. If they stand for enough rows, the last one is the bar.
    shown: std.ArrayList(Shown) = .empty,
    /// Their rows, and some that aren't shown any more.
    rows: kept.Rows,

    pub fn init(a: Allocator, lanes: []const C.Lane, keys: []const heads.Key, asked: []const C.SortKey, wanted: usize, workers: usize, least: usize) !Bar {
        std.debug.assert(wanted > 0 and keys.len > 0);
        return .{
            .a = a,
            .keys = keys,
            .asked = asked,
            .wanted = wanted,
            .block = std.math.clamp(wanted / 16, least, 16 * least),
            .workers = workers,
            .rows = try .init(a, lanes, 10),
        };
    }

    pub fn deinit(bar: *Bar) void {
        bar.shown.deinit(bar.a);
        bar.rows.deinit();
    }

    fn order(bar: *const Bar, x: Shown, y: Shown) std.math.Order {
        if (x.head != y.head) return std.math.order(x.head, y.head);
        const found = heads.order(bar.keys, &bar.rows, x.row, &bar.rows, y.row);
        if (found != .eq) return found;
        return if (x.at.before(y.at)) .lt else .gt;
    }

    /// Show these rows of `of`, which are in order.
    fn show(bar: *Bar, scratch: Allocator, of: *const kept.Rows, new: []Shown) !void {
        const numbers = try scratch.alloc(u32, new.len);
        for (numbers, new) |*number, one| number.* = one.row;
        const tile = try of.gather(scratch, numbers);

        bar.lock.lockUncancelable(io);
        defer bar.lock.unlock(io);
        try appendAll(&bar.rows, scratch, tile, numbers);
        for (new, numbers) |*one, number| one.row = number;
        const before = bar.shown.items.len;
        try bar.shown.ensureUnusedCapacity(bar.a, new.len);
        bar.shown.items.len += new.len;
        const merged = bar.shown.items;
        var x = before;
        var y = new.len;
        while (y > 0) {
            if (x > 0 and bar.order(merged[x - 1], new[y - 1]) == .gt) {
                x -= 1;
                merged[x + y] = merged[x];
            } else {
                y -= 1;
                merged[x + y] = new[y];
            }
        }
        var stand_for: usize = 0;
        const end = for (merged, 1..) |one, n| {
            stand_for += one.stands_for;
            if (stand_for >= bar.wanted) break n;
        } else return;
        const same = end == before and x == before;
        bar.shown.shrinkRetainingCapacity(end);
        if (!same) _ = bar.moves.fetchAdd(1, .release);
        if (bar.rows.len > 4 * end + 1024) try bar.forgetOthers(scratch);
    }

    /// Only the rows that are still shown stay.
    fn forgetOthers(bar: *Bar, scratch: Allocator) !void {
        const numbers = try scratch.alloc(u32, bar.shown.items.len);
        for (numbers, bar.shown.items) |*number, one| number.* = one.row;
        const tile = try bar.rows.gather(scratch, numbers);
        var few = try bar.rows.like(bar.rows.shift);
        errdefer few.deinit();
        try appendAll(&few, scratch, tile, numbers);
        for (bar.shown.items, numbers) |*one, number| one.row = number;
        bar.rows.deinit();
        bar.rows = few;
    }
};

fn after(at: C.Position, count: usize) C.Position {
    return .{ .segment = at.segment, .row = at.row + count };
}

/// All rows of a tile, and what their numbers are.
fn appendAll(to: *kept.Rows, scratch: Allocator, tile: C.Tile, numbers: []u32) !void {
    const lanes = try scratch.alloc(u32, tile.len);
    for (lanes, 0..) |*lane, i| lane.* = @intCast(i);
    try to.append(tile, tile.columns, .of(lanes), numbers);
}

/// What one worker does about it with the rows that it holds.
pub const Part = struct {
    /// The bar as it was after so many moves: a copy of the row, and where it belongs.
    move: u32 = 0,
    bar: ?kept.Rows = null,
    head: u64 = 0,
    at: C.Position = .{ .segment = 0, .row = 0 },

    /// The rows before this place in a run have been shown, and so have all runs before it.
    run: usize = 0,
    place: u32 = 0,
    /// How many haven't.
    fresh: usize = 0,
    /// After how many moves rows were dropped last, and how many were left.
    dropped: u32 = 0,
    left: usize,

    pub fn init(bar: *const Bar) Part {
        return .{ .left = bar.wanted / bar.workers };
    }

    pub fn deinit(part: *Part) void {
        if (part.bar) |*row| row.deinit();
        part.bar = null;
    }

    /// Add those rows of the tile to `held` that may be wanted.
    pub fn take(part: *Part, bar: *Bar, scratch: *Scratch, held: *kept.Rows, input: C.Tile) !void {
        const a = scratch.allocator();
        try part.look(bar, a);
        var tile = input;
        if (part.bar != null) tile.keep = try part.before(bar, a, input);
        var from: usize = 0;
        const some = rows.nextBlock(tile, &from, try a.alloc(u32, input.len)) orelse return;
        try held.append(tile, tile.columns, some, null);
        part.fresh += some.each.len;
        // Nothing can be left out as long as there are no more rows than are wanted.
        const in = bar.let_in.fetchAdd(some.each.len, .monotonic) + some.each.len;
        if (in <= bar.wanted or part.fresh < bar.block) return;
        const items = try a.alloc(heads.Item, 2 * bar.block);
        while (part.fresh >= bar.block) try part.show(bar, a, held, items[0..bar.block], items[bar.block..]);

        // Rows are copied when others are dropped, so that is done when there could be half as many again as before.
        if (held.len <= part.left + part.left / 2 + bar.block) return;
        try part.look(bar, a);
        if (part.bar == null or part.move == part.dropped) return;
        // Where the others stand is known only as long as they are where they came in.
        if (part.fresh > 0) try part.show(bar, a, held, items[0..part.fresh], items[bar.block..][0..part.fresh]);
        try part.look(bar, a);
        try part.drop(bar, scratch, held);
        part.dropped = part.move;
        part.left = held.len;
    }

    /// Where is the bar now?
    fn look(part: *Part, bar: *Bar, scratch: Allocator) !void {
        if (bar.moves.load(.acquire) == part.move) return;
        bar.lock.lockUncancelable(io);
        defer bar.lock.unlock(io);
        const last = bar.shown.getLast();
        var row = try bar.rows.like(0);
        errdefer row.deinit();
        var number = [1]u32{last.row};
        try appendAll(&row, scratch, try bar.rows.gather(scratch, &number), &number);
        std.debug.assert(number[0] == 0);
        part.deinit();
        part.bar = row;
        part.head = last.head;
        part.at = last.at;
        part.move = bar.moves.load(.monotonic);
    }

    const Values = struct {
        of: *const kept.Rows,
        keys: []const heads.Key,

        pub fn value(values: Values, key: usize, row: usize) ?rows.Value {
            return values.of.value(values.keys[key].column, @intCast(row));
        }
    };

    /// Which of the tile's rows aren't after the bar. Of those that are equal to it, some may be.
    fn before(part: *const Part, bar: *const Bar, scratch: Allocator, tile: C.Tile) ![]const u64 {
        const columns = try scratch.alloc(C.Column, bar.keys.len);
        for (columns, bar.keys) |*column, key| column.* = tile.columns[key.column];
        const values: Values = .{ .of = &part.bar.?, .keys = bar.keys };
        const all = try scratch.alloc(u64, cmp.wordCount(tile.len));
        const from: []const u64 = if (tile.keep.len > 0) tile.keep else full: {
            const full = try scratch.alloc(u64, all.len);
            for (full, 0..) |*word, i| word.* = cmp.fullMask(@min(64, tile.len - i * 64));
            break :full full;
        };
        var start: usize = 0;
        while (start < tile.len) : (start += sort.chunk_rows) {
            const len = @min(sort.chunk_rows, tile.len - start);
            const words = cmp.wordCount(len);
            shapes.mark(.bar_passed, len);
            const later = part.at.before(.{ .segment = tile.segment, .row = tile.first +| start });
            const keep = from[start / 64 ..][0..words];
            sort.filterChunk(bar.asked, columns, values, 0, start, len, keep, later, all[start / 64 ..][0..words]);
        }
        return all;
    }

    /// Put as many of the next rows in order as there are items, and show some of them.
    ///
    /// Of the rows that were between two others of a run, some may be missing. So a row's place in the input is counted
    /// from the run's first row on, by those that are here. That puts them in the same order as their real places. When
    /// rows are dropped, those behind them move to the front, so they may be taken for earlier ones and stay, but never
    /// for later ones.
    fn show(part: *Part, bar: *Bar, scratch: Allocator, held: *const kept.Rows, items: []heads.Item, room: []heads.Item) !void {
        var from: std.ArrayList(kept.Run) = .empty;
        var left: u32 = @intCast(items.len);
        while (left > 0) {
            const run = held.runs.items[part.run];
            if (part.place == run.len) {
                part.run += 1;
                part.place = 0;
                continue;
            }
            const some = @min(left, run.len - part.place);
            try from.append(scratch, .{
                .first = .{ .segment = run.first.segment, .row = run.first.row + part.place },
                .chunk = run.chunk,
                .place = run.place + part.place,
                .len = some,
            });
            part.place += some;
            left -= some;
        }
        part.fresh -= items.len;
        // Rows that are equal stay as they stand here, and that has to be the order of the input.
        std.mem.sort(kept.Run, from.items, {}, kept.Run.before);
        var n: usize = 0;
        for (from.items) |run| for (0..run.len) |i| {
            items[n] = .{ .head = 0, .row = held.number(run.chunk, run.place + i) };
            n += 1;
        };
        heads.fill(held, bar.keys[0], items);
        heads.sort(held, bar.keys, items, room);

        const each = std.math.divCeil(usize, items.len, shown_at_once) catch unreachable;
        var new: std.ArrayList(Shown) = .empty;
        var before_it: usize = 0;
        while (before_it < items.len) : (before_it += each) {
            const end = @min(before_it + each, items.len);
            const row = items[end - 1].row;
            const at = for (from.items) |run| {
                const first = held.number(run.chunk, run.place);
                if (row >= first and row < first + run.len) break after(run.first, row - first);
            } else unreachable;
            // By now its head may be that of another key.
            var item = [1]heads.Item{.{ .head = 0, .row = row }};
            heads.fill(held, bar.keys[0], &item);
            try new.append(scratch, .{ .head = item[0].head, .at = at, .row = row, .stands_for = @intCast(end - before_it) });
        }
        try bar.show(scratch, held, new.items);
    }

    /// Only the rows that aren't after the bar stay. All have been shown.
    fn drop(part: *Part, bar: *const Bar, scratch: *Scratch, held: *kept.Rows) !void {
        var few = try held.like(held.shift);
        errdefer few.deinit();
        for (held.runs.items, 1..) |run, next| {
            var at: usize = 0;
            var stayed: usize = 0;
            while (at < run.len) {
                scratch.clear();
                const a = scratch.allocator();
                const items = try a.alloc(heads.Item, @min(rows.block, run.len - at));
                for (items, at..) |*item, i| item.* = .{ .head = 0, .row = held.number(run.chunk, run.place + i) };
                heads.fill(held, bar.keys[0], items);
                shapes.mark(.bar_dropped, items.len);
                const numbers = try a.alloc(u32, items.len);
                var n: usize = 0;
                for (items, at..) |item, i| {
                    numbers[n] = item.row;
                    n += @intFromBool(part.stays(bar, held, item, after(run.first, i)));
                }
                at += items.len;
                if (n == 0) continue;
                var tile = try held.gather(a, numbers[0..n]);
                tile.segment = run.first.segment;
                tile.first = run.first.row + stayed;
                try appendAll(&few, a, tile, numbers[0..n]);
                stayed += n;
            }
            if (next == held.runs.items.len or held.runs.items[next].chunk != run.chunk) held.giveBack(run.chunk);
        }
        held.deinit();
        held.* = few;
        part.run = few.runs.items.len -| 1;
        part.place = if (few.runs.items.len > 0) few.runs.getLast().len else 0;
    }

    fn stays(part: *const Part, bar: *const Bar, held: *const kept.Rows, item: heads.Item, at: C.Position) bool {
        if (item.head != part.head) return item.head < part.head;
        const found = heads.order(bar.keys, held, item.row, &part.bar.?, 0);
        return if (found == .eq) !part.at.before(at) else found == .lt;
    }
};
