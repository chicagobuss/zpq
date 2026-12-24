//! Which keys can have the largest counts? Answered in little memory, whatever the keys are and however many.
//!
//! Each row is counted in one of many small cells, by the hash of its key. Keys can share a cell, so a cell has at least
//! as many rows as any key in it. Then a number is chosen that few enough cells have as many. Whoever groups the rows
//! after this leaves out those in the other cells, and if enough groups have that many rows, no key that was left out
//! has as many as any of these. If the number is two, a row in another cell is the only one of its key, and then the
//! first few of them can fill up what is missing (`GroupPlan.Only.Ties`).
//!
//! What is chosen depends on the rows alone, not on who has counted them or how much memory there is.

const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const stage = @import("../stage.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const mark = @import("../shapes.zig").mark;

/// The most memory that the cells take, in bits. That is as much as some two million groups do.
const most_bits: u64 = 64 << 23;
/// Groups that can't win cost memory. With no more than one of so many it's worth it to read everything twice.
const part = 8;

/// How many cells there are and how far each can count.
pub const Size = struct {
    /// Two to the power of that is how many.
    log2: u6,
    /// Two to the power of that is how many bits each has.
    log2_width: u3,

    /// For at most so many rows, or null if nobody knows. With eight cells for a row, hardly one key of nine shares its
    /// cell even if each row has its own, and then the cells take a small part of what the groups would. If the keys
    /// have ten rows each, groups take as much as these cells, so nobody needs any that count much further than that.
    /// That is another matter once there can't be so many cells.
    pub fn of(most_rows: ?u64) Size {
        const n = most_rows orelse std.math.maxInt(u64);
        const log2_width: u3 = if (n <= most_bits / 4 / 4) 2 else 3;
        const most = std.math.log2_int(u64, most_bits >> log2_width);
        return .{
            .log2 = @min(most, @max(10, @as(u7, std.math.log2_int(u64, @max(1, n))) + 4)),
            .log2_width = log2_width,
        };
    }

    fn len(size: Size) usize {
        return @as(usize, 1) << @intCast(size.log2);
    }

    /// How far a cell counts. One that says this has had so many rows, or more.
    fn full(size: Size) u64 {
        return (@as(u64, 1) << (@as(u6, 1) << size.log2_width)) - 1;
    }
};

pub fn start(
    step: c.Step,
    products: []const c.Product,
    lease: c.Lease,
    workers: usize,
    evaluator: c.Evaluator,
) !c.RunningStep {
    if (step.op.cells.how == .written) return @import("cells_written.zig").start(step, products, lease, workers, evaluator);
    return startWith(step, lease, workers, evaluator, .of(step.op.cells.rows));
}

/// `size`: instead of that which goes by the rows, so that a test has cells that several keys share, or full ones.
pub fn startWith(step: c.Step, lease: c.Lease, workers: usize, evaluator: c.Evaluator, size: Size) !c.RunningStep {
    // It is for attempts with fixed sizes, and these have one. More would each need cells of their own.
    std.debug.assert(workers == 1);
    const a = lease.allocator;
    const s = try a.create(Counting);
    errdefer a.destroy(s);
    s.* = .{ .plan = step.op.cells, .evaluator = evaluator, .lease = lease, .size = size, .workers = undefined };
    s.words = try a.alloc(u64, (size.len() << size.log2_width) / 64);
    @memset(s.words, 0);
    errdefer a.free(s.words);
    s.workers = .{.{ .shared = s, .scratch = .of(a, lease.bytes, workers), .hasher = try .init(a, step.op.cells.keys.len) }};
    return stage.running(Counting, s);
}

const Counting = struct {
    const Reply = stage.Reply(@This());
    pub const can_run_ahead = true;
    plan: c.CellsPlan,
    evaluator: c.Evaluator,
    lease: c.Lease,
    size: Size,
    /// The cells, side by side. Once it's sealed, one bit for each.
    words: []u64 = &.{},
    workers: [1]Worker,

    pub const Worker = struct {
        shared: *Counting,
        scratch: Scratch,
        hasher: Hasher,

        pub fn tile(w: *Worker, input: c.Tile) !Reply {
            const s = w.shared;
            w.scratch.clear();
            const a = w.scratch.allocator();
            const keys = try a.alloc(c.Column, s.plan.keys.len);
            const lease: c.Lease = .{ .allocator = a, .bytes = s.lease.bytes };
            for (keys, s.plan.keys) |*key, program| key.* = try s.evaluator.eval(program, input, lease);
            const width = s.size.log2_width;
            const full = s.size.full();
            var from: usize = 0;
            var lane_room: [rows.block]u32 = undefined;
            while (rows.nextBlock(input, &from, &lane_room)) |lanes| {
                var room: [rows.block]u64 = undefined;
                const cells = room[0..lanes.each.len];
                try w.hasher.of(keys, input, lanes, cells);
                for (cells) |*cell| cell.* = cellOf(cell.*, s.size.len());
                for (cells) |cell| {
                    const word = &s.words[@intCast(cell >> (6 - width))];
                    const at: u6 = @truncate(cell << width);
                    word.* += @as(u64, @intFromBool(word.* >> at & full != full)) << at;
                }
            }
            return .{};
        }
    };

    pub fn seal(s: *Counting) !c.Outcome {
        s.workers[0].scratch.release();
        s.workers[0].hasher.deinit();
        const size = s.size;
        const width = size.log2_width;
        const full = size.full();
        const each = @as(usize, 64) >> width; // cells in a word
        // By how many rows a cell has: how many cells there are.
        var by_count: [256]u64 = @splat(0);
        for (s.words) |word| for (0..each) |i| {
            by_count[@intCast(word >> @intCast(i << width) & full)] += 1;
        };
        const least = leastFor(by_count[0..@intCast(full + 1)]) orelse return .{ .not_proven = .proof };
        // A bit is never behind what it says of its cell, so the bits take the place of the cells.
        const bits = size.len() / 64;
        for (0..bits) |n| {
            var some: u64 = 0;
            for (0..64) |i| {
                const cell = n * 64 + i;
                const count = s.words[cell >> (6 - width)] >> @truncate(cell << width) & full;
                some |= @as(u64, @intFromBool(count >= least)) << @intCast(i);
            }
            s.words[n] = some;
        }
        if (s.lease.allocator.remap(s.words, bits)) |less| s.words = less;
        return .{ .sealed = .{ .cells = .{ .heavy = s.words[0..bits], .least = least } } };
    }

    pub fn deinit(s: *Counting) void {
        const a = s.lease.allocator;
        s.workers[0].scratch.deinit();
        s.workers[0].hasher.deinit();
        a.free(s.words);
        a.destroy(s);
    }
};

/// The smallest number that few enough of the cells with rows have as many, by how many cells there are with each
/// number of rows. With as many cells as `Size` gives them few keys share one, so about as few of the groups are left. The
/// smaller the number, the sooner enough groups have so many rows. The last of these cells are full and may have had
/// more, so nothing above that can be asked for. Null if there is no such number, and it's never less than two: a cell
/// with a row has one.
fn leastFor(by_count: []const u64) ?u64 {
    var used: u64 = 0;
    for (by_count[1..]) |cells| used += cells;
    var left: u64 = 0;
    var least = by_count.len;
    while (least > 2) : (least -= 1) {
        left += by_count[least - 1];
        if (left > used / part) break;
    }
    return if (least == by_count.len) null else least;
}

/// Which of so many cells a key has, a power of two of them, by its hash. Whoever fills or asks them does it here. It
/// isn't by the hash's first bits, since the groups' tables go by those: the keys that are left are those of a few cells,
/// and would all want the same few places there. Nor is it by the last 16, which `cells_written.zig` doesn't keep.
pub inline fn cellOf(hash: u64, cells: usize) u64 {
    return hash << 16 >> @intCast(64 - @as(u7, std.math.log2_int(usize, cells)));
}

/// The hashes of rows' keys, those that `rows.hash` gives them: whether two keys are the same must not be another
/// question here than for the groups. All that count and ask come here. A text in a dictionary is looked at only once
/// for all rows that have it, as long as the dictionary says that it's the same one.
pub const Hasher = struct {
    a: std.mem.Allocator,
    /// By key.
    seen: []Seen,

    const Seen = struct {
        dictionary: ?struct { segment: u64, id: u64 } = null,
        /// By code, or zero.
        hashes: std.ArrayList(u64) = .empty,
    };

    pub fn init(a: std.mem.Allocator, keys: usize) !Hasher {
        const seen = try a.alloc(Seen, keys);
        @memset(seen, .{});
        return .{ .a = a, .seen = seen };
    }

    pub fn deinit(h: *Hasher) void {
        for (h.seen) |*seen| seen.hashes.deinit(h.a);
        h.a.free(h.seen);
        h.seen = &.{};
    }

    pub fn of(h: *Hasher, keys: []const c.Column, input: c.Tile, lanes: rows.Lanes, out: []u64) !void {
        for (keys, h.seen, 0..) |key, *seen, n| {
            const texts = if (key.data == .dictionary and key.data.dictionary.values == .bytes) &key.data.dictionary else {
                rows.hashNext(n == 0, key, lanes, out);
                continue;
            };
            const id = texts.id orelse {
                rows.hashNext(n == 0, key, lanes, out);
                continue;
            };
            const same = if (seen.dictionary) |last| last.segment == input.segment and last.id == id else false;
            if (!same) {
                seen.dictionary = null;
                seen.hashes.clearRetainingCapacity();
                try seen.hashes.appendNTimes(h.a, 0, texts.values.bytes.len);
                seen.dictionary = .{ .segment = input.segment, .id = id };
            }
            const known = seen.hashes.items;
            for (lanes.each, out) |lane, *to| {
                const own = if (c.isSet(key.valid, lane)) blk: {
                    const code = texts.codes[lane];
                    if (known[code] == 0) known[code] = rows.hashText(texts.values.bytes[code]);
                    break :blk known[code];
                } else rows.null_hash;
                to.* = if (n == 0) own else rows.hashWith(to.*, own);
            }
        }
    }
};

/// Those rows of a tile whose key can have as many as `cells.least`, and the first `more` of the others: a bit for each
/// lane, or null if there is none. Of `more` it takes what it has given.
pub fn heavy(
    cells: c.Cells,
    a: std.mem.Allocator,
    hasher: *Hasher,
    keys: []const c.Column,
    input: c.Tile,
    more: *usize,
) !?[]const u64 {
    const keep = try a.alloc(u64, (input.len + 63) / 64);
    @memset(keep, 0);
    var others = more.*;
    defer more.* = others;
    var left: usize = 0;
    var all: usize = 0;
    var from: usize = 0;
    var lane_room: [rows.block]u32 = undefined;
    while (rows.nextBlock(input, &from, &lane_room)) |lanes| {
        var room: [rows.block]u64 = undefined;
        const its = room[0..lanes.each.len];
        try hasher.of(keys, input, lanes, its);
        for (its, lanes.each) |hash, lane| {
            const cell = cellOf(hash, cells.heavy.len * 64);
            const can = cells.heavy[@intCast(cell >> 6)] >> @truncate(cell) & 1;
            const stays = can | @intFromBool(others > 0);
            others -= @intCast(stays - can);
            keep[lane >> 6] |= stays << @truncate(lane);
            left += @intCast(stays);
        }
        all += its.len;
    }
    mark(.group_leaves_out, all - left);
    return if (left == 0) null else keep;
}

test "the smallest number that leaves few enough cells" {
    const t = std.testing;
    // 800 cells have rows, so a hundred may be left. How many are empty doesn't matter.
    try t.expectEqual(2, leastFor(&.{ 9, 700, 60, 40 }));
    try t.expectEqual(3, leastFor(&.{ 9000, 699, 61, 40 }));
    try t.expectEqual(3, leastFor(&.{ 0, 0, 700, 100 }));
    try t.expectEqual(null, leastFor(&.{ 9, 0, 699, 101 }));
    try t.expectEqual(null, leastFor(&.{ 0, 0, 0, 800 }));
    try t.expectEqual(5, leastFor(&.{ 0, 200, 200, 200, 101, 99 }));
    try t.expectEqual(2, leastFor(&.{ 64, 0, 0, 0 })); // without a row nobody has to be left
}

test "keys that share a cell don't share their places in the groups' tables" {
    const t = std.testing;
    const n = 1 << 18;
    const cells = 1 << 6;
    var places: std.StaticBitSet(1 << 12) = .empty;
    var those: usize = 0;
    for (0..n) |i| {
        const x: i64 = @intCast(i);
        const key: c.Column = .{ .data = .{ .int = &.{x} }, .valid = &.{1} };
        var hash: [1]u64 = undefined;
        rows.hashNext(true, key, .of(&.{0}), &hash);
        if (cellOf(hash[0], cells) != 5) continue;
        those += 1;
        places.set(@intCast(hash[0] >> 52));
        // What isn't kept of a hash doesn't matter.
        try t.expectEqual(5, cellOf(hash[0] | std.math.maxInt(u16), cells));
    }
    // As many as there are places, so about five of eight have one. By the same bits it would be one of 64.
    try t.expect(those > 3500 and those < 4700);
    try t.expect(places.count() > places.capacity() / 2);
}

test "there are enough cells for the rows, and never too many" {
    const t = std.testing;
    for ([_]?u64{ 0, 1, 1000, 4_000_000, 1 << 24, (1 << 24) + 1, 1 << 25, (1 << 25) + 1, 1 << 40, null }) |n| {
        const size: Size = .of(n);
        const bits = size.len() << size.log2_width;
        try t.expect(bits <= most_bits and bits >= 64);
        const most = n orelse continue;
        try t.expect(bits == most_bits or size.len() >= 8 * most);
    }
    try t.expectEqual(15, Size.of(1 << 25).full());
    try t.expectEqual(255, Size.of((1 << 25) + 1).full());
    try t.expectEqual(255, Size.of(null).full());
}
