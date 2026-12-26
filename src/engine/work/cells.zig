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
const Codes = @import("block.zig").Codes;
const stage = @import("../stage.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const PerEntry = @import("../per_entry.zig").PerEntry;
const Remembering = @import("results_by_entry.zig").Remembering;
const Lock = @import("turns.zig").Lock;
const mark = @import("../shapes.zig").mark;

/// Groups that can't win cost memory. With no more than one of so many it's worth it to read everything twice.
const part = 8;
/// More groups than this needn't be left if some keys have far more rows than most: that many fit into a worker's cache,
/// or for each group that is wanted there are so many.
const enough_left = 1 << 16;
const enough_each = 16;
/// Far more: so many times one row more than a cell has on average. That many don't come together from keys that share
/// one by chance.
const far = 8;

/// How many cells there are and how far each can count.
pub const Size = struct {
    /// Two to the power of that is how many.
    log2: u6,
    /// Two to the power of that is how many bits each has.
    log2_width: u3,

    /// For at most so many rows, or null if nobody knows, in so many bytes at most. With eight cells for a row, hardly one key of nine shares its
    /// cell even if each row has its own, and then the cells take a small part of what the groups would. If the keys
    /// have ten rows each, groups take as much as these cells, so nobody needs any that count much further than that.
    /// That is another matter once there can't be so many cells. And if it is `values` that are wanted, up to so many in a
    /// group, each row takes memory of its own later on, however many a group has. So then a full cell must have at least
    /// as many rows as could matter.
    pub fn of(most_rows: ?u64, values: ?u64, most_bytes: usize) Size {
        const n = most_rows orelse std.math.maxInt(u64);
        const most_bits = @as(u64, most_bytes) * 8;
        const log2_width: u3 = if (values) |all| switch (@min(n, all)) {
            0...15 => 2,
            16...255 => 3,
            else => 4,
        } else if (n <= most_bits / 4 / 4) 2 else 3;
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
    return switch (step.op.cells.how) {
        .written => @import("cells_written.zig").start(step, products, lease, workers, evaluator),
        .in_cells => |most| startWith(step, lease, workers, evaluator, .of(step.op.cells.rows, step.op.cells.values, most)),
    };
}

/// `size`: instead of that which goes by the rows, so that a test has cells that several keys share, or full ones.
pub fn startWith(step: c.Step, lease: c.Lease, workers: usize, evaluator: c.Evaluator, size: Size) !c.RunningStep {
    const a = lease.allocator;
    const s = try a.create(Counting);
    s.* = .{ .plan = step.op.cells, .lease = lease, .size = size };
    errdefer s.deinit();
    s.words = try a.alloc(u64, (size.len() << size.log2_width) / 64);
    @memset(s.words, 0);
    s.by_part = try a.alloc(usize, if (size.log2_width > 3) 1 << 16 else 1 << 8);
    @memset(s.by_part, 0);
    // Each region has at least as many cells as a word has bits.
    s.regions = @min(most_regions, s.words.len >> size.log2_width);
    if (workers > 1) {
        s.locks = try a.alloc(Lock, s.regions);
        @memset(s.locks, .{});
    }
    s.workers = try a.alloc(Counting.Worker, workers);
    var made: usize = 0;
    errdefer s.workers = freeFrom(a, s.workers, made);
    for (s.workers) |*w| {
        w.* = .{
            .shared = s,
            .scratch = .of(a, lease.bytes, workers),
            .asked = try .init(a, evaluator, s.plan, lease.bytes, workers),
            .hasher = undefined,
        };
        errdefer w.asked.deinit(a);
        w.hasher = try .init(a, s.plan.keys.len);
        errdefer w.hasher.deinit();
        if (workers > 1) {
            w.waiting = try a.alloc([wait]u32, s.regions);
            errdefer a.free(w.waiting);
            w.waits = try a.alloc(u32, s.regions);
            @memset(w.waits, 0);
        }
        made += 1;
    }
    return stage.running(Counting, s);
}

/// Only the first `made` of these workers have anything. Nobody has any after this.
fn freeFrom(a: std.mem.Allocator, workers: []Counting.Worker, made: usize) []Counting.Worker {
    for (workers[0..made]) |*w| w.deinit(a);
    a.free(workers);
    return &.{};
}

/// The cells are divided into so many regions at most, each with a lock. One of 64 MiB fits into a worker's cache.
const most_regions = 64;
/// So many rows of a region wait until their worker adds them. Then it needs the lock and the region's lines only once for
/// all of them.
const wait = 512;

const Counting = struct {
    const Reply = stage.Reply(@This());
    pub const can_run_ahead = true;
    plan: c.CellsPlan,
    lease: c.Lease,
    size: Size,
    /// The cells, side by side. Once it's sealed, one bit for each.
    words: []u64 = &.{},
    regions: usize = 0,
    /// For each region, unless there is only one worker: whoever has it adds to the cells there.
    locks: []Lock = &.{},
    workers: []Worker = &.{},
    /// Of how many regions somebody has begun to look at the cells, and then to make bits of them.
    begun: [2]std.atomic.Value(usize) = @splat(.init(0)),
    /// How many bytes of the cells have each value, or how many cells if one has more than a byte.
    by_part: []usize = &.{},

    pub const Worker = struct {
        shared: *Counting,
        scratch: Scratch,
        asked: Asked,
        hasher: Hasher,
        /// For each region, the cells of rows that this worker has yet to add, and how many those are.
        waiting: [][wait]u32 = &.{},
        waits: []u32 = &.{},
        round: enum { add, look, mark } = .add,

        fn deinit(w: *Worker, a: std.mem.Allocator) void {
            w.scratch.deinit();
            w.asked.deinit(a);
            w.hasher.deinit();
            w.freeWaiting(a);
        }

        fn freeWaiting(w: *Worker, a: std.mem.Allocator) void {
            a.free(w.waiting);
            a.free(w.waits);
            w.waiting = &.{};
            w.waits = &.{};
        }

        pub fn tile(w: *Worker, input: c.Tile) !Reply {
            const s = w.shared;
            w.scratch.clear();
            const a = w.scratch.allocator();
            const keys = try w.asked.keys(s.plan, input, .{ .allocator = a, .bytes = s.lease.bytes });
            var from: usize = 0;
            var lane_room: [rows.block]u32 = undefined;
            while (rows.nextBlock(input, &from, &lane_room)) |lanes| {
                var room: [rows.block]u64 = undefined;
                const cells = room[0..lanes.each.len];
                try w.hasher.of(keys, input, lanes, cells);
                for (cells) |*cell| cell.* = cellOf(cell.*, s.size.len());
                if (s.locks.len == 0) {
                    for (cells) |cell| s.add(cell);
                } else for (cells) |cell| {
                    const region = cell >> s.regionBits();
                    const n = &w.waits[@intCast(region)];
                    w.waiting[@intCast(region)][n.*] = @intCast(cell & (@as(u64, 1) << s.regionBits()) - 1);
                    n.* += 1;
                    if (n.* == wait) w.addThose(@intCast(region));
                }
            }
            return .{};
        }

        /// The rows of a region that have waited. In which order they come changes nothing.
        fn addThose(w: *Worker, region: usize) void {
            const s = w.shared;
            const first = @as(u64, region) << s.regionBits();
            s.locks[region].take();
            defer s.locks[region].give();
            for (w.waiting[region][0..w.waits[region]]) |cell| s.add(first | cell);
            w.waits[region] = 0;
        }

        /// Everybody adds what still waits. Then all look how many rows the cells have, and when that is known, which of
        /// them have enough.
        pub fn drain(w: *Worker) !c.Drained {
            const s = w.shared;
            switch (w.round) {
                .add => {
                    for (w.waits, 0..) |n, region| if (n > 0) w.addThose(region);
                    w.freeWaiting(s.lease.allocator);
                    w.round = .look;
                    return .again;
                },
                .look => {
                    if (s.size.log2_width > 3) try w.lookAt(u16, 1) else try w.lookAt(u8, 4);
                    w.round = .mark;
                    return .again;
                },
                .mark => {
                    const least = s.leastRows() orelse return .done; // `seal` says so
                    const width = s.size.log2_width;
                    const each: u6 = @as(u6, 8) >> width; // cells in a byte, or none if one takes more
                    var enough_in: [256]u8 = undefined;
                    if (each > 0) for (&enough_in, 0..) |*bits, byte| {
                        bits.* = 0;
                        for (0..each) |i| bits.* |= @as(u8, @intFromBool(s.countIn(byte, i) >= least)) << @intCast(i);
                    };
                    while (s.next(1)) |region| {
                        // A bit is never behind what it says of its cell, so the bits take the place of the cells.
                        const words = s.wordsOf(region);
                        for (0..words.len >> width) |n| {
                            var bits: u64 = 0;
                            for (0..@as(usize, 1) << width) |k| {
                                const word = words[(n << width) + k];
                                if (each == 0) {
                                    inline for (0..4) |i|
                                        bits |= @as(u64, @intFromBool(@as(u16, @truncate(word >> 16 * i)) >= least)) << @intCast(4 * k + i);
                                } else inline for (0..8) |i|
                                    bits |= @as(u64, enough_in[@as(u8, @truncate(word >> 8 * i))]) << @intCast((8 * k + i) * each);
                            }
                            words[n] = bits;
                        }
                    }
                    return .done;
                },
            }
        }

        /// How often each number is there. Most cells have the same few, and in one list each of a word would wait for the
        /// one before it, so bytes have `lists`.
        fn lookAt(w: *Worker, comptime Each: type, comptime lists: usize) !void {
            const s = w.shared;
            const a = s.lease.allocator;
            const own = try a.create([lists][1 << @bitSizeOf(Each)]usize);
            defer a.destroy(own);
            own.* = @splat(@splat(0));
            while (s.next(0)) |region| for (s.wordsOf(region)) |word| {
                inline for (0..64 / @bitSizeOf(Each)) |i| own[i % lists][@as(Each, @truncate(word >> @bitSizeOf(Each) * i))] += 1;
            };
            for (s.by_part, 0..) |*all, each| {
                var n: usize = 0;
                for (own) |*list| n += list[each];
                if (n > 0) _ = @atomicRmw(usize, all, .Add, n, .monotonic);
            }
        }
    };

    inline fn add(s: *Counting, cell: u64) void {
        const width = s.size.log2_width;
        const full = s.size.full();
        const word = &s.words[@intCast(cell >> (6 - width))];
        const at: u6 = @truncate(cell << width);
        word.* += @as(u64, @intFromBool(word.* >> at & full != full)) << at;
    }

    /// Two to the power of this is how many cells a region has.
    fn regionBits(s: *const Counting) u6 {
        return s.size.log2 - @as(u6, std.math.log2_int(usize, s.regions));
    }

    fn wordsOf(s: *const Counting, region: usize) []u64 {
        const each = s.words.len / s.regions;
        return s.words[region * each ..][0..each];
    }

    fn next(s: *Counting, look: usize) ?usize {
        const region = s.begun[look].fetchAdd(1, .monotonic);
        return if (region < s.regions) region else null;
    }

    /// How many rows cell number `i` of a byte has.
    fn countIn(s: *const Counting, byte: usize, i: usize) u64 {
        return byte >> @intCast(i << s.size.log2_width) & s.size.full();
    }

    fn leastRows(s: *const Counting) ?u64 {
        // By how many rows a cell has: how many cells there are.
        var room: [256]usize = @splat(0);
        const by_count = if (s.size.log2_width > 3) s.by_part else blk: {
            for (s.by_part, 0..) |n, byte| for (0..@as(usize, 8) >> s.size.log2_width) |i| {
                room[@intCast(s.countIn(byte, i))] += n;
            };
            break :blk room[0..@intCast(s.size.full() + 1)];
        };
        const least = leastFor(by_count, s.plan.wanted, s.plan.values != null) orelse return null;
        return if (least > s.plan.values orelse least) null else least;
    }

    pub fn seal(s: *Counting) !c.Outcome {
        const a = s.lease.allocator;
        s.workers = freeFrom(a, s.workers, s.workers.len);
        const least = s.leastRows() orelse return .{ .not_proven = .proof };
        const bits = s.size.len() / 64;
        const each = bits / s.regions;
        for (1..s.regions) |region| std.mem.copyForwards(u64, s.words[region * each ..][0..each], s.wordsOf(region)[0..each]);
        if (a.remap(s.words, bits)) |less| s.words = less;
        return .{ .sealed = .{ .cells = .{ .heavy = s.words[0..bits], .least = least } } };
    }

    pub fn deinit(s: *Counting) void {
        const a = s.lease.allocator;
        s.workers = freeFrom(a, s.workers, s.workers.len);
        a.free(s.locks);
        a.free(s.by_part);
        a.free(s.words);
        a.destroy(s);
    }
};

/// How many rows a cell must have to be left, by how many cells there are with each number of rows. Null if there is no
/// such number. The last of these cells are full and may have had more, so nothing above that can be asked for. And it's
/// never less than two: a cell with a row has one.
///
/// It is the smallest number that few enough of the cells with rows have as many. With as many cells as `Size` gives
/// them few keys share one, so about as few of the groups are left. The smaller the number, the sooner enough groups
/// have so many rows. But over many millions of keys one of eight is still a lot. So if some cells have far more rows
/// than others, only those are left, and still many more than are wanted.
///
/// If there are only some of those, others may be left as well, but no more in all than fit into a worker's cache. Then
/// it is less certain that enough groups have so many rows. So it takes cells with that many times more again: then one
/// of the few keys in each has far more rows than a cell has on average. With `values` that says nothing about how many
/// a group has.
fn leastFor(by_count: []const usize, wanted: usize, values: bool) ?u64 {
    var used: u64 = 0;
    var all_rows: u64 = 0;
    for (by_count[1..], 1..) |cells, n| {
        used += cells;
        all_rows += @as(u64, cells) * n;
    }
    const some = @as(u64, wanted) *| enough_each;
    const enough = @max(enough_left, some);
    const all_cells = used + by_count[0];
    const many = far * (all_rows + all_cells);
    var left: u64 = 0;
    var very_large = false; // whether `some` cells or more have that many times more again
    var least = by_count.len;
    while (least > 2) : (least -= 1) {
        const more = left + by_count[least - 1];
        const rows_each = (least - 1) * all_cells;
        if (more > used / part or very_large and more > enough and rows_each < many) break;
        left = more;
        if (left >= enough and rows_each >= many) {
            least -= 1;
            break;
        }
        very_large = very_large or !values and left >= some and rows_each >= far * many;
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

/// What a worker has found out about each entry of the dictionary that the only key has now. Zero as long as no row has
/// asked for it.
pub fn ByCode(comptime T: type) type {
    return struct {
        const Self = @This();
        a: std.mem.Allocator,
        known: PerEntry(T) = .{},

        pub fn deinit(b: *Self) void {
            b.known.deinit(b.a);
        }

        /// Whether the last tile had this dictionary too.
        pub fn has(b: *const Self, codes: Codes, segment: u64) bool {
            const last = b.known.whose orelse return false;
            return last.segment == segment and last.id == codes.dictionary.id.?;
        }

        /// Get ready for a tile with this dictionary, which may be that of the last one.
        pub fn begin(b: *Self, codes: Codes, segment: u64) !void {
            const how = try b.known.start(b.a, segment, codes.dictionary, std.math.maxInt(usize), 0);
            std.debug.assert(how != .too_many);
        }

        /// Find out what isn't known yet of the values that some rows have. `as.of` makes it from a key's hash.
        pub fn learn(b: *Self, key: c.Column, places: []const u32, lanes: rows.Lanes, as: anytype) void {
            var new_places: [rows.block]u32 = undefined;
            var new_lanes: [rows.block]u32 = undefined;
            var n: usize = 0;
            for (places, lanes.each) |place, lane| if (b.known.of[place] == 0) {
                new_places[n] = place;
                new_lanes[n] = lane;
                n += 1;
            };
            if (n == 0) return;
            var hashes: [rows.block]u64 = undefined;
            rows.hashNext(true, key, .of(new_lanes[0..n]), hashes[0..n]);
            for (new_places[0..n], hashes[0..n]) |place, hash| b.known.of[place] = as.of(hash);
        }
    };
}

/// What both ways to count ask of each row before they count it. One worker's.
pub const Asked = struct {
    programs: Remembering,

    pub fn init(a: std.mem.Allocator, evaluator: c.Evaluator, plan: c.CellsPlan, memory: usize, workers: usize) !Asked {
        const programs = try std.mem.concat(a, c.ProgramId, &.{ plan.keys, plan.can_fail });
        defer a.free(programs);
        return .{ .programs = try .init(a, evaluator, programs, memory, workers) };
    }

    pub fn deinit(q: *Asked, a: std.mem.Allocator) void {
        q.programs.deinit(a);
    }

    /// The keys that are counted, if none of the grouping's fails for any of these rows.
    pub fn keys(q: *Asked, plan: c.CellsPlan, input: c.Tile, lease: c.Lease) ![]const c.Column {
        return q.evaluated(plan, input, lease) catch |err| switch (err) {
            error.OutOfMemory, error.Canceled, error.ColumnNotRead => err,
            else => if (try q.programs.evaluator.earliest(plan.can_fail, input, lease)) |first| first.err else err,
        };
    }

    fn evaluated(q: *Asked, plan: c.CellsPlan, input: c.Tile, lease: c.Lease) ![]const c.Column {
        const columns = try lease.allocator.alloc(c.Column, plan.keys.len);
        for (columns, plan.keys) |*column, program| column.* = try q.programs.eval(program, input, lease);
        for (plan.can_fail) |program| {
            if (std.mem.indexOfScalar(c.ProgramId, plan.keys, program) == null) _ = try q.programs.eval(program, input, lease);
        }
        return columns;
    }
};

/// The codes of the only key. Null if there are more keys or it doesn't come as codes, or if they have no name: what is
/// known of a dictionary that only one tile has is of no use to the next.
pub fn codesOf(keys: []const c.Column) ?Codes {
    if (keys.len != 1) return null;
    const codes = Codes.of(keys[0]) orelse return null;
    return if (codes.dictionary.id == null) null else codes;
}

/// Which rows one worker goes on with, once it is known which keys can have as many rows as `cells.least`.
pub const Sieve = struct {
    cells: c.Cells,
    /// So many of the other rows stay too, the first ones.
    more: usize,
    hasher: Hasher,
    /// One if the value can't have as many rows, and two if it can.
    can: ByCode(u8),

    pub fn init(a: std.mem.Allocator, cells: c.Cells, keys: usize, more: usize) !Sieve {
        return .{ .cells = cells, .more = more, .hasher = try .init(a, keys), .can = .{ .a = a } };
    }

    pub fn deinit(s: *Sieve) void {
        s.hasher.deinit();
        s.can.deinit();
    }

    /// One bit: whether a key with this hash can have enough rows.
    inline fn canHave(s: *const Sieve, hash: u64) u64 {
        const cell = cellOf(hash, s.cells.heavy.len * 64);
        return s.cells.heavy[@intCast(cell >> 6)] >> @truncate(cell) & 1;
    }

    pub fn of(s: *const Sieve, hash: u64) u8 {
        return @intCast(1 + s.canHave(hash));
    }

    /// A bit for each lane of a tile, or null if no row stays.
    pub fn keep(s: *Sieve, a: std.mem.Allocator, keys: []const c.Column, input: c.Tile) !?[]const u64 {
        const bits = try a.alloc(u64, (input.len + 63) / 64);
        @memset(bits, 0);
        const by_code = codesOf(keys);
        if (by_code) |codes| try s.can.begin(codes, input.segment);
        var left: usize = 0;
        var all: usize = 0;
        var from: usize = 0;
        var lane_room: [rows.block]u32 = undefined;
        while (rows.nextBlock(input, &from, &lane_room)) |lanes| {
            var can_room: [rows.block]u8 = undefined;
            const can = can_room[0..lanes.each.len];
            if (by_code) |codes| {
                var buffer: [rows.block]u32 = undefined;
                const places = codes.places(lanes, &buffer);
                var known: u8 = 1;
                for (can, places) |*to, place| {
                    to.* = s.can.known.of[place];
                    known = @min(known, to.*);
                }
                if (known == 0) {
                    s.can.learn(keys[0], places, lanes, s);
                    for (can, places) |*to, place| to.* = s.can.known.of[place];
                }
            } else {
                var room: [rows.block]u64 = undefined;
                const hashes = room[0..lanes.each.len];
                try s.hasher.of(keys, input, lanes, hashes);
                for (can, hashes) |*to, hash| to.* = s.of(hash);
            }
            for (can, lanes.each) |known, lane| {
                const has = known - 1;
                const stays = has | @intFromBool(s.more > 0);
                s.more -= stays - has;
                bits[lane >> 6] |= @as(u64, stays) << @truncate(lane);
                left += stays;
            }
            all += can.len;
        }
        mark(.group_leaves_out, all - left);
        return if (left == 0) null else bits;
    }
};

test "the smallest number that leaves few enough cells" {
    const t = std.testing;
    // 800 cells have rows, so a hundred may be left. How many are empty doesn't matter.
    try t.expectEqual(2, leastFor(&.{ 9, 700, 60, 40 }, 1, false));
    try t.expectEqual(3, leastFor(&.{ 9000, 699, 61, 40 }, 1, false));
    try t.expectEqual(3, leastFor(&.{ 0, 0, 700, 100 }, 1, false));
    try t.expectEqual(null, leastFor(&.{ 9, 0, 699, 101 }, 1, false));
    try t.expectEqual(null, leastFor(&.{ 0, 0, 0, 800 }, 1, false));
    try t.expectEqual(5, leastFor(&.{ 0, 200, 200, 200, 101, 99 }, 1, false));
    try t.expectEqual(2, leastFor(&.{ 64, 0, 0, 0 }, 1, false)); // without a row nobody has to be left
}

test "of very many cells only those with far more rows than the others are left" {
    const t = std.testing;
    var cells: [256]usize = @splat(0);
    cells[0] = 1 << 23;
    cells[1] = 1 << 23;
    // A cell has a row on average, or somewhat less than two with those here. So far more is 16.
    cells[12] = 100_000;
    cells[17] = 30_000;
    cells[90] = 40_000;
    cells[255] = 10_000;
    try t.expectEqual(17, leastFor(&cells, 10, false));
    try t.expectEqual(17, leastFor(&cells, 80_000 / enough_each, false));
    // More are wanted, or as many have to come from cells that keys may share.
    try t.expectEqual(2, leastFor(&cells, 80_000 / enough_each + 1, false));
    cells[17] = 0;
    cells[15] = 30_000;
    // 10,000 cells have far more rows again, so that some keys have as many as can be asked for. Others may be left only
    // as long as they are few in all.
    try t.expectEqual(16, leastFor(&cells, 10, false));
    try t.expectEqual(16, leastFor(&cells, 10_000 / enough_each, false));
    try t.expectEqual(2, leastFor(&cells, 10_000 / enough_each + 1, false));
    try t.expectEqual(2, leastFor(&cells, 10, true)); // so many rows, but maybe one value
    // With 100 rows a cell may well have ten keys, and none that has far more than others.
    var fewer = cells;
    std.mem.swap(usize, &fewer[100], &fewer[255]);
    std.mem.swap(usize, &fewer[14], &fewer[15]);
    try t.expectEqual(2, leastFor(&fewer, 10, false));
    // Even so not more than one of eight.
    cells[17] = 30_000;
    cells[1] = 80_000 * 8 - 210_000;
    try t.expectEqual(17, leastFor(&cells, 10, false));
    cells[1] -= 1;
    try t.expectEqual(18, leastFor(&cells, 10, false));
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
    for ([_]usize{ 64 << 20, 16 << 20, 4 << 10 }) |bytes| {
        for ([_]?u64{ 0, 1, 1000, 4_000_000, 1 << 24, (1 << 24) + 1, 1 << 25, (1 << 25) + 1, 1 << 40, null }) |n| {
            const size: Size = .of(n, null, bytes);
            const its = (size.len() << size.log2_width) / 8;
            try t.expect(its <= bytes and its >= 8);
            const most = n orelse continue;
            try t.expect(its == bytes or size.len() >= 8 * most);
            // Eight bytes for each row are enough, so whoever has room for these needs no other size.
            try t.expect(its <= @max(512, 8 *| most));
        }
        try t.expectEqual(15, Size.of(bytes / 2, null, bytes).full());
        try t.expectEqual(255, Size.of(bytes / 2 + 1, null, bytes).full());
        try t.expectEqual(255, Size.of(null, null, bytes).full());
        // If values are wanted, a full cell has as many rows as any group can have of them, or as there are.
        for ([_]?u64{ 200, 254, 255, 1 << 40, null }) |n| for ([_]u64{ 0, 200, 254, 255, 1000, std.math.maxInt(u64) }) |values| {
            const size: Size = .of(n, values, bytes);
            try t.expect((size.len() << size.log2_width) / 8 <= bytes);
            const matter = @min(values, n orelse values);
            try t.expectEqual(@as(u64, if (matter > 255) 65535 else if (matter > 15) 255 else 15), size.full());
        };
    }
}
