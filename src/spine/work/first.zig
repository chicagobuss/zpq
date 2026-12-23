//! Which keys come first? `GROUP BY k ORDER BY k LIMIT 3` wants three groups, however many there are. This looks at the
//! keys alone. What reads the rows again to group them then needs only those with one of these keys.
//!
//! A worker holds little more than the keys that are wanted. Once it has so many, every row whose key comes after the
//! last of them can go, and so can one that has that key itself: it is there already.
//!
//! Where the read goes best first, a point comes after which nothing better can follow, and the rest need not be read.
//! And where many rows have only a few keys, this isn't worth it. What a footer promises need not be true, and what is
//! never read can't be damaged, so neither may depend on which worker was quick. Hence each segment's keys stay by
//! themselves until all segments before it are in, and only those before it have a say.

const std = @import("std");
const c = @import("../contract.zig");
const rows = @import("rows.zig");
const groups = @import("groups.zig");
const sort = @import("sort.zig");
const stage = @import("../stage.zig");
const Lock = @import("turns.zig").Lock;
const Scratch = @import("../../core/scratch.zig").Scratch;
const mark = @import("../shapes.zig").mark;
const Part = groups.Part;

/// If so many rows that are kept don't have as many keys as are wanted, there are only a few in all. Then it is no use to
/// look for the first of them, and another plan takes over.
const many_rows = 128 << 10;
/// So many keys more than are wanted come together, at the least, before the last of them are dropped.
const least_more = 64;

pub fn start(step: c.Step, _: []const c.Product, lease: c.Lease, workers: usize, evaluator: c.Evaluator) !c.RunningStep {
    const a = lease.allocator;
    const s = try a.create(First);
    errdefer a.destroy(s);
    const plan = step.op.group;
    s.* = .{
        .key = .{ .expr = plan.keys[0], .direction = plan.loop.first.direction, .nulls = plan.loop.first.nulls },
        .wanted = plan.loop.first.wanted,
        .evaluator = evaluator,
        .a = a,
        .layout = try .init(a, step.schema, &.{}, &.{}, false),
        .workers = &.{},
        .found = .{ .schema = step.schema },
    };
    errdefer s.free();
    s.workers = try a.alloc(First.Worker, workers);
    for (s.workers) |*w| w.* = .{ .shared = s, .scratch = .of(a, lease.bytes, workers), .kept = .init(a, &s.layout) };
    s.found.list = try a.alloc(Part, 1);
    s.found.list[0] = .init(a, &s.layout);
    return stage.running(First, s);
}

const First = struct {
    const Reply = stage.Reply(@This());
    key: c.SortKey,
    wanted: usize,
    evaluator: c.Evaluator,
    a: std.mem.Allocator,
    layout: groups.Layout,
    workers: []Worker,
    /// The first keys of all segments that are through.
    found: groups.Parts,

    // Under the lock:
    lock: Lock = .{},
    /// The segments before this one are all in `found`.
    next: u64 = 0,
    /// What segment `next` and those after it brought, as far as they have ended.
    waiting: std.ArrayList(?Segment) = .empty,
    /// How many rows are behind what is in `found`.
    seen: u64 = 0,
    /// Nothing more counts: there was enough, or no use in going on, or putting segments together failed halfway.
    /// Doing that again could say something else.
    over: bool = false,

    const Segment = struct { kept: Part, seen: u64, rest: c.Rest };

    pub const Worker = struct {
        shared: *First,
        scratch: Scratch,
        /// The first keys of the segment that it is in.
        kept: Part,
        /// Whether keys were dropped already, and the first so many are in order.
        full: bool = false,
        /// How many rows of the segment were kept.
        seen: u64 = 0,

        pub fn tile(w: *Worker, input: c.Tile) !Reply {
            const s = w.shared;
            w.scratch.clear();
            const lease: c.Lease = .{ .allocator = w.scratch.allocator(), .bytes = 0 };
            const key: [1]c.Column = .{try s.evaluator.eval(s.key.expr, input, lease)};
            var from: usize = 0;
            while (from < input.len) : (from += rows.block) {
                const n = @min(rows.block, input.len - from);
                var room: [rows.block]u32 = undefined;
                const some = w.wanted(&key, input.keep, from, n, &room);
                if (some.len == 0) continue;
                const lanes: rows.Lanes = .of(some);
                var hashes: [rows.block]u64 = undefined;
                var numbers: [rows.block]u32 = undefined;
                rows.hash(.{ .columns = &key }, lanes.indices(), .equal, hashes[0..some.len], null);
                try w.kept.findAll(&key, input, lanes, hashes[0..some.len], numbers[0..some.len]);
                const most = if (w.full) s.wanted +| @max(s.wanted, least_more) else s.wanted;
                if (w.kept.len() >= most) {
                    try s.drop(&w.kept);
                    w.full = true;
                }
            }
            return .{};
        }

        /// The lanes, among `n` from `from` on, whose key can still be one of the first.
        fn wanted(w: *Worker, key: []const c.Column, keep: []const u64, from: usize, n: usize, room: *[rows.block]u32) []const u32 {
            const s = w.shared;
            var all: [rows.block / 64]u64 = undefined;
            const words = (n + 63) / 64;
            for (all[0..words], 0..) |*word, i| {
                const last = n - i * 64;
                word.* = if (last < 64) (@as(u64, 1) << @intCast(last)) - 1 else std.math.maxInt(u64);
                if (keep.len > 0) word.* &= keep[from / 64 + i];
                w.seen += @popCount(word.*);
            }
            var some: [rows.block / 64]u64 = undefined;
            const left = if (w.full) left: {
                mark(.first_keys_only, n);
                sort.filterChunk((&s.key)[0..1], key, &w.kept, s.wanted - 1, from, n, all[0..words], true, some[0..words]);
                break :left &some;
            } else &all;
            var len: usize = 0;
            for (left[0..words], 0..) |word, i| {
                var bits = word;
                while (bits != 0) : (bits &= bits - 1) {
                    room[len] = @intCast(from + i * 64 + @ctz(bits));
                    len += 1;
                }
            }
            return room[0..len];
        }

        pub fn endSegment(w: *Worker, segment: u64, rest: ?c.Rest) !Reply {
            const s = w.shared;
            s.lock.take();
            defer s.lock.give();
            if (s.over) return .{};
            const n: usize = @intCast(segment - s.next);
            while (s.waiting.items.len <= n) try s.waiting.append(s.a, null);
            s.waiting.items[n] = .{ .kept = w.kept, .seen = w.seen, .rest = rest orelse .{} };
            w.kept = .init(s.a, &s.layout);
            w.full = false;
            w.seen = 0;
            // A segment that found no room to wait here fails alone. Those before it may still be enough.
            errdefer s.over = true;
            const reply = try s.settle();
            s.over = reply.enough != null or reply.flow == .not_proven;
            return reply;
        }
    };

    /// Put together what is in without a gap. The answer names the last segment that matters, once that is certain.
    fn settle(s: *First) !Reply {
        const found = &s.found.list[0];
        while (s.waiting.items.len > 0) {
            const segment = if (s.waiting.items[0]) |*segment| segment else return .{};
            for (0..segment.kept.len()) |group| _ = try found.take(&segment.kept, group);
            if (found.len() >= s.wanted) try s.drop(found);
            s.seen += segment.seen;
            const best = segment.rest.best;
            segment.kept.deinit();
            _ = s.waiting.orderedRemove(0);
            s.next += 1;
            if (found.len() < s.wanted) {
                if (s.seen >= many_rows) return .{ .flow = .{ .not_proven = .proof } };
                continue;
            }
            const column = best orelse continue;
            // Another row with the last key changes nothing.
            if (s.order(found.value(0, s.wanted - 1), rows.value(column, 0)) != .gt) return .{ .enough = s.next - 1 };
        }
        return .{};
    }

    fn order(s: *const First, x: ?rows.Value, y: ?rows.Value) std.math.Order {
        return rows.order(x, y, s.key.direction == .desc, s.key.nulls == .first);
    }

    /// Drop all but the first `wanted` keys, and number those in their order.
    fn drop(s: *First, part: *Part) !void {
        const numbers = try s.a.alloc(u32, part.len());
        defer s.a.free(numbers);
        for (numbers, 0..) |*number, i| number.* = @intCast(i);
        const By = struct { s: *const First, part: *const Part };
        std.mem.sortUnstable(u32, numbers, By{ .s = s, .part = part }, struct {
            fn before(by: By, x: u32, y: u32) bool {
                return by.s.order(by.part.value(0, x), by.part.value(0, y)) == .lt;
            }
        }.before);
        var kept: Part = .init(s.a, &s.layout);
        errdefer kept.deinit();
        for (numbers[0..@min(numbers.len, s.wanted)]) |number| _ = try kept.take(part, number);
        part.deinit();
        part.* = kept;
    }

    pub fn seal(s: *First) !c.Outcome {
        // What still waits, or is with a worker, comes after there was enough.
        std.debug.assert(s.over or s.waiting.items.len == 0);
        s.letGo();
        try s.found.list[0].finish();
        try s.found.count(s.a);
        try s.found.number(s.a, 0, 1);
        return .{ .sealed = .{ .groups = s.found.table() } };
    }

    pub fn deinit(s: *First) void {
        s.free();
        s.a.destroy(s);
    }

    /// Whoever reads the result does so for as long as the next read takes. Only the result is held until then.
    fn letGo(s: *First) void {
        for (s.workers) |*w| {
            w.scratch.deinit();
            w.kept.deinit();
        }
        s.a.free(s.workers);
        s.workers = &.{};
        for (s.waiting.items) |*segment| if (segment.*) |*one| one.kept.deinit();
        s.waiting.clearAndFree(s.a);
    }

    fn free(s: *First) void {
        s.letGo();
        s.found.deinit(s.a);
        s.layout.deinit(s.a);
    }
};

const t = std.testing;

/// Some segments of keys, and what a footer says of each: the best key, true or not.
fn Input(comptime lane: c.Lane) type {
    return struct {
        const Self = @This();
        const Key = ?rows.Of(lane);
        /// By visit, the one with the best key first.
        segments: []const []const Key,
        best: []const Key,

        fn random(a: std.mem.Allocator, r: std.Random, by: c.SortKey, different: usize, honest: bool) !Self {
            const segments = try a.alloc([]Key, 9);
            for (segments, 0..) |*segment, i| {
                segment.* = try a.alloc(Key, 1 + r.uintLessThan(usize, 3000));
                // Each has a part of all keys, and those overlap.
                for (segment.*) |*key| key.* = if (r.uintLessThan(u16, 900) == 0) null else //
                    try made(a, (i * 7 % 9) * different / 12 + r.uintLessThan(usize, different / 3));
            }
            const best = try a.alloc(Key, segments.len);
            const By = struct {
                by: c.SortKey,
                fn before(x: @This(), one: []Key, other: []Key) bool {
                    return x.first(bestOf(x, one), bestOf(x, other));
                }
                fn first(x: @This(), one: Key, other: Key) bool {
                    return rows.order(value(one), value(other), x.by.direction == .desc, x.by.nulls == .first) == .lt;
                }
                fn bestOf(x: @This(), segment: []const Key) Key {
                    var least = segment[0];
                    for (segment[1..]) |key| if (x.first(key, least)) {
                        least = key;
                    };
                    return least;
                }
            };
            std.mem.sort([]Key, segments, By{ .by = by }, By.before);
            for (segments, best) |segment, *one| one.* = By.bestOf(.{ .by = by }, segment);
            if (!honest) for (best[1..]) |*one| {
                if (r.boolean()) one.* = best[r.uintLessThan(usize, best.len)];
            };
            return .{ .segments = segments, .best = best };
        }

        /// Six in a hundred are doubles that need care.
        fn made(a: std.mem.Allocator, n: usize) !Key {
            return switch (lane) {
                .int => @as(i64, @intCast(n)) * 3 - 100,
                .double => switch (n % 100) {
                    0 => 0.0,
                    1 => -0.0,
                    2 => std.math.nan(f64),
                    3 => -std.math.nan(f64),
                    4 => std.math.inf(f64),
                    5 => -std.math.inf(f64),
                    else => @as(f64, @floatFromInt(n)) / 8 - 5,
                },
                .bytes => try std.fmt.allocPrint(a, "key {d}", .{n}),
                else => comptime unreachable,
            };
        }

        fn value(key: Key) ?rows.Value {
            return if (key) |x| @unionInit(rows.Value, @tagName(lane), x) else null;
        }

        /// The first keys of the first `n` segments, as anybody would find them.
        fn first(input: Self, a: std.mem.Allocator, by: c.SortKey, wanted: usize, n: usize) ![]const ?rows.Value {
            var all: std.ArrayList(?rows.Value) = .empty;
            for (input.segments[0..n]) |segment| for (segment, 0..) |key, i| if (kept(i)) try all.append(a, value(key));
            return firstOf(all.items, by, wanted);
        }

        fn kept(i: usize) bool {
            return i % 5 != 3;
        }

        fn column(a: std.mem.Allocator, keys: []const Key, coded: bool) !c.Column {
            const valid = try a.alloc(u64, keys.len / 64 + 1);
            @memset(valid, 0);
            const values = try a.alloc(rows.Of(lane), keys.len);
            for (keys, values, 0..) |key, *to, i| {
                to.* = key orelse if (lane == .bytes) "" else 0;
                if (key != null) valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
            }
            if (!coded) return .{ .valid = valid, .data = @unionInit(@FieldType(c.Column, "data"), @tagName(lane), values) };
            const codes = try a.alloc(u32, keys.len);
            for (codes, 0..) |*code, i| code.* = @intCast(i);
            const plain = @unionInit(c.Plain, @tagName(lane), values);
            return .{ .valid = valid, .data = .{ .dictionary = .{ .codes = codes, .values = plain } } };
        }

        fn begin(a: std.mem.Allocator, by: c.SortKey, wanted: usize, workers: usize) !c.RunningStep {
            const step: c.Step = .{
                .relation = .of(0),
                .inputs = &.{},
                .schema = &.{.{ .name = "k", .meaning = switch (lane) {
                    .int => .{ .int = .{} },
                    .double => .{ .float = .f64 },
                    .bytes => .text,
                    else => comptime unreachable,
                }, .nullable = true }},
                .op = .{ .group = .{
                    .keys = &.{by.expr},
                    .totals = &.{},
                    .loop = .{ .first = .{ .wanted = wanted, .direction = by.direction, .nulls = by.nulls } },
                } },
            };
            return start(step, &.{}, .{ .allocator = a, .bytes = 0 }, workers, .{ .ctx = "", .evaluate = passOn });
        }

        /// Every segment goes to a random worker, and they take turns as it comes. With `bests` the read ends once there
        /// is enough, as the driver does it: what is begun by then goes on for a while.
        fn found(
            input: Self,
            arena: std.mem.Allocator,
            a: std.mem.Allocator,
            r: std.Random,
            by: c.SortKey,
            wanted: usize,
            workers: usize,
            bests: bool,
        ) !struct { outcome: ?[]const ?rows.Value, last: usize } {
            const store = try begin(a, by, wanted, workers);
            defer store.deinit(store.ctx);
            const at = try arena.alloc(struct { segment: ?usize = null, row: usize = 0 }, workers);
            @memset(at, .{});
            var next: usize = 0;
            var last: usize = input.segments.len - 1;
            while (true) {
                const busy = for (at) |one| {
                    if (one.segment != null) break true;
                } else false;
                if (!busy and (next == input.segments.len or next > last)) break;
                const n = r.uintLessThan(usize, workers);
                const w = store.worker(store.ctx, n);
                if (at[n].segment == null) {
                    if (next == input.segments.len or next > last) continue;
                    at[n] = .{ .segment = next };
                    next += 1;
                }
                const segment = at[n].segment.?;
                const all = input.segments[segment];
                const len = @min(2048, all.len - at[n].row);
                const keep = try arena.alloc(u64, len / 64 + 1);
                @memset(keep, 0);
                for (0..len) |i| if (kept(at[n].row + i)) {
                    keep[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                };
                _ = try w.tile(w.ctx, .{
                    .columns = &.{try column(arena, all[at[n].row..][0..len], segment % 2 == 1)},
                    .len = len,
                    .segment = segment,
                    .first = at[n].row,
                    .keep = keep,
                });
                at[n].row += len;
                if (at[n].row < all.len) continue;
                at[n].segment = null;
                const rest: c.Rest = if (segment + 1 == input.segments.len) .{} else //
                    .{ .best = try column(arena, input.best[segment + 1 ..][0..1], false) };
                const answer = try w.endSegment(w.ctx, segment, if (bests) rest else null);
                if (answer.flow == .not_proven) return .{ .outcome = null, .last = segment };
                if (answer.enough) |enough| last = @min(last, @as(usize, @intCast(enough)));
            }
            const table = switch (try store.seal(store.ctx)) {
                .sealed => |product| product.groups,
                else => return error.UnexpectedOutcome,
            };
            const numbers = try arena.alloc(usize, table.len);
            for (numbers, 0..) |*number, i| number.* = i;
            const got = try table.gather(table.ctx, numbers, .{ .allocator = arena, .bytes = 0 });
            const values = try arena.alloc(?rows.Value, table.len);
            for (values, 0..) |*to, i| {
                to.* = rows.value(got.columns[0], i);
                // A text is only lent, and the store is about to go.
                if (lane == .bytes) if (to.*) |*text| {
                    text.bytes = try arena.dupe(u8, text.bytes);
                };
            }
            const sorted = try firstOf(values, by, wanted);
            try t.expectEqual(values.len, sorted.len); // no key twice, and no more than are wanted
            return .{ .outcome = sorted, .last = last };
        }

        fn passOn(_: *const anyopaque, _: c.ProgramId, tile: c.Tile, _: c.Lease) anyerror!c.Column {
            return tile.columns[0];
        }
    };
}

/// In order, and each of them once.
fn firstOf(keys: []?rows.Value, by: c.SortKey, wanted: usize) ![]const ?rows.Value {
    const By = struct {
        fn order(x: c.SortKey, one: ?rows.Value, other: ?rows.Value) std.math.Order {
            return rows.order(one, other, x.direction == .desc, x.nulls == .first);
        }
        fn before(x: c.SortKey, one: ?rows.Value, other: ?rows.Value) bool {
            return order(x, one, other) == .lt;
        }
    };
    std.mem.sort(?rows.Value, keys, by, By.before);
    var n: usize = 0;
    for (keys) |key| if (n == 0 or By.order(by, keys[n - 1], key) != .eq) {
        keys[n] = key;
        n += 1;
    };
    return keys[0..@min(n, wanted)];
}

fn expectSame(want: []const ?rows.Value, got: []const ?rows.Value) !void {
    try t.expectEqual(want.len, got.len);
    for (want, got) |x, y| try t.expect(rows.order(x, y, false, false) == .eq);
}

test "first keys: the same as from sorting all of them" {
    var prng: std.Random.DefaultPrng = .init(4);
    const r = prng.random();
    inline for (.{ .int, .double, .bytes }) |lane| for (0..60) |round| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const by: c.SortKey = .{
            .expr = .of(0),
            .direction = if (round % 2 == 0) .asc else .desc,
            .nulls = if (round % 4 < 2) .first else .last,
        };
        const wanted = ([_]usize{ 1, 3, 70, 500 })[round % 4 ^ round / 4 % 4];
        const input: Input(lane) = try .random(a, r, by, 1200, true);
        const want = try input.first(a, by, wanted, input.segments.len);
        for ([_]usize{ 1, 3 }) |workers| for ([_]bool{ false, true }) |bests| {
            const got = try input.found(a, t.allocator, r, by, wanted, workers, bests);
            try expectSame(want, got.outcome.?);
            // With so few wanted there is no need to see everything, and with a promise for each segment it shows.
            if (bests and wanted == 1) try t.expect(got.last + 1 < input.segments.len);
        };
    };
}

test "first keys: with a footer that lies, the answer still doesn't depend on who was quick" {
    var prng: std.Random.DefaultPrng = .init(8);
    const r = prng.random();
    var stopped: usize = 0;
    for (0..40) |_| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const by: c.SortKey = .{ .expr = .of(0), .direction = .asc, .nulls = .last };
        const input: Input(.int) = try .random(a, r, by, 1200, false);
        const once = try input.found(a, t.allocator, r, by, 20, 1, true);
        try expectSame(try input.first(a, by, 20, once.last + 1), once.outcome.?);
        stopped += @intFromBool(once.last + 1 < input.segments.len);
        for (0..5) |_| {
            const again = try input.found(a, t.allocator, r, by, 20, 4, true);
            try t.expectEqual(once.last, again.last);
            try expectSame(once.outcome.?, again.outcome.?);
        }
    }
    try t.expect(stopped > 5);
}

test "first keys: whether there are too few of them doesn't depend on who reads what" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng: std.Random.DefaultPrng = .init(5);
    const r = prng.random();
    const by: c.SortKey = .{ .expr = .of(0), .direction = .asc, .nulls = .last };
    // Four fifths of all rows are kept. In the first case there are enough before a second key comes, in the other not.
    for ([_]usize{ many_rows * 3 / 4, many_rows / 2 }, [_]bool{ false, true }) |len, enough| {
        const many = try a.alloc(?i64, len);
        @memset(many, 1);
        const input: Input(.int) = .{ .segments = &.{ many, many, &.{2}, &.{3} }, .best = &.{ 1, 1, 2, 3 } };
        for ([_]usize{ 1, 2, 4 }) |workers| for ([_]bool{ false, true }) |bests| for (0..5) |_| {
            const got = try input.found(a, t.allocator, r, by, 2, workers, bests);
            try t.expectEqual(enough, got.outcome != null);
            if (got.outcome) |keys| try expectSame(&.{ .{ .int = 1 }, .{ .int = 2 } }, keys);
        };
    }
}

test "first keys: if there are only a few in all, another plan takes over" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng: std.Random.DefaultPrng = .init(9);
    const r = prng.random();
    const by: c.SortKey = .{ .expr = .of(0), .direction = .asc, .nulls = .last };
    const keys = try a.alloc(?i64, many_rows / 2);
    for (keys, 0..) |*key, i| key.* = @intCast(i % 5);
    const input: Input(.int) = .{ .segments = &.{ keys, keys, keys }, .best = &.{ 0, 0, 0 } };
    for ([_]bool{ false, true }) |bests| {
        try t.expectEqual(null, (try input.found(a, t.allocator, r, by, 6, 1, bests)).outcome);
        try expectSame(&.{ .{ .int = 0 }, .{ .int = 1 } }, (try input.found(a, t.allocator, r, by, 2, 1, bests)).outcome.?);
    }
}

test "first keys: a segment that finds no room to wait doesn't keep those before it from being enough" {
    const by: c.SortKey = .{ .expr = .of(0), .direction = .asc, .nulls = .last };
    const keys: [3][]const i64 = .{ &.{ 1, 2 }, &.{4}, &.{6} };
    const best: c.Rest = .{ .best = .{ .data = .{ .int = &.{4} } } };
    var fails: usize = 0;
    while (true) : (fails += 1) {
        var failing: t.FailingAllocator = .init(t.allocator, .{});
        const store = try Input(.int).begin(failing.allocator(), by, 1, 2);
        defer store.deinit(store.ctx);
        var failed = false;
        for ([_]usize{ 2, 0 }) |segment| {
            const w = store.worker(store.ctx, segment / 2);
            const tile: c.Tile = .{
                .columns = &.{.{ .data = .{ .int = keys[segment] } }},
                .len = keys[segment].len,
                .segment = segment,
                .first = 0,
            };
            failing.fail_index = if (segment == 2) failing.alloc_index + fails else std.math.maxInt(usize);
            const reply = if (w.tile(w.ctx, tile)) |_| w.endSegment(w.ctx, segment, best) else |err| err;
            if (segment == 0) try t.expectEqual(0, (try reply).enough);
            if (reply) |_| {} else |_| failed = true;
        }
        if (!failed) break;
    }
    try t.expect(fails > 2);
}

fn short(a: std.mem.Allocator, input: Input(.bytes), by: c.SortKey) !void {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var prng: std.Random.DefaultPrng = .init(1);
    _ = try input.found(arena.allocator(), a, prng.random(), by, 4, 2, true);
}

test "first keys: running out of memory anywhere loses nothing" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var prng: std.Random.DefaultPrng = .init(2);
    const by: c.SortKey = .{ .expr = .of(0), .direction = .asc, .nulls = .first };
    var input: Input(.bytes) = try .random(arena.allocator(), prng.random(), by, 40, true);
    input.segments = input.segments[0..3];
    try t.checkAllAllocationFailures(t.allocator, short, .{ input, by });
}
