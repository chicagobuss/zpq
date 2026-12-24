//! A filter over one column in codes. It is asked once for each entry of the dictionary, and for NULL. After that it
//! takes only comparing codes, whatever their type is and however much the filter has to do for a value.
//!
//! Only entries that a wanted row has are asked for, so an entry that no row uses can neither fail the query nor cost
//! anything. A dictionary of numbers, or with fewer entries than the tile has rows, is tried as a whole first. If that
//! fails, nobody hears of it.
const std = @import("std");
const C = @import("../contract.zig");
const passing = @import("../passing.zig").passing;
const PerEntry = @import("../per_entry.zig").PerEntry;
const counts = @import("counts.zig");
const A = std.mem.Allocator;

pub const Answers = struct {
    /// For what outlives the tile.
    a: A,
    /// The most entries that are remembered.
    most: usize,
    known: PerEntry(Answer) = .{},
    /// Entries that nobody has asked for yet, NULL not among them.
    left: usize = 0,
    /// Once all are known: the entries that pass, or those that don't, if they are few.
    few: [4]u32 = undefined,
    few_are: enum { neither, yes, no } = .neither,
    n: usize = 0,

    const Answer = enum(u8) { no, yes, unasked, asking };
    const Bytes = @Vector(64, u8);
    const Codes = @Vector(64, u32);

    /// What all workers remember takes no more than an eighth of the memory.
    pub fn init(a: A, memory: usize, workers: usize) Answers {
        return .{ .a = a, .most = memory / 8 / workers };
    }

    pub fn deinit(s: *Answers) void {
        s.known.deinit(s.a);
    }

    /// The rows of `tile` that pass `filter`, which reads nothing but slot `at`, a dictionary. Null if it has to be
    /// asked for the rows themselves: then it also says which one fails. `room` is for the tile.
    pub fn rows(
        s: *Answers,
        evaluator: C.Evaluator,
        filter: C.ProgramId,
        room: C.Lease,
        tile: C.Tile,
        at: usize,
        keep: []u64,
    ) !?bool {
        const column = tile.columns[at];
        const dictionary = column.data.dictionary;
        const ask: Ask = .{ .evaluator = evaluator, .filter = filter, .room = room, .tile = tile, .at = at };
        // Some entries may have been about to be asked for.
        errdefer s.known.whose = null;
        switch (try s.known.start(s.a, tile.segment, dictionary, s.most, .unasked)) {
            .again => {},
            .too_many => return null,
            .new => {
                s.left = s.known.of.len - 1;
                s.few_are = .neither;
                // To read a number costs about as much as to ask for it, and all of these have been read. Texts can be
                // long, so of many only those are asked for that a row has.
                if (s.left <= tile.len or dictionary.values != .bytes) try s.learnAll(ask);
                if (s.left == 0) s.settle();
            },
        }
        const nulls: u32 = @intCast(s.known.of.len - 1);
        if (column.valid.len > 0 and s.known.ofNull().* == .unasked) {
            const wanted = for (0..keep.len) |k| {
                if (lanes(tile, k) & ~column.valid[k] != 0) break true;
            } else false;
            if (wanted and !try s.learn(ask, &.{nulls})) return null;
        }

        var new: std.ArrayList(u32) = .empty;
        var again: std.ArrayList(usize) = .empty;
        for (keep, 0..) |*word, k| {
            const wanted = lanes(tile, k);
            if (s.few_are != .neither) {
                word.* = s.compare(codesAt(column, tile.len, k), validAt(column, k)) & wanted;
                continue;
            }
            const codes = withNulls(codesAt(column, tile.len, k), validAt(column, k) & wanted, nulls);
            const found = s.look(&codes);
            word.* = equal(found, .yes) & wanted;
            const open = (equal(found, .unasked) | equal(found, .asking)) & wanted;
            if (open == 0) continue;
            try again.append(room.allocator, k);
            var bits = open;
            while (bits != 0) : (bits &= bits - 1) {
                const code = codes[@ctz(bits)];
                if (s.known.of[code] != .unasked) continue;
                s.known.of[code] = .asking;
                try new.append(room.allocator, code);
            }
        }
        if (new.items.len > 0) {
            if (!try s.learn(ask, new.items)) return null;
            // All that a wanted row has is known now.
            for (again.items) |k| {
                const wanted = lanes(tile, k);
                const codes = withNulls(codesAt(column, tile.len, k), validAt(column, k) & wanted, nulls);
                keep[k] = equal(s.look(&codes), .yes) & wanted;
            }
            if (s.left == 0) s.settle();
        }
        return std.mem.indexOfNone(u64, keep, &.{0}) != null;
    }

    /// Whether no entry of this tile's dictionary passes, and NULL doesn't either. That is asked for if need be.
    pub fn none(
        s: *Answers,
        evaluator: C.Evaluator,
        filter: C.ProgramId,
        room: C.Lease,
        tile: C.Tile,
        at: usize,
    ) !bool {
        if (s.known.of.len == 0 or s.few_are != .yes or s.n > 0) return false;
        const ask: Ask = .{ .evaluator = evaluator, .filter = filter, .room = room, .tile = tile, .at = at };
        if (s.known.ofNull().* == .unasked and !try s.learn(ask, &.{@intCast(s.known.of.len - 1)})) return false;
        return s.known.ofNull().* == .no;
    }

    /// The same of a dictionary that no tile was made with. `at` is its slot among `slots`. This asks for all of it.
    pub fn noneOf(
        s: *Answers,
        evaluator: C.Evaluator,
        filter: C.ProgramId,
        room: C.Lease,
        entries: C.Plain,
        slots: usize,
        at: usize,
    ) !bool {
        errdefer s.known.whose = null;
        const columns = try room.allocator.alloc(C.Column, slots);
        @memset(columns, .{ .data = .omitted });
        columns[at] = .{ .data = .{ .dictionary = .{ .values = entries, .codes = &.{} } } };
        const tile: C.Tile = .{ .columns = columns, .len = 0 };
        if (try s.known.start(s.a, 0, columns[at].data.dictionary, s.most, .unasked) != .new) return false;
        s.left = s.known.of.len - 1;
        s.few_are = .neither;
        try s.learnAll(.{ .evaluator = evaluator, .filter = filter, .room = room, .tile = tile, .at = at });
        if (s.left > 0) return false;
        s.settle();
        return s.none(evaluator, filter, room, tile, at);
    }

    const Ask = struct { evaluator: C.Evaluator, filter: C.ProgramId, room: C.Lease, tile: C.Tile, at: usize };

    /// Ask for every entry, as many at a time as a tile can have rows, until that fails.
    fn learnAll(s: *Answers, ask: Ask) !void {
        const some = C.Lease.most_rows;
        var own: std.heap.ArenaAllocator = .init(ask.room.allocator);
        defer own.deinit();
        var part = ask;
        part.room.allocator = own.allocator();
        const n = s.left;
        var from: usize = 0;
        while (from < n) : (from += some) {
            _ = own.reset(.retain_capacity);
            const codes = try own.allocator().alloc(u32, @min(some, n - from));
            for (codes, from..) |*code, i| code.* = @intCast(i);
            if (!try s.learn(part, codes)) return;
        }
    }

    /// Ask for entries that weren't known. False if that fails for one of them: then none is.
    fn learn(s: *Answers, ask: Ask, codes: []const u32) !bool {
        if (codes.len == 0) return true;
        const nulls = s.known.of.len - 1;
        const answers = s.answersTo(ask, codes) catch |err| {
            for (codes) |code| s.known.of[code] = .unasked;
            return if (err == error.OutOfMemory or err == error.Canceled) err else false;
        };
        for (codes, 0..) |code, i| {
            s.known.of[code] = if (C.isSet(answers, i)) .yes else .no;
            s.left -= @intFromBool(code != nulls);
        }
        counts.add(.entries_asked);
        return true;
    }

    /// The filter sees a tile with a row for each entry.
    fn answersTo(s: *const Answers, ask: Ask, codes: []const u32) ![]const u64 {
        const a = ask.room.allocator;
        const nulls = s.known.of.len - 1;
        const columns = try a.alloc(C.Column, ask.tile.columns.len);
        @memset(columns, .{ .data = .omitted });
        // NULL is asked for by itself.
        const valid: []const u64 = if (codes[0] == nulls) &.{0} else &.{};
        std.debug.assert(valid.len == 0 or codes.len == 1);
        const dictionary = ask.tile.columns[ask.at].data.dictionary;
        columns[ask.at] = .{ .valid = valid, .data = try valuesOf(a, dictionary.values, codes, valid) };
        const tile: C.Tile = .{ .columns = columns, .len = codes.len, .segment = ask.tile.segment };
        const keep = try a.alloc(u64, (codes.len + 63) / 64);
        _ = try passing(keep, try ask.evaluator.eval(ask.filter, tile, ask.room), tile);
        return keep;
    }

    /// All entries are known.
    fn settle(s: *Answers) void {
        const all = s.known.of[0 .. s.known.of.len - 1];
        var yes: usize = 0;
        for (all) |answer| yes += @intFromBool(answer == .yes);
        s.few_are = if (yes <= s.few.len) .yes else if (all.len - yes <= s.few.len) .no else return;
        s.n = 0;
        for (all, 0..) |answer, code| if ((answer == .yes) == (s.few_are == .yes)) {
            s.few[s.n] = @intCast(code);
            s.n += 1;
        };
    }

    fn compare(s: *const Answers, codes: [64]u32, valid: u64) u64 {
        var bits: u64 = 0;
        for (s.few[0..s.n]) |code| bits |= @bitCast(@as(Codes, codes) == @as(Codes, @splat(code)));
        if (s.few_are == .no) bits = ~bits;
        return bits & valid | if (s.known.ofNull().* == .yes) ~valid else 0;
    }

    fn look(s: *const Answers, codes: *const [64]u32) Bytes {
        var found: [64]u8 = undefined;
        for (&found, codes) |*to, code| to.* = @backingInt(s.known.of[code]);
        return found;
    }

    fn equal(found: Bytes, answer: Answer) u64 {
        return @bitCast(found == @as(Bytes, @splat(@backingInt(answer))));
    }

    /// The codes of the 64 rows from `k * 64` on, as far as the tile has so many.
    fn codesAt(column: C.Column, len: usize, k: usize) [64]u32 {
        const here = column.data.dictionary.codes[k * 64 .. @min(len, k * 64 + 64)];
        if (here.len == 64) return here[0..64].*;
        var codes: [64]u32 = @splat(0);
        @memcpy(codes[0..here.len], here);
        return codes;
    }

    fn validAt(column: C.Column, k: usize) u64 {
        return if (column.valid.len > 0) column.valid[k] else ~@as(u64, 0);
    }

    /// What a lane has for a code may be anything if it has no value or nobody wants it, so it gets the one for NULL.
    fn withNulls(codes: [64]u32, valid: u64, nulls: u32) [64]u32 {
        return @select(u32, @as(@Vector(64, bool), @bitCast(valid)), @as(Codes, codes), @as(Codes, @splat(nulls)));
    }

    /// The 64 rows from `k * 64` on that the tile has and that are still wanted.
    fn lanes(tile: C.Tile, k: usize) u64 {
        const rest = tile.len - k * 64;
        const all = if (rest >= 64) ~@as(u64, 0) else (@as(u64, 1) << @intCast(rest)) - 1;
        return if (tile.keep.len > 0) all & tile.keep[k] else all;
    }
};

/// The values of these codes, as if they had never been in a dictionary. A lane that `some` leaves out can have any code
/// and gets a value that says nothing. Without `some` all are wanted.
pub fn valuesOf(a: A, from: C.Plain, codes: []const u32, some: []const u64) !@FieldType(C.Column, "data") {
    switch (from) {
        inline else => |values, lane| {
            const T = std.meta.Elem(@TypeOf(values));
            const nothing: T = switch (lane) {
                .boolean => false,
                .bytes => "",
                else => 0,
            };
            const to = try a.alloc(T, codes.len);
            if (some.len == 0) {
                for (to, codes) |*value, code| value.* = values[code];
            } else for (some[0 .. (codes.len + 63) / 64], 0..) |word, k| {
                const end = @min(codes.len, k * 64 + 64);
                const out = to[k * 64 .. end];
                const own = codes[k * 64 .. end];
                if (word == ~@as(u64, 0)) {
                    for (out, own) |*value, code| value.* = values[code];
                } else for (out, own, 0..) |*value, code, i| {
                    value.* = if (word >> @intCast(i) & 1 != 0) values[code] else nothing;
                }
            }
            return @unionInit(@FieldType(C.Column, "data"), @tagName(lane), to);
        },
    }
}

/// A filter over the values of slot 1. Asked for one that it fails for, it fails.
const ByValue = struct {
    passes: []const bool,
    null_passes: bool,
    fails: ?i64 = null,
    /// How it fails, and how many rows it was asked for.
    how: anyerror = error.Overflow,
    asked: usize = 0,

    fn evaluator(f: *ByValue) C.Evaluator {
        return .{ .ctx = f, .evaluate = evaluate };
    }
    fn evaluate(ctx: *const anyopaque, _: C.ProgramId, tile: C.Tile, lease: C.Lease) anyerror!C.Column {
        const f: *ByValue = @ptrCast(@alignCast(@constCast(ctx)));
        try std.testing.expectEqual(.omitted, std.meta.activeTag(tile.columns[0].data));
        const out = try lease.allocator.alloc(bool, tile.len);
        for (out, 0..) |*yes, i| {
            yes.* = false;
            if (!C.isSet(tile.keep, i)) continue;
            f.asked += 1;
            yes.* = if (C.isSet(tile.columns[1].valid, i)) yes: {
                const value = tile.columns[1].data.int[i];
                if (value == f.fails) return f.how;
                break :yes f.passes[@intCast(value)];
            } else f.null_passes;
        }
        return .{ .data = .{ .boolean = out } };
    }
};

test "by entry: the same rows pass as if each was asked for, and only wanted entries can fail" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var rng: std.Random.DefaultPrng = .init(t.random_seed);
    const random = rng.random();
    var left_to_rows: usize = 0;
    var spared: usize = 0;
    for (0..400) |round| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const n = random.uintLessThan(usize, if (round % 2 == 0) 12 else 700);
        const share = random.uintAtMost(u32, 100);
        // The values are the numbers of the entries the other way around.
        const passes = try a.alloc(bool, n);
        for (passes) |*yes| yes.* = random.uintLessThan(u32, 100) < share;
        const values = try a.alloc(i64, n);
        for (values, 0..) |*value, code| value.* = @intCast(n - 1 - code);
        var f: ByValue = .{ .passes = passes, .null_passes = random.boolean() };
        if (n > 0 and random.uintLessThan(u32, 3) == 0) f.fails = random.uintLessThan(u32, @intCast(n));
        var s: Answers = .init(t.allocator, 8 * 701, 1);
        defer s.deinit();
        for (0..4) |_| {
            const len = random.intRangeAtMost(usize, 1, 400);
            const words = (len + 63) / 64;
            const codes = try a.alloc(u32, len);
            const valid = try a.alloc(u64, words);
            const kept = try a.alloc(u64, words);
            const nullable = n == 0 or random.boolean();
            @memset(valid, if (nullable) random.int(u64) & random.int(u64) else 0);
            for (codes, 0..) |*code, i| {
                if (n == 0) valid[i / 64] = 0;
                code.* = if (n > 0) random.uintLessThan(u32, @intCast(n)) else 0;
            }
            for (kept) |*word| word.* = random.int(u64);
            const some: []const u64 = if (random.boolean()) kept else &.{};
            // Whatever has no value or isn't wanted may have any code.
            for (codes, 0..) |*code, i| if (nullable and !C.isSet(valid, i) or !C.isSet(some, i)) {
                code.* = if (random.boolean()) std.math.maxInt(u32) else random.int(u32);
            };
            const tile: C.Tile = .{
                .columns = &.{ .{ .data = .omitted }, .{
                    .valid = if (nullable) valid else &.{},
                    .data = .{ .dictionary = .{ .values = .{ .int = values }, .codes = codes, .id = 3 } },
                } },
                .len = len,
                .segment = 5,
                .keep = some,
            };
            var fails = false;
            const want = try a.alloc(u64, words);
            @memset(want, 0);
            var any = false;
            for (codes, 0..) |code, i| {
                if (!C.isSet(tile.keep, i)) continue;
                const yes = if (C.isSet(tile.columns[1].valid, i)) yes: {
                    if (values[code] == f.fails) fails = true;
                    break :yes passes[@intCast(values[code])];
                } else f.null_passes;
                if (yes) want[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                any = any or yes;
            }
            const keep = try a.alloc(u64, words);
            const room: C.Lease = .{ .allocator = a, .bytes = 1 << 20 };
            const got = try s.rows(f.evaluator(), .of(0), room, tile, 1, keep);
            if (fails) {
                try t.expectEqual(null, got);
                left_to_rows += 1;
                continue;
            }
            spared += @intFromBool(f.fails != null);
            try t.expectEqual(any, got.?);
            try t.expectEqualSlices(u64, want, keep);
            // Nothing is asked for twice.
            const asked = f.asked;
            _ = try s.rows(f.evaluator(), .of(0), room, tile, 1, keep);
            try t.expectEqual(asked, f.asked);
            try t.expectEqualSlices(u64, want, keep);
            const nothing = f.fails == null and !f.null_passes and std.mem.indexOfScalar(bool, passes, true) == null;
            const none = try s.none(f.evaluator(), .of(0), room, tile, 1);
            try t.expect(if (none) nothing else !nothing or s.left > 0);
        }
    }
    try t.expect(left_to_rows > 0 and spared > 0);
}

test "by entry: the code of a row that nobody wants is never looked up" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // As many entries pass as don't, and neither are few enough to compare with.
    var passes: [10]bool = undefined;
    var values: [10]i64 = undefined;
    for (&passes, &values, 0..) |*yes, *value, i| {
        yes.* = i < 5;
        value.* = @intCast(i);
    }
    var f: ByValue = .{ .passes = &passes, .null_passes = false };
    var codes: [70]u32 = @splat(std.math.maxInt(u32));
    codes[0] = 3;
    const plain: C.Plain = .{ .int = &values };
    const tile: C.Tile = .{
        .columns = &.{ .{ .data = .omitted }, .{ .data = .{ .dictionary = .{ .values = plain, .codes = &codes, .id = 0 } } } },
        .len = codes.len,
        .keep = &.{ 1, 0 },
    };
    // Asked for as a whole, and one by one as rows have them.
    for ([_]bool{ true, false }) |whole| {
        var s: Answers = .init(t.allocator, 1 << 10, 1);
        defer s.deinit();
        var keep: [2]u64 = undefined;
        const room: C.Lease = .{ .allocator = a, .bytes = 1 << 20 };
        try t.expectEqual(true, try s.rows(f.evaluator(), .of(0), room, tile, 1, &keep));
        if (!whole) {
            for (s.known.of) |*answer| answer.* = .unasked;
            s.left = passes.len;
            s.few_are = .neither;
            try t.expectEqual(true, try s.rows(f.evaluator(), .of(0), room, tile, 1, &keep));
            try t.expectEqual(passes.len - 1, s.left);
        }
        try t.expectEqualSlices(u64, &.{ 1, 0 }, &keep);
        const got = try valuesOf(a, plain, &codes, &keep);
        try t.expectEqual(3, got.int[0]);
        for (got.int[1..]) |value| try t.expectEqual(0, value);
    }
}

test "by entry: too many entries are left to the rows, and a lack of memory is no entry's fault" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var f: ByValue = .{ .passes = &.{ true, false, true }, .null_passes = false, .fails = 1 };
    const tile: C.Tile = .{
        .columns = &.{ .{ .data = .omitted }, .{ .data = .{ .dictionary = .{
            .values = .{ .int = &.{ 0, 1, 2 } },
            .codes = &.{ 0, 2, 2, 0 },
            .id = 0,
        } } } },
        .len = 4,
    };
    var keep: [1]u64 = undefined;
    const room: C.Lease = .{ .allocator = arena.allocator(), .bytes = 1 << 20 };
    var small: Answers = .init(t.allocator, 8 * 3, 1);
    defer small.deinit();
    try t.expectEqual(null, try small.rows(f.evaluator(), .of(0), room, tile, 1, &keep));
    try t.expectEqual(0, f.asked);
    var s: Answers = .init(t.allocator, 1 << 10, 1);
    defer s.deinit();
    for ([_]anyerror{ error.OutOfMemory, error.Canceled }) |how| {
        f.how = how;
        try t.expectError(how, s.rows(f.evaluator(), .of(0), room, tile, 1, &keep));
    }
    f.how = error.Overflow;
    try t.expectEqual(true, try s.rows(f.evaluator(), .of(0), room, tile, 1, &keep));
    try t.expectEqual(0b1111, keep[0]);
    // The same at every point where memory can run out, and nothing is half known afterwards.
    var after: usize = 0;
    while (true) : (after += 1) {
        var short = t.FailingAllocator.init(t.allocator, .{ .fail_index = after });
        var tight: Answers = .init(short.allocator(), 1 << 10, 1);
        defer tight.deinit();
        var own: std.heap.ArenaAllocator = .init(short.allocator());
        defer own.deinit();
        const lease: C.Lease = .{ .allocator = own.allocator(), .bytes = 1 << 20 };
        if (tight.rows(f.evaluator(), .of(0), lease, tile, 1, &keep)) |any| {
            try t.expectEqual(true, any);
            break;
        } else |err| try t.expect(err == error.OutOfMemory);
        short.fail_index = std.math.maxInt(usize);
        try t.expectEqual(true, try tight.rows(f.evaluator(), .of(0), lease, tile, 1, &keep));
        try t.expectEqual(0b1111, keep[0]);
    }
    try t.expect(after > 0);
}
