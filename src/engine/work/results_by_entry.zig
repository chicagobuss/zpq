//! What a program makes of a column in codes. It is worked out once for each entry of the dictionary, and for NULL, and
//! the rows keep their codes: what comes out is a dictionary again. So an UPPER, a CAST or a CASE costs a row nothing, and
//! whoever gets the result can go by its codes too.
//!
//! Only entries that a wanted row has are asked for, so one that no row uses can't fail the query. The others follow once
//! as many rows have come as there are entries: then they cost no more than those rows would have. If one of them fails,
//! nobody hears of it. If one fails that a row has, the rows are left to the program itself, which says where.
const std = @import("std");
const C = @import("../contract.zig");
const mark = @import("../shapes.zig").mark;
const per_entry = @import("../per_entry.zig");
const PerEntry = per_entry.PerEntry;
const valuesOf = per_entry.valuesOf;
const A = std.mem.Allocator;

/// What one worker of a step asks in place of the evaluator, for the programs of that step.
pub const Remembering = struct {
    evaluator: C.Evaluator,
    /// Those that read only one slot.
    all: []One = &.{},
    /// By program, up to the last one that was named: which of `all` it is, or `none`. A step can have thousands.
    places: []u32 = &.{},
    /// A column left out for each that a tile has. All programs ask with the same ones, or a table would take memory by
    /// the square of its columns.
    omitted: []C.Column = &.{},

    const One = struct { at: usize, results: Results };
    const none = std.math.maxInt(u32);

    pub fn init(a: A, evaluator: C.Evaluator, programs: []const C.ProgramId, memory: usize, workers: usize) !Remembering {
        var ids: usize = 0;
        for (programs) |program| ids = @max(ids, program.index() + 1);
        const places = try a.alloc(u32, ids);
        errdefer a.free(places);
        @memset(places, none);
        var all: std.ArrayList(One) = .empty;
        errdefer all.deinit(a);
        for (programs) |program| {
            const place = &places[program.index()];
            if (place.* != none) continue;
            const at = evaluator.onlySlot(program) orelse continue;
            place.* = @intCast(all.items.len);
            try all.append(a, .{ .at = at, .results = undefined });
        }
        for (all.items) |*one| one.results = .init(a, memory, all.items.len * workers);
        return .{ .evaluator = evaluator, .all = try all.toOwnedSlice(a), .places = places };
    }

    /// No more tiles come, or none that this is of use for.
    pub fn deinit(r: *Remembering, a: A) void {
        for (r.all) |*one| one.results.deinit();
        a.free(r.all);
        a.free(r.places);
        a.free(r.omitted);
        r.* = .{ .evaluator = r.evaluator };
    }

    pub fn eval(r: *Remembering, program: C.ProgramId, tile: C.Tile, room: C.Lease) !C.Column {
        const place = if (program.index() < r.places.len) r.places[program.index()] else none;
        if (place != none) {
            const one = &r.all[place];
            if (r.omitted.len < tile.columns.len) {
                const a = one.results.a;
                const more = try a.alloc(C.Column, tile.columns.len);
                a.free(r.omitted);
                r.omitted = more;
                @memset(more, .{ .data = .omitted });
            }
            const omitted = r.omitted[0..tile.columns.len];
            if (try one.results.column(r.evaluator, program, room, tile, one.at, omitted)) |column| return column;
        }
        return r.evaluator.eval(program, tile, room);
    }
};

/// One program's, for one worker.
pub const Results = struct {
    /// For what outlives the tile.
    a: A,
    /// The most bytes that are remembered, not counting what a few entries take.
    most: usize,
    known: PerEntry(State) = .{},
    /// By code, and what NULL becomes as the last one. Made when the first result shows what they are.
    values: ?Values = null,
    texts: std.heap.ArenaAllocator,
    /// Entries that nobody has asked for yet, NULL not among them.
    left: usize = 0,
    /// Wanted rows with this dictionary so far.
    rows: usize = 0,
    /// Whether some entry has become NULL.
    some_null: bool = false,
    /// Whether to ask for all of them is no use, since one fails.
    one_fails: bool = false,
    /// Whether the results take too much memory. Then all rows with this dictionary are left to the program.
    too_large: bool = false,

    const State = enum(u8) { value, null_, unasked, asking };
    const Values = union(C.Lane) {
        boolean: []bool,
        int: []i64,
        wide: []i128,
        double: []f64,
        bytes: []C.Text,
    };

    /// `share`: how many of these there are, over all workers. Together they take no more than an eighth of the memory.
    pub fn init(a: A, memory: usize, share: usize) Results {
        return .{ .a = a, .most = memory / 8 / share, .texts = .init(a) };
    }

    pub fn deinit(s: *Results) void {
        s.forget();
        s.known.deinit(s.a);
        s.texts.deinit();
    }

    fn forget(s: *Results) void {
        if (s.values) |values| switch (values) {
            inline else => |all| s.a.free(all),
        };
        s.values = null;
        _ = s.texts.reset(.free_all);
    }

    /// The result of `program`, which reads nothing but slot `at`, for the wanted rows of `tile`. Null if it has to be
    /// asked for the rows themselves. `room` is for the tile. `omitted`: as many columns as the tile has, all left out,
    /// and so they are again afterwards.
    pub fn column(
        s: *Results,
        evaluator: C.Evaluator,
        program: C.ProgramId,
        room: C.Lease,
        tile: C.Tile,
        at: usize,
        omitted: []C.Column,
    ) !?C.Column {
        const from = tile.columns[at];
        if (from.data != .dictionary) return null;
        const dictionary = from.data.dictionary;
        // One without a name would be new each time, also if the same tile is asked about twice, with another filter.
        if (dictionary.id == null) return null;
        const ask: Ask = .{ .evaluator = evaluator, .program = program, .room = room, .tile = tile, .at = at, .omitted = omitted };
        // Some entries may have been about to be asked for.
        errdefer s.known.whose = null;
        switch (try s.known.start(s.a, tile.segment, dictionary, s.most / (@sizeOf(State) + @sizeOf(C.Text)), .unasked)) {
            .again => {},
            .too_many => return null,
            .new => {
                s.forget();
                s.left = s.known.of.len - 1;
                s.rows = 0;
                s.some_null = false;
                s.one_fails = false;
                s.too_large = false;
                // How many entries the result has must not change later, so whether NULL is one is settled first.
                _ = try s.learn(ask, &.{@intCast(s.left)});
            },
        }
        const n = s.known.of.len - 1;
        const now = wantedOf(tile);
        s.rows +|= now;
        if (s.left > 0 and s.rows >= n and !s.one_fails and !s.too_large) try s.learnAll(ask);
        if (s.left > 0 and !s.too_large and !try s.learnWanted(ask)) return null;
        if (s.too_large) return null;

        const null_is = s.known.ofNull().*;
        if (from.valid.len > 0 and null_is == .unasked and hasNull(tile, from)) return null;
        // Nothing but NULL has been asked for, and that failed: no row is wanted.
        const values = s.values orelse return null;
        var codes = dictionary.codes;
        var valid = from.valid;
        if (from.valid.len > 0 and null_is == .value) {
            const own = try room.allocator.alloc(u32, tile.len);
            for (own, codes[0..tile.len], 0..) |*to, code, lane| to.* = if (C.isSet(from.valid, lane)) code else @intCast(n);
            codes = own;
            valid = &.{};
        }
        if (s.some_null) {
            const own = try room.allocator.alloc(u64, (tile.len + 63) / 64);
            for (own, 0..) |*word, k| {
                var bits: u64 = 0;
                var rest = wanted(tile, k) & if (valid.len > 0) valid[k] else ~@as(u64, 0);
                while (rest != 0) : (rest &= rest - 1) {
                    const lane = k * 64 + @ctz(rest);
                    bits |= @as(u64, @intFromBool(s.known.of[codes[lane]] == .value)) << @intCast(lane % 64);
                }
                word.* = bits;
            }
            valid = own;
        }
        mark(.eval_by_entry, now);
        return .{
            .valid = valid,
            .data = .{
                .dictionary = .{
                    .values = switch (values) {
                        inline else => |all, lane| @unionInit(C.Plain, @tagName(lane), if (null_is == .value) all else all[0..n]),
                    },
                    .codes = codes,
                    // Whoever remembers something by the name has seen all values, so none may change after that.
                    .id = if (s.left == 0) dictionary.id else null,
                    .whole = dictionary.whole,
                },
            },
        };
    }

    const Ask = struct {
        evaluator: C.Evaluator,
        program: C.ProgramId,
        room: C.Lease,
        tile: C.Tile,
        at: usize,
        omitted: []C.Column,
    };

    /// Ask for the entries that wanted rows have. False if that fails for one of them.
    fn learnWanted(s: *Results, ask: Ask) !bool {
        const from = ask.tile.columns[ask.at];
        const codes = from.data.dictionary.codes;
        var new: std.ArrayList(u32) = .empty;
        for (0..(ask.tile.len + 63) / 64) |k| {
            var rest = wanted(ask.tile, k) & if (from.valid.len > 0) from.valid[k] else ~@as(u64, 0);
            while (rest != 0) : (rest &= rest - 1) {
                const code = codes[k * 64 + @ctz(rest)];
                if (s.known.of[code] != .unasked) continue;
                s.known.of[code] = .asking;
                try new.append(ask.room.allocator, code);
            }
        }
        return s.learn(ask, new.items);
    }

    /// Ask for all that are left, as many at a time as a tile can have rows, until that fails.
    fn learnAll(s: *Results, ask: Ask) !void {
        var own: std.heap.ArenaAllocator = .init(ask.room.allocator);
        defer own.deinit();
        var part = ask;
        part.room.allocator = own.allocator();
        var from: usize = 0;
        while (from + 1 < s.known.of.len and !s.too_large) {
            _ = own.reset(.retain_capacity);
            var new: std.ArrayList(u32) = .empty;
            while (from + 1 < s.known.of.len and new.items.len < C.Lease.most_rows) : (from += 1) {
                if (s.known.of[from] == .unasked) try new.append(own.allocator(), @intCast(from));
            }
            if (!try s.learn(part, new.items)) {
                s.one_fails = true;
                return;
            }
        }
    }

    /// Ask for entries that weren't known. False if that fails for one of them: then none is.
    fn learn(s: *Results, ask: Ask, codes: []const u32) !bool {
        if (codes.len == 0) return true;
        const nulls = s.known.of.len - 1;
        const a = ask.room.allocator;
        // NULL is asked for by itself.
        const valid: []const u64 = if (codes[0] == nulls) &.{0} else &.{};
        std.debug.assert(valid.len == 0 or codes.len == 1);
        const entries = ask.tile.columns[ask.at].data.dictionary.values;
        const values = try valuesOf(a, entries, codes, valid);
        ask.omitted[ask.at] = .{ .valid = valid, .data = values };
        defer ask.omitted[ask.at] = .{ .data = .omitted };
        const tile: C.Tile = .{ .columns = ask.omitted, .len = codes.len, .segment = ask.tile.segment };
        const got = ask.evaluator.eval(ask.program, tile, ask.room) catch |err| {
            for (codes) |code| s.known.of[code] = .unasked;
            return if (err == error.OutOfMemory or err == error.Canceled) err else false;
        };
        if (s.values == null) s.values = switch (got.lane()) {
            inline else => |lane| made: {
                const all = try s.a.alloc(std.meta.Elem(@FieldType(Values, @tagName(lane))), nulls + 1);
                // Nobody asks for one that isn't known, but a loop may load it with others.
                @memset(all, switch (lane) {
                    .boolean => false,
                    .bytes => "",
                    else => 0,
                });
                break :made @unionInit(Values, @tagName(lane), all);
            },
        };
        switch (s.values.?) {
            inline else => |all, lane| for (codes, 0..) |code, i| {
                const there = C.isSet(got.valid, i);
                if (there) {
                    const value = switch (got.data) {
                        .dictionary => |d| @field(d.values, @tagName(lane))[d.codes[i]],
                        else => @field(got.data, @tagName(lane))[i],
                    };
                    all[code] = if (lane == .bytes) try s.keep(value) else value;
                } else if (code != nulls) s.some_null = true;
                s.known.of[code] = if (there) .value else .null_;
                s.left -= @intFromBool(code != nulls);
            },
        }
        return true;
    }

    /// The program's own texts are gone with the tile.
    fn keep(s: *Results, text: C.Text) !C.Text {
        if (s.too_large or s.texts.queryCapacity() +| text.len > s.most) {
            s.too_large = true;
            return "";
        }
        return s.texts.allocator().dupe(u8, text);
    }

    /// The 64 rows from `k * 64` on that the tile has and that are still wanted.
    fn wanted(tile: C.Tile, k: usize) u64 {
        const rest = tile.len - k * 64;
        const all = if (rest >= 64) ~@as(u64, 0) else (@as(u64, 1) << @intCast(rest)) - 1;
        return if (tile.keep.len > 0) all & tile.keep[k] else all;
    }

    fn wantedOf(tile: C.Tile) usize {
        if (tile.keep.len == 0) return tile.len;
        var n: usize = 0;
        for (0..(tile.len + 63) / 64) |k| n += @popCount(wanted(tile, k));
        return n;
    }

    fn hasNull(tile: C.Tile, from: C.Column) bool {
        return for (0..(tile.len + 63) / 64) |k| {
            if (wanted(tile, k) & ~from.valid[k] != 0) break true;
        } else false;
    }
};

/// Twice the number in slot 1, as a number or as a text. Some become NULL, one fails, and NULL becomes what it is told to.
const Twice = struct {
    text: bool,
    null_becomes: ?i64,
    fails: ?i64,
    asked: usize = 0,

    fn of(f: *const Twice, x: ?i64) error{Overflow}!?i64 {
        const value = x orelse return f.null_becomes;
        if (value == f.fails) return error.Overflow;
        return if (@mod(value, 7) == 3) null else 2 * value;
    }
    fn evaluate(ctx: *const anyopaque, _: C.ProgramId, tile: C.Tile, lease: C.Lease) anyerror!C.Column {
        const f: *Twice = @ptrCast(@alignCast(@constCast(ctx)));
        const a = lease.allocator;
        try std.testing.expectEqual(.omitted, std.meta.activeTag(tile.columns[0].data));
        const valid = try a.alloc(u64, (tile.len + 63) / 64);
        @memset(valid, 0);
        const numbers = try a.alloc(i64, tile.len);
        const texts = try a.alloc(C.Text, tile.len);
        for (numbers, texts, 0..) |*number, *text, i| {
            number.* = -1;
            text.* = "";
            if (!C.isSet(tile.keep, i)) continue;
            f.asked += 1;
            const x = if (C.isSet(tile.columns[1].valid, i)) tile.columns[1].data.int[i] else null;
            number.* = try f.of(x) orelse continue;
            text.* = try std.fmt.allocPrint(a, "{d}", .{number.*});
            valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
        }
        return .{ .valid = valid, .data = if (f.text) .{ .bytes = texts } else .{ .int = numbers } };
    }
};

test "results by entry: each row has what the program makes of it, and only wanted entries can fail" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var rng: std.Random.DefaultPrng = .init(t.random_seed);
    const random = rng.random();
    var omitted: [2]C.Column = @splat(.{ .data = .omitted });
    var seen: struct { left_to_rows: usize = 0, spared: usize = 0, named: usize = 0, unnamed: usize = 0 } = .{};
    for (0..400) |round| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const n = random.uintLessThan(usize, if (round % 2 == 0) 12 else 700);
        const values = try a.alloc(i64, n);
        for (values, 0..) |*value, code| value.* = @intCast(n - 1 - code);
        var f: Twice = .{
            .text = random.boolean(),
            .null_becomes = if (random.boolean()) 5 else null,
            .fails = if (n > 0 and random.uintLessThan(u32, 3) == 0) random.uintLessThan(u32, @intCast(n)) else null,
        };
        const evaluator: C.Evaluator = .{ .ctx = &f, .evaluate = Twice.evaluate };
        var s: Results = .init(t.allocator, 1 << 20, 1);
        defer s.deinit();
        var names: ?[]const u8 = null;
        // What a tile takes is gone when the next one comes, so nothing that is remembered may be in there.
        var brief: std.heap.ArenaAllocator = .init(t.allocator);
        defer brief.deinit();
        for (0..6) |_| {
            _ = brief.reset(.free_all);
            const room: C.Lease = .{ .allocator = brief.allocator(), .bytes = 1 << 20 };
            const len = random.intRangeAtMost(usize, 1, 400);
            const words = (len + 63) / 64;
            const codes = try brief.allocator().alloc(u32, len);
            const valid = try a.alloc(u64, words);
            const kept = try a.alloc(u64, words);
            const nullable = n == 0 or random.boolean();
            for (valid, kept) |*v, *k| {
                v.* = if (n == 0) 0 else random.int(u64);
                k.* = random.int(u64) & random.int(u64);
            }
            const some: []const u64 = if (random.boolean()) kept else &.{};
            // Whatever has no value or isn't wanted may have any code.
            for (codes, 0..) |*code, i| code.* = if (nullable and !C.isSet(valid, i) or !C.isSet(some, i))
                random.int(u32) | 1 << 31
            else
                random.uintLessThan(u32, @intCast(n));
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
            var any = false;
            for (codes, 0..) |code, i| if (C.isSet(some, i)) {
                any = true;
                if (!nullable or C.isSet(valid, i)) fails = fails or values[code] == f.fails;
            };
            const got = try s.column(evaluator, .of(0), room, tile, 1, &omitted) orelse {
                try t.expect(fails or !any);
                seen.left_to_rows += 1;
                continue;
            };
            try t.expect(!fails);
            seen.spared += @intFromBool(f.fails != null);
            const d = got.data.dictionary;
            for (codes, 0..) |code, i| if (C.isSet(some, i)) {
                const want = try f.of(if (!nullable or C.isSet(valid, i)) values[code] else null);
                try t.expectEqual(want != null, C.isSet(got.valid, i));
                const number = want orelse continue;
                if (f.text)
                    try t.expectEqualStrings(try std.fmt.allocPrint(a, "{d}", .{number}), d.values.bytes[d.codes[i]])
                else
                    try t.expectEqual(number, d.values.int[d.codes[i]]);
            };
            // Under a name nothing changes any more, and nobody is asked again.
            if (d.id != null) {
                seen.named += 1;
                const now = try std.fmt.allocPrint(a, "{any}", .{d.values});
                if (names) |before| try t.expectEqualStrings(before, now);
                names = now;
                const asked = f.asked;
                _ = try s.column(evaluator, .of(0), room, tile, 1, &omitted);
                try t.expectEqual(asked, f.asked);
            } else seen.unnamed += 1;
        }
        // Every entry once at most, and those of one that failed again.
        if (f.fails == null) try t.expect(f.asked <= n + 1);
    }
    inline for (@typeInfo(@TypeOf(seen)).@"struct".field_names) |name| try t.expect(@field(seen, name) > 0);
}

test "results by entry: with too little memory for the results the rows are left to the program" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var f: Twice = .{ .text = true, .null_becomes = null, .fails = null };
    const evaluator: C.Evaluator = .{ .ctx = &f, .evaluate = Twice.evaluate };
    const room: C.Lease = .{ .allocator = arena.allocator(), .bytes = 1 << 20 };
    const tile: C.Tile = .{
        .columns = &.{ .{ .data = .omitted }, .{ .data = .{ .dictionary = .{
            .values = .{ .int = &.{ 0, 1, 2 } },
            .codes = &.{ 0, 2, 2, 0 },
            .id = 0,
        } } } },
        .len = 4,
    };
    var omitted: [2]C.Column = @splat(.{ .data = .omitted });
    var small: Results = .init(t.allocator, 8 * 3, 1);
    defer small.deinit();
    try t.expectEqual(null, try small.column(evaluator, .of(0), room, tile, 1, &omitted));
    try t.expectEqual(0, f.asked);
    // At every point where memory can run out, nothing is half known afterwards.
    var after: usize = 0;
    while (true) : (after += 1) {
        var short = t.FailingAllocator.init(t.allocator, .{ .fail_index = after });
        var s: Results = .init(short.allocator(), 1 << 20, 1);
        defer s.deinit();
        var own: std.heap.ArenaAllocator = .init(short.allocator());
        defer own.deinit();
        const first = s.column(evaluator, .of(0), .{ .allocator = own.allocator(), .bytes = 1 << 20 }, tile, 1, &omitted);
        short.fail_index = std.math.maxInt(usize);
        for (omitted) |one| try t.expect(one.data == .omitted and one.valid.len == 0);
        const got = first catch |err| again: {
            try t.expectEqual(error.OutOfMemory, err);
            break :again try s.column(evaluator, .of(0), room, tile, 1, &omitted);
        };
        const d = got.?.data.dictionary;
        for ([_]C.Text{ "0", "4", "4", "0" }, d.codes) |want, code| try t.expectEqualStrings(want, d.values.bytes[code]);
        if (first) |_| break else |_| {}
    }
    try t.expect(after > 0);
}

test "results by entry: two programs over one dictionary each remember their own" {
    const t = std.testing;
    const Both = struct {
        fn evaluate(ctx: *const anyopaque, program: C.ProgramId, tile: C.Tile, lease: C.Lease) anyerror!C.Column {
            const asked: *[2]usize = @ptrCast(@alignCast(@constCast(ctx)));
            const out = try lease.allocator.alloc(i64, tile.len);
            for (out, tile.columns[0].data.int, 0..) |*x, value, i| if (C.isSet(tile.keep, i)) {
                asked[program.index()] += 1;
                x.* = value * (10 + @as(i64, @intCast(program.index())));
            };
            return .{ .data = .{ .int = out } };
        }
        fn onlySlot(_: *const anyopaque, _: C.ProgramId) ?usize {
            return 0;
        }
    };
    var asked: [2]usize = .{ 0, 0 };
    var r: Remembering = try .init(t.allocator, .{ .ctx = &asked, .evaluate = Both.evaluate, .only_slot = Both.onlySlot }, &.{ .of(0), .of(1), .of(0) }, 1 << 20, 1);
    defer r.deinit(t.allocator);
    try t.expectEqual(2, r.all.len);
    // The second segment's dictionary has the same name and other values.
    for ([_][3]i64{ .{ 1, 2, 3 }, .{ 7, 8, 9 } }, 0..) |values, segment| {
        for ([_][4]u32{ .{ 0, 2, 1, 0 }, .{ 1, 1, 2, 0 } }) |codes| for (0..2) |n| {
            var brief: std.heap.ArenaAllocator = .init(t.allocator);
            defer brief.deinit();
            const tile: C.Tile = .{
                .columns = &.{.{ .data = .{ .dictionary = .{ .values = .{ .int = &values }, .codes = &codes, .id = 1 } } }},
                .len = codes.len,
                .segment = segment,
            };
            const got = (try r.eval(.of(n), tile, .{ .allocator = brief.allocator(), .bytes = 1 << 20 })).data.dictionary;
            for (codes, got.codes) |code, now| try t.expectEqual(values[code] * @as(i64, @intCast(10 + n)), got.values.int[now]);
        };
    }
    // The three entries and NULL, in two segments.
    try t.expectEqual([2]usize{ 8, 8 }, asked);
}

test "results by entry: a program for each column takes memory by the columns, not by their square" {
    const t = std.testing;
    const Next = struct {
        fn evaluate(_: *const anyopaque, program: C.ProgramId, tile: C.Tile, lease: C.Lease) anyerror!C.Column {
            // Of all columns only the program's own is there.
            for (tile.columns, 0..) |one, i| try t.expectEqual(i == program.index(), one.data != .omitted);
            const column = tile.columns[program.index()];
            const out = try lease.allocator.alloc(i64, tile.len);
            for (out, column.data.int, 0..) |*x, value, i| x.* = if (C.isSet(column.valid, i)) value + 1 else 0;
            return .{ .data = .{ .int = out } };
        }
        fn onlySlot(_: *const anyopaque, program: C.ProgramId) ?usize {
            return program.index();
        }
    };
    var took: [2]usize = undefined;
    for (&took, [_]usize{ 200, 400 }) |*bytes, n| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const columns = try arena.allocator().alloc(C.Column, n);
        const programs = try arena.allocator().alloc(C.ProgramId, n);
        for (columns, programs, 0..) |*column, *program, i| {
            program.* = .of(n - 1 - i);
            column.* = .{ .data = .{ .dictionary = .{
                .values = .{ .int = &.{ 10, 20, 30 } },
                .codes = &.{ 2, 0, 2, 1 },
                .id = i,
            } } };
        }
        var counted: t.FailingAllocator = .init(arena.allocator(), .{});
        const a = counted.allocator();
        var ctx: u8 = 0;
        var r: Remembering = try .init(a, .{ .ctx = &ctx, .evaluate = Next.evaluate, .only_slot = Next.onlySlot }, programs, 1 << 30, 1);
        defer r.deinit(a);
        // The second time with fewer columns, as if some had been left out.
        for ([_]usize{ n, n / 2 }) |width| for (programs) |program| if (program.index() < width) {
            const got = try r.eval(program, .{ .columns = columns[0..width], .len = 4 }, .{ .allocator = a, .bytes = 1 << 30 });
            for ([_]i64{ 31, 11, 31, 21 }, got.data.dictionary.codes) |want, code|
                try t.expectEqual(want, got.data.dictionary.values.int[code]);
        };
        bytes.* = counted.allocated_bytes;
    }
    errdefer std.debug.print("{d} bytes, and {d} for twice the columns\n", .{ took[0], took[1] });
    try t.expect(took[1] < took[0] * 5 / 2);
}
