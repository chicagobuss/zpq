//! Arrow batches against the rows they were made of, and those that the workers make against those of the sink.

const std = @import("std");
const c = @import("contract.zig");
const arrow = @import("output/arrow.zig");
const shapes = @import("shapes.zig");
const frames = @import("output/frames.zig");
const ledger = @import("../core/ledger.zig");
const dec_sum = @import("../core/dec_sum.zig");
const Diag = @import("../core/diag.zig").Diag;
const drive_tests = @import("drive_tests.zig");
const FailsOnce = @import("text_tests.zig").FailsOnce;
const Bench = drive_tests.Bench;
const attemptOf = drive_tests.attemptOf;
const handed_out = drive_tests.handed_out;
const numbers = drive_tests.numbers;
const Allocator = std.mem.Allocator;
const Batch = arrow.Batch;
const Cell = arrow.Cell;
const t = std.testing;

const List = struct {
    rows: std.ArrayList(i64) = .empty,

    fn out(l: *List) arrow.Out {
        return .{ .ctx = l, .schema = schema, .batch = batch };
    }
    fn schema(_: *anyopaque, _: c.Schema) anyerror!void {}
    fn batch(ctx: *anyopaque, got: arrow.Batch) anyerror!void {
        const l: *List = @ptrCast(@alignCast(ctx));
        const values: []align(8) const u8 = @alignCast(got.columns[0].buffers[1]);
        try l.rows.appendSlice(std.testing.allocator, std.mem.bytesAsSlice(i64, values));
    }
};

test "engine arrow: the rows are the same whether the workers or the sink make the batches" {
    const edges: []const c.Edge = &.{.{ .reason = .capacity, .target = 1, .same_rows = true }};
    const rows_of = struct {
        fn run(bench: *Bench, workers: usize, peak: usize, list: *List) !void {
            var sink: arrow.Sink = .init(.all(drive_tests.schema), list.out(), null);
            bench.sink = sink.sink();
            var attempts = [_]c.Attempt{ attemptOf(handed_out, workers, edges), attemptOf(handed_out, 1, &.{}) };
            for (&attempts) |*attempt| attempt.budget.peak = peak;
            try bench.run(&attempts);
        }
    }.run;
    var want: List = .{};
    defer want.rows.deinit(t.allocator);
    var alone: Bench = .{ .disk = .{ .files = &.{numbers} } };
    try rows_of(&alone, 1, 1 << 20, &want);
    try t.expect(want.rows.items.len > 0);
    for ([_]usize{ 2, 3, 8 }) |workers| for (0..numbers.len + 1) |slow| for ([_]usize{ 1, 2, std.math.maxInt(usize) }) |room| {
        for ([_]usize{ 64 << 10, 1 << 20 }) |peak| for (0..5) |_| {
            var bench: Bench = .{ .disk = .{
                .files = &.{numbers},
                .room = room,
                .slow = .{ .segment = slow, .others = workers - 1 },
            } };
            var got: List = .{};
            defer got.rows.deinit(t.allocator);
            try rows_of(&bench, workers, peak, &got);
            try t.expectEqualSlices(i64, want.rows.items, got.rows.items);
        };
    };
    for ([_]usize{ 2, 3 }) |workers| for (0..10_000) |target| {
        var memory: FailsOnce = .{ .target = target };
        var bench: Bench = .{ .disk = .{ .files = &.{numbers} }, .allocator = memory.allocator() };
        var got: List = .{};
        defer got.rows.deinit(t.allocator);
        try rows_of(&bench, workers, 1 << 20, &got);
        try t.expectEqualSlices(i64, want.rows.items, got.rows.items);
        if (memory.asked.load(.monotonic) <= target) break;
    } else return error.TestUnexpectedResult;
}

const plenty: c.Lease = .{ .allocator = t.allocator, .bytes = std.math.maxInt(usize) };

/// Compares batches with the rows of a plain tile, one after another.
const Compared = struct {
    schema: c.Schema,
    want: c.Tile,
    begun: bool = false,
    rows: usize = 0,
    batches: usize = 0,

    fn out(s: *Compared) arrow.Out {
        return .{ .ctx = s, .schema = begin, .batch = batch };
    }

    fn begin(ctx: *anyopaque, got: c.Schema) anyerror!void {
        const s: *Compared = @ptrCast(@alignCast(ctx));
        try t.expect(!s.begun and s.batches == 0);
        try t.expectEqual(s.schema.ptr, got.ptr);
        s.begun = true;
    }

    fn batch(ctx: *anyopaque, got: Batch) anyerror!void {
        const s: *Compared = @ptrCast(@alignCast(ctx));
        try t.expect(s.begun);
        try t.expect(got.rows > 0 and got.rows <= arrow.batch_rows and s.rows + got.rows <= s.want.len);
        for (s.schema, s.want.columns, got.columns) |field, want, part| {
            errdefer std.debug.print("column {s}\n", .{field.name});
            const there = part.buffers[0];
            var nulls: usize = 0;
            for (0..got.rows) |row| {
                errdefer std.debug.print("row {d}\n", .{row});
                const has = there.len == 0 or there[row / 8] >> @intCast(row % 8) & 1 != 0;
                nulls += @intFromBool(!has);
                try t.expectEqual(field.meaning != .null_only and c.isSet(want.valid, s.rows + row), has);
                try same(field.meaning, want, s.rows + row, has, part, row);
            }
            try t.expectEqual(nulls, part.nulls);
            try t.expectEqual(nulls > 0, there.len > 0);
        }
        s.rows += got.rows;
        s.batches += 1;
    }

    fn same(meaning: c.Meaning, want: c.Column, from: usize, has: bool, part: Batch.Part, row: usize) !void {
        const values = part.buffers[1];
        switch (Cell.of(meaning)) {
            .bit => try t.expectEqual(has and want.data.boolean[from], values[row / 8] >> @intCast(row % 8) & 1 != 0),
            .text => {
                const ends = std.mem.bytesAsSlice(i32, @as([]align(4) const u8, @alignCast(values)));
                const text = part.buffers[2][@intCast(ends[row])..@intCast(ends[row + 1])];
                try t.expectEqualStrings(if (has) want.data.bytes[from] else "", text);
            },
            inline else => |cell| {
                const T = cell.Type();
                const got = std.mem.bytesAsSlice(T, @as([]align(@alignOf(T)) const u8, @alignCast(values)))[row];
                if (!has) return t.expectEqual(0, got);
                switch (want.data) {
                    .double => |list| if (@typeInfo(T) == .float) try t.expectEqual(@as(T, @floatCast(list[from])), got) else return error.TestUnexpectedResult,
                    inline .int, .wide => |list| if (@typeInfo(T) == .int) try t.expectEqual(@as(i128, list[from]), @as(i128, got)) else return error.TestUnexpectedResult,
                    else => return error.TestUnexpectedResult,
                }
            },
        }
    }
};

const everything = [_]c.Field{
    .{ .name = "yes", .meaning = .boolean, .nullable = true },
    .{ .name = "i8", .meaning = .int8, .nullable = true },
    .{ .name = "u8", .meaning = .uint8, .nullable = true },
    .{ .name = "i16", .meaning = .int16, .nullable = true },
    .{ .name = "u16", .meaning = .uint16, .nullable = true },
    .{ .name = "i32", .meaning = .int32, .nullable = true },
    .{ .name = "u32", .meaning = .uint32, .nullable = true },
    .{ .name = "i64", .meaning = .int64, .nullable = true },
    .{ .name = "u64", .meaning = .uint64, .nullable = true },
    .{ .name = "sum", .meaning = .int128, .nullable = true },
    .{ .name = "f32", .meaning = .float32, .nullable = true },
    .{ .name = "f64", .meaning = .float64, .nullable = true },
    .{ .name = "price", .meaning = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .nullable = true },
    .{ .name = "long", .meaning = .{ .decimal = .{ .precision = 38, .scale = 4 } }, .nullable = true },
    .{ .name = "date", .meaning = .date, .nullable = true },
    .{ .name = "time", .meaning = .{ .time = .{ .unit = .millis } }, .nullable = true },
    .{ .name = "finer", .meaning = .{ .time = .{ .unit = .nanos } }, .nullable = true },
    .{ .name = "at", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = false } }, .nullable = true },
    .{ .name = "old", .meaning = .int96, .nullable = true },
    .{ .name = "text", .meaning = .text, .nullable = true },
    .{ .name = "json", .meaning = .json, .nullable = true },
    .{ .name = "bytes", .meaning = .{ .binary = .{} }, .nullable = true },
};

/// A value of every width, from the lowest to the highest its type has.
fn anything(a: Allocator, random: std.Random, rows: usize, some_null: bool) !c.Tile {
    const columns = try a.alloc(c.Column, everything.len);
    for (everything, columns) |field, *column| {
        const valid = try a.alloc(u64, arrow.wordsFor(rows));
        for (valid) |*word| word.* = random.int(u64) | random.int(u64);
        column.valid = if (some_null) valid else &.{};
        column.data = switch (field.lane()) {
            .boolean => blk: {
                const list = try a.alloc(bool, rows);
                for (list) |*x| x.* = random.boolean();
                break :blk .{ .boolean = list };
            },
            .double => blk: {
                const list = try a.alloc(f64, rows);
                for (list) |*x| x.* = random.floatNorm(f32);
                break :blk .{ .double = list };
            },
            .bytes => blk: {
                const list = try a.alloc(c.Text, rows);
                for (list) |*x| x.* = ([_][]const u8{ "", "a", "größer", "a text that is longer than the others" })[random.uintLessThan(usize, 4)];
                break :blk .{ .bytes = list };
            },
            inline .int, .wide => |lane| blk: {
                const T = if (lane == .int) i64 else i128;
                const list = try a.alloc(T, rows);
                for (list) |*x| x.* = switch (Cell.of(field.meaning)) {
                    .bit, .text, .f32, .f64 => unreachable,
                    // What the type and the lane both hold: an unsigned number is in the narrow lane only if it fits.
                    inline else => |cell| number: {
                        const Own = cell.Type();
                        const Both = if (std.math.maxInt(Own) <= std.math.maxInt(T)) Own else if (@typeInfo(Own).int.signedness == .signed) T else @Int(.unsigned, @bitSizeOf(T) - 1);
                        break :number switch (random.uintLessThan(u8, 4)) {
                            0 => std.math.minInt(Both),
                            1 => std.math.maxInt(Both),
                            else => random.int(Both),
                        };
                    },
                };
                break :blk @unionInit(@FieldType(c.Column, "data"), @tagName(lane), list);
            },
        };
    }
    return .{ .columns = columns, .len = rows };
}

test "arrow: every type comes out as it went in, whatever way a tile says it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var prng: std.Random.DefaultPrng = .init(70);
    for ([_]bool{ false, true }) |some_null| {
        const plain = try anything(arena.allocator(), prng.random(), 2300, some_null);
        // One batch, and batches that end inside of tiles.
        for ([_]usize{ arrow.batch_bytes, 40_000 }) |enough| {
            var ways: shapes.Ways = try .init(t.allocator, plain);
            defer ways.deinit();
            while (ways.next()) |way| {
                errdefer way.print();
                var compared: Compared = .{ .schema = &everything, .want = plain, .begun = true };
                var rows: arrow.Rows = .init(t.allocator, .all(&everything));
                defer rows.deinit();
                while (try way.next()) |tile| {
                    var lane: usize = 0;
                    while (true) {
                        const filled = rows.fill(tile, lane, enough);
                        lane = filled.lane;
                        if (filled.why == .end) break;
                        try t.expectEqual(.enough, filled.why);
                        try Compared.batch(&compared, rows.lend());
                        rows.clear();
                    }
                }
                // The last batch may have ended with the last row.
                if (rows.rows > 0) try Compared.batch(&compared, rows.lend());
                try t.expectEqual(plain.len, compared.rows);
                try t.expectEqual(enough < arrow.batch_bytes, compared.batches > 1);
            }
        }
    }
}

test "arrow: a tile that is refused leaves the rows before it as they were" {
    const schema = [_]c.Field{ .{ .name = "yes", .meaning = .boolean, .nullable = true }, .{ .name = "s", .meaning = .text, .nullable = true } };
    const yes: c.Column = .{ .valid = &.{0b10}, .data = .{ .boolean = &.{ true, true } } };
    const good: c.Tile = .{ .columns = &.{ .{ .data = yes.data }, .{ .data = .{ .bytes = &.{ "ok", "fine" } } } }, .len = 2 };
    // The first tile in which a row has no value. Its last one is refused, when the bits for the others are there.
    const bad: c.Tile = .{ .columns = &.{ yes, .{ .valid = &.{0b10}, .data = .{ .bytes = &.{ "", "\xff" } } } }, .len = 2 };
    const absent: c.Tile = .{ .columns = &.{ yes, .{ .valid = &.{0b10}, .data = .{ .bytes = &.{ "", "x" } } } }, .len = 2 };
    const both: c.Tile = .{ .columns = &.{
        .{ .valid = &.{0b1011}, .data = .{ .boolean = &.{ true, true, true, true } } },
        .{ .valid = &.{0b1011}, .data = .{ .bytes = &.{ "ok", "fine", "", "x" } } },
    }, .len = 4 };

    var rows: arrow.Rows = .init(t.allocator, .all(&schema));
    defer rows.deinit();
    try t.expectEqual(.end, rows.fill(good, 0, arrow.batch_bytes).why);
    const weight = rows.weight;
    try t.expectEqual(.refused, rows.fill(bad, 0, arrow.batch_bytes).why);
    try t.expectEqual(2, rows.rows);
    try t.expectEqual(weight, rows.weight);
    var compared: Compared = .{ .schema = &schema, .want = good, .begun = true };
    try Compared.batch(&compared, rows.lend());
    // They can take more, which says for the first time who has no value.
    try t.expectEqual(.end, rows.fill(absent, 0, arrow.batch_bytes).why);
    compared = .{ .schema = &schema, .want = both, .begun = true };
    try Compared.batch(&compared, rows.lend());

    // And there may be no memory for it, in a tile or in a batch.
    var other: arrow.Rows = .init(t.allocator, .all(&schema));
    defer other.deinit();
    try t.expectEqual(.end, other.fill(absent, 0, arrow.batch_bytes).why);
    for ([_]bool{ false, true }) |join| for (0..100) |target| {
        var memory: std.testing.FailingAllocator = .init(t.allocator, .{});
        var some: arrow.Rows = .init(memory.allocator(), .all(&schema));
        defer some.deinit();
        try t.expectEqual(.end, some.fill(good, 0, arrow.batch_bytes).why);
        memory.fail_index = memory.alloc_index + target;
        memory.resize_fail_index = memory.resize_index;
        const came = if (join) if (some.join(other.lend(), some.piece(other.lend(), 0))) |_| true else |err| blk: {
            try t.expectEqual(error.OutOfMemory, err);
            break :blk false;
        } else some.fill(absent, 0, arrow.batch_bytes).why == .end;
        compared = .{ .schema = &schema, .want = if (came) both else good, .begun = true };
        try Compared.batch(&compared, some.lend());
        try t.expectEqual(compared.want.len, compared.rows);
        if (came) break;
    } else return error.TestUnexpectedResult;
}

/// Hands `tile` on as the workers do, in batches of `each` rows made of a part of it.
fn inPieces(a: Allocator, sink: c.Sink, tile: c.Tile, each: []const usize) !void {
    var rows: arrow.Rows = .init(a, .all(&everything));
    defer rows.deinit();
    const keep = try a.alloc(u64, arrow.wordsFor(tile.len));
    defer a.free(keep);
    var from: usize = 0;
    var i: usize = 0;
    while (from < tile.len) : (i += 1) {
        const to = @min(tile.len, from + each[i % each.len]);
        @memset(keep, 0);
        for (from..to) |row| keep[row / 64] |= @as(u64, 1) << @intCast(row % 64);
        var piece = tile;
        piece.keep = keep;
        rows.clear();
        if (rows.fill(piece, 0, 64 * arrow.batch_bytes).why != .end) return error.OutOfMemory;
        // One in two had to wait, and the worker went on.
        var own: std.heap.ArenaAllocator = .init(a);
        defer own.deinit();
        const waits = i % 2 == 1;
        const frame = if (waits) try rows.frame().retain(rows.frame(), own.allocator()) else rows.frame();
        if (waits) for (rows.columns) |*column| {
            @memset(column.values.items, 0xaa);
            @memset(column.texts.items, 0xaa);
            @memset(column.there.words.items, 0);
            @memset(column.bits.words.items, 0);
        };
        try sink.write(sink.ctx, .{ .frame = frame });
        from = to;
    }
}

/// Every byte of the batches, and where one ends.
const Written = struct {
    bytes: std.ArrayList(u8) = .empty,
    batches: usize = 0,

    fn out(s: *Written) arrow.Out {
        return .{ .ctx = s, .schema = schema, .batch = batch };
    }
    fn schema(_: *anyopaque, _: c.Schema) anyerror!void {}
    fn batch(ctx: *anyopaque, got: Batch) anyerror!void {
        const s: *Written = @ptrCast(@alignCast(ctx));
        try s.bytes.print(t.allocator, "{d} rows", .{got.rows});
        for (got.columns) |part| for (part.buffers) |bytes| {
            try s.bytes.print(t.allocator, ", {d} NULL, {d} bytes: ", .{ part.nulls, bytes.len });
            try s.bytes.appendSlice(t.allocator, bytes);
        };
        s.batches += 1;
    }
};

test "arrow: the batches of an answer are the same, byte for byte, however its rows came" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var prng: std.Random.DefaultPrng = .init(23);
    const all = try anything(arena.allocator(), prng.random(), 20_000, false);
    const some = try anything(arena.allocator(), prng.random(), 20_000, true);
    // The first rows all have a value, and later ones don't.
    const mixed = try anything(arena.allocator(), prng.random(), 20_000, true);
    for (mixed.columns) |column| @memset(@constCast(column.valid[0..100]), ~@as(u64, 0));
    for ([_]c.Tile{ all, some, mixed }) |plain| {
        var want: Written = .{};
        defer want.bytes.deinit(t.allocator);
        for (0..8) |way| for ([_]usize{ c.Lease.least_bytes, std.math.maxInt(usize) }) |memory| {
            errdefer std.debug.print("way {d}, memory {d}\n", .{ way, memory });
            var got: Written = .{};
            defer got.bytes.deinit(t.allocator);
            var sink: arrow.Sink = .init(.all(&everything), got.out(), null);
            const s = sink.sink();
            try s.begin.?(s.ctx, .{ .allocator = t.allocator, .bytes = memory });
            switch (way) {
                0 => try s.write(s.ctx, .{ .tile = plain }),
                1 => try inPieces(t.allocator, s, plain, &.{ 1024, 1, 63, 64, 65, 700 }),
                2 => try inPieces(t.allocator, s, plain, &.{9000}),
                3 => try inPieces(t.allocator, s, plain, &.{ 100, 9000, 77, 1000 }),
                4 => try inPieces(t.allocator, s, plain, &.{20_000}),
                else => {
                    // As one of the workers makes them, with a little memory and with a lot.
                    const lease: c.Lease = .{ .allocator = t.allocator, .bytes = @as(usize, 1) << @intCast(4 * way) };
                    const step = try s.encode.?(s.ctx, lease, 2);
                    defer step.deinit(step.ctx);
                    const worker = step.worker(step.ctx, 1);
                    var reply = try worker.tile(worker.ctx, plain);
                    while (reply.flow == .more) : (reply = try worker.more(worker.ctx)) try s.write(s.ctx, reply.output.?);
                    reply = try worker.endSegment(worker.ctx, 0, null);
                    if (reply.output) |offer| try s.write(s.ctx, offer);
                },
            }
            try s.commit(s.ctx);
            if (want.batches == 0) std.mem.swap(Written, &want, &got) else {
                try t.expectEqual(want.batches, got.batches);
                try t.expect(std.mem.eql(u8, want.bytes.items, got.bytes.items));
            }
        };
        try t.expect(want.batches > 2);
    }
}

test "arrow: a text that would end too far into the texts of a batch begins the next one" {
    const schema = [_]c.Field{.{ .name = "s", .meaning = .text }};
    var rows: arrow.Rows = .init(t.allocator, .all(&schema));
    defer rows.deinit();
    try t.expectEqual(.end, rows.fill(.{ .columns = &.{.{ .data = .{ .bytes = &.{"four"} } }}, .len = 1 }, 0, arrow.batch_bytes).why);
    // Which of them fit is clear from where they end, before anybody looks at them.
    const longest = std.math.maxInt(i32);
    for ([_]struct { ends: []const i32, rows: usize }{
        .{ .ends = &.{ 0, longest - 4 }, .rows = 1 },
        .{ .ends = &.{ 0, longest - 3 }, .rows = 0 },
        .{ .ends = &.{ 0, 5, 7, longest - 4 }, .rows = 3 },
        .{ .ends = &.{ 0, 5, 7, longest - 3 }, .rows = 2 },
        // From the second row on.
        .{ .ends = &.{ -5, 0, 7, longest - 4, longest - 4 }, .rows = 2 },
        .{ .ends = &.{ -5, 0, 7, longest - 3, longest - 3 }, .rows = 1 },
    }) |case| {
        const buffers: [3][]const u8 = .{ "", std.mem.sliceAsBytes(case.ends), "" };
        const batch: Batch = .{ .rows = case.ends.len - 1, .columns = &.{.{ .nulls = 0, .buffers = buffers, .count = 3 }} };
        try t.expectEqual(case.rows, rows.piece(batch, @intFromBool(case.ends[0] < 0)).rows);
    }
}

test "arrow: a batch has 65,536 rows, and says which are NULL once one is" {
    const schema = [_]c.Field{.{ .name = "n", .meaning = .int64, .nullable = true }};
    const n = 2 * arrow.batch_rows + 100;
    const values = try t.allocator.alloc(i64, n);
    defer t.allocator.free(values);
    for (values, 0..) |*x, i| x.* = @intCast(i);
    const valid = try t.allocator.alloc(u64, arrow.wordsFor(n));
    defer t.allocator.free(valid);
    @memset(valid, ~@as(u64, 0));
    valid[40_001 / 64] &= ~(@as(u64, 1) << (40_001 % 64));
    const plain: c.Tile = .{ .columns = &.{.{ .valid = valid, .data = .{ .int = values } }}, .len = n };
    var compared: Compared = .{ .schema = &schema, .want = plain };
    var sink: arrow.Sink = .init(.all(&schema), compared.out(), null);
    const s = sink.sink();
    try s.begin.?(s.ctx, plenty);
    try s.write(s.ctx, .{ .tile = plain });
    try t.expectEqual(2, compared.batches);
    try s.commit(s.ctx);
    try t.expectEqual(3, compared.batches);
    try t.expectEqual(n, compared.rows);
}

test "arrow: an answer without rows has its columns, and one that failed before its first row has nothing" {
    const schema = [_]c.Field{.{ .name = "x", .meaning = .int64 }};
    const none: c.Tile = .{ .columns = &.{.{ .data = .{ .int = &.{} } }}, .len = 0 };
    var compared: Compared = .{ .schema = &schema, .want = none };
    var sink: arrow.Sink = .init(.all(&schema), compared.out(), null);
    const s = sink.sink();
    try s.begin.?(s.ctx, plenty);
    try s.write(s.ctx, .{ .tile = none });
    s.abort(s.ctx);
    try t.expect(!compared.begun);
    try s.begin.?(s.ctx, plenty);
    try s.commit(s.ctx);
    try t.expect(compared.begun and compared.batches == 0);
}

/// Counts what comes, and holds nothing of it.
const Counted = struct {
    rows: u64 = 0,
    bytes: usize = 0,
    batches: usize = 0,

    fn out(s: *Counted) arrow.Out {
        return .{ .ctx = s, .schema = schema, .batch = batch };
    }
    fn schema(_: *anyopaque, _: c.Schema) anyerror!void {}
    fn batch(ctx: *anyopaque, got: Batch) anyerror!void {
        const s: *Counted = @ptrCast(@alignCast(ctx));
        s.rows += got.rows;
        for (got.columns) |part| for (part.buffers) |bytes| {
            s.bytes += bytes.len;
        };
        s.batches += 1;
    }
};

test "arrow: a long text that a dictionary repeats is counted before it is copied, and all that is held is in the budget" {
    const schema = [_]c.Field{.{ .name = "s", .meaning = .text, .nullable = true }};
    const long = try t.allocator.alloc(u8, 48 << 10);
    defer t.allocator.free(long);
    @memset(long, 'x');
    // 48 MiB in all, for a query that may have 40.
    const codes: [1024]u32 = @splat(0);
    const tile: c.Tile = .{ .columns = &.{.{ .data = .{ .dictionary = .{ .values = .{ .bytes = &.{long} }, .codes = &codes } } }}, .len = codes.len };
    const limit = 40 << 20;
    // What a batch is meant to have and one text more, half as much again for what comes next, and the old one while it
    // grows. And the same for what the workers have together.
    const bound = 5 * (arrow.batch_bytes + limit / frames.small_part + 2 * long.len) / 2;
    for ([_]bool{ false, true }) |fixed| for ([_]usize{ 0, 1, 4 }) |workers| {
        var budget: ledger.SharedBudget = .{ .limit = limit };
        var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
        const lease: c.Lease = .{ .allocator = charged.allocator(), .bytes = if (fixed) c.Lease.least_bytes else limit, .least = fixed };
        var counted: Counted = .{};
        var sink: arrow.Sink = .init(.all(&schema), counted.out(), null);
        const s = sink.sink();
        try s.begin.?(s.ctx, lease);
        if (workers == 0) try s.write(s.ctx, .{ .tile = tile }) else {
            const step = try s.encode.?(s.ctx, lease, workers);
            defer step.deinit(step.ctx);
            const worker = step.worker(step.ctx, 0);
            var reply = try worker.tile(worker.ctx, tile);
            while (true) {
                if (reply.output) |offer| try s.write(s.ctx, offer);
                if (reply.flow != .more) break;
                reply = try worker.more(worker.ctx);
            }
            reply = try worker.endSegment(worker.ctx, 0, null);
            if (reply.output) |offer| try s.write(s.ctx, offer);
        }
        try s.commit(s.ctx);
        try t.expectEqual(codes.len, counted.rows);
        try t.expect(counted.bytes > codes.len * long.len);
        try t.expect(budget.peak.load(.monotonic) <= bound);
        try t.expectEqual(0, budget.used.load(.monotonic));
    };
}

test "arrow: a sink whose memory ran out says how many rows are out, and drops the others" {
    const schema = [_]c.Field{.{ .name = "s", .meaning = .text }};
    var texts: [600]c.Text = undefined;
    const len = 7000;
    const bytes = try t.allocator.alloc(u8, texts.len * len);
    defer t.allocator.free(bytes);
    for (&texts, 0..) |*text, i| {
        text.* = bytes[i * len ..][0..len];
        @memset(bytes[i * len ..][0..len], @intCast('a' + i % 26));
    }
    // One that needs more memory than all the batches before it.
    texts[500] = bytes[0 .. 300 * len];
    const plain: c.Tile = .{ .columns = &.{.{ .data = .{ .bytes = &texts } }}, .len = texts.len };
    var budget: ledger.SharedBudget = .{ .limit = 16 << 20 };
    var in_batches: usize = 0; // how often a batch was out before memory ended
    for (0..200) |target| {
        var compared: Compared = .{ .schema = &schema, .want = plain };
        var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
        var memory: std.testing.FailingAllocator = .init(charged.allocator(), .{ .fail_index = target, .resize_fail_index = 0 });
        var sink: arrow.Sink = .init(.all(&schema), compared.out(), null);
        const s = sink.sink();
        try s.begin.?(s.ctx, .{ .allocator = memory.allocator(), .bytes = c.Lease.least_bytes, .least = true });
        const came = if (s.write(s.ctx, .{ .tile = plain })) |_| true else |err| blk: {
            try t.expectEqual(error.OutOfMemory, err);
            break :blk false;
        };
        const out = s.resumeAt.?(s.ctx).?;
        try t.expectEqual(compared.rows, out);
        try t.expect(out < plain.len); // the last ones aren't a batch yet
        s.abort(s.ctx);
        try t.expectEqual(0, budget.used.load(.monotonic));
        try t.expectEqual(out, compared.rows);
        in_batches += @intFromBool(!came and out > 0);
        // The next attempt begins after them.
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = 16 << 20 });
        var keep: [arrow.wordsFor(texts.len)]u64 = @splat(0);
        for (@intCast(out)..texts.len) |lane| keep[lane / 64] |= @as(u64, 1) << @intCast(lane % 64);
        try s.write(s.ctx, .{ .tile = .{ .columns = plain.columns, .len = plain.len, .keep = &keep } });
        try s.commit(s.ctx);
        try t.expectEqual(plain.len, compared.rows);
        try t.expectEqual(0, budget.used.load(.monotonic));
        if (came) break;
    } else return error.TestUnexpectedResult;
    try t.expect(in_batches > 0);
}

test "arrow: batches that are out aren't given again, and others in their place are of another file" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var prng: std.Random.DefaultPrng = .init(24);
    const plain = try anything(arena.allocator(), prng.random(), 20_000, true);
    // The same but for one value in the first batch, and in the last.
    var others: [2]c.Tile = undefined;
    for (&others, [_]usize{ 5, 19_999 }) |*other, lane| {
        const columns = try arena.allocator().dupe(c.Column, plain.columns);
        const column = for (columns) |*column| {
            if (column.data == .int) break column;
        } else return error.TestUnexpectedResult;
        const values = try arena.allocator().dupe(i64, column.data.int);
        const valid = try arena.allocator().dupe(u64, column.valid);
        values[lane] = if (c.isSet(valid, lane) and values[lane] == 1) 0 else 1;
        valid[lane / 64] |= @as(u64, 1) << @intCast(lane % 64);
        column.* = .{ .data = .{ .int = values }, .valid = valid };
        other.* = plain;
        other.columns = columns;
    }
    var want: Written = .{};
    defer want.bytes.deinit(t.allocator);
    var once: arrow.Sink = .init(.all(&everything), want.out(), null);
    const whole = once.sink();
    try whole.begin.?(whole.ctx, .{ .allocator = t.allocator, .bytes = 1 << 20 });
    try whole.write(whole.ctx, .{ .tile = plain });
    try whole.commit(whole.ctx);
    const Case = struct { again: c.Tile, rows: usize = 20_000, fails: bool = false };
    for ([_]Case{
        .{ .again = plain },
        .{ .again = others[0], .fails = true },
        .{ .again = others[1] }, // that one wasn't out
        .{ .again = plain, .rows = 100, .fails = true },
    }, 0..) |case, n| {
        errdefer std.debug.print("case {d}\n", .{n});
        var got: Written = .{};
        defer got.bytes.deinit(t.allocator);
        var sink: arrow.Sink = .init(.all(&everything), got.out(), null);
        sink.recheck = .{};
        const s = sink.sink();
        try t.expectEqual(.rechecked, s.mode);
        try s.begin.?(s.ctx, .{ .allocator = t.allocator, .bytes = c.Lease.least_bytes });
        try s.write(s.ctx, .{ .tile = plain });
        const out = s.resumeAt.?(s.ctx).?;
        try t.expect(out > 0 and out < plain.len);
        s.abort(s.ctx);
        // The next attempt has more memory, and its rows come in other pieces.
        try s.begin.?(s.ctx, .{ .allocator = t.allocator, .bytes = 1 << 20 });
        var again = case.again;
        again.len = case.rows;
        const ran = inPieces(t.allocator, s, again, &.{ 1024, 1, 63, 64, 65, 700 });
        if (case.fails) {
            if (ran) |_| try t.expectError(error.SourceChanged, s.commit(s.ctx)) else |err| try t.expectEqual(error.SourceChanged, err);
            s.abort(s.ctx);
            continue;
        }
        try ran;
        try s.commit(s.ctx);
        try t.expectEqual(want.batches, got.batches);
        try t.expectEqual(n == 0, std.mem.eql(u8, want.bytes.items, got.bytes.items));
    }
}

test "arrow: nothing follows a batch that may be out in part" {
    const Breaks = struct {
        fn schema(_: *anyopaque, _: c.Schema) anyerror!void {}
        fn batch(_: *anyopaque, _: Batch) anyerror!void {
            return error.OutOfMemory;
        }
    };
    const schema = [_]c.Field{.{ .name = "n", .meaning = .int64 }};
    const values: [arrow.batch_rows + 1]i64 = @splat(7);
    var nobody: u8 = 0;
    var sink: arrow.Sink = .init(.all(&schema), .{ .ctx = &nobody, .schema = Breaks.schema, .batch = Breaks.batch }, null);
    const s = sink.sink();
    try s.begin.?(s.ctx, .{ .allocator = t.allocator, .bytes = c.Lease.least_bytes });
    try t.expectError(error.OutOfMemory, s.write(s.ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .int = &values } }}, .len = values.len } }));
    try t.expectEqual(null, s.resumeAt.?(s.ctx));
    s.abort(s.ctx);
}

test "arrow: a value that has no room is an error with the column's name, and the rows before it stay" {
    const big = @as(i128, std.math.maxInt(i64)) + 1;
    for ([_]struct { c.Meaning, c.Plain, anyerror }{
        .{ .int128, .{ .wide = &.{ 1, 2, big } }, error.AggIntTooWide },
        .{ .int96, .{ .wide = &.{ 1, 2, big } }, error.Int96OutOfRange },
        .{ .text, .{ .bytes = &.{ "a", "b", "\xff" } }, error.InvalidUtf8 },
        .{ .json, .{ .bytes = &.{ "1", "{}", "\"\xff\"" } }, error.InvalidUtf8 },
        .{ .text, .{ .int = &.{ 1, 2, 3 } }, error.SchemaMismatch },
    }) |case| {
        const schema = [_]c.Field{ .{ .name = "first", .meaning = .int8 }, .{ .name = "it", .meaning = case[0], .nullable = true } };
        const first: c.Column = .{ .data = .{ .int = &.{ 5, 6, 7 } } };
        const it: c.Column = .{ .data = switch (case[1]) {
            inline else => |list, tag| @unionInit(@FieldType(c.Column, "data"), @tagName(tag), list),
        } };
        const plain: c.Tile = .{ .columns = &.{ first, it }, .len = 3 };
        const fine = case[2] != error.SchemaMismatch;
        var compared: Compared = .{ .schema = &schema, .want = plain };
        var diag: Diag = .{};
        var sink: arrow.Sink = .init(.all(&schema), compared.out(), &diag);
        const s = sink.sink();
        try s.begin.?(s.ctx, plenty);
        if (fine) try s.write(s.ctx, .{ .tile = .{ .columns = plain.columns, .len = 2 } });
        try t.expectError(case[2], s.write(s.ctx, .{ .tile = .{ .columns = plain.columns, .len = 3, .keep = &.{0b100} } }));
        try t.expectEqualStrings("it", diag.column.get());
        // Where the row is NULL or not wanted, nobody looks at the value.
        if (!fine) {
            s.abort(s.ctx);
            continue;
        }
        const absent: c.Column = .{ .valid = &.{0b011}, .data = it.data };
        compared.want = .{ .columns = &.{ first, absent }, .len = 3 };
        try s.write(s.ctx, .{ .tile = .{ .columns = compared.want.columns, .len = 3, .keep = &.{0b100} } });
        try s.commit(s.ctx);
        try t.expectEqual(3, compared.rows);
    }
}

test "arrow: the state of an average is two columns, wherever a tile has its sum and its count" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const slots = [_]c.Field{
        .{ .name = "", .meaning = .int64 },
        .{ .name = "", .meaning = .{ .binary = .{ .fixed_len = 24 } }, .nullable = true },
        .{ .name = "g", .meaning = .int64 },
        .{ .name = "", .meaning = .float64, .nullable = true },
    };
    const columns: arrow.Columns = try .of(arena.allocator(), &slots, &.{
        .{ .name = "d", .is = .{ .avg_state = .{ .sum = 1, .count = 0, .decimal_scale = 2 } } },
        .{ .name = "g", .is = .{ .column = .{ .slot = 2, .nullable = false } } },
        .{ .name = "f", .is = .{ .avg_state = .{ .sum = 3, .count = 0, .decimal_scale = null } } },
    }, null);
    const wanted = [_]c.Field{
        .{ .name = "d__sum", .meaning = .{ .decimal = .{ .precision = 38, .scale = 2 } }, .nullable = true },
        .{ .name = "d__count", .meaning = .int64 },
        .{ .name = "g", .meaning = .int64 },
        .{ .name = "f__sum", .meaning = .float64, .nullable = true },
        .{ .name = "f__count", .meaning = .int64 },
    };
    try t.expectEqualDeep(@as(c.Schema, &wanted), columns.fields);

    const most = 99_999_999_999_999_999_999_999_999_999_999_999_999;
    var sums: [4][24]u8 = undefined;
    for (&sums, [_]i192{ 12_345, 0, -most, most + 1 }) |*to, sum| dec_sum.writeI192Le(to, sum);
    const counts: c.Column = .{ .data = .{ .int = &.{ 2, 0, 3, 4 } } };
    const groups: c.Column = .{ .data = .{ .int = &.{ 7, 8, 9, 10 } } };
    const doubles: c.Column = .{ .valid = &.{0b1101}, .data = .{ .double = &.{ 0.5, 0, -1.5, 2 } } };
    const tile = [_]c.Column{ counts, .{ .valid = &.{0b1101}, .data = .{ .bytes = &.{ &sums[0], "", &sums[2], &sums[3] } } }, groups, doubles };
    const decimals: c.Column = .{ .valid = &.{0b101}, .data = .{ .wide = &.{ 12_345, 0, -most } } };
    var compared: Compared = .{ .schema = columns.fields, .want = .{ .columns = &.{ decimals, counts, groups, doubles, counts }, .len = 3 } };
    var diag: Diag = .{};
    var sink: arrow.Sink = .init(columns, compared.out(), &diag);
    const s = sink.sink();
    try s.begin.?(s.ctx, plenty);
    // The last sum has 39 digits. It's an error only if somebody wants its row.
    try s.write(s.ctx, .{ .tile = .{ .columns = &tile, .len = 4, .keep = &.{0b0111} } });
    try t.expectError(error.DecimalOverflow, s.write(s.ctx, .{ .tile = .{ .columns = &tile, .len = 4, .keep = &.{0b1000} } }));
    try t.expectEqualStrings("d__sum", diag.column.get());
    try s.commit(s.ctx);
    try t.expectEqual(3, compared.rows);
}

test "arrow: avg_state expanded name collision refuses with DuplicateOutputColumn" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const slots = [_]c.Field{
        .{ .name = "", .meaning = .int64 },
        .{ .name = "", .meaning = .float64, .nullable = true },
        .{ .name = "a__count", .meaning = .int64 },
    };
    var diag: Diag = .{};
    try t.expectError(error.DuplicateOutputColumn, arrow.Columns.of(arena.allocator(), &slots, &.{
        .{ .name = "a", .is = .{ .avg_state = .{ .sum = 1, .count = 0, .decimal_scale = null } } },
        .{ .name = "a__count", .is = .{ .column = .{ .slot = 2, .nullable = false } } },
    }, &diag));
    try t.expectEqualStrings("a__count", diag.column.get());
}

test "arrow: a column ends before its texts have more bytes than an i32 can say" {
    const column: c.Column = .{ .valid = &.{0b1101}, .data = .{ .bytes = &.{ "four", "not there", "five5", "six666" } } };
    const all = [_]u32{ 0, 1, 2, 3 };
    for ([_][2]usize{ .{ 3, 0 }, .{ 4, 2 }, .{ 8, 2 }, .{ 9, 3 }, .{ 14, 3 }, .{ 15, 4 } }) |case|
        try t.expectEqual(case[1], try arrow.itemsThatFit(.text, column, &all, case[0]));
}

test "arrow: there may be no memory at any point" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var prng: std.Random.DefaultPrng = .init(7);
    const plain = try anything(arena.allocator(), prng.random(), 1500, true);
    for ([_]bool{ false, true }) |by_workers| try t.checkAllAllocationFailures(t.allocator, struct {
        fn run(a: Allocator, tile: c.Tile, in_pieces: bool) !void {
            var compared: Compared = .{ .schema = &everything, .want = tile };
            var sink: arrow.Sink = .init(.all(&everything), compared.out(), null);
            const s = sink.sink();
            errdefer s.abort(s.ctx);
            try s.begin.?(s.ctx, .{ .allocator = a, .bytes = std.math.maxInt(usize) });
            if (in_pieces) try inPieces(a, s, tile, &.{ 400, 33 }) else try s.write(s.ctx, .{ .tile = tile });
            try s.commit(s.ctx);
            try t.expectEqual(tile.len, compared.rows);
        }
    }.run, .{ plain, by_workers });
}
