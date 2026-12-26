//! Text that the workers write against text that the sink writes, with the driver's test bench and the real last step.

const std = @import("std");
const c = @import("contract.zig");
const text = @import("output/text.zig");
const recheck = @import("output/recheck.zig");
const Diag = @import("../core/diag.zig").Diag;
const drive_tests = @import("drive_tests.zig");
const Bench = drive_tests.Bench;
const attemptOf = drive_tests.attemptOf;
const handed_out = drive_tests.handed_out;
const numbers = drive_tests.numbers;
const schema = drive_tests.schema;

const none = std.math.maxInt(usize);

/// A list of numbers, each wide enough that a few of them are a frame when memory is short. One can't be written.
const List = struct {
    pub const name = "list";
    pub const between = ", ";
    var unwritable: ?i64 = null;

    pub fn open(w: *std.Io.Writer, _: c.Schema, _: ?[]const c.Bound.Shape) !void {
        try w.writeAll("[");
    }
    pub fn row(w: *std.Io.Writer, _: c.Schema, _: ?[]const c.Bound.Shape, tile: c.Tile, lane: usize, diag: ?*Diag) !void {
        const column = tile.columns[0];
        if (!c.isSet(column.valid, lane)) return w.writeAll("null");
        const n = column.data.int[lane];
        try w.print("{d:0>90}", .{@as(u64, @intCast(n))});
        if (n != unwritable) return;
        Diag.set(diag, "n", .{ .invalid_time = .{ .value = n } });
        return error.Unwritable;
    }
    pub fn close(w: *std.Io.Writer) !void {
        try w.writeAll("]");
    }
};

/// Fails one allocation, the `target`th, whichever thread asks for it.
pub const FailsOnce = struct {
    target: usize,
    asked: std.atomic.Value(usize) = .init(0),

    pub fn allocator(f: *FailsOnce) std.mem.Allocator {
        return .{ .ptr = f, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
    fn fails(ctx: *anyopaque) bool {
        const f: *FailsOnce = @ptrCast(@alignCast(ctx));
        return f.asked.fetchAdd(1, .monotonic) == f.target;
    }
    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        return if (fails(ctx)) null else std.testing.allocator.rawAlloc(len, alignment, ret);
    }
    fn resize(_: *anyopaque, old: []u8, alignment: std.mem.Alignment, len: usize, ret: usize) bool {
        return std.testing.allocator.rawResize(old, alignment, len, ret);
    }
    fn remap(_: *anyopaque, old: []u8, alignment: std.mem.Alignment, len: usize, ret: usize) ?[*]u8 {
        return std.testing.allocator.rawRemap(old, alignment, len, ret);
    }
    fn free(_: *anyopaque, old: []u8, alignment: std.mem.Alignment, ret: usize) void {
        std.testing.allocator.rawFree(old, alignment, ret);
    }
};

test "engine text: it is the same whether the workers or the sink write the rows" {
    const t = std.testing;
    const edges: []const c.Edge = &.{.{ .reason = .capacity, .target = 1, .same_rows = true }};
    const text_of = struct {
        fn run(bench: *Bench, workers: usize, peak: usize, rechecks: bool, diag: *Diag, out: *std.Io.Writer.Allocating) !void {
            var sink: text.Sink(List) = .init(schema, &out.writer, diag);
            var buffer: [100]u8 = undefined;
            var rechecked: recheck.Writer = .init(&out.writer, &buffer);
            if (rechecks) {
                sink.rechecked = &rechecked;
                bench.sources = &drive_tests.unpinned;
            }
            bench.sink = sink.sink();
            var attempts = [_]c.Attempt{ attemptOf(handed_out, workers, edges), attemptOf(handed_out, 1, &.{}) };
            for (&attempts) |*attempt| attempt.budget.peak = peak;
            try bench.run(&attempts);
        }
    }.run;
    defer List.unwritable = null;
    for ([_]?i64{ null, 1, 4, 6, 9, 12 }) |unwritable| {
        List.unwritable = unwritable;
        var want: std.Io.Writer.Allocating = .init(t.allocator);
        defer want.deinit();
        var alone: Bench = .{ .disk = .{ .files = &.{numbers} } };
        var said: Diag = .{};
        const ends: anyerror!void = if (unwritable == null) {} else error.Unwritable;
        try t.expectEqual(ends, text_of(&alone, 1, 1 << 20, false, &said, &want));

        // A segment that comes late, workers that go one after another from some point on, and frames of any size.
        for ([_]usize{ 2, 3, 8 }) |workers| for (0..numbers.len + 1) |slow| for ([_]usize{ 1, 2, none }) |room| for ([_]bool{ false, true }) |rechecks| {
            for ([_]usize{ 64 << 10, 1 << 20 }) |peak| for (0..10) |_| {
                var bench: Bench = .{ .disk = .{
                    .files = &.{numbers},
                    .room = room,
                    .slow = .{ .segment = slow, .others = workers - 1 },
                } };
                var got: std.Io.Writer.Allocating = .init(t.allocator);
                defer got.deinit();
                var diag: Diag = .{};
                try t.expectEqual(ends, text_of(&bench, workers, peak, rechecks, &diag, &got));
                try t.expectEqualStrings(want.written(), got.written());
                try t.expectEqualDeep(said.detail, diag.detail);
                // Where the workers hold more tiles than there is room for, the second attempt writes the missing rows.
                const opened = bench.disk.opened.load(.monotonic);
                try t.expect(opened <= @as(usize, if (workers <= room) 1 else 2));
            };
        };
        // Any allocation can fail. Then the next attempt goes on behind the last frame.
        for ([_]usize{ 2, 3 }) |workers| for ([_]bool{ false, true }) |rechecks| for (0..10_000) |target| {
            var memory: FailsOnce = .{ .target = target };
            var bench: Bench = .{ .disk = .{ .files = &.{numbers} }, .allocator = memory.allocator() };
            var got: std.Io.Writer.Allocating = .init(t.allocator);
            defer got.deinit();
            var diag: Diag = .{};
            try t.expectEqual(ends, text_of(&bench, workers, 1 << 20, rechecks, &diag, &got));
            try t.expectEqualStrings(want.written(), got.written());
            try t.expectEqualDeep(said.detail, diag.detail);
            if (memory.asked.load(.monotonic) <= target) break;
        } else return error.TestUnexpectedResult;
    }
}

test "engine text: an answer that begins in another way than what is out is of another file" {
    const t = std.testing;
    const first: []const c.Column = &.{.{ .data = .{ .int = &.{ 3, 4 } } }};
    // It is noticed at a row, or at the end if there are too few.
    for ([_][]const i64{ &.{ 3, 5, 6 }, &.{3} }) |again| {
        const columns = [_]c.Column{.{ .data = .{ .int = again } }};
        const others: c.Offer = .{ .tile = .{ .len = again.len, .columns = &columns } };
        var out: std.Io.Writer.Allocating = .init(t.allocator);
        defer out.deinit();
        var buffer: [100]u8 = undefined;
        var rechecked: recheck.Writer = .init(&out.writer, &buffer);
        var in_text: text.Sink(List) = .init(schema, &out.writer, null);
        in_text.rechecked = &rechecked;
        const sink = in_text.sink();
        const lease: c.Lease = .{ .allocator = t.allocator, .bytes = none };
        try sink.begin.?(sink.ctx, lease);
        try sink.write(sink.ctx, .{ .tile = .{ .len = 2, .columns = first } });
        const before = out.written().len;
        try sink.begin.?(sink.ctx, lease);
        if (again.len > 1) {
            try t.expectError(error.SourceChanged, sink.write(sink.ctx, others));
        } else {
            try sink.write(sink.ctx, others);
            try t.expectError(error.SourceChanged, sink.commit(sink.ctx));
        }
        try t.expectEqual(before, out.written().len);
    }
}

test "engine text: where only a part could be written, nothing follows" {
    const t = std.testing;
    const edges: []const c.Edge = &.{.{ .reason = .capacity, .target = 1, .same_rows = true }};
    for ([_]usize{ 1, 3 }) |workers| for ([_]usize{ 0, 1, 150 }) |fits| {
        var room: [150]u8 = undefined;
        var out: std.Io.Writer = .fixed(room[0..fits]);
        var buffer: [100]u8 = undefined;
        var rechecked: recheck.Writer = .init(&out, &buffer);
        var sink: text.Sink(List) = .init(schema, &out, null);
        sink.rechecked = &rechecked;
        var bench: Bench = .{
            .disk = .{ .files = &.{numbers} },
            .sources = &drive_tests.unpinned,
            .sink = sink.sink(),
        };
        try t.expectError(error.WriteFailed, bench.run(&.{ attemptOf(handed_out, workers, edges), attemptOf(handed_out, 1, &.{}) }));
        try t.expectEqual(1, bench.disk.opened.load(.monotonic));
    };
}

test "engine text: rows wait in it, and one that can't be written goes on as it came" {
    const t = std.testing;
    List.unwritable = 6;
    defer List.unwritable = null;
    var out: std.Io.Writer.Allocating = .init(t.allocator);
    defer out.deinit();
    var sink: text.Sink(List) = .init(schema, &out.writer, null);
    const encoder = try sink.sink().encode.?(&sink, .{ .allocator = t.allocator, .bytes = none }, 2);
    defer encoder.deinit(encoder.ctx);
    const w = encoder.worker(encoder.ctx, 1);
    const first: c.Tile = .{ .segment = 3, .len = 2, .columns = &.{.{ .data = .{ .int = &.{ 3, 4 } } }} };
    const second: c.Tile = .{ .segment = 3, .first = 2, .len = 4, .columns = &.{.{ .data = .{ .int = &.{ 5, 0, 6, 7 } } }}, .keep = &.{0b1101} };
    try t.expectEqual(null, (try w.tile(w.ctx, first)).output);
    const written = try w.tile(w.ctx, second);
    try t.expectEqual(.more, std.meta.activeTag(written.flow));
    try t.expectEqual(3, written.output.?.frame.segment);
    try t.expectEqual(3, written.output.?.frame.rows);
    try t.expectEqual(3 * (90 + List.between.len), written.output.?.frame.bytes.len);
    const rest = try w.more(w.ctx);
    try t.expectEqual(.next, std.meta.activeTag(rest.flow));
    try t.expectEqualSlices(u64, &.{0b1100}, rest.output.?.tile.keep);
    try t.expectEqual(second.first, rest.output.?.tile.first);
    try t.expectEqual(null, (try w.endSegment(w.ctx, 3, null)).output);
    // Nothing is left of the last segment.
    try t.expectEqual(null, (try w.tile(w.ctx, .{ .segment = 5, .len = 1, .columns = &.{.{ .data = .{ .int = &.{8} } }} })).output);
    try t.expectEqual(1, (try w.endSegment(w.ctx, 5, null)).output.?.frame.rows);
}

test "engine text: a row that can't be written after several frames, among NULLs and rows filtered out" {
    const t = std.testing;
    defer List.unwritable = null;
    var numbers_of: [200]i64 = undefined;
    for (&numbers_of, 0..) |*n, i| n.* = @intCast(i);
    // Every fifth row is NULL, and every third is filtered out.
    var valid: [4]u64 = @splat(0);
    var keep: [4]u64 = @splat(0);
    for (0..numbers_of.len) |i| {
        if (i % 5 != 0) valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
        if (i % 3 != 0) keep[i / 64] |= @as(u64, 1) << @intCast(i % 64);
    }
    const input: c.Tile = .{
        .segment = 7,
        .first = 1000,
        .len = numbers_of.len,
        .columns = &.{.{ .valid = &valid, .data = .{ .int = &numbers_of } }},
        .keep = &keep,
    };
    for ([_]i64{ 1, 2, 62, 64, 67, 127, 128, 129, 130, 199 }) |unwritable| {
        List.unwritable = unwritable;
        var want: std.Io.Writer.Allocating = .init(t.allocator);
        defer want.deinit();
        var said: Diag = .{};
        var alone: text.Sink(List) = .init(schema, &want.writer, &said);
        const wrote = alone.sink().write(&alone, .{ .tile = input });

        var out: std.Io.Writer.Allocating = .init(t.allocator);
        defer out.deinit();
        var diag: Diag = .{};
        var sink: text.Sink(List) = .init(schema, &out.writer, &diag);
        // So little memory that a few rows are a frame.
        const encoder = try sink.sink().encode.?(&sink, .{ .allocator = t.allocator, .bytes = 32 * 250 }, 1);
        defer encoder.deinit(encoder.ctx);
        const w = encoder.worker(encoder.ctx, 0);
        var frames: usize = 0;
        var reply = try w.tile(w.ctx, input);
        const got = while (true) : (reply = try w.more(w.ctx)) {
            if (reply.output) |output| switch (output) {
                .frame => |frame| {
                    try t.expectEqual(input.segment, frame.segment);
                    try sink.sink().write(&sink, .{ .frame = frame });
                    frames += 1;
                },
                .tile => |rest| {
                    try t.expectEqual(input.segment, rest.segment);
                    try t.expectEqual(input.first, rest.first);
                    try t.expectEqual(input.len, rest.len);
                    for (0..rest.len) |lane| {
                        try t.expectEqual(lane >= unwritable and c.isSet(&keep, lane), c.isSet(rest.keep, lane));
                    }
                    break sink.sink().write(&sink, .{ .tile = rest });
                },
            };
            if (reply.flow == .more) continue;
            const last = try w.endSegment(w.ctx, input.segment, null);
            break sink.sink().write(&sink, .{ .frame = last.output.?.frame });
        };
        try t.expectEqual(unwritable > 10, frames > 1);
        try t.expectEqual(wrote, got);
        try t.expectEqualStrings(want.written(), out.written());
        try t.expectEqualDeep(said.detail, diag.detail);
        // The bad row is NULL or filtered out in some of these, and then nothing fails.
        const fails = c.isSet(&valid, @intCast(unwritable)) and c.isSet(&keep, @intCast(unwritable));
        try t.expectEqual(fails, if (wrote) false else |_| true);
    }
}
