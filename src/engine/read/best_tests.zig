const std = @import("std");
const t = std.testing;
const C = @import("../contract.zig");
const rows = @import("../work/rows.zig");
const read = @import("../read.zig");
const schema = @import("../../core/schema.zig");
const tools = @import("footer_tools.zig");
const none = @import("tiles_tests.zig").none;
const query = @import("../query.zig");
const A = std.mem.Allocator;

const Seen = struct { known: usize = 0, moved: usize = 0, nulls: usize = 0 };

/// Read all of `src` best first. Whatever comes after a visit must be no better than the reader said there.
fn check(a: A, src: C.Source, by: C.BestFirst, cuts: []const C.Cut, seen: *Seen) !void {
    const p: C.ReadPlan = .{ .source = .of(0), .columns = &.{.{ .column = .{ .id = by.column } }}, .best_first = by, .cuts = cuts };
    const r = try read.open(null, .{ .allocator = t.allocator, .bytes = 256 << 20 }, src, p, 1, cuts, none, .{});
    defer r.deinit();
    defer r.close();
    const rest = r.vtable.rest orelse return;
    var places: std.AutoArrayHashMapUnmanaged(u64, void) = .empty;
    var bests: std.ArrayList(?C.Column) = .empty; // as told after each visit
    var n: usize = 0;
    while (try r.segment(0, n)) : (n += 1) {
        while (try r.nextTile(0, .{})) |next| {
            const offer = next.offer;
            const x = offer.tile;
            const been = try places.getOrPut(a, x.segment);
            try t.expectEqual(x.first > 0, been.found_existing);
            seen.moved += @intFromBool(x.segment != n and x.first == 0);
            for (0..x.len) |i| for (bests.items) |best| if (best) |one| {
                const value = rows.value(x.columns[0], i);
                try t.expect(rows.order(rows.value(one, 0), value, by.direction == .desc, by.nulls == .first) != .gt);
            };
        }
        const best = rest(r.ctx, n).best;
        try bests.append(a, best);
        if (best) |one| {
            seen.known += 1;
            seen.nulls += @intFromBool(!C.isSet(one.valid, 0));
        }
    }
    try t.expect(cuts.len > 0 or places.count() > 0);
    try t.expectEqual(null, rest(r.ctx, n).best);
}

test "engine read: best first, no later segment holds more than the reader said" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var dir = try std.Io.Dir.cwd().openDir(t.io, "ci/fixtures/parquet", .{ .iterate = true });
    defer dir.close(t.io);
    var files = dir.iterate();
    var seen: Seen = .{};
    while (try files.next(t.io)) |file| {
        if (!std.mem.endsWith(u8, file.name, ".parquet")) continue;
        // Damaged on purpose, and its footer isn't true of the timestamps either.
        if (std.mem.eql(u8, file.name, "uint8_out_of_range.parquet")) continue;
        const name = try std.fmt.allocPrint(a, "ci/fixtures/parquet/{s}", .{file.name});
        const src = tools.learned(null, a, read.describe(null, a, t.allocator, null, name) catch continue) catch continue;
        const facts = src.facts orelse continue;
        if (facts.rows.? > 100_000) continue;
        for (src.schema, 0..) |_, id| {
            if (for (src.unsupported) |u| {
                if (u.column.index() == id) break true;
            } else false) continue;
            // Then again without the counts of NULLs, which a writer may leave out.
            for ([_]bool{ true, false }) |counted| {
                if (!counted) try tools.restate(null, a, src, id, struct {
                    pub fn change(_: usize, st: *schema.Statistics) void {
                        st.null_count = null;
                    }
                });
                inline for (.{ .asc, .desc }) |direction| inline for (.{ .first, .last }) |nulls| {
                    const by: C.BestFirst = .{ .column = .of(id), .direction = direction, .nulls = nulls };
                    check(a, src, by, &.{}, &seen) catch |err| switch (err) {
                        error.TestUnexpectedResult, error.TestExpectedEqual, error.OutOfMemory => {
                            std.debug.print("{s} column {d} {t} nulls {t}\n", .{ name, id, direction, nulls });
                            return err;
                        },
                        else => {}, // a file that is damaged on purpose
                    };
                };
            }
        }
    }
    try t.expect(seen.known > 200 and seen.moved > 100 and seen.nulls > 0);
}

/// Let the footer say of an int64 column that row group `g` holds `claims[g]`, whatever it does hold.
pub fn claim(ctx: ?*anyopaque, a: std.mem.Allocator, src: C.Source, id: usize, claims: []const [2]i64) !void {
    const Claims = struct {
        all: []const [2]i64,

        pub fn change(c: @This(), n: usize, st: *schema.Statistics) void {
            st.min_value = std.mem.asBytes(&c.all[n][0]);
            st.max_value = std.mem.asBytes(&c.all[n][1]);
            st.min = null;
            st.max = null;
        }
    };
    try tools.restate(ctx, a, src, id, Claims{ .all = claims });
}

const First = struct {
    rows: [8]i64 = undefined,
    n: usize = 0,

    fn write(ctx: *anyopaque, offer: C.Offer) !void {
        const f: *First = @ptrCast(@alignCast(ctx));
        for (0..offer.tile.len) |i| if (C.isSet(offer.tile.keep, i)) {
            f.rows[f.n] = rows.value(offer.tile.columns[0], i).?.int;
            f.n += 1;
        };
    }
    fn commit(_: *anyopaque) !void {}
    fn abort(_: *anyopaque) void {}
};

test "engine read: a footer that promises the best rows falsely costs time and no row" {
    // Group g holds 2g, 2g + 16, ... The one that claims to be first holds nothing below 14.
    const honest = [2]i64{ 0, 7998 };
    const claims = [_][2]i64{ honest, honest, honest, honest, honest, honest, honest, .{ -9, -9 } };
    for ([_]usize{ 1, 3, 8 }) |workers| for ([_][]const u8{ "", " OFFSET 2" }) |offset| {
        var buffer: [200]u8 = undefined;
        const file = "ci/fixtures/parquet/bloom_keys.parquet";
        const sql = try std.fmt.bufPrint(&buffer, "SELECT id FROM '{s}' ORDER BY id LIMIT 3{s}", .{ file, offset });
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true, .memory = 64 << 20 }, null, null);
        defer q.deinit();
        try claim(null, q.arena.allocator(), q.bound.sources[0], 0, &claims);
        for (q.plan.attempts) |attempt| for (attempt.steps) |step| if (step.op == .read) {
            const r = try read.open(null, .{ .allocator = t.allocator, .bytes = 64 << 20 }, q.bound.sources[0], step.op.read, workers, &.{}, none, .{});
            defer r.deinit();
            defer r.close();
            try t.expectEqual(@as(?C.Reader.Promising, .{ .segments = 1 }), r.promising);
        };
        for (0..20) |_| {
            var first: First = .{};
            _ = try q.run(t.allocator, .{ .ctx = &first, .mode = .staged, .write = First.write, .commit = First.commit, .abort = First.abort });
            const from: i64 = if (offset.len > 0) 4 else 0;
            try t.expectEqualSlices(i64, &.{ from, from + 2, from + 4 }, first.rows[0..first.n]);
        }
    };
}
