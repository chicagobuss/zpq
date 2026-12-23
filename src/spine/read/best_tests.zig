const std = @import("std");
const t = std.testing;
const C = @import("../contract.zig");
const rows = @import("../work/rows.zig");
const read = @import("../read.zig");
const snapshot = @import("snapshot.zig");
const A = std.mem.Allocator;

const Seen = struct { known: usize = 0, moved: usize = 0, nulls: usize = 0 };

/// Read all of `src` best first. Whatever comes after a visit must be no better than the reader said there.
fn check(a: A, src: C.Source, by: C.BestFirst, cuts: []const C.Cut, seen: *Seen) !void {
    const p: C.ReadPlan = .{ .source = .of(0), .columns = &.{by.column}, .best_first = by, .cuts = cuts };
    const r = try read.open(null, .{ .allocator = t.allocator, .bytes = 256 << 20 }, src, p, 1, cuts);
    defer r.deinit();
    defer r.close();
    const rest = r.vtable.rest orelse return;
    var places: std.AutoArrayHashMapUnmanaged(u64, void) = .empty;
    var bests: std.ArrayList(?C.Column) = .empty; // as told after each visit
    var n: usize = 0;
    while (try r.segment(0, n, 0)) : (n += 1) {
        while (try r.nextTile(0, .{})) |offer| {
            const x = offer.tile;
            const been = try places.getOrPut(a, x.segment);
            try t.expect(!been.found_existing); // each of these comes in one tile
            seen.moved += @intFromBool(x.segment != n);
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

test "spine read: best first, no later segment holds more than the reader said" {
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
        const src = read.describe(null, a, name) catch continue;
        const facts = src.facts orelse continue;
        if (facts.rows.? > 100_000) continue;
        for (src.schema, 0..) |_, id| {
            if (for (src.unsupported) |u| {
                if (u.column.index() == id) break true;
            } else false) continue;
            // Then again without the counts of NULLs, which a writer may leave out.
            for ([_]bool{ true, false }) |counted| {
                if (!counted) for (snapshot.file(src, 0).?.meta.?.row_groups.items) |rg| {
                    if (rg.columns.items[id].meta_data) |*cm| if (cm.statistics) |*st| {
                        st.null_count = null;
                    };
                };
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
