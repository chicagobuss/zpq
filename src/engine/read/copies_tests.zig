//! Row groups that leave a file as they are stored: which ones do, and that nobody changes the file under them.
const std = @import("std");
const t = std.testing;
const C = @import("../contract.zig");
const read = @import("../read.zig");
const drive = @import("../drive.zig");
const query = @import("../query.zig");
const Settings = @import("../choose.zig").Settings;
const parquet = @import("../output/parquet.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const bloom = @import("../../core/parquet/bloom.zig");
const Diag = @import("../../core/diag.zig").Diag;
const none = @import("tiles_tests.zig").none;

const File = struct {
    bytes: std.ArrayList(u8) = .empty,

    fn write(ctx: *anyopaque, bytes: []const u8) !void {
        const f: *File = @ptrCast(@alignCast(ctx));
        try f.bytes.appendSlice(t.allocator, bytes);
    }
    fn reset(ctx: *anyopaque) !void {
        const f: *File = @ptrCast(@alignCast(ctx));
        f.bytes.clearRetainingCapacity();
    }
};

/// Copy the remote file `url` with 40 MiB, once as usual and once with the attempt whose sizes are fixed, after the
/// others have run out of memory. A row group is far larger than the window there. The files are the same, down to the
/// Bloom filters, and those are the ones of `original`. Returns how many it has.
pub fn sameWithFixedSizes(transport: *read.Transport, comptime url: []const u8, original: []const u8) !usize {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var q: query.Query = undefined;
    const settings: Settings = .{ .copies = true, .memory = 40 << 20, .workers = 2 };
    try q.init(t.allocator, "SELECT * FROM '" ++ url ++ "'", settings, transport, null);
    defer q.deinit();
    const from = try metadata.open(a, original);
    var filters: usize = 0;
    // The writer puts small row groups together, and their filters too. Without that each is as it was.
    for ([_]bool{ true, false }) |together| {
        errdefer std.debug.print("together: {}\n", .{together});
        var layout = q.parquetLayout();
        layout.coalesce = together;
        var files: [2]File = @splat(.{});
        defer for (&files) |*file| file.bytes.deinit(t.allocator);
        for (&files, [_]bool{ false, true }) |*file, fixed| {
            const attempts = try a.dupe(C.Attempt, q.plan.attempts);
            if (fixed) for (attempts) |*one| if (!one.budget.fixed) {
                one.budget.peak = 4 << 10;
            } else {
                const steps = try a.dupe(C.Step, one.steps);
                for (steps) |*step| if (step.op == .read) {
                    step.op.read.window.bytes = 100;
                };
                one.steps = steps;
            };
            const plan: C.Plan = .{ .bound = q.plan.bound, .attempts = attempts };
            var state: C.Run = .{ .plan = &plan };
            const target: parquet.Target = .{ .ctx = file, .write = File.write, .reset = File.reset };
            var sink = parquet.ParquetSink.initTarget(q.schema(), layout, target);
            defer sink.deinit();
            const start = @import("../work.zig").start;
            const host: drive.Host = .{ .allocator = t.allocator, .open = read.open, .transport = transport, .start = start };
            try drive.run(host, &state, sink.sink());
            try t.expectEqual(fixed, attempts[state.attempt].budget.fixed);
            try t.expectEqual(from.row_groups.items.len, sink.raw_rgs_copied);
        }
        try t.expectEqualSlices(u8, files[0].bytes.items, files[1].bytes.items);
        if (together) continue;

        const file = files[0].bytes.items;
        const to = try metadata.open(a, file);
        try t.expectEqual(from.row_groups.items.len, to.row_groups.items.len);
        for (from.row_groups.items, to.row_groups.items) |x, y| for (x.columns.items, y.columns.items) |own, copy| {
            const at = own.meta_data.?.bloom_filter_offset orelse {
                try t.expectEqual(null, copy.meta_data.?.bloom_filter_offset);
                continue;
            };
            const header = bloom.parseHeader(original[@intCast(at)..]).?;
            const n = header.len + @as(usize, header.num_bytes);
            if (own.meta_data.?.bloom_filter_length) |len| try t.expectEqual(n, @as(usize, @intCast(len)));
            try t.expectEqual(n, @as(usize, @intCast(copy.meta_data.?.bloom_filter_length.?)));
            const there: usize = @intCast(copy.meta_data.?.bloom_filter_offset.?);
            try t.expectEqualSlices(u8, original[@intCast(at)..][0..n], file[there..][0..n]);
            filters += 1;
        };
    }
    return filters;
}

/// Copy the remote file `url`, whose largest row group takes `largest` bytes, with less and less memory. From one limit
/// on it is copied, as it is in `original`, and below that it is refused: never written anew, whatever the workers do.
pub fn copiedOrRefused(transport: *read.Transport, comptime url: []const u8, original: []const u8, largest: usize) !void {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const from = try metadata.open(arena.allocator(), original);
    const Copy = struct {
        /// Null if it was refused. Otherwise how many row groups were copied.
        fn with(on: *read.Transport, memory: usize, workers: usize, file: *File, diag: *Diag) !?usize {
            var q: query.Query = undefined;
            const settings: Settings = .{ .copies = true, .memory = memory, .workers = workers, .all_workers = true };
            try q.init(t.allocator, "SELECT * FROM '" ++ url ++ "'", settings, on, diag);
            defer q.deinit();
            const target: parquet.Target = .{ .ctx = file, .write = File.write, .reset = File.reset };
            var sink = parquet.ParquetSink.initTarget(q.schema(), q.parquetLayout(), target);
            defer sink.deinit();
            _ = q.run(t.allocator, sink.sink()) catch |err| {
                try t.expectEqual(error.ExceededMemoryBudget, err);
                return null;
            };
            return sink.raw_rgs_copied;
        }
    };
    // The limit from which one worker copies it, to within 4 KiB. The group alone is too much for the first.
    var none_of_it: usize = largest;
    var all_of_it: usize = 4 * largest + (4 << 20);
    while (all_of_it - none_of_it > 4 << 10) {
        const between = none_of_it + (all_of_it - none_of_it) / 2;
        var file: File = .{};
        defer file.bytes.deinit(t.allocator);
        var diag: Diag = .{};
        (if (try Copy.with(transport, between, 1, &file, &diag) == null) none_of_it else all_of_it) = between;
    }
    const near = 64 << 10;
    for ([_]usize{ 1, 8 }) |workers| for ([_]usize{ largest, none_of_it - near, all_of_it + near }, 0..) |limit, case| for (0..5) |_| {
        errdefer std.debug.print("{d} workers with {d} bytes, {d} for the group\n", .{ workers, limit, largest });
        var file: File = .{};
        defer file.bytes.deinit(t.allocator);
        var diag: Diag = .{};
        const copied = try Copy.with(transport, limit, workers, &file, &diag);
        if (case < 2) {
            try t.expectEqual(null, copied);
            // What didn't fit is the row group with its indexes, so its size is in the message.
            const asked = diag.detail.memory.requested;
            if (case == 0) try t.expect(asked >= largest and asked - largest < near);
            if (case == 0) try t.expect(diag.detail.memory.whole);
            continue;
        }
        try t.expectEqual(from.row_groups.items.len, copied.?);
        const to = try metadata.open(arena.allocator(), file.bytes.items);
        for (from.row_groups.items, to.row_groups.items) |x, y| for (x.columns.items, y.columns.items) |own, copy| {
            const a, const b = .{ own.meta_data.?, copy.meta_data.? };
            try t.expectEqual(a.codec, b.codec);
            const n: usize = @intCast(a.total_compressed_size);
            try t.expectEqual(a.total_compressed_size, b.total_compressed_size);
            const first: usize = @intCast(a.dictionary_page_offset orelse a.data_page_offset);
            const there: usize = @intCast(b.dictionary_page_offset orelse b.data_page_offset);
            try t.expectEqualSlices(u8, original[first..][0..n], file.bytes.items[there..][0..n]);
        };
    };
}

/// Overwrite an existing file in place without truncating, so Windows permits mutating a mapped file too.
fn overwriteInPlace(dir: std.Io.Dir, sub_path: []const u8, data: []const u8) !void {
    var f = try dir.openFile(t.io, sub_path, .{ .mode = .write_only });
    defer f.close(t.io);
    try f.writePositionalAll(t.io, data, 0);
}

test "engine read: a file that is changed in place while its last row group is lent isn't read to its end" {
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const bytes = try @import("../../local_fs.zig").readFile(a, "ci/fixtures/parquet/bloom_keys.parquet");
    const other = try a.dupe(u8, bytes);
    const last = 7;
    const chunk = (try metadata.open(a, bytes)).row_groups.items[last].columns.items[0].meta_data.?;
    other[@intCast(chunk.data_page_offset + chunk.total_compressed_size - 1)] ^= 1;
    const path = try std.fs.path.join(a, &.{ tmp.path, "x.parquet" });
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 64 << 20 };
    for (0..8) |case| {
        const mode: @FieldType(C.ReadPlan, "mode") = if (case & 1 == 0) .raw else .decoded;
        const stop, const changes = .{ case & 2 != 0, case & 4 != 0 };
        errdefer std.debug.print("{t}, stop {}, changes {}\n", .{ mode, stop, changes });
        try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = bytes });
        const src = try read.describe(null, a, t.allocator, null, path);
        const columns = try a.alloc(C.ReadSlot, src.schema.len);
        for (columns, 0..) |*slot, i| slot.* = .of(i);
        const plan: C.ReadPlan = .{ .source = .of(0), .columns = columns, .mode = mode };
        const r = try read.open(null, lease, src, plan, 1, &.{}, none, .{});
        defer r.deinit();
        defer r.close();
        try t.expect(try r.segment(0, last));
        // All rows of it at once, so nothing but the end is still to come.
        const offer = (try r.nextTile(0, .{})).?.offer;
        try t.expectEqual(500, if (offer == .frame) offer.frame.rows else offer.tile.len);
        if (changes) {
            try std.Io.sleep(t.io, .fromMilliseconds(20), .awake); // or the time of the change may look the same
            try overwriteInPlace(tmp.dir, "x.parquet", other);
            try t.expectError(error.SourceChanged, r.nextTile(0, .{ .stop = stop }));
        } else try t.expectEqual(null, try r.nextTile(0, .{ .stop = stop }));
        // The driver gives everything back after an error too.
        try t.expectEqual(null, try r.nextTile(0, .{ .stop = true }));
    }
}

test "engine read: a file whose rows are only counted is asked about once for each row group, and a change is noticed" {
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const counts = @import("counts.zig");
    const bytes = try @import("../../local_fs.zig").readFile(a, "ci/fixtures/parquet/bloom_keys.parquet");
    const path = try std.fs.path.join(a, &.{ tmp.path, "x.parquet" });
    // 500 rows in tiles of 16.
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 64 << 20, .rows = 16 };
    for (0..4) |case| {
        const reads, const changes = .{ case & 1 != 0, case & 2 != 0 };
        errdefer std.debug.print("reads {}, changes {}\n", .{ reads, changes });
        try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = bytes });
        const src = try read.describe(null, a, t.allocator, null, path);
        const plan: C.ReadPlan = .{ .source = .of(0), .columns = if (reads) &.{.of(0)} else &.{}, .mode = .decoded };
        const r = try read.open(null, lease, src, plan, 1, &.{}, none, .{});
        defer r.deinit();
        defer r.close();
        _ = counts.take(.asked_if_intact);
        try t.expect(try r.segment(0, 0));
        var rows: usize = 0;
        var tiles: usize = 0;
        const end = while (true) {
            const next = r.nextTile(0, .{}) catch |err| break err;
            rows += (next orelse break {}).offer.tile.len;
            tiles += 1;
            if (changes and tiles == 3) {
                try std.Io.sleep(t.io, .fromMilliseconds(20), .awake); // or the time of the change may look the same
                try overwriteInPlace(tmp.dir, "x.parquet", bytes);
            }
        };
        if (changes) {
            try t.expectError(error.SourceChanged, end);
        } else {
            try end;
            try t.expectEqual(500, rows);
            const want: usize = if (!reads) 1 else if (comptime @import("builtin").os.tag == .windows) 2 else tiles + 1;
            try t.expectEqual(want, counts.take(.asked_if_intact));
        }
        try t.expect(tiles > 2);
    }
}

test "engine read: what is counted is asked for, comes once, and says so if the file changes" {
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const counts = @import("counts.zig");
    const bytes = try @import("../../local_fs.zig").readFile(a, "ci/fixtures/parquet/group_order.parquet");
    const all: usize = @intCast((try metadata.open(a, bytes)).row_groups.items[0].num_rows);
    const path = try std.fs.path.join(a, &.{ tmp.path, "x.parquet" });
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 64 << 20 };
    for (0..8) |case| {
        const asks, const changes, const stop = .{ case & 1 != 0, case & 2 != 0, case & 4 != 0 };
        errdefer std.debug.print("asks {}, changes {}, stop {}\n", .{ asks, changes, stop });
        try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = bytes });
        const src = try read.describe(null, a, t.allocator, null, path);
        const columns = try a.alloc(C.ReadSlot, src.schema.len);
        for (columns, 0..) |*slot, i| slot.* = .of(i);
        // One column that has a dictionary, as text.
        const at = for (src.schema, 0..) |field, i| {
            if (field.lane() == .bytes) break i;
        } else unreachable;
        var seen: [1]C.Seen = @splat(.{});
        const plan: C.ReadPlan = .{ .source = .of(0), .columns = columns[at..][0..1], .counts = if (asks) .times else .none };
        const r = try read.open(null, lease, src, plan, 1, &.{}, none, .{ .seen = &seen });
        defer r.deinit();
        defer r.close();
        _ = counts.take(.asked_if_intact);
        try t.expect(try r.segment(0, 0));
        const next = (try r.nextTile(0, .{})).?;
        if (!asks) {
            try t.expect(next == .offer);
            continue;
        }
        try next.counted.check();
        try t.expectEqual(all, next.counted.rows);
        try t.expectEqual(2, counts.take(.asked_if_intact));
        try t.expectEqual(all, seen[0].scanned);
        if (changes) {
            try std.Io.sleep(t.io, .fromMilliseconds(20), .awake); // or the time of the change may look the same
            try overwriteInPlace(tmp.dir, "x.parquet", bytes);
            try t.expectError(error.SourceChanged, r.nextTile(0, .{ .stop = stop }));
        } else try t.expectEqual(null, try r.nextTile(0, .{ .stop = stop }));
        try t.expectEqual(all, seen[0].scanned);
    }
}
