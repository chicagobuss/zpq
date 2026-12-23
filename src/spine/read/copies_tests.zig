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

test "spine read: a file that is changed in place while its last row group is lent isn't read to its end" {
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
            try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = other });
            try t.expectError(error.SourceChanged, r.nextTile(0, .{ .stop = stop }));
        } else try t.expectEqual(null, try r.nextTile(0, .{ .stop = stop }));
        // The driver gives everything back after an error too.
        try t.expectEqual(null, try r.nextTile(0, .{ .stop = true }));
    }
}
