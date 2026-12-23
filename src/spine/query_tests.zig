//! SQL to rows, through the real readers and steps. Here memory ends once the first rows are out.

const std = @import("std");
const c = @import("contract.zig");
const query = @import("query.zig");
const fs = @import("../local_fs.zig");
const FakeS3 = @import("../io/fake_s3.zig").FakeS3;
const t = std.testing;

/// Takes the rows for good, like standard output. After the first of them there is no memory until the attempt has
/// ended, and `meanwhile` something else may happen.
const Out = struct {
    rows: std.ArrayList(i64) = .empty,
    meanwhile: ?*const fn (*World) anyerror!void,
    world: *World,
    failed: bool = false,
    full: std.atomic.Value(bool) = .init(false),

    fn sink(out: *Out) c.Sink {
        return .{ .ctx = out, .mode = .resumable, .write = write, .commit = commit, .abort = abort };
    }
    fn write(ctx: *anyopaque, offer: c.Offer) !void {
        const out: *Out = @ptrCast(@alignCast(ctx));
        for (offer.tile.columns[0].data.int, 0..) |row, lane| {
            if (c.isSet(offer.tile.keep, lane)) try out.rows.append(t.allocator, row);
        }
        if (out.failed or out.full.load(.monotonic)) return;
        if (out.meanwhile) |happens| try happens(out.world);
        out.full.store(true, .monotonic);
    }
    fn commit(_: *anyopaque) !void {}
    fn abort(ctx: *anyopaque) void {
        const out: *Out = @ptrCast(@alignCast(ctx));
        out.failed = true;
        out.full.store(false, .monotonic);
    }

    fn allocator(out: *Out) std.mem.Allocator {
        return .{ .ptr = out, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
    fn refuses(ctx: *anyopaque) bool {
        const out: *Out = @ptrCast(@alignCast(ctx));
        return out.full.load(.monotonic);
    }
    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        return if (refuses(ctx)) null else t.allocator.rawAlloc(len, alignment, ret);
    }
    fn resize(ctx: *anyopaque, old: []u8, alignment: std.mem.Alignment, len: usize, ret: usize) bool {
        return !(refuses(ctx) and len > old.len) and t.allocator.rawResize(old, alignment, len, ret);
    }
    fn remap(ctx: *anyopaque, old: []u8, alignment: std.mem.Alignment, len: usize, ret: usize) ?[*]u8 {
        return if (refuses(ctx) and len > old.len) null else t.allocator.rawRemap(old, alignment, len, ret);
    }
    fn free(_: *anyopaque, old: []u8, alignment: std.mem.Alignment, ret: usize) void {
        t.allocator.rawFree(old, alignment, ret);
    }
};

/// Where the rows come from, and what can happen to them.
const World = struct {
    path: []const u8,
    next: []const u8 = "",
    server: *FakeS3 = undefined,

    fn replaced(w: *World) !void {
        try fs.rename(w.next, w.path);
    }
    fn deleted(w: *World) !void {
        try std.Io.Dir.cwd().deleteFile(t.io, w.path);
    }
    fn replacedRemotely(w: *World) !void {
        try w.server.serveBytes("obj", w.next);
    }
};

/// Run it, and expect all of `want`, or `failure` after a first part of `want`.
fn runs(world: *World, transport: ?*query.Transport, meanwhile: ?*const fn (*World) anyerror!void, want: []const i64, failure: ?anyerror) !void {
    var buffer: [512]u8 = undefined;
    const sql = try std.fmt.bufPrint(&buffer, "SELECT * FROM '{s}'", .{world.path});
    for ([_]usize{ 2, 8 }) |workers| {
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true, .memory = 64 << 20 }, transport, null);
        defer q.deinit();
        var out: Out = .{ .world = world, .meanwhile = meanwhile };
        defer out.rows.deinit(t.allocator);
        const ran = q.run(out.allocator(), out.sink());
        try t.expect(out.failed and out.rows.items.len > 0);
        if (failure) |err| {
            try t.expectError(err, ran);
            try t.expect(out.rows.items.len <= want.len); // all, if they were waiting by then
            return t.expectEqualSlices(i64, want[0..out.rows.items.len], out.rows.items);
        }
        try t.expectEqual(1, try ran);
        try t.expectEqualSlices(i64, want, out.rows.items);
    }
}

test "spine query: another attempt goes on after the rows that are out, but not into another file" {
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const want = try a.alloc(i64, 60_000);
    var old: std.Io.Writer.Allocating = .init(a);
    var new: std.Io.Writer.Allocating = .init(a);
    try old.writer.writeAll("k\n");
    try new.writer.writeAll("k\n");
    for (want, 100_000..) |*row, k| {
        row.* = @intCast(k);
        try old.writer.print("{d}\n", .{k});
        try new.writer.print("{d}\n", .{k + 1});
    }
    var world: World = .{
        .path = try std.fs.path.join(a, &.{ tmp.path, "x.csv" }),
        .next = try std.fs.path.join(a, &.{ tmp.path, "new" }),
    };
    for ([_]?*const fn (*World) anyerror!void{ null, World.replaced, World.deleted }) |meanwhile| {
        try tmp.dir.writeFile(t.io, .{ .sub_path = "x.csv", .data = old.written() });
        try tmp.dir.writeFile(t.io, .{ .sub_path = "new", .data = new.written() });
        try runs(&world, null, meanwhile, want, if (meanwhile == null) null else error.SourceChanged);
    }
}

test "spine query: nor into another version of an object" {
    const bytes = try fs.readFile(t.allocator, "ci/fixtures/parquet/bloom_keys.parquet");
    defer t.allocator.free(bytes);
    var server: FakeS3 = undefined;
    try server.start(t.allocator);
    defer server.deinit();
    var endpoint: [64]u8 = undefined;
    var env = [4:null]?[*:0]const u8{
        "AWS_ACCESS_KEY_ID=fake-access",
        "AWS_SECRET_ACCESS_KEY=sk",
        "AWS_REGION=us-east-1",
        try std.fmt.bufPrintSentinel(&endpoint, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{server.port}, 0),
    };
    var transport: query.Transport = .{ .gpa = t.allocator, .io = t.io, .env = .{ .block = .{ .slice = &env } } };
    defer transport.deinit();
    var want: [4000]i64 = undefined;
    for (&want, 0..) |*row, n| row.* = @intCast(16 * (n % 500) + 2 * (n / 500));
    var world: World = .{ .path = "s3://bkt/obj", .next = bytes[1..], .server = &server };
    for ([_]?*const fn (*World) anyerror!void{ null, World.replacedRemotely }) |meanwhile| {
        try server.serveBytes("obj", bytes);
        try runs(&world, &transport, meanwhile, &want, if (meanwhile == null) null else error.SourceChanged);
    }
}
