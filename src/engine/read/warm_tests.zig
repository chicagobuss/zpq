//! What a query costs somebody who runs many: no more than it would alone, whatever ran before it. Requests and bytes
//! are counted by the store that answers them.
const std = @import("std");
const t = std.testing;
const query = @import("../query.zig");
const chosen = @import("chosen.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const MetaCache = @import("../../io/meta_cache.zig").MetaCache;
const Settings = @import("../choose.zig").Settings;

const dir = "ci/fixtures/parquet/";

const Took = struct {
    text: []const u8 = "",
    requests: u32,
    bytes: u64,

    fn of(f: anytype) Took {
        const heads = if (@hasField(@TypeOf(f.server), "heads")) f.server.heads else 0;
        return .{ .requests = f.server.gets + heads, .bytes = f.server.get_bytes };
    }

    fn atMost(it: Took, most: Took) !void {
        errdefer std.debug.print("{d} requests, {d} bytes; alone {d}, {d}\n", .{
            it.requests, it.bytes, most.requests, most.bytes,
        });
        try t.expectEqualStrings(most.text, it.text);
        try t.expect(it.requests <= most.requests and it.bytes <= most.bytes);
    }
};

fn ask(f: anytype, a: std.mem.Allocator, sql: []const u8, settings: Settings) !Took {
    const before: Took = .of(f);
    var q: query.Query = undefined;
    try q.init(t.allocator, sql, settings, &f.transport, null);
    defer q.deinit();
    var out: std.Io.Writer.Allocating = .init(a);
    var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
    _ = try q.run(t.allocator, sink.sink());
    const after: Took = .of(f);
    return .{
        .text = out.written(),
        .requests = after.requests - before.requests,
        .bytes = after.bytes - before.bytes,
    };
}

/// The file with `gap` bytes between its page index and its footer, where some writers put their Bloom filters.
fn apart(a: std.mem.Allocator, path: []const u8, gap: usize) ![]const u8 {
    const bytes = try @import("../../local_fs.zig").readFile(a, path);
    const footer = 8 + (try metadata.footerOf(bytes)).len;
    const zeros = try a.alloc(u8, gap);
    @memset(zeros, 0);
    return std.mem.concat(a, u8, &.{ bytes[0 .. bytes.len - footer], zeros, bytes[bytes.len - footer ..] });
}

const File = struct { path: []const u8, gap: usize = 0, wheres: []const []const u8, select: []const u8 };
const filtered = dir ++ "bloom_keys.parquet";
const indexed = dir ++ "filtered_records_indexed.parquet";
const files = [_]File{
    .{ .path = filtered, .select = "id, s", .wheres = &.{ "id = 16", "id IN (16, 4001, 18)", "id >= 0" } },
    .{ .path = indexed, .select = "*", .wheres = &.{ "f BETWEEN 700 AND 720", "f >= 0" }, .gap = 100 << 10 },
};

fn compare(f: anytype, a: std.mem.Allocator, from: []const u8) !void {
    chosen.least_here = 1;
    defer chosen.least_here = 64 << 10;
    for (files) |file| {
        const bytes = try apart(a, file.path, file.gap);
        const on_azure = @hasField(@TypeOf(f.server), "heads");
        if (on_azure) try f.server.putBlob("ctr", "obj", bytes, null) else try f.server.serveBytes("obj", bytes);
        // The object comes whole, or its end with all before the footer, or little more than the footer.
        for ([_]usize{ bytes.len, bytes.len - 1, 8 }) |tail| {
            var sqls: std.ArrayList([]const u8) = .empty;
            try sqls.append(a, try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}'", .{from}));
            for (file.wheres) |where| {
                const sql = "SELECT {s} FROM '{s}' WHERE {s}";
                try sqls.append(a, try std.fmt.allocPrint(a, sql, .{ file.select, from, where }));
            }
            for ([_]Settings{ .{ .workers = 1 }, .{ .workers = 1, .scan_all = true } }) |settings| {
                for (sqls.items) |second| {
                    f.transport.known = null;
                    f.transport.tail = tail;
                    const cold = try ask(f, a, second, settings);
                    // The query before asked for as much at first, or had less memory.
                    for (sqls.items) |first| for ([_]usize{ tail, 8 }) |before| {
                        errdefer std.debug.print("{s}, {d} and {d} of {d} bytes at first, all {}\n{s}\n{s}\n", .{
                            file.path, before, tail, bytes.len, settings.scan_all, first, second,
                        });
                        var cache: MetaCache = .init(t.allocator, 16 << 20);
                        defer cache.deinit();
                        f.transport.known = &cache;
                        defer f.transport.known = null;
                        f.transport.tail = before;
                        _ = try ask(f, a, first, .{ .workers = 1 });
                        f.transport.tail = tail;
                        try (try ask(f, a, second, settings)).atMost(cold);
                        const third = try ask(f, a, second, settings);
                        try third.atMost(cold);
                        // Whether it has changed is all that anybody has to ask.
                        if (tail == bytes.len) try t.expect(third.requests == 1 and third.bytes == 0);
                    };
                }
            }
        }
    }
}

test "engine read: on S3 no query asks for more after others than it would alone" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var f: @import("remote_tests.zig").Fixture = undefined;
    try f.serve(files[0].path);
    defer f.deinit();
    try compare(&f, arena.allocator(), "s3://bkt/obj");
}

test "engine read: on Azure no query asks for more after others than it would alone" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var f: @import("azure_tests.zig").Fixture = undefined;
    try f.serve(files[0].path);
    defer f.deinit();
    try compare(&f, arena.allocator(), "az://ctr/obj");
}

test "engine read: any number of small objects leaves what is known of a large one" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var f: @import("remote_tests.zig").Fixture = undefined;
    try f.serve(filtered);
    defer f.deinit();
    const small = try @import("../../local_fs.zig").readFile(a, dir ++ "dict_index_ok.parquet");
    f.transport.tail = small.len;
    var cache: MetaCache = .init(t.allocator, 1 << 20);
    defer cache.deinit();
    f.transport.known = &cache;
    const large = "SELECT id, s FROM 's3://bkt/obj' WHERE id = 16";
    _ = try ask(&f, a, large, .{ .workers = 1 });
    const warm = try ask(&f, a, large, .{ .workers = 1 });
    try t.expectEqual(2, warm.requests); // whether it has changed, and its rows

    // There is room for a few of them.
    cache.budget = cache.size() + (3 << 10);
    var most: usize = 0;
    for (0..40) |n| {
        const key = try std.fmt.allocPrint(a, "d/{d}.parquet", .{n});
        try f.server.serveBytes(key, small);
        const sql = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM 's3://bkt/{s}'", .{key});
        for (0..2) |_| _ = try ask(&f, a, sql, .{ .workers = 1 });
        most = @max(most, cache.by_key.count());
        try t.expect(cache.size() <= cache.budget);
    }
    try t.expect(most > 2 and most < 40);
    try t.expectEqualDeep(warm, try ask(&f, a, large, .{ .workers = 1 }));
}
