//! One glob expander for local paths, S3, and Azure.
//!
//! Plain paths (no `*`) pass through as one element. Only a single `*` in the basename is expanded: local patterns list
//! the parent folder via `local_fs.listFiles`, and remote URLs go through `object.zig`'s pooled `store.expand`.
const std = @import("std");
const builtin = @import("builtin");
const local_fs = @import("../../local_fs.zig");
const remote_url = @import("../../core/remote_url.zig");
const store = @import("object.zig");

pub const Report = remote_url.Report;

/// Expand a local, S3, or Azure path or basename `*` glob into sorted addresses.
/// Plain paths (no `*`) pass through unchanged. Returned paths live in `arena`.
pub fn expand(
    transport: *store.Transport,
    arena: std.mem.Allocator,
    pattern: []const u8,
    to: Report,
) ![]const store.Address {
    if (store.isRemote(pattern)) return store.expand(transport, arena, pattern);
    const paths = try expandLocal(arena, transport.io, pattern, to);
    const out = try arena.alloc(store.Address, paths.len);
    for (paths, out) |path, *dst| dst.* = .{ .public = path, .open = path };
    return out;
}

/// Expand a local path or basename `*` glob into sorted paths in `arena`.
/// Plain paths (no `*`) return a single-element slice holding a copy in `arena`.
pub fn expandLocal(arena: std.mem.Allocator, io: std.Io, pattern: []const u8, to: Report) ![][]const u8 {
    if (std.mem.indexOfScalar(u8, pattern, '*') == null) {
        const single = try arena.alloc([]const u8, 1);
        single[0] = try arena.dupe(u8, pattern);
        return single;
    }

    if (builtin.os.tag == .windows) return expandWindowsGlob(arena, io, pattern, to);

    _ = try remote_url.globStar(pattern);
    const last_slash = std.mem.lastIndexOfScalar(u8, pattern, '/');
    const dir_path: []const u8 = if (last_slash) |i| pattern[0..i] else ".";
    const basename: []const u8 = if (last_slash) |i| pattern[i + 1 ..] else pattern;

    const names = local_fs.listFiles(arena, io, dir_path) catch |err| {
        if (err == error.OutOfMemory) return err;
        to.print("zpq query: cannot open dir {s}\n", .{remote_url.stripQuery(dir_path)});
        return error.OpenFailed;
    };
    var out: std.ArrayList([]const u8) = .empty;
    for (names) |name| {
        if (!matchSimpleGlob(basename, name)) continue;
        const full = if (last_slash != null)
            try std.fs.path.join(arena, &.{ dir_path, name })
        else
            name;
        try out.append(arena, full);
    }
    std.sort.pdq([]const u8, out.items, {}, struct {
        fn lt(_: void, a: []const u8, b: []const u8) bool {
            return std.mem.lessThan(u8, a, b);
        }
    }.lt);
    return out.items;
}

fn expandWindowsGlob(arena: std.mem.Allocator, io: std.Io, pattern: []const u8, to: Report) ![][]const u8 {
    const dir = try windowsGlobFolder(pattern);
    const names = local_fs.listFiles(arena, io, dir) catch |err| {
        if (err == error.OutOfMemory) return err;
        to.print("zpq query: cannot open dir {s}\n", .{remote_url.stripQuery(dir)});
        return error.OpenFailed;
    };
    return windowsGlobMatches(arena, pattern, names);
}

/// The folder whose files a Windows pattern is about. Like `windowsGlobMatches` it asks nothing of the system it runs
/// on, so that tests on every platform cover what a pattern means on Windows.
fn windowsGlobFolder(pattern: []const u8) error{BadArgs}![]const u8 {
    const base = std.fs.path.basenameWindows(pattern);
    if (std.mem.indexOfScalar(u8, base, '*')) |star| {
        if (std.mem.indexOfScalarPos(u8, base, star + 1, '*') != null) return error.BadArgs;
    }
    const dir = windowsDirname(pattern) orelse return ".";
    return if (std.mem.indexOfScalar(u8, dir, '*') != null) error.BadArgs else dir;
}

fn windowsDirname(path: []const u8) ?[]const u8 {
    const dir = std.fs.path.dirnameWindows(path) orelse return null;
    // Behind `\\?\` the standard library takes the separator off a drive's root. What is left names the volume, which is
    // no folder.
    const root = dir[dir.len - 1] == ':' and std.mem.indexOfScalar(u8, "/\\", path[dir.len]) != null;
    return if (root) path[0 .. dir.len + 1] else dir;
}

/// The paths of those of a folder's files that a Windows pattern names, in order.
fn windowsGlobMatches(arena: std.mem.Allocator, pattern: []const u8, names: []const []const u8) ![][]const u8 {
    const dir = windowsDirname(pattern) orelse "";
    const basename = std.fs.path.basenameWindows(pattern);
    // `C:x` is a file in the current folder of drive C, and `C:\x` one in its root.
    const separator = if (dir.len == 0 or std.mem.indexOfScalar(u8, ":/\\", dir[dir.len - 1]) != null) "" else "\\";
    var out: std.ArrayList([]const u8) = .empty;
    for (names) |name| {
        if (!matchSimpleGlob(basename, name)) continue;
        try out.append(arena, try std.mem.concat(arena, u8, &.{ dir, separator, name }));
    }
    std.sort.pdq([]const u8, out.items, {}, struct {
        fn lt(_: void, a: []const u8, b: []const u8) bool {
            return std.mem.lessThan(u8, a, b);
        }
    }.lt);
    return out.items;
}

/// Minimal `prefix*suffix` matcher — a single `*` wildcard, non-overlapping. Common case: `*.parquet`.
fn matchSimpleGlob(pat: []const u8, name: []const u8) bool {
    const star = std.mem.indexOfScalar(u8, pat, '*') orelse {
        return std.mem.eql(u8, pat, name);
    };
    const prefix = pat[0..star];
    const suffix = pat[star + 1 ..];
    if (name.len < prefix.len + suffix.len) return false;
    if (!std.mem.startsWith(u8, name, prefix)) return false;
    if (!std.mem.endsWith(u8, name, suffix)) return false;
    return true;
}

test "a Windows pattern means the same on every platform" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const names = [_][]const u8{ "b.parquet", "a.parquet", "B.PARQUET", "notes.txt", ".parquet", "parquet" };
    // The folder that is listed, and what is put before a name.
    for ([_][3][]const u8{
        .{ "", ".", "" },
        .{ "C:", "C:", "C:" },
        .{ "C:\\", "C:\\", "C:\\" },
        .{ "C:/", "C:/", "C:/" },
        .{ "\\", "\\", "\\" },
        .{ "data\\", "data", "data\\" },
        .{ "..\\data\\", "..\\data", "..\\data\\" },
        .{ "C:data\\", "C:data", "C:data\\" },
        .{ "C:\\my data\\2026\\", "C:\\my data\\2026", "C:\\my data\\2026\\" },
        // Both separators work, and the last one becomes a backslash.
        .{ "C:/data/", "C:/data", "C:/data\\" },
        .{ "C:\\data/2026\\", "C:\\data/2026", "C:\\data/2026\\" },
        .{ "\\\\server\\share\\", "\\\\server\\share\\", "\\\\server\\share\\" },
        .{ "\\\\server\\share\\data\\", "\\\\server\\share\\data", "\\\\server\\share\\data\\" },
        // Its `?` is no wildcard.
        .{ "\\\\?\\C:\\", "\\\\?\\C:\\", "\\\\?\\C:\\" },
        .{ "\\\\?\\C:\\data\\", "\\\\?\\C:\\data", "\\\\?\\C:\\data\\" },
        .{ "\\\\?\\UNC\\server\\share\\", "\\\\?\\UNC\\server\\share", "\\\\?\\UNC\\server\\share\\" },
    }) |case| {
        const before, const folder, const parent = case;
        errdefer std.debug.print("{s}\n", .{before});
        // Upper and lower case differ in a pattern, also on Windows, where the names of files don't tell them apart.
        for ([_]struct { []const u8, []const []const u8 }{
            .{ "*.parquet", &.{ ".parquet", "a.parquet", "b.parquet" } },
            .{ "*.PARQUET", &.{"B.PARQUET"} },
            .{ "b*", &.{"b.parquet"} },
            .{ "*", &.{ ".parquet", "B.PARQUET", "a.parquet", "b.parquet", "notes.txt", "parquet" } },
            .{ "c*.parquet", &.{} },
        }) |ending| {
            const pattern = try std.mem.concat(arena, u8, &.{ before, ending[0] });
            try std.testing.expectEqualStrings(folder, try windowsGlobFolder(pattern));
            const got = try windowsGlobMatches(arena, pattern, &names);
            try std.testing.expectEqual(ending[1].len, got.len);
            for (ending[1], got) |name, path|
                try std.testing.expectEqualStrings(try std.mem.concat(arena, u8, &.{ parent, name }), path);
        }
    }
    // Only one `*` is allowed, and only in the name of a file.
    for ([_][]const u8{
        "da*ta\\x.parquet",              "C:\\dir*\\*.parquet",      "C:/dir*/*.parquet",            "C:*\\x.parquet",
        "\\\\server\\sha*re\\*.parquet", "\\\\?\\C:\\d*\\x.parquet", "\\\\se*ver\\share\\x.parquet", "C:\\dir\\p**.parquet",
    }) |pattern| try std.testing.expectError(error.BadArgs, windowsGlobFolder(pattern));
}

test "review_windows: local glob handles backslashes" {
    if (comptime builtin.os.tag != .windows) return;
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const dir = try std.fmt.allocPrint(arena, "{s}", .{tmp.path});
    const file = try std.fmt.allocPrint(arena, "{s}\\one.parquet", .{dir});
    const fd = try local_fs.createFile(file);
    local_fs.close(fd);
    const pattern = try std.fmt.allocPrint(arena, "{s}\\*.parquet", .{dir});
    const files = try expandLocal(arena, std.testing.io, pattern, .{});
    try std.testing.expectEqual(@as(usize, 1), files.len);
    try std.testing.expect(std.mem.endsWith(u8, files[0], "one.parquet"));
    const cwd = try std.process.currentPathAlloc(std.testing.io, arena);
    const absolute_dir = try std.fs.path.join(arena, &.{ cwd, dir });
    const absolute = try std.fmt.allocPrint(arena, "{s}\\*.parquet", .{absolute_dir});
    try std.testing.expectEqual(@as(usize, 1), (try expandLocal(arena, std.testing.io, absolute, .{})).len);
    const verbatim = try std.fmt.allocPrint(arena, "\\\\?\\{s}\\*.parquet", .{absolute_dir});
    const verbatim_files = try expandLocal(arena, std.testing.io, verbatim, .{});
    try std.testing.expectEqual(@as(usize, 1), verbatim_files.len);
    try std.testing.expect(std.mem.startsWith(u8, verbatim_files[0], "\\\\?\\"));
    try std.testing.expectError(error.BadArgs, expandLocal(arena, std.testing.io, "C:\\dir*\\*.parquet", .{}));
    try std.testing.expectError(error.BadArgs, expandLocal(arena, std.testing.io, "\\\\server\\sha*re\\*.parquet", .{}));
    const local_name = try std.fmt.allocPrint(arena, "review-{s}.parquet", .{tmp.sub_path});
    const local_fd = try local_fs.createFile(local_name);
    local_fs.close(local_fd);
    defer local_fs.removeFile(local_name);
    const relative_pattern = try std.fmt.allocPrint(arena, "{s}review-{s}*.parquet", .{ cwd[0..2], tmp.sub_path });
    const relative = try expandLocal(arena, std.testing.io, relative_pattern, .{});
    try std.testing.expectEqual(@as(usize, 1), relative.len);
    try std.testing.expectEqualStrings(try std.fmt.allocPrint(arena, "{s}{s}", .{ cwd[0..2], local_name }), relative[0]);
}

fn globTestEnv(a: std.mem.Allocator, port: u16) !std.process.Environ {
    const lines = try a.allocSentinel(?[*:0]const u8, 4, null);
    lines[0] = try std.fmt.allocPrintSentinel(a, "S3_ENDPOINT_URL=http://127.0.0.1:{d}", .{port}, 0);
    lines[1] = "AWS_REGION=us-east-1";
    lines[2] = "AWS_ACCESS_KEY_ID=ak";
    lines[3] = "AWS_SECRET_ACCESS_KEY=sk" ;
    return .{ .block = .{ .slice = lines } };
}

fn globBelow(a: std.mem.Allocator, base: []const u8, addrs: []const store.Address) ![]const []const u8 {
    const out = try a.alloc([]const u8, addrs.len);
    for (addrs, out) |addr, *o| {
        try std.testing.expect(std.mem.startsWith(u8, addr.public, base));
        o.* = addr.public[base.len..];
    }
    return out;
}

test "glob: an S3 pattern names the files the same pattern names locally, and none from a subdirectory" {
    if (comptime @import("../../test_skip.zig").lacks(.posix)) return @import("../../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    var fake: @import("../../io/fake_s3.zig").FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const tree = [_][]const u8{
        "top.parquet",        "dir/p1.parquet",            "dir/p2.parquet",  "dir/q1.parquet",
        "dir/sub/p1.parquet", "dir/sub/deeper/p9.parquet", "dirx/p1.parquet",
    };
    for (tree ++ [_][]const u8{ "dir/", "dir/p3.parquet/", "dir//p4.parquet", "dir/sub/" }) |key| try fake.serveBytes(key, "x");
    try tmp.dir.createDirPath(std.testing.io, "dir/sub/deeper");
    try tmp.dir.createDirPath(std.testing.io, "dirx");
    for (tree) |name| local_fs.close(try local_fs.createFile(try std.fmt.allocPrint(a, "{s}/{s}", .{ tmp.path, name })));

    var transport: store.Transport = .{ .gpa = std.testing.allocator, .io = std.testing.io, .env = try globTestEnv(a, fake.port) };
    defer transport.deinit();
    const cases = [_]struct { []const u8, []const []const u8 }{
        .{ "dir/p*.parquet", &.{ "dir/p1.parquet", "dir/p2.parquet" } },
        .{ "dir/p*", &.{ "dir/p1.parquet", "dir/p2.parquet" } },
        .{ "dir/*.parquet", &.{ "dir/p1.parquet", "dir/p2.parquet", "dir/q1.parquet" } },
        .{ "dir/*", &.{ "dir/p1.parquet", "dir/p2.parquet", "dir/q1.parquet" } },
        .{ "dir/sub/p*.parquet", &.{"dir/sub/p1.parquet"} },
        .{ "dirx/p*", &.{"dirx/p1.parquet"} },
        .{ "*.parquet", &.{"top.parquet"} },
        .{ "dir/p?.parquet", &.{"dir/p?.parquet"} },
    };
    const local_base = try std.fmt.allocPrint(a, "{s}/", .{tmp.path});
    for (cases) |c| {
        const remote_names = try globBelow(a, "s3://bkt/", try expand(&transport, a, try std.fmt.allocPrint(a, "s3://bkt/{s}", .{c[0]}), .{}));
        const local_names = try globBelow(a, local_base, try expand(&transport, a, try std.fmt.allocPrint(a, "{s}{s}", .{ local_base, c[0] }), .{}));
        try std.testing.expectEqual(c[1].len, remote_names.len);
        for (c[1], remote_names) |w, got| try std.testing.expectEqualStrings(w, got);
        try std.testing.expectEqual(local_names.len, remote_names.len);
        for (local_names, remote_names) |l, r| try std.testing.expectEqualStrings(l, r);
    }
    const lists_before = fake.lists;
    for ([_][]const u8{ "dir/p**.parquet", "d*/p*.parquet", "dir/*/p*.parquet" }) |pattern| {
        try std.testing.expectError(error.BadArgs, expand(&transport, a, try std.fmt.allocPrint(a, "s3://bkt/{s}", .{pattern}), .{}));
        try std.testing.expectError(error.BadArgs, expand(&transport, a, try std.fmt.allocPrint(a, "{s}{s}", .{ local_base, pattern }), .{}));
    }
    try std.testing.expectEqual(lists_before, fake.lists);
}

test "glob: keys the listing escapes come back as they were written, and read" {
    if (comptime @import("../../test_skip.zig").lacks(.posix)) return @import("../../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const s3 = @import("../../io/s3.zig");
    const metadata = @import("../../core/parquet/metadata.zig");
    var fake: @import("../../io/fake_s3.zig").FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();

    const fixture_bytes = try @import("../../core/parquet/test_fixtures.zig").readFileSlice("ci/fixtures/parquet/group_order.parquet", a);
    const rows = (try metadata.open(a, fixture_bytes)).num_rows;
    const keys = [_][]const u8{
        "amp/p&1.parquet",       "amp/p<2>.parquet", "amp/p\"3'.parquet", "amp/p&amp;4.parquet", "amp/t\t1.parquet",
        "amp/p\xc3\xa9.parquet", "amp/q1.parquet",   "a&b/p1.parquet",    "a&b/p2.parquet",      "amp/sub&/p1.parquet",
    };
    for (keys) |key| {
        try fake.serveBytes(key, fixture_bytes);
        try tmp.dir.createDirPath(std.testing.io, key[0..std.mem.lastIndexOfScalar(u8, key, '/').?]);
        local_fs.close(try local_fs.createFile(try std.fmt.allocPrint(a, "{s}/{s}", .{ tmp.path, key })));
    }
    const env = try globTestEnv(a, fake.port);
    var transport: store.Transport = .{ .gpa = std.testing.allocator, .io = std.testing.io, .env = env };
    defer transport.deinit();
    const local_base = try std.fmt.allocPrint(a, "{s}/", .{tmp.path});
    for ([_]struct { []const u8, usize }{
        .{ "amp/p*.parquet", 5 }, .{ "amp/t*", 1 }, .{ "amp/*", 7 }, .{ "amp/q*", 1 }, .{ "a&b/p*.parquet", 2 },
    }) |c| {
        const remote_names = try globBelow(a, "s3://bkt/", try expand(&transport, a, try std.fmt.allocPrint(a, "s3://bkt/{s}", .{c[0]}), .{}));
        const local_names = try globBelow(a, local_base, try expand(&transport, a, try std.fmt.allocPrint(a, "{s}{s}", .{ local_base, c[0] }), .{}));
        try std.testing.expectEqual(c[1], remote_names.len);
        try std.testing.expectEqual(local_names.len, remote_names.len);
        for (local_names, remote_names) |l, r| try std.testing.expectEqualStrings(l, r);
    }
    const matched = try expand(&transport, a, "s3://bkt/amp/p*.parquet", .{});
    try std.testing.expectEqual(@as(usize, 5), matched.len);
    var total_rows: i64 = 0;
    for (matched) |addr| {
        const parsed = try s3.Url.parse(addr.open);
        const resp = try s3.get(a, try s3.Credentials.fromEnvForUrl(a, env, parsed), parsed, null);
        try std.testing.expectEqual(@as(u16, 200), resp.status);
        total_rows += (try metadata.open(a, resp.body)).num_rows;
    }
    try std.testing.expectEqual(5 * rows, total_rows);
}

test "glob: paginated Azure listing preserves inline SAS, unescapes XML names, and refuses non-SAS params" {
    if (comptime @import("../../test_skip.zig").lacks(.posix)) return @import("../../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    const s3 = @import("../../io/s3.zig");
    var fake: @import("../../io/fake_azure.zig").FakeAzure = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const sas = "sv=2023-11-03&sp=rl&sig=LIST_SAS_TOKEN";
    fake.account = "exampleaccount";
    fake.auth_mode = .sas;
    fake.expected_sas = sas;
    fake.list_page_size = 2;
    for ([_][2][]const u8{
        .{ "dir/a&b.parquet", "ab" },       .{ "dir/p1.parquet", "p1" },     .{ "dir/p2.parquet", "p2" },
        .{ "dir/sub/skip.parquet", "sub" }, .{ "other/x.parquet", "other" },
    }) |b| try fake.putBlob("ctr", b[0], b[1], null);

    const ep = try std.fmt.allocPrintSentinel(a, "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:{d}", .{fake.port}, 0);
    const lines = [_:null]?[*:0]const u8{ ep, "AZURE_STORAGE_ACCOUNT=exampleaccount" };
    const env: std.process.Environ = .{ .block = .{ .slice = &lines } };
    var transport: store.Transport = .{ .gpa = std.testing.allocator, .io = std.testing.io, .env = env };
    defer transport.deinit();

    const base = "https://exampleaccount.blob.core.windows.net/ctr/dir/";
    const matched = try expand(&transport, a, try std.fmt.allocPrint(a, "{s}*.parquet?{s}", .{ base, sas }), .{});
    try std.testing.expectEqual(@as(usize, 2), fake.lists);
    const want = [_][]const u8{ "a%26b.parquet", "p1.parquet", "p2.parquet" };
    try std.testing.expectEqual(want.len, matched.len);
    for (want, matched) |name, got| {
        try std.testing.expectEqualStrings(try std.fmt.allocPrint(a, "{s}{s}", .{ base, name }), got.public);
        try std.testing.expectEqualStrings(try std.fmt.allocPrint(a, "{s}{s}?{s}", .{ base, name, sas }), got.open);
    }

    const parsed = try (try s3.Url.parse(matched[0].open)).decode(a);
    const resp = try s3.get(a, try s3.Credentials.fromEnvForUrl(a, env, parsed), parsed, null);
    try std.testing.expectEqual(@as(u16, 200), resp.status);
    try std.testing.expectEqualStrings("ab", resp.body);

    try std.testing.expectError(error.BadArgs, expand(&transport, a, try std.fmt.allocPrint(a, "{s}p**.parquet?{s}", .{ base, sas }), .{}));
    try std.testing.expectError(error.BadS3Url, expand(&transport, a, try std.fmt.allocPrint(a, "{s}*.parquet?snapshot=2026-01-01T00:00:00.0000000Z", .{base}), .{}));
}

test "glob: S3 Express directory bucket lists by folder prefix, sorts keys, and handles top-level patterns" {
    if (comptime @import("../../test_skip.zig").lacks(.posix)) return @import("../../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    var fake: @import("../../io/fake_s3.zig").FakeS3 = undefined;
    try fake.start(std.testing.allocator);
    defer fake.deinit();
    fake.require_session = true;
    for ([_][]const u8{
        "dir/p2.parquet", "dir/q1.parquet", "dir/p1.parquet", "dir/sub/p9.parquet",
        "d2.parquet",     "d1.parquet",     "other.parquet",
    }) |key| try fake.serveBytes(key, "x");

    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var transport: store.Transport = .{ .gpa = std.testing.allocator, .io = std.testing.io, .env = try globTestEnv(a, fake.port) };
    defer transport.deinit();

    const dir_got = try globBelow(a, "s3://test--usw2-az1--x-s3/", try expand(&transport, a, "s3://test--usw2-az1--x-s3/dir/p*.parquet", .{}));
    try std.testing.expectEqual(@as(usize, 2), dir_got.len);
    try std.testing.expectEqualStrings("dir/p1.parquet", dir_got[0]);
    try std.testing.expectEqualStrings("dir/p2.parquet", dir_got[1]);

    const top_got = try globBelow(a, "s3://test--usw2-az1--x-s3/", try expand(&transport, a, "s3://test--usw2-az1--x-s3/d*", .{}));
    try std.testing.expectEqual(@as(usize, 2), top_got.len);
    try std.testing.expectEqualStrings("d1.parquet", top_got[0]);
    try std.testing.expectEqualStrings("d2.parquet", top_got[1]);
}
