//! Private temporary directories. The CLI keeps a Parquet file in one before it goes into a pipe (`query.zig:Aside`).
const std = @import("std");
const zpq = @import("zpq");

fn scratchParentWith(dir_hint: ?[]const u8, env_tmp: []const u8) ?[]const u8 {
    if (dir_hint) |hint| return hint;
    for ([_][]const u8{ env_tmp, "/tmp" }) |dir| {
        if (dir.len > 0 and writable(dir)) return dir;
    }
    return null;
}

fn writable(dir: []const u8) bool {
    var buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    if (dir.len >= buf.len) return false;
    @memcpy(buf[0..dir.len], dir);
    buf[dir.len] = 0;
    return std.c.access(@ptrCast(&buf), std.c.W_OK | std.c.X_OK) == 0;
}

const scratch_dir_permissions: std.Io.Dir.Permissions = if (@import("builtin").os.tag != .windows and std.posix.mode_t != u0)
    .fromMode(0o700)
else
    .default_dir;

/// Make the directory `dir`, for this user alone on POSIX, and any parent it lacks. `error.PathAlreadyExists` if
/// `dir` itself is there already.
pub fn createScratch(io: std.Io, dir: []const u8) !void {
    const cwd = std.Io.Dir.cwd();
    cwd.createDir(io, dir, scratch_dir_permissions) catch |err| {
        if (err != error.FileNotFound) return err;
        try cwd.createDirPath(io, std.fs.path.dirname(dir) orelse return err);
        try cwd.createDir(io, dir, scratch_dir_permissions);
    };
}

/// Resolve Windows' configured temporary directory without borrowing a process environment value.
fn scratchParentWindows(arena: std.mem.Allocator, dir_hint: ?[]const u8) ![]const u8 {
    if (dir_hint) |hint| return hint;
    const api = struct {
        extern "kernel32" fn GetTempPathW(u32, [*]u16) callconv(.winapi) u32;
    };
    const wide = try arena.alloc(u16, 32768);
    defer arena.free(wide);
    const len = api.GetTempPathW(@intCast(wide.len), wide.ptr);
    if (len == 0 or len >= wide.len) return error.TempPathUnavailable;
    return std.unicode.wtf16LeToWtf8Alloc(arena, wide[0..len]);
}

/// Join a Windows scratch path while retaining drive and separator roots.
fn windowsScratchJoin(arena: std.mem.Allocator, parent: []const u8, name: []const u8) ![]const u8 {
    if (parent.len == 2 and parent[1] == ':') return std.fmt.allocPrint(arena, "{s}{s}", .{ parent, name });
    const trimmed = std.mem.trimEnd(u8, parent, "/\\");
    const base = if (trimmed.len == 0 or (trimmed.len == 2 and trimmed[1] == ':')) parent else trimmed;
    return std.fs.path.join(arena, &.{ base, name });
}

/// Distinguishes the scratch directories one process names, so concurrent queries never share (or delete) one.
var next_scratch_seq: std.atomic.Value(u32) = .init(0);
/// When this process named its first scratch directory. A process killed mid-query leaves its directories behind, and a
/// later process can get its PID: the start time keeps the newcomer's names off the dead one's.
var scratch_nonce: std.atomic.Value(u64) = .init(0);

fn processNonce() u64 {
    const seen = scratch_nonce.load(.monotonic);
    if (seen != 0) return seen;
    const fresh: u64 = @as(u64, @bitCast(zpq.clock.bootNs())) | 1;
    return scratch_nonce.cmpxchgStrong(0, fresh, .monotonic, .monotonic) orelse fresh;
}

/// Build a unique scratch directory path under `dir_hint`, `TMPDIR`, or `/tmp` (on Windows, `GetTempPathW`).
pub fn scratchDirPath(arena: std.mem.Allocator, dir_hint: ?[]const u8) ![]const u8 {
    const env_tmp = if (std.c.getenv("TMPDIR")) |v| std.mem.span(v) else "";
    return scratchDirPathWith(arena, dir_hint, env_tmp);
}

fn scratchDirPathWith(arena: std.mem.Allocator, dir_hint: ?[]const u8, env_tmp: []const u8) ![]const u8 {
    const is_win = @import("builtin").os.tag == .windows;
    const parent = if (is_win)
        try scratchParentWindows(arena, dir_hint)
    else
        scratchParentWith(dir_hint, env_tmp) orelse "/tmp";
    const pid: u32 = if (is_win) std.os.windows.GetCurrentProcessId() else @bitCast(std.posix.system.getpid());
    const seq = next_scratch_seq.fetchAdd(1, .monotonic);
    const name = try std.fmt.allocPrint(arena, ".zpq-pipe-{d}-{x}-{d}", .{ pid, processNonce(), seq });
    return if (is_win)
        try windowsScratchJoin(arena, parent, name)
    else
        try std.fmt.allocPrint(arena, "{s}/{s}", .{ std.mem.trimEnd(u8, parent, "/"), name });
}

extern "c" fn chmod(path: [*:0]const u8, mode: c_uint) c_int;

test "scratch uses writable TMPDIR, falls back to /tmp, and fails where it can't write" {
    if (comptime @import("builtin").os.tag == .windows) return;
    var tmp = zpq.test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const ro = try std.fmt.allocPrintSentinel(a, "{s}/ro", .{tmp.path}, 0);
    const work = try std.fmt.allocPrintSentinel(a, "{s}/work", .{tmp.path}, 0);
    const long_name: [120]u8 = @splat('d');
    const long_dir = try std.fmt.allocPrint(a, "{s}/{s}", .{ tmp.path, &long_name });
    const missing = try std.fmt.allocPrint(a, "{s}/missing", .{tmp.path});
    const file = try std.fmt.allocPrint(a, "{s}/file", .{tmp.path});
    const too_long = try a.alloc(u8, std.Io.Dir.max_path_bytes + 8);
    @memset(too_long, 'a');
    too_long[0] = '/';
    try std.Io.Dir.cwd().createDirPath(std.testing.io, ro);
    try std.Io.Dir.cwd().createDirPath(std.testing.io, work);
    try std.Io.Dir.cwd().createDirPath(std.testing.io, long_dir);
    try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = file, .data = "x" });
    try std.testing.expectEqual(@as(c_int, 0), chmod(ro, 0o555));
    defer _ = chmod(ro, 0o755);

    // Pass TMPDIR values directly rather than mutating the process environment with libc setenv/unsetenv:
    // unsetenv shifts the startup envp array in place and writes NULL into the fixed-length slice that
    // std.testing.environ captured at process start, crashing later test_scratch.tmpDir() calls at 0x0.
    const dir = try scratchDirPathWith(a, null, work);
    try std.testing.expect(std.mem.startsWith(u8, dir, work));
    try std.Io.Dir.cwd().createDirPath(std.testing.io, dir);
    const from_hint = try scratchDirPathWith(a, work, "/tmp");
    try std.testing.expect(std.mem.startsWith(u8, from_hint, work));
    const from_long = try scratchDirPathWith(a, null, long_dir);
    try std.testing.expect(std.mem.startsWith(u8, from_long, long_dir));
    // A TMPDIR that is empty, cannot be written, does not exist, or exceeds PATH_MAX falls back to /tmp.
    const from_empty = try scratchDirPathWith(a, null, "");
    try std.testing.expect(std.mem.startsWith(u8, from_empty, "/tmp/.zpq-pipe-"));
    const is_root = if (comptime @import("builtin").os.tag == .linux)
        std.os.linux.geteuid() == 0
    else
        std.posix.system.geteuid() == 0;
    if (!is_root) {
        const other = try scratchDirPathWith(a, null, ro);
        try std.testing.expect(!std.mem.startsWith(u8, other, ro));
    }
    const from_missing = try scratchDirPathWith(a, null, missing);
    try std.testing.expect(std.mem.startsWith(u8, from_missing, "/tmp/.zpq-pipe-"));
    const from_too_long = try scratchDirPathWith(a, null, too_long);
    try std.testing.expect(std.mem.startsWith(u8, from_too_long, "/tmp/.zpq-pipe-"));
    // Nothing is made below a directory without write permission, or below a file.
    if (!is_root) {
        const below = try std.fmt.allocPrint(a, "{s}/sub", .{ro});
        try std.testing.expectError(error.AccessDenied, createScratch(std.testing.io, below));
    }
    const below_file = try std.fmt.allocPrint(a, "{s}/sub", .{file});
    try std.testing.expectError(error.NotDir, createScratch(std.testing.io, below_file));
}

test "two scratch directories named in one process differ" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const one = try scratchDirPath(a, null);
    const two = try scratchDirPath(a, null);
    try std.testing.expect(!std.mem.eql(u8, one, two));
}

test "a scratch directory is never one a killed process with this PID left behind" {
    if (comptime @import("builtin").os.tag == .windows) return;
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = zpq.test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    // What a dead process with our PID named, if it died before removing them: the next few names by PID and sequence.
    const pid: u32 = @bitCast(std.posix.system.getpid());
    const next = next_scratch_seq.load(.monotonic);
    for (next..next + 8) |seq| {
        const stale = try std.fmt.allocPrint(a, "{s}/.zpq-pipe-{d}-{d}", .{ tmp.path, pid, seq });
        try std.Io.Dir.cwd().createDirPath(std.testing.io, stale);
    }
    for (0..8) |_| {
        const dir = try scratchDirPath(a, tmp.path);
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, dir, .{}));
    }
}

test "review_windows: scratch uses the Windows temporary directory" {
    if (comptime @import("builtin").os.tag != .windows) return;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const parent = try scratchParentWindows(arena.allocator(), null);
    try std.testing.expect(!std.mem.eql(u8, parent, "/tmp"));
    const a = arena.allocator();
    try std.testing.expectEqualStrings("\\\\?\\C:\\scratch\\file.parquet", try windowsScratchJoin(a, "\\\\?\\C:\\scratch\\", "file.parquet"));
    try std.testing.expectEqualStrings("C:\\file.parquet", try windowsScratchJoin(a, "C:\\", "file.parquet"));
    try std.testing.expectEqualStrings("C:file.parquet", try windowsScratchJoin(a, "C:", "file.parquet"));
    try std.testing.expectEqualStrings("\\\\server\\share\\file.parquet", try windowsScratchJoin(a, "\\\\server\\share\\", "file.parquet"));
}

test "scratch: createScratch rejects an existing directory with PathAlreadyExists" {
    if (comptime @import("builtin").os.tag == .windows) return;
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = zpq.test_scratch.tmpDir(.{});
    defer tmp.cleanup();

    const existing = try std.fmt.allocPrint(a, "{s}/existing", .{tmp.path});
    try std.Io.Dir.cwd().createDirPath(std.testing.io, existing);
    try std.testing.expectError(error.PathAlreadyExists, createScratch(std.testing.io, existing));
}

test "scratch: createScratch creates a 0700 directory on POSIX, including under a missing parent" {
    if (comptime @import("builtin").os.tag == .windows or std.posix.mode_t == u0) return;
    // Process-wide umask mutation: safe under the serial test runner, not thread-safe.
    const prev_umask = std.c.umask(0o022);
    defer _ = std.c.umask(prev_umask);
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = zpq.test_scratch.tmpDir(.{});
    defer tmp.cleanup();

    const d1 = try std.fmt.allocPrint(a, "{s}/scratch-create", .{tmp.path});
    try createScratch(std.testing.io, d1);
    const st1 = try std.Io.Dir.cwd().statFile(std.testing.io, d1, .{});
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o700), st1.permissions.toMode() & 0o777);

    const d2 = try std.fmt.allocPrint(a, "{s}/missing/nested/scratch-create", .{tmp.path});
    try createScratch(std.testing.io, d2);
    const st2 = try std.Io.Dir.cwd().statFile(std.testing.io, d2, .{});
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o700), st2.permissions.toMode() & 0o777);
}
