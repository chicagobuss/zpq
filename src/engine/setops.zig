//! `SELECT ... UNION [ALL] | INTERSECT | EXCEPT SELECT ...` for the CLI. Each branch runs as an ordinary query into a
//! Parquet file in a scratch directory, a pass over it names its columns `__zs_c0`, `__zs_c1`, ... and gives them the types the
//! two sides of the operator share, and the operator is an ordinary query over those files: UNION ALL reads them
//! together, UNION is a DISTINCT, INTERSECT and EXCEPT group the rows of both sides by every column and keep the groups
//! that have rows on the sides the operator asks for. The query's own ORDER BY / LIMIT / OFFSET, output format and
//! flags belong to the last query, which also gives the columns back the first branch's names.
//!
//! The branches' types are unified as DuckDB does for the combinations zpq knows (integers of any width are BIGINT,
//! integers with a DOUBLE are DOUBLE); any other difference between two branches' column types is refused by name.
const std = @import("std");
const zpq = @import("../zpq.zig");
const sql_setops = zpq.core.expr.sql_setops;
const local_fs = zpq.local_fs;

fn scratchParentWith(leaves: []const []const u8, dir_hint: ?[]const u8, env_tmp: []const u8) ?[]const u8 {
    if (dir_hint) |hint| if (!readsFrom(leaves, hint)) return hint;
    for ([_][]const u8{ env_tmp, "/tmp" }) |dir| {
        if (dir.len > 0 and writable(dir)) return dir;
    }
    return dir_hint;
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

fn isAsciiDigits(s: []const u8) bool {
    if (s.len == 0) return false;
    for (s) |c| if (c < '0' or c > '9') return false;
    return true;
}

fn isLowerHex(s: []const u8) bool {
    if (s.len == 0) return false;
    for (s) |c| {
        const digit = c >= '0' and c <= '9';
        const lower = c >= 'a' and c <= 'f';
        if (!digit and !lower) return false;
    }
    return true;
}

/// True only for zpq's generated scratch directory names:
/// `.zpq-(cte|setop|ntile|prefix|value|pipe|window-<idx>)-<pid>-<hex>-<seq>`.
/// Arbitrary user directories that happen to start with `.zpq-` (such as `.zpq-results`) return false.
pub fn isScratchName(path: []const u8) bool {
    const trimmed = std.mem.trimEnd(u8, path, "/\\");
    if (trimmed.len == 0) return false;
    const base = std.fs.path.basename(trimmed);
    const body = if (std.mem.startsWith(u8, base, ".zpq-")) base[".zpq-".len..] else return false;
    const after_kind = inline for (.{ "cte-", "setop-", "ntile-", "prefix-", "value-", "pipe-" }) |prefix| {
        if (std.mem.startsWith(u8, body, prefix)) break body[prefix.len..];
    } else if (std.mem.startsWith(u8, body, "window-")) blk: {
        const rest = body["window-".len..];
        const dash = std.mem.indexOfScalar(u8, rest, '-') orelse return false;
        if (!isAsciiDigits(rest[0..dash])) return false;
        break :blk rest[dash + 1 ..];
    } else return false;

    const dash1 = std.mem.indexOfScalar(u8, after_kind, '-') orelse return false;
    const pid_part = after_kind[0..dash1];
    const after_pid = after_kind[dash1 + 1 ..];
    const dash2 = std.mem.indexOfScalar(u8, after_pid, '-') orelse return false;
    const nonce_part = after_pid[0..dash2];
    const seq_part = after_pid[dash2 + 1 ..];
    return isAsciiDigits(pid_part) and isLowerHex(nonce_part) and isAsciiDigits(seq_part);
}

fn ensureParentDir(io: std.Io, dir: []const u8) anyerror!void {
    const trimmed = std.mem.trimEnd(u8, dir, "/\\");
    if (trimmed.len == 0) return;
    if (@import("builtin").os.tag == .windows and trimmed.len == 2 and trimmed[1] == ':') return;
    const is_scratch = isScratchName(trimmed);
    const perms: std.Io.Dir.Permissions = if (is_scratch) scratch_dir_permissions else .default_dir;
    if (is_scratch) {
        if (std.fs.path.dirname(trimmed)) |grand| {
            if (grand.len > 0 and !std.mem.eql(u8, grand, trimmed) and isScratchName(grand)) {
                try ensureParentDir(io, grand);
            }
        }
    }
    const cwd = std.Io.Dir.cwd();
    cwd.createDir(io, trimmed, perms) catch |err| {
        const e: anyerror = err;
        if (e == error.PathAlreadyExists) {
            if (is_scratch) try verifyPrivateScratchDir(trimmed);
            return;
        }
        if (e == error.FileNotFound) {
            const grand = std.fs.path.dirname(trimmed) orelse return error.NoScratchDir;
            if (grand.len == 0 or std.mem.eql(u8, grand, trimmed)) return error.NoScratchDir;
            try ensureParentDir(io, grand);
            cwd.createDir(io, trimmed, perms) catch |retry_err| {
                const re: anyerror = retry_err;
                if (re == error.PathAlreadyExists) {
                    if (is_scratch) try verifyPrivateScratchDir(trimmed);
                    return;
                }
                if (re == error.AccessDenied or re == error.PermissionDenied or re == error.ReadOnlyFileSystem or re == error.NotDir) {
                    return error.NoScratchDir;
                }
                return retry_err;
            };
            return;
        }
        if (e == error.AccessDenied or e == error.PermissionDenied or e == error.ReadOnlyFileSystem or e == error.NotDir) {
            return error.NoScratchDir;
        }
        return err;
    };
}

/// Make the scratch directory `dir` exclusively at its leaf. Every missing `.zpq-*` scratch
/// ancestor created along the way uses `0700` permissions on POSIX, while existing user parent
/// directories are left untouched and never tightened. Returns `error.PathAlreadyExists` if the
/// leaf already exists.
pub fn createScratch(io: std.Io, dir: []const u8) !void {
    const trimmed = std.mem.trimEnd(u8, dir, "/\\");
    const leaf = if (trimmed.len == 0) dir else trimmed;
    const cwd = std.Io.Dir.cwd();
    if (std.fs.path.dirname(leaf)) |parent| {
        if (parent.len > 0 and !std.mem.eql(u8, parent, leaf) and isScratchName(parent)) {
            try ensureParentDir(io, parent);
        }
    }
    cwd.createDir(io, leaf, scratch_dir_permissions) catch |err| {
        const e: anyerror = err;
        if (e == error.FileNotFound) {
            const parent = std.fs.path.dirname(leaf) orelse return error.NoScratchDir;
            if (parent.len == 0 or std.mem.eql(u8, parent, leaf)) return error.NoScratchDir;
            try ensureParentDir(io, parent);
            cwd.createDir(io, leaf, scratch_dir_permissions) catch |retry_err| {
                const re: anyerror = retry_err;
                if (re == error.AccessDenied or re == error.PermissionDenied or re == error.ReadOnlyFileSystem or re == error.NotDir) return error.NoScratchDir;
                return retry_err;
            };
            return;
        }
        if (e == error.AccessDenied or e == error.PermissionDenied or e == error.ReadOnlyFileSystem or e == error.NotDir) return error.NoScratchDir;
        return err;
    };
}

fn verifyPrivateScratchDir(dir: []const u8) error{NoScratchDir}!void {
    const builtin = @import("builtin");
    if (comptime builtin.os.tag == .windows or std.posix.mode_t == u0) return;
    const trimmed = std.mem.trimEnd(u8, dir, "/\\");
    const leaf = if (trimmed.len == 0) dir else trimmed;
    if (leaf.len == 0 or leaf.len >= std.posix.PATH_MAX or std.mem.indexOfScalar(u8, leaf, 0) != null) {
        return error.NoScratchDir;
    }
    var path_buf: [std.posix.PATH_MAX]u8 = undefined;
    @memcpy(path_buf[0..leaf.len], leaf);
    path_buf[leaf.len] = 0;
    const leaf_z: [*:0]const u8 = path_buf[0..leaf.len :0];

    if (comptime builtin.os.tag == .linux) {
        const linux = std.os.linux;
        var stx = std.mem.zeroes(linux.Statx);
        const flags: u32 = linux.AT.NO_AUTOMOUNT | linux.AT.SYMLINK_NOFOLLOW;
        const mask: linux.STATX = .{ .TYPE = true, .MODE = true, .UID = true };
        while (true) {
            switch (linux.errno(linux.statx(linux.AT.FDCWD, leaf_z, flags, mask, &stx))) {
                .SUCCESS => break,
                .INTR => continue,
                else => return error.NoScratchDir,
            }
        }
        if (!stx.mask.TYPE or !stx.mask.MODE or !stx.mask.UID) return error.NoScratchDir;
        const is_dir = (stx.mode & std.posix.S.IFMT) == std.posix.S.IFDIR;
        const owned = stx.uid == linux.geteuid();
        const private = (stx.mode & 0o077) == 0;
        if (!is_dir or !owned or !private) return error.NoScratchDir;
        return;
    }

    var st = std.mem.zeroes(std.posix.Stat);
    while (true) {
        switch (std.posix.errno(std.posix.system.fstatat(std.posix.AT.FDCWD, leaf_z, &st, std.posix.AT.SYMLINK_NOFOLLOW))) {
            .SUCCESS => break,
            .INTR => continue,
            else => return error.NoScratchDir,
        }
    }

    const is_dir = (st.mode & std.posix.S.IFMT) == std.posix.S.IFDIR;
    const owned = st.uid == std.posix.system.geteuid();
    const private = (st.mode & 0o077) == 0;
    if (!is_dir or !owned or !private) return error.NoScratchDir;
}

/// Resolve Windows' configured temporary directory without borrowing a process environment value.
pub fn scratchParentWindows(arena: std.mem.Allocator, leaves: []const []const u8, dir_hint: ?[]const u8) ![]const u8 {
    const api = struct {
        extern "kernel32" fn GetTempPathW(u32, [*]u16) callconv(.winapi) u32;
    };
    const wide = try arena.alloc(u16, 32768);
    defer arena.free(wide);
    const len = api.GetTempPathW(@intCast(wide.len), wide.ptr);
    if (len == 0 or len >= wide.len) return error.TempPathUnavailable;
    const temp = try std.unicode.wtf16LeToWtf8Alloc(arena, wide[0..len]);
    const preferred = dir_hint orelse temp;
    if (!readsFrom(leaves, preferred)) return preferred;
    return if (!readsFrom(leaves, temp)) temp else preferred;
}

/// Join a Windows scratch path while retaining drive and separator roots.
pub fn windowsScratchJoin(arena: std.mem.Allocator, parent: []const u8, name: []const u8) ![]const u8 {
    if (parent.len == 2 and parent[1] == ':') return std.fmt.allocPrint(arena, "{s}{s}", .{ parent, name });
    const trimmed = std.mem.trimEnd(u8, parent, "/\\");
    const base = if (trimmed.len == 0 or (trimmed.len == 2 and trimmed[1] == ':')) parent else trimmed;
    return std.fs.path.join(arena, &.{ base, name });
}

/// Whether a quoted path in the branches (a table, a glob, a join's other table) is in the directory `dir`.
fn readsFrom(leaves: []const []const u8, dir: []const u8) bool {
    for (leaves) |sql| {
        var i: usize = 0;
        while (i < sql.len) {
            if (sql[i] != '\'') {
                i += 1;
                continue;
            }
            const end = sql_setops.quotedEnd(sql, i);
            const text = sql[i + 1 .. @max(i + 1, end -| 1)];
            i = end;
            if (std.mem.indexOfScalar(u8, text, '/') == null and
                (@import("builtin").os.tag != .windows or std.mem.indexOfScalar(u8, text, '\\') == null) and !std.mem.endsWith(u8, text, ".parquet") and
                !std.mem.endsWith(u8, text, ".csv") and std.mem.indexOfScalar(u8, text, '*') == null) continue;
            const in_dir = std.fs.path.dirname(text) orelse ".";
            if (local_fs.sameFile(dir, in_dir) catch false) return true;
        }
    }
    return false;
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

/// Shared scratch-directory path builder for setops, windows, CTEs, and NTILE stage rewrites.
pub fn scratchDirPath(
    arena: std.mem.Allocator,
    leaves: []const []const u8,
    dir_hint: ?[]const u8,
    prefix: []const u8,
) ![]const u8 {
    const env_tmp = if (std.c.getenv("TMPDIR")) |v| std.mem.span(v) else "";
    return scratchDirPathWith(arena, leaves, dir_hint, prefix, env_tmp);
}

fn scratchDirPathWith(
    arena: std.mem.Allocator,
    leaves: []const []const u8,
    dir_hint: ?[]const u8,
    prefix: []const u8,
    env_tmp: []const u8,
) ![]const u8 {
    const is_win = @import("builtin").os.tag == .windows;
    const parent = if (is_win)
        try scratchParentWindows(arena, leaves, dir_hint)
    else
        scratchParentWith(leaves, dir_hint, env_tmp) orelse "/tmp";
    const pid: u32 = if (is_win) std.os.windows.GetCurrentProcessId() else @bitCast(std.posix.system.getpid());
    const seq = next_scratch_seq.fetchAdd(1, .monotonic);
    const name = try std.fmt.allocPrint(arena, "{s}{d}-{x}-{d}", .{ prefix, pid, processNonce(), seq });
    const dir = if (is_win)
        try windowsScratchJoin(arena, parent, name)
    else
        try std.fmt.allocPrint(arena, "{s}/{s}", .{ std.mem.trimEnd(u8, parent, "/"), name });
    std.debug.assert(isScratchName(dir));
    return dir;
}

extern "c" fn chmod(path: [*:0]const u8, mode: c_uint) c_int;

test "scratch goes in TMPDIR, not beside a read-only input, when there is no output directory" {
    if (comptime @import("builtin").os.tag == .windows) return;
    var tmp = @import("../zpq.zig").test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const ro = try std.fmt.allocPrintSentinel(a, "{s}/ro", .{tmp.path}, 0);
    const work = try std.fmt.allocPrintSentinel(a, "{s}/work", .{tmp.path}, 0);
    const long_name: [120]u8 = @splat('d');
    const long_dir = try std.fmt.allocPrint(a, "{s}/{s}", .{ tmp.path, &long_name });
    const missing = try std.fmt.allocPrint(a, "{s}/missing", .{tmp.path});
    const too_long = try a.alloc(u8, std.Io.Dir.max_path_bytes + 8);
    @memset(too_long, 'a');
    too_long[0] = '/';
    try std.Io.Dir.cwd().createDirPath(std.testing.io, ro);
    try std.Io.Dir.cwd().createDirPath(std.testing.io, work);
    try std.Io.Dir.cwd().createDirPath(std.testing.io, long_dir);
    try std.testing.expectEqual(@as(c_int, 0), chmod(ro, 0o555));
    defer _ = chmod(ro, 0o755);

    // Pass TMPDIR values directly rather than mutating the process environment with libc setenv/unsetenv:
    // unsetenv shifts the startup envp array in place and writes NULL into the fixed-length slice that
    // std.testing.environ captured at process start, crashing later test_scratch.tmpDir() calls at 0x0.
    const reads_ro = try std.fmt.allocPrint(a, "SELECT x FROM '{s}/in.parquet'", .{ro});
    const dir = try scratchDirPathWith(a, &.{reads_ro}, null, ".zpq-cte-", work);
    try std.testing.expect(std.mem.startsWith(u8, dir, work));
    try std.Io.Dir.cwd().createDirPath(std.testing.io, dir);
    const from_long = try scratchDirPathWith(a, &.{reads_ro}, null, ".zpq-cte-", long_dir);
    try std.testing.expect(std.mem.startsWith(u8, from_long, long_dir));
    // A TMPDIR that cannot be written, does not exist, or exceeds PATH_MAX is skipped for the next candidate.
    const is_root = if (comptime @import("builtin").os.tag == .linux)
        std.os.linux.geteuid() == 0
    else
        std.posix.system.geteuid() == 0;
    if (!is_root) {
        const other = try scratchDirPathWith(a, &.{reads_ro}, null, ".zpq-cte-", ro);
        try std.testing.expect(!std.mem.startsWith(u8, other, ro));
    }
    const from_missing = try scratchDirPathWith(a, &.{reads_ro}, null, ".zpq-cte-", missing);
    try std.testing.expect(std.mem.startsWith(u8, from_missing, "/tmp/.zpq-cte-"));
    const from_too_long = try scratchDirPathWith(a, &.{reads_ro}, null, ".zpq-cte-", too_long);
    try std.testing.expect(std.mem.startsWith(u8, from_too_long, "/tmp/.zpq-cte-"));
    // A directory that cannot be made is named for what it is, and only where a query makes it.
    if (!is_root) {
        try std.testing.expectError(error.NoScratchDir, createScratch(std.testing.io, try std.fmt.allocPrint(a, "{s}/sub", .{ro})));
    }
}

test "an input in /tmp does not stop scratch going in /tmp, with TMPDIR unset" {
    if (comptime @import("builtin").os.tag == .windows) return;
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const reads_tmp = "SELECT count(*) FROM '/tmp/in.parquet'";
    try std.testing.expectEqualStrings("/tmp", scratchParentWith(&.{reads_tmp}, null, "").?);
    const dir = try scratchDirPathWith(a, &.{reads_tmp}, null, ".zpq-cte-", "");
    try std.testing.expect(std.mem.startsWith(u8, dir, "/tmp/.zpq-cte-"));
}

test "two scratch directories named in one process differ" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const one = try scratchDirPath(a, &.{"SELECT 1"}, null, ".zpq-cte-");
    const two = try scratchDirPath(a, &.{"SELECT 1"}, null, ".zpq-cte-");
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
        const stale = try std.fmt.allocPrint(a, "{s}/.zpq-cte-{d}-{d}", .{ tmp.path, pid, seq });
        try std.Io.Dir.cwd().createDirPath(std.testing.io, stale);
    }
    for (0..8) |_| {
        const dir = try scratchDirPath(a, &.{"SELECT 1"}, tmp.path, ".zpq-cte-");
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, dir, .{}));
    }
}

test "review_windows: scratch uses the Windows temporary directory" {
    if (comptime @import("builtin").os.tag != .windows) return;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const parent = try scratchParentWindows(arena.allocator(), &.{}, null);
    try std.testing.expect(!std.mem.eql(u8, parent, "/tmp"));
    const a = arena.allocator();
    var tmp = @import("../zpq.zig").test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try std.fmt.allocPrint(a, "{s}", .{tmp.path});
    const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}\\no_extension'", .{dir});
    try std.testing.expect(readsFrom(&.{sql}, dir));
    try std.testing.expectEqualStrings("\\\\?\\C:\\scratch\\file.parquet", try windowsScratchJoin(a, "\\\\?\\C:\\scratch\\", "file.parquet"));
    try std.testing.expectEqualStrings("C:\\file.parquet", try windowsScratchJoin(a, "C:\\", "file.parquet"));
    try std.testing.expectEqualStrings("C:file.parquet", try windowsScratchJoin(a, "C:", "file.parquet"));
    try std.testing.expectEqualStrings("\\\\server\\share\\file.parquet", try windowsScratchJoin(a, "\\\\server\\share\\", "file.parquet"));
}

test "setops: createScratch rejects an existing directory with PathAlreadyExists" {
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

test "setops: scratchDirPath matches isScratchName for every registered scratch prefix" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    for ([_][]const u8{
        ".zpq-cte-",
        ".zpq-setop-",
        ".zpq-ntile-",
        ".zpq-prefix-",
        ".zpq-value-",
        ".zpq-pipe-",
        ".zpq-window-0-",
        ".zpq-window-7-",
    }) |prefix| {
        const dir = try scratchDirPath(a, &.{"SELECT 1"}, "/tmp", prefix);
        try std.testing.expect(isScratchName(dir));
    }
}

test "setops: createScratch and ensureScratchDir create 0700 directories on POSIX" {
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
}

test "setops: isScratchName matches only generated scratch directory names" {
    try std.testing.expect(isScratchName(".zpq-cte-123-a1b2-0"));
    try std.testing.expect(isScratchName("/tmp/.zpq-setop-999-deadbeef01-42"));
    try std.testing.expect(isScratchName("/tmp/.zpq-ntile-1-0-0/"));
    try std.testing.expect(isScratchName("/tmp/.zpq-prefix-42-f-7"));
    try std.testing.expect(isScratchName("/tmp/.zpq-window-0-42-ff01-3"));
    try std.testing.expect(isScratchName("/tmp/.zpq-window-12-42-ff01-3"));

    try std.testing.expect(!isScratchName(""));
    try std.testing.expect(!isScratchName(".zpq-results"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-proj"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-cte-nested"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-cte-123"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-cte-123-xyz-0"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-cte-123-AB-0"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-cte--ab-0"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-window--1-ab-0"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-other-123-ab-0"));
    try std.testing.expect(!isScratchName("/tmp/results"));
}
