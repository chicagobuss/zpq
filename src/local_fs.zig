//! Portable local-file primitives for code that has no `Io` handle.
//!
//! Goes through `std.posix` (libc when linked, which every zpq binary
//! is, raw Linux syscalls otherwise), so the same calls work on Linux
//! and macOS. Directory listing keeps the batched `getdents64` read on
//! Linux and falls back to `std.Io.Dir` iteration elsewhere.

const std = @import("std");
const builtin = @import("builtin");
const test_skip = @import("test_skip.zig");
const posix = std.posix;

pub const fd_t = posix.fd_t;

/// Sentinel for tests whose output is captured in memory instead of a file.
pub fn invalidTestFd() fd_t {
    return if (builtin.os.tag == .windows) std.os.windows.INVALID_HANDLE_VALUE else -1;
}

const win = struct {
    const w = std.os.windows;
    const Info = extern struct {
        attributes: u32,
        creation: w.FILETIME,
        access: w.FILETIME,
        modified: w.FILETIME,
        volume: u32,
        size_high: u32,
        size_low: u32,
        links: u32,
        index_high: u32,
        index_low: u32,
    };
    extern "kernel32" fn CreateFileW([*:0]const u16, u32, u32, ?*anyopaque, u32, u32, ?w.HANDLE) callconv(.winapi) w.HANDLE;
    extern "kernel32" fn GetFileInformationByHandle(w.HANDLE, *Info) callconv(.winapi) w.BOOL;
    extern "kernel32" fn ReadFile(w.HANDLE, [*]u8, u32, *u32, ?*anyopaque) callconv(.winapi) w.BOOL;
    extern "kernel32" fn WriteFile(w.HANDLE, [*]const u8, u32, *u32, ?*anyopaque) callconv(.winapi) w.BOOL;
    extern "kernel32" fn FlushFileBuffers(w.HANDLE) callconv(.winapi) w.BOOL;
    extern "kernel32" fn MoveFileExW([*:0]const u16, [*:0]const u16, u32) callconv(.winapi) w.BOOL;
    extern "kernel32" fn ReplaceFileW([*:0]const u16, [*:0]const u16, ?[*:0]const u16, u32, ?*anyopaque, ?*anyopaque) callconv(.winapi) w.BOOL;
    const Overlapped = extern struct { internal: usize = 0, internal_high: usize = 0, offset: u32 = 0xfffffffe, offset_high: u32 = 0x7fffffff, event: ?w.HANDLE = null };
    extern "kernel32" fn LockFileEx(w.HANDLE, u32, u32, u32, u32, *Overlapped) callconv(.winapi) w.BOOL;
    extern "kernel32" fn DeleteFileW([*:0]const u16) callconv(.winapi) w.BOOL;
    extern "kernel32" fn CreateFileMappingW(w.HANDLE, ?*anyopaque, u32, u32, u32, ?[*:0]const u16) callconv(.winapi) ?w.HANDLE;
    extern "kernel32" fn MapViewOfFile(w.HANDLE, u32, u32, u32, usize) callconv(.winapi) ?*anyopaque;
    extern "kernel32" fn UnmapViewOfFile(*const anyopaque) callconv(.winapi) w.BOOL;
    extern "kernel32" fn GetLastError() callconv(.winapi) u32;
    extern "kernel32" fn CreateEventW(?*anyopaque, w.BOOL, w.BOOL, ?[*:0]const u16) callconv(.winapi) ?w.HANDLE;
    extern "kernel32" fn GetOverlappedResult(w.HANDLE, *Overlapped, *u32, w.BOOL) callconv(.winapi) w.BOOL;

    fn path(s: []const u8) ![:0]u16 {
        if (s.len >= std.fs.max_path_bytes) return error.NameTooLong;
        if (std.mem.indexOfScalar(u8, s, 0) != null) return error.InvalidPath;
        return std.unicode.wtf8ToWtf16LeAllocZ(std.heap.page_allocator, s);
    }
    fn openFlags(s: []const u8, access: u32, disposition: u32, flags: u32) !fd_t {
        const wide = try path(s);
        defer std.heap.page_allocator.free(wide);
        const fd = CreateFileW(wide.ptr, access, 7, null, disposition, flags, null);
        if (fd != w.INVALID_HANDLE_VALUE) return fd;
        return switch (GetLastError()) {
            2, 3 => error.FileNotFound,
            80, 183 => error.PathAlreadyExists,
            else => error.OpenFailed,
        };
    }
    fn open(s: []const u8, access: u32, disposition: u32) !fd_t {
        return openFlags(s, access, disposition, 0x80);
    }
    fn openIdentity(s: []const u8) !fd_t {
        const wide = try path(s);
        defer std.heap.page_allocator.free(wide);
        // FILE_FLAG_BACKUP_SEMANTICS allows identity checks on directories as well as files.
        const fd = CreateFileW(wide.ptr, 0, 7, null, 3, 0x02000000, null);
        if (fd == w.INVALID_HANDLE_VALUE) return error.OpenFailed;
        return fd;
    }
    fn info(fd: fd_t) !Info {
        var result: Info = undefined;
        if (!GetFileInformationByHandle(fd, &result).toBool()) return error.StatFailed;
        return result;
    }
    fn stamp(fd: fd_t) !Stamp {
        const st = try info(fd);
        const ticks = (@as(u64, st.modified.dwHighDateTime) << 32) | st.modified.dwLowDateTime;
        return .{ .dev = st.volume, .ino = (@as(u64, st.index_high) << 32) | st.index_low, .size = (@as(u64, st.size_high) << 32) | st.size_low, .mtime_sec = @intCast(ticks / 10_000_000), .mtime_nsec = @intCast((ticks % 10_000_000) * 100) };
    }
};

/// Hold an UPDATE lock beyond the data range until the handle is closed.
pub fn tryWindowsUpdateLock(fd: fd_t) error{LockFailed}!bool {
    var overlap: win.Overlapped = .{};
    if (win.LockFileEx(fd, 3, 0, 1, 0, &overlap).toBool()) return true;
    if (win.GetLastError() == 33) return false; // ERROR_LOCK_VIOLATION
    return error.LockFailed;
}

fn recoverWindowsBackup(backup: [*:0]const u16, target: [*:0]const u16) bool {
    return win.MoveFileExW(backup, target, 0).toBool();
}

/// Replace an existing file while readers still have it mapped or open.
pub fn replaceWindows(from: []const u8, to: []const u8) error{ RenameFailed, BackupRecoveryFailed, InputChanged }!void {
    return replaceWindowsUsing(from, to, null, WindowsReplacement);
}

/// Replace an input only if the file moved to the backup is the one read by UPDATE.
pub fn replaceWindowsChecked(from: []const u8, to: []const u8, expected: Stamp) error{ RenameFailed, BackupRecoveryFailed, InputChanged }!void {
    return replaceWindowsUsing(from, to, expected, WindowsReplacement);
}

const WindowsReplacement = struct {
    fn replace(target: [*:0]const u16, staged: [*:0]const u16, backup: [*:0]const u16) u32 {
        if (win.ReplaceFileW(target, staged, backup, 0, null, null).toBool()) return 0;
        return win.GetLastError();
    }
};

fn replaceWindowsUsing(from: []const u8, to: []const u8, expected: ?Stamp, comptime api: type) error{ RenameFailed, BackupRecoveryFailed, InputChanged }!void {
    const a = win.path(from) catch return error.RenameFailed;
    defer std.heap.page_allocator.free(a);
    const b = win.path(to) catch return error.RenameFailed;
    defer std.heap.page_allocator.free(b);
    const backup = std.fmt.allocPrint(std.heap.page_allocator, "{s}.backup", .{from}) catch return error.RenameFailed;
    defer std.heap.page_allocator.free(backup);
    const wide_backup = win.path(backup) catch return error.RenameFailed;
    defer std.heap.page_allocator.free(wide_backup);
    // ReplaceFileW overwrites an existing backup name, so reserve one that belongs to this publication.
    const backup_fd = createNewFile(backup) catch return error.RenameFailed;
    close(backup_fd);
    var keep_backup = false;
    defer if (!keep_backup) removeFile(backup);
    const result = api.replace(b.ptr, a.ptr, wide_backup.ptr);
    if (result == 0) {
        if (expected) |want| {
            const actual = pathStamp(backup) catch null;
            if (actual == null or !std.meta.eql(actual.?, want)) {
                // Never discard a file another writer put at the target after the preflight check.
                if (!win.MoveFileExW(wide_backup.ptr, b.ptr, 1).toBool()) {
                    keep_backup = true;
                    return error.BackupRecoveryFailed;
                }
                return error.InputChanged;
            }
        }
        return;
    }
    if (result == 1177) {
        // The original moved to the backup, but publication failed. Never overwrite a new target during recovery.
        if (!recoverWindowsBackup(wide_backup.ptr, b.ptr)) {
            keep_backup = true;
            return error.BackupRecoveryFailed;
        }
    }
    return error.RenameFailed;
}

test "Windows UPDATE restores or retains the backup when replacement fails midway" {
    if (comptime builtin.os.tag != .windows) return;
    const a = std.testing.allocator;
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const target = try std.fmt.allocPrint(a, "{s}/target", .{tmp.path});
    defer a.free(target);
    const staged = try std.fmt.allocPrint(a, "{s}/staged", .{tmp.path});
    defer a.free(staged);
    const backup = try std.fmt.allocPrint(a, "{s}.backup", .{staged});
    defer a.free(backup);
    const Fault = struct {
        var block_restore = false;
        fn replace(t: [*:0]const u16, _: [*:0]const u16, b: [*:0]const u16) u32 {
            // Model the documented 1177 state: the original has moved to the backup name.
            if (!win.MoveFileExW(t, b, 1).toBool()) unreachable;
            if (block_restore) {
                const fd = win.CreateFileW(t, 0x40000000, 7, null, 1, 0x80, null);
                if (fd == win.w.INVALID_HANDLE_VALUE) unreachable;
                var written: u32 = 0;
                if (!win.WriteFile(fd, "other", 5, &written, null).toBool() or written != 5) unreachable;
                close(fd);
            }
            return 1177;
        }
    };
    for ([_]bool{ false, true }) |blocked| {
        Fault.block_restore = blocked;
        var fd = try createFile(target);
        try writeAll(fd, "original");
        close(fd);
        fd = try createFile(staged);
        try writeAll(fd, "new");
        close(fd);
        const held = try openRead(target);
        defer close(held);
        try std.testing.expect(try tryWindowsUpdateLock(held));
        const map = try mapFile(target);
        defer map.unmap();
        if (blocked) {
            try std.testing.expectError(error.BackupRecoveryFailed, replaceWindowsUsing(staged, target, null, Fault));
            const other = try readFile(a, target);
            defer a.free(other);
            try std.testing.expectEqualStrings("other", other);
            const kept = try readFile(a, backup);
            defer a.free(kept);
            try std.testing.expectEqualStrings("original", kept);
            removeFile(backup);
        } else {
            try std.testing.expectError(error.RenameFailed, replaceWindowsUsing(staged, target, null, Fault));
            const restored = try readFile(a, target);
            defer a.free(restored);
            try std.testing.expectEqualStrings("original", restored);
            try std.testing.expectError(error.FileNotFound, openRead(backup));
        }
        removeFile(target);
        removeFile(staged);
    }
}

test "Windows UPDATE locks and replacement preserve open targets and backup ownership" {
    if (comptime builtin.os.tag != .windows) return;
    const a = std.testing.allocator;
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const target = try std.fmt.allocPrint(a, "{s}/target", .{tmp.path});
    defer a.free(target);
    const staged = try std.fmt.allocPrint(a, "{s}/staged", .{tmp.path});
    defer a.free(staged);
    const backup = try std.fmt.allocPrint(a, "{s}.backup", .{staged});
    defer a.free(backup);
    var fd = try createFile(target);
    try writeAll(fd, "original");
    close(fd);
    fd = try createFile(staged);
    try writeAll(fd, "new");
    close(fd);
    const first = try openRead(target);
    defer close(first);
    try std.testing.expect(try tryWindowsUpdateLock(first));
    const second = try openRead(target);
    defer close(second);
    try std.testing.expect(!(try tryWindowsUpdateLock(second)));
    const map = try mapFile(target);
    defer map.unmap();
    try replaceWindowsChecked(staged, target, try fdStamp(first));
    const result = try readFile(a, target);
    defer a.free(result);
    try std.testing.expectEqualStrings("new", result);
    try std.testing.expectError(error.FileNotFound, openRead(backup));
    // A backup name owned by somebody else must never be overwritten.
    fd = try createFile(staged);
    try writeAll(fd, "later");
    close(fd);
    fd = try createFile(backup);
    try writeAll(fd, "keep");
    close(fd);
    try std.testing.expectError(error.RenameFailed, replaceWindows(staged, target));
    const kept = try readFile(a, backup);
    defer a.free(kept);
    try std.testing.expectEqualStrings("keep", kept);
    const wb = try win.path(backup);
    defer std.heap.page_allocator.free(wb);
    const wt = try win.path(target);
    defer std.heap.page_allocator.free(wt);
    try std.testing.expect(!recoverWindowsBackup(wb.ptr, wt.ptr));
    removeFile(target);
    try std.testing.expect(recoverWindowsBackup(wb.ptr, wt.ptr));
    const restored = try readFile(a, target);
    defer a.free(restored);
    try std.testing.expectEqualStrings("keep", restored);
}

pub fn close(fd: fd_t) void {
    if (builtin.os.tag == .windows) return std.os.windows.CloseHandle(fd);
    _ = posix.system.close(fd);
}

/// A successful output must surface delayed write failures; never retry close on a reused descriptor.
pub fn closeChecked(fd: fd_t) !void {
    if (builtin.os.tag == .windows) {
        switch (std.os.windows.ntdll.NtClose(fd)) {
            .SUCCESS => return,
            .DISK_FULL, .QUOTA_EXCEEDED => return error.NoSpaceLeft,
            else => return error.CloseFailed,
        }
    }
    switch (posix.errno(posix.system.close(fd))) {
        .SUCCESS => {},
        .NOSPC, .DQUOT => return error.NoSpaceLeft,
        else => return error.CloseFailed,
    }
}

/// Flush data and the metadata needed to read it before publication; Darwin also flushes the drive cache.
pub fn syncData(fd: fd_t) !void {
    if (builtin.os.tag == .windows) {
        if (!win.FlushFileBuffers(fd).toBool()) return error.SyncFailed;
        return;
    }
    return syncFd(fd, true);
}

pub fn syncDirectory(fd: fd_t) !void {
    if (builtin.os.tag == .windows) return error.Unsupported;
    return syncFd(fd, false);
}

pub fn openParent(path: []const u8) !fd_t {
    return posix.openat(posix.AT.FDCWD, std.fs.path.dirname(path) orelse ".", .{
        .ACCMODE = .RDONLY,
        .DIRECTORY = true,
        .CLOEXEC = true,
    }, 0);
}

fn syncFd(fd: fd_t, data_only: bool) !void {
    return syncUsing(fd, data_only, builtin.os.tag == .macos, struct {
        fn full(f: fd_t) posix.E {
            return posix.errno(posix.system.fcntl(f, std.c.F.FULLFSYNC, @as(c_int, 0)));
        }
        fn sync(f: fd_t, data: bool) posix.E {
            return posix.errno(if (builtin.os.tag != .macos and data) posix.system.fdatasync(f) else posix.system.fsync(f));
        }
    });
}

fn syncUsing(fd: fd_t, data_only: bool, comptime darwin: bool, comptime Ops: type) !void {
    var full = darwin;
    while (true) {
        const err = if (darwin and full) Ops.full(fd) else Ops.sync(fd, data_only and !darwin);
        if (full and (err == .INVAL or err == .NOTTY or err == .OPNOTSUPP or
            (if (@hasField(posix.E, "NOTSUP")) err == .NOTSUP else false)))
        {
            full = false;
            continue;
        }
        switch (err) {
            .SUCCESS => return,
            .INTR => continue,
            .IO => return error.InputOutput,
            .NOSPC, .DQUOT => return error.NoSpaceLeft,
            else => return error.SyncFailed,
        }
    }
}

/// A queue fact, including rotational=0. A partition uses its disk's queue; absent sysfs stays unknown.
pub fn deviceQueue(dev: [2]u32, name: []const u8) ?usize {
    if (builtin.os.tag != .linux) return null;
    var path: [std.fs.max_path_bytes]u8 = undefined;
    var data: [64]u8 = undefined;
    for ([_][]const u8{ "queue", "../queue" }) |dir| {
        const z = std.fmt.bufPrintSentinel(&path, "/sys/dev/block/{d}:{d}/{s}/{s}", .{ dev[0], dev[1], dir, name }, 0) catch return null;
        const fd = posix.openat(posix.AT.FDCWD, z, .{ .ACCMODE = .RDONLY, .CLOEXEC = true }, 0) catch continue;
        defer close(fd);
        const n = posix.read(fd, &data) catch continue;
        return std.fmt.parseInt(usize, std.mem.trim(u8, data[0..n], " \t\r\n"), 10) catch null;
    }
    return null;
}

/// The kernel's own read-ahead default (`VM_READAHEAD_PAGES`), for a file whose device sysfs does not describe (tmpfs,
/// an overlay, no sysfs).
pub const default_read_ahead: usize = 128 << 10;

/// The read-ahead of block device `dev`, in bytes: the most one `WILLNEED` call reads.
pub fn deviceReadAhead(dev: [2]u32) usize {
    const kb = deviceQueue(dev, "read_ahead_kb") orelse return default_read_ahead;
    if (kb == 0) return default_read_ahead;
    return kb << 10;
}

/// What one hardware queue of block device `dev` holds in flight, in bytes: its requests (`nr_requests`) at their
/// largest (`max_sectors_kb`). Null where sysfs does not say.
pub fn deviceQueueBytes(dev: [2]u32) ?u64 {
    const requests = deviceQueue(dev, "nr_requests") orelse return null;
    const kb = deviceQueue(dev, "max_sectors_kb") orelse return null;
    if (requests == 0 or kb == 0) return null;
    return std.math.mul(u64, requests, kb << 10) catch null;
}

test "device sync falls back when Darwin full sync is unsupported for data or directories" {
    const Fake = struct {
        var failure: posix.E = .INVAL;
        var calls: usize = 0;
        var data_arg: bool = true;
        fn full(_: fd_t) posix.E {
            return failure;
        }
        fn sync(_: fd_t, data: bool) posix.E {
            calls += 1;
            data_arg = data;
            return .SUCCESS;
        }
    };
    for ([_]posix.E{ .INVAL, .NOTTY, .OPNOTSUPP }) |failure| for ([_]bool{ false, true }) |data| {
        Fake.failure = failure;
        Fake.calls = 0;
        try syncUsing(invalidTestFd(), data, true, Fake);
        try std.testing.expectEqual(@as(usize, 1), Fake.calls);
        try std.testing.expect(!Fake.data_arg);
    };
    Fake.failure = .IO;
    Fake.calls = 0;
    try std.testing.expectError(error.InputOutput, syncUsing(invalidTestFd(), true, true, Fake));
    try std.testing.expectEqual(@as(usize, 0), Fake.calls);
}

/// Start Linux writeback without waiting for completion; publication still needs its final data sync.
pub fn startWriteback(fd: fd_t, offset: u64, len: u64) !void {
    if (builtin.target.os.tag != .linux) return;
    const linux = std.os.linux;
    while (true) {
        const rc = linux.syscall4(.sync_file_range, @intCast(fd), @intCast(offset), @intCast(len), 2);
        switch (linux.errno(rc)) {
            .SUCCESS, .NOSYS, .INVAL, .OPNOTSUPP, .SPIPE => return,
            .INTR => continue,
            .IO => return error.InputOutput,
            .NOSPC, .DQUOT => return error.NoSpaceLeft,
            else => return error.SyncFailed,
        }
    }
}

/// Triggers non-blocking Linux writeback (`startWriteback`) every 64 MiB written so dirty pages begin
/// flushing while later output is still encoded.
pub const Writeback = struct {
    pub const step: u64 = 64 << 20;

    written: u64 = 0,
    flushed: u64 = 0,

    pub fn room(self: Writeback) u64 {
        return step - (self.written - self.flushed);
    }

    pub fn advance(self: *Writeback, fd: fd_t, bytes: usize) !void {
        return self.advanceWith(fd, bytes, startWriteback);
    }

    pub fn advanceWith(self: *Writeback, fd: fd_t, bytes: usize, kick: anytype) !void {
        self.written += bytes;
        if (self.written - self.flushed >= step) {
            try kick(fd, self.flushed, self.written - self.flushed);
            self.flushed = self.written;
        }
    }

    pub fn reset(self: *Writeback) void {
        self.written = 0;
        self.flushed = 0;
    }
};

test "Writeback kicks at 64 MiB boundaries and resets cleanly for staged retries" {
    const Fake = struct {
        var calls: usize = 0;
        var last_off: u64 = 0;
        var last_len: u64 = 0;
        fn kick(_: fd_t, off: u64, len: u64) !void {
            calls += 1;
            last_off = off;
            last_len = len;
        }
    };
    Fake.calls = 0;
    var wb: Writeback = .{};
    const fd = invalidTestFd();
    try wb.advanceWith(fd, 32 << 20, Fake.kick);
    try std.testing.expectEqual(@as(usize, 0), Fake.calls);
    try std.testing.expectEqual(@as(u64, 32 << 20), wb.room());

    try wb.advanceWith(fd, (32 << 20) + 128, Fake.kick);
    try std.testing.expectEqual(@as(usize, 1), Fake.calls);
    try std.testing.expectEqual(@as(u64, 0), Fake.last_off);
    try std.testing.expectEqual(@as(u64, (64 << 20) + 128), Fake.last_len);

    try wb.advanceWith(fd, 64 << 20, Fake.kick);
    try std.testing.expectEqual(@as(usize, 2), Fake.calls);
    try std.testing.expectEqual(@as(u64, (64 << 20) + 128), Fake.last_off);
    try std.testing.expectEqual(@as(u64, 64 << 20), Fake.last_len);

    wb.reset();
    try std.testing.expectEqual(@as(u64, 0), wb.written);
    try std.testing.expectEqual(@as(u64, 0), wb.flushed);
    try std.testing.expectEqual(Writeback.step, wb.room());
}

pub fn openRead(path: []const u8) !fd_t {
    if (builtin.os.tag == .windows) return win.open(path, 0x80000000, 3);
    return posix.openat(posix.AT.FDCWD, path, .{ .ACCMODE = .RDONLY, .CLOEXEC = true }, 0);
}

/// Inodes are only unique within a device; follow aliases so hard links are also rejected.
pub fn sameFile(a: []const u8, b: []const u8) !bool {
    if (builtin.os.tag == .windows) {
        const af = try win.openIdentity(a);
        defer close(af);
        const bf = try win.openIdentity(b);
        defer close(bf);
        const x = try win.stamp(af);
        const y = try win.stamp(bf);
        return x.dev == y.dev and x.ino == y.ino;
    }
    const az = try posix.toPosixPath(a);
    const bz = try posix.toPosixPath(b);
    if (builtin.target.os.tag == .linux) {
        const linux = std.os.linux;
        var ast = std.mem.zeroes(linux.Statx);
        var bst = std.mem.zeroes(linux.Statx);
        if (linux.errno(linux.statx(linux.AT.FDCWD, &az, 0, .{ .INO = true }, &ast)) != .SUCCESS or
            linux.errno(linux.statx(linux.AT.FDCWD, &bz, 0, .{ .INO = true }, &bst)) != .SUCCESS)
            return error.StatFailed;
        return ast.ino == bst.ino and ast.dev_major == bst.dev_major and ast.dev_minor == bst.dev_minor;
    }
    var ast: posix.system.Stat = undefined;
    var bst: posix.system.Stat = undefined;
    if (posix.errno(posix.system.stat(&az, &ast)) != .SUCCESS or
        posix.errno(posix.system.stat(&bz, &bst)) != .SUCCESS) return error.StatFailed;
    return ast.ino == bst.ino and ast.dev == bst.dev;
}

/// The device the file open at `fd`, or at `path` (a file, or the directory a new file would go in), is on: files on
/// one device can be range-copied between in the kernel. Null when it cannot be told, or off Linux.
pub fn deviceOf(fd: ?fd_t, path: []const u8) ?u64 {
    if (builtin.os.tag != .linux) return null;
    const linux = std.os.linux;
    var st = std.mem.zeroes(linux.Statx);
    const rc = if (fd) |f| linux.statx(f, "", linux.AT.EMPTY_PATH, .{}, &st) else blk: {
        const dir = std.fs.path.dirname(path) orelse ".";
        const dir_z = posix.toPosixPath(dir) catch return null;
        break :blk linux.statx(linux.AT.FDCWD, &dir_z, 0, .{}, &st);
    };
    if (linux.errno(rc) != .SUCCESS) return null;
    return @as(u64, st.dev_major) << 32 | st.dev_minor;
}

/// Create or truncate `path` for writing, mode 0644.
pub fn createFile(path: []const u8) !fd_t {
    if (builtin.os.tag == .windows) return win.open(path, 0x40000000, 2);
    return posix.openat(posix.AT.FDCWD, path, .{ .ACCMODE = .WRONLY, .CREAT = true, .TRUNC = true, .CLOEXEC = true }, 0o644);
}

/// Create `path` for writing, mode 0644, failing with `error.PathAlreadyExists` if anything is there.
pub fn createNewFile(path: []const u8) !fd_t {
    return createNewFileMode(path, 0o644);
}

/// Create `path` for writing with `mode` (masked by umask), failing with `error.PathAlreadyExists` if present.
pub fn createNewFileMode(path: []const u8, mode: u32) !fd_t {
    if (builtin.os.tag == .windows) return win.open(path, 0x40000000, 1);
    const flags: posix.O = .{ .ACCMODE = .WRONLY, .CREAT = true, .EXCL = true, .CLOEXEC = true };
    return posix.openat(posix.AT.FDCWD, path, flags, @intCast(mode));
}

/// Whether what is written to this file takes memory and no disk, as in a tmpfs. Only Linux says so.
pub fn isInMemory(fd: fd_t) bool {
    if (builtin.os.tag != .linux) return false;
    // A `struct statfs`, with room to spare. It begins with the file system's magic number, one word long.
    var about: [32]usize = @splat(0);
    if (std.os.linux.errno(std.os.linux.syscall2(.fstatfs, @intCast(fd), @intFromPtr(&about))) != .SUCCESS) return false;
    const tmpfs, const ramfs = .{ 0x01021994, 0x858458f6 };
    return about[0] == tmpfs or about[0] == ramfs;
}

/// Rename `from` to `to`, replacing what `to` names.
pub fn rename(from: []const u8, to: []const u8) error{ NameTooLong, RenameFailed }!void {
    if (builtin.os.tag == .windows) {
        const a = win.path(from) catch return error.RenameFailed;
        defer std.heap.page_allocator.free(a);
        const b = win.path(to) catch return error.RenameFailed;
        defer std.heap.page_allocator.free(b);
        if (!win.MoveFileExW(a.ptr, b.ptr, 1).toBool()) return error.RenameFailed;
        return;
    }
    const from_z = posix.toPosixPath(from) catch return error.NameTooLong;
    const to_z = posix.toPosixPath(to) catch return error.NameTooLong;
    if (posix.errno(posix.system.renameat(posix.AT.FDCWD, &from_z, posix.AT.FDCWD, &to_z)) != .SUCCESS) {
        return error.RenameFailed;
    }
}

/// Swap what `a` and `b` name, atomically (`renameat2(RENAME_EXCHANGE)`). `error.NotFound` when either is missing;
/// `error.Unsupported` where the filesystem or the kernel cannot exchange (then nothing moved).
pub fn exchange(a: []const u8, b: []const u8) error{ NameTooLong, NotFound, Unsupported, NoSpaceLeft, InputOutput, RenameFailed }!void {
    if (builtin.os.tag != .linux) return error.Unsupported;
    const linux = std.os.linux;
    const a_z = posix.toPosixPath(a) catch return error.NameTooLong;
    const b_z = posix.toPosixPath(b) catch return error.NameTooLong;
    return switch (linux.errno(linux.renameat2(posix.AT.FDCWD, &a_z, posix.AT.FDCWD, &b_z, .{ .EXCHANGE = true }))) {
        .SUCCESS => {},
        .NOENT => error.NotFound,
        .INVAL, .NOSYS, .OPNOTSUPP => error.Unsupported,
        .NOSPC, .DQUOT => error.NoSpaceLeft,
        .IO => error.InputOutput,
        else => error.RenameFailed,
    };
}

/// Best-effort unlink.
pub fn removeFile(path: []const u8) void {
    if (builtin.os.tag == .windows) {
        const wide = win.path(path) catch return;
        defer std.heap.page_allocator.free(wide);
        _ = win.DeleteFileW(wide.ptr);
        return;
    }
    const path_z = posix.toPosixPath(path) catch return;
    _ = posix.system.unlink(&path_z);
}

/// Size of the regular file open at `fd`, or `error.NotAFile` for anything else. Its offset stays where it is: standard
/// output may be a file that others have written to before. Linux asks `statx` (std's libc layer has no `fstat` there),
/// and goes to the end and back only where that fails; elsewhere `fstat` says both, since Darwin's `mmap` answers a
/// directory with EINVAL, which `std.posix.mmap` treats as unreachable.
pub fn fileSize(fd: fd_t) !usize {
    if (builtin.target.os.tag == .windows) {
        const st = try win.info(fd);
        if (st.attributes & 0x10 != 0) return error.NotAFile;
        return @intCast((@as(u64, st.size_high) << 32) | st.size_low);
    }
    if (builtin.target.os.tag == .linux) {
        // A directory "seeks" fine and then fails to map with a confusing error; a FIFO has no size at all.
        const linux = std.os.linux;
        var st = std.mem.zeroes(linux.Statx);
        if (linux.errno(linux.statx(fd, "", linux.AT.EMPTY_PATH, .{ .TYPE = true, .SIZE = true }, &st)) == .SUCCESS) {
            if (!linux.S.ISREG(st.mode)) return error.NotAFile;
            if (st.mask.SIZE) return std.math.cast(usize, st.size) orelse error.FileTooBig;
        }
    }
    if (builtin.target.os.tag != .linux) {
        var st: posix.system.Stat = undefined;
        if (posix.errno(posix.system.fstat(fd, &st)) != .SUCCESS) return error.StatFailed;
        if (!posix.S.ISREG(st.mode)) return error.NotAFile;
        return @intCast(st.size);
    }
    const place = posix.system.lseek(fd, 0, posix.SEEK.CUR);
    if (posix.errno(place) != .SUCCESS) return error.SeekFailed;
    const end = posix.system.lseek(fd, 0, posix.SEEK.END);
    if (posix.errno(end) != .SUCCESS) return error.SeekFailed;
    if (posix.errno(posix.system.lseek(fd, place, posix.SEEK.SET)) != .SUCCESS) return error.SeekFailed;
    return @intCast(end);
}

/// Whether `fd` is a regular file (not a pipe, socket or device): what a range copy can write to.
pub fn isRegular(fd: fd_t) bool {
    if (builtin.os.tag == .windows) return false;
    if (builtin.os.tag == .linux) {
        const linux = std.os.linux;
        var st = std.mem.zeroes(linux.Statx);
        return linux.errno(linux.statx(fd, "", linux.AT.EMPTY_PATH, .{ .TYPE = true }, &st)) == .SUCCESS and
            linux.S.ISREG(st.mode);
    }
    var st: posix.system.Stat = undefined;
    return posix.errno(posix.system.fstat(fd, &st)) == .SUCCESS and posix.S.ISREG(st.mode);
}

/// Whether the filesystem holding `in_fd` and `out_fd` shares blocks between files (btrfs, XFS with reflink, ZFS
/// block cloning, an NFS 4.2 or SMB server that clones): clones the input's first block into `out_fd`, which must
/// be empty and zpq's own, then empties it again. A range copy pays only where this holds; elsewhere it is a serial
/// copy through the page cache that read-ahead and plain writes beat.
pub fn sharesBlocks(in_fd: fd_t, out_fd: fd_t) error{TruncateFailed}!bool {
    if (builtin.os.tag != .linux) return false;
    const linux = std.os.linux;
    const size = fileSize(in_fd) catch return false;
    // linux/fs.h: struct file_clone_range, FICLONERANGE = _IOW(0x94, 13, struct file_clone_range).
    const Range = extern struct { src_fd: i64, src_offset: u64, src_length: u64, dest_offset: u64 };
    // A whole block, or the whole of a smaller file, which a clone may take since it ends at end of file.
    var range: Range = .{ .src_fd = in_fd, .src_offset = 0, .src_length = @min(size, 4096), .dest_offset = 0 };
    const cloned = linux.errno(linux.ioctl(out_fd, 0x4020940D, @intFromPtr(&range))) == .SUCCESS;
    // The cloned block must not outlast the probe: a shorter output would end in it.
    if (cloned and posix.errno(posix.system.ftruncate(out_fd, 0)) != .SUCCESS) return error.TruncateFailed;
    return cloned;
}

pub const CopyRangeError = error{ Unsupported, WriteFailed, NoSpaceLeft, InputOutput };

/// Append up to `len` bytes of `in_fd`, read from `in_offset`, at `out_fd`'s file position, in the kernel
/// (`copy_file_range`: a reflink filesystem shares the blocks it can; another copies them without user space).
/// Returns the bytes copied, possibly fewer than asked and 0 at the input's end. `error.Unsupported` when the kernel
/// will not range-copy between these files (another filesystem, a filesystem without it, a kernel before 4.5, not
/// Linux): nothing was copied, and the caller writes the bytes itself.
pub fn copyFileRange(in_fd: fd_t, in_offset: u64, out_fd: fd_t, len: usize) CopyRangeError!usize {
    if (builtin.os.tag != .linux) return error.Unsupported;
    const linux = std.os.linux;
    var off: linux.off_t = std.math.cast(linux.off_t, in_offset) orelse return error.Unsupported;
    while (true) {
        // The output offset is the file position, which plain writes before and after this one share.
        const rc = linux.copy_file_range(in_fd, &off, out_fd, null, len, 0);
        switch (linux.errno(rc)) {
            .SUCCESS => return rc,
            .INTR => continue,
            .XDEV, .OPNOTSUPP, .INVAL, .NOSYS, .BADF, .PERM, .TXTBSY, .OVERFLOW, .ISDIR => return error.Unsupported,
            .NOSPC, .DQUOT => return error.NoSpaceLeft,
            .IO => return error.InputOutput,
            else => return error.WriteFailed,
        }
    }
}

/// Empty the regular file open at `fd` and write from its start again: a write run again into its unpublished output.
pub fn truncateToStart(fd: fd_t) error{ TruncateFailed, SeekFailed }!void {
    if (builtin.os.tag == .windows) {
        const api = struct {
            extern "kernel32" fn SetFilePointerEx(fd_t, i64, ?*i64, u32) callconv(.winapi) std.os.windows.BOOL;
            extern "kernel32" fn SetEndOfFile(fd_t) callconv(.winapi) std.os.windows.BOOL;
        };
        if (!api.SetFilePointerEx(fd, 0, null, 0).toBool()) return error.SeekFailed;
        if (!api.SetEndOfFile(fd).toBool()) return error.TruncateFailed;
        return;
    }
    if (posix.errno(posix.system.ftruncate(fd, 0)) != .SUCCESS) return error.TruncateFailed;
    if (posix.errno(posix.system.lseek(fd, 0, posix.SEEK.SET)) != .SUCCESS) return error.SeekFailed;
}

pub fn writeAll(fd: fd_t, bytes: []const u8) error{ WriteFailed, BrokenPipe, NoSpaceLeft }!void {
    if (builtin.os.tag == .windows) {
        var at: usize = 0;
        while (at < bytes.len) {
            var n: u32 = 0;
            if (!win.WriteFile(fd, bytes[at..].ptr, @intCast(@min(bytes.len - at, std.math.maxInt(u32))), &n, null).toBool()) {
                return switch (win.GetLastError()) {
                    109, 232 => error.BrokenPipe,
                    112, 39 => error.NoSpaceLeft,
                    else => error.WriteFailed,
                };
            }
            if (n == 0) return error.WriteFailed;
            at += n;
        }
        return;
    }
    var i: usize = 0;
    while (i < bytes.len) {
        const rc = posix.system.write(fd, bytes[i..].ptr, bytes.len - i);
        switch (posix.errno(rc)) {
            .SUCCESS => {},
            .INTR => continue,
            .PIPE => return error.BrokenPipe,
            .NOSPC, .DQUOT => return error.NoSpaceLeft,
            else => return error.WriteFailed,
        }
        const n: usize = @intCast(rc);
        if (n == 0) return error.WriteFailed;
        i += n;
    }
}

/// Write ordered buffers without joining them. A bounded vector stays below Linux and Darwin's IOV_MAX; short
/// writes may stop inside a buffer, so advance both the vector index and its first remaining base before retrying.
pub fn writeSegments(fd: fd_t, segments: []const []const u8) error{ WriteFailed, BrokenPipe, NoSpaceLeft }!void {
    if (builtin.os.tag == .windows) {
        for (segments) |segment| try writeAll(fd, segment);
        return;
    }
    var at: usize = 0;
    while (at < segments.len) {
        var vectors: [64]posix.iovec_const = undefined;
        var n: usize = 0;
        while (at < segments.len and n < vectors.len) : (at += 1) {
            const bytes = segments[at];
            if (bytes.len == 0) continue;
            vectors[n] = .{ .base = bytes.ptr, .len = bytes.len };
            n += 1;
        }
        var first: usize = 0;
        while (first < n) {
            const rc = posix.system.writev(fd, vectors[first..n].ptr, @intCast(n - first));
            switch (posix.errno(rc)) {
                .SUCCESS => {},
                .INTR => continue,
                .PIPE => return error.BrokenPipe,
                .NOSPC, .DQUOT => return error.NoSpaceLeft,
                else => return error.WriteFailed,
            }
            var written: usize = @intCast(rc);
            if (written == 0) return error.WriteFailed;
            while (written >= vectors[first].len) {
                written -= vectors[first].len;
                first += 1;
                if (first == n) break;
            }
            if (first != n) {
                vectors[first].base += written;
                vectors[first].len -= written;
            }
        }
    }
}

/// Read on from `fd`'s position: how many bytes, and 0 at the end.
pub fn read(fd: fd_t, buf: []u8) !usize {
    if (builtin.os.tag != .windows) return posix.read(fd, buf);
    var n: u32 = 0;
    if (!win.ReadFile(fd, buf.ptr, @intCast(@min(buf.len, std.math.maxInt(u32))), &n, null).toBool()) return error.ReadFailed;
    return n;
}

/// Read a whole file into an `allocator`-owned buffer. A missing file is `error.FileNotFound`, which fixture-reading
/// tests turn into a skip.
pub fn readFile(allocator: std.mem.Allocator, path: []const u8) ![]u8 {
    if (builtin.os.tag == .windows) {
        const fd = try openRead(path);
        defer close(fd);
        const buf = try allocator.alloc(u8, try fileSize(fd));
        errdefer allocator.free(buf);
        var off: usize = 0;
        while (off < buf.len) {
            const n = try read(fd, buf[off..]);
            if (n == 0) return error.ShortRead;
            off += n;
        }
        return buf;
    }
    // Without blocking, as `mapFile` opens: a FIFO waited for a writer forever (`zpq schema`, `zpq conform`), and
    // `fileSize` refuses it. A regular file's reads ignore the flag.
    const fd = try posix.openat(posix.AT.FDCWD, path, .{ .ACCMODE = .RDONLY, .CLOEXEC = true, .NONBLOCK = true }, 0);
    defer close(fd);
    const size = try fileSize(fd);
    const buf = try allocator.alloc(u8, size);
    errdefer allocator.free(buf);
    var off: usize = 0;
    while (off < size) {
        const n = try posix.read(fd, buf[off..]);
        if (n == 0) return error.ShortRead;
        off += n;
    }
    return buf;
}

/// A read-only private mapping of a whole file.
pub const Mapped = struct {
    bytes: []align(std.heap.page_size_min) const u8,
    /// Its entry in `guard`, when one was free.
    slot: ?usize = null,
    /// Open for as long as the mapping, so `intact` asks the file that is mapped, whatever the path names by then.
    /// Null when the process's descriptors ran short (`fdsShort`): closed once mapped, as the mapping needs none.
    /// On Windows opened with `FILE_FLAG_OVERLAPPED`, so plain `local_fs.read` must not be used on it.
    fd: ?fd_t,
    /// The file as it was mapped.
    stamp: Stamp,

    pub fn unmap(self: Mapped) void {
        if (builtin.os.tag == .windows) {
            _ = win.UnmapViewOfFile(self.bytes.ptr);
            if (self.fd) |fd| close(fd);
            return;
        }
        if (self.slot) |i| guard.leave(i);
        posix.munmap(self.bytes);
        if (self.fd) |fd| close(fd);
    }

    /// `error.InputChanged` once the file mapped (at `path`) changed under it: a read went past its end, or it has
    /// another size or mtime now. A cut inside the last page raises no fault (Linux serves zeros to the page's end),
    /// so only the size says so, and a rewrite in place only the mtime. macOS raises no fault for any cut: a mapping
    /// goes on serving the bytes it mapped, past the new end too, so there only the size and mtime say so. Another
    /// file renamed over the path is no change to this one, which the query goes on reading whole. Without a
    /// descriptor the file is found by its path, and one that is not there by its device and inode was replaced: not
    /// asked, as it cannot be.
    pub fn intact(self: Mapped, path: []const u8) error{InputChanged}!void {
        if (builtin.os.tag == .windows) {
            const now = if (self.fd) |fd| fdStamp(fd) catch return error.InputChanged else pathStamp(path) catch return;
            if (now.dev != self.stamp.dev or now.ino != self.stamp.ino) return;
            if (!std.meta.eql(now, self.stamp)) return error.InputChanged;
            return;
        }
        if (self.slot) |i| if (guard.faulted[i].load(.acquire)) return error.InputChanged;
        const now = if (self.fd) |fd| fdStamp(fd) catch return error.InputChanged else pathStamp(path) catch return;
        if (now.dev != self.stamp.dev or now.ino != self.stamp.ino) return;
        if (!std.meta.eql(now, self.stamp)) return error.InputChanged;
    }
};

/// Mappings left for the process exit to take, until `releaseLeft`. Only the
/// thread that runs the query adds to it.
var left: std.ArrayList([]align(std.heap.page_size_min) const u8) = .empty;

/// Drop the pages of the mappings left for the exit, from several threads, once the answer is out. The exit would
/// otherwise unmap them on one thread, page by page, before the process is gone: 37 ms for a fully read 937 MiB file.
/// MADV_DONTNEED over disjoint ranges runs in parallel (about 3 ms over 16 threads for that file); munmap does not, as
/// it holds the address-space lock for writing. The mappings stay, and a later read faults the file's bytes in again.
/// Linux only: elsewhere the exit takes them as before.
pub fn releaseLeft() void {
    releaseLeftOver(64 << 20);
}

fn releaseLeftOver(min_bytes: usize) void {
    defer {
        left.deinit(std.heap.page_allocator);
        left = .empty;
    }
    if (builtin.target.os.tag != .linux) return;
    const slice_len = 32 << 20;
    var total: usize = 0;
    var slices: usize = 0;
    for (left.items) |b| {
        total += b.len;
        slices += (b.len + slice_len - 1) / slice_len;
    }
    // What the exit would tear down is what is mapped in, not what is mapped: a query that touched little of a large
    // glob leaves next to nothing, and starting helpers would cost more than they save.
    const mapped_in = @min(total, if (statmPages(2)) |pages| pages * std.heap.pageSize() else |_| total);
    if (total == 0 or mapped_in < min_bytes) return;
    const Release = struct {
        maps: []const []align(std.heap.page_size_min) const u8,
        next: std.atomic.Value(usize) = .init(0),

        /// Claims slice `k` of every mapping in turn until none is left.
        fn run(r: *@This()) void {
            while (true) {
                var k = r.next.fetchAdd(1, .monotonic);
                const m = for (r.maps) |b| {
                    const n = (b.len + slice_len - 1) / slice_len;
                    if (k < n) break b;
                    k -= n;
                } else return;
                const off = k * slice_len;
                const len = @min(slice_len, m.len - off);
                _ = std.os.linux.madvise(@constCast(m.ptr + off), len, std.os.linux.MADV.DONTNEED);
            }
        }
    };
    var r: Release = .{ .maps = left.items };
    var helpers: [15]?std.Thread = @splat(null);
    const cpus = std.Thread.getCpuCount() catch 1;
    const want = @min(helpers.len, @min(@min(slices, cpus), mapped_in / (64 << 20)) -| 1);
    for (helpers[0..want]) |*h| h.* = std.Thread.spawn(.{ .stack_size = 1 << 20 }, Release.run, .{&r}) catch null;
    Release.run(&r);
    for (helpers[0..want]) |h| if (h) |t| t.join();
}

/// Field `i` of `/proc/self/statm`, in pages: 1 is what the process has mapped in, 2 the part of it backed by files
/// and shared memory. Read directly: `readFile` refuses it, as it is no regular file.
fn statmPages(i: usize) !usize {
    const fd = try openRead("/proc/self/statm");
    defer close(fd);
    var buf: [256]u8 = undefined;
    const n = try posix.read(fd, &buf);
    var it = std.mem.tokenizeScalar(u8, buf[0..n], ' ');
    for (0..i) |_| _ = it.next();
    return std.fmt.parseInt(usize, it.next() orelse return error.BadStatm, 10);
}

/// Raise the process's soft limit on open files to its hard limit: each mapped input holds a descriptor while it is
/// queried (`Mapped.fd`), and a glob of local files would otherwise run short past the soft limit (256 on macOS,
/// often 1024 elsewhere). For the CLI and the Lambda, whose processes they are, before they start a thread; libzpq
/// leaves its host's limits alone.
pub fn raiseOpenFileLimit() void {
    if (builtin.os.tag == .windows) return;
    if (posix.rlimit_resource == void) return;
    var lim = posix.getrlimit(.NOFILE) catch return;
    // macOS refuses a soft limit past OPEN_MAX, whatever the hard limit says.
    const most = if (builtin.target.os.tag.isDarwin()) @min(lim.max, 10240) else lim.max;
    if (lim.cur < most) {
        lim.cur = most;
        posix.setrlimit(.NOFILE, lim) catch {};
    }
    if (builtin.os.tag == .linux) enlargeHandleTable(@min(lim.cur, handles_ahead));
}

/// Linux keeps the open files of a process in a table that it doubles at 64, 128, 256 ... of them. With several threads
/// each time waits for all processors, 10 to 20 ms, and before the first thread this many take 2 us and 32 KB.
const handles_ahead = 4096;

/// Have room for `n` open files: a number as high as that is given out once. If it can't be, the table grows later.
fn enlargeHandleTable(n: posix.rlim_t) void {
    const fd = posix.system.fcntl(posix.STDIN_FILENO, posix.F.DUPFD_CLOEXEC, @as(c_int, @intCast(n -| 1)));
    if (posix.errno(fd) == .SUCCESS) close(@intCast(fd));
}

/// Whether `fd`, just opened, shows the process past half its soft limit on descriptors: an open takes the lowest
/// free number, so every one below it is in use. A mapping then gives its own back, as one did before mappings held
/// them, and the other half stays for sockets, the reader and the host.
fn fdsShort(fd: fd_t) bool {
    if (posix.rlimit_resource == void) return false;
    const lim = posix.getrlimit(.NOFILE) catch return false;
    return @as(u64, @intCast(fd)) >= lim.cur / 2;
}

/// Which file this is (device and inode), and the size and mtime a truncation or a rewrite in place changes.
pub const Stamp = struct {
    dev: u64,
    ino: u64,
    size: u64,
    mtime_sec: i64,
    mtime_nsec: u32,
};

pub fn fdStamp(fd: fd_t) !Stamp {
    if (builtin.target.os.tag == .windows) return win.stamp(fd);
    if (builtin.target.os.tag == .linux) return statxStamp(fd, "", std.os.linux.AT.EMPTY_PATH);
    var st: posix.system.Stat = undefined;
    if (posix.errno(posix.system.fstat(fd, &st)) != .SUCCESS) return error.StatFailed;
    return statStamp(st);
}

/// `fdStamp` for the file `path` names now.
pub fn pathStamp(path: []const u8) !Stamp {
    if (builtin.os.tag == .windows) {
        const fd = try openRead(path);
        defer close(fd);
        return fdStamp(fd);
    }
    var path_z: [std.fs.max_path_bytes:0]u8 = undefined;
    if (path.len >= path_z.len) return error.NameTooLong;
    @memcpy(path_z[0..path.len], path);
    path_z[path.len] = 0;
    if (builtin.target.os.tag == .linux) return statxStamp(posix.AT.FDCWD, path_z[0..path.len :0], 0);
    var st: posix.system.Stat = undefined;
    if (posix.errno(posix.system.stat(path_z[0..path.len :0], &st)) != .SUCCESS) return error.StatFailed;
    return statStamp(st);
}

fn statxStamp(dirfd: fd_t, path: [*:0]const u8, flags: u32) !Stamp {
    const linux = std.os.linux;
    var st = std.mem.zeroes(linux.Statx);
    const mask: linux.STATX = .{ .INO = true, .SIZE = true, .MTIME = true };
    if (linux.errno(linux.statx(dirfd, path, flags, mask, &st)) != .SUCCESS) return error.StatFailed;
    return .{
        .dev = (@as(u64, st.dev_major) << 32) | st.dev_minor,
        .ino = st.ino,
        .size = st.size,
        .mtime_sec = st.mtime.sec,
        .mtime_nsec = st.mtime.nsec,
    };
}

fn statStamp(st: posix.system.Stat) Stamp {
    const m = st.mtime();
    return .{
        .dev = @bitCast(@as(i64, st.dev)),
        .ino = st.ino,
        .size = @intCast(st.size),
        .mtime_sec = @intCast(m.sec),
        .mtime_nsec = @intCast(m.nsec),
    };
}

/// Open `path` with `FILE_FLAG_OVERLAPPED` so workers can issue concurrent positional `ReadFile` calls without
/// serializing on the synchronous file-object lock.
pub fn openReadOverlapped(path: []const u8) !fd_t {
    if (std.mem.indexOfScalar(u8, path, 0) != null) return error.FileNotFound;
    if (comptime builtin.os.tag != .windows) return openRead(path);
    return win.openFlags(path, 0x80000000, 3, 0x40000080);
}

pub fn createWinEvent() !fd_t {
    if (comptime builtin.os.tag != .windows) unreachable;
    return win.CreateEventW(null, .TRUE, .FALSE, null) orelse error.OpenFailed;
}

/// Positional read on an overlapped Windows handle. Returns `error.ShortRead` if the file ended early.
pub fn preadWindows(fd: fd_t, buf: []u8, offset: u64, event: fd_t) !void {
    if (comptime builtin.os.tag != .windows) unreachable;
    var done: usize = 0;
    while (done < buf.len) {
        const off = offset + done;
        var ov: win.Overlapped = .{
            .internal = 0,
            .internal_high = 0,
            .offset = @truncate(off),
            .offset_high = @truncate(off >> 32),
            .event = event,
        };
        const want: u32 = @intCast(@min(buf.len - done, 1 << 28));
        var n: u32 = 0;
        if (!win.ReadFile(fd, buf[done..].ptr, want, &n, &ov).toBool()) {
            const err = win.GetLastError();
            if (err == 38) return error.ShortRead; // ERROR_HANDLE_EOF
            if (err != 997) return error.ReadFailed;
            if (!win.GetOverlappedResult(fd, &ov, &n, .TRUE).toBool())
                return if (win.GetLastError() == 38) error.ShortRead else error.ReadFailed;
        }
        if (n == 0) return error.ShortRead;
        done += n;
    }
}

/// Opens `path` without blocking (a FIFO would wait for a writer forever), checks it is a regular file, and maps it.
pub fn mapFile(path: []const u8) !Mapped {
    // A request in JSON can hold such a name, but no file has it, and std ends the process for it.
    if (std.mem.indexOfScalar(u8, path, 0) != null) return error.FileNotFound;
    if (builtin.os.tag == .windows) {
        const fd = try openReadOverlapped(path);
        errdefer close(fd);
        const size = try fileSize(fd);
        if (size == 0) return error.EmptyFile;
        const stamp = try fdStamp(fd);
        if (stamp.size != size) return error.InputChanged;
        const mapping = win.CreateFileMappingW(fd, null, 2, 0, 0, null) orelse return error.MapFailed;
        defer std.os.windows.CloseHandle(mapping);
        const raw = win.MapViewOfFile(mapping, 4, 0, 0, size) orelse return error.MapFailed;
        const ptr: [*]align(std.heap.page_size_min) const u8 = @ptrCast(@alignCast(raw));
        return .{ .bytes = ptr[0..size], .fd = fd, .stamp = stamp };
    }
    const fd = try posix.openat(posix.AT.FDCWD, path, .{ .ACCMODE = .RDONLY, .CLOEXEC = true, .NONBLOCK = true }, 0);
    errdefer close(fd);
    const size = try fileSize(fd);
    if (size == 0) return error.EmptyFile;
    // Non-blocking for the open alone: io_uring reads through a non-blocking file answer EAGAIN instead of waiting.
    const flags = posix.system.fcntl(fd, posix.F.GETFL, @as(c_int, 0));
    if (posix.errno(flags) != .SUCCESS) return error.OpenFailed;
    const nonblock: c_int = @intCast(@as(u32, @bitCast(posix.O{ .NONBLOCK = true })));
    const blocking: c_int = @as(c_int, @intCast(flags)) & ~nonblock;
    if (posix.errno(posix.system.fcntl(fd, posix.F.SETFL, blocking)) != .SUCCESS) return error.OpenFailed;
    const stamp = try fdStamp(fd);
    // Sized by the stamp's own word so the two agree; a file growing between them maps what was asked.
    if (stamp.size != size) return error.InputChanged;
    const bytes = try posix.mmap(null, size, .{ .READ = true }, .{ .TYPE = .PRIVATE }, fd, 0);
    const held: ?fd_t = if (fdsShort(fd)) null else fd;
    if (held == null) close(fd);
    return .{ .bytes = bytes, .slot = guard.enter(bytes), .fd = held, .stamp = stamp };
}

/// A file mapped while another process truncates it raises SIGBUS on the first touch of a page past its new end,
/// which killed the process (a libzpq host with it). Mappings register here; the handler marks the one with the
/// faulting address, maps a zero page there, and returns, so the read sees zeros and `Mapped.intact` refuses the
/// answer. A fault anywhere else goes to the handler that was installed before, or kills the process as it did.
/// The handler is in place only while some mapping is: the first one installs it and the last one out puts back
/// the handler before it, unless the host has installed its own since (a libzpq host gets its SIGBUS back once
/// its queries are done). The table is lock-free: the handler reads it from any thread at any moment.
const guard = struct {
    const slots = 512;
    var starts: [slots]std.atomic.Value(usize) = @splat(.init(0));
    var lens: [slots]std.atomic.Value(usize) = @splat(.init(0));
    var faulted: [slots]std.atomic.Value(bool) = @splat(.init(false));
    /// Guards `count` and the install: mappings come and go from any thread.
    var busy: std.atomic.Value(bool) = .init(false);
    var count: usize = 0;
    var prev: posix.Sigaction = undefined;

    fn lock() void {
        while (busy.swap(true, .acquire)) std.atomic.spinLoopHint();
    }

    fn unlock() void {
        busy.store(false, .release);
    }

    fn enter(bytes: []const u8) ?usize {
        if (posix.Sigaction == void) return null;
        for (0..slots) |i| {
            if (lens[i].cmpxchgStrong(0, std.math.maxInt(usize), .acq_rel, .monotonic) != null) continue;
            lock();
            if (count == 0) {
                const act: posix.Sigaction = .{
                    .handler = .{ .sigaction = onBus },
                    .mask = posix.sigemptyset(),
                    .flags = posix.SA.SIGINFO | posix.SA.ONSTACK,
                };
                posix.sigaction(.BUS, &act, &prev);
            }
            count += 1;
            unlock();
            faulted[i].store(false, .release);
            starts[i].store(@intFromPtr(bytes.ptr), .release);
            lens[i].store(bytes.len, .release);
            return i;
        }
        return null;
    }

    fn leave(i: usize) void {
        starts[i].store(0, .release);
        lens[i].store(0, .release);
        lock();
        defer unlock();
        count -= 1;
        if (count != 0) return;
        var cur: posix.Sigaction = undefined;
        posix.sigaction(.BUS, null, &cur);
        if (cur.flags & posix.SA.SIGINFO == 0) return;
        if (cur.handler.sigaction) |f| if (f == &onBus) posix.sigaction(.BUS, &prev, null);
    }

    fn onBus(sig: posix.SIG, info: *const posix.siginfo_t, ctx: ?*anyopaque) callconv(.c) void {
        const addr = faultAddress(info);
        for (0..slots) |i| {
            const start = starts[i].load(.acquire);
            const len = lens[i].load(.acquire);
            if (start == 0 or len == std.math.maxInt(usize) or addr < start or addr - start >= len) continue;
            const page = std.heap.pageSize();
            const at = addr & ~(page - 1);
            // Before the zeros are there: whoever reads them finds it said.
            faulted[i].store(true, .release);
            const r = posix.system.mmap(
                @ptrFromInt(at),
                page,
                .{ .READ = true },
                .{ .TYPE = .PRIVATE, .ANONYMOUS = true, .FIXED = true },
                -1,
                0,
            );
            // libc answers a pointer (MAP_FAILED is all ones), the raw syscall an errno-coded word.
            const failed = if (@typeInfo(@TypeOf(r)) == .pointer)
                @intFromPtr(r) == std.math.maxInt(usize)
            else
                posix.errno(r) != .SUCCESS;
            if (failed) break;
            return;
        }
        // Not ours: as the handler before would have it.
        if (prev.flags & posix.SA.SIGINFO != 0) {
            if (prev.handler.sigaction) |f| return f(sig, info, ctx);
        } else if (prev.handler.handler) |f| {
            if (f != posix.SIG.DFL and f != posix.SIG.IGN) return f(sig);
        }
        posix.sigaction(.BUS, &prev, null);
    }

    fn faultAddress(info: *const posix.siginfo_t) usize {
        if (@hasField(posix.siginfo_t, "fields")) return @intFromPtr(info.fields.sigfault.addr);
        return @intFromPtr(info.addr);
    }
};

/// Names of the entries in `dir_path` that are regular files, symlinks, or of unknown type (a filesystem that does
/// not report types), in directory order. Names are `arena`-owned.
pub fn listFiles(arena: std.mem.Allocator, io: std.Io, dir_path: []const u8) ![]const []const u8 {
    var out: std.ArrayList([]const u8) = .empty;
    if (builtin.target.os.tag == .linux) {
        const linux = std.os.linux;
        const fd = try posix.openat(posix.AT.FDCWD, dir_path, .{ .ACCMODE = .RDONLY, .DIRECTORY = true, .CLOEXEC = true }, 0);
        defer close(fd);
        var buf: [8192]u8 align(8) = undefined;
        while (true) {
            const n = linux.getdents64(fd, &buf, buf.len);
            if (linux.errno(n) != .SUCCESS) return error.GetdentsFailed;
            if (n == 0) break;
            var off: usize = 0;
            while (off < n) {
                const entry: *const linux.dirent64 = @ptrCast(@alignCast(&buf[off]));
                off += entry.reclen;
                if (entry.type != linux.DT.REG and entry.type != linux.DT.LNK and entry.type != linux.DT.UNKNOWN) continue;
                const name_ptr: [*:0]const u8 = @ptrCast(&entry.name);
                try out.append(arena, try arena.dupe(u8, std.mem.sliceTo(name_ptr, 0)));
            }
        }
    } else {
        var dir = try std.Io.Dir.cwd().openDir(io, dir_path, .{ .iterate = true });
        defer dir.close(io);
        var it = dir.iterate();
        while (try it.next(io)) |entry| switch (entry.kind) {
            .file, .sym_link, .unknown => try out.append(arena, try arena.dupe(u8, entry.name)),
            else => {},
        };
    }
    return out.items;
}

const testing = std.testing;

test "createFile / writeAll / readFile / mapFile / listFiles round-trip" {
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const dir_path = try std.fmt.allocPrint(arena, "{s}", .{tmp.path});
    const file_path = try std.fs.path.join(arena, &.{ dir_path, "a.bin" });

    const fd = try createFile(file_path);
    try writeAll(fd, "hello, ");
    try writeAll(fd, "local fs");
    close(fd);

    const bytes = try readFile(testing.allocator, file_path);
    defer testing.allocator.free(bytes);
    try testing.expectEqualStrings("hello, local fs", bytes);

    const m = try mapFile(file_path);
    defer m.unmap();
    try testing.expectEqualStrings("hello, local fs", m.bytes);

    try tmp.dir.createDirPath(testing.io, "sub");
    const names = try listFiles(arena, testing.io, dir_path);
    try testing.expectEqual(@as(usize, 1), names.len);
    try testing.expectEqualStrings("a.bin", names[0]);

    removeFile(file_path);
    try testing.expectError(error.FileNotFound, readFile(testing.allocator, file_path));
}

test "createNewFile refuses an existing path; rename replaces its target" {
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var a_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    var b_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const a = try std.fmt.bufPrint(&a_buf, "{s}/a", .{tmp.path});
    const b = try std.fmt.bufPrint(&b_buf, "{s}/b", .{tmp.path});
    var fd = try createNewFile(a);
    try writeAll(fd, "new");
    close(fd);
    try testing.expectError(error.PathAlreadyExists, createNewFile(a));
    fd = try createFile(b);
    try writeAll(fd, "old");
    close(fd);
    try rename(a, b);
    const bytes = try readFile(testing.allocator, b);
    defer testing.allocator.free(bytes);
    try testing.expectEqualStrings("new", bytes);
    try testing.expectError(error.FileNotFound, readFile(testing.allocator, a));
    try testing.expectError(error.RenameFailed, rename(a, b));
}

test "a process has room for many open files before it starts a thread" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "/proc/self/status");
    const before = try posix.getrlimit(.NOFILE);
    defer posix.setrlimit(.NOFILE, before) catch {};
    raiseOpenFileLimit();
    var buf: [4096]u8 = undefined;
    const fd = try openRead("/proc/self/status");
    defer close(fd);
    // The number was given back: the next file gets the lowest one that is free.
    try std.testing.expect(fd < handles_ahead / 2);
    const status = buf[0..try posix.read(fd, &buf)];
    const at = std.mem.indexOf(u8, status, "FDSize:") orelse return error.TestUnexpectedResult;
    var words = std.mem.tokenizeAny(u8, status[at + "FDSize:".len ..], " \t\n");
    const room = try std.fmt.parseInt(usize, words.next().?, 10);
    try std.testing.expect(room >= @min(handles_ahead, (try posix.getrlimit(.NOFILE)).cur));
}

test "mapFile rejects an empty file" {
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&buf, "{s}/empty", .{tmp.path});
    close(try createFile(path));
    try testing.expectError(error.EmptyFile, mapFile(path));
}

/// A byte of a file written as 0xab, read through its mapping past where it was cut since. Linux serves zeros (the cut
/// page's tail, or the guard's zero page over a removed one); macOS goes on serving the bytes it mapped, or zeros
/// should the page be evicted and fault. Either way `Mapped.intact` is what reports the cut.
fn expectCutByte(byte: u8) !void {
    if (builtin.target.os.tag.isDarwin() and byte == 0xab) return;
    try testing.expectEqual(@as(u8, 0), byte);
}

test "regression: a mapped file truncated under the reader reads zeros past its end and reports it changed" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "Windows does not permit truncating a mapped file");
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&buf, "{s}/shrinks", .{tmp.path});
    const page = std.heap.pageSize();
    const fd = try createFile(path);
    const data = try testing.allocator.alloc(u8, 3 * page);
    defer testing.allocator.free(data);
    @memset(data, 0xab);
    try writeAll(fd, data);
    close(fd);

    const m = try mapFile(path);
    defer m.unmap();
    try m.intact(path);
    const wfd = try posix.openat(posix.AT.FDCWD, path, .{ .ACCMODE = .WRONLY, .CLOEXEC = true }, 0);
    defer close(wfd);
    try testing.expectEqual(posix.E.SUCCESS, posix.errno(posix.system.ftruncate(wfd, @intCast(page))));
    const before: *const volatile u8 = &m.bytes[0];
    const past: *const volatile u8 = &m.bytes[2 * page + 7];
    try testing.expectEqual(@as(u8, 0xab), before.*);
    // Unguarded, this read was SIGBUS on Linux.
    try expectCutByte(past.*);
    try testing.expectError(error.InputChanged, m.intact(path));

    // A fresh mapping of the file as it now is reads whole.
    const again = try mapFile(path);
    defer again.unmap();
    try testing.expectEqual(page, again.bytes.len);
    try again.intact(path);
}

test "regression: a mapped file cut inside its last page or rewritten in place reports it changed; renamed over, not" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "Windows does not permit truncating a mapped file");
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&buf, "{s}/f", .{tmp.path});
    var nbuf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const other = try std.fmt.bufPrintSentinel(&nbuf, "{s}/g", .{tmp.path}, 0);
    var data: [1000]u8 = undefined;
    const write = struct {
        fn at(p: []const u8, bytes: []const u8) !void {
            const fd = try createFile(p);
            defer close(fd);
            try writeAll(fd, bytes);
        }
    }.at;

    // A mapping holds its descriptor, or gave it back when the process ran short of them (`fdsShort`).
    const giveBack = struct {
        fn of(m: *Mapped) void {
            close(m.fd.?);
            m.fd = null;
        }
    }.of;
    for ([_]bool{ true, false }) |held| {
        data = @splat(0xab);
        // No read crosses a page the cut removed, so no fault: the kernel serves zeros to the page's end.
        try write(path, &data);
        var cut = try mapFile(path);
        defer cut.unmap();
        if (!held) giveBack(&cut);
        const wfd = try posix.openat(posix.AT.FDCWD, path, .{ .ACCMODE = .WRONLY, .CLOEXEC = true }, 0);
        try testing.expectEqual(posix.E.SUCCESS, posix.errno(posix.system.ftruncate(wfd, 600)));
        close(wfd);
        const tail: *const volatile u8 = &cut.bytes[900];
        try expectCutByte(tail.*);
        try testing.expectError(error.InputChanged, cut.intact(path));

        // Same size, other bytes: only the mtime tells, set apart here since a fast rewrite can land in the same tick.
        try write(path, &data);
        var same = try mapFile(path);
        defer same.unmap();
        if (!held) giveBack(&same);
        try same.intact(path);
        data[0] = 0;
        try write(path, &data);
        const rfd = try posix.openat(posix.AT.FDCWD, path, .{ .ACCMODE = .RDONLY, .CLOEXEC = true }, 0);
        const times = [2]posix.timespec{ .{ .sec = 1, .nsec = 0 }, .{ .sec = 1, .nsec = 0 } };
        try testing.expectEqual(posix.E.SUCCESS, posix.errno(posix.system.futimens(rfd, &times)));
        close(rfd);
        try testing.expectError(error.InputChanged, same.intact(path));

        // Another file renamed over the path, as tools replace files: the one mapped is unchanged and still read.
        var kept = try mapFile(path);
        defer kept.unmap();
        if (!held) giveBack(&kept);
        const replacement: [1000]u8 = @splat(0xcd);
        try write(other, &replacement);
        var pbuf: [256]u8 = undefined;
        const path_z = try std.fmt.bufPrintSentinel(&pbuf, "{s}", .{path}, 0);
        try testing.expectEqual(posix.E.SUCCESS, posix.errno(posix.system.rename(other, path_z)));
        try kept.intact(path);
        try testing.expectEqualSlices(u8, &data, kept.bytes);
    }
}

test "regression: the SIGBUS handler is in place only while a mapping is, and yields to one installed since" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "SIGBUS handler");
    if (posix.Sigaction == void) return error.SkipZigTest;
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&buf, "{s}/m", .{tmp.path});
    const fd = try createFile(path);
    try writeAll(fd, "abc");
    close(fd);
    var before: posix.Sigaction = undefined;
    posix.sigaction(.BUS, null, &before);
    const m = try mapFile(path);
    var during: posix.Sigaction = undefined;
    posix.sigaction(.BUS, null, &during);
    try testing.expect(during.handler.sigaction == &guard.onBus);
    m.unmap();
    var after: posix.Sigaction = undefined;
    posix.sigaction(.BUS, null, &after);
    try testing.expect(after.handler.handler == before.handler.handler);

    const Host = struct {
        fn on(_: posix.SIG) callconv(.c) void {}
    };
    const mine: posix.Sigaction = .{ .handler = .{ .handler = Host.on }, .mask = posix.sigemptyset(), .flags = 0 };
    const n = try mapFile(path);
    posix.sigaction(.BUS, &mine, null);
    n.unmap();
    posix.sigaction(.BUS, null, &after);
    try testing.expect(after.handler.handler == mine.handler.handler);
    posix.sigaction(.BUS, &before, null);
}

test "regression: mapFile and readFile refuse a directory and a FIFO instead of misreporting or blocking" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "FIFO and directory mapping");
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const dir = try std.fmt.bufPrint(&buf, "{s}", .{tmp.path});
    try testing.expectError(error.NotAFile, mapFile(dir));
    var fbuf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const fifo = try std.fmt.bufPrintSentinel(&fbuf, "{s}/pipe", .{tmp.path}, 0);
    const linux = std.os.linux;
    const made = linux.mknodat(linux.AT.FDCWD, fifo, linux.S.IFIFO | 0o600, 0);
    try testing.expectEqual(linux.E.SUCCESS, linux.errno(made));
    try testing.expectError(error.NotAFile, mapFile(fifo));
    try testing.expectError(error.NotAFile, readFile(testing.allocator, fifo));
    try testing.expectError(error.NotAFile, readFile(testing.allocator, dir));
}

test "writeAll distinguishes a full device from a broken pipe" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "/dev/full");
    const fd = try posix.openat(posix.AT.FDCWD, "/dev/full", .{ .ACCMODE = .WRONLY }, 0);
    defer close(fd);
    try testing.expectError(error.NoSpaceLeft, writeAll(fd, "x"));
    const pipe = try std.Io.Threaded.pipe2(.{ .CLOEXEC = true });
    close(pipe[0]);
    defer close(pipe[1]);
    try testing.expectError(error.BrokenPipe, writeAll(pipe[1], "x"));
}

test "starting writeback preserves the bytes and the write position" {
    const t = std.testing;
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}/writeback", .{tmp.path});
    const fd = try createNewFile(path);
    defer close(fd);
    try writeAll(fd, "before");
    try startWriteback(fd, 0, 6);
    try writeAll(fd, "after");
    try syncData(fd);
    const bytes = try readFile(t.allocator, path);
    defer t.allocator.free(bytes);
    try t.expectEqualStrings("beforeafter", bytes);
}

test "regression: to ask for a file's size leaves the write position where it is" {
    if (builtin.os.tag == .windows) return error.SkipZigTest;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const io = std.testing.io;
    const file = try tmp.dir.createFile(io, "out", .{ .read = true });
    defer file.close(io);
    try writeAll(file.handle, "one\n");
    try std.testing.expectEqual(4, try fileSize(file.handle));
    try writeAll(file.handle, "two\n");
    try std.testing.expectEqual(8, try fileSize(file.handle));
    var got: [16]u8 = undefined;
    try std.testing.expectEqualStrings("one\ntwo\n", got[0..try file.readPositionalAll(io, &got, 0)]);
}

test "writeback hints leave pipe outputs usable" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "POSIX pipe descriptors");
    var fds: [2]fd_t = undefined;
    if (std.c.pipe(&fds) != 0) return error.PipeFailed;
    defer close(fds[0]);
    defer close(fds[1]);
    try writeAll(fds[1], "x");
    try startWriteback(fds[1], 0, 1);
    var byte: [1]u8 = undefined;
    try std.testing.expectEqual(@as(isize, 1), posix.system.read(fds[0], &byte, 1));
    try std.testing.expectEqual(@as(u8, 'x'), byte[0]);
}

test "ordered segment writes preserve empty buffers and vector batch boundaries and surface sink errors" {
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const path = try std.fmt.allocPrint(a, "{s}/vectors", .{tmp.path});
    var segments: [193][]const u8 = undefined;
    for (&segments, 0..) |*s, i| s.* = if (i % 7 == 0) "" else try std.fmt.allocPrint(a, "{d};", .{i});
    const fd = try createFile(path);
    defer close(fd);
    try writeSegments(fd, &segments);
    try writeSegments(fd, &.{});
    const got = try readFile(a, path);
    try testing.expectEqualSlices(u8, try std.mem.concat(a, u8, &segments), got);
    if (builtin.target.os.tag == .linux) {
        const full = try posix.openat(posix.AT.FDCWD, "/dev/full", .{ .ACCMODE = .WRONLY }, 0);
        defer close(full);
        try testing.expectError(error.NoSpaceLeft, writeSegments(full, &.{ "a", "", "b" }));
        const pipe = try std.Io.Threaded.pipe2(.{ .CLOEXEC = true });
        close(pipe[0]);
        defer close(pipe[1]);
        try testing.expectError(error.BrokenPipe, writeSegments(pipe[1], &.{ "", "a", "b" }));
    }
}

test "review_windows: UPDATE preserves a writer arriving immediately before replacement" {
    if (comptime builtin.os.tag != .windows) return;
    const a = std.testing.allocator;
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const target = try std.fmt.allocPrint(a, "{s}/target", .{tmp.path});
    defer a.free(target);
    const staged = try std.fmt.allocPrint(a, "{s}/staged", .{tmp.path});
    defer a.free(staged);
    const backup = try std.fmt.allocPrint(a, "{s}.backup", .{staged});
    defer a.free(backup);
    const Race = struct {
        var block_restore = false;
        var held: ?win.w.HANDLE = null;
        fn replace(t: [*:0]const u16, s: [*:0]const u16, b: [*:0]const u16) u32 {
            const f = win.CreateFileW(t, 0x40000000, 7, null, 2, 0x80, null);
            if (f == win.w.INVALID_HANDLE_VALUE) unreachable;
            var n: u32 = 0;
            if (!win.WriteFile(f, "concurrent writer", 17, &n, null).toBool() or n != 17) unreachable;
            close(f);
            if (win.ReplaceFileW(t, s, b, 0, null, null).toBool()) {
                if (block_restore) {
                    const h = win.CreateFileW(t, 0x80000000, 3, null, 3, 0x80, null);
                    if (h == win.w.INVALID_HANDLE_VALUE) unreachable;
                    held = h;
                }
                return 0;
            }
            return win.GetLastError();
        }
    };
    for ([_]bool{ false, true }) |blocked| {
        Race.block_restore = blocked;
        var fd = try createFile(target);
        try writeAll(fd, "original");
        close(fd);
        fd = try createFile(staged);
        try writeAll(fd, "updated");
        close(fd);
        const expected = try pathStamp(target);
        const result: anyerror!void = replaceWindowsUsing(staged, target, expected, Race);
        if (Race.held) |h| close(h);
        Race.held = null;
        try std.testing.expectError(if (blocked) error.BackupRecoveryFailed else error.InputChanged, result);
        const bytes = try readFile(a, if (blocked) backup else target);
        defer a.free(bytes);
        try std.testing.expectEqualStrings("concurrent writer", bytes);
        removeFile(target);
        removeFile(staged);
        removeFile(backup);
    }
}

test "Windows overlapped ReadFile detects truncation and in-place writes and allows replacing the path" {
    if (comptime builtin.os.tag != .windows) return;
    const a = testing.allocator;
    var tmp = @import("test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const target = try std.fmt.allocPrint(a, "{s}/overlapped.bin", .{tmp.path});
    defer a.free(target);
    const staged = try std.fmt.allocPrint(a, "{s}/overlapped.new", .{tmp.path});
    defer a.free(staged);

    const wfd = try createFile(target);
    try writeAll(wfd, "0123456789abcdef");
    close(wfd);

    const rfd = try openReadOverlapped(target);
    defer close(rfd);
    const ev = try createWinEvent();
    defer close(ev);
    const before = try fdStamp(rfd);

    var buf: [8]u8 = undefined;
    try preadWindows(rfd, &buf, 4, ev);
    try testing.expectEqualStrings("456789ab", &buf);

    // Truncating the open file in place turns a read past the new end into ShortRead and changes fdStamp.
    const trunc = try createFile(target);
    try writeAll(trunc, "0123");
    close(trunc);
    try testing.expectError(error.ShortRead, preadWindows(rfd, &buf, 4, ev));
    const after_trunc = try fdStamp(rfd);
    try testing.expect(!std.meta.eql(before, after_trunc));

    // ReplaceFileW replaces the path while an overlapped handle is open and the handle keeps reading its bytes.
    const next = try createFile(staged);
    try writeAll(next, "replacement-data");
    close(next);
    try replaceWindows(staged, target);
    var orig: [4]u8 = undefined;
    try preadWindows(rfd, &orig, 0, ev);
    try testing.expectEqualStrings("0123", &orig);
    try testing.expectEqual(after_trunc, try fdStamp(rfd));
}
