//! Parquet written to a file on this machine, for the command line and for libzpq: where the bytes go, and what the file
//! system can take over from an input without copying it. The caller opens the file, and gives it its name once it is all
//! there (`output_publication.zig`).
const std = @import("std");
const local_fs = @import("../../local_fs.zig");
const fastpath = @import("../../core/writer/fastpath.zig");
const remote_url = @import("../../core/remote_url.zig");
const system = @import("../../core/system.zig");
const parquet = @import("parquet.zig");

/// An open file, or a pipe, as where a Parquet file is written.
pub const Target = struct {
    fd: local_fs.fd_t,
    seekable: bool,
    share: bool = false,
    writeback: local_fs.Writeback = .{},

    pub fn target(self: *Target) parquet.Target {
        const can_share = self.share and local_fs.isRegular(self.fd);
        return .{
            .ctx = self,
            .write = write,
            .reset = if (self.seekable) reset else null,
            .copy_range = if (can_share) copyRange else null,
            .dup_fd = if (can_share) dupFd else null,
            .close_fd = if (can_share) closeFd else null,
        };
    }

    fn write(ctx: *anyopaque, bytes: []const u8) anyerror!void {
        const self: *Target = @ptrCast(@alignCast(ctx));
        // What waits for the disk is memory that can't be taken back, and one row group may be more than a small machine
        // has. So the disk gets its share before more is written.
        var left = bytes;
        while (left.len > 0) {
            const now = left[0..@intCast(@min(left.len, self.writeback.room()))];
            try local_fs.writeAll(self.fd, now);
            try self.writeback.advance(self.fd, now.len);
            left = left[now.len..];
        }
    }

    fn reset(ctx: *anyopaque) anyerror!void {
        const self: *Target = @ptrCast(@alignCast(ctx));
        try local_fs.truncateToStart(self.fd);
        self.writeback.reset();
    }

    fn copyRange(
        ctx: *anyopaque,
        in_fd: std.posix.fd_t,
        offset: u64,
        len: usize,
        expected_stamp: ?parquet.RawRowGroup.Stamp,
    ) anyerror!usize {
        const self: *Target = @ptrCast(@alignCast(ctx));
        return self.copyRangeWith(in_fd, offset, len, expected_stamp, local_fs.copyFileRange);
    }

    pub fn copyRangeWith(
        self: *Target,
        in_fd: std.posix.fd_t,
        offset: u64,
        len: usize,
        expected_stamp: ?parquet.RawRowGroup.Stamp,
        copier: anytype,
    ) anyerror!usize {
        if (expected_stamp) |want| {
            const cur = local_fs.fdStamp(in_fd) catch return error.InputChanged;
            if (!sameStamp(cur, want)) return error.InputChanged;
        }
        const block = fastpath.share_block;
        const end = offset + len;
        const first = @min(std.mem.alignForward(u64, offset, block), end);
        const last = @max(std.mem.alignBackward(u64, end, block), first);
        var done: usize = 0;
        for ([_]u64{ first, last, end }) |stop| {
            while (offset + done < stop) {
                const want_bytes: usize = @intCast(stop - offset - done);
                const n = copier(in_fd, offset + done, self.fd, want_bytes) catch |e| switch (e) {
                    error.Unsupported => break,
                    else => return e,
                };
                if (n == 0) break;
                done += n;
            }
            if (offset + done < stop) break;
        }
        // Always re-check the source stamp even after a zero-byte transfer: if the source was truncated
        // between the pre-check and `copy_file_range`, a 0 return must not fall through to mapped bytes.
        if (expected_stamp) |want| {
            const cur = local_fs.fdStamp(in_fd) catch return error.InputChanged;
            if (!sameStamp(cur, want)) return error.InputChanged;
        }
        try self.writeback.advance(self.fd, done);
        return done;
    }

    fn dupFd(_: *anyopaque, fd: std.posix.fd_t) ?std.posix.fd_t {
        if (@import("builtin").os.tag != .linux) return null;
        const linux = std.os.linux;
        const rc = linux.fcntl(fd, linux.F.DUPFD_CLOEXEC, 0);
        if (linux.errno(rc) != .SUCCESS) return null;
        return @intCast(rc);
    }

    fn closeFd(_: *anyopaque, fd: std.posix.fd_t) void {
        if (@import("builtin").os.tag == .wasi) return;
        local_fs.close(fd);
    }
};

fn sameStamp(a: local_fs.Stamp, b: parquet.RawRowGroup.Stamp) bool {
    return a.dev == b.dev and a.ino == b.ino and a.size == b.size and
        a.mtime_sec == b.mtime_sec and a.mtime_nsec == b.mtime_nsec;
}

/// Whether `out_fd` (still empty, freshly created by zpq) shares blocks with every local input file
/// (`local_fs.sharesBlocks`, probed once via `FICLONERANGE`). Disabled when `ZPQ_SHARE_BLOCKS=0`.
pub fn sharesBlocks(env: std.process.Environ, inputs: []const []const u8, out_fd: local_fs.fd_t) !bool {
    if (@import("builtin").os.tag != .linux) return false;
    if (inputs.len == 0) return false;
    if (system.winEnvValue(env, "ZPQ_SHARE_BLOCKS")) |v| if (std.mem.eql(u8, v, "0")) return false;
    const out_stamp = local_fs.fdStamp(out_fd) catch return false;
    var first_fd: ?local_fs.fd_t = null;
    defer if (first_fd) |fd| local_fs.close(fd);
    for (inputs) |in_path| {
        if (remote_url.isRemoteUrl(in_path)) return false;
        const in_fd = local_fs.openRead(in_path) catch return false;
        const in_stamp = local_fs.fdStamp(in_fd) catch {
            local_fs.close(in_fd);
            return false;
        };
        if (in_stamp.dev != out_stamp.dev) {
            local_fs.close(in_fd);
            return false;
        }
        if (first_fd == null) {
            first_fd = in_fd;
        } else {
            local_fs.close(in_fd);
        }
    }
    return local_fs.sharesBlocks(first_fd.?, out_fd);
}

/// The files that a query reads, by path. What is written must not be one of them.
pub fn inputPaths(gpa: std.mem.Allocator, sources: anytype) !std.ArrayList([]const u8) {
    var list: std.ArrayList([]const u8) = .empty;
    errdefer list.deinit(gpa);
    for (sources) |src| {
        if (src.paths.len == 0) {
            try list.append(gpa, src.name);
        } else {
            try list.appendSlice(gpa, src.paths);
        }
    }
    return list;
}

test "output file: copyRange copies exact bytes through copy_file_range" {
    const test_skip = @import("../../test_skip.zig");
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "copy_file_range");
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir);
    const in_path = try std.fs.path.join(a, &.{ dir, "in.bin" });
    defer a.free(in_path);
    const out_path = try std.fs.path.join(a, &.{ dir, "out.bin" });
    defer a.free(out_path);

    var payload: [12345]u8 = undefined;
    for (&payload, 0..) |*b, i| b.* = @truncate((i *% 37) ^ (i >> 5));
    try tmp.dir.writeFile(io, .{ .sub_path = "in.bin", .data = &payload });

    const in_fd = try local_fs.openRead(in_path);
    defer local_fs.close(in_fd);
    const out_fd = try local_fs.createFile(out_path);
    defer local_fs.close(out_fd);

    const st = try local_fs.fdStamp(in_fd);
    const stamp: parquet.RawRowGroup.Stamp = .{
        .dev = st.dev,
        .ino = st.ino,
        .size = st.size,
        .mtime_sec = st.mtime_sec,
        .mtime_nsec = @intCast(st.mtime_nsec),
    };
    var dst: Target = .{ .fd = out_fd, .seekable = true, .share = true };
    const tgt = dst.target();
    const head = "HEAD-13-BYTES";
    const tail = "TAIL-07";
    try tgt.write(tgt.ctx, head);
    const copied = try tgt.copy_range.?(tgt.ctx, in_fd, 17, 9000, stamp);
    try t.expect(copied <= 9000);
    try tgt.write(tgt.ctx, tail);

    const got = try tmp.dir.readFileAlloc(io, "out.bin", a, .limited(32 << 10));
    defer a.free(got);
    try t.expectEqual(head.len + copied + tail.len, got.len);
    try t.expectEqualSlices(u8, head, got[0..head.len]);
    try t.expectEqualSlices(u8, payload[17 .. 17 + copied], got[head.len .. head.len + copied]);
    try t.expectEqualSlices(u8, tail, got[head.len + copied ..]);
    if (copied < 9000) {
        var in_off: std.os.linux.off_t = @intCast(17 + copied);
        var out_off: std.os.linux.off_t = @intCast(head.len + copied);
        const err = while (true) {
            const e = std.os.linux.errno(std.os.linux.copy_file_range(in_fd, &in_off, out_fd, &out_off, 1, 0));
            if (e != .INTR) break e;
        };
        switch (err) {
            .XDEV, .OPNOTSUPP, .INVAL, .NOSYS, .PERM => {},
            else => return error.TestExpectedEqual,
        }
    }
}
