//! What the program writes to its output, collected until a few KB are together.
const std = @import("std");
const zpq = @import("zpq");
const local_fs = zpq.local_fs;
const windows = @import("builtin").os.tag == .windows;

pub const Stdout = struct {
    fd: if (windows) ?local_fs.fd_t else local_fs.fd_t = if (windows) null else 1,
    sink: ?*std.Io.Writer = null,
    buf: [4096]u8 = undefined,
    pos: usize = 0,
    output_ns: u64 = 0,
    output_started_ns: i64 = 0,
    bytes_written: u64 = 0,

    pub fn writeAll(self: *Stdout, bytes: []const u8) !void {
        if (bytes.len > 0 and self.output_started_ns == 0) self.output_started_ns = zpq.clock.monoNs();
        // A block no smaller than the buffer goes out whole, after what the buffer holds: a row group's printed text
        // is one write, not one per buffer's worth.
        if (bytes.len >= self.buf.len) {
            try self.flush();
            if (self.sink) |sink| try sink.writeAll(bytes) else try local_fs.writeAll(self.outputFd(), bytes);
            self.bytes_written += bytes.len;
            return;
        }
        var i: usize = 0;
        while (i < bytes.len) {
            const space = self.buf.len - self.pos;
            const n = @min(bytes.len - i, space);
            @memcpy(self.buf[self.pos..][0..n], bytes[i..][0..n]);
            self.pos += n;
            i += n;
            if (self.pos == self.buf.len) try self.flush();
        }
    }

    /// One after the other, in a few calls to the system however many they are.
    pub fn writeSegments(self: *Stdout, segments: []const []const u8) !void {
        if (self.sink != null) {
            for (segments) |bytes| try self.writeAll(bytes);
            return;
        }
        if (self.output_started_ns == 0) self.output_started_ns = zpq.clock.monoNs();
        try self.flush();
        try local_fs.writeSegments(self.outputFd(), segments);
        for (segments) |bytes| self.bytes_written += bytes.len;
    }

    pub fn writeByte(self: *Stdout, c: u8) !void {
        try self.writeAll(&[_]u8{c});
    }

    /// Text longer than the buffer on the stack, such as a long string statistic, is made on the heap.
    pub fn print(self: *Stdout, comptime fmt: []const u8, args: anytype) !void {
        var tmp: [512]u8 = undefined;
        const out = std.fmt.bufPrint(&tmp, fmt, args) catch |err| switch (err) {
            error.NoSpaceLeft => {
                const long = try std.fmt.allocPrint(std.heap.page_allocator, fmt, args);
                defer std.heap.page_allocator.free(long);
                return self.writeAll(long);
            },
        };
        try self.writeAll(out);
    }

    pub fn flush(self: *Stdout) !void {
        if (self.pos == 0) return;
        const pending = self.buf[0..self.pos];
        self.pos = 0;
        if (self.sink) |sink| try sink.writeAll(pending) else try local_fs.writeAll(self.outputFd(), pending);
        self.bytes_written += pending.len;
    }

    inline fn outputFd(self: *const Stdout) local_fs.fd_t {
        return if (windows) self.fd orelse std.Io.File.stdout().handle else self.fd;
    }
};

test "Stdout.print writes a line longer than its stack buffer" {
    var sink: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer sink.deinit();
    var w: Stdout = .{ .sink = &sink.writer };
    const long: [2000]u8 = @splat('x');
    try w.print("min={s} ({s})\n", .{ &long, "exact" });
    try w.flush();
    const got = sink.written();
    try std.testing.expectEqual(long.len + "min= (exact)\n".len, got.len);
    try std.testing.expect(std.mem.startsWith(u8, got, "min=xxx") and std.mem.endsWith(u8, got, "x (exact)\n"));
}
