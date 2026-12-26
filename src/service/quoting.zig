//! Text on its way into a JSON string.

const std = @import("std");
const zpq = @import("zpq");

/// A writer that writes what it is given into `inner` as the body of a JSON string (`zpq.core.json_string.writeJsonString`). A
/// UTF-8 sequence split between two writes is held until it is whole, so it is not read as two invalid ones.
pub const JsonQuoting = struct {
    inner: *std.Io.Writer,
    carry: [4]u8 = undefined,
    carry_len: usize = 0,
    writer: std.Io.Writer,

    pub fn init(inner: *std.Io.Writer, buffer: []u8) JsonQuoting {
        return .{ .inner = inner, .writer = .{ .buffer = buffer, .vtable = &.{ .drain = drain } } };
    }

    /// Flush, and write a sequence the input ended inside of as the invalid bytes it is.
    pub fn finish(self: *JsonQuoting) std.Io.Writer.Error!void {
        try self.writer.flush();
        try zpq.core.json_string.writeJsonString(self.inner, self.carry[0..self.carry_len]);
        self.carry_len = 0;
    }

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *JsonQuoting = @fieldParentPtr("writer", w);
        try self.escape(w.buffered());
        w.end = 0;
        var n: usize = 0;
        for (data[0 .. data.len - 1]) |d| {
            try self.escape(d);
            n += d.len;
        }
        const last = data[data.len - 1];
        for (0..splat) |_| try self.escape(last);
        return n + last.len * splat;
    }

    fn escape(self: *JsonQuoting, bytes: []const u8) std.Io.Writer.Error!void {
        var s = bytes;
        if (self.carry_len > 0) {
            const want = sequenceLen(self.carry[0]) - self.carry_len;
            const take = @min(want, s.len);
            @memcpy(self.carry[self.carry_len..][0..take], s[0..take]);
            self.carry_len += take;
            s = s[take..];
            if (take < want) return;
            try zpq.core.json_string.writeJsonString(self.inner, self.carry[0..self.carry_len]);
            self.carry_len = 0;
        }
        const whole = wholePrefix(s);
        try zpq.core.json_string.writeJsonString(self.inner, s[0..whole]);
        @memcpy(self.carry[0 .. s.len - whole], s[whole..]);
        self.carry_len = s.len - whole;
    }

    fn sequenceLen(lead: u8) usize {
        return std.unicode.utf8ByteSequenceLength(lead) catch 1;
    }

    /// `s` up to a sequence its last bytes begin and do not finish.
    fn wholePrefix(s: []const u8) usize {
        for (1..4) |k| {
            if (k > s.len) break;
            const b = s[s.len - k];
            if (b & 0xc0 == 0x80) continue;
            return if (sequenceLen(b) > k) s.len - k else s.len;
        }
        return s.len;
    }
};

/// A response with the rows inside, quoted as they are written, so that they're never there twice:
/// `{"ok":true,"ndjson":"{\"n\":1}\n"`, and whatever comes after them.
pub const Response = struct {
    out: std.Io.Writer.Allocating,
    buffer: [4096]u8,
    rows: JsonQuoting,

    const before = "{\"ok\":true,\"ndjson\":\"";

    pub fn begin(r: *Response, memory: std.mem.Allocator) !void {
        r.out = .init(memory);
        errdefer r.out.deinit();
        r.out.writer.writeAll(before) catch |err| return noRoom(err);
        r.rows = .init(&r.out.writer, &r.buffer);
    }

    /// An attempt that is given up leaves nothing: the next one begins with the first row.
    pub fn restart(r: *Response) zpq.engine.Restart {
        return .{ .ctx = r, .run = again };
    }

    fn again(ctx: *anyopaque) anyerror!void {
        const r: *Response = @ptrCast(@alignCast(ctx));
        r.out.shrinkRetainingCapacity(before.len);
        r.rows = .init(&r.out.writer, &r.buffer);
    }

    /// After the last row. The object is still open.
    pub fn end(r: *Response) !*std.Io.Writer {
        try r.rows.finish();
        try r.out.writer.writeByte('"');
        return &r.out.writer;
    }

    /// All that can go wrong when a response is written is that there is no more memory for it.
    pub fn noRoom(err: anyerror) anyerror {
        return if (err == error.WriteFailed) error.OutOfMemory else err;
    }
};
