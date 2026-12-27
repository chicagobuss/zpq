//! What is out already, when the answer has to be made once more and nobody can tell whether its files are the same.
//!
//! The next attempt makes the whole answer again. As much of it as is out isn't written a second time, but compared
//! with that by a hash. If it is the same, all rows together are those of the last attempt alone. If not, a file has
//! changed.
const std = @import("std");
/// One thread hashes all that goes out, so it has to be fast. It is there to notice a file that has changed, not one that
/// somebody has made up to look the same.
const Hash = std.hash.Wyhash;

pub const Recheck = struct {
    /// How much is out, in bytes or in whatever else the sink counts, and what it was.
    out: u64 = 0,
    sent: Hash = .init(0),
    /// The same for what the attempt at hand has made so far, until that is as much.
    made: u64 = 0,
    again: Hash = .init(0),

    /// Another attempt begins with the first row.
    pub fn begin(r: *Recheck) void {
        r.made = 0;
        r.again = .init(0);
    }

    /// How much of what comes next is out.
    pub fn left(r: *const Recheck) u64 {
        return r.out - r.made;
    }

    /// `amount` that is out has been made again and is in `again`.
    pub fn repeated(r: *Recheck, amount: u64) error{SourceChanged}!void {
        r.made += amount;
        if (r.made < r.out) return;
        if (r.made > r.out or digest(r.sent) != digest(r.again)) return error.SourceChanged;
    }

    /// `amount` that is in `sent` goes out.
    pub fn wrote(r: *Recheck, amount: u64) void {
        r.out += amount;
        r.made = r.out;
    }

    /// All has been made. There may not be less of it than before.
    pub fn end(r: *const Recheck) error{SourceChanged}!void {
        if (r.left() > 0) return error.SourceChanged;
    }

    /// `final` ends a hash, and `sent` goes on.
    fn digest(hash: Hash) u64 {
        var copy = hash;
        return copy.final();
    }
};

/// Hands text on to `to`, but only what isn't out.
pub const Writer = struct {
    to: *std.Io.Writer,
    recheck: Recheck = .{},
    interface: std.Io.Writer,
    /// `drain` can only say that it failed.
    changed: bool = false,

    pub fn init(to: *std.Io.Writer, buffer: []u8) Writer {
        return .{ .to = to, .interface = .{ .vtable = &.{ .drain = drain }, .buffer = buffer } };
    }

    /// What is still in the buffer never went out.
    pub fn begin(w: *Writer) void {
        w.interface.end = 0;
        w.recheck.begin();
    }

    pub fn finish(w: *Writer) !void {
        try w.interface.flush();
        try w.recheck.end();
        try w.to.flush();
    }

    fn drain(interface: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const w: *Writer = @alignCast(@fieldParentPtr("interface", interface));
        try w.take(interface.buffered());
        interface.end = 0;
        var taken: usize = 0;
        for (data[0 .. data.len - 1]) |bytes| {
            try w.take(bytes);
            taken += bytes.len;
        }
        for (0..splat) |_| try w.take(data[data.len - 1]);
        return taken + splat * data[data.len - 1].len;
    }

    fn take(w: *Writer, bytes: []const u8) std.Io.Writer.Error!void {
        const r = &w.recheck;
        const old: usize = @intCast(@min(bytes.len, r.left()));
        if (old > 0) {
            r.again.update(bytes[0..old]);
            r.repeated(old) catch {
                w.changed = true;
                return error.WriteFailed;
            };
        }
        const new = bytes[old..];
        if (new.len == 0) return;
        try w.to.writeAll(new);
        r.sent.update(new);
        r.wrote(new.len);
    }
};

const t = std.testing;

/// Write `texts` one after another as attempts, each `each` bytes at a time.
fn attempts(texts: []const []const u8, each: usize, buffer: []u8, to: *std.Io.Writer) !void {
    var w: Writer = .init(to, buffer);
    for (texts, 1..) |text, n| {
        w.begin();
        var from: usize = 0;
        while (from < text.len) : (from += each) {
            const end = @min(text.len, from + each);
            w.interface.writeAll(text[from..end]) catch |err| return if (w.changed) error.SourceChanged else err;
        }
        if (n < texts.len) continue; // memory has run out
        w.finish() catch |err| return if (w.changed) error.SourceChanged else err;
    }
}

test "recheck: what is out isn't written again, wherever an attempt ended" {
    const all = "{\"a\":1}\n{\"a\":22}\n{\"a\":333}\n";
    for (0..all.len + 1) |first| for (0..all.len + 1) |second| for ([_]usize{ 1, 3, all.len }) |each| {
        for ([_]usize{ 0, 1, 5, 64 }) |room| {
            var buffer: [64]u8 = undefined;
            var out: std.Io.Writer.Allocating = .init(t.allocator);
            defer out.deinit();
            try attempts(&.{ all[0..first], all[0..second], all }, each, buffer[0..room], &out.writer);
            try t.expectEqualStrings(all, out.written());
        }
    };
}

test "recheck: an answer that begins in another way, or ends before what is out, is of another file" {
    const all = "{\"a\":1}\n{\"a\":22}\n";
    for (0..all.len) |at| for ([_]usize{ 1, 4, all.len }) |each| {
        var other = all.*;
        other[at] ^= 1;
        for ([_][]const u8{ &other, all[0..at] }) |second| {
            var out: std.Io.Writer.Allocating = .init(t.allocator);
            defer out.deinit();
            try t.expectError(error.SourceChanged, attempts(&.{ all, second }, each, &.{}, &out.writer));
            try t.expectEqualStrings(all, out.written()); // and nothing of the other comes after it
        }
    };
    // What wasn't out may be another.
    var out: std.Io.Writer.Allocating = .init(t.allocator);
    defer out.deinit();
    try attempts(&.{ all[0..4], "{\"a\":7}\n" }, 2, &.{}, &out.writer);
    try t.expectError(error.SourceChanged, attempts(&.{ all[0..6], "{\"a\":7}\n" }, 2, &.{}, &out.writer));
}
