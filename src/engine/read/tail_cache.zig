//! The ends of a query's files, kept so that nobody asks for the same bytes twice. A file's footer is read once for its
//! schema and once for its row groups, and what comes along before it is often all that a small file has.
//!
//! All of it is spare: the query's budget takes it back before it refuses anybody, and then the bytes are read again
//! from the version that was described. So nobody may hold on to them: `copy` hands them out, or says that they're
//! gone.
const std = @import("std");
const io = @import("../../core/blocking.zig").io;
const ledger = @import("../../core/ledger.zig");

pub const Endings = struct {
    lock: std.Io.Mutex = .init,
    charged: ledger.Charged,
    /// How much is kept at most, and how much is.
    most: usize,
    held: usize = 0,
    /// The last file that anything is kept of. The files before it were described before it.
    last: ?*Ending = null,
    /// Once this much has come, footers go before other bytes: without one its file needs another request for certain.
    /// From then on only footers are kept, and they push out the rest, from the last file to the first.
    full: bool = false,
    /// What has come for files that aren't next yet. That goes first. Only the thread that plans the query uses it.
    ahead: ?ledger.Spare = null,

    /// The end of one file, from byte `start` on. It stays where it is from the first `keep` on.
    pub const Ending = struct {
        bytes: []align(16) u8 = &.{},
        start: usize = 0,
        /// Where the footer begins.
        footer: usize = 0,
        before: ?*Ending = null,
        after: ?*Ending = null,

        fn hasMore(e: *const Ending) bool {
            return e.start < e.footer;
        }
    };

    /// Where a file's end is to be found.
    pub const Kept = struct { endings: *Endings, ending: *Ending };

    pub const usual = 16 << 20;

    pub fn init(child: std.mem.Allocator, budget: *ledger.SharedBudget, room: usize) Endings {
        return .{
            .charged = .{ .child = child, .budget = budget, .is_spare = true },
            .most = @min(budget.limit / 8, room),
        };
    }

    pub fn deinit(s: *Endings) void {
        while (s.last) |e| s.remove(e);
    }

    pub fn spare(s: *Endings) ledger.Spare {
        return .{ .ctx = s, .give = give, .bytes = bytesNow };
    }

    /// Keep a copy of a file's end if there is room for it, or else of its footer.
    pub fn keep(s: *Endings, e: *Ending, bytes: []const u8, start: usize, footer: usize) void {
        s.lock.lockUncancelable(io);
        defer s.lock.unlock(io);
        const least = bytes[footer - start ..];
        if (!s.full and s.add(e, bytes, start, footer)) return;
        if (least.len > s.most) return;
        s.full = true;
        var at = s.last;
        while (least.len > s.most - s.held) {
            const one = at orelse return;
            at = one.before;
            if (one.hasMore()) s.shrink(one);
        }
        _ = s.add(e, least, footer, footer);
    }

    fn add(s: *Endings, e: *Ending, bytes: []const u8, start: usize, footer: usize) bool {
        if (bytes.len > s.most - s.held) return false;
        const own = s.charged.allocator().alignedAlloc(u8, .@"16", bytes.len) catch return false;
        @memcpy(own, bytes);
        s.held += own.len;
        e.* = .{ .bytes = own, .start = start, .footer = footer, .before = s.last };
        if (s.last) |last| last.after = e;
        s.last = e;
        return true;
    }

    /// Keep no more of it than its footer.
    fn shrink(s: *Endings, e: *Ending) void {
        const a = s.charged.allocator();
        const footer = e.bytes[e.footer - e.start ..];
        const own = a.alignedAlloc(u8, .@"16", footer.len) catch return s.remove(e);
        @memcpy(own, footer);
        s.held -= e.bytes.len - own.len;
        a.free(e.bytes);
        e.bytes = own;
        e.start = e.footer;
    }

    fn remove(s: *Endings, e: *Ending) void {
        const bytes = s.unlink(e);
        s.charged.child.free(bytes);
        s.charged.budget.release(bytes.len);
    }

    /// Its bytes, which nobody has any more now.
    fn unlink(s: *Endings, e: *Ending) []align(16) u8 {
        if (e.bytes.len == 0) return e.bytes;
        if (e.after) |after| after.before = e.before else s.last = e.before;
        if (e.before) |before| before.after = e.after;
        s.held -= e.bytes.len;
        defer e.* = .{};
        return e.bytes;
    }

    /// The bytes themselves, for the caller to `free` right after use, or none. Nobody counts them until then: they
    /// stand for a mapped file, whose pages don't count either. A copy could be what a limit has no room for.
    pub fn take(s: *Endings, e: *Ending) []align(16) const u8 {
        s.lock.lockUncancelable(io);
        defer s.lock.unlock(io);
        s.charged.budget.release(e.bytes.len);
        return s.unlink(e);
    }

    pub fn free(s: *Endings, bytes: []align(16) const u8) void {
        s.charged.child.free(bytes);
    }

    /// Fill `into` with the file's bytes from `start` on. False if they aren't all here.
    pub fn copy(s: *Endings, e: *const Ending, start: usize, into: []u8) bool {
        s.lock.lockUncancelable(io);
        defer s.lock.unlock(io);
        if (start < e.start or start - e.start > e.bytes.len) return false;
        const from = e.bytes[start - e.start ..];
        if (into.len > from.len) return false;
        @memcpy(into, from[0..into.len]);
        return true;
    }

    /// Fill the end of `into`, the file's bytes from `start` on, with what is here of them. Returns how many before
    /// that are missing.
    pub fn copyEnd(s: *Endings, e: *const Ending, start: usize, into: []u8) usize {
        s.lock.lockUncancelable(io);
        defer s.lock.unlock(io);
        const end = start + into.len;
        if (end <= e.start or end - e.start > e.bytes.len) return into.len;
        const missing = e.start -| start;
        @memcpy(into[missing..], e.bytes[start + missing - e.start .. end - e.start]);
        return missing;
    }

    /// Whether `copy` would find these bytes now. It may not any more when it is asked.
    pub fn reaches(s: *Endings, e: *const Ending, start: usize, len: usize) bool {
        s.lock.lockUncancelable(io);
        defer s.lock.unlock(io);
        return start >= e.start and start - e.start <= e.bytes.len and len <= e.bytes.len - (start - e.start);
    }

    pub fn has(s: *Endings, e: *const Ending) bool {
        s.lock.lockUncancelable(io);
        defer s.lock.unlock(io);
        return e.bytes.len > 0;
    }

    /// Nobody needs the footer again. If the file's end was kept for that alone, it goes.
    pub fn footerRead(s: *Endings, e: *Ending) void {
        s.lock.lockUncancelable(io);
        defer s.lock.unlock(io);
        if (!e.hasMore()) s.remove(e);
    }

    fn give(ctx: *anyopaque) usize {
        const s: *Endings = @ptrCast(@alignCast(ctx));
        if (s.ahead) |ahead| {
            const n = ahead.give(ahead.ctx);
            if (n > 0) return n;
        }
        s.lock.lockUncancelable(io);
        defer s.lock.unlock(io);
        const e = s.last orelse return 0;
        const n = e.bytes.len;
        s.remove(e);
        return n;
    }

    fn bytesNow(ctx: *anyopaque) usize {
        const s: *Endings = @ptrCast(@alignCast(ctx));
        const more = if (s.ahead) |ahead| ahead.bytes(ahead.ctx) else 0;
        s.lock.lockUncancelable(io);
        defer s.lock.unlock(io);
        return s.held + more;
    }
};

test "the ends of files: footers push out other bytes, and a budget gets all of it back" {
    const t = std.testing;
    var budget: ledger.SharedBudget = .{ .limit = 800 };
    var s: Endings = .init(t.allocator, &budget, Endings.usual);
    defer s.deinit();
    budget.spare = s.spare();
    try t.expectEqual(100, s.most);
    var text: [60]u8 = undefined;
    for (&text, 0..) |*b, i| b.* = @intCast(i);
    var list: [12]Endings.Ending = @splat(.{});
    var into: [10]u8 = undefined;

    // Each is a file of 60 bytes, and its footer the last 10.
    s.keep(&list[0], &text, 0, 50);
    try t.expect(s.copy(&list[0], 7, &into));
    try t.expectEqualSlices(u8, text[7..17], &into);
    try t.expect(!s.copy(&list[0], 51, &into));
    for (list[1..5]) |*e| s.keep(e, &text, 0, 50);
    try t.expect(s.copy(&list[0], 0, &into));
    try t.expectEqual(100, s.held);
    s.keep(&list[5], &text, 0, 50);
    try t.expect(!s.copy(&list[0], 0, &into));
    for (list[6..]) |*e| s.keep(e, &text, 0, 50);
    for (list[0..10]) |*e| {
        try t.expect(s.copy(e, 50, &into));
        try t.expectEqualSlices(u8, text[50..], &into);
    }
    try t.expect(!s.has(&list[10]) and !s.has(&list[11]));

    s.footerRead(&list[4]);
    s.footerRead(&list[4]);
    try t.expectEqual(90, s.held);
    try t.expectEqual(90, budget.used.load(.monotonic));
    // The last ones go first.
    try t.expectEqual(725, budget.drawExact(725));
    try t.expect(s.has(&list[7]) and !s.has(&list[8]) and !s.has(&list[9]));
    // What is spare gets only what's free.
    s.footerRead(&list[0]);
    s.keep(&list[0], &text, 0, 50);
    try t.expectEqual(70, s.held);
    try t.expectEqual(75, budget.drawExact(75));
    try t.expectEqual(0, s.held);
    budget.release(800);
}

test "the ends of files: a range that begins before one gets the rest from it" {
    const t = std.testing;
    var budget: ledger.SharedBudget = .{ .limit = 800 };
    var text: [60]u8 = undefined;
    for (&text, 0..) |*b, i| b.* = @intCast(i);
    var into: [10]u8 = undefined;
    // The last 15 bytes are here, from 45 on.
    var late: Endings.Ending = .{};
    var other: Endings = .init(t.allocator, &budget, Endings.usual);
    defer other.deinit();
    other.keep(&late, text[45..], 45, 50);
    for ([_]usize{ 30, 35, 36, 44, 45, 50, 51 }, [_]usize{ 10, 10, 9, 1, 0, 0, 10 }) |start, missing| {
        @memset(&into, 255);
        try t.expectEqual(missing, other.copyEnd(&late, start, &into));
        for (into, start..) |byte, at| try t.expectEqual(if (at < start + missing) 255 else text[at], byte);
    }
    // Once they are gone, all is missing.
    other.remove(&late);
    try t.expectEqual(10, other.copyEnd(&late, 50, &into));
}
