//! The ends of many remote files, asked for side by side and handed out in the order of the files.
//!
//! One thread reads the answers, each when its file is next. So which error is reported, and what is kept, doesn't
//! depend on which answer comes first. Neither does whether the memory is enough: all that is here for a later file is
//! spare. A file whose bytes had to go is asked for again when it's next, and then nothing else needs to be there.
const std = @import("std");
const io = @import("../../core/blocking.zig").io;
const ledger = @import("../../core/ledger.zig");
const spawn = @import("../../core/spawn.zig").spawn;
const store = @import("object.zig");
const Endings = @import("tail_cache.zig").Endings;
const A = std.mem.Allocator;

pub const Ahead = struct {
    transport: *store.Transport = undefined,
    /// For what is asked for in its turn. What a later file gets is spare instead.
    brief: A,
    wanted: []const Wanted = &.{},
    files: []File = &.{},
    threads: std.ArrayList(std.Thread) = .empty,
    /// Null if nothing is asked for before it's due.
    endings: ?*Endings = null,
    charged: ledger.Charged = undefined,
    lock: std.Io.Mutex = .init,
    /// An answer has come, and there may be something to ask for.
    came: std.Io.Condition = .init,
    due: std.Io.Condition = .init,
    closed: bool = false,
    /// The file that is due, and the first that may still have to be asked for.
    turn: usize = 0,
    next: usize = 0,
    /// Requests under way, and how many may be: half as many each time that memory runs short or the store wants fewer.
    busy: usize = 0,
    at_once: usize = 0,
    /// A file found no room. Nobody asks for more until that one is due.
    tight: bool = false,
    /// How much of a file's end to ask for at most while nobody knows how long its footer is.
    most: usize = std.math.maxInt(usize),

    pub const Wanted = struct {
        address: store.Address,
        /// What describe found, if it has been there.
        known: ?struct { version: []const u8, len: usize, footer_len: usize } = null,
        /// Its bytes are here already.
        here: bool = false,

        fn fetch(w: Wanted, t: *store.Transport, a: A, most: usize) !store.End {
            const known = w.known orelse return .fetch(t, a, w.address, most, null);
            return .again(t, a, w.address, known.version, known.len, known.footer_len);
        }
        /// How much memory that takes for its bytes. What comes with an unknown length is copied once.
        fn bytes(w: Wanted, t: *const store.Transport, most: usize) usize {
            return if (w.known) |known| known.footer_len + 8 else 2 * t.first(w.address.len, most);
        }
    };

    const File = union(enum) { waiting, asked, tight, taken, here: store.End, failed: anyerror };

    /// `h` has to stay where it is until `deinit`. Without `endings` nothing is asked for before it's due.
    pub fn start(h: *Ahead, t: *store.Transport, endings: ?*Endings, wanted: []const Wanted) !void {
        h.transport = t;
        h.wanted = wanted;
        const kept = endings orelse return;
        var n: usize = 0;
        for (wanted) |one| n += @intFromBool(!one.here);
        const budget = kept.charged.budget;
        // Together they may take a quarter of what is free. A request needs this much beside the bytes that it gets.
        const beside = 16 << 10;
        const free = budget.available() / 4;
        // Many files are read sooner with a little of each at once than with much of a few.
        h.most = (free / @max(1, @min(n, t.atOnce())) -| beside) / 2;
        if (kept.most == 0) return;
        var each: usize = 0;
        for (wanted) |one| if (!one.here) {
            each = @max(each, one.bytes(t, h.most) + beside);
        };
        const most = @min(n, t.atOnce(), free / @max(1, each));
        if (n < 2 or most == 0) return;
        h.files = try h.brief.alloc(File, wanted.len);
        errdefer h.brief.free(h.files);
        for (h.files, wanted) |*f, one| f.* = if (one.here) .taken else .waiting;
        try h.threads.ensureTotalCapacityPrecise(h.brief, most);
        h.at_once = most;
        h.charged = .{ .child = kept.charged.child, .budget = budget, .is_spare = true };
        h.endings = kept;
        kept.ahead = .{ .ctx = h, .give = give, .bytes = bytes };
        // If only some can start, they do all of it, and if none can, whoever takes the files does.
        for (0..most) |_| h.threads.appendAssumeCapacity(spawn(.{}, run, .{h}) catch break);
    }

    pub fn deinit(h: *Ahead) void {
        const kept = h.endings orelse return;
        h.lock.lockUncancelable(io);
        h.closed = true;
        h.due.broadcast(io);
        h.lock.unlock(io);
        for (h.threads.items) |thread| thread.join();
        kept.ahead = null;
        for (h.files) |*f| if (f.* == .here) f.here.deinit();
        h.threads.deinit(h.brief);
        h.brief.free(h.files);
    }

    /// The end of file `i`, for the caller to free. Files are taken in their order. Null if it was here before.
    pub fn take(h: *Ahead, i: usize) !?store.End {
        if (h.wanted[i].here) return null;
        if (h.endings != null) if (try h.arrived(i)) |end| return end;
        return try h.wanted[i].fetch(h.transport, h.brief, h.most);
    }

    /// Null if it has to be asked for now.
    fn arrived(h: *Ahead, i: usize) !?store.End {
        h.lock.lockUncancelable(io);
        defer h.lock.unlock(io);
        const steps = i - h.turn;
        h.turn = i;
        if (h.next < h.files.len) if (steps > 1) h.due.broadcast(io) else h.due.signal(io);
        const f = &h.files[i];
        const threads = h.threads.items.len > 0;
        while (f.* == .asked or f.* == .waiting and threads and h.at_once > 0 and !h.tight)
            h.came.waitUncancelable(io, &h.lock);
        defer f.* = .taken;
        switch (f.*) {
            .here => |end| return end,
            .failed => |err| return err,
            .tight => {
                _ = h.makeRoom();
                return null;
            },
            .waiting => return null,
            .asked, .taken => unreachable,
        }
    }

    fn run(h: *Ahead) void {
        h.lock.lockUncancelable(io);
        defer h.lock.unlock(io);
        while (!h.closed) {
            const i = h.claim() orelse {
                h.due.waitUncancelable(io, &h.lock);
                continue;
            };
            const at_once = h.at_once;
            h.lock.unlock(io);
            const end = h.wanted[i].fetch(h.transport, h.charged.allocator(), h.most);
            h.lock.lockUncancelable(io);
            h.busy -= 1;
            h.files[i] = if (end) |got| .{ .here = got } else |err| switch (err) {
                error.OutOfMemory => .tight,
                // Of all that were asked at once and refused, the first one halves it.
                error.SlowDown => if (at_once < 2) .{ .failed = err } else again: {
                    h.at_once = @min(h.at_once, at_once / 2);
                    h.next = @min(h.next, i);
                    break :again .waiting;
                },
                else => .{ .failed = err },
            };
            if (h.files[i] == .tight) h.tight = true;
            h.came.signal(io); // only one thread ever waits for it
        }
    }

    /// The next file to ask for. Not one far behind the file that is due: all that comes has to wait for that one.
    fn claim(h: *Ahead) ?usize {
        while (h.next < h.files.len and h.files[h.next] != .waiting) h.next += 1;
        if (h.tight or h.busy >= h.at_once or h.next >= @min(h.files.len, h.turn + 2 * h.at_once)) return null;
        h.files[h.next] = .asked;
        h.busy += 1;
        defer h.next += 1;
        return h.next;
    }

    /// Let go of all that has come for later files, and ask for fewer at once from now on. What is under way can't be
    /// freed before it ends. Runs under the lock.
    fn makeRoom(h: *Ahead) usize {
        const fewer = h.at_once / 2;
        h.at_once = 0;
        while (h.busy > 0) h.came.waitUncancelable(io, &h.lock);
        var n: usize = 0;
        for (h.files, 0..) |*f, i| {
            switch (f.*) {
                .here => |*end| {
                    n += end.block.len;
                    end.deinit();
                },
                .tight => {},
                else => continue,
            }
            f.* = .waiting;
            h.next = @min(h.next, i);
        }
        h.tight = false;
        h.at_once = fewer;
        h.due.broadcast(io);
        return n;
    }

    fn give(ctx: *anyopaque) usize {
        const h: *Ahead = @ptrCast(@alignCast(ctx));
        h.lock.lockUncancelable(io);
        defer h.lock.unlock(io);
        while (h.at_once > 0) {
            const n = h.makeRoom();
            if (n > 0) return n;
        }
        return 0;
    }

    fn bytes(ctx: *anyopaque) usize {
        const h: *Ahead = @ptrCast(@alignCast(ctx));
        h.lock.lockUncancelable(io);
        defer h.lock.unlock(io);
        var n: usize = 0;
        for (h.files) |f| n += if (f == .here) f.here.block.len else 0;
        return n;
    }
};
