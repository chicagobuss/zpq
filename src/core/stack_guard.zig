//! How much stack the running thread has left, asked of the OS, never assumed: the one answer every recursive walk over
//! a query's tree and libzpq's choice of thread both read. A query can nest without limit, and the thread that parses
//! it may be a host's own (libzpq runs in the caller's), so the budget is read from the thread.
//!
//! Where the OS cannot be asked (WASI: a guest sees neither the engine's call stack nor its own stack's bounds), there
//! are no bounds: `stackLeft` is null and a `Guard` takes a fixed budget below where it starts.
const std = @import("std");
const builtin = @import("builtin");

extern "c" fn pthread_getattr_np(thread: std.c.pthread_t, attr: *std.c.pthread_attr_t) c_int;
extern "c" fn pthread_attr_getstack(attr: *const std.c.pthread_attr_t, addr: *?*anyopaque, size: *usize) c_int;
extern "c" fn pthread_get_stackaddr_np(thread: std.c.pthread_t) ?*anyopaque;
extern "c" fn pthread_get_stacksize_np(thread: std.c.pthread_t) usize;

/// The running thread's stack, `[low, high)`; it grows down from `high`.
pub const Bounds = struct { low: usize, high: usize };

/// Asked of the OS once per thread: glibc reads /proc/self/maps for the main thread's.
threadlocal var cached: ?Bounds = null;
threadlocal var asked = false;

/// The running thread's stack as the OS reports it, whatever size was requested for it: glibc hands a thread a cached
/// stack up to four times the size asked for, and this reports that stack. Null where the OS does not say.
pub fn threadBounds() ?Bounds {
    if (!asked) {
        asked = true;
        cached = askBounds();
    }
    return cached;
}

/// Bytes of stack below the caller's frame; null without bounds, or when the frame is outside them: the host has
/// switched to a stack of its own (a fiber, a coroutine) whose size nothing here knows.
pub fn stackLeft() ?usize {
    const b = threadBounds() orelse return null;
    const here = @frameAddress();
    if (here <= b.low or here >= b.high) return null;
    return here - b.low;
}

/// Kept below a guard's floor for what runs after a refusal (its report, the unwinding) and for Windows' guard pages.
const margin: usize = 128 << 10;

/// A walk's budget where SP is outside the thread's known bounds (a fiber's stack): small, since its size is unknown.
const foreign_bytes: usize = 32 << 10;

/// A walk's budget with no way to ask the thread and no limit to read.
const last_resort_bytes: usize = 64 << 10;

pub const Guard = struct {
    /// The lowest stack address the walk may reach.
    floor: usize,

    /// A guard for a walk that starts in the caller's frame: it may use three quarters of what is left, keeping at
    /// least `margin` for what runs after it.
    pub fn start() Guard {
        const here = @frameAddress();
        const b = threadBounds() orelse return .{ .floor = here -| fallbackBytes() };
        if (here <= b.low or here >= b.high) return .{ .floor = here -| foreign_bytes };
        return .{ .floor = b.low +| @max((here - b.low) / 4, margin) };
    }

    /// A guard that lets the walk use `bytes` of the stack from the caller's frame, however much the thread has: for
    /// tests, which cannot depend on how deep the C parser before the walk can go.
    pub fn within(bytes: usize) Guard {
        return .{ .floor = @frameAddress() -| bytes };
    }

    /// Whether the walk may go one frame deeper. Cheap enough for every call.
    pub inline fn ok(self: Guard) bool {
        return @frameAddress() > self.floor;
    }
};

fn askBounds() ?Bounds {
    if (!builtin.link_libc) return null;
    switch (builtin.os.tag) {
        .windows => {
            const win = struct {
                extern "kernel32" fn GetCurrentThreadStackLimits(*usize, *usize) callconv(.winapi) void;
            };
            var low: usize = 0;
            var high: usize = 0;
            win.GetCurrentThreadStackLimits(&low, &high);
            if (low == 0 or low >= high) return null;
            return .{ .low = low, .high = high };
        },
        .linux => {
            var attr: std.c.pthread_attr_t = undefined;
            if (pthread_getattr_np(std.c.pthread_self(), &attr) != 0) return null;
            defer _ = std.c.pthread_attr_destroy(&attr);
            var addr: ?*anyopaque = null;
            var size: usize = 0;
            if (pthread_attr_getstack(&attr, &addr, &size) != 0) return null;
            const low = @intFromPtr(addr orelse return null);
            if (size == 0) return null;
            return .{ .low = low, .high = low +| size };
        },
        .macos, .ios, .tvos, .watchos, .visionos => {
            const thread = std.c.pthread_self();
            // macOS gives the stack's highest address and its size.
            const high = @intFromPtr(pthread_get_stackaddr_np(thread) orelse return null);
            const size = pthread_get_stacksize_np(thread);
            if (size == 0 or size >= high) return null;
            return .{ .low = high - size, .high = high };
        },
        else => return null,
    }
}

/// A walk's bytes where the thread cannot be asked: the process's stack limit, as if the walk starts near the top of a
/// stack of that size (true of a main thread), else the last resort.
fn fallbackBytes() usize {
    if (builtin.os.tag == .windows or builtin.os.tag == .wasi) return last_resort_bytes;
    const limit = std.posix.getrlimit(.STACK) catch return last_resort_bytes;
    if (limit.cur == std.posix.RLIM.INFINITY or limit.cur == 0) return last_resort_bytes;
    return @intCast(@min(limit.cur / 4 * 3, std.math.maxInt(usize)));
}

/// For tests: the bytes of stack `function(args)` used below the caller's frame, read as the deepest word its run
/// overwrote on a stack painted from the thread's measured low bound. Only the difference between two runs on one
/// thread means anything: it leaves out the thread's size, its TLS, this frame and whatever else is linked. Null
/// without bounds, or when the run reached the bottom of the stack (the reading is a floor, not a measurement).
pub fn highWater(comptime function: anytype, args: anytype) ?usize {
    const b = threadBounds() orelse return null;
    const here = @frameAddress();
    if (here <= b.low or here >= b.high) return null;
    const word = @sizeOf(usize);
    // A page above the bottom is left as the stack's slack.
    const low = std.mem.alignForward(usize, b.low + 4096, word);
    const words: [*]volatile usize = @ptrFromInt(low);
    const n = paint(words, here);
    if (n == 0) return null;
    @call(.never_inline, function, args);
    var i: usize = 0;
    while (i < n and words[i] == paint_word) i += 1;
    if (i == 0) return null;
    return here - (low + i * word);
}

const paint_word: usize = @truncate(0x5eed_57ac_c0de_d0c5);

/// Paints from `words` up to a little below the painter's own frame, which sits just below the caller's: what
/// `function` then uses starts there. The words painted.
noinline fn paint(words: [*]volatile usize, caller: usize) usize {
    const top = @min(@frameAddress(), caller) -| 1024;
    if (top <= @intFromPtr(words)) return 0;
    const n = (top - @intFromPtr(words)) / @sizeOf(usize);
    for (0..n) |i| words[i] = paint_word;
    return n;
}

/// Dives one frame at a time until the guard stops it; the depth reached.
fn dive(guard: Guard, depth: usize) usize {
    if (!guard.ok()) return depth;
    var pad: [128]u8 = undefined;
    @memset(&pad, @truncate(depth));
    std.mem.doNotOptimizeAway(&pad);
    return dive(guard, depth + 1) +% (pad[0] & 0);
}

/// Dives `depth` frames.
fn diveTo(depth: usize) void {
    if (depth == 0) return;
    var pad: [128]u8 = undefined;
    @memset(&pad, @truncate(depth));
    std.mem.doNotOptimizeAway(&pad);
    @call(.never_inline, diveTo, .{depth - 1});
    std.mem.doNotOptimizeAway(&pad);
}

fn diveFrom(out: *usize, left: *?usize) void {
    out.* = dive(.start(), 0);
    left.* = stackLeft();
}

test "a walk stops at the stack the thread has, read from the thread, and leaves the margin" {
    if (!builtin.link_libc or builtin.os.tag != .linux and !builtin.os.tag.isDarwin()) return error.SkipZigTest;
    // Each guard stops its walk by refusal, within the stack its own thread reports, whatever size was requested.
    for ([_]usize{ 1 << 20, 4 << 20, 16 << 20 }) |size| {
        var depth: usize = 0;
        var left: ?usize = null;
        const t = try std.Thread.spawn(.{ .stack_size = size }, diveFrom, .{ &depth, &left });
        t.join();
        try std.testing.expect(depth > 100);
        try std.testing.expect(left != null);
    }
    // And on this thread's own stack, whose bounds hold the frame.
    const b = threadBounds() orelse return error.TestUnexpectedResult;
    try std.testing.expect(b.low < @frameAddress() and @frameAddress() < b.high);
    const g = Guard.start();
    try std.testing.expect(g.ok());
    try std.testing.expect(g.floor >= b.low + margin);
    try std.testing.expect(dive(g, 0) > 100);
}

test "the high-water mark reads a walk's depth as the stack it used" {
    if (!builtin.link_libc or builtin.os.tag != .linux and !builtin.os.tag.isDarwin()) return error.SkipZigTest;
    const Run = struct {
        fn marks(out: *[2]?usize) void {
            out[0] = highWater(diveTo, .{100});
            out[1] = highWater(diveTo, .{1100});
        }
    };
    var marks: [2]?usize = .{ null, null };
    const t = try std.Thread.spawn(.{ .stack_size = 16 << 20 }, Run.marks, .{&marks});
    t.join();
    const per = (marks[1].? - marks[0].?) / 1000;
    // `dive` keeps a 128-byte pad a frame: the mark grows by at least that much a level, and by no more than a frame.
    try std.testing.expect(per >= 128 and per < 1024);
}
