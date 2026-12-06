//! How much stack the running thread has left, asked of the OS, never assumed: the one answer every recursive walk over
//! a query's tree and libzpq's choice of thread both read. A query can nest without limit, and the thread that parses
//! it may be a host's own (libzpq runs in the caller's), so the budget is read from the thread.
//!
//! Where the OS cannot be asked (WASI: a guest sees neither the engine's call stack nor its own stack's bounds), there
//! are no bounds: `stackLeft` is null and a `Guard` takes a fixed budget below where it starts.
const std = @import("std");
const builtin = @import("builtin");
const test_skip = @import("../test_skip.zig");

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
        return in(b, here);
    }

    fn in(b: Bounds, here: usize) Guard {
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
            // The main thread's stack grows on demand up to its rlimit, and only glibc reports that much: musl reports
            // the pages mapped so far (about 132 KiB at the start), which would refuse every query. Both get the
            // answer glibc gives, read the same way here.
            if (std.os.linux.gettid() == std.os.linux.getpid()) return mainBounds();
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

/// Linux's main thread: the mapping the kernel labels `[stack]` is the stack's top, and it may grow down to the stack
/// rlimit, short of the mapping below it by the kernel's guard gap. Only that mapping grows: a frame in any other (a
/// fiber's, a signal stack) is outside these bounds, so nothing is assumed of it. Null when /proc cannot be read: then
/// the guard takes the rlimit's fallback and no parse is refused for stack.
fn mainBounds() ?Bounds {
    const fd = std.c.open("/proc/self/maps", .{ .ACCMODE = .RDONLY, .CLOEXEC = true });
    if (fd < 0) return null;
    defer _ = std.c.close(fd);
    const limit = std.posix.getrlimit(.STACK) catch return null;
    // Each line is `start-end perms offset dev inode [path]`: the two numbers, and whether the path is `[stack]`.
    const label = "[stack]";
    var buf: [4096]u8 = undefined;
    var field: u2 = 0; // 0: start, 1: end, 2: the rest of the line
    var start: usize = 0;
    var end: usize = 0;
    var below: usize = 0;
    var tail: [label.len]u8 = @splat(0);
    while (true) {
        const n = std.c.read(fd, &buf, buf.len);
        if (n <= 0) return null;
        for (buf[0..@intCast(n)]) |ch| switch (field) {
            0, 1 => {
                const digit: ?u8 = std.fmt.charToDigit(ch, 16) catch null;
                if (digit) |d| {
                    const v = if (field == 0) &start else &end;
                    v.* = v.* *% 16 +% d;
                } else field = if (field == 0 and ch == '-') 1 else 2;
            },
            2 => if (ch == '\n') {
                if (std.mem.eql(u8, &tail, label)) return growable(start, end, below, limit.cur);
                below = end;
                start = 0;
                end = 0;
                tail = @splat(0);
                field = 0;
            } else {
                std.mem.copyForwards(u8, tail[0 .. label.len - 1], tail[1..]);
                tail[label.len - 1] = ch;
            },
            3 => unreachable,
        };
    }
}

/// The kernel keeps this much unmapped below a growing stack (`stack_guard_gap`, 256 pages by default).
const guard_gap: usize = 1 << 20;

/// What the main thread's stack is taken to reach when its rlimit is unlimited or larger: a bound on what a guarded walk
/// may commit, not only on its depth. An unlimited rlimit lets the stack grow until it meets the mapping below, which
/// can be terabytes away; a quarter-kept budget of that is no guard at all. 64 MiB is eight times Linux's default and
/// macOS's hard limit, and every walk zpq admits fits in far less.
const unlimited_stack: usize = 64 << 20;

/// The `[stack]` mapping `[start, high)` grown down as far as `rlimit` lets it, capped at `unlimited_stack` (but never
/// short of what is already mapped), and short of the mapping that ends at `below` by the guard gap.
fn growable(start: usize, high: usize, below: usize, rlimit: std.posix.rlim_t) ?Bounds {
    if (start >= high) return null;
    const want: usize = if (rlimit == std.posix.RLIM.INFINITY) unlimited_stack else @intCast(@min(rlimit, unlimited_stack));
    const size = @max(want, high - start);
    const low = @max(high -| size, below +| guard_gap);
    if (low >= high) return null;
    return .{ .low = low, .high = high };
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
    // At the bottom the run may have gone past it; untouched, it used less than the gap above the painting.
    if (i == 0 or i == n) return null;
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
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "pthread thread stack bounds");
    if (comptime !builtin.link_libc) return error.SkipZigTest;
    if (comptime builtin.os.tag != .linux and !builtin.os.tag.isDarwin()) return error.SkipZigTest;
    // Each guard stops its walk by refusal, within the stack its own thread reports, whatever size was requested.
    for ([_]usize{ 1 << 20, 4 << 20, 16 << 20 }) |size| {
        var depth: usize = 0;
        var left: ?usize = null;
        const t = try std.Thread.spawn(.{ .stack_size = size }, diveFrom, .{ &depth, &left });
        t.join();
        try std.testing.expect(depth > 100);
        try std.testing.expect(left != null);
    }
    // And on this thread's own stack, whose bounds hold the frame. The test runner's is the main thread's, which grows
    // on demand: its bounds reach as far as its rlimit lets it grow, not only the pages mapped so far (musl reports
    // those).
    const b = threadBounds() orelse return error.TestUnexpectedResult;
    try std.testing.expect(b.low < @frameAddress() and @frameAddress() < b.high);
    if (builtin.os.tag == .linux and std.os.linux.gettid() == std.os.linux.getpid()) {
        const limit = try std.posix.getrlimit(.STACK);
        if (limit.cur >= 4 << 20) try std.testing.expect(stackLeft().? >= 2 << 20);
    }
    const g = Guard.start();
    try std.testing.expect(g.ok());
    try std.testing.expect(g.floor >= b.low + margin);
    try std.testing.expect(dive(g, 0) > 100);
}

test "the high-water mark reads a walk's depth as the stack it used" {
    if (comptime test_skip.lacks(.posix)) return test_skip.skipNeeding(.posix, "pthread thread stack bounds");
    if (comptime !builtin.link_libc) return error.SkipZigTest;
    if (comptime builtin.os.tag != .linux and !builtin.os.tag.isDarwin()) return error.SkipZigTest;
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

test "an unlimited or oversized stack rlimit bounds the main thread's stack at a fixed size, never the address space" {
    const mib: usize = 1 << 20;
    const top: usize = 0x7fff_0000_0000;
    // Unlimited, with the mapping below terabytes away (where Linux puts it then): 64 MiB.
    const unlimited = growable(top - 132 * 1024, top, 0x1000_0000, std.posix.RLIM.INFINITY).?;
    try std.testing.expectEqual(@as(usize, 64) * mib, unlimited.high - unlimited.low);
    // Larger than the cap, the same; a stack already mapped past it keeps what is mapped.
    try std.testing.expectEqual(@as(usize, 64) * mib, growable(top - mib, top, 0, 1 << 40).?.high - growable(top - mib, top, 0, 1 << 40).?.low);
    try std.testing.expectEqual(top - 80 * mib, growable(top - 80 * mib, top, 0, std.posix.RLIM.INFINITY).?.low);
    // An ordinary rlimit as it is, and the mapping below with its guard gap stops it.
    try std.testing.expectEqual(top - 8 * mib, growable(top - mib, top, 0, 8 * mib).?.low);
    try std.testing.expectEqual(top - 3 * mib, growable(top - mib, top, top - 4 * mib, 8 * mib).?.low);

    // On this main thread, under an unlimited rlimit (where the hard limit allows it): bounds capped, and a walk that
    // guards by them is refused well within them, not run until memory gives out.
    if (!builtin.link_libc or builtin.os.tag != .linux) return;
    if (std.os.linux.gettid() != std.os.linux.getpid()) return;
    const saved = try std.posix.getrlimit(.STACK);
    if (saved.max != std.posix.RLIM.INFINITY) return;
    try std.posix.setrlimit(.STACK, .{ .cur = std.posix.RLIM.INFINITY, .max = saved.max });
    defer std.posix.setrlimit(.STACK, saved) catch {};
    const bounds = mainBounds() orelse return error.TestUnexpectedResult;
    try std.testing.expect(bounds.low < @frameAddress() and @frameAddress() < bounds.high);
    try std.testing.expect(bounds.high - bounds.low <= 64 * mib + (bounds.high - @frameAddress()));
    try std.testing.expect(dive(Guard.in(bounds, @frameAddress()), 0) > 100);
}

const AltStack = struct {
    var here: usize = 0;
    var fresh: ?Bounds = null;
    var left: ?usize = null;
    var floor: usize = 0;

    fn on(_: std.posix.SIG) callconv(.c) void {
        here = @frameAddress();
        fresh = askBounds();
        left = stackLeft();
        floor = Guard.start().floor;
    }
};

test "a main thread on a stack of its own (a signal stack, a fiber) is not given the main stack's bounds" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "/proc/self/maps main-thread stack bounds");
    if (comptime !builtin.link_libc) return error.SkipZigTest;
    if (std.os.linux.gettid() != std.os.linux.getpid()) return error.SkipZigTest;
    const posix = std.posix;
    // A 64 KiB mapping, with nothing mapped right below it, as a signal stack.
    const size: usize = 64 << 10;
    const map = try posix.mmap(null, size, .{ .READ = true, .WRITE = true }, .{ .TYPE = .PRIVATE, .ANONYMOUS = true }, -1, 0);
    defer posix.munmap(map);
    var old_stack: posix.stack_t = undefined;
    try posix.sigaltstack(&.{ .sp = map.ptr, .flags = 0, .size = size }, &old_stack);
    defer posix.sigaltstack(&old_stack, null) catch {};
    var old: posix.Sigaction = undefined;
    const act: posix.Sigaction = .{ .handler = .{ .handler = AltStack.on }, .mask = posix.sigemptyset(), .flags = posix.SA.ONSTACK };
    posix.sigaction(.USR1, &act, &old);
    defer posix.sigaction(.USR1, &old, null);
    try posix.raise(.USR1);
    const lo = @intFromPtr(map.ptr);
    try std.testing.expect(AltStack.here > lo and AltStack.here < lo + size);
    // Asked there, the main thread's bounds are still its `[stack]`'s, which do not hold the signal stack's frame...
    const b = AltStack.fresh orelse return error.TestUnexpectedResult;
    try std.testing.expect(AltStack.here < b.low or AltStack.here >= b.high);
    // ...so nothing is assumed left, and a walk there may use what a foreign stack gets, within the 64 KiB.
    try std.testing.expectEqual(@as(?usize, null), AltStack.left);
    // (`Guard.start` measures from its own frame, a little below the handler's.)
    try std.testing.expect(AltStack.floor >= AltStack.here - foreign_bytes - 4096);
    try std.testing.expect(AltStack.floor > lo);
}
