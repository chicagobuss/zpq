//! Many local files are described one after another, and of files that aren't in memory each footer waits for the disk
//! alone. A disk can do far more at once. So as soon as one had to be waited for, some threads look at the footers of
//! the files to come, and the system keeps what they read.
//!
//! Nothing is handed over: the files are still described in their order, by one thread, whether anybody looked at them
//! before or not. What the threads hold open may be what the system then has no more of; so where a file can't be
//! opened, they are sent away and it is tried again. So no answer, no error and no use of memory depends on this.
const std = @import("std");
const builtin = @import("builtin");
const fs = @import("host.zig").Fs;
const local = @import("local.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const spawn = @import("../../core/spawn.zig").spawn;

pub const Warm = struct {
    paths: []const []const u8,
    threads: [at_once]std.Thread = undefined,
    running: usize = 0,
    next: std.atomic.Value(usize) = .init(0),
    /// They are to go, and don't come back.
    over: std.atomic.Value(bool) = .init(false),
    /// How often the process waited for a page before the first file.
    waited: isize,

    /// They wait and hardly compute, so this doesn't go by the processors.
    const at_once = 16;
    /// The system adds up a lot to say how often it waited, about as much as it costs to open a file. So it is asked
    /// at the first file and then at every sixteenth.
    const asked_every = 16;

    pub fn init(paths: []const []const u8) Warm {
        return .{ .paths = paths, .waited = waits() };
    }

    /// File `i` was described. `w` has to stay where it is until `deinit`.
    pub fn described(w: *Warm, i: usize) void {
        if (w.running > 0 or w.over.load(.monotonic) or i % asked_every != 0 or w.paths.len - i < 3 or waits() == w.waited) return;
        w.next.store(i + 1, .monotonic);
        for (&w.threads) |*thread| {
            thread.* = spawn(.{ .stack_size = 1 << 20 }, look, .{w}) catch return;
            w.running += 1;
        }
    }

    /// Open the file at `path`, as if nobody else had any open.
    pub fn map(w: *Warm, path: []const u8) !fs.Mapped {
        return local.map(path, null) catch |err| {
            if (w.running == 0) return err;
            w.deinit();
            return local.map(path, null);
        };
    }

    pub fn deinit(w: *Warm) void {
        w.over.store(true, .monotonic);
        for (w.threads[0..w.running]) |thread| thread.join();
        w.running = 0;
    }

    fn look(w: *Warm) void {
        while (!w.over.load(.monotonic)) {
            const i = w.next.fetchAdd(1, .monotonic);
            if (i >= w.paths.len) return;
            // What is the matter with a file is said when it is described.
            const file = fs.mapFile(w.paths[i]) catch continue;
            defer file.unmap();
            const footer = metadata.footerOf(file.bytes) catch continue;
            var at: usize = 0;
            while (at < footer.len and !w.over.load(.monotonic)) : (at += std.heap.page_size_min) {
                std.mem.doNotOptimizeAway(footer[at]);
            }
        }
    }

    /// Windows doesn't say, so there nobody looks ahead.
    fn waits() isize {
        if (builtin.os.tag == .windows or builtin.os.tag == .wasi) return 0;
        return std.posix.getrusage(std.posix.rusage.SELF).majflt;
    }
};

test "files are looked at ahead once one had to be waited for, whatever is the matter with them" {
    const t = std.testing;
    const good = "ci/fixtures/parquet/bloom_keys.parquet";
    const paths = [_][]const u8{ good, "ci/fixtures/parquet/not_there.parquet", "build.zig", "src" } ++
        @as([46][]const u8, @splat(good));
    {
        // Few are left, so it isn't worth it; and between two questions nobody notices.
        var w: Warm = .init(&paths);
        defer w.deinit();
        w.waited = -1;
        w.described(paths.len - 2);
        try t.expectEqual(0, w.running);
        w.described(1);
        try t.expectEqual(0, w.running);
    }
    var w: Warm = .init(&paths);
    defer w.deinit();
    w.waited = -1;
    w.described(0);
    if (builtin.os.tag == .windows or builtin.single_threaded) return;
    try t.expect(w.running > 0);
    const running = w.running;
    // The threads stay the same, however many files are waited for.
    w.waited = -1;
    w.described(Warm.asked_every);
    try t.expectEqual(running, w.running);
    w.deinit();
    try t.expectEqual(0, w.running);
    w.described(2 * Warm.asked_every);
    try t.expectEqual(0, w.running);
}

test "what is held open to look ahead is no reason that a file can't be opened" {
    const t = std.testing;
    const posix = std.posix;
    if (posix.rlimit_resource == void or builtin.single_threaded) return error.SkipZigTest;
    const good = "ci/fixtures/parquet/bloom_keys.parquet";
    const paths: [4000][]const u8 = @splat(good);
    // As many as are open by now, and one more. A file may need two while it is opened.
    const before = try posix.getrlimit(.NOFILE);
    defer posix.setrlimit(.NOFILE, before) catch {};
    var most: posix.rlim_t = 3;
    while (true) : (most += 1) {
        try posix.setrlimit(.NOFILE, .{ .cur = most, .max = before.max });
        (local.map(good, null) catch continue).unmap();
        break;
    }
    var again: usize = 0;
    for (0..20) |_| {
        var w: Warm = .init(&paths);
        defer w.deinit();
        w.waited = -1;
        w.described(0);
        for (paths[0..200]) |path| (try w.map(path)).unmap();
        again += @intFromBool(w.over.load(.monotonic));
        try t.expectError(error.FileNotFound, w.map("ci/fixtures/parquet/not_there.parquet"));
        try t.expectEqual(0, w.running);
    }
    // Otherwise this test says nothing.
    try t.expect(again > 0);
}
