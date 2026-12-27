//! The connections of a stand-in store (`fake_s3`, `fake_azure`), each served by a thread of its own.
//!
//! A stand-in that can't take a connection ends the test run with a sentence. If it only stopped answering, a client
//! would wait out every time limit it has, and the test would look like a query that hangs.
const std = @import("std");
const posix = if (@import("builtin").os.tag == .windows) @import("win_test_socket.zig") else std.posix;

pub const Connections = struct {
    /// Connections open at once. Every query may bring a pool of its own, and a test may run several at once.
    const most = 256;

    const Place = struct {
        fd: posix.fd_t,
        thread: std.Thread,
        /// Its thread is through with it.
        ended: std.atomic.Value(bool) = .init(false),

        fn free(place: *Place) void {
            place.thread.join();
            _ = posix.system.close(place.fd);
        }
    };

    places: [most]?Place = @splat(null),

    /// The next client of `listener`, or null once `stop` can be read and nobody is waiting.
    pub fn next(listener: posix.fd_t, stop: posix.fd_t) ?posix.fd_t {
        while (true) {
            var pfd = [_]posix.pollfd{
                .{ .fd = listener, .events = posix.POLL.IN, .revents = 0 },
                .{ .fd = stop, .events = posix.POLL.IN, .revents = 0 },
            };
            switch (posix.errno(posix.system.poll(&pfd, pfd.len, -1))) {
                .SUCCESS => {},
                .INTR => continue,
                else => |e| std.debug.panic("the stand-in store can't wait for connections: {t}", .{e}),
            }
            if (pfd[0].revents & posix.POLL.IN == 0) return null;
            const rc = posix.system.accept(listener, null, null);
            switch (posix.errno(rc)) {
                .SUCCESS => return @intCast(rc),
                .INTR, .CONNABORTED, .AGAIN => continue,
                else => |e| std.debug.panic("the stand-in store can't accept a connection: {t}", .{e}),
            }
        }
    }

    /// Have `server.serveConn(fd)` run in a thread. It returns when the connection is of no more use. Only the thread
    /// that accepts calls this.
    pub fn serve(c: *Connections, server: anytype, fd: posix.fd_t) void {
        const place = for (&c.places) |*one| {
            const old = if (one.*) |*old| old else break one;
            if (!old.ended.load(.acquire)) continue;
            old.free();
            break one;
        } else std.debug.panic("the stand-in store has room for {d} connections at once, and one more came", .{most});
        place.* = .{ .fd = fd, .thread = undefined };
        const Serving = struct {
            fn run(with: @TypeOf(server), own: *Place) void {
                with.serveConn(own.fd);
                // The descriptor stays until the place is used again, but the client hears of it now.
                _ = posix.system.shutdown(own.fd, posix.SHUT.RDWR);
                own.ended.store(true, .release);
            }
        };
        place.*.?.thread = std.Thread.spawn(.{}, Serving.run, .{ server, &place.*.? }) catch |err|
            std.debug.panic("the stand-in store can't start a thread for a connection: {t}", .{err});
    }

    /// Wait until the client has closed `fd` or `stopping` is set. Nothing is read, so a client that is still sending
    /// stays blocked.
    pub fn hold(fd: posix.fd_t, stopping: *const std.atomic.Value(bool)) void {
        if (@import("builtin").os.tag == .macos) {
            // A peer's FIN needn't produce POLLHUP while our write half is open. Watch EOF even with
            // unread data. CLEAR keeps those same bytes from waking us again on every wait.
            const queue = std.c.kqueue();
            if (queue < 0) @panic("cannot watch the stand-in store's connection");
            defer _ = std.c.close(queue);
            const watch = [_]std.c.Kevent{.{
                .ident = @intCast(fd),
                .filter = std.c.EVFILT.READ,
                .flags = std.c.EV.ADD | std.c.EV.CLEAR,
                .fflags = 0,
                .data = 0,
                .udata = 0,
            }};
            var event: [1]std.c.Kevent = undefined;
            var changes: []const std.c.Kevent = &watch;
            while (!stopping.load(.acquire)) {
                const n = std.Io.Kqueue.kevent(queue, changes, &event, &.{ .sec = 0, .nsec = 5 * std.time.ns_per_ms }) catch
                    @panic("cannot wait for the stand-in store's connection");
                if (n != 0 and event[0].flags & std.c.EV.EOF != 0) return;
                changes = &.{};
            }
            return;
        }
        // Without RDHUP Linux says nothing of a client that has read everything and closes. `std` doesn't have it there.
        const closed = if (@hasDecl(posix.POLL, "RDHUP"))
            posix.POLL.RDHUP
        else if (@import("builtin").os.tag == .linux)
            std.os.linux.EPOLL.RDHUP
        else
            0; // HUP, which always counts
        while (!stopping.load(.acquire)) {
            var pfd = [_]posix.pollfd{.{ .fd = fd, .events = closed, .revents = 0 }};
            const n = posix.system.poll(&pfd, pfd.len, 5);
            if (posix.errno(n) == .SUCCESS and n > 0) return;
        }
    }

    /// End all of them. Call it when no more are accepted.
    pub fn deinit(c: *Connections) void {
        for (&c.places) |*one| if (one.*) |*place| {
            _ = posix.system.shutdown(place.fd, posix.SHUT.RDWR);
            place.free();
        };
    }
};

test "a stand-in store serves more connections than it has room for at once" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX sockets");
    const Echo = struct {
        served: std.atomic.Value(usize) = .init(0),

        pub fn serveConn(self: *@This(), fd: posix.fd_t) void {
            var byte: [1]u8 = undefined;
            while (posix.system.read(fd, &byte, 1) == 1) {}
            _ = self.served.fetchAdd(1, .release);
        }
    };
    var echo: Echo = .{};
    var all: Connections = .{};
    for (0..2 * Connections.most) |n| {
        var pair: [2]posix.fd_t = undefined;
        if (posix.errno(posix.system.socketpair(posix.AF.UNIX, posix.SOCK.STREAM, 0, &pair)) != .SUCCESS) return error.SkipZigTest;
        all.serve(&echo, pair[0]);
        _ = posix.system.close(pair[1]);
        while (echo.served.load(.acquire) <= n) std.Thread.yield() catch {};
    }
    all.deinit();
    try std.testing.expectEqual(2 * Connections.most, echo.served.load(.monotonic));
}

test "a stand-in store that says nothing notices that its client is done" {
    if (comptime @import("../test_skip.zig").lacks(.linux)) return @import("../test_skip.zig").skipNeeding(.linux, "POLLRDHUP");
    const Silent = struct {
        stopping: std.atomic.Value(bool) = .init(false),
        over: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This(), fd: posix.fd_t) void {
            Connections.hold(fd, &self.stopping);
            self.over.store(true, .release);
        }
    };
    var pair: [2]posix.fd_t = undefined;
    if (posix.errno(posix.system.socketpair(posix.AF.UNIX, posix.SOCK.STREAM, 0, &pair)) != .SUCCESS) return error.SkipZigTest;
    defer for (pair) |fd| {
        _ = posix.system.close(fd);
    };
    var silent: Silent = .{};
    const thread = try std.Thread.spawn(.{}, Silent.run, .{ &silent, pair[0] });
    // As on a TCP connection whose client has closed it with nothing left to read: the other direction stays open.
    _ = posix.system.shutdown(pair[1], posix.SHUT.WR);
    var waited: u32 = 0;
    while (!silent.over.load(.acquire) and waited < 2000) : (waited += 1)
        std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake) catch {};
    const noticed = silent.over.load(.acquire);
    silent.stopping.store(true, .release);
    thread.join();
    try std.testing.expect(noticed);
}
