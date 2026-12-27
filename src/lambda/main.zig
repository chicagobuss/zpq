//! zpq Lambda binary entry point.
//!
//! Constraints established by docs/lambda_capabilities.md:
//!   - io_uring is unavailable (AWS seccomp returns ENOSYS).
//!   - Kernel is AL2 5.10, not AL2023 6.x — no epoll_pwait2, no clone3.
//!   - epoll/eventfd2/timerfd_create/signalfd4/mlock are allowed.
//!   - SO_ZEROCOPY and TCP_FASTOPEN setsockopt allowed.
//!
//! Lifecycle:
//!   1. Before the first `/next`, open `ZPQ_S3_PRECONNECT` connections (default 4) to the
//!      regional endpoint and park them. Failures are ignored.
//!   2. Receive a request, answer it with `service.handle` over the warm connections and footers,
//!      or split it over other functions with `fanout.zig` if it asks for that.
//!   3. Send the answer, or the error, and wait for the next request.

const std = @import("std");
const zpq = @import("zpq");
const runtime = @import("runtime.zig");
const service = @import("service");
pub const std_options: std.Options = .{ .logFn = zpq.core.remote_url.logFn, .signal_stack_size = zpq.core.spawn.signal_stack_size };

pub fn main(init: std.process.Init) !void {
    zpq.cpu_level.require();
    const allocator = zpq.core.memory.processAllocator(init.gpa);
    const env = init.minimal.environ;
    const io = init.io;
    zpq.local_fs.raiseOpenFileLimit();
    zpq.core.memory.fixHeapThreshold();

    var client = runtime.Client.fromEnv(allocator, env) catch |err| {
        zpq.core.remote_url.stderrPrint("zpq lambda: runtime client init failed: {s}\n", .{@errorName(err)});
        return err;
    };
    defer client.deinit();

    var invoke_pool: zpq.io.invoke.Pool = undefined;
    try invoke_pool.init(allocator);
    defer invoke_pool.deinit();
    var pool: service.PersistentPool = .sized(zpq.core.system.discoverAvailableMemory(env));
    service.preconnectS3(io, allocator, env, &pool);

    while (true) {
        var inv = client.nextInvocation() catch |err| {
            zpq.core.remote_url.stderrPrint("zpq lambda: poll error {s}\n", .{@errorName(err)});
            zpq.clock.sleepNs(std.time.ns_per_s);
            continue;
        };
        defer inv.deinit(allocator);

        // A second short of the invocation's deadline: S3 requests stop there, and the caller hears why rather than
        // nothing when the sandbox is stopped (`Watchdog`).
        const left_ms: ?u64 = if (inv.deadline_ms) |d| @intCast(@max(0, d - zpq.clock.realtimeMs() - 1000)) else null;
        zpq.io.tls.setInvocationDeadline(left_ms);
        defer zpq.io.tls.setInvocationDeadline(null);
        var watchdog: Watchdog = .{ .io = io, .client = &client, .request_id = inv.request_id };
        const watcher: ?std.Thread = if (left_ms) |ms| std.Thread.spawn(.{}, Watchdog.run, .{ &watchdog, ms }) catch
            null else null;
        defer if (watcher) |t| watchdog.stop(t);

        const coordinating = zpq.fanout.isCoordinator(allocator, inv.body);
        const response = (if (coordinating)
            zpq.fanout.handle(io, allocator, env, &invoke_pool, inv.body)
        else
            service.handle(io, allocator, env, inv.body, &pool)) catch |err| {
            var detail: [256]u8 = undefined;
            const message = if (coordinating) invoke_pool.errorMessage(io, err, &detail) else @errorName(err);
            if (watchdog.claim()) client.postError(inv.request_id, "HandlerError", message) catch |perr| {
                zpq.core.remote_url.stderrPrint("zpq lambda: postError failed: {s}\n", .{@errorName(perr)});
            };
            continue;
        };
        defer allocator.free(response);
        if (!watchdog.claim()) {
            zpq.core.remote_url.stderrPrint("zpq lambda: answered past the deadline; the invocation was failed already\n", .{});
            continue;
        }

        // Past the runtime API's limit the caller got AWS's generic payload error and no reason: say why, and how to
        // get the answer instead. One the runtime refuses, or drops while it is sent, is reported the same way.
        if (response.len > runtime.MAX_POST_BYTES) {
            var buf: [256]u8 = undefined;
            const why = std.fmt.bufPrint(&buf, "the response is {d} bytes, past the {d} a Lambda response may be: " ++
                "write the answer to output_url", .{ response.len, runtime.MAX_POST_BYTES }) catch "ResultTooLarge";
            postFailure(&client, inv.request_id, "ResultTooLarge", why);
            continue;
        }
        client.postResponse(inv.request_id, response) catch |err| {
            zpq.core.remote_url.stderrPrint("zpq lambda: postResponse failed: {s}\n", .{@errorName(err)});
            postFailure(&client, inv.request_id, "ResponseNotPosted", @errorName(err));
        };
    }
}

/// Fails the invocation through /error once its deadline is a second away and the handler has not answered: a query
/// still computing then was stopped with the sandbox, and the caller was told nothing. Whichever of it and the loop
/// claims the invocation first posts for it.
const Watchdog = struct {
    io: std.Io,
    client: *runtime.Client,
    request_id: []const u8,
    /// 0 unanswered, 1 claimed by the loop, 2 by the watchdog.
    owner: std.atomic.Value(u32) = .init(0),
    /// Futex word: 1 once the loop is done with the invocation.
    done: std.atomic.Value(u32) = .init(0),

    fn run(self: *Watchdog, ms: u64) void {
        const until = zpq.clock.monoNs() + @as(i64, @intCast(ms * std.time.ns_per_ms));
        while (self.done.load(.acquire) == 0) {
            const left = until - zpq.clock.monoNs();
            if (left <= 0) break;
            self.io.futexWaitTimeout(u32, &self.done.raw, 0, .{ .duration = .{ .raw = .fromNanoseconds(left), .clock = .awake } }) catch {};
        }
        if (self.done.load(.acquire) != 0) return;
        if (self.owner.cmpxchgStrong(0, 2, .acq_rel, .acquire) != null) return;
        postFailure(self.client, self.request_id, "DeadlineExceeded", "the query did not finish within the " ++
            "function's timeout: raise the timeout, or narrow the query (a filter, fewer columns, an output_url)");
    }

    /// Whether the loop may answer the invocation: false once the watchdog has failed it.
    fn claim(self: *Watchdog) bool {
        return self.owner.cmpxchgStrong(0, 1, .acq_rel, .acquire) == null or self.owner.load(.acquire) == 1;
    }

    fn stop(self: *Watchdog, t: std.Thread) void {
        self.done.store(1, .release);
        self.io.futexWake(u32, &self.done.raw, 1);
        t.join();
    }
};

fn postFailure(client: *runtime.Client, request_id: []const u8, error_type: []const u8, message: []const u8) void {
    client.postError(request_id, error_type, message) catch |err| {
        zpq.core.remote_url.stderrPrint("zpq lambda: postError failed: {s}\n", .{@errorName(err)});
    };
}

test {
    // The test-bearing files under this root, listed by build.zig (tests.gen.zig).
    _ = @import("tests.gen.zig");
}
