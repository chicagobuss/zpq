//! libzpq: zpq's JSON request handler (the Lambda's request and response schema) behind a C ABI. See include/zpq.h.
//!
//! A context holds what outlives one request: the allocator, the `std.Io` executor, the S3 connection pool and footer
//! cache, and the ceiling on its queries' declared memory budgets. Each `zpq_run` reads the process environment at
//! call time, as the CLI does at start, for S3 credentials, endpoint and region. Process-wide state outside any
//! context is limited to caches that are set once and then only read: the TLS client contexts (CA stores), and probes
//! of the kernel's io_uring and of the gzip backend.

const std = @import("std");
const zpq = @import("zpq");
const service = @import("service");
const Admission = service.Admission;
const Budget = @import("budget.zig").Budget;
const Claim = @import("budget.zig").Claim;
const c = std.c;
const arrow = @import("arrow.zig");

/// malloc and free, so a host's leak checker (ASan, valgrind) sees every allocation.
const gpa = std.heap.c_allocator;

pub const std_options: std.Options = .{ .logFn = zpq.core.remote_url.logFn, .signal_stack_size = zpq.core.spawn.signal_stack_size };

/// The status codes of include/zpq.h. Stable: a value is never reused for another meaning.
pub const Status = enum(c_int) {
    ok = 0,
    einval = -1,
    enomem = -2,
    eclosed = -3,
    einternal = -4,
};

/// Every `std.Io.Threaded` installs do-nothing SIGIO and SIGPIPE handlers at init and restores what it found at
/// deinit, so contexts whose lives overlap undid each other: closing one put back the host's default SIGPIPE under
/// another still running. The process holds one count instead: the first open keeps the dispositions the host had,
/// the last close restores them, unless the host installed its own meanwhile. zpq's own sockets never raise SIGPIPE
/// whatever the disposition (`tls.sendNoSignal`).
const signals = struct {
    const posix = std.posix;
    const Saved = if (posix.Sigaction == void) void else posix.Sigaction;
    var lock: c.pthread_mutex_t = .{};
    var count: usize = 0;
    var host_io: Saved = undefined;
    var host_pipe: Saved = undefined;
    var ours: Saved = undefined;

    /// A new executor. It installs its handlers under the lock: another open or close at the same time would take them
    /// for the host's.
    fn init() std.Io.Threaded {
        _ = c.pthread_mutex_lock(&lock);
        defer _ = c.pthread_mutex_unlock(&lock);
        var out: std.Io.Threaded = .init(gpa, .{});
        if (Saved == void or !out.have_signal_handler) return out;
        if (count == 0) {
            if (@TypeOf(out.old_sig_io) != void) host_io = out.old_sig_io;
            if (@TypeOf(out.old_sig_pipe) != void) host_pipe = out.old_sig_pipe;
            posix.sigaction(.PIPE, null, &ours);
        } else {
            // The host may have installed its own since the first open.
            if (@TypeOf(out.old_sig_io) != void) posix.sigaction(.IO, &out.old_sig_io, null);
            if (@TypeOf(out.old_sig_pipe) != void) posix.sigaction(.PIPE, &out.old_sig_pipe, null);
        }
        count += 1;
        out.have_signal_handler = false;
        return out;
    }

    fn release() void {
        if (Saved == void) return;
        _ = c.pthread_mutex_lock(&lock);
        defer _ = c.pthread_mutex_unlock(&lock);
        if (count == 0) return;
        count -= 1;
        if (count != 0) return;
        if (@TypeOf(std.Io.Threaded.init_single_threaded.old_sig_io) != void) restore(.IO, &host_io);
        if (@TypeOf(std.Io.Threaded.init_single_threaded.old_sig_pipe) != void) restore(.PIPE, &host_pipe);
    }

    fn restore(sig: posix.SIG, host: *const posix.Sigaction) void {
        var cur: posix.Sigaction = undefined;
        posix.sigaction(sig, null, &cur);
        if (cur.handler.handler == ours.handler.handler) posix.sigaction(sig, host, null);
    }
};

pub const Ctx = struct {
    threaded: std.Io.Threaded,
    pool: service.PersistentPool,
    /// The ceiling every query's budget is reserved from.
    budget: Budget,
    /// How long a query waits for its budget when its request does not say; null: as long as it takes, but see
    /// `Budget.patience_ms`.
    budget_wait_ms: ?u64,
    /// So much of what queries free may stay for the next ones.
    keep_memory: usize,
    /// Guards `inflight`, `streams` and `closing`.
    lock: c.pthread_mutex_t = .{},
    cond: c.pthread_cond_t = .{},
    /// `zpq_run` calls between their admission and their return, and streams until their last batch is made.
    inflight: usize = 0,
    /// The `arrow.State` of those streams.
    streams: std.DoublyLinkedList = .{},
    runners: Runners = .{},
    /// Set by `zpq_shutdown` (and so by `zpq_close`): new calls are refused with ZPQ_ECLOSED.
    closing: bool = false,

    fn admission(self: *Ctx) Admission {
        return .{ .ctx = self, .acquireFn = admit, .releaseFn = release, .ceiling = self.budget.ceiling };
    }

    fn admit(ptr: *anyopaque, asked: ?usize, wait_ms: ?u64, held: *Admission.Held) Admission.Refusal!usize {
        const self: *Ctx = @ptrCast(@alignCast(ptr));
        var claim: Claim = .{};
        self.budget.enqueue(&claim);
        return self.budget.acquire(&claim, asked, wait_ms orelse self.budget_wait_ms, held);
    }

    fn release(ptr: *anyopaque, bytes: usize) void {
        const self: *Ctx = @ptrCast(@alignCast(ptr));
        self.budget.release(bytes);
    }

    fn admitStream(ptr: *anyopaque, asked: ?usize, wait_ms: ?u64, held: *Admission.Held) Admission.Refusal!usize {
        const state: *arrow.State = @ptrCast(@alignCast(ptr));
        const self: *Ctx = @ptrCast(@alignCast(state.context));
        return self.budget.acquire(&state.claim, asked, wait_ms orelse self.budget_wait_ms, held);
    }

    fn releaseStream(ptr: *anyopaque, _: usize) void {
        const state: *arrow.State = @ptrCast(@alignCast(ptr));
        state.budget.leave(&state.claim);
    }

    /// Count a call in, with its stream if it has one, unless the context is closing.
    fn enter(self: *Ctx, stream: ?*arrow.State) bool {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        if (self.closing) return false;
        self.inflight += 1;
        if (stream) |state| self.streams.append(&state.node);
        return true;
    }

    /// Refuse new calls and wake the queries waiting for their budget, which return ZPQ_ECLOSED. Running queries go
    /// on. The context stays valid, so a host can drain its own calls before `zpq_close`. Idempotent.
    fn shutdown(self: *Ctx) void {
        _ = c.pthread_mutex_lock(&self.lock);
        self.closing = true;
        _ = c.pthread_mutex_unlock(&self.lock);
        self.budget.close();
    }

    fn leave(self: *Ctx, stream: ?*arrow.State) void {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        if (stream) |state| self.streams.remove(&state.node);
        self.inflight -= 1;
        if (self.inflight == 0) _ = c.pthread_cond_broadcast(&self.cond);
    }
};

/// The options `zpq_open` takes. Unknown fields are an error: a misspelt option should not be silently ignored.
const Options = struct {
    /// The context's ceiling on its queries' declared budgets: bytes, or a size string ("2GB"). Absent: the memory
    /// available, the CLI's default, so one query alone gets what `zpq query` would.
    max_memory: ?std.json.Value = null,
    /// How much freed memory may stay for the next query while none runs: bytes, or a size string. At most the ceiling.
    keep_memory: ?std.json.Value = null,
    /// How long a query waits for its budget when its request names no `budget_wait_ms`. Absent: as long as it takes.
    budget_wait_ms: ?std.json.Value = null,
    /// How deep a SQL query's expressions may nest, as DuckDB counts them (its `max_expression_depth`, default 1000): a
    /// whole number of levels, 1 or more. It lengthens the chains a query may hold and nothing that nests, so raising
    /// it cannot move a crash point. A context's option, not a request's: the service skips such a field.
    max_expression_depth: ?std.json.Value = null,
    /// Open connections to the S3 endpoint as the context opens (`ZPQ_S3_PRECONNECT` of them, default 4), as the
    /// Lambda does during init, so the first queries find them ready. Off by default.
    preconnect: bool = false,
};

/// `Options` as a context uses them.
const Parsed = struct {
    ceiling: ?usize = null,
    keep_memory: ?usize = null,
    budget_wait_ms: ?u64 = null,
    max_expression_depth: ?u32 = null,
    preconnect: bool = false,
};

/// `keep_memory` where the host doesn't say, but never more than a quarter of the ceiling.
const default_keep_memory: usize = 256 << 20;

fn parseOptions(text: []const u8) !Parsed {
    const trimmed = std.mem.trim(u8, text, " \t\r\n");
    if (trimmed.len == 0) return .{};
    const parsed = try std.json.parseFromSlice(Options, gpa, trimmed, .{});
    defer parsed.deinit();
    const ceiling: ?usize = if (parsed.value.max_memory) |v| switch (v) {
        .null => null,
        .integer => |n| if (n > 0) @intCast(n) else return error.BadMaxMemory,
        // "0MB" is the 0 the integer form refuses: a ceiling no query fits under.
        .string => |str| switch (try zpq.core.system.parseSizeString(str)) {
            0 => return error.BadMaxMemory,
            else => |n| n,
        },
        else => return error.BadMaxMemory,
    } else null;
    const keep: ?usize = if (parsed.value.keep_memory) |v| switch (v) {
        .null => null,
        .integer => |n| if (n >= 0) @intCast(n) else return error.BadKeepMemory,
        .string => |str| try zpq.core.system.parseSizeString(str),
        else => return error.BadKeepMemory,
    } else null;
    const wait: ?u64 = if (parsed.value.budget_wait_ms) |v| switch (v) {
        .null => null,
        .integer => |n| if (n >= 0) @intCast(n) else return error.BadBudgetWait,
        else => return error.BadBudgetWait,
    } else null;
    const depth: ?u32 = if (parsed.value.max_expression_depth) |v| switch (v) {
        .null => null,
        .integer => |n| if (n >= 1 and n <= std.math.maxInt(u32)) @intCast(n) else return error.BadMaxExpressionDepth,
        else => return error.BadMaxExpressionDepth,
    } else null;
    return .{
        .ceiling = ceiling,
        .keep_memory = keep,
        .budget_wait_ms = wait,
        .max_expression_depth = depth,
        .preconnect = parsed.value.preconnect,
    };
}

export fn zpq_open(options_json: ?[*:0]const u8, out_ctx: ?*?*Ctx, out_error: ?*?[*:0]u8) c_int {
    if (out_error) |e| e.* = null;
    if (out_ctx) |o| o.* = null;
    const out = out_ctx orelse return fail(out_error, .einval, "NullOutContext");
    const opts = parseOptions(if (options_json) |o| std.mem.span(o) else "") catch |err| return switch (err) {
        error.OutOfMemory => fail(out_error, .enomem, @errorName(err)),
        else => fail(out_error, .einval, @errorName(err)),
    };
    const env = processEnviron();
    const ceiling = opts.ceiling orelse zpq.core.system.discoverAvailableMemory(env);
    const keep_memory = @min(opts.keep_memory orelse @min(default_keep_memory, ceiling / 4), ceiling);
    zpq.core.memory.keepMore(keep_memory) catch |err| return fail(out_error, .einval, @errorName(err));
    const ctx = gpa.create(Ctx) catch {
        zpq.core.memory.keepLess(keep_memory);
        return fail(out_error, .enomem, "OutOfMemory");
    };
    ctx.* = .{
        .threaded = signals.init(),
        .pool = .sized(ceiling),
        .budget = .init(ceiling),
        .budget_wait_ms = opts.budget_wait_ms,
        .keep_memory = keep_memory,
    };
    ctx.pool.worker_io = ctx.threaded.io();
    ctx.pool.per_call_stats = false;
    // A request that names no max_memory takes the whole ceiling, as the CLI takes all it may.
    ctx.pool.query_memory = ceiling;
    ctx.pool.admission = ctx.admission();
    // Always the context's own: a libzpq refusal names the option, and the operator's environment does not reach it.
    ctx.pool.max_expression_depth = opts.max_expression_depth orelse zpq.core.limits.default.max_expression_depth;
    // Ready before any call: every query, the first ones included, gets the footer cache.
    ctx.pool.warm(gpa) catch |err| {
        zpq.core.memory.keepLess(keep_memory);
        ctx.threaded.deinit();
        signals.release();
        gpa.destroy(ctx);
        const status: Status = if (err == error.OutOfMemory) .enomem else .einternal;
        return fail(out_error, status, @errorName(err));
    };
    // Only when asked: a host that never touches S3 should not open connections to it. zpq_close joins them.
    if (opts.preconnect) service.preconnectS3(ctx.threaded.io(), gpa, env, &ctx.pool);
    // Scan threads and worker regions persist across this context's queries; the last close releases them.
    zpq.core.spawn.retainPool();
    out.* = ctx;
    return @backingInt(Status.ok);
}

export fn zpq_run(
    ctx: ?*Ctx,
    request_json: ?[*]const u8,
    len: usize,
    out_json: ?*?[*:0]u8,
    out_len: ?*usize,
) c_int {
    // Every output the caller gave is cleared first, so no return leaves a stale one behind.
    if (out_json) |o| o.* = null;
    if (out_len) |l| l.* = 0;
    const self = ctx orelse return fail(out_json, .einval, "NullContext");
    if (out_json == null) return @backingInt(Status.einval);
    if (len > std.math.maxInt(isize)) return fail(out_json, .einval, "BadLength");
    const request = request_json orelse if (len == 0) "" else return fail(out_json, .einval, "NullRequest");
    const body: []const u8 = request[0..len];
    if (!self.enter(null)) return fail(out_json, .eclosed, "Closed");
    defer self.leave(null);

    var call: Call = .{ .ctx = self, .body = body };
    defer call.publication.abort();
    if ((zpq.core.stack_guard.stackLeft() orelse 0) >= inline_stack) call.run() else {
        self.runners.run(&call) catch return fail(out_json, .einternal, "ThreadSpawnFailed");
    }
    var response = call.result catch |err|
        return switch (err) {
            error.OutOfMemory => @backingInt(Status.enomem),
            error.ContextClosed => fail(out_json, .eclosed, "Closed"),
            else => fail(out_json, .einternal, @errorName(err)),
        };
    // The response is already the C heap's (`gpa` is `c_allocator`): grown by its NUL and handed over, not copied,
    // so a large answer is not held twice.
    var buf: [*]u8 = @ptrCast(c.realloc(response.ptr, response.len + 1) orelse {
        gpa.free(response);
        return @backingInt(Status.enomem);
    });
    // Publish only after the final response allocation, including its C terminator, has succeeded.
    call.publication.commit(self.threaded.io()) catch |err| {
        c.free(buf);
        response = service.publicationError(gpa, err) catch return @backingInt(Status.enomem);
        buf = @ptrCast(c.realloc(response.ptr, response.len + 1) orelse {
            gpa.free(response);
            return @backingInt(Status.enomem);
        });
    };
    buf[response.len] = 0;
    out_json.?.* = buf[0..response.len :0].ptr;
    if (out_len) |l| l.* = response.len;
    return @backingInt(Status.ok);
}

/// The request selects Arrow by this entry point. The context counts the producer until it finishes.
export fn zpq_run_arrow(ctx: ?*Ctx, request_json: ?[*]const u8, len: usize, out_stream: ?*arrow.Stream, out_error: ?*?[*:0]u8) c_int {
    if (out_error) |out| out.* = null;
    if (out_stream) |out| out.* = .{};
    const self = ctx orelse return fail(out_error, .einval, "NullContext");
    const out = out_stream orelse return fail(out_error, .einval, "NullStream");
    if (len > std.math.maxInt(isize)) return fail(out_error, .einval, "BadLength");
    const req = request_json orelse if (len == 0) "" else return fail(out_error, .einval, "NullRequest");
    const body = gpa.dupe(u8, req[0..len]) catch return @backingInt(Status.enomem);
    const state = gpa.create(arrow.State) catch {
        gpa.free(body);
        return @backingInt(Status.enomem);
    };
    state.* = .{ .context = self, .budget = &self.budget, .body = body };
    if (!self.enter(state)) {
        state.destroy();
        return fail(out_error, .eclosed, "Closed");
    }
    // In line from now on, whenever its thread gets to run: streams get their memory in the order they're opened.
    self.budget.enqueue(&state.claim);
    state.thread = zpq.core.spawn.spawn(.{ .stack_size = request_stack_size }, arrowProducer, .{state}) catch {
        self.budget.leave(&state.claim);
        self.leave(state);
        state.destroy();
        return fail(out_error, .einternal, "ThreadSpawnFailed");
    };
    out.* = state.stream();
    return @backingInt(Status.ok);
}

fn arrowProducer(state: *arrow.State) void {
    const ctx: *Ctx = @ptrCast(@alignCast(state.context));
    defer ctx.leave(state);
    const answer = service.handleWithColumns(ctx.threaded.io(), gpa, processEnviron(), state.body, &ctx.pool, null, .{
        .out = state.batches(),
        .limit = &state.charge.cap,
        .admission = .{
            .ctx = state,
            .acquireFn = Ctx.admitStream,
            .releaseFn = Ctx.releaseStream,
            .ceiling = ctx.budget.ceiling,
        },
    });
    // Before the reader sees the end. A request that is refused by name is still in line.
    ctx.budget.leave(&state.claim);
    const response = answer catch |err| {
        // It waited for its memory when the context shut down.
        const text = if (err == error.ContextClosed) arrow.State.closed_text else @errorName(err);
        return state.finish(text, err == error.OutOfMemory);
    };
    defer gpa.free(response);
    // Rows go out by the stream, and what is left to answer is an empty object or an error.
    state.finish(if (std.mem.eql(u8, response, "{}")) null else response, false);
}

/// The stack a request runs on: the CLI's main-thread default, which the parser depth caps (`MAX_GROUP_DEPTH`,
/// `ExpressionTooDeep`) are sized against. Reserved, not committed, so an idle page costs nothing.
const request_stack_size = 8 << 20;

/// Stack a caller's thread must have left for a request to run on it: well past what the depth caps let a request
/// reach (a filter nested to its cap takes about 256 KiB). A thread with less, or one whose bounds the OS does not give
/// or whose frame is outside them (a fiber the host switched to), hands the request to `Runners`.
const inline_stack = 4 << 20;

/// One request, run on a thread of zpq's own rather than the caller's: a host thread's stack can be far smaller (musl
/// gives 128 KiB, a JVM 512 KiB), and a filter nested within the depth cap overflowed it and killed the process.
const Call = struct {
    ctx: *Ctx,
    body: []const u8,
    publication: zpq.output_publication.OutputPublication = .{},
    result: @typeInfo(@TypeOf(service.handle)).@"fn".return_type.? = undefined,
    next: ?*Call = null,
    finished: bool = false,

    fn run(call: *Call) void {
        call.result = service.handleStaged(
            call.ctx.threaded.io(),
            gpa,
            processEnviron(),
            call.body,
            &call.ctx.pool,
            &call.publication,
        );
    }
};

/// A context's request threads, kept between calls: spawning one per call cost more than a cached count(*) does. A
/// call goes to an idle thread, or a new one when none is; concurrent calls run concurrently, as on the callers'
/// threads they did. The threads end at `zpq_close`, after every call has returned.
const Runners = struct {
    lock: c.pthread_mutex_t = .{},
    /// A call is queued, or the context is closing.
    work: c.pthread_cond_t = .{},
    /// A call finished.
    done: c.pthread_cond_t = .{},
    queue: ?*Call = null,
    /// Threads waiting for work, and how many of them have been signalled one call each.
    idle: usize = 0,
    signalled: usize = 0,
    threads: std.ArrayList(std.Thread) = .empty,
    closing: bool = false,

    fn run(self: *Runners, call: *Call) error{ThreadSpawnFailed}!void {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        call.next = self.queue;
        self.queue = call;
        if (self.idle > self.signalled) {
            self.signalled += 1;
            _ = c.pthread_cond_signal(&self.work);
        } else spawn: {
            self.threads.ensureUnusedCapacity(gpa, 1) catch break :spawn;
            const t = zpq.core.spawn.spawn(.{ .stack_size = request_stack_size }, loop, .{self}) catch break :spawn;
            self.threads.appendAssumeCapacity(t);
        }
        // Without a thread to take it, a call is withdrawn rather than left to wait for one.
        if (self.threads.items.len == 0) {
            self.queue = call.next;
            return error.ThreadSpawnFailed;
        }
        while (!call.finished) _ = c.pthread_cond_wait(&self.done, &self.lock);
    }

    fn loop(self: *Runners) void {
        _ = c.pthread_mutex_lock(&self.lock);
        defer _ = c.pthread_mutex_unlock(&self.lock);
        while (true) {
            while (self.queue == null and !self.closing) {
                self.idle += 1;
                _ = c.pthread_cond_wait(&self.work, &self.lock);
                self.idle -= 1;
                if (self.signalled > 0) self.signalled -= 1;
            }
            const call = self.queue orelse return;
            self.queue = call.next;
            _ = c.pthread_mutex_unlock(&self.lock);
            call.run();
            _ = c.pthread_mutex_lock(&self.lock);
            call.finished = true;
            _ = c.pthread_cond_broadcast(&self.done);
        }
    }

    /// Ends every thread; no call may be running or start.
    fn stop(self: *Runners) void {
        _ = c.pthread_mutex_lock(&self.lock);
        self.closing = true;
        _ = c.pthread_cond_broadcast(&self.work);
        _ = c.pthread_mutex_unlock(&self.lock);
        for (self.threads.items) |t| t.join();
        self.threads.deinit(gpa);
    }
};

/// Return `status`, with `{"error":"<kind>","reason":"<reason>"}` in `*out` when the caller gave one and it can be
/// allocated. ENOMEM carries none: there may be no memory to describe it with.
fn fail(out: ?*?[*:0]u8, status: Status, reason: []const u8) c_int {
    const o = out orelse return @backingInt(status);
    const kind = switch (status) {
        .einval => "invalid_argument",
        .eclosed => "closed",
        .einternal => "internal",
        .ok, .enomem => return @backingInt(status),
    };
    const text = std.fmt.allocPrintSentinel(gpa, "{{\"error\":\"{s}\",\"reason\":\"{s}\"}}", .{ kind, reason }, 0) catch
        return @backingInt(status);
    o.* = text.ptr;
    return @backingInt(status);
}

export fn zpq_free(json: ?[*:0]u8) void {
    c.free(json);
}

export fn zpq_shutdown(ctx: ?*Ctx) void {
    (ctx orelse return).shutdown();
}

export fn zpq_close(ctx: ?*Ctx) void {
    const self = ctx orelse return;
    // Queries waiting for their budget leave first, with ZPQ_ECLOSED; then the running ones finish. Streams end where
    // they are, since they may wait for a reader who is waiting for this.
    self.shutdown();
    _ = c.pthread_mutex_lock(&self.lock);
    var next = self.streams.first;
    while (next) |node| : (next = node.next) @as(*arrow.State, @fieldParentPtr("node", node)).close();
    while (self.inflight > 0) _ = c.pthread_cond_wait(&self.cond, &self.lock);
    _ = c.pthread_mutex_unlock(&self.lock);
    self.runners.stop();
    self.pool.deinit();
    // While there are threads to share this.
    zpq.core.memory.keepLess(self.keep_memory);
    _ = zpq.core.spawn.releasePool();
    self.threaded.deinit();
    signals.release();
    gpa.destroy(self);
}

/// libzpq's ABI version: bumped when a signature or the meaning of a status code changes.
export fn zpq_abi_version() c_int {
    return 1;
}

export fn zpq_strerror(status: c_int) [*:0]const u8 {
    const s = std.enums.fromInt(Status, status) orelse return "unknown status";
    return switch (s) {
        .ok => "ok",
        .einval => "invalid argument",
        .enomem => "out of memory",
        .eclosed => "context is closed",
        .einternal => "internal failure",
    };
}

/// The process environment as it is now (libc's `environ`). After `clearenv()` glibc leaves `environ` NULL, which
/// std declares as never null: read it through an optional instead, and treat NULL as an empty environment.
fn processEnviron() std.process.Environ {
    const environ_ptr = @extern(*?[*:null]const ?[*:0]const u8, .{ .name = "environ" });
    const live = environ_ptr.* orelse return .{ .block = .{ .slice = &no_environ } };
    return .{ .block = .{ .slice = std.mem.span(live) } };
}

const no_environ = [_:null]?[*:0]const u8{};

const testing = std.testing;

test {
    // The test-bearing files under this root, listed by build.zig (tests.gen.zig).
    _ = @import("tests.gen.zig");
}

test "options: a ceiling, a wait, nothing, or an error" {
    try testing.expectEqual(Parsed{}, try parseOptions(""));
    try testing.expectEqual(Parsed{}, try parseOptions("{}"));
    try testing.expectEqual(@as(?usize, 1 << 20), (try parseOptions("{\"max_memory\": 1048576}")).ceiling);
    try testing.expect((try parseOptions("{\"max_memory\": \"2GB\"}")).ceiling.? > 1 << 30);
    try testing.expectEqual(@as(?u64, 250), (try parseOptions("{\"budget_wait_ms\": 250}")).budget_wait_ms);
    try testing.expectError(error.UnknownField, parseOptions("{\"max_mem\": 1}"));
    try testing.expectError(error.BadMaxMemory, parseOptions("{\"max_memory\": -1}"));
    try testing.expectError(error.BadBudgetWait, parseOptions("{\"budget_wait_ms\": -1}"));
    try testing.expectError(error.BadBudgetWait, parseOptions("{\"budget_wait_ms\": \"1s\"}"));
}

test "options: keep_memory is a size, and 0 is one" {
    try testing.expectEqual(@as(?usize, null), (try parseOptions("{}")).keep_memory);
    try testing.expectEqual(@as(?usize, 0), (try parseOptions("{\"keep_memory\": 0}")).keep_memory);
    try testing.expectEqual(@as(?usize, 0), (try parseOptions("{\"keep_memory\": \"0MB\"}")).keep_memory);
    try testing.expectEqual(@as(?usize, 1 << 20), (try parseOptions("{\"keep_memory\": 1048576}")).keep_memory);
    try testing.expect((try parseOptions("{\"keep_memory\": \"2GB\"}")).keep_memory.? > 1 << 30);
    for ([_][]const u8{ "-1", "1.5", "true" }) |bad| {
        var buf: [64]u8 = undefined;
        const text = try std.fmt.bufPrint(&buf, "{{\"keep_memory\": {s}}}", .{bad});
        try testing.expectError(error.BadKeepMemory, parseOptions(text));
    }
    // Never more than the ceiling, and where the host doesn't say, no more than a quarter of it.
    for ([_]struct { [:0]const u8, usize }{
        .{ "{\"max_memory\": 1000000, \"keep_memory\": 4000000}", 1000000 },
        .{ "{\"max_memory\": 1000000, \"keep_memory\": 900000}", 900000 },
        .{ "{\"max_memory\": 1000000, \"keep_memory\": 0}", 0 },
        .{ "{\"max_memory\": 1000000}", 250000 },
        .{ "{\"max_memory\": 1073741824}", 256 << 20 },
        .{ "{\"max_memory\": 8589934592}", 256 << 20 },
    }) |case| {
        const options, const keeps = case;
        var ctx: ?*Ctx = null;
        try testing.expectEqual(0, zpq_open(options, &ctx, null));
        defer zpq_close(ctx);
        try testing.expectEqual(keeps, ctx.?.keep_memory);
    }
}

test "what queries free stays for the next as far as the context says, also after errors and with two at once" {
    if (comptime zpq.test_skip.lacks(.linux)) return zpq.test_skip.skipNeeding(.linux, "Linux page retention between queries");
    const kept = zpq.core.memory.keptBytes;
    const from = " FROM 'ci/fixtures/parquet/mixed_codec.parquet' ";
    // So the groups are all in one table, whose blocks are large enough to be kept.
    const one_worker = ",\"parallelism\":1";
    const query = "{\"sql\":\"SELECT b, a, count(*) AS n, max(b) AS m" ++ from ++ "GROUP BY b, a ORDER BY a DESC LIMIT 1\"" ++
        one_worker;
    const grouped = query ++ "}";
    // The last row's divisor is 0, so by then the others are there. With as many workers as there are.
    const fails = "{\"sql\":\"SELECT b, sum(1 // (47999 - a)) AS n" ++ from ++ "GROUP BY a, b ORDER BY n LIMIT 1\"}";
    const Run = struct {
        fn one(ctx: *Ctx, req: []const u8, expected: []const u8, good: *std.atomic.Value(u32)) void {
            var out: ?[*:0]u8 = null;
            if (zpq_run(ctx, req.ptr, req.len, &out, null) != 0) return;
            defer zpq_free(out);
            if (std.mem.find(u8, std.mem.span(out.?), expected) != null) _ = good.fetchAdd(1, .monotonic);
        }
    };
    const start = kept();
    for ([_]struct { [:0]const u8, usize }{
        .{ "{\"max_memory\": 268435456, \"keep_memory\": 0}", 0 },
        .{ "{\"max_memory\": 268435456, \"keep_memory\": 4194304}", 4 << 20 },
        .{ "{\"max_memory\": 268435456}", 64 << 20 },
    }) |case| {
        const options, const most = case;
        var ctx: ?*Ctx = null;
        try testing.expectEqual(0, zpq_open(options, &ctx, null));
        var good: std.atomic.Value(u32) = .init(0);
        for (0..20) |_| {
            Run.one(ctx.?, grouped, ":47999,", &good);
            if (kept() > most) return error.KeepsTooMuch;
            Run.one(ctx.?, fails, "\"error\"", &good);
            if (kept() > most) return error.KeepsTooMuch;
        }
        // Or this would show nothing.
        if (most == 64 << 20 and kept() == 0) return error.KeepsNothing;
        var threads: [4]std.Thread = undefined;
        const half = query ++ ",\"max_memory\":\"100MB\"}";
        for (&threads) |*t| t.* = try std.Thread.spawn(.{}, Run.one, .{ ctx.?, half, ":47999,", &good });
        for (threads) |t| t.join();
        if (kept() > most) return error.KeepsTooMuch;
        try testing.expectEqual(44, good.load(.monotonic));
        zpq_close(ctx);
        try testing.expectEqual(start, kept());
    }
}

test "options: max_expression_depth is a whole number of levels from 1, and nothing else" {
    try testing.expectEqual(@as(?u32, null), (try parseOptions("{}")).max_expression_depth);
    try testing.expectEqual(
        @as(?u32, null),
        (try parseOptions("{\"max_expression_depth\": null}")).max_expression_depth,
    );
    try testing.expectEqual(@as(?u32, 1), (try parseOptions("{\"max_expression_depth\": 1}")).max_expression_depth);
    try testing.expectEqual(
        @as(?u32, 20_000),
        (try parseOptions("{\"max_expression_depth\": 20000}")).max_expression_depth,
    );
    try testing.expectEqual(
        @as(?u32, 4_294_967_295),
        (try parseOptions("{\"max_expression_depth\": 4294967295}")).max_expression_depth,
    );
    // Zero, negative, too big, fractional, text and a boolean are refused, as a misspelt `max_memory` is.
    for ([_][]const u8{ "0", "-1", "4294967296", "1.5", "\"20000\"", "true", "[]" }) |bad| {
        var buf: [96]u8 = undefined;
        const text = try std.fmt.bufPrint(&buf, "{{\"max_expression_depth\": {s}}}", .{bad});
        try testing.expectError(error.BadMaxExpressionDepth, parseOptions(text));
    }
    // A misspelt name is an unknown option.
    try testing.expectError(error.UnknownField, parseOptions("{\"max_expr_depth\": 5000}"));
    try testing.expectError(error.UnknownField, parseOptions("{\"max_expression_depths\": 5000}"));
    var ctx: ?*Ctx = null;
    var err: ?[*:0]u8 = undefined;
    try testing.expectEqual(@as(c_int, -1), zpq_open("{\"max_expression_depth\": 0}", &ctx, &err));
    defer zpq_free(err);
    try testing.expectEqual(@as(?*Ctx, null), ctx);
    try testing.expectEqualStrings(
        "{\"error\":\"invalid_argument\",\"reason\":\"BadMaxExpressionDepth\"}",
        std.mem.span(err.?),
    );
}

/// `SELECT count(*) AS n FROM 'mixed_codec.parquet' WHERE a < 1 + 1 + ...`, `terms` of them.
fn chainRequest(a: std.mem.Allocator, terms: usize, extra: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    try out.appendSlice(
        a,
        "{\"sql\":\"SELECT count(*) AS n FROM 'ci/fixtures/parquet/mixed_codec.parquet' WHERE a < 1",
    );
    for (1..terms) |_| try out.appendSlice(a, " + 1");
    try out.appendSlice(a, "\"");
    try out.appendSlice(a, extra);
    try out.append(a, '}');
    return out.toOwnedSlice(a);
}

fn runSql(ctx: *Ctx, request: []const u8) ![]u8 {
    var out: ?[*:0]u8 = null;
    try testing.expectEqual(@as(c_int, 0), zpq_run(ctx, request.ptr, request.len, &out, null));
    defer zpq_free(out);
    return testing.allocator.dupe(u8, std.mem.span(out.?));
}

test "a context's max_expression_depth admits longer chains, and a request cannot raise it" {
    const fixture = "ci/fixtures/parquet/mixed_codec.parquet";
    std.Io.Dir.cwd().access(testing.io, fixture, .{}) catch return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // A chain of 1,500 terms is 1,500 levels (1,499 operators), the comparison and DuckDB's six: 1,507.
    const chain = try chainRequest(a, 1_500, "");
    var default_ctx: ?*Ctx = null;
    try testing.expectEqual(@as(c_int, 0), zpq_open("{\"max_memory\": \"256MB\"}", &default_ctx, null));
    defer zpq_close(default_ctx);
    const refused = try runSql(default_ctx.?, chain);
    defer testing.allocator.free(refused);
    errdefer std.debug.print("refused: {s}\n", .{refused[0..@min(refused.len, 400)]});
    try testing.expect(std.mem.indexOf(u8, refused, "\"reason\":\"QueryTooDeep\"") != null);
    try testing.expect(
        std.mem.indexOf(
            u8,
            refused,
            "the query's expressions are 1507 levels deep and the limit is 1000, as DuckDB's is; " ++
                "the max_expression_depth option of zpq_open raises it",
        ) != null,
    );
    // A request that names the setting changes nothing: the service skips fields it does not know.
    const named = try chainRequest(a, 1_500, ",\"max_expression_depth\":100000");
    const still = try runSql(default_ctx.?, named);
    defer testing.allocator.free(still);
    errdefer std.debug.print("still: {s}\n", .{still[0..@min(still.len, 400)]});
    try testing.expect(std.mem.indexOf(u8, still, "\"reason\":\"QueryTooDeep\"") != null);
    // The context that was opened with it answers: `a` is 0, 1, 2, ... so 1,500 rows are below 1,500.
    var raised: ?*Ctx = null;
    try testing.expectEqual(
        @as(c_int, 0),
        zpq_open("{\"max_memory\": \"256MB\", \"max_expression_depth\": 1507}", &raised, null),
    );
    defer zpq_close(raised);
    const answered = try runSql(raised.?, chain);
    defer testing.allocator.free(answered);
    errdefer std.debug.print("answered: {s}\n", .{answered[0..@min(answered.len, 400)]});
    try testing.expect(std.mem.indexOf(u8, answered, "{\\\"n\\\":1500}") != null);
    // One level less is the limit one past it: refused, naming the depth and the limit.
    var tight: ?*Ctx = null;
    try testing.expectEqual(
        @as(c_int, 0),
        zpq_open("{\"max_memory\": \"256MB\", \"max_expression_depth\": 1506}", &tight, null),
    );
    defer zpq_close(tight);
    const past = try runSql(tight.?, chain);
    defer testing.allocator.free(past);
    errdefer std.debug.print("past: {s}\n", .{past[0..@min(past.len, 400)]});
    try testing.expect(
        std.mem.indexOf(
            u8,
            past,
            "the query's expressions are 1507 levels deep and the limit is 1506; the max_expression_depth option",
        ) != null,
    );
}

test "a chain whose tree exceeds the request's max_memory is refused by the memory diagnostic" {
    const fixture = "ci/fixtures/parquet/mixed_codec.parquet";
    std.Io.Dir.cwd().access(testing.io, fixture, .{}) catch return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var ctx: ?*Ctx = null;
    try testing.expectEqual(
        @as(c_int, 0),
        zpq_open("{\"max_memory\": \"256MB\", \"max_expression_depth\": 100000}", &ctx, null),
    );
    defer zpq_close(ctx);
    // 20,000 terms: a tree of several MB, over a budget of 1 MB; the same query answers on a budget that holds it.
    const small = try runSql(ctx.?, try chainRequest(a, 20_000, ",\"max_memory\":\"1MB\""));
    defer testing.allocator.free(small);
    errdefer std.debug.print("small: {s}\n", .{small[0..@min(small.len, 400)]});
    try testing.expect(std.mem.indexOf(u8, small, "ExceededMemoryBudget") != null);
    try testing.expect(std.mem.indexOf(u8, small, "needs more memory than --max-memory allows") != null);
    const roomy = try runSql(ctx.?, try chainRequest(a, 20_000, ",\"max_memory\":\"128MB\""));
    defer testing.allocator.free(roomy);
    errdefer std.debug.print("roomy: {s}\n", .{roomy[0..@min(roomy.len, 400)]});
    try testing.expect(std.mem.indexOf(u8, roomy, "{\\\"n\\\":20000}") != null);
}

test "options: pre-connect is off unless asked, and only a boolean" {
    try testing.expect(!(try parseOptions("{\"max_memory\": 1048576}")).preconnect);
    try testing.expect((try parseOptions("{\"preconnect\": true}")).preconnect);
    try testing.expect(!(try parseOptions("{\"preconnect\": false}")).preconnect);
    try testing.expectError(error.UnexpectedToken, parseOptions("{\"preconnect\": 4}"));
}

test "every status has a fixed message, and an unknown one says so" {
    try testing.expectEqualStrings("ok", std.mem.span(zpq_strerror(0)));
    try testing.expectEqualStrings("context is closed", std.mem.span(zpq_strerror(-3)));
    try testing.expectEqualStrings("internal failure", std.mem.span(zpq_strerror(-4)));
    try testing.expectEqualStrings("unknown status", std.mem.span(zpq_strerror(7)));
}

test "zpq_open refuses bad options with a reason, and a NULL out_ctx" {
    var ctx: ?*Ctx = undefined;
    var err: ?[*:0]u8 = undefined;
    try testing.expectEqual(@as(c_int, -1), zpq_open("{\"max_mem\": 1}", &ctx, &err));
    try testing.expectEqual(@as(?*Ctx, null), ctx);
    defer zpq_free(err);
    try testing.expectEqualStrings("{\"error\":\"invalid_argument\",\"reason\":\"UnknownField\"}", std.mem.span(err.?));
    // No error wanted: the status alone.
    try testing.expectEqual(@as(c_int, -1), zpq_open("{\"max_memory\": 0}", &ctx, null));
    // Written as a size, the same 0 opened a context no query could run in.
    try testing.expectEqual(@as(c_int, -1), zpq_open("{\"max_memory\": \"0MB\"}", &ctx, null));
    try testing.expectEqual(@as(c_int, -1), zpq_open(null, null, null));
}

test "queries whose budgets add up past the ceiling all answer, and never hold more than it" {
    const fixture = "ci/fixtures/parquet/mixed_codec.parquet";
    std.Io.Dir.cwd().access(testing.io, fixture, .{}) catch return error.SkipZigTest;
    var ctx: ?*Ctx = null;
    try testing.expectEqual(@as(c_int, 0), zpq_open("{\"max_memory\": \"64MB\"}", &ctx, null));
    defer zpq_close(ctx);
    const Run = struct {
        fn one(context: *Ctx, ok: *std.atomic.Value(u32)) void {
            const req = "{\"inputs\":[\"" ++ fixture ++ "\"],\"aggregate\":\"count(*) AS n\"," ++
                "\"max_memory\":\"40MB\"}";
            var out: ?[*:0]u8 = null;
            if (zpq_run(context, req, req.len, &out, null) != 0) return;
            defer zpq_free(out);
            const answered = std.mem.indexOf(u8, std.mem.span(out.?), "\"agg\":{\"n\":48000}") != null;
            if (answered) _ = ok.fetchAdd(1, .monotonic);
        }
    };
    var ok = std.atomic.Value(u32).init(0);
    var threads: [12]std.Thread = undefined;
    for (&threads) |*t| t.* = try std.Thread.spawn(.{}, Run.one, .{ ctx.?, &ok });
    for (threads) |t| t.join();
    try testing.expectEqual(@as(u32, threads.len), ok.load(.monotonic));
    // 40 MB each against 64 MB: one at a time, the peak one budget, and all of it back.
    try testing.expectEqual(@as(usize, 40 << 20), ctx.?.budget.peak);
    try testing.expectEqual(@as(usize, 0), ctx.?.budget.reserved);
}

test "a request's max_memory of 0 is refused, as the context's is" {
    var ctx: ?*Ctx = null;
    try testing.expectEqual(@as(c_int, 0), zpq_open("{\"max_memory\": \"64MB\"}", &ctx, null));
    defer zpq_close(ctx);
    for ([_][]const u8{ "0", "\"0MB\"" }) |zero| {
        var buf: [160]u8 = undefined;
        const req = try std.fmt.bufPrint(&buf, "{{\"inputs\":[\"x.parquet\"],\"aggregate\":\"count(*) AS n\"," ++
            "\"max_memory\":{s}}}", .{zero});
        var out: ?[*:0]u8 = null;
        try testing.expectEqual(@as(c_int, 0), zpq_run(ctx, req.ptr, req.len, &out, null));
        defer zpq_free(out);
        try testing.expectEqualStrings(
            "{\"error\":\"bad_json\",\"reason\":\"BadFieldType\",\"field\":\"max_memory\"}",
            std.mem.span(out.?),
        );
    }
}

extern "c" fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
extern "c" fn unsetenv(name: [*:0]const u8) c_int;

test "a context opens connections to the S3 endpoint only when asked to pre-connect" {
    const posix = std.posix;
    // A listener for the S3 endpoint: the kernel completes connections to it without an accept.
    const rc = posix.system.socket(posix.AF.INET, posix.SOCK.STREAM, posix.IPPROTO.TCP);
    if (posix.errno(rc) != .SUCCESS) return error.SkipZigTest;
    const lfd: posix.fd_t = @intCast(rc);
    defer _ = posix.system.close(lfd);
    var addr: posix.sockaddr.in = .{ .port = 0, .addr = std.mem.nativeToBig(u32, 0x7f000001) };
    var len: posix.socklen_t = @sizeOf(posix.sockaddr.in);
    if (posix.errno(posix.system.bind(lfd, @ptrCast(&addr), len)) != .SUCCESS) return error.SkipZigTest;
    if (posix.errno(posix.system.listen(lfd, 16)) != .SUCCESS) return error.SkipZigTest;
    if (posix.errno(posix.system.getsockname(lfd, @ptrCast(&addr), &len)) != .SUCCESS) return error.SkipZigTest;

    var endpoint: [64]u8 = undefined;
    const port = std.mem.bigToNative(u16, addr.port);
    const url = try std.fmt.bufPrintSentinel(&endpoint, "http://127.0.0.1:{d}", .{port}, 0);
    const vars = [_][2][*:0]const u8{
        .{ "S3_ENDPOINT_URL", url.ptr }, .{ "AWS_ACCESS_KEY_ID", "ak" }, .{ "AWS_SECRET_ACCESS_KEY", "sk" },
        .{ "AWS_REGION", "us-east-1" },  .{ "ZPQ_S3_PRECONNECT", "2" },
    };
    for (vars) |v| _ = setenv(v[0], v[1], 1);
    defer for (vars) |v| {
        _ = unsetenv(v[0]);
    };

    var plain: ?*Ctx = null;
    try testing.expectEqual(@as(c_int, 0), zpq_open(null, &plain, null));
    try testing.expectEqual(@as(?u64, null), plain.?.pool.preconnect_ns);
    try testing.expectEqual(@as(u64, 0), plain.?.pool.inner.preconnect_parked.load(.monotonic));
    // Nothing reached the listener: no connection waits to be accepted.
    var pfd = [_]posix.pollfd{.{ .fd = lfd, .events = posix.POLL.IN, .revents = 0 }};
    try testing.expect(posix.system.poll(&pfd, 1, 50) == 0);
    zpq_close(plain);

    var warm: ?*Ctx = null;
    try testing.expectEqual(@as(c_int, 0), zpq_open("{\"preconnect\": true}", &warm, null));
    defer zpq_close(warm);
    try testing.expect(warm.?.pool.preconnect_ns != null);
    // Both connections are parked within the pre-connect's own deadline.
    var waited_ms: u32 = 0;
    while (warm.?.pool.inner.preconnect_parked.load(.monotonic) < 2 and waited_ms < 2_000) : (waited_ms += 10) {
        const ts: posix.timespec = .{ .sec = 0, .nsec = 10 * std.time.ns_per_ms };
        _ = posix.system.nanosleep(&ts, null);
    }
    try testing.expectEqual(@as(u64, 2), warm.?.pool.inner.preconnect_parked.load(.monotonic));
}

test "scan_all keeps both ways to run a request off a page index that is false" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const bytes = try std.Io.Dir.cwd().readFileAlloc(testing.io, "ci/fixtures/parquet/false_rows.parquet", testing.allocator, .unlimited);
    defer testing.allocator.free(bytes);
    var server: zpq.io.fake_s3.FakeS3 = undefined;
    try server.start(testing.allocator);
    defer server.deinit();
    var endpoint: [64]u8 = undefined;
    const at = try std.fmt.bufPrintSentinel(&endpoint, "http://127.0.0.1:{d}", .{server.port}, 0);
    const vars = [_][2][*:0]const u8{
        .{ "S3_ENDPOINT_URL", at.ptr }, .{ "AWS_ACCESS_KEY_ID", "ak" }, .{ "AWS_SECRET_ACCESS_KEY", "sk" },
        .{ "AWS_REGION", "us-east-1" }, .{ "ZPQ_S3_FOOTER_PROBE", "65536" }, // or the file would come whole
    };
    for (vars) |v| _ = setenv(v[0], v[1], 1);
    defer for (vars) |v| {
        _ = unsetenv(v[0]);
    };
    var ctx: ?*Ctx = null;
    try testing.expectEqual(@as(c_int, 0), zpq_open(null, &ctx, null));
    defer zpq_close(ctx);
    // The file has v = 10 * x, but see docs/statistics-trust.md.
    for ([_]i64{ 100010, 100000 }, [_]bool{ false, true }) |wanted, scan_all| {
        for ([_]bool{ false, true }) |in_columns| {
            // A name of its own, since the index comes along only with a footer that nobody has read before.
            var name_buffer: [32]u8 = undefined;
            const name = try std.fmt.bufPrint(&name_buffer, "{}{}.parquet", .{ scan_all, in_columns });
            try server.serveBytes(name, bytes);
            var buffer: [160]u8 = undefined;
            const body = try std.fmt.bufPrint(&buffer, "{{\"sql\":\"SELECT v FROM 's3://bkt/{s}' WHERE x = 10000\",\"scan_all\":{}}}", .{ name, scan_all });
            if (in_columns) {
                var stream: arrow.Stream = .{};
                try testing.expectEqual(@as(c_int, 0), zpq_run_arrow(ctx, body.ptr, body.len, &stream, null));
                defer stream.release.?(&stream);
                var batch: arrow.Array = .{};
                try testing.expectEqual(@as(c_int, 0), stream.get_next.?(&stream, &batch));
                defer batch.release.?(&batch);
                try testing.expectEqual(@as(i64, 1), batch.length);
                const v = batch.children.?[0];
                const values: [*]const i64 = @ptrCast(@alignCast(v.buffers.?[1].?));
                try testing.expectEqual(wanted, values[@intCast(v.offset)]);
            } else {
                var out: ?[*:0]u8 = null;
                try testing.expectEqual(@as(c_int, 0), zpq_run(ctx, body.ptr, body.len, &out, null));
                defer zpq_free(out);
                var expected: [32]u8 = undefined;
                const row = try std.fmt.bufPrint(&expected, "{{\\\"v\\\":{d}}}", .{wanted});
                errdefer std.debug.print("{s}\n", .{std.mem.span(out.?)});
                try testing.expect(std.mem.indexOf(u8, std.mem.span(out.?), row) != null);
            }
        }
    }
}

test "a context opens and answers after the host clears its environment" {
    const environ_ptr = @extern(*?[*:null]const ?[*:0]const u8, .{ .name = "environ" });
    const saved = environ_ptr.*;
    defer environ_ptr.* = saved;
    environ_ptr.* = null; // what clearenv() leaves
    try testing.expectEqual(@as(usize, 0), processEnviron().block.slice.len);
    var ctx: ?*Ctx = null;
    try testing.expectEqual(@as(c_int, 0), zpq_open(null, &ctx, null));
    defer zpq_close(ctx);
    const req = "{\"inputs\":[\"no/such.parquet\"],\"aggregate\":\"count(*) AS n\"}";
    var out: ?[*:0]u8 = null;
    try testing.expectEqual(@as(c_int, 0), zpq_run(ctx, req, req.len, &out, null));
    defer zpq_free(out);
    try testing.expect(std.mem.startsWith(u8, std.mem.span(out.?), "{\"error\""));
}

test "regression: contexts that overlap leave SIGPIPE as the host had it, and keep a handler it installs" {
    const posix = std.posix;
    if (posix.Sigaction == void) return error.SkipZigTest;
    var host: posix.Sigaction = undefined;
    posix.sigaction(.PIPE, null, &host);
    defer posix.sigaction(.PIPE, &host, null);
    const dfl: posix.Sigaction = .{
        .handler = .{ .handler = posix.SIG.DFL },
        .mask = posix.sigemptyset(),
        .flags = 0,
    };
    posix.sigaction(.PIPE, &dfl, null);
    var a: ?*Ctx = null;
    var b: ?*Ctx = null;
    try testing.expectEqual(@as(c_int, 0), zpq_open(null, &a, null));
    try testing.expectEqual(@as(c_int, 0), zpq_open(null, &b, null));
    zpq_close(a);
    // B still runs: closing A restored nothing (it reset SIGPIPE to the default, which a peer reset then killed on).
    var cur: posix.Sigaction = undefined;
    posix.sigaction(.PIPE, null, &cur);
    try testing.expect(cur.handler.handler != posix.SIG.DFL);
    zpq_close(b);
    posix.sigaction(.PIPE, null, &cur);
    try testing.expect(cur.handler.handler == posix.SIG.DFL);

    // A handler the host installs while a context is open stays after the last close. It has a body of its own: an
    // optimized build makes an empty one the same function as the empty handler of `std.Io.Threaded`.
    const Host = struct {
        var seen: u32 = 0;
        fn on(_: posix.SIG) callconv(.c) void {
            seen += 1;
        }
    };
    const mine: posix.Sigaction = .{ .handler = .{ .handler = Host.on }, .mask = posix.sigemptyset(), .flags = 0 };
    try testing.expectEqual(@as(c_int, 0), zpq_open(null, &a, null));
    posix.sigaction(.PIPE, &mine, null);
    // Another context doesn't replace it.
    try testing.expectEqual(@as(c_int, 0), zpq_open(null, &b, null));
    posix.sigaction(.PIPE, null, &cur);
    try testing.expect(cur.handler.handler == mine.handler.handler);
    zpq_close(b);
    zpq_close(a);
    posix.sigaction(.PIPE, null, &cur);
    try testing.expect(cur.handler.handler == mine.handler.handler);

    // Contexts that open and close at the same time leave what the host had.
    posix.sigaction(.PIPE, &dfl, null);
    const Opens = struct {
        fn run() void {
            for (0..200) |_| {
                var ctx: ?*Ctx = null;
                if (zpq_open("{\"max_memory\":\"16MB\"}", &ctx, null) == 0) zpq_close(ctx);
            }
        }
    };
    var threads: [4]std.Thread = undefined;
    for (&threads) |*thread| thread.* = try .spawn(.{}, Opens.run, .{});
    for (threads) |thread| thread.join();
    posix.sigaction(.PIPE, null, &cur);
    try testing.expect(cur.handler.handler == posix.SIG.DFL);
}

test "regression: a filter nested near the depth cap runs from a host thread with a small stack" {
    var ctx: ?*Ctx = null;
    try testing.expectEqual(@as(c_int, 0), zpq_open(null, &ctx, null));
    defer zpq_close(ctx);
    var buf: [1024]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    try w.writeAll("{\"inputs\":[\"ci/fixtures/parquet/nullable_mix.parquet\"],");
    try w.writeAll("\"aggregate\":\"count(*) AS n\",\"filter\":\"");
    for (0..31) |_| try w.writeByte('(');
    try w.writeAll("id > 0");
    for (0..31) |_| try w.writeByte(')');
    try w.writeAll("\"}");
    const Run = struct {
        fn call(context: ?*Ctx, req: []const u8, status: *c_int, out: *?[*:0]u8) void {
            status.* = zpq_run(context, req.ptr, req.len, out, null);
        }
    };
    var status: c_int = -1;
    var out: ?[*:0]u8 = null;
    // 192 KiB of usable stack (beside the signal stack a safe build keeps in it): at about 8 KiB a level, this nesting
    // overflowed it before requests ran on zpq's own.
    const host_stack = (zpq.core.spawn.signal_stack_size orelse 0) + (192 << 10);
    const t = try std.Thread.spawn(.{ .stack_size = host_stack }, Run.call, .{ ctx, w.buffered(), &status, &out });
    t.join();
    defer zpq_free(out);
    try testing.expectEqual(@as(c_int, 0), status);
    try testing.expect(out != null);
}

/// One `zpq_run` made from a thread with a measured amount of stack left, and what the context did with it.
const Placed = struct {
    ctx: *Ctx,
    request: []const u8,
    /// Stack to leave below the caller before the call, as `stackLeft` measures it; 0 calls from the thread's start.
    leave: usize,
    /// `stackLeft` where the call was made, and the request threads the context held before and after it.
    left: usize = 0,
    before: usize = 0,
    after: usize = 0,
    status: c_int = -1,
    out: ?[*:0]u8 = null,

    fn descend(self: *Placed) void {
        var pad: [4096]u8 = undefined;
        @memset(&pad, 1);
        std.mem.doNotOptimizeAway(&pad);
        const here = zpq.core.stack_guard.stackLeft() orelse 0;
        if (self.leave != 0 and here > self.leave) return @call(.never_inline, descend, .{self});
        self.left = here;
        self.before = self.ctx.runners.threads.items.len;
        self.status = zpq_run(self.ctx, self.request.ptr, self.request.len, &self.out, null);
        self.after = self.ctx.runners.threads.items.len;
    }
};

test "a request runs on the caller's thread with 4 MiB of stack left, and on one of zpq's own with less, as measured" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, "thread stack bounds");
    const fixture = "ci/fixtures/parquet/mixed_codec.parquet";
    std.Io.Dir.cwd().access(testing.io, fixture, .{}) catch return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    // A chain nearly at the default depth limit: the deepest request an unraised context answers, so the thread it runs
    // on is the one asked to hold it. It answers 900 rows.
    const request = try chainRequest(arena.allocator(), 900, "");
    // What a thread's stack size is asked for is no measure of what it has: the test places each call by what
    // `stackLeft` reports where it is made, and checks that report against the threshold from both sides. The threshold
    // is the contract's (run inline when at least 4 MiB is left), not `inline_stack`, so a change to that constant
    // moves the route the test observes and not the test.
    const threshold: usize = 4 << 20;
    const margin: usize = 64 << 10;
    const Case = struct { name: []const u8, stack: usize, leave: usize, inline_run: bool };
    const small_host = (zpq.core.spawn.signal_stack_size orelse 0) + (192 << 10);
    const cases = [_]Case{
        .{ .name = "a thread with 16 MiB", .stack = 16 << 20, .leave = 0, .inline_run = true },
        .{ .name = "4 MiB and a margin left", .stack = 16 << 20, .leave = threshold + margin, .inline_run = true },
        .{ .name = "4 MiB less a margin left", .stack = 16 << 20, .leave = threshold - margin, .inline_run = false },
        .{ .name = "a host thread with 192 KiB", .stack = small_host, .leave = 0, .inline_run = false },
    };
    var answers: [cases.len][]u8 = undefined;
    var taken: usize = 0;
    defer for (answers[0..taken]) |a| testing.allocator.free(a);
    for (cases) |case| {
        var ctx: ?*Ctx = null;
        try testing.expectEqual(@as(c_int, 0), zpq_open("{\"max_memory\": \"256MB\"}", &ctx, null));
        defer zpq_close(ctx);
        var placed: Placed = .{ .ctx = ctx.?, .request = request, .leave = case.leave };
        const t = try std.Thread.spawn(.{ .stack_size = case.stack }, Placed.descend, .{&placed});
        t.join();
        errdefer std.debug.print("{s}: {d} bytes left, status {d}, runner threads {d} then {d}\n", .{
            case.name, placed.left, placed.status, placed.before, placed.after,
        });
        try testing.expectEqual(@as(c_int, 0), placed.status);
        defer zpq_free(placed.out);
        if (std.c.getenv("ZPQ_STACK_REPORT") != null) {
            std.debug.print("libzpq: {s}: {d} bytes left at the call, runner threads {d} before and {d} after\n", .{
                case.name, placed.left, placed.before, placed.after,
            });
        }
        // The call was made on the side of the threshold the case is about, by what the thread had.
        if (case.inline_run) {
            try testing.expect(placed.left >= threshold + margin / 2);
        } else {
            try testing.expect(placed.left + margin / 2 <= threshold);
        }
        if (case.leave != 0) {
            const off = @max(placed.left, case.leave) - @min(placed.left, case.leave);
            try testing.expect(off < 16 << 10);
        }
        // The route: a request taken from the caller's thread starts no runner; one handed over starts the first.
        try testing.expectEqual(@as(usize, 0), placed.before);
        try testing.expectEqual(@as(usize, if (case.inline_run) 0 else 1), placed.after);
        answers[taken] = try testing.allocator.dupe(u8, std.mem.span(placed.out.?));
        taken += 1;
    }
    // Whichever thread ran it, the request has the same answer.
    try testing.expect(std.mem.indexOf(u8, answers[0], "{\\\"n\\\":900}") != null);
    for (answers[1..taken]) |a| try testing.expectEqualStrings(answers[0], a);
}

test "libzpq reports the same Azure and gs:// error messages as the CLI and service" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    var ctx: ?*Ctx = null;
    try testing.expectEqual(@as(c_int, 0), zpq_open("{\"max_memory\": \"128MB\"}", &ctx, null));
    defer zpq_close(ctx);

    // Clear Azure account vars for the duration of this test so az:// fails deterministically.
    const az_vars = [_][*:0]const u8{
        "AZURE_STORAGE_ACCOUNT",
        "AZURE_STORAGE_ACCOUNT_NAME",
        "AZURE_STORAGE_CONNECTION_STRING",
        "AZURE_STORAGE_ENDPOINT",
    };
    var saved: [az_vars.len]?[:0]u8 = @splat(null);
    defer for (az_vars, saved) |name, val| {
        if (val) |v| {
            _ = setenv(name, v.ptr, 1);
            testing.allocator.free(v);
        } else _ = unsetenv(name);
    };
    for (az_vars, 0..) |name, i| {
        if (c.getenv(name)) |v| saved[i] = try testing.allocator.dupeSentinel(u8, std.mem.span(v), 0);
        _ = unsetenv(name);
    }

    const az_req = "{\"inputs\":[\"az://my-container/file.parquet\"],\"aggregate\":\"count(*)\"}";
    var out: ?[*:0]u8 = null;
    try testing.expectEqual(@as(c_int, 0), zpq_run(ctx, az_req.ptr, az_req.len, &out, null));
    defer zpq_free(out);
    const az_resp = std.mem.span(out.?);
    try testing.expect(std.mem.indexOf(u8, az_resp, "invalid Azure URL 'az://my-container/file.parquet'") != null);
    try testing.expect(std.mem.indexOf(u8, az_resp, "AZURE_STORAGE_ACCOUNT") != null);

    const gs_req = "{\"inputs\":[\"gs://my-bucket/file.parquet\"],\"aggregate\":\"count(*)\"}";
    var out_gs: ?[*:0]u8 = null;
    try testing.expectEqual(@as(c_int, 0), zpq_run(ctx, gs_req.ptr, gs_req.len, &out_gs, null));
    defer zpq_free(out_gs);
    const gs_resp = std.mem.span(out_gs.?);
    try testing.expect(std.mem.indexOf(u8, gs_resp, "gs:// URLs are not supported directly (gs://my-bucket/file.parquet)") != null);
    try testing.expect(std.mem.indexOf(u8, gs_resp, "S3_ENDPOINT_URL=https://storage.googleapis.com") != null);
}
