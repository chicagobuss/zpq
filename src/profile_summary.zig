//! The terminal-sized digest of a profile: wall and busy time per phase, each phase's share of the wall time where
//! phases overlap, I/O and pruning counts, and the engine's own phase sums for cross-checking.
//!
//! Exclusive time. A span's own time is its duration minus its children's, so nested spans (planning around
//! the requests for footers) are charged once. Each thread's spans nest (they come from stack-disciplined code on
//! that thread; see `profile.zig`), which lets one sort and a stack recover the exclusive segments.
//!
//! Wall share. Wall time is swept once over every thread's exclusive segments. Each instant is split across the
//! phases running then, in proportion to how many threads run each, so `share` sums to the query's wall time and says
//! where it went; `alone` is the time a phase ran with no other, the serial part no extra parallelism can hide. Time
//! a thread spends parked on others (`Phase.wait`) counts for nothing; an instant with no phase running is `idle`.

const std = @import("std");
const profile = @import("profile.zig");
const system = @import("core/system.zig");

const Phase = profile.Phase;
const Kind = profile.Kind;
const Event = profile.Event;

pub const PhaseStat = struct {
    /// Time at least one thread ran this phase.
    wall_ns: u64 = 0,
    /// Exclusive span time summed over threads: time a thread spent inside the phase's spans, not CPU time. It
    /// includes page-fault stalls and time descheduled, and for `io`, time blocked on the network.
    busy_ns: u64 = 0,
    /// The phase's share of the wall time: see the file comment. Not a critical path.
    share_ns: u64 = 0,
    alone_ns: u64 = 0,
    spans: u64 = 0,
};

pub const IoStat = struct {
    gets: u64 = 0,
    puts: u64 = 0,
    bytes: u64 = 0,
    ttfb_ns: u64 = 0,
    body_ns: u64 = 0,
    acquire_ns: u64 = 0,
    /// Requests whose final attempt went out on a pooled connection; the rest opened one.
    reused: u64 = 0,
    retries: u64 = 0,
    errors: u64 = 0,
    /// The S3 range planner: chunk ranges wanted, after coalescing, and the requests that fetched them.
    ranges: u64 = 0,
    merged: u64 = 0,
    fetch_jobs: u64 = 0,

    pub fn requests(self: IoStat) u64 {
        return self.gets + self.puts;
    }
};

/// Span sums taken from the same timestamps as the response's phase fields, so they reconcile exactly.
pub const Reconcile = struct {
    parse_ns: u64 = 0,
    decode_ns: u64 = 0,
    decode_wall_ns: u64 = 0,
    /// Working out filters.
    eval_ns: u64 = 0,
    /// Adding rows to groups and totals.
    agg_ns: u64 = 0,
    encode_ns: u64 = 0,
};

pub const Summary = struct {
    total_ns: u64 = 0,
    idle_ns: u64 = 0,
    threads: usize = 0,
    events: u64 = 0,
    /// Events lost to the event cap (`profile.Options.max_events`): the later spans of a run that hit it.
    dropped: u64 = 0,
    event_cap: u64 = 0,
    phases: [Phase.count]PhaseStat = @splat(.{}),
    io: IoStat = .{},
    reconcile: Reconcile = .{},
    usage: profile.Usage = .{},
    workers: u64 = 0,
    workers_used: u64 = 0,
    worker_user_ns: u64 = 0,
    worker_sys_ns: u64 = 0,
    worker_minor_faults: u64 = 0,
    peak_rss: u64 = 0,
    peak_requests_in_flight: u64 = 0,
    peak_bytes_in_flight: u64 = 0,
};

const Segment = struct { start: i64, end: i64, phase: Phase };

const Frame = struct {
    end: i64,
    cursor: i64,
    phase: Phase,
};

const Indexed = struct { ev: Event, idx: u32 };

/// Summarize `p`, which must be finished.
pub fn compute(gpa: std.mem.Allocator, p: *const profile.Profiler) !Summary {
    var s: Summary = .{};
    s.usage = p.usage_end.sub(p.usage_start);
    s.dropped = p.dropped();
    s.event_cap = p.options.max_events;
    s.peak_rss = p.peak_rss;
    s.peak_requests_in_flight = @intCast(@max(0, p.peak(.requests_in_flight)));
    s.peak_bytes_in_flight = @intCast(@max(0, p.peak(.bytes_in_flight)));

    const threads = try p.threads(gpa);
    defer gpa.free(threads);
    s.threads = threads.len;

    var segments: std.ArrayList(Segment) = .empty;
    defer segments.deinit(gpa);
    var evs: std.ArrayList(Indexed) = .empty;
    defer evs.deinit(gpa);
    var stack: std.ArrayList(Frame) = .empty;
    defer stack.deinit(gpa);

    var window_start: i64 = p.epoch_ns;
    var window_end: i64 = if (p.end_ns != 0) p.end_ns else p.epoch_ns;

    for (threads) |t| {
        evs.clearRetainingCapacity();
        var blocks = t.eventBlocks();
        while (blocks.next()) |block| for (block) |ev| {
            s.events += 1;
            if (ev.kind == .counter) continue;
            try evs.append(gpa, .{ .ev = ev, .idx = @intCast(evs.items.len) });
            tally(&s, ev);
            if (ev.kind == .query) {
                window_start = ev.start;
                window_end = ev.start + ev.dur;
            }
        };
        // Parents are recorded when they end, after their children: on a tie, the later record encloses the earlier.
        std.mem.sortUnstable(Indexed, evs.items, {}, struct {
            fn lt(_: void, a: Indexed, b: Indexed) bool {
                if (a.ev.start != b.ev.start) return a.ev.start < b.ev.start;
                const ae = a.ev.start + a.ev.dur;
                const be = b.ev.start + b.ev.dur;
                if (ae != be) return ae > be;
                return a.idx > b.idx;
            }
        }.lt);

        stack.clearRetainingCapacity();
        for (evs.items) |item| {
            const ev = item.ev;
            while (stack.items.len > 0 and stack.items[stack.items.len - 1].end <= ev.start) {
                try popFrame(gpa, &stack, &segments);
            }
            var end = ev.start + ev.dur;
            if (stack.items.len > 0) {
                const top = &stack.items[stack.items.len - 1];
                if (ev.start > top.cursor) {
                    try segments.append(gpa, .{ .start = top.cursor, .end = ev.start, .phase = top.phase });
                }
                top.cursor = @max(top.cursor, ev.start);
                // Out-of-spec overlap: clip to the parent so exclusive time never double counts.
                end = @min(end, top.end);
            }
            try stack.append(gpa, .{ .end = end, .cursor = ev.start, .phase = ev.kind.phase() });
        }
        while (stack.items.len > 0) try popFrame(gpa, &stack, &segments);
    }

    if (window_end < window_start) window_end = window_start;
    s.total_ns = @intCast(window_end - window_start);
    try sweep(gpa, &s, segments.items, window_start, window_end);

    // Use the answering attempt's Summary clocks for `engine.*` so nested spans (e.g. slow sink inside
    // serial recompression) and discarded retries never drift from `--summary=json`, while keeping the real nested timeline.
    if (p.engine_clocks) |ec| {
        s.reconcile.decode_ns = ec.decode_ns;
        s.reconcile.eval_ns = ec.filter_ns;
        s.reconcile.agg_ns = ec.fold_ns;
        s.reconcile.encode_ns = ec.encode_ns + p.sink_encode_ns;
    }
    return s;
}

fn popFrame(gpa: std.mem.Allocator, stack: *std.ArrayList(Frame), segments: *std.ArrayList(Segment)) !void {
    const f = stack.pop().?;
    if (f.end > f.cursor) try segments.append(gpa, .{ .start = f.cursor, .end = f.end, .phase = f.phase });
    if (stack.items.len > 0) {
        const parent = &stack.items[stack.items.len - 1];
        parent.cursor = @max(parent.cursor, f.end);
    }
}

/// Per-kind counts that need no nesting.
fn tally(s: *Summary, ev: Event) void {
    const a = ev.args;
    const dur: u64 = @intCast(ev.dur);
    s.phases[@backingInt(ev.kind.phase())].spans += 1;
    switch (ev.kind) {
        .parse_query => s.reconcile.parse_ns += dur,
        .scan => {
            s.reconcile.decode_wall_ns += dur;
            s.workers_used = @max(s.workers_used, a[0]);
        },
        .decode => s.reconcile.decode_ns += dur,
        .filter => s.reconcile.eval_ns += dur,
        .aggregate => s.reconcile.agg_ns += dur,
        .encode => s.reconcile.encode_ns += dur,
        .plan_ranges => {
            s.io.ranges += a[0];
            s.io.merged += a[1];
            s.io.fetch_jobs += a[2];
        },
        .http_get, .http_put => {
            if (ev.kind == .http_get) s.io.gets += 1 else s.io.puts += 1;
            s.io.bytes += a[2];
            const status = a[3] & 0xffff;
            const attempts = (a[3] >> 16) & 0xff;
            if (status == 0 or status >= 400) s.io.errors += 1;
            if ((a[3] >> 24) & 1 == 1) s.io.reused += 1;
            s.io.retries += attempts -| 1;
            s.io.ttfb_ns += a[4] & 0xffff_ffff;
            s.io.acquire_ns += a[4] >> 32;
            s.io.body_ns += a[5];
        },
        .scan_worker => {
            s.workers += 1;
            s.workers_used = @max(s.workers_used, a[0] + 1);
            s.worker_user_ns += a[2];
            s.worker_sys_ns += a[3];
            s.worker_minor_faults += a[4];
        },
        else => {},
    }
}

const Boundary = struct { t: i64, phase: Phase, delta: i32 };

fn sweep(gpa: std.mem.Allocator, s: *Summary, segments: []const Segment, w0: i64, w1: i64) !void {
    var bounds: std.ArrayList(Boundary) = .empty;
    defer bounds.deinit(gpa);
    for (segments) |seg| {
        if (seg.phase == .wait) continue;
        s.phases[@backingInt(seg.phase)].busy_ns += @intCast(seg.end - seg.start);
        const a = std.math.clamp(seg.start, w0, w1);
        const b = std.math.clamp(seg.end, w0, w1);
        if (b <= a) continue;
        try bounds.append(gpa, .{ .t = a, .phase = seg.phase, .delta = 1 });
        try bounds.append(gpa, .{ .t = b, .phase = seg.phase, .delta = -1 });
    }
    std.mem.sortUnstable(Boundary, bounds.items, {}, struct {
        fn lt(_: void, a: Boundary, b: Boundary) bool {
            return a.t < b.t;
        }
    }.lt);

    var active: [Phase.count]i32 = @splat(0);
    var share: [Phase.count]f64 = @splat(0);
    var prev = w0;
    var i: usize = 0;
    while (true) {
        const now = if (i < bounds.items.len) bounds.items[i].t else w1;
        if (now > prev) {
            const dt: u64 = @intCast(now - prev);
            var total: i32 = 0;
            var distinct: usize = 0;
            var only: usize = 0;
            for (active, 0..) |c, ph| if (c > 0) {
                total += c;
                distinct += 1;
                only = ph;
            };
            if (total == 0) {
                s.idle_ns += dt;
            } else {
                for (active, 0..) |c, ph| if (c > 0) {
                    s.phases[ph].wall_ns += dt;
                    share[ph] += @as(f64, @floatFromInt(dt)) * ratio(@intCast(c), @intCast(total));
                };
                if (distinct == 1) s.phases[only].alone_ns += dt;
            }
            prev = now;
        }
        if (i >= bounds.items.len) break;
        active[@backingInt(bounds.items[i].phase)] += bounds.items[i].delta;
        i += 1;
    }
    for (share, &s.phases) |c, *ph| ph.share_ns = @intFromFloat(@round(c));
}

// ---------------------------------------------------------------- rendering

fn ratio(a: u64, b: u64) f64 {
    return if (b == 0) 0 else @as(f64, @floatFromInt(a)) / @as(f64, @floatFromInt(b));
}

fn ms(ns: u64) f64 {
    return @as(f64, @floatFromInt(ns)) / 1e6;
}

fn mb(bytes: u64) f64 {
    return @as(f64, @floatFromInt(bytes)) / (1024.0 * 1024.0);
}

fn rssLabel(scope: profile.RssScope) []const u8 {
    return switch (scope) {
        .run => "this run",
        .sampled => "sampled",
        .process => "process lifetime",
    };
}

pub const Setup = struct {
    indent: []const u8 = "",
    workers_used: u64 = 0,
    memory_peak: ?u64 = null,
    memory_limit: u64 = 0,
    remote_in_flight: usize = 0,
    remote_in_flight_env: bool = false,
};

fn writeBytes(w: *std.Io.Writer, bytes: u64) !void {
    if (bytes >= 1 << 30) return w.print("{d:.1} GB", .{mb(bytes) / 1024.0});
    return w.print("{d:.0} MB", .{mb(bytes)});
}

/// Write the `machine`, `workers`, `memory`, and optional `remote` lines shared by `--profile-summary` and `zpq info`.
pub fn writeSetup(w: *std.Io.Writer, m: system.Machine, setup: Setup) !void {
    if (m.cpus > 0) {
        try w.print("{s}machine  {d} CPU{s}", .{ setup.indent, m.cpus, if (m.cpus == 1) "" else "s" });
        if (m.cores) |cores| try w.print(" on {d} core{s}", .{ cores, if (cores == 1) "" else "s" });
        if (m.lambda_mb) |lmb| {
            try w.print(", Lambda {d} MB", .{lmb});
        } else if (m.cpu_quota != null or m.memory_limit != null) {
            try w.writeAll(", container ");
            if (m.cpu_quota) |q| try w.print("{d} CPU", .{q});
            if (m.cpu_quota != null and m.memory_limit != null) try w.writeAll(" / ");
            if (m.memory_limit) |cap| try writeBytes(w, cap);
        }
        try w.writeByte('\n');
    }
    if (m.workers > 0) {
        try w.print("{s}workers  {d}", .{ setup.indent, m.workers });
        if (setup.workers_used > 0 and setup.workers_used < m.workers) try w.print(" (used {d})", .{setup.workers_used});
        const reason = switch (m.worker_reason) {
            .explicit => "set with -j",
            .per_cpu => "one per CPU; -j N changes it",
            .per_core => if ((m.cores orelse 0) < system.hyperthread_threshold)
                "at least 16 (above 16 CPUs); -j N changes it"
            else
                "one per core (above 16 CPUs); -j N changes it",
            .cgroup_quota => "container CPU quota; -j N changes it",
            .lambda_tier => "Lambda tier; -j N changes it",
        };
        try w.print(", {s}\n", .{reason});
    }
    const mem_reason = switch (m.memory_reason) {
        .explicit => "set with --max-memory",
        .lambda_tier => "75% of Lambda; --max-memory SIZE changes it",
        .cgroup_limit => "75% of limit; --max-memory SIZE changes it",
        .linux_available, .windows_available => "80% of free; --max-memory SIZE changes it",
        .macos_half => "50% of RAM; --max-memory SIZE changes it",
        .fallback => "default; --max-memory SIZE changes it",
    };
    if (setup.memory_limit > 0) {
        try w.print("{s}memory   peak ", .{setup.indent});
        try writeBytes(w, setup.memory_peak orelse 0);
        try w.writeByte('/');
        try writeBytes(w, setup.memory_limit);
        try w.print(", {s}\n", .{mem_reason});
    } else if (setup.memory_peak) |peak| {
        try w.print("{s}memory   peak ", .{setup.indent});
        try writeBytes(w, peak);
        try w.writeByte('\n');
    } else if (m.memory > 0) {
        try w.print("{s}memory   ", .{setup.indent});
        try writeBytes(w, m.memory);
        try w.print(", {s}\n", .{mem_reason});
    }
    if (setup.remote_in_flight > 0) {
        const tail = if (setup.remote_in_flight_env) ", set with ZPQ_S3_IN_FLIGHT" else "; ZPQ_S3_IN_FLIGHT changes it";
        try w.print("{s}remote   up to {d} requests at once{s}\n", .{ setup.indent, setup.remote_in_flight, tail });
    }
}

/// The summary for a terminal: 80 columns.
pub fn writeText(s: Summary, p: *const profile.Profiler, w: *std.Io.Writer) !void {
    const cores = ratio(s.usage.user_ns + s.usage.sys_ns, s.total_ns);
    try w.print("zpq profile: {d:.2} ms wall, {d} threads, {d} events", .{ ms(s.total_ns), s.threads, s.events });
    if (s.dropped > 0) {
        try w.print("\n  {d} EVENTS DROPPED at the cap of {d}, which scales with the memory budget;\n" ++
            "  the figures below miss the later spans", .{ s.dropped, s.event_cap });
    }
    try w.print("\n  cpu user {d:.1} ms, sys {d:.1} ms ({d:.1} cores); {d} minor faults\n", .{
        ms(s.usage.user_ns), ms(s.usage.sys_ns), cores, s.usage.minor_faults,
    });
    try w.print("  rss peak {d:.0} MB ({s})", .{ mb(s.peak_rss), rssLabel(p.peak_rss_scope) });
    if (p.start_rss > 0) try w.print(", {d:.0} MB at start", .{mb(p.start_rss)});
    try w.writeByte('\n');
    const m = p.meta;
    try w.print("  {s} {s} {s}\n", .{ m.version, m.build_mode, m.target });
    try writeSetup(w, m.machine, .{
        .indent = "  ",
        .workers_used = s.workers_used,
        .memory_peak = if (p.ledger_peak > 0 or p.ledger_limit > 0) p.ledger_peak else null,
        .memory_limit = p.ledger_limit,
        .remote_in_flight = if (s.io.requests() > 0) m.s3_in_flight else 0,
        .remote_in_flight_env = m.s3_in_flight_env,
    });
    if (m.s3_preconnect_ns) |ns| {
        try w.print("  s3 preconnect: {d} connection(s) in {d:.2} ms\n", .{ m.s3_preconnect_opened, ms(ns) });
    }

    try w.writeAll("\nphase          wall ms   busy ms  share ms  alone ms    spans\n");
    for (s.phases, 0..) |ph, i| {
        const phase: Phase = @fromBackingInt(@intCast(i));
        if (phase == .wait or (ph.spans == 0 and ph.busy_ns == 0)) continue;
        try w.print("  {s:<11} {d:>8.2}  {d:>8.2}  {d:>8.2}  {d:>8.2}  {d:>7}\n", .{
            @tagName(phase), ms(ph.wall_ns), ms(ph.busy_ns), ms(ph.share_ns), ms(ph.alone_ns), ph.spans,
        });
    }
    if (s.idle_ns > 0) {
        try w.print("  {s:<11} {d:>8.2}  {s:>8}  {d:>8.2}\n", .{ "(idle)", ms(s.idle_ns), "", ms(s.idle_ns) });
    }
    try w.writeAll("  busy: time in the phase summed over threads (page-fault stalls included);\n" ++
        "  share: its share of wall time while phases overlap (sums to wall);\n" ++
        "  alone: wall time it ran with no other phase (the serial part)\n");

    try w.writeAll("\n");
    const io = s.io;
    if (io.requests() > 0) {
        const n: f64 = @floatFromInt(io.requests());
        try w.print("io     {d} GET + {d} PUT, {d:.1} MB; avg acquire {d:.1} ms, ttfb {d:.1} ms, body {d:.1} ms\n", .{
            io.gets, io.puts, mb(io.bytes), ms(io.acquire_ns) / n, ms(io.ttfb_ns) / n, ms(io.body_ns) / n,
        });
        try w.print("       {d} reused / {d} new connections, {d} retries, {d} errors, peak {d} in flight\n", .{
            io.reused, io.requests() - io.reused, io.retries, io.errors, s.peak_requests_in_flight,
        });
    }
    if (io.ranges > 0) {
        try w.print("       coalescing: {d} chunk ranges -> {d} merged ({d:.1}x) -> {d} requests\n", .{
            io.ranges, io.merged, ratio(io.ranges, io.merged), io.fetch_jobs,
        });
    }
    if (p.logical_prune) |lp| if (lp.row_groups > 0) {
        try w.print("prune  row groups: {d} total, {d} skipped, {d} full match", .{
            lp.row_groups, lp.skipped, lp.full_match,
        });
        if (lp.dict_pruned > 0) try w.print(" ({d} dict)", .{lp.dict_pruned});
        try w.writeByte('\n');
    };
    if (s.workers > 0) {
        try w.print("scan   {d} workers: user {d:.1} ms, sys {d:.1} ms, {d} minor faults\n", .{
            s.workers, ms(s.worker_user_ns), ms(s.worker_sys_ns), s.worker_minor_faults,
        });
    }
    const r = s.reconcile;
    try w.print("engine parse {d:.2} decode {d:.2} (wall {d:.2}) eval {d:.2} ms\n", .{
        ms(r.parse_ns), ms(r.decode_ns), ms(r.decode_wall_ns), ms(r.eval_ns),
    });
    try w.print("       agg {d:.2} encode {d:.2} ms\n", .{ ms(r.agg_ns), ms(r.encode_ns) });
}

/// A JSON object written member by member. Keys and values go through a handful of runtime calls rather than a
/// format string per member, which keeps this out of the binary's size budget (it ships in the Lambda).
const JsonObject = struct {
    w: *std.Io.Writer,
    first: bool = true,

    fn begin(w: *std.Io.Writer) !JsonObject {
        try w.writeByte('{');
        return .{ .w = w };
    }

    fn end(self: *JsonObject) !void {
        try self.w.writeByte('}');
    }

    fn key(self: *JsonObject, name: []const u8) !void {
        if (!self.first) try self.w.writeByte(',');
        self.first = false;
        try profile.writeJsonString(self.w, name);
        try self.w.writeByte(':');
    }

    fn int(self: *JsonObject, name: []const u8, v: u64) !void {
        try self.key(name);
        try self.w.printInt(v, 10, .lower, .{});
    }

    fn str(self: *JsonObject, name: []const u8, v: []const u8) !void {
        try self.key(name);
        try profile.writeJsonString(self.w, v);
    }

    fn object(self: *JsonObject, name: []const u8) !JsonObject {
        try self.key(name);
        return begin(self.w);
    }

    /// Every integer field of `v` under its own name, bar `n_*` lengths of arrays written separately.
    fn ints(self: *JsonObject, v: anytype) !void {
        const info = @typeInfo(@TypeOf(v)).@"struct";
        inline for (info.field_names, info.field_types) |name, T| {
            if (comptime @typeInfo(T) == .int and !std.mem.startsWith(u8, name, "n_")) {
                try self.int(name, @field(v, name));
            }
        }
    }
};

/// The summary as one JSON object, bounded in size: the query's text is cut to 512 bytes.
pub fn writeJson(s: Summary, p: *const profile.Profiler, w: *std.Io.Writer) !void {
    var o: JsonObject = try .begin(w);
    try o.int("total_ns", s.total_ns);
    try o.int("idle_ns", s.idle_ns);
    try o.int("threads", s.threads);
    try o.int("events", s.events);
    try o.int("dropped", s.dropped);
    try o.int("event_cap", s.event_cap);
    {
        var cpu = try o.object("cpu");
        try cpu.ints(s.usage);
        try cpu.int("peak_rss", s.peak_rss);
        try cpu.int("start_rss", p.start_rss);
        try cpu.str("peak_rss_scope", @tagName(p.peak_rss_scope));
        if (p.ledger_peak > 0 or p.ledger_limit > 0) try cpu.int("ledger_peak", p.ledger_peak);
        if (p.ledger_limit > 0) try cpu.int("ledger_limit", p.ledger_limit);
        try cpu.end();
    }
    try o.key("meta");
    try p.writeMetaJson(w, 512);
    {
        var phases = try o.object("phases");
        for (s.phases, 0..) |ph, i| {
            const phase: Phase = @fromBackingInt(@intCast(i));
            if (phase == .wait or (ph.spans == 0 and ph.busy_ns == 0)) continue;
            var one = try phases.object(@tagName(phase));
            try one.ints(ph);
            try one.end();
        }
        try phases.end();
    }
    if (s.io.requests() > 0) {
        var io = try o.object("io");
        // What is known about local files isn't measured here, so it isn't named either.
        try io.ints(s.io);
        try io.int("peak_in_flight", s.peak_requests_in_flight);
        try io.int("peak_bytes_in_flight", s.peak_bytes_in_flight);
        try io.end();
    }
    if (p.logical_prune) |lp| if (lp.row_groups > 0) {
        var prune = try o.object("prune");
        try prune.int("row_groups", lp.row_groups);
        try prune.int("skipped", lp.skipped);
        try prune.int("full_match", lp.full_match);
        try prune.int("dict_pruned", lp.dict_pruned);
        try prune.end();
    };
    if (s.workers > 0) {
        var workers = try o.object("workers");
        try workers.int("count", s.workers);
        try workers.int("used", s.workers_used);
        try workers.int("user_ns", s.worker_user_ns);
        try workers.int("sys_ns", s.worker_sys_ns);
        try workers.int("minor_faults", s.worker_minor_faults);
        try workers.end();
    }
    {
        var engine = try o.object("engine");
        try engine.ints(s.reconcile);
        try engine.end();
    }
    try o.end();
}

// ---------------------------------------------------------------- tests

const testing = std.testing;

fn fakeProfiler() !*profile.Profiler {
    const p = try profile.Profiler.create(testing.allocator, .{ .sample_interval_ns = 0 }, .{ .query = "q" });
    p.finish();
    return p;
}

test "exclusive time and the wall shares add up to the wall time" {
    if (!profile.enabled) return error.SkipZigTest;
    const p = try fakeProfiler();
    defer p.destroy();
    const t0 = p.epoch_ns;
    const main = p.thread(.main).?;
    // main: query [0,100) with a scan wait [10,90); worker: decode [10,60) holding a request [30,40); filter
    // [60,80). Times in ns past the epoch.
    main.record(.scan, t0 + 10, t0 + 90, profile.args(.{}));
    main.record(.query, t0, t0 + 100, profile.args(.{}));
    const Worker = struct {
        fn run(prof: *profile.Profiler, base: i64) void {
            const w = prof.thread(.scan).?;
            w.record(.http_get, base + 30, base + 40, profile.args(.{ 1, 10, 20 }));
            w.record(.decode, base + 10, base + 60, profile.args(.{}));
            w.record(.filter, base + 60, base + 80, profile.args(.{}));
        }
    };
    const th = try std.Thread.spawn(.{}, Worker.run, .{ p, t0 });
    th.join();

    const s = try compute(testing.allocator, p);
    try testing.expectEqual(@as(u64, 100), s.total_ns);
    const ph = s.phases;
    try testing.expectEqual(@as(u64, 40), ph[@backingInt(Phase.decode)].busy_ns);
    try testing.expectEqual(@as(u64, 10), ph[@backingInt(Phase.io)].busy_ns);
    try testing.expectEqual(@as(u64, 20), ph[@backingInt(Phase.filter)].busy_ns);
    // query's own time: [0,10) and [90,100); the scan wait counts for nothing.
    try testing.expectEqual(@as(u64, 20), ph[@backingInt(Phase.other)].busy_ns);
    try testing.expectEqual(@as(u64, 0), ph[@backingInt(Phase.wait)].busy_ns);
    var share_sum: u64 = s.idle_ns;
    for (ph) |x| share_sum += x.share_ns;
    try testing.expectEqual(s.total_ns, share_sum);
    // [80,90) nobody works.
    try testing.expectEqual(@as(u64, 10), s.idle_ns);
    try testing.expectEqual(@as(u64, 50), s.reconcile.decode_ns);
}

test "overlapping phases on two threads split the wall by thread count" {
    if (!profile.enabled) return error.SkipZigTest;
    const p = try fakeProfiler();
    defer p.destroy();
    const t0 = p.epoch_ns;
    const main = p.thread(.main).?;
    // The coordinator waits throughout, so only the workers' phases compete.
    main.record(.scan, t0, t0 + 100, profile.args(.{}));
    main.record(.query, t0, t0 + 100, profile.args(.{}));
    const Worker = struct {
        fn run(prof: *profile.Profiler, base: i64, kind: Kind) void {
            prof.thread(.scan).?.record(kind, base, base + 100, profile.args(.{}));
        }
    };
    for ([_]Kind{ .decode, .decode, .http_get }) |k| {
        const th = try std.Thread.spawn(.{}, Worker.run, .{ p, t0, k });
        th.join();
    }
    const s = try compute(testing.allocator, p);
    // The threads ran one after another, but their spans overlap in time: two decoding, one fetching.
    try testing.expectEqual(@as(u64, 67), s.phases[@backingInt(Phase.decode)].share_ns);
    try testing.expectEqual(@as(u64, 33), s.phases[@backingInt(Phase.io)].share_ns);
    try testing.expectEqual(@as(u64, 100), s.phases[@backingInt(Phase.io)].wall_ns);
    try testing.expectEqual(@as(u64, 0), s.phases[@backingInt(Phase.io)].alone_ns);
    try testing.expectEqual(@as(u64, 200), s.phases[@backingInt(Phase.decode)].busy_ns);
}

test "the summary reports events dropped at the cap" {
    if (!profile.enabled) return error.SkipZigTest;
    const p = try profile.Profiler.create(testing.allocator, .{ .sample_interval_ns = 0, .max_events = 100 }, .{});
    defer p.destroy();
    const t = p.thread(.main).?;
    for (0..1000) |i| t.record(.filter, @intCast(i), @intCast(i + 1), profile.args(.{}));
    p.finish();
    const s = try compute(testing.allocator, p);
    try testing.expect(s.dropped >= 900);
    try testing.expectEqual(@as(u64, 100), s.event_cap);

    var aw: std.Io.Writer.Allocating = .init(testing.allocator);
    defer aw.deinit();
    try writeText(s, p, &aw.writer);
    try testing.expect(std.mem.indexOf(u8, aw.written(), "EVENTS DROPPED at the cap of 100") != null);
    aw.clearRetainingCapacity();
    try writeJson(s, p, &aw.writer);
    const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, aw.written(), .{});
    defer parsed.deinit();
    try testing.expectEqual(@as(i64, @intCast(s.dropped)), parsed.value.object.get("dropped").?.integer);
    try testing.expectEqual(@as(i64, 100), parsed.value.object.get("event_cap").?.integer);
}

test "the text summary says busy, not CPU, and leaves out pruning a write does not record" {
    if (!profile.enabled) return error.SkipZigTest;
    const p = try fakeProfiler();
    defer p.destroy();
    const t0 = p.epoch_ns;
    const main = p.thread(.main).?;
    main.record(.encode, t0 + 10, t0 + 50, profile.args(.{}));
    main.record(.query, t0, t0 + 100, profile.args(.{}));
    const s = try compute(testing.allocator, p);
    var aw: std.Io.Writer.Allocating = .init(testing.allocator);
    defer aw.deinit();
    try writeText(s, p, &aw.writer);
    const text = aw.written();
    try testing.expect(std.mem.indexOf(u8, text, "prune") == null);
    try testing.expect(std.mem.indexOf(u8, text, "crit") == null);
    try testing.expect(std.mem.indexOf(u8, text, "share ms") != null);
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| try testing.expect(line.len <= 80);
}

test "the summary omits unmeasured fields and keeps text within 80 columns" {
    if (!profile.enabled) return error.SkipZigTest;
    const p = try profile.Profiler.create(testing.allocator, .{ .sample_interval_ns = 0 }, .{ .query = "SELECT 1" });
    defer p.destroy();
    const t0 = p.epoch_ns;
    const main = p.thread(.main).?;
    main.record(.parse_query, t0, t0 + 5, profile.args(.{}));
    main.record(.plan, t0 + 5, t0 + 10, profile.args(.{ 1, 2, 4 }));
    main.record(.phase_wait, t0 + 10, t0 + 20, profile.args(.{2}));
    main.record(.query, t0, t0 + 25, profile.args(.{}));
    p.noteLedger(1024, 0);
    p.finish();

    const s = try compute(testing.allocator, p);
    var aw: std.Io.Writer.Allocating = .init(testing.allocator);
    defer aw.deinit();
    try writeText(s, p, &aw.writer);
    try testing.expect(std.mem.indexOf(u8, aw.written(), "io ") == null);
    try testing.expect(std.mem.indexOf(u8, aw.written(), "prune") == null);
    try testing.expect(std.mem.indexOf(u8, aw.written(), "engine read") == null);
    try testing.expect(std.mem.indexOf(u8, aw.written(), "engine parse") != null);
    try testing.expect(std.mem.indexOf(u8, aw.written(), "  memory   peak 0 MB\n") != null);
    var lines = std.mem.splitScalar(u8, aw.written(), '\n');
    while (lines.next()) |line| try testing.expect(line.len <= 80);

    aw.clearRetainingCapacity();
    try writeJson(s, p, &aw.writer);
    {
        const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, aw.written(), .{});
        defer parsed.deinit();
        const obj = parsed.value.object;
        const meta = obj.get("meta").?.object;
        try testing.expect(meta.get("s3_preconnect_ns") == null);
        try testing.expect(meta.get("s3_preconnect_opened") == null);
        try testing.expect(obj.get("cpu").?.object.get("ledger_peak") != null);
        try testing.expect(obj.get("cpu").?.object.get("ledger_limit") == null);
        for ([_][]const u8{ "chunks", "chunk_ns", "top_chunks", "io", "prune", "workers", "peak_buffered_bytes" }) |k| {
            try testing.expect(obj.get(k) == null);
        }
        try testing.expect(obj.get("engine").?.object.get("read_ns") == null);
        try testing.expectEqual(@as(i64, 0), obj.get("engine").?.object.get("decode_wall_ns").?.integer);
    }

    p.notePrune(.{ .row_groups = 5, .skipped = 2, .full_match = 1, .dict_pruned = 1 });
    aw.clearRetainingCapacity();
    try writeText(s, p, &aw.writer);
    try testing.expect(std.mem.indexOf(u8, aw.written(), "prune  row groups: 5 total, 2 skipped, 1 full match (1 dict)\n") != null);
    try testing.expect(std.mem.indexOf(u8, aw.written(), "filtered") == null);
    try testing.expect(std.mem.indexOf(u8, aw.written(), "pages") == null);

    aw.clearRetainingCapacity();
    try writeJson(s, p, &aw.writer);
    {
        const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, aw.written(), .{});
        defer parsed.deinit();
        const prune = parsed.value.object.get("prune").?.object;
        try testing.expectEqual(@as(i64, 5), prune.get("row_groups").?.integer);
        try testing.expectEqual(@as(i64, 2), prune.get("skipped").?.integer);
        try testing.expectEqual(@as(i64, 1), prune.get("full_match").?.integer);
        try testing.expectEqual(@as(i64, 1), prune.get("dict_pruned").?.integer);
        for ([_][]const u8{ "filtered", "pages", "pages_skipped", "stats_answered", "skipped_by" }) |k| {
            try testing.expect(prune.get(k) == null);
        }
    }
}

test "profile summary head shows machine, workers, memory and remote choices within 80 columns" {
    if (!profile.enabled) return error.SkipZigTest;
    const p = try profile.Profiler.create(testing.allocator, .{ .sample_interval_ns = 0 }, .{
        .machine = .{
            .cpus = 32,
            .cores = 16,
            .workers = 16,
            .worker_reason = .per_core,
            .memory = 51200 << 20,
            .memory_reason = .linux_available,
        },
        .s3_in_flight = 64,
        .query = "SELECT 1",
    });
    defer p.destroy();
    const t0 = p.epoch_ns;
    const main = p.thread(.main).?;
    main.record(.scan, t0, t0 + 10, profile.args(.{3}));
    main.record(.http_get, t0, t0 + 5, profile.args(.{ 0, 10, 10 }));
    main.record(.query, t0, t0 + 15, profile.args(.{}));
    p.noteLedger(412 << 20, 51200 << 20);
    p.finish();

    const s = try compute(testing.allocator, p);
    var aw: std.Io.Writer.Allocating = .init(testing.allocator);
    defer aw.deinit();
    try writeText(s, p, &aw.writer);
    const text = aw.written();
    try testing.expect(std.mem.indexOf(u8, text, "  machine  32 CPUs on 16 cores\n") != null);
    try testing.expect(std.mem.indexOf(u8, text, "  workers  16 (used 3), one per core (above 16 CPUs); -j N changes it\n") != null);
    try testing.expect(std.mem.indexOf(u8, text, "  memory   peak 412 MB/50.0 GB, 80% of free; --max-memory SIZE changes it\n") != null);
    try testing.expect(std.mem.indexOf(u8, text, "  remote   up to 64 requests at once; ZPQ_S3_IN_FLIGHT changes it\n") != null);
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| try testing.expect(line.len <= 80);

    aw.clearRetainingCapacity();
    try writeJson(s, p, &aw.writer);
    const parsed = try std.json.parseFromSlice(std.json.Value, testing.allocator, aw.written(), .{});
    defer parsed.deinit();
    const meta = parsed.value.object.get("meta").?.object;
    try testing.expectEqual(@as(i64, 32), meta.get("cpu_count").?.integer);
    try testing.expectEqual(@as(i64, 16), meta.get("physical_cores").?.integer);
    try testing.expectEqual(@as(i64, 16), meta.get("parallelism").?.integer);
    try testing.expectEqualStrings("per_core", meta.get("parallelism_reason").?.string);
    try testing.expectEqualStrings("linux_available", meta.get("memory_reason").?.string);

    aw.clearRetainingCapacity();
    try writeSetup(&aw.writer, .{
        .cpus = 32,
        .cores = 16,
        .workers = 4,
        .worker_reason = .cgroup_quota,
        .cpu_quota = 4,
        .memory = 768 << 20,
        .memory_reason = .cgroup_limit,
        .memory_limit = 1 << 30,
    }, .{});
    try testing.expect(std.mem.indexOf(u8, aw.written(), "machine  32 CPUs on 16 cores, container 4 CPU / 1.0 GB\n") != null);
    try testing.expect(std.mem.indexOf(u8, aw.written(), "memory   768 MB, 75% of limit; --max-memory SIZE changes it\n") != null);

    aw.clearRetainingCapacity();
    try writeSetup(&aw.writer, .{
        .cpus = 24,
        .cores = 12,
        .workers = 16,
        .worker_reason = .per_core,
    }, .{});
    try testing.expect(std.mem.indexOf(u8, aw.written(), "workers  16, at least 16 (above 16 CPUs); -j N changes it\n") != null);
    lines = std.mem.splitScalar(u8, aw.written(), '\n');
    while (lines.next()) |line| try testing.expect(line.len <= 80);

    p.meta.machine.workers = 4;
    p.meta.machine.worker_reason = .explicit;
    p.meta.machine.memory_reason = .explicit;
    var s_local = s;
    s_local.io = .{};
    aw.clearRetainingCapacity();
    try writeText(s_local, p, &aw.writer);
    try testing.expect(std.mem.indexOf(u8, aw.written(), "  workers  4 (used 3), set with -j\n") != null);
    try testing.expect(std.mem.indexOf(u8, aw.written(), "  memory   peak 412 MB/50.0 GB, set with --max-memory\n") != null);
    try testing.expect(std.mem.indexOf(u8, aw.written(), "  remote ") == null);
    lines = std.mem.splitScalar(u8, aw.written(), '\n');
    while (lines.next()) |line| try testing.expect(line.len <= 80);
}
