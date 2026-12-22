//! The CLI's staging entry points, run in-process: `cte.run` stages a query's CTEs and derived tables, `setops.run`
//! stages a set operation's branches. Each goes through a stager that writes a stage's file as a copy of a small
//! fixture and records what it was asked (which stages, whose text, what the user's own query was given), so the walk
//! over a plan is exercised as the CLI runs it without an engine under it. `core/expr/stack_tests.zig` measures the
//! planners; this measures the walks over what they plan, on the same terms: one thread, a stack painted from its
//! measured bound, two sizes, and the difference between the two high-water marks.
//!
//! Each shape is read twice: planned and run together, as the CLI does, and run alone from a plan made beforehand, so a
//! stage loop's own cost is not hidden behind its planner's. Both sizes must take the route asserted for them: the
//! stages the plan names run once each, in order, and the user's query is finished once, as the user's.
const std = @import("std");
const builtin = @import("builtin");
const zpq = @import("../zpq.zig");
const stack_guard = zpq.core.stack_guard;
const sql_cte = zpq.core.expr.sql_cte;
const sql_setops = zpq.core.expr.sql_setops;
const cte = @import("cte.zig");
const setops = @import("setops.zig");

/// A table of three rows (`id`, `group`, `value`), the file every stage is a copy of. Relative to the repository root,
/// where the unit tests run.
const fixture = "packaging/fixtures/tiny.parquet";

/// What a stager was asked.
const Recorder = struct {
    io: std.Io,
    /// The directory whose files `finish` counts: where the stages' files are when the user's query runs. Empty for a
    /// set operation, whose scratch directory is named by the run: the last stage's directory.
    watch: []const u8,
    seen: [512]u8 = undefined,
    seen_len: usize = 0,
    /// Stages run for a branch or a CTE of the user's, and stages of zpq's own over scratch files.
    leaf: usize = 0,
    over: usize = 0,
    finishes: usize = 0,
    origin: setops.Origin = .generated,
    files: usize = 0,
    final: [512]u8 = undefined,
    final_len: usize = 0,
    failure: ?anyerror = null,

    fn stager(self: *Recorder) setops.Stager {
        return .{ .ptr = self, .stage = stage, .finish = finish, .say = say };
    }

    fn stage(ptr: *anyopaque, _: []const u8, out: []const u8, leaf: bool) anyerror!void {
        const self: *Recorder = @ptrCast(@alignCast(ptr));
        if (leaf) self.leaf += 1 else self.over += 1;
        const parent = std.fs.path.dirname(out) orelse ".";
        self.seen_len = @min(parent.len, self.seen.len);
        @memcpy(self.seen[0..self.seen_len], parent[0..self.seen_len]);
        try std.Io.Dir.cwd().copyFile(fixture, std.Io.Dir.cwd(), out, self.io, .{});
    }

    fn finish(ptr: *anyopaque, sql: []const u8, origin: setops.Origin) anyerror!void {
        const self: *Recorder = @ptrCast(@alignCast(ptr));
        self.finishes += 1;
        self.origin = origin;
        self.final_len = @min(sql.len, self.final.len);
        @memcpy(self.final[0..self.final_len], sql[0..self.final_len]);
        var dir = try std.Io.Dir.cwd().openDir(self.io, if (self.watch.len > 0) self.watch else self.seen[0..self.seen_len], .{ .iterate = true });
        defer dir.close(self.io);
        var it = dir.iterate();
        while (try it.next(self.io)) |entry| if (entry.kind == .file) {
            self.files += 1;
        };
    }

    fn say(_: []const u8) void {}

    fn finalText(self: *const Recorder) []const u8 {
        return self.final[0..self.final_len];
    }
};

const Shape = enum { cte_chain, derived_tables, union_all, union_distinct };

fn staged(shape: Shape) bool {
    return shape == .cte_chain or shape == .derived_tables;
}

/// The query of `n` CTEs, derived tables or branches. A set operation ends in a tail of the user's.
const tail = "ORDER BY 1 LIMIT 5";

fn text(a: std.mem.Allocator, shape: Shape, n: usize) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    switch (shape) {
        .cte_chain => {
            try out.appendSlice(a, "WITH c0 AS (SELECT id FROM 't')");
            for (1..n) |k| try out.print(a, ", c{d} AS (SELECT id FROM c{d})", .{ k, k - 1 });
            try out.print(a, " SELECT id FROM c{d}", .{n - 1});
        },
        .derived_tables => {
            try out.appendSlice(a, "SELECT id FROM ");
            for (0..n) |_| try out.appendSlice(a, "(SELECT id FROM ");
            try out.appendSlice(a, "'t'");
            for (0..n) |_| try out.append(a, ')');
        },
        .union_all, .union_distinct => {
            try out.appendSlice(a, "SELECT 1");
            const link = if (shape == .union_all) " UNION ALL SELECT 1" else " UNION SELECT 1";
            for (1..n) |_| try out.appendSlice(a, link);
            try out.appendSlice(a, " " ++ tail);
        },
    }
    return out.toOwnedSlice(a);
}

const Plan = union(enum) { cte: sql_cte.Plan, setop: sql_setops.Compound };

/// What the CLI's `runParsedOnce` makes of `sql`, before it runs a stage.
fn plan(a: std.mem.Allocator, shape: Shape, sql: []const u8, dir: []const u8) !Plan {
    if (staged(shape)) return .{ .cte = (try sql_cte.plan(a, sql, dir)) orelse return error.NotStaged };
    return .{ .setop = (try sql_setops.split(a, sql)) orelse return error.NotACompound };
}

/// One read of a shape at one of its two sizes: planned here with its run, or run alone from a plan made beforehand.
const Read = struct {
    job: *Job,
    /// Which of the job's two sizes.
    index: usize,
    made: ?Plan = null,
    rec: Recorder,

    fn go(self: *Read) void {
        var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
        defer arena.deinit();
        const job = self.job;
        const p: Plan = self.made orelse made: {
            const planned = plan(arena.allocator(), job.shape, job.texts[self.index], job.dir) catch |err| {
                self.rec.failure = err;
                return;
            };
            break :made planned;
        };
        const gpa = std.heap.page_allocator;
        const result = switch (p) {
            .cte => |cp| cte.run(gpa, self.rec.io, cp, job.dir, self.rec.stager(), null, null),
            .setop => |sp| setops.run(gpa, self.rec.io, sp, job.hint, self.rec.stager()),
        };
        result catch |err| {
            self.rec.failure = err;
        };
    }
};

const Job = struct {
    io: std.Io,
    shape: Shape,
    sizes: [2]usize,
    texts: [2][]const u8 = undefined,
    /// A CTE's scratch directory, or the directory a set operation puts its own in.
    dir: []const u8,
    hint: []const u8,
    /// Where the files are when the user's query runs.
    watch: []const u8,
    /// Planned and run, then run alone: the recorders and marks of each size.
    together: [2]Read = undefined,
    alone: [2]Read = undefined,
    marks: [4]?usize = @splat(null),
    failure: ?anyerror = null,

    fn read(self: *Job, index: usize) Read {
        return .{ .job = self, .index = index, .rec = .{ .io = self.io, .watch = self.watch } };
    }

    fn run(self: *Job) void {
        var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
        defer arena.deinit();
        const a = arena.allocator();
        for (self.sizes, 0..) |n, i| self.texts[i] = text(a, self.shape, n) catch |err| return self.fail(err);
        // Once first, so what a first read does once per thread is in no mark.
        var warm = self.read(0);
        warm.go();
        if (warm.rec.failure) |err| return self.fail(err);
        for (0..2) |i| {
            self.together[i] = self.read(i);
            self.alone[i] = self.read(i);
            self.alone[i].made = plan(a, self.shape, self.texts[i], self.dir) catch |err| return self.fail(err);
        }
        for (0..2) |i| {
            self.marks[i] = stack_guard.highWater(Read.go, .{&self.together[i]});
            self.marks[2 + i] = stack_guard.highWater(Read.go, .{&self.alone[i]});
        }
    }

    fn fail(self: *Job, err: anyerror) void {
        self.failure = err;
    }
};

/// A stage loop costs no stack of its own, however many stages it runs; a planner that nests may cost a bounded frame a
/// level, as `stack_tests.zig` holds it to.
const chain_slack: usize = 4 << 10;
const nesting_ceiling: usize = if (builtin.mode == .debug) 16 << 10 else 2 << 10;

/// Runs `shape` at `sizes` on a thread of its own and checks both sizes' route and stack.
fn check(shape: Shape, sizes: [2]usize) !void {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, "painted thread stacks");
    var tmp = zpq.test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    const a = std.testing.allocator;
    const cte_dir = try std.fmt.allocPrint(a, "{s}/cte", .{tmp.path});
    defer a.free(cte_dir);

    var job: Job = .{
        .io = std.testing.io,
        .shape = shape,
        .sizes = sizes,
        .dir = cte_dir,
        .hint = tmp.path,
        .watch = if (staged(shape)) cte_dir else "",
    };
    const saved = zpq.core.expr.sql_parser.diagnostic_fn;
    zpq.core.expr.sql_parser.diagnostic_fn = quiet;
    defer zpq.core.expr.sql_parser.diagnostic_fn = saved;
    // The thread's size only has to hold the read: nothing asserted depends on it.
    const t = try std.Thread.spawn(.{ .stack_size = 64 << 20 }, Job.run, .{&job});
    t.join();
    if (job.failure) |err| return err;

    const report = std.c.getenv("ZPQ_STACK_REPORT") != null;
    for ([2][2]Read{ job.together, job.alone }) |reads| {
        for (reads, sizes) |r, n| {
            if (r.rec.failure) |err| {
                std.debug.print("stage: {s} at {d}: {s}\n", .{ @tagName(shape), n, @errorName(err) });
                return err;
            }
            // The route: every branch or stage once, then the user's query once, as the user's.
            try std.testing.expectEqual(n, r.rec.leaf);
            try std.testing.expectEqual(@as(usize, 1), r.rec.finishes);
            try std.testing.expectEqual(setops.Origin.user, r.rec.origin);
            switch (shape) {
                .cte_chain, .derived_tables => {
                    // Each stage's file is there when the user's query runs, and nothing else is.
                    try std.testing.expectEqual(n, r.rec.files);
                    try std.testing.expectEqual(@as(usize, 0), r.rec.over);
                },
                .union_all => {
                    // Matching branches skip prepareWith: one raw file per branch and no extra rewrite stages.
                    try std.testing.expectEqual(n, r.rec.files);
                    try std.testing.expectEqual(@as(usize, 0), r.rec.over);
                },
                .union_distinct => try std.testing.expect(r.rec.over >= n - 1),
            }
            if (!staged(shape)) try std.testing.expect(std.mem.indexOf(u8, r.rec.finalText(), tail) != null);
        }
    }
    const names = [4][]const u8{ "planned and run", "planned and run", "run", "run" };
    for (job.marks, 0..) |m, i| {
        const mark = m orelse {
            std.debug.print("stage: {s}: no mark for {s} at {d}\n", .{ @tagName(shape), names[i], sizes[i % 2] });
            return error.TestUnexpectedResult;
        };
        if (report) {
            std.debug.print("stage: {s} {s} at {d}: {d} bytes\n", .{ @tagName(shape), names[i], sizes[i % 2], mark });
        }
    }
    for ([_]usize{ 0, 2 }) |lo| {
        const grew = job.marks[lo + 1].? -| job.marks[lo].?;
        const nests = staged(shape) and lo == 0;
        const ok = if (nests) grew / (sizes[1] - sizes[0]) < nesting_ceiling else grew < chain_slack;
        if (!ok) std.debug.print("stage: {s} {s}: {d} then {d} bytes (FAILS)\n", .{
            @tagName(shape), names[lo], job.marks[lo].?, job.marks[lo + 1].?,
        });
        try std.testing.expect(ok);
    }
}

fn quiet(_: []const u8) void {}

test "a chain of 998 CTEs stages one file each, in a loop, and the user's query is finished once" {
    try check(.cte_chain, .{ 200, 998 });
}

test "nested derived tables stage one file each, in a loop" {
    try check(.derived_tables, .{ 200, 800 });
}

test "a 250-branch UNION ALL stages each branch once, then the user's tail, on the stack a 2,000-branch one uses" {
    try check(.union_all, .{ 250, 2_000 });
}

test "a UNION chain stages its combining queries in a loop" {
    try check(.union_distinct, .{ 250, 1_000 });
}

test "past a thousand CTEs the plan is refused by name before any stage runs" {
    if (comptime zpq.test_skip.lacks(.posix)) return zpq.test_skip.skipNeeding(.posix, "thread stacks");
    const Refuse = struct {
        err: ?anyerror = null,
        planned: bool = false,
        fn run(self: *@This()) void {
            var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
            defer arena.deinit();
            const sql = text(arena.allocator(), .cte_chain, 1_001) catch return;
            if (sql_cte.plan(arena.allocator(), sql, "d")) |p| {
                self.planned = p != null;
            } else |err| self.err = err;
        }
    };
    const saved = zpq.core.expr.sql_parser.diagnostic_fn;
    zpq.core.expr.sql_parser.diagnostic_fn = quiet;
    defer zpq.core.expr.sql_parser.diagnostic_fn = saved;
    var refuse: Refuse = .{};
    // A thread with room for the deepest of them, so the counter and not the stack is what refuses.
    const t = try std.Thread.spawn(.{ .stack_size = 64 << 20 }, Refuse.run, .{&refuse});
    t.join();
    try std.testing.expect(!refuse.planned);
    try std.testing.expect(refuse.err != null and refuse.err.? == error.QueryTooDeep);
}
