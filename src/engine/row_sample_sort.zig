//! Sample-sort complete row keys; each scattered entry keeps its source tail arena identity.
const std = @import("std");
const rank = @import("rank.zig");
const hw = @import("../core/hw.zig");
const memory = @import("../core/memory.zig");
const spawn = @import("../core/spawn.zig");
const worker_stack = @import("../core/scan/types.zig").WORKER_STACK_SIZE;
const builtin = @import("builtin");
threadlocal var test_stack_size: ?usize = null;

pub const Entry = struct { key: rank.InlineEntry, index: usize };

const Context = struct {
    arenas: []const []const u8,
    fn less(c: Context, a: Entry, b: Entry) bool {
        return a.key.orderRuns(b.key, c.arenas) == .lt;
    }
};

const Sort = struct {
    source: []const Entry,
    target: []Entry,
    splitters: []const Entry,
    counts: []usize,
    ends: []usize,
    workers: usize,
    context: Context,
    phase: enum { count, scatter, sort } = .count,
    cursor: std.atomic.Value(usize) = .init(0),

    const Task = struct { sort: *Sort };

    fn bucket(s: *const Sort, entry: Entry) usize {
        var lo: usize = 0;
        var hi = s.splitters.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            if (s.context.less(entry, s.splitters[mid])) hi = mid else lo = mid + 1;
        }
        return lo;
    }

    fn run(task: *Task) void {
        const s = task.sort;
        const buckets = s.splitters.len + 1;
        while (true) {
            const index = s.cursor.fetchAdd(1, .monotonic);
            const limit = if (s.phase == .sort) buckets else s.workers;
            if (index >= limit) return;
            if (s.phase == .sort) {
                const lo = if (index == 0) 0 else s.ends[index - 1];
                std.mem.sortUnstable(Entry, s.target[lo..s.ends[index]], s.context, Context.less);
                continue;
            }
            const lo = s.source.len / s.workers * index + @min(index, s.source.len % s.workers);
            const hi = s.source.len / s.workers * (index + 1) + @min(index + 1, s.source.len % s.workers);
            const counts = s.counts[index * buckets ..][0..buckets];
            if (s.phase == .count) {
                @memset(counts, 0);
                for (s.source[lo..hi]) |entry| counts[s.bucket(entry)] += 1;
            } else {
                for (s.source[lo..hi]) |entry| {
                    const b = s.bucket(entry);
                    s.target[counts[b]] = entry;
                    counts[b] += 1;
                }
            }
        }
    }

    fn runPhase(s: *Sort, tasks: []Task, phase: @TypeOf(s.phase)) void {
        s.phase = phase;
        s.cursor.store(0, .monotonic);
        const stack = if (builtin.is_test) test_stack_size orelse worker_stack else worker_stack;
        if (tasks.len == 1 or !spawn.runTree(Task, tasks, .{ .stack_size = stack }, run)) run(&tasks[0]);
    }
};

/// Upper bound on temporary storage allocated by `sort` for `len` entries and `workers_in` workers.
pub fn workBytes(len: usize, workers_in: usize) usize {
    if (len < 2 or workers_in <= 1) return 0;
    const workers = @min(len, workers_in);
    const cache = hw.l2BytesPerWorkerOr(hw.default_l2_bytes_per_worker);
    const bytes = len *| @sizeOf(Entry);
    const bucket_count = @min(len, @max(workers, std.math.divCeil(usize, bytes, cache) catch len));
    const histogram_len = workers *| bucket_count;
    const sample_count = @min(len, bucket_count *| workers);
    return bytes +|
        sample_count *| @sizeOf(Entry) +|
        (bucket_count -| 1) *| @sizeOf(Entry) +|
        histogram_len *| @sizeOf(usize) +|
        bucket_count *| @sizeOf(usize) +|
        workers *| @sizeOf(Sort.Task);
}

/// Derives the largest worker count whose `workBytes` fit in `available_bytes`, falling back to `1`.
pub fn fundedWorkers(len: usize, requested: usize, available_bytes: usize) usize {
    const top = @min(len, @max(@as(usize, 1), requested));
    var w = top;
    while (w >= 2) : (w -= 1) {
        if (workBytes(len, w) <= available_bytes) return w;
    }
    return 1;
}

/// The allocator must be ledger-charged. On failure, entries are unchanged and the caller can retry the old route.
pub fn sort(allocator: std.mem.Allocator, entries: []Entry, arenas: []const []const u8, threads: usize) !void {
    return sortWithTasks(allocator, entries, arenas, threads, threads);
}

/// Ledger-funded sample sort: derives worker count from `budget.available()`, stepping down cleanly
/// to zero-heap in-place unstable sort when credit is tight.
pub fn sortBudgeted(
    gpa: std.mem.Allocator,
    budget: *memory.SharedBudget,
    entries: []Entry,
    arenas: []const []const u8,
    threads: usize,
) !void {
    if (entries.len < 2) return;
    const w = fundedWorkers(entries.len, threads, budget.available());
    if (w <= 1) {
        std.mem.sortUnstable(Entry, entries, Context{ .arenas = arenas }, Context.less);
        return;
    }
    var charged: memory.Charged = .{ .child = gpa, .budget = budget };
    try sortWithTasks(charged.allocator(), entries, arenas, w, w);
}

fn sortWithTasks(
    allocator: std.mem.Allocator,
    entries: []Entry,
    arenas: []const []const u8,
    threads: usize,
    task_limit: usize,
) !void {
    if (entries.len < 2) return;
    const workers = @min(entries.len, @max(1, threads));
    const cache = hw.l2BytesPerWorkerOr(hw.default_l2_bytes_per_worker);
    const bytes = std.math.mul(usize, entries.len, @sizeOf(Entry)) catch return error.OutOfMemory;
    const bucket_count = @min(entries.len, @max(workers, std.math.divCeil(usize, bytes, cache) catch return error.OutOfMemory));
    const histogram_len = std.math.mul(usize, workers, bucket_count) catch return error.OutOfMemory;
    const sample_count = @min(entries.len, std.math.mul(usize, bucket_count, workers) catch return error.OutOfMemory);
    const sample = try allocator.alloc(Entry, sample_count);
    defer allocator.free(sample);
    const splitters = try allocator.alloc(Entry, bucket_count - 1);
    defer allocator.free(splitters);
    const target = try allocator.alloc(Entry, entries.len);
    defer allocator.free(target);
    const counts = try allocator.alloc(usize, histogram_len);
    defer allocator.free(counts);
    const ends = try allocator.alloc(usize, bucket_count);
    defer allocator.free(ends);
    const tasks = try allocator.alloc(Sort.Task, @max(1, @min(workers, task_limit)));
    defer allocator.free(tasks);
    for (sample, 0..) |*out, i| {
        const at = entries.len / sample_count * i + @min(i, entries.len % sample_count);
        out.* = entries[at];
    }
    const context: Context = .{ .arenas = arenas };
    std.mem.sortUnstable(Entry, sample, context, Context.less);
    for (splitters, 0..) |*out, i| out.* = sample[(i + 1) * (sample_count / bucket_count) - 1];
    var state: Sort = .{ .source = entries, .target = target, .splitters = splitters, .counts = counts, .ends = ends, .workers = workers, .context = context };
    for (tasks) |*task| task.* = .{ .sort = &state };
    state.runPhase(tasks, .count);
    var at: usize = 0;
    for (0..bucket_count) |b| {
        for (0..workers) |w| {
            const slot = &counts[w * bucket_count + b];
            const n = slot.*;
            slot.* = at;
            at += n;
        }
        ends[b] = at;
    }
    std.debug.assert(at == entries.len);
    state.runPhase(tasks, .scatter);
    state.runPhase(tasks, .sort);
    @memcpy(entries, target);
}

test "sample sort preserves complete cross-run order and survives allocation failure" {
    const testing = std.testing;
    std.debug.print("row sort entry bytes={d}, inline key bytes={d}\n", .{ @sizeOf(Entry), @sizeOf(rank.InlineEntry) });
    var budget: memory.SharedBudget = .{ .limit = 1 << 20 };
    var left: rank.KeyTails = .{ .charged = .{ .child = testing.allocator, .budget = &budget }, .run_id = 0 };
    defer left.deinit();
    var right: rank.KeyTails = .{ .charged = .{ .child = testing.allocator, .budget = &budget }, .run_id = 1 };
    defer right.deinit();
    var entries: [257]Entry = undefined;
    for (&entries, 0..) |*entry, i| {
        const key = if (i % 3 == 0) "abcdefghijklmnopz" else "abcdefghijklmnopa";
        const pos: rank.RowPos = .{ .file = @intCast(i % 2), .rg = @intCast(i / 256), .ord = @intCast(i) };
        entry.* = .{ .key = if (i % 2 == 0) try left.append(key, pos) else try right.append(key, pos), .index = i };
    }
    const arenas = [_][]const u8{ left.bytes.items, right.bytes.items };
    var expected = entries;
    std.mem.sortUnstable(Entry, &expected, Context{ .arenas = &arenas }, Context.less);
    const Fail = struct {
        fn run(a: std.mem.Allocator, input: [257]Entry, tails: []const []const u8) !void {
            var copy = input;
            sort(a, &copy, tails, 4) catch |err| {
                for (copy, 0..) |e, i| try std.testing.expectEqual(input[i].index, e.index);
                return err;
            };
        }
    };
    try testing.checkAllAllocationFailures(testing.allocator, Fail.run, .{ entries, &arenas });
    try sort(testing.allocator, &entries, &arenas, 4);
    for (expected, entries) |a, b| try testing.expectEqual(a.index, b.index);
    std.mem.reverse(Entry, &entries);
    // A single started task must claim every chunk and range left by workers that did not start.
    try sortWithTasks(testing.allocator, &entries, &arenas, 4, 1);
    for (expected, entries) |a, b| try testing.expectEqual(a.index, b.index);

    hw.test_cpu = .{ .l2 = .{ .bytes = 128, .max_sharing = 1 } };
    defer hw.test_cpu = null;
    try testing.expect(@divCeil(entries.len * @sizeOf(Entry), hw.l2BytesPerWorker()) > 4);
    test_stack_size = spawn.Pool.stack_size * 2;
    defer test_stack_size = null;
    spawn.injectFailureAfter(1);
    defer spawn.resetFailure();
    std.mem.reverse(Entry, &entries);
    try sort(testing.allocator, &entries, &arenas, 4);
    try testing.expect(spawn.failuresInjected() > 0);
    for (expected, entries) |a, b| try testing.expectEqual(a.index, b.index);

    for ([_]usize{ std.math.maxInt(usize), workBytes(entries.len, 2), 64, 0 }) |limit| {
        var budgeted: memory.SharedBudget = .{ .limit = limit };
        var copy = entries;
        std.mem.reverse(Entry, &copy);
        try sortBudgeted(testing.allocator, &budgeted, &copy, &arenas, 4);
        for (expected, copy) |a, b| try testing.expectEqual(a.index, b.index);
        try testing.expectEqual(@as(usize, 0), budgeted.used.load(.monotonic));
    }
}
