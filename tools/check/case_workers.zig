//! Run whole case files in worker processes while the coordinator holds the fixture-directory lock.
const std = @import("std");
const builtin = @import("builtin");
const parity = @import("parity.zig");

pub const supported = builtin.os.tag == .linux or builtin.os.tag == .macos;
const Allocator = std.mem.Allocator;
const Dir = std.Io.Dir;
const File = std.Io.File;

pub const Counts = struct {
    total: usize = 0,
    matched: usize = 0,
    failed: usize = 0,
    expected: usize = 0,
    refusals: usize = 0,
    declared_refusals: usize = 0,
    known_red: usize = 0,
    contract_asserted: usize = 0,
    /// CLI processes started to run case points. Each owes an account in the parity log.
    spawned: u64 = 0,
    hits: usize = 0,
    misses: usize = 0,

    fn add(to: *Counts, from: Counts) void {
        inline for (@typeInfo(Counts).@"struct".field_names) |name| {
            @field(to, name) += @field(from, name);
        }
    }

    pub fn print(c: Counts, cached: bool) void {
        std.debug.print("check: {d}/{d} checks match\n", .{ c.matched, c.total });
        std.debug.print("check: expected {d}\n", .{c.expected});
        std.debug.print("check: refusals {d}\n", .{c.refusals});
        std.debug.print("check: refusal declarations {d}\n", .{c.declared_refusals});
        if (c.contract_asserted != 0) std.debug.print("check: contract verdicts asserted {d}\n", .{c.contract_asserted});
        if (c.known_red != 0) std.debug.print("check: known red {d}\n", .{c.known_red});
        std.debug.print("check: oracle cache {d} hits, {d} misses{s}\n", .{
            c.hits, c.misses, if (cached) "" else " (uncached)",
        });
    }
};

pub const Section = struct { index: usize, start: usize, end: usize };
pub const Result = struct { counts: Counts, sections: []const Section };

pub fn logOffset() !usize {
    const offset = std.c.lseek(File.stderr().handle, 0, std.c.SEEK.CUR);
    return if (offset < 0) error.WorkerLogRequired else @intCast(offset);
}

/// An inherited descriptor uses the coordinator's open-file description. A second open of a busy
/// lock can't pass the nonblocking lock check. Keep this descriptor open across the worker's children.
pub fn checkLock(arena: Allocator, io: std.Io, work: []const u8, fd: File.Handle) !void {
    const path = try std.fs.path.join(arena, &.{ work, ".lock" });
    const lock = File{ .handle = fd, .flags = .{ .nonblocking = false } };
    const actual = try lock.stat(io);
    const expected = try Dir.cwd().statFile(io, path, .{});
    if (actual.kind != .file or actual.inode != expected.inode or !try lock.tryLock(io, .exclusive))
        return error.WorkerLockRequired;
}

const Weighted = struct {
    index: usize,
    ms: u64,

    fn heavier(_: void, a: Weighted, b: Weighted) bool {
        return a.ms > b.ms or (a.ms == b.ms and a.index < b.index);
    }
};

/// Longest files first. Break ties in input order so a slow file's neighbors don't depend on a previous run.
fn assign(arena: Allocator, files: []const []const u8, jobs: usize) ![]usize {
    const weights = try arena.alloc(Weighted, files.len);
    const totals = try arena.alloc(u64, jobs);
    @memset(totals, 0);
    const assignment = try arena.alloc(usize, files.len);
    var known: std.StringHashMapUnmanaged(u64) = .empty;
    var heaviest_ms: u64 = 1;
    var rows = std.mem.tokenizeScalar(u8, @embedFile("case-times.tsv"), '\n');
    while (rows.next()) |row| {
        const tab = std.mem.indexOfScalar(u8, row, '\t') orelse return error.BadCaseWeight;
        const ms = @max(try std.fmt.parseInt(u64, row[tab + 1 ..], 10), 1);
        try known.put(arena, row[0..tab], ms);
        heaviest_ms = @max(heaviest_ms, ms);
    }
    for (files, 0..) |path, index| {
        // An unmeasured file could be as slow as the heaviest one, as in the full tier's caseParts.
        weights[index] = .{ .index = index, .ms = known.get(std.fs.path.stem(path)) orelse heaviest_ms };
    }
    std.mem.sortUnstable(Weighted, weights, {}, Weighted.heavier);
    for (weights) |weighted| {
        var lightest: usize = 0;
        for (totals, 0..) |load, index| {
            if (load < totals[lightest]) lightest = index;
        }
        totals[lightest] += weighted.ms;
        assignment[weighted.index] = lightest;
    }
    return assignment;
}

const Worker = struct {
    child: std.process.Child,
    log: []const u8,
    parity_log: []const u8,
    result: []const u8,
};

pub fn run(
    arena: Allocator,
    io: std.Io,
    env: *std.process.Environ.Map,
    common: []const []const u8,
    work: []const u8,
    files: []const []const u8,
    jobs: usize,
    parity_log: ?[]const u8,
) !struct { counts: Counts, parity_ok: bool } {
    const cwd = Dir.cwd();
    var nonce: [8]u8 = undefined;
    io.random(&nonce);
    const scratch = try std.fmt.allocPrint(arena, "{s}/.workers-{s}", .{ work, &std.fmt.bytesToHex(nonce, .lower) });
    try cwd.createDir(io, scratch, .default_dir);
    defer cwd.deleteTree(io, scratch) catch {};
    const assignment = try assign(arena, files, jobs);
    const workers = try arena.alloc(Worker, jobs);
    var started: usize = 0;
    // The stage owns the process group. On setup errors wait for started workers before releasing the lock.
    defer for (workers[0..started]) |*worker| {
        if (worker.child.id != null) _ = worker.child.wait(io) catch {};
    };

    for (workers, 0..) |*worker, group| {
        const log_path = try std.fmt.allocPrint(arena, "{s}/{d}.stderr", .{ scratch, group });
        const parity_path = try std.fmt.allocPrint(arena, "{s}/{d}.parity", .{ scratch, group });
        const result_path = try std.fmt.allocPrint(arena, "{s}/{d}.json", .{ scratch, group });
        const log = try cwd.createFile(io, log_path, .{ .exclusive = true });
        defer log.close(io);

        var args: std.ArrayList([]const u8) = .empty;
        try args.appendSlice(arena, common);
        try args.appendSlice(arena, &.{ "--case-worker", result_path });
        for (assignment, 0..) |owner, index| {
            if (owner != group) continue;
            try args.appendSlice(arena, &.{ "--case-index", try std.fmt.allocPrint(arena, "{d}", .{index}) });
        }
        if (parity_log != null) try env.put("ZPQ_EXPR_PARITY_LOG", parity_path);

        worker.* = .{
            .child = try std.process.spawn(io, .{
                .argv = args.items,
                .stdin = .ignore,
                .stdout = .inherit,
                .stderr = .{ .file = log },
                .environ_map = env,
            }),
            .log = log_path,
            .parity_log = parity_path,
            .result = result_path,
        };
        started += 1;
    }

    const logs = try arena.alloc(?[]const u8, files.len);
    @memset(logs, null);
    var counts: Counts = .{};
    var merged_parity: std.ArrayList(u8) = .empty;
    var parity_ok = true;
    var failed_worker = false;
    for (workers, 0..) |*worker, group| {
        const term = try worker.child.wait(io);
        const log = try cwd.readFileAlloc(io, worker.log, arena, .limited(256 << 20));
        if (!term.success()) {
            std.debug.print("check: case worker {d} {f}\n", .{ group, term });
            try File.stderr().writeStreamingAll(io, log);
            failed_worker = true;
            continue;
        }
        const raw = try cwd.readFileAlloc(io, worker.result, arena, .limited(1 << 20));
        const result = try std.json.parseFromSliceLeaky(Result, arena, raw, .{});
        var prev: usize = 0;
        for (result.sections) |section| {
            if (section.index >= files.len or assignment[section.index] != group or logs[section.index] != null or
                section.start != prev or section.end < section.start or section.end > log.len)
                return error.BadWorkerLog;
            logs[section.index] = log[section.start..section.end];
            prev = section.end;
        }
        if (prev != log.len) return error.BadWorkerLog;
        counts.add(result.counts);
        if (parity_log != null) {
            const trace = try cwd.readFileAlloc(io, worker.parity_log, arena, .limited(512 << 20));
            if (parity.read(trace, result.counts.spawned).failure()) |why| {
                std.debug.print("check: expr program parity FAILED: {s}\n", .{why});
                parity_ok = false;
            }
            try merged_parity.appendSlice(arena, trace);
        }
    }

    // Replay case diagnostics (including PINNED) in the serial file order.
    for (logs) |maybe_log| {
        if (maybe_log) |log| {
            try File.stderr().writeStreamingAll(io, log);
        } else if (!failed_worker) return error.MissingWorkerLog;
    }
    if (failed_worker) return error.CaseWorkerFailed;
    if (parity_log) |path| try cwd.writeFile(io, .{ .sub_path = path, .data = merged_parity.items });
    return .{ .counts = counts, .parity_ok = parity_ok };
}
