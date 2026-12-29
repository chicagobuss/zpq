const std = @import("std");
const builtin = @import("builtin");
const hw = @import("hw.zig");

const win_test_env = if (builtin.is_test and builtin.os.tag == .windows) struct {
    var buf: [16 << 10]u8 = undefined;
    var entries: [64][]const u8 = undefined;
    var len: std.atomic.Value(usize) = .init(0);
    var active: std.atomic.Value(bool) = .init(false);

    fn set(slice: [:null]const ?[*:0]const u8) std.process.Environ {
        var used: usize = 0;
        var count: usize = 0;
        for (slice) |entry| {
            const s = std.mem.span(entry.?);
            if (count >= entries.len or used + s.len > buf.len)
                @panic("system.testEnv: Windows test environment buffer full");
            @memcpy(buf[used..][0..s.len], s);
            entries[count] = buf[used..][0..s.len];
            used += s.len;
            count += 1;
        }
        len.store(count, .release);
        active.store(true, .release);
        return if (count == 0) .empty else .{ .block = .global };
    }

    fn get(name: []const u8) ?[]const u8 {
        const n = len.load(.acquire);
        for (entries[0..n]) |entry| {
            const eq = std.mem.indexOfScalar(u8, entry, '=') orelse continue;
            if (std.ascii.eqlIgnoreCase(entry[0..eq], name)) return entry[eq + 1 ..];
        }
        return null;
    }
} else struct {};

/// Synthetic `std.process.Environ` from `KEY=VALUE` lines for unit tests.
/// On POSIX this wraps `slice` directly; on Windows (where `std.process.Environ.Block` only carries
/// `use_global`), test builds snapshot `slice` into `win_test_env` read by `winEnvValue`.
pub fn testEnv(slice: [:null]const ?[*:0]const u8) std.process.Environ {
    if (comptime builtin.os.tag == .windows) {
        comptime if (!builtin.is_test) @compileError("testEnv is test-only");
        return win_test_env.set(slice);
    }
    return .{ .block = .{ .slice = slice } };
}

// Windows exposes a mutable UTF-16 process block. The CLI snapshots it before
// workers start so all callers can borrow UTF-8 values for the query lifetime.
var windows_env: ?std.process.Environ.Map = null;

pub fn initWindowsEnv(env: std.process.Environ, allocator: std.mem.Allocator) !void {
    if (builtin.os.tag == .windows) windows_env = try env.createMap(allocator);
}

pub fn deinitWindowsEnv() void {
    if (builtin.os.tag == .windows) {
        if (windows_env) |*map| map.deinit();
        windows_env = null;
    }
}

pub inline fn winEnvValue(env: std.process.Environ, name: []const u8) ?[]const u8 {
    if (builtin.os.tag == .windows) {
        if (env.block.isEmpty()) return null;
        if (comptime builtin.is_test) {
            if (win_test_env.active.load(.acquire)) return win_test_env.get(name);
        }
        const map = windows_env orelse return null;
        return map.get(name);
    }
    return env.getPosix(name);
}

/// Why the engine chose its worker count or memory budget.
pub const WorkerReason = enum { explicit, per_cpu, per_core, cgroup_quota, lambda_tier };
pub const MemoryReason = enum { explicit, lambda_tier, cgroup_limit, linux_available, macos_half, windows_available, fallback };

/// Machine limits and default choices, shared by `--profile-summary` and `zpq info`.
pub const Machine = struct {
    cpus: usize = 0,
    cores: ?usize = null,
    workers: usize = 0,
    worker_reason: WorkerReason = .per_cpu,
    cpu_quota: ?usize = null,
    memory: usize = 0,
    memory_reason: MemoryReason = .fallback,
    memory_limit: ?usize = null,
    lambda_mb: ?usize = null,

    /// Reads physical core topology unconditionally; hot query paths use `discoverAvailableParallelism`.
    pub fn discover(env: ?std.process.Environ) Machine {
        const cpus = std.Thread.getCpuCount() catch 1;
        const cores = physicalCores();
        const quota = cgroupCpuQuota();
        const lambda_mb = lambdaMemoryMb(env);
        const w = resolveParallelism(cpus, cores, quota, lambda_mb);
        const mem = discoverMemory(env);
        return .{
            .cpus = cpus,
            .cores = cores,
            .workers = w.workers,
            .worker_reason = w.reason,
            .cpu_quota = quota,
            .memory = mem.bytes,
            .memory_reason = mem.reason,
            .memory_limit = mem.limit,
            .lambda_mb = lambda_mb,
        };
    }
};

/// Discover available system memory in bytes, returning:
/// - 75% of AWS Lambda memory if running in a Lambda container.
/// - 80% of MemAvailable (from /proc/meminfo) or freeram on Linux, but at least `least_default` there, and no more than
///   75% of a cgroup v2 memory limit.
/// - 50% of total physical memory (via sysctl) on macOS.
/// - 80% of the smaller of available physical memory and available commit limit (`ullAvailPhys` and
///   `ullAvailPageFile` via GlobalMemoryStatusEx) on Windows, but at least `least_default` there.
/// - 512 MB fallback on other platforms or on failure.
pub fn discoverAvailableMemory(env: ?std.process.Environ) usize {
    return discoverMemory(env).bytes;
}

fn discoverMemory(env: ?std.process.Environ) struct { bytes: usize, reason: MemoryReason, limit: ?usize = null } {
    if (getLambdaMemory(env)) |mem| return .{ .bytes = mem, .reason = .lambda_tier };
    if (builtin.target.os.tag == .linux) {
        const avail = readLinuxMeminfo("MemAvailable:") orelse queryLinuxSysinfo();
        const cgroup = cgroupMemoryLimit();
        const bytes = defaultLimit(avail, cgroup);
        const reason: MemoryReason = if (cgroup != null and bytes == cgroup.? / 4 * 3)
            .cgroup_limit
        else if (avail != null)
            .linux_available
        else
            .fallback;
        return .{ .bytes = bytes, .reason = reason, .limit = cgroup };
    }
    if (builtin.target.os.tag == .macos) {
        var memsize: u64 = 0;
        var len: usize = @sizeOf(u64);
        if (std.c.sysctlbyname("hw.memsize", &memsize, &len, null, 0) == 0)
            return .{ .bytes = @intCast(memsize * 5 / 10), .reason = .macos_half };
    }
    if (builtin.target.os.tag == .windows) {
        const avail = queryWindowsAvailableMemory();
        return .{ .bytes = defaultLimit(avail, null), .reason = if (avail != null) .windows_available else .fallback };
    }
    return .{ .bytes = 512 << 20, .reason = .fallback };
}

/// Lambda meters CPU time at one vCPU per this many MB of memory.
pub const LAMBDA_MB_PER_VCPU: usize = 1769;

/// Up to this many CPUs use one worker per hardware thread; above it, default to physical cores (at least this many).
pub const hyperthread_threshold: usize = 16;

/// Effective usable CPU parallelism: one worker per CPU up to `hyperthread_threshold`, or per physical core (never
/// fewer than `hyperthread_threshold`) above that, capped by the cgroup CPU quota rounded up.
///
/// Lambda shows neither the quota nor a tight mask: every tier up to 3008 MB has 2 CPUs in its mask (6 at 10240 MB),
/// and `/sys/fs/cgroup` is not mounted, yet CPU time is metered per memory tier. There the tier stands in for the
/// quota, rounded up like it: 3008 MB is ~1.7 vCPU of time, and rounding down left the write path one decode thread.
pub fn discoverAvailableParallelism(env: ?std.process.Environ) usize {
    const visible = std.Thread.getCpuCount() catch 1;
    const cores = if (visible > hyperthread_threshold) physicalCores() else null;
    return resolveParallelism(visible, cores, cgroupCpuQuota(), lambdaMemoryMb(env)).workers;
}

/// Resolve the default worker count and reason from visible CPUs, optional physical cores, cgroup quota, and Lambda tier.
pub fn resolveParallelism(visible: usize, cores: ?usize, quota_cpus: ?usize, lambda_mem_mb: ?usize) struct { workers: usize, reason: WorkerReason } {
    const by_core = visible > hyperthread_threshold and (cores orelse 0) > 0;
    const base = if (by_core) @min(visible, @max(cores.?, hyperthread_threshold)) else visible;
    if (quota_cpus) |q| {
        if (q <= base) return .{ .workers = @max(1, q), .reason = .cgroup_quota };
    } else if (lambda_mem_mb) |mb| {
        const tier = std.math.divCeil(usize, mb, LAMBDA_MB_PER_VCPU) catch 1;
        if (tier <= base) return .{ .workers = @max(1, tier), .reason = .lambda_tier };
    }
    return .{ .workers = @max(1, base), .reason = if (by_core) .per_core else .per_cpu };
}

/// Physical cores available to this process, or null when the OS topology cannot be read.
pub fn physicalCores() ?usize {
    if (comptime builtin.target.os.tag == .linux) return countLinuxCores(hw.allowedCpus() orelse return null, readThreadSiblings);
    if (comptime builtin.target.os.tag == .macos) {
        var count: u32 = 0;
        var len: usize = @sizeOf(u32);
        if (std.c.sysctlbyname("hw.physicalcpu", &count, &len, null, 0) != 0) return null;
        return if (len == @sizeOf(u32) and count > 0) count else null;
    }
    if (comptime builtin.target.os.tag == .windows) return windowsPhysicalCores();
    return null;
}

fn readThreadSiblings(cpu: usize, buf: []u8) ?[]const u8 {
    var path_buf: [96]u8 = undefined;
    const path = std.fmt.bufPrintSentinel(&path_buf, "/sys/devices/system/cpu/cpu{d}/topology/thread_siblings_list", .{cpu}, 0) catch return null;
    return hw.readFile(path, buf);
}

fn countLinuxCores(allowed: hw.CpuSet, readSiblings: *const fn (usize, []u8) ?[]const u8) ?usize {
    var left = allowed;
    var cores: usize = 0;
    var buf: [4096]u8 = undefined;
    while (left.findFirstSet()) |cpu| {
        const siblings = hw.parseCpuList(readSiblings(cpu, &buf) orelse return null) orelse return null;
        if (!siblings.isSet(cpu)) return null;
        cores += 1;
        left = left.differenceWith(siblings);
    }
    return if (cores > 0) cores else null;
}

fn windowsPhysicalCores() ?usize {
    const w = std.os.windows;
    const win = struct {
        const Info = extern struct { mask: usize, relationship: i32, reserved: [2]u64 };
        extern "kernel32" fn GetActiveProcessorGroupCount() callconv(.winapi) u16;
        extern "kernel32" fn GetProcessAffinityMask(w.HANDLE, *usize, *usize) callconv(.winapi) w.BOOL;
        extern "kernel32" fn GetLogicalProcessorInformation(?[*]Info, *u32) callconv(.winapi) w.BOOL;
    };
    if (win.GetActiveProcessorGroupCount() != 1) return null;
    var proc_mask: usize = 0;
    var sys_mask: usize = 0;
    if (!win.GetProcessAffinityMask(w.GetCurrentProcess(), &proc_mask, &sys_mask).toBool() or proc_mask == 0) return null;
    var buf: [512]win.Info = undefined;
    var len: u32 = @sizeOf(@TypeOf(buf));
    if (!win.GetLogicalProcessorInformation(&buf, &len).toBool()) return null;
    var cores: usize = 0;
    for (buf[0 .. len / @sizeOf(win.Info)]) |entry| {
        if (entry.relationship == 0 and (entry.mask & proc_mask) != 0) cores += 1;
    }
    return if (cores > 0) cores else null;
}

fn lambdaMemoryMb(env: ?std.process.Environ) ?usize {
    const e = env orelse return null;
    const val_str = winEnvValue(e, "AWS_LAMBDA_FUNCTION_MEMORY_SIZE") orelse return null;
    return std.fmt.parseInt(usize, val_str, 10) catch null;
}

/// Tightest value of cgroup v2 `file` across this process's cgroup and its ancestors, or null if absent.
fn cgroupV2Min(comptime file: []const u8, parse: *const fn ([]const u8) ?usize) ?usize {
    if (builtin.target.os.tag != .linux) return null;
    var buf: [4096]u8 = undefined;
    const self_cgroup = hw.readFile("/proc/self/cgroup", &buf) orelse return null;
    var lines = std.mem.tokenizeScalar(u8, self_cgroup, '\n');
    const rel = while (lines.next()) |line| {
        if (std.mem.startsWith(u8, line, "0::")) break line[3..];
    } else return null;
    var best: ?usize = null;
    var dir = std.mem.trimEnd(u8, rel, "/");
    while (true) {
        var path_buf: [std.fs.max_path_bytes]u8 = undefined;
        const path = std.fmt.bufPrintSentinel(&path_buf, "/sys/fs/cgroup{s}/" ++ file, .{dir}, 0) catch break;
        var file_buf: [64]u8 = undefined;
        if (hw.readFile(path, &file_buf)) |text| {
            if (parse(text)) |n| best = @min(best orelse n, n);
        }
        if (dir.len == 0) break;
        dir = dir[0 .. std.mem.lastIndexOfScalar(u8, dir, '/') orelse 0];
    }
    return best;
}

fn parseUsize(text: []const u8) ?usize {
    return std.fmt.parseInt(usize, std.mem.trim(u8, text, " \n"), 10) catch null;
}

/// CPUs granted by the tightest cgroup CPU quota over this process, or null when none is set or none is readable.
/// cgroup v2 limits nest, so the process's own cgroup and every ancestor count; for v1 only the `cpu` mount root is
/// read, which inside a container is the container's own group.
fn cgroupCpuQuota() ?usize {
    if (builtin.target.os.tag != .linux) return null;
    // A hybrid host lists a v2 group but may keep the cpu controller on v1.
    if (cgroupV2Min("cpu.max", parseCpuMax)) |n| return n;

    var quota_buf: [32]u8 = undefined;
    var period_buf: [32]u8 = undefined;
    for ([_][2][:0]const u8{
        .{ "/sys/fs/cgroup/cpu/cpu.cfs_quota_us", "/sys/fs/cgroup/cpu/cpu.cfs_period_us" },
        .{ "/sys/fs/cgroup/cpu,cpuacct/cpu.cfs_quota_us", "/sys/fs/cgroup/cpu,cpuacct/cpu.cfs_period_us" },
    }) |files| {
        const quota = hw.readFile(files[0], &quota_buf) orelse continue;
        const period = hw.readFile(files[1], &period_buf) orelse continue;
        return parseCfsQuota(quota, period);
    }
    return null;
}

/// cgroup v2 `cpu.max` ("$QUOTA $PERIOD", quota `max` when unlimited) as whole CPUs, rounded up.
fn parseCpuMax(text: []const u8) ?usize {
    var it = std.mem.tokenizeAny(u8, text, " \n");
    const quota = it.next() orelse return null;
    if (std.mem.eql(u8, quota, "max")) return null;
    return parseCfsQuota(quota, it.next() orelse "100000");
}

/// cgroup v1 `cpu.cfs_quota_us` over `cpu.cfs_period_us` as whole CPUs, rounded up; a quota of -1 is unlimited.
fn parseCfsQuota(quota_text: []const u8, period_text: []const u8) ?usize {
    const quota = std.fmt.parseInt(i64, std.mem.trim(u8, quota_text, " \n"), 10) catch return null;
    const period = std.fmt.parseInt(i64, std.mem.trim(u8, period_text, " \n"), 10) catch return null;
    if (quota <= 0 or period <= 0) return null;
    return @max(1, @as(usize, @intCast(@divFloor(quota + period - 1, period))));
}

test "default parallelism rule covers small hosts, SMT, mixed cores, quotas, Lambda and unreadable topology" {
    const cases = [_]struct {
        visible: usize,
        cores: ?usize,
        quota: ?usize,
        lambda_mb: ?usize,
        workers: usize,
        reason: WorkerReason,
    }{
        .{ .visible = 1, .cores = 1, .quota = null, .lambda_mb = null, .workers = 1, .reason = .per_cpu },
        .{ .visible = 4, .cores = 2, .quota = null, .lambda_mb = null, .workers = 4, .reason = .per_cpu },
        .{ .visible = 8, .cores = 4, .quota = null, .lambda_mb = null, .workers = 8, .reason = .per_cpu },
        .{ .visible = 16, .cores = 8, .quota = null, .lambda_mb = null, .workers = 16, .reason = .per_cpu },
        .{ .visible = 16, .cores = null, .quota = null, .lambda_mb = null, .workers = 16, .reason = .per_cpu },
        .{ .visible = 20, .cores = 14, .quota = null, .lambda_mb = null, .workers = 16, .reason = .per_core },
        .{ .visible = 24, .cores = 12, .quota = null, .lambda_mb = null, .workers = 16, .reason = .per_core },
        .{ .visible = 24, .cores = 16, .quota = null, .lambda_mb = null, .workers = 16, .reason = .per_core },
        .{ .visible = 24, .cores = 18, .quota = null, .lambda_mb = null, .workers = 18, .reason = .per_core },
        .{ .visible = 32, .cores = 16, .quota = null, .lambda_mb = null, .workers = 16, .reason = .per_core },
        .{ .visible = 32, .cores = 24, .quota = null, .lambda_mb = null, .workers = 24, .reason = .per_core },
        .{ .visible = 72, .cores = 36, .quota = null, .lambda_mb = null, .workers = 36, .reason = .per_core },
        .{ .visible = 8, .cores = null, .quota = 2, .lambda_mb = null, .workers = 2, .reason = .cgroup_quota },
        .{ .visible = 4, .cores = null, .quota = 16, .lambda_mb = null, .workers = 4, .reason = .per_cpu },
        .{ .visible = 32, .cores = 16, .quota = 4, .lambda_mb = null, .workers = 4, .reason = .cgroup_quota },
        .{ .visible = 32, .cores = 16, .quota = 24, .lambda_mb = null, .workers = 16, .reason = .per_core },
        .{ .visible = 2, .cores = null, .quota = 1, .lambda_mb = 3008, .workers = 1, .reason = .cgroup_quota },
        .{ .visible = 2, .cores = null, .quota = 2, .lambda_mb = 1024, .workers = 2, .reason = .cgroup_quota },
        .{ .visible = 2, .cores = null, .quota = null, .lambda_mb = 1024, .workers = 1, .reason = .lambda_tier },
        .{ .visible = 2, .cores = null, .quota = null, .lambda_mb = 1769, .workers = 1, .reason = .lambda_tier },
        .{ .visible = 2, .cores = null, .quota = null, .lambda_mb = 3008, .workers = 2, .reason = .lambda_tier },
        .{ .visible = 6, .cores = null, .quota = null, .lambda_mb = 10240, .workers = 6, .reason = .lambda_tier },
        .{ .visible = 2, .cores = null, .quota = null, .lambda_mb = 10240, .workers = 2, .reason = .per_cpu },
        .{ .visible = 1, .cores = null, .quota = null, .lambda_mb = 0, .workers = 1, .reason = .lambda_tier },
        .{ .visible = 32, .cores = null, .quota = null, .lambda_mb = null, .workers = 32, .reason = .per_cpu },
        .{ .visible = 32, .cores = 0, .quota = null, .lambda_mb = null, .workers = 32, .reason = .per_cpu },
    };
    for (cases) |c| {
        const got = resolveParallelism(c.visible, c.cores, c.quota, c.lambda_mb);
        try std.testing.expectEqual(c.workers, got.workers);
        try std.testing.expectEqual(c.reason, got.reason);
    }
}

test "Linux core counting respects affinity masks, mixed cores, and unreadable sysfs" {
    const Fake = struct {
        fn smt(cpu: usize, buf: []u8) ?[]const u8 {
            const base = cpu % 16;
            return std.fmt.bufPrint(buf, "{d},{d}\n", .{ base, base + 16 }) catch null;
        }
        fn mixed(cpu: usize, buf: []u8) ?[]const u8 {
            if (cpu < 16) return std.fmt.bufPrint(buf, "{d}-{d}\n", .{ cpu & ~@as(usize, 1), (cpu & ~@as(usize, 1)) + 1 }) catch null;
            return std.fmt.bufPrint(buf, "{d}\n", .{cpu}) catch null;
        }
        fn missing(_: usize, _: []u8) ?[]const u8 {
            return null;
        }
        fn corrupt(_: usize, _: []u8) ?[]const u8 {
            return "not-a-cpu-list\n";
        }
    };
    var mask24: hw.CpuSet = .empty;
    mask24.setRangeValue(.{ .start = 0, .end = 24 }, true);
    var mask32: hw.CpuSet = .empty;
    mask32.setRangeValue(.{ .start = 0, .end = 32 }, true);
    try std.testing.expectEqual(@as(?usize, 16), countLinuxCores(mask24, Fake.smt));
    try std.testing.expectEqual(@as(?usize, 16), countLinuxCores(mask24, Fake.mixed));
    try std.testing.expectEqual(@as(?usize, 24), countLinuxCores(mask32, Fake.mixed));
    try std.testing.expectEqual(@as(?usize, null), countLinuxCores(mask24, Fake.missing));
    try std.testing.expectEqual(@as(?usize, null), countLinuxCores(mask24, Fake.corrupt));
    try std.testing.expectEqual(@as(?hw.CpuSet, null), hw.parseCpuList(""));
    try std.testing.expectEqual(@as(?hw.CpuSet, null), hw.parseCpuList("5-3"));
}

test "discovered parallelism is at least one and never above the visible CPUs" {
    const n = discoverAvailableParallelism(null);
    try std.testing.expect(n >= 1);
    try std.testing.expect(n <= (std.Thread.getCpuCount() catch 1));
    if (builtin.target.os.tag == .linux) {
        const cores = physicalCores() orelse return error.TestUnexpectedResult;
        try std.testing.expect(cores >= 1);
        try std.testing.expect(cores <= (std.Thread.getCpuCount() catch 1));
    }
}

test "cgroup quota files parse to whole CPUs, rounded up" {
    try std.testing.expectEqual(@as(?usize, 2), parseCpuMax("150000 100000\n"));
    try std.testing.expectEqual(@as(?usize, 1), parseCpuMax("50000 100000\n"));
    try std.testing.expectEqual(@as(?usize, 4), parseCpuMax("400000 100000"));
    try std.testing.expectEqual(@as(?usize, null), parseCpuMax("max 100000\n"));
    try std.testing.expectEqual(@as(?usize, null), parseCpuMax(""));
    try std.testing.expectEqual(@as(?usize, 3), parseCfsQuota("250000\n", "100000\n"));
    try std.testing.expectEqual(@as(?usize, null), parseCfsQuota("-1\n", "100000\n"));
    try std.testing.expectEqual(@as(?usize, null), parseCfsQuota("garbage", "100000"));
}

/// True when running inside an AWS Lambda container (memory tier is known and
/// the whole container is ours). Callers use this to size in-flight memory
/// generously from the owned tier, vs. staying polite on a shared machine.
pub fn onLambda(env: ?std.process.Environ) bool {
    const e = env orelse return false;
    return winEnvValue(e, "AWS_LAMBDA_FUNCTION_MEMORY_SIZE") != null;
}

pub fn getLambdaMemory(env: ?std.process.Environ) ?usize {
    const e = env orelse return null;
    if (winEnvValue(e, "AWS_LAMBDA_FUNCTION_MEMORY_SIZE")) |val_str| {
        if (std.fmt.parseInt(usize, val_str, 10) catch null) |val| {
            // 75% of the memory tier. A size no machine has is ignored, like one that does not parse.
            const bytes = std.math.mul(usize, val, 1024 * 1024) catch return null;
            return bytes / 4 * 3;
        }
    }
    return null;
}

test "a size of 2^64 bytes or more is invalid, not a conversion overflow" {
    try std.testing.expectError(error.InvalidSize, parseSizeString("16777216TB"));
    try std.testing.expectError(error.InvalidSize, parseSizeString("18446744073709551616"));
    try std.testing.expectError(error.InvalidSize, parseSizeString("99999999999999999999999TB"));
    try std.testing.expectEqual(@as(usize, 16777215) << 40, try parseSizeString("16777215TB"));
    try std.testing.expectEqual(@as(usize, 3) << 29, try parseSizeString("1.5GB"));
}

test "a Lambda memory size no machine has is ignored, not an overflow" {
    var big_env = [_:null]?[*:0]const u8{"AWS_LAMBDA_FUNCTION_MEMORY_SIZE=17592186044416"};
    try std.testing.expectEqual(@as(?usize, null), getLambdaMemory(testEnv(&big_env)));
    var ok_env = [_:null]?[*:0]const u8{"AWS_LAMBDA_FUNCTION_MEMORY_SIZE=1024"};
    try std.testing.expectEqual(@as(?usize, 768 << 20), getLambdaMemory(testEnv(&ok_env)));
}

/// The smallest limit with which every query is meant to run. A host that is short of memory for a moment has next to
/// none available, and a small query needn't fail for that: the kernel makes room for this much, or swaps.
const least_default: usize = 40 << 20;

fn defaultLimit(available: ?usize, cgroup_limit: ?usize) usize {
    const host: usize = if (available) |bytes| @max(bytes / 10 * 8, least_default) else 512 << 20;
    // A container or `systemd-run -p MemoryMax=` caps the process below what the host has free: budget for the cap,
    // with the same headroom a Lambda tier gets.
    return @min(host, (cgroup_limit orelse return host) / 4 * 3);
}

test "the default limit has a lower bound where the host has nothing free, and none where a container is small" {
    const mb = 1 << 20;
    try std.testing.expectEqual(@as(usize, 800 * mb), defaultLimit(1000 * mb, null));
    try std.testing.expectEqual(@as(usize, 40 * mb), defaultLimit(0, null));
    try std.testing.expectEqual(@as(usize, 40 * mb), defaultLimit(3 * mb, 1024 * mb));
    try std.testing.expectEqual(@as(usize, 24 * mb), defaultLimit(0, 32 * mb));
    try std.testing.expectEqual(@as(usize, 96 * mb), defaultLimit(8000 * mb, 128 * mb));
    try std.testing.expectEqual(@as(usize, 512 * mb), defaultLimit(null, null));
}

/// The tightest cgroup v2 `memory.max` over this process's cgroup and its ancestors, or null when none is set.
fn cgroupMemoryLimit() ?usize {
    return cgroupV2Min("memory.max", parseUsize);
}

/// How much all TCP connections of the machine can hold together before Linux begins to regulate them: 3/4 of 1/16 of
/// the memory. It works that out at start and states it in `tcp_mem`, but a Lambda function or a container can't read
/// that. On a Lambda of 1769 MiB, whose machine has 2231, this gives 105 MiB, and packets were dropped from 130 on.
pub fn tcpMemory() ?usize {
    if (builtin.target.os.tag != .linux) return null;
    return (readLinuxMeminfo("MemTotal:") orelse return null) / 64 * 3;
}

test "Linux has room for TCP connections" {
    if (builtin.target.os.tag != .linux) return;
    try std.testing.expect(tcpMemory().? > 1 << 20);
}

fn readLinuxMeminfo(comptime name: []const u8) ?usize {
    const fd = std.posix.openatZ(std.posix.AT.FDCWD, "/proc/meminfo", .{ .ACCMODE = .RDONLY }, 0) catch return null;
    defer _ = std.c.close(fd);
    var buf: [2048]u8 = undefined;
    const bytes = std.posix.read(fd, &buf) catch return null;
    var it = std.mem.tokenizeAny(u8, buf[0..bytes], "\n");
    while (it.next()) |line| {
        if (std.mem.startsWith(u8, line, name)) {
            var parts = std.mem.tokenizeAny(u8, line[name.len..], " \t");
            const num_str = parts.next() orelse continue;
            const val = std.fmt.parseInt(usize, num_str, 10) catch continue;
            return val * 1024; // Convert kB to bytes
        }
    }
    return null;
}

fn queryLinuxSysinfo() ?usize {
    const linux = struct {
        const sysinfo_t = extern struct {
            uptime: c_long,
            loads: [3]c_ulong,
            totalram: c_ulong,
            freeram: c_ulong,
            sharedram: c_ulong,
            bufferram: c_ulong,
            totalswap: c_ulong,
            freeswap: c_ulong,
            procs: u16,
            pad: u16,
            totalhigh: c_ulong,
            freehigh: c_ulong,
            mem_unit: u32,
            _f: [20 - 2 * @sizeOf(c_ulong) - @sizeOf(u32)]u8,
        };
        extern fn sysinfo(info: *sysinfo_t) callconv(.c) c_int;
    };

    var info: linux.sysinfo_t = undefined;
    if (linux.sysinfo(&info) == 0) {
        return @as(usize, @intCast(info.freeram)) * @as(usize, @intCast(info.mem_unit));
    }
    return null;
}

fn queryWindowsAvailableMemory() ?usize {
    const win = struct {
        const MemoryStatusEx = extern struct {
            dwLength: u32 = @sizeOf(@This()),
            dwMemoryLoad: u32 = 0,
            ullTotalPhys: u64 = 0,
            ullAvailPhys: u64 = 0,
            ullTotalPageFile: u64 = 0,
            ullAvailPageFile: u64 = 0,
            ullTotalVirtual: u64 = 0,
            ullAvailVirtual: u64 = 0,
            ullAvailExtendedVirtual: u64 = 0,
        };
        extern "kernel32" fn GlobalMemoryStatusEx(*MemoryStatusEx) callconv(.winapi) std.os.windows.BOOL;
    };
    var st: win.MemoryStatusEx = .{};
    if (!win.GlobalMemoryStatusEx(&st).toBool()) return null;
    // Cap by available commit charge (ullAvailPageFile) as well as free physical RAM:
    // with a small/disabled page file or a job limit, commit can be tighter than ullAvailPhys.
    return std.math.cast(usize, @min(st.ullAvailPhys, st.ullAvailPageFile)) orelse std.math.maxInt(usize);
}

test "Windows memory discovery uses GlobalMemoryStatusEx with the default 80% rule" {
    if (comptime builtin.target.os.tag != .windows) return;
    const avail = queryWindowsAvailableMemory() orelse return error.TestUnexpectedResult;
    try std.testing.expect(avail > 0);
    const limit = discoverAvailableMemory(null);
    try std.testing.expect(limit >= least_default);
    try std.testing.expect(limit <= avail);
}

pub fn parseSizeString(s: []const u8) !usize {
    if (s.len == 0) return error.InvalidSize;

    var end_num: usize = 0;
    while (end_num < s.len) : (end_num += 1) {
        const c = s[end_num];
        if ((c >= '0' and c <= '9') or c == '.') {
            continue;
        }
        break;
    }

    if (end_num == 0) return error.InvalidSize;

    const num_str = s[0..end_num];
    const suffix = s[end_num..];

    const val_float = std.fmt.parseFloat(f64, num_str) catch return error.InvalidSize;

    var multiplier: f64 = 1.0;
    if (suffix.len > 0) {
        if (std.ascii.eqlIgnoreCase(suffix, "b")) {
            multiplier = 1.0;
        } else if (std.ascii.eqlIgnoreCase(suffix, "kb") or std.ascii.eqlIgnoreCase(suffix, "k")) {
            multiplier = 1024.0;
        } else if (std.ascii.eqlIgnoreCase(suffix, "mb") or std.ascii.eqlIgnoreCase(suffix, "m")) {
            multiplier = 1024.0 * 1024.0;
        } else if (std.ascii.eqlIgnoreCase(suffix, "gb") or std.ascii.eqlIgnoreCase(suffix, "g")) {
            multiplier = 1024.0 * 1024.0 * 1024.0;
        } else if (std.ascii.eqlIgnoreCase(suffix, "tb") or std.ascii.eqlIgnoreCase(suffix, "t")) {
            multiplier = 1024.0 * 1024.0 * 1024.0 * 1024.0;
        } else {
            return error.InvalidSize;
        }
    }

    const result = val_float * multiplier;
    // maxInt(usize) rounds up to 2^bits as an f64, so the bound is exclusive at 2^bits: "16777216TB" (2^64) is past
    // it, not equal to a representable maximum.
    const limit = std.math.ldexp(@as(f64, 1), @bitSizeOf(usize));
    if (!(result >= 0 and result < limit)) return error.InvalidSize;
    return @intFromFloat(result);
}
