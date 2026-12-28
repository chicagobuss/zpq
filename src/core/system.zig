const std = @import("std");
const builtin = @import("builtin");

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

/// Discover available system memory in bytes, returning:
/// - 75% of AWS Lambda memory if running in a Lambda container.
/// - 80% of MemAvailable (from /proc/meminfo) or freeram on Linux, but at least `least_default` there, and no more than
///   75% of a cgroup v2 memory limit.
/// - 50% of total physical memory (via sysctl) on macOS.
/// - 80% of the smaller of available physical memory and available commit limit (`ullAvailPhys` and
///   `ullAvailPageFile` via GlobalMemoryStatusEx) on Windows, but at least `least_default` there.
/// - 512 MB fallback on other platforms or on failure.
pub fn discoverAvailableMemory(env: ?std.process.Environ) usize {
    // 1. AWS Lambda Environment
    if (getLambdaMemory(env)) |mem| {
        return mem;
    }

    // 2. OS-specific discovery
    if (builtin.target.os.tag == .linux) {
        return linuxDiscover();
    } else if (builtin.target.os.tag == .macos) {
        return macosDiscover();
    } else if (builtin.target.os.tag == .windows) {
        return windowsDiscover();
    }

    // Default fallback
    return 512 * 1024 * 1024;
}

/// Lambda meters CPU time at one vCPU per this many MB of memory.
pub const LAMBDA_MB_PER_VCPU: usize = 1769;

/// Effective usable CPU parallelism: the CPUs this process may run on (`getCpuCount` reads the affinity mask), capped
/// by the cgroup CPU quota rounded up.
///
/// Lambda shows neither the quota nor a tight mask: every tier up to 3008 MB has 2 CPUs in its mask (6 at 10240 MB),
/// and `/sys/fs/cgroup` is not mounted, yet CPU time is metered per memory tier. There the tier stands in for the
/// quota, rounded up like it: 3008 MB is ~1.7 vCPU of time, and rounding down left the write path one decode thread.
pub fn discoverAvailableParallelism(env: ?std.process.Environ) usize {
    const visible = std.Thread.getCpuCount() catch 1;
    return resolveParallelism(visible, cgroupCpuQuota(), lambdaMemoryMb(env));
}

/// `visible` CPUs capped by `quota_cpus` when a cgroup quota is set, else on Lambda by the memory tier's vCPUs.
pub fn resolveParallelism(visible: usize, quota_cpus: ?usize, lambda_mem_mb: ?usize) usize {
    const tier_cpus = if (lambda_mem_mb) |mb| std.math.divCeil(usize, mb, LAMBDA_MB_PER_VCPU) catch 1 else visible;
    const limit = quota_cpus orelse tier_cpus;
    return @max(1, @min(visible, limit));
}

fn lambdaMemoryMb(env: ?std.process.Environ) ?usize {
    const e = env orelse return null;
    const val_str = winEnvValue(e, "AWS_LAMBDA_FUNCTION_MEMORY_SIZE") orelse return null;
    return std.fmt.parseInt(usize, val_str, 10) catch null;
}

/// CPUs granted by the tightest cgroup CPU quota over this process, or null when none is set or none is readable.
/// cgroup v2 limits nest, so the process's own cgroup and every ancestor count; for v1 only the `cpu` mount root is
/// read, which inside a container is the container's own group.
fn cgroupCpuQuota() ?usize {
    if (builtin.target.os.tag != .linux) return null;
    var buf: [4096]u8 = undefined;
    const self_cgroup = readSmallFile("/proc/self/cgroup", &buf) orelse return null;
    var lines = std.mem.tokenizeScalar(u8, self_cgroup, '\n');
    const v2_path = while (lines.next()) |line| {
        if (std.mem.startsWith(u8, line, "0::")) break line[3..];
    } else null;

    if (v2_path) |rel| {
        var best: ?usize = null;
        var dir = std.mem.trimEnd(u8, rel, "/");
        while (true) {
            var path_buf: [std.fs.max_path_bytes]u8 = undefined;
            const path = std.fmt.bufPrintSentinel(&path_buf, "/sys/fs/cgroup{s}/cpu.max", .{dir}, 0) catch break;
            var file_buf: [64]u8 = undefined;
            if (readSmallFile(path, &file_buf)) |text| {
                if (parseCpuMax(text)) |n| best = @min(best orelse n, n);
            }
            if (dir.len == 0) break;
            dir = dir[0 .. std.mem.lastIndexOfScalar(u8, dir, '/') orelse 0];
        }
        // A hybrid host lists a v2 group but may keep the cpu controller on v1.
        if (best) |n| return n;
    }

    var quota_buf: [32]u8 = undefined;
    var period_buf: [32]u8 = undefined;
    for ([_][2][:0]const u8{
        .{ "/sys/fs/cgroup/cpu/cpu.cfs_quota_us", "/sys/fs/cgroup/cpu/cpu.cfs_period_us" },
        .{ "/sys/fs/cgroup/cpu,cpuacct/cpu.cfs_quota_us", "/sys/fs/cgroup/cpu,cpuacct/cpu.cfs_period_us" },
    }) |files| {
        const quota = readSmallFile(files[0], &quota_buf) orelse continue;
        const period = readSmallFile(files[1], &period_buf) orelse continue;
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

fn readSmallFile(path: [:0]const u8, buf: []u8) ?[]const u8 {
    const fd = std.posix.openatZ(std.posix.AT.FDCWD, path, .{ .ACCMODE = .RDONLY }, 0) catch return null;
    defer _ = std.c.close(fd);
    const n = std.posix.read(fd, buf) catch return null;
    return buf[0..n];
}

test "Lambda parallelism rounds the memory tier's vCPUs up, capped by the visible CPUs" {
    // The masks Lambda reports: 2 CPUs up to 3008 MB, 6 at 10240 MB.
    try std.testing.expectEqual(@as(usize, 1), resolveParallelism(2, null, 1024));
    try std.testing.expectEqual(@as(usize, 1), resolveParallelism(2, null, 1769));
    try std.testing.expectEqual(@as(usize, 2), resolveParallelism(2, null, 3008));
    try std.testing.expectEqual(@as(usize, 6), resolveParallelism(6, null, 10240));
    // The tier never grants more than the mask shows.
    try std.testing.expectEqual(@as(usize, 2), resolveParallelism(2, null, 10240));
    try std.testing.expectEqual(@as(usize, 1), resolveParallelism(1, null, 0));
}

test "a cgroup quota caps parallelism and takes precedence over the Lambda tier" {
    try std.testing.expectEqual(@as(usize, 2), resolveParallelism(8, 2, null));
    try std.testing.expectEqual(@as(usize, 4), resolveParallelism(4, 16, null));
    try std.testing.expectEqual(@as(usize, 1), resolveParallelism(2, 1, 3008));
    try std.testing.expectEqual(@as(usize, 2), resolveParallelism(2, 2, 1024));
    // No quota and not on Lambda: every visible CPU.
    try std.testing.expectEqual(@as(usize, 8), resolveParallelism(8, null, null));
}

test "discovered parallelism is at least one and never above the visible CPUs" {
    const n = discoverAvailableParallelism(null);
    try std.testing.expect(n >= 1);
    try std.testing.expect(n <= (std.Thread.getCpuCount() catch 1));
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

fn linuxDiscover() usize {
    return defaultLimit(readLinuxMeminfo("MemAvailable:") orelse queryLinuxSysinfo(), cgroupMemoryLimit());
}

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
    if (builtin.target.os.tag != .linux) return null;
    var buf: [4096]u8 = undefined;
    const self_cgroup = readSmallFile("/proc/self/cgroup", &buf) orelse return null;
    var lines = std.mem.tokenizeScalar(u8, self_cgroup, '\n');
    const rel = while (lines.next()) |line| {
        if (std.mem.startsWith(u8, line, "0::")) break line[3..];
    } else return null;
    var best: ?usize = null;
    var dir = std.mem.trimEnd(u8, rel, "/");
    while (true) {
        var path_buf: [std.fs.max_path_bytes]u8 = undefined;
        const path = std.fmt.bufPrintSentinel(&path_buf, "/sys/fs/cgroup{s}/memory.max", .{dir}, 0) catch break;
        var file_buf: [64]u8 = undefined;
        if (readSmallFile(path, &file_buf)) |text| {
            const n = std.fmt.parseInt(usize, std.mem.trim(u8, text, " \n"), 10) catch null;
            if (n) |v| best = @min(best orelse v, v);
        }
        if (dir.len == 0) break;
        dir = dir[0 .. std.mem.lastIndexOfScalar(u8, dir, '/') orelse 0];
    }
    return best;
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

fn macosDiscover() usize {
    const CTL_HW = 6;
    const HW_MEMSIZE = 24;
    var memsize: u64 = 0;
    var len: usize = @sizeOf(u64);
    var mib = [_]c_int{ CTL_HW, HW_MEMSIZE };
    const sysctl = struct {
        extern fn sysctl(name: [*]const c_int, namelen: c_uint, oldp: ?*anyopaque, oldlenp: ?*usize, newp: ?*anyopaque, newlen: usize) callconv(.c) c_int;
    }.sysctl;

    if (sysctl(&mib, 2, &memsize, &len, null, 0) == 0) {
        return @intCast(memsize * 5 / 10); // 50% of total physical memory
    }
    return 512 * 1024 * 1024;
}

fn windowsDiscover() usize {
    return defaultLimit(queryWindowsAvailableMemory(), null);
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
