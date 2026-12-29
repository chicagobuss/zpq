//! How much L2 cache a worker has, found once per process. Linux says in sysfs which CPUs share one, and CPUID gives
//! its size without a file; macOS describes its caches through sysctl. Execution policy and headroom belong to
//! callers. See docs/hardware-execution.md for the environment variable that replaces the size.
//! Hardware may change performance only: never row-group boundaries, page sizes, float summation blocks, merge
//! order or anything else that reaches output bytes or float bits.

const std = @import("std");
const builtin = @import("builtin");
const blocking = @import("blocking.zig");

/// Linux's fixed affinity mask capacity. An unrepresentable CPU is reported as unknown, never aliased to CPU 0.
const cpu_capacity = std.os.linux.CPU_SETSIZE * 8;
pub const CpuSet = std.StaticBitSet(cpu_capacity);

/// One L2 cache. Without a size it is unknown.
const L2 = struct {
    bytes: usize = 0,
    /// Logical CPUs that can share this cache, including SMT siblings. Empty when the OS provides no mapping.
    cpus: CpuSet = .empty,
    /// The maximum sharing count when a concrete sharing set is unavailable.
    max_sharing: usize = 0,

    fn bytesPerWorker(self: L2) usize {
        return self.bytes / @max(1, if (self.cpus.count() != 0) self.cpus.count() else self.max_sharing);
    }
};

/// What a worker has on the calling thread's machine, for a test; zero is unknown. Never changes what was found.
pub threadlocal var test_l2: ?usize = null;
var state: std.atomic.Value(u32) = .init(0);
var process_l2: usize = 0;

/// Per-worker L2 share assumed only when discovery found none (1 MiB on x86_64 and aarch64 servers, e.g.
/// Neoverse-N1/N2 1 MiB per core or 2 MiB SMT-2 x86_64; 256 KiB elsewhere). Performance assumption only; never
/// changes output bytes, float bits, or DOUBLE canonical routes.
const default_l2_bytes_per_worker: usize = switch (builtin.target.cpu.arch) {
    .x86, .x86_64 => 1 << 20,
    .aarch64, .aarch64_be => 1 << 20,
    else => 256 << 10,
};

/// What the L2 cache holds for each worker, or `default_l2_bytes_per_worker` where that is unknown.
pub fn l2BytesPerWorkerOrDefault() usize {
    const bytes = l2BytesPerWorker();
    return if (bytes == 0) default_l2_bytes_per_worker else bytes;
}

/// The least any CPU has that the process may run on, found once. On Linux and macOS that is the same on every core of
/// a hybrid CPU, and idle SMT siblings count; on Windows it is whichever core runs discovery first (via CPUID), which
/// affects performance sizing only and never changes answers. Zero when unknown, also of one allowed CPU only.
fn l2BytesPerWorker() usize {
    if (builtin.is_test) if (test_l2) |bytes| return bytes;
    while (true) switch (state.load(.acquire)) {
        2 => return process_l2,
        // Waiters sleep: a spinning worker holds a CPU the discovering thread may need.
        1 => blocking.io.futexWaitUncancelable(u32, &state.raw, 1),
        else => if (state.cmpxchgStrong(0, 1, .acq_rel, .acquire) == null) {
            process_l2 = discover();
            state.store(2, .release);
            blocking.io.futexWake(u32, &state.raw, std.math.maxInt(u32));
        },
    };
}

fn discover() usize {
    // The size is independent of the host, so tests can run a different cache budget on the same machine. Sharing
    // remains the actual topology.
    const forced = if (std.c.getenv("ZPQ_HW_L2_BYTES")) |raw| parseSize(std.mem.span(raw)) else null;
    if (comptime builtin.target.os.tag.isDarwin()) {
        var l2 = fromSysctl(Sysctl{}, if (fromCpuid()) |found| found.l2 else .{});
        l2.bytes = forced orelse l2.bytes;
        return l2.bytesPerWorker();
    }
    if (comptime builtin.target.os.tag == .windows) {
        var l2: L2 = if (fromCpuid()) |found| found.l2 else .{};
        l2.bytes = forced orelse l2.bytes;
        return l2.bytesPerWorker();
    }
    if (comptime builtin.target.os.tag != .linux) return 0;
    return leastShare(allowedCpus() orelse return 0, Linux.init(), forced);
}

/// CPUs this process may run on (Linux affinity mask), or null when unavailable.
pub fn allowedCpus() ?CpuSet {
    if (comptime builtin.target.os.tag != .linux) return null;
    var mask: std.os.linux.cpu_set_t = undefined;
    // Query the main thread's mask, not an initializing worker's possibly narrower mask.
    if (std.os.linux.sched_getaffinity(std.os.linux.getpid(), @sizeOf(@TypeOf(mask)), &mask) != 0) return null;
    return .{ .masks = mask };
}

/// The smallest share of a worker among the CPUs in `allowed`, by what `machine` says of each cache's first one; zero
/// when one of them is unknown. With `forced`, every cache is that large.
fn leastShare(allowed: CpuSet, machine: anytype, forced: ?usize) usize {
    var least: usize = std.math.maxInt(usize);
    var left = allowed;
    while (left.findFirstSet()) |cpu| {
        var l2: L2 = machine.l2(cpu);
        l2.bytes = forced orelse l2.bytes;
        least = @min(least, l2.bytesPerWorker());
        left.unset(cpu);
        left = left.differenceWith(l2.cpus);
    }
    return if (least == std.math.maxInt(usize)) 0 else least;
}

/// macOS cache sizes by sysctl name. Integer values are 4 or 8 bytes depending on the name.
const Sysctl = struct {
    fn int(_: Sysctl, name: [:0]const u8) ?usize {
        var value: [8]u8 align(8) = @splat(0);
        var len: usize = value.len;
        if (std.c.sysctlbyname(name, &value, &len, null, 0) != 0) return null;
        return switch (len) {
            4 => std.mem.readInt(u32, value[0..4], builtin.target.cpu.arch.endian()),
            8 => std.math.cast(usize, std.mem.readInt(u64, &value, builtin.target.cpu.arch.endian())),
            else => null,
        };
    }

    /// `hw.cacheconfig`: how many logical CPUs share memory, then each cache level from L1 on.
    fn sharing(_: Sysctl, level: usize) ?usize {
        var config: [16]u64 = @splat(0);
        var len: usize = @sizeOf(@TypeOf(config));
        if (std.c.sysctlbyname("hw.cacheconfig", &config, &len, null, 0) != 0) return null;
        return if (level < len / @sizeOf(u64) and config[level] != 0) std.math.cast(usize, config[level]) else null;
    }
};

/// The L2 cache macOS describes, else `seed`, what CPUID found. A hybrid Apple chip reports each performance level,
/// whose L2 is shared by `cpusperl2` of its cores. Darwin maps no CPU to a level and has no affinity, so any worker may
/// run on any level: it is the one with the smallest share. Otherwise, and on Intel Macs, `hw.cacheconfig` gives the
/// sharing.
fn fromSysctl(sysctl: anytype, seed: L2) L2 {
    var out: L2 = .{};
    for (0..sysctl.int("hw.nperflevels") orelse 0) |level| {
        var name: [64]u8 = undefined;
        const prefix = "hw.perflevel{d}.{s}";
        const size = std.fmt.bufPrintSentinel(&name, prefix, .{ level, "l2cachesize" }, 0) catch break;
        const bytes = sysctl.int(size) orelse continue;
        const sharing = std.fmt.bufPrintSentinel(&name, prefix, .{ level, "cpusperl2" }, 0) catch break;
        const l2: L2 = .{ .bytes = bytes, .max_sharing = sysctl.int(sharing) orelse 1 };
        if (out.bytes == 0 or l2.bytesPerWorker() < out.bytesPerWorker()) out = l2;
    }
    if (out.bytes == 0) if (sysctl.int("hw.l2cachesize")) |bytes| {
        out = .{ .bytes = bytes, .max_sharing = sysctl.sharing(2) orelse 1 };
    };
    return if (out.bytes == 0) seed else out;
}

/// What Linux knows of each CPU's L2 cache: which CPUs share it is in sysfs, and so is its size. CPUID gives the size
/// for the CPU this thread runs on, and where all cores are alike that is every CPU's. Linux numbers `cache/index*` in
/// the order of CPUID's subleaves, so there one file for each cache is enough.
const Linux = struct {
    here: usize,
    found: ?Cpuid,
    alike: bool,

    fn init() Linux {
        var here: usize = 0;
        if (std.os.linux.getcpu(&here, null) != 0) here = cpu_capacity;
        const found = fromCpuid();
        const alike = here < cpu_capacity and found != null and !hybrid() and cacheLevel(here, found.?.index) == 2;
        return .{ .here = here, .found = found, .alike = alike };
    }

    fn l2(self: Linux, cpu: usize) L2 {
        if (self.alike) if (cacheShared(cpu, self.found.?.index)) |cpus| {
            return .{ .bytes = self.found.?.l2.bytes, .cpus = cpus };
        };
        var out: L2 = if (self.found != null and cpu == self.here) self.found.?.l2 else .{};
        var buf: [64]u8 = undefined;
        var index: u32 = 0;
        while (cacheFile(cpu, index, "type", &buf)) |kind| : (index += 1) {
            if (!std.mem.eql(u8, kind, "Data") and !std.mem.eql(u8, kind, "Unified")) continue;
            if (cacheLevel(cpu, index) != 2) continue;
            if (out.bytes == 0) if (cacheFile(cpu, index, "size", &buf)) |text| {
                out.bytes = parseSize(text) orelse 0;
            };
            out.cpus = cacheShared(cpu, index) orelse .empty;
        }
        return out;
    }
};

/// Whether core types differ (CPUID leaf 7 EDX bit 15).
fn hybrid() bool {
    return cpuid(0, 0)[0] >= 7 and cpuid(7, 0)[3] & (1 << 15) != 0;
}

fn cacheFile(cpu: usize, index: u32, name: []const u8, buf: []u8) ?[]const u8 {
    var path: [96]u8 = undefined;
    const p = std.fmt.bufPrintSentinel(&path, "/sys/devices/system/cpu/cpu{d}/cache/index{d}/{s}", .{
        cpu,
        index,
        name,
    }, 0) catch return null;
    return readFile(p, buf);
}

fn cacheShared(cpu: usize, index: u32) ?CpuSet {
    var buf: [4096]u8 = undefined;
    return parseCpuList(cacheFile(cpu, index, "shared_cpu_list", &buf) orelse return null);
}

fn cacheLevel(cpu: usize, index: u32) ?u8 {
    var buf: [16]u8 = undefined;
    return std.fmt.parseInt(u8, cacheFile(cpu, index, "level", &buf) orelse return null, 10) catch null;
}

pub fn readFile(path: [:0]const u8, buf: []u8) ?[]const u8 {
    if (builtin.target.os.tag != .linux) return null;
    const fd = std.posix.openat(std.posix.AT.FDCWD, path, .{ .ACCMODE = .RDONLY, .CLOEXEC = true }, 0) catch
        return null;
    defer _ = std.posix.system.close(fd);
    const n = std.posix.read(fd, buf) catch return null;
    return if (n == buf.len) null else std.mem.trim(u8, buf[0..n], " \t\r\n");
}

fn parseSize(text: []const u8) ?usize {
    if (text.len == 0) return null;
    const scale: usize = switch (text[text.len - 1]) {
        'K' => 1024,
        'M' => 1024 * 1024,
        else => 1,
    };
    const digits = if (scale == 1) text else text[0 .. text.len - 1];
    const n = std.fmt.parseInt(usize, digits, 10) catch return null;
    return std.math.mul(usize, n, scale) catch null;
}

pub fn parseCpuList(text: []const u8) ?CpuSet {
    var out: CpuSet = .empty;
    var parts = std.mem.splitScalar(u8, std.mem.trim(u8, text, " \t\r\n"), ',');
    while (parts.next()) |part| {
        var ends = std.mem.splitScalar(u8, part, '-');
        const first = std.fmt.parseInt(usize, ends.next() orelse return null, 10) catch return null;
        const last = if (ends.next()) |s| std.fmt.parseInt(usize, s, 10) catch return null else first;
        if (ends.next() != null or last < first or last >= cpu_capacity) return null;
        out.setRangeValue(.{ .start = first, .end = last + 1 }, true);
    }
    return out;
}

fn cpuid(leaf: u32, sub: u32) [4]u32 {
    if (builtin.target.cpu.arch != .x86 and builtin.target.cpu.arch != .x86_64) return @splat(0);
    var eax: u32 = undefined;
    var ebx: u32 = undefined;
    var ecx: u32 = undefined;
    var edx: u32 = undefined;
    asm volatile ("cpuid"
        : [_] "={eax}" (eax),
          [_] "={ebx}" (ebx),
          [_] "={ecx}" (ecx),
          [_] "={edx}" (edx),
        : [_] "{eax}" (leaf),
          [_] "{ecx}" (sub),
    );
    return .{ eax, ebx, ecx, edx };
}

/// The executing CPU's L2 cache, and the CPUID subleaf that has it: on x86 Linux, its `cache/index`.
const Cpuid = struct { l2: L2, index: u32 };

fn fromCpuid() ?Cpuid {
    const leaf = cacheLeaf() orelse return null;
    var sub: u32 = 0;
    while (sub < 32) : (sub += 1) {
        const regs = cpuid(leaf, sub);
        const kind = regs[0] & 31;
        if (kind == 0) break;
        if ((kind == 1 or kind == 3) and (regs[0] >> 5) & 7 == 2)
            return .{ .l2 = decodeLeaf(regs) orelse return null, .index = sub };
    }
    return null;
}

/// The CPUID leaf that enumerates caches: AMD's extended one where present, else Intel's.
fn cacheLeaf() ?u32 {
    if (cpuid(0x80000000, 0)[0] >= 0x8000001d) return 0x8000001d;
    return if (cpuid(0, 0)[0] >= 4) 4 else null;
}

fn decodeLeaf(regs: [4]u32) ?L2 {
    var bytes = @as(usize, (regs[1] & 0xfff) + 1);
    bytes = std.math.mul(usize, bytes, ((regs[1] >> 12) & 0x3ff) + 1) catch return null;
    bytes = std.math.mul(usize, bytes, (regs[1] >> 22) + 1) catch return null;
    bytes = std.math.mul(usize, bytes, @as(usize, regs[2]) + 1) catch return null;
    return .{ .bytes = bytes, .max_sharing = ((regs[0] >> 14) & 0xfff) + 1 };
}

test "hardware cache fixtures preserve sizes, SMT sharing and noncontiguous CCD domains" {
    const l2 = decodeLeaf(.{ 3 | (2 << 5) | (1 << 14), 63 | (7 << 22), 2047, 0 }).?;
    try std.testing.expectEqual(@as(usize, 1 << 20), l2.bytes);
    try std.testing.expectEqual(@as(usize, 512 << 10), l2.bytesPerWorker());
    try std.testing.expectEqual(@as(?usize, 1280 << 10), parseSize("1280K"));
    const domain = parseCpuList("0-7,16-23\n").?;
    try std.testing.expectEqual(@as(usize, 16), domain.count());
    try std.testing.expect(domain.isSet(23) and !domain.isSet(8));
    try std.testing.expect(parseCpuList("8-2") == null);
    try std.testing.expect(parseCpuList("0-1000000") == null);
    const shared: L2 = .{ .bytes = 1280 << 10, .cpus = parseCpuList("3,19").? };
    try std.testing.expectEqual(@as(usize, 640 << 10), shared.bytesPerWorker());
}

test "hardware process budget is the affinity minimum on hybrid CPUs, unknown included" {
    // Two CPUs for each of the first two caches, one alone, and one nobody knows.
    const Machine = struct {
        fn l2(_: @This(), cpu: usize) L2 {
            return switch (cpu) {
                0, 1 => .{ .bytes = 1280 << 10, .cpus = parseCpuList("0-1").? },
                2, 3 => .{ .bytes = 2 << 20, .cpus = parseCpuList("2-5").? },
                6 => .{ .bytes = 3 << 20, .max_sharing = 1 },
                else => .{},
            };
        }
    };
    for ([_]struct { []const u8, ?usize, usize }{
        .{ "0-3", null, 512 << 10 },
        .{ "0", null, 640 << 10 },
        .{ "1,6", null, 640 << 10 },
        .{ "6", null, 3 << 20 },
        .{ "0-3,7", null, 0 },
        // The size is replaced, also where it's unknown, and who shares it stays.
        .{ "0-3", 4 << 20, 1 << 20 },
        .{ "0,6", 4 << 20, 2 << 20 },
        .{ "6-7", 4 << 20, 4 << 20 },
        .{ "0-3", 0, 0 },
    }) |case| {
        errdefer std.debug.print("CPUs {s}, {?d} bytes\n", .{ case[0], case[1] });
        try std.testing.expectEqual(case[2], leastShare(parseCpuList(case[0]).?, Machine{}, case[1]));
    }
    try std.testing.expectEqual(@as(usize, 0), leastShare(.empty, Machine{}, null));
    test_l2 = 0;
    defer test_l2 = null;
    try std.testing.expectEqual(default_l2_bytes_per_worker, l2BytesPerWorkerOrDefault());
}

test "hardware discovery from CPUID and sharing lists alone finds what reading every CPU finds" {
    if (builtin.target.os.tag != .linux) return;
    var mask: std.os.linux.cpu_set_t = undefined;
    if (std.os.linux.sched_getaffinity(0, @sizeOf(@TypeOf(mask)), &mask) != 0) return;
    const allowed: CpuSet = .{ .masks = mask };
    const quick: Linux = .init();
    const files: Linux = .{ .here = cpu_capacity, .found = null, .alike = false };
    var least: usize = std.math.maxInt(usize);
    var it = allowed.iterator(.{});
    while (it.next()) |cpu| {
        errdefer std.debug.print("cpu {d}, seen from {d}\n", .{ cpu, quick.here });
        const want = files.l2(cpu);
        // A machine without these files has only what CPUID says of one CPU.
        if (want.bytes == 0 or want.cpus.count() == 0) return;
        const got = quick.l2(cpu);
        try std.testing.expectEqual(want.bytes, got.bytes);
        try std.testing.expect(want.cpus.isSet(cpu) and want.cpus.eql(got.cpus));
        least = @min(least, want.bytesPerWorker());
    }
    try std.testing.expectEqual(least, leastShare(allowed, quick, null));
}

/// sysctl answers by name, for `fromSysctl`.
const SysctlFixture = struct {
    ints: []const struct { []const u8, usize },
    config: []const usize = &.{},

    fn int(self: SysctlFixture, name: []const u8) ?usize {
        for (self.ints) |entry| if (std.mem.eql(u8, entry[0], name)) return entry[1];
        return null;
    }
    fn sharing(self: SysctlFixture, level: usize) ?usize {
        return if (level < self.config.len and self.config[level] != 0) self.config[level] else null;
    }
};

test "hardware macOS sysctl takes the smallest Apple performance level and falls back to the whole-machine names" {
    // Apple M5 Pro: six "Super" cores share a 16 MiB L2, and two clusters of six "Performance" cores 8 MiB each.
    const m5: SysctlFixture = .{ .ints = &.{
        .{ "hw.l2cachesize", 8 << 20 },
        .{ "hw.nperflevels", 2 },
        .{ "hw.perflevel0.l2cachesize", 16 << 20 },
        .{ "hw.perflevel0.cpusperl2", 6 },
        .{ "hw.perflevel1.l2cachesize", 8 << 20 },
        .{ "hw.perflevel1.cpusperl2", 6 },
    }, .config = &.{ 18, 1, 6 } };
    try std.testing.expectEqual(@as(usize, (8 << 20) / 6), fromSysctl(m5, .{}).bytesPerWorker());

    // An Intel Mac (i7-7700HQ): no performance levels; two SMT threads share the L2.
    const intel: SysctlFixture = .{ .ints = &.{.{ "hw.l2cachesize", 256 << 10 }}, .config = &.{ 8, 2, 2, 8 } };
    try std.testing.expectEqual(@as(usize, 128 << 10), fromSysctl(intel, .{}).bytesPerWorker());

    // Without hw.cacheconfig a cache is one CPU's; without a size it is what CPUID found.
    const seed: L2 = .{ .bytes = 1 << 20, .max_sharing = 2 };
    const sparse: SysctlFixture = .{ .ints = &.{.{ "hw.l2cachesize", 4 << 20 }} };
    try std.testing.expectEqual(@as(usize, 4 << 20), fromSysctl(sparse, seed).bytesPerWorker());
    try std.testing.expect(std.meta.eql(seed, fromSysctl(SysctlFixture{ .ints = &.{} }, seed)));
}

test "hardware discovery sizes Windows caches" {
    if (comptime builtin.target.os.tag != .windows) return;
    if (std.c.getenv("ZPQ_HW_L2_BYTES") == null) try std.testing.expect(l2BytesPerWorker() != 0);
}

test "hardware discovery sizes macOS caches" {
    // Live hardware: what a host must discover. The parsing behind it runs everywhere on fixtures above.
    if (comptime !builtin.target.os.tag.isDarwin()) return;
    if (std.c.getenv("ZPQ_HW_L2_BYTES") == null) try std.testing.expect(l2BytesPerWorker() != 0);
    try std.testing.expect(fromSysctl(Sysctl{}, .{}).bytes != 0);
}
