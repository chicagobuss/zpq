//! Process-lifetime cache topology, discovered once. CPUID describes the executing x86 CPU; Linux sysfs fills in
//! other logical CPUs and the sharing sets, without assuming a uniform topology or changing thread affinity. macOS
//! describes its caches through sysctl, and aarch64 Linux without a sysfs line size through CTR_EL0.
//! Unknown sizes stay zero and unknown sharing sets stay empty. Execution policy, headroom and forced paths belong
//! to callers. See docs/hardware-execution.md for the process-wide environment overrides.
//! Hardware may change performance only: never row-group boundaries, page sizes, float summation blocks, merge
//! order or anything else that reaches output bytes or float bits.

const std = @import("std");
const builtin = @import("builtin");
const blocking = @import("blocking.zig");

/// Linux's fixed affinity mask capacity. An unrepresentable CPU is reported as unknown, never aliased to CPU 0.
pub const cpu_capacity = std.os.linux.CPU_SETSIZE * 8;
pub const CpuSet = std.StaticBitSet(cpu_capacity);
pub const Level = enum { l1d, l2, l3 };
pub const Cache = struct {
    bytes: usize = 0,
    line_bytes: usize = 0,
    /// Logical CPUs that can share this cache, including SMT siblings. Empty when the OS provides no mapping.
    cpus: CpuSet = .empty,
    /// CPUID's maximum sharing count when a concrete sharing set is unavailable.
    max_sharing: usize = 0,

    pub fn bytesPerWorker(self: Cache) usize {
        return self.bytes / @max(1, if (self.cpus.count() != 0) self.cpus.count() else self.max_sharing);
    }
};
pub const Cpu = struct {
    l1d: Cache = .{},
    l2: Cache = .{},
    l3: Cache = .{},

    pub fn cache(self: *const Cpu, level: Level) *const Cache {
        return switch (level) {
            .l1d => &self.l1d,
            .l2 => &self.l2,
            .l3 => &self.l3,
        };
    }
};

/// A calling thread's test fixture; never changes the discovered host or another query's fixture.
pub threadlocal var test_cpu: ?Cpu = null;
var state: std.atomic.Value(u32) = .init(0);
var detected: [cpu_capacity]Cpu = @splat(.{});
var process_l1d: usize = 0;
var process_line: usize = 0;
var process_l2: usize = 0;
var process_l3: usize = 0;
var process_owner_workers: usize = 0;
const unknown: Cpu = .{};

/// Diagnostics only; execution policies use the stable process-affinity minimum below.
pub fn forCpu(id: usize) *const Cpu {
    while (true) switch (state.load(.acquire)) {
        2 => return if (id < detected.len) &detected[id] else &unknown,
        // Waiters sleep: a spinning worker holds a CPU the discovering thread may need.
        1 => blocking.io.futexWaitUncancelable(u32, &state.raw, 1),
        else => if (state.cmpxchgStrong(0, 1, .acq_rel, .acquire) == null) {
            discover();
            state.store(2, .release);
            blocking.io.futexWake(u32, &state.raw, std.math.maxInt(u32));
        },
    };
}

/// Diagnostics only: the CPU on which this caller happens to execute can change between calls.
pub fn current() *const Cpu {
    if (test_cpu) |*cpu| return cpu;
    return forCpu(currentId());
}

/// Stable L1 share and widest cache line in the captured affinity; zero L1 means unknown.
pub fn l1dBytesPerWorker() usize {
    if (test_cpu) |cpu| return cpu.l1d.bytesPerWorker();
    _ = forCpu(0);
    return process_l1d;
}
pub fn cacheLineBytes() usize {
    if (test_cpu) |cpu| return if (cpu.l1d.line_bytes != 0) cpu.l1d.line_bytes else std.atomic.cache_line;
    _ = forCpu(0);
    return if (process_line != 0) process_line else std.atomic.cache_line;
}

/// Minimum per-worker L2 across the process affinity mask, captured once at discovery. Stable on hybrid CPUs and
/// conservative about idle SMT siblings. Zero means unknown (including any unknown allowed CPU). Hardware may
/// change performance only, never output bytes, page/row-group boundaries, float summation blocks or merge order.
pub fn l2BytesPerWorker() usize {
    if (test_cpu) |cpu| return cpu.l2.bytesPerWorker();
    _ = forCpu(0);
    return process_l2;
}

/// Minimum whole L3 across the captured process affinity, divided by the query's active workers. This assumes all
/// workers compete in the smallest allowed L3 domain, conservatively ignoring any benefit from spreading domains.
/// Unknown stays zero; scheduling cannot change this hint. Like L2 budgets, it may affect performance only.
pub fn l3BytesPerActiveWorker(workers: usize) usize {
    if (test_cpu) |cpu| return cpu.l3.bytes / @max(1, workers);
    _ = forCpu(0);
    return process_l3 / @max(1, workers);
}

/// Per-worker L1 data cache size assumed only when discovery found none (32 KiB typical x86_64/generic core,
/// 64 KiB typical aarch64 Neoverse/Apple core). Performance assumption only; never changes output bytes or float bits.
pub const default_l1d_bytes_per_worker: usize = switch (builtin.target.cpu.arch) {
    .x86, .x86_64 => 32 << 10,
    .aarch64, .aarch64_be => 64 << 10,
    else => 32 << 10,
};

/// Per-worker L2 share assumed only when discovery found none (1 MiB on x86_64 and aarch64 servers, e.g.
/// Neoverse-N1/N2 1 MiB per core or 2 MiB SMT-2 x86_64; 256 KiB elsewhere). Performance assumption only; never
/// changes output bytes, float bits, or DOUBLE canonical routes.
pub const default_l2_bytes_per_worker: usize = switch (builtin.target.cpu.arch) {
    .x86, .x86_64 => 1 << 20,
    .aarch64, .aarch64_be => 1 << 20,
    else => 256 << 10,
};

/// Shared L3 domain size assumed only when discovery found neither L2 nor L3 (16 MiB typical x86_64/aarch64 server
/// domain; 4 MiB elsewhere). On hosts that discover L2 without L3 (such as Apple Silicon), the discovered L2 already
/// represents the last-level cache and this fallback is not substituted. Performance assumption only.
pub const default_l3_bytes: usize = switch (builtin.target.cpu.arch) {
    .x86, .x86_64 => 16 << 20,
    .aarch64, .aarch64_be => 16 << 20,
    else => 4 << 20,
};

/// Discovered per-worker L1d size, or `default_l1d_bytes_per_worker` when unknown (`0`).
pub fn l1dBytesPerWorkerOrDefault() usize {
    const bytes = l1dBytesPerWorker();
    return if (bytes == 0) default_l1d_bytes_per_worker else bytes;
}

/// Discovered per-worker L2 size, or `default_l2_bytes_per_worker` when unknown (`0`).
pub fn l2BytesPerWorkerOrDefault() usize {
    const bytes = l2BytesPerWorker();
    return if (bytes == 0) default_l2_bytes_per_worker else bytes;
}

/// Discovered per-active-worker L3 size, or `default_l3_bytes / @max(1, workers)` when neither L2 nor L3
/// could be discovered. Discovered L2 with L3 = 0 keeps `0` (Apple Silicon and tight no-L3 test fixtures).
pub fn l3BytesPerActiveWorkerOrDefault(workers: usize) usize {
    const l3 = l3BytesPerActiveWorker(workers);
    if (l3 != 0) return l3;
    if (l2BytesPerWorker() == 0) return default_l3_bytes / @max(1, workers);
    return 0;
}

/// Per-active-worker last-level cache share for execution policies:
/// - When L3 is discovered (> 0), returns `@max(l2_or_default, l3_per_worker)`.
/// - When L2 is discovered (> 0) and L3 is absent (`0`, e.g. Apple Silicon or explicit no-L3
///   test fixtures), returns the discovered L2 (the host's real last-level cache).
/// - When neither L2 nor L3 could be discovered (`0` and `0`, e.g. a VM with blank sysfs sizes),
///   falls back to `@max(default_l2_bytes_per_worker, default_l3_bytes / @max(1, workers))`.
pub fn lastLevelBytesPerActiveWorker(workers: usize) usize {
    const l2 = l2BytesPerWorker();
    const l3 = l3BytesPerActiveWorker(workers);
    if (l2 == 0 and l3 == 0) return @max(default_l2_bytes_per_worker, default_l3_bytes / @max(1, workers));
    return @max(if (l2 == 0) default_l2_bytes_per_worker else l2, l3);
}

/// Canonical x86_64 server-like cache fixture (48 KiB L1d / 1 MiB L2 shared by 2 SMT siblings / 32 MiB L3)
/// for unit tests that assert cache-dependent plan reasons, routes, or budget thresholds.
pub const test_x86_typical: Cpu = .{
    .l1d = .{ .bytes = 48 << 10, .line_bytes = 64, .max_sharing = 2 },
    .l2 = .{ .bytes = 1 << 20, .line_bytes = 64, .max_sharing = 2 },
    .l3 = .{ .bytes = 32 << 20, .line_bytes = 64 },
};

fn affinityL3Minimum(cpus: []const Cpu, affinity: CpuSet) usize {
    var minimum: usize = std.math.maxInt(usize);
    var it = affinity.iterator(.{});
    while (it.next()) |id| {
        if (id >= cpus.len) return 0;
        minimum = @min(minimum, cpus[id].l3.bytes);
    }
    return if (minimum == std.math.maxInt(usize)) 0 else minimum;
}

fn affinityMinimum(cpus: []const Cpu, affinity: CpuSet) usize {
    var minimum: usize = std.math.maxInt(usize);
    var it = affinity.iterator(.{});
    while (it.next()) |id| {
        if (id >= cpus.len) return 0;
        minimum = @min(minimum, cpus[id].l2.bytesPerWorker());
    }
    return if (minimum == std.math.maxInt(usize)) 0 else minimum;
}

fn currentId() usize {
    if (builtin.target.os.tag == .linux) {
        var id: usize = 0;
        if (std.os.linux.getcpu(&id, null) == 0) return id;
        return cpu_capacity;
    }
    return 0;
}

fn discover() void {
    const id = currentId();
    if (id < detected.len) detected[id] = fromCpuid();
    // The CPUs execution may use. Linux reads its affinity mask below; macOS has none, so every logical CPU.
    var affinity: ?CpuSet = null;
    if (builtin.target.os.tag == .linux) {
        var buf: [4096]u8 = undefined;
        const possible = readFile("/sys/devices/system/cpu/online", &buf);
        const cpus = if (possible) |text| parseCpuList(text) else null;
        if (cpus) |set| {
            if (!scanSysfsUniform(set, &detected, id)) scanSysfs(set, &detected, id, true);
            if (comptime builtin.target.cpu.arch == .aarch64) fillLineBytes(set, &detected, ctrLineBytes(ctrEl0()));
        }
    }
    if (comptime builtin.target.os.tag.isDarwin()) {
        const sysctl: Sysctl = .{};
        const cpu = fromSysctl(sysctl, detected[id]);
        const count = @min(cpu_capacity, sysctl.int("hw.logicalcpu") orelse 1);
        @memset(detected[0..count], cpu);
        var all: CpuSet = .empty;
        all.setRangeValue(.{ .start = 0, .end = count }, true);
        affinity = all;
    }
    // Sizes are independent of the host, so tests can run a different cache budget on the same machine. Sharing
    // remains the actual topology; a test_cpu fixture can replace that too without process-global mutation.
    inline for (std.meta.tags(Level)) |level| {
        const name = switch (level) {
            .l1d => "ZPQ_HW_L1D_BYTES",
            .l2 => "ZPQ_HW_L2_BYTES",
            .l3 => "ZPQ_HW_L3_BYTES",
        };
        if (std.c.getenv(name)) |raw| if (parseSize(std.mem.span(raw))) |bytes| {
            for (&detected) |*cpu| switch (level) {
                .l1d => cpu.l1d.bytes = bytes,
                .l2 => cpu.l2.bytes = bytes,
                .l3 => cpu.l3.bytes = bytes,
            };
        };
    }
    if (builtin.target.os.tag == .linux) {
        var mask: std.os.linux.cpu_set_t = undefined;
        // Query the main thread's mask, not an initializing worker's possibly narrower mask.
        if (std.os.linux.sched_getaffinity(std.os.linux.getpid(), @sizeOf(@TypeOf(mask)), &mask) == 0)
            affinity = .{ .masks = mask };
    }
    if (affinity) |allowed| {
        process_l1d = std.math.maxInt(usize);
        var it = allowed.iterator(.{});
        while (it.next()) |cpu_id| {
            process_l1d = @min(process_l1d, detected[cpu_id].l1d.bytesPerWorker());
            process_line = @max(process_line, detected[cpu_id].l1d.line_bytes);
        }
        if (process_l1d == std.math.maxInt(usize)) process_l1d = 0;
        process_l2 = affinityMinimum(&detected, allowed);
        process_l3 = affinityL3Minimum(&detected, allowed);
        process_owner_workers = affinityOwnerWorkers(&detected, allowed) orelse 0;
    }
}

/// Give every CPU in `online` without a discovered L1d line `line` bytes: aarch64 Linux takes it from CTR_EL0
/// when sysfs has no `coherency_line_size`, as some VMs' do not.
fn fillLineBytes(online: CpuSet, out: []Cpu, line: usize) void {
    var it = online.iterator(.{});
    while (it.next()) |cpu| {
        if (cpu >= out.len) continue;
        if (out[cpu].l1d.line_bytes == 0) out[cpu].l1d.line_bytes = line;
    }
}

/// The smallest data-cache line in the hierarchy, from CTR_EL0.DminLine: log2 of its length in 4-byte words.
fn ctrLineBytes(ctr: u64) usize {
    return @as(usize, 4) << @intCast((ctr >> 16) & 0xf);
}

fn ctrEl0() u64 {
    if (comptime builtin.target.cpu.arch != .aarch64) return 0;
    // Linux lets EL0 read CTR_EL0, trapping and emulating it where an erratum requires.
    return asm volatile ("mrs %[ctr], ctr_el0"
        : [ctr] "=r" (-> u64),
    );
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

/// The cache record macOS describes, over what CPUID found. A hybrid Apple chip reports each performance level,
/// whose L2 is shared by `cpusperl2` of its cores. Darwin maps no CPU to a level and has no affinity, so any worker
/// may run on any level: each cache is the smallest per-worker share across levels, as the affinity minimum is
/// elsewhere. Otherwise, and on Intel Macs, `hw.cacheconfig` gives the sharing. Apple cores run one thread each, so
/// an unreported L1d sharing is one CPU.
fn fromSysctl(sysctl: anytype, seed: Cpu) Cpu {
    var out = seed;
    const line = sysctl.int("hw.cachelinesize") orelse 0;
    var l1d: Cache = .{};
    var l2: Cache = .{};
    for (0..sysctl.int("hw.nperflevels") orelse 0) |level| {
        var name: [64]u8 = undefined;
        const prefix = "hw.perflevel{d}.{s}";
        const size = std.fmt.bufPrintSentinel(&name, prefix, .{ level, "l2cachesize" }, 0) catch break;
        const bytes = sysctl.int(size) orelse continue;
        const sharing = std.fmt.bufPrintSentinel(&name, prefix, .{ level, "cpusperl2" }, 0) catch break;
        const level_l2: Cache = .{ .bytes = bytes, .max_sharing = sysctl.int(sharing) orelse 1 };
        if (l2.bytes == 0 or level_l2.bytesPerWorker() < l2.bytesPerWorker()) l2 = level_l2;
        const l1d_size = std.fmt.bufPrintSentinel(&name, prefix, .{ level, "l1dcachesize" }, 0) catch break;
        if (sysctl.int(l1d_size)) |b| if (l1d.bytes == 0 or b < l1d.bytes) {
            l1d = .{ .bytes = b, .max_sharing = 1 };
        };
    }
    if (l2.bytes != 0) {
        if (l1d.bytes != 0) out.l1d = l1d;
        out.l2 = l2;
    } else {
        if (sysctl.int("hw.l1dcachesize")) |bytes| out.l1d = .{ .bytes = bytes, .max_sharing = sysctl.sharing(1) orelse 1 };
        if (sysctl.int("hw.l2cachesize")) |bytes| out.l2 = .{ .bytes = bytes, .max_sharing = sysctl.sharing(2) orelse 1 };
    }
    if (sysctl.int("hw.l3cachesize")) |l3| {
        if (l3 != 0) out.l3 = .{ .bytes = l3, .max_sharing = sysctl.sharing(3) orelse 1 };
    }
    for ([_]*Cache{ &out.l1d, &out.l2, &out.l3 }, [_]Cache{ seed.l1d, seed.l2, seed.l3 }) |cache, cpuid_cache| {
        if (cache.bytes == 0) cache.* = cpuid_cache;
        if (line != 0 and cache.bytes != 0) cache.line_bytes = line;
    }
    return out;
}

fn readFile(path: [:0]const u8, buf: []u8) ?[]const u8 {
    if (builtin.target.os.tag != .linux) return null;
    const fd = std.posix.openat(std.posix.AT.FDCWD, path, .{ .ACCMODE = .RDONLY, .CLOEXEC = true }, 0) catch
        return null;
    defer _ = std.posix.system.close(fd);
    const n = std.posix.read(fd, buf) catch return null;
    return if (n == buf.len) null else std.mem.trim(u8, buf[0..n], " \t\r\n");
}

/// `scanSysfs`'s records from far fewer files, on x86 Linux that is not hybrid. CPUID on the seeded CPU gives each
/// level's size and line, and Linux numbers `cache/index*` in CPUID's subleaf order, so sysfs is read only for what
/// CPUID cannot say: which CPUs share each cache. One `shared_cpu_list` per L2 domain (an L1d shares exactly its
/// L2's, checked on the seed), and the list and size per L3 group: about 25 files for 16 cores, where reading every
/// CPU's caches took ~300 (~1 ms). False, with `out` as it was, when the host is not that: the caller reads every CPU.
fn scanSysfsUniform(online: CpuSet, out: []Cpu, seeded: usize) bool {
    if (!uniform()) return false;
    if (seeded >= out.len or !online.isSet(seeded)) return false;
    const index = cpuidIndexes();
    const l1, const l2 = .{ index[0] orelse return false, index[1] orelse return false };
    const seed = out[seeded];
    if (seed.l1d.bytes == 0 or seed.l2.bytes == 0) return false;
    if (cacheLevel(seeded, l2) != 2) return false;
    if (index[2]) |l3| if (cacheLevel(seeded, l3) != 3) return false;
    const seed_l1 = cacheShared(seeded, l1) orelse return false;
    var done_l2: CpuSet = .empty;
    var done_l3: CpuSet = .empty;
    var written: CpuSet = .empty;
    var it = online.iterator(.{});
    while (it.next()) |cpu| {
        if (cpu >= out.len) continue;
        if (!done_l2.isSet(cpu)) {
            const set = cacheShared(cpu, l2) orelse return restore(out, written, seeded, seed);
            if (!set.isSet(cpu) or (cpu == seeded and !set.eql(seed_l1))) return restore(out, written, seeded, seed);
            const members = set.intersectWith(online);
            var m = members.iterator(.{});
            while (m.next()) |c| if (c < out.len) {
                // The seed keeps CPUID's sharing counts; the others' records, read from sysfs, have none.
                out[c].l1d = .{ .bytes = seed.l1d.bytes, .line_bytes = seed.l1d.line_bytes, .cpus = set };
                out[c].l2 = .{ .bytes = seed.l2.bytes, .line_bytes = seed.l2.line_bytes, .cpus = set };
                written.set(c);
            };
            done_l2.setUnion(set);
        }
        const l3 = index[2] orelse continue;
        if (done_l3.isSet(cpu)) continue;
        const set = cacheShared(cpu, l3) orelse return restore(out, written, seeded, seed);
        if (!set.isSet(cpu)) return restore(out, written, seeded, seed);
        var buf: [64]u8 = undefined;
        const bytes = if (set.isSet(seeded)) seed.l3.bytes else parseSize(cacheFile(cpu, l3, "size", &buf) orelse
            return restore(out, written, seeded, seed)) orelse 0;
        const members = set.intersectWith(online);
        var m = members.iterator(.{});
        while (m.next()) |c| if (c < out.len) {
            out[c].l3 = .{ .bytes = bytes, .line_bytes = seed.l3.line_bytes, .cpus = set };
            written.set(c);
        };
        done_l3.setUnion(set);
    }
    out[seeded].l1d.max_sharing = seed.l1d.max_sharing;
    out[seeded].l2.max_sharing = seed.l2.max_sharing;
    out[seeded].l3.max_sharing = seed.l3.max_sharing;
    return true;
}

/// x86 Linux that is not hybrid (CPUID leaf 7 EDX bit 15: core types differ): where `scanSysfsUniform` applies.
fn uniform() bool {
    const x86 = builtin.target.cpu.arch == .x86 or builtin.target.cpu.arch == .x86_64;
    if (comptime builtin.target.os.tag != .linux or !x86) return false;
    return !(cpuid(0, 0)[0] >= 7 and cpuid(7, 0)[3] & (1 << 15) != 0);
}

/// Discover now, on the calling thread, where it is cheap (`scanSysfsUniform`, ~25 sysfs files): a query's first
/// cache-sized decision is often taken inside a scan, where the other workers would wait on it. Elsewhere (hybrid
/// x86, aarch64, macOS) the full scan reads hundreds of files, and stays lazy: paid only by a query that asks.
pub fn discoverIfCheap() void {
    if (uniform()) _ = forCpu(0);
}

/// Undo a partial `scanSysfsUniform`: the full scan reads into records it expects empty, the seed's CPUID one aside.
fn restore(out: []Cpu, written: CpuSet, seeded: usize, seed: Cpu) bool {
    var it = written.iterator(.{});
    while (it.next()) |c| out[c] = .{};
    out[seeded] = seed;
    return false;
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

/// Fill `out` for every CPU in `online` from sysfs, over whatever CPUID already put in `out[seeded]`. With `share`, a
/// CPU that an earlier one's L1d, L2 and L3 (where it has one) all list as a sharer takes that CPU's record: it sits
/// behind those same caches, so sysfs would describe them identically. That is an SMT sibling, and it halves the
/// files a process opens (about 4 us each, serial, before the first query plans). The CPUID-seeded CPU lends no
/// record, and keeps what `readSysfs` would have kept of its own: its sizes and CPUID sharing counts.
fn scanSysfs(online: CpuSet, out: []Cpu, seeded: usize, share: bool) void {
    var donors: CpuSet = .empty;
    var it = online.iterator(.{});
    next: while (it.next()) |cpu| {
        if (cpu >= out.len) continue;
        if (share) {
            var prior = donors.iterator(.{});
            while (prior.next()) |d| if (sharesAll(&out[d], cpu)) {
                const own = out[cpu];
                out[cpu] = out[d];
                inline for (comptime std.meta.tags(Level)) |level| {
                    const mine = own.cache(level);
                    const got: *Cache = switch (level) {
                        .l1d => &out[cpu].l1d,
                        .l2 => &out[cpu].l2,
                        .l3 => &out[cpu].l3,
                    };
                    if (mine.bytes != 0) got.bytes = mine.bytes;
                    got.max_sharing = mine.max_sharing;
                }
                continue :next;
            };
        }
        readSysfs(cpu, &out[cpu]);
        if (cpu != seeded) donors.set(cpu);
    }
}

/// Whether `cpu` shares every cache `owner` has: L1d and L2 always, L3 where `owner` has one.
fn sharesAll(owner: *const Cpu, cpu: usize) bool {
    if (!owner.l1d.cpus.isSet(cpu) or !owner.l2.cpus.isSet(cpu)) return false;
    const no_l3 = owner.l3.bytes == 0 and owner.l3.cpus.count() == 0;
    return no_l3 or owner.l3.cpus.isSet(cpu);
}

fn readSysfs(cpu: usize, out: *Cpu) void {
    var path: [192]u8 = undefined;
    var buf: [4096]u8 = undefined;
    var index: usize = 0;
    while (true) : (index += 1) {
        const prefix = "/sys/devices/system/cpu/cpu{d}/cache/index{d}/{s}";
        const type_path = std.fmt.bufPrintSentinel(&path, prefix, .{ cpu, index, "type" }, 0) catch return;
        const kind = readFile(type_path, &buf) orelse break;
        if (!std.mem.eql(u8, kind, "Data") and !std.mem.eql(u8, kind, "Unified")) continue;
        const level_path = std.fmt.bufPrintSentinel(&path, prefix, .{ cpu, index, "level" }, 0) catch return;
        const num = std.fmt.parseInt(u8, readFile(level_path, &buf) orelse continue, 10) catch continue;
        const cache: *Cache = switch (num) {
            1 => &out.l1d,
            2 => &out.l2,
            3 => &out.l3,
            else => continue,
        };
        const size_path = std.fmt.bufPrintSentinel(&path, prefix, .{ cpu, index, "size" }, 0) catch return;
        if (cache.bytes == 0) {
            if (readFile(size_path, &buf)) |text| cache.bytes = parseSize(text) orelse 0;
        }
        const line_path = std.fmt.bufPrintSentinel(
            &path,
            prefix,
            .{ cpu, index, "coherency_line_size" },
            0,
        ) catch return;
        if (readFile(line_path, &buf)) |text| cache.line_bytes = std.fmt.parseInt(usize, text, 10) catch 0;
        const share_path = std.fmt.bufPrintSentinel(&path, prefix, .{ cpu, index, "shared_cpu_list" }, 0) catch return;
        if (readFile(share_path, &buf)) |text| cache.cpus = parseCpuList(text) orelse .empty;
    }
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

fn parseCpuList(text: []const u8) ?CpuSet {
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

fn fromCpuid() Cpu {
    var out: Cpu = .{};
    const leaf = cacheLeaf() orelse return out;
    var sub: u32 = 0;
    while (sub < 32) : (sub += 1) {
        const regs = cpuid(leaf, sub);
        const kind = regs[0] & 31;
        if (kind == 0) break;
        if (kind != 1 and kind != 3) continue;
        const cache: *Cache = switch ((regs[0] >> 5) & 7) {
            1 => &out.l1d,
            2 => &out.l2,
            3 => &out.l3,
            else => continue,
        };
        cache.* = decodeLeaf(regs) orelse .{};
    }
    return out;
}

/// The CPUID leaf that enumerates caches: AMD's extended one where present, else Intel's.
fn cacheLeaf() ?u32 {
    if (cpuid(0x80000000, 0)[0] >= 0x8000001d) return 0x8000001d;
    return if (cpuid(0, 0)[0] >= 4) 4 else null;
}

/// The CPUID subleaf of the executing CPU's L1d, L2 and L3 (null where absent): on x86 Linux, its `cache/index`.
fn cpuidIndexes() [3]?u32 {
    var out: [3]?u32 = @splat(null);
    const leaf = cacheLeaf() orelse return out;
    var sub: u32 = 0;
    while (sub < 32) : (sub += 1) {
        const regs = cpuid(leaf, sub);
        const kind = regs[0] & 31;
        if (kind == 0) break;
        if (kind != 1 and kind != 3) continue;
        const level = (regs[0] >> 5) & 7;
        if (level >= 1 and level <= 3) out[level - 1] = sub;
    }
    return out;
}

fn decodeLeaf(regs: [4]u32) ?Cache {
    var bytes = @as(usize, (regs[1] & 0xfff) + 1);
    bytes = std.math.mul(usize, bytes, ((regs[1] >> 12) & 0x3ff) + 1) catch return null;
    bytes = std.math.mul(usize, bytes, (regs[1] >> 22) + 1) catch return null;
    bytes = std.math.mul(usize, bytes, @as(usize, regs[2]) + 1) catch return null;
    return .{ .bytes = bytes, .line_bytes = (regs[1] & 0xfff) + 1, .max_sharing = ((regs[0] >> 14) & 0xfff) + 1 };
}

test "hardware cache fixtures preserve sizes, SMT sharing and noncontiguous CCD domains" {
    const l2 = decodeLeaf(.{ 3 | (2 << 5) | (1 << 14), 63 | (7 << 22), 2047, 0 }).?;
    try std.testing.expectEqual(@as(usize, 1 << 20), l2.bytes);
    try std.testing.expectEqual(@as(usize, 64), l2.line_bytes);
    try std.testing.expectEqual(@as(usize, 512 << 10), l2.bytesPerWorker());
    try std.testing.expectEqual(@as(?usize, 1280 << 10), parseSize("1280K"));
    const domain = parseCpuList("0-7,16-23\n").?;
    try std.testing.expectEqual(@as(usize, 16), domain.count());
    try std.testing.expect(domain.isSet(23) and !domain.isSet(8));
    try std.testing.expect(parseCpuList("8-2") == null);
    try std.testing.expect(parseCpuList("0-1000000") == null);
    test_cpu = .{ .l2 = .{ .bytes = 1280 << 10, .cpus = parseCpuList("3,19").? } };
    defer test_cpu = null;
    try std.testing.expectEqual(@as(usize, 640 << 10), l2BytesPerWorker());
}

test "hardware process budget is the affinity minimum on hybrid CPUs, unknown included" {
    const cpus = [_]Cpu{
        .{ .l2 = .{ .bytes = 1280 << 10, .max_sharing = 2 } },
        .{ .l2 = .{ .bytes = 2 << 20, .max_sharing = 4 } },
        .{},
    };
    try std.testing.expectEqual(@as(usize, 512 << 10), affinityMinimum(&cpus, parseCpuList("0-1").?));
    try std.testing.expectEqual(@as(usize, 640 << 10), affinityMinimum(&cpus, parseCpuList("0").?));
    try std.testing.expectEqual(@as(usize, 0), affinityMinimum(&cpus, parseCpuList("0-2").?));
    test_cpu = .{};
    defer test_cpu = null;
    try std.testing.expectEqual(@as(usize, 0), l1dBytesPerWorker());
    try std.testing.expectEqual(@as(usize, 0), l2BytesPerWorker());
    try std.testing.expectEqual(default_l1d_bytes_per_worker, l1dBytesPerWorkerOrDefault());
    try std.testing.expectEqual(default_l2_bytes_per_worker, l2BytesPerWorkerOrDefault());
}

test "hardware active-worker L3 hints use a stable affinity minimum, including unknown domains" {
    const cpus = [_]Cpu{ .{ .l3 = .{ .bytes = 32 << 20 } }, .{ .l3 = .{ .bytes = 96 << 20 } }, .{} };
    try std.testing.expectEqual(@as(usize, 32 << 20), affinityL3Minimum(&cpus, parseCpuList("0-1").?));
    try std.testing.expectEqual(@as(usize, 96 << 20), affinityL3Minimum(&cpus, parseCpuList("1").?));
    try std.testing.expectEqual(@as(usize, 0), affinityL3Minimum(&cpus, parseCpuList("0-2").?));
    test_cpu = cpus[0];
    defer test_cpu = null;
    try std.testing.expectEqual(@as(usize, 32 << 20), l3BytesPerActiveWorker(1));
    try std.testing.expectEqual(@as(usize, 8 << 20), l3BytesPerActiveWorker(4));
    try std.testing.expectEqual(@as(usize, 2 << 20), l3BytesPerActiveWorker(16));
    test_cpu = .{};
    try std.testing.expectEqual(@as(usize, 0), l3BytesPerActiveWorker(4));
}

test "hardware unified unknown-cache fallbacks respect arch defaults and L2-only hosts" {
    defer test_cpu = null;
    // Completely unknown VM topology (L1d = 0, L2 = 0, L3 = 0): uses documented arch defaults.
    test_cpu = .{};
    try std.testing.expectEqual(default_l1d_bytes_per_worker, l1dBytesPerWorkerOrDefault());
    try std.testing.expectEqual(default_l2_bytes_per_worker, l2BytesPerWorkerOrDefault());
    try std.testing.expectEqual(default_l3_bytes / 4, l3BytesPerActiveWorkerOrDefault(4));
    try std.testing.expectEqual(@max(default_l2_bytes_per_worker, default_l3_bytes), lastLevelBytesPerActiveWorker(1));
    try std.testing.expectEqual(@max(default_l2_bytes_per_worker, default_l3_bytes / 4), lastLevelBytesPerActiveWorker(4));
    try std.testing.expectEqual(@max(default_l2_bytes_per_worker, default_l3_bytes / 64), lastLevelBytesPerActiveWorker(64));

    // Known L2 without L3 (Apple Silicon or explicit tight test fixture): preserves discovered L2, does NOT substitute default_l3.
    test_cpu = .{ .l2 = .{ .bytes = 64 << 10, .max_sharing = 1 } };
    try std.testing.expectEqual(@as(usize, 0), l3BytesPerActiveWorkerOrDefault(4));
    try std.testing.expectEqual(@as(usize, 64 << 10), lastLevelBytesPerActiveWorker(4));
    test_cpu = .{ .l2 = .{ .bytes = 4 << 20, .max_sharing = 1 } };
    try std.testing.expectEqual(@as(usize, 0), l3BytesPerActiveWorkerOrDefault(4));
    try std.testing.expectEqual(@as(usize, 4 << 20), lastLevelBytesPerActiveWorker(4));

    // Discovered topology: returns discovered values unmodified.
    test_cpu = test_x86_typical;
    try std.testing.expectEqual(@as(usize, 24 << 10), l1dBytesPerWorkerOrDefault());
    try std.testing.expectEqual(@as(usize, 512 << 10), l2BytesPerWorkerOrDefault());
    try std.testing.expectEqual(@as(usize, 8 << 20), l3BytesPerActiveWorkerOrDefault(4));
    try std.testing.expectEqual(@as(usize, 32 << 20), lastLevelBytesPerActiveWorker(1));
    try std.testing.expectEqual(@as(usize, 8 << 20), lastLevelBytesPerActiveWorker(4));
    try std.testing.expectEqual(@as(usize, 2 << 20), lastLevelBytesPerActiveWorker(16));
}

test "hardware discovery that shares a sibling's record finds what reading every CPU finds" {
    if (builtin.target.os.tag != .linux) return;
    var buf: [4096]u8 = undefined;
    const online = parseCpuList(readFile("/sys/devices/system/cpu/online", &buf) orelse return) orelse return;
    const full = try std.testing.allocator.alloc(Cpu, cpu_capacity);
    defer std.testing.allocator.free(full);
    const shared = try std.testing.allocator.alloc(Cpu, cpu_capacity);
    defer std.testing.allocator.free(shared);
    // Seed as discovery does, on the executing CPU and on another online one, so both roles of the seeded CPU are
    // covered: the first online CPU is a donor candidate, a later one a recipient.
    var seeds = online.iterator(.{});
    var tried: usize = 0;
    while (seeds.next()) |seed| : (tried += 1) {
        if (tried == 3) break;
        @memset(full, .{});
        @memset(shared, .{});
        full[seed] = fromCpuid();
        shared[seed] = full[seed];
        scanSysfs(online, full, seed, false);
        scanSysfs(online, shared, seed, true);
        for (full, shared, 0..) |want, got, cpu| std.testing.expect(std.meta.eql(want, got)) catch |err| {
            std.debug.print("cpu {d} (seed {d}) differs\n", .{ cpu, seed });
            return err;
        };
    }
}

test "hardware discovery from CPUID and sharing lists alone finds what reading every CPU finds" {
    if (builtin.target.os.tag != .linux) return;
    var buf: [4096]u8 = undefined;
    const online = parseCpuList(readFile("/sys/devices/system/cpu/online", &buf) orelse return) orelse return;
    const full = try std.testing.allocator.alloc(Cpu, cpu_capacity);
    defer std.testing.allocator.free(full);
    const fast = try std.testing.allocator.alloc(Cpu, cpu_capacity);
    defer std.testing.allocator.free(fast);
    // CPUID describes the executing CPU, so seed the one this thread runs on, as discovery does.
    const seed = currentId();
    if (seed >= cpu_capacity) return;
    @memset(full, .{});
    @memset(fast, .{});
    full[seed] = fromCpuid();
    fast[seed] = full[seed];
    scanSysfs(online, full, seed, false);
    const seeded = fast[seed];
    if (!scanSysfsUniform(online, fast, seed)) {
        // Not a uniform x86 host: declined, with the records as they were for the full scan.
        for (fast, 0..) |got, cpu| try std.testing.expect(std.meta.eql(got, if (cpu == seed) seeded else Cpu{}));
        return;
    }
    for (full, fast, 0..) |want, got, cpu| std.testing.expect(std.meta.eql(want, got)) catch |err| {
        std.debug.print("cpu {d} (seed {d}) differs\n", .{ cpu, seed });
        return err;
    };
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
        .{ "hw.cachelinesize", 128 },
        .{ "hw.l1dcachesize", 64 << 10 },
        .{ "hw.l2cachesize", 8 << 20 },
        .{ "hw.nperflevels", 2 },
        .{ "hw.perflevel0.l1dcachesize", 128 << 10 },
        .{ "hw.perflevel0.l2cachesize", 16 << 20 },
        .{ "hw.perflevel0.cpusperl2", 6 },
        .{ "hw.perflevel1.l1dcachesize", 64 << 10 },
        .{ "hw.perflevel1.l2cachesize", 8 << 20 },
        .{ "hw.perflevel1.cpusperl2", 6 },
    }, .config = &.{ 18, 1, 6 } };
    const apple = fromSysctl(m5, .{});
    try std.testing.expectEqual(@as(usize, 64 << 10), apple.l1d.bytesPerWorker());
    try std.testing.expectEqual(@as(usize, (8 << 20) / 6), apple.l2.bytesPerWorker());
    try std.testing.expectEqual(@as(usize, 128), apple.l1d.line_bytes);
    try std.testing.expectEqual(@as(usize, 0), apple.l3.bytes);
    const cpus = [_]Cpu{ apple, apple };
    try std.testing.expectEqual(@as(usize, (8 << 20) / 6), affinityMinimum(&cpus, parseCpuList("0-1").?));

    // An Intel Mac (i7-7700HQ): no performance levels; two SMT threads share L1d and L2, eight the L3.
    const intel: SysctlFixture = .{ .ints = &.{
        .{ "hw.cachelinesize", 64 },
        .{ "hw.l1dcachesize", 32 << 10 },
        .{ "hw.l2cachesize", 256 << 10 },
        .{ "hw.l3cachesize", 6 << 20 },
    }, .config = &.{ 8, 2, 2, 8 } };
    const x86 = fromSysctl(intel, .{});
    try std.testing.expectEqual(@as(usize, 16 << 10), x86.l1d.bytesPerWorker());
    try std.testing.expectEqual(@as(usize, 128 << 10), x86.l2.bytesPerWorker());
    try std.testing.expectEqual(@as(usize, 6 << 20), x86.l3.bytes);
    try std.testing.expectEqual(@as(usize, 64), x86.l2.line_bytes);

    // Without hw.cacheconfig a cache is one CPU's; a name sysctl lacks keeps what CPUID found.
    const sparse: SysctlFixture = .{ .ints = &.{.{ "hw.l2cachesize", 4 << 20 }} };
    const seed: Cpu = .{ .l1d = .{ .bytes = 48 << 10, .line_bytes = 64, .max_sharing = 2 } };
    const merged = fromSysctl(sparse, seed);
    try std.testing.expectEqual(@as(usize, 4 << 20), merged.l2.bytesPerWorker());
    try std.testing.expect(std.meta.eql(seed.l1d, merged.l1d));
    try std.testing.expect(std.meta.eql(seed, fromSysctl(SysctlFixture{ .ints = &.{} }, seed)));
}

test "hardware aarch64 line size comes from CTR_EL0 only where sysfs gave none" {
    try std.testing.expectEqual(@as(usize, 64), ctrLineBytes(0x8444c004)); // Neoverse N1
    try std.testing.expectEqual(@as(usize, 128), ctrLineBytes(5 << 16));
    var cpus = [_]Cpu{ .{ .l1d = .{ .bytes = 64 << 10, .line_bytes = 128 } }, .{}, .{} };
    fillLineBytes(parseCpuList("0-1").?, &cpus, 64);
    try std.testing.expectEqual(@as(usize, 128), cpus[0].l1d.line_bytes);
    try std.testing.expectEqual(@as(usize, 64), cpus[1].l1d.line_bytes);
    try std.testing.expectEqual(@as(usize, 0), cpus[2].l1d.line_bytes);
}

test "hardware discovery finds the cache line on Linux and macOS, and sizes macOS caches" {
    // Live hardware: what a host must discover. The parsing behind it runs everywhere on fixtures above.
    const discovered = forCpu(0);
    if (comptime builtin.target.os.tag.isDarwin()) {
        if (std.c.getenv("ZPQ_HW_L2_BYTES") == null) try std.testing.expect(l2BytesPerWorker() != 0);
        try std.testing.expect(discovered.l2.bytes != 0);
        try std.testing.expectEqual(Sysctl.int(.{}, "hw.cachelinesize").?, cacheLineBytes());
    }
    // CPUID, sysfs or CTR_EL0 always gives Linux on these architectures a line.
    if (comptime builtin.target.os.tag == .linux and (builtin.target.cpu.arch == .x86_64 or builtin.target.cpu.arch == .aarch64)) {
        try std.testing.expect(process_line != 0);
        try std.testing.expect(std.math.isPowerOfTwo(process_line));
    }
}

/// Independent L2 domains whose L1 sharing agrees: shared cluster caches are not SMT cores.
pub fn independentOwnerWorkers(requested: usize) usize {
    if (test_cpu != null) return requested;
    _ = forCpu(0);
    return if (process_owner_workers == 0) requested else @min(requested, process_owner_workers);
}

fn affinityOwnerWorkers(cpus: []const Cpu, affinity: CpuSet) ?usize {
    var remaining = affinity;
    var count: usize = 0;
    while (remaining.findFirstSet()) |id| {
        if (id >= cpus.len) return null;
        const domain = cpus[id].l2.cpus;
        if (!domain.isSet(id) or !domain.eql(cpus[id].l1d.cpus)) return null;
        const active = domain.intersectWith(affinity);
        var it = active.iterator(.{});
        while (it.next()) |other| {
            if (other >= cpus.len or !domain.eql(cpus[other].l2.cpus) or
                !domain.eql(cpus[other].l1d.cpus)) return null;
        }
        remaining = remaining.differenceWith(active);
        count += 1;
    }
    return if (count == 0) null else count;
}

test "owner workers follow allowed L2 siblings and decline unknown or shared-cluster topology" {
    var cpus: [4]Cpu = @splat(.{});
    const first = parseCpuList("0,1").?;
    const second = parseCpuList("2,3").?;
    const all = parseCpuList("0-3").?;
    for (&cpus, 0..) |*cpu, i| {
        cpu.l1d.cpus = if (i < 2) first else second;
        cpu.l2.cpus = cpu.l1d.cpus;
    }
    try std.testing.expectEqual(@as(?usize, 2), affinityOwnerWorkers(&cpus, all));
    try std.testing.expectEqual(@as(?usize, 2), affinityOwnerWorkers(&cpus, parseCpuList("0,2,3").?));
    try std.testing.expectEqual(@as(?usize, 1), affinityOwnerWorkers(&cpus, first));
    cpus[0].l1d.cpus = .empty;
    try std.testing.expectEqual(null, affinityOwnerWorkers(&cpus, all));
    cpus[0].l1d.cpus = first;
    for (&cpus) |*cpu| cpu.l2.cpus = all;
    try std.testing.expectEqual(null, affinityOwnerWorkers(&cpus, all));
    try std.testing.expectEqual(null, affinityOwnerWorkers(&cpus, .empty));
}
