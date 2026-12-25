//! Huge-page-aligned worker regions, and gated transparent-huge-page advice for the dense lanes.

const std = @import("std");
const builtin = @import("builtin");
const test_skip = @import("../test_skip.zig");
const core_memory = @import("memory.zig");
const blocking = @import("blocking.zig");
const spawn = @import("spawn.zig");

pub const huge_page_size: usize = 2 << 20;

const win = struct {
    extern "kernel32" fn VirtualAlloc(?*anyopaque, usize, u32, u32) callconv(.winapi) ?*anyopaque;
    extern "kernel32" fn VirtualFree(?*anyopaque, usize, u32) callconv(.winapi) std.os.windows.BOOL;

    fn commit(ptr: [*]u8, len: usize) bool {
        if (len == 0) return true;
        const page = std.heap.pageSize();
        const begin = std.mem.alignBackward(usize, @intFromPtr(ptr), page);
        const end = std.mem.alignForward(usize, @intFromPtr(ptr) + len, page);
        return VirtualAlloc(@ptrFromInt(begin), end - begin, 0x1000, 0x04) != null;
    }
};

/// A worker's private bump region: one reserved, 2 MiB-aligned span of address space that blocks are carved from
/// front to back, and released with a single `munmap`. Meant as the child of a
/// scan worker's decode arena and scratch, which allocate a row group's buffers and grow them in place:
///   - a fresh process faults a worker's few MiB in 2 MiB pages instead of 4 KiB ones (hundreds of faults become a
///     handful, and the TLB covers them with a few entries);
///   - the newest block grows and shrinks in place, so an arena node keeps growing instead of chaining new nodes;
///   - teardown is one `munmap` of a few huge-page mappings, not one per block over thousands of 4 KiB entries,
///     which with every scan thread live costs a TLB shootdown on each.
/// Address space is reserved, not committed (MAP_NORESERVE): only touched pages count. A request past the reserve,
/// or a reservation the system refuses, goes to `child`. Not thread-safe: one per worker.
///
/// With a `budget`, what the region may hold resident is drawn from it before it is handed out: the span blocks have
/// reached, in whole huge pages (what THP faults in), and each block spilled to `child`. A draw the budget refuses
/// fails the allocation and sets `refused`. Pages stay charged until `trim` or `deinit` gives them back, as they stay
/// resident until then.
pub const Region = struct {
    child: std.mem.Allocator,
    /// The whole mapping, for `munmap`; empty when the reservation failed.
    mapping: []align(std.heap.page_size_min) u8 = &.{},
    /// The usable span inside `mapping`, 2 MiB-aligned but for `phase`.
    buf: []u8 = &.{},
    /// Where `buf` starts in its first huge page: zero but for the arena of `initPair`, which starts past the
    /// scratch in the huge page the two share. Charges count whole huge pages from that page's start.
    phase: usize = 0,
    end: usize = 0,
    /// Offset of the newest block, the only one that can grow, shrink or be given back.
    last: usize = 0,
    /// How far blocks have reached since the last `trim`: pages past `end` up to here may still be resident.
    touched: usize = 0,
    budget: ?*core_memory.SharedBudget = null,
    /// Drawn from `budget` for `buf`: whole huge pages from its start, never less than `touched` covers.
    charged: usize = 0,
    /// Drawn for blocks spilled to `child`, given back as each is freed.
    spilled: usize = 0,
    /// What the region holds before it draws anything: a worker's first huge page, which the ceiling counts in its
    /// per-worker slack (`memory.zig`) since no worker makes progress on less.
    allowance: usize = 0,
    refused: bool = false,

    pub fn init(child: std.mem.Allocator, reserve: usize) Region {
        return map(child, reserve);
    }

    pub const Pair = struct { scratch: Region, arena: Region };

    /// The scratch's span in a `Pair`: a scan's page buffers are mostly a few hundred KiB.
    pub const pair_scratch_span: usize = 1 << 20;

    /// A scan worker's decode arena and its page scratch, which lives across the arena's rewinds, on one mapping
    /// that `arena` owns: the scratch takes the first `pair_scratch_span` of its first huge page and the arena the
    /// rest, so a small scan faults in and zeroes one huge page per worker, not one each. That first page is the
    /// worker's slack, the allowance of both, counted once: the scratch never draws for its span and the arena draws
    /// from the next page on. A scratch block past its span spills straight to the OS (`page_allocator`), charged by
    /// its length; a buffer that outgrows it is replaced (`DecodeScratch.ensure` allocates the larger one, then frees
    /// the old), and a freed one is unmapped with its charge, not kept resident as a general heap's per-thread caches
    /// may keep it. Deinit both together, the scratch first.
    pub fn initPair(child: std.mem.Allocator, reserve: usize) Pair {
        var arena = map(child, reserve + pair_scratch_span);
        var scratch: Region = .{ .child = std.heap.page_allocator, .allowance = huge_page_size };
        arena.allowance = huge_page_size;
        if (arena.buf.len == 0) return .{ .scratch = scratch, .arena = arena };
        scratch.buf = arena.buf[0..pair_scratch_span];
        arena.buf = arena.buf[pair_scratch_span..];
        arena.phase = pair_scratch_span;
        return .{ .scratch = scratch, .arena = arena };
    }

    fn map(child: std.mem.Allocator, reserve: usize) Region {
        var r: Region = .{ .child = child };
        if (builtin.os.tag == .windows) {
            const len = std.mem.alignForward(usize, reserve, huge_page_size) + huge_page_size;
            const p = win.VirtualAlloc(null, len, 0x2000, 0x04) orelse return r;
            const lo = std.mem.alignForward(usize, @intFromPtr(p), huge_page_size);
            r.mapping = @as([*]align(std.heap.page_size_min) u8, @ptrCast(@alignCast(p)))[0..len];
            r.buf = @as([*]u8, @ptrFromInt(lo))[0 .. len - huge_page_size];
            return r;
        }
        if (builtin.target.os.tag != .linux and !builtin.target.os.tag.isDarwin()) return r;
        const len = std.mem.alignForward(usize, reserve, huge_page_size) + huge_page_size;
        var flags: std.posix.MAP = .{ .TYPE = .PRIVATE, .ANONYMOUS = true };
        if (@hasField(std.posix.MAP, "NORESERVE")) flags.NORESERVE = true;
        const m = std.posix.mmap(null, len, .{ .READ = true, .WRITE = true }, flags, -1, 0) catch return r;
        const lo = std.mem.alignForward(usize, @intFromPtr(m.ptr), huge_page_size);
        r.mapping = m;
        r.buf = @as([*]u8, @ptrFromInt(lo))[0 .. len - huge_page_size];
        return r;
    }

    pub fn deinit(self: *Region) void {
        if (self.mapping.len > 0) {
            if (builtin.os.tag == .windows) {
                _ = win.VirtualFree(self.mapping.ptr, 0, 0x8000);
            } else std.posix.munmap(self.mapping);
        }
        if (self.budget) |b| b.release(self.charged);
        self.* = .{ .child = self.child, .budget = self.budget, .spilled = self.spilled };
    }

    /// Make sure `bytes` of the region are charged, drawing the rest now: the reservation a row group's decode makes
    /// before it allocates. False, holding nothing more, when the budget refuses it. Pages an earlier row group left
    /// charged count, as its arena reuses them.
    pub fn admit(self: *Region, bytes: usize) bool {
        if (self.budget == null or self.buf.len == 0) return true;
        return self.chargeTo(bytes);
    }

    /// Whether a row group's whole decode, by an `estimate` kept on the high side, fits what the region holds and
    /// the budget has free now: checked, not drawn. Drawn, every worker held its overestimate at once and queries
    /// that fit refused. Its blocks draw as they are placed; one refused there slices the row group.
    pub fn fitsRowGroup(self: *const Region, estimate: usize) bool {
        const b = self.budget orelse return true;
        if (self.buf.len == 0) return true;
        const held = self.charged + self.allowance;
        const need = self.phase +| estimate;
        return need <= held or need - held <= b.available();
    }

    /// Give back what `admit` reserved past the pages blocks have reached: at a row-group boundary, where the next
    /// row group's reservation replaces the last one's.
    pub fn settle(self: *Region) void {
        const b = self.budget orelse return;
        const keep = self.hugePagesTo(self.touched) -| self.allowance;
        if (self.charged <= keep) return;
        b.release(self.charged - keep);
        self.charged = keep;
    }

    fn chargeTo(self: *Region, end: usize) bool {
        const b = self.budget orelse return true;
        const want = self.hugePagesTo(end) -| self.allowance;
        if (want <= self.charged) return true;
        if (b.drawExact(want - self.charged) == null) {
            self.refused = true;
            return false;
        }
        self.charged = want;
        return true;
    }

    /// The whole huge pages `buf[0..offset]` lies on (capped at `buf`), in bytes from the start of its first one.
    fn hugePagesTo(self: *const Region, offset: usize) usize {
        return std.mem.alignForward(usize, self.phase + @min(offset, self.buf.len), huge_page_size);
    }

    fn chargeSpill(self: *Region, n: usize) bool {
        const b = self.budget orelse return true;
        if (b.drawExact(n) == null) {
            self.refused = true;
            return false;
        }
        self.spilled += n;
        return true;
    }

    fn releaseSpill(self: *Region, n: usize) void {
        const b = self.budget orelse return;
        b.release(n);
        self.spilled -= n;
    }

    /// Make the whole region free again for the next phase of work, keeping its pages. Everything carved from it
    /// must be dead (an arena over it deinitialised); blocks spilled to `child` are not affected.
    pub fn rewind(self: *Region) void {
        self.end = 0;
        self.last = 0;
    }

    /// Give back the pages past the newest block: what an earlier phase faulted in and no live block holds, for work
    /// that is about to allocate elsewhere rather than reuse them. They read back as zeros.
    pub fn trim(self: *Region) void {
        const page = std.heap.pageSize();
        const lo = std.mem.alignForward(usize, self.end, page);
        if (self.touched > lo) {
            const hi = @min(std.mem.alignForward(usize, self.touched, page), self.buf.len);
            release(@alignCast(self.buf[lo..hi]));
        }
        self.touched = self.end;
        if (self.budget) |b| {
            const keep = @min(self.charged, self.hugePagesTo(self.end) -| self.allowance);
            b.release(self.charged - keep);
            self.charged = keep;
        }
    }

    pub fn allocator(self: *Region) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = regionAlloc,
            .resize = regionResize,
            .remap = regionRemap,
            .free = regionFree,
        } };
    }

    /// Whether `len` bytes at `alignment` fit the reserved span past the newest block: placed there, not spilled.
    pub fn fitsSpan(self: *const Region, len: usize, alignment: std.mem.Alignment) bool {
        if (self.buf.len == 0) return false;
        const base = @intFromPtr(self.buf.ptr);
        const start = alignment.forward(base + self.end) - base;
        return start <= self.buf.len and len <= self.buf.len - start;
    }

    pub fn owns(self: *const Region, memory: []u8) bool {
        const p = @intFromPtr(memory.ptr);
        const base = @intFromPtr(self.buf.ptr);
        return p >= base and p < base + self.buf.len;
    }

    fn isLast(self: *const Region, memory: []u8) bool {
        return @intFromPtr(memory.ptr) == @intFromPtr(self.buf.ptr) + self.last and
            self.last + memory.len == self.end;
    }

    fn regionAlloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const self: *Region = @ptrCast(@alignCast(ctx));
        const base = @intFromPtr(self.buf.ptr);
        const start = alignment.forward(base + self.end) - base;
        if (self.buf.len > 0 and start <= self.buf.len and len <= self.buf.len - start) {
            const old_charge = self.charged;
            if (!self.chargeTo(start + len)) return null;
            if (builtin.os.tag == .windows and !win.commit(self.buf.ptr + start, len)) {
                if (self.budget) |b| b.release(self.charged - old_charge);
                self.charged = old_charge;
                return null;
            }
            self.last = start;
            self.end = start + len;
            self.touched = @max(self.touched, self.end);
            return self.buf.ptr + start;
        }
        if (!self.chargeSpill(len)) return null;
        return self.child.rawAlloc(len, alignment, ret_addr) orelse {
            self.releaseSpill(len);
            return null;
        };
    }

    fn regionResize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
        const self: *Region = @ptrCast(@alignCast(ctx));
        if (!self.owns(memory)) {
            if (new_len > memory.len and !self.chargeSpill(new_len - memory.len)) return false;
            if (!self.child.rawResize(memory, alignment, new_len, ret_addr)) {
                if (new_len > memory.len) self.releaseSpill(new_len - memory.len);
                return false;
            }
            if (new_len < memory.len) self.releaseSpill(memory.len - new_len);
            return true;
        }
        if (self.isLast(memory)) {
            if (new_len > self.buf.len - self.last) return false;
            const old_charge = self.charged;
            if (!self.chargeTo(self.last + new_len)) return false;
            if (builtin.os.tag == .windows and new_len > memory.len and !win.commit(memory.ptr + memory.len, new_len - memory.len)) {
                if (self.budget) |b| b.release(self.charged - old_charge);
                self.charged = old_charge;
                return false;
            }
            self.end = self.last + new_len;
            self.touched = @max(self.touched, self.end);
            return true;
        }
        return new_len <= memory.len;
    }

    fn regionRemap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        const self: *Region = @ptrCast(@alignCast(ctx));
        if (!self.owns(memory)) {
            if (new_len > memory.len and !self.chargeSpill(new_len - memory.len)) return null;
            const p = self.child.rawRemap(memory, alignment, new_len, ret_addr) orelse {
                if (new_len > memory.len) self.releaseSpill(new_len - memory.len);
                return null;
            };
            if (new_len < memory.len) self.releaseSpill(memory.len - new_len);
            return p;
        }
        return if (regionResize(ctx, memory, alignment, new_len, ret_addr)) memory.ptr else null;
    }

    fn regionFree(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        const self: *Region = @ptrCast(@alignCast(ctx));
        if (!self.owns(memory)) {
            self.child.rawFree(memory, alignment, ret_addr);
            self.releaseSpill(memory.len);
            return;
        }
        if (self.isLast(memory)) self.end = self.last;
    }
};

/// Scan workers' region pairs kept across queries. A query takes its workers' pairs here (`takePair`) and hands
/// them back when it is done (`retirePair`): the next query reuses the reserved mappings and whatever pages the kernel
/// has not yet reclaimed, instead of mapping, faulting and zeroing fresh ones and unmapping them serially at the end.
/// A retired pair holds no charge on any ledger. It keeps its first `retained_span` as it is (resident, ready for the
/// next small query without a fault or a system call) and gives back what lies past it at once: lazily freed pages
/// would stay resident until memory pressure and inflate the peak of whatever the query allocates next. At most one
/// pair per CPU is kept, so idle workers hold at most `retained_span` per CPU; `drainPairs` unmaps them.
pub const retained_span: usize = 4 * huge_page_size;

pub const pair_cache = struct {
    var lock: std.Io.Mutex = .init;
    var pairs: [256]Region.Pair = undefined;
    var len: usize = 0;
    var cap: usize = 0;
    var owner_pid: if (builtin.os.tag == .windows) u32 else std.posix.pid_t = 0;

    fn capacity() usize {
        if (cap == 0) cap = @min(pairs.len, std.Thread.getCpuCount() catch 64);
        return cap;
    }
};

/// A worker's arena and scratch on `reserve` bytes: a retired pair of that size when one is kept, else fresh.
pub fn takePair(child: std.mem.Allocator, reserve: usize) Region.Pair {
    {
        pair_cache.lock.lockUncancelable(blocking.io);
        defer pair_cache.lock.unlock(blocking.io);
        if (pair_cache.owner_pid != currentPid()) {
            // A forked child shares nothing it may reuse safely with the parent's bookkeeping: start empty.
            pair_cache.len = 0;
            pair_cache.owner_pid = currentPid();
        }
        // initPair's arena span for `reserve`: the mapping rounded to huge pages, less the scratch's span.
        const span = std.mem.alignForward(usize, reserve + Region.pair_scratch_span, huge_page_size) -
            Region.pair_scratch_span;
        var i = pair_cache.len;
        while (i > 0) {
            i -= 1;
            const p = pair_cache.pairs[i];
            if (p.arena.buf.len != span) continue;
            pair_cache.pairs[i] = pair_cache.pairs[pair_cache.len - 1];
            pair_cache.len -= 1;
            var pair = p;
            pair.arena.child = child;
            return pair;
        }
    }
    return Region.initPair(child, reserve);
}

/// Hand a pair back once nothing carved from it is live: its charges return to their ledger, and it is kept for the
/// next query or, past the cache's capacity, unmapped.
pub fn retirePair(pair: *Region.Pair) void {
    const arena = &pair.arena;
    // The scratch's span lies in the arena's mapping; only its spills and their charges are its own.
    const scratch_buf = pair.scratch.buf;
    pair.scratch.deinit();
    if (arena.mapping.len == 0 or arena.spilled != 0 or pair.scratch.spilled != 0) {
        arena.deinit();
        return;
    }
    if (arena.budget) |b| b.release(arena.charged);
    // Keep the first pages as they are; give back what the query touched past them.
    const first = retained_span - arena.phase;
    if (arena.touched > first) {
        const page = std.heap.pageSize();
        const hi = @min(std.mem.alignForward(usize, arena.touched, page), arena.buf.len);
        release(@alignCast(arena.buf[first..hi]));
    }
    const kept: Region.Pair = .{
        .scratch = .{ .child = std.heap.page_allocator, .allowance = huge_page_size, .buf = scratch_buf },
        .arena = .{
            .child = arena.child,
            .mapping = arena.mapping,
            .buf = arena.buf,
            .phase = arena.phase,
            .allowance = arena.allowance,
        },
    };
    pair_cache.lock.lockUncancelable(blocking.io);
    const fits = pair_cache.owner_pid == currentPid() and pair_cache.len < pair_cache.capacity();
    if (fits) {
        pair_cache.pairs[pair_cache.len] = kept;
        pair_cache.len += 1;
    }
    pair_cache.lock.unlock(blocking.io);
    if (!fits) {
        if (builtin.os.tag == .windows) {
            _ = win.VirtualFree(arena.mapping.ptr, 0, 0x8000);
        } else std.posix.munmap(arena.mapping);
    }
    pair.* = .{ .scratch = .{ .child = std.heap.page_allocator }, .arena = .{ .child = arena.child } };
}

/// Unmap every kept pair (an embedding context's close).
pub fn drainPairs() void {
    pair_cache.lock.lockUncancelable(blocking.io);
    defer pair_cache.lock.unlock(blocking.io);
    if (pair_cache.owner_pid == currentPid()) {
        for (pair_cache.pairs[0..pair_cache.len]) |p| {
            if (builtin.os.tag == .windows) {
                _ = win.VirtualFree(p.arena.mapping.ptr, 0, 0x8000);
            } else std.posix.munmap(p.arena.mapping);
        }
    }
    pair_cache.len = 0;
}

fn currentPid() if (builtin.os.tag == .windows) u32 else std.posix.pid_t {
    if (builtin.target.os.tag == .windows) return std.os.windows.GetCurrentProcessId();
    return if (builtin.target.os.tag == .linux) std.os.linux.getpid() else std.c.getpid();
}

/// Drop `span`'s pages now. Linux keeps the mapping; Darwin's MADV_DONTNEED may keep the
/// pages resident, so the span is mapped afresh in place (a failed remap leaves them until `deinit`).
fn release(span: []align(std.heap.page_size_min) u8) void {
    if (builtin.target.os.tag == .windows) {
        if (span.len > 0) {
            // MEM_RESET keeps the pages accessible but does not promise zeroes; make their old contents zero first.
            @memset(span, 0);
            _ = win.VirtualAlloc(span.ptr, span.len, 0x80000, 0x04);
        }
    } else if (builtin.target.os.tag == .linux) {
        _ = std.os.linux.madvise(span.ptr, span.len, std.os.linux.MADV.DONTNEED);
    } else if (builtin.target.os.tag.isDarwin()) {
        var flags: std.posix.MAP = .{ .TYPE = .PRIVATE, .ANONYMOUS = true, .FIXED = true };
        if (@hasField(std.posix.MAP, "NORESERVE")) flags.NORESERVE = true;
        _ = std.posix.mmap(span.ptr, span.len, .{ .READ = true, .WRITE = true }, flags, -1, 0) catch {};
    }
}

fn policyFile(path: [:0]const u8, buf: []u8) ?[]const u8 {
    const fd = std.posix.openat(std.posix.AT.FDCWD, path, .{ .ACCMODE = .RDONLY, .CLOEXEC = true }, 0) catch
        return null;
    defer _ = std.posix.system.close(fd);
    const n = std.posix.read(fd, buf) catch return null;
    return if (n == buf.len) null else buf[0..n];
}

/// Whether to advise blocks totalling `bytes` for huge pages: the host's THP policy, and free huge blocks that cover
/// them, sampled now. A host without them compacts synchronously on the first touches (374 stalls and 1.85 s of
/// system time in one measured run). ZPQ_HUGEPAGE=on/off overrides the decision for experiments.
pub fn worthAdvising(bytes: u64) bool {
    if (builtin.target.os.tag != .linux) return false;
    if (std.c.getenv("ZPQ_HUGEPAGE")) |raw| {
        const value = std.mem.span(raw);
        if (std.mem.eql(u8, value, "on")) return true;
        if (std.mem.eql(u8, value, "off")) return false;
    }
    var mode_buf: [512]u8 = undefined;
    const modes = policyFile("/sys/kernel/mm/transparent_hugepage/defrag", &mode_buf) orelse return false;
    const start = (std.mem.indexOfScalar(u8, modes, '[') orelse return false) + 1;
    const end = std.mem.indexOfScalarPos(u8, modes, start, ']') orelse return false;
    var buddy_buf: [16 << 10]u8 = undefined;
    const buddy = policyFile("/proc/buddyinfo", &buddy_buf) orelse return false;
    return adviceFor(modes[start..end], buddy, bytes);
}

/// `needed` bytes of free huge-capable blocks are enough to back the advised blocks without compacting.
fn adviceFor(mode: []const u8, buddy: []const u8, needed: u64) bool {
    return adviceForZones(mode, buddy, needed, builtin.target.cpu.arch == .x86_64);
}

fn adviceForZones(mode: []const u8, buddy: []const u8, needed: u64, skip_dma: bool) bool {
    if (std.mem.eql(u8, mode, "defer") or std.mem.eql(u8, mode, "never")) return true;
    // defer+madvise still compacts synchronously for MADV_HUGEPAGE regions (Linux transhuge documentation).
    if (!std.mem.eql(u8, mode, "always") and !std.mem.eql(u8, mode, "madvise") and
        !std.mem.eql(u8, mode, "defer+madvise")) return false;
    var free: u64 = 0;
    var lines = std.mem.tokenizeScalar(u8, buddy, '\n');
    while (lines.next()) |line| {
        var words = std.mem.tokenizeAny(u8, line, " \t");
        for (0..3) |_| _ = words.next() orelse return false;
        const zone = words.next() orelse return false;
        // On x86_64, Linux's 16 MiB DMA zone holds low-memory reserves back from ordinary user allocations.
        // On arm64, zone DMA can back ordinary RAM, so skip only exact zone "DMA" on x86_64.
        const usable = !(skip_dma and std.mem.eql(u8, zone, "DMA"));
        var bytes: u64 = std.heap.pageSize();
        while (words.next()) |word| {
            const count = std.fmt.parseInt(u64, word, 10) catch return false;
            if (usable and bytes >= huge_page_size) free +|= count *| bytes;
            bytes *|= 2;
        }
    }
    return free >= needed;
}

/// Ask for huge pages for `block`, if a whole one fits into it. All of its pages get the same advice, though the system
/// uses huge pages only for the 2 MiB-aligned interior: advice for a part would split the block's mapping, and
/// `mremap`, which makes a block longer, takes only one mapping (EFAULT, which the standard library calls unreachable).
pub fn adviseBlock(block: []u8) void {
    if (builtin.target.os.tag != .linux) return;
    const from = @intFromPtr(block.ptr);
    const to = from + block.len;
    if (std.mem.alignBackward(usize, to, huge_page_size) <= std.mem.alignForward(usize, from, huge_page_size)) return;
    const lo = std.mem.alignBackward(usize, from, std.heap.pageSize());
    const hi = std.mem.alignForward(usize, to, std.heap.pageSize());
    // Failure (EINVAL without CONFIG_TRANSPARENT_HUGEPAGE, ENOMEM on odd ranges) just leaves 4 KiB pages.
    _ = std.os.linux.madvise(@ptrFromInt(lo), hi - lo, std.os.linux.MADV.HUGEPAGE);
}

/// Gives back the pages of blocks that are about to be freed. `munmap` zaps a block's pages under the address space's
/// write lock, so workers' blocks unmapped one after another on one thread cost 40 ms for 16 x 32 MB. MADV_DONTNEED over
/// disjoint ranges takes the read lock and runs on all the pool's threads, leaving empty blocks to unmap
/// (`local_fs.releaseLeft` does the same for mappings). `T.blocks` names an owner's blocks; one with less than a huge
/// page in all is not worth a dispatch. Linux only: Darwin's MADV_DONTNEED may keep the pages.
pub fn giveBack(comptime T: type, owners: []const T) void {
    if (comptime builtin.os.tag != .linux) return;
    const Task = struct {
        owner: *const T,

        fn run(t: *@This()) void {
            for (t.owner.blocks()) |b| {
                const lo = std.mem.alignForward(usize, @intFromPtr(b.ptr), std.heap.pageSize());
                const hi = std.mem.alignBackward(usize, @intFromPtr(b.ptr) + b.len, std.heap.pageSize());
                if (hi > lo) _ = std.os.linux.madvise(@ptrFromInt(lo), hi - lo, std.os.linux.MADV.DONTNEED);
            }
        }
    };
    var tasks: [64]Task = undefined;
    var n: usize = 0;
    for (owners) |*o| {
        var bytes: usize = 0;
        for (o.blocks()) |b| bytes += b.len;
        if (bytes < huge_page_size or n == tasks.len) continue;
        tasks[n] = .{ .owner = o };
        n += 1;
    }
    if (n > 1) _ = spawn.runTree(Task, tasks[0..n], .{ .stack_size = 1 << 20 }, Task.run);
}

test "Region carves blocks in order, grows the newest in place, and spills past its reserve to the child" {
    var region = Region.init(std.testing.allocator, 4 * huge_page_size);
    defer region.deinit();
    const a = region.allocator();
    if (region.buf.len == 0) return error.SkipZigTest;
    try std.testing.expect(std.mem.isAligned(@intFromPtr(region.buf.ptr), huge_page_size));

    const x = try a.alloc(u8, 100);
    const y = try a.alignedAlloc(u64, .@"64", 10);
    try std.testing.expect(std.mem.isAligned(@intFromPtr(y.ptr), 64));
    try std.testing.expect(@intFromPtr(y.ptr) > @intFromPtr(x.ptr));
    // Only the newest block grows in place; an older one can only shrink.
    try std.testing.expect(a.resize(y, 1000));
    try std.testing.expect(!a.resize(x, 200));
    try std.testing.expect(a.resize(x, 50));
    // Freeing the newest block hands its space back to the next allocation.
    const y_ptr = @intFromPtr(y.ptr);
    a.free(y.ptr[0..1000]);
    const z = try a.alignedAlloc(u64, .@"64", 4);
    try std.testing.expectEqual(y_ptr, @intFromPtr(z.ptr));

    // Past the reserve: the child (testing.allocator would report a leak if it were not freed through the region).
    const big = try a.alloc(u8, 5 * huge_page_size);
    try std.testing.expect(!region.owns(big));
    big[big.len - 1] = 1;
    a.free(big);

    // A rewind makes the region's pages reusable from the start.
    region.rewind();
    const again = try a.alloc(u8, 10);
    try std.testing.expectEqual(@intFromPtr(region.buf.ptr), @intFromPtr(again.ptr));

    // An arena over it grows one node in place rather than chaining new ones.
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    for (0..64) |_| _ = try arena.allocator().alloc(u8, 32 * 1024);
    try std.testing.expect(region.end > 64 * 32 * 1024);
}

test "Region.trim hands back the pages past the newest block that an earlier phase touched" {
    var region = Region.init(std.testing.allocator, 4 * huge_page_size);
    defer region.deinit();
    if (region.buf.len == 0) return error.SkipZigTest;
    const a = region.allocator();
    const big = try a.alloc(u8, 3 * huge_page_size);
    @memset(big, 0xa5);
    region.rewind();
    const small = try a.alloc(u8, 100);
    @memset(small, 1);
    try std.testing.expectEqual(3 * huge_page_size, region.touched);
    region.trim();
    try std.testing.expectEqual(region.end, region.touched);
    const page = std.heap.pageSize();
    // Nothing past the newest block is resident any more (Linux reports residency per page through mincore).
    if (builtin.target.os.tag == .linux) {
        const span = big[huge_page_size..][0..huge_page_size];
        var vec: [huge_page_size / 4096]u8 = undefined;
        const rc = std.os.linux.syscall3(.mincore, @intFromPtr(span.ptr), span.len, @intFromPtr(&vec));
        try std.testing.expectEqual(@as(usize, 0), rc);
        for (vec[0 .. span.len / page]) |v| try std.testing.expectEqual(@as(u8, 0), v & 1);
    }
    // Every byte there reads back as a fresh zero page; the live block keeps its bytes.
    const past = big[std.mem.alignForward(usize, small.len, page)..];
    for ([_]usize{ 0, 12345, huge_page_size, past.len - 1 }) |i| try std.testing.expectEqual(@as(u8, 0), past[i]);
    try std.testing.expectEqual(@as(u8, 1), small[99]);
    // The region still allocates over the trimmed span.
    region.rewind();
    const again = try a.alloc(u8, 2 * huge_page_size);
    @memset(again, 3);
    try std.testing.expectEqual(@as(u8, 3), again[again.len - 1]);
}

test "Region with a budget charges whole huge pages as blocks reach them, refuses past it, and gives them back" {
    var budget: core_memory.SharedBudget = .{ .limit = 3 * huge_page_size };
    var region = Region.init(std.testing.allocator, 8 * huge_page_size);
    region.budget = &budget;
    if (region.buf.len == 0) {
        region.deinit();
        return error.SkipZigTest;
    }
    const a = region.allocator();
    const x = try a.alloc(u8, 100);
    try std.testing.expectEqual(huge_page_size, budget.used.load(.monotonic));
    // The newest block grows in place across a huge-page boundary only as far as the budget lets it.
    var y = try a.alloc(u8, huge_page_size);
    try std.testing.expectEqual(2 * huge_page_size, budget.used.load(.monotonic));
    try std.testing.expect(!a.resize(y, 4 * huge_page_size));
    try std.testing.expect(region.refused);
    try std.testing.expectEqual(2 * huge_page_size, budget.used.load(.monotonic));
    try std.testing.expect(a.resize(y, huge_page_size + 4096));
    y = y.ptr[0 .. huge_page_size + 4096];
    try std.testing.expectError(error.OutOfMemory, a.alloc(u8, 2 * huge_page_size));
    // `admit` reserves ahead, and pages already charged count toward it.
    region.refused = false;
    try std.testing.expect(region.admit(2 * huge_page_size));
    try std.testing.expect(region.admit(3 * huge_page_size));
    try std.testing.expectEqual(3 * huge_page_size, budget.used.load(.monotonic));
    try std.testing.expect(!region.admit(4 * huge_page_size));
    // `settle` gives back what the reservation held past the pages blocks reached.
    region.settle();
    try std.testing.expectEqual(2 * huge_page_size, budget.used.load(.monotonic));
    try std.testing.expect(region.admit(3 * huge_page_size));
    // A rewind keeps the pages and their charge; a trim gives back what lies past the newest block.
    a.free(y);
    _ = x;
    region.rewind();
    try std.testing.expectEqual(3 * huge_page_size, budget.used.load(.monotonic));
    region.trim();
    try std.testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    // A block past the reserve spills to the child, charged by its length.
    budget.limit = 16 * huge_page_size;
    const big = try a.alloc(u8, 9 * huge_page_size);
    try std.testing.expectEqual(9 * huge_page_size, budget.used.load(.monotonic));
    a.free(big);
    try std.testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    _ = try a.alloc(u8, 10);
    region.deinit();
    try std.testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
}

test "two regions' row-group fit checks can both pass; their draws still hold the shared limit" {
    var budget: core_memory.SharedBudget = .{ .limit = 2 * huge_page_size };
    var a = Region.init(std.testing.allocator, 8 * huge_page_size);
    defer a.deinit();
    var b = Region.init(std.testing.allocator, 8 * huge_page_size);
    defer b.deinit();
    if (a.buf.len == 0 or b.buf.len == 0) return error.SkipZigTest;
    a.budget = &budget;
    b.budget = &budget;
    try std.testing.expect(a.fitsRowGroup(2 * huge_page_size));
    try std.testing.expect(b.fitsRowGroup(2 * huge_page_size));
    @memset(try a.allocator().alloc(u8, 2 * huge_page_size), 1);
    try std.testing.expectError(error.OutOfMemory, b.allocator().alloc(u8, huge_page_size));
    try std.testing.expect(b.refused);
    try std.testing.expectEqual(budget.limit, budget.used.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 0), b.end);
}

/// Resident bytes in this owned range. A containing smaps VMA can include neighbouring retained mappings.
fn rssForTest(addr: usize, len: usize) !usize {
    const page = std.heap.pageSize();
    std.debug.assert(std.mem.isAligned(addr, page) and len % page == 0);
    var vec: [512]u8 = undefined;
    var offset: usize = 0;
    var resident: usize = 0;
    while (offset < len) {
        const bytes = @min(len - offset, vec.len * page);
        const rc = std.os.linux.mincore(@ptrFromInt(addr + offset), bytes, &vec);
        if (std.os.linux.errno(rc) != .SUCCESS) return error.ReadFailed;
        for (vec[0 .. bytes / page]) |v| resident += v & 1;
        offset += bytes;
    }
    return resident * page;
}

test "RSS range excludes resident neighbours in the same VMA" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "smaps RSS ranges");
    const page = std.heap.pageSize();
    const flags: std.posix.MAP = .{ .TYPE = .PRIVATE, .ANONYMOUS = true };
    const mapping = try std.posix.mmap(null, 4 * page, .{ .READ = true, .WRITE = true }, flags, -1, 0);
    defer std.posix.munmap(mapping);
    // Keep exact base-page residency even on hosts with always-on transparent huge pages.
    const rc = std.os.linux.madvise(mapping.ptr, mapping.len, std.os.linux.MADV.NOHUGEPAGE);
    try std.testing.expectEqual(std.os.linux.E.SUCCESS, std.os.linux.errno(rc));
    @memset(mapping[0..page], 1);
    @memset(mapping[2 * page ..], 2);
    const base = @intFromPtr(mapping.ptr);
    try std.testing.expectEqual(page, try rssForTest(base, 2 * page));
    try std.testing.expectEqual(@as(usize, 0), try rssForTest(base + page, page));
    try std.testing.expectEqual(2 * page, try rssForTest(base + 2 * page, 2 * page));
    try std.testing.expectEqual(3 * page, try rssForTest(base, mapping.len));
}

test "a worker's pair of regions shares its first huge page, counted once, and holds no more than it draws past it" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "huge-page region pairs");
    const huge = huge_page_size;
    const span = Region.pair_scratch_span;
    var budget: core_memory.SharedBudget = .{ .limit = 32 * huge };
    var pair = Region.initPair(std.testing.allocator, 8 * huge);
    const scratch = &pair.scratch;
    const arena = &pair.arena;
    defer {
        scratch.deinit();
        arena.deinit();
    }
    if (arena.buf.len == 0) return error.SkipZigTest;
    scratch.budget = &budget;
    arena.budget = &budget;
    const base = @intFromPtr(scratch.buf.ptr);
    // The scratch's span, then the arena, in one mapping the arena owns, starting on a huge page.
    try std.testing.expect(std.mem.isAligned(base, huge));
    try std.testing.expectEqual(span, scratch.buf.len);
    try std.testing.expectEqual(base + span, @intFromPtr(arena.buf.ptr));
    try std.testing.expect(arena.buf.len >= 8 * huge);
    try std.testing.expectEqual(@as(usize, 0), scratch.mapping.len);
    // Both on the shared first huge page draw nothing: it is the worker's slack.
    const s = try scratch.allocator().alloc(u8, 300 << 10);
    @memset(s, 1);
    @memset(try arena.allocator().alloc(u8, 200 << 10), 2);
    try std.testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    // The arena draws from the next huge page on, before its block is handed out.
    const a = try arena.allocator().alloc(u8, huge);
    try std.testing.expectEqual(huge, budget.used.load(.monotonic));
    @memset(a, 3);
    try std.testing.expectEqual(@as(u8, 1), s[s.len - 1]);
    // Past its span the scratch spills, charged by length; freed, given back.
    const big = try scratch.allocator().alloc(u8, span);
    try std.testing.expect(!scratch.owns(big) and !arena.owns(big));
    try std.testing.expectEqual(huge + span, budget.used.load(.monotonic));
    scratch.allocator().free(big);
    // Resident: never more than drawn plus the one slack page (whole huge pages where THP backs them).
    const resident = try rssForTest(base, scratch.buf.len + arena.buf.len);
    try std.testing.expect(resident <= arena.charged + scratch.charged + huge);
    // A budget that refuses the arena's next page refuses the block; what it holds stays.
    budget.limit = budget.used.load(.monotonic);
    try std.testing.expectError(error.OutOfMemory, arena.allocator().alloc(u8, 2 * huge));
    try std.testing.expect(arena.refused);
    // Rewound and trimmed, the arena gives back all it drew; the scratch keeps its bytes.
    arena.rewind();
    arena.trim();
    try std.testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    try std.testing.expectEqual(@as(u8, 1), s[0]);
    try std.testing.expect(arena.fitsRowGroup(huge - span));
    budget.limit = 0;
    try std.testing.expect(!arena.fitsRowGroup(huge));
}

test "a pair's scratch block that its child refuses past the span holds no charge, and the pair still serves" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    var budget: core_memory.SharedBudget = .{ .limit = 32 * huge_page_size };
    var pair = Region.initPair(std.testing.allocator, 4 * huge_page_size);
    pair.scratch.child = failing.allocator();
    defer {
        pair.scratch.deinit();
        pair.arena.deinit();
    }
    if (pair.arena.buf.len == 0) return error.SkipZigTest;
    pair.scratch.budget = &budget;
    pair.arena.budget = &budget;
    try std.testing.expectError(error.OutOfMemory, pair.scratch.allocator().alloc(u8, 2 * Region.pair_scratch_span));
    try std.testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 0), pair.scratch.spilled);
    @memset(try pair.scratch.allocator().alloc(u8, 4096), 1);
    @memset(try pair.arena.allocator().alloc(u8, 4096), 2);
}

test "THP advice avoids synchronous compaction without enough free huge blocks" {
    // buddyinfo counts free blocks of 2^order base pages, so the order of a huge page follows the page size: 9 with
    // 4 KiB pages, 7 with 16 KiB ones.
    const Buddy = struct {
        fn line(buf: []u8, orders: [11]u64) ![]const u8 {
            var w: std.Io.Writer = .fixed(buf);
            try w.writeAll("Node 0, zone Normal");
            for (orders) |count| try w.print(" {d}", .{count});
            try w.writeAll("\n");
            return w.buffered();
        }
    };
    const huge_order = std.math.log2_int(usize, huge_page_size / std.heap.pageSize());
    var orders: [11]u64 = @splat(0);
    orders[0] = 1000;
    orders[huge_order] = 1;
    orders[huge_order + 1] = 1;
    var scarce_buf: [128]u8 = undefined;
    const scarce = try Buddy.line(&scarce_buf, orders);
    orders = @splat(0);
    orders[huge_order] = 4096;
    var plenty_buf: [128]u8 = undefined;
    const plenty = try Buddy.line(&plenty_buf, orders);
    for ([_][]const u8{ "always", "madvise", "defer+madvise" }) |mode| {
        try std.testing.expect(!adviceFor(mode, scarce, 8 << 30));
        try std.testing.expect(adviceFor(mode, plenty, 8 << 30));
        try std.testing.expect(!adviceFor(mode, plenty, 9 << 30));
        try std.testing.expect(!adviceFor(mode, "bad input", 8 << 30));
    }
    for ([_][]const u8{ "defer", "never" }) |mode| try std.testing.expect(adviceFor(mode, scarce, 8 << 30));
    try std.testing.expect(!adviceFor("unknown", plenty, 8 << 30));
}

test "THP advice ignores x86_64 zone DMA free blocks" {
    const Buddy = struct {
        fn writeLine(w: *std.Io.Writer, zone: []const u8, orders: [11]u64) !void {
            try w.print("Node 0, zone {s}", .{zone});
            for (orders) |count| try w.print(" {d}", .{count});
            try w.writeAll("\n");
        }
    };
    const huge_order = std.math.log2_int(usize, huge_page_size / std.heap.pageSize());
    var empty: [11]u64 = @splat(0);
    empty[0] = 100;
    var ten_mb: [11]u64 = @splat(0);
    ten_mb[huge_order] = 1;
    ten_mb[huge_order + 1] = 2; // 2 MiB + 2 * 4 MiB = 10 MiB

    var dma_only_buf: [256]u8 = undefined;
    var w1: std.Io.Writer = .fixed(&dma_only_buf);
    try Buddy.writeLine(&w1, "DMA", ten_mb);
    try Buddy.writeLine(&w1, "Normal", empty);
    const dma_only = w1.buffered();

    var dma_and_normal_buf: [256]u8 = undefined;
    var w2: std.Io.Writer = .fixed(&dma_and_normal_buf);
    try Buddy.writeLine(&w2, "DMA", ten_mb);
    try Buddy.writeLine(&w2, "Normal", ten_mb);
    const dma_and_normal = w2.buffered();

    var dma32_buf: [256]u8 = undefined;
    var w3: std.Io.Writer = .fixed(&dma32_buf);
    try Buddy.writeLine(&w3, "DMA", empty);
    try Buddy.writeLine(&w3, "DMA32", ten_mb);
    try Buddy.writeLine(&w3, "Normal", empty);
    const dma32_only = w3.buffered();

    for ([_][]const u8{ "always", "madvise", "defer+madvise" }) |mode| {
        try std.testing.expect(!adviceForZones(mode, dma_only, 9 << 20, true));
        try std.testing.expect(adviceForZones(mode, dma_only, 9 << 20, false));
        try std.testing.expectEqual(builtin.target.cpu.arch != .x86_64, adviceFor(mode, dma_only, 9 << 20));
        try std.testing.expect(adviceForZones(mode, dma_and_normal, 10 << 20, true));
        try std.testing.expect(!adviceForZones(mode, dma_and_normal, 12 << 20, true));
        try std.testing.expect(adviceForZones(mode, dma32_only, 10 << 20, true));
        try std.testing.expect(!adviceForZones(mode, "Node 0, zone DMA bad\n", 1 << 20, true));
    }
}

test "a block advised for huge pages can still get longer" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "mremap page growth");
    var budget: core_memory.SharedBudget = .{ .limit = 1 << 30 };
    var charged: core_memory.Charged = .{ .child = std.testing.allocator, .budget = &budget, .maps_large = true };
    // The system often begins a block this large at a 2 MiB boundary, so it's the end that no huge page covers.
    for ([_]std.mem.Allocator{ std.heap.page_allocator, charged.allocator() }) |a| for ([_]usize{ 100, std.heap.pageSize(), (1 << 20) + 5, huge_page_size - 1 }) |more| {
        const block = try a.alloc(u8, 4 * huge_page_size + more);
        block[0] = 1;
        block[block.len - 1] = 2;
        adviseBlock(block);
        const longer = a.remap(block, 2 * block.len) orelse {
            a.free(block);
            return error.TestUnexpectedResult;
        };
        defer a.free(longer);
        try std.testing.expectEqual(1, longer[0]);
        try std.testing.expectEqual(2, longer[block.len - 1]);
    };
    try std.testing.expectEqual(0, budget.used.load(.monotonic));
}

test "retired pairs return every charge and serve the next take on the same mapping" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "huge-page region pairs");
    drainPairs();
    defer drainPairs();
    var budget: core_memory.SharedBudget = .{ .limit = 64 * huge_page_size };
    var pair = takePair(std.testing.allocator, 8 * huge_page_size);
    if (pair.arena.mapping.len == 0) return error.SkipZigTest;
    pair.arena.budget = &budget;
    pair.scratch.budget = &budget;
    const mapping = pair.arena.mapping.ptr;
    {
        var a = pair.arena.allocator();
        const block = try a.alloc(u8, 3 * huge_page_size);
        @memset(block, 7);
        const spill = try pair.scratch.allocator().alloc(u8, Region.pair_scratch_span * 2);
        pair.scratch.allocator().free(spill);
        a.free(block);
    }
    try std.testing.expect(budget.used.load(.monotonic) > 0);
    pair.arena.rewind();
    retirePair(&pair);
    try std.testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    var next = takePair(std.testing.allocator, 8 * huge_page_size);
    try std.testing.expectEqual(mapping, next.arena.mapping.ptr);
    try std.testing.expectEqual(@as(usize, 0), next.arena.charged + next.arena.touched + next.arena.end);
    try std.testing.expectEqual(Region.pair_scratch_span, next.scratch.buf.len);
    try std.testing.expectEqual(
        @intFromPtr(next.scratch.buf.ptr) + Region.pair_scratch_span,
        @intFromPtr(next.arena.buf.ptr),
    );
    next.arena.budget = &budget;
    next.scratch.budget = &budget;
    const retained_scratch = try next.scratch.allocator().alloc(u8, 300 << 10);
    try std.testing.expect(next.scratch.owns(retained_scratch));
    try std.testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    next.scratch.allocator().free(retained_scratch);
    const again = try next.arena.allocator().alloc(u8, huge_page_size * 2);
    @memset(again, 1);
    next.arena.allocator().free(again);
    next.arena.rewind();
    retirePair(&next);
    try std.testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    // A different reserve never takes a kept pair of another size.
    var other = takePair(std.testing.allocator, 16 * huge_page_size);
    try std.testing.expect(other.arena.mapping.ptr != mapping);
    retirePair(&other);
}

test "a pair whose arena still holds spilled blocks is unmapped, not kept" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "huge-page region pairs");
    drainPairs();
    defer drainPairs();
    var pair = takePair(std.testing.allocator, 2 * huge_page_size);
    if (pair.arena.mapping.len == 0) return error.SkipZigTest;
    pair.arena.spilled = 1;
    retirePair(&pair);
    try std.testing.expectEqual(@as(usize, 0), pair_cache.len);
}
