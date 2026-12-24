//! A query's memory ceiling (`--max-memory`) and the ways memory is drawn from it.
//!
//! One `SharedBudget` per query is the ledger: group tables, decode arenas, merges and the answer all draw from it
//! before they allocate, so what a query holds at once stays under the one limit, whatever `-j` is. Fixed costs the
//! ledger does not see are the slack the ceiling documents: the binary, thread stacks, the input's mapping, allocator
//! bookkeeping, each scan worker's first huge page of decode memory, the first `finalize_allowance` bytes a GROUP BY's
//! merge and answer hold beside its tables, and `lean_decode` bytes for one decode: a refusal chain's last scan
//! (`scan.narrowed`), or a write's row group sliced on its writer (past the write's limit while its producers are
//! idle, else on a ledger of its own).
//!
//! Sliced page and survivor scratch stays with the worker. At the end of each row group it is trimmed to at most
//! one eighth of the ledger that scratch is charged to (`retainedCarry` of that ledger's `limit`). The next group
//! can draw the other seven eighths. A group that still does not fit is refused. Nothing drops that scratch and
//! retries underneath a live reader or a survivor mask.

const std = @import("std");
const builtin = @import("builtin");
const test_skip = @import("../test_skip.zig");
const ledger = @import("ledger.zig");
pub const SharedBudget = ledger.SharedBudget;
pub const Charged = ledger.Charged;

/// What a GROUP BY's merge and answer may hold past the ledger's limit once the scan is done: a small answer never
/// refuses a query whose tables fit.
pub const finalize_allowance: usize = 16 << 20;

/// The ledger a refusal chain's last scan decodes on, one worker's, beside the query's.
pub const lean_decode: usize = 32 << 20;

/// Bytes of sliced scratch a row group may leave behind: one eighth of `allowance`, the `limit` of the ledger that
/// scratch is charged to. The next group can draw the other seven eighths. One that still does not fit is refused.
pub fn retainedCarry(allowance: usize) usize {
    return allowance / 8;
}

/// Whether the C heap is glibc's, the only one with `malloc_trim` and `mallopt`: decided at compile time from the
/// target, so a build without them (musl, macOS, Windows, no libc) never references them. A weak extern's null check
/// decided it at run time before, and under static musl it did not hold: the call jumped to address 0, and every query
/// of the release CLI and the Lambda crashed on start.
const glibc_heap = hasGlibcHeap(builtin.target.os.tag, builtin.target.abi, builtin.link_libc);

fn hasGlibcHeap(os: std.Target.Os.Tag, abi: std.Target.Abi, link_libc: bool) bool {
    return link_libc and os == .linux and abi.isGnu();
}

extern "c" fn malloc_trim(pad: usize) c_int;
extern "c" fn mallopt(param: c_int, value: c_int) c_int;

/// Reclaim freed heap pages between retries before the ledger lends their credit to the next attempt.
pub fn trimHeap() void {
    if (comptime use_mimalloc) {
        mi_collect(true);
        mi_arenas_purge();
        return;
    }
    if (comptime !glibc_heap) return;
    _ = malloc_trim(0);
}

/// Keep the C heap from holding blocks of 1 MiB and more once they are freed: glibc raises its mmap threshold as large
/// blocks come and go (up to 32 MiB), after which a freed growth buffer stays resident in a thread's arena, held but
/// charged to nothing. Fixed, such blocks are their own mappings, given back when freed. For a process zpq owns (the
/// CLI, the Lambda); a library leaves its host's heap alone. A no-op without glibc.
pub fn fixHeapThreshold() void {
    if (comptime !glibc_heap) return;
    const M_MMAP_THRESHOLD: c_int = -3;
    _ = mallopt(M_MMAP_THRESHOLD, 1 << 20);
}

test "the C heap calls are glibc's alone, and run where the target has them" {
    // The release targets (static musl CLI and Lambda, macOS) never reference `mallopt`/`malloc_trim`.
    try std.testing.expect(!hasGlibcHeap(.linux, .musl, true));
    try std.testing.expect(!hasGlibcHeap(.linux, .musleabihf, true));
    try std.testing.expect(!hasGlibcHeap(.macos, .none, true));
    try std.testing.expect(!hasGlibcHeap(.linux, .gnu, false));
    try std.testing.expect(hasGlibcHeap(.linux, .gnu, true));
    try std.testing.expect(hasGlibcHeap(.linux, .gnueabihf, true));
    // Run for real only where it leaves nothing behind: `fixHeapThreshold` would pin glibc's mmap threshold for the
    // rest of this test process, and glibc offers no way to read the dynamic one back. release-smoke runs both in the
    // shipped binaries; `trimHeap` only returns free memory.
    trimHeap();
}

/// The general-purpose allocator of a process zpq owns (the CLI, the Lambda), given the one `std.process.Init` chose.
/// A release build over musl takes mimalloc (linked by build.zig's `usesMimalloc`) instead of musl's malloc: musl's
/// allocator and Zig's `smp_allocator` both map and unmap pages as allocation-heavy folds (COUNT DISTINCT) grow, and
/// each `munmap` stalls every other thread; mimalloc keeps freed pages for reuse and purges them after a delay.
/// `Charged` counts bytes whatever its child, and huge-page regions take `page_allocator` directly, so neither the
/// budget nor the advice changes. Debug and safe builds keep Init's leak-checking allocator; glibc's heap stays where
/// it is (it has `trimHeap`).
pub fn processAllocator(init_gpa: std.mem.Allocator) std.mem.Allocator {
    if (comptime !use_mimalloc) return init_gpa;
    // Upstream's defaults keep freed pages for a second and back its arenas with transparent huge pages: on sub-second
    // queries that holds their freed buffers and every partly used 2 MiB region resident, well above a glibc build's
    // peak. Purged at once and without THP, peaks match glibc's at little cost. `MIMALLOC_*` still overrides them.
    mi_option_set_default(mi_option_purge_delay, 0);
    mi_option_set_default(mi_option_allow_thp, 0);
    return split_process_heap.allocator();
}

/// build.zig links mimalloc (`usesMimalloc`) for exactly the builds `ownHeap` names, libzpq's aside.
const use_mimalloc = @import("build_options").use_mimalloc;
comptime {
    if (use_mimalloc) std.debug.assert(ownHeap(builtin.mode, builtin.target.abi, builtin.link_libc, builtin.single_threaded));
}

/// mimalloc's aligned API as a Zig allocator: thread-safe, and a block's in-place growth is mimalloc's usable size.
const mimalloc: std.mem.Allocator = .{ .ptr = undefined, .vtable = &.{
    .alloc = miAlloc,
    .resize = miResize,
    .remap = miRemap,
    .free = miFree,
} };

// Larger transient buffers use their own mappings so a freed growth buffer cannot stay in a partly occupied heap page.
const SplitHeap = struct {
    small: std.mem.Allocator,
    large: std.mem.Allocator = std.heap.page_allocator,
    threshold: usize,
    /// A block that grows to at least this many bytes moves to a mapping, and grows on by remapping rather than by
    /// a copy; a fresh one stays on the heap below `threshold`. Null: `threshold`.
    growth: ?usize = null,

    fn allocator(self: *SplitHeap) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn child(self: *SplitHeap, len: usize) std.mem.Allocator {
        return if (len >= self.threshold) self.large else self.small;
    }

    fn ownerIsLarge(self: *SplitHeap, memory: []u8) bool {
        // Blocks move between heaps of different thresholds: group tables and their DISTINCT accumulators, and an
        // unbudgeted query's buffers freed by the process heap after it. An unbudgeted query's heap blocks have any
        // size, and a mapping is never smaller than the lowest threshold. mimalloc's page map knows its own blocks.
        if (comptime use_mimalloc) return memory.len >= limited_heap_threshold and !mi_is_in_heap_region(memory.ptr);
        return memory.len >= self.threshold;
    }

    /// Whether a block of `old_len` bytes (a mapping when `large`) resized to `len` belongs on a mapping.
    fn mapped(self: *const SplitHeap, large: bool, old_len: usize, len: usize) bool {
        if (len >= self.threshold) return true;
        const floor = self.growth orelse return false;
        return len >= floor and (large or len > old_len);
    }

    fn alloc(ctx: *anyopaque, len: usize, a: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *SplitHeap = @ptrCast(@alignCast(ctx));
        return self.child(len).rawAlloc(len, a, ret);
    }

    fn resize(ctx: *anyopaque, memory: []u8, a: std.mem.Alignment, len: usize, ret: usize) bool {
        const self: *SplitHeap = @ptrCast(@alignCast(ctx));
        const large = self.ownerIsLarge(memory);
        if (large != self.mapped(large, memory.len, len)) return false;
        const old = if (large) self.large else self.small;
        return old.rawResize(memory, a, len, ret);
    }

    fn remap(ctx: *anyopaque, memory: []u8, a: std.mem.Alignment, len: usize, ret: usize) ?[*]u8 {
        const self: *SplitHeap = @ptrCast(@alignCast(ctx));
        const large = self.ownerIsLarge(memory);
        const to_large = self.mapped(large, memory.len, len);
        if (large == to_large) return (if (large) self.large else self.small).rawRemap(memory, a, len, ret);
        // The caller's fresh allocation would stay on the heap below `threshold`: a block growing past `growth`
        // moves to its mapping here, the one copy it pays.
        if (!to_large or len >= self.threshold) return null;
        const moved = self.large.rawAlloc(len, a, ret) orelse return null;
        @memcpy(moved[0..memory.len], memory);
        self.small.rawFree(memory, a, ret);
        return moved;
    }

    fn free(ctx: *anyopaque, memory: []u8, a: std.mem.Alignment, ret: usize) void {
        const self: *SplitHeap = @ptrCast(@alignCast(ctx));
        const old = if (self.ownerIsLarge(memory)) self.large else self.small;
        old.rawFree(memory, a, ret);
    }
};

const group_heap_threshold = 16 * 1024;
const process_heap_threshold = 32 * 1024;
const tight_distinct_threshold = 8 * 1024;
/// The lowest of all: a page.
const limited_heap_threshold = 4 * 1024;
const relaxed_distinct_threshold = 1024 * 1024;
var split_process_heap: SplitHeap = .{ .small = mimalloc, .threshold = process_heap_threshold };
var split_limited_heap: SplitHeap = .{ .small = mimalloc, .threshold = limited_heap_threshold };
var split_group_heap: SplitHeap = .{ .small = mimalloc, .threshold = group_heap_threshold };
var split_tight_distinct_heap: SplitHeap = .{ .small = mimalloc, .threshold = tight_distinct_threshold };
var split_distinct_heap: SplitHeap = .{ .small = mimalloc, .threshold = relaxed_distinct_threshold };
// An unbudgeted query's fresh buffers reuse heap pages, however large: it allocates and frees thousands. One that grows
// past the group threshold (a table's lists) is mapped, to grow without copies.
var split_unbudgeted_heap: SplitHeap = .{
    .small = mimalloc,
    .threshold = std.math.maxInt(usize),
    .growth = group_heap_threshold,
};
var split_c_group_heap: SplitHeap = .{
    .small = if (builtin.link_libc) std.heap.c_allocator else std.heap.page_allocator,
    .threshold = group_heap_threshold,
};
// Used only to identify SafeAllocator's vtable; each real allocator retains its own backing and lifetime.
var safe_allocator_probe: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{});

const DistinctHeapRoute = enum { tight, process, relaxed };

fn distinctHeapRoute(limit: usize, tight: bool) DistinctHeapRoute {
    if (limit <= 512 * 1024 * 1024) return .tight;
    return if (tight) .process else .relaxed;
}

/// The heap a query's buffers come from, given whether the caller set `--max-memory`. Only a configured budget pays
/// for promptly released mappings of fresh buffers (the process heap, and `groupAllocator` and `distinctMapAllocator`
/// under it). An unbudgeted query keeps those on the general heap, and those two leave it there.
pub fn queryAllocator(parent: std.mem.Allocator, budgeted: bool) std.mem.Allocator {
    if (comptime !use_mimalloc) return parent;
    return queryHeap(&split_process_heap, &split_unbudgeted_heap, parent, budgeted);
}

fn queryHeap(process: *SplitHeap, unbudgeted: *SplitHeap, parent: std.mem.Allocator, budgeted: bool) std.mem.Allocator {
    const p = process.allocator();
    if (budgeted or parent.vtable != p.vtable or parent.ptr != p.ptr) return parent;
    return unbudgeted.allocator();
}

/// The heap of a query that counts all it asks for against `limit`. Every thread's heap keeps pages back that have
/// nothing in them, or little, for each size of block. Nobody counts those, and with many workers and a small limit they
/// weigh as much as a good part of it. So a block that fills a page is a mapping there, and goes back when it's freed.
pub fn limitedAllocator(parent: std.mem.Allocator, limit: ?usize) std.mem.Allocator {
    if (comptime !use_mimalloc) return parent;
    const process = split_process_heap.allocator();
    if (parent.vtable != process.vtable or parent.ptr != process.ptr or !isSmall(limit)) return parent;
    return if (std.heap.pageSize() == limited_heap_threshold) split_limited_heap.allocator() else parent;
}

/// With 16 workers the heaps of a sort kept 7 or 8 MiB back at limits of 40, 64 and 128, and with this about half of it.
/// Above that a few MiB are a small part of the limit, and they aren't worth the price: mapping every block takes a
/// window a tenth more instructions, and a join a twentieth.
fn isSmall(limit: ?usize) bool {
    return if (limit) |bytes| bytes <= 128 << 20 else false;
}

test "only a query with a small limit maps every block that fills a page" {
    try std.testing.expect(isSmall(40 << 20) and isSmall(128 << 20) and !isSmall((128 << 20) + 1) and !isSmall(null));
    // Another parent, such as a test's, is the caller's.
    const a = limitedAllocator(std.testing.allocator, 1 << 20);
    try std.testing.expect(a.ptr == std.testing.allocator.ptr and a.vtable == std.testing.allocator.vtable);
    if (comptime !use_mimalloc) return;
    // Blocks of both heaps can be freed by the other one.
    const process = split_process_heap.allocator();
    const limited = limitedAllocator(process, 1 << 20);
    if (std.heap.pageSize() != limited_heap_threshold) return;
    for ([_]usize{ 100, 4095, 4096, 20_000, 40_000 }) |len| {
        const x = try limited.alloc(u8, len);
        try std.testing.expectEqual(len < 4096, mi_is_in_heap_region(x.ptr));
        process.free(x);
        limited.free(try process.alloc(u8, len));
    }
}

test "an unbudgeted query keeps fresh buffers on the heap and maps the ones that grow" {
    var heap = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    var mapped = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    var process: SplitHeap = .{
        .small = heap.allocator(),
        .large = mapped.allocator(),
        .threshold = process_heap_threshold,
    };
    var unbudgeted: SplitHeap = .{
        .small = heap.allocator(),
        .large = mapped.allocator(),
        .threshold = std.math.maxInt(usize),
        .growth = group_heap_threshold,
    };
    // A budget keeps the process heap; another parent (a test's, a ledger's `Charged`) is the caller's either way.
    const budgeted = queryHeap(&process, &unbudgeted, process.allocator(), true);
    try std.testing.expect(budgeted.ptr == @as(*anyopaque, &process));
    const other = queryHeap(&process, &unbudgeted, std.testing.allocator, false);
    try std.testing.expect(other.ptr == std.testing.allocator.ptr and other.vtable == std.testing.allocator.vtable);
    const a = queryHeap(&process, &unbudgeted, process.allocator(), false);
    try std.testing.expect(a.ptr == @as(*anyopaque, &unbudgeted));
    // Per-batch buffers, allocated and freed, stay on the heap however large; the budgeted process heap maps them.
    a.free(try a.alloc(u8, process_heap_threshold));
    a.free(try a.alloc(u8, 2 * relaxed_distinct_threshold));
    try std.testing.expectEqual(@as(usize, 0), mapped.allocations);
    try std.testing.expect(process.child(process_heap_threshold).ptr == mapped.allocator().ptr);
    // A list that grows past the group threshold moves to a mapping once, the one copy it pays.
    var list = try a.alloc(u64, group_heap_threshold / 16);
    @memset(list, 7);
    list = try a.realloc(list, group_heap_threshold / 4);
    try std.testing.expectEqual(@as(usize, 1), mapped.allocations);
    try std.testing.expectEqual(@as(usize, 3), heap.deallocations);
    try std.testing.expectEqual(@as(u64, 7), list[group_heap_threshold / 16 - 1]);
    // From there it grows by remapping, and goes back to the heap only below the group threshold.
    try std.testing.expect(unbudgeted.mapped(true, group_heap_threshold * 2, group_heap_threshold * 3));
    try std.testing.expect(!unbudgeted.mapped(true, group_heap_threshold * 2, group_heap_threshold / 2));
    try std.testing.expect(!unbudgeted.mapped(false, group_heap_threshold * 2, group_heap_threshold * 3 / 2));
    // The budgeted heaps keep one threshold for fresh and growing blocks alike.
    try std.testing.expect(!process.mapped(false, group_heap_threshold, process_heap_threshold - 1));
    try std.testing.expect(process.mapped(false, group_heap_threshold, process_heap_threshold));
    // Its owner, which a length cannot tell without mimalloc's page map.
    mapped.allocator().free(list);
}

/// Tables use a lower mapping threshold without changing the process allocator used by scalar DISTINCT.
pub fn groupAllocator(parent: std.mem.Allocator) std.mem.Allocator {
    if (comptime !use_mimalloc) return parent;
    const process = split_process_heap.allocator();
    return if (parent.vtable == process.vtable and parent.ptr == process.ptr) split_group_heap.allocator() else parent;
}

/// Tight native-libc GROUP BY tables need page-backed large buffers so growing them can avoid a second copy.
/// Leave the normal native path alone when the query budget has ample headroom.
pub fn groupAllocatorForBudget(parent: std.mem.Allocator, limit: usize) std.mem.Allocator {
    if (comptime !use_mimalloc and builtin.link_libc) {
        if (limit <= 512 * 1024 * 1024 and parent.vtable == std.heap.c_allocator.vtable)
            return split_c_group_heap.allocator();
    }
    return groupAllocator(parent);
}

/// A scalar DISTINCT map can reuse small heap pages while the query has ample budget. Near the limit it switches to
/// promptly released mappings. Cross-owner frees use mimalloc ownership, so a map may grow across the switch.
pub fn distinctMapAllocator(parent: std.mem.Allocator, budget: ?*SharedBudget) std.mem.Allocator {
    if (comptime !use_mimalloc) return parent;
    const b = budget orelse return parent;
    const process = split_process_heap.allocator();
    if (parent.vtable != process.vtable or parent.ptr != process.ptr) return parent;
    // A small budget can become tight before even one map grows again; start with page-backed maps so the no-copy
    // fallback can resize them at that point.
    return switch (distinctHeapRoute(b.limit, b.tight())) {
        .tight => split_tight_distinct_heap.allocator(),
        .process => parent,
        .relaxed => split_distinct_heap.allocator(),
    };
}

test "DISTINCT heap routing keeps small or tight budgets page-backed" {
    try std.testing.expectEqual(DistinctHeapRoute.tight, distinctHeapRoute(128 << 20, false));
    try std.testing.expectEqual(DistinctHeapRoute.tight, distinctHeapRoute(512 << 20, true));
    try std.testing.expectEqual(DistinctHeapRoute.process, distinctHeapRoute(2 << 30, true));
    try std.testing.expectEqual(DistinctHeapRoute.relaxed, distinctHeapRoute(2 << 30, false));
}

/// Whether the OS can grow a page mapping without a copy (Linux `mremap`). Elsewhere a page allocation grows only
/// within its last page, so growth past it pays an overlapping allocation, as a heap block's does.
pub const page_growth_without_copy = std.posix.MREMAP != void;

/// For allocation-failure sweeps: std.testing.allocator with every resize and remap refused, so growth is always an
/// allocation, a copy and a free. checkAllAllocationFailures needs each run to allocate the same number of times,
/// and whether a mapping grows in place does not repeat: mremap grants it or not from run to run, and elsewhere it
/// depends on the size.
pub const testing_fixed_growth = struct {
    pub const allocator: std.mem.Allocator = .{ .ptr = undefined, .vtable = &.{
        .alloc = alloc,
        .resize = std.mem.Allocator.noResize,
        .remap = std.mem.Allocator.noRemap,
        .free = free,
    } };

    fn alloc(_: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        return std.testing.allocator.rawAlloc(len, alignment, ret);
    }

    fn free(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret: usize) void {
        std.testing.allocator.rawFree(memory, alignment, ret);
    }
};

/// Resize without a simultaneous copy. A generic remap may allocate and copy internally, so only use moving
/// remap for allocators whose backing is known to be page mappings; resize itself cannot move the allocation.
pub fn remapWithoutCopy(a: std.mem.Allocator, old: anytype, new_len: usize) ?@TypeOf(old) {
    if (old.len == 0) return null;
    if (a.resize(old, new_len)) return old.ptr[0..new_len];
    if (comptime builtin.cpu.arch.isWasm()) return null;
    const page = std.heap.page_allocator;
    if (a.vtable == page.vtable) return a.remap(old, new_len);
    // Zig's SMP allocator either retains a small block in its size class or remaps a large page allocation;
    // unlike a general-purpose allocator, its remap never performs an allocating copy.
    if (a.vtable == std.heap.smp_allocator.vtable) return a.remap(old, new_len);
    if (new_len >= old.len and a.vtable == safe_allocator_probe.allocator().vtable) {
        const safe: *std.heap.SafeAllocator = @ptrCast(@alignCast(a.ptr));
        // For growth SafeAllocator either grows a bucket in place or delegates to its backing allocator.
        if (safe.backing.vtable == page.vtable) return a.remap(old, new_len);
    }
    if (comptime !use_mimalloc and builtin.link_libc) {
        const native_group = split_c_group_heap.allocator();
        if (a.vtable == native_group.vtable and a.ptr == native_group.ptr and old.len * @sizeOf(@TypeOf(old[0])) >= group_heap_threshold)
            return a.remap(old, new_len);
    }
    if (comptime use_mimalloc) {
        const group = split_group_heap.allocator();
        const process = split_process_heap.allocator();
        const tight_distinct = split_tight_distinct_heap.allocator();
        const unbudgeted = split_unbudgeted_heap.allocator();
        if (a.vtable == group.vtable and
            (a.ptr == group.ptr or a.ptr == process.ptr or a.ptr == tight_distinct.ptr or a.ptr == unbudgeted.ptr))
        {
            const heap: *SplitHeap = @ptrCast(@alignCast(a.ptr));
            const bytes = std.math.mul(usize, new_len, @sizeOf(@TypeOf(old[0]))) catch return null;
            const old_bytes = std.mem.sliceAsBytes(old);
            if (heap.ownerIsLarge(old_bytes) and heap.mapped(true, old_bytes.len, bytes))
                return a.remap(old, new_len);
        }
    }
    if (comptime builtin.is_test) {
        // The Zig test runner initializes this allocator with page_allocator as its backing allocator.
        const testing = std.testing.allocator;
        if (a.ptr == testing.ptr and a.vtable == testing.vtable) return a.remap(old, new_len);
    }
    return null;
}

test "the skips that name mremap are exactly the targets without it" {
    try std.testing.expectEqual(builtin.os.tag == .linux, page_growth_without_copy);
}

test "no-copy remap supports page-backed SMP allocations" {
    // 96 KiB to 192 KiB crosses pages, which only mremap moves without a copy.
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "mremap page growth");
    const a = std.heap.smp_allocator;
    const old = try a.alloc(u8, 96 << 10);
    @memset(old, 0xa5);
    const grown = remapWithoutCopy(a, old, 192 << 10) orelse {
        a.free(old);
        return error.OutOfMemory;
    };
    defer a.free(grown);
    try std.testing.expectEqual(@as(usize, 192 << 10), grown.len);
    for (grown[0 .. 96 << 10]) |b| try std.testing.expectEqual(@as(u8, 0xa5), b);
}

test "no-copy remap supports page-backed safe allocations" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "mremap page growth");
    var safe: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{});
    defer std.testing.expect(safe.deinit() == 0) catch @panic("safe allocator leaked");
    const a = safe.allocator();
    const old = try a.alloc(u8, 96 << 10);
    @memset(old, 0xa5);
    const grown = remapWithoutCopy(a, old, 192 << 10) orelse {
        a.free(old);
        return error.OutOfMemory;
    };
    defer a.free(grown);
    for (grown[0 .. 96 << 10]) |b| try std.testing.expectEqual(@as(u8, 0xa5), b);
}

test "tight native group heap remaps large buffers without copying" {
    if (comptime test_skip.lacks(.linux)) return test_skip.skipNeeding(.linux, "mremap page growth");
    if (comptime use_mimalloc or !builtin.link_libc) return error.SkipZigTest;
    const c = std.heap.c_allocator;
    const tight = groupAllocatorForBudget(c, 3500 * 1024);
    const ample = groupAllocatorForBudget(c, 2 << 30);
    try std.testing.expect(ample.vtable == c.vtable);
    try std.testing.expect(tight.vtable != c.vtable);
    const old = try tight.alloc(u64, 96 << 10);
    @memset(old, 0x12345678);
    const grown = remapWithoutCopy(tight, old, 192 << 10) orelse {
        tight.free(old);
        return error.OutOfMemory;
    };
    defer tight.free(grown);
    for (grown[0 .. 96 << 10]) |v| try std.testing.expectEqual(@as(u64, 0x12345678), v);
}

test "split heap preserves data and ownership across its size threshold" {
    const threshold = group_heap_threshold;
    var split: SplitHeap = .{ .small = std.testing.allocator, .threshold = threshold };
    const a = split.allocator();
    var bytes = try a.alloc(u8, threshold - 1);
    @memset(bytes, 0xa5);
    bytes = try a.realloc(bytes, threshold + 1);
    try std.testing.expectEqual(@as(u8, 0xa5), bytes[0]);
    try std.testing.expectEqual(@as(u8, 0xa5), bytes[threshold - 2]);
    bytes = try a.realloc(bytes, 100);
    try std.testing.expectEqual(@as(u8, 0xa5), bytes[99]);
    a.free(bytes);
}

test "split heap retains one owner when replacement allocations fail" {
    var small = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    var large = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    var split: SplitHeap = .{
        .small = small.allocator(),
        .large = large.allocator(),
        .threshold = group_heap_threshold,
    };
    const a = split.allocator();
    const first = try a.alloc(u8, group_heap_threshold - 1);
    @memset(first, 0xa5);
    try std.testing.expectError(error.OutOfMemory, a.realloc(first, group_heap_threshold + 1));
    try std.testing.expectEqual(@as(u8, 0xa5), first[0]);
    large.fail_index = std.math.maxInt(usize);
    const second = try a.realloc(first, group_heap_threshold + 1);
    small.fail_index = small.alloc_index;
    try std.testing.expectError(error.OutOfMemory, a.realloc(second, 100));
    try std.testing.expectEqual(@as(u8, 0xa5), second[0]);
    a.free(second);
    try std.testing.expectEqual(small.allocated_bytes, small.freed_bytes);
    try std.testing.expectEqual(large.allocated_bytes, large.freed_bytes);
    try std.testing.expectEqual(small.allocations, small.deallocations);
    try std.testing.expectEqual(large.allocations, large.deallocations);
}

extern fn mi_malloc(size: usize) ?*anyopaque;
extern fn mi_malloc_aligned(size: usize, alignment: usize) ?*anyopaque;
extern fn mi_realloc_aligned(p: ?*anyopaque, size: usize, alignment: usize) ?*anyopaque;
extern fn mi_usable_size(p: ?*const anyopaque) usize;
extern fn mi_free(p: ?*anyopaque) void;
extern fn mi_is_in_heap_region(p: ?*const anyopaque) bool;
extern fn mi_collect(force: bool) void;
extern fn mi_arenas_purge() void;
extern fn mi_option_set_default(option: c_int, value: c_long) void;
// `mi_option_t` values in vendor/mimalloc/include/mimalloc.h (3.6.0).
const mi_option_purge_delay: c_int = 15;
const mi_option_allow_thp: c_int = 43;

fn miAlloc(_: *anyopaque, len: usize, alignment: std.mem.Alignment, _: usize) ?[*]u8 {
    return @ptrCast(mi_malloc_aligned(len, alignment.toByteUnits()));
}

fn miResize(_: *anyopaque, memory: []u8, _: std.mem.Alignment, new_len: usize, _: usize) bool {
    return new_len <= mi_usable_size(memory.ptr);
}

fn miRemap(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, _: usize) ?[*]u8 {
    return @ptrCast(mi_realloc_aligned(memory.ptr, new_len, alignment.toByteUnits()));
}

fn miFree(_: *anyopaque, memory: []u8, _: std.mem.Alignment, _: usize) void {
    mi_free(memory.ptr);
}

/// BoringSSL's allocations in a musl release build, through the hooks its `crypto/mem.cc` declares weak. Without them
/// they reach static musl's `malloc`, which is Zig's `SmpAllocator`: its lock spins without yielding, so with more
/// threads opening connections than CPUs, one descheduled while it held the lock left the others burning their time
/// slices, and a fan-out coordinator sent nothing for up to a second. BoringSSL's record buffers and `std.Thread`'s
/// spawn call libc's `malloc` directly and still go there; alone, they seldom meet. mimalloc keeps pages per thread,
/// which costs about 0.11 MB for each open connection (measured to 192). The hooks replace BoringSSL's own wiping of
/// freed blocks, so `free` wipes keys and plaintext.
const tls_heap = struct {
    fn alloc(size: usize) callconv(.c) ?*anyopaque {
        return mi_malloc(size);
    }

    fn free(block: *anyopaque) callconv(.c) void {
        std.crypto.secureZero(u8, @as([*]u8, @ptrCast(block))[0..mi_usable_size(block)]);
        mi_free(block);
    }

    fn usableSize(block: *anyopaque) callconv(.c) usize {
        return mi_usable_size(block);
    }
};
comptime {
    if (use_mimalloc) {
        @export(&tls_heap.alloc, .{ .name = "OPENSSL_memory_alloc" });
        @export(&tls_heap.free, .{ .name = "OPENSSL_memory_free" });
        @export(&tls_heap.usableSize, .{ .name = "OPENSSL_memory_get_size" });
    }
}

test "BoringSSL allocates from mimalloc in a musl release build, and a freed block is wiped" {
    if (comptime !use_mimalloc) return;
    const boringssl = struct {
        extern fn OPENSSL_malloc(size: usize) ?*anyopaque;
        extern fn OPENSSL_realloc(block: ?*anyopaque, size: usize) ?*anyopaque;
        extern fn OPENSSL_free(block: ?*anyopaque) void;
    };
    const size = 200;
    const first: [*]u8 = @ptrCast(boringssl.OPENSSL_malloc(size).?);
    try std.testing.expect(mi_is_in_heap_region(first));
    @memset(first[0..size], 0xa5);
    const grown: [*]u8 = @ptrCast(boringssl.OPENSSL_realloc(first, 64 * size).?);
    defer boringssl.OPENSSL_free(grown);
    try std.testing.expect(std.mem.allEqual(u8, grown[0..size], 0xa5));
    // `realloc` freed `first`. mimalloc hands the block out again, its first words since used by its free list.
    var blocks: [4096]?*anyopaque = @splat(null);
    defer for (blocks) |block| if (block) |b| boringssl.OPENSSL_free(b);
    for (&blocks) |*block| {
        block.* = boringssl.OPENSSL_malloc(size);
        if (block.* == @as(?*anyopaque, first)) break;
    } else return error.BlockNotReused;
    try std.testing.expect(std.mem.allEqual(u8, first[2 * @sizeOf(usize) .. size], 0));
}

fn ownHeap(mode: @TypeOf(builtin.mode), abi: std.Target.Abi, link_libc: bool, single_threaded: bool) bool {
    return (mode == .fast or mode == .small) and link_libc and abi.isMusl() and !single_threaded;
}

test "a release build over musl's malloc takes its own heap; leak checks and glibc's heap stay" {
    try std.testing.expect(ownHeap(.fast, .musl, true, false));
    try std.testing.expect(ownHeap(.small, .musl, true, false));
    try std.testing.expect(!ownHeap(.safe, .musl, true, false));
    try std.testing.expect(!ownHeap(.debug, .musl, true, false));
    try std.testing.expect(!ownHeap(.fast, .gnu, true, false));
    try std.testing.expect(!ownHeap(.fast, .none, true, false));
    try std.testing.expect(!ownHeap(.fast, .musl, true, true));
    try std.testing.expect(processAllocator(std.testing.allocator).vtable == std.testing.allocator.vtable);
}
