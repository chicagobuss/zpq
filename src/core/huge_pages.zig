//! Gated transparent-huge-page advice for large blocks.

const std = @import("std");
const builtin = @import("builtin");
const test_skip = @import("../test_skip.zig");
const core_memory = @import("memory.zig");

pub const huge_page_size: usize = 2 << 20;

fn policyFile(path: [:0]const u8, buf: []u8) ?[]const u8 {
    const fd = std.posix.openat(std.posix.AT.FDCWD, path, .{ .ACCMODE = .RDONLY, .CLOEXEC = true }, 0) catch
        return null;
    defer _ = std.posix.system.close(fd);
    const n = std.posix.read(fd, buf) catch return null;
    return if (n == buf.len) null else buf[0..n];
}

/// Active mode from `/sys/kernel/mm/transparent_hugepage/defrag`, or `"madvise"` when it can't be read (as in an AWS
/// Lambda sandbox without `/sys`, where `/proc/buddyinfo` still guards against synchronous compaction).
fn defragMode(modes: ?[]const u8) ?[]const u8 {
    const text = modes orelse return "madvise";
    const start = (std.mem.indexOfScalar(u8, text, '[') orelse return null) + 1;
    const end = std.mem.indexOfScalarPos(u8, text, start, ']') orelse return null;
    return text[start..end];
}

/// Whether to advise blocks totalling `bytes` for huge pages: the host's THP policy, and free huge blocks that cover
/// them, sampled now. A host without them compacts synchronously on the first touches (374 stalls and 1.85 s of
/// system time in one measured run). When the sysfs defrag file can't be read (as in AWS Lambda), assume `"madvise"`
/// so `/proc/buddyinfo` still gates the advice.
pub fn worthAdvising(bytes: u64) bool {
    if (builtin.target.os.tag != .linux) return false;
    var mode_buf: [512]u8 = undefined;
    const mode = defragMode(policyFile("/sys/kernel/mm/transparent_hugepage/defrag", &mode_buf)) orelse return false;
    var buddy_buf: [16 << 10]u8 = undefined;
    const buddy = policyFile("/proc/buddyinfo", &buddy_buf) orelse return false;
    return adviceFor(mode, buddy, bytes);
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
    try std.testing.expectEqualStrings("madvise", defragMode(null).?);
    try std.testing.expectEqualStrings("defer+madvise", defragMode("always defer [defer+madvise] madvise never\n").?);
    try std.testing.expectEqual(@as(?[]const u8, null), defragMode("malformed"));
    try std.testing.expect(!adviceFor(defragMode(null).?, scarce, 8 << 30));
    try std.testing.expect(adviceFor(defragMode(null).?, plenty, 8 << 30));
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
