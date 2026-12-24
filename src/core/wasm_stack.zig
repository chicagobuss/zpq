//! Zig 0.17's WASI bootstrap sets SP to allocation.ptr + 64 KiB, before
//! the reserved stack rather than after it. Put the requested downward-growing
//! stack before that pointer. Keep the original allocation for TLS/metadata.
const std = @import("std");
const Allocator = std.mem.Allocator;
const Alignment = std.mem.Alignment;
const backing = std.heap.c_allocator;

/// The heap makes every large block a power of two, and a page may have no more than 1 GiB. So all that a thread has
/// fits into the 8 MiB that the reactor's own stack has too, on which the serial one does the same work.
const most = (8 << 20) - (512 << 10);

/// How to start a thread that asks for `config`. The stack that std would reserve is one nobody uses.
pub fn config(asked: std.Thread.SpawnConfig) std.Thread.SpawnConfig {
    return .{ .stack_size = 0, .allocator = allocator(@min(asked.stack_size, most)) };
}

fn allocator(stack_size: usize) Allocator {
    const pad = std.mem.alignForward(usize, @max(stack_size, std.wasm.page_size), std.wasm.page_size);
    return .{ .ptr = @ptrFromInt(pad), .vtable = &vtable };
}
const vtable: Allocator.VTable = .{ .alloc = alloc, .resize = resize, .remap = remap, .free = free };
fn alloc(ctx: *anyopaque, len: usize, alignment: Alignment, ra: usize) ?[*]u8 {
    const pad = @intFromPtr(ctx);
    if (pad % alignment.toByteUnits() != 0) return null;
    const total = std.math.add(usize, pad, len) catch return null;
    const base = backing.rawAlloc(total, alignment, ra) orelse return null;
    return base + pad;
}
fn resize(_: *anyopaque, _: []u8, _: Alignment, _: usize, _: usize) bool {
    return false;
}
fn remap(_: *anyopaque, _: []u8, _: Alignment, _: usize, _: usize) ?[*]u8 {
    return null;
}
fn free(ctx: *anyopaque, buf: []u8, alignment: Alignment, ra: usize) void {
    const pad = @intFromPtr(ctx);
    backing.rawFree((buf.ptr - pad)[0 .. buf.len + pad], alignment, ra);
}
