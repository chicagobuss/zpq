//! Compiled with threading enabled separately from Zig 0.17's serial WASM heap.
const std = @import("std");
pub const panic = std.debug.no_panic;
var mutex: std.atomic.Value(u32) = .init(0);
export fn zpq_heap_lock() void {
    while (mutex.cmpxchgWeak(0, 1, .acquire, .monotonic) != null) {
        asm volatile (
            \\ local.get %[ptr]
            \\ i32.const 1
            \\ i64.const -1
            \\ memory.atomic.wait32 0
            \\ drop
            :
            : [ptr] "r" (&mutex.raw),
            : .{ .memory = true });
    }
}
export fn zpq_heap_unlock() void {
    mutex.store(0, .release);
    asm volatile (
        \\ local.get %[ptr]
        \\ i32.const 1
        \\ memory.atomic.notify 0
        \\ drop
        :
        : [ptr] "r" (&mutex.raw),
        : .{ .memory = true });
}

// ARM/wasm32 C++ static-init guard ABI (`uint32_t`, bit 0 = initialized).
// Threaded reactors link with `.single_threaded = true` for Zig 0.17's serial WASI heap, which pulls in
// single-threaded libc++abi whose `__cxa_guard_acquire` aborts on concurrent first initialization of a
// function-local static (e.g. `vendor/snappy`'s `pattern_sizes`). Overriding the three hooks here makes
// static initialization thread-safe across shared-memory workers.
const guard_uninit: u32 = 0;
const guard_complete: u32 = 1;
const guard_pending: u32 = 2;
const guard_waiting: u32 = 6;

export fn __cxa_guard_acquire(raw: *u32) c_int {
    const g: *std.atomic.Value(u32) = @ptrCast(raw);
    while (true) {
        const cur = g.cmpxchgWeak(guard_uninit, guard_pending, .acquire, .acquire) orelse return 1;
        if (cur & guard_complete != 0) return 0;
        if (cur == guard_pending) {
            _ = g.cmpxchgWeak(guard_pending, guard_waiting, .monotonic, .monotonic);
        }
        asm volatile (
            \\ local.get %[ptr]
            \\ local.get %[expected]
            \\ i64.const -1
            \\ memory.atomic.wait32 0
            \\ drop
            :
            : [ptr] "r" (&g.raw),
              [expected] "r" (guard_waiting),
            : .{ .memory = true });
    }
}

export fn __cxa_guard_release(raw: *u32) void {
    const g: *std.atomic.Value(u32) = @ptrCast(raw);
    if (g.swap(guard_complete, .release) == guard_waiting) {
        asm volatile (
            \\ local.get %[ptr]
            \\ i32.const -1
            \\ memory.atomic.notify 0
            \\ drop
            :
            : [ptr] "r" (&g.raw),
            : .{ .memory = true });
    }
}

export fn __cxa_guard_abort(raw: *u32) void {
    const g: *std.atomic.Value(u32) = @ptrCast(raw);
    if (g.swap(guard_uninit, .release) == guard_waiting) {
        asm volatile (
            \\ local.get %[ptr]
            \\ i32.const -1
            \\ memory.atomic.notify 0
            \\ drop
            :
            : [ptr] "r" (&g.raw),
            : .{ .memory = true });
    }
}
