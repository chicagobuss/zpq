//! Parallel adaptive MSD radix sort and Top-K MSD radix selection over compact fixed-width normalized keys,
//! together with shared scalar normalization primitives for rank, row runs, and windows.
const std = @import("std");
const builtin = @import("builtin");
const rank = @import("rank.zig");
const core_memory = @import("../core/memory.zig");
const spawn = @import("../core/spawn.zig");
const worker_stack = @import("../core/scan/types.zig").WORKER_STACK_SIZE;

threadlocal var test_stack_size: ?usize = null;

pub inline fn nullMarker(nulls_first: bool) u8 {
    return if (nulls_first) 0 else 1;
}

pub inline fn nonNullMarker(nulls_first: bool) u8 {
    return if (nulls_first) 1 else 0;
}

pub inline fn descMask(descending: bool) u8 {
    return if (descending) 0xff else 0;
}

pub inline fn normI32(v: i32) u32 {
    return @as(u32, @bitCast(v)) ^ (@as(u32, 1) << 31);
}

pub inline fn unnormI32(u: u32) i32 {
    return @bitCast(u ^ (@as(u32, 1) << 31));
}

pub inline fn normI64(v: i64) u64 {
    return @as(u64, @bitCast(v)) ^ (@as(u64, 1) << 63);
}

pub inline fn unnormI64(u: u64) i64 {
    return @bitCast(u ^ (@as(u64, 1) << 63));
}

pub inline fn normI128(v: i128) u128 {
    return @as(u128, @bitCast(v)) ^ (@as(u128, 1) << 127);
}

pub inline fn unnormI128(u: u128) i128 {
    return @bitCast(u ^ (@as(u128, 1) << 127));
}

pub inline fn normF32(v: f32) u32 {
    const canonical: f32 = if (std.math.isNan(v)) std.math.nan(f32) else if (v == 0) 0 else v;
    const bits: u32 = @bitCast(canonical);
    return if ((bits >> 31) != 0) ~bits else bits ^ (@as(u32, 1) << 31);
}

pub inline fn unnormF32(ordered: u32) f32 {
    const bits = if ((ordered >> 31) != 0) ordered ^ (@as(u32, 1) << 31) else ~ordered;
    return @bitCast(bits);
}

pub inline fn normF64(v: f64) u64 {
    const canonical: f64 = if (std.math.isNan(v)) std.math.nan(f64) else if (v == 0) 0 else v;
    const bits: u64 = @bitCast(canonical);
    return if ((bits >> 63) != 0) ~bits else bits ^ (@as(u64, 1) << 63);
}

pub inline fn unnormF64(ordered: u64) f64 {
    const bits = if ((ordered >> 63) != 0) ordered ^ (@as(u64, 1) << 63) else ~ordered;
    return @bitCast(bits);
}

/// One integer or float cell's key bytes: the value normalized to an unsigned integer of its width (an `unsigned` column
/// keeps its bits as they are; a float is ordered by `normF32`/`normF64`), flipped whole when `descending`, big-endian in
/// `dst[0..@sizeOf(T)]`. Rank's bound keys, its fixed-width radix keys and the window's keys all write a cell this way.
pub inline fn encodeOrdered(comptime T: type, raw: T, unsigned: bool, descending: bool, dst: []u8) void {
    const U = switch (T) {
        i32, f32 => u32,
        i64, f64 => u64,
        i128 => u128,
        else => @compileError("an integer or float key cell"),
    };
    const bits: U = switch (T) {
        i32 => if (unsigned) @bitCast(raw) else normI32(raw),
        i64 => if (unsigned) @bitCast(raw) else normI64(raw),
        i128 => normI128(raw),
        f32 => normF32(raw),
        f64 => normF64(raw),
        else => unreachable,
    };
    const flip: U = if (descending) std.math.maxInt(U) else 0;
    std.mem.writeInt(U, dst[0..@sizeOf(U)], bits ^ flip, .big);
}

/// A nullable column's null marker at `dst[at.*]` (advancing `at`), and for a null cell its `value_width` zero bytes
/// too: true when the cell is null and holds nothing more.
pub inline fn encodeNullCell(dst: []u8, at: *usize, nullable: bool, is_null: bool, nulls_first: bool, value_width: usize) bool {
    if (nullable) {
        dst[at.*] = if (is_null) nullMarker(nulls_first) else nonNullMarker(nulls_first);
        at.* += 1;
    }
    if (!is_null) return false;
    @memset(dst[at.*..][0..value_width], 0);
    at.* += value_width;
    return true;
}

/// Encodes one non-string bound key cell into normalized big-endian bytes in `dst`, returning bytes written.
/// Null fixed-width cells still occupy `1 + valueWidth` bytes so all rows align cleanly.
pub fn encodeFixedWidth(
    kind: rank.KeyKind,
    cell: rank.SortCell,
    nullable: bool,
    descending: bool,
    nulls_first: bool,
    dst: []u8,
) !usize {
    const width: usize = switch (kind) {
        .boolean => 1,
        .i32, .u32 => 4,
        .i64, .u64, .float => 8,
        .i128 => 16,
        .string => return error.KeyTypeMismatch,
    };
    const total = width + @intFromBool(nullable);
    std.debug.assert(dst.len >= total);

    if (cell == .null) {
        if (!nullable) return error.UnexpectedNull;
        dst[0] = nullMarker(nulls_first);
        @memset(dst[1..total], 0);
        return total;
    }

    var raw: [16]u8 = undefined;
    switch (kind) {
        .boolean => {
            if (cell != .int) return error.KeyTypeMismatch;
            if (cell.int < 0 or cell.int > 1) return error.KeyOutOfRange;
            raw[15] = @intCast(cell.int);
        },
        .i32 => {
            if (cell != .int) return error.KeyTypeMismatch;
            const iv = std.math.cast(i32, cell.int) orelse return error.KeyOutOfRange;
            std.mem.writeInt(u32, raw[12..16], normI32(iv), .big);
        },
        .u32 => {
            if (cell != .int) return error.KeyTypeMismatch;
            const uv = std.math.cast(u32, cell.int) orelse return error.KeyOutOfRange;
            std.mem.writeInt(u32, raw[12..16], uv, .big);
        },
        .i64 => {
            if (cell != .int) return error.KeyTypeMismatch;
            const iv = std.math.cast(i64, cell.int) orelse return error.KeyOutOfRange;
            std.mem.writeInt(u64, raw[8..16], normI64(iv), .big);
        },
        .u64 => {
            if (cell != .int) return error.KeyTypeMismatch;
            const uv = std.math.cast(u64, cell.int) orelse return error.KeyOutOfRange;
            std.mem.writeInt(u64, raw[8..16], uv, .big);
        },
        .i128 => {
            if (cell != .int) return error.KeyTypeMismatch;
            std.mem.writeInt(u128, &raw, normI128(cell.int), .big);
        },
        .float => {
            if (cell != .float) return error.KeyTypeMismatch;
            std.mem.writeInt(u64, raw[8..16], normF64(cell.float), .big);
        },
        .string => unreachable,
    }

    var at: usize = 0;
    if (nullable) {
        dst[0] = nonNullMarker(nulls_first);
        at = 1;
    }
    const mask = descMask(descending);
    for (raw[16 - width ..], dst[at..total]) |b, *out| out.* = b ^ mask;
    return total;
}

/// Decodes one non-string bound key cell from normalized big-endian bytes written by `encodeFixedWidth` / `encodeBoundCell`.
pub fn decodeFixedWidth(
    kind: rank.KeyKind,
    nullable: bool,
    descending: bool,
    nulls_first: bool,
    src: []const u8,
) rank.SortCell {
    const width: usize = switch (kind) {
        .boolean => 1,
        .i32, .u32 => 4,
        .i64, .u64, .float => 8,
        .i128 => 16,
        .string => unreachable,
    };
    var at: usize = 0;
    if (nullable) {
        if (src[0] == nullMarker(nulls_first)) return .null;
        at = 1;
    }
    const mask = descMask(descending);
    var raw: [16]u8 = @splat(0);
    for (0..width) |i| raw[16 - width + i] = src[at + i] ^ mask;
    return switch (kind) {
        .boolean => .{ .int = raw[15] },
        .i32 => .{ .int = unnormI32(std.mem.readInt(u32, raw[12..16], .big)) },
        .u32 => .{ .int = std.mem.readInt(u32, raw[12..16], .big) },
        .i64 => .{ .int = unnormI64(std.mem.readInt(u64, raw[8..16], .big)) },
        .u64 => .{ .int = std.mem.readInt(u64, raw[8..16], .big) },
        .i128 => .{ .int = unnormI128(std.mem.readInt(u128, &raw, .big)) },
        .float => .{ .float = unnormF64(std.mem.readInt(u64, raw[8..16], .big)) },
        .string => unreachable,
    };
}

pub fn posFits(n_files: usize, max_rgs: usize) bool {
    return n_files <= 4095 and max_rgs <= 1_048_575;
}

pub inline fn packPos(p: rank.RowPos) u64 {
    return (@as(u64, p.file) << 52) | (@as(u64, p.rg) << 32) | @as(u64, p.ord);
}

pub inline fn unpackPos(v: u64) rank.RowPos {
    return .{
        .file = @intCast(v >> 52),
        .rg = @intCast((v >> 32) & 0xFFFFF),
        .ord = @intCast(v & 0xFFFFFFFF),
    };
}

pub const Key64Row32 = extern struct {
    k0: u64,
    row: u32,
    _pad: u32 = 0,

    pub const key_bytes: usize = 8;
    pub const stable_input: bool = true;

    pub inline fn initRow(key: [8]u8, row_idx: u32) @This() {
        return .{
            .k0 = std.mem.readInt(u64, &key, .big),
            .row = row_idx,
        };
    }

    pub inline fn keyByte(self: @This(), idx: usize) u8 {
        return @truncate(self.k0 >> @intCast((7 - idx) * 8));
    }

    pub inline fn orderKey(a: @This(), b: @This()) std.math.Order {
        return std.math.order(a.k0, b.k0);
    }

    pub fn less(_: void, a: @This(), b: @This()) bool {
        if (a.k0 != b.k0) return a.k0 < b.k0;
        return a.row < b.row;
    }

    pub fn lessPayload(_: void, a: @This(), b: @This()) bool {
        return a.row < b.row;
    }

    pub inline fn diffOr(self: @This(), ref: @This()) u32 {
        return diffMask64(self.k0 ^ ref.k0, 0);
    }
};

pub const Key96Row32 = extern struct {
    k_hi: u32,
    row: u32,
    k_lo: u64,

    pub const key_bytes: usize = 12;
    pub const stable_input: bool = true;

    pub inline fn initRow(key: [12]u8, row_idx: u32) @This() {
        return .{
            .k_hi = std.mem.readInt(u32, key[0..4], .big),
            .row = row_idx,
            .k_lo = std.mem.readInt(u64, key[4..12], .big),
        };
    }

    pub inline fn keyByte(self: @This(), idx: usize) u8 {
        if (idx < 4) return @truncate(self.k_hi >> @intCast((3 - idx) * 8));
        return @truncate(self.k_lo >> @intCast((11 - idx) * 8));
    }

    pub inline fn orderKey(a: @This(), b: @This()) std.math.Order {
        if (a.k_hi != b.k_hi) return if (a.k_hi < b.k_hi) .lt else .gt;
        return std.math.order(a.k_lo, b.k_lo);
    }

    pub fn less(_: void, a: @This(), b: @This()) bool {
        if (a.k_hi != b.k_hi) return a.k_hi < b.k_hi;
        if (a.k_lo != b.k_lo) return a.k_lo < b.k_lo;
        return a.row < b.row;
    }

    pub fn lessPayload(_: void, a: @This(), b: @This()) bool {
        return a.row < b.row;
    }

    pub inline fn diffOr(self: @This(), ref: @This()) u32 {
        return diffMask32(self.k_hi ^ ref.k_hi, 0) | diffMask64(self.k_lo ^ ref.k_lo, 4);
    }
};

pub const Key128Row32 = extern struct {
    k0: u64,
    k1: u64,
    row: u32,
    _pad: u32 = 0,

    pub const key_bytes: usize = 16;
    pub const stable_input: bool = true;

    pub inline fn initRow(key: [16]u8, row_idx: u32) @This() {
        return .{
            .k0 = std.mem.readInt(u64, key[0..8], .big),
            .k1 = std.mem.readInt(u64, key[8..16], .big),
            .row = row_idx,
        };
    }

    pub inline fn keyByte(self: @This(), idx: usize) u8 {
        if (idx < 8) return @truncate(self.k0 >> @intCast((7 - idx) * 8));
        return @truncate(self.k1 >> @intCast((15 - idx) * 8));
    }

    pub inline fn orderKey(a: @This(), b: @This()) std.math.Order {
        if (a.k0 != b.k0) return if (a.k0 < b.k0) .lt else .gt;
        return std.math.order(a.k1, b.k1);
    }

    pub fn less(_: void, a: @This(), b: @This()) bool {
        if (a.k0 != b.k0) return a.k0 < b.k0;
        if (a.k1 != b.k1) return a.k1 < b.k1;
        return a.row < b.row;
    }

    pub fn lessPayload(_: void, a: @This(), b: @This()) bool {
        return a.row < b.row;
    }

    pub inline fn diffOr(self: @This(), ref: @This()) u32 {
        return diffMask64(self.k0 ^ ref.k0, 0) | diffMask64(self.k1 ^ ref.k1, 8);
    }
};

pub const Key192Row32 = extern struct {
    k0: u64,
    k1: u64,
    k2: u64,
    row: u32,
    _pad: u32 = 0,

    pub const key_bytes: usize = 24;
    pub const stable_input: bool = true;

    pub inline fn initRow(key: [24]u8, row_idx: u32) @This() {
        return .{
            .k0 = std.mem.readInt(u64, key[0..8], .big),
            .k1 = std.mem.readInt(u64, key[8..16], .big),
            .k2 = std.mem.readInt(u64, key[16..24], .big),
            .row = row_idx,
        };
    }

    pub inline fn keyByte(self: @This(), idx: usize) u8 {
        if (idx < 8) return @truncate(self.k0 >> @intCast((7 - idx) * 8));
        if (idx < 16) return @truncate(self.k1 >> @intCast((15 - idx) * 8));
        return @truncate(self.k2 >> @intCast((23 - idx) * 8));
    }

    pub inline fn orderKey(a: @This(), b: @This()) std.math.Order {
        if (a.k0 != b.k0) return if (a.k0 < b.k0) .lt else .gt;
        if (a.k1 != b.k1) return if (a.k1 < b.k1) .lt else .gt;
        return std.math.order(a.k2, b.k2);
    }

    pub fn less(_: void, a: @This(), b: @This()) bool {
        if (a.k0 != b.k0) return a.k0 < b.k0;
        if (a.k1 != b.k1) return a.k1 < b.k1;
        if (a.k2 != b.k2) return a.k2 < b.k2;
        return a.row < b.row;
    }

    pub fn lessPayload(_: void, a: @This(), b: @This()) bool {
        return a.row < b.row;
    }

    pub inline fn diffOr(self: @This(), ref: @This()) u32 {
        return diffMask64(self.k0 ^ ref.k0, 0) | diffMask64(self.k1 ^ ref.k1, 8) | diffMask64(self.k2 ^ ref.k2, 16);
    }
};

pub const Key64Pos64 = extern struct {
    k0: u64,
    pos: u64,

    pub const key_bytes: usize = 8;
    pub const stable_input: bool = false;

    pub inline fn initPos(key: [8]u8, packed_pos: u64) @This() {
        return .{
            .k0 = std.mem.readInt(u64, key[0..8], .big),
            .pos = packed_pos,
        };
    }

    pub inline fn keyByte(self: @This(), idx: usize) u8 {
        return @truncate(self.k0 >> @intCast((7 - idx) * 8));
    }

    pub inline fn orderKey(a: @This(), b: @This()) std.math.Order {
        return std.math.order(a.k0, b.k0);
    }

    pub fn less(_: void, a: @This(), b: @This()) bool {
        if (a.k0 != b.k0) return a.k0 < b.k0;
        return a.pos < b.pos;
    }

    pub fn lessPayload(_: void, a: @This(), b: @This()) bool {
        return a.pos < b.pos;
    }

    pub inline fn diffOr(self: @This(), ref: @This()) u32 {
        return diffMask64(self.k0 ^ ref.k0, 0);
    }
};

pub const Key128Pos64 = extern struct {
    k0: u64,
    k1: u64,
    pos: u64,

    pub const key_bytes: usize = 16;
    pub const stable_input: bool = false;

    pub inline fn initPos(key: [16]u8, packed_pos: u64) @This() {
        return .{
            .k0 = std.mem.readInt(u64, key[0..8], .big),
            .k1 = std.mem.readInt(u64, key[8..16], .big),
            .pos = packed_pos,
        };
    }

    pub inline fn keyByte(self: @This(), idx: usize) u8 {
        if (idx < 8) return @truncate(self.k0 >> @intCast((7 - idx) * 8));
        return @truncate(self.k1 >> @intCast((15 - idx) * 8));
    }

    pub inline fn orderKey(a: @This(), b: @This()) std.math.Order {
        if (a.k0 != b.k0) return if (a.k0 < b.k0) .lt else .gt;
        return std.math.order(a.k1, b.k1);
    }

    pub fn less(_: void, a: @This(), b: @This()) bool {
        if (a.k0 != b.k0) return a.k0 < b.k0;
        if (a.k1 != b.k1) return a.k1 < b.k1;
        return a.pos < b.pos;
    }

    pub fn lessPayload(_: void, a: @This(), b: @This()) bool {
        return a.pos < b.pos;
    }

    pub inline fn diffOr(self: @This(), ref: @This()) u32 {
        return diffMask64(self.k0 ^ ref.k0, 0) | diffMask64(self.k1 ^ ref.k1, 8);
    }
};

pub const Key192Pos64 = extern struct {
    k0: u64,
    k1: u64,
    k2: u64,
    pos: u64,

    pub const key_bytes: usize = 24;
    pub const stable_input: bool = false;

    pub inline fn initPos(key: [24]u8, packed_pos: u64) @This() {
        return .{
            .k0 = std.mem.readInt(u64, key[0..8], .big),
            .k1 = std.mem.readInt(u64, key[8..16], .big),
            .k2 = std.mem.readInt(u64, key[16..24], .big),
            .pos = packed_pos,
        };
    }

    pub inline fn keyByte(self: @This(), idx: usize) u8 {
        if (idx < 8) return @truncate(self.k0 >> @intCast((7 - idx) * 8));
        if (idx < 16) return @truncate(self.k1 >> @intCast((15 - idx) * 8));
        return @truncate(self.k2 >> @intCast((23 - idx) * 8));
    }

    pub inline fn orderKey(a: @This(), b: @This()) std.math.Order {
        if (a.k0 != b.k0) return if (a.k0 < b.k0) .lt else .gt;
        if (a.k1 != b.k1) return if (a.k1 < b.k1) .lt else .gt;
        return std.math.order(a.k2, b.k2);
    }

    pub fn less(_: void, a: @This(), b: @This()) bool {
        if (a.k0 != b.k0) return a.k0 < b.k0;
        if (a.k1 != b.k1) return a.k1 < b.k1;
        if (a.k2 != b.k2) return a.k2 < b.k2;
        return a.pos < b.pos;
    }

    pub fn lessPayload(_: void, a: @This(), b: @This()) bool {
        return a.pos < b.pos;
    }

    pub inline fn diffOr(self: @This(), ref: @This()) u32 {
        return diffMask64(self.k0 ^ ref.k0, 0) | diffMask64(self.k1 ^ ref.k1, 8) | diffMask64(self.k2 ^ ref.k2, 16);
    }
};

inline fn diffMask32(v: u32, comptime base_bit: u5) u32 {
    var mask: u32 = 0;
    inline for (0..4) |i| {
        if (((v >> @intCast((3 - i) * 8)) & 0xff) != 0) mask |= @as(u32, 1) << (base_bit + @as(u5, i));
    }
    return mask;
}

inline fn diffMask64(v: u64, comptime base_bit: u5) u32 {
    var mask: u32 = 0;
    inline for (0..8) |i| {
        if (((v >> @intCast((7 - i) * 8)) & 0xff) != 0) mask |= @as(u32, 1) << (base_bit + @as(u5, i));
    }
    return mask;
}

inline fn nextActiveByte(active_mask: u32, from: usize) ?usize {
    if (from >= 32) return null;
    const rem = active_mask >> @intCast(from);
    if (rem == 0) return null;
    return from + @ctz(rem);
}

fn spawnTasks(comptime T: type, tasks: []T, comptime func: fn (*T) void) void {
    const stack = if (builtin.is_test) test_stack_size orelse worker_stack else worker_stack;
    if (tasks.len <= 1 or !spawn.runTree(T, tasks, .{ .stack_size = stack }, func)) {
        for (tasks) |*t| func(t);
    }
}

fn maxParallelSplits(workers: usize) usize {
    return @max(@as(usize, 8), workers *| 2);
}

pub fn sortWorkBytes(comptime E: type, len: usize, workers_in: usize) usize {
    if (len < 4096 or workers_in <= 1) return 0;
    const w: usize = @min(@as(usize, 256), @min(len, workers_in));
    const unit_cap = maxParallelSplits(w) *| 256;
    return len *| @sizeOf(E) +| w *| 256 *| @sizeOf(usize) +| unit_cap *| @sizeOf(WorkUnit);
}

pub fn selectWorkBytes(comptime E: type, len: usize, keep_in: usize, workers_in: usize) usize {
    const keep = @min(keep_in, len);
    if (keep == 0 or len < 4096 or workers_in <= 1) return 0;
    if (keep *| 2 >= len) return sortWorkBytes(E, len, workers_in);
    const w: usize = @min(@as(usize, 256), @min(len, workers_in));
    const unit_cap = maxParallelSplits(w) *| 256;
    // Upper bound covers both pruned scatter and fallback full-scratch cutoff sort.
    return len *| @sizeOf(E) +| w *| 256 *| @sizeOf(usize) +| unit_cap *| @sizeOf(WorkUnit);
}

pub fn fundedWorkersForSort(comptime E: type, len: usize, requested: usize, available_bytes: usize) usize {
    const top: usize = @min(@as(usize, 256), @min(len, @max(@as(usize, 1), requested)));
    var w = top;
    while (w >= 2) : (w -= 1) {
        if (sortWorkBytes(E, len, w) <= available_bytes) return w;
    }
    return 1;
}

pub fn fundedWorkersForSelect(comptime E: type, len: usize, keep: usize, requested: usize, available_bytes: usize) usize {
    const top: usize = @min(@as(usize, 256), @min(len, @max(@as(usize, 1), requested)));
    var w = top;
    while (w >= 2) : (w -= 1) {
        if (selectWorkBytes(E, len, keep, w) <= available_bytes) return w;
    }
    return 1;
}

fn computeActiveMask(comptime E: type, slice: []const E, workers: usize) u32 {
    if (slice.len < 2) return 0;
    const w = @min(workers, @max(1, slice.len / 4096));
    if (w <= 1) {
        const ref = slice[0];
        var acc: u32 = 0;
        for (slice[1..]) |e| acc |= e.diffOr(ref);
        return acc;
    }
    var cursor: std.atomic.Value(usize) = .init(0);
    var out_mask: std.atomic.Value(u32) = .init(0);
    const Task = struct {
        data: []const E,
        ref: E,
        workers: usize,
        cursor: *std.atomic.Value(usize),
        out_mask: *std.atomic.Value(u32),
        fn run(t: *@This()) void {
            var acc: u32 = 0;
            while (true) {
                const idx = t.cursor.fetchAdd(1, .monotonic);
                if (idx >= t.workers) break;
                const lo = t.data.len / t.workers * idx + @min(idx, t.data.len % t.workers);
                const hi = t.data.len / t.workers * (idx + 1) + @min(idx + 1, t.data.len % t.workers);
                for (t.data[lo..hi]) |e| acc |= e.diffOr(t.ref);
            }
            if (acc != 0) _ = t.out_mask.fetchOr(acc, .monotonic);
        }
    };
    var buf: [256]Task = undefined;
    const n = @min(w, buf.len);
    for (buf[0..n]) |*t| t.* = .{ .data = slice, .ref = slice[0], .workers = n, .cursor = &cursor, .out_mask = &out_mask };
    spawnTasks(Task, buf[0..n], Task.run);
    return out_mask.load(.monotonic);
}

fn parallelCopy(comptime E: type, dst: []E, src: []const E, workers: usize) void {
    std.debug.assert(dst.len == src.len);
    if (src.len == 0) return;
    const w = @min(workers, @max(1, src.len / 4096));
    if (w <= 1) {
        @memcpy(dst, src);
        return;
    }
    var cursor: std.atomic.Value(usize) = .init(0);
    const Task = struct {
        dst: []E,
        src: []const E,
        workers: usize,
        cursor: *std.atomic.Value(usize),
        fn run(t: *@This()) void {
            while (true) {
                const idx = t.cursor.fetchAdd(1, .monotonic);
                if (idx >= t.workers) return;
                const lo = t.src.len / t.workers * idx + @min(idx, t.src.len % t.workers);
                const hi = t.src.len / t.workers * (idx + 1) + @min(idx + 1, t.src.len % t.workers);
                @memcpy(t.dst[lo..hi], t.src[lo..hi]);
            }
        }
    };
    var buf: [256]Task = undefined;
    const n = @min(w, buf.len);
    for (buf[0..n]) |*t| t.* = .{ .dst = dst, .src = src, .workers = n, .cursor = &cursor };
    spawnTasks(Task, buf[0..n], Task.run);
}

fn insertionSort(comptime E: type, slice: []E) void {
    for (1..slice.len) |i| {
        const key = slice[i];
        var j = i;
        while (j > 0 and E.less({}, key, slice[j - 1])) : (j -= 1) {
            slice[j] = slice[j - 1];
        }
        slice[j] = key;
    }
}

/// In-place sequential 8-bit American Flag Sort on `slice`, skipping inactive key bytes in `active_mask`.
/// Base cases and identical-key tails preserve full `(key, payload)` order via `E.less` / `E.lessPayload`.
fn localMsdSort(comptime E: type, slice: []E, byte_idx_in: usize, active_mask: u32) void {
    if (slice.len <= 48) {
        insertionSort(E, slice);
        return;
    }
    const b_idx = nextActiveByte(active_mask, byte_idx_in) orelse {
        std.mem.sortUnstable(E, slice, {}, E.lessPayload);
        return;
    };

    var counts: [256]usize = @splat(0);
    for (slice) |e| counts[e.keyByte(b_idx)] += 1;

    var starts: [256]usize = undefined;
    var ends: [256]usize = undefined;
    var next_pos: [256]usize = undefined;
    var at: usize = 0;
    for (0..256) |b| {
        starts[b] = at;
        next_pos[b] = at;
        at += counts[b];
        ends[b] = at;
    }

    for (0..256) |b| {
        const end = ends[b];
        while (next_pos[b] < end) {
            var cur = slice[next_pos[b]];
            var d = cur.keyByte(b_idx);
            while (d != b) {
                const dest = next_pos[d];
                next_pos[d] = dest + 1;
                const tmp = slice[dest];
                slice[dest] = cur;
                cur = tmp;
                d = cur.keyByte(b_idx);
            }
            slice[next_pos[b]] = cur;
            next_pos[b] += 1;
        }
    }

    const next_from = b_idx + 1;
    for (0..256) |b| {
        const lo = starts[b];
        const hi = ends[b];
        const sub_len = hi - lo;
        if (sub_len <= 1) continue;
        if (sub_len <= 48) {
            insertionSort(E, slice[lo..hi]);
        } else if (next_from >= E.key_bytes or nextActiveByte(active_mask, next_from) == null) {
            std.mem.sortUnstable(E, slice[lo..hi], {}, E.lessPayload);
        } else {
            localMsdSort(E, slice[lo..hi], next_from, active_mask);
        }
    }
}

fn parallelPartitionByte(
    comptime E: type,
    src: []const E,
    dst: []E,
    byte_idx: usize,
    workers_in: usize,
    max_digit_opt: ?u8,
    counts_all: []usize,
    out_bucket_starts: *[256]usize,
    out_bucket_ends: *[256]usize,
) void {
    const w = @min(workers_in, @max(1, src.len / 2048));
    std.debug.assert(counts_all.len >= w * 256);

    var count_cursor: std.atomic.Value(usize) = .init(0);
    const CountTask = struct {
        src: []const E,
        counts_all: []usize,
        byte_idx: usize,
        workers: usize,
        cursor: *std.atomic.Value(usize),
        fn run(t: *@This()) void {
            while (true) {
                const idx = t.cursor.fetchAdd(1, .monotonic);
                if (idx >= t.workers) return;
                const lo = t.src.len / t.workers * idx + @min(idx, t.src.len % t.workers);
                const hi = t.src.len / t.workers * (idx + 1) + @min(idx + 1, t.src.len % t.workers);
                const c = t.counts_all[idx * 256 ..][0..256];
                @memset(c, 0);
                for (t.src[lo..hi]) |e| c[e.keyByte(t.byte_idx)] += 1;
            }
        }
    };

    var ctasks_buf: [256]CountTask = undefined;
    const ctasks = ctasks_buf[0..w];
    for (ctasks) |*t| {
        t.* = .{ .src = src, .counts_all = counts_all, .byte_idx = byte_idx, .workers = w, .cursor = &count_cursor };
    }
    spawnTasks(CountTask, ctasks, CountTask.run);

    var at: usize = 0;
    for (0..256) |b| {
        out_bucket_starts[b] = at;
        for (0..w) |wi| {
            const slot = &counts_all[wi * 256 + b];
            const cnt = slot.*;
            slot.* = at;
            at += cnt;
        }
        out_bucket_ends[b] = at;
    }

    const limit_b: usize = if (max_digit_opt) |md| @as(usize, md) + 1 else 256;
    var scatter_cursor: std.atomic.Value(usize) = .init(0);
    const ScatterTask = struct {
        src: []const E,
        dst: []E,
        counts_all: []usize,
        byte_idx: usize,
        limit_b: usize,
        workers: usize,
        cursor: *std.atomic.Value(usize),
        fn run(t: *@This()) void {
            const buf_cap = if (@sizeOf(E) <= 16) 4 else 2;
            while (true) {
                const idx = t.cursor.fetchAdd(1, .monotonic);
                if (idx >= t.workers) return;
                const lo = t.src.len / t.workers * idx + @min(idx, t.src.len % t.workers);
                const hi = t.src.len / t.workers * (idx + 1) + @min(idx + 1, t.src.len % t.workers);
                const c = t.counts_all[idx * 256 ..][0..256];
                var wbuf: [256][buf_cap]E = undefined;
                var wlen: [256]u8 = @splat(0);
                for (t.src[lo..hi]) |e| {
                    const b: usize = e.keyByte(t.byte_idx);
                    if (b >= t.limit_b) continue;
                    const pos_in_buf: usize = wlen[b];
                    wbuf[b][pos_in_buf] = e;
                    if (pos_in_buf + 1 == buf_cap) {
                        const out_at = c[b];
                        @memcpy(t.dst[out_at..][0..buf_cap], wbuf[b][0..buf_cap]);
                        c[b] = out_at + buf_cap;
                        wlen[b] = 0;
                    } else {
                        wlen[b] = @intCast(pos_in_buf + 1);
                    }
                }
                for (0..t.limit_b) |b| {
                    const rem: usize = wlen[b];
                    if (rem > 0) {
                        const out_at = c[b];
                        @memcpy(t.dst[out_at..][0..rem], wbuf[b][0..rem]);
                        c[b] = out_at + rem;
                    }
                }
            }
        }
    };

    var stasks_buf: [256]ScatterTask = undefined;
    const stasks = stasks_buf[0..w];
    for (stasks) |*t| {
        t.* = .{ .src = src, .dst = dst, .counts_all = counts_all, .byte_idx = byte_idx, .limit_b = limit_b, .workers = w, .cursor = &scatter_cursor };
    }
    spawnTasks(ScatterTask, stasks, ScatterTask.run);
}

const WorkUnit = struct {
    lo: usize,
    hi: usize,
    in_scratch: bool,
    next_byte: usize,
    all_equal_keys: bool,
};

fn collectParallelUnits(
    comptime E: type,
    entries: []E,
    scratch: []E,
    lo: usize,
    hi: usize,
    in_scratch: bool,
    byte_idx_in: usize,
    active_mask: u32,
    workers: usize,
    large_thresh: usize,
    keep_end: usize,
    counts_all: []usize,
    splits_left: *usize,
    units: *std.ArrayList(WorkUnit),
) void {
    if (lo >= keep_end) return;
    const len = hi - lo;
    if (len <= 1) return;
    const b_idx = nextActiveByte(active_mask, byte_idx_in) orelse {
        units.appendAssumeCapacity(.{ .lo = lo, .hi = hi, .in_scratch = in_scratch, .next_byte = E.key_bytes, .all_equal_keys = true });
        return;
    };
    if (splits_left.* == 0 or units.items.len + 256 > units.capacity) {
        units.appendAssumeCapacity(.{ .lo = lo, .hi = hi, .in_scratch = in_scratch, .next_byte = b_idx, .all_equal_keys = false });
        return;
    }
    splits_left.* -= 1;

    const src = if (in_scratch) scratch[lo..hi] else entries[lo..hi];
    const dst = if (in_scratch) entries[lo..hi] else scratch[lo..hi];
    var b_starts: [256]usize = undefined;
    var b_ends: [256]usize = undefined;
    parallelPartitionByte(E, src, dst, b_idx, workers, null, counts_all, &b_starts, &b_ends);

    const next_scratch = !in_scratch;
    const next_from = b_idx + 1;
    for (0..256) |b| {
        const sub_lo = lo + b_starts[b];
        if (sub_lo >= keep_end) break;
        const sub_hi = lo + b_ends[b];
        const sub_len = sub_hi - sub_lo;
        if (sub_len == 0) continue;
        if (sub_len == 1) {
            if (next_scratch) entries[sub_lo] = scratch[sub_lo];
            continue;
        }
        const can_recurse = sub_len > large_thresh and next_from < E.key_bytes and nextActiveByte(active_mask, next_from) != null and splits_left.* > 0 and units.items.len + 512 <= units.capacity;
        if (can_recurse) {
            collectParallelUnits(E, entries, scratch, sub_lo, sub_hi, next_scratch, next_from, active_mask, workers, large_thresh, keep_end, counts_all, splits_left, units);
        } else {
            units.appendAssumeCapacity(.{
                .lo = sub_lo,
                .hi = sub_hi,
                .in_scratch = next_scratch,
                .next_byte = next_from,
                .all_equal_keys = (nextActiveByte(active_mask, next_from) == null),
            });
        }
    }
}

/// Full parallel adaptive MSD radix sort. Preserves `entries` unchanged if any allocation fails.
pub fn sortEntries(
    comptime E: type,
    allocator: std.mem.Allocator,
    entries: []E,
    threads: usize,
) !void {
    if (entries.len < 2) return;
    const workers: usize = @min(@as(usize, 256), @min(entries.len, @max(@as(usize, 1), threads)));
    const active_mask = computeActiveMask(E, entries, workers);
    if (active_mask == 0) {
        if (!E.stable_input) std.mem.sortUnstable(E, entries, {}, E.lessPayload);
        return;
    }
    if (workers <= 1 or entries.len < 4096) {
        localMsdSort(E, entries, 0, active_mask);
        return;
    }

    const scratch = try allocator.alloc(E, entries.len);
    defer allocator.free(scratch);
    const counts_all = try allocator.alloc(usize, workers * 256);
    defer allocator.free(counts_all);

    const max_splits = maxParallelSplits(workers);
    var units: std.ArrayList(WorkUnit) = .empty;
    defer units.deinit(allocator);
    try units.ensureTotalCapacityPrecise(allocator, max_splits * 256);

    sortRangeWithScratch(E, entries, scratch, counts_all, &units, max_splits, active_mask, workers, entries.len);
}

/// Budget-aware parallel radix sort. Derives funded workers from `budget.available()`, stepping down cleanly
/// to zero-heap in-place `localMsdSort` when budget is tight. Preserves `entries` unchanged and rolls back all
/// charges on failure.
pub fn sortEntriesBudgeted(
    comptime E: type,
    gpa: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    entries: []E,
    threads: usize,
) !void {
    if (entries.len < 2) return;
    const w = fundedWorkersForSort(E, entries.len, threads, budget.available());
    if (w <= 1 or entries.len < 4096) {
        const active_mask = computeActiveMask(E, entries, 1);
        if (active_mask == 0) {
            if (!E.stable_input) std.mem.sortUnstable(E, entries, {}, E.lessPayload);
            return;
        }
        localMsdSort(E, entries, 0, active_mask);
        return;
    }
    var charged: core_memory.Charged = .{ .child = gpa, .budget = budget };
    try sortEntries(E, charged.allocator(), entries, w);
}

fn sortRangeWithScratch(
    comptime E: type,
    entries: []E,
    scratch: []E,
    counts_all: []usize,
    units: *std.ArrayList(WorkUnit),
    max_splits: usize,
    active_mask: u32,
    workers: usize,
    keep_end: usize,
) void {
    std.debug.assert(entries.len == scratch.len);
    var splits_left = max_splits;
    const large_thresh = @max(@as(usize, 65_536), entries.len / (2 * workers));
    collectParallelUnits(E, entries, scratch, 0, entries.len, false, 0, active_mask, workers, large_thresh, keep_end, counts_all, &splits_left, units);
    if (units.items.len == 0) return;

    var cursor: std.atomic.Value(usize) = .init(0);
    const BucketSortTask = struct {
        entries: []E,
        scratch: []E,
        units: []const WorkUnit,
        active_mask: u32,
        keep_end: usize,
        cursor: *std.atomic.Value(usize),
        fn run(t: *@This()) void {
            while (true) {
                const idx = t.cursor.fetchAdd(1, .monotonic);
                if (idx >= t.units.len) return;
                const u = t.units[idx];
                const buf = if (u.in_scratch) t.scratch[u.lo..u.hi] else t.entries[u.lo..u.hi];
                if (u.all_equal_keys) {
                    if (!E.stable_input) std.mem.sortUnstable(E, buf, {}, E.lessPayload);
                } else {
                    localMsdSort(E, buf, u.next_byte, t.active_mask);
                }
                if (u.in_scratch) {
                    const copy_hi = @min(u.hi, t.keep_end);
                    if (copy_hi > u.lo) @memcpy(t.entries[u.lo..copy_hi], buf[0 .. copy_hi - u.lo]);
                }
            }
        }
    };

    var tasks_buf: [256]BucketSortTask = undefined;
    const tw = @min(workers, units.items.len);
    for (tasks_buf[0..tw]) |*t| t.* = .{
        .entries = entries,
        .scratch = scratch,
        .units = units.items,
        .active_mask = active_mask,
        .keep_end = keep_end,
        .cursor = &cursor,
    };
    spawnTasks(BucketSortTask, tasks_buf[0..tw], BucketSortTask.run);
}

/// Parallel Top-K MSD radix selection + sort. Orders the smallest `keep` entries into `entries[0..keep]`
/// (using `(normalized key, payload)` tie-breaking) and returns `keep`. Preserves `entries` unchanged on allocation failure.
pub fn selectTopK(
    comptime E: type,
    allocator: std.mem.Allocator,
    entries: []E,
    keep_in: usize,
    threads: usize,
) !usize {
    const keep = @min(keep_in, entries.len);
    if (keep == 0) return 0;
    if (keep >= entries.len) {
        try sortEntries(E, allocator, entries, threads);
        return entries.len;
    }

    const workers: usize = @min(@as(usize, 256), @min(entries.len, @max(@as(usize, 1), threads)));
    const active_mask = computeActiveMask(E, entries, workers);
    const b0 = nextActiveByte(active_mask, 0) orelse {
        if (!E.stable_input) std.mem.sortUnstable(E, entries, {}, E.lessPayload);
        return keep;
    };

    if (workers <= 1 or entries.len < 4096 or keep *| 2 >= entries.len) {
        if (workers <= 1 or entries.len < 4096) {
            _ = nthElementMsd(E, entries, keep - 1);
            localMsdSort(E, entries[0..keep], 0, active_mask);
            return keep;
        }
        try sortEntries(E, allocator, entries, threads);
        return keep;
    }

    const counts_all = try allocator.alloc(usize, @as(usize, workers) * @as(usize, 256));
    var freed_counts = false;
    defer if (!freed_counts) allocator.free(counts_all);

    var b_starts: [256]usize = undefined;
    var b_ends: [256]usize = undefined;

    const w0 = @min(workers, @max(1, entries.len / 2048));
    var hist_cursor: std.atomic.Value(usize) = .init(0);
    const HistTask = struct {
        src: []const E,
        counts_all: []usize,
        byte_idx: usize,
        workers: usize,
        cursor: *std.atomic.Value(usize),
        fn run(t: *@This()) void {
            while (true) {
                const idx = t.cursor.fetchAdd(1, .monotonic);
                if (idx >= t.workers) return;
                const lo = t.src.len / t.workers * idx + @min(idx, t.src.len % t.workers);
                const hi = t.src.len / t.workers * (idx + 1) + @min(idx + 1, t.src.len % t.workers);
                const c = t.counts_all[idx * 256 ..][0..256];
                @memset(c, 0);
                for (t.src[lo..hi]) |e| c[e.keyByte(t.byte_idx)] += 1;
            }
        }
    };
    var htasks_buf: [256]HistTask = undefined;
    for (htasks_buf[0..w0]) |*t| t.* = .{
        .src = entries,
        .counts_all = counts_all,
        .byte_idx = b0,
        .workers = w0,
        .cursor = &hist_cursor,
    };
    spawnTasks(HistTask, htasks_buf[0..w0], HistTask.run);

    var at: usize = 0;
    var b_cut: usize = 255;
    for (0..256) |b| {
        b_starts[b] = at;
        for (0..w0) |wi| {
            const slot = &counts_all[wi * 256 + b];
            const cnt = slot.*;
            slot.* = at;
            at += cnt;
        }
        b_ends[b] = at;
        if (at >= keep and b_cut == 255) {
            b_cut = b;
            break;
        }
    }

    const max_splits = maxParallelSplits(workers);
    var units: std.ArrayList(WorkUnit) = .empty;
    defer units.deinit(allocator);
    try units.ensureTotalCapacityPrecise(allocator, max_splits * 256);

    const pruned_n = b_ends[b_cut];
    if (pruned_n * 3 >= entries.len * 2) {
        const scratch = try allocator.alloc(E, entries.len);
        defer allocator.free(scratch);
        sortRangeWithScratch(E, entries, scratch, counts_all, &units, max_splits, active_mask, workers, keep);
        return keep;
    }

    const kept = try allocator.alloc(E, pruned_n);
    defer allocator.free(kept);

    var sp_cursor: std.atomic.Value(usize) = .init(0);
    const ScatterPrunedTask = struct {
        src: []const E,
        dst: []E,
        counts_all: []usize,
        byte_idx: usize,
        b_cut: usize,
        workers: usize,
        cursor: *std.atomic.Value(usize),
        fn run(t: *@This()) void {
            const buf_cap = if (@sizeOf(E) <= 16) 4 else 2;
            while (true) {
                const idx = t.cursor.fetchAdd(1, .monotonic);
                if (idx >= t.workers) return;
                const lo = t.src.len / t.workers * idx + @min(idx, t.src.len % t.workers);
                const hi = t.src.len / t.workers * (idx + 1) + @min(idx + 1, t.src.len % t.workers);
                const c = t.counts_all[idx * 256 ..][0..256];
                var wbuf: [256][buf_cap]E = undefined;
                var wlen: [256]u8 = @splat(0);
                for (t.src[lo..hi]) |e| {
                    const b: usize = e.keyByte(t.byte_idx);
                    if (b > t.b_cut) continue;
                    const pos_in_buf: usize = wlen[b];
                    wbuf[b][pos_in_buf] = e;
                    if (pos_in_buf + 1 == buf_cap) {
                        const out_at = c[b];
                        @memcpy(t.dst[out_at..][0..buf_cap], wbuf[b][0..buf_cap]);
                        c[b] = out_at + buf_cap;
                        wlen[b] = 0;
                    } else {
                        wlen[b] = @intCast(pos_in_buf + 1);
                    }
                }
                for (0..t.b_cut + 1) |b| {
                    const rem: usize = wlen[b];
                    if (rem > 0) {
                        const out_at = c[b];
                        @memcpy(t.dst[out_at..][0..rem], wbuf[b][0..rem]);
                        c[b] = out_at + rem;
                    }
                }
            }
        }
    };
    var sptasks_buf: [256]ScatterPrunedTask = undefined;
    for (sptasks_buf[0..w0]) |*t| t.* = .{
        .src = entries,
        .dst = kept,
        .counts_all = counts_all,
        .byte_idx = b0,
        .b_cut = b_cut,
        .workers = w0,
        .cursor = &sp_cursor,
    };
    spawnTasks(ScatterPrunedTask, sptasks_buf[0..w0], ScatterPrunedTask.run);

    // Note: past this point zero allocations occur, so OOM cannot happen after `entries` is used as scratch.
    var splits_left = max_splits;
    const large_thresh = @max(@as(usize, 65_536), pruned_n / (2 * workers));
    const next_from = b0 + 1;
    for (0..b_cut + 1) |b| {
        const sub_lo = b_starts[b];
        const sub_hi = b_ends[b];
        const sub_len = sub_hi - sub_lo;
        if (sub_len == 0) continue;
        if (sub_len == 1) {
            continue;
        }
        const can_recurse = sub_len > large_thresh and next_from < E.key_bytes and nextActiveByte(active_mask, next_from) != null and splits_left > 0 and units.items.len + 512 <= units.capacity;
        if (can_recurse) {
            collectParallelUnits(E, kept, entries[0..pruned_n], sub_lo, sub_hi, false, next_from, active_mask, workers, large_thresh, keep, counts_all, &splits_left, &units);
        } else {
            units.appendAssumeCapacity(.{
                .lo = sub_lo,
                .hi = sub_hi,
                .in_scratch = false,
                .next_byte = next_from,
                .all_equal_keys = (nextActiveByte(active_mask, next_from) == null),
            });
        }
    }

    if (units.items.len > 0) {
        var cursor: std.atomic.Value(usize) = .init(0);
        const FinalBucketTask = struct {
            kept: []E,
            scratch: []E,
            units: []const WorkUnit,
            active_mask: u32,
            keep_end: usize,
            cursor: *std.atomic.Value(usize),
            fn run(t: *@This()) void {
                while (true) {
                    const idx = t.cursor.fetchAdd(1, .monotonic);
                    if (idx >= t.units.len) return;
                    const u = t.units[idx];
                    const buf = if (u.in_scratch) t.scratch[u.lo..u.hi] else t.kept[u.lo..u.hi];
                    if (u.all_equal_keys) {
                        if (!E.stable_input) std.mem.sortUnstable(E, buf, {}, E.lessPayload);
                    } else {
                        localMsdSort(E, buf, u.next_byte, t.active_mask);
                    }
                    if (u.in_scratch) {
                        const copy_hi = @min(u.hi, t.keep_end);
                        if (copy_hi > u.lo) @memcpy(t.kept[u.lo..copy_hi], buf[0 .. copy_hi - u.lo]);
                    }
                }
            }
        };
        var ftasks_buf: [256]FinalBucketTask = undefined;
        const tw = @min(workers, units.items.len);
        for (ftasks_buf[0..tw]) |*t| t.* = .{
            .kept = kept,
            .scratch = entries[0..pruned_n],
            .units = units.items,
            .active_mask = active_mask,
            .keep_end = keep,
            .cursor = &cursor,
        };
        spawnTasks(FinalBucketTask, ftasks_buf[0..tw], FinalBucketTask.run);
    }

    allocator.free(counts_all);
    freed_counts = true;
    parallelCopy(E, entries[0..keep], kept[0..keep], workers);
    return keep;
}

/// Budget-aware parallel Top-K selection + sort. Derives funded workers from `budget.available()`, stepping down
/// cleanly to zero-heap in-place `nthElementMsd` + `localMsdSort` when credit is tight. Preserves `entries`
/// unchanged and rolls back all charges on allocation failure.
pub fn selectTopKBudgeted(
    comptime E: type,
    gpa: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    entries: []E,
    keep_in: usize,
    threads: usize,
) !usize {
    const keep = @min(keep_in, entries.len);
    if (keep == 0) return 0;
    const w = fundedWorkersForSelect(E, entries.len, keep, threads, budget.available());
    if (w <= 1 or entries.len < 4096) {
        const active_mask = computeActiveMask(E, entries, 1);
        if (active_mask == 0) {
            if (!E.stable_input) std.mem.sortUnstable(E, entries, {}, E.lessPayload);
            return keep;
        }
        if (keep < entries.len) _ = nthElementMsd(E, entries, keep - 1);
        localMsdSort(E, entries[0..keep], 0, active_mask);
        return keep;
    }
    var charged: core_memory.Charged = .{ .child = gpa, .budget = budget };
    return selectTopK(E, charged.allocator(), entries, keep, w);
}

/// In-place O(N) single-worker MSD radix selection: partitions `slice` around `target_idx` (under total order `E.less`)
/// so all `slice[0 .. target_idx + 1]` are the `target_idx + 1` smallest items, and returns `slice[target_idx]`.
pub fn nthElementMsd(comptime E: type, slice: []E, target_idx: usize) E {
    std.debug.assert(target_idx < slice.len);
    var lo: usize = 0;
    var hi: usize = slice.len;
    var b_idx: usize = 0;
    while (hi - lo > 48 and b_idx < E.key_bytes) : (b_idx += 1) {
        var counts: [256]usize = @splat(0);
        for (slice[lo..hi]) |e| counts[e.keyByte(b_idx)] += 1;

        var acc: usize = 0;
        var b_cut: u8 = 0;
        var lt_count: usize = 0;
        for (counts, 0..) |c, b| {
            if (acc + c > target_idx - lo) {
                b_cut = @intCast(b);
                lt_count = acc;
                break;
            }
            acc += c;
        }
        const eq_count = counts[b_cut];
        if (eq_count == hi - lo) continue;

        var i: usize = lo;
        var left: usize = lo;
        var right: usize = hi;
        while (i < right) {
            const d = slice[i].keyByte(b_idx);
            if (d < b_cut) {
                std.mem.swap(E, &slice[i], &slice[left]);
                i += 1;
                left += 1;
            } else if (d > b_cut) {
                right -= 1;
                std.mem.swap(E, &slice[i], &slice[right]);
            } else {
                i += 1;
            }
        }
        lo += lt_count;
        hi = lo + eq_count;
    }
    if (hi - lo > 1) {
        if (hi - lo <= 48) {
            insertionSort(E, slice[lo..hi]);
        } else {
            var l = lo;
            var r = hi;
            var depth: usize = 64;
            var rng: u64 = 0x9e3779b97f4a7c15;
            while (r - l > 48) {
                if (depth == 0) {
                    std.mem.sortUnstable(E, slice[l..r], {}, E.lessPayload);
                    break;
                }
                depth -= 1;
                rng = rng *% 6364136223846793005 +% 1442695040888963407;
                const piv = slice[l + @as(usize, @intCast((rng >> 33) % (r - l)))];
                var ii = l;
                var ll = l;
                var rr = r;
                while (ii < rr) {
                    if (E.lessPayload({}, slice[ii], piv)) {
                        std.mem.swap(E, &slice[ii], &slice[ll]);
                        ii += 1;
                        ll += 1;
                    } else if (E.lessPayload({}, piv, slice[ii])) {
                        rr -= 1;
                        std.mem.swap(E, &slice[ii], &slice[rr]);
                    } else {
                        ii += 1;
                    }
                }
                if (target_idx < ll) {
                    r = ll;
                } else if (target_idx >= rr) {
                    l = rr;
                } else break;
            }
            if (r - l <= 48) insertionSort(E, slice[l..r]);
        }
    }
    return slice[target_idx];
}

test "scalar normalization preserves total order and round-trips fixed widths" {
    const testing = std.testing;
    const kinds = [_]rank.KeyKind{ .boolean, .i32, .i64, .i128, .u32, .u64, .float };
    var prng: std.Random.DefaultPrng = .init(0x517cc1b727220a95);
    const r = prng.random();

    for (kinds) |kind| {
        for ([_]bool{ false, true }) |nullable| {
            for ([_]bool{ false, true }) |desc| {
                for ([_]bool{ false, true }) |nulls_first| {
                    const bound: rank.BoundKey = .{ .kind = kind, .nullable = nullable, .descending = desc, .nulls_first = nulls_first };
                    const key: rank.RowSortKey = .{
                        .spec = .{ .passthrough = .{ .ci = 0 } },
                        .descending = desc,
                        .unsigned = kind == .u32 or kind == .u64,
                        .nulls_first = nulls_first,
                    };
                    for (0..400) |_| {
                        const a = randomTestCell(r, kind, nullable);
                        const b = randomTestCell(r, kind, nullable);
                        var ab: [32]u8 = undefined;
                        var bb: [32]u8 = undefined;
                        const alen = try encodeFixedWidth(kind, a, nullable, desc, nulls_first, &ab);
                        const blen = try encodeFixedWidth(kind, b, nullable, desc, nulls_first, &bb);
                        try testing.expectEqual(bound.fixedWidth().?, alen);
                        try testing.expectEqual(alen, blen);
                        try testing.expectEqual(rank.cellOrder(key, a, b), std.mem.order(u8, ab[0..alen], bb[0..blen]));

                        const da = decodeFixedWidth(kind, nullable, desc, nulls_first, ab[0..alen]);
                        try testing.expectEqual(std.math.Order.eq, rank.cellOrder(key, a, da));
                    }
                }
            }
        }
    }
    try testing.expectEqual(@as(f32, 0.0), unnormF32(normF32(-0.0)));
    try testing.expect(std.math.isNan(unnormF32(normF32(@bitCast(@as(u32, 0x7fc00001))))));
    try testing.expectEqual(normF32(@bitCast(@as(u32, 0x7fc00001))), normF32(@bitCast(@as(u32, 0xfff80005))));
    try testing.expectEqual(@as(f64, 0.0), unnormF64(normF64(-0.0)));
}

fn randomTestCell(r: std.Random, kind: rank.KeyKind, nullable: bool) rank.SortCell {
    if (nullable and r.int(u3) == 0) return .null;
    return switch (kind) {
        .boolean => .{ .int = r.int(u1) },
        .i32 => .{ .int = switch (r.int(u2)) {
            0 => std.math.minInt(i32),
            1 => std.math.maxInt(i32),
            else => r.int(i32),
        } },
        .u32 => .{ .int = if (r.boolean()) r.int(u32) else std.math.maxInt(u32) },
        .i64 => .{ .int = switch (r.int(u2)) {
            0 => std.math.minInt(i64),
            1 => std.math.maxInt(i64),
            else => r.int(i64),
        } },
        .u64 => .{ .int = if (r.boolean()) r.int(u64) else std.math.maxInt(u64) },
        .i128 => .{ .int = switch (r.int(u2)) {
            0 => std.math.minInt(i128),
            1 => std.math.maxInt(i128),
            else => r.int(i128),
        } },
        .float => .{ .float = @bitCast(switch (r.int(u3)) {
            0 => @as(u64, 0),
            1 => 0x8000000000000000,
            2 => 0x7ff0000000000000,
            3 => 0xfff0000000000000,
            4 => 0x7ff0000000000001,
            5 => 0xfff8000000000001,
            else => r.int(u64),
        }) },
        .string => unreachable,
    };
}

fn verifyEntrySort(comptime E: type, comptime init_row_mode: bool) !void {
    const testing = std.testing;
    const n: usize = 6000;
    const orig = try testing.allocator.alloc(E, n);
    defer testing.allocator.free(orig);
    var prng: std.Random.DefaultPrng = .init(0x94d049bb133111eb ^ E.key_bytes);
    const r = prng.random();

    for (orig, 0..) |*e, i| {
        var bytes: [E.key_bytes]u8 = @splat(0);
        bytes[0] = 0x42; // constant MSB skipped by active_mask
        bytes[1] = if (i % 3 == 0) 0x05 else @intCast((i * 13) % 7);
        r.bytes(bytes[2..]);
        if (i % 17 == 0) @memset(bytes[2..], 0x7f); // dense ties
        if (init_row_mode) {
            e.* = E.initRow(bytes, @intCast(i));
        } else {
            const pos = packPos(.{ .file = @intCast(i % 5), .rg = @intCast(i % 7), .ord = @intCast(n - i) });
            e.* = E.initPos(bytes, pos);
        }
    }

    const expected = try testing.allocator.dupe(E, orig);
    defer testing.allocator.free(expected);
    std.mem.sort(E, expected, {}, E.less);

    for ([_]usize{ 1, 2, 3, 5, 16 }) |th| {
        const copy = try testing.allocator.dupe(E, orig);
        defer testing.allocator.free(copy);
        try sortEntries(E, testing.allocator, copy, th);
        try testing.expectEqualSlices(E, expected, copy);
    }

    // Funded budget transitions: full parallel -> narrower parallel -> in-place j1 fallback
    const full_w = fundedWorkersForSort(E, n, 16, std.math.maxInt(usize));
    try testing.expectEqual(@as(usize, 16), full_w);
    for ([_]usize{ std.math.maxInt(usize), sortWorkBytes(E, n, 3), sortWorkBytes(E, n, 2), 64, 0 }) |limit| {
        var budget: core_memory.SharedBudget = .{ .limit = limit };
        const copy = try testing.allocator.dupe(E, orig);
        defer testing.allocator.free(copy);
        try sortEntriesBudgeted(E, testing.allocator, &budget, copy, 16);
        try testing.expectEqualSlices(E, expected, copy);
        try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    }
}

test "radix sort covers all compact entry layouts, odd worker counts, and funded budget transitions" {
    try verifyEntrySort(Key64Row32, true);
    try verifyEntrySort(Key96Row32, true);
    try verifyEntrySort(Key128Row32, true);
    try verifyEntrySort(Key192Row32, true);
    try verifyEntrySort(Key64Pos64, false);
    try verifyEntrySort(Key128Pos64, false);
    try verifyEntrySort(Key192Pos64, false);
}

test "radix sort OOM preserves input unchanged and survives spawn failures" {
    const testing = std.testing;
    const n: usize = 4200;
    const orig = try testing.allocator.alloc(Key96Row32, n);
    defer testing.allocator.free(orig);
    for (orig, 0..) |*e, i| {
        var bytes: [12]u8 = @splat(0);
        bytes[0] = @intCast((i * 19) % 11);
        bytes[1] = @intCast((i * 7) % 5);
        std.mem.writeInt(u64, bytes[4..12], (@as(u64, i) *% 6364136223846793005), .big);
        e.* = Key96Row32.initRow(bytes, @intCast(i));
    }
    const expected = try testing.allocator.dupe(Key96Row32, orig);
    defer testing.allocator.free(expected);
    std.mem.sort(Key96Row32, expected, {}, Key96Row32.less);

    const Fail = struct {
        fn run(a: std.mem.Allocator, seed: []const Key96Row32) !void {
            const copy = try a.dupe(Key96Row32, seed);
            defer a.free(copy);
            sortEntries(Key96Row32, a, copy, 4) catch |err| {
                for (seed, copy) |want, got| try testing.expectEqual(want.row, got.row);
                return err;
            };
        }
    };
    try testing.checkAllAllocationFailures(testing.allocator, Fail.run, .{orig});

    test_stack_size = spawn.Pool.stack_size * 2;
    defer test_stack_size = null;
    spawn.injectFailureAfter(1);
    defer spawn.resetFailure();
    const copy = try testing.allocator.dupe(Key96Row32, orig);
    defer testing.allocator.free(copy);
    try sortEntries(Key96Row32, testing.allocator, copy, 4);
    try testing.expect(spawn.failuresInjected() > 0);
    try testing.expectEqualSlices(Key96Row32, expected, copy);
}

test "selectTopK and selectTopKBudgeted match full sort across worker counts, cutoff ties, and oom" {
    const testing = std.testing;
    const n: usize = 12_000;
    const orig = try testing.allocator.alloc(Key128Pos64, n);
    defer testing.allocator.free(orig);
    for (orig, 0..) |*e, i| {
        var bytes: [16]u8 = @splat(0);
        bytes[0] = @intCast((i * 7) % 12);
        bytes[1] = @intCast((i * 31) % 13);
        const low: u64 = if (i % 5 == 0) 777 else @as(u64, (i * 2654435761) & 0xffffffff);
        std.mem.writeInt(u64, bytes[8..16], low, .big);
        const pos = packPos(.{ .file = @intCast(i % 3), .rg = @intCast(i % 5), .ord = @intCast(n - i) });
        e.* = Key128Pos64.initPos(bytes, pos);
    }

    const expected = try testing.allocator.dupe(Key128Pos64, orig);
    defer testing.allocator.free(expected);
    std.mem.sortUnstable(Key128Pos64, expected, {}, Key128Pos64.less);

    for ([_]usize{ 0, 1, 517, 2500, n, n + 50 }) |k_req| {
        const want_k = @min(k_req, n);
        for ([_]usize{ 1, 3, 5, 16 }) |th| {
            const copy = try testing.allocator.dupe(Key128Pos64, orig);
            defer testing.allocator.free(copy);
            const got_k = try selectTopK(Key128Pos64, testing.allocator, copy, k_req, th);
            try testing.expectEqual(want_k, got_k);
            try testing.expectEqualSlices(Key128Pos64, expected[0..want_k], copy[0..want_k]);
        }
    }

    for ([_]usize{ std.math.maxInt(usize), selectWorkBytes(Key128Pos64, n, 517, 3), 0 }) |limit| {
        var budget: core_memory.SharedBudget = .{ .limit = limit };
        const copy = try testing.allocator.dupe(Key128Pos64, orig);
        defer testing.allocator.free(copy);
        const got_k = try selectTopKBudgeted(Key128Pos64, testing.allocator, &budget, copy, 517, 16);
        try testing.expectEqual(@as(usize, 517), got_k);
        try testing.expectEqualSlices(Key128Pos64, expected[0..517], copy[0..517]);
        try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    }

    const Fail = struct {
        fn run(a: std.mem.Allocator, seed: []const Key128Pos64) !void {
            const copy = try a.dupe(Key128Pos64, seed);
            defer a.free(copy);
            _ = selectTopK(Key128Pos64, a, copy, 517, 4) catch |err| {
                for (seed, copy) |want, got| try testing.expectEqual(want.pos, got.pos);
                return err;
            };
        }
    };
    try testing.checkAllAllocationFailures(testing.allocator, Fail.run, .{orig[0..4200]});
}

test "encodeOrdered writes the bytes encodeFixedWidth writes for the same cell, either direction" {
    var want: [17]u8 = undefined;
    var got: [16]u8 = undefined;
    for ([_]bool{ false, true }) |desc| {
        for ([_]i32{ std.math.minInt(i32), -1, 0, 1, std.math.maxInt(i32) }) |v| {
            const n = try encodeFixedWidth(.i32, .{ .int = v }, false, desc, false, &want);
            encodeOrdered(i32, v, false, desc, &got);
            try std.testing.expectEqualSlices(u8, want[0..n], got[0..4]);
        }
        for ([_]i64{ std.math.minInt(i64), -7, 0, 9, std.math.maxInt(i64) }) |v| {
            const n = try encodeFixedWidth(.i64, .{ .int = v }, false, desc, false, &want);
            encodeOrdered(i64, v, false, desc, &got);
            try std.testing.expectEqualSlices(u8, want[0..n], got[0..8]);
        }
        for ([_]i128{ std.math.minInt(i128), -3, 0, 5, std.math.maxInt(i128) }) |v| {
            const n = try encodeFixedWidth(.i128, .{ .int = v }, false, desc, false, &want);
            encodeOrdered(i128, v, false, desc, &got);
            try std.testing.expectEqualSlices(u8, want[0..n], got[0..16]);
        }
        for ([_]f64{ -std.math.inf(f64), -1.5, -0.0, 0.0, 2.25, std.math.inf(f64), std.math.nan(f64) }) |v| {
            const n = try encodeFixedWidth(.float, .{ .float = v }, false, desc, false, &want);
            encodeOrdered(f64, v, false, desc, &got);
            try std.testing.expectEqualSlices(u8, want[0..n], got[0..8]);
        }
        // An unsigned column keeps its bits: the INT32 and INT64 lanes carry them.
        for ([_]u32{ 0, 1, 0x8000_0000, 0xffff_ffff }) |v| {
            const n = try encodeFixedWidth(.u32, .{ .int = v }, false, desc, false, &want);
            encodeOrdered(i32, @bitCast(v), true, desc, &got);
            try std.testing.expectEqualSlices(u8, want[0..n], got[0..4]);
        }
        for ([_]u64{ 0, 1, 1 << 63, std.math.maxInt(u64) }) |v| {
            const n = try encodeFixedWidth(.u64, .{ .int = v }, false, desc, false, &want);
            encodeOrdered(i64, @bitCast(v), true, desc, &got);
            try std.testing.expectEqualSlices(u8, want[0..n], got[0..8]);
        }
        // A float32 is ordered at its own width.
        var f: [4]u8 = undefined;
        encodeOrdered(f32, -2.5, false, desc, &f);
        const bits = std.mem.readInt(u32, &f, .big);
        try std.testing.expectEqual(normF32(-2.5) ^ (if (desc) @as(u32, 0xffff_ffff) else 0), bits);
    }
}

test "encodeNullCell writes the marker and a null cell's zero bytes, a value cell only its marker" {
    var dst: [6]u8 = @splat(0xaa);
    var at: usize = 0;
    try std.testing.expect(encodeNullCell(&dst, &at, true, true, true, 4));
    try std.testing.expectEqualSlices(u8, &.{ 0, 0, 0, 0, 0, 0xaa }, &dst);
    try std.testing.expectEqual(@as(usize, 5), at);
    at = 0;
    try std.testing.expect(!encodeNullCell(&dst, &at, true, false, true, 4));
    try std.testing.expectEqual(@as(u8, 1), dst[0]);
    try std.testing.expectEqual(@as(usize, 1), at);
    at = 0;
    try std.testing.expect(!encodeNullCell(&dst, &at, false, false, false, 4));
    try std.testing.expectEqual(@as(usize, 0), at);
}
