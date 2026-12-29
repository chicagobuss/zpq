//! Streaming BYTE_STREAM_SPLIT decoder: transposes byte planes per tile or per kept row without allocating a full page.
const std = @import("std");
const native_endian = @import("builtin").cpu.arch.endian();

// Explicit 128-bit pairwise shuffles (`vpunpck*`/`punpck*`): LLVM lowered `std.simd.interlace` on
// 4 and 8 planes to 1,178 / 2,169 bytes of broadcast, blend, and spill code.
fn zip(comptime T: type, a: @Vector(16, u8), b: @Vector(16, u8)) [2]@Vector(16, u8) {
    const M = 16 / @sizeOf(T);
    const x: @Vector(M, T), const y: @Vector(M, T) = .{ @bitCast(a), @bitCast(b) };
    const lo, const hi = comptime blk: {
        var l: [M]i32 = undefined;
        var h: [M]i32 = undefined;
        for (0..M / 2) |k| {
            l[2 * k], l[2 * k + 1] = .{ @intCast(k), ~@as(i32, @intCast(k)) };
            h[2 * k], h[2 * k + 1] = .{ @intCast(M / 2 + k), ~@as(i32, @intCast(M / 2 + k)) };
        }
        break :blk .{ l, h };
    };
    return .{ @bitCast(@shuffle(T, x, y, lo)), @bitCast(@shuffle(T, x, y, hi)) };
}
fn interleave(comptime W: usize, p: [W]@Vector(16, u8)) [W]@Vector(16, u8) {
    if (comptime W == 2) return zip(u8, p[0], p[1]);
    const H = W / 2;
    const a, const b = .{ interleave(H, p[0..H].*), interleave(H, p[H..W].*) };
    var out: [W]@Vector(16, u8) = undefined;
    inline for (0..H) |k| out[2 * k ..][0..2].* = zip(if (W == 4) u16 else u32, a[k], b[k]);
    return out;
}
fn unsplitFixed(comptime W: usize, dst: []u8, src: []const u8, total: usize, start: usize, count: usize) void {
    const N = 16;
    var i: usize = 0;
    while (i + N <= count) : (i += N) {
        var planes: [W]@Vector(N, u8) = undefined;
        inline for (0..W) |j| planes[j] = src[j * total + start + i ..][0..N].*;
        const out = interleave(W, planes);
        inline for (0..W) |k| dst[i * W + k * N ..][0..N].* = out[k];
    }
    while (i < count) : (i += 1) inline for (0..W) |j| {
        dst[i * W + j] = src[j * total + start + i];
    };
}
pub fn unsplitBytes(dst: []u8, src: []const u8, total: usize, start: usize, count: usize, width: usize) void {
    std.debug.assert(dst.len == count * width);
    switch (width) {
        1 => @memcpy(dst, src[start..][0..count]),
        inline 2, 4, 8 => |w| unsplitFixed(w, dst, src, total, start, count),
        else => {
            var at: usize = 0;
            while (at < count) {
                const n = @min(512, count - at);
                for (0..width) |j| for (src[j * total + start + at ..][0..n], 0..) |b, i| {
                    dst[(at + i) * width + j] = b;
                };
                at += n;
            }
        },
    }
}
/// Reads up to 64 bits from `bits` starting at bit offset `off`, masked to `n` bits when `n < 64`.
pub fn readWord(bits: []const u64, off: usize, n: usize) u64 {
    const w = off / 64;
    const s: u6 = @intCast(off % 64);
    var v = bits[w] >> s;
    if (s != 0 and w + 1 < bits.len) v |= bits[w + 1] << @intCast(@as(u7, 64) - s);
    return if (n >= 64) v else v & ((@as(u64, 1) << @intCast(n)) - 1);
}
pub const Decoder = struct {
    bytes: []const u8,
    width: usize,
    total: usize,
    pos: usize = 0,

    pub fn init(encoded: []const u8, width: usize) error{UnexpectedPage}!Decoder {
        if (width == 0 or encoded.len % width != 0) return error.UnexpectedPage;
        return .{ .bytes = encoded, .width = width, .total = encoded.len / width };
    }
    pub fn decodeBytes(self: *Decoder, dst: []u8, n: usize) error{UnexpectedPage}!void {
        if (n > self.total - self.pos) return error.UnexpectedPage;
        unsplitBytes(dst, self.bytes, self.total, self.pos, n, self.width);
        self.pos += n;
    }
    pub fn skip(self: *Decoder, n: usize) error{UnexpectedPage}!void {
        if (n > self.total - self.pos) return error.UnexpectedPage;
        self.pos += n;
    }
    pub fn readValue(self: *const Decoder, comptime T: type, idx: usize) T {
        var raw: [@sizeOf(T)]u8 = undefined;
        inline for (0..@sizeOf(T)) |j| raw[j] = self.bytes[j * self.total + idx];
        return @bitCast(std.mem.readInt(@Int(.unsigned, @bitSizeOf(T)), &raw, .little));
    }
    pub fn decodeValues(self: *Decoder, comptime T: type, dest: []T) usize {
        const n = @min(dest.len, self.total - self.pos);
        if (native_endian == .little) {
            unsplitFixed(@sizeOf(T), std.mem.sliceAsBytes(dest[0..n]), self.bytes, self.total, self.pos, n);
        } else for (dest[0..n], self.pos..) |*slot, i| slot.* = self.readValue(T, i);
        self.pos += n;
        return n;
    }
    pub fn decodeSlices(self: *Decoder, arena: std.mem.Allocator, dest: [][]const u8) error{OutOfMemory}!usize {
        const n = @min(dest.len, self.total - self.pos);
        const buf = try arena.alloc(u8, n * self.width);
        unsplitBytes(buf, self.bytes, self.total, self.pos, n, self.width);
        for (dest[0..n], 0..) |*slot, i| slot.* = buf[i * self.width ..][0..self.width];
        self.pos += n;
        return n;
    }
};

test "byte_stream_split: widths, tails, uneven tiles, skips, readValue, and readWord" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Malformed buffers.
    try t.expectError(error.UnexpectedPage, Decoder.init(&.{ 1, 2, 3, 4 }, 0));
    try t.expectError(error.UnexpectedPage, Decoder.init(&.{ 1, 2, 3, 4 }, 3));

    const widths = [_]usize{ 1, 2, 3, 4, 5, 7, 8, 12, 16 };
    const counts = [_]usize{ 0, 1, 2, 3, 7, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 384, 512, 513, 1025 };
    for (widths) |w| {
        for (counts) |cnt| {
            const plain = try a.alloc(u8, cnt * w);
            const enc = try a.alloc(u8, cnt * w);
            for (0..cnt) |i| for (0..w) |j| {
                const b: u8 = @truncate(i *% 37 +% j *% 13 +% w *% 7 +% 3);
                plain[i * w + j] = b;
                enc[j * cnt + i] = b;
            };
            const got = try a.alloc(u8, cnt * w);
            unsplitBytes(got, enc, cnt, 0, cnt, w);
            try t.expectEqualSlices(u8, plain, got);

            // Uneven multi-tile reads + skips + EOF guards.
            var d = try Decoder.init(enc, w);
            var at: usize = 0;
            const steps = [_]usize{ 1, 5, 16, 17, 3, 32, 64, 600 };
            var si: usize = 0;
            while (at < cnt) : (si += 1) {
                const take = @min(steps[si % steps.len], cnt - at);
                if (si % 4 == 1) {
                    try d.skip(take);
                } else {
                    const dst = try a.alloc(u8, take * w);
                    try d.decodeBytes(dst, take);
                    try t.expectEqualSlices(u8, plain[at * w ..][0 .. take * w], dst);
                }
                at += take;
            }
            var extra: [16]u8 = undefined;
            try t.expectError(error.UnexpectedPage, d.decodeBytes(extra[0..w], 1));
            try t.expectError(error.UnexpectedPage, d.skip(1));

            // decodeSlices.
            var ds = try Decoder.init(enc, w);
            const slices = try a.alloc([]const u8, cnt);
            try t.expectEqual(cnt, try ds.decodeSlices(a, slices));
            for (slices, 0..) |sl, i| try t.expectEqualSlices(u8, plain[i * w ..][0..w], sl);
        }
    }

    // Typed decodeValues + readValue for i32, i64, f32, f64.
    inline for (.{ i32, i64, f32, f64 }) |T| {
        const w = @sizeOf(T);
        const cnt = 131;
        const vals = try a.alloc(T, cnt);
        const enc = try a.alloc(u8, cnt * w);
        for (vals, 0..) |*v, i| {
            const raw: [w]u8 = if (T == f32)
                std.mem.toBytes(@as(f32, @floatFromInt(i)) * -1.25)
            else if (T == f64)
                std.mem.toBytes(@as(f64, @floatFromInt(i)) * 3.125)
            else
                std.mem.toBytes(@as(T, @intCast(i)) *% -1001);
            v.* = @bitCast(raw);
            for (0..w) |j| enc[j * cnt + i] = raw[j];
        }
        var d = try Decoder.init(enc, w);
        const out = try a.alloc(T, cnt);
        try t.expectEqual(@as(usize, 19), d.decodeValues(T, out[0..19]));
        try t.expectEqual(cnt - 19, d.decodeValues(T, out[19..]));
        try t.expectEqualSlices(T, vals, out);
        for (vals, 0..) |v, i| {
            const U = @Int(.unsigned, @bitSizeOf(T));
            try t.expectEqual(@as(U, @bitCast(v)), @as(U, @bitCast(d.readValue(T, i))));
        }
    }

    // readWord across unaligned offsets and end-of-slice.
    const words = [_]u64{ 0xdead_beef_cafe_babe, 0x0123_4567_89ab_cdef };
    for ([_]usize{ 0, 1, 37, 63, 64, 65, 100, 127 }) |off| {
        for ([_]usize{ 1, 13, 63, 64 }) |n| {
            const len = @min(n, 128 - off);
            var expect: u64 = 0;
            for (0..len) |b| {
                const bit = (words[(off + b) / 64] >> @intCast((off + b) % 64)) & 1;
                expect |= bit << @intCast(b);
            }
            try t.expectEqual(expect, readWord(&words, off, len));
        }
    }
}
