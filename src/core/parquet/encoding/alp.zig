//! ALP encoding (Adaptive Lossless floating-Point, id 10), for FLOAT and DOUBLE. Reading only.
//!
//! A decimal like 12.34 is stored as the integer 1234 and two powers of ten. What no such integer gives back bit for
//! bit is an exception and stored as it is. The layout, from parquet-format 2.14.0, `AlpEncoding.md`:
//!
//!   page     := <header> <offset>* <vector>*
//!   header   := <compression mode, u8: 0> <integer encoding, u8: 0> <log2 of the values per vector, u8: 3..15>
//!               <number of values, i32>
//!   offset   := <u32: where the vector begins, counted from the first offset>
//!   vector   := <exponent, u8> <factor, u8> <number of exceptions, u16> <smallest integer, i32 or i64> <bit width, u8>
//!               <integers less the smallest, bit-packed, low bit first> <u16: position of an exception>*
//!               <exception, as in PLAIN>*
//!
//! A value is `integer * 10^factor * 10^-exponent`: two multiplications, each rounded, in the column's own precision.
//! For FLOAT the text doesn't say which precision; Arrow C++ and arrow-rs also take 32 bits.
//!
//! Vectors decode straight into the caller's destination, from any value on. So a page needs no memory of its own, also
//! one that claims billions of values in a few bytes.

const std = @import("std");
const builtin = @import("builtin");
const readLe = @import("../../bytes.zig").readLe;

pub const Error = error{
    /// A way of compressing that the format doesn't have yet.
    UnsupportedEncoding,
    InvalidHeader,
    InvalidVector,
};

const header_bytes = 7;

pub fn Decoder(comptime T: type) type {
    const max_exponent = switch (T) {
        f32 => 10,
        f64 => 18,
        else => @compileError("ALP only supports f32 / f64"),
    };
    const U = @Int(.unsigned, @bitSizeOf(T));
    const size = @sizeOf(T);
    const up = powersOfTen(T, max_exponent, "");
    const down = powersOfTen(T, max_exponent, "-");

    return struct {
        const Self = @This();

        /// The offsets and the vectors.
        body: []const u8,
        per_vector: usize,
        len: usize,
        pos: usize = 0,

        /// `max_values`: how many the page can have, by its own header. A page without any value may have no bytes.
        pub fn init(encoded: []const u8, max_values: usize) Error!Self {
            if (encoded.len == 0) return .{ .body = encoded, .per_vector = 8, .len = 0 };
            if (encoded.len < header_bytes) return error.InvalidHeader;
            if (encoded[0] != 0 or encoded[1] != 0) return error.UnsupportedEncoding;
            if (encoded[2] < 3 or encoded[2] > 15) return error.InvalidHeader;
            const len = std.math.cast(usize, readLe(i32, encoded[3..7])) orelse return error.InvalidHeader;
            if (len > max_values) return error.InvalidHeader;
            const s: Self = .{
                .body = encoded[header_bytes..],
                .per_vector = @as(usize, 1) << @intCast(encoded[2]),
                .len = len,
            };
            const vectors = s.vectorCount();
            if (s.body.len / 4 < vectors) return error.InvalidHeader;
            if ((if (vectors == 0) s.body.len else s.offset(0)) != 4 * vectors) return error.InvalidHeader;
            return s;
        }

        pub fn decode(self: *Self, dest: []T) Error!usize {
            const n = @min(dest.len, self.len - self.pos);
            var done: usize = 0;
            while (done < n) {
                const v = try self.vector(self.pos / self.per_vector);
                const from = self.pos % self.per_vector;
                const part = dest[done..][0..@min(n - done, v.len - from)];
                v.unpack(from, part);
                try v.patch(from, part);
                self.pos += part.len;
                done += part.len;
            }
            return n;
        }

        /// Go on past `n` values, or as many as are left. Returns how many that were. The vectors aren't looked at.
        pub fn skip(self: *Self, n: usize) usize {
            const some = @min(n, self.len - self.pos);
            self.pos += some;
            return some;
        }

        fn vectorCount(self: *const Self) usize {
            return std.math.divCeil(usize, self.len, self.per_vector) catch unreachable;
        }

        fn offset(self: *const Self, i: usize) usize {
            return readLe(u32, self.body[4 * i ..][0..4]);
        }

        /// Vector `i`, whose every size has been checked: it fills the bytes up to the next one exactly.
        fn vector(self: *const Self, i: usize) Error!Vector {
            const start = self.offset(i);
            const end = if (i + 1 < self.vectorCount()) self.offset(i + 1) else self.body.len;
            if (start < 4 * self.vectorCount() or start > end or end > self.body.len) return error.InvalidVector;
            if (end - start < Vector.info_bytes) return error.InvalidVector;
            const info = self.body[start..][0..Vector.info_bytes];
            const v: Vector = .{
                .len = @min(self.per_vector, self.len - i * self.per_vector),
                .exponent = info[0],
                .factor = info[1],
                .exceptions = readLe(u16, info[2..4]),
                .smallest = readLe(U, info[4..][0..size]),
                .width = info[4 + size],
                .bytes = self.body[start + Vector.info_bytes ..],
            };
            if (v.exponent > max_exponent or v.factor > v.exponent) return error.InvalidVector;
            if (v.width > @bitSizeOf(T) or v.exceptions > v.len) return error.InvalidVector;
            const stored = Vector.info_bytes + v.packedBytes() + v.exceptions * @as(usize, 2 + size);
            if (stored != end - start) return error.InvalidVector;
            return v;
        }

        const Vector = struct {
            const info_bytes = 4 + size + 1;

            len: usize,
            exponent: u8,
            factor: u8,
            exceptions: u16,
            smallest: U,
            width: u8,
            /// From its first packed integer to the end of the page: more than its own, so that a wide read at its end
            /// seldom needs a copy.
            bytes: []const u8,

            fn packedBytes(v: Vector) usize {
                return (v.len * v.width + 7) / 8;
            }

            /// The values from `from` on, with whatever the integers give where an exception belongs.
            fn unpack(v: Vector, from: usize, dest: []T) void {
                // The most that `eights` reads for one group of eight.
                const span = 7 * @as(usize, v.width) / 8 + 9;
                var k: usize = 0;
                while (k < dest.len) {
                    const at = from + k;
                    const src = v.bytes[at / 8 * v.width ..];
                    const whole = if (at % 8 == 0) (dest.len - k) / 8 else 0;
                    if (whole > 0 and src.len >= span) {
                        // Without a width all groups lie at the same place.
                        const groups = @min(whole, (src.len - span) / @max(1, v.width) + 1);
                        const n = 8 * if (v.width == 0) whole else groups;
                        v.eights(src, dest[k..][0..n]);
                        k += n;
                        continue;
                    }
                    // A group that begins or ends outside `dest`, or too close to the page's end for a wide read.
                    var copy: [7 * 64 / 8 + 9]u8 = @splat(0);
                    const n = @min(src.len, v.width);
                    @memcpy(copy[0..n], src[0..n]);
                    var group: [8]T = undefined;
                    v.eights(&copy, &group);
                    const part = dest[k..][0..@min(8 - at % 8, dest.len - k)];
                    @memcpy(part, group[at % 8 ..][0..part.len]);
                    k += part.len;
                }
            }

            /// Eight integers of any width begin and end at a byte, so one loop serves all widths. A copy per width,
            /// as the dictionary codes and DELTA_BINARY_PACKED have, took 37 KB instead of 1. It was as fast for DOUBLE
            /// (0.2 ns a value), and for FLOAT a third faster at some widths and three times slower at others.
            fn eights(v: Vector, src: []const u8, dest: []T) void {
                if (T == f64 and v.width > 57) v.eightsOf(true, src, dest) else v.eightsOf(false, src, dest);
            }

            /// `wide`: an integer can reach into a ninth byte.
            noinline fn eightsOf(v: Vector, comptime wide: bool, src: []const u8, dest: []T) void {
                const lanes = 32 / size;
                const Bits = @Vector(lanes, u64);
                var bytes: [8]usize = undefined;
                var shifts: [8]u6 = undefined;
                for (&bytes, &shifts, 0..) |*b, *s, k| {
                    b.* = k * v.width / 8;
                    s.* = @intCast(k * v.width % 8);
                }
                const ones: u64 = std.math.maxInt(u64);
                const mask: Bits = @splat(if (v.width == 0) 0 else ones >> @intCast(64 - v.width));
                const smallest: @Vector(lanes, U) = @splat(v.smallest);
                const by: @Vector(lanes, T) = @splat(up[v.factor]);
                const then_by: @Vector(lanes, T) = @splat(down[v.exponent]);
                var at: usize = 0;
                var i: usize = 0;
                while (i < dest.len) : (i += 8) {
                    inline for (0..8 / lanes) |half| {
                        const first = half * lanes;
                        const shift: @Vector(lanes, u6) = shifts[first..][0..lanes].*;
                        var words: Bits = undefined;
                        inline for (0..lanes) |k| words[k] = readLe(u64, src[at + bytes[first + k] ..][0..8]);
                        words >>= shift;
                        if (wide) {
                            var ninth: Bits = undefined;
                            inline for (0..lanes) |k| ninth[k] = src[at + bytes[first + k] + 8];
                            // In two steps, since a shift of 0 would need one by 64.
                            words |= (ninth << @splat(1)) << (@as(@Vector(lanes, u6), @splat(63)) - shift);
                        }
                        const integers = @as(@Vector(lanes, U), @truncate(words & mask)) +% smallest;
                        dest[i + first ..][0..lanes].* = toFloat(T, lanes, integers) * by * then_by;
                    }
                    at += v.width;
                }
            }

            /// The exceptions among `dest`, the vector's values from `from` on. The text doesn't ask for an order: they
            /// may come in any, and if two have the same position, the later one counts.
            fn patch(v: Vector, from: usize, dest: []T) Error!void {
                const positions = v.bytes[v.packedBytes()..];
                const values = positions[2 * @as(usize, v.exceptions) ..];
                for (0..v.exceptions) |k| {
                    const at: usize = readLe(u16, positions[2 * k ..][0..2]);
                    if (at >= v.len) return error.InvalidVector;
                    if (at < from or at - from >= dest.len) continue;
                    dest[at - from] = @bitCast(readLe(U, values[size * k ..][0..size]));
                }
            }
        };
    };
}

/// The signed integers whose bits these are, rounded to the nearest number of type `T`.
inline fn toFloat(
    comptime T: type,
    comptime lanes: usize,
    bits: @Vector(lanes, @Int(.unsigned, @bitSizeOf(T))),
) @Vector(lanes, T) {
    // AVX2 has no instruction for 64 bits, and one integer after another took twice as long.
    if (T == f32 or builtin.cpu.arch != .x86_64)
        return @floatFromInt(@as(@Vector(lanes, @Int(.signed, @bitSizeOf(T))), @bitCast(bits)));
    // Each half becomes the low digits of a DOUBLE with a fixed exponent: 2^52 + low, 2^84 + 2^63 + high * 2^32. Taking
    // the constants off is exact, so only the last sum rounds.
    const Bits = @Vector(lanes, u64);
    const Floats = @Vector(lanes, f64);
    const low: Floats = @bitCast((bits & @as(Bits, @splat(0xffff_ffff))) | @as(Bits, @splat(0x4330_0000_0000_0000)));
    const high: Floats = @bitCast((bits >> @splat(32)) ^ @as(Bits, @splat(0x4530_0000_8000_0000)));
    return (high - @as(Floats, @splat(0x1p84 + 0x1p63 + 0x1p52))) + low;
}

/// 10^0 to 10^`max`, or with "-" 10^-`max`: each the nearest number, as the format asks, not a product of others.
fn powersOfTen(comptime T: type, comptime max: usize, comptime sign: []const u8) [max + 1]T {
    comptime {
        @setEvalBranchQuota(100_000);
        var powers: [max + 1]T = undefined;
        for (&powers, 0..) |*p, k| {
            p.* = std.fmt.parseFloat(T, std.fmt.comptimePrint("1e{s}{d}", .{ sign, k })) catch unreachable;
        }
        return powers;
    }
}

// ============================================================
// Tests
// ============================================================

const testing = std.testing;

/// A vector as a test describes it, also one that no writer would make.
pub fn VectorForTest(comptime T: type) type {
    return struct {
        const U = @Int(.unsigned, @bitSizeOf(T));
        exponent: u8 = 0,
        factor: u8 = 0,
        smallest: @Int(.signed, @bitSizeOf(T)) = 0,
        width: u8 = 0,
        /// The integers less the smallest.
        packed_values: []const U,
        positions: []const u16 = &.{},
        exceptions: []const T = &.{},

        /// What value `i` is, straight from the format's text.
        fn value(v: @This(), i: usize) T {
            var k = v.positions.len;
            while (k > 0) {
                k -= 1;
                if (v.positions[k] == i) return v.exceptions[k];
            }
            const integer = v.smallest +% @as(@Int(.signed, @bitSizeOf(T)), @bitCast(v.packed_values[i]));
            const up = std.math.pow(f64, 10, @floatFromInt(v.factor));
            var buf: [8]u8 = undefined;
            const text = std.fmt.bufPrint(&buf, "1e-{d}", .{v.exponent}) catch unreachable;
            const down = std.fmt.parseFloat(T, text) catch unreachable;
            return @as(T, @floatFromInt(integer)) * @as(T, @floatCast(@round(up))) * down;
        }
    };
}

pub fn pageForTest(comptime T: type, a: std.mem.Allocator, log2: u8, vectors: []const VectorForTest(T)) ![]u8 {
    var len: usize = 0;
    for (vectors) |v| len += v.packed_values.len;
    var offsets: std.ArrayList(u8) = .empty;
    var body: std.ArrayList(u8) = .empty;
    try offsets.appendSlice(a, &.{ 0, 0, log2 });
    try offsets.appendSlice(a, &le(@as(u32, @intCast(len))));
    for (vectors) |v| {
        try offsets.appendSlice(a, &le(@as(u32, @intCast(4 * vectors.len + body.items.len))));
        try body.appendSlice(a, &.{ v.exponent, v.factor });
        try body.appendSlice(a, &le(@as(u16, @intCast(v.positions.len))));
        try body.appendSlice(a, &le(v.smallest));
        try body.append(a, v.width);
        const bits = try a.alloc(u8, (v.packed_values.len * v.width + 7) / 8);
        @memset(bits, 0);
        for (v.packed_values, 0..) |x, i| for (0..v.width) |b| {
            const at = i * v.width + b;
            bits[at / 8] |= @as(u8, @intCast(x >> @intCast(b) & 1)) << @intCast(at % 8);
        };
        try body.appendSlice(a, bits);
        for (v.positions) |p| try body.appendSlice(a, &le(p));
        for (v.exceptions) |x| try body.appendSlice(a, &le(@as(VectorForTest(T).U, @bitCast(x))));
    }
    return std.mem.concat(a, u8, &.{ offsets.items, body.items });
}

fn le(x: anytype) [@sizeOf(@TypeOf(x))]u8 {
    return std.mem.toBytes(std.mem.nativeToLittle(@TypeOf(x), x));
}

test "ALP: the format's worked example, a NaN with its payload among it" {
    const nan: f64 = @bitCast(@as(u64, 0x7ff8_dead_beef_0001));
    // 11665, 11665, 21665, 0 at 15 bits.
    const page = [_]u8{ 0, 0, 10, 4, 0, 0, 0 } ++ [_]u8{ 4, 0, 0, 0 } ++
        [_]u8{ 4, 3, 1, 0 } ++ le(@as(i64, 3335)) ++ [_]u8{15} ++
        le(@as(u64, 11665 | 11665 << 15 | 21665 << 30)) ++ [_]u8{ 1, 0 } ++ le(@as(u64, @bitCast(nan)));
    var d = try Decoder(f64).init(&page, 4);
    var got: [5]f64 = undefined;
    try testing.expectEqual(4, try d.decode(&got));
    try testing.expectEqualSlices(u64, @ptrCast(&[_]f64{ 1500, nan, 2500, 333.5 }), @ptrCast(got[0..4]));
    try testing.expectEqual(0, try d.decode(&got));
}

test "ALP: every width gives the same bits from any value on, whatever the exceptions" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    var prng = std.Random.DefaultPrng.init(0xa1b);
    const r = prng.random();
    inline for (.{ f32, f64 }) |T| {
        const V = VectorForTest(T);
        const max_exponent: u8 = if (T == f32) 10 else 18;
        for (0..@bitSizeOf(T) + 1) |width| for ([_]u4{ 3, 5, 10 }) |log2| {
            _ = arena_state.reset(.retain_capacity);
            const a = arena_state.allocator();
            const per_vector = @as(usize, 1) << log2;
            var vectors: [3]V = undefined;
            var want: std.ArrayList(T) = .empty;
            for (&vectors, 0..) |*v, i| {
                const n = if (i < 2) per_vector else r.intRangeAtMost(usize, 1, per_vector);
                const values = try a.alloc(V.U, n);
                for (values) |*x| x.* = if (width == 0) 0 else r.int(V.U) >> @intCast(@bitSizeOf(T) - width);
                const exponent = r.uintAtMost(u8, max_exponent);
                // The first and the last place of the vector, then the others in no order.
                const positions = try a.alloc(u16, r.uintAtMost(usize, @min(n, 40)));
                const exceptions = try a.alloc(T, positions.len);
                for (positions, exceptions, 0..) |*p, *x, k| {
                    p.* = @intCast(if (k == 0) n - 1 else if (k == 1) 0 else r.uintLessThan(usize, n));
                    x.* = @bitCast(r.int(V.U));
                }
                v.* = .{
                    .exponent = exponent,
                    .factor = r.uintAtMost(u8, exponent),
                    .smallest = @bitCast(r.int(V.U)),
                    .width = @intCast(width),
                    .packed_values = values,
                    .positions = positions,
                    .exceptions = exceptions,
                };
                for (0..n) |k| try want.append(a, v.value(k));
            }
            const page = try pageForTest(T, a, log2, &vectors);
            const got = try a.alloc(T, want.items.len);
            var d = try Decoder(T).init(page, got.len);
            try testing.expectEqual(got.len, try d.decode(got));
            try testing.expectEqualSlices(V.U, @ptrCast(want.items), @ptrCast(got));
            for (0..20) |_| {
                d = try Decoder(T).init(page, got.len);
                const from = r.uintAtMost(usize, got.len);
                const n = r.uintAtMost(usize, @min(got.len - from, 2 * per_vector));
                try testing.expectEqual(from, d.skip(from));
                try testing.expectEqual(n, try d.decode(got[0..n]));
                try testing.expectEqualSlices(V.U, @ptrCast(want.items[from..][0..n]), @ptrCast(got[0..n]));
            }
        };
    }
}

test "ALP: of two exceptions for the same value the later one counts, in any order" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const page = try pageForTest(f32, arena_state.allocator(), 3, &.{.{
        .packed_values = &.{ 0, 0, 0, 0 },
        .positions = &.{ 3, 1, 3, 0 },
        .exceptions = &.{ 1.5, 2.5, 3.5, -0.0 },
    }});
    var d = try Decoder(f32).init(page, 4);
    var got: [4]f32 = undefined;
    _ = try d.decode(&got);
    try testing.expectEqualSlices(u32, @ptrCast(&[_]f32{ -0.0, 2.5, 0, 3.5 }), @ptrCast(&got));
}

/// Reads all that `page` has, in parts of up to `part` values, or says what is the matter with it.
fn readForTest(comptime T: type, page: []const u8, max_values: usize, part: usize) Error!usize {
    var d = try Decoder(T).init(page, max_values);
    var got: [64]T = undefined;
    var all: usize = 0;
    while (true) {
        const n = try d.decode(got[0..part]);
        if (n == 0) return all;
        all += n;
    }
}

test "ALP: a page is refused for every count and size that isn't true" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const eight = [_]u64{ 1, 2, 3, 4, 5, 6, 7, 0 };
    const good = try pageForTest(f64, a, 3, &.{
        .{ .exponent = 2, .factor = 1, .width = 3, .packed_values = &eight },
        .{ .exponent = 2, .width = 3, .packed_values = eight[0..5], .positions = &.{4}, .exceptions = &.{0.1} },
    });
    try testing.expectEqual(13, try readForTest(f64, good, 13, 64));
    try testing.expectEqual(0, try readForTest(f64, "", 0, 64));
    try testing.expectEqual(0, try readForTest(f64, &.{ 0, 0, 10, 0, 0, 0, 0 }, 0, 64));

    // The first vector begins at byte 15, the second at 31.
    const Damage = struct { at: usize, byte: u8, err: Error };
    for ([_]Damage{
        .{ .at = 0, .byte = 1, .err = error.UnsupportedEncoding },
        .{ .at = 1, .byte = 1, .err = error.UnsupportedEncoding },
        .{ .at = 2, .byte = 2, .err = error.InvalidHeader },
        .{ .at = 2, .byte = 16, .err = error.InvalidHeader },
        .{ .at = 3, .byte = 14, .err = error.InvalidHeader }, // more values than the page has
        .{ .at = 3, .byte = 12, .err = error.InvalidVector }, // fewer: the last vector is too long
        .{ .at = 6, .byte = 0x80, .err = error.InvalidHeader },
        .{ .at = 7, .byte = 9, .err = error.InvalidHeader },
        .{ .at = 11, .byte = 23, .err = error.InvalidVector },
        .{ .at = 11, .byte = 0, .err = error.InvalidVector },
        .{ .at = 14, .byte = 0xff, .err = error.InvalidVector },
        .{ .at = 15, .byte = 19, .err = error.InvalidVector },
        .{ .at = 16, .byte = 3, .err = error.InvalidVector },
        .{ .at = 17, .byte = 1, .err = error.InvalidVector },
        .{ .at = 27, .byte = 65, .err = error.InvalidVector },
        .{ .at = 27, .byte = 4, .err = error.InvalidVector },
        .{ .at = 33, .byte = 6, .err = error.InvalidVector },
        .{ .at = 46, .byte = 5, .err = error.InvalidVector }, // an exception past the end
    }) |x| {
        const page = try a.dupe(u8, good);
        page[x.at] = x.byte;
        testing.expectError(x.err, readForTest(f64, page, 13, 64)) catch |err| {
            std.debug.print("byte {d} = {d}\n", .{ x.at, x.byte });
            return err;
        };
    }
    for (1..good.len) |n| {
        const got = readForTest(f64, good[0..n], 13, 64);
        try testing.expect(got == error.InvalidHeader or got == error.InvalidVector);
    }
    try testing.expectError(error.InvalidVector, readForTest(f64, try std.mem.concat(a, u8, &.{ good, "x" }), 13, 64));
}

/// A page of three vectors in which `change` damages some bytes and says how many are left: whatever comes of it, no
/// read goes past the page, and no more values come than it may have. Bytes at random hardly ever get past the header.
fn damageForTest(comptime T: type, a: std.mem.Allocator, part: usize, by: anytype, change: anytype) !void {
    const some = [_]VectorForTest(T).U{ 9, 100, 7, 0, 1023, 512, 3, 4 };
    const v: VectorForTest(T) = .{
        .exponent = 3,
        .factor = 1,
        .width = 10,
        .packed_values = &some,
        .positions = &.{ 7, 2 },
        .exceptions = &.{ 1, 2 },
    };
    const page = try pageForTest(T, a, 3, &.{ v, v, v });
    const n = change(by, page);
    // Memory of its own, so that a safe build sees a read past the end.
    const own = try a.dupe(u8, page[0..n]);
    const max_values = 1000;
    const got = readForTest(T, own, max_values, part) catch return;
    try testing.expect(got <= max_values);
}

fn fuzzPage(_: void, smith: *testing.Smith) !void {
    @disableInstrumentation();
    var memory: [8192]u8 = undefined;
    var fixed: std.heap.FixedBufferAllocator = .init(&memory);
    const change = struct {
        fn change(by: *testing.Smith, page: []u8) usize {
            for (0..by.valueRangeAtMost(u8, 1, 6)) |_| {
                page[by.valueRangeAtMost(u8, 0, @intCast(page.len - 1))] = by.value(u8);
            }
            return if (by.value(bool)) page.len else by.valueRangeAtMost(u8, 0, @intCast(page.len));
        }
    }.change;
    const part = smith.valueRangeAtMost(u8, 1, 64);
    if (smith.value(bool)) {
        try damageForTest(f32, fixed.allocator(), part, smith, change);
    } else try damageForTest(f64, fixed.allocator(), part, smith, change);
}

test "fuzz: a damaged ALP page decodes or fails with an error, never a panic" {
    try testing.fuzz({}, fuzzPage, .{});
}

test "fuzz-lite: damaged ALP pages decode or fail with an error" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    var prng = std.Random.DefaultPrng.init(0xa1f);
    const change = struct {
        fn change(r: std.Random, page: []u8) usize {
            for (0..r.intRangeAtMost(usize, 1, 3)) |_| page[r.uintLessThan(usize, page.len)] = r.int(u8);
            return if (r.boolean()) page.len else r.uintAtMost(usize, page.len);
        }
    }.change;
    inline for (.{ f32, f64 }) |T| for (0..20_000) |_| {
        _ = arena_state.reset(.retain_capacity);
        const part = prng.random().intRangeAtMost(usize, 1, 64);
        try damageForTest(T, arena_state.allocator(), part, prng.random(), change);
    };
}
