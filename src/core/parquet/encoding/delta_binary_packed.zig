//! DELTA_BINARY_PACKED encoding.
//!
//! Default integer encoding emitted by modern Spark (3.x+) and PyArrow
//! when the column distribution favors deltas. The wire format:
//!
//!   stream := <header> <block>*
//!   header :=
//!     <varint block_size_in_values>          # multiple of 128
//!     <varint number_of_mini_blocks>         # divides block_size
//!     <varint total_value_count>
//!     <zigzag-varint first_value>
//!   block :=
//!     <zigzag-varint min_delta>
//!     <num_mini_blocks bytes: per-mini-block bit widths>
//!     <bit-packed mini-blocks>
//!
//! Per-block min_delta is subtracted from each delta before bit-packing,
//! so all bit-packed values are non-negative. Each mini-block holds a
//! whole number of 32-value groups, so every mini-block and every group
//! starts on a byte boundary.
//!
//! The first value lives in the header and is emitted directly. Each
//! subsequent value is `prev + delta`, where `delta` is unpacked from
//! the current mini-block and offset by the block's min_delta.
//!
//! Supported physical types: i32 and i64.

const std = @import("std");
const readLe = @import("../../bytes.zig").readLe;
const readUleb128 = @import("../../bytes.zig").readUleb128;

pub const Error = error{
    UnexpectedEndOfStream,
    InvalidHeader,
    VarintOverflow,
};

pub fn Decoder(comptime T: type) type {
    comptime {
        switch (T) {
            i32, i64 => {},
            else => @compileError("DELTA_BINARY_PACKED only supports i32 / i64"),
        }
    }

    return struct {
        const Self = @This();

        /// Values per bit-packed group. The spec makes every miniblock a whole number of these, and 32
        /// values of `bw` bits are exactly 4*bw bytes, so every group starts byte-aligned and can be
        /// unpacked with fixed shifts.
        const GROUP: u32 = 32;
        const max_bw: u8 = @bitSizeOf(asUnsigned(T));
        /// Stack copy for a group too close to the end of `bytes` to read wide from: the group itself
        /// plus the 16-byte window `paddedGroup` reads at its last value.
        const PAD_BYTES: usize = 4 * @as(usize, max_bw) + 16;
        /// The widest that is read at all. The format allows INT32 no more than 32 bits, but DuckDB 2.0.1 takes its
        /// differences in 64 bits and writes up to 33 if values lie more than 2^31 apart. Reading that is safe: a sum
        /// modulo 2^32 needs only the low 32 bits of what is added, so the values are the ones that were written,
        /// however wide their differences are. Such groups go one by one through `wideGroup`.
        const widest: u8 = 64;

        bytes: []const u8,
        pos: usize,

        // Header
        block_size: u32,
        num_mini_blocks: u32,
        mini_block_size: u32,
        total_value_count: u64,

        // Running state
        prev_value: T,
        /// Values taken off the stream, including any still parked in `ahead`.
        values_emitted: u64,
        first_emitted: bool,

        // Current block
        block_min_delta: T,
        mini_block_bit_widths: []const u8,
        current_mini_block: u32,
        /// Values consumed from the current mini-block; always a multiple of GROUP.
        mini_block_pos: u32,
        /// Byte offset where the current block's bit-packed data
        /// starts (right after the bit_widths header bytes). Used by
        /// finishBlock to skip past padded values when
        /// total_value_count is exhausted before the block is fully
        /// consumed — chained streams (DELTA_BYTE_ARRAY) rely on
        /// `pos` pointing at the byte right after the last padded
        /// value of the last block.
        block_data_start: usize,

        /// One group decoded ahead for callers whose `dest` ends mid-group; drained before the stream
        /// is touched again, so the group loop only ever sees whole groups.
        ahead: [GROUP]T,
        ahead_pos: u8,
        ahead_len: u8,

        pub fn init(encoded: []const u8) Error!Self {
            var s = Self{
                .bytes = encoded,
                .pos = 0,
                .block_size = 0,
                .num_mini_blocks = 0,
                .mini_block_size = 0,
                .total_value_count = 0,
                .prev_value = 0,
                .values_emitted = 0,
                .first_emitted = false,
                .block_min_delta = 0,
                .mini_block_bit_widths = &.{},
                .current_mini_block = 0,
                .mini_block_pos = 0,
                .block_data_start = 0,
                .ahead = undefined,
                .ahead_pos = 0,
                .ahead_len = 0,
            };

            s.block_size = try s.readUVarint();
            s.num_mini_blocks = try s.readUVarint();
            s.total_value_count = try s.readUVarintLong();
            s.prev_value = try s.readZigzagT();

            if (s.num_mini_blocks == 0) return error.InvalidHeader;
            if (s.block_size == 0 or s.block_size % s.num_mini_blocks != 0) return error.InvalidHeader;
            s.mini_block_size = s.block_size / s.num_mini_blocks;
            // Spec requirement, and what lets decode work in byte-aligned 32-value groups. Arrow
            // rejects the same headers.
            if (s.mini_block_size % GROUP != 0) return error.InvalidHeader;

            // current_mini_block starts at num_mini_blocks so the first
            // decode() call reads block 0 lazily. (Avoids reading a
            // block before any consumer asks for values.)
            s.current_mini_block = s.num_mini_blocks;

            return s;
        }

        /// Bytes past a group's start that `unpack32(bw)` may read: the last value's byte offset
        /// plus one 8-byte (or, above 57 bits, 16-byte) load.
        fn readSpan(comptime bw: u8) usize {
            if (bw == 0) return 0;
            return (31 * @as(usize, bw)) / 8 + @as(usize, if (bw <= 57) 8 else 16);
        }

        /// Unpack one 32-value group and run the prefix sum through it. `src` must hold
        /// `readSpan(bw)` bytes.
        inline fn unpack32(comptime bw: u8, dest: *[GROUP]T, src: []const u8, min_delta: T, prev_in: T) T {
            var prev = prev_in;
            if (bw == 0) {
                inline for (0..GROUP) |k| {
                    prev +%= min_delta;
                    dest[k] = prev;
                }
                return prev;
            }
            const mask = comptime if (bw == 64) std.math.maxInt(u64) else (@as(u64, 1) << bw) - 1;
            inline for (0..GROUP) |k| {
                const start_bit: usize = k * bw;
                const byte_off = start_bit / 8;
                const bit_off: u6 = @intCast(start_bit % 8);
                const raw = if (bw <= 57) blk: {
                    const word = readLe(u64, src[byte_off..][0..8]);
                    break :blk (word >> bit_off) & mask;
                } else blk: {
                    const word = readLe(u128, src[byte_off..][0..16]);
                    break :blk @as(u64, @truncate((word >> bit_off) & mask));
                };
                const delta = @as(T, @bitCast(@as(asUnsigned(T), @truncate(raw)))) +% min_delta;
                prev +%= delta;
                dest[k] = prev;
            }
            return prev;
        }

        /// Decode up to `groups` whole groups straight from `bytes` into `dest`, stopping at the
        /// first group whose wide reads would run past the end of `bytes`. Returns groups decoded.
        fn fastGroups(self: *Self, comptime bw: u8, dest: []T, groups: usize) usize {
            const group_bytes: usize = 4 * @as(usize, bw);
            const span = comptime readSpan(bw);
            var pos = self.pos;
            const n: usize = if (bw == 0)
                groups
            else if (self.bytes.len >= pos + span)
                @min(groups, (self.bytes.len - pos - span) / group_bytes + 1)
            else
                0;
            // Locals, not fields: through `self` the compiler must assume `dest` stores alias them.
            const md = self.block_min_delta;
            var prev = self.prev_value;
            var g: usize = 0;
            while (g < n) : (g += 1) {
                prev = unpack32(bw, dest[g * GROUP ..][0..GROUP], self.bytes[pos..], md, prev);
                pos += group_bytes;
            }
            self.prev_value = prev;
            self.pos = pos;
            return n;
        }

        /// One copy of the unrolled group loop per bit width, shared by both call sites in decode.
        noinline fn fastGroupsDispatch(self: *Self, bw: u8, dest: []T, groups: usize) usize {
            return switch (bw) {
                inline 0...max_bw => |b| self.fastGroups(b, dest, groups),
                // None: whoever calls this turns to `paddedGroup` then.
                else => 0,
            };
        }

        /// Decode one group whose bytes end too close to the end of `bytes` for `fastGroups`, via a
        /// zero-padded copy. Only `count` values need to be backed by real bytes: the writer pads the
        /// final miniblock, but a stream cut short after its last real value still decodes. Runs at
        /// most a couple of times per page, so `bw` stays a runtime value rather than adding another
        /// unrolled copy per width to the binary.
        fn paddedGroup(self: *Self, bw: u8, dest: *[GROUP]T, count: usize) Error!void {
            if (bw > max_bw) return self.wideGroup(bw, dest, count);
            return self.copiedGroup(PAD_BYTES, bw, dest, count);
        }

        /// The same for a width that the format doesn't allow (`widest`), wherever the group is.
        noinline fn wideGroup(self: *Self, bw: u8, dest: *[GROUP]T, count: usize) Error!void {
            @branchHint(.cold);
            return self.copiedGroup(4 * @as(usize, widest) + 16, bw, dest, count);
        }

        inline fn copiedGroup(self: *Self, comptime room: usize, bw: u8, dest: *[GROUP]T, count: usize) Error!void {
            const group_bytes: usize = 4 * @as(usize, bw);
            const avail = self.bytes.len - self.pos;
            if (avail < (count * bw + 7) / 8) return error.UnexpectedEndOfStream;
            const n = @min(avail, group_bytes);
            var buf: [room]u8 = @splat(0);
            @memcpy(buf[0..n], self.bytes[self.pos..][0..n]);

            const mask: u64 = if (bw == 64) std.math.maxInt(u64) else (@as(u64, 1) << @intCast(bw)) - 1;
            const md = self.block_min_delta;
            var prev = self.prev_value;
            for (dest, 0..) |*d, k| {
                const bit = k * bw;
                const word = readLe(u128, buf[bit / 8 ..][0..16]);
                const raw: u64 = @as(u64, @truncate(word >> @intCast(bit % 8))) & mask;
                prev +%= @as(T, @bitCast(@as(asUnsigned(T), @truncate(raw)))) +% md;
                d.* = prev;
            }
            self.prev_value = prev;
            self.pos += n;
        }

        pub fn decode(self: *Self, dest: []T) Error!usize {
            var written: usize = 0;

            // First value lives in the header.
            if (!self.first_emitted) {
                if (self.total_value_count == 0) return 0;
                if (dest.len == 0) return 0;
                dest[0] = self.prev_value;
                written = 1;
                self.values_emitted = 1;
                self.first_emitted = true;
            }

            while (written < dest.len) {
                if (self.ahead_pos < self.ahead_len) {
                    const n = @min(self.ahead_len - self.ahead_pos, dest.len - written);
                    @memcpy(dest[written..][0..n], self.ahead[self.ahead_pos..][0..n]);
                    self.ahead_pos += @intCast(n);
                    written += n;
                    continue;
                }
                if (self.values_emitted >= self.total_value_count) break;

                if (self.current_mini_block >= self.num_mini_blocks) {
                    try self.readNextBlock();
                }

                const bw = self.mini_block_bit_widths[self.current_mini_block];
                const left: u64 = self.total_value_count - self.values_emitted;
                const groups_in_mini_block: usize = (self.mini_block_size - self.mini_block_pos) / GROUP;
                const whole: usize = @min(groups_in_mini_block, @min(dest.len - written, left) / GROUP);

                var done: usize = 0;
                if (whole > 0) {
                    done = self.fastGroupsDispatch(bw, dest[written..][0 .. whole * GROUP], whole);
                    if (done == 0) {
                        try self.paddedGroup(bw, dest[written..][0..GROUP], GROUP);
                        done = 1;
                    }
                    written += done * GROUP;
                    self.values_emitted += done * GROUP;
                } else {
                    // `dest` or the stream ends inside this group: decode it whole into `ahead`.
                    const count: usize = @intCast(@min(GROUP, left));
                    if (count < GROUP or self.fastGroupsDispatch(bw, &self.ahead, 1) == 0) {
                        try self.paddedGroup(bw, &self.ahead, count);
                    }
                    done = 1;
                    self.ahead_pos = 0;
                    self.ahead_len = @intCast(count);
                    self.values_emitted += count;
                }

                // Per spec, mini-blocks are byte-aligned — bytes from the previous one don't carry.
                self.mini_block_pos += @intCast(done * GROUP);
                if (self.mini_block_pos >= self.mini_block_size) {
                    self.current_mini_block += 1;
                    self.mini_block_pos = 0;
                }
            }

            // If we just finished emitting all values mid-block, advance
            // past the padded portion so `pos` is at the byte after the
            // last block — chained streams (DELTA_BYTE_ARRAY) need this.
            if (self.values_emitted >= self.total_value_count and
                self.current_mini_block < self.num_mini_blocks)
            {
                self.finishBlock();
            }

            return written;
        }

        fn readNextBlock(self: *Self) Error!void {
            self.block_min_delta = try self.readZigzagT();
            if (self.num_mini_blocks > self.bytes.len - self.pos) return error.UnexpectedEndOfStream;
            // The last block may need fewer miniblocks than it has. The others have no data, and their widths may be
            // anything.
            const left = self.total_value_count - self.values_emitted;
            const widths = self.bytes[self.pos..][0..self.num_mini_blocks];
            for (widths, 0..) |bw, i| {
                if (@as(u64, i) * self.mini_block_size >= left) break;
                if (bw > widest) return error.InvalidHeader;
            }
            self.pos += self.num_mini_blocks;
            self.mini_block_bit_widths = widths;
            self.block_data_start = self.pos;
            self.current_mini_block = 0;
            self.mini_block_pos = 0;
        }

        /// Advance `pos` to the end of the current block's bit-packed
        /// data, accounting for any mini-blocks the caller never
        /// consumed because total_value_count was reached early.
        /// Called automatically by decode() when emission completes.
        fn finishBlock(self: *Self) void {
            // Block data length = sum(mini_block_size * bit_widths[i] / 8)
            // over only the miniblocks the writer actually emitted. A block
            // stores data for just the `ceil(values_in_block / mini_block_size)`
            // miniblocks needed to hold its values; trailing miniblocks get a
            // bit-width byte in the header but NO data bytes — even when that
            // bit width is non-zero (parquet-mr pads the last block with the
            // last delta value, so a trailing miniblock can show bw>0 yet carry
            // nothing). Summing all `num_mini_blocks` over-counts those phantom
            // miniblocks and lands `pos` past the true end — fatal for chained
            // streams (DELTA_BYTE_ARRAY's prefix→suffix). The count of emitted
            // miniblocks is exactly how far we'd walked: every fully-consumed
            // miniblock plus the partial one we stopped inside.
            //
            // mini_block_size is a multiple of 32 (checked in init), so `mini_block_size * bw / 8`
            // is exact. Each emitted miniblock is full-width (the writer pads
            // values within it), so the partial one still counts full bytes.
            const emitted_mini_blocks: u32 =
                self.current_mini_block + @as(u32, if (self.mini_block_pos > 0) 1 else 0);
            var total_bytes: usize = 0;
            for (self.mini_block_bit_widths[0..emitted_mini_blocks]) |bw| {
                total_bytes +|= @as(usize, self.mini_block_size / 8) *| bw;
            }
            // Clamped: paddedGroup accepts a final miniblock cut short after its last real value.
            self.pos = @min(self.block_data_start +| total_bytes, self.bytes.len);
            self.current_mini_block = self.num_mini_blocks;
        }

        fn readUVarint(self: *Self) Error!u32 {
            const v = try self.readUVarintLong();
            if (v > std.math.maxInt(u32)) return error.VarintOverflow;
            return @intCast(v);
        }

        fn readUVarintLong(self: *Self) Error!u64 {
            const d = readUleb128(self.bytes[self.pos..]) catch |err| return switch (err) {
                error.Truncated => error.UnexpectedEndOfStream,
                error.Overflow => error.VarintOverflow,
            };
            self.pos += d.len;
            return d.value;
        }

        fn readZigzagT(self: *Self) Error!T {
            const u = try self.readUVarintLong();
            // Zigzag decode: (u >> 1) ^ -(u & 1)
            const sign: u64 = 0 -% (u & 1);
            const decoded_u = (u >> 1) ^ sign;
            return @bitCast(@as(asUnsigned(T), @truncate(decoded_u)));
        }
    };
}

fn asUnsigned(comptime T: type) type {
    return switch (T) {
        i32 => u32,
        i64 => u64,
        else => @compileError("asUnsigned: unsupported"),
    };
}

// ============================================================
// Tests — encode synthetic streams, decode, verify
// ============================================================

const testing = std.testing;

/// Hand-rolled encoder matching the spec; lets tests be self-contained.
/// Not optimized; intent is clarity, not speed.
/// Default DELTA_BINARY_PACKED block parameters. Multiple of 128 is
/// required by spec; 128/4 (= 32-value miniblocks) is what most
/// implementations emit and what every reader is well-tested against.
pub const DEFAULT_BLOCK_SIZE: u32 = 128;
pub const DEFAULT_MINI_BLOCKS: u32 = 4;

/// Encode `values` as DELTA_BINARY_PACKED. Returns a newly-allocated
/// slice owned by `allocator`. T must be i32 or i64.
///
/// The encoder always writes the same wire format regardless of input
/// distribution. For sorted/timestamp columns this dominates PLAIN by
/// 4-8×; for random columns it's roughly equivalent (per-block
/// overhead is small and bit-packing adapts to the actual delta range).
pub fn encode(
    comptime T: type,
    allocator: std.mem.Allocator,
    values: []const T,
    block_size: u32,
    mini_blocks: u32,
) ![]u8 {
    comptime {
        switch (T) {
            i32, i64 => {},
            else => @compileError("DELTA_BINARY_PACKED only supports i32 / i64"),
        }
    }
    std.debug.assert(block_size > 0 and block_size % mini_blocks == 0);
    var buf: std.ArrayList(u8) = .empty;
    errdefer buf.deinit(allocator);

    try writeUVarint(allocator, &buf, block_size);
    try writeUVarint(allocator, &buf, mini_blocks);
    try writeUVarint(allocator, &buf, values.len);
    if (values.len == 0) {
        try writeZigzag(T, allocator, &buf, 0);
        return buf.toOwnedSlice(allocator);
    }
    try writeZigzag(T, allocator, &buf, values[0]);

    const mini_block_size = block_size / mini_blocks;

    var i: usize = 1;
    while (i < values.len) {
        const block_end = @min(i + block_size, values.len);
        const n = block_end - i;

        var deltas: [4096]T = undefined;
        var j: usize = 0;
        while (j < n) : (j += 1) {
            deltas[j] = values[i + j] -% values[i + j - 1];
        }
        var min_d: T = if (n == 0) 0 else deltas[0];
        var k: usize = 1;
        while (k < n) : (k += 1) {
            if (deltas[k] < min_d) min_d = deltas[k];
        }
        // Pad the rest of the block with min_d so the bit-packed delta = 0.
        while (j < block_size) : (j += 1) deltas[j] = min_d;

        try writeZigzag(T, allocator, &buf, min_d);

        const widths_at = buf.items.len;
        try buf.appendNTimes(allocator, 0, mini_blocks);
        var mb: u32 = 0;
        while (mb < mini_blocks) : (mb += 1) {
            const start = mb * mini_block_size;
            const stop = start + mini_block_size;
            var max_diff: u64 = 0;
            var v: usize = start;
            while (v < stop) : (v += 1) {
                // (delta - min_d) is guaranteed non-negative by min_d's
                // definition; widen via @bitCast for the unsigned compare.
                const d_signed: T = deltas[v] -% min_d;
                const u: u64 = switch (T) {
                    i32 => @as(u64, @as(u32, @bitCast(d_signed))),
                    i64 => @as(u64, @bitCast(d_signed)),
                    else => unreachable,
                };
                if (u > max_diff) max_diff = u;
            }
            buf.items[widths_at + mb] = if (max_diff == 0) 0 else @intCast(64 - @clz(max_diff));
        }

        mb = 0;
        while (mb < mini_blocks) : (mb += 1) {
            const start = mb * mini_block_size;
            const stop = start + mini_block_size;
            const bw = buf.items[widths_at + mb];
            if (bw == 0) continue;

            // u128, not u64: staging `bits` (0..7) leftover bits plus a `bw`-bit
            // value needs up to 7+64=71 bits before the byte drain. A u64 buffer
            // silently dropped the high bits for bw 59..64 — the encode mirror of
            // the decode bug.
            var bit_buffer: u128 = 0;
            var bits: u8 = 0;
            var v: usize = start;
            while (v < stop) : (v += 1) {
                const d_signed: T = deltas[v] -% min_d;
                const u: u64 = switch (T) {
                    i32 => @as(u64, @as(u32, @bitCast(d_signed))),
                    i64 => @as(u64, @bitCast(d_signed)),
                    else => unreachable,
                };
                bit_buffer |= @as(u128, u) << @intCast(bits);
                bits += bw;
                while (bits >= 8) {
                    try buf.append(allocator, @truncate(bit_buffer));
                    bit_buffer >>= 8;
                    bits -= 8;
                }
            }
            if (bits > 0) {
                try buf.append(allocator, @truncate(bit_buffer));
            }
        }

        i = block_end;
    }

    return buf.toOwnedSlice(allocator);
}

/// Convenience wrapper: encode with the default block parameters.
pub fn encodeDefault(
    comptime T: type,
    allocator: std.mem.Allocator,
    values: []const T,
) ![]u8 {
    return encodeFast(T, allocator, values, DEFAULT_BLOCK_SIZE, DEFAULT_MINI_BLOCKS);
}

/// The bytes `encode` writes, without its byte-at-a-time appends: the output is sized up front for the widest case,
/// each block's deltas, minimum and per-miniblock bit widths come from vector passes (a miniblock's width is that of
/// the OR of its offsets from the minimum, whose top bit is its maximum's), and bits are packed through a 128-bit
/// accumulator drained 8 bytes at a time.
pub fn encodeFast(
    comptime T: type,
    allocator: std.mem.Allocator,
    values: []const T,
    block_size: u32,
    mini_blocks: u32,
) ![]u8 {
    comptime std.debug.assert(T == i32 or T == i64);
    std.debug.assert(block_size > 0 and block_size % mini_blocks == 0 and block_size <= 4096);
    const U = if (T == i32) u32 else u64;
    const blocks = if (values.len <= 1) 0 else (values.len - 1 + block_size - 1) / block_size;
    const cap = 40 + blocks * (10 + mini_blocks + block_size * @sizeOf(T)) + 16;
    const out = try allocator.alloc(u8, cap);
    errdefer allocator.free(out);
    var o: usize = 0;
    o = putUVarint(out, o, block_size);
    o = putUVarint(out, o, mini_blocks);
    o = putUVarint(out, o, values.len);
    if (values.len == 0) {
        o = putZigzag(T, out, o, 0);
        return allocator.realloc(out, o);
    }
    o = putZigzag(T, out, o, values[0]);

    const mini_block_size = block_size / mini_blocks;
    var deltas: [4096]T = undefined;
    var i: usize = 1;
    while (i < values.len) {
        const block_end = @min(i + block_size, values.len);
        const n = block_end - i;
        const L = 8;
        var j: usize = 0;
        while (j + L <= n) : (j += L) {
            const cur: @Vector(L, T) = values[i + j ..][0..L].*;
            const prev: @Vector(L, T) = values[i + j - 1 ..][0..L].*;
            deltas[j..][0..L].* = cur -% prev;
        }
        while (j < n) : (j += 1) deltas[j] = values[i + j] -% values[i + j - 1];
        var min_d: T = deltas[0];
        for (deltas[1..n]) |d| min_d = @min(min_d, d);
        // Padding packs as 0: the offset of min_d from itself.
        @memset(deltas[n..block_size], min_d);
        o = putZigzag(T, out, o, min_d);

        const widths_at = o;
        o += mini_blocks;
        var mb: u32 = 0;
        while (mb < mini_blocks) : (mb += 1) {
            const lo = mb * mini_block_size;
            var any: U = 0;
            for (deltas[lo..][0..mini_block_size]) |d| any |= @bitCast(d -% min_d);
            const bw: u8 = if (any == 0) 0 else @intCast(@bitSizeOf(U) - @clz(any));
            out[widths_at + mb] = bw;
            if (bw == 0) continue;
            var acc: u128 = 0;
            var bits: u32 = 0;
            for (deltas[lo..][0..mini_block_size]) |d| {
                const u: U = @bitCast(d -% min_d);
                acc |= @as(u128, u) << @intCast(bits);
                bits += bw;
                if (bits >= 64) {
                    std.mem.writeInt(u64, out[o..][0..8], @truncate(acc), .little);
                    o += 8;
                    acc >>= 64;
                    bits -= 64;
                }
            }
            while (bits > 0) {
                out[o] = @truncate(acc);
                o += 1;
                acc >>= 8;
                bits -|= 8;
            }
        }
        i = block_end;
    }
    return allocator.realloc(out, o);
}

fn putUVarint(out: []u8, o: usize, value: u64) usize {
    var v = value;
    var p = o;
    while (v >= 0x80) : (v >>= 7) {
        out[p] = @as(u8, @truncate(v & 0x7f)) | 0x80;
        p += 1;
    }
    out[p] = @intCast(v);
    return p + 1;
}

fn putZigzag(comptime T: type, out: []u8, o: usize, value: T) usize {
    const w: u64 = switch (T) {
        i32 => @as(u32, @bitCast((value << 1) ^ (value >> 31))),
        i64 => @bitCast((value << 1) ^ (value >> 63)),
        else => @compileError("unsupported"),
    };
    return putUVarint(out, o, w);
}

fn writeUVarint(allocator: std.mem.Allocator, buf: *std.ArrayList(u8), value: u64) !void {
    var v = value;
    while (true) {
        if (v < 0x80) {
            try buf.append(allocator, @intCast(v));
            return;
        }
        try buf.append(allocator, @as(u8, @intCast(v & 0x7f)) | 0x80);
        v >>= 7;
    }
}

fn writeZigzag(comptime T: type, allocator: std.mem.Allocator, buf: *std.ArrayList(u8), value: T) !void {
    const w: u64 = switch (T) {
        i32 => blk: {
            const z: i32 = (value << 1) ^ (value >> 31);
            break :blk @as(u64, @as(u32, @bitCast(z)));
        },
        i64 => blk: {
            const z: i64 = (value << 1) ^ (value >> 63);
            break :blk @as(u64, @bitCast(z));
        },
        else => @compileError("unsupported"),
    };
    try writeUVarint(allocator, buf, w);
}

test "single block, simple ascending sequence i32" {
    const values = [_]i32{ 10, 12, 14, 16, 18, 20, 22, 24 };
    const enc = try encode(i32, testing.allocator, &values, 128, 4);
    defer testing.allocator.free(enc);

    var dec = try Decoder(i32).init(enc);
    var out: [16]i32 = undefined;
    const n = try dec.decode(&out);
    try testing.expectEqual(@as(usize, values.len), n);
    try testing.expectEqualSlices(i32, &values, out[0..n]);
}

test "constant sequence (all-zero deltas)" {
    const values: [32]i32 = @splat(42);
    const enc = try encode(i32, testing.allocator, &values, 128, 4);
    defer testing.allocator.free(enc);

    var dec = try Decoder(i32).init(enc);
    var out: [64]i32 = undefined;
    const n = try dec.decode(&out);
    try testing.expectEqual(@as(usize, values.len), n);
    try testing.expectEqualSlices(i32, &values, out[0..n]);
}

test "descending sequence (negative deltas) i64" {
    var values: [16]i64 = undefined;
    var i: usize = 0;
    while (i < values.len) : (i += 1) values[i] = 1000 - @as(i64, @intCast(i)) * 7;
    const enc = try encode(i64, testing.allocator, &values, 128, 4);
    defer testing.allocator.free(enc);

    var dec = try Decoder(i64).init(enc);
    var out: [16]i64 = undefined;
    const n = try dec.decode(&out);
    try testing.expectEqual(@as(usize, values.len), n);
    try testing.expectEqualSlices(i64, &values, out[0..n]);
}

test "high-bit-width i64 deltas (bw 59..64) round-trip" {
    // Alternating ±huge deltas force mini-block bit widths near 64 — the case
    // where a u64 bit accumulator dropped the top bits on both encode (u<<bits
    // overflows) and decode (refill past bit 63). Both buffers are u128 now.
    // Cross-checked against the apache delta_binary_packed.parquet corpus file,
    // whose bitwidth59..64 columns now match pyarrow/DuckDB exactly.
    var values: [128]i64 = undefined;
    var seed: u64 = 0x9E3779B97F4A7C15;
    var i: usize = 0;
    while (i < values.len) : (i += 1) {
        // xorshift for spread-out values that need wide deltas
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        values[i] = @bitCast(seed);
    }
    const enc = try encode(i64, testing.allocator, &values, 128, 4);
    defer testing.allocator.free(enc);

    var dec = try Decoder(i64).init(enc);
    var out: [128]i64 = undefined;
    const n = try dec.decode(&out);
    try testing.expectEqual(@as(usize, values.len), n);
    try testing.expectEqualSlices(i64, &values, out[0..n]);
}

test "spans two blocks" {
    var values: [200]i32 = undefined;
    var i: usize = 0;
    while (i < values.len) : (i += 1) values[i] = @intCast(i * i);
    const enc = try encode(i32, testing.allocator, &values, 128, 4); // 128/block, 200 values → 2 blocks
    defer testing.allocator.free(enc);

    var dec = try Decoder(i32).init(enc);
    var out: [256]i32 = undefined;
    const n = try dec.decode(&out);
    try testing.expectEqual(@as(usize, values.len), n);
    try testing.expectEqualSlices(i32, &values, out[0..n]);
}

test "empty stream returns 0" {
    const enc = try encode(i32, testing.allocator, &[_]i32{}, 128, 4);
    defer testing.allocator.free(enc);

    var dec = try Decoder(i32).init(enc);
    var out: [4]i32 = undefined;
    const n = try dec.decode(&out);
    try testing.expectEqual(@as(usize, 0), n);
}

test "partial decode preserves state across calls" {
    var values: [50]i32 = undefined;
    var i: usize = 0;
    while (i < values.len) : (i += 1) values[i] = @intCast(i * 3);
    const enc = try encode(i32, testing.allocator, &values, 128, 4);
    defer testing.allocator.free(enc);

    var dec = try Decoder(i32).init(enc);
    var out: [10]i32 = undefined;

    var got: usize = 0;
    while (got < values.len) {
        const n = try dec.decode(&out);
        if (n == 0) break;
        try testing.expectEqualSlices(i32, values[got .. got + n], out[0..n]);
        got += n;
    }
    try testing.expectEqual(values.len, got);
}

/// Fill `out` with a sequence whose deltas need roughly `bits` bits (0 = arithmetic progression).
fn fillPattern(comptime T: type, out: []T, bits: u7, seed0: u64) void {
    var seed: u64 = seed0 | 1;
    var v: T = @truncate(@as(i64, @bitCast(seed)));
    for (out) |*o| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        const step: T = if (bits == 0)
            -3
        else if (bits >= @bitSizeOf(T))
            @bitCast(@as(@Int(.unsigned, @bitSizeOf(T)), @truncate(seed)))
        else
            @intCast(@as(u64, seed) & ((@as(u64, 1) << @intCast(bits)) - 1));
        v +%= step;
        o.* = v;
    }
}

/// Decode `enc` handing the decoder `take`-sized slices (cycling through `takes`) and compare.
fn expectDecodes(comptime T: type, enc: []const u8, want: []const T, takes: []const usize) !void {
    var dec = try Decoder(T).init(enc);
    const out = try testing.allocator.alloc(T, want.len + 64);
    defer testing.allocator.free(out);
    var got: usize = 0;
    var t: usize = 0;
    while (true) : (t += 1) {
        const take = @min(takes[t % takes.len], out.len - got);
        const n = try dec.decode(out[got..][0..take]);
        if (n == 0 and take > 0) break;
        got += n;
    }
    try testing.expectEqual(want.len, got);
    try testing.expectEqualSlices(T, want, out[0..got]);
    // The decoder leaves `pos` at the stream end, which chained streams depend on.
    try testing.expectEqual(enc.len, dec.pos);
}

test "miniblock sizes 32/64/128/256 x odd counts x bit widths x take patterns" {
    const layouts = [_][2]u32{ .{ 128, 4 }, .{ 128, 2 }, .{ 256, 2 }, .{ 256, 1 }, .{ 1024, 4 }, .{ 2048, 16 } };
    const counts = [_]usize{ 1, 2, 31, 32, 33, 65, 129, 257, 1000, 4097 };
    const takes = [_][]const usize{
        &.{100000}, &.{1},        &.{ 3, 7 }, &.{31},
        &.{32},     &.{ 33, 95 }, &.{1000},   &.{ 1, 255, 64, 17 },
    };
    inline for (.{ i32, i64 }) |T| {
        const bit_choices = [_]u7{ 0, 1, 5, 13, 31, 32, 40, 57, 58, 63, 64 };
        for (bit_choices) |bits| {
            if (bits > @bitSizeOf(T)) continue;
            for (layouts) |lay| for (counts) |count| {
                const values = try testing.allocator.alloc(T, count);
                defer testing.allocator.free(values);
                fillPattern(T, values, bits, count *% 0x9E37 +% bits);
                const enc = try encode(T, testing.allocator, values, lay[0], lay[1]);
                defer testing.allocator.free(enc);
                for (takes) |tk| try expectDecodes(T, enc, values, tk);
            };
        }
    }
}

test "bw=0 miniblocks across every miniblock size" {
    inline for (.{ i32, i64 }) |T| {
        for ([_][2]u32{ .{ 128, 4 }, .{ 128, 2 }, .{ 256, 2 }, .{ 256, 1 } }) |lay| {
            var values: [777]T = undefined;
            for (&values, 0..) |*v, i| v.* = 5 - 3 * @as(T, @intCast(i));
            const enc = try encode(T, testing.allocator, &values, lay[0], lay[1]);
            defer testing.allocator.free(enc);
            // Header (4 varints) then per block: min_delta + width bytes, no data bytes.
            try testing.expect(enc.len < 64);
            try expectDecodes(T, enc, &values, &.{ 7, 100000 });
        }
    }
}

test "bw=64 i64 at miniblock size 256" {
    var values: [600]i64 = undefined;
    fillPattern(i64, &values, 64, 42);
    const enc = try encode(i64, testing.allocator, &values, 256, 1);
    defer testing.allocator.free(enc);
    var probe = try Decoder(i64).init(enc);
    var two: [2]i64 = undefined;
    _ = try probe.decode(&two);
    try testing.expectEqual(@as(u8, 64), probe.mini_block_bit_widths[0]);
    try expectDecodes(i64, enc, &values, &.{100000});
    try expectDecodes(i64, enc, &values, &.{ 5, 31, 33 });
}

test "i32 deltas wrap around" {
    // Full-range i32 values: deltas overflow i32 and must wrap mod 2^32, exactly as the writer did.
    var values: [513]i32 = undefined;
    for (&values, 0..) |*v, i| {
        const k: i32 = @intCast(i);
        v.* = if (i % 2 == 0) std.math.maxInt(i32) - k else std.math.minInt(i32) + k;
    }
    for ([_][2]u32{ .{ 128, 4 }, .{ 128, 2 }, .{ 256, 1 } }) |lay| {
        const enc = try encode(i32, testing.allocator, &values, lay[0], lay[1]);
        defer testing.allocator.free(enc);
        try expectDecodes(i32, enc, &values, &.{100000});
        try expectDecodes(i32, enc, &values, &.{ 1, 30, 70 });
    }
}

test "stream cut short after the last value's bytes still decodes; cut further errors" {
    // 40 values = first + 39 deltas: one 256-value miniblock of which only 39 are real.
    var values: [40]i64 = undefined;
    fillPattern(i64, &values, 13, 7);
    const enc = try encode(i64, testing.allocator, &values, 256, 1);
    defer testing.allocator.free(enc);
    const full_mb = 256 * 13 / 8;
    const needed = (39 * 13 + 7) / 8;
    const trimmed = enc[0 .. enc.len - full_mb + needed];

    var dec = try Decoder(i64).init(trimmed);
    var out: [64]i64 = undefined;
    try testing.expectEqual(@as(usize, 40), try dec.decode(&out));
    try testing.expectEqualSlices(i64, &values, out[0..40]);
    try testing.expectEqual(trimmed.len, dec.pos);

    var short = try Decoder(i64).init(trimmed[0 .. trimmed.len - 1]);
    try testing.expectError(error.UnexpectedEndOfStream, short.decode(&out));
}

test "pos lands at end of stream when followed by more bytes" {
    var values: [300]i32 = undefined;
    fillPattern(i32, &values, 9, 3);
    const enc = try encode(i32, testing.allocator, &values, 256, 2);
    defer testing.allocator.free(enc);
    const tail: [40]u8 = @splat(0xAB);
    const chained = try std.mem.concat(testing.allocator, u8, &.{ enc, &tail });
    defer testing.allocator.free(chained);
    var dec = try Decoder(i32).init(chained);
    var out: [300]i32 = undefined;
    try testing.expectEqual(@as(usize, 300), try dec.decode(&out));
    try testing.expectEqualSlices(i32, &values, &out);
    try testing.expectEqual(enc.len, dec.pos);
}

test "miniblock size not a multiple of 32 is rejected" {
    var values: [10]i32 = undefined;
    fillPattern(i32, &values, 4, 1);
    const enc = try encode(i32, testing.allocator, &values, 128, 8); // 16-value miniblocks
    defer testing.allocator.free(enc);
    try testing.expectError(error.InvalidHeader, Decoder(i32).init(enc));
}

test "overlong header varint is rejected, not overflowed" {
    const enc = [_]u8{ 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01 };
    try testing.expectError(error.VarintOverflow, Decoder(i64).init(&enc));
}

test "header varints: maximum value, overflowing tenth byte, unterminated" {
    // block 128, 4 miniblocks, 1 value; the first value's zigzag varint is 2^64 - 1, i.e. minInt(i64).
    var dec = try Decoder(i64).init(&([_]u8{ 0x80, 0x01, 0x04, 0x01 } ++ @as([9]u8, @splat(0xff)) ++ [_]u8{0x01}));
    var out: [1]i64 = undefined;
    try testing.expectEqual(@as(usize, 1), try dec.decode(&out));
    try testing.expectEqual(@as(i64, std.math.minInt(i64)), out[0]);

    // A value count of 2^64 used to wrap to zero and decode as an empty stream.
    const nine_cont = @as([9]u8, @splat(0x80));
    const head = [_]u8{ 0x80, 0x01, 0x04 };
    try testing.expectError(error.VarintOverflow, Decoder(i64).init(&(head ++ nine_cont ++ [_]u8{0x02})));
    try testing.expectError(error.UnexpectedEndOfStream, Decoder(i64).init(&(head ++ nine_cont)));
}

test "encodeFast writes the same bytes as encode" {
    var prng = std.Random.DefaultPrng.init(0xdb9);
    const r = prng.random();
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    for (0..2000) |iter| {
        _ = arena_state.reset(.retain_capacity);
        const n = r.uintLessThan(usize, if (iter % 20 == 0) 20000 else 600);
        inline for (.{ i32, i64 }) |T| {
            const vals = try a.alloc(T, n);
            const shape = r.uintLessThan(u8, 5);
            var acc: T = r.int(T);
            for (vals) |*v| {
                v.* = switch (shape) {
                    0 => r.int(T),
                    1 => blk: {
                        acc +%= @intCast(r.uintLessThan(u16, 100));
                        break :blk acc;
                    },
                    2 => @intCast(r.uintLessThan(u8, 4)),
                    3 => if (r.uintLessThan(u8, 10) == 0) std.math.minInt(T) else std.math.maxInt(T),
                    else => acc,
                };
            }
            for ([_][2]u32{ .{ 128, 4 }, .{ 128, 1 }, .{ 256, 8 }, .{ 32, 1 } }) |bm| {
                const want = try encode(T, a, vals, bm[0], bm[1]);
                const got = try encodeFast(T, a, vals, bm[0], bm[1]);
                try testing.expectEqualSlices(u8, want, got);
            }
        }
    }
}

test "a malformed i64 miniblock width is rejected before its dispatcher" {
    var bytes: [310]u8 = @splat(0);
    // 128-value block, four 32-value miniblocks, 33 values; i64 cannot take width 65.
    @memcpy(bytes[0..7], &[_]u8{ 0x80, 0x01, 0x04, 0x21, 0, 0, 65 });
    var decoder = try Decoder(i64).init(&bytes);
    var out: [33]i64 = undefined;
    try std.testing.expectError(error.InvalidHeader, decoder.decode(&out));
}

test "widths of miniblocks that hold no value may be anything" {
    var out: [40]i32 = undefined;
    var want: [40]i32 = undefined;
    for (&want, 0..) |*v, i| v.* = @intCast(i * i);
    // Of 33 values one is in the header and 32 fill the first miniblock. The next one takes a second.
    for ([_]usize{ 2, 33, 34 }, [_]usize{ 1, 1, 2 }) |n, needed| {
        const enc = try encode(i32, testing.allocator, want[0..n], 128, 4);
        defer testing.allocator.free(enc);
        const widths = enc[6..10]; // after 128 (two bytes), 4, the count, the first value and the smallest delta
        for (widths[needed..]) |w| try testing.expectEqual(0, w);
        @memset(widths[needed..], 0xff);
        // What comes behind the stream is still found.
        const more = try std.mem.concat(testing.allocator, u8, &.{ enc, "next" });
        defer testing.allocator.free(more);
        var d = try Decoder(i32).init(more);
        try testing.expectEqual(n, try d.decode(out[0..n]));
        try testing.expectEqualSlices(i32, want[0..n], out[0..n]);
        try testing.expectEqualStrings("next", more[d.pos..]);
        widths[needed - 1] = 0xff;
        var bad = try Decoder(i32).init(enc);
        try testing.expectError(error.InvalidHeader, bad.decode(out[0..n]));
    }
}

/// `values` as DuckDB writes them: with differences of 64 bits, each in `width` bits.
fn encodeWide(a: std.mem.Allocator, values: []const i32, width: u8, mini_block: usize) ![]u8 {
    var buf: std.ArrayList(u8) = .empty;
    errdefer buf.deinit(a);
    try writeUVarint(a, &buf, 4 * mini_block);
    try writeUVarint(a, &buf, 4);
    try writeUVarint(a, &buf, values.len);
    try writeZigzag(i64, a, &buf, values[0]);
    var from: usize = 1;
    while (from < values.len) : (from += 4 * mini_block) {
        const n = @min(4 * mini_block, values.len - from);
        var least: i64 = std.math.maxInt(i64);
        for (from..from + n) |i| least = @min(least, @as(i64, values[i]) - values[i - 1]);
        try writeZigzag(i64, a, &buf, least);
        const needed = (n + mini_block - 1) / mini_block;
        for (0..4) |i| try buf.append(a, if (i < needed) width else 0);
        const bits = try a.alloc(u8, needed * mini_block * width / 8);
        defer a.free(bits);
        @memset(bits, 0);
        for (0..n) |i| {
            const delta: u64 = @intCast(@as(i64, values[from + i]) - values[from + i - 1] - least);
            for (0..@min(width, 64)) |b| {
                const at = i * width + b;
                bits[at / 8] |= @as(u8, @intCast(delta >> @intCast(b) & 1)) << @intCast(at % 8);
            }
        }
        try buf.appendSlice(a, bits);
    }
    return buf.toOwnedSlice(a);
}

test "INT32 differences wider than 32 bits are read as the values they were made of" {
    const a = testing.allocator;
    const low = std.math.minInt(i32);
    const high = std.math.maxInt(i32);
    // The smallest page that takes 33 bits, and one of many blocks.
    var many: [1000]i32 = undefined;
    for (&many, 0..) |*v, i| v.* = switch (i % 5) {
        0 => low + @as(i32, @intCast(i)),
        3 => high - @as(i32, @intCast(i)),
        else => @as(i32, @intCast(i)) - 500,
    };
    for ([_][]const i32{ &.{ high, low, high }, &many }) |values| {
        for ([_]u8{ 33, 40, 57, 58, 64 }) |width| for ([_]usize{ 32, 64 }) |mini_block| {
            const enc = try encodeWide(a, values, width, mini_block);
            defer a.free(enc);
            try expectDecodes(i32, enc, values, &.{100000});
            try expectDecodes(i32, enc, values, &.{ 1, 30, 70 });
            // Cut short in the first miniblock it is an error, as any other.
            var short = try Decoder(i32).init(enc[0..20]);
            var out: [1000]i32 = undefined;
            try testing.expectError(error.UnexpectedEndOfStream, short.decode(out[0..values.len]));
        };
    }
    const enc = try encodeWide(a, &.{ 1, 2 }, 65, 32);
    defer a.free(enc);
    var bad = try Decoder(i32).init(enc);
    var out: [2]i32 = undefined;
    try testing.expectError(error.InvalidHeader, bad.decode(&out));
}

test "blocks with more than 16 miniblocks decode cleanly and reject truncated width headers" {
    const a = testing.allocator;
    inline for (.{ i32, i64 }) |T| {
        var values: [1100]T = undefined;
        for (&values, 0..) |*v, i| v.* = if (i % 7 == 0) -@as(T, @intCast(i * 13)) else @as(T, @intCast(i * 3));
        // Parquet.Net default layout (1024/32) and a wider one (4096/128), ending mid-block.
        for ([_][2]u32{ .{ 1024, 32 }, .{ 4096, 128 } }) |shape| {
            const enc = try encodeFast(T, a, &values, shape[0], shape[1]);
            defer a.free(enc);
            try expectDecodes(T, enc, &values, &.{10000});
            try expectDecodes(T, enc, &values, &.{ 1, 17, 65, 200 });
            // Cutting inside the miniblock bit-width table must return UnexpectedEndOfStream.
            var short = try Decoder(T).init(enc[0..12]);
            var out: [8]T = undefined;
            try testing.expectError(error.UnexpectedEndOfStream, short.decode(&out));
        }
    }
}
