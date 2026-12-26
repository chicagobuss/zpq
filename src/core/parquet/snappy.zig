const std = @import("std");
/// FFI to vendor/snappy (google/snappy 1.2.1 source-built). Used for
/// the COMPRESS path. Decompression still uses the hand-rolled
/// implementation below — it's correct, fast enough on the lambda
/// hot path (read side is rarely the bottleneck), and keeps tests
/// from depending on the C++ library.
const c_snappy = @import("snappy");

/// Decompress raw snappy data.
/// src: Compressed data.
/// dest: Pre-allocated buffer for uncompressed data (must be large enough).
/// Returns: Number of bytes written to dest.
///
/// Google Snappy is materially faster on the byte-bound decode path.
pub fn uncompress(src: []const u8, dest: []u8) !usize {
    return c_snappy.uncompress(src, dest) catch |err| switch (err) {
        error.OutputTooSmall => error.OutputTooSmall,
        error.InvalidInput => error.CorruptInput,
    };
}

test "snappy basic" {
    // "Wiki" encoded in snappy
    // 0x04 (len 4)
    // 0x0c (Literal len 4-1=3 stored in top 6 bits -> 0x0C, tag 00) "Wiki"
    const input = [_]u8{ 4, 0x0c, 'W', 'i', 'k', 'i' };
    var buf: [100]u8 = undefined;
    const len = try uncompress(&input, &buf);
    try std.testing.expectEqual(@as(usize, 4), len);
    try std.testing.expectEqualStrings("Wiki", buf[0..len]);
}

test "snappy repeat" {
    // "aaaaa" compressed: 5, 0x00, 'a', 0x01, 0x01
    // Preamble: 5 (uncompressed len)
    // 0x00: Literal tag 00, len 1 (0 >> 2 + 1 = 1). Value 'a'.
    // 0x01: Copy tag 01, len 4 (0x01 >> 2 & 7 + 4 = 4). Offset 1 (0x01).
    const input = [_]u8{ 0x05, 0x00, 'a', 0x01, 0x01 };
    var buf: [100]u8 = undefined;
    const len = try uncompress(&input, &buf);
    try std.testing.expectEqual(@as(usize, 5), len);
    try std.testing.expectEqualStrings("aaaaa", buf[0..len]);
}

// ============================================================================
// Compression
// ============================================================================

/// Encode a varint (used for uncompressed length preamble).
/// Returns number of bytes written.
fn encodeVarint(dest: []u8, value: u64) usize {
    var v = value;
    var i: usize = 0;
    while (v >= 0x80) {
        dest[i] = @intCast((v & 0x7f) | 0x80);
        v >>= 7;
        i += 1;
    }
    dest[i] = @intCast(v);
    return i + 1;
}

/// Compress with allocation - returns owned slice.
///
/// Uses the vendored google/snappy (C++) implementation via FFI.
/// The hand-rolled `compress` above is kept for tests and as a
/// reference, but is no longer used on the hot path: the C++
/// implementation hits ~250 MB/s on x86_64, vs our hand-rolled at
/// ~75 MB/s on the same machine.
pub fn compressAlloc(allocator: std.mem.Allocator, src: []const u8) ![]u8 {
    if (src.len >= long) return compressLong(allocator, src);
    const max_len = c_snappy.maxCompressedLength(src.len);
    const buf = try allocator.alloc(u8, max_len);
    errdefer allocator.free(buf);

    const compressed_len = c_snappy.compress(src, buf) catch |err| switch (err) {
        error.OutputTooSmall => return error.OutputTooSmall,
        error.InvalidInput => return error.CorruptInput,
    };

    // Shrink to actual size.
    if (compressed_len < max_len) {
        return allocator.realloc(buf, compressed_len) catch buf[0..compressed_len];
    }
    return buf[0..compressed_len];
}

/// An input of so many bytes is compressed by `compressLong`.
const long = 4 << 20;
/// Snappy compresses each block of this size by itself.
const block = 64 << 10;

/// The same bytes as in one call, without room for the worst case, which is a sixth more than the input. There is
/// nothing in front of the blocks but the length of the whole, so each goes through a small buffer to its place.
fn compressLong(allocator: std.mem.Allocator, src: []const u8) ![]u8 {
    const buffer = try allocator.alloc(u8, c_snappy.maxCompressedLength(block));
    defer allocator.free(buffer);
    var out: std.ArrayList(u8) = try .initCapacity(allocator, mostOfLong(src.len));
    errdefer out.deinit(allocator);
    out.items.len = encodeVarint(out.allocatedSlice(), src.len);
    var from: usize = 0;
    while (from < src.len) : (from += block) {
        const own = src[from..][0..@min(block, src.len - from)];
        const n = c_snappy.compress(own, buffer) catch |err| switch (err) {
            error.OutputTooSmall => return error.OutputTooSmall,
            error.InvalidInput => return error.CorruptInput,
        };
        var length: [10]u8 = undefined;
        try out.appendSlice(allocator, buffer[encodeVarint(&length, own.len)..n]);
    }
    return allocator.realloc(out.allocatedSlice(), out.items.len) catch out.items;
}

/// What so many bytes take at most: a literal of up to 60 bytes has one byte in front, a longer one three at most, and
/// the copy that comes between two of them saves one.
fn mostOfLong(n: usize) usize {
    return n + n / 64 + 3 * (n / block + 1) + 10;
}

test "a long input that is compressed block by block has the same bytes as in one call" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var random: std.Random.DefaultPrng = .init(20);
    const r = random.random();
    const src = try t.allocator.alloc(u8, long + 3 * block);
    defer t.allocator.free(src);
    const whole = try t.allocator.alloc(u8, c_snappy.maxCompressedLength(src.len));
    defer t.allocator.free(whole);
    // Nothing repeats; copies of the shortest kind come between literals that just need a longer tag; all is the same;
    // words from a short list.
    for (0..4) |kind| {
        switch (kind) {
            0 => r.bytes(src),
            1 => {
                r.bytes(src);
                var at: usize = 65;
                while (at + 4 <= src.len) : (at += 65) @memcpy(src[at..][0..4], src[at - 65 ..][0..4]);
            },
            2 => @memset(src, 'x'),
            else => for (src, 0..) |*c, i| {
                c.* = "the quick brown fox "[(i + i / 1000 * r.uintLessThan(usize, 2)) % 20];
            },
        }
        for ([_]usize{ long, long + 1, long + block - 1, long + block, src.len }) |len| {
            const n = try c_snappy.compress(src[0..len], whole);
            try t.expectEqualSlices(u8, whole[0..n], try compressLong(arena.allocator(), src[0..len]));
            try t.expect(n <= mostOfLong(len));
            _ = arena.reset(.free_all);
        }
    }
}

test "snappy compress sparse-bool-like pattern roundtrip" {
    // Mirrors the bool_sparse output: mostly-zero bit-packed bytes.
    const allocator = std.testing.allocator;

    // Build a 3266-byte payload that looks like our def-prefix + values:
    // first 4 bytes = u32 LE length of the RLE-encoded def levels, then
    // some RLE bytes, then bit-packed values mostly zero.
    var input: [3266]u8 = undefined;
    var i: usize = 0;
    while (i < input.len) : (i += 1) input[i] = 0;
    // Sprinkle a few non-zero bytes to mimic the actual data.
    input[0] = 0x10;
    input[1] = 0x40;
    input[100] = 0x05;
    input[500] = 0x09;
    input[1000] = 0x21;
    input[2000] = 0x36;
    input[3000] = 0x4e;
    input[3265] = 0x07;

    const compressed = try compressAlloc(allocator, &input);
    defer allocator.free(compressed);

    var out = try allocator.alloc(u8, input.len);
    defer allocator.free(out);
    const dec_len = try uncompress(compressed, out);
    try std.testing.expectEqual(input.len, dec_len);
    try std.testing.expectEqualSlices(u8, &input, out[0..dec_len]);
}

test "snappy compress regression: size=294 k%256 pattern" {
    // First failing case found by sweep. Deterministic.
    const allocator = std.testing.allocator;
    const size = 294;
    const input = try allocator.alloc(u8, size);
    defer allocator.free(input);
    for (input, 0..) |*b, k| b.* = @intCast(k % 256);

    const compressed = try compressAlloc(allocator, input);
    defer allocator.free(compressed);

    const out = try allocator.alloc(u8, size);
    defer allocator.free(out);
    const dec_len = try uncompress(compressed, out);
    if (dec_len != size) {
        std.debug.print("\nsnappy roundtrip: size={d} dec_len={d} compressed_len={d}\n", .{ size, dec_len, compressed.len });
        std.debug.print("last 30 compressed bytes (offsets {d}..{d}): ", .{ compressed.len - 30, compressed.len });
        for (compressed[compressed.len - 30 ..]) |b| std.debug.print("{x:0>2} ", .{b});
        std.debug.print("\n", .{});
    }
    try std.testing.expectEqual(size, dec_len);
}

test "snappy compress: copy-byte tag-narrowing regression sweep" {
    // Sweep many sizes that trigger long backward-references. Each
    // compressed output must decompress to the original bytes.
    const allocator = std.testing.allocator;
    var size: usize = 200;
    while (size <= 600) : (size += 1) {
        const input = try allocator.alloc(u8, size);
        defer allocator.free(input);
        for (input, 0..) |*b, k| b.* = @intCast(k % 256);

        const compressed = try compressAlloc(allocator, input);
        defer allocator.free(compressed);

        const out = try allocator.alloc(u8, size);
        defer allocator.free(out);
        const dec_len = try uncompress(compressed, out);
        try std.testing.expectEqual(size, dec_len);
        try std.testing.expectEqualSlices(u8, input, out[0..dec_len]);
    }
}
