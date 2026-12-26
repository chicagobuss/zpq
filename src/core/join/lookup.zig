//! A join as a lookup (0.6.0 prototype, `exp/joins-lookup`).
//!
//! The build side of a two-table N:1 equi-join is read once into a `Join`: its surviving keys (after its own filter)
//! map to dense slots, and every build column the rest of the query reads becomes a per-slot code into one global
//! dictionary of that column's values. The probe side is the ordinary single-table scan:
//!   - the join is one AND conjunct, a `.lookup` filter leaf on the foreign key (`plan.Conjunct.lookup` on the gated
//!     paths), so the FK decodes deferred like any later conjunct and the lookup narrows the rows that survive;
//!   - each build column is a virtual leaf appended to the probe's schema (`augment`), published after the filter as
//!     a coded column (`column`): codes into the build's dictionary, which filters, CASE, `agg_coded` and grouping
//!     consume as they consume a dictionary-encoded column.
//!
//! Keys decide their structure from facts verified on decode, never from statistics alone: a dense rank map (a bit
//! per key in the surviving domain, a rank per 64 bits) when it costs fewer bytes than a hash table, else an
//! open-addressing table. A key seen twice refuses the join (N:1 only). A NULL foreign key matches nothing, as in SQL.
//! Slots are a function of the keys alone (rank order, or (row group, row) order for the hash table), so nothing
//! downstream depends on `-j`. A build column's NULL is a bit of its slot (`Payload.nulls`), and reads as a LEFT
//! join's miss does.
const std = @import("std");
const schema = @import("../schema.zig");
const EMPTY: u32 = std.math.maxInt(u32);

const Hash = struct {
    keys: []i64,
    slots: []u32,
    /// A blocked Bloom filter over the keys, four bits of a word per key: most probes of a large build miss, and a
    /// miss here costs a cached word instead of the table's lines. Built from the build alone (`build`), so the
    /// memory it holds never depends on the host; empty where the budget leaves no room for it.
    bloom: []u64 = &.{},
    bloom_shift: u6 = 0,
    /// Whether probes read `bloom`: where the table outgrows a worker's L2, or as forced. Speed only: a probe the
    /// filter passes still finds its key in the table, so the answer is the same either way.
    use_bloom: bool = false,

    fn home(h: *const Hash, k: i64) usize {
        // Capacity is at least 16, so the shift stays below 64.
        const shift: u6 = @intCast(64 - @as(u7, std.math.log2_int(usize, h.keys.len)));
        return @intCast((@as(u64, @bitCast(k)) *% 0x9E3779B97F4A7C15) >> shift);
    }

    /// The word of `k` and the bits it sets there: a second mix, so the bits do not follow the table's home.
    fn bloomWord(h: *const Hash, k: i64) usize {
        return @intCast((@as(u64, @bitCast(k)) *% 0xD6E8FEB86659FD93) >> h.bloom_shift);
    }

    /// Four bit positions from the product's top 24 bits: its low bits repeat for keys that differ only high up.
    fn bloomBits(k: i64) u64 {
        const x = (@as(u64, @bitCast(k)) ^ (@as(u64, @bitCast(k)) >> 29)) *% 0xBF58476D1CE4E5B9;
        var bits: u64 = 0;
        inline for (0..4) |b| bits |= @as(u64, 1) << @intCast((x >> (40 + 6 * b)) & 63);
        return bits;
    }

    /// False only for a key the build does not hold.
    fn mayHold(h: *const Hash, k: i64) bool {
        if (!h.use_bloom) return true;
        const bits = bloomBits(k);
        return h.bloom[h.bloomWord(k)] & bits == bits;
    }

    fn find(h: *const Hash, k: i64) ?u32 {
        const mask = h.keys.len - 1;
        var i = h.home(k);
        while (h.slots[i] != EMPTY) : (i = (i + 1) & mask) if (h.keys[i] == k) return h.slots[i];
        return null;
    }

    fn slot(h: *const Hash, k: i64) ?u32 {
        return if (h.mayHold(k)) h.find(k) else null;
    }

    fn initBloom(h: *Hash, a: std.mem.Allocator, n: usize) error{OutOfMemory}!void {
        const words = bloomWords(n);
        h.bloom = try a.alloc(u64, words);
        @memset(h.bloom, 0);
        h.bloom_shift = @intCast(64 - @as(u7, std.math.log2_int(usize, words)));
    }
};

/// How a foreign key's stored integer reads as the build's key, which is held in 64 bits: its own value, or for a
/// 64-bit unsigned key its bits.
pub const KeyRead = enum {
    /// Sign-extended.
    same,
    /// A 32-bit unsigned key, whose value every wider integer holds.
    zero_extend,
    /// A 64-bit unsigned key and a signed one: with the top bit set, one is above 2^63 and the other negative.
    no_top_bit,

    fn key(read: KeyRead, v: anytype) ?i64 {
        return switch (read) {
            .same => v,
            .zero_extend => if (@TypeOf(v) == i32) @as(u32, @bitCast(v)) else v,
            .no_top_bit => if (v < 0) null else v,
        };
    }
};

/// The SQL domain a key's stored integers compare in. Two keys join only within one, or as integers of either sign
/// (`reads`): the same integers mean the same value there, where a timestamp in another unit or a DECIMAL of another
/// scale would match integers that are not equal values (or miss ones that are). A DECIMAL key is not in this release:
/// the build reads a DECIMAL as its f64 view. Strings compare by their bytes, as DuckDB's do, and bytes with no type
/// (a BLOB) only with their like.
pub const KeyDomain = union(enum) {
    /// Plain or signed integers, of any width (they widen to i64 exactly).
    signed,
    /// Unsigned integers, stored in this physical type: one past the signed range has its top bit set.
    unsigned: schema.Type,
    date,
    timestamp: struct { unit: std.meta.Tag(schema.TimeUnit), utc: bool },
    time: struct { unit: std.meta.Tag(schema.TimeUnit), utc: bool },
    string,
    bytes,

    /// Null for a key no lookup takes: not stored as INT32, INT64 or BYTE_ARRAY, or a logical type with no equality
    /// of integers or bytes (an ENUM, JSON or DECIMAL in a BYTE_ARRAY).
    pub fn of(e: schema.SchemaElement) ?KeyDomain {
        const t = e.type orelse return null;
        if (t == .BYTE_ARRAY) {
            const lt = e.effectiveLogicalType() orelse return .bytes;
            return if (lt == .STRING) .string else null;
        }
        if (t != .INT32 and t != .INT64) return null;
        const lt = e.effectiveLogicalType() orelse return .signed;
        return switch (lt) {
            .INTEGER => |i| if (i.isSigned) .signed else .{ .unsigned = t },
            .DATE => .date,
            .TIMESTAMP => |ts| .{ .timestamp = .{ .unit = std.meta.activeTag(ts.unit), .utc = ts.isAdjustedToUTC } },
            .TIME => |tm| .{ .time = .{ .unit = std.meta.activeTag(tm.unit), .utc = tm.isAdjustedToUTC } },
            else => null,
        };
    }

    /// How a foreign key of this domain reads as a `key` of the build's; null where the two do not compare.
    /// Text and BLOBs compare by their stored bytes.
    pub fn reads(fk: KeyDomain, key: KeyDomain) ?KeyRead {
        if (fk.text() and key.text()) return .same;
        if (!fk.integer() or !key.integer()) return if (std.meta.eql(fk, key)) .same else null;
        if (fk.own() == .zero_extend) return .zero_extend;
        const wide: KeyDomain = .{ .unsigned = .INT64 };
        return if (std.meta.eql(fk, wide) == std.meta.eql(key, wide)) .same else .no_top_bit;
    }

    /// How the build reads a key of this domain.
    fn own(d: KeyDomain) KeyRead {
        return if (std.meta.eql(d, .{ .unsigned = .INT32 })) .zero_extend else .same;
    }

    fn integer(d: KeyDomain) bool {
        return d == .signed or d == .unsigned;
    }

    fn text(d: KeyDomain) bool {
        return d == .string or d == .bytes;
    }
};

// ---------------------------------------------------------------- probe

// ---------------------------------------------------------------- build

/// Words for `n` keys at a word per 8 of them (a power of two), about 3% false positives at four bits a key.
fn bloomWords(n: usize) usize {
    return std.math.ceilPowerOfTwoAssert(usize, @max(64, n / 8 + 1));
}

// ---------------------------------------------------------------- group-join

test "a Bloom filter never refuses a key its build holds" {
    const a = std.testing.allocator;
    for ([_]usize{ 1, 100, 10_000 }) |n| {
        const words = bloomWords(n);
        var h: Hash = .{ .keys = &.{}, .slots = &.{}, .bloom = try a.alloc(u64, words), .use_bloom = true };
        defer a.free(h.bloom);
        @memset(h.bloom, 0);
        h.bloom_shift = @intCast(64 - @as(u7, std.math.log2_int(usize, words)));
        for (0..n) |i| h.bloom[h.bloomWord(@intCast(i * 31))] |= Hash.bloomBits(@intCast(i * 31));
        var refused: usize = 0;
        for (0..n) |i| try std.testing.expect(h.mayHold(@intCast(i * 31)));
        // Keys it does not hold: most are refused (about 3% pass at a word per 8 keys).
        for (0..n) |i| refused += @intFromBool(!h.mayHold(@intCast(i * 31 + 7)));
        if (n >= 100) try std.testing.expect(refused * 100 >= n * 90);
    }
}

test "join keys: integers of either sign compare by value" {
    const expectEqual = std.testing.expectEqual;
    const u32_key: KeyDomain = .{ .unsigned = .INT32 };
    const u64_key: KeyDomain = .{ .unsigned = .INT64 };
    const date: KeyDomain = .date;
    const signed: KeyDomain = .signed;
    try expectEqual(@as(?KeyRead, .zero_extend), u32_key.reads(.signed));
    try expectEqual(@as(?KeyRead, .zero_extend), u32_key.reads(u32_key));
    try expectEqual(@as(?KeyRead, .zero_extend), u32_key.reads(u64_key));
    try expectEqual(@as(?KeyRead, .no_top_bit), u64_key.reads(.signed));
    try expectEqual(@as(?KeyRead, .no_top_bit), u64_key.reads(u32_key));
    try expectEqual(@as(?KeyRead, .same), u64_key.reads(u64_key));
    try expectEqual(@as(?KeyRead, .no_top_bit), signed.reads(u64_key));
    try expectEqual(@as(?KeyRead, .same), signed.reads(u32_key));
    try expectEqual(@as(?KeyRead, .same), date.reads(.date));
    try expectEqual(@as(?KeyRead, null), date.reads(.signed));
    try expectEqual(@as(?KeyRead, null), signed.reads(.string));

    try expectEqual(@as(?i64, 4294967295), KeyRead.zero_extend.key(@as(i32, -1)));
    try expectEqual(@as(?i64, -1), KeyRead.same.key(@as(i32, -1)));
    try expectEqual(@as(?i64, null), KeyRead.no_top_bit.key(@as(i64, -1)));
    try expectEqual(@as(?i64, 7), KeyRead.no_top_bit.key(@as(i64, 7)));
}
