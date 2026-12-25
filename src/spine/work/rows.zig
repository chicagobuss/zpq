//! Rows held in memory, and what it means for two keys to be equal or in order: the rules for NULL, NaN, -0.0, text and
//! dictionaries. GROUP BY, joins, sorts and windows all use these, so the rules are the same everywhere.
const std = @import("std");
const C = @import("../contract.zig");
const shapes = @import("../shapes.zig");
const bytes = @import("../../core/bytes.zig");
const cmp = @import("../../core/cmp.zig");
const Allocator = std.mem.Allocator;
const rows = @This();

const hash_seed: u64 = 0x9e37_79b9_7f4a_7c15;
pub const null_hash: u64 = 0x517c_c1b7_2722_0a95;
const dict_hash_stack_max: usize = 1024;

/// How many rows a loop takes at a time, so that what it needs for each has room on the stack.
pub const block = 1024;

pub const Nulls = enum { equal, distinct };

pub const Value = union(C.Lane) {
    boolean: bool,
    int: i64,
    wide: i128,
    double: f64,
    bytes: C.Text,

    pub fn equal(a: Value, b: Value) bool {
        if (@as(C.Lane, a) != @as(C.Lane, b)) return false;
        return switch (a) {
            .boolean => |av| av == b.boolean,
            .int => |av| av == b.int,
            .wide => |av| av == b.wide,
            .double => |av| canonDoubleBits(av) == canonDoubleBits(b.double),
            .bytes => |av| bytes.keyEql(av, b.bytes),
        };
    }

    pub fn order(a: Value, b: Value) std.math.Order {
        std.debug.assert(@as(C.Lane, a) == @as(C.Lane, b));
        return switch (a) {
            .boolean => |av| cmp.orderScalar(bool, av, b.boolean),
            .int => |av| cmp.orderScalar(i64, av, b.int),
            .wide => |av| cmp.orderScalar(i128, av, b.wide),
            .double => |av| cmp.orderScalar(f64, av, b.double),
            .bytes => |av| cmp.orderScalar(C.Text, av, b.bytes),
        };
    }
};

pub const Source = union(enum) {
    columns: []const C.Column,
    set: *const RowSet,

    fn colCount(self: Source) usize {
        return switch (self) {
            .columns => |cols| cols.len,
            .set => |s| s.cols.len,
        };
    }

    fn colType(self: Source, col_idx: usize) C.Lane {
        return switch (self) {
            .columns => |cols| columnType(cols[col_idx]),
            .set => |s| s.cols[col_idx].ty,
        };
    }

    pub fn value(self: Source, col_idx: usize, row: usize) ?Value {
        return switch (self) {
            .columns => |cols| rows.value(cols[col_idx], row),
            .set => |s| s.value(col_idx, row),
        };
    }

    /// Pre-resolved key comparator for a fixed pair of sources and NULL semantics.
    /// Picks each column's storage/type comparator once per tile instead of per row.
    /// Safe across `RowSet` growth because it holds the `Source` pointer, not backing slices.
    pub const Matcher = struct {
        a: Source,
        b: Source,
        nulls: Nulls,
        n: usize,
        ok: bool,
        fns: [4]ColEq = undefined,

        const ColEq = *const fn (Source, Source, usize, usize, usize) bool;

        pub fn init(a: Source, b: Source, nulls: Nulls) Matcher {
            const n = a.colCount();
            if (n != b.colCount()) return .{ .a = a, .b = b, .nulls = nulls, .n = n, .ok = false };
            var m: Matcher = .{ .a = a, .b = b, .nulls = nulls, .n = n, .ok = true };
            if (n <= m.fns.len) {
                for (0..n) |ci| {
                    const ty = a.colType(ci);
                    if (ty != b.colType(ci)) {
                        m.ok = false;
                        return m;
                    }
                    m.fns[ci] = resolveColEq(storageOf(a, ci), storageOf(b, ci), ty, nulls);
                }
            }
            return m;
        }

        pub inline fn equal(m: *const Matcher, a_row: usize, b_row: usize) bool {
            if (!m.ok) return false;
            if (m.n <= m.fns.len) {
                for (0..m.n) |ci| {
                    if (!m.fns[ci](m.a, m.b, ci, a_row, b_row)) return false;
                }
                return true;
            }
            return rows.equal(m.a, a_row, m.b, b_row, m.nulls);
        }
    };
};

pub const Indices = union(enum) {
    rows: []const usize,
    lanes: []const u32,
    opt: []const ?usize,
    range: struct { start: usize, len: usize },

    fn count(self: Indices) usize {
        return switch (self) {
            .rows => |r| r.len,
            .lanes => |r| r.len,
            .opt => |r| r.len,
            .range => |r| r.len,
        };
    }

    fn at(self: Indices, i: usize) ?usize {
        return switch (self) {
            .rows => |r| r[i],
            .lanes => |r| r[i],
            .opt => |r| r[i],
            .range => |r| r.start + i,
        };
    }
};

/// Some rows of a tile, at least one, in ascending order. Whoever works on rows is given these and not a bare list, so
/// that nobody has to guess from the tile whether they follow one another: they don't once they are sorted by something.
pub const Lanes = struct {
    each: []const u32,
    /// Whether none is left out between the first and the last.
    run: bool,

    pub fn of(each: []const u32) Lanes {
        if (std.debug.runtime_safety) for (each[0 .. each.len - 1], each[1..]) |one, next| std.debug.assert(one < next);
        return .{ .each = each, .run = each[each.len - 1] - each[0] == each.len - 1 };
    }

    /// The same rows, as a range if they are one.
    pub fn indices(lanes: Lanes) Indices {
        if (!lanes.run) return .{ .lanes = lanes.each };
        return .{ .range = .{ .start = lanes.each[0], .len = lanes.each.len } };
    }
};

pub const Gather = struct {
    segment: u64 = 0,
    first: u64 = 0,
    /// When true, copy gathered text bytes into one contiguous allocation per
    /// column. When false, borrow `C.Text` slices directly from `src`.
    copy_text: bool = true,
};

fn wordCount(n: usize) usize {
    return (n + 63) / 64;
}

inline fn setBit(bits: []u64, row: usize) void {
    bits[row >> 6] |= @as(u64, 1) << @truncate(row);
}

inline fn clearBit(bits: []u64, row: usize) void {
    bits[row >> 6] &= ~(@as(u64, 1) << @truncate(row));
}

pub const valid = C.isSet;

/// Make room for `n` more, in the steps in which a list grows that gets one at a time. So what it has to spare doesn't
/// depend on how many come at once, which is up to the length of the tiles.
pub fn reserve(list: anytype, alloc: Allocator, n: usize) !void {
    var capacity = list.capacity;
    while (capacity - list.items.len < n) capacity = @TypeOf(list.*).growCapacity(capacity + 1);
    try list.ensureTotalCapacityPrecise(alloc, capacity);
}

/// Packed NULL bits for one column. Empty `bits` with `has_null == false`
/// means every row is present. New words are appended as 0. A NULL's bit is
/// cleared explicitly.
pub const NullBits = struct {
    bits: std.ArrayList(u64) = .empty,
    has_null: bool = false,

    pub fn deinit(self: *NullBits, alloc: Allocator) void {
        self.bits.deinit(alloc);
        self.* = .{};
    }

    pub inline fn isValidAt(self: *const NullBits, row: usize) bool {
        if (!self.has_null) return true;
        return valid(self.bits.items, row);
    }

    fn growZero(self: *NullBits, alloc: Allocator, words: usize) !void {
        if (self.bits.items.len >= words) return;
        try reserve(&self.bits, alloc, words - self.bits.items.len);
        while (self.bits.items.len < words) self.bits.appendAssumeCapacity(0);
    }

    pub fn markNull(self: *NullBits, alloc: Allocator, row_idx: usize) !void {
        const needed = wordCount(row_idx + 1);
        try reserve(&self.bits, alloc, needed -| self.bits.items.len);
        if (!self.has_null) {
            const full_words = row_idx >> 6;
            const rem: u6 = @truncate(row_idx);
            for (0..full_words) |_| self.bits.appendAssumeCapacity(std.math.maxInt(u64));
            const last: u64 = if (rem == 0) 0 else (@as(u64, 1) << rem) - 1;
            self.bits.appendAssumeCapacity(last);
            self.has_null = true;
            return;
        }
        try self.growZero(alloc, needed);
        clearBit(self.bits.items, row_idx);
    }

    pub fn markPresent(self: *NullBits, alloc: Allocator, row_idx: usize) !void {
        if (!self.has_null) return;
        try self.growZero(alloc, wordCount(row_idx + 1));
        setBit(self.bits.items, row_idx);
    }

    pub fn shrink(self: *NullBits, prev_len: usize) void {
        if (!self.has_null) return;
        if (prev_len == 0) {
            self.bits.items.len = 0;
            self.has_null = false;
            return;
        }
        const nw = wordCount(prev_len);
        if (self.bits.items.len > nw) self.bits.items.len = nw;
        const rem: u6 = @truncate(prev_len);
        if (rem != 0 and self.bits.items.len == nw) {
            self.bits.items[nw - 1] &= (@as(u64, 1) << rem) - 1;
        }
    }

    fn beginFromPresent(self: *NullBits, alloc: Allocator, prev_len: usize, total: usize) !void {
        const needed = wordCount(total);
        try reserve(&self.bits, alloc, needed -| self.bits.items.len);
        if (!self.has_null) {
            const full_words = prev_len >> 6;
            const rem: u6 = @truncate(prev_len);
            for (0..full_words) |_| self.bits.appendAssumeCapacity(std.math.maxInt(u64));
            if (rem != 0) self.bits.appendAssumeCapacity((@as(u64, 1) << rem) - 1);
            self.has_null = true;
        }
        try self.growZero(alloc, needed);
    }

    /// Append `n` rows whose validity is `src_valid` (empty means all present).
    pub fn appendValid(self: *NullBits, alloc: Allocator, dest_len: usize, src_valid: []const u64, n: usize) !void {
        const src_has_null = src_valid.len > 0;
        if (!self.has_null and !src_has_null) return;
        try self.beginFromPresent(alloc, dest_len, dest_len + n);
        for (0..n) |i| {
            if (!src_has_null or valid(src_valid, i)) {
                setBit(self.bits.items, dest_len + i);
            } else {
                clearBit(self.bits.items, dest_len + i);
            }
        }
    }

    /// Append `n` rows from another column's NULL bits.
    pub fn appendFrom(self: *NullBits, alloc: Allocator, dest_len: usize, other: *const NullBits, n: usize) !void {
        if (!self.has_null and !other.has_null) return;
        try self.beginFromPresent(alloc, dest_len, dest_len + n);
        for (0..n) |i| {
            if (other.isValidAt(i)) {
                setBit(self.bits.items, dest_len + i);
            } else {
                clearBit(self.bits.items, dest_len + i);
            }
        }
    }
};

pub fn columnType(col: C.Column) C.Lane {
    return col.lane();
}

/// Read lane `row` across plain and dictionary columns. Checks validity first
/// so an absent lane (or its dictionary code) is never read.
pub fn value(col: C.Column, row: usize) ?Value {
    if (!valid(col.valid, row)) return null;
    return switch (col.data) {
        .boolean => |s| .{ .boolean = s[row] },
        .int => |s| .{ .int = s[row] },
        .wide => |s| .{ .wide = s[row] },
        .double => |s| .{ .double = s[row] },
        .bytes => |s| .{ .bytes = s[row] },
        .dictionary => |d| {
            const code = d.codes[row];
            return switch (d.values) {
                .boolean => |s| .{ .boolean = s[code] },
                .int => |s| .{ .int = s[code] },
                .wide => |s| .{ .wide = s[code] },
                .double => |s| .{ .double = s[code] },
                .bytes => |s| .{ .bytes = s[code] },
            };
        },
        .omitted => unreachable,
    };
}

/// Canonical bits matching DuckDB and zpq float rules: `NaN == NaN`, `-0.0 == +0.0`.
pub inline fn canonDoubleBits(v: f64) u64 {
    if (std.math.isNan(v)) return 0x7ff8_0000_0000_0000;
    if (v == 0.0) return 0;
    return @bitCast(v);
}

/// What a lane's values are.
pub fn Of(comptime lane: C.Lane) type {
    return @FieldType(Value, @tagName(lane));
}

/// Total SQL/DuckDB ordering for doubles: `-0.0 == +0.0`, `NaN == NaN`, `NaN > +inf`.
fn orderDouble(a: f64, b: f64) std.math.Order {
    return cmp.orderScalar(f64, a, b);
}

/// Composite key equality across columns or `RowSet`s under the given NULL rule
/// (`.equal` for GROUP BY / DISTINCT / PARTITION BY, `.distinct` for equi-join).
pub fn equal(a: Source, a_row: usize, b: Source, b_row: usize, nulls: Nulls) bool {
    const n = a.colCount();
    if (n != b.colCount()) return false;
    for (0..n) |ci| {
        const av = a.value(ci, a_row);
        const bv = b.value(ci, b_row);
        if (av == null or bv == null) {
            if (nulls == .distinct or av != null or bv != null) return false;
            continue;
        }
        if (!av.?.equal(bv.?)) return false;
    }
    return true;
}

/// Total SQL ordering for optional values across direction and NULL placement.
pub fn order(a: ?Value, b: ?Value, desc: bool, nulls_first: bool) std.math.Order {
    if (a == null or b == null) {
        if (a == null and b == null) return .eq;
        const a_first = (a == null and nulls_first) or (a != null and !nulls_first);
        return if (a_first) .lt else .gt;
    }
    const raw = a.?.order(b.?);
    return if (desc) raw.invert() else raw;
}

const ColStorage = enum { set, plain, dict };

fn storageOf(src: Source, ci: usize) ColStorage {
    return switch (src) {
        .set => .set,
        .columns => |cols| if (cols[ci].data == .dictionary) .dict else .plain,
    };
}

fn resolveColEq(a_st: ColStorage, b_st: ColStorage, ty: C.Lane, nulls: Nulls) Source.Matcher.ColEq {
    switch (a_st) {
        inline else => |as| switch (b_st) {
            inline else => |bs| switch (ty) {
                inline else => |t| return if (nulls == .equal)
                    &colEqFn(as, bs, t, .equal)
                else
                    &colEqFn(as, bs, t, .distinct),
            },
        },
    }
}

inline fn readValid(comptime st: ColStorage, src: Source, ci: usize, row: usize) bool {
    return switch (st) {
        .set => src.set.cols[ci].isValidAt(row),
        .plain, .dict => valid(src.columns[ci].valid, row),
    };
}

inline fn readTyped(comptime st: ColStorage, comptime ty: C.Lane, src: Source, ci: usize, row: usize) @FieldType(Value, @tagName(ty)) {
    return switch (st) {
        .set => switch (ty) {
            .boolean => src.set.cols[ci].data.boolean.items[row],
            .int => src.set.cols[ci].data.int.items[row],
            .wide => src.set.cols[ci].data.wide.items[row],
            .double => src.set.cols[ci].data.double.items[row],
            .bytes => blk: {
                const sp = src.set.cols[ci].data.bytes.items[row];
                break :blk src.set.text_bytes.items[sp.start .. sp.start + sp.len];
            },
        },
        .plain => @field(src.columns[ci].data, @tagName(ty))[row],
        .dict => blk: {
            const d = src.columns[ci].data.dictionary;
            break :blk @field(d.values, @tagName(ty))[d.codes[row]];
        },
    };
}

inline fn scalarEqual(comptime ty: C.Lane, a: @FieldType(Value, @tagName(ty)), b: @FieldType(Value, @tagName(ty))) bool {
    return switch (ty) {
        .boolean, .int, .wide => a == b,
        .double => canonDoubleBits(a) == canonDoubleBits(b),
        .bytes => bytes.keyEql(a, b),
    };
}

fn colEqFn(
    comptime a_st: ColStorage,
    comptime b_st: ColStorage,
    comptime ty: C.Lane,
    comptime nulls: Nulls,
) fn (Source, Source, usize, usize, usize) bool {
    return struct {
        fn cmp(a: Source, b: Source, ci: usize, a_row: usize, b_row: usize) bool {
            const av = readValid(a_st, a, ci, a_row);
            const bv = readValid(b_st, b, ci, b_row);
            if (!av or !bv) {
                return if (nulls == .distinct) false else (!av and !bv);
            }
            return scalarEqual(ty, readTyped(a_st, ty, a, ci, a_row), readTyped(b_st, ty, b, ci, b_row));
        }
    }.cmp;
}

pub inline fn mix64(x: u64) u64 {
    var z = x +% 0x9e37_79b9_7f4a_7c15;
    z = (z ^ (z >> 30)) *% 0xbf58_476d_1ce4_e5b9;
    z = (z ^ (z >> 27)) *% 0x94d0_49bb_1331_11eb;
    return z ^ (z >> 31);
}

/// The word that `mix64` made this of. Every hash has one.
inline fn unmix64(hash_: u64) u64 {
    var z = hash_;
    z = (z ^ (z >> 31) ^ (z >> 62)) *% 0x3196_42b2_d24d_8ec3;
    z = (z ^ (z >> 27) ^ (z >> 54)) *% 0x96de_1b17_3f11_9089;
    return (z ^ (z >> 30) ^ (z >> 60)) -% 0x9e37_79b9_7f4a_7c15;
}

/// Whether the hash of a key of one such column says the key.
pub fn saidByHash(lane: C.Lane) bool {
    return switch (lane) {
        .boolean, .int, .double => true,
        .wide, .bytes => false,
    };
}

/// The key with this hash. Of zeros and NaNs, which there are several of, it is always the same one.
pub inline fn valueOfHash(comptime lane: C.Lane, hash_: u64) Of(lane) {
    const word = unmix64(hash_);
    return switch (lane) {
        .boolean => word == 2,
        .int, .double => @bitCast(word),
        .wide, .bytes => comptime unreachable,
    };
}

inline fn combineHash(acc: u64, h: u64) u64 {
    return mix64(acc ^ (h +% 0x9e37_79b9_7f4a_7c15 +% (acc << 6) +% (acc >> 2)));
}

/// The hash of some keys and one more, from theirs and that one's own.
pub fn hashWith(others: u64, key: u64) u64 {
    return combineHash(others, key);
}

inline fn writeHash(comptime first: bool, dst: *u64, h: u64) void {
    dst.* = if (first) h else combineHash(dst.*, h);
}

inline fn hashScalar(comptime ty: C.Lane, val: @FieldType(Value, @tagName(ty))) u64 {
    return switch (ty) {
        .boolean => mix64(@as(u64, 1) + @intFromBool(val)),
        .int => mix64(@bitCast(val)),
        .wide => blk: {
            const u: u128 = @bitCast(val);
            const lo: u64 = @truncate(u);
            const hi: u64 = @truncate(u >> 64);
            break :blk combineHash(mix64(lo), mix64(hi));
        },
        .double => mix64(canonDoubleBits(val)),
        .bytes => std.hash.Wyhash.hash(hash_seed, val),
    };
}

inline fn rowOfIndex(indices: Indices, comptime idx_tag: std.meta.Tag(Indices), i: usize) usize {
    return switch (idx_tag) {
        .range => indices.range.start + i,
        .lanes => indices.lanes[i],
        .rows => indices.rows[i],
        .opt => indices.opt[i].?,
    };
}

fn hashLoop(
    comptime first: bool,
    comptime nulls: Nulls,
    reader: anytype,
    indices: Indices,
    out: []u64,
    valid_out: ?[]bool,
) void {
    const n = indices.count();
    switch (indices) {
        inline else => |_, idx_tag| {
            if (!reader.hasNulls()) {
                for (0..n) |i| {
                    const r = rowOfIndex(indices, idx_tag, i);
                    writeHash(first, &out[i], reader.hashAt(r));
                }
            } else {
                for (0..n) |i| {
                    const r = rowOfIndex(indices, idx_tag, i);
                    if (!reader.isValid(r)) {
                        if (nulls == .distinct) {
                            if (valid_out) |vo| vo[i] = false;
                            if (first) out[i] = 0;
                        } else {
                            writeHash(first, &out[i], null_hash);
                        }
                    } else {
                        writeHash(first, &out[i], reader.hashAt(r));
                    }
                }
            }
        },
    }
}

fn hashPlainCol(
    comptime ty: C.Lane,
    comptime first: bool,
    comptime nulls: Nulls,
    vals: []const @FieldType(Value, @tagName(ty)),
    valid_bits: []const u64,
    indices: Indices,
    out: []u64,
    valid_out: ?[]bool,
) void {
    const Reader = struct {
        vals: []const @FieldType(Value, @tagName(ty)),
        valid_bits: []const u64,
        inline fn hasNulls(r: @This()) bool {
            return r.valid_bits.len != 0;
        }
        inline fn isValid(r: @This(), row: usize) bool {
            return valid(r.valid_bits, row);
        }
        inline fn hashAt(r: @This(), row: usize) u64 {
            return hashScalar(ty, r.vals[row]);
        }
    };
    hashLoop(first, nulls, Reader{ .vals = vals, .valid_bits = valid_bits }, indices, out, valid_out);
}

fn hashDictCol(
    comptime ty: C.Lane,
    comptime first: bool,
    comptime nulls: Nulls,
    dict_vals: []const @FieldType(Value, @tagName(ty)),
    codes: []const u32,
    valid_bits: []const u64,
    indices: Indices,
    out: []u64,
    valid_out: ?[]bool,
) void {
    // Not for a few rows of a large dictionary: most of its values may not be among them.
    if (dict_vals.len <= @min(dict_hash_stack_max, indices.count())) {
        shapes.mark(.hash_each_value, indices.count());
        var table: [dict_hash_stack_max]u64 = undefined;
        for (dict_vals, 0..) |v, c| table[c] = hashScalar(ty, v);
        const TableReader = struct {
            table: *const [dict_hash_stack_max]u64,
            codes: []const u32,
            valid_bits: []const u64,
            inline fn hasNulls(r: @This()) bool {
                return r.valid_bits.len != 0;
            }
            inline fn isValid(r: @This(), row: usize) bool {
                return valid(r.valid_bits, row);
            }
            inline fn hashAt(r: @This(), row: usize) u64 {
                return r.table[r.codes[row]];
            }
        };
        hashLoop(first, nulls, TableReader{ .table = &table, .codes = codes, .valid_bits = valid_bits }, indices, out, valid_out);
        return;
    }

    shapes.mark(.hash_through_codes, indices.count());
    const DirectReader = struct {
        dict_vals: []const @FieldType(Value, @tagName(ty)),
        codes: []const u32,
        valid_bits: []const u64,
        inline fn hasNulls(r: @This()) bool {
            return r.valid_bits.len != 0;
        }
        inline fn isValid(r: @This(), row: usize) bool {
            return valid(r.valid_bits, row);
        }
        inline fn hashAt(r: @This(), row: usize) u64 {
            return hashScalar(ty, r.dict_vals[r.codes[row]]);
        }
    };
    hashLoop(first, nulls, DirectReader{ .dict_vals = dict_vals, .codes = codes, .valid_bits = valid_bits }, indices, out, valid_out);
}

fn hashSetCol(
    comptime ty: C.Lane,
    comptime first: bool,
    comptime nulls: Nulls,
    set: *const RowSet,
    ci: usize,
    indices: Indices,
    out: []u64,
    valid_out: ?[]bool,
) void {
    const SetReader = struct {
        set: *const RowSet,
        ci: usize,
        inline fn hasNulls(r: @This()) bool {
            return r.set.cols[r.ci].nulls.has_null;
        }
        inline fn isValid(r: @This(), row: usize) bool {
            return r.set.cols[r.ci].isValidAt(row);
        }
        inline fn hashAt(r: @This(), row: usize) u64 {
            return hashScalar(ty, readTyped(.set, ty, .{ .set = r.set }, r.ci, row));
        }
    };
    hashLoop(first, nulls, SetReader{ .set = set, .ci = ci }, indices, out, valid_out);
}

fn hashOneColumn(
    comptime first: bool,
    comptime nulls: Nulls,
    src: Source,
    ci: usize,
    indices: Indices,
    out: []u64,
    valid_out: ?[]bool,
) void {
    switch (src) {
        .columns => |cols| {
            const col = cols[ci];
            switch (col.data) {
                .boolean => |v| hashPlainCol(.boolean, first, nulls, v, col.valid, indices, out, valid_out),
                .int => |v| hashPlainCol(.int, first, nulls, v, col.valid, indices, out, valid_out),
                .wide => |v| hashPlainCol(.wide, first, nulls, v, col.valid, indices, out, valid_out),
                .double => |v| hashPlainCol(.double, first, nulls, v, col.valid, indices, out, valid_out),
                .bytes => |v| hashPlainCol(.bytes, first, nulls, v, col.valid, indices, out, valid_out),
                .dictionary => |d| switch (d.values) {
                    .boolean => |v| hashDictCol(.boolean, first, nulls, v, d.codes, col.valid, indices, out, valid_out),
                    .int => |v| hashDictCol(.int, first, nulls, v, d.codes, col.valid, indices, out, valid_out),
                    .wide => |v| hashDictCol(.wide, first, nulls, v, d.codes, col.valid, indices, out, valid_out),
                    .double => |v| hashDictCol(.double, first, nulls, v, d.codes, col.valid, indices, out, valid_out),
                    .bytes => |v| hashDictCol(.bytes, first, nulls, v, d.codes, col.valid, indices, out, valid_out),
                },
                .omitted => unreachable,
            }
        },
        .set => |set| switch (set.cols[ci].ty) {
            .boolean => hashSetCol(.boolean, first, nulls, set, ci, indices, out, valid_out),
            .int => hashSetCol(.int, first, nulls, set, ci, indices, out, valid_out),
            .wide => hashSetCol(.wide, first, nulls, set, ci, indices, out, valid_out),
            .double => hashSetCol(.double, first, nulls, set, ci, indices, out, valid_out),
            .bytes => hashSetCol(.bytes, first, nulls, set, ci, indices, out, valid_out),
        },
    }
}

/// Column-at-a-time composite key hashing matching `equal` and `Source.Matcher`.
/// Fills `out[0..indices.count()]`. When `nulls == .distinct` and `valid_out` is given,
/// sets `valid_out[i] = false` iff any key column of row `i` is NULL (and `true` otherwise).
pub fn hash(src: Source, indices: Indices, nulls: Nulls, out: []u64, valid_out: ?[]bool) void {
    const n = indices.count();
    if (n == 0) return;
    if (valid_out) |vo| @memset(vo[0..n], true);
    const n_cols = src.colCount();
    if (n_cols == 0) {
        @memset(out[0..n], hash_seed);
        return;
    }
    if (nulls == .equal) {
        hashOneColumn(true, .equal, src, 0, indices, out, null);
        for (1..n_cols) |ci| hashOneColumn(false, .equal, src, ci, indices, out, null);
    } else {
        hashOneColumn(true, .distinct, src, 0, indices, out, valid_out);
        for (1..n_cols) |ci| hashOneColumn(false, .distinct, src, ci, indices, out, valid_out);
    }
}

/// `first` and the numbers after it. Without a filter every block of rows begins with this, so many are written at once.
fn countUp(out: []u32, first: u32) void {
    const Some = @Vector(32, u32);
    var some = std.simd.iota(u32, 32) + @as(Some, @splat(first));
    var n: usize = 0;
    while (n + 32 <= out.len) : (n += 32) {
        out[n..][0..32].* = some;
        some +%= @splat(32);
    }
    for (out[n..], n..) |*to, i| to.* = first + @as(u32, @intCast(i));
}

/// The hashes of some keys and one more, for rows that already have those of the others. `first`: there are no others.
pub fn hashNext(first: bool, column: C.Column, lanes: Lanes, out: []u64) void {
    const source: Source = .{ .columns = &.{column} };
    switch (first) {
        inline else => |only| hashOneColumn(only, .equal, source, 0, lanes.indices(), out, null),
    }
}

/// What a text has as its hash, if it is the only key.
pub fn hashText(text: C.Text) u64 {
    return hashScalar(.bytes, text);
}

/// A tile with only the kept ones of the `n` rows from `from` on, for a step that hands out the rows before one that
/// fails. All of it needs no memory.
pub fn part(alloc: Allocator, input: C.Tile, from: usize, n: usize) !C.Tile {
    if (n == input.len) return input;
    const keep = try alloc.alloc(u64, wordCount(input.len));
    @memset(keep, 0);
    for (from..from + n) |lane| if (valid(input.keep, lane)) {
        keep[lane >> 6] |= @as(u64, 1) << @truncate(lane);
    };
    var some = input;
    some.keep = keep;
    return some;
}

/// For each set of eight where its members are, side by side.
const members: [256]@Vector(8, u8) = table: {
    @setEvalBranchQuota(10_000);
    var all: [256]@Vector(8, u8) = @splat(@splat(0));
    for (&all, 0..) |*of_set, set| {
        var each: [8]u8 = @splat(0);
        var n: usize = 0;
        for (0..8) |i| if (set >> i & 1 == 1) {
            each[n] = i;
            n += 1;
        };
        of_set.* = each;
    }
    break :table all;
};

/// Put the members of a set of eight, of which the first would be `first`, into `list` from `n` on. Returns where the
/// next one goes. It always writes eight, so that nothing has to be foreseen.
pub inline fn listSet(list: []u32, n: usize, set: u8, first: u32) usize {
    list[n..][0..8].* = @as(@Vector(8, u32), members[set]) + @as(@Vector(8, u32), @splat(first));
    return n + @popCount(set);
}

/// The next kept rows of a tile from `from` on, at most a block of them.
pub fn nextBlock(input: C.Tile, from: *usize, buffer: []u32) ?Lanes {
    var n: usize = 0;
    if (input.keep.len == 0) {
        n = @min(buffer.len, input.len - from.*);
        countUp(buffer[0..n], @intCast(from.*));
        from.* += n;
    } else while (from.* < input.len and n < buffer.len) {
        // Word by word, since a filter or a join may have left only few of them.
        const word = from.* / 64;
        const over: u6 = @truncate(from.*);
        var left = input.keep[word] >> over << over;
        if (n + 64 <= buffer.len and @popCount(left) >= 16) {
            for (std.mem.asBytes(&std.mem.nativeToLittle(u64, left)), 0..) |set, i|
                n = listSet(buffer, n, set, @intCast(word * 64 + i * 8));
            left = 0;
        }
        while (left != 0 and n < buffer.len) : (left &= left - 1) {
            buffer[n] = @intCast(word * 64 + @ctz(left));
            n += 1;
        }
        from.* = if (left != 0) word * 64 + @ctz(left) else @min(input.len, (word + 1) * 64);
    }
    return if (n > 0) .of(buffer[0..n]) else null;
}

/// These lanes of a column side by side, in the form it comes in. A NULL still has some value or code, whatever it is.
pub fn pick(alloc: Allocator, column: C.Column, lanes: []const u32) !C.Column {
    const present: []u64 = if (column.valid.len == 0) &.{} else try alloc.alloc(u64, wordCount(lanes.len));
    @memset(present, 0);
    if (present.len > 0) for (lanes, 0..) |lane, i| {
        present[i >> 6] |= @as(u64, @intFromBool(valid(column.valid, lane))) << @truncate(i);
    };
    return .{ .valid = present, .data = switch (column.data) {
        .omitted => column.data,
        .dictionary => |its| .{ .dictionary = .{
            .values = its.values,
            .codes = try pickEach(u32, alloc, its.codes, lanes),
            .id = its.id,
        } },
        inline else => |values, lane| @unionInit(
            @FieldType(C.Column, "data"),
            @tagName(lane),
            try pickEach(std.meta.Elem(@TypeOf(values)), alloc, values, lanes),
        ),
    } };
}

fn pickEach(comptime T: type, alloc: Allocator, from: []const T, lanes: []const u32) ![]const T {
    const out = try alloc.alloc(T, lanes.len);
    for (out, lanes) |*to, lane| move(T, to, &from[lane]);
    return out;
}

/// A value of 16 bytes in one piece. The compiler would rather take two registers for an `i128` or a text.
pub inline fn move(comptime T: type, to: *T, from: *const T) void {
    if (@sizeOf(T) != 16) {
        to.* = from.*;
        return;
    }
    const Whole = @Vector(2, u64);
    @as(*align(@alignOf(T)) Whole, @ptrCast(to)).* = @as(*align(@alignOf(T)) const Whole, @ptrCast(from)).*;
}

/// The values of these lanes side by side, each as itself and a NULL as zero or no text. They are the column's own where
/// it has them like that, and in `buffer` otherwise.
pub fn flat(comptime lane: C.Lane, column: C.Column, lanes: Lanes, buffer: *[block]Of(lane)) []const Of(lane) {
    const none: Of(lane) = switch (lane) {
        .boolean => false,
        .int, .wide, .double => 0,
        .bytes => "",
    };
    const n = lanes.each.len;
    const out = buffer[0..n];
    if (column.data == .dictionary) {
        shapes.mark(.flat_by_code, n);
        const its = column.data.dictionary;
        const values = @field(its.values, @tagName(lane));
        if (column.valid.len == 0) {
            for (out, lanes.each) |*to, one| to.* = values[its.codes[one]];
        } else for (out, lanes.each) |*to, one| {
            to.* = if (valid(column.valid, one)) values[its.codes[one]] else none;
        }
        return out;
    }
    const values = @field(column.data, @tagName(lane));
    if (lanes.run) {
        shapes.mark(.flat_run, n);
        const run = values[lanes.each[0]..][0..n];
        if (column.valid.len == 0) return run;
        @memcpy(out, run);
    } else {
        shapes.mark(.flat_picked, n);
        for (out, lanes.each) |*to, one| to.* = values[one];
    }
    if (column.valid.len > 0) for (out, lanes.each) |*to, one| {
        if (!valid(column.valid, one)) to.* = none;
    };
    return out;
}

/// What a key of one column has as its hash where it is NULL.
pub fn hashOfNull() u64 {
    const absent: [1]C.Column = .{.{ .valid = &.{0}, .data = .{ .int = &.{0} } }};
    var out: [1]u64 = undefined;
    hash(.{ .columns = &absent }, .{ .range = .{ .start = 0, .len = 1 } }, .equal, &out, null);
    return out[0];
}

/// The hash of each value in a dictionary, as a key of one column has it.
pub fn hashValues(values: C.Plain, out: []u64) void {
    const column: [1]C.Column = .{.{ .data = switch (values) {
        inline else => |of, lane| @unionInit(@FieldType(C.Column, "data"), @tagName(lane), of),
    } }};
    hash(.{ .columns = &column }, .{ .range = .{ .start = 0, .len = out.len } }, .equal, out, null);
}

const ColumnBuf = union(C.Lane) {
    boolean: std.ArrayList(bool),
    int: std.ArrayList(i64),
    wide: std.ArrayList(i128),
    double: std.ArrayList(f64),
    bytes: std.ArrayList(Span),

    const Span = struct { start: usize, len: usize };

    fn init(ty: C.Lane) ColumnBuf {
        return switch (ty) {
            .boolean => .{ .boolean = .empty },
            .int => .{ .int = .empty },
            .wide => .{ .wide = .empty },
            .double => .{ .double = .empty },
            .bytes => .{ .bytes = .empty },
        };
    }

    fn deinit(self: *ColumnBuf, alloc: Allocator) void {
        switch (self.*) {
            inline else => |*list| list.deinit(alloc),
        }
    }

    fn shrink(self: *ColumnBuf, n: usize) void {
        switch (self.*) {
            inline else => |*list| list.items.len = @min(list.items.len, n),
        }
    }
};

const OwnedCol = struct {
    ty: C.Lane,
    nulls: NullBits = .{},
    data: ColumnBuf,

    fn init(ty: C.Lane) OwnedCol {
        return .{ .ty = ty, .data = .init(ty) };
    }

    fn deinit(self: *OwnedCol, alloc: Allocator) void {
        self.nulls.deinit(alloc);
        self.data.deinit(alloc);
    }

    inline fn isValidAt(self: *const OwnedCol, row: usize) bool {
        return self.nulls.isValidAt(row);
    }

    fn markNull(self: *OwnedCol, alloc: Allocator, row_idx: usize) !void {
        try self.nulls.markNull(alloc, row_idx);
    }

    fn markPresent(self: *OwnedCol, alloc: Allocator, row_idx: usize) !void {
        try self.nulls.markPresent(alloc, row_idx);
    }

    fn shrink(self: *OwnedCol, prev_len: usize) void {
        self.data.shrink(prev_len);
        self.nulls.shrink(prev_len);
    }
};

/// Owned columnar row storage with lazy packed `u64` validity bits, one flat
/// `text_bytes` buffer indexed by `Span`, and logical `Position` per row.
pub const RowSet = struct {
    allocator: Allocator,
    cols: []OwnedCol,
    text_bytes: std.ArrayList(u8) = .empty,
    positions: std.ArrayList(C.Position) = .empty,
    len: usize = 0,

    pub fn initSchema(alloc: Allocator, schema: C.Schema) !RowSet {
        const cols = try alloc.alloc(OwnedCol, schema.len);
        for (schema, cols) |f, *c| c.* = .init(f.lane());
        return .{ .allocator = alloc, .cols = cols };
    }

    /// An empty set for rows like those of `other`.
    pub fn initLike(alloc: Allocator, other: *const RowSet) !RowSet {
        const cols = try alloc.alloc(OwnedCol, other.cols.len);
        for (other.cols, cols) |src, *c| c.* = .init(src.ty);
        return .{ .allocator = alloc, .cols = cols };
    }

    pub fn initColumns(alloc: Allocator, columns: []const C.Column) !RowSet {
        const cols = try alloc.alloc(OwnedCol, columns.len);
        for (columns, cols) |src, *c| c.* = .init(columnType(src));
        return .{ .allocator = alloc, .cols = cols };
    }

    pub fn deinit(self: *RowSet) void {
        for (self.cols) |*c| c.deinit(self.allocator);
        if (self.cols.len > 0) self.allocator.free(self.cols);
        self.text_bytes.deinit(self.allocator);
        self.positions.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn rollback(self: *RowSet, prev_len: usize, prev_bytes: usize) void {
        self.len = prev_len;
        self.text_bytes.items.len = prev_bytes;
        self.positions.items.len = @min(self.positions.items.len, prev_len);
        for (self.cols) |*c| c.shrink(prev_len);
    }

    pub fn append(self: *RowSet, tile: C.Tile) !usize {
        return self.appendCols(tile.columns, tile);
    }

    /// Append row `row` of `src` without recording a `Position` (for groups).
    pub fn appendFrom(self: *RowSet, src: Source, row: usize) !void {
        const prev_len = self.len;
        const prev_bytes = self.text_bytes.items.len;
        errdefer self.rollback(prev_len, prev_bytes);
        try self.appendFromUnchecked(src, row);
    }

    fn appendFromUnchecked(self: *RowSet, src: Source, row: usize) !void {
        const alloc = self.allocator;
        const dst_row = self.len;
        for (self.cols, 0..) |*dst, ci| {
            const val = src.value(ci, row) orelse {
                try dst.markNull(alloc, dst_row);
                switch (dst.data) {
                    .boolean => |*l| try l.append(alloc, false),
                    .int => |*l| try l.append(alloc, 0),
                    .wide => |*l| try l.append(alloc, 0),
                    .double => |*l| try l.append(alloc, 0),
                    .bytes => |*l| try l.append(alloc, .{ .start = 0, .len = 0 }),
                }
                continue;
            };
            try dst.markPresent(alloc, dst_row);
            switch (val) {
                .boolean => |b| try dst.data.boolean.append(alloc, b),
                .int => |x| try dst.data.int.append(alloc, x),
                .wide => |x| try dst.data.wide.append(alloc, x),
                .double => |x| try dst.data.double.append(alloc, x),
                .bytes => |s| {
                    const start_off = self.text_bytes.items.len;
                    try self.text_bytes.appendSlice(alloc, s);
                    try dst.data.bytes.append(alloc, .{ .start = start_off, .len = s.len });
                },
            }
        }
        self.len += 1;
    }

    /// Append every kept lane of `columns` using `tile`'s keep mask, length,
    /// segment, and first offset. Rolls back the entire call on error.
    pub fn appendCols(self: *RowSet, columns: []const C.Column, tile: C.Tile) !usize {
        var lane: usize = 0;
        return self.appendSome(columns, tile, &lane, tile.len);
    }

    /// The same from lane `lane` on, until `most` rows are in. Leaves `lane` where the rest begins.
    pub fn appendSome(self: *RowSet, columns: []const C.Column, tile: C.Tile, lane: *usize, most: usize) !usize {
        if (columns.len != self.cols.len) return error.SchemaMismatch;
        for (self.cols, columns) |dst, src| {
            if (dst.ty != columnType(src)) return error.SchemaMismatch;
        }
        const prev_len = self.len;
        const prev_bytes = self.text_bytes.items.len;
        errdefer self.rollback(prev_len, prev_bytes);

        const src: Source = .{ .columns = columns };
        var added: usize = 0;
        var r = lane.*;
        while (r < tile.len and added < most) : (r += 1) {
            if (!valid(tile.keep, r)) continue;
            const pos = try tile.position(r);
            try self.appendFromUnchecked(src, r);
            try self.positions.append(self.allocator, pos);
            added += 1;
        }
        lane.* = r;
        return added;
    }

    pub fn appendSet(self: *RowSet, other: *const RowSet) !void {
        if (other.cols.len != self.cols.len) return error.SchemaMismatch;
        for (self.cols, other.cols) |dst, src| {
            if (dst.ty != src.ty) return error.SchemaMismatch;
        }
        if (other.len == 0) return;

        const prev_len = self.len;
        const prev_bytes = self.text_bytes.items.len;
        errdefer self.rollback(prev_len, prev_bytes);

        const alloc = self.allocator;
        const base = self.text_bytes.items.len;
        try self.text_bytes.appendSlice(alloc, other.text_bytes.items);
        try self.positions.appendSlice(alloc, other.positions.items);
        for (self.cols, other.cols) |*dst, src| {
            try dst.nulls.appendFrom(alloc, prev_len, &src.nulls, other.len);
            switch (dst.data) {
                .boolean => |*l| try l.appendSlice(alloc, src.data.boolean.items),
                .int => |*l| try l.appendSlice(alloc, src.data.int.items),
                .wide => |*l| try l.appendSlice(alloc, src.data.wide.items),
                .double => |*l| try l.appendSlice(alloc, src.data.double.items),
                .bytes => |*l| {
                    try l.ensureUnusedCapacity(alloc, src.data.bytes.items.len);
                    for (src.data.bytes.items) |sp| {
                        l.appendAssumeCapacity(.{
                            .start = if (sp.len == 0) 0 else base + sp.start,
                            .len = sp.len,
                        });
                    }
                },
            }
        }
        self.len += other.len;
    }

    pub fn value(self: *const RowSet, col_idx: usize, row: usize) ?Value {
        const col = &self.cols[col_idx];
        if (!col.isValidAt(row)) return null;
        return switch (col.data) {
            .boolean => |l| .{ .boolean = l.items[row] },
            .int => |l| .{ .int = l.items[row] },
            .wide => |l| .{ .wide = l.items[row] },
            .double => |l| .{ .double = l.items[row] },
            .bytes => |l| blk: {
                const sp = l.items[row];
                break :blk .{ .bytes = self.text_bytes.items[sp.start .. sp.start + sp.len] };
            },
        };
    }
};

/// Build a column of `n` values where `from.at(i)` returns `?Value`.
pub fn columnFrom(alloc: Allocator, ty: C.Lane, n: usize, from: anytype, copy_text: bool) !C.Column {
    if (n == 0) {
        return .{
            .valid = &.{},
            .data = switch (ty) {
                .boolean => .{ .boolean = &.{} },
                .int => .{ .int = &.{} },
                .wide => .{ .wide = &.{} },
                .double => .{ .double = &.{} },
                .bytes => .{ .bytes = &.{} },
            },
        };
    }

    var any_null = false;
    var text_len: usize = 0;
    for (0..n) |i| {
        const v = from.at(i) orelse {
            any_null = true;
            continue;
        };
        if (ty == .bytes and copy_text) text_len += v.bytes.len;
    }

    const valid_bits: []u64 = if (any_null) try alloc.alloc(u64, wordCount(n)) else &.{};
    errdefer if (valid_bits.len > 0) alloc.free(valid_bits);
    if (any_null) @memset(valid_bits, 0);
    const text_blob: []u8 = if (ty == .bytes and copy_text and text_len > 0) try alloc.alloc(u8, text_len) else &.{};
    errdefer if (text_blob.len > 0) alloc.free(text_blob);
    var used: usize = 0;

    switch (ty) {
        .boolean => {
            const out = try alloc.alloc(bool, n);
            errdefer alloc.free(out);
            for (0..n) |i| if (from.at(i)) |v| {
                out[i] = v.boolean;
                if (any_null) setBit(valid_bits, i);
            } else {
                out[i] = false;
            };
            return .{ .valid = valid_bits, .data = .{ .boolean = out } };
        },
        .int => {
            const out = try alloc.alloc(i64, n);
            errdefer alloc.free(out);
            for (0..n) |i| if (from.at(i)) |v| {
                out[i] = v.int;
                if (any_null) setBit(valid_bits, i);
            } else {
                out[i] = 0;
            };
            return .{ .valid = valid_bits, .data = .{ .int = out } };
        },
        .wide => {
            const out = try alloc.alloc(i128, n);
            errdefer alloc.free(out);
            for (0..n) |i| if (from.at(i)) |v| {
                out[i] = v.wide;
                if (any_null) setBit(valid_bits, i);
            } else {
                out[i] = 0;
            };
            return .{ .valid = valid_bits, .data = .{ .wide = out } };
        },
        .double => {
            const out = try alloc.alloc(f64, n);
            errdefer alloc.free(out);
            for (0..n) |i| if (from.at(i)) |v| {
                out[i] = v.double;
                if (any_null) setBit(valid_bits, i);
            } else {
                out[i] = 0;
            };
            return .{ .valid = valid_bits, .data = .{ .double = out } };
        },
        .bytes => {
            const out = try alloc.alloc(C.Text, n);
            errdefer alloc.free(out);
            for (0..n) |i| if (from.at(i)) |v| {
                if (copy_text and v.bytes.len > 0) {
                    const dst = text_blob[used..][0..v.bytes.len];
                    @memcpy(dst, v.bytes);
                    used += v.bytes.len;
                    out[i] = dst;
                } else {
                    out[i] = v.bytes;
                }
                if (any_null) setBit(valid_bits, i);
            } else {
                out[i] = "";
            };
            return .{ .valid = valid_bits, .data = .{ .bytes = out } };
        },
    }
}

/// Build one `C.Tile` from `src` selected by `indices` (`.rows`, `.opt` with
/// `null` = typed NULL-padded row, or `.range`). Allocations belong to `alloc`
/// (typically an arena reset after the tile is consumed).
pub fn gather(alloc: Allocator, src: Source, indices: Indices, opts: Gather) !C.Tile {
    const n_cols = src.colCount();
    const n = indices.count();
    const cols = try alloc.alloc(C.Column, n_cols);
    for (0..n_cols) |ci| {
        const Gathered = struct {
            src: Source,
            col_idx: usize,
            indices: Indices,

            fn at(g: @This(), i: usize) ?Value {
                return g.src.value(g.col_idx, g.indices.at(i) orelse return null);
            }
        };
        cols[ci] = try columnFrom(alloc, src.colType(ci), n, Gathered{
            .src = src,
            .col_idx = ci,
            .indices = indices,
        }, opts.copy_text);
    }
    return .{
        .columns = cols,
        .len = n,
        .segment = opts.segment,
        .first = opts.first,
    };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test "double equality, ordering, and hashing agree across -0.0, NaN, and infinities" {
    const t = std.testing;
    const neg_zero: f64 = -0.0;
    const pos_zero: f64 = 0.0;
    const qnan: f64 = std.math.nan(f64);
    const neg_nan: f64 = @bitCast(@as(u64, 0xfff8_0000_0000_0001));
    const snan: f64 = @bitCast(@as(u64, 0x7ff0_0000_0000_0001));
    const neg_inf: f64 = -std.math.inf(f64);
    const pos_inf: f64 = std.math.inf(f64);

    try t.expectEqual(canonDoubleBits(neg_zero), canonDoubleBits(pos_zero));
    try t.expectEqual(canonDoubleBits(qnan), canonDoubleBits(neg_nan));
    try t.expectEqual(canonDoubleBits(qnan), canonDoubleBits(snan));
    try t.expectEqual(std.math.Order.eq, orderDouble(neg_zero, pos_zero));
    try t.expectEqual(std.math.Order.eq, orderDouble(qnan, neg_nan));
    try t.expectEqual(std.math.Order.eq, orderDouble(qnan, snan));
    try t.expectEqual(std.math.Order.gt, orderDouble(qnan, pos_inf));
    try t.expectEqual(std.math.Order.lt, orderDouble(pos_inf, neg_nan));
    try t.expectEqual(std.math.Order.lt, orderDouble(neg_inf, neg_zero));
    try t.expectEqual(std.math.Order.lt, orderDouble(pos_zero, 1.5));

    const a_cols = [_]C.Column{.{ .data = .{ .double = &.{ neg_zero, qnan, pos_inf } } }};
    const b_cols = [_]C.Column{.{ .data = .{ .double = &.{ pos_zero, snan, neg_nan } } }};
    const a: Source = .{ .columns = &a_cols };
    const b: Source = .{ .columns = &b_cols };
    const m = Source.Matcher.init(a, b, .distinct);
    var ha: [3]u64 = undefined;
    var hb: [3]u64 = undefined;
    var va: [3]bool = undefined;
    var vb: [3]bool = undefined;
    hash(a, .{ .range = .{ .start = 0, .len = 3 } }, .distinct, &ha, &va);
    hash(b, .{ .range = .{ .start = 0, .len = 3 } }, .distinct, &hb, &vb);
    try t.expect(equal(a, 0, b, 0, .distinct) and m.equal(0, 0));
    try t.expectEqual(ha[0], hb[0]);
    try t.expect(equal(a, 1, b, 1, .distinct) and m.equal(1, 1));
    try t.expectEqual(ha[1], hb[1]);
    try t.expect(!equal(a, 2, b, 2, .distinct) and !m.equal(2, 2));
    try t.expect(ha[2] != hb[2]);
}

test "text equality, ordering, framing, and NULL rules across columns and RowSet" {
    const t = std.testing;
    const samples = [_]C.Text{
        "",
        "a",
        "1234567",
        "12345678",
        "prefix_0123456789_0123456789_aa",
        "prefix_0123456789_0123456789_ab",
        "prefix_0123456789_0123456789_aaa",
        "a_much_longer_string_exceeding_64_bytes_0123456789_0123456789_abcdef",
        "a_much_longer_string_exceeding_64_bytes_0123456789_0123456789_abcdeg",
    };
    for (samples) |a| {
        for (samples) |b| {
            const va: Value = .{ .bytes = a };
            const vb: Value = .{ .bytes = b };
            try t.expectEqual(std.mem.eql(u8, a, b), va.equal(vb));
            try t.expectEqual(std.mem.order(u8, a, b), va.order(vb));
        }
    }

    // Out-of-range dictionary codes on absent lanes must never be read.
    const dict_cols = [_]C.Column{
        .{ .valid = &.{0b01}, .data = .{ .dictionary = .{ .values = .{ .boolean = &.{true} }, .codes = &.{ 0, 9999 } } } },
        .{ .valid = &.{0b01}, .data = .{ .dictionary = .{ .values = .{ .int = &.{42} }, .codes = &.{ 0, 9999 } } } },
        .{ .valid = &.{0b01}, .data = .{ .dictionary = .{ .values = .{ .double = &.{-0.0} }, .codes = &.{ 0, 9999 } } } },
        .{ .valid = &.{0b01}, .data = .{ .dictionary = .{ .values = .{ .bytes = &.{"ok"} }, .codes = &.{ 0, 9999 } } } },
    };
    const plain_cols = [_]C.Column{
        .{ .data = .{ .boolean = &.{ true, false } } },
        .{ .data = .{ .int = &.{ 42, -7 } } },
        .{ .data = .{ .double = &.{ 0.0, 2.0 } } },
        .{ .data = .{ .bytes = &.{ "ok", "" } } },
    };
    var set = try RowSet.initColumns(t.allocator, &plain_cols);
    defer set.deinit();
    _ = try set.append(.{ .columns = &plain_cols, .len = 2 });

    const sd: Source = .{ .columns = &dict_cols };
    const sp: Source = .{ .columns = &plain_cols };
    const ss: Source = .{ .set = &set };
    try t.expect(equal(sd, 0, ss, 0, .distinct));
    const md_s_dist = Source.Matcher.init(sd, ss, .distinct);
    const md_d_dist = Source.Matcher.init(sd, sd, .distinct);
    const md_d_eq = Source.Matcher.init(sd, sd, .equal);
    try t.expect(md_s_dist.equal(0, 0));
    try t.expect(!md_d_dist.equal(1, 1));
    try t.expect(md_d_eq.equal(1, 1));

    var hd_dist: [2]u64 = undefined;
    var vd_dist: [2]bool = undefined;
    var hs_dist: [2]u64 = undefined;
    var vs_dist: [2]bool = undefined;
    hash(sd, .{ .range = .{ .start = 0, .len = 2 } }, .distinct, &hd_dist, &vd_dist);
    hash(ss, .{ .range = .{ .start = 0, .len = 2 } }, .distinct, &hs_dist, &vs_dist);
    try t.expect(vd_dist[0] and !vd_dist[1]);
    try t.expect(vs_dist[0] and vs_dist[1]);
    try t.expectEqual(hd_dist[0], hs_dist[0]);

    var hd_eq: [2]u64 = undefined;
    var hs_eq: [2]u64 = undefined;
    var hp_eq: [2]u64 = undefined;
    hash(sd, .{ .range = .{ .start = 0, .len = 2 } }, .equal, &hd_eq, null);
    hash(ss, .{ .range = .{ .start = 0, .len = 2 } }, .equal, &hs_eq, null);
    hash(sp, .{ .range = .{ .start = 0, .len = 2 } }, .equal, &hp_eq, null);
    try t.expectEqual(hd_eq[0], hs_eq[0]);
    try t.expect(!equal(sd, 1, sd, 1, .distinct));
    try t.expect(equal(sd, 1, sd, 1, .equal));
    try t.expect(hd_eq[1] != hp_eq[1]);

    // Composite text framing distinguishes ("ab","c") from ("a","bc").
    const f1 = [_]C.Column{ .{ .data = .{ .bytes = &.{"ab"} } }, .{ .data = .{ .bytes = &.{"c"} } } };
    const f2 = [_]C.Column{ .{ .data = .{ .bytes = &.{"a"} } }, .{ .data = .{ .bytes = &.{"bc"} } } };
    var hf1: [1]u64 = undefined;
    var hf2: [1]u64 = undefined;
    hash(.{ .columns = &f1 }, .{ .range = .{ .start = 0, .len = 1 } }, .equal, &hf1, null);
    hash(.{ .columns = &f2 }, .{ .range = .{ .start = 0, .len = 1 } }, .equal, &hf2, null);
    try t.expect(hf1[0] != hf2[0]);
    try t.expect(!equal(.{ .columns = &f1 }, 0, .{ .columns = &f2 }, 0, .equal));
    try t.expect(!Source.Matcher.init(.{ .columns = &f1 }, .{ .columns = &f2 }, .equal).equal(0, 0));

    // Ordering across ASC/DESC and NULLS FIRST/LAST.
    try t.expectEqual(std.math.Order.lt, order(null, .{ .int = 1 }, false, true));
    try t.expectEqual(std.math.Order.gt, order(null, .{ .int = 1 }, false, false));
    try t.expectEqual(std.math.Order.lt, order(null, .{ .int = 1 }, true, true));
    try t.expectEqual(std.math.Order.gt, order(null, .{ .int = 1 }, true, false));
    try t.expectEqual(std.math.Order.lt, order(.{ .int = 1 }, .{ .int = 2 }, false, true));
    try t.expectEqual(std.math.Order.gt, order(.{ .int = 1 }, .{ .int = 2 }, true, true));
    try t.expectEqual(std.math.Order.eq, order(null, null, true, false));
}

test "RowSet append, appendFrom, merge across 64-row boundaries, rollback, and allocation failure" {
    const t = std.testing;
    const schema: C.Schema = &.{
        .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "s", .meaning = .text, .nullable = true },
    };
    var set_a = try RowSet.initSchema(t.allocator, schema);
    defer set_a.deinit();
    var set_b = try RowSet.initSchema(t.allocator, schema);
    defer set_b.deinit();
    var set_c = try RowSet.initSchema(t.allocator, schema);
    defer set_c.deinit();

    var a_ints: [70]i64 = undefined;
    var a_strs: [70]C.Text = undefined;
    for (0..70) |i| {
        a_ints[i] = @intCast(i);
        a_strs[i] = if (i % 3 == 0) "" else "hello";
    }
    try t.expectEqual(@as(usize, 70), try set_a.append(.{
        .segment = 2,
        .first = 10,
        .len = 70,
        .columns = &.{ .{ .data = .{ .int = &a_ints } }, .{ .data = .{ .bytes = &a_strs } } },
    }));
    try t.expect(!set_a.cols[0].nulls.has_null);
    try t.expectEqual(@as(u64, 2), set_a.positions.items[0].segment);
    try t.expectEqual(@as(u64, 79), set_a.positions.items[69].row);

    try t.expectEqual(@as(usize, 3), try set_b.append(.{
        .segment = 3,
        .first = 0,
        .len = 5,
        .keep = &.{0b10110},
        .columns = &.{
            .{ .valid = &.{0b00110}, .data = .{ .int = &.{ 999, 101, 102, 999, 104 } } },
            .{ .valid = &.{0b00010}, .data = .{ .dictionary = .{ .values = .{ .bytes = &.{"kept"} }, .codes = &.{ 9999, 0, 9999, 9999, 9999 } } } },
        },
    }));
    try t.expect(set_b.cols[0].nulls.has_null and set_b.cols[1].nulls.has_null);

    try set_a.appendSet(&set_b);
    try t.expectEqual(@as(usize, 73), set_a.len);
    try t.expectEqualStrings("kept", set_a.value(1, 70).?.bytes);
    try t.expect(set_a.value(1, 71) == null and set_a.value(0, 72) == null);

    try set_c.appendSet(&set_b);
    try set_c.appendSet(&set_a);
    try t.expectEqual(@as(usize, 76), set_c.len);
    try t.expect(set_c.value(1, 1) == null);
    try t.expectEqualStrings("kept", set_c.value(1, 73).?.bytes);
    try t.expect(set_c.value(1, 75) == null);

    const saved_len = set_c.len;
    const saved_bytes = set_c.text_bytes.items.len;
    _ = try set_c.append(.{
        .segment = 9,
        .len = 1,
        .columns = &.{ .{ .valid = &.{0}, .data = .{ .int = &.{0} } }, .{ .data = .{ .bytes = &.{"extra"} } } },
    });
    set_c.rollback(saved_len, saved_bytes);
    try t.expectEqual(saved_len, set_c.len);
    try t.expectEqual(saved_bytes, set_c.text_bytes.items.len);
    try t.expectEqual(@as(u64, 0), set_c.cols[0].nulls.bits.items[1] >> 12);
    set_c.rollback(0, 0);
    try t.expect(!set_c.cols[0].nulls.has_null);

    // appendFrom leaves positions untouched.
    try set_c.appendFrom(.{ .set = &set_b }, 0);
    try t.expectEqual(@as(usize, 1), set_c.len);
    try t.expectEqual(@as(usize, 0), set_c.positions.items.len);

    try t.expectError(error.Overflow, set_b.append(.{
        .segment = 0,
        .first = std.math.maxInt(u64),
        .len = 2,
        .columns = &.{ .{ .data = .{ .int = &.{ 1, 2 } } }, .{ .data = .{ .bytes = &.{ "a", "b" } } } },
    }));

    try t.checkAllAllocationFailures(t.allocator, struct {
        fn run(alloc: Allocator) !void {
            var dst = try RowSet.initSchema(alloc, schema);
            defer dst.deinit();
            var src = try RowSet.initSchema(alloc, schema);
            defer src.deinit();
            _ = try dst.append(.{ .len = 2, .columns = &.{ .{ .data = .{ .int = &.{ 1, 2 } } }, .{ .data = .{ .bytes = &.{ "aa", "bb" } } } } });
            _ = try src.append(.{
                .len = 3,
                .keep = &.{0b101},
                .columns = &.{
                    .{ .valid = &.{0b001}, .data = .{ .int = &.{ 3, 99, 99 } } },
                    .{ .valid = &.{0b100}, .data = .{ .bytes = &.{ "", "", "cc" } } },
                },
            });
            try dst.appendSet(&src);
            try t.expectEqual(@as(usize, 4), dst.len);
            try t.expect(dst.value(0, 3) == null);
            try t.expectEqualStrings("cc", dst.value(1, 3).?.bytes);
        }
    }.run, .{});
}

test "the kept rows of a tile come in blocks, whatever is left out between them" {
    const t = std.testing;
    var random: std.Random.DefaultPrng = .init(3);
    const r = random.random();
    for ([_]usize{ 1, 63, 64, 65, 200, 2500 }) |len| for ([_]u8{ 0, 1, 50, 99, 100 }) |percent| {
        var keep: [40]u64 = @splat(0);
        for (0..len) |lane| if (r.uintLessThan(u8, 100) < percent) setBit(&keep, lane);
        const values = try t.allocator.alloc(i64, len);
        defer t.allocator.free(values);
        for (values, 0..) |*its, lane| its.* = @as(i64, @intCast(lane)) * 3;
        const input: C.Tile = .{ .len = len, .keep = keep[0..wordCount(len)], .columns = &.{} };
        for ([_]usize{ 1, 7, 64, 100, block }) |room| {
            var buffer: [block]u32 = undefined;
            var from: usize = 0;
            var lane: usize = 0;
            while (nextBlock(input, &from, buffer[0..room])) |some| {
                var arena: std.heap.ArenaAllocator = .init(t.allocator);
                defer arena.deinit();
                const picked = try pick(arena.allocator(), .{ .valid = &keep, .data = .{ .int = values } }, some.each);
                for (some.each, 0..) |each, i| {
                    while (!valid(&keep, lane)) lane += 1;
                    try t.expectEqual(lane, each);
                    try t.expectEqual(values[lane], value(picked, i).?.int);
                    lane += 1;
                }
                // Only the last block may have room left.
                if (some.each.len < room) break;
            }
            while (lane < len) : (lane += 1) try t.expect(!valid(&keep, lane));
            try t.expectEqual(null, nextBlock(input, &from, buffer[0..room]));
        }
    };

    // Codes stay codes, and a NULL stays one whatever its code is.
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const coded: C.Column = .{ .valid = &.{0b1011}, .data = .{ .dictionary = .{
        .values = .{ .bytes = &.{ "a", "b" } },
        .codes = &.{ 0, 1, 9999, 1 },
        .id = 7,
    } } };
    const picked = try pick(arena.allocator(), coded, &.{ 1, 2, 3 });
    try t.expectEqual(7, picked.data.dictionary.id.?);
    try t.expectEqualStrings("b", value(picked, 0).?.bytes);
    try t.expectEqual(null, value(picked, 1));
    try t.expectEqualStrings("b", value(picked, 2).?.bytes);
}

test "gather supports rows, opt padding, range, empty sources, and copy_text independence" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const cols = [_]C.Column{
        .{ .data = .{ .int = &.{ 10, 20, 30 } } },
        .{ .valid = &.{0b011}, .data = .{ .dictionary = .{ .values = .{ .bytes = &.{ "x", "yy" } }, .codes = &.{ 0, 1, 9999 } } } },
    };
    const by_rows = try gather(a, .{ .columns = &cols }, .{ .rows = &.{ 1, 0 } }, .{ .segment = 4, .first = 8, .copy_text = false });
    try t.expectEqual(@as(usize, 0), by_rows.columns[0].valid.len);
    try t.expectEqual(@as(usize, 0), by_rows.columns[1].valid.len);
    try t.expectEqual(@as(i64, 20), by_rows.columns[0].data.int[0]);
    try t.expectEqualStrings("yy", by_rows.columns[1].data.bytes[0]);

    const padded = try gather(a, .{ .columns = &cols }, .{ .opt = &.{ 0, null, 2 } }, .{ .copy_text = false });
    try t.expect(valid(padded.columns[0].valid, 0) and !valid(padded.columns[0].valid, 1) and valid(padded.columns[0].valid, 2));
    try t.expect(valid(padded.columns[1].valid, 0) and !valid(padded.columns[1].valid, 1) and !valid(padded.columns[1].valid, 2));

    const empty_cols = [_]C.Column{
        .{ .data = .{ .boolean = &.{} } },
        .{ .data = .{ .double = &.{} } },
        .{ .data = .{ .bytes = &.{} } },
    };
    const empty_pad = try gather(a, .{ .columns = &empty_cols }, .{ .opt = &.{ null, null } }, .{});
    for (empty_pad.columns) |col| {
        try t.expect(!valid(col.valid, 0) and !valid(col.valid, 1));
    }

    var set = try RowSet.initSchema(t.allocator, &.{.{ .name = "s", .meaning = .text, .nullable = true }});
    _ = try set.append(.{
        .len = 3,
        .columns = &.{.{ .valid = &.{0b101}, .data = .{ .bytes = &.{ "alpha", "", "gamma" } } }},
    });
    const ranged = try gather(a, .{ .set = &set }, .{ .range = .{ .start = 1, .len = 2 } }, .{ .segment = 2, .first = 1, .copy_text = true });
    set.deinit();
    try t.expectEqual(@as(usize, 2), ranged.len);
    try t.expectEqual(@as(u64, 2), ranged.segment);
    try t.expectEqual(@as(u64, 1), ranged.first);
    try t.expect(!valid(ranged.columns[0].valid, 0));
    try t.expectEqualStrings("gamma", ranged.columns[0].data.bytes[1]);
}

test "wide (i128) lane equality, ordering, hashing, dictionaries, RowSet, and gather" {
    const t = std.testing;
    const big_pos: i128 = 90_000_000_000_000_000_000_000_000_000_000_000_000; // 9e37
    const big_neg: i128 = -big_pos;
    const u64_max: i128 = std.math.maxInt(u64);

    try t.expectEqual(std.math.Order.lt, order(.{ .wide = big_neg }, .{ .wide = 0 }, false, true));
    try t.expectEqual(std.math.Order.lt, order(.{ .wide = std.math.maxInt(i64) }, .{ .wide = u64_max }, false, true));
    try t.expectEqual(std.math.Order.lt, order(.{ .wide = u64_max }, .{ .wide = big_pos }, false, true));

    const plain_cols = [_]C.Column{.{
        .valid = &.{0b1011},
        .data = .{ .wide = &.{ big_neg, u64_max, 0, big_pos } },
    }};
    const dict_cols = [_]C.Column{.{
        .valid = &.{0b1011},
        .data = .{ .dictionary = .{
            .values = .{ .wide = &.{ u64_max, big_pos, big_neg } },
            .codes = &.{ 2, 0, 9999, 1 },
        } },
    }};

    var set = try RowSet.initSchema(t.allocator, &.{.{ .name = "w", .meaning = .{ .decimal = .{ .precision = 38, .scale = 0 } }, .nullable = true }});
    defer set.deinit();
    _ = try set.append(.{ .columns = &plain_cols, .len = 4 });

    const sp: Source = .{ .columns = &plain_cols };
    const sd: Source = .{ .columns = &dict_cols };
    const ss: Source = .{ .set = &set };
    var hp: [4]u64 = undefined;
    var hd: [4]u64 = undefined;
    var hs: [4]u64 = undefined;
    hash(sp, .{ .range = .{ .start = 0, .len = 4 } }, .equal, &hp, null);
    hash(sd, .{ .range = .{ .start = 0, .len = 4 } }, .equal, &hd, null);
    hash(ss, .{ .range = .{ .start = 0, .len = 4 } }, .equal, &hs, null);
    try t.expectEqualSlices(u64, &hp, &hd);
    try t.expectEqualSlices(u64, &hp, &hs);

    const m = Source.Matcher.init(sd, ss, .equal);
    for (0..4) |r| try t.expect(m.equal(r, r));

    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const g = try gather(arena.allocator(), ss, .{ .opt = &.{ 3, null, 1 } }, .{});
    try t.expectEqual(big_pos, g.columns[0].data.wide[0]);
    try t.expect(!valid(g.columns[0].valid, 1));
    try t.expectEqual(u64_max, g.columns[0].data.wide[2]);
}

test "NullBits: new words start at 0 past 64 rows on a dirty allocator" {
    const t = std.testing;
    const Fill = struct {
        backing: Allocator,
        fn allocator(self: *@This()) Allocator {
            return .{ .ptr = self, .vtable = &vtable };
        }
        const vtable: Allocator.VTable = .{
            .alloc = allocFn,
            .resize = resizeFn,
            .remap = remapFn,
            .free = freeFn,
        };
        fn allocFn(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const p = self.backing.rawAlloc(len, alignment, ret) orelse return null;
            @memset(p[0..len], 0xFF);
            return p;
        }
        fn resizeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!self.backing.rawResize(buf, alignment, new_len, ret)) return false;
            if (new_len > buf.len) @memset(buf.ptr[buf.len..new_len], 0xFF);
            return true;
        }
        fn remapFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const p = self.backing.rawRemap(buf, alignment, new_len, ret) orelse return null;
            if (new_len > buf.len) @memset(p[buf.len..new_len], 0xFF);
            return p;
        }
        fn freeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ret: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            @memset(buf, 0xFF);
            self.backing.rawFree(buf, alignment, ret);
        }
    };

    var fill: Fill = .{ .backing = t.allocator };
    const alloc = fill.allocator();
    var bits: NullBits = .{};
    defer bits.deinit(alloc);

    for (0..70) |i| try bits.markPresent(alloc, i);
    try t.expect(!bits.has_null);

    try bits.markNull(alloc, 70);
    try t.expect(bits.has_null);
    for (0..70) |i| try t.expect(bits.isValidAt(i));
    try t.expect(!bits.isValidAt(70));

    try bits.markPresent(alloc, 71);
    try bits.markNull(alloc, 72);
    try t.expect(bits.isValidAt(71));
    try t.expect(!bits.isValidAt(72));

    var src_valid = [_]u64{0};
    src_valid[0] |= 0b0101; // rows 0 and 2 present, 1 and 3 null
    try bits.appendValid(alloc, 73, src_valid[0..], 4);
    try t.expect(bits.isValidAt(73));
    try t.expect(!bits.isValidAt(74));
    try t.expect(bits.isValidAt(75));
    try t.expect(!bits.isValidAt(76));
}
