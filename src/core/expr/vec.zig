//! The vector, window and bit types a register evaluator and its consumers share (the batch contract). Imports `std`
//! only, so it adds no import cycle and no format knows more than these types.
//!
//! - **The source owns identity.** `DictId.src` is an opaque token the source issues, and its scope is the source's:
//!   one dictionary may span scan units. A consumer compares the whole `DictId` and resets its per-dictionary state
//!   when it changes, never only at a unit boundary. Identity does not extend the life of borrowed bytes (`Life`).
//! - **One flatten adapter.** A consumer may specialize any `Form` it likes; every other form goes through `flatten`,
//!   the one place that switches over every form, so adding a representation edits this file and no consumer.
//! - **A window is the source's scan unit's rows**, numbered by the source (`Window.base`, the global ordinal of its
//!   row 0). Nothing here assumes a Parquet page or row group.
//! - **`Bits` is Arrow's layout**: row `i` is bit `i & 63` of little-endian word `i >> 6`, and the unused tail bits of
//!   the last word are zero.

const std = @import("std");

/// The four expression lanes (`ast.Type`): i32, bool and the other narrow integers widen to `i64`, f32 to `f64`, and an
/// exact DECIMAL is an unscaled `i128` whose scale rides on the node, not here.
pub const Lane = enum { i64, f64, str, dec };

/// How long the bytes a `Vec` borrows stay valid. The shorter of two is what a value computed from both may promise.
pub const Life = enum {
    /// A literal: the parse's arena, for the query.
    query,
    /// A source column or dictionary: until the source releases its scan unit.
    row_group,
    /// A register: until the next window overwrites it.
    window,

    pub fn meet(a: Life, b: Life) Life {
        return if (@backingInt(a) > @backingInt(b)) a else b;
    }
};

pub const Bits = []const u64;

pub fn wordCount(n: usize) usize {
    return (n + 63) >> 6;
}

pub fn bitAt(bits: Bits, i: usize) bool {
    return (bits[i >> 6] >> @intCast(i & 63)) & 1 == 1;
}

pub fn setBit(words: []u64, i: usize) void {
    words[i >> 6] |= @as(u64, 1) << @intCast(i & 63);
}

/// The words of `n` rows with every row set and the tail bits zero.
pub fn fillOnes(words: []u64, n: usize) void {
    @memset(words[0..wordCount(n)], ~@as(u64, 0));
    clearTail(words, n);
}

/// Zero the bits of `words` past row `n`, which the layout requires of its last word.
pub fn clearTail(words: []u64, n: usize) void {
    const used: u6 = @intCast(n & 63);
    if (used != 0) words[n >> 6] &= (@as(u64, 1) << used) - 1;
}

/// How many of the first `n` rows are set.
pub fn countSet(bits: Bits, n: usize) usize {
    var total: usize = 0;
    for (bits[0 .. n >> 6]) |w| total += @popCount(w);
    const used: u6 = @intCast(n & 63);
    if (used != 0) total += @popCount(bits[n >> 6] & ((@as(u64, 1) << used) - 1));
    return total;
}

/// Whether every one of the first `n` rows is set.
pub fn allSet(bits: Bits, n: usize) bool {
    return countSet(bits, n) == n;
}

/// Rows that a value is present at. `all` and `none` are the two cheap cases a kernel short-circuits on.
pub const Validity = union(enum) {
    all,
    none,
    /// One bit per row, set where a value is present.
    bits: Bits,

    pub fn isValid(self: Validity, i: usize) bool {
        return switch (self) {
            .all => true,
            .none => false,
            .bits => |b| bitAt(b, i),
        };
    }
};

/// Rows a fault was recorded at, null for none. The flat path never stores one: a kernel's overflow flag and one scan
/// of the rows it is wanted at find the first fault. Only a per-dictionary-entry evaluation, whose entries no row may
/// hold, needs the mask.
pub const Poison = ?Bits;

/// The source's name for one dictionary, which `src` makes opaque. Two ids are equal when they name the same dictionary
/// through the same function: what lets a key, a filter and an aggregate share one evaluation per entry.
pub const DictId = struct {
    src: usize,
    /// The program node of the region that derived the dictionary; `source_node` for the source's own.
    node: u32,
    /// Entries, not counting the NULL entry that follows them.
    len: u32,

    pub const source_node: u32 = 0xFFFF_FFFF;

    pub fn eql(a: DictId, b: DictId) bool {
        return a.src == b.src and a.node == b.node and a.len == b.len;
    }
};

pub const Form = enum {
    /// `n` values, one per row.
    flat,
    /// One value for every row. A literal: it has no NULL, so its validity is always `all`.
    constant,
    /// `n` codes into a dictionary: its entries, then one NULL entry. The code at a row with no value is a placeholder
    /// and is never indexed.
    coded,
};

pub const Data = union(Lane) {
    i64: []const i64,
    f64: []const f64,
    str: []const []const u8,
    dec: []const i128,
};

/// A value for the `n` rows of one window: a borrowed slice of the source, or a register of the worker's file. It owns
/// nothing and carries no allocator.
pub const Vec = struct {
    lane: Lane,
    form: Form,
    /// The rows of the window it was computed for. Never 0.
    n: u32,
    /// `flat`: `n` elements. `constant`: one. `coded`: the dictionary's entries and the NULL entry last.
    data: Data,
    /// `coded` only: `n` codes.
    codes: ?[]const u32 = null,
    dict: ?DictId = null,
    valid: Validity,
    poison: Poison = null,
    life: Life,

    pub fn flatI64(values: []const i64, valid: Validity, life: Life) Vec {
        const n: u32 = @intCast(values.len);
        return .{ .lane = .i64, .form = .flat, .n = n, .data = .{ .i64 = values }, .valid = valid, .life = life };
    }

    pub fn flatF64(values: []const f64, valid: Validity, life: Life) Vec {
        const n: u32 = @intCast(values.len);
        return .{ .lane = .f64, .form = .flat, .n = n, .data = .{ .f64 = values }, .valid = valid, .life = life };
    }

    /// A constant over `v`, which the caller owns: its life is the shortest the interface has, the safe claim for a
    /// pointer into a run's own plan. A literal of the parse's arena would say `query`.
    pub fn constI64(n: usize, v: *const [1]i64) Vec {
        const rows: u32 = @intCast(n);
        return .{ .lane = .i64, .form = .constant, .n = rows, .data = .{ .i64 = v }, .valid = .all, .life = .window };
    }

    pub fn constF64(n: usize, v: *const [1]f64) Vec {
        const rows: u32 = @intCast(n);
        return .{ .lane = .f64, .form = .constant, .n = rows, .data = .{ .f64 = v }, .valid = .all, .life = .window };
    }
};

fn dataAs(comptime T: type, d: Data) []const T {
    return switch (T) {
        i64 => d.i64,
        f64 => d.f64,
        []const u8 => d.str,
        i128 => d.dec,
        else => @compileError("flatten: no lane holds " ++ @typeName(T)),
    };
}

/// `v` as one flat slice of `v.n` values, the single place every form is handled. A flat vector is returned as it is.
/// A constant is written `v.n` times into `buf`, and a coded one looked up through its dictionary into `buf`, a row
/// with no value taking the NULL entry. `buf` holds at least `v.n` elements and is not read when the form is flat. A
/// present row whose code is outside the dictionary is `BadColumn`: a column that says so is not one to trust.
pub fn flatten(comptime T: type, v: Vec, buf: []T) error{BadColumn}![]const T {
    const d = dataAs(T, v.data);
    const n: usize = v.n;
    switch (v.form) {
        .flat => {
            if (d.len < n) return error.BadColumn;
            return d[0..n];
        },
        .constant => {
            if (d.len != 1) return error.BadColumn;
            std.debug.assert(buf.len >= n);
            @memset(buf[0..n], d[0]);
            return buf[0..n];
        },
        .coded => {
            const codes = v.codes orelse return error.BadColumn;
            if (d.len == 0 or codes.len < n) return error.BadColumn;
            std.debug.assert(buf.len >= n);
            const entries = d.len - 1;
            if (v.dict) |id| if (id.len != entries) return error.BadColumn;
            const null_entry = d[entries];
            for (buf[0..n], codes[0..n], 0..) |*o, k, i| {
                if (!v.valid.isValid(i)) {
                    o.* = null_entry;
                } else {
                    if (k >= entries) return error.BadColumn;
                    o.* = d[k];
                }
            }
            return buf[0..n];
        },
    }
}

/// The rows one evaluation covers, in the source's numbering.
pub const Window = struct {
    /// Rows in this window, 1 up to the worker's capacity.
    n: u32,
    /// The global ordinal of the window's row 0.
    base: u64,
    /// A compacted window holds only the rows a selection kept: row `k` came from source-window row `origin[k]`.
    origin: ?[]const u32 = null,
    /// The rows a result is wanted for and a fault counts at; null means all. Read-only to an evaluator.
    wanted: ?Bits = null,

    /// The global ordinal of window row `k`, which is how two windows' (or two scan units') candidates compare.
    pub fn ordinal(self: Window, k: usize) u64 {
        return self.base + if (self.origin) |o| o[k] else k;
    }
};

const testing = std.testing;

test "bits follow Arrow's layout and keep their tail zero" {
    var words = [_]u64{ 0, 0 };
    setBit(&words, 0);
    setBit(&words, 65);
    try testing.expectEqual(@as(u64, 1), words[0]);
    try testing.expectEqual(@as(u64, 2), words[1]);
    try testing.expect(bitAt(&words, 65) and !bitAt(&words, 64));
    fillOnes(&words, 70);
    try testing.expectEqual(~@as(u64, 0), words[0]);
    try testing.expectEqual(@as(u64, 0x3f), words[1]);
    try testing.expectEqual(@as(usize, 70), countSet(&words, 70));
    try testing.expect(allSet(&words, 70));
    words[0] &= ~(@as(u64, 1) << 9);
    try testing.expect(!allSet(&words, 70));
    try testing.expectEqual(@as(usize, 69), countSet(&words, 70));
}

test "the shorter life wins" {
    try testing.expectEqual(Life.window, Life.meet(.query, .window));
    try testing.expectEqual(Life.row_group, Life.meet(.row_group, .query));
    try testing.expectEqual(Life.window, Life.meet(.window, .row_group));
}

test "dictionary ids are equal only when source, node and length are" {
    const a: DictId = .{ .src = 7, .node = DictId.source_node, .len = 3 };
    try testing.expect(a.eql(.{ .src = 7, .node = DictId.source_node, .len = 3 }));
    try testing.expect(!a.eql(.{ .src = 8, .node = DictId.source_node, .len = 3 }));
    try testing.expect(!a.eql(.{ .src = 7, .node = 4, .len = 3 }));
    try testing.expect(!a.eql(.{ .src = 7, .node = DictId.source_node, .len = 4 }));
}

test "a window's ordinals count from its base, through its origin when it is compacted" {
    const w: Window = .{ .n = 3, .base = 1000 };
    try testing.expectEqual(@as(u64, 1002), w.ordinal(2));
    const origin = [_]u32{ 5, 9, 64 };
    const c: Window = .{ .n = 3, .base = 1000, .origin = &origin };
    try testing.expectEqual(@as(u64, 1009), c.ordinal(1));
    try testing.expectEqual(@as(u64, 1064), c.ordinal(2));
}

test "flatten returns a flat vector as it is, broadcasts a constant, and looks a coded one up" {
    var buf: [8]i64 = undefined;
    const values = [_]i64{ 4, 5, 6 };
    const flat = Vec.flatI64(&values, .all, .row_group);
    const same = try flatten(i64, flat, &buf);
    try testing.expectEqual(@intFromPtr(&values), @intFromPtr(same.ptr));

    const seven = [_]i64{7};
    const c = try flatten(i64, Vec.constI64(5, &seven), &buf);
    try testing.expectEqualSlices(i64, &.{ 7, 7, 7, 7, 7 }, c);

    // Two entries and the NULL entry (-1); row 1 has no value and its code is a placeholder that is never indexed.
    const dict = [_]i64{ 10, 20, -1 };
    const codes = [_]u32{ 1, 99, 0, 1 };
    var valid = [_]u64{0b1101};
    const coded: Vec = .{
        .lane = .i64,
        .form = .coded,
        .n = 4,
        .data = .{ .i64 = &dict },
        .codes = &codes,
        .dict = .{ .src = 1, .node = DictId.source_node, .len = 2 },
        .valid = .{ .bits = &valid },
        .life = .row_group,
    };
    try testing.expectEqualSlices(i64, &.{ 20, -1, 10, 20 }, try flatten(i64, coded, &buf));

    // A present row whose code is past the dictionary is a bad column, not a read past it.
    valid[0] = 0b1111;
    try testing.expectError(error.BadColumn, flatten(i64, coded, &buf));
    // A dictionary id that disagrees with the entries it names is refused too.
    valid[0] = 0b1101;
    var wrong = coded;
    wrong.dict = .{ .src = 1, .node = DictId.source_node, .len = 3 };
    try testing.expectError(error.BadColumn, flatten(i64, wrong, &buf));
}

test "an all-NULL coded vector has no entries and flattens to its NULL entry" {
    var buf: [4]f64 = undefined;
    const dict = [_]f64{0};
    const codes = [_]u32{ 0, 0, 0 };
    const v: Vec = .{
        .lane = .f64,
        .form = .coded,
        .n = 3,
        .data = .{ .f64 = &dict },
        .codes = &codes,
        .dict = .{ .src = 2, .node = DictId.source_node, .len = 0 },
        .valid = .none,
        .life = .row_group,
    };
    try testing.expectEqualSlices(f64, &.{ 0, 0, 0 }, try flatten(f64, v, &buf));
}

test "a constant over a caller's pointer claims the shortest life, not the parse's" {
    const seven = [_]i64{7};
    try testing.expectEqual(Life.window, Vec.constI64(3, &seven).life);
    const half = [_]f64{0.5};
    try testing.expectEqual(Life.window, Vec.constF64(3, &half).life);
}
