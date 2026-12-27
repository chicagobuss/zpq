//! What footers and Bloom filters are asked about a condition (`Filter`), and the operators and leaves that it shares
//! with the condition that rows are tested with (`BoundFilter` in `engine/meaning/bound_expr.zig`).
//!
//! Leaf nodes carry a typed value plus the column index they reference;
//! composites carry their operands, flat (see `Composite`).

const std = @import("std");
const cmp = @import("../cmp.zig");
const keyEql = @import("../bytes.zig").keyEql;

pub const Operator = enum {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,

    pub inline fn toCmp(self: Operator) cmp.Op {
        return switch (self) {
            .Eq => .eq,
            .NotEq => .ne,
            .Lt => .lt,
            .LtEq => .le,
            .Gt => .gt,
            .GtEq => .ge,
        };
    }

    /// As a query writes it.
    pub fn text(self: Operator) []const u8 {
        return switch (self) {
            .Eq => "=",
            .NotEq => "<>",
            .Lt => "<",
            .LtEq => "<=",
            .Gt => ">",
            .GtEq => ">=",
        };
    }

    pub fn negate(self: Operator) Operator {
        return switch (self) {
            .Eq => .NotEq,
            .NotEq => .Eq,
            .Lt => .GtEq,
            .LtEq => .Gt,
            .Gt => .LtEq,
            .GtEq => .Lt,
        };
    }

    /// `a op b` is `b op.mirror() a`.
    pub fn mirror(self: Operator) Operator {
        return switch (self) {
            .Eq, .NotEq => self,
            .Lt => .Gt,
            .LtEq => .GtEq,
            .Gt => .Lt,
            .GtEq => .LtEq,
        };
    }
};

/// Test a comparison `a op b` returning whether the predicate holds.
/// `T` must support all the comparison operators. Floats compare in total order (see `floatOp`).
pub fn applyOp(comptime T: type, a: T, op: Operator, b: T) bool {
    if (comptime @typeInfo(T) == .float) return floatOp(op, T, a, b);
    return switch (op) {
        .Eq => a == b,
        .NotEq => a != b,
        .Lt => a < b,
        .LtEq => a <= b,
        .Gt => a > b,
        .GtEq => a >= b,
    };
}

/// `a op b` for floats, or vectors of them, in the total order every other path already sorts, groups and takes
/// min/max in: NaN equals NaN and lies above every number (-0 still equals +0). Each operator is then the exact
/// complement of its `negate`, so NOT stays a flip of the operator. `a > b` alone kept no NaN row, and so neither did
/// `NOT (a < b)`.
pub inline fn floatOp(op: Operator, comptime T: type, a: T, b: T) @TypeOf(a == b) {
    return cmp.floatOp(op.toCmp(), T, a, b);
}

pub const Composite = struct {
    /// The operands, two or more. Chains are flat: no operand is a composite of the same kind, except an IN list's,
    /// which keeps its `in_set`. Only grouping parentheses deepen a tree, and the parser bounds their nesting
    /// (`parser.MAX_GROUP_DEPTH`), so every recursive pass over it is bounded however long the expression.
    children: []const Filter,
    /// The literals of an IN / NOT IN list, bound for evaluation in one pass (see `in_set.zig`). Only a `BoundFilter`
    /// has them, and takes the type from here. Pruning and membership go by the leaves.
    in_set: ?*const in_set_mod.InSet = null,
    /// A NULL member of an IN list (or a comparison with NULL): UNKNOWN for every row no other member matches. The OR
    /// form (`x IN (1, NULL)`) is then exactly the OR of its children, which may be none (`x = NULL`); the AND form
    /// (`x NOT IN (1, NULL)`, or a negated IN) is never TRUE. Negation flips the form and keeps the flag, and such a
    /// node is never flattened into a chain around it, whose negation would lose it.
    null_member: bool = false,

    /// Whether this node, an AND, can pass no row whatever its children say.
    pub fn neverTrue(self: Composite, conjunction: bool) bool {
        return self.null_member and (conjunction or self.children.len == 0);
    }
};

const in_set_mod = @import("in_set.zig");

/// The members of an `expr IN (...)`, to look a row's value up in one step.
pub const Probe = union(enum) {
    /// No member can equal any non-null value of the expression (e.g. `int_expr IN (1.5, 2.5)`).
    empty,
    i64: in_set_mod.NumSet(i64),
    u64: in_set_mod.NumSet(u64),
    f32: in_set_mod.NumSet(f32),
    f64: in_set_mod.NumSet(f64),
    dec: in_set_mod.NumSet(i128),
    string: in_set_mod.StrSet,
};

pub fn Leaf(comptime T: type) type {
    return struct {
        col_idx: usize,
        op: Operator,
        value: T,
        /// Set only when `value` is in the column's non-converting stored representation (not a lane that converts on
        /// the way in, such as DECIMAL at the column's scale, INT96 to nanoseconds, or FLOAT16 to f64), marking the
        /// leaf as a candidate whose PLAIN bytes match what a Bloom filter hashed and a dictionary holds. Set by the
        /// binder (`src/engine/meaning/conditions.zig`, from settled field meaning) and by `comparisons` in
        /// `src/engine/read/bloom.zig` (after checking the file's physical type); `membership.keyOf` / `chunkSlot` /
        /// `storedForm` still check each chunk's physical type, widening, fixed width, and NaNs before probing. Any
        /// other leaf leaves it unset.
        stored: bool = false,
        /// Only tests set this one and `trust_stats`: `--trust-stats` works in `engine/read/footer.zig`. On a
        /// FLOAT/DOUBLE leaf, a chunk whose statistics carry no NaN count is pruned as if they said zero. Without it a
        /// missing count means NaN may be present, and such a chunk is kept (see `encoded.rangeIntersectsValues`).
        trust_missing_nan_count: bool = false,
        /// Statistics that are plausible but contradict themselves or go uncorroborated are pruned on as written
        /// (`statistics.Trust.plausible`).
        trust_stats: bool = false,
    };
}

/// `col IS NULL` / `col IS NOT NULL`. Evaluated against the column's
/// definition levels, not its values — so it's type-agnostic (one node
/// covers every physical type). `is_not == false` → IS NULL.
pub const NullCheck = struct {
    col_idx: usize,
    is_not: bool,
    /// As `Leaf.trust_stats`.
    trust_stats: bool = false,
};

/// SQL `LIKE` (`%` = any run, `_` = one char). The pattern is classified
/// once at parse time so most patterns avoid the general matcher — the
/// trick DuckDB's optimizer uses. `operand` is the literal substring for
/// the fast kinds (prefix/suffix/contains/exact) or the raw pattern for
/// `.parts` and `.general`. No ESCAPE clause: `%`/`_` are always wildcards.
pub const LikeKind = enum { exact, prefix, suffix, contains, parts, general };
/// Classify a LIKE pattern into a fast kind + its literal operand, `.parts`
/// for literals with `%` between them, or `.general` when `_` is present.
pub fn classifyLike(pat: []const u8) struct { kind: LikeKind, operand: []const u8 } {
    const has_pct = std.mem.indexOfScalar(u8, pat, '%') != null;
    const has_us = std.mem.indexOfScalar(u8, pat, '_') != null;
    if (!has_pct and !has_us) return .{ .kind = .exact, .operand = pat };
    if (!has_us) {
        // prefix `abc%`: trailing % is the only %, doesn't lead with %.
        if (pat.len >= 1 and pat[pat.len - 1] == '%' and pat[0] != '%' and
            std.mem.indexOfScalar(u8, pat[0 .. pat.len - 1], '%') == null)
            return .{ .kind = .prefix, .operand = pat[0 .. pat.len - 1] };
        // suffix `%abc`: leading % is the only %.
        if (pat.len >= 1 and pat[0] == '%' and
            std.mem.indexOfScalar(u8, pat[1..], '%') == null)
            return .{ .kind = .suffix, .operand = pat[1..] };
        // contains `%abc%`: % at both ends, none between.
        if (pat.len >= 2 and pat[0] == '%' and pat[pat.len - 1] == '%' and
            std.mem.indexOfScalar(u8, pat[1 .. pat.len - 1], '%') == null)
            return .{ .kind = .contains, .operand = pat[1 .. pat.len - 1] };
        // `%` stands for whole characters, which only shows where a literal begins inside of one.
        var literals = std.mem.splitScalar(u8, pat, '%');
        while (literals.next()) |one| {
            if (one.len > 0 and one[0] & 0xc0 == 0x80) break;
        } else return .{ .kind = .parts, .operand = pat };
    }
    return .{ .kind = .general, .operand = pat };
}

pub const LikeMatch = struct {
    col_idx: usize,
    kind: LikeKind,
    operand: []const u8,
    negate: bool, // true → NOT LIKE
    /// ILIKE: `operand` is the whole pattern in ASCII lower case (kind `.general`), matched with the value folded.
    fold: bool = false,
};

/// Backtracking `%`/`_` matcher for the general case. `%` matches any run
/// (incl. empty); `_` matches exactly one UTF-8 character, as SQL means it
/// (a byte at a time, `_` missed `é` and `a_` missed `aé`). A pattern's `%`
/// and `_` are wildcards before anything else: tested for equality first, a
/// `%` facing a `%` in the value was taken as a literal and left nothing to
/// backtrack to (`'a%b' LIKE '_%'` missed). O(n·m) worst case, linear in
/// practice — the fast kinds skip this entirely.
pub fn likeGlob(pattern: []const u8, str: []const u8) bool {
    var p: usize = 0;
    var s: usize = 0;
    var star_p: ?usize = null;
    var star_s: usize = 0;
    while (s < str.len) {
        if (p < pattern.len and pattern[p] == '%') {
            star_p = p;
            star_s = s;
            p += 1;
        } else if (p < pattern.len and pattern[p] == '_') {
            p += 1;
            s += charLen(str, s);
        } else if (p < pattern.len and pattern[p] == str[s]) {
            p += 1;
            s += 1;
        } else if (star_p) |sp| {
            // Restart on character boundaries, so a later `_` never starts inside a character.
            p = sp + 1;
            star_s += charLen(str, star_s);
            s = star_s;
        } else return false;
    }
    while (p < pattern.len and pattern[p] == '%') p += 1;
    return p == pattern.len;
}

/// `likeGlob` for ILIKE: `pattern` is ASCII lower case, and each character of `str` is folded as DuckDB's `lower`
/// folds it before comparing: ASCII letters to lower case, and the two non-ASCII characters whose lower case is an
/// ASCII letter, KELVIN SIGN (U+212A, `k`) and LATIN CAPITAL I WITH DOT ABOVE (U+0130, `i`). Any other non-ASCII byte
/// stays itself and so matches no ASCII pattern byte; `%` and `_` count characters as `likeGlob` counts them.
pub fn likeGlobFold(pattern: []const u8, str: []const u8) bool {
    var p: usize = 0;
    var s: usize = 0;
    var star_p: ?usize = null;
    var star_s: usize = 0;
    while (s < str.len) {
        if (p < pattern.len and pattern[p] == '%') {
            star_p = p;
            star_s = s;
            p += 1;
        } else if (p < pattern.len and pattern[p] == '_') {
            p += 1;
            s += charLen(str, s);
        } else if (p < pattern.len and foldedLen(str, s, pattern[p]) != 0) {
            s += foldedLen(str, s, pattern[p]);
            p += 1;
        } else if (star_p) |sp| {
            p = sp + 1;
            star_s += charLen(str, star_s);
            s = star_s;
        } else return false;
    }
    while (p < pattern.len and pattern[p] == '%') p += 1;
    return p == pattern.len;
}

/// The bytes of the character at `str[i]` when it folds to `want`, else 0.
fn foldedLen(str: []const u8, i: usize, want: u8) usize {
    const b = str[i];
    if (b < 0x80) return if (std.ascii.toLower(b) == want) 1 else 0;
    if (want == 'k' and std.mem.startsWith(u8, str[i..], "\xe2\x84\xaa")) return 3;
    if (want == 'i' and std.mem.startsWith(u8, str[i..], "\xc4\xb0")) return 2;
    return 0;
}

test "likeGlobFold folds ASCII and the two non-ASCII characters DuckDB's lower folds to ASCII" {
    const t = std.testing;
    try t.expect(likeGlobFold("alpha", "ALPHA"));
    try t.expect(likeGlobFold("al%", "ALpha"));
    try t.expect(likeGlobFold("%ph_", "ALPHA"));
    try t.expect(!likeGlobFold("alpha", "ALPH"));
    try t.expect(likeGlobFold("", ""));
    try t.expect(!likeGlobFold("", "a"));
    try t.expect(likeGlobFold("k_lvin", "\xe2\x84\xaaELVIN")); // KELVIN SIGN is `k`: one character
    try t.expect(likeGlobFold("kelvin", "\xe2\x84\xaaelvin"));
    try t.expect(likeGlobFold("istanbul", "\xc4\xb0STANBUL")); // I WITH DOT ABOVE is `i`
    try t.expect(!likeGlobFold("i_", "\xc4\xb0")); // and only one character
    try t.expect(likeGlobFold("_", "\xc3\xa9")); // `_` takes a whole UTF-8 character
    try t.expect(!likeGlobFold("e", "\xc3\x89")); // other non-ASCII letters keep their bytes
}

/// Bytes of the UTF-8 character starting at `str[i]`: its lead byte's sequence length when every continuation byte
/// follows as 10xxxxxx, else one, so a binary value (no UTF-8) still matches byte by byte.
fn charLen(str: []const u8, i: usize) usize {
    const n: usize = std.unicode.utf8ByteSequenceLength(str[i]) catch return 1;
    if (n > str.len - i) return 1;
    for (str[i + 1 ..][0 .. n - 1]) |c| if (c & 0xc0 != 0x80) return 1;
    return n;
}

/// Whether `needle` occurs in `hay`. The needle's first and last bytes are compared against 32 starting positions at
/// once, and only positions where both match are checked in full, instead of a byte-by-byte search from every position.
/// The positions left after the last whole block (fewer than 32) are covered by one more block laid over the end of the
/// range, which re-tests a few positions the earlier blocks already ruled out; a shorter range uses 16 or 8 lanes the
/// same way. Only a range under 8 positions is left to the byte loop. On URL-sized values the byte loop was half the
/// time.
pub fn containsBytes(hay: []const u8, needle: []const u8) bool {
    return findBytes(hay, needle) != null;
}

/// Where `needle` first occurs in `hay`.
fn findBytes(hay: []const u8, needle: []const u8) ?usize {
    const n = needle.len;
    if (n == 0) return 0;
    if (hay.len < n) return null;
    if (n == 1) return std.mem.indexOfScalar(u8, hay, needle[0]);
    // Starting positions run over [0, end).
    const end = hay.len - n + 1;
    if (end >= 32) return findInBlocks(32, hay, needle, end);
    if (end >= 16) return findInBlocks(16, hay, needle, end);
    if (end >= 8) return findInBlocks(8, hay, needle, end);
    for (0..end) |i| {
        if (hay[i] == needle[0] and hay[i + n - 1] == needle[n - 1] and keyEql(hay[i + 1 ..][0 .. n - 2], needle[1 .. n - 1]))
            return i;
    }
    return null;
}

/// `findBytes` over starting positions [0, end), `end >= lanes`, in blocks of `lanes`. A block at `i` reads the
/// last byte of position `i + lanes - 1` at `i + n - 1 + lanes - 1`, which `i + lanes <= end` keeps inside `hay`.
fn findInBlocks(comptime lanes: usize, hay: []const u8, needle: []const u8, end: usize) ?usize {
    const V = @Vector(lanes, u8);
    const M = @Int(.unsigned, lanes);
    const n = needle.len;
    const first: V = @splat(needle[0]);
    const last: V = @splat(needle[n - 1]);
    const middle = needle[1 .. n - 1];
    var i: usize = 0;
    while (true) {
        const a: V = hay[i..][0..lanes].*;
        const b: V = hay[i + n - 1 ..][0..lanes].*;
        var hits = @as(M, @bitCast(a == first)) & @as(M, @bitCast(b == last));
        while (hits != 0) : (hits &= hits - 1) {
            if (keyEql(hay[i + @ctz(hits) + 1 ..][0..middle.len], middle)) return i + @ctz(hits);
        }
        if (i + lanes >= end) return null;
        // The last block ends on the range's last position, overlapping the one before it.
        i = @min(i + lanes, end - lanes);
    }
}

test "findBytes finds exactly what a byte-by-byte search finds" {
    var prng = std.Random.DefaultPrng.init(0x11ce);
    const rand = prng.random();
    var hay: [300]u8 = undefined;
    var needle: [12]u8 = undefined;
    for (0..20_000) |_| {
        const hn = rand.uintAtMost(usize, hay.len);
        const nn = rand.uintAtMost(usize, needle.len);
        // A three-letter alphabet makes partial and overlapping matches common.
        for (hay[0..hn]) |*c| c.* = "abc"[rand.uintLessThan(usize, 3)];
        for (needle[0..nn]) |*c| c.* = "abc"[rand.uintLessThan(usize, 3)];
        // Sometimes plant the needle, at any offset including the very end.
        if (nn > 0 and nn <= hn and rand.boolean()) @memcpy(hay[rand.uintAtMost(usize, hn - nn)..][0..nn], needle[0..nn]);
        const want = std.mem.indexOf(u8, hay[0..hn], needle[0..nn]);
        try std.testing.expectEqual(want, findBytes(hay[0..hn], needle[0..nn]));
    }
}

/// Apply a LIKE leaf to one value (before the NOT flip).
pub fn leafMatches(m: anytype, value: []const u8) bool {
    return if (m.fold) likeGlobFold(m.operand, value) else likeMatches(m.kind, m.operand, value);
}

test "containsBytes finds a lone needle at every offset of every length, and no near miss" {
    var hay: [100]u8 = undefined;
    for ([_][]const u8{ "go", "goo", "google", "googlexx" }) |needle| {
        var near: [8]u8 = undefined;
        @memcpy(near[0..needle.len], needle);
        near[1] = 'q'; // the first and last bytes still match, the middle does not
        for (needle.len..hay.len + 1) |len| {
            @memset(hay[0..len], 'x');
            try std.testing.expect(!containsBytes(hay[0..len], needle));
            for (0..len - needle.len + 1) |at| {
                @memset(hay[0..len], 'x');
                @memcpy(hay[at..][0..needle.len], near[0..needle.len]);
                try std.testing.expect(!containsBytes(hay[0..len], needle));
                @memcpy(hay[at..][0..needle.len], needle);
                try std.testing.expect(containsBytes(hay[0..len], needle));
            }
        }
    }
}

/// Apply a classified LIKE to one value (before the NOT flip).
pub fn likeMatches(kind: LikeKind, operand: []const u8, value: []const u8) bool {
    return switch (kind) {
        .exact => keyEql(value, operand),
        .prefix => std.mem.startsWith(u8, value, operand),
        .suffix => std.mem.endsWith(u8, value, operand),
        .contains => containsBytes(value, operand),
        .parts => likeParts(operand, value),
        .general => likeGlob(operand, value),
    };
}

/// Literals with `%` between them: the first and the last at the ends of the value, each of the others at the first
/// place after the one before.
fn likeParts(pattern: []const u8, value: []const u8) bool {
    var literals = std.mem.splitScalar(u8, pattern, '%');
    const first = literals.first();
    if (!std.mem.startsWith(u8, value, first)) return false;
    var rest = value[first.len..];
    while (literals.next()) |one| {
        if (literals.peek() == null) return std.mem.endsWith(u8, rest, one);
        rest = rest[(findBytes(rest, one) orelse return false) + one.len ..];
    }
    return rest.len == 0;
}

test "LIKE with several literals matches as the general matcher does" {
    const t = std.testing;
    var random: std.Random.DefaultPrng = .init(t.random_seed);
    const r = random.random();
    // é, è and a stray byte of them: a literal that begins with one goes to the general matcher.
    const letters = [_][]const u8{ "a", "b", "ab", "\xc3\xa9", "\xc3\xa8", "\xa9", "%", "%" };
    var matched: usize = 0;
    var by_parts: usize = 0;
    for (0..50_000) |_| {
        var both: [2][120]u8 = undefined;
        var lens: [2]usize = .{ 0, 0 };
        for (&both, &lens, [_]usize{ 7, 40 }, [_]usize{ letters.len, 5 }) |*text, *len, most, choice| {
            for (0..r.uintAtMost(usize, most)) |_| {
                const one = letters[if (r.uintLessThan(u8, 40) == 0) 5 else r.uintLessThan(usize, choice)];
                @memcpy(text[len.*..][0..one.len], one);
                len.* += one.len;
            }
        }
        const pattern, const value = .{ both[0][0..lens[0]], both[1][0..lens[1]] };
        if (classifyLike(pattern).kind != .parts) continue;
        const want = likeGlob(pattern, value);
        try t.expectEqual(want, likeMatches(.parts, pattern, value));
        by_parts += 1;
        matched += @intFromBool(want);
    }
    try t.expect(by_parts > 5_000 and matched > 500 and matched < by_parts);
}

pub const Filter = union(enum) {
    int32: Leaf(i32),
    int64: Leaf(i64),
    /// Any unsigned integer column (UINT_8..UINT_64, INTEGER{isSigned=false}), compared as u64. Decoded lanes hold
    /// such a column as raw i32 bits, zero-extended i64, or raw u64 bits in an i64; all three bitcast to the value.
    uint64: Leaf(u64),
    float: Leaf(f32),
    double: Leaf(f64),
    /// A DECIMAL column, compared exactly: `value` is the literal's unscaled integer at the column's scale (see
    /// `exactLeaf` for a literal that scale cannot hold), tested against the decoded `unscaled` integers.
    decimal: Leaf(i128),
    string: Leaf([]const u8),
    boolean: Leaf(bool),
    null_check: NullCheck,
    like: LikeMatch,
    and_filter: Composite,
    or_filter: Composite,
};

/// `col op v` as an equivalent comparison against a value of type `T`, where `v` is `floor` when exact and otherwise
/// lies strictly between `floor` and `floor + 1` (or beyond `T`'s range). Rounding a literal to the column's unit
/// changed answers (`>= 0.0995` s on a millisecond column matched 0.099 s), and because the rewrite is equivalent on
/// every non-null value, eval, page/row-group pruning and the full-match proof stay exact unchanged.
pub fn exactLeaf(comptime T: type, col_idx: usize, op: Operator, floor: i256, inexact: bool) Leaf(T) {
    const lo = std.math.minInt(T);
    const hi = std.math.maxInt(T);
    // No stored value equals `v`: `=` matches nothing and `!=` every non-null row. `col > maxInt` and
    // `col <= maxInt` say exactly that while still rejecting nulls, and negate into each other for NOT.
    const never: Leaf(T) = .{ .col_idx = col_idx, .op = .Gt, .value = hi };
    const always: Leaf(T) = .{ .col_idx = col_idx, .op = .LtEq, .value = hi };
    const o: Operator = if (!inexact) op else switch (op) {
        .Eq => return never,
        .NotEq => return always,
        .Gt, .GtEq => .Gt,
        .Lt, .LtEq => .LtEq,
    };
    if (floor > hi) return switch (o) {
        .Gt, .GtEq, .Eq => never,
        .Lt, .LtEq, .NotEq => always,
    };
    if (floor < lo) return switch (o) {
        .Lt, .LtEq, .Eq => never,
        .Gt, .GtEq, .NotEq => always,
    };
    return .{ .col_idx = col_idx, .op = o, .value = @intCast(floor) };
}

/// What testing a predicate costs per row, cheapest first: the order an AND runs its children in.
pub const Cost = enum(u8) {
    /// A definition level, a PLAIN length (`= ''`, `<> ''`) or a fixed-width compare.
    fixed,
    /// A string compare, or an IN list (one probe, or one lookup per dictionary entry).
    string,
    /// LIKE anchored at one end: one bounded compare.
    like_anchored,
    /// LIKE `%x%` or a general pattern: a search through each string.
    like_search,
};

// ============================================================
// Tests
// ============================================================

const testing = std.testing;

test "Operator.negate" {
    try testing.expectEqual(Operator.NotEq, Operator.Eq.negate());
    try testing.expectEqual(Operator.Eq, Operator.NotEq.negate());
    try testing.expectEqual(Operator.GtEq, Operator.Lt.negate());
    try testing.expectEqual(Operator.Lt, Operator.GtEq.negate());
    try testing.expectEqual(Operator.Gt, Operator.LtEq.negate());
    try testing.expectEqual(Operator.LtEq, Operator.Gt.negate());
}

test "float comparisons follow the total order (NaN = NaN, above every number), and negate is their complement" {
    const ops = [_]Operator{ .Eq, .NotEq, .Lt, .LtEq, .Gt, .GtEq };
    inline for (.{ f32, f64 }) |T| {
        const nan = std.math.nan(T);
        const inf = std.math.inf(T);
        const vals = [_]T{ -inf, -1, -0.0, 0.0, 0.5, inf, nan, -nan };
        // The order by rank: NaN of any sign above +inf, -0 equal to +0.
        const rank = struct {
            fn of(v: T) f64 {
                return if (std.math.isNan(v)) std.math.floatMax(f64) else if (std.math.isInf(v)) std.math.copysign(std.math.floatMax(f64) / 2, v) else v;
            }
        }.of;
        for (vals) |a| for (vals) |b| for (ops) |op| {
            const want = applyOp(f64, rank(a), op, rank(b));
            try testing.expectEqual(want, applyOp(T, a, op, b));
            try testing.expectEqual(!want, applyOp(T, a, op.negate(), b));
            const V = @Vector(4, T);
            const got: [4]bool = floatOp(op, V, @splat(a), @splat(b));
            try testing.expectEqual(want, got[3]);
        };
    }
}

test "applyOp on integers" {
    try testing.expect(applyOp(i32, 5, .Eq, 5));
    try testing.expect(!applyOp(i32, 5, .Eq, 6));
    try testing.expect(applyOp(i32, 5, .Lt, 6));
    try testing.expect(applyOp(i32, 5, .LtEq, 5));
    try testing.expect(applyOp(i32, 5, .GtEq, 5));
    try testing.expect(applyOp(i32, 5, .Gt, 4));
    try testing.expect(applyOp(i32, -3, .Lt, 0));
}

test "likeGlob backtracking matcher" {
    try std.testing.expect(likeGlob("a%c", "abc"));
    try std.testing.expect(likeGlob("a%c", "axxxxc"));
    try std.testing.expect(likeGlob("a%c", "ac"));
    try std.testing.expect(!likeGlob("a%c", "abd"));
    try std.testing.expect(likeGlob("a_c", "abc"));
    try std.testing.expect(!likeGlob("a_c", "ac")); // _ needs exactly one
    try std.testing.expect(likeGlob("%", "anything"));
    try std.testing.expect(likeGlob("%mid%", "a mid z"));
    try std.testing.expect(!likeGlob("end", "the end x"));
}

test "regression: LIKE `_` matches one UTF-8 character, not one byte" {
    try std.testing.expect(likeGlob("_", "é"));
    try std.testing.expect(likeGlob("a_", "aé"));
    try std.testing.expect(likeGlob("_b_", "€b😀"));
    try std.testing.expect(!likeGlob("__", "é"));
    try std.testing.expect(!likeGlob("_", "éa"));
    try std.testing.expect(likeGlob("%_", "é") and likeGlob("%__", "éa") and !likeGlob("%__", "é"));
    try std.testing.expect(likeGlob("%é_", "xxéé") and !likeGlob("%é__", "xxéé"));
    // Bytes that are no UTF-8 count one apiece, so binary values still match.
    try std.testing.expect(likeGlob("__", "\xff\xfe") and likeGlob("_", "\xc3"));
    // A lead byte without its continuation bytes is no character either.
    try std.testing.expect(likeGlob("__", "\xc3A") and likeGlob("_A", "\xc3A") and !likeGlob("_", "\xc3A"));
    try std.testing.expect(likeGlob("___", "\xe2\x82A") and !likeGlob("_", "\xe2\x82\xac\xac"));
}

test "regression: LIKE wildcards stay wildcards against a `%` or `_` in the value" {
    try std.testing.expect(likeGlob("_%", "a%b"));
    try std.testing.expect(likeGlob("a%_b", "a%b"));
    try std.testing.expect(likeGlob("%%", "%") and likeGlob("%_", "%") and likeGlob("_", "%"));
    try std.testing.expect(likeGlob("a_%", "a_") and likeGlob("%_%", "_") and !likeGlob("__", "_"));
    try std.testing.expect(likeGlob("x%y%z", "x%%y__z") and !likeGlob("x%y%z", "x%%y__"));
    try std.testing.expect(likeGlob("é%_", "é%é") and likeGlob("é%__", "é%é") and !likeGlob("é%___", "é%é"));
}
