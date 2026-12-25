//! Expression AST.
//!
//! Tagged-union shape — small enough that the evaluator can recurse
//! through it directly without a comptime VM. First-slice surface:
//!
//!   expr  := literal | col_ref | (expr op expr) | (expr)
//!   op    := + | - | * | /
//!
//! Plus an `Alias` shell at the top level so `SELECT expr AS name`
//! survives parse → eval → encode without a separate alias map.
//! Strings, booleans, NULL, and function calls are not supported in
//! this slice — they land in C2 follow-ups.
//!
//! Type system (resolved at parse time):
//!   - INT32 / INT64 / FLOAT / DOUBLE column refs are accepted in
//!     arithmetic. BYTE_ARRAY / BOOLEAN are not.
//!   - Promotion: any-int op any-int → i64, anything-with-float → f64.
//!   - Result types of computed columns: INT64 or DOUBLE only.
//!
//! Compared to filter/ast.zig: this one doesn't need a `negate()`
//! method (no boolean composition) but does need `result_type` so the
//! caller can synthesize a schema element for the output column.

const std = @import("std");
const schema = @import("../schema.zig");
const types = @import("../types.zig");
const filter_ast = @import("../filter/ast.zig");
const regex = @import("regex.zig");
const calendar = @import("calendar.zig");
const program = @import("program.zig");
const program_check = @import("program_check.zig");

/// Where a bound tree node sits in the flat program built beside the tree at bind (`program.zig`): the program and the
/// node the tree node was interned into. Null on a node built without one (a test's, a rewrite's). Every plan-time
/// question a program answers is answered the tree's way when this is null, so a node without one is never wrong, only
/// unmigrated.
pub const Ref = struct {
    program: *const program.Program,
    node: u32,
};

/// Binary operators. Numeric ops (`add`/`sub`/`mul`/`div`/`mod`/`intdiv`) work on
/// `i64` or `f64`; `concat` works on `str` and is the SQL `||`
/// operator. `div` is always a DOUBLE division, as DuckDB's `/`. `mod` is the remainder, with the sign of the dividend
/// (an integer, a DECIMAL exactly, a DOUBLE as C's fmod); `intdiv` is `//`: integers divide truncating toward zero, and
/// anything else divides as `/` does, but a zero divisor is an error. A zero divisor is an error for both on integers
/// and DECIMALs, and so is the minimum of a signed integer type divided by -1.
pub const Op = enum {
    add,
    sub,
    mul,
    div,
    mod,
    intdiv,
    concat,
    /// `-x` of a DOUBLE: the right operand with its sign bit flipped, a zero or a NaN included (`0 - x` leaves a zero's
    /// sign, and `-0.0 - x` a NaN's). The left operand is a placeholder. Negating an integer or a DECIMAL stays `0 - x`.
    neg,

    pub fn text(op: Op) []const u8 {
        return switch (op) {
            .add => "+",
            .sub, .neg => "-",
            .mul => "*",
            .div => "/",
            .intdiv => "//",
            .mod => "%",
            .concat => "||",
        };
    }
};

/// The value type an expression evaluates to. Three lanes — i64, f64,
/// str — keep the kernel matrix tractable. Numeric promotion happens
/// at column-ref load time (i32 → i64, f32 → f64); strings stay as
/// strings and don't mix with numerics.
pub const Type = enum {
    i64,
    f64,
    str,
    /// Exact DECIMAL: unscaled i128 values; precision and scale ride on the node (`Expr.decSpec`).
    dec,

    /// Result type of `lhs op rhs`. Strings can only combine with
    /// strings (concat); any cross-lane mix returns null and the
    /// caller must surface a TypeMismatch error.
    pub fn promote(a: Type, b: Type) ?Type {
        if (a == .str or b == .str) {
            if (a == .str and b == .str) return .str;
            return null;
        }
        // As in SQL engines, a DOUBLE operand makes the result DOUBLE; otherwise an exact operand keeps it exact.
        if (a == .f64 or b == .f64) return .f64;
        if (a == .dec or b == .dec) return .dec;
        return .i64;
    }

    /// Map back to Parquet physical type for output schema synthesis.
    pub fn toParquet(self: Type) schema.Type {
        return switch (self) {
            .i64 => .INT64,
            .f64 => .DOUBLE,
            .str => .BYTE_ARRAY,
            // The width follows the precision; `Dec.physical` picks it.
            .dec => .FIXED_LEN_BYTE_ARRAY,
        };
    }
};

/// A DECIMAL(precision, scale) type. Result types follow the rules DuckDB and Trino (Athena) share, which also give
/// Spark's scales: `+`/`-` take the larger scale and one more integer digit, `*` adds scales and precisions, both
/// capped at 38 digits; `/` leaves exact arithmetic (DOUBLE, as DuckDB does). Values are checked against the result
/// precision, so an overflow is an error, never a wrapped or rounded answer.
pub const Dec = struct {
    precision: u8,
    scale: u8,

    pub const max_precision: u8 = 38;

    pub const Error = error{
        /// A product's scale would pass 38 digits, which no DECIMAL can hold.
        DecimalScaleTooLarge,
    };

    pub fn valid(precision: i64, scale: i64) bool {
        return precision >= 1 and precision <= max_precision and scale >= 0 and scale <= precision;
    }

    /// An integer as the DECIMAL it widens to: INTEGER-sized values to DECIMAL(10,0), BIGINT to DECIMAL(19,0).
    pub fn ofInt(digits: u8) Dec {
        return .{ .precision = digits, .scale = 0 };
    }

    fn intDigits(self: Dec) u8 {
        return self.precision - self.scale;
    }

    pub fn addSub(a: Dec, b: Dec) Dec {
        const scale = @max(a.scale, b.scale);
        const int_digits = @max(a.intDigits(), b.intDigits());
        return .{ .precision = @min(max_precision, int_digits + scale + 1), .scale = scale };
    }

    /// The type of a remainder, as DuckDB gives it: the larger scale and the larger count of integer digits, no digit
    /// for a carry. Null where that needs more than 38 digits: DuckDB then takes both to DOUBLE.
    pub fn mod(a: Dec, b: Dec) ?Dec {
        const scale = @max(a.scale, b.scale);
        const precision = @as(u16, @max(a.intDigits(), b.intDigits())) + scale;
        if (precision > max_precision) return null;
        return .{ .precision = @intCast(@max(precision, 1)), .scale = scale };
    }

    pub fn mul(a: Dec, b: Dec) Error!Dec {
        const scale = @as(u16, a.scale) + b.scale;
        if (scale > max_precision) return error.DecimalScaleTooLarge;
        const precision: u16 = @min(max_precision, @as(u16, a.precision) + b.precision);
        return .{ .precision = @intCast(@max(precision, scale)), .scale = @intCast(scale) };
    }

    /// The type values of both fit, for coalesce: every integer digit either has, at the larger scale.
    pub fn common(a: Dec, b: Dec) Dec {
        const scale = @max(a.scale, b.scale);
        return .{ .precision = @min(max_precision, @max(a.intDigits(), b.intDigits()) + scale), .scale = scale };
    }

    /// sum() of this type: DECIMAL(38, s), as DuckDB and Trino give it.
    pub fn sum(self: Dec) Dec {
        return .{ .precision = max_precision, .scale = self.scale };
    }

    /// avg() of this type: DECIMAL(q, s + q - p) with q = min(38, p + 4), so up to 4 more fractional digits and never
    /// fewer integer digits, which keeps every mean of the column's values inside the type. The exact mean is rounded
    /// once to that scale, half away from zero, wherever it is read.
    pub fn avg(self: Dec) Dec {
        const p = @min(max_precision, self.precision + 4);
        return .{ .precision = p, .scale = self.scale + (p - self.precision) };
    }

    /// 10^precision, the first magnitude a value of this type cannot hold.
    pub fn bound(self: Dec) i128 {
        return pow10(self.precision);
    }

    /// The narrowest physical type the parquet spec allows for this precision: INT32 to 9 digits, INT64 to 18, and
    /// past that a 16-byte FIXED_LEN_BYTE_ARRAY (38 digits need 16 bytes).
    pub fn physical(self: Dec) schema.Type {
        if (self.precision <= 9) return .INT32;
        if (self.precision <= 18) return .INT64;
        return .FIXED_LEN_BYTE_ARRAY;
    }
};

/// 10^n for n in 0..38, exactly.
pub fn pow10(n: u8) i128 {
    std.debug.assert(n <= Dec.max_precision);
    return pow10_table[n];
}

/// 10^n as the doubles DuckDB multiplies and divides by (`NumericHelper::DOUBLE_POWERS_OF_TEN`), parsed, not computed.
/// Exact to 10^22.
pub const double_powers_of_ten = [_]f64{
    1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,  1e8,  1e9,  1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19,
    1e20, 1e21, 1e22, 1e23, 1e24, 1e25, 1e26, 1e27, 1e28, 1e29, 1e30, 1e31, 1e32, 1e33, 1e34, 1e35, 1e36, 1e37, 1e38,
};

/// The double nearest `sum / 10^scale`, ties to even: DuckDB's cast of a DECIMAL to DOUBLE, which is exact to the last
/// bit (0 of 240000 probed casts differ). A quotient of at least 55 bits is cut at 53, the rest deciding the rounding
/// with the remainder as a sticky bit; a 113-bit quotient would lose a tie plus a digit 19 places below the point.
pub fn decimalToDouble(sum: i192, scale: u8) f64 {
    if (sum == 0) return 0;
    // Two doubles held exactly (a value to 2^53, a power of ten to 10^22) divide with one rounding, to the nearest.
    if (scale <= 22 and sum >= -(1 << 53) and sum <= (1 << 53)) {
        return @as(f64, @floatFromInt(@as(i64, @intCast(sum)))) / double_powers_of_ten[scale];
    }
    const n: u256 = @abs(sum);
    const d: u256 = @intCast(pow10(scale));
    const n_bits: i32 = 256 - @clz(n);
    const d_bits: i32 = 256 - @clz(d);
    const shift: u8 = @intCast(@max(0, 55 + d_bits - n_bits));
    const scaled = n << shift;
    const q = scaled / d;
    const sticky = scaled % d != 0;
    const drop: u8 = @intCast(256 - @clz(q) - 53);
    const dropped = q & ((@as(u256, 1) << drop) - 1);
    const half = @as(u256, 1) << (drop - 1);
    var m: u256 = q >> drop;
    if (dropped > half or (dropped == half and (sticky or m & 1 == 1))) m += 1;
    const magnitude = std.math.ldexp(@as(f64, @floatFromInt(@as(u64, @intCast(m)))), @as(i32, drop) - @as(i32, shift));
    return if (sum < 0) -magnitude else magnitude;
}

/// `(long double)sum / (long double)count` rounded to a double, as x87 computes DuckDB's AVG over an integer wider than 16
/// bits (a window frame's): the quotient rounds to a 64-bit significand, ties to even, and the store rounds it again to
/// the double's 53 bits. In integers, so every target gives x86_64's bits: Zig's software f80 divide, used off x86,
/// misrounds a quotient's last bit when the numerator's significand is odd and at least the divisor's, and one bit flips
/// a double that x87 leaves on a tie. `count` is positive, so every value is normal and no step under- or overflows.
pub fn longDoubleMean(sum: i128, count: u64) f64 {
    std.debug.assert(count > 0);
    if (sum == 0) return 0;
    const num = Extended.nearest(@abs(sum), 0);
    const div = Extended.nearest(count, 0);
    // The two 64-bit significands divide to 64 bits and a remainder: the numerator shifted 63 places when it is at
    // least the divisor (a quotient in [1, 2)), else 64, puts the quotient's top bit at 63.
    const shift: u7 = if (num.m >= div.m) 63 else 64;
    const wide_num = @as(u128, num.m) << shift;
    var q: Extended = .{ .m = @intCast(wide_num / div.m), .e = num.e - div.e - @as(i32, shift) };
    q.roundUp(2 * (wide_num % div.m), div.m);
    // To 53 bits, ties to even, as an x87 store of the 64-bit quotient to a double.
    var m53 = q.m >> 11;
    const low = q.m & 0x7ff;
    if (low > 0x400 or (low == 0x400 and m53 & 1 == 1)) m53 += 1;
    const magnitude = std.math.ldexp(@as(f64, @floatFromInt(m53)), q.e + 11);
    return if (sum < 0) -magnitude else magnitude;
}

/// A positive x87 extended value `m * 2^e` whose 64-bit significand `m` has its top bit set.
const Extended = struct {
    m: u64,
    e: i32,

    /// `x * 2^e` rounded to 64 significant bits, ties to even.
    fn nearest(x: u128, e: i32) Extended {
        const top: u7 = @intCast(127 - @clz(x));
        if (top < 64) return .{ .m = @intCast(x << (63 - top)), .e = e - (63 - top) };
        const drop: u7 = top - 63;
        var r: Extended = .{ .m = @intCast(x >> drop), .e = e + drop };
        const rest = x & ((@as(u128, 1) << drop) - 1);
        r.roundUp(2 * rest, @as(u128, 1) << drop);
        return r;
    }

    /// Round up, ties to even, when the discarded part is past half a unit: `twice_rest / unit` is twice that part.
    fn roundUp(self: *Extended, twice_rest: u128, unit: u128) void {
        if (twice_rest < unit or (twice_rest == unit and self.m & 1 == 0)) return;
        self.m, const carry = @addWithOverflow(self.m, 1);
        if (carry == 1) {
            self.m = 1 << 63;
            self.e += 1;
        }
    }
};

/// `round(x, digits)` of a double as DuckDB computes it: round the exact value half away from zero, so a double just
/// under a halfway (0.015, 2.675) rounds down. The scaled product `x * 10^digits` is itself rounded, and only at an
/// exact halfway can that hide the side the true product is on; there the fused product's error says which side
/// (`10^digits` is exact up to 22). A non-finite input stays as it is, and so does a finite one whose scaling
/// overflows to a non-finite value for positive digits; for negative digits that overflow is 0.
pub fn roundDouble(x: f64, digits: i32) f64 {
    if (!std.math.isFinite(x)) return x;
    if (digits < 0) {
        // Negated as a double: `-digits` in i32 overflows at the minimum, which the parser admits.
        const m = std.math.pow(f64, 10, -@as(f64, @floatFromInt(digits)));
        const r = @round(x / m) * m;
        return if (std.math.isFinite(r)) r else 0;
    }
    const m = std.math.pow(f64, 10, @floatFromInt(digits));
    const t = x * m;
    var scaled = @round(t);
    if (digits <= 22 and @abs(t - @trunc(t)) == 0.5) {
        const err = @mulAdd(f64, x, m, -t); // the exact product is t + err
        if (err != 0 and (err > 0) != (t > 0)) scaled = @trunc(t);
    }
    const r = scaled / m;
    return if (std.math.isFinite(r)) r else x;
}

/// `round(v, digits)` of an exact decimal at `scale`, half away from zero, as the unscaled value of the type DuckDB
/// gives the result: scale `digits` when that is fewer than `scale` (0 when negative), else `v` itself.
pub fn roundDecimal(v: i128, scale: u8, digits: i32) error{DecimalOverflow}!i128 {
    if (digits >= scale) return v;
    // In i64: `scale - digits` overflows i32 for the digit counts near the minimum, which the parser admits.
    const drop: i64 = @as(i64, scale) - digits;
    // A divisor past 10^38 is past twice any value a DECIMAL holds: everything rounds to zero.
    if (drop > Dec.max_precision) return 0;
    const divisor = pow10(@intCast(drop));
    var q = @divTrunc(v, divisor);
    if (@as(u128, @abs(@rem(v, divisor))) * 2 >= @as(u128, @intCast(divisor))) q += if (v < 0) -1 else 1;
    if (digits >= 0) return q;
    return std.math.mul(i128, q, pow10(@intCast(-digits))) catch error.DecimalOverflow;
}

/// The DECIMAL type DuckDB 2.0 gives `round(x, digits)` of a DECIMAL `d`: the same precision at the digits' scale (none
/// below the point for a negative count), one digit wider for a whole number rounded to tens and up (to 38), and `d`
/// itself where rounding changes nothing.
pub fn roundedDec(d: Dec, digits: i32) Dec {
    if (digits >= d.scale) return d;
    return .{
        .precision = if (d.scale == 0) @min(Dec.max_precision, d.precision + 1) else d.precision,
        .scale = @intCast(@max(0, digits)),
    };
}

const pow10_table: [Dec.max_precision + 1]i128 = blk: {
    var t: [Dec.max_precision + 1]i128 = undefined;
    t[0] = 1;
    for (1..t.len) |i| t[i] = t[i - 1] * 10;
    break :blk t;
};

pub const Literal = union(enum) {
    i64: i64,
    /// An integer literal outside i64 range (e.g. `9223372036854775808` in `HAVING sum(a) > ...`), traveling on the
    /// 128-bit lane with `isInt128() == true`.
    i128: i128,
    f64: f64,
    str: []const u8,
    /// A numeric literal with a decimal point (`0.05`): exact, as SQL types it. `f` is its correctly rounded double,
    /// for when it meets a DOUBLE operand.
    dec: DecLit,
    /// `TRUE` / `FALSE`: a BOOLEAN, whose lane holds 0 and 1 like any integer's.
    bool_: bool,
    /// The NULL literal, typed as DuckDB types a bare one: INTEGER. No row has a value.
    null_,

    pub fn typeOf(self: Literal) Type {
        return switch (self) {
            .i64, .bool_, .null_ => .i64,
            .f64 => .f64,
            .str => .str,
            .dec, .i128 => .dec,
        };
    }
};

pub const DecLit = struct {
    unscaled: i128,
    spec: Dec,
    f: f64,
};

/// Column reference — resolved at parse time. `col_idx` indexes into
/// the source file's leaf columns; `physical_type` is the on-disk
/// Parquet type so the evaluator knows how to coerce the decoded
/// values into one of `Type`'s two slots.
pub const ColRef = struct {
    col_idx: usize,
    physical_type: schema.Type,
    /// Promoted type (INT32/INT64 → .i64, FLOAT/DOUBLE → .f64).
    /// Cached at parse time so eval doesn't have to recompute.
    expr_type: Type,
    /// INT64-physical column annotated UNSIGNED (UINT_64 / INTEGER{64,unsigned}).
    /// The i64 lane holds the raw 64 bits; the aggregate fold reinterprets them
    /// as u64 so sum/min/max are correct (a signed read makes 2^64-1 read -1).
    /// ≤32-bit unsigned ints don't need this — they zero-extend at decode.
    unsigned_64: bool = false,
    /// INT32-physical column annotated UNSIGNED at <=32 bits. Decoders that keep such a column in the i32 lane
    /// store its raw bits, so widening must zero-extend rather than sign-extend.
    unsigned_32: bool = false,
    /// The column's DECIMAL type when `expr_type == .dec` (null for INT96 and INT128).
    dec: ?Dec = null,
    /// The SQL integer width of this column when it is an integer (i8..i128, u8..u64).
    int_type: ?IntType = null,
    /// The column can hold NULL (a definition level above zero). Unknown is assumed nullable.
    nullable: bool = true,
    /// A DATE, TIME or TIMESTAMP column: the unit its integers count.
    temporal: ?Temporal = null,
    /// The TIMESTAMP is UTC-adjusted (TIMESTAMP WITH TIME ZONE): the same integers, another SQL type.
    utc: bool = false,
    /// What a `.str` column holds: UTF-8 text, unannotated BLOB, UUID (FLBA(16)), or unannotated FLBA(n).
    bytes: BytesKind = .text,
    /// Byte width when `bytes == .fixed` (`FIXED_LEN_BYTE_ARRAY(n)`).
    fixed_len: ?i32 = null,
    /// A join's build column whose value another column's determines (`Fetch`): as a GROUP BY key it is dropped
    /// when that column is a key too, and its value fetched once per group.
    fetch: ?*const Fetch = null,
};

/// How a build column's value follows from another column's (`base`, a leaf of the probe's schema): the join's key
/// (its build's keys are unique) is looked up and the column read at that build row (`join/lookup.zig`).
/// A deferred payload retains the row locator until the result cut.
pub const Fetch = struct {
    base: usize,
    ctx: *const anyopaque,
    payload: usize,
    /// The column's value at the build row whose key is `key`; null when no build row has it (a LEFT JOIN's miss).
    /// The source's charged allocator, for page decode and batch scratch.
    scratch: ?std.mem.Allocator = null,
    /// Fetch retained keys together so each selected source page decodes once.
    batch: ?*const fn (ctx: *const anyopaque, payload: usize, keys: []const ?i64, scratch: std.mem.Allocator) anyerror![]?FetchValue = null,
    value: *const fn (ctx: *const anyopaque, payload: usize, key: i64, scratch: std.mem.Allocator) anyerror!?FetchValue,
};

/// A fetched value, by its lane: an integer (DECIMAL unscaled, a time in its unit, UINT64 as its bits), a DOUBLE, or
/// bytes borrowed from the build or the supplied scratch.
pub const FetchValue = union(enum) { int: i64, float: f64, bytes: []const u8 };

pub const BinOp = struct {
    op: Op,
    left: *Expr,
    right: *Expr,
    /// Result type — `Type.promote(left.typeOf(), right.typeOf())`.
    /// Cached at parse time.
    result_type: Type,
    /// Cached because the parser checks it on every node it builds; a recursive walk would be O(nodes) per check.
    depth: u32,
    /// The result's DECIMAL type when `result_type == .dec`.
    dec: ?Dec = null,
    /// The SQL integer type of a `mod` or `intdiv` result, where the binder proves it: the type their minimum divided by
    /// -1 overflows in.
    int: ?IntType = null,
    /// What a `.str` concat result holds: BLOB if either operand is BLOB.
    bytes: BytesKind = .text,
    /// This node in the query's program, set once the whole query is bound.
    ref: ?*const Ref = null,
};

/// Built-in scalar functions. The first slice ships only `coalesce`
/// (replace nulls with a default). Add cases here as functions land:
/// `abs`, `length`, `lower`, `upper`, etc. The parser routes `IDENT(...)`
/// to whichever Func tag matches the name (case-insensitive).
pub const Func = enum {
    coalesce,
    /// A string's length in bytes, as DuckDB's `strlen`; NULL for NULL.
    strlen,
    /// `make_date(days)`: the DATE `days` after 1970-01-01, as DuckDB's one-argument form (an INTEGER argument).
    make_date,
    /// The TIMESTAMP `us` microseconds after the epoch, as DuckDB's one-argument `make_timestamp`. No query names it: a
    /// constant `TIMESTAMP '..'` or `CAST('..' AS TIMESTAMP)` binds to it over the literal, so it is always in range.
    make_timestamp,
    /// `epoch_ms(ms)`: the TIMESTAMP `ms` milliseconds after the epoch, held in microseconds as DuckDB holds it.
    epoch_ms,
    /// `epoch(t)`, which `date_part('epoch', t)` and `EXTRACT(epoch FROM t)` are: the seconds since the epoch of a DATE or
    /// TIMESTAMP, a DOUBLE; NULL for an infinite time.
    epoch,
    /// `epoch_ms(t)`, `epoch_us(t)` and `epoch_ns(t)` of a DATE or TIMESTAMP: the count since the epoch in that unit, a
    /// BIGINT (milliseconds rounded half away from zero); NULL for an infinite time. (`epoch_ms` of an integer is
    /// `epoch_ms` above, the TIMESTAMP.)
    to_epoch_ms,
    to_epoch_us,
    to_epoch_ns,
    widen_timestamp_ns,
    store_timestamp_ns,
    /// `date_trunc('part', t)`: `t` floored to the part, a TIMESTAMP in microseconds (a DATE argument too, as DuckDB).
    date_trunc,
    /// `date_part('part', t)`, which `EXTRACT(part FROM t)` is: the part's BIGINT value.
    date_part,
    /// `regexp_replace(s, 'pattern', 'replacement'[, 'options'])`, in RE2's dialect as DuckDB's (`regex.zig`).
    regexp_replace,
    /// `CAST(s AS VARCHAR)` (or TEXT, STRING) of a string: the same values, typed as text wherever they leave.
    cast_text,
    /// `decode(b)`: a BLOB validated as UTF-8 and typed VARCHAR; invalid UTF-8 is `DecodeInvalidUtf8`.
    decode,
    /// `abs(x)` of a number, in the argument's own type: an integer whose magnitude its column's SQL type cannot hold
    /// (`abs(-2147483648)` of an INTEGER) is an overflow error, as DuckDB's.
    abs,
    // The string functions below count and cut text in characters (UTF-8 code points), as DuckDB's do; their arguments
    // after the first are constants. A string in, a string out, except `length`.
    /// `length(s)`: the number of characters (BIGINT); NULL for NULL.
    length,
    /// `substring(s, start[, len])` (also `substr`): 1-based `start` (negative counts from the end), a negative `len`
    /// takes the characters before `start`.
    substring,
    /// `left(s, n)` / `right(s, n)`: the first / last `n` characters; a negative `n` drops that many from the other end.
    left,
    right,
    /// `upper(s)` / `lower(s)`: DuckDB's case mapping, one code point to one (`case_map.zig`).
    upper,
    lower,
    /// `trim(s)`, `ltrim(s)`, `rtrim(s)`: Unicode's space separators removed from both ends, the start, the end.
    trim,
    ltrim,
    rtrim,
    /// `replace(s, from, to)`: every non-overlapping `from`, left to right (an empty `from` changes nothing).
    replace,
    /// `lpad(s, n, pad)` / `rpad(s, n, pad)`: `s` cut or padded with `pad` to `n` characters.
    lpad,
    rpad,
    /// `split_part(s, sep, n)`: the `n`th field of `s` split by the constant `sep` (1-based; a negative `n` counts from the
    /// end; an empty `sep` splits into characters); empty where there is none.
    split_part,
    /// `strftime(t, format)`: a DATE or TIMESTAMP as text by a constant format of DuckDB's specifiers; NULL for NULL.
    strftime,
    /// `date_diff(part, start, end)` (also `datediff`): the number of `part` boundaries between two dates or timestamps (a
    /// BIGINT, negative when `end` is before `start`); NULL where either is NULL or infinite.
    date_diff,
    /// `regexp_extract(s, pattern [, group [, options]])`: the text of one group of the first match, empty where there is
    /// none. The pattern, group and options are constants.
    regexp_extract,
    /// `CAST(x AS TINYINT | SMALLINT | INTEGER | BIGINT | DOUBLE | DECIMAL(p, s))`, one arm per target (a
    /// DECIMAL's precision and scale are the two literal arguments after the value). The integer ones round a DECIMAL
    /// half away from zero and a DOUBLE half to even; one that does not fit is a `ConversionOutOfRange`.
    cast_i8,
    cast_i16,
    cast_i32,
    cast_i64,
    cast_double,
    cast_dec,
    /// `CAST(t AS DATE)` of a TIMESTAMP (the day it falls in, before 1970 included) and `CAST(x AS TIMESTAMP)` of a DATE or
    /// another TIMESTAMP unit (microseconds). Both read the unit the argument counts in; a UTC-adjusted argument is
    /// refused, as its cast depends on a session time zone zpq does not have.
    cast_date,
    cast_timestamp,
    cast_bool,
    /// `floor(x)`, `ceil(x)` / `ceiling(x)`: a DECIMAL(p, s) gives DECIMAL(p, 0), an integer or a DOUBLE a DOUBLE.
    floor,
    ceil,
    /// `sqrt(x)`: a DOUBLE; a negative argument is NaN, as in DuckDB.
    sqrt,
    /// `round(x [, digits])`: digits a constant; a DECIMAL as the post-aggregate stage rounds it, a DOUBLE half away.
    round,
    /// `least(a, b, ...)`, `greatest(a, b, ...)`: the smallest or largest of the non-NULL arguments (NULL where all
    /// are), numbers only; NaN is above every number.
    least,
    greatest,
    /// A DOUBLE function of one or two numbers, which `Call.math` names (`cbrt`, `atan2`, ...). Integers and DECIMALs
    /// convert to DOUBLE first, as DuckDB's overloads do; the result is a DOUBLE, NaN or infinite where the C library's is.
    math,
    /// `sign(x)`: -1, 0 or 1 as DuckDB's TINYINT, 0 for NaN and the zeros.
    sign,
    /// `trunc(x)`: toward zero. A DOUBLE gives a DOUBLE, a DECIMAL(p, s) DECIMAL(p, 0), an integer itself.
    trunc,
    /// `starts_with(s, 'x')`, `ends_with`, `contains` (and `prefix`, `suffix`), which `Call.str_test` names: a BOOLEAN of
    /// a text against a constant text; NULL for NULL.
    str_test,
    /// `regexp_matches(s, 'pattern' [, 'options'])`: whether the pattern matches anywhere in the text, a BOOLEAN.
    regexp_matches,
    /// `dayname(t)` and `monthname(t)` (`Call.part` is `dow` or `month`): the English name of a DATE's or TIMESTAMP's day of
    /// the week or month; NULL for an infinite time.
    date_name,
    /// `last_day(t)`: the last day of the month of a DATE or TIMESTAMP, a DATE; NULL for an infinite time, an error past
    /// DuckDB's last DATE.
    last_day,
    /// `strpos(s, 'x')` / `instr`: the 1-based character position of the first `x` in `s`, 0 where there is none, a BIGINT.
    strpos,
    /// `concat_ws('sep', a, b, ...)`: the non-NULL texts joined by the constant separator; empty where all are NULL.
    concat_ws,
    /// `ascii(s)`: the code point of the first character, an INTEGER; 0 for the empty text.
    ascii,
    /// `chr(n)`: the one-character text of code point `n`. DuckDB's takes an INTEGER, so a BIGINT is refused here as there.
    chr,
    /// `repeat(s, n)`: `s` `n` times, empty for an `n` that is not positive; `n` is a constant.
    repeat,

    /// The type that this function casts to, null if it does something else.
    pub fn castTarget(func: Func) ?[]const u8 {
        return switch (func) {
            .cast_date => "DATE",
            .cast_timestamp => "TIMESTAMP",
            .cast_bool => "BOOLEAN",
            .cast_text => "VARCHAR",
            .cast_i8 => "TINYINT",
            .cast_i16 => "SMALLINT",
            .cast_i32 => "INTEGER",
            .cast_i64 => "BIGINT",
            .cast_double => "DOUBLE",
            .cast_dec => "DECIMAL",
            else => null,
        };
    }
};

/// The string tests `Func.str_test` stands for.
pub const StrTest = enum {
    starts_with,
    ends_with,
    contains,

    pub fn parse(name: []const u8) ?StrTest {
        const table = [_]struct { name: []const u8, test_: StrTest }{
            .{ .name = "starts_with", .test_ = .starts_with },
            .{ .name = "prefix", .test_ = .starts_with },
            .{ .name = "ends_with", .test_ = .ends_with },
            .{ .name = "suffix", .test_ = .ends_with },
            .{ .name = "contains", .test_ = .contains },
        };
        for (table) |t| if (std.ascii.eqlIgnoreCase(name, t.name)) return t.test_;
        return null;
    }

    pub fn holds(self: StrTest, text: []const u8, needle: []const u8) bool {
        return switch (self) {
            .starts_with => std.mem.startsWith(u8, text, needle),
            .ends_with => std.mem.endsWith(u8, text, needle),
            .contains => std.mem.indexOf(u8, text, needle) != null,
        };
    }
};

/// The DOUBLE functions `Func.math` stands for: the ones whose C-library results DuckDB 2.0.0's agree with on millions of
/// fuzzed inputs. `ln`, `log2`, `log10`, `exp`, `sin`, `cos`, `tan` and `pow` are not here: DuckDB's differ from a current
/// C library's in the last digit for a few percent of inputs (and in the sign of a NaN), and `pow(-8, 27)` is twice what
/// it should be, so they are refused as unknown functions.
pub const MathFn = enum {
    cbrt,
    asin,
    acos,
    atan,
    sinh,
    cosh,
    tanh,
    degrees,
    radians,
    atan2,

    pub fn arity(self: MathFn) usize {
        return switch (self) {
            .atan2 => 2,
            else => 1,
        };
    }

    pub fn parse(name: []const u8) ?MathFn {
        var buf: [8]u8 = undefined;
        if (name.len > buf.len) return null;
        return std.meta.stringToEnum(MathFn, std.ascii.lowerString(&buf, name));
    }
};

/// What an integer value stands for in time, so the date/time functions read it in its unit. Output keeps printing
/// the stored integer, as it does for a DATE or TIMESTAMP column.
pub const Temporal = enum {
    date,
    ts_ms,
    ts_us,
    ts_ns,
    /// A TIME: a count since midnight, of no day. No date function takes one.
    time_ms,
    time_us,
    time_ns,

    pub fn isTimeOfDay(self: Temporal) bool {
        return switch (self) {
            .date, .ts_ms, .ts_us, .ts_ns => false,
            .time_ms, .time_us, .time_ns => true,
        };
    }

    /// The finer of two TIME units, so widening the coarser one to it is exact.
    pub fn finerTime(a: Temporal, b: Temporal) Temporal {
        if (a == .time_ns or b == .time_ns) return .time_ns;
        if (a == .time_us or b == .time_us) return .time_us;
        return .time_ms;
    }
};

/// The arguments of a call that a function doesn't take, as far as they lead to something better to write.
pub const Unfit = struct {
    n: usize = 0,
    interval: bool = false,
    uuid: bool = false,
    string: bool = false,
    /// Whether the query writes the first one, or a later one, as a text.
    first_text: bool = false,
    later_text: bool = false,

    pub fn add(a: *Unfit, is: Comparand, constant_text: bool) void {
        if (is == .interval) a.interval = true;
        if (is == .uuid) a.uuid = true;
        if (is == .string) a.string = true;
        if (constant_text and a.n == 0) a.first_text = true;
        if (constant_text and a.n > 0) a.later_text = true;
        a.n += 1;
    }

    /// What to write instead. Empty if nobody knows.
    pub fn hint(a: Unfit, func: Func) []const u8 {
        const untyped = "a constant time is typed: write DATE '2024-01-01' or\n" ++
            "  TIMESTAMP '2024-01-01 10:00:00', not the bare text";
        if (a.interval) return Comparand.interval_hint;
        if (a.uuid) return switch (func) {
            .coalesce, .least, .greatest => "UUID does not mix with another type; use CAST(u AS VARCHAR)",
            else => "does not take UUID; use CAST(u AS VARCHAR)",
        };
        return switch (func) {
            .cast_date, .cast_timestamp => if (a.n == 1 and a.first_text)
                "the text is not a valid date or timestamp (YYYY-MM-DD [HH:MM:SS])"
            else
                "only a DATE, a TIMESTAMP or a constant text casts to DATE or TIMESTAMP",
            // A VARCHAR casts to these, so it's a BLOB.
            .cast_i8, .cast_i16, .cast_i32, .cast_i64, .cast_double => if (a.string)
                "the file doesn't mark these bytes as text: use CAST(decode(x) AS INTEGER)"
            else
                "",
            // The part comes first and the times after it; the other functions take the time first.
            .date_diff, .date_trunc, .date_part => if (a.later_text) untyped else "",
            .strftime, .epoch, .epoch_ms, .to_epoch_ms, .to_epoch_us, .to_epoch_ns, .date_name, .last_day => if (a.first_text) untyped else "",
            else => "",
        };
    }
};

/// What a value is to a comparison. Numbers compare with numbers, text with text, and a date or time only with one of
/// its own type and unit: zpq converts neither, and DuckDB refuses a number beside it.
pub const Comparand = enum {
    /// An integer or DECIMAL.
    exact,
    /// An AVG of DECIMALs: a DECIMAL that compares with another exactly, but a DOUBLE beside a FLOAT, as DuckDB's is.
    mean,
    float,
    double,
    boolean,
    string,
    uuid,
    interval,
    date,
    ts_ms,
    ts_us,
    ts_ns,
    time_ms,
    time_us,
    time_ns,

    /// What to write where a date or time met a number.
    pub const hint = "compare a DATE or TIMESTAMP with one of its own type (`ts > TIMESTAMP '2024-01-31 12:00:00'`)\n" ++
        "  and a TIME with its text (`t > '12:00:00'`); epoch_us(ts) is a TIMESTAMP as a number";

    pub const interval_hint = "INTERVAL values can only be selected, counted, or checked for NULL";

    const date_hint = "a DATE takes only - DATE (whole days) and + or - an integer; a\n" ++
        "  TIMESTAMP takes no arithmetic: use date_diff, date_trunc or date_part";
    const time_hint = "a TIME takes no arithmetic; compare it with its text (`t > '12:00:00'`)";

    /// What to write instead of `l op r`, which have no such operator. Empty if nobody knows.
    pub fn arithmetic(op: Op, l: Comparand, r: Comparand) []const u8 {
        if (l == .interval or r == .interval) return interval_hint;
        if (op == .concat) return "|| joins text; cast the other side with CAST(x AS VARCHAR)";
        if (l.isTimeOfDay() or r.isTimeOfDay()) return time_hint;
        if (l.isTime() and r.isTime() and op == .sub) return if (l == .date or r == .date)
            "DuckDB gives an INTERVAL, which zpq does not compute; cast both to\n" ++
                "  DATE for whole days, or use date_diff('unit', start, end)"
        else
            "DuckDB gives an INTERVAL, which zpq does not compute; use\n" ++
                "  date_diff('unit', start, end)";
        return if (l.isTime() or r.isTime()) date_hint else "";
    }

    /// The same for `-x`.
    pub fn negation(x: Comparand) []const u8 {
        return if (x == .interval) interval_hint else if (x.isTimeOfDay()) time_hint else if (x.isTime()) date_hint else "";
    }

    pub fn ofMeaning(m: types.Meaning) Comparand {
        return switch (m) {
            .boolean => .boolean,
            .int, .decimal, .null_only => .exact,
            .float => |fl| switch (fl) {
                .f16, .f32 => .float,
                .f64 => .double,
            },
            .date => .date,
            .time => |cl| switch (cl.unit) {
                .millis => .time_ms,
                .micros => .time_us,
                .nanos => .time_ns,
            },
            .timestamp => |cl| switch (cl.unit) {
                .millis => .ts_ms,
                .micros => .ts_us,
                .nanos => .ts_ns,
            },
            .int96 => .ts_ns,
            .text, .json, .binary => .string,
            .uuid => .uuid,
            .interval => .interval,
        };
    }

    pub fn ofElement(e: *const schema.SchemaElement) Comparand {
        if (schema.isFloat16(e.*)) return .float;
        switch (e.type orelse return .exact) {
            .BOOLEAN => return .boolean,
            .FLOAT => return .float,
            .DOUBLE => return .double,
            .INT96 => return .ts_ns,
            .FIXED_LEN_BYTE_ARRAY => if (e.converted_type == .INTERVAL) return .interval,
            else => {},
        }
        return switch (e.effectiveLogicalType() orelse return .exact) {
            .UUID => .uuid,
            .DATE => .date,
            .TIME => |t| switch (t.unit) {
                .MILLIS => .time_ms,
                .MICROS => .time_us,
                .NANOS => .time_ns,
            },
            .TIMESTAMP => |t| switch (t.unit) {
                .MILLIS => .ts_ms,
                .MICROS => .ts_us,
                .NANOS => .ts_ns,
            },
            else => .exact,
        };
    }

    pub fn of(e: Expr) Comparand {
        if (e.isBoolean()) return .boolean;
        if (e.temporal()) |t| return switch (t) {
            inline else => |unit| @field(Comparand, @tagName(unit)),
        };
        if (e.float32() != .none or e.isFloat16()) return .float;
        return switch (e.typeOf()) {
            .str => switch (e.bytesKind()) {
                .uuid => .uuid,
                .interval => .interval,
                .text, .blob, .fixed => .string,
            },
            .f64 => .double,
            .i64, .dec => .exact,
        };
    }

    /// A DATE, TIMESTAMP or TIME.
    pub fn isTime(self: Comparand) bool {
        return switch (self) {
            .exact, .mean, .float, .double, .boolean, .string, .uuid, .interval => false,
            else => true,
        };
    }

    pub fn isTimeOfDay(self: Comparand) bool {
        return self == .time_ms or self == .time_us or self == .time_ns;
    }

    pub fn comparable(a: Comparand, b: Comparand) bool {
        if (a == .interval or b == .interval) return false;
        return a == b or !(a.isTime() or b.isTime() or a == .string or b == .string or a == .uuid or b == .uuid);
    }

    /// What to write in place of a comparison of two that aren't comparable, if there's something to say.
    pub fn instead(a: Comparand, b: Comparand) []const u8 {
        if (a == .interval or b == .interval) return interval_hint;
        if (a == .uuid or b == .uuid)
            return "a UUID compares only with another UUID or a UUID string literal (`u = '00000000-0000-0000-0000-000000000000'`), " ++
                "and for `=` and `<>` with a BLOB; with a text column, write `CAST(u AS VARCHAR) = s`";
        if (a.isTime() and b.isTime()) return if (a.isTimeOfDay() or b.isTimeOfDay())
            "a TIME compares only with another TIME or a time literal (`t > '12:00:00'`)"
        else
            "times compare only in one unit; cast both sides to DATE or both to TIMESTAMP";
        return if (a.isTime() or b.isTime()) hint else "";
    }

    /// Its SQL type, where that is one.
    pub fn name(self: Comparand) []const u8 {
        return switch (self) {
            .exact, .mean => "a number",
            .float => "FLOAT",
            .double => "DOUBLE",
            .boolean => "BOOLEAN",
            .string => "VARCHAR",
            .uuid => "UUID",
            .interval => "INTERVAL",
            .date => "DATE",
            .ts_ms => "TIMESTAMP_MS",
            .ts_us => "TIMESTAMP",
            .ts_ns => "TIMESTAMP_NS",
            .time_ms => "TIME (milliseconds)",
            .time_us => "TIME",
            .time_ns => "TIME (nanoseconds)",
        };
    }
};

/// The units of `date_diff`, by DuckDB's names (singular or plural): it counts the boundaries of the unit between two times.
pub const DiffPart = enum {
    year,
    quarter,
    month,
    week,
    day,
    hour,
    minute,
    second,
    millisecond,
    microsecond,
    decade,
    century,
    millennium,

    pub fn parse(name: []const u8) ?DiffPart {
        const plural = [_]struct { []const u8, DiffPart }{
            .{ "years", .year },               .{ "quarters", .quarter }, .{ "months", .month },
            .{ "weeks", .week },               .{ "days", .day },         .{ "hours", .hour },
            .{ "minutes", .minute },           .{ "seconds", .second },   .{ "milliseconds", .millisecond },
            .{ "microseconds", .microsecond }, .{ "decades", .decade },   .{ "centuries", .century },
            .{ "millennia", .millennium },
        };
        for (std.enums.values(DiffPart)) |p| if (std.ascii.eqlIgnoreCase(name, @tagName(p))) return p;
        for (plural) |p| if (std.ascii.eqlIgnoreCase(name, p[0])) return p[1];
        return null;
    }
};

/// The parts `date_trunc` and `date_part` take, by DuckDB's names (singular or plural). `date_trunc` takes the ones
/// up to `.year` except `.dow`, `.isodow` and `.doy`.
pub const DatePart = enum {
    nanosecond,
    microsecond,
    millisecond,
    second,
    minute,
    hour,
    day,
    week,
    month,
    quarter,
    year,
    dow,
    isodow,
    doy,

    pub fn parse(name: []const u8) ?DatePart {
        for (std.enums.values(DatePart)) |p| {
            const tag = @tagName(p);
            if (std.ascii.eqlIgnoreCase(name, tag)) return p;
            if (name.len == tag.len + 1 and (name[tag.len] | 0x20) == 's' and
                std.ascii.eqlIgnoreCase(name[0..tag.len], tag)) return p;
        }
        return null;
    }
};

/// What a `.str`-lane expression holds: UTF-8 text or raw/unannotated binary bytes (BLOB).
pub const BytesKind = enum {
    text,
    blob,
    uuid,
    fixed,
    interval,
};

pub const blob_elem: schema.SchemaElement = .{
    .type = .BYTE_ARRAY,
    .type_length = null,
    .repetition_type = .OPTIONAL,
    .name = "",
    .num_children = null,
    .scale = null,
    .precision = null,
    .field_id = null,
    .converted_type = null,
    .logical_type = null,
};

pub const Call = struct {
    func: Func,
    args: []const *Expr,
    /// Result type, resolved at parse time from the args' types.
    result_type: Type,
    depth: u32,
    /// The result's DECIMAL type when `result_type == .dec`.
    dec: ?Dec = null,
    /// What the result stands for in time (`Expr.temporal`).
    temporal: ?Temporal = null,
    /// A TIMESTAMP result is UTC-adjusted (`date_trunc` or `coalesce` of UTC-adjusted values).
    utc: bool = false,
    /// What a `.str` result holds (`Expr.bytesKind`).
    bytes: BytesKind = .text,
    /// Byte width when `bytes == .fixed` (`FIXED_LEN_BYTE_ARRAY(n)`).
    fixed_len: ?i32 = null,
    /// `date_trunc`/`date_part`'s part, resolved from the literal first argument.
    part: ?DatePart = null,
    /// `date_diff`'s unit.
    diff: ?DiffPart = null,
    /// `regexp_replace`'s pattern and replacement, compiled from its literal arguments; shared read-only by workers.
    replace: ?*const regex.Replace = null,
    /// `regexp_extract`'s pattern, group and options, compiled likewise.
    extract: ?*const regex.Extract = null,
    /// `strftime`'s format, compiled from its literal second argument.
    format: ?*const calendar.Format = null,
    /// The SQL integer type `abs` overflows at, or a cast's target: the type of the argument the i64 lane has lost.
    int: ?IntType = null,
    /// A `TRY_CAST`: a value that does not convert is NULL, not an error. On `make_date` or `make_timestamp`, the
    /// constant a `TRY_CAST` of text bound to was no date or timestamp, so the call is NULL in every row.
    lenient: bool = false,
    /// Which DOUBLE function a `math` call is.
    math: ?MathFn = null,
    /// Which test a `str_test` call is.
    str_test: ?StrTest = null,
    /// `regexp_matches`'s pattern and options, compiled from its literal arguments.
    match: ?*const regex.Match = null,
    /// This node in the query's program, set once the whole query is bound.
    ref: ?*const Ref = null,
};

/// Searched `CASE WHEN cond THEN value ... [ELSE value] END`: per row, the first WHEN whose condition is TRUE gives
/// the value (UNKNOWN is not TRUE), else ELSE, else NULL. A branch is evaluated only over the rows that select it,
/// so a fault in one no row takes (`1 / 0`) is no error. A null branch is SQL NULL.
pub const Case = struct {
    temporal: ?Temporal = null,
    utc: bool = false,
    bytes: BytesKind = .text,
    fixed_len: ?i32 = null,
    whens: []const When,
    else_: ?*Expr,
    result_type: Type,
    depth: u32,
    /// The result's DECIMAL type when `result_type == .dec`: every non-NULL branch has this one.
    dec: ?Dec = null,
    /// Set to `.i128` when `result_type == .dec` carries a HUGEINT result rather than a DECIMAL.
    int: ?IntType = null,
    /// This node in the query's program, set once the whole query is bound.
    ref: ?*const Ref = null,

    pub const When = struct { cond: filter_ast.Filter, then: ?*Expr };
};

pub const Expr = union(enum) {
    literal: Literal,
    col_ref: ColRef,
    binop: BinOp,
    call: Call,
    case_: Case,

    pub fn typeOf(self: Expr) Type {
        return switch (self) {
            .literal => |l| l.typeOf(),
            .col_ref => |c| c.expr_type,
            .binop => |b| b.result_type,
            .call => |c| c.result_type,
            .case_ => |c| c.result_type,
        };
    }

    /// The unit an integer expression counts time in: a DATE or TIMESTAMP column, or a date/time function's result.
    /// Arithmetic leaves it, as `ts + 1` is no longer a time zpq could print as one.
    /// How DuckDB's FLOAT typing of this expression meets zpq's DOUBLE lane, which holds every FLOAT value exactly.
    /// `exact`: a FLOAT value as DuckDB has it: a FLOAT column, or abs, coalesce, least, greatest, floor, ceil and
    /// CASE whose value arguments are all such (they pick or round a FLOAT to a FLOAT exactly), compared in FLOAT.
    /// `computed`: FLOAT arithmetic, which DuckDB rounds to FLOAT at every step and does with an integer or DECIMAL
    /// rounded to FLOAT first; zpq computes in DOUBLE, so it has other values. `none`: no FLOAT result (a DOUBLE
    /// operand widens a FLOAT exactly, and a cast or other function reads its exact value).
    pub const Float32 = enum { none, exact, computed };

    pub fn float32(self: Expr) Float32 {
        return switch (self) {
            .literal => .none,
            .col_ref => |c| if (c.expr_type == .f64 and c.physical_type == .FLOAT) .exact else .none,
            .binop => |b| switch (picked(&.{ b.left, b.right })) {
                .computed, .exact => .computed,
                .none => .none,
            },
            .call => |c| switch (c.func) {
                .abs, .coalesce, .least, .greatest, .floor, .ceil => picked(c.args),
                .round => switch (picked(c.args)) {
                    .exact, .computed => .computed,
                    .none => .none,
                },
                else => for (c.args) |arg| {
                    if (arg.float32() == .computed) break .computed;
                } else .none,
            },
            .case_ => |k| blk: {
                var mix: Mix = .{};
                for (k.whens) |w| if (w.then) |t| mix.add(t);
                if (k.else_) |x| mix.add(x);
                break :blk mix.result();
            },
        };
    }

    /// Value arguments meeting in one type (arithmetic's operands, coalesce's, CASE's): FLOAT values alone stay
    /// `exact`; one beside an integer or DECIMAL is `computed` (DuckDB rounds those to FLOAT); beside a DOUBLE, none.
    const Mix = struct {
        computed: bool = false,
        exact: bool = false,
        other: bool = false,
        double: bool = false,

        fn add(m: *Mix, e: *const Expr) void {
            switch (e.float32()) {
                .computed => m.computed = true,
                .exact => m.exact = true,
                .none => if (e.typeOf() == .f64) {
                    m.double = true;
                } else {
                    m.other = true;
                },
            }
        }

        fn result(m: Mix) Float32 {
            if (m.computed) return .computed;
            if (!m.exact or m.double) return .none;
            return if (m.other) .computed else .exact;
        }
    };

    fn picked(args: []const *const Expr) Float32 {
        var mix: Mix = .{};
        for (args) |arg| mix.add(arg);
        return mix.result();
    }

    pub fn temporal(self: Expr) ?Temporal {
        return switch (self) {
            .col_ref => |c| c.temporal,
            .call => |c| c.temporal,
            .case_ => |c| c.temporal,
            .literal, .binop => null,
        };
    }

    /// A FLOAT16 column, which DuckDB reads as a FLOAT. `float32` leaves it out, so its arithmetic still answers.
    pub fn isFloat16(self: Expr) bool {
        return self == .col_ref and self.col_ref.expr_type == .f64 and
            self.col_ref.physical_type == .FIXED_LEN_BYTE_ARRAY;
    }

    /// INT96 shares the exact integer lane with DECIMAL but counts nanoseconds.
    pub fn isInt96(self: Expr) bool {
        return self.temporal() == .ts_ns and self.typeOf() == .dec;
    }

    /// INT128 (HUGEINT) shares the 128-bit lane (`.dec`) without a DECIMAL spec.
    pub fn isInt128(self: Expr) bool {
        return switch (self) {
            .literal => |l| l == .i128,
            .col_ref => |c| c.expr_type == .dec and c.int_type == .i128,
            .binop => |b| b.result_type == .dec and b.int == .i128 and b.dec == null,
            .call => |c| c.result_type == .dec and c.int == .i128 and c.dec == null,
            .case_ => |c| c.result_type == .dec and c.int == .i128 and c.dec == null,
        };
    }

    /// True DECIMAL expression (as opposed to INT96 or INT128 traveling on the 128-bit lane).
    pub fn isDecimal(self: Expr) bool {
        return self.typeOf() == .dec and !self.isInt96() and !self.isInt128();
    }

    /// Format-neutral logical `Meaning` of this bound expression.
    pub fn meaning(self: Expr) error{UnsupportedType}!types.Meaning {
        if (self.isBoolean()) return .boolean;
        return switch (self.typeOf()) {
            .dec => if (self.isInt96())
                .int96
            else if (self.isInt128())
                types.Meaning.int128
            else if (self.decSpec()) |d|
                .{ .decimal = .{ .precision = d.precision, .scale = @intCast(d.scale) } }
            else
                return error.UnsupportedType,
            .i64 => if (self.temporal()) |t| switch (t) {
                .date => .date,
                .time_ms => .{ .time = .{ .unit = .millis, .utc = self.isUtc() } },
                .time_us => .{ .time = .{ .unit = .micros, .utc = self.isUtc() } },
                .time_ns => .{ .time = .{ .unit = .nanos, .utc = self.isUtc() } },
                .ts_ms => .{ .timestamp = .{ .unit = .millis, .utc = self.isUtc() } },
                .ts_us => .{ .timestamp = .{ .unit = .micros, .utc = self.isUtc() } },
                .ts_ns => .{ .timestamp = .{ .unit = .nanos, .utc = self.isUtc() } },
            } else if (self == .col_ref and self.col_ref.unsigned_64)
                types.Meaning.uint64
            else
                types.Meaning.int64,
            .f64 => if (self.isFloat16())
                types.Meaning.float16
            else if (self.float32() != .none)
                types.Meaning.float32
            else
                types.Meaning.float64,
            .str => switch (self.bytesKind()) {
                .text => .text,
                .blob => types.Meaning.bytes,
                .fixed => .{ .binary = .{ .fixed_len = if (self.fixedLen()) |fl| std.math.cast(u32, fl) else null } },
                .uuid => .uuid,
                .interval => .interval,
            },
        };
    }

    /// Whether the TIMESTAMP this expression stands for is UTC-adjusted.
    pub fn isUtc(self: Expr) bool {
        return switch (self) {
            .col_ref => |c| c.utc,
            .call => |c| c.utc,
            .case_ => |c| c.utc,
            .literal, .binop => false,
        };
    }

    /// What this expression stands for where a date function takes it: a DATE or TIMESTAMP, not a TIME.
    pub fn instant(self: Expr) ?Temporal {
        const t = self.temporal() orelse return null;
        return if (t.isTimeOfDay()) null else t;
    }

    /// What this `.str` expression holds: UTF-8 text, BLOB, UUID, or fixed-length binary.
    pub fn bytesKind(self: Expr) BytesKind {
        return switch (self) {
            .col_ref => |c| c.bytes,
            .binop => |b| b.bytes,
            .call => |c| c.bytes,
            .case_ => |c| c.bytes,
            .literal => .text,
        };
    }

    pub fn fixedLen(self: Expr) ?i32 {
        return switch (self) {
            .col_ref => |c| c.fixed_len,
            .call => |c| c.fixed_len,
            .case_ => |c| c.fixed_len,
            .literal, .binop => null,
        };
    }

    pub fn isBlob(self: Expr) bool {
        return self.bytesKind() == .blob;
    }

    pub fn isBinary(self: Expr) bool {
        return self.bytesKind() == .blob or self.bytesKind() == .fixed;
    }

    pub fn isUuid(self: Expr) bool {
        return self.bytesKind() == .uuid;
    }

    pub fn isInterval(self: Expr) bool {
        return self.bytesKind() == .interval;
    }

    /// The Parquet leaf for a computed non-UTF8 byte expression (BLOB, UUID, or FLBA(n)), where the `.str` lane alone
    /// would be written as STRING/UTF8. Null for text or non-string expressions.
    pub fn bytesElement(self: Expr) ?schema.SchemaElement {
        if (self.typeOf() != .str) return null;
        return switch (self.bytesKind()) {
            .text, .interval => null,
            .blob => blob_elem,
            .uuid => .{
                .type = .FIXED_LEN_BYTE_ARRAY,
                .type_length = 16,
                .repetition_type = .OPTIONAL,
                .name = "",
                .num_children = null,
                .scale = null,
                .precision = null,
                .field_id = null,
                .converted_type = null,
                .logical_type = .{ .UUID = .{} },
            },
            .fixed => .{
                .type = .FIXED_LEN_BYTE_ARRAY,
                .type_length = self.fixedLen() orelse return null,
                .repetition_type = .OPTIONAL,
                .name = "",
                .num_children = null,
                .scale = null,
                .precision = null,
                .field_id = null,
                .converted_type = null,
                .logical_type = null,
            },
        };
    }

    /// The Parquet leaf a computed date or time is written as, exported as and printed by: a DATE or a TIME in
    /// milliseconds as INT32, any other TIME or a TIMESTAMP as INT64 in its unit (UTC-adjusted or not), where the i64
    /// lane alone says nothing.
    pub fn temporalElement(self: Expr) ?schema.SchemaElement {
        const t = self.temporal() orelse return null;
        var elem: schema.SchemaElement = .{
            .type = if (t == .date or t == .time_ms) .INT32 else .INT64,
            .type_length = null,
            .repetition_type = .OPTIONAL,
            .name = "",
            .num_children = null,
            .scale = null,
            .precision = null,
            .field_id = null,
        };
        switch (t) {
            .date => {
                elem.converted_type = .DATE;
                elem.logical_type = .{ .DATE = .{} };
            },
            .ts_ms, .ts_us, .ts_ns => {
                // The legacy converted types mean UTC-adjusted: a plain TIMESTAMP carries the logical type alone.
                elem.converted_type = if (!self.isUtc()) null else switch (t) {
                    .ts_ms => .TIMESTAMP_MILLIS,
                    .ts_us => .TIMESTAMP_MICROS,
                    else => null,
                };
                elem.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = self.isUtc(), .unit = switch (t) {
                    .ts_ms => .{ .MILLIS = .{} },
                    .ts_us => .{ .MICROS = .{} },
                    else => .{ .NANOS = .{} },
                } } };
            },
            .time_ms, .time_us, .time_ns => {
                elem.converted_type = if (!self.isUtc()) null else switch (t) {
                    .time_ms => .TIME_MILLIS,
                    .time_us => .TIME_MICROS,
                    else => null,
                };
                elem.logical_type = .{ .TIME = .{ .isAdjustedToUTC = self.isUtc(), .unit = switch (t) {
                    .time_ms => .{ .MILLIS = .{} },
                    .time_us => .{ .MICROS = .{} },
                    else => .{ .NANOS = .{} },
                } } };
            },
        }
        return elem;
    }

    /// The DECIMAL type this expression's values have in exact arithmetic: its own for a DECIMAL expression, the
    /// integer widening for an integer one (INTEGER-sized columns and literals to 10 digits, BOOLEAN to 1, the rest to
    /// BIGINT's 19); null for DOUBLE and strings, which never become exact.
    pub fn decSpec(self: Expr) ?Dec {
        return switch (self.typeOf()) {
            .dec => if (self.isInt128()) Dec.ofInt(38) else switch (self) {
                .literal => |l| l.dec.spec,
                .col_ref => |c| c.dec.?,
                .binop => |b| b.dec.?,
                .call => |c| c.dec.?,
                .case_ => |c| c.dec.?,
            },
            .i64 => switch (self) {
                .literal => |l| switch (l) {
                    .i64 => |v| Dec.ofInt(if (std.math.cast(i32, v) != null) 10 else 19),
                    .bool_ => Dec.ofInt(1),
                    else => Dec.ofInt(10),
                },
                .col_ref => |c| switch (c.physical_type) {
                    .INT32 => Dec.ofInt(10),
                    .BOOLEAN => Dec.ofInt(1),
                    else => Dec.ofInt(if (c.unsigned_64) 20 else 19),
                },
                else => Dec.ofInt(19),
            },
            .f64, .str => null,
        };
    }

    /// Tree height, which `parser.MAX_EXPR_DEPTH` bounds alongside the parser's own recursion: it sets how many full
    /// intermediate columns are live at once.
    pub fn depth(self: Expr) u32 {
        return switch (self) {
            .literal, .col_ref => 1,
            .binop => |b| b.depth,
            .call => |c| c.depth,
            .case_ => |c| c.depth,
        };
    }

    /// Whether `a` and `b` are the same bound expression: the same columns, operators, functions and literals, the
    /// literals compared by their exact value (a string's bytes, a DECIMAL's unscaled digits and type, a double's
    /// bits). What GROUP BY binding compares, never the text either was written as.
    pub fn eql(a: Expr, b: Expr) bool {
        if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
        return switch (a) {
            .literal => |la| switch (la) {
                .i64 => |v| b.literal == .i64 and b.literal.i64 == v,
                .i128 => |v| b.literal == .i128 and b.literal.i128 == v,
                .f64 => |v| b.literal == .f64 and @as(u64, @bitCast(b.literal.f64)) == @as(u64, @bitCast(v)),
                .str => |v| b.literal == .str and std.mem.eql(u8, b.literal.str, v),
                .dec => |v| b.literal == .dec and b.literal.dec.unscaled == v.unscaled and
                    std.meta.eql(b.literal.dec.spec, v.spec),
                .bool_ => |v| b.literal == .bool_ and b.literal.bool_ == v,
                .null_ => b.literal == .null_,
            },
            .col_ref => |ca| ca.col_idx == b.col_ref.col_idx,
            .binop => |ba| ba.op == b.binop.op and ba.left.eql(b.binop.left.*) and ba.right.eql(b.binop.right.*),
            .call => |ca| blk: {
                if (ca.func != b.call.func or ca.args.len != b.call.args.len) break :blk false;
                for (ca.args, b.call.args) |x, y| if (!x.eql(y.*)) break :blk false;
                break :blk true;
            },
            .case_ => |ca| blk: {
                const cb = b.case_;
                if (ca.whens.len != cb.whens.len or !optEql(ca.else_, cb.else_)) break :blk false;
                for (ca.whens, cb.whens) |x, y| {
                    if (!filter_ast.eql(x.cond, y.cond) or !optEql(x.then, y.then)) break :blk false;
                }
                break :blk true;
            },
        };
    }

    fn optEql(a: ?*Expr, b: ?*Expr) bool {
        const x = a orelse return b == null;
        const y = b orelse return false;
        return x.eql(y.*);
    }

    /// Whether a value of this expression can be NULL, as a written column must declare: a NULL-propagating function
    /// of a nullable operand. Arithmetic refuses nullable operands (the evaluator errors), and `coalesce` is NULL only
    /// where every argument is.
    /// SQL types this expression BOOLEAN: a BOOLEAN column, or a CASE or coalesce whose every value is one (a NULL
    /// branch aside). Its lane holds 0/1 like any integer; output prints and writes it as BOOLEAN.
    pub fn isBoolean(self: Expr) bool {
        return switch (self) {
            .binop => false,
            .literal => |l| l == .bool_,
            .col_ref => |c| c.physical_type == .BOOLEAN,
            .case_ => |c| blk: {
                var any = false;
                for (c.whens) |w| if (w.then) |t| {
                    if (!t.isBoolean()) break :blk false;
                    any = true;
                };
                if (c.else_) |e| {
                    if (!e.isBoolean()) break :blk false;
                    any = true;
                }
                break :blk any;
            },
            .call => |c| switch (c.func) {
                .str_test, .regexp_matches, .cast_bool => true,
                .coalesce => for (c.args) |a| {
                    if (!a.isBoolean()) break false;
                } else true,
                else => false,
            },
        };
    }

    /// Whether the expression's value is a FLOAT in DuckDB, as far as zpq can tell: it reads a FLOAT column and no cast
    /// turns that into another type. zpq computes such an expression as a DOUBLE; an answer that depends on the
    /// difference (a quantile's interpolation, the type of a returned value) is refused.
    pub fn involvesFloat(self: Expr) bool {
        return switch (self) {
            .literal => false,
            .col_ref => |c| c.physical_type == .FLOAT,
            .binop => |b| b.left.involvesFloat() or b.right.involvesFloat(),
            .call => |c| switch (c.func) {
                .cast_i8, .cast_i16, .cast_i32, .cast_i64, .cast_double, .cast_dec, .cast_text, .cast_date, .cast_timestamp, .cast_bool => false,
                else => for (c.args) |a| {
                    if (a.involvesFloat()) break true;
                } else false,
            },
            .case_ => |c| blk: {
                if (c.else_) |e| if (e.involvesFloat()) break :blk true;
                for (c.whens) |w| if (w.then) |t| if (t.involvesFloat()) break :blk true;
                break :blk false;
            },
        };
    }

    pub fn mayBeNull(self: Expr) bool {
        return switch (self) {
            .literal => |l| l == .null_,
            // NULL on either side is NULL.
            .binop => |b| b.left.mayBeNull() or b.right.mayBeNull(),
            .col_ref => |c| c.nullable,
            .case_ => |c| blk: {
                const e = c.else_ orelse break :blk true;
                if (e.mayBeNull()) break :blk true;
                for (c.whens) |w| {
                    const t = w.then orelse break :blk true;
                    if (t.mayBeNull()) break :blk true;
                }
                break :blk false;
            },
            .call => |c| switch (c.func) {
                .strlen, .decode, .epoch_ms, .regexp_replace, .abs, .length, .substring, .left, .right, .upper, .lower, .trim, .ltrim, .rtrim, .replace, .lpad, .rpad, .split_part, .regexp_extract, .strftime, .floor, .ceil, .sqrt, .round, .sign, .trunc, .ascii, .chr, .repeat => c.args[0].mayBeNull(),
                .math => for (c.args) |a| {
                    if (a.mayBeNull()) break true;
                } else false,
                .str_test, .regexp_matches, .strpos => c.args[0].mayBeNull() or c.args[1].mayBeNull(),
                // Infinite times give NULL whatever the columns say.
                .date_name, .last_day => true,
                .concat_ws => false,
                .cast_text => (c.lenient and c.args[0].isInt96()) or c.args[0].mayBeNull(),
                .cast_i8, .cast_i16, .cast_i32, .cast_i64, .cast_double, .cast_dec, .cast_date, .cast_timestamp, .cast_bool => c.lenient or c.args[0].mayBeNull(),
                // Any of the three can be NULL (a literal year over a nullable month).
                // A lenient one is a TRY_CAST's text that was no time: NULL throughout.
                .make_date => c.lenient or (for (c.args) |a| {
                    if (a.mayBeNull()) break true;
                } else false),
                .widen_timestamp_ns, .store_timestamp_ns, .make_timestamp => c.lenient or c.args[0].mayBeNull(),
                .date_trunc => c.args[1].mayBeNull(),
                // Infinite times give NULL whatever the columns say.
                .date_part, .date_diff, .epoch, .to_epoch_ms, .to_epoch_us, .to_epoch_ns => true,
                .coalesce, .least, .greatest => for (c.args) |a| {
                    if (!a.mayBeNull()) break false;
                } else true,
            },
        };
    }

    /// The node of the query's program this tree node was interned into, if the query was bound with one.
    pub fn ref(self: Expr) ?*const Ref {
        return switch (self) {
            .binop => |b| b.ref,
            .call => |c| c.ref,
            .case_ => |c| c.ref,
            .literal, .col_ref => null,
        };
    }

    /// Mark every referenced column index in `fetch_arr`. Used by drivers (CLI + Lambda) to compute the set of columns
    /// to decode for a given expression. A node with a program reads the column set the program derived for it; the
    /// walk below is the reference it is held to (`program_check.zig`) and the answer for a node without one.
    pub fn collectColumns(self: Expr, fetch_arr: []bool) void {
        if (self.ref()) |r| {
            program_check.answered(.collect_columns);
            return r.program.markColumns(r.node, fetch_arr, true);
        }
        program_check.fallback(self, .collect_columns);
        self.collectColumnsTree(fetch_arr);
    }

    /// `collectColumns` by walking the tree.
    pub fn collectColumnsTree(self: Expr, fetch_arr: []bool) void {
        switch (self) {
            .literal => {},
            .col_ref => |c| if (c.col_idx < fetch_arr.len) {
                fetch_arr[c.col_idx] = true;
            },
            .binop => |b| {
                b.left.collectColumnsTree(fetch_arr);
                b.right.collectColumnsTree(fetch_arr);
            },
            .call => |c| for (c.args) |arg| arg.collectColumnsTree(fetch_arr),
            .case_ => |c| {
                for (c.whens) |w| {
                    filter_ast.markColumns(w.cond, fetch_arr);
                    if (w.then) |t| t.collectColumnsTree(fetch_arr);
                }
                if (c.else_) |e| e.collectColumnsTree(fetch_arr);
            },
        }
    }
};

/// One output column from a `SELECT` clause. The optional alias is the
/// name used in the output schema; when null, the caller falls back to
/// a synthetic name (e.g. `"_expr_3"`) — the parser's job to populate
/// `alias` from `expr AS name` syntax.
pub const SelectItem = struct {
    expr: Expr,
    alias: ?[]const u8,
};

/// One ORDER BY key over an aggregate's result rows: a result row column, by position in the SELECT list followed by
/// `ResultOrder.hidden`.
pub const OrderKey = struct {
    column: usize,
    descending: bool,
    /// NULLS FIRST: the key's NULLs rank before every value (the default puts them last, in either direction).
    nulls_first: bool = false,
};

/// A SQL integer type by DuckDB's names, the width an integer operation is checked in: DuckDB raises an overflow
/// error when a result leaves its type's range, not the range of the machine integer zpq computes it in.
pub const IntType = enum {
    i8,
    i16,
    i32,
    i64,
    i128,
    u8,
    u16,
    u32,
    u64,

    pub fn minValue(self: IntType) i128 {
        return switch (self) {
            .i8 => std.math.minInt(i8),
            .i16 => std.math.minInt(i16),
            .i32 => std.math.minInt(i32),
            .i64 => std.math.minInt(i64),
            .i128 => std.math.minInt(i128),
            .u8, .u16, .u32, .u64 => 0,
        };
    }

    pub fn maxValue(self: IntType) i128 {
        return switch (self) {
            .i8 => std.math.maxInt(i8),
            .i16 => std.math.maxInt(i16),
            .i32 => std.math.maxInt(i32),
            .i64 => std.math.maxInt(i64),
            .i128 => std.math.maxInt(i128),
            .u8 => std.math.maxInt(u8),
            .u16 => std.math.maxInt(u16),
            .u32 => std.math.maxInt(u32),
            .u64 => std.math.maxInt(u64),
        };
    }

    pub fn holds(self: IntType, v: i128) bool {
        return v >= self.minValue() and v <= self.maxValue();
    }

    /// The type DuckDB gives an integer literal on its own: INTEGER, BIGINT or HUGEINT, the first that holds it.
    pub fn ofValue(v: i128) IntType {
        if (IntType.i32.holds(v)) return .i32;
        if (IntType.i64.holds(v)) return .i64;
        return .i128;
    }

    /// The DECIMAL precision DuckDB widens this type to when it meets a DECIMAL.
    pub fn digits(self: IntType) u8 {
        return switch (self) {
            .i8, .u8 => 3,
            .i16, .u16 => 5,
            .i32, .u32 => 10,
            .i64 => 19,
            .u64 => 20,
            .i128 => 38,
        };
    }

    pub fn ofMeaning(m: types.Meaning) ?IntType {
        if (m != .int) return null;
        const i = m.int;
        return switch (i.bits) {
            8 => if (i.signed) .i8 else .u8,
            16 => if (i.signed) .i16 else .u16,
            32 => if (i.signed) .i32 else .u32,
            64 => if (i.signed) .i64 else .u64,
            128 => if (i.signed) .i128 else null,
            else => null,
        };
    }

    /// The integer type of a column's schema element (INT32 and INT64 physical types, with their annotations), null for
    /// anything else.
    pub fn ofElement(elem: schema.SchemaElement) ?IntType {
        const physical = elem.type orelse return null;
        if (physical != .INT32 and physical != .INT64) return null;
        const lt = elem.effectiveLogicalType() orelse return if (physical == .INT32) .i32 else .i64;
        const it = switch (lt) {
            .INTEGER => |i| i,
            else => return null,
        };
        return switch (it.bitWidth) {
            8 => if (it.isSigned) .i8 else .u8,
            16 => if (it.isSigned) .i16 else .u16,
            32 => if (it.isSigned) .i32 else .u32,
            64 => if (it.isSigned) .i64 else .u64,
            else => null,
        };
    }

    /// The type of an operation between two integer-typed values, as DuckDB resolves it (checked against DuckDB 2.0.0
    /// for every pair; `+`, `-` and `*` agree). Not symmetric in spirit: TINYINT with UTINYINT is BIGINT, not SMALLINT.
    pub fn combine(a: IntType, b: IntType) IntType {
        const t = comptime blk: {
            const E = IntType;
            break :blk [9][9]E{
                // i8, i16, i32, i64, i128, u8, u16, u32, u64
                .{ .i8, .i16, .i32, .i64, .i128, .i64, .i64, .i64, .i128 }, // i8
                .{ .i16, .i16, .i32, .i64, .i128, .i16, .i64, .i64, .i128 }, // i16
                .{ .i32, .i32, .i32, .i64, .i128, .i32, .i32, .i64, .i128 }, // i32
                .{ .i64, .i64, .i64, .i64, .i128, .i64, .i64, .i64, .i128 }, // i64
                .{ .i128, .i128, .i128, .i128, .i128, .i128, .i128, .i128, .i128 }, // i128
                .{ .i64, .i16, .i32, .i64, .i128, .u8, .u16, .u32, .u64 }, // u8
                .{ .i64, .i64, .i32, .i64, .i128, .u16, .u16, .u32, .u64 }, // u16
                .{ .i64, .i64, .i64, .i64, .i128, .u32, .u32, .u32, .u64 }, // u32
                .{ .i128, .i128, .i128, .i128, .i128, .u64, .u64, .u64, .u64 }, // u64
            };
        };
        return t[@backingInt(a)][@backingInt(b)];
    }
};

/// An expression over the result columns of one group, evaluated once per group after aggregation, never per input
/// row: arithmetic and `round` over aggregates and literals. Typed as DuckDB types it (`result_program.PostType`).
pub const PostExpr = union(enum) {
    /// A result row column, by position in the SELECT list followed by `ResultOrder.hidden`. `mean`: it is an AVG,
    /// which SQL types DOUBLE, whatever zpq's decimal mean keeps.
    col: struct { column: usize, mean: bool = false },
    /// A number literal's text, typed by it (an integer, an exact decimal or a double).
    number: []const u8,
    /// `CAST(5 AS BIGINT)`: a number of a type of its own, or NULL. `v` is an integer, or a DECIMAL's unscaled digits.
    typed: Typed,
    neg: *const PostExpr,
    binary: struct { op: PostOp, left: *const PostExpr, right: *const PostExpr },
    /// `round(value)` or `round(value, digits)`; `digits` is an integer literal.
    round: struct { value: *const PostExpr, digits: i32 = 0 },
    abs: *const PostExpr,
    /// `nullif(value, other)`: `value`, or NULL where it equals `other` (NULL `other` leaves it).
    nullif: struct { value: *const PostExpr, other: *const PostExpr },

    pub const Typed = struct { type: union(enum) { int: IntType, dec: Dec, float }, v: ?i128 };
};

pub const PostOp = enum { add, sub, mul, div };

/// ORDER BY / LIMIT / OFFSET applied to an aggregate's finished result rows. Sorting is stable, so ties keep the
/// order the rows had (first appearance in the input); NULLs sort last in either direction, as in DuckDB, unless a key
/// says NULLS FIRST.
pub const ResultOrder = struct {
    keys: []const OrderKey = &.{},
    limit: ?u64 = null,
    offset: u64 = 0,
    /// ORDER BY and HAVING terms no SELECT column gives (SQL `GROUP BY k ORDER BY count(*)` without `count(*)`
    /// selected): result row columns after the SELECT list's, read and then dropped before the answer is shown.
    hidden: []const SelectColumn = &.{},
    /// Some SELECT column or hidden term is `derived`: the result row (SELECT list, then hidden terms) has columns the
    /// scan does not produce, so `keys` and `having` index that wider row, which the scan never sees.
    post: bool = false,
    /// HAVING, over result row columns; rows it does not make TRUE are dropped before ORDER BY ranks them.
    having: ?*const Having = null,
    /// OFFSET + LIMIT, where `ResultProgram.cutOrder` masked them under HAVING or a NULLS FIRST key: the groups a
    /// strategy that applies HAVING itself, before it ranks, and ranks NULLs by each key's own rule, may keep.
    having_keep: ?u64 = null,
    /// ORDER BY over plain rows (no aggregate), by expressions of the input row, selected or not; `keys` is then
    /// empty. The engine sorts the rows by these keys, ties by input position, keeping OFFSET + LIMIT when limited.
    rows: []const RowKey = &.{},
    /// A join's rows, run as their groups (`sql_parser.rowsAsGroups`): the result row column (a hidden `count(*)`)
    /// that says how many rows each group stands for. Each is shown that often, in rank order, and OFFSET and LIMIT
    /// count the rows shown, not the groups.
    repeat: ?usize = null,
};

/// One ORDER BY key over plain rows: an expression of the input row as SQL writes it, bound by the engine.
pub const RowKey = struct {
    expr: []const u8,
    descending: bool,
    nulls_first: bool = false,
};

/// A comparison operator of a HAVING leaf.
pub const CmpOp = enum {
    eq,
    ne,
    lt,
    le,
    gt,
    ge,

    pub fn negate(self: CmpOp) CmpOp {
        return switch (self) {
            .eq => .ne,
            .ne => .eq,
            .lt => .ge,
            .le => .gt,
            .gt => .le,
            .ge => .lt,
        };
    }

    /// The operator with its operands swapped: `5 < x` is `x > 5`.
    pub fn flip(self: CmpOp) CmpOp {
        return switch (self) {
            .eq, .ne => self,
            .lt => .gt,
            .le => .ge,
            .gt => .lt,
            .ge => .le,
        };
    }

    pub fn holds(self: CmpOp, ord: std.math.Order) bool {
        return switch (self) {
            .eq => ord == .eq,
            .ne => ord != .eq,
            .lt => ord == .lt,
            .le => ord != .gt,
            .gt => ord == .gt,
            .ge => ord != .lt,
        };
    }
};

/// A HAVING literal as written: a number's text, typed only against the result column it meets (an integer, an
/// exact decimal or a double), a string's bytes, a DATE (days), TIMESTAMP (microseconds) or BOOLEAN, or NULL.
pub const HavingLiteral = union(enum) {
    null,
    number: []const u8,
    string: []const u8,
    moment: struct { type: enum { date, timestamp, boolean }, v: i64 },
};

/// A HAVING predicate over a result row's columns (`OrderKey.column` positions). NOT is pushed to the leaves, so a
/// row whose column is NULL fails a leaf and its negation alike (UNKNOWN), and only TRUE keeps a row.
pub const Having = union(enum) {
    all: []const Having,
    any: []const Having,
    cmp: struct { column: usize, op: CmpOp, literal: HavingLiteral, in: ?*Common = null },
    /// One result column against another (`HAVING sum(a) > avg(a) * 1000`): both are result row columns.
    cmp_col: struct { left: usize, op: CmpOp, right: usize, in: ?*Common = null },
    null_check: struct { column: usize, is_not: bool },

    /// The floating types that the values of a comparison, or of a whole IN list or BETWEEN, have among them: a DOUBLE
    /// makes it one in DOUBLE, else a FLOAT makes it one in FLOAT, and without either it is exact, as in DuckDB. The
    /// parser shares one between the leaves; the columns' types, known once the query binds, fill it
    /// (`result_program.checkHaving`).
    pub const Common = struct {
        float: bool = false,
        double: bool = false,
        /// The nanoseconds in one tick of the column that a TIMESTAMP constant, in microseconds, compares with.
        ns_per_tick: u32 = std.time.ns_per_us,
    };

    /// The predicate's negation, structurally (De Morgan, leaves flipped), never a complement of the rows it passes.
    pub fn negated(self: Having, arena: std.mem.Allocator) std.mem.Allocator.Error!Having {
        return switch (self) {
            .all, .any => |terms| blk: {
                const out = try arena.alloc(Having, terms.len);
                for (terms, out) |t, *o| o.* = try t.negated(arena);
                break :blk if (self == .all) .{ .any = out } else .{ .all = out };
            },
            .cmp => |c| .{ .cmp = .{ .column = c.column, .op = c.op.negate(), .literal = c.literal, .in = c.in } },
            .cmp_col => |c| .{ .cmp_col = .{ .left = c.left, .op = c.op.negate(), .right = c.right, .in = c.in } },
            .null_check => |n| .{ .null_check = .{ .column = n.column, .is_not = !n.is_not } },
        };
    }

    /// Call `f` on every column a leaf reads.
    pub fn eachColumn(self: Having, ctx: anytype, comptime f: fn (@TypeOf(ctx), usize) void) void {
        switch (self) {
            .all, .any => |terms| for (terms) |t| t.eachColumn(ctx, f),
            .cmp => |c| f(ctx, c.column),
            .cmp_col => |c| {
                f(ctx, c.left);
                f(ctx, c.right);
            },
            .null_check => |n| f(ctx, n.column),
        }
    }
};

/// One output column as a select list writes it, before binding: the expression's text and its `AS` alias. GROUP BY
/// binding matches the text against key and aggregate names, so it is never parsed into an `Expr`; keeping the alias
/// apart means no layer has to find it again in the text.
pub const SelectColumn = struct {
    expr: []const u8,
    /// Present when a frontend already bound this output expression; text remains a display name.
    bound_expr: ?Expr = null,
    alias: ?[]const u8 = null,
    /// How a GROUP BY output binds. SQL knows which items aggregate: one does not bind by name but takes the next
    /// aggregate call, in order; any other must equal a GROUP BY key, compared as bound expressions (column, operator,
    /// literal), never as text. The flag forms (`--column-order`) bind names.
    role: Role = .named,
    /// A `derived` column's expression over other result columns.
    post: ?*const PostExpr = null,

    /// `derived`: computed from the group's other result columns after aggregation (`sum(a) / sum(b)`), so the scan
    /// binds nothing for it; the aggregates it reads are hidden columns (`ResultOrder.hidden`).
    pub const Role = enum { named, key, agg, derived };

    /// `name` or `expr AS name`, as a `--column-order` entry spells it. Splits at the last ` AS `.
    pub fn parse(text: []const u8) SelectColumn {
        const clean = std.mem.trim(u8, text, " ");
        const as_idx = std.mem.lastIndexOf(u8, clean, " AS ") orelse return .{ .expr = clean };
        return .{
            .expr = std.mem.trim(u8, clean[0..as_idx], " "),
            .alias = std.mem.trim(u8, clean[as_idx + 4 ..], " "),
        };
    }
};

// ============================================================
// Tests
// ============================================================

const testing = std.testing;

test "round of a DOUBLE rounds its exact value half away from zero, even where the scaled product lands on a halfway" {
    // The expected values are the exact binary value of each double, rounded half away from zero (DuckDB 2.0.1's).
    const cases = [_]struct { x: f64, digits: i32, want: f64 }{
        .{ .x = 0.015, .digits = 2, .want = 0.01 },
        .{ .x = -0.015, .digits = 2, .want = -0.01 },
        .{ .x = 2.675, .digits = 2, .want = 2.67 },
        .{ .x = 1.005, .digits = 2, .want = 1.0 },
        .{ .x = 0.145, .digits = 2, .want = 0.14 },
        .{ .x = 0.285, .digits = 2, .want = 0.28 },
        .{ .x = 8.345, .digits = 2, .want = 8.35 },
        .{ .x = 0.0045, .digits = 3, .want = 0.004 },
        .{ .x = 1234.5675, .digits = 3, .want = 1234.568 },
        // An exactly representable halfway rounds away from zero, either sign.
        .{ .x = 0.125, .digits = 2, .want = 0.13 },
        .{ .x = -0.125, .digits = 2, .want = -0.13 },
        .{ .x = 2.5, .digits = 0, .want = 3 },
        .{ .x = -2.5, .digits = 0, .want = -3 },
        .{ .x = 250, .digits = -2, .want = 300 },
        .{ .x = 5e-324, .digits = 2, .want = 0 },
    };
    for (cases) |c| try std.testing.expectEqual(c.want, roundDouble(c.x, c.digits));
    try std.testing.expect(std.math.isNan(roundDouble(std.math.nan(f64), 2)));
    try std.testing.expectEqual(std.math.inf(f64), roundDouble(std.math.inf(f64), 2));
    try std.testing.expectEqual(@as(f64, 1e308), roundDouble(1e308, 5)); // the scaling overflows: x stays
}

test "an integer window AVG is x87's long double mean to the last bit, on every target" {
    // Means whose double a misrounded 64-bit quotient changes; the bits are the exact x87 computation's.
    const cases = [_]struct { sum: i128, count: u64, want: u64 }{
        .{ .sum = -470945917556135593956, .count = 1691819345, .want = 0xc25033fc1fde808c },
    };
    for (cases) |c| try testing.expectEqual(c.want, @as(u64, @bitCast(longDoubleMean(c.sum, c.count))));
    try testing.expectEqual(@as(f64, 0), longDoubleMean(0, 7));
    // Where x87 is the hardware, the integers agree with it on any sum and count.
    if (@import("builtin").cpu.arch != .x86_64) return;
    var prng = std.Random.DefaultPrng.init(0x62);
    const r = prng.random();
    for (0..20000) |_| {
        const sum = r.int(i128) >> r.uintLessThan(u7, 127);
        const count = (r.int(u64) >> 1 >> r.uintLessThan(u6, 63)) | 1;
        const x87: f64 = @floatCast(@as(f80, @floatFromInt(sum)) / @as(f80, @floatFromInt(count)));
        try testing.expectEqual(@as(u64, @bitCast(x87)), @as(u64, @bitCast(longDoubleMean(sum, count))));
    }
}

test "IntType: DuckDB's operation types, ranges and literal types" {
    const T = IntType;
    // Symmetric, and a type with itself is itself.
    for (std.enums.values(T)) |a| {
        try testing.expectEqual(a, T.combine(a, a));
        for (std.enums.values(T)) |b| try testing.expectEqual(T.combine(a, b), T.combine(b, a));
    }
    // Spot values from DuckDB 2.0.0: TINYINT with UTINYINT is BIGINT, SMALLINT with UTINYINT stays SMALLINT, an
    // unsigned type meets a signed one at the next signed type up, and UBIGINT with any signed type is HUGEINT.
    try testing.expectEqual(T.i64, T.combine(.i8, .u8));
    try testing.expectEqual(T.i16, T.combine(.i16, .u8));
    try testing.expectEqual(T.i64, T.combine(.i32, .u32));
    try testing.expectEqual(T.i128, T.combine(.u64, .i8));
    try testing.expectEqual(T.u64, T.combine(.u32, .u64));
    try testing.expectEqual(T.i8, T.combine(.i8, .i8));
    // Ranges.
    try testing.expect(T.i32.holds(-2147483648) and !T.i32.holds(2147483648));
    try testing.expect(T.u64.holds(std.math.maxInt(u64)) and !T.u64.holds(-1) and !T.u64.holds(std.math.maxInt(u64) + 1));
    try testing.expect(T.i128.holds(std.math.minInt(i128)));
    // A literal on its own is the first of INTEGER, BIGINT and HUGEINT that holds it.
    try testing.expectEqual(T.i32, T.ofValue(-2147483648));
    try testing.expectEqual(T.i64, T.ofValue(2147483648));
    try testing.expectEqual(T.i64, T.ofValue(-2147483649));
    try testing.expectEqual(T.i128, T.ofValue(9223372036854775808));
    try testing.expectEqual(@as(u8, 20), T.u64.digits());
}

test "Type.promote" {
    try testing.expectEqual(Type.i64, Type.promote(.i64, .i64).?);
    try testing.expectEqual(Type.f64, Type.promote(.i64, .f64).?);
    try testing.expectEqual(Type.f64, Type.promote(.f64, .i64).?);
    try testing.expectEqual(Type.f64, Type.promote(.f64, .f64).?);
    try testing.expectEqual(Type.str, Type.promote(.str, .str).?);
    // Cross-lane mixes return null (caller surfaces TypeMismatch).
    try testing.expectEqual(@as(?Type, null), Type.promote(.str, .i64));
    try testing.expectEqual(@as(?Type, null), Type.promote(.f64, .str));
}

test "Type.toParquet" {
    try testing.expectEqual(schema.Type.INT64, Type.i64.toParquet());
    try testing.expectEqual(schema.Type.DOUBLE, Type.f64.toParquet());
}

test "Literal.typeOf" {
    const li: Literal = .{ .i64 = 42 };
    const lf: Literal = .{ .f64 = 3.14 };
    try testing.expectEqual(Type.i64, li.typeOf());
    try testing.expectEqual(Type.f64, lf.typeOf());
}

test "Expr.typeOf composes through binop" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const left = try a.create(Expr);
    left.* = .{ .literal = .{ .i64 = 1 } };
    const right = try a.create(Expr);
    right.* = .{ .literal = .{ .f64 = 2.0 } };

    const e: Expr = .{ .binop = .{
        .op = .add,
        .left = left,
        .right = right,
        .result_type = .f64,
        .depth = 2,
    } };
    try testing.expectEqual(Type.f64, e.typeOf());
}

test "Expr.isBoolean: a BOOLEAN column, and CASE or coalesce whose every value is one" {
    var b: Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .BOOLEAN, .expr_type = .i64 } };
    var i: Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT32, .expr_type = .i64 } };
    try std.testing.expect(b.isBoolean());
    try std.testing.expect(!i.isBoolean());
    const always: filter_ast.Filter = .{ .and_filter = .{ .children = &.{} } };
    const only_b = [_]Case.When{.{ .cond = always, .then = &b }};
    const null_then = [_]Case.When{ .{ .cond = always, .then = null }, .{ .cond = always, .then = &b } };
    const mixed = [_]Case.When{.{ .cond = always, .then = &i }};
    const case = struct {
        fn of(whens: []const Case.When, else_: ?*Expr) Expr {
            return .{ .case_ = .{ .whens = whens, .else_ = else_, .result_type = .i64, .depth = 1 } };
        }
    }.of;
    try std.testing.expect(case(&only_b, null).isBoolean());
    try std.testing.expect(case(&null_then, &b).isBoolean());
    try std.testing.expect(!case(&only_b, &i).isBoolean());
    try std.testing.expect(!case(&mixed, &b).isBoolean());
    // All NULL is no BOOLEAN.
    try std.testing.expect(!case(null_then[0..1], null).isBoolean());
    const both = [_]*Expr{ &b, &b };
    const one = [_]*Expr{ &b, &i };
    try std.testing.expect((Expr{ .call = .{ .func = .coalesce, .args = &both, .result_type = .i64, .depth = 1 } }).isBoolean());
    try std.testing.expect(!(Expr{ .call = .{ .func = .coalesce, .args = &one, .result_type = .i64, .depth = 1 } }).isBoolean());
}

test "an expression's FLOAT typing as DuckDB binds it" {
    var f: Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .FLOAT, .expr_type = .f64 } };
    var g: Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .FLOAT, .expr_type = .f64 } };
    var d: Expr = .{ .col_ref = .{ .col_idx = 2, .physical_type = .DOUBLE, .expr_type = .f64 } };
    var i: Expr = .{ .col_ref = .{ .col_idx = 3, .physical_type = .INT64, .expr_type = .i64 } };
    const call = struct {
        fn of(func: Func, args: []const *Expr) Expr {
            return .{ .call = .{ .func = func, .args = args, .result_type = .f64, .depth = 2 } };
        }
        fn bin(l: *Expr, r: *Expr) Expr {
            return .{ .binop = .{ .op = .add, .left = l, .right = r, .result_type = .f64, .depth = 2 } };
        }
    };
    try std.testing.expectEqual(Expr.Float32.exact, f.float32());
    try std.testing.expectEqual(Expr.Float32.none, i.float32());
    // abs, coalesce and CASE of FLOATs keep a FLOAT value; beside a DOUBLE they are DOUBLE.
    try std.testing.expectEqual(Expr.Float32.exact, call.of(.abs, &.{&f}).float32());
    try std.testing.expectEqual(Expr.Float32.exact, call.of(.coalesce, &.{ &f, &g }).float32());
    try std.testing.expectEqual(Expr.Float32.none, call.of(.coalesce, &.{ &f, &d }).float32());
    const whens = [_]Case.When{.{ .cond = .{ .null_check = .{ .col_idx = 3, .is_not = true } }, .then = &f }};
    const case: Expr = .{ .case_ = .{ .whens = &whens, .else_ = &g, .result_type = .f64, .depth = 2 } };
    try std.testing.expectEqual(Expr.Float32.exact, case.float32());
    // Arithmetic in FLOAT, and a FLOAT beside an integer, are computed; anything under them too.
    var sum = call.bin(&f, &i);
    try std.testing.expectEqual(Expr.Float32.computed, sum.float32());
    try std.testing.expectEqual(Expr.Float32.computed, call.bin(&f, &g).float32());
    try std.testing.expectEqual(Expr.Float32.computed, call.of(.abs, &.{&sum}).float32());
    try std.testing.expectEqual(Expr.Float32.computed, call.of(.coalesce, &.{ &f, &i }).float32());
    try std.testing.expectEqual(Expr.Float32.computed, call.of(.round, &.{&f}).float32());
    try std.testing.expectEqual(Expr.Float32.none, call.bin(&f, &d).float32());
    try std.testing.expectEqual(Expr.Float32.none, call.of(.cast_double, &.{&f}).float32());
}

test "the math functions offered are the ones DuckDB's results agree with, and the string tests hold as it does" {
    const T = std.testing;
    try T.expectEqual(MathFn.atan2, MathFn.parse("ATAN2").?);
    try T.expectEqual(@as(usize, 2), MathFn.atan2.arity());
    for ([_][]const u8{ "ln", "log", "log2", "log10", "exp", "sin", "cos", "tan", "pow", "power" }) |name|
        try T.expect(MathFn.parse(name) == null);
    try T.expectEqual(StrTest.starts_with, StrTest.parse("PREFIX").?);
    try T.expectEqual(StrTest.ends_with, StrTest.parse("suffix").?);
    try T.expect(StrTest.contains.holds("abc", ""));
    try T.expect(StrTest.starts_with.holds("", ""));
    try T.expect(!StrTest.ends_with.holds("abc", "abcd"));
    try T.expect(!StrTest.contains.holds("ABC", "b"));
    try T.expect(StrTest.contains.holds("aéb", "é"));
}
