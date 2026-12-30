//! What the expressions of a query are made of, whoever reads or works them out: operators and functions by name, and
//! the number types with their ranges and their rounding. The expression itself is `syntax.Expr` as a query writes it,
//! and `engine/meaning/bound_expr.zig` has it once its columns are known.

const std = @import("std");
const types = @import("../types.zig");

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

    /// 10^precision, the first magnitude a value of this type cannot hold.
    pub fn bound(self: Dec) i128 {
        return pow10(self.precision);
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
    return decimalToDoubleWith(sum, scale, false);
}

/// The FLOAT nearest `sum / 10^scale`, ties to even, rounded once: DuckDB's cast of a DECIMAL to FLOAT. Rounds to an
/// odd DOUBLE first (53 >= 24 + 2 bits), so a single cast to FLOAT gives exact rounding, subnormals and overflow too.
pub fn decimalToFloat(sum: i192, scale: u8) f32 {
    return @floatCast(decimalToDoubleWith(sum, scale, true));
}

fn decimalToDoubleWith(sum: i192, scale: u8, comptime round_to_odd: bool) f64 {
    if (sum == 0) return 0;
    // Two doubles held exactly (a value to 2^53, a power of ten to 10^22) divide with one rounding, to the nearest.
    if (scale <= 22 and sum >= -(1 << 53) and sum <= (1 << 53)) {
        const s: f64 = @floatFromInt(@as(i64, @intCast(sum)));
        const p = double_powers_of_ten[scale];
        const d = s / p;
        if (!round_to_odd) return d;
        var bits: u64 = @bitCast(d);
        if (bits & 1 == 0) {
            const r = @mulAdd(f64, d, p, -s);
            if (r != 0) bits = if ((r < 0) == (d > 0)) bits + 1 else bits - 1;
        }
        return @bitCast(bits);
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
    if (round_to_odd) {
        if (dropped != 0 or sticky) m |= 1;
    } else {
        if (dropped > half or (dropped == half and (sticky or m & 1 == 1))) m += 1;
    }
    const magnitude = std.math.ldexp(@as(f64, @floatFromInt(@as(u64, @intCast(m)))), @as(i32, drop) - @as(i32, shift));
    return if (sum < 0) -magnitude else magnitude;
}

/// `round(x, digits)` of a double as DuckDB computes it: round the exact value half away from zero, so a double just
/// under a halfway (0.015, 2.675) rounds down. The scaled product `x * 10^digits` is itself rounded, and only at an
/// exact halfway can that hide the side the true product is on; there the fused product's error says which side
/// (`10^digits` is exact up to 22). A non-finite input stays as it is, and so does a finite one whose rounded result
/// overflows; for negative digits whose scale `10^-digits` itself overflows, the result is 0.
pub fn roundDouble(x: f64, digits: i32) f64 {
    if (!std.math.isFinite(x)) return x;
    if (digits < 0) {
        // Negated as a double: `-digits` in i32 overflows at the minimum, which the parser admits.
        const m = std.math.pow(f64, 10, -@as(f64, @floatFromInt(digits)));
        if (!std.math.isFinite(m)) return 0;
        const r = @round(x / m) * m;
        return if (std.math.isFinite(r)) r else x;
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
    /// `isnan(x)`: a BOOLEAN, true for NaN of either sign on FLOAT/DOUBLE/FLOAT16, false for finite, infinite, integer
    /// and DECIMAL values, NULL for NULL.
    isnan,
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
    /// Vector distance / inner product over two numeric lists (`Distance.names`), returning DOUBLE.
    vector_distance,
    /// `array_length(list)`: number of elements in a list (NULL elements counted, empty 0), returning BIGINT.
    array_length,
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

/// Supported vector distance and similarity functions and their SQL aliases (single source of truth).
pub const Distance = enum(u8) {
    cosine,
    cosine_similarity,
    euclidean,
    inner_product,

    pub const names = [_]struct { name: []const u8, metric: Distance }{
        .{ .name = "cosine_distance", .metric = .cosine },                   .{ .name = "list_cosine_distance", .metric = .cosine },
        .{ .name = "array_cosine_distance", .metric = .cosine },             .{ .name = "cosine_similarity", .metric = .cosine_similarity },
        .{ .name = "list_cosine_similarity", .metric = .cosine_similarity }, .{ .name = "array_cosine_similarity", .metric = .cosine_similarity },
        .{ .name = "euclidean_distance", .metric = .euclidean },             .{ .name = "list_distance", .metric = .euclidean },
        .{ .name = "array_distance", .metric = .euclidean },                 .{ .name = "inner_product", .metric = .inner_product },
        .{ .name = "list_inner_product", .metric = .inner_product },         .{ .name = "array_inner_product", .metric = .inner_product },
        .{ .name = "list_dot_product", .metric = .inner_product },           .{ .name = "array_dot_product", .metric = .inner_product },
    };

    pub fn parse(name: []const u8) ?Distance {
        for (names) |entry| if (std.ascii.eqlIgnoreCase(name, entry.name)) return entry.metric;
        return null;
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
};

/// The arguments of a call that a function doesn't take, as far as they lead to something better to write.
pub const Unfit = struct {
    n: usize = 0,
    interval: bool = false,
    float_list: bool = false,
    uuid: bool = false,
    string: bool = false,
    int_lane: bool = false,
    /// Whether the query writes the first one, or a later one, as a text.
    first_text: bool = false,
    later_text: bool = false,

    pub fn add(a: *Unfit, is: Comparand, constant_text: bool, int_lane: bool) void {
        if (is == .interval) a.interval = true;
        if (is == .float_list) a.float_list = true;
        if (is == .uuid) a.uuid = true;
        if (is == .string) a.string = true;
        if (int_lane) a.int_lane = true;
        if (constant_text and a.n == 0) a.first_text = true;
        if (constant_text and a.n > 0) a.later_text = true;
        a.n += 1;
    }

    /// What to write instead. Empty if nobody knows.
    pub fn hint(a: Unfit, func: Func) []const u8 {
        const untyped = "a constant time is typed: write DATE '2024-01-01' or\n" ++
            "  TIMESTAMP '2024-01-01 10:00:00', not the bare text";
        if (a.interval) return Comparand.interval_hint;
        if (a.float_list) return Comparand.list_hint;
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
            .cast_i8, .cast_i16, .cast_i32, .cast_i64, .cast_double => if (a.string) Comparand.blob_hint else "",
            .make_date => if (a.n == 1 and a.int_lane)
                "1-argument make_date does not take BIGINT, UINTEGER, or function/CAST results;\n" ++
                    "  write CAST(epoch_ms(CAST(days AS BIGINT) * 86400000) AS DATE), or make_date(year, month, day)"
            else if (a.n == 1 and a.first_text)
                "make_date takes days since 1970-01-01 or (year, month, day);\n" ++
                    "  for a date string, write DATE 'YYYY-MM-DD' or CAST('YYYY-MM-DD' AS DATE)"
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
    float_list,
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

    /// And where a BLOB met one.
    pub const blob_hint = "the file doesn't mark these bytes as text: compare with a text ('5'), or use TRY_CAST(decode(x) AS BIGINT)";

    pub const interval_hint = "INTERVAL values can only be selected, counted, or checked for NULL";
    pub const list_hint =
        "list values can only be selected, counted, checked for NULL, or passed to len or a distance function";

    const date_hint = "a DATE takes only - DATE (whole days) and + or - an integer; a\n" ++
        "  TIMESTAMP takes no arithmetic: use date_diff, date_trunc or date_part";
    const time_hint = "a TIME takes no arithmetic; compare it with its text (`t > '12:00:00'`)";

    /// What to write instead of `l op r`, which have no such operator. Empty if nobody knows.
    pub fn arithmetic(op: Op, l: Comparand, r: Comparand) []const u8 {
        if (l == .interval or r == .interval) return interval_hint;
        if (l == .float_list or r == .float_list) return list_hint;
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
        return if (x == .interval)
            interval_hint
        else if (x == .float_list)
            list_hint
        else if (x.isTimeOfDay())
            time_hint
        else if (x.isTime())
            date_hint
        else
            "";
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
            .float_list => .float_list,
        };
    }

    /// A DATE, TIMESTAMP or TIME.
    pub fn isTime(self: Comparand) bool {
        return switch (self) {
            .exact, .mean, .float, .double, .boolean, .string, .uuid, .interval, .float_list => false,
            else => true,
        };
    }

    pub fn isTimeOfDay(self: Comparand) bool {
        return self == .time_ms or self == .time_us or self == .time_ns;
    }

    pub fn comparable(a: Comparand, b: Comparand) bool {
        if (a == .interval or b == .interval or a == .float_list or b == .float_list) return false;
        return a == b or !(a.isTime() or b.isTime() or a == .string or b == .string or a == .uuid or b == .uuid);
    }

    /// What to write in place of a comparison of two that aren't comparable, if there's something to say.
    pub fn instead(a: Comparand, b: Comparand) []const u8 {
        if (a == .interval or b == .interval) return interval_hint;
        if (a == .float_list or b == .float_list) return list_hint;
        if (a == .uuid or b == .uuid)
            return "a UUID compares only with another UUID or a UUID string literal (`u = '00000000-0000-0000-0000-000000000000'`), " ++
                "and for `=` and `<>` with a BLOB; with a text column, write `CAST(u AS VARCHAR) = s`";
        if (a.isTime() and b.isTime()) return if (a.isTimeOfDay() or b.isTimeOfDay())
            "a TIME compares only with another TIME or a time literal (`t > '12:00:00'`)"
        else if (a == .ts_ns or b == .ts_ns)
            "to compare calendar dates, cast both sides to DATE"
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
            .float_list => "LIST",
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

test "a DECIMAL becomes the double nearest it, ties to even, however far below a tie it sits" {
    try std.testing.expectEqual(@as(f64, 1), decimalToDouble(1, 0));
    try std.testing.expectEqual(@as(f64, -0.3), decimalToDouble(-3, 1));
    try std.testing.expectEqual(@as(f64, 0.145), decimalToDouble(145 * std.math.pow(i192, 10, 34), 37));
    // 2^53 + 1 is a tie between 2^53 and 2^53 + 2: the even one. 2^53 + 3 is a tie between two odd multiples of 2.
    const two53: i192 = 1 << 53;
    try std.testing.expectEqual(@as(f64, 0x1p53), decimalToDouble(two53 + 1, 0));
    try std.testing.expectEqual(@as(f64, 0x1p53 + 4), decimalToDouble(two53 + 3, 0));
    // A tie plus a digit 19 places below the point: above the tie, so up. A quotient kept in 113 bits loses that digit.
    const ten19 = std.math.pow(i192, 10, 19);
    try std.testing.expectEqual(@as(f64, 0x1p53 + 2), decimalToDouble((two53 + 1) * ten19 + 1, 19));
    try std.testing.expectEqual(@as(f64, 0x1p53), decimalToDouble((two53 + 1) * ten19 - 1, 19));
    try std.testing.expectEqual(@as(f64, 0x1p53), decimalToDouble((two53 + 1) * ten19, 19));
    // Either side of the scales whose power of ten passes i64 (19) and stops being an exact double (23): 0.5, five
    // units, and the largest value the short division takes, each the double nearest its literal.
    inline for (.{ 18, 19, 20, 21, 22, 23 }) |scale| {
        const unit = std.math.pow(i192, 10, scale - 1);
        const small = try std.fmt.parseFloat(f64, std.fmt.comptimePrint("5e-{d}", .{scale}));
        const most = try std.fmt.parseFloat(f64, std.fmt.comptimePrint("9007199254740992e-{d}", .{scale}));
        inline for (.{ 1, -1 }) |sign| {
            const s: f64 = sign;
            try std.testing.expectEqual(s * 0.5, decimalToDouble(sign * 5 * unit, scale));
            try std.testing.expectEqual(s * small, decimalToDouble(sign * 5, scale));
            try std.testing.expectEqual(s * most, decimalToDouble(sign * two53, scale));
        }
    }
    // Sums past 128 bits still convert.
    try std.testing.expectEqual(@as(f64, 0x1p150), decimalToDouble(@as(i192, 1) << 150, 0));
}

test "a DECIMAL becomes the FLOAT nearest it in one rounding, including ties and subnormals" {
    try std.testing.expectEqual(@as(f32, 1), decimalToFloat(1, 0));
    try std.testing.expectEqual(@as(f32, -0.3), decimalToFloat(-3, 1));
    // 2^24 + 1 is a tie between 2^24 and 2^24 + 2 (even wins); 2^24 + 3 rounds up to 2^24 + 4.
    const two24: i192 = 1 << 24;
    try std.testing.expectEqual(@as(f32, 0x1p24), decimalToFloat(two24 + 1, 0));
    try std.testing.expectEqual(@as(f32, 0x1p24 + 4), decimalToFloat(two24 + 3, 0));
    // Fast-path double-rounding witness (scale <= 22, |sum| <= 2^53): 0.5 + 2^-25 + 1.23e-17 rounds down to the
    // midpoint in plain DOUBLE, then down to 0.5 in FLOAT; round-to-odd steps above the midpoint so FLOAT rounds up.
    const fast_up: f32 = 0.5 + 0x1p-24;
    try std.testing.expectEqual(fast_up, decimalToFloat(5_000_000_298_023_224, 16));
    try std.testing.expectEqual(-fast_up, decimalToFloat(-5_000_000_298_023_224, 16));
    try std.testing.expectEqual(@as(f32, 0.5), decimalToFloat(5_000_000_298_023_223, 16));
    // 1 + 2^-24 is an exact FLOAT tie; one unit at 10^-25 above it rounds up, though DOUBLE drops that digit.
    const tie25: i192 = 10_000_000_596_046_447_753_906_250;
    const up: f32 = 1.0 + 0x1p-23;
    try std.testing.expectEqual(@as(f32, 1.0), decimalToFloat(tie25, 25));
    try std.testing.expectEqual(up, decimalToFloat(tie25 + 1, 25));
    try std.testing.expectEqual(@as(f32, 1.0), decimalToFloat(tie25 - 1, 25));
    try std.testing.expectEqual(-up, decimalToFloat(-(tie25 + 1), 25));
    try std.testing.expectEqual(@as(f32, -1.0), decimalToFloat(-(tie25 - 1), 25));
    // 2^62 + 2^39 + 2^38 - 1 sits just under a FLOAT midpoint; DOUBLE rounds it up to the midpoint.
    const i64_w: i192 = (1 << 62) + (1 << 39) + (1 << 38) - 1;
    try std.testing.expectEqual(@as(f32, @floatFromInt(@as(i64, @intCast(i64_w)))), decimalToFloat(i64_w, 0));
    try std.testing.expectEqual(-@as(f32, @floatFromInt(@as(i64, @intCast(i64_w)))), decimalToFloat(-i64_w, 0));
    // Subnormal (1e-38 < 2^-126) and smallest normal boundary (2e-38 > 2^-126), plus overflow past FLOAT max.
    try std.testing.expectEqual(try std.fmt.parseFloat(f32, "1e-38"), decimalToFloat(1, 38));
    try std.testing.expectEqual(try std.fmt.parseFloat(f32, "-1e-38"), decimalToFloat(-1, 38));
    try std.testing.expectEqual(try std.fmt.parseFloat(f32, "2e-38"), decimalToFloat(2, 38));
    try std.testing.expectEqual(std.math.inf(f32), decimalToFloat(@as(i192, 1) << 150, 0));
    inline for (.{ 9, 10, 11, 18, 25 }) |scale| {
        const small = try std.fmt.parseFloat(f32, std.fmt.comptimePrint("5e-{d}", .{scale}));
        try std.testing.expectEqual(small, decimalToFloat(5, scale));
        try std.testing.expectEqual(-small, decimalToFloat(-5, scale));
    }
}

test "ROUND keeps a non-finite input whatever the digits, keeps x on rounded overflow, and zeroes scales past 10^308" {
    const inf = std.math.inf(f64);
    for ([_]i32{ -400, -308, -1, 0, 1, 2, 308, 400 }) |digits| {
        try std.testing.expectEqual(inf, roundDouble(inf, digits));
        try std.testing.expectEqual(-inf, roundDouble(-inf, digits));
        try std.testing.expect(std.math.isNan(roundDouble(std.math.nan(f64), digits)));
    }
    // A finite input: ties away from zero; a rounded product that overflows keeps x, while a scale past 10^308 gives 0.
    try std.testing.expectEqual(@as(f64, 130), roundDouble(125, -1));
    try std.testing.expectEqual(@as(f64, -130), roundDouble(-125, -1));
    try std.testing.expectEqual(@as(f64, 1.7e308), roundDouble(1.7e308, -308));
    try std.testing.expectEqual(@as(f64, -1.7e308), roundDouble(-1.7e308, -308));
    try std.testing.expectEqual(@as(f64, 0), roundDouble(1.7e308, -309));
    try std.testing.expectEqual(@as(f64, 0), roundDouble(-1.7e308, -309));
    try std.testing.expectEqual(@as(f64, 0), roundDouble(123.456, -400));
    try std.testing.expectEqual(@as(f64, 123.456), roundDouble(123.456, 400));
    try std.testing.expectEqual(@as(f64, 1.7e308), roundDouble(1.7e308, -1));
}

test "ROUND takes every digit count the parser admits, to the extremes of i32" {
    const lo = std.math.minInt(i32);
    const hi = std.math.maxInt(i32);
    // The negation and the distance from the scale both overflow i32 near the minimum.
    for ([_]i32{ lo, lo + 1, lo + 2, -1_000_000, -39 }) |digits| {
        try std.testing.expectEqual(@as(f64, 0), roundDouble(1.25, digits));
        try std.testing.expectEqual(@as(f64, 0), roundDouble(-1.25, digits));
        try std.testing.expectEqual(@as(i128, 0), try roundDecimal(125, 2, digits));
        try std.testing.expectEqual(@as(i128, 0), try roundDecimal(-125, 2, digits));
        try std.testing.expectEqual(@as(i128, 0), try roundDecimal(std.math.pow(i128, 10, 38) - 1, 38, digits));
    }
    for ([_]i32{ hi, hi - 1, 1_000_000, 400 }) |digits| {
        try std.testing.expectEqual(@as(f64, 1.25), roundDouble(1.25, digits));
        try std.testing.expectEqual(@as(i128, 125), try roundDecimal(125, 2, digits));
    }
    // The last count that still divides (10^38 at scale 2): 0.5 * 10^36 rounds away from zero to 10^36, 49 to 0.
    try std.testing.expectEqual(@as(i128, 0), try roundDecimal(49, 2, -36));
    try std.testing.expectEqual(std.math.pow(i128, 10, 36), try roundDecimal(5 * std.math.pow(i128, 10, 37), 2, -36));
}
