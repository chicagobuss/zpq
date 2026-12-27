//! How zpq's answers are compared with an oracle's. One policy for every check and the scorecard:
//!
//! - NULL equals only NULL. sum/min/max/avg over no values is NULL on every engine; count is never NULL.
//! - Integers compare exactly, including integral results an oracle widens to DECIMAL or HUGEINT, so two large
//!   sums one apart never pass.
//! - DECIMAL compares exactly against DECIMAL (lane `exact`). Elsewhere a fractional zpq number is a float.
//! - Floating-point values compare at their declared precision.
//!   NaN equals NaN and each infinity itself, and each equals its token text ("NaN", "Infinity", "-Infinity").
//! - Booleans keep their type: true never equals 1.
//! - Temporals compare exactly, as the text the engines print.
//! - A decimal average is the exact mean rounded half away from zero at the result's scale (`decimalMean`).
//!
//! Row comparisons use lossless canonical keys. `exactKey` compares the exact binary value of a float, so DECIMAL 0.1 never
//! equals DOUBLE 0.1, and NaN equals nothing. Parse every input with `parse` so decimal digits survive.

const std = @import("std");

/// i512 holds a 40-digit DECIMAL sum scaled by 10^38 with room to spare; wider inputs fail rather than wrap.
pub const Big = i512;

pub const Lane = enum { plain, exact, binary32, binary64 };

pub const Dec = struct {
    /// Never divisible by 10 when scale > 0: equal decimals have equal fields.
    unscaled: Big,
    scale: u16,
};

pub const Val = union(enum) {
    null,
    boolean: bool,
    int: Big,
    /// Exact and non-integral.
    dec: Dec,
    /// Finite; non-integral or beyond 2^53.
    float: f64,
    /// Strings and temporals as printed.
    text: []const u8,
    nested: std.json.Value,
    /// A non-finite float.
    special: Special,
};

pub const Special = enum {
    nan,
    pos_inf,
    neg_inf,

    pub fn token(self: Special) []const u8 {
        return switch (self) {
            .nan => "NaN",
            .pos_inf => "Infinity",
            .neg_inf => "-Infinity",
        };
    }
};

/// The string a bare NaN/Infinity token becomes: no JSON text holds a NUL byte, so it never collides with data.
const sentinel = "\x00";

/// Bare NaN/Infinity tokens (which DuckDB prints, and std.json rejects) become sentinel strings that `fromZpq` and
/// `fromOracle` read back as floats, distinct from the strings "NaN" and "Infinity".
pub fn quoteTokens(gpa: std.mem.Allocator, text: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    var in_string = false;
    var i: usize = 0;
    while (i < text.len) : (i += 1) {
        const c = text[i];
        if (in_string) {
            try out.append(gpa, c);
            if (c == '\\' and i + 1 < text.len) {
                i += 1;
                try out.append(gpa, text[i]);
            } else if (c == '"') in_string = false;
            continue;
        }
        if (c == '"') {
            in_string = true;
            try out.append(gpa, c);
            continue;
        }
        inline for (.{ "-Infinity", "Infinity", "NaN" }) |token| {
            if (std.mem.startsWith(u8, text[i..], token)) {
                try out.print(gpa, "\"\\u0000{s}\"", .{token});
                i += token.len - 1;
                break;
            }
        } else try out.append(gpa, c);
    }
    return out.toOwnedSlice(gpa);
}

/// JSON with every number kept as its source text. A repeated key keeps its last value, as the CLIs print it.
pub fn parse(arena: std.mem.Allocator, text: []const u8) !std.json.Value {
    const quoted = try quoteTokens(arena, text);
    return std.json.parseFromSliceLeaky(
        std.json.Value,
        arena,
        quoted,
        .{
            .parse_numbers = false,
            .duplicate_field_behavior = .use_last,
        },
    );
}

fn isFractional(text: []const u8) bool {
    return std.mem.indexOfAny(u8, text, ".eE") != null;
}

/// An exact decimal from number text, normalized; integral values become `.int`.
pub fn exactNumber(text: []const u8) !Val {
    var digits: Big = 0;
    var scale: i32 = 0;
    var negative = false;
    var seen_point = false;
    var i: usize = 0;
    if (i < text.len and (text[i] == '-' or text[i] == '+')) {
        negative = text[i] == '-';
        i += 1;
    }
    var any = false;
    while (i < text.len) : (i += 1) {
        const c = text[i];
        if (c == '.') {
            if (seen_point) return error.BadNumber;
            seen_point = true;
        } else if (c >= '0' and c <= '9') {
            digits = try std.math.add(Big, try std.math.mul(Big, digits, 10), c - '0');
            if (seen_point) scale += 1;
            any = true;
        } else if (c == 'e' or c == 'E') {
            const exp = try std.fmt.parseInt(i32, text[i + 1 ..], 10);
            scale -= exp;
            break;
        } else return error.BadNumber;
    }
    if (!any) return error.BadNumber;
    if (negative) digits = -digits;
    while (scale < 0) : (scale += 1) digits = try std.math.mul(Big, digits, 10);
    return normalizeDec(digits, @intCast(scale));
}

fn normalizeDec(unscaled: Big, scale_in: u16) Val {
    var u = unscaled;
    var scale = scale_in;
    while (scale > 0 and @rem(u, 10) == 0) {
        u = @divTrunc(u, 10);
        scale -= 1;
    }
    if (scale == 0) return .{ .int = u };
    return .{ .dec = .{ .unscaled = u, .scale = scale } };
}

/// The non-finite float a token spells, with or without the sentinel.
fn specialOf(text: []const u8) ?Special {
    const t = if (std.mem.startsWith(u8, text, sentinel)) text[sentinel.len..] else text;
    if (std.mem.eql(u8, t, "NaN")) return .nan;
    if (std.mem.eql(u8, t, "Infinity")) return .pos_inf;
    if (std.mem.eql(u8, t, "-Infinity")) return .neg_inf;
    return null;
}

/// The f64 nearest `n`, rounded as an exact conversion rounds. LLVM lowers no conversion of an integer wider than 128
/// bits to a float on aarch64, so a wide value is shifted into 120 bits first, with a sticky low bit standing for the
/// bits shifted out: an f64 keeps 53, so the rounding is the exact value's.
pub fn bigToFloat(n: Big) f64 {
    if (std.math.cast(i128, n)) |x| return @floatFromInt(x);
    const shift: u16 = @intCast(@bitSizeOf(Big) - @clz(@abs(n)) - 120);
    var top: i128 = @intCast(n >> @intCast(shift));
    if ((n & ((@as(Big, 1) << @intCast(shift)) - 1)) != 0) top |= 1;
    return std.math.ldexp(@as(f64, @floatFromInt(top)), shift);
}

/// A float under the policy: non-finite values are their tokens, integral ones below 2^53 are integers.
pub fn fromFloat(f: f64) Val {
    if (std.math.isNan(f)) return .{ .special = .nan };
    if (std.math.isInf(f)) return .{ .special = if (f > 0) .pos_inf else .neg_inf };
    if (@floor(f) == f and @abs(f) < 9007199254740992.0) return .{ .int = @as(i64, @intFromFloat(f)) };
    return .{ .float = f };
}

fn floatOfText(text: []const u8) !Val {
    if (specialOf(text)) |sp| return .{ .special = sp };
    return fromFloat(try std.fmt.parseFloat(f64, text));
}

/// A value zpq printed. Fractional numbers are floats unless their column is a DECIMAL (`exact`).
pub fn fromZpq(raw: std.json.Value, lane: Lane) !Val {
    return switch (raw) {
        .null => .null,
        .bool => |b| .{ .boolean = b },
        .number_string => |s| switch (lane) {
            .exact => exactNumber(s),
            .binary32 => fromFloat(try std.fmt.parseFloat(f32, s)),
            .binary64 => floatOfText(s),
            .plain => if (isFractional(s)) floatOfText(s) else .{ .int = try std.fmt.parseInt(Big, s, 10) },
        },
        .integer => |n| .{ .int = n },
        .float => |f| fromFloat(f),
        // A NUL-led string that is not exactly a token is data (corpus strings start with NUL too).
        .string => |s| if (!std.mem.startsWith(u8, s, sentinel))
            .{ .text = s }
        else if (specialOf(s)) |sp| .{ .special = sp } else .{ .text = s },
        .array, .object => .{ .nested = raw },
    };
}

/// A value the oracle printed, coerced by its declared type.
pub fn fromOracle(raw: std.json.Value, type_name: []const u8) !Val {
    if (raw == .null) return .null;
    // A LIST or STRUCT type's name starts with its element's (BIGINT[]): its value is nested whatever that is.
    if (raw == .array or raw == .object) return .{ .nested = raw };
    const t = type_name;
    const text: ?[]const u8 = switch (raw) {
        .number_string => |s| s,
        .string => |s| s,
        else => null,
    };
    if (startsWithIgnoreCase(t, "DECIMAL")) return exactNumber(text orelse return error.BadOracleValue);
    if (isFloatType(t)) {
        const s = text orelse return error.BadOracleValue;
        if (specialOf(s)) |sp| return .{ .special = sp };
        return fromZpq(.{ .number_string = s }, laneOf(t));
    }
    if (startsWithIgnoreCase(t, "BOOL")) return switch (raw) {
        .bool => |b| .{ .boolean = b },
        else => error.BadOracleValue,
    };
    if (startsWithAny(t, &.{
        "HUGEINT",
        "BIGINT",
        "INTEGER",
        "SMALLINT",
        "TINYINT",
        "INT",
        "UBIGINT",
        "UINTEGER",
        "USMALLINT",
        "UTINYINT",
        "UHUGEINT",
    })) {
        return .{ .int = try std.fmt.parseInt(Big, text orelse return error.BadOracleValue, 10) };
    }
    return switch (raw) {
        .number_string => |s| if (isFractional(s)) exactNumber(s) else .{ .int = try std.fmt.parseInt(Big, s, 10) },
        .bool => |b| .{ .boolean = b },
        .string => |s| .{ .text = s },
        else => .{ .nested = raw },
    };
}

fn startsWithIgnoreCase(s: []const u8, prefix: []const u8) bool {
    return s.len >= prefix.len and std.ascii.eqlIgnoreCase(s[0..prefix.len], prefix);
}

fn startsWithAny(s: []const u8, prefixes: []const []const u8) bool {
    for (prefixes) |p| if (startsWithIgnoreCase(s, p)) return true;
    return false;
}

pub fn isFloatType(type_name: []const u8) bool {
    return startsWithAny(type_name, &.{ "DOUBLE", "FLOAT", "REAL" }) and
        std.mem.indexOfScalar(u8, type_name, '[') == null;
}

pub fn laneOf(type_name: []const u8) Lane {
    if (!isFloatType(type_name)) return .exact;
    return if (startsWithIgnoreCase(type_name, "DOUBLE")) .binary64 else .binary32;
}

/// `unscaled` with the point `scale` digits from the right into a caller-provided slice.
pub fn decText(buf: []u8, d: Dec) []const u8 {
    var digits_buf: [180]u8 = undefined;
    const digits = std.fmt.bufPrint(&digits_buf, "{d}", .{@abs(d.unscaled)}) catch unreachable;
    var n: usize = 0;
    if (d.unscaled < 0) {
        buf[0] = '-';
        n = 1;
    }
    if (digits.len <= d.scale) {
        @memcpy(buf[n..][0..2], "0.");
        n += 2;
        @memset(buf[n..][0 .. d.scale - digits.len], '0');
        n += d.scale - digits.len;
        @memcpy(buf[n..][0..digits.len], digits);
        return buf[0 .. n + digits.len];
    }
    const whole = digits.len - d.scale;
    @memcpy(buf[n..][0..whole], digits[0..whole]);
    n += whole;
    buf[n] = '.';
    n += 1;
    @memcpy(buf[n..][0..d.scale], digits[whole..]);
    return buf[0 .. n + d.scale];
}

/// Write `unscaled` with the decimal point `scale` digits from the right, supporting any `u16` scale.
pub fn writeDec(w: anytype, d: Dec) !void {
    var digits_buf: [180]u8 = undefined;
    const digits = std.fmt.bufPrint(&digits_buf, "{d}", .{@abs(d.unscaled)}) catch unreachable;
    if (d.unscaled < 0) try w.writeByte('-');
    if (digits.len <= d.scale) {
        try w.writeAll("0.");
        var zeros: usize = d.scale - digits.len;
        const z64: [64]u8 = @splat('0');
        while (zeros >= z64.len) : (zeros -= z64.len) try w.writeAll(&z64);
        if (zeros > 0) try w.writeAll(z64[0..zeros]);
        try w.writeAll(digits);
        return;
    }
    const whole = digits.len - d.scale;
    try w.writeAll(digits[0..whole]);
    try w.writeByte('.');
    try w.writeAll(digits[whole..]);
}

/// Allocate the exact decimal text for any supported `u16` scale (no fixed buffer limit).
pub fn decTextAlloc(arena: std.mem.Allocator, d: Dec) ![]const u8 {
    var digits_buf: [180]u8 = undefined;
    const digits = std.fmt.bufPrint(&digits_buf, "{d}", .{@abs(d.unscaled)}) catch unreachable;
    const sign: usize = if (d.unscaled < 0) 1 else 0;
    const need: usize = if (digits.len <= d.scale)
        sign + 2 + @as(usize, d.scale)
    else
        sign + digits.len + 1;
    const buf = try arena.alloc(u8, need);
    return decText(buf, d);
}

/// Convert any `Dec` to `f64` via scientific notation (bounded to <=163 bytes for all i512 + u16 scale).
pub fn decToFloat(d: Dec) f64 {
    var digits_buf: [180]u8 = undefined;
    const digits = std.fmt.bufPrint(&digits_buf, "{d}", .{@abs(d.unscaled)}) catch unreachable;
    var sci_buf: [200]u8 = undefined;
    const sci = std.fmt.bufPrint(&sci_buf, "{s}{s}e-{d}", .{
        if (d.unscaled < 0) "-" else "",
        digits,
        d.scale,
    }) catch unreachable;
    return std.fmt.parseFloat(f64, sci) catch unreachable;
}

/// Whether zpq's `got` equals the oracle's `want` under the policy.
pub fn same(got_in: Val, want_in: Val) bool {
    // As the old policy did, a non-finite float compares as its token text.
    const got: Val = if (got_in == .special) .{ .text = got_in.special.token() } else got_in;
    const want: Val = if (want_in == .special) .{ .text = want_in.special.token() } else want_in;
    if (got == .boolean or want == .boolean) {
        return got == .boolean and want == .boolean and got.boolean == want.boolean;
    }
    return exactEqual(got, want);
}

fn exactEqual(a: Val, b: Val) bool {
    return switch (a) {
        .null => b == .null,
        .boolean => |x| b == .boolean and b.boolean == x,
        .int => |x| b == .int and b.int == x,
        .dec => |x| b == .dec and b.dec.unscaled == x.unscaled and b.dec.scale == x.scale,
        .float => |x| b == .float and b.float == x,
        .text => |x| b == .text and std.mem.eql(u8, x, b.text),
        .nested => |x| b == .nested and jsonEqual(x, b.nested),
        .special => |x| b == .special and b.special == x,
    };
}

/// Structural equality; numbers compare by exact value, object keys in any order.
pub fn jsonEqual(a: std.json.Value, b: std.json.Value) bool {
    switch (a) {
        .array => |xs| {
            if (b != .array or b.array.items.len != xs.items.len) return false;
            for (xs.items, b.array.items) |x, y| if (!jsonEqual(x, y)) return false;
            return true;
        },
        .object => |xs| {
            if (b != .object or b.object.count() != xs.count()) return false;
            var it = xs.iterator();
            while (it.next()) |e| {
                const other = b.object.get(e.key_ptr.*) orelse return false;
                if (!jsonEqual(e.value_ptr.*, other)) return false;
            }
            return true;
        },
        else => {},
    }
    const x = scalarOf(a) catch return false;
    const y = scalarOf(b) catch return false;
    return exactEqual(x, y);
}

fn scalarOf(v: std.json.Value) !Val {
    return switch (v) {
        .null => .null,
        .bool => |b| .{ .boolean = b },
        .number_string => |s| if (isFractional(s)) exactNumber(s) else .{ .int = try std.fmt.parseInt(Big, s, 10) },
        .integer => |n| .{ .int = n },
        .float => |f| fromFloat(f),
        // A NUL-led string that is not exactly a token is data (corpus strings start with NUL too).
        .string => |s| if (!std.mem.startsWith(u8, s, sentinel))
            .{ .text = s }
        else if (specialOf(s)) |sp| .{ .special = sp } else .{ .text = s },
        else => error.NotScalar,
    };
}

pub const FloatPrecision = enum {
    binary32,
    binary64,

    pub fn sigMinus1(self: FloatPrecision) i32 {
        return switch (self) {
            .binary32 => 23,
            .binary64 => 52,
        };
    }

    pub fn minSubnormalExp(self: FloatPrecision) i32 {
        return switch (self) {
            .binary32 => -149,
            .binary64 => -1074,
        };
    }
};

pub fn floatPrecisionOf(type_name: []const u8) ?FloatPrecision {
    if (!isFloatType(type_name)) return null;
    return if (startsWithIgnoreCase(type_name, "DOUBLE")) .binary64 else .binary32;
}

pub const Rational = struct {
    num: std.math.big.int.Managed,
    /// Strictly positive denominator.
    den: std.math.big.int.Managed,
};

fn isAsciiDigits(s: []const u8) bool {
    if (s.len == 0) return false;
    for (s) |c| if (c < '0' or c > '9') return false;
    return true;
}

fn parseBigIntStrict(arena: std.mem.Allocator, text: []const u8, allow_sign: bool) !std.math.big.int.Managed {
    if (text.len == 0) return error.BadRational;
    var negative = false;
    var digits = text;
    if (allow_sign and (text[0] == '-' or text[0] == '+')) {
        negative = text[0] == '-';
        digits = text[1..];
    }
    if (!isAsciiDigits(digits)) return error.BadRational;
    var out = try std.math.big.int.Managed.init(arena);
    try out.setString(10, digits);
    if (negative and !out.eqlZero()) out.negate();
    return out;
}

/// Parse an exact rational ("num/den"), integer ("num"), decimal ("12.34"), or scientific decimal ("5e-324")
/// string without binary rounding or fixed-width overflow.
pub fn parseRational(arena: std.mem.Allocator, text: []const u8) !Rational {
    if (text.len == 0) return error.BadRational;
    if (std.mem.indexOfScalar(u8, text, '/')) |slash| {
        const num = try parseBigIntStrict(arena, text[0..slash], true);
        const den = try parseBigIntStrict(arena, text[slash + 1 ..], false);
        if (den.eqlZero() or !den.isPositive()) return error.BadRational;
        return .{ .num = num, .den = den };
    }
    var exp10: i32 = 0;
    var mantissa_text = text;
    if (std.mem.indexOfAny(u8, text, "eE")) |e_idx| {
        mantissa_text = text[0..e_idx];
        const exp_str = text[e_idx + 1 ..];
        if (exp_str.len == 0) return error.BadRational;
        exp10 = std.fmt.parseInt(i32, exp_str, 10) catch return error.BadRational;
        if (exp10 > 2000 or exp10 < -2000) return error.BadRational;
    }
    if (mantissa_text.len == 0) return error.BadRational;
    const negative = mantissa_text[0] == '-';
    const start: usize = if (mantissa_text[0] == '-' or mantissa_text[0] == '+') 1 else 0;
    const body = mantissa_text[start..];
    var frac_len: i32 = 0;
    var digits_buf: []const u8 = body;
    if (std.mem.indexOfScalar(u8, body, '.')) |dot| {
        const int_part = body[0..dot];
        const frac_part = body[dot + 1 ..];
        if (int_part.len == 0 and frac_part.len == 0) return error.BadRational;
        if (int_part.len != 0 and !isAsciiDigits(int_part)) return error.BadRational;
        if (frac_part.len != 0 and !isAsciiDigits(frac_part)) return error.BadRational;
        const combined = try arena.alloc(u8, int_part.len + frac_part.len);
        @memcpy(combined[0..int_part.len], int_part);
        @memcpy(combined[int_part.len..], frac_part);
        digits_buf = combined;
        frac_len = @intCast(frac_part.len);
    } else {
        if (!isAsciiDigits(body)) return error.BadRational;
    }
    var num = try std.math.big.int.Managed.init(arena);
    try num.setString(10, digits_buf);
    if (negative and !num.eqlZero()) num.negate();
    var den = try std.math.big.int.Managed.initSet(arena, 1);
    const net_exp = exp10 - frac_len;
    if (!num.eqlZero()) {
        if (net_exp > 0) {
            var p10 = try std.math.big.int.Managed.initSet(arena, 10);
            try p10.pow(&p10, @intCast(net_exp));
            try num.mul(&num, &p10);
        } else if (net_exp < 0) {
            try den.set(10);
            try den.pow(&den, @intCast(-net_exp));
        }
    }
    return .{ .num = num, .den = den };
}

/// Exact decimal equality between two numeric strings (supports scientific notation like `5e-324` and `1e308`
/// with zero binary narrowing and zero fixed-width overflow).
pub fn exactDecimalEqual(arena: std.mem.Allocator, a_text: []const u8, b_text: []const u8) !bool {
    const a = try parseRational(arena, a_text);
    const b = try parseRational(arena, b_text);
    return (try rationalCmp(arena, a, b)) == .eq;
}

/// Exact integer `u` such that 1 ULP of `r` at `precision` equals `2^u`.
pub fn ulpExponent(arena: std.mem.Allocator, r: Rational, precision: FloatPrecision) !i32 {
    const e_min = precision.minSubnormalExp();
    if (r.num.eqlZero()) return e_min;
    const k: i32 = @as(i32, @intCast(r.num.bitCountAbs())) - @as(i32, @intCast(r.den.bitCountAbs()));
    var lhs = try r.num.clone();
    lhs.abs();
    var rhs = try r.den.clone();
    if (k < 0) {
        try lhs.shiftLeft(&lhs, @intCast(-k));
    } else if (k > 0) {
        try rhs.shiftLeft(&rhs, @intCast(k));
    }
    const e: i32 = if (lhs.orderAbs(rhs) == .lt) k - 1 else k;
    _ = arena;
    return @max(e - precision.sigMinus1(), e_min);
}

pub fn rationalCmp(arena: std.mem.Allocator, a: Rational, b: Rational) !std.math.Order {
    var lhs = try std.math.big.int.Managed.init(arena);
    try lhs.mul(&a.num, &b.den);
    var rhs = try std.math.big.int.Managed.init(arena);
    try rhs.mul(&b.num, &a.den);
    return lhs.order(rhs);
}

/// True iff |a - b| <= max_ulps * min(ulp(a, precision), ulp(b, precision)).
pub fn rationalsWithinUlps(
    arena: std.mem.Allocator,
    a: Rational,
    b: Rational,
    precision: FloatPrecision,
    max_ulps: u32,
) !bool {
    const ua = try ulpExponent(arena, a, precision);
    const ub = try ulpExponent(arena, b, precision);
    const u = @min(ua, ub);

    var lhs = try std.math.big.int.Managed.init(arena);
    try lhs.mul(&a.num, &b.den);
    var rhs = try std.math.big.int.Managed.init(arena);
    try rhs.mul(&b.num, &a.den);
    var diff = try std.math.big.int.Managed.init(arena);
    try diff.sub(&lhs, &rhs);
    diff.abs();

    var bound = try std.math.big.int.Managed.initSet(arena, max_ulps);
    try bound.mul(&bound, &a.den);
    try bound.mul(&bound, &b.den);

    if (u < 0) {
        try diff.shiftLeft(&diff, @intCast(-u));
    } else if (u > 0) {
        try bound.shiftLeft(&bound, @intCast(u));
    }
    return diff.orderAbs(bound) != .gt;
}

const Dyadic = struct {
    /// Exact value is `mantissa * 2^exp`.
    mantissa: i128,
    exp: i32,
};

fn dyadicFromF64(f: f64) Dyadic {
    const bits: u64 = @bitCast(f);
    if ((bits & 0x7fff_ffff_ffff_ffff) == 0) return .{ .mantissa = 0, .exp = 0 };
    const neg = (bits >> 63) != 0;
    const biased: i32 = @intCast((bits >> 52) & 0x7ff);
    var mag: u64 = bits & ((@as(u64, 1) << 52) - 1);
    const exp: i32 = if (biased == 0) -1074 else blk: {
        mag |= (@as(u64, 1) << 52);
        break :blk biased - 1075;
    };
    const signed: i128 = if (neg) -@as(i128, mag) else @as(i128, mag);
    return .{ .mantissa = signed, .exp = exp };
}

fn dyadicFromF32(f: f32) Dyadic {
    const bits: u32 = @bitCast(f);
    if ((bits & 0x7fff_ffff) == 0) return .{ .mantissa = 0, .exp = 0 };
    const neg = (bits >> 31) != 0;
    const biased: i32 = @intCast((bits >> 23) & 0xff);
    var mag: u32 = bits & ((@as(u32, 1) << 23) - 1);
    const exp: i32 = if (biased == 0) -149 else blk: {
        mag |= (@as(u32, 1) << 23);
        break :blk biased - 150;
    };
    const signed: i128 = if (neg) -@as(i128, mag) else @as(i128, mag);
    return .{ .mantissa = signed, .exp = exp };
}

fn parseObservedText(raw: std.json.Value, text_numbers: bool) ?[]const u8 {
    return switch (raw) {
        .number_string => |s| s,
        .string => |s| if (text_numbers) s else null,
        else => null,
    };
}

/// Parse an observed JSON float at its declared precision (f32 for FLOAT/REAL, f64 for DOUBLE), returning null for
/// JSON null and error.NonFiniteOrBadFloat for non-numeric or non-finite values.
pub fn parseObservedFloat(raw: std.json.Value, precision: FloatPrecision, text_numbers: bool) !?f64 {
    if (raw == .null) return null;
    switch (raw) {
        .integer => |n| {
            const f: f64 = switch (precision) {
                .binary32 => @as(f64, @as(f32, @floatFromInt(n))),
                .binary64 => @floatFromInt(n),
            };
            if (!std.math.isFinite(f)) return error.NonFiniteOrBadFloat;
            return f;
        },
        .float => |f_in| {
            const f: f64 = switch (precision) {
                .binary32 => @as(f64, @as(f32, @floatCast(f_in))),
                .binary64 => f_in,
            };
            if (!std.math.isFinite(f)) return error.NonFiniteOrBadFloat;
            return f;
        },
        else => {},
    }
    const text = parseObservedText(raw, text_numbers) orelse return error.NonFiniteOrBadFloat;
    const f: f64 = switch (precision) {
        .binary32 => @as(f64, std.fmt.parseFloat(f32, text) catch return error.NonFiniteOrBadFloat),
        .binary64 => std.fmt.parseFloat(f64, text) catch return error.NonFiniteOrBadFloat,
    };
    if (!std.math.isFinite(f)) return error.NonFiniteOrBadFloat;
    return f;
}

/// Round an exact rational to the nearest-even finite IEEE-754 float at `precision` (returned widened to f64).
pub fn rationalToNearestEven(arena: std.mem.Allocator, exact: Rational, precision: FloatPrecision) !f64 {
    if (exact.num.eqlZero()) return 0.0;
    const neg = !exact.num.isPositive();
    const u = try ulpExponent(arena, exact, precision);

    var num_scaled = try exact.num.clone();
    num_scaled.abs();
    var den_scaled = try exact.den.clone();
    if (u < 0) {
        try num_scaled.shiftLeft(&num_scaled, @intCast(-u));
    } else if (u > 0) {
        try den_scaled.shiftLeft(&den_scaled, @intCast(u));
    }

    var q = try std.math.big.int.Managed.init(arena);
    var r = try std.math.big.int.Managed.init(arena);
    try q.divFloor(&r, &num_scaled, &den_scaled);

    var two_r = try r.clone();
    try two_r.shiftLeft(&two_r, 1);
    const cmp = two_r.orderAbs(den_scaled);
    var q_u64: u64 = q.toInt(u64) catch return if (neg) -std.math.inf(f64) else std.math.inf(f64);
    if (cmp == .gt or (cmp == .eq and (q_u64 & 1) == 1)) {
        q_u64 += 1;
    }

    const out: f64 = switch (precision) {
        .binary32 => @as(f64, std.math.ldexp(@as(f32, @floatFromInt(q_u64)), u)),
        .binary64 => std.math.ldexp(@as(f64, @floatFromInt(q_u64)), u),
    };
    return if (neg) -out else out;
}

/// True iff the pinned displayed float value in `raw` equals the exact nearest-even rounding of `exact_text` at
/// `precision` (rejects contradictory pins where displayed rows and exact rationals disagree).
pub fn observedMatchesExactRounded(
    arena: std.mem.Allocator,
    raw: std.json.Value,
    exact_text: []const u8,
    precision: FloatPrecision,
) !bool {
    const exact = try parseRational(arena, exact_text);
    const got = parseObservedFloat(raw, precision, false) catch return false;
    const got_f64 = got orelse return false;
    const want_f64 = try rationalToNearestEven(arena, exact, precision);
    if (!std.math.isFinite(want_f64)) return false;
    if (got_f64 == 0.0 and want_f64 == 0.0) return true;
    return switch (precision) {
        .binary32 => @as(u32, @bitCast(@as(f32, @floatCast(got_f64)))) == @as(u32, @bitCast(@as(f32, @floatCast(want_f64)))),
        .binary64 => @as(u64, @bitCast(got_f64)) == @as(u64, @bitCast(want_f64)),
    };
}

/// Canonical exact-reference float-aggregate test (ruling 15781940):
/// True iff `|observed - exact| <= max_ulps * ulp(exact, precision)` evaluated in exact rational arithmetic.
pub fn observedWithinUlps(
    arena: std.mem.Allocator,
    raw: std.json.Value,
    exact_text: []const u8,
    precision: FloatPrecision,
    max_ulps: u32,
    text_numbers: bool,
) !bool {
    const exact = try parseRational(arena, exact_text);
    const observed_opt = parseObservedFloat(raw, precision, text_numbers) catch return false;
    const observed_f64 = observed_opt orelse return false;
    const dyadic: Dyadic = switch (precision) {
        .binary32 => dyadicFromF32(@floatCast(observed_f64)),
        .binary64 => dyadicFromF64(observed_f64),
    };
    const u = try ulpExponent(arena, exact, precision);

    if (dyadic.mantissa == 0) {
        var abs_p = try exact.num.clone();
        abs_p.abs();
        var bound = try std.math.big.int.Managed.initSet(arena, max_ulps);
        try bound.mul(&bound, &exact.den);
        if (u < 0) {
            try abs_p.shiftLeft(&abs_p, @intCast(-u));
        } else if (u > 0) {
            try bound.shiftLeft(&bound, @intCast(u));
        }
        return abs_p.orderAbs(bound) != .gt;
    }

    // Short-circuit gross exponent mismatches so extreme values never shift giant BigInts.
    const mag_u128: u128 = @abs(dyadic.mantissa);
    const obs_bits: i32 = @intCast(128 - @clz(mag_u128));
    const e_obs: i32 = dyadic.exp + obs_bits - 1;
    const e_exact_hi: i32 = u + precision.sigMinus1();
    if (e_obs > @max(e_exact_hi, u + 4) + 3) return false;
    if (!exact.num.eqlZero() and e_exact_hi > u + 4 and e_obs < e_exact_hi - 3) return false;

    const w: i32 = @min(@min(dyadic.exp, u), 0);
    var a_val = try std.math.big.int.Managed.initSet(arena, dyadic.mantissa);
    try a_val.mul(&a_val, &exact.den);
    const shift_a: usize = @intCast(dyadic.exp - w);
    if (shift_a > 0) try a_val.shiftLeft(&a_val, shift_a);

    var b_val = try exact.num.clone();
    const shift_b: usize = @intCast(-w);
    if (shift_b > 0) try b_val.shiftLeft(&b_val, shift_b);

    var diff = try std.math.big.int.Managed.init(arena);
    try diff.sub(&a_val, &b_val);
    diff.abs();

    var bound = try std.math.big.int.Managed.initSet(arena, max_ulps);
    try bound.mul(&bound, &exact.den);
    const shift_c: usize = @intCast(u - w);
    if (shift_c > 0) try bound.shiftLeft(&bound, shift_c);

    return diff.orderAbs(bound) != .gt;
}

/// Finite binary64 values in numerical order, with both zeros at rank zero.
fn floatRank(x: f64) i65 {
    const magnitude: i65 = @as(u64, @bitCast(@abs(x)));
    return if (x < 0) -magnitude else magnitude;
}

pub fn withinUlps(x: f64, y: f64, max_ulps: u32) bool {
    if (x == y) return true;
    if (!std.math.isFinite(x) or !std.math.isFinite(y)) return false;
    return @abs(floatRank(x) - floatRank(y)) <= max_ulps;
}

test "ULP distance spans binade and zero boundaries" {
    const adjacent: f64 = @bitCast(@as(u64, @bitCast(@as(f64, 123456.5))) - 1);
    try std.testing.expect(withinUlps(123456.5, adjacent, 1));
    try std.testing.expect(!withinUlps(123456.5, adjacent, 0));
    const tiny: f64 = @bitCast(@as(u64, 1));
    try std.testing.expect(withinUlps(-tiny, tiny, 2));
    try std.testing.expect(!withinUlps(-tiny, tiny, 1));
    try std.testing.expect(!withinUlps(std.math.inf(f64), std.math.floatMax(f64), 1));
    try std.testing.expect(!withinUlps(1.0, 1.0000001, 32));
}

test "exact rational ULP bound handles exact 4 pass, 5 fail, FLOAT vs DOUBLE, and binade boundaries" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    // 1.0 in binary64: ulp(1.0) = 2^-52. Exactly +4/-4 ULP pass; +5/-5 ULP fail.
    const one_bits: u64 = @bitCast(@as(f64, 1.0));
    const plus4_f64: f64 = @bitCast(one_bits + 4);
    const plus5_f64: f64 = @bitCast(one_bits + 5);
    try testing.expect(try observedWithinUlps(a, .{ .float = plus4_f64 }, "1/1", .binary64, 4, false));
    try testing.expect(!try observedWithinUlps(a, .{ .float = plus5_f64 }, "1/1", .binary64, 4, false));

    // Exact-rational midpoint boundary: exact = 1 + 2/5 * 2^-52 (rounds to 1.0).
    // 1.0 - 4*2^-53? Wait: below 1.0, step is 2^-53; 1.0 - 8*2^-53 = 1 - 4*2^-52 is 4.4 ULP from exact -> MUST FAIL!
    // (Whereas naive rounded-pin 1.0 ± 4 steps would have misclassified it.)
    const exact_above = "22517998136852482/22517998136852480"; // 1 + 0.4 * 2^-52
    const minus4_steps: f64 = @bitCast(one_bits - 8); // 1 - 4 * 2^-52 -> distance 4.4 * 2^-52 > 4 ULP
    const minus3_steps: f64 = @bitCast(one_bits - 7); // 1 - 3.5 * 2^-52 -> distance 3.9 * 2^-52 <= 4 ULP
    try testing.expect(!try observedWithinUlps(a, .{ .float = minus4_steps }, exact_above, .binary64, 4, false));
    try testing.expect(try observedWithinUlps(a, .{ .float = minus3_steps }, exact_above, .binary64, 4, false));

    // Binade crossing just below 1.0: exact = 1 - 3/8 * 2^-53 (ulp(exact) = 2^-53, rounds to 1.0).
    // 1.0 + 1*2^-52 = 1 + 2*2^-53 (distance 2.375 ulp -> PASS);
    // 1.0 + 2*2^-52 = 1 + 4*2^-53 (distance 4.375 ulp -> FAIL, even though only 2 f64 steps above rounded 1.0!).
    const just_below_one = "72057594037927933/72057594037927936"; // 1 - 3/8 * 2^-53
    const one_plus_1f64: f64 = @bitCast(one_bits + 1);
    const one_plus_2f64: f64 = @bitCast(one_bits + 2);
    try testing.expect(try observedWithinUlps(a, .{ .float = one_plus_1f64 }, just_below_one, .binary64, 4, false));
    try testing.expect(!try observedWithinUlps(a, .{ .float = one_plus_2f64 }, just_below_one, .binary64, 4, false));

    // Typed binary32 (FLOAT) precision: ulp(1.0f32) = 2^-23.
    const one_f32_bits: u32 = @bitCast(@as(f32, 1.0));
    const f32_plus4: f32 = @bitCast(one_f32_bits + 4);
    const f32_plus5: f32 = @bitCast(one_f32_bits + 5);
    try testing.expect(try observedWithinUlps(a, .{ .float = @as(f64, f32_plus4) }, "1/1", .binary32, 4, false));
    try testing.expect(!try observedWithinUlps(a, .{ .float = @as(f64, f32_plus5) }, "1/1", .binary32, 4, false));
    // A value 4 f32-ULP away MUST FAIL when declared DOUBLE (binary64).
    try testing.expect(!try observedWithinUlps(a, .{ .float = @as(f64, f32_plus4) }, "1/1", .binary64, 4, false));

    // Zero, subnormal, non-finite, null, and text_numbers handling.
    const sub4: f64 = @bitCast(@as(u64, 4));
    const sub5: f64 = @bitCast(@as(u64, 5));
    try testing.expect(try observedWithinUlps(a, .{ .float = sub4 }, "0", .binary64, 4, false));
    try testing.expect(!try observedWithinUlps(a, .{ .float = sub5 }, "0", .binary64, 4, false));
    try testing.expect(try observedWithinUlps(a, .{ .float = -0.0 }, "0", .binary64, 4, false));
    try testing.expect(!try observedWithinUlps(a, .{ .float = std.math.inf(f64) }, "1/1", .binary64, 4, false));
    try testing.expect(!try observedWithinUlps(a, .null, "1/1", .binary64, 4, false));
    try testing.expect(!try observedWithinUlps(a, .{ .string = "1.0" }, "1/1", .binary64, 4, false));
    try testing.expect(try observedWithinUlps(a, .{ .string = "1.0" }, "1/1", .binary64, 4, true));

    // Sealed PDS-H Q1 candidate value (0.9396 ULP from exact): PASS under 4 ULP, FAIL under 0 ULP.
    try testing.expect(try observedWithinUlps(
        a,
        .{ .number_string = "0.050001024786598104" },
        "320079215903470933709309/6401453115602194281791488",
        .binary64,
        4,
        false,
    ));
    try testing.expect(!try observedWithinUlps(
        a,
        .{ .number_string = "0.050001024786598104" },
        "320079215903470933709309/6401453115602194281791488",
        .binary64,
        0,
        false,
    ));

    // Direct rational peer comparison: 4 ULP pass, 5 ULP fail.
    const r0 = try parseRational(a, "1/1");
    const r4 = try parseRational(a, "4503599627370500/4503599627370496"); // 1 + 4 * 2^-52
    const r5 = try parseRational(a, "4503599627370501/4503599627370496"); // 1 + 5 * 2^-52
    try testing.expect(try rationalsWithinUlps(a, r0, r4, .binary64, 4));
    try testing.expect(!try rationalsWithinUlps(a, r0, r5, .binary64, 4));

    // Exact nearest-even pin consistency check (catches contradictory pins like row=1.0 vs exact=2).
    try testing.expect(try observedMatchesExactRounded(a, .{ .number_string = "0.0500010247865981" }, "320079215903470933709309/6401453115602194281791488", .binary64));
    try testing.expect(!try observedMatchesExactRounded(a, .{ .number_string = "0.050001024786598104" }, "320079215903470933709309/6401453115602194281791488", .binary64));
    try testing.expect(!try observedMatchesExactRounded(a, .{ .number_string = "1.0" }, "2", .binary64));
    // Halfway tie to even: 1 + 0.5*2^-52 rounds to 1.0 (even); 1 + 1.5*2^-52 rounds to 1 + 2*2^-52 (even).
    try testing.expect(try observedMatchesExactRounded(a, .{ .float = 1.0 }, "9007199254740993/9007199254740992", .binary64));
    try testing.expect(try observedMatchesExactRounded(a, .{ .float = @as(f64, @bitCast(one_bits + 2)) }, "9007199254740995/9007199254740992", .binary64));
    // Binade rollover: 1 - 0.25*2^-53 rounds up to 1.0.
    try testing.expect(try observedMatchesExactRounded(a, .{ .float = 1.0 }, "36028797018963967/36028797018963968", .binary64));

    // Exact decimal equality without narrowing (handles subnormals and extreme exponents safely).
    try testing.expect(try exactDecimalEqual(a, "1.0", "1.00"));
    try testing.expect(!try exactDecimalEqual(a, "1.00000001", "1.0"));
    try testing.expect(try exactDecimalEqual(a, "5e-324", "5.0e-324"));
    try testing.expect(!try exactDecimalEqual(a, "5e-324", "1e-323"));
    try testing.expect(try exactDecimalEqual(a, "1e308", "1.0E+308"));

    // Arbitrary-scale decimal formatting must never overflow a fixed stack buffer (subnormals & beyond).
    const sub_neg = try exactNumber("-2.5e-323");
    const sub_pos = try exactNumber("2.5e-323");
    const c_neg = try canon(a, sub_neg);
    const c_pos = try canon(a, sub_pos);
    try testing.expect(std.mem.startsWith(u8, c_neg, "d-0.0000"));
    try testing.expect(std.mem.endsWith(u8, c_neg, "25"));
    try testing.expectEqual(@as(usize, 1 + 1 + 2 + 324), c_neg.len);
    try testing.expect(std.mem.startsWith(u8, c_pos, "d0.0000"));
    try testing.expectEqual(@as(usize, 1 + 2 + 324), c_pos.len);

    // Beyond subnormal scale (scale=1024 and scale=4096) formats cleanly via decTextAlloc/canon/exactKey/decToFloat.
    const tiny_1024: Val = .{ .dec = .{ .unscaled = -7, .scale = 1024 } };
    const t1024 = try decTextAlloc(a, tiny_1024.dec);
    try testing.expectEqual(@as(usize, 1 + 2 + 1024), t1024.len);
    try testing.expect(std.mem.endsWith(u8, t1024, "0007"));
    var nan_idx: usize = 0;
    const x1024 = try exactKey(a, tiny_1024, &nan_idx);
    try testing.expectEqual(@as(usize, 1 + t1024.len), x1024.len);
    try testing.expectEqual(@as(f64, -2.5e-323), decToFloat(sub_neg.dec));
    try testing.expectEqual(@as(f64, 0.0), decToFloat(tiny_1024.dec));
}

/// A key under which equal values compare equal and sort together.
pub fn canon(arena: std.mem.Allocator, v: Val) ![]const u8 {
    return switch (v) {
        .null => "n",
        .boolean => |b| if (b) "b1" else "b0",
        .int => |n| std.fmt.allocPrint(arena, "i{d}", .{n}),
        .dec => |d| std.fmt.allocPrint(arena, "d{s}", .{try decTextAlloc(arena, d)}),
        .float => |f| std.fmt.allocPrint(arena, "f{e}", .{f}),
        .text => |s| std.fmt.allocPrint(arena, "s{s}", .{s}),
        .nested => |j| blk: {
            var out: std.Io.Writer.Allocating = .init(arena);
            try canonJson(&out.writer, j);
            break :blk std.fmt.allocPrint(arena, "j{s}", .{out.written()});
        },
        .special => |x| std.fmt.allocPrint(arena, "s{s}", .{x.token()}),
    };
}

fn canonJson(w: *std.Io.Writer, v: std.json.Value) !void {
    switch (v) {
        .array => |xs| {
            try w.writeByte('[');
            for (xs.items, 0..) |x, i| {
                if (i != 0) try w.writeByte(',');
                try canonJson(w, x);
            }
            try w.writeByte(']');
        },
        .object => |xs| {
            var keys: std.ArrayList([]const u8) = .empty;
            defer keys.deinit(std.heap.page_allocator);
            var it = xs.iterator();
            while (it.next()) |e| try keys.append(std.heap.page_allocator, e.key_ptr.*);
            std.mem.sort([]const u8, keys.items, {}, lessText);
            try w.writeByte('{');
            for (keys.items, 0..) |k, i| {
                if (i != 0) try w.writeByte(',');
                try w.print("{s}:", .{k});
                try canonJson(w, xs.get(k).?);
            }
            try w.writeByte('}');
        },
        else => {
            const s = scalarOf(v) catch return error.WriteFailed;
            switch (s) {
                .null => try w.writeAll("null"),
                .boolean => |b| try w.writeAll(if (b) "true" else "false"),
                .int => |n| try w.print("{d}", .{n}),
                .dec => |d| try writeDec(w, d),
                .float => |f| try w.print("{e}", .{f}),
                .text => |t| try w.print("\"{s}\"", .{t}),
                .special => |x| try w.print("\"{s}\"", .{x.token()}),
                .nested => unreachable,
            }
        },
    }
}

pub fn lessText(_: void, a: []const u8, b: []const u8) bool {
    return std.mem.order(u8, a, b) == .lt;
}

/// The exact mean of `total` over `n`, rounded half away from zero at `scale`; null over no values.
pub fn decimalMean(total: Val, n: Val, scale: u16) !Val {
    const count: Big = switch (n) {
        .int => |c| c,
        .null => return .null,
        else => return error.BadMean,
    };
    if (count == 0) return .null;
    const exact = if (total == .text) try exactNumber(total.text) else total;
    const sum: Dec = switch (exact) {
        .int => |x| .{ .unscaled = x, .scale = 0 },
        .dec => |d| d,
        .null => return .null,
        else => return error.BadMean,
    };
    const num = try std.math.mul(Big, @intCast(@abs(sum.unscaled)), try pow10(scale));
    const den = try std.math.mul(Big, try pow10(sum.scale), @intCast(@abs(count)));
    const m = @divFloor(try std.math.add(Big, try std.math.mul(Big, 2, num), den), try std.math.mul(Big, 2, den));
    const negative = (sum.unscaled < 0) != (count < 0);
    return normalizeDec(if (negative) -m else m, scale);
}

fn pow10(n: u16) !Big {
    var x: Big = 1;
    for (0..n) |_| x = try std.math.mul(Big, x, 10);
    return x;
}

/// A row of keys, compared and sorted as one.
pub fn rowKey(arena: std.mem.Allocator, row: []const Val) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    for (row) |v| {
        const k = try canon(arena, v);
        try out.print(arena, "{d}:{s}|", .{ k.len, k });
    }
    return out.items;
}

/// Equal multisets of rows: the sorted `canon` keys must be identical.
pub fn sameMultiset(arena: std.mem.Allocator, got: []const []const Val, want: []const []const Val) !?[]const u8 {
    if (got.len != want.len) return try std.fmt.allocPrint(arena, "zpq={d} rows oracle={d}", .{ got.len, want.len });
    const a = try sortedKeys(arena, got, rowKey);
    const b = try sortedKeys(arena, want, rowKey);
    for (a, b) |x, y| if (!std.mem.eql(u8, x, y)) return try std.fmt.allocPrint(arena, "row zpq={s} oracle={s}", .{
        clip(x),
        clip(y),
    });
    return null;
}

/// Equal rows in order: each pair's `canon` keys must be identical.
pub fn sameOrdered(arena: std.mem.Allocator, got: []const []const Val, want: []const []const Val) !?[]const u8 {
    if (got.len != want.len) return try std.fmt.allocPrint(arena, "zpq={d} rows oracle={d}", .{ got.len, want.len });
    for (got, want) |g, w| {
        const x = try rowKey(arena, g);
        const y = try rowKey(arena, w);
        if (!std.mem.eql(u8, x, y)) return try std.fmt.allocPrint(
            arena,
            "row zpq={s} oracle={s}",
            .{ clip(x), clip(y) },
        );
    }
    return null;
}

/// Raw value equality, as Python's `==` on the values the old comparer held: numbers by exact value across
/// integer, DECIMAL and binary float; NaN equal to nothing (`nan` numbers each NaN apart); other values by type.
pub fn exactKey(arena: std.mem.Allocator, v: Val, nan: *usize) ![]const u8 {
    return switch (v) {
        .int => |n| std.fmt.allocPrint(arena, "x{d}", .{n}),
        .dec => |d| std.fmt.allocPrint(arena, "x{s}", .{try decTextAlloc(arena, d)}),
        .float => |f| std.fmt.allocPrint(arena, "x{s}", .{try exactFloatText(arena, f)}),
        .special => |x| switch (x) {
            .nan => blk: {
                nan.* += 1;
                break :blk std.fmt.allocPrint(arena, "nan#{d}", .{nan.*});
            },
            else => std.fmt.allocPrint(arena, "f{s}", .{x.token()}),
        },
        else => canon(arena, v),
    };
}

/// Equal multisets (or, `ordered`, sequences) of rows under `exactKey`.
pub fn exactRows(
    arena: std.mem.Allocator,
    got: []const []const Val,
    want: []const []const Val,
    ordered: bool,
) !?[]const u8 {
    if (got.len != want.len) return try std.fmt.allocPrint(arena, "zpq={d} rows truth={d}", .{ got.len, want.len });
    var nan: usize = 0;
    const a = try arena.alloc([]const u8, got.len);
    const b = try arena.alloc([]const u8, want.len);
    for (got, 0..) |r, i| a[i] = try exactRowKey(arena, r, &nan);
    for (want, 0..) |r, i| b[i] = try exactRowKey(arena, r, &nan);
    if (!ordered) {
        std.mem.sort([]const u8, a, {}, lessText);
        std.mem.sort([]const u8, b, {}, lessText);
    }
    for (a, b) |x, y| if (!std.mem.eql(u8, x, y)) return try std.fmt.allocPrint(arena, "row zpq={s} truth={s}", .{
        clip(x),
        clip(y),
    });
    return null;
}

fn exactRowKey(arena: std.mem.Allocator, row: []const Val, nan: *usize) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    for (row) |v| {
        const k = try exactKey(arena, v, nan);
        try out.print(arena, "{d}:{s}|", .{ k.len, k });
    }
    return out.items;
}

/// The exact decimal value of a binary float: m * 2^e is m * 5^-e / 10^-e when e < 0, which is finite.
pub fn exactFloatText(arena: std.mem.Allocator, f: f64) ![]const u8 {
    const bits: u64 = @bitCast(f);
    const negative = bits >> 63 == 1;
    const biased: i32 = @intCast((bits >> 52) & 0x7ff);
    var mantissa: u64 = bits & ((1 << 52) - 1);
    var exp: i32 = undefined;
    if (biased == 0) {
        exp = -1074;
    } else {
        mantissa |= 1 << 52;
        exp = biased - 1075;
    }
    if (mantissa == 0) return "0";
    while (mantissa & 1 == 0) {
        mantissa >>= 1;
        exp += 1;
    }
    var n = try std.math.big.int.Managed.initSet(arena, mantissa);
    var scale: usize = 0;
    if (exp >= 0) {
        try n.shiftLeft(&n, @intCast(exp));
    } else {
        scale = @intCast(-exp);
        var five = try std.math.big.int.Managed.initSet(arena, 5);
        try five.pow(&five, @intCast(scale));
        try n.mul(&n, &five);
    }
    const digits = try n.toString(arena, 10, .lower);
    return pointText(arena, negative, digits, scale);
}

/// `digits` with the point `scale` places from the right, in `decText`'s form.
fn pointText(arena: std.mem.Allocator, negative: bool, digits: []const u8, scale: usize) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    if (negative) try out.append(arena, '-');
    if (scale == 0) {
        try out.appendSlice(arena, digits);
    } else if (digits.len <= scale) {
        try out.appendSlice(arena, "0.");
        try out.appendNTimes(arena, '0', scale - digits.len);
        try out.appendSlice(arena, digits);
    } else {
        try out.appendSlice(arena, digits[0 .. digits.len - scale]);
        try out.append(arena, '.');
        try out.appendSlice(arena, digits[digits.len - scale ..]);
    }
    return out.items;
}

fn sortedKeys(arena: std.mem.Allocator, rows: []const []const Val, comptime key: anytype) ![]const []const u8 {
    const keys = try arena.alloc([]const u8, rows.len);
    for (rows, 0..) |r, i| keys[i] = try key(arena, r);
    std.mem.sort([]const u8, keys, {}, lessText);
    return keys;
}

fn clip(s: []const u8) []const u8 {
    return s[0..@min(s.len, 300)];
}

/// A value for messages.
pub fn show(arena: std.mem.Allocator, v: Val) []const u8 {
    return canon(arena, v) catch "?";
}

const testing = std.testing;

fn zv(text: []const u8, lane: Lane) !Val {
    const v = try parse(testing.allocator, text);
    return fromZpq(v, lane);
}

test "the comparator cases each rule exists for" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const P = struct {
        fn z(arena: std.mem.Allocator, text: []const u8, lane: Lane) !Val {
            return fromZpq(try parse(arena, text), lane);
        }
        fn o(arena: std.mem.Allocator, text: []const u8, t: []const u8) !Val {
            return fromOracle(try parse(arena, text), t);
        }
    };
    const big = "9223372036854775809";
    const cases = [_]struct { got: Val, want: Val, expect: bool }{
        .{ .got = .null, .want = .null, .expect = true },
        .{ .got = .{ .int = 0 }, .want = .null, .expect = false }, // an empty SUM is NULL, not 0
        .{ .got = .null, .want = .{ .int = 0 }, .expect = false },
        .{ .got = .{ .text = "" }, .want = .null, .expect = false },
        .{
            .got = try P.z(a, big, .plain),
            .want = try P.o(a, "\"9223372036854775808\"", "DECIMAL(38,0)"),
            .expect = false,
        },
        .{ .got = try P.z(a, big, .plain), .want = try P.o(a, "\"" ++ big ++ "\"", "HUGEINT"), .expect = true },
        .{ .got = try P.z(a, "9007199254740992.1", laneOf("BIGINT")), .want = try P.o(a, "9007199254740992", "BIGINT"), .expect = false },
        .{ .got = try P.z(a, "6", .plain), .want = try P.o(a, "\"6\"", "DECIMAL(10,0)"), .expect = true },
        .{ .got = try P.z(a, "1.10", .exact), .want = try P.o(a, "\"1.1\"", "DECIMAL(5,2)"), .expect = true },
        .{
            .got = try P.z(a, "12345678901234567.01", .exact),
            .want = try P.o(
                a,
                "\"12345678901234567.02\"",
                "DECIMAL(19,2)",
            ),
            .expect = false,
        },
        .{
            .got = try P.z(a, "12345678901234567890123456789.01", .exact),
            .want = try P.o(
                a,
                "\"12345678901234567890123456789.02\"",
                "DECIMAL(38,2)",
            ),
            .expect = false,
        },
        .{ .got = try P.z(a, "1.1", .plain), .want = try P.o(a, "1.10", "DOUBLE"), .expect = true },
        .{ .got = try P.z(a, "100.00001", .plain), .want = try P.o(a, "100.0", "DOUBLE"), .expect = false },
        .{ .got = try P.z(a, "100.1", .plain), .want = try P.o(a, "100.0", "DOUBLE"), .expect = false },
        .{ .got = try P.z(a, "NaN", .plain), .want = try P.o(a, "NaN", "DOUBLE"), .expect = true },
        .{ .got = try P.z(a, "Infinity", .plain), .want = try P.o(a, "Infinity", "DOUBLE"), .expect = true },
        .{ .got = try P.z(a, "Infinity", .plain), .want = try P.o(a, "-Infinity", "DOUBLE"), .expect = false },
        .{ .got = try P.z(a, "true", .plain), .want = try P.o(a, "1", "INTEGER"), .expect = false },
        .{ .got = try P.z(a, "false", .plain), .want = try P.o(a, "0", "INTEGER"), .expect = false },
        .{ .got = try P.z(a, "true", .plain), .want = try P.o(a, "true", "BOOLEAN"), .expect = true },
        .{
            .got = try P.z(a, "\"2020-01-01 00:00:00.0995\"", .plain),
            .want = try P.o(
                a,
                "\"2020-01-01 00:00:00.099\"",
                "TIMESTAMP",
            ),
            .expect = false,
        },
    };
    for (cases, 0..) |c, i| {
        errdefer std.debug.print("case {d}\n", .{i});
        try testing.expectEqual(c.expect, same(c.got, c.want));
        try testing.expectEqual(c.expect, std.mem.eql(u8, try canon(a, c.got), try canon(a, c.want)));
    }
    try testing.expect(!std.mem.eql(u8, try canon(a, try P.z(a, "0.30000000000000004", .plain)), try canon(a, try P.z(a, "0.3", .plain))));
}

test "decimal means round half away from zero at the result's scale" {
    var buf: [200]u8 = undefined;
    const cases = [_]struct { sum: Val, n: i64, scale: u16, want: []const u8 }{
        .{ .sum = .{ .int = 5 }, .n = 2, .scale = 0, .want = "3" },
        .{ .sum = .{ .int = -5 }, .n = 2, .scale = 0, .want = "-3" },
        .{ .sum = .{ .dec = .{ .unscaled = 1, .scale = 2 } }, .n = 3, .scale = 4, .want = "0.0033" },
        .{ .sum = .{ .dec = .{ .unscaled = 2, .scale = 2 } }, .n = 3, .scale = 4, .want = "0.0067" },
        .{ .sum = .{ .dec = .{ .unscaled = 5, .scale = 1 } }, .n = 1, .scale = 3, .want = "0.5" },
    };
    for (cases) |c| {
        const got = try decimalMean(c.sum, .{ .int = c.n }, c.scale);
        const text = switch (got) {
            .int => |n| try std.fmt.bufPrint(&buf, "{d}", .{n}),
            .dec => |d| decText(&buf, d),
            else => unreachable,
        };
        try testing.expectEqualStrings(c.want, text);
    }
    try testing.expect(try decimalMean(.null, .{ .int = 0 }, 2) == .null);
    // 38 nines over 1 at scale 4 still fits
    const nines = try exactNumber("99999999999999999999999999999999999999");
    _ = try decimalMean(nines, .{ .int = 1 }, 38);
}

test "bare non-finite tokens become floats, distinct from the strings that spell them" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const v = try parse(a, "[NaN,\"NaN\",-Infinity,Infinity,\"a\\\"NaN\"]");
    const items = v.array.items;
    try testing.expect((try fromZpq(items[0], .plain)) == .special);
    try testing.expectEqualStrings("NaN", (try fromZpq(items[1], .plain)).text);
    try testing.expect((try fromZpq(items[2], .plain)).special == .neg_inf);
    try testing.expect((try fromZpq(items[3], .plain)).special == .pos_inf);
    try testing.expectEqualStrings("a\"NaN", (try fromZpq(items[4], .plain)).text);
    // The policy still lets a float NaN equal the token text, as the old comparer did.
    try testing.expect(same(try fromZpq(items[0], .plain), try fromZpq(items[1], .plain)));
}

test "raw equality is exact: a binary 0.1 is not the DECIMAL 0.1, and NaN equals nothing" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const dec01 = try exactNumber("0.1");
    try testing.expect((try exactRows(a, &.{&.{dec01}}, &.{&.{Val{ .float = 0.1 }}}, true)) != null);
    try testing.expect((try exactRows(a, &.{&.{try exactNumber("1.5")}}, &.{&.{Val{ .float = 1.5 }}}, true)) == null);
    try testing.expect((try exactRows(
        a,
        &.{&.{try exactNumber("0.1000000000000000055511151231257827021181583404541015625")}},
        &.{&.{Val{ .float = 0.1 }}},
        true,
    )) == null);
    try testing.expect((try exactRows(
        a,
        &.{&.{Val{ .special = .nan }}},
        &.{&.{Val{ .special = .nan }}},
        true,
    )) != null);
    try testing.expect((try exactRows(
        a,
        &.{&.{Val{ .special = .pos_inf }}},
        &.{&.{Val{ .special = .pos_inf }}},
        true,
    )) == null);
    try testing.expectEqualStrings("-0.000244140625", try exactFloatText(a, -0.000244140625));
}

test "nested values compare structurally and by exact number" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    try testing.expect(jsonEqual(
        try parse(a, "{\"x\":1.50,\"y\":[1,null]}"),
        try parse(a, "{\"y\":[1,null],\"x\":1.5}"),
    ));
    try testing.expect(!jsonEqual(try parse(a, "[1,2]"), try parse(a, "[2,1]")));
    try testing.expect(!jsonEqual(try parse(a, "{\"x\":1}"), try parse(a, "{\"x\":\"1\"}")));
    // A list's type name begins with its element type's: the value decides, so BIGINT[] is not an integer.
    const list = try fromOracle(try parse(a, "[0,null,3]"), "BIGINT[]");
    try testing.expect(list == .nested and same(list, try fromOracle(try parse(a, "[0,null,3]"), "BIGINT[]")));
    try testing.expect(!same(list, try fromOracle(try parse(a, "[0,null,4]"), "BIGINT[]")));
    _ = zv;
}

test "answer values and written types are exact" {
    try testing.expect(!same(.null, .{ .text = "" }));
    try testing.expect(!same(.null, .{ .text = "NULL" }));
    try testing.expect(same(.null, .null));
    try testing.expect(!same(.{ .int = 1000000000 }, .{ .int = 1000000001 }));
    try testing.expect(!same(try exactNumber("1.50"), try exactNumber("1.51")));
    try testing.expect(same(try exactNumber("1.50"), try exactNumber("1.5")));
}

test "a wide integer converts to the f64 an exact conversion gives, ties and sticky bits included" {
    const two = @as(Big, 1);
    const cases = [_]Big{
        0,                -7,
        (two << 127) - 1, -(two << 127),
        (two << 200) + 1, (two << 200) + (two << 147), // a tie, rounded to even
        (two << 200) + (two << 147) + 1, // above the tie: up
        -((two << 300) + (two << 247) + 3),
        (two << 510) - 1,
    };
    for (cases) |n| {
        if (@import("builtin").cpu.arch == .x86_64) {
            try testing.expectEqual(@as(f64, @floatFromInt(n)), bigToFloat(n));
        }
    }
    try testing.expectEqual(std.math.ldexp(@as(f64, 1), 200), bigToFloat((two << 200) + (two << 147)));
    const up = std.math.ldexp(@as(f64, 1), 200) + std.math.ldexp(@as(f64, 1), 148);
    try testing.expectEqual(up, bigToFloat((two << 200) + (two << 147) + 1));
}
