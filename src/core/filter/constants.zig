//! What a constant in a condition is to the column beside it: the text of a number, date, time or UUID read exactly, and
//! the comparison of stored values that has the same answer for every one of them.
//!
//! A constant that no stored value equals (a fraction beside an integer, a nanosecond beside microseconds) isn't rounded:
//! the comparison is moved to its neighbour (`ast.exactLeaf`), so evaluation, statistics and Bloom filters stay exact.

const std = @import("std");
const ast = @import("ast.zig");
const syntax = @import("../expr/syntax.zig");
const calendar = @import("../expr/calendar.zig");
const digitsEnd = @import("../expr/number_text.zig").digitsEnd;

pub const Error = error{BadValue} || std.mem.Allocator.Error;

const ns_per_s: i128 = 1_000_000_000;

pub const ns_per_day: i128 = 86_400 * ns_per_s;

/// A literal the SQL front end typed (`DATE '1998-09-02'`, `TIMESTAMP '1998-09-02 10:00:00'`, `DECIMAL '0.06'`): the
/// kind and the text between its quotes, already canonical (microsecond timestamps, decimals at their scale).
pub const TypedLiteral = struct { kind: enum { date, timestamp, decimal }, text: []const u8 };

pub fn typedLiteral(val_str: []const u8) ?TypedLiteral {
    inline for (.{ .{ "DATE ", .date }, .{ "TIMESTAMP ", .timestamp }, .{ "DECIMAL ", .decimal } }) |t| {
        if (val_str.len > t[0].len + 1 and std.mem.startsWith(u8, val_str, t[0]) and val_str[t[0].len] == '\'' and
            val_str[val_str.len - 1] == '\'')
            return .{ .kind = t[1], .text = val_str[t[0].len + 1 .. val_str.len - 1] };
    }
    return null;
}

/// Whether a typed literal (`ns` since the epoch) converts to a timestamp column's type, which DuckDB does before it
/// compares: a DATE to TIMESTAMP (microseconds in an i64) and either to TIMESTAMP_NS (nanoseconds in one). A TIMESTAMP
/// literal's own range was checked where it was folded, and a DATE column compares dates as they are.
pub fn convertsToColumn(ns: i128, date_literal: bool, ns_per_tick: i128) bool {
    if (ns_per_tick == ns_per_day) return true;
    const limit: i128 = std.math.maxInt(i64);
    if (ns_per_tick == 1 and (ns <= -limit or ns >= limit)) return false;
    const us = @divFloor(ns, 1000);
    return !date_literal or (us > -limit and us < limit);
}

/// `24.00` as `24`, `-7.0` as `-7`; a value with a nonzero fraction, or no point, is returned as it is.
pub fn wholeNumberText(text: []const u8) []const u8 {
    const dot = std.mem.indexOfScalar(u8, text, '.') orelse return text;
    for (text[dot + 1 ..]) |ch| if (ch != '0') return text;
    return text[0..dot];
}

pub const ScaledLiteral = struct { floor: i256, inexact: bool };

/// A decimal literal (`-12.50`, `7`, `1.5e3`) times 10^`scale`: its floor and whether that dropped a fraction. A
/// magnitude no DECIMAL holds (past 10^40) stands as ±10^40, which compares with every stored value as it would.
pub fn scaledLiteral(text: []const u8, scale: i32) Error!ScaledLiteral {
    var s = text;
    const neg = s.len > 0 and s[0] == '-';
    if (s.len > 0 and (s[0] == '-' or s[0] == '+')) s = s[1..];
    var exp: i64 = 0;
    if (std.mem.indexOfAny(u8, s, "eE")) |e| {
        exp = std.fmt.parseInt(i32, s[e + 1 ..], 10) catch return error.BadValue;
        s = s[0..e];
    }
    const dot = std.mem.indexOfScalar(u8, s, '.');
    const int_part = if (dot) |d| s[0..d] else s;
    const frac_part = if (dot) |d| s[d + 1 ..] else "";
    if (digitsEnd(int_part, 0) != int_part.len or digitsEnd(frac_part, 0) != frac_part.len) return error.BadValue;
    var mant: i256 = 0;
    var digits: i64 = 0;
    var any_digit = false;
    var frac_digits: i64 = 0;
    for ([_][]const u8{ int_part, frac_part }, 0..) |part, pi| for (part) |c| {
        // A `_` between digits separates them, as the integer and float lanes read it; `digitsEnd` says where one may be.
        if (c == '_') continue;
        if (c < '0' or c > '9') return error.BadValue;
        any_digit = true;
        frac_digits += @intCast(pi);
        if (mant == 0 and c == '0') continue;
        digits += 1;
        if (digits > 76) return error.BadValue;
        mant = mant * 10 + (c - '0');
    };
    if (!any_digit) return error.BadValue;
    if (mant == 0) return .{ .floor = 0, .inexact = false };
    const shift = exp + scale - frac_digits;
    const huge = pow10Wide(40);
    var q: i256 = undefined;
    var r: i256 = 0;
    if (shift >= 0) {
        q = if (digits + shift > 40) huge else mant * pow10Wide(@intCast(shift));
    } else if (-shift > digits) {
        q = 0;
        r = mant;
    } else {
        const p = pow10Wide(@intCast(-shift));
        q = @divTrunc(mant, p);
        r = @rem(mant, p);
    }
    return .{ .floor = if (neg) -q - @intFromBool(r != 0) else q, .inexact = r != 0 };
}

fn pow10Wide(n: u32) i256 {
    var p: i256 = 1;
    for (0..n) |_| p *= 10;
    return p;
}

/// An integer column's literal: whole digits or a decimal fraction, read exactly (`scaledLiteral`, which reads `1_000`
/// as `parseInt` did). An exponent makes a DOUBLE, and DuckDB compares the column as one: an INT32 converts exactly, and
/// so does a wider column up to 2^53, so the literal read as the double it is (its floor and whether a fraction fell)
/// answers alike. Past 2^53 a wide column's conversion rounds, which an exact comparison does not do: refused.
pub fn integerLiteral(text: []const u8, wide: bool) Error!ScaledLiteral {
    if (std.mem.indexOfAny(u8, text, "eE") == null) return scaledLiteral(text, 0);
    const d = std.fmt.parseFloat(f64, text) catch return error.BadValue;
    // A literal past the double range is infinity, as DuckDB reads `1e400`: every value is below it (or above `-1e400`),
    // whatever the column's width, as past 10^40 below.
    if (!std.math.isFinite(d)) return .{ .floor = if (d < 0) -pow10Wide(40) else pow10Wide(40), .inexact = false };
    if (wide and @abs(d) >= 9007199254740992.0) return error.BadValue;
    const fl = @floor(d);
    // As `scaledLiteral` has a magnitude no DECIMAL holds (and a float converts to an i128 where it is one).
    if (@abs(fl) >= 1e38) return .{ .floor = if (fl < 0) -pow10Wide(40) else pow10Wide(40), .inexact = false };
    const whole: i128 = @intFromFloat(fl);
    return .{ .floor = whole, .inexact = fl != d };
}

/// A comparison of an integer column of type `T` with a literal that is exact or has a fraction, or lies past `T`'s
/// range: the integer comparison with the same answer for every stored value (`ast.exactLeaf`), as DuckDB compares the
/// column with the DECIMAL the literal is.
pub fn integerLeaf(comptime T: type, col_idx: usize, op: ast.Operator, val_str: []const u8) Error!ast.Leaf(T) {
    const lit = try integerLiteral(val_str, @bitSizeOf(T) > 32);
    return ast.exactLeaf(T, col_idx, op, lit.floor, lit.inexact);
}

/// Unsigned columns compare as u64. They hold only 0..2^64-1, so a literal outside that range has a constant answer
/// for every non-null row (`u > -1` holds, `u = -1` never does); fold it into a leaf that is always true (`>= 0`) or
/// always false (`< 0`) so evaluation and pruning need no out-of-range case.
pub fn unsignedLeaf(col_idx: usize, op: ast.Operator, val_str: []const u8) Error!ast.Leaf(u64) {
    const lit = try integerLiteral(val_str, true);
    // A fraction lies between two integers, so no value equals it, and `>` / `<=` the integer below it say the rest.
    if (lit.inexact and (op == .Eq or op == .NotEq))
        return .{ .col_idx = col_idx, .op = if (op == .NotEq) .GtEq else .Lt, .value = 0 };
    const o: ast.Operator = if (!lit.inexact) op else switch (op) {
        .Gt, .GtEq => .Gt,
        else => .LtEq,
    };
    const v = lit.floor;
    if (std.math.cast(u64, v)) |in_range| return .{ .col_idx = col_idx, .op = o, .value = in_range };
    const below = v < 0;
    const holds = switch (o) {
        .Eq => false,
        .NotEq => true,
        .Lt, .LtEq => !below,
        .Gt, .GtEq => below,
    };
    return .{ .col_idx = col_idx, .op = if (holds) .GtEq else .Lt, .value = 0 };
}

/// Whether SQL reads a number as a DOUBLE: one with an exponent, or with a point and more digits than a DECIMAL has.
/// Any other is an integer or DECIMAL. Digits alone past an integer's range are a DOUBLE too, which no column type can
/// tell from the exact number: it is past them all.
pub fn isDoubleNumber(text: []const u8) bool {
    var digits: usize = 0;
    var point = false;
    for (text) |ch| switch (ch) {
        '0'...'9' => digits += 1,
        '.' => point = true,
        'e', 'E' => return digits > 0,
        '+', '-', '_' => {},
        else => return false,
    };
    return point and digits > 38;
}

/// The leaf of a FLOAT column against a number, which compares as the FLOAT it rounds to. A SQL DOUBLE (`double`)
/// compares as it is, so one that no FLOAT equals lies strictly between two neighbours, and each comparison with it is
/// one with a neighbour: `f < v` is `f <= below`, `f > v` is `f >= above`, `=` matches nothing (`f < -inf`) and `!=`
/// every present row (`f >= -inf`). So does a number past FLOAT's range, which rounding would make an infinity. Each
/// negates into its complement, so NOT stays exact.
pub fn floatLeaf(col_idx: usize, op: ast.Operator, val_str: []const u8, double: bool) Error!ast.Leaf(f32) {
    const rounded = std.fmt.parseFloat(f32, val_str) catch return error.BadValue;
    const wide = std.fmt.parseFloat(f64, val_str) catch return error.BadValue;
    const inf = std.math.inf(f32);
    const past = std.math.isInf(rounded) and !std.math.isInf(wide);
    if (rounded == wide or std.math.isNan(wide) or !(past or double))
        return .{ .col_idx = col_idx, .op = op, .value = rounded };
    const below = if (rounded < wide) rounded else std.math.nextAfter(f32, rounded, -inf);
    return switch (op) {
        .Eq => .{ .col_idx = col_idx, .op = .Lt, .value = -inf },
        .NotEq => .{ .col_idx = col_idx, .op = .GtEq, .value = -inf },
        .Lt, .LtEq => .{ .col_idx = col_idx, .op = .LtEq, .value = below },
        .Gt, .GtEq => .{ .col_idx = col_idx, .op = .GtEq, .value = std.math.nextAfter(f32, below, inf) },
    };
}

/// The constant that `text`, a number behind its sign, is in an expression.
pub fn numberExpr(arena: std.mem.Allocator, text: []const u8) error{OutOfMemory}!syntax.Expr {
    const minus = text[0] == '-';
    const value = try arena.create(syntax.Expr);
    const digits = text[@intFromBool(minus or text[0] == '+')..];
    value.* = .{ .number = .{ .token = digits, .floating = std.mem.indexOfAny(u8, digits, ".eE") != null } };
    return if (minus) .{ .negate = value } else value.*;
}

/// What the binder's constant leaves always answer for a present row: true for `exactLeaf`'s `<= maxInt`,
/// `unsignedLeaf`'s `>= 0` and `floatLeaf`'s `>= -inf`, false for their negations; null for any other leaf.
pub fn constantLeaf(comptime T: type, leaf: ast.Leaf(T)) ?bool {
    switch (@typeInfo(T)) {
        .int => |info| if (info.signedness == .unsigned) {
            if (leaf.value != 0) return null;
            return switch (leaf.op) {
                .GtEq => true,
                .Lt => false,
                else => null,
            };
        } else {
            if (leaf.value != std.math.maxInt(T)) return null;
            return switch (leaf.op) {
                .LtEq => true,
                .Gt => false,
                else => null,
            };
        },
        .float => {
            if (leaf.value != -std.math.inf(T)) return null;
            return switch (leaf.op) {
                .GtEq => true,
                .Lt => false,
                else => null,
            };
        },
        else => return null,
    }
}

/// A literal as whole nanoseconds; `sub_ns` means a nonzero fraction digit past the ninth put it strictly between
/// `ns` and `ns + 1`.
pub const ExactNs = struct { ns: i128, sub_ns: bool };

/// Unsigned decimal of 1..`max_len` digits. Stricter than parseInt: no sign, no `_`, and the length cap keeps
/// every later product far from overflow.
fn parseDigits(s: []const u8, max_len: usize) Error!i64 {
    if (s.len == 0 or s.len > max_len) return error.BadValue;
    var v: i64 = 0;
    for (s) |c| {
        if (c < '0' or c > '9') return error.BadValue;
        v = v * 10 + (c - '0');
    }
    return v;
}

fn parseDateDays(s: []const u8) Error!i64 {
    var it = std.mem.splitScalar(u8, s, '-');
    const y = try parseDigits(it.next() orelse return error.BadValue, 6);
    const mo = try parseDigits(it.next() orelse return error.BadValue, 2);
    const d = try parseDigits(it.next() orelse return error.BadValue, 2);
    if (it.next() != null) return error.BadValue; // trailing junk
    if (mo < 1 or mo > 12 or d < 1) return error.BadValue;
    const leap = @mod(y, 4) == 0 and (@mod(y, 100) != 0 or @mod(y, 400) == 0);
    const month_days = [12]i64{ 31, if (leap) 29 else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31 };
    if (d > month_days[@intCast(mo - 1)]) return error.BadValue;
    return calendar.daysFromCivil(y, mo, d);
}

/// `YYYY-MM-DD[( |T)HH:MM:SS[.fraction]]` → nanoseconds since the epoch; no time part means midnight.
pub fn parseDateTimeNs(s: []const u8) Error!ExactNs {
    const sep = std.mem.indexOfAny(u8, s, " T");
    const days = try parseDateDays(if (sep) |i| s[0..i] else s);
    const tod: ExactNs = if (sep) |i| try parseTimeOfDayNs(s[i + 1 ..]) else .{ .ns = 0, .sub_ns = false };
    return .{ .ns = days * ns_per_day + tod.ns, .sub_ns = tod.sub_ns };
}

/// `HH:MM:SS[.fraction]` → nanoseconds since midnight. Fraction digits past nanoseconds are kept as `sub_ns` rather
/// than dropped: truncating them is what moved literals across stored values.
pub fn parseTimeOfDayNs(s: []const u8) Error!ExactNs {
    const dot = std.mem.indexOfScalar(u8, s, '.');
    var it = std.mem.splitScalar(u8, if (dot) |d| s[0..d] else s, ':');
    const hh = try parseDigits(it.next() orelse return error.BadValue, 2);
    const mm = try parseDigits(it.next() orelse return error.BadValue, 2);
    const ss = try parseDigits(it.next() orelse return error.BadValue, 2);
    if (it.next() != null or hh > 23 or mm > 59 or ss > 59) return error.BadValue;
    var frac_ns: i64 = 0;
    var sub_ns = false;
    if (dot) |d| {
        const fr = s[d + 1 ..];
        if (fr.len == 0) return error.BadValue;
        for (fr, 0..) |c, i| {
            if (c < '0' or c > '9') return error.BadValue;
            if (i < 9) frac_ns = frac_ns * 10 + (c - '0') else if (c != '0') sub_ns = true;
        }
        for (@min(fr.len, 9)..9) |_| frac_ns *= 10;
    }
    return .{ .ns = ((hh * 60 + mm) * 60 + ss) * ns_per_s + frac_ns, .sub_ns = sub_ns };
}

/// An INT96 leaf: a bare integer is nanoseconds since the epoch, as the column reads; anything else a date-time.
pub fn int96Leaf(col_idx: usize, op: ast.Operator, val_str_raw: []const u8) Error!ast.Leaf(i128) {
    const val_str = stripStringQuotes(val_str_raw);
    if (std.fmt.parseInt(i128, val_str, 10)) |ns| return ast.exactLeaf(i128, col_idx, op, ns, false) else |_| {}
    const lit = try parseDateTimeNs(val_str);
    return ast.exactLeaf(i128, col_idx, op, lit.ns, lit.sub_ns);
}

/// The 16 bytes of a UUID written as 32 hex digits, either bare or hyphenated 8-4-4-4-12.
pub fn parseUuid(text: []const u8) ?[16]u8 {
    var hex: [32]u8 = undefined;
    switch (text.len) {
        32 => @memcpy(&hex, text),
        36 => {
            var n: usize = 0;
            for (text, 0..) |c, i| {
                const dash = i == 8 or i == 13 or i == 18 or i == 23;
                if (dash != (c == '-')) return null;
                if (dash) continue;
                hex[n] = c;
                n += 1;
            }
        },
        else => return null,
    }
    var out: [16]u8 = undefined;
    _ = std.fmt.hexToBytes(&out, &hex) catch return null;
    return out;
}

/// A string literal's value: `stripStringQuotes`, with a doubled quote inside a quoted literal read as one quote, as
/// SQL writes `'it''s'`. Borrows `s` unless there is a doubled quote to undo.
pub fn unquoteLiteral(arena: std.mem.Allocator, s: []const u8) Error![]const u8 {
    const inner = stripStringQuotes(s);
    if (inner.len == s.len) return s;
    const q = s[0];
    const doubled = [2]u8{ q, q };
    if (std.mem.indexOf(u8, inner, &doubled) == null) return inner;
    const out = try arena.alloc(u8, inner.len);
    var n: usize = 0;
    var i: usize = 0;
    while (i < inner.len) : (i += 1) {
        out[n] = inner[i];
        n += 1;
        if (inner[i] == q and i + 1 < inner.len and inner[i + 1] == q) i += 1;
    }
    return out[0..n];
}

/// Strip one matching pair of surrounding quotes from a string literal so
/// the SQL-style `name = 'row42'` compares against `row42`, not `'row42'`.
/// Bare/unquoted literals pass through unchanged (back-compat with the
/// original syntax).
pub fn stripStringQuotes(s: []const u8) []const u8 {
    if (s.len >= 2) {
        const q = s[0];
        if ((q == '\'' or q == '"') and s[s.len - 1] == q) {
            return s[1 .. s.len - 1];
        }
    }
    return s;
}
