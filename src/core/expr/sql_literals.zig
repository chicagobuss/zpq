//! The values of literals: a DATE's or a TIMESTAMP's text, an INTERVAL's amount and unit, and decimal numbers held
//! exactly, so that `0.06 - 0.01` is 0.05. `sql_lower.zig` works constants out with them while it reads a query, and
//! the plan has the result: it costs nothing at run time, and row groups are left out by it like by any constant.
const std = @import("std");
const calendar = @import("calendar.zig");
const constants = @import("../filter/constants.zig");

pub const Error = error{ BadValue, BadInterval, IntervalNotSupported, OutOfMemory };

/// What went wrong, for the message the parser prints; the error value carries the kind.
pub const Report = struct {
    buf: [200]u8 = undefined,
    len: usize = 0,

    fn set(self: *Report, comptime fmt: []const u8, args: anytype) void {
        const written: []const u8 = std.fmt.bufPrint(&self.buf, fmt, args) catch self.buf[0..];
        self.len = written.len;
    }

    pub fn text(self: *const Report) []const u8 {
        return self.buf[0..self.len];
    }
};

pub const civilFromDays = calendar.civilFromDays;
pub const Moment = calendar.Moment;
pub const Interval = calendar.Interval;
pub const inTimestampRange = calendar.inTimestampRange;
pub const addInterval = calendar.addInterval;

// Unsigned fields: a signed `{d}` with a width prints a `+`.
fn unsigned(v: i64) u64 {
    return @intCast(v);
}

pub fn formatDate(allocator: std.mem.Allocator, days: i64) ![]u8 {
    const c = civilFromDays(days);
    return std.fmt.allocPrint(allocator, "{d:0>4}-{d:0>2}-{d:0>2}", .{ unsigned(c.y), unsigned(c.m), unsigned(c.d) });
}

pub fn formatTimestamp(allocator: std.mem.Allocator, m: Moment) ![]u8 {
    const c = civilFromDays(m.days);
    const secs = @divFloor(m.micros, 1_000_000);
    const frac = @mod(m.micros, 1_000_000);
    const head = try std.fmt.allocPrint(allocator, "{d:0>4}-{d:0>2}-{d:0>2} {d:0>2}:{d:0>2}:{d:0>2}", .{
        unsigned(c.y), unsigned(c.m), unsigned(c.d), unsigned(@divFloor(secs, 3600)), unsigned(@mod(@divFloor(secs, 60), 60)), unsigned(@mod(secs, 60)),
    });
    if (frac == 0) return head;
    defer allocator.free(head);
    return std.fmt.allocPrint(allocator, "{s}.{d:0>6}", .{ head, unsigned(frac) });
}

/// A DATE or TIMESTAMP literal's text as a moment. A timestamp's digits past the microsecond are dropped, as DuckDB's
/// TIMESTAMP keeps no finer; a DATE takes only the date part, as `CAST('2024-01-01 10:00' AS DATE)` does.
pub fn parseMoment(text: []const u8, is_date: bool) Error!Moment {
    const lit = constants.parseDateTimeNs(std.mem.trim(u8, text, " \t")) catch return error.BadValue;
    return calendar.momentFromNs(lit.ns, is_date) orelse error.BadValue;
}

// ---- exact decimals -----------------------------------------------------------------------------------------------

/// A decimal literal held exactly: `mant / 10^scale`. DuckDB reads a literal of 38 digits or fewer as DECIMAL (and
/// `+`, `-` and `*` of two stay exact), so the fold agrees with it; anything wider is DOUBLE there, and refused here.
pub const Dec = struct {
    mant: i256,
    scale: u32,

    pub const max_digits = 38;

    pub fn digits(self: Dec) u32 {
        var n: u32 = 0;
        var v = if (self.mant < 0) -self.mant else self.mant;
        while (v > 0) : (v = @divTrunc(v, 10)) n += 1;
        return n;
    }

    /// 10^n, for n up to 76 (the most an i256 holds).
    fn pow10(n: u32) i256 {
        std.debug.assert(n <= 76);
        var p: i256 = 1;
        for (0..n) |_| p *= 10;
        return p;
    }

    fn scaled(mant: i256, by: u32) ?i256 {
        if (by > 76) return null;
        return std.math.mul(i256, mant, pow10(by)) catch null;
    }

    /// `[+-]digits[.digits]`, with an exponent only if `allow_exp` (a string cast takes one; a bare literal with one
    /// is a DOUBLE in DuckDB and not exact).
    pub fn parse(text: []const u8, allow_exp: bool) ?Dec {
        var s = std.mem.trim(u8, text, " \t");
        var neg = false;
        if (s.len > 0 and (s[0] == '-' or s[0] == '+')) {
            neg = s[0] == '-';
            s = s[1..];
        }
        var exp: i32 = 0;
        if (std.mem.indexOfAny(u8, s, "eE")) |e| {
            if (!allow_exp) return null;
            exp = std.fmt.parseInt(i32, s[e + 1 ..], 10) catch return null;
            s = s[0..e];
        }
        const dot = std.mem.indexOfScalar(u8, s, '.');
        const int_part = if (dot) |d| s[0..d] else s;
        const frac_part = if (dot) |d| s[d + 1 ..] else "";
        if (int_part.len + frac_part.len == 0) return null;
        var mant: i256 = 0;
        for ([_][]const u8{ int_part, frac_part }) |part| for (part) |c| {
            if (c < '0' or c > '9') return null;
            mant = mant * 10 + (c - '0');
            if (mant >= pow10(Dec.max_digits + 2)) return null;
        };
        var scale: i64 = @intCast(frac_part.len);
        scale -= exp;
        if (scale < 0) {
            if (-scale > Dec.max_digits) return null;
            // Prove the product fits 38 digits before forming it: the digits already read times a large exponent
            // passes an i256, and counting the digits afterwards is too late.
            const have: Dec = .{ .mant = mant, .scale = 0 };
            if (mant != 0 and have.digits() + @as(u32, @intCast(-scale)) > Dec.max_digits) return null;
            mant = scaled(mant, @intCast(-scale)) orelse return null;
            scale = 0;
        }
        if (scale > Dec.max_digits + 2) return null;
        var out: Dec = .{ .mant = if (neg) -mant else mant, .scale = @intCast(scale) };
        if (out.digits() > Dec.max_digits) {
            // Trailing zeros of a long fraction do not count: `0.1000000000000000000000000000000000000000`.
            while (out.scale > 0 and @rem(out.mant, 10) == 0) {
                out.mant = @divTrunc(out.mant, 10);
                out.scale -= 1;
            }
            if (out.digits() > Dec.max_digits) return null;
        }
        return out;
    }

    fn align_(a: Dec, b: Dec) ?struct { a: i256, b: i256, scale: u32 } {
        const scale = @max(a.scale, b.scale);
        return .{
            .a = scaled(a.mant, scale - a.scale) orelse return null,
            .b = scaled(b.mant, scale - b.scale) orelse return null,
            .scale = scale,
        };
    }

    fn fit(self: Dec) ?Dec {
        return if (self.digits() > Dec.max_digits or self.scale > Dec.max_digits) null else self;
    }

    pub fn add(a: Dec, b: Dec) ?Dec {
        const x = align_(a, b) orelse return null;
        return (Dec{ .mant = std.math.add(i256, x.a, x.b) catch return null, .scale = x.scale }).fit();
    }

    pub fn sub(a: Dec, b: Dec) ?Dec {
        const x = align_(a, b) orelse return null;
        return (Dec{ .mant = std.math.sub(i256, x.a, x.b) catch return null, .scale = x.scale }).fit();
    }

    pub fn mul(a: Dec, b: Dec) ?Dec {
        return (Dec{ .mant = std.math.mul(i256, a.mant, b.mant) catch return null, .scale = a.scale + b.scale }).fit();
    }

    /// The value as an integer when it has no fractional part.
    pub fn toInt(self: Dec) ?i64 {
        if (self.scale > 76) return null;
        const p = pow10(self.scale);
        if (@rem(self.mant, p) != 0) return null;
        return std.math.cast(i64, @divTrunc(self.mant, p));
    }

    /// At `scale` digits after the point, ties away from zero (DuckDB's rounding of a decimal or string cast).
    pub fn rescale(self: Dec, scale: u32) ?Dec {
        if (scale >= self.scale) return (Dec{ .mant = scaled(self.mant, scale - self.scale) orelse return null, .scale = scale }).fit();
        if (self.scale - scale > 76) return null;
        const p = pow10(self.scale - scale);
        const q = @divTrunc(self.mant, p);
        const r = @rem(self.mant, p);
        const twice = (if (r < 0) -r else r) * 2;
        const bump: i256 = if (twice >= p) (if (self.mant < 0) -1 else 1) else 0;
        return (Dec{ .mant = q + bump, .scale = scale }).fit();
    }

    pub fn format(self: Dec, allocator: std.mem.Allocator) ![]u8 {
        const neg = self.mant < 0;
        var digits_buf: [80]u8 = undefined;
        var v = if (neg) -self.mant else self.mant;
        var n: usize = 0;
        while (v > 0 or n <= self.scale) : (v = @divTrunc(v, 10)) {
            digits_buf[digits_buf.len - 1 - n] = '0' + @as(u8, @intCast(@rem(v, 10)));
            n += 1;
        }
        const all = digits_buf[digits_buf.len - n ..];
        const split = all.len - self.scale;
        return std.fmt.allocPrint(allocator, "{s}{s}{s}{s}", .{
            if (neg) "-" else "",
            all[0..split],
            if (self.scale > 0) "." else "",
            all[split..],
        });
    }
};

// ---- intervals ---------------------------------------------------------------------------------------------------

const Unit = enum { months, days, micros };

/// An interval unit's size in `Unit`s; null for a word that is no unit.
fn unitSize(word: []const u8) ?struct { unit: Unit, size: i64 } {
    const names = [_]struct { []const u8, Unit, i64 }{
        .{ "millennium", .months, 12_000 }, .{ "millennia", .months, 12_000 },   .{ "century", .months, 1_200 },
        .{ "centuries", .months, 1_200 },   .{ "decade", .months, 120 },         .{ "decades", .months, 120 },
        .{ "year", .months, 12 },           .{ "years", .months, 12 },           .{ "quarter", .months, 3 },
        .{ "quarters", .months, 3 },        .{ "month", .months, 1 },            .{ "months", .months, 1 },
        .{ "week", .days, 7 },              .{ "weeks", .days, 7 },              .{ "day", .days, 1 },
        .{ "days", .days, 1 },              .{ "hour", .micros, 3_600_000_000 }, .{ "hours", .micros, 3_600_000_000 },
        .{ "minute", .micros, 60_000_000 }, .{ "minutes", .micros, 60_000_000 }, .{ "second", .micros, 1_000_000 },
        .{ "seconds", .micros, 1_000_000 }, .{ "millisecond", .micros, 1_000 },  .{ "milliseconds", .micros, 1_000 },
        .{ "microsecond", .micros, 1 },     .{ "microseconds", .micros, 1 },
    };
    for (names) |n| if (std.ascii.eqlIgnoreCase(word, n[0])) return .{ .unit = n[1], .size = n[2] };
    return null;
}

/// `n` of a unit: a whole number of any unit, or a decimal number of seconds (to the microsecond). `INTERVAL '1.5' DAY`
/// is 1 day 12 hours in DuckDB, which no fixed unit holds here, so a fraction elsewhere is refused.
fn intervalOf(number: []const u8, unit_word: []const u8, report: *Report) Error!Interval {
    const u = unitSize(unit_word) orelse {
        report.set("unknown INTERVAL unit '{s}'", .{unit_word});
        return error.BadInterval;
    };
    const dec = Dec.parse(number, false) orelse {
        report.set("INTERVAL takes a number, not '{s}'", .{number});
        return error.BadInterval;
    };
    const per_second = u.unit == .micros and u.size == 1_000_000;
    const total: i64 = if (per_second) blk: {
        if (dec.scale > 6) {
            report.set("INTERVAL '{s}' {s} has digits past the microsecond", .{ number, unit_word });
            return error.BadInterval;
        }
        const micros = dec.rescale(6) orelse return intervalRange(report, number, unit_word);
        break :blk std.math.cast(i64, micros.mant) orelse return intervalRange(report, number, unit_word);
    } else blk: {
        const whole = dec.toInt() orelse {
            report.set("INTERVAL '{s}' {s} is not a whole number of {s}; only seconds take a fraction", .{ number, unit_word, unit_word });
            return error.BadInterval;
        };
        break :blk std.math.mul(i64, whole, u.size) catch return intervalRange(report, number, unit_word);
    };
    // Each component has its field's width, checked as it is read: DuckDB refuses `2147483648 days` whatever follows
    // it, and `INTERVAL '2147483648 days -2147483648 days'` is no zero.
    return switch (u.unit) {
        .months => .{ .months = std.math.cast(i32, total) orelse return intervalRange(report, number, unit_word) },
        .days => .{ .days = std.math.cast(i32, total) orelse return intervalRange(report, number, unit_word) },
        .micros => .{ .micros = total },
    };
}

fn intervalRange(report: *Report, number: []const u8, unit_word: []const u8) error{BadInterval} {
    report.set("INTERVAL '{s}' {s} is out of range", .{ number, unit_word });
    return error.BadInterval;
}

/// Parse an interval literal from its AST amount text and optional unit word.
/// When `unit_word` is non-null, `text` must be a single numeric amount (e.g. `INTERVAL '90' DAY` or `INTERVAL 1 DAY`).
/// When `unit_word` is null, `text` must hold one or more `<number> <unit>` pairs (e.g. `INTERVAL '1 year 2 months'`).
pub fn parseInterval(text: []const u8, unit_word: ?[]const u8, report: *Report) Error!Interval {
    const body = std.mem.trim(u8, text, " \t\r\n");
    if (unit_word) |u| return intervalOf(body, u, report);
    if (std.mem.indexOfAny(u8, body, " \t\r\n") == null) {
        report.set("INTERVAL '{s}' needs a unit (DAY, MONTH, ...)", .{body});
        return error.BadInterval;
    }
    var iv: Interval = .{};
    var it = std.mem.tokenizeAny(u8, body, " \t\r\n");
    while (it.next()) |number| {
        const pair_unit = it.next() orelse {
            report.set("INTERVAL '{s}' has a number with no unit", .{body});
            return error.BadInterval;
        };
        iv = iv.plus(try intervalOf(number, pair_unit, report)) orelse return intervalRange(report, body, "");
    }
    return iv;
}

test "sql_literals: decimal arithmetic proves a product fits before it forms it" {
    // Forty nines times 10^38 passes an i256; the digits are counted before the multiplication.
    try std.testing.expect(Dec.parse("9999999999999999999999999999999999999999e38", true) == null);
    try std.testing.expect(Dec.parse("1e38", true) == null);
    try std.testing.expect(Dec.parse("9e37", true) != null);
    // Operands whose common scale passes an i256, and a product of 76 digits, are refused, not wrapped.
    const tiny = Dec.parse("0.0000000000000000000000000000000000000001", false).?;
    const big = Dec.parse("99999999999999999999999999999999999999", false).?;
    try std.testing.expect(tiny.add(big) == null);
    try std.testing.expect(tiny.sub(big) == null);
    try std.testing.expect(big.mul(big) == null);
    try std.testing.expect(big.rescale(38) == null);
}

test "sql_literals: exact decimals add, subtract, multiply and round half away from zero" {
    const a = std.testing.allocator;
    const check = struct {
        fn go(alloc: std.mem.Allocator, d: ?Dec, want: []const u8) !void {
            const text = try d.?.format(alloc);
            defer alloc.free(text);
            try std.testing.expectEqualStrings(want, text);
        }
    }.go;
    try check(a, Dec.parse(".06", false).?.sub(Dec.parse("0.01", false).?), "0.05");
    try check(a, Dec.parse("0.06", false).?.add(Dec.parse("1", false).?), "1.06");
    try check(a, Dec.parse("1.5", false).?.mul(Dec.parse("2", false).?), "3.0");
    try check(a, Dec.parse("0.055", false).?.rescale(2), "0.06");
    try check(a, Dec.parse("-0.055", false).?.rescale(2), "-0.06");
    try check(a, Dec.parse("0.045", false).?.rescale(2), "0.05");
    try check(a, Dec.parse("1e2", true).?.rescale(2), "100.00");
    try check(a, Dec.parse("-12.5", false).?.rescale(0), "-13");
    try std.testing.expect(Dec.parse("1e2", false) == null);
    try std.testing.expect(Dec.parse("abc", false) == null);
    try std.testing.expect(Dec.parse("123456789012345678901234567890123456789", false) == null);
}

test "sql_literals: civil dates round-trip through days" {
    var days: i64 = -719_468; // 0000-03-01: the filter's date parser takes no year before 0
    while (days < 800_000) : (days += 997) {
        const c = civilFromDays(days);
        try std.testing.expectEqual(days, calendar.daysFromCivil(c.y, c.m, c.d));
    }
}
