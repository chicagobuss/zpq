//! The proleptic Gregorian calendar over integer time, as DuckDB's `date_trunc` and `date_part` read it: DATE days
//! and TIMESTAMP ticks since 1970-01-01 (UTC, no time zone), floored toward the past so times before the epoch land
//! in the day, minute or month they fall in.

const std = @import("std");
const ast = @import("ast.zig");

pub const Error = error{
    /// A `make_date` argument outside INTEGER's range, as DuckDB's INTEGER cast refuses it; or year, month and day that
    /// are no date DuckDB's DATE holds.
    DateOutOfRange,
    /// A time whose microseconds since the epoch do not fit 64 bits, which no DuckDB TIMESTAMP holds.
    TimestampOutOfRange,
    /// A calendar field or truncation of DuckDB's infinite DATE or TIMESTAMP, which has neither.
    InfiniteDate,
};

const us_per_s: i64 = std.time.us_per_s;
const us_per_min: i64 = 60 * us_per_s;
const us_per_hour: i64 = 60 * us_per_min;
const us_per_day: i64 = 24 * us_per_hour;
pub const ns_per_day: i64 = 86_400_000_000_000;

/// A moment: whole days since the epoch and microseconds into the day, DuckDB's TIMESTAMP resolution.
pub const Moment = struct { days: i64, micros: i64 };

/// DuckDB's `interval`: months, days and microseconds kept apart, since a month is not a fixed number of days. The
/// fields have DuckDB's widths: a component past them is out of range there, and so here, even if another would
/// cancel it.
pub const Interval = struct {
    months: i32 = 0,
    days: i32 = 0,
    micros: i64 = 0,

    pub fn plus(self: Interval, o: Interval) ?Interval {
        return .{
            .months = std.math.add(i32, self.months, o.months) catch return null,
            .days = std.math.add(i32, self.days, o.days) catch return null,
            .micros = std.math.add(i64, self.micros, o.micros) catch return null,
        };
    }
};

/// DuckDB's TIMESTAMP is microseconds in an i64 without the two values that stand for infinity.
pub fn inTimestampRange(m: Moment) bool {
    const us = @as(i128, m.days) * us_per_day + m.micros;
    return us > -@as(i128, std.math.maxInt(i64)) and us < std.math.maxInt(i64);
}

/// Convert parsed epoch nanoseconds into a range-checked `Moment` (shared by `sql_literals` and `spine/meaning`).
pub fn momentFromNs(ns: i128, is_date: bool) ?Moment {
    const days = @divFloor(ns, ns_per_day);
    if (is_date) {
        const d32 = std.math.cast(i32, days) orelse return null;
        return .{ .days = d32, .micros = 0 };
    }
    const tod: i128 = ns - days * ns_per_day;
    const out: Moment = .{ .days = @intCast(days), .micros = @intCast(@divFloor(tod, 1000)) };
    return if (inTimestampRange(out)) out else null;
}

/// `m + sign * iv` as DuckDB adds an interval to a TIMESTAMP literal (years 0..999999 for SQL literal folding).
pub fn addInterval(m: Moment, iv: Interval, sign: i64) ?Moment {
    const c = civilFromDays(m.days);
    const months = c.y * 12 + (c.m - 1) + sign * @as(i64, iv.months);
    const y = @divFloor(months, 12);
    const mo = @mod(months, 12) + 1;
    if (y < 0 or y > 999_999) return null;
    const d = @min(c.d, daysInMonth(y, mo));
    var days = daysFromCivil(y, mo, d) + sign * @as(i64, iv.days);
    var micros = std.math.add(i64, m.micros, std.math.mul(i64, sign, iv.micros) catch return null) catch return null;
    days += @divFloor(micros, us_per_day);
    micros = @mod(micros, us_per_day);
    const out = civilFromDays(days);
    if (out.y < 0 or out.y > 999_999) return null;
    const moved: Moment = .{ .days = days, .micros = micros };
    return if (inTimestampRange(moved)) moved else null;
}

/// `v + sign * iv` on a DATE or TIMESTAMP column, matching DuckDB 2.0:
/// - Infinity stays infinity (DATE infinity becomes TIMESTAMP infinity).
/// - Months added first with day clamped to the target month's length (leap days respected), then days, then micros.
/// - DATE / TIMESTAMP_MS / TIMESTAMP_US return TIMESTAMP microseconds; TIMESTAMP_NS preserves sub-microsecond ns.
pub fn addIntervalTicks(unit: ast.Temporal, v: i64, iv: Interval, sign: i64) error{TimestampOutOfRange}!i64 {
    if (infinity(unit, v)) |inf_sign| return @as(i64, inf_sign) * std.math.maxInt(i64);
    const sub_ns: i128 = if (unit == .ts_ns) @mod(v, 1000) else 0;
    const base_days: i64, const base_us: i64 = switch (unit) {
        .date => .{ v, 0 },
        .ts_ms => blk: {
            const us = std.math.mul(i64, v, std.time.us_per_ms) catch return error.TimestampOutOfRange;
            break :blk .{ @divFloor(us, us_per_day), @mod(us, us_per_day) };
        },
        .ts_us => .{ @divFloor(v, us_per_day), @mod(v, us_per_day) },
        .ts_ns => blk: {
            const us = @divFloor(v, 1000);
            break :blk .{ @divFloor(us, us_per_day), @mod(us, us_per_day) };
        },
        .time_ms, .time_us, .time_ns => unreachable,
    };
    const c = civilFromDays(base_days);
    const months_i128: i128 = @as(i128, c.y) * 12 + (c.m - 1) + @as(i128, sign) * @as(i128, iv.months);
    const y = std.math.cast(i64, @divFloor(months_i128, 12)) orelse return error.TimestampOutOfRange;
    const mo: i64 = @intCast(@mod(months_i128, 12) + 1);
    const d = @min(c.d, daysInMonth(y, mo));
    const days_i128: i128 = @as(i128, daysFromCivil(y, mo, d)) + @as(i128, sign) * @as(i128, iv.days);
    const total_us: i128 = days_i128 * us_per_day + @as(i128, base_us) + @as(i128, sign) * @as(i128, iv.micros);
    if (unit == .ts_ns) {
        const total_ns: i128 = total_us * 1000 + sub_ns;
        if (total_ns <= -@as(i128, std.math.maxInt(i64)) or total_ns >= std.math.maxInt(i64)) {
            return error.TimestampOutOfRange;
        }
        return @intCast(total_ns);
    }
    if (total_us <= -@as(i128, std.math.maxInt(i64)) or total_us >= std.math.maxInt(i64)) {
        return error.TimestampOutOfRange;
    }
    return @intCast(total_us);
}

/// `CAST(v AS DATE)` (`to_date`) or `CAST(v AS TIMESTAMP)` of `v` counted in `unit`, as DuckDB 2.0 casts it.
/// Shared by `core/expr/eval.zig` and `spine/meaning/eval_table.zig`.
pub fn temporalCast(to_date: bool, unit: ast.Temporal, target: ?ast.Temporal, utc: bool, v: i64) error{ConversionOutOfRange}!i64 {
    if (unit.isTimeOfDay()) {
        const factor: i64 = switch (unit) {
            .time_ms => if (target == .time_ns) 1_000_000 else 1_000,
            .time_us => if (target == .time_ns) 1_000 else 1,
            .time_ns => 1,
            else => unreachable,
        };
        return std.math.mul(i64, v, factor) catch return error.ConversionOutOfRange;
    }
    const ts_infinity: i64 = std.math.maxInt(i64);
    const date_infinity: i64 = std.math.maxInt(i32);
    if (unit == .date) {
        if (to_date) return v;
        if (v == date_infinity) return ts_infinity;
        if (v == -date_infinity) return -ts_infinity;
        return std.math.mul(i64, v, us_per_day) catch error.ConversionOutOfRange;
    }
    if (v == ts_infinity) return if (to_date) date_infinity else ts_infinity;
    if (v == -ts_infinity) return if (to_date) -date_infinity else -ts_infinity;
    if (unit == .ts_ns and utc and to_date) return @divFloor(v, ns_per_day);
    const us: i64 = switch (unit) {
        .ts_us => v,
        .ts_ms => std.math.mul(i64, v, 1000) catch return error.ConversionOutOfRange,
        .ts_ns => roundDivAway(v, 1000),
        .date, .time_ms, .time_us, .time_ns => unreachable,
    };
    return if (to_date) @divFloor(us, us_per_day) else us;
}

pub const EpochUnit = enum { ms, us, ns };

/// Epoch count (`epoch_ms`, `epoch_us`, `epoch_ns`) of `v` in `unit`, matching DuckDB 2.0; null for infinity.
pub fn epochCount(kind: EpochUnit, unit: ast.Temporal, v: i64) error{ConversionOutOfRange}!?i64 {
    if (unit == .date) {
        if (v == std.math.maxInt(i32) or v == -std.math.maxInt(i32)) return null;
        return switch (kind) {
            .ms => v * (us_per_day / 1000),
            .us => std.math.mul(i64, v, us_per_day) catch error.ConversionOutOfRange,
            .ns => std.math.mul(i64, v, ns_per_day) catch error.ConversionOutOfRange,
        };
    }
    if (v == std.math.maxInt(i64) or v == -std.math.maxInt(i64)) return null;
    if (kind == .ns and unit == .ts_ns) return v;
    const us: i64 = switch (unit) {
        .ts_us => v,
        .ts_ms => std.math.mul(i64, v, 1000) catch return error.ConversionOutOfRange,
        .ts_ns => if (kind == .us) @divFloor(v, 1000) else roundDivAway(v, 1000),
        .date, .time_ms, .time_us, .time_ns => unreachable,
    };
    return switch (kind) {
        .us => us,
        .ms => blk: {
            const ms = roundDivAway(us, 1000);
            _ = std.math.mul(i64, ms, 1000) catch return error.ConversionOutOfRange;
            break :blk ms;
        },
        .ns => std.math.mul(i64, us, 1000) catch error.ConversionOutOfRange,
    };
}

/// `epoch(t)`: seconds since 1970-01-01 as `f64`, matching DuckDB 2.0; null for infinity.
pub fn epochSeconds(unit: ast.Temporal, utc: bool, v: i64) error{ConversionOutOfRange}!?f64 {
    if (unit == .date) {
        if (v == std.math.maxInt(i32) or v == -std.math.maxInt(i32)) return null;
        return @as(f64, @floatFromInt(v)) * 86_400.0;
    }
    const us = (try epochCount(.us, unit, v)) orelse return null;
    if (utc) {
        const ms = @divFloor(us, 1000);
        return @as(f64, @floatFromInt(ms)) / 1000.0 + @as(f64, @floatFromInt(@mod(us, 1000))) / 1e6;
    }
    return @as(f64, @floatFromInt(us)) / 1e6;
}

/// `last_day(t)`: last day of the month as DATE days since epoch; null for infinity.
pub fn lastDay(unit: ast.Temporal, utc: bool, v: i64) error{ConversionOutOfRange}!?i64 {
    if (infinity(unit, v) != null) return null;
    const day = try temporalCast(true, unit, null, utc, v);
    const civil = civilFromDays(day);
    const next = if (civil.m == 12) daysFromCivil(civil.y + 1, 1, 1) else daysFromCivil(civil.y, civil.m + 1, 1);
    if (next > std.math.maxInt(i32) - 1) return error.ConversionOutOfRange;
    return next - 1;
}

pub const day_names = Format.weekdays;
pub const month_names = Format.months;

/// Days since 1970-01-01 of a civil date (Hinnant's `days_from_civil`). `m` is 1..12; `d` may run past the month.
pub fn daysFromCivil(y_in: i64, m: i64, d: i64) i64 {
    const y = if (m <= 2) y_in - 1 else y_in;
    const era = @divFloor(y, 400);
    const yoe = y - era * 400;
    const mp = if (m > 2) m - 3 else m + 9;
    const doy = @divFloor(153 * mp + 2, 5) + d - 1;
    const doe = yoe * 365 + @divFloor(yoe, 4) - @divFloor(yoe, 100) + doy;
    return era * 146097 + doe - 719468;
}

pub const Civil = struct { y: i64, m: i64, d: i64 };

/// The civil date `days` after 1970-01-01 (Hinnant's `civil_from_days`).
pub fn civilFromDays(days: i64) Civil {
    const z = days + 719468;
    const era = @divFloor(z, 146097);
    const doe = z - era * 146097;
    const yoe = @divFloor(doe - @divFloor(doe, 1460) + @divFloor(doe, 36524) - @divFloor(doe, 146096), 365);
    const doy = doe - (365 * yoe + @divFloor(yoe, 4) - @divFloor(yoe, 100));
    const mp = @divFloor(5 * doy + 2, 153);
    const m = if (mp < 10) mp + 3 else mp - 9;
    return .{ .y = yoe + era * 400 + @intFromBool(m <= 2), .m = m, .d = doy - @divFloor(153 * mp + 2, 5) + 1 };
}

fn isLeap(y: i64) bool {
    return @mod(y, 4) == 0 and (@mod(y, 100) != 0 or @mod(y, 400) == 0);
}

fn daysInMonth(y: i64, m: i64) i64 {
    return switch (m) {
        2 => if (isLeap(y)) 29 else 28,
        4, 6, 9, 11 => 30,
        else => 31,
    };
}

const max_date_days = @import("../types.zig").max_date_days;

/// `make_date(y, m, d)`: days since 1970-01-01, or `DateOutOfRange` for a month or day the calendar has not, or a date
/// DuckDB's DATE cannot hold.
pub fn makeDate(y: i64, m: i64, d: i64) Error!i64 {
    if (m < 1 or m > 12 or d < 1 or y < -5877641 or y > 5881580 or d > daysInMonth(y, m)) return error.DateOutOfRange;
    const days = daysFromCivil(y, m, d);
    if (days > max_date_days or days < -max_date_days) return error.DateOutOfRange;
    return days;
}

/// `v` over `per`, to the nearest, a tie away from zero: how DuckDB takes TIMESTAMP_NS to microseconds.
pub fn roundDivAway(v: i64, per: i64) i64 {
    const q = @divTrunc(v, per);
    const r = @rem(v, per);
    return if (@as(i128, @abs(r)) * 2 >= per) q + (if (v < 0) @as(i64, -1) else 1) else q;
}

/// `date_diff(unit, a, b)`: how many boundaries of `unit` lie between two times, `b` minus `a`, each counted in its own
/// unit; a boundary is crossed, not a whole period elapsed (2020-01-31 to 2020-02-01 is a month). A DATE is its midnight,
/// a TIMESTAMP_NS its microsecond to the nearest, as DuckDB casts it. A week is not a Monday's boundary: it is the day
/// count over 7, truncated toward zero (1473 days are 210 weeks). Null where either time is infinite.
pub fn diff(unit: ast.DiffPart, ta_in: ast.Temporal, a_in: i64, tb_in: ast.Temporal, b_in: i64) Error!?i64 {
    if (infinity(ta_in, a_in) != null or infinity(tb_in, b_in) != null) return null;
    const ta: ast.Temporal = if (ta_in == .ts_ns) .ts_us else ta_in;
    const tb: ast.Temporal = if (tb_in == .ts_ns) .ts_us else tb_in;
    const a = if (ta_in == .ts_ns) roundDivAway(a_in, std.time.ns_per_us) else a_in;
    const b = if (tb_in == .ts_ns) roundDivAway(b_in, std.time.ns_per_us) else b_in;
    const sa = try split(ta, a);
    const sb = try split(tb, b);
    const ca = civilFromDays(sa.days);
    const cb = civilFromDays(sb.days);
    const da: i128 = sa.days;
    const db: i128 = sb.days;
    const r: i128 = switch (unit) {
        .year => cb.y - ca.y,
        .decade => @divTrunc(cb.y, 10) - @divTrunc(ca.y, 10),
        .century => @divTrunc(cb.y, 100) - @divTrunc(ca.y, 100),
        .millennium => @divTrunc(cb.y, 1000) - @divTrunc(ca.y, 1000),
        .quarter => @divFloor(cb.y * 12 + cb.m - 1, 3) - @divFloor(ca.y * 12 + ca.m - 1, 3),
        .month => (cb.y * 12 + cb.m) - (ca.y * 12 + ca.m),
        .week => @divTrunc(db - da, 7),
        .day => db - da,
        .hour => (db * 24 + @divFloor(sb.of_day, us_per_hour)) - (da * 24 + @divFloor(sa.of_day, us_per_hour)),
        .minute => (db * 1440 + @divFloor(sb.of_day, us_per_min)) - (da * 1440 + @divFloor(sa.of_day, us_per_min)),
        .second => (db * 86400 + @divFloor(sb.of_day, us_per_s)) - (da * 86400 + @divFloor(sa.of_day, us_per_s)),
        .millisecond => (db * 86_400_000 + @divFloor(sb.of_day, std.time.us_per_ms)) -
            (da * 86_400_000 + @divFloor(sa.of_day, std.time.us_per_ms)),
        .microsecond => (db * us_per_day + sb.of_day) - (da * us_per_day + sa.of_day),
    };
    return std.math.cast(i64, r) orelse error.TimestampOutOfRange;
}

/// A `strftime` format compiled once from its constant text: the literal runs and the fields between them, DuckDB's
/// specifiers (`%Y %y %m %d %H %I %M %S %j` with the `%-` forms that do not pad, `%f %g %n %p %a %A %b %B %w %u %U %W %V
/// %G %Z %z %c %x %X %T %h %%`). Anything else, an empty text and a lone `%` are refused, as DuckDB refuses them.
pub const Format = struct {
    pieces: []const Piece,

    pub const Spec = enum {
        year,
        year2,
        month,
        day,
        hour,
        hour12,
        minute,
        second,
        micro,
        milli,
        nano,
        doy,
        wday_abbr,
        wday_name,
        mon_abbr,
        mon_name,
        wday0,
        wday1,
        week_sun,
        week_mon,
        week_iso,
        year_iso,
        ampm,
        tz_name,
        tz_offset,
    };
    pub const Field = struct { spec: Spec, pad: bool = true };
    pub const Piece = union(enum) { text: []const u8, field: Field };

    pub fn compile(arena: std.mem.Allocator, text: []const u8, utc: bool) error{ OutOfMemory, InvalidFormat }!Format {
        if (text.len == 0) return error.InvalidFormat;
        var pieces: std.ArrayList(Piece) = .empty;
        var lit_start: usize = 0;
        var i: usize = 0;
        while (i < text.len) {
            if (text[i] != '%') {
                i += 1;
                continue;
            }
            if (i > lit_start) try pieces.append(arena, .{ .text = text[lit_start..i] });
            if (i + 1 >= text.len) return error.InvalidFormat;
            var c = text[i + 1];
            var pad = true;
            var width: usize = 2;
            if (c == '-') {
                if (i + 2 >= text.len) return error.InvalidFormat;
                pad = false;
                c = text[i + 2];
                width = 3;
                if (std.mem.indexOfScalar(u8, "mdHIMSyj", c) == null) return error.InvalidFormat;
            }
            const spec: Spec = switch (c) {
                'Y' => .year,
                'y' => .year2,
                'm' => .month,
                'd' => .day,
                'H' => .hour,
                'I' => .hour12,
                'M' => .minute,
                'S' => .second,
                'f' => .micro,
                'g' => .milli,
                'n' => .nano,
                'j' => .doy,
                'a' => .wday_abbr,
                'A' => .wday_name,
                'b', 'h' => .mon_abbr,
                'B' => .mon_name,
                'w' => .wday0,
                'u' => .wday1,
                'U' => .week_sun,
                'W' => .week_mon,
                'V' => .week_iso,
                'G' => .year_iso,
                'p' => .ampm,
                'Z' => .tz_name,
                'z' => .tz_offset,
                '%' => {
                    try pieces.append(arena, .{ .text = "%" });
                    i += width;
                    lit_start = i;
                    continue;
                },
                'c', 'x', 'X', 'T' => {
                    // A date, a time, or both: the fields spelled out.
                    const seq: []const Piece = switch (c) {
                        'x' => &.{ .{ .field = .{ .spec = .year } }, .{ .text = "-" }, .{ .field = .{ .spec = .month } }, .{ .text = "-" }, .{ .field = .{ .spec = .day } } },
                        'c' => &.{ .{ .field = .{ .spec = .year } }, .{ .text = "-" }, .{ .field = .{ .spec = .month } }, .{ .text = "-" }, .{ .field = .{ .spec = .day } }, .{ .text = " " }, .{ .field = .{ .spec = .hour } }, .{ .text = ":" }, .{ .field = .{ .spec = .minute } }, .{ .text = ":" }, .{ .field = .{ .spec = .second } } },
                        else => &.{ .{ .field = .{ .spec = .hour } }, .{ .text = ":" }, .{ .field = .{ .spec = .minute } }, .{ .text = ":" }, .{ .field = .{ .spec = .second } } },
                    };
                    try pieces.appendSlice(arena, seq);
                    i += width;
                    lit_start = i;
                    continue;
                },
                else => return error.InvalidFormat,
            };
            // `%Z` is the zone's name: empty for a TIMESTAMP, UTC for one with a time zone.
            if (spec == .tz_name) {
                if (utc) try pieces.append(arena, .{ .text = "UTC" });
            } else try pieces.append(arena, .{ .field = .{ .spec = spec, .pad = pad } });
            i += width;
            lit_start = i;
        }
        if (text.len > lit_start) try pieces.append(arena, .{ .text = text[lit_start..] });
        return .{ .pieces = pieces.items };
    }

    /// Append the time `v` in unit `t` to `out`. DuckDB's infinite DATE and TIMESTAMP print as `infinity` and `-infinity`.
    pub fn render(f: Format, gpa: std.mem.Allocator, out: *std.ArrayList(u8), t: ast.Temporal, v: i64) (Error || std.mem.Allocator.Error)!void {
        return f.renderFraction(gpa, out, t, v, 0);
    }

    pub fn renderFraction(f: Format, gpa: std.mem.Allocator, out: *std.ArrayList(u8), t: ast.Temporal, v: i64, sub_us: u16) (Error || std.mem.Allocator.Error)!void {
        if (infinity(t, v)) |sign| return out.appendSlice(gpa, if (sign > 0) "infinity" else "-infinity");
        const x = try split(t, v);
        const c = civilFromDays(x.days);
        const wday: i64 = @mod(x.days + 4, 7); // 0 is Sunday; 1970-01-01 was a Thursday
        const doy: i64 = x.days - daysFromCivil(c.y, 1, 1);
        const hour = @divFloor(x.of_day, us_per_hour);
        for (f.pieces) |piece| switch (piece) {
            .text => |s| try out.appendSlice(gpa, s),
            .field => |fl| switch (fl.spec) {
                .year => try year(gpa, out, c.y),
                .year2 => try number(gpa, out, @mod(@as(i64, @intCast(@abs(c.y))), 100), 2, fl.pad),
                .month => try number(gpa, out, c.m, 2, fl.pad),
                .day => try number(gpa, out, c.d, 2, fl.pad),
                .hour => try number(gpa, out, hour, 2, fl.pad),
                .hour12 => try number(gpa, out, if (@mod(hour, 12) == 0) 12 else @mod(hour, 12), 2, fl.pad),
                .minute => try number(gpa, out, @divFloor(@mod(x.of_day, us_per_hour), us_per_min), 2, fl.pad),
                .second => try number(gpa, out, @divFloor(@mod(x.of_day, us_per_min), us_per_s), 2, fl.pad),
                .micro => try number(gpa, out, @mod(x.of_day, us_per_s), 6, true),
                .milli => try number(gpa, out, @divFloor(@mod(x.of_day, us_per_s), std.time.us_per_ms), 3, true),
                .nano => try number(gpa, out, @mod(x.of_day, us_per_s) * 1000 + sub_us, 9, true),
                .doy => try number(gpa, out, doy + 1, 3, fl.pad),
                .wday_abbr => try out.appendSlice(gpa, weekdays[@intCast(wday)][0..3]),
                .wday_name => try out.appendSlice(gpa, weekdays[@intCast(wday)]),
                .mon_abbr => try out.appendSlice(gpa, months[@intCast(c.m - 1)][0..3]),
                .mon_name => try out.appendSlice(gpa, months[@intCast(c.m - 1)]),
                .wday0 => try number(gpa, out, wday, 1, true),
                .wday1 => try number(gpa, out, if (wday == 0) 7 else wday, 1, true),
                .week_sun => try number(gpa, out, @divFloor(doy + 7 - wday, 7), 2, true),
                .week_mon => try number(gpa, out, @divFloor(doy + 7 - @mod(wday + 6, 7), 7), 2, true),
                .week_iso => try number(gpa, out, try part(.week, t, v), 2, true),
                .year_iso => try year(gpa, out, civilFromDays(x.days - @mod(wday + 6, 7) + 3).y),
                .ampm => try out.appendSlice(gpa, if (hour < 12) "AM" else "PM"),
                .tz_name => unreachable,
                .tz_offset => try out.appendSlice(gpa, "+00"),
            },
        };
    }

    const weekdays = [_][]const u8{ "Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday" };
    const months = [_][]const u8{ "January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December" };

    /// `n` in at least `width` digits (zero padded when `pad`); a negative one keeps its sign.
    fn number(gpa: std.mem.Allocator, out: *std.ArrayList(u8), n: i64, width: usize, pad: bool) !void {
        var buf: [24]u8 = undefined;
        const digits = std.fmt.bufPrint(&buf, "{d}", .{@abs(n)}) catch unreachable;
        if (n < 0) try out.append(gpa, '-');
        if (pad) for (digits.len..width) |_| try out.append(gpa, '0');
        try out.appendSlice(gpa, digits);
    }

    /// A year as DuckDB prints it: four digits from 0000 to 9999, as many as it has beyond them, `-1` below.
    fn year(gpa: std.mem.Allocator, out: *std.ArrayList(u8), y: i64) !void {
        try number(gpa, out, y, 4, y >= 0 and y <= 9999);
    }
};

/// The sign of DuckDB's infinite DATE (±maxInt(i32) days) or TIMESTAMP (±maxInt(i64) in its unit), else null.
pub fn infinity(t: ast.Temporal, v: i64) ?i2 {
    const inf: i64 = if (t == .date) std.math.maxInt(i32) else std.math.maxInt(i64);
    return if (v == inf) 1 else if (v == -inf) -1 else null;
}

/// A time split into its day and the microseconds into it; a DATE has none. An infinite time has no calendar fields,
/// so it is refused rather than answered as a finite day: the caller says what DuckDB answers for one.
const Split = struct { days: i64, of_day: i64 };

fn split(t: ast.Temporal, v: i64) Error!Split {
    if (infinity(t, v) != null) return error.InfiniteDate;
    const us: i64 = switch (t) {
        .date => return .{ .days = v, .of_day = 0 },
        .ts_ms => std.math.mul(i64, v, std.time.us_per_ms) catch return error.TimestampOutOfRange,
        .ts_us => v,
        .ts_ns => roundDivAway(v, std.time.ns_per_us),
        // The binder gives the date functions no TIME (`Expr.instant`).
        .time_ms, .time_us, .time_ns => unreachable,
    };
    return .{ .days = @divFloor(us, us_per_day), .of_day = @mod(us, us_per_day) };
}

/// Days since the epoch of the Monday starting `days`'s ISO week (1970-01-01 was a Thursday).
fn mondayOf(days: i64) i64 {
    return days - @mod(days + 3, 7);
}

/// `date_trunc(part, v)`: `v` floored to the part, as microseconds since the epoch (a TIMESTAMP, for a DATE too).
pub inline fn trunc(comptime p: ast.DatePart, t: ast.Temporal, v: i64) Error!i64 {
    const x = try split(t, v);
    const step: ?i64 = switch (p) {
        .microsecond => 1,
        .millisecond => std.time.us_per_ms,
        .second => us_per_s,
        .minute => us_per_min,
        .hour => us_per_hour,
        .day => us_per_day,
        else => null,
    };
    const first_day, const of_day = if (step) |s| .{ x.days, x.of_day - @mod(x.of_day, s) } else .{ switch (p) {
        .week => mondayOf(x.days),
        .month, .quarter, .year => blk: {
            const c = civilFromDays(x.days);
            const m = switch (p) {
                .month => c.m,
                .quarter => c.m - @mod(c.m - 1, 3),
                else => 1,
            };
            break :blk daysFromCivil(c.y, m, 1);
        },
        else => comptime unreachable,
    }, 0 };
    const day_us = std.math.mul(i64, first_day, us_per_day) catch return error.TimestampOutOfRange;
    return std.math.add(i64, day_us, of_day) catch error.TimestampOutOfRange;
}

/// `date_part(part, v)` of a time: as `part`, but a TIMESTAMP_NS reaches microseconds by flooring, so a time just
/// before a boundary stays before it (23:59:59.999999999 is in the second and the day it began, not the next one).
pub inline fn partOf(comptime p: ast.DatePart, t: ast.Temporal, v: i64) Error!i64 {
    if (infinity(t, v) != null) return error.InfiniteDate;
    if (p == .nanosecond) {
        std.debug.assert(t == .ts_ns);
        return @mod(v, std.time.ns_per_min);
    }
    return if (t == .ts_ns) part(p, .ts_us, @divFloor(v, std.time.ns_per_us)) else part(p, t, v);
}

/// `date_part(part, v)`. `second`, `millisecond` and `microsecond` count within the minute, as DuckDB's do, and a
/// DATE's are 0; `week` is the ISO week number, `dow` 0 for Sunday, `isodow` 7 for it.
pub inline fn part(comptime p: ast.DatePart, t: ast.Temporal, v: i64) Error!i64 {
    const x = try split(t, v);
    const of_minute = @mod(x.of_day, us_per_min);
    return switch (p) {
        .nanosecond => unreachable,
        .microsecond => of_minute,
        .millisecond => @divFloor(of_minute, std.time.us_per_ms),
        .second => @divFloor(of_minute, us_per_s),
        .minute => @mod(@divFloor(x.of_day, us_per_min), 60),
        .hour => @divFloor(x.of_day, us_per_hour),
        .dow => @mod(x.days + 4, 7),
        .isodow => @mod(x.days + 3, 7) + 1,
        .day => civilFromDays(x.days).d,
        .month => civilFromDays(x.days).m,
        .quarter => @divFloor(civilFromDays(x.days).m - 1, 3) + 1,
        .year => civilFromDays(x.days).y,
        .doy => x.days - daysFromCivil(civilFromDays(x.days).y, 1, 1) + 1,
        .week => blk: {
            // The ISO week year is the one holding this week's Thursday; its week 1 holds January 4.
            const thursday = mondayOf(x.days) + 3;
            const week1 = mondayOf(daysFromCivil(civilFromDays(thursday).y, 1, 4));
            break :blk @divFloor(thursday - 3 - week1, 7) + 1;
        },
    };
}

const testing = std.testing;

test "civil dates round-trip around the epoch and across leap centuries" {
    var d: i64 = -800_000;
    while (d < 800_000) : (d += 997) {
        const c = civilFromDays(d);
        try testing.expectEqual(d, daysFromCivil(c.y, c.m, c.d));
    }
    try testing.expectEqual(@as(i64, 15887), daysFromCivil(2013, 7, 1));
    try testing.expectEqual(Civil{ .y = 2000, .m = 2, .d = 29 }, civilFromDays(daysFromCivil(2000, 2, 29)));
    try testing.expectEqual(Civil{ .y = 1969, .m = 12, .d = 31 }, civilFromDays(-1));
}

test "trunc and part match DuckDB on 2013-07-31 19:59:59.123, before the epoch and on DATEs" {
    const us: i64 = 1375300799123 * 1000;
    try testing.expectEqual(@as(i64, 1375300740) * us_per_s, try trunc(.minute, .ts_us, us));
    try testing.expectEqual(daysFromCivil(2013, 7, 29) * us_per_day, try trunc(.week, .ts_us, us));
    try testing.expectEqual(daysFromCivil(2013, 7, 1) * us_per_day, try trunc(.quarter, .ts_us, us));
    try testing.expectEqual(daysFromCivil(2013, 1, 1) * us_per_day, try trunc(.year, .ts_ms, us / 1000));
    try testing.expectEqual(@as(i64, 59), try part(.minute, .ts_us, us));
    try testing.expectEqual(@as(i64, 59), try part(.second, .ts_ns, us * 1000));
    try testing.expectEqual(@as(i64, 59123), try part(.millisecond, .ts_us, us));
    try testing.expectEqual(@as(i64, 19), try part(.hour, .ts_us, us));
    try testing.expectEqual(@as(i64, 3), try part(.dow, .ts_us, us));
    try testing.expectEqual(@as(i64, 212), try part(.doy, .ts_us, us));
    try testing.expectEqual(@as(i64, 31), try part(.week, .ts_us, us));
    // -1 ms is 1969-12-31 23:59:59.999.
    try testing.expectEqual(@as(i64, 59), try part(.minute, .ts_ms, -1));
    try testing.expectEqual(@as(i64, 1969), try part(.year, .ts_ms, -1));
    try testing.expectEqual(@as(i64, -60) * us_per_s, try trunc(.minute, .ts_ms, -1));
    // ISO weeks at year ends: 2021-01-03 is in 2020's week 53, 2024-12-30 in 2025's week 1.
    try testing.expectEqual(@as(i64, 53), try part(.week, .date, daysFromCivil(2021, 1, 3)));
    try testing.expectEqual(@as(i64, 1), try part(.week, .date, daysFromCivil(2024, 12, 30)));
    // A DATE's fields come from its days, past TIMESTAMP's range too; truncating one gives a TIMESTAMP, which must fit.
    try testing.expectEqual(@as(i64, 5881580), try part(.year, .date, 2147483646));
    try testing.expectEqual(@as(i64, 0), try part(.minute, .date, 2147483646));
    try testing.expectEqual(@as(i64, 4), try part(.dow, .date, -2147483646));
    try testing.expectError(error.TimestampOutOfRange, trunc(.month, .date, 2147483646));
    try testing.expectError(error.InfiniteDate, part(.year, .date, std.math.maxInt(i32)));
    try testing.expectError(error.TimestampOutOfRange, trunc(.day, .ts_ms, -9223372036854775));
    // An infinite TIMESTAMP in any unit has no fields either: no sentinel's calendar date (year 294247).
    for ([_]ast.Temporal{ .ts_ms, .ts_us, .ts_ns }) |t| for ([_]i64{ std.math.maxInt(i64), -std.math.maxInt(i64) }) |v| {
        try testing.expectError(error.InfiniteDate, partOf(.year, t, v));
        try testing.expectError(error.InfiniteDate, trunc(.month, t, v));
    };
    try testing.expectEqual(@as(?i2, -1), infinity(.date, -std.math.maxInt(i32)));
    try testing.expectEqual(@as(?i2, null), infinity(.date, std.math.maxInt(i32) - 1));
}

test "make_date(y, m, d) and its edges match DuckDB 2.0.0" {
    const T = std.testing;
    try T.expectEqual(@as(i64, 0), try makeDate(1970, 1, 1));
    try T.expectEqual(@as(i64, 18321), try makeDate(2020, 2, 29));
    try T.expectEqual(@as(i64, -719528), try makeDate(0, 1, 1));
    try T.expectEqual(@as(i64, 2147483646), try makeDate(5881580, 7, 10));
    try T.expectEqual(@as(i64, -2147483646), try makeDate(-5877641, 6, 25));
    for ([_][3]i64{ .{ 5881580, 7, 11 }, .{ -5877641, 6, 24 }, .{ 2021, 2, 29 }, .{ 2020, 13, 1 }, .{ 2020, 0, 1 }, .{ 2020, 1, 32 }, .{ 2020, 4, 31 }, .{ 2020, 1, 0 }, .{ 1900, 2, 29 }, .{ std.math.maxInt(i64), 1, 1 } }) |bad|
        try T.expectError(error.DateOutOfRange, makeDate(bad[0], bad[1], bad[2]));
    try T.expectEqual(@as(i64, 11016), try makeDate(2000, 2, 29));
}

test "date_diff counts boundaries crossed, not periods elapsed, and is NULL for infinity" {
    const T = std.testing;
    const d = struct {
        fn at(y: i64, m: i64, day: i64) i64 {
            return makeDate(y, m, day) catch unreachable;
        }
    }.at;
    try T.expectEqual(@as(?i64, 1), try diff(.month, .date, d(2020, 1, 31), .date, d(2020, 2, 1)));
    try T.expectEqual(@as(?i64, -1), try diff(.month, .date, d(2020, 3, 1), .date, d(2020, 2, 29)));
    try T.expectEqual(@as(?i64, 1), try diff(.year, .date, d(2019, 12, 31), .date, d(2020, 1, 1)));
    try T.expectEqual(@as(?i64, 1), try diff(.quarter, .date, d(2020, 3, 31), .date, d(2020, 4, 1)));
    try T.expectEqual(@as(?i64, 0), try diff(.quarter, .date, d(2020, 4, 1), .date, d(2020, 6, 30)));
    // A week is the day count over 7, truncated: 6 days are none, 7 are one, -6 none, -8 minus one.
    try T.expectEqual(@as(?i64, 0), try diff(.week, .date, d(2020, 1, 1), .date, d(2020, 1, 7)));
    try T.expectEqual(@as(?i64, 1), try diff(.week, .date, d(2020, 1, 1), .date, d(2020, 1, 8)));
    try T.expectEqual(@as(?i64, 0), try diff(.week, .date, d(2020, 1, 7), .date, d(2020, 1, 1)));
    try T.expectEqual(@as(?i64, -1), try diff(.week, .date, d(2020, 1, 9), .date, d(2020, 1, 1)));
    try T.expectEqual(@as(?i64, 0), try diff(.week, .date, d(2020, 1, 5), .date, d(2020, 1, 6)));
    // A TIMESTAMP_NS reaches microseconds to the nearest first: 499 ns short of midnight is midnight.
    try T.expectEqual(@as(?i64, 0), try diff(.second, .ts_us, 0, .ts_ns, -499));
    try T.expectEqual(@as(?i64, 1), try diff(.second, .ts_ns, -500, .ts_us, 0));
    // 23:59:59.5 on 2019-12-31 to 00:00:00.25 the next day.
    const a: i64 = d(2019, 12, 31) * 86_400_000_000 + 86_399_500_000;
    const b: i64 = d(2020, 1, 1) * 86_400_000_000 + 250_000;
    for ([_]struct { p: ast.DiffPart, want: i64 }{
        .{ .p = .day, .want = 1 },        .{ .p = .hour, .want = 1 },          .{ .p = .minute, .want = 1 },
        .{ .p = .second, .want = 1 },     .{ .p = .millisecond, .want = 750 }, .{ .p = .microsecond, .want = 750_000 },
        .{ .p = .year, .want = 1 },       .{ .p = .decade, .want = 1 },        .{ .p = .century, .want = 0 },
        .{ .p = .millennium, .want = 0 }, .{ .p = .week, .want = 0 },
    }) |c| try T.expectEqual(@as(?i64, c.want), try diff(c.p, .ts_us, a, .ts_us, b));
    // A DATE is its midnight and a mix of units compares on the same clock.
    try T.expectEqual(@as(?i64, 24), try diff(.hour, .date, d(2020, 1, 1), .date, d(2020, 1, 2)));
    try T.expectEqual(@as(?i64, 1), try diff(.day, .date, d(2020, 1, 1), .ts_ms, (d(2020, 1, 2) * 86_400_000) + 43_200_000));
    // Infinity, either side and either kind of time.
    try T.expectEqual(@as(?i64, null), try diff(.day, .date, std.math.maxInt(i32), .date, d(2020, 1, 1)));
    try T.expectEqual(@as(?i64, null), try diff(.day, .ts_us, 0, .ts_us, std.math.maxInt(i64)));
}

test "strftime formats as DuckDB 2.0.0 does" {
    const T = std.testing;
    var arena = std.heap.ArenaAllocator.init(T.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const ts = makeDate(2024, 3, 5) catch unreachable;
    const us: i64 = ts * 86_400_000_000 + (7 * 3600 + 8 * 60 + 9) * 1_000_000 + 12_345;
    const cases = [_][2][]const u8{
        .{ "%Y|%y|%m|%-m|%d|%-d|%H|%-H|%I|%-I|%p", "2024|24|03|3|05|5|07|7|07|7|AM" },
        .{ "%M|%-M|%S|%-S|%f|%g|%n|%j|%-j", "08|8|09|9|012345|012|012345000|065|65" },
        .{ "%a|%A|%b|%B|%h|%w|%u|%U|%W|%V|%G", "Tue|Tuesday|Mar|March|Mar|2|2|09|10|10|2024" },
        .{ "%c|%x|%X|%T|%z|%Z|%%|%-d/%-m/%-y", "2024-03-05 07:08:09|2024-03-05|07:08:09|07:08:09|+00||%|5/3/24" },
        .{ "é日%Yx", "é日2024x" },
    };
    for (cases) |c| {
        const f = try Format.compile(a, c[0], false);
        var out: std.ArrayList(u8) = .empty;
        try f.render(a, &out, .ts_us, us);
        try T.expectEqualStrings(c[1], out.items);
    }
    // The zone's name is UTC only for a TIMESTAMP WITH TIME ZONE.
    var out: std.ArrayList(u8) = .empty;
    try (try Format.compile(a, "%Z|%H", true)).render(a, &out, .ts_us, us);
    try T.expectEqualStrings("UTC|07", out.items);
    // 12-hour clock around midnight and noon, and the week fields at a year's edges.
    const edge = [_]struct { f: []const u8, d: [3]i64, want: []const u8 }{
        .{ .f = "%I|%p", .d = .{ 2024, 3, 5 }, .want = "12|AM" },
        .{ .f = "%U|%W|%V|%G|%j|%u|%w", .d = .{ 2024, 12, 30 }, .want = "52|53|01|2025|365|1|1" },
        .{ .f = "%U|%W|%V|%G|%u|%w", .d = .{ 2021, 1, 3 }, .want = "01|00|53|2020|7|0" },
        .{ .f = "%U|%W|%V|%G", .d = .{ 2020, 12, 31 }, .want = "52|52|53|2020" },
        .{ .f = "%Y|%y|%G|%j|%a|%U|%V", .d = .{ 5, 1, 2 }, .want = "0005|05|0004|002|Sun|01|53" },
        .{ .f = "%Y|%y|%G", .d = .{ 10000, 1, 1 }, .want = "10000|00|9999" },
        .{ .f = "%Y|%y|%m|%d|%G|%j", .d = .{ -1, 3, 5 }, .want = "-1|01|03|05|-1|064" },
        .{ .f = "%Y|%y|%G", .d = .{ 0, 1, 1 }, .want = "0000|00|-1" },
    };
    for (edge) |e| {
        var o: std.ArrayList(u8) = .empty;
        const days = try makeDate(e.d[0], e.d[1], e.d[2]);
        try (try Format.compile(a, e.f, false)).render(a, &o, .date, days);
        try T.expectEqualStrings(e.want, o.items);
    }
    var noon: std.ArrayList(u8) = .empty;
    try (try Format.compile(a, "%I|%p|%I", false)).render(a, &noon, .ts_us, ts * 86_400_000_000 + 12 * 3_600_000_000);
    try T.expectEqualStrings("12|PM|12", noon.items);
    var inf: std.ArrayList(u8) = .empty;
    try (try Format.compile(a, "%Y", false)).render(a, &inf, .date, std.math.maxInt(i32));
    try (try Format.compile(a, "%Y", false)).render(a, &inf, .ts_us, -std.math.maxInt(i64));
    try T.expectEqualStrings("infinity-infinity", inf.items);
    // What DuckDB refuses.
    for ([_][]const u8{ "", "%", "a%-", "%e", "%Q", "%D", "%F", "%R", "%s", "%-Y", "%-" }) |bad|
        try T.expectError(error.InvalidFormat, Format.compile(a, bad, false));
}

test "date_part of a TIMESTAMP_NS floors to microseconds, where date_trunc and the casts round" {
    // 1969-12-31 23:59:59.999999999: the last nanosecond before the epoch.
    try std.testing.expectEqual(@as(i64, 1969), try partOf(.year, .ts_ns, -1));
    try std.testing.expectEqual(@as(i64, 59), try partOf(.second, .ts_ns, -1));
    try std.testing.expectEqual(@as(i64, 59_999), try partOf(.millisecond, .ts_ns, -1));
    try std.testing.expectEqual(@as(i64, 59_999_999), try partOf(.microsecond, .ts_ns, -1));
    // Half a microsecond past the epoch is still the epoch's microsecond 0.
    try std.testing.expectEqual(@as(i64, 0), try partOf(.microsecond, .ts_ns, 500));
    try std.testing.expectEqual(@as(i64, 1), try partOf(.microsecond, .ts_ns, 1_000));
    // The microsecond units are untouched.
    try std.testing.expectEqual(@as(i64, 59_999_999), try partOf(.microsecond, .ts_us, -1));
    // date_trunc still goes through the nearest microsecond, as DuckDB does.
    try std.testing.expectEqual(@as(i64, 0), try trunc(.second, .ts_ns, -1));
}

test "calendar: epoch counts and seconds are DuckDB 2.0.0's, an infinite time is NULL" {
    const T = std.testing;
    const inf = std.math.maxInt(i64);
    try T.expectEqual(@as(?i64, 1577836800123), try epochCount(.ms, .ts_us, 1577836800123456));
    try T.expectEqual(@as(?i64, 0), try epochCount(.ms, .ts_us, -1));
    try T.expectEqual(@as(?i64, 1), try epochCount(.ms, .ts_us, 500));
    try T.expectEqual(@as(?i64, -1), try epochCount(.ms, .ts_us, -500));
    try T.expectEqual(@as(?i64, 0), try epochCount(.ms, .ts_ns, 499_499));
    try T.expectEqual(@as(?i64, 1), try epochCount(.ms, .ts_ns, 499_500));
    try T.expectEqual(@as(?i64, -1), try epochCount(.us, .ts_ns, -500));
    try T.expectEqual(@as(?i64, 0), try epochCount(.us, .ts_ns, 500));
    try T.expectEqual(@as(?i64, 0), try epochCount(.us, .ts_ns, 999));
    try T.expectEqual(@as(?i64, -1), try epochCount(.us, .ts_ns, -1));
    try T.expectEqual(@as(?i64, 1), try epochCount(.us, .ts_ns, 1_999));
    try T.expectEqual(@as(?f64, 2636275384.731065), try epochSeconds(.ts_ns, false, 2636275384731065826));
    try T.expectEqual(@as(?i64, 1577836800123456789), try epochCount(.ns, .ts_ns, 1577836800123456789));
    try T.expectEqual(@as(?i64, 1577836800000), try epochCount(.ms, .date, 18262));
    try T.expectEqual(@as(?i64, null), try epochCount(.us, .ts_us, inf));
    try T.expectEqual(@as(?i64, null), try epochCount(.ms, .date, std.math.maxInt(i32)));
    try T.expectError(error.ConversionOutOfRange, epochCount(.us, .date, 200_000_000));
    try T.expectError(error.ConversionOutOfRange, epochCount(.ns, .ts_us, 9_223_372_036_854_776));
    try T.expectError(error.ConversionOutOfRange, epochCount(.ms, .ts_us, 9_223_372_036_854_775_500));
    try T.expectEqual(@as(?f64, 1577836800.123456), try epochSeconds(.ts_us, false, 1577836800123456));
    try T.expectEqual(@as(?f64, -1e-06), try epochSeconds(.ts_us, false, -1));
    try T.expectEqual(@as(?f64, 1577836800.0), try epochSeconds(.date, false, 18262));
    try T.expectEqual(@as(?f64, 4724991793.3989935), try epochSeconds(.ts_us, true, 4724991793398994));
    try T.expectEqual(@as(?f64, 4724991793.398994), try epochSeconds(.ts_us, false, 4724991793398994));
    try T.expectEqual(@as(?f64, null), try epochSeconds(.ts_us, false, -inf));
    try T.expectEqual(@as(?f64, -9223372036854.775), try epochSeconds(.ts_us, true, -9223372036854775806));
    try T.expectEqual(@as(?f64, -9223372036854.775), try epochSeconds(.ts_us, true, -9223372036854775805));
    try T.expectEqual(@as(?f64, -9223372036854.773), try epochSeconds(.ts_us, true, -9223372036854775001));
    try T.expectEqual(@as(?f64, -9223372036854.775), try epochSeconds(.ts_us, true, -9223372036854775000));
    try T.expectEqual(@as(?f64, -9223372036854.775), try epochSeconds(.ts_us, false, -9223372036854775806));
    try T.expectEqual(@as(?f64, null), try epochSeconds(.ts_us, true, -inf));
    try T.expectEqual(@as(?f64, 9223372036854.775), try epochSeconds(.ts_us, true, 9223372036854775806));
}

test "calendar: casting between DATE and TIMESTAMP matches DuckDB 2.0.0" {
    const T = std.testing;
    const ms_per_day = us_per_day / 1000;
    try T.expectEqual(@as(i64, -1), try temporalCast(true, .ts_us, null, false, -1));
    try T.expectEqual(@as(i64, 0), try temporalCast(true, .ts_us, null, false, 0));
    try T.expectEqual(@as(i64, 0), try temporalCast(true, .ts_us, null, false, us_per_day - 1));
    try T.expectEqual(@as(i64, -1), try temporalCast(true, .ts_us, null, false, -us_per_day));
    try T.expectEqual(@as(i64, -2), try temporalCast(true, .ts_us, null, false, -us_per_day - 1));
    try T.expectEqual(@as(i64, -1), try temporalCast(true, .ts_ms, null, false, -1));
    try T.expectEqual(@as(i64, 1), try temporalCast(true, .ts_ms, null, false, ms_per_day));
    try T.expectEqual(@as(i64, 0), try temporalCast(false, .ts_ns, null, false, -1));
    try T.expectEqual(@as(i64, -1), try temporalCast(false, .ts_ns, null, false, -999));
    try T.expectEqual(@as(i64, -1), try temporalCast(false, .ts_ns, null, false, -500));
    try T.expectEqual(@as(i64, 0), try temporalCast(false, .ts_ns, null, false, -499));
    try T.expectEqual(@as(i64, 1), try temporalCast(false, .ts_ns, null, false, 500));
    try T.expectEqual(@as(i64, 1), try temporalCast(false, .ts_ns, null, false, 999));
    try T.expectEqual(@as(i64, 0), try temporalCast(true, .ts_ns, null, false, -1));
    try T.expectEqual(@as(i64, -1), try temporalCast(true, .ts_ns, null, false, -500));
    try T.expectEqual(@as(i64, 19782 * us_per_day), try temporalCast(false, .date, null, false, 19782));
    try T.expectEqual(@as(i64, -999_000), try temporalCast(false, .ts_ms, null, false, -999));
    try T.expectEqual(@as(i64, 106751991 * us_per_day), try temporalCast(false, .date, null, false, 106751991));
    try T.expectError(error.ConversionOutOfRange, temporalCast(false, .date, null, false, 106751992));
    try T.expectError(error.ConversionOutOfRange, temporalCast(false, .ts_ms, null, false, std.math.maxInt(i64) - 1));
    try T.expectEqual(@as(i64, std.math.maxInt(i64)), try temporalCast(false, .date, null, false, std.math.maxInt(i32)));
    try T.expectEqual(@as(i64, -std.math.maxInt(i32)), try temporalCast(true, .ts_ns, null, false, -std.math.maxInt(i64)));
    try T.expectEqual(@as(i64, std.math.maxInt(i64)), try temporalCast(false, .ts_ms, null, false, std.math.maxInt(i64)));
    try T.expectEqual(@as(i64, -165), try temporalCast(true, .date, null, false, -165));
    try T.expectEqual(@as(i64, -47524859999999), try temporalCast(false, .ts_us, null, false, -47524859999999));
    try T.expectError(error.ConversionOutOfRange, temporalCast(true, .ts_ms, null, false, 185542587187200000));
    try T.expectEqual(@as(i64, 106751991), try temporalCast(true, .ts_ms, null, false, 9223372036854775));
    try T.expectEqual(@as(i64, -106751992), try temporalCast(true, .ts_ms, null, false, -9223372036854775));
    try T.expectEqual(@as(i64, -9223372022400000000), try temporalCast(false, .ts_ms, null, false, -9223372022400000));
    try T.expectEqual(@as(i64, -9223372022400001000), try temporalCast(false, .ts_ms, null, false, -9223372022400001));
    try T.expectEqual(@as(i64, -1), try temporalCast(true, .ts_ns, null, true, -1));
    try T.expectEqual(@as(i64, 0), try temporalCast(true, .ts_ns, null, false, -1));
    try T.expectEqual(@as(i64, 0), try temporalCast(true, .ts_ns, null, true, ns_per_day - 1));
    try T.expectEqual(@as(i64, 45296789000), try temporalCast(false, .time_ms, .time_us, false, 45296789));
    try T.expectEqual(@as(i64, 45296789000000), try temporalCast(false, .time_ms, .time_ns, false, 45296789));
    try T.expectEqual(@as(i64, 45296789001000), try temporalCast(false, .time_us, .time_ns, false, 45296789001));
    try T.expectEqual(@as(i64, 86400_000_000_000), try temporalCast(false, .time_ms, .time_ns, false, 86400_000));
}
