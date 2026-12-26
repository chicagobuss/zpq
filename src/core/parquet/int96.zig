//! INT96 (legacy Spark/Impala timestamp) decode → exact nanoseconds since the Unix epoch.
//!
//! INT96 is a deprecated 12-byte fixed-width physical type, in practice always
//! a timestamp: the low 8 bytes are nanoseconds-of-day (little-endian i64), the
//! high 4 bytes are the Julian day number (little-endian i32). The conversion
//! follows Spark's signed day count and parquet-format 2.14's INT96_TIMESTAMP_ORDER:
//!
//!   epoch_ns = (julian_day - 2440588) * 86_400_000_000_000 + nanos_of_day
//!
//! i128 holds every instant exactly; the i64 form refuses values it cannot hold.

const std = @import("std");

pub const INT96_WIDTH: usize = 12;
const JULIAN_TO_UNIX_EPOCH_DAYS: i64 = 2440588;
const NANOSECONDS_PER_DAY: i64 = 86_400_000_000_000;

/// 12 little-endian bytes → nanoseconds since the Unix epoch. An instant that 64 bits of them cannot hold (before 1677
/// or after 2262), or a time of day outside one day, is refused; wrapped, either would read as another instant.
/// Caller guarantees `bytes.len >= 12`. Narrow only after exact signed arithmetic.
pub fn int96ToEpochNanos(bytes: []const u8) error{Int96OutOfRange}!i64 {
    const nanos_of_day = std.mem.readInt(i64, bytes[0..8], .little);
    if (nanos_of_day < 0 or nanos_of_day >= NANOSECONDS_PER_DAY) return error.Int96OutOfRange;
    // Widen before multiplying: the first i64 instant has a midnight outside i64.
    return std.math.cast(i64, int96ToNanos(bytes)) orelse error.Int96OutOfRange;
}

/// 12 little-endian bytes → nanoseconds since the Unix epoch, exactly, whatever the year: Spark writes 0001-01-01 and
/// 9999-12-31 as sentinels, past what 64 bits of nanoseconds hold. A time of day outside a day is added as it stands,
/// as other readers add it; every 12 bytes are some instant, and i128 holds them all.
pub fn int96ToNanos(bytes: []const u8) i128 {
    const nanos_of_day = std.mem.readInt(i64, bytes[0..8], .little);
    const julian_day = std.mem.readInt(i32, bytes[8..12], .little);
    const days_since_epoch = @as(i128, julian_day) - JULIAN_TO_UNIX_EPOCH_DAYS;
    return days_since_epoch * NANOSECONDS_PER_DAY + nanos_of_day;
}

const testing = std.testing;

test "int96ToEpochNanos matches duckdb's reference math" {
    // 1970-01-01 00:00:00 → julian 2440588, 0 nanos-of-day → 0.
    var b: [12]u8 = @splat(0);
    std.mem.writeInt(u32, b[8..12], 2440588, .little);
    try testing.expectEqual(@as(i64, 0), try int96ToEpochNanos(&b));

    // One day later, +1 second into the day.
    std.mem.writeInt(i64, b[0..8], 1_000_000_000, .little); // 1s in nanos
    std.mem.writeInt(u32, b[8..12], 2440589, .little);
    try testing.expectEqual(@as(i64, 86_400_000_000_000 + 1_000_000_000), try int96ToEpochNanos(&b));
}

test "regression: an INT96 instant past the nanosecond range, or a time of day outside one day, is refused" {
    var b: [12]u8 = @splat(0);
    // 0001-01-01 (julian 1721426) and 9999-12-31 (julian 5373484), Spark's sentinels: wrapped, they read as 1754
    // and as some other year.
    for ([_]u32{ 1721426, 5373484, 0, std.math.maxInt(u32) }) |day| {
        std.mem.writeInt(u32, b[8..12], day, .little);
        try testing.expectError(error.Int96OutOfRange, int96ToEpochNanos(&b));
    }
    std.mem.writeInt(u32, b[8..12], 2440588, .little);
    for ([_]i64{ -1, NANOSECONDS_PER_DAY }) |tod| {
        std.mem.writeInt(i64, b[0..8], tod, .little);
        try testing.expectError(error.Int96OutOfRange, int96ToEpochNanos(&b));
    }
    // The last instant i64 nanoseconds hold, 2262-04-11 23:47:16.854775807, still reads.
    const last_day: u32 = @intCast(@divFloor(std.math.maxInt(i64), NANOSECONDS_PER_DAY) + JULIAN_TO_UNIX_EPOCH_DAYS);
    std.mem.writeInt(u32, b[8..12], last_day, .little);
    std.mem.writeInt(i64, b[0..8], @mod(std.math.maxInt(i64), NANOSECONDS_PER_DAY), .little);
    try testing.expectEqual(@as(i64, std.math.maxInt(i64)), try int96ToEpochNanos(&b));
}

test "regression: an INT96 instant reads exactly in any year, as 64-bit nanoseconds do where they reach" {
    var b: [12]u8 = @splat(0);
    const Case = struct { day: u32, tod: i64 };
    // 0001-01-01, 1500-01-01, either side of the first and the last instant 64-bit nanoseconds hold
    // (1677-09-21 00:12:43.145224192, 2262-04-11 23:47:16.854775807), and 9999-12-31.
    for ([_]Case{
        .{ .day = 1721426, .tod = 0 },
        .{ .day = 2268924, .tod = 0 },
        .{ .day = 2333836, .tod = 763145224191 },
        .{ .day = 2333836, .tod = 763145224192 },
        .{ .day = 2547339, .tod = 85636854775807 },
        .{ .day = 2547339, .tod = 85636854775808 },
        .{ .day = 5373484, .tod = NANOSECONDS_PER_DAY - 1 },
        .{ .day = 2440588, .tod = -1 },
    }) |c| {
        std.mem.writeInt(i64, b[0..8], c.tod, .little);
        std.mem.writeInt(u32, b[8..12], c.day, .little);
        const want = (@as(i128, c.day) - JULIAN_TO_UNIX_EPOCH_DAYS) * NANOSECONDS_PER_DAY + c.tod;
        try testing.expectEqual(want, int96ToNanos(&b));
        // Where 64 bits answer, the two agree to the nanosecond, so in-range answers are what they were.
        if (int96ToEpochNanos(&b)) |w| try testing.expectEqual(want, w) else |_| {}
    }
    std.mem.writeInt(i64, b[0..8], 0, .little);
    std.mem.writeInt(u32, b[8..12], 1721426, .little);
    try testing.expectEqual(@as(i128, -62135596800) * 1_000_000_000, int96ToNanos(&b));
}

test "INT96 signed Julian days stay exact and narrow only when representable" {
    var b: [12]u8 = @splat(0);
    for ([_]struct { day: i32, want: i128 }{
        .{ .day = -1, .want = -210866889600000000000 },
        .{ .day = std.math.minInt(i32), .want = -185753453990400000000000 },
        .{ .day = std.math.maxInt(i32), .want = 185331720297600000000000 },
    }) |c| {
        std.mem.writeInt(i32, b[8..12], c.day, .little);
        try testing.expectEqual(c.want, int96ToNanos(&b));
        try testing.expectError(error.Int96OutOfRange, int96ToEpochNanos(&b));
    }
    const first = std.math.minInt(i64);
    const first_day: i32 = @intCast(@divFloor(first, NANOSECONDS_PER_DAY) + JULIAN_TO_UNIX_EPOCH_DAYS);
    std.mem.writeInt(i32, b[8..12], first_day, .little);
    std.mem.writeInt(i64, b[0..8], @mod(first, NANOSECONDS_PER_DAY), .little);
    try testing.expectEqual(first, try int96ToEpochNanos(&b));
    std.mem.writeInt(i64, b[0..8], @mod(first, NANOSECONDS_PER_DAY) - 1, .little);
    try testing.expectError(error.Int96OutOfRange, int96ToEpochNanos(&b));
}
