//! Scalar subqueries, `x > (SELECT avg(y) FROM ...)`, as text: where they stand, and the constant that takes the place of
//! each. The engine runs the subquery first, as a query of its own, and the query around it then runs with its value
//! written as `CAST(<literal> AS <type>)`. Such a constant compares and computes as a column of that type, so nothing
//! that plans or runs a query knows that a subquery was there.
const std = @import("std");
/// The constants that stand for subqueries in the query this thread reads: a message shows a subquery, not its value.
pub threadlocal var written: []const []const u8 = &.{};

/// `message` with each constant the query's author did not write as `(SELECT ...)`, in `buf`.
pub fn asWritten(buf: []u8, message: []const u8) []const u8 {
    var len: usize = 0;
    var i: usize = 0;
    outer: while (i < message.len and len < buf.len) {
        for (written) |w| if (std.mem.startsWith(u8, message[i..], w)) {
            const shown = "(SELECT ...)";
            const n = @min(shown.len, buf.len - len);
            @memcpy(buf[len..][0..n], shown[0..n]);
            len += n;
            i += w.len;
            continue :outer;
        };
        buf[len] = message[i];
        len += 1;
        i += 1;
    }
    return buf[0..len];
}

const testing = std.testing;

test "a message shows each subquery, not the value that stands for it" {
    const before = written;
    defer written = before;
    written = &.{ "CAST(5 AS BIGINT)", "CAST('it''s' AS VARCHAR)" };
    var buf: [64]u8 = undefined;
    try testing.expectEqualStrings("x > (SELECT ...) AND s = (SELECT ...)", asWritten(&buf, "x > CAST(5 AS BIGINT) AND s = CAST('it''s' AS VARCHAR)"));
    try testing.expectEqualStrings("x > (SE", asWritten(buf[0..7], "x > CAST(5 AS BIGINT)"));
}
