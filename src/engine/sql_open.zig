//! Opening a SQL query's tables, for the CLI, the service and libzpq alike.
const std = @import("std");
const bound_plan = @import("bound_plan.zig");

/// Where an attempt at a query writes its answer. Every caller must say: a query that failed is run again only when
/// nothing the failed attempt wrote can have reached anyone.
pub const Output = enum {
    /// A file or buffer of the attempt's own, which its failure discards.
    own,
    /// Bytes leave as they are written: stdout, a pipe, an embedder's sink.
    shared,
};

/// Whether an attempt that failed while it ran may run again. A row query publishes as it scans, so a later read that
/// finds a table changed would publish its first rows twice. An aggregate, a join's rows included, publishes only once
/// its reads are done.
pub fn mayRetry(output: Output, kind: bound_plan.Kind) bool {
    return output == .own or kind != .rows;
}

test "retry_refused_after_publish" {
    // Rows that went to stdout or an embedder's sink are out: the attempt that wrote them is not repeated.
    try std.testing.expect(!mayRetry(.shared, .rows));
    // The same rows into the attempt's own file or buffer are thrown away with it.
    try std.testing.expect(mayRetry(.own, .rows));
    // An aggregate has published nothing when a read fails.
    try std.testing.expect(mayRetry(.shared, .grouped));
    try std.testing.expect(mayRetry(.shared, .scalar));
}
