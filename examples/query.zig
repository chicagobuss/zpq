//! zpq as a Zig module: runs one SQL query in this process and prints its rows as JSON lines.
//!
//!     zig build example -- "SELECT count(*) AS n FROM 'input.parquet'"
//!
//! docs/zig-module.md says how to add the module to a project.
const std = @import("std");
const zpq = @import("zpq");

/// Writes the answer of `sql` to `out`. After an error `diag` says which column or file it was about.
pub fn answer(gpa: std.mem.Allocator, sql: []const u8, out: *std.Io.Writer, diag: *zpq.core.diag.Diag) !void {
    // Parses, binds and plans the query, and reads the footers of its files. It must not move until `deinit`.
    var query: zpq.engine.Query = undefined;
    try query.init(gpa, sql, .{ .workers = 4, .memory = 1 << 30 }, null, diag);
    defer query.deinit();
    var lines = zpq.engine.jsonl.Sink.init(query.schema(), out, diag);
    _ = try query.runInto(gpa, lines.sink(), false);
}

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len != 2) return error.OneQueryExpected;
    var buffer: [4096]u8 = undefined;
    // `writer` would begin at the start of a file, over what is in it already.
    var out = std.Io.File.stdout().writerStreaming(init.io, &buffer);
    var diag: zpq.core.diag.Diag = .{};
    answer(init.gpa, args[1], &out.interface, &diag) catch |err| {
        std.log.err("{s} {s}", .{ zpq.frontend.failureMessage(err), diag.column.get() });
        std.process.exit(1);
    };
    try out.interface.flush();
}

test "the example answers a query, and names the column that a file doesn't have" {
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    var diag: zpq.core.diag.Diag = .{};
    const from = " FROM 'ci/fixtures/parquet/group_order.parquet'";
    try answer(std.testing.allocator, "SELECT count(*) AS n" ++ from, &out.writer, &diag);
    try std.testing.expectEqualStrings("{\"n\":12000}\n", out.written());
    try std.testing.expectError(error.UnknownColumn, answer(std.testing.allocator, "SELECT no_such" ++ from, &out.writer, &diag));
    try std.testing.expectEqualStrings("no_such", diag.column.get());
}
