//! JSONL: an object for each row, on a line of its own.
const std = @import("std");
const C = @import("../contract.zig");
const Diag = @import("../../core/diag.zig").Diag;
const cells = @import("cells.zig");
const text = @import("text.zig");

pub const Sink = text.Sink(Format);
pub const Stdout = text.Stdout(Format);

const Format = struct {
    pub const name = "jsonl";
    pub const between = "";

    pub fn open(_: *std.Io.Writer, _: C.Schema) !void {}

    pub fn row(w: *std.Io.Writer, schema: C.Schema, tile: C.Tile, lane: usize, diag: ?*Diag) !void {
        try cells.object(w, schema, tile, lane, diag);
        try w.writeByte('\n');
    }

    pub fn close(_: *std.Io.Writer) !void {}
};

// ---------------------------------------------------------------------------
// Tests: all 4 types, dicts, NULLs, keep mask, escaping, NaN/Inf, invalid UTF-8,
// frame rejection, empty input, and OOM.
// ---------------------------------------------------------------------------

fn runJsonlScenario(a: std.mem.Allocator) !void {
    const schema = [_]C.Field{
        .{ .name = "ok", .meaning = .boolean, .nullable = true },
        .{ .name = "n", .meaning = C.Meaning.int64, .nullable = true },
        .{ .name = "x", .meaning = C.Meaning.float64, .nullable = true },
        .{ .name = "a\"b", .meaning = .text, .nullable = true },
    };
    var aw: std.Io.Writer.Allocating = .init(a);
    defer aw.deinit();
    var out = Sink.init(&schema, &aw.writer, null);
    const s = out.sink();

    const ok = [_]bool{ true, false, true, false };
    const ok_v = [_]u64{0b1011};
    const ns = [_]i64{ -7, 999, 42, 0 };
    const ns_v = [_]u64{0b0111};
    const xs = [_]f64{ 1.5, 0.0, std.math.nan(f64), -std.math.inf(f64) };
    const dict = [_]C.Text{ "hi\n\"there\"", "caf\xc3\xa9" };
    const codes = [_]u32{ 0, 1, 1, 0 };
    const keep = [_]u64{0b1101}; // drop row 1
    const cols = [_]C.Column{
        .{ .valid = &ok_v, .data = .{ .boolean = &ok } },
        .{ .valid = &ns_v, .data = .{ .int = &ns } },
        .{ .data = .{ .double = &xs } },
        .{ .data = .{ .dictionary = .{ .values = .{ .bytes = &dict }, .codes = &codes } } },
    };

    s.write(s.ctx, .{ .tile = .{ .columns = &cols, .len = 4, .keep = &keep } }) catch |err|
        return if (err == error.WriteFailed) error.OutOfMemory else err;
    s.commit(s.ctx) catch |err|
        return if (err == error.WriteFailed) error.OutOfMemory else err;

    const want =
        "{\"ok\":true,\"n\":-7,\"x\":1.5,\"a\\\"b\":\"hi\\n\\\"there\\\"\"}\n" ++
        "{\"ok\":null,\"n\":42,\"x\":\"NaN\",\"a\\\"b\":\"caf\xc3\xa9\"}\n" ++
        "{\"ok\":false,\"n\":null,\"x\":\"-Infinity\",\"a\\\"b\":\"hi\\n\\\"there\\\"\"}\n";
    try std.testing.expectEqualStrings(want, aw.written());
}

test "jsonl: all types, dictionaries, NULLs, keep mask, escaping, NaN/Inf, and OOM" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runJsonlScenario, .{});
}

test "jsonl: invalid UTF-8 fails, frames and schema mismatches are refused with errors, empty writes nothing" {
    const schema = [_]C.Field{.{ .name = "s", .meaning = .text }};
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();
    var out = Sink.init(&schema, &aw.writer, null);
    const s = out.sink();

    // Empty tile writes nothing
    try s.write(s.ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .bytes = &.{} } }}, .len = 0 } });
    try s.commit(s.ctx);
    try std.testing.expectEqualStrings("", aw.written());

    // Raw frames (null or non-null metadata) are cleanly refused on both Sink and Stdout
    const dummy: u8 = 0;
    try std.testing.expectError(error.UnexpectedFrame, s.write(s.ctx, .{ .frame = .{ .rows = 1, .format = "parquet/rg-v1", .retain = undefined } }));
    try std.testing.expectError(error.UnexpectedFrame, s.write(s.ctx, .{ .frame = .{ .segment = 1, .rows = 4, .format = "parquet/rg-v1", .metadata = &dummy, .retain = undefined } }));
    var stdout_sink: Stdout = .{};
    const ss = stdout_sink.open(&schema, null);
    try std.testing.expectError(error.UnexpectedFrame, ss.write(ss.ctx, .{ .frame = .{ .rows = 4, .format = "parquet/rg-v1", .metadata = &dummy, .retain = undefined } }));

    // Wrong column count refused cleanly
    try std.testing.expectError(error.SchemaMismatch, s.write(s.ctx, .{ .tile = .{ .columns = &.{}, .len = 1 } }));

    // Invalid UTF-8 in text value fails with InvalidUtf8 (matching engine/json_string.writeJsonText)
    const bad = [_]C.Text{"\xff"};
    try std.testing.expectError(error.InvalidUtf8, s.write(s.ctx, .{ .tile = .{
        .columns = &.{.{ .data = .{ .bytes = &bad } }},
        .len = 1,
    } }));
}
