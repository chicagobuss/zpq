//! JSON: one array of objects, `[{...},{...}]\n`, or `[]\n` if there are no rows.
//!
//! `engine/json_string.zig` writes names, texts and numbers that aren't finite, so they are the same as today's.
const std = @import("std");
const C = @import("../contract.zig");
const Diag = @import("../../core/diag.zig").Diag;
const cells = @import("cells.zig");
const text = @import("text.zig");

pub const Sink = text.Sink(Format);

const Format = struct {
    pub const name = "json";
    pub const between = ",";

    pub fn open(w: *std.Io.Writer, _: C.Schema, _: ?[]const C.Bound.Shape) !void {
        try w.writeByte('[');
    }

    pub const row = cells.object;

    pub fn close(w: *std.Io.Writer) !void {
        try w.writeAll("]\n");
    }
};

fn runJsonScenario(a: std.mem.Allocator) !void {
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
        "[{\"ok\":true,\"n\":-7,\"x\":1.5,\"a\\\"b\":\"hi\\n\\\"there\\\"\"}," ++
        "{\"ok\":null,\"n\":42,\"x\":\"NaN\",\"a\\\"b\":\"caf\xc3\xa9\"}," ++
        "{\"ok\":false,\"n\":null,\"x\":\"-Infinity\",\"a\\\"b\":\"hi\\n\\\"there\\\"\"}]\n";
    try std.testing.expectEqualStrings(want, aw.written());
}

test "json: all types, dictionaries, NULLs, keep mask, escaping, NaN/Inf, and OOM" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runJsonScenario, .{});
}

test "json: empty writes []\\n, invalid UTF-8 sets diag, frames and schema mismatches refused" {
    const schema = [_]C.Field{.{ .name = "s", .meaning = .text }};
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();
    var diag: Diag = .{};
    var out = Sink.init(&schema, &aw.writer, &diag);
    const s = out.sink();

    try s.write(s.ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .bytes = &.{} } }}, .len = 0 } });
    try s.commit(s.ctx);
    try std.testing.expectEqualStrings("[]\n", aw.written());

    const dummy: u8 = 0;
    try std.testing.expectError(error.UnexpectedFrame, s.write(s.ctx, .{ .frame = .{ .rows = 1, .format = "parquet/rg-v1", .metadata = &dummy, .retain = undefined } }));
    try std.testing.expectError(error.SchemaMismatch, s.write(s.ctx, .{ .tile = .{ .columns = &.{}, .len = 1 } }));
    try std.testing.expectError(error.ColumnNotRead, s.write(s.ctx, .{ .tile = .{
        .columns = &.{.{ .data = .omitted }},
        .len = 1,
    } }));

    const bad = [_]C.Text{"\xff"};
    try std.testing.expectError(error.InvalidUtf8, s.write(s.ctx, .{ .tile = .{
        .columns = &.{.{ .data = .{ .bytes = &bad } }},
        .len = 1,
    } }));
    try std.testing.expectEqualStrings("s", diag.column.get());
}

test "json: avg_state shape emits object with double, negative 39-digit decimal, and null/zero" {
    const dec_sum = @import("../../core/dec_sum.zig");
    const schema = [_]C.Field{
        .{ .name = "__sum", .meaning = C.Meaning.float64, .nullable = true },
        .{ .name = "__count", .meaning = C.Meaning.int64, .nullable = false },
        .{ .name = "__sum", .meaning = .{ .binary = .{ .fixed_len = 24 } }, .nullable = true },
        .{ .name = "__count", .meaning = C.Meaning.int64, .nullable = false },
    };
    const shape = [_]C.Bound.Shape{
        .{ .name = "f", .is = .{ .avg_state = .{ .sum = 0, .count = 1, .decimal_scale = null } } },
        .{ .name = "d", .is = .{ .avg_state = .{ .sum = 2, .count = 3, .decimal_scale = 2 } } },
    };
    var neg_buf: [24]u8 = undefined;
    dec_sum.writeI192Le(&neg_buf, -309_999_999_999_999_999_999_999_999_999_999_999_999);
    const f_sums = [_]f64{ 7.5, 0.0 };
    const f_cnts = [_]i64{ 2, 0 };
    const d_sums = [_]C.Text{ &neg_buf, "" };
    const d_cnts = [_]i64{ 4, 0 };
    const v1 = [_]u64{0b01};
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();
    var out = Sink.initShape(&schema, &shape, &aw.writer, null);
    const s = out.sink();
    try s.write(s.ctx, .{ .tile = .{
        .len = 2,
        .columns = &.{
            .{ .valid = &v1, .data = .{ .double = &f_sums } },
            .{ .data = .{ .int = &f_cnts } },
            .{ .valid = &v1, .data = .{ .bytes = &d_sums } },
            .{ .data = .{ .int = &d_cnts } },
        },
    } });
    try s.commit(s.ctx);
    try std.testing.expectEqualStrings(
        "[{\"f\":{\"sum\":7.5,\"count\":2},\"d\":{\"sum\":-3099999999999999999999999999999999999.99,\"count\":4}}," ++
            "{\"f\":{\"sum\":null,\"count\":0},\"d\":{\"sum\":null,\"count\":0}}]\n",
        aw.written(),
    );
}
