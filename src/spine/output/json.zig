//! JSON array output sink implementing `contract.Sink`.
//!
//! Streams a single JSON array (`[{...},{...}]\n`, or `[]\n` for zero rows) directly to an
//! `std.Io.Writer` (or stdout via `Stdout`), reusing `engine/json_string.zig` so keys, strings,
//! and non-finite floats match JSONL and today's engine byte-for-byte.
const std = @import("std");
const C = @import("../contract.zig");
const Diag = @import("../../core/diag.zig").Diag;
const json_string = @import("../../engine/json_string.zig");

const futex_io = std.Io.Threaded.global_single_threaded.io();

/// Streaming JSON array sink backed by any `*std.Io.Writer`. `staged = false` because bytes
/// flushed to stdout or a stream cannot be rolled back.
pub const Sink = struct {
    schema: C.Schema,
    writer: *std.Io.Writer,
    diag: ?*Diag = null,
    started: bool = false,
    emitted: usize = 0,

    pub fn init(schema: C.Schema, writer: *std.Io.Writer, diag: ?*Diag) Sink {
        return .{ .schema = schema, .writer = writer, .diag = diag };
    }

    pub fn sink(self: *Sink) C.Sink {
        return .{
            .ctx = self,
            .staged = false,
            .write = writeFn,
            .commit = commitFn,
            .abort = abortFn,
        };
    }

    fn writeFn(ctx: *anyopaque, offer: C.Offer) anyerror!void {
        const self: *Sink = @ptrCast(@alignCast(ctx));
        const tile = switch (offer) {
            .tile => |t| t,
            .frame => return error.UnexpectedFrame,
        };
        if (tile.columns.len != self.schema.len) return error.SchemaMismatch;
        const w = self.writer;

        for (0..tile.len) |r| {
            if (!C.isSet(tile.keep, r)) continue;
            if (!self.started) {
                try w.writeByte('[');
                self.started = true;
            }
            if (self.emitted > 0) try w.writeByte(',');
            try w.writeByte('{');
            for (self.schema, tile.columns, 0..) |field, col, ci| {
                if (ci > 0) try w.writeByte(',');
                try w.writeByte('"');
                try json_string.writeJsonString(w, field.name);
                try w.writeAll("\":");
                if (!C.isSet(col.valid, r)) {
                    try w.writeAll("null");
                } else {
                    writeCell(w, col, r) catch |err| {
                        if (err == error.InvalidUtf8) Diag.setColumn(self.diag, field.name);
                        return err;
                    };
                }
            }
            try w.writeByte('}');
            self.emitted += 1;
        }
    }

    fn commitFn(ctx: *anyopaque) anyerror!void {
        const self: *Sink = @ptrCast(@alignCast(ctx));
        try self.writer.writeAll(if (self.started) "]\n" else "[]\n");
        try self.writer.flush();
    }

    fn abortFn(_: *anyopaque) void {}
};

/// Buffered JSON array sink writing straight to process stdout. Call `open` in place so the
/// internal buffer pointer stays valid for the lifetime of the sink.
pub const Stdout = struct {
    buf: [4096]u8 = undefined,
    file_writer: std.Io.File.Writer = undefined,
    inner: Sink = undefined,

    pub fn open(self: *Stdout, schema: C.Schema, diag: ?*Diag) C.Sink {
        self.file_writer = std.Io.File.stdout().writer(futex_io, &self.buf);
        self.inner = Sink.init(schema, &self.file_writer.interface, diag);
        return self.inner.sink();
    }
};

fn writeCell(w: *std.Io.Writer, col: C.Column, row: usize) !void {
    switch (col.data) {
        .boolean => |s| try w.writeAll(if (s[row]) "true" else "false"),
        .int => |s| try w.print("{d}", .{s[row]}),
        .double => |s| try json_string.writeJsonFloat(w, s[row]),
        .text => |s| try writeJsonTextQuoted(w, s[row]),
        .dictionary => |d| {
            const code = d.codes[row];
            switch (d.values) {
                .boolean => |v| try w.writeAll(if (v[code]) "true" else "false"),
                .int => |v| try w.print("{d}", .{v[code]}),
                .double => |v| try json_string.writeJsonFloat(w, v[code]),
                .text => |v| try writeJsonTextQuoted(w, v[code]),
            }
        },
        .omitted => return error.ColumnNotRead,
    }
}

fn writeJsonTextQuoted(w: *std.Io.Writer, s: C.Text) !void {
    try w.writeByte('"');
    try json_string.writeJsonText(w, s);
    try w.writeByte('"');
}

fn runJsonScenario(a: std.mem.Allocator) !void {
    const schema = [_]C.Field{
        .{ .name = "ok", .ty = .boolean, .nullable = true },
        .{ .name = "n", .ty = .int, .nullable = true },
        .{ .name = "x", .ty = .double, .nullable = true },
        .{ .name = "a\"b", .ty = .text, .nullable = true },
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
        .{ .data = .{ .dictionary = .{ .values = .{ .text = &dict }, .codes = &codes } } },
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
    const schema = [_]C.Field{.{ .name = "s", .ty = .text }};
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();
    var diag: Diag = .{};
    var out = Sink.init(&schema, &aw.writer, &diag);
    const s = out.sink();

    try s.write(s.ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .text = &.{} } }}, .len = 0 } });
    try s.commit(s.ctx);
    try std.testing.expectEqualStrings("[]\n", aw.written());

    const dummy: u8 = 0;
    try std.testing.expectError(error.UnexpectedFrame, s.write(s.ctx, .{ .frame = .{ .ordinal = 0, .rows = 1, .format = "parquet/rg-v1", .metadata = &dummy } }));
    try std.testing.expectError(error.SchemaMismatch, s.write(s.ctx, .{ .tile = .{ .columns = &.{}, .len = 1 } }));
    try std.testing.expectError(error.ColumnNotRead, s.write(s.ctx, .{ .tile = .{
        .columns = &.{.{ .data = .omitted }},
        .len = 1,
    } }));

    const bad = [_]C.Text{"\xff"};
    try std.testing.expectError(error.InvalidUtf8, s.write(s.ctx, .{ .tile = .{
        .columns = &.{.{ .data = .{ .text = &bad } }},
        .len = 1,
    } }));
    try std.testing.expectEqualStrings("s", diag.column.get());
}
