//! JSONL output sink implementing `contract.Sink`.
//!
//! Writes one JSON object per kept row of each contract `Tile` directly to an `std.Io.Writer`
//! (or stdout via `Stdout`), using `engine/json_string.zig` for JSON key and UTF-8 text escaping.
//! Knows only the output `Schema` — nothing about SQL, queries, or file formats.
const std = @import("std");
const C = @import("../contract.zig");
const json_string = @import("../../engine/json_string.zig");

const futex_io = std.Io.Threaded.global_single_threaded.io();

/// Streaming JSONL sink backed by any `*std.Io.Writer`. `staged = false` because bytes
/// flushed to stdout or a stream cannot be rolled back.
pub const Sink = struct {
    schema: C.Schema,
    writer: *std.Io.Writer,

    pub fn init(schema: C.Schema, writer: *std.Io.Writer) Sink {
        return .{ .schema = schema, .writer = writer };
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
            try w.writeByte('{');
            for (self.schema, tile.columns, 0..) |field, col, ci| {
                if (ci > 0) try w.writeByte(',');
                try w.writeByte('"');
                try json_string.writeJsonString(w, field.name);
                try w.writeAll("\":");
                if (!C.isSet(col.valid, r)) {
                    try w.writeAll("null");
                } else {
                    try writeCell(w, field.meaning, col, r);
                }
            }
            try w.writeAll("}\n");
        }
    }

    fn commitFn(ctx: *anyopaque) anyerror!void {
        const self: *Sink = @ptrCast(@alignCast(ctx));
        try self.writer.flush();
    }

    fn abortFn(_: *anyopaque) void {}
};

/// Buffered JSONL sink writing straight to process stdout. Call `open` in place so the
/// internal buffer pointer stays valid for the lifetime of the sink.
pub const Stdout = struct {
    buf: [4096]u8 = undefined,
    file_writer: std.Io.File.Writer = undefined,
    inner: Sink = undefined,

    pub fn open(self: *Stdout, schema: C.Schema) C.Sink {
        self.file_writer = std.Io.File.stdout().writer(futex_io, &self.buf);
        self.inner = Sink.init(schema, &self.file_writer.interface);
        return self.inner.sink();
    }
};

fn writeCell(w: *std.Io.Writer, meaning: C.Meaning, col: C.Column, row: usize) !void {
    switch (col.data) {
        .dictionary => |d| try writePlainCell(w, meaning, d.values, d.codes[row]),
        .omitted => return error.ColumnNotRead,
        inline else => |s, tag| try writePlainCell(w, meaning, @unionInit(C.Plain, @tagName(tag), s), row),
    }
}

fn writePlainCell(w: *std.Io.Writer, meaning: C.Meaning, values: C.Plain, idx: usize) !void {
    switch (meaning) {
        .decimal => |d| {
            const unscaled: i128 = switch (values) {
                .int => |s| s[idx],
                .wide => |s| s[idx],
                else => return error.SchemaMismatch,
            };
            try json_string.writeDecimal(w, unscaled, d.scale);
        },
        .boolean, .null_only => switch (values) {
            .boolean => |s| try w.writeAll(if (s[idx]) "true" else "false"),
            else => return error.SchemaMismatch,
        },
        .int => switch (values) {
            .int => |s| try w.print("{d}", .{s[idx]}),
            .wide => |s| try w.print("{d}", .{s[idx]}),
            else => return error.SchemaMismatch,
        },
        .float => |fl| switch (values) {
            .double => |s| if (fl == .f32)
                try json_string.writeJsonFloat(w, @as(f32, @floatCast(s[idx])))
            else
                try json_string.writeJsonFloat(w, s[idx]),
            else => return error.SchemaMismatch,
        },
        .text => switch (values) {
            .bytes => |s| try writeJsonTextQuoted(w, s[idx]),
            else => return error.SchemaMismatch,
        },
        else => switch (values) {
            .boolean => |s| try w.writeAll(if (s[idx]) "true" else "false"),
            .int => |s| try w.print("{d}", .{s[idx]}),
            .wide => |s| try w.print("{d}", .{s[idx]}),
            .double => |s| try json_string.writeJsonFloat(w, s[idx]),
            .bytes => |s| try writeJsonTextQuoted(w, s[idx]),
        },
    }
}

fn writeJsonTextQuoted(w: *std.Io.Writer, s: C.Text) !void {
    try w.writeByte('"');
    try json_string.writeJsonText(w, s);
    try w.writeByte('"');
}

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
    var out = Sink.init(&schema, &aw.writer);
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
    var out = Sink.init(&schema, &aw.writer);
    const s = out.sink();

    // Empty tile writes nothing
    try s.write(s.ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .bytes = &.{} } }}, .len = 0 } });
    try s.commit(s.ctx);
    try std.testing.expectEqualStrings("", aw.written());

    // Raw frames (null or non-null metadata) are cleanly refused on both Sink and Stdout
    const dummy: u8 = 0;
    try std.testing.expectError(error.UnexpectedFrame, s.write(s.ctx, .{ .frame = .{ .ordinal = 0, .rows = 1, .format = "parquet/rg-v1" } }));
    try std.testing.expectError(error.UnexpectedFrame, s.write(s.ctx, .{ .frame = .{ .ordinal = 1, .rows = 4, .format = "parquet/rg-v1", .metadata = &dummy } }));
    var stdout_sink: Stdout = .{};
    const ss = stdout_sink.open(&schema);
    try std.testing.expectError(error.UnexpectedFrame, ss.write(ss.ctx, .{ .frame = .{ .ordinal = 0, .rows = 4, .format = "parquet/rg-v1", .metadata = &dummy } }));

    // Wrong column count refused cleanly
    try std.testing.expectError(error.SchemaMismatch, s.write(s.ctx, .{ .tile = .{ .columns = &.{}, .len = 1 } }));

    // Invalid UTF-8 in text value fails with InvalidUtf8 (matching engine/json_string.writeJsonText)
    const bad = [_]C.Text{"\xff"};
    try std.testing.expectError(error.InvalidUtf8, s.write(s.ctx, .{ .tile = .{
        .columns = &.{.{ .data = .{ .bytes = &bad } }},
        .len = 1,
    } }));
}
