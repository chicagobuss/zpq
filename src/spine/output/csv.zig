//! RFC 4180 CSV output sink implementing `contract.Sink`.
//!
//! Writes a header row followed by one CSV record per kept row directly to an `std.Io.Writer`
//! (or stdout via `Stdout`). NULL is an empty field, an empty string is `""`, non-finite doubles
//! print unquoted (`NaN`, `Infinity`, `-Infinity`), and invalid UTF-8 fails with `InvalidUtf8`
//! naming the column on `diag`. Zero imports from `src/engine/`.
const std = @import("std");
const C = @import("../contract.zig");
const Diag = @import("../../core/diag.zig").Diag;

const futex_io = std.Io.Threaded.global_single_threaded.io();

/// Streaming CSV sink backed by any `*std.Io.Writer`. `staged = false` because bytes flushed
/// to stdout or a stream cannot be rolled back.
pub const Sink = struct {
    schema: C.Schema,
    writer: *std.Io.Writer,
    diag: ?*Diag = null,
    header_written: bool = false,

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

    fn writeHeader(self: *Sink) !void {
        if (self.header_written) return;
        const w = self.writer;
        for (self.schema, 0..) |field, ci| {
            if (ci > 0) try w.writeByte(',');
            try writeCsvField(w, field.name);
        }
        try w.writeByte('\n');
        self.header_written = true;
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
            try self.writeHeader();
            for (self.schema, tile.columns, 0..) |field, col, ci| {
                if (ci > 0) try w.writeByte(',');
                if (!C.isSet(col.valid, r)) continue; // NULL is an empty field
                writeCell(w, col, r) catch |err| {
                    if (err == error.InvalidUtf8) Diag.setColumn(self.diag, field.name);
                    return err;
                };
            }
            try w.writeByte('\n');
        }
    }

    fn commitFn(ctx: *anyopaque) anyerror!void {
        const self: *Sink = @ptrCast(@alignCast(ctx));
        try self.writeHeader();
        try self.writer.flush();
    }

    fn abortFn(_: *anyopaque) void {}
};

/// Buffered CSV sink writing straight to process stdout. Call `open` in place so the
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
        .double => |s| try writeCsvFloat(w, s[row]),
        .text => |s| try writeCsvText(w, s[row]),
        .dictionary => |d| {
            const code = d.codes[row];
            switch (d.values) {
                .boolean => |v| try w.writeAll(if (v[code]) "true" else "false"),
                .int => |v| try w.print("{d}", .{v[code]}),
                .double => |v| try writeCsvFloat(w, v[code]),
                .text => |v| try writeCsvText(w, v[code]),
            }
        },
        .omitted => return error.ColumnNotRead,
    }
}

fn writeCsvFloat(w: *std.Io.Writer, f: f64) !void {
    if (std.math.isFinite(f)) {
        try w.print("{d}", .{f});
    } else if (std.math.isNan(f)) {
        try w.writeAll("NaN");
    } else if (f > 0) {
        try w.writeAll("Infinity");
    } else {
        try w.writeAll("-Infinity");
    }
}

fn writeCsvText(w: *std.Io.Writer, s: C.Text) !void {
    if (!isUtf8(s)) return error.InvalidUtf8;
    try writeCsvField(w, s);
}

fn writeCsvField(w: *std.Io.Writer, s: []const u8) !void {
    var needs_quotes = s.len == 0;
    if (!needs_quotes) {
        for (s) |ch| if (ch == ',' or ch == '"' or ch == '\n' or ch == '\r') {
            needs_quotes = true;
            break;
        };
    }
    if (!needs_quotes) return w.writeAll(s);
    try w.writeByte('"');
    var start: usize = 0;
    for (s, 0..) |ch, i| if (ch == '"') {
        try w.writeAll(s[start .. i + 1]);
        try w.writeByte('"');
        start = i + 1;
    };
    try w.writeAll(s[start..]);
    try w.writeByte('"');
}

fn isUtf8(s: []const u8) bool {
    const V = @Vector(16, u8);
    var i: usize = 0;
    while (i + 16 <= s.len) : (i += 16) {
        const v: V = s[i..][0..16].*;
        if (@reduce(.Or, v) & 0x80 != 0) break;
    }
    while (i < s.len and s[i] < 0x80) i += 1;
    return std.unicode.utf8ValidateSlice(s[i..]);
}

fn runCsvScenario(a: std.mem.Allocator) !void {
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
    const dict = [_]C.Text{ "hi\n\"there\",x", "", "plain" };
    const codes = [_]u32{ 0, 1, 1, 2 };
    const text_v = [_]u64{0b1011};
    const keep = [_]u64{0b1101}; // drop row 1
    const cols = [_]C.Column{
        .{ .valid = &ok_v, .data = .{ .boolean = &ok } },
        .{ .valid = &ns_v, .data = .{ .int = &ns } },
        .{ .data = .{ .double = &xs } },
        .{ .valid = &text_v, .data = .{ .dictionary = .{ .values = .{ .text = &dict }, .codes = &codes } } },
    };

    s.write(s.ctx, .{ .tile = .{ .columns = &cols, .len = 4, .keep = &keep } }) catch |err|
        return if (err == error.WriteFailed) error.OutOfMemory else err;
    s.commit(s.ctx) catch |err|
        return if (err == error.WriteFailed) error.OutOfMemory else err;

    const want =
        "ok,n,x,\"a\"\"b\"\n" ++
        "true,-7,1.5,\"hi\n\"\"there\"\",x\"\n" ++
        ",42,NaN,\n" ++
        "false,,-Infinity,plain\n";
    try std.testing.expectEqualStrings(want, aw.written());
}

test "csv: all types, dictionaries, NULL vs empty string, keep mask, quoting, NaN/Inf, and OOM" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runCsvScenario, .{});
}

test "csv: empty writes header, empty string quotes, invalid UTF-8 sets diag, frames and schema mismatches refused" {
    const schema = [_]C.Field{ .{ .name = "k", .ty = .int }, .{ .name = "s", .ty = .text, .nullable = true } };
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();
    var diag: Diag = .{};
    var out = Sink.init(&schema, &aw.writer, &diag);
    const s = out.sink();

    try s.write(s.ctx, .{ .tile = .{ .columns = &.{ .{ .data = .{ .int = &.{} } }, .{ .data = .{ .text = &.{} } } }, .len = 0 } });
    try s.commit(s.ctx);
    try std.testing.expectEqualStrings("k,s\n", aw.written());

    aw.clearRetainingCapacity();
    var out2 = Sink.init(&schema, &aw.writer, &diag);
    const s2 = out2.sink();
    const ks = [_]i64{ 1, 2 };
    const ss = [_]C.Text{ "", "ignored" };
    const sv = [_]u64{0b01};
    try s2.write(s2.ctx, .{ .tile = .{
        .columns = &.{ .{ .data = .{ .int = &ks } }, .{ .valid = &sv, .data = .{ .text = &ss } } },
        .len = 2,
    } });
    try s2.commit(s2.ctx);
    try std.testing.expectEqualStrings("k,s\n1,\"\"\n2,\n", aw.written());

    const dummy: u8 = 0;
    try std.testing.expectError(error.UnexpectedFrame, s2.write(s2.ctx, .{ .frame = .{ .ordinal = 0, .rows = 1, .format = "parquet/rg-v1", .metadata = &dummy } }));
    try std.testing.expectError(error.SchemaMismatch, s2.write(s2.ctx, .{ .tile = .{ .columns = &.{}, .len = 1 } }));
    try std.testing.expectError(error.ColumnNotRead, s2.write(s2.ctx, .{ .tile = .{
        .columns = &.{ .{ .data = .{ .int = &ks } }, .{ .data = .omitted } },
        .len = 1,
    } }));

    const bad = [_]C.Text{"\xff"};
    try std.testing.expectError(error.InvalidUtf8, s2.write(s2.ctx, .{ .tile = .{
        .columns = &.{ .{ .data = .{ .int = ks[0..1] } }, .{ .data = .{ .text = &bad } } },
        .len = 1,
    } }));
    try std.testing.expectEqualStrings("s", diag.column.get());
}
