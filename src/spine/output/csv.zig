//! RFC 4180 CSV output sink implementing `contract.Sink`.
//!
//! Writes a header row followed by one CSV record per kept row directly to an `std.Io.Writer`
//! (or stdout via `Stdout`). NULL is an empty field, an empty string is `""`, non-finite doubles
//! print unquoted (`NaN`, `Infinity`, `-Infinity`), and invalid UTF-8 fails with `InvalidUtf8`
//! naming the column on `diag`.
const std = @import("std");
const C = @import("../contract.zig");
const Diag = @import("../../core/diag.zig").Diag;
const json_string = @import("../../engine/json_string.zig");
const cells = @import("cells.zig");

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
            .mode = .resumable,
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
            try json_string.writeCsvField(w, field.name);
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
                cells.write(Style, w, field.meaning, col, r) catch |err| {
                    if (err == error.InvalidUtf8 or err == error.InvalidBinaryValue) Diag.setColumn(self.diag, field.name);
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

const Style = struct {
    pub const float = writeCsvFloat;
    pub fn bytes(w: *std.Io.Writer, value: C.Text, kind: json_string.BytesKind) !void {
        try json_string.writeBytesCsv(w, value, kind);
    }
    pub fn temporal(w: *std.Io.Writer, spec: json_string.TemporalSpec, value: i128) !void {
        try json_string.writeTemporal(w, spec, value);
    }
};

fn writeCsvFloat(w: *std.Io.Writer, f: anytype) !void {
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

fn runCsvScenario(a: std.mem.Allocator) !void {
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
    const dict = [_]C.Text{ "hi\n\"there\",x", "", "plain" };
    const codes = [_]u32{ 0, 1, 1, 2 };
    const text_v = [_]u64{0b1011};
    const keep = [_]u64{0b1101}; // drop row 1
    const cols = [_]C.Column{
        .{ .valid = &ok_v, .data = .{ .boolean = &ok } },
        .{ .valid = &ns_v, .data = .{ .int = &ns } },
        .{ .data = .{ .double = &xs } },
        .{ .valid = &text_v, .data = .{ .dictionary = .{ .values = .{ .bytes = &dict }, .codes = &codes } } },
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
    const schema = [_]C.Field{ .{ .name = "k", .meaning = C.Meaning.int64 }, .{ .name = "s", .meaning = .text, .nullable = true } };
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();
    var diag: Diag = .{};
    var out = Sink.init(&schema, &aw.writer, &diag);
    const s = out.sink();

    try s.write(s.ctx, .{ .tile = .{ .columns = &.{ .{ .data = .{ .int = &.{} } }, .{ .data = .{ .bytes = &.{} } } }, .len = 0 } });
    try s.commit(s.ctx);
    try std.testing.expectEqualStrings("k,s\n", aw.written());

    aw.clearRetainingCapacity();
    var out2 = Sink.init(&schema, &aw.writer, &diag);
    const s2 = out2.sink();
    const ks = [_]i64{ 1, 2 };
    const ss = [_]C.Text{ "", "ignored" };
    const sv = [_]u64{0b01};
    try s2.write(s2.ctx, .{ .tile = .{
        .columns = &.{ .{ .data = .{ .int = &ks } }, .{ .valid = &sv, .data = .{ .bytes = &ss } } },
        .len = 2,
    } });
    try s2.commit(s2.ctx);
    try std.testing.expectEqualStrings("k,s\n1,\"\"\n2,\n", aw.written());

    const dummy: u8 = 0;
    try std.testing.expectError(error.UnexpectedFrame, s2.write(s2.ctx, .{ .frame = .{ .rows = 1, .format = "parquet/rg-v1", .metadata = &dummy, .retain = undefined } }));
    try std.testing.expectError(error.SchemaMismatch, s2.write(s2.ctx, .{ .tile = .{ .columns = &.{}, .len = 1 } }));
    try std.testing.expectError(error.ColumnNotRead, s2.write(s2.ctx, .{ .tile = .{
        .columns = &.{ .{ .data = .{ .int = &ks } }, .{ .data = .omitted } },
        .len = 1,
    } }));

    const bad = [_]C.Text{"\xff"};
    try std.testing.expectError(error.InvalidUtf8, s2.write(s2.ctx, .{ .tile = .{
        .columns = &.{ .{ .data = .{ .int = ks[0..1] } }, .{ .data = .{ .bytes = &bad } } },
        .len = 1,
    } }));
    try std.testing.expectEqualStrings("s", diag.column.get());
}

test "csv: DATE, TIME, TIMESTAMP, INT96, BINARY, BSON, UUID, and INTERVAL formatting" {
    const schema = [_]C.Field{
        .{ .name = "d", .meaning = .date },
        .{ .name = "tm", .meaning = .{ .time = .{ .unit = .millis, .utc = false } } },
        .{ .name = "ts", .meaning = .{ .timestamp = .{ .unit = .micros, .utc = true } } },
        .{ .name = "i96", .meaning = .int96 },
        .{ .name = "bin", .meaning = C.Meaning.bytes },
        .{ .name = "u", .meaning = .uuid },
        .{ .name = "iv", .meaning = .interval },
    };
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();
    var out = Sink.init(&schema, &aw.writer, null);
    const s = out.sink();

    var iv: [12]u8 = undefined;
    std.mem.writeInt(u32, iv[0..4], 2, .little);
    std.mem.writeInt(u32, iv[4..8], 5, .little);
    std.mem.writeInt(u32, iv[8..12], 1000, .little);
    const ds = [_]i64{19723};
    const tms = [_]i64{3_723_456};
    const tss = [_]i64{1_704_067_200_000_000};
    const i96s = [_]i128{1_704_067_200_000_000_000};
    const bins = [_]C.Text{"\xff"};
    const us = [_]C.Text{"\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\xfe\xff"};
    const ivs = [_]C.Text{&iv};

    try s.write(s.ctx, .{ .tile = .{
        .len = 1,
        .columns = &.{
            .{ .data = .{ .int = &ds } },
            .{ .data = .{ .int = &tms } },
            .{ .data = .{ .int = &tss } },
            .{ .data = .{ .wide = &i96s } },
            .{ .data = .{ .bytes = &bins } },
            .{ .data = .{ .bytes = &us } },
            .{ .data = .{ .bytes = &ivs } },
        },
    } });
    try s.commit(s.ctx);
    try std.testing.expectEqualStrings(
        "d,tm,ts,i96,bin,u,iv\n" ++
            "2024-01-01,01:02:03.456,2024-01-01 00:00:00.000000Z,2024-01-01 00:00:00.000000000,\"{\"\"base64\"\":\"\"/w==\"\"}\",00010203-0405-0607-0809-0a0b0c0dfeff,\"{\"\"months\"\":2,\"\"days\"\":5,\"\"millis\"\":1000}\"\n",
        aw.written(),
    );
}
