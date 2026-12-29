//! CSV as in RFC 4180: a header, then a record for each row.
//!
//! NULL is an empty field and an empty string is `""`. Doubles that aren't finite have no quotes (`NaN`, `Infinity`,
//! `-Infinity`).
const std = @import("std");
const C = @import("../contract.zig");
const Diag = @import("../../core/diag.zig").Diag;
const dec_sum = @import("../../core/dec_sum.zig");
const float_list = @import("../../core/float_list.zig");
const json_string = @import("../../core/json_string.zig");
const cells = @import("cells.zig");
const flat_names = @import("flat_names.zig");
const text = @import("text.zig");

pub const Sink = text.Sink(Format);

fn writeCsvSuffixed(w: *std.Io.Writer, name: []const u8, suffix: []const u8) !void {
    if (std.mem.indexOfAny(u8, name, ",\"\r\n") == null) {
        try w.writeAll(name);
        try w.writeAll(suffix);
        return;
    }
    try w.writeByte('"');
    for (name) |b| {
        if (b == '"') try w.writeAll("\"\"") else try w.writeByte(b);
    }
    try w.writeAll(suffix);
    try w.writeByte('"');
}

const Format = struct {
    pub const name = "csv";
    pub const between = "";

    pub fn check(shape: ?[]const C.Bound.Shape, diag: ?*Diag) !void {
        try flat_names.check(diag, shape);
    }

    pub fn open(w: *std.Io.Writer, schema: C.Schema, shape: ?[]const C.Bound.Shape) !void {
        if (shape) |all| {
            for (all, 0..) |item, i| {
                if (i > 0) try w.writeByte(',');
                switch (item.is) {
                    .column => try json_string.writeCsvField(w, item.name),
                    .avg_state => {
                        try writeCsvSuffixed(w, item.name, "__sum");
                        try w.writeByte(',');
                        try writeCsvSuffixed(w, item.name, "__count");
                    },
                    .group => return error.SchemaMismatch,
                }
            }
        } else {
            for (schema, 0..) |field, i| {
                if (i > 0) try w.writeByte(',');
                try json_string.writeCsvField(w, field.name);
            }
        }
        try w.writeByte('\n');
    }

    pub fn row(w: *std.Io.Writer, schema: C.Schema, shape: ?[]const C.Bound.Shape, tile: C.Tile, lane: usize, diag: ?*Diag) !void {
        if (shape) |all| {
            for (all, 0..) |item, i| {
                if (i > 0) try w.writeByte(',');
                switch (item.is) {
                    .column => |col| {
                        const column = tile.columns[col.slot];
                        if (C.isSet(column.valid, lane)) try cells.write(Style, w, schema[col.slot], column, lane, diag);
                    },
                    .avg_state => |as| {
                        const sum_col = tile.columns[as.sum];
                        if (C.isSet(sum_col.valid, lane)) {
                            if (as.decimal_scale) |scale| {
                                const wide = try dec_sum.readI192Le(try cells.bytesAt(sum_col, lane));
                                try json_string.writeDecimal(w, wide, scale);
                            } else {
                                try cells.write(Style, w, schema[as.sum], sum_col, lane, diag);
                            }
                        }
                        try w.writeByte(',');
                        const cnt_col = tile.columns[as.count];
                        if (C.isSet(cnt_col.valid, lane)) try cells.write(Style, w, schema[as.count], cnt_col, lane, diag);
                    },
                    .group => return error.SchemaMismatch,
                }
            }
        } else {
            for (schema, tile.columns, 0..) |field, column, i| {
                if (i > 0) try w.writeByte(',');
                if (C.isSet(column.valid, lane)) try cells.write(Style, w, field, column, lane, diag);
            }
        }
        try w.writeByte('\n');
    }

    pub fn close(_: *std.Io.Writer) !void {}
};

const Style = struct {
    pub const float = writeCsvFloat;
    pub fn bytes(w: *std.Io.Writer, value: C.Text, kind: json_string.BytesKind) !void {
        try json_string.writeBytesCsv(w, value, kind);
    }
    pub fn temporal(w: *std.Io.Writer, spec: json_string.TemporalSpec, value: i128) !void {
        try json_string.writeTemporal(w, spec, value);
    }
    pub const floatList = float_list.writeCsv;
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

test "csv: a TIME outside the day is refused with its column and its value" {
    const schema = [_]C.Field{.{ .name = "at", .meaning = .{ .time = .{ .unit = .millis, .utc = false } } }};
    const times = [_]i64{ 0, -1, 86_400_001 };
    const codes = [_]u32{ 2, 1 };
    for ([_]C.Column{
        .{ .data = .{ .int = times[1..] } },
        .{ .data = .{ .dictionary = .{ .codes = &codes, .values = .{ .int = &times } } } },
    }, [_]i128{ -1, 86_400_001 }) |column, value| {
        var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer aw.deinit();
        var diag: Diag = .{};
        try std.testing.expectError(error.InvalidTimeValue, cells.write(Style, &aw.writer, schema[0], column, 0, &diag));
        try std.testing.expectEqualStrings("at", diag.column.get());
        try std.testing.expectEqual(value, diag.detail.invalid_time.value);
    }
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

test "csv: avg_state shape emits __sum/__count headers, exact negative 39-digit decimal, and null/zero" {
    const schema = [_]C.Field{
        .{ .name = "__sum", .meaning = C.Meaning.float64, .nullable = true },
        .{ .name = "__count", .meaning = C.Meaning.int64, .nullable = false },
        .{ .name = "__sum", .meaning = .{ .binary = .{ .fixed_len = 24 } }, .nullable = true },
        .{ .name = "__count", .meaning = C.Meaning.int64, .nullable = false },
    };
    const shape = [_]C.Bound.Shape{
        .{ .name = "a,b", .is = .{ .avg_state = .{ .sum = 0, .count = 1, .decimal_scale = null } } },
        .{ .name = "d", .is = .{ .avg_state = .{ .sum = 2, .count = 3, .decimal_scale = 0 } } },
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
        "\"a,b__sum\",\"a,b__count\",d__sum,d__count\n" ++
            "7.5,2,-309999999999999999999999999999999999999,4\n" ++
            ",0,,0\n",
        aw.written(),
    );
}

test "csv: avg_state expanded name collision refuses before writing header" {
    const schema = [_]C.Field{
        .{ .name = "__sum", .meaning = C.Meaning.float64, .nullable = true },
        .{ .name = "__count", .meaning = C.Meaning.int64, .nullable = false },
        .{ .name = "a__count", .meaning = C.Meaning.int64, .nullable = false },
    };
    const shape = [_]C.Bound.Shape{
        .{ .name = "a", .is = .{ .avg_state = .{ .sum = 0, .count = 1, .decimal_scale = null } } },
        .{ .name = "a__count", .is = .{ .column = .{ .slot = 2, .nullable = false } } },
    };
    var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer aw.deinit();
    var diag: Diag = .{};
    var out = Sink.initShape(&schema, &shape, &aw.writer, &diag);
    const s = out.sink();
    try std.testing.expectError(error.DuplicateOutputColumn, s.commit(s.ctx));
    try std.testing.expectEqualStrings("a__count", diag.column.get());
    try std.testing.expectEqual(@as(usize, 0), aw.written().len);
}
