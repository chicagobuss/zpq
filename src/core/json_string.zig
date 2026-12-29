const std = @import("std");

/// The body of a JSON string: quotes, backslashes and control characters escaped. For names and messages, not values:
/// each byte that does not start a valid UTF-8 sequence (stray continuation bytes, bad leads, truncated, overlong or
/// surrogate encodings) is written as U+FFFD, one per byte, as Python's `errors="replace"` and most decoders do for
/// lone bytes. Valid sequences pass through; U+2028/U+2029 are escaped so the output also stays valid JavaScript.
pub fn writeJsonString(writer: anytype, s: []const u8) !void {
    return escapeJson(writer, s, false);
}

/// The body of a JSON string with embedded URL queries / signatures redacted through `remote_url.RedactedSlices`.
pub fn writeRedactedJsonString(writer: anytype, s: []const u8) !void {
    var it: @import("remote_url.zig").RedactedSlices = .{ .text = s };
    while (it.next()) |chunk| try writeJsonString(writer, chunk);
}

/// `s` as a quoted, escaped JSON string with embedded URL queries / signatures redacted.
pub fn writeRedactedJsonQuoted(writer: anytype, s: []const u8) !void {
    try writer.writeByte('"');
    try writeRedactedJsonString(writer, s);
    try writer.writeByte('"');
}

/// `s` as a quoted, escaped JSON string.
pub fn writeJsonQuoted(writer: anytype, s: []const u8) !void {
    try writer.writeByte('"');
    try writeJsonString(writer, s);
    try writer.writeByte('"');
}

/// A STRING value's JSON string body. Replacing a byte would print distinct values alike, so a value that is not
/// UTF-8 fails with `InvalidUtf8` instead: a STRING column must hold UTF-8, and raw bytes are base64-encoded.
pub fn writeJsonText(writer: anytype, s: []const u8) !void {
    return escapeJson(writer, s, true);
}

pub fn escapeJson(writer: anytype, s: []const u8, comptime strict: bool) !void {
    var i: usize = 0;
    while (i < s.len) {
        const c = s[i];
        if (c < 0x80) {
            switch (c) {
                '"' => try writer.writeAll("\\\""),
                '\\' => try writer.writeAll("\\\\"),
                '\n' => try writer.writeAll("\\n"),
                '\r' => try writer.writeAll("\\r"),
                '\t' => try writer.writeAll("\\t"),
                else => if (c < 0x20) {
                    var buf: [8]u8 = undefined;
                    const n = std.fmt.bufPrint(&buf, "\\u{x:0>4}", .{c}) catch unreachable;
                    try writer.writeAll(n);
                } else {
                    try writer.writeByte(c);
                },
            }
            i += 1;
            continue;
        }
        const len = std.unicode.utf8ByteSequenceLength(c) catch 0;
        const cp: ?u21 = if (len == 0 or i + len > s.len) null else std.unicode.utf8Decode(s[i..][0..len]) catch null;
        if (cp) |code| {
            if (code == 0x2028 or code == 0x2029) {
                try writer.print("\\u{x:0>4}", .{code});
            } else {
                try writer.writeAll(s[i..][0..len]);
            }
            i += len;
        } else {
            if (strict) return error.InvalidUtf8;
            try writer.writeAll("\u{FFFD}");
            i += 1;
        }
    }
}

/// A JSON number for `f` (`f32` or `f64`). Non-finite values have no JSON number literal, so write
/// `"NaN"`, `"Infinity"` and `"-Infinity"`, matching `--format jsonl` and DuckDB/pyarrow.
pub fn writeJsonFloat(writer: anytype, f: anytype) !void {
    if (std.math.isFinite(f)) {
        try writer.print("{d}", .{f});
    } else if (std.math.isNan(f)) {
        try writer.writeAll("\"NaN\"");
    } else if (f > 0) {
        try writer.writeAll("\"Infinity\"");
    } else {
        try writer.writeAll("\"-Infinity\"");
    }
}

/// `unscaled` (any signed integer width, an avg's 192-bit sum included) as decimal text with `scale` digits after the
/// point, every one printed: `-0.05`, `300.00`.
pub fn writeDecimal(writer: anytype, unscaled: anytype, scale: i32) !void {
    if (scale <= 0) {
        try writer.print("{d}", .{unscaled});
        return;
    }
    var buf: [64]u8 = undefined;
    const digits = try std.fmt.bufPrint(&buf, "{d}", .{@abs(unscaled)});
    const s: usize = @intCast(scale);
    if (unscaled < 0) try writer.writeByte('-');
    if (digits.len > s) {
        try writer.print("{s}.{s}", .{ digits[0 .. digits.len - s], digits[digits.len - s ..] });
    } else {
        try writer.writeAll("0.");
        for (0..s - digits.len) |_| try writer.writeByte('0');
        try writer.writeAll(digits);
    }
}

pub const TemporalSpec = struct {
    kind: enum { date, time, timestamp },
    unit: enum { ms, us, ns } = .us,
    utc: bool = false,
    /// An INT96 holds no infinity: its every value is an instant.
    int96: bool = false,
};

/// `v` (days, or units since midnight or the epoch) as `YYYY-MM-DD`, `HH:MM:SS.fff` or `YYYY-MM-DD HH:MM:SS.fff`,
/// every fractional digit of the unit printed, matching DuckDB's infinite DATE/TIMESTAMP sentinels.
pub fn writeTemporal(writer: anytype, spec: TemporalSpec, v: i128) !void {
    const inf: ?i128 = switch (spec.kind) {
        .date => std.math.maxInt(i32),
        .timestamp => if (spec.int96) null else std.math.maxInt(i64),
        .time => null,
    };
    if (inf) |m| if (v == m or v == -m) return writer.writeAll(if (v > 0) "infinity" else "-infinity");
    if (spec.kind == .date) return writeCivilDate(writer, v);
    const per: i128 = switch (spec.unit) {
        .ms => 1_000,
        .us => 1_000_000,
        .ns => 1_000_000_000,
    };
    const digits: usize = switch (spec.unit) {
        .ms => 3,
        .us => 6,
        .ns => 9,
    };
    const day = per * 86_400;
    const days = @divFloor(v, day);
    const in_day = @mod(v, day);
    if (spec.kind == .timestamp) {
        try writeCivilDate(writer, days);
        try writer.writeByte(' ');
    }
    if (spec.kind == .time and (v < 0 or v > day)) return error.InvalidTimeValue;
    const t = if (spec.kind == .time) v else in_day;
    const secs = @divFloor(t, per);
    try writer.print("{d:0>2}:{d:0>2}:{d:0>2}.", .{
        @as(u128, @intCast(@divFloor(secs, 3600))),
        @as(u128, @intCast(@mod(@divFloor(secs, 60), 60))),
        @as(u128, @intCast(@mod(secs, 60))),
    });
    var frac_buf: [9]u8 = undefined;
    const frac = std.fmt.bufPrint(&frac_buf, "{d}", .{@as(u128, @intCast(@mod(t, per)))}) catch unreachable;
    for (0..digits - frac.len) |_| try writer.writeByte('0');
    try writer.writeAll(frac);
    if (spec.utc) try writer.writeByte('Z');
}

/// Day `days` since 1970-01-01 as a proleptic Gregorian `YYYY-MM-DD` (H. Hinnant's civil_from_days); a year before
/// 1 prints signed, as ISO 8601 writes it.
fn writeCivilDate(writer: anytype, days: i128) !void {
    const z = days + 719_468;
    const era = @divFloor(z, 146_097);
    const doe = z - era * 146_097;
    const yoe = @divFloor(doe - @divFloor(doe, 1460) + @divFloor(doe, 36_524) - @divFloor(doe, 146_096), 365);
    const doy = doe - (365 * yoe + @divFloor(yoe, 4) - @divFloor(yoe, 100));
    const mp = @divFloor(5 * doy + 2, 153);
    const d = doy - @divFloor(153 * mp + 2, 5) + 1;
    const m = if (mp < 10) mp + 3 else mp - 9;
    const y = yoe + era * 400 + @intFromBool(m <= 2);
    if (y < 0) try writer.writeByte('-');
    try writer.print("{d:0>4}-{d:0>2}-{d:0>2}", .{ @as(u128, @intCast(@abs(y))), @as(u128, @intCast(m)), @as(u128, @intCast(d)) });
}

/// How a byte value is written as JSON/CSV text (`docs/binary-output.md`).
pub const BytesKind = enum { utf8, bytes, base64, uuid, interval };

/// Whether `s` is UTF-8. Most unannotated text is ASCII: 16 bytes at a time until a byte with the high bit, which
/// starts a sequence because every byte before it is ASCII; the rest goes to the full check.
pub fn isUtf8(s: []const u8) bool {
    const V = @Vector(16, u8);
    var i: usize = 0;
    while (i + 16 <= s.len) : (i += 16) {
        const v: V = s[i..][0..16].*;
        if (@reduce(.Or, v) & 0x80 != 0) break;
    }
    while (i < s.len and s[i] < 0x80) i += 1;
    return std.unicode.utf8ValidateSlice(s[i..]);
}

/// `{"base64":"..."}`, standard alphabet, padded.
pub fn writeBase64Json(writer: anytype, value: []const u8) !void {
    try writer.writeAll("{\"base64\":\"");
    var buf: [4096]u8 = undefined;
    var rest = value;
    while (rest.len > 0) {
        // A whole number of 3-byte groups a chunk, so only the last one pads.
        const n = @min(rest.len, buf.len / 4 * 3);
        try writer.writeAll(std.base64.standard.Encoder.encode(&buf, rest[0..n]));
        rest = rest[n..];
    }
    try writer.writeAll("\"}");
}

/// `value` as a JSON value of `kind`. A UUID or INTERVAL of the wrong width is not one: `InvalidBinaryValue`.
pub fn writeBytesJson(writer: anytype, value: []const u8, kind: BytesKind) !void {
    switch (kind) {
        .utf8 => {
            try writer.writeByte('"');
            try writeJsonText(writer, value);
            try writer.writeByte('"');
        },
        .bytes => {
            // One pass for most values: escaped strictly into `buf` (a byte escapes to at most 6), kept if all UTF-8.
            const short = 1024;
            var buf: [6 * short]u8 = undefined;
            if (value.len <= short) {
                var text: std.Io.Writer = .fixed(&buf);
                escapeJson(&text, value, true) catch |err| switch (err) {
                    error.InvalidUtf8 => return writeBase64Json(writer, value),
                    error.WriteFailed => unreachable,
                };
                try writer.writeByte('"');
                try writer.writeAll(text.buffered());
                try writer.writeByte('"');
            } else if (isUtf8(value)) {
                try writer.writeByte('"');
                try writeJsonString(writer, value);
                try writer.writeByte('"');
            } else try writeBase64Json(writer, value);
        },
        .base64 => try writeBase64Json(writer, value),
        .uuid => {
            if (value.len != 16) return error.InvalidBinaryValue;
            const hex = "0123456789abcdef";
            var text: [38]u8 = undefined;
            text[0] = '"';
            var at: usize = 1;
            for (value, 0..) |b, i| {
                if (i == 4 or i == 6 or i == 8 or i == 10) {
                    text[at] = '-';
                    at += 1;
                }
                text[at] = hex[b >> 4];
                text[at + 1] = hex[b & 15];
                at += 2;
            }
            text[at] = '"';
            try writer.writeAll(&text);
        },
        .interval => {
            if (value.len != 12) return error.InvalidBinaryValue;
            try writer.print("{{\"months\":{d},\"days\":{d},\"millis\":{d}}}", .{
                std.mem.readInt(u32, value[0..4], .little),
                std.mem.readInt(u32, value[4..8], .little),
                std.mem.readInt(u32, value[8..12], .little),
            });
        },
    }
}

/// `s` as an RFC 4180 CSV field: quoted when empty or holding `,`, `"`, `\n` or `\r`.
pub fn writeCsvField(writer: anytype, s: []const u8) !void {
    var needs_quotes = s.len == 0;
    if (!needs_quotes) {
        for (s) |ch| if (ch == ',' or ch == '"' or ch == '\n' or ch == '\r') {
            needs_quotes = true;
            break;
        };
    }
    if (!needs_quotes) return writer.writeAll(s);
    try writer.writeByte('"');
    var start: usize = 0;
    for (s, 0..) |ch, i| if (ch == '"') {
        try writer.writeAll(s[start .. i + 1]);
        try writer.writeByte('"');
        start = i + 1;
    };
    try writer.writeAll(s[start..]);
    try writer.writeByte('"');
}

pub fn CsvQuoting(comptime W: type) type {
    return struct {
        inner: W,

        pub fn writeAll(self: @This(), bytes: []const u8) !void {
            var start: usize = 0;
            for (bytes, 0..) |ch, i| if (ch == '"') {
                try self.inner.writeAll(bytes[start .. i + 1]);
                try self.inner.writeByte('"');
                start = i + 1;
            };
            try self.inner.writeAll(bytes[start..]);
        }

        pub fn writeByte(self: @This(), ch: u8) !void {
            try self.writeAll(&.{ch});
        }

        pub fn print(self: @This(), comptime fmt: []const u8, args: anytype) !void {
            var buf: [512]u8 = undefined;
            const out = std.fmt.bufPrint(&buf, fmt, args) catch return error.WriteFailed;
            try self.writeAll(out);
        }
    };
}

/// `value` as an RFC 4180 CSV field under the same lossless rules as `writeBytesJson`.
pub fn writeBytesCsv(writer: anytype, value: []const u8, kind: BytesKind) !void {
    switch (kind) {
        .utf8 => {
            if (!isUtf8(value)) return error.InvalidUtf8;
            try writeCsvField(writer, value);
        },
        .bytes => if (isUtf8(value))
            try writeCsvField(writer, value)
        else {
            try writer.writeByte('"');
            try writeBytesJson(CsvQuoting(@TypeOf(writer)){ .inner = writer }, value, .bytes);
            try writer.writeByte('"');
        },
        .uuid => {
            var buf: [40]u8 = undefined;
            var w: std.Io.Writer = .fixed(&buf);
            writeBytesJson(&w, value, .uuid) catch |err| switch (err) {
                error.WriteFailed => unreachable,
                else => |e| return e,
            };
            const text = w.buffered();
            try writer.writeAll(text[1 .. text.len - 1]);
        },
        .base64, .interval => {
            try writer.writeByte('"');
            try writeBytesJson(CsvQuoting(@TypeOf(writer)){ .inner = writer }, value, kind);
            try writer.writeByte('"');
        },
    }
}

test "writeJsonString: escapes, and replaces invalid UTF-8 with U+FFFD per byte" {
    const cases = [_]struct { in: []const u8, want: []const u8 }{
        .{ .in = "a\"b\\c\n\x01", .want = "a\\\"b\\\\c\\n\\u0001" },
        .{ .in = "caf\xc3\xa9 \xe2\x82\xac \xf0\x9f\x98\x80", .want = "caf\xc3\xa9 \xe2\x82\xac \xf0\x9f\x98\x80" },
        .{ .in = "\xff\xfeA", .want = "\u{FFFD}\u{FFFD}A" }, // bad lead bytes
        .{ .in = "x\xe2\x80", .want = "x\u{FFFD}\u{FFFD}" }, // truncated at the end
        .{ .in = "\xe2\x80y", .want = "\u{FFFD}\u{FFFD}y" }, // truncated mid-string
        .{ .in = "\xc0\xaf", .want = "\u{FFFD}\u{FFFD}" }, // overlong '/'
        .{ .in = "\xed\xa0\x80", .want = "\u{FFFD}\u{FFFD}\u{FFFD}" }, // UTF-16 surrogate
        .{ .in = "\x80", .want = "\u{FFFD}" }, // lone continuation byte
        .{ .in = "\xe2\x80\xa8|\xe2\x80\xa9", .want = "\\u2028|\\u2029" },
    };
    for (cases) |c| {
        var aw: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer aw.deinit();
        try writeJsonString(&aw.writer, c.in);
        try std.testing.expectEqualStrings(c.want, aw.written());
        try std.testing.expect(std.unicode.utf8ValidateSlice(aw.written()));
    }
}
