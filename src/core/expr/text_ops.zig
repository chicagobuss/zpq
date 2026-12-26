//! Pure UTF-8 text and code-point operations shared by `core/expr/eval.zig` and `spine/meaning/eval_table.zig`.
//!
//! Characters are UTF-8 code points (not bytes and not grapheme clusters), positions are 1-based, and every edge case
//! (negative starts/lengths, Unicode space separators, case mapping, empty pads/separators, invalid code points)
//! matches DuckDB 2.0.
const std = @import("std");
const case_map = @import("case_map.zig");

pub const Error = error{
    InsufficientPadding,
    ConversionOutOfRange,
    OutOfMemory,
};

/// A mapped text: a slice of the input, or `bytes[start..end]` of the buffer results are built in (an offset, as the
/// buffer moves while it grows).
pub const Mapped = union(enum) {
    text: []const u8,
    built: [2]usize,

    pub fn slice(self: Mapped, buf: []const u8) []const u8 {
        return switch (self) {
            .text => |t| t,
            .built => |b| buf[b[0]..b[1]],
        };
    }
};

/// Characters of `text`: its UTF-8 code points (a continuation byte starts none).
pub fn charCount(text: []const u8) usize {
    var n: usize = 0;
    for (text) |b| n += @intFromBool(b & 0xC0 != 0x80);
    return n;
}

/// The byte offset where character `k` (0-based) starts; the length for `k` at or past the end.
pub fn charOffset(text: []const u8, k: usize) usize {
    if (k == 0) return 0;
    var seen: usize = 0;
    for (text, 0..) |b, i| {
        if (b & 0xC0 != 0x80) {
            if (seen == k) return i;
            seen += 1;
        }
    }
    return text.len;
}

/// Characters `lo..hi` (1-based, inclusive, already clipped to the text) of `text`.
pub fn charRange(text: []const u8, n: usize, lo: i128, hi: i128) []const u8 {
    const first = @max(lo, 1);
    const last = @min(hi, @as(i128, @intCast(n)));
    if (first > last) return "";
    return text[charOffset(text, @intCast(first - 1))..charOffset(text, @intCast(last))];
}

/// Characters `skip..skip+take` (0-based) without scanning past the slice; matches `charCount` + `charRange`.
pub fn charRangeFromStart(text: []const u8, skip: usize, take: usize) []const u8 {
    if (take == 0 or skip >= text.len) return "";
    const end = skip +| take;
    const end_lim = @min(text.len, end);
    var non_ascii: u8 = 0;
    for (text[0..end_lim]) |b| non_ascii |= b;
    if (non_ascii < 0x80 and (end_lim == text.len or text[end_lim] & 0xC0 != 0x80)) return text[skip..end_lim];
    var seen: usize = 0;
    var start_byte: ?usize = null;
    for (text, 0..) |b, i| {
        if (b & 0xC0 != 0x80) {
            if (seen == skip) start_byte = if (skip == 0) 0 else i;
            if (seen == end) return text[start_byte.?..i];
            seen += 1;
        }
    }
    return if (start_byte) |sb| text[sb..] else "";
}

/// Whether `cp` is one of the space separators (Unicode category Zs) above U+00A0, the characters DuckDB's `trim` strips
/// beside U+0020 and U+00A0.
fn isWideSpace(cp: u21) bool {
    return switch (cp) {
        0x1680, 0x2000...0x200A, 0x202F, 0x205F, 0x3000 => true,
        else => false,
    };
}

/// The byte length of the space that opens `s`, 0 if it does not open with one.
fn spaceAtStart(s: []const u8) usize {
    if (s.len == 0) return 0;
    if (s[0] == ' ') return 1;
    if (s.len >= 2 and s[0] == 0xC2 and s[1] == 0xA0) return 2;
    if (s.len >= 3 and s[0] >= 0xE1 and s[0] <= 0xE3) {
        const cp = std.unicode.utf8Decode(s[0..3]) catch return 0;
        if (isWideSpace(cp)) return 3;
    }
    return 0;
}

/// The byte length of the space that closes `s`, 0 if it does not close with one. A three-byte space starts with a lead
/// byte, which no continuation byte of another character can be.
fn spaceAtEnd(s: []const u8) usize {
    if (s.len == 0) return 0;
    if (s[s.len - 1] == ' ') return 1;
    if (s.len >= 2 and s[s.len - 2] == 0xC2 and s[s.len - 1] == 0xA0) return 2;
    if (s.len >= 3 and s[s.len - 3] >= 0xE1 and s[s.len - 3] <= 0xE3) {
        const cp = std.unicode.utf8Decode(s[s.len - 3 ..]) catch return 0;
        if (isWideSpace(cp)) return 3;
    }
    return 0;
}

/// Map ASCII and Unicode case one code point to one (`upper` / `lower`).
pub fn mapCase(comptime to_upper: bool, arena: std.mem.Allocator, bytes: *std.ArrayList(u8), text: []const u8) Error!Mapped {
    var at: usize = 0;
    while (at < text.len) : (at += 1) {
        const b = text[at];
        if (b >= 0x80) break;
        if (comptime to_upper) {
            if (b >= 'a' and b <= 'z') break;
        } else {
            if (b >= 'A' and b <= 'Z') break;
        }
    }
    if (at == text.len) return .{ .text = text };
    const start = bytes.items.len;
    try bytes.ensureUnusedCapacity(arena, text.len);
    const out = bytes.allocatedSlice()[start .. start + text.len];
    @memcpy(out[0..at], text[0..at]);
    var changed = text[at] < 0x80;
    while (at < text.len) : (at += 1) {
        const b = text[at];
        if (b >= 0x80) break;
        out[at] = if (comptime to_upper) std.ascii.toUpper(b) else std.ascii.toLower(b);
    }
    bytes.items.len = start + at;
    if (at == text.len) return .{ .built = .{ start, bytes.items.len } };
    while (at < text.len) {
        const b = text[at];
        if (b < 0x80) {
            const m = if (comptime to_upper) std.ascii.toUpper(b) else std.ascii.toLower(b);
            changed = changed or m != b;
            try bytes.append(arena, m);
            at += 1;
            continue;
        }
        const n = std.unicode.utf8ByteSequenceLength(b) catch 1;
        const cp = if (n > 1 and at + n <= text.len) std.unicode.utf8Decode(text[at..][0..n]) catch null else null;
        const mapped = if (cp) |x| (if (comptime to_upper) case_map.upper(x) else case_map.lower(x)) else null;
        if (mapped) |m| {
            var buf: [4]u8 = undefined;
            const len = std.unicode.utf8Encode(@intCast(m), &buf) catch unreachable;
            changed = changed or m != cp.?;
            try bytes.appendSlice(arena, buf[0..len]);
            at += n;
        } else {
            try bytes.append(arena, b);
            at += 1;
        }
    }
    if (!changed) {
        bytes.shrinkRetainingCapacity(start);
        return .{ .text = text };
    }
    return .{ .built = .{ start, bytes.items.len } };
}

pub fn substring(text: []const u8, start: i128, len_opt: ?i128) []const u8 {
    if (len_opt) |len| {
        if (start > 0 and len >= 0) {
            const skip = std.math.cast(usize, start - 1) orelse return "";
            const take: usize = @intCast(@min(len, @as(i128, @intCast(text.len))));
            return charRangeFromStart(text, skip, take);
        }
    }
    const n: i128 = @intCast(charCount(text));
    const pos: i128 = if (start > 0) start else if (start < 0) n + start + 1 else 0;
    var lo = pos;
    var hi = n;
    if (len_opt) |len| {
        if (len >= 0) {
            hi = pos + len - 1;
        } else {
            lo = pos + len;
            hi = pos - 1;
        }
    }
    return charRange(text, @intCast(n), lo, hi);
}

pub fn left(text: []const u8, k: i128) []const u8 {
    const n: i128 = @intCast(charCount(text));
    return charRange(text, @intCast(n), 1, if (k >= 0) k else n + k);
}

pub fn right(text: []const u8, k: i128) []const u8 {
    const n: i128 = @intCast(charCount(text));
    return charRange(text, @intCast(n), if (k >= 0) n - k + 1 else -k + 1, n);
}

pub const TrimMode = enum { both, start, end };

pub fn trim(comptime mode: TrimMode, text: []const u8) []const u8 {
    var lo: usize = 0;
    var hi: usize = text.len;
    if (mode != .end) while (lo < hi) {
        const n = spaceAtStart(text[lo..hi]);
        if (n == 0) break;
        lo += n;
    };
    if (mode != .start) while (hi > lo) {
        const n = spaceAtEnd(text[lo..hi]);
        if (n == 0) break;
        hi -= n;
    };
    return text[lo..hi];
}

pub fn replace(arena: std.mem.Allocator, bytes: *std.ArrayList(u8), text: []const u8, from: []const u8, to: []const u8) Error!Mapped {
    if (from.len == 0 or std.mem.indexOf(u8, text, from) == null) return .{ .text = text };
    const start = bytes.items.len;
    var at: usize = 0;
    while (std.mem.indexOfPos(u8, text, at, from)) |hit| {
        try bytes.appendSlice(arena, text[at..hit]);
        try bytes.appendSlice(arena, to);
        at = hit + from.len;
    }
    try bytes.appendSlice(arena, text[at..]);
    return .{ .built = .{ start, bytes.items.len } };
}

pub fn pad(comptime is_left: bool, arena: std.mem.Allocator, bytes: *std.ArrayList(u8), text: []const u8, want: i128, pad_str: []const u8) Error!Mapped {
    if (want <= 0) return .{ .text = "" };
    const n = charCount(text);
    if (n >= want) return .{ .text = charRange(text, n, 1, want) };
    const pad_chars = charCount(pad_str);
    if (pad_chars == 0) return error.InsufficientPadding;
    const need: usize = @intCast(want - @as(i128, @intCast(n)));
    const start = bytes.items.len;
    if (!is_left) try bytes.appendSlice(arena, text);
    var left_over = need;
    while (left_over > 0) {
        const take = @min(left_over, pad_chars);
        try bytes.appendSlice(arena, charRange(pad_str, pad_chars, 1, @intCast(take)));
        left_over -= take;
    }
    if (is_left) try bytes.appendSlice(arena, text);
    return .{ .built = .{ start, bytes.items.len } };
}

pub fn repeat(arena: std.mem.Allocator, bytes: *std.ArrayList(u8), text: []const u8, times: i128) Error!Mapped {
    if (times <= 0 or text.len == 0) return .{ .text = "" };
    if (@as(i128, @intCast(text.len)) * times > std.math.maxInt(u32)) return error.ConversionOutOfRange;
    const start = bytes.items.len;
    var rem: usize = @intCast(times);
    while (rem > 0) : (rem -= 1) try bytes.appendSlice(arena, text);
    return .{ .built = .{ start, bytes.items.len } };
}

/// The `n`th field of `text` split by `sep`, as DuckDB's `split_part`: 1-based, a negative `n` from the end, `""` for
/// zero or beyond the fields; an empty `sep` makes each character a field. Fields are cut left to right, not overlapping.
pub fn splitPart(text: []const u8, sep: []const u8, n: i128) []const u8 {
    if (n == 0) return "";
    if (sep.len == 0) {
        const chars: i128 = @intCast(charCount(text));
        const at = if (n > 0) n else chars + n + 1;
        if (at < 1 or at > chars) return "";
        return charRange(text, @intCast(chars), at, at);
    }
    var want = n;
    if (n < 0) {
        var fields: i128 = 1;
        var from: usize = 0;
        while (std.mem.indexOfPos(u8, text, from, sep)) |hit| : (from = hit + sep.len) fields += 1;
        want = fields + n + 1;
        if (want < 1) return "";
    }
    var start: usize = 0;
    var k: i128 = 1;
    while (true) : (k += 1) {
        const hit = std.mem.indexOfPos(u8, text, start, sep);
        if (k == want) return text[start .. hit orelse text.len];
        start = (hit orelse return "") + sep.len;
    }
}

/// `strpos(text, needle)`: 1-based character position of the first `needle`, 0 where none; empty `needle` is at 1.
pub fn strpos(text: []const u8, needle: []const u8) i64 {
    return if (std.mem.indexOf(u8, text, needle)) |at| @intCast(charCount(text[0..at]) + 1) else 0;
}

/// The code point `text` starts with, 0 for the empty text.
pub fn firstCodePoint(text: []const u8) i64 {
    if (text.len == 0) return 0;
    const len = std.unicode.utf8ByteSequenceLength(text[0]) catch return text[0];
    if (len > text.len) return text[0];
    return std.unicode.utf8Decode(text[0..len]) catch text[0];
}

/// The text of code point `v`, or null where it is none: past Unicode, negative or a surrogate.
pub fn codePointText(buf: *[4]u8, v: i64) ?[]const u8 {
    const cp = std.math.cast(u21, v) orelse return null;
    const n = std.unicode.utf8Encode(cp, buf) catch return null;
    return buf[0..n];
}

const testing = std.testing;

test "text_ops: split_part cuts fields left to right, from either end, and an empty separator makes characters" {
    const T = testing;
    try T.expectEqualStrings("b", splitPart("a,b,c", ",", 2));
    try T.expectEqualStrings("a", splitPart("a,b,c", ",", 1));
    try T.expectEqualStrings("c", splitPart("a,b,c", ",", -1));
    try T.expectEqualStrings("a", splitPart("a,b,c", ",", -3));
    for ([_]i128{ 0, 4, -4, std.math.maxInt(i64), std.math.minInt(i64) }) |n| try T.expectEqualStrings("", splitPart("a,b,c", ",", n));
    try T.expectEqualStrings("", splitPart("a,,c", ",", 2));
    try T.expectEqualStrings("", splitPart("a,b,", ",", 3));
    try T.expectEqualStrings("abc", splitPart("abc", ",", 1));
    try T.expectEqualStrings("b", splitPart("a::b::c", "::", 2));
    try T.expectEqualStrings("a", splitPart("aaa", "aa", 2));
    try T.expectEqualStrings("日本", splitPart("é,日本,x", ",", 2));
    try T.expectEqualStrings("", splitPart("", ",", 1));
    try T.expectEqualStrings("", splitPart("abc", "abc", 2));
    try T.expectEqualStrings("", splitPart("abc", "abc", -2));
    try T.expectEqualStrings("a", splitPart("abc", "", 1));
    try T.expectEqualStrings("c", splitPart("abc", "", -1));
    try T.expectEqualStrings("日", splitPart("éa日", "", 3));
    try T.expectEqualStrings("", splitPart("abc", "", 4));
    try T.expectEqualStrings("a", splitPart("abc", "", -3));
    try T.expectEqualStrings("", splitPart("abc", "", -4));
    try T.expectEqualStrings("", splitPart("", "", 1));
}

test "text_ops: substring takes characters as DuckDB does: negative starts from the end, a negative length backwards" {
    const s = "héllo wörld";
    const lens = [_]?i128{ null, -3, -1, 0, 1, 3, 5, 100 };
    const table = [_]struct { start: i128, want: [8][]const u8 }{
        .{ .start = -12, .want = .{ s, "", "", "", "", "hé", "héll", s } },
        .{ .start = -5, .want = .{ "wörld", "lo ", " ", "", "w", "wör", "wörld", "wörld" } },
        .{ .start = -1, .want = .{ "d", "örl", "l", "", "d", "d", "d", "d" } },
        .{ .start = 0, .want = .{ s, "", "", "", "", "hé", "héll", s } },
        .{ .start = 1, .want = .{ s, "", "", "", "h", "hél", "héllo", s } },
        .{ .start = 2, .want = .{ "éllo wörld", "h", "h", "", "é", "éll", "éllo ", "éllo wörld" } },
        .{ .start = 11, .want = .{ "d", "örl", "l", "", "d", "d", "d", "d" } },
        .{ .start = 12, .want = .{ "", "rld", "d", "", "", "", "", "" } },
        .{ .start = 13, .want = .{ "", "ld", "", "", "", "", "", "" } },
    };
    for (table) |row| for (lens, row.want) |len, want| {
        try testing.expectEqualStrings(want, substring(s, row.start, len));
    };
    try testing.expectEqualStrings("", substring("", 1, 3));
    try testing.expectEqualStrings("日本", substring("日本語", 1, 2));
}

test "text_ops: substring positive start and length matches charRange on ASCII, multi-byte, and invalid UTF-8" {
    const samples = [_][]const u8{
        "",
        "abcdef",
        "héllo wörld",
        "日本語😀a",
        "\x80\x80",
        "\x80abc",
        "a\x80b",
        "a\x80",
        "\xC3a\xFF\x80\x81z",
        "ab\xC3\xA9c",
    };
    const starts = [_]i64{ 1, 2, 3, 5, 12, std.math.maxInt(i64) };
    const lens = [_]i64{ 0, 1, 2, 4, 20, std.math.maxInt(i64) };
    for (samples) |s| {
        const n = charCount(s);
        for (starts) |st| for (lens) |ln| {
            const want = charRange(s, n, st, @as(i128, st) + @as(i128, ln) - 1);
            try testing.expectEqualStrings(want, substring(s, st, ln));
        };
    }
}

test "text_ops: upper and lower map code points as DuckDB does, and leave what it leaves" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var bytes: std.ArrayList(u8) = .empty;
    const cases = [_]struct { upper: bool, in: []const u8, want: []const u8 }{
        .{ .upper = true, .in = "abc déf 日本", .want = "ABC DÉF 日本" },
        .{ .upper = false, .in = "ABC DÉF 日本", .want = "abc déf 日本" },
        .{ .upper = true, .in = "straße", .want = "STRAẞE" },
        .{ .upper = false, .in = "ẞ", .want = "ß" },
        .{ .upper = false, .in = "İ", .want = "i" },
        .{ .upper = true, .in = "ı", .want = "I" },
        .{ .upper = false, .in = "ΑΣ", .want = "ασ" },
        .{ .upper = true, .in = "ǅ", .want = "Ǆ" },
        .{ .upper = true, .in = "ǰ", .want = "ǰ" },
        .{ .upper = true, .in = "ﬁ", .want = "ﬁ" },
        .{ .upper = true, .in = "😀x", .want = "😀X" },
        .{ .upper = true, .in = "", .want = "" },
        .{ .upper = false, .in = "", .want = "" },
        .{ .upper = false, .in = "resource/i-10000123456", .want = "resource/i-10000123456" },
        .{ .upper = true, .in = "resource/i-10000123456", .want = "RESOURCE/I-10000123456" },
        .{ .upper = false, .in = "prefix_ABC", .want = "prefix_abc" },
        .{ .upper = true, .in = "prefix_abc", .want = "PREFIX_ABC" },
        .{ .upper = false, .in = "日本", .want = "日本" },
        .{ .upper = false, .in = "prefix_日本", .want = "prefix_日本" },
        .{ .upper = false, .in = "prefix_ABC_日本", .want = "prefix_abc_日本" },
        .{ .upper = false, .in = "ȺȺȺ", .want = "ⱥⱥⱥ" },
        .{ .upper = true, .in = "a\xffb", .want = "A\xffB" },
        .{ .upper = false, .in = "A\xffB", .want = "a\xffb" },
        .{ .upper = false, .in = "\xff", .want = "\xff" },
    };
    for (cases) |c| {
        const mapped = if (c.upper) try mapCase(true, a, &bytes, c.in) else try mapCase(false, a, &bytes, c.in);
        try testing.expectEqualStrings(c.want, mapped.slice(bytes.items));
    }
    try testing.expectEqual(@as(u32, 0x101), case_map.lower(0x100));
    try testing.expectEqual(@as(u32, 0x100), case_map.upper(0x101));
    try testing.expectEqual(@as(u32, 0x101), case_map.lower(0x101));
    try testing.expectEqual(@as(u32, 0x10428), case_map.lower(0x10400));
    try testing.expectEqual(@as(u32, 0x10FFFF), case_map.lower(0x10FFFF));
    try testing.expectEqual(@as(u32, 0), case_map.upper(0));
}

test "text_ops: left, right, trim, replace, pads, and repeat match DuckDB's answers" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var bytes: std.ArrayList(u8) = .empty;
    const s = "héllo wörld";
    try testing.expectEqualStrings("hél", left(s, 3));
    try testing.expectEqualStrings("héllo wö", left(s, -3));
    try testing.expectEqualStrings("", left(s, 0));
    try testing.expectEqualStrings(s, left(s, 100));
    try testing.expectEqualStrings("", left(s, -100));
    try testing.expectEqualStrings("rld", right(s, 3));
    try testing.expectEqualStrings("lo wörld", right(s, -3));
    try testing.expectEqualStrings("", right(s, 0));
    try testing.expectEqualStrings(s, right(s, 100));
    try testing.expectEqualStrings("😀😀", left("😀😀x", 2));
    try testing.expectEqualStrings("a b", trim(.both, "  a b  "));
    try testing.expectEqualStrings("a ", trim(.start, "  a "));
    try testing.expectEqualStrings("  a", trim(.end, "  a "));
    try testing.expectEqualStrings("", trim(.both, "   "));
    try testing.expectEqualStrings("a b", trim(.both, " \u{a0}\u{2003}a b\u{3000}\u{1680} "));
    try testing.expectEqualStrings("a\u{202f}", trim(.start, "\u{a0}\u{205f}a\u{202f}"));
    try testing.expectEqualStrings("\u{a0}a", trim(.end, "\u{a0}a\u{2000}\u{200a}"));
    try testing.expectEqualStrings("", trim(.both, "\u{a0}\u{2009}"));
    for ([_][]const u8{ "\t", "\n", "\r", "\x0b", "\x0c", "\u{85}", "\u{180e}", "\u{200b}", "\u{2028}", "\u{feff}", "\u{2060}", "\u{3164}", "\u{ad}" }) |kept| {
        const text = try std.mem.concat(a, u8, &.{ kept, "a", kept });
        try testing.expectEqualStrings(text, trim(.both, text));
    }
    try testing.expectEqualStrings("\xe2\x80", trim(.both, "\xe2\x80"));
    try testing.expectEqualStrings("a\xe2\x80", trim(.end, "a\xe2\x80"));
    try testing.expectEqualStrings("ba", (try replace(a, &bytes, "aaa", "aa", "b")).slice(bytes.items));
    try testing.expectEqualStrings("aaaaaa", (try replace(a, &bytes, "aaa", "a", "aa")).slice(bytes.items));
    try testing.expectEqualStrings(s, (try replace(a, &bytes, s, "", "x")).slice(bytes.items));
    try testing.expectEqualStrings("", (try replace(a, &bytes, "abcabc", "abc", "")).slice(bytes.items));
    try testing.expectEqualStrings("héllo world", (try replace(a, &bytes, s, "ö", "o")).slice(bytes.items));
    try testing.expectEqualStrings("*-*héllo", (try pad(true, a, &bytes, "héllo", 8, "*-")).slice(bytes.items));
    try testing.expectEqualStrings("héllo*-*", (try pad(false, a, &bytes, "héllo", 8, "*-")).slice(bytes.items));
    try testing.expectEqualStrings("héllo", (try pad(true, a, &bytes, "héllo", 5, "*")).slice(bytes.items));
    try testing.expectEqualStrings("hél", (try pad(true, a, &bytes, "héllo", 3, "*")).slice(bytes.items));
    try testing.expectEqualStrings("hél", (try pad(false, a, &bytes, "héllo", 3, "")).slice(bytes.items));
    try testing.expectEqualStrings("", (try pad(true, a, &bytes, "héllo", 0, "*")).slice(bytes.items));
    try testing.expectEqualStrings("", (try pad(true, a, &bytes, "héllo", -1, "*")).slice(bytes.items));
    try testing.expectEqualStrings("aba", (try pad(true, a, &bytes, "", 3, "ab")).slice(bytes.items));
    try testing.expectEqualStrings("日本日héllo", (try pad(true, a, &bytes, "héllo", 8, "日本")).slice(bytes.items));
    try testing.expectError(error.InsufficientPadding, pad(true, a, &bytes, "héllo", 8, ""));
    try testing.expectError(error.InsufficientPadding, pad(false, a, &bytes, "héllo", 8, ""));
    try testing.expectEqualStrings("ababab", (try repeat(a, &bytes, "ab", 3)).slice(bytes.items));
    try testing.expectEqualStrings("日本日本", (try repeat(a, &bytes, "日本", 2)).slice(bytes.items));
    try testing.expectEqualStrings("", (try repeat(a, &bytes, "ab", 0)).slice(bytes.items));
    try testing.expectEqualStrings("", (try repeat(a, &bytes, "ab", -4)).slice(bytes.items));
    try testing.expectEqualStrings("", (try repeat(a, &bytes, "", 1_000_000_000_000)).slice(bytes.items));
    try testing.expectError(error.ConversionOutOfRange, repeat(a, &bytes, "abcdefgh", 2_147_483_647));
    try testing.expectEqual(@as(usize, 11), charCount("héllo wörld"));
    try testing.expectEqual(@as(usize, 2), charCount("a\u{301}"));
    try testing.expectEqual(@as(usize, 5), charCount("👨‍👩‍👧"));
}

test "text_ops: ascii and chr: the first code point of a text, and the text of a code point" {
    try testing.expectEqual(@as(i64, 97), firstCodePoint("abc"));
    try testing.expectEqual(@as(i64, 0), firstCodePoint(""));
    try testing.expectEqual(@as(i64, 0xE9), firstCodePoint("é"));
    try testing.expectEqual(@as(i64, 0x65E5), firstCodePoint("日本"));
    try testing.expectEqual(@as(i64, 0x1F468), firstCodePoint("👨‍👩‍👧"));
    try testing.expectEqual(@as(i64, 'e'), firstCodePoint("e\u{301}"));
    var buf: [4]u8 = undefined;
    try testing.expectEqualStrings("a", codePointText(&buf, 97).?);
    try testing.expectEqualStrings("\x00", codePointText(&buf, 0).?);
    try testing.expectEqualStrings("€", codePointText(&buf, 0x20AC).?);
    try testing.expectEqualStrings("\u{10FFFF}", codePointText(&buf, 0x10FFFF).?);
    try testing.expect(codePointText(&buf, 0x110000) == null);
    try testing.expect(codePointText(&buf, -1) == null);
    try testing.expect(codePointText(&buf, 0xD800) == null);
    try testing.expect(codePointText(&buf, 0xDFFF) == null);
    try testing.expect(codePointText(&buf, 2_147_483_647) == null);
}
