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
